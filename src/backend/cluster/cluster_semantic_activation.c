/*-------------------------------------------------------------------------
 *
 * cluster_semantic_activation.c
 *	  Shared two-stage semantic activation framework.
 *
 * This first dependency-light body is deliberately fail-closed.  It gives
 * the exact frozen public types and the real R4A readiness adapter an
 * executable home before any durable, LMON, IC, parser, or positive
 * activation integration is admitted.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_semantic_survivor_local.h"
#include "cluster/cluster_semantic_survivor_close.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster_wal_inputs_job_private.h"

#include "access/xlog.h"
#include "miscadmin.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_epoch_ballot.h"
#include "cluster/cluster_cr_server.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_gcs_block_dedup.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_ic_tier1.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_lmon.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_recovery_duty.h"
#include "cluster/cluster_replacement_wire.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_write_fence.h"
#include "cluster/cluster_terminal_ref_census.h"
#include "cluster/cluster_control_root.h" /* bit22 feature bit (contract OPEN_APPLIED) */
#include "cluster/cluster_recovery_format.h"
#include "cluster/cluster_control_root_prepared.h"
#include "cluster/cluster_undo_smgr.h"
#include "cluster/cluster_uba.h"
#include "cluster/storage/cluster_undo_block0_current.h"
#include "cluster/cluster_wal_state.h" /* GATE-BOUND census self-check (implementation, follow-up contract ②) */
#include "cluster/cluster_wal_thread.h"
#include "cluster/cluster_wal_writer.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "port/atomics.h"
#include "port/pg_crc32c.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/fd.h"
#include "storage/shmem.h"
#include "storage/proc.h"
#include <dirent.h>
#include <sys/stat.h>

#define CLUSTER_SEMANTIC_RECORD_MAGIC UINT32_C(0x50475341)
#define CLUSTER_SEMANTIC_RECORD_VERSION 1
#define CLUSTER_SEMANTIC_RECORD_HEADER_LEN 104
#define CLUSTER_SEMANTIC_RECORD_CRC_OFFSET 96
#define CLUSTER_SEMANTIC_ADMISSION_SNAPSHOT_TRIES 3
#define CLUSTER_SEMANTIC_ADMISSION_COUNTER_TRIES 16
#define CLUSTER_SEMANTIC_UTILITY_WAIT_STEP_US 10000L
#define CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS                                                 \
	(PGRAC_IC_HELLO_CAP_SEMANTIC_ACTIVATION_V1 | PGRAC_IC_HELLO_CAP_R4_SYNC_CR_V1                  \
	 | PGRAC_IC_HELLO_CAP_CANDIDATE2_CORRECTED_A1_V1 | PGRAC_IC_HELLO_CAP_UNDO_ROOT_DESCRIPTOR_V1)
#define CLUSTER_REPLACEMENT_PHASE3_REQUIRED_CAPS PGRAC_IC_HELLO_CAP_CANDIDATE2_CORRECTED_A1_V1

typedef struct ClusterSemanticRecordSample {
	bool readable;
	uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
} ClusterSemanticRecordSample;

typedef struct ClusterSemanticActivationShmem {
	pg_atomic_uint64 record_cas_request_seq;
	pg_atomic_uint64 record_cas_completion_seq;
	pg_atomic_uint32 record_cas_result;
	pg_atomic_uint32 record_cas_request_kind;
	uint64 record_cas_expected_generation;
	uint64 record_cas_expected_source_feature_bitmap;
	uint8 record_cas_desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	pg_atomic_uint64 admission_seq;
	pg_atomic_uint64 active_bits;
	pg_atomic_uint64 record_generation;
	pg_atomic_uint64 formation_epoch;
	pg_atomic_uint32 transition_closed;
	pg_atomic_uint32 inflight[2][64];
} ClusterSemanticActivationShmem;

typedef struct ClusterSemanticActivationUtilityMailboxShmem {
	pg_atomic_uint64 utility_request_seq;
	pg_atomic_uint64 utility_completion_seq;
	pg_atomic_uint32 utility_mailbox_state;
	uint32 utility_action;
	uint64 utility_source_feature_bitmap;
	uint64 utility_target_feature_bitmap;
	uint64 utility_rollback_feature_bitmap;
	uint64 utility_expected_record_generation;
	pg_atomic_uint32 utility_result;
	uint64 utility_result_feature_bit;
	uint64 utility_result_expected_generation;
} ClusterSemanticActivationUtilityMailboxShmem;

typedef struct ClusterSemanticActivationPgrdSnapshotShmem {
	pg_atomic_uint64 publication_seq;
	pg_atomic_uint32 present;
	uint32 reserved;
	uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
} ClusterSemanticActivationPgrdSnapshotShmem;

StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, record_cas_request_kind) == 20,
				 "semantic authority request kind must occupy prior padding");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, admission_seq) == 552,
				 "semantic admission sequence must follow the unchanged CAS mailbox");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, active_bits) == 560,
				 "semantic admission active bitmap offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, record_generation) == 568,
				 "semantic admission record generation offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, formation_epoch) == 576,
				 "semantic admission formation offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, transition_closed) == 584,
				 "semantic admission closed flag offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationShmem, inflight) == 588,
				 "semantic admission inflight offset must remain stable");
StaticAssertDecl(sizeof(ClusterSemanticActivationShmem) == 1104,
				 "semantic activation shared gate must retain its frozen layout");
StaticAssertDecl(offsetof(ClusterSemanticActivationUtilityMailboxShmem, utility_request_seq) == 0,
				 "semantic utility request sequence offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationUtilityMailboxShmem, utility_mailbox_state)
					 == 16,
				 "semantic utility mailbox state offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationUtilityMailboxShmem,
						  utility_expected_record_generation)
					 == 48,
				 "semantic utility expected generation offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationUtilityMailboxShmem, utility_result_feature_bit)
					 == 64,
				 "semantic utility refusal feature offset must remain stable");
StaticAssertDecl(sizeof(ClusterSemanticActivationUtilityMailboxShmem) == 80,
				 "semantic utility mailbox must retain its natural layout");
StaticAssertDecl(offsetof(ClusterSemanticActivationPgrdSnapshotShmem, publication_seq) == 0,
				 "semantic PGRD snapshot publication sequence must be first");
StaticAssertDecl(offsetof(ClusterSemanticActivationPgrdSnapshotShmem, present) == 8,
				 "semantic PGRD snapshot presence offset must remain stable");
StaticAssertDecl(offsetof(ClusterSemanticActivationPgrdSnapshotShmem, descriptor_bytes) == 16,
				 "semantic PGRD snapshot bytes offset must remain stable");
StaticAssertDecl(sizeof(ClusterSemanticActivationPgrdSnapshotShmem) == 528,
				 "semantic PGRD snapshot must retain its natural layout");

static ClusterSemanticActivationShmem *SemanticActivationShmem = NULL;
static ClusterSemanticActivationUtilityMailboxShmem *SemanticActivationUtilityMailbox = NULL;
static ClusterSemanticActivationPgrdSnapshotShmem *SemanticActivationPgrdSnapshot = NULL;
/* Startup observation only: 0 unproved, 1 clean, 2 not clean. Never authority. */
static pg_atomic_uint32 *SemanticActivationCleanStart = NULL;

typedef struct ClusterNormalStartCompletion {
	pg_atomic_uint32 state;
	int32 node_id;
	uint64 system_identifier;
	uint64 boot_incarnation;
	uint64 epoch;
	uint64 own_checkpoint_lsn;
	uint64 own_redo_lsn;
	uint64 own_next_full_xid;
	uint64 own_checkpoint_scn;
	uint64 tt_commit_scn_max;
	uint32 census_count;
	uint32 reserved;
	uint8 pgsa[512];
	uint8 pgrd[512];
	ClusterWalStartupCleanInputV1 clean_input;
	ClusterInitialCleanFormationSnapshot clean_formation;
	uint8 restart_binding[PG_SHA256_DIGEST_LENGTH];
} ClusterNormalStartCompletion;

StaticAssertDecl(sizeof(ClusterNormalStartCompletion) == 1568,
				 "normal startup completion must retain its frozen layout");
StaticAssertDecl(offsetof(ClusterNormalStartCompletion, node_id) == 4,
				 "normal startup node follows atomic state");
StaticAssertDecl(offsetof(ClusterNormalStartCompletion, own_checkpoint_lsn) == 32,
				 "normal startup own checkpoint starts at32");
StaticAssertDecl(offsetof(ClusterNormalStartCompletion, pgsa) == 80,
				 "normal startup stores the full PGSA at80");
StaticAssertDecl(offsetof(ClusterNormalStartCompletion, pgrd) == 592,
				 "normal startup stores the full PGRD at592");

static ClusterNormalStartCompletion *NormalStartCompletion;
typedef struct NormalStartCheckpoint {
	uint64 lsn;
	uint64 redo;
	uint64 next_full_xid;
	uint64 scn;
} NormalStartCheckpoint;
static NormalStartCheckpoint normal_start_checkpoint;
static bool normal_start_checkpoint_captured;
static bool normal_start_checkpoint_invalid;
static bool normal_start_shared_configured(void);
static bool normal_start_bootstrap_allowed(void);
static bool normal_start_serving_allowed(void);

/*
 * RF-ROOT P7 (Stage 8 contract / contract follow-up): the bit22 cutover
 * reader latch.  Frozen §17.8 keeps the wal-state registry as the selected
 * authority until bit22 opens; §17.9's exactly-zero census is a POST-bit22
 * static proof (gate modeling), not a pre-bit22 precondition.  Readers gate
 * on this latch: false -> registry branch (pre-bit22 authority), true ->
 * root-only branch.  The latch is node-local shmem, defaults to 0, is
 * monotonic (a one-shot 0->1 CAS), and any uncertainty (shmem absent) reads
 * as false — fail-closed to the frozen pre-bit22 behavior.  The SETTER is
 * wired by the bit22 first-open round (task 4 / contract §E): a node latches
 * when its cutover FSM reaches OPEN_APPLIED bound to the round identity;
 * until that driver lands the latch never sets and every reader takes the
 * pre-bit22 branch.  Kept OUT of ClusterSemanticActivationShmem whose layout
 * is frozen (StaticAssertDecl sizeof == 1104 above).
 */
/*
 * RF-ROOT P9 verification (verified implementation): the latch is three-state —
 * 0 = SOURCE (pre-bit22, registry authority), 1 = TARGET_BOOTSTRAP (the
 * durable Target OPEN proof was found at startup: recovery planning may
 * select the root, ordinary serving is NOT yet allowed), 2 =
 * TARGET_VERIFIED (the phase-4 CF(S) strong revalidation succeeded:
 * ordinary serving/admission allowed).  Reader gates accept states 1 and
 * 2; serving gates require state 2.
 */
typedef enum ClusterR4Bit22LatchState {
	CLUSTER_R4_BIT22_SOURCE = 0,
	CLUSTER_R4_BIT22_TARGET_BOOTSTRAP = 1,
	CLUSTER_R4_BIT22_TARGET_VERIFIED = 2
} ClusterR4Bit22LatchState;

typedef struct ClusterR4Bit22CutoverLatchShmem {
	pg_atomic_uint32 active; /* ClusterR4Bit22LatchState */
	uint32 reserved;
	/* Round identity.  Atomic since apply() writes BEFORE the CAS
	 * (contract: the CAS loser reads back its own or a same-round winner's
	 * identity to prove the OPEN_APPLIED publication completed). */
	pg_atomic_uint64 transition_epoch;
	pg_atomic_uint64 round_generation;
} ClusterR4Bit22CutoverLatchShmem;

static ClusterR4Bit22CutoverLatchShmem *SemanticActivationBit22Latch = NULL;

/*
 * RF-ROOT P9 verification (verified implementation): source-close shmem for the
 * bit22 first-open round.  closed=1 freezes every wal-state registry
 * writer (new enter() calls refuse); the coordinator waits for
 * writer_count==0 and the all-member BARRIER ACK before building the
 * migration image, so ACTIVE slots are provably frozen — the migration
 * input accepts them (no offline STOPPED requirement).  Round identity
 * (transition_epoch + prepare_generation) binds the freeze to the exact
 * cutover round.
 */
typedef struct ClusterR4Bit22SourceCloseShmem {
	pg_atomic_uint32 closed;
	pg_atomic_uint32 writer_count;
	pg_atomic_uint64 transition_epoch;
	pg_atomic_uint64 prepare_generation;
} ClusterR4Bit22SourceCloseShmem;

static ClusterR4Bit22SourceCloseShmem *SemanticActivationBit22SourceClose = NULL;

/*
 * RF-ROOT P7 (contract, step ②): the bit22 cutover round seam.  The round
 * DRIVER (step ④) stores the PREPARED file token + round sha + round copy
 * here after create_prepared; the coordinator LMON consumes it when the
 * PREPARED-stage all-member ACK is COMPLETE, to call
 * cluster_control_root_activate_prepared (executor: coordinator LMON —
 * CF(X) has no frozen executor, AD-023 §4 binds CF(S) only; follow-up
 * precedent).  Kept OUT of the frozen ACK table and the frozen gate struct.
 */
typedef struct ClusterR4Bit22CutoverSeamShmem {
	pg_atomic_uint32 valid; /* 1 = staged by the driver */
	uint32 reserved;
	uint64 transition_epoch; /* round identity, cross-checked vs the ACK table */
	uint64 prepare_generation;
	ClusterControlRootFileToken file_token;
	uint8 round_sha[PG_SHA256_DIGEST_LENGTH];
	ClusterControlRootMigrationRoundV1 round;
} ClusterR4Bit22CutoverSeamShmem;

static ClusterR4Bit22CutoverSeamShmem *SemanticActivationBit22Seam = NULL;
static uint32 semantic_activation_local_inflight[2][64];

bool
cluster_semantic_activation_backend_has_admission(void)
{
	for (unsigned side = 0; side < lengthof(semantic_activation_local_inflight); side++)
		for (unsigned bit = 0; bit < lengthof(semantic_activation_local_inflight[side]); bit++)
			if (semantic_activation_local_inflight[side][bit] != 0)
				return true;
	return false;
}
static int semantic_activation_exit_hook_pid;
static uint64 semantic_activation_lmon_record_read_seq;
/* Owned only by LMON; never competes with an unconsumed activation mailbox. */
static uint64 semantic_activation_lmon_stop_read_seq;
static uint64 semantic_activation_lmon_pgrd_request_seq;
static uint64 semantic_activation_lmon_pgrd_utility_request_seq;
static ClusterSemanticFormationBinding semantic_activation_lmon_pgrd_formation;
static uint64 semantic_activation_lmon_pgrd_candidate_request_seq;
static uint8 semantic_activation_lmon_pgrd_candidate[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
static uint64 semantic_activation_lmon_pgrd_read_request_seq;
static uint64 semantic_activation_lmon_pgrd_read_utility_request_seq;
static ClusterSemanticFormationBinding semantic_activation_lmon_pgrd_read_formation;
static uint64 semantic_activation_lmon_member_pgrd_read_request_seq;
static uint64 semantic_activation_lmon_prepare_cas_seq;
static uint64 semantic_activation_lmon_prepare_cas_utility_request_seq;
static uint64 semantic_activation_lmon_commit_cas_seq;
static uint64 semantic_activation_lmon_commit_cas_utility_request_seq;
/* RF-ROOT P9 verification (verified implementation): the bit22 cutover round's
 * majority OPEN(P+2) CAS (durable Target OPEN proof). */
static uint64 semantic_activation_lmon_open_cas_seq;
static uint64 semantic_activation_lmon_open_cas_utility_request_seq;
static uint64 semantic_activation_lmon_retained_log_request_seq;

static bool semantic_activation_record_cas_mailbox_submit(
	uint64 expected_generation, uint64 expected_source_feature_bitmap,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq)
	pg_attribute_unused();
static bool semantic_activation_record_cas_mailbox_poll_completion(
	uint64 request_seq, ClusterSemanticActivationResult *out_result) pg_attribute_unused();
static bool semantic_activation_record_read_mailbox_submit(uint64 *out_request_seq);
static int semantic_activation_authority_mailbox_owner(bool include_stop);
static bool semantic_activation_record_read_mailbox_poll_completion(
	uint64 request_seq, ClusterSemanticActivationReadCompletion *out);
static bool semantic_activation_authority_mailbox_submit(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 expected_generation,
	uint64 expected_source_feature_bitmap,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq);
static bool
semantic_activation_authority_mailbox_complete(ClusterSemanticAuthorityRequestKind request_kind,
											   uint64 request_seq,
											   ClusterSemanticActivationResult result);
static bool semantic_activation_authority_mailbox_completion_matches(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 request_seq);
static bool semantic_activation_authority_mailbox_poll_completion(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 request_seq,
	ClusterSemanticActivationResult *out_result);
static bool semantic_activation_authority_request_formation_binding(
	ClusterSemanticAuthorityRequestKind request_kind, ClusterSemanticFormationBinding *out);
static bool
semantic_activation_record_cas_formation_matches(const ClusterSemanticFormationBinding *formation,
												 const ClusterSemanticActivationRecord *desired);
static void semantic_activation_pgrd_snapshot_clear(void);
static bool semantic_activation_pgrd_snapshot_publish(
	const uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES]);
static bool
semantic_activation_pgrd_snapshot_copy(uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES]);
static bool semantic_activation_undo_root_descriptor_read_mailbox_poll_completion(
	uint64 request_seq, ClusterUndoRootDescriptorReadCompletion *out);
static bool semantic_activation_lmon_shared_pgrd_root_directory(char root_directory[MAXPGPATH]);

typedef enum SemanticActivationUtilityMailboxState {
	SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE = 0,
	SEMANTIC_ACTIVATION_UTILITY_MAILBOX_WRITING = 1,
	SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING = 2,
	SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE = 3
} SemanticActivationUtilityMailboxState;

typedef struct SemanticActivationUtilityRequest {
	uint64 request_seq;
	uint64 source_feature_bitmap;
	uint64 target_feature_bitmap;
	uint64 rollback_feature_bitmap;
	uint64 expected_record_generation;
	ClusterSemanticActivationAction action;
} SemanticActivationUtilityRequest;

static bool semantic_activation_utility_mailbox_submit(ClusterSemanticActivationAction action,
													   uint64 source_feature_bitmap,
													   uint64 target_feature_bitmap,
													   uint64 rollback_feature_bitmap,
													   uint64 expected_record_generation,
													   uint64 *out_request_seq);
static bool semantic_activation_utility_mailbox_poll(SemanticActivationUtilityRequest *out);
static bool semantic_activation_utility_mailbox_complete(uint64 request_seq,
														 ClusterSemanticActivationResult result,
														 uint64 feature_bit,
														 uint64 expected_generation);
static bool
semantic_activation_utility_mailbox_poll_completion(uint64 request_seq,
													ClusterSemanticActivationRefusal *out_refusal);
static ClusterSemanticActivationResult
semantic_activation_utility_mailbox_wait(uint64 request_seq,
										 ClusterSemanticActivationRefusal *out_refusal);

typedef enum SemanticActivationState {
	SEMANTIC_ACTIVATION_STATE_INVALID = -1,
	SEMANTIC_ACTIVATION_STATE_SOURCE_OPEN = 0,
	SEMANTIC_ACTIVATION_STATE_SOURCE_ADMISSION_STOPPED = 1,
	SEMANTIC_ACTIVATION_STATE_SOURCE_DRAIN_OR_RECOVERY = 2,
	SEMANTIC_ACTIVATION_STATE_SOURCE_LOGICAL_ZERO = 3,
	SEMANTIC_ACTIVATION_STATE_ORDERED_TRANSPORT_BARRIER = 4,
	SEMANTIC_ACTIVATION_STATE_TRANSPORT_BACKED_ZERO = 5,
	SEMANTIC_ACTIVATION_STATE_EPOCH_CAPABILITY_BARRIER = 6,
	SEMANTIC_ACTIVATION_STATE_TARGET_STAGED = 7,
	SEMANTIC_ACTIVATION_STATE_TARGET_COMMITTED_CLOSED = 8,
	SEMANTIC_ACTIVATION_STATE_TARGET_OPEN = 9
} SemanticActivationState;

typedef enum SemanticActivationCallbackKind {
	SEMANTIC_ACTIVATION_CALLBACK_NONE = 0,
	SEMANTIC_ACTIVATION_CALLBACK_CLOSE_SOURCE,
	SEMANTIC_ACTIVATION_CALLBACK_LOGICAL_ZERO,
	SEMANTIC_ACTIVATION_CALLBACK_TRANSPORT_BARRIER,
	SEMANTIC_ACTIVATION_CALLBACK_TRANSPORT_ZERO,
	SEMANTIC_ACTIVATION_CALLBACK_EPOCH_CAPABILITY_BARRIER,
	SEMANTIC_ACTIVATION_CALLBACK_PREPARE_TARGET,
	SEMANTIC_ACTIVATION_CALLBACK_APPLY_TARGET_CLOSED,
	SEMANTIC_ACTIVATION_CALLBACK_OPEN_TARGET
} SemanticActivationCallbackKind;

typedef struct SemanticActivationFailurePolicy {
	SemanticActivationState target;
	bool admission_closed_until_source_open;
	bool revert_source_closed;
} SemanticActivationFailurePolicy;

typedef struct SemanticActivationAdmissionSnapshot {
	uint64 seq;
	uint64 active_bits;
	uint64 record_generation;
	uint64 formation_epoch;
	bool transition_closed;
} SemanticActivationAdmissionSnapshot;

typedef struct SemanticActivationAckTuple {
	uint32 node_id;
	uint64 boot_id;
	uint64 admitted_incarnation;
	uint64 control_connection_generation;
	uint32 capability_word;
	uint64 capability_generation;
	uint64 transition_epoch;
	uint64 record_generation;
} SemanticActivationAckTuple;

typedef struct ClusterSemanticActivationAckTableV1 {
	pg_atomic_uint64 publication_seq;
	uint32 stage;
	uint32 flags;
	uint32 coordinator_node;
	uint32 reserved;
	uint64 round_nonce;
	uint64 expected_members_lo;
	uint64 expected_members_hi;
	uint64 observed_members_lo;
	uint64 observed_members_hi;
	uint64 transition_epoch;
	uint64 record_generation;
	uint64 source_feature_bitmap;
	uint64 target_feature_bitmap;
	uint64 rollback_feature_bitmap;
	uint64 capability_sample_digest;
	SemanticActivationAckTuple expected[CLUSTER_MAX_NODES];
	SemanticActivationAckTuple observed[CLUSTER_MAX_NODES];
	uint8 restart_binding[PG_SHA256_DIGEST_LENGTH];
} ClusterSemanticActivationAckTableV1;

/* Process-local diagnostics only. Copies never grant or replace authority. */
typedef struct SemanticStopTrace {
	char predicate[112];
	const char *pending_predicate;
	int pending_member;
	bool pending_operands_known;
	uint64 pending_expected, pending_current;
	const char *stage;
	const char *failure_stage;
	int member;
	int failure_member;
	int local_node;
	uint64 system_identifier;
	uint64 expected;
	uint64 current;
	uint64 upper;
	bool range;
	Size byte_count;
	uint8 expected_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 current_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	bool have_open, have_before, have_after, have_service, have_writer, have_formation;
	ClusterSemanticActivationRecord open;
	uint8 root_expected[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 root_before[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 root_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	SemanticActivationAdmissionSnapshot before, after;
	uint64 members_lo[2], members_hi[2], formation_epoch[2];
	int32 coordinator[2];
	uint32 caps, caps_after;
	bool have_caps, have_caps_after;
	ClusterSemanticActivationAckTableV1 table, table_after;
	const char *service_stage;
	ClusterNormalStartCompletion service;
	ClusterWalSourceRef writer;
	ClusterFormationSnapshotV1 formation;
	struct {
		const char *stage;
		bool sampled, have_state, have_capability, have_tuple;
		ClusterMembershipState state;
		uint64 admitted, self;
		ClusterSfPeerCap capability;
		SemanticActivationAckTuple tuple;
	} live[CLUSTER_MAX_NODES];
} SemanticStopTrace;

/* Observe an already evaluated pending branch; no additional predicate call. */
static bool
semantic_stop_pending_if(SemanticStopTrace *trace, const char *predicate, bool pending)
{
	if (pending && trace != NULL && trace->pending_predicate == NULL) {
		trace->pending_predicate = predicate;
		trace->pending_member = -1;
	}
	return pending;
}

static SemanticStopTrace semantic_stop_first_trace;
static bool semantic_stop_trace_reported;

static inline bool
semantic_stop_ne(SemanticStopTrace *trace, const char *predicate, uint64 current, uint64 expected)
{
	if (current == expected)
		return false;
	if (trace != NULL && trace->predicate[0] == '\0') {
		strlcpy(trace->predicate, predicate, sizeof(trace->predicate));
		trace->failure_stage = trace->stage;
		trace->failure_member = trace->member;
		trace->expected = expected;
		trace->current = current;
	}
	return true;
}

static inline bool
semantic_stop_bad(SemanticStopTrace *trace, const char *predicate, bool bad)
{
	return semantic_stop_ne(trace, predicate, bad, false);
}

static inline bool
semantic_stop_outside(SemanticStopTrace *trace, const char *predicate, uint64 current, uint64 lower,
					  uint64 upper)
{
	if (current >= lower && current <= upper)
		return false;
	if (trace != NULL && trace->predicate[0] == '\0') {
		(void)semantic_stop_ne(trace, predicate, current, lower);
		trace->range = true;
		trace->upper = upper;
	}
	return true;
}

static inline bool
semantic_stop_bytes_ne(SemanticStopTrace *trace, const char *predicate, const void *current,
					   const void *expected, Size bytes)
{
	if (memcmp(current, expected, bytes) == 0)
		return false;
	if (trace != NULL && trace->predicate[0] == '\0') {
		(void)semantic_stop_ne(trace, predicate, 1, 0);
		if (bytes <= sizeof(trace->expected_bytes)) {
			trace->byte_count = bytes;
			memcpy(trace->expected_bytes, expected, bytes);
			memcpy(trace->current_bytes, current, bytes);
		}
	}
	return true;
}

static ClusterMembershipState
semantic_stop_member_state(SemanticStopTrace *trace, int node)
{
	ClusterMembershipState state = cluster_membership_get_state(node);
	if (trace != NULL && node >= 0 && node < CLUSTER_MAX_NODES) {
		trace->live[node].have_state = true;
		trace->live[node].state = state;
	}
	return state;
}

static bool
semantic_stop_writer_ref(SemanticStopTrace *trace, ClusterWalSourceRef *out)
{
	bool ok = cluster_wal_thread_current_v2_ref(out);
	if (ok && trace != NULL) {
		trace->writer = *out;
		trace->have_writer = true;
	}
	return !semantic_stop_ne(trace, "service.writer.current_ref", ok, true);
}

static bool
semantic_stop_formation_snapshot(SemanticStopTrace *trace, uint16 origin,
								 ClusterFormationSnapshotV1 *out)
{
	bool ok = cluster_reconfig_capture_formation_snapshot_v1(origin, out);
	if (ok && trace != NULL) {
		trace->formation = *out;
		trace->have_formation = true;
	}
	return !semantic_stop_ne(trace, "service.formation_snapshot", ok, true);
}

static bool
semantic_stop_caps_changed(SemanticStopTrace *trace, uint32 expected)
{
	uint32 current = cluster_ic_local_capability_word();
	if (trace != NULL) {
		trace->caps_after = current;
		trace->have_caps_after = true;
	}
	return semantic_stop_ne(trace, "capability.word_changed", current, expected);
}

typedef struct SemanticActivationAckIngressItem {
	ClusterSemanticActivationAckWireV1 message;
	int32 authenticated_source_node_id;
	int32 local_receiver_node_id;
	uint32 sampled_capability_word;
	uint32 sampled_capability_generation;
} SemanticActivationAckIngressItem;

typedef struct SemanticActivationAckIngress {
	uint64 producer_seq;
	uint64 consumer_seq;
	SemanticActivationAckIngressItem items[CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY];
} SemanticActivationAckIngress;

typedef struct SemanticActivationAckPendingSend {
	ClusterSemanticActivationAckWireV1 message;
	uint64 pending_members_lo;
	uint64 pending_members_hi;
	uint32 refusal_connection_generation;
	bool invalidated;
} SemanticActivationAckPendingSend;

typedef struct SemanticActivationAckRequestOrigin {
	SemanticActivationAckPendingSend current;
	uint64 unsent_members_lo;
	bool active;
	bool coordinator_ack_started;
} SemanticActivationAckRequestOrigin;

#define SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY UINT32_C(4)

typedef struct SemanticActivationAckStageAhead {
	uint32 count;
	SemanticActivationAckIngressItem items[SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY];
} SemanticActivationAckStageAhead;

/* Process-local, single-slot retention for one exact stage-ahead request.
 * BARRIER, a later Resource-X stage, or a later bit22 cutover stage may
 * arrive while the exact local predecessor is still incomplete.  The slot
 * is evidence only; retaining it does not advance the table or create an
 * ACK. */
typedef struct SemanticActivationAckRequestAhead {
	bool valid;
	SemanticActivationAckIngressItem item;
} SemanticActivationAckRequestAhead;

typedef enum SemanticActivationAckRequestAheadState {
	SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID = 0,
	SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT,
	SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY
} SemanticActivationAckRequestAheadState;

typedef enum SemanticActivationAckIngressResult {
	SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED = 0,
	SEMANTIC_ACTIVATION_ACK_INGRESS_ENQUEUED,
	SEMANTIC_ACTIVATION_ACK_INGRESS_FULL
} SemanticActivationAckIngressResult;

typedef enum SemanticActivationAckConsumeResult {
	SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED = 0,
	SEMANTIC_ACTIVATION_ACK_CONSUME_STALE,
	SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED,
	SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE,
	SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
} SemanticActivationAckConsumeResult;

typedef enum SemanticActivationAckSendResult {
	SEMANTIC_ACTIVATION_ACK_SEND_REJECTED = 0,
	SEMANTIC_ACTIVATION_ACK_SEND_ADMITTED,
	SEMANTIC_ACTIVATION_ACK_SEND_RETAINED,
	SEMANTIC_ACTIVATION_ACK_SEND_INVALIDATED
} SemanticActivationAckSendResult;

static SemanticActivationAckIngress semantic_activation_ack_local_ingress;
static SemanticActivationAckPendingSend semantic_activation_ack_local_pending_send;
static SemanticActivationAckRequestOrigin semantic_activation_ack_local_request_origin;
static SemanticActivationAckStageAhead semantic_activation_ack_local_stage_ahead;
static SemanticActivationAckRequestAhead semantic_activation_ack_local_request_ahead;

/* Observation owned by the existing LMON restart round, never admission proof.
 * A repeated tick may change the current wait but cannot replace a failure. */
typedef struct SemanticActivationRestartDiagnostic {
	uint64 nonce;
	uint64 epoch;
	uint32 stage;
	uint32 kind;
	int32 peer;
	const char *reason;
	bool invalid;
	bool wait_logged;
} SemanticActivationRestartDiagnostic;

/* Volatile source identity in the original restart round. A recovered
 * source never changes the native clean-start observation into CLEAN. */
typedef enum ClusterSemanticRestartSource {
	CLUSTER_SEMANTIC_RESTART_SOURCE_NONE = 0,
	CLUSTER_SEMANTIC_RESTART_SOURCE_CLEAN,
	CLUSTER_SEMANTIC_RESTART_SOURCE_RECOVERED
} ClusterSemanticRestartSource;

typedef struct SemanticActivationRestart {
	ClusterSemanticRestartSource source;
	bool disabled;
	bool failed;
	bool have_open;
	bool requested;
	bool local_ready;
	bool native_ready;
	bool final_checked;
	bool opened;
	uint64 read_seq;
	uint64 read_nonce;
	uint64 pgrd_seq;
	ClusterSemanticActivationRecord open;
	uint8 open_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	SemanticActivationAckStageAhead early;
	SemanticActivationRestartDiagnostic diagnostic;
} SemanticActivationRestart;

static SemanticActivationRestart semantic_activation_restart;

/* The original postmaster owns only its exact utility request. This local
 * binding neither survives a postmaster nor supplies a PGSA/formation proof. */
typedef struct SemanticActivationFirstStart {
	ClusterWalSourceRef writer;
	uint64 epoch;
	uint64 request_seq;
	bool bound;
} SemanticActivationFirstStart;

static SemanticActivationFirstStart semantic_activation_first_start;

/* Volatile observation of the original ROOT owner's completed publication.
 * It grants nothing independently of these still-current semantic/boot cuts.
 * Single writer: the existing LMON activation duty. No persistent ABI change. */
typedef struct SemanticServingCut {
	uint64 admission_seq;
	uint64 ack_seq;
	uint64 pgrd_seq;
	uint64 membership_cut;
	uint64 epoch;
	uint64 formation;
	uint64 system_identifier;
	uint64 members[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	ResourceXGateSnapshot native;
	ClusterSemanticOpenProofIdentity open_proof;
} SemanticServingCut;

typedef struct SemanticServingCompletion {
	pg_atomic_uint64 publication_seq;
	SemanticServingCut cut;
	ClusterControlRootFileToken token;
	ClusterSemanticActivationRecord pending_open;
	/* LMON replacement/withdrawal and the checkpointer's final rename. */
	LWLock open_publication_lock;
} SemanticServingCompletion;

static SemanticServingCompletion *SemanticServingReady;

/* Value evidence from the original LMON's successful serving publication.
 * No consumer may use this baseline as a current connection completion. */
typedef struct SemanticControlRebindBaseline {
	bool valid;
	SemanticServingCut cut;
	uint8 pgsa[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	ClusterSemanticActivationAckTableV1 table;
} SemanticControlRebindBaseline;

typedef struct SemanticControlRebindCut {
	SemanticServingCut identity;
	ClusterICTier1Stream streams[4];
	uint64 owner_generation;
	int32 owner_pid;
	int32 owner_procno;
	uint64 base_seq;
} SemanticControlRebindCut;

typedef struct SemanticControlRebindCompletion {
	SemanticControlRebindCut cut;
	uint64 nonce;
	uint8 proof_binding[32];
	uint8 live_digest[32];
	ClusterSemanticActivationAckTableV1 table;
} SemanticControlRebindCompletion;

typedef struct SemanticControlRebindProgress {
	SemanticControlRebindCut cut;
	uint64 nonce;
	uint64 generations[4];
	uint32 words[4];
	uint32 phase;
	uint32 reserved;
} SemanticControlRebindProgress;

typedef struct SemanticControlRebindShmem {
	pg_atomic_uint64 baseline_seq;
	pg_atomic_uint64 nonce;
	pg_atomic_uint64 read_seq;
	uint64 read_nonce;
	uint64 read_owner_generation;
	int32 read_owner_pid;
	int32 read_owner_procno;
	SemanticControlRebindBaseline baseline;
	SemanticControlRebindCut original_cut;
	pg_atomic_uint64 completion_seq;
	SemanticControlRebindCompletion completion;
	pg_atomic_uint64 progress_seq;
	SemanticControlRebindProgress progress;
} SemanticControlRebindShmem;

static SemanticControlRebindShmem *SemanticControlRebindState;

typedef enum SemanticControlRebindPhase {
	SEMANTIC_CONTROL_REBIND_IDLE,
	SEMANTIC_CONTROL_REBIND_READING,
	SEMANTIC_CONTROL_REBIND_COLLECTING,
	SEMANTIC_CONTROL_REBIND_COMPLETE,
	SEMANTIC_CONTROL_REBIND_INVALID
} SemanticControlRebindPhase;

typedef struct SemanticControlRebindIngress {
	bool valid;
	ClusterSemanticControlRebindWireV3 message;
	ClusterICTier1Stream stream;
	ClusterSfPeerCap capability;
} SemanticControlRebindIngress;

typedef struct SemanticControlRebindRuntime {
	SemanticControlRebindPhase phase;
	SemanticControlRebindCut cut;
	uint64 nonce;
	uint64 read_seq;
	uint64 read_nonce;
	bool read_verified;
	uint8 proof_binding[32];
	ClusterSemanticActivationAckTableV1 table;
	TimestampTz last_send[4];
	SemanticControlRebindIngress requests[4];
	SemanticControlRebindIngress acks[4];
} SemanticControlRebindRuntime;

static SemanticControlRebindRuntime semantic_control_rebind;
typedef enum SemanticOpenProofStatus {
	SEMANTIC_OPEN_PROOF_INVALID,
	SEMANTIC_OPEN_PROOF_TABLE_TORN,
	SEMANTIC_OPEN_PROOF_ORIGINAL,
	SEMANTIC_OPEN_PROOF_REBOUND,
	SEMANTIC_OPEN_PROOF_PENDING,
	SEMANTIC_OPEN_PROOF_OBSERVATION_PENDING
} SemanticOpenProofStatus;
static SemanticOpenProofStatus semantic_open_proof_snapshot(
	ClusterSemanticActivationAckTableV1 *table, ClusterSemanticOpenProofIdentity *identity);
static SemanticOpenProofStatus semantic_open_proof_recheck(
	const ClusterSemanticOpenProofIdentity *identity);
static bool semantic_open_proof_current(const ClusterSemanticOpenProofIdentity *identity);
static ClusterNormalStopPollResult semantic_serving_match(
	const ClusterSemanticActivationRecord *open, const uint8 *root);
static bool semantic_control_rebind_tick(TimestampTz now);
static bool semantic_control_rebind_ingress(const ClusterICEnvelope *env, const void *payload);
static bool normal_start_service_binding_current(const ClusterSemanticActivationRecord *open,
												 const uint8 *root,
												 const ClusterSemanticActivationAckTableV1 *table);


static struct {
	uint64 read_seq;
	bool have_open;
	bool polling;
	bool failed;
	SemanticServingCut cut;
	ClusterSemanticActivationRecord open;
	uint8 pgsa[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
} semantic_serving;

/* One shared baseline and completion, one owner candidate, and all slots.
 * The raw serving read is included; stack-only snapshots are accounted separately. */
StaticAssertDecl(MAXALIGN(sizeof(SemanticControlRebindShmem)) + sizeof(SemanticControlRebindRuntime)
						 + sizeof(SemanticControlRebindState) + sizeof(semantic_serving.pgsa)
						 + 2 * sizeof(ClusterSemanticOpenProofIdentity)
						 + CLUSTER_WAL_INPUT_JOB_CONTROL_RESERVE
					 <= CLUSTER_SEMANTIC_CONTROL_REBIND_STATE_BUDGET,
				 "CONTROL rebind shared and owner state exceeds its per-instance budget");
static bool
semantic_activation_restart_collecting(const ClusterSemanticActivationAckTableV1 *table);
static bool semantic_activation_restart_ingress(const SemanticActivationAckIngressItem *item);
static bool semantic_activation_restart_tick(void);
static bool semantic_activation_restart_ready_current(void);
static bool semantic_activation_restart_cutover(ClusterSemanticR11CutoverSnapshot *out);
static bool semantic_activation_restart_pgrd_binding(ClusterSemanticFormationBinding *out);
static bool semantic_activation_restart_current(void);

static void
semantic_activation_restart_diagnostic_begin(const ClusterSemanticActivationAckTableV1 *table)
{
	SemanticActivationRestartDiagnostic *d = &semantic_activation_restart.diagnostic;

	/* Only the owner calls this after installing a new exact REQUEST. */
	memset(d, 0, sizeof(*d));
	d->nonce = table->round_nonce;
	d->epoch = table->transition_epoch;
	d->stage = table->stage;
	d->peer = cluster_node_id;
}

static void
semantic_activation_restart_diagnostic_note(uint32 kind, int32 peer, const char *reason,
											bool invalid)
{
	SemanticActivationRestartDiagnostic *d = &semantic_activation_restart.diagnostic;

	if (semantic_activation_restart.opened || d->nonce == 0 || d->invalid
		|| (!invalid && d->reason != NULL)
		|| (!semantic_activation_restart.requested
			&& !(invalid && kind == 0 && semantic_activation_restart.read_nonce == d->nonce)))
		return;
	d->kind = kind;
	d->peer = peer;
	d->reason = reason;
	d->invalid = invalid;
	if (invalid || !d->wait_logged) {
		ereport(LOG, (errmsg("semantic activation round %s: phase=%u kind=%u peer=%d nonce=%llu "
							 "epoch=%llu reason=%s",
							 invalid ? "invalid" : "waiting", d->stage, kind, peer,
							 (unsigned long long)d->nonce, (unsigned long long)d->epoch, reason)));
		if (!invalid)
			d->wait_logged = true;
	}
}

static void
semantic_activation_restart_diagnostic_retry(void)
{
	if (!semantic_activation_restart.diagnostic.invalid)
		semantic_activation_restart.diagnostic.reason = NULL;
}


/* RF-ROOT P9 verification (cold-formation): the bit22 cutover round's
 * PREPARE-record CAS (majority legacy-zero -> generation 1), driven from
 * the advance at BARRIER COMPLETE.  One-shot: seq latches the in-flight
 * mailbox request, done latches the completed durable write. */
static uint64 semantic_activation_lmon_bit22_prepare_cas_seq = 0;
static bool semantic_activation_lmon_bit22_prepare_cas_done = false;

/* One original LMON round, including its completed-but-undelivered result.
 * No borrowed storage points into the tick's stack or an ERROR context. */
typedef struct SemanticActivationRootPublication {
	ClusterControlRootPreparedWorkV1 work;
	ClusterSemanticActivationAckTableV1 table;
	ClusterR4Bit22CutoverSeamShmem seam;
	ClusterControlRootFileToken token;
	uint64 boot;
	ClusterControlRootResult result;
	bool active, activate, completed, cancelled;
} SemanticActivationRootPublication;

StaticAssertDecl(sizeof(SemanticActivationRootPublication) <= 18 * 1024,
				 "ROOT publication exceeds its local round storage budget");
static SemanticActivationRootPublication semantic_activation_root_publication;
static uint64 semantic_activation_root_publication_generation;

static uint64 semantic_activation_ack_ingress_result_count[3];

StaticAssertDecl(sizeof(SemanticActivationAckTuple) == CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES,
				 "semantic activation ACK tuple must remain 64 bytes");
StaticAssertDecl(sizeof(ClusterSemanticActivationAckTableV1)
					 == CLUSTER_SEMANTIC_ACTIVATION_ACK_TABLE_BYTES,
				 "semantic activation ACK table must retain its declared size");
StaticAssertDecl(sizeof(SemanticActivationAckIngressItem) == 168,
				 "semantic activation ACK ingress item must remain 168 bytes");
StaticAssertDecl(sizeof(SemanticActivationAckIngress) == 43024,
				 "semantic activation ACK ingress must remain 43024 bytes");

static ClusterSemanticActivationAckTableV1 *SemanticActivationAckTable = NULL;
static bool semantic_activation_member_pgrd_read_mailbox_submit(
	const ClusterSemanticActivationAckTableV1 *expected_table, uint64 *out_request_seq);

/* RF-ROOT P7 (contract): bit22 cutover round — member-side OPEN_APPLIED
 * stage apply.  Round-parameterized (member set driven by the ACK table,
 * target must carry bit22); deliberately does NOT reuse the R4
 * four-member hardcoded checks (contract option A). */
static bool semantic_activation_ack_member_open_applied_image_current(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self);
static bool semantic_activation_ack_member_bit22_stage_image_current(
	const ClusterSemanticActivationAckTableV1 *image, uint32 stage,
	SemanticActivationAckTuple *out_self);
static bool semantic_activation_ack_lmon_progress_member_open_applied(
	const ClusterSemanticActivationAckTableV1 *before);
static bool semantic_activation_ack_lmon_finish_member_open_applied(
	const ClusterSemanticActivationAckTableV1 *before, bool latch_applied);
static bool semantic_activation_ack_lmon_finish_member_prepared(
	const ClusterSemanticActivationAckTableV1 *before,
	ClusterSemanticActivationResult callback_result);
static bool semantic_activation_ack_member_prepared_image_current_bit22(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self);
static bool semantic_activation_ack_lmon_send_bit22_prepared_requests(uint32 stage);
static bool semantic_activation_ack_lmon_bit22_commit_applied_begin(
	const ClusterSemanticActivationAckTableV1 *before, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word);
static bool semantic_activation_ack_lmon_bit22_open_applied_begin(
	const ClusterSemanticActivationAckTableV1 *before, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word);
static bool semantic_activation_ack_lmon_bit22_advance(void);
static bool semantic_activation_ack_lmon_progress_member_commit_applied_bit22(
	const ClusterSemanticActivationAckTableV1 *before);
static bool semantic_activation_ack_lmon_progress_member_barrier_bit22(
	const ClusterSemanticActivationAckTableV1 *before);

static void semantic_activation_ack_ingress_init(SemanticActivationAckIngress *ingress)
	pg_attribute_unused();
static uint32 semantic_activation_ack_ingress_pending(const SemanticActivationAckIngress *ingress)
	pg_attribute_unused();
static bool semantic_activation_ack_ingress_push(SemanticActivationAckIngress *ingress,
												 const SemanticActivationAckIngressItem *item)
	pg_attribute_unused();
static bool semantic_activation_ack_ingress_poll(SemanticActivationAckIngress *ingress,
												 SemanticActivationAckIngressItem *out)
	pg_attribute_unused();
static SemanticActivationAckSendResult semantic_activation_ack_pending_send_note_result(
	SemanticActivationAckPendingSend *pending, int32 dest_node_id, ClusterICSendResult send_result)
	pg_attribute_unused();
static bool semantic_activation_ack_pending_send_begin_positive(
	SemanticActivationAckPendingSend *pending, const ClusterSemanticActivationAckWireV1 *request,
	int32 local_node_id, const SemanticActivationAckTuple *self) pg_attribute_unused();
static bool semantic_activation_ack_pending_send_begin_refused(
	SemanticActivationAckPendingSend *pending, const SemanticActivationAckIngressItem *item,
	ClusterSemanticActivationResult reason) pg_attribute_unused();
static bool
semantic_activation_ack_lmon_begin_sample_round(const SemanticActivationUtilityRequest *request,
												const SemanticActivationAdmissionSnapshot *snapshot)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_submit_prepare(const SemanticActivationUtilityRequest *request,
											const SemanticActivationAdmissionSnapshot *snapshot)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_install_prepare(const SemanticActivationUtilityRequest *request)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_submit_commit(const SemanticActivationUtilityRequest *request,
										   const ClusterSemanticActivationRecord *prepare)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_install_commit(const SemanticActivationUtilityRequest *request)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_install_open(const SemanticActivationUtilityRequest *request)
	pg_attribute_unused();
static bool
semantic_activation_ack_lmon_begin_barrier_round(const SemanticActivationUtilityRequest *request,
												 const ClusterSemanticActivationRecord *prepare)
	pg_attribute_unused();
static bool semantic_activation_snapshot(SemanticActivationAdmissionSnapshot *snapshot);
static SemanticActivationAckIngressResult
semantic_activation_ack_ingress_receive(SemanticActivationAckIngress *ingress,
										const ClusterICEnvelope *env, const void *payload,
										uint32 payload_length, int32 local_receiver_node_id,
										uint64 current_epoch) pg_attribute_unused();
static bool semantic_activation_ack_remote_tuple(const SemanticActivationAckIngressItem *item,
												 uint64 current_members_lo,
												 uint64 current_members_hi, uint64 current_epoch,
												 int32 current_coordinator_node,
												 SemanticActivationAckTuple *out)
	pg_attribute_unused();
static bool semantic_activation_ack_self_tuple(int32 local_node_id, uint32 local_capability_word,
											   uint64 transition_epoch, uint64 record_generation,
											   SemanticActivationAckTuple *out)
	pg_attribute_unused();
static bool semantic_activation_ack_complete_image_current(
	const ClusterSemanticActivationAckTableV1 *image, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	int32 local_node_id, uint32 local_capability_word) pg_attribute_unused();
static ClusterSemanticResourceXPeerOpenResult
semantic_activation_ack_expected_image_check(const ClusterSemanticActivationAckTableV1 *image,
											 uint64 current_members_lo, uint64 current_members_hi,
											 uint64 current_epoch, int32 current_coordinator_node,
											 int32 local_node_id, uint32 local_capability_word);
static bool semantic_activation_lmon_utility_round_retained(void);
static bool semantic_activation_ack_current_authority(int32 local_node_id, uint64 *out_members_lo,
													  uint64 *out_members_hi,
													  uint64 *out_formation_epoch,
													  int32 *out_coordinator_node)
	pg_attribute_unused();
static bool semantic_activation_ack_terminal_identity_not_contradicted(
	const ClusterSemanticActivationAckTableV1 *image);
static bool semantic_activation_ack_member_present(uint64 members_lo, uint64 members_hi,
												   int32 node_id);
static bool
semantic_activation_ack_wire_value_valid(const ClusterSemanticActivationAckWireV1 *message);
static bool semantic_activation_bytes_are_zero(const uint8 *bytes, Size len);
static bool semantic_activation_ack_sample_digest(const ClusterSemanticActivationAckTableV1 *image,
												  uint64 *digest_out);
static bool semantic_activation_first_writer_live(void);
static bool semantic_activation_r4_initial_clean_sample_basis(uint64 expected_generation,
															  bool coordinator_only);
static bool semantic_activation_round_descriptor(
	uint64 source_feature_bitmap, uint64 target_feature_bitmap, uint64 rollback_feature_bitmap,
	const ClusterSemanticActivationDescriptor **descriptor_out, uint32 *required_caps_out);
static bool semantic_activation_ack_round_required_caps(uint64 source_feature_bitmap,
														uint64 target_feature_bitmap,
														uint64 rollback_feature_bitmap,
														uint32 *required_caps_out);
static bool semantic_activation_ack_member_prepared_image_current(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self);
static void semantic_activation_ack_lmon_invalidate_active(void);

static void
semantic_activation_ack_ingress_init(SemanticActivationAckIngress *ingress)
{
	if (ingress != NULL)
		memset(ingress, 0, sizeof(*ingress));
}

static uint32
semantic_activation_ack_ingress_pending(const SemanticActivationAckIngress *ingress)
{
	uint64 pending;

	if (ingress == NULL)
		return 0;
	pending = ingress->producer_seq - ingress->consumer_seq;
	if (pending > CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		return 0;
	return (uint32)pending;
}

static bool
semantic_activation_ack_ingress_push(SemanticActivationAckIngress *ingress,
									 const SemanticActivationAckIngressItem *item)
{
	uint64 pending;

	if (ingress == NULL || item == NULL)
		return false;
	pending = ingress->producer_seq - ingress->consumer_seq;
	if (pending >= CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		return false;
	ingress->items[ingress->producer_seq % CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY]
		= *item;
	ingress->producer_seq++;
	return true;
}

static bool
semantic_activation_ack_ingress_peek(const SemanticActivationAckIngress *ingress,
									 SemanticActivationAckIngressItem *out)
{
	if (ingress == NULL || out == NULL || semantic_activation_ack_ingress_pending(ingress) == 0)
		return false;
	*out = ingress->items[ingress->consumer_seq % CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY];
	return true;
}

static bool
semantic_activation_ack_ingress_poll(SemanticActivationAckIngress *ingress,
									 SemanticActivationAckIngressItem *out)
{
	uint64 pending;

	if (ingress == NULL || out == NULL)
		return false;
	pending = ingress->producer_seq - ingress->consumer_seq;
	if (pending == 0 || pending > CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		return false;
	*out = ingress->items[ingress->consumer_seq % CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY];
	ingress->consumer_seq++;
	return true;
}

static SemanticActivationAckSendResult
semantic_activation_ack_pending_send_note_result(SemanticActivationAckPendingSend *pending,
												 int32 dest_node_id,
												 ClusterICSendResult send_result)
{
	uint64 member_bit;
	uint64 *pending_members;

	if (pending == NULL || pending->invalidated || dest_node_id < 0
		|| dest_node_id >= CLUSTER_MAX_NODES)
		return SEMANTIC_ACTIVATION_ACK_SEND_REJECTED;
	if (dest_node_id < 64) {
		member_bit = UINT64_C(1) << dest_node_id;
		pending_members = &pending->pending_members_lo;
	} else {
		member_bit = UINT64_C(1) << (dest_node_id - 64);
		pending_members = &pending->pending_members_hi;
	}
	if ((*pending_members & member_bit) == 0)
		return SEMANTIC_ACTIVATION_ACK_SEND_REJECTED;

	switch (send_result) {
	case CLUSTER_IC_SEND_DONE:
	case CLUSTER_IC_SEND_WOULD_BLOCK:
		*pending_members &= ~member_bit;
		return SEMANTIC_ACTIVATION_ACK_SEND_ADMITTED;
	case CLUSTER_IC_SEND_NOT_ADMITTED:
		return SEMANTIC_ACTIVATION_ACK_SEND_RETAINED;
	case CLUSTER_IC_SEND_HARD_ERROR:
		pending->pending_members_lo = 0;
		pending->pending_members_hi = 0;
		pending->invalidated = true;
		return SEMANTIC_ACTIVATION_ACK_SEND_INVALIDATED;
	}
	return SEMANTIC_ACTIVATION_ACK_SEND_REJECTED;
}

static bool
semantic_activation_ack_pending_send_begin_positive(
	SemanticActivationAckPendingSend *pending, const ClusterSemanticActivationAckWireV1 *request,
	int32 local_node_id, const SemanticActivationAckTuple *self)
{
	SemanticActivationAckPendingSend candidate;
	uint64 self_bit;

	if (pending == NULL || request == NULL || self == NULL || local_node_id < 0
		|| local_node_id >= CLUSTER_MAX_NODES || self->node_id != (uint32)local_node_id)
		return false;
	memset(&candidate, 0, sizeof(candidate));
	candidate.message = *request;
	candidate.message.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
	candidate.message.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK;
	candidate.message.reason = CLUSTER_SEMANTIC_ACTIVATION_OK;
	candidate.message.member_node = (uint32)local_node_id;
	candidate.message.boot_id = self->boot_id;
	candidate.message.admitted_incarnation = self->admitted_incarnation;
	candidate.message.capability_word = self->capability_word;
	candidate.pending_members_lo = request->admitted_members_lo;
	candidate.pending_members_hi = request->admitted_members_hi;
	self_bit = UINT64_C(1) << (local_node_id < 64 ? local_node_id : local_node_id - 64);
	if (local_node_id < 64)
		candidate.pending_members_lo &= ~self_bit;
	else
		candidate.pending_members_hi &= ~self_bit;
	if (!semantic_activation_ack_wire_value_valid(&candidate.message))
		return false;
	*pending = candidate;
	return true;
}

/*
 * Build the existing-wire, authority-neutral reply for an initial R4 SAMPLE
 * that reached this LMON before an exact four-member admission snapshot.
 * The ingress item carries the authenticated coordinator connection sample;
 * retaining the send does not install an ACK table row or create a deadline.
 */
static bool
semantic_activation_ack_pending_send_begin_refused(SemanticActivationAckPendingSend *pending,
												   const SemanticActivationAckIngressItem *item,
												   ClusterSemanticActivationResult reason)
{
	SemanticActivationAckPendingSend candidate;
	const ClusterSemanticActivationAckWireV1 *request;
	uint64 coordinator_bit;
	int32 local_node_id;

	if (pending == NULL || item == NULL || reason != CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED)
		return false;
	request = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(request)
		|| request->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| request->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| request->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| request->coordinator_node != UINT32_C(0) || item->authenticated_source_node_id != 0
		|| local_node_id <= 0 || local_node_id >= 4 || request->member_node != (uint32)local_node_id
		|| request->admitted_members_lo != UINT64_C(0x0f) || request->admitted_members_hi != 0
		|| request->source_feature_bitmap != 0
		|| request->target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| request->rollback_feature_bitmap != 0 || request->capability_sample_digest != 0
		|| item->sampled_capability_generation == 0)
		return false;

	memset(&candidate, 0, sizeof(candidate));
	candidate.message = *request;
	candidate.message.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK;
	candidate.message.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED;
	candidate.message.reason = (uint32)reason;
	candidate.message.member_node = (uint32)local_node_id;
	candidate.message.boot_id = 0;
	candidate.message.admitted_incarnation = 0;
	candidate.message.capability_word = 0;
	coordinator_bit = UINT64_C(1) << request->coordinator_node;
	candidate.pending_members_lo = coordinator_bit;
	candidate.refusal_connection_generation = item->sampled_capability_generation;
	if (!semantic_activation_ack_wire_value_valid(&candidate.message))
		return false;

	/* The already-admitted exact refusal remains the duplicate receipt. */
	if (!pending->invalidated && pending->message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		&& pending->message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED
		&& memcmp(&pending->message, &candidate.message, sizeof(candidate.message)) == 0
		&& pending->refusal_connection_generation == candidate.refusal_connection_generation)
		return true;
	if (pending->invalidated || pending->pending_members_lo != 0
		|| pending->pending_members_hi != 0)
		return false;
	*pending = candidate;
	return true;
}

static SemanticActivationAckIngressResult
semantic_activation_ack_ingress_receive(SemanticActivationAckIngress *ingress,
										const ClusterICEnvelope *env, const void *payload,
										uint32 payload_length, int32 local_receiver_node_id,
										uint64 current_epoch)
{
	ClusterSemanticActivationAckWireV1 message;
	SemanticActivationAckIngressItem item;
	uint32 capability_word;
	uint32 capability_generation;
	uint32 required_caps;
	uint64 pending;
	bool local_is_admitted;
	int32 authenticated_source_node_id;

	if (ingress == NULL || env == NULL || payload == NULL
		|| payload_length != CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES
		|| env->payload_length != CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES
		|| env->msg_type != PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1 || local_receiver_node_id < 0
		|| local_receiver_node_id >= CLUSTER_MAX_NODES || env->source_node_id >= CLUSTER_MAX_NODES
		|| env->source_node_id == (uint32)local_receiver_node_id
		|| env->dest_node_id != (uint32)local_receiver_node_id || env->epoch != current_epoch
		|| !cluster_semantic_activation_ack_wire_decode((const uint8 *)payload, &message)
		|| message.transition_epoch != env->epoch)
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;

	authenticated_source_node_id = (int32)env->source_node_id;
	local_is_admitted
		= local_receiver_node_id < 64
			  ? (message.admitted_members_lo & (UINT64_C(1) << local_receiver_node_id)) != 0
			  : (message.admitted_members_hi & (UINT64_C(1) << (local_receiver_node_id - 64))) != 0;
	if (!local_is_admitted)
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;

	if (message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST) {
		if (message.coordinator_node != env->source_node_id
			|| message.member_node != (uint32)local_receiver_node_id)
			return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	} else if (message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK) {
		if (message.member_node != env->source_node_id)
			return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
		if (message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK) {
			if (message.boot_id != message.admitted_incarnation)
				return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
		} else if (message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED) {
			if (message.coordinator_node != (uint32)local_receiver_node_id)
				return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
		} else
			return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	} else
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;

	if (!semantic_activation_ack_round_required_caps(
			message.source_feature_bitmap, message.target_feature_bitmap,
			message.rollback_feature_bitmap, &required_caps))
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	if (!cluster_sf_peer_capability_word_sample(authenticated_source_node_id, required_caps,
												&capability_word, &capability_generation)
		|| capability_generation == 0
		|| (message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
			&& message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
			&& message.capability_word != capability_word))
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;

	pending = ingress->producer_seq - ingress->consumer_seq;
	if (pending > CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	if (pending == CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		return SEMANTIC_ACTIVATION_ACK_INGRESS_FULL;

	memset(&item, 0, sizeof(item));
	item.message = message;
	item.authenticated_source_node_id = authenticated_source_node_id;
	item.local_receiver_node_id = local_receiver_node_id;
	item.sampled_capability_word = capability_word;
	item.sampled_capability_generation = capability_generation;
	if (!semantic_activation_ack_ingress_push(ingress, &item))
		return SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	return SEMANTIC_ACTIVATION_ACK_INGRESS_ENQUEUED;
}

static bool
semantic_activation_ack_remote_tuple(const SemanticActivationAckIngressItem *item,
									 uint64 current_members_lo, uint64 current_members_hi,
									 uint64 current_epoch, int32 current_coordinator_node,
									 SemanticActivationAckTuple *out)
{
	SemanticActivationAckTuple tuple;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	int32 source_node;
	bool source_is_admitted;
	bool coordinator_is_admitted;

	if (item == NULL || out == NULL || current_coordinator_node < 0
		|| current_coordinator_node >= CLUSTER_MAX_NODES
		|| (current_members_lo == 0 && current_members_hi == 0))
		return false;
	message = &item->message;
	if (!semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps))
		return false;
	source_node = item->authenticated_source_node_id;
	if (source_node < 0 || source_node >= CLUSTER_MAX_NODES
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   item->local_receiver_node_id)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)source_node
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch || message->boot_id == 0
		|| message->boot_id != message->admitted_incarnation
		|| item->sampled_capability_generation == 0
		|| item->sampled_capability_word != message->capability_word
		|| (item->sampled_capability_word & required_caps) != required_caps)
		return false;

	source_is_admitted = source_node < 64
							 ? (current_members_lo & (UINT64_C(1) << source_node)) != 0
							 : (current_members_hi & (UINT64_C(1) << (source_node - 64))) != 0;
	coordinator_is_admitted
		= current_coordinator_node < 64
			  ? (current_members_lo & (UINT64_C(1) << current_coordinator_node)) != 0
			  : (current_members_hi & (UINT64_C(1) << (current_coordinator_node - 64))) != 0;
	if (!source_is_admitted || !coordinator_is_admitted
		|| cluster_membership_get_state(source_node) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(source_node)
			   != message->admitted_incarnation
		|| !cluster_sf_peer_capability_generation_matches(source_node, required_caps,
														  item->sampled_capability_generation))
		return false;

	memset(&tuple, 0, sizeof(tuple));
	tuple.node_id = (uint32)source_node;
	tuple.boot_id = message->boot_id;
	tuple.admitted_incarnation = message->admitted_incarnation;
	tuple.control_connection_generation = (uint64)item->sampled_capability_generation;
	tuple.capability_word = item->sampled_capability_word;
	tuple.capability_generation = (uint64)item->sampled_capability_generation;
	tuple.transition_epoch = message->transition_epoch;
	tuple.record_generation = message->record_generation;
	*out = tuple;
	return true;
}

static bool
semantic_activation_ack_self_tuple(int32 local_node_id, uint32 local_capability_word,
								   uint64 transition_epoch, uint64 record_generation,
								   SemanticActivationAckTuple *out)
{
	SemanticActivationAckTuple tuple;
	uint64 self_incarnation;

	if (out == NULL || local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| record_generation == 0
		|| (local_capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
			   != CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
		return false;
	self_incarnation = cluster_qvotec_get_self_incarnation();
	if (self_incarnation == 0
		|| cluster_membership_get_state(local_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(local_node_id) != self_incarnation)
		return false;

	memset(&tuple, 0, sizeof(tuple));
	tuple.node_id = (uint32)local_node_id;
	tuple.boot_id = self_incarnation;
	tuple.admitted_incarnation = self_incarnation;
	tuple.control_connection_generation = self_incarnation;
	tuple.capability_word = local_capability_word;
	tuple.capability_generation = self_incarnation;
	tuple.transition_epoch = transition_epoch;
	tuple.record_generation = record_generation;
	*out = tuple;
	return true;
}

static bool
semantic_activation_ack_current_authority_internal(
	int32 local_node_id, uint64 *out_members_lo, uint64 *out_members_hi,
	uint64 *out_formation_epoch, int32 *out_coordinator_node,
	const ClusterSemanticActivationRecord *stop_record, const uint8 *stop_root)
{
	uint64 members_lo;
	uint64 members_hi;
	uint64 formation_epoch;
	uint64 current_epoch;
	int32 coordinator_node = -1;
	int32 node;
	bool local_is_member;

	if (out_members_lo == NULL || out_members_hi == NULL || out_formation_epoch == NULL
		|| out_coordinator_node == NULL)
		return false;
	*out_members_lo = 0;
	*out_members_hi = 0;
	*out_formation_epoch = 0;
	*out_coordinator_node = -1;
	if (local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES || !cluster_qvotec_in_quorum()
		|| !(stop_record != NULL
				 ? cluster_reconfig_normal_stop_snapshot_admitted_membership(
					   stop_record, stop_root, &members_lo, &members_hi, &formation_epoch)
				 : cluster_reconfig_lmon_snapshot_admitted_membership(&members_lo, &members_hi,
																	  &formation_epoch))
		|| members_lo == 0 || members_hi != 0 || (members_lo & ~UINT64_C(0x0000ffff)) != 0)
		return false;

	current_epoch = cluster_epoch_get_current();
	local_is_member = local_node_id < 64
						  ? (members_lo & (UINT64_C(1) << local_node_id)) != 0
						  : (members_hi & (UINT64_C(1) << (local_node_id - 64))) != 0;
	if (!local_is_member || formation_epoch != current_epoch
		|| cluster_membership_get_state(local_node_id) != CLUSTER_MEMBER_MEMBER)
		return false;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool is_member = node < 64 ? (members_lo & (UINT64_C(1) << node)) != 0
								   : (members_hi & (UINT64_C(1) << (node - 64))) != 0;

		if (is_member) {
			coordinator_node = node;
			break;
		}
	}
	if (coordinator_node < 0
		|| cluster_membership_get_state(coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| !cluster_qvotec_in_quorum() || cluster_epoch_get_current() != current_epoch)
		return false;

	*out_members_lo = members_lo;
	*out_members_hi = members_hi;
	*out_formation_epoch = formation_epoch;
	*out_coordinator_node = coordinator_node;
	return true;
}

static bool
semantic_activation_ack_current_authority(int32 local_node_id, uint64 *out_members_lo,
										  uint64 *out_members_hi, uint64 *out_formation_epoch,
										  int32 *out_coordinator_node)
{
	return semantic_activation_ack_current_authority_internal(local_node_id, out_members_lo,
															  out_members_hi, out_formation_epoch,
															  out_coordinator_node, NULL, NULL);
}

/*
 * A failed coherent snapshot is not by itself contradictory: QVOTEC may be
 * between publications.  Before retaining a completed OPEN carrier, however,
 * reject every contradiction that is already observable without inventing a
 * replacement authority.  A later consumer still needs the normal coherent
 * snapshot and complete-image revalidation before using the carrier.
 */
static bool
semantic_activation_ack_identity_not_contradicted(const ClusterSemanticActivationAckTableV1 *image,
												  bool reject_extra_members)
{
	uint64 snapshot_members_lo = 0;
	uint64 snapshot_members_hi = 0;
	uint64 snapshot_epoch = 0;
	int node;

	if (image == NULL || (image->expected_members_lo == 0 && image->expected_members_hi == 0)
		|| cluster_epoch_get_current() != image->transition_epoch)
		return false;

	/* A successfully captured snapshot is positive evidence.  If its exact
	 * identity differs, this is drift rather than temporary unavailability. */
	if (cluster_reconfig_lmon_snapshot_admitted_membership(&snapshot_members_lo,
														   &snapshot_members_hi, &snapshot_epoch)
		&& (snapshot_members_lo != image->expected_members_lo
			|| snapshot_members_hi != image->expected_members_hi
			|| snapshot_epoch != image->transition_epoch))
		return false;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool expected_member = semantic_activation_ack_member_present(
			image->expected_members_lo, image->expected_members_hi, node);
		ClusterMembershipState state = cluster_membership_get_state(node);

		if (!expected_member) {
			if (reject_extra_members && state == CLUSTER_MEMBER_MEMBER)
				return false;
			continue;
		}
		if (state != CLUSTER_MEMBER_MEMBER || image->expected[node].node_id != (uint32)node
			|| image->expected[node].admitted_incarnation == 0
			|| cluster_membership_get_last_admitted_incarnation(node)
				   != image->expected[node].admitted_incarnation)
			return false;

		if (node == cluster_node_id) {
			uint64 self_incarnation = cluster_qvotec_get_self_incarnation();

			if (self_incarnation != 0 && self_incarnation != image->expected[node].boot_id)
				return false;
		} else {
			uint64 observed_incarnation = 0;
			uint64 observed_generation = 0;

			if (cluster_reconfig_get_observed_slot(node, &observed_incarnation,
												   &observed_generation)
				&& (observed_generation == 0
					|| observed_incarnation != image->expected[node].boot_id
					|| cluster_reconfig_get_observed_epoch(node) != image->transition_epoch))
				return false;
		}
	}

	return true;
}

static bool
semantic_activation_ack_terminal_identity_not_contradicted(
	const ClusterSemanticActivationAckTableV1 *image)
{
	return semantic_activation_ack_identity_not_contradicted(image, true);
}

void
cluster_semantic_activation_ack_handler(const ClusterICEnvelope *env, const void *payload)
{
	SemanticActivationAckIngressResult result;
	uint32 payload_length = env != NULL ? env->payload_length : 0;

	/* Version 3 never enters the original activation/restart ring. Its
	 * bounded slots retain the actual CONTROL dispatch provenance. */
	if (payload != NULL && payload_length == CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES
		&& ((const uint8 *)payload)[4] == 3 && ((const uint8 *)payload)[5] == 0) {
		(void)semantic_control_rebind_ingress(env, payload);
		return;
	}
	result = semantic_activation_ack_ingress_receive(&semantic_activation_ack_local_ingress, env,
													 payload, payload_length, cluster_node_id,
													 cluster_epoch_get_current());
	if (result < SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED
		|| result > SEMANTIC_ACTIVATION_ACK_INGRESS_FULL)
		result = SEMANTIC_ACTIVATION_ACK_INGRESS_REJECTED;
	if (semantic_activation_ack_ingress_result_count[result] != UINT64_MAX)
		semantic_activation_ack_ingress_result_count[result]++;
}

/*
 * cluster_semantic_activation_ack_complete_matches -- RF-ROOT P7 G3: the R4
 * cutover coordinator proof.  True iff the ACK table is COMPLETE (every
 * expected member observed == expected) AND bound to the exact round
 * identity passed by the caller (transition epoch, prepare generation,
 * member set, source/target feature bitmaps, capability sample digest) AND
 * standing at (or beyond) minimum_stage.  The round binding prevents a
 * stale table from a previous attempt from authorizing a new round; the
 * COMPLETE check is the all-member-ACK fact the bit22 cutover requires
 * (STOP-01 §17.7 W6 clause 3 binding).  minimum_stage distinguishes the
 * create proof (SAMPLE-round COMPLETE suffices to land PREPARED) from the
 * activate proof (only the PREPARED-stage all-member ACK is the CLOSED
 * binding that opens bit22).
 */
static bool semantic_activation_ack_table_snapshot(ClusterSemanticActivationAckTableV1 *out);

bool
cluster_semantic_activation_ack_complete_matches(
	uint64 transition_epoch, uint64 record_generation, uint64 expected_members_lo,
	uint64 expected_members_hi, uint64 source_feature_bitmap, uint64 target_feature_bitmap,
	uint64 capability_sample_digest, ClusterSemanticActivationAckStage minimum_stage)
{
	ClusterSemanticActivationAckTableV1 current;

	if (minimum_stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| minimum_stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		return false;
	if (!semantic_activation_ack_table_snapshot(&current))
		return false;
	if ((current.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) == 0)
		return false;
	if (current.stage < minimum_stage)
		return false;
	return current.transition_epoch == transition_epoch
		   && current.record_generation == record_generation
		   && current.expected_members_lo == expected_members_lo
		   && current.expected_members_hi == expected_members_hi
		   && current.observed_members_lo == current.expected_members_lo
		   && current.observed_members_hi == current.expected_members_hi
		   && current.source_feature_bitmap == source_feature_bitmap
		   && current.target_feature_bitmap == target_feature_bitmap
		   && current.capability_sample_digest == capability_sample_digest;
}

static bool semantic_activation_ack_table_snapshot(ClusterSemanticActivationAckTableV1 *out);

static bool
semantic_activation_ack_table_snapshot(ClusterSemanticActivationAckTableV1 *out)
{
	ClusterSemanticActivationAckTableV1 candidate;
	uint64 seq_before;
	uint64 seq_after;
	int attempt;

	if (SemanticActivationAckTable == NULL || out == NULL)
		return false;
	for (attempt = 0; attempt < 3; attempt++) {
		seq_before = pg_atomic_read_u64(&SemanticActivationAckTable->publication_seq);
		if ((seq_before & UINT64_C(1)) != 0)
			continue;
		pg_read_barrier();
		memcpy(&candidate, SemanticActivationAckTable, sizeof(candidate));
		pg_read_barrier();
		seq_after = pg_atomic_read_u64(&SemanticActivationAckTable->publication_seq);
		if (seq_before == seq_after && (seq_after & UINT64_C(1)) == 0) {
			memcpy(out, &candidate, sizeof(candidate));
			return true;
		}
	}
	return false;
}

static bool semantic_activation_ack_table_publish(const ClusterSemanticActivationAckTableV1 *image)
	pg_attribute_unused();
static bool semantic_activation_ack_matches(const SemanticActivationAckTuple *observed,
											const SemanticActivationAckTuple *expected);
static bool semantic_activation_full_ack_table_matches(
	const SemanticActivationAckTuple observed[CLUSTER_MAX_NODES], uint64 observed_members_lo,
	uint64 observed_members_hi, const SemanticActivationAckTuple expected[CLUSTER_MAX_NODES],
	uint64 expected_members_lo, uint64 expected_members_hi);
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_apply_item(const SemanticActivationAckIngressItem *item,
										uint64 current_members_lo, uint64 current_members_hi,
										uint64 current_epoch, int32 current_coordinator_node)
	pg_attribute_unused();
static SemanticActivationAckConsumeResult semantic_activation_ack_lmon_install_authorized_request(
	const SemanticActivationAckIngressItem *item, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word) pg_attribute_unused();
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_sample_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word) pg_attribute_unused();
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_barrier_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word) pg_attribute_unused();
/*
 * semantic_activation_ack_lmon_accept_current_barrier_request_bit22 --
 * RF-ROOT P9 verification (verified implementation): member-side acceptance of the
 * bit22 cutover round's BARRIER REQUEST.  Unlike the R4 accept (SAMPLE ->
 * BARRIER, four-member shape), the bit22 member table is built directly
 * from the wire message: stage BARRIER, round identity from the message,
 * expected tuples = self (voting-slot incarnation) + peers (observed
 * voting-slot incarnation — the presented identity; a fresh 2-node
 * cluster has no JCMK floor).  Capability generation 0 is legal (initial
 * tier1 connection).  Idempotent on a matching BARRIER table.
 */
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_barrier_request_bit22(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 local_capability_word;
	int32 local_node_id;
	int node;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_coordinator_node < 0 || current_coordinator_node >= CLUSTER_MAX_NODES
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| (message->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| (item->sampled_capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
			   != CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
		|| snapshot->transition_closed || snapshot->formation_epoch != current_epoch
		|| snapshot->record_generation == UINT64_MAX
		|| message->record_generation != snapshot->record_generation + 1
		|| snapshot->active_bits != message->source_feature_bitmap || snapshot->active_bits != 0
		|| message->rollback_feature_bitmap != 0)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	if (current.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		&& current.expected_members_lo == message->admitted_members_lo
		&& current.expected_members_hi == message->admitted_members_hi
		&& current.transition_epoch == message->transition_epoch
		&& current.record_generation == message->record_generation)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;

	local_capability_word = cluster_ic_local_capability_word();
	memset(&next, 0, sizeof(next));
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	next.coordinator_node = message->coordinator_node;
	next.round_nonce = message->round_nonce;
	next.transition_epoch = message->transition_epoch;
	next.record_generation = message->record_generation;
	next.expected_members_lo = message->admitted_members_lo;
	next.expected_members_hi = message->admitted_members_hi;
	next.source_feature_bitmap = message->source_feature_bitmap;
	next.target_feature_bitmap = message->target_feature_bitmap;
	next.rollback_feature_bitmap = message->rollback_feature_bitmap;
	next.capability_sample_digest = message->capability_sample_digest;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		SemanticActivationAckTuple tuple;

		if (!semantic_activation_ack_member_present(next.expected_members_lo,
													next.expected_members_hi, node))
			continue;
		if (node == local_node_id) {
			if (!semantic_activation_ack_self_tuple(node, local_capability_word,
													next.transition_epoch, next.record_generation,
													&next.expected[node]))
				return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
			continue;
		}
		{
			uint64 peer_admitted;
			uint32 peer_word = 0;
			uint32 peer_gen = 0;

			peer_admitted = cluster_membership_get_last_admitted_incarnation(node);
			if (peer_admitted == 0
				|| !cluster_sf_peer_capability_word_sample(
					node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS, &peer_word, &peer_gen)
				|| peer_gen == 0)
				return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
			memset(&tuple, 0, sizeof(tuple));
			tuple.node_id = (uint32)node;
			tuple.boot_id = peer_admitted;
			tuple.admitted_incarnation = peer_admitted;
			tuple.control_connection_generation = (uint64)peer_gen;
			tuple.capability_word = peer_word;
			tuple.capability_generation = (uint64)peer_gen;
			tuple.transition_epoch = next.transition_epoch;
			tuple.record_generation = next.record_generation;
			next.expected[node] = tuple;
		}
	}
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static bool
semantic_activation_ack_expected_image_current(const ClusterSemanticActivationAckTableV1 *image,
											   uint64 current_members_lo, uint64 current_members_hi,
											   uint64 current_epoch, int32 current_coordinator_node,
											   int32 local_node_id, uint32 local_capability_word);

/*
 * semantic_activation_ack_lmon_accept_current_request_bit22 -- RF-ROOT
 * P9 verification (cold-formation): member-side acceptance of the bit22
 * cutover round's PREPARED / COMMIT_APPLIED / OPEN_APPLIED REQUESTs —
 * the round-parameterized twin of the R4 four-member hardcoded accepts
 * (which reject any non-0x0f member set / non-R4 target).  The member's
 * table at each stage observes ONLY itself (the coordinator's observation
 * is coordinator-local), so the previous-stage check is: stage + round
 * identity + EXPECTED_VALID + observed == self-bit + self tuple ==
 * expected[self].  Generation semantics follow the R4 chain:
 *   PREPARED        request gen == snapshot gen        (current: BARRIER,   gen == snapshot gen)
 *   COMMIT_APPLIED  request gen == snapshot gen + 1    (current: PREPARED,   gen == snapshot gen)
 *   OPEN_APPLIED    request gen == snapshot gen + 2    (current: COMMIT_APPLIED, gen == snapshot gen + 1)
 * The source-close BARRIER COMPLETE publishes transition_closed via
 * semantic_activation_lmon_publish_gate (advance), so snapshot gen is the
 * closed-source generation.  The next table inherits the member set and
 * expected tuples from the current table, re-stamps their record
 * generation, clears observed (the member progress re-observes itself),
 * and re-validates through expected_image_current.  Fail-closed on any
 * mismatch; idempotent (DUPLICATE) when the table is already at the
 * requested stage with a matching round identity.
 */
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_request_bit22(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 stage;
	uint32 prev_stage;
	uint64 stage_gen_offset;
	uint64 prev_gen;
	uint64 self_bit;
	int32 local_node_id;
	int node;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	stage = message->stage;
	if (stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED) {
		prev_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
		stage_gen_offset = 0;
		prev_gen = snapshot->record_generation;
	} else if (stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED) {
		prev_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
		stage_gen_offset = 1;
		prev_gen = snapshot->record_generation;
	} else if (stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
		prev_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
		stage_gen_offset = 2;
		prev_gen = snapshot->record_generation + 1;
	} else
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	self_bit = UINT64_C(1) << local_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST || message->stage != stage
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_coordinator_node < 0 || current_coordinator_node >= CLUSTER_MAX_NODES
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| (message->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| (item->sampled_capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
			   != CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
		|| item->sampled_capability_generation == 0
		|| !cluster_sf_peer_capability_generation_matches(
			current_coordinator_node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS,
			item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || !snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch || snapshot->record_generation == UINT64_MAX
		|| snapshot->record_generation + stage_gen_offset != message->record_generation
		|| snapshot->active_bits != message->source_feature_bitmap || snapshot->active_bits != 0
		|| message->rollback_feature_bitmap != 0 || current.stage != prev_stage
		|| current.flags != CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != prev_gen
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest == 0
		|| current.capability_sample_digest != message->capability_sample_digest
		|| current.observed_members_lo != self_bit || current.observed_members_hi != 0
		|| !semantic_activation_ack_member_present(current.expected_members_lo,
												   current.expected_members_hi, local_node_id)
		|| !semantic_activation_ack_matches(&current.observed[local_node_id],
											&current.expected[local_node_id]))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	if (current.stage == stage)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;

	next = current;
	next.stage = stage;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.record_generation = message->record_generation;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	memset(next.observed, 0, sizeof(next.observed));
	for (node = 0; node < CLUSTER_MAX_NODES; node++)
		if (semantic_activation_ack_member_present(next.expected_members_lo,
												   next.expected_members_hi, node))
			next.expected[node].record_generation = message->record_generation;
	if (!semantic_activation_ack_expected_image_current(
			&next, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_prepared_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word) pg_attribute_unused();
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_commit_applied_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word) pg_attribute_unused();

static bool
semantic_activation_ack_table_publish(const ClusterSemanticActivationAckTableV1 *image)
{
	const Size payload_offset = offsetof(ClusterSemanticActivationAckTableV1, stage);
	uint64 seq;

	if (SemanticActivationAckTable == NULL || image == NULL)
		return false;
	seq = pg_atomic_read_u64(&SemanticActivationAckTable->publication_seq);
	if ((seq & UINT64_C(1)) != 0 || seq > UINT64_MAX - 2)
		return false;

	pg_atomic_write_u64(&SemanticActivationAckTable->publication_seq, seq + 1);
	pg_write_barrier();
	memcpy((uint8 *)SemanticActivationAckTable + payload_offset,
		   (const uint8 *)image + payload_offset,
		   sizeof(*SemanticActivationAckTable) - payload_offset);
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationAckTable->publication_seq, seq + 2);
	return true;
}

static bool
semantic_activation_ack_member_present(uint64 members_lo, uint64 members_hi, int32 node_id)
{
	if (node_id < 0 || node_id >= CLUSTER_MAX_NODES)
		return false;
	return node_id < 64 ? (members_lo & (UINT64_C(1) << node_id)) != 0
						: (members_hi & (UINT64_C(1) << (node_id - 64))) != 0;
}

static bool
semantic_activation_ack_tuple_structural(const SemanticActivationAckTuple *tuple, int32 node_id,
										 uint64 transition_epoch, uint64 record_generation,
										 uint32 required_caps)
{
	return tuple != NULL && node_id >= 0 && node_id < CLUSTER_MAX_NODES
		   && tuple->node_id == (uint32)node_id && tuple->boot_id != 0
		   && tuple->boot_id == tuple->admitted_incarnation
		   && tuple->control_connection_generation != 0
		   && (tuple->capability_word & required_caps) == required_caps
		   && tuple->capability_generation != 0 && tuple->transition_epoch == transition_epoch
		   && tuple->record_generation == record_generation;
}

static bool
semantic_activation_ack_image_structural(const ClusterSemanticActivationAckTableV1 *image)
{
	uint32 required_caps;
	int node;

	if (image == NULL
		|| !semantic_activation_ack_round_required_caps(
			image->source_feature_bitmap, image->target_feature_bitmap,
			image->rollback_feature_bitmap, &required_caps)
		|| (image->expected_members_lo == 0 && image->expected_members_hi == 0)
		|| image->observed_members_lo != image->expected_members_lo
		|| image->observed_members_hi != image->expected_members_hi)
		return false;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (!semantic_activation_ack_member_present(image->expected_members_lo,
													image->expected_members_hi, node))
			continue;
		if (!semantic_activation_ack_tuple_structural(&image->observed[node], node,
													  image->transition_epoch,
													  image->record_generation, required_caps))
			return false;
	}
	return true;
}

static bool
semantic_activation_ack_image_invalidate(ClusterSemanticActivationAckTableV1 *image)
{
	if (semantic_activation_restart.requested && !semantic_activation_restart.opened) {
		semantic_activation_restart_diagnostic_note(0, cluster_node_id,
													"SEMANTIC_ACK_ROUND_IDENTITY_INVALID", true);
		semantic_activation_restart.failed = true;
	}
	if (image == NULL)
		return false;
	memset(&semantic_activation_ack_local_stage_ahead, 0,
		   sizeof(semantic_activation_ack_local_stage_ahead));
	memset(&semantic_activation_ack_local_request_ahead, 0,
		   sizeof(semantic_activation_ack_local_request_ahead));
	image->flags = 0;
	image->expected_members_lo = 0;
	image->expected_members_hi = 0;
	image->observed_members_lo = 0;
	image->observed_members_hi = 0;
	memset(image->expected, 0, sizeof(image->expected));
	memset(image->observed, 0, sizeof(image->observed));
	return semantic_activation_ack_table_publish(image);
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_install_authorized_request(
	const SemanticActivationAckIngressItem *item, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckTuple self;
	const ClusterSemanticActivationAckWireV1 *message;
	const Size payload_offset = offsetof(ClusterSemanticActivationAckTableV1, stage);
	uint32 required_caps;
	int32 local_node_id;

	if (item == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_coordinator_node < 0 || current_coordinator_node >= CLUSTER_MAX_NODES
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| !semantic_activation_ack_self_tuple(local_node_id, local_capability_word, current_epoch,
											   message->record_generation, &self))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	/* An exact directed SAMPLE REQUEST is idempotent for the lifetime of its
	 * installed round.  Peer ACKs may already have populated observed rows;
	 * replay must not erase them or restart the local positive fan-out. */
	if (current.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		&& (current.expected_members_lo != 0 || current.expected_members_hi != 0)) {
		uint64 self_bit = UINT64_C(1) << (local_node_id < 64 ? local_node_id : local_node_id - 64);
		bool exact = current.coordinator_node == message->coordinator_node
					 && current.round_nonce == message->round_nonce
					 && current.expected_members_lo == message->admitted_members_lo
					 && current.expected_members_hi == message->admitted_members_hi
					 && current.transition_epoch == message->transition_epoch
					 && current.record_generation == message->record_generation
					 && current.source_feature_bitmap == message->source_feature_bitmap
					 && current.target_feature_bitmap == message->target_feature_bitmap
					 && current.rollback_feature_bitmap == message->rollback_feature_bitmap
					 && current.capability_sample_digest == message->capability_sample_digest
					 && (current.observed_members_lo & ~current.expected_members_lo) == 0
					 && (current.observed_members_hi & ~current.expected_members_hi) == 0
					 && (current.flags
						 & ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
							 | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
							== 0
					 && (local_node_id < 64 ? (current.observed_members_lo & self_bit) != 0
											: (current.observed_members_hi & self_bit) != 0)
					 && semantic_activation_ack_matches(&current.observed[local_node_id], &self);

		if (exact)
			return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
		return semantic_activation_ack_image_invalidate(&current)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}

	memset(&next, 0, sizeof(next));
	next.stage = message->stage;
	next.coordinator_node = message->coordinator_node;
	next.round_nonce = message->round_nonce;
	next.expected_members_lo = current_members_lo;
	next.expected_members_hi = current_members_hi;
	if (local_node_id < 64)
		next.observed_members_lo = UINT64_C(1) << local_node_id;
	else
		next.observed_members_hi = UINT64_C(1) << (local_node_id - 64);
	next.transition_epoch = message->transition_epoch;
	next.record_generation = message->record_generation;
	next.source_feature_bitmap = message->source_feature_bitmap;
	next.target_feature_bitmap = message->target_feature_bitmap;
	next.rollback_feature_bitmap = message->rollback_feature_bitmap;
	next.capability_sample_digest = message->capability_sample_digest;
	next.observed[local_node_id] = self;

	if (memcmp((const uint8 *)&current + payload_offset, (const uint8 *)&next + payload_offset,
			   sizeof(current) - payload_offset)
		== 0)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_apply_item(const SemanticActivationAckIngressItem *item,
										uint64 current_members_lo, uint64 current_members_hi,
										uint64 current_epoch, int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAckTuple tuple;
	const ClusterSemanticActivationAckWireV1 *message;
	uint64 member_bit;
	bool member_was_observed;
	int32 source_node;

	if (item == NULL || !semantic_activation_ack_table_snapshot(&image))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	if ((image.expected_members_lo == 0 && image.expected_members_hi == 0)
		|| image.stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| image.stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| image.round_nonce == 0)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_STALE;
	if (image.expected_members_lo != current_members_lo
		|| image.expected_members_hi != current_members_hi
		|| image.transition_epoch != current_epoch
		|| image.coordinator_node != (uint32)current_coordinator_node) {
		return semantic_activation_ack_image_invalidate(&image)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}

	message = &item->message;
	if (message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK || message->stage != image.stage
		|| message->coordinator_node != image.coordinator_node
		|| message->round_nonce != image.round_nonce
		|| message->admitted_members_lo != image.expected_members_lo
		|| message->admitted_members_hi != image.expected_members_hi
		|| message->transition_epoch != image.transition_epoch
		|| message->record_generation != image.record_generation
		|| message->source_feature_bitmap != image.source_feature_bitmap
		|| message->target_feature_bitmap != image.target_feature_bitmap
		|| message->rollback_feature_bitmap != image.rollback_feature_bitmap
		|| message->capability_sample_digest != image.capability_sample_digest
		|| memcmp(message->restart_binding, image.restart_binding, 32) != 0)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_STALE;
	if (message->result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED) {
		uint32 required_caps;
		bool exact_initial_r4_refusal
			= semantic_activation_ack_wire_value_valid(message)
			  && image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			  && image.source_feature_bitmap == 0
			  && image.target_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
			  && image.rollback_feature_bitmap == 0 && image.expected_members_lo == UINT64_C(0x0f)
			  && image.expected_members_hi == 0
			  && message->reason == CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED
			  && item->local_receiver_node_id == current_coordinator_node
			  && item->authenticated_source_node_id == (int32)message->member_node
			  && item->authenticated_source_node_id > 0 && item->authenticated_source_node_id < 4
			  && cluster_membership_get_state(item->authenticated_source_node_id)
					 == CLUSTER_MEMBER_MEMBER
			  && item->sampled_capability_generation != 0
			  && semantic_activation_ack_round_required_caps(
				  message->source_feature_bitmap, message->target_feature_bitmap,
				  message->rollback_feature_bitmap, &required_caps)
			  && (item->sampled_capability_word & required_caps) == required_caps
			  && cluster_sf_peer_capability_generation_matches(item->authenticated_source_node_id,
															   required_caps,
															   item->sampled_capability_generation);

		if (!semantic_activation_ack_image_invalidate(&image))
			return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
		if (exact_initial_r4_refusal)
			(void)semantic_activation_utility_mailbox_complete(
				message->round_nonce, CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED,
				CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, message->record_generation - 1);
		return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
	}
	if (message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
		|| !semantic_activation_ack_remote_tuple(item, current_members_lo, current_members_hi,
												 current_epoch, current_coordinator_node, &tuple)) {
		semantic_activation_restart_diagnostic_note(CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK,
													item->authenticated_source_node_id,
													"SEMANTIC_ACK_PEER_IDENTITY_INVALID", true);
		return semantic_activation_ack_image_invalidate(&image)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}

	source_node = item->authenticated_source_node_id;
	if (!semantic_activation_ack_member_present(image.expected_members_lo,
												image.expected_members_hi, source_node)) {
		return semantic_activation_ack_image_invalidate(&image)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}
	member_bit = UINT64_C(1) << (source_node < 64 ? source_node : source_node - 64);
	member_was_observed = source_node < 64 ? (image.observed_members_lo & member_bit) != 0
										   : (image.observed_members_hi & member_bit) != 0;
	if (member_was_observed) {
		if (semantic_activation_ack_matches(&image.observed[source_node], &tuple))
			return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
		return semantic_activation_ack_image_invalidate(&image)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}
	if (image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		&& !semantic_activation_restart_collecting(&image)
		&& ((image.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
			|| !semantic_activation_ack_matches(&image.expected[source_node], &tuple))) {
		return semantic_activation_ack_image_invalidate(&image)
				   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
				   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	}

	image.observed[source_node] = tuple;
	if (source_node < 64)
		image.observed_members_lo |= member_bit;
	else
		image.observed_members_hi |= member_bit;
	if (image.observed_members_lo == image.expected_members_lo
		&& image.observed_members_hi == image.expected_members_hi) {
		if (image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			|| semantic_activation_restart_collecting(&image)) {
			if (!semantic_activation_ack_image_structural(&image)) {
				return semantic_activation_ack_image_invalidate(&image)
						   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
						   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
			}
			memcpy(image.expected, image.observed, sizeof(image.expected));
			image.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
						  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
		} else if (semantic_activation_full_ack_table_matches(
					   image.observed, image.observed_members_lo, image.observed_members_hi,
					   image.expected, image.expected_members_lo, image.expected_members_hi))
			image.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
		else {
			return semantic_activation_ack_image_invalidate(&image)
					   ? SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED
					   : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
		}
	} else
		image.flags &= ~CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;

	return semantic_activation_ack_table_publish(&image) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														 : SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static bool
semantic_activation_ack_stage_ahead_identity_matches(const SemanticActivationAckIngressItem *left,
													 const SemanticActivationAckIngressItem *right)
{
	const ClusterSemanticActivationAckWireV1 *a;
	const ClusterSemanticActivationAckWireV1 *b;

	if (left == NULL || right == NULL)
		return false;
	a = &left->message;
	b = &right->message;
	return left->local_receiver_node_id == right->local_receiver_node_id && a->stage == b->stage
		   && a->coordinator_node == b->coordinator_node
		   && a->transition_epoch == b->transition_epoch
		   && a->record_generation == b->record_generation && a->round_nonce == b->round_nonce
		   && a->source_feature_bitmap == b->source_feature_bitmap
		   && a->target_feature_bitmap == b->target_feature_bitmap
		   && a->rollback_feature_bitmap == b->rollback_feature_bitmap
		   && a->admitted_members_lo == b->admitted_members_lo
		   && a->admitted_members_hi == b->admitted_members_hi
		   && a->capability_sample_digest == b->capability_sample_digest
		   && memcmp(a->restart_binding, b->restart_binding, 32) == 0;
}

static bool
semantic_activation_ack_stage_ahead_refusal_exact(const SemanticActivationAckIngressItem *item,
												  uint64 current_members_lo,
												  uint64 current_members_hi, uint64 current_epoch,
												  int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;
	const ClusterSemanticActivationAckWireV1 *message;
	const SemanticActivationAckTuple *expected;
	uint32 required_caps;
	uint64 expected_generation;
	int32 source_node;

	if (item == NULL || !semantic_activation_ack_table_snapshot(&image))
		return false;
	message = &item->message;
	source_node = item->authenticated_source_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED || source_node < 0
		|| source_node >= CLUSTER_MAX_NODES || source_node == item->local_receiver_node_id
		|| item->local_receiver_node_id != current_coordinator_node
		|| message->member_node != (uint32)source_node
		|| image.stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| image.stage >= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| message->stage != image.stage + 1 || image.coordinator_node != message->coordinator_node
		|| image.coordinator_node != (uint32)current_coordinator_node
		|| image.round_nonce != message->round_nonce
		|| image.expected_members_lo != current_members_lo
		|| image.expected_members_hi != current_members_hi
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| image.transition_epoch != current_epoch || message->transition_epoch != current_epoch
		|| image.source_feature_bitmap != message->source_feature_bitmap
		|| image.target_feature_bitmap != message->target_feature_bitmap
		|| image.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| image.capability_sample_digest != message->capability_sample_digest
		|| (image.flags
			& (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
			   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   source_node)
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps)
		return false;

	expected_generation = image.stage <= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
							  ? image.record_generation
							  : image.record_generation + 1;
	if (image.record_generation == UINT64_MAX || message->record_generation != expected_generation)
		return false;
	expected = &image.expected[source_node];
	return expected->node_id == (uint32)source_node && expected->admitted_incarnation != 0
		   && expected->control_connection_generation == item->sampled_capability_generation
		   && expected->capability_word == item->sampled_capability_word
		   && expected->capability_generation == item->sampled_capability_generation
		   && expected->transition_epoch == current_epoch
		   && cluster_membership_get_state(source_node) == CLUSTER_MEMBER_MEMBER
		   && cluster_membership_get_last_admitted_incarnation(source_node)
				  == expected->admitted_incarnation
		   && cluster_sf_peer_capability_generation_matches(source_node, required_caps,
															item->sampled_capability_generation);
}

/*
 * A positive SAMPLE ACK may cross the coordinator's directed SAMPLE
 * REQUEST because the ACK is fanned out by a different peer connection.
 * Retain its exact authenticated tuple while the initial local gate catches
 * up, or against the complete OPEN predecessor of a later round. The matching
 * REQUEST still installs the round through the ordinary gate checks; this
 * helper never publishes a table or an ACK.
 */
static bool
semantic_activation_ack_before_sample_request_candidate(
	const SemanticActivationAckIngressItem *item, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAckTuple tuple;
	const ClusterSemanticActivationAckWireV1 *message;
	const Size payload_offset = offsetof(ClusterSemanticActivationAckTableV1, stage);
	uint32 local_capability_word;
	uint32 required_caps;
	bool complete_open_predecessor;
	bool exact_basis;
	int32 local_node_id;
	int32 source_node;

	if (item == NULL || !semantic_activation_ack_table_snapshot(&image)
		|| !semantic_activation_snapshot(&snapshot))
		return false;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	source_node = item->authenticated_source_node_id;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
		|| message->reason != CLUSTER_SEMANTIC_ACTIVATION_OK || local_node_id != cluster_node_id
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node || source_node < 0
		|| source_node >= CLUSTER_MAX_NODES || source_node == local_node_id
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)source_node
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_coordinator_node != 0 || message->transition_epoch != current_epoch
		|| message->rollback_feature_bitmap != 0 || message->capability_sample_digest != 0
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   source_node)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_state(local_node_id) != CLUSTER_MEMBER_MEMBER
		|| (local_capability_word & required_caps) != required_caps
		|| (snapshot.seq & UINT64_C(1)) != 0 || snapshot.record_generation == UINT64_MAX
		|| !semantic_activation_ack_remote_tuple(item, current_members_lo, current_members_hi,
												 current_epoch, current_coordinator_node, &tuple))
		return false;

	exact_basis = semantic_activation_first_writer_live() && snapshot.record_generation == 0
				  && snapshot.active_bits == 0 && message->source_feature_bitmap == 0
				  && (snapshot.formation_epoch == CLUSTER_EPOCH_INITIAL
					  || snapshot.formation_epoch == current_epoch)
				  && message->record_generation == 1
				  && message->target_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				  && semantic_activation_bytes_are_zero((const uint8 *)&image + payload_offset,
														sizeof(image) - payload_offset);
	if (!exact_basis) {
		complete_open_predecessor
			= image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			  && image.flags
					 == (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
						 | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
			  && image.record_generation != UINT64_MAX
			  && message->record_generation == image.record_generation + 1
			  && image.target_feature_bitmap == message->source_feature_bitmap
			  && image.rollback_feature_bitmap == 0 && image.capability_sample_digest != 0
			  && semantic_activation_ack_complete_image_current(
				  &image, current_members_lo, current_members_hi, current_epoch,
				  current_coordinator_node, local_node_id, local_capability_word);
		exact_basis = complete_open_predecessor && snapshot.formation_epoch == current_epoch
					  && ((!snapshot.transition_closed
						   && snapshot.record_generation == image.record_generation
						   && snapshot.active_bits == image.target_feature_bitmap)
						  || (snapshot.transition_closed
							  && snapshot.record_generation + 1 == image.record_generation
							  && snapshot.active_bits == image.source_feature_bitmap));
	}
	if (!exact_basis)
		return false;
	return semantic_activation_ack_tuple_structural(&tuple, source_node, current_epoch,
													message->record_generation, required_caps);
}

/* A completed OPEN_APPLIED table may precede this member's local gate
 * publication by one LMON tick.  The next SAMPLE REQUEST remains a bounded,
 * non-authoritative request-ahead item until that exact post-OPEN state is
 * visible. */
static SemanticActivationAckRequestAheadState
semantic_activation_ack_sample_request_ahead_state(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	int32 local_node_id;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| message->source_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| message->target_feature_bitmap
			   != (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
		|| message->rollback_feature_bitmap != 0 || message->capability_sample_digest != 0
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_coordinator_node != 0 || local_node_id <= 0 || local_node_id >= 4
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_state(local_node_id) != CLUSTER_MEMBER_MEMBER
		|| (snapshot->seq & UINT64_C(1)) != 0 || snapshot->formation_epoch != current_epoch
		|| snapshot->record_generation == UINT64_MAX
		|| current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| current.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| current.coordinator_node != message->coordinator_node
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.observed_members_lo != current.expected_members_lo
		|| current.observed_members_hi != current.expected_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation == UINT64_MAX
		|| message->record_generation != current.record_generation + 1
		|| current.target_feature_bitmap != message->source_feature_bitmap
		|| current.rollback_feature_bitmap != 0 || current.capability_sample_digest == 0
		|| !semantic_activation_ack_complete_image_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;

	if (!snapshot->transition_closed && snapshot->record_generation == current.record_generation
		&& snapshot->active_bits == current.target_feature_bitmap)
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY;
	if (snapshot->transition_closed && snapshot->record_generation + 1 == current.record_generation
		&& snapshot->active_bits == current.source_feature_bitmap)
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT;
	return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
}

static bool
semantic_activation_ack_expected_predecessor_current(
	const ClusterSemanticActivationAckTableV1 *image, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	int32 local_node_id, uint32 local_capability_word)
{
	bool complete;
	int node;

	if (image == NULL || image->stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		|| image->stage >= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| image->flags
			   & ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| (image->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| (image->observed_members_lo & ~image->expected_members_lo) != 0
		|| (image->observed_members_hi & ~image->expected_members_hi) != 0
		|| !semantic_activation_ack_expected_image_current(
			image, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			local_node_id, local_capability_word))
		return false;

	complete = image->observed_members_lo == image->expected_members_lo
			   && image->observed_members_hi == image->expected_members_hi;
	if (complete ? image->flags
					   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
						   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
				 : image->flags != CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID)
		return false;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = semantic_activation_ack_member_present(image->expected_members_lo,
															 image->expected_members_hi, node);
		bool observed = semantic_activation_ack_member_present(image->observed_members_lo,
															   image->observed_members_hi, node);

		if (!member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&image->expected[node],
													sizeof(image->expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
				return false;
			continue;
		}
		if (observed) {
			if (!semantic_activation_ack_matches(&image->observed[node], &image->expected[node]))
				return false;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
			return false;
	}
	return !complete
		   || semantic_activation_ack_complete_image_current(
			   image, current_members_lo, current_members_hi, current_epoch,
			   current_coordinator_node, local_node_id, local_capability_word);
}

static bool
semantic_activation_ack_stage_ahead_candidate(const SemanticActivationAckIngressItem *item,
											  uint64 current_members_lo, uint64 current_members_hi,
											  uint64 current_epoch, int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAckTuple expected;
	SemanticActivationAckTuple tuple;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 local_capability_word;
	uint64 expected_generation;
	int32 source_node;

	if (item == NULL || !semantic_activation_ack_table_snapshot(&image))
		return false;
	message = &item->message;
	source_node = item->authenticated_source_node_id;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
		|| message->reason != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| item->local_receiver_node_id != cluster_node_id || source_node < 0
		|| source_node >= CLUSTER_MAX_NODES || message->member_node != (uint32)source_node
		|| image.stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| image.stage >= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| message->stage != image.stage + 1 || image.coordinator_node != message->coordinator_node
		|| image.coordinator_node != (uint32)current_coordinator_node
		|| image.round_nonce != message->round_nonce
		|| image.expected_members_lo != current_members_lo
		|| image.expected_members_hi != current_members_hi
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| image.transition_epoch != current_epoch || message->transition_epoch != current_epoch
		|| image.source_feature_bitmap != message->source_feature_bitmap
		|| image.target_feature_bitmap != message->target_feature_bitmap
		|| image.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| (image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
				? message->capability_sample_digest == 0
				: image.capability_sample_digest != message->capability_sample_digest)
		|| !(image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
				 ? semantic_activation_ack_complete_image_current(
					   &image, current_members_lo, current_members_hi, current_epoch,
					   current_coordinator_node, cluster_node_id, local_capability_word)
				 : semantic_activation_ack_expected_predecessor_current(
					   &image, current_members_lo, current_members_hi, current_epoch,
					   current_coordinator_node, cluster_node_id, local_capability_word))
		|| !semantic_activation_ack_remote_tuple(item, current_members_lo, current_members_hi,
												 current_epoch, current_coordinator_node, &tuple))
		return false;

	expected_generation = image.stage <= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
							  ? image.record_generation
							  : image.record_generation + 1;
	if (image.record_generation == UINT64_MAX || message->record_generation != expected_generation)
		return false;
	expected = image.expected[source_node];
	expected.record_generation = expected_generation;
	return semantic_activation_ack_matches(&tuple, &expected);
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_retain_stage_ahead(const SemanticActivationAckIngressItem *item,
												uint64 current_members_lo,
												uint64 current_members_hi, uint64 current_epoch,
												int32 current_coordinator_node)
{
	SemanticActivationAckStageAhead *retained = &semantic_activation_ack_local_stage_ahead;
	uint32 index;

	if (!semantic_activation_ack_stage_ahead_candidate(item, current_members_lo, current_members_hi,
													   current_epoch, current_coordinator_node)
		&& !semantic_activation_ack_before_sample_request_candidate(
			item, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node)) {
		if (semantic_activation_ack_stage_ahead_refusal_exact(item, current_members_lo,
															  current_members_hi, current_epoch,
															  current_coordinator_node)) {
			semantic_activation_ack_lmon_invalidate_active();
			return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
		}
		if (retained->count != 0 && item != NULL
			&& item->message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
			&& item->message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
			&& item->local_receiver_node_id == retained->items[0].local_receiver_node_id
			&& item->message.stage == retained->items[0].message.stage) {
			semantic_activation_ack_lmon_invalidate_active();
			return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
		}
		return SEMANTIC_ACTIVATION_ACK_CONSUME_STALE;
	}

	if (retained->count != 0
		&& !semantic_activation_ack_stage_ahead_identity_matches(item, &retained->items[0])) {
		semantic_activation_ack_lmon_invalidate_active();
		return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
	}
	for (index = 0; index < retained->count; index++) {
		if (retained->items[index].authenticated_source_node_id
			!= item->authenticated_source_node_id)
			continue;
		if (memcmp(&retained->items[index], item, sizeof(*item)) == 0)
			return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
		semantic_activation_ack_lmon_invalidate_active();
		return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
	}
	if (retained->count >= SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY) {
		semantic_activation_ack_lmon_invalidate_active();
		return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
	}
	retained->items[retained->count++] = *item;
	return SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED;
}

static bool
semantic_activation_ack_lmon_apply_stage_ahead(const SemanticActivationAckIngressItem *request,
											   SemanticActivationAckConsumeResult request_result,
											   uint64 current_members_lo, uint64 current_members_hi,
											   uint64 current_epoch, int32 current_coordinator_node)
{
	SemanticActivationAckStageAhead retained;
	uint32 index;

	if (semantic_activation_ack_local_stage_ahead.count == 0 || request == NULL
		|| request->message.stage
			   != semantic_activation_ack_local_stage_ahead.items[0].message.stage)
		return true;
	if (request_result != SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
		|| !semantic_activation_ack_stage_ahead_identity_matches(
			request, &semantic_activation_ack_local_stage_ahead.items[0])) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}

	retained = semantic_activation_ack_local_stage_ahead;
	memset(&semantic_activation_ack_local_stage_ahead, 0,
		   sizeof(semantic_activation_ack_local_stage_ahead));
	for (index = 0; index < retained.count; index++) {
		SemanticActivationAckConsumeResult result = semantic_activation_ack_lmon_apply_item(
			&retained.items[index], current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node);

		if (result != SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
			&& result != SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
	}
	return true;
}

static SemanticActivationAckRequestAheadState
semantic_activation_ack_barrier_request_ahead_state(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	uint64 digest = 0;
	int32 local_node_id;
	int node;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		/* Both existing rounds can overtake a SAMPLE ACK on another peer
		 * connection.  Retain evidence; the complete exact SAMPLE below is
		 * still required before installing BARRIER or publishing any ACK. */
		|| !((message->source_feature_bitmap == 0
			  && message->target_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1)
			 || (message->source_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				 && message->target_feature_bitmap
						== (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
							| CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)))
		|| message->rollback_feature_bitmap != 0 || current_coordinator_node < 0
		|| current_coordinator_node >= CLUSTER_MAX_NODES || local_node_id < 0
		|| local_node_id >= CLUSTER_MAX_NODES || local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch || snapshot->record_generation == UINT64_MAX
		|| message->record_generation != snapshot->record_generation + 1
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != message->record_generation
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest != 0
		|| (current.observed_members_lo & ~current.expected_members_lo) != 0
		|| (current.observed_members_hi & ~current.expected_members_hi) != 0)
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;

	if (current.flags == 0
		&& (current.observed_members_lo != current.expected_members_lo
			|| current.observed_members_hi != current.expected_members_hi)) {
		for (node = 0; node < CLUSTER_MAX_NODES; node++) {
			bool member = semantic_activation_ack_member_present(current.expected_members_lo,
																 current.expected_members_hi, node);
			bool observed = semantic_activation_ack_member_present(
				current.observed_members_lo, current.observed_members_hi, node);

			if (!semantic_activation_bytes_are_zero((const uint8 *)&current.expected[node],
													sizeof(current.expected[node])))
				return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
			if (!member || !observed) {
				if (!semantic_activation_bytes_are_zero((const uint8 *)&current.observed[node],
														sizeof(current.observed[node])))
					return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
				continue;
			}
			if (!semantic_activation_ack_tuple_structural(&current.observed[node], node,
														  current_epoch, current.record_generation,
														  required_caps))
				return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
		}
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT;
	}

	if (current.flags
			!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| current.observed_members_lo != current.expected_members_lo
		|| current.observed_members_hi != current.expected_members_hi
		|| !semantic_activation_ack_complete_image_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word)
		|| !semantic_activation_ack_sample_digest(&current, &digest)
		|| digest != message->capability_sample_digest)
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY;
}

static SemanticActivationAckRequestAheadState
semantic_activation_ack_bit22_later_request_ahead_state(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	uint32 predecessor_stage;
	uint64 predecessor_generation;
	uint64 request_generation;
	uint64 self_bit;
	int32 local_node_id;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED) {
		predecessor_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
		if (snapshot->transition_closed) {
			predecessor_generation = snapshot->record_generation;
			request_generation = snapshot->record_generation;
		} else {
			if (snapshot->record_generation == UINT64_MAX)
				return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
			predecessor_generation = snapshot->record_generation + 1;
			request_generation = snapshot->record_generation + 1;
		}
	} else if (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED) {
		if (snapshot->record_generation == UINT64_MAX)
			return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
		predecessor_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
		predecessor_generation = snapshot->record_generation;
		request_generation = snapshot->record_generation + 1;
	} else if (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
		if (snapshot->record_generation > UINT64_MAX - 2)
			return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
		predecessor_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
		predecessor_generation = snapshot->record_generation + 1;
		request_generation = snapshot->record_generation + 2;
	} else
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;

	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| (message->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| message->source_feature_bitmap != 0 || message->rollback_feature_bitmap != 0
		|| current_coordinator_node < 0 || current_coordinator_node >= CLUSTER_MAX_NODES
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || snapshot->formation_epoch != current_epoch
		|| snapshot->record_generation == UINT64_MAX
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.stage != predecessor_stage
		|| current.flags != CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != predecessor_generation
		|| message->record_generation != request_generation
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest == 0
		|| current.capability_sample_digest != message->capability_sample_digest
		|| !semantic_activation_ack_expected_predecessor_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;

	/* The local bit22 predecessor has exactly two legal evidence shapes:
	 * no observation while its callback is pending, or the exact self row
	 * after that callback.  Other peer rows are coordinator-local and cannot
	 * be used to make this member ready. */
	self_bit = UINT64_C(1) << local_node_id;
	if (current.observed_members_lo == 0 && current.observed_members_hi == 0) {
		if (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
			&& !snapshot->transition_closed) {
			if (snapshot->record_generation == UINT64_MAX
				|| snapshot->record_generation + 1 != message->record_generation)
				return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
		} else if (!snapshot->transition_closed)
			return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT;
	}
	if (!snapshot->transition_closed || current.observed_members_lo != self_bit
		|| current.observed_members_hi != 0
		|| !semantic_activation_ack_matches(&current.observed[local_node_id],
											&current.expected[local_node_id]))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY;
}

static SemanticActivationAckRequestAheadState
semantic_activation_ack_later_request_ahead_state(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	uint64 expected_generation;
	int32 local_node_id;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if ((message->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
		!= 0)
		return semantic_activation_ack_bit22_later_request_ahead_state(
			item, snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| message->stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_coordinator_node != 0 || local_node_id <= 0 || local_node_id >= 4
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || snapshot->formation_epoch != current_epoch
		|| snapshot->record_generation == UINT64_MAX
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.stage + 1 != message->stage
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest == 0
		|| current.capability_sample_digest != message->capability_sample_digest
		|| !semantic_activation_ack_expected_predecessor_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;

	expected_generation = current.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
							  ? current.record_generation
							  : current.record_generation + 1;
	if (current.record_generation == UINT64_MAX || message->record_generation != expected_generation
		|| (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
				? (snapshot->transition_closed
					   ? snapshot->record_generation != message->record_generation
					   : snapshot->record_generation == UINT64_MAX
							 || snapshot->record_generation + 1 != message->record_generation)
				: !snapshot->transition_closed
					  || snapshot->record_generation + 1 != message->record_generation))
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_INVALID;
	if (!snapshot->transition_closed)
		return SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT;

	return current.observed_members_lo == current.expected_members_lo
				   && current.observed_members_hi == current.expected_members_hi
			   ? SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY
			   : SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT;
}

static SemanticActivationAckRequestAheadState
semantic_activation_ack_request_ahead_state(const SemanticActivationAckIngressItem *item,
											const SemanticActivationAdmissionSnapshot *snapshot,
											uint64 current_members_lo, uint64 current_members_hi,
											uint64 current_epoch, int32 current_coordinator_node,
											uint32 local_capability_word)
{
	if (item != NULL && item->message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE)
		return semantic_activation_ack_sample_request_ahead_state(
			item, snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	if (item != NULL && item->message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
		return semantic_activation_ack_barrier_request_ahead_state(
			item, snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	return semantic_activation_ack_later_request_ahead_state(
		item, snapshot, current_members_lo, current_members_hi, current_epoch,
		current_coordinator_node, local_capability_word);
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_retain_request_ahead(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	SemanticActivationAckRequestAhead *retained = &semantic_activation_ack_local_request_ahead;
	SemanticActivationAckRequestAheadState state;

	state = semantic_activation_ack_request_ahead_state(
		item, snapshot, current_members_lo, current_members_hi, current_epoch,
		current_coordinator_node, local_capability_word);
	if (state != SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT
		&& !(state == SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY
			 && !semantic_activation_ack_local_pending_send.invalidated
			 && (semantic_activation_ack_local_pending_send.pending_members_lo != 0
				 || semantic_activation_ack_local_pending_send.pending_members_hi != 0)
			 && item->message.stage > semantic_activation_ack_local_pending_send.message.stage)) {
		if (retained->valid && item != NULL
			&& item->message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
			&& item->message.stage == retained->item.message.stage
			&& item->local_receiver_node_id == retained->item.local_receiver_node_id) {
			semantic_activation_ack_lmon_invalidate_active();
			return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
		}
		return SEMANTIC_ACTIVATION_ACK_CONSUME_STALE;
	}
	if (!retained->valid) {
		retained->valid = true;
		retained->item = *item;
		return SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED;
	}
	if (memcmp(&retained->item, item, sizeof(*item)) == 0)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
	semantic_activation_ack_lmon_invalidate_active();
	return SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED;
}

static bool
semantic_activation_ack_lmon_consume_request_ahead(uint64 current_members_lo,
												   uint64 current_members_hi, uint64 current_epoch,
												   int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAckIngressItem request;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAckRequestAheadState state;
	SemanticActivationAckConsumeResult result;
	uint32 local_capability_word;

	if (!semantic_activation_ack_local_request_ahead.valid)
		return true;
	if (!semantic_activation_snapshot(&snapshot)) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}
	local_capability_word = cluster_ic_local_capability_word();
	request = semantic_activation_ack_local_request_ahead.item;
	state = semantic_activation_ack_request_ahead_state(
		&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
		current_coordinator_node, local_capability_word);
	if (state == SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_WAIT)
		return true;
	if (state != SEMANTIC_ACTIVATION_ACK_REQUEST_AHEAD_READY) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}
	if (semantic_activation_ack_local_pending_send.invalidated) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}
	if (semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0)
		return true;

	if (request.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE)
		result = semantic_activation_ack_lmon_accept_current_sample_request(
			&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	else if (request.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
		result = semantic_activation_ack_lmon_accept_current_barrier_request(
			&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	else if ((request.message.target_feature_bitmap
			  & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			 != 0)
		result = semantic_activation_ack_lmon_accept_current_request_bit22(
			&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	else if (request.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED)
		result = semantic_activation_ack_lmon_accept_current_prepared_request(
			&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	else
		result = semantic_activation_ack_lmon_accept_current_commit_applied_request(
			&request, &snapshot, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	if (result != SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
		&& result != SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}
	memset(&semantic_activation_ack_local_request_ahead, 0,
		   sizeof(semantic_activation_ack_local_request_ahead));
	if (!semantic_activation_ack_lmon_apply_stage_ahead(&request, result, current_members_lo,
														current_members_hi, current_epoch,
														current_coordinator_node))
		return false;
	if (request.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		&& (result != SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
			|| !semantic_activation_ack_table_snapshot(&image)
			|| !semantic_activation_ack_pending_send_begin_positive(
				&semantic_activation_ack_local_pending_send, &request.message, cluster_node_id,
				&image.observed[cluster_node_id]))) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}

	return true;
}

static void
semantic_activation_ack_lmon_invalidate_active(void)
{
	ClusterSemanticActivationAckTableV1 image;

	semantic_activation_lmon_member_pgrd_read_request_seq = 0;
	memset(&semantic_activation_ack_local_stage_ahead, 0,
		   sizeof(semantic_activation_ack_local_stage_ahead));
	memset(&semantic_activation_ack_local_request_ahead, 0,
		   sizeof(semantic_activation_ack_local_request_ahead));
	memset(&semantic_activation_ack_local_request_origin, 0,
		   sizeof(semantic_activation_ack_local_request_origin));
	if (!semantic_activation_ack_table_snapshot(&image)
		|| (image.expected_members_lo == 0 && image.expected_members_hi == 0))
		return;
	(void)semantic_activation_ack_image_invalidate(&image);
}


static bool
semantic_activation_root_table_equal(const ClusterSemanticActivationAckTableV1 *a,
									 const ClusterSemanticActivationAckTableV1 *b)
{
	const Size offset = offsetof(ClusterSemanticActivationAckTableV1, stage);

	/* The seqlock may republish identical payload. It is not round identity. */
	return memcmp((const uint8 *)a + offset, (const uint8 *)b + offset, sizeof(*a) - offset) == 0;
}

static bool
semantic_activation_root_same_round(const ClusterSemanticActivationAckTableV1 *a,
									const ClusterSemanticActivationAckTableV1 *b)
{
	return a->coordinator_node == b->coordinator_node && a->round_nonce == b->round_nonce
		   && a->transition_epoch == b->transition_epoch
		   && a->record_generation == b->record_generation
		   && a->expected_members_lo == b->expected_members_lo
		   && a->expected_members_hi == b->expected_members_hi
		   && a->source_feature_bitmap == b->source_feature_bitmap
		   && a->target_feature_bitmap == b->target_feature_bitmap
		   && a->rollback_feature_bitmap == b->rollback_feature_bitmap
		   && a->capability_sample_digest == b->capability_sample_digest;
}

static bool
semantic_activation_root_seam_current(const SemanticActivationRootPublication *job)
{
	return SemanticActivationBit22Seam != NULL
		   && pg_atomic_read_u32(&SemanticActivationBit22Seam->valid) != 0
		   && SemanticActivationBit22Seam->transition_epoch == job->seam.transition_epoch
		   && SemanticActivationBit22Seam->prepare_generation == job->seam.prepare_generation
		   && memcmp(&SemanticActivationBit22Seam->file_token, &job->seam.file_token,
					 sizeof(job->seam.file_token))
				  == 0
		   && memcmp(SemanticActivationBit22Seam->round_sha, job->seam.round_sha,
					 sizeof(job->seam.round_sha))
				  == 0
		   && memcmp(&SemanticActivationBit22Seam->round, &job->seam.round, sizeof(job->seam.round))
				  == 0;
}

/* Progress only cleanup here. Missing observations keep the result private;
 * an observed contradiction cancels delivery through the original round. */
static void
semantic_activation_root_publication_poll(void)
{
	SemanticActivationRootPublication *job = &semantic_activation_root_publication;
	ClusterSemanticActivationAckTableV1 table;
	bool have_table;

	if (!job->active)
		return;
	if (job->work.phase == CONTROL_ROOT_PREPARED_WORK_EMPTY) {
		/* An ERROR before binding owns no published result or borrowed CF
		 * storage. Original CF acquisition cleanup remains its own owner. */
		memset(job, 0, sizeof(*job));
		return;
	}
	have_table = semantic_activation_ack_table_snapshot(&table);
	if (cluster_epoch_get_current() != job->table.transition_epoch
		|| cluster_node_id != (int32)job->table.coordinator_node
		|| cluster_qvotec_get_self_incarnation() != job->boot
		|| !cluster_control_root_prepared_job_identity_current_v1(&job->work)
		/* The bit22 member set is the original admitted snapshot; unlike
		 * terminal R4 OPEN, it need not include every local MEMBER entry. */
		|| !semantic_activation_ack_identity_not_contradicted(&job->table, false)
		|| (have_table && !semantic_activation_root_table_equal(&table, &job->table))
		|| (job->activate && SemanticActivationBit22Seam != NULL
			&& !semantic_activation_root_seam_current(job)))
		job->cancelled = true;
	if (job->cancelled)
		job->work.rejected = true;
	if (job->work.phase == CONTROL_ROOT_PREPARED_WORK_RETIRING) {
		job->result = cluster_control_root_prepared_job_poll_v1(&job->work, &job->token);
		if (job->work.phase == CONTROL_ROOT_PREPARED_WORK_CONSUMED)
			job->completed = true;
		if (job->result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& job->result != CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			job->cancelled = true;
	}
	if (job->cancelled) {
		job->work.rejected = true;
		/* Never invalidate a new round while cleaning an older one. */
		if (have_table && semantic_activation_root_same_round(&table, &job->table))
			semantic_activation_ack_lmon_invalidate_active();
	}
	/* ERROR/identity loss never erases an address still borrowed by CF. */
	if (job->cancelled
		&& (job->work.phase == CONTROL_ROOT_PREPARED_WORK_EMPTY
			|| job->work.phase == CONTROL_ROOT_PREPARED_WORK_CONSUMED))
		memset(job, 0, sizeof(*job));
}

static bool
semantic_activation_root_publication_begin(const ClusterSemanticActivationAckTableV1 *table,
										   bool activate)
{
	SemanticActivationRootPublication *job = &semantic_activation_root_publication;

	if (job->active)
		return !job->cancelled && job->activate == activate
			   && semantic_activation_root_table_equal(&job->table, table)
			   && (!activate || semantic_activation_root_seam_current(job));
	if (semantic_activation_root_publication_generation == UINT64_MAX)
		return false;
	memset(job, 0, sizeof(*job));
	job->work.release.job_generation = ++semantic_activation_root_publication_generation;
	job->table = *table;
	job->boot = cluster_qvotec_get_self_incarnation();
	job->activate = activate;
	if (activate)
		job->seam = *SemanticActivationBit22Seam;
	job->active = true;
	return true;
}

static ClusterControlRootResult
semantic_activation_root_publication_result(ClusterControlRootResult result)
{
	SemanticActivationRootPublication *job = &semantic_activation_root_publication;

	if (job->work.phase == CONTROL_ROOT_PREPARED_WORK_CONSUMED) {
		job->completed = true;
		job->result = result;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			job->cancelled = true;
		/* The synchronous producer may have waited. Recheck even when it
		 * confirmed release before returning in this same tick. */
		semantic_activation_root_publication_poll();
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !job->active)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	} else if (job->work.phase == CONTROL_ROOT_PREPARED_WORK_EMPTY)
		memset(job, 0, sizeof(*job)); /* No publication or borrowed CF storage. */
	return result;
}

static bool
semantic_activation_root_publication_deliverable(void)
{
	SemanticActivationRootPublication *job = &semantic_activation_root_publication;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticResourceXPeerOpenResult proof;
	uint64 lo, hi, epoch;
	int32 coordinator;

	semantic_activation_root_publication_poll();
	if (!job->active || !job->completed || job->cancelled
		|| job->result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| !semantic_activation_ack_table_snapshot(&table)
		|| !semantic_activation_root_table_equal(&table, &job->table)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &lo, &hi, &epoch,
													  &coordinator))
		return false;
	/* Use the original proof's distinction between a missing observation
	 * and a contradictory current identity. No replacement authority. */
	proof = semantic_activation_ack_expected_image_check(
		&table, lo, hi, epoch, coordinator, cluster_node_id, cluster_ic_local_capability_word());
	if (proof == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING)
		return false;
	if (proof != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH
		|| !cluster_control_root_prepared_job_identity_current_v1(&job->work)
		|| (job->activate && !semantic_activation_root_seam_current(job))) {
		job->cancelled = true;
		semantic_activation_root_publication_poll();
		return false;
	}
	return true;
}

static void
semantic_activation_ack_lmon_send_pending(void)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAckPendingSend *pending = &semantic_activation_ack_local_pending_send;
	uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];
	uint32 required_caps;
	bool refused;
	bool invalid;
	int32 node;

	if (pending->invalidated
		|| (pending->pending_members_lo == 0 && pending->pending_members_hi == 0))
		return;
	refused = pending->message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED;
	invalid = !semantic_activation_ack_round_required_caps(
				  pending->message.source_feature_bitmap, pending->message.target_feature_bitmap,
				  pending->message.rollback_feature_bitmap, &required_caps)
			  || pending->message.kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
			  || !cluster_semantic_activation_ack_wire_encode(&pending->message, payload);
	if (!invalid && refused) {
		uint64 coordinator_bit = UINT64_C(1) << pending->message.coordinator_node;

		invalid
			= pending->message.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			  || pending->message.reason != CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED
			  || pending->message.coordinator_node != UINT32_C(0)
			  || pending->message.member_node != (uint32)cluster_node_id
			  || pending->message.admitted_members_lo != UINT64_C(0x0f)
			  || pending->message.admitted_members_hi != 0
			  || pending->message.source_feature_bitmap != 0
			  || pending->message.target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
			  || pending->message.rollback_feature_bitmap != 0
			  || pending->message.capability_sample_digest != 0
			  || pending->pending_members_lo != coordinator_bit || pending->pending_members_hi != 0
			  || pending->refusal_connection_generation == 0 || !cluster_qvotec_in_quorum()
			  || pending->message.transition_epoch != cluster_epoch_get_current()
			  || (cluster_ic_local_capability_word() & required_caps) != required_caps
			  || !semantic_activation_snapshot(&snapshot) || snapshot.transition_closed
			  || snapshot.formation_epoch != pending->message.transition_epoch
			  || snapshot.active_bits != pending->message.source_feature_bitmap
			  || snapshot.record_generation == UINT64_MAX
			  || snapshot.record_generation + 1 != pending->message.record_generation
			  || !cluster_sf_peer_capability_generation_matches(
				  (int32)pending->message.coordinator_node, required_caps,
				  pending->refusal_connection_generation);
	} else if (!invalid) {
		invalid = pending->message.result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
				  || !semantic_activation_ack_table_snapshot(&image)
				  || (image.expected_members_lo == 0 && image.expected_members_hi == 0)
				  || pending->message.stage != image.stage
				  || pending->message.coordinator_node != image.coordinator_node
				  || pending->message.round_nonce != image.round_nonce
				  || pending->message.admitted_members_lo != image.expected_members_lo
				  || pending->message.admitted_members_hi != image.expected_members_hi
				  || pending->message.transition_epoch != image.transition_epoch
				  || pending->message.record_generation != image.record_generation
				  || pending->message.source_feature_bitmap != image.source_feature_bitmap
				  || pending->message.target_feature_bitmap != image.target_feature_bitmap
				  || pending->message.rollback_feature_bitmap != image.rollback_feature_bitmap
				  || pending->message.capability_sample_digest != image.capability_sample_digest
				  || memcmp(pending->message.restart_binding, image.restart_binding, 32) != 0;
	}
	if (invalid) {
		pending->pending_members_lo = 0;
		pending->pending_members_hi = 0;
		pending->invalidated = true;
		semantic_activation_ack_lmon_invalidate_active();
		return;
	}

	semantic_activation_restart_diagnostic_retry();
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		SemanticActivationAckSendResult disposition;
		ClusterICSendResult send_result;
		uint32 capability_word;
		uint32 capability_generation;
		bool is_pending = node < 64
							  ? (pending->pending_members_lo & (UINT64_C(1) << node)) != 0
							  : (pending->pending_members_hi & (UINT64_C(1) << (node - 64))) != 0;
		bool capability_ready;

		if (!is_pending)
			continue;
		/* Revalidate at the actual send, including a queued/retried self ACK.
		 * A prior local_ready boolean is not this boot's immutable completion. */
		if (!refused && semantic_activation_restart.requested && !semantic_activation_restart.opened
			&& pending->message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			&& !semantic_activation_restart_ready_current())
			return;
		if (!refused && semantic_activation_restart_collecting(&image)) {
			ClusterSfPeerCap capability;

			/* A coordinator REQUEST does not prove that every member-to-member
			 * HELLO has arrived. Retain this destination for the next LMON tick;
			 * no wait loop or admission is added. A valid but incompatible
			 * record still disproves this round and follows invalidation below. */
			if (!cluster_sf_peer_capability_record_snapshot(node, &capability)
				|| !capability.valid) {
				semantic_activation_restart_diagnostic_note(
					pending->message.kind, node, "SEMANTIC_ACK_PEER_CAPABILITY_PENDING", false);
				return;
			}
			capability_word = capability.bits;
			capability_generation = capability.generation;
			capability_ready = (capability_word & required_caps) == required_caps;
		} else
			capability_ready = cluster_sf_peer_capability_word_sample(
				node, required_caps, &capability_word, &capability_generation);
		if (!capability_ready || capability_generation == 0
			|| (refused && capability_generation != pending->refusal_connection_generation)) {
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_CAPABILITY_INVALID", true);
			pending->pending_members_lo = 0;
			pending->pending_members_hi = 0;
			pending->invalidated = true;
			semantic_activation_ack_lmon_invalidate_active();
			return;
		}
		send_result = cluster_ic_send_envelope(PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1, node,
											   payload, sizeof(payload));
		disposition = semantic_activation_ack_pending_send_note_result(pending, node, send_result);
		if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_RETAINED)
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_TRANSPORT_PENDING", false);
		if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_INVALIDATED) {
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_SEND_FAILED", true);
			cluster_ic_tier1_close_peer(node, "semantic activation ACK send failed");
			semantic_activation_ack_lmon_invalidate_active();
			return;
		}
		if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_REJECTED) {
			pending->pending_members_lo = 0;
			pending->pending_members_hi = 0;
			pending->invalidated = true;
			semantic_activation_ack_lmon_invalidate_active();
			return;
		}
	}
}

/* A coordinator-owned stage table is local state until the coordinator's
 * exact observation is disseminated as a normal authenticated ACK.  Send
 * directed REQUESTs first so every remote LMON has installed the stage
 * table before this ACK can arrive.  The process-local origin bit prevents
 * a completed ACK fanout from being restaged on every tick; retained sends
 * continue through the existing pending-send retry path. */
static bool
semantic_activation_ack_lmon_send_coordinator_observation(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckRequestOrigin *origin)
{
	SemanticActivationAckPendingSend pending;
	ClusterSemanticActivationAckWireV1 request;
	SemanticActivationAckTuple current_self;
	const SemanticActivationAckTuple *self;
	uint64 self_bit;
	uint32 local_capability_word;
	int32 coordinator_node;

	if (image == NULL || origin == NULL || !origin->active)
		return false;
	coordinator_node = (int32)image->coordinator_node;
	if (coordinator_node != cluster_node_id || coordinator_node < 0 || coordinator_node >= 64)
		return false;
	self_bit = UINT64_C(1) << coordinator_node;
	if ((image->observed_members_lo & self_bit) == 0)
		return true;
	self = &image->observed[coordinator_node];
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_self_tuple(coordinator_node, local_capability_word,
											image->transition_epoch, image->record_generation,
											&current_self)
		|| !semantic_activation_ack_matches(self, &current_self)) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}

	if (!origin->coordinator_ack_started) {
		if (semantic_activation_ack_local_pending_send.invalidated
			|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
			|| semantic_activation_ack_local_pending_send.pending_members_hi != 0) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		memset(&request, 0, sizeof(request));
		request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
		request.stage = image->stage;
		request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
		request.coordinator_node = image->coordinator_node;
		request.member_node = image->coordinator_node;
		request.transition_epoch = image->transition_epoch;
		request.record_generation = image->record_generation;
		request.round_nonce = image->round_nonce;
		request.source_feature_bitmap = image->source_feature_bitmap;
		request.target_feature_bitmap = image->target_feature_bitmap;
		request.rollback_feature_bitmap = image->rollback_feature_bitmap;
		request.admitted_members_lo = image->expected_members_lo;
		request.admitted_members_hi = image->expected_members_hi;
		request.capability_sample_digest = image->capability_sample_digest;
		memcpy(request.restart_binding, image->restart_binding, 32);
		memset(&pending, 0, sizeof(pending));
		if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request,
																 coordinator_node, self)) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		semantic_activation_ack_local_pending_send = pending;
		origin->coordinator_ack_started = true;
	}

	semantic_activation_ack_lmon_send_pending();
	if (semantic_activation_ack_local_pending_send.invalidated)
		return false;
	return true;
}

static bool
semantic_activation_ack_lmon_send_origin_requests(void)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 image;
	uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];
	uint32 required_caps;

	if (!origin->active)
		return false;
	if (!semantic_activation_ack_table_snapshot(&image)
		|| !semantic_activation_ack_round_required_caps(
			image.source_feature_bitmap, image.target_feature_bitmap, image.rollback_feature_bitmap,
			&required_caps)
		|| (image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
			&& image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
			&& image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
			&& image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		|| image.coordinator_node != UINT32_C(0) || image.expected_members_lo != UINT64_C(0x0f)
		|| image.expected_members_hi != 0 || image.round_nonce == 0
		|| (image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& image.capability_sample_digest != 0)
		|| (image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& (image.capability_sample_digest == 0
				|| ((image.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
					&& !semantic_activation_restart_collecting(&image))))) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}

	semantic_activation_restart_diagnostic_retry();
	for (;;) {
		SemanticActivationAckPendingSend *pending = &origin->current;
		SemanticActivationAckSendResult disposition;
		ClusterICSendResult send_result;
		uint32 capability_word;
		uint32 capability_generation;
		uint64 member_bit;
		int32 node;
		bool capability_ready;

		if (pending->pending_members_lo == 0 && pending->pending_members_hi == 0) {
			for (node = 1; node < 4; node++) {
				member_bit = UINT64_C(1) << node;
				if ((origin->unsent_members_lo & member_bit) != 0)
					break;
			}
			if (node == 4)
				return semantic_activation_ack_lmon_send_coordinator_observation(&image, origin);
			memset(pending, 0, sizeof(*pending));
			pending->message.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
			pending->message.stage = image.stage;
			pending->message.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
			pending->message.coordinator_node = image.coordinator_node;
			pending->message.member_node = (uint32)node;
			pending->message.transition_epoch = image.transition_epoch;
			pending->message.record_generation = image.record_generation;
			pending->message.round_nonce = image.round_nonce;
			pending->message.source_feature_bitmap = image.source_feature_bitmap;
			pending->message.target_feature_bitmap = image.target_feature_bitmap;
			pending->message.rollback_feature_bitmap = image.rollback_feature_bitmap;
			pending->message.admitted_members_lo = image.expected_members_lo;
			pending->message.admitted_members_hi = image.expected_members_hi;
			pending->message.capability_sample_digest = image.capability_sample_digest;
			memcpy(pending->message.restart_binding, image.restart_binding, 32);
			pending->pending_members_lo = member_bit;
			origin->unsent_members_lo &= ~member_bit;
		}

		node = (int32)pending->message.member_node;
		if (node <= 0 || node >= 4 || pending->invalidated) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		member_bit = UINT64_C(1) << node;
		if (pending->pending_members_hi != 0 || pending->pending_members_lo != member_bit
			|| pending->message.kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
			|| pending->message.stage != image.stage
			|| pending->message.result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
			|| pending->message.coordinator_node != image.coordinator_node
			|| pending->message.transition_epoch != image.transition_epoch
			|| pending->message.record_generation != image.record_generation
			|| pending->message.round_nonce != image.round_nonce
			|| pending->message.source_feature_bitmap != image.source_feature_bitmap
			|| pending->message.target_feature_bitmap != image.target_feature_bitmap
			|| pending->message.rollback_feature_bitmap != image.rollback_feature_bitmap
			|| pending->message.admitted_members_lo != image.expected_members_lo
			|| pending->message.admitted_members_hi != image.expected_members_hi
			|| pending->message.capability_sample_digest != image.capability_sample_digest
			|| memcmp(pending->message.restart_binding, image.restart_binding, 32) != 0
			|| !cluster_semantic_activation_ack_wire_encode(&pending->message, payload)) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		if (semantic_activation_restart_collecting(&image)) {
			ClusterSfPeerCap capability;

			/* Keep the exact REQUEST/nonce owned here across a temporarily
			 * absent HELLO, just as for a transport queue not yet admitting it.
			 * One bounded attempt per tick; all round checks run again. */
			if (!cluster_sf_peer_capability_record_snapshot(node, &capability)
				|| !capability.valid) {
				semantic_activation_restart_diagnostic_note(
					pending->message.kind, node, "SEMANTIC_ACK_PEER_CAPABILITY_PENDING", false);
				return true;
			}
			capability_word = capability.bits;
			capability_generation = capability.generation;
			capability_ready = (capability_word & required_caps) == required_caps;
		} else
			capability_ready = cluster_sf_peer_capability_word_sample(
				node, required_caps, &capability_word, &capability_generation);
		if (!capability_ready || capability_generation == 0) {
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_CAPABILITY_INVALID", true);
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}

		send_result = cluster_ic_send_envelope(PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1, node,
											   payload, sizeof(payload));
		disposition = semantic_activation_ack_pending_send_note_result(pending, node, send_result);
		if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_RETAINED) {
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_TRANSPORT_PENDING", false);
			return true;
		}
		if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_INVALIDATED) {
			semantic_activation_restart_diagnostic_note(pending->message.kind, node,
														"SEMANTIC_ACK_SEND_FAILED", true);
			cluster_ic_tier1_close_peer(node, "semantic activation SAMPLE request send failed");
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		if (disposition != SEMANTIC_ACTIVATION_ACK_SEND_ADMITTED) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
	}
}

static bool
semantic_activation_ack_lmon_begin_sample_round(const SemanticActivationUtilityRequest *request,
												const SemanticActivationAdmissionSnapshot *snapshot)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckTuple self;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;
	int32 node;

	if (request == NULL || snapshot == NULL || request->request_seq == 0
		|| request->expected_record_generation == UINT64_MAX || (snapshot->seq & UINT64_C(1)) != 0
		|| snapshot->transition_closed || snapshot->active_bits != request->source_feature_bitmap
		|| snapshot->record_generation != request->expected_record_generation
		|| snapshot->record_generation == UINT64_MAX
		|| !semantic_activation_ack_round_required_caps(
			request->source_feature_bitmap, request->target_feature_bitmap,
			request->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| snapshot->formation_epoch != current_epoch)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, snapshot->record_generation + 1,
											   &self))
		return false;

	if (!semantic_activation_ack_table_snapshot(&current))
		return false;
	if (current.expected_members_lo != 0 || current.expected_members_hi != 0) {
		if (origin->active) {
			if (current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
				|| current.coordinator_node != UINT32_C(0)
				|| current.round_nonce != request->request_seq
				|| current.expected_members_lo != current_members_lo
				|| current.expected_members_hi != current_members_hi
				|| current.transition_epoch != current_epoch
				|| current.record_generation != snapshot->record_generation + 1
				|| current.source_feature_bitmap != request->source_feature_bitmap
				|| current.target_feature_bitmap != request->target_feature_bitmap
				|| current.rollback_feature_bitmap != request->rollback_feature_bitmap
				|| current.capability_sample_digest != 0
				|| (current.observed_members_lo & UINT64_C(1)) == 0
				|| !semantic_activation_ack_matches(&current.observed[0], &self))
				return false;
			return semantic_activation_ack_lmon_send_origin_requests();
		}

		/* A completed prior round is immutable evidence, not an active round.
		 * Replace it only when it is the exact current OPEN predecessor of this
		 * request.  No partial or stale observation is carried into the new
		 * SAMPLE image. */
		if (current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			|| current.flags
				   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
			|| current.record_generation != snapshot->record_generation
			|| current.target_feature_bitmap != request->source_feature_bitmap
			|| current.rollback_feature_bitmap != 0 || current.capability_sample_digest == 0
			|| !semantic_activation_ack_complete_image_current(
				&current, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
	}

	for (node = 1; node < 4; node++) {
		uint32 capability_word;
		uint32 capability_generation;

		if (!cluster_sf_peer_capability_word_sample(node, required_caps, &capability_word,
													&capability_generation)
			|| capability_generation == 0)
			return false;
	}

	memset(&next, 0, sizeof(next));
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
	next.coordinator_node = UINT32_C(0);
	next.round_nonce = request->request_seq;
	next.expected_members_lo = current_members_lo;
	next.expected_members_hi = current_members_hi;
	next.observed_members_lo = UINT64_C(1);
	next.transition_epoch = current_epoch;
	next.record_generation = snapshot->record_generation + 1;
	next.source_feature_bitmap = request->source_feature_bitmap;
	next.target_feature_bitmap = request->target_feature_bitmap;
	next.rollback_feature_bitmap = request->rollback_feature_bitmap;
	next.observed[0] = self;
	if (!semantic_activation_ack_table_publish(&next))
		return false;

	memset(origin, 0, sizeof(*origin));
	origin->unsent_members_lo = UINT64_C(0x0e);
	origin->active = true;
	return semantic_activation_ack_lmon_send_origin_requests();
}

static void
semantic_activation_ack_lmon_revalidate_active(uint64 current_members_lo, uint64 current_members_hi,
											   uint64 current_epoch, int32 current_coordinator_node)
{
	ClusterSemanticActivationAckTableV1 image;

	if (!semantic_activation_ack_table_snapshot(&image)
		|| (image.expected_members_lo == 0 && image.expected_members_hi == 0))
		return;
	if (image.expected_members_lo != current_members_lo
		|| image.expected_members_hi != current_members_hi
		|| image.transition_epoch != current_epoch
		|| image.coordinator_node != (uint32)current_coordinator_node)
		(void)semantic_activation_ack_image_invalidate(&image);
}

/* Once durable PREPARE has closed source admission, losing one coherent
 * QVOTEC snapshot is not evidence that the round identity changed.  Keep the
 * exact carrier inert until authority is visible again; every stage driver
 * still performs its normal current-authority revalidation before mutation.
 * Observable epoch, membership, incarnation, capability, tuple, or gate
 * contradictions reject retention and take the ordinary whole-round
 * invalidation path. */
static bool
semantic_activation_ack_carrier_not_contradicted(
	const ClusterSemanticActivationAckTableV1 *image,
	const SemanticActivationAdmissionSnapshot *snapshot, bool source_open_prepare)
{
	uint64 observed_mask;
	uint32 local_capability_word;
	ClusterSemanticResourceXPeerOpenResult image_result;
	bool all_observed;
	int node;

	if (image == NULL || snapshot == NULL
		|| image->stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| image->stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| image->round_nonce == 0 || image->record_generation == 0
		|| image->expected_members_lo == 0 || image->expected_members_hi != 0
		|| image->observed_members_hi != 0
		|| (image->observed_members_lo & ~image->expected_members_lo) != 0
		|| snapshot->active_bits != image->source_feature_bitmap
		|| snapshot->formation_epoch != image->transition_epoch
		|| cluster_epoch_get_current() != image->transition_epoch
		|| !semantic_activation_ack_terminal_identity_not_contradicted(image))
		return false;

	if (!snapshot->transition_closed) {
		/* Only the exact submitted PREPARE CAS owner may retain an open
		 * source projection. This is not a fabricated closed-source proof. */
		if (!source_open_prepare || image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			|| image->observed_members_lo != image->expected_members_lo
			|| snapshot->record_generation == UINT64_MAX
			|| snapshot->record_generation + 1 != image->record_generation)
			return false;
	} else if (image->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
		if (snapshot->record_generation == UINT64_MAX
			|| snapshot->record_generation + 1 != image->record_generation)
			return false;
	} else if (snapshot->record_generation != image->record_generation) {
		/* A member accepts the COMMIT REQUEST before its original majority
		 * read completes.  The table is then one generation ahead of the
		 * closed PREPARE projection, with no local COMMIT ACK yet.  Retain
		 * only that exact pending carrier; this does not prove the read or
		 * permit an ACK, projection advance, or admission. */
		if (image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
			|| cluster_node_id == (int32)image->coordinator_node
			|| !semantic_activation_ack_member_present(image->expected_members_lo,
													   image->expected_members_hi, cluster_node_id)
			|| semantic_activation_ack_member_present(image->observed_members_lo,
													  image->observed_members_hi, cluster_node_id)
			|| snapshot->record_generation == 0 || snapshot->record_generation == UINT64_MAX
			|| snapshot->record_generation + 1 != image->record_generation)
			return false;
	}

	all_observed = image->observed_members_lo == image->expected_members_lo;
	if (image->flags
			!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| (all_observed ? CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE : 0))
		|| (image->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& image->capability_sample_digest != 0)
		|| (image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& image->capability_sample_digest == 0))
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	image_result = semantic_activation_ack_expected_image_check(
		image, image->expected_members_lo, image->expected_members_hi, image->transition_epoch,
		(int32)image->coordinator_node, cluster_node_id, local_capability_word);
	if (image_result != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH
		&& image_result != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING)
		return false;

	observed_mask = image->observed_members_lo;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool expected = semantic_activation_ack_member_present(image->expected_members_lo,
															   image->expected_members_hi, node);
		bool observed = node < 64 ? (observed_mask & (UINT64_C(1) << node)) != 0 : false;

		if (!expected) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&image->expected[node],
													sizeof(image->expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
				return false;
		} else if (observed) {
			if (!semantic_activation_ack_matches(&image->observed[node], &image->expected[node]))
				return false;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
			return false;
	}

	/* The coordinator additionally owns the exact utility/CAS lineage.  A
	 * member has no process-local CAS sequence; its exact closed projection
	 * and stage relation above permit retention, never admission. */
	if (cluster_node_id == (int32)image->coordinator_node
		&& (semantic_activation_lmon_prepare_cas_seq == 0
			|| semantic_activation_lmon_prepare_cas_utility_request_seq != image->round_nonce))
		return false;

	return true;
}

/* An incomplete SAMPLE is evidence owned by LMON, not an admission grant.
 * A missing coherent membership publication must not erase rows that other
 * members have already handed off. Check every observable contradiction;
 * the ordinary consumers still need a fresh coherent view before using any
 * retained row. BARRIER retains the complete SAMPLE expected image. */
static bool
semantic_activation_ack_source_open_carrier_not_contradicted(void)
{
	ClusterSemanticActivationAckTableV1 image;
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 members_lo;
	uint64 members_hi;
	uint64 epoch;
	uint32 required_caps;
	int node;

	if (!semantic_activation_ack_table_snapshot(&image) || !semantic_activation_snapshot(&snapshot)
		|| snapshot.transition_closed
		|| (image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& image.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
		|| image.expected_members_lo == 0 || image.expected_members_hi != 0
		|| image.observed_members_hi != 0
		|| (image.observed_members_lo & ~image.expected_members_lo) != 0 || image.round_nonce == 0
		|| snapshot.record_generation == UINT64_MAX
		|| image.record_generation != snapshot.record_generation + 1
		|| image.source_feature_bitmap != snapshot.active_bits
		|| image.transition_epoch != snapshot.formation_epoch
		|| image.transition_epoch != cluster_epoch_get_current()
		|| !semantic_activation_ack_round_required_caps(
			image.source_feature_bitmap, image.target_feature_bitmap, image.rollback_feature_bitmap,
			&required_caps))
		return false;
	if (cluster_reconfig_lmon_snapshot_admitted_membership(&members_lo, &members_hi, &epoch)
		&& (members_lo != image.expected_members_lo || members_hi != image.expected_members_hi
			|| epoch != image.transition_epoch))
		return false;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = semantic_activation_ack_member_present(image.expected_members_lo, 0, node);
		bool observed = semantic_activation_ack_member_present(image.observed_members_lo, 0, node);
		const SemanticActivationAckTuple *tuple;

		if ((cluster_membership_get_state(node) == CLUSTER_MEMBER_MEMBER) != member)
			return false;
		if (!member || (image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE && !observed))
			continue;
		tuple = image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE ? &image.observed[node]
																			: &image.expected[node];
		if (!semantic_activation_ack_tuple_structural(tuple, node, image.transition_epoch,
													  image.record_generation, required_caps)
			|| tuple->admitted_incarnation
				   != cluster_membership_get_last_admitted_incarnation(node))
			return false;
		if (node == cluster_node_id) {
			SemanticActivationAckTuple self;

			if (!semantic_activation_ack_self_tuple(node, cluster_ic_local_capability_word(),
													image.transition_epoch, image.record_generation,
													&self)
				|| !semantic_activation_ack_matches(tuple, &self))
				return false;
		} else {
			ClusterSfPeerCap capability;
			uint64 observed_incarnation = 0;
			uint64 observed_generation = 0;

			if (cluster_reconfig_get_observed_slot(node, &observed_incarnation,
												   &observed_generation)
				&& (observed_generation == 0 || observed_incarnation != tuple->boot_id
					|| cluster_reconfig_get_observed_epoch(node) != image.transition_epoch))
				return false;
			if (cluster_sf_peer_capability_record_snapshot(node, &capability)
				&& (!capability.valid || capability.bits != tuple->capability_word
					|| capability.generation != tuple->control_connection_generation
					|| capability.generation != tuple->capability_generation))
				return false;
		}
	}
	return true;
}

static void
semantic_activation_ack_lmon_drain(void)
{
	ClusterSemanticActivationAckTableV1 closed_image;
	SemanticActivationAdmissionSnapshot closed_snapshot;
	ClusterSemanticActivationAckTableV1 terminal_image;
	SemanticActivationAdmissionSnapshot terminal_snapshot;
	SemanticActivationAckIngressItem item;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 publication_seq;
	int32 current_coordinator_node;
	uint32 consumed = 0;
	bool closed_image_valid;
	bool closed_snapshot_valid;

	/* The original bounded ingress retains early current-boot frames until
	 * Startup has classified and loaded its own input. Peers may finish their
	 * EOR checkpoint earlier; taking their frame here would lose that proof. */
	if (cluster_shared_config
		&& (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_UNCLASSIFIED
			|| cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_LOADING
			|| (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_READY
				&& RecoveryInProgress())))
		return;

	/* Recovery ingress remains non-authoritative while a coherent observation
	 * is unavailable. Do not run the ordinary transition's invalidation rules
	 * against a startup header with no predecessor/expected rows. */
	if ((semantic_activation_restart.requested || semantic_activation_restart.have_open
		 || (cluster_shared_config
			 && cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_READY))
		&& !semantic_activation_restart.opened) {
		if (semantic_activation_restart.failed)
			return;
		if (!semantic_activation_restart_current()) {
			bool epoch_changed
				= semantic_activation_restart.diagnostic.nonce != 0
				  && cluster_epoch_get_current() != semantic_activation_restart.diagnostic.epoch;
			semantic_activation_restart_diagnostic_retry();
			semantic_activation_restart_diagnostic_note(0, cluster_node_id,
														epoch_changed
															? "SEMANTIC_RESTART_EPOCH_CHANGED"
															: "SEMANTIC_RESTART_AUTHORITY_PENDING",
														epoch_changed);
			return;
		}
		while (
			consumed++ < CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY
			&& semantic_activation_ack_ingress_poll(&semantic_activation_ack_local_ingress, &item))
			(void)semantic_activation_restart_ingress(&item);
		if (!semantic_activation_restart.failed)
			semantic_activation_ack_lmon_send_pending();
		return;
	}

	if (semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress) == 0) {
		if (SemanticActivationAckTable == NULL)
			return;
		publication_seq = pg_atomic_read_u64(&SemanticActivationAckTable->publication_seq);
		if ((publication_seq & UINT64_C(1)) == 0
			&& SemanticActivationAckTable->expected_members_lo == 0
			&& SemanticActivationAckTable->expected_members_hi == 0)
			return;
	}
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)) {
	authority_unavailable:
		/* A coherent admitted snapshot can be briefly unavailable while QVOTEC
		 * publishes its next observation.  Absence alone cannot erase either a
		 * completed OPEN carrier or an exact source-closed in-progress carrier.
		 * Consumers and stage drivers remain fail-closed until current authority
		 * is visible again; observable contradictions still invalidate the whole
		 * round below. */
		if (semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress) == 0
			&& semantic_activation_ack_local_pending_send.pending_members_lo == 0
			&& semantic_activation_ack_local_pending_send.pending_members_hi == 0
			&& !semantic_activation_ack_local_pending_send.invalidated
			&& !semantic_activation_ack_local_request_origin.active
			&& semantic_activation_ack_local_stage_ahead.count == 0
			&& !semantic_activation_ack_local_request_ahead.valid
			&& semantic_activation_ack_table_snapshot(&terminal_image)
			&& semantic_activation_snapshot(&terminal_snapshot)
			&& terminal_image.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			&& terminal_image.flags
				   == (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
			&& terminal_image.expected_members_lo != 0
			&& terminal_image.observed_members_lo == terminal_image.expected_members_lo
			&& terminal_image.observed_members_hi == terminal_image.expected_members_hi
			&& terminal_image.rollback_feature_bitmap == 0
			&& semantic_activation_ack_image_structural(&terminal_image)
			&& semantic_activation_full_ack_table_matches(
				terminal_image.observed, terminal_image.observed_members_lo,
				terminal_image.observed_members_hi, terminal_image.expected,
				terminal_image.expected_members_lo, terminal_image.expected_members_hi)
			&& !terminal_snapshot.transition_closed
			&& terminal_snapshot.active_bits == terminal_image.target_feature_bitmap
			&& terminal_snapshot.record_generation == terminal_image.record_generation
			&& terminal_snapshot.formation_epoch == terminal_image.transition_epoch
			&& cluster_epoch_get_current() == terminal_snapshot.formation_epoch
			&& semantic_activation_ack_terminal_identity_not_contradicted(&terminal_image))
			return;
		closed_image_valid = semantic_activation_ack_table_snapshot(&closed_image);
		closed_snapshot_valid
			= closed_image_valid && semantic_activation_snapshot(&closed_snapshot);
		if (closed_snapshot_valid
			&& semantic_activation_ack_carrier_not_contradicted(&closed_image, &closed_snapshot,
																false))
			return;
		if (semantic_activation_lmon_utility_round_retained())
			return;
		if (semantic_activation_ack_source_open_carrier_not_contradicted())
			return;
		/* Transport has already handed these positive frames to this LMON.
		 * Keep the original bounded ingress copy until it can be validated;
		 * retaining it neither installs a row nor acknowledges a stage. */
		if (semantic_activation_ack_table_snapshot(&terminal_image)
			&& terminal_image.expected_members_lo == 0 && terminal_image.expected_members_hi == 0
			&& semantic_activation_ack_ingress_peek(&semantic_activation_ack_local_ingress, &item)
			&& item.message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
			&& item.message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
			&& item.message.transition_epoch == cluster_epoch_get_current())
			return;
		/* Report the exact samples used by the failed retention check, before
		 * clearing the carrier.  These observations do not grant authority. */
		if (closed_image_valid
			&& (closed_image.expected_members_lo != 0 || closed_image.expected_members_hi != 0))
			ereport(
				LOG,
				(errmsg("semantic activation carrier invalidation (node %d)", cluster_node_id),
				 errdetail(
					 "reason=AUTHORITY_UNAVAILABLE_RETENTION_REJECTED stage=%u "
					 "nonce=%llu epoch=%llu generation=%llu expected=%llu/%llu "
					 "observed=%llu/%llu gate_valid=%d gate_epoch=%llu "
					 "gate_generation=%llu gate_closed=%d read_request=%llu",
					 (unsigned)closed_image.stage, (unsigned long long)closed_image.round_nonce,
					 (unsigned long long)closed_image.transition_epoch,
					 (unsigned long long)closed_image.record_generation,
					 (unsigned long long)closed_image.expected_members_lo,
					 (unsigned long long)closed_image.expected_members_hi,
					 (unsigned long long)closed_image.observed_members_lo,
					 (unsigned long long)closed_image.observed_members_hi,
					 (int)closed_snapshot_valid,
					 (unsigned long long)(closed_snapshot_valid ? closed_snapshot.formation_epoch
																: 0),
					 (unsigned long long)(closed_snapshot_valid ? closed_snapshot.record_generation
																: 0),
					 closed_snapshot_valid ? (int)closed_snapshot.transition_closed : -1,
					 (unsigned long long)semantic_activation_lmon_record_read_seq)));
		semantic_activation_ack_lmon_invalidate_active();
		if ((semantic_activation_ack_local_pending_send.pending_members_lo != 0
			 || semantic_activation_ack_local_pending_send.pending_members_hi != 0)
			&& semantic_activation_ack_local_pending_send.message.result
				   != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED) {
			semantic_activation_ack_local_pending_send.pending_members_lo = 0;
			semantic_activation_ack_local_pending_send.pending_members_hi = 0;
			semantic_activation_ack_local_pending_send.invalidated = true;
		}
		while (consumed < CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY
			   && semantic_activation_ack_ingress_peek(&semantic_activation_ack_local_ingress,
													   &item)) {
			if (item.message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
				&& item.message.result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK
				&& item.message.transition_epoch == cluster_epoch_get_current())
				break;
			(void)semantic_activation_ack_ingress_poll(&semantic_activation_ack_local_ingress,
													   &item);
			consumed++;
			if (!semantic_activation_ack_pending_send_begin_refused(
					&semantic_activation_ack_local_pending_send, &item,
					CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED))
				continue;
		}
		semantic_activation_ack_lmon_send_pending();
		return;
	}
	semantic_activation_ack_lmon_revalidate_active(current_members_lo, current_members_hi,
												   current_epoch, current_coordinator_node);
	(void)semantic_activation_ack_lmon_consume_request_ahead(
		current_members_lo, current_members_hi, current_epoch, current_coordinator_node);

	while (consumed < CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY
		   && semantic_activation_ack_ingress_pending(&semantic_activation_ack_local_ingress)
				  != 0) {
		if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													   &current_members_hi, &current_epoch,
													   &current_coordinator_node)) {
			goto authority_unavailable;
		}
		if (!semantic_activation_ack_ingress_poll(&semantic_activation_ack_local_ingress, &item))
			break;
		consumed++;
		if (semantic_activation_restart_ingress(&item))
			continue;
		/* A CLEAN carrier cannot be consumed by an ordinary activation stage. */
		if (!semantic_activation_bytes_are_zero(item.message.restart_binding, 32))
			continue;
		if (item.message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK) {
			SemanticActivationAckConsumeResult apply_result
				= semantic_activation_ack_lmon_apply_item(&item, current_members_lo,
														  current_members_hi, current_epoch,
														  current_coordinator_node);

			if (apply_result == SEMANTIC_ACTIVATION_ACK_CONSUME_STALE)
				apply_result = semantic_activation_ack_lmon_retain_stage_ahead(
					&item, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node);

			ereport(LOG, (errmsg("bit22 cutover (node %d): coordinator applied "
								 "member ACK stage=%u src=%d result=%d",
								 cluster_node_id, (unsigned)item.message.stage,
								 item.authenticated_source_node_id, (int)apply_result)));
			(void)apply_result;
			(void)semantic_activation_ack_lmon_consume_request_ahead(
				current_members_lo, current_members_hi, current_epoch, current_coordinator_node);
		} else if (item.message.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST) {
			SemanticActivationAdmissionSnapshot snapshot;
			ClusterSemanticActivationAckTableV1 image;
			SemanticActivationAckConsumeResult result;
			uint32 local_capability_word = cluster_ic_local_capability_word();

			if (!semantic_activation_snapshot(&snapshot)) {
				ereport(LOG,
						(errmsg("semantic activation REQUEST snapshot unavailable (node %d)",
								cluster_node_id),
						 errdetail("stage=%u src=%d nonce=%llu epoch=%llu generation=%llu",
								   (unsigned)item.message.stage, item.authenticated_source_node_id,
								   (unsigned long long)item.message.round_nonce,
								   (unsigned long long)item.message.transition_epoch,
								   (unsigned long long)item.message.record_generation)));
				continue;
			}
			/* The next REQUEST can overtake this member's earlier ACK to a
			 * different peer. Retain it under the existing exact request owner
			 * until the previous fanout has transferred every destination. */
			if ((semantic_activation_ack_local_pending_send.pending_members_lo != 0
				 || semantic_activation_ack_local_pending_send.pending_members_hi != 0)
				&& item.message.stage > semantic_activation_ack_local_pending_send.message.stage) {
				(void)semantic_activation_ack_lmon_retain_request_ahead(
					&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node, local_capability_word);
				continue;
			}
			if (item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE) {
				result = semantic_activation_ack_lmon_accept_current_sample_request(
					&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node, local_capability_word);
				if (result == SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED) {
					result = semantic_activation_ack_lmon_retain_request_ahead(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
					if (result == SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
						|| result == SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE
						|| result == SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED)
						continue;
				}
			} else if (item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER) {
				bool bit22 = (item.message.target_feature_bitmap
							  & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
							 != 0;

				if (bit22)
					result = semantic_activation_ack_lmon_accept_current_barrier_request_bit22(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node);
				else
					result = semantic_activation_ack_lmon_accept_current_barrier_request(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
				if (!bit22 && result == SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED) {
					result = semantic_activation_ack_lmon_retain_request_ahead(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
					if (result == SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
						|| result == SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE
						|| result == SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED)
						continue;
				}
				if (!semantic_activation_ack_lmon_apply_stage_ahead(
						&item, result, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node))
					continue;
				continue;
			} else if (item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
					   || item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
					   || item.message.stage
							  == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
				/* RF-ROOT P9 verification (cold-formation): the bit22
				 * cutover round's later-stage requests use the
				 * round-parameterized accept (member set from the ACK
				 * table, target carries bit22); the R4 accepts are
				 * four-member hardcoded and would reject them. */
				SemanticActivationAckConsumeResult acc;

				if ((item.message.target_feature_bitmap
					 & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
					!= 0) {
					acc = semantic_activation_ack_lmon_accept_current_request_bit22(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);

					ereport(LOG, (errmsg("bit22 cutover (node %d): member accept "
										 "stage=%u result=%d",
										 cluster_node_id, (unsigned)item.message.stage, (int)acc)));
					(void)acc;
				} else if (item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED)
					acc = semantic_activation_ack_lmon_accept_current_prepared_request(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
				else
					acc = semantic_activation_ack_lmon_accept_current_commit_applied_request(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
				if (item.message.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
					ereport(LOG,
							(errmsg("semantic activation COMMIT REQUEST consumed (node %d)",
									cluster_node_id),
							 errdetail("src=%d nonce=%llu epoch=%llu generation=%llu result=%d "
									   "gate_epoch=%llu gate_generation=%llu gate_closed=%d",
									   item.authenticated_source_node_id,
									   (unsigned long long)item.message.round_nonce,
									   (unsigned long long)item.message.transition_epoch,
									   (unsigned long long)item.message.record_generation, (int)acc,
									   (unsigned long long)snapshot.formation_epoch,
									   (unsigned long long)snapshot.record_generation,
									   (int)snapshot.transition_closed)));
				if (acc == SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED) {
					acc = semantic_activation_ack_lmon_retain_request_ahead(
						&item, &snapshot, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, local_capability_word);
					if (acc == SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
						|| acc == SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE
						|| acc == SEMANTIC_ACTIVATION_ACK_CONSUME_INVALIDATED)
						continue;
				}
				(void)semantic_activation_ack_lmon_apply_stage_ahead(
					&item, acc, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node);
				continue;
			} else
				continue;
			if (!semantic_activation_ack_lmon_apply_stage_ahead(&item, result, current_members_lo,
																current_members_hi, current_epoch,
																current_coordinator_node))
				continue;
			if (result != SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED)
				continue;
			if (!semantic_activation_ack_table_snapshot(&image)
				|| !semantic_activation_ack_pending_send_begin_positive(
					&semantic_activation_ack_local_pending_send, &item.message, cluster_node_id,
					&image.observed[cluster_node_id]))
				semantic_activation_ack_lmon_invalidate_active();
		}
	}
	semantic_activation_ack_lmon_send_pending();
}

typedef enum SemanticActivationHeldLocks {
	SEMANTIC_ACTIVATION_HELD_NONE = 0,
	SEMANTIC_ACTIVATION_HELD_RESOURCE = UINT32_C(1),
	SEMANTIC_ACTIVATION_HELD_BUFFER = UINT32_C(2),
	SEMANTIC_ACTIVATION_HELD_SLRU = UINT32_C(4),
	SEMANTIC_ACTIVATION_HELD_UNDO_IO = UINT32_C(8),
	SEMANTIC_ACTIVATION_HELD_IC_DISPATCH = UINT32_C(16),
	SEMANTIC_ACTIVATION_HELD_ALL_FORBIDDEN = UINT32_C(31)
} SemanticActivationHeldLocks;

typedef enum SemanticActivationWaitEdge {
	SEMANTIC_ACTIVATION_WAIT_UTILITY_TO_LMON = 0,
	SEMANTIC_ACTIVATION_WAIT_LMON_TO_QVOTEC = 1,
	SEMANTIC_ACTIVATION_WAIT_LMON_TO_PEER_ACK = 2,
	SEMANTIC_ACTIVATION_WAIT_LMON_TO_CONTROL_BARRIER = 3
} SemanticActivationWaitEdge;

typedef enum SemanticActivationActor {
	SEMANTIC_ACTIVATION_ACTOR_PROCESS_UTILITY = 0,
	SEMANTIC_ACTIVATION_ACTOR_LMON,
	SEMANTIC_ACTIVATION_ACTOR_QVOTEC,
	SEMANTIC_ACTIVATION_ACTOR_LMS,
	SEMANTIC_ACTIVATION_ACTOR_DATA
} SemanticActivationActor;

typedef enum SemanticActivationEffect {
	SEMANTIC_ACTIVATION_EFFECT_NONE = 0,
	SEMANTIC_ACTIVATION_EFFECT_REQUEST_PUBLICATION = UINT32_C(1),
	SEMANTIC_ACTIVATION_EFFECT_PGSA_WRITE = UINT32_C(2),
	SEMANTIC_ACTIVATION_EFFECT_SOURCE_CLOSE = UINT32_C(4),
	SEMANTIC_ACTIVATION_EFFECT_TARGET_OPEN = UINT32_C(8),
	SEMANTIC_ACTIVATION_EFFECT_ACK_MUTATION = UINT32_C(16),
	SEMANTIC_ACTIVATION_EFFECT_CONTROL_WIRE = UINT32_C(32),
	SEMANTIC_ACTIVATION_EFFECT_DATA_WIRE = UINT32_C(64)
} SemanticActivationEffect;

static bool semantic_activation_snapshot(SemanticActivationAdmissionSnapshot *snapshot);
static bool
semantic_activation_lmon_publish_gate(const SemanticActivationAdmissionSnapshot *snapshot,
									  uint64 active_bits, uint64 record_generation,
									  uint64 formation_epoch, bool transition_closed);
static bool semantic_activation_counter_increment(pg_atomic_uint32 *counter);
static bool semantic_activation_ensure_exit_hook(void);
static void semantic_activation_release_debt(ClusterSemanticAdmissionSide side, int feature_index);

static uint16
semantic_activation_read_u16_le(const uint8 *bytes)
{
	return (uint16)bytes[0] | ((uint16)bytes[1] << 8);
}

static uint32
semantic_activation_read_u32_le(const uint8 *bytes)
{
	return (uint32)bytes[0] | ((uint32)bytes[1] << 8) | ((uint32)bytes[2] << 16)
		   | ((uint32)bytes[3] << 24);
}

static uint64
semantic_activation_read_u64_le(const uint8 *bytes)
{
	uint64 value = 0;
	int i;

	for (i = 7; i >= 0; i--)
		value = (value << 8) | bytes[i];
	return value;
}

static void
semantic_activation_write_u16_le(uint8 *bytes, uint16 value)
{
	bytes[0] = (uint8)value;
	bytes[1] = (uint8)(value >> 8);
}

static void
semantic_activation_write_u32_le(uint8 *bytes, uint32 value)
{
	bytes[0] = (uint8)value;
	bytes[1] = (uint8)(value >> 8);
	bytes[2] = (uint8)(value >> 16);
	bytes[3] = (uint8)(value >> 24);
}

static void
semantic_activation_write_u64_le(uint8 *bytes, uint64 value)
{
	int i;

	for (i = 0; i < 8; i++) {
		bytes[i] = (uint8)value;
		value >>= 8;
	}
}

static bool
semantic_activation_bytes_are_zero(const uint8 *bytes, Size len)
{
	Size i;

	for (i = 0; i < len; i++) {
		if (bytes[i] != 0)
			return false;
	}
	return true;
}

static void
semantic_activation_set_refusal(ClusterSemanticActivationRefusal *refusal,
								ClusterSemanticActivationResult result, uint64 feature_bit,
								uint64 expected_generation)
{
	if (refusal == NULL)
		return;

	refusal->result = result;
	refusal->feature_bit = feature_bit;
	refusal->expected_generation = expected_generation;
}

static ClusterSemanticActivationResult
r4_pre_prepare_readiness(uint64 expected_generation, ClusterSemanticActivationRefusal *refusal);

static pg_attribute_unused() ClusterSemanticActivationResult
semantic_activation_select_majority(const ClusterSemanticRecordSample *samples, uint32 n_samples,
									uint8 selected[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES],
									bool *implicit_open)
{
	uint32 majority;
	uint32 zero_count = 0;
	uint32 i;

	if (selected != NULL)
		memset(selected, 0, CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES);
	if (implicit_open != NULL)
		*implicit_open = false;
	if (samples == NULL || n_samples == 0 || selected == NULL)
		return CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD;

	majority = n_samples / 2 + 1;
	for (i = 0; i < n_samples; i++) {
		if (samples[i].readable
			&& semantic_activation_bytes_are_zero(samples[i].bytes,
												  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES))
			zero_count++;
	}
	if (zero_count >= majority) {
		if (implicit_open != NULL)
			*implicit_open = true;
		return CLUSTER_SEMANTIC_ACTIVATION_OK;
	}

	/* An exact valid byte image, rather than merely a generation, must win. */
	for (i = 0; i < n_samples; i++) {
		ClusterSemanticActivationRecord record;
		uint32 identical = 0;
		uint32 j;

		if (!samples[i].readable
			|| semantic_activation_bytes_are_zero(samples[i].bytes,
												  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES)
			|| !cluster_semantic_activation_record_decode(samples[i].bytes, &record, NULL))
			continue;

		for (j = 0; j < n_samples; j++) {
			if (samples[j].readable
				&& memcmp(samples[i].bytes, samples[j].bytes,
						  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES)
					   == 0)
				identical++;
		}
		if (identical >= majority) {
			memcpy(selected, samples[i].bytes, CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES);
			return CLUSTER_SEMANTIC_ACTIVATION_OK;
		}
	}

	/* A split record at one generation is never reclassified as legacy zero. */
	for (i = 0; i < n_samples; i++) {
		ClusterSemanticActivationRecord left;
		uint32 j;

		if (!samples[i].readable
			|| semantic_activation_bytes_are_zero(samples[i].bytes,
												  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES)
			|| !cluster_semantic_activation_record_decode(samples[i].bytes, &left, NULL))
			continue;
		for (j = i + 1; j < n_samples; j++) {
			ClusterSemanticActivationRecord right;

			if (!samples[j].readable
				|| semantic_activation_bytes_are_zero(samples[j].bytes,
													  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES)
				|| !cluster_semantic_activation_record_decode(samples[j].bytes, &right, NULL))
				continue;
			if (left.record_generation == right.record_generation
				&& memcmp(samples[i].bytes, samples[j].bytes,
						  CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES)
					   != 0)
				return CLUSTER_SEMANTIC_ACTIVATION_RECORD_CONFLICT;
		}
	}

	return CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD;
}

static pg_attribute_unused() bool
semantic_activation_fsm_next(SemanticActivationState current, bool reverse,
							 SemanticActivationState *next)
{
	(void)reverse;
	if (next == NULL || current < SEMANTIC_ACTIVATION_STATE_SOURCE_OPEN
		|| current >= SEMANTIC_ACTIVATION_STATE_TARGET_OPEN)
		return false;

	*next = (SemanticActivationState)(current + 1);
	return true;
}

static pg_attribute_unused() SemanticActivationCallbackKind
semantic_activation_callback_for_state(SemanticActivationState state)
{
	switch (state) {
	case SEMANTIC_ACTIVATION_STATE_SOURCE_ADMISSION_STOPPED:
		return SEMANTIC_ACTIVATION_CALLBACK_CLOSE_SOURCE;
	case SEMANTIC_ACTIVATION_STATE_SOURCE_LOGICAL_ZERO:
		return SEMANTIC_ACTIVATION_CALLBACK_LOGICAL_ZERO;
	case SEMANTIC_ACTIVATION_STATE_ORDERED_TRANSPORT_BARRIER:
		return SEMANTIC_ACTIVATION_CALLBACK_TRANSPORT_BARRIER;
	case SEMANTIC_ACTIVATION_STATE_TRANSPORT_BACKED_ZERO:
		return SEMANTIC_ACTIVATION_CALLBACK_TRANSPORT_ZERO;
	case SEMANTIC_ACTIVATION_STATE_EPOCH_CAPABILITY_BARRIER:
		return SEMANTIC_ACTIVATION_CALLBACK_EPOCH_CAPABILITY_BARRIER;
	case SEMANTIC_ACTIVATION_STATE_TARGET_STAGED:
		return SEMANTIC_ACTIVATION_CALLBACK_PREPARE_TARGET;
	case SEMANTIC_ACTIVATION_STATE_TARGET_COMMITTED_CLOSED:
		return SEMANTIC_ACTIVATION_CALLBACK_APPLY_TARGET_CLOSED;
	case SEMANTIC_ACTIVATION_STATE_TARGET_OPEN:
		return SEMANTIC_ACTIVATION_CALLBACK_OPEN_TARGET;
	default:
		return SEMANTIC_ACTIVATION_CALLBACK_NONE;
	}
}

static pg_attribute_unused() bool
semantic_activation_source_target_exclusive(bool source_open, bool target_open)
{
	return !(source_open && target_open);
}

static pg_attribute_unused() bool
semantic_activation_failure_policy(SemanticActivationState state,
								   SemanticActivationFailurePolicy *policy)
{
	if (policy == NULL || state < SEMANTIC_ACTIVATION_STATE_SOURCE_OPEN
		|| state > SEMANTIC_ACTIVATION_STATE_TARGET_COMMITTED_CLOSED)
		return false;

	policy->target = SEMANTIC_ACTIVATION_STATE_SOURCE_OPEN;
	policy->admission_closed_until_source_open = state != SEMANTIC_ACTIVATION_STATE_SOURCE_OPEN;
	policy->revert_source_closed = state == SEMANTIC_ACTIVATION_STATE_TARGET_COMMITTED_CLOSED;
	return true;
}

static bool
semantic_activation_ack_tuple_encode(const SemanticActivationAckTuple *tuple,
									 uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES])
	pg_attribute_unused();
static bool semantic_activation_ack_sample_digest(const ClusterSemanticActivationAckTableV1 *image,
												  uint64 *digest_out) pg_attribute_unused();

static bool
semantic_activation_ack_tuple_encode(const SemanticActivationAckTuple *tuple,
									 uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES])
{
	uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES];

	if (tuple == NULL || bytes == NULL)
		return false;
	memset(encoded, 0, sizeof(encoded));
	semantic_activation_write_u32_le(encoded, tuple->node_id);
	semantic_activation_write_u64_le(encoded + 8, tuple->boot_id);
	semantic_activation_write_u64_le(encoded + 16, tuple->admitted_incarnation);
	semantic_activation_write_u64_le(encoded + 24, tuple->control_connection_generation);
	semantic_activation_write_u32_le(encoded + 32, tuple->capability_word);
	semantic_activation_write_u64_le(encoded + 40, tuple->capability_generation);
	semantic_activation_write_u64_le(encoded + 48, tuple->transition_epoch);
	semantic_activation_write_u64_le(encoded + 56, tuple->record_generation);
	memcpy(bytes, encoded, sizeof(encoded));
	return true;
}

static bool
semantic_activation_ack_sample_digest(const ClusterSemanticActivationAckTableV1 *image,
									  uint64 *digest_out)
{
	uint8 input[72 + 4 * CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES];
	uint8 sha256[PG_SHA256_DIGEST_LENGTH];
	pg_cryptohash_ctx *ctx;
	uint64 digest = 0;
	bool success = false;
	int node;
	int i;

	if (digest_out == NULL)
		return false;
	*digest_out = 0;
	if (image == NULL || image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| image->flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| image->coordinator_node != UINT32_C(0) || image->round_nonce == 0
		|| image->expected_members_lo != UINT64_C(0x0f) || image->expected_members_hi != 0
		|| image->observed_members_lo != UINT64_C(0x0f) || image->observed_members_hi != 0
		|| image->record_generation == 0 || image->capability_sample_digest != 0
		|| !semantic_activation_ack_image_structural(image)
		|| !semantic_activation_full_ack_table_matches(
			image->observed, image->observed_members_lo, image->observed_members_hi,
			image->expected, image->expected_members_lo, image->expected_members_hi))
		return false;

	memset(input, 0, sizeof(input));
	semantic_activation_write_u32_le(input, CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC);
	/* This is the unchanged durable sample digest domain, not ACK wire. */
	semantic_activation_write_u16_le(input + 4, UINT16_C(1));
	semantic_activation_write_u16_le(input + 6, CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES);
	semantic_activation_write_u64_le(input + 8, image->transition_epoch);
	semantic_activation_write_u64_le(input + 16, image->record_generation);
	semantic_activation_write_u64_le(input + 24, image->expected_members_lo);
	semantic_activation_write_u64_le(input + 32, image->expected_members_hi);
	semantic_activation_write_u64_le(input + 40, image->source_feature_bitmap);
	semantic_activation_write_u64_le(input + 48, image->target_feature_bitmap);
	semantic_activation_write_u64_le(input + 56, image->rollback_feature_bitmap);
	semantic_activation_write_u32_le(input + 64, UINT32_C(4));
	for (node = 0; node < 4; node++) {
		if (!semantic_activation_ack_tuple_encode(
				&image->expected[node],
				input + 72 + node * CLUSTER_SEMANTIC_ACTIVATION_ACK_TUPLE_BYTES))
			return false;
	}

	ctx = pg_cryptohash_create(PG_SHA256);
	if (ctx == NULL)
		return false;
	if (pg_cryptohash_init(ctx) < 0 || pg_cryptohash_update(ctx, input, sizeof(input)) < 0
		|| pg_cryptohash_final(ctx, sha256, sizeof(sha256)) < 0)
		goto done;
	for (i = 0; i < 8; i++)
		digest = (digest << 8) | sha256[i];
	if (digest == 0)
		goto done;
	*digest_out = digest;
	success = true;

done:
	pg_cryptohash_free(ctx);
	return success;
}

static bool
semantic_activation_ack_matches(const SemanticActivationAckTuple *observed,
								const SemanticActivationAckTuple *expected)
{
	if (observed != NULL && expected != NULL) {
		cluster_gcs_block_acquire_stale_observe("peer.row.node_id", observed->node_id, expected->node_id, observed->node_id != expected->node_id);
		cluster_gcs_block_acquire_stale_observe("peer.row.boot_id", observed->boot_id, expected->boot_id, observed->boot_id != expected->boot_id);
		cluster_gcs_block_acquire_stale_observe("peer.row.admitted_incarnation", observed->admitted_incarnation, expected->admitted_incarnation, observed->admitted_incarnation != expected->admitted_incarnation);
		cluster_gcs_block_acquire_stale_observe("peer.row.control_connection_generation", observed->control_connection_generation, expected->control_connection_generation, observed->control_connection_generation != expected->control_connection_generation);
		cluster_gcs_block_acquire_stale_observe("peer.row.capability_word", observed->capability_word, expected->capability_word, observed->capability_word != expected->capability_word);
		cluster_gcs_block_acquire_stale_observe("peer.row.capability_generation", observed->capability_generation, expected->capability_generation, observed->capability_generation != expected->capability_generation);
		cluster_gcs_block_acquire_stale_observe("peer.row.transition_epoch", observed->transition_epoch, expected->transition_epoch, observed->transition_epoch != expected->transition_epoch);
		cluster_gcs_block_acquire_stale_observe("peer.row.record_generation", observed->record_generation, expected->record_generation, observed->record_generation != expected->record_generation);
	}
	return observed != NULL && expected != NULL && observed->node_id == expected->node_id
		   && observed->boot_id == expected->boot_id
		   && observed->admitted_incarnation == expected->admitted_incarnation
		   && observed->control_connection_generation == expected->control_connection_generation
		   && observed->capability_word == expected->capability_word
		   && observed->capability_generation == expected->capability_generation
		   && observed->transition_epoch == expected->transition_epoch
		   && observed->record_generation == expected->record_generation;
}

/* The ACK bitmap is part of the proof, not a cache hint: no missing or extra
 * node may be ignored, and every member must match its complete current tuple. */
static bool semantic_activation_full_ack_table_matches(
	const SemanticActivationAckTuple observed[CLUSTER_MAX_NODES], uint64 observed_members_lo,
	uint64 observed_members_hi, const SemanticActivationAckTuple expected[CLUSTER_MAX_NODES],
	uint64 expected_members_lo, uint64 expected_members_hi) pg_attribute_unused();

static bool
semantic_activation_full_ack_table_matches(
	const SemanticActivationAckTuple observed[CLUSTER_MAX_NODES], uint64 observed_members_lo,
	uint64 observed_members_hi, const SemanticActivationAckTuple expected[CLUSTER_MAX_NODES],
	uint64 expected_members_lo, uint64 expected_members_hi)
{
	int node;

	if (observed == NULL || expected == NULL
		|| (expected_members_lo == 0 && expected_members_hi == 0)
		|| observed_members_lo != expected_members_lo || observed_members_hi != expected_members_hi)
		return false;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = node < 64 ? (expected_members_lo & (UINT64_C(1) << node)) != 0
								: (expected_members_hi & (UINT64_C(1) << (node - 64))) != 0;

		if (!member)
			continue;
		if (expected[node].node_id != (uint32)node || expected[node].boot_id == 0
			|| expected[node].admitted_incarnation == 0
			|| expected[node].control_connection_generation == 0
			|| (expected[node].capability_word & CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS)
				   != CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS
			|| expected[node].capability_generation == 0 || expected[node].record_generation == 0
			|| !semantic_activation_ack_matches(&observed[node], &expected[node]))
			return false;
	}
	return true;
}

/* These comparisons inspect the same local immutable image as the original
 * predicate. No live authority is sampled again to explain a failed check. */
static bool
semantic_stop_tuple_matches(SemanticStopTrace *trace, const char *prefix,
							const SemanticActivationAckTuple *current,
							const SemanticActivationAckTuple *expected)
{
	bool matches = semantic_activation_ack_matches(current, expected);
	if (!matches && trace != NULL && trace->predicate[0] == '\0') {
		char name[112];
#define STOP_TUPLE_FIELD(field)                                                                    \
	do {                                                                                           \
		snprintf(name, sizeof(name), "%s.%s", prefix, #field);                                     \
		if (semantic_stop_ne(trace, name, current->field, expected->field))                        \
			return false;                                                                          \
	} while (0)
		STOP_TUPLE_FIELD(node_id);
		STOP_TUPLE_FIELD(boot_id);
		STOP_TUPLE_FIELD(admitted_incarnation);
		STOP_TUPLE_FIELD(control_connection_generation);
		STOP_TUPLE_FIELD(capability_word);
		STOP_TUPLE_FIELD(capability_generation);
		STOP_TUPLE_FIELD(transition_epoch);
		STOP_TUPLE_FIELD(record_generation);
#undef STOP_TUPLE_FIELD
	}
	return matches;
}

static bool
semantic_stop_full_ack_bad(SemanticStopTrace *trace,
						   const ClusterSemanticActivationAckTableV1 *image)
{
	bool matches = semantic_activation_full_ack_table_matches(
		image->observed, image->observed_members_lo, image->observed_members_hi, image->expected,
		image->expected_members_lo, image->expected_members_hi);
	if (matches || trace == NULL)
		return !matches;
	if (semantic_stop_bad(trace, "ack.members_empty",
						  image->expected_members_lo == 0 && image->expected_members_hi == 0)
		|| semantic_stop_ne(trace, "ack.observed_members_lo", image->observed_members_lo,
							image->expected_members_lo)
		|| semantic_stop_ne(trace, "ack.observed_members_hi", image->observed_members_hi,
							image->expected_members_hi))
		return true;
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (!semantic_activation_ack_member_present(image->expected_members_lo,
													image->expected_members_hi, node))
			continue;
		trace->member = node;
		if (semantic_stop_ne(trace, "ack.expected.node_id", image->expected[node].node_id, node)
			|| semantic_stop_outside(trace, "ack.expected.boot_id", image->expected[node].boot_id,
									 1, UINT64_MAX)
			|| semantic_stop_outside(trace, "ack.expected.admitted_incarnation",
									 image->expected[node].admitted_incarnation, 1, UINT64_MAX)
			|| semantic_stop_outside(trace, "ack.expected.control_connection_generation",
									 image->expected[node].control_connection_generation, 1,
									 UINT64_MAX)
			|| semantic_stop_ne(trace, "ack.expected.required_caps",
								image->expected[node].capability_word
									& CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS,
								CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS)
			|| semantic_stop_outside(trace, "ack.expected.capability_generation",
									 image->expected[node].capability_generation, 1, UINT64_MAX)
			|| semantic_stop_outside(trace, "ack.expected.record_generation",
									 image->expected[node].record_generation, 1, UINT64_MAX)
			|| !semantic_stop_tuple_matches(trace, "ack.observed", &image->observed[node],
											&image->expected[node]))
			return true;
	}
	(void)semantic_stop_bad(trace, "ack.full_table", true);
	return true;
}

static ClusterSemanticResourceXPeerOpenResult
semantic_activation_ack_complete_image_check_internal(
	const ClusterSemanticActivationAckTableV1 *image, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	int32 local_node_id, uint32 local_capability_word,
	const ClusterSemanticActivationRecord *stop_record, const uint8 *stop_root,
	SemanticStopTrace *trace)
{
	SemanticActivationAckTuple current;
	ClusterSfPeerCap capability;
	uint32 required_caps;
	uint64 admitted_incarnation;
	bool observation_pending = false;
	int node;

	if (semantic_stop_bad(trace, "ack.image_missing", image == NULL)
		|| semantic_stop_outside(trace, "ack.local_node_id", local_node_id, 0,
								 CLUSTER_MAX_NODES - 1)
		|| semantic_stop_outside(trace, "ack.coordinator_range", current_coordinator_node, 0,
								 CLUSTER_MAX_NODES - 1)
		|| semantic_stop_outside(trace, "ack.stage", image->stage,
								 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE,
								 CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		|| semantic_stop_outside(trace, "ack.round_nonce", image->round_nonce, 1, UINT64_MAX)
		|| semantic_stop_outside(trace, "ack.record_generation", image->record_generation, 1,
								 UINT64_MAX)
		|| semantic_stop_ne(trace, "ack.coordinator_node", image->coordinator_node,
							(uint32)current_coordinator_node)
		|| semantic_stop_ne(trace, "ack.expected_members_lo", image->expected_members_lo,
							current_members_lo)
		|| semantic_stop_ne(trace, "ack.expected_members_hi", image->expected_members_hi,
							current_members_hi)
		|| semantic_stop_ne(trace, "ack.transition_epoch", image->transition_epoch, current_epoch)
		|| semantic_stop_ne(trace, "ack.required_caps_valid",
							semantic_activation_ack_round_required_caps(
								image->source_feature_bitmap, image->target_feature_bitmap,
								image->rollback_feature_bitmap, &required_caps),
							true)
		|| semantic_stop_ne(trace, "ack.local.required_caps", local_capability_word & required_caps,
							required_caps)
		|| semantic_stop_ne(trace, "ack.local_member_present",
							semantic_activation_ack_member_present(
								current_members_lo, current_members_hi, local_node_id),
							true)
		|| semantic_stop_ne(trace, "ack.complete_flags",
							image->flags
								& (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE),
							CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| semantic_stop_full_ack_bad(trace, image))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (!semantic_activation_ack_member_present(current_members_lo, current_members_hi, node))
			continue;
		admitted_incarnation = cluster_membership_get_last_admitted_incarnation(node);
		if (trace != NULL) {
			/* A later pass may reject before rebuilding the current tuple. */
			memset(&trace->live[node], 0, sizeof(trace->live[node]));
			trace->member = node;
			trace->live[node].stage = trace->stage;
			trace->live[node].sampled = true;
			trace->live[node].admitted = admitted_incarnation;
		}
		if (semantic_stop_ne(trace, "ack.member.transition_epoch",
							 image->expected[node].transition_epoch, current_epoch)
			|| semantic_stop_ne(trace, "ack.member.record_generation",
								image->expected[node].record_generation, image->record_generation)
			|| semantic_stop_ne(trace, "ack.member.membership_state",
								semantic_stop_member_state(trace, node), CLUSTER_MEMBER_MEMBER)
			|| (admitted_incarnation != 0
				&& (semantic_stop_ne(trace, "ack.member.admitted_incarnation", admitted_incarnation,
									 image->expected[node].admitted_incarnation)
					|| semantic_stop_ne(trace, "ack.member.observed_incarnation",
										admitted_incarnation,
										image->observed[node].admitted_incarnation)
					|| (node != local_node_id
						&& semantic_stop_ne(trace, "ack.member.boot_id", admitted_incarnation,
											image->expected[node].boot_id)))))
			return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
		if (node == local_node_id) {
			uint64 self_incarnation = cluster_qvotec_get_self_incarnation();
			if (trace != NULL)
				trace->live[node].self = self_incarnation;

			if (semantic_stop_ne(trace, "ack.self.required_caps",
								 local_capability_word
									 & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS,
								 CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
				|| semantic_stop_ne(trace, "ack.self.capability_word", local_capability_word,
									image->expected[node].capability_word)
				|| (self_incarnation != 0
					&& (semantic_stop_ne(trace, "ack.self.boot_id", self_incarnation,
										 image->expected[node].boot_id)
						|| semantic_stop_ne(trace, "ack.self.observed_boot_id", self_incarnation,
											image->observed[node].boot_id)
						|| semantic_stop_ne(trace, "ack.self.control_connection_generation",
											self_incarnation,
											image->expected[node].control_connection_generation)
						|| semantic_stop_ne(trace, "ack.self.capability_generation",
											self_incarnation,
											image->expected[node].capability_generation)
						|| (admitted_incarnation != 0
							&& semantic_stop_ne(trace, "ack.self.admitted_incarnation",
												self_incarnation, admitted_incarnation)))))
				return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
			if (self_incarnation == 0 || admitted_incarnation == 0) {
				if (trace != NULL && trace->pending_predicate == NULL) {
					trace->pending_predicate = self_incarnation == 0
												   ? "ack.self.incarnation_missing"
												   : "ack.member.admitted_missing";
					trace->pending_member = node;
				}
				observation_pending = true;
				continue;
			}
			memset(&current, 0, sizeof(current));
			current.node_id = (uint32)node;
			current.boot_id = self_incarnation;
			current.admitted_incarnation = admitted_incarnation;
			current.control_connection_generation = self_incarnation;
			current.capability_word = local_capability_word;
			current.capability_generation = self_incarnation;
			current.transition_epoch = current_epoch;
			current.record_generation = image->record_generation;
		} else {
			if (semantic_stop_ne(trace, "ack.peer.capability_snapshot",
								 cluster_sf_peer_capability_record_snapshot(node, &capability),
								 true))
				return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
			if (trace != NULL) {
				trace->live[node].have_capability = true;
				trace->live[node].capability = capability;
			}
			if (!capability.valid) {
				/* Online acquisition still requires a live HELLO. Only the
				 * final normal-stop receipt may outlive that connection, after
				 * five real predecessor legs under this exact OPEN/root. The
				 * store is not repaired and the sixth leg is never inferred. */
				if (stop_record != NULL && stop_root != NULL && capability.bits == 0
					&& admitted_incarnation != 0 && capability.generation != 0
					&& capability.generation == image->expected[node].capability_generation
					&& capability.generation == image->expected[node].control_connection_generation
					&& cluster_normal_stop_peer_receipt_tail(stop_record, stop_root, node,
															 admitted_incarnation))
					continue;
				if (trace != NULL && trace->pending_predicate == NULL) {
					trace->pending_predicate = "ack.peer.capability_valid";
					trace->pending_member = node;
					trace->pending_operands_known = true;
					trace->pending_expected = 1;
					trace->pending_current = 0;
				}
				observation_pending = true;
				continue;
			}
			if (semantic_stop_outside(trace, "ack.peer.generation_valid", capability.generation, 1,
									  UINT64_MAX)
				|| semantic_stop_ne(trace, "ack.peer.required_caps",
									capability.bits & required_caps, required_caps)
				|| semantic_stop_ne(trace, "ack.peer.capability_generation", capability.generation,
									image->expected[node].capability_generation)
				|| semantic_stop_ne(trace, "ack.peer.observed_capability_generation",
									capability.generation,
									image->observed[node].capability_generation)
				|| semantic_stop_ne(trace, "ack.peer.control_connection_generation",
									capability.generation,
									image->expected[node].control_connection_generation)
				|| semantic_stop_ne(trace, "ack.peer.capability_word", capability.bits,
									image->expected[node].capability_word)
				|| semantic_stop_ne(trace, "ack.peer.observed_capability_word", capability.bits,
									image->observed[node].capability_word))
				return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
			if (admitted_incarnation == 0) {
				if (trace != NULL && trace->pending_predicate == NULL) {
					trace->pending_predicate = "ack.member.admitted_missing";
					trace->pending_member = node;
				}
				observation_pending = true;
				continue;
			}
			memset(&current, 0, sizeof(current));
			current.node_id = (uint32)node;
			current.boot_id = admitted_incarnation;
			current.admitted_incarnation = admitted_incarnation;
			current.control_connection_generation = (uint64)capability.generation;
			current.capability_word = capability.bits;
			current.capability_generation = (uint64)capability.generation;
			current.transition_epoch = current_epoch;
			current.record_generation = image->record_generation;
		}
		if (trace != NULL) {
			trace->live[node].have_tuple = true;
			trace->live[node].tuple = current;
		}
		if (!semantic_stop_tuple_matches(trace, "ack.current_expected", &current,
										 &image->expected[node])
			|| !semantic_stop_tuple_matches(trace, "ack.current_observed", &current,
											&image->observed[node]))
			return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
	}
	if (trace != NULL)
		trace->member = -1;
	return observation_pending ? CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING
							   : CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
}

static ClusterSemanticResourceXPeerOpenResult
semantic_activation_ack_complete_image_check(const ClusterSemanticActivationAckTableV1 *image,
											 uint64 current_members_lo, uint64 current_members_hi,
											 uint64 current_epoch, int32 current_coordinator_node,
											 int32 local_node_id, uint32 local_capability_word)
{
	return semantic_activation_ack_complete_image_check_internal(
		image, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
		local_node_id, local_capability_word, NULL, NULL, NULL);
}

static bool
semantic_activation_ack_complete_image_current(const ClusterSemanticActivationAckTableV1 *image,
											   uint64 current_members_lo, uint64 current_members_hi,
											   uint64 current_epoch, int32 current_coordinator_node,
											   int32 local_node_id, uint32 local_capability_word)
{
	return semantic_activation_ack_complete_image_check(
			   image, current_members_lo, current_members_hi, current_epoch,
			   current_coordinator_node, local_node_id, local_capability_word)
		   == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
}

static ClusterSemanticResourceXPeerOpenResult
semantic_activation_ack_expected_image_check(const ClusterSemanticActivationAckTableV1 *image,
											 uint64 current_members_lo, uint64 current_members_hi,
											 uint64 current_epoch, int32 current_coordinator_node,
											 int32 local_node_id, uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 candidate;

	if (image == NULL)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_INVALID_INPUT;
	candidate = *image;
	candidate.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	candidate.observed_members_lo = candidate.expected_members_lo;
	candidate.observed_members_hi = candidate.expected_members_hi;
	memcpy(candidate.observed, candidate.expected, sizeof(candidate.observed));
	return semantic_activation_ack_complete_image_check(
		&candidate, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
		local_node_id, local_capability_word);
}

static bool
semantic_activation_ack_expected_image_current(const ClusterSemanticActivationAckTableV1 *image,
											   uint64 current_members_lo, uint64 current_members_hi,
											   uint64 current_epoch, int32 current_coordinator_node,
											   int32 local_node_id, uint32 local_capability_word)
{
	return semantic_activation_ack_expected_image_check(
			   image, current_members_lo, current_members_hi, current_epoch,
			   current_coordinator_node, local_node_id, local_capability_word)
		   == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
}

static bool
semantic_activation_ack_lmon_prepare_cas_active(const SemanticActivationUtilityRequest *request,
												const SemanticActivationAdmissionSnapshot *snapshot)
{
	ClusterSemanticActivationRecord desired;
	uint64 request_seq;
	uint64 completion_seq;

	if (request == NULL || snapshot == NULL || SemanticActivationShmem == NULL
		|| request->expected_record_generation == UINT64_MAX
		|| semantic_activation_lmon_prepare_cas_seq == 0
		|| semantic_activation_lmon_prepare_cas_utility_request_seq != request->request_seq)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq != semantic_activation_lmon_prepare_cas_seq
		|| (completion_seq != request_seq
			&& (completion_seq == UINT64_MAX || completion_seq + 1 != request_seq)))
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
		|| SemanticActivationShmem->record_cas_expected_generation
			   != request->expected_record_generation
		|| SemanticActivationShmem->record_cas_expected_source_feature_bitmap
			   != request->source_feature_bitmap
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| desired.phase != CLUSTER_SEMANTIC_PHASE_PREPARE
		|| desired.record_generation != request->expected_record_generation + 1
		|| desired.transition_epoch != snapshot->formation_epoch
		|| desired.source_feature_bitmap != request->source_feature_bitmap
		|| desired.target_feature_bitmap != request->target_feature_bitmap
		|| desired.rollback_feature_bitmap != request->rollback_feature_bitmap
		|| desired.admitted_members_lo != UINT64_C(0x0f) || desired.admitted_members_hi != 0
		|| desired.capability_sample_digest == 0 || desired.coordinator_node != UINT32_C(0)
		|| desired.coordinator_incarnation != cluster_qvotec_get_self_incarnation())
		return false;
	return true;
}

static bool
semantic_activation_ack_lmon_commit_cas_active(const SemanticActivationUtilityRequest *request,
											   const SemanticActivationAdmissionSnapshot *snapshot)
{
	ClusterSemanticActivationRecord desired;
	uint64 request_seq;
	uint64 completion_seq;

	if (request == NULL || snapshot == NULL || SemanticActivationShmem == NULL
		|| request->expected_record_generation > UINT64_MAX - 2
		|| semantic_activation_lmon_commit_cas_seq == 0
		|| semantic_activation_lmon_commit_cas_utility_request_seq != request->request_seq)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq != semantic_activation_lmon_commit_cas_seq
		|| (completion_seq != request_seq
			&& (completion_seq == UINT64_MAX || completion_seq + 1 != request_seq)))
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
		|| SemanticActivationShmem->record_cas_expected_generation
			   != request->expected_record_generation + 1
		|| SemanticActivationShmem->record_cas_expected_source_feature_bitmap
			   != request->source_feature_bitmap
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| desired.phase != CLUSTER_SEMANTIC_PHASE_COMMIT
		|| desired.record_generation != request->expected_record_generation + 2
		|| desired.source_feature_bitmap != request->source_feature_bitmap
		|| desired.target_feature_bitmap != request->target_feature_bitmap
		|| desired.rollback_feature_bitmap != request->rollback_feature_bitmap
		|| desired.admitted_members_lo != UINT64_C(0x0f) || desired.admitted_members_hi != 0
		|| desired.capability_sample_digest == 0 || desired.coordinator_node != UINT32_C(0)
		|| desired.coordinator_incarnation != cluster_qvotec_get_self_incarnation())
		return false;
	return true;
}

static bool
semantic_activation_ack_lmon_open_cas_active(const SemanticActivationUtilityRequest *request)
{
	ClusterSemanticActivationRecord desired;
	uint64 request_seq;
	uint64 completion_seq;

	if (request == NULL || SemanticActivationShmem == NULL
		|| request->expected_record_generation > UINT64_MAX - 3
		|| semantic_activation_lmon_open_cas_seq == 0
		|| semantic_activation_lmon_open_cas_utility_request_seq != request->request_seq)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq != semantic_activation_lmon_open_cas_seq
		|| (completion_seq != request_seq
			&& (completion_seq == UINT64_MAX || completion_seq + 1 != request_seq)))
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
		|| SemanticActivationShmem->record_cas_expected_generation
			   != request->expected_record_generation + 2
		|| SemanticActivationShmem->record_cas_expected_source_feature_bitmap
			   != request->source_feature_bitmap
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| desired.phase != CLUSTER_SEMANTIC_PHASE_OPEN
		|| desired.record_generation != request->expected_record_generation + 3
		|| desired.source_feature_bitmap != request->source_feature_bitmap
		|| desired.target_feature_bitmap != request->target_feature_bitmap
		|| desired.rollback_feature_bitmap != request->rollback_feature_bitmap
		|| desired.admitted_members_lo != UINT64_C(0x0f) || desired.admitted_members_hi != 0
		|| desired.capability_sample_digest == 0 || desired.coordinator_node != UINT32_C(0)
		|| desired.coordinator_incarnation != cluster_qvotec_get_self_incarnation())
		return false;
	return true;
}

static bool
semantic_activation_ack_lmon_install_commit(const SemanticActivationUtilityRequest *request)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	ClusterSemanticActivationRecord desired;
	ClusterSemanticActivationRecord open_record;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	const ClusterSemanticActivationDescriptor *round_descriptor = NULL;
	ClusterSemanticActivationResult result;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint64 current_members_lo = 0;
	uint64 current_members_hi = 0;
	uint64 current_epoch = 0;
	uint64 self_bit;
	uint64 cas_seq;
	uint32 local_capability_word;
	uint32 required_caps = 0;
	int32 current_coordinator_node = -1;
	int node;

	memset(&after, 0, sizeof(after));
	memset(&current_snapshot, 0, sizeof(current_snapshot));
	if (request == NULL || !semantic_activation_snapshot(&snapshot)
		|| !semantic_activation_ack_lmon_commit_cas_active(request, &snapshot)
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL))
		return false;
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch)
		return false;
	if (!semantic_activation_ack_table_snapshot(&before)
		|| before.coordinator_node != desired.coordinator_node
		|| before.round_nonce != request->request_seq
		|| before.expected_members_lo != desired.admitted_members_lo
		|| before.expected_members_hi != desired.admitted_members_hi
		|| before.transition_epoch != desired.transition_epoch
		|| before.source_feature_bitmap != desired.source_feature_bitmap
		|| before.target_feature_bitmap != desired.target_feature_bitmap
		|| before.rollback_feature_bitmap != desired.rollback_feature_bitmap
		|| before.capability_sample_digest != desired.capability_sample_digest)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if ((desired.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1) == 0
		&& (!semantic_activation_round_descriptor(
				desired.source_feature_bitmap, desired.target_feature_bitmap,
				desired.rollback_feature_bitmap, &round_descriptor, &required_caps)
			|| (local_capability_word & required_caps) != required_caps))
		return false;
	if (snapshot.transition_closed && snapshot.active_bits == desired.source_feature_bitmap
		&& snapshot.record_generation == desired.record_generation
		&& snapshot.formation_epoch == desired.transition_epoch) {
		if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
			|| before.record_generation != desired.record_generation || !origin->active
			|| !semantic_activation_ack_expected_image_current(
				&before, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		if (round_descriptor != NULL) {
			if (!semantic_activation_ack_member_prepared_image_current(&before, NULL))
				return false;
			self_bit = UINT64_C(1) << cluster_node_id;
			if ((before.observed_members_lo & self_bit) == 0) {
				if (round_descriptor->feature_bit
					== CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
					return false;
				result = round_descriptor->apply_target_closed(desired.record_generation);
				return semantic_activation_ack_lmon_finish_member_prepared(&before, result);
			}
			if ((before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) != 0) {
				open_record = desired;
				open_record.phase = CLUSTER_SEMANTIC_PHASE_OPEN;
				open_record.record_generation++;
				if (!cluster_semantic_activation_record_encode(&open_record, desired_bytes)
					|| !semantic_activation_snapshot(&current_snapshot)
					|| current_snapshot.seq != snapshot.seq
					|| current_snapshot.active_bits != snapshot.active_bits
					|| current_snapshot.record_generation != snapshot.record_generation
					|| current_snapshot.formation_epoch != snapshot.formation_epoch
					|| current_snapshot.transition_closed != snapshot.transition_closed
					|| !semantic_activation_ack_current_authority(
						cluster_node_id, &current_members_lo, &current_members_hi, &current_epoch,
						&current_coordinator_node)
					|| current_members_lo != desired.admitted_members_lo
					|| current_members_hi != desired.admitted_members_hi
					|| current_epoch != desired.transition_epoch
					|| current_coordinator_node != (int32)desired.coordinator_node
					|| cluster_ic_local_capability_word() != local_capability_word
					|| cluster_qvotec_get_self_incarnation() != desired.coordinator_incarnation
					|| !semantic_activation_ack_table_snapshot(&after)
					|| memcmp(&before, &after, sizeof(before)) != 0
					|| !semantic_activation_ack_complete_image_current(
						&after, current_members_lo, current_members_hi, current_epoch,
						current_coordinator_node, cluster_node_id, local_capability_word))
					return false;
				if (!semantic_activation_record_cas_mailbox_submit(desired.record_generation,
																   desired.source_feature_bitmap,
																   desired_bytes, &cas_seq))
					return false;
				semantic_activation_lmon_open_cas_seq = cas_seq;
				semantic_activation_lmon_open_cas_utility_request_seq = request->request_seq;
				return true;
			}
		} else if (before.flags != CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   || before.observed_members_lo != 0 || before.observed_members_hi != 0
				   || !semantic_activation_bytes_are_zero((const uint8 *)before.observed,
														  sizeof(before.observed)))
			return false;
		return semantic_activation_ack_lmon_send_origin_requests();
	}

	if (!snapshot.transition_closed || snapshot.active_bits != desired.source_feature_bitmap
		|| snapshot.record_generation + 1 != desired.record_generation
		|| snapshot.formation_epoch != desired.transition_epoch
		|| before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| before.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| before.record_generation != snapshot.record_generation
		|| !semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word))
		return false;
	/* RF-ROOT P7 (contract, step ②): the bit22 cutover round branches off
	 * here — the PREPARED-stage all-member CLOSED-ACK (W6 clause 3) is
	 * COMPLETE, so the coordinator activates the canonical root and
	 * advances the round to OPEN_APPLIED instead of the R4 COMMIT_APPLIED
	 * path (contract option A: the cutover round is an independent stage
	 * sequence). */
	if (!semantic_activation_record_cas_mailbox_poll_completion(
			semantic_activation_lmon_commit_cas_seq, &result))
		return true;
	/* RF-ROOT P9 verification (implementation): the bit22 cutover round now waits for
	 * the majority COMMIT(P+1) record (durable) before advancing — the
	 * root is activated only after COMMIT durability, then the
	 * COMMIT_APPLIED stage verifies the ACTIVE root member-side. */
	if ((desired.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
		!= 0) {
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK)
			return false;
		return semantic_activation_ack_lmon_bit22_commit_applied_begin(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_capability_word);
	}
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK)
		return false;
	if (!semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed)
		return false;
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| current_coordinator_node != (int32)desired.coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| cluster_qvotec_get_self_incarnation() != desired.coordinator_incarnation)
		return false;
	if (!semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;
	if (round_descriptor != NULL
		&& round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) {
		result = round_descriptor->apply_target_closed(request->expected_record_generation + 1);
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
			|| !semantic_activation_snapshot(&current_snapshot)
			|| current_snapshot.seq != snapshot.seq
			|| current_snapshot.active_bits != snapshot.active_bits
			|| current_snapshot.record_generation != snapshot.record_generation
			|| current_snapshot.formation_epoch != snapshot.formation_epoch
			|| current_snapshot.transition_closed != snapshot.transition_closed
			|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
														  &current_members_hi, &current_epoch,
														  &current_coordinator_node)
			|| current_members_lo != desired.admitted_members_lo
			|| current_members_hi != desired.admitted_members_hi
			|| current_epoch != desired.transition_epoch
			|| current_coordinator_node != (int32)desired.coordinator_node
			|| cluster_ic_local_capability_word() != local_capability_word
			|| !semantic_activation_ack_table_snapshot(&after)
			|| memcmp(&before, &after, sizeof(before)) != 0
			|| !semantic_activation_ack_complete_image_current(
				&after, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
	}
	if (!semantic_activation_lmon_publish_gate(&current_snapshot, desired.source_feature_bitmap,
											   desired.record_generation, desired.transition_epoch,
											   true))
		return false;

	next = after;
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.record_generation = desired.record_generation;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	memset(next.observed, 0, sizeof(next.observed));
	for (node = 0; node < 4; node++)
		next.expected[node].record_generation = desired.record_generation;
	if (round_descriptor != NULL
		&& round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) {
		next.observed_members_lo = UINT64_C(1);
		next.observed[0] = next.expected[0];
	}
	if (!semantic_activation_snapshot(&current_snapshot) || !current_snapshot.transition_closed
		|| current_snapshot.active_bits != desired.source_feature_bitmap
		|| current_snapshot.record_generation != desired.record_generation
		|| current_snapshot.formation_epoch != desired.transition_epoch
		|| !semantic_activation_ack_expected_image_current(
			&next, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_table_publish(&next))
		return false;

	memset(origin, 0, sizeof(*origin));
	origin->unsent_members_lo = UINT64_C(0x0e);
	origin->active = true;
	if (round_descriptor != NULL
		&& round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) {
		result = round_descriptor->apply_target_closed(desired.record_generation);
		if (result == CLUSTER_SEMANTIC_ACTIVATION_OK)
			return semantic_activation_ack_lmon_finish_member_prepared(&next, result);
	}
	return semantic_activation_ack_lmon_send_origin_requests();
}

static bool
semantic_activation_ack_lmon_install_open(const SemanticActivationUtilityRequest *request)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	ClusterSemanticActivationRecord desired;
	ClusterSemanticR11CutoverSnapshot cutover;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	const ClusterSemanticActivationDescriptor *round_descriptor;
	ClusterSemanticActivationResult result;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 callback_generation;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;
	bool all_observed;
	int node;

	if (request == NULL || !semantic_activation_ack_lmon_open_cas_active(request)
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| desired.phase != CLUSTER_SEMANTIC_PHASE_OPEN
		|| !semantic_activation_round_descriptor(
			desired.source_feature_bitmap, desired.target_feature_bitmap,
			desired.rollback_feature_bitmap, &round_descriptor, &required_caps)
		|| (round_descriptor->feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
			&& round_descriptor->feature_bit
				   != CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
		|| !semantic_activation_snapshot(&snapshot)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| !semantic_activation_ack_table_snapshot(&before)
		|| before.coordinator_node != desired.coordinator_node
		|| before.round_nonce != request->request_seq
		|| before.expected_members_lo != desired.admitted_members_lo
		|| before.expected_members_hi != desired.admitted_members_hi
		|| before.transition_epoch != desired.transition_epoch
		|| before.source_feature_bitmap != desired.source_feature_bitmap
		|| before.target_feature_bitmap != desired.target_feature_bitmap
		|| before.rollback_feature_bitmap != desired.rollback_feature_bitmap
		|| before.capability_sample_digest != desired.capability_sample_digest)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps)
		return false;

	if (!snapshot.transition_closed && snapshot.active_bits == desired.target_feature_bitmap
		&& snapshot.record_generation == desired.record_generation
		&& snapshot.formation_epoch == desired.transition_epoch) {
		if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			|| before.record_generation != desired.record_generation
			|| !semantic_activation_ack_complete_image_current(
				&before, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word)
			|| !semantic_activation_utility_mailbox_complete(
				request->request_seq, CLUSTER_SEMANTIC_ACTIVATION_OK, 0, desired.record_generation))
			return false;
		memset(origin, 0, sizeof(*origin));
		semantic_activation_lmon_prepare_cas_seq = 0;
		semantic_activation_lmon_prepare_cas_utility_request_seq = 0;
		semantic_activation_lmon_commit_cas_seq = 0;
		semantic_activation_lmon_commit_cas_utility_request_seq = 0;
		semantic_activation_lmon_open_cas_seq = 0;
		semantic_activation_lmon_open_cas_utility_request_seq = 0;
		return true;
	}

	if (!snapshot.transition_closed || snapshot.active_bits != desired.source_feature_bitmap
		|| snapshot.record_generation == UINT64_MAX
		|| snapshot.record_generation + 1 != desired.record_generation
		|| snapshot.formation_epoch != desired.transition_epoch)
		return false;

	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED) {
		if (before.record_generation + 1 != desired.record_generation
			|| !semantic_activation_ack_complete_image_current(
				&before, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		if (!semantic_activation_record_cas_mailbox_poll_completion(
				semantic_activation_lmon_open_cas_seq, &result))
			return true;
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
			|| !semantic_activation_snapshot(&current_snapshot)
			|| current_snapshot.seq != snapshot.seq
			|| current_snapshot.active_bits != snapshot.active_bits
			|| current_snapshot.record_generation != snapshot.record_generation
			|| current_snapshot.formation_epoch != snapshot.formation_epoch
			|| current_snapshot.transition_closed != snapshot.transition_closed
			|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
														  &current_members_hi, &current_epoch,
														  &current_coordinator_node)
			|| current_members_lo != desired.admitted_members_lo
			|| current_members_hi != desired.admitted_members_hi
			|| current_epoch != desired.transition_epoch
			|| current_coordinator_node != (int32)desired.coordinator_node
			|| cluster_ic_local_capability_word() != local_capability_word
			|| cluster_qvotec_get_self_incarnation() != desired.coordinator_incarnation
			|| !semantic_activation_ack_table_snapshot(&after)
			|| memcmp(&before, &after, sizeof(before)) != 0
			|| !semantic_activation_ack_complete_image_current(
				&after, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;

		next = after;
		next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
		next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
		next.record_generation = desired.record_generation;
		next.observed_members_lo = UINT64_C(1);
		next.observed_members_hi = 0;
		memset(next.observed, 0, sizeof(next.observed));
		for (node = 0; node < 4; node++)
			next.expected[node].record_generation = desired.record_generation;
		next.observed[0] = next.expected[0];
		if (!semantic_activation_ack_expected_image_current(
				&next, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word)
			|| !semantic_activation_ack_table_publish(&next))
			return false;
		memset(origin, 0, sizeof(*origin));
		origin->unsent_members_lo = UINT64_C(0x0e);
		origin->active = true;
		return semantic_activation_ack_lmon_send_origin_requests();
	}

	if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| before.record_generation != desired.record_generation || !origin->active
		|| !semantic_activation_ack_expected_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word)
		|| (before.observed_members_lo & ~before.expected_members_lo) != 0
		|| before.observed_members_hi != 0)
		return false;
	all_observed = before.observed_members_lo == before.expected_members_lo;
	if (before.flags
		!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
			| (all_observed ? CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE : 0)))
		return false;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = node < 4;
		bool observed
			= node < 64 ? (before.observed_members_lo & (UINT64_C(1) << node)) != 0 : false;

		if (!member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&before.expected[node],
													sizeof(before.expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&before.observed[node],
													   sizeof(before.observed[node])))
				return false;
			continue;
		}
		if (observed) {
			if (!semantic_activation_ack_matches(&before.observed[node], &before.expected[node]))
				return false;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&before.observed[node],
													   sizeof(before.observed[node])))
			return false;
	}
	if (!all_observed)
		return semantic_activation_ack_lmon_send_origin_requests();
	if (!semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word))
		return false;

	callback_generation
		= round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1
			  ? request->expected_record_generation + 1
			  : desired.record_generation;
	result = round_descriptor->open_target_admission(callback_generation);
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK) {
		/* The R8 cutover producer runs after semantic activation in the LMON
		 * tick.  A complete, current R11 OPEN_APPLIED table therefore has one
		 * exact closed interval in which the durable OPEN exists but the same-T
		 * Resource-X proof has not been thawed locally yet.  Retain this utility
		 * round only for that fully revalidated shape; drift and every other
		 * callback refusal remain terminal and fail closed. */
		if (round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1
			&& result == CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE
			&& cluster_semantic_activation_r11_cutover_snapshot(&cutover)
			&& cutover.phase == CLUSTER_SEMANTIC_R11_CUTOVER_DURABLE_OPEN_PENDING_LOCAL
			&& cutover.record_generation == callback_generation
			&& cutover.formation_epoch == desired.transition_epoch
			&& semantic_activation_ack_table_snapshot(&after)
			&& memcmp(&before, &after, sizeof(before)) == 0)
			return true;
		return false;
	}
	if (!semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| current_coordinator_node != (int32)desired.coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;
	if (!semantic_activation_lmon_publish_gate(&current_snapshot, desired.target_feature_bitmap,
											   desired.record_generation, desired.transition_epoch,
											   false))
		return false;
	if (!semantic_activation_utility_mailbox_complete(
			request->request_seq, CLUSTER_SEMANTIC_ACTIVATION_OK, 0, desired.record_generation))
		return false;

	memset(origin, 0, sizeof(*origin));
	semantic_activation_lmon_prepare_cas_seq = 0;
	semantic_activation_lmon_prepare_cas_utility_request_seq = 0;
	semantic_activation_lmon_commit_cas_seq = 0;
	semantic_activation_lmon_commit_cas_utility_request_seq = 0;
	semantic_activation_lmon_open_cas_seq = 0;
	semantic_activation_lmon_open_cas_utility_request_seq = 0;
	return true;
}

/*
 * RF-ROOT P9 verification (verified implementation): coordinator-side bit22
 * cutover advance — stage 1/2.  Called once the majority COMMIT(P+1)
 * record is durable AND the PREPARED-stage all-member ACK is COMPLETE.
 * Executor of the root activation is the coordinator LMON (CF(X) has no
 * frozen executor; AD-023 §4 binds CF(S) only; follow-up precedent).
 * The round driver (step ④) staged the PREPARED file token + round sha +
 * round copy in the seam shmem after create_prepared.  On success the
 * coordinator activates the root (PREPARED -> ACTIVE) and publishes the
 * COMMIT_APPLIED stage: every member must re-verify the ACTIVE root
 * (bootstrap_validate_active_round, bound to the seam round sha) and ACK
 * BEFORE the majority OPEN(P+2) record is CASed.  The coordinator's latch
 * moves AFTER the OPEN CAS (bit22_open_applied_begin) — the durable
 * Target OPEN proof precedes the gate flip.
 */
static bool
semantic_activation_ack_lmon_bit22_commit_applied_begin(
	const ClusterSemanticActivationAckTableV1 *before, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	ClusterControlRootResult act_result;
	int node;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| SemanticActivationBit22Seam == NULL
		|| pg_atomic_read_u32(&SemanticActivationBit22Seam->valid) == 0
		|| SemanticActivationBit22Seam->transition_epoch != before->transition_epoch)
		return true; /* seam not staged / round mismatch: retry later */
	if (!semantic_activation_root_publication_begin(before, true))
		return true;
	if (semantic_activation_root_publication.work.phase == CONTROL_ROOT_PREPARED_WORK_RETIRING)
		return true;
	if (!semantic_activation_root_publication.completed)
		act_result = semantic_activation_root_publication_result(
			cluster_control_root_activate_prepared_job_v1(
				&semantic_activation_root_publication.seam.file_token,
				semantic_activation_root_publication.seam.round_sha,
				&semantic_activation_root_publication.seam.round,
				&semantic_activation_root_publication.work,
				&semantic_activation_root_publication.token));
	else
		act_result = semantic_activation_root_publication.result;
	if (act_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& act_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		ereport(LOG, (errmsg("bit22 cutover: activate_prepared refused (result %d) "
							 "— the round stays PREPARED (fail-closed)",
							 (int)act_result)));
		return true; /* fail-closed: the round stays PREPARED */
	}
	if (!semantic_activation_root_publication_deliverable())
		return true;
	ereport(LOG, (errmsg("bit22 cutover: root activated ACTIVE (gen %llu) — "
						 "publishing COMMIT_APPLIED",
						 (unsigned long long)before->record_generation)));

	if (!semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, after.record_generation, &self)
		|| !semantic_activation_ack_matches(&after.expected[cluster_node_id], &self))
		return true;

	next = after;
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.record_generation = after.record_generation + 1;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	memset(next.observed, 0, sizeof(next.observed));
	for (node = 0; node < CLUSTER_MAX_NODES; node++)
		if (semantic_activation_ack_member_present(after.expected_members_lo,
												   after.expected_members_hi, node))
			next.expected[node].record_generation = after.record_generation + 1;
	/* RF-ROOT P9 verification / cold-formation: the coordinator's own
	 * COMMIT_APPLIED observation is its locally-verified ACTIVE root —
	 * mark it self-observed (its expected tuple, generation-bumped above)
	 * so observed can equal expected and the stage completes.  Same
	 * defect class as the BARRIER/PREPARED tables. */
	if (cluster_node_id < 64)
		next.observed_members_lo = UINT64_C(1) << cluster_node_id;
	else
		next.observed_members_hi = UINT64_C(1) << (cluster_node_id - 64);
	next.observed[cluster_node_id] = next.expected[cluster_node_id];
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	memset(&semantic_activation_root_publication, 0, sizeof(semantic_activation_root_publication));

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = next.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = next.transition_epoch;
	request.record_generation = next.record_generation;
	request.round_nonce = next.round_nonce;
	request.source_feature_bitmap = next.source_feature_bitmap;
	request.target_feature_bitmap = next.target_feature_bitmap;
	request.rollback_feature_bitmap = next.rollback_feature_bitmap;
	request.admitted_members_lo = next.expected_members_lo;
	request.admitted_members_hi = next.expected_members_hi;
	request.capability_sample_digest = next.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	/* RF-ROOT P9 verification (cold-formation): the COMMIT_APPLIED REQUEST
	 * must go out through the origin mechanism (send_bit22_prepared_requests)
	 * like the BARRIER/PREPARED requests — send_pending() is the ACK-only
	 * path and silently invalidated the REQUEST (kind check), so the member
	 * never saw this stage and the round stalled after root ACTIVE. */
	{
		SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;

		memset(origin, 0, sizeof(*origin));
		origin->unsent_members_lo = next.expected_members_lo & ~(UINT64_C(1) << cluster_node_id);
		origin->active = true;
	}
	return semantic_activation_ack_lmon_send_bit22_prepared_requests(
		CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED);
}

/*
 * RF-ROOT P9 verification (verified implementation): coordinator-side bit22 cutover
 * advance — stage 2/2 (the latch + OPEN_APPLIED publication).  Called
 * once the majority OPEN(P+2) record is durable (the exact Target OPEN
 * proof).  #3 ordering (contract) is preserved: the coordinator's latch
 * flips (return checked) BEFORE its observed bit is published.
 */
static bool
semantic_activation_ack_lmon_bit22_open_applied_begin(
	const ClusterSemanticActivationAckTableV1 *before, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	uint64 self_bit;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
		return false;
	if (!semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, after.record_generation, &self)
		|| !semantic_activation_ack_matches(&after.expected[cluster_node_id], &self))
		return true;

	/* RF-ROOT P9 verification (contract / follow-up): the coordinator's latch
	 * MUST flip (and the return be checked) BEFORE its observed bit is
	 * published. */
	if (!cluster_r4_bit22_cutover_latch_apply(after.transition_epoch, after.record_generation)) {
		ereport(LOG, (errmsg("bit22 cutover: coordinator latch_apply refused "
							 "(gen %llu) — OPEN_APPLIED not published",
							 (unsigned long long)after.record_generation)));
		return true;
	}
	ereport(LOG, (errmsg("bit22 cutover: coordinator latch flipped — publishing "
						 "OPEN_APPLIED (gen %llu)",
						 (unsigned long long)after.record_generation)));

	self_bit = UINT64_C(1) << cluster_node_id;
	next = after;
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	if (!semantic_activation_ack_table_publish(&next))
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	/* RF-ROOT P9 verification (cold-formation): the OPEN_APPLIED REQUEST
	 * goes out through the origin mechanism like the earlier stages —
	 * send_pending() is ACK-only and silently dropped the REQUEST (the
	 * member would never latch). */
	{
		SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;

		memset(origin, 0, sizeof(*origin));
		origin->unsent_members_lo = after.expected_members_lo & ~(UINT64_C(1) << cluster_node_id);
		origin->active = true;
	}
	return semantic_activation_ack_lmon_send_bit22_prepared_requests(
		CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED);
}

/*
 * semantic_activation_ack_lmon_bit22_advance -- RF-ROOT P9 verification
 *	(verified implementation): the coordinator-side driver of the bit22 cutover
 *	round, run from the LMON tick (the round is SQL-driven and has no
 *	utility request, so the R4 utility/install chain never runs for it).
 *
 *	PREPARED COMPLETE
 *	  -> submit majority COMMIT(P+1) (CAS) -> poll durable
 *	  -> activate root (PREPARED -> ACTIVE)
 *	  -> publish COMMIT_APPLIED stage (members verify the ACTIVE root)
 *	COMMIT_APPLIED COMPLETE
 *	  -> submit majority OPEN(P+2) (CAS, the durable Target OPEN proof)
 *	  -> poll durable
 *	  -> coordinator latch + publish OPEN_APPLIED stage
 *	OPEN_APPLIED (members latch + ACK; complete -> done, latch is the gate)
 *
 *	Pending publication release stays with this round and is advanced by
 *	the original ACK wakeup. Identity loss rejects delivery while its
 *	exact cleanup remains owned; no new round deadline is introduced.
 */
static bool
semantic_activation_ack_lmon_bit22_advance(void)
{
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticActivationRecord commit;
	ClusterSemanticActivationRecord desired;
	SemanticActivationAdmissionSnapshot snapshot;
	ClusterSemanticActivationResult result;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 cas_seq;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	semantic_activation_root_publication_poll();
	if (!semantic_activation_ack_table_snapshot(&table)
		|| (table.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1) == 0
		|| SemanticActivationBit22Seam == NULL || cluster_node_id != (int32)table.coordinator_node
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != table.expected_members_lo
		|| current_members_hi != table.expected_members_hi
		|| current_epoch != table.transition_epoch
		|| current_coordinator_node != (int32)table.coordinator_node)
		return false;
	/* The seam is staged only after the BARRIER COMPLETE (create_prepared
	 * runs there); the PREPARED+ stages bind to it. */
	if (table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		&& (pg_atomic_read_u32(&SemanticActivationBit22Seam->valid) == 0
			|| table.transition_epoch != SemanticActivationBit22Seam->transition_epoch))
		return false;
	/* RF-ROOT P9 verification: the BARRIER REQUEST is sent by the LMON —
	 * the ic msg-type gate restricts semantic-activation ACK sends to the
	 * LMON, and the request origin is per-process, so the LMON arms it on
	 * first sight of the BARRIER table (begin() runs in a SQL backend and
	 * cannot arm the LMON's origin).  Idempotent: unsent clears once. */
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER) {
		SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;

		if (!origin->active) {
			memset(origin, 0, sizeof(*origin));
			origin->unsent_members_lo
				= table.expected_members_lo & ~(UINT64_C(1) << cluster_node_id);
			origin->active = true;
		}
		(void)semantic_activation_ack_lmon_send_bit22_prepared_requests(
			CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER);
	}
	local_capability_word = cluster_ic_local_capability_word();
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER) {
		/* RF-ROOT P9 verification (implementation): all-member source-close BARRIER
		 * COMPLETE — every node's wal-state writers are frozen and every
		 * ACTIVE slot is provably quiesced.  NOW build the migration
		 * image (accepting frozen ACTIVE slots), create the PREPARED root,
		 * stage the seam and publish the PREPARED stage. */
		ClusterControlRootMigrationImage image;
		ClusterControlRootMigrationRoundV1 round;
		ClusterControlRootFileToken token;
		ClusterSemanticActivationAckTableV1 prepared;
		SemanticActivationAckTuple self;
		ClusterControlRootResult create_result;
		uint8 sha[PG_SHA256_DIGEST_LENGTH];
		int node;

		if ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) == 0
			|| !semantic_activation_ack_complete_image_current(
				&table, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		/* RF-ROOT P9 verification (cold-formation): the BARRIER is COMPLETE —
		 * write the PREPARE record (generation 1) over the majority legacy-
		 * zero implicit-OPEN record FIRST.  The R4 chain commits PREPARE
		 * (expected gen 0 -> desired gen 1), then COMMIT (expected gen 1 ->
		 * desired gen 2), then OPEN (expected gen 2 -> desired gen 3); the
		 * bit22 advance skipped the PREPARE CAS, so the COMMIT CAS found the
		 * disk record still at generation 0 and refused (RECORD_CONFLICT).
		 * One-shot: the done flag latches the completed write. */
		if (!semantic_activation_lmon_bit22_prepare_cas_done) {
			ClusterSemanticActivationRecord desired;

			if (semantic_activation_lmon_bit22_prepare_cas_seq == 0) {
				memset(&desired, 0, sizeof(desired));
				desired.source_feature_bitmap = table.source_feature_bitmap;
				desired.target_feature_bitmap = table.target_feature_bitmap;
				desired.transition_epoch = table.transition_epoch;
				desired.record_generation = table.record_generation;
				desired.admitted_members_lo = table.expected_members_lo;
				desired.admitted_members_hi = table.expected_members_hi;
				desired.capability_sample_digest = table.capability_sample_digest;
				desired.rollback_feature_bitmap = table.rollback_feature_bitmap;
				desired.coordinator_incarnation = cluster_qvotec_get_self_incarnation();
				desired.coordinator_node = table.coordinator_node;
				desired.phase = CLUSTER_SEMANTIC_PHASE_PREPARE;
				if (!cluster_semantic_activation_record_encode(&desired, desired_bytes)
					|| !semantic_activation_record_cas_mailbox_submit(
						0, 0, desired_bytes, &semantic_activation_lmon_bit22_prepare_cas_seq)) {
					ereport(LOG, (errmsg("bit22 cutover: PREPARE(P) CAS submit "
										 "refused (gen %llu)",
										 (unsigned long long)table.record_generation)));
					return false;
				}
				ereport(
					LOG,
					(errmsg("bit22 cutover: PREPARE(P) CAS submitted "
							"(seq %llu) — minting the PREPARED root",
							(unsigned long long)semantic_activation_lmon_bit22_prepare_cas_seq)));
				return true;
			}
			if (!semantic_activation_record_cas_mailbox_poll_completion(
					semantic_activation_lmon_bit22_prepare_cas_seq, &result))
				return true;
			if (result != CLUSTER_SEMANTIC_ACTIVATION_OK) {
				ereport(LOG, (errmsg("bit22 cutover: PREPARE(P) CAS failed "
									 "(result %d)",
									 (int)result)));
				return false;
			}
			semantic_activation_lmon_bit22_prepare_cas_done = true;
			ereport(LOG, (errmsg("bit22 cutover: PREPARE(P) durable (gen %llu) — "
								 "minting the PREPARED root",
								 (unsigned long long)table.record_generation)));
		}
		memset(&round, 0, sizeof(round));
		memcpy(round.magic, "PCRM", 4);
		round.version = 1;
		round.bytes = sizeof(round);
		round.prepare_generation = table.record_generation;
		round.transition_epoch = table.transition_epoch;
		round.source_feature_bitmap = table.source_feature_bitmap;
		round.target_feature_bitmap = table.target_feature_bitmap;
		round.admitted_bitmap_low = table.expected_members_lo;
		round.admitted_bitmap_high = table.expected_members_hi;
		round.capability_sample_digest = table.capability_sample_digest;
		round.coordinator_incarnation = cluster_qvotec_get_self_incarnation();
		round.coordinator_node_id = (int32)table.coordinator_node;
		if (!semantic_activation_root_publication_begin(&table, false))
			return false;
		if (semantic_activation_root_publication.work.phase == CONTROL_ROOT_PREPARED_WORK_RETIRING)
			return true;
		if (!semantic_activation_root_publication.completed) {
			create_result = cluster_control_root_build_migration_image(&round, &image);
			if (create_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& create_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
				(void)semantic_activation_root_publication_result(create_result);
				ereport(LOG,
						(errmsg("bit22 cutover: migration image build refused "
								"(result %d, round gen %llu)",
								(int)create_result, (unsigned long long)round.prepare_generation)));
				return false;
			}
			create_result = semantic_activation_root_publication_result(
				cluster_control_root_create_prepared_job_v1(
					&image, &round, &semantic_activation_root_publication.work,
					&semantic_activation_root_publication.token));
		} else
			create_result = semantic_activation_root_publication.result;
		if (create_result == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			return semantic_activation_root_publication.work.phase
				   == CONTROL_ROOT_PREPARED_WORK_RETIRING;
		if (create_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& !semantic_activation_root_publication_deliverable())
			return true;
		token = semantic_activation_root_publication.token;
		if (create_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| !cluster_control_root_round_sha256(&round, sha)
			|| !cluster_r4_bit22_cutover_seam_store(&token, sha, &round)) {
			ereport(LOG,
					(errmsg("bit22 cutover: create_prepared/seam refused "
							"(result %d, round gen %llu)",
							(int)create_result, (unsigned long long)round.prepare_generation)));
			return false;
		}
		ereport(LOG, (errmsg("bit22 cutover: PREPARED root minted (gen %llu, "
							 "token seq %llu) — staging the PREPARED stage",
							 (unsigned long long)round.prepare_generation,
							 (unsigned long long)token.file_txn_seq)));
		/* RF-ROOT P9 verification (cold-formation): the all-member
		 * source-close BARRIER is COMPLETE — every node's wal-state
		 * writers are frozen — so publish the closed-source snapshot
		 * (transition_closed=1 at the round generation).  The member-side
		 * PREPARED/COMMIT_APPLIED/OPEN_APPLIED accepts require
		 * transition_closed and bind their generation to it.  Without
		 * this the bit22 round never left the BARRIER stage (the R4
		 * utility path was the only publish_gate caller). */
		if (!semantic_activation_snapshot(&snapshot)
			|| !semantic_activation_lmon_publish_gate(&snapshot, table.source_feature_bitmap,
													  table.record_generation,
													  table.transition_epoch, true))
			return false;
		memset(&prepared, 0, sizeof(prepared));
		prepared.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
		prepared.coordinator_node = (uint32)cluster_node_id;
		prepared.round_nonce = token.file_txn_seq;
		prepared.transition_epoch = round.transition_epoch;
		prepared.record_generation = round.prepare_generation;
		prepared.expected_members_lo = round.admitted_bitmap_low;
		prepared.expected_members_hi = round.admitted_bitmap_high;
		prepared.source_feature_bitmap = round.source_feature_bitmap;
		prepared.target_feature_bitmap = round.target_feature_bitmap;
		prepared.rollback_feature_bitmap = 0;
		prepared.capability_sample_digest = round.capability_sample_digest;
		prepared.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
		for (node = 0; node < CLUSTER_MAX_NODES; node++) {
			SemanticActivationAckTuple remote;
			uint32 peer_word;
			uint32 peer_gen;

			if (!semantic_activation_ack_member_present(current_members_lo, current_members_hi,
														node))
				continue;
			if (node == cluster_node_id) {
				if (!semantic_activation_ack_self_tuple(
						node, local_capability_word, round.transition_epoch,
						round.prepare_generation, &prepared.expected[node]))
					return false;
				continue;
			}
			memset(&remote, 0, sizeof(remote));
			remote.node_id = (uint32)node;
			remote.boot_id = cluster_membership_get_last_admitted_incarnation(node);
			remote.admitted_incarnation = remote.boot_id;
			if (remote.boot_id == 0
				|| !cluster_sf_peer_capability_word_sample(
					node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS, &peer_word, &peer_gen)
				|| peer_gen == 0)
				return false;
			remote.control_connection_generation = (uint64)peer_gen;
			remote.capability_word = peer_word;
			remote.capability_generation = (uint64)peer_gen;
			remote.transition_epoch = round.transition_epoch;
			remote.record_generation = round.prepare_generation;
			prepared.expected[node] = remote;
		}
		if (!semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
												round.transition_epoch, round.prepare_generation,
												&self)
			|| !semantic_activation_ack_matches(&prepared.expected[cluster_node_id], &self))
			return false;
		/* RF-ROOT P9 verification / cold-formation: mark the coordinator
		 * self-observed in the PREPARED stage too — the coordinator's own
		 * CLOSED-ACK binding is its local self tuple (it activated nothing
		 * yet; the PREPARED stage is the W6 clause-3 all-member ACK gate).
		 * Without this observed can never equal expected and the stage
		 * never completes (same defect class as the BARRIER table). */
		if (cluster_node_id < 64)
			prepared.observed_members_lo = UINT64_C(1) << cluster_node_id;
		else
			prepared.observed_members_hi = UINT64_C(1) << (cluster_node_id - 64);
		prepared.observed[cluster_node_id] = prepared.expected[cluster_node_id];
		if (!semantic_activation_ack_table_publish(&prepared))
			return false;
		memset(&semantic_activation_root_publication, 0,
			   sizeof(semantic_activation_root_publication));
		{
			SemanticActivationAckRequestOrigin *origin
				= &semantic_activation_ack_local_request_origin;

			memset(origin, 0, sizeof(*origin));
			origin->unsent_members_lo
				= prepared.expected_members_lo & ~(UINT64_C(1) << cluster_node_id);
			origin->active = true;
		}
		return semantic_activation_ack_lmon_send_bit22_prepared_requests(
			CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED);
	}
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED) {
		if ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) == 0)
			return false;
		if (!semantic_activation_snapshot(&snapshot) || !snapshot.transition_closed
			|| snapshot.active_bits != table.source_feature_bitmap
			|| snapshot.record_generation != table.record_generation
			|| snapshot.formation_epoch != table.transition_epoch
			|| !semantic_activation_ack_complete_image_current(
				&table, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		if (semantic_activation_lmon_commit_cas_seq == 0) {
			memset(&desired, 0, sizeof(desired));
			desired.phase = CLUSTER_SEMANTIC_PHASE_COMMIT;
			desired.record_generation = table.record_generation + 1;
			desired.source_feature_bitmap = table.source_feature_bitmap;
			desired.target_feature_bitmap = table.target_feature_bitmap;
			desired.rollback_feature_bitmap = table.rollback_feature_bitmap;
			desired.admitted_members_lo = table.expected_members_lo;
			desired.admitted_members_hi = table.expected_members_hi;
			desired.transition_epoch = table.transition_epoch;
			desired.capability_sample_digest = table.capability_sample_digest;
			desired.coordinator_node = table.coordinator_node;
			desired.coordinator_incarnation = cluster_qvotec_get_self_incarnation();
			if (!cluster_semantic_activation_record_encode(&desired, desired_bytes)
				|| !semantic_activation_record_cas_mailbox_submit(table.record_generation,
																  table.source_feature_bitmap,
																  desired_bytes, &cas_seq)) {
				ClusterSemanticActivationAckTableV1 dbg;

				ereport(LOG, (errmsg("bit22 cutover: COMMIT(P+1) CAS submit refused "
									 "(gen %llu, table stage=%u flags=0x%x)",
									 (unsigned long long)table.record_generation,
									 (unsigned)table.stage, (unsigned)table.flags)));
				if (semantic_activation_ack_table_snapshot(&dbg))
					ereport(LOG, (errmsg("bit22 cutover: COMMIT(P+1) CAS submit "
										 "refused — live table stage=%u flags=0x%x "
										 "gen=%llu observed=%llx/%llx expected=%llx/%llx",
										 (unsigned)dbg.stage, (unsigned)dbg.flags,
										 (unsigned long long)dbg.record_generation,
										 (unsigned long long)dbg.observed_members_lo,
										 (unsigned long long)dbg.observed_members_hi,
										 (unsigned long long)dbg.expected_members_lo,
										 (unsigned long long)dbg.expected_members_hi)));
				return false;
			}
			semantic_activation_lmon_commit_cas_seq = cas_seq;
			ereport(LOG, (errmsg("bit22 cutover: COMMIT(P+1) CAS submitted (seq %llu) "
								 "— awaiting durable record",
								 (unsigned long long)cas_seq)));
			return true;
		}
		if (!semantic_activation_record_cas_mailbox_poll_completion(
				semantic_activation_lmon_commit_cas_seq, &result))
			return true;
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK) {
			ereport(LOG,
					(errmsg("bit22 cutover: COMMIT(P+1) CAS failed (result %d)", (int)result)));
			return false;
		}
		ereport(LOG, (errmsg("bit22 cutover: COMMIT(P+1) durable — activating the "
							 "PREPARED root (gen %llu)",
							 (unsigned long long)table.record_generation)));
		return semantic_activation_ack_lmon_bit22_commit_applied_begin(
			&table, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			local_capability_word);
	}
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED) {
		if ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) == 0)
			return false;
		if (!semantic_activation_ack_complete_image_current(
				&table, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		if (semantic_activation_lmon_open_cas_seq == 0) {
			if (SemanticActivationShmem == NULL
				|| !cluster_semantic_activation_record_decode(
					SemanticActivationShmem->record_cas_desired_bytes, &commit, NULL)
				|| commit.phase != CLUSTER_SEMANTIC_PHASE_COMMIT
				|| commit.record_generation != table.record_generation)
				return false;
			desired = commit;
			desired.record_generation = commit.record_generation + 1;
			desired.phase = CLUSTER_SEMANTIC_PHASE_OPEN;
			if (!cluster_semantic_activation_record_encode(&desired, desired_bytes)
				|| !semantic_activation_record_cas_mailbox_submit(commit.record_generation,
																  commit.source_feature_bitmap,
																  desired_bytes, &cas_seq)) {
				ereport(LOG, (errmsg("bit22 cutover: OPEN(P+2) CAS submit refused "
									 "(gen %llu)",
									 (unsigned long long)table.record_generation)));
				return false;
			}
			semantic_activation_lmon_open_cas_seq = cas_seq;
			ereport(LOG, (errmsg("bit22 cutover: OPEN(P+2) CAS submitted (seq %llu) "
								 "— awaiting durable Target OPEN proof",
								 (unsigned long long)cas_seq)));
			return true;
		}
		if (!semantic_activation_record_cas_mailbox_poll_completion(
				semantic_activation_lmon_open_cas_seq, &result))
			return true;
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK) {
			ereport(LOG, (errmsg("bit22 cutover: OPEN(P+2) CAS failed (result %d)", (int)result)));
			return false;
		}
		ereport(LOG, (errmsg("bit22 cutover: OPEN(P+2) durable — Target OPEN proof "
							 "holds; flipping the coordinator latch")));
		return semantic_activation_ack_lmon_bit22_open_applied_begin(
			&table, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			local_capability_word);
	}
	return false;
}

static bool
semantic_activation_ack_lmon_install_prepare(const SemanticActivationUtilityRequest *request)
{
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationRecord desired;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	ClusterSemanticActivationResult result;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 digest;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	if (request == NULL || !semantic_activation_snapshot(&snapshot))
		return false;
	if (semantic_activation_lmon_open_cas_seq != 0)
		return semantic_activation_ack_lmon_install_open(request);
	if (semantic_activation_lmon_commit_cas_seq != 0)
		return semantic_activation_ack_lmon_install_commit(request);
	if (!semantic_activation_ack_lmon_prepare_cas_active(request, &snapshot)
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL))
		return false;

	/* The successful projection is idempotent while the utility owner remains
	 * pending.  In particular, do not rerun the generation-g preflight after
	 * installing the durable generation-(g+1) PREPARE image. */
	if (snapshot.transition_closed && snapshot.active_bits == desired.source_feature_bitmap
		&& snapshot.record_generation == desired.record_generation
		&& snapshot.formation_epoch == desired.transition_epoch)
		return semantic_activation_ack_lmon_begin_barrier_round(request, &desired);
	if (snapshot.transition_closed || snapshot.active_bits != request->source_feature_bitmap
		|| snapshot.record_generation != request->expected_record_generation
		|| snapshot.formation_epoch != desired.transition_epoch)
		return false;

	if (!semantic_activation_record_cas_mailbox_poll_completion(
			semantic_activation_lmon_prepare_cas_seq, &result))
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| !semantic_activation_ack_table_snapshot(&before)
		|| before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| before.coordinator_node != desired.coordinator_node
		|| before.round_nonce != request->request_seq
		|| before.transition_epoch != desired.transition_epoch
		|| before.record_generation != desired.record_generation
		|| before.source_feature_bitmap != desired.source_feature_bitmap
		|| before.target_feature_bitmap != desired.target_feature_bitmap
		|| before.rollback_feature_bitmap != desired.rollback_feature_bitmap)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_sample_digest(&before, &digest)
		|| digest != desired.capability_sample_digest)
		return false;

	if (!semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| current_coordinator_node != (int32)desired.coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;

	return semantic_activation_lmon_publish_gate(&current_snapshot, desired.source_feature_bitmap,
												 desired.record_generation,
												 desired.transition_epoch, true);
}

static bool
semantic_activation_ack_lmon_submit_prepare(const SemanticActivationUtilityRequest *request,
											const SemanticActivationAdmissionSnapshot *snapshot)
{
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationRecord desired;
	SemanticActivationAdmissionSnapshot current_snapshot;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 digest;
	uint64 cas_seq;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;

	if (semantic_activation_lmon_prepare_cas_seq != 0)
		return semantic_activation_ack_lmon_prepare_cas_active(request, snapshot);
	if (request == NULL || snapshot == NULL || request->request_seq == 0
		|| request->expected_record_generation == UINT64_MAX || snapshot->transition_closed
		|| snapshot->active_bits != request->source_feature_bitmap
		|| snapshot->record_generation != request->expected_record_generation
		|| !semantic_activation_ack_round_required_caps(
			request->source_feature_bitmap, request->target_feature_bitmap,
			request->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| snapshot->formation_epoch != current_epoch
		|| !semantic_activation_ack_table_snapshot(&before)
		|| before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| before.coordinator_node != UINT32_C(0) || before.round_nonce != request->request_seq
		|| before.transition_epoch != current_epoch
		|| before.record_generation != request->expected_record_generation + 1
		|| before.source_feature_bitmap != request->source_feature_bitmap
		|| before.target_feature_bitmap != request->target_feature_bitmap
		|| before.rollback_feature_bitmap != request->rollback_feature_bitmap)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_sample_digest(&before, &digest) || digest == 0)
		return false;

	if (!semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot->seq
		|| current_snapshot.active_bits != snapshot->active_bits
		|| current_snapshot.record_generation != snapshot->record_generation
		|| current_snapshot.formation_epoch != snapshot->formation_epoch
		|| current_snapshot.transition_closed != snapshot->transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_epoch != snapshot->formation_epoch || current_coordinator_node != 0
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;

	memset(&desired, 0, sizeof(desired));
	desired.source_feature_bitmap = request->source_feature_bitmap;
	desired.target_feature_bitmap = request->target_feature_bitmap;
	desired.transition_epoch = current_epoch;
	desired.record_generation = request->expected_record_generation + 1;
	desired.admitted_members_lo = current_members_lo;
	desired.admitted_members_hi = current_members_hi;
	desired.capability_sample_digest = digest;
	desired.rollback_feature_bitmap = request->rollback_feature_bitmap;
	desired.coordinator_incarnation = cluster_qvotec_get_self_incarnation();
	desired.coordinator_node = UINT32_C(0);
	desired.phase = CLUSTER_SEMANTIC_PHASE_PREPARE;
	if (desired.coordinator_incarnation == 0
		|| !cluster_semantic_activation_record_encode(&desired, desired_bytes)
		|| !semantic_activation_record_cas_mailbox_submit(request->expected_record_generation,
														  request->source_feature_bitmap,
														  desired_bytes, &cas_seq))
		return false;

	semantic_activation_lmon_prepare_cas_seq = cas_seq;
	semantic_activation_lmon_prepare_cas_utility_request_seq = request->request_seq;
	return true;
}

static bool
semantic_activation_ack_lmon_submit_commit(const SemanticActivationUtilityRequest *request,
										   const ClusterSemanticActivationRecord *prepare)
{
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationRecord desired;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 cas_seq;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	if (semantic_activation_lmon_commit_cas_seq != 0)
		return request != NULL && semantic_activation_snapshot(&snapshot)
			   && semantic_activation_ack_lmon_commit_cas_active(request, &snapshot);
	if (request == NULL || prepare == NULL || request->expected_record_generation > UINT64_MAX - 2
		|| prepare->phase != CLUSTER_SEMANTIC_PHASE_PREPARE
		|| prepare->record_generation != request->expected_record_generation + 1
		|| prepare->source_feature_bitmap != request->source_feature_bitmap
		|| prepare->target_feature_bitmap != request->target_feature_bitmap
		|| prepare->rollback_feature_bitmap != request->rollback_feature_bitmap
		|| prepare->capability_sample_digest == 0 || !semantic_activation_snapshot(&snapshot)
		|| !snapshot.transition_closed || snapshot.active_bits != prepare->source_feature_bitmap
		|| snapshot.record_generation != prepare->record_generation
		|| snapshot.formation_epoch != prepare->transition_epoch
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != prepare->admitted_members_lo
		|| current_members_hi != prepare->admitted_members_hi
		|| current_epoch != prepare->transition_epoch
		|| !semantic_activation_ack_table_snapshot(&before)
		|| before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| before.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| before.coordinator_node != prepare->coordinator_node
		|| before.round_nonce != request->request_seq
		|| before.expected_members_lo != prepare->admitted_members_lo
		|| before.expected_members_hi != prepare->admitted_members_hi
		|| before.transition_epoch != prepare->transition_epoch
		|| before.record_generation != prepare->record_generation
		|| before.source_feature_bitmap != prepare->source_feature_bitmap
		|| before.target_feature_bitmap != prepare->target_feature_bitmap
		|| before.rollback_feature_bitmap != prepare->rollback_feature_bitmap
		|| before.capability_sample_digest != prepare->capability_sample_digest)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word))
		return false;

	desired = *prepare;
	desired.record_generation = prepare->record_generation + 1;
	desired.phase = CLUSTER_SEMANTIC_PHASE_COMMIT;
	if (!cluster_semantic_activation_record_encode(&desired, desired_bytes)
		|| !semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != desired.admitted_members_lo
		|| current_members_hi != desired.admitted_members_hi
		|| current_epoch != desired.transition_epoch
		|| current_coordinator_node != (int32)desired.coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| cluster_qvotec_get_self_incarnation() != desired.coordinator_incarnation
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_record_cas_mailbox_submit(
			prepare->record_generation, prepare->source_feature_bitmap, desired_bytes, &cas_seq))
		return false;

	semantic_activation_lmon_commit_cas_seq = cas_seq;
	semantic_activation_lmon_commit_cas_utility_request_seq = request->request_seq;
	return true;
}

/*
 * Match the current replacement episode to a decoded JCMK-v3 image already
 * selected by the strict-majority reader.  The ADMITTED marker, rather than
 * the overwritten instantaneous phase-3 snapshot, is the historical
 * completion basis for PGSA PREPARE.  This pure match neither proves that the
 * caller ran the majority selector nor grants current block0 authority or a
 * later PGSA ACK.
 */
static bool semantic_activation_r4_prepare_basis_matches(
	const ClusterReplacementCommitMarkerV3 *majority_admitted,
	const ClusterReplacementEpisode *episode) pg_attribute_unused();

static bool
semantic_activation_r4_prepare_basis_matches(
	const ClusterReplacementCommitMarkerV3 *majority_admitted,
	const ClusterReplacementEpisode *episode)
{
	if (majority_admitted == NULL || episode == NULL)
		return false;
	if (majority_admitted->magic != CLUSTER_JCMK_MAGIC
		|| majority_admitted->version != CLUSTER_JCMK_REPLACEMENT_VERSION
		|| majority_admitted->target_node_id < 0
		|| majority_admitted->target_node_id >= CLUSTER_MAX_NODES
		|| majority_admitted->phase != CLUSTER_JCMK_REPLACEMENT_PHASE_ADMITTED
		|| majority_admitted->reserved0[0] != 0 || majority_admitted->reserved0[1] != 0
		|| majority_admitted->reserved0[2] != 0 || majority_admitted->ready_state_generation == 0
		|| majority_admitted->old_admitted_incarnation == 0
		|| majority_admitted->fresh_incarnation <= majority_admitted->old_admitted_incarnation
		|| majority_admitted->request_nonce == 0 || majority_admitted->baseline_epoch == UINT64_MAX
		|| majority_admitted->reserved_or_committed_epoch != majority_admitted->baseline_epoch + 1
		|| majority_admitted->grammar_fingerprint == 0)
		return false;
	if (!cluster_replacement_episode_is_valid(episode)
		|| episode->phase != CLUSTER_REPLACEMENT_EPISODE_ADMITTED
		|| episode->readiness_flags != CLUSTER_REPLACEMENT_EPISODE_READINESS_MASK)
		return false;

	return episode->target_node_id == majority_admitted->target_node_id
		   && episode->state_generation == majority_admitted->ready_state_generation
		   && episode->request_nonce == majority_admitted->request_nonce
		   && episode->old_admitted_incarnation == majority_admitted->old_admitted_incarnation
		   && episode->fresh_incarnation == majority_admitted->fresh_incarnation
		   && episode->baseline_epoch == majority_admitted->baseline_epoch
		   && episode->reserved_or_committed_epoch == majority_admitted->reserved_or_committed_epoch
		   && memcmp(episode->expected_survivors, majority_admitted->expected_purge_survivors,
					 sizeof(episode->expected_survivors))
				  == 0
		   && episode->grammar_fingerprint == majority_admitted->grammar_fingerprint;
}

/*
 * Consume the current-coordinator happy-path handoff without manufacturing a
 * durable majority result.  The reconfiguration owner publishes outputs only
 * after co-sampling its ACKed ADMITTED marker, episode, epoch and MEMBER set;
 * this adapter then rechecks their exact D13 lineage.  Formation takeover and
 * the remaining D13 predicates stay fail-closed elsewhere.
 */
static bool
semantic_activation_r4_current_admitted_basis(void)
{
	ClusterReplacementEpisode episode;
	ClusterReplacementCommitMarkerV3 marker;

	if (!cluster_reconfig_lmon_snapshot_replacement_admitted(&episode, &marker))
		return false;
	return semantic_activation_r4_prepare_basis_matches(&marker, &episode);
}

static bool
semantic_activation_initial_clean_snapshot_equal(const ClusterInitialCleanFormationSnapshot *left,
												 const ClusterInitialCleanFormationSnapshot *right)
{
	return left != NULL && right != NULL && memcmp(left, right, sizeof(*left)) == 0;
}

/* INSTALL qualification is immutable and acquire-published by Startup. This
 * read-only half is safe in postmaster; it supplies no live write authority. */
static bool
semantic_activation_first_writer(ClusterWalSourceRef *out, uint64 epoch)
{
	return epoch != 0 && cluster_wal_thread_current_v2_ref(out) && out->timeline != 0
		   && out->claim.identity.origin_node_id == cluster_node_id
		   && out->claim.identity.origin_owner_incarnation != 0
		   && out->claim.identity.origin_owner_incarnation == cluster_qvotec_get_self_incarnation()
		   && cluster_wal_thread_initialized_writer_matches(out, epoch)
		   && cluster_epoch_get_current() == epoch;
}

/* LMON/QVOTEC retain the live writer/fence checks at the mutation boundary.
 * A CLEAN input, old boot or changed formation cannot borrow kind4. */
static bool
semantic_activation_first_writer_live(void)
{
	ClusterWalSourceRef writer;
	uint64 epoch = cluster_epoch_get_current();

	return !cluster_shared_config
		   || (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_SOURCE_ZERO
			   && !RecoveryInProgress() && semantic_activation_first_writer(&writer, epoch)
			   && cluster_wal_writer_ready(writer.timeline) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			   && semantic_activation_first_writer(&writer, epoch));
}

static bool
semantic_activation_first_round_live(void)
{
	return !cluster_shared_config
		   || cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_SOURCE_ZERO
		   || semantic_activation_first_writer_live();
}

static bool
semantic_activation_initial_clean_pgrd_mirror(uint8 out[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	ClusterUndoRootDescriptorV1 descriptor;
	uint8 snapshot[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 snapshot_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 mirror[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	char root_directory[MAXPGPATH];

	if (out == NULL || !semantic_activation_pgrd_snapshot_copy(snapshot)
		|| cluster_undo_root_descriptor_decode(snapshot, GetSystemIdentifier(), &descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| descriptor.root_kind != CLUSTER_UNDO_ROOT_KIND_SHARED || descriptor.owner_node != -1
		|| !semantic_activation_lmon_shared_pgrd_root_directory(root_directory)
		|| cluster_undo_smgr_root_descriptor_read_candidate(root_directory, mirror)
			   != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
		|| memcmp(snapshot, mirror, sizeof(snapshot)) != 0
		|| !semantic_activation_pgrd_snapshot_copy(snapshot_after)
		|| memcmp(snapshot, snapshot_after, sizeof(snapshot)) != 0)
		return false;
	memcpy(out, snapshot, sizeof(snapshot));
	return true;
}

/* Pre-SAMPLE only.  The exact clean identity and PGRD/mirror permit LMON to
 * ask all four current members for ACKs; they do not authorize RECORD_CAS. */
static bool
semantic_activation_r4_initial_clean_sample_basis(uint64 expected_generation, bool coordinator_only)
{
	ClusterInitialCleanFormationSnapshot clean_before;
	ClusterInitialCleanFormationSnapshot clean_after;
	SemanticActivationAdmissionSnapshot gate;
	uint8 pgrd_before[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 pgrd_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 members_lo;
	uint64 members_hi;
	uint64 formation_epoch;
	uint32 capability_word;
	uint32 capability_generation;
	uint32 local_capability_word;
	int32 coordinator_node;
	int node;

	if (expected_generation != 0 || !semantic_activation_first_writer_live()
		|| cluster_grd_recovery_state_value() != GRD_RECOVERY_IDLE
		|| !cluster_reconfig_snapshot_initial_clean_formation(&clean_before)
		|| (clean_before.formation_marker_generation == 0
			&& clean_before.formation_epoch != CLUSTER_EPOCH_INITIAL)
		|| clean_before.members_lo != UINT64_C(0x0f) || clean_before.members_hi != 0
		|| clean_before.formation_epoch != cluster_epoch_get_current()
		|| !semantic_activation_initial_clean_pgrd_mirror(pgrd_before)
		|| !semantic_activation_snapshot(&gate) || gate.active_bits != 0
		|| gate.record_generation != 0 || gate.transition_closed
		|| gate.formation_epoch != clean_before.formation_epoch
		|| !semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
													  &formation_epoch, &coordinator_node)
		|| members_lo != clean_before.members_lo || members_hi != clean_before.members_hi
		|| formation_epoch != clean_before.formation_epoch || coordinator_node != 0
		|| (coordinator_only && cluster_node_id != coordinator_node))
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
		!= CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
		return false;
	for (node = 0; node < 4; node++) {
		if (cluster_membership_get_state(node) != CLUSTER_MEMBER_MEMBER
			|| cluster_membership_get_last_admitted_incarnation(node)
				   != clean_before.admitted_incarnation[node])
			return false;
		if (node == cluster_node_id) {
			if (cluster_qvotec_get_self_incarnation() != clean_before.admitted_incarnation[node])
				return false;
			continue;
		}
		if (!cluster_sf_peer_capability_word_sample(node,
													CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS,
													&capability_word, &capability_generation)
			|| capability_generation == 0
			|| (capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
				   != CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
			return false;
	}

	return semantic_activation_first_writer_live()
		   && cluster_grd_recovery_state_value() == GRD_RECOVERY_IDLE
		   && cluster_reconfig_snapshot_initial_clean_formation(&clean_after)
		   && semantic_activation_initial_clean_snapshot_equal(&clean_before, &clean_after)
		   && semantic_activation_initial_clean_pgrd_mirror(pgrd_after)
		   && memcmp(pgrd_before, pgrd_after, sizeof(pgrd_before)) == 0
		   && cluster_qvotec_in_quorum()
		   && cluster_epoch_get_current() == clean_before.formation_epoch;
}

static bool
semantic_activation_r4_initial_clean_sample_candidate(uint64 expected_generation)
{
	return semantic_activation_r4_initial_clean_sample_basis(expected_generation, true);
}

/*
 * Validate the read-only RECOVER_HEAD result used to repeat the mandatory
 * accepted-invalidator scan after ADMITTED.  CHOSEN means QVOTEC found no
 * strict-majority accepted next value; ADOPTED_OTHER is an invalidator and is
 * never reclassified as the old episode.  This helper starts no mailbox I/O
 * and grants no PGSA or admission authority.
 */
static bool semantic_activation_r4_invalidator_rescan_matches(
	const ClusterQvotecMailboxCompletion *completion,
	const ClusterReplacementCommitMarkerV3 *majority_admitted,
	const ClusterReplacementEpisode *episode) pg_attribute_unused();

static bool
semantic_activation_r4_invalidator_rescan_matches(
	const ClusterQvotecMailboxCompletion *completion,
	const ClusterReplacementCommitMarkerV3 *majority_admitted,
	const ClusterReplacementEpisode *episode)
{
	ClusterEpochAuthorityValue head;
	ClusterEpochBallotId ballot;
	uint8 expected_subject[CLUSTER_EPOCH_BALLOT_BITMAP_BYTES] = { 0 };

	if (completion == NULL
		|| !semantic_activation_r4_prepare_basis_matches(majority_admitted, episode)
		|| completion->request_seq == 0 || (completion->request_seq & UINT64_C(1)) != 0
		|| completion->result != CLUSTER_QVOTEC_MAILBOX_CHOSEN
		|| completion->actor_phase != CLUSTER_QVOTEC_ACTOR_RECOVER_SCAN_B
		|| completion->observed_disk_bitmap == 0 || completion->detail != 0
		|| !cluster_epoch_authority_value_decode(completion->completion_value,
												 CLUSTER_EPOCH_BALLOT_GRAMMAR_FINGERPRINT, &head)
		|| !cluster_epoch_ballot_id_decode(completion->completion_ballot, &ballot))
		return false;
	(void)ballot;

	expected_subject[episode->target_node_id / 8] = (uint8)(1u << (episode->target_node_id % 8));
	return head.value_version == CLUSTER_EPOCH_AUTHORITY_VALUE_VERSION
		   && head.transition == CLUSTER_EPOCH_AUTHORITY_COMMIT_CLOSED
		   && head.event_kind == CLUSTER_EPOCH_EVENT_SAME_NODE_REPLACEMENT
		   && head.request_origin_node == episode->target_node_id
		   && head.target_node_id == episode->target_node_id && head.authority_generation != 0
		   && head.authority_generation != UINT64_MAX
		   && head.baseline_epoch == episode->baseline_epoch
		   && head.reserved_epoch == episode->reserved_or_committed_epoch
		   && head.old_incarnation == episode->old_admitted_incarnation
		   && head.fresh_incarnation == episode->fresh_incarnation
		   && head.request_nonce == episode->request_nonce
		   && memcmp(head.authority_member_bitmap, episode->expected_survivors,
					 sizeof(head.authority_member_bitmap))
				  == 0
		   && memcmp(head.event_subject_bitmap, expected_subject, sizeof(head.event_subject_bitmap))
				  == 0
		   && head.grammar_fingerprint == episode->grammar_fingerprint;
}

static ClusterSemanticAdmissionResult
semantic_activation_admission_policy(uint64 feature_bit, uint64 active_bits, bool transition_closed,
									 ClusterSemanticAdmissionSide side, uint64 expected_generation,
									 uint64 current_generation)
{
	bool active;

	if (feature_bit == 0
		|| (side != CLUSTER_SEMANTIC_SOURCE_SIDE && side != CLUSTER_SEMANTIC_TARGET_SIDE))
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	if (expected_generation != current_generation)
		return CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
	if (transition_closed)
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;

	active = (active_bits & feature_bit) != 0;
	if (side == CLUSTER_SEMANTIC_SOURCE_SIDE)
		return active ? CLUSTER_SEMANTIC_ADMISSION_SOURCE_DORMANT : CLUSTER_SEMANTIC_ADMISSION_OK;
	return active ? CLUSTER_SEMANTIC_ADMISSION_OK : CLUSTER_SEMANTIC_ADMISSION_TARGET_DISABLED;
}

static ClusterSemanticAdmissionResult
semantic_activation_r4_terminal_census_policy(uint64 feature_bit, bool transition_closed,
											  ClusterSemanticAdmissionSide side,
											  uint64 expected_generation, uint64 current_generation)
{
	if (feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| side != CLUSTER_SEMANTIC_TARGET_SIDE)
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	if (expected_generation != current_generation)
		return CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
	if (transition_closed)
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

static bool
semantic_activation_modifier_policy(uint64 active_bits, uint64 record_generation,
									bool transition_closed)
{
	const uint64 supported_active_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
										 | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;

	if ((active_bits & ~supported_active_bits) != 0
		|| ((active_bits & CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) != 0
			&& (active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) == 0))
		return false;

	/* No durable semantic record means that no modifier side is established. */
	if (record_generation == 0)
		return false;
	if (transition_closed)
		return false;

	/* Both ordinary SOURCE and uniformly-open R4 TARGET admit modifiers. */
	return true;
}

static ClusterSemanticActivationResult
semantic_activation_preflight(ClusterSemanticActivationAction action, uint64 expected_generation,
							  ClusterSemanticActivationRefusal *refusal, uint32 *effects)
{
	ClusterSemanticActivationResult result;

	if (effects != NULL)
		*effects = SEMANTIC_ACTIVATION_EFFECT_NONE;
	if (action < CLUSTER_SEMANTIC_ENABLE_ALL || action > CLUSTER_SEMANTIC_ROLLBACK_ABORT) {
		if (refusal != NULL) {
			refusal->result = CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
			refusal->feature_bit = 0;
			refusal->expected_generation = expected_generation;
		}
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	}

	result = r4_pre_prepare_readiness(expected_generation, refusal);
	return result;
}

/*
 * The M4 terminal-census exception may establish only its already-frozen
 * PGRD authority while the later RF readiness conjunction is still deferred.
 * This does not admit TARGET or advance the PGSA FSM: the utility completes
 * with the original RF_DEFERRED result after QVOTEC majority plus exact
 * mirror publication.  Every other refusal remains mutation-free.
 */
static bool
semantic_activation_preopen_pgrd_setup_allowed(ClusterSemanticActivationAction action,
											   ClusterSemanticActivationResult preflight_result)
{
	return action == CLUSTER_SEMANTIC_ENABLE_ALL
		   && (preflight_result == CLUSTER_SEMANTIC_ACTIVATION_OK
			   || preflight_result == CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED);
}

static pg_attribute_unused() bool
semantic_activation_control_wait_allowed(SemanticActivationWaitEdge edge, uint32 held_locks)
{
	return edge >= SEMANTIC_ACTIVATION_WAIT_UTILITY_TO_LMON
		   && edge <= SEMANTIC_ACTIVATION_WAIT_LMON_TO_CONTROL_BARRIER
		   && held_locks == SEMANTIC_ACTIVATION_HELD_NONE;
}

static pg_attribute_unused() bool
semantic_activation_actor_edge_allowed(SemanticActivationActor from, SemanticActivationActor to)
{
	return (from == SEMANTIC_ACTIVATION_ACTOR_PROCESS_UTILITY
			&& to == SEMANTIC_ACTIVATION_ACTOR_LMON)
		   || (from == SEMANTIC_ACTIVATION_ACTOR_LMON && to == SEMANTIC_ACTIVATION_ACTOR_QVOTEC);
}

/*
 * Keep durable and local effects on their frozen owners.  In particular,
 * ProcessUtility can only publish a request, formation LMON owns coordination,
 * and QVOTEC alone owns the PGSA voting-disk write.
 */
static bool semantic_activation_actor_effect_allowed(SemanticActivationActor actor,
													 SemanticActivationEffect effect)
	pg_attribute_unused();

static bool
semantic_activation_actor_effect_allowed(SemanticActivationActor actor,
										 SemanticActivationEffect effect)
{
	switch (actor) {
	case SEMANTIC_ACTIVATION_ACTOR_PROCESS_UTILITY:
		return effect == SEMANTIC_ACTIVATION_EFFECT_REQUEST_PUBLICATION;
	case SEMANTIC_ACTIVATION_ACTOR_LMON:
		return effect == SEMANTIC_ACTIVATION_EFFECT_SOURCE_CLOSE
			   || effect == SEMANTIC_ACTIVATION_EFFECT_TARGET_OPEN
			   || effect == SEMANTIC_ACTIVATION_EFFECT_ACK_MUTATION
			   || effect == SEMANTIC_ACTIVATION_EFFECT_CONTROL_WIRE;
	case SEMANTIC_ACTIVATION_ACTOR_QVOTEC:
		return effect == SEMANTIC_ACTIVATION_EFFECT_PGSA_WRITE;
	case SEMANTIC_ACTIVATION_ACTOR_LMS:
	case SEMANTIC_ACTIVATION_ACTOR_DATA:
	default:
		return false;
	}
}

static ClusterSemanticActivationResult
r4_pre_prepare_readiness(uint64 expected_generation, ClusterSemanticActivationRefusal *refusal)
{
	bool admitted_basis = semantic_activation_r4_current_admitted_basis();
	bool initial_clean_basis
		= semantic_activation_r4_initial_clean_sample_candidate(expected_generation);
	ClusterSemanticActivationResult result
		= (cluster_ctrc_shmem_ready() && (admitted_basis || initial_clean_basis))
			  ? CLUSTER_SEMANTIC_ACTIVATION_OK
			  : CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;

	/* The instantaneous READY snapshot belongs exclusively to target LMON's
	 * phase-3 serializer.  The current-coordinator handoff becomes visible
	 * here only after the majority ADMITTED write and its post-write terminal-
	 * head rescan have both completed; this callback grants entry to PREPARE,
	 * not a PREPARED ACK, COMMIT ACK, target OPEN, or current write authority. */
	if (refusal != NULL) {
		refusal->result = result;
		refusal->feature_bit = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
		refusal->expected_generation = expected_generation;
	}
	return result;
}

static ClusterSemanticActivationResult
r4_stage_fail_closed(uint64 generation)
{
	(void)generation;
	return CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
}

static ClusterSemanticActivationResult
r4_close_source_admission(uint64 generation)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint32 debt;

	if (!semantic_activation_snapshot(&snapshot) || generation == 0
		|| snapshot.record_generation != generation
		|| snapshot.formation_epoch != cluster_epoch_get_current()
		|| (snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;

	if (!snapshot.transition_closed
		&& !semantic_activation_lmon_publish_gate(&snapshot, snapshot.active_bits,
												  snapshot.record_generation,
												  snapshot.formation_epoch, true))
		return CLUSTER_SEMANTIC_ACTIVATION_MEMBERSHIP_CHANGED;

	pg_read_barrier();
	debt = pg_atomic_read_u32(&SemanticActivationShmem->inflight[CLUSTER_SEMANTIC_SOURCE_SIDE][0]);
	return debt == 0 ? CLUSTER_SEMANTIC_ACTIVATION_OK : CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;
}

static ClusterSemanticActivationResult
r4_source_logical_debt_zero(uint64 generation, ClusterSemanticZeroProof *proof)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint32 source_debt;

	if (proof == NULL)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	memset(proof, 0, sizeof(*proof));

	if (generation == 0 || !semantic_activation_snapshot(&snapshot)
		|| snapshot.record_generation != generation
		|| snapshot.formation_epoch != cluster_epoch_get_current() || !snapshot.transition_closed
		|| (snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;

	source_debt
		= pg_atomic_read_u32(&SemanticActivationShmem->inflight[CLUSTER_SEMANTIC_SOURCE_SIDE][0]);
	if (source_debt != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;

	/* Closed admission prevents a new source owner after the zero sample;
	 * re-sample the complete authority tuple before exposing the proof. */
	if (!semantic_activation_snapshot(&snapshot) || snapshot.record_generation != generation
		|| snapshot.formation_epoch != cluster_epoch_get_current() || !snapshot.transition_closed
		|| (snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	if (pg_atomic_read_u32(&SemanticActivationShmem->inflight[CLUSTER_SEMANTIC_SOURCE_SIDE][0])
		!= 0)
		return CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;

	proof->record_generation = generation;
	proof->debt_count = 0;
	proof->sample_digest = 0;
	return CLUSTER_SEMANTIC_ACTIVATION_OK;
}

/*
 * D4's generation-bound transport proof is one fail-closed conjunction:
 * closed admission and zero TARGET debt, the exact worker-0 drain ACK plus
 * four-slot LMON reclaim, no R4 route record, and no live R4 requester slot.
 * The callback owns no new shared state; every sample comes from the existing
 * generation/incarnation-bound owners.
 */
static ClusterSemanticActivationResult
r4_source_transport_zero(uint64 generation, ClusterSemanticZeroProof *proof)
{
	SemanticActivationAdmissionSnapshot snapshot;
	ClusterLmsSharedState *lms_state;
	uint64 worker_incarnation = 0;
	uint32 target_debt;

	if (proof == NULL)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	memset(proof, 0, sizeof(*proof));

	if (generation == 0 || !semantic_activation_snapshot(&snapshot)
		|| snapshot.record_generation != generation
		|| snapshot.formation_epoch != cluster_epoch_get_current() || !snapshot.transition_closed)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;

	target_debt
		= pg_atomic_read_u32(&SemanticActivationShmem->inflight[CLUSTER_SEMANTIC_TARGET_SIDE][0]);
	if (target_debt != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;

	lms_state = cluster_lms_shared_state();
	if (lms_state == NULL
		|| !cluster_lms_r4_drain_request(lms_state, generation, &worker_incarnation))
		return CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO;
	cluster_lms_wakeup(0);
	if (!cluster_cr_server_r4_lmon_reclaim_closed(worker_incarnation, generation))
		return CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO;

	(void)cluster_gcs_block_dedup_r4_route_purge_closed();
	if (cluster_gcs_block_dedup_r4_route_count() != 0
		|| cluster_gcs_block_r4_requester_count() != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO;

	/* Bind the proof to a final coherent gate sample; no partial proof escapes
	 * if the formation/generation/close edge moved during convergence. */
	if (!semantic_activation_snapshot(&snapshot) || snapshot.record_generation != generation
		|| snapshot.formation_epoch != cluster_epoch_get_current() || !snapshot.transition_closed)
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	target_debt
		= pg_atomic_read_u32(&SemanticActivationShmem->inflight[CLUSTER_SEMANTIC_TARGET_SIDE][0]);
	if (target_debt != 0)
		return CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;

	proof->record_generation = generation;
	proof->debt_count = 0;
	/* The approved contract freezes the field but no cross-node digest
	 * formula; zero records the all-zero census without inventing authority. */
	proof->sample_digest = 0;
	return CLUSTER_SEMANTIC_ACTIVATION_OK;
}

static bool
semantic_activation_ack_member_prepared_image_current(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self)
{
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAckTuple self;
	const ClusterSemanticActivationDescriptor *round_descriptor;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 self_bit;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;
	bool all_observed;
	int node;

	/* RF-ROOT P7 (contract): the bit22 cutover round uses the
	 * round-parameterized check (member set from the ACK table, target
	 * carries bit22) instead of the R4 four-member hardcoded shape. */
	if (image != NULL
		&& (image->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   != 0)
		return semantic_activation_ack_member_prepared_image_current_bit22(image, out_self);

	if (image == NULL || cluster_node_id < 0 || cluster_node_id >= 4
		|| (image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
			&& image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
		|| image->coordinator_node != UINT32_C(0) || image->expected_members_lo != UINT64_C(0x0f)
		|| image->expected_members_hi != 0 || image->round_nonce == 0
		|| image->record_generation == 0
		|| !semantic_activation_round_descriptor(
			image->source_feature_bitmap, image->target_feature_bitmap,
			image->rollback_feature_bitmap, &round_descriptor, &required_caps)
		|| image->capability_sample_digest == 0
		|| (image->observed_members_lo & ~image->expected_members_lo) != 0
		|| image->observed_members_hi != 0 || semantic_activation_lmon_record_read_seq != 0
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return false;

	all_observed = image->observed_members_lo == image->expected_members_lo;
	if (image->flags
		!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
			| (all_observed ? CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE : 0)))
		return false;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = node < 4;
		bool observed
			= node < 64 ? (image->observed_members_lo & (UINT64_C(1) << node)) != 0 : false;

		if (!member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&image->expected[node],
													sizeof(image->expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
				return false;
			continue;
		}
		if (observed) {
			if (!semantic_activation_ack_matches(&image->observed[node], &image->expected[node]))
				return false;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&image->observed[node],
													   sizeof(image->observed[node])))
			return false;
	}

	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != image->expected_members_lo
		|| current_members_hi != image->expected_members_hi
		|| current_epoch != image->transition_epoch
		|| current_coordinator_node != (int32)image->coordinator_node
		|| !semantic_activation_snapshot(&snapshot) || !snapshot.transition_closed
		|| snapshot.active_bits != image->source_feature_bitmap
		|| snapshot.record_generation != image->record_generation
		|| snapshot.formation_epoch != image->transition_epoch)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_expected_image_current(
			image, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, image->record_generation, &self)
		|| !semantic_activation_ack_matches(&image->expected[cluster_node_id], &self))
		return false;

	self_bit = UINT64_C(1) << cluster_node_id;
	if ((image->observed_members_lo & self_bit) != 0
		&& !semantic_activation_ack_matches(&image->observed[cluster_node_id], &self))
		return false;
	if (out_self != NULL)
		*out_self = self;
	return true;
}

static bool
semantic_activation_ack_lmon_finish_member_prepared(
	const ClusterSemanticActivationAckTableV1 *before,
	ClusterSemanticActivationResult callback_result)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	uint64 self_bit;
	bool all_observed;

	if (callback_result != CLUSTER_SEMANTIC_ACTIVATION_OK)
		return true;
	if (!semantic_activation_ack_member_prepared_image_current(before, &self)
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_member_prepared_image_current(&after, &self))
		return true;

	self_bit = UINT64_C(1) << cluster_node_id;
	if ((after.observed_members_lo & self_bit) != 0)
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = after.stage;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request, cluster_node_id,
															 &self))
		return true;

	next = after;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	all_observed = next.observed_members_lo == next.expected_members_lo;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	if (all_observed)
		next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	if (cluster_node_id == (int32)next.coordinator_node)
		return semantic_activation_ack_lmon_send_origin_requests();
	semantic_activation_ack_local_pending_send = pending;
	semantic_activation_ack_lmon_send_pending();
	return true;
}

/*
 * The approved initial-clean D13 branch has no replacement image to
 * reconcile.  Its stage callbacks are therefore read-only validators: they
 * re-prove the exact four-member clean identity, current PGRD/mirror and the
 * stage's authenticated ACK image while the ordinary semantic gate remains
 * closed.  The existing gate publisher, not these callbacks, performs the
 * eventual OPEN mutation.
 *
 * A replacement/recovery round cannot enter this branch because the
 * reconfiguration snapshot positively requires the canonical empty episode.
 * Such a round keeps the original JCMK ADMITTED@88 path and remains
 * fail-closed here.
 */
static bool
r4_initial_clean_stage_current(uint64 generation, ClusterSemanticActivationAckStage stage)
{
	ClusterInitialCleanFormationSnapshot clean_before;
	ClusterInitialCleanFormationSnapshot clean_after;
	ClusterSemanticActivationAckTableV1 table_before;
	ClusterSemanticActivationAckTableV1 table_after;
	SemanticActivationAdmissionSnapshot gate_before;
	SemanticActivationAdmissionSnapshot gate_after;
	uint8 pgrd_before[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 pgrd_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 members_lo;
	uint64 members_hi;
	uint64 current_epoch;
	uint64 expected_gate_generation;
	uint32 local_capability_word;
	int32 coordinator_node;
	int node;

	if (generation == 0 || !semantic_activation_first_writer_live()
		|| (stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
			&& stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
			&& stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		|| cluster_grd_recovery_state_value() != GRD_RECOVERY_IDLE
		|| !cluster_reconfig_snapshot_initial_clean_formation(&clean_before)
		|| (clean_before.formation_marker_generation == 0
			&& clean_before.formation_epoch != CLUSTER_EPOCH_INITIAL)
		|| clean_before.members_lo != UINT64_C(0x0f) || clean_before.members_hi != 0
		|| clean_before.arbiter_node != 0
		|| !semantic_activation_initial_clean_pgrd_mirror(pgrd_before)
		|| !semantic_activation_ack_table_snapshot(&table_before) || table_before.stage != stage
		|| table_before.coordinator_node != UINT32_C(0) || table_before.round_nonce == 0
		|| table_before.record_generation != generation
		|| table_before.expected_members_lo != clean_before.members_lo
		|| table_before.expected_members_hi != clean_before.members_hi
		|| table_before.transition_epoch != clean_before.formation_epoch
		|| table_before.source_feature_bitmap != 0
		|| table_before.target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| table_before.rollback_feature_bitmap != 0 || table_before.capability_sample_digest == 0
		|| !semantic_activation_snapshot(&gate_before) || !gate_before.transition_closed
		|| gate_before.active_bits != 0
		|| gate_before.formation_epoch != clean_before.formation_epoch
		|| !semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
													  &current_epoch, &coordinator_node)
		|| members_lo != clean_before.members_lo || members_hi != clean_before.members_hi
		|| current_epoch != clean_before.formation_epoch
		|| coordinator_node != clean_before.arbiter_node)
		return false;

	expected_gate_generation
		= stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED ? generation - 1 : generation;
	if (gate_before.record_generation != expected_gate_generation
		|| (clean_before.formation_marker_generation == 0 && clean_before.arbiter_incarnation != 0)
		|| (clean_before.formation_marker_generation != 0
			&& clean_before.arbiter_incarnation != table_before.expected[0].admitted_incarnation))
		return false;
	for (node = 0; node < 4; node++) {
		if (clean_before.admitted_incarnation[node] == 0
			|| clean_before.admitted_incarnation[node]
				   != table_before.expected[node].admitted_incarnation)
			return false;
	}

	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
		!= CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
		return false;
	if (stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
		if (!semantic_activation_ack_complete_image_current(&table_before, members_lo, members_hi,
															current_epoch, coordinator_node,
															cluster_node_id, local_capability_word))
			return false;
	} else if (!semantic_activation_ack_member_prepared_image_current(&table_before, NULL))
		return false;

	return semantic_activation_first_writer_live()
		   && cluster_grd_recovery_state_value() == GRD_RECOVERY_IDLE
		   && cluster_reconfig_snapshot_initial_clean_formation(&clean_after)
		   && semantic_activation_initial_clean_snapshot_equal(&clean_before, &clean_after)
		   && semantic_activation_initial_clean_pgrd_mirror(pgrd_after)
		   && memcmp(pgrd_before, pgrd_after, sizeof(pgrd_before)) == 0
		   && semantic_activation_ack_table_snapshot(&table_after)
		   && memcmp(&table_before, &table_after, sizeof(table_before)) == 0
		   && semantic_activation_snapshot(&gate_after) && gate_after.seq == gate_before.seq
		   && gate_after.active_bits == gate_before.active_bits
		   && gate_after.record_generation == gate_before.record_generation
		   && gate_after.formation_epoch == gate_before.formation_epoch
		   && gate_after.transition_closed == gate_before.transition_closed
		   && semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
														&current_epoch, &coordinator_node)
		   && members_lo == clean_before.members_lo && members_hi == clean_before.members_hi
		   && current_epoch == clean_before.formation_epoch
		   && coordinator_node == clean_before.arbiter_node
		   && cluster_ic_local_capability_word() == local_capability_word;
}

static ClusterSemanticActivationResult
r4_prepare_target(uint64 generation)
{
	return r4_initial_clean_stage_current(generation,
										  CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED)
			   ? CLUSTER_SEMANTIC_ACTIVATION_OK
			   : CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
}

static ClusterSemanticActivationResult
r4_apply_target_closed(uint64 generation)
{
	return r4_initial_clean_stage_current(generation,
										  CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
			   ? CLUSTER_SEMANTIC_ACTIVATION_OK
			   : CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
}

static ClusterSemanticActivationResult
r4_open_target_admission(uint64 generation)
{
	return r4_initial_clean_stage_current(generation,
										  CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
			   ? CLUSTER_SEMANTIC_ACTIVATION_OK
			   : CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
}

/*
 * RF-ROOT P7 (contract): the bit22 cutover round's member-side stage
 * callbacks.  PREPARED has no member action (the activation is the
 * coordinator's; members only ACK the CLOSED-ACK binding), so the callback
 * is a no-op OK — in contrast to R4's cr-sync prepare_target.
 */
static ClusterSemanticActivationResult
bit22_stage_ok(uint64 record_generation)
{
	(void)record_generation;
	return CLUSTER_SEMANTIC_ACTIVATION_OK;
}

/* The retired PCM-X source no longer supplies these callbacks.  The native
 * Resource-X owner retains the same-T R8/R10 pair while the R4 ACK image is
 * revalidated as an independent freshness coordinate.  Neither view grants
 * authority; every callback only verifies one exact local prerequisite. */
static bool
r11_resource_x_cutover_digest_exact(uint64 generation,
									ClusterSemanticR11CutoverPhase expected_phase, bool thawed,
									uint64 *digest_out)
{
	ClusterSemanticR11CutoverSnapshot after;
	ClusterSemanticR11CutoverSnapshot before;
	ResourceXReconfigToken token;

	if (digest_out == NULL)
		return false;
	*digest_out = 0;
	return generation != 0 && generation != UINT64_MAX
		   && cluster_semantic_activation_r11_cutover_snapshot(&before)
		   && before.phase == expected_phase && before.record_generation == generation
		   && before.formation_epoch == cluster_epoch_get_current()
		   && cluster_pcm_lock_resource_x_cutover_current_proof_digest_exact(thawed, &token,
																			 digest_out)
		   && token.old_formation != 0 && token.old_formation != UINT64_MAX
		   && token.new_formation != 0 && token.new_formation != UINT64_MAX
		   && token.old_formation != token.new_formation && token.freeze_generation != 0
		   && token.freeze_generation != UINT64_MAX && token.reserved == 0 && *digest_out != 0
		   && cluster_semantic_activation_r11_cutover_snapshot(&after)
		   && memcmp(&before, &after, sizeof(before)) == 0;
}

/* Bound OPEN and FROZEN gates use the ordinary exact snapshot.  The narrow
 * cutover snapshot exists only to admit the pristine, unbound formation-zero
 * gate at the first R11 transition. */
static bool
r11_resource_x_gate_snapshot_exact(ResourceXGateSnapshot *gate)
{
	return gate != NULL
		   && (cluster_pcm_lock_resource_x_gate_snapshot(gate)
			   || cluster_pcm_lock_resource_x_cutover_gate_snapshot_exact(gate));
}

static ClusterSemanticActivationResult
r11_resource_x_frozen_stage(uint64 generation)
{
	uint64 digest;

	return semantic_activation_first_round_live()
				   && r11_resource_x_cutover_digest_exact(
					   generation, CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED, false, &digest)
			   ? CLUSTER_SEMANTIC_ACTIVATION_OK
			   : CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
}

static ClusterSemanticActivationResult
r11_resource_x_readiness(uint64 expected_generation, ClusterSemanticActivationRefusal *refusal)
{
	ResourceXGateSnapshot gate;
	ResourceXWriterPath writer_path;
	ClusterSemanticActivationResult result;
	uint64 r4_generation = 0;

	writer_path = cluster_resource_x_writer_path_snapshot(&r4_generation);
	result = semantic_activation_first_round_live() && expected_generation != 0
					 && expected_generation != UINT64_MAX && writer_path == RESOURCE_X_WRITER_CLOSED
					 && r4_generation == expected_generation
					 && r11_resource_x_gate_snapshot_exact(&gate)
					 && gate.phase == RESOURCE_X_GATE_OPEN && gate.freeze_generation == 0
					 && gate.reserved == 0 && gate.formation != UINT64_MAX
				 ? CLUSTER_SEMANTIC_ACTIVATION_OK
				 : CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	semantic_activation_set_refusal(refusal, result,
									result == CLUSTER_SEMANTIC_ACTIVATION_OK
										? 0
										: CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1,
									expected_generation);
	return result;
}

static ClusterSemanticActivationResult
r11_resource_x_close_source(uint64 generation)
{
	ClusterSemanticR11CutoverSnapshot cutover;
	ResourceXGateSnapshot gate;

	if (generation == 0 || generation == UINT64_MAX
		|| !cluster_semantic_activation_r11_cutover_snapshot(&cutover)
		|| cutover.phase != CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED
		|| cutover.record_generation != generation
		|| cutover.formation_epoch != cluster_epoch_get_current()
		|| !r11_resource_x_gate_snapshot_exact(&gate) || gate.reserved != 0
		|| (gate.phase != RESOURCE_X_GATE_OPEN && gate.phase != RESOURCE_X_GATE_FROZEN))
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	return CLUSTER_SEMANTIC_ACTIVATION_OK;
}

static ClusterSemanticActivationResult
r11_resource_x_logical_zero(uint64 generation, ClusterSemanticZeroProof *proof)
{
	ClusterSemanticR11CutoverSnapshot cutover;
	ResourceXGateSnapshot gate;
	uint64 digest = 0;

	if (proof != NULL)
		memset(proof, 0, sizeof(*proof));
	if (proof == NULL || generation == 0 || generation == UINT64_MAX
		|| !cluster_semantic_activation_r11_cutover_snapshot(&cutover)
		|| cutover.phase != CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED
		|| cutover.record_generation != generation
		|| cutover.formation_epoch != cluster_epoch_get_current())
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	if (!r11_resource_x_cutover_digest_exact(generation, CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED,
											 false, &digest)) {
		if (!r11_resource_x_gate_snapshot_exact(&gate) || gate.reserved != 0
			|| (gate.phase != RESOURCE_X_GATE_OPEN && gate.phase != RESOURCE_X_GATE_FROZEN))
			return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
		return CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO;
	}
	proof->record_generation = generation;
	proof->debt_count = 0;
	proof->sample_digest = digest;
	return CLUSTER_SEMANTIC_ACTIVATION_OK;
}

static ClusterSemanticActivationResult
r11_resource_x_transport_zero(uint64 generation, ClusterSemanticZeroProof *proof)
{
	return r11_resource_x_logical_zero(generation, proof);
}

static ClusterSemanticActivationResult
r11_resource_x_prepare_target(uint64 generation)
{
	return r11_resource_x_frozen_stage(generation);
}

static ClusterSemanticActivationResult
r11_resource_x_apply_target_closed(uint64 generation)
{
	return r11_resource_x_frozen_stage(generation);
}

static ClusterSemanticActivationResult
r11_resource_x_revert_source_closed(uint64 generation)
{
	(void)generation;
	return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
}

static ClusterSemanticActivationResult
r11_resource_x_open_target(uint64 generation)
{
	uint64 digest;

	return semantic_activation_first_round_live()
				   && r11_resource_x_cutover_digest_exact(
					   generation, CLUSTER_SEMANTIC_R11_CUTOVER_DURABLE_OPEN_PENDING_LOCAL, true,
					   &digest)
			   ? CLUSTER_SEMANTIC_ACTIVATION_OK
			   : CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
}

static const ClusterSemanticActivationDescriptor r4_descriptor = {
	.name = "R4_SYNC_CR_V1",
	.feature_bit = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
	.required_hello_caps = CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS,
	.required_active_bits = 0,
	.source_available = true,
	.pre_prepare_readiness = r4_pre_prepare_readiness,
	.close_source_admission = r4_close_source_admission,
	.source_logical_debt_zero = r4_source_logical_debt_zero,
	.source_transport_zero = r4_source_transport_zero,
	.prepare_target = r4_prepare_target,
	.apply_target_closed = r4_apply_target_closed,
	.revert_source_closed = r4_stage_fail_closed,
	.open_target_admission = r4_open_target_admission,
};

static const ClusterSemanticActivationDescriptor r11_resource_x_descriptor = {
	.name = "R11_RESOURCE_X_D5_CUTOVER_V1",
	.feature_bit = CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1,
	.required_hello_caps
	= PGRAC_IC_HELLO_CAP_SEMANTIC_ACTIVATION_V1 | PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1,
	.required_active_bits = 0,
	.source_available = CLUSTER_SEMANTIC_R11_RESOURCE_X_SOURCE_AVAILABLE,
	.pre_prepare_readiness = r11_resource_x_readiness,
	.close_source_admission = r11_resource_x_close_source,
	.source_logical_debt_zero = r11_resource_x_logical_zero,
	.source_transport_zero = r11_resource_x_transport_zero,
	.prepare_target = r11_resource_x_prepare_target,
	.apply_target_closed = r11_resource_x_apply_target_closed,
	.revert_source_closed = r11_resource_x_revert_source_closed,
	.open_target_admission = r11_resource_x_open_target,
};

StaticAssertDecl((CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				  & CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
					 == 0,
				 "R11 Resource-X cutover feature bit must be unique");
StaticAssertDecl(PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1 == UINT32_C(0x00020000),
				 "R11 Resource-X cutover must retain the R10 capability value");

/* Immutable after postmaster module registration.  R4 occupies bit zero in
 * every build; later feature modules register their compile-time descriptor
 * during the same shared-memory registration window. */
static const ClusterSemanticActivationDescriptor *SemanticActivationDescriptors[64] = {
	[0] = &r4_descriptor,
	[10] = &r11_resource_x_descriptor,
};

/* One durable R4 round may add exactly one compiled feature.  R4 itself is
 * the initial 0->bit0 round and remains present as the carrier for every
 * later round.  The descriptor and its HELLO requirements are derived from
 * the immutable registry; the helper owns no activation state. */
static bool
semantic_activation_round_descriptor(uint64 source_feature_bitmap, uint64 target_feature_bitmap,
									 uint64 rollback_feature_bitmap,
									 const ClusterSemanticActivationDescriptor **descriptor_out,
									 uint32 *required_caps_out)
{
	const ClusterSemanticActivationDescriptor *descriptor;
	uint64 added;
	uint64 compiled;

	if (descriptor_out == NULL || required_caps_out == NULL)
		return false;
	*descriptor_out = NULL;
	*required_caps_out = 0;
	compiled = cluster_semantic_activation_compiled_feature_bitmap();
	if (rollback_feature_bitmap != 0 || (source_feature_bitmap & ~compiled) != 0
		|| (target_feature_bitmap & ~compiled) != 0
		|| (target_feature_bitmap & source_feature_bitmap) != source_feature_bitmap)
		return false;
	added = target_feature_bitmap & ~source_feature_bitmap;
	if (added == 0 || (added & (added - 1)) != 0)
		return false;
	if (added != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		&& (source_feature_bitmap & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) == 0)
		return false;
	descriptor = cluster_semantic_activation_descriptor(added);
	if (descriptor == NULL || descriptor->feature_bit != added
		|| (descriptor->required_active_bits & source_feature_bitmap)
			   != descriptor->required_active_bits)
		return false;
	*descriptor_out = descriptor;
	*required_caps_out
		= CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS | descriptor->required_hello_caps;
	return true;
}

/* The RF bit22 round has its own frozen non-registry carrier.  Preserve that
 * contract byte-for-byte; ordinary semantic-activation rounds derive their
 * exact capability set from the one feature added by the compiled registry. */
static bool
semantic_activation_ack_round_required_caps(uint64 source_feature_bitmap,
											uint64 target_feature_bitmap,
											uint64 rollback_feature_bitmap,
											uint32 *required_caps_out)
{
	const ClusterSemanticActivationDescriptor *descriptor;

	if (required_caps_out == NULL)
		return false;
	*required_caps_out = 0;
	if ((target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1) != 0) {
		*required_caps_out = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS;
		return true;
	}
	return semantic_activation_round_descriptor(source_feature_bitmap, target_feature_bitmap,
												rollback_feature_bitmap, &descriptor,
												required_caps_out);
}

/*
 * RF-ROOT P7 (contract): bit22 cutover round — member-side OPEN_APPLIED
 * stage.  The member applies the bit22 latch (one-shot, monotonic; the
 * census self-check is inside the latch apply, so a KNOWN-DEFERRED
 * regression turns the round RED).  Round-parameterized: the member set
 * comes from the ACK table, the round identity from transition_epoch +
 * record_generation, and the round is identified as the bit22 cutover by
 * the bit22 target bit.  Idempotent: a member that already observed
 * itself simply re-ACKs (the latch is monotonic, replay is safe).
 */
static bool
semantic_activation_ack_member_open_applied_image_current(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self)
{
	return semantic_activation_ack_member_bit22_stage_image_current(
		image, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED, out_self);
}

/* RF-ROOT P9 verification (implementation): stage-parameterized bit22 member image
 * check — the cutover round's COMMIT_APPLIED and OPEN_APPLIED member
 * stages share the same shape (bit22 target, parameterized member set). */
static bool
semantic_activation_ack_member_bit22_stage_image_current(
	const ClusterSemanticActivationAckTableV1 *image, uint32 stage,
	SemanticActivationAckTuple *out_self)
{
	SemanticActivationAckTuple self;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	if (image == NULL || out_self == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || image->stage != stage
		|| image->coordinator_node == (uint32)cluster_node_id || image->round_nonce == 0
		|| image->record_generation == 0
		|| (image->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| (image->flags
			& ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != 0
		|| (image->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| image->expected_members_lo == 0
		|| image->expected_members_hi != 0 /* members < 64 (2-node t243) */
		|| (image->observed_members_lo & ~image->expected_members_lo) != 0
		|| image->observed_members_hi != 0
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return false;
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != image->expected_members_lo
		|| current_members_hi != image->expected_members_hi
		|| current_epoch != image->transition_epoch
		|| current_coordinator_node != (int32)image->coordinator_node)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_expected_image_current(
			image, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, image->record_generation, &self)
		|| !semantic_activation_ack_matches(&image->expected[cluster_node_id], &self))
		return false;
	*out_self = self;
	return true;
}

static bool
semantic_activation_ack_lmon_finish_member_open_applied(
	const ClusterSemanticActivationAckTableV1 *before, bool latch_applied)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	uint64 self_bit;
	bool all_observed;

	/* Fail-closed: a refused latch apply (round invalid / census RED
	 * regression) leaves the member un-observed — the round never reaches
	 * COMPLETE and the coordinator's deadline fails the cutover. */
	if (!latch_applied)
		return true;
	if (!semantic_activation_ack_member_open_applied_image_current(before, &self)
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_member_open_applied_image_current(&after, &self))
		return true;

	self_bit = UINT64_C(1) << cluster_node_id;
	if ((after.observed_members_lo & self_bit) != 0)
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = after.stage;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request, cluster_node_id,
															 &self))
		return true;

	next = after;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	all_observed = next.observed_members_lo == next.expected_members_lo;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	if (all_observed)
		next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	semantic_activation_ack_local_pending_send = pending;
	semantic_activation_ack_lmon_send_pending();
	return true;
}

static bool
semantic_activation_ack_lmon_progress_member_open_applied(
	const ClusterSemanticActivationAckTableV1 *before)
{
	SemanticActivationAckTuple self;
	uint64 self_bit;
	bool latch_applied;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		return false;
	if (cluster_node_id == (int32)before->coordinator_node)
		return false; /* the coordinator drives, it does not apply */
	if (!semantic_activation_ack_member_open_applied_image_current(before, &self))
		return true; /* image not current: retry on the next tick */
	self_bit = UINT64_C(1) << cluster_node_id;
	if ((before->observed_members_lo & self_bit) != 0)
		return true; /* idempotent: this member already applied */

	latch_applied
		= cluster_r4_bit22_cutover_latch_apply(before->transition_epoch, before->record_generation);
	return semantic_activation_ack_lmon_finish_member_open_applied(before, latch_applied);
}

/*
 * semantic_activation_ack_lmon_progress_member_barrier_bit22 -- RF-ROOT
 * P9 verification (verified implementation): member side of the bit22 cutover
 * round's source-close BARRIER.  The member freezes its own wal-state
 * writers for the round, waits for in-flight writers to drain (bounded),
 * then ACKs.  A failed freeze / drain leaves the member un-observed — the
 * BARRIER never completes and the round fails closed.
 */
static bool
semantic_activation_ack_lmon_progress_member_barrier_bit22(
	const ClusterSemanticActivationAckTableV1 *before)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	uint64 self_bit;
	bool all_observed;
	int i;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
		return false;
	if (cluster_node_id == (int32)before->coordinator_node)
		return false;
	if (!semantic_activation_ack_member_bit22_stage_image_current(
			before, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER, &self))
		return true;
	self_bit = UINT64_C(1) << cluster_node_id;
	if ((before->observed_members_lo & self_bit) != 0)
		return true; /* idempotent */

	/* Freeze the local source for this exact round, then drain in-flight
	 * writers (bounded). */
	if (!cluster_r4_bit22_source_close_begin(before->transition_epoch, before->record_generation))
		return true; /* fail-closed: retry on the next tick */
	for (i = 0; i < 1000; i++) {
		if (pg_atomic_read_u32(&SemanticActivationBit22SourceClose->writer_count) == 0)
			break;
		pg_usleep(5000L); /* 5 ms; up to ~5 s */
	}
	if (pg_atomic_read_u32(&SemanticActivationBit22SourceClose->writer_count) != 0)
		return true; /* writers still draining: retry */

	/* RF-ROOT P9 verification (cold-formation): this member's source is now
	 * frozen — publish the closed-source snapshot (transition_closed=1 at
	 * the round generation), exactly like the coordinator does at BARRIER
	 * COMPLETE.  The later-stage bit22 accepts (PREPARED/COMMIT_APPLIED/
	 * OPEN_APPLIED) bind their generation to this snapshot on the MEMBER
	 * side; without the member-side publish their snapshot gen stays 0 and
	 * every later-stage request is rejected. */
	{
		SemanticActivationAdmissionSnapshot snap;

		if (!semantic_activation_snapshot(&snap)
			|| !semantic_activation_lmon_publish_gate(&snap, before->source_feature_bitmap,
													  before->record_generation,
													  before->transition_epoch, true))
			return true;
	}

	if (!semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_member_bit22_stage_image_current(
			&after, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER, &self))
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = after.stage;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request, cluster_node_id,
															 &self))
		return true;

	next = after;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	all_observed = next.observed_members_lo == next.expected_members_lo;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	if (all_observed)
		next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	semantic_activation_ack_local_pending_send = pending;
	semantic_activation_ack_lmon_send_pending();
	return true;
}

/*
 * semantic_activation_ack_lmon_progress_member_commit_applied_bit22 --
 * RF-ROOT P9 verification (verified implementation): member side of the bit22
 * cutover round's COMMIT_APPLIED stage.  The member re-verifies the
 * now-ACTIVE canonical root bound to this exact round (full canonical
 * validation via bootstrap_validate_active_round against the seam round)
 * and ACKs.  A failed verification leaves the member un-observed — the
 * stage never completes and the round fails closed.
 */
static bool
semantic_activation_ack_lmon_progress_member_commit_applied_bit22(
	const ClusterSemanticActivationAckTableV1 *before)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	ClusterControlRootResult root_result;
	uint64 self_bit;
	bool all_observed;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
		return false;
	if (cluster_node_id == (int32)before->coordinator_node)
		return false; /* the coordinator drives, it does not apply */
	if (!semantic_activation_ack_member_bit22_stage_image_current(
			before, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED, &self)) {
		ereport(LOG, (errmsg("bit22 cutover (node %d): COMMIT_APPLIED stage image "
							 "not current (stage=%u flags=0x%x gen=%llu observed=%llx) "
							 "— retrying",
							 cluster_node_id, (unsigned)before->stage, (unsigned)before->flags,
							 (unsigned long long)before->record_generation,
							 (unsigned long long)before->observed_members_lo)));
		return true; /* image not current: retry on the next tick */
	}
	self_bit = UINT64_C(1) << cluster_node_id;
	if ((before->observed_members_lo & self_bit) != 0)
		return true; /* idempotent: this member already applied */

	/* The ACTIVE canonical root must be bound to this exact round.  The
	 * seam (full round + sha) is coordinator-ONLY shmem — other NODES
	 * cannot see it — so the member binds the root to the round identity
	 * it holds (epoch / prepare-generation / bitmaps) plus the non-zero
	 * round sha the coordinator wrote under the create/activate proofs. */
	root_result = cluster_control_root_bootstrap_validate_active_round_fields(
		before->transition_epoch, before->record_generation - 1, before->source_feature_bitmap,
		before->target_feature_bitmap);
	if (root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		ereport(LOG, (errmsg("bit22 cutover (node %d): ACTIVE root field binding "
							 "refused (result %d, gen %llu) — no ACK until the "
							 "root verifies",
							 cluster_node_id, (int)root_result,
							 (unsigned long long)before->record_generation)));
		return true; /* fail-closed: no ACK until the root verifies */
	}

	if (!semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_member_bit22_stage_image_current(
			&after, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED, &self))
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = after.stage;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request, cluster_node_id,
															 &self))
		return true;

	next = after;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	all_observed = next.observed_members_lo == next.expected_members_lo;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	if (all_observed)
		next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	semantic_activation_ack_local_pending_send = pending;
	semantic_activation_ack_lmon_send_pending();
	return true;
}

static bool
semantic_activation_ack_lmon_progress_member_commit_applied(
	const ClusterSemanticActivationAckTableV1 *before)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationReadCompletion completion;
	ClusterSemanticActivationRecord commit;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	SemanticActivationAckTuple self;
	const ClusterSemanticActivationDescriptor *round_descriptor;
	ClusterSemanticActivationResult result;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 callback_generation;
	uint64 request_seq;
	uint64 self_bit;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;
	bool all_observed;
	int node;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
		return false;
	/* The approved happy path is the exact four-member formation.  Any
	 * mismatch retains closed admission and consumes no legacy sync path. */
	if (cluster_node_id <= 0 || cluster_node_id >= 4 || before->coordinator_node != UINT32_C(0)
		|| before->expected_members_lo != UINT64_C(0x0f) || before->expected_members_hi != 0
		|| before->round_nonce == 0 || before->record_generation == 0
		|| !semantic_activation_round_descriptor(
			before->source_feature_bitmap, before->target_feature_bitmap,
			before->rollback_feature_bitmap, &round_descriptor, &required_caps)
		|| before->capability_sample_digest == 0
		|| (before->flags
			& ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != 0
		|| (before->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| (before->observed_members_lo & ~before->expected_members_lo) != 0
		|| before->observed_members_hi != 0
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return true;

	all_observed = before->observed_members_lo == before->expected_members_lo;
	if (all_observed != ((before->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) != 0))
		return true;
	callback_generation = before->record_generation;
	if (round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) {
		if (callback_generation <= 1)
			return true;
		callback_generation--;
	}
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = node < 4;
		bool observed
			= node < 64 ? (before->observed_members_lo & (UINT64_C(1) << node)) != 0 : false;

		if (!member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&before->expected[node],
													sizeof(before->expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&before->observed[node],
													   sizeof(before->observed[node])))
				return true;
			continue;
		}
		if (observed) {
			if (!semantic_activation_ack_matches(&before->observed[node], &before->expected[node]))
				return true;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&before->observed[node],
													   sizeof(before->observed[node])))
			return true;
	}

	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != before->expected_members_lo
		|| current_members_hi != before->expected_members_hi
		|| current_epoch != before->transition_epoch
		|| current_coordinator_node != (int32)before->coordinator_node
		|| !semantic_activation_snapshot(&snapshot) || !snapshot.transition_closed
		|| snapshot.active_bits != before->source_feature_bitmap
		|| snapshot.formation_epoch != before->transition_epoch)
		return true;
	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_expected_image_current(
			before, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, before->record_generation, &self)
		|| !semantic_activation_ack_matches(&before->expected[cluster_node_id], &self))
		return true;

	self_bit = UINT64_C(1) << cluster_node_id;
	if ((before->observed_members_lo & self_bit) != 0)
		return snapshot.record_generation == before->record_generation
			   && semantic_activation_ack_matches(&before->observed[cluster_node_id], &self);
	if (snapshot.record_generation == before->record_generation) {
		if (semantic_activation_lmon_record_read_seq != 0)
			return true;
		result = round_descriptor->apply_target_closed(callback_generation);
		return semantic_activation_ack_lmon_finish_member_prepared(before, result);
	}
	if (snapshot.record_generation == UINT64_MAX
		|| snapshot.record_generation + 1 != before->record_generation)
		return true;

	if (semantic_activation_lmon_record_read_seq == 0) {
		if (semantic_activation_record_read_mailbox_submit(&request_seq))
			semantic_activation_lmon_record_read_seq = request_seq;
		return true;
	}
	if (!semantic_activation_record_read_mailbox_poll_completion(
			semantic_activation_lmon_record_read_seq, &completion))
		return true;
	semantic_activation_lmon_record_read_seq = 0;
	if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK || completion.implicit_open
		|| !cluster_semantic_activation_record_decode(completion.selected_bytes, &commit, NULL)
		|| commit.phase != CLUSTER_SEMANTIC_PHASE_COMMIT
		|| commit.record_generation != before->record_generation
		|| commit.transition_epoch != before->transition_epoch
		|| commit.coordinator_node != before->coordinator_node
		|| commit.coordinator_incarnation
			   != before->expected[before->coordinator_node].admitted_incarnation
		|| commit.admitted_members_lo != before->expected_members_lo
		|| commit.admitted_members_hi != before->expected_members_hi
		|| commit.source_feature_bitmap != before->source_feature_bitmap
		|| commit.target_feature_bitmap != before->target_feature_bitmap
		|| commit.rollback_feature_bitmap != before->rollback_feature_bitmap
		|| commit.capability_sample_digest != before->capability_sample_digest
		|| !semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != before->expected_members_lo
		|| current_members_hi != before->expected_members_hi
		|| current_epoch != before->transition_epoch
		|| current_coordinator_node != (int32)before->coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_expected_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_lmon_publish_gate(&current_snapshot, commit.source_feature_bitmap,
												  commit.record_generation, commit.transition_epoch,
												  true))
		return true;

	result = round_descriptor->apply_target_closed(callback_generation);
	return semantic_activation_ack_lmon_finish_member_prepared(&after, result);
}

/* A descriptor-backed round opens only after this member has read the exact
 * majority-durable OPEN record and its exact full-member OPEN_APPLIED table
 * is complete.  Reading OPEN publishes only this member's observation; the
 * descriptor and target-only gate remain closed until all observations have
 * converged locally. */
static bool
semantic_activation_ack_lmon_progress_member_open_applied_round(
	const ClusterSemanticActivationAckTableV1 *before)
{
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	ClusterSemanticActivationReadCompletion completion;
	ClusterSemanticActivationRecord open_record;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	const ClusterSemanticActivationDescriptor *round_descriptor;
	ClusterSemanticActivationResult result;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 callback_generation;
	uint64 request_seq;
	uint64 self_bit;
	uint32 local_capability_word;
	uint32 required_caps;
	int32 current_coordinator_node;
	bool all_observed;
	bool post_open;
	int node;

	if (before == NULL || before->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		return false;
	if (cluster_node_id <= 0 || cluster_node_id >= 4 || before->coordinator_node != UINT32_C(0)
		|| before->expected_members_lo != UINT64_C(0x0f) || before->expected_members_hi != 0
		|| before->round_nonce == 0 || before->record_generation == 0
		|| !semantic_activation_round_descriptor(
			before->source_feature_bitmap, before->target_feature_bitmap,
			before->rollback_feature_bitmap, &round_descriptor, &required_caps)
		|| before->capability_sample_digest == 0
		|| (before->flags
			& ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != 0
		|| (before->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| (before->observed_members_lo & ~before->expected_members_lo) != 0
		|| before->observed_members_hi != 0
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return true;

	all_observed = before->observed_members_lo == before->expected_members_lo;
	if (all_observed != ((before->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) != 0))
		return true;
	callback_generation = before->record_generation;
	if (round_descriptor->feature_bit == CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) {
		if (callback_generation <= 2)
			return true;
		callback_generation -= 2;
	}
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool member = node < 4;
		bool observed
			= node < 64 ? (before->observed_members_lo & (UINT64_C(1) << node)) != 0 : false;

		if (!member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&before->expected[node],
													sizeof(before->expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&before->observed[node],
													   sizeof(before->observed[node])))
				return true;
			continue;
		}
		if (observed) {
			if (!semantic_activation_ack_matches(&before->observed[node], &before->expected[node]))
				return true;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&before->observed[node],
													   sizeof(before->observed[node])))
			return true;
	}

	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != before->expected_members_lo
		|| current_members_hi != before->expected_members_hi
		|| current_epoch != before->transition_epoch
		|| current_coordinator_node != (int32)before->coordinator_node
		|| !semantic_activation_snapshot(&snapshot))
		return true;
	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_expected_image_current(
			before, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, before->record_generation, &self)
		|| !semantic_activation_ack_matches(&before->expected[cluster_node_id], &self))
		return true;

	self_bit = UINT64_C(1) << cluster_node_id;
	post_open = !snapshot.transition_closed && snapshot.active_bits == before->target_feature_bitmap
				&& snapshot.record_generation == before->record_generation
				&& snapshot.formation_epoch == before->transition_epoch;
	if (post_open)
		return all_observed && (before->observed_members_lo & self_bit) != 0
			   && semantic_activation_ack_matches(&before->observed[cluster_node_id], &self);
	if (!snapshot.transition_closed || snapshot.active_bits != before->source_feature_bitmap
		|| snapshot.record_generation == UINT64_MAX
		|| snapshot.record_generation + 1 != before->record_generation
		|| snapshot.formation_epoch != before->transition_epoch)
		return true;

	if ((before->observed_members_lo & self_bit) == 0) {
		if (semantic_activation_lmon_record_read_seq == 0) {
			if (semantic_activation_record_read_mailbox_submit(&request_seq))
				semantic_activation_lmon_record_read_seq = request_seq;
			return true;
		}
		if (!semantic_activation_record_read_mailbox_poll_completion(
				semantic_activation_lmon_record_read_seq, &completion))
			return true;
		semantic_activation_lmon_record_read_seq = 0;
		if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK || completion.implicit_open
			|| !cluster_semantic_activation_record_decode(completion.selected_bytes, &open_record,
														  NULL)
			|| open_record.phase != CLUSTER_SEMANTIC_PHASE_OPEN
			|| open_record.record_generation != before->record_generation
			|| open_record.transition_epoch != before->transition_epoch
			|| open_record.coordinator_node != before->coordinator_node
			|| open_record.coordinator_incarnation
				   != before->expected[before->coordinator_node].admitted_incarnation
			|| open_record.admitted_members_lo != before->expected_members_lo
			|| open_record.admitted_members_hi != before->expected_members_hi
			|| open_record.source_feature_bitmap != before->source_feature_bitmap
			|| open_record.target_feature_bitmap != before->target_feature_bitmap
			|| open_record.rollback_feature_bitmap != before->rollback_feature_bitmap
			|| open_record.capability_sample_digest != before->capability_sample_digest
			|| !semantic_activation_snapshot(&current_snapshot)
			|| current_snapshot.seq != snapshot.seq
			|| current_snapshot.active_bits != snapshot.active_bits
			|| current_snapshot.record_generation != snapshot.record_generation
			|| current_snapshot.formation_epoch != snapshot.formation_epoch
			|| current_snapshot.transition_closed != snapshot.transition_closed
			|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
														  &current_members_hi, &current_epoch,
														  &current_coordinator_node)
			|| current_members_lo != before->expected_members_lo
			|| current_members_hi != before->expected_members_hi
			|| current_epoch != before->transition_epoch
			|| current_coordinator_node != (int32)before->coordinator_node
			|| cluster_ic_local_capability_word() != local_capability_word
			|| !semantic_activation_ack_table_snapshot(&after)
			|| memcmp(before, &after, sizeof(after)) != 0
			|| !semantic_activation_ack_expected_image_current(
				&after, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return true;

		memset(&request, 0, sizeof(request));
		request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
		request.stage = after.stage;
		request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
		request.coordinator_node = after.coordinator_node;
		request.member_node = (uint32)cluster_node_id;
		request.transition_epoch = after.transition_epoch;
		request.record_generation = after.record_generation;
		request.round_nonce = after.round_nonce;
		request.source_feature_bitmap = after.source_feature_bitmap;
		request.target_feature_bitmap = after.target_feature_bitmap;
		request.rollback_feature_bitmap = after.rollback_feature_bitmap;
		request.admitted_members_lo = after.expected_members_lo;
		request.admitted_members_hi = after.expected_members_hi;
		request.capability_sample_digest = after.capability_sample_digest;
		memset(&pending, 0, sizeof(pending));
		if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request,
																 cluster_node_id, &self))
			return true;

		next = after;
		next.observed_members_lo |= self_bit;
		next.observed[cluster_node_id] = self;
		all_observed = next.observed_members_lo == next.expected_members_lo;
		next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
		if (all_observed)
			next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
		if (!semantic_activation_ack_table_publish(&next))
			return true;
		semantic_activation_ack_local_pending_send = pending;
		semantic_activation_ack_lmon_send_pending();
		return true;
	}

	if (!all_observed || semantic_activation_lmon_record_read_seq != 0
		|| !semantic_activation_ack_complete_image_current(
			before, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0)
		return true;

	result = round_descriptor->open_target_admission(callback_generation);
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK || !semantic_activation_snapshot(&current_snapshot)
		|| current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != before->expected_members_lo
		|| current_members_hi != before->expected_members_hi
		|| current_epoch != before->transition_epoch
		|| current_coordinator_node != (int32)before->coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(before, &after, sizeof(after)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_lmon_publish_gate(&current_snapshot, before->target_feature_bitmap,
												  before->record_generation,
												  before->transition_epoch, false))
		return true;
	return true;
}

/*
 * RF-ROOT P7 (contract): round-parameterized PREPARED image check for the
 * bit22 cutover round — mirrors member_open_applied_image_current with
 * stage PREPARED (member set from the ACK table; no four-member hardcoding).
 */
static bool
semantic_activation_ack_member_prepared_image_current_bit22(
	const ClusterSemanticActivationAckTableV1 *image, SemanticActivationAckTuple *out_self)
{
	SemanticActivationAckTuple self;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	if (image == NULL || out_self == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES
		|| image->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| image->coordinator_node == (uint32)cluster_node_id || image->round_nonce == 0
		|| image->record_generation == 0
		|| (image->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| (image->flags
			& ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != 0
		|| (image->flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| image->expected_members_lo == 0 || image->expected_members_hi != 0
		|| (image->observed_members_lo & ~image->expected_members_lo) != 0
		|| image->observed_members_hi != 0
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return false;
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != image->expected_members_lo
		|| current_members_hi != image->expected_members_hi
		|| current_epoch != image->transition_epoch
		|| current_coordinator_node != (int32)image->coordinator_node)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_expected_image_current(
			image, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, image->record_generation, &self)
		|| !semantic_activation_ack_matches(&image->expected[cluster_node_id], &self))
		return false;
	*out_self = self;
	return true;
}

static bool
semantic_activation_ack_lmon_member_pgrd_ready(
	const ClusterSemanticActivationAckTableV1 *expected_table)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterUndoRootDescriptorReadCompletion completion;
	ClusterUndoSmgrRootMirrorState mirror_state;
	SemanticActivationAckTuple self;
	uint8 mirror[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 published[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	char root_directory[MAXPGPATH];

	if (expected_table == NULL
		|| !semantic_activation_ack_member_prepared_image_current(expected_table, &self))
		return false;
	if (semantic_activation_initial_clean_pgrd_mirror(published))
		return true;

	if (semantic_activation_lmon_member_pgrd_read_request_seq == 0) {
		if (!semantic_activation_member_pgrd_read_mailbox_submit(
				expected_table, &semantic_activation_lmon_member_pgrd_read_request_seq))
			return false;
		return false;
	}
	memset(&completion, 0, sizeof(completion));
	if (!semantic_activation_undo_root_descriptor_read_mailbox_poll_completion(
			semantic_activation_lmon_member_pgrd_read_request_seq, &completion)
		|| completion.state != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| !semantic_activation_lmon_shared_pgrd_root_directory(root_directory))
		return false;

	mirror_state = cluster_undo_smgr_root_descriptor_read_candidate(root_directory, mirror);
	if (mirror_state != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
		|| memcmp(mirror, completion.selected_bytes, sizeof(mirror)) != 0
		|| !semantic_activation_ack_table_snapshot(&current)
		|| memcmp(expected_table, &current, sizeof(current)) != 0
		|| !semantic_activation_ack_member_prepared_image_current(&current, &self)
		|| !semantic_activation_pgrd_snapshot_publish(completion.selected_bytes)
		|| !semantic_activation_initial_clean_pgrd_mirror(published)
		|| memcmp(published, completion.selected_bytes, sizeof(published)) != 0
		|| !semantic_activation_ack_table_snapshot(&current)
		|| memcmp(expected_table, &current, sizeof(current)) != 0
		|| !semantic_activation_ack_member_prepared_image_current(&current, &self)) {
		semantic_activation_pgrd_snapshot_clear();
		return false;
	}

	semantic_activation_lmon_member_pgrd_read_request_seq = 0;
	return true;
}

static bool
semantic_activation_ack_lmon_progress_member_barrier(void)
{
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAckPendingSend pending;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationReadCompletion completion;
	ClusterSemanticActivationRecord prepare;
	ClusterSemanticActivationAckWireV1 request;
	ClusterSemanticZeroProof proof;
	ClusterSemanticActivationResult result;
	const ClusterSemanticActivationDescriptor *round_descriptor = NULL;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 request_seq;
	uint64 self_bit;
	uint32 local_capability_word;
	uint32 required_caps = 0;
	int32 current_coordinator_node;
	bool all_observed;
	int node;

	if (!semantic_activation_ack_table_snapshot(&before))
		return false;
	if (cluster_node_id == (int32)before.coordinator_node)
		return false;
	/* RF-ROOT P9 verification (implementation): bit22 cutover round member BARRIER —
	 * freeze the local wal-state source and ACK. */
	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		&& (before.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   != 0)
		return semantic_activation_ack_lmon_progress_member_barrier_bit22(&before);
	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED) {
		/* RF-ROOT P9 verification (implementation): the bit22 cutover round's member
		 * COMMIT_APPLIED verifies the ACTIVE root (no four-member R4
		 * shape). */
		if ((before.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			!= 0)
			return semantic_activation_ack_lmon_progress_member_commit_applied_bit22(&before);
		return semantic_activation_ack_lmon_progress_member_commit_applied(&before);
	}
	if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		&& before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		&& before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		return false;
	if ((before.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
		!= 0) {
		round_descriptor = &r4_descriptor;
		required_caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS;
	} else if (!semantic_activation_round_descriptor(
				   before.source_feature_bitmap, before.target_feature_bitmap,
				   before.rollback_feature_bitmap, &round_descriptor, &required_caps))
		return true;
	/* RF-ROOT P7 (contract): bit22 cutover round — the member applies the
	 * bit22 latch at OPEN_APPLIED (one-shot, monotonic). */
	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED) {
		if ((before.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			!= 0)
			return semantic_activation_ack_lmon_progress_member_open_applied(&before);
		return semantic_activation_ack_lmon_progress_member_open_applied_round(&before);
	}
	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED) {
		if (!semantic_activation_ack_member_prepared_image_current(&before, &self))
			return true;
		if (round_descriptor == &r4_descriptor && before.source_feature_bitmap == 0
			&& before.target_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
			&& before.rollback_feature_bitmap == 0
			&& !semantic_activation_ack_lmon_member_pgrd_ready(&before))
			return true;
		self_bit = UINT64_C(1) << cluster_node_id;
		if ((before.observed_members_lo & self_bit) != 0)
			return true;
		/* RF-ROOT P7 (contract): the bit22 cutover round has no member
		 * PREPARED action — no-op OK; R4 keeps its cr-sync callback. */
		if ((before.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			!= 0)
			result = bit22_stage_ok(before.record_generation);
		else
			result = round_descriptor->prepare_target(before.record_generation);
		return semantic_activation_ack_lmon_finish_member_prepared(&before, result);
	}
	if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
		return false;

	/* The approved Stage 8 path is the exact four-member formation.  Once a
	 * member has retained its BARRIER request, any mismatch stays closed and
	 * must not fall through to the legacy majority-zero reader. */
	if (cluster_node_id <= 0 || cluster_node_id >= 4 || before.coordinator_node != UINT32_C(0)
		|| before.expected_members_lo != UINT64_C(0x0f) || before.expected_members_hi != 0
		|| before.round_nonce == 0 || before.record_generation == 0
		|| before.capability_sample_digest == 0
		|| (before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
		|| (before.flags
			& ~(CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
			   != 0
		|| (before.observed_members_lo & ~before.expected_members_lo) != 0
		|| before.observed_members_hi != 0)
		return true;

	all_observed = before.observed_members_lo == before.expected_members_lo;
	if (all_observed != ((before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) != 0))
		return true;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool expected_member = node < 4;
		bool observed_member
			= node < 64 ? (before.observed_members_lo & (UINT64_C(1) << node)) != 0
						: (before.observed_members_hi & (UINT64_C(1) << (node - 64))) != 0;

		if (!expected_member) {
			if (!semantic_activation_bytes_are_zero((const uint8 *)&before.expected[node],
													sizeof(before.expected[node]))
				|| !semantic_activation_bytes_are_zero((const uint8 *)&before.observed[node],
													   sizeof(before.observed[node])))
				return true;
			continue;
		}
		if (observed_member) {
			if (!semantic_activation_ack_matches(&before.observed[node], &before.expected[node]))
				return true;
		} else if (!semantic_activation_bytes_are_zero((const uint8 *)&before.observed[node],
													   sizeof(before.observed[node])))
			return true;
	}

	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node)
		|| current_members_lo != before.expected_members_lo
		|| current_members_hi != before.expected_members_hi
		|| current_epoch != before.transition_epoch
		|| current_coordinator_node != (int32)before.coordinator_node)
		return true;
	local_capability_word = cluster_ic_local_capability_word();
	if ((local_capability_word & required_caps) != required_caps
		|| !semantic_activation_ack_expected_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, before.record_generation, &self)
		|| !semantic_activation_ack_matches(&before.expected[cluster_node_id], &self))
		return true;
	self_bit = UINT64_C(1) << cluster_node_id;
	if ((before.observed_members_lo & self_bit) != 0)
		return semantic_activation_ack_matches(&before.observed[cluster_node_id], &self);

	if (semantic_activation_lmon_record_read_seq == 0) {
		if (semantic_activation_record_read_mailbox_submit(&request_seq))
			semantic_activation_lmon_record_read_seq = request_seq;
		return true;
	}
	if (!semantic_activation_record_read_mailbox_poll_completion(
			semantic_activation_lmon_record_read_seq, &completion))
		return true;
	semantic_activation_lmon_record_read_seq = 0;
	if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK || completion.implicit_open
		|| !cluster_semantic_activation_record_decode(completion.selected_bytes, &prepare, NULL)
		|| prepare.phase != CLUSTER_SEMANTIC_PHASE_PREPARE
		|| prepare.record_generation != before.record_generation
		|| prepare.transition_epoch != before.transition_epoch
		|| prepare.coordinator_node != before.coordinator_node
		|| prepare.coordinator_incarnation
			   != before.expected[before.coordinator_node].admitted_incarnation
		|| prepare.admitted_members_lo != before.expected_members_lo
		|| prepare.admitted_members_hi != before.expected_members_hi
		|| prepare.source_feature_bitmap != before.source_feature_bitmap
		|| prepare.target_feature_bitmap != before.target_feature_bitmap
		|| prepare.rollback_feature_bitmap != before.rollback_feature_bitmap
		|| prepare.capability_sample_digest != before.capability_sample_digest
		|| !semantic_activation_snapshot(&snapshot)
		|| snapshot.formation_epoch != before.transition_epoch
		|| snapshot.active_bits != before.source_feature_bitmap)
		return true;
	if (snapshot.transition_closed) {
		if (snapshot.record_generation != before.record_generation)
			return true;
	} else {
		if (snapshot.record_generation == UINT64_MAX
			|| snapshot.record_generation + 1 != before.record_generation
			|| !semantic_activation_lmon_publish_gate(&snapshot, before.source_feature_bitmap,
													  before.record_generation,
													  before.transition_epoch, true))
			return true;
	}

	result = round_descriptor->close_source_admission(before.record_generation);
	if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO)
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK)
		return true;
	result = round_descriptor->source_logical_debt_zero(before.record_generation, &proof);
	if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO)
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| proof.record_generation != before.record_generation || proof.debt_count != 0)
		return true;
	result = round_descriptor->source_transport_zero(before.record_generation, &proof);
	if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO
		|| result == CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO)
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| proof.record_generation != before.record_generation || proof.debt_count != 0)
		return true;

	if (!semantic_activation_snapshot(&snapshot) || !snapshot.transition_closed
		|| snapshot.active_bits != before.source_feature_bitmap
		|| snapshot.record_generation != before.record_generation
		|| snapshot.formation_epoch != before.transition_epoch
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != before.expected_members_lo
		|| current_members_hi != before.expected_members_hi
		|| current_epoch != before.transition_epoch
		|| current_coordinator_node != (int32)before.coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_expected_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, after.record_generation, &self)
		|| !semantic_activation_ack_matches(&after.expected[cluster_node_id], &self)
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0
		|| semantic_activation_ack_local_pending_send.pending_members_hi != 0
		|| semantic_activation_ack_local_pending_send.invalidated)
		return true;

	memset(&request, 0, sizeof(request));
	request.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	request.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
	request.coordinator_node = after.coordinator_node;
	request.member_node = (uint32)cluster_node_id;
	request.transition_epoch = after.transition_epoch;
	request.record_generation = after.record_generation;
	request.round_nonce = after.round_nonce;
	request.source_feature_bitmap = after.source_feature_bitmap;
	request.target_feature_bitmap = after.target_feature_bitmap;
	request.rollback_feature_bitmap = after.rollback_feature_bitmap;
	request.admitted_members_lo = after.expected_members_lo;
	request.admitted_members_hi = after.expected_members_hi;
	request.capability_sample_digest = after.capability_sample_digest;
	memset(&pending, 0, sizeof(pending));
	if (!semantic_activation_ack_pending_send_begin_positive(&pending, &request, cluster_node_id,
															 &self))
		return true;

	next = after;
	next.observed_members_lo |= self_bit;
	next.observed[cluster_node_id] = self;
	all_observed = next.observed_members_lo == next.expected_members_lo;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	if (all_observed)
		next.flags |= CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	if (!semantic_activation_ack_table_publish(&next))
		return true;
	semantic_activation_ack_local_pending_send = pending;
	semantic_activation_ack_lmon_send_pending();
	return true;
}

static bool
semantic_activation_ack_lmon_begin_barrier_round(const SemanticActivationUtilityRequest *request,
												 const ClusterSemanticActivationRecord *prepare)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 before;
	ClusterSemanticActivationAckTableV1 after;
	ClusterSemanticActivationAckTableV1 next;
	SemanticActivationAdmissionSnapshot snapshot;
	SemanticActivationAdmissionSnapshot current_snapshot;
	SemanticActivationAckTuple self;
	ClusterSemanticZeroProof proof;
	ClusterSemanticActivationResult result;
	const ClusterSemanticActivationDescriptor *round_descriptor = NULL;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint64 digest;
	uint32 local_capability_word;
	uint32 required_caps = 0;
	int32 current_coordinator_node;
	bool bit22_round;

	bit22_round = (prepare != NULL
				   && (prepare->target_feature_bitmap
					   & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
						  != 0);
	if (bit22_round) {
		round_descriptor = &r4_descriptor;
		required_caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS;
	}

	if (request == NULL || prepare == NULL || prepare->phase != CLUSTER_SEMANTIC_PHASE_PREPARE
		|| prepare->record_generation == 0 || request->expected_record_generation == UINT64_MAX
		|| prepare->record_generation != request->expected_record_generation + 1
		|| prepare->source_feature_bitmap != request->source_feature_bitmap
		|| prepare->target_feature_bitmap != request->target_feature_bitmap
		|| prepare->rollback_feature_bitmap != request->rollback_feature_bitmap
		|| (!bit22_round
			&& !semantic_activation_round_descriptor(
				prepare->source_feature_bitmap, prepare->target_feature_bitmap,
				prepare->rollback_feature_bitmap, &round_descriptor, &required_caps))
		|| prepare->capability_sample_digest == 0 || !semantic_activation_snapshot(&snapshot)
		|| !snapshot.transition_closed || snapshot.active_bits != prepare->source_feature_bitmap
		|| snapshot.record_generation != prepare->record_generation
		|| snapshot.formation_epoch != prepare->transition_epoch
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != 0 || current_coordinator_node != 0
		|| current_members_lo != prepare->admitted_members_lo
		|| current_members_hi != prepare->admitted_members_hi
		|| current_epoch != prepare->transition_epoch
		|| !semantic_activation_ack_table_snapshot(&before)
		|| before.coordinator_node != prepare->coordinator_node
		|| before.round_nonce != request->request_seq
		|| before.expected_members_lo != prepare->admitted_members_lo
		|| before.expected_members_hi != prepare->admitted_members_hi
		|| before.transition_epoch != prepare->transition_epoch
		|| before.record_generation != prepare->record_generation
		|| before.source_feature_bitmap != prepare->source_feature_bitmap
		|| before.target_feature_bitmap != prepare->target_feature_bitmap
		|| before.rollback_feature_bitmap != prepare->rollback_feature_bitmap)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if ((!bit22_round && (local_capability_word & required_caps) != required_caps)
		|| !semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											   current_epoch, prepare->record_generation, &self))
		return false;

	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED) {
		uint64 self_bit = UINT64_C(1) << cluster_node_id;

		if (before.flags
				!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					| (before.observed_members_lo == before.expected_members_lo
						   ? CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE
						   : 0))
			|| before.capability_sample_digest != prepare->capability_sample_digest
			|| !origin->active || before.observed_members_hi != 0
			|| (before.observed_members_lo & ~before.expected_members_lo) != 0
			|| !semantic_activation_ack_expected_image_current(
				&before, current_members_lo, current_members_hi, current_epoch,
				current_coordinator_node, cluster_node_id, local_capability_word))
			return false;
		if ((before.observed_members_lo & self_bit) == 0) {
			/* RF-ROOT P7 (contract): bit22 round -> no-op member PREPARED. */
			if (bit22_round)
				result = bit22_stage_ok(before.record_generation);
			else
				result = round_descriptor->prepare_target(before.record_generation);
			return semantic_activation_ack_lmon_finish_member_prepared(&before, result);
		}
		if (!semantic_activation_ack_matches(&before.observed[cluster_node_id],
											 &before.expected[cluster_node_id]))
			return false;
		if ((before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) != 0) {
			if (!semantic_activation_ack_complete_image_current(
					&before, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node, cluster_node_id, local_capability_word))
				return false;
			return semantic_activation_ack_lmon_submit_commit(request, prepare);
		}
		return semantic_activation_ack_lmon_send_origin_requests();
	}

	if (before.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER) {
		bool complete_current = semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word);
		if ((before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0
			|| before.capability_sample_digest != prepare->capability_sample_digest
			|| !origin->active || (before.observed_members_lo & UINT64_C(1)) == 0
			|| !semantic_activation_full_ack_table_matches(
				before.expected, before.expected_members_lo, before.expected_members_hi,
				before.expected, before.expected_members_lo, before.expected_members_hi)
			|| !semantic_activation_ack_matches(&before.expected[0], &self)
			|| !semantic_activation_ack_matches(&before.observed[0], &self))
			return false;
		if ((before.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE) == 0)
			return semantic_activation_ack_lmon_send_origin_requests();
		if (before.flags
				!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
			|| !complete_current)
			return false;

		/* Resource-X transport-zero is meaningful only after the exact
		 * admitted connection-incarnation barrier is complete.  Consume it
		 * against that immutable image, then recheck every binding before the
		 * PREPARED publication.  The initial R4 and bit22 contracts retain
		 * their frozen ordering. */
		if (round_descriptor == &r11_resource_x_descriptor) {
			result = round_descriptor->source_transport_zero(before.record_generation, &proof);
			if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO
				|| result == CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO)
				return true;
			if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
				|| proof.record_generation != before.record_generation || proof.debt_count != 0
				|| !semantic_activation_snapshot(&current_snapshot)
				|| current_snapshot.seq != snapshot.seq
				|| current_snapshot.active_bits != snapshot.active_bits
				|| current_snapshot.record_generation != snapshot.record_generation
				|| current_snapshot.formation_epoch != snapshot.formation_epoch
				|| current_snapshot.transition_closed != snapshot.transition_closed
				|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
															  &current_members_hi, &current_epoch,
															  &current_coordinator_node)
				|| current_members_lo != prepare->admitted_members_lo
				|| current_members_hi != prepare->admitted_members_hi
				|| current_epoch != prepare->transition_epoch
				|| current_coordinator_node != (int32)prepare->coordinator_node
				|| cluster_ic_local_capability_word() != local_capability_word
				|| !semantic_activation_ack_table_snapshot(&after)
				|| memcmp(&before, &after, sizeof(before)) != 0
				|| !semantic_activation_ack_complete_image_current(
					&after, current_members_lo, current_members_hi, current_epoch,
					current_coordinator_node, cluster_node_id, local_capability_word))
				return false;
			before = after;
		}

		next = before;
		next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
		next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
		next.observed_members_lo = 0;
		next.observed_members_hi = 0;
		memset(next.observed, 0, sizeof(next.observed));
		if (!semantic_activation_ack_table_publish(&next))
			return false;
		memset(origin, 0, sizeof(*origin));
		origin->unsent_members_lo = UINT64_C(0x0e);
		origin->active = true;
		return semantic_activation_ack_lmon_send_origin_requests();
	}

	if (before.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| before.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| before.capability_sample_digest != 0
		|| !semantic_activation_ack_complete_image_current(
			&before, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, cluster_node_id, local_capability_word)
		|| !semantic_activation_ack_sample_digest(&before, &digest)
		|| digest != prepare->capability_sample_digest)
		return false;

	result = round_descriptor->close_source_admission(prepare->record_generation);
	if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO)
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK)
		return false;
	result = round_descriptor->source_logical_debt_zero(prepare->record_generation, &proof);
	if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO)
		return true;
	if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| proof.record_generation != prepare->record_generation || proof.debt_count != 0)
		return false;
	if (round_descriptor != &r11_resource_x_descriptor) {
		result = round_descriptor->source_transport_zero(prepare->record_generation, &proof);
		if (result == CLUSTER_SEMANTIC_ACTIVATION_DEBT_NONZERO
			|| result == CLUSTER_SEMANTIC_ACTIVATION_TRANSPORT_NONZERO)
			return true;
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK
			|| proof.record_generation != prepare->record_generation || proof.debt_count != 0)
			return false;
	}

	if (!semantic_activation_snapshot(&current_snapshot) || current_snapshot.seq != snapshot.seq
		|| current_snapshot.active_bits != snapshot.active_bits
		|| current_snapshot.record_generation != snapshot.record_generation
		|| current_snapshot.formation_epoch != snapshot.formation_epoch
		|| current_snapshot.transition_closed != snapshot.transition_closed
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| current_members_lo != prepare->admitted_members_lo
		|| current_members_hi != prepare->admitted_members_hi
		|| current_epoch != prepare->transition_epoch
		|| current_coordinator_node != (int32)prepare->coordinator_node
		|| cluster_ic_local_capability_word() != local_capability_word
		|| !semantic_activation_ack_table_snapshot(&after)
		|| memcmp(&before, &after, sizeof(before)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&after, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;

	memcpy(&next, &after, sizeof(next));
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.observed_members_lo = UINT64_C(1);
	next.observed_members_hi = 0;
	next.capability_sample_digest = prepare->capability_sample_digest;
	memset(next.observed, 0, sizeof(next.observed));
	next.observed[0] = self;
	if (!semantic_activation_ack_matches(&next.expected[0], &next.observed[0])
		|| !semantic_activation_ack_table_publish(&next))
		return false;

	memset(origin, 0, sizeof(*origin));
	origin->unsent_members_lo = UINT64_C(0x0e);
	origin->active = true;
	return semantic_activation_ack_lmon_send_origin_requests();
}

static bool
semantic_activation_feature_bit_index(uint64 feature_bit, int *feature_index)
{
	int index = 0;

	if (feature_bit == 0 || feature_index == NULL || (feature_bit & (feature_bit - 1)) != 0)
		return false;
	while ((feature_bit & UINT64_C(1)) == 0) {
		feature_bit >>= 1;
		index++;
	}
	*feature_index = index;
	return true;
}

static bool
semantic_activation_feature_index(uint64 feature_bit, int *feature_index)
{
	int index;

	if (!semantic_activation_feature_bit_index(feature_bit, &index)
		|| SemanticActivationDescriptors[index] == NULL)
		return false;
	*feature_index = index;
	return true;
}

static bool
semantic_activation_snapshot(SemanticActivationAdmissionSnapshot *snapshot)
{
	int attempt;

	if (SemanticActivationShmem == NULL || snapshot == NULL)
		return false;

	for (attempt = 0; attempt < CLUSTER_SEMANTIC_ADMISSION_SNAPSHOT_TRIES; attempt++) {
		uint64 seq_before;
		uint64 seq_after;

		seq_before = pg_atomic_read_u64(&SemanticActivationShmem->admission_seq);
		if ((seq_before & UINT64_C(1)) != 0)
			continue;
		pg_read_barrier();
		snapshot->active_bits = pg_atomic_read_u64(&SemanticActivationShmem->active_bits);
		snapshot->record_generation
			= pg_atomic_read_u64(&SemanticActivationShmem->record_generation);
		snapshot->formation_epoch = pg_atomic_read_u64(&SemanticActivationShmem->formation_epoch);
		snapshot->transition_closed
			= pg_atomic_read_u32(&SemanticActivationShmem->transition_closed) != 0;
		pg_read_barrier();
		seq_after = pg_atomic_read_u64(&SemanticActivationShmem->admission_seq);
		if (seq_before == seq_after && (seq_after & UINT64_C(1)) == 0) {
			snapshot->seq = seq_after;
			return true;
		}
	}
	return false;
}

bool
cluster_semantic_activation_wait_graph_snapshot(ClusterSemanticWaitGraphSnapshot *out)
{
	SemanticActivationAdmissionSnapshot snapshot;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (!semantic_activation_snapshot(&snapshot))
		return false;
	out->seq = snapshot.seq;
	out->active_bits = snapshot.active_bits;
	out->record_generation = snapshot.record_generation;
	out->formation_epoch = snapshot.formation_epoch;
	out->transition_closed = snapshot.transition_closed;
	out->known = true;
	return true;
}


ClusterSemanticAdmissionObservationResult
cluster_semantic_activation_admission_observe(uint64 expected_epoch, uint64 expected_generation,
											 ClusterSemanticAdmissionObservation *out)
{
	SemanticActivationAdmissionSnapshot before, after;
	ClusterSemanticAdmissionObservation sample;
	uint64 epoch_before;
	bool pending = false;
	unsigned side, bit;

	if (out == NULL)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	memset(out, 0, sizeof(*out));
	if (!IsUnderPostmaster || MyProcPid <= 0 || SemanticActivationShmem == NULL
		|| expected_epoch == 0 || expected_generation == 0)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	epoch_before = cluster_epoch_get_current();
	if (epoch_before != expected_epoch)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;
	if (!semantic_activation_snapshot(&before))
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;
	if (before.formation_epoch != expected_epoch || before.record_generation != expected_generation)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;

	/* Counters have their own original enter/leave owners; admission_seq
	 * protects the gate, not a simultaneous image of those counters. Never
	 * consult this observer's private token debt as another process's proof. */
	memset(&sample, 0, sizeof(sample));
	for (side = 0; side < 2; side++)
		for (bit = 0; bit < 64; bit++) {
			sample.inflight[side][bit]
				= pg_atomic_read_u32(&SemanticActivationShmem->inflight[side][bit]);
			if (sample.inflight[side][bit] != 0)
				pending = true;
		}
	pg_read_barrier();
	if (!semantic_activation_snapshot(&after))
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;
	if (cluster_epoch_get_current() != epoch_before || after.formation_epoch != expected_epoch
		|| after.record_generation != expected_generation)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;
	if (before.seq != after.seq || before.active_bits != after.active_bits
		|| before.transition_closed != after.transition_closed)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;

	sample.seq = after.seq;
	sample.active_bits = after.active_bits;
	sample.record_generation = after.record_generation;
	sample.formation_epoch = after.formation_epoch;
	sample.transition_closed = after.transition_closed;
	sample.known = true;
	*out = sample;
	return pending ? CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING
				   : CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_CURRENT;
}

/* Pin the original shared region throughout the bounded publication read. */
static bool
semantic_activation_return_snapshot(ClusterSemanticActivationShmem *owner,
	SemanticActivationAdmissionSnapshot *snapshot)
{
	int attempt;

	if (owner == NULL || snapshot == NULL)
		return false;

	for (attempt = 0; attempt < CLUSTER_SEMANTIC_ADMISSION_SNAPSHOT_TRIES; attempt++) {
		uint64 seq_before;
		uint64 seq_after;

		seq_before = pg_atomic_read_u64(&owner->admission_seq);
		if ((seq_before & UINT64_C(1)) != 0)
			continue;
		pg_read_barrier();
		snapshot->active_bits = pg_atomic_read_u64(&owner->active_bits);
		snapshot->record_generation
			= pg_atomic_read_u64(&owner->record_generation);
		snapshot->formation_epoch = pg_atomic_read_u64(&owner->formation_epoch);
		snapshot->transition_closed
			= pg_atomic_read_u32(&owner->transition_closed) != 0;
		pg_read_barrier();
		seq_after = pg_atomic_read_u64(&owner->admission_seq);
		if (seq_before == seq_after && (seq_after & UINT64_C(1)) == 0) {
			snapshot->seq = seq_after;
			return true;
		}
	}
	return false;
}

/* Only the original feature-token domain, not all ordinary/native users.
 * The original enter/recheck epoch and close guards block new use while old
 * owners retain their counters until their original leave/exit callbacks.
 * In-progress failed entrants can still publish transient debt: they remain
 * observed PENDING and must execute their original rollback, never this reader.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterSemanticAdmissionObservationResult
cluster_semantic_activation_admission_return_observe(uint64 expected_epoch,
	uint64 expected_gate_epoch, uint64 expected_generation, ClusterSemanticAdmissionObservation *out)
{
	SemanticActivationAdmissionSnapshot before, after;
	ClusterSemanticAdmissionObservation sample;
	ClusterSemanticActivationShmem *owner = SemanticActivationShmem;
	int32 pid = MyProcPid;
	bool pending = false;

	if (out == NULL)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	memset(out, 0, sizeof(*out));
	if (!IsUnderPostmaster || pid <= 0 || owner == NULL || expected_epoch == 0
		|| expected_epoch == UINT64_MAX || expected_gate_epoch == 0
		|| expected_gate_epoch == UINT64_MAX || expected_gate_epoch > expected_epoch
		|| expected_generation == 0 || expected_generation == UINT64_MAX)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	if (cluster_epoch_get_current() != expected_epoch)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;
	if (!semantic_activation_return_snapshot(owner, &before) || before.seq == 0)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;
	if (SemanticActivationShmem != owner || !IsUnderPostmaster || MyProcPid != pid)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	if (before.formation_epoch != expected_gate_epoch || before.record_generation != expected_generation)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;
	memset(&sample, 0, sizeof(sample));
	for (unsigned side = 0; side < 2; side++)
		for (unsigned bit = 0; bit < 64; bit++) {
			sample.inflight[side][bit] = pg_atomic_read_u32(&owner->inflight[side][bit]);
			if (sample.inflight[side][bit] != 0) pending = true;
		}
	pg_read_barrier();
	if (SemanticActivationShmem != owner || !IsUnderPostmaster || MyProcPid != pid)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	if (!semantic_activation_return_snapshot(owner, &after))
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;
	if (SemanticActivationShmem != owner || !IsUnderPostmaster || MyProcPid != pid)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_REFUSED;
	if (cluster_epoch_get_current() != expected_epoch
		|| after.formation_epoch != expected_gate_epoch || after.record_generation != expected_generation)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_STALE;
	if (before.seq != after.seq || before.active_bits != after.active_bits
		|| before.transition_closed != after.transition_closed)
		return CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING;
	/* A zero sample from an open, current-epoch gate has no return barrier. */
	pending |= !after.transition_closed && after.formation_epoch == expected_epoch;
	sample.seq = after.seq; sample.active_bits = after.active_bits;
	sample.record_generation = after.record_generation; sample.formation_epoch = after.formation_epoch;
	sample.transition_closed = after.transition_closed; sample.known = true;
	*out = sample;
	return pending ? CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_PENDING
		: CLUSTER_SEMANTIC_ADMISSION_OBSERVATION_CURRENT;
}

/* A postmaster-safe lifecycle hint, NOT a pristine/OPEN/close proof. Once any
 * original publisher has run (including an odd/incomplete publication), keep
 * the original actors. Missing regions are also conservative retention. The
 * PGPROC consumer must separately validate the full selected identity. */
bool
cluster_semantic_normal_stop_needs_retention(void)
{
	return SemanticActivationShmem == NULL || SemanticActivationAckTable == NULL
		   || SemanticActivationPgrdSnapshot == NULL
		   || pg_atomic_read_u64(&SemanticActivationShmem->admission_seq) != 0
		   || pg_atomic_read_u64(&SemanticActivationAckTable->publication_seq) != 0
		   || pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq) != 0;
}

/*
 * Phase-1 two-stage voting-device harness gate.  This is deliberately a
 * read-only exact-zero witness over the existing semantic state: it creates no
 * activation identity and cannot make a later transition admissible.  A table
 * or PGRD publication sequence that ever advanced is non-pristine even when its
 * current payload was invalidated back to empty.
 */
bool
cluster_semantic_activation_phase1_pristine(void)
{
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticActivationAckTableV1 empty_table;
	SemanticActivationAdmissionSnapshot snapshot;
	uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 zero_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 seq_before;
	uint64 seq_after;
	uint32 present;
	uint32 reserved;
	int attempt;

	if (!semantic_activation_snapshot(&snapshot) || snapshot.active_bits != 0
		|| snapshot.record_generation != 0 || snapshot.formation_epoch != 0
		|| snapshot.transition_closed || !semantic_activation_ack_table_snapshot(&table))
		return false;
	memset(&empty_table, 0, sizeof(empty_table));
	if (memcmp(&table, &empty_table, sizeof(table)) != 0 || SemanticActivationPgrdSnapshot == NULL)
		return false;
	memset(zero_bytes, 0, sizeof(zero_bytes));

	for (attempt = 0; attempt < CLUSTER_SEMANTIC_ADMISSION_SNAPSHOT_TRIES; attempt++) {
		seq_before = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
		if ((seq_before & UINT64_C(1)) != 0)
			continue;
		pg_read_barrier();
		present = pg_atomic_read_u32(&SemanticActivationPgrdSnapshot->present);
		reserved = SemanticActivationPgrdSnapshot->reserved;
		memcpy(descriptor_bytes, SemanticActivationPgrdSnapshot->descriptor_bytes,
			   sizeof(descriptor_bytes));
		pg_read_barrier();
		seq_after = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
		if (seq_before == seq_after && (seq_after & UINT64_C(1)) == 0)
			return seq_after == 0 && present == 0 && reserved == 0
				   && memcmp(descriptor_bytes, zero_bytes, sizeof(descriptor_bytes)) == 0;
	}
	return false;
}

ResourceXWriterPath
cluster_resource_x_writer_path_snapshot(uint64 *r4_generation_out)
{
	SemanticActivationAdmissionSnapshot snapshot;

	if (r4_generation_out == NULL)
		return RESOURCE_X_WRITER_CLOSED;
	*r4_generation_out = 0;
	if (!semantic_activation_snapshot(&snapshot))
		return RESOURCE_X_WRITER_CLOSED;
	*r4_generation_out = snapshot.record_generation;
	if (snapshot.transition_closed
		|| (snapshot.record_generation != 0
			&& snapshot.formation_epoch != cluster_epoch_get_current()))
		return RESOURCE_X_WRITER_CLOSED;
	if ((snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1) != 0)
		return RESOURCE_X_WRITER_TARGET;
	return CLUSTER_SEMANTIC_R11_RESOURCE_X_SOURCE_AVAILABLE ? RESOURCE_X_WRITER_SOURCE
															: RESOURCE_X_WRITER_CLOSED;
}

bool
cluster_semantic_activation_r11_cutover_snapshot(ClusterSemanticR11CutoverSnapshot *out)
{
	const uint64 source_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	const uint64 target_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
							   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	ClusterSemanticActivationAckTableV1 table;
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 sample_digest;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (semantic_activation_restart_cutover(out))
		return true;
	if (!semantic_activation_snapshot(&snapshot) || snapshot.record_generation == 0
		|| snapshot.record_generation == UINT64_MAX
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| snapshot.formation_epoch != current_epoch)
		return false;

	if (!snapshot.transition_closed && snapshot.active_bits == target_bits) {
		out->record_generation = snapshot.record_generation;
		out->formation_epoch = snapshot.formation_epoch;
		out->phase = CLUSTER_SEMANTIC_R11_CUTOVER_TARGET_OPEN;
		return true;
	}
	if (!snapshot.transition_closed || snapshot.active_bits != source_bits
		|| !semantic_activation_ack_table_snapshot(&table)
		|| table.coordinator_node != (uint32)current_coordinator_node
		|| table.expected_members_lo != current_members_lo
		|| table.expected_members_hi != current_members_hi
		|| table.transition_epoch != current_epoch || table.source_feature_bitmap != source_bits
		|| table.target_feature_bitmap != target_bits || table.rollback_feature_bitmap != 0)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_expected_image_current(
			&table, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word))
		return false;
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE) {
		if (table.capability_sample_digest != 0
			|| !semantic_activation_ack_sample_digest(&table, &sample_digest) || sample_digest == 0)
			return false;
	} else if (table.capability_sample_digest == 0)
		return false;

	if (table.stage >= CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		&& table.stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		&& table.record_generation == snapshot.record_generation) {
		out->record_generation = table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
									 ? table.record_generation - 1
									 : table.record_generation;
		if (out->record_generation == 0)
			return false;
		out->formation_epoch = table.transition_epoch;
		out->phase = CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED;
		return true;
	}
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		&& snapshot.record_generation + 1 == table.record_generation && table.record_generation > 2
		&& semantic_activation_ack_complete_image_current(
			&table, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			cluster_node_id, local_capability_word)) {
		out->record_generation = table.record_generation - 2;
		out->formation_epoch = table.transition_epoch;
		out->phase = CLUSTER_SEMANTIC_R11_CUTOVER_DURABLE_OPEN_PENDING_LOCAL;
		return true;
	}
	return false;
}

/*
 * A remote member cannot inspect the coordinator's process-local utility
 * mailbox.  It accepts the authenticated current coordinator's SAMPLE nonce
 * only against its own stable D10 durable SOURCE-open projection.  The caller
 * still owns current-formation sampling; this helper remains outside the raw
 * ingress drain until ACK send/retry ownership is installed.
 */
static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_sample_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;

	if (item == NULL || snapshot == NULL)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	if ((snapshot->seq & UINT64_C(1)) != 0 || snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch || snapshot->record_generation == UINT64_MAX
		|| message->record_generation != snapshot->record_generation + 1
		|| message->source_feature_bitmap != snapshot->active_bits
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| (local_capability_word & required_caps) != required_caps)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	return semantic_activation_ack_lmon_install_authorized_request(
		item, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
		local_capability_word);
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_barrier_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	int32 local_node_id;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_coordinator_node < 0 || current_coordinator_node >= CLUSTER_MAX_NODES
		|| local_node_id < 0 || local_node_id >= CLUSTER_MAX_NODES
		|| local_node_id == current_coordinator_node
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   current_coordinator_node)
		|| !semantic_activation_ack_member_present(current_members_lo, current_members_hi,
												   local_node_id)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch || snapshot->record_generation == UINT64_MAX
		|| message->record_generation != snapshot->record_generation + 1
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != message->record_generation
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap)
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	if (current.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER) {
		if (current.flags != CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
			|| current.capability_sample_digest != message->capability_sample_digest
			|| current.observed_members_lo != 0 || current.observed_members_hi != 0
			|| !semantic_activation_bytes_are_zero((const uint8 *)current.observed,
												   sizeof(current.observed)))
			return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
		return SEMANTIC_ACTIVATION_ACK_CONSUME_DUPLICATE;
	}
	if (current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| current.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| current.capability_sample_digest != 0
		|| current.observed_members_lo != current.expected_members_lo
		|| current.observed_members_hi != current.expected_members_hi
		|| !semantic_activation_full_ack_table_matches(
			current.observed, current.observed_members_lo, current.observed_members_hi,
			current.expected, current.expected_members_lo, current.expected_members_hi)
		|| !semantic_activation_ack_complete_image_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	memcpy(&next, &current, sizeof(next));
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	next.capability_sample_digest = message->capability_sample_digest;
	memset(next.observed, 0, sizeof(next.observed));
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_prepared_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	int32 local_node_id;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_coordinator_node != 0 || local_node_id <= 0 || local_node_id >= 4
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || !snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch
		|| snapshot->record_generation != message->record_generation
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER
		|| current.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != message->record_generation
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest == 0
		|| current.capability_sample_digest != message->capability_sample_digest
		|| current.observed_members_lo != current.expected_members_lo
		|| current.observed_members_hi != current.expected_members_hi
		|| !semantic_activation_ack_complete_image_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	next = current;
	next.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	memset(next.observed, 0, sizeof(next.observed));
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static SemanticActivationAckConsumeResult
semantic_activation_ack_lmon_accept_current_commit_applied_request(
	const SemanticActivationAckIngressItem *item,
	const SemanticActivationAdmissionSnapshot *snapshot, uint64 current_members_lo,
	uint64 current_members_hi, uint64 current_epoch, int32 current_coordinator_node,
	uint32 local_capability_word)
{
	ClusterSemanticActivationAckTableV1 current;
	ClusterSemanticActivationAckTableV1 next;
	const ClusterSemanticActivationAckWireV1 *message;
	uint32 required_caps;
	int32 local_node_id;
	uint32 predecessor_stage;
	int node;

	if (item == NULL || snapshot == NULL || !semantic_activation_ack_table_snapshot(&current))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	message = &item->message;
	local_node_id = item->local_receiver_node_id;
	if (!semantic_activation_ack_wire_value_valid(message)
		|| message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| (message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
			&& message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		|| message->result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
		|| current_members_lo != UINT64_C(0x0f) || current_members_hi != 0
		|| current_coordinator_node != 0 || local_node_id <= 0 || local_node_id >= 4
		|| item->authenticated_source_node_id != current_coordinator_node
		|| message->coordinator_node != (uint32)current_coordinator_node
		|| message->member_node != (uint32)local_node_id
		|| message->admitted_members_lo != current_members_lo
		|| message->admitted_members_hi != current_members_hi
		|| message->transition_epoch != current_epoch
		|| !semantic_activation_ack_round_required_caps(
			message->source_feature_bitmap, message->target_feature_bitmap,
			message->rollback_feature_bitmap, &required_caps)
		|| cluster_membership_get_state(current_coordinator_node) != CLUSTER_MEMBER_MEMBER
		|| item->sampled_capability_generation == 0
		|| (item->sampled_capability_word & required_caps) != required_caps
		|| (local_capability_word & required_caps) != required_caps
		|| !cluster_sf_peer_capability_generation_matches(current_coordinator_node, required_caps,
														  item->sampled_capability_generation)
		|| (snapshot->seq & UINT64_C(1)) != 0 || !snapshot->transition_closed
		|| snapshot->formation_epoch != current_epoch || snapshot->record_generation == UINT64_MAX
		|| snapshot->record_generation + 1 != message->record_generation
		|| snapshot->active_bits != message->source_feature_bitmap
		|| current.stage
			   != (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
					   ? CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
					   : CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
		|| current.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| current.coordinator_node != message->coordinator_node
		|| current.round_nonce != message->round_nonce
		|| current.expected_members_lo != message->admitted_members_lo
		|| current.expected_members_hi != message->admitted_members_hi
		|| current.transition_epoch != message->transition_epoch
		|| current.record_generation != snapshot->record_generation
		|| current.source_feature_bitmap != message->source_feature_bitmap
		|| current.target_feature_bitmap != message->target_feature_bitmap
		|| current.rollback_feature_bitmap != message->rollback_feature_bitmap
		|| current.capability_sample_digest == 0
		|| current.capability_sample_digest != message->capability_sample_digest
		|| current.observed_members_lo != current.expected_members_lo
		|| current.observed_members_hi != current.expected_members_hi
		|| !semantic_activation_ack_complete_image_current(
			&current, current_members_lo, current_members_hi, current_epoch,
			current_coordinator_node, local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;

	predecessor_stage = current.stage;
	next = current;
	next.stage = message->stage;
	next.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	next.record_generation = message->record_generation;
	next.observed_members_lo = 0;
	next.observed_members_hi = 0;
	memset(next.observed, 0, sizeof(next.observed));
	for (node = 0; node < 4; node++)
		next.expected[node].record_generation = message->record_generation;
	/* Preserve an explicit predecessor-stage read in this shared COMMIT/OPEN
	 * validator so a future stage extension cannot silently skip one link. */
	if ((message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
		 && predecessor_stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED)
		|| (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			&& predecessor_stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	if (!semantic_activation_ack_expected_image_current(
			&next, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
			local_node_id, local_capability_word))
		return SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
	return semantic_activation_ack_table_publish(&next) ? SEMANTIC_ACTIVATION_ACK_CONSUME_APPLIED
														: SEMANTIC_ACTIVATION_ACK_CONSUME_REJECTED;
}

static bool
semantic_activation_counter_increment(pg_atomic_uint32 *counter)
{
	int attempt;
	uint32 observed;

	observed = pg_atomic_read_u32(counter);
	for (attempt = 0; attempt < CLUSTER_SEMANTIC_ADMISSION_COUNTER_TRIES; attempt++) {
		uint32 expected = observed;

		if (observed == UINT32_MAX)
			return false;
		if (pg_atomic_compare_exchange_u32(counter, &expected, observed + 1))
			return true;
		observed = expected;
	}
	return false;
}

static void
semantic_activation_counter_subtract(pg_atomic_uint32 *counter, uint32 amount)
{
	uint32 observed = pg_atomic_read_u32(counter);

	for (;;) {
		uint32 expected = observed;

		if (amount == 0)
			return;
		if (observed < amount)
			ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("semantic activation admission debt underflow"),
							errhint("Restart the failed process and retain the shared-memory image "
									"for diagnosis.")));
		if (pg_atomic_compare_exchange_u32(counter, &expected, observed - amount))
			return;
		observed = expected;
	}
}

static void
semantic_activation_exit_cleanup(int code, Datum arg)
{
	int side;
	int feature_index;
	int registered_pid = DatumGetInt32(arg);

	(void)code;
	if (registered_pid != MyProcPid || semantic_activation_exit_hook_pid != MyProcPid
		|| SemanticActivationShmem == NULL)
		return;

	HOLD_INTERRUPTS();
	for (side = 0; side < 2; side++) {
		for (feature_index = 0; feature_index < 64; feature_index++) {
			uint32 local = semantic_activation_local_inflight[side][feature_index];
			uint32 shared;

			if (local == 0)
				continue;
			shared = pg_atomic_read_u32(&SemanticActivationShmem->inflight[side][feature_index]);
			if (shared < local)
				ereport(
					PANIC,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("semantic activation exit debt is inconsistent"),
					 errhint("Retain the shared-memory image and restart the failed process.")));
		}
	}
	for (side = 0; side < 2; side++) {
		for (feature_index = 0; feature_index < 64; feature_index++) {
			uint32 local = semantic_activation_local_inflight[side][feature_index];

			if (local == 0)
				continue;
			semantic_activation_counter_subtract(
				&SemanticActivationShmem->inflight[side][feature_index], local);
			semantic_activation_local_inflight[side][feature_index] = 0;
		}
	}
	semantic_activation_exit_hook_pid = 0;
	RESUME_INTERRUPTS();
}

static bool
semantic_activation_ensure_exit_hook(void)
{
	if (MyProcPid <= 0)
		return false;
	if (semantic_activation_exit_hook_pid == MyProcPid)
		return true;

	memset(semantic_activation_local_inflight, 0, sizeof(semantic_activation_local_inflight));
	on_shmem_exit(semantic_activation_exit_cleanup, Int32GetDatum(MyProcPid));
	semantic_activation_exit_hook_pid = MyProcPid;
	return true;
}

static void
semantic_activation_release_debt(ClusterSemanticAdmissionSide side, int feature_index)
{
	uint32 *local = &semantic_activation_local_inflight[side][feature_index];

	if (*local == 0)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("semantic activation local debt is missing"),
						errhint("Retain the process and shared-memory state for diagnosis.")));
	semantic_activation_counter_subtract(&SemanticActivationShmem->inflight[side][feature_index],
										 1);
	(*local)--;
}

static ClusterSemanticAdmissionResult
semantic_activation_enter_internal(uint64 feature_bit, ClusterSemanticAdmissionSide side,
								   ClusterSemanticAdmissionToken *token, bool terminal_census)
{
	SemanticActivationAdmissionSnapshot before;
	SemanticActivationAdmissionSnapshot after;
	ClusterSemanticAdmissionResult result;
	uint64 epoch_before;
	uint64 epoch_after;
	int feature_index;
	bool incremented = false;

	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (token == NULL || SemanticActivationShmem == NULL || !normal_start_serving_allowed()
		|| (side != CLUSTER_SEMANTIC_SOURCE_SIDE && side != CLUSTER_SEMANTIC_TARGET_SIDE)
		|| !semantic_activation_feature_index(feature_bit, &feature_index)
		|| !semantic_activation_ensure_exit_hook())
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;

	epoch_before = cluster_epoch_get_current();
	if (!semantic_activation_snapshot(&before))
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	if (before.formation_epoch != epoch_before)
		return CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
	if (before.record_generation == 0 && !normal_start_bootstrap_allowed())
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	if (terminal_census)
		result = semantic_activation_r4_terminal_census_policy(
			feature_bit, before.transition_closed, side, before.record_generation,
			before.record_generation);
	else
		result = semantic_activation_admission_policy(
			feature_bit, before.active_bits, before.transition_closed, side,
			before.record_generation, before.record_generation);
	if (result != CLUSTER_SEMANTIC_ADMISSION_OK)
		return result;

	HOLD_INTERRUPTS();
	if (semantic_activation_local_inflight[side][feature_index] != UINT32_MAX
		&& semantic_activation_counter_increment(
			&SemanticActivationShmem->inflight[side][feature_index])) {
		semantic_activation_local_inflight[side][feature_index]++;
		incremented = true;
	}
	pg_write_barrier();
	RESUME_INTERRUPTS();
	if (!incremented)
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;

	if (!semantic_activation_snapshot(&after) || !normal_start_serving_allowed()
		|| (after.record_generation == 0 && !normal_start_bootstrap_allowed()))
		result = CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	else {
		epoch_after = cluster_epoch_get_current();
		if (before.seq != after.seq || before.record_generation != after.record_generation
			|| before.formation_epoch != after.formation_epoch || epoch_before != epoch_after
			|| after.formation_epoch != epoch_after)
			result = CLUSTER_SEMANTIC_ADMISSION_GENERATION_CHANGED;
		else if (terminal_census)
			result = semantic_activation_r4_terminal_census_policy(
				feature_bit, after.transition_closed, side, before.record_generation,
				after.record_generation);
		else
			result = semantic_activation_admission_policy(
				feature_bit, after.active_bits, after.transition_closed, side,
				before.record_generation, after.record_generation);
	}
	if (result != CLUSTER_SEMANTIC_ADMISSION_OK) {
		HOLD_INTERRUPTS();
		semantic_activation_release_debt(side, feature_index);
		RESUME_INTERRUPTS();
		return result;
	}

	token->feature_bit = feature_bit;
	token->record_generation = before.record_generation;
	token->formation_epoch = before.formation_epoch;
	token->side = (uint8)side;
	token->entered = true;
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

ClusterSemanticAdmissionResult
cluster_semantic_activation_enter(uint64 feature_bit, ClusterSemanticAdmissionSide side,
								  ClusterSemanticAdmissionToken *token)
{
	return semantic_activation_enter_internal(feature_bit, side, token, false);
}

ClusterSemanticAdmissionResult
cluster_semantic_activation_enter_r4_terminal_census(ClusterSemanticAdmissionToken *token)
{
	return semantic_activation_enter_internal(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
											  CLUSTER_SEMANTIC_TARGET_SIDE, token, true);
}

ClusterSemanticAdmissionResult
cluster_semantic_activation_modifier_enter(bool writable_admission pg_attribute_unused(),
										   ClusterSemanticAdmissionToken *token)
{
	SemanticActivationAdmissionSnapshot snapshot;
	ClusterSemanticAdmissionSide side;

	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (token == NULL || !semantic_activation_snapshot(&snapshot))
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;

	/* SOURCE_ZERO permits formation/read work, not canonical mutation. A
	 * writable token must carry the durable generation required by TT/CTRC,
	 * even when the ordinary member write gate is already open. */
	if (!semantic_activation_modifier_policy(snapshot.active_bits, snapshot.record_generation,
											 snapshot.transition_closed))
		return CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	side = (snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) != 0
			   ? CLUSTER_SEMANTIC_TARGET_SIDE
			   : CLUSTER_SEMANTIC_SOURCE_SIDE;

	return cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, side, token);
}

bool
cluster_semantic_activation_modifier_recheck(const ClusterSemanticAdmissionToken *token,
											 bool writable_admission pg_attribute_unused())
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;

	if (token == NULL || !token->entered || !normal_start_serving_allowed()
		|| token->side > CLUSTER_SEMANTIC_TARGET_SIDE || !semantic_activation_snapshot(&snapshot))
		return false;
	current_epoch = cluster_epoch_get_current();
	if (snapshot.record_generation != token->record_generation
		|| snapshot.formation_epoch != token->formation_epoch
		|| current_epoch != token->formation_epoch)
		return false;

	return semantic_activation_modifier_policy(snapshot.active_bits, snapshot.record_generation,
											   snapshot.transition_closed);
}

/* Read the existing publishers without registering a modifier: a full census
 * spans many outer passes and must not hold cutover debt between slices. */
bool
cluster_semantic_activation_active_sample_capture(ClusterSemanticActiveSampleFence *out)
{
	ClusterSemanticActiveSampleFence candidate;
	SemanticActivationAdmissionSnapshot before, after;
	ClusterR4MembershipSnapshot members;
	uint64 self_bit;
	int32 self = cluster_node_id;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out == NULL || self < 0 || self >= CLUSTER_MAX_NODES || RecoveryInProgress()
		|| cluster_normal_stop_maintenance_cut() || !normal_start_serving_allowed()
		|| cluster_reconfig_self_join_gate_verdict() != CLUSTER_JOIN_GATE_ALLOW)
		return false;
	memset(&candidate, 0, sizeof(candidate));
	candidate.membership_cut_generation = cluster_membership_cut_generation();
	candidate.system_identifier = GetSystemIdentifier();
	if (candidate.membership_cut_generation == 0 || candidate.system_identifier == 0
		|| !semantic_activation_snapshot(&before) || before.seq == 0
		|| !semantic_activation_modifier_policy(before.active_bits, before.record_generation,
												before.transition_closed)
		|| !cluster_reconfig_lmon_snapshot_r4_membership(&members))
		return false;
	/* The original membership observer validates the complete admitted set,
	 * storage quorum and live receiver-local observations. Do not shrink it or
	 * retain heartbeat generations as part of a multi-slice sample identity. */
	self_bit = UINT64_C(1) << (self % 64);
	if (before.formation_epoch == 0 || members.formation_epoch != before.formation_epoch
		|| members.local_self_boot_incarnation == 0
		|| ((self < 64 ? members.admitted_members_lo : members.admitted_members_hi) & self_bit) == 0
		|| members.admitted_incarnation[self] != members.local_self_boot_incarnation)
		return false;
	candidate.local_node_id = self;
	candidate.admission_publication_seq = before.seq;
	candidate.active_bits = before.active_bits;
	candidate.record_generation = before.record_generation;
	candidate.formation_epoch = before.formation_epoch;
	candidate.local_boot_incarnation = members.local_self_boot_incarnation;
	candidate.admitted_members_lo = members.admitted_members_lo;
	candidate.admitted_members_hi = members.admitted_members_hi;
	memcpy(candidate.admitted_incarnation, members.admitted_incarnation,
		   sizeof(candidate.admitted_incarnation));
	/* Bracket the membership copy with the original publication cuts. A
	 * close/reopen or remove/rejoin with identical payload is still a change. */
	if (cluster_node_id != self || RecoveryInProgress() || cluster_normal_stop_maintenance_cut()
		|| !normal_start_serving_allowed()
		|| cluster_reconfig_self_join_gate_verdict() != CLUSTER_JOIN_GATE_ALLOW
		|| !cluster_qvotec_in_quorum()
		|| cluster_qvotec_get_self_incarnation() != candidate.local_boot_incarnation
		|| cluster_epoch_get_current() != before.formation_epoch
		|| !semantic_activation_snapshot(&after) || after.seq != before.seq
		|| after.active_bits != before.active_bits
		|| after.record_generation != before.record_generation
		|| after.formation_epoch != before.formation_epoch || after.transition_closed
		|| !cluster_membership_cut_generation_current(candidate.membership_cut_generation))
		return false;
	memcpy(out, &candidate, sizeof(candidate));
	return true;
}

bool
cluster_semantic_activation_active_sample_current(const ClusterSemanticActiveSampleFence *expected)
{
	ClusterSemanticActiveSampleFence current;

	return expected != NULL && cluster_semantic_activation_active_sample_capture(&current)
		   && memcmp(expected, &current, sizeof(current)) == 0;
}

bool
cluster_semantic_activation_recheck(const ClusterSemanticAdmissionToken *token)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;
	int feature_index;
	bool serving;

	if (token == NULL || !token->entered)
		return false;
	serving = normal_start_serving_allowed();
	cluster_gcs_block_acquire_stale_observe("admission.serving", serving, true, !serving);
	if (!serving)
		return false;
	if (!semantic_activation_feature_index(token->feature_bit, &feature_index)
		|| token->side > CLUSTER_SEMANTIC_TARGET_SIDE || SemanticActivationShmem == NULL)
		return false;
	(void)feature_index;
	if (!semantic_activation_snapshot(&snapshot))
		return false;
	current_epoch = cluster_epoch_get_current();
	cluster_gcs_block_acquire_stale_observe("admission.snapshot_epoch", snapshot.formation_epoch, current_epoch, snapshot.formation_epoch != current_epoch);
	cluster_gcs_block_acquire_stale_observe("admission.token_epoch", token->formation_epoch, current_epoch, token->formation_epoch != current_epoch);
	cluster_gcs_block_acquire_stale_observe("admission.record_generation", token->record_generation, snapshot.record_generation, token->record_generation != snapshot.record_generation);
	cluster_gcs_block_acquire_stale_observe("admission.transition_closed", snapshot.transition_closed, false, snapshot.transition_closed);
	cluster_gcs_block_acquire_stale_observe("admission.feature", snapshot.active_bits & token->feature_bit, token->side == CLUSTER_SEMANTIC_TARGET_SIDE ? token->feature_bit : 0, (snapshot.active_bits & token->feature_bit) != (token->side == CLUSTER_SEMANTIC_TARGET_SIDE ? token->feature_bit : 0));
	if (snapshot.formation_epoch != current_epoch || token->formation_epoch != current_epoch)
		return false;
	if (snapshot.record_generation == 0 && !normal_start_bootstrap_allowed())
		return false;

	return semantic_activation_admission_policy(
			   token->feature_bit, snapshot.active_bits, snapshot.transition_closed,
			   (ClusterSemanticAdmissionSide)token->side, token->record_generation,
			   snapshot.record_generation)
		   == CLUSTER_SEMANTIC_ADMISSION_OK;
}

bool
cluster_semantic_activation_recheck_r4_terminal_census(const ClusterSemanticAdmissionToken *token)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;

	if (token == NULL || !token->entered || !normal_start_serving_allowed()
		|| token->feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| token->side != CLUSTER_SEMANTIC_TARGET_SIDE || SemanticActivationShmem == NULL
		|| !semantic_activation_snapshot(&snapshot))
		return false;
	current_epoch = cluster_epoch_get_current();
	if (snapshot.formation_epoch != current_epoch || token->formation_epoch != current_epoch)
		return false;
	if (snapshot.record_generation == 0 && !normal_start_bootstrap_allowed())
		return false;

	return semantic_activation_r4_terminal_census_policy(
			   token->feature_bit, snapshot.transition_closed,
			   (ClusterSemanticAdmissionSide)token->side, token->record_generation,
			   snapshot.record_generation)
		   == CLUSTER_SEMANTIC_ADMISSION_OK;
}

static void
semantic_activation_pgrd_snapshot_clear(void)
{
	uint64 seq;

	if (SemanticActivationPgrdSnapshot == NULL)
		return;
	seq = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
	if ((seq & UINT64_C(1)) != 0) {
		pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 0);
		return;
	}
	if (seq > UINT64_MAX - 2) {
		pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, UINT64_MAX);
		pg_write_barrier();
		pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 0);
		return;
	}

	pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, seq + 1);
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 0);
	memset(SemanticActivationPgrdSnapshot->descriptor_bytes, 0,
		   sizeof(SemanticActivationPgrdSnapshot->descriptor_bytes));
	SemanticActivationPgrdSnapshot->reserved = 0;
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, seq + 2);
}

static bool
semantic_activation_pgrd_snapshot_publish(
	const uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	ClusterUndoRootDescriptorV1 descriptor;
	uint64 seq;

	if (SemanticActivationPgrdSnapshot == NULL || descriptor_bytes == NULL
		|| cluster_undo_root_descriptor_decode(descriptor_bytes, GetSystemIdentifier(), &descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| descriptor.root_kind != CLUSTER_UNDO_ROOT_KIND_SHARED || descriptor.owner_node != -1)
		return false;
	seq = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
	if ((seq & UINT64_C(1)) != 0)
		return false;
	if (seq > UINT64_MAX - 2) {
		pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, UINT64_MAX);
		pg_write_barrier();
		pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 0);
		return false;
	}

	pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, seq + 1);
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 0);
	memcpy(SemanticActivationPgrdSnapshot->descriptor_bytes, descriptor_bytes,
		   sizeof(SemanticActivationPgrdSnapshot->descriptor_bytes));
	SemanticActivationPgrdSnapshot->reserved = 0;
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationPgrdSnapshot->present, 1);
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationPgrdSnapshot->publication_seq, seq + 2);
	return true;
}

static bool
semantic_activation_pgrd_snapshot_copy(uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	uint64 seq_before;
	uint64 seq_after;
	uint32 reserved;
	int attempt;

	if (SemanticActivationPgrdSnapshot == NULL || descriptor_bytes == NULL)
		return false;
	for (attempt = 0; attempt < CLUSTER_SEMANTIC_ADMISSION_SNAPSHOT_TRIES; attempt++) {
		seq_before = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
		if ((seq_before & UINT64_C(1)) != 0)
			continue;
		pg_read_barrier();
		if (pg_atomic_read_u32(&SemanticActivationPgrdSnapshot->present) != 1)
			return false;
		memcpy(descriptor_bytes, SemanticActivationPgrdSnapshot->descriptor_bytes,
			   CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES);
		reserved = SemanticActivationPgrdSnapshot->reserved;
		pg_read_barrier();
		seq_after = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
		if (seq_before == seq_after && (seq_after & UINT64_C(1)) == 0)
			return reserved == 0;
	}
	return false;
}

static bool
semantic_activation_resolve_shared_undo_root(const ClusterSemanticAdmissionToken *token,
											 ClusterUndoPathIntent intent, uint32 owner_instance,
											 uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out,
											 bool terminal_census)
{
	ClusterUndoBlock0ResolvedRoot resolved;
	ClusterUndoRootDescriptorV1 descriptor;
	uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

	if (token == NULL || out == NULL || !token->entered
		|| token->feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| token->side != CLUSTER_SEMANTIC_TARGET_SIDE
		|| !(terminal_census ? cluster_semantic_activation_recheck_r4_terminal_census(token)
							 : cluster_semantic_activation_recheck(token))
		|| !semantic_activation_pgrd_snapshot_copy(descriptor_bytes)
		|| cluster_undo_root_descriptor_decode(descriptor_bytes, GetSystemIdentifier(), &descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| !cluster_undo_root_descriptor_resolve(&descriptor, intent, owner_instance, segment_id,
												 &resolved)
		|| !(terminal_census ? cluster_semantic_activation_recheck_r4_terminal_census(token)
							 : cluster_semantic_activation_recheck(token)))
		return false;

	*out = resolved;
	return true;
}

bool
cluster_semantic_activation_resolve_shared_undo_root(const ClusterSemanticAdmissionToken *token,
													 ClusterUndoPathIntent intent,
													 uint32 owner_instance, uint32 segment_id,
													 ClusterUndoBlock0ResolvedRoot *out)
{
	return semantic_activation_resolve_shared_undo_root(token, intent, owner_instance, segment_id,
														out, false);
}

bool
cluster_semantic_activation_resolve_shared_undo_root_r4_terminal_census(
	const ClusterSemanticAdmissionToken *token, ClusterUndoPathIntent intent, uint32 owner_instance,
	uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out)
{
	if (intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED)
		return false;
	return semantic_activation_resolve_shared_undo_root(token, intent, owner_instance, segment_id,
														out, true);
}

bool
cluster_semantic_activation_resolve_shared_undo_root_live_owner_source(
	const ClusterSemanticAdmissionToken *token, ClusterUndoPathIntent intent, uint32 owner_instance,
	uint32 segment_id, ClusterUndoBlock0ResolvedRoot *out)
{
	ClusterUndoBlock0ResolvedRoot resolved;
	ClusterUndoRootDescriptorV1 descriptor;
	uint8 descriptor_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

	if (token == NULL || out == NULL || !token->entered
		|| token->feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| token->side != CLUSTER_SEMANTIC_SOURCE_SIDE || intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED
		|| cluster_node_id < 0 || owner_instance != (uint32)cluster_node_id + 1
		|| !cluster_semantic_activation_recheck(token)
		|| !semantic_activation_pgrd_snapshot_copy(descriptor_bytes)
		|| cluster_undo_root_descriptor_decode(descriptor_bytes, GetSystemIdentifier(), &descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| !cluster_undo_root_descriptor_resolve(&descriptor, intent, owner_instance, segment_id,
												 &resolved)
		|| !cluster_semantic_activation_recheck(token))
		return false;

	*out = resolved;
	return true;
}

/*
 * cluster_semantic_activation_restore_open_proof_if_active -- R4 cutover contract
 *	contract (verified implementation): restart/reformation OPEN_PROOF
 *	reconstruction.
 *
 *	The volatile ACK table is zeroed at postmaster start and is neither
 *	WAL-logged nor durable (§4), so a post-bit22 restart/reformation must
 *	re-run the recovery-only OPEN_APPLIED bootstrap from the
 *	majority-selected durable OPEN: "every member first reads the same
 *	durable OPEN; a complete current observed image is then promoted to
 *	expected and OPEN_PROOF atomically."  This is a local proof
 *	reconstruction — no wire frame, no ACK inheritance, not a durable FSM
 *	phase.  The identity is epoch + generation; no pre-restart nonce or
 *	row is assumed.
 *
 *	Fail-closed: absent latch / unreadable OPEN / ACTIVE-root binding
 *	refusal / formation or membership drift leaves the table without
 *	OPEN_PROOF and the post-bit22 gates closed (the LMON tick retries).
 *	Idempotent: once the table carries OPEN_PROOF the function returns
 *	true without mutation.
 */
bool
cluster_semantic_activation_restore_open_proof_if_active(void)
{
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticActivationAckTableV1 empty_table;
	ClusterSemanticActivationAckTableV1 rebuilt;
	ClusterSemanticActivationRecord open;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationResult qv_result;
	ClusterControlRootResult root_result;
	uint8 selected[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	uint64 members_lo;
	uint64 members_hi;
	uint64 formation_epoch;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;
	bool implicit_open = false;
	int node;

	if (SemanticActivationAckTable == NULL || !cluster_r4_bit22_cutover_active()
		|| !semantic_activation_ack_table_snapshot(&table))
		return false;
	if ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF) != 0)
		return true;
	/* Reconstruction is authorized only for the byte-zero volatile image
	 * created at postmaster start.  A nonempty table belongs to a live or
	 * invalidated protocol round; in particular, never add the recovery-only
	 * OPEN_PROOF flag to an ordinary Resource-X OPEN_APPLIED carrier. */
	memset(&empty_table, 0, sizeof(empty_table));
	if (memcmp(&table, &empty_table, sizeof(table)) != 0)
		return false;

	/* The DURABLE Target OPEN proof: a strict-majority OPEN record on the
	 * voting disks (the cutover round's final record), cross-matched to
	 * the ACTIVE canonical root's round identity — the same validation as
	 * the latch restore (contract).  `implicit_open` is NOT a gate: it
	 * only reports the all-zero pre-R4 sentinel, while a real durable
	 * OPEN(P+2) record reads back nonzero. */
	qv_result = cluster_qvotec_bootstrap_read_semantic_activation(selected, &implicit_open);
	(void)implicit_open;
	if (qv_result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| !cluster_semantic_activation_record_decode(selected, &open, NULL)
		|| open.phase != CLUSTER_SEMANTIC_PHASE_OPEN || open.record_generation < 3)
		return false;
	root_result = cluster_control_root_bootstrap_validate_active_round_fields(
		open.transition_epoch, open.record_generation - 2, open.source_feature_bitmap,
		open.target_feature_bitmap);
	if (root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return false;

	/* Current formation/member revalidation (§4). */
	if (!semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
												   &formation_epoch, &current_coordinator_node)
		|| members_lo != open.admitted_members_lo || members_hi != open.admitted_members_hi
		|| (uint32)current_coordinator_node != open.coordinator_node
		|| formation_epoch != open.transition_epoch)
		return false;
	current_epoch = cluster_epoch_get_current();
	if (formation_epoch != current_epoch)
		return false;
	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_self_tuple(cluster_node_id, local_capability_word,
											open.transition_epoch, open.record_generation, &self))
		return false;

	memset(&rebuilt, 0, sizeof(rebuilt));
	rebuilt.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
	rebuilt.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE
					| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF;
	rebuilt.coordinator_node = open.coordinator_node;
	rebuilt.round_nonce = 1; /* reconstruction: no pre-restart nonce
								 * survives; identity is epoch+generation */
	rebuilt.transition_epoch = open.transition_epoch;
	rebuilt.record_generation = open.record_generation;
	rebuilt.expected_members_lo = open.admitted_members_lo;
	rebuilt.expected_members_hi = open.admitted_members_hi;
	rebuilt.observed_members_lo = open.admitted_members_lo;
	rebuilt.observed_members_hi = open.admitted_members_hi;
	rebuilt.source_feature_bitmap = open.source_feature_bitmap;
	rebuilt.target_feature_bitmap = open.target_feature_bitmap;
	rebuilt.rollback_feature_bitmap = open.rollback_feature_bitmap;
	rebuilt.capability_sample_digest = open.capability_sample_digest;
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		SemanticActivationAckTuple remote;
		uint32 peer_word;
		uint32 peer_gen;

		if (!semantic_activation_ack_member_present(members_lo, members_hi, node))
			continue;
		if (node == cluster_node_id) {
			rebuilt.expected[node] = self;
			rebuilt.observed[node] = self;
			continue;
		}
		memset(&remote, 0, sizeof(remote));
		remote.node_id = (uint32)node;
		remote.boot_id = cluster_membership_get_last_admitted_incarnation(node);
		remote.admitted_incarnation = remote.boot_id;
		if (remote.boot_id == 0
			|| !cluster_sf_peer_capability_word_sample(
				node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS, &peer_word, &peer_gen)
			|| peer_gen == 0)
			return false;
		remote.control_connection_generation = (uint64)peer_gen;
		remote.capability_word = peer_word;
		remote.capability_generation = (uint64)peer_gen;
		remote.transition_epoch = open.transition_epoch;
		remote.record_generation = open.record_generation;
		rebuilt.expected[node] = remote;
		rebuilt.observed[node] = remote;
	}
	if (!semantic_activation_ack_table_publish(&rebuilt))
		return false;
	ereport(LOG, (errmsg("bit22 cutover: OPEN_PROOF reconstructed from durable "
						 "OPEN (gen %llu, epoch %llu) — post-bit22 gates armed",
						 (unsigned long long)open.record_generation,
						 (unsigned long long)open.transition_epoch)));
	return true;
}

bool
cluster_semantic_activation_peer_open_matches(const ClusterSemanticAdmissionToken *token,
											  int32 authenticated_peer_node_id,
											  uint32 required_hello_caps,
											  uint32 sampled_capability_generation)
{
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticOpenProofIdentity proof;
	SemanticOpenProofStatus proof_status;
	uint64 members_lo;
	uint64 members_hi;
	uint64 epoch;
	int32 coordinator;

	if (token == NULL || !token->entered
		|| token->feature_bit != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| token->side != CLUSTER_SEMANTIC_TARGET_SIDE || authenticated_peer_node_id < 0
		|| authenticated_peer_node_id >= CLUSTER_MAX_NODES || required_hello_caps == 0)
		return false;
	if (!cluster_semantic_activation_recheck(token))
		return false;
	if (!cluster_sf_peer_capability_generation_matches(
			authenticated_peer_node_id, required_hello_caps, sampled_capability_generation))
		return false;

	/* Both a recovered OPEN and an ordinary completed cutover retain R4
	 * authority.  Their carriers are different: never add the recovery flag
	 * to the live round just to make this read-only consumer accept it. */
	proof_status = semantic_open_proof_snapshot(&table, &proof);
	if ((proof_status != SEMANTIC_OPEN_PROOF_ORIGINAL && proof_status != SEMANTIC_OPEN_PROOF_REBOUND)
		|| table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| table.record_generation != token->record_generation
		|| table.transition_epoch != token->formation_epoch
		|| !semantic_activation_ack_member_present(
			table.expected_members_lo, table.expected_members_hi, authenticated_peer_node_id)
		|| !semantic_activation_ack_matches(&table.observed[authenticated_peer_node_id],
											&table.expected[authenticated_peer_node_id])
		|| table.expected[authenticated_peer_node_id].capability_generation
			!= sampled_capability_generation)
		return false;
	if ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF) != 0)
		return semantic_open_proof_current(&proof); /* Existing recovery reconstruction contract. */
	if (table.flags
			!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| (table.target_feature_bitmap & token->feature_bit) == 0
		|| table.rollback_feature_bitmap != 0
		|| !semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
													  &epoch, &coordinator))
		return false;
	return semantic_activation_ack_complete_image_current(&table, members_lo, members_hi, epoch,
														  coordinator, cluster_node_id,
														  cluster_ic_local_capability_word())
		&& semantic_open_proof_current(&proof);
}

/* Terminal proof is a read inquiry, never a replacement OWNER_LIVE route.
 * Keep ordinary OPEN, Resource-X and normal-stop consumers unchanged.
 * Author: SqlRush <sqlrush@gmail.com> */
StaticAssertDecl(CLUSTER_SEMANTIC_TERMINAL_DATA_CHANNELS == CLUSTER_IC_TIER1_DATA_CHANNELS,
				 "terminal inquiry must bind every configured DATA channel");

static bool
semantic_terminal_local_current(const ClusterSemanticAdmissionToken *token)
{
	int feature;

	return token != NULL && token->entered
		   && token->feature_bit == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		   && token->side == CLUSTER_SEMANTIC_TARGET_SIDE
		   && semantic_activation_feature_index(token->feature_bit, &feature)
		   && semantic_activation_exit_hook_pid == MyProcPid
		   && semantic_activation_local_inflight[CLUSTER_SEMANTIC_TARGET_SIDE][feature] != 0
		   && cluster_semantic_activation_recheck(token) && !RecoveryInProgress()
		   && cluster_grd_recovery_state_value() == GRD_RECOVERY_IDLE
		   && !cluster_reconfig_has_pending_prebump_stage() && !cluster_reconfig_join_in_progress()
		   && !cluster_normal_stop_requested() && cluster_write_fence_allowed()
		   && cluster_qvotec_get_status() == CLUSTER_QVOTEC_READY && cluster_qvotec_in_quorum();
}

bool
cluster_semantic_activation_terminal_peer_capture(const ClusterSemanticAdmissionToken *token,
												  int32 peer_node_id, uint32 required_hello_caps,
												  ClusterSemanticTerminalPeerSnapshot *out)
{
	ClusterSemanticTerminalPeerSnapshot candidate;
	SemanticActivationAdmissionSnapshot admission, rechecked_admission;
	ClusterR4MembershipSnapshot members, rechecked_members;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticOpenProofIdentity proof;
	SemanticOpenProofStatus proof_status;
	ClusterICTerminalPeerSessions sessions, rechecked_sessions;
	const SemanticActivationAckTuple *peer;
	const uint32 complete = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
							| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	uint64 cut, ack_seq;
	int32 coordinator = -1;

	memset(&candidate, 0, sizeof(candidate));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out == NULL || peer_node_id < 0 || peer_node_id >= CLUSTER_MAX_NODES
		|| peer_node_id == cluster_node_id
		|| (required_hello_caps & CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS)
			   != CLUSTER_SEMANTIC_REPLACEMENT_REQUIRED_CAPS
		|| !semantic_terminal_local_current(token) || !semantic_activation_snapshot(&admission)
		|| admission.seq == 0 || admission.record_generation == 0
		|| admission.record_generation != token->record_generation
		|| admission.formation_epoch != token->formation_epoch)
		return false;
	cut = cluster_membership_cut_generation();
	if (cut == 0 || !cluster_reconfig_terminal_peer_membership(peer_node_id, &members)
		|| members.formation_epoch != token->formation_epoch || members.admitted_members_lo == 0
		|| members.admitted_members_hi != 0
		|| (members.admitted_members_lo & ~UINT64_C(0xffff)) != 0
		|| members.local_self_boot_incarnation == 0
		|| members.admitted_incarnation[peer_node_id] == 0)
		return false;
	proof_status = semantic_open_proof_snapshot(&table, &proof);
	if (proof_status != SEMANTIC_OPEN_PROOF_ORIGINAL && proof_status != SEMANTIC_OPEN_PROOF_REBOUND)
		return false;
	ack_seq = pg_atomic_read_u64(&table.publication_seq);
	if (ack_seq == 0 || (ack_seq & 1) != 0
		|| table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| table.record_generation != token->record_generation
		|| table.transition_epoch != token->formation_epoch || table.capability_sample_digest == 0
		|| (table.target_feature_bitmap & token->feature_bit) == 0
		|| table.rollback_feature_bitmap != 0
		|| (table.flags != complete
			&& table.flags != (complete | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF))
		|| ((table.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_OPEN_PROOF) != 0
			&& !cluster_r4_bit22_cutover_active()))
		return false;
	for (int node = 0; node < 16; node++)
		if ((members.admitted_members_lo & (UINT64_C(1) << node)) != 0) {
			coordinator = node;
			break;
		}
	if (!semantic_activation_ack_complete_image_current(
			&table, members.admitted_members_lo, members.admitted_members_hi,
			members.formation_epoch, coordinator, cluster_node_id,
			cluster_ic_local_capability_word()))
		return false;
	peer = &table.expected[peer_node_id];
	if (peer->boot_id != members.admitted_incarnation[peer_node_id]
		|| peer->admitted_incarnation != peer->boot_id || peer->capability_generation > UINT32_MAX
		|| (peer->capability_word & required_hello_caps) != required_hello_caps
		|| !cluster_sf_peer_capability_generation_matches(peer_node_id, required_hello_caps,
														  (uint32)peer->capability_generation)
		|| !cluster_ic_tier1_terminal_peer_sessions(peer_node_id, token->formation_epoch,
													(uint32)peer->capability_generation,
													cluster_lms_workers, &sessions))
		return false;
	if (!cluster_reconfig_terminal_peer_membership(peer_node_id, &rechecked_members)
		|| memcmp(&members, &rechecked_members, sizeof(members)) != 0
		|| !semantic_activation_ack_complete_image_current(
			&table, members.admitted_members_lo, members.admitted_members_hi,
			members.formation_epoch, coordinator, cluster_node_id,
			cluster_ic_local_capability_word())
		|| !cluster_ic_tier1_terminal_peer_sessions(peer_node_id, token->formation_epoch,
													(uint32)peer->capability_generation,
													cluster_lms_workers, &rechecked_sessions)
		|| memcmp(&sessions, &rechecked_sessions, sizeof(sessions)) != 0
		|| !semantic_activation_snapshot(&rechecked_admission)
		|| admission.seq != rechecked_admission.seq || !semantic_terminal_local_current(token)
		|| !cluster_membership_cut_generation_current(cut)
		|| cluster_qvotec_get_self_incarnation() != members.local_self_boot_incarnation)
		return false;
	pg_read_barrier();
	if (!semantic_open_proof_current(&proof))
		return false;
	candidate.record_generation = token->record_generation;
	candidate.formation_epoch = token->formation_epoch;
	candidate.admission_publication_seq = admission.seq;
	candidate.membership_cut_generation = cut;
	candidate.ack_publication_seq = ack_seq;
	candidate.local_boot_incarnation = members.local_self_boot_incarnation;
	candidate.peer_boot_id = peer->boot_id;
	candidate.peer_admitted_incarnation = peer->admitted_incarnation;
	candidate.peer_control_generation = peer->control_connection_generation;
	candidate.peer_capability_generation = peer->capability_generation;
	candidate.peer_control_stream_generation = sessions.control_stream_generation;
	memcpy(candidate.peer_data_generation, sessions.data_stream_generation,
		   sizeof(candidate.peer_data_generation));
	candidate.peer_data_channels = sessions.data_channels;
	candidate.peer_node_id = peer_node_id;
	candidate.required_hello_caps = required_hello_caps;
	candidate.open_proof = proof;
	*out = candidate;
	return true;
}

bool
cluster_semantic_activation_terminal_peer_current(
	const ClusterSemanticAdmissionToken *token, const ClusterSemanticTerminalPeerSnapshot *expected)
{
	ClusterSemanticTerminalPeerSnapshot current;

	return expected != NULL
		   && cluster_semantic_activation_terminal_peer_capture(
			   token, expected->peer_node_id, expected->required_hello_caps, &current)
		   && memcmp(expected, &current, sizeof(current)) == 0;
}

/* Resource-X owns a distinct target-only admission bit.  Its peer proof is
 * the exact ordinary R11 OPEN_APPLIED carrier, not the recovery-only R4
 * OPEN_PROOF flag.  Revalidate the complete current four-member image before
 * accepting the authenticated peer generation so a partial or cross-round
 * ACK table never authorizes kind-9 traffic. */
ClusterSemanticResourceXPeerOpenResult
cluster_semantic_activation_resource_x_peer_open_capture(const ClusterSemanticAdmissionToken *token,
													   int32 authenticated_peer_node_id,
													   uint32 sampled_capability_generation,
														 uint64 *authenticated_boot)
{
	const uint64 source_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	const uint64 target_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
							   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticOpenProofIdentity proof;
	SemanticOpenProofStatus proof_status;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;
	ClusterSfPeerCap capability;
	ClusterSemanticResourceXPeerOpenResult image_result;
	bool capability_pending;

	if (authenticated_boot != NULL)
		*authenticated_boot = 0;
	if (token == NULL || !token->entered
		|| token->feature_bit != CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1
		|| token->side != CLUSTER_SEMANTIC_TARGET_SIDE || authenticated_peer_node_id < 0
		|| authenticated_peer_node_id >= CLUSTER_MAX_NODES || sampled_capability_generation == 0)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_INVALID_INPUT;
	if (!cluster_semantic_activation_recheck(token))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_ADMISSION_DRIFT;
	if (!cluster_sf_peer_capability_record_snapshot(authenticated_peer_node_id, &capability))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_INVALID_INPUT;
	capability_pending = !capability.valid;
	cluster_gcs_block_acquire_stale_observe("peer.capability_valid", capability.valid, true, false);
	cluster_gcs_block_acquire_stale_observe("peer.capability_bits", capability.bits & PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1, PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1, !capability_pending && (capability.bits & PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1) == 0);
	cluster_gcs_block_acquire_stale_observe("peer.capability_generation", capability.generation, sampled_capability_generation, !capability_pending && capability.generation != sampled_capability_generation);
	if (!capability_pending
		&& ((capability.bits & PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1) == 0
			|| capability.generation != sampled_capability_generation))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_DRIFT;
	if (!semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
												   &current_members_hi, &current_epoch,
												   &current_coordinator_node))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE;
	if (SemanticActivationAckTable == NULL)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_UNAVAILABLE;
	proof_status = semantic_open_proof_snapshot(&table, &proof);
	if (proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN;
	if (proof_status == SEMANTIC_OPEN_PROOF_PENDING)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_REBIND_PENDING;
	if (proof_status == SEMANTIC_OPEN_PROOF_OBSERVATION_PENDING)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING;
	if (proof_status == SEMANTIC_OPEN_PROOF_INVALID)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
	cluster_gcs_block_acquire_stale_observe("peer.table_stage", table.stage, CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED, table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED);
	cluster_gcs_block_acquire_stale_observe("peer.table_flags", table.flags, CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE, table.flags != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE));
	cluster_gcs_block_acquire_stale_observe("peer.table_generation", table.record_generation, token->record_generation, table.record_generation != token->record_generation);
	cluster_gcs_block_acquire_stale_observe("peer.table_epoch", table.transition_epoch, token->formation_epoch, table.transition_epoch != token->formation_epoch);
	cluster_gcs_block_acquire_stale_observe("peer.table_source", table.source_feature_bitmap, source_bits, table.source_feature_bitmap != source_bits);
	cluster_gcs_block_acquire_stale_observe("peer.table_target", table.target_feature_bitmap, target_bits, table.target_feature_bitmap != target_bits);
	cluster_gcs_block_acquire_stale_observe("peer.table_rollback", table.rollback_feature_bitmap, 0, table.rollback_feature_bitmap != 0);
	cluster_gcs_block_acquire_stale_observe("peer.table_members_lo", table.expected_members_lo, current_members_lo, false);
	cluster_gcs_block_acquire_stale_observe("peer.table_members_hi", table.expected_members_hi, current_members_hi, false);
	if (table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_STAGE_MISMATCH;
	if (table.flags
		!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
			| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FLAGS_MISMATCH;
	if (table.record_generation != token->record_generation)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_RECORD_MISMATCH;
	if (table.transition_epoch != token->formation_epoch)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FORMATION_MISMATCH;
	if (table.source_feature_bitmap != source_bits || table.target_feature_bitmap != target_bits
		|| table.rollback_feature_bitmap != 0)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_FEATURE_MISMATCH;
	if (!semantic_activation_ack_member_present(
			table.expected_members_lo, table.expected_members_hi, authenticated_peer_node_id))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_PEER_ABSENT;
	if (!semantic_activation_ack_matches(&table.observed[authenticated_peer_node_id],
										 &table.expected[authenticated_peer_node_id]))
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_PEER_ROW_MISMATCH;

	local_capability_word = cluster_ic_local_capability_word();
	image_result = semantic_activation_ack_complete_image_check(
		&table, current_members_lo, current_members_hi, current_epoch, current_coordinator_node,
		cluster_node_id, local_capability_word);
	if (image_result != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH
		&& image_result != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING)
		return image_result;
	proof_status = semantic_open_proof_recheck(&proof);
	if (proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN;
	if (proof_status == SEMANTIC_OPEN_PROOF_OBSERVATION_PENDING)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING;
	if (proof_status == SEMANTIC_OPEN_PROOF_PENDING)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_REBIND_PENDING;
	if (proof_status != SEMANTIC_OPEN_PROOF_ORIGINAL && proof_status != SEMANTIC_OPEN_PROOF_REBOUND)
		return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_NOT_CURRENT;
	if (authenticated_boot != NULL && image_result == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH
		&& !capability_pending) {
		const SemanticActivationAckTuple *row = &table.observed[authenticated_peer_node_id];

		if (row->boot_id == 0 || row->boot_id == UINT64_MAX ||
			row->boot_id != row->admitted_incarnation)
			return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_PEER_ROW_MISMATCH;
		if (!cluster_semantic_activation_recheck(token))
			return CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_ADMISSION_DRIFT;
		*authenticated_boot = row->boot_id;
	}
	return capability_pending ? CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_NOT_READY
							  : image_result;
}

ClusterSemanticResourceXPeerOpenResult
cluster_semantic_activation_resource_x_peer_open_check(const ClusterSemanticAdmissionToken *token,
													   int32 authenticated_peer_node_id,
													   uint32 sampled_capability_generation)
{
	return cluster_semantic_activation_resource_x_peer_open_capture(token, authenticated_peer_node_id,
																	sampled_capability_generation, NULL);
}

bool
cluster_semantic_activation_resource_x_peer_open_matches(const ClusterSemanticAdmissionToken *token,
														 int32 authenticated_peer_node_id,
														 uint32 sampled_capability_generation)
{
	return cluster_semantic_activation_resource_x_peer_open_check(token, authenticated_peer_node_id,
																  sampled_capability_generation)
		   == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
}

void
cluster_semantic_activation_leave(ClusterSemanticAdmissionToken *token)
{
	int feature_index;

	if (token == NULL || !token->entered)
		return;
	if (SemanticActivationShmem == NULL || token->side > CLUSTER_SEMANTIC_TARGET_SIDE
		|| !semantic_activation_feature_index(token->feature_bit, &feature_index))
		ereport(PANIC,
				(errcode(ERRCODE_INTERNAL_ERROR), errmsg("semantic activation token is invalid"),
				 errhint("Retain the process and shared-memory state for diagnosis.")));

	HOLD_INTERRUPTS();
	semantic_activation_release_debt((ClusterSemanticAdmissionSide)token->side, feature_index);
	memset(token, 0, sizeof(*token));
	RESUME_INTERRUPTS();
}

Size
cluster_semantic_activation_shmem_size(void)
{
	return (MAXALIGN(sizeof(ClusterSemanticActivationShmem)) + CLUSTER_SURVIVOR_CONTROL_BYTES)
		   + MAXALIGN(sizeof(ClusterSemanticActivationUtilityMailboxShmem))
		   + MAXALIGN(sizeof(ClusterSemanticActivationAckTableV1))
		   + MAXALIGN(sizeof(ClusterSemanticActivationPgrdSnapshotShmem))
		   + MAXALIGN(sizeof(ClusterR4Bit22CutoverLatchShmem))
		   + MAXALIGN(sizeof(ClusterR4Bit22CutoverSeamShmem))
		   + MAXALIGN(sizeof(ClusterR4Bit22SourceCloseShmem)) + MAXALIGN(sizeof(pg_atomic_uint32))
		   + MAXALIGN(sizeof(ClusterNormalStartCompletion))
		   + MAXALIGN(sizeof(SemanticServingCompletion))
		   + MAXALIGN(sizeof(SemanticControlRebindShmem));
}

void
cluster_semantic_activation_shmem_init(void)
{
	bool gate_found;
	bool mailbox_found;
	bool ack_table_found;
	bool pgrd_snapshot_found;
	bool latch_found;
	bool seam_found;
	bool source_close_found;
	bool clean_start_found;
	bool normal_start_found;
	bool serving_found;
	bool rebind_found;
	int side;
	int feature_index;

	SemanticActivationShmem = (ClusterSemanticActivationShmem *)ShmemInitStruct(
		"pgrac cluster semantic activation gate",
		(MAXALIGN(sizeof(ClusterSemanticActivationShmem)) + CLUSTER_SURVIVOR_CONTROL_BYTES),
		&gate_found);
	/* Initialize the new tail exactly once, even if another original named
	 * allocation below fails. Attach/restart must not erase an in-flight callback. */
	if (SemanticActivationShmem != NULL && !gate_found) {
		ClusterSurvivorControl *c = cluster_semantic_survivor_shared_control();
		ClusterSurvivorLocalMailbox *m = (ClusterSurvivorLocalMailbox *)c->reserved;
		memset(c, 0, sizeof(*c));
		pg_atomic_init_u64(&m->word, 0);
		pg_atomic_init_u64(&m->invalidated_generation, 0);
		pg_atomic_init_u64(&m->reaped_generation, 0);
		pg_atomic_init_u64(&((ClusterSurvivorCloseRecord *)(c->reserved
			+ CLUSTER_SURVIVOR_CLOSE_OFFSET))->seq, 0);
	}
	SemanticActivationUtilityMailbox
		= (ClusterSemanticActivationUtilityMailboxShmem *)ShmemInitStruct(
			"pgrac cluster semantic activation utility mailbox",
			MAXALIGN(sizeof(ClusterSemanticActivationUtilityMailboxShmem)), &mailbox_found);
	SemanticActivationAckTable = (ClusterSemanticActivationAckTableV1 *)ShmemInitStruct(
		"pgrac cluster semantic activation ACK table",
		MAXALIGN(sizeof(ClusterSemanticActivationAckTableV1)), &ack_table_found);
	SemanticActivationPgrdSnapshot = (ClusterSemanticActivationPgrdSnapshotShmem *)ShmemInitStruct(
		"pgrac cluster semantic activation PGRD snapshot",
		MAXALIGN(sizeof(ClusterSemanticActivationPgrdSnapshotShmem)), &pgrd_snapshot_found);
	SemanticActivationBit22Latch = (ClusterR4Bit22CutoverLatchShmem *)ShmemInitStruct(
		"pgrac cluster r4 bit22 cutover latch", MAXALIGN(sizeof(ClusterR4Bit22CutoverLatchShmem)),
		&latch_found);
	SemanticActivationBit22Seam = (ClusterR4Bit22CutoverSeamShmem *)ShmemInitStruct(
		"pgrac cluster r4 bit22 cutover seam", MAXALIGN(sizeof(ClusterR4Bit22CutoverSeamShmem)),
		&seam_found);
	SemanticActivationBit22SourceClose = (ClusterR4Bit22SourceCloseShmem *)ShmemInitStruct(
		"pgrac cluster r4 bit22 source close", MAXALIGN(sizeof(ClusterR4Bit22SourceCloseShmem)),
		&source_close_found);
	SemanticActivationCleanStart
		= ShmemInitStruct("pgrac cluster semantic activation clean start",
						  MAXALIGN(sizeof(pg_atomic_uint32)), &clean_start_found);
	NormalStartCompletion
		= ShmemInitStruct("pgrac normal clean start completion",
						  MAXALIGN(sizeof(ClusterNormalStartCompletion)), &normal_start_found);
	SemanticServingReady
		= ShmemInitStruct("pgrac semantic ROOT serving completion",
						  MAXALIGN(sizeof(SemanticServingCompletion)), &serving_found);
	SemanticControlRebindState = ShmemInitStruct(
		"pgrac CONTROL rebind proof", MAXALIGN(sizeof(SemanticControlRebindShmem)), &rebind_found);
	if (SemanticControlRebindState != NULL && !rebind_found) {
		memset(SemanticControlRebindState, 0, sizeof(*SemanticControlRebindState));
		pg_atomic_init_u64(&SemanticControlRebindState->baseline_seq, 0);
		pg_atomic_init_u64(&SemanticControlRebindState->nonce, 0);
		pg_atomic_init_u64(&SemanticControlRebindState->read_seq, 0);
		pg_atomic_init_u64(&SemanticControlRebindState->completion_seq, 0);
		pg_atomic_init_u64(&SemanticControlRebindState->progress_seq, 0);
		memset(&semantic_control_rebind, 0, sizeof(semantic_control_rebind));
	}
	if (SemanticActivationShmem == NULL || SemanticActivationUtilityMailbox == NULL
		|| SemanticControlRebindState == NULL || SemanticActivationAckTable == NULL
		|| SemanticActivationPgrdSnapshot == NULL || SemanticActivationBit22Latch == NULL
		|| SemanticActivationBit22Seam == NULL || SemanticActivationBit22SourceClose == NULL
		|| SemanticActivationCleanStart == NULL || NormalStartCompletion == NULL
		|| SemanticServingReady == NULL)
		return;
	if (!serving_found) {
		memset(SemanticServingReady, 0, sizeof(*SemanticServingReady));
		pg_atomic_init_u64(&SemanticServingReady->publication_seq, 0);
		LWLockInitialize(&SemanticServingReady->open_publication_lock, LWTRANCHE_CLUSTER_RECONFIG);
		memset(&semantic_serving, 0, sizeof(semantic_serving));
	}
	if (!normal_start_found) {
		memset(NormalStartCompletion, 0, sizeof(*NormalStartCompletion));
		pg_atomic_init_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_UNCLASSIFIED);
	}
	if (!clean_start_found)
		pg_atomic_init_u32(SemanticActivationCleanStart, 0);
	if (!ack_table_found) {
		memset(SemanticActivationAckTable, 0, sizeof(*SemanticActivationAckTable));
		pg_atomic_init_u64(&SemanticActivationAckTable->publication_seq, 0);
	}
	if (!pgrd_snapshot_found) {
		memset(SemanticActivationPgrdSnapshot, 0, sizeof(*SemanticActivationPgrdSnapshot));
		pg_atomic_init_u64(&SemanticActivationPgrdSnapshot->publication_seq, 0);
		pg_atomic_init_u32(&SemanticActivationPgrdSnapshot->present, 0);
	}

	if (!gate_found) {
		memset(&semantic_activation_restart, 0, sizeof(semantic_activation_restart));
		memset(&semantic_activation_first_start, 0, sizeof(semantic_activation_first_start));
		pg_atomic_init_u64(&SemanticActivationShmem->record_cas_request_seq, 0);
		pg_atomic_init_u64(&SemanticActivationShmem->record_cas_completion_seq, 0);
		pg_atomic_init_u32(&SemanticActivationShmem->record_cas_result,
						   CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE);
		pg_atomic_init_u32(&SemanticActivationShmem->record_cas_request_kind,
						   CLUSTER_SEMANTIC_AUTHORITY_REQUEST_NONE);
		SemanticActivationShmem->record_cas_expected_generation = 0;
		SemanticActivationShmem->record_cas_expected_source_feature_bitmap = 0;
		memset(SemanticActivationShmem->record_cas_desired_bytes, 0,
			   sizeof(SemanticActivationShmem->record_cas_desired_bytes));
		pg_atomic_init_u64(&SemanticActivationShmem->admission_seq, 0);
		pg_atomic_init_u64(&SemanticActivationShmem->active_bits, 0);
		pg_atomic_init_u64(&SemanticActivationShmem->record_generation, 0);
		pg_atomic_init_u64(&SemanticActivationShmem->formation_epoch, 0);
		pg_atomic_init_u32(&SemanticActivationShmem->transition_closed, 1);
		for (side = 0; side < 2; side++) {
			for (feature_index = 0; feature_index < 64; feature_index++)
				pg_atomic_init_u32(&SemanticActivationShmem->inflight[side][feature_index], 0);
		}
	}
	if (!mailbox_found) {
		pg_atomic_init_u64(&SemanticActivationUtilityMailbox->utility_request_seq, 0);
		pg_atomic_init_u64(&SemanticActivationUtilityMailbox->utility_completion_seq, 0);
		pg_atomic_init_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
						   SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE);
		SemanticActivationUtilityMailbox->utility_action = CLUSTER_SEMANTIC_ENABLE_ALL;
		SemanticActivationUtilityMailbox->utility_source_feature_bitmap = 0;
		SemanticActivationUtilityMailbox->utility_target_feature_bitmap = 0;
		SemanticActivationUtilityMailbox->utility_rollback_feature_bitmap = 0;
		SemanticActivationUtilityMailbox->utility_expected_record_generation = 0;
		pg_atomic_init_u32(&SemanticActivationUtilityMailbox->utility_result,
						   CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE);
		SemanticActivationUtilityMailbox->utility_result_feature_bit = 0;
		SemanticActivationUtilityMailbox->utility_result_expected_generation = 0;
	}
	if (!latch_found) {
		pg_atomic_init_u32(&SemanticActivationBit22Latch->active, 0);
		SemanticActivationBit22Latch->reserved = 0;
		pg_atomic_init_u64(&SemanticActivationBit22Latch->transition_epoch, 0);
		pg_atomic_init_u64(&SemanticActivationBit22Latch->round_generation, 0);
	}
	if (!source_close_found) {
		pg_atomic_init_u32(&SemanticActivationBit22SourceClose->closed, 0);
		pg_atomic_init_u32(&SemanticActivationBit22SourceClose->writer_count, 0);
		pg_atomic_init_u64(&SemanticActivationBit22SourceClose->transition_epoch, 0);
		pg_atomic_init_u64(&SemanticActivationBit22SourceClose->prepare_generation, 0);
	}
	if (!seam_found) {
		pg_atomic_init_u32(&SemanticActivationBit22Seam->valid, 0);
		memset(&SemanticActivationBit22Seam->file_token, 0,
			   sizeof(SemanticActivationBit22Seam->file_token));
		memset(SemanticActivationBit22Seam->round_sha, 0,
			   sizeof(SemanticActivationBit22Seam->round_sha));
		memset(&SemanticActivationBit22Seam->round, 0, sizeof(SemanticActivationBit22Seam->round));
	}
}

/*
 * cluster_r4_bit22_cutover_active -- RF-ROOT P7 (contract §B, follow-up contract
 *	②): the dual-path reader gate idiom anchor.  Lock-free atomic read; the
 *	census gate modeling recognizes this exact call as the gate.  Fail-closed:
 *	shmem absent (early startup / unattached) reads as pre-bit22.
 */
bool
cluster_r4_bit22_cutover_active(void)
{
	/* Reader gate: TARGET_BOOTSTRAP (1) and TARGET_VERIFIED (2) both
	 * select the root. */
	return SemanticActivationBit22Latch != NULL
		   && pg_atomic_read_u32(&SemanticActivationBit22Latch->active) != 0;
}

/*
 * cluster_r4_bit22_cutover_verified -- RF-ROOT P9 verification (implementation):
 * serving/admission gate.  Only TARGET_VERIFIED (2) — the phase-4 CF(S)
 * strong revalidation succeeded — allows ordinary serving.
 */
bool
cluster_r4_bit22_cutover_verified(void)
{
	return SemanticActivationBit22Latch != NULL
		   && pg_atomic_read_u32(&SemanticActivationBit22Latch->active)
				  == CLUSTER_R4_BIT22_TARGET_VERIFIED;
}

/*
 * cluster_r4_bit22_cutover_latch_verify -- RF-ROOT P9 verification (implementation):
 * upgrade TARGET_BOOTSTRAP -> TARGET_VERIFIED once the phase-4 CF(S)
 * strong revalidation of the ACTIVE root succeeded.  Idempotent; a latch
 * at SOURCE (not yet restored) is left untouched.
 */
bool
cluster_r4_bit22_cutover_latch_verify(void)
{
	uint32 expected;

	if (SemanticActivationBit22Latch == NULL)
		return false;
	expected = CLUSTER_R4_BIT22_TARGET_BOOTSTRAP;
	if (!pg_atomic_compare_exchange_u32(&SemanticActivationBit22Latch->active, &expected,
										CLUSTER_R4_BIT22_TARGET_VERIFIED))
		return false;
	return true;
}

/*
 * cluster_r4_bit22_cutover_latch_apply -- the one-shot latch setter.  Wired
 *	by the bit22 first-open round (contract §E): a node latches when its
 *	cutover FSM reaches OPEN_APPLIED bound to the round identity.  The 0->1
 *	CAS is the publication: only the winning call records the round identity
 *	(identity fields are observability-only; the gate reads `active` alone),
 *	so a losing apply never overwrites the bound round.  Monotonic: a second
 *	apply (any round) is rejected.  Returns true iff this call flipped the
 *	latch.
 *
 *	contract follow-up contract ②: the runtime census self-check moved HERE from
 *	the activate proof (recovery_duty.c) — census GREEN is the POST-bit22
 *	proof, so it binds INSIDE the cutover round: the round must close every
 *	KNOWN-DEFERRED correctness site (hw_remaster) before the latch flips.
 *	While any deferred site remains the apply is refused (fail-closed).
 */
bool
cluster_r4_bit22_cutover_latch_apply(uint64 transition_epoch, uint64 round_generation)
{
	uint32 expected = CLUSTER_R4_BIT22_SOURCE;

	/* RF-ROOT P9 verification: a fresh cluster's bit22 round legitimately
	 * runs at formation epoch 0 (no R4 history); only the round
	 * generation must be nonzero. */
	if (SemanticActivationBit22Latch == NULL || round_generation == 0)
		return false;
	if (!cluster_wal_state_correctness_census_ok())
		return false;
	/* RF-ROOT P9 verification (contract): idempotent apply.  The coordinator and
	 * every member latch at OPEN_APPLIED; exactly one 0->1 CAS wins and
	 * the losers must still publish their observed+ACK or the round stalls
	 * waiting on them.  When the latch is ALREADY set the identity is
	 * authoritative: a same-round apply returns true (publication
	 * completed), a different round fails closed — and the identity is NOT
	 * rewritten (a wrong-round apply must not pollute the bound round; the
	 * short re-read tolerates a winner between its CAS and its identity
	 * write).  When unset, the identity is written before the CAS so a CAS
	 * loser reads back either its own value (winner not yet overwritten)
	 * or the same-round winner's — both match.  Cross-round concurrent
	 * applies cannot occur (cutover rounds are driver-serialized). */
	if (pg_atomic_read_u32(&SemanticActivationBit22Latch->active) != 0) {
		int i;

		if (pg_atomic_read_u64(&SemanticActivationBit22Latch->transition_epoch) == transition_epoch
			&& pg_atomic_read_u64(&SemanticActivationBit22Latch->round_generation)
				   == round_generation)
			return true;
		for (i = 0; i < 8; i++) {
			pg_read_barrier();
			if (pg_atomic_read_u64(&SemanticActivationBit22Latch->transition_epoch)
					== transition_epoch
				&& pg_atomic_read_u64(&SemanticActivationBit22Latch->round_generation)
					   == round_generation)
				return true;
		}
		return false;
	}
	pg_atomic_write_u64(&SemanticActivationBit22Latch->transition_epoch, transition_epoch);
	pg_atomic_write_u64(&SemanticActivationBit22Latch->round_generation, round_generation);
	pg_write_barrier();
	if (pg_atomic_compare_exchange_u32(&SemanticActivationBit22Latch->active, &expected,
									   CLUSTER_R4_BIT22_TARGET_BOOTSTRAP))
		return true;
	return pg_atomic_read_u64(&SemanticActivationBit22Latch->transition_epoch) == transition_epoch
		   && pg_atomic_read_u64(&SemanticActivationBit22Latch->round_generation)
				  == round_generation;
}

/*
 * cluster_r4_bit22_source_writer_enter -- RF-ROOT P9 verification (implementation):
 * a wal-state registry writer (telemetry / checkpoint / FPW / thread
 * open-close / STOPPED) enters its critical section.  Refused once the
 * source is closed (the cutover BARRIER): the slot freezes as-is.
 * Fail-closed: absent shmem (early startup) refuses.
 */
bool
cluster_r4_bit22_source_writer_enter(void)
{
	if (SemanticActivationBit22SourceClose == NULL
		|| pg_atomic_read_u32(&SemanticActivationBit22SourceClose->closed) != 0)
		return false;
	pg_atomic_fetch_add_u32(&SemanticActivationBit22SourceClose->writer_count, 1);
	return true;
}

/*
 * cluster_r4_bit22_source_writer_leave -- RF-ROOT P9 verification (implementation):
 * leave the writer critical section (pairs with enter).
 */
void
cluster_r4_bit22_source_writer_leave(void)
{
	if (SemanticActivationBit22SourceClose == NULL)
		return;
	pg_atomic_fetch_sub_u32(&SemanticActivationBit22SourceClose->writer_count, 1);
}

/*
 * cluster_r4_bit22_source_close_begin -- RF-ROOT P9 verification (implementation):
 * freeze the local source for the cutover round (closed=1 + round
 * identity).  Idempotent for the same round; a different round while
 * closed is refused.  The caller then waits for writer_count==0.
 */
bool
cluster_r4_bit22_source_close_begin(uint64 transition_epoch, uint64 prepare_generation)
{
	uint32 expected = 0;

	if (SemanticActivationBit22SourceClose == NULL || prepare_generation == 0)
		return false;
	if (pg_atomic_read_u32(&SemanticActivationBit22SourceClose->closed) != 0)
		return pg_atomic_read_u64(&SemanticActivationBit22SourceClose->transition_epoch)
				   == transition_epoch
			   && pg_atomic_read_u64(&SemanticActivationBit22SourceClose->prepare_generation)
					  == prepare_generation;
	pg_atomic_write_u64(&SemanticActivationBit22SourceClose->transition_epoch, transition_epoch);
	pg_atomic_write_u64(&SemanticActivationBit22SourceClose->prepare_generation,
						prepare_generation);
	pg_write_barrier();
	return pg_atomic_compare_exchange_u32(&SemanticActivationBit22SourceClose->closed, &expected,
										  1);
}

/*
 * cluster_r4_bit22_source_close_current -- RF-ROOT P9 verification (implementation):
 * is the source frozen for exactly this round?
 */
bool
cluster_r4_bit22_source_close_current(uint64 transition_epoch, uint64 prepare_generation)
{
	return SemanticActivationBit22SourceClose != NULL
		   && pg_atomic_read_u32(&SemanticActivationBit22SourceClose->closed) != 0
		   && pg_atomic_read_u64(&SemanticActivationBit22SourceClose->transition_epoch)
				  == transition_epoch
		   && pg_atomic_read_u64(&SemanticActivationBit22SourceClose->prepare_generation)
				  == prepare_generation;
}

/*
 * cluster_r4_bit22_cutover_begin -- RF-ROOT P7 (contract, step ④c): the
 * round DRIVER entry.  Coordinator backend calls this with the constructed
 * migration image + round: create_prepared (root PREPARED), round sha,
 * seam stage, then publishes the PREPARED-stage ACK-table image and sends
 * the PREPARED REQUEST to the members — skipping the R4 SAMPLE/BARRIER
 * four-member stages (W6 clause 3 needs only the PREPARED CLOSED-ACK).
 * Member expected-tuples are filled by actively sampling each member's
 * admitted incarnation + capability (IC) — no SAMPLE round needed.  The
 * member side applies the parameterized PREPARED check (step ④a), ACKs,
 * and the coordinator's open_applied_advance (step ②) takes over once the
 * CLOSED-ACK is COMPLETE.
 */
bool
cluster_r4_bit22_cutover_begin(const ClusterControlRootMigrationImage *image,
							   const ClusterControlRootMigrationRoundV1 *round)
{
	ClusterControlRootFileToken token;
	ClusterSemanticActivationAckTableV1 table;
	SemanticActivationAckPendingSend pending;
	ClusterSemanticActivationAckWireV1 request;
	SemanticActivationAckTuple self;
	SemanticActivationAdmissionSnapshot snapshot;
	ClusterControlRootResult create_result;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	uint32 local_capability_word;
	int32 current_coordinator_node;
	uint8 sha[PG_SHA256_DIGEST_LENGTH];
	int node;

	if (round == NULL
		|| (round->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| SemanticActivationAckTable == NULL || SemanticActivationBit22Seam == NULL
		|| !semantic_activation_snapshot(&snapshot)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != current_coordinator_node || round->transition_epoch != current_epoch
		|| round->admitted_bitmap_low != current_members_lo
		|| round->admitted_bitmap_high != current_members_hi || round->prepare_generation == 0)
		return false;

	/* RF-ROOT P9 verification (implementation): source-close BARRIER first.  Freeze
	 * the local wal-state writers and wait for in-flight writers to drain
	 * (bounded); the all-member BARRIER then freezes every node's source.
	 * The migration image is built ONLY after the all-member BARRIER
	 * COMPLETE (LMON tick, bit22_advance), so ACTIVE slots are provably
	 * quiesced — no offline STOPPED requirement. */
	if (!cluster_r4_bit22_source_close_begin(round->transition_epoch, round->prepare_generation))
		return false;
	{
		int i;

		for (i = 0; i < 1000; i++) {
			if (pg_atomic_read_u32(&SemanticActivationBit22SourceClose->writer_count) == 0)
				break;
			pg_usleep(5000L); /* 5 ms; up to ~5 s */
		}
		if (pg_atomic_read_u32(&SemanticActivationBit22SourceClose->writer_count) != 0)
			return false;
	}

	memset(&table, 0, sizeof(table));
	table.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER;
	table.coordinator_node = (uint32)cluster_node_id;
	table.round_nonce = 1; /* provisional: the real nonce comes from
							* create_prepared at the BARRIER COMPLETE */
	table.transition_epoch = round->transition_epoch;
	table.record_generation = round->prepare_generation;
	table.expected_members_lo = round->admitted_bitmap_low;
	table.expected_members_hi = round->admitted_bitmap_high;
	table.source_feature_bitmap = round->source_feature_bitmap;
	table.target_feature_bitmap = round->target_feature_bitmap;
	table.rollback_feature_bitmap = 0;
	table.capability_sample_digest = round->capability_sample_digest;
	table.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID;
	local_capability_word = cluster_ic_local_capability_word();
	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		SemanticActivationAckTuple remote;
		uint32 peer_word;
		uint32 peer_gen;

		if (!semantic_activation_ack_member_present(current_members_lo, current_members_hi, node))
			continue;
		if (node == cluster_node_id) {
			if (!semantic_activation_ack_self_tuple(
					node, local_capability_word, round->transition_epoch, round->prepare_generation,
					&table.expected[node]))
				return false;
			continue;
		}
		memset(&remote, 0, sizeof(remote));
		remote.node_id = (uint32)node;
		remote.boot_id = cluster_membership_get_last_admitted_incarnation(node);
		remote.admitted_incarnation = remote.boot_id;
		if (remote.boot_id == 0
			|| !cluster_sf_peer_capability_word_sample(
				node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS, &peer_word, &peer_gen)
			|| peer_gen == 0)
			return false;
		remote.control_connection_generation = (uint64)peer_gen;
		remote.capability_word = peer_word;
		remote.capability_generation = (uint64)peer_gen;
		remote.transition_epoch = round->transition_epoch;
		remote.record_generation = round->prepare_generation;
		table.expected[node] = remote;
	}
	/* RF-ROOT P9 verification / cold-formation (2026-08-19): the
	 * coordinator's own source-close completed inside this function, so its
	 * expected tuple is already its observed tuple — mark the coordinator
	 * self-observed in the BARRIER table.  Without this, observed can never
	 * equal expected (the coordinator never ACKs itself over the wire) and
	 * the BARRIER never reaches COMPLETE (observed 2-node run: BARRIER
	 * stalled at flags=0x1 forever).  Mirrors the R4 install (observed[0]
	 * = self at publish) and the OPEN_APPLIED stage (open_applied_begin). */
	if (cluster_node_id < 64)
		table.observed_members_lo = UINT64_C(1) << cluster_node_id;
	else
		table.observed_members_hi = UINT64_C(1) << (cluster_node_id - 64);
	table.observed[cluster_node_id] = table.expected[cluster_node_id];
	if (!semantic_activation_ack_table_publish(&table))
		return false;

	(void)request;
	(void)pending;
	(void)self;
	(void)create_result;
	(void)sha;
	(void)token;
	{
		SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;

		memset(origin, 0, sizeof(*origin));
		origin->unsent_members_lo = table.expected_members_lo & ~(UINT64_C(1) << cluster_node_id);
		origin->active = true;
	}
	/* RF-ROOT P9 verification: the BARRIER REQUEST is sent by the LMON
	 * tick — the ic msg-type gate rejects semantic-activation ACK
	 * messages from backend (SQL) senders; begin() only stages the
	 * origin, and bit22_advance() drains it. */
	return true;
}

/*
 * semantic_activation_ack_lmon_send_bit22_prepared_requests -- RF-ROOT P7
 * (contract step ④c): per-member PREPARED REQUEST send for the bit22 cutover
 * round — mirrors the R4 send_origin_requests loop with round-parameterized
 * validation (member set from the ACK table, target carries bit22; no
 * four-member hardcoding).  Returns true once every member has been sent;
 * a failed send invalidates the origin (retried by the driver).
 */
static bool
semantic_activation_ack_lmon_send_bit22_prepared_requests(uint32 stage)
{
	SemanticActivationAckRequestOrigin *origin = &semantic_activation_ack_local_request_origin;
	ClusterSemanticActivationAckTableV1 image;
	uint8 payload[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];

	if (!origin->active)
		return false;
	if (!semantic_activation_ack_table_snapshot(&image) || image.stage != stage
		|| image.round_nonce == 0 || image.record_generation == 0
		|| (image.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1) == 0
		|| image.expected_members_lo == 0 || image.expected_members_hi != 0
		|| image.capability_sample_digest == 0
		|| (image.flags & CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID) == 0) {
		semantic_activation_ack_lmon_invalidate_active();
		return false;
	}

	for (;;) {
		SemanticActivationAckPendingSend *pending = &origin->current;
		ClusterICSendResult send_result;
		uint64 member_bit;
		int32 node;

		if (pending->pending_members_lo == 0 && pending->pending_members_hi == 0) {
			for (node = 0; node < CLUSTER_MAX_NODES; node++) {
				member_bit = UINT64_C(1) << node;
				if ((origin->unsent_members_lo & member_bit) != 0)
					break;
			}
			if (node == CLUSTER_MAX_NODES)
				return true;
			memset(pending, 0, sizeof(*pending));
			pending->message.kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
			pending->message.stage = image.stage;
			pending->message.result = CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST;
			pending->message.coordinator_node = image.coordinator_node;
			pending->message.member_node = (uint32)node;
			pending->message.transition_epoch = image.transition_epoch;
			pending->message.record_generation = image.record_generation;
			pending->message.round_nonce = image.round_nonce;
			pending->message.source_feature_bitmap = image.source_feature_bitmap;
			pending->message.target_feature_bitmap = image.target_feature_bitmap;
			pending->message.rollback_feature_bitmap = image.rollback_feature_bitmap;
			pending->message.admitted_members_lo = image.expected_members_lo;
			pending->message.admitted_members_hi = image.expected_members_hi;
			pending->message.capability_sample_digest = image.capability_sample_digest;
			pending->pending_members_lo = member_bit;
			origin->unsent_members_lo &= ~member_bit;
		}

		node = (int32)pending->message.member_node;
		if (node < 0 || node >= CLUSTER_MAX_NODES || pending->invalidated) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}
		member_bit = UINT64_C(1) << node;
		if (pending->pending_members_hi != 0 || pending->pending_members_lo != member_bit
			|| pending->message.kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
			|| pending->message.stage != image.stage
			|| pending->message.result != CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
			|| pending->message.coordinator_node != image.coordinator_node
			|| pending->message.transition_epoch != image.transition_epoch
			|| pending->message.record_generation != image.record_generation
			|| pending->message.round_nonce != image.round_nonce
			|| pending->message.source_feature_bitmap != image.source_feature_bitmap
			|| pending->message.target_feature_bitmap != image.target_feature_bitmap
			|| pending->message.rollback_feature_bitmap != image.rollback_feature_bitmap
			|| pending->message.admitted_members_lo != image.expected_members_lo
			|| pending->message.admitted_members_hi != image.expected_members_hi
			|| pending->message.capability_sample_digest != image.capability_sample_digest
			|| !cluster_semantic_activation_ack_wire_encode(&pending->message, payload)) {
			semantic_activation_ack_lmon_invalidate_active();
			return false;
		}

		send_result = cluster_ic_send_envelope(PGRAC_IC_MSG_SEMANTIC_ACTIVATION_ACK_V1, node,
											   payload, sizeof(payload));
		{
			SemanticActivationAckSendResult disposition
				= semantic_activation_ack_pending_send_note_result(pending, node, send_result);

			if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_RETAINED)
				return true;
			if (disposition == SEMANTIC_ACTIVATION_ACK_SEND_INVALIDATED) {
				cluster_ic_tier1_close_peer(node,
											"semantic activation PREPARED request send failed");
				semantic_activation_ack_lmon_invalidate_active();
				return false;
			}
			if (disposition != SEMANTIC_ACTIVATION_ACK_SEND_ADMITTED) {
				semantic_activation_ack_lmon_invalidate_active();
				return false;
			}
			/* ADMITTED: continue to the next member. */
		}
	}
}

/*
 * cluster_r4_bit22_cutover_seam_store -- RF-ROOT P7 (contract, step ②/④):
 * the round DRIVER stages the PREPARED root token + round sha + round copy
 * after create_prepared.  The coordinator LMON consumes the seam at the
 * OPEN_APPLIED advance.  One-shot per round: a later store re-stages (the
 * advance cross-checks transition_epoch vs the ACK table, so a stale seam
 * is inert).  Fail-closed on NULL/zero inputs.
 */
bool
cluster_r4_bit22_cutover_seam_store(const ClusterControlRootFileToken *file_token,
									const uint8 round_sha[PG_SHA256_DIGEST_LENGTH],
									const ClusterControlRootMigrationRoundV1 *round)
{
	if (SemanticActivationBit22Seam == NULL || file_token == NULL || round_sha == NULL
		|| round == NULL || file_token->file_txn_seq == 0
		|| semantic_activation_bytes_are_zero(round_sha, PG_SHA256_DIGEST_LENGTH))
		return false;
	SemanticActivationBit22Seam->file_token = *file_token;
	memcpy(SemanticActivationBit22Seam->round_sha, round_sha, PG_SHA256_DIGEST_LENGTH);
	SemanticActivationBit22Seam->round = *round;
	SemanticActivationBit22Seam->transition_epoch = round->transition_epoch;
	SemanticActivationBit22Seam->prepare_generation = round->prepare_generation;
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationBit22Seam->valid, 1);
	return true;
}

/*
 * One single-slot requester -> formation-LMON request/result mailbox. The
 * requester is ProcessUtility or the original first-start postmaster. The
 * state word is the publication fence: writers own WRITING, LMON alone
 * consumes PENDING, and only the publishing requester consumes COMPLETE.
 * This mailbox carries no PGSA bytes and cannot bypass QVOTEC.
 */
static bool
semantic_activation_utility_mailbox_submit(ClusterSemanticActivationAction action,
										   uint64 source_feature_bitmap,
										   uint64 target_feature_bitmap,
										   uint64 rollback_feature_bitmap,
										   uint64 expected_record_generation,
										   uint64 *out_request_seq)
{
	uint32 expected_state = SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE;
	uint64 request_seq;

	if (SemanticActivationUtilityMailbox == NULL || out_request_seq == NULL
		|| action < CLUSTER_SEMANTIC_ENABLE_ALL || action > CLUSTER_SEMANTIC_ROLLBACK_ABORT
		|| !pg_atomic_compare_exchange_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
										   &expected_state,
										   SEMANTIC_ACTIVATION_UTILITY_MAILBOX_WRITING))
		return false;

	request_seq = pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq);
	if (request_seq == UINT64_MAX) {
		pg_atomic_write_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
							SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE);
		return false;
	}

	request_seq++;
	SemanticActivationUtilityMailbox->utility_action = (uint32)action;
	SemanticActivationUtilityMailbox->utility_source_feature_bitmap = source_feature_bitmap;
	SemanticActivationUtilityMailbox->utility_target_feature_bitmap = target_feature_bitmap;
	SemanticActivationUtilityMailbox->utility_rollback_feature_bitmap = rollback_feature_bitmap;
	SemanticActivationUtilityMailbox->utility_expected_record_generation
		= expected_record_generation;
	pg_atomic_write_u64(&SemanticActivationUtilityMailbox->utility_request_seq, request_seq);
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
						SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING);
	*out_request_seq = request_seq;
	return true;
}

static bool
semantic_activation_utility_mailbox_poll(SemanticActivationUtilityRequest *out)
{
	uint64 request_seq;

	if (SemanticActivationUtilityMailbox == NULL || out == NULL
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING)
		return false;

	pg_read_barrier();
	request_seq = pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq);
	if (request_seq == 0
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_completion_seq) + 1
			   != request_seq
		|| SemanticActivationUtilityMailbox->utility_action > CLUSTER_SEMANTIC_ROLLBACK_ABORT)
		return false;

	out->request_seq = request_seq;
	out->action = (ClusterSemanticActivationAction)SemanticActivationUtilityMailbox->utility_action;
	out->source_feature_bitmap = SemanticActivationUtilityMailbox->utility_source_feature_bitmap;
	out->target_feature_bitmap = SemanticActivationUtilityMailbox->utility_target_feature_bitmap;
	out->rollback_feature_bitmap
		= SemanticActivationUtilityMailbox->utility_rollback_feature_bitmap;
	out->expected_record_generation
		= SemanticActivationUtilityMailbox->utility_expected_record_generation;
	return true;
}

static bool
semantic_activation_utility_mailbox_complete(uint64 request_seq,
											 ClusterSemanticActivationResult result,
											 uint64 feature_bit, uint64 expected_generation)
{
	if (SemanticActivationUtilityMailbox == NULL || request_seq == 0
		|| result < CLUSTER_SEMANTIC_ACTIVATION_OK || result > CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != request_seq)
		return false;

	pg_atomic_write_u32(&SemanticActivationUtilityMailbox->utility_result, (uint32)result);
	SemanticActivationUtilityMailbox->utility_result_feature_bit = feature_bit;
	SemanticActivationUtilityMailbox->utility_result_expected_generation = expected_generation;
	pg_atomic_write_u64(&SemanticActivationUtilityMailbox->utility_completion_seq, request_seq);
	pg_write_barrier();
	pg_atomic_write_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
						SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE);
	return true;
}

static bool
semantic_activation_utility_mailbox_poll_completion(uint64 request_seq,
													ClusterSemanticActivationRefusal *out_refusal)
{
	uint32 expected_state = SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE;

	if (SemanticActivationUtilityMailbox == NULL || request_seq == 0 || out_refusal == NULL
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_completion_seq)
			   != request_seq)
		return false;

	pg_read_barrier();
	out_refusal->result = (ClusterSemanticActivationResult)pg_atomic_read_u32(
		&SemanticActivationUtilityMailbox->utility_result);
	out_refusal->feature_bit = SemanticActivationUtilityMailbox->utility_result_feature_bit;
	out_refusal->expected_generation
		= SemanticActivationUtilityMailbox->utility_result_expected_generation;
	return pg_atomic_compare_exchange_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state,
										  &expected_state,
										  SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE);
}

static ClusterSemanticActivationResult
semantic_activation_utility_mailbox_wait(uint64 request_seq,
										 ClusterSemanticActivationRefusal *out_refusal)
{
	if (out_refusal == NULL || request_seq == 0) {
		semantic_activation_set_refusal(out_refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0, 0);
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	}

	for (;;) {
		if (semantic_activation_utility_mailbox_poll_completion(request_seq, out_refusal))
			return out_refusal->result;
		CHECK_FOR_INTERRUPTS();
		pg_usleep(CLUSTER_SEMANTIC_UTILITY_WAIT_STEP_US);
	}
}

static bool
semantic_activation_record_cas_mailbox_submit(
	uint64 expected_generation, uint64 expected_source_feature_bitmap,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq)
{
	ClusterSemanticActivationRecord desired;
	ClusterSemanticFormationBinding formation;

	if (expected_generation == UINT64_MAX || desired_bytes == NULL
		|| SemanticActivationUtilityMailbox == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES
		|| !cluster_semantic_activation_record_decode(desired_bytes, &desired, NULL)
		|| desired.record_generation != expected_generation + 1
		|| desired.coordinator_node != (uint32)cluster_node_id)
		return false;
	formation = (ClusterSemanticFormationBinding){
		.utility_request_seq
		= pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq),
		.formation_epoch = desired.transition_epoch,
		.coordinator_incarnation = desired.coordinator_incarnation,
		.expected_record_generation = expected_generation,
	};
	if (!semantic_activation_record_cas_formation_matches(&formation, &desired))
		return false;

	/* RECORD_CAS already carries epoch/incarnation in its durable desired
	 * image.  Reuse the utility result words for the pending utility sequence
	 * and a second incarnation copy, so utility-slot ABA and byte mutation are
	 * rejected without widening either shared mailbox. */
	SemanticActivationUtilityMailbox->utility_result_feature_bit = formation.utility_request_seq;
	SemanticActivationUtilityMailbox->utility_result_expected_generation
		= formation.coordinator_incarnation;
	return semantic_activation_authority_mailbox_submit(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS, expected_generation,
		expected_source_feature_bitmap, desired_bytes, out_request_seq);
}

static bool
semantic_activation_record_read_mailbox_submit(uint64 *out_request_seq)
{
	uint8 zero[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES] = { 0 };

	return semantic_activation_authority_mailbox_submit(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ, 0, 0, zero, out_request_seq);
}

static bool
semantic_activation_authority_mailbox_submit(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 expected_generation,
	uint64 expected_source_feature_bitmap,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq)
{
	uint64 request_seq;
	uint64 completion_seq;

	if (SemanticActivationShmem == NULL || desired_bytes == NULL || out_request_seq == NULL
		|| (request_kind != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
			&& request_kind != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR
			&& request_kind != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ
			&& request_kind != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ))
		return false;

	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq != completion_seq || request_seq == UINT64_MAX)
		return false;

	SemanticActivationShmem->record_cas_expected_generation = expected_generation;
	SemanticActivationShmem->record_cas_expected_source_feature_bitmap
		= expected_source_feature_bitmap;
	memcpy(SemanticActivationShmem->record_cas_desired_bytes, desired_bytes,
		   sizeof(SemanticActivationShmem->record_cas_desired_bytes));
	pg_atomic_write_u32(&SemanticActivationShmem->record_cas_request_kind, request_kind);
	pg_write_barrier();
	request_seq++;
	pg_atomic_write_u64(&SemanticActivationShmem->record_cas_request_seq, request_seq);
	*out_request_seq = request_seq;
	/* Notify only after the exact request is visible to its original owner. */
	cluster_qvotec_wakeup();
	return true;
}

/* Reconstruct the exact member-local PGRD read binding from the current R4
 * PREPARED carrier.  The authority mailbox already stores the round nonce in
 * expected_source_feature_bitmap; the remaining identity is re-derived from
 * the current ACK table and local admitted incarnation on every poll. */
static bool
semantic_activation_member_pgrd_formation_binding(ClusterSemanticFormationBinding *out)
{
	ClusterSemanticActivationAckTableV1 table;
	SemanticActivationAckTuple self;

	if (semantic_activation_restart_pgrd_binding(out))
		return true;

	if (out == NULL || SemanticActivationShmem == NULL
		|| pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			   != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ
		|| !semantic_activation_ack_table_snapshot(&table)
		|| table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| table.source_feature_bitmap != 0
		|| table.target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| table.rollback_feature_bitmap != 0 || table.round_nonce == 0
		|| table.round_nonce != SemanticActivationShmem->record_cas_expected_source_feature_bitmap
		|| cluster_node_id < 0 || cluster_node_id >= 4
		|| cluster_node_id == (int32)table.coordinator_node
		|| !semantic_activation_ack_member_prepared_image_current(&table, &self))
		return false;

	out->utility_request_seq = table.round_nonce;
	out->formation_epoch = table.transition_epoch;
	out->coordinator_incarnation = self.admitted_incarnation;
	out->expected_record_generation = table.record_generation;
	return out->coordinator_incarnation != 0;
}

static bool
semantic_activation_authority_request_formation_binding(
	ClusterSemanticAuthorityRequestKind request_kind, ClusterSemanticFormationBinding *out)
{
	ClusterSemanticActivationRecord desired;
	uint64 expected_generation;

	if (SemanticActivationShmem == NULL || SemanticActivationUtilityMailbox == NULL || out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind) != request_kind)
		return false;

	switch (request_kind) {
	case CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS:
		expected_generation = SemanticActivationShmem->record_cas_expected_generation;
		if (expected_generation == UINT64_MAX || cluster_node_id < 0
			|| cluster_node_id >= CLUSTER_MAX_NODES
			|| !cluster_semantic_activation_record_decode(
				SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
			|| desired.record_generation != expected_generation + 1
			|| desired.coordinator_node != (uint32)cluster_node_id
			|| desired.coordinator_incarnation
				   != SemanticActivationUtilityMailbox->utility_result_expected_generation)
			return false;
		out->utility_request_seq = SemanticActivationUtilityMailbox->utility_result_feature_bit;
		out->formation_epoch = desired.transition_epoch;
		out->coordinator_incarnation = desired.coordinator_incarnation;
		out->expected_record_generation = expected_generation;
		return true;
	case CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR:
	case CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ:
		if (request_kind == CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ
			&& semantic_activation_member_pgrd_formation_binding(out))
			return true;
		out->utility_request_seq
			= SemanticActivationShmem->record_cas_expected_source_feature_bitmap;
		out->formation_epoch = SemanticActivationUtilityMailbox->utility_result_feature_bit;
		out->coordinator_incarnation
			= SemanticActivationUtilityMailbox->utility_result_expected_generation;
		out->expected_record_generation
			= SemanticActivationUtilityMailbox->utility_expected_record_generation;
		return true;
	case CLUSTER_SEMANTIC_AUTHORITY_REQUEST_NONE:
	case CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ:
	default:
		return false;
	}
}

bool
cluster_semantic_activation_qvotec_poll_record_cas(ClusterSemanticActivationCasRequest *out)
{
	ClusterSemanticActivationRecord desired;
	ClusterSemanticFormationBinding formation;
	uint64 request_seq;
	uint64 completion_seq;

	if (SemanticActivationShmem == NULL || out == NULL)
		return false;

	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq == completion_seq || completion_seq == UINT64_MAX
		|| request_seq != completion_seq + 1)
		return false;

	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
		!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS)
		return false;
	if (!semantic_activation_authority_request_formation_binding(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS, &formation)
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| !semantic_activation_record_cas_formation_matches(&formation, &desired)) {
		(void)cluster_semantic_activation_qvotec_complete_record_cas(
			request_seq, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD);
		memset(out, 0, sizeof(*out));
		return false;
	}
	out->request_seq = request_seq;
	out->expected_generation = SemanticActivationShmem->record_cas_expected_generation;
	out->expected_source_feature_bitmap
		= SemanticActivationShmem->record_cas_expected_source_feature_bitmap;
	memcpy(out->desired_bytes, SemanticActivationShmem->record_cas_desired_bytes,
		   sizeof(out->desired_bytes));
	return true;
}

bool
cluster_semantic_activation_qvotec_complete_record_cas(uint64 request_seq,
													   ClusterSemanticActivationResult result)
{
	return semantic_activation_authority_mailbox_complete(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS, request_seq, result);
}

bool
cluster_semantic_activation_qvotec_poll_record_read(ClusterSemanticActivationReadRequest *out)
{
	uint64 request_seq;
	uint64 completion_seq;

	if (SemanticActivationShmem == NULL || out == NULL)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq == completion_seq || completion_seq == UINT64_MAX
		|| request_seq != completion_seq + 1)
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
		!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ)
		return false;
	out->request_seq = request_seq;
	return true;
}

bool
cluster_semantic_activation_qvotec_complete_record_read(
	uint64 request_seq, ClusterSemanticActivationResult result, bool implicit_open,
	const uint8 selected_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES])
{
	ClusterSemanticActivationRecord decoded;
	uint8 zero[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES] = { 0 };

	if (!semantic_activation_authority_mailbox_completion_matches(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ, request_seq)
		|| result < CLUSTER_SEMANTIC_ACTIVATION_OK || result > CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE
		|| (result == CLUSTER_SEMANTIC_ACTIVATION_OK
			&& (selected_bytes == NULL
				|| (implicit_open
					&& !semantic_activation_bytes_are_zero(selected_bytes, sizeof(zero)))
				|| (!implicit_open
					&& !cluster_semantic_activation_record_decode(selected_bytes, &decoded,
																  NULL)))))
		return false;

	memcpy(SemanticActivationShmem->record_cas_desired_bytes,
		   result == CLUSTER_SEMANTIC_ACTIVATION_OK ? selected_bytes : zero, sizeof(zero));
	SemanticActivationShmem->record_cas_expected_source_feature_bitmap
		= result == CLUSTER_SEMANTIC_ACTIVATION_OK && implicit_open ? 1 : 0;
	pg_write_barrier();
	return semantic_activation_authority_mailbox_complete(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ, request_seq, result);
}

static bool
semantic_activation_authority_mailbox_completion_matches(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 request_seq)
{
	uint64 current_request_seq;
	uint64 completion_seq;

	if (SemanticActivationShmem == NULL)
		return false;

	current_request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (current_request_seq != request_seq || completion_seq == UINT64_MAX
		|| completion_seq + 1 != request_seq)
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind) != request_kind)
		return false;
	return true;
}

static bool
semantic_activation_authority_mailbox_complete(ClusterSemanticAuthorityRequestKind request_kind,
											   uint64 request_seq,
											   ClusterSemanticActivationResult result)
{
	if (result < CLUSTER_SEMANTIC_ACTIVATION_OK || result > CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE
		|| !semantic_activation_authority_mailbox_completion_matches(request_kind, request_seq))
		return false;

	pg_atomic_write_u32(&SemanticActivationShmem->record_cas_result, (uint32)result);
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationShmem->record_cas_completion_seq, request_seq);
	/* Wake the original consumer only after its exact result is visible.
	 * The ordinary LMON tick remains the missed-notification backstop. */
	cluster_lmon_marker_complete_wakeup();
	return true;
}

static bool
semantic_activation_record_cas_mailbox_poll_completion(uint64 request_seq,
													   ClusterSemanticActivationResult *out_result)
{
	ClusterSemanticActivationRecord desired;
	ClusterSemanticFormationBinding formation;
	ClusterSemanticActivationResult result;

	if (out_result == NULL
		|| !semantic_activation_authority_mailbox_poll_completion(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS, request_seq, &result))
		return false;
	if (result == CLUSTER_SEMANTIC_ACTIVATION_OK
		&& (!semantic_activation_authority_request_formation_binding(
				CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS, &formation)
			|| !cluster_semantic_activation_record_decode(
				SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
			|| !semantic_activation_record_cas_formation_matches(&formation, &desired)))
		result = CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD;
	*out_result = result;
	return true;
}

static bool
semantic_activation_record_read_mailbox_poll_completion(
	uint64 request_seq, ClusterSemanticActivationReadCompletion *out)
{
	ClusterSemanticActivationResult result;

	if (out == NULL
		|| !semantic_activation_authority_mailbox_poll_completion(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ, request_seq, &result))
		return false;

	memset(out, 0, sizeof(*out));
	out->result = result;
	out->implicit_open = SemanticActivationShmem->record_cas_expected_source_feature_bitmap != 0;
	memcpy(out->selected_bytes, SemanticActivationShmem->record_cas_desired_bytes,
		   sizeof(out->selected_bytes));
	return true;
}

static bool
semantic_activation_authority_mailbox_poll_completion(
	ClusterSemanticAuthorityRequestKind request_kind, uint64 request_seq,
	ClusterSemanticActivationResult *out_result)
{
	if (SemanticActivationShmem == NULL || out_result == NULL
		|| pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq) != request_seq)
		return false;

	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind) != request_kind)
		return false;
	*out_result = (ClusterSemanticActivationResult)pg_atomic_read_u32(
		&SemanticActivationShmem->record_cas_result);
	return true;
}

bool
cluster_semantic_activation_undo_root_descriptor_mailbox_submit(
	const ClusterSemanticFormationBinding *formation, uint64 system_identifier,
	const uint8 desired_bytes[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES], uint64 *out_request_seq)
{
	if (formation == NULL || formation->utility_request_seq == 0
		|| formation->coordinator_incarnation == 0 || system_identifier == 0
		|| SemanticActivationUtilityMailbox == NULL
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != formation->utility_request_seq
		|| SemanticActivationUtilityMailbox->utility_expected_record_generation
			   != formation->expected_record_generation
		|| !cluster_semantic_activation_qvotec_pgrd_formation_matches(formation))
		return false;

	SemanticActivationUtilityMailbox->utility_result_feature_bit = formation->formation_epoch;
	SemanticActivationUtilityMailbox->utility_result_expected_generation
		= formation->coordinator_incarnation;
	return semantic_activation_authority_mailbox_submit(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR, system_identifier,
		formation->utility_request_seq, desired_bytes, out_request_seq);
}

bool
cluster_semantic_activation_qvotec_poll_undo_root_descriptor(ClusterUndoRootDescriptorRequest *out)
{
	uint64 request_seq;
	uint64 completion_seq;

	if (SemanticActivationShmem == NULL || out == NULL)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq == completion_seq || completion_seq == UINT64_MAX
		|| request_seq != completion_seq + 1)
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
		!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR)
		return false;
	out->request_seq = request_seq;
	out->system_identifier = SemanticActivationShmem->record_cas_expected_generation;
	memcpy(out->desired_bytes, SemanticActivationShmem->record_cas_desired_bytes,
		   sizeof(out->desired_bytes));
	if (out->system_identifier == 0
		|| !semantic_activation_authority_request_formation_binding(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR, &out->formation)
		|| !cluster_semantic_activation_qvotec_pgrd_formation_matches(&out->formation)) {
		(void)cluster_semantic_activation_qvotec_complete_undo_root_descriptor(
			request_seq, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD);
		memset(out, 0, sizeof(*out));
		return false;
	}
	return true;
}

bool
cluster_semantic_activation_qvotec_complete_undo_root_descriptor(
	uint64 request_seq, ClusterSemanticActivationResult result)
{
	return semantic_activation_authority_mailbox_complete(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR, request_seq, result);
}

bool
cluster_semantic_activation_undo_root_descriptor_mailbox_poll_completion(
	uint64 request_seq, ClusterSemanticActivationResult *out_result)
{
	return semantic_activation_authority_mailbox_poll_completion(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR, request_seq, out_result);
}

static bool
semantic_activation_undo_root_descriptor_read_mailbox_submit(
	const ClusterSemanticFormationBinding *formation, uint64 system_identifier,
	uint64 *out_request_seq)
{
	uint8 zero[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES] = { 0 };

	if (formation == NULL || formation->utility_request_seq == 0
		|| formation->coordinator_incarnation == 0 || system_identifier == 0
		|| SemanticActivationUtilityMailbox == NULL
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != formation->utility_request_seq
		|| SemanticActivationUtilityMailbox->utility_expected_record_generation
			   != formation->expected_record_generation
		|| !cluster_semantic_activation_qvotec_pgrd_formation_matches(formation))
		return false;
	SemanticActivationUtilityMailbox->utility_result_feature_bit = formation->formation_epoch;
	SemanticActivationUtilityMailbox->utility_result_expected_generation
		= formation->coordinator_incarnation;
	return semantic_activation_authority_mailbox_submit(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ, system_identifier,
		formation->utility_request_seq, zero, out_request_seq);
}

static bool
semantic_activation_member_pgrd_read_mailbox_submit(
	const ClusterSemanticActivationAckTableV1 *expected_table, uint64 *out_request_seq)
{
	ClusterSemanticActivationAckTableV1 current;
	SemanticActivationAckTuple self;
	uint8 zero[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES] = { 0 };
	uint64 system_identifier = GetSystemIdentifier();

	if (expected_table == NULL || out_request_seq == NULL || system_identifier == 0
		|| !semantic_activation_ack_table_snapshot(&current)
		|| memcmp(expected_table, &current, sizeof(current)) != 0
		|| current.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
		|| current.source_feature_bitmap != 0
		|| current.target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| current.rollback_feature_bitmap != 0 || current.round_nonce == 0 || cluster_node_id < 0
		|| cluster_node_id >= 4 || cluster_node_id == (int32)current.coordinator_node
		|| !semantic_activation_ack_member_prepared_image_current(&current, &self))
		return false;

	return semantic_activation_authority_mailbox_submit(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ, system_identifier,
		current.round_nonce, zero, out_request_seq);
}

bool
cluster_semantic_activation_qvotec_poll_undo_root_descriptor_read(
	ClusterUndoRootDescriptorReadRequest *out)
{
	uint64 request_seq;
	uint64 completion_seq;
	uint8 zero[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES] = { 0 };

	if (SemanticActivationShmem == NULL || out == NULL)
		return false;
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (request_seq == completion_seq || completion_seq == UINT64_MAX
		|| request_seq != completion_seq + 1)
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
		!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ)
		return false;
	out->request_seq = request_seq;
	out->system_identifier = SemanticActivationShmem->record_cas_expected_generation;
	if (out->system_identifier == 0
		|| !semantic_activation_authority_request_formation_binding(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ, &out->formation)
		|| !cluster_semantic_activation_qvotec_pgrd_formation_matches(&out->formation)) {
		(void)cluster_semantic_activation_qvotec_complete_undo_root_descriptor_read(
			request_seq, CLUSTER_UNDO_ROOT_DESCRIPTOR_HOLD, zero);
		memset(out, 0, sizeof(*out));
		return false;
	}
	return true;
}

static bool
semantic_activation_qvotec_formation_matches_expected(
	const ClusterSemanticFormationBinding *formation, uint64 utility_expected_record_generation,
	bool require_r4_admitted_basis)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;
	uint64 current_incarnation;

	if (formation == NULL || formation->utility_request_seq == 0
		|| formation->coordinator_incarnation == 0 || SemanticActivationUtilityMailbox == NULL
		|| SemanticActivationShmem == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != formation->utility_request_seq
		|| SemanticActivationUtilityMailbox->utility_expected_record_generation
			   != utility_expected_record_generation
		|| !cluster_qvotec_in_quorum())
		return false;

	current_epoch = cluster_epoch_get_current();
	current_incarnation = cluster_qvotec_get_self_incarnation();
	if (current_epoch != formation->formation_epoch
		|| current_incarnation != formation->coordinator_incarnation
		|| !semantic_activation_snapshot(&snapshot)
		|| snapshot.formation_epoch != formation->formation_epoch
		|| snapshot.record_generation != formation->expected_record_generation
		|| (require_r4_admitted_basis && !semantic_activation_r4_current_admitted_basis()))
		return false;

	return cluster_qvotec_in_quorum() && cluster_epoch_get_current() == current_epoch
		   && cluster_qvotec_get_self_incarnation() == current_incarnation;
}

static bool
semantic_activation_r4_initial_clean_cas_matches(const ClusterSemanticFormationBinding *formation,
												 const ClusterSemanticActivationRecord *desired,
												 uint64 utility_expected_record_generation)
{
	ClusterInitialCleanFormationSnapshot clean_before;
	ClusterInitialCleanFormationSnapshot clean_after;
	ClusterSemanticActivationAckTableV1 table;
	uint8 pgrd_before[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 pgrd_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 members_lo;
	uint64 members_hi;
	uint64 formation_epoch;
	uint64 capability_sample_digest;
	uint32 local_capability_word;
	uint32 expected_table_stage;
	uint64 expected_table_generation;
	int32 coordinator_node;
	int node;

	if (formation == NULL || desired == NULL || utility_expected_record_generation != 0
		|| desired->source_feature_bitmap != 0
		|| desired->target_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| desired->rollback_feature_bitmap != 0 || desired->capability_sample_digest == 0)
		return false;
	switch (desired->phase) {
	case CLUSTER_SEMANTIC_PHASE_PREPARE:
		if (desired->record_generation != 1)
			return false;
		expected_table_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE;
		expected_table_generation = desired->record_generation;
		break;
	case CLUSTER_SEMANTIC_PHASE_COMMIT:
		if (desired->record_generation != 2)
			return false;
		expected_table_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED;
		expected_table_generation = desired->record_generation - 1;
		break;
	case CLUSTER_SEMANTIC_PHASE_OPEN:
		if (desired->record_generation != 3)
			return false;
		expected_table_stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED;
		expected_table_generation = desired->record_generation - 1;
		break;
	default:
		return false;
	}

	if (cluster_grd_recovery_state_value() != GRD_RECOVERY_IDLE
		|| !semantic_activation_qvotec_formation_matches_expected(
			formation, utility_expected_record_generation, false)
		|| !cluster_reconfig_snapshot_initial_clean_formation(&clean_before)
		|| (clean_before.formation_marker_generation == 0
			&& clean_before.formation_epoch != CLUSTER_EPOCH_INITIAL)
		|| clean_before.members_lo != UINT64_C(0x0f) || clean_before.members_hi != 0
		|| clean_before.formation_epoch != desired->transition_epoch
		|| desired->admitted_members_lo != clean_before.members_lo
		|| desired->admitted_members_hi != clean_before.members_hi || desired->coordinator_node != 0
		|| desired->coordinator_incarnation != clean_before.admitted_incarnation[0]
		|| !semantic_activation_initial_clean_pgrd_mirror(pgrd_before)
		|| !semantic_activation_ack_table_snapshot(&table) || table.stage != expected_table_stage
		|| table.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| table.transition_epoch != desired->transition_epoch
		|| table.record_generation != expected_table_generation
		|| table.coordinator_node != desired->coordinator_node
		|| table.round_nonce != formation->utility_request_seq
		|| table.expected_members_lo != desired->admitted_members_lo
		|| table.expected_members_hi != desired->admitted_members_hi
		|| table.source_feature_bitmap != desired->source_feature_bitmap
		|| table.target_feature_bitmap != desired->target_feature_bitmap
		|| table.rollback_feature_bitmap != desired->rollback_feature_bitmap
		|| !semantic_activation_ack_current_authority(cluster_node_id, &members_lo, &members_hi,
													  &formation_epoch, &coordinator_node)
		|| members_lo != clean_before.members_lo || members_hi != clean_before.members_hi
		|| formation_epoch != clean_before.formation_epoch || coordinator_node != 0
		|| cluster_node_id != coordinator_node)
		return false;

	local_capability_word = cluster_ic_local_capability_word();
	if (!semantic_activation_ack_complete_image_current(&table, members_lo, members_hi,
														formation_epoch, coordinator_node,
														cluster_node_id, local_capability_word))
		return false;
	if (desired->phase == CLUSTER_SEMANTIC_PHASE_PREPARE) {
		if (table.capability_sample_digest != 0
			|| !semantic_activation_ack_sample_digest(&table, &capability_sample_digest)
			|| capability_sample_digest != desired->capability_sample_digest)
			return false;
	} else if (table.capability_sample_digest != desired->capability_sample_digest)
		return false;
	for (node = 0; node < 4; node++) {
		if (table.expected[node].admitted_incarnation != clean_before.admitted_incarnation[node]
			|| table.observed[node].admitted_incarnation != clean_before.admitted_incarnation[node])
			return false;
	}

	return cluster_grd_recovery_state_value() == GRD_RECOVERY_IDLE
		   && cluster_reconfig_snapshot_initial_clean_formation(&clean_after)
		   && semantic_activation_initial_clean_snapshot_equal(&clean_before, &clean_after)
		   && semantic_activation_initial_clean_pgrd_mirror(pgrd_after)
		   && memcmp(pgrd_before, pgrd_after, sizeof(pgrd_before)) == 0
		   && cluster_qvotec_in_quorum()
		   && cluster_epoch_get_current() == clean_before.formation_epoch;
}

/* RECORD_CAS keeps the utility episode's immutable starting generation while
 * each serial durable edge binds the generation it actually compares.  The
 * approved happy path currently reaches PREPARE(g+1) and COMMIT(g+2) only. */
/*
 * semantic_activation_bit22_cas_table_binding_matches -- RF-ROOT P9 verification
 *	closure (verified implementation): round-identity binding for the bit22 cutover
 *	round's RECORD_CAS requests.  The cutover round has no utility request;
 *	its CAS desired image must match the ACK table exactly (the table is
 *	the round's authoritative identity: begin() fills it from the round,
 *	every member ACKs it).  Phase/generation cross-check: a COMMIT desired
 *	stands one generation above the PREPARED table, an OPEN desired one
 *	generation above the COMMIT_APPLIED table.
 */
static bool
semantic_activation_bit22_cas_table_binding_matches(const ClusterSemanticActivationRecord *desired)
{
	ClusterSemanticActivationAckTableV1 table;
	uint64 expected_table_generation;

	if (desired == NULL || SemanticActivationAckTable == NULL
		|| !semantic_activation_ack_table_snapshot(&table)
		|| (table.target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1) == 0
		|| table.transition_epoch != desired->transition_epoch
		|| table.coordinator_node != desired->coordinator_node
		|| table.expected_members_lo != desired->admitted_members_lo
		|| table.expected_members_hi != desired->admitted_members_hi
		|| table.source_feature_bitmap != desired->source_feature_bitmap
		|| table.target_feature_bitmap != desired->target_feature_bitmap
		|| table.rollback_feature_bitmap != desired->rollback_feature_bitmap
		|| table.capability_sample_digest != desired->capability_sample_digest
		|| desired->coordinator_incarnation != cluster_qvotec_get_self_incarnation())
		return false;
	switch (desired->phase) {
	case CLUSTER_SEMANTIC_PHASE_PREPARE:
		/* RF-ROOT P9 verification (cold-formation): the bit22 round's
		 * PREPARE-record CAS (majority legacy-zero -> generation 1) is
		 * submitted at BARRIER COMPLETE, where the table still stands at
		 * the BARRIER stage and the PREPARE generation equals the table's
		 * generation (the round's P). */
		if (table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_BARRIER)
			return false;
		expected_table_generation = desired->record_generation;
		break;
	case CLUSTER_SEMANTIC_PHASE_COMMIT:
		if (table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED)
			return false;
		expected_table_generation = desired->record_generation - 1;
		break;
	case CLUSTER_SEMANTIC_PHASE_OPEN:
		if (table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED)
			return false;
		expected_table_generation = desired->record_generation - 1;
		break;
	default:
		return false;
	}
	return table.record_generation == expected_table_generation;
}

static bool
semantic_activation_record_cas_formation_matches(const ClusterSemanticFormationBinding *formation,
												 const ClusterSemanticActivationRecord *desired)
{
	uint64 utility_expected_record_generation;
	uint32 required_caps;
	bool require_r4_admitted_basis;

	if (formation == NULL || desired == NULL || formation->expected_record_generation == UINT64_MAX
		|| desired->record_generation != formation->expected_record_generation + 1
		|| desired->transition_epoch != formation->formation_epoch
		|| desired->coordinator_incarnation != formation->coordinator_incarnation
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| desired->coordinator_node != (uint32)cluster_node_id)
		return false;

	/* RF-ROOT P9 verification (verified implementation): the bit22 cutover round is
	 * SQL-driven and has NO utility request, so its RECORD_CAS requests
	 * (majority COMMIT(P+1) and majority OPEN(P+2)) cannot bind to the
	 * utility mailbox.  They bind to the ACK table's round identity
	 * instead — the table is constructed by begin() from the same round
	 * and every member ACKs it before the CAS is submitted. */
	if ((desired->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
		!= 0)
		return semantic_activation_bit22_cas_table_binding_matches(desired);

	if (!semantic_activation_ack_round_required_caps(
			desired->source_feature_bitmap, desired->target_feature_bitmap,
			desired->rollback_feature_bitmap, &required_caps)
		|| required_caps == 0 || SemanticActivationUtilityMailbox == NULL
		|| SemanticActivationUtilityMailbox->utility_action != CLUSTER_SEMANTIC_ENABLE_ALL
		|| SemanticActivationUtilityMailbox->utility_source_feature_bitmap
			   != desired->source_feature_bitmap
		|| SemanticActivationUtilityMailbox->utility_target_feature_bitmap
			   != desired->target_feature_bitmap
		|| SemanticActivationUtilityMailbox->utility_rollback_feature_bitmap
			   != desired->rollback_feature_bitmap)
		return false;
	require_r4_admitted_basis
		= desired->source_feature_bitmap == 0
		  && desired->target_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;

	switch (desired->phase) {
	case CLUSTER_SEMANTIC_PHASE_PREPARE:
		utility_expected_record_generation = formation->expected_record_generation;
		break;
	case CLUSTER_SEMANTIC_PHASE_COMMIT:
		if (formation->expected_record_generation == 0)
			return false;
		utility_expected_record_generation = formation->expected_record_generation - 1;
		break;
	case CLUSTER_SEMANTIC_PHASE_OPEN:
		/* RF-ROOT P9 verification (verified implementation): the bit22 cutover
		 * round's OPEN record (majority OPEN(P+2)) is the durable Target
		 * OPEN proof the latch restore keys on.  OPEN is COMMIT+1 =
		 * PREPARE+2, so the utility side's expected generation is
		 * expected - 2. */
		if (formation->expected_record_generation < 2)
			return false;
		utility_expected_record_generation = formation->expected_record_generation - 2;
		break;
	default:
		return false;
	}

	if (!require_r4_admitted_basis)
		return semantic_activation_qvotec_formation_matches_expected(
			formation, utility_expected_record_generation, false);
	if (semantic_activation_qvotec_formation_matches_expected(
			formation, utility_expected_record_generation, true))
		return true;
	return semantic_activation_r4_initial_clean_cas_matches(formation, desired,
															utility_expected_record_generation);
}

bool
cluster_semantic_activation_qvotec_pgrd_formation_matches(
	const ClusterSemanticFormationBinding *formation)
{
	ClusterSemanticFormationBinding member_binding;
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;
	uint64 current_incarnation;

	if (formation == NULL || formation->utility_request_seq == 0
		|| formation->coordinator_incarnation == 0 || SemanticActivationShmem == NULL
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| !cluster_qvotec_in_quorum())
		return false;

	memset(&member_binding, 0, sizeof(member_binding));
	if (semantic_activation_member_pgrd_formation_binding(&member_binding)
		&& member_binding.utility_request_seq == formation->utility_request_seq
		&& member_binding.formation_epoch == formation->formation_epoch
		&& member_binding.coordinator_incarnation == formation->coordinator_incarnation
		&& member_binding.expected_record_generation == formation->expected_record_generation) {
		current_epoch = cluster_epoch_get_current();
		current_incarnation = cluster_qvotec_get_self_incarnation();
		return current_epoch == formation->formation_epoch
			   && current_incarnation == formation->coordinator_incarnation
			   && cluster_qvotec_in_quorum() && cluster_epoch_get_current() == current_epoch
			   && cluster_qvotec_get_self_incarnation() == current_incarnation;
	}

	if (SemanticActivationUtilityMailbox == NULL
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != formation->utility_request_seq
		|| SemanticActivationUtilityMailbox->utility_action != CLUSTER_SEMANTIC_ENABLE_ALL
		|| SemanticActivationUtilityMailbox->utility_source_feature_bitmap != 0
		|| SemanticActivationUtilityMailbox->utility_target_feature_bitmap
			   != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| SemanticActivationUtilityMailbox->utility_rollback_feature_bitmap != 0
		|| SemanticActivationUtilityMailbox->utility_expected_record_generation
			   != formation->expected_record_generation)
		return false;

	current_epoch = cluster_epoch_get_current();
	current_incarnation = cluster_qvotec_get_self_incarnation();
	if (current_epoch != formation->formation_epoch
		|| current_incarnation != formation->coordinator_incarnation
		|| !semantic_activation_snapshot(&snapshot)
		|| snapshot.formation_epoch != formation->formation_epoch
		|| snapshot.record_generation != formation->expected_record_generation
		|| snapshot.active_bits != 0 || snapshot.transition_closed)
		return false;

	return cluster_qvotec_in_quorum() && cluster_epoch_get_current() == current_epoch
		   && cluster_qvotec_get_self_incarnation() == current_incarnation;
}

bool
cluster_semantic_activation_qvotec_complete_undo_root_descriptor_read(
	uint64 request_seq, ClusterUndoRootDescriptorState state,
	const uint8 selected_bytes[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	ClusterUndoRootDescriptorV1 descriptor;
	uint8 zero[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES] = { 0 };
	uint64 system_identifier;

	if (!semantic_activation_authority_mailbox_completion_matches(
			CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ, request_seq)
		|| state < CLUSTER_UNDO_ROOT_DESCRIPTOR_UNPROVISIONED
		|| state > CLUSTER_UNDO_ROOT_DESCRIPTOR_HOLD || selected_bytes == NULL)
		return false;
	system_identifier = SemanticActivationShmem->record_cas_expected_generation;
	if ((state == CLUSTER_UNDO_ROOT_DESCRIPTOR_UNPROVISIONED
		 && !semantic_activation_bytes_are_zero(selected_bytes, sizeof(zero)))
		|| (state == CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
			&& (cluster_undo_root_descriptor_decode(selected_bytes, system_identifier, &descriptor)
					!= CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
				|| descriptor.descriptor_incarnation != 1
				|| descriptor.root_kind != CLUSTER_UNDO_ROOT_KIND_SHARED
				|| descriptor.owner_node != -1)))
		return false;

	memcpy(SemanticActivationShmem->record_cas_desired_bytes,
		   state == CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID ? selected_bytes : zero, sizeof(zero));
	pg_write_barrier();
	return semantic_activation_authority_mailbox_complete(
		CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ, request_seq,
		(ClusterSemanticActivationResult)state);
}

static bool
semantic_activation_undo_root_descriptor_read_mailbox_poll_completion(
	uint64 request_seq, ClusterUndoRootDescriptorReadCompletion *out)
{
	uint32 state;

	if (SemanticActivationShmem == NULL || out == NULL
		|| pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq) != request_seq)
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
		!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ)
		return false;
	state = pg_atomic_read_u32(&SemanticActivationShmem->record_cas_result);
	if (state > CLUSTER_UNDO_ROOT_DESCRIPTOR_HOLD)
		return false;
	out->state = (ClusterUndoRootDescriptorState)state;
	memcpy(out->selected_bytes, SemanticActivationShmem->record_cas_desired_bytes,
		   sizeof(out->selected_bytes));
	return true;
}

static bool
semantic_activation_lmon_submit_pgrd_candidate(
	const uint8 candidate[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	const ClusterSemanticFormationBinding *formation, uint64 system_identifier,
	uint64 *out_request_seq)
{
	ClusterUndoRootDescriptorV1 descriptor;
	uint64 request_seq;

	if (candidate == NULL || system_identifier == 0 || out_request_seq == NULL
		|| cluster_undo_root_descriptor_decode(candidate, system_identifier, &descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| descriptor.descriptor_incarnation != 1
		|| descriptor.root_kind != CLUSTER_UNDO_ROOT_KIND_SHARED || descriptor.owner_node != -1)
		return false;

	if (!cluster_semantic_activation_undo_root_descriptor_mailbox_submit(
			formation, system_identifier, candidate, &request_seq))
		return false;
	memcpy(semantic_activation_lmon_pgrd_candidate, candidate,
		   sizeof(semantic_activation_lmon_pgrd_candidate));
	semantic_activation_lmon_pgrd_candidate_request_seq = request_seq;
	*out_request_seq = request_seq;
	return true;
}

static pg_attribute_unused() bool
semantic_activation_lmon_submit_pgrd_exact_retry(const char *root_directory,
												 const ClusterSemanticFormationBinding *formation,
												 uint64 system_identifier, uint64 *out_request_seq)
{
	uint8 candidate[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

	if (cluster_undo_smgr_root_descriptor_read_candidate(root_directory, candidate)
		!= CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT)
		return false;
	return semantic_activation_lmon_submit_pgrd_candidate(candidate, formation, system_identifier,
														  out_request_seq);
}

static bool
semantic_activation_lmon_shared_pgrd_root_directory(char root_directory[MAXPGPATH])
{
	int path_len;

	if (root_directory == NULL || cluster_shared_data_dir == NULL
		|| cluster_shared_data_dir[0] == '\0')
		return false;
	path_len = snprintf(root_directory, MAXPGPATH, "%s/pg_undo", cluster_shared_data_dir);
	return path_len >= 0 && path_len < MAXPGPATH;
}

static bool
semantic_activation_lmon_publish_fresh_shared_pgrd(const char *root_directory,
												   const ClusterSemanticFormationBinding *formation,
												   uint64 system_identifier,
												   uint64 *out_request_seq)
{
	ClusterUndoRootDescriptorV1 descriptor;
	ClusterUndoSmgrRootMirrorState publish_state;
	uint8 desired[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

	if (root_directory == NULL || system_identifier == 0 || out_request_seq == NULL)
		return false;
	memset(&descriptor, 0, sizeof(descriptor));
	descriptor.descriptor_incarnation = 1;
	descriptor.root_kind = CLUSTER_UNDO_ROOT_KIND_SHARED;
	descriptor.owner_node = -1;
	descriptor.root_ordinal = 0;
	descriptor.system_identifier = system_identifier;
	if (!cluster_undo_root_namespace_id(descriptor.descriptor_incarnation, descriptor.root_ordinal,
										&descriptor.namespace_id)
		|| !pg_strong_random(descriptor.root_uuid, sizeof(descriptor.root_uuid))
		|| !cluster_undo_root_descriptor_encode(&descriptor, desired))
		return false;
	publish_state = cluster_undo_smgr_root_descriptor_publish(root_directory, desired);
	if (publish_state != CLUSTER_UNDO_SMGR_ROOT_MIRROR_PUBLISHED
		&& publish_state != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT)
		return false;

	return semantic_activation_lmon_submit_pgrd_candidate(desired, formation, system_identifier,
														  out_request_seq);
}

void
cluster_semantic_activation_register(const ClusterSemanticActivationDescriptor *descriptor)
{
	int feature_index;
	int index;

	if (descriptor == NULL || descriptor->name == NULL || descriptor->name[0] == '\0'
		|| !semantic_activation_feature_bit_index(descriptor->feature_bit, &feature_index)
		|| descriptor->required_hello_caps == 0 || descriptor->pre_prepare_readiness == NULL
		|| descriptor->close_source_admission == NULL
		|| descriptor->source_logical_debt_zero == NULL || descriptor->source_transport_zero == NULL
		|| descriptor->prepare_target == NULL || descriptor->apply_target_closed == NULL
		|| descriptor->revert_source_closed == NULL || descriptor->open_target_admission == NULL)
		ereport(FATAL, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("invalid semantic activation descriptor")));

	if (SemanticActivationDescriptors[feature_index] != NULL) {
		if (SemanticActivationDescriptors[feature_index] == descriptor)
			return;
		ereport(FATAL, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("duplicate semantic activation feature bit")));
	}
	for (index = 0; index < 64; index++) {
		const ClusterSemanticActivationDescriptor *registered
			= SemanticActivationDescriptors[index];

		if (registered != NULL && strcmp(registered->name, descriptor->name) == 0)
			ereport(FATAL, (errcode(ERRCODE_INTERNAL_ERROR),
							errmsg("duplicate semantic activation feature name")));
	}
	SemanticActivationDescriptors[feature_index] = descriptor;
}

const ClusterSemanticActivationDescriptor *
cluster_semantic_activation_descriptor(uint64 feature_bit)
{
	int feature_index;

	if (!semantic_activation_feature_index(feature_bit, &feature_index))
		return NULL;
	return SemanticActivationDescriptors[feature_index];
}

uint64
cluster_semantic_activation_compiled_feature_bitmap(void)
{
	uint64 bitmap = 0;
	int index;

	for (index = 0; index < 64; index++)
		if (SemanticActivationDescriptors[index] != NULL)
			bitmap |= UINT64_C(1) << index;
	return bitmap;
}

static bool
semantic_control_rebind_wire_value_valid(const ClusterSemanticControlRebindWireV3 *message)
{
	const uint64 target = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		| CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;

	if (message == NULL
		|| (message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
			&& message->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK)
		|| message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| message->result != (message->kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
			? CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
			: CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK)
		|| message->reason != 0 || message->coordinator_node >= 4 || message->member_node >= 4
		|| message->coordinator_node == message->member_node
		|| message->transition_epoch == 0 || message->transition_epoch == UINT64_MAX
		|| message->record_generation < 6 || message->record_generation == UINT64_MAX
		|| message->round_nonce == 0 || message->round_nonce == UINT64_MAX
		|| message->source_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| message->target_feature_bitmap != target || message->rollback_feature_bitmap != 0
		|| message->admitted_members_lo != 15 || message->admitted_members_hi != 0
		|| message->capability_sample_digest == 0 || message->boot_id == 0
		|| message->boot_id == UINT64_MAX || message->admitted_incarnation == 0
		|| message->admitted_incarnation == UINT64_MAX
		|| (message->capability_word & CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS)
			!= CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
		|| semantic_activation_bytes_are_zero(message->proof_binding, 32))
		return false;
	return true;
}

bool
cluster_semantic_control_rebind_wire_encode(const ClusterSemanticControlRebindWireV3 *message,
	uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES])
{
	uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES] = { 0 };

	if (bytes == NULL || !semantic_control_rebind_wire_value_valid(message))
		return false;
	semantic_activation_write_u32_le(encoded, CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC);
	semantic_activation_write_u16_le(encoded + 4, CLUSTER_SEMANTIC_CONTROL_REBIND_WIRE_VERSION);
	encoded[6] = message->kind;
	encoded[7] = message->stage;
	semantic_activation_write_u32_le(encoded + 8, message->result);
	semantic_activation_write_u32_le(encoded + 12, message->reason);
	semantic_activation_write_u32_le(encoded + 16, message->coordinator_node);
	semantic_activation_write_u32_le(encoded + 20, message->member_node);
	semantic_activation_write_u64_le(encoded + 24, message->transition_epoch);
	semantic_activation_write_u64_le(encoded + 32, message->record_generation);
	semantic_activation_write_u64_le(encoded + 40, message->round_nonce);
	semantic_activation_write_u64_le(encoded + 48, message->source_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 56, message->target_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 64, message->rollback_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 72, message->admitted_members_lo);
	semantic_activation_write_u64_le(encoded + 80, message->admitted_members_hi);
	semantic_activation_write_u64_le(encoded + 88, message->capability_sample_digest);
	semantic_activation_write_u64_le(encoded + 96, message->boot_id);
	semantic_activation_write_u64_le(encoded + 104, message->admitted_incarnation);
	semantic_activation_write_u32_le(encoded + 112, message->capability_word);
	memcpy(encoded + 120, message->proof_binding, 32);
	memcpy(bytes, encoded, sizeof(encoded));
	return true;
}

bool
cluster_semantic_control_rebind_wire_decode(
	const uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES],
	ClusterSemanticControlRebindWireV3 *message)
{
	ClusterSemanticControlRebindWireV3 decoded;

	if (bytes == NULL || message == NULL
		|| semantic_activation_read_u32_le(bytes) != CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC
		|| semantic_activation_read_u16_le(bytes + 4) != CLUSTER_SEMANTIC_CONTROL_REBIND_WIRE_VERSION
		|| !semantic_activation_bytes_are_zero(bytes + 116, 4))
		return false;
	memset(&decoded, 0, sizeof(decoded));
	decoded.kind = bytes[6];
	decoded.stage = bytes[7];
	decoded.result = semantic_activation_read_u32_le(bytes + 8);
	decoded.reason = semantic_activation_read_u32_le(bytes + 12);
	decoded.coordinator_node = semantic_activation_read_u32_le(bytes + 16);
	decoded.member_node = semantic_activation_read_u32_le(bytes + 20);
	decoded.transition_epoch = semantic_activation_read_u64_le(bytes + 24);
	decoded.record_generation = semantic_activation_read_u64_le(bytes + 32);
	decoded.round_nonce = semantic_activation_read_u64_le(bytes + 40);
	decoded.source_feature_bitmap = semantic_activation_read_u64_le(bytes + 48);
	decoded.target_feature_bitmap = semantic_activation_read_u64_le(bytes + 56);
	decoded.rollback_feature_bitmap = semantic_activation_read_u64_le(bytes + 64);
	decoded.admitted_members_lo = semantic_activation_read_u64_le(bytes + 72);
	decoded.admitted_members_hi = semantic_activation_read_u64_le(bytes + 80);
	decoded.capability_sample_digest = semantic_activation_read_u64_le(bytes + 88);
	decoded.boot_id = semantic_activation_read_u64_le(bytes + 96);
	decoded.admitted_incarnation = semantic_activation_read_u64_le(bytes + 104);
	decoded.capability_word = semantic_activation_read_u32_le(bytes + 112);
	memcpy(decoded.proof_binding, bytes + 120, 32);
	if (!semantic_control_rebind_wire_value_valid(&decoded))
		return false;
	*message = decoded;
	return true;
}

static bool
semantic_activation_ack_wire_value_valid(const ClusterSemanticActivationAckWireV1 *message)
{
	if (message == NULL || message->kind < CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
		|| message->kind > CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK
		|| message->stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
		|| message->stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| message->result > CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED
		|| message->coordinator_node >= CLUSTER_MAX_NODES
		|| message->member_node >= CLUSTER_MAX_NODES
		|| (message->coordinator_node < 64
				? (message->admitted_members_lo & (UINT64_C(1) << message->coordinator_node)) == 0
				: (message->admitted_members_hi & (UINT64_C(1) << (message->coordinator_node - 64)))
					  == 0)
		|| (message->member_node < 64
				? (message->admitted_members_lo & (UINT64_C(1) << message->member_node)) == 0
				: (message->admitted_members_hi & (UINT64_C(1) << (message->member_node - 64)))
					  == 0)
		|| message->record_generation == 0 || message->round_nonce == 0
		|| (message->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& message->capability_sample_digest != 0)
		|| (message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			&& message->capability_sample_digest == 0))
		return false;
	if (!semantic_activation_bytes_are_zero(message->restart_binding, 32)
		&& (message->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
			|| message->transition_epoch == 0 || message->transition_epoch == UINT64_MAX
			|| message->source_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
			|| message->target_feature_bitmap
				   != (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
					   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
			|| message->rollback_feature_bitmap != 0 || message->admitted_members_lo != 15
			|| message->admitted_members_hi != 0))
		return false;
	if (message->kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST)
		return message->result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REQUEST
			   && message->reason == 0 && message->boot_id == 0
			   && message->admitted_incarnation == 0 && message->capability_word == 0;
	if (message->result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_OK)
		return message->reason == 0 && message->boot_id != 0 && message->admitted_incarnation != 0
			   && message->capability_word != 0;
	if (message->result == CLUSTER_SEMANTIC_ACTIVATION_ACK_RESULT_REFUSED)
		return message->reason > CLUSTER_SEMANTIC_ACTIVATION_OK
			   && message->reason <= CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE && message->boot_id == 0
			   && message->admitted_incarnation == 0 && message->capability_word == 0;
	return false;
}

bool
cluster_semantic_activation_ack_wire_encode(const ClusterSemanticActivationAckWireV1 *message,
											uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES])
{
	uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];

	if (bytes == NULL || !semantic_activation_ack_wire_value_valid(message))
		return false;

	memset(encoded, 0, sizeof(encoded));
	semantic_activation_write_u32_le(encoded, CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC);
	semantic_activation_write_u16_le(encoded + 4, CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_VERSION);
	encoded[6] = message->kind;
	encoded[7] = message->stage;
	semantic_activation_write_u32_le(encoded + 8, message->result);
	semantic_activation_write_u32_le(encoded + 12, message->reason);
	semantic_activation_write_u32_le(encoded + 16, message->coordinator_node);
	semantic_activation_write_u32_le(encoded + 20, message->member_node);
	semantic_activation_write_u64_le(encoded + 24, message->transition_epoch);
	semantic_activation_write_u64_le(encoded + 32, message->record_generation);
	semantic_activation_write_u64_le(encoded + 40, message->round_nonce);
	semantic_activation_write_u64_le(encoded + 48, message->source_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 56, message->target_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 64, message->rollback_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 72, message->admitted_members_lo);
	semantic_activation_write_u64_le(encoded + 80, message->admitted_members_hi);
	semantic_activation_write_u64_le(encoded + 88, message->capability_sample_digest);
	semantic_activation_write_u64_le(encoded + 96, message->boot_id);
	semantic_activation_write_u64_le(encoded + 104, message->admitted_incarnation);
	semantic_activation_write_u32_le(encoded + 112, message->capability_word);
	memcpy(encoded + 120, message->restart_binding, 32);
	memcpy(bytes, encoded, sizeof(encoded));
	return true;
}

bool
cluster_semantic_activation_ack_wire_decode(
	const uint8 bytes[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES],
	ClusterSemanticActivationAckWireV1 *message)
{
	ClusterSemanticActivationAckWireV1 decoded;

	if (bytes == NULL || message == NULL)
		return false;
	if (semantic_activation_read_u32_le(bytes) != CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_MAGIC
		|| semantic_activation_read_u16_le(bytes + 4)
			   != CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_VERSION
		|| !semantic_activation_bytes_are_zero(bytes + 116, 4))
		return false;

	memset(&decoded, 0, sizeof(decoded));
	decoded.kind = bytes[6];
	decoded.stage = bytes[7];
	decoded.result = semantic_activation_read_u32_le(bytes + 8);
	decoded.reason = semantic_activation_read_u32_le(bytes + 12);
	decoded.coordinator_node = semantic_activation_read_u32_le(bytes + 16);
	decoded.member_node = semantic_activation_read_u32_le(bytes + 20);
	decoded.transition_epoch = semantic_activation_read_u64_le(bytes + 24);
	decoded.record_generation = semantic_activation_read_u64_le(bytes + 32);
	decoded.round_nonce = semantic_activation_read_u64_le(bytes + 40);
	decoded.source_feature_bitmap = semantic_activation_read_u64_le(bytes + 48);
	decoded.target_feature_bitmap = semantic_activation_read_u64_le(bytes + 56);
	decoded.rollback_feature_bitmap = semantic_activation_read_u64_le(bytes + 64);
	decoded.admitted_members_lo = semantic_activation_read_u64_le(bytes + 72);
	decoded.admitted_members_hi = semantic_activation_read_u64_le(bytes + 80);
	decoded.capability_sample_digest = semantic_activation_read_u64_le(bytes + 88);
	decoded.boot_id = semantic_activation_read_u64_le(bytes + 96);
	decoded.admitted_incarnation = semantic_activation_read_u64_le(bytes + 104);
	decoded.capability_word = semantic_activation_read_u32_le(bytes + 112);
	memcpy(decoded.restart_binding, bytes + 120, 32);
	if (!semantic_activation_ack_wire_value_valid(&decoded))
		return false;
	*message = decoded;
	return true;
}

bool
cluster_semantic_activation_record_encode(const ClusterSemanticActivationRecord *record,
										  uint8 bytes[512])
{
	uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	pg_crc32c crc;

	if (record == NULL || bytes == NULL || record->record_generation == 0
		|| record->phase < CLUSTER_SEMANTIC_PHASE_PREPARE
		|| record->phase > CLUSTER_SEMANTIC_PHASE_ROLLBACK_COMPLETE
		|| (record->phase != CLUSTER_SEMANTIC_PHASE_ROLLBACK_COMPLETE
			&& record->rollback_feature_bitmap != 0))
		return false;

	memset(encoded, 0, sizeof(encoded));
	semantic_activation_write_u32_le(encoded, CLUSTER_SEMANTIC_RECORD_MAGIC);
	semantic_activation_write_u16_le(encoded + 4, CLUSTER_SEMANTIC_RECORD_VERSION);
	semantic_activation_write_u16_le(encoded + 6, CLUSTER_SEMANTIC_RECORD_HEADER_LEN);
	semantic_activation_write_u64_le(encoded + 8, record->record_generation);
	encoded[16] = (uint8)record->phase;
	semantic_activation_write_u64_le(encoded + 24, record->source_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 32, record->target_feature_bitmap);
	semantic_activation_write_u64_le(encoded + 40, record->transition_epoch);
	semantic_activation_write_u32_le(encoded + 48, record->coordinator_node);
	semantic_activation_write_u64_le(encoded + 56, record->coordinator_incarnation);
	semantic_activation_write_u64_le(encoded + 64, record->admitted_members_lo);
	semantic_activation_write_u64_le(encoded + 72, record->admitted_members_hi);
	semantic_activation_write_u64_le(encoded + 80, record->capability_sample_digest);
	semantic_activation_write_u64_le(encoded + 88, record->rollback_feature_bitmap);

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, encoded, CLUSTER_SEMANTIC_RECORD_CRC_OFFSET);
	FIN_CRC32C(crc);
	semantic_activation_write_u32_le(encoded + CLUSTER_SEMANTIC_RECORD_CRC_OFFSET, (uint32)crc);

	memcpy(bytes, encoded, sizeof(encoded));
	return true;
}

bool
cluster_semantic_activation_record_decode(const uint8 bytes[512],
										  ClusterSemanticActivationRecord *record,
										  ClusterSemanticActivationRefusal *refusal)
{
	ClusterSemanticActivationRecord decoded;
	uint32 stored_crc;
	pg_crc32c crc;

	if (bytes == NULL || record == NULL) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0, 0);
		return false;
	}

	memset(&decoded, 0, sizeof(decoded));
	if (semantic_activation_read_u32_le(bytes) != CLUSTER_SEMANTIC_RECORD_MAGIC
		|| semantic_activation_read_u16_le(bytes + 4) != CLUSTER_SEMANTIC_RECORD_VERSION
		|| semantic_activation_read_u16_le(bytes + 6) != CLUSTER_SEMANTIC_RECORD_HEADER_LEN
		|| semantic_activation_read_u64_le(bytes + 8) == 0
		|| bytes[16] < CLUSTER_SEMANTIC_PHASE_PREPARE
		|| bytes[16] > CLUSTER_SEMANTIC_PHASE_ROLLBACK_COMPLETE
		|| !semantic_activation_bytes_are_zero(bytes + 17, 7)
		|| !semantic_activation_bytes_are_zero(bytes + 52, 4)
		|| !semantic_activation_bytes_are_zero(bytes + 100,
											   CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES - 100)) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										semantic_activation_read_u64_le(bytes + 8));
		return false;
	}

	stored_crc = semantic_activation_read_u32_le(bytes + CLUSTER_SEMANTIC_RECORD_CRC_OFFSET);
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, bytes, CLUSTER_SEMANTIC_RECORD_CRC_OFFSET);
	FIN_CRC32C(crc);
	if (stored_crc != (uint32)crc) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										semantic_activation_read_u64_le(bytes + 8));
		return false;
	}

	decoded.record_generation = semantic_activation_read_u64_le(bytes + 8);
	decoded.phase = (ClusterSemanticActivationPhase)bytes[16];
	decoded.source_feature_bitmap = semantic_activation_read_u64_le(bytes + 24);
	decoded.target_feature_bitmap = semantic_activation_read_u64_le(bytes + 32);
	decoded.transition_epoch = semantic_activation_read_u64_le(bytes + 40);
	decoded.coordinator_node = semantic_activation_read_u32_le(bytes + 48);
	decoded.coordinator_incarnation = semantic_activation_read_u64_le(bytes + 56);
	decoded.admitted_members_lo = semantic_activation_read_u64_le(bytes + 64);
	decoded.admitted_members_hi = semantic_activation_read_u64_le(bytes + 72);
	decoded.capability_sample_digest = semantic_activation_read_u64_le(bytes + 80);
	decoded.rollback_feature_bitmap = semantic_activation_read_u64_le(bytes + 88);
	if (decoded.phase != CLUSTER_SEMANTIC_PHASE_ROLLBACK_COMPLETE
		&& decoded.rollback_feature_bitmap != 0) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										decoded.record_generation);
		return false;
	}

	*record = decoded;
	semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_OK, 0,
									decoded.record_generation);
	return true;
}

static void
semantic_activation_lmon_consume_phase3(void)
{
	ClusterReplacementPhase3HandoffItem item;

	while (cluster_replacement_phase3_handoff_poll_local(&item)) {
		const ClusterReplacementWireMessage *message = &item.message;
		uint64 current_epoch = cluster_epoch_get_current();

		/* The GES ingress already checked these fields.  Formation LMON
		 * rechecks them after the process-local handoff so a reconnect or
		 * formation change between producer and consumer is zero-mutation. */
		if (message->phase != CLUSTER_REPLACEMENT_WIRE_PHASE_TARGET_RECOVERY_READY
			|| message->target_node_id != item.authenticated_source_node_id
			|| item.local_receiver_node_id != cluster_node_id
			|| item.control_connection_generation == 0 || message->epoch == UINT64_MAX
			|| message->epoch + 1 != current_epoch || message->body.phase3.jcmk_generation == 0
			|| message->body.phase3.episode_state_generation == 0
			|| message->body.phase3.reserved != 0
			|| message->grammar_fingerprint != CANDIDATE2_CORRECTED_A1_GRAMMAR_FINGERPRINT)
			continue;
		if (!cluster_sf_peer_capability_generation_matches(item.authenticated_source_node_id,
														   CLUSTER_REPLACEMENT_PHASE3_REQUIRED_CAPS,
														   item.control_connection_generation))
			continue;
		(void)cluster_reconfig_lmon_observe_replacement_ready(&item);
	}
}

/* Retention is not admission. The original LMON owner keeps this exact
 * ordinary R11 operation inert until its existing stage helper can prove the
 * next transition. In particular, do not consume a durable PREPARE's utility
 * merely because one observation was unavailable after its CAS completed. */
static bool
semantic_activation_lmon_utility_round_retained(void)
{
	const uint64 r4 = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	const uint64 target = r4 | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	SemanticActivationUtilityRequest request;
	SemanticActivationAdmissionSnapshot snapshot;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticActivationRecord desired;
	ResourceXGateSnapshot gate;
	uint64 prepare_generation;
	uint64 cas_seq;
	uint64 completion_seq;
	uint64 owner_seq;
	uint64 owner_utility_seq;
	uint64 digest;
	uint64 self_incarnation;
	bool source_open_prepare = false;

	if (SemanticActivationShmem == NULL || !semantic_activation_utility_mailbox_poll(&request)
		|| request.action != CLUSTER_SEMANTIC_ENABLE_ALL || request.source_feature_bitmap != r4
		|| request.target_feature_bitmap != target || request.rollback_feature_bitmap != 0
		|| request.expected_record_generation == 0
		|| request.expected_record_generation > UINT64_MAX - 3
		|| !semantic_activation_snapshot(&snapshot)
		|| !semantic_activation_ack_table_snapshot(&table) || cluster_node_id != 0
		|| table.coordinator_node != 0 || table.round_nonce != request.request_seq
		|| table.source_feature_bitmap != r4 || table.target_feature_bitmap != target
		|| table.rollback_feature_bitmap != 0 || table.expected_members_lo != UINT64_C(0x0f)
		|| table.expected_members_hi != 0)
		return false;
	prepare_generation = request.expected_record_generation + 1;
	cas_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (cas_seq == 0
		|| (completion_seq != cas_seq
			&& (completion_seq == UINT64_MAX || completion_seq + 1 != cas_seq)))
		return false;
	pg_read_barrier();
	if (pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
		|| (completion_seq == cas_seq
			&& pg_atomic_read_u32(&SemanticActivationShmem->record_cas_result)
				   != CLUSTER_SEMANTIC_ACTIVATION_OK)
		|| !cluster_semantic_activation_record_decode(
			SemanticActivationShmem->record_cas_desired_bytes, &desired, NULL)
		|| desired.source_feature_bitmap != r4 || desired.target_feature_bitmap != target
		|| desired.rollback_feature_bitmap != 0
		|| desired.coordinator_node != table.coordinator_node
		|| desired.coordinator_incarnation != table.expected[0].boot_id
		|| SemanticActivationUtilityMailbox->utility_result_feature_bit != request.request_seq
		|| SemanticActivationUtilityMailbox->utility_result_expected_generation
			   != desired.coordinator_incarnation
		|| desired.transition_epoch != table.transition_epoch
		|| desired.admitted_members_lo != table.expected_members_lo
		|| desired.admitted_members_hi != table.expected_members_hi
		|| SemanticActivationShmem->record_cas_expected_source_feature_bitmap != r4
		|| SemanticActivationShmem->record_cas_expected_generation == UINT64_MAX
		|| SemanticActivationShmem->record_cas_expected_generation + 1 != desired.record_generation)
		return false;

	switch (desired.phase) {
	case CLUSTER_SEMANTIC_PHASE_PREPARE:
		owner_seq = semantic_activation_lmon_prepare_cas_seq;
		owner_utility_seq = semantic_activation_lmon_prepare_cas_utility_request_seq;
		if (desired.record_generation != prepare_generation
			|| table.record_generation != prepare_generation
			|| table.stage < CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE
			|| table.stage > CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
			|| semantic_activation_lmon_commit_cas_seq != 0
			|| semantic_activation_lmon_open_cas_seq != 0)
			return false;
		source_open_prepare = true;
		break;
	case CLUSTER_SEMANTIC_PHASE_COMMIT:
		owner_seq = semantic_activation_lmon_commit_cas_seq;
		owner_utility_seq = semantic_activation_lmon_commit_cas_utility_request_seq;
		if (desired.record_generation != prepare_generation + 1
			|| semantic_activation_lmon_open_cas_seq != 0
			|| !((table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_PREPARED
				  && table.record_generation == prepare_generation)
				 || (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
					 && table.record_generation == prepare_generation + 1)))
			return false;
		break;
	case CLUSTER_SEMANTIC_PHASE_OPEN:
		owner_seq = semantic_activation_lmon_open_cas_seq;
		owner_utility_seq = semantic_activation_lmon_open_cas_utility_request_seq;
		if (desired.record_generation != prepare_generation + 2
			|| !((table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_COMMIT_APPLIED
				  && table.record_generation == prepare_generation + 1)
				 || (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
					 && table.record_generation == prepare_generation + 2)))
			return false;
		break;
	default:
		return false;
	}
	if (owner_seq != cas_seq || owner_utility_seq != request.request_seq
		|| semantic_activation_lmon_prepare_cas_seq == 0
		|| semantic_activation_lmon_prepare_cas_utility_request_seq != request.request_seq
		|| !semantic_activation_ack_carrier_not_contradicted(&table, &snapshot,
															 source_open_prepare))
		return false;
	if (table.stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_SAMPLE) {
		if (!semantic_activation_ack_sample_digest(&table, &digest))
			return false;
	} else
		digest = table.capability_sample_digest;
	self_incarnation = cluster_qvotec_get_self_incarnation();
	if (digest == 0 || digest != desired.capability_sample_digest
		|| (self_incarnation != 0 && self_incarnation != desired.coordinator_incarnation)
		|| (r11_resource_x_gate_snapshot_exact(&gate)
			&& (gate.reserved != 0
				|| (gate.phase != RESOURCE_X_GATE_OPEN && gate.phase != RESOURCE_X_GATE_FROZEN)))
		|| pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq) != cas_seq
		|| pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq)
			   != request.request_seq
		|| pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
			   != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING)
		return false;

	if (semantic_activation_lmon_retained_log_request_seq != request.request_seq) {
		semantic_activation_lmon_retained_log_request_seq = request.request_seq;
		ereport(LOG, (errmsg("semantic activation proof pending with retained owner"),
					  errdetail("reason=ACTIVATION_RETAINED_PROOF_PENDING request=%llu stage=%u "
								"generation=%llu cas=%llu",
								(unsigned long long)request.request_seq, (unsigned)table.stage,
								(unsigned long long)table.record_generation,
								(unsigned long long)cas_seq)));
	}
	return true;
}

static void
semantic_activation_lmon_consume_utility(void)
{
	SemanticActivationUtilityRequest request;
	ClusterSemanticActivationRefusal refusal;
	ClusterSemanticActivationResult result;
	const ClusterSemanticActivationDescriptor *round_descriptor = NULL;
	uint32 required_caps = 0;
	uint32 effects = SEMANTIC_ACTIVATION_EFFECT_NONE;

	if (!semantic_activation_utility_mailbox_poll(&request))
		return;
	/* No stale first-start request may drive PGRD/PGSA. Keep the exact slot
	 * owned while deferred, including any outstanding QVOTEC completion. */
	if (cluster_shared_config
		&& cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_SOURCE_ZERO
		&& !semantic_activation_first_writer_live())
		return;

	memset(&refusal, 0, sizeof(refusal));
	if (request.action != CLUSTER_SEMANTIC_ENABLE_ALL
		|| !semantic_activation_round_descriptor(
			request.source_feature_bitmap, request.target_feature_bitmap,
			request.rollback_feature_bitmap, &round_descriptor, &required_caps)) {
		semantic_activation_set_refusal(&refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										request.expected_record_generation);
	} else {
		if (semantic_activation_lmon_prepare_cas_seq != 0) {
			if (semantic_activation_ack_lmon_install_prepare(&request))
				return;
			if (semantic_activation_lmon_utility_round_retained())
				return;
			semantic_activation_set_refusal(&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
											CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
											request.expected_record_generation);
			goto complete;
		}
		if (round_descriptor != &r4_descriptor) {
			SemanticActivationAdmissionSnapshot snapshot;
			uint32 local_capability_word;

			result = round_descriptor->pre_prepare_readiness(request.expected_record_generation,
															 &refusal);
			local_capability_word = cluster_ic_local_capability_word();
			if (result == CLUSTER_SEMANTIC_ACTIVATION_OK
				&& (local_capability_word & required_caps) == required_caps
				&& semantic_activation_snapshot(&snapshot)
				&& semantic_activation_ack_lmon_begin_sample_round(&request, &snapshot)) {
				(void)semantic_activation_ack_lmon_submit_prepare(&request, &snapshot);
				return;
			}
			if (result == CLUSTER_SEMANTIC_ACTIVATION_OK)
				semantic_activation_set_refusal(&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
												round_descriptor->feature_bit,
												request.expected_record_generation);
			goto complete;
		}
		result = semantic_activation_preflight(request.action, request.expected_record_generation,
											   &refusal, &effects);
		if (semantic_activation_preopen_pgrd_setup_allowed(request.action, result)) {
			ClusterSemanticFormationBinding formation = {
				.utility_request_seq = request.request_seq,
				.formation_epoch = cluster_epoch_get_current(),
				.coordinator_incarnation = cluster_qvotec_get_self_incarnation(),
				.expected_record_generation = request.expected_record_generation,
			};
			ClusterUndoRootDescriptorReadCompletion pgrd_read_completion;
			ClusterSemanticActivationResult pgrd_result;
			ClusterUndoSmgrRootMirrorState mirror_state;
			uint8 candidate[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
			char root_directory[MAXPGPATH];
			uint64 system_identifier = GetSystemIdentifier();
			bool have_root_directory;

			if (semantic_activation_lmon_pgrd_request_seq != 0) {
				if (semantic_activation_lmon_pgrd_utility_request_seq != request.request_seq) {
					semantic_activation_set_refusal(
						&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, request.expected_record_generation);
				} else if (
					!cluster_semantic_activation_undo_root_descriptor_mailbox_poll_completion(
						semantic_activation_lmon_pgrd_request_seq, &pgrd_result)) {
					return;
				} else {
					uint64 completed_request_seq = semantic_activation_lmon_pgrd_request_seq;
					bool proof_valid = false;

					semantic_activation_lmon_pgrd_request_seq = 0;
					semantic_activation_lmon_pgrd_utility_request_seq = 0;
					have_root_directory
						= semantic_activation_lmon_shared_pgrd_root_directory(root_directory);
					if (pgrd_result == CLUSTER_SEMANTIC_ACTIVATION_OK
						&& semantic_activation_lmon_pgrd_candidate_request_seq
							   == completed_request_seq
						&& cluster_semantic_activation_qvotec_pgrd_formation_matches(
							&semantic_activation_lmon_pgrd_formation)
						&& have_root_directory) {
						mirror_state = cluster_undo_smgr_root_descriptor_read_candidate(
							root_directory, candidate);
						proof_valid = mirror_state == CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
									  && memcmp(candidate, semantic_activation_lmon_pgrd_candidate,
												CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES)
											 == 0
									  && semantic_activation_pgrd_snapshot_publish(
										  semantic_activation_lmon_pgrd_candidate);
					}
					semantic_activation_lmon_pgrd_candidate_request_seq = 0;
					memset(semantic_activation_lmon_pgrd_candidate, 0,
						   sizeof(semantic_activation_lmon_pgrd_candidate));
					if (!proof_valid) {
						semantic_activation_pgrd_snapshot_clear();
						if (pgrd_result != CLUSTER_SEMANTIC_ACTIVATION_OK)
							semantic_activation_set_refusal(&refusal, pgrd_result,
															CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
															request.expected_record_generation);
						else
							semantic_activation_set_refusal(&refusal,
															CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
															CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
															request.expected_record_generation);
					}
				}
			} else if (semantic_activation_lmon_pgrd_read_request_seq != 0) {
				if (semantic_activation_lmon_pgrd_read_utility_request_seq != request.request_seq) {
					semantic_activation_set_refusal(
						&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, request.expected_record_generation);
				} else if (!semantic_activation_undo_root_descriptor_read_mailbox_poll_completion(
							   semantic_activation_lmon_pgrd_read_request_seq,
							   &pgrd_read_completion)) {
					return;
				} else {
					semantic_activation_lmon_pgrd_read_request_seq = 0;
					semantic_activation_lmon_pgrd_read_utility_request_seq = 0;
					semantic_activation_lmon_pgrd_formation
						= semantic_activation_lmon_pgrd_read_formation;
					have_root_directory
						= semantic_activation_lmon_shared_pgrd_root_directory(root_directory);
					if (!cluster_semantic_activation_qvotec_pgrd_formation_matches(
							&semantic_activation_lmon_pgrd_read_formation)
						|| pgrd_read_completion.state != CLUSTER_UNDO_ROOT_DESCRIPTOR_UNPROVISIONED
						|| !have_root_directory
						|| !semantic_activation_lmon_publish_fresh_shared_pgrd(
							root_directory, &semantic_activation_lmon_pgrd_formation,
							system_identifier, &semantic_activation_lmon_pgrd_request_seq)) {
						semantic_activation_pgrd_snapshot_clear();
						semantic_activation_set_refusal(&refusal,
														CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
														CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
														request.expected_record_generation);
					} else {
						semantic_activation_lmon_pgrd_utility_request_seq = request.request_seq;
						return;
					}
				}
			} else {
				have_root_directory
					= semantic_activation_lmon_shared_pgrd_root_directory(root_directory);
				if (have_root_directory
					&& !cluster_semantic_activation_qvotec_pgrd_formation_matches(&formation)) {
					semantic_activation_set_refusal(
						&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, request.expected_record_generation);
				} else if (have_root_directory) {
					mirror_state = cluster_undo_smgr_root_descriptor_read_candidate(root_directory,
																					candidate);
					if (mirror_state != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT)
						semantic_activation_pgrd_snapshot_clear();
					semantic_activation_lmon_pgrd_formation = formation;
					if (mirror_state == CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
						&& semantic_activation_lmon_submit_pgrd_candidate(
							candidate, &semantic_activation_lmon_pgrd_formation, system_identifier,
							&semantic_activation_lmon_pgrd_request_seq)) {
						semantic_activation_lmon_pgrd_utility_request_seq = request.request_seq;
						return;
					}
					semantic_activation_lmon_pgrd_read_formation = formation;
					if (mirror_state == CLUSTER_UNDO_SMGR_ROOT_MIRROR_ABSENT
						&& semantic_activation_undo_root_descriptor_read_mailbox_submit(
							&semantic_activation_lmon_pgrd_read_formation, system_identifier,
							&semantic_activation_lmon_pgrd_read_request_seq)) {
						semantic_activation_lmon_pgrd_read_utility_request_seq
							= request.request_seq;
						return;
					}
					semantic_activation_set_refusal(
						&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
						CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1, request.expected_record_generation);
				}
			}

			/* ADMITTED grants entry to PREPARE only.  Source close is the
			 * next durable-FSM edge after the PREPARE CAS, so this carrier
			 * remains nonterminal until that state is installed. */
			if (refusal.result == CLUSTER_SEMANTIC_ACTIVATION_OK) {
				SemanticActivationAdmissionSnapshot snapshot;
				uint32 local_capability_word = cluster_ic_local_capability_word();

				if ((local_capability_word & required_caps) == required_caps) {
					if (semantic_activation_snapshot(&snapshot)
						&& semantic_activation_ack_lmon_begin_sample_round(&request, &snapshot)) {
						(void)semantic_activation_ack_lmon_submit_prepare(&request, &snapshot);
						return;
					}
					semantic_activation_set_refusal(
						&refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD,
						round_descriptor->feature_bit, request.expected_record_generation);
				}
			}
			if (refusal.result == CLUSTER_SEMANTIC_ACTIVATION_OK) {
				result = CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED;
				semantic_activation_set_refusal(&refusal, result,
												CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1,
												request.expected_record_generation);
			}
		}
	}

complete:
	(void)semantic_activation_utility_mailbox_complete(
		request.request_seq, refusal.result, refusal.feature_bit, refusal.expected_generation);
}

static bool
semantic_activation_lmon_publish_gate(const SemanticActivationAdmissionSnapshot *snapshot,
									  uint64 active_bits, uint64 record_generation,
									  uint64 formation_epoch, bool transition_closed)
{
	uint64 expected_seq;

	if (snapshot == NULL || SemanticActivationShmem == NULL || snapshot->seq > UINT64_MAX - 2)
		return false;
	if (!transition_closed
		&& (!normal_start_serving_allowed()
			|| (record_generation == 0 && !normal_start_bootstrap_allowed())))
		return false;
	expected_seq = snapshot->seq;
	if (!pg_atomic_compare_exchange_u64(&SemanticActivationShmem->admission_seq, &expected_seq,
										snapshot->seq + 1))
		return false;
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationShmem->active_bits, active_bits);
	pg_atomic_write_u64(&SemanticActivationShmem->record_generation, record_generation);
	pg_atomic_write_u64(&SemanticActivationShmem->formation_epoch, formation_epoch);
	pg_atomic_write_u32(&SemanticActivationShmem->transition_closed, transition_closed ? 1 : 0);
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticActivationShmem->admission_seq, snapshot->seq + 2);
	return true;
}

static void
semantic_activation_lmon_sync_durable_record(const SemanticActivationAdmissionSnapshot *snapshot,
											 uint64 current_epoch)
{
	ClusterSemanticActivationReadCompletion completion;
	uint64 request_seq;
	uint64 members_lo;
	uint64 members_hi;
	uint64 membership_epoch;
	bool local_is_member;

	if (semantic_activation_lmon_record_read_seq == 0) {
		if (semantic_activation_record_read_mailbox_submit(&request_seq))
			semantic_activation_lmon_record_read_seq = request_seq;
		return;
	}
	if (!semantic_activation_record_read_mailbox_poll_completion(
			semantic_activation_lmon_record_read_seq, &completion))
		return;
	semantic_activation_lmon_record_read_seq = 0;

	if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK || !normal_start_bootstrap_allowed()
		|| !completion.implicit_open
		|| !semantic_activation_bytes_are_zero(completion.selected_bytes,
											   sizeof(completion.selected_bytes)))
		return;

	/* Majority legacy zero has no member tuple of its own.  It may open only
	 * the legacy SOURCE gate after the current formation has a nonempty exact
	 * membership SSOT containing this coordinator and remains on one epoch
	 * across the sample.  Nonzero PGSA records stay closed until the full
	 * member/capability ACK table is installed. */
	if (!cluster_reconfig_lmon_snapshot_admitted_membership(&members_lo, &members_hi,
															&membership_epoch)
		|| membership_epoch != current_epoch || cluster_epoch_get_current() != current_epoch
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES)
		return;
	local_is_member = cluster_node_id < 64
						  ? (members_lo & (UINT64_C(1) << cluster_node_id)) != 0
						  : (members_hi & (UINT64_C(1) << (cluster_node_id - 64))) != 0;
	if (!local_is_member)
		return;

	(void)semantic_activation_lmon_publish_gate(snapshot, 0, 0, current_epoch, false);
}

void
cluster_semantic_normal_start_capture(uint64 checkpoint_lsn, uint64 redo_lsn, uint64 next_full_xid,
									  uint64 checkpoint_scn)
{
	if (!AmStartupProcess())
		return;
	if (normal_start_checkpoint_captured) {
		if (normal_start_checkpoint.lsn != checkpoint_lsn
			|| normal_start_checkpoint.redo != redo_lsn
			|| normal_start_checkpoint.next_full_xid != next_full_xid
			|| normal_start_checkpoint.scn != checkpoint_scn)
			normal_start_checkpoint_invalid = true;
		return;
	}
	normal_start_checkpoint.lsn = checkpoint_lsn;
	normal_start_checkpoint.redo = redo_lsn;
	normal_start_checkpoint.next_full_xid = next_full_xid;
	normal_start_checkpoint.scn = checkpoint_scn;
	normal_start_checkpoint_captured = true;
	if (checkpoint_lsn == 0 || redo_lsn == 0 || redo_lsn > checkpoint_lsn
		|| (uint32)next_full_xid < FirstNormalTransactionId)
		normal_start_checkpoint_invalid = true;
}

ClusterNormalStartState
cluster_semantic_normal_start_state(void)
{
	if (NormalStartCompletion == NULL)
		return CLUSTER_NORMAL_START_UNCLASSIFIED;
	return (ClusterNormalStartState)pg_atomic_read_u32(&NormalStartCompletion->state);
}

bool
cluster_semantic_normal_start_snapshot(ClusterNormalStartSnapshot *out)
{
	ClusterNormalStartSnapshot snapshot;
	StaticAssertStmt(sizeof(snapshot) == offsetof(ClusterNormalStartCompletion, clean_input),
					 "normal-start snapshot exports the immutable public prefix");
	if (out == NULL || cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_TARGET_READY)
		return false;
	pg_read_barrier();
	snapshot.state = CLUSTER_NORMAL_START_TARGET_READY;
	memcpy((char *)&snapshot + sizeof(snapshot.state),
		   (const char *)NormalStartCompletion + sizeof(pg_atomic_uint32),
		   sizeof(snapshot) - sizeof(snapshot.state));
	pg_read_barrier();
	if (cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_TARGET_READY
		|| snapshot.node_id < 0 || snapshot.node_id >= CLUSTER_MAX_NODES
		|| snapshot.system_identifier == 0 || snapshot.boot_incarnation == 0
		|| (cluster_shared_config
				? (snapshot.epoch == 0 || snapshot.epoch == UINT64_MAX
				   || NormalStartCompletion->clean_input.formation_epoch != snapshot.epoch)
				: snapshot.epoch != CLUSTER_EPOCH_INITIAL)
		|| snapshot.reserved != 0 || snapshot.census_count > CLUSTER_UNDO_SEGS_PER_INSTANCE
		|| snapshot.own_checkpoint_lsn == 0 || snapshot.own_redo_lsn == 0
		|| snapshot.own_redo_lsn > snapshot.own_checkpoint_lsn
		|| (uint32)snapshot.own_next_full_xid < FirstNormalTransactionId)
		return false;
	*out = snapshot;
	return true;
}

static bool
normal_start_shared_configured(void)
{
	return cluster_enabled && cluster_shared_data_dir != NULL && cluster_shared_data_dir[0] != '\0';
}

static bool
normal_start_bootstrap_allowed(void)
{
	return !normal_start_shared_configured()
		   || cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_SOURCE_ZERO;
}

static bool
normal_start_serving_allowed(void)
{
	ClusterNormalStartState state;
	if (!normal_start_shared_configured())
		return true;
	state = cluster_semantic_normal_start_state();
	return state == CLUSTER_NORMAL_START_EXISTING_OTHER || state == CLUSTER_NORMAL_START_SOURCE_ZERO
		   || state == CLUSTER_NORMAL_START_TARGET_READY;
}

/* Only the once-only Startup owner can make a failed classification sticky.
 * In particular a later caller cannot damage a published READY payload. */
static bool
normal_start_prepare_failed(const char **failure, const char *reason)
{
	if (failure != NULL)
		*failure = reason;
	pg_write_barrier();
	pg_atomic_write_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_FAILED);
	return false;
}

static bool
normal_start_closed_snapshot(SemanticActivationAdmissionSnapshot *gate)
{
	int side;
	int feature;
	if (!semantic_activation_snapshot(gate) || !gate->transition_closed || gate->active_bits != 0
		|| gate->record_generation != 0
		|| gate->formation_epoch
			   != (cluster_shared_config ? cluster_epoch_get_current() : CLUSTER_EPOCH_INITIAL))
		return false;
	for (side = 0; side < 2; side++)
		for (feature = 0; feature < 64; feature++)
			if (pg_atomic_read_u32(&SemanticActivationShmem->inflight[side][feature]) != 0)
				return false;
	return true;
}

static bool
normal_start_sha256(const uint8 *bytes, size_t len, uint8 out[PG_SHA256_DIGEST_LENGTH])
{
	pg_cryptohash_ctx *ctx = pg_cryptohash_create(PG_SHA256);
	bool ok;
	if (ctx == NULL)
		return false;
	ok = pg_cryptohash_init(ctx) == 0 && pg_cryptohash_update(ctx, bytes, len) == 0
		 && pg_cryptohash_final(ctx, out, PG_SHA256_DIGEST_LENGTH) == 0;
	pg_cryptohash_free(ctx);
	return ok;
}

/* One common identity, independent of each node's local checkpoint/claim.
 * Its inputs are original durable bytes plus the selected collective exit
 * and the actual complete new formation. Nothing here publishes authority. */
static bool
normal_start_binding(const ClusterNormalStartCompletion *image, uint8 out[32])
{
	uint8 bytes[1168] = { 0 };
	const ClusterWalStartupCleanInputV1 *input = &image->clean_input;
	memcpy(bytes, "PGCLN001", 8);
	memcpy(bytes + 8, image->pgsa, 512);
	memcpy(bytes + 520, image->pgrd, 512);
	semantic_activation_write_u64_le(bytes + 1032, image->system_identifier);
	semantic_activation_write_u64_le(bytes + 1040, input->predecessor_root_sequence);
	memcpy(bytes + 1048, input->predecessor_root_sha256, 32);
	memcpy(bytes + 1080, input->exit_evidence_sha256, 32);
	semantic_activation_write_u64_le(bytes + 1112, input->config_generation);
	semantic_activation_write_u64_le(bytes + 1120, image->epoch);
	semantic_activation_write_u64_le(bytes + 1128,
									 image->clean_formation.formation_marker_generation);
	for (int node = 0; node < 4; node++)
		semantic_activation_write_u64_le(bytes + 1136 + node * 8,
										 image->clean_formation.admitted_incarnation[node]);
	return normal_start_sha256(bytes, sizeof(bytes), out);
}

/* The accepted full startup formation precedes native INSTALL and final
 * local stripe admission. Reading it creates neither writer nor service
 * authority. LMON must additionally require the latter admission for ACK. */
static bool
normal_start_capture_clean_formation(ClusterInitialCleanFormationSnapshot *out,
									 bool require_admitted)
{
	ClusterFormationSnapshotV1 formation, after;
	ClusterInitialCleanFormationSnapshot image = { 0 };

	memset(out, 0, sizeof(*out));
	if (cluster_node_id < 0 || cluster_node_id >= 4 || !cluster_qvotec_in_quorum()
		|| !cluster_write_fence_allowed()
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| formation.local_epoch == 0 || formation.local_epoch == UINT64_MAX
		|| formation.local_epoch != cluster_epoch_get_current()
		|| formation.startup_formation_generation == 0
		|| formation.startup_formation_generation == UINT64_MAX || formation.self_join_admitted > 1
		|| (require_admitted && !formation.self_join_admitted) || formation.self_join_failed
		|| formation.prebump_sync_active || formation.applied.event_id != 0
		|| formation.applied.reconfig_kind != RECONFIG_KIND_NONE
		|| !semantic_activation_bytes_are_zero(formation.reserved, sizeof(formation.reserved))
		|| !semantic_activation_bytes_are_zero(formation.pending_join_bitmap,
											   sizeof(formation.pending_join_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.excluded_bitmap,
											   sizeof(formation.excluded_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.clean_departed_bitmap,
											   sizeof(formation.clean_departed_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.removed_bitmap,
											   sizeof(formation.removed_bitmap)))
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		if ((node < 4) != (formation.membership.membership_state[node] == CLUSTER_MEMBER_MEMBER))
			return false;
		if (node < 4) {
			image.admitted_incarnation[node] = formation.membership.last_admitted_incarnation[node];
			if (image.admitted_incarnation[node] == 0
				|| image.admitted_incarnation[node] == UINT64_MAX)
				return false;
		}
	}
	if (image.admitted_incarnation[cluster_node_id] != cluster_qvotec_get_self_incarnation()
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &after)
		|| memcmp(&formation, &after, sizeof(formation)) != 0
		|| formation.local_epoch != cluster_epoch_get_current() || !cluster_qvotec_in_quorum()
		|| !cluster_write_fence_allowed())
		return false;
	image.members_lo = 15;
	image.formation_epoch = formation.local_epoch;
	image.formation_marker_generation = formation.startup_formation_generation;
	image.arbiter_node = 0;
	image.arbiter_incarnation = image.admitted_incarnation[0];
	*out = image;
	return true;
}

static bool
normal_start_clean_formation_current(const ClusterNormalStartCompletion *image)
{
	ClusterInitialCleanFormationSnapshot current;
	return image->epoch != 0 && image->epoch != UINT64_MAX
		   && normal_start_capture_clean_formation(&current, !AmStartupProcess())
		   && current.formation_epoch == image->epoch && current.formation_marker_generation != 0
		   && current.formation_marker_generation != UINT64_MAX && current.members_lo == 15
		   && current.members_hi == 0 && current.arbiter_node == 0
		   && current.arbiter_incarnation != 0
		   && current.arbiter_incarnation == current.admitted_incarnation[0]
		   && current.admitted_incarnation[image->node_id] == image->boot_incarnation
		   && memcmp(&current, &image->clean_formation, sizeof(current)) == 0
		   && cluster_epoch_get_current() == image->epoch;
}

static bool
normal_start_clean_input_valid(const ClusterNormalStartCompletion *image,
							   const ClusterSemanticActivationRecord *record)
{
	const ClusterWalStartupCleanInputV1 *input = &image->clean_input;
	const ClusterControlRootIdentity *old = &input->predecessor;
	const ClusterControlRootIdentity *next = &input->successor.identity;
	uint8 encoded[CLUSTER_WAL_CLAIM_V2_BYTES];
	return image->node_id >= 0 && image->node_id < 4 && input->formation_epoch == image->epoch
		   && image->epoch != 0 && record->transition_epoch != 0
		   && record->transition_epoch < image->epoch && input->config_generation != 0
		   && input->config_generation == input->successor.config_generation
		   && input->predecessor_root_sequence != 0
		   && input->predecessor_root_sequence != UINT64_MAX
		   && !semantic_activation_bytes_are_zero(input->predecessor_root_sha256, 32)
		   && !semantic_activation_bytes_are_zero(input->predecessor_claim_sha256, 32)
		   && !semantic_activation_bytes_are_zero(input->exit_evidence_sha256, 32)
		   && !semantic_activation_bytes_are_zero(input->operation_uuid, 16)
		   && input->operation_generation != 0 && input->operation_generation != UINT64_MAX
		   && old->system_identifier == image->system_identifier
		   && next->system_identifier == image->system_identifier
		   && old->origin_node_id == image->node_id && next->origin_node_id == image->node_id
		   && old->origin_thread_id == image->node_id + 1
		   && next->origin_thread_id == image->node_id + 1 && old->origin_owner_incarnation != 0
		   && old->origin_owner_incarnation < image->boot_incarnation
		   && next->origin_owner_incarnation == image->boot_incarnation
		   && old->root_lineage_seq != 0 && old->root_lineage_seq != UINT64_MAX
		   && old->root_lineage_seq + 1 == next->root_lineage_seq
		   && memcmp(old->storage_uuid, next->storage_uuid, 16) == 0
		   && memcmp(old->authority_uuid, next->authority_uuid, 16) == 0
		   && (image->node_id != 0
			   || record->coordinator_incarnation <= old->origin_owner_incarnation)
		   && input->checkpoint_lsn == image->own_checkpoint_lsn
		   && input->checkpoint_end > input->checkpoint_lsn && input->timeline != 0
		   && cluster_wal_claim_v2_encode(&input->successor, encoded)
				  == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
normal_start_clean_writer_current_traced(const ClusterNormalStartCompletion *image,
										 SemanticStopTrace *trace)
{
	ClusterWalSourceRef current;
	uint8 encoded[CLUSTER_WAL_CLAIM_V2_BYTES], digest[32], binding[32];
	const ClusterWalStartupCleanInputV1 *input = &image->clean_input;
	if (!cluster_shared_config)
		return true;
	return !semantic_stop_ne(trace, "service.writer.node_id", image->node_id, cluster_node_id)
		   && !semantic_stop_ne(trace, "service.writer.system_identifier", image->system_identifier,
								GetSystemIdentifier())
		   && !semantic_stop_ne(trace, "service.writer.boot_incarnation", image->boot_incarnation,
								cluster_qvotec_get_self_incarnation())
		   && !semantic_stop_ne(trace, "service.writer.epoch", image->epoch,
								cluster_epoch_get_current())
		   && !semantic_stop_bad(trace, "service.writer.prior_unclean_death",
								 cluster_qvotec_prior_unclean_death())
		   && !semantic_stop_ne(trace, "service.writer.claim_encode",
								cluster_wal_claim_v2_encode(&input->successor, encoded),
								CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		   && !semantic_stop_ne(trace, "service.writer.claim_digest",
								normal_start_sha256(encoded, sizeof(encoded), digest), true)
		   && semantic_stop_writer_ref(trace, &current)
		   && !semantic_stop_ne(trace, "service.writer.timeline", current.timeline, input->timeline)
		   && !semantic_stop_bytes_ne(trace, "service.writer.claim_identity",
									  &current.claim.identity, &input->successor.identity,
									  sizeof(current.claim.identity))
		   && !semantic_stop_ne(trace, "service.writer.database_incarnation",
								current.claim.database_incarnation,
								input->successor.database_incarnation)
		   && !semantic_stop_ne(trace, "service.writer.config_generation",
								current.claim.max_config_generation,
								input->successor.config_generation)
		   && !semantic_stop_bytes_ne(trace, "service.writer.claim_sha256",
									  current.claim.claim_sha256, digest, sizeof(digest))
		   && !semantic_stop_ne(trace, "service.writer.clean_writer_matches",
								cluster_wal_thread_clean_writer_matches(&current, image->epoch),
								true)
		   && !semantic_stop_ne(trace, "service.writer.binding_valid",
								normal_start_binding(image, binding), true)
		   && !semantic_stop_bytes_ne(trace, "service.writer.restart_binding",
									  image->restart_binding, binding, sizeof(binding));
}

static bool
normal_start_clean_writer_current(const ClusterNormalStartCompletion *image)
{
	return normal_start_clean_writer_current_traced(image, NULL);
}

static bool
normal_start_clean_installed(const ClusterNormalStartCompletion *image)
{
	return !cluster_shared_config
		   || (normal_start_clean_formation_current(image)
			   && normal_start_clean_writer_current(image));
}

static bool
normal_start_identity_current(const ClusterNormalStartCompletion *image)
{
	return image->node_id == cluster_node_id && image->node_id >= 0
		   && image->node_id < CLUSTER_MAX_NODES && image->system_identifier != 0
		   && image->system_identifier == GetSystemIdentifier() && image->boot_incarnation != 0
		   && image->boot_incarnation == cluster_qvotec_get_self_incarnation()
		   && (cluster_shared_config ? normal_start_clean_formation_current(image)
									 : image->epoch == CLUSTER_EPOCH_INITIAL)
		   && image->epoch == cluster_epoch_get_current() && !cluster_qvotec_prior_unclean_death();
}

bool
cluster_semantic_normal_start_closed(void)
{
	SemanticActivationAdmissionSnapshot gate;
	ClusterNormalStartState state = cluster_semantic_normal_start_state();
	return AmStartupProcess()
		   && (state == CLUSTER_NORMAL_START_TARGET_LOADING || state == CLUSTER_NORMAL_START_FAILED)
		   && normal_start_closed_snapshot(&gate);
}

bool
cluster_semantic_normal_start_prepare(bool clean, int prepared_count, const char **failure)
{
	ClusterNormalStartCompletion image;
	ClusterSemanticActivationRecord record;
	ClusterUndoRootDescriptorV1 root;
	SemanticActivationAdmissionSnapshot before, after;
	uint8 zero[512] = { 0 };
	uint8 mirror[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	char directory[MAXPGPATH];
	bool implicit_zero = false;
	ClusterNormalStartState state;

	if (failure != NULL)
		*failure = NULL;
	if (!AmStartupProcess() || NormalStartCompletion == NULL) {
		if (failure != NULL)
			*failure = "NORMAL_START_NOT_OWNER";
		return !normal_start_shared_configured();
	}
	if (cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_UNCLASSIFIED) {
		if (failure != NULL)
			*failure = "NORMAL_START_ALREADY_CLASSIFIED";
		return false;
	}
	memset(&image, 0, sizeof(image));
	state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	if (!normal_start_shared_configured())
		goto publish;
	if (cluster_qvotec_bootstrap_read_semantic_activation(image.pgsa, &implicit_zero)
		!= CLUSTER_SEMANTIC_ACTIVATION_OK)
		return normal_start_prepare_failed(failure, "NORMAL_START_PGSA_UNPROVEN");
	if (implicit_zero) {
		if (memcmp(image.pgsa, zero, sizeof(zero)) != 0)
			return normal_start_prepare_failed(failure, "NORMAL_START_PGSA_ZERO_CONTRADICTION");
		state = CLUSTER_NORMAL_START_SOURCE_ZERO;
		goto publish;
	}
	if (!cluster_semantic_activation_record_decode(image.pgsa, &record, NULL)
		|| memcmp(image.pgsa, zero, sizeof(zero)) == 0)
		return normal_start_prepare_failed(failure, "NORMAL_START_PGSA_INVALID");
	/* Unsupported valid records keep their original recovery/cutover contract.
	 * They cannot borrow this normal completion or the SOURCE-zero exception. */
	if (record.phase != CLUSTER_SEMANTIC_PHASE_OPEN
		|| record.source_feature_bitmap != CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		|| record.target_feature_bitmap
			   != (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
		|| (!cluster_shared_config && record.transition_epoch != CLUSTER_EPOCH_INITIAL)
		|| record.record_generation < 6 || record.record_generation == UINT64_MAX
		|| record.coordinator_node != 0 || record.admitted_members_lo != UINT64_C(15)
		|| record.admitted_members_hi != 0 || record.rollback_feature_bitmap != 0
		|| (!clean && !cluster_shared_config))
		goto publish;
	if (clean
		&& (prepared_count != 0 || !normal_start_checkpoint_captured || normal_start_checkpoint_invalid))
		return normal_start_prepare_failed(failure, "NORMAL_START_OWN_CHECKPOINT_UNPROVEN");
	image.node_id = cluster_node_id;
	image.system_identifier = GetSystemIdentifier();
	image.boot_incarnation = cluster_qvotec_get_self_incarnation();
	image.epoch = cluster_shared_config ? cluster_epoch_get_current() : record.transition_epoch;
	if (clean) {
		image.own_checkpoint_lsn = normal_start_checkpoint.lsn;
		image.own_redo_lsn = normal_start_checkpoint.redo;
		image.own_next_full_xid = normal_start_checkpoint.next_full_xid;
		image.own_checkpoint_scn = normal_start_checkpoint.scn;
	}
	if (clean && cluster_shared_config) {
		ClusterControlRootResult result = cluster_wal_startup_clean_input_v1(&image.clean_input);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			ereport(LOG, (errmsg("cluster normal startup CLEAN input unavailable"),
						  errdetail("node=%d epoch=%llu result=%d", cluster_node_id,
									(unsigned long long)image.epoch, (int)result)));
			return normal_start_prepare_failed(failure, "NORMAL_START_CLEAN_INPUT_READ_UNPROVEN");
		}
		if (!normal_start_capture_clean_formation(&image.clean_formation, false))
			return normal_start_prepare_failed(failure, "NORMAL_START_CLEAN_FORMATION_UNPROVEN");
		if (!normal_start_clean_input_valid(&image, &record))
			return normal_start_prepare_failed(failure, "NORMAL_START_CLEAN_BRIDGE_UNPROVEN");
	}
	if (clean
		&& (!normal_start_identity_current(&image) || !normal_start_closed_snapshot(&before)))
		return normal_start_prepare_failed(failure, "NORMAL_START_NOT_EXCLUSIVE");
	if (cluster_qvotec_bootstrap_read_undo_root_descriptor(image.system_identifier, image.pgrd)
			!= CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| cluster_undo_root_descriptor_decode(image.pgrd, image.system_identifier, &root)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		|| root.root_kind != CLUSTER_UNDO_ROOT_KIND_SHARED || root.owner_node != -1
		|| !semantic_activation_lmon_shared_pgrd_root_directory(directory)
		|| cluster_undo_smgr_root_descriptor_read_candidate(directory, mirror)
			   != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
		|| memcmp(mirror, image.pgrd, sizeof(mirror)) != 0)
		return normal_start_prepare_failed(failure, "NORMAL_START_PGRD_UNPROVEN");
	/* Preserve the original inputs for the recovered-owner service consumer.
	 * This is still EXISTING_OTHER: no CLEAN bridge, resident completion or
	 * restart binding is manufactured from recovery's prepare step. */
	if (!clean)
		goto publish;
	if (!normal_start_identity_current(&image) || !normal_start_closed_snapshot(&after)
		|| before.seq != after.seq)
		return normal_start_prepare_failed(failure, "NORMAL_START_IDENTITY_CHANGED");
	if (cluster_shared_config && !normal_start_binding(&image, image.restart_binding))
		return normal_start_prepare_failed(failure, "NORMAL_START_CLEAN_BINDING_UNPROVEN");
	state = CLUSTER_NORMAL_START_TARGET_LOADING;
publish:
	/* State is the only publication word. No consumer may read partial payload,
	 * and LOADING explicitly does not certify resident admission or authority. */
	memcpy((char *)NormalStartCompletion + sizeof(pg_atomic_uint32),
		   (const char *)&image + sizeof(pg_atomic_uint32),
		   sizeof(image) - sizeof(pg_atomic_uint32));
	pg_write_barrier();
	pg_atomic_write_u32(&NormalStartCompletion->state, state);
	return true;
}

typedef struct NormalStartPass {
	ClusterNormalStartCompletion image;
	ClusterUndoRootDescriptorV1 descriptor;
	ClusterUndoBlock0CurrentGuard guard;
	ClusterUndoBlock0Pin pin;
	ClusterUndoBlock0FrameToken frames[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	ClusterUndoBlock0ResidentCensusItem items[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	uint32 frame_ids[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	PGAlignedBlock headers[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	bool present[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	uint32 count, loaded;
	SCN maximum;
	bool guard_owned;
	DIR *directory;
	bool directory_absent;
	struct stat root_identity;
	struct stat directory_identity;
} NormalStartPass;

/* Full durable bytes are reselected at both sides of each I/O phase. The
 * intervening per-file reads also retain the same local boot/epoch/closed
 * identity. Neither a pathname nor a decoded generation substitutes for this. */
static bool
normal_start_loading_current(const ClusterNormalStartCompletion *image, bool roots)
{
	SemanticActivationAdmissionSnapshot gate;
	uint8 pgsa[512], pgrd[512], mirror[512];
	char directory[MAXPGPATH];
	bool zero = false;
	if (!AmStartupProcess()
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_TARGET_LOADING
		|| !normal_start_identity_current(image) || !normal_start_closed_snapshot(&gate)
		|| !normal_start_clean_installed(image) || !normal_start_checkpoint_captured
		|| normal_start_checkpoint_invalid
		|| image->own_checkpoint_lsn != normal_start_checkpoint.lsn
		|| image->own_redo_lsn != normal_start_checkpoint.redo
		|| image->own_next_full_xid != normal_start_checkpoint.next_full_xid
		|| image->own_checkpoint_scn != normal_start_checkpoint.scn)
		return false;
	if (!roots)
		return true;
	return cluster_qvotec_bootstrap_read_semantic_activation(pgsa, &zero)
			   == CLUSTER_SEMANTIC_ACTIVATION_OK
		   && !zero && memcmp(pgsa, image->pgsa, sizeof(pgsa)) == 0
		   && cluster_qvotec_bootstrap_read_undo_root_descriptor(image->system_identifier, pgrd)
				  == CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
		   && memcmp(pgrd, image->pgrd, sizeof(pgrd)) == 0
		   && semantic_activation_lmon_shared_pgrd_root_directory(directory)
		   && cluster_undo_smgr_root_descriptor_read_candidate(directory, mirror)
				  == CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
		   && memcmp(mirror, image->pgrd, sizeof(mirror)) == 0
		   && normal_start_loading_current(image, false);
}

static bool
normal_start_directory(NormalStartPass *pass, bool final)
{
	char directory[MAXPGPATH], expected[MAXPGPATH], path[MAXPGPATH], name[32];
	struct stat st;
	struct dirent *entry;
	bool found[CLUSTER_UNDO_SEGS_PER_INSTANCE] = { false };
	uint32 first = (uint32)pass->image.node_id * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	uint32 index;
	bool ok = false;
	int n;
	if (!semantic_activation_lmon_shared_pgrd_root_directory(directory)
		|| lstat(directory, &st) != 0 || !S_ISDIR(st.st_mode))
		return false;
	if (final
		&& (st.st_dev != pass->root_identity.st_dev || st.st_ino != pass->root_identity.st_ino))
		return false;
	if (!final)
		pass->root_identity = st;
	n = snprintf(expected, sizeof(expected), "%s/instance_%d", directory, pass->image.node_id);
	if (n < 0 || n >= (int)sizeof(expected)
		|| cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RUNTIME_SHARED, pass->image.node_id + 1,
									 first, path, sizeof(path))
			   != 0)
		return false;
	get_parent_directory(path);
	if (strcmp(path, expected) != 0)
		return false;
	if (lstat(path, &st) != 0) {
		/* An own namespace may never have provisioned a segment. Only
		 * exact ENOENT beneath the same validated root is an empty census;
		 * permission/I/O failures are not absence. The caller still probes
		 * all legal segments and revalidates both durable root images. */
		if (errno != ENOENT || (final && !pass->directory_absent))
			return false;
		if (!final) {
			pass->directory_absent = true;
			memset(pass->present, 0, sizeof(pass->present));
		}
		return true;
	}
	if (!S_ISDIR(st.st_mode) || (final && pass->directory_absent))
		return false;
	if (final
		&& (st.st_dev != pass->directory_identity.st_dev
			|| st.st_ino != pass->directory_identity.st_ino))
		return false;
	if (!final) {
		pass->directory_absent = false;
		pass->directory_identity = st;
	}
	pass->directory = AllocateDir(expected);
	if (pass->directory == NULL)
		return false;
	errno = 0;
	while ((entry = readdir(pass->directory)) != NULL) {
		if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
			continue;
		/* Exact canonical names: no decimal aliases, foreign segment, temp,
		 * symlink, duplicate or unclassified entry is an empty namespace. */
		for (index = 0; index < CLUSTER_UNDO_SEGS_PER_INSTANCE; index++) {
			snprintf(name, sizeof(name), "seg_%u.dat", first + index);
			if (strcmp(entry->d_name, name) == 0)
				break;
		}
		if (index == CLUSTER_UNDO_SEGS_PER_INSTANCE || found[index])
			goto done;
		n = snprintf(path, sizeof(path), "%s/%s", expected, entry->d_name);
		if (n < 0 || n >= (int)sizeof(path) || lstat(path, &st) != 0 || !S_ISREG(st.st_mode)
			|| st.st_size != UNDO_SEGMENT_SIZE_BYTES)
			goto done;
		found[index] = true;
		errno = 0;
	}
	if (errno != 0)
		goto done;
	if (final)
		ok = memcmp(found, pass->present, sizeof(found)) == 0;
	else {
		memcpy(pass->present, found, sizeof(found));
		ok = true;
	}
done:
	if (FreeDir(pass->directory) != 0)
		ok = false;
	pass->directory = NULL;
	return ok;
}

static bool
normal_start_terminal_header(const PGAlignedBlock *page, uint32 segment, uint8 owner, SCN *maximum)
{
	const UndoSegmentHeaderData *h = (const UndoSegmentHeaderData *)page->data;
	int i;
	if ((h->pd_flags & PD_UNDO_SEG_HEADER) == 0 || PageGetPageSize((Page)h) != BLCKSZ
		|| PageGetPageLayoutVersion((Page)h) != PG_PAGE_LAYOUT_VERSION || h->segment_id != segment
		|| h->owner_instance != owner || h->segment_size_bytes != UNDO_SEGMENT_SIZE_BYTES
		|| h->tt_slots_count != TT_SLOTS_PER_SEGMENT || h->wrap_count == UINT32_MAX
		|| h->segment_state > SEGMENT_RECYCLABLE || h->tt_active_count > TT_SLOTS_PER_SEGMENT
		|| h->tt_next_free_slot >= TT_SLOTS_PER_SEGMENT
		|| (h->segment_flags & ~UNDO_SEGMENT_FLAG_FULL) != 0)
		return false;
	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const TTSlot *tt = &h->tt_slots[i];
		const TTSlot zero = { 0 };
		uint32 undo_segment, block;
		uint16 slot, offset;
		if (tt->status == TT_SLOT_UNUSED) {
			if (memcmp(tt, &zero, sizeof(zero)) != 0)
				return false;
			continue;
		}
		if (!TransactionIdIsNormal(tt->xid) || tt->wrap == TT_WRAP_INVALID
			|| tt->status < TT_SLOT_COMMITTED || tt->status > TT_SLOT_RECYCLABLE
			|| (tt->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
			|| (tt->status == TT_SLOT_COMMITTED ? !SCN_VALID(tt->commit_scn)
												: tt->commit_scn != InvalidScn))
			return false;
		if (!UBA_is_invalid(tt->first_undo_block)
			&& (!uba_decode(tt->first_undo_block, &undo_segment, &block, &slot, &offset)
				|| block >= UNDO_BLOCKS_PER_SEGMENT || offset >= BLCKSZ
				|| (undo_segment - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE != (uint32)owner - 1))
			return false;
		if (tt->status == TT_SLOT_COMMITTED && scn_time_cmp(tt->commit_scn, *maximum) > 0)
			*maximum = tt->commit_scn;
	}
	return true;
}

static bool
normal_start_load(NormalStartPass *pass, const char **failure)
{
	PGAlignedBlock page;
	uint32 index, first = (uint32)pass->image.node_id * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	uint8 owner = pass->image.node_id + 1;
	if (!normal_start_loading_current(&pass->image, true)
		|| !cluster_undo_block0_current_startup_fenced_begin(&pass->guard)) {
		*failure = "NORMAL_START_EXCLUSIVITY_UNPROVEN";
		return false;
	}
	pass->guard_owned = true;
	if (!cluster_undo_block0_normal_start_empty()) {
		*failure = "NORMAL_START_RESIDENT_OR_FRAME_DEBT";
		return false;
	}
	cluster_undo_smgr_fd_cache_reset();
	if (!normal_start_directory(pass, false)
		|| cluster_undo_root_descriptor_decode(pass->image.pgrd, pass->image.system_identifier,
											   &pass->descriptor)
			   != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID) {
		*failure = "NORMAL_START_NAMESPACE_UNPROVEN";
		return false;
	}
	for (index = 0; index < CLUSTER_UNDO_SEGS_PER_INSTANCE; index++) {
		ClusterUndoSmgrFinalState state;
		ClusterUndoBlock0ResidentCensusItem *item;
		CHECK_FOR_INTERRUPTS();
		if (!normal_start_loading_current(&pass->image, false)) {
			*failure = "NORMAL_START_IDENTITY_CHANGED";
			return false;
		}
		state = cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, first + index,
												owner, page.data);
		if (!normal_start_loading_current(&pass->image, false)) {
			*failure = "NORMAL_START_IDENTITY_CHANGED";
			return false;
		}
		if (state == CLUSTER_UNDO_SMGR_FINAL_ABSENT && !pass->present[index])
			continue;
		if (state != CLUSTER_UNDO_SMGR_FINAL_EXACT || !pass->present[index]
			|| !normal_start_terminal_header(&page, first + index, owner, &pass->maximum)) {
			*failure = "NORMAL_START_TERMINAL_HEADER_UNPROVEN";
			return false;
		}
		item = &pass->items[pass->count];
		item->logical.segment_id = first + index;
		item->logical.owner_instance = owner;
		item->generation.known = true;
		item->generation.value = ((UndoSegmentHeaderData *)page.data)->wrap_count;
		item->proof.kind = CLUSTER_UNDO_BLOCK0_LIVE_OWNER;
		item->proof.owner_instance = owner;
		item->proof.cluster_epoch_present = true;
		item->proof.cluster_epoch = pass->image.epoch;
		if (!cluster_undo_root_descriptor_resolve(&pass->descriptor,
												  CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner,
												  first + index, &item->resolved_root)) {
			*failure = "NORMAL_START_FILE_ROOT_UNPROVEN";
			return false;
		}
		memcpy(&pass->headers[pass->count++], &page, sizeof(page));
	}
	if (!normal_start_loading_current(&pass->image, true)) {
		*failure = "NORMAL_START_ROOT_CHANGED";
		return false;
	}
	if (pass->count != 0
		&& cluster_undo_block0_frame_reserve_batch(pass->count, pass->frames)
			   != CLUSTER_UNDO_BLOCK0_OK) {
		*failure = "NORMAL_START_FRAME_CAPACITY";
		return false;
	}
	for (index = 0; index < pass->count; index++) {
		ClusterUndoBlock0ResidentCensusItem *item = &pass->items[index];
		char *resident = NULL;
		CHECK_FOR_INTERRUPTS();
		pass->frame_ids[index] = pass->frames[index].frame_index;
		if (!normal_start_loading_current(&pass->image, false)
			|| cluster_undo_block0_admit_runtime(&item->logical, &item->resolved_root, &item->proof,
												 &pass->frames[index], &pass->pin, &resident)
				   != CLUSTER_UNDO_BLOCK0_OK) {
			*failure = "NORMAL_START_ADMISSION_FAILED";
			return false;
		}
		/* Save the real admitted generation even when the initial bytes drifted,
		 * so failure cleanup can retire precisely this pass's published image. */
		pass->loaded++;
		if (memcmp(resident, pass->headers[index].data, BLCKSZ) != 0
			|| !cluster_undo_block0_generation_matches(&pass->pin.observed_generation,
													   &item->generation)) {
			item->generation = pass->pin.observed_generation;
			*failure = "NORMAL_START_ADMITTED_IMAGE_CHANGED";
			return false;
		}
		cluster_undo_block0_unpin(&pass->pin);
		if (!normal_start_loading_current(&pass->image, false)) {
			*failure = "NORMAL_START_IDENTITY_CHANGED";
			return false;
		}
	}
	if (!normal_start_loading_current(&pass->image, true) || !normal_start_directory(pass, true)) {
		*failure = "NORMAL_START_NAMESPACE_CHANGED";
		return false;
	}
	for (index = 0; index < pass->count; index++) {
		CHECK_FOR_INTERRUPTS();
		if (!normal_start_loading_current(&pass->image, false)
			|| cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED,
											   pass->items[index].logical.segment_id, owner,
											   page.data)
				   != CLUSTER_UNDO_SMGR_FINAL_EXACT
			|| memcmp(page.data, pass->headers[index].data, BLCKSZ) != 0
			|| !normal_start_loading_current(&pass->image, false)) {
			*failure = "NORMAL_START_FINAL_IMAGE_CHANGED";
			return false;
		}
	}
	cluster_undo_smgr_fd_cache_reset();
	if (!normal_start_loading_current(&pass->image, true)
		|| cluster_undo_block0_backend_has_resources()
		|| !cluster_undo_block0_verify_clean_census(pass->items, pass->count)) {
		*failure = "NORMAL_START_FINAL_CENSUS_UNPROVEN";
		return false;
	}
	if (SCN_VALID(pass->maximum))
		cluster_scn_recovery_replay_observe(pass->maximum);
	if (!normal_start_loading_current(&pass->image, false)
		|| !cluster_undo_block0_current_startup_fenced_end(&pass->guard)) {
		*failure = "NORMAL_START_COMPLETION_IDENTITY_CHANGED";
		return false;
	}
	pass->guard_owned = false;
	NormalStartCompletion->tt_commit_scn_max = pass->maximum;
	NormalStartCompletion->census_count = pass->count;
	pg_write_barrier();
	pg_atomic_write_u32(&NormalStartCompletion->state, CLUSTER_NORMAL_START_TARGET_READY);
	return true;
}

static void
normal_start_failed_cleanup(NormalStartPass *pass)
{
	uint32 index;
	if (pass == NULL)
		return;
	if (pass->directory != NULL) {
		(void)FreeDir(pass->directory);
		pass->directory = NULL;
	}
	if (pass->pin.slot >= 0)
		cluster_undo_block0_unpin(&pass->pin);
	for (index = 0; index < pass->count; index++)
		cluster_undo_block0_frame_release(&pass->frames[index]);
	for (index = 0; index < pass->loaded; index++)
		(void)cluster_undo_block0_normal_start_discard(&pass->items[index], pass->frame_ids[index]);
	cluster_undo_smgr_fd_cache_reset();
	if (pass->guard_owned) {
		(void)cluster_undo_block0_current_startup_fenced_end(&pass->guard);
		pass->guard_owned = false;
	}
}

bool
cluster_semantic_normal_start_finish(const char **failure)
{
	NormalStartPass *volatile pass = NULL;
	volatile bool ok = false;
	const char *reason = "NORMAL_START_NOT_LOADING_OWNER";
	if (failure != NULL)
		*failure = reason;
	if (!AmStartupProcess()
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_TARGET_LOADING)
		return false;
	PG_TRY();
	{
		pass = palloc(sizeof(*pass));
		memset(pass, 0, sizeof(*pass));
		pass->pin.slot = -1;
		pg_read_barrier();
		memcpy(&pass->image, NormalStartCompletion, sizeof(pass->image));
		ok = normal_start_load(pass, &reason);
		if (!ok) {
			(void)normal_start_prepare_failed(NULL, reason);
			normal_start_failed_cleanup(pass);
		}
	}
	PG_CATCH();
	{
		(void)normal_start_prepare_failed(NULL, "NORMAL_START_ERROR");
		normal_start_failed_cleanup(pass);
		if (pass != NULL)
			pfree(pass);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(pass);
	if (failure != NULL)
		*failure = ok ? NULL : reason;
	return ok;
}

/* This is an observation of StartupXLOG's own recovery decision. It cannot
 * open any gate, substitute for a remote ACK, or become true after refusal. */
void
cluster_semantic_activation_note_clean_start(bool clean)
{
	uint32 expected = 0;
	uint32 value = clean ? 1 : 2;

	if (SemanticActivationCleanStart == NULL)
		return;
	if (!pg_atomic_compare_exchange_u32(SemanticActivationCleanStart, &expected, value)
		&& expected != value)
		pg_atomic_write_u32(SemanticActivationCleanStart, 2);
}

static ClusterSemanticRestartSource
semantic_activation_restart_source_current(void)
{
	const ClusterNormalStartCompletion *input = NormalStartCompletion;
	ClusterRecoveryCheckpointObservationV1 observed;
	uint32 native;

	if (SemanticActivationCleanStart == NULL || RecoveryInProgress())
		return CLUSTER_SEMANTIC_RESTART_SOURCE_NONE;
	native = pg_atomic_read_u32(SemanticActivationCleanStart);
	if (native != 1 && native != 2)
		return CLUSTER_SEMANTIC_RESTART_SOURCE_NONE;
	/* The original ROOT-selected INSTALL identifies RECOVERED, independently
	 * of whether this node's own old WAL happened to end in a clean stop.
	 * This observation says nothing about completion of its service work. */
	if (cluster_shared_config
		&& cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER
		&& input != NULL && input->node_id == cluster_node_id
		&& cluster_recovery_checkpoint_observe_v1(&observed)
		&& input->system_identifier == observed.owner.writer.ref.claim.identity.system_identifier
		&& input->boot_incarnation == observed.owner.owner_boot
		&& input->epoch == observed.owner.writer.epoch
		&& cluster_wal_thread_recovered_writer_matches(&observed.owner.writer.ref, input->epoch))
		return CLUSTER_SEMANTIC_RESTART_SOURCE_RECOVERED;
	if (native == 1 && !cluster_qvotec_prior_unclean_death()
		&& (cluster_shared_config
				? (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_READY
				   && normal_start_identity_current(input) && normal_start_clean_installed(input))
				: cluster_epoch_get_current() == CLUSTER_EPOCH_INITIAL))
		return CLUSTER_SEMANTIC_RESTART_SOURCE_CLEAN;
	return CLUSTER_SEMANTIC_RESTART_SOURCE_NONE;
}

static bool
semantic_activation_restart_current(void)
{
	SemanticActivationAdmissionSnapshot gate;
	ClusterInitialCleanFormationSnapshot clean;
	ClusterSemanticRestartSource source = semantic_activation_restart_source_current();
	uint64 lo, hi, epoch;
	int32 coordinator;

	if (source == CLUSTER_SEMANTIC_RESTART_SOURCE_NONE
		|| (semantic_activation_restart.source != CLUSTER_SEMANTIC_RESTART_SOURCE_NONE
			&& semantic_activation_restart.source != source))
		return false;
	semantic_activation_restart.source = source;
	/* RECOVERED has a distinct source now. Its full original service-result
	 * handoff is still required before collecting a new OPEN_APPLIED round. */
	return source == CLUSTER_SEMANTIC_RESTART_SOURCE_CLEAN
		   && !cluster_r4_bit22_cutover_active()
		   && cluster_grd_recovery_state_value() == GRD_RECOVERY_IDLE
		   && semantic_activation_snapshot(&gate) && gate.transition_closed && gate.active_bits == 0
		   && gate.record_generation == 0 && gate.formation_epoch == cluster_epoch_get_current()
		   && (cluster_shared_config ? normal_start_capture_clean_formation(&clean, true)
									 : cluster_reconfig_snapshot_initial_clean_formation(&clean))
		   && (cluster_shared_config ? clean.formation_marker_generation != 0
									 : clean.formation_marker_generation == 0)
		   && clean.formation_epoch == gate.formation_epoch && clean.members_lo == UINT64_C(15)
		   && clean.members_hi == 0 && clean.arbiter_node == 0
		   && semantic_activation_ack_current_authority(cluster_node_id, &lo, &hi, &epoch,
														&coordinator)
		   && lo == clean.members_lo && hi == 0 && epoch == clean.formation_epoch
		   && coordinator == 0;
}

static bool
semantic_activation_restart_header(const ClusterSemanticActivationAckTableV1 *table)
{
	return table != NULL && table->stage == CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		   && table->coordinator_node == 0 && table->round_nonce != 0
		   && table->transition_epoch == cluster_epoch_get_current()
		   && (cluster_shared_config
				   ? (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_READY
					  && table->transition_epoch == NormalStartCompletion->epoch
					  && !semantic_activation_bytes_are_zero(table->restart_binding, 32)
					  && memcmp(table->restart_binding, NormalStartCompletion->restart_binding, 32)
							 == 0)
				   : (table->transition_epoch == CLUSTER_EPOCH_INITIAL
					  && semantic_activation_bytes_are_zero(table->restart_binding, 32)))
		   && table->record_generation >= 6 && table->record_generation != UINT64_MAX
		   && table->source_feature_bitmap == CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
		   && table->target_feature_bitmap
				  == (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
					  | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)
		   && table->rollback_feature_bitmap == 0 && table->capability_sample_digest != 0
		   && table->expected_members_lo == UINT64_C(15) && table->expected_members_hi == 0;
}

static bool
semantic_activation_restart_collecting(const ClusterSemanticActivationAckTableV1 *table)
{
	return semantic_activation_restart.requested && !semantic_activation_restart.opened
		   && !semantic_activation_restart.failed && semantic_activation_restart_header(table)
		   && semantic_activation_restart_current();
}

static void
semantic_activation_restart_request_from_table(const ClusterSemanticActivationAckTableV1 *table,
											   ClusterSemanticActivationAckWireV1 *request,
											   int member)
{
	memset(request, 0, sizeof(*request));
	request->kind = CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST;
	request->stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
	request->coordinator_node = table->coordinator_node;
	request->member_node = member;
	request->transition_epoch = table->transition_epoch;
	request->record_generation = table->record_generation;
	request->round_nonce = table->round_nonce;
	request->source_feature_bitmap = table->source_feature_bitmap;
	request->target_feature_bitmap = table->target_feature_bitmap;
	request->admitted_members_lo = table->expected_members_lo;
	request->capability_sample_digest = table->capability_sample_digest;
	memcpy(request->restart_binding, table->restart_binding, 32);
}

static bool
normal_start_record_matches_traced(const ClusterSemanticActivationRecord *record,
								   SemanticStopTrace *trace)
{
	uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	return !semantic_stop_bad(trace, "service.completion_missing", NormalStartCompletion == NULL)
		   && !semantic_stop_ne(trace, "service.normal_start_state",
								(cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_TARGET_READY
								 || (cluster_semantic_normal_start_state()
										 == CLUSTER_NORMAL_START_EXISTING_OTHER
									 && record != NULL
									 && record->phase == CLUSTER_SEMANTIC_PHASE_OPEN
									 && semantic_activation_restart_source_current()
											== CLUSTER_SEMANTIC_RESTART_SOURCE_RECOVERED)), true)
		   && !semantic_stop_ne(trace, "service.open_encode",
								cluster_semantic_activation_record_encode(record, encoded), true)
		   && !semantic_stop_bytes_ne(trace, "service.pgsa", NormalStartCompletion->pgsa, encoded,
									  sizeof(encoded));
}

static bool
normal_start_record_matches(const ClusterSemanticActivationRecord *record)
{
	return normal_start_record_matches_traced(record, NULL);
}

static bool
semantic_activation_restart_record_matches(const ClusterSemanticActivationRecord *open,
										   const ClusterSemanticActivationAckTableV1 *table)
{
	return semantic_activation_restart_header(table) && open->phase == CLUSTER_SEMANTIC_PHASE_OPEN
		   && open->record_generation == table->record_generation
		   && (cluster_shared_config ? (open->transition_epoch != 0
										&& open->transition_epoch < table->transition_epoch
										&& normal_start_record_matches(open))
									 : open->transition_epoch == table->transition_epoch)
		   && open->coordinator_node == table->coordinator_node
		   && open->coordinator_incarnation != 0
		   && open->coordinator_incarnation < cluster_membership_get_last_admitted_incarnation(0)
		   && open->source_feature_bitmap == table->source_feature_bitmap
		   && open->target_feature_bitmap == table->target_feature_bitmap
		   && open->rollback_feature_bitmap == 0
		   && open->admitted_members_lo == table->expected_members_lo
		   && open->admitted_members_hi == 0
		   && open->capability_sample_digest == table->capability_sample_digest;
}

/* Consume only authenticated startup OPEN frames. A header/early ACK is not
 * proof: the local member cannot ACK until its own majority reads complete. */
static bool
semantic_activation_restart_ingress(const SemanticActivationAckIngressItem *item)
{
	SemanticActivationRestart *restart = &semantic_activation_restart;
	ClusterSemanticActivationAckTableV1 current, next;
	const ClusterSemanticActivationAckWireV1 *m = &item->message;
	uint32 caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
				  | PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;
	int index;

	if (restart->disabled || restart->opened || restart->failed
		|| !semantic_activation_restart_current() || !semantic_activation_ack_wire_value_valid(m)
		|| m->stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| !semantic_activation_ack_table_snapshot(&current))
		return false;
	memset(&next, 0, sizeof(next));
	next.stage = m->stage;
	next.coordinator_node = m->coordinator_node;
	next.round_nonce = m->round_nonce;
	next.transition_epoch = m->transition_epoch;
	next.record_generation = m->record_generation;
	next.source_feature_bitmap = m->source_feature_bitmap;
	next.target_feature_bitmap = m->target_feature_bitmap;
	next.rollback_feature_bitmap = m->rollback_feature_bitmap;
	next.capability_sample_digest = m->capability_sample_digest;
	memcpy(next.restart_binding, m->restart_binding, 32);
	next.expected_members_lo = m->admitted_members_lo;
	next.expected_members_hi = m->admitted_members_hi;
	if (!semantic_activation_restart_header(&next)
		|| !cluster_sf_peer_capability_generation_matches(item->authenticated_source_node_id, caps,
														  item->sampled_capability_generation))
		return true;
	if (m->kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST) {
		if (cluster_node_id == 0 || item->authenticated_source_node_id != 0
			|| m->member_node != (uint32)cluster_node_id)
			return true;
		if (restart->requested) {
			/* Exact duplicates need no replay; all other rounds stay stale. */
			return true;
		}
		if (current.expected_members_lo != 0 || current.expected_members_hi != 0)
			return true;
		if (!semantic_activation_ack_table_publish(&next))
			return true;
		restart->requested = true;
		semantic_activation_restart_diagnostic_begin(&next);
		for (index = 0; index < (int)restart->early.count; index++)
			(void)semantic_activation_ack_lmon_apply_item(&restart->early.items[index], 15, 0,
														  next.transition_epoch, 0);
		restart->early.count = 0;
		return true;
	}
	if (m->kind != CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK)
		return true;
	if (restart->requested) {
		(void)semantic_activation_ack_lmon_apply_item(item, 15, 0, next.transition_epoch, 0);
		return true;
	}
	/* Reuse the same bounded retention shape; do not install a table from ACK. */
	if (restart->early.count != 0
		&& !semantic_activation_ack_stage_ahead_identity_matches(item, &restart->early.items[0])) {
		restart->failed = true;
		return true;
	}
	for (index = 0; index < (int)restart->early.count; index++) {
		if (restart->early.items[index].authenticated_source_node_id
			!= item->authenticated_source_node_id)
			continue;
		if (memcmp(&restart->early.items[index], item, sizeof(*item)) == 0)
			return true;
		restart->failed = true;
		return true;
	}
	if (restart->early.count >= SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY) {
		restart->failed = true;
		return true;
	}
	restart->early.items[restart->early.count++] = *item;
	return true;
}

/* Read-only mailbox binding. It cannot authorize PGRD provisioning/CAS and
 * works in QVOTEC too: it depends on shared observations, not LMON locals. */
static bool
semantic_activation_restart_pgrd_binding(ClusterSemanticFormationBinding *out)
{
	ClusterSemanticActivationAckTableV1 table;
	SemanticActivationAckTuple self;

	if (out == NULL || !semantic_activation_restart_current()
		|| pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			   != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ
		|| !semantic_activation_ack_table_snapshot(&table)
		|| !semantic_activation_restart_header(&table)
		|| table.round_nonce != SemanticActivationShmem->record_cas_expected_source_feature_bitmap
		|| !semantic_activation_ack_self_tuple(cluster_node_id, cluster_ic_local_capability_word(),
											   table.transition_epoch, table.record_generation,
											   &self))
		return false;
	out->utility_request_seq = table.round_nonce;
	out->formation_epoch = table.transition_epoch;
	out->coordinator_incarnation = self.admitted_incarnation;
	out->expected_record_generation = table.record_generation;
	return true;
}

static bool
normal_start_ready_matches(const uint8 pgsa[512], const uint8 pgrd[512])
{
	ClusterNormalStartSnapshot completion;
	uint64 admitted;

	if (semantic_activation_restart.failed
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_TARGET_READY)
		return false;
	/* An absent membership observation still waits. A complete immutable proof
	 * contradicted by known identity/root evidence can never be reused, even
	 * if a later observation returns to its old bytes. Only LMON owns this
	 * existing restart failure flag; Startup's published payload stays intact. */
	admitted = cluster_membership_get_last_admitted_incarnation(cluster_node_id);
	if (admitted == 0)
		return false;
	if (!cluster_semantic_normal_start_snapshot(&completion)
		|| completion.node_id != cluster_node_id
		|| completion.system_identifier != GetSystemIdentifier()
		|| completion.boot_incarnation != cluster_qvotec_get_self_incarnation()
		|| completion.boot_incarnation != admitted
		|| completion.epoch != cluster_epoch_get_current()
		|| (cluster_shared_config
			&& (!normal_start_identity_current(NormalStartCompletion)
				|| !normal_start_clean_installed(NormalStartCompletion)))
		|| memcmp(completion.pgsa, pgsa, sizeof(completion.pgsa)) != 0
		|| memcmp(completion.pgrd, pgrd, sizeof(completion.pgrd)) != 0) {
		semantic_activation_restart_diagnostic_note(
			0, cluster_node_id, "SEMANTIC_RESTART_READY_IDENTITY_INVALID", true);
		semantic_activation_restart.failed = true;
		return false;
	}
	return true;
}

static bool
semantic_activation_restart_ready_current(void)
{
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 mirror[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	char directory[MAXPGPATH];

	if (semantic_activation_restart.failed || !semantic_activation_restart.have_open
		|| !semantic_activation_pgrd_snapshot_copy(root)
		|| !normal_start_ready_matches(semantic_activation_restart.open_bytes, root)
		|| !semantic_activation_lmon_shared_pgrd_root_directory(directory)
		|| cluster_undo_smgr_root_descriptor_read_candidate(directory, mirror)
			   != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT)
		return false;
	/* Unlike an unavailable read, an exact but different mirror disproves the
	 * retained completion. Do not hide that contradiction in a generic WAIT. */
	return normal_start_ready_matches(semantic_activation_restart.open_bytes, mirror)
		   && semantic_activation_pgrd_snapshot_copy(after)
		   && normal_start_ready_matches(semantic_activation_restart.open_bytes, after);
}

static bool
semantic_activation_restart_complete(ClusterSemanticActivationAckTableV1 *table)
{
	return semantic_activation_restart.have_open && semantic_activation_restart.local_ready
		   && semantic_activation_restart.final_checked && !semantic_activation_restart.failed
		   && semantic_activation_restart_current() && semantic_activation_ack_table_snapshot(table)
		   && semantic_activation_restart_record_matches(&semantic_activation_restart.open, table)
		   && table->flags
				  == (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		   && semantic_activation_ack_complete_image_current(table, 15, 0, table->transition_epoch,
															 0, cluster_node_id,
															 cluster_ic_local_capability_word())
		   && semantic_activation_restart_ready_current();
}

static bool
semantic_activation_restart_cutover(ClusterSemanticR11CutoverSnapshot *out)
{
	ClusterSemanticActivationAckTableV1 table;

	if (semantic_activation_restart.opened || !semantic_activation_restart_complete(&table))
		return false;
	out->record_generation = table.record_generation - 2;
	out->formation_epoch = table.transition_epoch;
	out->phase = semantic_activation_restart.native_ready
					 ? CLUSTER_SEMANTIC_R11_CUTOVER_DURABLE_OPEN_PENDING_LOCAL
					 : CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED;
	return true;
}

static bool
semantic_activation_restart_tick(void)
{
	SemanticActivationRestart *restart = &semantic_activation_restart;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticActivationReadCompletion completion;
	ClusterSemanticActivationRecord selected;
	ClusterUndoRootDescriptorReadCompletion pgrd;
	SemanticActivationAckTuple self;
	ClusterSemanticActivationAckWireV1 request;
	SemanticActivationAdmissionSnapshot gate;
	uint8 zero[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES] = { 0 };
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	char directory[MAXPGPATH];
	uint64 digest;
	int node;

	if (restart->disabled || restart->opened)
		return false;
	if (restart->failed)
		return true;
	if (!semantic_activation_restart_current())
		return restart->requested || restart->have_open || restart->read_seq != 0;
	if (!restart->have_open) {
		if (restart->read_seq == 0) {
			/* QVOTEC completion is not the previous LMON owner's consumption.
			 * Early bootstrap may have submitted before Startup published clean.
			 * Let that original consumer retire its exact sequence before the
			 * restart path acquires this same mailbox. A directed restart request
			 * may already own the ACK table, so consume bootstrap here rather
			 * than letting the member barrier starve it below. */
			if (semantic_activation_authority_mailbox_owner(true) >= 0) {
				if (semantic_activation_lmon_record_read_seq != 0) {
					if (semantic_activation_snapshot(&gate) && gate.transition_closed
						&& gate.active_bits == 0 && gate.record_generation == 0
						&& gate.formation_epoch == cluster_epoch_get_current())
						semantic_activation_lmon_sync_durable_record(&gate, gate.formation_epoch);
					return true;
				}
				return false;
			}
			if (semantic_activation_record_read_mailbox_submit(&restart->read_seq)
				&& !restart->requested) {
				/* The initial read has an owner before any REQUEST exists.
				 * Preserve its actual sequence for diagnostics, without
				 * fabricating an accepted round or a record-derived epoch. */
				memset(&restart->diagnostic, 0, sizeof(restart->diagnostic));
				restart->diagnostic.nonce = restart->read_seq;
				restart->diagnostic.epoch = cluster_epoch_get_current();
				restart->diagnostic.peer = cluster_node_id;
			}
			return true;
		}
		if (!semantic_activation_record_read_mailbox_poll_completion(restart->read_seq,
																	 &completion))
			return true;
		restart->read_nonce = restart->read_seq;
		restart->read_seq = 0;
		if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK)
			return true;
		if (completion.implicit_open) {
			restart->disabled = true; /* Ordinary first activation owns majority zero. */
			return false;
		}
		if (!cluster_semantic_activation_record_decode(completion.selected_bytes, &restart->open,
													   NULL)) {
			semantic_activation_restart_diagnostic_note(0, cluster_node_id,
														"SEMANTIC_RESTART_RECORD_INVALID", true);
			restart->failed = true;
			return true;
		}
		memcpy(restart->open_bytes, completion.selected_bytes, sizeof(restart->open_bytes));
		restart->have_open = true;
	}
	if (!semantic_activation_ack_table_snapshot(&table))
		return true;
	if (!restart->requested && cluster_node_id == 0) {
		uint32 word, generation;
		const uint32 caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
							| PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;

		if (table.expected_members_lo != 0 || table.expected_members_hi != 0)
			return true;
		for (node = 1; node < 4; node++)
			if (!cluster_sf_peer_capability_word_sample(node, caps, &word, &generation)
				|| generation == 0)
				return true;
		memset(&table, 0, sizeof(table));
		table.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
		table.round_nonce = restart->read_nonce;
		table.transition_epoch = cluster_epoch_get_current();
		table.record_generation = restart->open.record_generation;
		table.coordinator_node = restart->open.coordinator_node;
		table.source_feature_bitmap = restart->open.source_feature_bitmap;
		table.target_feature_bitmap = restart->open.target_feature_bitmap;
		table.rollback_feature_bitmap = restart->open.rollback_feature_bitmap;
		table.capability_sample_digest = restart->open.capability_sample_digest;
		if (cluster_shared_config)
			memcpy(table.restart_binding, NormalStartCompletion->restart_binding, 32);
		table.expected_members_lo = restart->open.admitted_members_lo;
		table.expected_members_hi = restart->open.admitted_members_hi;
		if (!semantic_activation_restart_record_matches(&restart->open, &table)) {
			semantic_activation_restart_diagnostic_note(
				0, cluster_node_id, "SEMANTIC_RESTART_RECORD_IDENTITY_INVALID", true);
			restart->failed = true;
			return true;
		}
		if (!semantic_activation_ack_table_publish(&table))
			return true;
		restart->requested = true;
		semantic_activation_restart_diagnostic_begin(&table);
		memset(&semantic_activation_ack_local_request_origin, 0,
			   sizeof(semantic_activation_ack_local_request_origin));
		semantic_activation_ack_local_request_origin.active = true;
		semantic_activation_ack_local_request_origin.unsent_members_lo = UINT64_C(14);
		(void)semantic_activation_ack_lmon_send_origin_requests();
		return true;
	}
	if (!restart->requested)
		return true;
	if (!semantic_activation_restart_record_matches(&restart->open, &table)) {
		semantic_activation_restart_diagnostic_note(0, cluster_node_id,
													"SEMANTIC_RESTART_RECORD_CHANGED", true);
		restart->failed = true;
		return true;
	}
	if (cluster_node_id == 0)
		(void)semantic_activation_ack_lmon_send_origin_requests();
	if (!restart->local_ready) {
		if (restart->pgrd_seq == 0) {
			if (GetSystemIdentifier() != 0)
				(void)semantic_activation_authority_mailbox_submit(
					CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ,
					GetSystemIdentifier(), table.round_nonce, zero, &restart->pgrd_seq);
			return true;
		}
		if (!semantic_activation_undo_root_descriptor_read_mailbox_poll_completion(
				restart->pgrd_seq, &pgrd))
			return true;
		restart->pgrd_seq = 0;
		if (pgrd.state != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID
			|| !semantic_activation_lmon_shared_pgrd_root_directory(directory)
			|| cluster_undo_smgr_root_descriptor_read_candidate(directory, root)
				   != CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT
			|| memcmp(root, pgrd.selected_bytes, sizeof(root)) != 0
			|| !semantic_activation_restart_current())
			return true;
		if (!normal_start_ready_matches(restart->open_bytes, pgrd.selected_bytes))
			return true;
		if (!semantic_activation_pgrd_snapshot_publish(pgrd.selected_bytes)
			|| !semantic_activation_initial_clean_pgrd_mirror(root)
			|| !semantic_activation_ack_self_tuple(
				cluster_node_id, cluster_ic_local_capability_word(), table.transition_epoch,
				table.record_generation, &self))
			return true;
		table.observed[cluster_node_id] = self;
		table.observed_members_lo |= UINT64_C(1) << cluster_node_id;
		if (table.observed_members_lo == UINT64_C(15)) {
			memcpy(table.expected, table.observed, sizeof(table.expected));
			table.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
						  | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
		}
		if (!semantic_activation_restart_ready_current())
			return true;
		if (!semantic_activation_ack_table_publish(&table))
			return true;
		restart->local_ready = true;
		semantic_activation_restart_request_from_table(&table, &request, cluster_node_id);
		if (cluster_node_id == 0)
			(void)semantic_activation_ack_lmon_send_origin_requests();
		else if (semantic_activation_ack_pending_send_begin_positive(
					 &semantic_activation_ack_local_pending_send, &request, cluster_node_id, &self))
			semantic_activation_ack_lmon_send_pending();
		else {
			semantic_activation_restart_diagnostic_note(0, cluster_node_id,
														"SEMANTIC_RESTART_ACK_STAGE_INVALID", true);
			restart->failed = true;
		}
		return true;
	}
	if (table.flags
			!= (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| !semantic_activation_ack_complete_image_current(&table, 15, 0, table.transition_epoch, 0,
														   cluster_node_id,
														   cluster_ic_local_capability_word())
		|| semantic_activation_ack_local_pending_send.pending_members_lo != 0)
		return true;
	if (!restart->final_checked) {
		if (restart->read_seq == 0) {
			(void)semantic_activation_record_read_mailbox_submit(&restart->read_seq);
			return true;
		}
		if (!semantic_activation_record_read_mailbox_poll_completion(restart->read_seq,
																	 &completion))
			return true;
		restart->read_seq = 0;
		if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK)
			return true;
		if (completion.implicit_open
			|| memcmp(completion.selected_bytes, restart->open_bytes, sizeof(restart->open_bytes))
				   != 0
			|| !cluster_semantic_activation_record_decode(completion.selected_bytes, &selected,
														  NULL)
			|| !semantic_activation_restart_record_matches(&selected, &table)
			|| selected.coordinator_incarnation != restart->open.coordinator_incarnation) {
			semantic_activation_restart_diagnostic_note(0, cluster_node_id,
														"SEMANTIC_RESTART_RECORD_CHANGED", true);
			restart->failed = true;
			return true;
		}
		restart->final_checked = true;
	}
	if (!semantic_activation_restart_complete(&table))
		return true;
	if (!restart->native_ready) {
		if (r11_resource_x_cutover_digest_exact(table.record_generation - 2,
												CLUSTER_SEMANTIC_R11_CUTOVER_SOURCE_CLOSED, false,
												&digest))
			restart->native_ready = true;
		return true;
	}
	if (r11_resource_x_open_target(table.record_generation - 2) != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| !semantic_activation_restart_complete(&table) || !semantic_activation_snapshot(&gate)
		|| !semantic_activation_lmon_publish_gate(&gate, table.target_feature_bitmap,
												  table.record_generation, table.transition_epoch,
												  false))
		return true;
	restart->opened = true;
	memset(&semantic_activation_ack_local_request_origin, 0,
		   sizeof(semantic_activation_ack_local_request_origin));
	ereport(LOG, (errmsg("semantic activation clean restart OPEN confirmed"),
				  errdetail("generation=%llu nonce=%llu current_member_ack=4",
							(unsigned long long)table.record_generation,
							(unsigned long long)table.round_nonce)));
	return true;
}

#include "cluster_control_rebind.inc"

/* Memory-only observation, also usable by the no-PGPROC postmaster. The
 * formation accessor uses conditional locking there. Never read voting/ROOT
 * files or infer readiness from another member's SQL admission. */
static bool
semantic_serving_cut_read(SemanticServingCut *out)
{
	SemanticActivationAdmissionSnapshot gate, after;
	ClusterSemanticActivationAckTableV1 table;
	ClusterSemanticOpenProofIdentity proof;
	SemanticOpenProofStatus proof_status;
	ClusterFormationSnapshotV1 formation;
	const uint64 target = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
						  | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	uint64 cut = cluster_membership_cut_generation();

	memset(out, 0, sizeof(*out));
	proof_status = semantic_open_proof_snapshot(&table, &proof);
	if (!cluster_shared_config || SemanticActivationPgrdSnapshot == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT || cut == 0
		|| cluster_normal_stop_requested() || !cluster_qvotec_in_quorum()
		|| !cluster_write_fence_allowed() || cluster_reconfig_has_pending_prebump_stage()
		|| !semantic_activation_snapshot(&gate) || gate.transition_closed
		|| gate.active_bits != target || gate.record_generation < 6 || gate.formation_epoch == 0
		|| gate.formation_epoch != cluster_epoch_get_current()
		|| (proof_status != SEMANTIC_OPEN_PROOF_ORIGINAL && proof_status != SEMANTIC_OPEN_PROOF_REBOUND)
		|| table.stage != CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED
		|| table.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| table.record_generation != gate.record_generation
		|| table.transition_epoch != gate.formation_epoch || table.target_feature_bitmap != target
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| formation.local_epoch != gate.formation_epoch
		|| formation.startup_formation_generation == 0
		|| formation.startup_formation_generation == UINT64_MAX || formation.self_join_admitted != 1
		|| formation.self_join_failed || formation.prebump_sync_active
		|| !semantic_activation_bytes_are_zero(formation.reserved, sizeof(formation.reserved))
		|| !semantic_activation_bytes_are_zero(formation.pending_join_bitmap,
											   sizeof(formation.pending_join_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.excluded_bitmap,
											   sizeof(formation.excluded_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.clean_departed_bitmap,
											   sizeof(formation.clean_departed_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.removed_bitmap,
											   sizeof(formation.removed_bitmap))
		|| !semantic_activation_full_ack_table_matches(
			table.observed, table.observed_members_lo, table.observed_members_hi, table.expected,
			table.expected_members_lo, table.expected_members_hi)
		/* LMON validates live HELLOs around publication. Postmaster has no
		 * PGPROC for the capability store's blocking LWLock: it consumes
		 * that completion against the same carrier/formation/boot cut. */
		|| (IsUnderPostmaster
			&& semantic_activation_ack_complete_image_check_internal(
				   &table, table.expected_members_lo, table.expected_members_hi,
				   gate.formation_epoch, 0, cluster_node_id, cluster_ic_local_capability_word(),
				   NULL, NULL, NULL)
				   != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH))
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool required = node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT
						&& (table.expected_members_lo & (UINT64_C(1) << node)) != 0;
		if (required != (formation.membership.membership_state[node] == CLUSTER_MEMBER_MEMBER))
			return false;
		if (required) {
			out->members[node] = table.expected[node].admitted_incarnation;
			if (out->members[node] == 0 || out->members[node] == UINT64_MAX
				|| out->members[node] != formation.membership.last_admitted_incarnation[node])
				return false;
		}
	}
	out->admission_seq = gate.seq;
	out->ack_seq = pg_atomic_read_u64(&table.publication_seq);
	out->pgrd_seq = pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq);
	out->membership_cut = cut;
	out->epoch = gate.formation_epoch;
	out->formation = formation.startup_formation_generation;
	out->system_identifier = GetSystemIdentifier();
	out->open_proof = proof;
	if ((out->pgrd_seq & 1) != 0 || out->system_identifier == 0
		|| pg_atomic_read_u32(&SemanticActivationPgrdSnapshot->present) != 1
		|| !cluster_pcm_lock_resource_x_gate_snapshot(&out->native)
		|| out->native.phase != RESOURCE_X_GATE_OPEN || out->native.formation == 0
		|| out->native.formation == UINT64_MAX || out->native.freeze_generation == 0
		|| out->native.freeze_generation == UINT64_MAX || out->native.reserved != 0)
		return false;
	pg_read_barrier();
	return semantic_activation_snapshot(&after) && after.seq == gate.seq
		   && semantic_open_proof_current(&out->open_proof)
		   && pg_atomic_read_u64(&SemanticActivationPgrdSnapshot->publication_seq) == out->pgrd_seq
		   && cluster_membership_cut_generation_current(cut)
		   && cluster_epoch_get_current() == out->epoch
		   && cluster_qvotec_get_self_incarnation() == out->members[cluster_node_id];
}

static bool
semantic_serving_token_valid(const ClusterControlRootFileToken *token, uint64 system_identifier)
{
	return token->file_txn_seq != 0 && token->file_txn_seq != UINT64_MAX
		   && (token->format_version == 3
			   || (token->format_version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION
				   && token->record_count == CLUSTER_CONTROL_ROOT_RECORD_COUNT))
		   && token->activation_state == CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		   && token->record_count != 0 && token->system_identifier == system_identifier
		   && !semantic_activation_bytes_are_zero(token->authority_uuid,
												  sizeof(token->authority_uuid))
		   && !semantic_activation_bytes_are_zero(token->image_sha256, sizeof(token->image_sha256));
}

static bool
semantic_serving_ready(const SemanticServingCut *cut)
{
	SemanticServingCompletion copy;
	uint64 seq;
	if (SemanticServingReady == NULL)
		return false;
	seq = pg_atomic_read_u64(&SemanticServingReady->publication_seq);
	if (seq == 0 || (seq & 1) != 0)
		return false;
	pg_read_barrier();
	memcpy(&copy, SemanticServingReady, offsetof(SemanticServingCompletion, open_publication_lock));
	pg_read_barrier();
	return pg_atomic_read_u64(&SemanticServingReady->publication_seq) == seq
		   && memcmp(&copy.cut, cut, sizeof(*cut)) == 0
		   && semantic_serving_token_valid(&copy.token, cut->system_identifier);
}

/* Borrow the original LMON observation, including its actual durable record.
 * A changed ACK, membership, PGRD or native gate invalidates it even before
 * the next LMON tick. The final sequence check covers the live-cut read. */
bool
cluster_semantic_recovery_open_input_v1(ClusterSemanticRecoveryOpenV1 *out)
{
	SemanticServingCompletion copy;
	SemanticServingCut live;
	ClusterSemanticRecoveryOpenV1 input = {0};
	uint64 seq;

	if (!out || cluster_node_id != 0 || !SemanticServingReady)
		return false;
	seq = pg_atomic_read_u64(&SemanticServingReady->publication_seq);
	if (!seq || (seq & 1))
		return false;
	pg_read_barrier();
	memcpy(&copy, SemanticServingReady, offsetof(SemanticServingCompletion, open_publication_lock));
	if (copy.token.file_txn_seq || copy.pending_open.phase != CLUSTER_SEMANTIC_PHASE_OPEN
		|| !copy.pending_open.record_generation || !semantic_serving_cut_read(&live)
		|| memcmp(&copy.cut, &live, sizeof(live)))
		return false;
	pg_read_barrier();
	if (seq != pg_atomic_read_u64(&SemanticServingReady->publication_seq))
		return false;
	StaticAssertStmt(sizeof(input.members) == sizeof(live.members), "OPEN cohort mismatch");
	input.publication_seq = seq;
	input.system_identifier = live.system_identifier;
	input.epoch = live.epoch;
	input.formation = live.formation;
	memcpy(input.members, live.members, sizeof(input.members));
	input.open = copy.pending_open;
	*out = input;
	return true;
}

static void
semantic_control_rebind_capture_baseline(const SemanticServingCut *cut)
{
	SemanticControlRebindBaseline copy = { 0 };
	SemanticServingCut after;
	ClusterSemanticActivationRecord open;
	SemanticControlRebindCut original = { 0 };

	if (!IsUnderPostmaster || !AmLmonProcess() || cut == NULL || !semantic_serving.have_open
		|| SemanticControlRebindState == NULL || MyProc == NULL || MyProcPid <= 0
		|| MyProc->pgprocno < 0 || MyProc->cluster_grd_generation == 0
		|| MyProc->cluster_grd_generation == UINT64_MAX
		|| pg_atomic_read_u64(&SemanticControlRebindState->baseline_seq) != 0
		|| !cluster_semantic_activation_record_decode(semantic_serving.pgsa, &open, NULL)
		|| memcmp(&open, &semantic_serving.open, sizeof(open)) != 0
		|| !semantic_activation_ack_table_snapshot(&copy.table)
		|| pg_atomic_read_u64(&copy.table.publication_seq) != cut->ack_seq
		|| copy.table.flags
			   != (CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
				   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| copy.table.expected_members_lo != 15 || copy.table.expected_members_hi != 0)
		return;
	copy.cut = *cut;
	memcpy(copy.pgsa, semantic_serving.pgsa, sizeof(copy.pgsa));
	memcpy(copy.root, semantic_serving.root, sizeof(copy.root));
	if (cluster_semantic_normal_stop_match(&open, copy.root, NULL, NULL)
			!= CLUSTER_NORMAL_STOP_READY
		|| !semantic_serving_cut_read(&after) || memcmp(cut, &after, sizeof(after)) != 0)
		return;
	original.identity = *cut;
	original.owner_pid = MyProcPid;
	original.owner_procno = MyProc->pgprocno;
	original.owner_generation = MyProc->cluster_grd_generation;
	original.base_seq = 2;
	for (unsigned peer = 0; peer < 4; peer++)
		if (peer != (unsigned)cluster_node_id
			&& !cluster_ic_tier1_stream_capture(peer, &original.streams[peer]))
			return;
	if (!semantic_serving_cut_read(&after) || memcmp(cut, &after, sizeof(after)) != 0)
		return;
	for (unsigned peer = 0; peer < 4; peer++)
		if (peer != (unsigned)cluster_node_id
			&& !cluster_ic_tier1_stream_current(&original.streams[peer]))
			return;
	copy.valid = true;
	pg_atomic_write_u64(&SemanticControlRebindState->baseline_seq, 1);
	pg_write_barrier();
	memcpy(&SemanticControlRebindState->baseline, &copy, sizeof(copy));
	SemanticControlRebindState->original_cut = original;
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticControlRebindState->baseline_seq, 2);
}

/* Called with CF-X after the file pre-syncs and the full recovery-owner
 * recheck. Serialize just the last live semantic sample and namespace change
 * with LMON's publication; no durability waits run under this lock. */
bool
cluster_semantic_recovery_open_lock_v1(const ClusterSemanticRecoveryOpenV1 *expected)
{
	ClusterSemanticRecoveryOpenV1 live;
	volatile bool same = false;

	if (!expected || MyBackendType != B_CHECKPOINTER || cluster_node_id != 0 || !SemanticServingReady
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return false;
	LWLockAcquire(&SemanticServingReady->open_publication_lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		same = cluster_semantic_recovery_open_input_v1(&live)
			&& !memcmp(expected, &live, sizeof(live))
			&& cluster_cf_held_is_clusterwide(ExclusiveLock);
	}
	PG_FINALLY();
	{
		if (!same)
			LWLockRelease(&SemanticServingReady->open_publication_lock);
	}
	PG_END_TRY();
	return same;
}

void
cluster_semantic_recovery_open_unlock_v1(void)
{
	LWLockRelease(&SemanticServingReady->open_publication_lock);
}

static void
semantic_serving_publish(const SemanticServingCut *cut, const ClusterControlRootFileToken *token)
{
	uint64 seq;

	LWLockAcquire(&SemanticServingReady->open_publication_lock, LW_EXCLUSIVE);
	seq = pg_atomic_read_u64(&SemanticServingReady->publication_seq);
	if ((seq & 1) != 0 || seq > UINT64_MAX - 2)
		elog(PANIC, "semantic ROOT serving publication sequence invalid");
	pg_atomic_write_u64(&SemanticServingReady->publication_seq, seq + 1);
	pg_write_barrier();
	memset(&SemanticServingReady->cut, 0, sizeof(SemanticServingReady->cut));
	memset(&SemanticServingReady->token, 0, sizeof(SemanticServingReady->token));
	memset(&SemanticServingReady->pending_open, 0, sizeof(SemanticServingReady->pending_open));
	if (cut != NULL) {
		SemanticServingReady->cut = *cut;
		if (token != NULL)
			SemanticServingReady->token = *token;
		else
			SemanticServingReady->pending_open = semantic_serving.open;
	}
	pg_write_barrier();
	pg_atomic_write_u64(&SemanticServingReady->publication_seq, seq + 2);
	LWLockRelease(&SemanticServingReady->open_publication_lock);
}

/* True only while this duty owns the original authority read. After copying
 * its completion we release that slot before polling ROOT, including CF
 * release waits. No other duty can steal an unconsumed completion. */
static bool
semantic_serving_lmon_tick(void)
{
	SemanticServingCut cut, after;
	ClusterSemanticActivationReadCompletion completion;
	ClusterControlRootFileToken token = { 0 };
	ClusterControlRootResult result;
	bool current, owner_wait = false;

	if (!IsUnderPostmaster || !AmLmonProcess() || !cluster_shared_config
		|| SemanticServingReady == NULL || SemanticActivationUtilityMailbox == NULL)
		return false;
	current = semantic_serving_cut_read(&cut);
	if (semantic_serving.read_seq != 0) {
		if (!semantic_activation_record_read_mailbox_poll_completion(semantic_serving.read_seq,
																	 &completion))
			return true;
		semantic_serving.read_seq = 0;
		semantic_serving.have_open
			= completion.result == CLUSTER_SEMANTIC_ACTIVATION_OK && !completion.implicit_open
			  && cluster_semantic_activation_record_decode(completion.selected_bytes,
														   &semantic_serving.open, NULL)
			  && semantic_activation_pgrd_snapshot_copy(semantic_serving.root);
		if (semantic_serving.have_open)
			memcpy(semantic_serving.pgsa, completion.selected_bytes, sizeof(semantic_serving.pgsa));
		if (!semantic_serving.have_open) {
			semantic_serving.failed = true;
			ereport(
				WARNING,
				(errmsg("semantic ROOT serving durable input refused"),
				 errdetail("result=%d implicit_open=%d", (int)completion.result,
						   completion.implicit_open),
				 errhint("Retain the original PGSA read evidence; SQL admission remains closed.")));
		}
	}
	if (!current || memcmp(&cut, &semantic_serving.cut, sizeof(cut)) != 0) {
		if (semantic_serving.polling)
			cluster_control_root_v3_serving_cancel();
		memset(&semantic_serving, 0, sizeof(semantic_serving));
		if (SemanticServingReady->cut.admission_seq != 0)
			semantic_serving_publish(NULL, NULL);
		if (!current)
			return false;
		semantic_serving.cut = cut;
	}
	if (semantic_serving_ready(&cut) || semantic_serving.failed)
		return false;
	if (!semantic_serving.have_open) {
		uint32 utility
			= pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state);
		if (utility == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_WRITING
			|| utility == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING)
			return false;
		if (semantic_activation_authority_mailbox_owner(true) < 0
			&& semantic_activation_record_read_mailbox_submit(&semantic_serving.read_seq))
			return true;
		return false;
	}
	if (semantic_serving_match(&semantic_serving.open, semantic_serving.root)
		!= CLUSTER_NORMAL_STOP_READY) {
		if (SemanticServingReady->pending_open.record_generation)
			semantic_serving_publish(NULL, NULL);
		return false;
	}
	semantic_serving.polling = true;
	result = cluster_control_root_serving_poll_owner_wait(&semantic_serving.open, semantic_serving.root,
												  &token, &owner_wait);
	if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT && cluster_node_id == 0) {
		if (owner_wait && semantic_serving_cut_read(&after) && !memcmp(&cut, &after, sizeof(cut))) {
			if (!SemanticServingReady->pending_open.record_generation)
				semantic_serving_publish(&cut, NULL);
		} else if (SemanticServingReady->pending_open.record_generation)
			semantic_serving_publish(NULL, NULL);
	}
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE
		|| result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
		|| result == CLUSTER_CONTROL_ROOT_STALE_TOKEN
		|| result == CLUSTER_CONTROL_ROOT_CAS_CONFLICT)
		return false;
	semantic_serving.polling = false;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& semantic_serving_token_valid(&token, cut.system_identifier)
		&& semantic_serving_cut_read(&after) && memcmp(&cut, &after, sizeof(cut)) == 0
		&& semantic_serving_match(&semantic_serving.open, semantic_serving.root)
			   == CLUSTER_NORMAL_STOP_READY) {
		semantic_control_rebind_capture_baseline(&cut);
		semantic_serving_publish(&cut, &token);
		return false;
	}
	if (SemanticServingReady->pending_open.record_generation)
		semantic_serving_publish(NULL, NULL);
	cluster_control_root_v3_serving_cancel();
	semantic_serving.failed = true;
	ereport(
		WARNING,
		(errmsg("semantic ROOT serving publication refused"),
		 errdetail("result=%d epoch=%llu generation=%llu", (int)result,
				   (unsigned long long)cut.epoch,
				   (unsigned long long)semantic_serving.open.record_generation),
		 errhint(
			 "Retain the current ROOT and activation evidence; SQL admission remains closed.")));
	return false;
}

void
cluster_semantic_activation_lmon_tick(void)
{
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_epoch;

	semantic_activation_ack_lmon_drain();
	semantic_activation_root_publication_poll();
	if (SemanticActivationShmem == NULL)
		return;
	/* Collect the original components even while formation/serving waits.
	 * This value-only receipt cannot replace the remaining service owners. */
	(void)cluster_recovery_tx_result_accept_v1();
	(void)cluster_recovery_ctrc_result_accept_v1();
	if (semantic_control_rebind_tick(GetCurrentTimestamp()))
		return;
	if (semantic_serving_lmon_tick())
		return;
	/* A normal-stop read owns the same original LMON/QVOTEC slot until its
	 * result has been consumed. Do not recycle a completed-but-unconsumed
	 * slot through another activation path. Ingress still drains above. */
	if (semantic_activation_lmon_stop_read_seq != 0)
		return;
	if (semantic_activation_restart_tick())
		return;
	/* R4 cutover contract (verified implementation): after a post-bit22 postmaster
	 * restart / reformation the volatile ACK table is zeroed — re-run the
	 * recovery-only OPEN_APPLIED bootstrap from the durable OPEN and arm
	 * OPEN_PROOF before any gate/advance consumes the table.  Fail-closed
	 * and idempotent; the tick retries until every precondition holds. */
	(void)cluster_semantic_activation_restore_open_proof_if_active();
	semantic_activation_lmon_consume_phase3();
	if (semantic_activation_ack_lmon_progress_member_barrier())
		return;
	/* RF-ROOT P9 verification (implementation): the bit22 cutover round is
	 * SQL-driven (no utility request); the coordinator-side stage machine
	 * runs from the tick. */
	if (semantic_activation_ack_lmon_bit22_advance())
		return;
	semantic_activation_lmon_consume_utility();
	/*
	 * D13 owns validated majority-zero/durable-OPEN publication.  Until that
	 * proof is available, odd or unreadable state remains fail-closed.
	 */
	if (!semantic_activation_snapshot(&snapshot))
		return;

	current_epoch = cluster_epoch_get_current();
	if (snapshot.formation_epoch == current_epoch) {
		if (snapshot.transition_closed && semantic_activation_lmon_prepare_cas_seq == 0)
			semantic_activation_lmon_sync_durable_record(&snapshot, current_epoch);
		return;
	}
	if (snapshot.seq > UINT64_MAX - 2)
		ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("semantic activation admission sequence exhausted"),
						errhint("Retain the shared-memory image and restart the cluster.")));

	semantic_activation_lmon_member_pgrd_read_request_seq = 0;
	semantic_activation_pgrd_snapshot_clear();
	(void)semantic_activation_lmon_publish_gate(&snapshot, snapshot.active_bits,
												snapshot.record_generation, current_epoch, true);
}

static bool
normal_start_service_binding_current(const ClusterSemanticActivationRecord *open,
									 const uint8 *root,
									 const ClusterSemanticActivationAckTableV1 *table);

/* Bounded, nonblocking postmaster adapter for the two existing first-OPEN
 * rounds. Only LMON/QVOTEC publish their durable records and admission gates.
 * A reply merely retires this request; readiness is sampled independently. */
bool
cluster_semantic_activation_startup_poll(ClusterSemanticActivationRefusal *refusal)
{
	const uint64 r4 = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	const uint64 target = r4 | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	SemanticActivationFirstStart *start = &semantic_activation_first_start;
	SemanticActivationAdmissionSnapshot before, after;
	ClusterWalSourceRef writer;
	ResourceXGateSnapshot gate, gate_after;
	SemanticServingCut serving, serving_after;
	ClusterSemanticActivationRefusal completion;
	ClusterNormalStartState state;
	uint64 epoch = cluster_epoch_get_current();
	uint64 next_bits;

	semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0, 0);
	if (IsUnderPostmaster || !cluster_shared_config || epoch == 0 || cluster_conf_node_count() != 4
		|| cluster_node_id < 0 || cluster_node_id >= 4)
		return false;
	state = cluster_semantic_normal_start_state();
	if (state == CLUSTER_NORMAL_START_SOURCE_ZERO) {
		if (!semantic_activation_first_writer(&writer, epoch))
			return false;
		if (!start->bound) {
			start->writer = writer;
			start->epoch = epoch;
			start->bound = true;
		}
		if (start->epoch != epoch || memcmp(&start->writer, &writer, sizeof(writer)) != 0)
			return false;
	} else if ((state != CLUSTER_NORMAL_START_TARGET_READY
			   && state != CLUSTER_NORMAL_START_EXISTING_OTHER)
			  || start->bound)
		return false;
	/* The no-PGPROC postmaster observes the original LMON's completed ROOT
	 * handoff, just like ordinary backends. It does not repeat that owner's
	 * durable input read or invoke its role-bound checkpoint observation. */
	if (state == CLUSTER_NORMAL_START_EXISTING_OTHER
		&& !cluster_semantic_activation_recovered_open_current())
		return false;

	semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED, 0, 0);
	if (start->request_seq != 0) {
		if (semantic_activation_snapshot(&before))
			semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED,
											target & ~before.active_bits, before.record_generation);
		if (!semantic_activation_utility_mailbox_poll_completion(start->request_seq, &completion))
			return false;
		start->request_seq = 0;
		if (refusal != NULL)
			*refusal = completion;
		if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK)
			return false;
	}

	if (!semantic_activation_snapshot(&before) || before.transition_closed
		|| before.formation_epoch != epoch || before.record_generation == UINT64_MAX)
		return false;
	semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_RF_DEFERRED,
									target & ~before.active_bits, before.record_generation);
	if (before.active_bits == target && before.record_generation >= 6
		&& cluster_pcm_lock_resource_x_gate_snapshot(&gate) && gate.phase == RESOURCE_X_GATE_OPEN
		&& gate.formation != 0 && gate.formation != UINT64_MAX && gate.freeze_generation != 0
		&& gate.freeze_generation != UINT64_MAX && gate.reserved == 0
		&& semantic_serving_cut_read(&serving) && serving.admission_seq == before.seq
		&& semantic_serving_ready(&serving) && semantic_activation_snapshot(&after)
		&& before.seq == after.seq && cluster_pcm_lock_resource_x_gate_snapshot(&gate_after)
		&& memcmp(&gate, &gate_after, sizeof(gate)) == 0
		&& semantic_serving_cut_read(&serving_after)
		&& memcmp(&serving, &serving_after, sizeof(serving)) == 0
		&& semantic_serving_ready(&serving_after) && cluster_epoch_get_current() == epoch) {
		/* TARGET publication already passed r11_resource_x_open_target's
		 * exact native R8/R10 proof. Observe its still-OPEN native gate here;
		 * native formation (e.g. 1 -> 2) is never a membership epoch. */
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_OK, 0,
										before.record_generation);
		return true;
	}
	/* Normal restart has its own consumer. Followers never acquire the
	 * coordinator's utility slot, even when they reach phase4 first. */
	if (state != CLUSTER_NORMAL_START_SOURCE_ZERO || cluster_node_id != 0)
		return false;
	if (before.active_bits == 0 && before.record_generation == 0)
		next_bits = r4;
	else if (before.active_bits == r4 && before.record_generation == 3)
		next_bits = target;
	else
		return false;
	if (!semantic_activation_utility_mailbox_submit(CLUSTER_SEMANTIC_ENABLE_ALL, before.active_bits,
													next_bits, 0, before.record_generation,
													&start->request_seq))
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD, next_bits,
										before.record_generation);
	return false;
}

ClusterSemanticActivationResult
cluster_semantic_activation_submit(ClusterSemanticActivationAction action,
								   ClusterSemanticActivationRefusal *refusal)
{
	SemanticActivationAdmissionSnapshot snapshot;
	const ClusterSemanticActivationDescriptor *round_descriptor = NULL;
	ClusterSemanticActivationResult result;
	uint64 compiled_bits;
	uint64 remaining_bits;
	uint64 target_bits;
	uint64 request_seq;
	uint32 required_caps = 0;
	uint32 effects;

	if (!semantic_activation_snapshot(&snapshot)) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0, 0);
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	}

	compiled_bits = cluster_semantic_activation_compiled_feature_bitmap();
	if (action != CLUSTER_SEMANTIC_ENABLE_ALL || (snapshot.active_bits & ~compiled_bits) != 0) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										snapshot.record_generation);
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	}

	if (snapshot.active_bits == 0)
		target_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1;
	else {
		remaining_bits = compiled_bits & ~snapshot.active_bits;
		if (snapshot.transition_closed
			|| (snapshot.active_bits & CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1) == 0
			|| remaining_bits == 0 || (remaining_bits & (remaining_bits - 1)) != 0) {
			semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
											snapshot.record_generation);
			return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
		}
		target_bits = snapshot.active_bits | remaining_bits;
	}

	if (!semantic_activation_round_descriptor(snapshot.active_bits, target_bits, 0,
											  &round_descriptor, &required_caps)) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE, 0,
										snapshot.record_generation);
		return CLUSTER_SEMANTIC_ACTIVATION_BAD_STATE;
	}

	if (round_descriptor == &r4_descriptor) {
		result
			= semantic_activation_preflight(action, snapshot.record_generation, refusal, &effects);
		if (!semantic_activation_preopen_pgrd_setup_allowed(action, result))
			return result;
	} else {
		result = round_descriptor->pre_prepare_readiness(snapshot.record_generation, refusal);
		if (result != CLUSTER_SEMANTIC_ACTIVATION_OK)
			return result;
	}

	if (!semantic_activation_utility_mailbox_submit(action, snapshot.active_bits, target_bits, 0,
													snapshot.record_generation, &request_seq)) {
		semantic_activation_set_refusal(refusal, CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD, 0,
										snapshot.record_generation);
		return CLUSTER_SEMANTIC_ACTIVATION_QUORUM_HOLD;
	}

	return semantic_activation_utility_mailbox_wait(request_seq, refusal);
}

const ClusterSemanticActivationDescriptor *
cluster_semantic_activation_r4_descriptor(void)
{
	return &r4_descriptor;
}

const ClusterSemanticActivationDescriptor *
cluster_semantic_activation_r11_resource_x_descriptor(void)
{
	return &r11_resource_x_descriptor;
}

#ifdef USE_PGRAC_CLUSTER

#include "fmgr.h"
#include "miscadmin.h" /* superuser() */

PG_FUNCTION_INFO_V1(pgrac_r4_bit22_cutover_begin);

/*
 * cutover_round_capability_digest -- RF-ROOT P7 (contract step ④e): a
 * deterministic round-identity digest built from the members' admitted
 * incarnations and capability samples (the bit22 round skips the R4 SAMPLE
 * stage, so the coordinator constructs the digest directly).  The digest
 * only needs to bind the round identity — members never verify its value,
 * the ACK table carries it for round identity binding.
 */
static uint64
cutover_round_capability_digest(uint64 members_lo)
{
	uint64 digest = UINT64_C(0x9e3779b97f4a7c15); /* FNV-ish seed */
	int node;

	for (node = 0; node < CLUSTER_MAX_NODES; node++) {
		uint32 word;
		uint32 gen;

		if (node >= 64 || (members_lo & (UINT64_C(1) << node)) == 0)
			continue;
		digest ^= (uint64)node * UINT64_C(0x100000001b3);
		digest ^= cluster_membership_get_last_admitted_incarnation(node);
		if (cluster_sf_peer_capability_word_sample(
				node, CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS, &word, &gen))
			digest ^= (uint64)word ^ ((uint64)gen << 32);
	}
	return digest;
}

/*
 * pgrac_r4_bit22_cutover_begin -- RF-ROOT P7 (contract step ④e): operator
 * entry.  Coordinator-only (superuser + coordinator identity).  Constructs
 * the round from the current formation, builds the migration image from the
 * live shared state, then stages create_prepared + seam + PREPARED REQUEST
 * via cluster_r4_bit22_cutover_begin.  Returns true when staged; the round
 * completes asynchronously (member CLOSED-ACK -> OPEN_APPLIED advance).
 */
Datum
pgrac_r4_bit22_cutover_begin(PG_FUNCTION_ARGS)
{
	ClusterControlRootMigrationRoundV1 round;
	SemanticActivationAdmissionSnapshot snapshot;
	uint64 current_members_lo;
	uint64 current_members_hi;
	uint64 current_epoch;
	int32 current_coordinator_node;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						errmsg("permission denied for pgrac_r4_bit22_cutover_begin"),
						errhint("Only the cluster superuser may drive the bit22 cutover.")));
	if (!semantic_activation_snapshot(&snapshot)
		|| !semantic_activation_ack_current_authority(cluster_node_id, &current_members_lo,
													  &current_members_hi, &current_epoch,
													  &current_coordinator_node)
		|| cluster_node_id != current_coordinator_node)
		PG_RETURN_BOOL(false);

	memset(&round, 0, sizeof(round));
	/* RF-ROOT P9 verification (contract): every wire-encoded field must be
	 * filled — encode_round rejects a zeroed magic/version/bytes and the
	 * create proof binds the coordinator incarnation. */
	memcpy(round.magic, "PCRM", 4);
	round.version = 1;
	round.bytes = sizeof(round);
	round.prepare_generation = snapshot.record_generation + 1;
	round.transition_epoch = current_epoch;
	round.source_feature_bitmap = snapshot.active_bits;
	round.target_feature_bitmap
		= snapshot.active_bits | PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1;
	round.admitted_bitmap_low = current_members_lo;
	round.admitted_bitmap_high = current_members_hi;
	round.capability_sample_digest = cutover_round_capability_digest(current_members_lo);
	round.coordinator_incarnation = cluster_qvotec_get_self_incarnation();
	round.coordinator_node_id = cluster_node_id;

	/* RF-ROOT P9 verification (implementation): the migration image is built by the
	 * LMON tick after the all-member source-close BARRIER COMPLETE (the
	 * online first-open round freezes every member's writers first). */
	{
		bool br = cluster_r4_bit22_cutover_begin(NULL, &round);
		PG_RETURN_BOOL(br);
	}
}

/* Validate the immutable CLEAN bridge without requiring fresh ALIVE from a
 * peer that the original normal-stop owner already proved terminal. */
static bool
normal_start_recovered_service_binding_current(const ClusterSemanticActivationRecord *open,
												 const uint8 *root,
												 const ClusterSemanticActivationAckTableV1 *table)
{
	ClusterRecoveryCheckpointObservationV1 observed;
	ClusterRecoveryCheckpointObservationV1 observed_after;
	ClusterRecoveryTxResultObservationV1 tx, tx_after;
	ClusterRecoveryCtrcResultObservationV1 ctrc, ctrc_after;
	ClusterFormationSnapshotV1 formation;
	const ClusterNormalStartCompletion *input = NormalStartCompletion;

	/* The recovered consumer derives a local thread id below.  Keep this
	 * direct entry point fail-closed when called outside the startup wrapper. */
	if (cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES)
		return false;

	/* RECOVERED activation must consume the published checkpoint owner. */
	if (open == NULL || root == NULL || table == NULL || input == NULL
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_EXISTING_OTHER
		|| !cluster_recovery_checkpoint_observe_v1(&observed)
		|| !cluster_recovery_tx_result_observe_accepted_v1(&tx)
		|| tx.result.state != CLUSTER_RECOVERY_TX_RESULT_COMPLETE
		|| memcmp(&tx.checkpoint, &observed, sizeof(observed)) != 0
		|| !cluster_recovery_ctrc_result_observe_accepted_v1(&ctrc)
		|| ctrc.result.state != CLUSTER_RECOVERY_CTRC_RESULT_COMPLETE
		|| ctrc.service_generation == 0 || ctrc.service_generation != ctrc.result.result_generation
		|| memcmp(&ctrc.checkpoint, &observed, sizeof(observed)) != 0
		|| memcmp(ctrc.result.input_root_sha256, tx.result.input_root_sha256, 32) != 0
		|| observed.slot_generation == 0 || observed.slot_generation == UINT64_MAX
		|| observed.owner.owner_boot == 0 || observed.owner.owner_boot == UINT64_MAX
		|| observed.owner.owner_pid <= 0
		|| input->system_identifier == 0
		|| input->system_identifier != GetSystemIdentifier()
		|| observed.owner.writer.ref.claim.identity.system_identifier != input->system_identifier
		|| open->transition_epoch == 0 || open->transition_epoch == UINT64_MAX
		|| table->transition_epoch == 0 || table->transition_epoch == UINT64_MAX
		|| open->transition_epoch >= table->transition_epoch
		|| observed.owner.writer.epoch != table->transition_epoch
		|| observed.owner.writer.epoch == 0 || observed.owner.writer.epoch == UINT64_MAX
		|| observed.owner.owner_boot != cluster_qvotec_get_self_incarnation()
		|| observed.owner.writer.ref.claim.identity.origin_node_id != cluster_node_id
		|| observed.owner.writer.ref.claim.identity.origin_thread_id != cluster_node_id + 1
		|| observed.owner.writer.ref.claim.identity.origin_owner_incarnation
			   != observed.owner.owner_boot
		|| !cluster_wal_thread_recovered_writer_matches(&observed.owner.writer.ref,
																	 observed.owner.writer.epoch)
		|| memcmp(root, input->pgrd, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES) != 0
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| formation.local_epoch != observed.owner.writer.epoch
		|| formation.startup_formation_generation == 0
		|| formation.startup_formation_generation == UINT64_MAX
		|| formation.self_join_admitted != 1 || formation.self_join_failed
		|| formation.prebump_sync_active
		|| !semantic_activation_bytes_are_zero(formation.reserved, sizeof(formation.reserved))
		|| !semantic_activation_bytes_are_zero(formation.pending_join_bitmap,
														   sizeof(formation.pending_join_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.excluded_bitmap,
														   sizeof(formation.excluded_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.clean_departed_bitmap,
														   sizeof(formation.clean_departed_bitmap))
		|| !semantic_activation_bytes_are_zero(formation.removed_bitmap,
														   sizeof(formation.removed_bitmap)))
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		if ((node < 4) != (formation.membership.membership_state[node] == CLUSTER_MEMBER_MEMBER))
			return false;
		if (node < 4
			&& formation.membership.last_admitted_incarnation[node]
				   != table->expected[node].admitted_incarnation)
			return false;
	}
	/* Consume the independent original TX and CTRC components across the
	 * formation and membership reads. Other service owners remain required. */
	if (!cluster_recovery_checkpoint_observe_v1(&observed_after)
		|| observed_after.slot_generation != observed.slot_generation
		|| memcmp(&observed_after.owner, &observed.owner, sizeof(observed.owner)) != 0
		|| !cluster_recovery_tx_result_observe_accepted_v1(&tx_after)
		|| memcmp(&tx_after, &tx, sizeof(tx)) != 0
		|| !cluster_recovery_ctrc_result_observe_accepted_v1(&ctrc_after)
		|| memcmp(&ctrc_after, &ctrc, sizeof(ctrc)) != 0)
		return false;
	return true;
}

static bool
normal_start_service_binding_current_traced(const ClusterSemanticActivationRecord *open, const uint8 *root,
									 const ClusterSemanticActivationAckTableV1 *table,
									 SemanticStopTrace *trace)
{
	ClusterFormationSnapshotV1 formation;
	const ClusterNormalStartCompletion *input = NormalStartCompletion;

	if (trace != NULL) {
		trace->service_stage = trace->stage;
		trace->have_service = trace->have_writer = trace->have_formation = false;
	}
	/* A recovered start must advance the service epoch before it can expose
	 * the recovered owner.  Do not let the equal-epoch fast path bypass the
	 * physical owner observation required by the RECOVERED -> OPEN handoff. */
	if (semantic_stop_bad(trace, "service.recovered_epoch_not_advanced",
						  cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER
							  && table->transition_epoch == open->transition_epoch))
		return false;
	if (table->transition_epoch == open->transition_epoch) {
		static const uint8 empty_binding[32];
		return !semantic_stop_bytes_ne(trace, "service.same_epoch_restart_binding",
									   table->restart_binding, empty_binding,
									   sizeof(empty_binding));
	}
	if (!cluster_shared_config)
		return !semantic_stop_bad(trace, "service.shared_config_required", true);
	if (trace != NULL && input != NULL) {
		trace->service = *input;
		trace->have_service = true;
	}
	if (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER)
		return !semantic_stop_bad(trace, "service.recovered_owner_proof",
								  !normal_start_recovered_service_binding_current(open, root, table));
	if (!normal_start_record_matches_traced(open, trace)
		|| semantic_stop_ne(trace, "service.epoch", input->epoch, table->transition_epoch)
		|| semantic_stop_bad(trace, "service.open_epoch_zero_or_not_before_restart",
							 open->transition_epoch == 0 || open->transition_epoch >= input->epoch)
		|| semantic_stop_bytes_ne(trace, "service.root", root, input->pgrd,
								  CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES)
		|| semantic_stop_bytes_ne(trace, "service.restart_binding", table->restart_binding,
								  input->restart_binding, 32)
		|| !normal_start_clean_writer_current_traced(input, trace)
		|| !semantic_stop_formation_snapshot(trace, cluster_node_id + 1, &formation)
		|| semantic_stop_ne(trace, "service.formation_epoch", formation.local_epoch, input->epoch)
		|| semantic_stop_ne(trace, "service.formation_generation",
							formation.startup_formation_generation,
							input->clean_formation.formation_marker_generation)
		|| semantic_stop_ne(trace, "service.self_join_admitted", formation.self_join_admitted, 1)
		|| semantic_stop_bad(trace, "service.self_join_failed", formation.self_join_failed)
		|| semantic_stop_bad(trace, "service.prebump_sync_active", formation.prebump_sync_active)
		|| semantic_stop_ne(
			trace, "service.formation_reserved_zero",
			semantic_activation_bytes_are_zero(formation.reserved, sizeof(formation.reserved)),
			true)
		|| semantic_stop_ne(
			trace, "service.pending_join_bitmap_zero",
			semantic_activation_bytes_are_zero(formation.pending_join_bitmap,
											   sizeof(formation.pending_join_bitmap)),
			true)
		|| semantic_stop_ne(trace, "service.excluded_bitmap_zero",
							semantic_activation_bytes_are_zero(formation.excluded_bitmap,
															   sizeof(formation.excluded_bitmap)),
							true)
		|| semantic_stop_ne(
			trace, "service.clean_departed_bitmap_zero",
			semantic_activation_bytes_are_zero(formation.clean_departed_bitmap,
											   sizeof(formation.clean_departed_bitmap)),
			true)
		|| semantic_stop_ne(trace, "service.removed_bitmap_zero",
							semantic_activation_bytes_are_zero(formation.removed_bitmap,
															   sizeof(formation.removed_bitmap)),
							true))
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (trace != NULL)
			trace->member = node;
		if (semantic_stop_ne(trace, "service.member_present",
							 formation.membership.membership_state[node] == CLUSTER_MEMBER_MEMBER,
							 node < 4))
			return false;
		if (node < 4
			&& (semantic_stop_ne(trace, "service.member_incarnation",
								 formation.membership.last_admitted_incarnation[node],
								 input->clean_formation.admitted_incarnation[node])
				|| semantic_stop_ne(trace, "service.ack_incarnation",
									table->expected[node].admitted_incarnation,
									input->clean_formation.admitted_incarnation[node])))
			return false;
	}
	if (trace != NULL)
		trace->member = -1;
	return true;
}

static bool
normal_start_service_binding_current(const ClusterSemanticActivationRecord *open, const uint8 *root,
									 const ClusterSemanticActivationAckTableV1 *table)
{
	return normal_start_service_binding_current_traced(open, root, table, NULL);
}

bool
cluster_semantic_activation_recovered_open_current(void)
{
	const ClusterNormalStartCompletion *input = NormalStartCompletion;
	SemanticServingCut before, after;
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];

	if (cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_EXISTING_OTHER
		|| input == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT
		|| input->node_id != cluster_node_id || !semantic_serving_cut_read(&before)
		|| input->system_identifier != before.system_identifier || input->epoch != before.epoch
		|| input->boot_incarnation != before.members[cluster_node_id]
		|| !semantic_serving_ready(&before)
		|| !semantic_activation_pgrd_snapshot_copy(root)
		|| memcmp(root, input->pgrd, sizeof(root)) != 0)
		return false;
	/* Only the original LMON publisher performs the durable serving ROOT
	 * operation. Ordinary backends and postmaster consume its completed cut;
	 * an INSTALL observation or historical OPEN is not a substitute. */
	return cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER
		   && NormalStartCompletion == input && semantic_serving_cut_read(&after)
		   && memcmp(&before, &after, sizeof(before)) == 0 && semantic_serving_ready(&after);
}

static ClusterNormalStopPollResult
semantic_normal_stop_match_mode(
	const ClusterSemanticActivationRecord *open_record,
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 member_incarnations_out[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT], const char **reason_out,
	SemanticStopTrace *trace, bool use_open_view, bool allow_stop)
{
	ClusterNormalStopPollResult result = CLUSTER_NORMAL_STOP_INVALID;
	const char *reason = "SEMANTIC_STOP_IDENTITY_INVALID";
	const uint64 target_bits = CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
							   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1;
	SemanticActivationAdmissionSnapshot before, after;
	ClusterSemanticActivationAckTableV1 table, table_after;
	ClusterSemanticOpenProofIdentity proof = { 0 }, proof_after = { 0 };
	SemanticOpenProofStatus proof_status;
	ClusterUndoRootDescriptorV1 descriptor;
	ClusterSemanticResourceXPeerOpenResult image;
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint8 root_after[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 lo, hi, epoch, expected_members;
	int32 coordinator;
	uint32 caps;
	int node;

	if (member_incarnations_out != NULL)
		memset(member_incarnations_out, 0, sizeof(uint64) * CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT);
	/* The input must come from the existing durable-record consumer. This
	 * read-only matcher neither replaces that producer nor closes admission. */
	if (semantic_stop_ne(trace, "input.under_postmaster", IsUnderPostmaster, true)
		|| semantic_stop_bad(trace, "input.open_missing", open_record == NULL)
		|| semantic_stop_bad(trace, "input.root_missing", root_descriptor == NULL)
		|| semantic_stop_outside(trace, "input.node_id", cluster_node_id, 0,
								 CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT - 1)
		|| semantic_stop_bad(trace, "input.admission_missing", SemanticActivationShmem == NULL)
		|| semantic_stop_bad(trace, "input.ack_missing", SemanticActivationAckTable == NULL)
		|| semantic_stop_bad(trace, "input.pgrd_missing", SemanticActivationPgrdSnapshot == NULL))
		goto done;
	if (trace != NULL) {
		trace->open = *open_record;
		trace->system_identifier = GetSystemIdentifier();
		memcpy(trace->root_expected, root_descriptor, sizeof(trace->root_expected));
		trace->have_open = true;
	}
	/* The complete OPEN carrier declares participants. Unused profile slots
	 * cannot contribute shutdown votes or force an otherwise valid pair out. */
	expected_members = cluster_shared_config ? open_record->admitted_members_lo : UINT64_C(15);
	if (semantic_stop_outside(trace, "open.members_nonempty", expected_members, 1, UINT64_MAX)
		|| semantic_stop_ne(
			trace, "open.members_range",
			expected_members & ~((UINT64_C(1) << CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT) - 1), 0)
		|| semantic_stop_ne(trace, "open.local_member",
							(expected_members & (UINT64_C(1) << cluster_node_id)) != 0, true)
		|| semantic_stop_ne(trace, "open.coordinator_member", (expected_members & UINT64_C(1)) != 0,
							true))
		goto done;
	if (semantic_stop_ne(trace, "open.phase", open_record->phase, CLUSTER_SEMANTIC_PHASE_OPEN)
		|| semantic_stop_outside(trace, "open.record_generation", open_record->record_generation, 6,
								 UINT64_MAX - 1)
		|| semantic_stop_ne(trace, "open.source_features", open_record->source_feature_bitmap,
							CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1)
		|| semantic_stop_ne(trace, "open.target_features", open_record->target_feature_bitmap,
							target_bits)
		|| semantic_stop_outside(trace, "open.transition_epoch", open_record->transition_epoch, 0,
								 UINT64_MAX - 1)
		|| semantic_stop_ne(trace, "open.coordinator_node", open_record->coordinator_node, 0)
		|| semantic_stop_outside(trace, "open.coordinator_incarnation",
								 open_record->coordinator_incarnation, 1, UINT64_MAX - 1)
		|| semantic_stop_ne(trace, "open.members_lo", open_record->admitted_members_lo,
							expected_members)
		|| semantic_stop_ne(trace, "open.members_hi", open_record->admitted_members_hi, 0)
		|| semantic_stop_outside(trace, "open.capability_digest",
								 open_record->capability_sample_digest, 1, UINT64_MAX)
		|| semantic_stop_ne(trace, "open.rollback_features", open_record->rollback_feature_bitmap,
							0)
		|| semantic_stop_ne(trace, "root.decode",
							cluster_undo_root_descriptor_decode(root_descriptor,
																GetSystemIdentifier(), &descriptor),
							CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID)
		|| semantic_stop_ne(trace, "root.kind", descriptor.root_kind, CLUSTER_UNDO_ROOT_KIND_SHARED)
		|| semantic_stop_ne(trace, "root.owner_node", descriptor.owner_node, (uint64)(int64)-1))
		goto done;
	result = CLUSTER_NORMAL_STOP_PENDING;
	reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
	if (semantic_stop_pending_if(trace, "before.admission_snapshot",
								 !semantic_activation_snapshot(&before)))
		goto done;
	if (use_open_view) {
		proof_status = semantic_open_proof_snapshot_diagnostic(&table, &proof, allow_stop, trace);
		if (proof_status == SEMANTIC_OPEN_PROOF_PENDING
			|| proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN
			|| proof_status == SEMANTIC_OPEN_PROOF_OBSERVATION_PENDING) {
			(void)semantic_stop_pending_if(trace,
										   proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN
											   ? "before.ack_table_torn"
											   : "before.open_proof_pending",
										   true);
			goto done;
		}
		if (proof_status == SEMANTIC_OPEN_PROOF_INVALID) {
			result = CLUSTER_NORMAL_STOP_INVALID;
			reason = "SEMANTIC_STOP_IDENTITY_INVALID";
			goto done;
		}
	} else if (semantic_stop_pending_if(trace, "before.ack_table_snapshot",
										!semantic_activation_ack_table_snapshot(&table)))
		goto done;
	if (semantic_stop_pending_if(trace, "before.pgrd_snapshot",
								 !semantic_activation_pgrd_snapshot_copy(root))
		|| semantic_stop_pending_if(
			trace, "before.current_authority",
			!semantic_activation_ack_current_authority_internal(
				cluster_node_id, &lo, &hi, &epoch, &coordinator, open_record, root_descriptor)))
		goto done;
	if (trace != NULL) {
		trace->stage = "before";
		trace->before = before;
		trace->table = table;
		memcpy(trace->root_before, root, sizeof(root));
		trace->members_lo[0] = lo;
		trace->members_hi[0] = hi;
		trace->formation_epoch[0] = epoch;
		trace->coordinator[0] = coordinator;
		trace->have_before = true;
	}
	result = CLUSTER_NORMAL_STOP_INVALID;
	reason = "SEMANTIC_STOP_IDENTITY_INVALID";
	if (semantic_stop_bad(trace, "admission.transition_closed", before.transition_closed)
		|| semantic_stop_ne(trace, "admission.active_bits", before.active_bits, target_bits)
		|| semantic_stop_ne(trace, "admission.record_generation", before.record_generation,
							open_record->record_generation)
		|| semantic_stop_ne(trace, "admission.formation_epoch", before.formation_epoch, epoch)
		|| semantic_stop_ne(trace, "authority.members_lo", lo, expected_members)
		|| semantic_stop_ne(trace, "authority.members_hi", hi, 0)
		|| semantic_stop_ne(trace, "authority.coordinator", coordinator, 0)
		|| !normal_start_service_binding_current_traced(open_record, root_descriptor, &table, trace)
		|| semantic_stop_ne(trace, "ack.stage", table.stage,
							CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED)
		|| semantic_stop_ne(trace, "ack.flags", table.flags,
							CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
								| CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE)
		|| semantic_stop_ne(trace, "ack.coordinator_node", table.coordinator_node,
							open_record->coordinator_node)
		|| semantic_stop_ne(trace, "ack.transition_epoch", table.transition_epoch, epoch)
		|| semantic_stop_ne(trace, "ack.record_generation", table.record_generation,
							open_record->record_generation)
		|| semantic_stop_ne(trace, "ack.source_features", table.source_feature_bitmap,
							open_record->source_feature_bitmap)
		|| semantic_stop_ne(trace, "ack.target_features", table.target_feature_bitmap,
							open_record->target_feature_bitmap)
		|| semantic_stop_ne(trace, "ack.rollback_features", table.rollback_feature_bitmap,
							open_record->rollback_feature_bitmap)
		|| semantic_stop_ne(trace, "ack.members_lo", table.expected_members_lo,
							open_record->admitted_members_lo)
		|| semantic_stop_ne(trace, "ack.members_hi", table.expected_members_hi,
							open_record->admitted_members_hi)
		|| semantic_stop_ne(trace, "ack.capability_digest", table.capability_sample_digest,
							open_record->capability_sample_digest)
		|| semantic_stop_outside(trace, "ack.coordinator_incarnation",
								 open_record->coordinator_incarnation, 0,
								 table.expected[0].admitted_incarnation)
		|| semantic_stop_bytes_ne(trace, "root.current", root, root_descriptor, sizeof(root)))
		goto done;
	caps = cluster_ic_local_capability_word();
	if (trace != NULL) {
		trace->caps = caps;
		trace->have_caps = true;
	}
	image = semantic_activation_ack_complete_image_check_internal(
		&table, lo, hi, epoch, coordinator, cluster_node_id, caps, open_record, root_descriptor,
		trace);
	if (image != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH) {
		(void)semantic_stop_ne(trace, "ack.image_result", image,
							   CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH);
		if (image == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING) {
			result = CLUSTER_NORMAL_STOP_PENDING;
			reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
			if (trace != NULL && trace->pending_predicate == NULL) {
				trace->pending_predicate = "ack.image_observation_pending";
				trace->pending_member = trace->failure_member;
			}
		}
		goto done;
	}
	/* Do not splice a gate, all-member carrier and PGRD from different
	 * publications. Caller still has to bind and recheck the full identity
	 * around its own leave-lock publication and producer cut. */
	result = CLUSTER_NORMAL_STOP_PENDING;
	reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
	if (semantic_stop_pending_if(trace, "after.admission_snapshot",
								 !semantic_activation_snapshot(&after)))
		goto done;
	if (use_open_view) {
		proof_status = semantic_open_proof_snapshot_diagnostic(&table_after, &proof_after,
															   allow_stop, trace);
		if (proof_status == SEMANTIC_OPEN_PROOF_PENDING
			|| proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN
			|| proof_status == SEMANTIC_OPEN_PROOF_OBSERVATION_PENDING) {
			(void)semantic_stop_pending_if(trace,
										   proof_status == SEMANTIC_OPEN_PROOF_TABLE_TORN
											   ? "after.ack_table_torn"
											   : "after.open_proof_pending",
										   true);
			goto done;
		}
		if (proof_status == SEMANTIC_OPEN_PROOF_INVALID) {
			result = CLUSTER_NORMAL_STOP_INVALID;
			reason = "SEMANTIC_STOP_IDENTITY_INVALID";
			goto done;
		}
	} else if (semantic_stop_pending_if(trace, "after.ack_table_snapshot",
										!semantic_activation_ack_table_snapshot(&table_after)))
		goto done;
	if (semantic_stop_pending_if(trace, "after.pgrd_snapshot",
								 !semantic_activation_pgrd_snapshot_copy(root_after))
		|| semantic_stop_pending_if(
			trace, "after.current_authority",
			!semantic_activation_ack_current_authority_internal(
				cluster_node_id, &lo, &hi, &epoch, &coordinator, open_record, root_descriptor)))
		goto done;
	if (trace != NULL) {
		trace->stage = "after";
		trace->after = after;
		trace->table_after = table_after;
		memcpy(trace->root_after, root_after, sizeof(root_after));
		trace->members_lo[1] = lo;
		trace->members_hi[1] = hi;
		trace->formation_epoch[1] = epoch;
		trace->coordinator[1] = coordinator;
		trace->have_after = true;
	}
	if (before.seq != after.seq || before.active_bits != after.active_bits
		|| before.record_generation != after.record_generation
		|| before.formation_epoch != after.formation_epoch
		|| before.transition_closed != after.transition_closed
		|| memcmp(&table, &table_after, sizeof(table)) != 0
		|| (use_open_view && memcmp(&proof, &proof_after, sizeof(proof)) != 0)
		|| memcmp(root, root_after, sizeof(root)) != 0) {
		(void)semantic_stop_pending_if(trace, "publication.changed", true);
		goto done;
	}
	result = CLUSTER_NORMAL_STOP_INVALID;
	reason = "SEMANTIC_STOP_IDENTITY_INVALID";
	if (semantic_stop_ne(trace, "authority.members_lo", lo, expected_members)
		|| semantic_stop_ne(trace, "authority.members_hi", hi, 0)
		|| semantic_stop_ne(trace, "authority.formation_epoch", epoch, before.formation_epoch)
		|| semantic_stop_ne(trace, "authority.coordinator", coordinator, 0)
		|| semantic_stop_caps_changed(trace, caps)
		|| !normal_start_service_binding_current_traced(open_record, root_descriptor, &table_after, trace))
		goto done;
	image = semantic_activation_ack_complete_image_check_internal(
		&table_after, lo, hi, epoch, coordinator, cluster_node_id, caps, open_record,
		root_descriptor, trace);
	if (image != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH) {
		(void)semantic_stop_ne(trace, "ack.image_result", image,
							   CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH);
		if (image == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING) {
			result = CLUSTER_NORMAL_STOP_PENDING;
			reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
			if (trace != NULL && trace->pending_predicate == NULL) {
				trace->pending_predicate = "ack.image_observation_pending";
				trace->pending_member = trace->failure_member;
			}
		}
		goto done;
	}
	if (member_incarnations_out != NULL)
		for (node = 0; node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT; node++)
			if ((expected_members & (UINT64_C(1) << node)) != 0)
				member_incarnations_out[node] = table_after.expected[node].admitted_incarnation;
	result = CLUSTER_NORMAL_STOP_READY;
	reason = "SEMANTIC_STOP_IDENTITY_READY";
done:
	if (reason_out != NULL)
		*reason_out = reason;
	return result;
}

/* Stop consumes the same complete proof, without reopening online admission.
 * Its original strict image checks and both publication cuts remain intact. */
static ClusterNormalStopPollResult
semantic_normal_stop_match_impl(
	const ClusterSemanticActivationRecord *open_record,
	const uint8 root_descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 member_incarnations_out[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT], const char **reason_out,
	SemanticStopTrace *trace)
{
	return semantic_normal_stop_match_mode(open_record, root_descriptor,
		member_incarnations_out, reason_out, trace, true, true);
}

static ClusterNormalStopPollResult
semantic_serving_match(const ClusterSemanticActivationRecord *open, const uint8 *root)
{
	return semantic_normal_stop_match_mode(open, root, NULL, NULL, NULL,
		semantic_serving.cut.open_proof.source == CLUSTER_SEMANTIC_OPEN_PROOF_REBOUND, false);
}

static void
semantic_stop_hex(const uint8 *bytes, Size length, char out[65])
{
	static const char digits[] = "0123456789abcdef";
	if (length > 32) {
		strlcpy(out, "unavailable", 65);
		return;
	}
	for (Size i = 0; i < length; i++) {
		out[2 * i] = digits[bytes[i] >> 4];
		out[2 * i + 1] = digits[bytes[i] & 15];
	}
	out[2 * length] = '\0';
}

static void
semantic_stop_log_open(const char *label, const ClusterSemanticActivationRecord *open)
{
	ereport(
		LOG,
		(errmsg(
			"semantic normal-stop %s.phase=%u %s.record_generation=" UINT64_FORMAT
			" transition_epoch=" UINT64_FORMAT " source_features=" UINT64_FORMAT
			" target_features=" UINT64_FORMAT " rollback_features=" UINT64_FORMAT
			" coordinator=%u coordinator_incarnation=" UINT64_FORMAT " members_lo=" UINT64_FORMAT
			" members_hi=" UINT64_FORMAT " capability_sample_digest=" UINT64_FORMAT,
			label, (unsigned)open->phase, label, open->record_generation, open->transition_epoch,
			open->source_feature_bitmap, open->target_feature_bitmap, open->rollback_feature_bitmap,
			open->coordinator_node, open->coordinator_incarnation, open->admitted_members_lo,
			open->admitted_members_hi, open->capability_sample_digest)));
}

static void
semantic_stop_log_root(const char *label, const uint8 *bytes, uint64 system_identifier)
{
	ClusterUndoRootDescriptorV1 descriptor;
	uint8 digest[32];
	char hash[65] = "unavailable", uuid[65];
	ClusterUndoRootDescriptorState status;
	if (normal_start_sha256(bytes, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES, digest))
		semantic_stop_hex(digest, sizeof(digest), hash);
	status = cluster_undo_root_descriptor_decode(bytes, system_identifier, &descriptor);
	if (status != CLUSTER_UNDO_ROOT_DESCRIPTOR_VALID) {
		ereport(LOG, (errmsg("semantic normal-stop root.%s decode=%u sha256=%s", label,
							 (unsigned)status, hash)));
		return;
	}
	semantic_stop_hex(descriptor.root_uuid, sizeof(descriptor.root_uuid), uuid);
	ereport(LOG, (errmsg("semantic normal-stop root.%s decode=%u system_identifier=" UINT64_FORMAT
						 " descriptor_incarnation=" UINT64_FORMAT " namespace_id=" UINT64_FORMAT
						 " kind=%u owner=%d ordinal=%u uuid=%s sha256=%s",
						 label, (unsigned)status, descriptor.system_identifier,
						 descriptor.descriptor_incarnation, descriptor.namespace_id,
						 descriptor.root_kind, descriptor.owner_node, descriptor.root_ordinal, uuid,
						 hash)));
}

static void
semantic_stop_log_tuple(const char *sample, const char *kind, int node,
						const SemanticActivationAckTuple *tuple)
{
	ereport(LOG, (errmsg("semantic normal-stop sample=%s ack.%s node=%d node_id=%u"
						 " boot_id=" UINT64_FORMAT " admitted_incarnation=" UINT64_FORMAT
						 " control_connection_generation=" UINT64_FORMAT " capability_word=%u"
						 " capability_generation=" UINT64_FORMAT " transition_epoch=" UINT64_FORMAT
						 " record_generation=" UINT64_FORMAT,
						 sample, kind, node, tuple->node_id, tuple->boot_id,
						 tuple->admitted_incarnation, tuple->control_connection_generation,
						 tuple->capability_word, tuple->capability_generation,
						 tuple->transition_epoch, tuple->record_generation)));
}

static void
semantic_stop_log_snapshot(const SemanticStopTrace *trace, bool after)
{
	const char *label = after ? "after" : "before";
	const SemanticActivationAdmissionSnapshot *admission = after ? &trace->after : &trace->before;
	const ClusterSemanticActivationAckTableV1 *table = after ? &trace->table_after : &trace->table;
	char binding[65];
	int i = after ? 1 : 0;
	if (!(after ? trace->have_after : trace->have_before)) {
		ereport(LOG, (errmsg("semantic normal-stop snapshot=%s available=0", label)));
		return;
	}
	semantic_stop_hex(table->restart_binding, sizeof(table->restart_binding), binding);
	ereport(LOG,
			(errmsg("semantic normal-stop admission.%s.seq=" UINT64_FORMAT
					" active_bits=" UINT64_FORMAT " record_generation=" UINT64_FORMAT
					" formation_epoch=" UINT64_FORMAT " transition_closed=%d"
					" authority.members_lo=" UINT64_FORMAT " authority.members_hi=" UINT64_FORMAT
					" authority.formation_epoch=" UINT64_FORMAT " authority.coordinator=%d",
					label, admission->seq, admission->active_bits, admission->record_generation,
					admission->formation_epoch, admission->transition_closed, trace->members_lo[i],
					trace->members_hi[i], trace->formation_epoch[i], trace->coordinator[i])));
	ereport(LOG,
			(errmsg("semantic normal-stop ack.%s.round_nonce=" UINT64_FORMAT
					" publication_seq=" UINT64_FORMAT " stage=%u flags=%u coordinator=%u"
					" transition_epoch=" UINT64_FORMAT " record_generation=" UINT64_FORMAT
					" source_features=" UINT64_FORMAT " target_features=" UINT64_FORMAT
					" rollback_features=" UINT64_FORMAT " capability_sample_digest=" UINT64_FORMAT
					" expected_members_lo=" UINT64_FORMAT " expected_members_hi=" UINT64_FORMAT
					" observed_members_lo=" UINT64_FORMAT " observed_members_hi=" UINT64_FORMAT
					" restart_binding=%s",
					label, table->round_nonce,
					pg_atomic_read_u64((pg_atomic_uint64 *)&table->publication_seq), table->stage,
					table->flags, table->coordinator_node, table->transition_epoch,
					table->record_generation, table->source_feature_bitmap,
					table->target_feature_bitmap, table->rollback_feature_bitmap,
					table->capability_sample_digest, table->expected_members_lo,
					table->expected_members_hi, table->observed_members_lo,
					table->observed_members_hi, binding)));
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (!semantic_activation_ack_member_present(table->expected_members_lo,
													table->expected_members_hi, node))
			continue;
		semantic_stop_log_tuple(label, "expected", node, &table->expected[node]);
		semantic_stop_log_tuple(label, "observed", node, &table->observed[node]);
	}
	semantic_stop_log_root(label, after ? trace->root_after : trace->root_before,
						   trace->system_identifier);
}

static void
semantic_stop_log_wal_identity(const char *label, const ClusterControlRootIdentity *identity)
{
	char storage[65], authority[65];
	semantic_stop_hex(identity->storage_uuid, sizeof(identity->storage_uuid), storage);
	semantic_stop_hex(identity->authority_uuid, sizeof(identity->authority_uuid), authority);
	ereport(LOG, (errmsg("semantic normal-stop %s.system_identifier=" UINT64_FORMAT
						 " storage_uuid=%s authority_uuid=%s origin_thread=%u origin_node=%d"
						 " claim_created_at=" INT64_FORMAT
						 " claim_crc=%u owner_incarnation=" UINT64_FORMAT
						 " root_lineage_seq=" UINT64_FORMAT,
						 label, identity->system_identifier, storage, authority,
						 identity->origin_thread_id, identity->origin_node_id,
						 identity->thread_claim_created_at, identity->thread_claim_crc32c,
						 identity->origin_owner_incarnation, identity->root_lineage_seq)));
}

static void
semantic_stop_log_service(const SemanticStopTrace *trace)
{
	const ClusterNormalStartCompletion *service = &trace->service;
	ClusterSemanticActivationRecord open;
	char binding[65];
	char predecessor[65], exit_evidence[65];
	ereport(LOG, (errmsg("semantic normal-stop service.sample_stage=%s service.available=%d"
						 " writer.available=%d formation.available=%d",
						 trace->service_stage != NULL ? trace->service_stage : "unavailable",
						 trace->have_service, trace->have_writer, trace->have_formation)));
	if (!trace->have_service)
		return;
	semantic_stop_hex(service->restart_binding, sizeof(service->restart_binding), binding);
	semantic_stop_hex(service->clean_input.predecessor_root_sha256, 32, predecessor);
	semantic_stop_hex(service->clean_input.exit_evidence_sha256, 32, exit_evidence);
	ereport(
		LOG,
		(errmsg("semantic normal-stop service.state=%u node=%d system_identifier=" UINT64_FORMAT
				" boot_incarnation=" UINT64_FORMAT " epoch=" UINT64_FORMAT " restart_binding=%s"
				" clean_formation_generation=" UINT64_FORMAT " clean_formation_epoch=" UINT64_FORMAT
				" clean_members_lo=" UINT64_FORMAT " clean_members_hi=" UINT64_FORMAT
				" clean_arbiter=" UINT64_FORMAT " clean_arbiter_incarnation=" UINT64_FORMAT
				" expected_timeline=%u expected_database_incarnation=" UINT64_FORMAT
				" expected_config_generation=" UINT64_FORMAT
				" expected_claim_generation=" UINT64_FORMAT,
				pg_atomic_read_u32((pg_atomic_uint32 *)&service->state), service->node_id,
				service->system_identifier, service->boot_incarnation, service->epoch, binding,
				service->clean_formation.formation_marker_generation,
				service->clean_formation.formation_epoch, service->clean_formation.members_lo,
				service->clean_formation.members_hi, service->clean_formation.arbiter_node,
				service->clean_formation.arbiter_incarnation, service->clean_input.timeline,
				service->clean_input.successor.database_incarnation,
				service->clean_input.successor.config_generation,
				service->clean_input.successor.claim_generation)));
	ereport(
		LOG,
		(errmsg(
			"semantic normal-stop service.binding_input.root_sequence=" UINT64_FORMAT
			" predecessor_root_sha256=%s exit_evidence_sha256=%s config_generation=" UINT64_FORMAT,
			service->clean_input.predecessor_root_sequence, predecessor, exit_evidence,
			service->clean_input.config_generation)));
	if (cluster_semantic_activation_record_decode(service->pgsa, &open, NULL))
		semantic_stop_log_open("service.open", &open);
	semantic_stop_log_root("service", service->pgrd, trace->system_identifier);
	semantic_stop_log_wal_identity("service.expected_writer",
								   &service->clean_input.successor.identity);
	if (trace->have_writer) {
		semantic_stop_hex(trace->writer.claim.claim_sha256,
						  sizeof(trace->writer.claim.claim_sha256), binding);
		ereport(LOG, (errmsg("semantic normal-stop service.current_writer.timeline=%u"
							 " database_incarnation=" UINT64_FORMAT
							 " max_config_generation=" UINT64_FORMAT " claim_sha256=%s",
							 trace->writer.timeline, trace->writer.claim.database_incarnation,
							 trace->writer.claim.max_config_generation, binding)));
		semantic_stop_log_wal_identity("service.current_writer", &trace->writer.claim.identity);
	}
	if (trace->have_formation) {
		char pending[65], excluded[65], departed[65], removed[65], reserved[65];
		semantic_stop_hex(trace->formation.pending_join_bitmap,
						  sizeof(trace->formation.pending_join_bitmap), pending);
		semantic_stop_hex(trace->formation.excluded_bitmap,
						  sizeof(trace->formation.excluded_bitmap), excluded);
		semantic_stop_hex(trace->formation.clean_departed_bitmap,
						  sizeof(trace->formation.clean_departed_bitmap), departed);
		semantic_stop_hex(trace->formation.removed_bitmap, sizeof(trace->formation.removed_bitmap),
						  removed);
		semantic_stop_hex(trace->formation.reserved, sizeof(trace->formation.reserved), reserved);
		ereport(LOG,
				(errmsg("semantic normal-stop service.current_formation.epoch=" UINT64_FORMAT
						" generation=" UINT64_FORMAT
						" self_join_admitted=%u self_join_failed=%u prebump=%u"
						" pending_join_bitmap=%s excluded_bitmap=%s clean_departed_bitmap=%s "
						"removed_bitmap=%s reserved=%s",
						trace->formation.local_epoch, trace->formation.startup_formation_generation,
						trace->formation.self_join_admitted, trace->formation.self_join_failed,
						trace->formation.prebump_sync_active, pending, excluded, departed, removed,
						reserved)));
	}
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (node >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT && node != trace->failure_member)
			continue;
		ereport(
			LOG,
			(errmsg("semantic normal-stop service.member=%d expected_incarnation=" UINT64_FORMAT
					" current_available=%d current_state=%u current_incarnation=" UINT64_FORMAT,
					node,
					node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT
						? service->clean_formation.admitted_incarnation[node]
						: 0,
					trace->have_formation,
					trace->have_formation ? trace->formation.membership.membership_state[node] : 0,
					trace->have_formation
						? trace->formation.membership.last_admitted_incarnation[node]
						: 0)));
	}
}

static void
semantic_stop_note_held_lock(LWLock *lock pg_attribute_unused(),
							 LWLockMode mode pg_attribute_unused(), void *context)
{
	*(bool *)context = true;
}

static void
semantic_stop_emit_first_trace(void)
{
	const SemanticStopTrace *trace = &semantic_stop_first_trace;
	char expected[96], current[96];
	bool held = false;
	if (semantic_stop_trace_reported || trace->predicate[0] == '\0' || CritSectionCount != 0)
		return;
	ForEachLWLockHeldByMe(semantic_stop_note_held_lock, &held);
	if (held)
		return;
	/* Set before LOG hooks can reenter. The stored image stays immutable. */
	semantic_stop_trace_reported = true;
	if (trace->byte_count != 0) {
		uint8 digest[32];
		if (trace->byte_count <= 32) {
			semantic_stop_hex(trace->expected_bytes, trace->byte_count, expected);
			semantic_stop_hex(trace->current_bytes, trace->byte_count, current);
		} else {
			strlcpy(expected, "sha256-unavailable", sizeof(expected));
			strlcpy(current, "sha256-unavailable", sizeof(current));
			if (normal_start_sha256(trace->expected_bytes, trace->byte_count, digest))
				semantic_stop_hex(digest, sizeof(digest), expected);
			if (normal_start_sha256(trace->current_bytes, trace->byte_count, digest))
				semantic_stop_hex(digest, sizeof(digest), current);
		}
	} else {
		if (trace->range)
			snprintf(expected, sizeof(expected), UINT64_FORMAT ".." UINT64_FORMAT, trace->expected,
					 trace->upper);
		else
			snprintf(expected, sizeof(expected), UINT64_FORMAT, trace->expected);
		snprintf(current, sizeof(current), UINT64_FORMAT, trace->current);
	}
	ereport(LOG, (errmsg("semantic normal-stop identity rejection node=%d predicate=%s"
						 " stage=%s member=%d expected=%s current=%s byte_count=%zu",
						 trace->local_node, trace->predicate, trace->failure_stage,
						 trace->failure_member, expected, current, trace->byte_count)));
	if (trace->have_open) {
		semantic_stop_log_open("open", &trace->open);
		semantic_stop_log_root("expected", trace->root_expected, trace->system_identifier);
	}
	semantic_stop_log_snapshot(trace, false);
	semantic_stop_log_snapshot(trace, true);
	ereport(LOG,
			(errmsg("semantic normal-stop capability.before_available=%d before_word=%u"
					" after_available=%d after_word=%u",
					trace->have_caps, trace->caps, trace->have_caps_after, trace->caps_after)));
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		if (!trace->live[node].sampled)
			continue;
		ereport(LOG,
				(errmsg("semantic normal-stop sample_stage=%s live.member=%d"
						" state_available=%d state=%u admitted_incarnation=" UINT64_FORMAT
						" self_incarnation=" UINT64_FORMAT
						" capability_available=%d capability_valid=%d"
						" capability_generation=%u capability_word=%u tuple_available=%d",
						trace->live[node].stage, node, trace->live[node].have_state,
						trace->live[node].state, trace->live[node].admitted, trace->live[node].self,
						trace->live[node].have_capability, trace->live[node].capability.valid,
						trace->live[node].capability.generation, trace->live[node].capability.bits,
						trace->live[node].have_tuple)));
		if (trace->live[node].have_tuple)
			semantic_stop_log_tuple(trace->live[node].stage, "current", node,
									&trace->live[node].tuple);
	}
	semantic_stop_log_service(trace);
}

static TimestampTz semantic_stop_pending_last;
static uint64 semantic_stop_pending_suppressed;
StaticAssertDecl(sizeof(((SemanticStopTrace *)0)->pending_predicate)
						 + sizeof(((SemanticStopTrace *)0)->pending_member)
						 + sizeof(((SemanticStopTrace *)0)->pending_operands_known)
						 + sizeof(((SemanticStopTrace *)0)->pending_expected)
						 + sizeof(((SemanticStopTrace *)0)->pending_current)
						 + sizeof(semantic_stop_pending_last)
						 + sizeof(semantic_stop_pending_suppressed)
					 <= 64,
				 "semantic pending diagnostics exceed 64-byte field budget");

static void
semantic_stop_emit_pending(const char *predicate, int member, const char *stage, uint64 expected,
						   uint64 current, bool operands_known)
{
	bool held = false;
	TimestampTz now;
	if (!cluster_trace_normal_stop || !cluster_normal_stop_requested())
		return;
	if (CritSectionCount != 0) {
		semantic_stop_pending_suppressed++;
		return;
	}
	ForEachLWLockHeldByMe(semantic_stop_note_held_lock, &held);
	if (held) {
		semantic_stop_pending_suppressed++;
		return;
	}
	now = GetCurrentTimestamp();
	if (semantic_stop_pending_last != 0 && now >= semantic_stop_pending_last
		&& now - semantic_stop_pending_last < INT64CONST(1000000)) {
		semantic_stop_pending_suppressed++;
		return;
	}
	semantic_stop_pending_last = now;
	ereport(LOG, (errmsg("semantic normal-stop identity pending predicate=%s member=%d stage=%s"
						 " expected=" UINT64_FORMAT " current=" UINT64_FORMAT
						 " operands_known=%d suppressed=" UINT64_FORMAT,
						 predicate, member, stage, expected, current, operands_known,
						 semantic_stop_pending_suppressed)));
	semantic_stop_pending_suppressed = 0;
}

static pg_noinline ClusterNormalStopPollResult
semantic_normal_stop_match_traced(const ClusterSemanticActivationRecord *open, const uint8 *root,
								  uint64 *incarnations, const char **reason)
{
	SemanticStopTrace trace;
	ClusterNormalStopPollResult result;
	memset(&trace, 0, sizeof(trace));
	trace.stage = "input";
	trace.member = -1;
	trace.local_node = cluster_node_id;
	result = semantic_normal_stop_match_impl(open, root, incarnations, reason, &trace);
	if (result == CLUSTER_NORMAL_STOP_INVALID && semantic_stop_first_trace.predicate[0] == '\0') {
		if (trace.predicate[0] == '\0')
			(void)semantic_stop_bad(&trace, "matcher.unclassified", true);
		semantic_stop_first_trace = trace;
	}
	if (result == CLUSTER_NORMAL_STOP_PENDING)
		semantic_stop_emit_pending(
			trace.pending_predicate != NULL
				? trace.pending_predicate
				: (trace.predicate[0] != '\0' ? trace.predicate : "matcher.unclassified"),
			trace.pending_predicate != NULL ? trace.pending_member : trace.failure_member,
			trace.stage, trace.pending_expected, trace.pending_current,
			trace.pending_operands_known);
	semantic_stop_emit_first_trace();
	return result;
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_match(const ClusterSemanticActivationRecord *open,
								   const uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
								   uint64 incarnations[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT],
								   const char **reason)
{
	if (!cluster_trace_normal_stop)
		return semantic_normal_stop_match_impl(open, root, incarnations, reason, NULL);
	if (!cluster_normal_stop_requested()) {
		semantic_stop_trace_reported = false;
		semantic_stop_pending_last = 0;
		semantic_stop_pending_suppressed = 0;
		memset(&semantic_stop_first_trace, 0, sizeof(semantic_stop_first_trace));
		return semantic_normal_stop_match_impl(open, root, incarnations, reason, NULL);
	}
	if (semantic_stop_trace_reported)
		return semantic_normal_stop_match_impl(open, root, incarnations, reason, NULL);
	return semantic_normal_stop_match_traced(open, root, incarnations, reason);
}

/* Available before ROOT serving publication; this proves the current semantic
 * carrier, not ROOT durability, write permission, or completed shutdown. */
ClusterNormalStopPollResult
cluster_semantic_normal_stop_current_epoch(const ClusterSemanticActivationRecord *open,
										   const uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
										   uint64 *epoch_out)
{
	SemanticActivationAdmissionSnapshot before, after;
	ClusterNormalStopPollResult result;

	if (epoch_out == NULL)
		return CLUSTER_NORMAL_STOP_INVALID;
	*epoch_out = 0;
	if (!semantic_activation_snapshot(&before))
		return CLUSTER_NORMAL_STOP_PENDING;
	result = cluster_semantic_normal_stop_match(open, root, NULL, NULL);
	if (result != CLUSTER_NORMAL_STOP_READY)
		return result;
	if (!semantic_activation_snapshot(&after) || before.seq != after.seq
		|| before.formation_epoch != after.formation_epoch
		|| after.formation_epoch != cluster_epoch_get_current())
		return CLUSTER_NORMAL_STOP_PENDING;
	*epoch_out = after.formation_epoch;
	return CLUSTER_NORMAL_STOP_READY;
}

static int
semantic_activation_authority_mailbox_owner(bool include_stop)
{
	const uint64 owners[] = { semantic_activation_lmon_record_read_seq,
							  semantic_activation_lmon_pgrd_request_seq,
							  semantic_activation_lmon_pgrd_utility_request_seq,
							  semantic_activation_lmon_pgrd_candidate_request_seq,
							  semantic_activation_lmon_pgrd_read_request_seq,
							  semantic_activation_lmon_pgrd_read_utility_request_seq,
							  semantic_activation_lmon_member_pgrd_read_request_seq,
							  semantic_activation_lmon_prepare_cas_seq,
							  semantic_activation_lmon_prepare_cas_utility_request_seq,
							  semantic_activation_lmon_commit_cas_seq,
							  semantic_activation_lmon_commit_cas_utility_request_seq,
							  semantic_activation_lmon_open_cas_seq,
							  semantic_activation_lmon_open_cas_utility_request_seq,
							  semantic_activation_lmon_bit22_prepare_cas_seq,
							  semantic_activation_restart.read_seq,
							  semantic_activation_restart.pgrd_seq,
							  semantic_serving.read_seq,
							  SemanticControlRebindState != NULL
								  ? pg_atomic_read_u64(&SemanticControlRebindState->read_seq)
								  : 0,
							  include_stop ? semantic_activation_lmon_stop_read_seq : 0 };
	unsigned i;
	for (i = 0; i < lengthof(owners); i++)
		if (owners[i] != 0)
			return (int)i;
	return -1;
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_read_identity(
	ClusterSemanticActivationRecord *open_out, uint8 root_out[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
	uint64 member_incarnations_out[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT], const char **reason_out)
{
	ClusterNormalStopPollResult result = CLUSTER_NORMAL_STOP_INVALID;
	const char *reason = "SEMANTIC_STOP_READ_INVALID";
	SemanticActivationAdmissionSnapshot gate;
	ClusterSemanticActivationReadCompletion completion;
	ClusterSemanticActivationRecord open;
	uint8 root[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	uint64 incarnations[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	uint64 request_seq, completion_seq;
	uint32 utility_state;
	const char *pending_predicate = NULL;

	if (open_out != NULL)
		memset(open_out, 0, sizeof(*open_out));
	if (root_out != NULL)
		memset(root_out, 0, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES);
	if (member_incarnations_out != NULL)
		memset(member_incarnations_out, 0, sizeof(uint64) * CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT);
	/* Single original mailbox producer, not a new checkpointer disk reader.
	 * Eligibility of the local/peer stop request belongs to the leave owner. */
	if (!IsUnderPostmaster || !AmLmonProcess() || open_out == NULL || root_out == NULL
		|| SemanticActivationShmem == NULL || SemanticActivationUtilityMailbox == NULL
		|| SemanticActivationAckTable == NULL || SemanticActivationPgrdSnapshot == NULL
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT)
		goto done;
	/* Clean-leave may poll before the next periodic semantic duty. Give
	 * the same original LMON its bounded continuation first, without moving
	 * any existing mailbox result to a new owner. */
	(void)semantic_control_rebind_tick(GetCurrentTimestamp());
	if (semantic_activation_authority_mailbox_owner(false) >= 0) {
		reason = "SEMANTIC_STOP_READ_OWNER_BUSY";
		pending_predicate = "read.authority_mailbox_owner";
		result = semantic_activation_lmon_stop_read_seq == 0 ? CLUSTER_NORMAL_STOP_PENDING
															 : CLUSTER_NORMAL_STOP_INVALID;
		goto done;
	}
	utility_state = pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state);
	if (utility_state > SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE)
		goto done;
	if (semantic_activation_lmon_stop_read_seq == 0
		&& (utility_state == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_WRITING
			|| utility_state == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING)) {
		result = CLUSTER_NORMAL_STOP_PENDING;
		reason = "SEMANTIC_STOP_READ_OWNER_BUSY";
		pending_predicate = "read.utility_mailbox_owner";
		goto done;
	}
	if (!semantic_activation_snapshot(&gate)) {
		result = CLUSTER_NORMAL_STOP_PENDING;
		reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
		pending_predicate = "read.admission_snapshot";
		goto done;
	}
	if (gate.transition_closed || gate.record_generation < 6 || gate.record_generation == UINT64_MAX
		|| gate.formation_epoch == UINT64_MAX || gate.formation_epoch != cluster_epoch_get_current()
		|| gate.active_bits
			   != (CLUSTER_SEMANTIC_FEATURE_R4_SYNC_CR_V1
				   | CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1)) {
		/* Only this closed admission observation belongs to the failed
		 * restart. Bad reader arguments and unrelated mailbox failures do
		 * not inherit its diagnostic. */
		if (!semantic_activation_restart.opened && semantic_activation_restart.diagnostic.invalid)
			reason = semantic_activation_restart.diagnostic.reason;
		goto done;
	}
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	if (semantic_activation_lmon_stop_read_seq == 0) {
		if (request_seq == UINT64_MAX || completion_seq > request_seq
			|| request_seq - completion_seq > 1)
			goto done;
		result = CLUSTER_NORMAL_STOP_PENDING;
		reason = "SEMANTIC_STOP_READ_PENDING";
		pending_predicate = "read.record_mailbox";
		if (semantic_control_rebind_stop_wait()) {
			pending_predicate = "read.rebind_wait";
			goto done;
		}
		if (request_seq == completion_seq)
			(void)semantic_activation_record_read_mailbox_submit(
				&semantic_activation_lmon_stop_read_seq);
		goto done;
	}
	/* QVOTEC may finish between samples. It cannot replace this request;
	 * any other identity is a contradiction, not a reason to wait forever. */
	if (request_seq != semantic_activation_lmon_stop_read_seq
		|| pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
			   != CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ
		|| (completion_seq != request_seq && completion_seq != request_seq - 1))
		goto done;
	result = CLUSTER_NORMAL_STOP_PENDING;
	reason = "SEMANTIC_STOP_READ_PENDING";
	pending_predicate = "read.record_mailbox";
	if (!semantic_activation_record_read_mailbox_poll_completion(request_seq, &completion))
		goto done;
	result = CLUSTER_NORMAL_STOP_INVALID;
	reason = "SEMANTIC_STOP_DURABLE_RECORD_INVALID";
	if (completion.result != CLUSTER_SEMANTIC_ACTIVATION_OK || completion.implicit_open
		|| !cluster_semantic_activation_record_decode(completion.selected_bytes, &open, NULL)) {
		semantic_activation_lmon_stop_read_seq = 0;
		goto done;
	}
	result = CLUSTER_NORMAL_STOP_PENDING;
	reason = "SEMANTIC_STOP_OBSERVATION_PENDING";
	if (!semantic_activation_pgrd_snapshot_copy(root)) {
		pending_predicate = "read.pgrd_snapshot";
		goto done;
	}
	pending_predicate = NULL;
	result = cluster_semantic_normal_stop_match(&open, root, incarnations, &reason);
	if (result == CLUSTER_NORMAL_STOP_PENDING) {
		/* This creator has consumed its exact completed read. A rebind
		 * needs the same original slot; retaining our completed result while
		 * waiting for that proof would form a local wait cycle. No identity
		 * is granted: a subsequent stop read must re-read after the proof. */
		if (semantic_control_rebind_stop_wait())
			semantic_activation_lmon_stop_read_seq = 0;
		goto done;
	}
	semantic_activation_lmon_stop_read_seq = 0;
	if (result == CLUSTER_NORMAL_STOP_READY) {
		*open_out = open;
		memcpy(root_out, root, sizeof(root));
		if (member_incarnations_out != NULL)
			memcpy(member_incarnations_out, incarnations, sizeof(incarnations));
	}
done:
	if (result == CLUSTER_NORMAL_STOP_PENDING && pending_predicate != NULL)
		semantic_stop_emit_pending(pending_predicate, -1, "read", 0, 0, false);
	if (reason_out != NULL)
		*reason_out = reason;
	return result;
}

typedef struct SemanticActivationStopObservation {
	ClusterNormalStopPollResult result;
	const char *domain;
	uint64 key;
	const char *reason;
} SemanticActivationStopObservation;

static void
semantic_activation_stop_note(SemanticActivationStopObservation *out,
							  ClusterNormalStopPollResult result, const char *domain, uint64 key,
							  const char *reason)
{
	if ((result == CLUSTER_NORMAL_STOP_INVALID && out->result != CLUSTER_NORMAL_STOP_INVALID)
		|| (result == CLUSTER_NORMAL_STOP_PENDING && out->result == CLUSTER_NORMAL_STOP_READY)) {
		out->result = result;
		out->domain = domain;
		out->key = key;
		out->reason = reason;
	}
}

/* Only the original LMON can observe these private slots. Valid consumed
 * ACKs and a completed publication are retained evidence, not unpaid work.
 * Slot/nonce/creator geometry is checked even when an older owner is busy. */
static void
semantic_control_rebind_stop_poll(SemanticActivationStopObservation *out)
{
	const SemanticControlRebindRuntime *r = &semantic_control_rebind;
	SemanticControlRebindShmem *s = SemanticControlRebindState;
	uint64 base, progress, complete, read, request, completion;
	bool invalid = false, pending = false, changed = false;
	const char *reason = "SEMANTIC_STOP_REBIND_PENDING";

	if (s == NULL) {
		invalid = r->phase != SEMANTIC_CONTROL_REBIND_IDLE || r->nonce != 0 || r->read_seq != 0;
		for (unsigned peer = 0; peer < 4; peer++)
			invalid |= r->requests[peer].valid || r->acks[peer].valid;
		goto done;
	}
	base = pg_atomic_read_u64(&s->baseline_seq);
	progress = pg_atomic_read_u64(&s->progress_seq);
	complete = pg_atomic_read_u64(&s->completion_seq);
	read = pg_atomic_read_u64(&s->read_seq);
	invalid = (base & 1) != 0 || base == UINT64_MAX || (progress & 1) != 0
		|| progress == UINT64_MAX || (complete & 1) != 0 || complete == UINT64_MAX
		|| r->phase > SEMANTIC_CONTROL_REBIND_INVALID || r->phase == SEMANTIC_CONTROL_REBIND_INVALID
		|| r->nonce != pg_atomic_read_u64(&s->nonce) || r->nonce == UINT64_MAX
		|| r->read_seq != read;
	if (r->nonce != 0) {
		invalid |= base == 0 || !s->baseline.valid || r->cut.base_seq != base
			|| progress == 0 || s->progress.nonce != r->nonce || s->progress.phase != r->phase
			|| memcmp(&s->progress.cut, &r->cut, sizeof(r->cut)) != 0
			|| !semantic_open_proof_owner_current(&r->cut)
			|| r->table.expected_members_lo != 15 || r->table.expected_members_hi != 0
			|| (r->table.observed_members_lo & ~UINT64_C(15)) != 0
			|| r->table.observed_members_hi != 0;
		changed = r->cut.owner_pid != s->original_cut.owner_pid
			|| r->cut.owner_procno != s->original_cut.owner_procno
			|| r->cut.owner_generation != s->original_cut.owner_generation
			|| memcmp(r->cut.streams, s->original_cut.streams, sizeof(r->cut.streams)) != 0;
		for (unsigned peer = 0; peer < 4; peer++) {
			invalid |= s->progress.generations[peer] != r->table.expected[peer].capability_generation
				|| s->progress.words[peer] != r->table.expected[peer].capability_word;
			changed |= r->table.expected[peer].capability_generation
				!= s->baseline.table.expected[peer].capability_generation;
		}
	} else
		invalid |= r->phase != SEMANTIC_CONTROL_REBIND_IDLE || read != 0 || progress != 0;
	if (read != 0) {
		request = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
		completion = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
		invalid |= read == UINT64_MAX || request != read
			|| (completion != read && completion != read - 1)
			|| pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind)
				!= CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_READ
			|| s->read_nonce != r->nonce || r->read_nonce != r->nonce || r->read_verified
			|| s->read_owner_pid != r->cut.owner_pid || s->read_owner_procno != r->cut.owner_procno
			|| s->read_owner_generation != r->cut.owner_generation;
		pending = true;
	}
	if (r->phase == SEMANTIC_CONTROL_REBIND_READING)
		pending |= !r->read_verified || changed;
	else if (r->phase == SEMANTIC_CONTROL_REBIND_COLLECTING)
		pending = true; /* Publication, not an observed bitmap, retires this round. */
	else if (r->phase == SEMANTIC_CONTROL_REBIND_COMPLETE)
		invalid |= !r->read_verified || read != 0 || complete == 0
			|| s->completion.nonce != r->nonce
			|| memcmp(&s->completion.cut, &r->cut, sizeof(r->cut)) != 0
			|| r->table.observed_members_lo != 15;
	for (unsigned peer = 0; peer < 4; peer++) {
		const SemanticControlRebindIngress *items[] = { &r->requests[peer], &r->acks[peer] };
		for (unsigned kind = 0; kind < lengthof(items); kind++) {
			const SemanticControlRebindIngress *item = items[kind];
			const ClusterSemanticControlRebindWireV3 *m = &item->message;
			uint8 encoded[CLUSTER_SEMANTIC_ACTIVATION_ACK_WIRE_BYTES];
			if (!item->valid)
				continue;
			invalid |= peer == (unsigned)cluster_node_id || item->stream.peer != peer
				|| item->stream.plane != CLUSTER_IC_PLANE_CONTROL || item->stream.channel != -1
				|| item->stream.serial == 0 || item->stream.owner_pid != MyProcPid
				|| !item->capability.valid || item->capability.generation == 0
				|| item->capability.generation == UINT32_MAX
				|| !cluster_semantic_control_rebind_wire_encode(m, encoded)
				|| m->kind != (kind == 0 ? CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
					: CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_ACK)
				|| m->coordinator_node != (kind == 0 ? peer : (unsigned)cluster_node_id)
				|| m->member_node != (kind == 0 ? (unsigned)cluster_node_id : peer);
			if (kind == 0)
				pending = true; /* Only the real send/retirement clears valid. */
			else {
				invalid |= m->round_nonce != r->nonce;
				pending |= (r->table.observed_members_lo & (UINT64_C(1) << peer)) == 0;
			}
		}
	}
done:
	if (invalid)
		reason = "SEMANTIC_STOP_REBIND_GEOMETRY_INVALID";
	if (invalid || pending)
		semantic_activation_stop_note(out,
			invalid ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_PENDING,
			"R4_CONTROL_REBIND", r->nonce, reason);
}

ClusterNormalStopPollResult
cluster_semantic_normal_stop_poll(const char **domain_out, uint64 *key_out, const char **reason_out)
{
	SemanticActivationStopObservation out = { CLUSTER_NORMAL_STOP_READY, "NONE", 0, "NONE" };
	const SemanticActivationRestart *restart = &semantic_activation_restart;
	const SemanticActivationAckRequestOrigin *origin
		= &semantic_activation_ack_local_request_origin;
	uint64 admission_seq, request_seq, completion_seq, ingress_count;
	uint32 utility_state, kind;
	unsigned side, bit;
	int owner;

	/* These private slots belong to LMON, not to a checkpointer's empty copy.
	 * The caller composes this observation with the full identity and the
	 * producer/service seals. No snapshot here grants permission to stop. */
	if (!IsUnderPostmaster || !AmLmonProcess() || SemanticActivationShmem == NULL
		|| SemanticActivationUtilityMailbox == NULL || SemanticActivationAckTable == NULL
		|| SemanticActivationPgrdSnapshot == NULL) {
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_OWNER", 0,
									  "SEMANTIC_STOP_OWNER_OR_SHARED_STATE_INVALID");
		goto done;
	}
	if (semantic_activation_root_publication.active)
		semantic_activation_stop_note(
			&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ROOT_PUBLICATION",
			semantic_activation_root_publication.work.release.job_generation,
			"SEMANTIC_STOP_ROOT_PUBLICATION_PENDING");
	/* Separate original GES-to-formation handoff: the convenience pending()
	 * maps malformed geometry to zero, so it cannot certify an empty owner.
	 * This raw observation follows the exact LMON role check above. */
	ingress_count = cluster_replacement_phase3_handoff_observed_count_local();
	if (ingress_count > CLUSTER_REPLACEMENT_PHASE3_HANDOFF_CAPACITY)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_PHASE3_HANDOFF",
									  ingress_count, "SEMANTIC_STOP_PHASE3_GEOMETRY_INVALID");
	else if (ingress_count != 0)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_PHASE3_HANDOFF",
									  ingress_count, "SEMANTIC_STOP_PHASE3_PENDING");
	admission_seq = pg_atomic_read_u64(&SemanticActivationShmem->admission_seq);
	for (side = 0; side < 2; side++)
		for (bit = 0; bit < 64; bit++) {
			uint32 local = semantic_activation_local_inflight[side][bit];
			uint32 shared = pg_atomic_read_u32(&SemanticActivationShmem->inflight[side][bit]);
			if (local > shared)
				semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_ADMISSION",
											  side * 64 + bit,
											  "SEMANTIC_STOP_LOCAL_DEBT_EXCEEDS_SHARED");
			else if (shared != 0)
				semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ADMISSION",
											  side * 64 + bit, "SEMANTIC_STOP_ADMISSION_PENDING");
		}
	owner = semantic_activation_authority_mailbox_owner(true);
	if (owner >= 0)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_MAILBOX_OWNER",
									  (uint64)owner, "SEMANTIC_STOP_COMPLETION_UNCONSUMED");
	semantic_control_rebind_stop_poll(&out);
	/* Only this process submits the authority mailbox; QVOTEC may complete
	 * it concurrently. A retained result without a local owner is a cache. */
	request_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationShmem->record_cas_completion_seq);
	kind = pg_atomic_read_u32(&SemanticActivationShmem->record_cas_request_kind);
	if (completion_seq > request_seq || request_seq - completion_seq > 1
		|| (request_seq != completion_seq
			&& (kind < CLUSTER_SEMANTIC_AUTHORITY_REQUEST_RECORD_CAS
				|| kind > CLUSTER_SEMANTIC_AUTHORITY_REQUEST_UNDO_ROOT_DESCRIPTOR_READ)))
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_MAILBOX", request_seq,
									  "SEMANTIC_STOP_MAILBOX_GEOMETRY_INVALID");
	else if (request_seq != completion_seq)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_MAILBOX", request_seq,
									  "SEMANTIC_STOP_AUTHORITY_PENDING");
	/* Utility has another producer: WRITING, including its partial fields,
	 * is pending. COMPLETE still belongs to its original waiting caller. */
	utility_state = pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state);
	pg_read_barrier();
	request_seq = pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq);
	completion_seq = pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_completion_seq);
	pg_read_barrier();
	if (utility_state
			!= pg_atomic_read_u32(&SemanticActivationUtilityMailbox->utility_mailbox_state)
		|| request_seq
			   != pg_atomic_read_u64(&SemanticActivationUtilityMailbox->utility_request_seq))
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_UTILITY", request_seq,
									  "SEMANTIC_STOP_UTILITY_PUBLICATION_PENDING");
	else if (utility_state > SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE
			 || (utility_state != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_WRITING
				 && (completion_seq > request_seq || request_seq - completion_seq > 1
					 || (utility_state == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE
						 && request_seq != completion_seq)
					 || (utility_state == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_COMPLETE
						 && (request_seq == 0 || request_seq != completion_seq))
					 || (utility_state == SEMANTIC_ACTIVATION_UTILITY_MAILBOX_PENDING
						 && request_seq == 0))))
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_UTILITY", request_seq,
									  "SEMANTIC_STOP_UTILITY_GEOMETRY_INVALID");
	else if (utility_state != SEMANTIC_ACTIVATION_UTILITY_MAILBOX_IDLE)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_UTILITY", request_seq,
									  "SEMANTIC_STOP_UTILITY_UNCONSUMED");
	/* Match the original ring's unsigned wrap arithmetic; its convenience
	 * pending() helper returns zero for malformed geometry and is not proof. */
	ingress_count = semantic_activation_ack_local_ingress.producer_seq
					- semantic_activation_ack_local_ingress.consumer_seq;
	if (ingress_count > CLUSTER_SEMANTIC_ACTIVATION_ACK_INGRESS_CAPACITY)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_ACK_INGRESS",
									  ingress_count, "SEMANTIC_STOP_INGRESS_GEOMETRY_INVALID");
	else if (ingress_count != 0)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ACK_INGRESS",
									  ingress_count, "SEMANTIC_STOP_INGRESS_PENDING");
	if (semantic_activation_ack_local_pending_send.invalidated || origin->current.invalidated)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_ACK_SEND", 0,
									  "SEMANTIC_STOP_ACK_SEND_INVALIDATED");
	else if (semantic_activation_ack_local_pending_send.pending_members_lo != 0
			 || semantic_activation_ack_local_pending_send.pending_members_hi != 0)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ACK_SEND", 0,
									  "SEMANTIC_STOP_ACK_SEND_PENDING");
	if (origin->active || origin->unsent_members_lo != 0 || origin->current.pending_members_lo != 0
		|| origin->current.pending_members_hi != 0)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ACK_ORIGIN", 0,
									  "SEMANTIC_STOP_ACK_ORIGIN_PENDING");
	if (semantic_activation_ack_local_stage_ahead.count
		> SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_ACK_AHEAD", 0,
									  "SEMANTIC_STOP_STAGE_AHEAD_GEOMETRY_INVALID");
	else if (semantic_activation_ack_local_stage_ahead.count != 0
			 || semantic_activation_ack_local_request_ahead.valid)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ACK_AHEAD", 0,
									  "SEMANTIC_STOP_STAGE_AHEAD_PENDING");
	if (restart->failed || (restart->disabled && restart->opened)
		|| restart->early.count > SEMANTIC_ACTIVATION_ACK_STAGE_AHEAD_CAPACITY)
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_INVALID, "R4_RESTART", 0,
									  "SEMANTIC_STOP_RESTART_INVALID");
	else if (restart->early.count != 0
			 || (!restart->disabled && !restart->opened
				 && (restart->have_open || restart->requested || restart->local_ready
					 || restart->native_ready || restart->final_checked)))
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_RESTART", 0,
									  "SEMANTIC_STOP_RESTART_PENDING");
	pg_read_barrier();
	if ((admission_seq & 1) != 0
		|| admission_seq != pg_atomic_read_u64(&SemanticActivationShmem->admission_seq))
		semantic_activation_stop_note(&out, CLUSTER_NORMAL_STOP_PENDING, "R4_ADMISSION", 0,
									  "SEMANTIC_STOP_ADMISSION_PUBLICATION_PENDING");
	/* Enrich only an observation of this restart/ACK owner. Another
	 * outstanding obligation retains its original priority and reason. */
	if (!restart->opened && restart->diagnostic.nonce != 0 && restart->diagnostic.reason != NULL
		&& (strcmp(out.domain, "R4_RESTART") == 0 || strcmp(out.domain, "R4_ACK_SEND") == 0
			|| strcmp(out.domain, "R4_ACK_ORIGIN") == 0)
		&& ((restart->diagnostic.invalid && out.result == CLUSTER_NORMAL_STOP_INVALID)
			|| out.result == CLUSTER_NORMAL_STOP_PENDING)) {
		out.domain = restart->diagnostic.kind == 0 ? "R4_RESTART"
					 : restart->diagnostic.kind == CLUSTER_SEMANTIC_ACTIVATION_ACK_KIND_REQUEST
						 ? "R4_ACK_ORIGIN"
						 : "R4_ACK_SEND";
		out.key = (uint64)restart->diagnostic.peer;
		out.reason = restart->diagnostic.reason;
	}
done:
	if (domain_out != NULL)
		*domain_out = out.domain;
	if (key_out != NULL)
		*key_out = out.key;
	if (reason_out != NULL)
		*reason_out = out.reason;
	return out.result;
}

/* Same original named allocation; no second private 64KiB object or pointer
 * field in the original gate. Only its first creator initializes the tail. */
ClusterSurvivorControl *
cluster_semantic_survivor_shared_control(void)
{
 if (SemanticActivationShmem == NULL) return NULL;
 return (ClusterSurvivorControl *)((char *)SemanticActivationShmem
  + MAXALIGN(sizeof(*SemanticActivationShmem)));
}

#endif /* USE_PGRAC_CLUSTER */

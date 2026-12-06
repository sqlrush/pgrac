/*-------------------------------------------------------------------------
 *
 * cluster_resource_x_node_wire.h
 *    Resource-X final node-wire byte layouts -- spec-8.10 D10-01.
 *
 * Every transmitted integer is an explicitly sized byte array.  The codec
 * owns network-byte-order conversion; no native C integer or implicit
 * padding is part of this ABI.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_RESOURCE_X_NODE_WIRE_H
#define CLUSTER_RESOURCE_X_NODE_WIRE_H

#include "cluster/cluster_buffer_desc.h"
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_resource_x_identity.h"
#include "cluster/cluster_page_wal.h"

#define RESOURCE_X_WIRE_VERSION 1

/* Complete ordinary acquisition intent, on the existing REQUEST/ASSERT pair.
 * This is a request identity, never a master grant or native completion. */
#define RESOURCE_X_ACQUIRE_WIRE_VERSION 3
#define RESOURCE_X_DECISION_WIRE_VERSION 4
#define RESOURCE_X_COMPLETION_WIRE_VERSION 5
/* Same DONE family and complete E/A/I, reverse master-consumed direction. */
#define RESOURCE_X_CONSUMED_WIRE_VERSION 6
#define RESOURCE_X_QUIET_WIRE_VERSION 7
#define RESOURCE_X_QUIET_RETIRED_WIRE_VERSION 8
#define RESOURCE_X_QUIET_NO_IMAGE_WIRE_VERSION 9
#define RESOURCE_X_QUIET_NO_IMAGE_RETIRED_WIRE_VERSION 10
#define RESOURCE_X_COMPLETE_V5_BYTES 264
#define RESOURCE_X_ACQUIRE_V3_BYTES 160
#define RESOURCE_X_DECISION_V4_BYTES 736
/* Read-source receipts keep the entire master-selected holder set. */
#define RESOURCE_X_SOURCE_COMPLETION_WIRE_VERSION 11
#define RESOURCE_X_SOURCE_CONSUMED_WIRE_VERSION 12
#define RESOURCE_X_SOURCE_QUIET_WIRE_VERSION 13
#define RESOURCE_X_SOURCE_QUIET_RETIRED_WIRE_VERSION 14
#define RESOURCE_X_SOURCE_QUIET_NO_IMAGE_WIRE_VERSION 15
#define RESOURCE_X_SOURCE_QUIET_NO_IMAGE_RETIRED_WIRE_VERSION 16
#define RESOURCE_X_SOURCE_COMPLETE_V11_BYTES (RESOURCE_X_DECISION_V4_BYTES + 40)

typedef enum ResourceXAcquirePath {
	RESOURCE_X_ACQUIRE_FIRST_FILL = 1,
	RESOURCE_X_ACQUIRE_RESIDENT = 2
} ResourceXAcquirePath;

typedef enum ResourceXAcquireSource {
	RESOURCE_X_ACQUIRE_SOURCE_DISK = 1,
	RESOURCE_X_ACQUIRE_SOURCE_REMOTE_CURRENT = 2,
	RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT = 3
} ResourceXAcquireSource;

#define RESOURCE_X_CONTROL_V1_BYTES 96
#define RESOURCE_X_SHORT_V1_BYTES 152
#define RESOURCE_X_PROOF_V1_BYTES 312
#define RESOURCE_X_IMAGE_V2_BYTES 8752
#define RESOURCE_X_IMAGE_WIRE_VERSION 2
#define RESOURCE_X_IMAGE_HAS_WAL UINT16_C(1)
#define RESOURCE_X_PAGE_BYTES 8192
#define RESOURCE_X_DEPENDENCY_MAX 16
#define RESOURCE_X_DEPENDENCY_VECTOR_BYTES 128
#define RESOURCE_X_SOURCE_FENCE_BYTES 34
#define RESOURCE_X_REQUEST_TAIL_BYTES 20

/* One ACK-family frame retains A and the original holder completion. */
#define RESOURCE_X_WITNESS_V4_BYTES (RESOURCE_X_DECISION_V4_BYTES + RESOURCE_X_CONTROL_V1_BYTES)
#define RESOURCE_X_SOURCE_WITNESS_V4_BYTES                                                         \
	(RESOURCE_X_DECISION_V4_BYTES + RESOURCE_X_PROOF_V1_BYTES)
#define RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES                                                          \
	(RESOURCE_X_SOURCE_WITNESS_V4_BYTES + RESOURCE_X_IMAGE_V2_BYTES)

#define RESOURCE_X_MSG_ASSERT_X PGRAC_IC_MSG_GCS_BLOCK_REQUEST
#define RESOURCE_X_MSG_IMAGE_OR_GRANT PGRAC_IC_MSG_GCS_BLOCK_REPLY
#define RESOURCE_X_MSG_BLOCK_TO_N PGRAC_IC_MSG_GCS_BLOCK_INVALIDATE
#define RESOURCE_X_MSG_BLOCKED_TO_N PGRAC_IC_MSG_GCS_BLOCK_INVALIDATE_ACK
#define RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE PGRAC_IC_MSG_GCS_BLOCK_DONE

typedef enum ResourceXWireKind {
	RESOURCE_X_WIRE_ASSERT_X = 1,
	RESOURCE_X_WIRE_BLOCK_TO_N = 2,
	RESOURCE_X_WIRE_BLOCKED_TO_N = 3,
	RESOURCE_X_WIRE_RELEASE_X = 4,
	RESOURCE_X_WIRE_IMAGE_ENVELOPE = 5,
	RESOURCE_X_WIRE_AUTHORITY_GRANT = 6,
	RESOURCE_X_WIRE_INSTALL_SETTLEMENT = 7,
	RESOURCE_X_WIRE_LOCAL_PROOF_DECLARATION = 8,
	RESOURCE_X_WIRE_PREASSERT_BOOTSTRAP = 9,
	RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2 = 10,
	RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2 = 11
} ResourceXWireKind;

#define RESOURCE_X_WIRE_KIND_MIN RESOURCE_X_WIRE_ASSERT_X
#define RESOURCE_X_WIRE_KIND_MAX RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2

typedef enum ResourceXSourceProofKind {
	RESOURCE_X_PROOF_REMOTE_CARRIER = 1,
	RESOURCE_X_PROOF_LOCAL_IMAGE = 2,
	RESOURCE_X_PROOF_DURABLE_STORAGE = 3
} ResourceXSourceProofKind;

#define RESOURCE_X_PROOF_KIND_MIN RESOURCE_X_PROOF_REMOTE_CARRIER
#define RESOURCE_X_PROOF_KIND_MAX RESOURCE_X_PROOF_DURABLE_STORAGE

#define RESOURCE_X_COMMON_FLAG_PI_ESTABLISHED UINT8_C(0x01)
#define RESOURCE_X_COMMON_FLAG_REMOTE_IMAGE_REQUIRED UINT8_C(0x02)
/* An exact master-directed source transfers X permission with the image.
 * Valid only on a selected-source BLOCK_TO_N and its IMAGE_ENVELOPE. */
#define RESOURCE_X_COMMON_FLAG_AUTHORITY_WITH_IMAGE UINT8_C(0x04)
/* Only a zero-base type14/kind9 request may permit remote-source admission. */
#define RESOURCE_X_COMMON_FLAG_REMOTE_ADMISSION UINT8_C(0x08)

typedef enum ResourceXWireOutcome {
	RESOURCE_X_OUTCOME_NONE = 0,
	RESOURCE_X_OUTCOME_OK = 1,
	RESOURCE_X_OUTCOME_DUPLICATE = 2,
	RESOURCE_X_OUTCOME_STALE = 3,
	RESOURCE_X_OUTCOME_RETRY = 4,
	RESOURCE_X_OUTCOME_QUEUE_FULL = 5,
	RESOURCE_X_OUTCOME_CANCELLED = 6,
	RESOURCE_X_OUTCOME_ROLL_FORWARD = 7,
	RESOURCE_X_OUTCOME_REPLAY_REQUIRED = 8,
	RESOURCE_X_OUTCOME_RECOVERY_BLOCKED = 9,
	RESOURCE_X_OUTCOME_GENERATION_EXHAUSTED = 10,
	RESOURCE_X_OUTCOME_CORRUPT = 11,
	RESOURCE_X_OUTCOME_QUIET = 12,
	RESOURCE_X_OUTCOME_QUIET_RETIRED = 13,
	RESOURCE_X_OUTCOME_QUIET_NO_IMAGE = 14,
	RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED = 15
} ResourceXWireOutcome;

typedef enum ResourceXSourceDisposition {
	RESOURCE_X_DISPOSITION_REMOTE_NONWRITABLE = 1,
	RESOURCE_X_DISPOSITION_LOCAL_IMAGE = 2,
	RESOURCE_X_DISPOSITION_DURABLE_STORAGE = 3
} ResourceXSourceDisposition;

typedef enum ResourceXRequesterRole {
	RESOURCE_X_REQUESTER_ROLE_ACQUIRER = 1
} ResourceXRequesterRole;

typedef enum ResourceXSettlementTerminalState {
	RESOURCE_X_SETTLEMENT_TERMINAL_INSTALLED = 1,
	RESOURCE_X_SETTLEMENT_TERMINAL_EXCLUDED = 2
} ResourceXSettlementTerminalState;

typedef enum ResourceXWireReject {
	RESOURCE_X_WIRE_REJECT_NONE = 0,
	RESOURCE_X_WIRE_REJECT_BAD_ARGUMENT,
	RESOURCE_X_WIRE_REJECT_LEGACY_LENGTH,
	RESOURCE_X_WIRE_REJECT_TYPE_KIND,
	RESOURCE_X_WIRE_REJECT_VERSION,
	RESOURCE_X_WIRE_REJECT_DECLARED_LENGTH,
	RESOURCE_X_WIRE_REJECT_CRC,
	RESOURCE_X_WIRE_REJECT_RESERVED,
	RESOURCE_X_WIRE_REJECT_IDENTITY,
	RESOURCE_X_WIRE_REJECT_GENERATION,
	RESOURCE_X_WIRE_REJECT_ENUM,
	RESOURCE_X_WIRE_REJECT_ROLE,
	RESOURCE_X_WIRE_REJECT_FLAGS,
	RESOURCE_X_WIRE_REJECT_BODY
} ResourceXWireReject;

typedef struct ResourceXWireCommonV1 {
	uint8 wire_version;
	uint8 kind;
	uint8 header_bytes[2];
	uint8 semantic_crc32c[4];
	uint8 logical_assertion[24];
	uint8 base_authority_generation[8];
	uint8 resource_formation[8];
	uint8 master_session_incarnation[8];
	uint8 assertion_sequence[8];
	uint8 ordered_lane[4];
	uint8 action_node[4];
	uint8 observed_mode;
	uint8 target_mode;
	uint8 source_candidate;
	uint8 retain_pi_if_dirty;
	uint8 sender_connection_generation[4];
	uint8 outcome;
	uint8 flags;
	uint8 zero_reserved[6];
	uint8 authority_generation[8];
} ResourceXWireCommonV1;

typedef ResourceXWireCommonV1 ResourceXControlV1;

typedef struct ResourceXAcquireRequestV3 {
	ResourceXWireCommonV1 common;
	uint8 requester_incarnation[8];
	uint8 backend_generation[8];
	uint8 base_generation[8];
	uint8 reservation_token[8];
	uint8 cluster_epoch[8];
	uint8 r4_generation[8];
	uint8 backend_id[4];
	uint8 buffer_id[4];
	uint8 path;
	uint8 zero_reserved[7];
} ResourceXAcquireRequestV3;

typedef struct ResourceXAcquireHolderV3 {
	uint8 boot_incarnation[8];
	uint8 grant_generation[8];
} ResourceXAcquireHolderV3;

/* Conditional master decision, not a completed native grant. */
typedef struct ResourceXAcquireDecisionV4 {
	ResourceXAcquireRequestV3 episode;
	uint8 resource_binding[8];
	uint8 enqueue_order[8];
	uint8 source_service_generation[8];
	uint8 master_node[4];
	uint8 source_node[4];
	uint8 holders_bitmap[4];
	uint8 required_holders_bitmap[4];
	uint8 pi_holders_bitmap[4];
	uint8 requester_ingress_generation[4];
	uint8 master_ingress_generation[4];
	uint8 directory_mode;
	uint8 source_kind;
	uint8 zero_reserved[2];
	uint8 disk_watermark_scn[8];
	ResourceXAcquireHolderV3 holders[RESOURCE_X_PROTOCOL_NODE_LIMIT];
} ResourceXAcquireDecisionV4;

/* DISK/S only: complete A prefix followed by local completion evidence.
 * All omitted holder records are proved zero by both codec directions. */
typedef struct ResourceXAcquireCompletionV5 {
	uint8 decision_prefix[224];
	uint8 native_generation[8];
	uint8 write_io_generation[8];
	uint8 page_lsn[8];
	uint8 page_scn[8];
	uint8 page_crc32c[4];
	uint8 decision_crc32c[4];
} ResourceXAcquireCompletionV5;

/* Current-source read completion retains all holder identities from A.
 * This envelope alone proves neither native installation nor source/WAL. */
typedef struct ResourceXAcquireSourceCompletionV11 {
	ResourceXAcquireDecisionV4 decision;
	uint8 native_generation[8];
	uint8 write_io_generation[8];
	uint8 page_lsn[8];
	uint8 page_scn[8];
	uint8 page_crc32c[4];
	uint8 decision_crc32c[4];
} ResourceXAcquireSourceCompletionV11;

typedef struct ResourceXLocalProofDeclarationV1 {
	ResourceXWireCommonV1 common;
	uint8 local_holder_authority_generation[8];
	uint8 requester_target_generation[8];
	uint8 page_scn_lsn[8];
	uint8 dependency_count[2];
	uint8 zero_reserved[2];
	uint8 dependency_vector_crc32c[4];
	uint8 page_checksum[4];
	uint8 local_image_proof_crc32c[4];
	uint8 requester_connection_generation[8];
	uint8 local_proof_generation[8];
} ResourceXLocalProofDeclarationV1;

typedef struct ResourceXBlockedToNProofV1 {
	ResourceXWireCommonV1 common;
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint8 source_carrier_generation[8];
	uint8 requester_target_generation[8];
	uint8 page_scn_lsn[8];
	uint8 dependency_count[2];
	uint8 dependencies[RESOURCE_X_DEPENDENCY_VECTOR_BYTES];
	uint8 source_proof_crc32c[4];
	uint8 page_checksum[4];
	uint8 source_disposition;
	uint8 proof_kind;
	uint8 proof_flags[2];
	uint8 holder_connection_generation[8];
	uint8 acting_formation[8];
} ResourceXBlockedToNProofV1;

typedef struct ResourceXAcquireWitnessV4 {
	ResourceXAcquireDecisionV4 decision;
	ResourceXControlV1 original_ack;
} ResourceXAcquireWitnessV4;

typedef struct ResourceXAcquireSourceWitnessV4 {
	ResourceXAcquireDecisionV4 decision;
	ResourceXBlockedToNProofV1 original_ack;
} ResourceXAcquireSourceWitnessV4;

typedef struct ResourceXAuthorityGrantV1 {
	ResourceXWireCommonV1 common;
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint8 final_authority_generation[8];
	uint8 source_carrier_generation[8];
	uint8 requester_target_generation[8];
	uint8 page_scn_lsn[8];
	uint8 dependency_count[2];
	uint8 dependencies[RESOURCE_X_DEPENDENCY_VECTOR_BYTES];
	uint8 source_proof_crc32c[4];
	uint8 page_checksum[4];
	uint8 proof_kind;
	uint8 source_disposition;
	uint8 grant_flags[2];
	uint8 requester_connection_generation[8];
} ResourceXAuthorityGrantV1;

typedef struct ResourceXImageEnvelopeV2 {
	ResourceXWireCommonV1 common;
	uint8 request_tail[RESOURCE_X_REQUEST_TAIL_BYTES];
	uint8 conversion_base_generation[8];
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint8 source_carrier_generation[8];
	uint8 requester_target_generation[8];
	uint8 page_scn_lsn[8];
	uint8 dependency_count[2];
	uint8 dependencies[RESOURCE_X_DEPENDENCY_VECTOR_BYTES];
	uint8 dependency_vector_crc32c[4];
	uint8 page_checksum[4];
	uint8 image_length[4];
	uint8 source_disposition;
	uint8 proof_kind;
	uint8 image_flags[2];
	uint8 page_bytes[RESOURCE_X_PAGE_BYTES];
	uint8 page_wal[232];
} ResourceXImageEnvelopeV2;

typedef struct ResourceXAcquireImageV4 {
	ResourceXAcquireSourceWitnessV4 source;
	ResourceXImageEnvelopeV2 original_image;
} ResourceXAcquireImageV4;

typedef struct ResourceXInstallSettlementV1 {
	ResourceXWireCommonV1 common;
	uint8 conversion_base_generation[8];
	uint8 final_authority_generation[8];
	uint8 requester_connection_generation[8];
	uint8 requester_target_generation[8];
	uint8 page_scn_lsn[8];
	uint8 page_checksum[4];
	uint8 source_proof_crc32c[4];
	uint8 installed_mode;
	uint8 requester_role;
	uint8 terminal_outcome;
	uint8 terminal_state;
	uint8 settlement_flags[4];
} ResourceXInstallSettlementV1;

/* Host-order values.  These are never copied directly to the wire. */
typedef struct ResourceXDecodedCommon {
	ResourceXAssertion logical_assertion;
	uint64 base_authority_generation;
	uint64 resource_formation;
	uint64 master_session_incarnation;
	uint64 assertion_sequence;
	uint32 ordered_lane;
	int32 action_node;
	uint8 observed_mode;
	uint8 target_mode;
	uint8 source_candidate;
	uint8 retain_pi_if_dirty;
	uint32 sender_connection_generation;
	uint8 outcome;
	uint8 flags;
	uint64 authority_generation;
	/* Decoder-verified CRC from wire bytes.  The encoder computes this field;
	 * callers do not provide it as input. */
	uint32 semantic_crc32c;
} ResourceXDecodedCommon;

typedef struct ResourceXDecodedLocalProof {
	uint64 local_holder_authority_generation;
	uint64 requester_target_generation;
	uint64 page_scn_lsn;
	uint16 dependency_count;
	uint32 dependency_vector_crc32c;
	uint32 page_checksum;
	uint32 local_image_proof_crc32c;
	uint64 requester_connection_generation;
	uint64 local_proof_generation;
} ResourceXDecodedLocalProof;

typedef struct ResourceXDecodedBlockedToN {
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint64 source_carrier_generation;
	uint64 requester_target_generation;
	uint64 page_scn_lsn;
	uint16 dependency_count;
	uint64 dependencies[RESOURCE_X_DEPENDENCY_MAX];
	uint32 source_proof_crc32c;
	uint32 page_checksum;
	uint8 source_disposition;
	uint8 proof_kind;
	uint16 proof_flags;
	uint64 holder_connection_generation;
	uint64 acting_formation;
} ResourceXDecodedBlockedToN;

typedef struct ResourceXDecodedAuthorityGrant {
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint64 final_authority_generation;
	uint64 source_carrier_generation;
	uint64 requester_target_generation;
	uint64 page_scn_lsn;
	uint16 dependency_count;
	uint64 dependencies[RESOURCE_X_DEPENDENCY_MAX];
	uint32 source_proof_crc32c;
	uint32 page_checksum;
	uint8 proof_kind;
	uint8 source_disposition;
	uint16 grant_flags;
	uint64 requester_connection_generation;
} ResourceXDecodedAuthorityGrant;

typedef struct ResourceXDecodedImageEnvelope {
	uint8 request_tail[RESOURCE_X_REQUEST_TAIL_BYTES];
	uint64 conversion_base_generation;
	uint8 source_fence[RESOURCE_X_SOURCE_FENCE_BYTES];
	uint64 source_carrier_generation;
	uint64 requester_target_generation;
	uint64 page_scn_lsn;
	uint16 dependency_count;
	uint64 dependencies[RESOURCE_X_DEPENDENCY_MAX];
	uint32 dependency_vector_crc32c;
	uint32 page_checksum;
	uint32 image_length;
	uint8 source_disposition;
	uint8 proof_kind;
	uint16 image_flags;
	uint8 page_bytes[RESOURCE_X_PAGE_BYTES];
	ClusterPageWalBindingV1 page_wal;
} ResourceXDecodedImageEnvelope;

typedef struct ResourceXDecodedInstallSettlement {
	uint64 conversion_base_generation;
	uint64 final_authority_generation;
	uint64 requester_connection_generation;
	uint64 requester_target_generation;
	uint64 page_scn_lsn;
	uint32 page_checksum;
	uint32 source_proof_crc32c;
	uint8 installed_mode;
	uint8 requester_role;
	uint8 terminal_outcome;
	uint8 terminal_state;
	uint32 settlement_flags;
} ResourceXDecodedInstallSettlement;

typedef struct ResourceXDecodedAcquireIntent {
	uint64 requester_incarnation;
	uint64 backend_generation;
	uint64 base_generation;
	uint64 reservation_token;
	uint64 cluster_epoch;
	uint64 r4_generation;
	int32 backend_id;
	int32 buffer_id;
	uint8 path;
} ResourceXDecodedAcquireIntent;

typedef struct ResourceXDecodedAcquireHolder {
	uint64 boot_incarnation;
	uint64 grant_generation;
} ResourceXDecodedAcquireHolder;

typedef struct ResourceXDecodedAcquireDecision {
	ResourceXDecodedAcquireIntent episode;
	uint64 resource_binding;
	uint64 enqueue_order;
	uint64 source_service_generation;
	uint64 disk_watermark_scn;
	int32 master_node;
	int32 source_node;
	uint32 holders_bitmap;
	uint32 required_holders_bitmap;
	uint32 pi_holders_bitmap;
	uint32 requester_ingress_generation;
	uint32 master_ingress_generation;
	uint8 directory_mode;
	uint8 source_kind;
	ResourceXDecodedAcquireHolder holders[RESOURCE_X_PROTOCOL_NODE_LIMIT];
} ResourceXDecodedAcquireDecision;

/* DISK/S omits only provably zero holders; current-source S receipts carry
 * the entire A. Neither form substitutes for original native/source proof. */
typedef struct ResourceXDecodedAcquireCompletion {
	ResourceXDecodedAcquireDecision decision;
	uint64 native_generation;
	uint64 write_io_generation;
	XLogRecPtr page_lsn;
	uint64 page_scn;
	uint32 page_crc32c;
	uint32 decision_crc32c;
} ResourceXDecodedAcquireCompletion;

/* Original ACK sender identity belongs to the retained receipt. Only the
 * enclosing common header is rebound for this physical delivery/session. */
typedef struct ResourceXDecodedAcquireWitness {
	ResourceXDecodedAcquireDecision decision;
	ResourceXDecodedCommon original_ack;
	ResourceXDecodedBlockedToN original_proof;
	bool has_source_proof;
} ResourceXDecodedAcquireWitness;

typedef struct ResourceXDecodedAcquireImage {
	ResourceXDecodedAcquireWitness source;
	ResourceXDecodedCommon original_common;
	ResourceXDecodedImageEnvelope original_image;
} ResourceXDecodedAcquireImage;

typedef struct ResourceXDecodedFrame {
	ResourceXWireKind kind;
	uint16 payload_bytes;
	bool blocked_has_remote_proof;
	bool has_acquire_intent; /* Only exact V3 REQUEST/ASSERT, not legacy ASSERT. */
	ResourceXDecodedCommon common;
	union {
		ResourceXDecodedLocalProof local_proof;
		ResourceXDecodedBlockedToN blocked_to_n;
		ResourceXDecodedAuthorityGrant authority_grant;
		ResourceXDecodedImageEnvelope image_envelope;
		ResourceXDecodedInstallSettlement install_settlement;
		ResourceXDecodedAcquireIntent acquire_intent;
		ResourceXDecodedAcquireDecision acquire_decision;
		ResourceXDecodedAcquireCompletion acquire_completion;
		ResourceXDecodedAcquireWitness acquire_witness;
		ResourceXDecodedAcquireImage acquire_image;
	} body;
	bool has_acquire_decision; /* Conditional A, witness, image or typed completion. */
} ResourceXDecodedFrame;

StaticAssertDecl(sizeof(ResourceXAcquireImageV4) == RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES
					 && offsetof(ResourceXAcquireImageV4, original_image)
							== RESOURCE_X_SOURCE_WITNESS_V4_BYTES,
				 "combined acquisition image retains its complete source witness and image");

StaticAssertDecl(sizeof(ResourceXAcquireWitnessV4) == RESOURCE_X_WITNESS_V4_BYTES
					 && sizeof(ResourceXAcquireSourceWitnessV4)
							== RESOURCE_X_SOURCE_WITNESS_V4_BYTES,
				 "complete acquisition witnesses must retain the original ACK bytes");
StaticAssertDecl(offsetof(ResourceXAcquireWitnessV4, original_ack) == RESOURCE_X_DECISION_V4_BYTES
					 && offsetof(ResourceXAcquireSourceWitnessV4, original_ack)
							== RESOURCE_X_DECISION_V4_BYTES,
				 "acquisition witnesses must preserve the complete A prefix");

StaticAssertDecl(BLCKSZ == RESOURCE_X_PAGE_BYTES,
				 "Resource-X V1 requires the current 8192-byte page ABI");
StaticAssertDecl(sizeof(ResourceXAcquireSourceCompletionV11) == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES
					 && offsetof(ResourceXAcquireSourceCompletionV11, native_generation) == 736
					 && offsetof(ResourceXAcquireSourceCompletionV11, decision_crc32c) == 772,
				 "source read completion retains the complete master decision");
StaticAssertDecl(sizeof(ResourceXAcquireCompletionV5) == RESOURCE_X_COMPLETE_V5_BYTES
					 && offsetof(ResourceXAcquireCompletionV5, native_generation) == 224
					 && offsetof(ResourceXAcquireCompletionV5, decision_crc32c) == 260,
				 "conditional DISK/S completion has one exact wire layout");
StaticAssertDecl(sizeof(ResourceXWireCommonV1) == RESOURCE_X_CONTROL_V1_BYTES,
				 "Resource-X common V1 wire size changed");
StaticAssertDecl(sizeof(ResourceXAcquireRequestV3) == RESOURCE_X_ACQUIRE_V3_BYTES,
				 "Resource-X acquisition V3 wire size changed");
StaticAssertDecl(offsetof(ResourceXAcquireRequestV3, requester_incarnation) == 96
					 && offsetof(ResourceXAcquireRequestV3, reservation_token) == 120
					 && offsetof(ResourceXAcquireRequestV3, r4_generation) == 136
					 && offsetof(ResourceXAcquireRequestV3, path) == 152
					 && offsetof(ResourceXAcquireRequestV3, zero_reserved) == 153,
				 "Resource-X acquisition V3 offsets changed");
StaticAssertDecl(sizeof(ResourceXAcquireHolderV3) == 16
					 && sizeof(ResourceXAcquireDecisionV4) == RESOURCE_X_DECISION_V4_BYTES,
				 "Resource-X decision V4 wire size changed");
StaticAssertDecl(offsetof(ResourceXAcquireDecisionV4, resource_binding) == 160
					 && offsetof(ResourceXAcquireDecisionV4, master_node) == 184
					 && offsetof(ResourceXAcquireDecisionV4, holders_bitmap) == 192
					 && offsetof(ResourceXAcquireDecisionV4, directory_mode) == 212
					 && offsetof(ResourceXAcquireDecisionV4, zero_reserved) == 214
					 && offsetof(ResourceXAcquireDecisionV4, disk_watermark_scn) == 216
					 && offsetof(ResourceXAcquireDecisionV4, holders) == 224,
				 "Resource-X decision V4 offsets changed");
StaticAssertDecl(offsetof(ResourceXWireCommonV1, logical_assertion) == 8
					 && offsetof(ResourceXWireCommonV1, authority_generation) == 88,
				 "Resource-X common V1 offsets changed");
StaticAssertDecl(sizeof(ResourceXLocalProofDeclarationV1) == RESOURCE_X_SHORT_V1_BYTES,
				 "Resource-X local proof V1 wire size changed");
StaticAssertDecl(offsetof(ResourceXLocalProofDeclarationV1, local_holder_authority_generation) == 96
					 && offsetof(ResourceXLocalProofDeclarationV1, local_proof_generation) == 144,
				 "Resource-X local proof V1 offsets changed");
StaticAssertDecl(sizeof(ResourceXBlockedToNProofV1) == RESOURCE_X_PROOF_V1_BYTES,
				 "Resource-X blocked-to-N V1 wire size changed");
StaticAssertDecl(offsetof(ResourceXBlockedToNProofV1, source_fence) == 96
					 && offsetof(ResourceXBlockedToNProofV1, acting_formation) == 304,
				 "Resource-X blocked-to-N V1 offsets changed");
StaticAssertDecl(sizeof(ResourceXAuthorityGrantV1) == RESOURCE_X_PROOF_V1_BYTES,
				 "Resource-X authority-grant V1 wire size changed");
StaticAssertDecl(offsetof(ResourceXAuthorityGrantV1, source_fence) == 96
					 && offsetof(ResourceXAuthorityGrantV1, requester_connection_generation) == 304,
				 "Resource-X authority-grant V1 offsets changed");
StaticAssertDecl(sizeof(ResourceXImageEnvelopeV2) == RESOURCE_X_IMAGE_V2_BYTES,
				 "Resource-X image-envelope V1 wire size changed");
StaticAssertDecl(offsetof(ResourceXImageEnvelopeV2, request_tail) == 96
					 && offsetof(ResourceXImageEnvelopeV2, page_bytes) == 328,
				 "Resource-X image-envelope V1 offsets changed");
StaticAssertDecl(sizeof(ResourceXInstallSettlementV1) == RESOURCE_X_SHORT_V1_BYTES,
				 "Resource-X install-settlement V1 wire size changed");
StaticAssertDecl(offsetof(ResourceXInstallSettlementV1, conversion_base_generation) == 96
					 && offsetof(ResourceXInstallSettlementV1, settlement_flags) == 148,
				 "Resource-X install-settlement V1 offsets changed");

/* CRC of the original image component embedded in a complete acquisition.
 * This is not standalone image admission or complete-A/native authority. */
extern bool cluster_resource_x_wire_acquire_image_crc(const ResourceXDecodedAcquireImage *body,
													  uint32 *crc_out, ResourceXWireReject *reject);
extern bool cluster_resource_x_wire_encode(uint8 msg_type, const ResourceXDecodedFrame *frame,
										   void *payload, uint16 payload_capacity,
										   uint16 *payload_len_out, ResourceXWireReject *reject);
extern bool cluster_resource_x_wire_decode(uint8 msg_type, const void *payload, uint16 payload_len,
										   ResourceXDecodedFrame *out, ResourceXWireReject *reject);
extern bool cluster_resource_x_wire_rebind_sender_generation(uint8 msg_type, void *payload,
															 uint16 payload_len,
															 uint32 sender_connection_generation,
															 ResourceXWireReject *reject);

#endif /* CLUSTER_RESOURCE_X_NODE_WIRE_H */

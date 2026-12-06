/* PGRAC: bounded GCS writeback and qualified physical PI completion.
 * Author: SqlRush <sqlrush@gmail.com> */
#ifndef CLUSTER_PI_WRITEBACK_H
#define CLUSTER_PI_WRITEBACK_H

#include "cluster/cluster_pi_data.h"
#include "cluster/cluster_wal_writer.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_space_reservation.h"

#define CLUSTER_PI_WRITEBACK_MAX 16
#define CLUSTER_PI_WRITEBACK_HEADER_BYTES 176
#define CLUSTER_PI_WRITEBACK_FACT_BYTES 592
#define CLUSTER_PI_WRITEBACK_MAX_BYTES                                                             \
	(CLUSTER_PI_WRITEBACK_HEADER_BYTES + CLUSTER_PI_WRITEBACK_MAX * CLUSTER_PI_WRITEBACK_FACT_BYTES)
#define CLUSTER_PI_WRITEBACK_NOTIFY 1
#define CLUSTER_PI_WRITEBACK_ACK 2

/* Untrusted transport projection; one of the two cuts must be zero. Only
 * the actual DATA owner can export it and only a qualified notice can
 * import it. Neither this value nor its codec grants physical disposal. */
typedef struct ClusterPiDataFactV1 {
	ClusterPageWalBindingV1 binding;
	union {
		ClusterPcmPiWriteCutV1 write_cut;
		/* No X owner on a storage readback. Zero denotes unknown LSN origin. */
		struct {
			uint64 database_incarnation;
			uint32 origin_plus_one;
		} readback;
	};
	ClusterPcmPiStorageCutV1 storage_cut;
} ClusterPiDataFactV1;

static inline bool
cluster_pi_data_is_readback(const ClusterPiDataFactV1 *fact)
{
	return fact->storage_cut.binding_generation != 0 && fact->readback.database_incarnation != 0;
}

static inline uint64
cluster_pi_data_database_incarnation(const ClusterPiDataFactV1 *fact)
{
	return cluster_pi_data_is_readback(fact) ? fact->readback.database_incarnation
											 : fact->binding.source.claim.database_incarnation;
}

static inline bool
cluster_pi_data_fact_shape_v1(const ClusterPiDataFactV1 *fact)
{
	static const ClusterPcmPiWriteCutV1 no_x;
	static const ClusterWalSourceRef no_source;
	static const ClusterPcmPiStorageCutV1 no_storage;
	const ClusterPageWalBindingV1 *b;
	const BufferTag *resource;
	BufferTag tag;

	if (fact == NULL)
		return false;
	b = &fact->binding;
	if (cluster_pi_data_is_readback(fact)) {
		ClusterPiDataFactV1 expected = { 0 };
		expected.readback.database_incarnation = fact->readback.database_incarnation;
		expected.readback.origin_plus_one = fact->readback.origin_plus_one;
		if (expected.readback.database_incarnation == UINT64_MAX
			|| expected.readback.origin_plus_one > PGRAC_PAGE_LSN_ORIGIN_MAX + 1
			|| memcmp(&fact->write_cut, &expected.write_cut, sizeof(no_x)) != 0
			|| memcmp(&b->source, &no_source, sizeof(no_source)) != 0 || b->record_start != 0
			|| b->record_crc != 0 || b->rmid != 0 || b->info != 0 || b->flags != 0
			|| !cluster_pi_versioned_page(b->identity.forknum, b->identity.blockno)
			|| !rf_page_identity_valid_v1(&b->identity) || !rf_page_version_present_v1(&b->version)
			|| scn_local(b->version.mutation_token) == 0
			|| !SCN_NODE_ID_VALID(scn_node_id(b->version.mutation_token)))
			return false;
	} else if (!cluster_page_wal_binding_shape_v1(b))
		return false;
	if (fact->storage_cut.binding_generation != 0) {
		if (!cluster_pcm_pi_storage_cut_valid_v1(&fact->storage_cut)
			|| fact->storage_cut.pi_holders_bitmap == 0
			|| (!cluster_pi_data_is_readback(fact)
				&& memcmp(&fact->write_cut, &no_x, sizeof(no_x)) != 0))
			return false;
		resource = &fact->storage_cut.resource;
	} else {
		if (!cluster_pcm_pi_write_cut_valid_v1(&fact->write_cut)
			|| fact->write_cut.pi_holders_bitmap == 0 || b->flags != CLUSTER_PAGE_WAL_NATIVE_FLUSHED
			|| memcmp(&fact->storage_cut, &no_storage, sizeof(no_storage)) != 0)
			return false;
		resource = &fact->write_cut.holder.assertion.resource;
	}
	InitBufferTag(&tag, &b->identity.locator, b->identity.forknum, b->identity.blockno);
	return BufferTagsEqual(&tag, resource);
}

typedef struct ClusterPiWritebackMessageV1 {
	uint32 verb;
	/* NOTIFY has 1..MAX facts. ACK carries its ordered exact success subset;
	 * zero facts acknowledge no page and only finish that request attempt. */
	uint32 count;
	uint64 nonce;
	uint64 epoch;
	ClusterWalSourceRef peer;
	ClusterPiDataFactV1 facts[CLUSTER_PI_WRITEBACK_MAX];
} ClusterPiWritebackMessageV1;

#define CLUSTER_PI_WRITEBACK_DATA_V2 1
#define CLUSTER_PI_WRITEBACK_STRUCTURAL_V2 2
#define CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2 3
#define CLUSTER_PI_WRITEBACK_DATA_BYTES_V2 600
#define CLUSTER_PI_WRITEBACK_STRUCTURAL_BYTES_V2 1424
#define CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_BYTES_V2 1064
#define CLUSTER_PI_WRITEBACK_MAX_BYTES_V2                                                          \
	(CLUSTER_PI_WRITEBACK_HEADER_BYTES                                                             \
	 + CLUSTER_PI_WRITEBACK_MAX * CLUSTER_PI_WRITEBACK_STRUCTURAL_BYTES_V2)
#define CLUSTER_PI_STRUCTURAL_WAL_FLUSHED UINT32_C(1)
#define CLUSTER_PI_STRUCTURAL_SPACE_SYNC_READBACK UINT32_C(2)
#define CLUSTER_PI_STRUCTURAL_KO_ALL_ACKED UINT32_C(4)
#define CLUSTER_PI_STRUCTURAL_EFFECT_DURABLE UINT32_C(8)
#define CLUSTER_PI_STRUCTURAL_BASE_DURABLE UINT32_C(16)

/* Wire values only: the terminal binding describes SPACE block zero, while
 * its master cut selects the old block whose responsibility is being retired.
 * A STRUCTURE_OFFER carries only the relation result, with both master cuts
 * zero. Its transport acknowledgement cannot retire any page responsibility.
 * Neither flags nor decoded bytes certify an actual structural completion. */
typedef struct ClusterPiStructuralFactV2 {
	uint32 durability_flags;
	ClusterPiDataFactV1 terminal;
	ClusterSpaceStructureChange change;
	ClusterKoSharedMessageV2 ko;
} ClusterPiStructuralFactV2;

typedef struct ClusterPiWritebackFactV2 {
	uint16 kind;
	union {
		ClusterPiDataFactV1 data;
		ClusterPiStructuralFactV2 structural;
	} proof;
} ClusterPiWritebackFactV2;

typedef struct ClusterPiWritebackMessageV2 {
	uint32 verb, count;
	uint64 nonce, epoch;
	ClusterWalSourceRef peer;
	ClusterPiWritebackFactV2 facts[CLUSTER_PI_WRITEBACK_MAX];
} ClusterPiWritebackMessageV2;

/* Explicit kind/length, canonical bytes and exact ordered ACK subset.
 * Every refusal preserves outputs, including length. No runtime v2 ingress
 * or PI retirement authority is installed by these representation helpers. */
extern bool cluster_pi_writeback_encode_v2(const ClusterPiWritebackMessageV2 *message, uint8 *bytes,
										   Size capacity, Size *length);
extern bool cluster_pi_writeback_decode_v2(const void *bytes, Size length,
										   ClusterPiWritebackMessageV2 *out);
extern bool cluster_pi_writeback_ack_matches_v2(const ClusterPiWritebackMessageV2 *request,
												const ClusterPiWritebackMessageV2 *ack);
/* Current transport identities only; sending selects the original origin
 * for relation offers and the actual page master otherwise. Not an opaque
 * notice, completion or disposal proof. ACKs require their original request.
 * Requires the separate v2 capability, which is not yet advertised. */
extern bool cluster_pi_writeback_request_current_v2(const ClusterPiWritebackMessageV2 *request,
													bool sending);
/* Original BG loop's normal flush has completed and will not restart.
 * Does not certify WB I/O, reply ownership, or a producer seal. */
extern void cluster_pi_writeback_bgwriter_quiesced_v1(void);
extern bool cluster_pi_writeback_bgwriter_retire(void);
extern ClusterNormalStopPollResult cluster_pi_writeback_bgwriter_retirement(int *original_pid);
/* Derived WAL input read only, bound to this original BG notice. This
 * neither admits a new WB request nor proves any physical completion. */
extern bool cluster_pi_writeback_retained_read_current_v1(const ClusterWalSourceRef *source);

typedef struct ClusterPiWritebackNoticeV1 ClusterPiWritebackNoticeV1;
typedef struct ClusterPiWritebackJobV1 ClusterPiWritebackJobV1;
/* The original notice owner authenticates the structural kind before the
 * buffer consumer independently rebinds its complete retained WAL plan. */
extern bool cluster_pi_writeback_structural_notice_read_v2(const ClusterPiWritebackNoticeV1 *notice,
														   uint32 index, uint64 *revision,
														   ClusterPiWritebackFactV2 *out);
extern bool
cluster_page_structural_from_notice_v2(const ClusterPiWritebackNoticeV1 *notice, uint32 index,
									   const struct ClusterThreadRecoveryFabricPlanV1 *plan,
									   ClusterPageStructuralReceiptV2 **out);
extern bool cluster_page_structural_pi_ack_export_v2(const ClusterPiStructuralAckV2 *ack,
													 const ClusterPageStructuralReceiptV2 *receipt,
													 ClusterWalWriterToken *out);
/* Import only an exact original-job acknowledgement. The caller retains
 * its full sealed input owner until final master completion. */
extern bool cluster_page_structural_pi_ack_import_v2(const ClusterPiWritebackJobV1 *job,
													 uint32 index,
													 const ClusterPageStructuralReceiptV2 *receipt,
													 ClusterWalInputsV1 *inputs,
													 ClusterPiStructuralAckV2 **out);
extern bool
cluster_pi_writeback_structural_ack_read_v2(const ClusterPiWritebackJobV1 *job, uint32 index,
											const ClusterPageStructuralReceiptV2 *receipt,
											ClusterWalWriterToken *out);
extern bool cluster_pi_writeback_structural_ack_current_v2(const ClusterPiWritebackFactV2 *fact,
														   const ClusterWalWriterToken *peer);

typedef enum ClusterPiWritebackRejectionV1 {
	CLUSTER_PI_WRITEBACK_DATA_PROOF = 0,
	CLUSTER_PI_WRITEBACK_LOCAL_ACK,
	CLUSTER_PI_WRITEBACK_REMOTE_ACK,
	CLUSTER_PI_WRITEBACK_MASTER_CUT,
	CLUSTER_PI_WRITEBACK_PEER_PHYSICAL,
	CLUSTER_PI_WRITEBACK_RECOVERY_PROOF,
	CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER,
	CLUSTER_PI_WRITEBACK_CONTRIBUTION_PLAN,
	CLUSTER_PI_WRITEBACK_REJECTION_COUNT
} ClusterPiWritebackRejectionV1;

/* Attempt counters, not a count of distinct pages or a retirement proof.
 * Shared across background owners; the last sample is diagnostic only. */
typedef struct ClusterPiWritebackRejectionsV1 {
	uint64 attempts[CLUSTER_PI_WRITEBACK_REJECTION_COUNT];
	uint64 log_events;
	BufferTag last_resource;
	uint32 last_reason;
	int32 last_peer;
	uint32 last_plan_result;
	uint32 last_plan_detail;
} ClusterPiWritebackRejectionsV1;
/* A live original kind3 notice is a responsibility handoff, never a page
 * receipt. Refusal preserves both outputs; no copied/unregistered notice is
 * accepted. Only the original KO owner consumes this observation. */
extern bool cluster_pi_writeback_structure_offer_read_v2(const ClusterPiWritebackNoticeV1 *notice,
														 uint32 index, uint64 *revision,
														 ClusterPiWritebackFactV2 *out);
extern bool cluster_pi_writeback_rejections_v1(ClusterPiWritebackRejectionsV1 *out);

extern bool cluster_pi_writeback_encode_v1(const ClusterPiWritebackMessageV1 *message, uint8 *bytes,
										   Size capacity, Size *length);
extern bool cluster_pi_writeback_decode_v1(const void *bytes, Size length,
										   ClusterPiWritebackMessageV1 *out);
extern bool cluster_page_data_pi_fact_v1(const ClusterPageDataReceiptV1 *receipt,
										 ClusterPiDataFactV1 *out);
extern bool cluster_page_data_from_notice_v1(const ClusterPiWritebackNoticeV1 *notice, uint32 index,
											 ClusterPageDataReceiptV1 **out);
extern bool cluster_pi_writeback_notice_read_v1(const ClusterPiWritebackNoticeV1 *notice,
												uint32 index, ClusterPiDataFactV1 *out);
extern bool cluster_page_data_pi_ack_export_v1(const ClusterPiPhysicalAckV1 *ack,
											   const ClusterPageDataReceiptV1 *receipt,
											   ClusterWalWriterToken *out);
extern bool cluster_page_data_pi_ack_import_v1(const ClusterPiWritebackJobV1 *job, uint32 index,
											   const ClusterPageDataReceiptV1 *receipt,
											   ClusterPiPhysicalAckV1 **out);
extern bool cluster_pi_writeback_ack_read_v1(const ClusterPiWritebackJobV1 *job, uint32 index,
											 const ClusterPageDataReceiptV1 *receipt,
											 ClusterWalWriterToken *out);
/* Recheck an already imported acknowledgement's peer/namespace/epoch. This
 * predicate cannot construct a receipt or replace the final master cut check. */
extern bool cluster_pi_writeback_ack_current_v1(const ClusterPiDataFactV1 *fact,
												const ClusterWalWriterToken *peer);

/* Background job only. A batch targets one original PI instance. Every
 * receipt must already have exact DATA/ancestry proof in the caller's held
 * full input. Poll completes the batch; only exact acknowledged indices
 * may be imported. A partial reply never clears the omitted obligations. */
/* Local original holder service; shares the existing bounded BG job slot. */
#define CLUSTER_PI_SOURCE_COVERAGE_V1 1
extern ClusterControlRootResult
cluster_pi_writeback_source_begin_v1(const ResourceXSourceDrainWork *work,
									 const ResourceXDecodedFrame *forward);
extern ClusterControlRootResult
cluster_pi_writeback_begin_v1(const ClusterPageDataReceiptV1 *const *receipts, uint32 count,
							  const ClusterWalSourceRef *peer, ClusterPiWritebackJobV1 **out);
/* Same original job and slot, using only opaque master structural receipts;
 * not a constructor from raw wire values or a relation-offer ACK. */
extern ClusterControlRootResult
cluster_pi_writeback_structural_begin_v2(const ClusterPageStructuralReceiptV2 *const *receipts,
										 uint32 count, const ClusterWalSourceRef *peer,
										 ClusterPiWritebackJobV1 **out);
/* Relation responsibility only: the original background KO slot must remain
 * exact through the same singleton transport job and its peer acceptance.
 * Neither API releases the KO slot or creates a per-page retirement proof. */
extern ClusterControlRootResult cluster_pi_writeback_structure_offer_begin_v2(
	uint32 slot, uint64 serial, const ClusterWalSourceRef *peer, ClusterPiWritebackJobV1 **out);
extern bool cluster_pi_writeback_structure_offer_ack_v2(const ClusterPiWritebackJobV1 *job,
														uint32 slot, uint64 serial,
														ClusterWalWriterToken *peer);
extern ClusterControlRootResult cluster_pi_writeback_poll_v1(ClusterPiWritebackJobV1 *job);
extern void cluster_pi_writeback_release_v1(ClusterPiWritebackJobV1 **job);

/* Local physical/ACK-owner projection only, never a master completion proof.
 * Sample outside KO/PCM locks; the final READY owner checks only the atomic
 * revision. An unaccepted reply or an in-flight physical notice is not closed. */
extern bool cluster_pi_writeback_local_relation_closed_v3(RelFileLocator locator, uint64 formation,
														  uint64 *revision);
extern bool cluster_pi_writeback_local_revision_current_v3(uint64 revision);

extern void cluster_pi_writeback_ingress_v1(const ClusterICEnvelope *env, const void *payload);
extern void cluster_pi_writeback_lmon_tick_v1(void);
extern bool cluster_pi_writeback_bgwriter_tick_v1(void);
extern bool cluster_pi_writeback_bgwriter_needs_wakeup_v1(void);
extern void cluster_pi_writeback_service_identity_v1(void);
extern bool cluster_pi_writeback_checkpointer_tick_v1(void);
extern void cluster_pi_writeback_checkpointer_release_v1(void);
extern ClusterNormalStopPollResult cluster_pi_writeback_normal_stop_poll_v1(const char **reason);
extern void cluster_pi_writeback_register_v1(void);
extern void cluster_pi_writeback_shmem_register_v1(void);

#endif

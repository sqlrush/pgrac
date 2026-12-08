/* PGRAC: bounded background DATA notifications and physical PI completion.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
#include <unistd.h>

#include "access/xlog.h"
#include "access/xact.h"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_lmon.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_recovery_duty.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_storage_quorum.h"
#include "cluster/cluster_wal_inputs.h"
#include "cluster/cluster_wal_thread.h"
#include "miscadmin.h"
#include "postmaster/bgwriter.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/resowner.h"
#include "utils/timestamp.h"
#include "cluster_pi_data_wire.h"

StaticAssertDecl(CLUSTER_SPACE_STRUCTURE_WAL_BYTES == 656, "structural receipt SPACE layout");
StaticAssertDecl(CLUSTER_KO_SHARED_V2_BYTES == 160, "structural receipt KO layout");
StaticAssertDecl(CLUSTER_PI_WRITEBACK_MAX_BYTES_V2 == 22960, "bounded v2 writeback frame");
StaticAssertDecl(CLUSTER_PI_WRITEBACK_MAX < 32, "batch item bitmap must include every page");

#define WB_RETRY_US INT64CONST(100000)
#define WB_OFFER_QUANTUM_US (10 * WB_RETRY_US)
enum { WB_EMPTY, WB_QUEUED, WB_RUNNING, WB_REPLIED };
enum { WB_BATCH_OFFER, WB_BATCH_DATA, WB_BATCH_STRUCTURE, WB_BATCH_KINDS };

/* Local use of the same inbound owner; never a wire version. */
#define WB_LOCAL_SOURCE 0

typedef struct WritebackSourceRequest {
	ResourceXSourceDrainWork work;
	uint8 forward[RESOURCE_X_DECISION_V4_BYTES];
	ClusterWalSourceRef source;
} WritebackSourceRequest;
StaticAssertDecl(sizeof(WritebackSourceRequest) <= sizeof(ClusterPiWritebackMessageV2),
				 "local source proof must fit the original writeback slot");

/* Local evidence from the same membership cut that authenticated the request. */
typedef struct WritebackMemberFloors {
	uint64 generation;
	uint64 boot[CLUSTER_MAX_NODES];
} WritebackMemberFloors;

typedef struct WritebackShared {
	slock_t lock;
	/* Invalidates a local READY sample before publishing a new notice or
	 * rearming its already accepted reply. Never a DATA/master-cut proof. */
	pg_atomic_uint64 local_revision;
	uint32 outbound_version;
	uint64 outbound_revision;
	int32 outbound_pid;
	bool outbound_complete;
	union {
		ClusterPiWritebackMessageV1 outbound;
		ClusterPiWritebackMessageV2 outbound_v2;
	};
	union {
		ClusterPiWritebackMessageV1 completed;
		ClusterPiWritebackMessageV2 completed_v2;
	};
	uint64 inbound_revision;
	uint32 inbound_state;
	uint32 inbound_version;
	int32 inbound_pid;
	bool reply_pending;
	bool physical_started;
	union {
		ClusterPiWritebackMessageV1 inbound;
		ClusterPiWritebackMessageV2 inbound_v2;
		WritebackSourceRequest source_request;
	};
	WritebackMemberFloors inbound_floors;
	union {
		ClusterPiWritebackMessageV1 reply;
		ClusterPiWritebackMessageV2 reply_v2;
	};
	/* Throttle waits across notice release/reacquisition for this exact slot revision. */
	uint64 source_deferred_revision;
	uint64 source_failure_revision;
	/* A stalled source gives the existing V1/V2 sender a turn in this slot. */
	uint64 source_yielded_us;
	uint64 source_wait_started_us;
	uint64 source_wait_sample_us;
	TimestampTz source_started;
	/* An active wake target has both fields; after the last stats flush
	 * only its original PID remains until process exit. */
	int32 bgwriter_procno;
	int32 bgwriter_pid;
	bool bgwriter_flush_quiesced;
	int32 checkpointer_pid;
	ClusterPiWritebackRejectionsV1 rejections;
	uint64 logged_epoch[CLUSTER_PI_WRITEBACK_REJECTION_COUNT];
	uint64 logged_boot[CLUSTER_PI_WRITEBACK_REJECTION_COUNT];
} WritebackShared;

struct ClusterPiWritebackJobV1 {
	ResourceOwner owner;
	uint64 offer_serial;
	uint32 offer_slot;
	pid_t pid;
	uint64 revision;
	uint32 version;
	bool stale;
	bool complete;
	union {
		ClusterPiWritebackMessageV1 requested;
		ClusterPiWritebackMessageV2 requested_v2;
	};
	union {
		ClusterPiWritebackMessageV1 accepted;
		ClusterPiWritebackMessageV2 accepted_v2;
	};
};

struct ClusterPiWritebackNoticeV1 {
	ResourceOwner owner;
	pid_t pid;
	uint64 revision;
	uint32 version;
	union {
		ClusterPiWritebackMessageV1 request;
		ClusterPiWritebackMessageV2 request_v2;
		WritebackSourceRequest source_request;
	};
	ClusterWalInputsV1 *inputs;
	ClusterThreadRecoveryFabricPlanV1 *plan;
};

typedef struct WritebackBatch {
	ResourceOwner owner;
	pid_t pid;
	uint64 epoch;
	ClusterWalSourceRef local;
	bool structure_offer;
	bool offer_completed;
	bool structure_pages;
	bool structure_handled;
	TimestampTz offer_started;
	uint32 offer_slot, offer_peer;
	uint64 offer_serial;
	uint32 count, data_index, peer_index, group_count, source_count;
	/* Private to the checkpointer. The active and suspended jobs retain their
	 * own page indices while other pages are being verified. */
	uint32 processed_items, pass_items;
	BufferTag tags[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPcmPiWriteCutV1 write_cuts[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPcmPiStorageCutV1 storage_cuts[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPageDataReceiptV1 *receipts[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPiPhysicalAckV1 *acks[CLUSTER_PI_WRITEBACK_MAX][RESOURCE_X_PROTOCOL_NODE_LIMIT];
	ClusterPageStructuralReceiptV2 *structural[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPiStructuralAckV2
		*structural_acks[CLUSTER_PI_WRITEBACK_MAX][RESOURCE_X_PROTOCOL_NODE_LIMIT];
	uint32 ack_count[CLUSTER_PI_WRITEBACK_MAX];
	uint32 group_indices[CLUSTER_PI_WRITEBACK_MAX];
	bool qualified[CLUSTER_PI_WRITEBACK_MAX];
	bool terminal_space[CLUSTER_PI_WRITEBACK_MAX];
	ClusterPiDataV1 *data_job;
	ClusterPiDataV1 *suspended_job;
	uint32 suspended_index, prerequisite_index;
	ClusterPiWritebackJobV1 *physical_job;
	ClusterWalInputsV1 *inputs;
	ClusterThreadRecoveryFabricPlanV1 *plan;
	ClusterWalSourceRef sources[CLUSTER_WAL_INPUTS_MAX];
} WritebackBatch;

static WritebackShared *wb_shared;
static ClusterPiWritebackJobV1 *wb_active;
static ClusterPiWritebackNoticeV1 *wb_notice;
/* Bgwriter alone records which queue/offer it examined this pass. */
static uint64 wb_seen_queue_revision;
static uint64 wb_seen_offer_revision;
static WritebackBatch *wb_batch;
static uint32 wb_scan_cursor;
/* A nonempty scan round may have left new PI behind its cursor. This is
 * only a scheduling hint, scoped to the original checkpointer owner. */
static ResourceOwner wb_scan_owner;
static ClusterWalSourceRef wb_scan_local;
static uint64 wb_scan_epoch;
static uint32 wb_offer_scan[RESOURCE_X_PROTOCOL_NODE_LIMIT], wb_offer_peer;
static uint32 wb_batch_turn = WB_BATCH_STRUCTURE;
static uint32 wb_structure_scan;
static uint32 wb_structure_page_scan[CLUSTER_KO_SHARED_CONTEXT_LIMIT_V2];
static uint64 wb_structure_serials[CLUSTER_KO_SHARED_CONTEXT_LIMIT_V2];
static bool wb_structure_progress;
static bool wb_in_identity_wait;
static bool wb_identity_wait_armed;
static bool wb_identity_wait_pending;
static bool wb_identity_wait_wrapped;
static BufferTag wb_identity_wait_tag;
static uint32 wb_identity_wait_start_cursor;
static uint32 wb_identity_wait_prev_cursor;
static uint32 wb_identity_wait_same_cursor_wakes;
static bool wb_callbacks;
static void wb_cleanup_register(void);
static TimestampTz wb_last_send;
static uint64 wb_sent_revision, wb_sent_inbound;
static bool wb_sent_reply;

static bool
wb_local_advance_locked(void)
{
	uint64 revision = pg_atomic_read_u64(&wb_shared->local_revision);

	if (revision == 0 || revision >= UINT64_MAX - 1) {
		pg_atomic_write_u64(&wb_shared->local_revision, UINT64_MAX);
		return false;
	}
	pg_atomic_write_u64(&wb_shared->local_revision, revision + 1);
	return true;
}

bool
cluster_pi_writeback_rejections_v1(ClusterPiWritebackRejectionsV1 *out)
{
	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (wb_shared == NULL)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	*out = wb_shared->rejections;
	SpinLockRelease(&wb_shared->lock);
	return true;
}

/* Count every rejected page attempt, but do not flood the log when a hot or
 * unavailable page is selected again. The throttle belongs to this node's
 * boot/membership cut, not a batch nonce or a checkpoint. No diagnostic
 * observation authorizes retirement or removes the page from later scans. */
static void
wb_rejected_detail(ClusterPiWritebackRejectionV1 reason, const BufferTag *tag, int32 peer,
				   uint64 epoch, uint64 boot, uint32 result, uint32 detail)
{
	static const char *const names[]
		= { "DATA_PROOF",	 "LOCAL_ACK",	   "REMOTE_ACK",	  "MASTER_CUT",
			"PEER_PHYSICAL", "RECOVERY_PROOF", "STRUCTURE_OWNER", "CONTRIBUTION_PLAN" };
	bool log;
	StaticAssertDecl(lengthof(names) == CLUSTER_PI_WRITEBACK_REJECTION_COUNT,
					 "every PI rejection requires a diagnostic name");
	if (wb_shared == NULL || tag == NULL || (uint32)reason >= CLUSTER_PI_WRITEBACK_REJECTION_COUNT)
		return;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->rejections.attempts[reason] != UINT64_MAX)
		wb_shared->rejections.attempts[reason]++;
	wb_shared->rejections.last_resource = *tag;
	wb_shared->rejections.last_reason = reason;
	wb_shared->rejections.last_peer = peer;
	if (reason == CLUSTER_PI_WRITEBACK_CONTRIBUTION_PLAN) {
		wb_shared->rejections.last_plan_result = result;
		wb_shared->rejections.last_plan_detail = detail;
	}
	log = wb_shared->logged_epoch[reason] != epoch || wb_shared->logged_boot[reason] != boot;
	if (log) {
		wb_shared->logged_epoch[reason] = epoch;
		wb_shared->logged_boot[reason] = boot;
		if (wb_shared->rejections.log_events != UINT64_MAX)
			wb_shared->rejections.log_events++;
	}
	SpinLockRelease(&wb_shared->lock);
	if (log)
		elog(LOG,
			 "PGRAC_FAMILY=PI_WRITEBACK action=PAGE_DEFERRED stage=%s "
			 "resource=%u/%u/%u/%u/%u peer=%d epoch=" UINT64_FORMAT " boot=" UINT64_FORMAT
			 " result=%u detail=%u",
			 names[reason], tag->spcOid, tag->dbOid, tag->relNumber, tag->forkNum, tag->blockNum,
			 peer, epoch, boot, result, detail);
}

static void
wb_rejected(ClusterPiWritebackRejectionV1 reason, const BufferTag *tag, int32 peer, uint64 epoch,
			uint64 boot)
{
	wb_rejected_detail(reason, tag, peer, epoch, boot, 0, 0);
}

/* The live WAL visitor wraps a rejected record as RECONFIG_WAIT. Preserve
 * its typed detail rather than confusing it with an unready flush cut.
 * This observation neither retries nor retires any responsibility. */
static void
wb_plan_rejected(ClusterControlRootResult result, RfPageProofDetailV1 detail, const BufferTag *tag,
				 int32 peer, uint64 epoch, uint64 boot)
{
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY && detail != RF_PAGE_PROOF_DETAIL_OK)
		wb_rejected_detail(CLUSTER_PI_WRITEBACK_CONTRIBUTION_PLAN, tag, peer, epoch, boot, result,
						   detail);
}

static void
wb_forget_batch(void)
{
	if (wb_shared != NULL) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->checkpointer_pid == MyProcPid)
			wb_shared->checkpointer_pid = 0;
		SpinLockRelease(&wb_shared->lock);
	}
	wb_batch = NULL;
}

static const BufferTag *
wb_tag(const ClusterPiDataFactV1 *f)
{
	return f->write_cut.binding_generation != 0 ? &f->write_cut.holder.assertion.resource
												: &f->storage_cut.resource;
}

/* An XACT record on a SPACE page needs the original committed removal
 * proof. Only the structural plan can authorize it. */
static bool
wb_space_terminal_record(const ClusterPiDataFactV1 *fact)
{
	return fact->binding.identity.forknum == SPACE_FORKNUM && fact->binding.rmid == RM_XACT_ID
		   && (fact->binding.info & XLOG_XACT_OPMASK) == XLOG_XACT_COMMIT
		   && (fact->binding.info & XLOG_XACT_HAS_INFO) != 0;
}

static int32
wb_master(const ClusterPiDataFactV1 *f)
{
	return f->write_cut.binding_generation != 0 ? f->write_cut.master_node
												: f->storage_cut.master_node;
}

static uint64
wb_master_boot(const ClusterPiDataFactV1 *f)
{
	return f->write_cut.binding_generation != 0 ? f->write_cut.holder.master_session_incarnation
												: f->storage_cut.master_session_incarnation;
}

static uint32
wb_holders(const ClusterPiDataFactV1 *f)
{
	return f->write_cut.binding_generation != 0 ? f->write_cut.pi_holders_bitmap
												: f->storage_cut.pi_holders_bitmap;
}

static bool
wb_namespace(const ClusterWalSourceRef *a, const ClusterWalSourceRef *b)
{
	return a->claim.identity.system_identifier == b->claim.identity.system_identifier
		   && a->claim.database_incarnation == b->claim.database_incarnation
		   && memcmp(a->claim.identity.storage_uuid, b->claim.identity.storage_uuid, 16) == 0;
}

/* A later selected ROOT ceiling may cover the original immutable claim. */
static bool
wb_source_covered(const ClusterWalSourceRef *native, const ClusterWalSourceRef *selected)
{
	return cluster_wal_claim_v2_ref_valid(&native->claim)
		   && cluster_wal_claim_v2_ref_valid(&selected->claim) && native->timeline != 0
		   && native->timeline == selected->timeline
		   && memcmp(&native->claim.identity, &selected->claim.identity,
					 sizeof(native->claim.identity))
				  == 0
		   && native->claim.database_incarnation == selected->claim.database_incarnation
		   && native->claim.max_config_generation <= selected->claim.max_config_generation
		   && memcmp(native->claim.claim_sha256, selected->claim.claim_sha256, 32) == 0;
}

static bool
wb_fact_namespace(const ClusterPiDataFactV1 *f, const ClusterWalSourceRef *peer)
{
	return cluster_pi_data_database_incarnation(f) == peer->claim.database_incarnation
		   && f->binding.identity.system_identifier == peer->claim.identity.system_identifier
		   && memcmp(f->binding.identity.storage_uuid, peer->claim.identity.storage_uuid, 16) == 0;
}

static bool
wb_fact_valid(const ClusterPiDataFactV1 *f)
{
	return cluster_pi_data_fact_shape_v1(f);
}

static bool
wb_message_valid(const ClusterPiWritebackMessageV1 *m)
{
	int32 peer;
	if (m == NULL || (m->verb != CLUSTER_PI_WRITEBACK_NOTIFY && m->verb != CLUSTER_PI_WRITEBACK_ACK)
		|| m->nonce == 0 || m->epoch == 0 || m->epoch == UINT64_MAX
		|| (m->count == 0 && m->verb != CLUSTER_PI_WRITEBACK_ACK)
		|| m->count > CLUSTER_PI_WRITEBACK_MAX || !cluster_wal_claim_v2_ref_valid(&m->peer.claim)
		|| m->peer.timeline == 0)
		return false;
	peer = m->peer.claim.identity.origin_node_id;
	if (peer < 0 || peer >= RESOURCE_X_PROTOCOL_NODE_LIMIT)
		return false;
	for (uint32 i = 0; i < m->count; i++) {
		const ClusterPiDataFactV1 *f = &m->facts[i];
		if (!wb_fact_valid(f) || peer == wb_master(f) || (wb_holders(f) & ((uint32)1u << peer)) == 0
			|| wb_master(f) != wb_master(&m->facts[0])
			|| wb_master_boot(f) != wb_master_boot(&m->facts[0]) || !wb_fact_namespace(f, &m->peer))
			return false;
		for (uint32 j = 0; j < i; j++)
			if (BufferTagsEqual(wb_tag(f), wb_tag(&m->facts[j])))
				return false;
	}
	return true;
}

static void
wb_storage_encode(uint8 *p, const ClusterPcmPiStorageCutV1 *c)
{
	const PcmAuthoritySnapshot *a = &c->authority;
	ClusterPcmPiWriteCutV1 temporary = { 0 };
	uint8 x[128] = { 0 };
	pi_data_put(p, a->master_holder.node_id, 4);
	pi_data_put(p + 4, a->master_holder.procno, 4);
	pi_data_put(p + 8, a->master_holder.cluster_epoch, 8);
	pi_data_put(p + 16, a->master_holder.request_id, 8);
	pi_data_put(p + 24, a->transition_count, 8);
	pi_data_put(p + 32, a->pending_x_since_lsn, 8);
	pi_data_put(p + 40, a->state, 4);
	pi_data_put(p + 44, a->x_holder_node, 4);
	pi_data_put(p + 48, a->s_holders_bitmap, 4);
	pi_data_put(p + 52, a->pending_x_requester_node, 4);
	temporary.holder = c->waiting;
	pi_data_cut_encode(x, &temporary);
	memcpy(p + 64, x, 96);
	pi_data_put(p + 160, c->resource.spcOid, 4);
	pi_data_put(p + 164, c->resource.dbOid, 4);
	pi_data_put(p + 168, c->resource.relNumber, 4);
	pi_data_put(p + 172, c->resource.forkNum, 4);
	pi_data_put(p + 176, c->resource.blockNum, 4);
	pi_data_put(p + 180, c->pi_holders_bitmap, 4);
	pi_data_put(p + 184, c->binding_generation, 8);
	pi_data_put(p + 192, c->resource_formation, 8);
	pi_data_put(p + 200, c->authority_generation, 8);
	pi_data_put(p + 208, c->master_generation, 8);
	pi_data_put(p + 216, c->master_session_incarnation, 8);
	pi_data_put(p + 224, c->master_node, 4);
}

static bool
wb_storage_decode(const uint8 *p, ClusterPcmPiStorageCutV1 *c)
{
	PcmAuthoritySnapshot *a = &c->authority;
	ClusterPcmPiWriteCutV1 temporary = { 0 };
	uint8 x[128] = { 0 };
	if (pi_data_get(p + 56, 8) || pi_data_get(p + 228, 4))
		return false;
	a->master_holder.node_id = pi_data_get(p, 4);
	a->master_holder.procno = pi_data_get(p + 4, 4);
	a->master_holder.cluster_epoch = pi_data_get(p + 8, 8);
	a->master_holder.request_id = pi_data_get(p + 16, 8);
	a->transition_count = pi_data_get(p + 24, 8);
	a->pending_x_since_lsn = pi_data_get(p + 32, 8);
	a->state = pi_data_get(p + 40, 4);
	a->x_holder_node = (int32)pi_data_get(p + 44, 4);
	a->s_holders_bitmap = pi_data_get(p + 48, 4);
	a->pending_x_requester_node = (int32)pi_data_get(p + 52, 4);
	memcpy(x, p + 64, 96);
	pi_data_cut_decode(x, &temporary);
	c->waiting = temporary.holder;
	c->resource.spcOid = pi_data_get(p + 160, 4);
	c->resource.dbOid = pi_data_get(p + 164, 4);
	c->resource.relNumber = pi_data_get(p + 168, 4);
	c->resource.forkNum = pi_data_get(p + 172, 4);
	c->resource.blockNum = pi_data_get(p + 176, 4);
	c->pi_holders_bitmap = pi_data_get(p + 180, 4);
	c->binding_generation = pi_data_get(p + 184, 8);
	c->resource_formation = pi_data_get(p + 192, 8);
	c->authority_generation = pi_data_get(p + 200, 8);
	c->master_generation = pi_data_get(p + 208, 8);
	c->master_session_incarnation = pi_data_get(p + 216, 8);
	c->master_node = (int32)pi_data_get(p + 224, 4);
	return true;
}

/* DATA readback uses the reserved storage-cut words. The write-cut region
 * and the original WAL claim remain zero on the wire. */
static void
wb_data_fact_encode(uint8 *p, const ClusterPiDataFactV1 *fact)
{
	pi_data_binding_encode(p, &fact->binding);
	wb_storage_encode(p + 360, &fact->storage_cut);
	if (cluster_pi_data_is_readback(fact)) {
		pi_data_put(p + 360 + 56, fact->readback.database_incarnation, 8);
		pi_data_put(p + 360 + 228, fact->readback.origin_plus_one, 4);
	} else
		pi_data_cut_encode(p + 232, &fact->write_cut);
}

static bool
wb_data_fact_decode(const uint8 *p, ClusterPiDataFactV1 *fact)
{
	static const uint8 no_x[128];
	const uint8 *storage = p + 360;
	uint64 incarnation = pi_data_get(storage + 56, 8);

	if (!pi_data_binding_decode(p, &fact->binding))
		return false;
	if (incarnation != 0) {
		uint8 cut[232];

		if (pi_data_get(storage + 184, 8) == 0 || memcmp(p + 232, no_x, sizeof(no_x)) != 0)
			return false;
		memcpy(cut, storage, sizeof(cut));
		memset(cut + 56, 0, 8);
		memset(cut + 228, 0, 4);
		fact->readback.database_incarnation = incarnation;
		fact->readback.origin_plus_one = pi_data_get(storage + 228, 4);
		return wb_storage_decode(cut, &fact->storage_cut);
	}
	pi_data_cut_decode(p + 232, &fact->write_cut);
	return wb_storage_decode(storage, &fact->storage_cut);
}

bool
cluster_pi_writeback_encode_v1(const ClusterPiWritebackMessageV1 *m, uint8 *bytes, Size capacity,
							   Size *length)
{
	ClusterPageWalBindingV1 peer = { 0 };
	uint8 source[232] = { 0 };
	Size n;
	if (pi_data_overlap(m, sizeof(*m), bytes, capacity)
		|| pi_data_overlap(length, sizeof(*length), bytes, capacity)
		|| pi_data_overlap(length, sizeof(*length), m, sizeof(*m)))
		return false;
	if (length != NULL)
		*length = 0;
	if (bytes == NULL || length == NULL || !wb_message_valid(m))
		return false;
	n = CLUSTER_PI_WRITEBACK_HEADER_BYTES + (Size)m->count * CLUSTER_PI_WRITEBACK_FACT_BYTES;
	if (capacity < n)
		return false;
	memset(bytes, 0, n);
	memcpy(bytes, "PPWB", 4);
	pi_data_put(bytes + 4, 1, 2);
	pi_data_put(bytes + 6, CLUSTER_PI_WRITEBACK_HEADER_BYTES, 2);
	pi_data_put(bytes + 8, m->verb, 4);
	pi_data_put(bytes + 12, m->count, 4);
	pi_data_put(bytes + 16, m->nonce, 8);
	pi_data_put(bytes + 24, m->epoch, 8);
	peer.source = m->peer;
	pi_data_binding_encode(source, &peer);
	memcpy(bytes + 32, source, 136);
	for (uint32 i = 0; i < m->count; i++) {
		uint8 *p
			= bytes + CLUSTER_PI_WRITEBACK_HEADER_BYTES + (Size)i * CLUSTER_PI_WRITEBACK_FACT_BYTES;
		wb_data_fact_encode(p, &m->facts[i]);
	}
	*length = n;
	return true;
}

bool
cluster_pi_writeback_decode_v1(const void *data, Size length, ClusterPiWritebackMessageV1 *out)
{
	const uint8 *bytes = data;
	ClusterPiWritebackMessageV1 m = { 0 };
	ClusterPageWalBindingV1 peer = { 0 };
	uint8 source[232] = { 0 };
	if (pi_data_overlap(data, length, out, sizeof(*out)))
		return false;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (bytes == NULL || out == NULL || length < CLUSTER_PI_WRITEBACK_HEADER_BYTES
		|| length > CLUSTER_PI_WRITEBACK_MAX_BYTES || memcmp(bytes, "PPWB", 4) != 0
		|| pi_data_get(bytes + 4, 2) != 1
		|| pi_data_get(bytes + 6, 2) != CLUSTER_PI_WRITEBACK_HEADER_BYTES
		|| pi_data_get(bytes + 168, 8))
		return false;
	m.verb = pi_data_get(bytes + 8, 4);
	m.count = pi_data_get(bytes + 12, 4);
	m.nonce = pi_data_get(bytes + 16, 8);
	m.epoch = pi_data_get(bytes + 24, 8);
	if ((m.count == 0 && m.verb != CLUSTER_PI_WRITEBACK_ACK) || m.count > CLUSTER_PI_WRITEBACK_MAX
		|| length
			   != CLUSTER_PI_WRITEBACK_HEADER_BYTES
					  + (Size)m.count * CLUSTER_PI_WRITEBACK_FACT_BYTES)
		return false;
	memcpy(source, bytes + 32, 136);
	if (!pi_data_binding_decode(source, &peer))
		return false;
	m.peer = peer.source;
	for (uint32 i = 0; i < m.count; i++) {
		const uint8 *p
			= bytes + CLUSTER_PI_WRITEBACK_HEADER_BYTES + (Size)i * CLUSTER_PI_WRITEBACK_FACT_BYTES;
		if (!wb_data_fact_decode(p, &m.facts[i]))
			return false;
	}
	if (!wb_message_valid(&m))
		return false;
	*out = m;
	return true;
}

static const ClusterPiDataFactV1 *
wb_v2_page(const ClusterPiWritebackFactV2 *fact)
{
	if (fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2)
		return &fact->proof.data;
	if (fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURAL_V2
		|| fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2)
		return &fact->proof.structural.terminal;
	return NULL;
}

static Size
wb_v2_fact_bytes(const ClusterPiWritebackFactV2 *fact)
{
	if (fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2)
		return CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_BYTES_V2;
	return fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2 ? CLUSTER_PI_WRITEBACK_DATA_BYTES_V2
													  : CLUSTER_PI_WRITEBACK_STRUCTURAL_BYTES_V2;
}

static bool
wb_v2_structural_valid(const ClusterPiStructuralFactV2 *s, bool offer)
{
	static const ClusterPcmPiWriteCutV1 no_x;
	static const ClusterPcmPiStorageCutV1 no_storage;
	const ClusterPiDataFactV1 *f = &s->terminal;
	const ClusterPageWalBindingV1 *b = &f->binding;
	const ClusterSpaceWalChange *change = &s->change.identity;
	const ClusterSpaceIdentityKey *key = &change->result.key;
	const ClusterKoSharedMessageV2 *ko = &s->ko;
	const BufferTag *tag = wb_tag(f);
	uint8 structure[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], ko_bytes[CLUSTER_KO_SHARED_V2_BYTES];
	uint32 flags = CLUSTER_PI_STRUCTURAL_WAL_FLUSHED | CLUSTER_PI_STRUCTURAL_SPACE_SYNC_READBACK
				   | CLUSTER_PI_STRUCTURAL_KO_ALL_ACKED | CLUSTER_PI_STRUCTURAL_EFFECT_DURABLE;

	if (!cluster_page_wal_binding_shape_v1(b) || !cluster_wal_claim_v2_ref_valid(&b->source.claim)
		|| b->flags != CLUSTER_PAGE_WAL_NATIVE_FLUSHED || b->identity.forknum != SPACE_FORKNUM
		|| b->identity.blockno != 0
		|| !cluster_space_structure_wal_reencode(&s->change, structure, sizeof(structure))
		|| !cluster_ko_shared_encode_v2(ko, ko_bytes, sizeof(ko_bytes))
		|| ko->verb != CLUSTER_KO_SHARED_REQUEST)
		return false;
	if (change->action == CLUSTER_SPACE_WAL_TRUNCATE) {
		flags |= CLUSTER_PI_STRUCTURAL_BASE_DURABLE;
		if (b->rmid != RM_SMGR_ID || (b->info & ~XLR_INFO_MASK) != XLOG_SMGR_SPACE_IDENTITY)
			return false;
	} else if (change->action == CLUSTER_SPACE_WAL_TOMBSTONE) {
		/* A plain/ABORT/PREPARED opcode cannot carry this ordinary commit's
		 * removal. The physical owner still verifies the full retained record. */
		if (b->rmid != RM_XACT_ID || (b->info & XLOG_XACT_OPMASK) != XLOG_XACT_COMMIT
			|| (b->info & XLOG_XACT_HAS_INFO) == 0)
			return false;
	} else
		return false;
	if (s->durability_flags != flags)
		return false;
	if (offer) {
		if (memcmp(&f->write_cut, &no_x, sizeof(no_x)) != 0
			|| memcmp(&f->storage_cut, &no_storage, sizeof(no_storage)) != 0)
			return false;
	} else if (!((cluster_pcm_pi_write_cut_valid_v1(&f->write_cut)
				  && f->write_cut.pi_holders_bitmap != 0
				  && memcmp(&f->storage_cut, &no_storage, sizeof(no_storage)) == 0)
				 || (cluster_pcm_pi_storage_cut_valid_v1(&f->storage_cut)
					 && f->storage_cut.pi_holders_bitmap != 0
					 && memcmp(&f->write_cut, &no_x, sizeof(no_x)) == 0)))
		return false;
	return key->system_identifier == b->identity.system_identifier
		   && key->database_incarnation == b->source.claim.database_incarnation
		   && memcmp(key->storage_uuid, b->identity.storage_uuid, 16) == 0
		   && RelFileLocatorEquals(key->locator, b->identity.locator)
		   && b->version.mutation_token == change->result_token
		   && memcmp(b->version.segment_incarnation, change->result.incarnation, 16) == 0
		   && ko->key.system_identifier == key->system_identifier
		   && ko->key.database_incarnation == key->database_incarnation
		   && memcmp(ko->key.storage_uuid, key->storage_uuid, 16) == 0
		   && RelFileLocatorEquals(ko->key.locator, key->locator)
		   && memcmp(ko->incarnation, change->expected.incarnation, 16) == 0
		   && ko->origin_node == b->source.claim.identity.origin_node_id
		   && ko->origin_boot == b->source.claim.identity.origin_owner_incarnation
		   && (offer
			   || (tag->spcOid == key->locator.spcOid && tag->dbOid == key->locator.dbOid
				   && tag->relNumber == key->locator.relNumber
				   && (tag->forkNum == MAIN_FORKNUM || tag->forkNum == VISIBILITYMAP_FORKNUM
					   || (tag->forkNum == SPACE_FORKNUM && tag->blockNum < 2))));
}

static bool
wb_v2_message_valid(const ClusterPiWritebackMessageV2 *m)
{
	ClusterPiWritebackMessageV1 header = { 0 };
	int32 peer;
	if (m == NULL || (m->verb != CLUSTER_PI_WRITEBACK_NOTIFY && m->verb != CLUSTER_PI_WRITEBACK_ACK)
		|| m->count > CLUSTER_PI_WRITEBACK_MAX
		|| (m->count == 0 && m->verb != CLUSTER_PI_WRITEBACK_ACK))
		return false;
	/* Reuse the unchanged header/claim rules, without constructing a DATA fact. */
	header.verb = CLUSTER_PI_WRITEBACK_ACK;
	header.nonce = m->nonce;
	header.epoch = m->epoch;
	header.peer = m->peer;
	if (!wb_message_valid(&header))
		return false;
	peer = m->peer.claim.identity.origin_node_id;
	for (uint32 i = 0; i < m->count; i++) {
		const ClusterPiWritebackFactV2 *fact = &m->facts[i];
		const ClusterPiDataFactV1 *f = wb_v2_page(fact);
		bool offer = fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2;
		if (f == NULL)
			return false;
		if (offer != (m->facts[0].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2))
			return false;
		if (offer) {
			const ClusterPiStructuralFactV2 *s = &fact->proof.structural;
			const ClusterPiStructuralFactV2 *first = &m->facts[0].proof.structural;
			if (!wb_v2_structural_valid(s, true) || s->ko.epoch != m->epoch
				|| s->ko.peer_node != peer
				|| s->ko.peer_boot != m->peer.claim.identity.origin_owner_incarnation
				|| s->ko.origin_node != first->ko.origin_node
				|| s->ko.origin_boot != first->ko.origin_boot || !wb_fact_namespace(f, &m->peer))
				return false;
			/* A relation offer has no page/master authority. Do not pass it
			 * through the page-holder tests or accept duplicate relations as
			 * separate acknowledgements of the same source obligation. */
			for (uint32 j = 0; j < i; j++)
				if (RelFileLocatorEquals(
						f->binding.identity.locator,
						m->facts[j].proof.structural.terminal.binding.identity.locator))
					return false;
			continue;
		}
		if (fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2) {
			if (!wb_fact_valid(f))
				return false;
		} else {
			const ClusterKoSharedMessageV2 *ko = &fact->proof.structural.ko;
			int32 master = wb_master(f);
			uint64 peer_boot = m->peer.claim.identity.origin_owner_incarnation;
			if (!wb_v2_structural_valid(&fact->proof.structural, false) || ko->epoch != m->epoch
				|| master < 0 || master >= RESOURCE_X_PROTOCOL_NODE_LIMIT
				|| (ko->members[master / 8] & (1u << (master % 8))) == 0)
				return false;
			if (peer == ko->origin_node) {
				/* Notify the DDL origin using its original request to this
				 * master. KO never has an origin -> origin request. */
				if (ko->origin_boot != peer_boot || ko->peer_node != master
					|| ko->peer_boot != wb_master_boot(f))
					return false;
			} else if (ko->peer_node != peer || ko->peer_boot != peer_boot)
				return false;
		}
		if (peer == wb_master(f) || (wb_holders(f) & ((uint32)1u << peer)) == 0
			|| wb_master(f) != wb_master(wb_v2_page(&m->facts[0]))
			|| wb_master_boot(f) != wb_master_boot(wb_v2_page(&m->facts[0]))
			|| !wb_fact_namespace(f, &m->peer))
			return false;
		for (uint32 j = 0; j < i; j++)
			if (BufferTagsEqual(wb_tag(f), wb_tag(wb_v2_page(&m->facts[j]))))
				return false;
	}
	return true;
}

static bool
wb_v2_fact_encode(uint8 *p, const ClusterPiWritebackFactV2 *fact)
{
	const ClusterPiDataFactV1 *f = wb_v2_page(fact);
	pi_data_put(p, fact->kind, 2);
	pi_data_put(p + 4, wb_v2_fact_bytes(fact), 4);
	if (fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2) {
		wb_data_fact_encode(p + 8, f);
	} else {
		const ClusterPiStructuralFactV2 *s = &fact->proof.structural;
		pi_data_put(p + 8, s->durability_flags, 4);
		pi_data_binding_encode(p + 16, &f->binding);
		if (!cluster_space_structure_wal_reencode(&s->change, p + 248,
												  CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
			|| !cluster_ko_shared_encode_v2(&s->ko, p + 904, CLUSTER_KO_SHARED_V2_BYTES))
			return false;
		if (fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURAL_V2) {
			pi_data_cut_encode(p + 1064, &f->write_cut);
			wb_storage_encode(p + 1192, &f->storage_cut);
		}
	}
	return true;
}

bool
cluster_pi_writeback_encode_v2(const ClusterPiWritebackMessageV2 *m, uint8 *bytes, Size capacity,
							   Size *length)
{
	uint8 encoded[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2] = { 0 }, source[232] = { 0 };
	ClusterPageWalBindingV1 peer = { 0 };
	Size n = CLUSTER_PI_WRITEBACK_HEADER_BYTES;
	if (bytes == NULL || length == NULL || pi_data_overlap(m, sizeof(*m), bytes, capacity)
		|| pi_data_overlap(length, sizeof(*length), bytes, capacity)
		|| pi_data_overlap(length, sizeof(*length), m, sizeof(*m)) || !wb_v2_message_valid(m))
		return false;
	for (uint32 i = 0; i < m->count; i++)
		n += wb_v2_fact_bytes(&m->facts[i]);
	if (capacity < n)
		return false;
	memcpy(encoded, "PPWB", 4);
	pi_data_put(encoded + 4, 2, 2);
	pi_data_put(encoded + 6, CLUSTER_PI_WRITEBACK_HEADER_BYTES, 2);
	pi_data_put(encoded + 8, m->verb, 4);
	pi_data_put(encoded + 12, m->count, 4);
	pi_data_put(encoded + 16, m->nonce, 8);
	pi_data_put(encoded + 24, m->epoch, 8);
	peer.source = m->peer;
	pi_data_binding_encode(source, &peer);
	memcpy(encoded + 32, source, 136);
	n = CLUSTER_PI_WRITEBACK_HEADER_BYTES;
	for (uint32 i = 0; i < m->count; i++) {
		if (!wb_v2_fact_encode(encoded + n, &m->facts[i]))
			return false;
		n += wb_v2_fact_bytes(&m->facts[i]);
	}
	memcpy(bytes, encoded, n);
	*length = n;
	return true;
}

bool
cluster_pi_writeback_decode_v2(const void *data, Size length, ClusterPiWritebackMessageV2 *out)
{
	const uint8 *bytes = data;
	ClusterPiWritebackMessageV2 m = { 0 };
	ClusterPageWalBindingV1 peer = { 0 };
	uint8 source[232] = { 0 };
	Size at = CLUSTER_PI_WRITEBACK_HEADER_BYTES;
	if (bytes == NULL || out == NULL || pi_data_overlap(data, length, out, sizeof(*out))
		|| length < at || length > CLUSTER_PI_WRITEBACK_MAX_BYTES_V2
		|| memcmp(bytes, "PPWB", 4) != 0 || pi_data_get(bytes + 4, 2) != 2
		|| pi_data_get(bytes + 6, 2) != CLUSTER_PI_WRITEBACK_HEADER_BYTES
		|| pi_data_get(bytes + 168, 8))
		return false;
	m.verb = pi_data_get(bytes + 8, 4);
	m.count = pi_data_get(bytes + 12, 4);
	m.nonce = pi_data_get(bytes + 16, 8);
	m.epoch = pi_data_get(bytes + 24, 8);
	if (m.count > CLUSTER_PI_WRITEBACK_MAX)
		return false;
	memcpy(source, bytes + 32, 136);
	if (!pi_data_binding_decode(source, &peer))
		return false;
	m.peer = peer.source;
	for (uint32 i = 0; i < m.count; i++) {
		ClusterPiWritebackFactV2 *fact = &m.facts[i];
		const uint8 *p = bytes + at;
		Size n;
		if (length - at < 8 || pi_data_get(p + 2, 2))
			return false;
		fact->kind = pi_data_get(p, 2);
		if (wb_v2_page(fact) == NULL)
			return false;
		n = wb_v2_fact_bytes(fact);
		if (n > length - at || pi_data_get(p + 4, 4) != n)
			return false;
		if (fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2) {
			ClusterPiDataFactV1 *f = &fact->proof.data;
			if (!wb_data_fact_decode(p + 8, f))
				return false;
		} else {
			ClusterPiStructuralFactV2 *s = &fact->proof.structural;
			ClusterPiDataFactV1 *f = &s->terminal;
			s->durability_flags = pi_data_get(p + 8, 4);
			if (pi_data_get(p + 12, 4) || !pi_data_binding_decode(p + 16, &f->binding)
				|| !cluster_space_structure_wal_decode(p + 248, CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
													   &s->change)
				|| !cluster_ko_shared_decode_v2(p + 904, CLUSTER_KO_SHARED_V2_BYTES, &s->ko))
				return false;
			if (fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURAL_V2) {
				if (!wb_storage_decode(p + 1192, &f->storage_cut))
					return false;
				pi_data_cut_decode(p + 1064, &f->write_cut);
			}
		}
		at += n;
	}
	if (at != length || !wb_v2_message_valid(&m))
		return false;
	*out = m;
	return true;
}

bool
cluster_pi_writeback_ack_matches_v2(const ClusterPiWritebackMessageV2 *request,
									const ClusterPiWritebackMessageV2 *ack)
{
	uint8 original[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2], reply[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
	Size original_length, reply_length, at = CLUSTER_PI_WRITEBACK_HEADER_BYTES;
	Size found = CLUSTER_PI_WRITEBACK_HEADER_BYTES;
	if (!cluster_pi_writeback_encode_v2(request, original, sizeof(original), &original_length)
		|| !cluster_pi_writeback_encode_v2(ack, reply, sizeof(reply), &reply_length)
		|| request->verb != CLUSTER_PI_WRITEBACK_NOTIFY || ack->verb != CLUSTER_PI_WRITEBACK_ACK
		|| ack->count > request->count || memcmp(original + 16, reply + 16, 160) != 0)
		return false;
	while (at < reply_length) {
		Size n = pi_data_get(reply + at + 4, 4);
		bool matched = false;
		while (found < original_length) {
			Size candidate = pi_data_get(original + found + 4, 4);
			matched = candidate == n && memcmp(original + found, reply + at, n) == 0;
			found += candidate;
			if (matched)
				break;
		}
		if (!matched)
			return false;
		at += n;
	}
	return true;
}

static bool
wb_same_request(const ClusterPiWritebackMessageV1 *request,
				const ClusterPiWritebackMessageV1 *reply)
{
	return request->count == reply->count && request->nonce == reply->nonce
		   && request->epoch == reply->epoch && wb_source_covered(&reply->peer, &request->peer)
		   && memcmp(request->facts, reply->facts, (Size)request->count * sizeof(request->facts[0]))
				  == 0;
}

/* An ACK is an ordered exact subset of one immutable request. Missing
 * items carry no evidence; an empty response only finishes this attempt. */
static bool
wb_reply_matches(const ClusterPiWritebackMessageV1 *request,
				 const ClusterPiWritebackMessageV1 *reply)
{
	uint32 at = 0;
	if (!wb_message_valid(request) || !wb_message_valid(reply)
		|| request->verb != CLUSTER_PI_WRITEBACK_NOTIFY || reply->verb != CLUSTER_PI_WRITEBACK_ACK
		|| reply->count > request->count || request->nonce != reply->nonce
		|| request->epoch != reply->epoch || !wb_source_covered(&reply->peer, &request->peer))
		return false;
	for (uint32 i = 0; i < reply->count; i++) {
		while (at < request->count
			   && memcmp(&request->facts[at], &reply->facts[i], sizeof(reply->facts[i])) != 0)
			at++;
		if (at == request->count)
			return false;
		at++;
	}
	return true;
}

static bool
wb_background(void)
{
	return (MyBackendType == B_BG_WRITER || MyBackendType == B_CHECKPOINTER
			|| MyBackendType == B_BG_WORKER)
		   && CritSectionCount == 0 && CurrentResourceOwner != NULL;
}

void
cluster_pi_writeback_bgwriter_quiesced_v1(void)
{
	bool was_quiesced;

	/* The original BG loop calls after its ordinary flush pass has returned
	 * or was suppressed. Existing WB I/O is independently retained below. */
	if (MyBackendType != B_BG_WRITER || wb_shared == NULL || CritSectionCount != 0
		|| !cluster_normal_stop_requested())
		return;
	/* A stop can arrive before the first writeback service pass. Install its
	 * original exit cleanup before publishing a wake target in that case. */
	if (cluster_shared_config && MyProc != NULL)
		wb_cleanup_register();
	SpinLockAcquire(&wb_shared->lock);
	was_quiesced = wb_shared->bgwriter_flush_quiesced;
	wb_shared->bgwriter_flush_quiesced = true;
	if (cluster_shared_config && MyProc != NULL && wb_shared->bgwriter_pid == 0
		&& wb_shared->bgwriter_procno == -1) {
		wb_shared->bgwriter_pid = MyProcPid;
		wb_shared->bgwriter_procno = MyProc->pgprocno;
	}
	SpinLockRelease(&wb_shared->lock);
	if (!was_quiesced)
		cluster_lmon_wakeup();
}

/* After protocol close there are no more writeback requests. Keep the
 * original PID until wb_exit, but retire the latch target after final stats.
 * An absent registration (PID 0) can never acknowledge completion. */
bool
cluster_pi_writeback_bgwriter_retire(void)
{
	bool retired;

	if (MyBackendType != B_BG_WRITER || wb_shared == NULL || MyProc == NULL || MyProcPid <= 0
		|| MyProc->pid != MyProcPid || MyProc->pgprocno < 0 || ProcGlobal == NULL
		|| ProcGlobal->checkpointerLatch == NULL)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	retired = wb_shared->bgwriter_flush_quiesced && wb_shared->bgwriter_pid == MyProcPid
			  && wb_shared->bgwriter_procno == MyProc->pgprocno;
	if (retired)
		wb_shared->bgwriter_procno = -1;
	SpinLockRelease(&wb_shared->lock);
	if (retired)
		SetLatch(ProcGlobal->checkpointerLatch);
	return retired;
}

ClusterNormalStopPollResult
cluster_pi_writeback_bgwriter_retirement(int *original_pid)
{
	int pid, procno;
	bool quiesced;

	if (MyBackendType != B_CHECKPOINTER || wb_shared == NULL || ProcGlobal == NULL
		|| original_pid == NULL)
		return CLUSTER_NORMAL_STOP_INVALID;
	SpinLockAcquire(&wb_shared->lock);
	pid = wb_shared->bgwriter_pid;
	procno = wb_shared->bgwriter_procno;
	quiesced = wb_shared->bgwriter_flush_quiesced;
	SpinLockRelease(&wb_shared->lock);
	if (!quiesced || pid <= 0 || (*original_pid != 0 && *original_pid != pid))
		return CLUSTER_NORMAL_STOP_INVALID;
	if (procno == -1)
		return CLUSTER_NORMAL_STOP_READY;
	if (procno < 0 || (uint32)procno >= ProcGlobal->allProcCount
		|| GetPGProcByNumber(procno)->pid != pid)
		return CLUSTER_NORMAL_STOP_INVALID;
	if (*original_pid == 0) {
		*original_pid = pid;
		SetLatch(&GetPGProcByNumber(procno)->procLatch);
	}
	return CLUSTER_NORMAL_STOP_PENDING;
}

bool
cluster_pi_writeback_local_revision_current_v3(uint64 revision)
{
	return wb_shared != NULL && cluster_enabled && cluster_shared_config
		   && cluster_interconnect_tier == CLUSTER_IC_TIER_1 && !RecoveryInProgress()
		   && revision != 0 && revision != UINT64_MAX
		   && pg_atomic_read_u64(&wb_shared->local_revision) == revision;
}

bool
cluster_pi_writeback_local_relation_closed_v3(RelFileLocator locator, uint64 formation,
											  uint64 *revision)
{
	union {
		ClusterPiWritebackMessageV1 v1;
		ClusterPiWritebackMessageV2 v2;
	} request, reply;
	uint64 sampled, request_revision;
	uint32 state, version, count;
	int32 pid;
	bool pending, started, matches = false;
	ClusterKoDiscardDetailV1 detail = { .locator = locator,
										.forknum = InvalidForkNumber,
										.blocknum = InvalidBlockNumber,
										.source = CLUSTER_KO_DISCARD_WB };

	if (revision != NULL)
		*revision = 0;
	if (revision == NULL || wb_shared == NULL || locator.spcOid == InvalidOid
		|| locator.relNumber == InvalidOid || formation == 0 || formation == UINT64_MAX
		|| cluster_epoch_get_current() != formation)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	sampled = pg_atomic_read_u64(&wb_shared->local_revision);
	state = wb_shared->inbound_state;
	version = wb_shared->inbound_version;
	request_revision = wb_shared->inbound_revision;
	pid = wb_shared->inbound_pid;
	pending = wb_shared->reply_pending;
	started = wb_shared->physical_started;
	if (version == 2) {
		request.v2 = wb_shared->inbound_v2;
		if (state == WB_REPLIED)
			reply.v2 = wb_shared->reply_v2;
	} else if (version == 1) {
		request.v1 = wb_shared->inbound;
		if (state == WB_REPLIED)
			reply.v1 = wb_shared->reply;
	}
	SpinLockRelease(&wb_shared->lock);
	detail.slot = version;
	detail.pid = pid;
	detail.state = state;
	detail.flags = (pending ? 1u : 0u) | (started ? 2u : 0u);
	detail.revision = request_revision;
	detail.value = sampled;
	cluster_ko_origin_discard_detail_v1(&detail);
	if (!cluster_pi_writeback_local_revision_current_v3(sampled) || state > WB_REPLIED)
		return false;
	if (state == WB_EMPTY) {
		if (pid != 0 || pending || started)
			return false;
	} else {
		/* Validate the complete retained request before attributing any fact
		 * to another relation. Unknown shape/owner is never local EMPTY. */
		if (request_revision == 0 || request_revision == UINT64_MAX
			|| (state == WB_RUNNING ? pid <= 0 : pid != 0) || (state != WB_REPLIED && pending))
			return false;
		if (version == 2) {
			if (!wb_v2_message_valid(&request.v2) || request.v2.verb != CLUSTER_PI_WRITEBACK_NOTIFY
				|| request.v2.epoch != formation
				|| request.v2.peer.claim.identity.origin_node_id != cluster_node_id
				|| (state == WB_REPLIED
					&& !cluster_pi_writeback_ack_matches_v2(&request.v2, &reply.v2)))
				return false;
			count = request.v2.count;
			for (uint32 i = 0; i < count; i++) {
				const ClusterPiDataFactV1 *fact = wb_v2_page(&request.v2.facts[i]);
				matches |= RelFileLocatorEquals(fact->binding.identity.locator, locator);
				if (matches && !detail.valid) {
					detail.forknum = fact->binding.identity.forknum;
					detail.blocknum = fact->binding.identity.blockno;
					detail.value2 = count;
					detail.valid = true;
					cluster_ko_origin_discard_detail_v1(&detail);
				}
			}
		} else if (version == 1) {
			if (!wb_message_valid(&request.v1) || request.v1.verb != CLUSTER_PI_WRITEBACK_NOTIFY
				|| request.v1.epoch != formation
				|| request.v1.peer.claim.identity.origin_node_id != cluster_node_id
				|| (state == WB_REPLIED && !wb_reply_matches(&request.v1, &reply.v1)))
				return false;
			count = request.v1.count;
			for (uint32 i = 0; i < count; i++) {
				const ClusterPiDataFactV1 *fact = &request.v1.facts[i];
				matches |= RelFileLocatorEquals(fact->binding.identity.locator, locator);
				if (matches && !detail.valid) {
					detail.forknum = fact->binding.identity.forknum;
					detail.blocknum = fact->binding.identity.blockno;
					detail.value2 = count;
					detail.valid = true;
					cluster_ko_origin_discard_detail_v1(&detail);
				}
			}
		} else
			return false;
		if (matches && (state != WB_REPLIED || pending))
			return false;
	}
	if (!cluster_pi_writeback_local_revision_current_v3(sampled))
		return false;
	*revision = sampled;
	return true;
}

static bool
wb_fact_current(const ClusterPiDataFactV1 *f, const ClusterWalSourceRef *peer, uint64 epoch,
				bool master)
{
	ClusterWalSourceRef local;
	int32 node = peer->claim.identity.origin_node_id, owner = wb_master(f);
	uint64 boot = peer->claim.identity.origin_owner_incarnation, owner_boot = wb_master_boot(f);
	return cluster_enabled && cluster_shared_config && wb_fact_valid(f) && node >= 0
		   && node < RESOURCE_X_PROTOCOL_NODE_LIMIT && node != owner
		   && cluster_wal_claim_v2_ref_valid(&peer->claim) && peer->timeline != 0
		   && !RecoveryInProgress() && cluster_qvotec_in_quorum()
		   && !cluster_reconfig_has_pending_prebump_stage() && cluster_epoch_get_current() == epoch
		   && cluster_node_id == (master ? owner : node)
		   && cluster_qvotec_get_self_incarnation() == (master ? owner_boot : boot)
		   && cluster_membership_get_state(owner) == CLUSTER_MEMBER_MEMBER
		   && cluster_membership_get_last_admitted_incarnation(owner) == owner_boot
		   && cluster_membership_get_state(node) == CLUSTER_MEMBER_MEMBER
		   && cluster_membership_get_last_admitted_incarnation(node) == boot
		   && cluster_gcs_lookup_master(*wb_tag(f)) == owner
		   && GetSystemIdentifier() == peer->claim.identity.system_identifier
		   && cluster_wal_thread_current_v2_ref(&local)
		   && local.claim.identity.origin_node_id == cluster_node_id
		   && local.claim.identity.origin_owner_incarnation == (master ? owner_boot : boot)
		   && wb_namespace(&local, peer) && wb_fact_namespace(f, peer)
		   && (master || wb_source_covered(&local, peer));
}

static bool
wb_current(const ClusterPiWritebackMessageV1 *m, bool master)
{
	if (!wb_message_valid(m))
		return false;
	for (uint32 i = 0; i < m->count; i++)
		if (!wb_fact_current(&m->facts[i], &m->peer, m->epoch, master))
			return false;
	return true;
}

static bool
wb_v2_fact_current(const ClusterPiWritebackFactV2 *fact, const ClusterWalSourceRef *peer,
				   uint64 epoch, bool sending)
{
	const ClusterPiStructuralFactV2 *s;
	const ClusterPiDataFactV1 *page;
	int32 origin, recipient = peer->claim.identity.origin_node_id;
	uint64 origin_boot, recipient_boot = peer->claim.identity.origin_owner_incarnation;
	bool offer;

	if (fact->kind == CLUSTER_PI_WRITEBACK_DATA_V2)
		return wb_fact_current(&fact->proof.data, peer, epoch, sending);
	s = &fact->proof.structural;
	page = &s->terminal;
	offer = fact->kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2;
	origin = offer ? s->ko.origin_node : wb_master(page);
	origin_boot = offer ? s->ko.origin_boot : wb_master_boot(page);
	return origin >= 0 && origin < RESOURCE_X_PROTOCOL_NODE_LIMIT && recipient >= 0
		   && recipient < RESOURCE_X_PROTOCOL_NODE_LIMIT && origin != recipient
		   && cluster_node_id == (sending ? origin : recipient)
		   && cluster_membership_get_state(origin) == CLUSTER_MEMBER_MEMBER
		   && cluster_membership_get_last_admitted_incarnation(origin) == origin_boot
		   && cluster_membership_get_state(recipient) == CLUSTER_MEMBER_MEMBER
		   && cluster_membership_get_last_admitted_incarnation(recipient) == recipient_boot
		   && cluster_qvotec_get_self_incarnation() == (sending ? origin_boot : recipient_boot)
		   && cluster_ko_shared_cut_current_v2(&s->ko)
		   && (offer || cluster_gcs_lookup_master(*wb_tag(page)) == origin);
}

static bool
wb_request_current_v2(const ClusterPiWritebackMessageV2 *m, bool sending)
{
	ClusterWalSourceRef before, after;
	uint64 generation;
	uint32 word, connection, after_word, after_connection;
	int32 remote;

	if (!wb_v2_message_valid(m) || m->verb != CLUSTER_PI_WRITEBACK_NOTIFY || !cluster_enabled
		|| !cluster_shared_config || RecoveryInProgress() || !cluster_qvotec_in_quorum()
		|| cluster_reconfig_has_pending_prebump_stage() || cluster_epoch_get_current() != m->epoch
		|| (cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) == 0)
		return false;
	generation = cluster_membership_cut_generation();
	if (!cluster_membership_cut_generation_current(generation)
		|| !cluster_wal_thread_current_v2_ref(&before)
		|| before.claim.identity.origin_node_id != cluster_node_id
		|| before.claim.identity.origin_owner_incarnation != cluster_qvotec_get_self_incarnation()
		|| GetSystemIdentifier() != m->peer.claim.identity.system_identifier
		|| !wb_namespace(&before, &m->peer) || (!sending && !wb_source_covered(&before, &m->peer)))
		return false;
	for (uint32 i = 0; i < m->count; i++)
		if (!wb_v2_fact_current(&m->facts[i], &m->peer, m->epoch, sending))
			return false;
	remote = sending ? m->peer.claim.identity.origin_node_id
			 : m->facts[0].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2
				 ? m->facts[0].proof.structural.ko.origin_node
				 : wb_master(wb_v2_page(&m->facts[0]));
	if (remote == cluster_node_id
		|| !cluster_sf_peer_capability_word_sample(remote, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2,
												   &word, &connection)
		|| connection == 0 || (word & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) == 0)
		return false;
	return cluster_sf_peer_capability_word_sample(remote, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2,
												  &after_word, &after_connection)
		   && after_word == word && after_connection == connection
		   && cluster_wal_thread_current_v2_ref(&after)
		   && memcmp(&before, &after, sizeof(before)) == 0
		   && cluster_membership_cut_generation_current(generation);
}

/* Public request admission remains closed. Retained owners below use the
 * same passive identity validation with their separate execution cut. */
bool
cluster_pi_writeback_request_current_v2(const ClusterPiWritebackMessageV2 *m, bool sending)
{
	return !cluster_normal_stop_requested() && wb_request_current_v2(m, sending);
}

static bool
wb_master_fact_cut(const ClusterPiDataFactV1 *f)
{
	if (f->write_cut.binding_generation != 0) {
		ClusterPcmPiWriteCutV1 cut;
		return cluster_pcm_lock_pi_write_snapshot_v1(*wb_tag(f), &cut)
			   && memcmp(&cut, &f->write_cut, sizeof(cut)) == 0;
	} else {
		ClusterPcmPiStorageCutV1 cut;
		return cluster_pcm_lock_pi_storage_snapshot_v1(*wb_tag(f), &cut)
			   && memcmp(&cut, &f->storage_cut, sizeof(cut)) == 0;
	}
}

bool
cluster_pi_writeback_ack_current_v1(const ClusterPiDataFactV1 *fact,
									const ClusterWalWriterToken *peer)
{
	return fact != NULL && peer != NULL && peer->startup_first_lsn == 0
		   && wb_fact_current(fact, &peer->ref, peer->epoch, true);
}

static void
wb_cancel(ClusterPiWritebackJobV1 *job)
{
	if (job == NULL || job->pid != getpid())
		return;
	if (wb_shared != NULL) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->outbound_pid == MyProcPid && wb_shared->outbound_revision == job->revision
			&& wb_shared->outbound_version == job->version)
			wb_shared->outbound_pid = 0;
		SpinLockRelease(&wb_shared->lock);
	}
	job->stale = true;
	if (wb_active == job)
		wb_active = NULL;
}

static void
wb_forget_server(void)
{
	bool released = false;
	if (wb_shared != NULL) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_pid == MyProcPid) {
			/* The physical call may already have retired a local PI. Keep
			 * its exact original request with this BG owner until it can
			 * produce and hand off a qualified reply on a fresh input scope. */
			wb_shared->inbound_state
				= wb_shared->physical_started || wb_shared->inbound_version == WB_LOCAL_SOURCE
					  ? WB_QUEUED
					  : WB_EMPTY;
			wb_shared->inbound_pid = 0;
			wb_shared->reply_pending = false;
			released = wb_shared->inbound_state == WB_EMPTY;
		}
		SpinLockRelease(&wb_shared->lock);
	}
	wb_notice = NULL;
	if (released)
		cluster_pcm_lock_resource_x_source_drain_content_released();
}

static void
wb_resource_release(ResourceReleasePhase phase, bool commit pg_attribute_unused(),
					bool top pg_attribute_unused(), void *arg pg_attribute_unused())
{
	if (phase != RESOURCE_RELEASE_BEFORE_LOCKS)
		return;
	if (wb_scan_owner == CurrentResourceOwner)
		wb_scan_owner = NULL;
	if (wb_active != NULL && wb_active->owner == CurrentResourceOwner)
		wb_cancel(wb_active);
	/* Native ROOT/WALR callbacks own their handles during ERROR. Do not try
	 * releasing an input scope after its native pin has already unwound. */
	if (wb_notice != NULL && wb_notice->owner == CurrentResourceOwner)
		wb_forget_server();
	if (wb_batch != NULL && wb_batch->owner == CurrentResourceOwner)
		wb_forget_batch();
}

static void
wb_exit(int code pg_attribute_unused(), Datum arg pg_attribute_unused())
{
	wb_scan_owner = NULL;
	wb_cancel(wb_active);
	wb_forget_server();
	wb_forget_batch();
	if (wb_shared != NULL) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->bgwriter_pid == MyProcPid) {
			wb_shared->bgwriter_pid = 0;
			wb_shared->bgwriter_procno = -1;
		}
		SpinLockRelease(&wb_shared->lock);
	}
}

static void
wb_cleanup_register(void)
{
	if (!wb_callbacks) {
		RegisterResourceReleaseCallback(wb_resource_release, NULL);
		before_shmem_exit(wb_exit, (Datum)0);
		wb_callbacks = true;
	}
}

/* Every proof kind uses the original singleton owner. Allocation precedes
 * publication, and all identity/receipt work is complete before the lock. */
static ClusterControlRootResult
wb_enqueue(const ClusterPiWritebackMessageV1 *m, const ClusterPiWritebackMessageV2 *m2,
		   ClusterPiWritebackJobV1 **out, uint32 offer_slot, uint64 offer_serial)
{
	ClusterPiWritebackJobV1 *job;
	bool acquired = false;
	if (cluster_normal_stop_requested())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	job = palloc0(sizeof(*job));
	job->owner = CurrentResourceOwner;
	job->offer_slot = offer_slot;
	job->offer_serial = offer_serial;
	job->pid = getpid();
	job->version = m2 != NULL ? 2 : 1;
	if (m2 != NULL)
		job->requested_v2 = *m2;
	else
		job->requested = *m;
	wb_cleanup_register();
	SpinLockAcquire(&wb_shared->lock);
	if (!cluster_normal_stop_requested() && wb_shared->outbound_pid == 0
		&& wb_shared->outbound_revision != UINT64_MAX) {
		job->revision = ++wb_shared->outbound_revision;
		wb_shared->outbound_pid = MyProcPid;
		wb_shared->outbound_version = job->version;
		wb_shared->outbound_complete = false;
		if (m2 != NULL)
			wb_shared->outbound_v2 = *m2;
		else
			wb_shared->outbound = *m;
		acquired = true;
	}
	SpinLockRelease(&wb_shared->lock);
	if (!acquired) {
		pfree(job);
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	}
	wb_active = job;
	*out = job;
	cluster_lmon_wakeup();
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
wb_source_capacity_locked(void)
{
	return (wb_shared->inbound_state == WB_EMPTY
			|| (wb_shared->inbound_state == WB_REPLIED && !wb_shared->reply_pending))
		   && wb_shared->source_yielded_us == 0;
}

static bool
wb_source_capacity_available(void)
{
	bool available;

	SpinLockAcquire(&wb_shared->lock);
	available = wb_source_capacity_locked();
	SpinLockRelease(&wb_shared->lock);
	return available;
}

ClusterControlRootResult
cluster_pi_writeback_source_begin_v1(const ResourceXSourceDrainWork *work,
									 const ResourceXDecodedFrame *forward)
{
	WritebackSourceRequest request = { 0 };
	ResourceXApplyResult claimed;
	ResourceXWireReject reject;
	uint16 length;
	bool accepted = false, fresh = false;
	TimestampTz started = GetCurrentTimestamp();
	int32 procno = -1, pid = 0;
	if (work == NULL || forward == NULL || MyBackendType != B_LMS || wb_shared == NULL
		|| !cluster_enabled || !cluster_shared_config || !cluster_normal_stop_continuation_allowed()
		|| !cluster_wal_thread_current_v2_ref(&request.source)
		|| !cluster_wal_claim_v2_ref_valid(&request.source.claim) || request.source.timeline == 0
		|| request.source.claim.identity.origin_node_id != cluster_node_id
		|| request.source.claim.identity.origin_owner_incarnation
			   != cluster_qvotec_get_self_incarnation())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	request.work = *work;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, forward, request.forward,
										sizeof(request.forward), &length, &reject)
		|| length != sizeof(request.forward))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	claimed = cluster_pcm_lock_resource_x_source_coverage_claim_exact(work, forward, true, false);
	if (claimed == RESOURCE_X_APPLY_LOCAL_WAIT)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (claimed != RESOURCE_X_APPLY_APPLIED && claimed != RESOURCE_X_APPLY_DUPLICATE)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_version == WB_LOCAL_SOURCE
		&& (wb_shared->inbound_state == WB_QUEUED || wb_shared->inbound_state == WB_RUNNING)
		&& memcmp(&request, &wb_shared->source_request, sizeof(request)) == 0)
		accepted = true;
	else if (wb_source_capacity_locked() && wb_shared->inbound_revision != UINT64_MAX
			 && wb_local_advance_locked()) {
		wb_shared->source_request = request;
		wb_shared->source_started = started;
		wb_shared->source_wait_started_us = 0;
		wb_shared->source_wait_sample_us = 0;
		wb_shared->inbound_version = WB_LOCAL_SOURCE;
		wb_shared->inbound_revision++;
		wb_shared->inbound_state = WB_QUEUED;
		wb_shared->inbound_pid = 0;
		wb_shared->physical_started = wb_shared->reply_pending = false;
		accepted = fresh = true;
	}
	if (accepted) {
		procno = wb_shared->bgwriter_procno;
		pid = wb_shared->bgwriter_pid;
	}
	SpinLockRelease(&wb_shared->lock);
	if (!accepted) {
		if (claimed == RESOURCE_X_APPLY_APPLIED
			&& cluster_pcm_lock_resource_x_source_coverage_claim_exact(work, forward, false, false)
				   == RESOURCE_X_APPLY_APPLIED)
			cluster_pcm_lock_resource_x_source_coverage_wait_capacity(work,
																	  wb_source_capacity_available);
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	}
	if (ProcGlobal != NULL && procno >= 0 && (uint32)procno < ProcGlobal->allProcCount && pid > 0
		&& ProcGlobal->allProcs[procno].pid == pid)
		SetLatch(&ProcGlobal->allProcs[procno].procLatch);
	if (fresh && cluster_trace_tx_identity)
		elog(LOG,
			 "PGRAC_SOURCE_COVERAGE phase=PARK node=%d requester=%d sequence=" UINT64_FORMAT
			 " attempt=" UINT64_FORMAT " block=%u",
			 cluster_node_id, work->request.logical_assertion.requester_node,
			 work->request.assertion_sequence, work->attempt_generation,
			 work->request.logical_assertion.resource.blockNum);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_pi_writeback_begin_v1(const ClusterPageDataReceiptV1 *const *receipts, uint32 count,
							  const ClusterWalSourceRef *peer, ClusterPiWritebackJobV1 **out)
{
	ClusterPiWritebackMessageV1 m = { 0 };
	ClusterPiWritebackMessageV2 m2 = { 0 };
	bool version2;
	if (receipts == NULL || peer == NULL || out == NULL || *out != NULL || count == 0
		|| count > CLUSTER_PI_WRITEBACK_MAX || !wb_background() || wb_shared == NULL
		|| MyProcPid <= 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (wb_active != NULL)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = count;
	m.peer = *peer;
	m.epoch = cluster_epoch_get_current();
	for (uint32 i = 0; i < count; i++)
		if (!cluster_page_data_pi_fact_v1(receipts[i], &m.facts[i]))
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!pg_strong_random(&m.nonce, sizeof(m.nonce)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	version2 = cluster_shared_config
			   && (cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) != 0;
	if (version2) {
		m2.verb = m.verb;
		m2.count = m.count;
		m2.nonce = m.nonce;
		m2.epoch = m.epoch;
		m2.peer = m.peer;
		for (uint32 i = 0; i < count; i++) {
			m2.facts[i].kind = CLUSTER_PI_WRITEBACK_DATA_V2;
			m2.facts[i].proof.data = m.facts[i];
		}
		if (!wb_request_current_v2(&m2, true))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	} else if (!wb_current(&m, true))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return wb_enqueue(&m, version2 ? &m2 : NULL, out, 0, 0);
}

ClusterControlRootResult
cluster_pi_writeback_structural_begin_v2(const ClusterPageStructuralReceiptV2 *const *receipts,
										 uint32 count, const ClusterWalSourceRef *peer,
										 ClusterPiWritebackJobV1 **out)
{
	ClusterPiWritebackMessageV2 m = { 0 };
	if (receipts == NULL || peer == NULL || out == NULL || *out != NULL || count == 0
		|| count > CLUSTER_PI_WRITEBACK_MAX || !wb_background() || wb_shared == NULL
		|| MyProcPid <= 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (wb_active != NULL)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = count;
	m.peer = *peer;
	m.epoch = cluster_epoch_get_current();
	for (uint32 i = 0; i < count; i++)
		if (!cluster_page_structural_pi_fact_v2(receipts[i], peer->claim.identity.origin_node_id,
												&m.facts[i])
			|| m.facts[i].kind != CLUSTER_PI_WRITEBACK_STRUCTURAL_V2)
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!pg_strong_random(&m.nonce, sizeof(m.nonce)) || !wb_request_current_v2(&m, true))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return wb_enqueue(NULL, &m, out, 0, 0);
}

/* Resolve only the original origin's retained background obligation. The
 * iterator may skip a stale slot; that is not a match for this job. */
static bool
wb_offer_fact(uint32 slot, uint64 serial, int32 peer, ClusterPiWritebackFactV2 *out)
{
	uint32 cursor = slot;
	uint64 found = 0;
	ClusterPiWritebackFactV2 fact;

	if (slot == UINT32_MAX || serial == 0
		|| !cluster_ko_shared_structure_offer_next_v2(&cursor, peer, &found, &fact)
		|| cursor != slot + 1 || found != serial
		|| fact.kind != CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2)
		return false;
	*out = fact;
	return true;
}

ClusterControlRootResult
cluster_pi_writeback_structure_offer_begin_v2(uint32 slot, uint64 serial,
											  const ClusterWalSourceRef *peer,
											  ClusterPiWritebackJobV1 **out)
{
	ClusterPiWritebackMessageV2 m = { 0 };

	if (peer == NULL || out == NULL || *out != NULL || !wb_background() || wb_shared == NULL
		|| MyProcPid <= 0 || serial == 0 || slot == UINT32_MAX)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (wb_active != NULL)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = 1;
	m.peer = *peer;
	m.epoch = cluster_epoch_get_current();
	if (!wb_offer_fact(slot, serial, peer->claim.identity.origin_node_id, &m.facts[0])
		|| !pg_strong_random(&m.nonce, sizeof(m.nonce)) || !wb_request_current_v2(&m, true))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return wb_enqueue(NULL, &m, out, slot, serial);
}

static bool
wb_job_current(const ClusterPiWritebackJobV1 *job)
{
	if (cluster_normal_stop_requested())
		return false;
	if (job->version == 2) {
		ClusterPiWritebackFactV2 fact;
		if (!wb_request_current_v2(&job->requested_v2, true))
			return false;
		if (job->requested_v2.facts[0].kind != CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2)
			return true;
		return job->requested_v2.count == 1
			   && wb_offer_fact(job->offer_slot, job->offer_serial,
								job->requested_v2.peer.claim.identity.origin_node_id, &fact)
			   && memcmp(&fact, &job->requested_v2.facts[0], sizeof(fact)) == 0;
	}
	return job->version == 1 && wb_current(&job->requested, true);
}

ClusterControlRootResult
cluster_pi_writeback_poll_v1(ClusterPiWritebackJobV1 *job)
{
	union {
		ClusterPiWritebackMessageV1 v1;
		ClusterPiWritebackMessageV2 v2;
	} reply;
	bool owned, completed;
	if (job == NULL || job->pid != getpid() || job->owner != CurrentResourceOwner
		|| !wb_background() || wb_shared == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (job->stale || !wb_job_current(job)) {
		wb_cancel(job);
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (job->complete)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	SpinLockAcquire(&wb_shared->lock);
	owned = wb_shared->outbound_pid == MyProcPid && wb_shared->outbound_revision == job->revision
			&& wb_shared->outbound_version == job->version;
	completed = owned && wb_shared->outbound_complete;
	if (completed) {
		if (job->version == 2)
			reply.v2 = wb_shared->completed_v2;
		else
			reply.v1 = wb_shared->completed;
	}
	SpinLockRelease(&wb_shared->lock);
	if (!owned) {
		wb_cancel(job);
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (!completed)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	if (!(job->version == 2 ? cluster_pi_writeback_ack_matches_v2(&job->requested_v2, &reply.v2)
							: wb_reply_matches(&job->requested, &reply.v1))
		|| !wb_job_current(job)) {
		wb_cancel(job);
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (job->version == 2)
		job->accepted_v2 = reply.v2;
	else
		job->accepted = reply.v1;
	wb_cancel(job);
	job->complete = true;
	job->stale = false;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* poll has already verified the reply as an ordered subset of the request. */
static bool
wb_reply_contains_data(const ClusterPiWritebackJobV1 *job, const ClusterPiDataFactV1 *fact)
{
	if (job->version == 2) {
		for (uint32 i = 0; i < job->accepted_v2.count; i++)
			if (job->accepted_v2.facts[i].kind == CLUSTER_PI_WRITEBACK_DATA_V2
				&& memcmp(fact, &job->accepted_v2.facts[i].proof.data, sizeof(*fact)) == 0)
				return true;
	} else if (job->version == 1) {
		for (uint32 i = 0; i < job->accepted.count; i++)
			if (memcmp(fact, &job->accepted.facts[i], sizeof(*fact)) == 0)
				return true;
	}
	return false;
}

bool
cluster_pi_writeback_ack_read_v1(const ClusterPiWritebackJobV1 *job, uint32 index,
								 const ClusterPageDataReceiptV1 *receipt,
								 ClusterWalWriterToken *out)
{
	ClusterPiDataFactV1 fact;
	ClusterWalWriterToken peer = { 0 };

	if (job == NULL || out == NULL || job->pid != getpid() || job->owner != CurrentResourceOwner
		|| !wb_background() || !job->complete || job->stale
		|| !cluster_page_data_pi_fact_v1(receipt, &fact) || !wb_master_fact_cut(&fact))
		return false;
	if (job->version == 2) {
		if (index >= job->requested_v2.count
			|| job->requested_v2.facts[index].kind != CLUSTER_PI_WRITEBACK_DATA_V2
			|| !cluster_pi_writeback_ack_matches_v2(&job->requested_v2, &job->accepted_v2)
			|| !wb_job_current(job)
			|| memcmp(&fact, &job->requested_v2.facts[index].proof.data, sizeof(fact)) != 0)
			return false;
		peer.ref = job->accepted_v2.peer;
		peer.epoch = job->accepted_v2.epoch;
	} else if (job->version == 1) {
		if (index >= job->requested.count || !wb_reply_matches(&job->requested, &job->accepted)
			|| memcmp(&fact, &job->requested.facts[index], sizeof(fact)) != 0)
			return false;
		peer.ref = job->accepted.peer;
		peer.epoch = job->accepted.epoch;
	}
	if (!wb_reply_contains_data(job, &fact) || !cluster_pi_writeback_ack_current_v1(&fact, &peer))
		return false;
	*out = peer;
	return true;
}

bool
cluster_pi_writeback_structural_ack_current_v2(const ClusterPiWritebackFactV2 *fact,
											   const ClusterWalWriterToken *peer)
{
	ClusterPiWritebackMessageV2 m = { 0 };
	if (fact == NULL || peer == NULL || fact->kind != CLUSTER_PI_WRITEBACK_STRUCTURAL_V2
		|| peer->startup_first_lsn != InvalidXLogRecPtr)
		return false;
	/* Current identity query only; this cannot manufacture a completed job. */
	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = 1;
	m.nonce = 1;
	m.epoch = peer->epoch;
	m.peer = peer->ref;
	m.facts[0] = *fact;
	return wb_request_current_v2(&m, true);
}

bool
cluster_pi_writeback_structural_ack_read_v2(const ClusterPiWritebackJobV1 *job, uint32 index,
											const ClusterPageStructuralReceiptV2 *receipt,
											ClusterWalWriterToken *out)
{
	ClusterPiWritebackFactV2 fact;
	ClusterWalWriterToken peer = { 0 };
	bool found = false;
	if (job == NULL || out == NULL || job->pid != getpid() || job->owner != CurrentResourceOwner
		|| !wb_background() || job->version != 2 || !job->complete || job->stale
		|| index >= job->requested_v2.count
		|| job->requested_v2.facts[index].kind != CLUSTER_PI_WRITEBACK_STRUCTURAL_V2
		|| !cluster_pi_writeback_ack_matches_v2(&job->requested_v2, &job->accepted_v2)
		|| !wb_job_current(job)
		|| !cluster_page_structural_pi_fact_v2(
			receipt, job->accepted_v2.peer.claim.identity.origin_node_id, &fact)
		|| memcmp(&fact, &job->requested_v2.facts[index], sizeof(fact)) != 0)
		return false;
	for (uint32 i = 0; i < job->accepted_v2.count; i++)
		if (memcmp(&fact, &job->accepted_v2.facts[i], sizeof(fact)) == 0) {
			found = true;
			break;
		}
	if (!found)
		return false;
	peer.ref = job->accepted_v2.peer;
	peer.epoch = job->accepted_v2.epoch;
	if (!cluster_pi_writeback_structural_ack_current_v2(&fact, &peer))
		return false;
	*out = peer;
	return true;
}

/* A positive result transfers no local responsibility. The original KO owner
 * still owns its slot and must finish every local and remote page obligation. */
bool
cluster_pi_writeback_structure_offer_ack_v2(const ClusterPiWritebackJobV1 *job, uint32 slot,
											uint64 serial, ClusterWalWriterToken *out)
{
	ClusterWalWriterToken peer = { 0 };

	if (job == NULL || out == NULL || !wb_background() || job->pid != getpid()
		|| job->owner != CurrentResourceOwner || job->version != 2 || job->stale || !job->complete
		|| job->offer_slot != slot || job->offer_serial != serial || job->requested_v2.count != 1
		|| job->accepted_v2.count != 1
		|| job->requested_v2.facts[0].kind != CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2
		|| !cluster_pi_writeback_ack_matches_v2(&job->requested_v2, &job->accepted_v2)
		|| !wb_job_current(job))
		return false;
	peer.ref = job->accepted_v2.peer;
	peer.epoch = job->accepted_v2.epoch;
	*out = peer;
	return true;
}

void
cluster_pi_writeback_release_v1(ClusterPiWritebackJobV1 **job)
{
	if (job == NULL || *job == NULL || (*job)->pid != getpid())
		return;
	wb_cancel(*job);
	explicit_bzero(*job, sizeof(**job));
	pfree(*job);
	*job = NULL;
}

bool
cluster_pi_writeback_notice_read_v1(const ClusterPiWritebackNoticeV1 *notice, uint32 index,
									ClusterPiDataFactV1 *out)
{
	if (notice == NULL || notice != wb_notice || out == NULL || notice->pid != getpid()
		|| notice->owner != CurrentResourceOwner || MyBackendType != B_BG_WRITER
		|| !wb_background())
		return false;
	if (notice->version == 2) {
		bool live;
		if (wb_shared == NULL || index >= notice->request_v2.count
			|| notice->request_v2.facts[index].kind != CLUSTER_PI_WRITEBACK_DATA_V2
			|| !wb_request_current_v2(&notice->request_v2, false))
			return false;
		SpinLockAcquire(&wb_shared->lock);
		live = wb_shared->inbound_version == 2 && wb_shared->inbound_state == WB_RUNNING
			   && wb_shared->inbound_pid == MyProcPid
			   && wb_shared->inbound_revision == notice->revision;
		SpinLockRelease(&wb_shared->lock);
		if (!live)
			return false;
		*out = notice->request_v2.facts[index].proof.data;
		return true;
	}
	if (notice->version != 1 || index >= notice->request.count
		|| !wb_current(&notice->request, false))
		return false;
	*out = notice->request.facts[index];
	return true;
}

static bool
wb_structural_notice_read_v2(const ClusterPiWritebackNoticeV1 *notice, uint32 index,
							 uint64 *revision, ClusterPiWritebackFactV2 *out, uint32 kind)
{
	bool live;
	if (notice == NULL || notice != wb_notice || out == NULL || revision == NULL
		|| wb_shared == NULL || notice->pid != getpid() || notice->owner != CurrentResourceOwner
		|| MyBackendType != B_BG_WRITER || !wb_background() || notice->revision == 0
		|| notice->revision == UINT64_MAX || notice->version != 2
		|| index >= notice->request_v2.count || !wb_request_current_v2(&notice->request_v2, false)
		|| notice->request_v2.facts[index].kind != kind)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	live = wb_shared->inbound_version == 2 && wb_shared->inbound_state == WB_RUNNING
		   && wb_shared->inbound_pid == MyProcPid
		   && wb_shared->inbound_revision == notice->revision;
	SpinLockRelease(&wb_shared->lock);
	if (!live)
		return false;
	*revision = notice->revision;
	*out = notice->request_v2.facts[index];
	return true;
}

bool
cluster_pi_writeback_structural_notice_read_v2(const ClusterPiWritebackNoticeV1 *notice,
											   uint32 index, uint64 *revision,
											   ClusterPiWritebackFactV2 *out)
{
	return wb_structural_notice_read_v2(notice, index, revision, out,
										CLUSTER_PI_WRITEBACK_STRUCTURAL_V2);
}

bool
cluster_pi_writeback_structure_offer_read_v2(const ClusterPiWritebackNoticeV1 *notice, uint32 index,
											 uint64 *revision, ClusterPiWritebackFactV2 *out)
{
	return wb_structural_notice_read_v2(notice, index, revision, out,
										CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2);
}

static bool
wb_has_structural_fact(const ClusterPiWritebackMessageV2 *request)
{
	for (uint32 i = 0; i < request->count; i++)
		if (request->facts[i].kind != CLUSTER_PI_WRITEBACK_DATA_V2)
			return true;
	return false;
}

static bool
wb_sample_member_floors(uint64 epoch, uint64 generation, WritebackMemberFloors *floors)
{
	ClusterFormationSnapshotV1 snapshot;

	if (!cluster_membership_cut_generation_current(generation)
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &snapshot)
		|| snapshot.local_epoch != epoch || snapshot.prebump_sync_active
		|| snapshot.self_join_failed || snapshot.reserved[0] || snapshot.reserved[1]
		|| !cluster_membership_cut_generation_current(generation))
		return false;
	for (int n = 0; n < CLUSTER_MAX_NODES; n++) {
		uint8 state = snapshot.membership.membership_state[n];
		uint64 boot = snapshot.membership.last_admitted_incarnation[n];

		if (snapshot.pending_join_bitmap[n / 8] || state == CLUSTER_MEMBER_JOINING
			|| state > CLUSTER_MEMBER_REMOVED || boot == UINT64_MAX
			|| (state == CLUSTER_MEMBER_MEMBER && !boot))
			return false;
		floors->boot[n] = boot;
	}
	floors->generation = generation;
	return true;
}

/* LMON alone receives and rechecks these bytes. The sender retains its
 * ordinary transport debt until the physical owner accepts its notice. */
static ClusterICEnvelope wb_waiting_peer;
static uint8 wb_waiting_payload[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
static bool wb_replaying_peer;
static int32 wb_checked_lmon_pid;

static bool
wb_park_peer_locked(const ClusterICEnvelope *env, const void *payload)
{
	uint64 now;

	if (wb_shared->inbound_version != WB_LOCAL_SOURCE
		|| (wb_shared->inbound_state != WB_RUNNING && wb_shared->inbound_state != WB_QUEUED)
		|| wb_waiting_peer.payload_length || env->payload_length > sizeof(wb_waiting_payload)
		|| cluster_normal_stop_requested())
		return false;
	wb_waiting_peer = *env;
	memcpy(wb_waiting_payload, payload, env->payload_length);
	/* Keep the existing physical-priority timestamp until admission or withdrawal. */
	now = cluster_storage_quorum_now_us();
	wb_shared->source_yielded_us = now ? now : 1;
	return true;
}

static void
wb_resume_peer_offer(void)
{
	bool ready, released = false;

	/* Only LMON registers offers. After its startup orphan check, the
	 * ordinary idle tick need not acquire the physical queue spinlock. */
	if (!wb_waiting_peer.payload_length && wb_checked_lmon_pid == MyProcPid)
		return;
	wb_checked_lmon_pid = MyProcPid;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->source_yielded_us
		&& (!wb_waiting_peer.payload_length || cluster_normal_stop_requested())) {
		/* A restarted LMON has no private bytes. The sender can replay. */
		wb_shared->source_yielded_us = 0;
		wb_waiting_peer.payload_length = 0;
		released = true;
	}
	ready = wb_waiting_peer.payload_length
			&& (wb_shared->inbound_state == WB_EMPTY
				|| (wb_shared->inbound_state == WB_REPLIED && !wb_shared->reply_pending));
	SpinLockRelease(&wb_shared->lock);
	if (ready) {
		wb_replaying_peer = true;
		PG_TRY();
		{
			cluster_pi_writeback_ingress_v1(&wb_waiting_peer, wb_waiting_payload);
		}
		PG_FINALLY();
		{
			wb_replaying_peer = false;
			wb_waiting_peer.payload_length = 0;
			SpinLockAcquire(&wb_shared->lock);
			if (wb_shared->source_yielded_us) {
				/* Current epoch/owner checks may have refused this offer. */
				wb_shared->source_yielded_us = 0;
				released = true;
			}
			SpinLockRelease(&wb_shared->lock);
			if (released)
				cluster_pcm_lock_resource_x_source_drain_content_released();
		}
		PG_END_TRY();
	} else if (released)
		cluster_pcm_lock_resource_x_source_drain_content_released();
}

/* Relation offers reach the original KO owner before an ownership ACK is
 * possible. They never use a page receipt as a substitute for that owner. */
static void
wb_ingress_v2(const ClusterICEnvelope *env, const void *payload)
{
	ClusterPiWritebackMessageV2 m;
	WritebackMemberFloors floors;
	uint64 generation;
	bool structural, wake_checkpointer = false;
	int32 procno = -1, pid = 0;
	if (!cluster_pi_writeback_decode_v2(payload, env->payload_length, &m) || env->epoch != m.epoch)
		return;
	if (m.verb == CLUSTER_PI_WRITEBACK_ACK) {
		ClusterPiWritebackMessageV2 request;
		uint64 revision = 0;
		/* Authenticate against the original owner outside the shared lock.
		 * In particular, an empty/partial ACK has no independent request cut. */
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->outbound_pid != 0 && wb_shared->outbound_version == 2
			&& !wb_shared->outbound_complete) {
			request = wb_shared->outbound_v2;
			revision = wb_shared->outbound_revision;
			pid = wb_shared->outbound_pid;
		}
		SpinLockRelease(&wb_shared->lock);
		if (pid == 0 || env->source_node_id != (uint32)request.peer.claim.identity.origin_node_id
			|| !cluster_pi_writeback_ack_matches_v2(&request, &m)
			|| !wb_request_current_v2(&request, true))
			return;
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->outbound_pid == pid && wb_shared->outbound_version == 2
			&& wb_shared->outbound_revision == revision && !wb_shared->outbound_complete) {
			wb_shared->completed_v2 = m;
			wb_shared->outbound_complete = true;
			wake_checkpointer = wb_shared->checkpointer_pid == pid;
		}
		SpinLockRelease(&wb_shared->lock);
		if (wake_checkpointer && ProcGlobal != NULL && ProcGlobal->checkpointerLatch != NULL)
			SetLatch(ProcGlobal->checkpointerLatch);
		return;
	}
	structural = wb_has_structural_fact(&m);
	generation = structural ? cluster_membership_cut_generation() : 0;
	if (m.verb != CLUSTER_PI_WRITEBACK_NOTIFY
		|| env->source_node_id
			   != (uint32)(m.facts[0].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2
							   ? m.facts[0].proof.structural.ko.origin_node
							   : wb_master(wb_v2_page(&m.facts[0])))
		|| !wb_request_current_v2(&m, false)
		|| (structural && !wb_sample_member_floors(m.epoch, generation, &floors)))
		return;
	SpinLockAcquire(&wb_shared->lock);
	if ((wb_shared->inbound_state == WB_EMPTY
		 || (wb_shared->inbound_state == WB_REPLIED && !wb_shared->reply_pending))
		&& (!wb_shared->source_yielded_us || wb_replaying_peer)
		&& (!cluster_normal_stop_requested()
			|| (wb_shared->inbound_state == WB_REPLIED && wb_shared->inbound_version == 2
				&& memcmp(&m, &wb_shared->inbound_v2, sizeof(m)) == 0))
		&& wb_shared->inbound_revision != UINT64_MAX && wb_local_advance_locked()) {
		if (wb_shared->inbound_state != WB_REPLIED || wb_shared->inbound_version != 2
			|| memcmp(&m, &wb_shared->inbound_v2, sizeof(m)) != 0) {
			wb_shared->inbound_v2 = m;
			if (structural)
				wb_shared->inbound_floors = floors;
			wb_shared->inbound_version = 2;
			wb_shared->source_yielded_us = 0;
			wb_shared->inbound_revision++;
			wb_shared->inbound_state = WB_QUEUED;
			wb_shared->reply_pending = false;
			wb_shared->physical_started = false;
		} else
			wb_shared->reply_pending = true;
		procno = wb_shared->bgwriter_procno;
		pid = wb_shared->bgwriter_pid;
	} else if (wb_park_peer_locked(env, payload)) {
		procno = wb_shared->bgwriter_procno;
		pid = wb_shared->bgwriter_pid;
	}
	SpinLockRelease(&wb_shared->lock);
	if (ProcGlobal != NULL && procno >= 0 && (uint32)procno < ProcGlobal->allProcCount && pid > 0
		&& ProcGlobal->allProcs[procno].pid == pid)
		SetLatch(&ProcGlobal->allProcs[procno].procLatch);
}

void
cluster_pi_writeback_ingress_v1(const ClusterICEnvelope *env, const void *payload)
{
	ClusterPiWritebackMessageV1 m;
	bool wake_checkpointer = false;
	int32 procno = -1, pid = 0;
	if (MyBackendType != B_LMON || wb_shared == NULL || env == NULL
		|| env->msg_type != PGRAC_IC_MSG_PI_WRITEBACK || !cluster_normal_stop_continuation_allowed()
		|| env->dest_node_id != (uint32)cluster_node_id)
		return;
	if (cluster_shared_config
		&& (cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) != 0) {
		wb_ingress_v2(env, payload);
		return;
	}
	if (!cluster_pi_writeback_decode_v1(payload, env->payload_length, &m) || env->epoch != m.epoch)
		return;
	if (m.verb == CLUSTER_PI_WRITEBACK_NOTIFY) {
		if (env->source_node_id != (uint32)wb_master(&m.facts[0]) || !wb_current(&m, false))
			return;
		SpinLockAcquire(&wb_shared->lock);
		if ((wb_shared->inbound_state == WB_EMPTY
			 || (wb_shared->inbound_state == WB_REPLIED && !wb_shared->reply_pending))
			&& (!wb_shared->source_yielded_us || wb_replaying_peer)
			&& (!cluster_normal_stop_requested()
				|| (wb_shared->inbound_state == WB_REPLIED && wb_shared->inbound_version == 1
					&& wb_same_request(&m, &wb_shared->inbound)))
			&& wb_shared->inbound_revision != UINT64_MAX && wb_local_advance_locked()) {
			if (wb_shared->inbound_state != WB_REPLIED || wb_shared->inbound_version != 1
				|| !wb_same_request(&m, &wb_shared->inbound)) {
				wb_shared->inbound = m;
				wb_shared->inbound_version = 1;
				wb_shared->source_yielded_us = 0;
				wb_shared->inbound_revision++;
				wb_shared->inbound_state = WB_QUEUED;
				wb_shared->reply_pending = false;
				wb_shared->physical_started = false;
			} else
				wb_shared->reply_pending = true;
			procno = wb_shared->bgwriter_procno;
			pid = wb_shared->bgwriter_pid;
		} else if (wb_park_peer_locked(env, payload)) {
			procno = wb_shared->bgwriter_procno;
			pid = wb_shared->bgwriter_pid;
		}
		SpinLockRelease(&wb_shared->lock);
		if (ProcGlobal != NULL && procno >= 0 && (uint32)procno < ProcGlobal->allProcCount
			&& pid > 0 && ProcGlobal->allProcs[procno].pid == pid)
			SetLatch(&ProcGlobal->allProcs[procno].procLatch);
		return;
	}
	if (env->source_node_id != (uint32)m.peer.claim.identity.origin_node_id
		|| !wb_current(&m, true))
		return;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->outbound_pid != 0 && wb_shared->outbound_version == 1
		&& !wb_shared->outbound_complete && wb_reply_matches(&wb_shared->outbound, &m)) {
		wake_checkpointer = wb_shared->checkpointer_pid == wb_shared->outbound_pid;
		wb_shared->completed = m;
		wb_shared->outbound_complete = true;
	}
	SpinLockRelease(&wb_shared->lock);
	if (wake_checkpointer && ProcGlobal != NULL && ProcGlobal->checkpointerLatch != NULL)
		SetLatch(ProcGlobal->checkpointerLatch);
}

static bool
wb_plan_sources(const ClusterThreadRecoveryFabricPlanV1 *fabric, ClusterWalSourceRef *sources,
				uint32 *count)
{
	const RfPageOnlinePlanV1 *page = cluster_thread_recovery_fabric_page_plan_v1(fabric);
	*count = cluster_thread_recovery_fabric_participant_count_v1(fabric);
	if (page == NULL || *count == 0 || *count > CLUSTER_WAL_INPUTS_MAX)
		return false;
	for (uint32 i = 0; i < *count; i++)
		if (!rf_page_online_plan_source_v1(page, i, &sources[i]))
			return false;
	return true;
}

/* DATA uses only the authenticated retained-source identities. No record
 * census, live WAL endpoint or PAGE replay plan is needed to compare SCNs. */
static bool
wb_input_sources(ClusterWalInputsV1 *inputs, ClusterWalSourceRef *sources, uint32 *count)
{
	*count = cluster_wal_inputs_count_v1(inputs);
	if (*count == 0 || *count > CLUSTER_WAL_INPUTS_MAX)
		return false;
	for (uint32 i = 0; i < *count; i++) {
		const ClusterWalInputV1 *item = cluster_wal_inputs_at_v1(inputs, i);

		if (item == NULL)
			return false;
		sources[i] = item->source;
	}
	return true;
}

static void
wb_server_finish(const void *reply)
{
	uint64 revision = wb_notice->revision;
	uint32 version = wb_notice->version;
	bool released = false;

	/* Only a remote notice may retire through the reply channel. */
	if (version != 1 && version != 2)
		return;
	cluster_thread_recovery_fabric_plan_destroy_v1(&wb_notice->plan);
	cluster_wal_inputs_release_v1(&wb_notice->inputs);
	pfree(wb_notice);
	wb_notice = NULL;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_state == WB_RUNNING && wb_shared->inbound_pid == MyProcPid
		&& wb_shared->inbound_revision == revision && wb_shared->inbound_version == version) {
		if (reply != NULL) {
			if (version == 2)
				wb_shared->reply_v2 = *(const ClusterPiWritebackMessageV2 *)reply;
			else
				wb_shared->reply = *(const ClusterPiWritebackMessageV1 *)reply;
		}
		wb_shared->inbound_state = reply != NULL				 ? WB_REPLIED
								   : wb_shared->physical_started ? WB_QUEUED
																 : WB_EMPTY;
		wb_shared->inbound_pid = 0;
		wb_shared->reply_pending = reply != NULL;
		released = wb_shared->inbound_state == WB_EMPTY;
	}
	SpinLockRelease(&wb_shared->lock);
	if (released)
		cluster_pcm_lock_resource_x_source_drain_content_released();
	cluster_lmon_wakeup();
}

static bool
wb_notice_current(void)
{
	return wb_notice != NULL && wb_notice->pid == getpid()
		   && cluster_normal_stop_continuation_allowed() && wb_notice->owner == CurrentResourceOwner
		   && (wb_notice->version == 2
				   ? wb_request_current_v2(&wb_notice->request_v2, false)
				   : wb_notice->version == 1 && wb_current(&wb_notice->request, false));
}

bool
cluster_pi_writeback_retained_read_current_v1(const ClusterWalSourceRef *source)
{
	const ClusterWalSourceRef *peer;
	bool current;

	if (source == NULL || wb_shared == NULL || MyBackendType != B_BG_WRITER || !wb_background()
		|| !wb_notice_current() || !cluster_wal_claim_v2_ref_valid(&source->claim)
		|| source->timeline == 0)
		return false;
	peer = wb_notice->version == 2 ? &wb_notice->request_v2.peer : &wb_notice->request.peer;
	if (source->claim.identity.system_identifier != peer->claim.identity.system_identifier
		|| memcmp(source->claim.identity.storage_uuid, peer->claim.identity.storage_uuid, 16) != 0
		|| source->claim.database_incarnation != peer->claim.database_incarnation)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	current = wb_shared->inbound_state == WB_RUNNING && wb_shared->inbound_pid == MyProcPid
			  && wb_shared->inbound_version == wb_notice->version
			  && wb_shared->inbound_revision == wb_notice->revision
			  && (!cluster_normal_stop_requested() || wb_shared->physical_started);
	SpinLockRelease(&wb_shared->lock);
	return current;
}

static bool
wb_reply_current_v2(const ClusterPiWritebackMessageV2 *request,
					const ClusterPiWritebackMessageV2 *reply)
{
	ClusterWalSourceRef local;
	return wb_request_current_v2(request, false)
		   && cluster_pi_writeback_ack_matches_v2(request, reply)
		   && cluster_wal_thread_current_v2_ref(&local) && wb_source_covered(&local, &reply->peer);
}

static void
wb_accept_structure_offers(void)
{
	ClusterPiWritebackMessageV2 reply = wb_notice->request_v2;
	reply.verb = CLUSTER_PI_WRITEBACK_ACK;
	reply.count = 0;
	for (uint32 i = 0; i < wb_notice->request_v2.count; i++) {
		const ClusterPiWritebackFactV2 *fact = &wb_notice->request_v2.facts[i];
		if (cluster_ko_shared_structure_accept_v2(wb_notice, i))
			reply.facts[reply.count++] = *fact;
		else {
			BufferTag tag;
			const ClusterPiStructuralFactV2 *s = &fact->proof.structural;
			InitBufferTag(&tag, &s->terminal.binding.identity.locator, SPACE_FORKNUM, 0);
			wb_rejected(CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER, &tag, s->ko.origin_node, reply.epoch,
						reply.peer.claim.identity.origin_owner_incarnation);
		}
	}
	/* The origin keeps every unacknowledged result. Accepted KO slots are
	 * independent of this notice even if this last check rejects the reply. */
	wb_server_finish(wb_reply_current_v2(&wb_notice->request_v2, &reply) ? &reply : NULL);
}

static bool
wb_source_tick(void)
{
	WritebackSourceRequest request;
	uint64 revision, records = 0;
	TimestampTz started, now;
	bool restart = false;
	bool queued, claimed = false;
	bool peer_waiting;
	ClusterControlRootResult cut_result;
	uint64 last_sample;
	uint64 tick_us = cluster_storage_quorum_now_us();
	bool trace_defer, trace_coverage;
	const char *branch, *coverage_failure = NULL;
	int result;
	ResourceXApplyResult applied;
	ResourceXDecodedFrame current, forward;
	ResourceXWireReject reject;
	RfPageProofDetailV1 detail = RF_PAGE_PROOF_DETAIL_OK;
	bool invalid_space_ancestor = false;
	ClusterPcmSourceCoverage coverage = { .invalid_space_ancestor = &invalid_space_ancestor };

	SpinLockAcquire(&wb_shared->lock);
	peer_waiting = wb_shared->source_yielded_us != 0;
	if (wb_shared->inbound_version != WB_LOCAL_SOURCE
		|| (wb_shared->inbound_state != WB_QUEUED && wb_shared->inbound_state != WB_RUNNING)) {
		SpinLockRelease(&wb_shared->lock);
		return false;
	}
	request = wb_shared->source_request;
	started = wb_shared->source_started;
	revision = wb_shared->inbound_revision;
	wb_seen_offer_revision = peer_waiting ? revision : 0;
	last_sample = wb_shared->source_wait_sample_us;
	trace_defer = cluster_trace_tx_identity && wb_shared->source_deferred_revision != revision;
	trace_coverage = cluster_trace_tx_identity && wb_shared->source_failure_revision != revision;
	queued = wb_shared->inbound_state == WB_QUEUED && wb_shared->inbound_pid == 0;
	SpinLockRelease(&wb_shared->lock);
	if (queued && wb_notice == NULL) {
		ClusterPiWritebackNoticeV1 *notice = palloc0(sizeof(*notice));
		notice->owner = CurrentResourceOwner;
		notice->pid = getpid();
		notice->revision = revision;
		notice->version = WB_LOCAL_SOURCE;
		notice->source_request = request;
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_state == WB_QUEUED && wb_shared->inbound_pid == 0
			&& wb_shared->inbound_version == WB_LOCAL_SOURCE
			&& wb_shared->inbound_revision == revision) {
			wb_notice = notice;
			wb_shared->inbound_state = WB_RUNNING;
			wb_shared->inbound_pid = MyProcPid;
			claimed = true;
		}
		SpinLockRelease(&wb_shared->lock);
		if (!claimed)
			pfree(notice);
	}
	if (wb_notice == NULL || wb_notice->version != WB_LOCAL_SOURCE
		|| wb_notice->revision != revision || wb_notice->pid != getpid()
		|| wb_notice->owner != CurrentResourceOwner) {
		branch = "notice_owner";
		result = 0;
		goto deferred;
	}
	if (!cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, request.forward,
										sizeof(request.forward), &forward, &reject)) {
		branch = "forward_decode";
		result = (int)reject;
		goto deferred;
	}
	applied = cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&request.work, &current);
	if (applied != RESOURCE_X_APPLY_APPLIED || memcmp(&forward, &current, sizeof(current)) != 0)
		goto cancel;
	cut_result = cluster_wal_inputs_waiting_cut_v1(wb_notice->inputs, true);
	if (cut_result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
		return true;
	if (peer_waiting && last_sample != 0 && cut_result == CLUSTER_CONTROL_ROOT_ABSENT) {
		/* A fresh source gets a proof step. A named WAL cut finishes on
		 * its independent channel before a competing physical offer can
		 * take the slot. Only an unqualified wait yields its attempt. */
		branch = "source_yield";
		applied = cluster_pcm_lock_resource_x_source_coverage_claim_exact(&request.work, &forward,
																		  false, false);
		if (applied == RESOURCE_X_APPLY_APPLIED)
			applied = cluster_pcm_lock_resource_x_source_drain_complete_exact(
				&request.work, RESOURCE_X_APPLY_LOCAL_WAIT);
		if (applied != RESOURCE_X_APPLY_APPLIED) {
			result = (int)applied;
			goto deferred;
		}
		goto done;
	}
	if (wb_notice->inputs == NULL) {
		branch = "inputs_begin";
		result = cluster_wal_inputs_begin_v1(request.source.claim.identity.storage_uuid,
											 request.source.claim.identity.system_identifier,
											 &wb_notice->inputs);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
			|| result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
			goto deferred;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto retry;
	}
	branch = "inputs_resume";
	result = cluster_wal_inputs_resume_v1(wb_notice->inputs);
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		goto wait;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto retry;
	if (wb_notice->plan == NULL) {
		branch = "contributions";
		result = cluster_wal_inputs_contributions_v1(wb_notice->inputs, true, &wb_notice->plan,
													 &records, &detail);
		wb_plan_rejected(result, detail, &request.work.request.logical_assertion.resource,
						 request.work.master_node, request.work.request.resource_formation,
						 request.source.claim.identity.origin_owner_incarnation);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			goto wait;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto retry;
	}
	branch = "inputs_revalidate";
	result = cluster_wal_inputs_revalidate_v1(wb_notice->inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto retry;
	coverage.fabric = wb_notice->plan;
	coverage.page = cluster_thread_recovery_fabric_page_plan_v1(wb_notice->plan);
	coverage.space_failure = cluster_page_space_holder_failure_v1;
	if (coverage.page == NULL) {
		branch = "page_plan";
		goto retry;
	}
	branch = "source_capture";
	applied = cluster_gcs_block_resource_x_source_coverage_capture(
		&request.work, &forward, &coverage, trace_coverage ? &coverage_failure : NULL);
	result = (int)applied;
	if (applied == RESOURCE_X_APPLY_REOBSERVE) {
		/* Drop this obsolete proof, then rearm the exact FORWARD for LMS.
		 * A newer attempt already owns its own admission and notification. */
		branch = "source_reobserve";
		applied = cluster_pcm_lock_resource_x_source_coverage_claim_exact(&request.work, &forward,
																		  false, false);
		if (applied == RESOURCE_X_APPLY_APPLIED)
			applied = cluster_pcm_lock_resource_x_source_drain_complete_exact(
				&request.work, RESOURCE_X_APPLY_REOBSERVE);
		if (applied == RESOURCE_X_APPLY_APPLIED || applied == RESOURCE_X_APPLY_STALE
			|| applied == RESOURCE_X_APPLY_NOT_FOUND)
			goto done;
		result = (int)applied;
		goto retry;
	}
	if (applied == RESOURCE_X_APPLY_RECOVERY_BLOCKED && invalid_space_ancestor)
		goto cancel;
	if (applied == RESOURCE_X_APPLY_BAD_STATE || applied == RESOURCE_X_APPLY_LOCAL_WAIT)
		goto retry;
	if (applied == RESOURCE_X_APPLY_STALE || applied == RESOURCE_X_APPLY_NOT_FOUND)
		goto cancel;
	if (applied != RESOURCE_X_APPLY_APPLIED && applied != RESOURCE_X_APPLY_DUPLICATE)
		goto retry;
	/* The pair now owns native completion. Release only the original job's
	 * odd attempt; LMS finishes the exact reservation on its normal drain. */
	(void)cluster_pcm_lock_resource_x_source_drain_complete_exact(&request.work,
																  RESOURCE_X_APPLY_BAD_STATE);
	goto done;
wait:
	if (wb_notice->inputs == NULL)
		goto deferred;
	{
		ClusterControlRootResult suspended = cluster_wal_inputs_suspend_v1(wb_notice->inputs);
		if (suspended == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto deferred;
		branch = "inputs_suspend";
		result = (int)suspended;
	}
retry:
	restart = true;
	goto done;
cancel:
	/* Only the exact local service is withdrawn. Its old PI body and both
	 * WAL scopes remain owned; a late/next-generation result cannot match. */
	(void)cluster_pcm_lock_resource_x_source_coverage_claim_exact(&request.work, &forward, false,
																  true);
done:
	cluster_thread_recovery_fabric_plan_destroy_v1(&wb_notice->plan);
	cluster_wal_inputs_release_v1(&wb_notice->inputs);
	pfree(wb_notice);
	wb_notice = NULL;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_version == WB_LOCAL_SOURCE && wb_shared->inbound_revision == revision
		&& wb_shared->inbound_pid == MyProcPid) {
		wb_shared->inbound_state = restart ? WB_QUEUED : WB_EMPTY;
		wb_shared->inbound_pid = 0;
		if (!restart)
			memset(&wb_shared->source_request, 0, sizeof(wb_shared->source_request));
	}
	peer_waiting = wb_shared->source_yielded_us != 0;
	SpinLockRelease(&wb_shared->lock);
	if (restart)
		goto deferred;
	cluster_pcm_lock_resource_x_source_drain_content_released();
	if (peer_waiting)
		cluster_lmon_wakeup();
	if (cluster_trace_tx_identity) {
		now = GetCurrentTimestamp();
		elog(LOG,
			 "PGRAC_SOURCE_COVERAGE phase=END node=%d requester=%d sequence=" UINT64_FORMAT
			 " attempt=" UINT64_FORMAT " result=%d plan_us=" INT64_FORMAT " coverage=%s",
			 cluster_node_id, request.work.request.logical_assertion.requester_node,
			 request.work.request.assertion_sequence, request.work.attempt_generation, (int)applied,
			 now >= started ? now - started : (int64)-1,
			 coverage_failure != NULL ? coverage_failure : "none");
	}
	return true;

deferred:
	/* Record the first proof attempt before yielding to a registered peer. */
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_version == WB_LOCAL_SOURCE && wb_shared->inbound_revision == revision
		&& ((wb_shared->inbound_state == WB_RUNNING && wb_shared->inbound_pid == MyProcPid)
			|| (restart && wb_shared->inbound_state == WB_QUEUED))) {
		if (wb_shared->source_wait_started_us == 0)
			wb_shared->source_wait_started_us = tick_us;
		wb_shared->source_wait_sample_us = tick_us ? tick_us : 1;
		if (!last_sample && wb_shared->source_yielded_us)
			wb_seen_offer_revision = 0; /* Recheck a peer after the first proof step. */
	}
	SpinLockRelease(&wb_shared->lock);
	/* A transient first wait must not mask a later image comparison failure.
	 * These marks survive a requeue or bgwriter replacement, without changing
	 * the parked request, local_revision or its RUNNING/QUEUED state. */
	if (trace_defer || (trace_coverage && coverage_failure != NULL)) {
		const BufferTag *tag = &request.work.request.logical_assertion.resource;
		bool log = false;

		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_version == WB_LOCAL_SOURCE && wb_shared->inbound_revision == revision
			&& (wb_shared->inbound_state == WB_RUNNING || wb_shared->inbound_state == WB_QUEUED)) {
			if (wb_shared->source_deferred_revision != revision) {
				wb_shared->source_deferred_revision = revision;
				log = true;
			}
			if (coverage_failure != NULL && wb_shared->source_failure_revision != revision) {
				wb_shared->source_failure_revision = revision;
				log = true;
			}
		}
		SpinLockRelease(&wb_shared->lock);
		if (log)
			elog(
				LOG,
				"PGRAC_SOURCE_COVERAGE phase=DEFER node=%d revision=" UINT64_FORMAT
				" requester=%d sequence=" UINT64_FORMAT " attempt=" UINT64_FORMAT
				" resource=%u/%u/%u/%u/%u action=%s branch=%s result=%d plan_detail=%d coverage=%s",
				cluster_node_id, revision, request.work.request.logical_assertion.requester_node,
				request.work.request.assertion_sequence, request.work.attempt_generation,
				tag->spcOid, tag->dbOid, tag->relNumber, tag->forkNum, tag->blockNum,
				restart ? "REQUEUE" : "WAIT", branch, result, (int)detail,
				coverage_failure != NULL ? coverage_failure : "none");
	}
	return true;
}

static bool wb_process_remote_notice(void);

/* Confirm before sleeping after nested WALR/CF release waits, which may
 * consume MyLatch. An already observed peer cannot spin a pending cut. */
bool
cluster_pi_writeback_bgwriter_needs_wakeup_v1(void)
{
	bool runnable;

	if (wb_shared == NULL || !cluster_enabled || !cluster_shared_config
		|| MyBackendType != B_BG_WRITER || !cluster_normal_stop_continuation_allowed())
		return false;
	if (wb_notice != NULL && wb_notice->version == WB_LOCAL_SOURCE) {
		ClusterControlRootResult cut = cluster_wal_inputs_waiting_cut_v1(wb_notice->inputs, false);

		if (cut != CLUSTER_CONTROL_ROOT_ABSENT && cut != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			return true;
	}
	SpinLockAcquire(&wb_shared->lock);
	runnable
		= (wb_shared->inbound_state == WB_QUEUED
		   && wb_shared->inbound_revision != wb_seen_queue_revision)
		  || (wb_shared->inbound_version == WB_LOCAL_SOURCE && wb_shared->source_yielded_us
			  && (wb_shared->inbound_state == WB_QUEUED || wb_shared->inbound_state == WB_RUNNING)
			  && wb_shared->inbound_revision != wb_seen_offer_revision)
		  || (cluster_normal_stop_requested() && !wb_shared->bgwriter_flush_quiesced);
	SpinLockRelease(&wb_shared->lock);
	return runnable;
}

bool
cluster_pi_writeback_bgwriter_tick_v1(void)
{
	ClusterPiWritebackMessageV1 request;
	ClusterPiWritebackMessageV2 request_v2;
	uint64 revision;
	uint32 version;
	bool queued;
	cluster_pi_writeback_bgwriter_quiesced_v1();
	if (MyBackendType != B_BG_WRITER || wb_shared == NULL || !wb_background() || !cluster_enabled
		|| !cluster_shared_config || !cluster_normal_stop_continuation_allowed())
		return false;
	wb_cleanup_register();
	SpinLockAcquire(&wb_shared->lock);
	wb_seen_queue_revision = wb_shared->inbound_revision;
	if (MyProc != NULL) {
		wb_shared->bgwriter_procno = MyProc->pgprocno;
		wb_shared->bgwriter_pid = MyProcPid;
	}
	SpinLockRelease(&wb_shared->lock);
	if (wb_source_tick())
		return true;
	if (cluster_normal_stop_requested()) {
		bool cancel_unstarted = false, released_slot = false;
		SpinLockAcquire(&wb_shared->lock);
		if ((wb_shared->inbound_version == 1 || wb_shared->inbound_version == 2)
			&& wb_shared->inbound_state == WB_QUEUED && wb_shared->inbound_pid == 0
			&& !wb_shared->physical_started && !wb_shared->reply_pending) {
			wb_shared->inbound_state = WB_EMPTY;
			released_slot = true;
			cancel_unstarted = true;
		} else if (wb_notice != NULL && (wb_notice->version == 1 || wb_notice->version == 2)
				   && wb_shared->inbound_state == WB_RUNNING && wb_shared->inbound_pid == MyProcPid
				   && !wb_shared->physical_started
				   && wb_shared->inbound_revision == wb_notice->revision
				   && wb_shared->inbound_version == wb_notice->version)
			cancel_unstarted = true;
		SpinLockRelease(&wb_shared->lock);
		/* Safe withdrawal of an unstarted original notice is completion of
		 * that owner's input scope, never a physical ACK. Entered I/O is kept. */
		if (cancel_unstarted) {
			if (released_slot)
				cluster_pcm_lock_resource_x_source_drain_content_released();
			if (wb_notice != NULL)
				wb_server_finish(NULL);
			return true;
		}
	}

	SpinLockAcquire(&wb_shared->lock);
	if (MyProc != NULL) {
		wb_shared->bgwriter_procno = MyProc->pgprocno;
		wb_shared->bgwriter_pid = MyProcPid;
	}
	version = wb_shared->inbound_version;
	if (version == WB_LOCAL_SOURCE
		&& (wb_shared->inbound_state == WB_QUEUED || wb_shared->inbound_state == WB_RUNNING)) {
		SpinLockRelease(&wb_shared->lock);
		return wb_source_tick();
	}
	queued = (version == 1 || version == 2) && wb_shared->inbound_state == WB_QUEUED;
	if (version == 2)
		request_v2 = wb_shared->inbound_v2;
	else
		request = wb_shared->inbound;
	revision = wb_shared->inbound_revision;
	SpinLockRelease(&wb_shared->lock);
	if (queued && wb_notice == NULL) {
		ClusterPiWritebackNoticeV1 *notice = palloc0(sizeof(*notice));
		bool claimed = false;
		/* Allocation may ERROR and resume this same bgwriter. Establish its
		 * ResourceOwner before exposing RUNNING; recheck cancellation or a
		 * replacement queue item after the allocating interval. */
		notice->pid = getpid();
		notice->owner = CurrentResourceOwner;
		notice->revision = revision;
		notice->version = version;
		if (version == 2)
			notice->request_v2 = request_v2;
		else
			notice->request = request;
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_state == WB_QUEUED && wb_shared->inbound_pid == 0
			&& wb_shared->inbound_revision == revision && wb_shared->inbound_version == version) {
			wb_notice = notice;
			wb_shared->inbound_state = WB_RUNNING;
			wb_shared->inbound_pid = MyProcPid;
			claimed = true;
		}
		SpinLockRelease(&wb_shared->lock);
		if (!claimed)
			pfree(notice);
	}
	if (wb_notice == NULL)
		return false;
	if (!wb_notice_current()) {
		wb_server_finish(NULL);
		return true;
	}
	return wb_process_remote_notice();
}

static bool
wb_process_remote_notice(void)
{
	ClusterPiWritebackMessageV1 request, reply;
	ClusterPiWritebackMessageV2 request_v2, reply_v2;
	const ClusterWalSourceRef *peer;
	ClusterWalSourceRef acknowledged_native = { 0 };
	ClusterWalSourceRef sources[CLUSTER_WAL_INPUTS_MAX];
	const RfPageOnlinePlanV1 *page;
	uint64 records, epoch;
	uint32 count, request_count;
	bool needs_plan = false, has_versioned_data = false;
	bool v2 = wb_notice->version == 2;
	ClusterControlRootResult result;
	RfPageProofDetailV1 detail;

	if (v2 && wb_notice->request_v2.facts[0].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2) {
		/* Responsibility transfer needs no WAL read pin. Every eventual
		 * page retirement still builds and verifies its own sealed plan. */
		wb_accept_structure_offers();
		return true;
	}
	if (v2) {
		request_v2 = wb_notice->request_v2;
		peer = &request_v2.peer;
		epoch = request_v2.epoch;
		request_count = request_v2.count;
	} else {
		request = wb_notice->request;
		peer = &request.peer;
		epoch = request.epoch;
		request_count = request.count;
	}
	if (wb_notice->inputs == NULL) {
		result = cluster_wal_inputs_begin_v1(peer->claim.identity.storage_uuid,
											 peer->claim.identity.system_identifier,
											 &wb_notice->inputs);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			return true;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto invalid;
	}
	result = cluster_wal_inputs_resume_v1(wb_notice->inputs);
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		goto wait;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto invalid;
	for (uint32 i = 0; i < request_count; i++) {
		const ClusterPiDataFactV1 *fact = v2 ? wb_v2_page(&request_v2.facts[i]) : &request.facts[i];
		if ((v2 && request_v2.facts[i].kind != CLUSTER_PI_WRITEBACK_DATA_V2)
			|| wb_space_terminal_record(fact))
			needs_plan = true;
		else
			has_versioned_data = true;
	}
	if (needs_plan && wb_notice->plan == NULL) {
		result = cluster_wal_inputs_contributions_v1(wb_notice->inputs, true, &wb_notice->plan,
													 &records, &detail);
		wb_plan_rejected(result, detail,
						 wb_tag(v2 ? wb_v2_page(&request_v2.facts[0]) : &request.facts[0]),
						 peer->claim.identity.origin_node_id, epoch,
						 peer->claim.identity.origin_owner_incarnation);
		/* A mixed notice permits an ordered partial ACK. A missing
		 * structural plan cannot invalidate independently certified DATA. */
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT && !has_versioned_data)
			goto wait;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& !(has_versioned_data && wb_notice->plan == NULL
				 && (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
					 || result == CLUSTER_CONTROL_ROOT_RANGE_INVALID)))
			goto invalid;
	}
	if (!wb_notice_current()
		|| !(wb_notice->plan != NULL ? wb_plan_sources(wb_notice->plan, sources, &count)
									 : wb_input_sources(wb_notice->inputs, sources, &count))
		|| cluster_wal_inputs_revalidate_v1(wb_notice->inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto invalid;
	page = wb_notice->plan != NULL ? cluster_thread_recovery_fabric_page_plan_v1(wb_notice->plan)
								   : NULL;
	if (v2) {
		reply_v2 = request_v2;
		reply_v2.verb = CLUSTER_PI_WRITEBACK_ACK;
		reply_v2.count = 0;
	} else {
		reply = request;
		reply.verb = CLUSTER_PI_WRITEBACK_ACK;
		reply.count = 0;
	}
	/* Register the physical-call window before the first possible local PI
	 * retirement. ERROR/final proof refusal retains the same native owner. */
	if (!cluster_normal_stop_continuation_allowed())
		goto invalid;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_state == WB_RUNNING && wb_shared->inbound_pid == MyProcPid
		&& wb_shared->inbound_revision == wb_notice->revision
		&& wb_shared->inbound_version == wb_notice->version)
		wb_shared->physical_started = true;
	else {
		SpinLockRelease(&wb_shared->lock);
		goto invalid;
	}
	SpinLockRelease(&wb_shared->lock);
	for (uint32 i = 0; i < request_count; i++) {
		ClusterPageDataReceiptV1 *receipt = NULL;
		ClusterPiPhysicalAckV1 *ack = NULL;
		ClusterPageStructuralReceiptV2 *structural = NULL;
		ClusterPiStructuralAckV2 *structural_ack = NULL;
		ClusterWalWriterToken native;
		const ClusterPiDataFactV1 *fact = v2 ? wb_v2_page(&request_v2.facts[i]) : &request.facts[i];
		uint32 accepted = v2 ? reply_v2.count : reply.count;
		const ClusterWalSourceRef *accepted_peer = v2 ? &acknowledged_native : &reply.peer;
		bool valid, disk_older = false;
		if (!cluster_normal_stop_continuation_allowed())
			goto invalid;
		if (v2 && request_v2.facts[i].kind == CLUSTER_PI_WRITEBACK_STRUCTURAL_V2)
			valid
				= wb_notice->plan != NULL
				  && cluster_page_structural_from_notice_v2(wb_notice, i, wb_notice->plan,
															&structural)
				  && cluster_bufmgr_ack_pi_at_structure_v2(structural, wb_notice->inputs,
														   &structural_ack)
				  && cluster_page_structural_pi_ack_export_v2(structural_ack, structural, &native);
		else {
			bool versioned = !wb_space_terminal_record(fact);

			valid = cluster_page_data_from_notice_v1(wb_notice, i, &receipt)
					&& (versioned || cluster_page_data_bind_plan_v1(receipt, wb_notice->plan))
					&& cluster_bufmgr_ack_pi_at_data_status_v1(receipt, versioned ? NULL : page,
															   sources, count, wb_notice->inputs,
															   &ack, &disk_older)
					&& cluster_page_data_pi_ack_export_v1(ack, receipt, &native);
		}
		valid = valid && native.epoch == epoch && native.startup_first_lsn == 0
				&& wb_source_covered(&native.ref, peer)
				&& (accepted == 0 || memcmp(&native.ref, accepted_peer, sizeof(native.ref)) == 0);
		if (valid) {
			if (v2) {
				/* V2 echoes the exact request header, including its selected
				 * claim ceiling. Keep actual native tokens separate: they may
				 * have an older covered ceiling but must agree across the batch. */
				acknowledged_native = native.ref;
				reply_v2.facts[reply_v2.count++] = request_v2.facts[i];
			} else {
				reply.peer = native.ref;
				reply.facts[reply.count++] = request.facts[i];
			}
		} else if (!disk_older)
			wb_rejected(CLUSTER_PI_WRITEBACK_PEER_PHYSICAL, wb_tag(fact), wb_master(fact), epoch,
						peer->claim.identity.origin_owner_incarnation);
		cluster_page_structural_pi_ack_free_v2(&structural_ack);
		cluster_page_structural_receipt_free_v2(&structural);
		cluster_page_data_pi_ack_free_v1(&ack);
		cluster_page_data_receipt_free_v1(&receipt);
	}
	if (!wb_notice_current()
		|| (v2 ? !wb_reply_current_v2(&request_v2, &reply_v2) : !wb_current(&reply, false))
		|| cluster_wal_inputs_revalidate_v1(wb_notice->inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto invalid;
	wb_server_finish(v2 ? (const void *)&reply_v2 : (const void *)&reply);
	return true;
wait:
	if (cluster_wal_inputs_suspend_v1(wb_notice->inputs) == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return true;
invalid:
	wb_server_finish(NULL);
	return true;
}

static void
wb_batch_release_proofs(WritebackBatch *batch)
{
	cluster_pi_writeback_release_v1(&batch->physical_job);
	for (uint32 i = 0; i < batch->count; i++) {
		for (uint32 j = 0; j < batch->ack_count[i]; j++) {
			cluster_page_data_pi_ack_free_v1(&batch->acks[i][j]);
			cluster_page_structural_pi_ack_free_v2(&batch->structural_acks[i][j]);
		}
		batch->ack_count[i] = 0;
		batch->qualified[i] = false;
		batch->terminal_space[i] = false;
		cluster_page_data_receipt_free_v1(&batch->receipts[i]);
		cluster_page_structural_receipt_free_v2(&batch->structural[i]);
	}
	cluster_thread_recovery_fabric_plan_destroy_v1(&batch->plan);
	cluster_wal_inputs_release_v1(&batch->inputs);
	batch->source_count = batch->group_count = batch->peer_index = 0;
}

static void
wb_batch_release(void)
{
	WritebackBatch *batch = wb_batch;

	if (batch == NULL || batch->pid != getpid() || batch->owner != CurrentResourceOwner)
		return;
	cluster_pi_data_release_v1(&batch->data_job);
	cluster_pi_data_release_v1(&batch->suspended_job);
	wb_batch_release_proofs(batch);
	wb_forget_batch();
	pfree(batch);
}

void
cluster_pi_writeback_checkpointer_release_v1(void)
{
	/* Native checkpoint/stop or explicit cancellation ends this scan hint,
	 * including the interval after a batch has already been released. */
	wb_scan_owner = NULL;
	wb_identity_wait_armed = false;
	wb_identity_wait_pending = false;
	wb_batch_release();
}

static bool
wb_batch_current(void)
{
	ClusterWalSourceRef local;
	return wb_batch != NULL && wb_batch->pid == getpid() && wb_batch->owner == CurrentResourceOwner
		   && !RecoveryInProgress() && !cluster_normal_stop_requested()
		   && cluster_qvotec_in_quorum() && !cluster_reconfig_has_pending_prebump_stage()
		   && cluster_epoch_get_current() == wb_batch->epoch
		   && cluster_node_id == wb_batch->local.claim.identity.origin_node_id
		   && cluster_qvotec_get_self_incarnation()
				  == wb_batch->local.claim.identity.origin_owner_incarnation
		   && cluster_wal_thread_current_v2_ref(&local)
		   && memcmp(&local, &wb_batch->local, sizeof(local)) == 0;
}

static void
wb_batch_allocate(const ClusterWalSourceRef *local)
{
	wb_batch = palloc0(sizeof(*wb_batch));
	wb_batch->owner = CurrentResourceOwner;
	wb_batch->pid = getpid();
	wb_batch->local = *local;
	wb_batch->epoch = cluster_epoch_get_current();
}

static bool
wb_batch_offer_start(const ClusterWalSourceRef *local)
{
	if ((cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) == 0)
		return false;
	for (uint32 n = 0; n < RESOURCE_X_PROTOCOL_NODE_LIMIT; n++) {
		ClusterPiWritebackFactV2 fact;
		uint64 serial;
		uint32 peer = wb_offer_peer++ % RESOURCE_X_PROTOCOL_NODE_LIMIT;

		if (peer == cluster_node_id || cluster_membership_get_state(peer) != CLUSTER_MEMBER_MEMBER)
			continue;
		if (!cluster_ko_shared_structure_offer_next_v2(&wb_offer_scan[peer], peer, &serial,
													   &fact)) {
			/* Wrap on the next pass; never scan a second full slot range in
			 * one tick or let a retained failed peer monopolize the batch. */
			wb_offer_scan[peer] = 0;
			continue;
		}
		wb_batch_allocate(local);
		wb_batch->structure_offer = true;
		wb_batch->offer_started = GetCurrentTimestamp();
		wb_batch->offer_slot = wb_offer_scan[peer] - 1;
		wb_batch->offer_serial = serial;
		wb_batch->offer_peer = peer;
		InitBufferTag(&wb_batch->tags[0], &fact.proof.structural.terminal.binding.identity.locator,
					  SPACE_FORKNUM, 0);
		return true;
	}
	return false;
}

static bool
wb_batch_structure_start(const ClusterWalSourceRef *local)
{
	ClusterPageWalBindingV1 terminal;
	ClusterKoStructurePollV2 ended;
	BufferTag tags[CLUSTER_PI_WRITEBACK_MAX];
	uint64 serial;
	uint32 slot, count, selected = 0;
	if ((cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2) == 0)
		return false;
	if (!cluster_ko_shared_structure_next_v2(&wb_structure_scan, &serial, &terminal)) {
		wb_structure_scan = 0;
		return false;
	}
	if (wb_structure_scan == 0 || wb_structure_scan > CLUSTER_KO_SHARED_CONTEXT_LIMIT_V2
		|| serial == 0
		|| terminal.identity.system_identifier != local->claim.identity.system_identifier
		|| memcmp(terminal.identity.storage_uuid, local->claim.identity.storage_uuid, 16) != 0
		|| terminal.source.claim.database_incarnation != local->claim.database_incarnation)
		return false;
	slot = wb_structure_scan - 1;
	ended = cluster_ko_shared_structure_finish_local_v2(slot, serial);
	if (ended == CLUSTER_KO_STRUCTURE_RELEASED || ended == CLUSTER_KO_STRUCTURE_PROGRESS)
		wb_structure_progress = true;
	if (ended == CLUSTER_KO_STRUCTURE_RELEASED)
		return false;
	/* PGRAC: an unfinished local completion (gate or context changed, or
	 * the directory scan could not run) is counted; the relation's pages
	 * still retire under their own exact proofs below. */
	if (ended == CLUSTER_KO_STRUCTURE_INVALID) {
		BufferTag tag;
		InitBufferTag(&tag, &terminal.identity.locator, MAIN_FORKNUM, 0);
		wb_rejected(CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER, &tag, cluster_node_id,
					cluster_epoch_get_current(), local->claim.identity.origin_owner_incarnation);
	}
	if (wb_structure_serials[slot] != serial) {
		wb_structure_page_scan[slot] = 0;
		wb_structure_serials[slot] = serial;
	}
	count = cluster_pcm_lock_pi_candidates_v1(&wb_structure_page_scan[slot], 128, tags,
											  CLUSTER_PI_WRITEBACK_MAX);
	if (count > CLUSTER_PI_WRITEBACK_MAX)
		return false;
	for (uint32 i = 0; i < count; i++)
		if ((tags[i].forkNum == MAIN_FORKNUM || tags[i].forkNum == VISIBILITYMAP_FORKNUM)
			&& RelFileLocatorEquals(BufTagGetRelFileLocator(&tags[i]), terminal.identity.locator))
			tags[selected++] = tags[i];
	if (selected == 0)
		return false;
	wb_batch_allocate(local);
	wb_batch->structure_pages = true;
	wb_batch->offer_started = GetCurrentTimestamp();
	wb_batch->offer_slot = slot;
	wb_batch->offer_serial = serial;
	wb_batch->count = selected;
	memcpy(wb_batch->tags, tags, selected * sizeof(*tags));
	return true;
}

static bool
wb_batch_data_start(const ClusterWalSourceRef *local, bool *scan_pending)
{
	BufferTag tags[CLUSTER_PI_WRITEBACK_MAX];
	uint32 count;
	uint32 before = wb_scan_cursor;
	count = cluster_pcm_lock_pi_candidates_v1(&wb_scan_cursor, 128, tags, CLUSTER_PI_WRITEBACK_MAX);
	*scan_pending = wb_scan_cursor != before && (wb_scan_cursor != 0 || wb_scan_owner != NULL);
	/* Consume a nonempty round at its tail. No progress (including a
	 * registry gate refusal) also invalidates the old continuation hint. */
	if (wb_scan_cursor == 0 || wb_scan_cursor == before)
		wb_scan_owner = NULL;
	if (count > CLUSTER_PI_WRITEBACK_MAX) {
		wb_scan_owner = NULL;
		*scan_pending = false;
		return false;
	}
	if (count == 0)
		return false;
	/* An allocation page write reads its relation's identity page. Move the
	 * prerequisite before the first dependent candidate, before taking cuts.
	 * Multiple candidates for the same page keep their scan order. */
	for (uint32 i = 1; i < count; i++) {
		BufferTag identity = tags[i];

		if (identity.forkNum != SPACE_FORKNUM || identity.blockNum != 0)
			continue;
		for (uint32 j = 0; j < i; j++) {
			if (tags[j].forkNum == SPACE_FORKNUM && tags[j].blockNum == 1
				&& RelFileLocatorEquals(BufTagGetRelFileLocator(&identity),
										BufTagGetRelFileLocator(&tags[j]))) {
				memmove(&tags[j + 1], &tags[j], (i - j) * sizeof(*tags));
				tags[j] = identity;
				break;
			}
		}
	}
	wb_batch_allocate(local);
	for (uint32 i = 0; i < count; i++) {
		uint32 next = wb_batch->count;
		if (!cluster_pcm_lock_pi_write_snapshot_v1(tags[i], &wb_batch->write_cuts[next])
			&& !cluster_pcm_lock_pi_storage_snapshot_v1(tags[i], &wb_batch->storage_cuts[next]))
			continue;
		wb_batch->tags[next] = tags[i];
		wb_batch->count++;
	}
	if (wb_batch->count == 0) {
		pfree(wb_batch);
		wb_batch = NULL;
		return false;
	}
	if (wb_scan_cursor != 0 && wb_scan_cursor != before) {
		wb_scan_owner = CurrentResourceOwner;
		wb_scan_local = *local;
		wb_scan_epoch = wb_batch->epoch;
	}
	return true;
}

static bool
wb_batch_start(bool *scan_pending)
{
	ClusterWalSourceRef local;
	if (RecoveryInProgress() || cluster_normal_stop_requested() || !cluster_qvotec_in_quorum()
		|| cluster_reconfig_has_pending_prebump_stage()
		|| !cluster_wal_thread_current_v2_ref(&local)
		|| !cluster_wal_claim_v2_ref_valid(&local.claim) || local.timeline == 0
		|| local.claim.identity.origin_node_id != cluster_node_id
		|| local.claim.identity.origin_owner_incarnation != cluster_qvotec_get_self_incarnation()) {
		wb_scan_owner = NULL;
		return false;
	}
	if (wb_scan_owner != CurrentResourceOwner || wb_scan_epoch != cluster_epoch_get_current()
		|| memcmp(&wb_scan_local, &local, sizeof(local)) != 0)
		wb_scan_owner = NULL;
	for (uint32 n = 0; n < WB_BATCH_KINDS; n++) {
		uint32 kind = wb_batch_turn;
		wb_batch_turn = (wb_batch_turn + 1) % WB_BATCH_KINDS;
		if (kind == WB_BATCH_OFFER		 ? wb_batch_offer_start(&local)
			: kind == WB_BATCH_STRUCTURE ? wb_batch_structure_start(&local)
										 : wb_batch_data_start(&local, scan_pending))
			break;
	}
	if (wb_batch == NULL)
		return false;
	SpinLockAcquire(&wb_shared->lock);
	wb_shared->checkpointer_pid = MyProcPid;
	SpinLockRelease(&wb_shared->lock);
	return true;
}

/* Work on a different tag may proceed with its own WAL input sample. Within
 * a tag, wait until all preceding items have finished their full proof pass. */
static bool
wb_batch_earlier_tag(uint32 i)
{
	for (uint32 j = 0; j < i; j++)
		if (!(wb_batch->processed_items & (UINT32_C(1) << j))
			&& BufferTagsEqual(&wb_batch->tags[i], &wb_batch->tags[j]))
			return true;
	return false;
}

/* Yield only to the in-batch identity page needed by the current remote
 * SPACE/1 writer. An unrelated remote writer remains in ordinary slot order. */
static void
wb_batch_yield_to_identity(uint32 index)
{
	const BufferTag *tag = &wb_batch->tags[index];

	if (wb_batch->suspended_job != NULL || tag->forkNum != SPACE_FORKNUM || tag->blockNum != 1)
		return;
	for (uint32 i = 0; i < wb_batch->count; i++) {
		const BufferTag *other = &wb_batch->tags[i];
		const ClusterPcmPiWriteCutV1 *cut = &wb_batch->write_cuts[i];

		if ((wb_batch->processed_items | wb_batch->pass_items) & (UINT32_C(1) << i))
			continue;
		if (other->forkNum != SPACE_FORKNUM || other->blockNum != 0
			|| !RelFileLocatorEquals(BufTagGetRelFileLocator(tag), BufTagGetRelFileLocator(other))
			|| cut->binding_generation == 0
			|| cut->holder.assertion.requester_node == cluster_node_id || wb_batch_earlier_tag(i))
			continue;
		if (cluster_pi_data_suspend_v1(wb_batch->data_job)) {
			wb_batch->suspended_job = wb_batch->data_job;
			wb_batch->data_job = NULL;
			wb_batch->suspended_index = index;
			wb_batch->prerequisite_index = i;
			SetLatch(MyLatch);
		}
		break;
	}
}

static bool
wb_batch_data(void)
{
	if (wb_batch->pass_items != 0)
		return true;
	for (uint32 i = 0; i < wb_batch->count; i++) {
		ClusterPcmPiWriteCutV1 *cut = &wb_batch->write_cuts[i];
		uint32 bit = UINT32_C(1) << i;

		if ((wb_batch->processed_items & bit) || wb_batch_earlier_tag(i))
			continue;
		if (cut->binding_generation != 0) {
			ClusterSpaceIdentityKey key = { 0 };
			key.system_identifier = wb_batch->local.claim.identity.system_identifier;
			key.database_incarnation = wb_batch->local.claim.database_incarnation;
			memcpy(key.storage_uuid, wb_batch->local.claim.identity.storage_uuid, 16);
			key.locator = BufTagGetRelFileLocator(&wb_batch->tags[i]);
			if (cut->holder.assertion.requester_node == cluster_node_id) {
				(void)cluster_bufmgr_write_tag_data_at_cut_v1(&key, cut, &wb_batch->receipts[i]);
			} else {
				ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;

				if (wb_batch->data_job != NULL && wb_batch->data_index != i)
					continue;
				if (wb_batch->suspended_job != NULL && wb_batch->data_job == NULL) {
					if (wb_batch->processed_items & (UINT32_C(1) << wb_batch->prerequisite_index)) {
						if (i != wb_batch->suspended_index)
							continue;
						result = cluster_pi_data_resume_v1(wb_batch->suspended_job);
						if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
							continue;
						wb_batch->data_index = i;
						wb_batch->data_job = wb_batch->suspended_job;
						wb_batch->suspended_job = NULL;
					} else if (i != wb_batch->prerequisite_index)
						continue;
				}
				if (wb_batch->data_job == NULL) {
					result = cluster_pi_data_begin_v1(&key, cut, &wb_batch->data_job);
					if (wb_batch->data_job != NULL)
						wb_batch->data_index = i;
				}
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
					result = cluster_pi_data_poll_v1(wb_batch->data_job, &wb_batch->receipts[i]);
				if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT) {
					if (wb_batch->data_job != NULL)
						wb_batch_yield_to_identity(i);
					continue;
				}
				cluster_pi_data_release_v1(&wb_batch->data_job);
				if (result == CLUSTER_CONTROL_ROOT_STALE_TOKEN) {
					ClusterPcmPiWriteCutV1 fresh = { 0 };

					if (cluster_pcm_lock_pi_write_snapshot_v1(wb_batch->tags[i], &fresh)
						&& memcmp(cut, &fresh, sizeof(fresh)) != 0) {
						*cut = fresh;
						continue;
					}
					memset(cut, 0, sizeof(*cut));
					(void)cluster_pcm_lock_pi_storage_snapshot_v1(wb_batch->tags[i],
																  &wb_batch->storage_cuts[i]);
				}
			}
		}
		wb_batch->pass_items |= bit;
		AbsorbSyncRequests();
	}
	return wb_batch->pass_items != 0;
}

static void
wb_batch_readback(uint32 index)
{
	const BufferTag *tag = &wb_batch->tags[index];
	ClusterPageDataTargetV1 target = { 0 };

	target.database_incarnation = wb_batch->local.claim.database_incarnation;
	target.identity.system_identifier = wb_batch->local.claim.identity.system_identifier;
	memcpy(target.identity.storage_uuid, wb_batch->local.claim.identity.storage_uuid, 16);
	target.identity.locator = BufTagGetRelFileLocator(tag);
	target.identity.forknum = tag->forkNum;
	target.identity.blockno = tag->blockNum;
	(void)cluster_bufmgr_readback_pi_storage_status_v1(&target, &wb_batch->storage_cuts[index],
													   wb_batch->inputs, &wb_batch->receipts[index],
													   &wb_batch->terminal_space[index]);
}

static const RfPageOnlinePlanV1 *
wb_batch_page_plan(uint32 index)
{
	return wb_batch->terminal_space[index] && wb_batch->plan != NULL
			   ? cluster_thread_recovery_fabric_page_plan_v1(wb_batch->plan)
			   : NULL;
}

static bool
wb_batch_terminal_storage(uint32 index)
{
	ClusterSpaceIdentityKey key = { 0 };
	ClusterPiDataFactV1 fact;

	key.system_identifier = wb_batch->local.claim.identity.system_identifier;
	key.database_incarnation = wb_batch->local.claim.database_incarnation;
	memcpy(key.storage_uuid, wb_batch->local.claim.identity.storage_uuid, 16);
	key.locator = BufTagGetRelFileLocator(&wb_batch->tags[index]);
	return cluster_bufmgr_observe_pi_space_storage_v1(
			   &key, &wb_batch->storage_cuts[index], wb_batch->plan, wb_batch->sources,
			   wb_batch->source_count, &wb_batch->receipts[index])
		   && cluster_page_data_pi_fact_v1(wb_batch->receipts[index], &fact)
		   && wb_space_terminal_record(&fact);
}

static bool
wb_batch_peer(int32 node, ClusterWalSourceRef *out)
{
	uint32 count = cluster_wal_inputs_count_v1(wb_batch->inputs);
	bool found = false;
	for (uint32 i = 0; i < count; i++) {
		const ClusterWalInputV1 *input = cluster_wal_inputs_at_v1(wb_batch->inputs, i);
		if (input == NULL)
			return false;
		if (!input->current || input->kind != CLUSTER_WAL_INPUT_CHECKPOINT
			|| input->checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| input->source.claim.identity.origin_node_id != node)
			continue;
		if (found
			|| input->source.claim.identity.origin_owner_incarnation
				   != cluster_membership_get_last_admitted_incarnation(node))
			return false;
		*out = input->source;
		found = true;
	}
	return found;
}

static ClusterControlRootResult
wb_batch_structure_pages(void)
{
	ClusterControlRootResult result;
	if (wb_batch->plan == NULL) {
		uint64 records;
		RfPageProofDetailV1 detail;
		result = cluster_wal_inputs_contributions_v1(wb_batch->inputs, true, &wb_batch->plan,
													 &records, &detail);
		wb_plan_rejected(result, detail, &wb_batch->tags[0], cluster_node_id, wb_batch->epoch,
						 wb_batch->local.claim.identity.origin_owner_incarnation);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		for (uint32 i = 0; i < wb_batch->count; i++) {
			RfPageIdentityV1 page = { 0 };
			page.system_identifier = wb_batch->local.claim.identity.system_identifier;
			memcpy(page.storage_uuid, wb_batch->local.claim.identity.storage_uuid, 16);
			page.locator = BufTagGetRelFileLocator(&wb_batch->tags[i]);
			page.forknum = wb_batch->tags[i].forkNum;
			page.blockno = wb_batch->tags[i].blockNum;
			wb_batch->qualified[i]
				= cluster_page_structural_from_ko_v2(wb_batch->offer_slot, wb_batch->offer_serial,
													 &page, wb_batch->plan,
													 &wb_batch->structural[i])
				  && cluster_page_structural_pi_proof_v2(wb_batch->structural[i],
														 &wb_batch->write_cuts[i],
														 &wb_batch->storage_cuts[i]);
			if (!wb_batch->qualified[i])
				wb_rejected(CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER, &wb_batch->tags[i],
							cluster_node_id, wb_batch->epoch,
							wb_batch->local.claim.identity.origin_owner_incarnation);
			AbsorbSyncRequests();
		}
	}
	for (; wb_batch->peer_index < RESOURCE_X_PROTOCOL_NODE_LIMIT; wb_batch->peer_index++) {
		int32 node = wb_batch->peer_index;
		if (wb_batch->physical_job == NULL) {
			const ClusterPageStructuralReceiptV2 *receipts[CLUSTER_PI_WRITEBACK_MAX];
			ClusterWalSourceRef peer;
			wb_batch->group_count = 0;
			for (uint32 i = 0; i < wb_batch->count; i++) {
				uint32 holders = wb_batch->write_cuts[i].binding_generation != 0
									 ? wb_batch->write_cuts[i].pi_holders_bitmap
									 : wb_batch->storage_cuts[i].pi_holders_bitmap;
				if (!wb_batch->qualified[i] || (holders & (UINT32_C(1) << node)) == 0)
					continue;
				wb_batch->group_indices[wb_batch->group_count] = i;
				receipts[wb_batch->group_count++] = wb_batch->structural[i];
			}
			if (wb_batch->group_count == 0)
				continue;
			if (node == cluster_node_id) {
				for (uint32 j = 0; j < wb_batch->group_count; j++) {
					uint32 i = wb_batch->group_indices[j], n = wb_batch->ack_count[i];
					if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT
						|| !cluster_bufmgr_ack_pi_at_structure_v2(
							wb_batch->structural[i], wb_batch->inputs,
							&wb_batch->structural_acks[i][n])) {
						wb_batch->qualified[i] = false;
						wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &wb_batch->tags[i], node,
									wb_batch->epoch,
									wb_batch->local.claim.identity.origin_owner_incarnation);
						continue;
					}
					wb_batch->ack_count[i]++;
				}
				continue;
			}
			if (!wb_batch_peer(node, &peer)) {
				/* A live peer cannot acknowledge a dead boot's responsibility.
				 * Keep it for the original recovery owner. */
				for (uint32 j = 0; j < wb_batch->group_count; j++) {
					uint32 i = wb_batch->group_indices[j];
					wb_batch->qualified[i] = false;
					wb_rejected(CLUSTER_PI_WRITEBACK_RECOVERY_PROOF, &wb_batch->tags[i], node,
								wb_batch->epoch,
								wb_batch->local.claim.identity.origin_owner_incarnation);
				}
				continue;
			}
			result = cluster_pi_writeback_structural_begin_v2(receipts, wb_batch->group_count,
															  &peer, &wb_batch->physical_job);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
		}
		result = cluster_pi_writeback_poll_v1(wb_batch->physical_job);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		for (uint32 j = 0; j < wb_batch->group_count; j++) {
			uint32 i = wb_batch->group_indices[j], n = wb_batch->ack_count[i];
			if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT
				|| !cluster_page_structural_pi_ack_import_v2(
					wb_batch->physical_job, j, wb_batch->structural[i], wb_batch->inputs,
					&wb_batch->structural_acks[i][n])) {
				wb_batch->qualified[i] = false;
				wb_rejected(CLUSTER_PI_WRITEBACK_REMOTE_ACK, &wb_batch->tags[i], node,
							wb_batch->epoch,
							wb_batch->local.claim.identity.origin_owner_incarnation);
				continue;
			}
			wb_batch->ack_count[i]++;
		}
		cluster_pi_writeback_release_v1(&wb_batch->physical_job);
	}
	if (!wb_batch_current()
		|| cluster_wal_inputs_revalidate_v1(wb_batch->inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (uint32 i = 0; i < wb_batch->count; i++) {
		uint32 holders;
		if (wb_batch->qualified[i]
			&& !cluster_pcm_lock_pi_structural_complete_v2(
				wb_batch->structural[i],
				(const ClusterPiStructuralAckV2 *const *)wb_batch->structural_acks[i],
				wb_batch->ack_count[i], &holders))
			wb_rejected(CLUSTER_PI_WRITEBACK_MASTER_CUT, &wb_batch->tags[i], cluster_node_id,
						wb_batch->epoch, wb_batch->local.claim.identity.origin_owner_incarnation);
		AbsorbSyncRequests();
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

bool
cluster_pi_writeback_checkpointer_tick_v1(void)
{
	const RfPageOnlinePlanV1 *page;
	ClusterControlRootResult result;
	bool scan_pending = false;
	bool prerequisite_retired = false;
	if (!wb_in_identity_wait) {
		wb_identity_wait_armed = false;
		wb_identity_wait_pending = false;
	}
	if (MyBackendType != B_CHECKPOINTER || wb_shared == NULL || !wb_background() || !cluster_enabled
		|| !cluster_shared_config || !cluster_normal_stop_continuation_allowed()) {
		wb_scan_owner = NULL;
		return false;
	}
	wb_cleanup_register();
	wb_structure_progress = false;
	if (wb_batch == NULL && !wb_batch_start(&scan_pending))
		/* Partial slices and a just-completed nonempty round continue at the
		 * original active interval. A complete empty round becomes idle. */
		return wb_structure_progress || scan_pending;
	if (!wb_batch_current()) {
		wb_scan_owner = NULL;
		goto done;
	}
	if (!wb_batch->structure_offer && !wb_batch->structure_pages && !wb_batch_data())
		return true;
	/* Poll a peer's in-memory reply before resuming any WAL input. A silent
	 * or busy peer must leave the GC writer a real lock-free interval. */
	if (wb_batch->physical_job != NULL) {
		result = cluster_pi_writeback_poll_v1(wb_batch->physical_job);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			goto wait;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
	}
	if (wb_batch->inputs == NULL) {
		result = cluster_wal_inputs_begin_v1(wb_batch->local.claim.identity.storage_uuid,
											 wb_batch->local.claim.identity.system_identifier,
											 &wb_batch->inputs);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			goto wait;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
	}
	result = cluster_wal_inputs_resume_v1(wb_batch->inputs);
	if (result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
		goto wait;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (wb_batch->structure_offer) {
		/* The input scope qualifies the peer's original OPEN claim only.
		 * No WAL census or page plan is needed for relation acceptance. */
		if (wb_batch->physical_job == NULL) {
			ClusterWalSourceRef peer;
			if (!wb_batch_peer(wb_batch->offer_peer, &peer))
				goto done;
			result = cluster_pi_writeback_structure_offer_begin_v2(
				wb_batch->offer_slot, wb_batch->offer_serial, &peer, &wb_batch->physical_job);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& result != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
				goto done;
			goto wait;
		}
		if (cluster_wal_inputs_revalidate_v1(wb_batch->inputs) == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			wb_batch->offer_completed = cluster_ko_shared_structure_offer_complete_v2(
				wb_batch->offer_slot, wb_batch->offer_serial, wb_batch->physical_job);
		goto done;
	}
	if (wb_batch->structure_pages) {
		result = wb_batch_structure_pages();
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
			|| result == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE)
			goto wait;
		wb_batch->structure_handled = result == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		goto done;
	}
	if (wb_batch->source_count == 0) {
		const BufferTag *terminal_tag = NULL;
		bool has_versioned_data = false;
		uint64 records;
		RfPageProofDetailV1 detail;
		for (uint32 i = 0; i < wb_batch->count; i++) {
			ClusterPiDataFactV1 fact;
			if (!(wb_batch->pass_items & (UINT32_C(1) << i)))
				continue;
			if (!wb_batch->terminal_space[i] && wb_batch->receipts[i] == NULL
				&& wb_batch->storage_cuts[i].binding_generation != 0)
				wb_batch_readback(i);
			if (wb_batch->write_cuts[i].binding_generation != 0
				&& wb_batch->tags[i].forkNum == SPACE_FORKNUM
				&& cluster_page_data_pi_fact_v1(wb_batch->receipts[i], &fact))
				wb_batch->terminal_space[i] = wb_space_terminal_record(&fact);
			if (wb_batch->terminal_space[i])
				terminal_tag = &wb_batch->tags[i];
			else if (wb_batch->receipts[i] != NULL)
				has_versioned_data = true;
		}
		if (terminal_tag != NULL) {
			result = cluster_wal_inputs_contributions_v1(wb_batch->inputs, true, &wb_batch->plan,
														 &records, &detail);
			wb_plan_rejected(result, detail, terminal_tag, cluster_node_id, wb_batch->epoch,
							 wb_batch->local.claim.identity.origin_owner_incarnation);
			if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT && !has_versioned_data)
				goto wait;
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& !(has_versioned_data && wb_batch->plan == NULL
					 && (result == CLUSTER_CONTROL_ROOT_RANGE_INVALID
						 || result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)))
				goto done;
		}
		if (!(wb_batch->plan != NULL
				  ? wb_plan_sources(wb_batch->plan, wb_batch->sources, &wb_batch->source_count)
				  : wb_input_sources(wb_batch->inputs, wb_batch->sources, &wb_batch->source_count)))
			goto done;
		for (uint32 i = 0; i < wb_batch->count; i++) {
			ClusterPcmPiWriteCutV1 x;
			ClusterPcmPiStorageCutV1 s;
			bool versioned = !wb_batch->terminal_space[i];

			if (!(wb_batch->pass_items & (UINT32_C(1) << i)))
				continue;

			page = wb_batch_page_plan(i);
			if (!versioned && wb_batch->storage_cuts[i].binding_generation != 0
				&& (page == NULL || !wb_batch_terminal_storage(i)))
				cluster_page_data_receipt_free_v1(&wb_batch->receipts[i]);
			AbsorbSyncRequests();
			wb_batch->qualified[i]
				= wb_batch->receipts[i] != NULL
				  && (versioned
					  || (page != NULL
						  && cluster_page_data_bind_plan_v1(wb_batch->receipts[i], wb_batch->plan)))
				  && (cluster_page_data_pi_proof_v1(wb_batch->receipts[i], page, wb_batch->sources,
													wb_batch->source_count, &x)
					  || cluster_page_data_pi_storage_proof_v1(wb_batch->receipts[i], page,
															   wb_batch->sources,
															   wb_batch->source_count, &s));
			if (!wb_batch->qualified[i])
				wb_rejected(CLUSTER_PI_WRITEBACK_DATA_PROOF, &wb_batch->tags[i], cluster_node_id,
							wb_batch->epoch,
							wb_batch->local.claim.identity.origin_owner_incarnation);
		}
	}
	if (!wb_batch_current()
		|| cluster_wal_inputs_revalidate_v1(wb_batch->inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	for (; wb_batch->peer_index < RESOURCE_X_PROTOCOL_NODE_LIMIT; wb_batch->peer_index++) {
		int32 node = wb_batch->peer_index;
		if (wb_batch->physical_job == NULL) {
			const ClusterPageDataReceiptV1 *receipts[CLUSTER_PI_WRITEBACK_MAX];
			ClusterWalSourceRef peer;
			wb_batch->group_count = 0;
			for (uint32 i = 0; i < wb_batch->count; i++) {
				uint32 holders = wb_batch->write_cuts[i].binding_generation != 0
									 ? wb_batch->write_cuts[i].pi_holders_bitmap
									 : wb_batch->storage_cuts[i].pi_holders_bitmap;
				if (!wb_batch->qualified[i] || (holders & ((uint32)1u << node)) == 0)
					continue;
				wb_batch->group_indices[wb_batch->group_count] = i;
				receipts[wb_batch->group_count++] = wb_batch->receipts[i];
			}
			if (wb_batch->group_count == 0)
				continue;
			if (node == cluster_node_id) {
				for (uint32 j = 0; j < wb_batch->group_count; j++) {
					uint32 i = wb_batch->group_indices[j], n = wb_batch->ack_count[i];
					bool disk_older = false;
					page = wb_batch_page_plan(i);
					if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT
						|| !cluster_bufmgr_ack_pi_at_data_status_v1(
							wb_batch->receipts[i], page, wb_batch->sources, wb_batch->source_count,
							wb_batch->inputs, &wb_batch->acks[i][n], &disk_older)) {
						wb_batch->qualified[i] = false;
						if (!disk_older)
							wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &wb_batch->tags[i], node,
										wb_batch->epoch,
										wb_batch->local.claim.identity.origin_owner_incarnation);
						continue;
					}
					wb_batch->ack_count[i]++;
				}
				continue;
			}
			if (!wb_batch_peer(node, &peer)) {
				for (uint32 j = 0; j < wb_batch->group_count; j++) {
					uint32 i = wb_batch->group_indices[j], n = wb_batch->ack_count[i];
					page = wb_batch_page_plan(i);
					if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT
						|| !cluster_bufmgr_ack_recovered_pi_at_data_v1(
							wb_batch->receipts[i], page, wb_batch->sources, wb_batch->source_count,
							wb_batch->inputs, node, &wb_batch->acks[i][n])) {
						wb_batch->qualified[i] = false;
						wb_rejected(CLUSTER_PI_WRITEBACK_RECOVERY_PROOF, &wb_batch->tags[i], node,
									wb_batch->epoch,
									wb_batch->local.claim.identity.origin_owner_incarnation);
						continue;
					}
					wb_batch->ack_count[i]++;
				}
				continue;
			}
			result = cluster_pi_writeback_begin_v1(receipts, wb_batch->group_count, &peer,
												   &wb_batch->physical_job);
			if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
				goto wait;
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				goto done;
		}
		result = cluster_pi_writeback_poll_v1(wb_batch->physical_job);
		if (result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
			goto wait;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
		for (uint32 j = 0; j < wb_batch->group_count; j++) {
			uint32 i = wb_batch->group_indices[j], n = wb_batch->ack_count[i];
			if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT
				|| !cluster_page_data_pi_ack_import_v1(
					wb_batch->physical_job, j, wb_batch->receipts[i], &wb_batch->acks[i][n])) {
				ClusterPiDataFactV1 fact;

				wb_batch->qualified[i] = false;
				/* An omitted ordinary page stays pending. The holder owns the
				 * reason (including an older disk); count actual import failures here. */
				if (n >= RESOURCE_X_PROTOCOL_NODE_LIMIT || wb_batch->terminal_space[i]
					|| !cluster_page_data_pi_fact_v1(wb_batch->receipts[i], &fact)
					|| wb_reply_contains_data(wb_batch->physical_job, &fact))
					wb_rejected(CLUSTER_PI_WRITEBACK_REMOTE_ACK, &wb_batch->tags[i], node,
								wb_batch->epoch,
								wb_batch->local.claim.identity.origin_owner_incarnation);
				continue;
			}
			wb_batch->ack_count[i]++;
		}
		cluster_pi_writeback_release_v1(&wb_batch->physical_job);
	}
	if (!wb_batch_current()
		|| cluster_wal_inputs_revalidate_v1(wb_batch->inputs) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	for (uint32 i = 0; i < wb_batch->count; i++) {
		uint32 holders;
		bool completed;
		page = wb_batch_page_plan(i);
		if (!wb_batch->qualified[i])
			continue;
		if (wb_batch->write_cuts[i].binding_generation != 0)
			completed = cluster_pcm_lock_pi_write_complete_v1(
				wb_batch->receipts[i], page, wb_batch->sources, wb_batch->source_count,
				(const ClusterPiPhysicalAckV1 *const *)wb_batch->acks[i], wb_batch->ack_count[i],
				&holders);
		else
			completed = cluster_pcm_lock_pi_storage_complete_v1(
				wb_batch->receipts[i], page, wb_batch->sources, wb_batch->source_count,
				(const ClusterPiPhysicalAckV1 *const *)wb_batch->acks[i], wb_batch->ack_count[i],
				&holders);
		if (completed && wb_batch->suspended_job != NULL && i == wb_batch->prerequisite_index)
			prerequisite_retired = true;
		if (!completed)
			wb_rejected(CLUSTER_PI_WRITEBACK_MASTER_CUT, &wb_batch->tags[i], cluster_node_id,
						wb_batch->epoch, wb_batch->local.claim.identity.origin_owner_incarnation);
	}
	goto done;
wait:
	if (wb_batch->structure_offer || wb_batch->structure_pages) {
		TimestampTz now = GetCurrentTimestamp();
		if (now < wb_batch->offer_started || now - wb_batch->offer_started >= WB_OFFER_QUANTUM_US) {
			/* Yield only this attempt. The original KO slot remains pending,
			 * and the next batch scans DATA before retrying relation offers. */
			wb_batch_turn = WB_BATCH_DATA;
			wb_batch_release();
			return true;
		}
	}
	if (wb_batch->inputs == NULL
		|| cluster_wal_inputs_suspend_v1(wb_batch->inputs) == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return true;
done:
	/* If the identity cut failed, leave both pages in the directory for a
	 * fresh scan. A finished pass alone cannot authorize the parked retry. */
	if (wb_batch->suspended_job != NULL
		&& (wb_batch->pass_items & (UINT32_C(1) << wb_batch->prerequisite_index))
		&& !prerequisite_retired) {
		wb_batch_release();
		return true;
	}
	if (wb_batch->pass_items != 0 && wb_batch_current()) {
		wb_batch->processed_items |= wb_batch->pass_items;
		if (wb_batch->processed_items != ((UINT32_C(1) << wb_batch->count) - 1)) {
			/* A failed proof leaves that page outstanding in the directory.
			 * End only this pass, including its input scope, before resuming
			 * the independent remote DATA job. */
			wb_batch_release_proofs(wb_batch);
			wb_batch->pass_items = 0;
			if (prerequisite_retired)
				SetLatch(MyLatch);
			return true;
		}
	}
	if (wb_batch->structure_pages && !wb_batch->structure_handled)
		wb_rejected(CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER, &wb_batch->tags[0], cluster_node_id,
					wb_batch->epoch, wb_batch->local.claim.identity.origin_owner_incarnation);
	if (wb_batch->structure_offer && !wb_batch->offer_completed)
		wb_rejected(CLUSTER_PI_WRITEBACK_STRUCTURE_OWNER, &wb_batch->tags[0], wb_batch->offer_peer,
					wb_batch->epoch, wb_batch->local.claim.identity.origin_owner_incarnation);
	wb_batch_release();
	return true;
}

/* Advance writeback slices across one full directory pass without sleeping
 * on the 1000ms fallback between completed batches or empty slices. Leave
 * in-flight remote work asleep on its completion latch, and bound self-wakes
 * to one full pass so idle or failing slots cannot spin. */
static void
wb_service_identity_checkpointer_tick(const BufferTag *tag)
{
	bool cursor_advanced = false;
	bool full_pass_done;
	bool local_next_pass;

	if (!wb_identity_wait_armed || !BufferTagsEqual(&wb_identity_wait_tag, tag)) {
		wb_identity_wait_armed = true;
		wb_identity_wait_tag = *tag;
		wb_identity_wait_start_cursor = wb_scan_cursor;
		wb_identity_wait_prev_cursor = wb_scan_cursor;
		wb_identity_wait_wrapped = false;
		wb_identity_wait_same_cursor_wakes = 0;
		wb_identity_wait_pending = false;
	}
	wb_in_identity_wait = true;
	PG_TRY();
	{
		wb_identity_wait_pending = cluster_pi_writeback_checkpointer_tick_v1();
	}
	PG_FINALLY();
	{
		wb_in_identity_wait = false;
	}
	PG_END_TRY();
	if (wb_scan_cursor != wb_identity_wait_prev_cursor) {
		if (wb_scan_cursor < wb_identity_wait_prev_cursor)
			wb_identity_wait_wrapped = true;
		wb_identity_wait_prev_cursor = wb_scan_cursor;
		wb_identity_wait_same_cursor_wakes = 0;
		cursor_advanced = true;
	}
	full_pass_done = wb_identity_wait_wrapped && wb_scan_cursor >= wb_identity_wait_start_cursor;
	local_next_pass = wb_batch != NULL && !wb_batch->structure_offer && !wb_batch->structure_pages
					  && wb_batch->pass_items == 0 && wb_batch->processed_items != 0
					  && wb_batch->data_job == NULL && wb_batch->suspended_job == NULL
					  && wb_batch->physical_job == NULL && wb_batch->inputs == NULL;
	if (local_next_pass) {
		SetLatch(MyLatch);
		return;
	}
	if (wb_batch != NULL || full_pass_done)
		return;
	if (cursor_advanced) {
		SetLatch(MyLatch);
		return;
	}
	if (wb_identity_wait_pending && wb_identity_wait_same_cursor_wakes < WB_BATCH_KINDS) {
		wb_identity_wait_same_cursor_wakes++;
		SetLatch(MyLatch);
	}
}

/* Run without a notice, WAL input lock, or directory I/O reservation on
 * the caller's stack. A grant remains authoritative only after the ordinary
 * PCM owner has rechecked it. */
static bool
wb_service_identity_wait(const BufferTag *tag, bool sleep)
{
	bool (*saved)(const BufferTag *tag, bool sleep) = cluster_pcm_identity_wait_service;
	bool remote = false;

	if (!cluster_bufmgr_pi_reading_identity_v1(tag))
		return false;
	if (sleep) {
		long timeout = (MyBackendType == B_CHECKPOINTER && wb_identity_wait_pending) ? 100L : 1000L;
		(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, timeout,
						WAIT_EVENT_PCM_COMPATIBLE_STATE_WAIT);
		return true;
	}
	ResetLatch(MyLatch);
	cluster_pcm_identity_wait_service = NULL;
	PG_TRY();
	{
		if (MyBackendType == B_CHECKPOINTER)
			wb_service_identity_checkpointer_tick(tag);
		else {
			SpinLockAcquire(&wb_shared->lock);
			remote = wb_shared->inbound_version == 1 || wb_shared->inbound_version == 2;
			SpinLockRelease(&wb_shared->lock);
			if (remote)
				(void)cluster_pi_writeback_bgwriter_tick_v1();
		}
	}
	PG_FINALLY();
	{
		cluster_pcm_identity_wait_service = saved;
	}
	PG_END_TRY();
	return true;
}

void
cluster_pi_writeback_service_identity_v1(void)
{
	if (wb_shared == NULL || wb_notice != NULL || cluster_pcm_identity_wait_service != NULL
		|| !cluster_bufmgr_pi_identity_read_pending_v1() || cluster_normal_stop_requested())
		return;
	/* A deferred SPACE read can service a writeback tick inside its
	 * temporary buffer cleanup. Register the permanent owners before it
	 * can start a batch or that batch's DATA job. */
	wb_cleanup_register();
	cluster_pi_data_register_cleanup_v1();
	cluster_pcm_identity_wait_service = wb_service_identity_wait;
	PG_TRY();
	{
		if (cluster_bufmgr_pi_load_deferred_identity_v1())
			SetLatch(MyLatch);
	}
	PG_FINALLY();
	{
		cluster_pcm_identity_wait_service = NULL;
	}
	PG_END_TRY();
}

/* A digest mismatch alone can be temporary. Its admitted boot floors, in
 * contrast, cannot go backwards within the original epoch. */
static bool
wb_member_boot_advanced(uint64 epoch, uint64 generation, const WritebackMemberFloors *original)
{
	WritebackMemberFloors current;

	if (generation == original->generation || !wb_sample_member_floors(epoch, generation, &current))
		return false;
	for (int n = 0; n < CLUSTER_MAX_NODES; n++)
		if (current.boot[n] > original->boot[n])
			return true;
	return false;
}

/* A transport refusal or incomplete membership view is retryable. Only a
 * change to the original epoch or incarnation can retire a processed reply. */
static bool
wb_lmon_retire_stale_reply(uint64 revision, const ClusterPiWritebackMessageV1 *v1,
						   const ClusterPiWritebackMessageV2 *v2,
						   const WritebackMemberFloors *floors)
{
	static uint64 retired;
	uint32 count = v1 ? v1->count : v2->count;
	uint64 epoch = v1 ? v1->epoch : v2->epoch;
	const ClusterWalSourceRef *peer = v1 ? &v1->peer : &v2->peer;
	uint64 generation = cluster_membership_cut_generation();
	uint64 current = cluster_epoch_get_current();
	bool removed = false;
	bool member_advanced;

	if (!count || count > CLUSTER_PI_WRITEBACK_MAX || !current || current < epoch
		|| !cluster_qvotec_in_quorum() || cluster_reconfig_has_pending_prebump_stage()
		|| !cluster_membership_cut_generation_current(generation))
		return false;
	member_advanced
		= current == epoch && floors && wb_member_boot_advanced(epoch, generation, floors);
	for (uint32 i = 0; i < count; i++) {
		const ClusterPiDataFactV1 *page = v1 ? &v1->facts[i] : wb_v2_page(&v2->facts[i]);
		bool offer = v2 && v2->facts[i].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2;
		int32 owner;
		uint64 old_boot, boot, self, peer_boot;

		if (page == NULL)
			return false;
		owner = offer ? v2->facts[i].proof.structural.ko.origin_node : wb_master(page);
		old_boot = offer ? v2->facts[i].proof.structural.ko.origin_boot : wb_master_boot(page);
		boot = cluster_membership_get_last_admitted_incarnation(owner);
		self = cluster_qvotec_get_self_incarnation();
		peer_boot
			= cluster_membership_get_last_admitted_incarnation(peer->claim.identity.origin_node_id);
		if (current == epoch && !member_advanced && !(boot && boot != old_boot)
			&& !(self && self != peer->claim.identity.origin_owner_incarnation)
			&& !(peer_boot && peer_boot != peer->claim.identity.origin_owner_incarnation))
			continue;
		if (!cluster_membership_cut_generation_current(generation)
			|| cluster_epoch_get_current() != current
			|| cluster_reconfig_has_pending_prebump_stage())
			return false;

		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_revision == revision && wb_shared->inbound_version == (v1 ? 1 : 2)
			&& wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending
			&& wb_shared->inbound_pid == 0) {
			wb_shared->inbound_state = WB_EMPTY;
			wb_shared->reply_pending = false;
			wb_shared->physical_started = false;
			removed = true;
		}
		SpinLockRelease(&wb_shared->lock);
		if (removed) {
			const BufferTag *tag = wb_tag(page);
			if (retired < UINT64_MAX)
				retired++;
			if (cluster_trace_tx_identity)
				elog(LOG,
					 "PI event=STALE_REPLY_RETIRED tag=%u/%u/%u/%d/%u revision=" UINT64_FORMAT
					 " master=%d epoch=" UINT64_FORMAT " current_epoch=" UINT64_FORMAT
					 " master_boot=" UINT64_FORMAT " observed_boot=" UINT64_FORMAT
					 " count=" UINT64_FORMAT,
					 tag->spcOid, tag->dbOid, tag->relNumber, tag->forkNum, tag->blockNum, revision,
					 owner, epoch, current, old_boot, boot, retired);
			cluster_pcm_lock_resource_x_source_drain_content_released();
		}
		return removed;
	}
	return false;
}

static void
wb_lmon_reply_v2(uint64 revision, const ClusterPiWritebackMessageV2 *request,
				 const ClusterPiWritebackMessageV2 *reply)
{
	uint8 bytes[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
	Size length;
	bool send = false, released = false;
	ClusterICSendResult sent;
	if (!wb_reply_current_v2(request, reply)
		|| !cluster_pi_writeback_encode_v2(reply, bytes, sizeof(bytes), &length))
		return;
	SpinLockAcquire(&wb_shared->lock);
	if (wb_shared->inbound_version == 2 && wb_shared->inbound_revision == revision
		&& wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending) {
		send = true;
	}
	SpinLockRelease(&wb_shared->lock);
	if (!send)
		return;
	sent
		= cluster_ic_send_envelope(PGRAC_IC_MSG_PI_WRITEBACK,
								   request->facts[0].kind == CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2
									   ? request->facts[0].proof.structural.ko.origin_node
									   : wb_master(wb_v2_page(&request->facts[0])),
								   bytes, length);
	if (sent == CLUSTER_IC_SEND_DONE || sent == CLUSTER_IC_SEND_WOULD_BLOCK) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_version == 2 && wb_shared->inbound_revision == revision
			&& wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending) {
			wb_shared->reply_pending = false;
			released = true;
		}
		SpinLockRelease(&wb_shared->lock);
	}
	if (released)
		cluster_pcm_lock_resource_x_source_drain_content_released();
}

void
cluster_pi_writeback_lmon_tick_v1(void)
{
	ClusterPiWritebackMessageV1 request, reply, inbound;
	ClusterPiWritebackMessageV2 request_v2, reply_v2, inbound_v2;
	uint64 revision, inbound_revision;
	uint32 inbound_version, outbound_version;
	WritebackMemberFloors floors;
	bool structural_reply = false;
	bool pending, replied, released = false;
	uint8 bytes[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
	Size length;
	TimestampTz now;
	if (MyBackendType != B_LMON || wb_shared == NULL || !cluster_normal_stop_continuation_allowed())
		return;
	wb_resume_peer_offer();
	if (cluster_normal_stop_requested()) {
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_state == WB_QUEUED && wb_shared->inbound_pid == 0
			&& !wb_shared->physical_started && !wb_shared->reply_pending
			&& (wb_shared->inbound_version == 1 || wb_shared->inbound_version == 2)) {
			wb_shared->inbound_state = WB_EMPTY;
			released = true;
			wb_shared->reply_pending = false;
			wb_shared->physical_started = false;
		}
		SpinLockRelease(&wb_shared->lock);
		if (released) {
			cluster_pcm_lock_resource_x_source_drain_content_released();
			released = false;
		}
	}
	SpinLockAcquire(&wb_shared->lock);
	pending = wb_shared->outbound_pid != 0 && !wb_shared->outbound_complete;
	outbound_version = wb_shared->outbound_version;
	if (outbound_version == 2)
		request_v2 = wb_shared->outbound_v2;
	else
		request = wb_shared->outbound;
	revision = wb_shared->outbound_revision;
	inbound_revision = wb_shared->inbound_revision;
	inbound_version = wb_shared->inbound_version;
	replied = wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending;
	if (inbound_version == 2) {
		reply_v2 = wb_shared->reply_v2;
		inbound_v2 = wb_shared->inbound_v2;
		structural_reply = replied && wb_has_structural_fact(&inbound_v2);
		if (structural_reply)
			floors = wb_shared->inbound_floors;
	} else {
		reply = wb_shared->reply;
		inbound = wb_shared->inbound;
	}
	SpinLockRelease(&wb_shared->lock);
	now = GetCurrentTimestamp();
	if (wb_sent_revision == revision && wb_sent_inbound == inbound_revision
		&& wb_sent_reply == replied && now >= wb_last_send && now - wb_last_send < WB_RETRY_US)
		return;
	if (pending && outbound_version == 2 && wb_request_current_v2(&request_v2, true)
		&& cluster_pi_writeback_encode_v2(&request_v2, bytes, sizeof(bytes), &length))
		(void)cluster_ic_send_envelope(PGRAC_IC_MSG_PI_WRITEBACK,
									   request_v2.peer.claim.identity.origin_node_id, bytes,
									   length);
	if (pending && outbound_version == 1 && wb_current(&request, true)
		&& cluster_pi_writeback_encode_v1(&request, bytes, sizeof(bytes), &length))
		(void)cluster_ic_send_envelope(PGRAC_IC_MSG_PI_WRITEBACK,
									   request.peer.claim.identity.origin_node_id, bytes, length);
	if (replied && (inbound_version == 1 || inbound_version == 2)
		&& wb_lmon_retire_stale_reply(inbound_revision, inbound_version == 1 ? &inbound : NULL,
									  inbound_version == 2 ? &inbound_v2 : NULL,
									  structural_reply ? &floors : NULL))
		replied = false;
	if (replied && inbound_version == 2)
		wb_lmon_reply_v2(inbound_revision, &inbound_v2, &reply_v2);
	if (replied && inbound_version == 1 && wb_current(&inbound, false)
		&& wb_reply_matches(&inbound, &reply) && wb_current(&reply, false)
		&& cluster_pi_writeback_encode_v1(&reply, bytes, sizeof(bytes), &length)) {
		bool send = false;
		ClusterICSendResult sent;
		SpinLockAcquire(&wb_shared->lock);
		if (wb_shared->inbound_revision == inbound_revision && wb_shared->inbound_version == 1
			&& wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending) {
			send = true;
		}
		SpinLockRelease(&wb_shared->lock);
		if (send) {
			sent = cluster_ic_send_envelope(PGRAC_IC_MSG_PI_WRITEBACK, wb_master(&inbound.facts[0]),
											bytes, length);
			if (sent == CLUSTER_IC_SEND_DONE || sent == CLUSTER_IC_SEND_WOULD_BLOCK) {
				SpinLockAcquire(&wb_shared->lock);
				if (wb_shared->inbound_revision == inbound_revision
					&& wb_shared->inbound_version == 1 && wb_shared->inbound_state == WB_REPLIED
					&& wb_shared->reply_pending) {
					wb_shared->reply_pending = false;
					released = true;
				}
				SpinLockRelease(&wb_shared->lock);
			}
		}
	}
	if (released)
		cluster_pcm_lock_resource_x_source_drain_content_released();
	wb_sent_revision = revision;
	wb_sent_inbound = inbound_revision;
	wb_sent_reply = replied;
	wb_last_send = now;
}

ClusterNormalStopPollResult
cluster_pi_writeback_normal_stop_poll_v1(const char **reason)
{
	bool active, invalid, wake_bg = false;
	int32 bg_procno = -1, bg_pid = 0;

	if (reason != NULL)
		*reason = NULL;
	if (!cluster_shared_config)
		return CLUSTER_NORMAL_STOP_READY;
	if (wb_shared == NULL) {
		if (reason != NULL)
			*reason = "PI_WRITEBACK_UNINITIALIZED";
		return CLUSTER_NORMAL_STOP_INVALID;
	}
	SpinLockAcquire(&wb_shared->lock);
	invalid = wb_shared->inbound_state > WB_REPLIED
			  || (wb_shared->inbound_state == WB_EMPTY
				  && (wb_shared->inbound_pid != 0 || wb_shared->reply_pending
					  || wb_shared->physical_started));
	active = wb_shared->outbound_pid != 0 || wb_shared->inbound_state == WB_QUEUED
			 || wb_shared->inbound_state == WB_RUNNING
			 || (wb_shared->inbound_state == WB_REPLIED && wb_shared->reply_pending)
			 || wb_shared->checkpointer_pid != 0
			 || (cluster_normal_stop_requested() && !wb_shared->bgwriter_flush_quiesced);
	if (!invalid && cluster_normal_stop_requested() && !wb_shared->bgwriter_flush_quiesced) {
		wake_bg = true;
		bg_procno = wb_shared->bgwriter_procno;
		bg_pid = wb_shared->bgwriter_pid;
	}
	SpinLockRelease(&wb_shared->lock);
	if (wake_bg && ProcGlobal != NULL && bg_procno >= 0
		&& (uint32)bg_procno < ProcGlobal->allProcCount && bg_pid > 0
		&& ProcGlobal->allProcs[bg_procno].pid == bg_pid)
		SetLatch(&ProcGlobal->allProcs[bg_procno].procLatch);
	if (invalid) {
		if (reason != NULL)
			*reason = "PI_WRITEBACK_STATE_INVALID";
		return CLUSTER_NORMAL_STOP_INVALID;
	}
	if (active && reason != NULL)
		*reason = "PI_WRITEBACK_PHYSICAL_COMPLETION_PENDING";
	return active ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_READY;
}

void
cluster_pi_writeback_register_v1(void)
{
	static const ClusterICMsgTypeInfo info = { .msg_type = PGRAC_IC_MSG_PI_WRITEBACK,
											   .name = "pi_physical_writeback",
											   .allowed_producer_mask = CLUSTER_IC_PRODUCER_LMON,
											   .broadcast_ok = false,
											   .handler = cluster_pi_writeback_ingress_v1,
											   .plane = CLUSTER_IC_PLANE_CONTROL };
	cluster_ic_register_msg_type(&info);
}

static Size
wb_size(void)
{
	return MAXALIGN(sizeof(WritebackShared));
}

static void
wb_init(void)
{
	bool found;
	wb_shared = ShmemInitStruct("pgrac PI writeback", wb_size(), &found);
	if (!found) {
		memset(wb_shared, 0, sizeof(*wb_shared));
		pg_atomic_init_u64(&wb_shared->local_revision, 1);
		wb_shared->bgwriter_procno = -1;
		SpinLockInit(&wb_shared->lock);
	}
}

void
cluster_pi_writeback_shmem_register_v1(void)
{
	static const ClusterShmemRegion region = { .name = "pgrac PI writeback",
											   .size_fn = wb_size,
											   .init_fn = wb_init,
											   .lwlock_count = 0,
											   .owner_subsys = "cluster_pi_writeback",
											   .reserved_flags = 0 };
	cluster_shmem_register_region(&region);
}

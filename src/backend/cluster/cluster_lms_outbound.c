/*-------------------------------------------------------------------------
 *
 * cluster_lms_outbound.c
 *	  pgrac DATA-plane outbound ring — spec-7.2 D4 (Q6-B twin ring).
 *
 *	  Backend-context producers of DATA-plane messages (GCS block
 *	  REQUEST / INVALIDATE) stage frames here;  the LMS data-plane loop
 *	  drains and sends them over its own fds.  This is the DATA twin of
 *	  the CONTROL-plane cluster_grd_outbound ring, kept to the same
 *	  minimal single-tail-FIFO semantics (Q6-B: one consumer, one lock,
 *	  no claim/compaction machinery — the r1-F3 argument against a
 *	  shared dual-reader ring).  Enqueue marks no LMON duty and wakes
 *	  LMS, not LMON.
 *
 *	  Ordering note (INV-7.2-DATA-FIFO): per-peer DATA frames keep a
 *	  single ordered stream because (a) this ring is FIFO, (b) LMS is
 *	  its only consumer, and (c) tier1 owns per-peer ordering below us —
 *	  an ADMITTED frame (send result DONE or WOULD_BLOCK) is delivered
 *	  in submission order by the tier1 outbound FIFO, and a REFUSED
 *	  frame (NOT_ADMITTED) is retained here ahead of anything newer for
 *	  the same peer (GCS serve-stall round-5 ownership contract).
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_lms_outbound.c
 *
 * NOTES
 *	  This is a pgrac-original file.  Compiled only in --enable-cluster
 *	  builds.  Spec: spec-7.2-ic-data-plane-decoupling.md (D4).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_gcs_block.h" /* GcsBlockRequestPayload (pre-send hook) */
#include "cluster/cluster_guc.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_ic.h"
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_ic_tier1.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_semantic_survivor_close.h"
#include "cluster/cluster_sf_dep.h"
#include "miscadmin.h"
#include "portability/instr_time.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/elog.h"

#ifdef USE_PGRAC_CLUSTER

#define PGRAC_LMS_OUTBOUND_CAPACITY 256
#define PGRAC_LMS_OUTBOUND_PAYLOAD_MAX RESOURCE_X_PROOF_V1_BYTES
/* Ordinary full-E requests may not consume the last original single-frame
 * completion position. ACK/DONE/SEAL and retained intents keep full intake;
 * their exact owners retain responsibility if even that position is busy. */
#define PGRAC_LMS_OUTBOUND_COMPLETION_RESERVE 1
#define PGRAC_LMS_RESOURCE_X_PROBE_BUDGET 4
#define PGRAC_LMS_RESOURCE_X_CALLS_PER_TICK 16

typedef enum ClusterLmsOutboundKind {
	CLUSTER_LMS_OUTBOUND_FRAME = 0,
	CLUSTER_LMS_OUTBOUND_ZERO_BLOCK_REPLY = 1,
	CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY = 2,
	CLUSTER_LMS_OUTBOUND_RESOURCE_X_INTENT = 3,
	CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING = 4,
	CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_READY = 5,
	CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_CANCELLED = 6,
	CLUSTER_LMS_OUTBOUND_RESOURCE_X_REQUESTER = 7,
	CLUSTER_LMS_OUTBOUND_BLOCK_REQUEST = 8
} ClusterLmsOutboundKind;

typedef struct ClusterLmsOutboundSlot {
	uint32 dest_node_id;
	uint8 msg_type;
	uint8 kind;
	uint16 payload_len;
	uint32 required_capability;
	uint32 connection_generation;
	uint64 deadline_us;
	BufferTag local_tag;
	uint64 local_slot_cookie;
	uint64 local_own_generation;
	uint64 local_reservation_token;
	/* Qualification of an unadmitted frame/request, never a wire proof. */
	uint64 frame_epoch;
	uint64 request_membership_generation;
	uint64 request_stream_generation;
	uint8 payload[PGRAC_LMS_OUTBOUND_PAYLOAD_MAX];
} ClusterLmsOutboundSlot;

StaticAssertDecl(PGRAC_LMS_OUTBOUND_PAYLOAD_MAX >= RESOURCE_X_PROOF_V1_BYTES,
				 "LMS outbound slot must hold a Resource-X proof ACK");
StaticAssertDecl(sizeof(ClusterLmsOutboundSlot) == 408,
				 "LMS outbound slot capability guard layout changed");

typedef struct ClusterLmsZeroBlockReplyWire {
	GcsBlockReplyHeader header;
	char block_data[GCS_BLOCK_DATA_SIZE];
} ClusterLmsZeroBlockReplyWire;

StaticAssertDecl(sizeof(ClusterLmsZeroBlockReplyWire) == GCS_BLOCK_REPLY_PAYLOAD_TOTAL_SIZE,
				 "staged zero-block reply must preserve the GCS reply wire size");

typedef struct ClusterLmsOutboundState {
	ConditionVariable space_cv; /* native consumer release, no network retry */
	uint32 head; /* next slot to fill */
	uint32 tail; /* next slot to drain */
	uint32 count;
	uint32 draining; /* reserved until this consumer returns retained frames */
	uint64 next_remote_s_cookie;
	ClusterLmsOutboundSlot ring[PGRAC_LMS_OUTBOUND_CAPACITY];
} ClusterLmsOutboundState;

typedef struct ClusterLmsOutboundSharedState {
	pg_atomic_uint64 resource_x_transport_mutation_sequence;
	ClusterLmsOutboundState rings[CLUSTER_LMS_MAX_WORKERS];
} ClusterLmsOutboundSharedState;

/*
 * spec-7.3 D4 — one ring per DATA worker channel.  rings[0] is worker 0 (the
 * spec-7.2 ring; lms_workers=1 uses only it — byte-identical), rings[c] is
 * worker c.  Sizing is the compile-time cap (CLUSTER_LMS_MAX_WORKERS); the
 * live count follows cluster.lms_workers.  Each ring keeps the Q6-B single-
 * consumer single-tail FIFO semantics, and each has its own lock so worker c
 * drains rings[c] without contending on the other workers.
 */
static ClusterLmsOutboundSharedState *cluster_lms_outbound_shared = NULL;
static ClusterLmsOutboundState *cluster_lms_outbound_rings = NULL;
static LWLock *cluster_lms_outbound_locks[CLUSTER_LMS_MAX_WORKERS];

#define OB_RING(w) (&cluster_lms_outbound_rings[(w)])
#define OB_LOCK(w) (cluster_lms_outbound_locks[(w)])

static Size
cluster_lms_outbound_shmem_size(void)
{
	return MAXALIGN(sizeof(ClusterLmsOutboundSharedState));
}

static void
cluster_lms_outbound_shmem_init(void)
{
	bool found;
	int i;

	cluster_lms_outbound_shared = (ClusterLmsOutboundSharedState *)ShmemInitStruct(
		"pgrac cluster lms data outbound", cluster_lms_outbound_shmem_size(), &found);
	cluster_lms_outbound_rings = cluster_lms_outbound_shared->rings;
	if (!found) {
		memset(cluster_lms_outbound_shared, 0, sizeof(*cluster_lms_outbound_shared));
		pg_atomic_init_u64(&cluster_lms_outbound_shared->resource_x_transport_mutation_sequence, 1);
		for (i = 0; i < CLUSTER_LMS_MAX_WORKERS; i++)
			ConditionVariableInit(&cluster_lms_outbound_shared->rings[i].space_cv);
	}

	if (!IsBootstrapProcessingMode())
		for (i = 0; i < CLUSTER_LMS_MAX_WORKERS; i++)
			cluster_lms_outbound_locks[i]
				= &(GetNamedLWLockTranche("ClusterLmsDataOutbound"))[i].lock;
}

static const ClusterShmemRegion cluster_lms_outbound_region = {
	.name = "pgrac cluster lms data outbound",
	.size_fn = cluster_lms_outbound_shmem_size,
	.init_fn = cluster_lms_outbound_shmem_init,
	.lwlock_count = CLUSTER_LMS_MAX_WORKERS,
	.owner_subsys = "cluster_lms_outbound",
	.reserved_flags = 0,
};

/* Every physical Resource-X owner transition advances one shared witness
 * while its owning ring is held EXCLUSIVE.  The sequence is local shared
 * memory evidence for R10's optimistic snapshot, not wire or authority. */
static bool
lms_outbound_resource_x_transport_mutation_mark(void)
{
	uint64 current;

	Assert(cluster_lms_outbound_shared != NULL);
	current
		= pg_atomic_read_u64(&cluster_lms_outbound_shared->resource_x_transport_mutation_sequence);
	for (;;) {
		if (current == 0 || current == UINT64_MAX)
			return false;
		if (pg_atomic_compare_exchange_u64(
				&cluster_lms_outbound_shared->resource_x_transport_mutation_sequence, &current,
				current + 1))
			return true;
	}
}


/* Type 50 reports the holder's irreversible X->N handoff; types 51-56 drive
 * the resulting X grant to completion.  None may cross the final DATA
 * transport boundary while the protocol runtime or node write authority is
 * closed.  Admission/cancel/drain traffic remains independently routable. */
void
cluster_lms_outbound_shmem_register(void)
{
	cluster_shmem_register_region(&cluster_lms_outbound_region);
}

/* Named-tranche request (process_shmem_requests window;  I15 pattern). */
void
cluster_lms_outbound_request_lwlocks(void)
{
	RequestNamedLWLockTranche("ClusterLmsDataOutbound", CLUSTER_LMS_MAX_WORKERS);
}

/*
 * cluster_lms_outbound_enqueue — stage one DATA-plane frame for LMS.
 *
 *	Returns false on full ring / oversized payload / pre-shmem call;
 *	callers treat false as WOULD_BLOCK (retry via the normal request
 *	retry machinery).  Publish-before-signal: the slot is visible
 *	before the LMS wakeup fires.
 */
static ClusterLmsEnqueueResult
lms_outbound_enqueue_internal(int worker_id, uint8 msg_type, uint32 dest_node_id,
							  const void *payload, uint16 payload_len, uint32 required_capability,
							  uint32 connection_generation, const uint64 *first_reference_epoch)
{
	ClusterLmsOutboundState *ring;
	LWLock *lock;
	ClusterLmsOutboundSlot *slot;
	bool block_request = false;
	uint64 frame_epoch = 0;
	uint64 membership_generation = 0;
	uint64 stream_generation = 0;

	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS)
		return CLUSTER_LMS_ENQUEUE_INVALID;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
	if (payload_len > PGRAC_LMS_OUTBOUND_PAYLOAD_MAX)
		return CLUSTER_LMS_ENQUEUE_INVALID;
	/* A PRE2 local request may precede the first DATA HELLO. Bind the
	 * membership owner's non-reusable cut now, including both admitted
	 * incarnations; an unknown cut cannot qualify a delayed physical send.
	 * Forwarded requests and other transports keep their existing owners. */
	if (cluster_shared_config && cluster_interconnect_tier == CLUSTER_IC_TIER_1
		&& msg_type == PGRAC_IC_MSG_GCS_BLOCK_REQUEST
		&& payload_len == sizeof(GcsBlockRequestPayload) && payload != NULL
		&& (int32)dest_node_id != cluster_node_id) {
		GcsBlockRequestPayload request;

		memcpy(&request, payload, sizeof(request));
		if (request.sender_node == cluster_node_id) {
			membership_generation = cluster_membership_cut_generation();
			if (dest_node_id >= CLUSTER_MAX_NODES || request.request_id == 0
				|| request.requester_backend_id <= 0 || membership_generation == 0
				|| request.epoch != cluster_epoch_get_current()
				|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
				|| cluster_membership_get_state((int32)dest_node_id) != CLUSTER_MEMBER_MEMBER
				|| cluster_membership_get_last_admitted_incarnation(cluster_node_id) == 0
				|| cluster_membership_get_last_admitted_incarnation((int32)dest_node_id) == 0)
				return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
			stream_generation
				= cluster_ic_tier1_resource_x_stream_generation((int32)dest_node_id, worker_id);
			if (!cluster_membership_cut_generation_current(membership_generation)
				|| request.epoch != cluster_epoch_get_current())
				return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
			block_request = true;
		}
	}
	/* A plain DATA payload is wrapped only at send time. Keep its original
	 * execution cut here so a reconnect cannot restamp a retained old frame
	 * with a later epoch. INITIAL epoch zero is valid within the same cut. */
	if (!block_request && cluster_shared_config && cluster_interconnect_tier == CLUSTER_IC_TIER_1) {
		frame_epoch = cluster_epoch_get_current();
		membership_generation = cluster_membership_cut_generation();
		if (membership_generation == 0)
			return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
		if (dest_node_id < CLUSTER_MAX_NODES)
			stream_generation
				= cluster_ic_tier1_resource_x_stream_generation((int32)dest_node_id, worker_id);
		if (!cluster_membership_cut_generation_current(membership_generation)
			|| frame_epoch != cluster_epoch_get_current())
			return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
	}

	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);

	LWLockAcquire(lock, LW_EXCLUSIVE);
	/* Linearize a new physical request after the last lock wait. From here
	 * to publication the ring stays exclusive; refusal owns no frame. */
	if (first_reference_epoch != NULL &&
		!cluster_semantic_survivor_reference_current(*first_reference_epoch)) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_REFERENCE_STALE;
	}
	if (ring->count + ring->draining >= PGRAC_LMS_OUTBOUND_CAPACITY) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_FULL;
	}
	slot = &ring->ring[ring->head];
	slot->dest_node_id = dest_node_id;
	slot->msg_type = msg_type;
	slot->kind = block_request ? (uint8)CLUSTER_LMS_OUTBOUND_BLOCK_REQUEST
							   : (uint8)CLUSTER_LMS_OUTBOUND_FRAME;
	slot->frame_epoch = frame_epoch;
	slot->request_membership_generation = membership_generation;
	slot->request_stream_generation = stream_generation;
	slot->payload_len = payload_len;
	slot->required_capability = required_capability;
	slot->connection_generation = connection_generation;
	if (payload_len > 0)
		memcpy(slot->payload, payload, payload_len);
	ring->head = (ring->head + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
	ring->count++;
	LWLockRelease(lock);

	cluster_lms_wakeup(worker_id);
	return CLUSTER_LMS_ENQUEUE_ADMITTED;
}

ClusterLmsEnqueueResult
cluster_lms_outbound_try_enqueue_reference(int worker_id, uint8 msg_type, uint32 dest_node_id,
										   const void *payload, uint16 payload_len,
										   const uint64 *first_reference_epoch)
{
	return lms_outbound_enqueue_internal(worker_id, msg_type, dest_node_id, payload, payload_len,
										 0, 0, first_reference_epoch);
}

ClusterLmsEnqueueResult
cluster_lms_outbound_try_enqueue(int worker_id, uint8 msg_type, uint32 dest_node_id,
								 const void *payload, uint16 payload_len)
{
	return cluster_lms_outbound_try_enqueue_reference(worker_id, msg_type, dest_node_id, payload,
													  payload_len, NULL);
}

bool
cluster_lms_outbound_enqueue(int worker_id, uint8 msg_type, uint32 dest_node_id,
							 const void *payload, uint16 payload_len)
{
	return cluster_lms_outbound_try_enqueue(worker_id, msg_type, dest_node_id, payload, payload_len)
		   == CLUSTER_LMS_ENQUEUE_ADMITTED;
}

/* PGRAC adaptation for a remote non-requester S holder.  The existing DATA
 * ring retains an immutable but unsendable status before the BufferDesc
 * transition.  The caller later flips that exact slot READY only after its
 * exact REVOKING S tuple commits to N, so the ring lock and content lock are
 * never nested.  This is process-local transport retention, not GRD or a
 * second authority registry. */
ClusterPcmOwnResult
cluster_lms_outbound_stage_resource_x_remote_s_status_exact(
	int worker_id, uint32 dest_node_id, const void *payload, uint16 payload_len,
	const ClusterPcmOwnSnapshot *expected_revoking, ClusterLmsRemoteSStatusHandle *handle_out)
{
	ClusterLmsOutboundState *ring;
	ClusterLmsOutboundSlot *slot;
	LWLock *lock;
	uint64 slot_cookie;
	uint32 slot_index;

	if (handle_out != NULL)
		memset(handle_out, 0, sizeof(*handle_out));
	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS
		|| dest_node_id >= RESOURCE_X_PROTOCOL_NODE_LIMIT || payload == NULL
		|| payload_len != RESOURCE_X_CONTROL_V1_BYTES || expected_revoking == NULL
		|| handle_out == NULL || expected_revoking->pcm_state != (uint8)PCM_STATE_S
		|| expected_revoking->flags != PCM_OWN_FLAG_REVOKING
		|| expected_revoking->reservation_token == 0
		|| expected_revoking->writer_activation_token != 0
		|| expected_revoking->resource_x_activation_generation != 0)
		return CLUSTER_PCM_OWN_INVALID;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return CLUSTER_PCM_OWN_NOT_READY;
	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);

	LWLockAcquire(lock, LW_EXCLUSIVE);
	if (ring->count + ring->draining >= PGRAC_LMS_OUTBOUND_CAPACITY) {
		LWLockRelease(lock);
		return CLUSTER_PCM_OWN_BUSY;
	}
	if (ring->next_remote_s_cookie == UINT64_MAX) {
		LWLockRelease(lock);
		return CLUSTER_PCM_OWN_EXHAUSTED;
	}
	slot_index = ring->head;
	slot_cookie = ++ring->next_remote_s_cookie;
	if (!lms_outbound_resource_x_transport_mutation_mark()) {
		LWLockRelease(lock);
		return CLUSTER_PCM_OWN_EXHAUSTED;
	}
	slot = &ring->ring[slot_index];
	memset(slot, 0, sizeof(*slot));
	slot->dest_node_id = dest_node_id;
	slot->msg_type = RESOURCE_X_MSG_BLOCKED_TO_N;
	slot->kind = (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING;
	slot->payload_len = payload_len;
	slot->local_tag = expected_revoking->tag;
	slot->local_slot_cookie = slot_cookie;
	slot->local_own_generation = expected_revoking->generation;
	slot->local_reservation_token = expected_revoking->reservation_token;
	memcpy(slot->payload, payload, payload_len);
	ring->head = (ring->head + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
	ring->count++;
	handle_out->worker_id = worker_id;
	handle_out->slot_index = slot_index;
	handle_out->tag = expected_revoking->tag;
	handle_out->slot_cookie = slot_cookie;
	handle_out->own_generation = expected_revoking->generation;
	handle_out->reservation_token = expected_revoking->reservation_token;
	LWLockRelease(lock);

	return CLUSTER_PCM_OWN_OK;
}

static bool
lms_outbound_remote_s_status_handle_exact(const ClusterLmsOutboundSlot *slot,
										  const ClusterLmsRemoteSStatusHandle *handle)
{
	return slot != NULL && handle != NULL && handle->slot_cookie != 0
		   && handle->reservation_token != 0 && slot->msg_type == RESOURCE_X_MSG_BLOCKED_TO_N
		   && slot->payload_len == RESOURCE_X_CONTROL_V1_BYTES
		   && slot->local_slot_cookie == handle->slot_cookie
		   && slot->local_own_generation == handle->own_generation
		   && slot->local_reservation_token == handle->reservation_token
		   && BufferTagsEqual(&slot->local_tag, &handle->tag);
}

ClusterPcmOwnResult
cluster_lms_outbound_publish_resource_x_remote_s_status_exact(
	const ClusterLmsRemoteSStatusHandle *handle, const ClusterPcmOwnSnapshot *released_n)
{
	ClusterLmsOutboundState *ring;
	ClusterLmsOutboundSlot *slot;
	ClusterPcmOwnResult result = CLUSTER_PCM_OWN_STALE;
	LWLock *lock;

	if (handle == NULL || released_n == NULL || handle->worker_id < 0
		|| handle->worker_id >= CLUSTER_LMS_MAX_WORKERS
		|| handle->slot_index >= PGRAC_LMS_OUTBOUND_CAPACITY || handle->own_generation == UINT64_MAX
		|| released_n->pcm_state != (uint8)PCM_STATE_N || released_n->flags != 0
		|| released_n->generation != handle->own_generation + 1
		|| released_n->reservation_token != handle->reservation_token
		|| released_n->writer_activation_token != 0
		|| released_n->resource_x_activation_generation != 0
		|| !BufferTagsEqual(&released_n->tag, &handle->tag))
		return CLUSTER_PCM_OWN_STALE;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(handle->worker_id) == NULL)
		return CLUSTER_PCM_OWN_NOT_READY;
	ring = OB_RING(handle->worker_id);
	lock = OB_LOCK(handle->worker_id);

	LWLockAcquire(lock, LW_EXCLUSIVE);
	slot = &ring->ring[handle->slot_index];
	if (lms_outbound_remote_s_status_handle_exact(slot, handle)
		&& (slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING
			|| slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_READY)) {
		if (!lms_outbound_resource_x_transport_mutation_mark()) {
			LWLockRelease(lock);
			return CLUSTER_PCM_OWN_EXHAUSTED;
		}
		slot->kind = (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_READY;
		result = CLUSTER_PCM_OWN_OK;
	}
	LWLockRelease(lock);
	if (result == CLUSTER_PCM_OWN_OK)
		cluster_lms_wakeup(handle->worker_id);
	return result;
}

ClusterPcmOwnResult
cluster_lms_outbound_cancel_resource_x_remote_s_status_exact(
	const ClusterLmsRemoteSStatusHandle *handle)
{
	ClusterLmsOutboundState *ring;
	ClusterLmsOutboundSlot *slot;
	ClusterPcmOwnResult result = CLUSTER_PCM_OWN_STALE;
	LWLock *lock;

	if (handle == NULL || handle->worker_id < 0 || handle->worker_id >= CLUSTER_LMS_MAX_WORKERS
		|| handle->slot_index >= PGRAC_LMS_OUTBOUND_CAPACITY || handle->slot_cookie == 0
		|| handle->reservation_token == 0)
		return CLUSTER_PCM_OWN_INVALID;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(handle->worker_id) == NULL)
		return CLUSTER_PCM_OWN_NOT_READY;
	ring = OB_RING(handle->worker_id);
	lock = OB_LOCK(handle->worker_id);

	LWLockAcquire(lock, LW_EXCLUSIVE);
	slot = &ring->ring[handle->slot_index];
	if (slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING
		&& lms_outbound_remote_s_status_handle_exact(slot, handle)) {
		if (!lms_outbound_resource_x_transport_mutation_mark()) {
			LWLockRelease(lock);
			return CLUSTER_PCM_OWN_EXHAUSTED;
		}
		slot->kind = (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_CANCELLED;
		result = CLUSTER_PCM_OWN_OK;
	}
	LWLockRelease(lock);
	if (result == CLUSTER_PCM_OWN_OK)
		cluster_lms_wakeup(handle->worker_id);
	return result;
}

/* Stage a wire-version-sensitive frame for one exact HELLO-authenticated
 * connection.  The reliable protocol leg remains outside this ring, so a
 * drain-side guard failure may consume this stale copy and let the periodic
 * producer reconstruct the correct wire version. */
bool
cluster_lms_outbound_enqueue_cap_bound(int worker_id, uint8 msg_type, uint32 dest_node_id,
									   const void *payload, uint16 payload_len,
									   uint32 required_capability, uint32 connection_generation)
{
	if (required_capability == 0 || dest_node_id >= CLUSTER_MAX_NODES)
		return false;
	return lms_outbound_enqueue_internal(worker_id, msg_type, dest_node_id, payload, payload_len,
										 required_capability, connection_generation, NULL)
		   == CLUSTER_LMS_ENQUEUE_ADMITTED;
}

static uint64
lms_outbound_monotonic_us(void)
{
	instr_time now;

	INSTR_TIME_SET_CURRENT(now);
	return (uint64)INSTR_TIME_GET_MICROSEC(now);
}

static bool
lms_outbound_resource_x_intent_valid(const ResourceXIntentSlot *intent)
{
	if (intent == NULL || intent->logical_generation == 0
		|| intent->logical_generation == UINT64_MAX || intent->authority_generation == 0
		|| intent->authority_generation == UINT64_MAX || intent->first_armed_us == 0
		|| intent->first_armed_us == UINT64_MAX
		|| intent->destination_node >= RESOURCE_X_PROTOCOL_NODE_LIMIT
		|| intent->state != RESOURCE_X_INTENT_SLOT_ARMED
		|| intent->body.owner_node >= RESOURCE_X_PROTOCOL_NODE_LIMIT || intent->body.reserved != 0)
		return false;
	switch ((ResourceXIntentOwnerKind)intent->body.owner_kind) {
	case RESOURCE_X_INTENT_OWNER_MASTER_BLOCK:
		return (intent->payload_bytes == RESOURCE_X_CONTROL_V1_BYTES
				|| intent->payload_bytes == RESOURCE_X_DECISION_V4_BYTES)
			   && intent->kind == RESOURCE_X_WIRE_BLOCK_TO_N
			   && intent->body.owner_generation == intent->logical_generation
			   && intent->body.owner_index == intent->destination_node
			   && (intent->payload_bytes == RESOURCE_X_DECISION_V4_BYTES
				   || intent->body.assertion.requester_node != (int32)intent->destination_node);
	case RESOURCE_X_INTENT_OWNER_HOLDER_STATUS:
		return (((intent->payload_bytes == RESOURCE_X_CONTROL_V1_BYTES
				 || intent->payload_bytes == RESOURCE_X_PROOF_V1_BYTES)
				&& (intent->kind == RESOURCE_X_WIRE_BLOCKED_TO_N
					|| intent->kind == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2))
				|| ((intent->payload_bytes == RESOURCE_X_WITNESS_V4_BYTES
					 || intent->payload_bytes == RESOURCE_X_SOURCE_WITNESS_V4_BYTES)
					&& intent->kind == RESOURCE_X_WIRE_BLOCKED_TO_N)
				|| (intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES
					&& intent->kind == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2))
			   && intent->body.owner_generation == intent->logical_generation
			   && intent->body.owner_index == 0;
	case RESOURCE_X_INTENT_OWNER_HOLDER_IMAGE:
		return (((intent->payload_bytes == RESOURCE_X_IMAGE_V2_BYTES
				  || intent->payload_bytes == RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES)
				 && intent->kind == RESOURCE_X_WIRE_IMAGE_ENVELOPE)
				|| (intent->payload_bytes == RESOURCE_X_WITNESS_V4_BYTES
					&& intent->kind == RESOURCE_X_WIRE_BLOCKED_TO_N))
			   && intent->body.assertion.requester_node == (int32)intent->destination_node
			   && intent->body.owner_generation == intent->logical_generation
			   && intent->body.owner_index == 0;
	case RESOURCE_X_INTENT_OWNER_MASTER_GRANT:
		return ((intent->kind == RESOURCE_X_WIRE_AUTHORITY_GRANT
				&& (intent->payload_bytes == RESOURCE_X_PROOF_V1_BYTES
					|| intent->payload_bytes == RESOURCE_X_DECISION_V4_BYTES))
			   || (intent->kind == RESOURCE_X_WIRE_INSTALL_SETTLEMENT
				&& (intent->payload_bytes == RESOURCE_X_COMPLETE_V5_BYTES
					|| intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES)))
			   && intent->body.assertion.requester_node == (int32)intent->destination_node
			   && intent->body.owner_generation == intent->authority_generation
			   && intent->body.owner_index == 0;
	case RESOURCE_X_INTENT_OWNER_REQUESTER_SETTLEMENT:
		return (intent->payload_bytes == RESOURCE_X_SHORT_V1_BYTES
				|| intent->payload_bytes == RESOURCE_X_COMPLETE_V5_BYTES
				|| intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES)
			   && intent->kind == RESOURCE_X_WIRE_INSTALL_SETTLEMENT
			   && intent->body.assertion.requester_node == (int32)intent->body.owner_node
			   && intent->body.owner_generation == intent->logical_generation
			   && intent->body.owner_index == 0;
	case RESOURCE_X_INTENT_OWNER_HOLDER_RELEASE:
		return (intent->payload_bytes == RESOURCE_X_PROOF_V1_BYTES
				|| intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES)
			   && intent->kind == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2
			   && intent->body.assertion.requester_node != (int32)intent->destination_node
			   && intent->body.owner_generation == intent->logical_generation
			   && intent->body.owner_index == 0;
	default:
		return false;
	}
}

static uint8
lms_outbound_resource_x_intent_msg_type(const ResourceXIntentSlot *intent)
{
	if (intent == NULL)
		return 0;
	switch ((ResourceXWireKind)intent->kind) {
	case RESOURCE_X_WIRE_BLOCK_TO_N:
	case RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2:
		return RESOURCE_X_MSG_BLOCK_TO_N;
	case RESOURCE_X_WIRE_BLOCKED_TO_N:
	case RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2:
		return RESOURCE_X_MSG_BLOCKED_TO_N;
	case RESOURCE_X_WIRE_AUTHORITY_GRANT:
	case RESOURCE_X_WIRE_IMAGE_ENVELOPE:
		return RESOURCE_X_MSG_IMAGE_OR_GRANT;
	case RESOURCE_X_WIRE_INSTALL_SETTLEMENT:
		return RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	default:
		return 0;
	}
}

/* The semantic owner still supplies the immutable body and native proof.
 * Match its complete conditional frame to this physical claim before the
 * only mutable field (the enclosing DATA sender) is rebound. A valid codec
 * frame alone cannot redirect a different original owner or destination. */
static bool
lms_outbound_resource_x_intent_payload_valid(const ResourceXIntentSlot *intent,
											   const uint8 *payload)
{
	ResourceXDecodedFrame frame;
	ResourceXWireReject reject;
	const ResourceXDecodedAcquireDecision *decision;
	const ResourceXDecodedCommon *common;

	if (intent->payload_bytes != RESOURCE_X_DECISION_V4_BYTES
		&& intent->payload_bytes != RESOURCE_X_WITNESS_V4_BYTES
		&& intent->payload_bytes != RESOURCE_X_SOURCE_WITNESS_V4_BYTES
		&& intent->payload_bytes != RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES
		&& intent->payload_bytes != RESOURCE_X_COMPLETE_V5_BYTES
		&& intent->payload_bytes != RESOURCE_X_SOURCE_COMPLETE_V11_BYTES)
		return true; /* Original non-conditional producers keep their gates. */
	if (intent->body.owner_node != (uint32)cluster_node_id
		|| !cluster_resource_x_wire_decode(lms_outbound_resource_x_intent_msg_type(intent),
			payload, intent->payload_bytes, &frame, &reject)
		|| !frame.has_acquire_decision || frame.kind != intent->kind)
		return false;
	common = &frame.common;
	if (!BufferTagsEqual(&common->logical_assertion.resource, &intent->body.assertion.resource)
		|| common->logical_assertion.requester_node != intent->body.assertion.requester_node
		|| common->assertion_sequence != intent->logical_generation
		|| common->authority_generation != intent->authority_generation)
		return false;
	if (intent->payload_bytes == RESOURCE_X_COMPLETE_V5_BYTES
		|| intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES) {
		decision = &frame.body.acquire_completion.decision;
		if (frame.kind == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2)
			return intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES
				&& intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_HOLDER_RELEASE
				&& decision->master_node == (int32)intent->body.owner_node
				&& common->action_node == (int32)intent->destination_node;
		if (frame.kind == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2)
			return intent->payload_bytes == RESOURCE_X_SOURCE_COMPLETE_V11_BYTES
				&& intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_HOLDER_STATUS
				&& common->action_node == (int32)intent->body.owner_node
				&& decision->master_node == (int32)intent->destination_node;
		if (intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_MASTER_GRANT)
			return (common->outcome == RESOURCE_X_OUTCOME_DUPLICATE
					|| common->outcome == RESOURCE_X_OUTCOME_QUIET_RETIRED
					|| common->outcome == RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED)
				&& common->action_node == (int32)intent->body.owner_node
				&& decision->master_node == (int32)intent->body.owner_node
				&& common->logical_assertion.requester_node == (int32)intent->destination_node;
		return intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_REQUESTER_SETTLEMENT
			&& (common->outcome == RESOURCE_X_OUTCOME_OK
				|| common->outcome == RESOURCE_X_OUTCOME_QUIET
				|| common->outcome == RESOURCE_X_OUTCOME_QUIET_NO_IMAGE)
			&& common->action_node == (int32)intent->body.owner_node
			&& decision->master_node == (int32)intent->destination_node;
	}
	if (intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_MASTER_BLOCK
		|| intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_MASTER_GRANT) {
		decision = &frame.body.acquire_decision;
		return decision->master_node == (int32)intent->body.owner_node
			&& common->action_node == (int32)intent->destination_node;
	}
	decision = frame.kind == RESOURCE_X_WIRE_IMAGE_ENVELOPE
		? &frame.body.acquire_image.source.decision : &frame.body.acquire_witness.decision;
	if (common->action_node != (int32)intent->body.owner_node)
		return false;
	if (intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_HOLDER_STATUS)
		return decision->master_node == (int32)intent->destination_node;
	return intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_HOLDER_IMAGE
		&& common->logical_assertion.requester_node == (int32)intent->destination_node;
}

static bool
lms_outbound_resource_x_intent_identity_equal(const ResourceXIntentSlot *left,
											  const ResourceXIntentSlot *right)
{
	return left != NULL && right != NULL && left->logical_generation == right->logical_generation
		   && left->authority_generation == right->authority_generation
		   && left->first_armed_us == right->first_armed_us
		   && left->destination_node == right->destination_node
		   && left->payload_bytes == right->payload_bytes && left->kind == right->kind
		   && memcmp(&left->body, &right->body, sizeof(left->body)) == 0;
}

ClusterLmsEnqueueResult
cluster_lms_outbound_enqueue_resource_x_intent(int worker_id, const ResourceXIntentSlot *intent,
											   uint32 connection_generation, uint64 deadline_us)
{
	ClusterLmsOutboundState *ring;
	ClusterLmsOutboundSlot *slot;
	LWLock *lock;
	uint64 now_us;

	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS || connection_generation == 0
		|| deadline_us == 0 || !lms_outbound_resource_x_intent_valid(intent)
		|| cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return CLUSTER_LMS_ENQUEUE_INVALID;
	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);
	now_us = lms_outbound_monotonic_us();
	if (now_us == 0)
		return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;

	/* Publish the ring slot only after the exact semantic owner changes to
	 * STAGED.  Holding the ring lock across that owner mutation prevents a
	 * concurrently polling destination worker from consuming an ARMED slot
	 * before the transition becomes visible. */
	LWLockAcquire(lock, LW_EXCLUSIVE);
	if (ring->count + ring->draining >= PGRAC_LMS_OUTBOUND_CAPACITY) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_FULL;
	}
	slot = &ring->ring[ring->head];
	memset(slot, 0, sizeof(*slot));
	slot->dest_node_id = intent->destination_node;
	slot->msg_type = lms_outbound_resource_x_intent_msg_type(intent);
	slot->kind = (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_INTENT;
	slot->payload_len = sizeof(*intent);
	slot->required_capability = PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;
	slot->connection_generation = connection_generation;
	slot->deadline_us = deadline_us;
	memcpy(slot->payload, intent, sizeof(*intent));
	if (!lms_outbound_resource_x_transport_mutation_mark()) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
	}
	{
		ResourceXIntentResult stage_result;
		ResourceXIntentSlot staged;

		stage_result = cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
			intent, now_us, &staged);
		if (stage_result != RESOURCE_X_INTENT_STAGED) {
			memset(slot, 0, sizeof(*slot));
			LWLockRelease(lock);
			return stage_result == RESOURCE_X_INTENT_NOT_DUE ? CLUSTER_LMS_ENQUEUE_NOT_DUE
															 : CLUSTER_LMS_ENQUEUE_INVALID;
		}
		/* The ring carries the acquired episode, not the pre-stage snapshot. */
		memcpy(slot->payload, &staged, sizeof(staged));
	}
	ring->head = (ring->head + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
	ring->count++;
	LWLockRelease(lock);
	cluster_lms_wakeup(worker_id);
	return CLUSTER_LMS_ENQUEUE_ADMITTED;
}

/* Only a foreground producer may sleep: DATA workers release this original
 * capacity and broadcast space_cv after their retained frames are requeued.
 * Enroll before checking; response periods only check shutdown/membership. */
static bool
lms_outbound_wait_capacity(int worker, uint64 epoch, uint32 headroom)
{
	ClusterLmsOutboundState *ring;
	volatile bool ready = false;
	uint32 limit;
	if (worker < 0 || worker >= CLUSTER_LMS_MAX_WORKERS || OB_LOCK(worker) == NULL
		|| cluster_lms_outbound_rings == NULL || MyBackendType != B_BACKEND
		|| headroom >= PGRAC_LMS_OUTBOUND_CAPACITY)
		return false;
	limit = PGRAC_LMS_OUTBOUND_CAPACITY - headroom;
	ring = OB_RING(worker);
	ConditionVariablePrepareToSleep(&ring->space_cv);
	PG_TRY();
	{
		for (;;) {
			cluster_pcm_lock_check_shutdown_wait();
			if (cluster_epoch_get_current() != epoch)
				break;
			LWLockAcquire(OB_LOCK(worker), LW_SHARED);
			ready = ring->count < limit && ring->draining < limit - ring->count;
			LWLockRelease(OB_LOCK(worker));
			if (ready)
				break;
			(void)ConditionVariableTimedSleep(&ring->space_cv, 1000,
				WAIT_EVENT_GCS_BLOCK_SHIP_WAIT);
		}
	}
	PG_FINALLY();
	{
		ConditionVariableCancelSleep();
	}
	PG_END_TRY();
	return ready;
}

/* Reserve both ASSERT and optional LOCAL_PROOF before publishing either.
 * The descriptor shares SD-90's exact tail/FIFO callbacks but is not a
 * retained authority intent. The semantic round owns reconstruction. */
ClusterLmsEnqueueResult
cluster_lms_outbound_enqueue_resource_x_requester(int32 master,
												  const ResourceXDecodedFrame *control,
												  const ResourceXDecodedFrame *proof)
{
	uint8 payload[2][RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 length[2] = { 0, 0 };
	ResourceXWireReject reject;
	ResourceXIntentSlot ticket;
	ResourceXIntentResult result;
	ClusterLmsOutboundState *ring;
	LWLock *lock;
	uint32 count = proof == NULL ? 1 : 2;
	uint32 limit;
	uint64 now_us = lms_outbound_monotonic_us();
	int worker;
	if (master < 0 || master >= RESOURCE_X_PROTOCOL_NODE_LIMIT || control == NULL
		|| (control->kind != RESOURCE_X_WIRE_PREASSERT_BOOTSTRAP
			&& control->kind != RESOURCE_X_WIRE_ASSERT_X)
		|| (proof != NULL
			&& (control->has_acquire_intent || control->kind != RESOURCE_X_WIRE_ASSERT_X
				|| proof->kind != RESOURCE_X_WIRE_LOCAL_PROOF_DECLARATION))
		|| !cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, control, payload[0],
										   sizeof(payload[0]), &length[0], &reject)
		|| length[0] != (control->has_acquire_intent
			? RESOURCE_X_ACQUIRE_V3_BYTES : RESOURCE_X_CONTROL_V1_BYTES)
		|| (proof != NULL
			&& (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, proof, payload[1],
												sizeof(payload[1]), &length[1], &reject)
				|| length[1] != RESOURCE_X_SHORT_V1_BYTES)))
		return CLUSTER_LMS_ENQUEUE_INVALID;
	if (proof != NULL) {
		ResourceXDecodedCommon expected = control->common, actual = proof->common;
		expected.observed_mode = actual.observed_mode;
		expected.outcome = RESOURCE_X_OUTCOME_OK;
		expected.semantic_crc32c = actual.semantic_crc32c = 0;
		if (memcmp(&expected, &actual, sizeof(expected)) != 0)
			return CLUSTER_LMS_ENQUEUE_INVALID;
	}
	worker = cluster_lms_shard_for_tag(&control->common.logical_assertion.resource,
									   cluster_lms_workers);
	if (worker < 0 || worker >= CLUSTER_LMS_MAX_WORKERS || cluster_lms_outbound_rings == NULL
		|| OB_LOCK(worker) == NULL || now_us == 0 || now_us == UINT64_MAX)
		return CLUSTER_LMS_ENQUEUE_INVALID;
	lock = OB_LOCK(worker);
	ring = OB_RING(worker);
	limit = PGRAC_LMS_OUTBOUND_CAPACITY
		- (control->has_acquire_intent ? PGRAC_LMS_OUTBOUND_COMPLETION_RESERVE : 0);
	LWLockAcquire(lock, LW_EXCLUSIVE);
	if (ring->count > limit - count || ring->draining > limit - count - ring->count) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_FULL;
	}
	if (!lms_outbound_resource_x_transport_mutation_mark()) {
		LWLockRelease(lock);
		return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
	}
	result = cluster_pcm_lock_resource_x_requester_send_begin_exact(control, master, count, now_us,
																	&ticket);
	if (result != RESOURCE_X_INTENT_STAGED) {
		LWLockRelease(lock);
		return result == RESOURCE_X_INTENT_NOT_DUE ? CLUSTER_LMS_ENQUEUE_NOT_DUE
												   : CLUSTER_LMS_ENQUEUE_INVALID;
	}
	for (uint32 i = 0; i < count; i++) {
		ClusterLmsOutboundSlot *slot = &ring->ring[ring->head];
		memset(slot, 0, sizeof(*slot));
		ticket.body.owner_index = i;
		ticket.payload_bytes = length[i];
		slot->kind = CLUSTER_LMS_OUTBOUND_RESOURCE_X_REQUESTER;
		slot->msg_type = RESOURCE_X_MSG_ASSERT_X;
		slot->dest_node_id = master;
		slot->payload_len = sizeof(ticket) + length[i];
		slot->required_capability = PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;
		slot->connection_generation = control->common.sender_connection_generation;
		memcpy(slot->payload, &ticket, sizeof(ticket));
		memcpy(slot->payload + sizeof(ticket), payload[i], length[i]);
		ring->head = (ring->head + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
		ring->count++;
	}
	LWLockRelease(lock);
	cluster_lms_wakeup(worker);
	return CLUSTER_LMS_ENQUEUE_ADMITTED;
}

/* The caller retains its original round and pinned native reservation.
 * Capture precedes the original ring/entry handoff; admission there owns the
 * one physical request, not a grant, image installation or local completion. */
ClusterLmsEnqueueResult
cluster_lms_outbound_enqueue_resource_x_acquire(
	int32 master, const ResourceXDecodedFrame *prepared, BufferDesc *buf,
	const ClusterPcmOwnSnapshot *base, uint64 reservation_token, uint8 path,
	uint8 requested_mode, const ClusterSemanticAdmissionToken *admission)
{
	ResourceXDecodedFrame frame;
	ClusterPcmOwnResult result;
	ClusterLmsEnqueueResult enqueued;
	ResourceXDecodedAcquireIntent checked;
	int worker;

	if (prepared == NULL || buf == NULL || base == NULL || admission == NULL
		|| master < 0 || master >= RESOURCE_X_PROTOCOL_NODE_LIMIT
		|| (requested_mode != PCM_STATE_S && requested_mode != PCM_STATE_X)
		|| (path != RESOURCE_X_ACQUIRE_FIRST_FILL && path != RESOURCE_X_ACQUIRE_RESIDENT)
		|| prepared->kind != RESOURCE_X_WIRE_PREASSERT_BOOTSTRAP
		|| prepared->payload_bytes != RESOURCE_X_CONTROL_V1_BYTES
		|| prepared->has_acquire_intent || prepared->has_acquire_decision
		|| prepared->blocked_has_remote_proof
		|| (prepared->common.flags != 0
			&& prepared->common.flags != RESOURCE_X_COMMON_FLAG_REMOTE_ADMISSION)
		|| prepared->common.base_authority_generation != 0
		|| prepared->common.authority_generation != 0
		|| prepared->common.outcome != RESOURCE_X_OUTCOME_NONE
		|| prepared->common.observed_mode != PCM_STATE_N
		|| prepared->common.target_mode != PCM_STATE_X
		|| prepared->common.action_node != cluster_node_id
		|| prepared->common.logical_assertion.requester_node != cluster_node_id
		|| !BufferTagsEqual(&prepared->common.logical_assertion.resource, &base->tag))
		return CLUSTER_LMS_ENQUEUE_INVALID;
	/* No provider, raw entry reference or ring wait crosses a content lock.
	 * The caller keeps its original pin/GP; this function never retires it. */
	if (LWLockHeldByMe(BufferDescriptorGetContentLock(buf)))
		return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;

	memset(&frame, 0, sizeof(frame));
	frame.kind = RESOURCE_X_WIRE_ASSERT_X;
	frame.payload_bytes = RESOURCE_X_ACQUIRE_V3_BYTES;
	frame.has_acquire_intent = true;
	frame.common = prepared->common;
	frame.common.observed_mode = base->pcm_state;
	frame.common.target_mode = requested_mode;
	frame.common.flags = 0;
	frame.common.semantic_crc32c = 0;
	result = cluster_bufmgr_pcm_own_acquire_intent_exact(buf, base, reservation_token,
		path, admission, NULL, &frame.body.acquire_intent);
	if (result != CLUSTER_PCM_OWN_OK)
		return result == CLUSTER_PCM_OWN_BUSY || result == CLUSTER_PCM_OWN_NOT_READY
			? CLUSTER_LMS_ENQUEUE_UNAVAILABLE : CLUSTER_LMS_ENQUEUE_INVALID;
	worker = cluster_lms_shard_for_tag(&frame.common.logical_assertion.resource, cluster_lms_workers);
	for (;;) {
		ResourceXIntentResult observed;

		enqueued = cluster_lms_outbound_enqueue_resource_x_requester(master, &frame, NULL);
		if (enqueued != CLUSTER_LMS_ENQUEUE_FULL || MyBackendType != B_BACKEND)
			return enqueued;
		/* A consumed capacity credit cannot make an already-handed-off E
		 * wait for another send. Observation changes no original round byte. */
		observed = cluster_pcm_lock_resource_x_requester_acquire_send_observe_exact(
			&frame, master, lms_outbound_monotonic_us());
		if (observed == RESOURCE_X_INTENT_NOT_DUE)
			return CLUSTER_LMS_ENQUEUE_NOT_DUE;
		if (observed != RESOURCE_X_INTENT_STAGED)
			return CLUSTER_LMS_ENQUEUE_INVALID;
		if (!lms_outbound_wait_capacity(worker, frame.body.acquire_intent.cluster_epoch,
			PGRAC_LMS_OUTBOUND_COMPLETION_RESERVE))
			return CLUSTER_LMS_ENQUEUE_UNAVAILABLE;
		/* Keep the immutable E across all wakes. Never resample a successor
		 * token/backend/domain into this caller's prepared round. */
		result = cluster_bufmgr_pcm_own_acquire_intent_exact(buf, base, reservation_token,
			path, admission, &frame.body.acquire_intent, &checked);
		if (result != CLUSTER_PCM_OWN_OK)
			return result == CLUSTER_PCM_OWN_BUSY || result == CLUSTER_PCM_OWN_NOT_READY
				? CLUSTER_LMS_ENQUEUE_UNAVAILABLE : CLUSTER_LMS_ENQUEUE_INVALID;
	}
}

void
cluster_lms_outbound_resource_x_send_complete(const ResourceXIntentSlot *intent, bool sent)
{
	if (sent && intent != NULL && intent->state == RESOURCE_X_INTENT_SLOT_STAGED
		&& intent->send_episode != 0 && intent->last_send_us != 0)
		cluster_pcm_rx_metric_note(PCM_RX_RESEND);
	if (intent != NULL && intent->body.owner_kind == RESOURCE_X_INTENT_OWNER_REQUESTER_SEND)
		(void)cluster_pcm_lock_resource_x_requester_send_complete_exact(
			intent, sent, lms_outbound_monotonic_us());
	else
		(void)cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			intent, sent, lms_outbound_monotonic_us());
}

/* Serve newly eligible local work before scanning the rest of the directory.
 * Each tick consumes one hint even if its slot has already been reused. */
int
cluster_lms_outbound_resource_x_hot_pump(void)
{
	int handled = 0;

	Assert(MyBackendType == B_LMS);
	for (int i = 0; i < PGRAC_LMS_RESOURCE_X_CALLS_PER_TICK; i++) {
		ResourceXBootstrapWork bootstrap;
		ResourceXSourceDrainWork drain;
		ResourceXIntentProbeResult result;

		result = cluster_pcm_lock_resource_x_hot_work_probe_exact(&bootstrap, &drain);
		if (result == RESOURCE_X_INTENT_PROBE_BOOTSTRAP)
			(void)cluster_gcs_block_resource_x_bootstrap_tick(&bootstrap);
		else if (result == RESOURCE_X_INTENT_PROBE_SOURCE_DRAIN)
			(void)cluster_gcs_block_resource_x_source_drain_tick(&drain);
		else if (result == RESOURCE_X_INTENT_PROBE_MORE)
			continue;
		else
			break;
		handled++;
	}
	return handled;
}

int
cluster_lms_outbound_resource_x_intent_pump(void)
{
	ResourceXIntentSlot intent;
	uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	int staged = 0;
	int call;

	Assert(MyBackendType == B_LMS);
	for (call = 0; call < PGRAC_LMS_RESOURCE_X_CALLS_PER_TICK; call++) {
		ResourceXIntentProbeResult probe_result;
		uint32 capability_word = 0;
		uint32 connection_generation = 0;
		uint32 examined = 0;
		uint64 deadline_us;
		uint64 now_us;
		uint64 timeout_us;
		int worker_id;
		ClusterLmsEnqueueResult enqueue_result;
		ResourceXAcquisitionRef delivery;

		probe_result = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			PGRAC_LMS_RESOURCE_X_PROBE_BUDGET, &intent, payload, sizeof(payload), &examined,
			&delivery);
		if (probe_result == RESOURCE_X_INTENT_PROBE_IDLE
			|| probe_result == RESOURCE_X_INTENT_PROBE_COMPLETE)
			break;
		if (probe_result == RESOURCE_X_INTENT_PROBE_CORRUPT)
			break;
		if (probe_result == RESOURCE_X_INTENT_PROBE_MORE)
			continue;
		if (probe_result == RESOURCE_X_INTENT_PROBE_BOOTSTRAP) {
			ResourceXBootstrapWork work;

			memcpy(&work, payload, sizeof(work));
			(void)cluster_gcs_block_resource_x_bootstrap_tick(&work);
			continue;
		}
		if (probe_result == RESOURCE_X_INTENT_PROBE_MASTER_DURABLE) {
			ResourceXMasterDurableWork work;

			memcpy(&work, payload, sizeof(work));
			(void)cluster_gcs_block_resource_x_master_durable_tick(&work);
			continue;
		}
		if (probe_result == RESOURCE_X_INTENT_PROBE_DELIVERY) {
			/* A local callback is not a packet and consumes the same bounded
			 * call budget. BUSY waits for the existing event-loop tick. */
			(void)cluster_gcs_block_resource_x_delivery_tick(&delivery);
			continue;
		}
		if (probe_result == RESOURCE_X_INTENT_PROBE_SOURCE_SETTLEMENT) {
			(void)cluster_gcs_block_resource_x_source_settlement_tick(&delivery);
			continue;
		}
		if (probe_result == RESOURCE_X_INTENT_PROBE_SOURCE_DRAIN) {
			ResourceXSourceDrainWork work;

			memcpy(&work, payload, sizeof(work));
			(void)cluster_gcs_block_resource_x_source_drain_tick(&work);
			continue;
		}
		if (probe_result == RESOURCE_X_INTENT_PROBE_SOURCE_FINISH) {
			/* Pin ownership is claimed after all scan locks have been dropped.
			 * A repeated BUSY consumes one call, not a wire slot or self-wake. */
			(void)cluster_gcs_block_resource_x_source_finish_tick(&delivery);
			continue;
		}
		if (probe_result != RESOURCE_X_INTENT_PROBE_FOUND)
			break;
		now_us = lms_outbound_monotonic_us();
		if (now_us == 0)
			continue;
		if ((int32)intent.destination_node == cluster_node_id) {
			if ((cluster_ic_local_capability_word() & PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1)
				== 0) {
				(void)cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(&intent,
																					 now_us);
				continue;
			}
			connection_generation = 1;
		} else if (!cluster_sf_peer_capability_word_sample(
					   (int32)intent.destination_node, PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1,
					   &capability_word, &connection_generation)
				   || connection_generation == 0) {
			(void)cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(&intent, now_us);
			continue;
		}
		worker_id = cluster_lms_shard_for_tag(&intent.body.assertion.resource, cluster_lms_workers);
		/* The physical copy inherits the existing GCS DATA transport
		 * deadline.  Expiry returns only the ring ownership; it is not a
		 * new Resource-X operation timeout or runtime policy. */
		timeout_us = (uint64)Max(cluster_gcs_reply_timeout_ms, 1) * UINT64_C(1000);
		deadline_us = now_us > UINT64_MAX - timeout_us ? UINT64_MAX : now_us + timeout_us;
		enqueue_result = cluster_lms_outbound_enqueue_resource_x_intent(
			worker_id, &intent, connection_generation, deadline_us);
		if (enqueue_result == CLUSTER_LMS_ENQUEUE_ADMITTED)
			staged++;
		else if (enqueue_result != CLUSTER_LMS_ENQUEUE_NOT_DUE)
			(void)cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(&intent, now_us);
	}
	/* Resume an exhausted scan even when its last probe found work.  A
	 * terminal probe ends the scan without a continuation wake, including
	 * after BUSY callbacks.  Each iteration keeps the same 4/16 bounds. */
	if (call == PGRAC_LMS_RESOURCE_X_CALLS_PER_TICK)
		cluster_lms_wakeup(0);
	return staged;
}

static bool
lms_outbound_r4_refusal_header_valid(const GcsBlockReplyHeader *header)
{
	int32 forwarding_master;
	int i;

	if (header == NULL || !GcsBlockReplyStatusIsR4Refusal((GcsBlockReplyStatus)header->status)
		|| header->request_id == 0 || header->checksum != 0 || header->sender_node < 0
		|| header->sender_node >= CLUSTER_MAX_NODES || header->requester_backend_id <= 0
		|| header->transition_id != (uint8)PCM_TRANS_N_TO_S)
		return false;
	forwarding_master = GcsBlockReplyHeaderGetForwardingMasterNode(header);
	if (forwarding_master < GCS_BLOCK_REPLY_NO_FORWARDING_MASTER
		|| forwarding_master >= CLUSTER_MAX_NODES)
		return false;
	for (i = 0; i < (int)sizeof(header->reserved_0); i++)
		if (header->reserved_0[i] != 0)
			return false;
	/* A holder replies directly with the real forwarding master retained for
	 * requester authentication. Only a master-produced retry may redirect;
	 * neither a forwarded refusal nor a denial carries a page LSN. */
	if (forwarding_master != GCS_BLOCK_REPLY_NO_FORWARDING_MASTER
		|| header->status == (uint8)GCS_BLOCK_REPLY_R4_DENIED)
		return header->page_lsn == 0;
	/* Status 25 optionally carries WRONG_MASTER as node+1.  The encoded
	 * value is therefore either zero or in [1, CLUSTER_MAX_NODES]. */
	return header->page_lsn <= (uint64)CLUSTER_MAX_NODES;
}

static bool
lms_outbound_enqueue_zero_block_reply_internal(int worker_id, uint32 dest_node_id,
											   const GcsBlockReplyHeader *header, bool direct_land,
											   uint32 required_capability,
											   uint32 connection_generation)
{
	ClusterLmsOutboundState *ring;
	LWLock *lock;
	ClusterLmsOutboundSlot *slot;
	bool r4_cap_bound = required_capability != 0;

	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS || dest_node_id >= CLUSTER_MAX_NODES
		|| header == NULL || (direct_land && (int32)dest_node_id == cluster_node_id))
		return false;
	if (r4_cap_bound) {
		if (direct_land || !lms_outbound_r4_refusal_header_valid(header))
			return false;
	} else if (header->status != (uint8)GCS_BLOCK_REPLY_DENIED_PENDING_X)
		return false;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return false;

	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);
	LWLockAcquire(lock, LW_EXCLUSIVE);
	if (ring->count + ring->draining >= PGRAC_LMS_OUTBOUND_CAPACITY) {
		LWLockRelease(lock);
		return false;
	}
	slot = &ring->ring[ring->head];
	slot->dest_node_id = dest_node_id;
	slot->msg_type = PGRAC_IC_MSG_GCS_BLOCK_REPLY;
	slot->kind = (uint8)(direct_land ? CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY
									 : CLUSTER_LMS_OUTBOUND_ZERO_BLOCK_REPLY);
	slot->payload_len = sizeof(*header);
	slot->required_capability = required_capability;
	slot->connection_generation = connection_generation;
	memcpy(slot->payload, header, sizeof(*header));
	ring->head = (ring->head + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
	ring->count++;
	LWLockRelease(lock);

	cluster_lms_wakeup(worker_id);
	return true;
}

/* Stage the legacy Shape-B pending-X denial. */
bool
cluster_lms_outbound_enqueue_zero_block_reply(int worker_id, uint32 dest_node_id,
											  const GcsBlockReplyHeader *header, bool direct_land)
{
	return lms_outbound_enqueue_zero_block_reply_internal(worker_id, dest_node_id, header,
														  direct_land, 0, 0);
}

/* PGRAC R4 adaptation: stage a typed 25/26 refusal on the requester's exact
 * HELLO-authenticated connection.  The existing DATA slot remains 144 bytes;
 * only the 48-byte header is retained until drain expands the zero page. */
bool
cluster_lms_outbound_enqueue_zero_block_reply_cap_bound(int worker_id, uint32 dest_node_id,
														const GcsBlockReplyHeader *header,
														uint32 required_capability,
														uint32 connection_generation)
{
	if (required_capability == 0)
		return false;
	return lms_outbound_enqueue_zero_block_reply_internal(
		worker_id, dest_node_id, header, false, required_capability, connection_generation);
}

/* A missing first DATA stream leaves the logical request owned by this ring.
 * Once a stream has been sampled, even an unadmitted frame cannot be rebound
 * across its loss/replacement. A changed membership cut also invalidates any
 * old boot, including a request that never had a DATA stream. These checks
 * qualify a send only; all original serving and receive-side gates remain. */
static bool
lms_outbound_frame_current(ClusterLmsOutboundSlot *slot, int worker)
{
	uint64 stream;

	if (!cluster_shared_config || cluster_interconnect_tier != CLUSTER_IC_TIER_1)
		return true;
	if (slot->dest_node_id >= CLUSTER_MAX_NODES || slot->frame_epoch != cluster_epoch_get_current()
		|| !cluster_membership_cut_generation_current(slot->request_membership_generation))
		return false;
	stream = cluster_ic_tier1_resource_x_stream_generation((int32)slot->dest_node_id, worker);
	if ((slot->request_stream_generation != 0 && slot->request_stream_generation != stream)
		|| slot->frame_epoch != cluster_epoch_get_current()
		|| !cluster_membership_cut_generation_current(slot->request_membership_generation))
		return false;
	/* An unbound first connection may become usable; an observed connection
	 * loss or replacement may not inherit the old queue entry. */
	if (stream != 0)
		slot->request_stream_generation = stream;
	return true;
}

static bool
lms_outbound_block_request_current(ClusterLmsOutboundSlot *slot, int worker, bool *wait_peer)
{
	GcsBlockRequestPayload request;
	uint64 stream;

	*wait_peer = false;
	if (slot->msg_type != PGRAC_IC_MSG_GCS_BLOCK_REQUEST || slot->payload_len != sizeof(request)
		|| slot->dest_node_id >= CLUSTER_MAX_NODES || (int32)slot->dest_node_id == cluster_node_id)
		return false;
	memcpy(&request, slot->payload, sizeof(request));
	if (request.sender_node != cluster_node_id || request.request_id == 0
		|| request.requester_backend_id <= 0 || request.epoch != cluster_epoch_get_current()
		|| !cluster_membership_cut_generation_current(slot->request_membership_generation)
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_state((int32)slot->dest_node_id) != CLUSTER_MEMBER_MEMBER)
		return false;
	stream = cluster_ic_tier1_resource_x_stream_generation((int32)slot->dest_node_id, worker);
	if ((slot->request_stream_generation != 0 && slot->request_stream_generation != stream)
		|| !cluster_membership_cut_generation_current(slot->request_membership_generation)
		|| request.epoch != cluster_epoch_get_current())
		return false;
	if (stream == 0)
		*wait_peer = true;
	else
		slot->request_stream_generation = stream;
	return true;
}

/* Copied failure observations only. No shared slot or transport ownership is
 * carried by this stack array, and normal successful sends stay silent. */
typedef struct LmsOrdinaryTtOutboundDiagnostic {
	GcsBlockForwardPayload request;
	const char *phase;
	uint64 frame_epoch;
	uint64 membership;
	uint64 stream;
	uint32 destination;
	int send_result;
} LmsOrdinaryTtOutboundDiagnostic;

static void
lms_outbound_ordinary_tt_capture(LmsOrdinaryTtOutboundDiagnostic *observations, int capacity,
								 int *count, const ClusterLmsOutboundSlot *slot, const char *phase,
								 int send_result)
{
	GcsBlockForwardPayload request;
	LmsOrdinaryTtOutboundDiagnostic *d;

	if (*count < 0 || *count >= capacity || slot->kind != CLUSTER_LMS_OUTBOUND_FRAME
		|| slot->msg_type != PGRAC_IC_MSG_GCS_BLOCK_FORWARD || slot->payload_len != sizeof(request))
		return;
	memcpy(&request, slot->payload, sizeof(request));
	if (!GcsBlockForwardPayloadIsUndoVerdictRequest(&request)
		|| GcsBlockForwardPayloadIsUndoVerdictAuthoritative(&request))
		return;
	d = &observations[(*count)++];
	d->request = request;
	d->phase = phase;
	d->frame_epoch = slot->frame_epoch;
	d->membership = slot->request_membership_generation;
	d->stream = slot->request_stream_generation;
	d->destination = slot->dest_node_id;
	d->send_result = send_result;
}

static void
lms_outbound_ordinary_tt_emit(int worker, const LmsOrdinaryTtOutboundDiagnostic *observations,
							  int count)
{
	static uint32 emitted;
	int i;

	for (i = 0; i < count && emitted < 64; i++) {
		const LmsOrdinaryTtOutboundDiagnostic *d = &observations[i];
		const GcsBlockForwardPayload *r = &d->request;

		emitted++;
		elog(LOG,
			 "PGRAC ordinary TT outbound refused: node=%d worker=%d destination=%u "
			 "requester=%d backend=%d request=" UINT64_FORMAT " xid=" UINT64_FORMAT
			 " epoch=" UINT64_FORMAT " tag=%u/%u/%u/%u/%u phase=%s send_result=%d "
			 "frame_epoch=" UINT64_FORMAT " membership=" UINT64_FORMAT " stream=" UINT64_FORMAT
			 " detail_budget_exhausted=%d",
			 cluster_node_id, worker, d->destination, r->original_requester_node,
			 r->requester_backend_id, r->request_id,
			 (uint64)GcsBlockForwardPayloadGetExpectedPiWatermarkScn(r), r->epoch, r->tag.spcOid,
			 r->tag.dbOid, r->tag.relNumber, r->tag.forkNum, r->tag.blockNum, d->phase,
			 d->send_result, d->frame_epoch, d->membership, d->stream, emitted == 64);
	}
}

/*
 * cluster_lms_outbound_drain_send — one worker drains + sends its own ring.
 *
 *	Bounded batch per call.  worker c only ever touches rings[c], so the
 *	single-consumer-single-tail guarantee holds per worker (spec-7.3 D4).
 *	The GCS block REQUEST pre-send hook (direct-land arm) rides along
 *	with the DATA consumer.
 *
 *	GCS serve-stall round-5 — the drain follows the four-state send
 *	ownership contract (see ClusterICSendResult):
 *
 *	  DONE / WOULD_BLOCK  frame is on the wire or ADMITTED into tier1's
 *	                      per-peer FIFO;  the slot is consumed and the
 *	                      frame is NEVER resubmitted.  (Pre-fix code
 *	                      head-requeued on WOULD_BLOCK — a duplicate
 *	                      frame on the per-peer stream, because tier1
 *	                      had usually retained the original.)
 *	  NOT_ADMITTED        transport refused;  the frame is RETAINED and
 *	                      the peer is marked blocked for the rest of the
 *	                      batch so its later frames keep per-peer order
 *	                      behind it.  Other peers keep flowing — one
 *	                      backpressured peer must not head-of-line block
 *	                      the worker ring (pre-fix code broke the batch).
 *	  HARD_ERROR          peer down — drop;  requesters retry
 *	                      fail-closed.
 *
 *	Retained frames go back at the HEAD in original order after the
 *	batch.  Producers may have refilled the ring meanwhile;  a retained
 *	frame that no longer fits is counted (requeue_drop, expected 0) —
 *	never silently discarded.
 */
int
cluster_lms_outbound_drain_send(int worker_id)
{
	ClusterLmsOutboundState *ring;
	LWLock *lock;
	int sent = 0;
	int scanned = 0;
	ClusterLmsOutboundSlot retained[64];
	int n_retained = 0;
	bool peer_blocked[CLUSTER_MAX_NODES] = { 0 };
	LmsOrdinaryTtOutboundDiagnostic observations[64];
	int n_observations = 0;

	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS)
		return 0;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return 0;

	Assert(MyBackendType == B_LMS || MyBackendType == B_LMS_WORKER);

	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);

	while (scanned < 64) {
		ClusterLmsOutboundSlot slot;
		ClusterLmsZeroBlockReplyWire zero_reply;
		ResourceXIntentSlot resource_x_intent;
		ResourceXIntentSlot resource_x_current;
		ResourceXWireReject resource_x_reject = RESOURCE_X_WIRE_REJECT_NONE;
		uint8 resource_x_payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
		const void *send_payload;
		uint32 send_payload_len;
		ClusterICSendResult rc;
		uint64 now_us;
		bool resource_x_slot = false;
		bool requester_slot = false;
		bool complete_requester_slot = false;
		bool remote_s_pending_slot = false;
		bool remote_s_status_slot = false;
		bool remote_s_cancelled_slot = false;
		bool resource_x_owned_slot = false;
		bool stop_after_remote_s = false;
		bool got = false;

		LWLockAcquire(lock, LW_EXCLUSIVE);
		if (ring->count > 0) {
			slot = ring->ring[ring->tail];
			remote_s_pending_slot
				= slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING;
			remote_s_status_slot
				= slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_READY;
			remote_s_cancelled_slot
				= slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_CANCELLED;
			resource_x_owned_slot
				= slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_INTENT
				  || slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REQUESTER;
			if (!remote_s_pending_slot && !remote_s_status_slot) {
				if (resource_x_owned_slot && !lms_outbound_resource_x_transport_mutation_mark()) {
					LWLockRelease(lock);
					goto finish_batch;
				}
				ring->tail = (ring->tail + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
				ring->count--;
				ring->draining++;
			}
			got = true;
		}
		LWLockRelease(lock);
		if (!got)
			break;
		scanned++;
		if (remote_s_pending_slot)
			break;
		if (remote_s_cancelled_slot)
			continue;
		memset(&resource_x_intent, 0, sizeof(resource_x_intent));
		resource_x_slot = slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_INTENT;
		requester_slot = slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REQUESTER;
		if (remote_s_status_slot
			&& (slot.msg_type != RESOURCE_X_MSG_BLOCKED_TO_N
				|| slot.payload_len != RESOURCE_X_CONTROL_V1_BYTES
				|| slot.dest_node_id >= RESOURCE_X_PROTOCOL_NODE_LIMIT))
			break;
		if (resource_x_slot) {
			if (slot.payload_len != sizeof(resource_x_intent))
				continue;
			memcpy(&resource_x_intent, slot.payload, sizeof(resource_x_intent));
			if (slot.msg_type != lms_outbound_resource_x_intent_msg_type(&resource_x_intent))
				continue;
		}
		if (requester_slot) {
			if (slot.payload_len < sizeof(resource_x_intent))
				continue;
			memcpy(&resource_x_intent, slot.payload, sizeof(resource_x_intent));
			if (slot.msg_type != RESOURCE_X_MSG_ASSERT_X
				|| resource_x_intent.body.owner_kind != RESOURCE_X_INTENT_OWNER_REQUESTER_SEND
				|| slot.payload_len != sizeof(resource_x_intent) + resource_x_intent.payload_bytes
				|| !cluster_pcm_lock_resource_x_requester_send_current_exact(&resource_x_intent)) {
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, false);
				continue;
			}
			complete_requester_slot = resource_x_intent.kind == RESOURCE_X_WIRE_ASSERT_X
				&& resource_x_intent.payload_bytes == RESOURCE_X_ACQUIRE_V3_BYTES;
		}
		/* Wire-version-sensitive slots are valid only for the exact
		 * connection generation whose HELLO advertised the required bit.
		 * A drift consumes this stale ring copy without transport admission;
		 * no protocol ACK is generated, so the armed reliable leg retries. */
		if (slot.required_capability != 0
			&& (((int32)slot.dest_node_id == cluster_node_id
				 && (cluster_ic_local_capability_word() & slot.required_capability)
						!= slot.required_capability)
				|| ((int32)slot.dest_node_id != cluster_node_id
					&& !cluster_sf_peer_capability_generation_matches(
						(int32)slot.dest_node_id, slot.required_capability,
						slot.connection_generation)))) {
			cluster_lms_obs_note_outbound_cap_guard_drop(worker_id);
			if (requester_slot)
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, false);
			else if (resource_x_slot) {
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, lms_outbound_monotonic_us());
			}
			continue;
		}
		send_payload = slot.payload_len > 0 ? slot.payload : NULL;
		send_payload_len = slot.payload_len;
		if (resource_x_slot) {
			now_us = lms_outbound_monotonic_us();
			if (now_us == 0 || now_us >= slot.deadline_us) {
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, now_us);
				continue;
			}
			if (cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(
					&resource_x_intent, &resource_x_current, resource_x_payload,
					sizeof(resource_x_payload))
					!= RESOURCE_X_APPLY_APPLIED
				|| resource_x_current.state != RESOURCE_X_INTENT_SLOT_STAGED
				|| resource_x_current.send_episode != resource_x_intent.send_episode
				|| resource_x_current.last_attempt_us != resource_x_intent.last_attempt_us
				|| !lms_outbound_resource_x_intent_identity_equal(&resource_x_intent,
																  &resource_x_current))
				continue;
			send_payload = resource_x_payload;
			send_payload_len = resource_x_current.payload_bytes;
			/* The retained owner holds a connection-neutral logical frame.
			 * Rebind only this staged physical copy to the current DATA session;
			 * requester ingress restores the canonical generation before it
			 * compares a proof-bound image CRC. */
			if (!lms_outbound_resource_x_intent_payload_valid(&resource_x_current, resource_x_payload)
				|| !cluster_resource_x_wire_rebind_sender_generation(
					slot.msg_type, resource_x_payload, (uint16)send_payload_len,
					slot.connection_generation, &resource_x_reject)) {
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, lms_outbound_monotonic_us());
				continue;
			}
		} else if (requester_slot) {
			send_payload = slot.payload + sizeof(resource_x_intent);
			send_payload_len = resource_x_intent.payload_bytes;
		} else if (remote_s_status_slot) {
			uint32 capability_word = 0;
			uint32 connection_generation = 0;

			memcpy(resource_x_payload, slot.payload, slot.payload_len);
			if ((int32)slot.dest_node_id == cluster_node_id) {
				/* A same-node master/holder has no peer HELLO generation.  The
				 * retained status already echoes the authenticated exact type-17;
				 * preserve that nonzero sender generation and let the ordinary
				 * local envelope ingress revalidate formation/session/capability. */
				if ((cluster_ic_local_capability_word()
					 & PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1)
					== 0)
					break;
			} else {
				if (!cluster_sf_peer_capability_word_sample(
						(int32)slot.dest_node_id, PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1,
						&capability_word, &connection_generation)
					|| connection_generation == 0
					|| !cluster_resource_x_wire_rebind_sender_generation(
						slot.msg_type, resource_x_payload, slot.payload_len, connection_generation,
						&resource_x_reject))
					break;
			}
			send_payload = resource_x_payload;
			send_payload_len = slot.payload_len;
		} else if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_ZERO_BLOCK_REPLY
				   || slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY) {
			if (slot.msg_type != PGRAC_IC_MSG_GCS_BLOCK_REPLY
				|| slot.payload_len != sizeof(GcsBlockReplyHeader)) {
				rc = CLUSTER_IC_SEND_HARD_ERROR;
				goto handle_send_result;
			}
			memset(&zero_reply, 0, sizeof(zero_reply));
			memcpy(&zero_reply.header, slot.payload, sizeof(zero_reply.header));
			if (slot.required_capability == 0) {
				if (zero_reply.header.status != (uint8)GCS_BLOCK_REPLY_DENIED_PENDING_X) {
					rc = CLUSTER_IC_SEND_HARD_ERROR;
					goto handle_send_result;
				}
			} else if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY
					   || !lms_outbound_r4_refusal_header_valid(&zero_reply.header)) {
				rc = CLUSTER_IC_SEND_HARD_ERROR;
				goto handle_send_result;
			}
			zero_reply.header.checksum = cluster_gcs_block_compute_checksum(zero_reply.block_data);
			send_payload = &zero_reply;
			send_payload_len = sizeof(zero_reply);
		} else if (slot.kind != (uint8)CLUSTER_LMS_OUTBOUND_FRAME
				   && slot.kind != (uint8)CLUSTER_LMS_OUTBOUND_BLOCK_REQUEST) {
			rc = CLUSTER_IC_SEND_HARD_ERROR;
			goto handle_send_result;
		}
		if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_BLOCK_REQUEST) {
			bool wait_peer;

			if (!lms_outbound_block_request_current(&slot, worker_id, &wait_peer))
				continue;
			if (wait_peer) {
				/* No physical send or direct receive arm before HELLO. The
				 * ordinary DATA event loop will revisit this exact slot. */
				rc = CLUSTER_IC_SEND_NOT_ADMITTED;
				goto handle_send_result;
			}
		}
		if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_FRAME
			&& !lms_outbound_frame_current(&slot, worker_id)) {
			lms_outbound_ordinary_tt_capture(observations, lengthof(observations), &n_observations,
											 &slot, "FRAME_STALE", -1);
			continue;
		}

		/* A peer that refused a frame this batch keeps its later frames
		 * queued BEHIND the refused one (per-peer order). */
		if (slot.dest_node_id < CLUSTER_MAX_NODES && peer_blocked[slot.dest_node_id]) {
			if (remote_s_status_slot)
				break;
			if (requester_slot && !complete_requester_slot) {
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, false);
				continue;
			}
			if (resource_x_slot) {
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, lms_outbound_monotonic_us());
				continue;
			}
			Assert(n_retained < (int)lengthof(retained));
			retained[n_retained++] = slot;
			lms_outbound_ordinary_tt_capture(observations, lengthof(observations), &n_observations,
											 &slot, "PEER_BLOCKED", -1);
			continue;
		}

		if (slot.msg_type == PGRAC_IC_MSG_GCS_BLOCK_REQUEST
			&& slot.payload_len == sizeof(GcsBlockRequestPayload))
			cluster_gcs_block_lmon_prepare_outbound_request((GcsBlockRequestPayload *)slot.payload,
															(int32)slot.dest_node_id);

		/*
		 * The generic IC send path deliberately treats dest=self as a no-op
		 * DONE.  That is correct for transport diagnostics, but not for a
		 * staged DATA actor: PCM-X frequently maps a tag's resource master to
		 * the requesting node, and its ENQUEUE/ACK must still execute on the
		 * tag-owning LMS worker.  Build the same envelope and dispatch it here,
		 * after dequeue and without the ring lock.  A handler response is
		 * staged back onto this tag's ring, preserving the one-worker FIFO and
		 * avoiding recursive handler execution.
		 */
		if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY)
			rc = cluster_gcs_block_send_direct_zero_reply((int32)slot.dest_node_id,
														  &zero_reply.header);
		else if ((int32)slot.dest_node_id == cluster_node_id) {
			ClusterICEnvelope env;

			if (cluster_ic_envelope_build(&env, slot.msg_type, (uint32)cluster_node_id,
										  slot.dest_node_id, send_payload, send_payload_len))
				rc = cluster_ic_dispatch_send_result(
					cluster_ic_dispatch_envelope(&env, send_payload, cluster_node_id));
			else
				rc = CLUSTER_IC_SEND_HARD_ERROR;
		} else if (resource_x_slot || requester_slot)
			rc = cluster_ic_tier1_send_resource_x_intent(slot.msg_type, (int32)slot.dest_node_id,
														 send_payload, send_payload_len,
														 &resource_x_intent);
		else
			rc = cluster_ic_send_envelope(slot.msg_type, (int32)slot.dest_node_id, send_payload,
										  send_payload_len);

	handle_send_result:
		/* Actual transport result, not admission or enqueue success. */
		cluster_pcm_lock_resource_x_trace_wire(slot.msg_type, (int32)slot.dest_node_id,
											   send_payload, send_payload_len, (int32)rc);
		if (rc == CLUSTER_IC_SEND_NOT_ADMITTED || rc == CLUSTER_IC_SEND_HARD_ERROR)
			lms_outbound_ordinary_tt_capture(observations, lengthof(observations), &n_observations,
											 &slot, "SEND_RESULT", (int)rc);
		if (slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_ZERO_BLOCK_REPLY
			|| slot.kind == (uint8)CLUSTER_LMS_OUTBOUND_DIRECT_ZERO_BLOCK_REPLY)
			cluster_gcs_block_note_send_outcome(GCS_BLOCK_SEND_FAMILY_REPLY, rc);
		switch (rc) {
		case CLUSTER_IC_SEND_DONE:
		case CLUSTER_IC_SEND_WOULD_BLOCK:
			/* On the wire or admitted (transport owns a copy). */
			/* WB is still owned by the exact tier1 tail/FIFO.  It completes
			 * through the same callback only after all bytes leave that owner. */
			if ((resource_x_slot || requester_slot) && rc == CLUSTER_IC_SEND_DONE)
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, true);
			if (remote_s_status_slot) {
				LWLockAcquire(lock, LW_EXCLUSIVE);
				if (ring->count == 0 || memcmp(&ring->ring[ring->tail], &slot, sizeof(slot)) != 0) {
					LWLockRelease(lock);
					goto finish_batch;
				}
				if (!lms_outbound_resource_x_transport_mutation_mark()) {
					LWLockRelease(lock);
					goto finish_batch;
				}
				memset(&ring->ring[ring->tail], 0, sizeof(ring->ring[ring->tail]));
				ring->tail = (ring->tail + 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
				ring->count--;
				LWLockRelease(lock);
			}
			sent++;
			break;
		case CLUSTER_IC_SEND_NOT_ADMITTED:
			if (remote_s_status_slot) {
				cluster_lms_obs_note_outbound_not_admitted(worker_id);
				stop_after_remote_s = true;
				break;
			}
			if (slot.dest_node_id < CLUSTER_MAX_NODES)
				peer_blocked[slot.dest_node_id] = true;
			if (requester_slot && !complete_requester_slot)
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, false);
			else if (resource_x_slot)
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, lms_outbound_monotonic_us());
			else {
				Assert(n_retained < (int)lengthof(retained));
				retained[n_retained++] = slot;
			}
			cluster_lms_obs_note_outbound_not_admitted(worker_id);
			break;
		case CLUSTER_IC_SEND_HARD_ERROR:
			/* The remote-S status is the sole retained proof after the exact
			 * local downgrade, so even a hard transport error keeps its ring
			 * owner.  Generic requests retain their original self-heal rule. */
			if (remote_s_status_slot) {
				stop_after_remote_s = true;
				break;
			}
			if (requester_slot)
				cluster_lms_outbound_resource_x_send_complete(&resource_x_intent, false);
			else if (resource_x_slot)
				(void)cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(
					&resource_x_intent, lms_outbound_monotonic_us());
			break;
		}
		if (stop_after_remote_s)
			break;
	}

finish_batch:
	/* Producers cannot reuse this batch's reserved capacity before its
	 * unadmitted frames return. Restore per-peer order before releasing
	 * that capacity; a first request must not disappear on concurrent refill. */
	{
		int i;

		LWLockAcquire(lock, LW_EXCLUSIVE);
		Assert(n_retained <= (int)ring->draining);
		for (i = n_retained - 1; i >= 0; i--) {
			if (ring->count >= PGRAC_LMS_OUTBOUND_CAPACITY) {
				cluster_lms_obs_note_outbound_requeue_drop(worker_id);
				lms_outbound_ordinary_tt_capture(observations, lengthof(observations),
												 &n_observations, &retained[i], "REQUEUE_DROP", -1);
				continue;
			}
			ring->tail
				= (ring->tail + PGRAC_LMS_OUTBOUND_CAPACITY - 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
			ring->ring[ring->tail] = retained[i];
			ring->count++;
		}
		ring->draining = 0;
		LWLockRelease(lock);
		ConditionVariableBroadcast(&ring->space_cv);
	}

	/* Formatting can throw. All original callbacks and FIFO/capacity cleanup
	 * must finish before an observation is emitted. */
	lms_outbound_ordinary_tt_emit(worker_id, observations, n_observations);
	return sent;
}

/* Only a foreground producer may sleep: the DATA worker is the consumer.
 * Prepare before checking space, so drain between check and sleep is visible.
 * Response periods only recheck shutdown/epoch; they never mint a request. */
bool
cluster_lms_outbound_wait_capacity(int worker, uint64 epoch)
{
	return lms_outbound_wait_capacity(worker, epoch, 0);
}

uint32
cluster_lms_outbound_depth(int worker_id)
{
	ClusterLmsOutboundState *ring;
	LWLock *lock;
	uint32 depth;

	if (worker_id < 0 || worker_id >= CLUSTER_LMS_MAX_WORKERS)
		return 0;
	if (cluster_lms_outbound_rings == NULL || OB_LOCK(worker_id) == NULL)
		return 0;
	ring = OB_RING(worker_id);
	lock = OB_LOCK(worker_id);
	LWLockAcquire(lock, LW_SHARED);
	depth = ring->count + ring->draining;
	LWLockRelease(lock);
	return depth;
}

ClusterNormalStopPollResult
cluster_lms_outbound_normal_stop_poll(int *worker_out, uint32 *slot_out, const char **reason_out)
{
	ClusterNormalStopPollResult result = CLUSTER_NORMAL_STOP_READY;
	int worker;

	if (worker_out != NULL)
		*worker_out = -1;
	if (slot_out != NULL)
		*slot_out = UINT32_MAX;
	if (reason_out != NULL)
		*reason_out = "OUTBOUND_UNINITIALIZED";
	if (worker_out == NULL || slot_out == NULL || reason_out == NULL
		|| cluster_lms_outbound_shared == NULL || cluster_lms_outbound_rings == NULL
		|| cluster_lms_outbound_rings != cluster_lms_outbound_shared->rings
		|| cluster_lms_workers <= 0 || cluster_lms_workers > CLUSTER_LMS_MAX_WORKERS)
		return CLUSTER_NORMAL_STOP_INVALID;
	for (worker = 0; worker < CLUSTER_LMS_MAX_WORKERS; worker++) {
		if (OB_LOCK(worker) == NULL) {
			*worker_out = worker;
			return CLUSTER_NORMAL_STOP_INVALID;
		}
	}
	/* Same all-ring lock order as the existing transport snapshot. This is
	 * only ring ownership: retained local items and IC-owned copies require
	 * the actor's outer return and its separate transport-private poll. */
	for (worker = 0; worker < CLUSTER_LMS_MAX_WORKERS; worker++)
		LWLockAcquire(OB_LOCK(worker), LW_SHARED);
	*reason_out = "NONE";
	for (worker = 0; worker < CLUSTER_LMS_MAX_WORKERS; worker++) {
		const ClusterLmsOutboundState *ring = OB_RING(worker);
		const char *invalid_reason = NULL;
		uint32 bad_slot = UINT32_MAX;

		if (ring->head >= PGRAC_LMS_OUTBOUND_CAPACITY || ring->tail >= PGRAC_LMS_OUTBOUND_CAPACITY
			|| ring->count > PGRAC_LMS_OUTBOUND_CAPACITY || ring->draining > 64
			|| ring->count + ring->draining > PGRAC_LMS_OUTBOUND_CAPACITY
			|| (ring->tail + ring->count) % PGRAC_LMS_OUTBOUND_CAPACITY != ring->head)
			invalid_reason = "OUTBOUND_RING_GEOMETRY";
		else if (worker >= cluster_lms_workers && (ring->count != 0 || ring->draining != 0))
			invalid_reason = "OUTBOUND_INACTIVE_RING";
		else {
			for (uint32 offset = 0; offset < ring->count; offset++) {
				uint32 index = (ring->tail + offset) % PGRAC_LMS_OUTBOUND_CAPACITY;
				const ClusterLmsOutboundSlot *slot = &ring->ring[index];

				if (slot->dest_node_id >= CLUSTER_MAX_NODES
					|| slot->kind > CLUSTER_LMS_OUTBOUND_BLOCK_REQUEST
					|| slot->payload_len > PGRAC_LMS_OUTBOUND_PAYLOAD_MAX) {
					invalid_reason = "OUTBOUND_FRAME_INVALID";
					bad_slot = index;
					break;
				}
			}
		}
		if (invalid_reason != NULL) {
			*worker_out = worker;
			*slot_out = bad_slot;
			*reason_out = invalid_reason;
			result = CLUSTER_NORMAL_STOP_INVALID;
			break;
		}
		if ((ring->count != 0 || ring->draining != 0) && result == CLUSTER_NORMAL_STOP_READY) {
			*worker_out = worker;
			*slot_out = ring->tail;
			*reason_out = "OUTBOUND_FRAME_PENDING";
			result = CLUSTER_NORMAL_STOP_PENDING;
		}
		/* Dequeued slot bytes/cookies are historical storage, not live entries. */
	}
	for (worker = CLUSTER_LMS_MAX_WORKERS - 1; worker >= 0; worker--)
		LWLockRelease(OB_LOCK(worker));
	return result;
}

#ifdef CLUSTER_LMS_OUTBOUND_UNIT_TEST
extern void cluster_lms_outbound_test_geometry(int worker, uint32 head, uint32 tail, uint32 count);
void
cluster_lms_outbound_test_geometry(int worker, uint32 head, uint32 tail, uint32 count)
{
	Assert(worker >= 0 && worker < CLUSTER_LMS_MAX_WORKERS);
	OB_RING(worker)->head = head;
	OB_RING(worker)->tail = tail;
	OB_RING(worker)->count = count;
}
#endif

uint64
cluster_lms_outbound_resource_x_staged_count(void)
{
	ClusterLmsResourceXTransportSnapshot snapshot;

	return cluster_lms_outbound_resource_x_transport_snapshot(&snapshot) ? snapshot.staged_count
																		 : UINT64_MAX;
}

bool
cluster_lms_outbound_resource_x_transport_snapshot(ClusterLmsResourceXTransportSnapshot *out)
{
	uint64 sequence;
	int worker_id;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	/* Absence of any production ring/lock is not an empty proof. */
	if (out == NULL || cluster_lms_outbound_shared == NULL || cluster_lms_outbound_rings == NULL)
		return false;
	for (worker_id = 0; worker_id < CLUSTER_LMS_MAX_WORKERS; worker_id++)
		if (OB_LOCK(worker_id) == NULL)
			return false;

	/* Hold all existing ring locks in worker order.  Producers own exactly one
	 * ring, so this creates one coherent all-ring snapshot without a new lock. */
	for (worker_id = 0; worker_id < CLUSTER_LMS_MAX_WORKERS; worker_id++)
		LWLockAcquire(OB_LOCK(worker_id), LW_SHARED);
	sequence
		= pg_atomic_read_u64(&cluster_lms_outbound_shared->resource_x_transport_mutation_sequence);
	if (sequence == 0 || sequence == UINT64_MAX)
		goto invalid;
	for (worker_id = 0; worker_id < CLUSTER_LMS_MAX_WORKERS; worker_id++) {
		ClusterLmsOutboundState *ring;
		uint32 offset;

		ring = OB_RING(worker_id);
		for (offset = 0; offset < ring->count; offset++) {
			const ClusterLmsOutboundSlot *slot
				= &ring->ring[(ring->tail + offset) % PGRAC_LMS_OUTBOUND_CAPACITY];

			if (slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_INTENT
				|| slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REQUESTER
				|| slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_PENDING
				|| slot->kind == (uint8)CLUSTER_LMS_OUTBOUND_RESOURCE_X_REMOTE_S_STATUS_READY)
				out->staged_count++;
		}
	}
	out->mutation_sequence = sequence;
	for (worker_id = CLUSTER_LMS_MAX_WORKERS - 1; worker_id >= 0; worker_id--)
		LWLockRelease(OB_LOCK(worker_id));
	return true;

invalid:
	for (worker_id = CLUSTER_LMS_MAX_WORKERS - 1; worker_id >= 0; worker_id--)
		LWLockRelease(OB_LOCK(worker_id));
	memset(out, 0, sizeof(*out));
	return false;
}

#endif /* USE_PGRAC_CLUSTER */

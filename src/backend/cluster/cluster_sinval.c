/*-------------------------------------------------------------------------
 *
 * cluster_sinval.c
 *	  pgrac cluster SI Broadcaster — outbound/inbound ring buffer + IC handler.
 *
 *	  spec-2.38 D2/D3/D5/D6/D10 skeleton implementation.  See cluster_sinval.h
 *	  for HC132-HC139 contracts and architecture overview.
 *
 *	  This file implements:
 *	    - outbound queue (HC132 防 echo loop;唯一硬防线)
 *	    - inbound queue with try-enqueue (HC133 IC handler nonblocking)
 *	    - cluster_sinval_handle_envelope IC handler (validate-only path)
 *	    - cluster_sinval_enqueue_batch public API (HC134 fail-closed)
 *	    - 9 counter accessors (HC134 observability)
 *
 *	  Drain paths live in this file but have split ownership:
 *	    - outbound fanout is called only from LMON (tier1 fd owner);
 *	    - inbound apply/reset is called only from the SI Broadcaster aux
 *	      process (cluster_sinval_bcast.c main loop).
 *	  Backend / IC handler contexts MUST NOT call drain helpers directly.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_sinval.c
 *
 * NOTES
 *	  This is a pgrac-original file.
 *	  Spec: spec-2.38-si-broadcaster-skeleton.md (FROZEN v0.3)
 *	  Design: docs/cache-fusion-protocol-design.md + docs/background-process-
 *	  design.md §3.6.3
 *	  AD-011 (LC/RC Lock 废弃) — SI Broadcast is the 7th independent cluster
 *	  subsystem (与 GCS/GES/GRD/Interconnect/SCN/Reconfiguration 并列)
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include <signal.h>
#include <unistd.h>

#include "cluster/cluster_conf.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_lmon.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_mode.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_sinval.h"
#include "cluster/cluster_touched_peers.h" /* spec-5.14 D2 class 5 */
#include "miscadmin.h"
#include "port/atomics.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/sinvaladt.h" /* SIInsertDataEntries / SInvalShmemSize */
#include "storage/spin.h"
#include "utils/elog.h"
#include "utils/relcache.h"
#include "utils/syscache.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

/* PG core doesn't define USECS_PER_MSEC;  define locally. */
#ifndef USECS_PER_MSEC
#define USECS_PER_MSEC INT64CONST(1000)
#endif

/* Forward decl for spec-2.39 D5 helper (IC handler emit path). */
extern void cluster_sinval_ack_outbound_enqueue(uint64 batch_id, int32 sender_node, uint16 status,
												uint64 epoch);
extern bool cluster_sinval_enqueue_batch_with_ack_flag(const SharedInvalidationMessage *msgs, int n,
													   uint64 batch_id);


/* ============================================================
 * Shared memory layout — 2 ring buffer queues + counters + reset flag.
 *
 *	Both outbound and inbound queues share the same struct layout but are
 *	separate shmem regions with separate LWLocks (LWTRANCHE_CLUSTER_SINVAL).
 *	HC132:  outbound queue 独立 — proxy 永不读 PG SI queue。
 *	HC133:  inbound enqueue via LWLockConditionalAcquire only from IC handler.
 * ============================================================ */

typedef struct ClusterSinvalQueueEntry {
	uint64 batch_id;
	uint64 epoch;
	uint64 origin_incarnation;
	uint64 target_incarnation;
	int16 nmsgs;
	int16 source_node;
	uint16 flags; /* spec-2.39 D7:  SINVAL_REQUIRES_ACK / SINVAL_RESET_ALL_BROADCAST */
	uint16 pad;
	SharedInvalidationMessage msgs[CLUSTER_SINVAL_BATCH_MAX];
	TimestampTz created_at_ts;
} ClusterSinvalQueueEntry;

typedef struct ClusterSinvalQueue {
	pg_atomic_uint32 head; /* consumer cursor */
	pg_atomic_uint32 tail; /* producer cursor */
	uint32 capacity;
	LWLockPadded lock;
	ClusterSinvalQueueEntry slots[FLEXIBLE_ARRAY_MEMBER];
} ClusterSinvalQueue;

typedef struct ClusterSinvalShared {
	slock_t reset_lock;
	uint64 reset_requested;
	uint64 reset_completed;
	uint64 reconfig_reset_epoch;
	uint64 reconfig_reset_ticket;
	pg_atomic_uint32 inbound_overflow_reset_pending; /* HC134 fail-safe flag */
	pg_atomic_uint32 sinval_bcast_pid;				 /* shared latch wake target */
	pg_atomic_uint32 reset_all_broadcast_pending;	 /* spec-2.39 v0.3 P1:  enqueuer-
													  * side ENQUEUE_FAILED → LMON
													  * broadcasts SINVAL_RESET_ALL_
													  * BROADCAST sentinel */
	pg_atomic_uint64 next_batch_id;					 /* monotone allocator */
	/* 9 spec-2.38 counters + 6 NEW spec-2.39 D8/D9 counters */
	pg_atomic_uint64 broadcast_send_count;
	pg_atomic_uint64 broadcast_receive_count;
	pg_atomic_uint64 inject_local_queue_count;
	pg_atomic_uint64 outbound_queue_full_count;
	pg_atomic_uint64 inbound_queue_full_count;
	pg_atomic_uint64 inbound_overflow_reset_count;
	pg_atomic_uint64 validation_drop_count;
	pg_atomic_uint64 stale_epoch_drop_count;
	pg_atomic_uint64 echo_dropped_count;
	/* spec-2.39 D8:  3 fanout partial-fail counters. */
	pg_atomic_uint64 fanout_would_block_count;
	pg_atomic_uint64 fanout_hard_error_count;
	pg_atomic_uint64 fanout_peer_down_count;
	/* spec-2.39 D9:  3 ack counters. */
	pg_atomic_uint64 ack_received_count;
	pg_atomic_uint64 ack_timeout_count;
	pg_atomic_uint64 ack_orphan_count;
	/* spec-5.2 D1 (G3):  count of SHAREDINVALSMGR_ID messages drained into
	 * the local SI queue from peers.  This is the relsize apply barrier —
	 * once it advances past a baseline, the next lock-acquire on the
	 * relation drops the stale SMgrRelation and re-stats the shared file.
	 * Distinct from broadcast_receive_count, which counts whole batches. */
	pg_atomic_uint64 smgr_inval_applied_count;
} ClusterSinvalShared;


static ClusterSinvalQueue *ClusterSinvalOutbound = NULL;
static ClusterSinvalQueue *ClusterSinvalInbound = NULL;
static ClusterSinvalShared *ClusterSinval = NULL;
static Latch *ClusterSinvalBcastLatch = NULL;
static void sinval_publication_ack_enqueue(const ClusterSinvalQueueEntry *entry);
static void sinval_publication_retry(void);
static void sinval_receive_publication_ack(const ClusterICEnvelope *env, const void *payload);
static ClusterSinvalAckResult sinval_publish_and_wait(const SharedInvalidationMessage *msgs, int n);
static ClusterR4MembershipSnapshot SinvalCommitMembership;
static bool SinvalCommitMembershipValid;


/* ============================================================
 * Shmem region size + init.
 * ============================================================ */

static Size
cluster_sinval_queue_size(int capacity)
{
	return offsetof(ClusterSinvalQueue, slots)
		   + mul_size(sizeof(ClusterSinvalQueueEntry), capacity);
}

Size
cluster_sinval_outbound_shmem_size(void)
{
	Size queue_sz;

	/* Bootstrap mode (initdb) has very small shmem;  skip the large ring
	 * buffer slot allocation and reserve only the ClusterSinvalShared
	 * counters block.  The full queue gets allocated on next postmaster
	 * boot once cluster_enabled is set + max_queue_size GUC honored. */
	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return MAXALIGN(sizeof(ClusterSinvalShared));

	queue_sz = MAXALIGN(cluster_sinval_queue_size(cluster_sinval_broadcast_max_queue_size));
	return add_size(queue_sz, MAXALIGN(sizeof(ClusterSinvalShared)));
}

void
cluster_sinval_outbound_shmem_init(void)
{
	bool found;
	bool bootstrap_or_disabled;
	Size queue_size;
	Size total;
	char *block;

	bootstrap_or_disabled = (IsBootstrapProcessingMode() || !cluster_enabled);
	queue_size = bootstrap_or_disabled
					 ? 0
					 : MAXALIGN(cluster_sinval_queue_size(cluster_sinval_broadcast_max_queue_size));
	total = add_size(queue_size, MAXALIGN(sizeof(ClusterSinvalShared)));

	block = (char *)ShmemInitStruct("ClusterSinvalOutbound", total, &found);
	if (!found) {
		MemSet(block, 0, total);
		if (!bootstrap_or_disabled) {
			ClusterSinvalOutbound = (ClusterSinvalQueue *)block;
			ClusterSinvalOutbound->capacity = cluster_sinval_broadcast_max_queue_size;
			pg_atomic_init_u32(&ClusterSinvalOutbound->head, 0);
			pg_atomic_init_u32(&ClusterSinvalOutbound->tail, 0);
			LWLockInitialize(&ClusterSinvalOutbound->lock.lock, LWTRANCHE_CLUSTER_SINVAL);
		}

		ClusterSinval = (ClusterSinvalShared *)(block + queue_size);
		SpinLockInit(&ClusterSinval->reset_lock);
		pg_atomic_init_u32(&ClusterSinval->inbound_overflow_reset_pending, 0);
		pg_atomic_init_u32(&ClusterSinval->sinval_bcast_pid, 0);
		pg_atomic_init_u32(&ClusterSinval->reset_all_broadcast_pending, 0);
		pg_atomic_init_u64(&ClusterSinval->next_batch_id, 1);
		pg_atomic_init_u64(&ClusterSinval->broadcast_send_count, 0);
		pg_atomic_init_u64(&ClusterSinval->broadcast_receive_count, 0);
		pg_atomic_init_u64(&ClusterSinval->inject_local_queue_count, 0);
		pg_atomic_init_u64(&ClusterSinval->outbound_queue_full_count, 0);
		pg_atomic_init_u64(&ClusterSinval->inbound_queue_full_count, 0);
		pg_atomic_init_u64(&ClusterSinval->inbound_overflow_reset_count, 0);
		pg_atomic_init_u64(&ClusterSinval->validation_drop_count, 0);
		pg_atomic_init_u64(&ClusterSinval->stale_epoch_drop_count, 0);
		pg_atomic_init_u64(&ClusterSinval->echo_dropped_count, 0);
		/* spec-2.39 D8:  fanout partial-fail counters. */
		pg_atomic_init_u64(&ClusterSinval->fanout_would_block_count, 0);
		pg_atomic_init_u64(&ClusterSinval->fanout_hard_error_count, 0);
		pg_atomic_init_u64(&ClusterSinval->fanout_peer_down_count, 0);
		/* spec-2.39 D9:  ack counters. */
		pg_atomic_init_u64(&ClusterSinval->ack_received_count, 0);
		pg_atomic_init_u64(&ClusterSinval->ack_timeout_count, 0);
		pg_atomic_init_u64(&ClusterSinval->ack_orphan_count, 0);
		/* spec-5.2 D1:  relsize apply barrier counter. */
		pg_atomic_init_u64(&ClusterSinval->smgr_inval_applied_count, 0);
	} else {
		if (!bootstrap_or_disabled)
			ClusterSinvalOutbound = (ClusterSinvalQueue *)block;
		ClusterSinval = (ClusterSinvalShared *)(block + queue_size);
	}
}

Size
cluster_sinval_inbound_shmem_size(void)
{
	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return 0;
	return MAXALIGN(cluster_sinval_queue_size(cluster_sinval_broadcast_max_queue_size));
}

void
cluster_sinval_inbound_shmem_init(void)
{
	bool found;
	Size size;

	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return;

	size = MAXALIGN(cluster_sinval_queue_size(cluster_sinval_broadcast_max_queue_size));
	ClusterSinvalInbound
		= (ClusterSinvalQueue *)ShmemInitStruct("ClusterSinvalInbound", size, &found);
	if (!found) {
		MemSet(ClusterSinvalInbound, 0, size);
		ClusterSinvalInbound->capacity = cluster_sinval_broadcast_max_queue_size;
		pg_atomic_init_u32(&ClusterSinvalInbound->head, 0);
		pg_atomic_init_u32(&ClusterSinvalInbound->tail, 0);
		LWLockInitialize(&ClusterSinvalInbound->lock.lock, LWTRANCHE_CLUSTER_SINVAL);
	}
}


/* ============================================================
 * Ring buffer helpers (caller holds queue->lock).
 * ============================================================ */

static inline bool
queue_is_full_locked(ClusterSinvalQueue *q)
{
	uint32 tail = pg_atomic_read_u32(&q->tail);
	uint32 head = pg_atomic_read_u32(&q->head);

	return ((tail + 1) % q->capacity) == head;
}

static inline bool
queue_is_empty_locked(ClusterSinvalQueue *q)
{
	return pg_atomic_read_u32(&q->tail) == pg_atomic_read_u32(&q->head);
}


/* ============================================================
 * HC134 + HC139:  outbound public API.
 *
 *	Backend / test inject path enters here.  Returns false on queue full
 *	(fail-closed);  caller responsibility to handle:  ereport 53R94,
 *	fallback RESET, or log (test only).
 * ============================================================ */
bool
cluster_sinval_enqueue_batch(const SharedInvalidationMessage *msgs, int n)
{
	uint32 tail;
	ClusterSinvalQueueEntry *slot;
	int i;

	if (msgs == NULL || n <= 0 || n > CLUSTER_SINVAL_BATCH_MAX || ClusterSinvalOutbound == NULL)
		return false;

	LWLockAcquire(&ClusterSinvalOutbound->lock.lock, LW_EXCLUSIVE);

	if (queue_is_full_locked(ClusterSinvalOutbound)) {
		LWLockRelease(&ClusterSinvalOutbound->lock.lock);
		pg_atomic_fetch_add_u64(&ClusterSinval->outbound_queue_full_count, 1);
		return false;
	}

	tail = pg_atomic_read_u32(&ClusterSinvalOutbound->tail);
	slot = &ClusterSinvalOutbound->slots[tail];

	slot->batch_id = pg_atomic_fetch_add_u64(&ClusterSinval->next_batch_id, 1);
	slot->nmsgs = (int16)n;
	slot->source_node = (int16)cluster_node_id;
	slot->flags = 0;
	slot->epoch = cluster_epoch_get_current();
	slot->pad = 0;
	for (i = 0; i < n; i++)
		slot->msgs[i] = msgs[i];
	slot->created_at_ts = GetCurrentTimestamp();

	pg_atomic_write_u32(&ClusterSinvalOutbound->tail, (tail + 1) % ClusterSinvalOutbound->capacity);
	LWLockRelease(&ClusterSinvalOutbound->lock.lock);

	/*
	 * Outbound fanout is LMON-owned because LMON owns the process-local
	 * tier1 TCP fds.  Wake LMON immediately; its main loop drains the
	 * outbound queue via cluster_ic_send_envelope_fanout().
	 */
	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_OUT); /* spec-7.2 D1 */
	cluster_lmon_wakeup();
	return true;
}

/*
 * spec-2.39 D2 internal helper:  enqueue with pre-assigned batch_id +
 * SINVAL_REQUIRES_ACK flag.  Used by cluster_sinval_enqueue_and_wait_ack
 * to correlate the outbound batch with the ack_wait HTAB entry.
 */
bool
cluster_sinval_enqueue_batch_with_ack_flag(const SharedInvalidationMessage *msgs, int n,
										   uint64 batch_id)
{
	uint32 tail;
	ClusterSinvalQueueEntry *slot;
	int i;

	if (msgs == NULL || n <= 0 || n > CLUSTER_SINVAL_BATCH_MAX || ClusterSinvalOutbound == NULL)
		return false;

	LWLockAcquire(&ClusterSinvalOutbound->lock.lock, LW_EXCLUSIVE);
	if (queue_is_full_locked(ClusterSinvalOutbound)) {
		LWLockRelease(&ClusterSinvalOutbound->lock.lock);
		pg_atomic_fetch_add_u64(&ClusterSinval->outbound_queue_full_count, 1);
		return false;
	}

	tail = pg_atomic_read_u32(&ClusterSinvalOutbound->tail);
	slot = &ClusterSinvalOutbound->slots[tail];
	slot->batch_id = batch_id;
	slot->nmsgs = (int16)n;
	slot->source_node = (int16)cluster_node_id;
	slot->flags = SINVAL_REQUIRES_ACK;
	slot->epoch = cluster_epoch_get_current();
	slot->pad = 0;
	for (i = 0; i < n; i++)
		slot->msgs[i] = msgs[i];
	slot->created_at_ts = GetCurrentTimestamp();
	pg_atomic_write_u32(&ClusterSinvalOutbound->tail, (tail + 1) % ClusterSinvalOutbound->capacity);
	LWLockRelease(&ClusterSinvalOutbound->lock.lock);

	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_OUT); /* spec-7.2 D1 */
	cluster_lmon_wakeup();
	return true;
}


/* ============================================================
 * HC133:  inbound nonblocking try-enqueue.  IC handler ONLY.
 *
 *	Uses LWLockConditionalAcquire.  Returns false if lock busy OR ring full;
 *	caller (IC handler) sets inbound_overflow_reset_pending and lets SI
 *	Broadcaster aux proc apply SIResetAll() as fail-safe (HC134).
 * ============================================================ */
static bool
sinval_inbound_enqueue(const SinvalBroadcastHeader *header, const SharedInvalidationMessage *msgs,
					   uint64 origin_incarnation, uint64 target_incarnation)
{
	uint32 tail;
	ClusterSinvalQueueEntry *slot;
	int i;
	int n = header->nmsgs;

	if (msgs == NULL || n <= 0 || n > CLUSTER_SINVAL_BATCH_MAX || ClusterSinvalInbound == NULL)
		return false;

	if (!LWLockConditionalAcquire(&ClusterSinvalInbound->lock.lock, LW_EXCLUSIVE))
		return false;

	if (queue_is_full_locked(ClusterSinvalInbound)) {
		LWLockRelease(&ClusterSinvalInbound->lock.lock);
		return false;
	}

	tail = pg_atomic_read_u32(&ClusterSinvalInbound->tail);
	slot = &ClusterSinvalInbound->slots[tail];

	slot->batch_id = header->batch_id;
	slot->epoch = header->epoch;
	slot->origin_incarnation = origin_incarnation;
	slot->target_incarnation = target_incarnation;
	slot->flags = header->flags;
	slot->pad = 0;
	slot->nmsgs = (int16)n;
	slot->source_node = (int16)header->source_node;
	for (i = 0; i < n; i++)
		slot->msgs[i] = msgs[i];
	slot->created_at_ts = GetCurrentTimestamp();

	pg_atomic_write_u32(&ClusterSinvalInbound->tail, (tail + 1) % ClusterSinvalInbound->capacity);
	LWLockRelease(&ClusterSinvalInbound->lock.lock);

	return true;
}


bool
cluster_sinval_inbound_try_enqueue(uint64 batch_id, const SharedInvalidationMessage *msgs, int n,
								   int32 source_node)
{
	SinvalBroadcastHeader header = { 0 };

	if (n <= 0 || n > CLUSTER_SINVAL_BATCH_MAX)
		return false;
	header.batch_id = batch_id;
	header.epoch = cluster_epoch_get_current();
	header.source_node = source_node;
	header.nmsgs = n;
	return sinval_inbound_enqueue(&header, msgs, 0, 0);
}

/* Validate this delivery's epoch and both incarnations before accepting a
 * local SI installation obligation. Author: SqlRush <sqlrush@gmail.com> */
static void
sinval_receive_publication(const ClusterICEnvelope *env, const void *payload)
{
	const SinvalPublicationHeader *pub = payload;
	const SinvalBroadcastHeader *hdr = &pub->base;
	const SharedInvalidationMessage *msgs;

	if (env->payload_length < sizeof(*pub)
		|| hdr->flags != (SINVAL_PUBLICATION | SINVAL_REQUIRES_ACK) || hdr->batch_id == 0
		|| hdr->nmsgs == 0 || hdr->nmsgs > CLUSTER_SINVAL_BATCH_MAX
		|| env->payload_length != sizeof(*pub) + hdr->nmsgs * sizeof(*msgs) || hdr->source_node < 0
		|| hdr->source_node >= CLUSTER_MAX_NODES || hdr->source_node == cluster_node_id
		|| env->source_node_id != (uint32)hdr->source_node
		|| cluster_conf_lookup_node(hdr->source_node) == NULL || pub->origin_incarnation == 0
		|| pub->target_incarnation == 0) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}
	if (hdr->epoch != cluster_epoch_get_current()
		|| pub->target_incarnation != cluster_qvotec_get_self_incarnation()
		|| cluster_membership_get_state(hdr->source_node) != CLUSTER_MEMBER_MEMBER
		|| pub->origin_incarnation
			   != cluster_membership_get_last_admitted_incarnation(hdr->source_node)) {
		pg_atomic_fetch_add_u64(&ClusterSinval->stale_epoch_drop_count, 1);
		return;
	}
	msgs = (const SharedInvalidationMessage *)((const char *)payload + sizeof(*pub));
	for (int i = 0; i < hdr->nmsgs; i++) {
		if (msgs[i].id == SHAREDINVALKO_COMMIT_ID
				? !SharedInvalKoCommitIsValid(&msgs[i].ko)
				: (msgs[i].id < SHAREDINVALSNAPSHOT_ID || msgs[i].id >= SysCacheSize)) {
			pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
			return;
		}
	}
	if (!cluster_normal_stop_service_new_work(false))
		return;
	if (sinval_inbound_enqueue(hdr, msgs, pub->origin_incarnation, pub->target_incarnation))
		pg_atomic_fetch_add_u64(&ClusterSinval->broadcast_receive_count, 1);
	else {
		pg_atomic_fetch_add_u64(&ClusterSinval->inbound_queue_full_count, 1);
		pg_atomic_write_u32(&ClusterSinval->inbound_overflow_reset_pending, 1);
	}
	cluster_sinval_set_proc_latch();
}

/* ============================================================
 * D5:  IC inbound handler — validate-only path.
 *
 *	HC133:  nonblocking;  no LWLockAcquire (only LWLockConditionalAcquire
 *	via try-enqueue);  no SIInsertDataEntries (deferred to aux process).
 *
 *	HC135:  source_node ≠ self envelope-level echo defense (auxiliary;
 *	HC132 outbound queue 独立 is the only hard echo防线).
 * ============================================================ */
static void
cluster_sinval_handle_envelope(const ClusterICEnvelope *env, const void *payload)
{
	const SinvalBroadcastHeader *hdr = (const SinvalBroadcastHeader *)payload;
	const SharedInvalidationMessage *msgs;
	uint64 current_epoch;

	if (ClusterSinval == NULL)
		return;

	/* spec-2.38 D14:  fault inject — SKIP bypasses validation entirely.
	 * Used by TAP to reproduce HC135 echo-defense violation scenarios. */
	CLUSTER_INJECTION_POINT("cluster-sinval-receive-skip-validate");
	if (cluster_injection_should_skip("cluster-sinval-receive-skip-validate")) {
		if (!cluster_normal_stop_service_new_work(false))
			return;
		msgs = (const SharedInvalidationMessage *)((const char *)hdr + sizeof(*hdr));
		if (cluster_sinval_inbound_try_enqueue(hdr->batch_id, msgs, hdr->nmsgs, hdr->source_node))
			pg_atomic_fetch_add_u64(&ClusterSinval->broadcast_receive_count, 1);
		cluster_sinval_set_proc_latch();
		return;
	}

	if (env->payload_length < (uint32)sizeof(SinvalBroadcastHeader)) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}

	if ((hdr->flags & SINVAL_PUBLICATION) != 0) {
		sinval_receive_publication(env, payload);
		return;
	}

	/* spec-2.39 v0.3 P1:  RESET-all broadcast sentinel — nmsgs MUST == 0 +
	 * payload_length MUST == sizeof(header).  No tail validation, no ACK,
	 * no inbound enqueue;  remote直调 SIResetAll fail-safe.  REQUIRES_ACK
	 * 与本 flag 互斥 (wire ABI 强制). */
	if ((hdr->flags & SINVAL_RESET_ALL_BROADCAST) != 0) {
		if ((hdr->flags & SINVAL_REQUIRES_ACK) != 0 || (hdr->flags & ~SINVAL_KNOWN_FLAGS) != 0
			|| hdr->nmsgs != 0 || env->payload_length != (uint32)sizeof(SinvalBroadcastHeader)) {
			pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
			return;
		}
		current_epoch = cluster_epoch_get_current();
		if (hdr->epoch != current_epoch) {
			pg_atomic_fetch_add_u64(&ClusterSinval->stale_epoch_drop_count, 1);
			return;
		}
		if (hdr->source_node < 0 || hdr->source_node >= CLUSTER_MAX_NODES
			|| hdr->source_node == cluster_node_id
			|| env->source_node_id != (uint32)hdr->source_node
			|| cluster_conf_lookup_node(hdr->source_node) == NULL) {
			pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
			return;
		}
		/* Fail-safe propagation:  ask SinvalBcast aux to do SIResetAll
		 * via the existing spec-2.38 inbound_overflow_reset_pending path
		 * (reuse,  not加 new counter). */
		if (!cluster_normal_stop_service_new_work(false))
			return;
		pg_atomic_write_u32(&ClusterSinval->inbound_overflow_reset_pending, 1);
		pg_atomic_fetch_add_u64(&ClusterSinval->inbound_overflow_reset_count, 1);
		cluster_sinval_set_proc_latch();
		return;
	}

	if (hdr->nmsgs == 0 || hdr->nmsgs > CLUSTER_SINVAL_BATCH_MAX) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}
	if (env->payload_length
		!= (uint32)(sizeof(SinvalBroadcastHeader)
					+ hdr->nmsgs * sizeof(SharedInvalidationMessage))) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}
	/* spec-2.39 D7 (v0.3 P1):  reject unknown flag bits;known bits =
	 * SINVAL_KNOWN_FLAGS (REQUIRES_ACK | RESET_ALL_BROADCAST).  Bound
	 * checks + envelope source_node consistency + declared membership. */
	if ((hdr->flags & ~SINVAL_KNOWN_FLAGS) != 0 || hdr->source_node < 0
		|| hdr->source_node >= CLUSTER_MAX_NODES || env->source_node_id != (uint32)hdr->source_node
		|| cluster_conf_lookup_node(hdr->source_node) == NULL) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}

	/* HC100 epoch check */
	current_epoch = cluster_epoch_get_current();
	if (hdr->epoch != current_epoch) {
		pg_atomic_fetch_add_u64(&ClusterSinval->stale_epoch_drop_count, 1);
		return;
	}

	/* HC135 envelope-level echo defense */
	if (hdr->source_node == cluster_node_id) {
		pg_atomic_fetch_add_u64(&ClusterSinval->echo_dropped_count, 1);
		return;
	}

	/* Existing ACK matching remains allowed; this is admission of a new
	 * application responsibility after original envelope/identity checks. */
	if (!cluster_normal_stop_service_new_work(false))
		return;
	msgs = (const SharedInvalidationMessage *)((const char *)hdr + sizeof(*hdr));
	for (int i = 0; i < hdr->nmsgs; i++) {
		/* A native/nontransactional message has no commit provenance. */
		if (msgs[i].id == SHAREDINVALKO_COMMIT_ID) {
			pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
			return;
		}
	}

	/* HC133 nonblocking try-enqueue;  failure → fail-safe SIResetAll
	 * by aux process (set flag,  no silent stale).
	 *
	 * The broadcaster emits DONE after native SI insertion. If this ring
	 * is full, request a local reset but leave the sender awaiting delivery. */
	{
		bool enq_ok = sinval_inbound_enqueue(hdr, msgs, 0, 0);

		if (!enq_ok) {
			pg_atomic_fetch_add_u64(&ClusterSinval->inbound_queue_full_count, 1);
			pg_atomic_write_u32(&ClusterSinval->inbound_overflow_reset_pending, 1);
		} else {
			pg_atomic_fetch_add_u64(&ClusterSinval->broadcast_receive_count, 1);
		}
	}

	cluster_sinval_set_proc_latch();
}


/* ============================================================
 * D4:  aux process drain helpers — called from SI Broadcaster main loop.
 * ============================================================ */
void
cluster_sinval_drain_outbound_and_broadcast(void)
{
	int drained = 0;
	int batch_limit = cluster_sinval_broadcast_batch_size;

	if (ClusterSinvalOutbound == NULL)
		return;

	if (MyBackendType != B_LMON)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("cluster_sinval_drain_outbound_and_broadcast: callable only "
							   "from LMON process context"),
						errhint("SINVAL outbound broadcast must be LMON-mediated because tier1 "
								"TCP file descriptors are LMON process-local.")));

	sinval_publication_retry();
	while (drained < batch_limit) {
		ClusterSinvalQueueEntry local;
		uint32 head;
		SinvalBroadcastHeader hdr;
		Size payload_len;
		char *buf;
		ClusterICFanoutResult per_peer[CLUSTER_MAX_NODES];
		int peer;
		bool sent_any = false;

		LWLockAcquire(&ClusterSinvalOutbound->lock.lock, LW_EXCLUSIVE);
		if (queue_is_empty_locked(ClusterSinvalOutbound)) {
			LWLockRelease(&ClusterSinvalOutbound->lock.lock);
			break;
		}
		head = pg_atomic_read_u32(&ClusterSinvalOutbound->head);
		local = ClusterSinvalOutbound->slots[head];
		pg_atomic_write_u32(&ClusterSinvalOutbound->head,
							(head + 1) % ClusterSinvalOutbound->capacity);
		LWLockRelease(&ClusterSinvalOutbound->lock.lock);

		memset(&hdr, 0, sizeof(hdr));
		hdr.batch_id = local.batch_id;
		hdr.epoch = local.epoch;
		hdr.source_node = cluster_node_id;
		hdr.nmsgs = (uint16)local.nmsgs;
		hdr.flags = local.flags; /* spec-2.39 D7:  carry REQUIRES_ACK / RESET_ALL_BROADCAST */

		payload_len
			= sizeof(SinvalBroadcastHeader) + local.nmsgs * sizeof(SharedInvalidationMessage);
		buf = (char *)palloc0(payload_len);
		memcpy(buf, &hdr, sizeof(hdr));
		if (local.nmsgs > 0)
			memcpy(buf + sizeof(hdr), local.msgs, local.nmsgs * sizeof(SharedInvalidationMessage));

		/* spec-2.38 D14:  fault inject — SKIP makes broadcaster silently
		 * drop the batch (still consumes from outbound queue for fast-
		 * forward semantics) and bumps echo_dropped_count for TAP
		 * observability without surfacing failure to caller. */
		CLUSTER_INJECTION_POINT("cluster-sinval-broadcast-drop-send");
		if (cluster_injection_should_skip("cluster-sinval-broadcast-drop-send")) {
			pg_atomic_fetch_add_u64(&ClusterSinval->echo_dropped_count, 1);
			pfree(buf);
			drained++;
			continue;
		}

		cluster_ic_send_envelope_fanout(PGRAC_IC_MSG_SINVAL, buf, payload_len, per_peer);
		/* spec-2.39 D8:  3-way partial-fail counter classification. */
		for (peer = 0; peer < CLUSTER_MAX_NODES; peer++) {
			switch (per_peer[peer]) {
			case CLUSTER_IC_FANOUT_DONE:
				sent_any = true;
				/* spec-5.14 D2 class 5 (conservative belt): record the cross-node
				 * sinval send.  Runs in LMON (no user transaction), so this is
				 * effectively a counter-only signal; the genuine fail-stop
				 * dependencies are the backend-context classes 1/2/4. */
				cluster_touched_peers_stamp(peer, CLUSTER_TOUCH_SINVAL);
				break;
			case CLUSTER_IC_FANOUT_WOULD_BLOCK:
			case CLUSTER_IC_FANOUT_NOT_ADMITTED:
				pg_atomic_fetch_add_u64(&ClusterSinval->fanout_would_block_count, 1);
				break;
			case CLUSTER_IC_FANOUT_HARD_ERROR:
				pg_atomic_fetch_add_u64(&ClusterSinval->fanout_hard_error_count, 1);
				break;
			case CLUSTER_IC_FANOUT_PEER_DOWN:
				/* PEER_DOWN includes self + non-declared peers — only count
				 * declared peers via cluster_conf_lookup_node check. */
				if (peer != cluster_node_id && cluster_conf_lookup_node(peer) != NULL)
					pg_atomic_fetch_add_u64(&ClusterSinval->fanout_peer_down_count, 1);
				break;
			}
		}
		if (sent_any)
			pg_atomic_fetch_add_u64(&ClusterSinval->broadcast_send_count, 1);

		pfree(buf);
		drained++;
	}
}

/* The original SI auxiliary owns commit effects before publication ACK.
 * Native insertion/overflow RESET cannot stand in for this exact consumer. */
static bool
sinval_apply_ko_commits(const ClusterSinvalQueueEntry *entry)
{
	bool contains_ko = false;

	for (int i = 0; i < entry->nmsgs; i++) {
		if (entry->msgs[i].id != SHAREDINVALKO_COMMIT_ID)
			continue;
		if (!SharedInvalKoCommitIsValid(&entry->msgs[i].ko))
			return false;
		contains_ko = true;
	}
	if (!contains_ko)
		return true;
	/* Revalidate after the queue handoff. A stale boot or a testing/native
	 * enqueue without the authenticated header cannot retire any operation. */
	if (entry->flags != (SINVAL_PUBLICATION | SINVAL_REQUIRES_ACK) || entry->epoch == 0
		|| entry->epoch != cluster_epoch_get_current() || entry->source_node < 0
		|| entry->source_node >= CLUSTER_MAX_NODES || entry->source_node == cluster_node_id
		|| entry->origin_incarnation == 0 || entry->target_incarnation == 0
		|| entry->target_incarnation != cluster_qvotec_get_self_incarnation()
		|| cluster_membership_get_state(entry->source_node) != CLUSTER_MEMBER_MEMBER
		|| entry->origin_incarnation
			   != cluster_membership_get_last_admitted_incarnation(entry->source_node))
		return false;
	for (int i = 0; i < entry->nmsgs; i++) {
		if (entry->msgs[i].id == SHAREDINVALKO_COMMIT_ID
			&& !cluster_ko_peer_commit_v3(entry->source_node, entry->epoch,
										  entry->origin_incarnation, entry->target_incarnation,
										  SharedInvalKoCommitBatchId(&entry->msgs[i].ko)))
			return false;
	}
	return true;
}

void
cluster_sinval_drain_inbound_and_apply(void)
{
	int drained = 0;
	int batch_limit = cluster_sinval_broadcast_batch_size;

	if (ClusterSinvalInbound == NULL)
		return;

	while (drained < batch_limit) {
		ClusterSinvalQueueEntry local;
		uint32 head;

		LWLockAcquire(&ClusterSinvalInbound->lock.lock, LW_EXCLUSIVE);
		if (queue_is_empty_locked(ClusterSinvalInbound)) {
			LWLockRelease(&ClusterSinvalInbound->lock.lock);
			break;
		}
		head = pg_atomic_read_u32(&ClusterSinvalInbound->head);
		local = ClusterSinvalInbound->slots[head];
		pg_atomic_write_u32(&ClusterSinvalInbound->head,
							(head + 1) % ClusterSinvalInbound->capacity);
		LWLockRelease(&ClusterSinvalInbound->lock.lock);

		/* A newly admitted incarnation cannot ACK its first publication
		 * until a full native RESET for this epoch has been installed.
		 * Keep the sender's obligation alive; its retry supplies the batch. */
		if ((local.flags & SINVAL_PUBLICATION) != 0
			&& !cluster_sinval_reconfig_reset_ready(local.epoch)) {
			drained++;
			continue;
		}
		if (!sinval_apply_ko_commits(&local)) {
			/* Keep the sender's retained publication unacknowledged. Retry
			 * replays the exact marker; earlier members are idempotent. */
			drained++;
			continue;
		}

		/* aux process context — LWLock OK; SIInsertDataEntries can take
		 * SInvalWriteLock and trigger reset broadcast internally. */
		if ((local.flags & SINVAL_PUBLICATION) != 0) {
			RelationCacheInitFilePreInvalidateAll();
			SendSharedInvalidMessages(local.msgs, local.nmsgs);
			RelationCacheInitFilePostInvalidate();
		} else
			SendSharedInvalidMessages(local.msgs, local.nmsgs);
		/* PGRAC: receipt is complete only after every local backend can
		 * observe the native SI queue entry or its overflow reset. */
		if ((local.flags & SINVAL_PUBLICATION) != 0)
			sinval_publication_ack_enqueue(&local);
		else if ((local.flags & SINVAL_REQUIRES_ACK) != 0)
			cluster_sinval_ack_outbound_enqueue(local.batch_id, local.source_node, SINVAL_ACK_DONE,
												local.epoch);
		pg_atomic_fetch_add_u64(&ClusterSinval->inject_local_queue_count, 1);

		/* spec-5.2 D1 (G3):  advance the relsize apply barrier for every
		 * SHAREDINVALSMGR_ID message that just entered the local SI queue.
		 * Backends pick these up on their next AcceptInvalidationMessages
		 * (lock acquire) and re-stat the shared file. */
		{
			int i;

			for (i = 0; i < local.nmsgs; i++)
				if (local.msgs[i].id == SHAREDINVALSMGR_ID)
					pg_atomic_fetch_add_u64(&ClusterSinval->smgr_inval_applied_count, 1);
		}

		drained++;
	}
}

void
cluster_sinval_apply_inbound_overflow_reset_if_pending(void)
{
	uint32 pending;
	uint64 requested, completed;
	bool exhausted = false;

	if (ClusterSinval == NULL)
		return;

	pending = pg_atomic_exchange_u32(&ClusterSinval->inbound_overflow_reset_pending, 0);
	SpinLockAcquire(&ClusterSinval->reset_lock);
	/* Retain even an unnumbered overflow/sentinel request across errors
	 * while removing init files. Clearing the flag alone loses that work. */
	if (pending != 0) {
		if (ClusterSinval->reset_requested == PG_UINT64_MAX)
			exhausted = true;
		else
			ClusterSinval->reset_requested++;
	}
	requested = ClusterSinval->reset_requested;
	completed = ClusterSinval->reset_completed;
	SpinLockRelease(&ClusterSinval->reset_lock);
	if (exhausted)
		elog(PANIC, "catalog cache reset identity space exhausted");
	if (pending != 0 || requested != completed) {
		/* Fail-safe local cache reset (HC134) — backend AcceptInvalidation-
		 * Messages will reset its local caches on next lock acquire. */
		RelationCacheInitFilePreInvalidateAll();
		SIResetAll();
		RelationCacheInitFilePostInvalidate();
		/* A request arriving during this reset needs a later installation. */
		SpinLockAcquire(&ClusterSinval->reset_lock);
		ClusterSinval->reset_completed = requested;
		SpinLockRelease(&ClusterSinval->reset_lock);
		pg_atomic_fetch_add_u64(&ClusterSinval->inbound_overflow_reset_count, 1);
	}
}

/* Nonblocking producer side; only the SI broadcaster completes tickets.
 * No transaction, catalog lookup or cluster lock is needed to reset caches.
 * Author: SqlRush <sqlrush@gmail.com> */
static uint64
sinval_request_reset(uint64 epoch, bool force)
{
	uint64 ticket;
	bool exhausted = false;
	bool queued = false;

	if (ClusterSinval == NULL)
		return 0;
	SpinLockAcquire(&ClusterSinval->reset_lock);
	if (force || epoch != ClusterSinval->reconfig_reset_epoch) {
		if (ClusterSinval->reset_requested == PG_UINT64_MAX)
			exhausted = true;
		else {
			ClusterSinval->reset_requested++;
			queued = true;
			if (epoch != 0) {
				ClusterSinval->reconfig_reset_epoch = epoch;
				ClusterSinval->reconfig_reset_ticket = ClusterSinval->reset_requested;
			}
		}
	}
	ticket = epoch == 0 ? ClusterSinval->reset_requested : ClusterSinval->reconfig_reset_ticket;
	SpinLockRelease(&ClusterSinval->reset_lock);
	if (exhausted)
		elog(PANIC, "catalog cache reset identity space exhausted");
	if (queued)
		cluster_sinval_set_proc_latch();
	return ticket;
}

uint64
cluster_sinval_request_reset(void)
{
	return sinval_request_reset(0, true);
}

bool
cluster_sinval_reset_is_complete(uint64 ticket)
{
	bool complete;

	if (ClusterSinval == NULL || ticket == 0)
		return false;
	SpinLockAcquire(&ClusterSinval->reset_lock);
	complete = ticket <= ClusterSinval->reset_completed;
	SpinLockRelease(&ClusterSinval->reset_lock);
	return complete;
}

bool
cluster_sinval_reconfig_reset_ready(uint64 epoch)
{
	uint64 ticket;

	if (!cluster_shared_catalog)
		return true;
	if (epoch == 0 || epoch != cluster_epoch_get_current())
		return false;
	ticket = sinval_request_reset(epoch, false);
	return cluster_sinval_reset_is_complete(ticket) && epoch == cluster_epoch_get_current();
}


/* ============================================================
 * Shmem region registration — registered with the cluster shmem registry.
 * ============================================================ */

static const ClusterShmemRegion cluster_sinval_outbound_region = {
	.name = "pgrac cluster sinval outbound",
	.size_fn = cluster_sinval_outbound_shmem_size,
	.init_fn = cluster_sinval_outbound_shmem_init,
	.lwlock_count = 0,
	.owner_subsys = "cluster_sinval",
	.reserved_flags = 0,
};

static const ClusterShmemRegion cluster_sinval_inbound_region = {
	.name = "pgrac cluster sinval inbound",
	.size_fn = cluster_sinval_inbound_shmem_size,
	.init_fn = cluster_sinval_inbound_shmem_init,
	.lwlock_count = 0,
	.owner_subsys = "cluster_sinval",
	.reserved_flags = 0,
};

/* spec-2.39 D3:  ack_wait HTAB shmem region. */
static const ClusterShmemRegion cluster_sinval_ack_wait_region = {
	.name = "pgrac cluster sinval ack wait",
	.size_fn = cluster_sinval_ack_wait_shmem_size,
	.init_fn = cluster_sinval_ack_wait_shmem_init,
	.lwlock_count = 1,
	.owner_subsys = "cluster_sinval",
	.reserved_flags = 0,
};

/* spec-2.39 D5:  ack_outbound ring shmem region. */
static const ClusterShmemRegion cluster_sinval_ack_outbound_region = {
	.name = "pgrac cluster sinval ack outbound",
	.size_fn = cluster_sinval_ack_outbound_shmem_size,
	.init_fn = cluster_sinval_ack_outbound_shmem_init,
	.lwlock_count = 1,
	.owner_subsys = "cluster_sinval",
	.reserved_flags = 0,
};

void
cluster_sinval_module_init(void)
{
	cluster_shmem_register_region(&cluster_sinval_outbound_region);
	cluster_shmem_register_region(&cluster_sinval_inbound_region);
	cluster_shmem_register_region(&cluster_sinval_ack_wait_region);
	cluster_shmem_register_region(&cluster_sinval_ack_outbound_region);
}


/* ============================================================
 * IC msg type registration (HC139 producer mask).
 * ============================================================ */
static const ClusterICMsgTypeInfo cluster_sinval_msg_info = {
	.msg_type = PGRAC_IC_MSG_SINVAL,
	.name = "cluster_sinval",
	.allowed_producer_mask = CLUSTER_IC_PRODUCER_SINVAL_FANOUT,
	.broadcast_ok = true,
	.handler = cluster_sinval_handle_envelope,
};

/* spec-2.39 D4 + D6:  SINVAL_ACK msg_type 19 dispatch table entry. */
static const ClusterICMsgTypeInfo cluster_sinval_ack_msg_info = {
	.msg_type = PGRAC_IC_MSG_SINVAL_ACK,
	.name = "cluster_sinval_ack",
	.allowed_producer_mask = CLUSTER_IC_PRODUCER_SINVAL_ACK,
	.broadcast_ok = false, /* single-peer (sender) not fanout */
	.handler = cluster_sinval_handle_ack_envelope,
};

void
cluster_sinval_register_msg_type(void)
{
	cluster_ic_register_msg_type(&cluster_sinval_msg_info);
	cluster_ic_register_msg_type(&cluster_sinval_ack_msg_info);
}


/* ============================================================
 * Latch wake-up — used by enqueue / IC handler.
 * ============================================================ */
void
cluster_sinval_register_proc_latch(Latch *latch)
{
	ClusterSinvalBcastLatch = latch;
	if (ClusterSinval != NULL)
		pg_atomic_write_u32(&ClusterSinval->sinval_bcast_pid, (uint32)MyProcPid);
}

void
cluster_sinval_unregister_proc_latch(void)
{
	if (ClusterSinval != NULL
		&& (pid_t)pg_atomic_read_u32(&ClusterSinval->sinval_bcast_pid) == MyProcPid)
		pg_atomic_write_u32(&ClusterSinval->sinval_bcast_pid, 0);
	if (ClusterSinvalBcastLatch != NULL)
		ClusterSinvalBcastLatch = NULL;
}

/*
 * cluster_sinval_set_proc_latch -- wake SinvalBcast aux process.
 *
 *	In-process(SinvalBcast itself):  SetLatch(local latch)直接走。
 *	Cross-process(LMON / IC handler context / backend after enqueue_batch
 *	had previously woken SinvalBcast directly — now wakes LMON instead):
 *	  从 shmem 读 sinval_bcast_pid + kill(SIGUSR1)。Wake 依赖
 *	  procsignal_sigusr1_handler 末尾 SetLatch(MyLatch) 兜底
 *	  (src/backend/storage/ipc/procsignal.c:711),**不依赖** ProcSignalInit
 *	  slot —— SinvalBcast 故意跳过 ProcSignalInit(spec-2.18 LMS / 2.19 LMD
 *	  / 2.38 SinvalBcast 同款 lifecycle 简化),CheckProcSignal 各分支因
 *	  MyProcSignalSlot=NULL 自动 no-op,handler 末尾 SetLatch(MyLatch) 仍
 *	  fire → WaitLatch 解阻。Hardening v1.0.1 L172 family。
 */
void
cluster_sinval_set_proc_latch(void)
{
	pid_t pid;

	if (ClusterSinvalBcastLatch != NULL) {
		SetLatch(ClusterSinvalBcastLatch);
		return;
	}

	if (ClusterSinval == NULL)
		return;

	pid = (pid_t)pg_atomic_read_u32(&ClusterSinval->sinval_bcast_pid);
	if (pid > 0 && pid != MyProcPid)
		(void)kill(pid, SIGUSR1);
}


/* ============================================================
 * D10:  counter accessors — exposed via dump_sinval (cluster_debug.c).
 * ============================================================ */
uint64
cluster_sinval_get_broadcast_send_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->broadcast_send_count) : 0;
}
uint64
cluster_sinval_get_broadcast_receive_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->broadcast_receive_count) : 0;
}
uint64
cluster_sinval_get_inject_local_queue_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->inject_local_queue_count) : 0;
}
uint64
cluster_sinval_get_outbound_queue_full_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->outbound_queue_full_count) : 0;
}
uint64
cluster_sinval_get_inbound_queue_full_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->inbound_queue_full_count) : 0;
}
uint64
cluster_sinval_get_inbound_overflow_reset_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->inbound_overflow_reset_count) : 0;
}
uint64
cluster_sinval_get_validation_drop_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->validation_drop_count) : 0;
}
uint64
cluster_sinval_get_stale_epoch_drop_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->stale_epoch_drop_count) : 0;
}
uint64
cluster_sinval_get_echo_dropped_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->echo_dropped_count) : 0;
}

/* ============================================================
 * spec-2.39 D8/D9:  6 NEW counter accessors (3 fanout + 3 ack).
 * ============================================================ */
uint64
cluster_sinval_get_fanout_would_block_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->fanout_would_block_count) : 0;
}
uint64
cluster_sinval_get_fanout_hard_error_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->fanout_hard_error_count) : 0;
}
uint64
cluster_sinval_get_fanout_peer_down_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->fanout_peer_down_count) : 0;
}
uint64
cluster_sinval_get_ack_received_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->ack_received_count) : 0;
}
uint64
cluster_sinval_get_ack_timeout_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->ack_timeout_count) : 0;
}
uint64
cluster_sinval_get_ack_orphan_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->ack_orphan_count) : 0;
}

uint64
cluster_sinval_get_smgr_inval_applied_count(void)
{
	return ClusterSinval ? pg_atomic_read_u64(&ClusterSinval->smgr_inval_applied_count) : 0;
}

/*
 * spec-5.2 D1 — is the outbound broadcast path attached in this process?
 *
 *	cluster_sinval_enqueue_batch() returns false BOTH when the outbound
 *	queue is genuinely full AND when it is simply not attached (single
 *	node, bootstrap, cluster disabled).  Callers that must fail-closed on
 *	a full queue (e.g. cluster_smgr_invalidate_relation, H2) use this
 *	predicate first to tell the two apart — a NULL outbound is a benign
 *	"no peers to tell", not a backpressure failure.
 */
bool
cluster_sinval_is_active(void)
{
	return ClusterSinvalOutbound != NULL;
}

/*
 * spec-5.2 D1 (H2):  public request for a coarse RESET-all broadcast.
 *
 *	Called by cluster_smgr_invalidate_relation() when an outbound relsize
 *	invalidation cannot be enqueued (queue full) inside a critical section,
 *	where ereport(ERROR) is not allowed.  Sets the enqueuer-side pending
 *	flag and wakes LMON, which fans out the SINVAL_RESET_ALL_BROADCAST
 *	sentinel (same mechanism the spec-2.39 ack path uses).  NULL-guarded so
 *	pre-shmem / cluster-disabled call sites are safe no-ops.
 */
void
cluster_sinval_request_reset_all_broadcast(void)
{
	if (ClusterSinval == NULL)
		return;
	pg_atomic_write_u32(&ClusterSinval->reset_all_broadcast_pending, 1);
	cluster_lmon_wakeup();
}


/* ============================================================
 * spec-2.39 D3 + D5:  ack_wait HTAB + ack_outbound ring.
 * ============================================================ */

#include "cluster/cluster_cssd.h" /* cluster_cssd_get_peer_state */
#include "storage/standby.h"	  /* MyBackendId not actually needed but keeps header chain */

typedef struct ClusterSinvalAckWaitEntry {
	uint64 batch_id; /* HTAB key */
	int32 enqueuer_pgprocno;
	int32 ko_enqueuer_pid;
	uint32 ko_failed_peer_mask;
	uint32 alive_peer_mask;
	uint32 ack_received_mask;
	TimestampTz deadline_us;
	uint16 status; /* ClusterSinvalAckStatus aggregate (DONE if all DONE) */
	uint16 completion_signaled;
	bool publication;
	uint16 nmsgs;
	uint64 epoch;
	uint64 origin_incarnation;
	uint64 targets[2];
	uint64 received[2];
	uint64 target_incarnation[CLUSTER_MAX_NODES];
	TimestampTz retry_at;
	SharedInvalidationMessage msgs[CLUSTER_SINVAL_BATCH_MAX];
} ClusterSinvalAckWaitEntry;

typedef struct ClusterSinvalAckOutboundEntry {
	uint64 batch_id;
	uint64 epoch;
	uint64 origin_incarnation;
	uint64 target_incarnation;
	int32 sender_node; /* peer to ACK back */
	uint16 status;	   /* ClusterSinvalAckStatus */
	uint16 pad;
} ClusterSinvalAckOutboundEntry;

typedef struct ClusterSinvalAckOutboundRing {
	pg_atomic_uint32 head;
	pg_atomic_uint32 tail;
	uint32 capacity;
	LWLockPadded lock;
	ClusterSinvalAckOutboundEntry slots[FLEXIBLE_ARRAY_MEMBER];
} ClusterSinvalAckOutboundRing;

#define CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY 64

static HTAB *ClusterSinvalAckWaitHTAB = NULL;
static LWLock *ClusterSinvalAckWaitLock = NULL;
static ClusterSinvalAckOutboundRing *ClusterSinvalAckOutbound = NULL;

static bool
sinval_publication_complete(const ClusterSinvalAckWaitEntry *entry)
{
	return entry->received[0] == entry->targets[0] && entry->received[1] == entry->targets[1];
}

static bool
sinval_publication_cohort_matches(const ClusterSinvalAckWaitEntry *entry,
								  const ClusterR4MembershipSnapshot *cohort)
{
	uint64 targets[2] = { cohort->admitted_members_lo, cohort->admitted_members_hi };

	targets[cluster_node_id / 64] &= ~(UINT64_C(1) << (cluster_node_id % 64));
	if (entry->epoch != cohort->formation_epoch || entry->targets[0] != targets[0]
		|| entry->targets[1] != targets[1])
		return false;
	for (int node = 0; node < CLUSTER_MAX_NODES; node++)
		if ((targets[node / 64] & (UINT64_C(1) << (node % 64))) != 0
			&& entry->target_incarnation[node] != cohort->admitted_incarnation[node])
			return false;
	return true;
}

/* A commit owns this exact admitted cohort, including an unreachable member.
 * Membership recovery, not heartbeat liveness, can retire its obligation. */
static bool
sinval_read_membership(ClusterR4MembershipSnapshot *out)
{
	uint64 self_bit;

	if (cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| !cluster_reconfig_lmon_snapshot_r4_membership(out) || out->formation_epoch == 0
		|| out->local_self_boot_incarnation == 0)
		return false;
	self_bit = UINT64_C(1) << (cluster_node_id % 64);
	if (((cluster_node_id < 64 ? out->admitted_members_lo : out->admitted_members_hi) & self_bit)
			== 0
		|| out->admitted_incarnation[cluster_node_id] != out->local_self_boot_incarnation)
		return false;
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		uint64 mask = node < 64 ? out->admitted_members_lo : out->admitted_members_hi;

		if ((mask & (UINT64_C(1) << (node % 64))) != 0 && out->admitted_incarnation[node] == 0)
			return false;
	}
	return true;
}

/* Called before the durable transaction commit; ERROR is still abortable.
 * Author: SqlRush <sqlrush@gmail.com> */
void
cluster_sinval_prepare_commit(void)
{
	SinvalCommitMembershipValid = false;
	if (!cluster_shared_catalog || !cluster_peer_mode_enabled())
		return;
	if (cluster_sinval_ack_mode == CLUSTER_SINVAL_ACK_MODE_NONE || ClusterSinval == NULL
		|| ClusterSinvalAckWaitHTAB == NULL || MyProc == NULL
		|| !sinval_read_membership(&SinvalCommitMembership))
		ereport(ERROR, (errcode(ERRCODE_CLUSTER_CATALOG_AUTHORITY_UNAVAILABLE),
						errmsg("catalog invalidation publication is not ready")));
	SinvalCommitMembershipValid = true;
}

void
cluster_sinval_clear_commit(void)
{
	SinvalCommitMembershipValid = false;
	memset(&SinvalCommitMembership, 0, sizeof(SinvalCommitMembership));
}

/* The payload and cohort become LMON-owned together under the ACK lock. */
static bool
sinval_publication_begin(uint64 batch_id, const ClusterR4MembershipSnapshot *cohort,
						 const SharedInvalidationMessage *msgs, int n)
{
	ClusterSinvalAckWaitEntry *entry;
	bool found;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_ENTER_NULL, &found);
	if (entry == NULL) {
		LWLockRelease(ClusterSinvalAckWaitLock);
		return false;
	}
	if (found)
		elog(PANIC, "duplicate catalog publication identity");
	memset(entry, 0, sizeof(*entry));
	entry->batch_id = batch_id;
	entry->enqueuer_pgprocno = MyProc->pgprocno;
	entry->publication = true;
	entry->nmsgs = n;
	entry->epoch = cohort->formation_epoch;
	entry->origin_incarnation = cohort->local_self_boot_incarnation;
	entry->targets[0] = cohort->admitted_members_lo;
	entry->targets[1] = cohort->admitted_members_hi;
	entry->targets[cluster_node_id / 64] &= ~(UINT64_C(1) << (cluster_node_id % 64));
	memcpy(entry->target_incarnation, cohort->admitted_incarnation,
		   sizeof(entry->target_incarnation));
	memcpy(entry->msgs, msgs, n * sizeof(*msgs));
	LWLockRelease(ClusterSinvalAckWaitLock);
	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_OUT);
	cluster_lmon_wakeup();
	return true;
}

static void
sinval_publication_send(const ClusterSinvalAckWaitEntry *entry)
{
	struct {
		SinvalPublicationHeader hdr;
		SharedInvalidationMessage msgs[CLUSTER_SINVAL_BATCH_MAX];
	} frame = { 0 };

	frame.hdr.base.batch_id = entry->batch_id;
	frame.hdr.base.epoch = entry->epoch;
	frame.hdr.base.source_node = cluster_node_id;
	frame.hdr.base.nmsgs = entry->nmsgs;
	frame.hdr.base.flags = SINVAL_PUBLICATION | SINVAL_REQUIRES_ACK;
	frame.hdr.origin_incarnation = entry->origin_incarnation;
	memcpy(frame.msgs, entry->msgs, entry->nmsgs * sizeof(frame.msgs[0]));
	for (int node = 0; node < CLUSTER_MAX_NODES; node++) {
		uint64 bit = UINT64_C(1) << (node % 64);
		ClusterICSendResult result;

		if (((entry->targets[node / 64] & ~entry->received[node / 64]) & bit) == 0)
			continue;
		frame.hdr.target_incarnation = entry->target_incarnation[node];
		if (cluster_injection_should_skip("cluster-sinval-broadcast-drop-send"))
			continue;
		result = cluster_ic_send_envelope(PGRAC_IC_MSG_SINVAL, node, &frame,
										  sizeof(frame.hdr) + entry->nmsgs * sizeof(frame.msgs[0]));
		if (result == CLUSTER_IC_SEND_DONE)
			pg_atomic_fetch_add_u64(&ClusterSinval->broadcast_send_count, 1);
		else
			pg_atomic_fetch_add_u64(&ClusterSinval->fanout_would_block_count, 1);
	}
}

/* LMON retries retained payloads. A successful socket write never retires
 * an obligation; only the exact receiver's installed-SI ACK can do so. */
static void
sinval_publication_retry(void)
{
	ClusterR4MembershipSnapshot cohort;
	bool cohort_valid;

	if (ClusterSinvalAckWaitHTAB == NULL)
		return;
	/* Read membership outside the ACK lock. A heartbeat miss is not a
	 * membership removal, and a staged epoch cannot retire an obligation. */
	cohort_valid = !cluster_reconfig_has_pending_prebump_stage() && sinval_read_membership(&cohort);
	if (cohort_valid)
		cohort_valid = cluster_sinval_reconfig_reset_ready(cohort.formation_epoch);
	for (int sent = 0; sent < cluster_sinval_broadcast_batch_size; sent++) {
		HASH_SEQ_STATUS scan;
		ClusterSinvalAckWaitEntry *entry;
		ClusterSinvalAckWaitEntry local;
		bool found = false;
		bool pending = false;
		TimestampTz now = GetCurrentTimestamp();

		LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
		hash_seq_init(&scan, ClusterSinvalAckWaitHTAB);
		while ((entry = hash_seq_search(&scan)) != NULL) {
			if (!entry->publication || sinval_publication_complete(entry))
				continue;
			if (cohort_valid && cohort.formation_epoch >= entry->epoch
				&& cohort.formation_epoch == cluster_epoch_get_current()
				&& entry->origin_incarnation == cohort.local_self_boot_incarnation
				&& !sinval_publication_cohort_matches(entry, &cohort)) {
				/* Retain the payload/batch, but re-confirm every admitted
				 * survivor in the new epoch. Departed incarnations can only
				 * return through membership admission and its full reset. */
				entry->epoch = cohort.formation_epoch;
				entry->targets[0] = cohort.admitted_members_lo;
				entry->targets[1] = cohort.admitted_members_hi;
				entry->targets[cluster_node_id / 64] &= ~(UINT64_C(1) << (cluster_node_id % 64));
				memcpy(entry->target_incarnation, cohort.admitted_incarnation,
					   sizeof(entry->target_incarnation));
				entry->received[0] = entry->received[1] = 0;
				entry->completion_signaled = 0;
				entry->retry_at = 0;
				if (sinval_publication_complete(entry)) {
					/* WaitLatch is also polled; signal outside the ACK lock. */
					local = *entry;
					entry->completion_signaled = 1;
					found = true;
					hash_seq_term(&scan);
					break;
				}
			}
			pending = true;
			if (entry->retry_at > now)
				continue;
			local = *entry;
			entry->retry_at = now + 100 * USECS_PER_MSEC;
			found = true;
			hash_seq_term(&scan);
			break;
		}
		LWLockRelease(ClusterSinvalAckWaitLock);
		if (pending)
			cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_OUT);
		if (!found)
			break;
		if (sinval_publication_complete(&local))
			SetLatch(&GetPGProcByNumber(local.enqueuer_pgprocno)->procLatch);
		else
			sinval_publication_send(&local);
	}
}

static void
sinval_receive_publication_ack(const ClusterICEnvelope *env, const void *payload)
{
	const SinvalPublicationAckHeader *ack = payload;
	ClusterSinvalAckWaitEntry *entry;
	uint64 bit;
	int node = ack->base.acker_node;
	int procno = -1;
	bool found;

	if (env->payload_length != sizeof(*ack) || ack->base.flags != SINVAL_PUBLICATION
		|| ack->base.status != SINVAL_ACK_DONE || ack->base.batch_id == 0 || node < 0
		|| node >= CLUSTER_MAX_NODES || node == cluster_node_id
		|| env->source_node_id != (uint32)node || cluster_conf_lookup_node(node) == NULL
		|| ack->origin_incarnation == 0 || ack->target_incarnation == 0
		|| ack->base.epoch != cluster_epoch_get_current()
		|| ack->origin_incarnation != cluster_qvotec_get_self_incarnation())
		return;
	if (!LWLockConditionalAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE))
		return;
	entry = hash_search(ClusterSinvalAckWaitHTAB, &ack->base.batch_id, HASH_FIND, &found);
	bit = UINT64_C(1) << (node % 64);
	if (found && entry->publication && entry->epoch == ack->base.epoch
		&& entry->origin_incarnation == ack->origin_incarnation
		&& entry->target_incarnation[node] == ack->target_incarnation
		&& (entry->targets[node / 64] & bit) != 0) {
		entry->received[node / 64] |= bit;
		if (sinval_publication_complete(entry) && !entry->completion_signaled) {
			entry->completion_signaled = 1;
			procno = entry->enqueuer_pgprocno;
		}
	}
	LWLockRelease(ClusterSinvalAckWaitLock);
	if (procno >= 0) {
		pg_atomic_fetch_add_u64(&ClusterSinval->ack_received_count, 1);
		SetLatch(&GetPGProcByNumber(procno)->procLatch);
	}
}

static void
sinval_publication_wait(uint64 batch_id)
{
	TimestampTz report_at = GetCurrentTimestamp() + cluster_sinval_ack_timeout_ms * USECS_PER_MSEC;

	for (;;) {
		ClusterSinvalAckWaitEntry *entry;
		bool found, done;

		ResetLatch(MyLatch);
		LWLockAcquire(ClusterSinvalAckWaitLock, LW_SHARED);
		entry = hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND, &found);
		done = found && entry->publication && sinval_publication_complete(entry);
		LWLockRelease(ClusterSinvalAckWaitLock);
		if (!found)
			elog(PANIC, "catalog publication lost its retained obligation");
		if (done)
			break;
		if (GetCurrentTimestamp() >= report_at) {
			pg_atomic_fetch_add_u64(&ClusterSinval->ack_timeout_count, 1);
			report_at = GetCurrentTimestamp() + cluster_sinval_ack_timeout_ms * USECS_PER_MSEC;
		}
		(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 100L,
						WAIT_EVENT_SINVAL_ACK_WAIT);
	}
	cluster_sinval_ack_wait_remove(batch_id);
}

static ClusterSinvalAckResult
sinval_publish_and_wait(const SharedInvalidationMessage *msgs, int n)
{
	ClusterR4MembershipSnapshot cohort;

	if (msgs == NULL || n <= 0 || MyProc == NULL || ClusterSinval == NULL
		|| ClusterSinvalAckWaitHTAB == NULL)
		elog(PANIC, "catalog publication has no retained owner");
	if (SinvalCommitMembershipValid)
		cohort = SinvalCommitMembership;
	else if (cluster_sinval_ack_mode == CLUSTER_SINVAL_ACK_MODE_NONE
			 || !sinval_read_membership(&cohort))
		elog(PANIC, "catalog publication has no admitted membership identity");
	/* Errors after a durable commit must enter recovery, never ordinary
	 * transaction abort and lock release. Waiting has no time-based failure. */
	START_CRIT_SECTION();
	for (int offset = 0; offset < n; offset += CLUSTER_SINVAL_BATCH_MAX) {
		uint64 batch_id = cluster_sinval_ack_wait_alloc_batch_id();
		int count = Min(n - offset, CLUSTER_SINVAL_BATCH_MAX);

		if (batch_id == 0 || batch_id == PG_UINT64_MAX)
			elog(PANIC, "catalog publication identity space exhausted");
		while (!sinval_publication_begin(batch_id, &cohort, msgs + offset, count)) {
			cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_OUT);
			cluster_lmon_wakeup();
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 100L,
							WAIT_EVENT_SINVAL_ACK_WAIT);
			ResetLatch(MyLatch);
		}
		sinval_publication_wait(batch_id);
	}
	END_CRIT_SECTION();
	return CLUSTER_SINVAL_ACK_DONE;
}


/* Read each original ownership domain, never dequeue or satisfy an ACK here.
 * A dequeued local item is covered by its actual service work bracket, not by
 * this shared observation. The stop controller seals producers separately. */
ClusterNormalStopPollResult
cluster_sinval_normal_stop_poll(const char **domain_out, uint64 *key_out, const char **reason_out)
{
	ClusterNormalStopPollResult result = CLUSTER_NORMAL_STOP_READY;
	const char *domain = "sinval", *reason = "EMPTY";
	uint64 key = 0;
	ClusterSinvalQueue *queues[2] = { ClusterSinvalOutbound, ClusterSinvalInbound };
	uint32 head, tail, reset_in, reset_out;
	HASH_SEQ_STATUS scan;
	ClusterSinvalAckWaitEntry *entry;
	uint32 scanned = 0;

#define SINVAL_STOP_NOTE(r, d, k, why)                                                             \
	do {                                                                                           \
		if (result == CLUSTER_NORMAL_STOP_READY                                                    \
			|| ((r) == CLUSTER_NORMAL_STOP_INVALID && result != CLUSTER_NORMAL_STOP_INVALID)) {    \
			result = (r);                                                                          \
			domain = (d);                                                                          \
			key = (k);                                                                             \
			reason = (why);                                                                        \
		}                                                                                          \
	} while (0)

	if (ClusterSinval == NULL || queues[0] == NULL || queues[1] == NULL
		|| ClusterSinvalAckWaitHTAB == NULL || ClusterSinvalAckWaitLock == NULL
		|| ClusterSinvalAckOutbound == NULL || ProcGlobal == NULL) {
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "sinval", 0, "UNINITIALIZED");
		goto done;
	}
	if (LWLockHeldByMe(&queues[0]->lock.lock) || LWLockHeldByMe(&queues[1]->lock.lock)
		|| LWLockHeldByMe(ClusterSinvalAckWaitLock)
		|| LWLockHeldByMe(&ClusterSinvalAckOutbound->lock.lock)) {
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "sinval", 0, "OWNER_LOCK_HELD");
		goto done;
	}
	reset_in = pg_atomic_read_u32(&ClusterSinval->inbound_overflow_reset_pending);
	SpinLockAcquire(&ClusterSinval->reset_lock);
	reset_in |= ClusterSinval->reset_requested != ClusterSinval->reset_completed;
	SpinLockRelease(&ClusterSinval->reset_lock);
	reset_out = pg_atomic_read_u32(&ClusterSinval->reset_all_broadcast_pending);
	if (reset_in > 1 || reset_out > 1)
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "reset", 0, "INVALID_FLAG");
	else if (reset_in || reset_out)
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_PENDING, "reset", 0, "RESET_PENDING");

	for (int q = 0; q < 2; q++) {
		ClusterSinvalQueue *queue = queues[q];
		const char *name = q == 0 ? "outbound" : "inbound";
		LWLockAcquire(&queue->lock.lock, LW_SHARED);
		head = pg_atomic_read_u32(&queue->head);
		tail = pg_atomic_read_u32(&queue->tail);
		if (cluster_sinval_broadcast_max_queue_size < 64
			|| cluster_sinval_broadcast_max_queue_size > 65536
			|| queue->capacity != (uint32)cluster_sinval_broadcast_max_queue_size
			|| head >= queue->capacity || tail >= queue->capacity) {
			SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, name, head, "RING_GEOMETRY");
			LWLockRelease(&queue->lock.lock);
			continue;
		}
		for (uint32 i = head; i != tail; i = (i + 1) % queue->capacity) {
			const ClusterSinvalQueueEntry *item = &queue->slots[i];
			/* The inbound flag distinguishes legacy and incarnation-bound frames. */
			if (item->batch_id == 0 || item->nmsgs < 1 || item->nmsgs > CLUSTER_SINVAL_BATCH_MAX
				|| item->source_node < 0 || item->source_node >= CLUSTER_MAX_NODES
				|| (q == 0
					&& (item->source_node != cluster_node_id
						|| (item->flags & ~SINVAL_REQUIRES_ACK) != 0))
				|| (q == 1
					&& ((item->flags & ~(SINVAL_REQUIRES_ACK | SINVAL_PUBLICATION)) != 0
						|| ((item->flags & SINVAL_PUBLICATION) != 0
							&& (item->origin_incarnation == 0 || item->target_incarnation == 0
								|| item->epoch == 0)))))
				SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, name, i, "INVALID_BATCH");
			else
				SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_PENDING, name, i, "BATCH_OWNED");
		}
		LWLockRelease(&queue->lock.lock);
	}

	LWLockAcquire(&ClusterSinvalAckOutbound->lock.lock, LW_SHARED);
	head = pg_atomic_read_u32(&ClusterSinvalAckOutbound->head);
	tail = pg_atomic_read_u32(&ClusterSinvalAckOutbound->tail);
	if (ClusterSinvalAckOutbound->capacity != CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY
		|| head >= CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY
		|| tail >= CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY)
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_outbound", head, "RING_GEOMETRY");
	else {
		for (uint32 i = head; i != tail; i = (i + 1) % CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY) {
			const ClusterSinvalAckOutboundEntry *ack = &ClusterSinvalAckOutbound->slots[i];
			if (ack->batch_id == 0 || ack->sender_node < 0 || ack->sender_node >= CLUSTER_MAX_NODES
				|| ack->status > SINVAL_ACK_RESET_PENDING || ack->pad != 0)
				SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_outbound", i, "INVALID_ACK");
			else
				SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_PENDING, "ack_outbound", i, "ACK_OWNED");
		}
	}
	LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);

	if (cluster_sinval_ack_wait_slots < 64 || cluster_sinval_ack_wait_slots > 4096) {
		SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_wait", 0, "TABLE_GEOMETRY");
		goto done;
	}
	LWLockAcquire(ClusterSinvalAckWaitLock, LW_SHARED);
	hash_seq_init(&scan, ClusterSinvalAckWaitHTAB);
	while ((entry = hash_seq_search(&scan)) != NULL) {
		if (++scanned > (uint32)cluster_sinval_ack_wait_slots) {
			SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_wait", entry->batch_id,
							 "TABLE_GEOMETRY");
			hash_seq_term(&scan);
			break;
		}
		if (entry->publication) {
			bool valid = entry->nmsgs > 0 && entry->nmsgs <= CLUSTER_SINVAL_BATCH_MAX
						 && entry->epoch != 0 && entry->origin_incarnation != 0
						 && (entry->received[0] & ~entry->targets[0]) == 0
						 && (entry->received[1] & ~entry->targets[1]) == 0
						 && (!entry->completion_signaled || sinval_publication_complete(entry));

			for (int node = 0; valid && node < CLUSTER_MAX_NODES; node++) {
				if ((entry->targets[node / 64] & (UINT64_C(1) << (node % 64))) != 0
					&& (node == cluster_node_id || entry->target_incarnation[node] == 0))
					valid = false;
			}
			if (!valid)
				SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_wait", entry->batch_id,
								 "INVALID_PUBLICATION");
		}
		if (entry->batch_id == 0 || entry->enqueuer_pgprocno < 0
			|| (uint32)entry->enqueuer_pgprocno >= ProcGlobal->allProcCount
			|| (entry->ack_received_mask & ~entry->alive_peer_mask) != 0
			|| (entry->ko_failed_peer_mask & ~entry->alive_peer_mask) != 0
			|| entry->status > SINVAL_ACK_RESET_PENDING || entry->completion_signaled > 1
			|| (entry->completion_signaled && entry->ack_received_mask != entry->alive_peer_mask))
			SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_INVALID, "ack_wait", entry->batch_id,
							 "INVALID_WAITER");
		else
			/* Complete/signaled or deadline expiry is not owner removal. */
			SINVAL_STOP_NOTE(CLUSTER_NORMAL_STOP_PENDING, "ack_wait", entry->batch_id,
							 "WAITER_OWNED");
	}
	LWLockRelease(ClusterSinvalAckWaitLock);
done:
	if (domain_out != NULL)
		*domain_out = domain;
	if (key_out != NULL)
		*key_out = key;
	if (reason_out != NULL)
		*reason_out = reason;
	return result;
#undef SINVAL_STOP_NOTE
}


Size
cluster_sinval_ack_wait_shmem_size(void)
{
	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return 0;
	return hash_estimate_size(cluster_sinval_ack_wait_slots, sizeof(ClusterSinvalAckWaitEntry))
		   + MAXALIGN(sizeof(LWLockPadded));
}

void
cluster_sinval_ack_wait_shmem_init(void)
{
	HASHCTL info;
	bool found;
	LWLockPadded *lockblock;

	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return;

	MemSet(&info, 0, sizeof(info));
	info.keysize = sizeof(uint64);
	info.entrysize = sizeof(ClusterSinvalAckWaitEntry);
	info.num_partitions = 1;
	ClusterSinvalAckWaitHTAB
		= ShmemInitHash("ClusterSinvalAckWait", cluster_sinval_ack_wait_slots,
						cluster_sinval_ack_wait_slots, &info, HASH_ELEM | HASH_BLOBS);

	lockblock = (LWLockPadded *)ShmemInitStruct("ClusterSinvalAckWaitLock",
												MAXALIGN(sizeof(LWLockPadded)), &found);
	if (!found) {
		LWLockInitialize(&lockblock->lock, LWTRANCHE_CLUSTER_SINVAL);
	}
	ClusterSinvalAckWaitLock = &lockblock->lock;
}

static Size
cluster_sinval_ack_outbound_struct_size(int capacity)
{
	return offsetof(ClusterSinvalAckOutboundRing, slots)
		   + mul_size(sizeof(ClusterSinvalAckOutboundEntry), capacity);
}

Size
cluster_sinval_ack_outbound_shmem_size(void)
{
	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return 0;
	return MAXALIGN(cluster_sinval_ack_outbound_struct_size(CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY));
}

void
cluster_sinval_ack_outbound_shmem_init(void)
{
	bool found;
	Size size;

	if (IsBootstrapProcessingMode() || !cluster_enabled)
		return;

	size = MAXALIGN(cluster_sinval_ack_outbound_struct_size(CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY));
	ClusterSinvalAckOutbound
		= (ClusterSinvalAckOutboundRing *)ShmemInitStruct("ClusterSinvalAckOutbound", size, &found);
	if (!found) {
		MemSet(ClusterSinvalAckOutbound, 0, size);
		ClusterSinvalAckOutbound->capacity = CLUSTER_SINVAL_ACK_OUTBOUND_CAPACITY;
		pg_atomic_init_u32(&ClusterSinvalAckOutbound->head, 0);
		pg_atomic_init_u32(&ClusterSinvalAckOutbound->tail, 0);
		LWLockInitialize(&ClusterSinvalAckOutbound->lock.lock, LWTRANCHE_CLUSTER_SINVAL);
	}
}


/*
 * cluster_sinval_ack_outbound_enqueue -- IC handler context (D5).
 *
 *   Enqueue an ACK entry for LMON drain to fanout-single-peer.  Best-
 *   effort:  if ring full, drop ACK silently (sender will time out;
 *   acceptable since sender already has WARN 53R95 path).  Bumps
 *   spec-2.38 echo_dropped_count by 0 (uses validation_drop_count for
 *   self-emit overflow if needed).  Pattern matches inbound_try_enqueue
 *   nonblocking constraint (HC133 family).
 */
void
cluster_sinval_ack_outbound_enqueue(uint64 batch_id, int32 sender_node, uint16 status, uint64 epoch)
{
	uint32 tail, head, next_tail;

	if (ClusterSinvalAckOutbound == NULL || ClusterSinval == NULL)
		return;

	if (!LWLockConditionalAcquire(&ClusterSinvalAckOutbound->lock.lock, LW_EXCLUSIVE))
		return; /* best-effort drop */

	tail = pg_atomic_read_u32(&ClusterSinvalAckOutbound->tail);
	head = pg_atomic_read_u32(&ClusterSinvalAckOutbound->head);
	next_tail = (tail + 1) % ClusterSinvalAckOutbound->capacity;
	if (next_tail == head) {
		LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);
		return; /* full — best-effort drop;  sender path走 timeout WARN */
	}

	ClusterSinvalAckOutbound->slots[tail].batch_id = batch_id;
	ClusterSinvalAckOutbound->slots[tail].epoch = epoch;
	ClusterSinvalAckOutbound->slots[tail].origin_incarnation = 0;
	ClusterSinvalAckOutbound->slots[tail].target_incarnation = 0;
	ClusterSinvalAckOutbound->slots[tail].sender_node = sender_node;
	ClusterSinvalAckOutbound->slots[tail].status = status;
	ClusterSinvalAckOutbound->slots[tail].pad = 0;
	pg_atomic_write_u32(&ClusterSinvalAckOutbound->tail, next_tail);
	LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);

	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_ACK_OUT); /* spec-7.2 D1 */
	cluster_lmon_wakeup();
}


/* Lost ACKs are recovered by retransmitting the retained publication.
 * Never acknowledge a received entry until native SI insertion completed. */
static void
sinval_publication_ack_enqueue(const ClusterSinvalQueueEntry *entry)
{
	uint32 head, tail, next_tail;
	ClusterSinvalAckOutboundEntry *ack;

	if (ClusterSinvalAckOutbound == NULL
		|| !LWLockConditionalAcquire(&ClusterSinvalAckOutbound->lock.lock, LW_EXCLUSIVE))
		return;
	head = pg_atomic_read_u32(&ClusterSinvalAckOutbound->head);
	tail = pg_atomic_read_u32(&ClusterSinvalAckOutbound->tail);
	next_tail = (tail + 1) % ClusterSinvalAckOutbound->capacity;
	if (next_tail == head) {
		LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);
		return;
	}
	ack = &ClusterSinvalAckOutbound->slots[tail];
	memset(ack, 0, sizeof(*ack));
	ack->batch_id = entry->batch_id;
	ack->epoch = entry->epoch;
	ack->origin_incarnation = entry->origin_incarnation;
	ack->target_incarnation = entry->target_incarnation;
	ack->sender_node = entry->source_node;
	ack->status = SINVAL_ACK_DONE;
	pg_atomic_write_u32(&ClusterSinvalAckOutbound->tail, next_tail);
	LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);
	cluster_lmon_duty_mark_dirty(CLUSTER_LMON_DUTY_SINVAL_ACK_OUT);
	cluster_lmon_wakeup();
}

/*
 * cluster_sinval_drain_ack_outbound_and_send -- LMON-only (D5).
 *
 *   Called from LMON main loop after the regular outbound drain.
 *   Drains ClusterSinvalAckOutbound ring + emits per-entry single-peer
 *   PGRAC_IC_MSG_SINVAL_ACK envelopes via cluster_ic_send_envelope (NOT
 *   fanout — each ACK targets the original sender只).  L172 LMON-only
 *   producer mask enforcement.
 */
void
cluster_sinval_drain_ack_outbound_and_send(void)
{
	if (ClusterSinvalAckOutbound == NULL || ClusterSinval == NULL)
		return;
	if (MyBackendType != B_LMON)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("cluster_sinval_drain_ack_outbound_and_send: callable only "
							   "from LMON process context"),
						errhint("L172 + HC139 ext — SINVAL_ACK msg_type producer mask = LMON.")));

	for (;;) {
		ClusterSinvalAckOutboundEntry local;
		uint32 head;
		SinvalAckHeader hdr;

		/* spec-2.39 D17:  inject — SKIP drops the ACK silently (sender
		 * will see ack_timeout WARN 53R95). */
		CLUSTER_INJECTION_POINT("cluster-sinval-ack-drop-send");

		LWLockAcquire(&ClusterSinvalAckOutbound->lock.lock, LW_EXCLUSIVE);
		head = pg_atomic_read_u32(&ClusterSinvalAckOutbound->head);
		if (head == pg_atomic_read_u32(&ClusterSinvalAckOutbound->tail)) {
			LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);
			break;
		}
		local = ClusterSinvalAckOutbound->slots[head];
		pg_atomic_write_u32(&ClusterSinvalAckOutbound->head,
							(head + 1) % ClusterSinvalAckOutbound->capacity);
		LWLockRelease(&ClusterSinvalAckOutbound->lock.lock);

		if (cluster_injection_should_skip("cluster-sinval-ack-drop-send"))
			continue;

		memset(&hdr, 0, sizeof(hdr));
		hdr.batch_id = local.batch_id;
		hdr.epoch = local.epoch;
		hdr.acker_node = cluster_node_id;
		hdr.status = local.status;
		hdr.flags = 0;

		if (local.origin_incarnation != 0) {
			SinvalPublicationAckHeader pub = { 0 };

			pub.base = hdr;
			pub.base.flags = SINVAL_PUBLICATION;
			pub.origin_incarnation = local.origin_incarnation;
			pub.target_incarnation = local.target_incarnation;
			(void)cluster_ic_send_envelope(PGRAC_IC_MSG_SINVAL_ACK, local.sender_node, &pub,
										   sizeof(pub));
		} else
			(void)cluster_ic_send_envelope(PGRAC_IC_MSG_SINVAL_ACK, local.sender_node, &hdr,
										   sizeof(hdr));
	}
}


/* ============================================================
 * spec-2.39 D6:  ACK envelope IC handler (enqueuer-side).
 * ============================================================ */
void
cluster_sinval_handle_ack_envelope(const ClusterICEnvelope *env, const void *payload)
{
	const SinvalAckHeader *hdr = (const SinvalAckHeader *)payload;
	ClusterSinvalAckWaitEntry *entry;
	bool found;
	uint32 alive_mask, recv_mask, acker_bit;
	int32 enqueuer_pgprocno = -1;
	uint64 current_epoch;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return;

	if (env->payload_length >= sizeof(SinvalAckHeader) && hdr->flags == SINVAL_PUBLICATION) {
		sinval_receive_publication_ack(env, payload);
		return;
	}

	/* spec-2.39 D17:  inject — SKIP bypasses validation entirely. */
	CLUSTER_INJECTION_POINT("cluster-sinval-ack-skip-validate");
	if (cluster_injection_should_skip("cluster-sinval-ack-skip-validate"))
		goto match_batch;

	if (env->payload_length != (uint32)sizeof(SinvalAckHeader)) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}
	if (hdr->flags != 0 || hdr->acker_node < 0 || hdr->acker_node >= 32
		|| env->source_node_id != (uint32)hdr->acker_node
		|| cluster_conf_lookup_node(hdr->acker_node) == NULL) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}
	current_epoch = cluster_epoch_get_current();
	if (hdr->epoch != current_epoch) {
		pg_atomic_fetch_add_u64(&ClusterSinval->stale_epoch_drop_count, 1);
		return;
	}
	if (hdr->status > (uint16)SINVAL_ACK_RESET_PENDING) {
		pg_atomic_fetch_add_u64(&ClusterSinval->validation_drop_count, 1);
		return;
	}

match_batch:
	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &hdr->batch_id,
													 HASH_FIND, &found);
	if (!found) {
		LWLockRelease(ClusterSinvalAckWaitLock);
		pg_atomic_fetch_add_u64(&ClusterSinval->ack_orphan_count, 1);
		return;
	}

	if (entry->publication) {
		LWLockRelease(ClusterSinvalAckWaitLock);
		return;
	}

	/* Only an installed SI barrier can fulfill a publication. */
	if (hdr->status == SINVAL_ACK_DONE) {
		acker_bit = (1u << hdr->acker_node);
		if ((entry->alive_peer_mask & acker_bit) == 0) {
			LWLockRelease(ClusterSinvalAckWaitLock);
			pg_atomic_fetch_add_u64(&ClusterSinval->ack_orphan_count, 1);
			return;
		}

		entry->ack_received_mask |= acker_bit;
		alive_mask = entry->alive_peer_mask;
		recv_mask = entry->ack_received_mask;
		if ((recv_mask & alive_mask) == alive_mask && entry->completion_signaled == 0) {
			entry->completion_signaled = 1;
			enqueuer_pgprocno = entry->enqueuer_pgprocno;
		}
		LWLockRelease(ClusterSinvalAckWaitLock);

		if (enqueuer_pgprocno >= 0) {
			pg_atomic_fetch_add_u64(&ClusterSinval->ack_received_count, 1);
			SetLatch(&GetPGProcByNumber(enqueuer_pgprocno)->procLatch);
		}
	} else {
		LWLockRelease(ClusterSinvalAckWaitLock);
	}
}


/* ============================================================
 * spec-2.39 D2:  enqueue_and_wait_ack public API (production caller).
 * ============================================================ */
uint32
cluster_sinval_compute_alive_peer_mask(void)
{
	uint32 mask = 0;
	int32 n;
	ClusterCssdPeerState state;

	for (n = 0; n < CLUSTER_MAX_NODES; n++) {
		if (n == cluster_node_id)
			continue;
		if (cluster_conf_lookup_node(n) == NULL)
			continue;
		/* A peer with unknown liveness must still acknowledge invalidation. */
		state = cluster_cssd_get_peer_state(n);
		if (state != CLUSTER_CSSD_PEER_ALIVE && state != CLUSTER_CSSD_PEER_UNKNOWN)
			continue;
		mask |= (1u << n);
	}
	return mask;
}

/* ============================================================
 * spec-5.7 D6 (KO-B2):  ack_wait correlation infra reuse.
 *
 *   KO reuses ONLY the ack_wait correlation framework (this shared HTAB +
 *   the monotone batch_id allocator + the alive-peer mask + the WaitLatch
 *   loop), NOT the generic peer_enqueued semantics of
 *   cluster_sinval_enqueue_and_wait_ack (§3.6 KO-B2).  KO drives the same
 *   correlation entries with its OWN message (PGRAC_IC_MSG_KO_FLUSH) and its
 *   OWN apply-after-drop ACK timing: a peer records its bit (via
 *   cluster_sinval_ack_wait_record, called from the KO_FLUSH_ACK handler)
 *   only after it has really dropped the relfilenode's buffers.  These
 *   helpers are additive -- they do not change any existing sinval behavior.
 *
 *   batch_id uniqueness:  KO and sinval share next_batch_id, so a KO entry and
 *   a sinval entry never collide in the HTAB.
 * ============================================================ */

/* Allocate a globally-unique batch id from the shared monotone allocator. */
uint64
cluster_sinval_ack_wait_alloc_batch_id(void)
{
	if (ClusterSinval == NULL)
		return 0;
	return pg_atomic_fetch_add_u64(&ClusterSinval->next_batch_id, 1);
}

/*
 * Insert an ack_wait entry keyed by batch_id, owned by the CURRENT backend
 * (its procLatch is signalled on completion), waiting for the alive_mask peers.
 * deadline_us records the caller's deadline, or zero for no protocol deadline.
 * Only the caller enforces it and removes the entry; time alone never removes
 * accepted ownership. Returns false if the HTAB is full (caller fails closed).
 */
bool
cluster_sinval_ack_wait_begin(uint64 batch_id, uint32 alive_mask, TimestampTz deadline_us)
{
	ClusterSinvalAckWaitEntry *entry;
	bool found;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return false;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &batch_id,
													 HASH_ENTER_NULL, &found);
	if (entry == NULL || found) {
		LWLockRelease(ClusterSinvalAckWaitLock);
		return false;
	}
	memset(entry, 0, sizeof(*entry));
	entry->batch_id = batch_id;
	entry->enqueuer_pgprocno = MyProc->pgprocno;
	entry->ko_enqueuer_pid = MyProc->pid;
	entry->alive_peer_mask = alive_mask;
	entry->ack_received_mask = 0;
	entry->deadline_us = deadline_us;
	entry->status = SINVAL_ACK_DONE;
	entry->completion_signaled = 0;
	LWLockRelease(ClusterSinvalAckWaitLock);
	return true;
}

/*
 * Record an ACK from acker_node for batch_id: set its bit and, when all alive
 * peers have ACK'd, wake the waiting enqueuer.  A no-op if the entry is gone
 * (already completed / timed out / removed) or acker_node is not in the entry's
 * alive mask.  Unlike the generic sinval ACK handler this bumps no sinval
 * counters -- the KO ACK handler owns KO's own observability.
 */
void
cluster_sinval_ack_wait_record(uint64 batch_id, int32 acker_node)
{
	ClusterSinvalAckWaitEntry *entry;
	bool found;
	uint32 acker_bit;
	int32 enqueuer_pgprocno = -1;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return;
	if (acker_node < 0 || acker_node >= 32)
		return;
	acker_bit = (1u << acker_node);

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND,
													 &found);
	if (found && !entry->publication && entry->ko_failed_peer_mask == 0
		&& (entry->alive_peer_mask & acker_bit) != 0) {
		entry->ack_received_mask |= acker_bit;
		if ((entry->ack_received_mask & entry->alive_peer_mask) == entry->alive_peer_mask
			&& entry->completion_signaled == 0) {
			entry->completion_signaled = 1;
			enqueuer_pgprocno = entry->enqueuer_pgprocno;
		}
	}
	LWLockRelease(ClusterSinvalAckWaitLock);

	if (enqueuer_pgprocno >= 0)
		SetLatch(&GetPGProcByNumber(enqueuer_pgprocno)->procLatch);
}

/* The KO handler has authenticated the complete operation. Record only its
 * negative result here; generic catalog publication and DONE masks are not
 * a carrier for a failed physical operation. */
void
cluster_sinval_ack_wait_record_failure(uint64 batch_id, int32 peer)
{
	ClusterSinvalAckWaitEntry *entry;
	uint32 bit;
	int32 procno = -1, pid = 0;
	bool found;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL || peer < 0 || peer >= 32)
		return;
	bit = UINT32_C(1) << peer;
	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND, &found);
	if (found && !entry->publication && (entry->alive_peer_mask & bit) != 0
		&& (entry->ko_failed_peer_mask & bit) == 0) {
		entry->ko_failed_peer_mask |= bit;
		procno = entry->enqueuer_pgprocno;
		pid = entry->ko_enqueuer_pid;
	}
	LWLockRelease(ClusterSinvalAckWaitLock);
	if (ProcGlobal != NULL && procno >= 0 && (uint32)procno < ProcGlobal->allProcCount && pid > 0
		&& GetPGProcByNumber(procno)->pid == pid)
		SetLatch(&GetPGProcByNumber(procno)->procLatch);
}

bool
cluster_sinval_ack_wait_read_failure(uint64 batch_id, int32 *peer_out)
{
	ClusterSinvalAckWaitEntry *entry;
	uint32 failed = 0;
	bool found;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return false;
	LWLockAcquire(ClusterSinvalAckWaitLock, LW_SHARED);
	entry = hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND, &found);
	if (found && !entry->publication)
		failed = entry->ko_failed_peer_mask;
	LWLockRelease(ClusterSinvalAckWaitLock);
	if (failed == 0)
		return false;
	if (peer_out != NULL)
		for (int32 peer = 0; peer < 32; peer++)
			if ((failed & (UINT32_C(1) << peer)) != 0) {
				*peer_out = peer;
				break;
			}
	return true;
}

/* True when every alive peer has ACK'd for batch_id. */
bool
cluster_sinval_ack_wait_is_complete(uint64 batch_id)
{
	ClusterSinvalAckWaitEntry *entry;
	bool found;
	bool complete = false;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return false;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_SHARED);
	entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND,
													 &found);
	if (found)
		complete = entry->publication ? sinval_publication_complete(entry)
									  : entry->ko_failed_peer_mask == 0
											&& (entry->ack_received_mask & entry->alive_peer_mask)
												   == entry->alive_peer_mask;
	LWLockRelease(ClusterSinvalAckWaitLock);
	return complete;
}

/* Remove the ack_wait entry for batch_id (cleanup after completion / timeout). */
void
cluster_sinval_ack_wait_remove(uint64 batch_id)
{
	ClusterSinvalAckWaitEntry *entry;
	bool found;

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_FIND, &found);
	if (found && (!entry->publication || sinval_publication_complete(entry)))
		(void)hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_REMOVE, &found);
	LWLockRelease(ClusterSinvalAckWaitLock);
}

ClusterSinvalAckResult
cluster_sinval_enqueue_and_wait_ack(const SharedInvalidationMessage *msgs, int n)
{
	uint64 batch_id;
	uint32 alive_mask;
	TimestampTz deadline_us;
	ClusterSinvalAckWaitEntry *entry;
	bool found;
	int rc;
	ClusterSinvalAckResult result = CLUSTER_SINVAL_ACK_DONE;

	if (cluster_shared_catalog)
		return sinval_publish_and_wait(msgs, n);

	if (cluster_sinval_ack_mode == CLUSTER_SINVAL_ACK_MODE_NONE) {
		(void)cluster_sinval_enqueue_batch(msgs, n);
		return CLUSTER_SINVAL_ACK_DONE;
	}

	if (ClusterSinval == NULL || ClusterSinvalAckWaitHTAB == NULL)
		return CLUSTER_SINVAL_ACK_DONE; /* not cluster-enabled */

	alive_mask = cluster_sinval_compute_alive_peer_mask();
	if (alive_mask == 0) {
		/* No alive peers — just enqueue (no ACK to wait for). */
		(void)cluster_sinval_enqueue_batch(msgs, n);
		return CLUSTER_SINVAL_ACK_DONE;
	}

	batch_id = pg_atomic_fetch_add_u64(&ClusterSinval->next_batch_id, 1);
	deadline_us = GetCurrentTimestamp() + (int64)cluster_sinval_ack_timeout_ms * USECS_PER_MSEC;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &batch_id,
													 HASH_ENTER_NULL, &found);
	if (entry == NULL) {
		LWLockRelease(ClusterSinvalAckWaitLock);
		ereport(WARNING,
				(errcode(ERRCODE_CLUSTER_SINVAL_QUEUE_FULL),
				 errmsg("cluster sinval ack_wait_table full — bumping outbound RESET-all"),
				 errhint("raise cluster.sinval_ack_wait_slots or check ack_orphan_count.")));
		pg_atomic_fetch_add_u64(&ClusterSinval->outbound_queue_full_count, 1);
		pg_atomic_write_u32(&ClusterSinval->reset_all_broadcast_pending, 1);
		cluster_lmon_wakeup();
		return CLUSTER_SINVAL_ACK_ENQUEUE_FAILED;
	}
	memset(entry, 0, sizeof(*entry));
	entry->batch_id = batch_id;
	entry->enqueuer_pgprocno = MyProc->pgprocno;
	entry->alive_peer_mask = alive_mask;
	entry->ack_received_mask = 0;
	entry->deadline_us = deadline_us;
	entry->status = SINVAL_ACK_DONE;
	entry->completion_signaled = 0;
	LWLockRelease(ClusterSinvalAckWaitLock);

	/* Reset latch before publishing the batch so we don't miss early ACKs. */
	ResetLatch(MyLatch);

	/* Publish the batch with the preallocated batch_id and REQUIRES_ACK flag
	 * so the returning ACK can be correlated with the wait entry above. */
	if (!cluster_sinval_enqueue_batch_with_ack_flag(msgs, n, batch_id)) {
		LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
		(void)hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_REMOVE, &found);
		LWLockRelease(ClusterSinvalAckWaitLock);
		ereport(WARNING,
				(errcode(ERRCODE_CLUSTER_SINVAL_QUEUE_FULL),
				 errmsg("cluster sinval outbound queue full — broadcasting RESET-all fallback"),
				 errhint("raise cluster.sinval_broadcast_max_queue_size or "
						 "monitor outbound_queue_full_count.")));
		pg_atomic_fetch_add_u64(&ClusterSinval->outbound_queue_full_count, 1);
		pg_atomic_write_u32(&ClusterSinval->reset_all_broadcast_pending, 1);
		cluster_lmon_wakeup();
		return CLUSTER_SINVAL_ACK_ENQUEUE_FAILED;
	}

	/* Wait loop. */
	for (;;) {
		bool done = false;
		TimestampTz now_us;
		long timeout_ms;

		LWLockAcquire(ClusterSinvalAckWaitLock, LW_SHARED);
		entry = (ClusterSinvalAckWaitEntry *)hash_search(ClusterSinvalAckWaitHTAB, &batch_id,
														 HASH_FIND, &found);
		if (found && entry->ack_received_mask == entry->alive_peer_mask)
			done = true;
		LWLockRelease(ClusterSinvalAckWaitLock);
		if (done)
			break;

		now_us = GetCurrentTimestamp();
		if (now_us >= deadline_us) {
			result = CLUSTER_SINVAL_ACK_TIMEOUT;
			break;
		}
		timeout_ms = (deadline_us - now_us + USECS_PER_MSEC - 1) / USECS_PER_MSEC;
		if (timeout_ms <= 0)
			timeout_ms = 1;
		rc = WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, timeout_ms,
					   WAIT_EVENT_SINVAL_ACK_WAIT);
		ResetLatch(MyLatch);
		if (rc & WL_POSTMASTER_DEATH)
			break;
	}

	/* Cleanup entry. */
	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	(void)hash_search(ClusterSinvalAckWaitHTAB, &batch_id, HASH_REMOVE, &found);
	LWLockRelease(ClusterSinvalAckWaitLock);

	if (result == CLUSTER_SINVAL_ACK_TIMEOUT) {
		pg_atomic_fetch_add_u64(&ClusterSinval->ack_timeout_count, 1);
		ereport(WARNING, (errcode(ERRCODE_CLUSTER_SINVAL_ACK_TIMEOUT),
						  errmsg("sinval ack timeout — some peers did not propagate within %d ms",
								 cluster_sinval_ack_timeout_ms),
						  errhint("check cluster health via pg_stat_cluster_counters.")));
	}
	return result;
}


/* ============================================================
 * spec-2.39 D7 + v0.3 P1:  RESET-all broadcast sentinel emit (LMON-only).
 * ============================================================ */
void
cluster_sinval_broadcast_reset_all(void)
{
	SinvalBroadcastHeader hdr;
	ClusterICFanoutResult per_peer[CLUSTER_MAX_NODES];

	if (ClusterSinval == NULL)
		return;
	if (MyBackendType != B_LMON)
		ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						errmsg("cluster_sinval_broadcast_reset_all: callable only from LMON")));

	if (pg_atomic_read_u32(&ClusterSinval->reset_all_broadcast_pending) == 0)
		return;
	pg_atomic_write_u32(&ClusterSinval->reset_all_broadcast_pending, 0);

	memset(&hdr, 0, sizeof(hdr));
	hdr.batch_id = pg_atomic_fetch_add_u64(&ClusterSinval->next_batch_id, 1);
	hdr.epoch = cluster_epoch_get_current();
	hdr.source_node = cluster_node_id;
	hdr.nmsgs = 0;
	hdr.flags = SINVAL_RESET_ALL_BROADCAST;

	cluster_ic_send_envelope_fanout(PGRAC_IC_MSG_SINVAL, &hdr, sizeof(hdr), per_peer);
}


/* ============================================================
 * spec-2.39 D14:  reconfig RESET-all hook (local-only).
 * ============================================================ */
void
cluster_sinval_reset_all_on_reconfig(void)
{
	HASH_SEQ_STATUS scan;
	ClusterSinvalAckWaitEntry *entry;

	if (ClusterSinval == NULL)
		return;

	(void)sinval_request_reset(cluster_epoch_get_current(), true);

	if (ClusterSinvalAckWaitHTAB == NULL)
		return;

	LWLockAcquire(ClusterSinvalAckWaitLock, LW_EXCLUSIVE);
	hash_seq_init(&scan, ClusterSinvalAckWaitHTAB);
	while ((entry = hash_seq_search(&scan)) != NULL) {
		Latch *latch;

		if (entry->publication)
			continue; /* Epoch change is not a remote RESET completion proof. */
		latch = &GetPGProcByNumber(entry->enqueuer_pgprocno)->procLatch;
		entry->ack_received_mask = entry->alive_peer_mask;
		entry->completion_signaled = 1;
		SetLatch(latch);
	}
	LWLockRelease(ClusterSinvalAckWaitLock);
}

#endif /* USE_PGRAC_CLUSTER */

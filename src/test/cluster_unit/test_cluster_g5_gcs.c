/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_gcs.c
 *	  Test capacity waits in the legacy global cache service.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_gcs.c
 *
 * NOTES
 *	  Legacy GCS capacity cuts. Run the real requester, per-backend slot
 *	  owner, DATA sharder, staging ring and LMS drain. The deterministic
 *	  scheduler runs the named producer in the original wait and observes
 *	  its broadcast.
 *
 *-------------------------------------------------------------------------
 */
#ifdef G5_ROUTE_RUNTIME
#include "test_cluster_g5_gcs.h"
#else
#include "postgres.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_lms.h"

extern uint64 g5_monotonic_us(void);
#define cluster_storage_quorum_now_us g5_monotonic_us
#include "../../backend/cluster/cluster_gcs_block.c"
#undef cluster_storage_quorum_now_us

/* Only plain legacy frames cross the ring. These unrelated Resource-X and
 * RDMA arms have no owner in this fixture and must never produce success. */
static int
g5_unexpected(void)
{
	abort();
}
#define cluster_resource_x_wire_decode(...) g5_unexpected()
#include "../../backend/cluster/cluster_gcs_block_shard.c"
#include "../../backend/cluster/cluster_lms_shard.c"
#define cluster_lmon_duty_mark_dirty(...) ((void)g5_unexpected())
#include "../../backend/cluster/cluster_grd_outbound.c"

#define cluster_ic_local_capability_word(...) g5_unexpected()
#define cluster_sf_peer_capability_word_sample(...) g5_unexpected()
#define cluster_ic_tier1_resource_x_stream_generation(...) g5_unexpected()
static bool unpublished_cut;
static uint64
g5_cut_generation(void)
{
	if (unpublished_cut)
		return 0;
	abort();
}
#define cluster_membership_cut_generation(...) g5_cut_generation()
#define cluster_membership_cut_generation_current(...) g5_unexpected()
#define cluster_pcm_lock_resource_x_requester_send_current_exact(...) g5_unexpected()
#define cluster_pcm_lock_resource_x_requester_send_complete_exact(...) g5_unexpected()
#define cluster_pcm_lock_resource_x_outbound_transport_complete_exact(...) g5_unexpected()
#define cluster_pcm_lock_resource_x_outbound_intent_hard_rearm_exact(...) g5_unexpected()
#define cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(...) g5_unexpected()
#define cluster_resource_x_wire_rebind_sender_generation(...) g5_unexpected()
#define cluster_pcm_rx_metric_note(...) ((void)g5_unexpected())
#define cluster_ic_tier1_send_resource_x_intent(...) g5_unexpected()
#define cluster_gcs_block_send_direct_zero_reply(...) g5_unexpected()
#define cluster_lms_obs_note_outbound_cap_guard_drop(...) ((void)g5_unexpected())
#define cluster_lms_obs_note_outbound_requeue_drop(...) ((void)g5_unexpected())
#define cluster_lms_obs_note_outbound_not_admitted(...) ((void)g5_unexpected())
#define cluster_pcm_lock_resource_x_trace_wire(...) ((void)0)
#define cluster_lms_outbound_try_enqueue g5_native_enqueue
#define cluster_lms_outbound_enqueue g5_native_enqueue_bool
extern ClusterLmsEnqueueResult g5_native_enqueue(int, uint8, uint32, const void *, uint16);
extern bool g5_native_enqueue_bool(int, uint8, uint32, const void *, uint16);
#include "../../backend/cluster/cluster_lms_outbound.c"
#undef cluster_lms_outbound_try_enqueue
#undef cluster_lms_outbound_enqueue

#undef printf
#include "unit_test.h"

extern void g5_reset_runtime(void);
extern uint64 g5_begin_caller_reservation(BufferDesc *buf, PcmLockMode mode);
extern void g5_abort_caller_reservation(BufferDesc *buf, uint64 token);
extern void g5_change_epoch(void);
extern int g5_runtime_error(void);
extern bool g5_runtime_unlocked(void);

typedef enum G5Case {
	G5_SLOT_RELEASE,
	G5_SLOT_EXHAUSTED,
	G5_REQUEST_RELEASE,
	G5_REQUEST_DEAD,
	G5_REQUEST_BACKGROUND,
	G5_REQUEST_SUBMS,
	G5_READ_UNPUBLISHED,
	G5_FORWARD_RELEASE,
	G5_FORWARD_EPOCH
} G5Case;

int cluster_interconnect_tier = CLUSTER_IC_TIER_1;

/* This fixture runs the non-RDMA legacy path. The actual pre-send hook
 * checks the requester's unarmed slot before any RDMA operation. */
bool
cluster_ic_rdma_shared_buffers_sge(void *addr, size_t len, uint32 *lkey)
{
	abort();
}

bool
cluster_ic_rdma_block_reply_post_recv(int32 peer_id, uint32 arm, uint32 generation, void *target,
									  uint32 lkey)
{
	abort();
}

void
cluster_ic_rdma_block_reply_abort_peer(int32 peer_id, const char *reason)
{
	abort();
}

static const int peer = 3;
static G5Case scenario;
static BufferDesc buffer;
static PcmAuthoritySnapshot authority;
static ClusterLmsOutboundSharedState rings;
static LWLock ring_locks[CLUSTER_LMS_MAX_WORKERS];
static ClusterGrdOutboundShared grd;
static ClusterGcsBlockOutstandingSlot *owners[MAX_OUTSTANDING_BLOCK_REQUESTS_PER_BACKEND];
static uint64 owner_ids[MAX_OUTSTANDING_BLOCK_REQUESTS_PER_BACKEND];
static int owner_count;
static int shard;
static int accepted;
static int refused;
static int unavailable;
static int ring_enrollments;
static int tail_us;
static int sent;
static int waits;
static int producer_wakes;
static bool reply_boundary;
static bool unexpected_wait;
static TimestampTz clock_us;
static TimestampTz deadline_us;
static ConditionVariable *registered;
static ConditionVariable *capacity_cv;
static uint8 original[Max(sizeof(GcsBlockForwardPayload), sizeof(GcsBlockRequestPayload))];
static uint16 original_len;
static uint64 original_id;
static uint64 caller_token;
typedef enum G5EventTime {
	G5_CLOCKED,
	G5_BEFORE_PREPARE,
	G5_AFTER_PREPARE,
	G5_DURING_SLEEP
} G5EventTime;
static G5EventTime event_time;
static bool capacity_completed, reply_completed;
static int reply_signals, reply_sleeps;
static void deliver_event(ConditionVariable *cv);
static const uint64 first_sequence = 41;

uint64
g5_monotonic_us(void)
{
	return (uint64)clock_us;
}

TimestampTz
GetCurrentTimestamp(void)
{
	return clock_us;
}

static bool
forward_case(void)
{
	return scenario == G5_FORWARD_RELEASE || scenario == G5_FORWARD_EPOCH;
}

const ClusterICMsgTypeInfo *
cluster_ic_get_msg_type_info(uint8 type)
{
	static const ClusterICMsgTypeInfo data = { .plane = CLUSTER_IC_PLANE_DATA };
	return type == PGRAC_IC_MSG_GCS_BLOCK_REQUEST || type == PGRAC_IC_MSG_GCS_BLOCK_FORWARD
				   || type == PGRAC_IC_MSG_GCS_BLOCK_DONE
			   ? &data
			   : NULL;
}

void
cluster_lms_wakeup(int worker)
{
	UT_ASSERT_EQ(worker, shard);
}

void
cluster_grd_inc_block_path_failclosed(void)
{
	UT_ASSERT(scenario == G5_REQUEST_DEAD);
}

ClusterCssdPeerState
cluster_cssd_get_peer_state(int node)
{
	return scenario == G5_REQUEST_DEAD && node == peer ? CLUSTER_CSSD_PEER_DEAD
													   : CLUSTER_CSSD_PEER_ALIVE;
}

SCN
cluster_pcm_lock_pi_watermark_scn_query(BufferTag tag)
{
	UT_ASSERT(BufferTagsEqual(&tag, &buffer.tag));
	return 77;
}

bool
cluster_pcm_lock_authority_matches(BufferTag tag, const PcmAuthoritySnapshot *expected)
{
	return BufferTagsEqual(&tag, &buffer.tag)
		   && memcmp(expected, &authority, sizeof(authority)) == 0;
}

/* The endpoint is the wait for the exact enqueued frame's reply. No remote
 * grant or buffer installation is synthesized to terminate the test. */
PcmXTransferCommitResult
cluster_pcm_lock_master_take_x_after_transfer(BufferTag tag, const PcmAuthoritySnapshot *expected,
											  XLogRecPtr lsn, SCN scn, int32 holder, uint32 procno,
											  uint64 request, uint64 epoch)
{
	abort();
}

static ClusterGcsBlockOutstandingSlot *
find_slot(uint64 id)
{
	ClusterGcsBlockBackendBlock *block = gcs_block_my_block();
	for (int i = 0; i < lengthof(block->slots); i++)
		if (block->slots[i].in_use && block->slots[i].request_id == id)
			return &block->slots[i];
	return NULL;
}

ClusterLmsEnqueueResult
cluster_lms_outbound_try_enqueue(int worker, uint8 type, uint32 destination, const void *payload,
								 uint16 len)
{
	ClusterLmsEnqueueResult result;
	ClusterGcsBlockOutstandingSlot *slot;
	uint64 id;
	uint64 epoch;

	UT_ASSERT(g5_runtime_unlocked());
	UT_ASSERT_EQ(worker, shard);
	UT_ASSERT_EQ(destination, peer);
	if (type == PGRAC_IC_MSG_GCS_BLOCK_DONE) {
		const GcsBlockDonePayload *done = payload;
		UT_ASSERT_EQ(len, sizeof(*done));
		UT_ASSERT_EQ(done->request_id, original_id);
		UT_ASSERT_EQ(done->epoch, 9);
		UT_ASSERT_NULL(find_slot(original_id));
		return g5_native_enqueue(worker, type, destination, payload, len);
	}
	if (payload == NULL
		|| len
			   != (forward_case() ? sizeof(GcsBlockForwardPayload)
								  : sizeof(GcsBlockRequestPayload))) {
		UT_ASSERT(false);
		return CLUSTER_LMS_ENQUEUE_INVALID;
	}
	if (forward_case()) {
		const GcsBlockForwardPayload *f = payload;
		UT_ASSERT_EQ(type, PGRAC_IC_MSG_GCS_BLOCK_FORWARD);
		UT_ASSERT_EQ(len, sizeof(*f));
		UT_ASSERT(BufferTagsEqual(&f->tag, &buffer.tag));
		UT_ASSERT_EQ(f->master_node, cluster_node_id);
		UT_ASSERT_EQ(f->original_requester_node, cluster_node_id);
		UT_ASSERT_EQ(f->requester_backend_id, MyBackendId);
		UT_ASSERT_EQ(f->transition_id, PCM_TRANS_N_TO_X);
		UT_ASSERT(GcsBlockForwardPayloadIsXTransfer(f));
		UT_ASSERT_EQ(GcsBlockForwardPayloadGetExpectedPiWatermarkScn(f), 77);
		id = f->request_id;
		epoch = f->epoch;
	} else {
		const GcsBlockRequestPayload *r = payload;
		UT_ASSERT_EQ(type, PGRAC_IC_MSG_GCS_BLOCK_REQUEST);
		UT_ASSERT_EQ(len, sizeof(*r));
		UT_ASSERT(BufferTagsEqual(&r->tag, &buffer.tag));
		UT_ASSERT_EQ(r->requester_backend_id, MyBackendId);
		UT_ASSERT_EQ(r->sender_node, cluster_node_id);
		UT_ASSERT_EQ(r->transition_id, unpublished_cut ? PCM_TRANS_N_TO_S : PCM_TRANS_N_TO_X);
		id = r->request_id;
		epoch = r->epoch;
	}
	if (len > sizeof(original))
		abort();
	if (original_len == 0) {
		original_len = len;
		original_id = id;
		memcpy(original, payload, len);
	} else {
		UT_ASSERT_EQ(original_len, len);
		UT_ASSERT_EQ(memcmp(original, payload, len), 0);
	}
	slot = find_slot(id);
	UT_ASSERT_NOT_NULL(slot);
	if (slot == NULL)
		abort();
	UT_ASSERT_EQ(epoch, 9);
	UT_ASSERT_EQ(slot->request_epoch, epoch);
	UT_ASSERT_EQ(slot->expected_master_node, forward_case() ? cluster_node_id : peer);
	result = g5_native_enqueue(worker, type, destination, payload, len);
	if (result == CLUSTER_LMS_ENQUEUE_FULL) {
		refused++;
		if (scenario == G5_REQUEST_SUBMS && refused == 1)
			clock_us = deadline_us - tail_us;
	}
	if (result == CLUSTER_LMS_ENQUEUE_UNAVAILABLE)
		unavailable++;
	if (result == CLUSTER_LMS_ENQUEUE_ADMITTED)
		accepted++;
	return result;
}

bool
cluster_lms_outbound_enqueue(int worker, uint8 type, uint32 destination, const void *payload,
							 uint16 len)
{
	return cluster_lms_outbound_try_enqueue(worker, type, destination, payload, len)
		   == CLUSTER_LMS_ENQUEUE_ADMITTED;
}

ClusterICSendResult
cluster_ic_send_envelope(uint8 type, int32 destination, const void *payload, uint32 len)
{
	if (type != PGRAC_IC_MSG_GCS_BLOCK_DONE) {
		UT_ASSERT_EQ(destination, peer);
		UT_ASSERT_EQ(type, forward_case() ? PGRAC_IC_MSG_GCS_BLOCK_FORWARD
										  : PGRAC_IC_MSG_GCS_BLOCK_REQUEST);
		UT_ASSERT_EQ(len, original_len);
		if (len == original_len)
			UT_ASSERT_EQ(memcmp(payload, original, len), 0);
		sent++;
	}
	return CLUSTER_IC_SEND_DONE;
}

void
ConditionVariablePrepareToSleep(ConditionVariable *cv)
{
	if (event_time == G5_BEFORE_PREPARE)
		deliver_event(cv);
	registered = cv;
	if (cv == capacity_cv)
		ring_enrollments++;
	if (event_time == G5_AFTER_PREPARE)
		deliver_event(cv);
}

void
ConditionVariableBroadcast(ConditionVariable *cv)
{
	if (cv == registered && cv == capacity_cv)
		producer_wakes = 1;
}

bool
ConditionVariableCancelSleep(void)
{
	bool had = registered != NULL;
	registered = NULL;
	return had;
}

static bool
run_consumer(void)
{
	BackendType saved = MyBackendType;
	int drained;

	MyBackendType = shard == 0 ? B_LMS : B_LMS_WORKER;
	drained = cluster_lms_outbound_drain_send(shard);
	MyBackendType = saved;
	UT_ASSERT(drained > 0);
	return drained > 0;
}

/* Only a matching decoded frame may signal the original slot.  Using a
 * denial keeps the test from manufacturing a grant or page image. */
void
ConditionVariableSignal(ConditionVariable *cv)
{
	ClusterGcsBlockOutstandingSlot *slot = original_id ? find_slot(original_id) : NULL;

	if (slot && cv == &slot->reply_cv)
		reply_signals++;
}

static void
deliver_event(ConditionVariable *cv)
{
	ClusterGcsBlockOutstandingSlot *slot = original_id ? find_slot(original_id) : NULL;

	if (cv == capacity_cv && !capacity_completed) {
		capacity_completed = true;
		if (scenario == G5_SLOT_RELEASE)
			gcs_block_release_slot(owners[2]);
		else
			run_consumer();
	} else if (slot && cv == &slot->reply_cv && !reply_completed) {
		struct {
			GcsBlockReplyHeader header;
			char page[GCS_BLOCK_DATA_SIZE];
		} frame = { 0 };
		ClusterICEnvelope env = { 0 };

		reply_completed = true;
		while (cluster_lms_outbound_depth(shard))
			if (!run_consumer())
				break;
		UT_ASSERT_EQ(sent, 1);
		env.magic = PGRAC_IC_ENVELOPE_MAGIC;
		env.version = PGRAC_IC_ENVELOPE_VERSION_V1;
		env.msg_type = PGRAC_IC_MSG_GCS_BLOCK_REPLY;
		env.source_node_id = peer;
		env.dest_node_id = cluster_node_id;
		env.epoch = frame.header.epoch = slot->request_epoch;
		env.payload_length = sizeof(frame);
		frame.header.sender_node = peer;
		frame.header.requester_backend_id = MyBackendId;
		frame.header.transition_id = slot->transition_id;
		frame.header.status = GCS_BLOCK_REPLY_DENIED_PENDING_X;
		frame.header.checksum = cluster_gcs_block_compute_checksum(frame.page);
		GcsBlockReplyHeaderSetForwardingMasterNode(
			&frame.header, forward_case() ? cluster_node_id : GCS_BLOCK_REPLY_NO_FORWARDING_MASTER);
		frame.header.request_id = original_id + 1;
		cluster_gcs_handle_block_reply_envelope(&env, &frame);
		UT_ASSERT(!slot->reply_received);
		UT_ASSERT_EQ(reply_signals, 0);
		frame.header.request_id = original_id;
		cluster_gcs_handle_block_reply_envelope(&env, &frame);
		UT_ASSERT(slot->reply_received);
		UT_ASSERT_EQ(reply_signals, 1);
	}
}

int
WaitLatch(Latch *latch, int events, long ms, uint32 event)
{
	/* A timer with no registration on the releasing owner's CV lacks a
	 * causal wakeup. Stop immediately so a regression cannot hang CI. */
	unexpected_wait = true;
	pg_re_throw();
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv, long ms, uint32 event)
{
	ClusterGcsBlockOutstandingSlot *slot = original_id ? find_slot(original_id) : NULL;

	UT_ASSERT(g5_runtime_unlocked());
	UT_ASSERT(registered == cv);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buffer.buf_id), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(buffer.buf_id), caller_token);
	if (event_time != G5_CLOCKED) {
		UT_ASSERT_EQ(ms, (deadline_us - clock_us) / 1000);
		if (cv == capacity_cv)
			waits++;
		else
			reply_sleeps++;
		if ((cv == capacity_cv && capacity_completed) || (cv != capacity_cv && reply_completed)
			|| event_time != G5_DURING_SLEEP) {
			unexpected_wait = true;
			pg_re_throw();
		}
		deliver_event(cv);
		return false;
	}
	UT_ASSERT(ms > 0 && clock_us + (TimestampTz)ms * 1000 <= deadline_us);
	UT_ASSERT_EQ(event, WAIT_EVENT_GCS_BLOCK_SHIP_WAIT);
	if (scenario == G5_REQUEST_BACKGROUND || waits > 2 || clock_us >= deadline_us) {
		unexpected_wait = true;
		pg_re_throw();
	}
	if (cv == capacity_cv) {
		waits++;
		clock_us += 1000 * Min(12L, ms);
		if (scenario == G5_SLOT_RELEASE) {
			unsigned i = 2;
			UT_ASSERT_EQ(owner_count, lengthof(owners));
			UT_ASSERT(find_slot(owner_ids[i]) == owners[i]);
			gcs_block_release_slot(owners[i]);
		} else {
			UT_ASSERT_NOT_NULL(slot);
			UT_ASSERT_EQ(cluster_lms_outbound_depth(shard), PGRAC_LMS_OUTBOUND_CAPACITY);
			UT_ASSERT_EQ(accepted, 0);
			if (scenario == G5_FORWARD_EPOCH)
				g5_change_epoch();
			run_consumer();
		}
		return false;
	}
	if (slot != NULL && cv == &slot->reply_cv && accepted == 1 && waits == 1) {
		/* The original frame is now behind the earlier frames on its shard.
		 * Let that same worker carry it to the actual transport boundary. */
		for (int i = 0; i < PGRAC_LMS_OUTBOUND_CAPACITY && cluster_lms_outbound_depth(shard) != 0;
			 i++)
			if (!run_consumer())
				break;
		reply_boundary = sent == 1 && cluster_lms_outbound_depth(shard) == 0;
	} else
		unexpected_wait = true;
	pg_re_throw();
}

ConditionVariableWaitResult
ConditionVariableTimedSleepWithCheck(ConditionVariable *cv, long ms, uint32 event,
									 bool (*stop_wait)(void *), void *arg)
{
	if (stop_wait && stop_wait(arg))
		return CV_WAIT_STOPPED;
	return ConditionVariableTimedSleep(cv, ms, event) ? CV_WAIT_TIMED_OUT : CV_WAIT_SIGNALED;
}

static void
init_case(G5Case which)
{
	scenario = which;
	g5_reset_runtime();
	cluster_lms_workers = 2;
	cluster_node_id = 1;
	MyBackendId = 1;
	MyBackendType = B_BACKEND;
	unpublished_cut = which == G5_READ_UNPUBLISHED;
	cluster_shared_config = unpublished_cut;
	cluster_gcs_reply_timeout_ms = event_time == G5_CLOCKED ? 40 : 5000;
	capacity_completed = reply_completed = false;
	reply_signals = reply_sleeps = 0;
	cluster_gcs_block_retransmit_max_retries = 0;
	memset(&buffer, 0, sizeof(buffer));
	buffer.tag = (BufferTag){ .spcOid = 1663,
							  .dbOid = 5,
							  .relNumber = 23,
							  .forkNum = MAIN_FORKNUM,
							  .blockNum = 61 };
	memset(&authority, 0, sizeof(authority));
	authority.state = PCM_STATE_X;
	authority.x_holder_node = peer;
	authority.master_holder.node_id = peer;
	authority.pending_x_requester_node = -1;
	authority.transition_count = 14;
	gcs_block_test_reset_r4_reply_table(first_sequence);
	memset(&rings, 0, sizeof(rings));
	cluster_lms_outbound_shared = &rings;
	cluster_lms_outbound_rings = rings.rings;
	shard = cluster_lms_shard_for_tag(&buffer.tag, cluster_lms_workers);
	for (int i = 0; i < lengthof(ring_locks); i++)
		cluster_lms_outbound_locks[i] = &ring_locks[i];
	cluster_grd_outbound_state = &grd;
	accepted = refused = unavailable = sent = waits = producer_wakes = owner_count = 0;
	ring_enrollments = 0;
	original_id = original_len = 0;
	reply_boundary = unexpected_wait = false;
	registered = NULL;
	capacity_cv = &rings.rings[shard].space_cv;
	clock_us = 1000000;
	deadline_us = clock_us + cluster_gcs_reply_timeout_ms * 1000;
}

static void
fill_slots(void)
{
	for (int i = 0; i < lengthof(owners); i++) {
		BufferTag tag = buffer.tag;
		tag.blockNum += i + 1;
		owners[i] = gcs_block_reserve_slot(tag, PCM_TRANS_N_TO_S, peer, &owner_ids[i], false);
		owner_count++;
	}
	capacity_cv = &gcs_block_my_block()->capacity_cv;
}

static void
fill_ring(void)
{
	GcsBlockDonePayload done = { 0 };
	done.tag = buffer.tag;
	done.epoch = 9;
	done.sender_node = cluster_node_id;
	done.requester_backend_id = MyBackendId;
	done.transition_id = PCM_TRANS_N_TO_S;
	for (uint64 i = 1; i <= PGRAC_LMS_OUTBOUND_CAPACITY; i++) {
		done.request_id = gcs_reqid_requester(cluster_node_id, (int)MyBackendId - 1, i + 1000);
		UT_ASSERT_EQ(
			g5_native_enqueue(shard, PGRAC_IC_MSG_GCS_BLOCK_DONE, peer, &done, sizeof(done)),
			CLUSTER_LMS_ENQUEUE_ADMITTED);
	}
}

static void
run_request(G5Case which)
{
	static bool retry;
	volatile bool granted = false;
	BufferDesc before;

	init_case(which);
	retry = false;
	if (which == G5_SLOT_RELEASE)
		fill_slots();
	else if (which != G5_REQUEST_DEAD && which != G5_READ_UNPUBLISHED)
		fill_ring();
	if (which == G5_REQUEST_BACKGROUND)
		MyBackendType = B_LMS;
	buffer.pcm_state = PCM_STATE_N;
	buffer.buffer_type = BUF_TYPE_CURRENT;
	pg_atomic_init_u32(&buffer.state, BM_TAG_VALID | BM_VALID | BUF_REFCOUNT_ONE);
	caller_token
		= g5_begin_caller_reservation(&buffer, unpublished_cut ? PCM_LOCK_MODE_S : PCM_LOCK_MODE_X);
	memcpy(&before, &buffer, sizeof(before));
	PG_TRY();
	{
		if (forward_case())
			granted
				= cluster_gcs_local_master_x_transfer_and_wait(&buffer, &authority, false, &retry);
		else
			granted = cluster_gcs_send_block_request_and_wait(
				&buffer, unpublished_cut ? PCM_TRANS_N_TO_S : PCM_TRANS_N_TO_X, peer, false,
				&retry);
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	UT_ASSERT(!granted && !unexpected_wait);
	UT_ASSERT_EQ(memcmp(&buffer, &before, sizeof(before)), 0);
	if (event_time != G5_CLOCKED) {
		UT_ASSERT(capacity_completed && reply_completed);
		UT_ASSERT_EQ(waits, event_time == G5_DURING_SLEEP ? 1 : 0);
		UT_ASSERT_EQ(producer_wakes, event_time == G5_BEFORE_PREPARE ? 0 : 1);
		UT_ASSERT_EQ(reply_sleeps, event_time == G5_DURING_SLEEP ? 1 : 0);
		UT_ASSERT_EQ(clock_us, 1000000);
		UT_ASSERT_EQ(sent, 1);
		UT_ASSERT_EQ(reply_signals, 1);
		if (forward_case())
			UT_ASSERT_EQ(g5_runtime_error(), ERRCODE_CLUSTER_CLEAN_PAGE_XFER_UNAVAILABLE);
		else {
			UT_ASSERT(retry);
			UT_ASSERT_EQ(g5_runtime_error(), 0);
		}
	} else if (which == G5_REQUEST_DEAD) {
		UT_ASSERT_EQ(g5_runtime_error(), ERRCODE_CLUSTER_GCS_BLOCK_PATH_NOT_REBUILT);
		UT_ASSERT_EQ(waits + accepted + sent, 0);
		UT_ASSERT_EQ(gcs_block_my_block()->next_request_id, first_sequence);
	} else if (which == G5_READ_UNPUBLISHED) {
		UT_ASSERT_EQ(g5_runtime_error(), 0);
		UT_ASSERT(retry);
		UT_ASSERT_EQ(unavailable, 1);
		UT_ASSERT_EQ(ring_enrollments + waits + accepted + sent + refused, 0);
		UT_ASSERT_EQ(cluster_lms_outbound_depth(shard), 0);
	} else if (which == G5_REQUEST_SUBMS) {
		UT_ASSERT_EQ(g5_runtime_error(), 0);
		UT_ASSERT(retry);
		UT_ASSERT_EQ(refused, 2);
		UT_ASSERT_EQ(ring_enrollments, 1);
		UT_ASSERT_EQ(waits + accepted + sent, 0);
		UT_ASSERT_EQ(deadline_us - clock_us, tail_us);
	} else if (which == G5_REQUEST_BACKGROUND) {
		UT_ASSERT_EQ(g5_runtime_error(), 0);
		UT_ASSERT(retry);
		UT_ASSERT_EQ(refused, 1);
		UT_ASSERT_EQ(waits + accepted + sent, 0);
		UT_ASSERT_EQ(cluster_lms_outbound_depth(shard), PGRAC_LMS_OUTBOUND_CAPACITY);
	} else if (which == G5_FORWARD_EPOCH) {
		UT_ASSERT_EQ(waits, 1);
		UT_ASSERT_EQ(producer_wakes, 1);
		UT_ASSERT_EQ(cluster_epoch_get_current(), 10);
		UT_ASSERT_EQ(g5_runtime_error(), ERRCODE_CONNECTION_FAILURE);
		UT_ASSERT_EQ(refused, 1);
		UT_ASSERT_EQ(accepted + sent, 0);
	} else {
		UT_ASSERT_EQ(g5_runtime_error(), 0);
		UT_ASSERT_EQ(waits, 1);
		UT_ASSERT_EQ(producer_wakes, 1);
		UT_ASSERT_EQ(accepted, 1);
		UT_ASSERT_EQ(sent, 1);
		UT_ASSERT(reply_boundary);
		UT_ASSERT_EQ(refused, which == G5_SLOT_RELEASE ? 0 : 1);
		UT_ASSERT_EQ(gcs_block_my_block()->next_request_id, first_sequence + owner_count + 1);
		UT_ASSERT_EQ(original_id, gcs_reqid_requester(cluster_node_id, (int)MyBackendId - 1,
													  first_sequence + owner_count));
	}
	for (int i = 0; i < owner_count; i++)
		UT_ASSERT(find_slot(owner_ids[i]) == (i == 2 ? NULL : owners[i]));
	if (original_id)
		UT_ASSERT_NULL(find_slot(original_id));
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buffer.buf_id), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(buffer.buf_id), caller_token);
	g5_abort_caller_reservation(&buffer, caller_token);
}

UT_TEST(slot_and_data_completion_wake_on_next_schedule)
{
	const G5Case cases[] = { G5_SLOT_RELEASE, G5_REQUEST_RELEASE, G5_FORWARD_RELEASE };
	for (event_time = G5_BEFORE_PREPARE; event_time <= G5_DURING_SLEEP; event_time++)
		for (int i = 0; i < lengthof(cases); i++)
			run_request(cases[i]);
	event_time = G5_CLOCKED;
}

UT_TEST(slot_full_named_release)
{
	run_request(G5_SLOT_RELEASE);
}

UT_TEST(slot_sequence_exhaustion_refused)
{
	uint64 id = 0;
	init_case(G5_SLOT_EXHAUSTED);
	gcs_block_my_block()->next_request_id = GCS_REQID_REQUESTER_SEQ_MASK + 1;
	PG_TRY();
	{
		(void)gcs_block_reserve_slot(buffer.tag, PCM_TRANS_N_TO_X, peer, &id, false);
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	UT_ASSERT_EQ(g5_runtime_error(), ERRCODE_PROGRAM_LIMIT_EXCEEDED);
	UT_ASSERT_EQ(id, 0);
	UT_ASSERT_EQ(waits, 0);
	for (int i = 0; i < lengthof(owners); i++)
		UT_ASSERT(!gcs_block_my_block()->slots[i].in_use);
}

UT_TEST(request_full_original_frame_budget)
{
	run_request(G5_REQUEST_RELEASE);
}
UT_TEST(read_unpublished_member_cut_returns_original_reservation)
{
	run_request(G5_READ_UNPUBLISHED);
}
UT_TEST(request_full_submillisecond_tail_rechecks_once)
{
	tail_us = 1;
	run_request(G5_REQUEST_SUBMS);
	tail_us = 999;
	run_request(G5_REQUEST_SUBMS);
}
UT_TEST(request_dead_master_refused)
{
	run_request(G5_REQUEST_DEAD);
}
UT_TEST(request_background_defers_full)
{
	run_request(G5_REQUEST_BACKGROUND);
}
UT_TEST(forward_full_original_frame_budget)
{
	run_request(G5_FORWARD_RELEASE);
}
UT_TEST(forward_epoch_lost_unsent)
{
	run_request(G5_FORWARD_EPOCH);
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(slot_and_data_completion_wake_on_next_schedule);
	UT_RUN(slot_full_named_release);
	UT_RUN(slot_sequence_exhaustion_refused);
	UT_RUN(request_full_original_frame_budget);
	UT_RUN(read_unpublished_member_cut_returns_original_reservation);
	UT_RUN(request_full_submillisecond_tail_rechecks_once);
	UT_RUN(request_dead_master_refused);
	UT_RUN(request_background_defers_full);
	UT_RUN(forward_full_original_frame_budget);
	UT_RUN(forward_epoch_lost_unsent);
	UT_DONE();
	return ut_failed_count != 0;
}
#endif

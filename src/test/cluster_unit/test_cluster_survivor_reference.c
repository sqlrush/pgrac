/* Original HOT floor, CR publication and survivor close reader. The horizon
 * fold and remote replies are controlled. DATA admission uses the production ring.
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_ic_tier1.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_lms_shard.h"
#include "cluster/cluster_gcs_block_dedup.h"
#include "cluster/cluster_grd_outbound.h"
#include "cluster/cluster_update_trace.h"
#include "utils/wait_event.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_semantic_survivor_close.h"
#include "cluster/cluster_undo_horizon.h"
#include "cluster/cluster_undo_retention.h"
#include "storage/proc.h"
#include "utils/timestamp.h"

#undef printf
#include "unit_test.h"
UT_DEFINE_GLOBALS();

#include "../../backend/cluster/cluster_lms_outbound.c"

static ClusterLmsOutboundState test_ring;
static LWLock test_ring_lock;

static bool close_at_authority, lose_first_reply;
static unsigned authority_checks, ring_locks, wakes;
static pthread_mutex_t ring_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_t closer;
static int close_sync[2];
static bool contended;
static ClusterSurvivorControl control;
static ClusterSurvivorControl *live = &control;
static uint64 epoch;
static unsigned epoch_reads, bump_at;
static bool close_during_fetch, refuse_first_enqueue, move_holder, change_epoch;
static unsigned fetches, leaves, slots, releases, done_calls;
bool cluster_shared_config = true;
int cluster_node_id, cluster_lmon_main_loop_interval = 100;
PROC_HDR *ProcGlobal;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;

static ClusterSurvivorCloseRecord *
record(void)
{
	return (ClusterSurvivorCloseRecord *)(control.reserved + CLUSTER_SURVIVOR_CLOSE_OFFSET);
}

static void
reset(void)
{
	memset(&control, 0, sizeof(control));
	memset(&test_ring, 0, sizeof(test_ring));
	cluster_lms_outbound_rings = &test_ring;
	cluster_lms_outbound_locks[0] = &test_ring_lock;
	close_at_authority = lose_first_reply = false;
	authority_checks = ring_locks = wakes = 0;
	pg_atomic_init_u64(&record()->seq, 0);
	live = &control;
	epoch = 7;
	epoch_reads = bump_at = 0;
	close_during_fetch = refuse_first_enqueue = move_holder = change_epoch = false;
	fetches = leaves = slots = releases = done_calls = 0;
}

ClusterSurvivorControl *cluster_semantic_survivor_shared_control(void) { return live; }
uint64 cluster_epoch_get_current(void)
{
	if (++epoch_reads == bump_at)
		epoch++;
	return epoch;
}
bool cluster_semantic_activation_wait_graph_snapshot(ClusterSemanticWaitGraphSnapshot *out)
{
	memset(out, 0, sizeof(*out));
	return false;
}
TimestampTz GetCurrentTimestamp(void) { return 1000; }
SCN cluster_undo_retention_horizon(void) { return 10; }
int cluster_undo_horizon_sample_views(ClusterUndoHorizonReportView *views, int maxviews)
{
	memset(views, 0, sizeof(*views) * maxviews);
	return maxviews;
}
bool cluster_undo_horizon_required_members(uint8 *required, uint64 *out_epoch)
{
	memset(required, 0, CLUSTER_RECONFIG_DEAD_BITMAP_BYTES);
	required[0] = 1;
	*out_epoch = epoch;
	return true;
}
ClusterUndoHorizonFoldStatus
cluster_undo_horizon_cluster_floor(SCN local, const ClusterUndoHorizonReportView *views,
	int nviews, const uint8 *required, int32 self, uint64 sampled, uint64 now, uint32 interval,
	ClusterUndoHorizonFloor *floor, ClusterUndoHorizonStallReason *reason, int32 *blame)
{
	(void) views; (void) reason; (void) blame;
	UT_ASSERT(nviews == CLUSTER_MAX_NODES && required[0] == 1 && self == 0 && now && interval);
	floor->scn = local;
	floor->epoch = sampled;
	return CLUSTER_UNDO_HORIZON_FOLD_OK;
}
bool cluster_undo_horizon_epoch_fence_tripped(uint64 expected) { return expected != epoch; }
int cluster_gcs_lookup_master(BufferTag tag) { (void) tag; return 1; }
ClusterSemanticAdmissionResult
cluster_semantic_activation_enter(uint64 feature, ClusterSemanticAdmissionSide side,
								  ClusterSemanticAdmissionToken *token)
{
	token->feature_bit = feature;
	token->side = side;
	token->formation_epoch = epoch;
	token->entered = true;
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}
bool cluster_semantic_activation_recheck(const ClusterSemanticAdmissionToken *token)
{ return token->entered && token->formation_epoch == epoch; }
void cluster_semantic_activation_leave(ClusterSemanticAdmissionToken *token)
{ UT_ASSERT(token->entered); token->entered = false; leaves++; }
void pg_re_throw(void) { abort(); }
void ExceptionalCondition(const char *cond, const char *file, int line)
{ (void) cond; (void) file; (void) line; abort(); }

/* Simulate the remote reply after the production DATA ring has admitted and
 * signalled the frame. The requester uses one original reply slot. */
typedef struct {
	bool in_use, reply_received, stale;
	uint8 reply_domain;
	GcsBlockReplyHeader reply_header;
	char reply_block_data[BLCKSZ];
	ConditionVariable reply_cv;
} ClusterGcsBlockOutstandingSlot;
typedef struct { LWLockPadded lock; } ClusterGcsBlockBackendBlock;
typedef struct { instr_time started; uint64 attempts, sends; double next_age_ms; } GcsR4CrWaitDiagnostic;
enum { CLUSTER_GCS_BLOCK_REPLY_DOMAIN_R4_CR = 1 };
static ClusterGcsBlockOutstandingSlot slot;
static ClusterGcsBlockBackendBlock block;
int cluster_gcs_reply_timeout_ms = 1000;
int cluster_gcs_block_retransmit_initial_backoff_ms, cluster_gcs_block_retransmit_max_retries;
BackendId MyBackendId = 1;
bool cluster_update_trace_enabled;
volatile sig_atomic_t InterruptPending;
void ProcessInterrupts(void) { abort(); }
void cluster_update_trace_event_at(const ClusterUpdateTraceEvent *event, uint64 now)
{ (void)event; (void)now; abort(); }
void cluster_gcs_block_dedup_register_backend_exit_hook(void) {}
uint32 cluster_gcs_block_dedup_lifetime_ms(int initial, int retries, int timeout)
{ (void)initial; (void)retries; return timeout; }
static ClusterGcsBlockBackendBlock *gcs_block_my_block(void) { return &block; }
static ClusterGcsBlockOutstandingSlot *
gcs_block_try_reserve_r4_slot(BufferTag tag, uint64 requested, int32 master, uint64 *id)
{
	(void)tag;
	UT_ASSERT(requested == epoch && master == 1 && !slot.in_use);
	memset(&slot, 0, sizeof(slot));
	slot.in_use = true;
	slot.reply_domain = CLUSTER_GCS_BLOCK_REPLY_DOMAIN_R4_CR;
	*id = ++slots;
	return &slot;
}
static void gcs_block_release_slot(ClusterGcsBlockOutstandingSlot *s)
{ UT_ASSERT(s == &slot && s->in_use); s->in_use = false; releases++; }
static struct {
	pg_atomic_uint64 done_sent_count, done_enqueue_drop_count;
} done_stats, *ClusterGcsBlock = &done_stats;
bool cluster_ic_suppress_gcs_done_cap;
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#define cluster_injection_should_skip(name) false
#define R4_CR_REQUIRED_HELLO_CAPS 0
#define gcs_block_r4_local_compiled_capability_matches(...) false
#define cluster_sf_peer_supports_gcs_done(peer) ((peer) == 1)
static void gcs_block_r4_wait_note(GcsR4CrWaitDiagnostic *d, const BufferTag *tag,
								  uint64 id, uint64 origin_epoch, int32 master, uint32 cause)
{ (void)d; (void)tag; (void)id; (void)origin_epoch; (void)master; (void)cause; }
static void gcs_block_r4_retry_backoff(void) {}
static uint32 gcs_block_compute_checksum(const char *bytes) { return (uint8)bytes[0]; }
/* The lock adapter uses real contention. The publisher owns the ring mutex
 * until the producer has encountered EBUSY at the production acquire call. */
static void
publish_close(void)
{
	pg_atomic_write_u64(&record()->seq, 1);
	pg_write_barrier();
	record()->generation = 1;
	record()->epoch = epoch;
	record()->state = CLUSTER_SURVIVOR_CLOSE_CLOSING;
	pg_write_barrier();
	pg_atomic_write_u64(&record()->seq, 2);
}

static void *
close_while_waiting(void *arg)
{
	char c;
	(void)arg;
	if (pthread_mutex_lock(&ring_mutex) || write(close_sync[1], "r", 1) != 1
		|| read(close_sync[1], &c, 1) != 1)
		abort();
	if (c == 'w')
		publish_close();
	else if (c != 'x')
		abort();
	if (pthread_mutex_unlock(&ring_mutex))
		abort();
	return NULL;
}

static void
hold_ring_until_waiter(void)
{
	char c;
	if (socketpair(AF_UNIX, SOCK_STREAM, 0, close_sync) ||
		pthread_create(&closer, NULL, close_while_waiting, NULL) ||
		read(close_sync[0], &c, 1) != 1 || c != 'r')
		abort();
	contended = true;
}

bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	if (lock == &test_ring_lock) {
		UT_ASSERT_EQ(mode, LW_EXCLUSIVE);
		if (contended) {
			if (pthread_mutex_trylock(&ring_mutex) != EBUSY || write(close_sync[0], "w", 1) != 1)
				abort();
			contended = false;
		}
		if (pthread_mutex_lock(&ring_mutex))
			abort();
		ring_locks++;
		if (slot.in_use) {
			fetches++;
			if (refuse_first_enqueue && fetches == 1) {
				test_ring.count = PGRAC_LMS_OUTBOUND_CAPACITY;
				publish_close();
			}
		}
	} else
		UT_ASSERT(lock == &block.lock.lock && mode == LW_SHARED);
	return true;
}
void LWLockRelease(LWLock *lock)
{
	if (lock == &test_ring_lock) {
		if (pthread_mutex_unlock(&ring_mutex))
			abort();
	} else
		UT_ASSERT(lock == &block.lock.lock);
}
void ConditionVariablePrepareToSleep(ConditionVariable *cv) { UT_ASSERT(cv == &slot.reply_cv); }
bool ConditionVariableCancelSleep(void) { return true; }
bool ConditionVariableTimedSleep(ConditionVariable *cv, long timeout, uint32 wait)
{ (void)cv; (void)timeout; (void)wait; abort(); }
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;
int cluster_lms_workers = 1;
BackendType MyBackendType = B_BACKEND;
volatile uint32 CritSectionCount, QueryCancelHoldoffCount;
volatile sig_atomic_t QueryCancelPending, ProcDiePending;
int cluster_lms_shard_for_tag(const BufferTag *tag, int workers)
{ (void)tag; UT_ASSERT_EQ(workers, 1); return 0; }
uint64 cluster_membership_cut_generation(void) { return 12; }
bool cluster_membership_cut_generation_current(uint64 cut) { return cut == 12; }
ClusterMembershipState cluster_membership_get_state(int32 node)
{ (void)node; return CLUSTER_MEMBER_MEMBER; }
uint64 cluster_membership_get_last_admitted_incarnation(int32 node) { return node + 1; }
uint64 cluster_ic_tier1_resource_x_stream_generation(int32 peer, int channel)
{ UT_ASSERT(peer == 1 && channel == 0); return 4; }
const ClusterICMsgTypeInfo *cluster_ic_get_msg_type_info(uint8 type)
{
	static const ClusterICMsgTypeInfo info = { .plane = CLUSTER_IC_PLANE_DATA };
	UT_ASSERT_EQ(type, PGRAC_IC_MSG_GCS_BLOCK_FORWARD);
	return &info;
}
int cluster_gcs_block_payload_shard(uint8 type, const void *payload, uint16 len, int workers)
{ (void)type; (void)payload; (void)len; UT_ASSERT_EQ(workers, 1); return 0; }
bool cluster_pcm_lock_authority_matches(BufferTag tag, const PcmAuthoritySnapshot *expected)
{
	(void)tag;
	UT_ASSERT(expected != NULL);
	authority_checks++;
	if (close_at_authority)
		publish_close();
	return true;
}
bool
cluster_grd_outbound_enqueue_backend_msg(uint8 type, uint32 master, const void *payload, uint16 len)
{
	return cluster_lms_outbound_enqueue(0, type, master, payload, len);
}

void
cluster_lms_wakeup(int worker)
{
	const uint32 last = (test_ring.head + PGRAC_LMS_OUTBOUND_CAPACITY - 1) % PGRAC_LMS_OUTBOUND_CAPACITY;
	const ClusterLmsOutboundSlot *frame = &test_ring.ring[last];
	ClusterR4CrRequestPayload request;
	UT_ASSERT_EQ(worker, 0);
	wakes++;
	if (frame->msg_type == PGRAC_IC_MSG_GCS_BLOCK_DONE) {
		GcsBlockDonePayload done;
		UT_ASSERT_EQ(frame->payload_len, sizeof(done));
		memcpy(&done, frame->payload, sizeof(done));
		memcpy(&request, test_ring.ring[0].payload, sizeof(request));
		UT_ASSERT(!slot.in_use && done.epoch == epoch && done.request_id == slots);
		UT_ASSERT(done.request_id == request.base.request_id && done.epoch == request.base.epoch
			&& done.requester_backend_id == request.base.requester_backend_id
			&& done.sender_node == request.base.sender_node && done.transition_id == request.base.transition_id
			&& BufferTagsEqual(&done.tag, &request.base.tag));
		done_calls++;
		return;
	}
	if (frame->msg_type != PGRAC_IC_MSG_GCS_BLOCK_REQUEST || frame->payload_len != sizeof(request))
		return;
	memcpy(&request, frame->payload, sizeof(request));
	UT_ASSERT(slot.in_use && request.base.request_id == slots && request.base.epoch == epoch);
	if (close_during_fetch && fetches == 1)
		publish_close();
	if (lose_first_reply && fetches == 1)
		return;
	slot.reply_received = true;
	slot.reply_header.request_id = request.base.request_id;
	slot.reply_header.epoch = request.base.epoch;
	slot.reply_header.requester_backend_id = MyBackendId;
	slot.reply_header.transition_id = request.base.transition_id;
	slot.reply_header.status = move_holder && fetches == 1
		? GCS_BLOCK_REPLY_R4_RETRYABLE_HOLDER_MOVED : GCS_BLOCK_REPLY_R4_CR_FULL;
	memset(slot.reply_block_data, 0x61, BLCKSZ);
	slot.reply_header.checksum = gcs_block_compute_checksum(slot.reply_block_data);
	if (change_epoch)
		epoch++;
}

static bool wait_for_capacity(int worker, uint64 expected_epoch)
{
	UT_ASSERT(worker == 0 && epoch == expected_epoch && test_ring.count == PGRAC_LMS_OUTBOUND_CAPACITY);
	test_ring.count = 0;
	publish_close();
	return true;
}

/* Only unexpected native error/reporting paths would need a backend. */
#undef ereport
#define ereport(level, ...) do { if ((level) >= ERROR) abort(); } while (0)
#define cluster_lms_outbound_wait_capacity wait_for_capacity
#include "test_cluster_survivor_reference.inc"
#undef cluster_lms_outbound_wait_capacity

UT_TEST(physical_reference_requires_original_epoch_and_stable_idle_record)
{
	reset();
	epoch = CLUSTER_EPOCH_INITIAL;
	UT_ASSERT(cluster_semantic_survivor_reference_current(0));
	epoch = 7;
	UT_ASSERT(cluster_semantic_survivor_reference_current(epoch));
	UT_ASSERT(!cluster_semantic_survivor_reference_current(0));
	UT_ASSERT(!cluster_semantic_survivor_reference_current(UINT64_MAX));
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch - 1));
	bump_at = epoch_reads + 2;
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch));
	record()->dead_bitmap[15] = 1;
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch));
	record()->generation = 1;
	record()->state = CLUSTER_SURVIVOR_CLOSE_CLOSING;
	pg_atomic_write_u64(&record()->seq, 2);
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch));
	record()->generation++;
	pg_atomic_write_u64(&record()->seq, 4);
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch));
	live = NULL;
	UT_ASSERT(!cluster_semantic_survivor_reference_current(epoch));
	cluster_shared_config = false;
	UT_ASSERT(cluster_semantic_survivor_reference_current(epoch));
	cluster_shared_config = true;
}

UT_TEST(hot_floor_cannot_cross_close_or_epoch)
{
	ClusterUndoHorizonFloor floor;
	reset();
	UT_ASSERT(cluster_heap_prune_floor(epoch, &floor));
	UT_ASSERT_EQ(floor.scn, 10);
	UT_ASSERT(!cluster_heap_prune_floor(epoch - 1, &floor));
	pg_atomic_write_u64(&record()->seq, 1);
	UT_ASSERT(!cluster_heap_prune_floor(epoch, &floor));
	record()->state = CLUSTER_SURVIVOR_CLOSE_STALE;
	pg_atomic_write_u64(&record()->seq, 2);
	UT_ASSERT(!cluster_heap_prune_floor(epoch, &floor));
	live = NULL;
	UT_ASSERT(!cluster_heap_prune_floor(epoch, &floor));
}
UT_TEST(cr_freezes_new_attempt_and_refuses_old_publication)
{
	BufferTag tag = {0};
	for (int mode = 0; mode < 6; mode++) {
		ClusterCrBuildReason reason;
		char page[BLCKSZ], expected[BLCKSZ];
		reset();
		if (mode == 1)
			pg_atomic_write_u64(&record()->seq, 1);
		close_during_fetch = mode >= 2 && mode <= 4;
		refuse_first_enqueue = mode == 3;
		move_holder = mode == 4;
		change_epoch = mode == 5;
		memset(page, 0xa7, sizeof(page));
		memset(expected, mode == 0 ? 0x61 : 0xa7, sizeof(expected));
		UT_ASSERT_EQ(cluster_gcs_block_cr_fetch_and_wait_trace_impl(tag, 10, page, &reason),
					 mode == 0 ? CLUSTER_CR_BUILD_FULL : CLUSTER_CR_BUILD_RETRYABLE);
		UT_ASSERT_EQ(reason, mode == 0 ? CLUSTER_CR_BUILD_NONE :
					 mode == 5 ? CLUSTER_CR_BUILD_EPOCH_MISMATCH : CLUSTER_CR_BUILD_RF_DEFERRED);
		UT_ASSERT_EQ(fetches, mode != 1);
		UT_ASSERT_EQ(slots, mode != 1);
		UT_ASSERT_EQ(releases, slots);
		UT_ASSERT_EQ(done_calls, mode == 0 || mode == 2 || mode == 4);
		UT_ASSERT_EQ(leaves, 1);
		UT_ASSERT_EQ(memcmp(page, expected, BLCKSZ), 0);
	}
}
UT_TEST(remote_current_cannot_enter_ring_after_freeze)
{
	GcsBlockRequestPayload request = {0};
	reset();
	request.epoch = epoch;
	request.request_id = 1;
	request.requester_backend_id = MyBackendId;
	UT_ASSERT(gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(ring_locks, 1);
	test_ring.count = PGRAC_LMS_OUTBOUND_CAPACITY;
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(ring_locks, 2);
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(ring_locks, 2);
	reset();
	request.epoch = epoch - 1;
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(ring_locks, 0);
}

UT_TEST(first_data_admission_cannot_cross_contended_ring_lock)
{
	for (int path = 0; path < 3; path++) {
		GcsBlockForwardPayload forward = {0};
		GcsBlockRequestPayload request = {0};
		PcmAuthoritySnapshot authority = {0};
		ClusterCrBuildReason reason;
		BufferTag tag = {0};
		char page[BLCKSZ] = {0};
		bool denied = false;

		reset();
		forward.epoch = request.epoch = epoch;
		request.requester_backend_id = MyBackendId;
		forward.request_id = request.request_id = 1;
		hold_ring_until_waiter();
		if (path == 0) {
			UT_ASSERT(!gcs_block_stage_forward_wait_impl(1, &forward, &authority, &denied));
			UT_ASSERT(denied && authority_checks == 1);
		} else if (path == 1)
			UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
		else {
			UT_ASSERT_EQ(cluster_gcs_block_cr_fetch_and_wait_trace_impl(tag, 10, page, &reason),
						 CLUSTER_CR_BUILD_RETRYABLE);
			UT_ASSERT_EQ(reason, CLUSTER_CR_BUILD_RF_DEFERRED);
			UT_ASSERT_EQ(releases, 1);
		}
		/* A refusal before the ring would leave the publisher waiting. */
		UT_ASSERT(!contended);
		if (contended) {
			if (write(close_sync[0], "x", 1) != 1)
				abort();
			contended = false;
		}
		if (pthread_join(closer, NULL))
			abort();
		close(close_sync[0]);
		close(close_sync[1]);
		UT_ASSERT_EQ(record()->epoch, epoch);
		UT_ASSERT_EQ(record()->state, CLUSTER_SURVIVOR_CLOSE_CLOSING);
		UT_ASSERT_EQ(ring_locks, 1);
		UT_ASSERT_EQ(test_ring.head, 0);
		UT_ASSERT_EQ(test_ring.tail, 0);
		UT_ASSERT_EQ(test_ring.count, 0);
		UT_ASSERT_EQ(wakes, 0);
	}
}

UT_TEST(current_forward_authority_lookup_may_cross_close)
{
	GcsBlockForwardPayload forward = {0};
	PcmAuthoritySnapshot authority = {0};
	bool denied = false;

	reset();
	forward.epoch = epoch;
	UT_ASSERT(gcs_block_stage_forward_wait_impl(1, &forward, &authority, &denied));
	UT_ASSERT(!denied && test_ring.count == 1 && wakes == 1);
	reset();
	close_at_authority = true;
	UT_ASSERT(!gcs_block_stage_forward_wait_impl(1, &forward, &authority, &denied));
	UT_ASSERT(denied && authority_checks == 1);
	UT_ASSERT_EQ(test_ring.count, 0);
	UT_ASSERT_EQ(wakes, 0);
}

UT_TEST(admitted_target_retransmits_original_frame_and_finishes_done)
{
	BufferTag tag = { .dbOid = 42, .relNumber = 86, .blockNum = 12 };
	ClusterCrBuildReason reason;
	char page[BLCKSZ], before[BLCKSZ];

	reset();
	cluster_gcs_reply_timeout_ms = 0;
	close_during_fetch = lose_first_reply = true;
	memset(page, 0x3b, sizeof(page));
	memcpy(before, page, sizeof(page));
	UT_ASSERT_EQ(cluster_gcs_block_cr_fetch_and_wait_trace_impl(tag, 10, page, &reason),
				 CLUSTER_CR_BUILD_RETRYABLE);
	cluster_gcs_reply_timeout_ms = 1000;
	UT_ASSERT_EQ(reason, CLUSTER_CR_BUILD_RF_DEFERRED);
	UT_ASSERT_EQ(memcmp(before, page, sizeof(page)), 0);
	UT_ASSERT_EQ(slots, 1);
	UT_ASSERT_EQ(releases, 1);
	UT_ASSERT_EQ(test_ring.count, 3);
	UT_ASSERT_EQ(test_ring.ring[0].msg_type, PGRAC_IC_MSG_GCS_BLOCK_REQUEST);
	UT_ASSERT_EQ(memcmp(&test_ring.ring[0], &test_ring.ring[1], sizeof(test_ring.ring[0])), 0);
	UT_ASSERT_EQ(test_ring.ring[2].msg_type, PGRAC_IC_MSG_GCS_BLOCK_DONE);
	UT_ASSERT_EQ(done_calls, 1);
}
int main(void)
{
	UT_PLAN(7);
	UT_RUN(first_data_admission_cannot_cross_contended_ring_lock);
	UT_RUN(current_forward_authority_lookup_may_cross_close);
	UT_RUN(admitted_target_retransmits_original_frame_and_finishes_done);
	UT_RUN(remote_current_cannot_enter_ring_after_freeze);
	UT_RUN(physical_reference_requires_original_epoch_and_stable_idle_record);
	UT_RUN(hot_floor_cannot_cross_close_or_epoch);
	UT_RUN(cr_freezes_new_attempt_and_refuses_old_publication);
	UT_DONE();
	return ut_failed_count != 0;
}

/* Original HOT floor, CR publication and survivor close reader. The horizon
 * fold and transport are controlled leaves; the destination is a real page.
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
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

/* A single original requester slot and a synchronous fake DATA transport.
 * The wait loop, attempt identity, release ordering and publication are real. */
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
static void gcs_block_r4_send_done(const GcsBlockDonePayload *done, int32 master,
								   const ClusterSemanticAdmissionToken *token)
{
	UT_ASSERT(!slot.in_use && token->entered && done->epoch == token->formation_epoch);
	UT_ASSERT(done->request_id == slots && master == 1);
	done_calls++;
}
static void gcs_block_r4_wait_note(GcsR4CrWaitDiagnostic *d, const BufferTag *tag,
								  uint64 id, uint64 origin_epoch, int32 master, uint32 cause)
{ (void)d; (void)tag; (void)id; (void)origin_epoch; (void)master; (void)cause; }
static void gcs_block_r4_retry_backoff(void) {}
static uint32 gcs_block_compute_checksum(const char *bytes) { return (uint8)bytes[0]; }
bool LWLockAcquire(LWLock *lock, LWLockMode mode)
{ UT_ASSERT(lock == &block.lock.lock && mode == LW_SHARED); return true; }
void LWLockRelease(LWLock *lock) { UT_ASSERT(lock == &block.lock.lock); }
void ConditionVariablePrepareToSleep(ConditionVariable *cv) { UT_ASSERT(cv == &slot.reply_cv); }
bool ConditionVariableCancelSleep(void) { return true; }
bool ConditionVariableTimedSleep(ConditionVariable *cv, long timeout, uint32 wait)
{ (void)cv; (void)timeout; (void)wait; abort(); }
bool
cluster_grd_outbound_enqueue_backend_msg(uint8 type, uint32 master, const void *payload, uint16 len)
{
	const ClusterR4CrRequestPayload *request = payload;
	UT_ASSERT(type == PGRAC_IC_MSG_GCS_BLOCK_REQUEST && master == 1 && len == sizeof(*request));
	UT_ASSERT(slot.in_use && request->base.request_id == slots && request->base.epoch == epoch);
	fetches++;
	if (close_during_fetch)
		pg_atomic_write_u64(&record()->seq, 1);
	if (refuse_first_enqueue && fetches == 1)
		return false;
	slot.reply_received = true;
	slot.reply_header.request_id = request->base.request_id;
	slot.reply_header.epoch = request->base.epoch;
	slot.reply_header.requester_backend_id = MyBackendId;
	slot.reply_header.transition_id = request->base.transition_id;
	slot.reply_header.status = move_holder && fetches == 1
		? GCS_BLOCK_REPLY_R4_RETRYABLE_HOLDER_MOVED : GCS_BLOCK_REPLY_R4_CR_FULL;
	memset(slot.reply_block_data, 0x61, BLCKSZ);
	slot.reply_header.checksum = gcs_block_compute_checksum(slot.reply_block_data);
	if (change_epoch)
		epoch++;
	return true;
}

static bool ring_full;
static unsigned enqueues;
int cluster_lms_workers = 1;
int cluster_lms_shard_for_tag(const BufferTag *tag, int workers)
{ (void)tag; UT_ASSERT_EQ(workers, 1); return 0; }
ClusterLmsEnqueueResult
cluster_lms_outbound_try_enqueue(int worker, uint8 type, uint32 dest, const void *payload, uint16 len)
{
	UT_ASSERT(worker == 0 && type == PGRAC_IC_MSG_GCS_BLOCK_REQUEST && dest == 1);
	UT_ASSERT(payload && len == sizeof(GcsBlockRequestPayload));
	enqueues++;
	return ring_full ? CLUSTER_LMS_ENQUEUE_FULL : CLUSTER_LMS_ENQUEUE_ADMITTED;
}
bool cluster_lms_outbound_wait_capacity(int worker, uint64 expected_epoch)
{
	UT_ASSERT(worker == 0 && epoch == expected_epoch && ring_full);
	ring_full = false;
	pg_atomic_write_u64(&record()->seq, 1);
	return true;
}

#include "test_cluster_survivor_reference.inc"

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
	enqueues = 0;
	ring_full = false;
	UT_ASSERT(gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(enqueues, 1);
	ring_full = true;
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(enqueues, 2);
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(enqueues, 2);
	reset();
	request.epoch = epoch - 1;
	UT_ASSERT(!gcs_first_fill_enqueue(&request, 1));
	UT_ASSERT_EQ(enqueues, 2);
}
int main(void)
{
	UT_PLAN(4);
	UT_RUN(remote_current_cannot_enter_ring_after_freeze);
	UT_RUN(physical_reference_requires_original_epoch_and_stable_idle_record);
	UT_RUN(hot_floor_cannot_cross_close_or_epoch);
	UT_RUN(cr_freezes_new_attempt_and_refuses_old_publication);
	UT_DONE();
	return ut_failed_count != 0;
}

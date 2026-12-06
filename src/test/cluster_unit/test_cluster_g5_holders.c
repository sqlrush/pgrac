/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_holders.c
 *	  Test legacy local-master holder conflicts.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_holders.c
 *
 * NOTES
 *	  Legacy local-master holder conflicts. The caller, GRD, invalidate
 *	  sender, ACK validator and upgrade are production code. Peer
 *	  deliveries and OS time are scheduled at the transport and CV
 *	  boundaries.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "storage/condition_variable.h"
#include "utils/timestamp.h"

int g5_pcm_main(void);
void g5_fixture_prepare(ConditionVariable *);
void g5_fixture_broadcast(ConditionVariable *);
void g5_fixture_sleep(ConditionVariable *, uint32);
bool g5_fixture_timed_sleep(ConditionVariable *, long, uint32);
ConditionVariableWaitResult g5_fixture_with_check(ConditionVariable *, long, uint32,
												  bool (*)(void *), void *);
bool g5_fixture_cancel(void);
TimestampTz g5_fixture_timestamp(void);
uint64 g5_fixture_epoch(void);

#define main g5_pcm_main
#define cluster_gcs_block_local_x_upgrade_until g5_fixture_upgrade_until
#define cluster_gcs_block_local_x_upgrade g5_fixture_upgrade
#define ConditionVariablePrepareToSleep g5_fixture_prepare
#define ConditionVariableBroadcast g5_fixture_broadcast
#define ConditionVariableSleep g5_fixture_sleep
#define ConditionVariableTimedSleepWithCheck g5_fixture_with_check
#define ConditionVariableTimedSleep g5_fixture_timed_sleep
#define ConditionVariableCancelSleep g5_fixture_cancel
#define cluster_epoch_get_current g5_fixture_epoch
#define GetCurrentTimestamp g5_fixture_timestamp
#include "test_cluster_pcm_lock.c"
#undef GetCurrentTimestamp
#undef cluster_epoch_get_current
#undef ConditionVariableCancelSleep
#undef ConditionVariableTimedSleepWithCheck
#undef ConditionVariableTimedSleep
#undef ConditionVariableSleep
#undef ConditionVariableBroadcast
#undef ConditionVariablePrepareToSleep
#undef cluster_gcs_block_local_x_upgrade_until
#undef cluster_gcs_block_local_x_upgrade
#undef main

#include "cluster/cluster_gcs_block_dedup.h"
#include "cluster/cluster_gcs_reqid.h"
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_xnode_profile.h"

extern uint64 cluster_epoch_get_current(void);
extern bool cluster_gcs_block_local_x_upgrade(BufferTag tag);
extern bool cluster_gcs_block_local_x_upgrade_until(BufferTag tag, TimestampTz deadline,
													bool *expired);

static struct {
	pg_atomic_uint64 block_invalidate_ack_received_count, block_invalidate_broadcast_count;
	pg_atomic_uint64 block_invalidate_timeout_count, invalidate_send_not_admitted_count;
	pg_atomic_uint64 invalidate_busy_received_count, pi_durable_note_apply_count;
	pg_atomic_uint64 pi_watermark_advance_count, stale_reply_drop_count;
	pg_atomic_uint64 local_upgrade_request_seq, local_s_upgrade_grant_count;
	pg_atomic_uint64 invalidate_broadcast_request_id;
	pg_atomic_uint32 invalidate_broadcast_expected_bm, invalidate_broadcast_acked_bm;
	pg_atomic_uint32 invalidate_broadcast_busy;
	uint64 invalidate_broadcast_epoch;
	BufferTag invalidate_broadcast_tag;
	LWLockPadded invalidate_broadcast_lock;
	ConditionVariable invalidate_broadcast_cv;
} g5_slot;

static bool g5_send(uint8 type, uint32 dest, const void *frame, uint16 size);

int cluster_gcs_block_invalidate_ack_timeout_ms = 10;

/* The fixture selects one legacy channel at epoch 17. Only the ordinary
 * solicited and slotless ACK consumers and legacy outbound ring run here. */
#define ClusterGcsBlock (&g5_slot)
#define GetXLogInsertRecPtr() UINT64_C(123)
#define cluster_grd_outbound_enqueue_backend_msg g5_send
#define cluster_injection_should_skip(name) false
#define cluster_gcs_block_note_send_outcome(family, result) ((void)0)
#define cluster_xp_begin(scope, bucket) ((void)(scope))
#define cluster_xp_end(scope) ((void)(scope))
#define cluster_xp_abort(scope) ((void)(scope))
#define gcs_block_try_resource_x_frame(env, payload) false
#define cluster_ic_tier1_my_data_channel() 0
#define cluster_lms_shard_for_tag(tag, workers) 0
#define cluster_gcs_block_dedup_note_misroute() UT_ASSERT(false)
#define gcs_block_pending_s_carrier_current(env, tag, source, master, session) false
#define gcs_first_fill_master_cancel_ack(key) false
#define cluster_gcs_block_dedup_mark_done(worker, key, tag, transition) ((void)(key), false)
#define cluster_block_io_trace_pending_s(...) ((void)0)
#define gcs_block_pi_discard_master_apply(tag, scn) UT_ASSERT(false)
#define cluster_gcs_block_local_x_upgrade_until g5_original_local_x_upgrade_until
bool g5_original_local_x_upgrade_until(BufferTag tag, TimestampTz deadline, bool *expired);
#define cluster_gcs_block_local_x_upgrade g5_original_local_x_upgrade
bool g5_original_local_x_upgrade(BufferTag tag);
#include "test_cluster_g5_holder_protocol.inc"
#undef cluster_gcs_block_local_x_upgrade_until
#undef cluster_gcs_block_local_x_upgrade
#undef ClusterGcsBlock

typedef enum G5Entry { G5_TAG_X, G5_TAG_S, G5_BUFFER_X, G5_UPGRADE } G5Entry;

typedef enum G5Event {
	G5_NO_EVENTS,
	G5_REVOKE_S,
	G5_RELEASE_S,
	G5_DOWNGRADE_X,
	G5_SHARED_DENIED
} G5Event;

static uint64 g5_epoch = 17;

static struct {
	G5Entry entry;
	G5Event event;
	BufferTag tag;
	BufferDesc buffer;
	struct StopPcmEntryLayout *directory;
	ConditionVariable *registered;
	bool signaled;
	unsigned sleeps, delivered, sent, timer_wakes, notified_wakes, plain_sleeps;
	bool wrong_receipt, inject_during_registration, registered_delivery, busy_first_ack;
	bool epoch_latch_on_wait, occupied_on_entry, previous_mark_cleared;
	bool crossed_deadline, returned, granted, retry;
	bool foreign_pending, keep_holders, cleared, sibling_upgrade, cancel_after_sibling,
		sibling_downgrade, peer_membership_aba, statement_fired;
	uint64 first_us, last_us, deadline_us;
	GcsBlockInvalidatePayload first_wire[3];
	GcsBlockInvalidatePayload current_wire[3];
} g5;

static void
g5_start(G5Entry entry, G5Event event, unsigned block, bool local_s, int last_ms)
{
	g5_epoch = 17;
	reset_fake_pcm_runtime(4);
	memset(&g5_slot, 0, sizeof(g5_slot));
	memset(&g5, 0, sizeof(g5));
	cluster_gcs_block_local_cache = true;
	fake_cssd_dead_node = -1;
	fake_block_phase = GCS_BLOCK_NORMAL;
	fake_pcm_clock_us = 100000;
	fixture_statement_deadline = 0;
	MyBackendType = B_BACKEND;
	cluster_gcs_reply_timeout_ms = 40;
	cluster_gcs_block_invalidate_ack_timeout_ms = 10;
	g5.entry = entry;
	g5.event = event;
	g5.tag = make_tag(block);
	g5.buffer.tag = g5.tag;
	g5.first_us = fake_pcm_clock_us + 2000;
	g5.last_us = fake_pcm_clock_us + 1000 * last_ms;
	/* These legacy signatures take no deadline. Observe the caller's fixed
	 * external budget across all GCS response periods and all resamples. */
	g5.deadline_us = fake_pcm_clock_us + cluster_gcs_reply_timeout_ms * 1000;
	cluster_shared_config = event == G5_SHARED_DENIED;
	if (local_s)
		cluster_pcm_lock_acquire(g5.tag, PCM_LOCK_MODE_S);
	if (event == G5_DOWNGRADE_X)
		UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_X, 1));
	else {
		UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 1));
		UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 2));
	}
	g5.directory = hash_search((HTAB *)&fake_pcm_htab_token, &g5.tag, HASH_FIND, NULL);
	UT_ASSERT_NOT_NULL(g5.directory);
}

uint64
cluster_epoch_get_current(void)
{
	return g5_epoch;
}

TimestampTz
GetCurrentTimestamp(void)
{
	return (TimestampTz)fake_pcm_clock_us;
}

static bool
g5_send(uint8 type, uint32 dest, const void *frame, uint16 size)
{
	const GcsBlockInvalidatePayload *inv = frame;

	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(type, PGRAC_IC_MSG_GCS_BLOCK_INVALIDATE);
	UT_ASSERT_EQ(size, sizeof(*inv));
	if (dest == 3 && g5.sibling_upgrade)
		return false; /* This third transport admission fails after both original sends. */
	if (dest < 1 || dest > 2 || size != sizeof(*inv)) {
		UT_ASSERT(false);
		return false;
	}
	UT_ASSERT_EQ(inv->master_node, 0);
	UT_ASSERT_EQ(inv->epoch, cluster_epoch_get_current());
	UT_ASSERT_EQ(inv->checksum, gcs_block_compute_invalidate_checksum(inv));
	UT_ASSERT(BufferTagsEqual(&inv->tag, &g5.tag));
	UT_ASSERT_EQ(pg_atomic_read_u64(&g5_slot.invalidate_broadcast_request_id), inv->request_id);
	UT_ASSERT_EQ(cluster_pcm_lock_query_pending_x_requester(g5.tag), 0);
	if (!g5.first_wire[dest].request_id)
		g5.first_wire[dest] = *inv;
	g5.current_wire[dest] = *inv;
	g5.sent++;
	if (g5.occupied_on_entry && dest == 2)
		g5.first_us = g5.last_us = fake_pcm_clock_us;
	return true;
}

static void
g5_ack(const GcsBlockInvalidatePayload *inv, unsigned peer, int status)
{
	GcsBlockInvalidateAckPayload ack = { 0 };
	ClusterICEnvelope env = { 0 };

	UT_ASSERT_NE(inv->request_id, 0);
	ack.tag = inv->tag;
	ack.epoch = inv->epoch;
	ack.sender_node = peer;
	ack.request_id = inv->request_id;
	ack.ack_status = status;
	ack.checksum = gcs_block_compute_invalidate_ack_checksum(&ack);
	env.epoch = ack.epoch;
	env.source_node_id = peer;
	env.dest_node_id = 0;
	env.payload_length = sizeof(ack);
	cluster_gcs_handle_block_invalidate_ack_envelope(&env, &ack);
}

static void
g5_deliver(void)
{
	unsigned peer = g5.delivered + 1;
	PcmAuthoritySnapshot current;

	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &current));
	if (g5.occupied_on_entry && !g5.previous_mark_cleared) {
		UT_ASSERT_EQ(current.pending_x_requester_node, 3);
		UT_ASSERT_EQ(g5.sent, 0);
		UT_ASSERT(cluster_pcm_lock_clear_pending_x_if(g5.tag, 3));
		g5.previous_mark_cleared = true;
		return;
	}
	if (g5.busy_first_ack) {
		UT_ASSERT_EQ(g5.delivered, 0);
		g5_ack(&g5.first_wire[1], 1, GCS_BLOCK_INVALIDATE_ACK_STATUS_RETRYABLE_BUSY);
		g5.delivered++;
		return;
	}
	if (g5.foreign_pending
		&& (g5.keep_holders || g5.delivered == (g5.event == G5_DOWNGRADE_X ? 1 : 2))) {
		UT_ASSERT_EQ(current.pending_x_requester_node, 3);
		UT_ASSERT_EQ(current.pending_x_since_lsn, 123);
		UT_ASSERT(!cluster_pcm_lock_clear_pending_x_if(g5.tag, 2));
		UT_ASSERT(cluster_pcm_lock_clear_pending_x_if(g5.tag, 3));
		g5.cleared = true;
		return;
	}
	if (g5.event == G5_DOWNGRADE_X) {
		UT_ASSERT_EQ(current.state, PCM_STATE_X);
		UT_ASSERT_EQ(current.x_holder_node, 1);
		UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_X_TO_S_DOWNGRADE, 1));
	} else {
		UT_ASSERT_EQ(current.state, PCM_STATE_S);
		UT_ASSERT((current.s_holders_bitmap & (1U << peer)) != 0);
		if (g5.event == G5_RELEASE_S) {
			/* The remote cache owner evicts its own residency. No local
			 * S may be manufactured while another peer still holds it. */
			UT_ASSERT_EQ(current.s_holders_bitmap & 1U, 0);
			UT_ASSERT(
				cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_S_TO_N_RELEASE, peer));
		} else {
			if (peer == 1) {
				if (!g5.sibling_upgrade)
					UT_ASSERT_EQ(current.pending_x_requester_node, 0);
				UT_ASSERT((current.s_holders_bitmap & 1U) != 0);
			}
			UT_ASSERT_NE(g5.first_wire[peer].request_id, 0);
			if (g5.first_wire[peer].request_id) {
				if (peer == 2 && g5.wrong_receipt) {
					GcsBlockInvalidatePayload obsolete = g5.first_wire[peer];

					obsolete.request_id ^= UINT64_C(256);
					g5_ack(&obsolete, peer, GCS_BLOCK_INVALIDATE_ACK_STATUS_RETRYABLE_BUSY);
					g5_ack(&g5.first_wire[1], 1, 0); /* repeat the partial ACK */
					UT_ASSERT_EQ(pg_atomic_read_u32(&g5_slot.invalidate_broadcast_busy), 0);
					UT_ASSERT_EQ(pg_atomic_read_u32(&g5_slot.invalidate_broadcast_acked_bm), 2);
					UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_S);
					UT_ASSERT(!g5.signaled);
				}
				g5_ack(&g5.first_wire[peer], peer, 0);
				/* If a second invalidate was sent, the holder now reports
				 * NOT_RESIDENT against that second identity. */
				if (g5.current_wire[peer].request_id != g5.first_wire[peer].request_id)
					g5_ack(&g5.current_wire[peer], peer, 2);
			}
		}
		UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag) & (1U << peer), 0);
		if (peer == 1) {
			UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_S);
			UT_ASSERT((cluster_pcm_lock_query_s_holders_bitmap(g5.tag) & 4U) != 0);
		}
	}
	g5.delivered++;
}

/* The third outbound ring refused admission after two genuine sends. The
 * two original ACKs and the third owner's independent release reach the
 * directory before the consumer resumes and observes a sibling's grant. */
static bool
g5_complete_sibling(BufferTag tag, bool result)
{
	if (!result && g5.sibling_upgrade) {
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT_EQ(g5.delivered, 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&g5_slot.invalidate_broadcast_request_id), 0);
		UT_ASSERT_EQ(cluster_pcm_lock_query_pending_x_requester(tag), -1);
		if (g5.peer_membership_aba) {
			/* The production death sweep clears the two remote S bits without
			 * a directory transition. Both members are live again before the
			 * owner resumes, in the same protocol epoch. */
			for (int peer = 1; peer <= 2; peer++) {
				fixture_cssd_dead_generation++;
				fake_cssd_dead_node = peer;
				UT_ASSERT_EQ(cluster_pcm_lock_cleanup_on_node_dead(peer), 1);
				fake_cssd_dead_node = -1;
				fixture_cssd_dead_generation++;
			}
		} else {
			fake_pcm_clock_us = g5.first_us;
			g5_deliver();
			fake_pcm_clock_us = g5.last_us;
			g5_deliver();
		}
		UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(tag, PCM_TRANS_S_TO_N_RELEASE, 3));
		g5.sibling_upgrade = false;
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
		if (g5.sibling_downgrade) {
			cluster_pcm_lock_downgrade(tag, PCM_LOCK_MODE_S, true);
			cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_S);
		}
		if (g5.cancel_after_sibling)
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED), errmsg("test caller cancelled")));
	}
	return result;
}

bool
cluster_gcs_block_local_x_upgrade(BufferTag tag)
{
	return g5_complete_sibling(tag, g5_original_local_x_upgrade(tag));
}

bool
cluster_gcs_block_local_x_upgrade_until(BufferTag tag, TimestampTz deadline, bool *expired)
{
#ifdef TEST_G5_HAS_UPGRADE_UNTIL
	return g5_complete_sibling(tag, g5_original_local_x_upgrade_until(tag, deadline, expired));
#else
	if (expired != NULL)
		*expired = false;
	return cluster_gcs_block_local_x_upgrade(tag);
#endif
}

static uint64
g5_next_event(void)
{
	if (g5.occupied_on_entry && !g5.previous_mark_cleared)
		return 100000;
	if (g5.occupied_on_entry && g5.sent == 0)
		return UINT64_MAX;
	if (g5.busy_first_ack && g5.delivered > 0)
		return UINT64_MAX;
	if (g5.foreign_pending) {
		if (g5.cleared)
			return UINT64_MAX;
		if (g5.keep_holders)
			return g5.first_us;
		if (g5.delivered == (g5.event == G5_DOWNGRADE_X ? 1 : 2))
			return g5.last_us + 1000;
	}
	if (g5.event == G5_DOWNGRADE_X)
		return g5.delivered == 0 ? g5.last_us : UINT64_MAX;
	if (g5.event == G5_RELEASE_S || g5.event == G5_REVOKE_S)
		return g5.delivered == 0 ? g5.first_us : g5.delivered == 1 ? g5.last_us : UINT64_MAX;
	return UINT64_MAX;
}

static void
g5_advance(uint64 until, bool allow_wakeup)
{
	while (!allow_wakeup || !g5.signaled) {
		uint64 next = g5_next_event();

		if (fixture_statement_deadline > 0 && (uint64)fixture_statement_deadline <= until
			&& (uint64)fixture_statement_deadline <= next) {
			fake_pcm_clock_us = fixture_statement_deadline;
			fixture_statement_deadline = 0;
			g5.statement_fired = true;
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED),
							errmsg("canceling statement due to statement timeout")));
		}
		if (next > until || next >= g5.deadline_us) {
			if (until >= g5.deadline_us) {
				fake_pcm_clock_us = g5.deadline_us;
				g5.crossed_deadline = true;
				ereport(ERROR,
						(errcode(ERRCODE_QUERY_CANCELED), errmsg("test caller deadline reached")));
			}
			fake_pcm_clock_us = until;
			return;
		}
		UT_ASSERT(next >= fake_pcm_clock_us);
		fake_pcm_clock_us = next;
		g5_deliver();
	}
}

void
pg_usleep(long usec)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(usec > 0);
	g5.plain_sleeps++;
	g5_advance(fake_pcm_clock_us + usec, false);
}

void
ConditionVariablePrepareToSleep(ConditionVariable *cv)
{
	g5.registered = cv;
	g5.signaled = false;
	g5_fixture_prepare(cv);
	if (g5.inject_during_registration && g5.sent == 2 && cv == &g5_slot.invalidate_broadcast_cv) {
		g5.inject_during_registration = false;
		g5.registered_delivery = true;
		g5_deliver();
		g5_deliver();
	}
}

bool
ConditionVariableCancelSleep(void)
{
	g5.registered = NULL;
	g5.signaled = false;
	return g5_fixture_cancel();
}

void
ConditionVariableBroadcast(ConditionVariable *cv)
{
	if (g5.registered == cv)
		g5.signaled = true;
	g5_fixture_broadcast(cv);
}

static void
g5_deliver_epoch_latch(void)
{
	if (g5.epoch_latch_on_wait) {
		/* The backend sees its latch set after publishing the wait event.
		 * Neither the ACK collector nor the directory CV was broadcast. */
		g5.epoch_latch_on_wait = false;
		g5_epoch++;
		g5.event = G5_NO_EVENTS;
	}
}

static bool
g5_sleep(ConditionVariable *cv, uint64 until, uint32 event)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(cv == g5.registered);
	if (cv == &g5_slot.invalidate_broadcast_cv) {
		UT_ASSERT_EQ(event, WAIT_EVENT_GCS_BLOCK_INVALIDATE_ACK_WAIT);
		UT_ASSERT_NE(pg_atomic_read_u64(&g5_slot.invalidate_broadcast_request_id), 0);
	} else {
		UT_ASSERT(cv == &g5.directory->wait_cv);
		UT_ASSERT(pg_atomic_read_u32(&g5.directory->wait_refcount) > 0);
	}
	g5.sleeps++;
	g5_deliver_epoch_latch();
	g5_advance(until, true);
	if (g5.signaled) {
		g5.notified_wakes++;
		g5.signaled = false;
		return false;
	}
	g5.timer_wakes++;
	return true;
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT(timeout > 0);
	if (fixture_statement_deadline > 0 && cv == &g5.directory->wait_cv)
		UT_ASSERT(fake_pcm_clock_us + (uint64)timeout * 1000
				  < (uint64)fixture_statement_deadline + 1000);
	return g5_sleep(cv, fake_pcm_clock_us + (uint64)timeout * 1000, event);
}

void
ConditionVariableSleep(ConditionVariable *cv, uint32 event)
{
	(void)g5_sleep(cv, g5.deadline_us, event);
}

ConditionVariableWaitResult
ConditionVariableTimedSleepWithCheck(ConditionVariable *cv, long timeout, uint32 event,
									 bool (*stop_wait)(void *), void *arg)
{
	bool timed_out;

	g5_deliver_epoch_latch();
	if (stop_wait && stop_wait(arg))
		return CV_WAIT_STOPPED;
	timed_out = g5_sleep(
		cv, timeout < 0 ? g5.deadline_us : fake_pcm_clock_us + (uint64)timeout * 1000, event);
	if (stop_wait && stop_wait(arg))
		return CV_WAIT_STOPPED;
	return timed_out ? CV_WAIT_TIMED_OUT : CV_WAIT_SIGNALED;
}

static void
g5_call(void)
{
	fake_error_use_pg_exception_stack = true;
	PG_TRY();
	{
		switch (g5.entry) {
		case G5_TAG_X:
			cluster_pcm_lock_acquire(g5.tag, PCM_LOCK_MODE_X);
			break;
		case G5_TAG_S:
			cluster_pcm_lock_acquire(g5.tag, PCM_LOCK_MODE_S);
			break;
		case G5_UPGRADE:
			cluster_pcm_lock_upgrade(g5.tag);
			break;
		case G5_BUFFER_X:
			g5.granted = cluster_pcm_lock_acquire_buffer(&g5.buffer, PCM_LOCK_MODE_X, &g5.retry);
			break;
		}
		g5.returned = true;
	}
	PG_CATCH();
	{
		printf("# holder cell block=%u sqlstate=%d elapsed_us=%llu delivered=%u sent=%u\n",
			   g5.tag.blockNum, fake_last_sqlerrcode,
			   (unsigned long long)(fake_pcm_clock_us - 100000), g5.delivered, g5.sent);
	}
	PG_END_TRY();
	fake_error_use_pg_exception_stack = false;
	UT_ASSERT(!g5.crossed_deadline && fake_pcm_clock_us < g5.deadline_us);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_NULL(g5.registered);
	UT_ASSERT_EQ(pg_atomic_read_u64(&g5_slot.invalidate_broadcast_request_id), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&g5.directory->wait_refcount), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&g5.directory->pin_count), 0);
}

static void
g5_expect_grant(PcmState state, uint32 holders)
{
	PcmAuthoritySnapshot current;

	UT_ASSERT(g5.returned);
	if (g5.entry == G5_BUFFER_X)
		UT_ASSERT(g5.granted && !g5.retry);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &current));
	UT_ASSERT_EQ(current.state, state);
	UT_ASSERT_EQ(current.x_holder_node, state == PCM_STATE_X ? 0 : -1);
	UT_ASSERT_EQ(current.s_holders_bitmap, holders);
	UT_ASSERT_EQ(current.pending_x_requester_node, -1);
}

static void
g5_revocation(G5Entry entry, unsigned block, int last_ms)
{
	g5_start(entry, G5_REVOKE_S, block, entry != G5_BUFFER_X, last_ms);
	g5_call();
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT(g5.sleeps > 0);
	UT_ASSERT_NE(g5.first_wire[1].request_id, 0);
	UT_ASSERT_EQ(g5.first_wire[1].request_id, g5.first_wire[2].request_id);
	if (g5.returned || entry == G5_BUFFER_X)
		UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
	if (!g5.returned && entry == G5_BUFFER_X)
		UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag) & 1U, 0);
	g5_expect_grant(PCM_STATE_X, 0);
}

UT_TEST(p9143_tag_x_late_last_ack)
{
	g5_revocation(G5_TAG_X, 9143, 12);
}
UT_TEST(p9143_tag_x_on_time_acks)
{
	g5_revocation(G5_TAG_X, 9143, 4);
}

UT_TEST(p9165_nonresident_x_after_remote_releases)
{
	g5_start(G5_TAG_X, G5_RELEASE_S, 9165, false, 8);
	g5_call();
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT(g5.sleeps > 0);
	g5_expect_grant(PCM_STATE_X, 0);
}

UT_TEST(p9165_shared_tag_cannot_grant_x)
{
	PcmAuthoritySnapshot before, after;
	g5_start(G5_TAG_X, G5_SHARED_DENIED, 9165, false, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &before));
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT_EQ(g5.sent, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &after));
	UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
}

UT_TEST(p9174_tag_s_after_remote_x_downgrade)
{
	g5_start(G5_TAG_S, G5_DOWNGRADE_X, 9174, false, 5);
	g5_call();
	UT_ASSERT_EQ(g5.delivered, 1);
	UT_ASSERT(g5.sleeps > 0);
	g5_expect_grant(PCM_STATE_S, 3);
}

UT_TEST(p9174_tag_s_compatible_remote_s)
{
	g5_start(G5_TAG_S, G5_NO_EVENTS, 9174, false, 0);
	g5_call();
	UT_ASSERT_EQ(g5.sleeps, 0);
	UT_ASSERT_EQ(g5.sent, 0);
	g5_expect_grant(PCM_STATE_S, 7);
}

UT_TEST(p9603_buffer_x_late_last_ack)
{
	g5_revocation(G5_BUFFER_X, 9603, 12);
}
UT_TEST(p9603_buffer_x_on_time_acks)
{
	g5_revocation(G5_BUFFER_X, 9603, 4);
}
UT_TEST(p10200_upgrade_revokes_both_peers)
{
	g5_revocation(G5_UPGRADE, 10200, 4);
}

UT_TEST(p10200_upgrade_rejects_missing_local_s)
{
	PcmAuthoritySnapshot before, after;
	g5_start(G5_UPGRADE, G5_NO_EVENTS, 10200, false, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &before));
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(g5.sent, 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &after));
	UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
}

/* The foreign GCS dispatcher has armed the real entry mark. Only the
 * matching producer can clear that mark. A holder release may precede it;
 * clearing the mark alone neither supplies an image nor grants local X. */
static void
g5_foreign_request(G5Entry entry, bool keep_holders)
{
	bool writer = entry == G5_TAG_X;
	g5_start(entry, writer ? G5_RELEASE_S : G5_DOWNGRADE_X, writer ? 9165 : 9174, false, 8);
	g5.foreign_pending = true;
	g5.keep_holders = keep_holders;
	if (keep_holders)
		fixture_statement_deadline = fake_pcm_clock_us + 6000;
	UT_ASSERT_EQ(cluster_pcm_lock_set_pending_x(g5.tag, 3, 123), PCM_PENDING_X_RESERVE_OK);
	g5_call();
	UT_ASSERT(g5.cleared && g5.sleeps > 0);
	UT_ASSERT_EQ(g5.sent, 0);
	if (!keep_holders) {
		UT_ASSERT_EQ(g5.delivered, writer ? 2 : 1);
		g5_expect_grant(writer ? PCM_STATE_X : PCM_STATE_S, writer ? 0 : 3);
	} else {
		PcmAuthoritySnapshot current;
		UT_ASSERT(!g5.returned && g5.statement_fired);
		UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(g5.tag, &current));
		UT_ASSERT_EQ(current.pending_x_requester_node, -1);
		UT_ASSERT_EQ(current.state, writer ? PCM_STATE_S : PCM_STATE_X);
		UT_ASSERT_EQ(current.x_holder_node, writer ? -1 : 1);
		UT_ASSERT_EQ(current.s_holders_bitmap, writer ? 6 : 0);
	}
}

UT_TEST(p9165_foreign_request_releases_then_clears)
{
	g5_foreign_request(G5_TAG_X, false);
}
UT_TEST(p9165_foreign_clear_without_s_release)
{
	g5_foreign_request(G5_TAG_X, true);
}
UT_TEST(p9174_foreign_request_downgrades_then_clears)
{
	g5_foreign_request(G5_TAG_S, false);
}
UT_TEST(p9174_foreign_clear_without_x_downgrade)
{
	g5_foreign_request(G5_TAG_S, true);
}

static void
g5_completed_local_x(G5Entry entry, unsigned block)
{
	g5_start(entry, G5_REVOKE_S, block, entry == G5_TAG_X, 12);
	g5.sibling_upgrade = true;
	UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 3));
	g5_call();
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(cluster_pcm_get_trans_s_to_x_upgrade_count(), 1);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
	g5_expect_grant(PCM_STATE_X, 0);
}

UT_TEST(p9143_reobserves_completed_local_x)
{
	g5_completed_local_x(G5_TAG_X, 9143);
}
UT_TEST(p9603_reobserves_completed_local_x)
{
	g5_completed_local_x(G5_BUFFER_X, 9603);
}

UT_TEST(p9165_statement_deadline_last_s_releases)
{
	g5_start(G5_TAG_X, G5_RELEASE_S, 9165, false, 8);
	fixture_statement_deadline = fake_pcm_clock_us + 20000;
	g5_call();
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(g5.sent, 0);
	g5_expect_grant(PCM_STATE_X, 0);
}

UT_TEST(p9174_statement_deadline_remote_x_downgrades)
{
	g5_start(G5_TAG_S, G5_DOWNGRADE_X, 9174, false, 8);
	fixture_statement_deadline = fake_pcm_clock_us + 20000;
	g5_call();
	UT_ASSERT_EQ(g5.delivered, 1);
	UT_ASSERT_EQ(g5.sent, 0);
	g5_expect_grant(PCM_STATE_S, 3);
}

UT_TEST(p9165_statement_expires_before_last_release)
{
	g5_start(G5_TAG_X, G5_RELEASE_S, 9165, false, 8);
	fixture_statement_deadline = fake_pcm_clock_us + 6000;
	g5_call();
	UT_ASSERT(!g5.returned && g5.statement_fired);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(fake_pcm_clock_us, 106000);
	UT_ASSERT_EQ(g5.delivered, 1);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 4);
}

UT_TEST(p9174_statement_expires_with_remote_x_unchanged)
{
	g5_start(G5_TAG_S, G5_DOWNGRADE_X, 9174, false, 8);
	fixture_statement_deadline = fake_pcm_clock_us + 6000;
	g5_call();
	UT_ASSERT(!g5.returned && g5.statement_fired);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(fake_pcm_clock_us, 106000);
	UT_ASSERT_EQ(g5.delivered, 0);
	UT_ASSERT_EQ(cluster_pcm_master_holder_node_by_tag(g5.tag), 1);
}

UT_TEST(p9603_cancel_keeps_completed_sibling_x)
{
	g5_start(G5_BUFFER_X, G5_REVOKE_S, 9603, false, 12);
	g5.sibling_upgrade = true;
	UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 3));
	g5.cancel_after_sibling = true;
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(cluster_pcm_get_trans_s_to_x_upgrade_count(), 1);
	UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_X);
	UT_ASSERT_EQ(cluster_pcm_master_holder_node_by_tag(g5.tag), 0);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
}

UT_TEST(p9603_buffer_expiry_refunds_temporary_s)
{
	g5_start(G5_BUFFER_X, G5_REVOKE_S, 9603, false, 50);
	/* Keep the external test watchdog later than the production 40ms budget. */
	g5.deadline_us += 10000;
	g5_call();
	UT_ASSERT(g5.returned && !g5.granted && g5.retry);
	UT_ASSERT_EQ(fake_pcm_clock_us, 140000);
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.delivered, 1);
	UT_ASSERT_EQ(g5.first_wire[1].request_id, g5.first_wire[2].request_id);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 4);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
}

UT_TEST(p9143_original_ack_with_sql_configurable_intervals)
{
	g5_start(G5_TAG_X, G5_REVOKE_S, 9143, true, 120);
	cluster_gcs_reply_timeout_ms = 400;
	cluster_gcs_block_invalidate_ack_timeout_ms = 100;
	g5.deadline_us = fake_pcm_clock_us + 400000;
	g5.first_us = fake_pcm_clock_us + 20000;
	g5_call();
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(fake_pcm_clock_us, 220000);
	UT_ASSERT_EQ(g5.first_wire[1].request_id, g5.first_wire[2].request_id);
	g5_expect_grant(PCM_STATE_X, 0);
}

UT_TEST(p9165_last_s_release_does_not_supply_watermarked_image)
{
	g5_start(G5_TAG_X, G5_RELEASE_S, 9165, false, 8);
	cluster_pcm_lock_pi_watermark_scn_advance(g5.tag, 17, CLUSTER_PCM_WM_SRC_REDECLARE, 1, 0,
											  cluster_epoch_get_current());
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(g5.sent, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_N);
	UT_ASSERT_EQ(cluster_pcm_lock_pi_watermark_scn_query(g5.tag), 17);
}

UT_TEST(p9603_cancel_keeps_reacquired_successor_s)
{
	g5_start(G5_BUFFER_X, G5_REVOKE_S, 9603, false, 12);
	g5.sibling_upgrade = g5.sibling_downgrade = g5.cancel_after_sibling = true;
	UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 3));
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_S);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 1);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 1);
}

UT_TEST(p9603_same_epoch_dead_then_live_keeps_successor_s)
{
	g5_start(G5_BUFFER_X, G5_REVOKE_S, 9603, false, 12);
	g5.sibling_upgrade = g5.sibling_downgrade = g5.cancel_after_sibling = true;
	g5.peer_membership_aba = true;
	UT_ASSERT(cluster_pcm_lock_apply_gcs_transition(g5.tag, PCM_TRANS_N_TO_S, 3));
	g5_call();
	UT_ASSERT(!g5.returned);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(cluster_cssd_get_peer_state(1), CLUSTER_CSSD_PEER_ALIVE);
	UT_ASSERT_EQ(cluster_cssd_get_peer_state(2), CLUSTER_CSSD_PEER_ALIVE);
	UT_ASSERT_EQ(fixture_cssd_dead_generation, 4);
	UT_ASSERT_EQ(cluster_pcm_lock_query(g5.tag), PCM_LOCK_MODE_S);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 1);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 1);
}

/* The clock only moves to a scheduled producer or the caller deadline.
 * Intermediate ACK periods, partial/duplicate ACK wakes or extra sleeps
 * are visible even when the final directory contents would be identical. */
static void
g5_only_final_ack_wakes(G5Entry entry, unsigned block)
{
	g5_start(entry, G5_REVOKE_S, block, entry != G5_BUFFER_X, 27);
	g5.wrong_receipt = true;
	g5_call();
	g5_expect_grant(PCM_STATE_X, 0);
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(g5.sleeps, 1);
	UT_ASSERT_EQ(g5.notified_wakes, 1);
	UT_ASSERT_EQ(g5.timer_wakes, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, g5.last_us);
}

UT_TEST(p9143_only_final_ack_wakes)
{
	g5_only_final_ack_wakes(G5_TAG_X, 9143);
}
UT_TEST(p9603_only_final_ack_wakes)
{
	g5_only_final_ack_wakes(G5_BUFFER_X, 9603);
}
UT_TEST(p10200_only_final_ack_wakes)
{
	g5_only_final_ack_wakes(G5_UPGRADE, 10200);
}

UT_TEST(p9143_ack_at_registration_needs_no_second_notification)
{
	g5_start(G5_TAG_X, G5_REVOKE_S, 9143, true, 0);
	g5.inject_during_registration = true;
	g5_call();
	g5_expect_grant(PCM_STATE_X, 0);
	UT_ASSERT(g5.registered_delivery);
	UT_ASSERT_EQ(g5.delivered, 2);
	UT_ASSERT_EQ(g5.sleeps, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
}

static void
g5_only_holder_completion_wakes(G5Entry entry, G5Event event, unsigned block)
{
	g5_start(entry, event, block, false, 0);
	g5.first_us = g5.last_us = fake_pcm_clock_us;
	g5_call();
	g5_expect_grant(entry == G5_TAG_X ? PCM_STATE_X : PCM_STATE_S, entry == G5_TAG_X ? 0 : 3);
	UT_ASSERT_EQ(g5.sent, 0);
	UT_ASSERT_EQ(g5.sleeps, 1);
	UT_ASSERT_EQ(g5.notified_wakes, 1);
	UT_ASSERT_EQ(g5.timer_wakes, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
}

UT_TEST(p9165_last_release_wakes_in_one_dispatch)
{
	g5_only_holder_completion_wakes(G5_TAG_X, G5_RELEASE_S, 9165);
}
UT_TEST(p9174_downgrade_wakes_in_one_dispatch)
{
	g5_only_holder_completion_wakes(G5_TAG_S, G5_DOWNGRADE_X, 9174);
}

UT_TEST(p9603_busy_returns_temporary_s_without_backoff)
{
	g5_start(G5_BUFFER_X, G5_REVOKE_S, 9603, false, 27);
	g5.busy_first_ack = true;
	g5.deadline_us += 10000;
	g5_call();
	UT_ASSERT(g5.returned && !g5.granted && g5.retry);
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.delivered, 1);
	UT_ASSERT_EQ(fake_pcm_clock_us, g5.first_us);
	UT_ASSERT_EQ(g5.timer_wakes, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 6);
}

UT_TEST(p9143_last_ack_wakes_in_fractional_remaining_budget)
{
	g5_start(G5_TAG_X, G5_REVOKE_S, 9143, true, 0);
	fixture_statement_deadline = fake_pcm_clock_us + 800;
	g5.first_us = fake_pcm_clock_us + 300;
	g5.last_us = fake_pcm_clock_us + 700;
	g5_call();
	g5_expect_grant(PCM_STATE_X, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100700);
	UT_ASSERT_EQ(g5.sleeps, 1);
	UT_ASSERT_EQ(g5.timer_wakes, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
}

UT_TEST(p9143_epoch_latch_unwinds_original_ack_wait)
{
	g5_start(G5_TAG_X, G5_REVOKE_S, 9143, true, 27);
	g5.deadline_us += 10000;
	g5.epoch_latch_on_wait = true;
	g5_call();
	UT_ASSERT(!g5.returned && !g5.epoch_latch_on_wait);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
	UT_ASSERT_EQ(g5.delivered, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 7);
}

UT_TEST(p9174_epoch_latch_rechecks_before_holder_parks)
{
	g5_start(G5_TAG_S, G5_DOWNGRADE_X, 9174, false, 8);
	g5.deadline_us += 10000;
	g5.epoch_latch_on_wait = true;
	g5_call();
	UT_ASSERT(!g5.returned && !g5.epoch_latch_on_wait);
	UT_ASSERT_EQ(fake_last_sqlerrcode, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
	UT_ASSERT_EQ(g5.delivered, 0);
	UT_ASSERT_EQ(cluster_pcm_master_holder_node_by_tag(g5.tag), 1);
}

UT_TEST(p10200_prior_local_barrier_clears_without_backoff)
{
	g5_start(G5_UPGRADE, G5_REVOKE_S, 10200, true, 0);
	g5.occupied_on_entry = true;
	UT_ASSERT_EQ(cluster_pcm_lock_set_pending_x(g5.tag, 3, 123), PCM_PENDING_X_RESERVE_OK);
	g5_call();
	g5_expect_grant(PCM_STATE_X, 0);
	UT_ASSERT(g5.previous_mark_cleared);
	UT_ASSERT_EQ(g5.sent, 2);
	UT_ASSERT_EQ(g5.sleeps, 2); /* original marker, then original full ACK */
	UT_ASSERT_EQ(g5.notified_wakes, 2);
	UT_ASSERT_EQ(g5.timer_wakes, 0);
	UT_ASSERT_EQ(g5.plain_sleeps, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
}

UT_TEST(p9603_occupied_barrier_returns_before_s_bootstrap)
{
	g5_start(G5_BUFFER_X, G5_NO_EVENTS, 9603, false, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_set_pending_x(g5.tag, 3, 123), PCM_PENDING_X_RESERVE_OK);
	g5_call();
	UT_ASSERT(g5.returned && !g5.granted && g5.retry);
	UT_ASSERT_EQ(g5.sent, 0);
	UT_ASSERT_EQ(g5.sleeps, 0);
	UT_ASSERT_EQ(fake_pcm_clock_us, 100000);
	UT_ASSERT_EQ(cluster_pcm_lock_query_pending_x_requester(g5.tag), 3);
	UT_ASSERT_EQ(cluster_pcm_lock_query_s_holders_bitmap(g5.tag), 6);
	UT_ASSERT_EQ(g5.directory->s_holder_refcount_local, 0);
}

int
main(void)
{
	UT_PLAN(38);
	UT_RUN(p9143_tag_x_late_last_ack);
	UT_RUN(p9143_tag_x_on_time_acks);
	UT_RUN(p9165_nonresident_x_after_remote_releases);
	UT_RUN(p9165_shared_tag_cannot_grant_x);
	UT_RUN(p9174_tag_s_after_remote_x_downgrade);
	UT_RUN(p9174_tag_s_compatible_remote_s);
	UT_RUN(p9603_buffer_x_late_last_ack);
	UT_RUN(p9603_buffer_x_on_time_acks);
	UT_RUN(p10200_upgrade_revokes_both_peers);
	UT_RUN(p10200_upgrade_rejects_missing_local_s);
	UT_RUN(p9165_foreign_request_releases_then_clears);
	UT_RUN(p9165_foreign_clear_without_s_release);
	UT_RUN(p9174_foreign_request_downgrades_then_clears);
	UT_RUN(p9174_foreign_clear_without_x_downgrade);
	UT_RUN(p9143_reobserves_completed_local_x);
	UT_RUN(p9603_reobserves_completed_local_x);
	UT_RUN(p9165_statement_deadline_last_s_releases);
	UT_RUN(p9174_statement_deadline_remote_x_downgrades);
	UT_RUN(p9165_statement_expires_before_last_release);
	UT_RUN(p9174_statement_expires_with_remote_x_unchanged);
	UT_RUN(p9603_cancel_keeps_completed_sibling_x);
	UT_RUN(p9603_buffer_expiry_refunds_temporary_s);
	UT_RUN(p9143_original_ack_with_sql_configurable_intervals);
	UT_RUN(p9165_last_s_release_does_not_supply_watermarked_image);
	UT_RUN(p9603_cancel_keeps_reacquired_successor_s);
	UT_RUN(p9603_same_epoch_dead_then_live_keeps_successor_s);
	UT_RUN(p9143_only_final_ack_wakes);
	UT_RUN(p9603_only_final_ack_wakes);
	UT_RUN(p10200_only_final_ack_wakes);
	UT_RUN(p9143_ack_at_registration_needs_no_second_notification);
	UT_RUN(p9165_last_release_wakes_in_one_dispatch);
	UT_RUN(p9174_downgrade_wakes_in_one_dispatch);
	UT_RUN(p9603_busy_returns_temporary_s_without_backoff);
	UT_RUN(p9143_last_ack_wakes_in_fractional_remaining_budget);
	UT_RUN(p9143_epoch_latch_unwinds_original_ack_wait);
	UT_RUN(p9174_epoch_latch_rechecks_before_holder_parks);
	UT_RUN(p10200_prior_local_barrier_clears_without_backoff);
	UT_RUN(p9603_occupied_barrier_returns_before_s_bootstrap);
	UT_DONE();
	return ut_failed_count != 0;
}

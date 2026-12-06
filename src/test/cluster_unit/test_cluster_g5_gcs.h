/*-------------------------------------------------------------------------
 *
 * test_cluster_g5_gcs.h
 *	  Supply backend services for legacy cache request tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_g5_gcs.h
 *
 * NOTES
 *	  The legacy requester fixture supplies backend error handling and the
 *	  unexercised reply/CR boundaries. The owners under test live in the
 *	  other translation unit.
 *
 *-------------------------------------------------------------------------
 */
#define main g5_route_fixture_main
#define cluster_grd_outbound_enqueue_backend_msg g5_unused_route_enqueue
#define cluster_lms_outbound_try_enqueue g5_unused_route_try_enqueue
#define cluster_lms_outbound_wait_capacity g5_unused_route_wait_capacity
#define cluster_lms_outbound_enqueue_cap_bound g5_unused_route_enqueue_cap_bound
#define cluster_lms_outbound_enqueue_zero_block_reply_cap_bound                                    \
	g5_unused_route_enqueue_zero_block_reply_cap_bound
#define cluster_gcs_block_payload_shard g5_unused_route_shard
#define cluster_lms_shard_for_tag g5_unused_route_tag_shard
#define cluster_ic_get_msg_type_info g5_unused_route_msg_info
#define cluster_ic_send_envelope g5_unused_route_send
#define ConditionVariablePrepareToSleep g5_unused_route_prepare
#define ConditionVariableCancelSleep g5_unused_route_cancel
#define ConditionVariableSignal g5_unused_route_signal
#define ConditionVariableTimedSleepWithCheck g5_unused_route_checked_sleep
#define ConditionVariableTimedSleep g5_unused_route_sleep
#define ConditionVariableBroadcast g5_unused_route_broadcast
#define WaitLatch g5_unused_route_latch
#define GetCurrentTimestamp g5_unused_route_now
#define cluster_grd_inc_block_path_failclosed g5_unused_route_dead_path
#define cluster_cssd_get_peer_state g5_unused_route_peer_state
#define cluster_pcm_lock_authority_matches g5_unused_route_authority
#define cluster_pcm_lock_pi_watermark_scn_query g5_unused_route_watermark
#include "test_cluster_r4_route_policy.c"

void g5_reset_runtime(void);
uint64 g5_begin_caller_reservation(BufferDesc *buf, PcmLockMode mode);
void g5_abort_caller_reservation(BufferDesc *buf, uint64 token);

static ClusterPcmOwnEntry g5_caller_entry;
static ClusterPcmOwnSnapshot g5_caller_base;
void g5_change_epoch(void);
int g5_runtime_error(void);
bool g5_runtime_unlocked(void);

void
g5_reset_runtime(void)
{
	route_ereport_armed = true;
	route_ereport_sqlstate = 0;
	route_ereport_caught = false;
	route_test_epoch = UT_FORMATION_EPOCH;
	route_exit_cleanup = NULL;
	reply_lock_acquire_calls = reply_lock_release_calls = 0;
}

void
g5_change_epoch(void)
{
	route_test_epoch++;
}

int
g5_runtime_error(void)
{
	return route_ereport_caught ? route_ereport_sqlstate : 0;
}

bool
g5_runtime_unlocked(void)
{
	return reply_lock_acquire_calls == reply_lock_release_calls;
}

uint64
g5_begin_caller_reservation(BufferDesc *buf, PcmLockMode mode)
{
	uint64 token = 0;
	bool covered = false;
	ClusterPcmGrantBeginWaitReason reason;

	NBuffers = 1;
	ClusterPcmOwnArray = &g5_caller_entry;
	memset(&g5_caller_entry, 0, sizeof(g5_caller_entry));
	pg_atomic_init_u64(&g5_caller_entry.generation, 5);
	pg_atomic_init_u64(&g5_caller_entry.reservation_token, 7);
	UT_ASSERT_EQ(cluster_pcm_own_begin_grant_reservation(buf, mode, &g5_caller_base, &token,
														 &covered, &reason, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(!covered && token != 0);
	return token;
}

void
g5_abort_caller_reservation(BufferDesc *buf, uint64 token)
{
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(buf, &g5_caller_base, token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf->buf_id), 0);
}

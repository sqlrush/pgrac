/*-------------------------------------------------------------------------
 *
 * test_cluster_rdma_scn_observe.c
 *	  Unit tests for dual-entry RDMA Lamport SCN observation:
 *	    1. Generic RDMA inbound frame dispatch (rdma_dispatch_pending_frames)
 *	    2. Dedicated RDMA block-reply direct-land sidecar completion
 *	       (cluster_gcs_block_lmon_handle_direct_land_completion)
 *
 *	  Both entries must authenticate sender identity, wire integrity, and
 *	  epoch bounds before observing env.scn, and must merge the Lamport
 *	  clock before dispatching or publishing/waking the requester.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_rdma_scn_observe.c
 *
 * NOTES
 *	  Extracts the verbatim production RDMA dispatch and direct-land
 *	  completion bodies and links the real cluster_ic_envelope.o plus
 *	  libpgport_srv.a CRC32C implementation.  Runs without RDMA hardware
 *	  or libibverbs.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlogdefs.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic_rdma.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_ic_tier1.h"
#include "cluster/cluster_multixact_current.h"
#include "cluster/cluster_multixact_current_wire.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pcm_read_source.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_touched_peers.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/buf_internals.h"
#include "storage/condition_variable.h"
#include "storage/lwlock.h"
#include "utils/memutils.h"

#ifndef HAVE_LIBIBVERBS
#define HAVE_LIBIBVERBS 1
#endif
#ifndef HAVE_LIBRDMACM
#define HAVE_LIBRDMACM 1
#endif
#ifndef HAVE_RDMA_RDMA_CMA_H
#define HAVE_RDMA_RDMA_CMA_H 1
#endif

static void rdma_peer_fail_or_fallback(int32 peer_id, const char *reason);
struct ClusterICRdmaPeer;
static bool rdma_post_peer_recv(struct ClusterICRdmaPeer *peer);
static const char *RdmaUnavailableReason = NULL;
static void gcs_block_note_direct_abort(void);
static void gcs_block_note_direct_install(void);

#include "test_cluster_rdma_scn_observe_rdma.inc"
#include "test_cluster_rdma_scn_observe_gcs.inc"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf
#undef strerror
#undef strerror_r

#include <stdlib.h>

#include "unit_test.h"

UT_DEFINE_GLOBALS();

MemoryContext TopMemoryContext = NULL;
MemoryContext CurrentMemoryContext = NULL;
int cluster_node_id = 0;
bool cluster_shared_config = true;
int MaxBackends = 4;

/* Controllable test state shared by both extracted production paths. */
static ClusterNodeInfo test_node_info;
static bool test_declared_nodes[CLUSTER_MAX_NODES];
static uint64 test_current_epoch = 5;
static uint64 test_local_scn = 10;
static int test_scn_observe_calls = 0;
static int test_stale_epoch_drops = 0;
static int test_unreasonable_epoch_jumps = 0;
static int test_epoch_observe_advances = 0;
static int test_lamport_advances = 0;
static int32 test_last_lamport_peer = -1;
static int test_touched_stamps = 0;
static int32 test_last_touched_peer = -1;

static ClusterICDispatchResult test_dispatch_result = CLUSTER_IC_DISPATCH_DONE;
static int test_dispatch_calls = 0;
static uint64 test_dispatch_observed_scn = 0;
static int test_rdma_peer_failures = 0;
static int test_rdma_errors = 0;
static int test_rdma_recv_posts[CLUSTER_MAX_NODES];

static ClusterGcsBlockBackendBlock test_backend_blocks[4];
static BufferDesc test_dummy_buf;
static uint8 test_target_page[GCS_BLOCK_DATA_SIZE];
static int test_lwlock_depth = 0;
static int test_cv_signals = 0;
static uint64 test_cv_observed_scn = 0;
static int test_finish_target_calls = 0;
static bool test_finish_target_valid = false;
static XLogRecPtr test_finish_target_lsn = InvalidXLogRecPtr;
static uint64 test_finish_target_observed_scn = 0;
static int test_direct_abort_notes = 0;
static int test_direct_install_notes = 0;

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d %s\n", file, line, condition);
	abort();
}

void *
palloc0(Size size)
{
	return calloc(1, size);
}

void *
palloc(Size size)
{
	return malloc(size);
}

void
pfree(void *ptr)
{
	free(ptr);
}

bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	if (elevel >= ERROR)
		abort();
	return elevel >= LOG;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{}

int
errcode(int sqlerrcode pg_attribute_unused())
{
	return 0;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

const ClusterNodeInfo *
cluster_conf_lookup_node(int32 node_id)
{
	if (node_id < 0 || node_id >= CLUSTER_MAX_NODES || !test_declared_nodes[node_id])
		return NULL;
	return &test_node_info;
}

uint64
cluster_epoch_get_current(void)
{
	return test_current_epoch;
}

bool
cluster_epoch_observe_remote(uint64 remote_epoch)
{
	if (test_current_epoch >= remote_epoch)
		return false;
	test_current_epoch = remote_epoch;
	return true;
}

SCN
cluster_scn_current(void)
{
	return scn_encode((NodeId)cluster_node_id, test_local_scn);
}

void
cluster_scn_observe(SCN remote)
{
	uint64 remote_local;

	test_scn_observe_calls++;
	if (!SCN_VALID(remote))
		return;
	remote_local = scn_local(remote);
	if (remote_local >= SCN_MAX_LOCAL)
		return;
	if (test_local_scn <= remote_local)
		test_local_scn = remote_local + 1;
}

static uint64
test_local_write_next_scn(void)
{
	test_local_scn++;
	return test_local_scn;
}

void
cluster_ic_tier1_bump_stale_epoch_drop(int32 peer_id pg_attribute_unused())
{
	test_stale_epoch_drops++;
}

void
cluster_ic_tier1_bump_unreasonable_epoch_jump(int32 peer_id pg_attribute_unused())
{
	test_unreasonable_epoch_jumps++;
}

void
cluster_ic_tier1_bump_epoch_observe_advance(int32 peer_id pg_attribute_unused())
{
	test_epoch_observe_advances++;
}

void
cluster_ic_tier1_bump_lamport_advance(int32 peer_id)
{
	test_lamport_advances++;
	test_last_lamport_peer = peer_id;
}

bool
cluster_touched_peers_stamp(int32 node_id, ClusterTouchKind kind pg_attribute_unused())
{
	test_touched_stamps++;
	test_last_touched_peer = node_id;
	return true;
}

void
cluster_ic_rdma_stats_note_recv(int32 peer_id pg_attribute_unused(),
								uint64 bytes pg_attribute_unused(), bool rdma pg_attribute_unused())
{}

void
cluster_ic_rdma_stats_note_error(int32 peer_id pg_attribute_unused(),
								 const char *sqlstate pg_attribute_unused(),
								 const char *message pg_attribute_unused())
{
	test_rdma_errors++;
}

static bool
rdma_post_peer_recv(ClusterICRdmaPeer *peer)
{
	test_rdma_recv_posts[peer->peer_id]++;
	return true;
}

static void
rdma_peer_fail_or_fallback(int32 peer_id, const char *reason pg_attribute_unused())
{
	test_rdma_peer_failures++;
	rdma_inbound_drop_peer(peer_id);
}

ClusterICDispatchResult
cluster_ic_dispatch_data_envelope(const ClusterICEnvelope *env pg_attribute_unused(),
								  const void *payload pg_attribute_unused(),
								  int32 peer_id pg_attribute_unused(),
								  ClusterICDataObservation *observation pg_attribute_unused())
{
	test_dispatch_calls++;
	test_dispatch_observed_scn = test_local_scn;
	return test_dispatch_result;
}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	test_lwlock_depth++;
	return true;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{
	test_lwlock_depth--;
}

void
ConditionVariableSignal(ConditionVariable *cv pg_attribute_unused())
{
	test_cv_signals++;
	test_cv_observed_scn = test_local_scn;
}

void
cluster_bufmgr_finish_direct_land_target_for_gcs(BufferDesc *buf pg_attribute_unused(), bool valid,
												 XLogRecPtr page_lsn)
{
	test_finish_target_calls++;
	test_finish_target_valid = valid;
	test_finish_target_lsn = page_lsn;
	test_finish_target_observed_scn = test_local_scn;
}

ClusterPcmOwnResult
cluster_bufmgr_pcm_own_snapshot_by_tag(const BufferTag *tag pg_attribute_unused(),
									   int *out_buffer_id, ClusterPcmOwnSnapshot *out_snapshot)
{
	if (out_buffer_id != NULL)
		*out_buffer_id = -1;
	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	return CLUSTER_PCM_OWN_INVALID;
}

static void
gcs_block_note_direct_abort(void)
{
	test_direct_abort_notes++;
}

static void
gcs_block_note_direct_install(void)
{
	test_direct_install_notes++;
}

static void
reset_fixture(void)
{
	while (RdmaInboundHead != NULL) {
		ClusterICRdmaInboundFrame *next = RdmaInboundHead->next;

		pfree(RdmaInboundHead->data);
		pfree(RdmaInboundHead);
		RdmaInboundHead = next;
	}
	RdmaInboundTail = NULL;
	memset(RdmaPeers, 0, sizeof(RdmaPeers));

	cluster_node_id = 0;
	cluster_shared_config = true;
	MaxBackends = 4;

	memset(test_declared_nodes, 0, sizeof(test_declared_nodes));
	test_declared_nodes[0] = true;
	test_declared_nodes[1] = true;
	test_declared_nodes[2] = true;
	test_declared_nodes[3] = true;

	test_current_epoch = 5;
	test_local_scn = 10;
	test_scn_observe_calls = 0;
	test_stale_epoch_drops = 0;
	test_unreasonable_epoch_jumps = 0;
	test_epoch_observe_advances = 0;
	test_lamport_advances = 0;
	test_last_lamport_peer = -1;
	test_touched_stamps = 0;
	test_last_touched_peer = -1;

	test_dispatch_result = CLUSTER_IC_DISPATCH_DONE;
	test_dispatch_calls = 0;
	test_dispatch_observed_scn = 0;
	test_rdma_peer_failures = 0;
	test_rdma_errors = 0;
	memset(test_rdma_recv_posts, 0, sizeof(test_rdma_recv_posts));

	memset(test_backend_blocks, 0, sizeof(test_backend_blocks));
	gcs_block_backend_blocks = test_backend_blocks;
	memset(test_target_page, 0x5A, sizeof(test_target_page));
	test_lwlock_depth = 0;
	test_cv_signals = 0;
	test_cv_observed_scn = 0;
	test_finish_target_calls = 0;
	test_finish_target_valid = false;
	test_finish_target_lsn = InvalidXLogRecPtr;
	test_finish_target_observed_scn = 0;
	test_direct_abort_notes = 0;
	test_direct_install_notes = 0;
}

typedef struct TestRdmaFrame {
	ClusterICEnvelope env;
	uint8 payload[8];
} TestRdmaFrame;

static void
build_rdma_frame(TestRdmaFrame *frame, uint8 msg_type, uint32 src_node, uint32 dst_node,
				 uint64 remote_epoch, SCN remote_scn)
{
	memset(frame, 0, sizeof(*frame));
	memset(frame->payload, 0x3C, sizeof(frame->payload));
	(void)cluster_ic_envelope_build(&frame->env, msg_type, src_node, dst_node, frame->payload,
									(uint32)sizeof(frame->payload));
	frame->env.epoch = remote_epoch;
	frame->env.scn = (uint64)remote_scn;
	frame->env.payload_crc32c = 0;
	frame->env.payload_crc32c = cluster_ic_envelope_compute_crc(&frame->env, frame->payload);
}

static void
setup_rdma_peer_frame(int32 peer_id, TestRdmaFrame *frame)
{
	RdmaPeers[peer_id].peer_id = peer_id;
	RdmaPeers[peer_id].connected = true;
	RdmaPeers[peer_id].id = (struct rdma_cm_id *)&RdmaPeers[peer_id];
	RdmaPeers[peer_id].recv_buf = (uint8 *)frame;
	RdmaPeers[peer_id].recv_buf_len = sizeof(*frame);
}

static ClusterGcsBlockOutstandingSlot *
arm_direct_land_slot(int backend_idx, int slot_idx, int32 expected_peer, int32 expected_master,
					 uint64 request_id, uint64 request_epoch, uint32 generation, uint32 *out_arm_id,
					 uint64 *out_wr_id)
{
	ClusterGcsBlockOutstandingSlot *slot = &test_backend_blocks[backend_idx].slots[slot_idx];
	uint32 arm_id = (uint32)(backend_idx * MAX_OUTSTANDING_BLOCK_REQUESTS_PER_BACKEND + slot_idx);

	memset(slot, 0, sizeof(*slot));
	slot->in_use = true;
	slot->request_id = request_id;
	slot->transition_id = (uint8)PCM_TRANS_N_TO_S;
	slot->master_node = expected_master;
	slot->request_epoch = request_epoch;
	slot->expected_master_node = expected_master;
	slot->direct_generation = generation;
	slot->direct_state = GCS_BLOCK_DIRECT_ARMED;
	slot->direct_expected_peer = expected_peer;
	slot->direct_arm_id = arm_id;
	slot->direct_target_kind = GCS_BLOCK_DIRECT_TARGET_SHARED_BUFFER;
	slot->direct_target_buf = &test_dummy_buf;
	slot->direct_target_addr = test_target_page;
	slot->direct_target_prepared = true;

	if (out_arm_id != NULL)
		*out_arm_id = arm_id;
	if (out_wr_id != NULL)
		*out_wr_id
			= cluster_ic_rdma_direct_land_make_wr_id((uint32)expected_peer, arm_id, generation);
	return slot;
}

static void
build_direct_land_sidecar(uint8 *sidecar_out, const uint8 *page_buf, uint32 src_node,
						  uint32 dst_node, uint64 env_epoch, SCN env_scn,
						  const GcsBlockReplyHeader *hdr)
{
	ClusterICEnvelope env;
	pg_crc32c crc;

	memset(&env, 0, sizeof(env));
	env.magic = PGRAC_IC_ENVELOPE_MAGIC;
	env.version = PGRAC_IC_ENVELOPE_VERSION_V1;
	env.msg_type = PGRAC_IC_MSG_GCS_BLOCK_REPLY;
	env.source_node_id = src_node;
	env.dest_node_id = dst_node;
	env.epoch = env_epoch;
	env.scn = (uint64)env_scn;
	env.payload_length = GCS_BLOCK_REPLY_PAYLOAD_TOTAL_SIZE;
	env.payload_crc32c = 0;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, (const uint8 *)&env, offsetof(ClusterICEnvelope, payload_crc32c));
	COMP_CRC32C(crc, hdr, sizeof(*hdr));
	COMP_CRC32C(crc, page_buf, GCS_BLOCK_DATA_SIZE);
	FIN_CRC32C(crc);
	env.payload_crc32c = (uint32)crc;

	memcpy(sidecar_out, &env, sizeof(env));
	memcpy(sidecar_out + PGRAC_IC_ENVELOPE_BYTES, hdr, sizeof(*hdr));
}

static void
init_valid_reply_header(GcsBlockReplyHeader *hdr, uint64 request_id, int32 requester_backend_id,
						uint64 hdr_epoch, int32 sender_node, int32 forwarding_master,
						GcsBlockReplyStatus status, XLogRecPtr page_lsn, const uint8 *page_buf)
{
	memset(hdr, 0, sizeof(*hdr));
	hdr->request_id = request_id;
	hdr->page_lsn = (uint64)page_lsn;
	hdr->epoch = hdr_epoch;
	hdr->checksum = gcs_block_compute_checksum((const char *)page_buf);
	hdr->sender_node = sender_node;
	hdr->requester_backend_id = requester_backend_id;
	hdr->transition_id = (uint8)PCM_TRANS_N_TO_S;
	hdr->status = (uint8)status;
	GcsBlockReplyHeaderSetForwardingMasterNode(hdr, forwarding_master);
}

/* ============================================================
 * Entry 1: Generic RDMA verify -> observe -> dispatch tests
 * ============================================================ */

UT_TEST(test_rdma_generic_low_clock_observes_before_dispatch)
{
	TestRdmaFrame frame;

	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch,
					 scn_encode(1, 500));
	setup_rdma_peer_frame(1, &frame);

	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();

	UT_ASSERT_EQ(test_dispatch_calls, 1);
	UT_ASSERT_EQ(test_dispatch_observed_scn, 501);
	UT_ASSERT_EQ(test_local_scn, 501);
	UT_ASSERT_EQ(test_lamport_advances, 1);
	UT_ASSERT_EQ(test_last_lamport_peer, 1);
	UT_ASSERT_EQ(test_touched_stamps, 1);
	UT_ASSERT_EQ(test_last_touched_peer, 1);
	UT_ASSERT_EQ(test_rdma_recv_posts[1], 1);
	UT_ASSERT_EQ(test_local_write_next_scn(), 502);
	UT_ASSERT_NULL(RdmaInboundHead);
}

UT_TEST(test_rdma_generic_equal_scn_advances_per_l21)
{
	TestRdmaFrame frame;

	reset_fixture();
	test_local_scn = 500;
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch,
					 scn_encode(1, 500));
	setup_rdma_peer_frame(1, &frame);

	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();

	UT_ASSERT_EQ(test_dispatch_calls, 1);
	UT_ASSERT_EQ(test_dispatch_observed_scn, 501);
	UT_ASSERT_EQ(test_local_scn, 501);
	UT_ASSERT_EQ(test_lamport_advances, 1);
}

UT_TEST(test_rdma_generic_pending_retry_idempotent)
{
	TestRdmaFrame frame;

	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch,
					 scn_encode(1, 500));
	setup_rdma_peer_frame(1, &frame);

	test_dispatch_result = CLUSTER_IC_DISPATCH_PENDING;
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();

	UT_ASSERT_EQ(test_dispatch_calls, 1);
	UT_ASSERT_EQ(test_dispatch_observed_scn, 501);
	UT_ASSERT_EQ(test_local_scn, 501);
	UT_ASSERT_EQ(test_lamport_advances, 1);
	UT_ASSERT_NOT_NULL(RdmaInboundHead);
	UT_ASSERT_EQ(test_rdma_recv_posts[1], 0);

	test_dispatch_result = CLUSTER_IC_DISPATCH_DONE;
	rdma_dispatch_pending_frames();

	UT_ASSERT_EQ(test_dispatch_calls, 2);
	UT_ASSERT_EQ(test_dispatch_observed_scn, 501);
	UT_ASSERT_EQ(test_local_scn, 501);
	UT_ASSERT_EQ(test_lamport_advances, 1);
	UT_ASSERT_NULL(RdmaInboundHead);
	UT_ASSERT_EQ(test_rdma_recv_posts[1], 1);
}

UT_TEST(test_rdma_generic_verify_failures_never_advance_scn)
{
	TestRdmaFrame frame;

	/* Bad magic. */
	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch,
					 scn_encode(1, 600));
	frame.env.magic ^= 0x01;
	setup_rdma_peer_frame(1, &frame);
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_rdma_peer_failures, 1);

	/* Corrupted env.scn without recomputing CRC. */
	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch,
					 scn_encode(1, 600));
	frame.env.scn ^= 0x01;
	setup_rdma_peer_frame(1, &frame);
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_rdma_peer_failures, 1);

	/* Spoofed source_node_id != lane peer_id. */
	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 2, 0, test_current_epoch,
					 scn_encode(2, 600));
	setup_rdma_peer_frame(1, &frame);
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_rdma_peer_failures, 1);

	/* Undeclared source_node_id rejected by ClusterConf lookup. */
	reset_fixture();
	test_declared_nodes[2] = false;
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 2, 0, test_current_epoch,
					 scn_encode(2, 600));
	setup_rdma_peer_frame(2, &frame);
	rdma_process_recv_completion(&RdmaPeers[2], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_rdma_peer_failures, 1);
}

UT_TEST(test_rdma_generic_epoch_drops_never_advance_scn)
{
	TestRdmaFrame frame;

	/* Stale epoch < current epoch: DROP_NO_CLOSE, zero SCN advance. */
	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0, test_current_epoch - 1,
					 scn_encode(1, 650));
	setup_rdma_peer_frame(1, &frame);
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_stale_epoch_drops, 1);
	UT_ASSERT_EQ(test_rdma_errors, 1);
	UT_ASSERT_EQ(test_rdma_peer_failures, 0);
	UT_ASSERT_EQ(test_rdma_recv_posts[1], 1);

	/* Hostile epoch jump > CLUSTER_EPOCH_OBSERVE_MAX_JUMP: DROP_NO_CLOSE, zero advance. */
	reset_fixture();
	build_rdma_frame(&frame, PGRAC_IC_MSG_GCS_BLOCK_REPLY, 1, 0,
					 test_current_epoch + CLUSTER_EPOCH_OBSERVE_MAX_JUMP + 1, scn_encode(1, 660));
	setup_rdma_peer_frame(1, &frame);
	rdma_process_recv_completion(&RdmaPeers[1], (uint32)sizeof(frame));
	rdma_dispatch_pending_frames();
	UT_ASSERT_EQ(test_dispatch_calls, 0);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_current_epoch, 5);
	UT_ASSERT_EQ(test_unreasonable_epoch_jumps, 1);
	UT_ASSERT_EQ(test_rdma_errors, 1);
	UT_ASSERT_EQ(test_rdma_peer_failures, 0);
	UT_ASSERT_EQ(test_rdma_recv_posts[1], 1);
}

/* ============================================================
 * Entry 2: RDMA direct-land sidecar completion tests
 * ============================================================ */

UT_TEST(test_direct_land_install_low_clock_observes_before_publish_and_wakeup)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id = 0;

	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 1001, test_current_epoch, 7, NULL, &wr_id);
	init_valid_reply_header(&hdr, 1001, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x1234, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 800), &hdr);

	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ(test_finish_target_calls, 1);
	UT_ASSERT(test_finish_target_valid);
	UT_ASSERT_EQ(test_finish_target_lsn, 0x1234);
	UT_ASSERT_EQ(test_finish_target_observed_scn, 801);
	UT_ASSERT_EQ(test_cv_signals, 1);
	UT_ASSERT_EQ(test_cv_observed_scn, 801);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_INSTALLED);
	UT_ASSERT(slot->reply_received);
	UT_ASSERT_EQ(test_direct_install_notes, 1);
	UT_ASSERT_EQ(test_lamport_advances, 1);
	UT_ASSERT_EQ(test_last_lamport_peer, 1);
	UT_ASSERT_EQ(test_local_write_next_scn(), 802);
}

UT_TEST(test_direct_land_authoritative_denial_observes_before_wakeup)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id = 0;

	reset_fixture();
	memset(test_target_page, 0, sizeof(test_target_page));
	slot = arm_direct_land_slot(0, 0, 1, 1, 1002, test_current_epoch, 8, NULL, &wr_id);
	init_valid_reply_header(&hdr, 1002, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_DENIED_PENDING_X,
							InvalidXLogRecPtr, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 900), &hdr);

	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ(test_cv_signals, 1);
	UT_ASSERT_EQ(test_cv_observed_scn, 901);
	UT_ASSERT_EQ(test_local_scn, 901);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_ABORTED);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_STATUS);
	UT_ASSERT(slot->reply_received);
	UT_ASSERT_EQ((int)slot->reply_header.status, (int)GCS_BLOCK_REPLY_DENIED_PENDING_X);
	UT_ASSERT_EQ(test_finish_target_calls, 1);
	UT_ASSERT(!test_finish_target_valid);
	UT_ASSERT_EQ(test_direct_abort_notes, 1);
	UT_ASSERT_EQ(test_lamport_advances, 1);
}

UT_TEST(test_direct_land_unaligned_arm_ids_and_bounded_forward_epoch)
{
	ClusterGcsBlockOutstandingSlot *slot0;
	ClusterGcsBlockOutstandingSlot *slot1;
	GcsBlockReplyHeader hdr;
	uint8 sidecar_ring[2 * CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id0 = 0;
	uint64 wr_id1 = 0;

	reset_fixture();
	memset(sidecar_ring, 0, sizeof(sidecar_ring));

	/*
	 * arm_id=0 (offset 0) with env.epoch == my_epoch + 1 while hdr.epoch
	 * remains at slot->request_epoch (dedup/queued reply across epoch bump).
	 */
	slot0 = arm_direct_land_slot(0, 0, 1, 1, 2001, test_current_epoch, 11, NULL, &wr_id0);
	init_valid_reply_header(&hdr, 2001, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x2001, test_target_page);
	build_direct_land_sidecar(sidecar_ring, test_target_page, 1, 0, test_current_epoch + 1,
							  scn_encode(1, 700), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id0, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar_ring);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ(test_current_epoch, 6);
	UT_ASSERT_EQ(test_epoch_observe_advances, 1);
	UT_ASSERT_EQ(test_finish_target_observed_scn, 701);
	UT_ASSERT_EQ((int)slot0->direct_state, (int)GCS_BLOCK_DIRECT_INSTALLED);

	/* arm_id=1 (offset 84, 84 % 8 == 4) exercises unaligned sidecar reads. */
	slot1 = arm_direct_land_slot(0, 1, 1, 1, 2002, test_current_epoch, 12, NULL, &wr_id1);
	init_valid_reply_header(&hdr, 2002, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x2002, test_target_page);
	build_direct_land_sidecar(sidecar_ring + CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES,
							  test_target_page, 1, 0, test_current_epoch, scn_encode(1, 750), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id1, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES,
		sidecar_ring + CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ(test_finish_target_observed_scn, 751);
	UT_ASSERT_EQ(test_cv_observed_scn, 751);
	UT_ASSERT_EQ((int)slot1->direct_state, (int)GCS_BLOCK_DIRECT_INSTALLED);
}

UT_TEST(test_direct_land_zero_scn_noop_still_installs)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id = 0;

	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 2003, test_current_epoch, 13, NULL, &wr_id);
	init_valid_reply_header(&hdr, 2003, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x2003, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch, InvalidScn,
							  &hdr);

	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_INSTALLED);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_lamport_advances, 0);
}

UT_TEST(test_direct_land_transport_and_sidecar_failures_never_advance_scn)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	ClusterICEnvelope env;
	uint64 wr_id = 0;

	/* CQE error. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 3001, test_current_epoch, 21, NULL, &wr_id);
	cluster_gcs_block_lmon_handle_direct_land_completion(1, wr_id, false, 0, NULL);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_CQE_ERROR);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_lwlock_depth, 0);

	/* Bad length. */
	reset_fixture();
	memset(sidecar, 0, sizeof(sidecar));
	slot = arm_direct_land_slot(0, 0, 1, 1, 3002, test_current_epoch, 22, NULL, &wr_id);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES - 1, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_LENGTH);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* NULL sidecar with valid reply length. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 3002, test_current_epoch, 22, NULL, &wr_id);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, NULL);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_LENGTH);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Broadcast dest_node_id must be rejected on direct-land reply. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 3003, test_current_epoch, 23, NULL, &wr_id);
	init_valid_reply_header(&hdr, 3003, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x3003, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, PGRAC_IC_BROADCAST, test_current_epoch,
							  scn_encode(1, 910), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_SIDECAR);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Bad envelope magic. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 3004, test_current_epoch, 24, NULL, &wr_id);
	init_valid_reply_header(&hdr, 3004, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x3004, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 911), &hdr);
	memcpy(&env, sidecar, sizeof(env));
	env.magic ^= 0x01;
	memcpy(sidecar, &env, sizeof(env));
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_SIDECAR);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Undeclared peer_node fails ClusterConf Step 3c. */
	reset_fixture();
	test_declared_nodes[2] = false;
	slot = arm_direct_land_slot(0, 0, 2, 2, 3005, test_current_epoch, 25, NULL, &wr_id);
	init_valid_reply_header(&hdr, 3005, 1, test_current_epoch, 2,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x3005, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 2, 0, test_current_epoch,
							  scn_encode(2, 912), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		2, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_ABORTED);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_SIDECAR);
	UT_ASSERT(slot->stale);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Corrupted env.scn fails envelope CRC (BAD_CHECKSUM), zero advance. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 3006, test_current_epoch, 26, NULL, &wr_id);
	init_valid_reply_header(&hdr, 3006, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x3006, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 913), &hdr);
	memcpy(&env, sidecar, sizeof(env));
	env.scn ^= 0x01;
	memcpy(sidecar, &env, sizeof(env));
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_CHECKSUM);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_lwlock_depth, 0);
}

UT_TEST(test_direct_land_stale_and_hostile_epoch_never_advance_scn)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id = 0;

	/*
	 * Stale env.epoch < my_epoch even when hdr.epoch >= slot->request_epoch:
	 * must fail Step 7, mark slot stale, and never advance local SCN.
	 */
	reset_fixture();
	test_current_epoch = 5;
	slot = arm_direct_land_slot(0, 0, 1, 1, 4001, 4, 31, NULL, &wr_id);
	init_valid_reply_header(&hdr, 4001, 1, 4, 1, GCS_BLOCK_REPLY_NO_FORWARDING_MASTER,
							GCS_BLOCK_REPLY_GRANTED, (XLogRecPtr)0x4001, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, 4, scn_encode(1, 950), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_ABORTED);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_SIDECAR);
	UT_ASSERT(slot->stale);
	UT_ASSERT_EQ(test_stale_epoch_drops, 1);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT(!test_finish_target_valid);

	/*
	 * Hostile env.epoch > my_epoch + CLUSTER_EPOCH_OBSERVE_MAX_JUMP:
	 * must fail Step 7, keep my_epoch unchanged, and never advance local SCN.
	 */
	reset_fixture();
	test_current_epoch = 5;
	slot = arm_direct_land_slot(0, 0, 1, 1, 4002, 5, 32, NULL, &wr_id);
	init_valid_reply_header(&hdr, 4002, 1, 5, 1, GCS_BLOCK_REPLY_NO_FORWARDING_MASTER,
							GCS_BLOCK_REPLY_GRANTED, (XLogRecPtr)0x4002, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0,
							  test_current_epoch + CLUSTER_EPOCH_OBSERVE_MAX_JUMP + 1,
							  scn_encode(1, 960), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);

	UT_ASSERT_EQ(test_lwlock_depth, 0);
	UT_ASSERT_EQ((int)slot->direct_state, (int)GCS_BLOCK_DIRECT_ABORTED);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_SIDECAR);
	UT_ASSERT(slot->stale);
	UT_ASSERT_EQ(test_unreasonable_epoch_jumps, 1);
	UT_ASSERT_EQ(test_current_epoch, 5);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
}

UT_TEST(test_direct_land_bad_identity_and_bad_page_checksum_never_advance_scn)
{
	ClusterGcsBlockOutstandingSlot *slot;
	GcsBlockReplyHeader hdr;
	uint8 sidecar[CLUSTER_IC_RDMA_DIRECT_LAND_SIDECAR_BYTES];
	uint64 wr_id = 0;

	/* Mismatched request_id (even with valid outer envelope CRC). */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 5001, test_current_epoch, 41, NULL, &wr_id);
	init_valid_reply_header(&hdr, 9999, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x5001, test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 970), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_IDENTITY);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Wrong forwarding master for GRANTED_FROM_HOLDER. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 2, 5002, test_current_epoch, 42, NULL, &wr_id);
	init_valid_reply_header(&hdr, 5002, 1, test_current_epoch, 1, 3,
							GCS_BLOCK_REPLY_GRANTED_FROM_HOLDER, (XLogRecPtr)0x5002,
							test_target_page);
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 971), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_IDENTITY);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);

	/* Bad hdr.checksum even when outer envelope CRC covers the mismatched pair. */
	reset_fixture();
	slot = arm_direct_land_slot(0, 0, 1, 1, 5003, test_current_epoch, 43, NULL, &wr_id);
	init_valid_reply_header(&hdr, 5003, 1, test_current_epoch, 1,
							GCS_BLOCK_REPLY_NO_FORWARDING_MASTER, GCS_BLOCK_REPLY_GRANTED,
							(XLogRecPtr)0x5003, test_target_page);
	hdr.checksum ^= 0xFF;
	build_direct_land_sidecar(sidecar, test_target_page, 1, 0, test_current_epoch,
							  scn_encode(1, 972), &hdr);
	cluster_gcs_block_lmon_handle_direct_land_completion(
		1, wr_id, true, CLUSTER_IC_RDMA_DIRECT_LAND_REPLY_BYTES, sidecar);
	UT_ASSERT_EQ((int)slot->direct_abort_reason, (int)GCS_BLOCK_DIRECT_ABORT_BAD_CHECKSUM);
	UT_ASSERT_EQ(test_local_scn, 10);
	UT_ASSERT_EQ(test_scn_observe_calls, 0);
	UT_ASSERT_EQ(test_lwlock_depth, 0);
}

int
main(void)
{
	UT_PLAN(12);

	UT_RUN(test_rdma_generic_low_clock_observes_before_dispatch);
	UT_RUN(test_rdma_generic_equal_scn_advances_per_l21);
	UT_RUN(test_rdma_generic_pending_retry_idempotent);
	UT_RUN(test_rdma_generic_verify_failures_never_advance_scn);
	UT_RUN(test_rdma_generic_epoch_drops_never_advance_scn);

	UT_RUN(test_direct_land_install_low_clock_observes_before_publish_and_wakeup);
	UT_RUN(test_direct_land_authoritative_denial_observes_before_wakeup);
	UT_RUN(test_direct_land_unaligned_arm_ids_and_bounded_forward_epoch);
	UT_RUN(test_direct_land_zero_scn_noop_still_installs);
	UT_RUN(test_direct_land_transport_and_sidecar_failures_never_advance_scn);
	UT_RUN(test_direct_land_stale_and_hostile_epoch_never_advance_scn);
	UT_RUN(test_direct_land_bad_identity_and_bad_page_checksum_never_advance_scn);

	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

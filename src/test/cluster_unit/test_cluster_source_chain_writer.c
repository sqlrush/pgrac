/* A remote S holder services an ordinary exclusive writer. Each role has
 * its own PCM state. A separate socket pauses the source after a real
 * decision so the requester can observe its original, still-pending writer.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_native_remote_x_fixture.inc"

enum G1Cut { G1_TRANSPORT, G1_OLD_ACK, G1_COVERAGE, G1_REOBSERVE, G1_HARD, G1_VALID };

typedef struct G1Observation {
	ResourceXAssertion assertion;
	uint64 sequence;
	uint64 formation;
	enum G1Cut cut;
	ResourceXApplyResult result;
	bool final;
} G1Observation;

static enum G1Cut g1_cut;
static int g1_control[2], g1_post[2];
static uint64 g1_first_wake_us, g1_last_wake_us;

static uint64
g1_host_time_us(void)
{
	struct timespec now;

	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
		abort();
	return (uint64)now.tv_sec * 1000000 + now.tv_nsec / 1000;
}

static void
g1_post_latch(Latch *latch)
{
	if (latch == &MyProc->procLatch) {
		uint64 posted = g1_host_time_us();

		source_drain_latch_hook = NULL;
		UT_ASSERT(nm_transfer(g1_post[1], &posted, sizeof(posted), true));
	}
}
static ResourceXDecodedCommon g1_forward;
static unsigned g1_observations;
static bool g1_cancelled;
static PGAlignedBlock g1_input;

static bool
g1_report(ResourceXApplyResult result, bool final)
{
	G1Observation note = { 0 };
	char ack = 0;

	note.assertion = g1_forward.logical_assertion;
	note.sequence = g1_forward.assertion_sequence;
	note.formation = g1_forward.resource_formation;
	note.cut = g1_cut;
	note.result = result;
	note.final = final;
	NM_REQUIRE(nm_transfer(g1_control[1], &note, sizeof(note), true));
	NM_REQUIRE(nm_transfer(g1_control[1], &ack, sizeof(ack), false));
	NM_REQUIRE(ack == 1);
	return true;
}

static bool
g1_writer_observe(enum G1Cut cut, ResourceXApplyResult observed)
{
	NM_REQUIRE(cut == g1_cut);
	return g1_report(observed, false);
}

#include "test_cluster_source_chain_holder.h"

static bool
g1_admit(ResourceXDecodedFrame *block)
{
	g1_forward = block->common;
	return g1_holder_admit(block, g1_cut);
}

static ResourceXApplyResult
g1_capture(HolderFixture *f)
{
	ResourceXApplyResult result = g1_holder_capture(f, g1_cut);

	if (result == RESOURCE_X_APPLY_APPLIED && !g1_report(result, true))
		return RESOURCE_X_APPLY_INVALID;
	return result;
}

static bool
g1_refusal(HolderFixture *f, ResourceXApplyResult result)
{
	ResourceXDecodedFrame unexpected;

	NM_REQUIRE(g1_cut == G1_HARD && result == RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f->work, result)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_holder_image_exact(&f->block.common.logical_assertion,
															  &unexpected)
			   != RESOURCE_X_APPLY_APPLIED);
	return g1_report(result, true);
}

static bool
g1_empty_stream(int fd)
{
	struct pollfd event = { .fd = fd, .events = POLLIN };
	char unexpected;
	int ready;

	do {
		ready = poll(&event, 1, 5000);
	} while (ready < 0 && errno == EINTR);
	return ready == 1 && read(fd, &unexpected, 1) == 0;
}

static bool
g1_master(int requester, int holder, int mode)
{
	PublishFixture f;
	ResourceXDecodedFrame request, block;
	ResourceXIntentSlot sent;

	close(g1_control[0]);
	close(g1_control[1]);
	close(g1_post[0]);
	close(g1_post[1]);
	if (g1_cut != G1_HARD)
		return nt_master(requester, holder, mode);

	NM_REQUIRE(nt_seed_master(holder, 0));
	NM_REQUIRE(nm_receive(requester, RESOURCE_X_MSG_ASSERT_X, &request));
	NM_REQUIRE(nm_master_admit(&f, &request));
	block = publish_decode(f.state->block_intents[nt_holder_node].payload, true);
	NM_REQUIRE(block.body.acquire_decision.source_node == nt_holder_node);
	NM_REQUIRE(nc_stage(&f.state->block_intents[nt_holder_node].slot, &sent));
	NM_REQUIRE(nm_send(holder, RESOURCE_X_MSG_BLOCK_TO_N, &block));
	NM_REQUIRE(nc_callback(&sent));
	NM_REQUIRE(g1_empty_stream(holder));
	NM_REQUIRE(f.state->requests[nt_requester_node].phase == RESOURCE_X_MASTER_WAIT_BLOCKERS);
	NM_REQUIRE(f.state->grant_intent.slot.state == RESOURCE_X_INTENT_SLOT_EMPTY);
	return true;
}

static bool
g1_holder(int master, int requester, int mode)
{
	close(g1_control[0]);
	close(g1_post[0]);
	return nt_holder(master, requester, mode);
}

static void
g1_before_image(void)
{
	G1Observation note;
	ClusterPcmXWriterLedgerEntry *writer;
	char ack = 1;

	for (;;) {
		if (!nm_transfer(g1_control[0], &note, sizeof(note), false)) {
			UT_ASSERT(false);
			pg_re_throw();
		}
		UT_ASSERT_EQ(note.cut, g1_cut);
		UT_ASSERT_EQ(note.formation, nc_request.common.resource_formation);
		UT_ASSERT_EQ(note.sequence, nc_request.common.assertion_sequence);
		UT_ASSERT_EQ(
			memcmp(&note.assertion, &nc_request.common.logical_assertion, sizeof(note.assertion)),
			0);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(memcmp(g1_input.data, disk_shared.data, BLCKSZ), 0);
		writer = cluster_bufmgr_pcm_x_writer_find(&request_buf);
		UT_ASSERT(writer != NULL && writer->phase == PCM_X_WRITER_LEDGER_HANDOFF);
		if (!note.final) {
			g1_observations++;
			printf("# writer pending cut=%d source_result=%d attempt=" UINT64_FORMAT "\n", note.cut,
				   note.result, note.sequence);
		} else {
			UT_ASSERT(g1_observations != 0 || g1_cut == G1_VALID);
			UT_ASSERT_EQ(note.result, g1_cut == G1_HARD ? RESOURCE_X_APPLY_RECOVERY_BLOCKED
														: RESOURCE_X_APPLY_APPLIED);
		}
		if (!nm_transfer(g1_control[0], &ack, sizeof(ack), true)) {
			UT_ASSERT(false);
			pg_re_throw();
		}
		if (!note.final
			&& (note.cut == G1_TRANSPORT || note.cut == G1_OLD_ACK || note.cut == G1_COVERAGE)) {
			/* Subscription precedes the control ACK above. Only a SetLatch
			 * on the registered LMS proc can write this socket. */
			int count = note.cut == G1_TRANSPORT ? 2 : 1;

			for (int n = 0; n < count; n++) {
				if (!nm_transfer(g1_post[0], &g1_last_wake_us, sizeof(g1_last_wake_us), false)) {
					UT_ASSERT(false);
					pg_re_throw();
				}
				if (!g1_first_wake_us)
					g1_first_wake_us = g1_last_wake_us;
			}
		}
		if (note.final)
			break;
	}
	if (g1_cut == G1_HARD) {
		/* The source has no rejection frame. Observe an empty data stream,
		 * then cancel this caller while its real wait cleanup scope is active. */
		UT_ASSERT(g1_empty_stream(nc_image_fd));
		g1_cancelled = true;
		pg_re_throw();
	}
}

static bool
g1_requester(int master, int holder, int mode, int source, uint64 boot)
{
	ClusterPcmXWriterLedgerEntry *writer;
	ClusterPcmResourceXMasterState *state;
	unsigned char installed;

	close(g1_control[1]);
	close(g1_post[1]);
	rx_writer_start(1, 4);
	if (g1_cut != G1_VALID) {
		/* The incumbent's WAL belongs to this shared storage and database. */
		local_pi_writer.claim.identity.system_identifier = 123;
		local_pi_writer.claim.identity.storage_uuid[0] = 10;
		local_pi_writer.claim.database_incarnation = 12;
		local_pi_writer_ready = true;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	}
	nc_fd = master;
	nc_image_fd = holder;
	nc_mode = mode;
	nc_source_node = source;
	nc_source_boot = boot;
	input_grant.common.master_session_incarnation = 31;
	fake_gcs_master_node = 0;
	auth_observation_hook = nc_auth_peer;
	ordinary_delivery_transport = xt_deliver;
	nc_before_image = g1_before_image;
	memcpy(g1_input.data, disk_shared.data, BLCKSZ);
	writer = rx_prepare(NULL);
	nc_before_image = NULL;
	NM_REQUIRE(ordinary_sends == 1 && wc_legacy == 0 && disk_reads == 0);
	if (g1_cut == G1_HARD) {
		NM_REQUIRE(g1_cancelled && writer == NULL);
		NM_REQUIRE(request_buf.pcm_state == PCM_STATE_N && complete_commits == 0);
		NM_REQUIRE(memcmp(disk_shared.data, g1_input.data, BLCKSZ) == 0);
		NM_REQUIRE(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose
				   == RESOURCE_X_DELIVERY_ACQUIRE_WAIT_QUIET);
		NM_REQUIRE(cluster_pcm_own_flags_get(0) == 0);
		cluster_bufmgr_pcm_x_writer_exception_cleanup_all();
		NM_REQUIRE(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL);
	} else {
		if (g1_first_wake_us) {
			uint64 delivered = g1_host_time_us();

			NM_REQUIRE(delivered >= g1_last_wake_us && g1_last_wake_us >= g1_first_wake_us);
			printf("# writer cut=%d first_post_to_X_us=" UINT64_FORMAT
				   " last_post_to_X_us=" UINT64_FORMAT "\n",
				   g1_cut, delivered - g1_first_wake_us, delivered - g1_last_wake_us);
		}
		NM_REQUIRE(writer != NULL && wc_failures == 0 && !g1_cancelled);
		NM_REQUIRE(request_buf.pcm_state == PCM_STATE_X && complete_io_calls == 1);
		NM_REQUIRE(complete_broadcasts == 1);
		NM_REQUIRE(
			memcmp(disk_shared.data, nc_image.body.acquire_image.original_image.page_bytes, BLCKSZ)
			== 0);
		installed = (unsigned char)disk_shared.data[BLCKSZ - 16];
		NM_REQUIRE(xt_use_writer(writer, true));
		NM_REQUIRE((unsigned char)disk_shared.data[BLCKSZ - 16] == (installed ^ 0x7a));
		NM_REQUIRE((pg_atomic_read_u32(&request_buf.state) & BM_DIRTY) != 0);
		NM_REQUIRE(nc_requester_state(&state));
		NM_REQUIRE(xt_notice(master, state, true));
	}
	printf("# writer final cut=%d writes=%d cancelled=%d sends=%u disk_reads=%u\n", g1_cut,
		   writer != NULL, g1_cancelled, ordinary_sends, disk_reads);
	complete_idle();
	return true;
}

static void
g1_run(enum G1Cut cut)
{
	int rc = socketpair(AF_UNIX, SOCK_STREAM, 0, g1_control);

	UT_ASSERT_EQ(rc, 0);
	if (rc != 0)
		return;
	rc = socketpair(AF_UNIX, SOCK_STREAM, 0, g1_post);
	UT_ASSERT_EQ(rc, 0);
	if (rc != 0) {
		close(g1_control[0]);
		close(g1_control[1]);
		return;
	}
	g1_first_wake_us = g1_last_wake_us = 0;
	g1_cut = cut;
	g1_observations = 0;
	g1_cancelled = false;
	nt_source_mode = PCM_STATE_S;
	nt_keep_seed_bytes = true;
	nt_expect_retained_pair = cut != G1_VALID;
	nt_target_mode = PCM_STATE_X;
	nt_master_role = g1_master;
	nt_holder_role = g1_holder;
	nt_requester = g1_requester;
	nt_admit_current = g1_admit;
	nt_capture_current = g1_capture;
	nt_refused_current = g1_refusal;
	nt_run(0);
	close(g1_control[0]);
	close(g1_post[0]);
}

UT_TEST(writer_waits_for_original_transport)
{
	g1_run(G1_TRANSPORT);
}
UT_TEST(writer_waits_for_prior_ack)
{
	g1_run(G1_OLD_ACK);
}
UT_TEST(writer_waits_for_real_coverage)
{
	g1_run(G1_COVERAGE);
}
UT_TEST(writer_finishes_after_source_reobservation)
{
	g1_run(G1_REOBSERVE);
}
UT_TEST(source_refuses_and_writer_cancels_without_use)
{
	g1_run(G1_HARD);
}
UT_TEST(writer_uses_current_and_settles)
{
	g1_run(G1_VALID);
}

int
main(int argc, char **argv)
{
	if (argc == 2) {
		UT_PLAN(1);
		if (strcmp(argv[1], "transport") == 0)
			UT_RUN(writer_waits_for_original_transport);
		else if (strcmp(argv[1], "ack") == 0)
			UT_RUN(writer_waits_for_prior_ack);
		else if (strcmp(argv[1], "coverage") == 0)
			UT_RUN(writer_waits_for_real_coverage);
		else if (strcmp(argv[1], "reobserve") == 0)
			UT_RUN(writer_finishes_after_source_reobservation);
		else if (strcmp(argv[1], "hard") == 0)
			UT_RUN(source_refuses_and_writer_cancels_without_use);
		else if (strcmp(argv[1], "valid") == 0)
			UT_RUN(writer_uses_current_and_settles);
		else
			return 2;
		UT_DONE();
		return ut_failed_count != 0;
	}
	if (argc != 1)
		return 2;
	UT_PLAN(6);
	UT_RUN(writer_waits_for_original_transport);
	UT_RUN(writer_waits_for_prior_ack);
	UT_RUN(writer_waits_for_real_coverage);
	UT_RUN(writer_finishes_after_source_reobservation);
	UT_RUN(source_refuses_and_writer_cancels_without_use);
	UT_RUN(writer_uses_current_and_settles);
	UT_DONE();
	return ut_failed_count != 0;
}

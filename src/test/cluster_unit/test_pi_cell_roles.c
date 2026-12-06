/*-------------------------------------------------------------------------
 *
 * test_pi_cell_roles.c
 *	  Test past-image exchange between master, requester and holder.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_roles.c
 *
 * NOTES
 *	  The master, requester and holder exchange real frames in separate
 *	  host processes. Observe the PI while the source's settlement ACK is
 *	  staged.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_pcm_lock.h"

static bool observing;
static ResourceXApplyResult last_observed;
static unsigned observations;
static ResourceXApplyResult
observe_transport(const struct ClusterPcmOwnSnapshot *base, const char *page, bool standard,
				  const ClusterPageWalBindingV1 *wal)
{
	ResourceXApplyResult result
		= cluster_pcm_lock_resource_x_resident_image_preserved_layout(base, page, standard, wal);
	if (observing) {
		last_observed = result;
		observations++;
	}
	return result;
}

#define cluster_pcm_lock_resource_x_resident_image_preserved_layout observe_transport
#include "test_cluster_native_remote_x_fixture.inc"
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#undef cluster_pcm_lock_resource_x_resident_image_preserved_layout


static void
install_wal(void)
{
	if (nt_source_mode == PCM_STATE_X)
		(void)writeback_install_wal();
	else {
		local_pi_writer.claim.identity.system_identifier = 123;
		local_pi_writer.claim.identity.storage_uuid[0] = 10;
		local_pi_writer.claim.database_incarnation = 12;
		local_pi_writer_ready = true;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	}
}

static void
observe_original_pi(const ClusterPcmResourceXMasterState *state)
{
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
}

static void
receiving_identity(void)
{
	local_pi_writer.claim.identity.system_identifier = 123;
	local_pi_writer.claim.identity.storage_uuid[0] = 10;
	local_pi_writer.claim.database_incarnation = 12;
	local_pi_writer_ready = true;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
}

static bool
receiving_role(int master, int holder, int mode, int source, uint64 boot)
{
	ordinary_on_now = receiving_identity;
	return nt_target_mode == PCM_STATE_X ? xt_requester(master, holder, mode, source, boot)
										 : nc_parent_from(master, holder, mode, source, boot);
}

/* Observe the waiting caller in a forked copy of the actual still-borrowed
 * holder. Its parent completes the original send and settlement without
 * inheriting any probe reservations. All three callers stop before REQUEST. */
static bool check_waiters;
static int only_waiter = -1;
static unsigned initial_sends;
static uint64 pi_cell_wait_start;

static void
inspect_wait(void)
{
	printf("# waiting calls=%u result=%d new_requests=%u elapsed_us=" UINT64_FORMAT "\n",
		   observations, last_observed, ordinary_sends - initial_sends,
		   fake_pcm_clock_us - pi_cell_wait_start);
	UT_ASSERT(observations > 0 && last_observed == RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(ordinary_sends, initial_sends);
	UT_ASSERT(fake_pcm_clock_us - pi_cell_wait_start < ordinary_budget());
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	fflush(NULL);
	_exit(ut_current_failed ? 1 : 0);
}

static void
after_source_finish(void)
{
	xt_source_finished();
	if (!check_waiters)
		return;
	for (int profile = 0; profile < 3; ++profile) {
		if (only_waiter >= 0 && profile != only_waiter)
			continue;
		fflush(NULL);
		pid_t child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			uint64 token;
			uint64 generation = cluster_pcm_own_gen_get(0);
			uint32 header = request_header_lock(&request_buf);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(
							 0, generation, PCM_OWN_FLAG_GRANT_PENDING, &token),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, generation, token,
																 PCM_OWN_FLAG_GRANT_PENDING),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT(cluster_pcm_own_gen_bump_checked(0, &generation));
			UnlockBufHdr(&request_buf, header);
			MyBackendType = B_BACKEND;
			observing = true;
			cluster_trace_tx_identity = true;
			printf("# transport caller %d (0=disk-S 1=X 2=remote-image-S)\n", profile);
			initial_sends = ordinary_sends;
			pi_cell_wait_start = fake_pcm_clock_us;
			rx_on_wait = rl_on_wait = inspect_wait;
			ordinary_profile = profile == 0 ? 0 : profile == 1 ? 4 : 2;
			if (profile == 1)
				(void)rx_prepare(NULL);
			else
				(void)rl_run(NULL);
			printf("# caller %d left before expected wait, observations=%u result=%d flags=%u\n",
				   profile, observations, last_observed, cluster_pcm_own_flags_get(0));
			fflush(NULL);
			_exit(1);
		}
		if (child > 0)
			nm_wait_child(child);
	}
}

static void
run_roles(int mode, PcmState target)
{
	nt_source_mode = PCM_STATE_X;
	nt_target_mode = target;
	nt_keep_seed_bytes = true;
	nt_seed_holder = xt_seed;
	nt_source_finished = after_source_finish;
	nt_requester = receiving_role;
	nt_run(mode);
}

UT_TEST(remote_S_uses_first_image)
{
	run_roles(0, PCM_STATE_S);
}
UT_TEST(remote_X_uses_first_image)
{
	run_roles(0, PCM_STATE_X);
}
UT_TEST(remote_S_late_callback)
{
	run_roles(4, PCM_STATE_S);
}
UT_TEST(remote_X_late_callback)
{
	run_roles(4, PCM_STATE_X);
}

UT_TEST(three_requesters_wait_for_transport)
{
	check_waiters = true;
	run_roles(4, PCM_STATE_X);
}

UT_TEST(remote_S_exact_duplicate)
{
	run_roles(3, PCM_STATE_S);
}
UT_TEST(remote_X_exact_duplicate)
{
	run_roles(3, PCM_STATE_X);
}

int
main(int argc, char **argv)
{
	nt_install_source_wal = install_wal;
	nt_source_ack_staged = observe_original_pi;
	if (argc == 2) {
		if (strcmp(argv[1], "read") == 0)
			only_waiter = 0;
		else if (strcmp(argv[1], "x") == 0)
			only_waiter = 1;
		else if (strcmp(argv[1], "remote-s") == 0)
			only_waiter = 2;
		else
			return 2;
		UT_PLAN(1);
		UT_RUN(three_requesters_wait_for_transport);
		UT_DONE();
		return ut_failed_count != 0;
	}
	if (argc != 1)
		return 2;
	UT_PLAN(7);
	UT_RUN(remote_S_uses_first_image);
	UT_RUN(remote_X_uses_first_image);
	UT_RUN(remote_S_late_callback);
	UT_RUN(remote_X_late_callback);
	UT_RUN(remote_S_exact_duplicate);
	UT_RUN(remote_X_exact_duplicate);
	UT_RUN(three_requesters_wait_for_transport);
	UT_DONE();
	return ut_failed_count != 0;
}

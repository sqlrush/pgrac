/*-------------------------------------------------------------------------
 *
 * test_cluster_recovery_merge_seal.c
 *	  Cold readonly preflight of the merge module: foreign writer
 *	  generations that crashed without anyone sealing their input are
 *	  sealed by the founder (OPEN -> RECOVERY_REQUIRED, then the validated
 *	  tail), after every external admission and before the plan is
 *	  sealed; every refusal leaves no plan.
 *
 *	  The product source is compiled into this test.  Control roots, the
 *	  external fence, the recovery plan and the stream checks are fixtures
 *	  (test_cluster_recovery_merge_seal_boundary.h); nothing is written.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_recovery_merge_seal.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1
#define TEST_MERGE_CONFIRM_DELTA 1

#include "postgres.h"

#include <setjmp.h>
#include <stdarg.h>
#include <stdlib.h>
#include <time.h>

static int64 deadline_clock_ns = INT64CONST(1000000000);
static int64 deadline_clock_step_ns;
static bool deadline_clock_failed;
static unsigned deadline_monotonic_reads;
static void (*deadline_source_hook)(void);

static int
deadline_clock_gettime(clockid_t clock, struct timespec *out)
{
	if (clock == CLOCK_MONOTONIC) {
		deadline_monotonic_reads++;
		if (deadline_clock_failed) {
			errno = EIO;
			return -1;
		}
	}
	out->tv_sec = deadline_clock_ns / INT64CONST(1000000000);
	out->tv_nsec = deadline_clock_ns % INT64CONST(1000000000);
	deadline_clock_ns += deadline_clock_step_ns;
	return 0;
}

/* Every ereport of the module lands in the fixture; ERROR and above jump
 * back to the test (see the boundary). */
static void test_ereport_begin(int elevel);
static void test_ereport_end(void);

#undef ereport
#define ereport(elevel, ...)                                                                       \
	do {                                                                                           \
		test_ereport_begin(elevel);                                                                \
		(void)(__VA_ARGS__);                                                                       \
		test_ereport_end();                                                                        \
	} while (0)

#define clock_gettime deadline_clock_gettime
#define TEST_MERGE_DEADLINE 1
#include "../../backend/cluster/cluster_recovery_merge.c"
#undef clock_gettime

#include "unit_test.h"

UT_DEFINE_GLOBALS();

void
ExceptionalCondition(const char *condition_name, const char *file_name, int line_number)
{
	printf("# unexpected Assert: %s at %s:%d\n", condition_name, file_name, line_number);
	abort();
}

#include "test_cluster_recovery_merge_seal_boundary.h"

#ifndef TEST_CLUSTER_CONFIRM_OWNER_BRIDGE
/* This isolated merge plan never initiates a Startup debt transfer. */
bool
ClusterColdRecoveryDebtCollectingV2(const ClusterRecoveryDebtTransferV2 *transfer)
{
	abort();
}
#endif

#include "test_cluster_recovery_merge_cold_fixture.h"

/* A refusal leaves no plan.  The preflight's own refusals release every
 * member first; the projection's refusal (53RA3) exits the process with
 * them, which releases what the startup process holds. */
static void
expect_refused_by(ClusterRecoveryFencePlan **plan, int sqlstate, const char *detail, bool released)
{
	ClusterMergeEngage engage = CLUSTER_MERGE_NO_NO_PLAN;

	UT_ASSERT(!preflight(plan, &engage));
	UT_ASSERT(*plan == NULL);
	UT_ASSERT_EQ(last_sqlstate, sqlstate);
	if (strstr(last_detail, detail) == NULL) {
		printf("# detail \"%s\" lacks \"%s\"\n", last_detail, detail);
		UT_ASSERT(false);
	}
	if (released)
		UT_ASSERT_EQ(formations_destroyed, formations_built);
}

static void
expect_refused(ClusterRecoveryFencePlan **plan, int sqlstate, const char *detail)
{
	expect_refused_by(plan, sqlstate, detail, true);
}

static int
event_at(const char *what, bool last)
{
	const char *at = NULL;
	const char *p = events;

	while ((p = strstr(p, what)) != NULL) {
		at = p;
		if (!last)
			break;
		p++;
	}
	return at == NULL ? -1 : (int)(at - events);
}

static bool
origin_root(const ClusterRecoveryFencePlan *plan, uint16 tid, ClusterControlRootSnapshot *root,
			ClusterControlRootReadToken *token)
{
	for (uint16 i = 0; i < cluster_recovery_merge_fence_plan_origin_count(plan); i++) {
		uint16 origin;

		if (cluster_recovery_merge_fence_plan_origin(plan, i, &origin, root, token)
			&& origin == tid)
			return true;
	}
	return false;
}

/* The plan holds the root each origin has now. */
static void
expect_origin_sealed(const ClusterRecoveryFencePlan *plan, uint16 tid)
{
	ClusterControlRootSnapshot root;
	ClusterControlRootReadToken token;

	UT_ASSERT(origin_root(plan, tid, &root, &token));
	UT_ASSERT_EQ(root.lifecycle, CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED);
	UT_ASSERT_EQ(root.root_flags & REQUIRED_FLAGS, REQUIRED_FLAGS);
	UT_ASSERT_EQ(memcmp(&root, &roots[tid], sizeof(root)), 0);
	UT_ASSERT_EQ(memcmp(&token, &tokens[tid], sizeof(token)), 0);
	UT_ASSERT_EQ(plan->start_lsn[tid], redo[tid]);
}

/* As if the serial set were held: the commit re-projects and must agree. */
static bool
commit_as_held(ClusterRecoveryFencePlan *plan)
{
	bool committed;

	plan->serial_held = true;
	plan->serial_guards.count = plan->origin_count;
	plan->retention_pin = (ClusterWalRetentionPin *)&pin_obj;
	fatal_armed = true;
	if (setjmp(fatal_jump) != 0)
		committed = false;
	else
		committed = cluster_recovery_merge_commit_plan_nowait(plan);
	fatal_armed = false;
	plan->serial_held = false;
	plan->serial_guards.count = 0;
	plan->retention_pin = NULL;
	return committed;
}

/*
 * After every instance failed, generations that crashed while OPEN are
 * sealed by the founder: input first, then the validated tail, only after
 * every origin's external admission.  The plan then carries the sealed
 * roots and the native redo proven for them, and a later commit agrees.
 */
UT_TEST(test_open_generations_are_sealed_after_admission)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	make_open(3);
	expect_engaged(&plan);
	if (plan == NULL)
		return;
	UT_ASSERT_EQ(open_calls[2], 1);
	UT_ASSERT_EQ(tail_calls[2], 1);
	UT_ASSERT_EQ(open_calls[3], 1);
	UT_ASSERT_EQ(tail_calls[3], 1);
	UT_ASSERT_EQ(open_calls[4] + tail_calls[4], 0);
	UT_ASSERT(event_at("admit:", true) >= 0);
	UT_ASSERT(event_at("admit:", true) < event_at("open:", false));
	UT_ASSERT(strstr(events, "open:2;tail:2;read:2;open:3;tail:3;read:3;") != NULL);
	UT_ASSERT_EQ(plan->origin_count, 3);
	expect_origin_sealed(plan, 2);
	expect_origin_sealed(plan, 3);
	expect_origin_sealed(plan, 4);
	UT_ASSERT_EQ(plan->start_lsn[1], OWN_REDO);
	UT_ASSERT(commit_as_held(plan));
	cluster_recovery_merge_fence_plan_destroy(&plan);
	UT_ASSERT(plan == NULL);
}

/*
 * Restart after a failed cold recovery: one generation is fully sealed,
 * one lost its sealer before the tail, one was never sealed.  Each gets
 * exactly what it lacks.  The workers' stream verdict from before the seal
 * (no tail yet: unreadable) is not reused.
 */
UT_TEST(test_partial_seal_resumes)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_sealed_without_tail(3);
	make_open(4);
	pool_present = true;
	pool.stream_verdict[2] = CLUSTER_RECOVERY_STREAM_OK;
	pool.stream_verdict[3] = CLUSTER_RECOVERY_STREAM_UNREADABLE;
	pool.stream_verdict[4] = CLUSTER_RECOVERY_STREAM_OK;
	expect_engaged(&plan);
	if (plan == NULL)
		return;
	UT_ASSERT_EQ(open_calls[2] + tail_calls[2], 0);
	UT_ASSERT_EQ(open_calls[3], 0);
	UT_ASSERT_EQ(tail_calls[3], 1);
	UT_ASSERT_EQ(open_calls[4], 1);
	UT_ASSERT_EQ(tail_calls[4], 1);
	UT_ASSERT(revalidate_calls[3] >= 1);
	expect_origin_sealed(plan, 2);
	expect_origin_sealed(plan, 3);
	expect_origin_sealed(plan, 4);
	UT_ASSERT(commit_as_held(plan));
	cluster_recovery_merge_fence_plan_destroy(&plan);
}

/* An admission that is no longer current refuses before any root changes. */
UT_TEST(test_stale_admission_refuses_before_any_seal)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	make_open(4);
	fence_current[4] = false;
	expect_refused(&plan, ERRCODE_CLUSTER_EXTERNAL_FENCE_UNAVAILABLE, "stage seal");
	UT_ASSERT_EQ(open_calls[2] + open_calls[4] + tail_calls[2] + tail_calls[4], 0);
	UT_ASSERT_EQ(formations_built, 3);
}

/* A failed transition refuses with no plan; later origins are not sealed. */
UT_TEST(test_seal_failure_refuses)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	make_open(3);
	make_open(4);
	open_result[3] = CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "input seal");
	UT_ASSERT_EQ(tail_calls[2], 1);
	UT_ASSERT_EQ(tail_calls[3], 0);
	UT_ASSERT_EQ(open_calls[4] + tail_calls[4], 0);

	fixture();
	make_open(2);
	tail_result[2] = CLUSTER_CONTROL_ROOT_IO_ERROR;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "tail seal");
	UT_ASSERT_EQ(open_calls[2], 1);
	UT_ASSERT_EQ(roots[2].lifecycle, CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED);
}

/* Both transitions reported success, but the root read back lacks the
 * recovered bound; and another founder recovered a generation while this
 * one sealed, so the merge set changed under the plan -- refused rather
 * than shrunk. */
UT_TEST(test_seal_outcome_is_checked)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	readback_cleared[2] = CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "sealed read-back");

	fixture();
	make_open(2);
	recover_on_open[2] = 3;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "set of crashed generations");
	UT_ASSERT_EQ(tail_calls[2], 1);
}

/* An OPEN generation without a checkpoint cannot be sealed: refused
 * before any external admission is requested. */
UT_TEST(test_unsealable_open_refused_before_admission)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(3);
	roots[3].root_flags &= ~CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID;
	tokens[3].root_flags = roots[3].root_flags;
	expect_refused(&plan, ERRCODE_CLUSTER_EXTERNAL_FENCE_UNAVAILABLE, "root-lifecycle");
	UT_ASSERT_EQ(formations_built, 0);
	UT_ASSERT_EQ(open_calls[3], 0);

	/* A recovery-required root with a tail but no recovered bound is no
	 * shape a publisher produces. */
	fixture();
	roots[2].root_flags &= ~CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	tokens[2].root_flags = roots[2].root_flags;
	expect_refused(&plan, ERRCODE_CLUSTER_EXTERNAL_FENCE_UNAVAILABLE, "root-lifecycle");
	UT_ASSERT_EQ(formations_built, 0);
}

/* A generation another founder recovered meanwhile leaves the plan. */
UT_TEST(test_recovered_candidate_leaves_the_plan)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	roots[3].lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	tokens[3].lifecycle = roots[3].lifecycle;
	make_open(4);
	expect_engaged(&plan);
	if (plan == NULL)
		return;
	UT_ASSERT_EQ(plan->origin_count, 2);
	UT_ASSERT_EQ(plan->replay_thread_bitmap[0], 11);
	UT_ASSERT_EQ(source_calls[3], 0);
	UT_ASSERT_EQ(open_calls[3] + tail_calls[3], 0);
	expect_origin_sealed(plan, 4);
	UT_ASSERT(commit_as_held(plan));
	cluster_recovery_merge_fence_plan_destroy(&plan);
}

/*
 * The projection defers what needs a seal: an unsealed generation keeps
 * its place without a start and without a source proof; one with no
 * validated tail is not stream-checked yet.  A peer seen alive still
 * refuses, and the unshared profile is unchanged.
 */
UT_TEST(test_projection_defers_unsealed_inputs)
{
	uint64 bitmap[2] = { 0, 0 };
	XLogRecPtr starts[CLUSTER_WAL_STATE_SLOT_COUNT + 1] = { 0 };

	fixture();
	make_open(2);
	make_sealed_without_tail(3);
	fatal_armed = true;
	if (setjmp(fatal_jump) != 0) {
		printf("# unexpected FATAL: %s\n", last_detail);
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(cluster_recovery_merge_project_readonly(1, OWN_REDO, bitmap, starts),
				 CLUSTER_MERGE_ENGAGE);
	fatal_armed = false;
	UT_ASSERT_EQ(bitmap[0], 15);
	UT_ASSERT_EQ(starts[2], InvalidXLogRecPtr);
	UT_ASSERT_EQ(starts[3], InvalidXLogRecPtr);
	UT_ASSERT_EQ(starts[4], 0x800);
	UT_ASSERT_EQ(source_calls[2] + source_calls[3], 0);
	UT_ASSERT_EQ(revalidate_calls[2], 1);
	UT_ASSERT_EQ(revalidate_calls[3], 0);

	fixture();
	make_open(2);
	pool_present = true;
	pool.stream_verdict[4] = CLUSTER_RECOVERY_STREAM_SKIPPED;
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		(void)cluster_recovery_merge_project_readonly(1, OWN_REDO, bitmap, starts);
		fatal_armed = false;
		UT_ASSERT(false);
	}
	UT_ASSERT(strstr(last_detail, "thread 4 stream SKIPPED") != NULL);

	fixture();
	make_open(2);
	cluster_shared_config = false;
	memset(starts, 0, sizeof(starts));
	fatal_armed = true;
	if (setjmp(fatal_jump) != 0) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(cluster_recovery_merge_project_readonly(1, OWN_REDO, bitmap, starts),
				 CLUSTER_MERGE_ENGAGE);
	fatal_armed = false;
	UT_ASSERT_EQ(starts[2], 0x800);
	UT_ASSERT_EQ(source_calls[2], 0);
}

/* What the seal produced is proven like any sealed input: a native redo
 * past the validated tail refuses after the seal, with no plan. */
UT_TEST(test_sealed_input_is_proven)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	redo[2] = 0x1800;
	expect_refused_by(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "native checkpoint", false);
	UT_ASSERT_EQ(open_calls[2], 1);
	UT_ASSERT_EQ(tail_calls[2], 1);

	/* Flags claiming a tail without one prove no start: nothing to seal,
	 * still refused. */
	fixture();
	roots[2].tail_tli = 0;
	roots[2].validated_tail_lsn_exclusive = 0;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "prove every redo start");
	UT_ASSERT_EQ(open_calls[2] + tail_calls[2] + source_calls[2], 0);
}

/* Unsafe-FPW history still refuses before anything is sealed. */
UT_TEST(test_unsafe_history_refused_before_seal)
{
	ClusterRecoveryFencePlan *plan;

	fixture();
	make_open(2);
	roots[2].root_flags |= CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF;
	tokens[2].root_flags = roots[2].root_flags;
	expect_refused(&plan, ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED, "full_page_writes=off");
	UT_ASSERT_EQ(formations_built, 0);
	UT_ASSERT_EQ(open_calls[2], 0);
}

UT_TEST(test_no_plan_refusal_identifies_snapshot_and_output_cut)
{
	ClusterRecoveryFencePlan *plan = NULL;
	ClusterMergeEngage engage;

	fixture();
	plan_snapshot_available = true;
	last_plan_log_detail[0] = '\0';
	census.failed = census.generated = true;
	UT_ASSERT(preflight(&plan, &engage));
	UT_ASSERT_EQ(engage, CLUSTER_MERGE_NO_NO_PLAN);
	UT_ASSERT(plan == NULL && events[0] == '\0');
	UT_ASSERT(strstr(last_plan_log_detail, "predicate=PLAN_FAILED") != NULL);
	UT_ASSERT(strstr(last_plan_log_detail, "generated=1") != NULL);

	fixture();
	last_plan_log_detail[0] = '\0';
	plan_snapshot_available = false;
	UT_ASSERT(preflight(&plan, &engage));
	plan_snapshot_available = true;
	UT_ASSERT_EQ(engage, CLUSTER_MERGE_NO_NO_PLAN);
	UT_ASSERT(plan == NULL && events[0] == '\0');
	UT_ASSERT(strstr(last_plan_log_detail, "predicate=PLAN_SNAPSHOT_UNAVAILABLE") != NULL);

	fixture();
	last_plan_log_detail[0] = '\0';
	UT_ASSERT_EQ(cluster_recovery_merge_preflight_readonly(1, 100, NULL),
		CLUSTER_MERGE_NO_NO_PLAN);
	UT_ASSERT(strstr(last_plan_log_detail, "predicate=PLAN_OUTPUT_NOT_EMPTY") != NULL);
	UT_ASSERT(strstr(last_plan_log_detail, "output_null=1") != NULL);
	UT_ASSERT(events[0] == '\0');

	plan = malloc(1);
	UT_ASSERT(plan != NULL);
	{
		ClusterRecoveryFencePlan *original = plan;

		last_plan_log_detail[0] = '\0';
		UT_ASSERT_EQ(cluster_recovery_merge_preflight_readonly(1, 100, &plan),
			CLUSTER_MERGE_NO_NO_PLAN);
		UT_ASSERT(plan == original);
		UT_ASSERT(strstr(last_plan_log_detail, "output_null=0") != NULL);
		UT_ASSERT(events[0] == '\0');
	}
	free(plan);
}

UT_TEST(test_pre2_preflight_uses_cold_cohort_and_prior_writer_needs)
{
	ClusterRecoveryFencePlan *plan = NULL;

	fixture();
	expect_engaged(&plan);
	UT_ASSERT_EQ(cold_formations_built, NODES - 1);
	UT_ASSERT_EQ(online_formations_built, 0);
	UT_ASSERT_EQ(cold_needs_built, NODES - 1);
	UT_ASSERT_EQ(online_needs_built, 0);
	cluster_recovery_merge_fence_plan_destroy(&plan);
	UT_ASSERT_EQ(formations_destroyed, formations_built);
}

UT_TEST(test_pre2_need_set_refusal_reports_original_provider_predicate)
{
	const char *predicates[] = {
		"CONTROL_ROOT_CAPABILITY_UNAVAILABLE",
		"ROOT_FENCING_PROVIDER_INACTIVE"
	};

	for (unsigned n = 0; n < lengthof(predicates); n++) {
		ClusterRecoveryFencePlan *plan = NULL;
		char detail[128];

		fixture();
		cold_need_result = PGRAC_EXTERNAL_FENCE_NEED_SET_CAPABILITY_UNAVAILABLE;
		cold_need_predicate = predicates[n];
		snprintf(detail, sizeof(detail), "predicate=%s", predicates[n]);
		expect_refused(&plan, ERRCODE_CLUSTER_EXTERNAL_FENCE_UNAVAILABLE, detail);
		UT_ASSERT(strstr(last_detail, "stage need-set") != NULL);
		UT_ASSERT_EQ(cold_needs_built, 1);
		UT_ASSERT_EQ(formations_destroyed, NODES - 1);
	}
	cold_need_result = PGRAC_EXTERNAL_FENCE_NEED_SET_OK;
	cold_need_predicate = "NONE";
}

UT_TEST(test_commit_trace_identifies_original_snapshot_refusal_without_committing)
{
	const char *stages[] = { "stage=commit_root_token", "stage=commit_start_lsn",
							"stage=revalidate_formation" };

	for (unsigned enabled = 0; enabled < 3; enabled++)
		for (unsigned fault = 0; fault < lengthof(stages); fault++) {
			ClusterRecoveryFencePlan *plan;

			fixture();
			expect_engaged(&plan);
			if (plan == NULL)
				return;
			if (fault == 0)
				tokens[2].root_publish_seq++;
			if (fault == 1)
				plan->start_lsn[2]++;
			if (fault == 2)
				fence_current[2] = false;
			cluster_trace_control_config = enabled;
			CritSectionCount = enabled == 2;
			cold_fence_logs = 0;
			cold_fence_log[0] = '\0';
			UT_ASSERT(!commit_as_held(plan));
			UT_ASSERT(!plan->committed);
			UT_ASSERT_EQ(cold_fence_logs, enabled == 1);
			if (enabled == 1) {
				UT_ASSERT(strstr(cold_fence_log, stages[fault]) != NULL);
				UT_ASSERT(strstr(cold_fence_log, "origin_thread=2") != NULL);
			}
			UT_ASSERT_EQ(open_calls[2] + tail_calls[2], 0);
			cluster_trace_control_config = false;
			CritSectionCount = 0;
			cluster_recovery_merge_fence_plan_destroy(&plan);
		}
}

/* The final FATAL can copy the original failed comparison even when tracing
 * is OFF or allocation/logging is forbidden in a critical section. */
UT_TEST(test_commit_refusal_retains_exact_field_and_first_result)
{
	const char *fields[] = { "file_txn_seq",
							 "root_publish_seq",
							 "checkpoint_tli",
							 "validated_tail_lsn_exclusive",
							 "start_lsn",
							 "root_lineage_seq",
							 "replay_thread_bitmap[1]",
							 "foreign_origin_bitmap[1]" };
	for (unsigned fault = 0; fault < lengthof(fields); fault++) {
		ClusterRecoveryFencePlan *plan;
		char first[512];
		fixture();
		expect_engaged(&plan);
		if (plan == NULL)
			return;
		cluster_trace_control_config = false;
		CritSectionCount = 1;
		cold_fence_logs = 0;
		UT_ASSERT_EQ(strlen(cluster_recovery_merge_fence_plan_refusal_v1(plan)), 0);
		if (fault == 0)
			tokens[2].file_txn_seq++;
		if (fault == 1)
			tokens[2].root_publish_seq++;
		if (fault == 2)
			roots[2].checkpoint_tli++;
		if (fault == 3)
			roots[2].validated_tail_lsn_exclusive++;
		if (fault == 4)
			plan->start_lsn[2]++;
		if (fault == 5)
			tokens[2].root_lineage_seq++;
		if (fault == 6)
			plan->replay_thread_bitmap[1] ^= 1;
		if (fault == 7)
			plan->foreign_origin_bitmap[1] ^= 1;
		UT_ASSERT(!commit_as_held(plan));
		UT_ASSERT(!plan->committed);
		snprintf(first, sizeof(first), "%s", cluster_recovery_merge_fence_plan_refusal_v1(plan));
		UT_ASSERT(strstr(first, fields[fault]) != NULL);
		UT_ASSERT(strstr(first, fault < 6 ? "origin_thread=2" : "origin_thread=0") != NULL);
		UT_ASSERT(strstr(first, "expected=") != NULL);
		UT_ASSERT(strstr(first, "observed=") != NULL);
		UT_ASSERT_EQ(cold_fence_logs, 0);
		/* A cleanup/second refusal must not replace the original cause. */
		plan->sealed = false;
		UT_ASSERT(!cluster_recovery_merge_commit_plan_nowait(plan));
		UT_ASSERT_EQ(strcmp(first, cluster_recovery_merge_fence_plan_refusal_v1(plan)), 0);
		CritSectionCount = 0;
		cluster_recovery_merge_fence_plan_destroy(&plan);
	}
	UT_ASSERT_EQ(strlen(cluster_recovery_merge_fence_plan_refusal_v1(NULL)), 0);
}

#include "test_cluster_recovery_merge_deadline.h"
#include "test_cluster_recovery_merge_suspend.h"
#include "test_cluster_recovery_merge_confirm_delta.h"

int
main(void)
{
	UT_PLAN(43);
	UT_RUN(test_confirmation_read_expiry_and_later_receipt_failure_prevent_resume);
	UT_RUN(test_confirmation_chain_never_changes_typed_owner_or_uses_revoked_receipts);
	UT_RUN(test_publishing_phase_is_not_final_install_or_resume_authority);
	UT_RUN(test_prior_confirm_recheck_uses_chain_tip_without_replaying_or_rebasing);
	UT_RUN(test_confirm_current_follows_exact_writer_phase_without_changing_baseline);
	UT_RUN(test_confirm_delta_carries_exact_tokens_to_resume_but_origin_stays_original);
	UT_RUN(test_confirm_delta_requires_original_final_proof_and_rejects_other_token_changes);
	UT_RUN(test_suspended_held_current_never_reads_root_or_grants_serial);
	UT_RUN(test_suspended_held_current_failure_is_sticky_without_metadata_io);
	UT_RUN(test_suspended_held_current_does_not_replace_full_source_check);
	UT_RUN(test_suspend_barrier_reads_original_root_token_native_cut_and_deadline);
	UT_RUN(test_suspend_current_inside_cf_barrier_has_no_ir_and_resume_requires_cf_release);
	UT_RUN(test_resume_late_grant_keeps_ir_debt_but_cannot_deliver_authority);
	UT_RUN(test_suspend_zero_budget_is_same_episode_with_no_deadline_renewal);
	UT_RUN(test_suspend_actor_loss_or_late_metadata_read_revokes_original_episode);
	UT_RUN(test_suspend_keeps_original_pin_and_proofs_until_resume);
	UT_RUN(test_suspend_source_drift_is_sticky_and_never_rebaselines);
	UT_RUN(test_suspend_expiry_cannot_be_renewed_by_reload_or_resume);
	UT_RUN(test_suspend_requires_exact_ir_release_and_keeps_cleanup_debt);
	UT_RUN(test_suspend_rejects_foreign_episode_and_preserves_old_release);
	UT_RUN(test_commit_refusal_retains_exact_field_and_first_result);
	UT_RUN(test_commit_trace_identifies_original_snapshot_refusal_without_committing);
	UT_RUN(test_pre2_need_set_refusal_reports_original_provider_predicate);
	UT_RUN(test_pre2_preflight_uses_cold_cohort_and_prior_writer_needs);
	UT_RUN(test_no_plan_refusal_identifies_snapshot_and_output_cut);
	UT_RUN(test_open_generations_are_sealed_after_admission);
	UT_RUN(test_partial_seal_resumes);
	UT_RUN(test_stale_admission_refuses_before_any_seal);
	UT_RUN(test_seal_failure_refuses);
	UT_RUN(test_seal_outcome_is_checked);
	UT_RUN(test_unsealable_open_refused_before_admission);
	UT_RUN(test_recovered_candidate_leaves_the_plan);
	UT_RUN(test_projection_defers_unsealed_inputs);
	UT_RUN(test_sealed_input_is_proven);
	UT_RUN(test_unsafe_history_refused_before_seal);
	UT_RUN(test_cold_deadline_never_resnapshots_after_preflight);
	UT_RUN(test_cold_deadline_zero_keeps_one_complete_attempt);
	UT_RUN(test_cold_deadline_first_projection_runs_before_expiry_refusal);
	UT_RUN(test_cold_deadline_post_seal_projection_cannot_renew_budget);
	UT_RUN(test_cold_deadline_bounds_waitable_owner_budgets);
	UT_RUN(test_cold_deadline_ir_acquire_keeps_independent_release_budget);
	UT_RUN(test_cold_deadline_commit_rechecks_after_projection);
	UT_RUN(test_cold_deadline_clock_failure_is_explicit_refusal);
	UT_DONE();
	return ut_failed_count != 0;
}

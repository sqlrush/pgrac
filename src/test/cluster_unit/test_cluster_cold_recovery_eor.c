/* Original Startup handoff, with process-exit and allocation owners bounded. */
#include "postgres.h"
#include <setjmp.h>
#include "access/xlogrecovery.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_recovery_census.h"
#include "cluster/cluster_recovery_debt_internal.h"
#include "cluster/cluster_page_online_plan.h"
#include "storage/ipc.h"
#include "utils/resowner.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();

static ClusterColdTypedV1 attempts[2];
static ClusterColdTypedV1 *cluster_recovery_cold_inputs;
static struct ClusterRecoveryStartV1 *cluster_recovery_cold_start;
static pg_on_exit_callback exit_callback;
static Datum exit_arg;
static unsigned registrations, cancellations, destructions;
static bool fatal_armed;
static jmp_buf fatal_jump;

/* The EOR consumer receives an opaque fence from the replay owner. */
static uint64 fence_cookie;
static bool fence_current;
static unsigned fence_checks;
static bool observation_open, checkpoint_revoked, accept_handoff;
static unsigned handoffs, record_frees, start_frees;
static ClusterRecoveryDebtRecordRootsV2 original_records[2];
typedef struct ClusterColdCtrcPageProgressV1 ClusterColdCtrcPageProgressV1;

static void cluster_recovery_cold_observation_close(struct ClusterRecoveryStartV1 *start);

/* This isolated phase has never acquired the recovery namespace lock. */
static void
cluster_recovery_relmap_release(int code, Datum arg)
{
	UT_ASSERT(code == 0 && arg == (Datum)0);
}

#include "test_cluster_cold_eor_inputs.inc"

static struct ClusterRecoveryStartV1 original_start;

bool
cluster_recovery_merge_fence_plan_tx_current_v1(ClusterRecoveryFencePlan *plan,
												const ClusterWalSourceRef *source)
{
	UT_ASSERT(source == NULL);
	fence_checks++;
	return fence_current && plan == (ClusterRecoveryFencePlan *)&fence_cookie;
}

void
ExceptionalCondition(const char *condition_name, const char *file_name, int line_number)
{
	printf("# unexpected Assert: %s at %s:%d\n", condition_name, file_name, line_number);
	abort();
}

bool
errstart(int elevel, const char *domain)
{
	(void)domain;
	UT_ASSERT_EQ(elevel, FATAL);
	return true;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

int
errmsg(const char *fmt, ...)
{
	(void)fmt;
	return 0;
}

void
errfinish(const char *filename, int lineno, const char *funcname)
{
	(void)filename;
	(void)lineno;
	(void)funcname;
	if (!fatal_armed)
		abort();
	longjmp(fatal_jump, 1);
}

void
before_shmem_exit(pg_on_exit_callback function, Datum arg)
{
	UT_ASSERT(exit_callback == NULL);
	exit_callback = function;
	exit_arg = arg;
	registrations++;
}

void
cancel_before_shmem_exit(pg_on_exit_callback function, Datum arg)
{
	UT_ASSERT(exit_callback == function && exit_arg == arg);
	exit_callback = NULL;
	cancellations++;
}

void
cluster_cold_typed_destroy_v1(ClusterColdTypedV1 **typed)
{
	if (*typed != NULL) {
		UT_ASSERT(*typed == &attempts[0] || *typed == &attempts[1]);
		UT_ASSERT((*typed)->inputs == NULL);
		UT_ASSERT(cluster_recovery_cold_start == NULL);
		destructions++;
		*typed = NULL;
	}
}

/* Only the original EOR/exit owner is under test. The checkpoint owner
 * decides whether to accept the handoff; its separate suite tests that decision. */
static void
cluster_recovery_cold_observation_close(struct ClusterRecoveryStartV1 *start)
{
	UT_ASSERT(start == &original_start && start == cluster_recovery_cold_start);
	UT_ASSERT_EQ(start_frees, 0);
	observation_open = false;
}

void
cluster_recovery_checkpoint_revoke_v1(const struct ClusterRecoveryStartV1 *start)
{
	UT_ASSERT(start == &original_start && start == cluster_recovery_cold_start);
	UT_ASSERT(!checkpoint_revoked);
	checkpoint_revoked = true;
}

bool
cluster_recovery_checkpoint_handoff_v1(const struct ClusterRecoveryStartV1 *start)
{
	UT_ASSERT(start == &original_start && start == cluster_recovery_cold_start);
	UT_ASSERT(!observation_open && !start->revoked && !checkpoint_revoked);
	UT_ASSERT(start->inputs == cluster_recovery_cold_inputs);
	UT_ASSERT(start->debt_start.records == original_records && record_frees == 0);
	handoffs++;
	return accept_handoff;
}

void
pfree(void *pointer)
{
	UT_ASSERT(cluster_recovery_cold_start == &original_start);
	UT_ASSERT(checkpoint_revoked && original_start.revoked && !observation_open);
	UT_ASSERT_EQ(destructions, 0);
	if (pointer == original_records) {
		UT_ASSERT_EQ(start_frees, 0);
		record_frees++;
	} else {
		UT_ASSERT(pointer == &original_start);
		UT_ASSERT_EQ(record_frees, original_start.debt_start.records != NULL ? 1 : 0);
		start_frees++;
	}
}

static void
reset(void)
{
	UT_ASSERT(cluster_recovery_cold_inputs == NULL && exit_callback == NULL);
	MemSet(attempts, 0, sizeof(attempts));
	registrations = cancellations = destructions = 0;
	MemSet(&original_start, 0, sizeof(original_start));
	attempts[0].tx_fence = attempts[1].tx_fence = (ClusterRecoveryFencePlan *)&fence_cookie;
	fence_current = accept_handoff = true;
	observation_open = checkpoint_revoked = false;
	fence_checks = handoffs = record_frees = start_frees = 0;
	fatal_armed = false;
}

UT_TEST(test_original_inputs_survive_replay_and_transfer_read_only)
{
	ClusterColdTypedV1 *input = &attempts[0];
	EndOfWalRecoveryInfo result = {0};
	const ClusterColdTypedV1 *borrowed;

	reset();
	input->xid_next_after_redo = UINT64CONST(0x100000020);
	cluster_recovery_cold_inputs_retain(&input);
	UT_ASSERT(input == NULL);
	UT_ASSERT_EQ(registrations, 1);
	UT_ASSERT_EQ(destructions, 0);
	cluster_recovery_cold_inputs_handoff(&result);
	borrowed = result.cluster_cold_inputs;
	UT_ASSERT(borrowed == &attempts[0]);
	UT_ASSERT_EQ(borrowed->xid_next_after_redo, UINT64CONST(0x100000020));
	UT_ASSERT(borrowed->tt_base == NULL && borrowed->tt_after_redo == NULL);
	UT_ASSERT_EQ(destructions, 0);
	ClusterReleaseColdRecoveryInputs(&result);
	UT_ASSERT(result.cluster_cold_inputs == NULL);
	UT_ASSERT_EQ(destructions, 1);
	UT_ASSERT_EQ(cancellations, 1);
	ClusterReleaseColdRecoveryInputs(&result);
	UT_ASSERT_EQ(destructions, 1);
	UT_ASSERT_EQ(cancellations, 1);
}

UT_TEST(test_exit_before_eor_releases_retained_attempt)
{
	ClusterColdTypedV1 *input = &attempts[0];
	pg_on_exit_callback cleanup;

	reset();
	cluster_recovery_cold_inputs_retain(&input);
	cleanup = exit_callback;
	exit_callback = NULL; /* Native exit pops the registered callback first. */
	cleanup(1, exit_arg);
	UT_ASSERT(cluster_recovery_cold_inputs == NULL);
	UT_ASSERT_EQ(destructions, 1);
	UT_ASSERT_EQ(cancellations, 0);
}

UT_TEST(test_second_attempt_cannot_replace_original_inputs)
{
	ClusterColdTypedV1 *first = &attempts[0];
	ClusterColdTypedV1 *second = &attempts[1];
	EndOfWalRecoveryInfo result = {0};

	reset();
	cluster_recovery_cold_inputs_retain(&first);
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		cluster_recovery_cold_inputs_retain(&second);
		UT_ASSERT(false);
	}
	fatal_armed = false;
	UT_ASSERT(second == &attempts[1]);
	UT_ASSERT_EQ(registrations, 1);
	UT_ASSERT_EQ(destructions, 0);
	cluster_recovery_cold_inputs_handoff(&result);
	UT_ASSERT(result.cluster_cold_inputs == &attempts[0]);
	ClusterReleaseColdRecoveryInputs(&result);
}

UT_TEST(test_live_read_scope_cannot_cross_resource_owner_lifetime)
{
	ClusterColdTypedV1 *input = &attempts[0];

	reset();
	input->inputs = (struct ClusterWalInputsV1 *)&attempts[1];
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		cluster_recovery_cold_inputs_retain(&input);
		UT_ASSERT(false);
	}
	fatal_armed = false;
	UT_ASSERT(input == &attempts[0]);
	UT_ASSERT(cluster_recovery_cold_inputs == NULL);
	UT_ASSERT_EQ(registrations, 0);
	UT_ASSERT_EQ(destructions, 0);
	input->inputs = NULL;
}

UT_TEST(test_wrong_result_cannot_release_another_attempt)
{
	ClusterColdTypedV1 *input = &attempts[0];
	EndOfWalRecoveryInfo result = { 0 };

	reset();
	cluster_recovery_cold_inputs_retain(&input);
	result.cluster_cold_inputs = &attempts[1];
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		ClusterReleaseColdRecoveryInputs(&result);
		UT_ASSERT(false);
	}
	fatal_armed = false;
	UT_ASSERT_EQ(destructions, 0);
	UT_ASSERT_EQ(cancellations, 0);
	cluster_recovery_cold_inputs_handoff(&result);
	ClusterReleaseColdRecoveryInputs(&result);
}

UT_TEST(test_non_cold_recovery_has_no_retained_owner)
{
	EndOfWalRecoveryInfo result = {0};

	reset();
	MemSet(&result, 0x5a, sizeof(result));
	cluster_recovery_cold_inputs_handoff(&result);
	UT_ASSERT(result.cluster_cold_inputs == NULL);
	ClusterReleaseColdRecoveryInputs(&result);
	UT_ASSERT_EQ(registrations, 0);
	UT_ASSERT_EQ(destructions, 0);
	UT_ASSERT_EQ(cancellations, 0);
}

UT_TEST(test_missing_or_stale_fence_preserves_caller_inputs)
{
	for (unsigned i = 0; i < 2; i++) {
		ClusterColdTypedV1 *input = &attempts[0];

		reset();
		if (i == 0)
			input->tx_fence = NULL;
		else
			fence_current = false;
		fatal_armed = true;
		if (setjmp(fatal_jump) == 0) {
			cluster_recovery_cold_inputs_retain(&input);
			UT_ASSERT(false);
		}
		fatal_armed = false;
		UT_ASSERT(input == &attempts[0] && cluster_recovery_cold_inputs == NULL);
		UT_ASSERT_EQ(registrations, 0);
		UT_ASSERT_EQ(destructions, 0);
		UT_ASSERT(exit_callback == NULL);
		if (i != 0)
			UT_ASSERT(fence_checks > 0);
	}
}

static void
attach_start(EndOfWalRecoveryInfo *result)
{
	ClusterColdTypedV1 *input = &attempts[0];

	reset();
	cluster_recovery_cold_inputs_retain(&input);
	cluster_recovery_cold_inputs_handoff(result);
	result->cluster_tx_start = cluster_recovery_cold_start = &original_start;
	original_start.inputs = result->cluster_cold_inputs;
	original_start.debt_start.records = original_records;
	observation_open = true;
}

UT_TEST(test_start_cleanup_hands_off_only_a_live_owner)
{
	for (unsigned revoked = 0; revoked < 2; revoked++) {
		EndOfWalRecoveryInfo result = {0};

		attach_start(&result);
		original_start.revoked = revoked != 0;
		ClusterReleaseColdRecoveryInputs(&result);
		UT_ASSERT(result.cluster_tx_start == NULL && result.cluster_cold_inputs == NULL);
		UT_ASSERT(exit_callback == NULL);
		ClusterReleaseColdRecoveryInputs(&result);
		UT_ASSERT_EQ(handoffs, revoked ? 0 : 1);
		UT_ASSERT_EQ(record_frees, 1);
		UT_ASSERT_EQ(start_frees, 1);
		UT_ASSERT_EQ(destructions, 1);
		UT_ASSERT_EQ(cancellations, 1);
	}
}

UT_TEST(test_exit_with_start_before_debt_records_are_attached)
{
	EndOfWalRecoveryInfo result = {0};
	pg_on_exit_callback cleanup;

	attach_start(&result);
	original_start.debt_start.records = NULL;
	cleanup = exit_callback;
	exit_callback = NULL;
	cleanup(1, exit_arg);
	UT_ASSERT(cluster_recovery_cold_inputs == NULL && cluster_recovery_cold_start == NULL);
	UT_ASSERT_EQ(handoffs, 0);
	UT_ASSERT_EQ(record_frees, 0);
	UT_ASSERT_EQ(start_frees, 1);
	UT_ASSERT_EQ(destructions, 1);
	UT_ASSERT_EQ(cancellations, 0);
}

UT_TEST(test_refused_handoff_keeps_inputs_and_records_for_exit)
{
	EndOfWalRecoveryInfo result = {0};
	pg_on_exit_callback cleanup;

	attach_start(&result);
	accept_handoff = false;
	fatal_armed = true;
	if (setjmp(fatal_jump) == 0) {
		ClusterReleaseColdRecoveryInputs(&result);
		UT_ASSERT(false);
	}
	fatal_armed = false;
	UT_ASSERT_EQ(handoffs, 1);
	UT_ASSERT(cluster_recovery_cold_inputs == &attempts[0]);
	UT_ASSERT(cluster_recovery_cold_start == &original_start);
	UT_ASSERT(original_start.debt_start.records == original_records);
	UT_ASSERT(!checkpoint_revoked && record_frees == 0 && start_frees == 0);
	UT_ASSERT(destructions == 0 && cancellations == 0);
	cleanup = exit_callback;
	UT_ASSERT(cleanup != NULL);
	if (cleanup != NULL) {
		exit_callback = NULL; /* Process exit pops the handler before invoking it. */
		cleanup(1, exit_arg);
	}
	UT_ASSERT(cluster_recovery_cold_inputs == NULL && cluster_recovery_cold_start == NULL);
	UT_ASSERT_EQ(handoffs, 1);
	UT_ASSERT_EQ(record_frees, 1);
	UT_ASSERT_EQ(start_frees, 1);
	UT_ASSERT_EQ(destructions, 1);
	UT_ASSERT_EQ(cancellations, 0);
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(test_original_inputs_survive_replay_and_transfer_read_only);
	UT_RUN(test_exit_before_eor_releases_retained_attempt);
	UT_RUN(test_second_attempt_cannot_replace_original_inputs);
	UT_RUN(test_live_read_scope_cannot_cross_resource_owner_lifetime);
	UT_RUN(test_wrong_result_cannot_release_another_attempt);
	UT_RUN(test_non_cold_recovery_has_no_retained_owner);
	UT_RUN(test_missing_or_stale_fence_preserves_caller_inputs);
	UT_RUN(test_start_cleanup_hands_off_only_a_live_owner);
	UT_RUN(test_exit_with_start_before_debt_records_are_attached);
	UT_RUN(test_refused_handoff_keeps_inputs_and_records_for_exit);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

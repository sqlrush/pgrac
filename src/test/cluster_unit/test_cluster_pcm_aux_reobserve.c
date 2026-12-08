/* Author: SqlRush <sqlrush@gmail.com> */
/*-------------------------------------------------------------------------
 * test_cluster_pcm_aux_reobserve.c
 *
 * Execute production auxiliary observation decisions and VM handle wrappers.
 * The source fragments are generated verbatim; buffer/pin/lock edges are
 * controlled fixtures, not a multi-process transport replay.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_ic.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_tx_identity_trace.h"
#include "storage/bufmgr.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();

/* These observation decisions do not enable the optional trace collector. */
void
cluster_content_trace_pair_event(Buffer target, ClusterContentTracePairEvent event, int32 result)
{
	(void)target;
	(void)event;
	(void)result;
	UT_ASSERT(!cluster_trace_tx_identity);
}

int NBuffers = 2;
int NLocBuffer = 0;
bool cluster_shared_catalog = false;

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "assertion: %s at %s:%d\n", condition, file, line);
	abort();
}

static BufferDesc fixture_buffers[2];
static int fixture_refs[2];
static bool fixture_content[2];
static sigjmp_buf fixture_error;
static int fixture_lock_outcome;
static int fixture_errors;
static int fixture_core_calls;
static bool fixture_heap_entry;
static int fixture_declared_refs = 1;
static void fixture_heap_lock_inner(Buffer buffer, bool *barrier, bool *replaced, bool *transient,
									ResourceXAuxiliaryAcquireContext *context);
static ResourceXApplyResult fixture_production_own_guard(const ClusterPcmOwnSnapshot *own,
														 const BufferTag *resource);

static void
fixture_failure(void)
{
	fixture_errors++;
	siglongjmp(fixture_error, 1);
}

static void
fixture_lock_internal(Buffer buffer, int mode, bool *barrier,
					  const ClusterBufferBarrierSiteId *site, bool *replaced, bool *transient,
					  ResourceXAuxiliaryAcquireContext *context, ClusterCleanerLockAttempt *cleaner)
{
	UT_ASSERT(cleaner == NULL);
	UT_ASSERT_EQ(mode, BUFFER_LOCK_EXCLUSIVE);
	fixture_core_calls++;
	if (fixture_heap_entry) {
		fixture_heap_lock_inner(buffer, barrier, replaced, transient, context);
		return;
	}
	UT_ASSERT(site == NULL && context != NULL);
	UT_ASSERT_EQ(fixture_refs[buffer - 1], fixture_declared_refs);
	*barrier = *replaced = *transient = false;
	if (fixture_lock_outcome == 1) {
		fixture_refs[buffer - 1] = 0;
		fixture_buffers[buffer - 1].tag.relNumber = 999;
		*replaced = true;
		context->active = context->reobserve = true;
	} else if (fixture_lock_outcome == 2)
		*barrier = true;
	else if (fixture_lock_outcome == 3)
		fixture_failure();
	else
		fixture_content[buffer - 1] = true;
}

static int32
GetPrivateRefCount(Buffer buffer)
{
	return fixture_refs[buffer - 1];
}

#define LWLockHeldByMe(lock)                                                                       \
	((lock) == BufferDescriptorGetContentLock(&fixture_buffers[0]) ? fixture_content[0]            \
																   : fixture_content[1])
#define GetBufferDescriptor(id) (&fixture_buffers[(id)])
#define cluster_pcm_is_active() true
#define cluster_bufmgr_writer_acquire_failure(result, buf, operation, cause)                       \
	cluster_bufmgr_resource_x_writer_report_failure(result, buf, operation)
#define cluster_bufmgr_resource_x_writer_report_failure(...) fixture_failure()
#define LockBufferInternal fixture_lock_internal

#define gcs_block_resource_x_target_own_observation_result fixture_production_own_guard
#include "test_cluster_pcm_aux_observation.inc"
#include "test_cluster_pcm_aux_reobserve_owner.inc"

static ResourceXApplyResult
fixture_open_gate(ResourceXGateSnapshot *gate)
{
	memset(gate, 0, sizeof(*gate));
	gate->phase = RESOURCE_X_GATE_OPEN;
	gate->formation = 2;
	return RESOURCE_X_APPLY_APPLIED;
}

/* The acquired-authority branches are not part of this fixture: reaching
 * them after NOT_FOUND must fail, never manufacture a grant for the test. */
static ResourceXApplyResult
fixture_resident_x(BufferDesc *buf, const BufferTag *tag, uint64 r4, uint64 *deadline,
				   bool *barrier, bool *transient, bool *pass_deferred, ClusterWriterFailure *cause)
{
	UT_ASSERT(deadline != NULL);
	UT_ASSERT(pass_deferred == NULL);
	UT_ASSERT(BufferTagsEqual(&buf->tag, tag));
	UT_ASSERT_EQ(tag->forkNum, VISIBILITYMAP_FORKNUM);
	UT_ASSERT_EQ(r4, 6);
	UT_ASSERT(GetPrivateRefCount(BufferDescriptorGetBuffer(buf)) > 0);
	UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(buf)));
	UT_ASSERT(barrier != NULL);
	*barrier = true;
	return RESOURCE_X_APPLY_BAD_STATE;
}
#define cluster_bufmgr_pcm_acquire_resident_x fixture_resident_x
#define cluster_gcs_resource_x_target_acquire_until_exact(...)                                     \
	(fixture_failure(), RESOURCE_X_APPLY_INVALID)
#define cluster_pcm_lock_resource_x_gate_snapshot fixture_open_gate
#define cluster_bufmgr_pcm_own_snapshot(buf, out)                                                  \
	((void)(buf), (void)(out), fixture_failure(), CLUSTER_PCM_OWN_STALE)
#define cluster_resource_x_writer_path_snapshot(generation)                                        \
	(*(generation) = 6, RESOURCE_X_WRITER_TARGET)
#define cluster_gcs_resource_x_target_context_recheck_exact(context) ((void)(context), false)
#define cluster_enabled false
#define cluster_shared_config false
#define cluster_interconnect_tier CLUSTER_IC_TIER_1
#define cluster_smgr_which_for(locator, backend) ((void)(locator), (void)(backend), 0)
#define cluster_ko_peer_delivery_begin_v3(locator, revision)                                       \
	((void)(locator), (void)(revision), fixture_failure(), false)
#define cluster_bufmgr_resource_x_fail_closed_exact(gate) ((void)(gate), fixture_failure())
#undef ereport
#define ereport(...) fixture_failure()
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() fixture_failure()
#include "test_cluster_pcm_aux_prepare.inc"

/* Exercise the real heap entry and writer ledger with a local barrier refusal. */
static void
fixture_heap_lock_inner(Buffer buffer, bool *barrier, bool *replaced, bool *transient,
						ResourceXAuxiliaryAcquireContext *context)
{
	BufferDesc *buf = &fixture_buffers[buffer - 1];
	BufferTag tag = buf->tag;
	uint64 deadline = 0;
	bool local_barrier = false, local_transient = false;

	UT_ASSERT(replaced != NULL);
	*replaced = false;
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
				  buf, &tag, PCM_LOCK_MODE_X, 6, &deadline,
				  barrier != NULL ? barrier : &local_barrier,
				  transient != NULL ? transient : &local_transient, context, NULL, NULL)
			  == NULL);
	UT_ASSERT(context != NULL && !context->reobserve);
}

typedef struct {
	int unused;
} ClusterCurrentMxStampPlan;
#define cluster_current_mx_stamp_cancel(plan) ((void)(plan))
#undef PG_TRY
#undef PG_CATCH
#undef PG_END_TRY
#undef PG_RE_THROW
#define PG_TRY()                                                                                   \
	do {                                                                                           \
		if (true) {
#define PG_CATCH()                                                                                 \
	}                                                                                              \
	else                                                                                           \
	{
#define PG_END_TRY()                                                                               \
	}                                                                                              \
	}                                                                                              \
	while (0)
#define PG_RE_THROW() fixture_failure()
#define LockBuffer(buffer, mode)                                                                   \
	fixture_lock_internal(buffer, mode, NULL, NULL, NULL, NULL, NULL, NULL)
static void
fixture_get_tag(Buffer buffer, RelFileLocator *locator, ForkNumber *fork, BlockNumber *block)
{
	BufferTag *tag = &fixture_buffers[buffer - 1].tag;

	UT_ASSERT(fixture_refs[buffer - 1] > 0);
	*locator = BufTagGetRelFileLocator(tag);
	*fork = tag->forkNum;
	*block = tag->blockNum;
}
#define BufferGetTag fixture_get_tag
#include "test_cluster_heap_vm_lock_entry.inc"

static BufferTag
fixture_reset(ForkNumber fork)
{
	BufferTag tag = { 0 };

	tag.spcOid = 1663;
	tag.dbOid = 5;
	tag.relNumber = 16393;
	tag.forkNum = fork;
	memset(fixture_buffers, 0, sizeof(fixture_buffers));
	memset(fixture_refs, 0, sizeof(fixture_refs));
	memset(fixture_content, 0, sizeof(fixture_content));
	for (int i = 0; i < 2; i++) {
		fixture_buffers[i].buf_id = i;
		fixture_buffers[i].tag = tag;
		fixture_buffers[i].pcm_state = (uint8)PCM_STATE_X;
		pg_atomic_init_u32(&fixture_buffers[i].state, BM_VALID | BM_TAG_VALID);
	}
	fixture_refs[0] = 1;
	fixture_lock_outcome = fixture_errors = fixture_core_calls = 0;
	fixture_heap_entry = false;
	fixture_declared_refs = 1;
	memset(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	return tag;
}

UT_TEST(real_heap_vm_barrier_refusal_preserves_pin_and_clears_ledger)
{
	bool replaced = false;
	ResourceXAuxiliaryAcquireContext context = { 0 };

	(void)fixture_reset(VISIBILITYMAP_FORKNUM);
	fixture_heap_entry = true;
	if (sigsetjmp(fixture_error, 1) == 0) {
		UT_ASSERT(!cluster_current_mx_stamp_lock_buffer(1, true,
														CLUSTER_BUFFER_BARRIER_SITE_HEAP_UPDATE_OLD,
														&replaced, NULL, NULL, &context, NULL));
	} else
		UT_ASSERT(false);
	UT_ASSERT(!replaced);
	UT_ASSERT_EQ(fixture_errors, 0);
	UT_ASSERT_EQ(fixture_refs[0], 1);
	UT_ASSERT(!fixture_content[0]);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buffers[0]) == NULL);
}

UT_TEST(real_heap_vm_plain_entry_preserves_pin_on_refusal)
{
	bool replaced = false;
	ResourceXAuxiliaryAcquireContext context = { 0 };

	(void)fixture_reset(VISIBILITYMAP_FORKNUM);
	fixture_heap_entry = true;
	if (sigsetjmp(fixture_error, 1) == 0) {
		UT_ASSERT(!cluster_current_mx_stamp_lock_buffer(1, false,
														CLUSTER_BUFFER_BARRIER_SITE_HEAP_UPDATE_OLD,
														&replaced, NULL, NULL, &context, NULL));
	} else
		UT_ASSERT(false);
	UT_ASSERT(!replaced);
	UT_ASSERT_EQ(fixture_errors, 0);
	UT_ASSERT_EQ(fixture_refs[0], 1);
	UT_ASSERT(!fixture_content[0]);
}

UT_TEST(repicked_new_heap_target_starts_a_new_vm_request_not_an_old_identity_error)
{
	ResourceXAuxiliaryAcquireContext context = { 0 };
	BufferTag old = fixture_reset(VISIBILITYMAP_FORKNUM);
	bool replaced = false;

	context.active = context.reobserve = true;
	context.resource = old;
	context.r4_record_generation = 6;
	context.absolute_deadline_us = 1234;
	fixture_buffers[0].tag.blockNum = 1;
	fixture_heap_entry = true;
	if (sigsetjmp(fixture_error, 1) == 0) {
		UT_ASSERT(!cluster_current_mx_stamp_lock_buffer(1, true,
														CLUSTER_BUFFER_BARRIER_SITE_HEAP_UPDATE_NEW,
														&replaced, NULL, NULL, &context, NULL));
	} else
		UT_ASSERT(false);
	UT_ASSERT_EQ(fixture_errors, 0);
	UT_ASSERT_EQ(fixture_refs[0], 1);
	UT_ASSERT_EQ(context.absolute_deadline_us, 0);
	UT_ASSERT(!replaced && !context.reobserve);
}

UT_TEST(retarget_does_not_erase_failed_history_old_target_or_namespace)
{
	for (int axis = 0; axis < 5; axis++) {
		ResourceXAuxiliaryAcquireContext context = { 0 };
		BufferTag old = fixture_reset(VISIBILITYMAP_FORKNUM);
		bool replaced = false;

		context.active = context.reobserve = true;
		context.resource = old;
		context.r4_record_generation = axis == 2 ? 7 : 6;
		context.caller.failed_attempt = axis == 0 ? 77 : 0;
		context.absolute_deadline_us = 1234;
		fixture_buffers[0].tag.blockNum = 1;
		if (axis == 3)
			fixture_buffers[0].tag.relNumber++;
		if (axis == 4)
			context.reobserve = false;
		fixture_heap_entry = true;
		if (sigsetjmp(fixture_error, 1) == 0) {
			(void)cluster_current_mx_stamp_lock_buffer(
				1, true,
				axis == 1 ? CLUSTER_BUFFER_BARRIER_SITE_HEAP_UPDATE_OLD
						  : CLUSTER_BUFFER_BARRIER_SITE_HEAP_UPDATE_NEW,
				&replaced, NULL, NULL, &context, NULL);
			UT_ASSERT(false);
		}
		UT_ASSERT_EQ(fixture_errors, 1);
		UT_ASSERT(BufferTagsEqual(&context.resource, &old));
		UT_ASSERT_EQ(context.absolute_deadline_us, 1234);
		UT_ASSERT_EQ(context.caller.failed_attempt, axis == 0 ? 77 : 0);
		UT_ASSERT(!replaced);
	}
}

UT_TEST(retained_vm_wrapper_refuses_unpinned_unready_mapping)
{
	for (int io = 0; io < 2; io++) {
		ResourceXAuxiliaryAcquireContext context = { 0 };
		BufferDesc unchanged;
		Buffer buffer = 1;

		(void)fixture_reset(VISIBILITYMAP_FORKNUM);
		fixture_buffers[0].pcm_state = (uint8)PCM_STATE_N;
		fixture_buffers[0].buffer_type = (uint8)BUF_TYPE_CURRENT;
		pg_atomic_write_u32(&fixture_buffers[0].state, BM_TAG_VALID | (io ? BM_IO_IN_PROGRESS : 0));
		memcpy(&unchanged, &fixture_buffers[0], sizeof(unchanged));
		fixture_refs[0] = 0;
		if (sigsetjmp(fixture_error, 1) == 0) {
			(void)ClusterLockBufferExclusiveAuxiliaryAware(&buffer, &context);
			UT_ASSERT(false);
		}
		UT_ASSERT_EQ(fixture_errors, 1);
		UT_ASSERT_EQ(fixture_core_calls, 0);
		UT_ASSERT(!context.reobserve && !context.active);
		UT_ASSERT_EQ(buffer, 1);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buffers[0]) == NULL);
		UT_ASSERT_EQ(memcmp(&unchanged, &fixture_buffers[0], sizeof(unchanged)), 0);
	}
}

UT_TEST(pinned_or_retained_identity_contradiction_is_still_stale)
{
	BufferTag tag = fixture_reset(VISIBILITYMAP_FORKNUM);
	ClusterPcmOwnSnapshot own = { 0 };

	own.tag = tag;
	own.tag.relNumber = 999;
	own.generation = 8622;
	UT_ASSERT_EQ(fixture_production_own_guard(&own, &tag), RESOURCE_X_APPLY_STALE);
	own.tag = tag;
	own.generation = UINT64_MAX;
	UT_ASSERT_EQ(fixture_production_own_guard(&own, &tag), RESOURCE_X_APPLY_STALE);
	own.generation = 8622;
	UT_ASSERT_EQ(fixture_production_own_guard(&own, &tag), RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(distinct_vm_alias_is_untouched_and_success_preserves_all_declared_pins)
{
	ResourceXAuxiliaryAcquireContext context = { 0 };
	Buffer primary = 1, alias = 2;

	(void)fixture_reset(VISIBILITYMAP_FORKNUM);
	fixture_refs[1] = 1;
	fixture_lock_outcome = 2;
	UT_ASSERT(!ClusterLockBufferExclusiveAuxiliaryAliasAware(&primary, &alias, NULL, &context));
	UT_ASSERT_EQ(primary, 1);
	UT_ASSERT_EQ(alias, 2);
	UT_ASSERT_EQ(fixture_refs[1], 1);
	(void)fixture_reset(VISIBILITYMAP_FORKNUM);
	primary = alias = 1;
	fixture_refs[0] = fixture_declared_refs = 3;
	UT_ASSERT(ClusterLockBufferExclusiveAuxiliaryAliasAware(&primary, &alias, NULL, &context));
	UT_ASSERT_EQ(fixture_refs[0], 3);
	UT_ASSERT_EQ(primary, 1);
	UT_ASSERT_EQ(alias, 1);
	UT_ASSERT(fixture_content[0]);
	UT_ASSERT(!context.active && !context.reobserve);
}

UT_TEST(vm_wrapper_rejects_held_content_before_acquisition)
{
	ResourceXAuxiliaryAcquireContext context = { 0 };
	Buffer buffer = 1;

	(void)fixture_reset(VISIBILITYMAP_FORKNUM);
	fixture_content[0] = true;
	fixture_refs[0] = 2;
	if (sigsetjmp(fixture_error, 1) == 0) {
		(void)ClusterLockBufferExclusiveAuxiliaryAware(&buffer, &context);
		UT_ASSERT(false);
	}
	UT_ASSERT_EQ(fixture_errors, 1);
	UT_ASSERT_EQ(fixture_refs[0], 2);
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(fixture_core_calls, 0);
}

/* FSM is never PCM-tracked. Both the handle wrapper and the target prepare
 * refuse it before any pin, lock, deadline or writer-ledger effect; a VM
 * handle keeps every declared pin across a successful acquisition. */
UT_TEST(fsm_handle_is_refused_and_vm_mapping_stays_pinned)
{
	for (int fork = FSM_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		BufferTag tag = fixture_reset((ForkNumber)fork);
		ResourceXAuxiliaryAcquireContext context = { 0 };
		BufferDesc untouched;
		Buffer buffer = 1;
		uint64 deadline = 0;
		bool barrier = false, transient = false;

		if (fork == VISIBILITYMAP_FORKNUM) {
			UT_ASSERT(ClusterLockBufferExclusiveAuxiliaryAware(&buffer, &context));
			UT_ASSERT_EQ(buffer, 1);
			UT_ASSERT_EQ(fixture_refs[0], 1);
			UT_ASSERT_EQ(fixture_core_calls, 1);
			UT_ASSERT(fixture_content[0]);
			continue;
		}
		memcpy(&untouched, &fixture_buffers[0], sizeof(untouched));
		if (sigsetjmp(fixture_error, 1) == 0) {
			(void)ClusterLockBufferExclusiveAuxiliaryAware(&buffer, &context);
			UT_ASSERT(false);
		}
		UT_ASSERT_EQ(fixture_errors, 1);
		UT_ASSERT_EQ(buffer, 1);
		UT_ASSERT_EQ(fixture_refs[0], 1);
		UT_ASSERT_EQ(fixture_core_calls, 0);
		UT_ASSERT(!fixture_content[0]);
		UT_ASSERT(!context.active && !context.reobserve);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_prepare_target(
					  &fixture_buffers[0], &tag, PCM_LOCK_MODE_X, 6, &deadline, &barrier,
					  &transient, &context, NULL, NULL)
				  == NULL);
		UT_ASSERT_EQ(fixture_errors, 1);
		UT_ASSERT_EQ(deadline, 0);
		UT_ASSERT(!barrier && !transient);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buffers[0]) == NULL);
		UT_ASSERT_EQ(fixture_refs[0], 1);
		UT_ASSERT_EQ(memcmp(&untouched, &fixture_buffers[0], sizeof(untouched)), 0);
	}
}

UT_TEST(actual_prepare_does_not_turn_failed_history_or_namespace_into_retry)
{
	for (int failure = 0; failure < 2; failure++) {
		BufferTag tag = fixture_reset(VISIBILITYMAP_FORKNUM);
		ResourceXAuxiliaryAcquireContext context = { 0 };
		uint64 deadline = 9000;
		bool barrier = false, transient = false;

		context.active = context.reobserve = true;
		context.resource = tag;
		context.r4_record_generation = failure == 0 ? 7 : 6;
		context.caller.failed_attempt = failure == 0 ? 0 : 77;
		context.absolute_deadline_us = deadline;
		if (sigsetjmp(fixture_error, 1) == 0) {
			(void)cluster_bufmgr_pcm_x_writer_prepare_target(
				&fixture_buffers[0], &tag, PCM_LOCK_MODE_X, 6, &deadline, &barrier, &transient,
				&context, NULL, NULL);
			UT_ASSERT(false);
		}
		UT_ASSERT_EQ(fixture_errors, 1);
		UT_ASSERT(!barrier && !transient);
		UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buffers[0]) == NULL);
		UT_ASSERT_EQ(fixture_refs[0], 1);
	}
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(real_heap_vm_barrier_refusal_preserves_pin_and_clears_ledger);
	UT_RUN(real_heap_vm_plain_entry_preserves_pin_on_refusal);
	UT_RUN(repicked_new_heap_target_starts_a_new_vm_request_not_an_old_identity_error);
	UT_RUN(retarget_does_not_erase_failed_history_old_target_or_namespace);
	UT_RUN(retained_vm_wrapper_refuses_unpinned_unready_mapping);
	UT_RUN(pinned_or_retained_identity_contradiction_is_still_stale);
	UT_RUN(distinct_vm_alias_is_untouched_and_success_preserves_all_declared_pins);
	UT_RUN(vm_wrapper_rejects_held_content_before_acquisition);
	UT_RUN(fsm_handle_is_refused_and_vm_mapping_stays_pinned);
	UT_RUN(actual_prepare_does_not_turn_failed_history_or_namespace_into_retry);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

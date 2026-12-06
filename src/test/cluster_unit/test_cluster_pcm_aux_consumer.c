/*-------------------------------------------------------------------------
 *
 * test_cluster_pcm_aux_consumer.c
 *    Exercise the actual auxiliary-page initialization consumer.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_pcm_aux_consumer.c
 *
 * NOTES
 *    The arm, gate and upper consumer bodies are generated verbatim from
 *    bufmgr.c. Only process, transport and physical-buffer dependencies are
 *    fixtures. This is not a transport or multi-process runtime proof.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_ic.h"
#include "cluster/cluster_pcm_direct_init.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_tx_identity_trace.h"
#include "cluster/cluster_wait_probe.h"
#include "cluster/cluster_shmem.h"
#include "storage/bufmgr.h"
#include "storage/shmem.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();
int cluster_node_id = 0;
int NBuffers = 1;
int NLocBuffer = 0;

/* These consumer cases run with observation off, not a trace collector. */
void
cluster_content_trace_pair_event(Buffer target, ClusterContentTracePairEvent event, int32 result)
{
	(void)target;
	(void)event;
	(void)result;
	UT_ASSERT(!cluster_trace_tx_identity);
}

static ClusterPcmOwnEntry delivery_entry;
static bool fixture_delivery_case;
static bool fixture_saw_conflict;
static const char *fixture_report_site;
static const char *fixture_report_operation;
static ClusterPcmOwnResult fixture_report_result;
static void fixture_peer_finish_delivery(void);

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *found)
{
	UT_ASSERT_EQ(size, sizeof(delivery_entry));
	*found = false;
	return &delivery_entry;
}

Size
mul_size(Size a, Size b)
{
	return a * b;
}

void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

static BufferDesc fixture_buf;
static ClusterPcmDirectInitSnapshot fixture_state;
static sigjmp_buf fixture_error;
static bool fixture_remote;
static bool fixture_context_valid;
static bool fixture_content_held;
static LWLockMode fixture_content_mode;
static int fixture_mutation;
static int fixture_ordinary;
static int fixture_track;
static int fixture_activate;
static int fixture_fuse;
static int fixture_acquires;
static int fixture_reservations;
static uint64 fixture_payload;
static int fixture_context_pending, fixture_waits, fixture_post_t3_snapshots;
static bool fixture_context_torn;
static unsigned fixture_torn_interrupts;
static bool fixture_change_on_wait, fixture_cancel_on_wait;
static void (*fixture_wait_check)(void);
static bool fixture_creation_retired;
static bool fixture_unproven_not_found;
static int fixture_aborts;
static void (*fixture_after_unlock)(void);
static unsigned fixture_init_records;
static uint8 fixture_peer_state;
static uint32 fixture_peer_flags;
static bool fixture_object_enabled, fixture_object_shared, fixture_object_allowed;
static int fixture_object_tier, fixture_object_smgr;
static uint64 fixture_object_revision;
static int fixture_object_samples, fixture_object_checks;
static ResourceXWriterUseContext fixture_ledger_context;

sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;

typedef struct ClusterBufmgrPcmAuxPinHandoff {
	BufferTag tag;
	Buffer buffer;
	int32 released_refs;
	bool active;
} ClusterBufmgrPcmAuxPinHandoff;

void
ExceptionalCondition(const char *condition pg_attribute_unused(),
					 const char *file pg_attribute_unused(), int line pg_attribute_unused())
{
	abort();
}

void
pg_re_throw(void)
{
	abort();
}

static void
fixture_snapshot(BufferDesc *buf, uint32 state, bool is_new, ClusterPcmDirectInitSnapshot *out)
{
	UT_ASSERT(buf == &fixture_buf);
	if (fixture_acquires > 0)
		fixture_post_t3_snapshots++;
	*out = fixture_state;
	out->buf_state = state;
	out->page_is_new = is_new;
}

static ClusterPcmOwnResult
fixture_reserve(int id, uint64 generation, uint32 flags, uint64 *token)
{
	UT_ASSERT_EQ(id, 0);
	UT_ASSERT_EQ(generation, 11);
	UT_ASSERT_EQ(flags, PCM_OWN_FLAG_GRANT_PENDING);
	fixture_reservations++;
	if (fixture_delivery_case) {
		ClusterPcmOwnResult result;

		result = cluster_pcm_own_reservation_begin_exact(id, generation, flags, token);
		UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(*token, 0);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(id), 4);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(id), 0);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(id), 41);
		UT_ASSERT(!fixture_saw_conflict);
		fixture_saw_conflict = true;
		/* The exact peer can run once this caller drops its shared content lock. */
		fixture_after_unlock = fixture_peer_finish_delivery;
		return result;
	}
	fixture_state.flags = flags;
	*token = ++fixture_state.reservation_token;
	return CLUSTER_PCM_OWN_OK;
}

static bool
fixture_pin_begin(BufferDesc *buf, const BufferTag *tag, ClusterBufmgrPcmAuxPinHandoff *handoff)
{
	UT_ASSERT(buf == &fixture_buf);
	UT_ASSERT(BufferTagsEqual(tag, &fixture_state.tag));
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	handoff->active = true;
	fixture_state.private_refcount = 0;
	return true;
}

static bool
fixture_pin_finish(BufferDesc *buf, ClusterBufmgrPcmAuxPinHandoff *handoff)
{
	UT_ASSERT(buf == &fixture_buf);
	UT_ASSERT(handoff->active);
	handoff->active = false;
	fixture_state.private_refcount = 1;
	return true;
}

static ResourceXWriterPath
fixture_writer_path(uint64 *generation)
{
	*generation = fixture_acquires && fixture_mutation == 10 ? 7 : 6;
	return RESOURCE_X_WRITER_TARGET;
}

static ResourceXApplyResult
fixture_acquire(BufferDesc *buf, const BufferTag *tag, uint64 r4_generation, uint64 generation,
				uint64 token, bool *creation_reobserve, ResourceXAcquisitionRef *ref)
{
	bool drops_pin = tag->forkNum == FSM_FORKNUM;

	UT_ASSERT((creation_reobserve != NULL) == drops_pin);
	if (creation_reobserve != NULL)
		*creation_reobserve = false;
	UT_ASSERT(buf == &fixture_buf);
	UT_ASSERT_EQ(fixture_state.private_refcount, drops_pin ? 0 : 1);
	UT_ASSERT_EQ(r4_generation, 6);
	UT_ASSERT_EQ(generation, 11);
	UT_ASSERT_EQ(token, 5);
	fixture_acquires++;
	memset(ref, 0, sizeof(*ref));
	if (fixture_unproven_not_found)
		return RESOURCE_X_APPLY_NOT_FOUND;
	ref->formation = 2;
	ref->assertion.resource = *tag;
	fixture_state.generation = 12;
	fixture_state.flags = 0;
	fixture_state.buffer_type = (uint8)BUF_TYPE_XCUR;
	fixture_state.pcm_state = (uint8)PCM_STATE_X;
	fixture_state.page_is_new = !fixture_remote;
	if (fixture_remote)
		fixture_payload = UINT64CONST(0x123456789abcdef0);
	if (fixture_creation_retired) {
		if (creation_reobserve != NULL)
			*creation_reobserve = true;
		fixture_state.generation = 13;
		fixture_state.reservation_token = 6;
		fixture_state.buffer_type = (uint8)BUF_TYPE_CURRENT;
		fixture_state.pcm_state = (uint8)PCM_STATE_N;
		memset(ref, 0, sizeof(*ref));
		return RESOURCE_X_APPLY_NOT_FOUND;
	}
	switch (fixture_mutation) {
	case 1:
		fixture_state.tag.blockNum++;
		break;
	case 2:
		fixture_state.generation++;
		break;
	case 3:
		fixture_state.reservation_token++;
		break;
	case 4:
		fixture_state.writer_activation_token = 5;
		break;
	case 5:
		fixture_state.resource_x_activation_generation = 1;
		break;
	case 6:
		fixture_state.flags = PCM_OWN_FLAG_GRANT_PENDING;
		break;
	case 7:
		fixture_state.buf_state |= BM_IO_ERROR;
		break;
	case 8:
		fixture_state.buffer_type = (uint8)BUF_TYPE_CURRENT;
		break;
	case 9:
		fixture_state.pcm_state = (uint8)PCM_STATE_N;
		break;
	default:
		break;
	}
	return RESOURCE_X_APPLY_APPLIED;
}

static ResourceXBootstrapRoundAction fixture_pass_action;
static ResourceXCallerWitness fixture_pass_caller;
static bool fixture_pass_frozen;
#define cluster_pcm_rx_last_step_gate_frozen() fixture_pass_frozen
#include "test_cluster_pcm_aux_pass_decision.inc"
#undef cluster_pcm_rx_last_step_gate_frozen
static uint32 fixture_gate_phase = RESOURCE_X_GATE_OPEN;
static uint64 fixture_gate_formation = 2;
static uint64 fixture_gate_freeze_generation;
static const char *fixture_writer_error_operation;
static ResourceXApplyResult fixture_writer_error_result;

static bool
fixture_gate(ResourceXGateSnapshot *gate)
{
	memset(gate, 0, sizeof(*gate));
	gate->phase = fixture_gate_phase;
	gate->formation = fixture_gate_formation;
	gate->freeze_generation = fixture_gate_freeze_generation;
	return true;
}

static bool
fixture_context(const ResourceXWriterUseContext *context)
{
	if (fixture_delivery_case) {
		UT_ASSERT(!fixture_content_held);
		UT_ASSERT(BufferTagsEqual(&context->ref.assertion.resource, &fixture_buf.tag));
		UT_ASSERT_EQ(context->ref.assertion.requester_node, 0);
		UT_ASSERT_EQ(context->ref.acquisition_generation, 41);
		UT_ASSERT_EQ(context->buffer_ownership_generation, 12);
	}
	UT_ASSERT_EQ(context->ref.formation, 2);
	UT_ASSERT_EQ(context->r4_record_generation, 6);
	UT_ASSERT_EQ(context->writer_activation_token, 0);
	UT_ASSERT_EQ(context->resource_x_activation_generation, 0);
	if (fixture_context_pending > 0) {
		fixture_context_pending--;
		return false;
	}
	return fixture_context_valid;
}

static ResourceXApplyResult
pg_attribute_unused() fixture_context_result(const ResourceXWriterUseContext *context)
{
	bool pending = fixture_context_pending > 0;

	if (fixture_context(context))
		return RESOURCE_X_APPLY_APPLIED;
	return pending ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_STALE;
}

static ResourceXApplyResult
fixture_context_observe(const ResourceXWriterUseContext *context, bool resample_torn)
{
	ResourceXApplyResult result = fixture_context_result(context);
	if (result == RESOURCE_X_APPLY_BAD_STATE && resample_torn && fixture_context_torn)
		return RESOURCE_X_APPLY_REOBSERVE;
	return result;
}

static bool
pg_attribute_unused()
	fixture_observation_wait(LWLock *content, int32 buffer, uint32 wait_index, bool *barrier,
							 int branch, const char *predicate, uint64 value, uint64 request)
{
	UT_ASSERT(content == BufferDescriptorGetContentLock(&fixture_buf));
	UT_ASSERT_EQ(buffer, 0);
	UT_ASSERT_EQ(wait_index, 0);
	UT_ASSERT(barrier == NULL);
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_track, 0);
	if (fixture_wait_check != NULL)
		fixture_wait_check();
	fixture_waits++;
	if (fixture_change_on_wait)
		fixture_state.generation++;
	if (fixture_cancel_on_wait)
		siglongjmp(fixture_error, 1);
	return true;
}

static void
fixture_ordinary_lock(Buffer buffer, int mode, bool *barrier, void *deadline, bool *replaced,
					  bool *transient, ResourceXAuxiliaryAcquireContext *context,
					  ClusterCleanerLockAttempt *cleaner)
{
	UT_ASSERT(cleaner == NULL);
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(mode, BUFFER_LOCK_EXCLUSIVE);
	UT_ASSERT(barrier == NULL && deadline == NULL && transient == NULL);
	UT_ASSERT(context == NULL);
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_track, fixture_activate);
	*replaced = false;
	fixture_ordinary++;
	fixture_content_mode = LW_EXCLUSIVE;
	fixture_content_held = true;
}

static bool
fixture_lock(LWLock *lock, LWLockMode mode)
{
	UT_ASSERT(lock == BufferDescriptorGetContentLock(&fixture_buf));
	UT_ASSERT(mode == LW_SHARED || mode == LW_EXCLUSIVE);
	UT_ASSERT(!fixture_content_held);
	fixture_content_mode = mode;
	fixture_content_held = true;
	return true;
}

static void
fixture_unlock(LWLock *lock)
{
	void (*after_unlock)(void) = fixture_after_unlock;

	UT_ASSERT(lock == BufferDescriptorGetContentLock(&fixture_buf));
	UT_ASSERT(fixture_content_held);
	fixture_content_held = false;
	if (after_unlock != NULL) {
		fixture_after_unlock = NULL;
		after_unlock();
	}
}

static void
fixture_failure(void)
{
	siglongjmp(fixture_error, 1);
}

static void
fixture_fail_closed_exact(const ResourceXGateSnapshot *expected)
{
	if (expected->phase == RESOURCE_X_GATE_OPEN && fixture_gate_phase == RESOURCE_X_GATE_OPEN
		&& expected->formation == fixture_gate_formation
		&& expected->freeze_generation == fixture_gate_freeze_generation) {
		fixture_gate_phase = RESOURCE_X_GATE_RECOVERY_BLOCKED;
		fixture_fuse++;
	}
}

static void
fixture_writer_failure(ResourceXApplyResult result, BufferDesc *buf, const char *operation)
{
	UT_ASSERT(buf == &fixture_buf);
	fixture_writer_error_result = result;
	fixture_writer_error_operation = operation;
	fixture_failure();
}

static void
fixture_abort(void)
{
	fixture_aborts++;
	fixture_failure();
}

#define cluster_pcm_is_active() true
#define cluster_bufmgr_should_pcm_track(buf) ((buf) == &fixture_buf)
#define cluster_bufmgr_pcm_direct_init_snapshot_locked fixture_snapshot
#define LockBufHdr(buf) (fixture_state.buf_state)
#define UnlockBufHdr(buf, state) ((void)(buf), (void)(state))
#undef PageIsNew
#define PageIsNew(page) (fixture_state.page_is_new)
#define BufHdrGetBlock(buf) ((Block)NULL)
#define cluster_pcm_own_reservation_begin_exact fixture_reserve
#define cluster_bufmgr_pcm_aux_pin_handoff_begin fixture_pin_begin
#define cluster_bufmgr_pcm_aux_pin_handoff_finish_exact fixture_pin_finish
#define cluster_resource_x_writer_path_snapshot fixture_writer_path
#define cluster_gcs_resource_x_target_direct_init_acquire_exact fixture_acquire
#define ClusterBufferDirectInitObservationUnowned(buffer)                                          \
	((buffer) == 1 && fixture_state.private_refcount == 0 && !fixture_content_held                 \
	 && fixture_track == 0)
#define cluster_pcm_lock_resource_x_gate_snapshot fixture_gate
#define cluster_gcs_resource_x_target_context_recheck_exact fixture_context
#define cluster_gcs_resource_x_target_context_recheck_result_exact fixture_context_result
#define cluster_gcs_resource_x_target_context_observe_exact fixture_context_observe
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS()                                                                     \
	do {                                                                                           \
		if (fixture_context_torn) {                                                                \
			UT_ASSERT(!fixture_content_held);                                                      \
			fixture_torn_interrupts++;                                                             \
		}                                                                                          \
	} while (0)
#define cluster_bufmgr_resource_x_wait_retry fixture_observation_wait
/* Execute both real error routers. Stand in only for the final ereport. */
#undef ereport
#define ereport(level, args)                                                                       \
	do {                                                                                           \
		fixture_report_site = __func__;                                                            \
		fixture_report_operation = context;                                                        \
		fixture_report_result = result;                                                            \
		fixture_failure();                                                                         \
	} while (0)
#define cluster_pcm_rx_metric_note(metric) ((void)0)
#define cluster_grd_inc_block_path_failclosed() ((void)0)
#define cluster_bufmgr_resource_x_writer_report_failure fixture_writer_failure
#define cluster_bufmgr_writer_acquire_failure(result, buf, operation, cause)                       \
	fixture_writer_failure(result, buf, operation)
#define cluster_pcm_own_abort_grant_after_error(...) fixture_abort()
#define cluster_bufmgr_resource_x_fail_closed_current() (fixture_fuse++)
#define cluster_bufmgr_resource_x_fail_closed_exact fixture_fail_closed_exact
#define cluster_bufmgr_pcm_join_aux_direct_init_exact(...) (fixture_failure(), false)
#define cluster_bufmgr_pcm_x_writer_track_target_direct_init(buf, context)                         \
	((void)(buf), (void)(context), fixture_track++)
#define cluster_bufmgr_pcm_x_writer_activate_target_direct_init(buf)                               \
	((void)(buf), fixture_activate++)
#define BufferIsPinned(buffer) ((buffer) == 1 && fixture_state.private_refcount > 0)
#define GetBufferDescriptor(id) (&fixture_buf)
#define LockBufferInternal fixture_ordinary_lock
#define LockBuffer(buffer, mode) fixture_failure()
#define LWLockAcquire fixture_lock
#define LWLockRelease fixture_unlock
#undef elog
#define elog(level, ...) UT_ASSERT_EQ(level, DEBUG1)

#define LWLockConditionalAcquire fixture_lock
#include "test_cluster_pcm_aux_consumer.inc"
#undef LWLockConditionalAcquire

/* The upper-consumer cases above keep their ledger dependencies controlled.
 * These additional cases execute the real ledger find/bind/activate bodies. */
static ClusterPcmOwnResult
fixture_own_snapshot(BufferDesc *buf, ClusterPcmOwnSnapshot *out)
{
	UT_ASSERT(buf == &fixture_buf);
	memset(out, 0, sizeof(*out));
	out->tag = fixture_state.tag;
	out->generation = fixture_state.generation;
	out->pcm_state = fixture_state.pcm_state;
	out->flags = fixture_state.flags;
	out->writer_activation_token = fixture_state.writer_activation_token;
	out->resource_x_activation_generation = fixture_state.resource_x_activation_generation;
	return CLUSTER_PCM_OWN_OK;
}

/* KO's existing retained-target predicate is a boundary fixture here.
 * It confers no PCM/GCS authority and must never sample under content-X. */
static bool
pg_attribute_unused() fixture_object_sample(RelFileLocator locator, uint64 *revision)
{
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT(RelFileLocatorEquals(locator, BufTagGetRelFileLocator(&fixture_buf.tag)));
	fixture_object_samples++;
	*revision = fixture_object_allowed ? fixture_object_revision : 0;
	return fixture_object_allowed;
}

static bool
pg_attribute_unused() fixture_object_current(uint64 revision)
{
	UT_ASSERT(fixture_content_held);
	fixture_object_checks++;
	return revision != 0 && revision != UINT64_MAX && revision == fixture_object_revision;
}

#undef cluster_bufmgr_pcm_x_writer_track_target_direct_init
#undef cluster_bufmgr_pcm_x_writer_activate_target_direct_init
#define cluster_bufmgr_pcm_own_snapshot fixture_own_snapshot
#define cluster_node_id 0
#define LWLockHeldByMe(lock) ((void)(lock), fixture_content_held)
#define cluster_pcm_lock_resource_x_trace_ref(...) (fixture_activate++)
#define cluster_enabled fixture_object_enabled
#define cluster_shared_config fixture_object_shared
#define cluster_interconnect_tier fixture_object_tier
#define cluster_smgr_which_for(locator, backend)                                                   \
	((void)(locator), (void)(backend), fixture_object_smgr)
#define cluster_ko_peer_delivery_begin_v3 fixture_object_sample
#define cluster_ko_peer_delivery_current_v3 fixture_object_current
#undef ereport
#define ereport(...) fixture_failure()
#include "test_cluster_pcm_aux_ledger.inc"

/* Exercise normal post-T3 ledger binding as well as direct-init binding.
 * Distributed acquisition remains an explicit fixture boundary. */
static ResourceXApplyResult
cluster_bufmgr_pcm_acquire_resident_x(BufferDesc *buf, const BufferTag *tag, uint64 generation,
									  uint64 *deadline, bool *barrier, bool *transient,
									  bool *pass_deferred, ClusterWriterFailure *cause)
{
	UT_ASSERT(deadline != NULL);
	UT_ASSERT(buf == &fixture_buf && BufferTagsEqual(tag, &fixture_buf.tag));
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(generation, fixture_ledger_context.r4_record_generation);
	/* This fixture already owns X. The ordinary N/S acquisition driver is
	 * exercised separately; cached X continues to the real ledger consumer. */
	UT_ASSERT_EQ(fixture_state.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(fixture_state.flags, 0);
	return RESOURCE_X_APPLY_NOT_FOUND;
}

static ResourceXApplyResult
fixture_writer_acquire(BufferDesc *buf, const BufferTag *tag, uint64 generation, uint64 *deadline,
					   bool *pass_deferred, ResourceXAcquisitionRef *out)
{
	UT_ASSERT(buf == &fixture_buf && BufferTagsEqual(tag, &fixture_buf.tag));
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(generation, fixture_ledger_context.r4_record_generation);
	UT_ASSERT(deadline != NULL);
	if (fixture_pass_action != 0) {
		if (gcs_block_resource_x_defer_unjoined_pass(fixture_pass_action, &fixture_pass_caller,
													 pass_deferred))
			return RESOURCE_X_APPLY_LOCAL_WAIT;
		return RESOURCE_X_APPLY_RECOVERY_BLOCKED;
	}
	*out = fixture_ledger_context.ref;
	return RESOURCE_X_APPLY_APPLIED;
}

#define cluster_gcs_resource_x_target_acquire_until_exact fixture_writer_acquire
#define cluster_gcs_resource_x_target_acquire_reobserve_exact(...)                                 \
	(fixture_failure(), RESOURCE_X_APPLY_INVALID)
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() fixture_failure()
#include "test_cluster_pcm_writer_prepare.inc"

static void
fixture_reset(ClusterPcmDirectInitKind kind, bool remote)
{
	memset(&fixture_buf, 0, sizeof(fixture_buf));
	memset(&fixture_state, 0, sizeof(fixture_state));
	fixture_state.tag.spcOid = 1663;
	fixture_state.tag.dbOid = 5;
	fixture_state.tag.relNumber = 16386;
	fixture_state.tag.forkNum
		= kind == CLUSTER_PCM_DIRECT_INIT_VM ? VISIBILITYMAP_FORKNUM : FSM_FORKNUM;
	fixture_buf.tag = fixture_state.tag;
	fixture_state.generation = 11;
	fixture_state.reservation_token = 4;
	fixture_state.buf_state = BM_TAG_VALID | BM_VALID | 1;
	fixture_state.private_refcount = 1;
	fixture_state.buffer_type = (uint8)BUF_TYPE_CURRENT;
	fixture_state.pcm_state = (uint8)PCM_STATE_N;
	fixture_state.page_is_new = true;
	fixture_remote = remote;
	fixture_context_valid = true;
	fixture_content_held = false;
	fixture_mutation = fixture_ordinary = fixture_track = fixture_activate = 0;
	fixture_fuse = fixture_acquires = fixture_reservations = 0;
	fixture_gate_phase = RESOURCE_X_GATE_OPEN;
	fixture_gate_formation = 2;
	fixture_gate_freeze_generation = 0;
	fixture_writer_error_operation = NULL;
	fixture_payload = 0;
	fixture_context_pending = fixture_waits = fixture_post_t3_snapshots = 0;
	fixture_context_torn = false;
	fixture_torn_interrupts = 0;
	fixture_change_on_wait = fixture_cancel_on_wait = false;
	fixture_wait_check = NULL;
	fixture_creation_retired = false;
	fixture_unproven_not_found = false;
	fixture_aborts = 0;
	fixture_after_unlock = NULL;
	fixture_init_records = 0;
	fixture_object_enabled = fixture_object_shared = fixture_object_allowed = true;
	fixture_object_tier = CLUSTER_IC_TIER_1;
	fixture_object_smgr = 1;
	fixture_object_revision = 13;
	fixture_object_samples = fixture_object_checks = 0;
}

/* Execute vm_readbuf's original format/lock/recheck/write bracket. The
 * descriptor and WAL sink are controlled; arm, gate and their caller are real. */
static bool
fixture_init_wal(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT(fixture_content_held && fixture_content_mode == LW_EXCLUSIVE);
	UT_ASSERT(fixture_state.page_is_new);
	fixture_state.page_is_new = false;
	fixture_init_records++;
	return true;
}

static void
fixture_vm_unlock(Buffer buffer, int mode)
{
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(mode, BUFFER_LOCK_UNLOCK);
	UT_ASSERT(fixture_content_held && fixture_content_mode == LW_EXCLUSIVE);
	fixture_unlock(BufferDescriptorGetContentLock(&fixture_buf));
}

static Buffer
fixture_vm_format(void)
{
	Buffer buf = 1;
	bool versioned = true;

#define vm_page_is_new(buffer) (fixture_state.page_is_new)
#define LockBufferForVisibilityMapPageInit(buffer)                                                 \
	LockBufferForAuxiliaryPageInit((buffer), CLUSTER_PCM_DIRECT_INIT_VM)
#undef LockBuffer
#define LockBuffer fixture_vm_unlock
#define cluster_space_init_vm_buffer_wal(identity, buffer) fixture_init_wal(buffer)
#define PageInit(...) fixture_failure()
	do {
#include "test_cluster_pcm_aux_vm_init.inc"
	} while (false);
	fixture_failure(); /* A VM retaining its pin must never return InvalidBuffer. */
	return InvalidBuffer;
#undef PageInit
#undef cluster_space_init_vm_buffer_wal
#undef LockBuffer
#undef LockBufferForVisibilityMapPageInit
#undef vm_page_is_new
}

/* Run the peer between release of the first backend's arm lock and its
 * gate. Each backend owns one private pin on the same physical mapping. */
static void
fixture_peer_init(void)
{
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_reservations, 0);
	fixture_state.buf_state += BUF_REFCOUNT_ONE;
	UT_ASSERT_EQ(fixture_vm_format(), 1);
	UT_ASSERT_EQ(fixture_init_records, 1);
	fixture_state.buf_state -= BUF_REFCOUNT_ONE;
	fixture_state.flags = fixture_peer_flags;
	if (fixture_peer_flags != 0)
		fixture_state.reservation_token++;
	if (fixture_peer_state != PCM_STATE_X) {
		fixture_state.generation++;
		fixture_state.pcm_state = fixture_peer_state;
		fixture_state.buffer_type = fixture_peer_state == PCM_STATE_S ? BUF_TYPE_SCUR : BUF_TYPE_PI;
	}
}

/* The companion delivery-route case obtains this same unfenced N target
 * from the real remote-preassert/ASSERT admission. Here a peer runs at
 * the two released-content cuts, with transport and image bytes controlled. */
static void
fixture_peer_arm_delivery(void)
{
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 11, 41), CLUSTER_PCM_OWN_OK);
}

static void
fixture_peer_finish_delivery(void)
{
	uint64 token = 0, generation = 0;

	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 11, 42), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_grant_begin_exact(0, 11, 41, &token), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, 5);
	UT_ASSERT_EQ(cluster_pcm_own_writer_grant_commit_exact(0, 11, token, &generation),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(generation, 12);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_bind_exact(0, generation, token, 51),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_clear_exact(0, generation, token, 51),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, generation, 41),
				 CLUSTER_PCM_OWN_OK);
	fixture_state.generation = cluster_pcm_own_gen_get(0);
	fixture_state.reservation_token = cluster_pcm_own_reservation_token_get(0);
	fixture_state.flags = cluster_pcm_own_flags_get(0);
	fixture_state.pcm_state = PCM_STATE_X;
	fixture_state.buffer_type = BUF_TYPE_XCUR;
	fixture_payload = UINT64CONST(0x123456789abcdef0);
	fixture_state.page_is_new = false;
}

static void
fixture_vm_after_other_delivery(bool certified)
{
	volatile Buffer result = InvalidBuffer;

	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
	cluster_pcm_own_shmem_init();
	pg_atomic_write_u64(&delivery_entry.generation, fixture_state.generation);
	pg_atomic_write_u64(&delivery_entry.reservation_token, fixture_state.reservation_token);
	fixture_delivery_case = true;
	fixture_context_valid = certified;
	fixture_saw_conflict = false;
	fixture_report_site = fixture_report_operation = NULL;
	fixture_after_unlock = fixture_peer_arm_delivery;
	if (sigsetjmp(fixture_error, 0) == 0)
		result = fixture_vm_format();
	else if (certified && fixture_report_site != NULL)
		printf("# VM consumer entered %s (%s), PCM result %d after native BUSY on attempt 41\n",
			   fixture_report_site, fixture_report_operation, (int)fixture_report_result);
	UT_ASSERT(fixture_saw_conflict);
	UT_ASSERT_EQ(result, certified ? 1 : InvalidBuffer);
	if (!certified)
		UT_ASSERT(fixture_report_site != NULL);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_reservations, 1);
	UT_ASSERT_EQ(fixture_aborts, 0);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT_EQ(fixture_acquires, 0);
	UT_ASSERT_EQ(fixture_ordinary, certified ? 1 : 0);
	UT_ASSERT_EQ(fixture_init_records, 0);
	UT_ASSERT_EQ(fixture_payload, UINT64CONST(0x123456789abcdef0));
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	fixture_delivery_case = false;
	ClusterPcmOwnArray = NULL;
}

UT_TEST(test_vm_does_not_fail_on_exact_unreserved_delivery)
{
	fixture_vm_after_other_delivery(true);
}

UT_TEST(test_vm_unconfirmed_terminal_delivery_never_authorizes_old_proof)
{
	fixture_vm_after_other_delivery(false);
}

UT_TEST(test_vm_peer_formats_between_arm_and_gate)
{
	const struct {
		uint8 state;
		uint32 flags;
	} cases[] = { { PCM_STATE_X, 0 },
				  { PCM_STATE_S, 0 },
				  { PCM_STATE_N, 0 },
				  { PCM_STATE_S, PCM_OWN_FLAG_GRANT_PENDING },
				  { PCM_STATE_X, PCM_OWN_FLAG_REVOKING } };

	for (size_t i = 0; i < lengthof(cases); i++) {
		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
		fixture_peer_state = cases[i].state;
		fixture_peer_flags = cases[i].flags;
		fixture_after_unlock = fixture_peer_init;
		if (sigsetjmp(fixture_error, 0) != 0) {
			UT_ASSERT(!"same pinned VM page rejected after peer finished initialization");
			continue;
		}
		UT_ASSERT_EQ(fixture_vm_format(), 1);
		UT_ASSERT_EQ(fixture_init_records, 1);
		UT_ASSERT_EQ(fixture_reservations, 1);
		UT_ASSERT_EQ(fixture_acquires, 1);
		UT_ASSERT_EQ(fixture_ordinary, 1);
		UT_ASSERT_EQ(fixture_track, 1);
		UT_ASSERT_EQ(fixture_activate, 1);
		UT_ASSERT_EQ(fixture_state.private_refcount, 1);
		UT_ASSERT(!fixture_content_held);
	}
}

UT_TEST(test_vm_stale_gate_rejects_invalid_mapping_or_proof)
{
	for (int cut = 0; cut < 11; cut++) {
		ClusterPcmDirectInitProof proof;
		ClusterPcmDirectInitSnapshot observed;
		bool replaced = false;

		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_arm_direct_init(&fixture_buf, CLUSTER_PCM_DIRECT_INIT_VM,
														&proof, &observed),
					 CLUSTER_BUFMGR_PCM_DIRECT_INIT_ARMED);
		fixture_state.page_is_new = false;
		fixture_state.generation++;
		fixture_state.pcm_state = PCM_STATE_X;
		fixture_state.buffer_type = BUF_TYPE_XCUR;
		switch (cut) {
		case 0:
			fixture_state.tag.blockNum++;
			break;
		case 1:
			fixture_state.buf_id++;
			break;
		case 2:
			fixture_state.private_refcount = 0;
			break;
		case 3:
			fixture_state.flags = PCM_OWN_FLAG_REVOKING | PCM_OWN_FLAG_GRANT_PENDING;
			break;
		case 4:
			fixture_state.pcm_state = PCM_STATE_S;
			break; /* S/XCUR */
		case 5:
			proof.armed = false;
			break;
		case 6:
			proof.kind = CLUSTER_PCM_DIRECT_INIT_FSM;
			break;
		case 7:
			fixture_state.buf_state |= BM_IO_ERROR;
			break;
		case 8:
			fixture_state.buf_state &= ~BM_TAG_VALID;
			break;
		case 9:
			fixture_state.generation = proof.identity.generation - 1;
			break;
		case 10:
			fixture_state.reservation_token = proof.identity.reservation_token - 1;
			break;
		}
		if (sigsetjmp(fixture_error, 0) == 0) {
			(void)cluster_bufmgr_pcm_gate_direct_init(&fixture_buf, CLUSTER_PCM_DIRECT_INIT_VM,
													  &proof, &replaced);
			UT_ASSERT(!"invalid mapping or credential accepted");
		}
		UT_ASSERT_EQ(fixture_reservations + fixture_acquires + fixture_ordinary, 0);
		UT_ASSERT(!fixture_content_held);
	}
}

UT_TEST(test_unproven_not_found_keeps_original_creation_cleanup)
{
	for (int kind = CLUSTER_PCM_DIRECT_INIT_VM; kind <= CLUSTER_PCM_DIRECT_INIT_FSM; kind++) {
		fixture_reset((ClusterPcmDirectInitKind)kind, true);
		fixture_unproven_not_found = true;
		if (sigsetjmp(fixture_error, 0) == 0) {
			(void)LockBufferForAuxiliaryPageInit(1, (ClusterPcmDirectInitKind)kind);
			UT_ASSERT(!"ordinary NOT_FOUND bypassed cleanup of a live creation reservation");
		}
		UT_ASSERT_EQ(fixture_aborts, 1);
		UT_ASSERT_EQ(fixture_state.generation, 11);
		UT_ASSERT_EQ(fixture_state.reservation_token, 5);
		UT_ASSERT_EQ(fixture_state.flags, PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(fixture_ordinary, 0);
		UT_ASSERT_EQ(fixture_track, 0);
		UT_ASSERT_EQ(fixture_activate, 0);
		UT_ASSERT_EQ(fixture_post_t3_snapshots, 0);
		UT_ASSERT(!fixture_content_held);
	}
}

UT_TEST(test_retired_aux_creator_returns_original_reader_without_abort_or_old_access)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_FSM, true);
	fixture_creation_retired = true;
	if (sigsetjmp(fixture_error, 0) != 0) {
		UT_ASSERT(!"retired creation tried to abort its consumed token or reported an error");
		return;
	}
	UT_ASSERT_EQ(LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_FSM), InvalidBuffer);
	UT_ASSERT_EQ(fixture_post_t3_snapshots, 0);
	UT_ASSERT_EQ(fixture_ordinary, 0);
	UT_ASSERT_EQ(fixture_track, 0);
	UT_ASSERT_EQ(fixture_activate, 0);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT_EQ(fixture_acquires, 1);
	UT_ASSERT_EQ(fixture_state.private_refcount, 0);
	UT_ASSERT(!fixture_content_held);
	UT_ASSERT_EQ(fixture_payload, UINT64CONST(0x123456789abcdef0));
}

UT_TEST(test_vm_retains_pin_on_retired_creation_without_a_drop_handoff)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, true);
	fixture_creation_retired = true;
	if (sigsetjmp(fixture_error, 0) == 0) {
		(void)LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM);
		UT_ASSERT(!"unproven VM retirement bypassed the original abort");
	}
	UT_ASSERT_EQ(fixture_aborts, 1);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_acquires, 1);
	UT_ASSERT_EQ(fixture_ordinary + fixture_activate, 0);
	UT_ASSERT(!fixture_content_held);
}

UT_TEST(test_initialized_remote_aux_uses_ordinary_upper_consumer)
{
	for (int kind = CLUSTER_PCM_DIRECT_INIT_VM; kind <= CLUSTER_PCM_DIRECT_INIT_FSM; kind++) {
		fixture_reset((ClusterPcmDirectInitKind)kind, true);
		if (sigsetjmp(fixture_error, 0) != 0) {
			UT_ASSERT(!"initialized remote image rejected by upper consumer");
			continue;
		}
		UT_ASSERT_EQ(LockBufferForAuxiliaryPageInit(1, (ClusterPcmDirectInitKind)kind), 1);
		UT_ASSERT_EQ(fixture_ordinary, 1);
		UT_ASSERT_EQ(fixture_track, 0);
		UT_ASSERT_EQ(fixture_activate, 0);
		UT_ASSERT_EQ(fixture_fuse, 0);
		UT_ASSERT_EQ(fixture_acquires, 1);
		UT_ASSERT_EQ(fixture_reservations, 1);
		UT_ASSERT_EQ(fixture_state.private_refcount, 1);
		UT_ASSERT(fixture_content_held);
		UT_ASSERT_EQ(fixture_payload, UINT64CONST(0x123456789abcdef0));
	}
}

UT_TEST(test_known_new_aux_keeps_initialization_proof)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
	if (sigsetjmp(fixture_error, 0) != 0) {
		UT_ASSERT(!"valid known-new consumer rejected");
		return;
	}
	UT_ASSERT_EQ(LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM), 1);
	UT_ASSERT_EQ(fixture_ordinary, 0);
	UT_ASSERT_EQ(fixture_track, 1);
	UT_ASSERT_EQ(fixture_activate, 1);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT(fixture_content_held);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
}

UT_TEST(test_initialized_remote_aux_still_rejects_stale_context)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, true);
	fixture_context_valid = false;
	if (sigsetjmp(fixture_error, 0) == 0) {
		(void)LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM);
		UT_ASSERT(!"stale terminal context admitted");
	}
	UT_ASSERT_EQ(fixture_ordinary, 0);
	UT_ASSERT_EQ(fixture_track, 0);
	UT_ASSERT_EQ(fixture_fuse, 1);
	UT_ASSERT(!fixture_content_held);
}

UT_TEST(test_initialized_remote_aux_rejects_each_changed_identity)
{
	for (int mutation = 1; mutation <= 10; mutation++) {
		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, true);
		fixture_mutation = mutation;
		if (sigsetjmp(fixture_error, 0) == 0) {
			(void)LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM);
			UT_ASSERT(!"changed ownership admitted as initialized remote image");
		}
		UT_ASSERT_EQ(fixture_ordinary, 0);
		UT_ASSERT_EQ(fixture_track, 0);
		UT_ASSERT_EQ(fixture_fuse, 1);
		UT_ASSERT(!fixture_content_held);
	}
}

static void
fixture_reopen_after_vm_delivery(void)
{
	UT_ASSERT_EQ(fixture_acquires, 1);
	UT_ASSERT_EQ(fixture_state.generation, 12);
	UT_ASSERT(!fixture_content_held);
	fixture_gate_formation++;
	fixture_gate_freeze_generation++;
}

static void
fixture_vm_post_t3_formation(bool reopened)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, true);
	fixture_context_pending = 1;
	fixture_context_valid = false;
	if (reopened)
		fixture_wait_check = fixture_reopen_after_vm_delivery;
	if (sigsetjmp(fixture_error, 0) == 0) {
		(void)fixture_vm_format();
		UT_ASSERT(!"stale direct-init terminal admitted");
	}
	UT_ASSERT_STR_EQ(fixture_writer_error_operation, "Resource-X direct-init target post-T3 proof");
	UT_ASSERT_EQ(fixture_writer_error_result, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(fixture_waits, 1);
	UT_ASSERT_EQ(fixture_gate_formation, reopened ? 3 : 2);
	UT_ASSERT_EQ(fixture_gate_phase,
				 reopened ? RESOURCE_X_GATE_OPEN : RESOURCE_X_GATE_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(fixture_fuse, reopened ? 0 : 1);
	UT_ASSERT_EQ(fixture_acquires, 1);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_ordinary, 0);
	UT_ASSERT_EQ(fixture_track + fixture_activate, 0);
	UT_ASSERT_EQ(fixture_init_records, 0);
	UT_ASSERT_EQ(fixture_payload, UINT64CONST(0x123456789abcdef0));
	UT_ASSERT(!fixture_content_held);
}

UT_TEST(test_vm_post_t3_stale_preserves_reopened_formation)
{
	fixture_vm_post_t3_formation(true);
}

UT_TEST(test_vm_post_t3_stale_fences_original_formation)
{
	fixture_vm_post_t3_formation(false);
}

UT_TEST(test_actual_aux_post_t3_wait_resamples_proof_without_reinitializing_image)
{
	for (int remote = 0; remote <= 1; remote++) {
		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, remote != 0);
		fixture_context_pending = 3;
		if (sigsetjmp(fixture_error, 0) != 0) {
			UT_ASSERT(!"temporary post-T3 observation was made a hard failure");
			continue;
		}
		UT_ASSERT_EQ(LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM), 1);
		UT_ASSERT_EQ(fixture_waits, 3);
		/* Installed remote bytes re-enter the original CACHED_X arm once. */
		UT_ASSERT_EQ(fixture_post_t3_snapshots, remote ? 5 : 4);
		UT_ASSERT_EQ(fixture_fuse, 0);
		UT_ASSERT_EQ(fixture_acquires, 1);
		UT_ASSERT_EQ(fixture_reservations, 1);
		UT_ASSERT_EQ(fixture_ordinary, remote ? 1 : 0);
		UT_ASSERT_EQ(fixture_track, remote ? 0 : 1);
		UT_ASSERT_EQ(fixture_activate, remote ? 0 : 1);
		UT_ASSERT_EQ(fixture_payload, remote ? UINT64CONST(0x123456789abcdef0) : 0);
	}
}

UT_TEST(test_actual_aux_post_t3_wait_rejects_later_drift_and_cancellation)
{
	for (int cancel = 0; cancel <= 1; cancel++) {
		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
		fixture_context_pending = 1;
		fixture_change_on_wait = cancel == 0;
		fixture_cancel_on_wait = cancel == 1;
		if (sigsetjmp(fixture_error, 0) == 0) {
			(void)LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM);
			UT_ASSERT(!"post-wait stale proof or caller cancellation admitted");
		}
		UT_ASSERT_EQ(fixture_waits, 1);
		UT_ASSERT_EQ(fixture_post_t3_snapshots, cancel ? 1 : 2);
		UT_ASSERT_EQ(fixture_fuse, cancel ? 0 : 1);
		UT_ASSERT_EQ(fixture_track, 0);
		UT_ASSERT_EQ(fixture_activate, 0);
		UT_ASSERT_EQ(fixture_ordinary, 0);
		UT_ASSERT(!fixture_content_held);
	}
}

static bool fixture_expect_bound;

static void
fixture_check_pending_ledger(void)
{
	ClusterPcmXWriterLedgerEntry *entry = cluster_bufmgr_pcm_x_writer_find(&fixture_buf);

	if (!fixture_expect_bound) {
		UT_ASSERT(entry == NULL);
		return;
	}
	UT_ASSERT_NOT_NULL(entry);
	if (entry != NULL) {
		UT_ASSERT_EQ(entry->phase, PCM_X_WRITER_LEDGER_ACQUIRING);
		UT_ASSERT_EQ(
			memcmp(&entry->authority, &fixture_ledger_context, sizeof(fixture_ledger_context)), 0);
		UT_ASSERT_EQ(entry->granted.generation, 12);
	}
	UT_ASSERT_EQ(fixture_activate, 0);
}

static void
fixture_ledger_reset(void)
{
	fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
	memset(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	memset(&fixture_ledger_context, 0, sizeof(fixture_ledger_context));
	fixture_state.generation = 12;
	fixture_state.pcm_state = (uint8)PCM_STATE_X;
	fixture_ledger_context.ref.assertion.resource = fixture_buf.tag;
	fixture_ledger_context.ref.assertion.requester_node = 0;
	fixture_ledger_context.ref.formation = 2;
	fixture_ledger_context.ref.acquisition_generation = 41;
	fixture_ledger_context.r4_record_generation = 6;
	fixture_ledger_context.buffer_ownership_generation = 12;
	fixture_wait_check = fixture_check_pending_ledger;
	fixture_expect_bound = false;
}

UT_TEST(test_actual_direct_init_ledger_waits_before_binding_and_activation)
{
	fixture_ledger_reset();
	fixture_context_pending = 3;
	if (sigsetjmp(fixture_error, 0) != 0) {
		UT_ASSERT(!"direct-init observation gap became a ledger/activation failure");
		return;
	}
	cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
	UT_ASSERT_EQ(fixture_waits, 3);
	UT_ASSERT_EQ(fixture_fuse, 0);
	fixture_expect_bound = true;
	fixture_context_pending = 3;
	fixture_content_held = true;
	cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
	UT_ASSERT_EQ(fixture_waits, 6);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT_EQ(fixture_activate, 1);
	UT_ASSERT(fixture_content_held);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_x_writer_find(&fixture_buf)->phase, PCM_X_WRITER_LEDGER_ACTIVE);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_payload, 0);
}

UT_TEST(test_direct_init_torn_session_resamples_proof_once_at_each_phase)
{
	for (int tears = 1; tears <= 2; tears++) {
		if (sigsetjmp(fixture_error, 0) != 0) {
			UT_ASSERT(false);
			return;
		}
		fixture_reset(CLUSTER_PCM_DIRECT_INIT_VM, false);
		fixture_context_pending = tears;
		fixture_context_torn = true;
		UT_ASSERT_EQ(LockBufferForAuxiliaryPageInit(1, CLUSTER_PCM_DIRECT_INIT_VM), 1);
		UT_ASSERT_EQ(fixture_post_t3_snapshots, tears + 1);
		UT_ASSERT_EQ(fixture_waits, tears - 1);
		UT_ASSERT_EQ(fixture_torn_interrupts, 1);
		UT_ASSERT_EQ(fixture_acquires, 1);
		fixture_ledger_reset();
		fixture_context_torn = true;
		fixture_context_pending = tears;
		cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
		UT_ASSERT_EQ(fixture_waits, tears - 1);
		fixture_expect_bound = true;
		fixture_content_held = true;
		fixture_context_pending = tears;
		cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
		UT_ASSERT_EQ(fixture_waits, (tears - 1) * 2);
		UT_ASSERT_EQ(fixture_torn_interrupts, 2);
		UT_ASSERT_EQ(fixture_activate, 1);
		UT_ASSERT(fixture_content_held);
	}
}

UT_TEST(test_actual_direct_init_ledger_wait_rechecks_physical_drift_and_cancel)
{
	for (int activate = 0; activate <= 1; activate++) {
		for (int cancel = 0; cancel <= 1; cancel++) {
			fixture_ledger_reset();
			if (activate) {
				cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf,
																	 &fixture_ledger_context);
				fixture_expect_bound = true;
				fixture_content_held = true;
			}
			fixture_context_pending = 1;
			fixture_change_on_wait = cancel == 0;
			fixture_cancel_on_wait = cancel == 1;
			if (sigsetjmp(fixture_error, 0) == 0) {
				if (activate)
					cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
				else
					cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf,
																		 &fixture_ledger_context);
				UT_ASSERT(!"ledger admitted drift/cancel after pending observation");
			}
			UT_ASSERT_EQ(fixture_waits, 1);
			UT_ASSERT_EQ(fixture_fuse, cancel ? 0 : 1);
			UT_ASSERT_EQ(fixture_activate, 0);
			UT_ASSERT_EQ(fixture_state.private_refcount, 1);
			UT_ASSERT_EQ(fixture_payload, 0);
			UT_ASSERT(fixture_content_held == (activate && !cancel));
			if (activate)
				UT_ASSERT_EQ(cluster_bufmgr_pcm_x_writer_find(&fixture_buf)->phase,
							 PCM_X_WRITER_LEDGER_ACQUIRING);
			else
				UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buf) == NULL);
		}
	}
}

UT_TEST(test_actual_ordinary_preuse_still_requalifies_without_waiting_under_lock)
{
	ClusterPcmXWriterLedgerEntry *entry;

	fixture_ledger_reset();
	cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
	entry = cluster_bufmgr_pcm_x_writer_find(&fixture_buf);
	fixture_context_pending = 1;
	fixture_content_held = true;
	if (sigsetjmp(fixture_error, 0) != 0) {
		UT_ASSERT(!"ordinary pre-use failed instead of requalifying");
		return;
	}
	UT_ASSERT(!cluster_bufmgr_pcm_x_writer_activate(entry, true));
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buf) == NULL);
	UT_ASSERT_EQ(fixture_waits, 0);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT(fixture_content_held); /* The existing caller releases this lock. */
}

UT_TEST(test_actual_writer_object_drift_refuses_before_activation)
{
	for (int ordinary = 0; ordinary <= 1; ordinary++) {
		ClusterPcmXWriterLedgerEntry *entry;
		fixture_ledger_reset();
		cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
		entry = cluster_bufmgr_pcm_x_writer_find(&fixture_buf);
		fixture_object_revision++; /* READY seal or another object revision. */
		fixture_content_held = true;
		if (sigsetjmp(fixture_error, 0) == 0) {
			if (ordinary)
				UT_ASSERT(!cluster_bufmgr_pcm_x_writer_activate(entry, true));
			else {
				cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
				UT_ASSERT(!"direct initializer received a stale object permission");
			}
		} else
			UT_ASSERT(!ordinary);
		UT_ASSERT_EQ(fixture_activate, 0);
		UT_ASSERT_EQ(fixture_fuse, 0);
		UT_ASSERT_EQ(fixture_state.private_refcount, 1);
		UT_ASSERT_EQ(fixture_payload, 0);
		UT_ASSERT(fixture_content_held);
		if (ordinary)
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buf) == NULL);
		else {
			UT_ASSERT_EQ(entry->phase, PCM_X_WRITER_LEDGER_ACQUIRING);
			UT_ASSERT_EQ(
				memcmp(&entry->authority, &fixture_ledger_context, sizeof(fixture_ledger_context)),
				0);
		}
	}
}

UT_TEST(test_actual_writer_rejected_sample_is_not_refreshed_under_content)
{
	fixture_ledger_reset();
	fixture_object_allowed = false;
	cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
	fixture_object_allowed = true;
	fixture_content_held = true;
	if (sigsetjmp(fixture_error, 0) == 0) {
		cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
		UT_ASSERT(!"rejected object sample was upgraded by final activation");
	}
	UT_ASSERT_EQ(fixture_activate, 0);
	UT_ASSERT_EQ(fixture_object_samples, 1);
	UT_ASSERT_EQ(fixture_fuse, 0);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
}

UT_TEST(test_actual_writer_object_sample_covers_exact_original_target)
{
	for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		fixture_ledger_reset();
		fixture_buf.tag.forkNum = fixture_state.tag.forkNum = fork;
		fixture_ledger_context.ref.assertion.resource = fixture_buf.tag;
		cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
		UT_ASSERT_EQ(fixture_object_samples, 1);
		fixture_content_held = true;
		cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
		UT_ASSERT_EQ(fixture_object_samples, 1);
		UT_ASSERT_EQ(fixture_object_checks, 1);
		UT_ASSERT_EQ(fixture_activate, 1);
		UT_ASSERT_EQ(fixture_payload, 0);
	}
}

UT_TEST(test_actual_writer_object_scope_does_not_change_other_routes)
{
	for (int scope = 0; scope < 4; scope++) {
		fixture_ledger_reset();
		if (scope == 0)
			fixture_object_enabled = false;
		else if (scope == 1)
			fixture_object_shared = false;
		else if (scope == 2)
			fixture_object_tier = CLUSTER_IC_TIER_2;
		else
			fixture_object_smgr = 0;
		fixture_object_allowed = false;
		cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf, &fixture_ledger_context);
		fixture_content_held = true;
		cluster_bufmgr_pcm_x_writer_activate_target_direct_init(&fixture_buf);
		UT_ASSERT_EQ(fixture_object_samples, 0);
		UT_ASSERT_EQ(fixture_object_checks, 0);
		UT_ASSERT_EQ(fixture_activate, 1);
	}
}

UT_TEST(test_maintenance_pass_defers_only_proven_pre_mutation_wait)
{
	for (int n = 0; n < 6; n++) {
		volatile bool barrier = false, transient = false;
		volatile bool caught = false;
		uint64 deadline = 0;

		fixture_ledger_reset();
		fixture_pass_action = n == 0 || n >= 4 ? RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT
											   : RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED;
		fixture_pass_frozen = n == 1;
		memset(&fixture_pass_caller, 0, sizeof(fixture_pass_caller));
		if (n == 4)
			fixture_pass_caller.joined_request.assertion_sequence = 1;
		if (n == 5)
			fixture_pass_caller.failed_attempt = 1;
		fixture_gate_phase = n == 1 || n == 2 ? RESOURCE_X_GATE_FROZEN : RESOURCE_X_GATE_OPEN;
		if (sigsetjmp(fixture_error, 1) == 0) {
			ClusterPcmXWriterLedgerEntry *entry = cluster_bufmgr_pcm_x_writer_prepare_target(
				&fixture_buf, &fixture_buf.tag, PCM_LOCK_MODE_X, 6, &deadline, (bool *)&barrier,
				(bool *)&transient, NULL, (bool *)&transient, NULL);
			UT_ASSERT_NULL(entry);
		} else
			caught = true;
		UT_ASSERT_EQ(caught, n >= 2);
		UT_ASSERT_EQ(transient, n < 2);
		UT_ASSERT(!barrier && !fixture_content_held);
		UT_ASSERT_NULL(cluster_bufmgr_pcm_x_writer_find(&fixture_buf));
		UT_ASSERT_EQ(fixture_state.private_refcount, 1);
		UT_ASSERT_EQ(fixture_state.flags, 0);
		UT_ASSERT_EQ(fixture_activate, 0);
	}
	fixture_pass_action = 0;
	fixture_gate_phase = RESOURCE_X_GATE_OPEN;
}
/* Both consumers start with the same terminal ref. Ordinary LockBuffer
 * has already prepared its ledger, while direct-init has yet to bind one. */
static void
fixture_writer_formation_rejection(bool activate, bool reopened)
{
	ClusterPcmXWriterLedgerEntry *entry = NULL;
	uint64 deadline = 0;

	fixture_ledger_reset();
	fixture_state.buffer_type = BUF_TYPE_XCUR;
	if (activate) {
		entry = cluster_bufmgr_pcm_x_writer_prepare_target(&fixture_buf, &fixture_buf.tag,
														   PCM_LOCK_MODE_X, 6, &deadline, NULL,
														   NULL, NULL, NULL, NULL);
		UT_ASSERT_NOT_NULL(entry);
		if (entry == NULL)
			return;
		UT_ASSERT_EQ(entry->authority.ref.formation, fixture_gate_formation);
	}
	if (reopened) {
		fixture_gate_formation++;
		fixture_gate_freeze_generation++;
	} else {
		/* A genuine ownership contradiction inside the original formation. */
		fixture_state.flags = PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING;
	}
	if (sigsetjmp(fixture_error, 0) == 0) {
		if (activate) {
			fixture_lock(BufferDescriptorGetContentLock(&fixture_buf), LW_EXCLUSIVE);
			(void)cluster_bufmgr_pcm_x_writer_activate(entry, true);
		} else
			cluster_bufmgr_pcm_x_writer_track_target_direct_init(&fixture_buf,
																 &fixture_ledger_context);
		UT_ASSERT(!"unqualified writer admitted");
	}
	UT_ASSERT_STR_EQ(fixture_writer_error_operation, activate
														 ? "Resource-X target activate"
														 : "Resource-X direct-init ledger recheck");
	UT_ASSERT_EQ(fixture_writer_error_result, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(fixture_gate_phase,
				 reopened ? RESOURCE_X_GATE_OPEN : RESOURCE_X_GATE_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(fixture_gate_formation, reopened ? 3 : 2);
	UT_ASSERT_EQ(fixture_fuse, reopened ? 0 : 1);
	UT_ASSERT_EQ(fixture_state.private_refcount, 1);
	UT_ASSERT_EQ(fixture_content_held, activate);
	UT_ASSERT_EQ(fixture_activate, 0);
	UT_ASSERT_EQ(fixture_waits, 0);
	UT_ASSERT_EQ(fixture_payload, 0);
	UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&fixture_buf) == entry);
	if (entry != NULL) {
		UT_ASSERT_EQ(entry->phase, PCM_X_WRITER_LEDGER_ACQUIRING);
		UT_ASSERT_EQ(entry->authority.ref.formation, 2);
		fixture_unlock(entry->content_lock);
	}
}

UT_TEST(test_prepared_writer_rejects_old_formation_and_keeps_new_gate_open)
{
	fixture_writer_formation_rejection(true, true);
}

UT_TEST(test_prepared_writer_fences_original_formation_on_corrupt_ownership)
{
	fixture_writer_formation_rejection(true, false);
}

UT_TEST(test_direct_init_ledger_rejects_old_formation_and_keeps_new_gate_open)
{
	fixture_writer_formation_rejection(false, true);
}

UT_TEST(test_direct_init_ledger_fences_original_formation_on_corrupt_ownership)
{
	fixture_writer_formation_rejection(false, false);
}

UT_TEST(test_actual_normal_prepare_binds_object_sample_after_exact_grant)
{
	for (int allowed = 0; allowed <= 1; allowed++) {
		ClusterPcmXWriterLedgerEntry *entry;
		uint64 deadline = 0;
		fixture_ledger_reset();
		fixture_object_allowed = allowed != 0;
		entry = cluster_bufmgr_pcm_x_writer_prepare_target(&fixture_buf, &fixture_buf.tag,
														   PCM_LOCK_MODE_X, 6, &deadline, NULL,
														   NULL, NULL, NULL, NULL);
		UT_ASSERT_NOT_NULL(entry);
		UT_ASSERT_EQ(fixture_object_samples, 1);
		UT_ASSERT_EQ(
			memcmp(&entry->authority, &fixture_ledger_context, sizeof(fixture_ledger_context)), 0);
		fixture_content_held = true;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_x_writer_activate(entry, true), allowed != 0);
		UT_ASSERT_EQ(fixture_object_samples, 1);
		UT_ASSERT_EQ(fixture_activate, allowed);
		UT_ASSERT_EQ(fixture_state.private_refcount, 1);
		UT_ASSERT_EQ(fixture_payload, 0);
	}
}

int
main(void)
{
	UT_PLAN(29);
	UT_RUN(test_maintenance_pass_defers_only_proven_pre_mutation_wait);
	UT_RUN(test_vm_does_not_fail_on_exact_unreserved_delivery);
	UT_RUN(test_vm_unconfirmed_terminal_delivery_never_authorizes_old_proof);
	UT_RUN(test_vm_peer_formats_between_arm_and_gate);
	UT_RUN(test_vm_stale_gate_rejects_invalid_mapping_or_proof);
	UT_RUN(test_unproven_not_found_keeps_original_creation_cleanup);
	UT_RUN(test_retired_aux_creator_returns_original_reader_without_abort_or_old_access);
	UT_RUN(test_vm_retains_pin_on_retired_creation_without_a_drop_handoff);
	UT_RUN(test_initialized_remote_aux_uses_ordinary_upper_consumer);
	UT_RUN(test_known_new_aux_keeps_initialization_proof);
	UT_RUN(test_initialized_remote_aux_still_rejects_stale_context);
	UT_RUN(test_initialized_remote_aux_rejects_each_changed_identity);
	UT_RUN(test_vm_post_t3_stale_preserves_reopened_formation);
	UT_RUN(test_vm_post_t3_stale_fences_original_formation);
	UT_RUN(test_actual_aux_post_t3_wait_resamples_proof_without_reinitializing_image);
	UT_RUN(test_actual_aux_post_t3_wait_rejects_later_drift_and_cancellation);
	UT_RUN(test_actual_direct_init_ledger_waits_before_binding_and_activation);
	UT_RUN(test_direct_init_torn_session_resamples_proof_once_at_each_phase);
	UT_RUN(test_actual_direct_init_ledger_wait_rechecks_physical_drift_and_cancel);
	UT_RUN(test_actual_ordinary_preuse_still_requalifies_without_waiting_under_lock);
	UT_RUN(test_actual_writer_object_drift_refuses_before_activation);
	UT_RUN(test_actual_writer_rejected_sample_is_not_refreshed_under_content);
	UT_RUN(test_actual_writer_object_sample_covers_exact_original_target);
	UT_RUN(test_actual_writer_object_scope_does_not_change_other_routes);
	UT_RUN(test_prepared_writer_rejects_old_formation_and_keeps_new_gate_open);
	UT_RUN(test_prepared_writer_fences_original_formation_on_corrupt_ownership);
	UT_RUN(test_direct_init_ledger_rejects_old_formation_and_keeps_new_gate_open);
	UT_RUN(test_direct_init_ledger_fences_original_formation_on_corrupt_ownership);
	UT_RUN(test_actual_normal_prepare_binds_object_sample_after_exact_grant);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

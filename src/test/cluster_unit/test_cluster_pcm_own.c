/*-------------------------------------------------------------------------
 *
 * test_cluster_pcm_own.c
 *	  C1 ownership-reservation and D5a buffer-reuse contract tests.
 *
 * This binary links the production cluster_pcm_own object.  Buffer-manager
 * behavior that cannot be linked standalone is covered in two paired ways:
 * the real reusable decision helpers are exercised here, and the production
 * bufmgr source is checked to prove both eviction paths call those helpers
 * before dropping header authority and use the saved-tag release API.
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_block_io_trace.h"

#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_ic.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_scn.h"
#include "catalog/pg_tablespace_d.h"
#include "cluster/cluster_pcm_own.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_pi_write.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_page_online_plan.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_wait_trace.h"
#include "miscadmin.h"
#include "executor/instrument.h"
#include "pg_trace.h"
#include "pgstat.h"
#include "storage/smgr.h"
#include "port/pg_crc32c.h"
#include "utils/memdebug.h"

#include "cluster/cluster_content_trace.h"
#include "unit_test.h"

/* Generated from the production bufmgr function bodies, never a test rewrite. */
#include "test_cluster_pcm_snapshot_owner.inc"
#include "test_cluster_pcm_checksum_owner.inc"
#include "test_cluster_pcm_page_identity.inc"

#include <errno.h>
#include <limits.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

UT_DEFINE_GLOBALS();

int NBuffers = 4;

static uint32 native_service_wake_workers;
/* The isolated native owner has no PCM directory. Observe its notify;
 * the holder-writeback composition links the real source-drain owner. */
static unsigned native_source_drain_events;
void
cluster_lms_wakeup(int worker)
{
	native_service_wake_workers |= UINT32_C(1) << worker;
}

static union {
	uint64 align;
	char bytes[4096];
} fake_shmem;
static bool fake_found;

/* Compile the real source-copy and retained-finish owners.  Only their
 * process/physical-I/O dependencies are single-descriptor fixtures; the
 * ownership sidecar, image predicates, commit, PG_TRY and returned result
 * remain production code. The unbound-output retry case also writes and
 * reads an owned temporary file; the other cases mock physical I/O. */
static BufferDesc *transition_buf;
static PGIOAlignedBlock transition_page;
static LWLock transition_mapping_lock;
static bool transition_mapping_held;
static bool transition_content_held;
static bool transition_content_busy;
/* Model errfinish resetting the counter only in the new X-source ERROR case. */
static bool transition_x_error_holdoff;
static int transition_x_interrupt_holds;
static void
transition_hold_interrupts(void)
{
	if (transition_x_error_holdoff)
		transition_x_interrupt_holds++;
}
bool cluster_trace_tx_identity = false;
static unsigned guard_trace_count;
static bool guard_trace_error;
static ClusterWaitTrace guard_trace_last;

/* Content-owner publication is tested separately. Keep this consumer fixture
 * independent while compiling the current production capture/emit seams. */
void
cluster_content_trace_capture(const BufferTag *tag pg_attribute_unused(),
							  ClusterContentTraceCut *cut)
{
	memset(cut, 0, sizeof(*cut));
}

void
cluster_content_trace_emit(const ClusterWaitTrace *guard pg_attribute_unused(),
						   const ClusterContentTraceCut *cut pg_attribute_unused())
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
}

uint64
cluster_wait_trace_begin(ClusterWaitTraceKind kind)
{
	return cluster_trace_tx_identity && kind == CLWAIT_PCM_GUARD ? 1 : 0;
}

void
cluster_wait_trace_emit(ClusterWaitTraceKind kind, const ClusterWaitTrace *row)
{
	UT_ASSERT_EQ(kind, CLWAIT_PCM_GUARD);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT(transition_buf == NULL
			  || (pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	guard_trace_count++;
	guard_trace_last = *row;
	if (guard_trace_error)
		pg_re_throw();
}
static LWLockMode transition_content_mode;
static uint32 transition_capabilities;
static unsigned transition_snapshots;
static bool transition_snapshot_error;
static bool transition_first_retain_ok;
static int transition_pin_count;
static int transition_base_pins;
static int transition_flush_count;
static int transition_data_fd = -1;
static bool transition_native_output;
static bool transition_storage_mode;
static bool transition_pi_absent;
static unsigned transition_pi_probes;
static bool transition_flush_error;
static bool transition_flush_leaves_dirty;
static ClusterPageWalBindingV1 transition_page_wal;
static bool transition_wal_prepare_ok = true;
static bool transition_wal_certify_ok = true;
static bool transition_pi_record_ok = true;
static bool transition_pi_record_error;
static bool transition_pi_record_busy;
static unsigned transition_pi_records;
static ClusterPageWalBindingV1 transition_pi_binding;
static int transition_wal_source_changes;
static bool transition_s_prepare;
static unsigned transition_wal_publishes;
static void transition_wal_flush(XLogRecPtr lsn);

uint32
cluster_ic_local_capability_word(void)
{
	return transition_capabilities;
}

bool
cluster_page_wal_flush_source_v1(const ClusterPageWalBindingV1 *binding,
								 ClusterPageWalBindingV1 *certified)
{
	if (!transition_wal_certify_ok)
		return false;
	if ((binding->flags & CLUSTER_PAGE_WAL_NATIVE_FLUSHED) == 0) {
		UT_ASSERT(!transition_content_held);
		transition_wal_flush(PageGetLSN(transition_page.data));
	}
	*certified = *binding;
	certified->flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	return true;
}
bool
cluster_page_wal_same_mutation_v1(const ClusterPageWalBindingV1 *a,
								  const ClusterPageWalBindingV1 *b)
{
	ClusterPageWalBindingV1 x = *a, y = *b;
	x.flags = y.flags = 0;
	return memcmp(&x, &y, sizeof(x)) == 0;
}

static bool
transition_wal_snapshot(Buffer buffer, ClusterPageWalBindingV1 *out, bool output)
{
	if (++transition_snapshots == 3 && transition_snapshot_error)
		pg_re_throw();
	UT_ASSERT(transition_content_held);
	if ((pg_atomic_read_u32(&transition_buf->state) & BM_IO_ERROR) != 0
		&& (!output || (pg_atomic_read_u32(&transition_buf->state) & BM_DIRTY) == 0))
		return false;
	if (transition_page_wal.record_start == 0)
		return false;
	*out = transition_page_wal;
	return true;
}

bool
cluster_page_wal_snapshot_v1(Buffer buffer, ClusterPageWalBindingV1 *out)
{
	return transition_wal_snapshot(buffer, out, false);
}

bool
cluster_page_wal_output_snapshot_v1(Buffer buffer, ClusterPageWalBindingV1 *out)
{
	return transition_wal_snapshot(buffer, out, true);
}
bool
cluster_page_wal_output_binding_absent_v1(Buffer buffer)
{
	static const ClusterPageWalBindingV1 empty;
	UT_ASSERT(transition_content_held);
	UT_ASSERT_EQ(buffer, BufferDescriptorGetBuffer(transition_buf));
	return memcmp(&transition_page_wal, &empty, sizeof(empty)) == 0;
}
bool
cluster_page_wal_clean_source_unbound_v1(BufferDesc *buf)
{
	static const ClusterPageWalBindingV1 empty;
	UT_ASSERT(transition_content_held && transition_content_mode == LW_EXCLUSIVE);
	return memcmp(&transition_page_wal, &empty, sizeof(empty)) == 0;
}
bool
cluster_pcm_lock_pi_obligations_absent_v1(BufferTag tag)
{
	UT_ASSERT(transition_content_held);
	UT_ASSERT(BufferTagsEqual(&tag, &transition_buf->tag));
	transition_pi_probes++;
	return transition_pi_absent;
}
bool
cluster_page_wal_install_matches_v1(Buffer buffer, const ClusterPageWalBindingV1 *expected)
{
	static const ClusterPageWalBindingV1 zero = { 0 };
	ClusterPageWalBindingV1 installed;
	UT_ASSERT(transition_content_held);
	if (memcmp(expected, &zero, sizeof(zero)) == 0)
		return memcmp(&transition_page_wal, &zero, sizeof(zero)) == 0;
	return transition_wal_snapshot(buffer, &installed, false)
		   && memcmp(&installed, expected, sizeof(installed)) == 0;
}
/* D S09 R-A22: the descriptor's first own record since the page was clean.
 * The stubs check the ordering contract: a receiver holds it before the
 * descriptor releases it; a write clears it only after its I/O ended. */
static ClusterPageWalFirstResultV1 transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
static ClusterPageWalBindingV1 transition_first_binding, transition_pi_first;
static bool transition_pi_first_present;
static bool transition_pending_first;
static const ResourceXSourceWalRetainedV1 *transition_pending_proof;
static unsigned transition_first_handovers, transition_first_clears;
static uint64 transition_first_clear_token;

static bool transition_first_drifts;	   /* each observation sees a new record */
static bool transition_flush_clears_first; /* the write's clean finish clears it */

ClusterPageWalFirstResultV1
cluster_page_wal_first_observe_locked_v1(BufferDesc *buf, ClusterPageWalRefV1 *out)
{
	UT_ASSERT((pg_atomic_read_u32(&buf->state) & BM_LOCKED) != 0);
	memset(out, 0, sizeof(*out));
	if (transition_first_state == CLUSTER_PAGE_WAL_FIRST_PRESENT
		|| transition_first_state == CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED) {
		if (transition_first_drifts) {
			transition_first_binding.record_start += 8;
			transition_first_binding.record_end += 8;
		}
		out->start = transition_first_binding.record_start;
		out->token = transition_first_binding.version.mutation_token;
		out->source_flags = transition_first_state == CLUSTER_PAGE_WAL_FIRST_PRESENT ? 1 : 0;
	}
	return transition_first_state;
}
bool
cluster_page_wal_ref_retain_v1(const ClusterPageWalBindingV1 *binding, ClusterPageWalRefV1 *out)
{
	UT_ASSERT(transition_content_held);
	UT_ASSERT_EQ(binding->flags, CLUSTER_PAGE_WAL_NATIVE_FLUSHED);
	if (!transition_first_retain_ok)
		return false;
	memset(out, 0, sizeof(*out));
	out->start = binding->record_start;
	out->token = binding->version.mutation_token;
	out->source_flags = 1;
	return true;
}
bool
cluster_page_wal_ref_read_v1(const ClusterPageWalRefV1 *ref, RelFileLocator locator,
							 ForkNumber forknum, BlockNumber blockno, ClusterPageWalBindingV1 *out)
{
	if (ref->start != transition_first_binding.record_start)
		return false;
	*out = transition_first_binding;
	return true;
}
bool
cluster_page_wal_first_handover_locked_v1(BufferDesc *buf, const ClusterPageWalRefV1 *observed)
{
	UT_ASSERT((pg_atomic_read_u32(&buf->state) & BM_LOCKED) != 0);
	UT_ASSERT(transition_content_held);
	UT_ASSERT(transition_pi_first_present || transition_pending_first);
	UT_ASSERT_EQ(observed->start, transition_first_binding.record_start);
	transition_first_handovers++;
	if (transition_pending_first)
		transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
	return true;
}
bool
cluster_page_wal_first_clear_written_locked_v1(BufferDesc *buf, const ClusterPageWalRefV1 *observed,
											   uint64 written_token)
{
	UT_ASSERT((pg_atomic_read_u32(&buf->state) & BM_LOCKED) != 0);
	UT_ASSERT((pg_atomic_read_u32(&buf->state) & BM_IO_IN_PROGRESS) == 0);
	UT_ASSERT(transition_content_held);
	UT_ASSERT_EQ(observed->start, transition_first_binding.record_start);
	transition_first_clears++;
	transition_first_clear_token = written_token;
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
	return true;
}
bool cluster_pcm_local_pi_record_first_v1(BufferTag tag, const ClusterPageWalBindingV1 *first,
										  const ClusterPageWalBindingV1 *binding);
bool
cluster_pcm_local_pi_record_v1(BufferTag tag, const ClusterPageWalBindingV1 *binding)
{
	return cluster_pcm_local_pi_record_first_v1(tag, NULL, binding);
}
bool
cluster_pcm_local_pi_record_first_v1(BufferTag tag, const ClusterPageWalBindingV1 *first,
									 const ClusterPageWalBindingV1 *binding)
{
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	if (first != NULL) {
		UT_ASSERT_EQ(first->flags, CLUSTER_PAGE_WAL_NATIVE_FLUSHED);
		transition_pi_first = *first;
		transition_pi_first_present = true;
	}
	UT_ASSERT(BufferTagsEqual(&tag, &transition_buf->tag));
	UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(transition_buf->buf_id), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(binding->flags, CLUSTER_PAGE_WAL_NATIVE_FLUSHED);
	if (transition_pi_record_error)
		pg_re_throw();
	if (!transition_pi_record_ok)
		return false;
	transition_pi_binding = *binding;
	transition_pi_records++;
	if (transition_pi_record_busy)
		transition_content_busy = true;
	return true;
}
bool
cluster_page_wal_prepare_install_with_wait_v1(Buffer buffer, const ClusterPageWalBindingV1 *carrier,
											  Page image, ClusterPageWalInstallV1 *prepared,
											  bool *capacity_wait)
{
	UT_ASSERT(transition_content_held);
	*capacity_wait = false;
	if (!transition_wal_prepare_ok)
		return false;
	memset(prepared, 0, sizeof(*prepared));
	prepared->binding = *carrier;
	return true;
}
bool
cluster_page_wal_publish_install_v1(Buffer buffer, ClusterPageWalInstallV1 *prepared)
{
	UT_ASSERT(transition_content_held);
	UT_ASSERT(pg_atomic_read_u64(
				  &ClusterPcmOwnArray[transition_buf->buf_id].resource_x_activation_generation)
			  != 0);
	transition_page_wal = prepared->binding;
	transition_wal_publishes++;
	return true;
}
void
cluster_page_wal_release_install_v1(ClusterPageWalInstallV1 *prepared)
{
	UT_ASSERT(transition_content_held);
}
void
cluster_page_wal_reset_reuse_locked(BufferDesc *buf)
{
	UT_ASSERT((pg_atomic_read_u32(&buf->state) & BM_LOCKED) != 0);
}
static bool transition_real_flush;
static bool transition_hint_dirty_before_output;
static int transition_error_code;
static int transition_data_error_drift;
static unsigned transition_owned_io, transition_io_wakes, transition_io_aborts;
static void transition_production_flush(BufferDesc *buf, SMgrRelation reln, IOObject object,
										IOContext context);
static void transition_production_abort(Buffer buffer);
static bool transition_copy_active;
static bool transition_downgrade_active;
static bool downgrade_notify_ok = true;
static int downgrade_applies, downgrade_notifies, downgrade_fuses;
static ResourceXApplyResult downgrade_preflight;
int cluster_node_id = 0;
static bool transition_wal_error;
static int transition_wal_calls;
static int transition_wal_changes;
bool cluster_enabled = true;
volatile uint32 CritSectionCount;
bool cluster_shared_config;
bool cluster_past_image;
static bool transition_drop_active, transition_prepin_dirty, transition_unpin_dirty;
static bool transition_unpin_installs_x;
static bool cluster_bufmgr_in_gcs_drop;
static unsigned transition_discards, transition_pi_stamps;
#ifdef USE_CLUSTER_UNIT
void (*cluster_gcs_block_test_xlog_flush_hook)(uint64 page_lsn) = NULL;
int (*cluster_gcs_block_test_lsn_drift_hook)(void) = NULL;
#endif
static bool cluster_pcm_x_finish_retain_flush_active;
static bool cluster_pcm_x_finish_retain_flush_io_active;
static bool cluster_pcm_x_finish_retain_flush_error_context_pushed;
static ErrorContextCallback *cluster_pcm_x_finish_retain_flush_error_context_previous;
static ResourceXDeliveryTarget route_target;
static uint64 route_direct_generation, route_direct_token;
static int route_observations, route_binds;
static int route_drift;
static int n_predecessor_header_step;
static int read_reclaim_drift;
static bool read_reclaim_error;
static bool read_unpin_lock_error;
static bool failed_read_lock_error, failed_read_expect_mapping;
static bool failed_read_abort_on_forget, failed_read_other_pin_deferred;
static unsigned failed_read_lock_acquires;
static int failed_read_lock_drift;
static ResourceXApplyResult route_bind_result = RESOURCE_X_APPLY_APPLIED;

/* Only process-local ledger presence is a fixture. The exact production
 * refusal proof, snapshots and reservation abort below are not rewritten. */
typedef struct ClusterPcmXWriterLedgerEntry ClusterPcmXWriterLedgerEntry;
static bool barrier_local_writer;

/* Explicit entry observations; the dispatch, both physical lookup functions,
 * header predicates and actual ownership hold below remain production C. */
ResourceXApplyResult
cluster_pcm_lock_resource_x_delivery_dispatch_observe_exact(
	const ResourceXDecodedFrame *dispatch, int32 master_node,
	ResourceXInstallClaimJoinObservation *out, ResourceXDeliveryTarget *target,
	uint64 *direct_generation_out, uint64 *direct_token_out)
{
	memset(out, 0, sizeof(*out));
	out->request = dispatch->common;
	out->entry_binding_generation = 4;
	out->r4_record_generation = 77;
	out->master_node = master_node;
	out->master_ingress_connection_generation = 61;
	*target = route_target;
	*direct_generation_out = route_direct_generation;
	*direct_token_out = route_direct_token;
	route_observations++;
	if (route_observations > 1) {
		if (route_drift == 1)
			out->entry_binding_generation++;
		else if (route_drift == 2)
			(*direct_token_out)++;
		else if (route_drift == 3)
			target->buffer_id_plus_one = 1;
		else if (route_drift == 4)
			out->request.sender_connection_generation++;
		else if (route_drift == 5)
			out->r4_record_generation++;
	}
	return RESOURCE_X_APPLY_APPLIED;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_delivery_bind_target_exact(
	const ResourceXInstallClaimJoinObservation *observation, int buffer_id,
	const ClusterPcmOwnSnapshot *before, const ClusterPcmOwnSnapshot *after)
{
	UT_ASSERT_EQ(buffer_id, transition_buf->buf_id);
	UT_ASSERT_EQ(observation->request.assertion_sequence, UINT64_C(41));
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(before, after));
	route_binds++;
	return route_bind_result;
}

sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

static uint32
transition_lock_header(BufferDesc *buf)
{
	uint32 state = pg_atomic_read_u32(&buf->state);

	if (read_reclaim_error && transition_content_held
		&& transition_pin_count > transition_base_pins) {
		read_reclaim_error = false;
		pg_re_throw();
	}

	/* A concurrent physical I/O interval changes no ownership identity.
	 * The third sample returns to the exact original physical projection. */
	if (n_predecessor_header_step != 0) {
		if (n_predecessor_header_step <= 2)
			state |= BM_IO_IN_PROGRESS;
		else
			state &= ~BM_IO_IN_PROGRESS;
		n_predecessor_header_step++;
	}
	UT_ASSERT((state & BM_LOCKED) == 0);
	pg_atomic_write_u32(&buf->state, state | BM_LOCKED);
	return state | BM_LOCKED;
}

static bool
transition_lock_acquire(LWLock *lock, LWLockMode mode)
{
	if (lock == &transition_mapping_lock) {
		UT_ASSERT(mode == LW_SHARED || (mode == LW_EXCLUSIVE && transition_drop_active)
				  || (mode == LW_EXCLUSIVE
					  && (pg_atomic_read_u32(&transition_buf->state) & (BM_TAG_VALID | BM_VALID))
							 == BM_TAG_VALID)
				  || (mode == LW_EXCLUSIVE
					  && cluster_pcm_x_revoke_finish_mode(&transition_buf->tag, 0)
							 == CLUSTER_PCM_X_REVOKE_FINISH_DROP));
		UT_ASSERT(!transition_mapping_held);
		if (failed_read_lock_error) {
			failed_read_lock_error = false;
			pg_re_throw();
		}
		transition_mapping_held = true;
		failed_read_lock_acquires++;
		if (failed_read_lock_drift == 1)
			pg_atomic_fetch_or_u32(&transition_buf->state, BM_IO_IN_PROGRESS);
		else if (failed_read_lock_drift == 2)
			pg_atomic_write_u64(&ClusterPcmOwnArray[0].delivery_attempt, 17);
		else if (failed_read_lock_drift == 3)
			transition_buf->tag.blockNum++;
		else if (failed_read_lock_drift == 4)
			pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, UINT64_MAX);
		failed_read_lock_drift = 0;
	} else {
		UT_ASSERT(lock == BufferDescriptorGetContentLock(transition_buf));
		if (read_unpin_lock_error) {
			read_unpin_lock_error = false;
			pg_re_throw();
		}
		if (transition_copy_active && !transition_s_prepare && !transition_downgrade_active) {
			if (cluster_shared_config && transition_capabilities != 0)
				UT_ASSERT(mode == LW_SHARED || mode == LW_EXCLUSIVE);
			else
				UT_ASSERT_EQ(mode, LW_SHARED);
		} else
			UT_ASSERT_EQ(mode, LW_EXCLUSIVE);
		transition_content_mode = mode;
		if (transition_content_busy)
			return false;
		UT_ASSERT(!transition_content_held);
		transition_content_held = true;
		if (transition_x_error_holdoff)
			transition_x_interrupt_holds++;
		if (read_reclaim_drift == 1)
			pg_atomic_fetch_add_u64(&ClusterPcmOwnArray[transition_buf->buf_id].generation, 1);
		else if (read_reclaim_drift == 2)
			pg_atomic_fetch_or_u32(&transition_buf->state, BM_IO_IN_PROGRESS);
		else if (read_reclaim_drift == 3)
			pg_atomic_fetch_add_u64(&ClusterPcmOwnArray[transition_buf->buf_id].reservation_token,
									1);
		else if (read_reclaim_drift == 4)
			transition_buf->tag.blockNum++;
		read_reclaim_drift = 0;
	}
	return true;
}

static void
transition_lock_release(LWLock *lock)
{
	if (lock == &transition_mapping_lock) {
		UT_ASSERT(transition_mapping_held);
		transition_mapping_held = false;
	} else {
		UT_ASSERT(lock == BufferDescriptorGetContentLock(transition_buf));
		UT_ASSERT(transition_content_held);
		if (transition_x_error_holdoff) {
			UT_ASSERT(transition_x_interrupt_holds > 0);
			transition_x_interrupt_holds--;
		}
		transition_content_held = false;
	}
}

void
ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *context)
{
	if (transition_mapping_held)
		callback(&transition_mapping_lock, LW_EXCLUSIVE, context);
	if (transition_content_held)
		callback(BufferDescriptorGetContentLock(transition_buf), LW_EXCLUSIVE, context);
}

static void
transition_pin_locked(BufferDesc *buf, uint32 state)
{
	UT_ASSERT(transition_mapping_held);
	UT_ASSERT_EQ(transition_pin_count, transition_base_pins);
	transition_pin_count++;
	UnlockBufHdr(buf, state + BUF_REFCOUNT_ONE);
}

static void
transition_unpin(BufferDesc *buf)
{
	if (transition_base_pins == 1 && transition_pin_count == 1)
		transition_base_pins = 0;
	UT_ASSERT_EQ(transition_pin_count, transition_base_pins + 1);
	UT_ASSERT(!transition_content_held);
	transition_pin_count--;
	pg_atomic_fetch_sub_u32(&buf->state, BUF_REFCOUNT_ONE);
	if (transition_drop_active && transition_unpin_dirty) {
		transition_unpin_dirty = false;
		pg_atomic_fetch_or_u32(&buf->state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	}
	if (transition_drop_active && transition_unpin_installs_x) {
		/* Concurrent Resource-X install boundary after the old pin is gone. */
		transition_unpin_installs_x = false;
		buf->pcm_state = PCM_STATE_X;
		buf->buffer_type = BUF_TYPE_XCUR;
		pg_atomic_fetch_add_u64(&ClusterPcmOwnArray[buf->buf_id].generation, 1);
	}
}

static void
transition_flush(BufferDesc *buf)
{
	uint32 state = pg_atomic_read_u32(&buf->state);

	if (transition_real_flush) {
		transition_production_flush(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
		return;
	}
	UT_ASSERT(transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, transition_base_pins + 1);
	UT_ASSERT(transition_copy_active || cluster_pcm_x_finish_retain_flush_active);
	UT_ASSERT((state & BM_LOCKED) == 0);
	transition_flush_count++;
	if (transition_flush_error) {
		cluster_pcm_x_finish_retain_flush_io_active = true;
		pg_atomic_write_u32(&buf->state, state | BM_IO_IN_PROGRESS);
		pg_re_throw();
	}
	if (!transition_flush_leaves_dirty)
		pg_atomic_write_u32(&buf->state,
							state & ~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
	if (transition_flush_clears_first && !transition_flush_leaves_dirty)
		transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
}

static void
transition_abort_io(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, BufferDescriptorGetBuffer(transition_buf));
	UT_ASSERT_EQ(transition_pin_count, transition_base_pins + 1);
	/* A finish owner may keep its content-X through exact I/O cleanup. */
	transition_io_aborts++;
	if (transition_real_flush) {
		UT_ASSERT_EQ(transition_owned_io, 1);
		transition_production_abort(buffer);
		return;
	}
	pg_atomic_fetch_and_u32(&transition_buf->state, ~BM_IO_IN_PROGRESS);
	pg_atomic_fetch_or_u32(&transition_buf->state, BM_IO_ERROR);
}

/* Simulate only a concurrent page writer during the real owner's unlocked
 * WAL interval. Sampling, current-image validation and cleanup stay real. */
static void
transition_wal_flush(XLogRecPtr lsn)
{
	Page page = (Page)transition_page.data;

	UT_ASSERT(transition_copy_active || transition_native_output);
	UT_ASSERT(!transition_mapping_held);
	UT_ASSERT(!transition_content_held || cluster_pcm_x_finish_retain_flush_active
			  || transition_native_output);
	UT_ASSERT(transition_s_prepare	   ? transition_pin_count == 0
			  : transition_drop_active ? transition_pin_count <= 1
									   : transition_pin_count == 1);
	UT_ASSERT_EQ(lsn, PageGetLSN(page));
	transition_wal_calls++;
	if (transition_wal_error)
		pg_re_throw();
	if (transition_wal_source_changes > 0) {
		transition_wal_source_changes--;
		transition_page_wal.source.claim.identity.origin_owner_incarnation++;
	}
	if (transition_wal_changes > 0) {
		transition_wal_changes--;
		PageSetLSNPreserveOrigin(page, lsn + UINT64_C(8));
		pg_atomic_fetch_or_u32(&transition_buf->state, BM_DIRTY);
	}
}

/* The real DROP owner has already checked and committed N. Only the mapping
 * table/free-list tail is a single-descriptor fixture; it must see zero pins. */
static void
transition_drop_tail(BufferDesc *buf, uint32 state)
{
	UT_ASSERT(transition_mapping_held);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(state), 0);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf->buf_id), 0);
	if (transition_first_state == CLUSTER_PAGE_WAL_FIRST_PRESENT) {
		UT_ASSERT(transition_pending_first);
		transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
		transition_first_handovers++;
	}
	UnlockBufHdr(
		buf,
		state & ~(BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
	transition_lock_release(&transition_mapping_lock);
}

#define LockBufHdr transition_lock_header
#define BufHdrGetBlock(buf) ((Block)transition_page.data)
#define BufTableHashCode(tag) (0U)
#define BufMappingPartitionLock(hash) ((void)(hash), &transition_mapping_lock)
#define BufTableLookup(lookup_tag, hash)                                                           \
	(BufferTagsEqual((lookup_tag), &transition_buf->tag) ? transition_buf->buf_id : -1)
#define GetBufferDescriptor(id) ((void)(id), transition_buf)
#define LWLockAcquire transition_lock_acquire
#define LWLockConditionalAcquire transition_lock_acquire
#define LWLockRelease transition_lock_release
#define LWLockHeldByMe(lock) ((void)(lock), transition_content_held)
#define LWLockHeldByMeInMode(lock, mode)                                                           \
	((void)(lock), transition_content_held && (mode) == LW_EXCLUSIVE)
#define cluster_bufmgr_pin_for_gcs_locked transition_pin_locked
#define cluster_bufmgr_unpin_for_gcs transition_unpin
#define FlushBuffer(buf, rel, object, context) transition_flush(buf)
#define XLogFlush(lsn) transition_wal_flush(lsn)
#define cluster_gcs_clamp_ship_flush_lsn(lsn) (lsn)
#define AbortBufferIO transition_abort_io
#define InvalidateBufferCommitTailLocked(buf, tag, hash, lock, state, pcm, io)                     \
	transition_drop_tail(buf, state)
/* Injection selector/ERROR logging retain their existing t/406 coverage. */
#ifdef ENABLE_INJECTION
#define TRANSITION_RESTORE_INJECTION
#undef ENABLE_INJECTION
#endif
#undef elog
#define elog(...) ((void)0)
#undef HOLD_INTERRUPTS
#define HOLD_INTERRUPTS() transition_hold_interrupts()
/* Actual FlushBuffer/StartBufferIO/TerminateBufferIO; only storage, wait and
 * ResourceOwner bookkeeping boundaries are fixtures. smgrwrite can ERROR
 * after the real StartBufferIO and callback registration have executed. */
static bool StartBufferIO(BufferDesc *buf, bool forInput);
static void TerminateBufferIO(BufferDesc *buf, bool clear, uint32 flags);
struct ClusterSpaceRecoveryBatchV1;
static void FlushBufferWithAttempt(BufferDesc *buf, SMgrRelation reln, IOObject object,
								   IOContext context, volatile bool *wrote);
static void FlushBufferWithRecovery(BufferDesc *buf, SMgrRelation reln, IOObject object,
									IOContext context,
									const struct ClusterSpaceRecoveryBatchV1 *recovery,
									volatile bool *io_started,
									const struct ClusterPageWalBindingV1 *data_wal,
									volatile bool *write_attempted);
static struct SMgrRelationData transition_smgr;
static BufferUsage transition_usage;
static void
transition_data_write(void)
{
	UT_ASSERT_EQ(transition_owned_io, 1);
	UT_ASSERT(transition_content_held);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_IO_IN_PROGRESS) != 0);
	transition_flush_count++;
	if (transition_flush_error) {
		if (transition_data_error_drift == 1)
			pg_atomic_fetch_add_u64(&ClusterPcmOwnArray[0].generation, 1);
		if (transition_data_error_drift == 2)
			PageSetLSNPreserveOrigin((Page)transition_page.data, 0x12348);
		if (transition_x_error_holdoff)
			transition_x_interrupt_holds = 0;
		pg_re_throw();
	}
	if (transition_data_fd >= 0) {
		UT_ASSERT_EQ(pwrite(transition_data_fd, transition_page.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(fsync(transition_data_fd), 0);
	}
}
static void
transition_io_forget(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, BufferDescriptorGetBuffer(transition_buf));
	UT_ASSERT_EQ(transition_owned_io, 1);
	transition_owned_io--;
}
static void
transition_write_context(void *arg)
{
	(void)arg;
}

static void
transition_enlarge_buffer_ios(void)
{
	if (transition_hint_dirty_before_output) {
		uint32 state = transition_lock_header(transition_buf);

		/* Interleave a second SHARE holder's hint update after FlushBuffer
		 * drops the header and before StartBufferIO takes it again. */
		UT_ASSERT(transition_content_held && transition_content_mode == LW_SHARED);
		UT_ASSERT_EQ(state & (BM_DIRTY | BM_IO_IN_PROGRESS), 0);
		UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_X);
		UnlockBufHdr(transition_buf, state | BM_DIRTY | BM_JUST_DIRTIED);
		transition_hint_dirty_before_output = false;
	}
}
#undef FlushBuffer
#define FlushBuffer transition_production_flush
#undef AbortBufferIO
#define AbortBufferIO transition_production_abort
#undef relpathperm
#define relpathperm(locator, fork) ((char *)NULL)
#define pfree(p) free(p)
#define cluster_bufmgr_pcm_x_retained_image_locked(buf, state) false
#define cluster_smart_fusion false
#define cluster_sf_dep_buffer_flush_blocked(buf) false
#define cluster_space_recovery_flush_permitted_v1(batch, buffer) false
#define ResourceOwnerEnlargeBufferIOs(owner) transition_enlarge_buffer_ios()
#define ResourceOwnerRememberBufferIO(owner, buffer) (transition_owned_io++)
#define ResourceOwnerForgetBufferIO(owner, buffer) transition_io_forget(buffer)
#define WaitIO(buf) pg_re_throw()
#define ConditionVariableBroadcast(cv) (transition_io_wakes++)
#define cluster_lever_h_note_pi_implicit_discard() ((void)0)
#define shared_buffer_write_error_callback transition_write_context
#define smgropen(locator, backend) (&transition_smgr)
#define BufferGetLSN(buf) PageGetLSN((Page)transition_page.data)
#define cluster_storage_mode_enabled() transition_storage_mode
#define RecoveryInProgress() false
#define GetXLogInsertRecPtr() UINT64_MAX
#define PageSetChecksumCopy(page, block) ((char *)(page))
#define pgstat_prepare_io_time() ((instr_time){ 0 })
#define pgstat_count_io_op_time(object, context, op, start, count) ((void)(start))
#define smgrwrite(reln, fork, block, bytes, skip) ((void)(bytes), transition_data_write())
#define cluster_gcs_block_pi_write_note(...) ((void)0)
#define pgBufferUsage transition_usage
#undef ereport
#define ereport(elevel, rest)                                                                      \
	do {                                                                                           \
		if ((elevel) >= ERROR)                                                                     \
			pg_re_throw();                                                                         \
	} while (0)
#define cluster_injection_is_armed(name) false
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#define cluster_block_io_trace_note(...) ((void)0)
#define cluster_block_io_trace_write(...) ((void)0)
#define cluster_pcm_lock_resource_x_source_drain_content_released()                                \
	((void)native_source_drain_events++)
#include "test_cluster_pcm_flush_owner.inc"
#undef cluster_pcm_lock_resource_x_source_drain_content_released
#undef cluster_block_io_trace_write
#undef cluster_block_io_trace_note
#undef CLUSTER_INJECTION_POINT
#undef cluster_injection_is_armed
#undef cluster_space_recovery_flush_permitted_v1
#undef pfree
#undef relpathperm
#undef AbortBufferIO
#define AbortBufferIO transition_abort_io
#undef ereport
#define ereport(elevel, ...) ereport_domain(elevel, TEXTDOMAIN, __VA_ARGS__)
#undef pgBufferUsage
#undef cluster_gcs_block_pi_write_note
#undef smgrwrite
#undef pgstat_count_io_op_time
#undef pgstat_prepare_io_time
#undef PageSetChecksumCopy
#undef GetXLogInsertRecPtr
#undef RecoveryInProgress
#undef cluster_storage_mode_enabled
#undef BufferGetLSN
#undef smgropen
#undef shared_buffer_write_error_callback
#undef cluster_lever_h_note_pi_implicit_discard
#undef ConditionVariableBroadcast
#undef WaitIO
#undef ResourceOwnerForgetBufferIO
#undef ResourceOwnerRememberBufferIO
#undef ResourceOwnerEnlargeBufferIOs
#undef cluster_sf_dep_buffer_flush_blocked
#undef cluster_smart_fusion
#undef cluster_pcm_x_flush_fence_consistent
#undef cluster_bufmgr_pcm_x_retained_image_locked
#undef FlushBuffer
#define FlushBuffer(buf, rel, object, context) transition_flush(buf)
static void
transition_flush_with_output(BufferDesc *buf, volatile bool *wrote)
{
	if (transition_real_flush)
		FlushBufferWithAttempt(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL, wrote);
	else
		transition_flush(buf);
}
#define FlushBufferWithRecovery(buf, rel, object, context, recovery, io, wal, wrote)               \
	transition_flush_with_output(buf, wrote)
#define geterrcode() transition_error_code
#define FlushErrorState() ((void)0)
#define CurrentMemoryContext ((MemoryContext)0)
#define MemoryContextSwitchTo(context) ((void)(context))
#define FlushBufferWithAttempt(buf, rel, object, context, wrote)                                   \
	transition_flush_with_output(buf, wrote)
static ConditionVariableMinimallyPadded native_wait_cvs[4];
static BufferDesc *native_wait_buffer;
static unsigned native_wait_wakes;
static uint32 native_wait_observed_flags;

static void
transition_cv_broadcast(ConditionVariable *cv, const char *owner)
{
	if (strcmp(owner, "cluster_bufmgr_pcm_own_wake_waiters") != 0) {
		transition_io_wakes++;
		return;
	}
	if (native_wait_buffer != NULL) {
		UT_ASSERT(cv == &native_wait_cvs[native_wait_buffer->buf_id].cv);
		UT_ASSERT_EQ(pg_atomic_read_u32(&native_wait_buffer->state) & BM_LOCKED, 0);
		native_wait_observed_flags = cluster_pcm_own_flags_get(native_wait_buffer->buf_id);
		native_wait_wakes++;
	}
}
#define BufferDescriptorGetIOCV(buf) (&native_wait_cvs[(buf)->buf_id].cv)
#define ConditionVariableBroadcast(cv) transition_cv_broadcast(cv, __func__)
#include "test_cluster_pcm_transition_owner.inc"
#undef ConditionVariableBroadcast
#undef BufferDescriptorGetIOCV

/* The native last-private-pin path is production C. Only process-local pin
 * bookkeeping and waiter signalling are fixture boundaries. */
typedef struct AbortReadImagePin {
	int32 refcount;
} AbortReadImagePin;
static AbortReadImagePin abort_read_image_pin;
static unsigned abort_read_image_forgets, abort_read_image_freed, abort_read_image_signals;
static unsigned failed_read_deletes, failed_read_frees;
static bool failed_read_native_commit(BufferDesc *, BufferTag *, uint32, LWLock *, uint32);
static void abort_read_image_unpin(BufferDesc *buf);
static void
abort_read_image_forget_pin(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, BufferDescriptorGetBuffer(transition_buf));
	if (failed_read_expect_mapping)
		UT_ASSERT(transition_mapping_held);
	abort_read_image_forgets++;
	if (failed_read_abort_on_forget) {
		AbortReadImagePin original_pin = abort_read_image_pin;
		failed_read_abort_on_forget = false;
		/* A second process publishes native IO abort after this releaser's
		 * initial sample. If mapping-X is already held, that process's unpin
		 * must wait; otherwise run its complete unpin before resuming A. */
		transition_production_abort(buffer);
		failed_read_other_pin_deferred = transition_mapping_held;
		if (!failed_read_other_pin_deferred) {
			abort_read_image_pin.refcount = 1;
			abort_read_image_unpin(transition_buf);
			abort_read_image_pin = original_pin;
		}
	}
}
#define PrivateRefCountEntry AbortReadImagePin
#define GetPrivateRefCountEntry(buffer, move) ((void)(buffer), &abort_read_image_pin)
#define ResourceOwnerForgetBuffer(owner, buffer) abort_read_image_forget_pin(buffer)
#define ForgetPrivateRefCountEntry(ref) ((void)(ref), abort_read_image_freed++)
#define WaitBufHdrUnlocked(buf) (pg_atomic_read_u32(&(buf)->state) & ~BM_LOCKED)
#define ProcSendSignal(procno) ((void)(procno), abort_read_image_signals++)
#define VALGRIND_MAKE_MEM_NOACCESS(address, bytes) ((void)0)
#define UnpinBuffer abort_read_image_unpin
#define InvalidateBufferCommitLocked failed_read_native_commit
#include "test_cluster_pcm_abort_read_image.inc"
#undef InvalidateBufferCommitLocked
#undef UnpinBuffer
#undef VALGRIND_MAKE_MEM_NOACCESS
#undef ProcSendSignal
#undef WaitBufHdrUnlocked
#undef ForgetPrivateRefCountEntry
#undef ResourceOwnerForgetBuffer
#undef GetPrivateRefCountEntry
#undef PrivateRefCountEntry
#undef FlushBufferWithAttempt
#undef MemoryContextSwitchTo
#undef CurrentMemoryContext
#undef FlushErrorState
#undef geterrcode
static ClusterPcmOwnResult
cluster_bufmgr_pcm_own_finish_x_to_s_downgrade(BufferDesc *, const ClusterPcmOwnSnapshot *,
											   ClusterPcmOwnSnapshot *);
static bool
downgrade_master_notify(BufferTag tag, PcmLockTransition trans, int node, bool remote)
{
	UT_ASSERT(transition_content_held);
	UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(pg_atomic_read_u32(&transition_buf->state) & BM_DIRTY, 0);
	UT_ASSERT(BufferTagsEqual(&tag, &transition_buf->tag));
	UT_ASSERT_EQ(trans, PCM_TRANS_X_TO_S_DOWNGRADE);
	UT_ASSERT_EQ(node, remote ? 2 : cluster_node_id);
	if (cluster_shared_config && transition_page_wal.record_start != 0)
		UT_ASSERT_EQ(transition_pi_records, 1);
	if (!cluster_pcm_legacy_transition_allowed(cluster_shared_config, trans))
		return false;
	if (remote)
		downgrade_notifies++;
	else
		downgrade_applies++;
	return downgrade_notify_ok;
}
#define cluster_pcm_lock_apply_gcs_transition(tag, trans, node)                                    \
	downgrade_master_notify(tag, trans, node, false)
#define cluster_gcs_send_transition_nowait(tag, trans, node)                                       \
	downgrade_master_notify(tag, trans, node, true)
#define cluster_pcm_lock_read_grant_holder_done(service, node)                                     \
	downgrade_master_notify((service)->key.tag, PCM_TRANS_X_TO_S_DOWNGRADE, node, false)
#define cluster_gcs_block_read_grant_holder_notify(service, node)                                  \
	downgrade_master_notify((service)->key.tag, PCM_TRANS_X_TO_S_DOWNGRADE, node, true)
#define cluster_bufmgr_pcm_x_content_write_permitted(buf)                                          \
	(cluster_pcm_own_flags_get((buf)->buf_id) == 0)
#define cluster_itl_page_has_active_slot(page) false
#define cluster_pcm_lock_resource_x_bootstrap_round_x_to_s_preflight_exact(snapshot)               \
	downgrade_preflight
#define cluster_pcm_lock_resource_x_bootstrap_round_note_x_to_s_exact(before, after)               \
	RESOURCE_X_APPLY_NOT_FOUND
#define cluster_bufmgr_resource_x_fail_closed_current() (downgrade_fuses++)
#define cluster_injection_should_skip(name) false
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#include "test_cluster_pcm_downgrade.inc"
#undef CLUSTER_INJECTION_POINT
#undef cluster_injection_should_skip
#undef cluster_bufmgr_resource_x_fail_closed_current
#undef cluster_pcm_lock_resource_x_bootstrap_round_note_x_to_s_exact
#undef cluster_pcm_lock_resource_x_bootstrap_round_x_to_s_preflight_exact
#undef cluster_itl_page_has_active_slot
#undef cluster_bufmgr_pcm_x_content_write_permitted
#undef cluster_gcs_send_transition_nowait
#undef cluster_gcs_block_read_grant_holder_notify
#undef cluster_pcm_lock_read_grant_holder_done
#undef cluster_pcm_lock_apply_gcs_transition

#undef FlushBufferWithRecovery
/* Actual S-source reservation/prepare/abort, with storage and allocation
 * boundaries explicit. The WAL error occurs after the real content release.
 * This existing ownership fixture has no KO instance. The paired
 * test_cluster_ko_source_io exercises the same owner with real KO references. */
#define cluster_ko_directory_io_begin_v3(locator, scope) (memset(scope, 0, sizeof(*(scope))), true)
#define cluster_ko_directory_io_end_v3(scope) true
#define ReservePrivateRefCountEntry() ((void)0)
#define ResourceOwnerEnlargeBuffers(owner) ((void)0)
#define PinBuffer_Locked(buf) abort()
#define UnpinBuffer(buf) abort()
#define smgropen(locator, backend) (&transition_smgr)
#define smgrread(rel, fork, block, dst) memcpy(dst, transition_page.data, BLCKSZ)
#define PageIsVerifiedForFork(page, fork, block, flags) true
#define cluster_bufmgr_pcm_own_observe_s_source_hard_failure(...) ((void)0)
#define cluster_itl_page_has_active_slot(page) false
#define cluster_bufmgr_resource_x_fail_closed_current() (downgrade_fuses++)
#include "test_cluster_pcm_s_prepare.inc"
#undef cluster_bufmgr_resource_x_fail_closed_current
#undef cluster_itl_page_has_active_slot
#undef cluster_ko_directory_io_begin_v3
#undef cluster_ko_directory_io_end_v3
#undef cluster_bufmgr_pcm_own_observe_s_source_hard_failure
#undef PageIsVerifiedForFork
#undef smgrread
#undef smgropen
#undef UnpinBuffer
#undef PinBuffer_Locked
#undef ResourceOwnerEnlargeBuffers
#undef ReservePrivateRefCountEntry
/* Only the terminal map removal and scheduling gaps are fixtures. Real
 * invalidation, copy/flush admission, PI flags and final drop guards execute. */
static bool cluster_bufmgr_convert_to_pi_locked(BufferDesc *buf, uint32 state);
static bool
transition_invalidate_commit(BufferDesc *buf, uint32 state)
{
	UT_ASSERT(transition_mapping_held && (state & BM_LOCKED));
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(state), 0);
	transition_discards++;
	UnlockBufHdr(buf, state & ~(BM_VALID | BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
	transition_lock_release(&transition_mapping_lock);
	return true;
}
static void
transition_drop_gap(const char *name)
{
	if (transition_prepin_dirty && strcmp(name, "cluster-pcm-drop-prepin-window") == 0) {
		transition_prepin_dirty = false;
		pg_atomic_fetch_or_u32(&transition_buf->state,
							   BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	}
}
#undef CLUSTER_INJECTION_POINT
#define CLUSTER_INJECTION_POINT(name) transition_drop_gap(name)
#define cluster_injection_should_skip(name) false
#define cluster_pcm_own_transition(...) ((void)0)
#define cluster_pcm_note_restore_aba_detected() ((void)0)
#define InvalidateBufferCommitLocked(buf, tag, hash, lock, state)                                  \
	transition_invalidate_commit(buf, state)
#define GetPrivateRefCount(buffer) 0
#define cluster_pi_shadow_stamp(id, scn) (transition_pi_stamps++)
#define cluster_scn_current() UINT64_C(1)
#define cluster_lever_h_note_pi_kept() ((void)0)
#define cluster_lever_h_note_pi_ineligible() ((void)0)
#include "test_cluster_pcm_gcs_drop.inc"
#undef cluster_lever_h_note_pi_ineligible
#undef cluster_lever_h_note_pi_kept
#undef cluster_scn_current
#undef cluster_pi_shadow_stamp
#undef GetPrivateRefCount
#undef InvalidateBufferCommitLocked
#undef cluster_pcm_note_restore_aba_detected
#undef cluster_pcm_own_transition
#undef cluster_injection_should_skip
#undef CLUSTER_INJECTION_POINT
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#define cluster_bufmgr_pcm_x_writer_find(buf)                                                      \
	(barrier_local_writer ? (ClusterPcmXWriterLedgerEntry *)(buf) : NULL)
#include "test_cluster_pcm_barrier_proof.inc"
#undef cluster_bufmgr_pcm_x_writer_find
#include "test_cluster_pcm_delivery_route_owner.inc"
#undef HOLD_INTERRUPTS
#undef elog
#ifdef TRANSITION_RESTORE_INJECTION
#define ENABLE_INJECTION 1
#undef TRANSITION_RESTORE_INJECTION
#endif
#undef InvalidateBufferCommitTailLocked
#undef AbortBufferIO
#undef FlushBuffer
#undef cluster_gcs_clamp_ship_flush_lsn
#undef XLogFlush
#undef cluster_bufmgr_unpin_for_gcs
#undef cluster_bufmgr_pin_for_gcs_locked
#undef LWLockHeldByMeInMode
#undef LWLockHeldByMe
#undef LWLockRelease
#undef LWLockConditionalAcquire
#undef LWLockAcquire
#undef BufTableLookup
#undef GetBufferDescriptor
#undef BufMappingPartitionLock
#undef BufTableHashCode
#undef BufHdrGetBlock
#undef LockBufHdr

/* Complete production post-retention finish/PG_TRY/defer/publish consumer.
 * Physical owners are real; entry/publish effects below check call ordering.
 * Their exact shared-state transitions run separately in the PCM unit. */
static int source_finish_fuses;
static int source_finish_owner_releases;
static int source_finish_defer_calls;
static ResourceXApplyResult source_finish_defer_result = RESOURCE_X_APPLY_APPLIED;
static ResourceXApplyResult source_finish_pair_result = RESOURCE_X_APPLY_NOT_FOUND;
static int source_finish_publishes;
static int retained_drain_yields;
static ResourceXApplyResult retained_drain_yield_result;
static ErrorData source_finish_error = { .message = "fixture flush failure" };

bool
cluster_pcm_lock_resource_x_holder_pair_wal_retained_exact(const ResourceXDecodedFrame *block,
														   int32 master, uint64 generation,
														   ResourceXSourceWalRetainedV1 *out)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	if (transition_pending_proof == NULL)
		return false;
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT_EQ(generation, transition_pending_proof->source_generation);
	UT_ASSERT(BufferTagsEqual(&block->common.logical_assertion.resource, &transition_buf->tag));
	*out = *transition_pending_proof;
	return true;
}

static ResourceXApplyResult
source_finish_publish(void)
{
	UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	source_finish_publishes++;
	return RESOURCE_X_APPLY_APPLIED;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_source_finish_defer_exact(const ResourceXDecodedFrame *block,
													  int32 master_node,
													  const ClusterPcmOwnSnapshot *revoking,
													  const ResourceXLocalOwnerHandle *owner,
													  int buffer_id)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, 1);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&transition_buf->state)), 1);
	UT_ASSERT_EQ(master_node, 0);
	UT_ASSERT_EQ(buffer_id, transition_buf->buf_id);
	UT_ASSERT(BufferTagsEqual(&block->common.logical_assertion.resource, &revoking->tag));
	UT_ASSERT_EQ(owner->buffer_ownership_generation, revoking->generation);
	source_finish_defer_calls++;
	return source_finish_defer_result;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_holder_pair_publish_needed_exact(
	const ResourceXAssertion *assertion pg_attribute_unused(),
	uint64 sequence pg_attribute_unused(), int32 master_node pg_attribute_unused(),
	uint64 session pg_attribute_unused())
{
	/* A selected-S pair is not provided by this X-owner fixture. */
	return source_finish_pair_result;
}

static bool
source_finish_release(ResourceXLocalOwnerHandle *owner pg_attribute_unused(), bool *held)
{
	if (held == NULL || !*held)
		return true;
	source_finish_owner_releases++;
	*held = false;
	return true;
}

static ResourceXApplyResult
retained_drain_yield(ResourceXLocalOwnerHandle *owner pg_attribute_unused())
{
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	retained_drain_yields++;
	return retained_drain_yield_result;
}

static ResourceXApplyResult
retained_drain_release(ResourceXLocalOwnerHandle *owner pg_attribute_unused())
{
	source_finish_owner_releases++;
	return RESOURCE_X_APPLY_APPLIED;
}

/* Only the shared reservation is an input seam here. The GCS consumer,
 * descriptor mapping/pin/content checks, native generation commit and unwind
 * below are the actual production functions. Real PCM ownership is covered
 * separately by test_cluster_resource_x_s_source. */
static ClusterPcmOwnSnapshot acquire_source_prepared;
static uint8 acquire_source_mode = PCM_STATE_X;
static bool acquire_source_holder;
static ResourceXDecodedFrame acquire_source_image;
static ResourceXAcquireSSourceState acquire_source_pair_state;
static int acquire_source_reads, acquire_source_publishes;
static ClusterPcmOwnSnapshot acquire_source_carrier;
static int acquire_source_handoffs;
static ResourceXApplyResult acquire_source_read_result, acquire_source_publish_result;

ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(const ResourceXDecodedFrame *block,
															int32 master, int32 *id,
															ClusterPcmOwnSnapshot *native,
															ResourceXDecodedFrame *image,
															ResourceXAcquireSSourceState *state)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT(block->has_acquire_decision);
	acquire_source_reads++;
	if (acquire_source_read_result != RESOURCE_X_APPLY_APPLIED)
		return acquire_source_read_result;
	*id = transition_buf->buf_id;
	*native = acquire_source_prepared;
	*image = acquire_source_image;
	*state = acquire_source_pair_state;
	return RESOURCE_X_APPLY_APPLIED;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(const ResourceXDecodedFrame *block,
														   int32 master, int32 id,
														   const ClusterPcmOwnSnapshot *prepared,
														   const ClusterPcmOwnSnapshot *finished)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT(block->has_acquire_decision);
	UT_ASSERT_EQ(id, transition_buf->buf_id);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(prepared, &acquire_source_prepared));
	if (block->common.target_mode == PCM_STATE_S) {
		UT_ASSERT_EQ(finished->generation,
					 prepared->generation + (prepared->pcm_state == PCM_STATE_X ? 1 : 0));
		UT_ASSERT_EQ(finished->pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(finished->buffer_type,
					 prepared->pcm_state == PCM_STATE_X ? BUF_TYPE_SCUR : prepared->buffer_type);
		UT_ASSERT_EQ(finished->flags, 0);
	} else {
		UT_ASSERT_EQ(finished->generation, prepared->generation + 1);
		UT_ASSERT_EQ(finished->pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(finished->buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(finished->flags, PCM_OWN_FLAG_REVOKING);
	}
	UT_ASSERT_EQ(finished->reservation_token, prepared->reservation_token);
	acquire_source_publishes++;
	if (acquire_source_publish_result == RESOURCE_X_APPLY_APPLIED) {
		acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED;
		acquire_source_carrier = *finished;
	}
	return acquire_source_publish_result;
}

/* Shared carrier ownership is the input seam. Real native pin/content/fence
 * operations below must produce the exact completion consumed here. */
ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_preemption_exact(const ResourceXSourceDrainWork *work,
													   const ResourceXDecodedFrame *block,
													   int32 buffer_id,
													   const ClusterPcmOwnSnapshot *pending,
													   ResourceXDecodedAcquireIntent *episode)
{
	return RESOURCE_X_APPLY_NOT_FOUND;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_preemption_resume_exact(
	const ResourceXDecodedFrame *block, int32 master, int32 buffer_id,
	const ClusterPcmOwnSnapshot *pending, ResourceXDecodedAcquireIntent *episode)
{
	return RESOURCE_X_APPLY_NOT_FOUND;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_preemption_abort_exact(
	const ResourceXSourceDrainWork *work, const ResourceXDecodedFrame *block, int32 buffer_id,
	const ResourceXDecodedAcquireIntent *episode)
{
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(
	const ResourceXDecodedFrame *block, int32 master, int32 *id, ClusterPcmOwnSnapshot *pending)
{
	UT_ASSERT(block->has_acquire_decision);
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, 0);
	if (acquire_source_pair_state != RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED)
		return RESOURCE_X_APPLY_LOCAL_WAIT;
	*id = 0;
	*pending = acquire_source_carrier;
	return pending->flags == 0 ? RESOURCE_X_APPLY_DUPLICATE : RESOURCE_X_APPLY_APPLIED;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(const ResourceXDecodedFrame *block,
														   int32 master, int32 id,
														   const ClusterPcmOwnSnapshot *pending,
														   const ClusterPcmOwnSnapshot *completed)
{
	ClusterPcmOwnSnapshot expected = *pending;
	UT_ASSERT(block->has_acquire_decision);
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT_EQ(id, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(pending, &acquire_source_carrier));
	expected.flags = 0;
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&expected, completed));
	acquire_source_carrier = *completed;
	acquire_source_handoffs++;
	return RESOURCE_X_APPLY_APPLIED;
}

#undef ereport
#define ereport(...) ((void)0)
#define CurrentMemoryContext ((MemoryContext)0)
#define MemoryContextSwitchTo(context) ((void)(context))
#define CopyErrorData() (&source_finish_error)
#define FreeErrorData(error) ((void)(error))
#define FlushErrorState() ((void)0)
#define cluster_pcm_lock_resource_x_holder_status_exact(assertion, output)                         \
	((void)(assertion), memset(output, 0, sizeof(*(output))), RESOURCE_X_APPLY_NOT_FOUND)
#define cluster_pcm_lock_resource_x_holder_image_exact(assertion, output)                          \
	((void)(assertion), memset(output, 0, sizeof(*(output))), RESOURCE_X_APPLY_NOT_FOUND)
#define cluster_pcm_lock_resource_x_terminal_x_revoke_finish_drop_exact(...)                       \
	RESOURCE_X_APPLY_INVALID
#define cluster_pcm_lock_resource_x_holder_pair_publish_exact(...) source_finish_publish()
#define gcs_block_resource_x_fail_closed_current() (source_finish_fuses++)
#define gcs_block_resource_x_terminal_owner_release source_finish_release
#include "test_cluster_pcm_source_finish_consumer.inc"

/* Execute the production drain and common cleanup blocks with real bufmgr
 * pin/abort owners. Only the entry-local yield/release effects are fixtures. */
#define cluster_pcm_lock_resource_x_terminal_x_revoke_yield_exact(owner, now)                      \
	((void)(now), retained_drain_yield(owner))
#define cluster_pcm_lock_resource_x_terminal_x_revoke_release_exact retained_drain_release
#define gcs_block_pcm_x_monotonic_us() UINT64_C(1)
#define cluster_page_wal_ref_release_v1(...) ((void)0)
#define gcs_block_pcm_x_resource_x_abort_pre_arm(...) false
static ResourceXApplyResult
retained_drain_consume(ClusterPcmOwnHeldXRevoke held_x_revoke)
{
	ResourceXDecodedFrame frame = { 0 };
	const ResourceXDecodedFrame *block = &frame;
	ResourceXLocalOwnerHandle target_revoke_owner = { 0 };
	ClusterPcmOwnSnapshot revoking = held_x_revoke.revoking;
	BufferDesc *buf pg_attribute_unused() = transition_buf;
	ClusterPcmOwnResult own_result;
	ResourceXApplyResult failure_result = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
	ClusterWaitTrace retained_drain_trace pg_attribute_unused() = { 0 };
	ClusterContentTraceCut retained_content_cut = { 0 };
	bool tagless_target_x = true, target_x_retain = true, semantic_retained = false;
	bool held_x_revoke_active = true, target_revoke_owner_held = true, revoke_started = true;
	int32 resource_master_node = 0;
	uint64 writer_r4_generation = 77;
	const char *failure_stage pg_attribute_unused() = NULL;

	frame.common.logical_assertion.resource = revoking.tag;
	frame.common.logical_assertion.requester_node = 2;
	frame.common.assertion_sequence = 91;
	frame.common.resource_formation = 17;
	frame.common.master_session_incarnation = 31;
	frame.common.base_authority_generation = 41;
	frame.common.sender_connection_generation = 51;
#include "test_cluster_pcm_retained_drain_consumer.inc"
	return RESOURCE_X_APPLY_APPLIED;
#define control_s_loan false
#define gcs_block_resource_x_control_s_abort(block, buf, snapshot, episode)                        \
	(abort(), CLUSTER_PCM_OWN_INVALID)
#include "test_cluster_pcm_pre_retained_cleanup.inc"
#undef gcs_block_resource_x_control_s_abort
#undef control_s_loan
}
#undef gcs_block_pcm_x_resource_x_abort_pre_arm
#undef cluster_page_wal_ref_release_v1
#undef gcs_block_pcm_x_monotonic_us
#undef cluster_pcm_lock_resource_x_terminal_x_revoke_release_exact
#undef cluster_pcm_lock_resource_x_terminal_x_revoke_yield_exact
#undef gcs_block_resource_x_terminal_owner_release
#undef gcs_block_resource_x_fail_closed_current
#undef cluster_pcm_lock_resource_x_holder_pair_publish_exact
#undef cluster_pcm_lock_resource_x_terminal_x_revoke_finish_drop_exact
#undef cluster_pcm_lock_resource_x_holder_image_exact
#undef cluster_pcm_lock_resource_x_holder_status_exact
#undef FlushErrorState
#undef FreeErrorData
#undef CopyErrorData
#undef MemoryContextSwitchTo
#undef CurrentMemoryContext
#undef ereport

/* The real target prepare refusal branches execute against the same real
 * sidecar snapshots.  Unreached mutation/claim dependencies fail the test;
 * they never stand in for successful authority or installation. */
static int
target_prepare_unexpected(void)
{
	UT_ASSERT(false);
	return 0;
}

#define GetBufferDescriptor(id) ((void)(id), transition_buf)
#define LWLockConditionalAcquire transition_lock_acquire
#define LWLockRelease transition_lock_release
#define LWLockHeldByMe(lock) ((void)(lock), transition_content_held)
#define BufferGetPage(buffer) ((void)(buffer), (Page)transition_page.data)
#define cluster_pcm_lock_resource_x_bootstrap_round_direct_init_snapshot_exact(...)                \
	(target_prepare_unexpected(), false)
#define cluster_pcm_lock_resource_x_bootstrap_round_direct_init_matches_exact(...)                 \
	(target_prepare_unexpected(), false)
#define cluster_pcm_lock_resource_x_install_claim_snapshot_exact(...)                              \
	(target_prepare_unexpected(), RESOURCE_X_APPLY_INVALID)
#define cluster_pcm_lock_resource_x_install_claim_bind_t1_delivery_exact(...)                      \
	(target_prepare_unexpected(), RESOURCE_X_APPLY_INVALID)
#define gcs_block_pcm_x_resource_x_install_target_image_exact(...)                                 \
	(target_prepare_unexpected(), CLUSTER_PCM_OWN_CORRUPT)
#define cluster_bufmgr_pcm_own_handoff_s_revoke_to_x_reservation(...)                              \
	(target_prepare_unexpected(), CLUSTER_PCM_OWN_CORRUPT)
#define cluster_bufmgr_pcm_own_handoff_revoke_to_x_reservation(...)                                \
	(target_prepare_unexpected(), CLUSTER_PCM_OWN_CORRUPT)
#define cluster_bufmgr_pcm_own_finish_x_commit(...)                                                \
	(target_prepare_unexpected(), CLUSTER_PCM_OWN_CORRUPT)
#include "test_cluster_pcm_target_prepare.inc"
#undef cluster_bufmgr_pcm_own_finish_x_commit
#undef cluster_bufmgr_pcm_own_handoff_revoke_to_x_reservation
#undef cluster_bufmgr_pcm_own_handoff_s_revoke_to_x_reservation
#undef gcs_block_pcm_x_resource_x_install_target_image_exact
#undef cluster_pcm_lock_resource_x_install_claim_bind_t1_delivery_exact
#undef cluster_pcm_lock_resource_x_install_claim_snapshot_exact
#undef cluster_pcm_lock_resource_x_bootstrap_round_direct_init_matches_exact
#undef cluster_pcm_lock_resource_x_bootstrap_round_direct_init_snapshot_exact
#undef BufferGetPage
#undef LWLockHeldByMe
#undef LWLockRelease
#undef LWLockConditionalAcquire
#undef GetBufferDescriptor

static ResourceXApplyResult
source_finish_consume(ClusterPcmOwnHeldXRevoke *input, bool held_source)
{
	ResourceXLocalOwnerHandle target_revoke_owner = { 0 };
	ResourceXDecodedFrame frame = { 0 };

	frame.body.image_envelope.source_carrier_generation = input->revoking.generation + 1;
	frame.common.logical_assertion.resource = input->revoking.tag;
	frame.common.logical_assertion.requester_node = 2;
	frame.common.assertion_sequence = 91;
	frame.common.resource_formation = 17;
	frame.common.master_session_incarnation = 31;
	frame.common.base_authority_generation = 41;
	frame.common.sender_connection_generation = 51;
	PageSetLSNPreserveOrigin((Page)frame.body.image_envelope.page_bytes, UINT64_C(0x12340));
	if (transition_pending_proof != NULL) {
		memcpy(frame.body.image_envelope.page_bytes, transition_page.data, BLCKSZ);
		frame.body.image_envelope.page_wal = transition_pending_proof->latest;
		frame.body.image_envelope.page_checksum = transition_pending_proof->page_checksum;
	}
	target_revoke_owner.buffer_ownership_generation = input->revoking.generation;
	return gcs_block_resource_x_source_finish_owned(
		&frame, 0, 77, transition_buf, input->revoking, &frame, *input, target_revoke_owner,
		held_source, held_source, held_source, false, RESOURCE_X_APPLY_APPLIED);
}

static void acquire_source_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry);

static ResourceXApplyResult
acquire_source_consume(void)
{
	ResourceXDecodedFrame block = { 0 };
	ClusterPcmOwnHeldXRevoke held = { 0 };
	ResourceXLocalOwnerHandle owner = { 0 };
	block.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	block.has_acquire_decision = true;
	block.common.logical_assertion.resource = acquire_source_prepared.tag;
	block.common.logical_assertion.requester_node = 2;
	block.common.target_mode = acquire_source_mode;
	block.common.resource_formation = 17;
	block.body.acquire_decision.source_node = acquire_source_holder ? 2 : cluster_node_id;
	return gcs_block_resource_x_source_finish_owned(
		&block, 0, 77, transition_buf, acquire_source_prepared, &acquire_source_image, held, owner,
		false, false, false, false, RESOURCE_X_APPLY_APPLIED);
}

/* Actual background callback with controlled membership/session observations.
 * Its winning continuation runs the real physical/pin/finish consumer above;
 * only the entry claim transfer is provided by this single-owner fixture. */
static PcmXSessionAuthResult source_tick_sample;
static ClusterPcmOwnHeldXRevoke *source_tick_held;
static int source_tick_runs, source_tick_leaves, source_tick_notifications;
static ResourceXApplyResult source_tick_peer_result = RESOURCE_X_APPLY_APPLIED;

static ClusterSemanticAdmissionResult
source_tick_enter(uint64 feature, ClusterSemanticAdmissionSide side,
				  ClusterSemanticAdmissionToken *admission)
{
	admission->entered = true;
	admission->feature_bit = feature;
	admission->side = side;
	admission->record_generation = 77;
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

static PcmXSessionAuthResult
source_tick_snapshot(const BufferTag *tag, ResourceXGateSnapshot *gate, int32 *master,
					 uint64 *session)
{
	UT_ASSERT(BufferTagsEqual(tag, &source_tick_held->revoking.tag));
	memset(gate, 0, sizeof(*gate));
	gate->formation = 17;
	*master = 0;
	*session = source_tick_sample == PCM_X_SESSION_AUTH_OK ? 31 : 0;
	return source_tick_sample;
}

static ResourceXApplyResult
source_tick_run(const ResourceXAcquisitionRef *ref, const ClusterSemanticAdmissionToken *admission,
				int32 master, uint64 session,
				const ClusterWaitPcmAdmission *observation pg_attribute_unused())
{
	UT_ASSERT(BufferTagsEqual(&ref->assertion.resource, &source_tick_held->revoking.tag));
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT_EQ(session, UINT64_C(31));
	UT_ASSERT_EQ(admission->record_generation, UINT64_C(77));
	source_tick_runs++;
	return source_finish_consume(source_tick_held, true);
}

#define MyBackendType B_LMS
#define cluster_semantic_activation_enter source_tick_enter
#define cluster_semantic_activation_recheck(token) ((token)->entered)
#define cluster_semantic_activation_leave(token) ((token)->entered = false, source_tick_leaves++)
#define gcs_block_resource_x_gate_session_snapshot(tag, gate, master, session)                     \
	(source_tick_snapshot(tag, gate, master, session) == PCM_X_SESSION_AUTH_OK)
#define gcs_block_resource_x_gate_session_snapshot_result source_tick_snapshot
#define gcs_block_pcm_x_resource_x_peer_ready_exact(node, generation)                              \
	((void)(node), *(generation) = 61, true)
#define gcs_block_resource_x_target_peer_matches_exact(token, node, generation)                    \
	((token)->entered && (node) == 0 && (generation) == 61                                         \
	 && source_tick_peer_result == RESOURCE_X_APPLY_APPLIED)
#define gcs_block_resource_x_target_peer_result_exact(token, node, generation)                     \
	((token)->entered && (node) == 0 && (generation) == 61 ? source_tick_peer_result               \
														   : RESOURCE_X_APPLY_STALE)
#define gcs_block_resource_x_source_finish_run_exact source_tick_run
#define gcs_block_pcm_service_admission(out, admission, gate, stage, node, session, ingress)       \
	memset((out), 0, sizeof(*(out)))
#define gcs_block_resource_x_stage_ready_tag(tag) ((void)(tag), source_tick_notifications++)
#include "test_cluster_pcm_source_finish_tick.inc"
#undef gcs_block_pcm_service_admission
#undef gcs_block_resource_x_stage_ready_tag
#undef gcs_block_resource_x_source_finish_run_exact
#undef gcs_block_resource_x_target_peer_matches_exact
#undef gcs_block_resource_x_target_peer_result_exact
#undef gcs_block_pcm_x_resource_x_peer_ready_exact
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef gcs_block_resource_x_gate_session_snapshot
#undef cluster_semantic_activation_leave
#undef cluster_semantic_activation_recheck
#undef cluster_semantic_activation_enter
#undef MyBackendType

/* The native capture/abort functions above are production. Only original
 * PCM record handoff, peer samples and semantic admission are seams here. */
static ResourceXApplyResult capture_handoff_result, capture_domain_result;
static unsigned capture_handoffs, capture_domain_checks;
static bool capture_expected_standard_main;
static bool capture_throw, capture_domain_after_prepare, capture_peer_missing;
static ResourceXSourceDrainWork capture_work;
static ResourceXDecodedFrame capture_block;
static ClusterSemanticAdmissionToken capture_admission;
static ResourceXGateSnapshot capture_gate;

ResourceXApplyResult
cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
	const ResourceXSourceDrainWork *work, int32 id, const ClusterPcmOwnSnapshot *prepared,
	const char page[BLCKSZ], const ClusterPageWalBindingV1 *wal pg_attribute_unused(),
	uint32 requester, uint32 master, bool standard_main)
{
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT(memcmp(work, &capture_work, sizeof(*work)) == 0);
	UT_ASSERT_EQ(id, transition_buf->buf_id);
	UT_ASSERT_EQ(requester, 83);
	UT_ASSERT_EQ(master, 61);
	UT_ASSERT_EQ(prepared->flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(memcmp(page, transition_page.data, BLCKSZ), 0);
	UT_ASSERT_EQ(standard_main, capture_expected_standard_main);
	capture_handoffs++;
	if (capture_throw)
		pg_re_throw();
	if (capture_handoff_result == RESOURCE_X_APPLY_APPLIED) {
		acquire_source_prepared = *prepared;
		memcpy(acquire_source_image.body.acquire_image.original_image.page_bytes, page, BLCKSZ);
		acquire_source_image.body.acquire_image.original_image.source_carrier_generation
			= prepared->generation
			  + (work->request.target_mode == PCM_STATE_S && prepared->pcm_state == PCM_STATE_S
					 ? 0
					 : 1);
	}
	return capture_handoff_result;
}

static ResourceXApplyResult
capture_domain_check(void)
{
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	capture_domain_checks++;
	return capture_domain_after_prepare && capture_domain_checks == 1 ? RESOURCE_X_APPLY_APPLIED
																	  : capture_domain_result;
}

static bool
capture_peer_sample(int32 node, uint32 required, uint32 *capability, uint32 *connection)
{
	UT_ASSERT_EQ(node, capture_work.request.logical_assertion.requester_node);
	UT_ASSERT_EQ(required, PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1);
	*capability = capture_peer_missing ? 0 : required;
	*connection = capture_peer_missing ? 0 : 83;
	return !capture_peer_missing;
}

static bool
capture_master_sample(uint32 *connection)
{
	*connection = 61;
	return true;
}

/* These original native-capture cases have no retained coverage job. The
 * separate source-coverage composition exercises its real entry and job. */
static ResourceXApplyResult
capture_coverage_absent(const ResourceXSourceDrainWork *work, const ResourceXDecodedFrame *frame)
{
	return RESOURCE_X_APPLY_NOT_FOUND;
}
static ResourceXApplyResult
capture_coverage_unexpected(void)
{
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
#define cluster_pcm_lock_resource_x_source_capture_probe_exact capture_coverage_absent
#define cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(...)                    \
	capture_coverage_unexpected()
#define cluster_pi_writeback_source_begin_v1(...)                                                  \
	(capture_coverage_unexpected(), CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT)
#define cluster_semantic_activation_recheck(token) ((token)->entered)
#define gcs_block_resource_x_gate_session_recheck_result(...) capture_domain_check()
#define gcs_block_resource_x_target_peer_result_exact(...) RESOURCE_X_APPLY_APPLIED
#define cluster_sf_peer_capability_word_sample capture_peer_sample
#define gcs_block_pcm_x_resource_x_peer_ready_exact(node, connection)                              \
	capture_master_sample(connection)
#define gcs_block_resource_x_fail_closed_current() (source_finish_fuses++)
#define GetBufferDescriptor(id) ((void)(id), transition_buf)
#define ereport(elevel, ...) ereport_domain(elevel, TEXTDOMAIN, __VA_ARGS__)
#define cluster_shared_catalog true
#define cluster_itl_page_has_active_slot(page) false
#define cluster_lever_g_note_active_itl_transfer() UT_ASSERT(false)
#define LockBufHdr transition_lock_header
#define MyBackendType B_LMS
#define cluster_pcm_lock_resource_x_source_drain_content_released()                                \
	((void)native_source_drain_events++)
#include "test_cluster_pcm_s_capture_consumer.inc"
#undef cluster_pcm_lock_resource_x_source_drain_content_released
#undef MyBackendType
#undef LockBufHdr
#undef cluster_lever_g_note_active_itl_transfer
#undef cluster_itl_page_has_active_slot
#undef cluster_shared_catalog
#undef ereport
#undef cluster_pcm_lock_resource_x_source_capture_probe_exact
#undef cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact
#undef cluster_pi_writeback_source_begin_v1
#undef GetBufferDescriptor
#undef gcs_block_resource_x_fail_closed_current
#undef gcs_block_pcm_x_resource_x_peer_ready_exact
#undef cluster_sf_peer_capability_word_sample
#undef gcs_block_resource_x_target_peer_result_exact
#undef gcs_block_resource_x_gate_session_recheck_result
#undef cluster_semantic_activation_recheck

/* Entry/clock/logging dependencies for the actual ordinary pre-assert
 * consumer. Physical snapshots, candidate validation, coherent B-E-B and
 * the rejection/retry block are compiled verbatim from production. */
static ResourceXTargetInstallFollowState preassert_entry_state;
static int preassert_fuses;
static int preassert_failure_records;
static int preassert_iterations;
static uint64 preassert_now_us;
static ClusterPcmOwnEntry *preassert_wait_entry;
static int preassert_sleeps;
static bool preassert_observation_unowned;
static int preassert_entry_captures;
static int preassert_entry_foreign_tag;

static ResourceXApplyResult
gcs_block_resource_x_target_own_observation_result(const ClusterPcmOwnSnapshot *own,
												   const BufferTag *resource, bool unowned);

static ResourceXApplyResult
preassert_wait_for_owner(BufferDesc *buf, const ClusterPcmOwnSnapshot *observed, uint64 deadline)
{
	UT_ASSERT(buf != NULL && observed->flags == PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(deadline, 0); /* mandatory caller */
	preassert_sleeps++;
	if (preassert_wait_entry != NULL) {
		pg_atomic_fetch_add_u64(&preassert_wait_entry->generation, 2);
		pg_atomic_write_u32(&preassert_wait_entry->flags, 0);
		preassert_wait_entry = NULL;
	}
	return RESOURCE_X_APPLY_REOBSERVE;
}

static void
gcs_block_resource_x_fail_closed_current(void)
{
	preassert_fuses++;
}

ResourceXTargetInstallFollowState
cluster_pcm_lock_resource_x_bootstrap_round_target_install_capture_exact(
	const ResourceXAssertion *assertion, int32 master_node, uint64 formation, uint64 session,
	uint64 r4_generation, uint32 requester_connection, uint32 master_connection, uint64 retry_slice,
	uint64 deadline, const ClusterPcmOwnSnapshot *observed, ResourceXTargetInstallContinuation *out)
{
	preassert_entry_captures++;
	if (!BufferTagsEqual(&assertion->resource, &observed->tag))
		preassert_entry_foreign_tag++;
	UT_ASSERT_EQ(master_node, 3);
	UT_ASSERT_EQ(formation, 2);
	UT_ASSERT_EQ(session, UINT64_C(842236411871794));
	UT_ASSERT_EQ(r4_generation, 6);
	UT_ASSERT_EQ(requester_connection, 8);
	UT_ASSERT_EQ(master_connection, 8);
	UT_ASSERT_EQ(retry_slice, 10000);
	UT_ASSERT_EQ(deadline, UINT64_C(234641943560));
	memset(out, 0, sizeof(*out));
	return preassert_entry_state;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_bootstrap_round_failure_snapshot_exact(
	const ResourceXAssertion *assertion, int32 master_node, uint64 formation, uint64 session,
	uint64 r4_generation, uint32 requester_connection, uint32 master_connection, uint64 retry_slice,
	ResourceXBootstrapRoundFailureSnapshot *out)
{
	(void)assertion;
	(void)master_node;
	(void)formation;
	(void)session;
	(void)r4_generation;
	(void)requester_connection;
	(void)master_connection;
	(void)retry_slice;
	memset(out, 0, sizeof(*out));
	return RESOURCE_X_APPLY_NOT_FOUND;
}

static bool creation_fixture_unowned;
static bool creation_fixture_change;
static int creation_fixture_calls;
static ResourceXApplyResult creation_fixture_result;

bool
ClusterBufferDirectInitObservationUnowned(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	return creation_fixture_unowned;
}

ResourceXApplyResult
cluster_pcm_lock_resource_x_aux_creation_reobserve_exact(
	const ResourceXAssertion *assertion, int32 master_node, uint64 formation, uint64 master_session,
	uint64 r4_generation, uint32 requester_connection, uint32 master_connection,
	const ResourceXCallerWitness *caller, uint64 pending_generation, uint64 reservation_token,
	const ClusterPcmOwnSnapshot *observed)
{
	UT_ASSERT_NOT_NULL(assertion);
	UT_ASSERT_NOT_NULL(caller);
	UT_ASSERT_NOT_NULL(observed);
	UT_ASSERT_EQ(master_node, 3);
	UT_ASSERT_EQ(formation, 2);
	UT_ASSERT_EQ(master_session, 31);
	UT_ASSERT_EQ(r4_generation, 6);
	UT_ASSERT_EQ(requester_connection, 8);
	UT_ASSERT_EQ(master_connection, 8);
	UT_ASSERT_EQ(pending_generation, 0);
	UT_ASSERT_EQ(reservation_token, 1);
	creation_fixture_calls++;
	if (creation_fixture_change)
		pg_atomic_fetch_add_u64(&ClusterPcmOwnArray[0].generation, 1);
	return creation_fixture_result;
}

static ConditionVariable predecessor_cv;
static unsigned predecessor_enrolled, predecessor_sleeps, predecessor_cancelled;
static void
predecessor_sleep(ConditionVariable *cv)
{
	UT_ASSERT(cv == &predecessor_cv);
	UT_ASSERT_EQ(predecessor_enrolled, predecessor_cancelled + 1);
	predecessor_sleeps++;
}
#define BufferDescriptorGetIOCV(buf) (&predecessor_cv)
#define ConditionVariablePrepareToSleep(cv) (predecessor_enrolled++)
#define ConditionVariableTimedSleep(cv, ms, event) predecessor_sleep(cv)
#define ConditionVariableCancelSleep() (predecessor_cancelled++)
#include "test_cluster_pcm_preassert_owner.inc"
#undef ConditionVariableCancelSleep
#undef ConditionVariableTimedSleep
#undef ConditionVariablePrepareToSleep
#undef BufferDescriptorGetIOCV

static void
gcs_block_resource_x_first_failure_record(const ResourceXFirstFailureEvidence *failure)
{
	UT_ASSERT(failure->result != RESOURCE_X_APPLY_APPLIED);
	preassert_failure_records++;
}

static ResourceXApplyResult
preassert_consume(BufferDesc *buf, const ClusterPcmOwnSnapshot *initial)
{
	ClusterPcmOwnSnapshot own = *initial;
	ClusterPcmOwnSnapshot failure_live;
	ClusterPcmOwnResult n_candidate_result;
	ResourceXApplyResult result = RESOURCE_X_APPLY_APPLIED;
	ResourceXApplyResult target_install_observation_result;
	ResourceXApplyResult failure_snapshot_result;
	ResourceXTargetInstallContinuation target_install_follow;
	ResourceXTargetInstallFollowState target_install_follow_state;
	ResourceXBootstrapRoundFailureSnapshot failure_round;
	ResourceXFirstFailureEvidence first_failure;
	ResourceXAssertion assertion;
	struct {
		uint64 record_generation;
	} admission = { 6 };
	struct {
		uint64 formation;
	} gate = { 2 };
	uint64 master_session = UINT64_C(842236411871794);
	uint64 absolute_deadline_us = UINT64_C(234641943560);
	uint64 retry_slice_us = 10000;
	uint64 diagnostic_request_sequence = 11994;
	uint64 now_us;
	bool *pass_deferred = NULL;
	uint32 requester_sender_connection_generation = 8;
	uint32 master_ingress_connection_generation = 8;
	int32 master_node = 3;
	bool first_failure_recorded = false;
	bool diagnostic_deadline_expired = false;
	bool target_retained_release_inflight = false;
	bool direct_init = false;
	bool join_only = false;
	ResourceXAuxiliaryAcquireContext auxiliary_context;
	ResourceXAuxiliaryAcquireContext *aux_context
		= preassert_observation_unowned ? &auxiliary_context : NULL;
	const char *diagnostic_stage = "own-snapshot";

	memset(&assertion, 0, sizeof(assertion));
	assertion.resource = initial->tag;
	assertion.requester_node = 0;
	preassert_iterations = 0;
	for (;;) {
		preassert_iterations++;
		if (preassert_iterations > 3) {
			UT_ASSERT(false);
			return RESOURCE_X_APPLY_BAD_STATE;
		}
		/* The real enclosing loop rechecks caller history and clock before
		 * a new B. This fixture proves only the selected consumer's decision;
		 * real history/terminal authority remain in test_cluster_pcm_lock. */
		if (preassert_iterations > 1) {
			if (preassert_now_us == 0 || preassert_now_us == UINT64_MAX)
				return RESOURCE_X_APPLY_INVALID;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(buf, &own), CLUSTER_PCM_OWN_OK);
		}
		/* The existing outer observer is real production code too.  A later
		 * tag/readiness loss must return to this owner without reaching an
		 * entry lookup for the wrong physical observation. */
		if (preassert_observation_unowned) {
			result = gcs_block_resource_x_target_own_observation_result(&own, &assertion.resource,
																		true);
			if (result != RESOURCE_X_APPLY_APPLIED)
				return result;
		}
		result = RESOURCE_X_APPLY_APPLIED;
#define gcs_block_pcm_x_monotonic_us() preassert_now_us
#define cluster_bufmgr_pcm_wait_native_change preassert_wait_for_owner
#define ClusterBufferAuxiliaryObservationUnowned(buffer)                                           \
	((void)(buffer), preassert_observation_unowned)
/* This verbatim consumer fixture sinks only the non-authoritative logger;
 * the real age/reason state machine is exercised in test_cluster_pcm_lock. */
#define gcs_block_resource_x_requester_wait_note(context, reason) ((void)(reason))
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() ((void)0)
#include "test_cluster_pcm_pending_consumer.inc"
		if (own.pcm_state == (uint8)PCM_STATE_N) {
#include "test_cluster_pcm_preassert_consumer.inc"
		}
#undef CHECK_FOR_INTERRUPTS
#undef gcs_block_resource_x_requester_wait_note
#undef cluster_bufmgr_pcm_wait_native_change
#undef ClusterBufferAuxiliaryObservationUnowned
#undef gcs_block_pcm_x_monotonic_us
		break;
	}
	(void)diagnostic_stage;
	(void)first_failure_recorded;
	(void)diagnostic_deadline_expired;
	return result;
}

static char *read_bufmgr_source(void);
static void assert_ordered_in_function(const char *source, const char *function_start,
									   const char *function_end, const char *const *needles,
									   int needle_count);
static void assert_source_range_contains(const char *start, const char *end, const char *needle);

static bool predecessor_pair_missing;
static bool predecessor_wait_selected;

bool
cluster_pcm_lock_resource_x_holder_pair_retained_fence_exact(const BufferTag *tag, int32 master,
															 uint64 session, uint64 formation,
															 uint64 generation)
{
	UT_ASSERT_EQ(tag->forkNum, VISIBILITYMAP_FORKNUM);
	UT_ASSERT_EQ(master, 1);
	UT_ASSERT_EQ(session, UINT64_C(842379567870890));
	UT_ASSERT_EQ(formation, 2);
	UT_ASSERT_EQ(generation, 48);
	return !predecessor_pair_missing;
}

/* The entire production N/predecessor interlock, with only the entry answer
 * and scheduled physical I/O as dependencies. No hand-written decision model. */
static ResourceXApplyResult
n_predecessor_consume(BufferDesc *buf, const ClusterPcmOwnSnapshot *initial)
{
	ClusterPcmOwnSnapshot own = *initial;
	ClusterPcmOwnResult own_result;
	ResourceXApplyResult result = RESOURCE_X_APPLY_APPLIED;
	ResourceXAssertion assertion = { 0 };
	struct {
		uint64 formation;
	} gate = { 2 };
	int32 master_node = 1;
	uint64 master_session = UINT64_C(842379567870890);
	bool target_retained_release_inflight = false;
	bool target_retained_release_post_mutation = false;
	ClusterPcmOwnResult diagnostic_n_predecessor_result = CLUSTER_PCM_OWN_INVALID;
	bool diagnostic_n_predecessor_pair = false;
	const char *diagnostic_stage = "own-snapshot";
	int iteration;

	assertion.resource = initial->tag;
	for (iteration = 0; iteration < 4; iteration++) {
		if (iteration != 0)
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(buf, &own), CLUSTER_PCM_OWN_OK);
#define gcs_block_resource_x_requester_wait_note(context, reason) ((void)(reason))
#define retry_slice_us UINT64_C(100000)
#include "test_cluster_pcm_n_predecessor_consumer.inc"
#undef retry_slice_us
#undef gcs_block_resource_x_requester_wait_note
		break;
	}
	UT_ASSERT(iteration < 4);
	predecessor_wait_selected = target_retained_release_inflight;
	(void)target_retained_release_post_mutation;
	(void)diagnostic_n_predecessor_result;
	(void)diagnostic_n_predecessor_pair;
	(void)diagnostic_stage;
	return result;
}

static void
n_predecessor_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, uint8 image)
{
	memset(buf, 0, sizeof(*buf));
	memset(entry, 0, sizeof(*entry));
	buf->tag.spcOid = 1663;
	buf->tag.dbOid = 5;
	buf->tag.relNumber = 16393;
	buf->tag.forkNum = VISIBILITYMAP_FORKNUM;
	buf->buffer_type = image;
	buf->pcm_state = PCM_STATE_N;
	pg_atomic_init_u32(&buf->state, BM_TAG_VALID | BM_VALID);
	pg_atomic_init_u64(&entry->generation, 48);
	pg_atomic_init_u64(&entry->reservation_token, 48);
	ClusterPcmOwnArray = entry;
	n_predecessor_header_step = 0;
}

UT_TEST(test_real_n_predecessor_does_not_fence_a_lost_physical_observation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	int image;

	for (image = 0; image < 2; image++) {
		n_predecessor_fixture(&buf, &entry, image == 0 ? BUF_TYPE_CURRENT : BUF_TYPE_PI);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		preassert_fuses = 0;
		n_predecessor_header_step = 1;
		UT_ASSERT_EQ(n_predecessor_consume(&buf, &before), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(preassert_fuses, 0);
		n_predecessor_header_step = 0;
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 48);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 48);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_n_predecessor_classifies_one_physical_image_without_mutation)
{
	static const struct {
		uint8 type;
		uint32 flags;
		uint32 bits;
		ClusterPcmOwnResult want;
		bool retained;
	} cases[] = { { BUF_TYPE_CURRENT, 0, 0, CLUSTER_PCM_OWN_OK, false },
				  { BUF_TYPE_PI, 0, 0, CLUSTER_PCM_OWN_OK, true },
				  { BUF_TYPE_PI, PCM_OWN_FLAG_REVOKING, 0, CLUSTER_PCM_OWN_OK, true },
				  { BUF_TYPE_CURRENT, PCM_OWN_FLAG_REVOKING, 0, CLUSTER_PCM_OWN_CORRUPT, false },
				  { BUF_TYPE_CURRENT, 0, BM_IO_IN_PROGRESS, CLUSTER_PCM_OWN_BUSY, false },
				  { BUF_TYPE_PI, 0, BM_IO_IN_PROGRESS, CLUSTER_PCM_OWN_BUSY, false },
				  { BUF_TYPE_CURRENT, 0, BM_DIRTY, CLUSTER_PCM_OWN_BUSY, false },
				  { BUF_TYPE_CURRENT, 0, BM_CHECKPOINT_NEEDED, CLUSTER_PCM_OWN_BUSY, false },
				  { BUF_TYPE_PI, 0, BM_DIRTY, CLUSTER_PCM_OWN_CORRUPT, false },
				  { BUF_TYPE_PI, 0, BM_JUST_DIRTIED, CLUSTER_PCM_OWN_CORRUPT, false },
				  { BUF_TYPE_PI, 0, BM_CHECKPOINT_NEEDED, CLUSTER_PCM_OWN_CORRUPT, false },
				  { BUF_TYPE_CURRENT, 0, BM_IO_ERROR | BM_IO_IN_PROGRESS, CLUSTER_PCM_OWN_CORRUPT,
					false },
				  { BUF_TYPE_PI, 0, BM_IO_ERROR, CLUSTER_PCM_OWN_CORRUPT, false },
				  { 255, 0, 0, CLUSTER_PCM_OWN_CORRUPT, false } };
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before, after;
	bool retained;
	size_t i;

	for (i = 0; i < lengthof(cases); i++) {
		n_predecessor_fixture(&buf, &entry, cases[i].type);
		pg_atomic_write_u32(&entry.flags, cases[i].flags);
		pg_atomic_fetch_or_u32(&buf.state, cases[i].bits);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		retained = !cases[i].retained;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_n_predecessor_observe_exact(&buf, &before, &retained),
					 cases[i].want);
		UT_ASSERT_EQ(retained, cases[i].retained);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &after), CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&before, &after));
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), BM_TAG_VALID | BM_VALID | cases[i].bits);
		/* The old authority predicate does not inherit BUSY/STALE retry. */
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_n_retained_release_inflight_exact(&buf, &before),
					 cases[i].want == CLUSTER_PCM_OWN_OK && cases[i].retained);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_n_predecessor_clears_output_for_every_changed_snapshot_byte)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before, changed;
	ClusterPcmOwnResult result;
	bool retained;
	size_t i;

	n_predecessor_fixture(&buf, &entry, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
	for (i = 0; i < sizeof(before); i++) {
		changed = before;
		((unsigned char *)&changed)[i] ^= 1;
		retained = true;
		result = cluster_bufmgr_pcm_own_n_predecessor_observe_exact(&buf, &changed, &retained);
		UT_ASSERT(result == CLUSTER_PCM_OWN_STALE || result == CLUSTER_PCM_OWN_INVALID);
		UT_ASSERT(!retained);
	}
	retained = true;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_n_predecessor_observe_exact(NULL, &before, &retained),
				 CLUSTER_PCM_OWN_INVALID);
	UT_ASSERT(!retained);
	retained = true;
	ClusterPcmOwnArray = NULL;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_n_predecessor_observe_exact(&buf, &before, &retained),
				 CLUSTER_PCM_OWN_NOT_READY);
	UT_ASSERT(!retained);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_revoking_pi_waits_before_pair_publication)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ResourceXApplyResult result;

	n_predecessor_fixture(&buf, &entry, BUF_TYPE_PI);
	pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
	predecessor_pair_missing = true;
	preassert_fuses = 0;
	result = n_predecessor_consume(&buf, &before);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(predecessor_wait_selected);
	UT_ASSERT_EQ(preassert_fuses, 0);
	predecessor_enrolled = predecessor_sleeps = predecessor_cancelled = 0;
	gcs_block_wait_native_predecessor(&buf, &before, 100000);
	UT_ASSERT_EQ(predecessor_sleeps, 1);
	pg_atomic_write_u32(&entry.flags, 0);
	gcs_block_wait_native_predecessor(&buf, &before, 100000);
	UT_ASSERT_EQ(predecessor_sleeps, 1);
	UT_ASSERT_EQ(predecessor_enrolled, 2);
	UT_ASSERT_EQ(predecessor_cancelled, 2);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(n_predecessor_consume(&buf, &before), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!predecessor_wait_selected);
	predecessor_pair_missing = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_n_predecessor_consumer_keeps_stable_image_contradictions_closed)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	int image;

	for (image = 0; image < 2; image++) {
		n_predecessor_fixture(&buf, &entry, image == 0 ? BUF_TYPE_CURRENT : BUF_TYPE_PI);
		pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		preassert_fuses = 0;
		UT_ASSERT_EQ(n_predecessor_consume(&buf, &before), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(preassert_fuses, 1);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 48);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 48);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_pcm_own_snapshot_equality_is_whole_object_exact)
{
	ClusterPcmOwnSnapshot base;
	ClusterPcmOwnSnapshot changed;
	ClusterPcmOwnSnapshot same;
	size_t i;

	memset(&base, 0, sizeof(base));
	base.tag.spcOid = 11;
	base.tag.dbOid = 22;
	base.tag.relNumber = 33;
	base.tag.forkNum = MAIN_FORKNUM;
	base.tag.blockNum = 44;
	base.generation = 55;
	base.reservation_token = 66;
	base.writer_activation_token = 77;
	base.resource_x_activation_generation = 88;
	base.flags = PCM_OWN_FLAG_GRANT_PENDING;
	base.pcm_state = (uint8)PCM_STATE_N;
	same = base;

	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&base, &same));
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(NULL, &same));
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&base, NULL));
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(NULL, NULL));

	/* The production constructor zeros the entire fixed-size object before
	 * assignment.  Flipping each byte therefore proves that every field,
	 * BufferTag byte, padding byte and reserved byte participates. */
	for (i = 0; i < sizeof(base); i++) {
		changed = base;
		((unsigned char *)&changed)[i] ^= UINT8_C(1);
		UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&base, &changed));
	}
}

static void
snapshot_owner_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	memset(buf, 0, sizeof(*buf));
	memset(entry, 0, sizeof(*entry));
	buf->tag.spcOid = 1663;
	buf->tag.dbOid = 5;
	buf->tag.relNumber = 16386;
	buf->tag.forkNum = VISIBILITYMAP_FORKNUM;
	buf->pcm_state = (uint8)PCM_STATE_N;
	buf->buffer_type = (uint8)BUF_TYPE_CURRENT;
	pg_atomic_init_u32(&buf->state, BM_LOCKED | BM_TAG_VALID | BM_VALID);
	pg_atomic_init_u64(&entry->generation, 17);
	pg_atomic_init_u64(&entry->reservation_token, 21);
	pg_atomic_init_u64(&entry->writer_activation_token, 23);
	pg_atomic_init_u64(&entry->resource_x_activation_generation, 29);
	pg_atomic_init_u32(&entry->flags, PCM_OWN_FLAG_GRANT_PENDING);
}

UT_TEST(test_aux_creation_disposition_uses_real_beb_and_excludes_retained_context)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ResourceXAssertion assertion;
	ResourceXCallerWitness caller = { 0 };

	for (unsigned mode = 0; mode < 5; mode++) {
		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memset(&assertion, 0, sizeof(assertion));
		assertion.resource = buf.tag;
		creation_fixture_unowned = mode != 0;
		creation_fixture_change = mode == 2 || mode == 4;
		creation_fixture_result = mode >= 3 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_APPLIED;
		creation_fixture_calls = 0;
		UT_ASSERT_EQ(gcs_block_resource_x_aux_creation_reobserve_coherent(
						 &buf, &assertion, 3, 2, 31, 6, 8, 8, &caller, 0, 1, &before),
					 mode == 0	 ? RESOURCE_X_APPLY_NOT_FOUND
					 : mode == 1 ? RESOURCE_X_APPLY_APPLIED
					 : mode == 3 ? RESOURCE_X_APPLY_STALE
								 : RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(creation_fixture_calls, mode == 0 ? 0 : 1);
	}
	creation_fixture_unowned = creation_fixture_change = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_barrier_refusal_ignores_another_callers_pending)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry stable;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot base = { 0 };
	ClusterPcmXWriterLedgerEntry *writer = NULL;
	ClusterBufmgrBarrierUnwindContext context = { 0 };

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	context.buf = &buf;
	context.pending_base = &base;
	context.writer = &writer;
	transition_content_held = barrier_local_writer = false;
	memcpy(&stable, &entry, sizeof(entry));
	UT_ASSERT(cluster_bufmgr_barrier_prove_empty(&context));
	UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(native_gp_refund_wakes_on_publication)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot base;
	uint64 token;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	pg_atomic_write_u64(&entry.writer_activation_token, 0);
	pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&entry.flags, 0);
	cluster_pcm_own_snapshot_locked(&buf, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf.buf_id, base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	native_wait_buffer = &buf;
	native_wait_wakes = 0;
	native_wait_observed_flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT(cluster_pcm_own_abort_grant_reservation(&buf, &base, token + 1)
			  != CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(native_wait_wakes, 0);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&buf, &base, token), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(native_wait_wakes, 1);
	UT_ASSERT_EQ(native_wait_observed_flags, 0);
	native_wait_buffer = NULL;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_barrier_refusal_abort_then_successor_is_not_own_residue)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry stable;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot base;
	ClusterPcmXWriterLedgerEntry *writer = NULL;
	ClusterBufmgrBarrierUnwindContext context = { 0 };
	uint64 successor_token = 0;
	uint64 committed_generation = 0;
	uint32 state;
	int conversion;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	pg_atomic_write_u64(&entry.writer_activation_token, 0);
	pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&entry.flags, 0);
	cluster_pcm_own_snapshot_locked(&buf, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf.buf_id, base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING,
														 &context.pending_token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	context.buf = &buf;
	context.pending_base = &base;
	context.writer = &writer;
	transition_content_held = barrier_local_writer = false;
	UT_ASSERT(!cluster_bufmgr_barrier_prove_empty(&context));
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&buf, &base, context.pending_token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_bufmgr_barrier_prove_empty(&context));
	/* A different backend reserves immediately after our exact abort,
	 * before the common proof: real sidecar owner, not a Boolean model. */
	state = transition_lock_header(&buf);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(
					 buf.buf_id, base.generation, PCM_OWN_FLAG_GRANT_PENDING, &successor_token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&buf, state);
	UT_ASSERT(successor_token > context.pending_token);
	memcpy(&stable, &entry, sizeof(entry));
	UT_ASSERT(cluster_bufmgr_barrier_prove_empty(&context));
	UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	/* Several later committed lifecycles are not a one-generation release
	 * exception. Drive real token/commit transitions, preserving every new
	 * reservation when the old caller observes its own empty responsibility. */
	for (conversion = 0; conversion < 3; conversion++) {
		state = transition_lock_header(&buf);
		UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(buf.buf_id,
														cluster_pcm_own_gen_get(buf.buf_id),
														successor_token, &committed_generation),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf.buf_id, committed_generation,
															 PCM_OWN_FLAG_GRANT_PENDING,
															 &successor_token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&buf, state);
		memcpy(&stable, &entry, sizeof(entry));
		UT_ASSERT(cluster_bufmgr_barrier_prove_empty(&context));
		UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_barrier_refusal_rejects_own_lock_and_ledger)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry stable;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterBufmgrBarrierUnwindContext context = { 0 };

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	context.buf = &buf;
	memcpy(&stable, &entry, sizeof(entry));
	transition_content_held = true;
	barrier_local_writer = false;
	UT_ASSERT(!cluster_bufmgr_barrier_prove_empty(&context));
	UT_ASSERT_EQ(strcmp(context.proof_reason, "REFUSAL_TARGET_LOCK_HELD"), 0);
	transition_content_held = false;
	barrier_local_writer = true;
	UT_ASSERT(!cluster_bufmgr_barrier_prove_empty(&context));
	UT_ASSERT_EQ(strcmp(context.proof_reason, "REFUSAL_LOCAL_WRITER_REMAINS"), 0);
	barrier_local_writer = false;
	UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_barrier_refusal_preserves_identity_failures)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int variant;

	for (variant = 0; variant < 15; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry stable;
		ClusterPcmOwnSnapshot base;
		ClusterBufmgrBarrierUnwindContext context = { 0 };

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		pg_atomic_write_u64(&entry.writer_activation_token, 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, 0);
		cluster_pcm_own_snapshot_locked(&buf, &base);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf.buf_id, base.generation,
															 PCM_OWN_FLAG_GRANT_PENDING,
															 &context.pending_token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		context.buf = &buf;
		context.pending_base = &base;
		transition_content_held = barrier_local_writer = false;
		switch (variant) {
		case 0: /* Our exact un-aborted GRANT_PENDING. */
			break;
		case 1: /* The same still-live token cannot be relabeled away. */
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			break;
		case 2:
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING);
			break;
		case 3:
			pg_atomic_write_u64(&entry.reservation_token, context.pending_token - 1);
			break;
		case 4:
			pg_atomic_write_u64(&entry.generation, UINT64_MAX);
			break;
		case 5:
			pg_atomic_write_u64(&entry.generation, base.generation - 1);
			break;
		case 6:
			pg_atomic_write_u64(&entry.reservation_token, UINT64_MAX);
			break;
		case 7:
			buf.tag.blockNum++;
			break;
		case 8:
			context.pending_base = NULL;
			break;
		case 9:
			context.pending_token = UINT64_MAX;
			break;
		case 10:
			base.flags = PCM_OWN_FLAG_GRANT_PENDING;
			break;
		case 11:
			base.reservation_token--;
			break;
		case 12:
			ClusterPcmOwnArray = NULL;
			break;
		case 13:
			base.pcm_state = (uint8)PCM_STATE_X;
			break;
		case 14:
			base.generation = UINT64_MAX;
			break;
		}
		memcpy(&stable, &entry, sizeof(entry));
		UT_ASSERT(!cluster_bufmgr_barrier_prove_empty(&context));
		UT_ASSERT_EQ(strcmp(context.proof_reason, variant < 2
													  ? "REFUSAL_EXACT_PENDING_REMAINS"
													  : "REFUSAL_PENDING_IDENTITY_UNPROVEN"),
					 0);
		UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
		UT_ASSERT(!transition_content_held);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_preassert_discards_completed_conversion_observation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry stable;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	PGIOAlignedBlock unchanged;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	buf.tag.relNumber = 16429;
	buf.tag.forkNum = MAIN_FORKNUM;
	buf.tag.blockNum = 6717;
	buf.buffer_type = BUF_TYPE_PI;
	pg_atomic_write_u64(&entry.generation, 12);
	pg_atomic_write_u64(&entry.reservation_token, 8);
	pg_atomic_write_u64(&entry.writer_activation_token, 0);
	pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&entry.flags, 0);
	cluster_pcm_own_snapshot_locked(&buf, &before);
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	/* Deterministic schedule: the descriptor has completed another current
	 * conversion after the caller's saved observation, before its real
	 * header-locked N assertion check. No replacement success predicate. */
	pg_atomic_write_u64(&entry.generation, 14);
	pg_atomic_write_u64(&entry.reservation_token, 10);
	memcpy(&stable, &entry, sizeof(entry));
	memcpy(unchanged.data, transition_page.data, BLCKSZ);
	preassert_entry_state = RESOURCE_X_TARGET_INSTALL_STALE;
	preassert_now_us = UINT64_C(234638955873);
	preassert_fuses = preassert_failure_records = 0;
	UT_ASSERT_EQ(preassert_consume(&buf, &before), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(preassert_iterations, 2);
	UT_ASSERT_EQ(preassert_failure_records, 0);
	UT_ASSERT_EQ(preassert_fuses, 0);
	UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_preassert_requalifies_late_unowned_auxiliary_retag)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int axis;

	for (axis = 0; axis < 5; axis++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry stable;
		ClusterPcmOwnSnapshot before;
		PGIOAlignedBlock unchanged;

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		buf.tag.relNumber = 16393;
		buf.tag.forkNum = VISIBILITYMAP_FORKNUM;
		buf.tag.blockNum = 0;
		buf.buffer_type = BUF_TYPE_CURRENT;
		pg_atomic_write_u64(&entry.generation, 11072);
		pg_atomic_write_u64(&entry.reservation_token, 11085);
		pg_atomic_write_u64(&entry.writer_activation_token, 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, 0);
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		/* B0 passed the real entry observer.  The deliberately unpinned
		 * descriptor is reused before the header-locked candidate check. */
		pg_atomic_write_u64(&entry.generation, 11074);
		pg_atomic_write_u64(&entry.reservation_token, 11087);
		switch (axis) {
		case 0:
			buf.tag.spcOid++;
			break;
		case 1:
			buf.tag.dbOid++;
			break;
		case 2:
			buf.tag.relNumber++;
			break;
		case 3:
			buf.tag.forkNum = MAIN_FORKNUM;
			break;
		case 4:
			buf.tag.blockNum++;
			break;
		}
		memcpy(&stable, &entry, sizeof(entry));
		memcpy(unchanged.data, transition_page.data, BLCKSZ);
		preassert_entry_state = RESOURCE_X_TARGET_INSTALL_STALE;
		preassert_now_us = UINT64_C(234638955873);
		preassert_observation_unowned = true;
		preassert_entry_captures = preassert_entry_foreign_tag = 0;
		preassert_fuses = preassert_failure_records = 0;
		UT_ASSERT_EQ(preassert_consume(&buf, &before), RESOURCE_X_APPLY_NOT_FOUND);
		UT_ASSERT_EQ(preassert_iterations, 2);
		UT_ASSERT_EQ(preassert_entry_captures, 0);
		UT_ASSERT_EQ(preassert_entry_foreign_tag, 0);
		UT_ASSERT_EQ(preassert_failure_records, 0);
		UT_ASSERT_EQ(preassert_fuses, 0);
		UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
		UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	}
	preassert_observation_unowned = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_preassert_requalifies_late_unowned_auxiliary_readiness)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int reading;

	for (reading = 0; reading < 2; reading++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot before;
		PGIOAlignedBlock unchanged;

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		buf.tag.forkNum = FSM_FORKNUM;
		buf.buffer_type = BUF_TYPE_CURRENT;
		pg_atomic_write_u64(&entry.generation, 18);
		pg_atomic_write_u64(&entry.reservation_token, 21);
		pg_atomic_write_u64(&entry.writer_activation_token, 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, 0);
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
		if (reading)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		memcpy(unchanged.data, transition_page.data, BLCKSZ);
		preassert_entry_state = RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED;
		preassert_now_us = UINT64_C(234638955873);
		preassert_observation_unowned = true;
		preassert_entry_captures = preassert_entry_foreign_tag = 0;
		preassert_fuses = preassert_failure_records = 0;
		UT_ASSERT_EQ(preassert_consume(&buf, &before), RESOURCE_X_APPLY_NOT_FOUND);
		UT_ASSERT_EQ(preassert_iterations, 2);
		UT_ASSERT_EQ(preassert_entry_captures, 0);
		UT_ASSERT_EQ(preassert_failure_records, 0);
		UT_ASSERT_EQ(preassert_fuses, 0);
		UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	}
	preassert_observation_unowned = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_capture_domain_preserves_owned_and_stable_refusals)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int variant;

	for (variant = 0; variant < 14; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot before;
		ResourceXAssertion assertion;
		ResourceXTargetInstallContinuation continuation;
		ResourceXTargetInstallContinuation empty;
		ResourceXTargetInstallFollowState state;
		ResourceXApplyResult result;
		PGIOAlignedBlock unchanged;

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		buf.tag.forkNum = VISIBILITYMAP_FORKNUM;
		buf.buffer_type = BUF_TYPE_CURRENT;
		pg_atomic_write_u64(&entry.generation, 18);
		pg_atomic_write_u64(&entry.reservation_token, 21);
		pg_atomic_write_u64(&entry.writer_activation_token, 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, 0);
		memset(&assertion, 0, sizeof(assertion));
		assertion.resource = buf.tag;
		if (variant >= 3 && variant <= 11)
			pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
		switch (variant) {
		case 0:
			buf.tag.blockNum++;
			break; /* Owned descriptor. */
		case 1:
			buf.tag.blockNum++; /* TORN never becomes retag retry. */
								/* FALLTHROUGH */
		case 2:
			pg_atomic_write_u64(&entry.generation, UINT64_MAX);
			break;
		case 3:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			break;
		case 4:
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
			break;
		case 5:
			buf.buffer_type = BUF_TYPE_PI;
			break;
		case 6:
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
			break;
		case 7:
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			break;
		case 8:
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
			break;
		case 9:
			pg_atomic_write_u64(&entry.resource_x_activation_generation, 1);
			break;
		case 10:
			buf.tag.forkNum = MAIN_FORKNUM;
			assertion.resource = buf.tag;
			break;
		case 11:
			buf.tag.forkNum = INIT_FORKNUM;
			assertion.resource = buf.tag;
			break;
		}
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		preassert_entry_state = variant == 12 ? RESOURCE_X_TARGET_INSTALL_INVALID
											  : RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED;
		preassert_entry_captures = preassert_entry_foreign_tag = 0;
		memset(&continuation, 0xa5, sizeof(continuation));
		memset(&empty, 0, sizeof(empty));
		memcpy(unchanged.data, transition_page.data, BLCKSZ);
		result = gcs_block_resource_x_target_install_capture_coherent(
			&buf, &assertion, 3, 2, UINT64_C(842236411871794), 6, 8, 8, 10000,
			UINT64_C(234641943560), &before, variant != 0, &state, &continuation);
		UT_ASSERT_EQ(result, variant < 3 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(state,
					 variant < 3 ? RESOURCE_X_TARGET_INSTALL_INVALID : preassert_entry_state);
		UT_ASSERT_EQ(preassert_entry_captures, variant < 3 ? 0 : 1);
		UT_ASSERT_EQ(preassert_entry_foreign_tag, 0);
		UT_ASSERT_EQ(memcmp(&continuation, &empty, sizeof(empty)), 0);
		UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_pending_recapture_keeps_original_observation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry stable;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	PGIOAlignedBlock unchanged;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	buf.tag.relNumber = 16429;
	buf.tag.forkNum = MAIN_FORKNUM;
	buf.tag.blockNum = 6645;
	buf.buffer_type = BUF_TYPE_PI;
	pg_atomic_write_u64(&entry.generation, 8);
	pg_atomic_write_u64(&entry.reservation_token, 5);
	pg_atomic_write_u64(&entry.writer_activation_token, 0);
	pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
	cluster_pcm_own_snapshot_locked(&buf, &before);
	UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
	/* The real pending consumer must not replace B0 with a newer B1,
	 * validate B1-E-B2, then still feed pending B0 to the clean-N check.
	 * This is a deterministic consumer counterexample, not a live replay. */
	pg_atomic_write_u64(&entry.generation, 10);
	pg_atomic_write_u32(&entry.flags, 0);
	memcpy(&stable, &entry, sizeof(entry));
	memcpy(unchanged.data, transition_page.data, BLCKSZ);
	preassert_entry_state = RESOURCE_X_TARGET_INSTALL_STALE;
	preassert_now_us = UINT64_C(234638955873);
	preassert_fuses = preassert_failure_records = 0;
	UT_ASSERT_EQ(preassert_consume(&buf, &before), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(preassert_iterations, 2);
	UT_ASSERT_EQ(preassert_failure_records, 0);
	UT_ASSERT_EQ(preassert_fuses, 0);
	UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
	UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_pending_observation_rechecks_successor_and_preserves_refusals)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int variant;

	for (variant = 0; variant < 13; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot before;
		PGIOAlignedBlock unchanged;
		ResourceXApplyResult expected = RESOURCE_X_APPLY_APPLIED;
		int iterations = 2;

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		buf.buffer_type = BUF_TYPE_PI;
		pg_atomic_write_u64(&entry.generation, 8);
		pg_atomic_write_u64(&entry.reservation_token, variant == 3 ? 0 : 5);
		pg_atomic_write_u64(&entry.writer_activation_token, variant == 4 ? 1 : 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		preassert_entry_state = RESOURCE_X_TARGET_INSTALL_STALE;
		preassert_now_us = UINT64_C(234638955873);
		preassert_wait_entry = NULL;
		preassert_sleeps = preassert_fuses = preassert_failure_records = 0;
		if (variant < 2 || variant >= 8) {
			pg_atomic_write_u64(&entry.generation, 10);
			pg_atomic_write_u32(&entry.flags, 0);
		}
		switch (variant) {
		case 0: /* Token changes without a generation change. */
			pg_atomic_write_u64(&entry.generation, 8);
			pg_atomic_write_u64(&entry.reservation_token, 6);
			break;
		case 1: /* More than one complete intervening conversion. */
			pg_atomic_write_u64(&entry.generation, 24);
			pg_atomic_write_u64(&entry.reservation_token, 17);
			break;
		case 2: /* Same pending observation is wait-only; owner later clears it. */
			preassert_wait_entry = &entry;
			break;
		case 3:
		case 4:
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			iterations = 1;
			break;
		case 5:
			preassert_entry_state = RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			iterations = 1;
			break;
		case 6:
			preassert_entry_state = RESOURCE_X_TARGET_INSTALL_INVALID;
			expected = RESOURCE_X_APPLY_INVALID;
			iterations = 1;
			break;
		case 7:
			preassert_now_us = UINT64_C(234641943560);
			preassert_wait_entry = &entry; /* The real owner releases after a wait. */
			break;
		case 8:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			break;
		case 9:
			pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			break;
		case 10:
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
			expected = RESOURCE_X_APPLY_BAD_STATE;
			break;
		case 11:
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			pg_atomic_write_u64(&entry.generation, 9);
			break;
		case 12:
			buf.pcm_state = PCM_STATE_S;
			buf.buffer_type = BUF_TYPE_CURRENT;
			pg_atomic_write_u64(&entry.generation, 9);
			break;
		}
		memcpy(unchanged.data, transition_page.data, BLCKSZ);
		UT_ASSERT_EQ(preassert_consume(&buf, &before), expected);
		UT_ASSERT_EQ(preassert_iterations, iterations);
		UT_ASSERT_EQ(preassert_sleeps, variant == 2 || variant == 7 ? 1 : 0);
		UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
		preassert_wait_entry = NULL;
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_preassert_resample_is_not_an_identity_or_deadline_exception)
{
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot live;
	ClusterPcmOwnSnapshot changed;

	memset(&before, 0, sizeof(before));
	before.tag.spcOid = 1663;
	before.tag.dbOid = 5;
	before.tag.relNumber = 16429;
	before.tag.blockNum = 6717;
	before.pcm_state = (uint8)PCM_STATE_N;
	before.generation = 12;
	before.reservation_token = 8;
	live = before;
	live.generation = 14;
	live.reservation_token = 10;
#define RESAMPLE(b, l, r, f, n, d)                                                                 \
	cluster_gcs_resource_x_target_preassert_resample_exact(b, r, l, f, n, d)
#define ELIGIBLE(b, l)                                                                             \
	RESAMPLE(b, l, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE, 100, 200)
	UT_ASSERT(ELIGIBLE(&before, &live));
	UT_ASSERT(!ELIGIBLE(NULL, &live));
	UT_ASSERT(!ELIGIBLE(&before, NULL));
	UT_ASSERT(!ELIGIBLE(&before, &before));
#define REJECT_LIVE(field, value)                                                                  \
	do {                                                                                           \
		changed = live;                                                                            \
		changed.field = (value);                                                                   \
		UT_ASSERT(!ELIGIBLE(&before, &changed));                                                   \
	} while (0)
	REJECT_LIVE(tag.blockNum, 6718);
	REJECT_LIVE(generation, 11);
	REJECT_LIVE(generation, UINT64_MAX);
	REJECT_LIVE(reservation_token, 7);
	REJECT_LIVE(reservation_token, UINT64_MAX);
	REJECT_LIVE(pcm_state, UINT8_MAX);
#undef REJECT_LIVE
#define REJECT_BEFORE(field, value)                                                                \
	do {                                                                                           \
		changed = before;                                                                          \
		changed.field = (value);                                                                   \
		UT_ASSERT(!ELIGIBLE(&changed, &live));                                                     \
	} while (0)
	REJECT_BEFORE(pcm_state, (uint8)PCM_STATE_X);
	REJECT_BEFORE(flags, PCM_OWN_FLAG_GRANT_PENDING);
	REJECT_BEFORE(writer_activation_token, 1);
	REJECT_BEFORE(resource_x_activation_generation, 1);
	REJECT_BEFORE(generation, UINT64_MAX);
	REJECT_BEFORE(reservation_token, UINT64_MAX);
#undef REJECT_BEFORE
	UT_ASSERT(
		!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_OK, RESOURCE_X_TARGET_INSTALL_STALE, 100, 200));
	UT_ASSERT(!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE,
						RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED, 100, 200));
	UT_ASSERT(!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_INVALID,
						100, 200));
	UT_ASSERT(
		RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE, 200, 200));
	UT_ASSERT(
		!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE, 0, 200));
	UT_ASSERT(!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE,
						UINT64_MAX, 200));
	UT_ASSERT(
		!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE, 100, 0));
	UT_ASSERT(!RESAMPLE(&before, &live, CLUSTER_PCM_OWN_STALE, RESOURCE_X_TARGET_INSTALL_STALE, 100,
						UINT64_MAX));
	/* Recognizing that a B changed to S/X grants no authority. The original
	 * enclosing loop, not this helper, must check its newly observed mode. */
	live.pcm_state = (uint8)PCM_STATE_S;
	UT_ASSERT(ELIGIBLE(&before, &live));
	live.pcm_state = (uint8)PCM_STATE_X;
	UT_ASSERT(ELIGIBLE(&before, &live));
#undef ELIGIBLE
#undef RESAMPLE
}

UT_TEST(test_real_preassert_rechecks_changed_image_and_preserves_failures)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	int variant;

	for (variant = 0; variant < 13; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry stable;
		ClusterPcmOwnSnapshot before;
		PGIOAlignedBlock unchanged;
		ResourceXApplyResult expected = RESOURCE_X_APPLY_STALE;
		int iterations = 1;
		int fuses = 0;

		snapshot_owner_fixture(&buf, &entry);
		ClusterPcmOwnArray = &entry;
		buf.buffer_type = BUF_TYPE_PI;
		pg_atomic_write_u64(&entry.generation, 12);
		pg_atomic_write_u64(&entry.reservation_token, 8);
		pg_atomic_write_u64(&entry.writer_activation_token, 0);
		pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
		pg_atomic_write_u32(&entry.flags, 0);
		cluster_pcm_own_snapshot_locked(&buf, &before);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		pg_atomic_write_u64(&entry.generation, 14);
		pg_atomic_write_u64(&entry.reservation_token, 10);
		preassert_entry_state = RESOURCE_X_TARGET_INSTALL_STALE;
		preassert_now_us = UINT64_C(234638955873);
		preassert_fuses = preassert_failure_records = 0;
		switch (variant) {
		case 0:
			preassert_entry_state = RESOURCE_X_TARGET_INSTALL_RECOVERY_BLOCKED;
			break;
		case 1:
			preassert_entry_state = RESOURCE_X_TARGET_INSTALL_INVALID;
			break;
		case 2:
			preassert_now_us = UINT64_C(234641943560);
			expected = RESOURCE_X_APPLY_APPLIED;
			iterations = 2;
			break;
		case 3:
			pg_atomic_write_u64(&entry.generation, 11);
			break;
		case 4:
			pg_atomic_write_u64(&entry.reservation_token, 7);
			break;
		case 5:
			pg_atomic_write_u64(&entry.generation, UINT64_MAX);
			break;
		case 6:
			pg_atomic_write_u64(&entry.reservation_token, UINT64_MAX);
			break;
		case 7:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			iterations = 2;
			fuses = 1;
			break;
		case 8:
			pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			iterations = 2;
			fuses = 1;
			break;
		case 9:
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
			expected = RESOURCE_X_APPLY_BAD_STATE;
			iterations = 2;
			break;
		case 10:
			buf.buffer_type = BUF_TYPE_XCUR;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
			iterations = 2;
			fuses = 1;
			break;
		case 11:
			pg_atomic_write_u64(&entry.generation, 12);
			expected = RESOURCE_X_APPLY_APPLIED;
			iterations = 2;
			break;
		case 12:
			pg_atomic_write_u64(&entry.generation, 38);
			pg_atomic_write_u64(&entry.reservation_token, 30);
			expected = RESOURCE_X_APPLY_APPLIED;
			iterations = 2;
			break;
		}
		memcpy(&stable, &entry, sizeof(entry));
		memcpy(unchanged.data, transition_page.data, BLCKSZ);
		UT_ASSERT_EQ(preassert_consume(&buf, &before), expected);
		UT_ASSERT_EQ(preassert_iterations, iterations);
		/* TORN is now refused at the shared domain guard before the late
		 * failure recorder.  Its STALE result and zero mutation remain required. */
		UT_ASSERT_EQ(preassert_failure_records,
					 expected == RESOURCE_X_APPLY_APPLIED || variant == 5 ? 0 : 1);
		UT_ASSERT_EQ(preassert_fuses, fuses);
		UT_ASSERT_EQ(memcmp(&stable, &entry, sizeof(entry)), 0);
		UT_ASSERT_EQ(memcmp(unchanged.data, transition_page.data, BLCKSZ), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_snapshot_matches_rejects_writer_token_only_drift)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot after;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	cluster_pcm_own_snapshot_locked(&buf, &before);
	UT_ASSERT(cluster_pcm_own_fence_matches_locked(&buf, &before));
	pg_atomic_write_u64(&entry.writer_activation_token, 24);
	cluster_pcm_own_snapshot_locked(&buf, &after);
	UT_ASSERT(!cluster_pcm_own_fence_matches_locked(&buf, &before));
	UT_ASSERT_EQ(cluster_pcm_x_target_install_follow_adjudicate_exact(
					 &before, &after, RESOURCE_X_TARGET_INSTALL_TERMINAL, NULL, NULL),
				 RESOURCE_X_TARGET_INSTALL_RESAMPLE);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_snapshot_captures_image_type)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot after;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	cluster_pcm_own_snapshot_locked(&buf, &before);
	buf.buffer_type = (uint8)BUF_TYPE_PI;
	cluster_pcm_own_snapshot_locked(&buf, &after);
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&before, &after));
	UT_ASSERT_EQ(cluster_pcm_x_target_install_follow_adjudicate_exact(
					 &before, &after, RESOURCE_X_TARGET_INSTALL_TERMINAL, NULL, NULL),
				 RESOURCE_X_TARGET_INSTALL_RESAMPLE);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_snapshot_captures_each_semantic_buffer_bit)
{
	const uint32 bits[] = { BM_TAG_VALID,		  BM_VALID,			 BM_DIRTY,	 BM_JUST_DIRTIED,
							BM_CHECKPOINT_NEEDED, BM_IO_IN_PROGRESS, BM_IO_ERROR };
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot after;
	size_t i;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	cluster_pcm_own_snapshot_locked(&buf, &before);
	for (i = 0; i < lengthof(bits); i++) {
		pg_atomic_write_u32(&buf.state, (BM_LOCKED | BM_TAG_VALID | BM_VALID) ^ bits[i]);
		cluster_pcm_own_snapshot_locked(&buf, &after);
		UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&before, &after));
		UT_ASSERT_EQ(cluster_pcm_x_target_install_follow_adjudicate_exact(
						 &before, &after, RESOURCE_X_TARGET_INSTALL_TERMINAL, NULL, NULL),
					 RESOURCE_X_TARGET_INSTALL_RESAMPLE);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_owned_fence_survives_flush_but_observation_resamples)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot clean;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	buf.pcm_state = (uint8)PCM_STATE_X;
	pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
	pg_atomic_write_u64(&entry.writer_activation_token, 0);
	pg_atomic_write_u64(&entry.resource_x_activation_generation, 0);
	pg_atomic_write_u32(&buf.state, BM_LOCKED | BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_JUST_DIRTIED
										| BM_CHECKPOINT_NEEDED);
	cluster_pcm_own_snapshot_locked(&buf, &revoking);

	/* FlushBuffer may clean the source without changing its ownership fence.
	 * The later finish must still accept that fence, while an observation
	 * bracket spanning this I/O must never publish its old terminal result. */
	pg_atomic_write_u32(&buf.state, BM_LOCKED | BM_TAG_VALID | BM_VALID);
	cluster_pcm_own_snapshot_locked(&buf, &clean);
	UT_ASSERT(cluster_pcm_own_fence_matches_locked(&buf, &revoking));
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&revoking, &clean));
	UT_ASSERT_EQ(cluster_pcm_x_target_install_follow_adjudicate_exact(
					 &revoking, &clean, RESOURCE_X_TARGET_INSTALL_TERMINAL, NULL, NULL),
				 RESOURCE_X_TARGET_INSTALL_RESAMPLE);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_fence_rejects_every_non_image_byte_drift)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot live;
	ClusterPcmOwnSnapshot changed;
	size_t i;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	cluster_pcm_own_snapshot_locked(&buf, &live);
	for (i = 0; i < sizeof(live); i++) {
		bool image_byte
			= (i >= offsetof(ClusterPcmOwnSnapshot, semantic_buf_state)
			   && i < offsetof(ClusterPcmOwnSnapshot, semantic_buf_state) + sizeof(uint32))
			  || i == offsetof(ClusterPcmOwnSnapshot, buffer_type);

		memcpy(&changed, &live, sizeof(changed));
		((unsigned char *)&changed)[i] ^= UINT8_C(1);
		UT_ASSERT_EQ(cluster_pcm_own_fence_matches_locked(&buf, &changed), image_byte);
		UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&live, &changed));
	}
	UT_ASSERT(!cluster_pcm_own_fence_matches_locked(&buf, NULL));
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_bufmgr_snapshot_ignores_refcount_usage_and_pin_waiter)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot after;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	cluster_pcm_own_snapshot_locked(&buf, &before);
	pg_atomic_write_u32(&buf.state, BM_LOCKED | BM_TAG_VALID | BM_VALID | BUF_REFCOUNT_ONE
										| BUF_USAGECOUNT_ONE | BM_PIN_COUNT_WAITER);
	memset(&after, 0xff, sizeof(after));
	cluster_pcm_own_snapshot_locked(&buf, &after);
	UT_ASSERT(cluster_pcm_own_fence_matches_locked(&buf, &before));
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&before, &after));
	UT_ASSERT_EQ(before.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(before.buffer_type, BUF_TYPE_CURRENT);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_snapshot_post_state_uses_unpublished_locked_state)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ClusterPcmOwnSnapshot after;
	const uint32 old_state
		= BM_LOCKED | BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED;
	const uint32 post_state = BM_LOCKED | BM_TAG_VALID | BM_VALID | BUF_REFCOUNT_ONE
							  | BUF_USAGECOUNT_ONE | BM_PIN_COUNT_WAITER;

	snapshot_owner_fixture(&buf, &entry);
	ClusterPcmOwnArray = &entry;
	pg_atomic_write_u32(&buf.state, old_state);
	cluster_pcm_own_snapshot_locked(&buf, &before);
	memset(&after, 0xff, sizeof(after));
	cluster_pcm_own_snapshot_post_state_locked(&buf, post_state, &after);
	UT_ASSERT_EQ(after.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(after._reserved[0], 0);
	UT_ASSERT_EQ(after._reserved[1], 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), old_state);
	UT_ASSERT(!cluster_pcm_own_snapshot_equal_exact(&before, &after));
	UT_ASSERT(cluster_pcm_own_fence_equal_exact(&before, &after));
	UT_ASSERT_EQ(before.semantic_buf_state,
				 BM_TAG_VALID | BM_VALID | BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	ClusterPcmOwnArray = saved;
}

static void
transition_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, ClusterPcmOwnSnapshot *revoking,
				   bool dirty)
{
	snapshot_owner_fixture(buf, entry);
	ClusterPcmOwnArray = entry;
	buf->tag.forkNum = MAIN_FORKNUM;
	buf->pcm_state = (uint8)PCM_STATE_S;
	buf->buffer_type = (uint8)BUF_TYPE_SCUR;
	pg_atomic_write_u32(&entry->flags, PCM_OWN_FLAG_REVOKING);
	pg_atomic_write_u64(&entry->writer_activation_token, 0);
	pg_atomic_write_u64(&entry->resource_x_activation_generation, 0);
	pg_atomic_write_u32(&buf->state,
						BM_LOCKED | BM_TAG_VALID | BM_VALID
							| (dirty ? BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED : 0));
	cluster_pcm_own_snapshot_locked(buf, revoking);
	UnlockBufHdr(buf, pg_atomic_read_u32(&buf->state));
	memset(transition_page.data, 0, BLCKSZ);
	PageSetLSNPreserveOrigin((Page)transition_page.data, UINT64_C(0x12340));
	((PageHeader)transition_page.data)->pd_block_scn = 123;
	transition_buf = buf;
	transition_mapping_held = false;
	transition_content_held = false;
	transition_pin_count = 0;
	transition_base_pins = 0;
	transition_content_busy = false;
	transition_capabilities = 0;
	transition_content_mode = LW_SHARED;
	transition_snapshots = 0;
	transition_snapshot_error = false;
	transition_first_retain_ok = true;
	transition_flush_count = 0;
	transition_native_output = false;
	transition_storage_mode = false;
	transition_pi_absent = true;
	transition_pi_probes = 0;
	transition_flush_error = false;
	transition_flush_leaves_dirty = false;
	memset(&transition_page_wal, 0, sizeof(transition_page_wal));
	transition_wal_prepare_ok = true;
	transition_wal_certify_ok = true;
	transition_pi_record_ok = downgrade_notify_ok = true;
	transition_pi_record_error = transition_pi_record_busy = false;
	transition_pi_records = 0;
	memset(&transition_pi_binding, 0, sizeof(transition_pi_binding));
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
	memset(&transition_first_binding, 0, sizeof(transition_first_binding));
	memset(&transition_pi_first, 0, sizeof(transition_pi_first));
	transition_pi_first_present = false;
	transition_pending_first = false;
	transition_pending_proof = NULL;
	transition_first_handovers = transition_first_clears = 0;
	transition_first_clear_token = 0;
	transition_first_drifts = transition_flush_clears_first = false;
	transition_wal_source_changes = 0;
	transition_s_prepare = false;
	transition_wal_publishes = 0;
	transition_real_flush = false;
	transition_error_code = ERRCODE_INTERNAL_ERROR;
	transition_data_error_drift = 0;
	transition_owned_io = transition_io_wakes = transition_io_aborts = 0;
	transition_copy_active = false;
	transition_downgrade_active = false;
	transition_wal_error = false;
	transition_wal_calls = 0;
	transition_wal_changes = 0;
	cluster_pcm_x_finish_retain_flush_active = false;
	read_reclaim_drift = 0;
	read_reclaim_error = false;
	route_bind_result = RESOURCE_X_APPLY_APPLIED;
	cluster_pcm_x_finish_retain_flush_io_active = false;
	cluster_pcm_x_finish_retain_flush_error_context_pushed = false;
	cluster_pcm_x_finish_retain_flush_error_context_previous = NULL;
}

static void
drop_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, bool dirty)
{
	ClusterPcmOwnSnapshot unused;
	transition_fixture(buf, entry, &unused, dirty);
	pg_atomic_write_u32(&entry->flags, 0);
	cluster_shared_config = true;
	cluster_past_image = false;
	cluster_bufmgr_in_gcs_drop = false;
	transition_drop_active = true;
	transition_copy_active = true;
	transition_prepin_dirty = transition_unpin_dirty = false;
	transition_unpin_installs_x = false;
	transition_discards = transition_pi_stamps = 0;
}

static void
drop_fixture_done(ClusterPcmOwnEntry *saved)
{
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	ClusterPcmOwnArray = saved;
	cluster_shared_config = cluster_past_image = transition_drop_active = false;
}

UT_TEST(test_shared_scache_local_master_and_remote_holder_prepare)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int remote = 0; remote < 2; remote++) {
		for (int dirty = 0; dirty < 2; dirty++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			PGAlignedBlock image;
			XLogRecPtr lsn;
			ClusterBufmgrGcsCopyRefusal refusal;
			ClusterBufmgrGcsDowngradeOutcome result;
			uint64 generation;

			drop_fixture(&buf, &entry, dirty);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			transition_downgrade_active = true;
			downgrade_applies = downgrade_notifies = downgrade_fuses = 0;
			downgrade_preflight = RESOURCE_X_APPLY_NOT_FOUND;
			generation = cluster_pcm_own_gen_get(buf.buf_id);
			result = remote ? cluster_bufmgr_downgrade_x_to_s_remote_for_gcs_prepare_image(
								  buf.tag, 2, &lsn, image.data, &refusal)
							: cluster_bufmgr_downgrade_x_to_s_for_gcs_prepare_image(
								  buf.tag, &lsn, image.data, &refusal);
			UT_ASSERT_EQ(result, CLUSTER_BUFMGR_GCS_DOWNGRADE_COMMITTED);
			UT_ASSERT_EQ(refusal, CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE);
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
			UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_SCUR);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation + 1);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf.buf_id), 0);
			UT_ASSERT_EQ(downgrade_applies, !remote);
			UT_ASSERT_EQ(downgrade_notifies, remote);
			UT_ASSERT_EQ(downgrade_fuses, 0);
			UT_ASSERT_EQ(transition_flush_count, dirty);
			UT_ASSERT_EQ(lsn, PageGetLSN((Page)transition_page.data));
			UT_ASSERT_EQ(memcmp(image.data, transition_page.data, BLCKSZ), 0);
			transition_downgrade_active = false;
			drop_fixture_done(saved);
		}
	}
}

UT_TEST(test_shared_downgrade_records_original_wal_before_notification)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int remote = 0; remote < 2; remote++) {
		for (int foreign = 0; foreign < 2; foreign++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			PGAlignedBlock image;
			XLogRecPtr lsn;
			ClusterBufmgrGcsCopyRefusal refusal;
			ClusterBufmgrGcsDowngradeOutcome result;
			drop_fixture(&buf, &entry, true);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			transition_downgrade_active = true;
			downgrade_applies = downgrade_notifies = downgrade_fuses = 0;
			downgrade_preflight = RESOURCE_X_APPLY_NOT_FOUND;
			transition_page_wal.record_start = UINT64_C(0x12300);
			transition_page_wal.record_end = UINT64_C(0x12400);
			transition_page_wal.source.claim.identity.origin_node_id = foreign ? 3 : 0;
			transition_page_wal.flags = foreign ? CLUSTER_PAGE_WAL_NATIVE_FLUSHED : 0;
			result = remote ? cluster_bufmgr_downgrade_x_to_s_remote_for_gcs_prepare_image(
								  buf.tag, 2, &lsn, image.data, &refusal)
							: cluster_bufmgr_downgrade_x_to_s_for_gcs_prepare_image(
								  buf.tag, &lsn, image.data, &refusal);
			UT_ASSERT_EQ(result, CLUSTER_BUFMGR_GCS_DOWNGRADE_COMMITTED);
			UT_ASSERT_EQ(transition_pi_records, 1);
			UT_ASSERT_EQ(transition_wal_calls, !foreign);
			UT_ASSERT(
				cluster_page_wal_same_mutation_v1(&transition_pi_binding, &transition_page_wal));
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
			UT_ASSERT_EQ(downgrade_applies + downgrade_notifies, 1);
			UT_ASSERT_EQ(downgrade_fuses, 0);
			UT_ASSERT_EQ(transition_flush_count, 1);
			transition_downgrade_active = false;
			drop_fixture_done(saved);
		}
	}
}

/* D S09 R-A22: X->S hands the first own record to the local PI with the
 * latest one and releases it from the descriptor only afterwards; an
 * unattributable or broken first record refuses before any record. */
UT_TEST(test_r_a22_downgrade_hands_first_record_to_local_pi_first)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	static const ClusterPageWalFirstResultV1 states[]
		= { CLUSTER_PAGE_WAL_FIRST_PRESENT, CLUSTER_PAGE_WAL_FIRST_ABSENT,
			CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED, CLUSTER_PAGE_WAL_FIRST_INVALID };
	for (int remote = 0; remote < 2; remote++) {
		for (int i = 0; i < (int)lengthof(states); i++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			PGAlignedBlock image;
			XLogRecPtr lsn;
			ClusterBufmgrGcsCopyRefusal refusal;
			ClusterBufmgrGcsDowngradeOutcome result;
			bool ok = states[i] == CLUSTER_PAGE_WAL_FIRST_PRESENT
					  || states[i] == CLUSTER_PAGE_WAL_FIRST_ABSENT;

			drop_fixture(&buf, &entry, true);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			transition_downgrade_active = true;
			downgrade_applies = downgrade_notifies = downgrade_fuses = 0;
			downgrade_preflight = RESOURCE_X_APPLY_NOT_FOUND;
			transition_page_wal.record_start = UINT64_C(0x12300);
			transition_page_wal.record_end = UINT64_C(0x12400);
			transition_first_binding = transition_page_wal;
			transition_first_binding.record_start = UINT64_C(0x11000);
			transition_first_binding.record_end = UINT64_C(0x11100);
			transition_first_state = states[i];
			result = remote ? cluster_bufmgr_downgrade_x_to_s_remote_for_gcs_prepare_image(
								  buf.tag, 2, &lsn, image.data, &refusal)
							: cluster_bufmgr_downgrade_x_to_s_for_gcs_prepare_image(
								  buf.tag, &lsn, image.data, &refusal);
			UT_ASSERT_EQ(result, ok ? CLUSTER_BUFMGR_GCS_DOWNGRADE_COMMITTED
									: CLUSTER_BUFMGR_GCS_DOWNGRADE_REFUSED_PRE_NOTIFY);
			UT_ASSERT_EQ(transition_pi_records, ok ? 1 : 0);
			UT_ASSERT_EQ(transition_pi_first_present, states[i] == CLUSTER_PAGE_WAL_FIRST_PRESENT);
			UT_ASSERT_EQ(transition_first_handovers, states[i] == CLUSTER_PAGE_WAL_FIRST_PRESENT);
			if (transition_pi_first_present)
				UT_ASSERT_EQ(transition_pi_first.record_start, UINT64_C(0x11000));
			UT_ASSERT_EQ(buf.pcm_state, ok ? PCM_STATE_S : PCM_STATE_X);
			transition_downgrade_active = false;
			drop_fixture_done(saved);
			if (ut_current_failed)
				printf("# downgrade first state %d remote %d\n", i, remote);
		}
	}
}

/* The real write clears the first record only after its I/O ended, with the
 * written version; no first record, or a failed write, clears nothing. */
UT_TEST(test_r_a22_real_flush_clears_first_record_after_its_write)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int variant = 0; variant < 5; variant++) {
		volatile bool caught = false;
		drop_fixture(&buf, &entry, true);
		transition_real_flush = true;
		transition_flush_error = variant == 2 || variant == 4;
		transition_first_state = variant == 1	? CLUSTER_PAGE_WAL_FIRST_ABSENT
								 : variant >= 3 ? CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED
												: CLUSTER_PAGE_WAL_FIRST_PRESENT;
		transition_first_binding.record_start = UINT64_C(0x11000);
		transition_content_held = true;
		transition_pin_count = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		PG_TRY();
		{
			transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		if (caught)
			transition_production_abort(BufferDescriptorGetBuffer(&buf));
		transition_content_held = false;
		transition_unpin(&buf);
		UT_ASSERT_EQ(caught, variant == 2 || variant == 4);
		UT_ASSERT_EQ(transition_first_clears, variant == 0 || variant == 3);
		if (variant == 0 || variant == 3)
			UT_ASSERT_EQ(transition_first_clear_token, 123);
		transition_flush_error = false;
		drop_fixture_done(saved);
		if (ut_current_failed)
			printf("# flush first variant %d\n", variant);
	}
}

UT_TEST(test_native_flush_refuses_cr_before_starting_io)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;

	drop_fixture(&buf, &entry, true);
	cluster_shared_config = false;
	buf.buffer_type = BUF_TYPE_CR;
	buf.pcm_state = PCM_STATE_N;
	transition_real_flush = true;
	transition_content_held = true;
	transition_pin_count = 1;
	pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
	PG_TRY();
	{
		transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(transition_owned_io + transition_io_wakes + transition_flush_count, 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	transition_content_held = false;
	transition_unpin(&buf);
	drop_fixture_done(saved);
}

UT_TEST(test_shared_downgrade_pi_failure_keeps_x_and_releases_original_revoke)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int remote = 0; remote < 2; remote++) {
		for (int fault = 0; fault < 8; fault++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			PGAlignedBlock image;
			XLogRecPtr lsn;
			ClusterBufmgrGcsCopyRefusal refusal;
			volatile bool caught = false;
			volatile ClusterBufmgrGcsDowngradeOutcome result
				= CLUSTER_BUFMGR_GCS_DOWNGRADE_COMMITTED;
			uint64 generation;
			drop_fixture(&buf, &entry, true);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			generation = cluster_pcm_own_gen_get(buf.buf_id);
			transition_downgrade_active = true;
			downgrade_applies = downgrade_notifies = downgrade_fuses = 0;
			downgrade_preflight = RESOURCE_X_APPLY_NOT_FOUND;
			transition_page_wal.record_start = UINT64_C(0x12300);
			transition_page_wal.record_end = UINT64_C(0x12400);
			transition_wal_certify_ok = fault != 0;
			transition_wal_error = fault == 1;
			transition_pi_record_ok = fault != 2;
			transition_pi_record_error = fault == 3;
			transition_pi_record_busy = fault == 4;
			downgrade_notify_ok = fault != 5;
			transition_wal_source_changes = fault == 6;
			transition_flush_error = fault == 7;
			PG_TRY();
			{
				result = remote ? cluster_bufmgr_downgrade_x_to_s_remote_for_gcs_prepare_image(
									  buf.tag, 2, &lsn, image.data, &refusal)
								: cluster_bufmgr_downgrade_x_to_s_for_gcs_prepare_image(
									  buf.tag, &lsn, image.data, &refusal);
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			UT_ASSERT_EQ(caught, fault == 1 || fault == 3 || fault == 7);
			if (!caught)
				UT_ASSERT_EQ(result, CLUSTER_BUFMGR_GCS_DOWNGRADE_REFUSED_PRE_NOTIFY);
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf.buf_id), 0);
			UT_ASSERT_EQ(downgrade_applies + downgrade_notifies, fault == 5);
			UT_ASSERT_EQ(downgrade_fuses, 0);
			UT_ASSERT_EQ(lsn, InvalidXLogRecPtr);
			transition_downgrade_active = false;
			drop_fixture_done(saved);
		}
	}
}

UT_TEST(test_shared_invalidate_rejects_mismatched_x_mode)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int dirty = 0; dirty < 2; dirty++) {
		drop_fixture(&buf, &entry, dirty);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_STALE);
		UT_ASSERT_EQ(transition_flush_count + transition_discards + transition_pi_stamps, 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_VALID) != 0);
		{
			BufferTag missing = buf.tag;
			missing.blockNum++;
			UT_ASSERT_EQ(
				cluster_bufmgr_drop_block_for_gcs_no_wire(missing, UINT64_C(0x12340), NULL),
				CLUSTER_BUFMGR_GCS_DROP_NOT_RESIDENT);
		}
		drop_fixture_done(saved);
	}
}

UT_TEST(test_shared_old_invalidate_preserves_x_installed_after_its_pin)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	uint64 generation;

	drop_fixture(&buf, &entry, false);
	generation = cluster_pcm_own_gen_get(buf.buf_id);
	transition_unpin_installs_x = true;
	UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
				 CLUSTER_BUFMGR_GCS_DROP_STALE);
	UT_ASSERT_EQ(transition_discards + transition_pi_stamps + transition_flush_count, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation + 1);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_VALID) != 0);
	drop_fixture_done(saved);
}

UT_TEST(test_gcs_invalidate_flushes_data_before_retry_then_discards)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int mode = 0; mode < 2; ++mode) {
		drop_fixture(&buf, &entry, true);
		buf.pcm_state = mode == 0 ? PCM_STATE_S : PCM_STATE_X;
		buf.buffer_type = mode == 0 ? BUF_TYPE_SCUR : BUF_TYPE_XCUR;
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, (PcmLockMode)buf.pcm_state,
															 NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_PINNED);
		UT_ASSERT_EQ(transition_flush_count, 1);
		UT_ASSERT_EQ(transition_discards, 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_VALID) != 0);
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, (PcmLockMode)buf.pcm_state,
															 NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_DROPPED);
		UT_ASSERT_EQ(transition_discards, 1);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_gcs_invalidate_busy_or_skipped_flush_keeps_obligation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int scenario = 0; scenario < 3; ++scenario) {
		drop_fixture(&buf, &entry, true);
		if (scenario == 0)
			transition_content_busy = true;
		if (scenario == 1)
			transition_flush_leaves_dirty = true;
		if (scenario == 2) {
			buf.buffer_type = BUF_TYPE_PI;
			buf.pcm_state = PCM_STATE_N;
		}
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_PINNED);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
		UT_ASSERT_EQ(transition_discards + transition_pi_stamps, 0);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_gcs_invalidate_flush_error_keeps_data_and_releases_pin)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	drop_fixture(&buf, &entry, true);
	transition_wal_error = true;
	PG_TRY();
	{
		(void)cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(transition_discards + transition_pi_stamps, 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	drop_fixture_done(saved);
}

UT_TEST(test_gcs_drop_data_error_aborts_only_own_io_before_unpin)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int no_wire = 0; no_wire < 2; ++no_wire) {
		volatile bool caught = false;
		drop_fixture(&buf, &entry, true);
		transition_real_flush = transition_flush_error = true;
		PG_TRY();
		{
			if (no_wire)
				(void)cluster_bufmgr_drop_block_for_gcs_no_wire(buf.tag, UINT64_C(0x12340), NULL);
			else
				(void)cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(transition_owned_io, 0);
		UT_ASSERT_EQ(transition_io_aborts, 1);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_IN_PROGRESS) == 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_CHECKPOINT_NEEDED))
				  == (BM_DIRTY | BM_CHECKPOINT_NEEDED));
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_active);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_io_active);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_error_context_pushed);
		UT_ASSERT(error_context_stack == NULL);
		UT_ASSERT_EQ(transition_discards + transition_pi_stamps, 0);
		if (ut_current_failed) {
			drop_fixture_done(saved);
			continue;
		}
		/* A subsequent checkpointer write can own I/O; the failed worker's
		 * pin/IO must not survive until then. No recovery success is forged. */
		transition_flush_error = false;
		transition_content_held = true;
		transition_pin_count = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
		transition_content_held = false;
		transition_unpin(&buf);
		UT_ASSERT_EQ(transition_owned_io, 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_IO_IN_PROGRESS | BM_IO_ERROR))
				  == 0);
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_DROPPED);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_gcs_copy_wait_error_never_aborts_foreign_io)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	drop_fixture(&buf, &entry, true);
	transition_real_flush = true;
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
	PG_TRY();
	{
		(void)cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(transition_owned_io + transition_io_aborts, 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_IN_PROGRESS) != 0);
	drop_fixture_done(saved);
}

UT_TEST(test_gcs_drop_final_gate_preserves_new_dirty_and_pi)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int pi = 0; pi < 2; ++pi) {
		drop_fixture(&buf, &entry, false);
		cluster_past_image = pi;
		transition_unpin_dirty = true;
		UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
					 CLUSTER_BUFMGR_GCS_DROP_PINNED);
		UT_ASSERT_EQ(transition_discards + transition_pi_stamps, 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_gcs_drop_mapping_gap_and_no_wire_keep_dirty)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int scenario = 0; scenario < 3; ++scenario) {
		drop_fixture(&buf, &entry, false);
		transition_prepin_dirty = scenario == 0;
		if (scenario != 0) {
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_CHECKPOINT_NEEDED);
			transition_flush_leaves_dirty = true;
		}
		cluster_past_image = scenario == 2;
		UT_ASSERT_EQ(cluster_bufmgr_drop_block_for_gcs_no_wire(buf.tag, UINT64_C(0x12340), NULL),
					 CLUSTER_BUFMGR_GCS_DROP_PINNED);
		UT_ASSERT_EQ(transition_discards + transition_pi_stamps, 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_gcs_legacy_drop_profile_unchanged)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	drop_fixture(&buf, &entry, true);
	cluster_shared_config = false;
	UT_ASSERT_EQ(cluster_bufmgr_invalidate_block_for_gcs(buf.tag, PCM_LOCK_MODE_S, NULL, NULL),
				 CLUSTER_BUFMGR_GCS_DROP_DROPPED);
	UT_ASSERT_EQ(transition_flush_count, 0);
	UT_ASSERT_EQ(transition_discards, 1);
	drop_fixture_done(saved);
}

/* Actual eviction driver and clock-sweep loop.  Only mapping, PG pin/resource
 * bookkeeping and the GCS publish dependency are controlled here.  The local
 * X->N transition and ownership sidecar are production code. */
static int eviction_publishes, eviction_sleeps, eviction_frees, eviction_fuses;
static int eviction_reuse_observed, eviction_private_pins, eviction_scenario;
static bool eviction_mapping_deleted, eviction_pin_reserved;
static unsigned eviction_wal_captures, eviction_reserved_refs, eviction_entry_refs;
static unsigned eviction_plan_allocations, eviction_plan_frees;
static sigjmp_buf eviction_clock_error;

#define LockBufHdr transition_lock_header
#define GetBufferDescriptor(id) ((void)(id), transition_buf)
#define ClockSweepTick() 0
#define AddBufferToRing(strategy, buf) ((void)(strategy), (void)(buf))
#define elog(...) siglongjmp(eviction_clock_error, 1)
static BufferDesc *
eviction_clock_sweep(void *strategy, uint32 *buf_state)
{
	BufferDesc *buf;
	uint32 local_buf_state;
	int trycounter;

#include "test_cluster_pcm_clock_sweep.inc"
}
#undef elog
#undef AddBufferToRing
#undef ClockSweepTick
#undef GetBufferDescriptor
#undef LockBufHdr

static bool
eviction_clock_can_reuse(void)
{
	uint32 state;
	BufferDesc *chosen;

	if (sigsetjmp(eviction_clock_error, 1) != 0)
		return false;
	chosen = eviction_clock_sweep(NULL, &state);
	UT_ASSERT(chosen == transition_buf);
	UnlockBufHdr(chosen, state);
	return true;
}

static bool
eviction_mapping_acquire(LWLock *lock, LWLockMode mode)
{
	UT_ASSERT(lock == &transition_mapping_lock && mode == LW_EXCLUSIVE);
	UT_ASSERT(!transition_mapping_held);
	transition_mapping_held = true;
	return true;
}

static void
eviction_pin_locked(BufferDesc *buf)
{
	uint32 state = pg_atomic_read_u32(&buf->state);

	UT_ASSERT(eviction_pin_reserved && transition_mapping_held);
	UT_ASSERT_EQ(eviction_private_pins, 0);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(state), 0);
	eviction_private_pins++;
	UnlockBufHdr(buf, state + BUF_REFCOUNT_ONE);
}

static void
eviction_unpin(BufferDesc *buf)
{
	UT_ASSERT_EQ(eviction_private_pins, 1);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT(eviction_publishes == 4 || eviction_fuses > 0);
	eviction_private_pins--;
	pg_atomic_fetch_sub_u32(&buf->state, BUF_REFCOUNT_ONE);
}

static void
eviction_reserve_pin(void)
{
	UT_ASSERT(!transition_mapping_held);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	eviction_pin_reserved = true;
}

static ClusterPageWalCaptureResultV1
eviction_capture(BufferDesc *buf, const ClusterPcmOwnSnapshot *fence, uint32 pins,
				 ClusterPageWalBindingV1 *out)
{
	UT_ASSERT(transition_mapping_held && !transition_content_held);
	UT_ASSERT(pg_atomic_read_u32(&buf->state) & BM_LOCKED);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf->state)), pins);
	UT_ASSERT_EQ(fence->flags, PCM_OWN_FLAG_REVOKING);
	memset(out, 0, sizeof(*out));
	out->record_start = 0x120;
	if (eviction_scenario == 4 && eviction_wal_captures == 1)
		out->record_start++;
	eviction_wal_captures++;
	return eviction_scenario >= 7 ? CLUSTER_PAGE_WAL_UNATTRIBUTED : CLUSTER_PAGE_WAL_CAPTURED;
}

static void *
eviction_plan_alloc(Size bytes)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	UT_ASSERT_EQ(bytes, sizeof(ResourceXTargetEvictionPlan));
	if (eviction_scenario == 6)
		pg_re_throw();
	eviction_plan_allocations++;
	return calloc(1, bytes);
}

static void
eviction_plan_free(void *plan)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	UT_ASSERT(plan != NULL);
	UT_ASSERT(eviction_plan_frees < eviction_plan_allocations);
	eviction_plan_frees++;
	free(plan);
}

static ResourceXApplyResult
eviction_prepare(const BufferTag *tag, const ClusterPcmOwnSnapshot *revoking, uint64 r4_generation,
				 uint64 token, const ClusterPageWalBindingV1 *wal,
				 ResourceXTargetEvictionPlan *plan, const ClusterPageWalBindingV1 *first)
{
	UT_ASSERT_EQ(eviction_wal_captures, 1);
	UT_ASSERT_EQ(wal != NULL, eviction_scenario < 7);
	if (wal != NULL)
		UT_ASSERT_EQ(wal->record_start, 0x120);
	if (transition_first_state == CLUSTER_PAGE_WAL_FIRST_PRESENT) {
		UT_ASSERT(first != NULL);
		if (first != NULL)
			UT_ASSERT_EQ(first->record_start, transition_first_binding.record_start);
	} else
		UT_ASSERT(first == NULL);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(revoking->flags, PCM_OWN_FLAG_REVOKING);
	plan->tag = *tag;
	plan->cached_ownership_generation = revoking->generation;
	plan->r4_record_generation = r4_generation;
	plan->owner.buffer_ownership_generation = revoking->generation;
	plan->owner.reservation_token = token;
	plan->prepared = true;
	if (wal != NULL) {
		plan->pi_refs[0].source_flags = 1;
		plan->pi_refs[1].source_flags = 2;
		eviction_reserved_refs = 2;
	}
	return RESOURCE_X_APPLY_APPLIED;
}

static void
eviction_release_refs(ResourceXTargetEvictionPlan *plan)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	for (int i = 0; i < 2; i++) {
		if (plan->pi_refs[i].source_flags != 0) {
			UT_ASSERT(eviction_reserved_refs > 0);
			eviction_reserved_refs--;
			memset(&plan->pi_refs[i], 0, sizeof(plan->pi_refs[i]));
		}
	}
}

static ResourceXApplyResult
eviction_abort(ResourceXTargetEvictionPlan *plan)
{
	UT_ASSERT(!plan->local_n_committed);
	eviction_release_refs(plan);
	return RESOURCE_X_APPLY_APPLIED;
}

static ResourceXApplyResult
eviction_publish(ResourceXTargetEvictionPlan *plan, bool *retry_pending_out)
{
	*retry_pending_out = false;
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT(plan->local_n_committed && plan->prepared);
	UT_ASSERT_EQ(eviction_wal_captures, 2);
	UT_ASSERT(eviction_mapping_deleted);
	UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(transition_buf->buf_id),
				 plan->cached_ownership_generation + 1);
	if (eviction_clock_can_reuse())
		eviction_reuse_observed++;
	eviction_publishes++;
	if (eviction_scenario == 1)
		return RESOURCE_X_APPLY_BAD_STATE; /* Not a known pending cause. */
	if (eviction_scenario == 3)
		return RESOURCE_X_APPLY_STALE;
	if (eviction_scenario == 5) {
		/* Real publish moves references to entry before a later send can
		 * throw. The outer owner must observe the cleared plan after ERROR. */
		UT_ASSERT_EQ(eviction_reserved_refs, 2);
		eviction_entry_refs = 2;
		eviction_reserved_refs = 0;
		memset(plan->pi_refs, 0, sizeof(plan->pi_refs));
		plan->pi_recorded = true;
		pg_re_throw();
	}
	if (eviction_publishes <= 3) {
		*retry_pending_out = true;
		return RESOURCE_X_APPLY_BAD_STATE;
	}
	plan->prepared = false;
	return RESOURCE_X_APPLY_APPLIED;
}

static bool
eviction_wait(LWLock *content_lock, int32 buffer_id, uint32 wait_index, bool *barrier, int branch,
			  const char *predicate, uint64 value, uint64 request)
{
	UT_ASSERT(content_lock == BufferDescriptorGetContentLock(transition_buf));
	UT_ASSERT_EQ(buffer_id, transition_buf->buf_id);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(eviction_frees, 0);
	UT_ASSERT(eviction_private_pins > 0);
	eviction_sleeps++;
	if (eviction_scenario == 2)
		pg_re_throw();
	return true;
}

static void
eviction_free(BufferDesc *buf)
{
	UT_ASSERT(buf == transition_buf);
	UT_ASSERT_EQ(eviction_private_pins, 0);
	UT_ASSERT_EQ(eviction_publishes, 4);
	eviction_frees++;
}

#define palloc0 eviction_plan_alloc
#define pfree eviction_plan_free
#define LockBufHdr transition_lock_header
#define LWLockAcquire eviction_mapping_acquire
#define LWLockRelease transition_lock_release
#define BufTableDelete(tag, hash) ((void)(tag), (void)(hash), eviction_mapping_deleted = true)
#define StrategyFreeBuffer eviction_free
#define PinBuffer_Locked eviction_pin_locked
#define UnpinBuffer eviction_unpin
#define ReservePrivateRefCountEntry eviction_reserve_pin
#define ResourceOwnerEnlargeBuffers(owner) eviction_reserve_pin()
#define cluster_page_wal_eviction_snapshot_locked_v1 eviction_capture
#define cluster_gcs_resource_x_target_evict_release_refs eviction_release_refs
#define cluster_gcs_resource_x_target_evict_prepare_exact eviction_prepare
#define cluster_gcs_resource_x_target_evict_publish_exact eviction_publish
#define cluster_gcs_resource_x_target_evict_abort_exact eviction_abort
#define cluster_bufmgr_resource_x_fail_closed_current() (eviction_fuses++)
#define cluster_bufmgr_resource_x_writer_report_failure(...) pg_re_throw()
#define cluster_pcm_own_report_bump_failure(...) pg_re_throw()
#define cluster_bufmgr_resource_x_wait_retry eviction_wait
#define elog(...) ((void)0)
#include "test_cluster_pcm_eviction_owner.inc"
static ResourceXWriterPath eviction_path;
/* PCM ownership tests stop at the directory handoff. Verify both captured
 * scalars after the original victim/drop code has released its locks. */
void
cluster_pcm_lock_retire_evicted_s(const BufferTag *tag, int32 buffer_id, PcmLockMode mode,
								  uint64 generation, uint64 token)
{
	UT_ASSERT(tag != NULL && buffer_id >= 0);
	UT_ASSERT_EQ(generation, cluster_pcm_own_gen_get(buffer_id));
	UT_ASSERT_EQ(token, cluster_pcm_own_reservation_token_get(buffer_id));
}

static bool eviction_unsettled_reader;
static bool eviction_other_pin;
static bool
eviction_reader_pending(const BufferTag *tag, int32 buffer_id)
{
	UT_ASSERT(!transition_mapping_held);
	UT_ASSERT((pg_atomic_read_u32(&transition_buf->state) & BM_LOCKED) == 0);
	UT_ASSERT(BufferTagsEqual(tag, &transition_buf->tag));
	UT_ASSERT_EQ(buffer_id, transition_buf->buf_id);
	if (eviction_other_pin)
		pg_atomic_fetch_add_u32(&transition_buf->state, BUF_REFCOUNT_ONE);
	return eviction_unsettled_reader;
}
#define cluster_pcm_lock_s_eviction_pending eviction_reader_pending

static int eviction_legacy_releases;
static void
eviction_legacy_release(BufferTag tag, PcmLockMode mode)
{
	eviction_legacy_releases++;
	if (cluster_shared_config && mode == PCM_LOCK_MODE_X)
		pg_re_throw();
}
static void
eviction_legacy_tail(BufferDesc *buf, BufferTag *tag, uint32 state, PcmLockMode mode)
{
	ClearBufferTag(&buf->tag);
	UnlockBufHdr(buf, state & ~(BUF_FLAG_MASK | BUF_USAGECOUNT_MASK));
	eviction_mapping_deleted = true;
	transition_lock_release(&transition_mapping_lock);
	eviction_legacy_release(*tag, mode);
}
#define BufTableHashCode(tag) 0U
#define BufMappingPartitionLock(hash) ((void)(hash), &transition_mapping_lock)
#define GetPrivateRefCount(buffer) eviction_private_pins
#define cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked(buf, state) false
#define cluster_resource_x_writer_path_snapshot(generation) (*(generation) = 91, eviction_path)
#define cluster_pcm_is_active() true
#define cluster_pcm_x_buffer_tag_tracked(tag, catalog) true
#define cluster_pcm_lock_release_saved_tag_for_eviction eviction_legacy_release
#define InvalidateBufferCommitTailLocked(buf, tag, hash, lock, state, mode, release)               \
	eviction_legacy_tail(buf, tag, state, mode)
/* This fixture owns current/PI only. Native CR chains use the real mapping
 * and invalidation bodies in test_cluster_buffer_cr; crossing here is a bug. */
BackendId MyBackendId = 1;
#define cluster_gcs_lookup_master(tag) ((void)(tag), cluster_node_id)
#define cluster_bufmgr_cr_invalidate_locked(buf, hash, state) (abort(), CLUSTER_PCM_OWN_INVALID)
#include "test_cluster_pcm_eviction_gate.inc"
#undef cluster_bufmgr_cr_invalidate_locked
#undef cluster_gcs_lookup_master
#undef InvalidateBufferCommitTailLocked

/* Failed-read cleanup uses both original eviction bodies. TARGET and CR
 * remain covered by their existing fixtures; these cases must enter as N. */
static void failed_read_native_tail(BufferDesc *, BufferTag *, uint32, LWLock *, uint32, uint8,
									bool);
#define InvalidateBufferCommitLocked failed_read_native_commit
#define InvalidateBufferCommitTailLocked failed_read_native_tail
#undef BufTableDelete
#define BufTableDelete(tag, hash) ((void)(tag), (void)(hash), failed_read_deletes++)
#undef StrategyFreeBuffer
#define StrategyFreeBuffer(buf) ((void)(buf), failed_read_frees++)
#define cluster_bufmgr_cr_invalidate_locked(buf, hash, state) (abort(), CLUSTER_PCM_OWN_INVALID)
#include "test_cluster_pcm_failed_read_eviction.inc"
#undef cluster_bufmgr_cr_invalidate_locked
#undef InvalidateBufferCommitTailLocked
#undef InvalidateBufferCommitLocked
#undef cluster_pcm_lock_s_eviction_pending
#undef cluster_pcm_lock_release_saved_tag_for_eviction
#undef cluster_pcm_x_buffer_tag_tracked
#undef cluster_pcm_is_active
#undef cluster_resource_x_writer_path_snapshot
#undef cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked
#undef GetPrivateRefCount
#undef BufMappingPartitionLock
#undef BufTableHashCode

#undef elog
#undef cluster_bufmgr_resource_x_wait_retry
#undef cluster_pcm_own_report_bump_failure
#undef cluster_bufmgr_resource_x_writer_report_failure
#undef cluster_bufmgr_resource_x_fail_closed_current
#undef cluster_gcs_resource_x_target_evict_abort_exact
#undef cluster_gcs_resource_x_target_evict_publish_exact
#undef cluster_gcs_resource_x_target_evict_prepare_exact
#undef cluster_gcs_resource_x_target_evict_release_refs
#undef cluster_page_wal_eviction_snapshot_locked_v1
#undef palloc0
#undef pfree
#undef ResourceOwnerEnlargeBuffers
#undef ReservePrivateRefCountEntry
#undef UnpinBuffer
#undef PinBuffer_Locked
#undef StrategyFreeBuffer
#undef BufTableDelete
#undef LWLockRelease
#undef LWLockAcquire
#undef LockBufHdr

/* Exercise the real LEAVE producer through the real cached-X eviction owner
 * above. Only scheduling and physical I/O are fixtures. No DATA receipt or
 * PI retirement is manufactured by the flush/sync dependency. */
static unsigned leave_syncs, leave_waits;
static int leave_failure;

static void
leave_pin(BufferDesc *buf)
{
	uint32 state = pg_atomic_read_u32(&buf->state);

	UT_ASSERT(state & BM_LOCKED);
	UT_ASSERT_EQ(eviction_private_pins, 0);
	eviction_private_pins++;
	UnlockBufHdr(buf, state + BUF_REFCOUNT_ONE);
}

static void
leave_unpin(BufferDesc *buf)
{
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT_EQ(eviction_private_pins, 1);
	eviction_private_pins--;
	pg_atomic_fetch_sub_u32(&buf->state, BUF_REFCOUNT_ONE);
}

static void
leave_flush(BufferDesc *buf)
{
	UT_ASSERT(transition_content_held && !transition_mapping_held);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(eviction_publishes, 0);
	transition_flush_count++;
	if (leave_failure == 1)
		pg_re_throw();
	pg_atomic_fetch_and_u32(&buf->state, ~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
}

static void
leave_sync(SMgrRelation reln, ForkNumber forknum)
{
	UT_ASSERT(transition_content_held && !transition_mapping_held);
	UT_ASSERT_EQ(forknum, transition_buf->tag.forkNum);
	UT_ASSERT_EQ(transition_buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(eviction_private_pins, 1);
	UT_ASSERT_EQ(eviction_publishes, 0);
	leave_syncs++;
	if (leave_failure == 2)
		pg_re_throw();
}

static bool
leave_wait(LWLock *content, int32 id, uint32 index, bool *barrier, int branch,
		   const char *predicate, uint64 value, uint64 request)
{
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(eviction_private_pins, 0);
	UT_ASSERT_EQ(eviction_frees, 0);
	UT_ASSERT(!eviction_mapping_deleted);
	leave_waits++;
	if (leave_waits > 1 || leave_failure == 3)
		pg_re_throw(); /* Only fixture cancellation ends a closed-gate wait. */
	pg_atomic_fetch_and_u32(&transition_buf->state, ~BUF_REFCOUNT_MASK);
	pg_atomic_write_u32(&ClusterPcmOwnArray[transition_buf->buf_id].flags, 0);
	return true;
}

#define GetBufferDescriptor(id) ((void)(id), transition_buf)
#define NBuffers 1
#define CurrentResourceOwner ((void *)1)
#define LockBufHdr transition_lock_header
#define LWLockAcquire transition_lock_acquire
#define LWLockRelease transition_lock_release
#define PinBuffer_Locked leave_pin
#define UnpinBuffer leave_unpin
#define ReservePrivateRefCountEntry eviction_reserve_pin
#define ResourceOwnerEnlargeBuffers(owner) eviction_reserve_pin()
#define FlushBuffer(buf, rel, object, context) leave_flush(buf)
#define smgropen(locator, backend) (&transition_smgr)
#define smgrimmedsync leave_sync
#define StrategyFreeBuffer eviction_free
#define cluster_pcm_is_active() true
#define cluster_bufmgr_should_pcm_track(buf) true
#define cluster_pcm_own_report_bump_failure(...) pg_re_throw()
#define cluster_bufmgr_resource_x_wait_retry leave_wait
#define cluster_bufmgr_resource_x_writer_report_failure(...) pg_re_throw()
#include "test_cluster_pcm_leave_owner.inc"
#undef cluster_bufmgr_resource_x_writer_report_failure
#undef cluster_bufmgr_resource_x_wait_retry
#undef cluster_pcm_own_report_bump_failure
#undef cluster_bufmgr_should_pcm_track
#undef cluster_pcm_is_active
#undef StrategyFreeBuffer
#undef smgrimmedsync
#undef smgropen
#undef FlushBuffer
#undef ResourceOwnerEnlargeBuffers
#undef ReservePrivateRefCountEntry
#undef UnpinBuffer
#undef PinBuffer_Locked
#undef LWLockRelease
#undef LWLockAcquire
#undef LockBufHdr
#undef CurrentResourceOwner
#undef NBuffers
#undef GetBufferDescriptor

static void
leave_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, bool dirty)
{
	drop_fixture(buf, entry, dirty);
	buf->pcm_state = PCM_STATE_X;
	buf->buffer_type = BUF_TYPE_XCUR;
	transition_copy_active = true;
	eviction_path = RESOURCE_X_WRITER_TARGET;
	eviction_private_pins = 0;
	eviction_publishes = eviction_sleeps = eviction_frees = eviction_fuses = 0;
	eviction_reuse_observed = eviction_legacy_releases = eviction_scenario = 0;
	eviction_wal_captures = eviction_reserved_refs = eviction_entry_refs = 0;
	eviction_plan_allocations = eviction_plan_frees = 0;
	eviction_mapping_deleted = eviction_pin_reserved = false;
	leave_syncs = leave_waits = 0;
	leave_failure = 0;
}

UT_TEST(test_shared_leave_releases_dirty_and_clean_x_through_exact_owner)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int dirty = 0; dirty <= 1; dirty++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;

		leave_fixture(&buf, &entry, dirty);
		UT_ASSERT_EQ(cluster_bufmgr_flush_and_release_x_for_leave(), 1);
		UT_ASSERT_EQ(leave_syncs, 1);
		UT_ASSERT_EQ(eviction_publishes, 4);
		UT_ASSERT_EQ(eviction_wal_captures, 2);
		UT_ASSERT_EQ(eviction_frees, 1);
		UT_ASSERT_EQ(eviction_private_pins, 0);
		UT_ASSERT_EQ(eviction_reuse_observed + eviction_legacy_releases, 0);
		UT_ASSERT(eviction_mapping_deleted);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_VALID | BM_TAG_VALID), 0);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_shared_leave_write_and_sync_error_keep_x_and_mapping)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int failure = 1; failure <= 2; failure++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		BufferTag tag;
		volatile bool caught = false;

		leave_fixture(&buf, &entry, true);
		tag = buf.tag;
		leave_failure = failure;
		PG_TRY();
		{
			(void)cluster_bufmgr_flush_and_release_x_for_leave();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT(BufferTagsEqual(&buf.tag, &tag));
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(eviction_publishes + eviction_frees, 0);
		UT_ASSERT(!eviction_mapping_deleted);
		/* Production propagates to the original LEAVE driver's transaction
		 * cleanup. Model that ResourceOwner unwind, not a successful flush. */
		if (transition_content_held)
			transition_lock_release(BufferDescriptorGetContentLock(&buf));
		if (eviction_private_pins != 0)
			leave_unpin(&buf);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_shared_leave_waits_for_pin_and_revoke_without_skipping_x)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int revoke = 0; revoke < 2; revoke++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;

		leave_fixture(&buf, &entry, false);
		if (revoke)
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
		else
			pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		UT_ASSERT_EQ(cluster_bufmgr_flush_and_release_x_for_leave(), 1);
		UT_ASSERT_EQ(leave_waits, 1);
		UT_ASSERT_EQ(leave_syncs, 1);
		UT_ASSERT_EQ(eviction_publishes, 4);
		UT_ASSERT_EQ(eviction_private_pins, 0);
		pg_atomic_fetch_and_u32(&buf.state, ~BUF_REFCOUNT_MASK);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_shared_leave_closed_target_keeps_x_before_mapping_removal)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferTag tag;
	volatile bool caught = false;

	leave_fixture(&buf, &entry, false);
	tag = buf.tag;
	eviction_path = RESOURCE_X_WRITER_SOURCE;
	leave_failure = 3;
	PG_TRY();
	{
		(void)cluster_bufmgr_flush_and_release_x_for_leave();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(BufferTagsEqual(&buf.tag, &tag));
	UT_ASSERT_EQ(eviction_publishes + eviction_legacy_releases + eviction_frees, 0);
	UT_ASSERT_EQ(eviction_private_pins, 0);
	UT_ASSERT(!eviction_mapping_deleted);
	drop_fixture_done(saved);
}

UT_TEST(test_pending_read_settlement_preserves_s_mapping_until_eviction_can_release_it)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int victim = 0; victim < 2; victim++) {
		BufferDesc buf;
		ClusterPcmOwnEntry owner;
		BufferTag tag;
		uint32 state = BM_VALID | BM_TAG_VALID | (victim ? BUF_REFCOUNT_ONE : 0);
		uint64 generation;

		drop_fixture(&buf, &owner, false);
		tag = buf.tag;
		buf.pcm_state = PCM_STATE_S;
		buf.buffer_type = BUF_TYPE_SCUR;
		pg_atomic_write_u32(&buf.state, state);
		generation = cluster_pcm_own_gen_get(buf.buf_id);
		eviction_path = RESOURCE_X_WRITER_TARGET;
		eviction_private_pins = victim;
		eviction_mapping_deleted = false;
		eviction_legacy_releases = 0;
		for (int attempt = 0; attempt < 3; attempt++) {
			bool removed;

			eviction_unsettled_reader = attempt == 0;
			eviction_other_pin = attempt == 1;
			if (victim)
				removed = InvalidateVictimBuffer(&buf);
			else {
				eviction_mapping_acquire(&transition_mapping_lock, LW_EXCLUSIVE);
				removed = InvalidateBufferCommitLocked(&buf, &tag, 0, &transition_mapping_lock,
													   transition_lock_header(&buf));
			}
			UT_ASSERT_EQ(removed, attempt == 2);
			UT_ASSERT_EQ(eviction_mapping_deleted, removed);
			UT_ASSERT(!transition_mapping_held);
			UT_ASSERT_EQ(eviction_legacy_releases, removed ? 1 : 0);
			if (eviction_other_pin)
				pg_atomic_fetch_sub_u32(&buf.state, BUF_REFCOUNT_ONE);
			if (!removed) {
				UT_ASSERT(BufferTagsEqual(&buf.tag, &tag));
				UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
				UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
			}
		}
		pg_atomic_write_u32(&buf.state, 0);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_shared_non_target_x_eviction_keeps_mapping_and_ownership)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int victim = 0; victim < 2; victim++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		BufferTag tag;
		uint64 generation;
		uint32 state;
		volatile bool caught = false, done = true;

		drop_fixture(&buf, &entry, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		tag = buf.tag;
		state = BM_VALID | BM_TAG_VALID | (victim ? BUF_REFCOUNT_ONE : 0);
		pg_atomic_write_u32(&buf.state, state);
		generation = cluster_pcm_own_gen_get(buf.buf_id);
		eviction_private_pins = victim;
		eviction_path = RESOURCE_X_WRITER_SOURCE;
		eviction_mapping_deleted = false;
		eviction_legacy_releases = 0;
		PG_TRY();
		{
			if (victim)
				done = InvalidateVictimBuffer(&buf);
			else {
				eviction_mapping_acquire(&transition_mapping_lock, LW_EXCLUSIVE);
				done = InvalidateBufferCommitLocked(&buf, &tag, 0, &transition_mapping_lock,
													transition_lock_header(&buf));
			}
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(!caught && !done);
		UT_ASSERT(!eviction_mapping_deleted);
		UT_ASSERT_EQ(eviction_legacy_releases, 0);
		UT_ASSERT(BufferTagsEqual(&buf.tag, &tag));
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_XCUR);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
		UT_ASSERT(!transition_mapping_held);
		/* The clock-sweep caller still owns its original pin on RETRY. */
		pg_atomic_write_u32(&buf.state, state & ~BUF_REFCOUNT_MASK);
		drop_fixture_done(saved);
	}
}

UT_TEST(test_real_eviction_pending_excludes_clock_sweep_and_keeps_one_owner)
{
	int initial_pins;
	int leg;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (initial_pins = 0; initial_pins <= 1; initial_pins++) {
		for (leg = 0; leg < 10; leg++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnSnapshot base;
			BufferTag tag;
			uint32 state;
			volatile bool completed = false;

			transition_fixture(&buf, &entry, &base, false);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			pg_atomic_write_u32(&entry.flags, 0);
			pg_atomic_write_u32(&buf.state,
								BM_TAG_VALID | BM_VALID | (initial_pins ? BUF_REFCOUNT_ONE : 0));
			eviction_private_pins = initial_pins;
			eviction_publishes = eviction_sleeps = eviction_frees = eviction_fuses = 0;
			eviction_reuse_observed = 0;
			eviction_wal_captures = eviction_reserved_refs = eviction_entry_refs = 0;
			eviction_plan_allocations = eviction_plan_frees = 0;
			cluster_shared_config = true;
			eviction_scenario = leg;
			if (leg == 0 || leg == 7 || leg == 9) {
				transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
				transition_first_binding.record_start = 0x40;
				transition_first_binding.record_end = 0x50;
			}
			if (leg == 9)
				transition_first_state = CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED;
			eviction_mapping_deleted = eviction_pin_reserved = false;
			tag = buf.tag;
			eviction_mapping_acquire(&transition_mapping_lock, LW_EXCLUSIVE);
			state = transition_lock_header(&buf);
			cluster_pcm_own_snapshot_locked(&buf, &base);
			PG_TRY();
			{
				completed = cluster_bufmgr_resource_x_target_evict_locked(
					&buf, &tag, 0, &transition_mapping_lock, state, &base, 77, initial_pins,
					initial_pins == 0);
			}
			PG_CATCH();
			{
				completed = false;
			}
			PG_END_TRY();
			UT_ASSERT(completed == (leg == 0 || leg == 8));
			UT_ASSERT_EQ(eviction_reuse_observed, 0);
			UT_ASSERT_EQ(eviction_publishes, leg == 0 || leg == 8				? 4
											 : leg == 4 || leg == 6 || leg >= 7 ? 0
																				: 1);
			UT_ASSERT_EQ(eviction_sleeps, leg == 0 || leg == 8 ? 3 : leg == 2 ? 1 : 0);
			UT_ASSERT_EQ(eviction_fuses, leg == 0 || leg == 4 || leg == 6 || leg >= 7 ? 0 : 1);
			UT_ASSERT_EQ(eviction_frees, initial_pins == 0 && (leg == 0 || leg == 8) ? 1 : 0);
			UT_ASSERT_EQ(eviction_private_pins, initial_pins);
			UT_ASSERT_EQ(eviction_reserved_refs, 0);
			UT_ASSERT_EQ(eviction_entry_refs, leg == 5 ? 2 : 0);
			UT_ASSERT_EQ(eviction_plan_allocations, leg == 6 ? 0 : 1);
			UT_ASSERT_EQ(eviction_plan_frees, eviction_plan_allocations);
			if (leg == 7 || leg == 9) {
				UT_ASSERT_EQ(eviction_wal_captures, 1); /* No remote prepare or late abort. */
				UT_ASSERT_EQ(transition_first_state, leg == 7
														 ? CLUSTER_PAGE_WAL_FIRST_PRESENT
														 : CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED);
			}
			if (leg == 4 || leg == 6 || leg == 7 || leg == 9) {
				UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
				UT_ASSERT(BufferTagsEqual(&buf.tag, &tag));
				UT_ASSERT_EQ(pg_atomic_read_u32(&entry.flags), 0);
				UT_ASSERT(!eviction_mapping_deleted);
			}
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
		}
	}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_real_gcs_wal_recheck_yields_without_exporting_an_image)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot ignored;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	PGIOAlignedBlock output;
	PGIOAlignedBlock sentinel;
	GcsBlockReplyStatus statuses[3];
	ClusterBufmgrGcsCopyRefusal refusal;
	ClusterPageWalBindingV1 copied_wal;
	XLogRecPtr copied_lsn;
	uint64 generation;
	int attempt;

	transition_fixture(&buf, &entry, &ignored, false);
	transition_copy_active = true;
	buf.pcm_state = PCM_STATE_X;
	buf.buffer_type = BUF_TYPE_XCUR;
	pg_atomic_write_u32(&entry.flags, 0);
	generation = pg_atomic_read_u64(&entry.generation);
	memset(sentinel.data, 0xa5, BLCKSZ);
	for (attempt = 0; attempt < 3; attempt++) {
		memcpy(output.data, sentinel.data, BLCKSZ);
		copied_lsn = UINT64_C(0xdead);
		transition_wal_changes = 2;
		UT_ASSERT(!cluster_bufmgr_copy_block_for_gcs(buf.tag, &copied_lsn, output.data, &refusal,
													 NULL, NULL,
													 PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
		statuses[attempt] = GcsBlockMasterDirectCopyRefusalStatus(refusal);
		UT_ASSERT_EQ(copied_lsn, UINT64_C(0xdead));
		UT_ASSERT_EQ(memcmp(output.data, sentinel.data, BLCKSZ), 0);
		UT_ASSERT_EQ(transition_wal_calls, 2 * (attempt + 1));
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
	}

	/* The next actual attempt must earn an image, not merely report success
	 * after the prior retry. The pending dirty image is physically flushed. */
	cluster_shared_config = true;
	transition_page_wal.record_start = 0x120;
	UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &copied_lsn, output.data, &refusal,
												&copied_wal, NULL,
												PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&copied_wal, &transition_page_wal));
	UT_ASSERT_EQ(copied_wal.flags, CLUSTER_PAGE_WAL_NATIVE_FLUSHED);
	UT_ASSERT_EQ(transition_page_wal.flags, 0);
	cluster_shared_config = false;
	UT_ASSERT_EQ(memcmp(output.data, transition_page.data, BLCKSZ), 0);
	UT_ASSERT_EQ(copied_lsn, UINT64_C(0x12370));
	UT_ASSERT_EQ(refusal, CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE);
	UT_ASSERT_EQ(transition_wal_calls, 7);
	UT_ASSERT_EQ(transition_flush_count, 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry.generation), generation);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry.flags), 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	ClusterPcmOwnArray = saved;
	for (attempt = 0; attempt < 3; attempt++)
		UT_ASSERT_EQ(statuses[attempt], GCS_BLOCK_REPLY_DENIED_PENDING_X);
}

/* D S09 R-A22: the copy samples the first own record with its image: an
 * owned, flushed reference when present; none when absent or when this
 * attempt's own clean write covered it; a drifting or unattributable first
 * record yields no image. */
UT_TEST(test_r_a22_copy_samples_first_record_with_its_image)
{
	static const int expected_certifications[] = { 1, 2, 2, 4, 0, 1, 1 };

	for (int variant = 0; variant < 7; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot ignored;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		ClusterBufmgrGcsCopyRefusal refusal;
		PGIOAlignedBlock output;
		ClusterPageWalBindingV1 copied_wal;
		ClusterPageWalRefV1 first;
		XLogRecPtr copied_lsn = 0xdead;
		bool copied;
		bool ok = variant <= 2 || variant == 5;

		transition_fixture(&buf, &entry, &ignored, variant == 2 || variant >= 5);
		transition_copy_active = true;
		cluster_shared_config = true;
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		pg_atomic_write_u32(&entry.flags, 0);
		transition_page_wal.record_start = 0x120;
		transition_first_binding = transition_page_wal;
		transition_first_binding.record_start = 0x100;
		transition_first_binding.record_end = 0x110;
		transition_first_state = variant == 0	? CLUSTER_PAGE_WAL_FIRST_ABSENT
								 : variant >= 4 ? CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED
												: CLUSTER_PAGE_WAL_FIRST_PRESENT;
		transition_flush_clears_first = variant == 2 || variant == 5;
		transition_first_drifts = variant == 3;
		memset(&first, 0xa5, sizeof(first));
		copied = cluster_bufmgr_copy_block_for_gcs(buf.tag, &copied_lsn, output.data, &refusal,
												   &copied_wal, &first,
												   PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
		UT_ASSERT_EQ(copied, ok);
		UT_ASSERT_EQ(refusal, ok ? CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE
								 : CLUSTER_BUFMGR_GCS_COPY_REFUSAL_CURRENT_INVALID);
		UT_ASSERT_EQ(first.source_flags, variant == 1 ? 1 : 0);
		if (variant == 1)
			UT_ASSERT_EQ(first.start, 0x100);
		UT_ASSERT_EQ(transition_flush_count, variant == 2 || variant >= 5);
		/* Certifying flushes: the latest record, plus the first record when
		 * present, in one attempt; the drifting first record spends both
		 * attempts. An unattributed record needs this attempt's successful
		 * clean write, and never becomes a transportable first binding. */
		UT_ASSERT_EQ(transition_wal_calls, expected_certifications[variant]);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		if (ut_current_failed)
			printf("# copy first variant %d\n", variant);
	}
}

/*
 * S08 handover invariant for the source copy, with or without the write
 * before handover: a dirty MAIN or VM page whose first own record since
 * clean is present is either written (clean, first record cleared, nothing
 * carried) or carries that record to the caller (still dirty, record kept
 * on the descriptor until the receiver holds it).  Never neither: that
 * would hand a page over while its responsibility vanished.  A clean page
 * owes nothing.  The shipped bytes are always the current page.
 */
UT_TEST(test_s08_copy_writes_or_carries_the_first_record)
{
	static const ForkNumber forks[] = { MAIN_FORKNUM, VISIBILITYMAP_FORKNUM };

	for (int fork = 0; fork < lengthof(forks); fork++)
		for (int dirty = 0; dirty < 2; dirty++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnSnapshot ignored;
			ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
			ClusterBufmgrGcsCopyRefusal refusal;
			PGIOAlignedBlock output;
			ClusterPageWalBindingV1 copied_wal;
			ClusterPageWalRefV1 first;
			XLogRecPtr copied_lsn = 0xdead;
			bool copied, written, carried;
			uint32 state;

			transition_fixture(&buf, &entry, &ignored, dirty);
			buf.tag.forkNum = forks[fork];
			transition_copy_active = true;
			cluster_shared_config = true;
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			pg_atomic_write_u32(&entry.flags, 0);
			transition_page_wal.record_start = 0x120;
			transition_first_binding = transition_page_wal;
			transition_first_binding.record_start = 0x100;
			transition_first_binding.record_end = 0x110;
			transition_first_state
				= dirty ? CLUSTER_PAGE_WAL_FIRST_PRESENT : CLUSTER_PAGE_WAL_FIRST_ABSENT;
			transition_flush_clears_first = true;
			memset(&first, 0xa5, sizeof(first));
			memset(output.data, 0x5a, BLCKSZ);
			copied = cluster_bufmgr_copy_block_for_gcs(buf.tag, &copied_lsn, output.data, &refusal,
													   &copied_wal, &first,
													   PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
			cluster_shared_config = false;
			ClusterPcmOwnArray = saved;
			state = pg_atomic_read_u32(&buf.state);
			written = transition_flush_count == 1 && (state & BM_DIRTY) == 0
					  && transition_first_state == CLUSTER_PAGE_WAL_FIRST_ABSENT;
			carried = first.source_flags != 0 && first.start == 0x100 && (state & BM_DIRTY) != 0
					  && transition_first_state == CLUSTER_PAGE_WAL_FIRST_PRESENT;
			UT_ASSERT(copied);
			UT_ASSERT_EQ(refusal, CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE);
			UT_ASSERT_EQ(memcmp(output.data, transition_page.data, BLCKSZ), 0);
			if (dirty) {
				UT_ASSERT(written != carried);
				if (written)
					UT_ASSERT_EQ(first.source_flags, 0);
			} else {
				UT_ASSERT(!written && !carried);
				UT_ASSERT_EQ(transition_flush_count, 0);
				UT_ASSERT_EQ(first.source_flags, 0);
			}
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_content_held && !transition_mapping_held);
			if (ut_current_failed)
				printf("# s08 copy fork %d dirty %d\n", (int)forks[fork], dirty);
		}
}

/* Exact native bindings, unlike the deliberately incomplete legacy fixture.
 * Only WAL I/O and the single descriptor are mocked; copy/qualification and
 * both conditional lock acquisitions are the production function. */
static void
s08_copy_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, ForkNumber forknum)
{
	ClusterPcmOwnSnapshot ignored;
	Page page = (Page)transition_page.data;
	ClusterPageWalBindingV1 *wal = &transition_page_wal;

	transition_fixture(buf, entry, &ignored, true);
	transition_copy_active = true;
	cluster_shared_config = true;
	transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
	buf->pcm_state = PCM_STATE_X;
	buf->buffer_type = BUF_TYPE_XCUR;
	buf->tag.forkNum = forknum;
	pg_atomic_write_u32(&entry->flags, 0);
	pg_atomic_fetch_or_u32(&buf->state, BM_PERMANENT);
	((PageHeader)page)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	((PageHeader)page)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)page)->pd_upper = ((PageHeader)page)->pd_special = BLCKSZ;
	UT_ASSERT(PageSetLSNOrigin(page, 0));
	wal->source.claim.identity.system_identifier = 17;
	wal->source.claim.identity.storage_uuid[0] = 4;
	wal->source.claim.identity.authority_uuid[0] = 10;
	wal->source.claim.identity.origin_thread_id = 1;
	wal->source.claim.identity.thread_claim_created_at = 99;
	wal->source.claim.identity.origin_owner_incarnation = 7;
	wal->source.claim.identity.root_lineage_seq = 1;
	wal->source.claim.database_incarnation = 3;
	wal->source.claim.max_config_generation = 4;
	wal->source.claim.claim_sha256[0] = 13;
	wal->source.timeline = 1;
	wal->identity.system_identifier = 17;
	wal->identity.storage_uuid[0] = 4;
	wal->identity.locator = BufTagGetRelFileLocator(&buf->tag);
	wal->identity.forknum = forknum;
	wal->identity.blockno = buf->tag.blockNum;
	wal->version.segment_incarnation[0] = 6;
	wal->version.mutation_token = ((PageHeader)page)->pd_block_scn;
	wal->record_start = PageGetLSN(page) - 64;
	wal->record_end = PageGetLSN(page);
	wal->record_crc = 31;
	transition_first_binding = *wal;
	transition_first_binding.record_start = 0x100;
	transition_first_binding.record_end = 0x110;
	transition_first_binding.version.mutation_token--;
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
	transition_flush_clears_first = true;
}

UT_TEST(test_s08_qualified_dirty_copy_keeps_first_and_checkpoint_obligation)
{
	for (int fork = 0; fork < 2; fork++)
		for (int variant = 0; variant < 3; variant++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
			PGIOAlignedBlock output;
			ClusterPageWalBindingV1 wal;
			ClusterPageWalRefV1 first;
			ClusterBufmgrGcsCopyRefusal refusal;
			XLogRecPtr lsn = 0;
			uint32 before;

			s08_copy_fixture(&buf, &entry, fork ? VISIBILITYMAP_FORKNUM : MAIN_FORKNUM);
			if (variant == 1) {
				/* A retained first may be from a different source. Its larger
				 * numeric LSN is never compared with this source's latest. */
				transition_first_binding.source.claim.identity.origin_thread_id = 2;
				transition_first_binding.source.claim.identity.origin_node_id = 1;
				transition_first_binding.version.mutation_token = scn_encode(1, 122);
				transition_first_binding.record_start = 0x90000;
				transition_first_binding.record_end = 0x90010;
				transition_first_binding.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			} else if (variant == 2) {
				/* Forward a received image without inventing a local first. */
				transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
				transition_page_wal.source.claim.identity.origin_thread_id = 2;
				transition_page_wal.source.claim.identity.origin_node_id = 1;
				transition_page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
				UT_ASSERT(PageSetLSNOrigin(transition_page.data, 1));
			}
			before = pg_atomic_read_u32(&buf.state);
			UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, &refusal, &wal,
														&first,
														PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
			UT_ASSERT_EQ(refusal, CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE);
			UT_ASSERT_EQ(transition_flush_count, 0);
			UT_ASSERT_EQ(transition_content_mode, LW_EXCLUSIVE);
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
			UT_ASSERT_EQ(transition_first_state, variant == 2 ? CLUSTER_PAGE_WAL_FIRST_ABSENT
															  : CLUSTER_PAGE_WAL_FIRST_PRESENT);
			UT_ASSERT_EQ(first.start, variant == 2 ? 0 : transition_first_binding.record_start);
			UT_ASSERT_EQ(transition_wal_calls, 2 - variant);
			UT_ASSERT(cluster_page_wal_binding_matches_v1(&wal, BufTagGetRelFileLocator(&buf.tag),
														  buf.tag.forkNum, buf.tag.blockNum,
														  output.data));
			UT_ASSERT_EQ(memcmp(output.data, transition_page.data, BLCKSZ), 0);
			UT_ASSERT_EQ(lsn, PageGetLSN(output.data));
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_content_held && !transition_mapping_held);
			ClusterPcmOwnArray = saved;
			cluster_shared_config = false;
			if (ut_current_failed)
				printf("# qualified fork %d variant %d\n", fork, variant);
		}
}

/* Without retained WAL proof the revoke must complete DATA writeback. */
UT_TEST(test_s08_qualified_vm_copy_cannot_drop_dirty_source)
{
	const uint32 dirty[] = { BM_DIRTY, BM_JUST_DIRTIED, BM_CHECKPOINT_NEEDED,
							 BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED };
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int i = 0; i < lengthof(dirty); i++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot revoking, finished;
		ClusterPageWalBindingV1 wal;
		ClusterPageWalRefV1 first;
		PGIOAlignedBlock output;
		XLogRecPtr lsn;
		uint32 before;

		s08_copy_fixture(&buf, &entry, VISIBILITYMAP_FORKNUM);
		UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL, &wal, &first,
													PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
		UT_ASSERT_EQ(transition_flush_count, 0);
		UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_PRESENT);
		pg_atomic_fetch_and_u32(&buf.state, ~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
		pg_atomic_fetch_or_u32(&buf.state, dirty[i]);
		pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
		before = transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, before);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, lsn, &finished,
																 NULL, NULL),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(finished.generation, revoking.generation + 1);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_VALID | BM_TAG_VALID),
					 BM_VALID | BM_TAG_VALID);
		UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_ABSENT);
		UT_ASSERT_EQ(memcmp(output.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT_EQ(transition_flush_count, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		if (ut_current_failed)
			printf("# dirty VM finish variant %d\n", i);
	}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_pinned_dirty_vm_retains_mapping_through_writeback_or_wal_handoff)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (unsigned qualified = 0; qualified < 2; qualified++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot revoking, finished;
		ClusterPcmOwnFinishRefusal refusal;
		ResourceXSourceWalRetainedV1 proof = { 0 };
		ClusterPageWalRefV1 first;
		PGIOAlignedBlock copy;
		XLogRecPtr lsn;
		uint32 before;
		s08_copy_fixture(&buf, &entry, VISIBILITYMAP_FORKNUM);
		UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, copy.data, NULL, &proof.latest,
													&first, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
		UT_ASSERT(cluster_page_wal_ref_read_v1(&first, BufTagGetRelFileLocator(&buf.tag),
											   buf.tag.forkNum, buf.tag.blockNum, &proof.first));
		/* The PENDING move/source certification is exercised by pcm_lock;
		 * this fixture supplies its exact resulting observation. */
		proof.first.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
		transition_pending_first = qualified;
		proof.source_generation = cluster_pcm_own_gen_get(0);
		proof.page_checksum = cluster_gcs_block_compute_checksum(copy.data);
		pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		transition_base_pins = transition_pin_count = 1;
		before = transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, before);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
						 &buf, &revoking, lsn, &finished, &refusal, qualified ? &proof : NULL),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(finished.generation, revoking.generation + 1);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_ABSENT);
		UT_ASSERT_EQ(transition_first_handovers, qualified ? 1 : 0);
		UT_ASSERT_EQ(transition_flush_count, qualified ? 0 : 1);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
		UT_ASSERT_EQ(transition_pin_count, 1);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		transition_unpin(&buf);
	}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_finish_uses_pending_first_before_releasing_dirty_source)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = 0; fork < 2; fork++)
		for (int variant = 0; variant < 3; variant++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnSnapshot revoking, finished;
			ResourceXSourceWalRetainedV1 proof = { 0 };
			ClusterPageWalRefV1 first;
			PGIOAlignedBlock output;
			XLogRecPtr lsn;
			uint32 state;

			s08_copy_fixture(&buf, &entry, fork ? VISIBILITYMAP_FORKNUM : MAIN_FORKNUM);
			if (variant == 1) {
				transition_first_binding.source.claim.identity.origin_thread_id = 2;
				transition_first_binding.source.claim.identity.origin_node_id = 1;
				transition_first_binding.version.mutation_token = scn_encode(1, 122);
			} else if (variant == 2) {
				transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
				transition_page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			}
			UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL,
														&proof.latest, &first,
														PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
			/* The real PENDING move is separately covered in pcm_lock tests. */
			if (variant != 2) {
				proof.first = transition_first_binding;
				proof.first.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
				transition_pending_first = true;
			}
			proof.page_checksum = cluster_gcs_block_compute_checksum(output.data);
			proof.source_generation = cluster_pcm_own_gen_get(0);
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			state = transition_lock_header(&buf);
			cluster_pcm_own_snapshot_locked(&buf, &revoking);
			UnlockBufHdr(&buf, state);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, lsn,
																	 &finished, NULL, &proof),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(transition_flush_count, 0);
			UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_ABSENT);
			UT_ASSERT_EQ(transition_first_handovers, variant == 2 ? 0 : 1);
			UT_ASSERT_EQ(finished.pcm_state, PCM_STATE_N);
			UT_ASSERT_EQ(finished.generation, proof.source_generation + 1);
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state)
							 & (BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED),
						 0);
			UT_ASSERT_EQ(memcmp(transition_page.data, output.data, BLCKSZ), 0);
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
			if (ut_current_failed)
				printf("# source finish fork %d variant %d\n", fork, variant);
		}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_finish_rejects_stale_retention_and_keeps_error_ownership)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = 0; fork < 2; fork++)
		for (int variant = 0; variant < 11; variant++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnSnapshot revoking, finished;
			ClusterPcmOwnFinishRefusal refusal;
			ResourceXSourceWalRetainedV1 proof = { 0 };
			ClusterPageWalRefV1 first;
			PGIOAlignedBlock output;
			XLogRecPtr lsn;
			uint32 before;
			ClusterPcmOwnResult expected;

			s08_copy_fixture(&buf, &entry, fork ? VISIBILITYMAP_FORKNUM : MAIN_FORKNUM);
			UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL,
														&proof.latest, &first,
														PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
			proof.first = transition_first_binding;
			proof.first.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			proof.page_checksum = cluster_gcs_block_compute_checksum(output.data);
			proof.source_generation = cluster_pcm_own_gen_get(0);
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			before = transition_lock_header(&buf);
			cluster_pcm_own_snapshot_locked(&buf, &revoking);
			UnlockBufHdr(&buf, before);
			switch (variant) {
			case 0:
				proof.source_generation++;
				break;
			case 1:
				proof.latest.version.mutation_token++;
				break;
			case 2:
				proof.page_checksum++;
				break;
			case 3:
				proof.first.record_start++;
				break;
			case 4:
				transition_capabilities = 0;
				transition_copy_active = false;
				break;
			case 5:
				transition_first_state = CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED;
				break;
			case 6:
				pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
				transition_real_flush = true;
				transition_page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
				break;
			case 7:
				pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
				break;
			case 8:
				transition_content_busy = true;
				break;
			case 9:
				PageSetLSNPreserveOrigin(transition_page.data, lsn + 8);
				break;
			case 10:
				proof.first.flags = 0;
				break;
			}
			before = pg_atomic_read_u32(&buf.state);
			expected = CLUSTER_PCM_OWN_OK;
			if (variant == 6)
				expected = CLUSTER_PCM_OWN_OK;
			if (variant == 7)
				expected = CLUSTER_PCM_OWN_BUSY;
			if (variant == 8)
				expected = CLUSTER_PCM_OWN_BUSY;
			if (variant == 9)
				expected = CLUSTER_PCM_OWN_STALE;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, lsn,
																	 &finished, &refusal, &proof),
						 expected);
			UT_ASSERT_EQ(transition_first_handovers, 0);
			UT_ASSERT_EQ(transition_flush_count, expected == CLUSTER_PCM_OWN_OK ? 1 : 0);
			if (expected != CLUSTER_PCM_OWN_OK) {
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
				UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), revoking.generation);
				UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
				UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
			}
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
			if (ut_current_failed)
				printf("# finish refusal fork %d variant %d\n", fork, variant);
		}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_source_consumer_moves_pin_only_after_pending_wal_finish)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnHeldXRevoke held = { 0 };
	ResourceXSourceWalRetainedV1 proof = { 0 };
	ClusterPageWalRefV1 first;
	PGIOAlignedBlock output;
	XLogRecPtr lsn;
	uint32 state;

	s08_copy_fixture(&buf, &entry, MAIN_FORKNUM);
	UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL, &proof.latest,
												&first, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
	proof.first = transition_first_binding;
	proof.first.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	proof.page_checksum = cluster_gcs_block_compute_checksum(output.data);
	proof.source_generation = cluster_pcm_own_gen_get(0);
	transition_pending_first = true;
	transition_pending_proof = &proof;
	pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
	state = transition_lock_header(&buf);
	cluster_pcm_own_snapshot_locked(&buf, &held.revoking);
	UnlockBufHdr(&buf, state);
	held.buffer_id = 0;
	held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
	transition_base_pins = transition_pin_count = 1;
	pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
	source_finish_fuses = source_finish_owner_releases = source_finish_publishes = 0;
	UT_ASSERT_EQ(source_finish_consume(&held, true), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	UT_ASSERT_EQ(source_finish_owner_releases, 1);
	UT_ASSERT_EQ(source_finish_publishes, 1);
	UT_ASSERT_EQ(transition_flush_count, 0);
	UT_ASSERT_EQ(transition_first_handovers, 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	transition_pending_proof = NULL;
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_received_current_carries_dirty_responsibility_without_own_first)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = 0; fork < 2; fork++)
		for (int variant = 0; variant < 12; variant++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ResourceXAcquisitionRef ref = { 0 };
			ResourceXCurrentImage image = { 0 };
			bool remote_image = variant != 9 && variant != 11;
			ResourceXBufferInstallProof installed;
			ResourceXBufferActivationProof activated;
			PGIOAlignedBlock carrier;
			uint32 before;

			s08_copy_fixture(&buf, &entry, fork ? VISIBILITYMAP_FORKNUM : MAIN_FORKNUM);
			memcpy(carrier.data, transition_page.data, BLCKSZ);
			image.page_wal = transition_page_wal;
			image.page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			image.page_bytes = carrier.data;
			image.image_length = BLCKSZ;
			image.page_lsn = PageGetLSN(carrier.data);
			image.page_scn = ((PageHeader)carrier.data)->pd_block_scn;
			image.page_checksum = cluster_gcs_block_compute_checksum(carrier.data);
			/* This is the receiver after GRANT, before T2: no own WAL. */
			transition_copy_active = false;
			memset(&transition_page_wal, 0, sizeof(transition_page_wal));
			transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
			pg_atomic_write_u64(&entry.generation, 1);
			pg_atomic_write_u64(&entry.reservation_token, 1);
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
			pg_atomic_fetch_and_u32(&buf.state,
									~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED));
			ref.assertion.resource = buf.tag;
			ref.assertion.requester_node = 3;
			ref.formation = 2;
			ref.acquisition_generation = 1;
			if (variant == 1)
				transition_capabilities = 0;
			if (variant == 2)
				memset(&image.page_wal, 0, sizeof(image.page_wal));
			if (variant == 3)
				image.page_checksum++;
			if (variant == 4)
				transition_wal_prepare_ok = false;
			if (variant == 9 || variant == 10)
				image.page_wal.flags = 0;
			before = pg_atomic_read_u32(&buf.state);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_activate_x_by_tag(&ref, &image, &installed),
						 variant == 3 || variant == 4 ? RESOURCE_X_BUFFER_CORRUPT
													  : RESOURCE_X_BUFFER_T2_INSTALLED);
			/* T2 bytes are fenced: checkpoint/replacement must see clean. */
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
			UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_ABSENT);
			UT_ASSERT_EQ(transition_first_handovers + transition_first_clears, 0);
			if (variant == 0) {
				volatile bool caught = false;
				UT_ASSERT(cluster_page_wal_same_mutation_v1(&image.page_wal, &transition_page_wal));
				/* Exercise the actual flush fence and StartBufferIO, not a
				 * mock acceptance of a dirty fenced image. */
				transition_pin_count = 1;
				transition_content_held = true;
				pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
				PG_TRY();
				{
					transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
				}
				PG_CATCH();
				{
					caught = true;
				}
				PG_END_TRY();
				transition_content_held = false;
				transition_pin_count = 0;
				pg_atomic_fetch_sub_u32(&buf.state, BUF_REFCOUNT_ONE);
				UT_ASSERT(!caught);
				UT_ASSERT_EQ(transition_flush_count + transition_owned_io, 0);
				/* A delayed or failed apply/T3 retains only the source's
				 * existing obligation; it cannot poison receiver checkpoints. */
				transition_content_busy = true;
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_BUSY);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
				transition_content_busy = false;
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_activate_x_by_tag(&ref, &image, &installed),
							 RESOURCE_X_BUFFER_ALREADY_INSTALLED);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_T2_INSTALLED);
				UT_ASSERT_EQ(activated.writer_activation_token, 0);
				UT_ASSERT_EQ(activated.resource_x_activation_generation, 0);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before | BM_DIRTY | BM_JUST_DIRTIED);
				/* Duplicate T3 after a completed write must not re-dirty. */
				pg_atomic_write_u32(&buf.state, before);
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_STALE);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
				UT_ASSERT_EQ(transition_wal_publishes, 1);
			} else if (variant == 1 || !remote_image) {
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_T2_INSTALLED);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
			} else if (variant == 2) {
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_T2_INSTALLED);
				UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 0);
				UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_generation_get(0), 0);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
			} else if (variant >= 5) {
				/* A failed snapshot must not erase the original T2 promise. */
				if (variant == 5)
					memset(&transition_page_wal, 0, sizeof(transition_page_wal));
				if (variant == 6)
					transition_page_wal.source.claim.claim_sha256[1]++;
				if (variant == 7)
					transition_page_wal.flags = 0;
				if (variant == 8)
					memset(&image.page_wal, 0, sizeof(image.page_wal));
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
								 &ref, &image.page_wal, remote_image, &activated),
							 RESOURCE_X_BUFFER_CORRUPT);
				UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 1);
				UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_generation_get(0), 1);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
			}
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
			if (ut_current_failed)
				printf("# received fork %d variant %d\n", fork, variant);
		}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_unqualified_copy_keeps_the_data_guard)
{
	for (int variant = 0; variant < 16; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		PGIOAlignedBlock output;
		ClusterPageWalBindingV1 wal;
		ClusterPageWalRefV1 first;
		XLogRecPtr lsn = 0;

		s08_copy_fixture(&buf, &entry, MAIN_FORKNUM);
		switch (variant) {
		case 0:
			transition_capabilities = 0;
			break;
		case 1:
			cluster_shared_config = false;
			break;
		case 2:
			buf.pcm_state = PCM_STATE_S;
			buf.buffer_type = BUF_TYPE_SCUR;
			break;
		case 3:
			pg_atomic_fetch_and_u32(&buf.state, ~BM_PERMANENT);
			break;
		case 4:
			buf.tag.forkNum = SPACE_FORKNUM;
			break;
		case 5:
			buf.tag.spcOid = UNDOTABLESPACE_OID;
			break;
		case 6:
			((PageHeader)transition_page.data)->pd_flags |= PD_UNDO_SEG_HEADER;
			break;
		case 7:
			transition_first_state = CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED;
			break;
		case 8:
			transition_page_wal.record_start = 0;
			break;
		case 9:
			transition_page_wal.version.mutation_token++;
			break;
		case 10:
			transition_first_binding.version.segment_incarnation[0]++;
			break;
		case 11:
			break; /* no latest output */
		case 12:
			break; /* no first output */
		case 13:
			/* Raw integer order would accept this future first from node 0. */
			transition_page_wal.source.claim.identity.origin_thread_id = 2;
			transition_page_wal.source.claim.identity.origin_node_id = 1;
			transition_page_wal.version.mutation_token = scn_encode(1, 123);
			((PageHeader)transition_page.data)->pd_block_scn = scn_encode(1, 123);
			UT_ASSERT(PageSetLSNOrigin(transition_page.data, 1));
			transition_first_binding.version.mutation_token = scn_encode(0, 124);
			break;
		case 15:
			break; /* peer lacks the complete PI consumer */
		case 14:
			/* A missing own first is not a received image certificate. */
			transition_first_state = CLUSTER_PAGE_WAL_FIRST_ABSENT;
			break;
		}
		(void)cluster_bufmgr_copy_block_for_gcs(
			buf.tag, &lsn, output.data, NULL, variant == 11 ? NULL : &wal,
			variant == 12 ? NULL : &first, variant == 15 ? 0 : PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
		UT_ASSERT_EQ(transition_flush_count, 1);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & BM_DIRTY, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		ClusterPcmOwnArray = saved;
		cluster_shared_config = false;
		if (ut_current_failed)
			printf("# guarded copy variant %d\n", variant);
	}
}

UT_TEST(test_s08_first_drift_refuses_before_copy_or_data_write)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	PGIOAlignedBlock output, sentinel;
	ClusterPageWalBindingV1 wal;
	ClusterPageWalRefV1 first;
	XLogRecPtr lsn = 0;
	uint32 before;

	s08_copy_fixture(&buf, &entry, MAIN_FORKNUM);
	transition_first_drifts = true;
	transition_flush_clears_first = false;
	before = pg_atomic_read_u32(&buf.state);
	memset(output.data, 0xa5, BLCKSZ);
	sentinel = output;
	UT_ASSERT(!cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL, &wal, &first,
												 PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
	UT_ASSERT_EQ(transition_flush_count, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
	UT_ASSERT_EQ(memcmp(output.data, sentinel.data, BLCKSZ), 0);
	UT_ASSERT_EQ(first.source_flags, 0);
	UT_ASSERT_EQ(wal.record_start, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_qualified_copy_refusal_keeps_obligation_and_releases_locks)
{
	for (int variant = 0; variant < 8; variant++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		PGIOAlignedBlock output;
		ClusterPageWalBindingV1 wal;
		ClusterPageWalRefV1 first;
		XLogRecPtr lsn = 0;
		volatile bool copied = false, threw = false;
		uint32 before;

		s08_copy_fixture(&buf, &entry, MAIN_FORKNUM);
		switch (variant) {
		case 0:
			transition_wal_source_changes = 4;
			break;
		case 1:
			transition_wal_certify_ok = false;
			break;
		case 2:
			transition_wal_error = true;
			break;
		case 3:
			transition_content_busy = true;
			break;
		case 4:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			break;
		case 5:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
			break;
		case 6:
			transition_first_retain_ok = false;
			break;
		case 7:
			transition_snapshot_error = true;
			break;
		}
		before = pg_atomic_read_u32(&buf.state);
		PG_TRY();
		{
			copied = cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL, &wal,
													   &first, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(threw, variant == 2 || variant == 7);
		UT_ASSERT(!copied);
		UT_ASSERT_EQ(transition_flush_count, 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), before);
		UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_PRESENT);
		UT_ASSERT_EQ(first.source_flags, 0);
		UT_ASSERT_EQ(wal.record_start, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_active);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_io_active);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_error_context_pushed);
		ClusterPcmOwnArray = saved;
		cluster_shared_config = false;
		if (ut_current_failed)
			printf("# refused dirty copy variant %d\n", variant);
	}
}

UT_TEST(test_real_gcs_exact_source_recheck_and_error_cleanup)
{
	for (int scenario = 0; scenario < 5; scenario++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot ignored;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		ClusterBufmgrGcsCopyRefusal refusal;
		PGIOAlignedBlock output;
		ClusterPageWalBindingV1 copied_wal;
		XLogRecPtr copied_lsn = 0xdead;
		volatile bool copied = false, threw = false;
		transition_fixture(&buf, &entry, &ignored, true);
		transition_copy_active = true;
		cluster_shared_config = true;
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		pg_atomic_write_u32(&entry.flags, 0);
		transition_page_wal.record_start = 0x120;
		transition_wal_source_changes = scenario == 0 ? 2 : scenario == 1 ? 1 : 0;
		transition_wal_certify_ok = scenario != 2;
		transition_wal_error = scenario == 3;
		transition_flush_error = scenario == 4;
		memset(output.data, 0xa5, BLCKSZ);
		memset(&copied_wal, 0xa5, sizeof(copied_wal));
		PG_TRY();
		{
			copied = cluster_bufmgr_copy_block_for_gcs(buf.tag, &copied_lsn, output.data, &refusal,
													   &copied_wal, NULL,
													   PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
		UT_ASSERT_EQ(copied, scenario == 1);
		UT_ASSERT_EQ(threw, scenario >= 3);
		UT_ASSERT_EQ(copied_wal.flags, scenario == 1 ? CLUSTER_PAGE_WAL_NATIVE_FLUSHED : 0);
		UT_ASSERT_EQ(copied_wal.record_start, scenario == 1 ? 0x120 : 0);
		UT_ASSERT_EQ(copied_lsn, scenario == 1 ? 0x12340 : 0xdead);
		UT_ASSERT_EQ(PageGetLSN(transition_page.data), 0x12340);
		UT_ASSERT_EQ(transition_page_wal.flags, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(transition_io_aborts, scenario == 4 ? 1 : 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_active);
		if (scenario == 0)
			UT_ASSERT_EQ(refusal, CLUSTER_BUFMGR_GCS_COPY_REFUSAL_WAL_RECHECK_CHANGED);
	}
}

UT_TEST(test_space_s_source_distinguishes_empty_and_partial_wal)
{
	for (int fault = 0; fault < 2; fault++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry, *saved = ClusterPcmOwnArray;
		ClusterPcmOwnSnapshot before, revoking;
		ClusterPcmOwnSourcePrepareRefusal refusal;
		PGAlignedBlock page;
		ClusterPageWalBindingV1 wal;
		XLogRecPtr lsn;
		SCN scn;
		ClusterPcmOwnResult result;

		transition_fixture(&buf, &entry, &before, false);
		buf.tag.forkNum = SPACE_FORKNUM;
		buf.tag.blockNum = 1;
		pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT);
		pg_atomic_write_u32(&entry.flags, 0);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		transition_s_prepare = transition_copy_active = cluster_shared_config = true;
		if (fault == 1)
			transition_page_wal.record_crc = 1;
		result = cluster_bufmgr_pcm_own_prepare_s_source_image(
			&buf, &before, 0, &revoking, page.data, &lsn, &scn, &refusal, &wal, NULL);
		UT_ASSERT_EQ(result, fault ? CLUSTER_PCM_OWN_CORRUPT : CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_flush_count, 0);
		if (result == CLUSTER_PCM_OWN_OK)
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&buf, &revoking),
						 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		cluster_shared_config = transition_s_prepare = transition_copy_active = false;
		ClusterPcmOwnArray = saved;
	}
}
UT_TEST(test_real_s_source_owns_wal_certification_cleanup)
{
	for (int scenario = 0; scenario < 3; scenario++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot before, revoking;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		ClusterPcmOwnSourcePrepareRefusal refusal;
		PGIOAlignedBlock output;
		ClusterPageWalBindingV1 copied_wal;
		XLogRecPtr copied_lsn;
		uint64 copied_token;
		volatile ClusterPcmOwnResult result = CLUSTER_PCM_OWN_INVALID;
		volatile bool threw = false;
		transition_fixture(&buf, &entry, &before, false);
		pg_atomic_write_u32(&entry.flags, 0);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		transition_s_prepare = transition_copy_active = cluster_shared_config = true;
		transition_page_wal.record_start = 0x120;
		transition_wal_certify_ok = scenario != 1;
		transition_wal_error = scenario == 2;
		PG_TRY();
		{
			result = cluster_bufmgr_pcm_own_prepare_s_source_image(
				&buf, &before, 0, &revoking, output.data, &copied_lsn, &copied_token, &refusal,
				&copied_wal, NULL);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		cluster_shared_config = false;
		UT_ASSERT_EQ(threw, scenario == 2);
		UT_ASSERT_EQ(result == CLUSTER_PCM_OWN_OK, scenario == 0);
		UT_ASSERT_EQ(copied_wal.flags, scenario == 0 ? CLUSTER_PAGE_WAL_NATIVE_FLUSHED : 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), scenario == 0 ? PCM_OWN_FLAG_REVOKING : 0);
		if (scenario == 0)
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&buf, &revoking),
						 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_real_gcs_wal_recheck_preserves_invalid_image_and_io_refusals)
{
	int scenario;

	for (scenario = 0; scenario < 4; scenario++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot ignored;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		ClusterBufmgrGcsCopyRefusal refusal = CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NONE;
		PGIOAlignedBlock output;
		BufferTag tag;
		XLogRecPtr copied_lsn = UINT64_C(0xdead);
		volatile bool threw = false;
		volatile bool copied = false;

		transition_fixture(&buf, &entry, &ignored, false);
		transition_copy_active = true;
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		pg_atomic_write_u32(&entry.flags, 0);
		tag = buf.tag;
		if (scenario == 0)
			tag.blockNum++;
		else if (scenario == 1)
			buf.pcm_state = PCM_STATE_N;
		else if (scenario == 2)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		else
			transition_wal_error = true;
		memset(output.data, 0xa5, BLCKSZ);
		PG_TRY();
		{
			copied
				= cluster_bufmgr_copy_block_for_gcs(tag, &copied_lsn, output.data, &refusal, NULL,
													NULL, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		ClusterPcmOwnArray = saved;
		UT_ASSERT(!copied);
		UT_ASSERT_EQ(threw, scenario == 3);
		UT_ASSERT_EQ(copied_lsn, UINT64_C(0xdead));
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		if (scenario != 3)
			UT_ASSERT_EQ(GcsBlockMasterDirectCopyRefusalStatus(refusal),
						 GCS_BLOCK_REPLY_DENIED_MASTER_NOT_HOLDER);
	}
	/* The separate exclusive-copy drift retains its hard classification. */
	UT_ASSERT_EQ(
		GcsBlockMasterDirectCopyRefusalStatus(CLUSTER_BUFMGR_GCS_COPY_REFUSAL_HC89_LSN_DRIFT),
		GCS_BLOCK_REPLY_DENIED_MASTER_NOT_HOLDER);
}

static void
delivery_route_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, ResourceXDecodedFrame *dispatch,
					   ForkNumber fork, bool direct, bool io)
{
	ClusterPcmOwnSnapshot ignored;

	transition_fixture(buf, entry, &ignored, false);
	buf->tag.forkNum = fork;
	buf->pcm_state = PCM_STATE_N;
	buf->buffer_type = BUF_TYPE_CURRENT;
	pg_atomic_write_u64(&entry->generation, 0);
	pg_atomic_write_u64(&entry->reservation_token, direct ? 1 : 0);
	pg_atomic_write_u32(&entry->flags, direct ? PCM_OWN_FLAG_GRANT_PENDING : 0);
	pg_atomic_write_u32(&buf->state,
						BM_TAG_VALID | (io ? BM_IO_IN_PROGRESS : BM_VALID) | BUF_REFCOUNT_ONE);
	memset(transition_page.data, 0, BLCKSZ);
	memset(dispatch, 0, sizeof(*dispatch));
	dispatch->kind = RESOURCE_X_WIRE_PREASSERT_BOOTSTRAP;
	dispatch->common.logical_assertion.resource = buf->tag;
	dispatch->common.logical_assertion.requester_node = 0;
	dispatch->common.resource_formation = 17;
	dispatch->common.master_session_incarnation = 31;
	dispatch->common.assertion_sequence = 41;
	dispatch->common.flags = RESOURCE_X_COMMON_FLAG_REMOTE_ADMISSION;
	memset(&route_target, 0, sizeof(route_target));
	route_direct_generation = 0;
	route_direct_token = direct ? 1 : 0;
	route_observations = route_binds = route_drift = 0;
}

UT_TEST(test_actual_delivery_arm_preserves_foreground_io_initializer)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ResourceXDecodedFrame dispatch;
	ClusterPcmOwnSnapshot actual;
	int buffer_id;

	for (int fork = MAIN_FORKNUM; fork <= INIT_FORKNUM; fork++) {
		for (int phase = 0; phase < 2; phase++) {
			delivery_route_fixture(&buf, &entry, &dispatch, (ForkNumber)fork, true, true);
			if (phase) {
				dispatch.kind = RESOURCE_X_WIRE_ASSERT_X;
				dispatch.common.flags = 0;
			}
			/* Same real descriptor; no fabricated positive buffer lookup. */
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot_by_tag(&buf.tag, &buffer_id, &actual),
						 CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_direct_init_snapshot_by_tag_exact(
							 &buf.tag, 0, 1, &buffer_id, &actual),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(route_binds, 0);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(0));
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state),
						 BM_TAG_VALID | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf.buf_id), PCM_OWN_FLAG_GRANT_PENDING);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(buf.buf_id), UINT64_C(1));
		}
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_ordinary_dispatch_binds_unformatted_vm_before_direct_init)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ResourceXDecodedFrame dispatch;

	for (int phase = 0; phase < 2; phase++) {
		uint64 token = 99;
		uint32 state;

		delivery_route_fixture(&buf, &entry, &dispatch, VISIBILITYMAP_FORKNUM, false, false);
		if (phase == 1) {
			dispatch.kind = RESOURCE_X_WIRE_ASSERT_X;
			dispatch.common.flags = 0;
		}
		UT_ASSERT(PageIsNew((Page)transition_page.data));
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(route_binds, 1);
		state = transition_lock_header(&buf);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), dispatch.common.assertion_sequence);
		UT_ASSERT_EQ(
			cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
			CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(token, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), 0);
		UnlockBufHdr(&buf, state);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_actual_delivery_arm_keeps_valid_target_and_existing_hold_guards)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ResourceXDecodedFrame dispatch;

	for (int fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		delivery_route_fixture(&buf, &entry, &dispatch, (ForkNumber)fork, fork != MAIN_FORKNUM,
							   false);
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(route_binds, 1);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(41));
		route_target.buffer_id_plus_one = (uint32)buf.buf_id + 1;
		route_target.generation = 0;
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(route_binds, 1);
		pg_atomic_write_u64(&entry.delivery_attempt, 42);
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch), RESOURCE_X_APPLY_STALE);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_actual_delivery_arm_rejects_unproved_initializer_without_mutation)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry, entry_before;
	ResourceXDecodedFrame dispatch;
	PGAlignedBlock bytes_before;
	uint32 state_before;

	for (int fault = 0; fault < 17; fault++) {
		delivery_route_fixture(&buf, &entry, &dispatch, MAIN_FORKNUM, true, true);
		switch (fault) {
		case 0:
			route_direct_token++;
			break;
		case 1:
			route_direct_generation++;
			break;
		case 2:
			dispatch.common.logical_assertion.resource.blockNum++;
			break;
		case 3:
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
			break;
		case 4:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			break;
		case 5:
			pg_atomic_fetch_sub_u32(&buf.state, BUF_REFCOUNT_ONE);
			break;
		case 6:
			((PageHeader)transition_page.data)->pd_upper = BLCKSZ;
			break;
		case 7:
			buf.buffer_type = BUF_TYPE_PI;
			break;
		case 8:
			pg_atomic_fetch_or_u32(&buf.state, BM_VALID);
			break;
		case 9:
			pg_atomic_write_u32(&entry.flags, 0);
			break;
		case 10:
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
			break;
		case 11:
			route_direct_token = 0;
			break; /* No actual bound claim. */
		default:
			route_drift = fault - 11;
			break;
		}
		memcpy(&entry_before, &entry, sizeof(entry));
		memcpy(bytes_before.data, transition_page.data, BLCKSZ);
		state_before = pg_atomic_read_u32(&buf.state);
		UT_ASSERT(gcs_block_resource_x_delivery_arm_exact(1, &dispatch)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(route_binds, 0);
		UT_ASSERT_EQ(memcmp(&entry, &entry_before, sizeof(entry)), 0);
		UT_ASSERT_EQ(memcmp(transition_page.data, bytes_before.data, BLCKSZ), 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state_before);
	}
	ClusterPcmOwnArray = saved;
}

/* A reader and a direct initializer share GRANT_PENDING's physical shape,
 * but only the latter can delegate its token to its own delivery round. */
static uint64
delivery_reader_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry, ResourceXDecodedFrame *dispatch,
						ClusterPcmOwnSnapshot *base, ForkNumber fork, bool assertion)
{
	uint64 token = 0;
	uint32 state;

	delivery_route_fixture(buf, entry, dispatch, fork, false, false);
	if (assertion) {
		dispatch->kind = RESOURCE_X_WIRE_ASSERT_X;
		dispatch->common.flags = 0;
	}
	pg_atomic_write_u64(&entry->generation, 6);
	pg_atomic_write_u64(&entry->reservation_token, 2);
	((PageHeader)transition_page.data)->pd_upper = BLCKSZ;
	state = transition_lock_header(buf);
	cluster_pcm_own_snapshot_locked(buf, base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf->buf_id, base->generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(buf, state);
	UT_ASSERT_EQ(token, UINT64_C(3));
	return token;
}

UT_TEST(test_delivery_dispatch_waits_for_ordinary_read_image_owner)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		for (int assertion = 0; assertion < 2; assertion++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry, before;
			ResourceXDecodedFrame dispatch;
			ClusterPcmOwnSnapshot base;
			PGAlignedBlock bytes;
			uint64 token, generation = 0;
			uint32 state;

			token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, (ForkNumber)fork,
											assertion != 0);
			memcpy(&before, &entry, sizeof(before));
			memcpy(bytes.data, transition_page.data, BLCKSZ);
			state = pg_atomic_read_u32(&buf.state);
			/* The real dispatch must defer before transport/target binding.
			 * It must not make the subsequent real reader commit return BUSY. */
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(route_binds, 0);
			UT_ASSERT_EQ(memcmp(&entry, &before, sizeof(entry)), 0);
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
			transition_content_held = true;
			UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_READ_IMAGE);
			UT_ASSERT_EQ(generation, UINT64_C(7));
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(route_binds, 0);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(0));
			UT_ASSERT_EQ(cluster_pcm_own_release_read_image_exact(&buf, &generation),
						 CLUSTER_PCM_OWN_OK);
			transition_content_held = false;
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
			UT_ASSERT_EQ(generation, UINT64_C(8));
			/* Re-enter the same staging function after the real read bracket
			 * releases. No new grant or artificial successful abort is seeded. */
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(route_binds, 1);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(41));
			UT_ASSERT_EQ(memcmp(transition_page.data, bytes.data, BLCKSZ), 0);
			UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
		}
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_assert_dispatch_reclaims_only_abandoned_read_image)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry, before;
		ResourceXDecodedFrame dispatch;
		ClusterPcmOwnSnapshot base;
		PGAlignedBlock bytes;
		uint64 token, generation = 0;
		uint32 state;

		token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, (ForkNumber)fork, true);
		transition_content_held = true;
		UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
					 CLUSTER_PCM_OWN_OK);
		memcpy(&before, &entry, sizeof(before));
		memcpy(bytes.data, transition_page.data, BLCKSZ);
		state = pg_atomic_read_u32(&buf.state);
		/* A live read bracket is not permission to retire or bind anything. */
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(memcmp(&entry, &before, sizeof(entry)), 0);
		UT_ASSERT_EQ(route_binds, 0);
		/* AbortTransactionBody uses LWLockReleaseAll, not the ordinary
		 * LockBuffer UNLOCK that clears READ_IMAGE before releasing content.
		 * No new SHARE waiter exists to reclaim this leftover marker. */
		transition_content_held = false;
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation + 1);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(buf.buf_id), token);
		UT_ASSERT_EQ(route_binds, 1);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(41));
		route_target.buffer_id_plus_one = (uint32)buf.buf_id + 1;
		route_target.generation = generation + 1;
		UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(route_binds, 1);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), generation + 1);
		UT_ASSERT_EQ(memcmp(transition_page.data, bytes.data, BLCKSZ), 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_abandoned_read_image_adapter_preserves_all_refusal_boundaries)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fault = 0; fault < 20; fault++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry, before;
		ResourceXDecodedFrame dispatch;
		ClusterPcmOwnSnapshot base, published, cleared, zero = { 0 };
		PGAlignedBlock bytes;
		ClusterPcmOwnResult expected = CLUSTER_PCM_OWN_STALE;
		uint64 token, generation = 0;
		uint32 state;
		int expected_id = 0;

		token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, MAIN_FORKNUM, true);
		transition_content_held = true;
		UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
					 CLUSTER_PCM_OWN_OK);
		transition_content_held = false;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &published), CLUSTER_PCM_OWN_OK);
		switch (fault) {
		case 0:
			transition_content_busy = true;
			expected = CLUSTER_PCM_OWN_BUSY;
			break;
		case 1:
			published.tag.blockNum++;
			break;
		case 2:
			expected_id++;
			break;
		case 3:
			published.generation++;
			break;
		case 4:
			published.reservation_token++;
			break;
		case 5:
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
			break;
		case 6:
			published.flags = PCM_OWN_FLAG_REVOKING;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 7:
			published.writer_activation_token = 1;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 8:
			published.resource_x_activation_generation = 1;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 9:
			pg_atomic_write_u64(&entry.delivery_attempt, 41);
			expected = CLUSTER_PCM_OWN_BUSY;
			break;
		case 10:
			published.semantic_buf_state |= BM_IO_ERROR;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 11:
			published.semantic_buf_state |= BM_IO_IN_PROGRESS;
			expected = CLUSTER_PCM_OWN_BUSY;
			break;
		case 12:
			published.generation = UINT64_MAX;
			expected = CLUSTER_PCM_OWN_EXHAUSTED;
			break;
		case 13:
			published.reservation_token = UINT64_MAX;
			expected = CLUSTER_PCM_OWN_EXHAUSTED;
			break;
		case 14:
			published.buffer_type = (uint8)BUF_TYPE_PI;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 15:
			published.generation = 0;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 16:
			published.reservation_token = 0;
			expected = CLUSTER_PCM_OWN_CORRUPT;
			break;
		case 17:
			ClusterPcmOwnArray = NULL;
			expected = CLUSTER_PCM_OWN_NOT_READY;
			break;
		case 18:
			read_reclaim_drift = 1;
			break;
		case 19:
			read_reclaim_drift = 2;
			break;
		}
		memcpy(&before, &entry, sizeof(before));
		memcpy(bytes.data, transition_page.data, BLCKSZ);
		state = pg_atomic_read_u32(&buf.state);
		memset(&cleared, 0xa5, sizeof(cleared));
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_reclaim_read_image_for_delivery_exact(
						 expected_id, &published, &cleared),
					 expected);
		ClusterPcmOwnArray = &entry;
		if (fault == 18)
			pg_atomic_fetch_add_u64(&before.generation, 1); /* Only the injected other owner. */
		if (fault == 19)
			state |= BM_IO_IN_PROGRESS;
		UT_ASSERT_EQ(memcmp(&entry, &before, sizeof(entry)), 0);
		UT_ASSERT_EQ(memcmp(&cleared, &zero, sizeof(zero)), 0);
		UT_ASSERT_EQ(memcmp(transition_page.data, bytes.data, BLCKSZ), 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		UT_ASSERT_EQ(route_binds, 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_abandoned_read_image_cleanup_balances_exception_and_does_not_grant)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ResourceXDecodedFrame dispatch;
	ClusterPcmOwnSnapshot base, published, cleared;
	PGAlignedBlock bytes;
	uint64 token, generation = 0;
	uint32 state;
	volatile bool caught = false;

	token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, MAIN_FORKNUM, true);
	transition_content_held = true;
	UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
				 CLUSTER_PCM_OWN_OK);
	transition_content_held = false;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &published), CLUSTER_PCM_OWN_OK);
	memcpy(bytes.data, transition_page.data, BLCKSZ);
	state = pg_atomic_read_u32(&buf.state);
	read_reclaim_error = true;
	PG_TRY();
	{
		(void)cluster_bufmgr_pcm_own_reclaim_read_image_for_delivery_exact(0, &published, &cleared);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_READ_IMAGE);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
	/* The marker may be reclaimed, but a real entry refusal still prevents
	 * dispatch. Its existing delivery hold must not be silently discarded. */
	route_bind_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), UINT64_C(0));
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_generation_get(0), UINT64_C(0));
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), UINT64_C(41));
	UT_ASSERT_EQ(memcmp(transition_page.data, bytes.data, BLCKSZ), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_native_last_pin_retires_only_quiescent_read_image)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	bool saved_enabled = cluster_enabled;
	bool saved_shared = cluster_shared_config;

	for (int scenario = 0; scenario < 21; scenario++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry, before;
		ResourceXDecodedFrame dispatch;
		ClusterPcmOwnSnapshot base;
		PGAlignedBlock bytes;
		uint64 token, generation;
		uint32 state;

		token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, MAIN_FORKNUM, true);
		transition_content_held = true;
		UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
					 CLUSTER_PCM_OWN_OK);
		/* Native abort first releases content locks, then releases the exact
		 * ResourceOwner pins. No future reader/delivery is needed to retire it. */
		transition_content_held = false;
		cluster_enabled = cluster_shared_config = true;
		abort_read_image_pin.refcount = scenario == 1 ? 2 : 1;
		abort_read_image_forgets = abort_read_image_freed = abort_read_image_signals = 0;
		state = (pg_atomic_read_u32(&buf.state) & ~BUF_REFCOUNT_MASK) | BUF_REFCOUNT_ONE;
		if (scenario == 2)
			state += BUF_REFCOUNT_ONE;
		else if (scenario == 3)
			state |= BM_IO_IN_PROGRESS;
		else if (scenario == 4)
			state |= BM_IO_ERROR;
		else if (scenario == 5)
			state |= BM_DIRTY;
		else if (scenario == 6)
			state |= BM_PIN_COUNT_WAITER;
		else if (scenario == 7)
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
		else if (scenario == 8)
			pg_atomic_write_u64(&entry.writer_activation_token, 11);
		else if (scenario == 9)
			pg_atomic_write_u64(&entry.resource_x_activation_generation, 12);
		else if (scenario == 10)
			pg_atomic_write_u64(&entry.delivery_attempt, 13);
		else if (scenario == 11)
			transition_content_busy = true;
		else if (scenario == 12)
			cluster_enabled = false;
		else if (scenario == 13)
			cluster_shared_config = false;
		else if (scenario == 14)
			buf.buffer_type = BUF_TYPE_PI;
		else if (scenario == 15)
			state &= ~BM_VALID;
		else if (scenario >= 16 && scenario <= 19)
			read_reclaim_drift = scenario - 15;
		else if (scenario == 20)
			CritSectionCount = 1;
		pg_atomic_write_u32(&buf.state, state);
		memcpy(&before, &entry, sizeof(before));
		memcpy(bytes.data, transition_page.data, BLCKSZ);
		abort_read_image_unpin(&buf);
		UT_ASSERT_EQ(abort_read_image_forgets, 1);
		UT_ASSERT_EQ(abort_read_image_pin.refcount, scenario == 1 ? 1 : 0);
		UT_ASSERT_EQ(abort_read_image_freed, scenario == 1 ? 0 : 1);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)),
					 scenario == 1 || scenario == 2 ? 1 : 0);
		if (scenario == 0) {
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation + 1);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
		} else {
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_READ_IMAGE);
			/* These changes belong to the injected intervening actor; the
			 * returning pin may not consume its successor identity. */
			if (scenario == 16)
				pg_atomic_fetch_add_u64(&before.generation, 1);
			else if (scenario == 18)
				pg_atomic_fetch_add_u64(&before.reservation_token, 1);
			UT_ASSERT_EQ(memcmp(&entry, &before, sizeof(entry)), 0);
		}
		UT_ASSERT_EQ(memcmp(transition_page.data, bytes.data, BLCKSZ), 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		CritSectionCount = 0;
	}
	cluster_enabled = saved_enabled;
	cluster_shared_config = saved_shared;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_last_pin_lock_error_preserves_original_pin_owner)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	bool saved_shared = cluster_shared_config;
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ResourceXDecodedFrame dispatch;
	ClusterPcmOwnSnapshot base;
	uint64 token, generation;
	volatile bool caught = false;
	uint32 state;

	token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, MAIN_FORKNUM, true);
	transition_content_held = true;
	UT_ASSERT_EQ(cluster_pcm_own_publish_read_image_exact(&buf, &base, token, &generation),
				 CLUSTER_PCM_OWN_OK);
	transition_content_held = false;
	cluster_shared_config = true;
	abort_read_image_pin.refcount = 1;
	abort_read_image_forgets = abort_read_image_freed = 0;
	state = (pg_atomic_read_u32(&buf.state) & ~BUF_REFCOUNT_MASK) | BUF_REFCOUNT_ONE;
	pg_atomic_write_u32(&buf.state, state);
	read_unpin_lock_error = true;
	PG_TRY();
	{
		abort_read_image_unpin(&buf);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(abort_read_image_forgets, 0);
	UT_ASSERT_EQ(abort_read_image_freed, 0);
	UT_ASSERT_EQ(abort_read_image_pin.refcount, 1);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_READ_IMAGE);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	/* Once the injected lock limit is gone, original cleanup can retry the
	 * same remembered pin and complete exactly once. */
	if (abort_read_image_pin.refcount == 1) {
		abort_read_image_unpin(&buf);
		UT_ASSERT_EQ(abort_read_image_forgets, 1);
		UT_ASSERT_EQ(abort_read_image_freed, 1);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
	}
	cluster_shared_config = saved_shared;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_delivery_dispatch_preserves_ordinary_read_abort_then_arms)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		for (int assertion = 0; assertion < 2; assertion++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry, before;
			ResourceXDecodedFrame dispatch;
			ClusterPcmOwnSnapshot base;
			uint64 token;

			token = delivery_reader_fixture(&buf, &entry, &dispatch, &base, (ForkNumber)fork,
											assertion != 0);
			memcpy(&before, &entry, sizeof(before));
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(route_binds, 0);
			UT_ASSERT_EQ(memcmp(&entry, &before, sizeof(entry)), 0);
			UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&buf, &base, token),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf.buf_id), 0);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(buf.buf_id), base.generation);
			UT_ASSERT_EQ(gcs_block_resource_x_delivery_arm_exact(1, &dispatch),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(route_binds, 1);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(buf.buf_id), UINT64_C(41));
		}
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_known_new_sidecar_rejects_installed_remote_image)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot ignored;
	ResourceXAcquisitionRef ref;
	ResourceXBufferInstallProof installed;
	ResourceXBufferActivationProof activated;
	int initialized, pinned;

	for (pinned = 0; pinned < 2; pinned++)
		for (initialized = 0; initialized < 2; initialized++) {
			transition_fixture(&buf, &entry, &ignored, false);
			buf.tag.forkNum = VISIBILITYMAP_FORKNUM;
			if (pinned)
				pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
			buf.pcm_state = (uint8)PCM_STATE_X;
			buf.buffer_type = (uint8)BUF_TYPE_XCUR;
			pg_atomic_write_u64(&entry.generation, 1);
			pg_atomic_write_u64(&entry.reservation_token, 1);
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
			pg_atomic_write_u32(&entry.flags, 0);
			memset(transition_page.data, 0, BLCKSZ);
			if (initialized) {
				((PageHeader)transition_page.data)->pd_lower = SizeOfPageHeaderData;
				((PageHeader)transition_page.data)->pd_upper = BLCKSZ;
				((PageHeader)transition_page.data)->pd_special = BLCKSZ;
			}
			memset(&ref, 0, sizeof(ref));
			ref.assertion.resource = buf.tag;
			ref.assertion.requester_node = 3;
			ref.formation = 2;
			ref.acquisition_generation = 1;
			UT_ASSERT_EQ(PageIsNew((Page)transition_page.data), !initialized);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_direct_init_sidecar_by_tag_exact(&ref, 1, 1, false,
																				 &installed, NULL),
						 initialized || !pinned ? RESOURCE_X_BUFFER_STALE
												: RESOURCE_X_BUFFER_T2_INSTALLED);
			if (initialized || !pinned) {
				/* A remote carrier has replaced the known-new image.  This
			 * narrow helper must not turn that into known-new authority. */
				UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_generation_get(0), 0);
				UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 1);
				UT_ASSERT_EQ(installed.ownership_generation, 0);
			} else {
				UT_ASSERT_EQ(installed.ownership_generation, 1);
				UT_ASSERT_EQ(installed.resource_x_activation_generation, 1);
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_direct_init_sidecar_by_tag_exact(
								 &ref, 1, 1, true, NULL, &activated),
							 RESOURCE_X_BUFFER_T2_INSTALLED);
				UT_ASSERT_EQ(activated.writer_activation_token, 0);
			}
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
		}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_remote_image_t2_t3_use_image_proof_not_page_is_new)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot ignored;
	ResourceXAcquisitionRef ref;
	ResourceXCurrentImage image;
	ResourceXBufferInstallProof installed;
	ResourceXBufferActivationProof activated;
	PGAlignedBlock carrier;
	PGAlignedBlock before;
	int scenario;
	const ResourceXBufferActivationResult expected[]
		= { RESOURCE_X_BUFFER_T2_INSTALLED, RESOURCE_X_BUFFER_CORRUPT, RESOURCE_X_BUFFER_CORRUPT,
			RESOURCE_X_BUFFER_CORRUPT,		RESOURCE_X_BUFFER_ABSENT,  RESOURCE_X_BUFFER_STALE,
			RESOURCE_X_BUFFER_STALE,		RESOURCE_X_BUFFER_CORRUPT, RESOURCE_X_BUFFER_CORRUPT };

	for (scenario = 0; scenario < lengthof(expected); scenario++) {
		transition_fixture(&buf, &entry, &ignored, false);
		buf.tag.forkNum = VISIBILITYMAP_FORKNUM;
		cluster_shared_config = true;
		buf.pcm_state = (uint8)PCM_STATE_X;
		buf.buffer_type = (uint8)BUF_TYPE_XCUR;
		pg_atomic_write_u64(&entry.generation, 1);
		pg_atomic_write_u64(&entry.reservation_token, 1);
		pg_atomic_write_u64(&entry.writer_activation_token, 1);
		pg_atomic_write_u32(&entry.flags, 0);
		((PageHeader)transition_page.data)->pd_lower = SizeOfPageHeaderData;
		((PageHeader)transition_page.data)->pd_upper = BLCKSZ;
		((PageHeader)transition_page.data)->pd_special = BLCKSZ;
		memcpy(carrier.data, transition_page.data, BLCKSZ);
		memcpy(before.data, transition_page.data, BLCKSZ);
		memset(&ref, 0, sizeof(ref));
		ref.assertion.resource = buf.tag;
		ref.assertion.requester_node = 3;
		ref.formation = 2;
		ref.acquisition_generation = 1;
		memset(&image, 0, sizeof(image));
		image.page_bytes = carrier.data;
		image.image_length = BLCKSZ;
		image.page_wal.record_start = 0x120;
		image.page_wal.record_end = 0x200;
		image.page_lsn = PageGetLSN((Page)carrier.data);
		image.page_scn = ((PageHeader)carrier.data)->pd_block_scn;
		image.page_checksum = cluster_gcs_block_compute_checksum(carrier.data);
		if (scenario == 1)
			image.page_checksum++;
		else if (scenario == 2)
			image.page_lsn++;
		else if (scenario == 3)
			image.page_scn++;
		else if (scenario == 4)
			ref.assertion.resource.relNumber++;
		else if (scenario == 5)
			pg_atomic_write_u64(&entry.writer_activation_token, 2);
		else if (scenario == 6)
			pg_atomic_write_u64(&entry.resource_x_activation_generation, 2);
		else if (scenario == 7)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		else if (scenario == 8)
			transition_wal_prepare_ok = false;
		native_wait_buffer = &buf;
		native_wait_wakes = 0;
		UT_ASSERT(!PageIsNew((Page)transition_page.data));
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_activate_x_by_tag(&ref, &image, &installed),
					 expected[scenario]);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT_EQ(native_wait_wakes, scenario == 0 ? 1 : 0);
		if (scenario == 0) {
			UT_ASSERT_EQ(transition_wal_publishes, 1);
			UT_ASSERT_EQ(transition_page_wal.record_start, 0x120);
			UT_ASSERT_EQ(installed.ownership_generation, 1);
			UT_ASSERT_EQ(installed.writer_activation_token, 1);
			UT_ASSERT_EQ(installed.resource_x_activation_generation, 1);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_activate_x_by_tag(&ref, &image, &installed),
						 RESOURCE_X_BUFFER_ALREADY_INSTALLED);
			UT_ASSERT_EQ(transition_wal_publishes, 1);
			image.page_wal.source.claim.claim_sha256[0]++;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_activate_x_by_tag(&ref, &image, &installed),
						 RESOURCE_X_BUFFER_CORRUPT);
			UT_ASSERT_EQ(transition_wal_publishes, 1);
			UT_ASSERT_EQ(transition_page_wal.source.claim.claim_sha256[0], 0);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
							 &ref, &image.page_wal, true, &activated),
						 RESOURCE_X_BUFFER_CORRUPT);
			UT_ASSERT_EQ(native_wait_wakes, 1);
			image.page_wal.source.claim.claim_sha256[0]--;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(
							 &ref, &image.page_wal, true, &activated),
						 RESOURCE_X_BUFFER_T2_INSTALLED);
			UT_ASSERT_EQ(native_wait_wakes, 2);
			UT_ASSERT_EQ(activated.ownership_generation, 1);
			UT_ASSERT_EQ(activated.writer_activation_token, 0);
			UT_ASSERT_EQ(activated.resource_x_activation_generation, 0);
		} else {
			UT_ASSERT_EQ(installed.ownership_generation, 0);
			UT_ASSERT_EQ(transition_wal_publishes, 0);
		}
		native_wait_buffer = NULL;
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_installed_claim_shape_is_exact_and_not_a_new_base)
{
	ClusterPcmOwnSnapshot observed;
	ClusterPcmOwnSnapshot changed;
	ResourceXAcquisitionRef ref;
	ResourceXAcquisitionRef wrong_ref;
	int scenario;

	memset(&observed, 0, sizeof(observed));
	observed.tag.spcOid = 1663;
	observed.tag.dbOid = 5;
	observed.tag.relNumber = 16386;
	observed.tag.forkNum = VISIBILITYMAP_FORKNUM;
	observed.pcm_state = (uint8)PCM_STATE_X;
	observed.generation = 1;
	observed.reservation_token = 1;
	observed.writer_activation_token = 1;
	memset(&ref, 0, sizeof(ref));
	ref.assertion.resource = observed.tag;
	ref.assertion.requester_node = 3;
	ref.formation = 2;
	ref.acquisition_generation = 1;
	UT_ASSERT(cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, 0, 1));
	observed.resource_x_activation_generation = 1;
	UT_ASSERT(cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, 0, 1));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, 1, 1));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, UINT64_MAX, 1));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, 0, 0));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&ref, &observed, 0, UINT64_MAX));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(NULL, &observed, 0, 1));
	UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&ref, NULL, 0, 1));
	for (scenario = 0; scenario < 8; scenario++) {
		changed = observed;
		wrong_ref = ref;
		if (scenario == 0)
			changed.tag.blockNum++;
		else if (scenario == 1)
			changed.generation++;
		else if (scenario == 2)
			changed.reservation_token++;
		else if (scenario == 3)
			changed.writer_activation_token++;
		else if (scenario == 4)
			changed.resource_x_activation_generation++;
		else if (scenario == 5)
			changed.flags = PCM_OWN_FLAG_GRANT_PENDING;
		else if (scenario == 6)
			changed.pcm_state = (uint8)PCM_STATE_N;
		else
			wrong_ref.acquisition_generation++;
		UT_ASSERT(!cluster_pcm_x_resource_x_claim_installed_exact(&wrong_ref, &changed, 0, 1));
	}
}

UT_TEST(test_real_source_copy_then_finish_preserves_owned_fence)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot copied;
	ClusterPcmOwnSnapshot retained;
	PGIOAlignedBlock carrier;
	XLogRecPtr lsn = InvalidXLogRecPtr;
	uint64 scn = 0;

	transition_fixture(&buf, &entry, &revoking, true);
	memset(carrier.data, 0, BLCKSZ);
	/* Copy/materialize has flushed the image since REVOKING was captured. */
	pg_atomic_write_u32(&buf.state, BM_TAG_VALID | BM_VALID);
	transition_content_held = true;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_copy_source_image_exact(&buf, &revoking,
																(Page)transition_page.data, false,
																&copied, carrier.data, &lsn, &scn),
				 CLUSTER_PCM_OWN_OK);
	transition_content_held = false;
	UT_ASSERT_EQ(lsn, UINT64_C(0x12340));
	UT_ASSERT_EQ(scn, 123);
	UT_ASSERT_EQ(memcmp(carrier.data, transition_page.data, BLCKSZ), 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, UINT64_C(0x12340),
															 &retained, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(retained.generation, 18);
	UT_ASSERT_EQ(retained.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(retained.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(retained.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_finish_flush_uses_current_image_and_rejects_failures)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot retained;
	int scenario;
	const ClusterPcmOwnResult want[]
		= { CLUSTER_PCM_OWN_OK,		 CLUSTER_PCM_OWN_STALE,	  CLUSTER_PCM_OWN_STALE,
			CLUSTER_PCM_OWN_CORRUPT, CLUSTER_PCM_OWN_CORRUPT, CLUSTER_PCM_OWN_BUSY,
			CLUSTER_PCM_OWN_BUSY };

	for (scenario = 0; scenario < lengthof(want); scenario++) {
		XLogRecPtr lsn = UINT64_C(0x12340);

		transition_fixture(&buf, &entry, &revoking, true);
		if (scenario == 1)
			lsn++;
		else if (scenario == 2)
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
		else if (scenario == 3)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		else if (scenario == 4)
			buf.buffer_type = (uint8)BUF_TYPE_PI;
		else if (scenario == 5)
			transition_flush_leaves_dirty = true;
		else if (scenario == 6)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, lsn, &retained,
																 NULL, NULL),
					 want[scenario]);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), scenario == 0 ? 18 : 17);
		UT_ASSERT_EQ(buf.pcm_state, scenario == 0 ? PCM_STATE_N : PCM_STATE_S);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		UT_ASSERT(!cluster_pcm_x_finish_retain_flush_active);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_s08_data_eio_retries_exact_source_without_publishing_or_losing_first)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnHeldXRevoke held;
	PGIOAlignedBlock before;

	transition_fixture(&buf, &entry, &held.revoking, true);
	cluster_shared_config = true;
	transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
	transition_real_flush = transition_flush_error = true;
	transition_error_code = ERRCODE_IO_ERROR;
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
	transition_first_binding.record_start = 0x11000;
	buf.pcm_state = held.revoking.pcm_state = PCM_STATE_X;
	buf.buffer_type = held.revoking.buffer_type = BUF_TYPE_XCUR;
	held.buffer_id = 0;
	held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
	transition_base_pins = transition_pin_count = 1;
	pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
	memcpy(before.data, transition_page.data, BLCKSZ);
	source_finish_publishes = source_finish_defer_calls = source_finish_fuses
		= source_finish_owner_releases = 0;
	source_finish_defer_result = RESOURCE_X_APPLY_APPLIED;
	UT_ASSERT_EQ(source_finish_consume(&held, true), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(source_finish_publishes + source_finish_fuses, 0);
	UT_ASSERT_EQ(source_finish_defer_calls, 1);
	UT_ASSERT_EQ(source_finish_owner_releases, 0);
	UT_ASSERT_EQ(transition_pin_count, 1);
	UT_ASSERT_EQ(transition_owned_io, 0);
	UT_ASSERT_EQ(transition_io_aborts, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), held.revoking.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_PRESENT);
	UT_ASSERT_EQ(transition_first_clears, 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_CHECKPOINT_NEEDED))
			  == (BM_DIRTY | BM_CHECKPOINT_NEEDED));
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_IO_ERROR | BM_IO_IN_PROGRESS), 0);
	UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	if (!ut_current_failed) {
		transition_flush_error = false;
		UT_ASSERT_EQ(source_finish_consume(&held, true), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(source_finish_publishes, 1);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(transition_first_clears, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(transition_owned_io, 0);
	}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_finish_retries_background_output_error_before_retiring_source)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int fork = 0; fork < 2; fork++)
		for (int variant = 0; variant < 5; variant++) {
			ClusterPcmOwnSnapshot revoking, finished;
			ClusterPcmOwnFinishRefusal refusal;
			ResourceXSourceWalRetainedV1 proof = { 0 };
			ClusterPageWalRefV1 first;
			PGIOAlignedBlock output;
			XLogRecPtr lsn;
			uint32 state;
			volatile bool caught = false;

			s08_copy_fixture(&buf, &entry, fork ? VISIBILITYMAP_FORKNUM : MAIN_FORKNUM);
			UT_ASSERT(cluster_bufmgr_copy_block_for_gcs(buf.tag, &lsn, output.data, NULL,
														&proof.latest, &first,
														PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2));
			proof.first = transition_first_binding;
			proof.first.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			proof.page_checksum = cluster_gcs_block_compute_checksum(output.data);
			proof.source_generation = cluster_pcm_own_gen_get(0);
			transition_pending_first = true;
			transition_real_flush = transition_flush_error = true;
			/* Copy already completed this source's WAL flush. */
			transition_page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			transition_error_code = ERRCODE_IO_ERROR;
			transition_content_held = true;
			transition_pin_count = 1;
			pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
			PG_TRY();
			{
				transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			if (caught) {
				error_context_stack = NULL;
				transition_production_abort(BufferDescriptorGetBuffer(&buf));
			}
			transition_content_held = false;
			transition_unpin(&buf);
			UT_ASSERT(caught);
			UT_ASSERT_EQ(transition_owned_io, 0);
			UT_ASSERT_EQ(transition_flush_count, 1);
			UT_ASSERT_EQ(transition_first_clears, 0);
			UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_IO_ERROR))
					  == (BM_DIRTY | BM_IO_ERROR));
			pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			state = transition_lock_header(&buf);
			cluster_pcm_own_snapshot_locked(&buf, &revoking);
			UnlockBufHdr(&buf, state);
			transition_flush_error = variant == 1;
			if (variant == 2) {
				transition_capabilities = 0;
				transition_copy_active = false;
			}
			if (variant == 3)
				pg_atomic_fetch_and_u32(&buf.state, ~BM_DIRTY);
			if (variant == 4 && fork) {
				transition_base_pins = transition_pin_count = 1;
				pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
			}
			state = pg_atomic_read_u32(&buf.state);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, lsn,
																	 &finished, &refusal, &proof),
						 variant == 1					? CLUSTER_PCM_OWN_BUSY
						 : variant == 2 || variant == 3 ? CLUSTER_PCM_OWN_CORRUPT
														: CLUSTER_PCM_OWN_OK);
			if (variant >= 2 && variant <= 3) {
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state), state);
				UT_ASSERT_EQ(transition_flush_count, 1);
				UT_ASSERT_EQ(transition_first_clears, 0);
				UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), revoking.generation);
			} else {
				if (variant == 1) {
					UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_DATA_IO_RETRY);
					UT_ASSERT_EQ(transition_first_clears, 0);
					UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), revoking.generation);
					UT_ASSERT(pg_atomic_read_u32(&buf.state) & BM_DIRTY);
					transition_flush_error = false;
					UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
									 &buf, &revoking, lsn, &finished, &refusal, &proof),
								 CLUSTER_PCM_OWN_OK);
				}
				UT_ASSERT_EQ(transition_flush_count, 2);
				UT_ASSERT_EQ(transition_first_clears, variant == 1 ? 0 : 1);
				UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state)
								 & (BM_DIRTY | BM_IO_ERROR | BM_IO_IN_PROGRESS),
							 0);
				UT_ASSERT_EQ(finished.generation, revoking.generation + 1);
				UT_ASSERT_EQ(finished.pcm_state, PCM_STATE_N);
			}
			if (variant == 4 && fork) {
				UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
				transition_unpin(&buf);
			}
			UT_ASSERT_EQ(transition_pin_count + transition_owned_io, 0);
			UT_ASSERT(!transition_content_held && !transition_mapping_held);
			UT_ASSERT_EQ(memcmp(output.data, transition_page.data, BLCKSZ), 0);
			if (ut_current_failed)
				printf("# background output fork %d variant %d\n", fork, variant);
		}
	ClusterPcmOwnArray = saved;
	cluster_shared_config = false;
}

UT_TEST(test_s08_data_retry_never_absorbs_unproved_or_stale_failure)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int variant = 0; variant < 5; variant++) {
		ClusterPcmOwnSnapshot revoking, retained;
		ClusterPcmOwnFinishRefusal refusal;
		volatile bool caught = false;
		transition_fixture(&buf, &entry, &revoking, true);
		cluster_shared_config = true;
		transition_capabilities = variant == 4 ? 0 : PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		transition_real_flush = transition_flush_error = true;
		transition_error_code = variant == 0 ? ERRCODE_INTERNAL_ERROR : ERRCODE_IO_ERROR;
		transition_data_error_drift = variant == 1 ? 1 : variant == 2 ? 2 : 0;
		if (variant == 3) {
			transition_copy_active = true;
			transition_wal_error = true;
			pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT);
		}
		PG_TRY();
		{
			(void)cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, 0x12340, &retained,
															  &refusal, NULL);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(transition_owned_io, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_IO_ERROR | BM_DIRTY))
				  == (BM_IO_ERROR | BM_DIRTY));
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		cluster_shared_config = false;
		if (ut_current_failed)
			printf("# finish nonretry variant %d\n", variant);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_s08_finish_retry_keeps_exact_foreign_wal_flush_evidence)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int certified = 0; certified < 3; certified++) {
		ClusterPcmOwnSnapshot revoking, retained;
		ClusterPcmOwnFinishRefusal refusal;
		volatile bool caught = false;
		transition_fixture(&buf, &entry, &revoking, true);
		cluster_shared_config = true;
		transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		transition_real_flush = true;
		transition_copy_active = true;
		transition_page_wal.record_start = certified == 2 ? 0 : 0x12000;
		transition_page_wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
		transition_page_wal.source.claim.identity.origin_node_id = 2;
		transition_wal_certify_ok = certified != 0;
		pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT | BM_IO_ERROR);
		PG_TRY();
		{
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, 0x12340,
																	 &retained, &refusal, NULL),
						 CLUSTER_PCM_OWN_OK);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, certified != 1);
		UT_ASSERT_EQ(transition_wal_calls, 0);
		UT_ASSERT_EQ(transition_flush_count, certified == 1);
		UT_ASSERT_EQ(buf.pcm_state, certified == 1 ? PCM_STATE_N : PCM_STATE_S);
		UT_ASSERT_EQ(transition_pin_count + transition_owned_io, 0);
		cluster_shared_config = false;
	}
	ClusterPcmOwnArray = saved;
}

static void
check_output_io_reservation(uint64 token, bool hint_dirty)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot ignored;
	bool corrupt = hint_dirty && token == 0;
	bool writes = hint_dirty && !corrupt;
	volatile bool failed = false;
	FILE *disk = tmpfile();

	UT_ASSERT(disk != NULL);
	if (!disk)
		return;
	transition_fixture(&buf, &entry, &ignored, false);
	cluster_shared_config = true;
	transition_native_output = true;
	buf.pcm_state = hint_dirty ? PCM_STATE_X : PCM_STATE_N;
	buf.buffer_type = hint_dirty ? BUF_TYPE_XCUR : BUF_TYPE_PI;
	pg_atomic_write_u64(&entry.reservation_token, token);
	pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT | BUF_REFCOUNT_ONE);
	transition_content_held = true;
	transition_pin_count = 1;
	transition_data_fd = fileno(disk);
	transition_hint_dirty_before_output = hint_dirty;
	PG_TRY();
	{
		transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
	}
	PG_CATCH();
	{
		failed = true;
	}
	PG_END_TRY();

	UT_ASSERT(!transition_hint_dirty_before_output);
	UT_ASSERT_EQ(failed, corrupt);
	UT_ASSERT_EQ(transition_wal_calls, writes);
	UT_ASSERT_EQ(transition_flush_count, writes);
	UT_ASSERT_EQ(lseek(transition_data_fd, 0, SEEK_END), writes ? BLCKSZ : 0);
	UT_ASSERT_EQ(transition_owned_io, 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry.write_io_generation), writes ? 2 : 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state)
					 & (BM_DIRTY | BM_JUST_DIRTIED | BM_IO_IN_PROGRESS | BM_LOCKED | BM_IO_ERROR),
				 corrupt ? BM_DIRTY | BM_JUST_DIRTIED : 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry.flags), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry.reservation_token), token);
	UT_ASSERT(transition_content_held && transition_pin_count == 1);
	transition_content_held = false;
	transition_unpin(&buf);
	UT_ASSERT_EQ(fclose(disk), 0);
	transition_data_fd = -1;
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_output_io_rechecks_hint_dirtied_current_reservation)
{
	check_output_io_reservation(0, true);
	check_output_io_reservation(21, true);
}

UT_TEST(test_clean_pi_skips_output_io)
{
	check_output_io_reservation(0, false);
}

UT_TEST(test_unbound_fsm_output_retries_after_eio_and_writes_bytes)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot ignored;
	PGIOAlignedBlock disk;
	char path[] = "pcm-unbound-flush-XXXXXX";
	volatile bool first_failed = false, retry_failed = false;

	transition_fixture(&buf, &entry, &ignored, true);
	cluster_shared_config = true;
	transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
	transition_native_output = true;
	transition_storage_mode = true;
	buf.tag.forkNum = FSM_FORKNUM;
	pg_atomic_write_u32(&entry.flags, 0);
	pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT | BUF_REFCOUNT_ONE);
	transition_content_held = true;
	transition_pin_count = 1;
	transition_flush_error = true;
	transition_error_code = ERRCODE_IO_ERROR;
	memset(transition_page.data + SizeOfPageHeaderData, 0xa7, BLCKSZ - SizeOfPageHeaderData);
	transition_data_fd = mkstemp(path);
	UT_ASSERT(transition_data_fd >= 0);
	PG_TRY();
	{
		transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
	}
	PG_CATCH();
	{
		first_failed = true;
	}
	PG_END_TRY();
	if (first_failed) {
		error_context_stack = NULL;
		if (transition_owned_io != 0)
			transition_production_abort(BufferDescriptorGetBuffer(&buf));
	}
	UT_ASSERT(first_failed);
	UT_ASSERT_EQ(transition_flush_count, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_IO_ERROR), BM_DIRTY | BM_IO_ERROR);
	transition_flush_error = false;
	PG_TRY();
	{
		transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
	}
	PG_CATCH();
	{
		retry_failed = true;
	}
	PG_END_TRY();
	if (retry_failed) {
		error_context_stack = NULL;
		if (transition_owned_io != 0)
			transition_production_abort(BufferDescriptorGetBuffer(&buf));
	}
	UT_ASSERT(!retry_failed);
	UT_ASSERT_EQ(transition_flush_count, 2);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state)
					 & (BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED | BM_IO_ERROR),
				 0);
	if (transition_data_fd >= 0) {
		memset(disk.data, 0, BLCKSZ);
		UT_ASSERT_EQ(pread(transition_data_fd, disk.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(memcmp(disk.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT_EQ(close(transition_data_fd), 0);
		UT_ASSERT_EQ(unlink(path), 0);
	}
	transition_data_fd = -1;
	transition_content_held = false;
	transition_unpin(&buf);
	UT_ASSERT_EQ(transition_owned_io, 0);
	UT_ASSERT_EQ(transition_pi_probes, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_unbound_output_retry_keeps_native_and_pi_boundaries)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

	for (int variant = 0; variant < 6; variant++) {
		ClusterPcmOwnSnapshot ignored;
		volatile bool failed = false;
		transition_fixture(&buf, &entry, &ignored, true);
		cluster_shared_config = true;
		transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		transition_native_output = true;
		transition_storage_mode = variant != 3;
		transition_pi_absent = variant != 3 && variant != 4;
		if (variant == 1)
			buf.tag.forkNum = VISIBILITYMAP_FORKNUM;
		if (variant == 2)
			transition_first_state = CLUSTER_PAGE_WAL_FIRST_UNATTRIBUTED;
		if (variant == 5)
			transition_page_wal.record_end = 0x12340; /* nonempty, unexpandable */
		pg_atomic_write_u32(&entry.flags, 0);
		pg_atomic_fetch_or_u32(&buf.state, BM_PERMANENT | BM_IO_ERROR | BUF_REFCOUNT_ONE);
		transition_content_held = true;
		transition_pin_count = 1;
		PG_TRY();
		{
			transition_production_flush(&buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL);
		}
		PG_CATCH();
		{
			failed = true;
		}
		PG_END_TRY();
		if (failed) {
			error_context_stack = NULL;
			if (transition_owned_io != 0)
				transition_production_abort(BufferDescriptorGetBuffer(&buf));
		}
		UT_ASSERT_EQ(failed, variant >= 4);
		UT_ASSERT_EQ(transition_flush_count, variant < 4);
		UT_ASSERT_EQ(transition_wal_calls, variant < 4);
		UT_ASSERT_EQ(transition_pi_probes, variant != 3 && variant != 5);
		UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_IO_ERROR),
					 variant >= 4 ? BM_DIRTY | BM_IO_ERROR : 0);
		UT_ASSERT_EQ(transition_owned_io, 0);
		transition_content_held = false;
		transition_unpin(&buf);
		cluster_shared_config = false;
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_finish_failed_flush_rethrows_without_losing_fence)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot retained;
	volatile bool caught = false;

	transition_fixture(&buf, &entry, &revoking, true);
	transition_flush_error = true;
	PG_TRY();
	{
		(void)cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, UINT64_C(0x12340),
														  &retained, NULL, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 17);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	UT_ASSERT(!cluster_pcm_x_finish_retain_flush_io_active);
	UT_ASSERT(!cluster_pcm_x_finish_retain_flush_active);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_target_prepare_traces_original_refusals_after_unlock)
{
	const ClusterWaitTraceGuard guards[] = { CLWAIT_GUARD_CONTENT, CLWAIT_GUARD_ACTIVATION,
											 CLWAIT_GUARD_GENERATION, CLWAIT_GUARD_FLAGS };
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before;
	ResourceXAcquisitionRef ref = { 0 };
	ResourceXCurrentImage image;
	PGAlignedBlock aligned;
	unsigned enabled, scenario;

	for (enabled = 0; enabled < 2; enabled++) {
		for (scenario = 0; scenario < lengthof(guards); scenario++) {
			uint64 expected, committed = UINT64_MAX;
			ResourceXBufferActivationResult result;

			transition_fixture(&buf, &entry, &before, false);
			pg_atomic_write_u32(&entry.flags, 0);
			expected = before.generation;
			ref.assertion.resource = buf.tag;
			ref.assertion.requester_node = 2;
			ref.formation = 17;
			ref.acquisition_generation = 23;
			if (scenario == 0)
				transition_content_busy = true;
			else if (scenario == 1)
				pg_atomic_write_u64(&entry.writer_activation_token, 97);
			else if (scenario == 2)
				expected++;
			else
				pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_REVOKING);
			cluster_trace_tx_identity = enabled != 0;
			guard_trace_count = 0;
			memset(&image, 0xff, sizeof(image));
			result = gcs_block_pcm_x_resource_x_prepare_target_x(&ref, expected, false, false, 0,
																 false, false, NULL, &aligned,
																 &image, &committed, NULL);
			UT_ASSERT_EQ(result, scenario == 2 ? RESOURCE_X_BUFFER_STALE : RESOURCE_X_BUFFER_BUSY);
			UT_ASSERT_EQ(committed, 0);
			UT_ASSERT(image.page_bytes == NULL && image.image_length == 0);
			UT_ASSERT_EQ(guard_trace_count, enabled);
			if (enabled) {
				UT_ASSERT_EQ(guard_trace_last.site, CLWAIT_SITE_PCM_TARGET_PREPARE);
				UT_ASSERT_EQ(guard_trace_last.guard, guards[scenario]);
				UT_ASSERT(BufferTagsEqual(&guard_trace_last.tag, &buf.tag));
				UT_ASSERT_EQ(guard_trace_last.formation, 17);
				UT_ASSERT_EQ(guard_trace_last.acquisition, 23);
				UT_ASSERT_EQ(guard_trace_last.own_generation, before.generation);
				UT_ASSERT(!guard_trace_last.request_known && !guard_trace_last.master_view);
			}
			UT_ASSERT(!transition_content_held && !transition_mapping_held);
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), before.generation);
		}
	}
	cluster_trace_tx_identity = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_source_finish_busy_is_owned_wait_not_global_failure)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnHeldXRevoke held;
	PGIOAlignedBlock before;
	int scenario;

	for (scenario = 0; scenario < 6; scenario++) {
		transition_fixture(&buf, &entry, &revoking, false);
		buf.pcm_state = (uint8)PCM_STATE_X;
		buf.buffer_type = (uint8)BUF_TYPE_XCUR;
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memset(&held, 0, sizeof(held));
		held.revoking = revoking;
		held.buffer_id = buf.buf_id;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_pin_count = 1;
		transition_base_pins = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		memcpy(before.data, transition_page.data, BLCKSZ);
		source_finish_fuses = 0;
		source_finish_owner_releases = 0;
		source_finish_defer_calls = 0;
		source_finish_defer_result
			= scenario == 2 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_APPLIED;
		if (scenario == 0 || scenario == 2)
			transition_content_busy = true;
		else if (scenario == 1 || scenario == 3)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		if (scenario == 3)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		if (scenario == 4)
			pg_atomic_fetch_add_u64(&entry.reservation_token, 1);
		if (scenario == 5) {
			PageSetLSNPreserveOrigin((Page)transition_page.data, UINT64_C(0x12341));
			memcpy(before.data, transition_page.data, BLCKSZ);
		}
		cluster_trace_tx_identity = scenario < 2;
		guard_trace_count = 0;
		UT_ASSERT_EQ(source_finish_consume(&held, true),
					 scenario < 2 ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(guard_trace_count, scenario < 2 ? 1 : 0);
		if (scenario < 2) {
			UT_ASSERT_EQ(guard_trace_last.site, CLWAIT_SITE_PCM_SOURCE_FINISH);
			UT_ASSERT_EQ(guard_trace_last.guard,
						 scenario == 0 ? CLWAIT_GUARD_CONTENT : CLWAIT_GUARD_IO);
			UT_ASSERT_EQ(guard_trace_last.request_seq, 91);
			UT_ASSERT_EQ(guard_trace_last.requester, 2);
			UT_ASSERT_EQ(guard_trace_last.formation, 17);
			UT_ASSERT_EQ(guard_trace_last.master_session, 31);
			UT_ASSERT_EQ(guard_trace_last.r4, 77);
			UT_ASSERT_EQ(guard_trace_last.base, 41);
			UT_ASSERT_EQ(guard_trace_last.wire_sender_connection, 51);
			UT_ASSERT(!guard_trace_last.transport_known && !guard_trace_last.master_view);
		}
		cluster_trace_tx_identity = false;
		UT_ASSERT_EQ(source_finish_fuses, scenario < 2 ? 0 : 1);
		UT_ASSERT_EQ(source_finish_owner_releases, scenario < 2 ? 0 : 1);
		UT_ASSERT_EQ(source_finish_defer_calls, scenario < 3 ? 1 : 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), revoking.generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT_EQ(transition_pin_count, scenario < 2 ? 1 : 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	transition_content_busy = false;
	source_finish_defer_result = RESOURCE_X_APPLY_APPLIED;
	ClusterPcmOwnArray = saved;
}

/* Both real service-pin consumers must finish the original handoff or
 * cleanup before a diagnostic ERROR can escape their callback. */
UT_TEST(test_source_finish_trace_error_after_handoff_or_release)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnHeldXRevoke held;
	int scenario;

	for (scenario = 0; scenario < 2; scenario++) {
		volatile bool caught = false;

		transition_fixture(&buf, &entry, &revoking, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memset(&held, 0, sizeof(held));
		held.revoking = revoking;
		held.buffer_id = buf.buf_id;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_pin_count = transition_base_pins = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		transition_content_busy = true;
		source_finish_fuses = source_finish_owner_releases = source_finish_defer_calls = 0;
		source_finish_defer_result
			= scenario == 0 ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_STALE;
		guard_trace_count = 0;
		cluster_trace_tx_identity = guard_trace_error = true;
		PG_TRY();
		{
			(void)source_finish_consume(&held, true);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		cluster_trace_tx_identity = guard_trace_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(guard_trace_count, 1);
		UT_ASSERT_EQ(source_finish_defer_calls, 1);
		UT_ASSERT_EQ(source_finish_owner_releases, scenario);
		UT_ASSERT_EQ(source_finish_fuses, scenario);
		UT_ASSERT_EQ(transition_pin_count, scenario == 0 ? 1 : 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), scenario == 0 ? 1 : 0);
		UT_ASSERT_EQ(guard_trace_last.site, CLWAIT_SITE_PCM_SOURCE_FINISH);
		UT_ASSERT_EQ(guard_trace_last.guard, CLWAIT_GUARD_CONTENT);
		UT_ASSERT_EQ(guard_trace_last.own_generation, revoking.generation);
		UT_ASSERT_EQ(guard_trace_last.request_seq, 91);
		UT_ASSERT(BufferTagsEqual(&guard_trace_last.tag, &buf.tag));
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	transition_content_busy = false;
	source_finish_defer_result = RESOURCE_X_APPLY_APPLIED;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_retained_drain_trace_error_after_abort_and_yield)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnHeldXRevoke held;
	int scenario;

	for (scenario = 0; scenario < 2; scenario++) {
		volatile bool caught = false;

		transition_fixture(&buf, &entry, &revoking, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memset(&held, 0, sizeof(held));
		held.revoking = revoking;
		held.buffer_id = buf.buf_id;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_pin_count = transition_base_pins = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		transition_content_busy = true;
		source_finish_fuses = source_finish_owner_releases = retained_drain_yields = 0;
		retained_drain_yield_result
			= scenario == 0 ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_STALE;
		guard_trace_count = 0;
		cluster_trace_tx_identity = guard_trace_error = true;
		PG_TRY();
		{
			(void)retained_drain_consume(held);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		cluster_trace_tx_identity = guard_trace_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(guard_trace_count, 1);
		UT_ASSERT_EQ(retained_drain_yields, 1);
		UT_ASSERT_EQ(source_finish_owner_releases, scenario);
		UT_ASSERT_EQ(source_finish_fuses, scenario);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(guard_trace_last.site, CLWAIT_SITE_PCM_RETAINED_DRAIN);
		UT_ASSERT_EQ(guard_trace_last.guard, CLWAIT_GUARD_CONTENT);
		UT_ASSERT_EQ(guard_trace_last.own_flags, PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(guard_trace_last.own_generation, revoking.generation);
		UT_ASSERT_EQ(guard_trace_last.request_seq, 91);
		UT_ASSERT(BufferTagsEqual(&guard_trace_last.tag, &buf.tag));
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	transition_content_busy = false;
	ClusterPcmOwnArray = saved;
}

/* Exercise two real service-consumer slices. The entry-local yield is still
 * a fixture; this proves bounded defer/unwind, not LMS scheduling fairness. */
UT_TEST(test_retained_content_busy_allows_another_resource_drain)
{
	BufferDesc bufs[2];
	ClusterPcmOwnEntry entries[2];
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnHeldXRevoke held;
	ClusterPcmOwnFinishRefusal refusal;
	PGIOAlignedBlock busy_page;

	cluster_trace_tx_identity = guard_trace_error = false;
	source_finish_fuses = source_finish_owner_releases = retained_drain_yields = 0;
	retained_drain_yield_result = RESOURCE_X_APPLY_APPLIED;
	for (int i = 0; i < 2; i++) {
		transition_fixture(&bufs[i], &entries[i], &revoking, false);
		bufs[i].buf_id = i;
		bufs[i].tag.blockNum += i;
		ClusterPcmOwnArray = entries;
		bufs[i].pcm_state = PCM_STATE_X;
		bufs[i].buffer_type = BUF_TYPE_XCUR;
		(void)transition_lock_header(&bufs[i]);
		cluster_pcm_own_snapshot_locked(&bufs[i], &revoking);
		UnlockBufHdr(&bufs[i], pg_atomic_read_u32(&bufs[i].state));
		memset(&held, 0, sizeof(held));
		held.revoking = revoking;
		held.buffer_id = i;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_pin_count = transition_base_pins = 1;
		pg_atomic_fetch_add_u32(&bufs[i].state, BUF_REFCOUNT_ONE);
		transition_content_busy = i == 0;
		if (i == 0)
			memcpy(busy_page.data, transition_page.data, BLCKSZ);
		UT_ASSERT_EQ(retained_drain_consume(held),
					 i == 0 ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		UT_ASSERT_EQ(retained_drain_yields, 1);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(source_finish_owner_releases, 0);
		if (i == 1)
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&bufs[i].state)), 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(i), 0);
	}
	UT_ASSERT(!BufferTagsEqual(&bufs[0].tag, &bufs[1].tag));
	/* Returning to the original tag still sees its external content owner.
	 * The other resource did not clear this BUSY predicate to make progress. */
	transition_buf = &bufs[0];
	transition_pin_count = transition_base_pins = 0;
	transition_content_busy = true;
	memcpy(transition_page.data, busy_page.data, BLCKSZ);
	(void)transition_lock_header(transition_buf);
	cluster_pcm_own_snapshot_locked(transition_buf, &revoking);
	UnlockBufHdr(transition_buf, pg_atomic_read_u32(&transition_buf->state));
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_x_revoke_held_by_tag(&revoking.tag, &revoking, &held),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke_observed(&held, &refusal),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_CONTENT_LOCK);
	transition_content_busy = false;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_selected_s_finish_wait_keeps_hard_refusals)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnHeldXRevoke input;
	PGIOAlignedBlock before;

	for (int scenario = 0; scenario < 6; scenario++) {
		memset(&input, 0, sizeof(input));
		transition_fixture(&buf, &entry, &input.revoking, scenario == 4);
		memcpy(before.data, transition_page.data, BLCKSZ);
		source_finish_pair_result
			= scenario == 5 ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_APPLIED;
		source_finish_fuses = source_finish_owner_releases = source_finish_defer_calls = 0;
		transition_content_busy = scenario == 0 || scenario == 5;
		if (scenario == 1 || scenario == 2)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		if (scenario == 2)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		if (scenario == 3)
			pg_atomic_fetch_add_u64(&entry.reservation_token, 1);
		transition_flush_leaves_dirty = scenario == 4;
		UT_ASSERT_EQ(source_finish_consume(&input, false),
					 scenario < 2 ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(source_finish_fuses, scenario < 2 ? 0 : 1);
		UT_ASSERT_EQ(source_finish_defer_calls, 0); /* Never mint an X pin owner. */
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), input.revoking.generation);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
	}
	source_finish_pair_result = RESOURCE_X_APPLY_NOT_FOUND;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_aux_selected_s_waits_for_preexisting_pins_without_own_pin)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnHeldXRevoke input;
	ClusterPcmOwnSnapshot finished;
	PGIOAlignedBlock before;

	for (int scenario = 0; scenario < 3; scenario++) {
		memset(&input, 0, sizeof(input));
		transition_fixture(&buf, &entry, &input.revoking, false);
		buf.tag.forkNum = FSM_FORKNUM;
		input.revoking.tag = buf.tag;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE); /* An older foreground pin. */
		if (scenario == 1)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		if (scenario == 2)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR | BM_IO_IN_PROGRESS);
		memcpy(before.data, transition_page.data, BLCKSZ);
		source_finish_pair_result = RESOURCE_X_APPLY_APPLIED;
		source_finish_fuses = source_finish_owner_releases = source_finish_defer_calls = 0;
		UT_ASSERT_EQ(source_finish_consume(&input, false),
					 scenario < 2 ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(source_finish_fuses, scenario < 2 ? 0 : 1);
		UT_ASSERT_EQ(source_finish_defer_calls, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), input.revoking.generation);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		if (scenario < 2) {
			pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
			pg_atomic_fetch_sub_u32(&buf.state, BUF_REFCOUNT_ONE);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
							 &buf, &input.revoking, UINT64_C(0x12340), &finished, NULL, NULL),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(finished.generation, input.revoking.generation + 1);
			UT_ASSERT_EQ(finished.pcm_state, PCM_STATE_N);
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		}
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	source_finish_pair_result = RESOURCE_X_APPLY_NOT_FOUND;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_source_finish_publishes_only_after_busy_clears_and_preserves_flush_error)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnHeldXRevoke held;
	PGIOAlignedBlock before;

	for (int scenario = 0; scenario < 3; scenario++) {
		memset(&held, 0, sizeof(held));
		transition_fixture(&buf, &entry, &held.revoking, scenario == 2);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		held.revoking.pcm_state = PCM_STATE_X;
		held.revoking.buffer_type = BUF_TYPE_XCUR;
		held.buffer_id = 0;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_base_pins = transition_pin_count = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		memcpy(before.data, transition_page.data, BLCKSZ);
		source_finish_publishes = source_finish_defer_calls = source_finish_fuses
			= source_finish_owner_releases = 0;
		transition_content_busy = scenario == 0;
		if (scenario == 1)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		transition_flush_error = scenario == 2;
		UT_ASSERT_EQ(source_finish_consume(&held, true),
					 scenario < 2 ? RESOURCE_X_APPLY_BAD_STATE : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(source_finish_publishes, 0);
		if (scenario < 2) {
			UT_ASSERT_EQ(source_finish_fuses, 0);
			UT_ASSERT_EQ(transition_pin_count, 1);
			transition_content_busy = false;
			pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
			/* The logical owner claim is independently tested. This invokes
			 * the same production completion used by its winning callback. */
			UT_ASSERT_EQ(source_finish_consume(&held, true), RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(source_finish_publishes, 1);
			UT_ASSERT_EQ(source_finish_fuses, 0);
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
			UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), held.revoking.generation + 1);
		} else {
			UT_ASSERT(source_finish_fuses > 0);
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), held.revoking.generation);
			UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
		}
		UT_ASSERT_EQ(source_finish_owner_releases, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	ClusterPcmOwnArray = saved;
}

static void
acquire_source_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	transition_fixture(buf, entry, &acquire_source_prepared, false);
	acquire_source_mode = PCM_STATE_X;
	acquire_source_holder = false;
	memset(&acquire_source_image, 0, sizeof(acquire_source_image));
	acquire_source_image.kind = RESOURCE_X_WIRE_IMAGE_ENVELOPE;
	acquire_source_image.has_acquire_decision = true;
	acquire_source_image.body.acquire_image.original_image.source_carrier_generation
		= acquire_source_prepared.generation + 1;
	memcpy(acquire_source_image.body.acquire_image.original_image.page_bytes, transition_page.data,
		   BLCKSZ);
	acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PENDING;
	acquire_source_reads = acquire_source_publishes = acquire_source_handoffs = 0;
	memset(&acquire_source_carrier, 0, sizeof(acquire_source_carrier));
	acquire_source_read_result = acquire_source_publish_result = RESOURCE_X_APPLY_APPLIED;
	source_finish_publishes = source_finish_fuses = source_finish_defer_calls
		= source_finish_owner_releases = 0;
}

UT_TEST(test_full_a_s_source_uses_real_native_finish_before_exact_publish)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(source_finish_publishes, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_real_busy_keeps_same_native_reservation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int io = 0; io < 2; io++) {
		acquire_source_fixture(&buf, &entry);
		if (io)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(source_finish_defer_calls, 0);
		transition_content_busy = false;
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(acquire_source_publishes, 1);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_rejects_stale_native_token_and_generation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int n = 0; n < 2; n++) {
		acquire_source_fixture(&buf, &entry);
		if (n)
			pg_atomic_fetch_add_u64(&entry.generation, 1);
		else
			pg_atomic_fetch_add_u64(&entry.reservation_token, 1);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		UT_ASSERT(source_finish_fuses > 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_adopts_exact_commit_without_second_generation_bump)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot finished;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
					 &buf, &acquire_source_prepared, UINT64_C(0x12340), &finished, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_published_replay_never_recommits_native)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED;
	acquire_source_publish_result = RESOURCE_X_APPLY_DUPLICATE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_publish_refusal_preserves_irreversible_n_pi)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	acquire_source_publish_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT(source_finish_fuses > 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_does_not_use_retain_contract_for_aux_drop)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	buf.tag.forkNum = FSM_FORKNUM;
	acquire_source_prepared.tag = buf.tag;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT(source_finish_fuses > 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_io_error_is_not_a_reversible_busy)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS | BM_IO_ERROR);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT(source_finish_fuses > 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_flush_error_unwinds_pin_without_aborting_source)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	transition_flush_error = true;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT(source_finish_fuses > 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_source_missing_or_changed_shared_owner_never_finishes_native)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int n = 0; n < 2; n++) {
		acquire_source_fixture(&buf, &entry);
		acquire_source_read_result = n ? RESOURCE_X_APPLY_STALE : RESOURCE_X_APPLY_NOT_FOUND;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		UT_ASSERT(source_finish_fuses > 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
		UT_ASSERT_EQ(transition_pin_count, 0);
	}
	ClusterPcmOwnArray = saved;
}

/* Passive MAIN pins do not own a content lock or require a zero-pin drop.
 * Exercise the actual type-17 begin/drain/unwind bodies with two or three
 * preexisting pins; a content-lock conflict remains a separate refusal. */
UT_TEST(test_real_main_revoke_drain_preserves_passive_pins)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot expected;
	ClusterPcmOwnHeldXRevoke held;
	ClusterPcmOwnFinishRefusal refusal;
	PGIOAlignedBlock before;

	for (int passive_pins = 2; passive_pins <= 3; passive_pins++) {
		transition_fixture(&buf, &entry, &expected, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		pg_atomic_write_u32(&entry.flags, 0);
		transition_base_pins = transition_pin_count = passive_pins;
		pg_atomic_fetch_add_u32(&buf.state, passive_pins * BUF_REFCOUNT_ONE);
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &expected);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memcpy(before.data, transition_page.data, BLCKSZ);
		UT_ASSERT_EQ(
			cluster_bufmgr_pcm_own_begin_x_revoke_held_by_tag(&expected.tag, &expected, &held),
			CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_pin_count, passive_pins + 1);
		transition_content_busy = true;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke(&held), CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke_observed(&held, &refusal),
					 CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_CONTENT_LOCK);
		UT_ASSERT_EQ(transition_pin_count, passive_pins + 1);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_validate_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
		transition_content_busy = false;
		pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke_observed(&held, &refusal),
					 CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_IO_IN_PROGRESS);
		UT_ASSERT_EQ(refusal.shared_refcount, passive_pins + 1);
		UT_ASSERT(refusal.bm_io_in_progress);
		UT_ASSERT_EQ(refusal.live_token, cluster_pcm_own_reservation_token_get(0));
		UT_ASSERT_EQ(refusal.live_flags, PCM_OWN_FLAG_REVOKING);
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke_observed(&held, &refusal),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_NONE);
		UT_ASSERT(!refusal.bm_io_in_progress);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_try_drain_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_pin_count, passive_pins + 1);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(held.flags, 0);
		UT_ASSERT_EQ(transition_pin_count, passive_pins);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), passive_pins);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), expected.generation);
		UT_ASSERT(BufferTagsEqual(&buf.tag, &expected.tag));
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	ClusterPcmOwnArray = saved;
}

/* This is the real retained completion, independently of the begin/unwind
 * case above. It does not simulate a remote transfer or a sleeping TX. */
UT_TEST(test_real_main_revoke_finish_retains_passive_pins)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot retained;
	ClusterPcmOwnFinishRefusal refusal;
	PGIOAlignedBlock before;

	for (int passive_pins = 2; passive_pins <= 3; passive_pins++) {
		transition_fixture(&buf, &entry, &revoking, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		transition_base_pins = transition_pin_count = passive_pins;
		pg_atomic_fetch_add_u32(&buf.state, passive_pins * BUF_REFCOUNT_ONE);
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memcpy(before.data, transition_page.data, BLCKSZ);
		transition_content_busy = true;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, UINT64_C(0x12340),
																 &retained, &refusal, NULL),
					 CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(refusal.reason, CLUSTER_PCM_OWN_FINISH_REFUSAL_CONTENT_LOCK);
		UT_ASSERT_EQ(transition_pin_count, passive_pins);
		transition_content_busy = false;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&buf, &revoking, UINT64_C(0x12340),
																 &retained, &refusal, NULL),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(transition_pin_count, passive_pins);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), passive_pins);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(retained.generation, revoking.generation + 1);
		UT_ASSERT(BufferTagsEqual(&retained.tag, &revoking.tag));
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & (BM_VALID | BM_TAG_VALID))
				  == (BM_VALID | BM_TAG_VALID));
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_source_pin_is_continuous_across_busy_and_owner_adoption)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot retained;
	ClusterPcmOwnHeldXRevoke held;
	ResourceXLocalOwnerHandle owner;
	ClusterPcmOwnFinishRefusal refusal;
	PGIOAlignedBlock before;
	int scenario;
	int retry;

	for (scenario = 0; scenario < 4; scenario++) {
		transition_fixture(&buf, &entry, &revoking, false);
		buf.pcm_state = (uint8)PCM_STATE_X;
		buf.buffer_type = (uint8)BUF_TYPE_XCUR;
		transition_base_pins = transition_pin_count = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		(void)transition_lock_header(&buf);
		cluster_pcm_own_snapshot_locked(&buf, &revoking);
		UnlockBufHdr(&buf, pg_atomic_read_u32(&buf.state));
		memcpy(before.data, transition_page.data, BLCKSZ);
		memset(&owner, 0, sizeof(owner));
		owner.ref.assertion.resource = revoking.tag;
		owner.buffer_ownership_generation = revoking.generation;
		owner.reservation_token = revoking.reservation_token - 1;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_adopt_held_x_revoke(0, &owner, &held),
					 CLUSTER_PCM_OWN_OK);
		for (retry = 0; retry < 4; retry++) {
			transition_content_busy = scenario == 0;
			if (scenario != 0)
				pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_held_x_revoke_retain(
							 &held, UINT64_C(0x12340), &retained, &refusal, NULL),
						 CLUSTER_PCM_OWN_BUSY);
			UT_ASSERT_EQ(refusal.reason, scenario == 0
											 ? CLUSTER_PCM_OWN_FINISH_REFUSAL_CONTENT_LOCK
											 : CLUSTER_PCM_OWN_FINISH_REFUSAL_IO_IN_PROGRESS);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_validate_held_x_revoke(&held), CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(transition_pin_count, 1);
			UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
			memset(&held, 0,
				   sizeof(held)); /* The separately tested exact owner transfers responsibility. */
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_adopt_held_x_revoke(0, &owner, &held),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(transition_pin_count, 1);
		}
		transition_content_busy = false;
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		if (scenario == 2)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR | BM_IO_IN_PROGRESS);
		else if (scenario == 3)
			pg_atomic_fetch_add_u64(&entry.generation, 1);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_held_x_revoke_retain(&held, UINT64_C(0x12340),
																		&retained, &refusal, NULL),
					 scenario < 2	 ? CLUSTER_PCM_OWN_OK
					 : scenario == 2 ? CLUSTER_PCM_OWN_CORRUPT
									 : CLUSTER_PCM_OWN_STALE);
		if (scenario >= 2) {
			UT_ASSERT_EQ(transition_pin_count, 1);
			(void)cluster_bufmgr_pcm_own_abandon_held_x_revoke_after_fail_closed(&held);
		}
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(held.flags, 0);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_source_tick_observation_gap_keeps_same_pin_until_completion)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnHeldXRevoke held;
	ResourceXAcquisitionRef ref = { 0 };
	PGIOAlignedBlock before;
	int sample_kind;

	for (sample_kind = PCM_X_SESSION_AUTH_CONNECTION_NOT_READY;
		 sample_kind <= PCM_X_SESSION_AUTH_CONNECTION_TORN + 1; sample_kind++) {
		memset(&held, 0, sizeof(held));
		transition_fixture(&buf, &entry, &held.revoking, false);
		buf.pcm_state = PCM_STATE_X;
		buf.buffer_type = BUF_TYPE_XCUR;
		held.revoking.pcm_state = PCM_STATE_X;
		held.revoking.buffer_type = BUF_TYPE_XCUR;
		held.buffer_id = 0;
		held.flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK;
		transition_base_pins = transition_pin_count = 1;
		pg_atomic_fetch_add_u32(&buf.state, BUF_REFCOUNT_ONE);
		memcpy(before.data, transition_page.data, BLCKSZ);
		source_finish_publishes = source_finish_defer_calls = source_finish_fuses
			= source_finish_owner_releases = 0;
		transition_content_busy = true;
		UT_ASSERT_EQ(source_finish_consume(&held, true), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(source_finish_defer_calls, 1);
		transition_content_busy = false;
		source_tick_held = &held;
		source_tick_sample = sample_kind > PCM_X_SESSION_AUTH_CONNECTION_TORN
								 ? PCM_X_SESSION_AUTH_OK
								 : (PcmXSessionAuthResult)sample_kind;
		source_tick_peer_result = sample_kind > PCM_X_SESSION_AUTH_CONNECTION_TORN
									  ? RESOURCE_X_APPLY_BAD_STATE
									  : RESOURCE_X_APPLY_APPLIED;
		source_tick_runs = source_tick_leaves = source_tick_notifications = 0;
		ref.assertion.resource = held.revoking.tag;
		ref.formation = 17;
		ref.acquisition_generation = 41;
		UT_ASSERT_EQ(cluster_gcs_block_resource_x_source_finish_tick(&ref),
					 RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(source_tick_runs, 0);
		UT_ASSERT_EQ(source_tick_leaves, 1);
		UT_ASSERT_EQ(source_tick_notifications, 0);
		UT_ASSERT_EQ(transition_pin_count, 1);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 1);
		UT_ASSERT_EQ(source_finish_owner_releases, 0);
		UT_ASSERT_EQ(source_finish_publishes, 0);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		source_tick_sample = PCM_X_SESSION_AUTH_OK;
		source_tick_peer_result = RESOURCE_X_APPLY_APPLIED;
		UT_ASSERT_EQ(cluster_gcs_block_resource_x_source_finish_tick(&ref),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(source_tick_runs, 1);
		UT_ASSERT_EQ(source_tick_notifications, 1);
		UT_ASSERT_EQ(source_finish_publishes, 1);
		UT_ASSERT_EQ(source_finish_owner_releases, 1);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
		UT_ASSERT_EQ(memcmp(before.data, transition_page.data, BLCKSZ), 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_source_copy_returns_post_replacement_image_type)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot revoking;
	ClusterPcmOwnSnapshot copied;
	PGIOAlignedBlock carrier;
	PGIOAlignedBlock source;
	XLogRecPtr lsn;
	uint64 scn;

	transition_fixture(&buf, &entry, &revoking, false);
	buf.pcm_state = (uint8)PCM_STATE_N;
	buf.buffer_type = (uint8)BUF_TYPE_PI;
	cluster_pcm_own_snapshot_locked(&buf, &revoking);
	memcpy(source.data, transition_page.data, BLCKSZ);
	transition_content_held = true;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_copy_source_image_exact(
					 &buf, &revoking, (Page)source.data, true, &copied, carrier.data, &lsn, &scn),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(copied.buffer_type, BUF_TYPE_CURRENT);
	UT_ASSERT_EQ(copied.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(copied.generation, 17);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_CURRENT);
	transition_content_held = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_snapshot_classifiers_use_the_captured_physical_inputs)
{
	const char *owners[] = { "\ncluster_bufmgr_pcm_own_n_assertion_candidate_exact(",
							 "\ncluster_bufmgr_pcm_own_n_retained_release_inflight_exact(",
							 "\ncluster_bufmgr_pcm_own_n_storage_candidate_exact(",
							 "\ncluster_bufmgr_pcm_own_n_direct_init_candidate_exact(",
							 "\ncluster_bufmgr_pcm_own_s_holder_candidate_exact(" };
	const char *forbidden[] = { "buf->pcm_state", "buf->buffer_type", "(buf_state & BM_",
								"cluster_pcm_own_fence_matches_locked(" };
	char *source = read_bufmgr_source();
	size_t i;
	size_t j;

	for (i = 0; i < lengthof(owners); i++) {
		const char *start = strstr(source, owners[i]);
		const char *end = start != NULL ? strstr(start, "\n}") : NULL;
		const char *capture
			= start != NULL ? strstr(start, "cluster_pcm_own_snapshot_locked(buf, &live)") : NULL;
		const char *compare
			= start != NULL ? strstr(start, "cluster_pcm_own_snapshot_equal_exact(&live,") : NULL;

		UT_ASSERT(start != NULL && end != NULL);
		if (start == NULL || end == NULL)
			continue;
		UT_ASSERT(capture != NULL && capture < end);
		UT_ASSERT(compare != NULL && compare < end);
		for (j = 0; j < lengthof(forbidden); j++) {
			const char *found = strstr(start, forbidden[j]);

			UT_ASSERT(found == NULL || found >= end);
		}
	}
	free(source);
}

static bool
pipe_read_byte(int fd)
{
	char byte;
	ssize_t nread;

	do {
		nread = read(fd, &byte, 1);
	} while (nread < 0 && errno == EINTR);
	return nread == 1;
}

static bool
pipe_write_byte(int fd)
{
	const char byte = 'x';
	ssize_t nwritten;

	do {
		nwritten = write(fd, &byte, 1);
	} while (nwritten < 0 && errno == EINTR);
	return nwritten == 1;
}

typedef struct ParallelStableCoverRace {
	ClusterPcmOwnEntry entries[4];
	pg_atomic_uint32 descriptor_state;
	ClusterPcmOwnResult begin_result;
	ClusterPcmOwnResult commit_result;
	uint64 token;
	uint64 committed_generation;
} ParallelStableCoverRace;

static void
parallel_stable_cover_race_init(ParallelStableCoverRace *race)
{
	int i;

	memset(race, 0, sizeof(*race));
	for (i = 0; i < lengthof(race->entries); i++) {
		pg_atomic_init_u64(&race->entries[i].generation, 0);
		pg_atomic_init_u64(&race->entries[i].reservation_token, 0);
		pg_atomic_init_u64(&race->entries[i].writer_activation_token, 0);
		pg_atomic_init_u64(&race->entries[i].resource_x_activation_generation, 0);
		pg_atomic_init_u32(&race->entries[i].flags, 0);
	}
	pg_atomic_init_u32(&race->descriptor_state, (uint32)PCM_STATE_N);
}

static void
parallel_stable_cover_child(ParallelStableCoverRace *race, int start_fd, int done_fd)
{
	if (!pipe_read_byte(start_fd))
		_exit(10);
	race->begin_result
		= cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &race->token);
	if (race->begin_result == CLUSTER_PCM_OWN_OK)
		race->commit_result
			= cluster_pcm_own_grant_commit_exact(0, 0, race->token, &race->committed_generation);
	if (race->commit_result == CLUSTER_PCM_OWN_OK)
		pg_atomic_write_u32(&race->descriptor_state, (uint32)PCM_STATE_S);
	if (!pipe_write_byte(done_fd))
		_exit(11);
	close(start_fd);
	close(done_fd);
	_exit(0);
}

static ParallelStableCoverRace *
run_parallel_stable_cover_race(void)
{
	ParallelStableCoverRace *race;
	int start_pipe[2] = { -1, -1 };
	int done_pipe[2] = { -1, -1 };
	int status;
	int rc;
	pid_t child;

	race = mmap(NULL, sizeof(*race), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANON, -1, 0);
	UT_ASSERT(race != MAP_FAILED);
	if (race == MAP_FAILED)
		return NULL;
	parallel_stable_cover_race_init(race);
	ClusterPcmOwnArray = race->entries;

	rc = pipe(start_pipe);
	UT_ASSERT_EQ(rc, 0);
	if (rc != 0)
		goto fail;
	rc = pipe(done_pipe);
	UT_ASSERT_EQ(rc, 0);
	if (rc != 0)
		goto fail;

	UT_ASSERT_EQ(pg_atomic_read_u32(&race->descriptor_state), (uint32)PCM_STATE_N);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child < 0)
		goto fail;
	if (child == 0) {
		close(start_pipe[1]);
		close(done_pipe[0]);
		parallel_stable_cover_child(race, start_pipe[0], done_pipe[1]);
	}
	close(start_pipe[0]);
	close(done_pipe[1]);
	UT_ASSERT(pipe_write_byte(start_pipe[1]));
	close(start_pipe[1]);
	UT_ASSERT(pipe_read_byte(done_pipe[0]));
	close(done_pipe[0]);
	UT_ASSERT_EQ(waitpid(child, &status, 0), child);
	UT_ASSERT(WIFEXITED(status) && WEXITSTATUS(status) == 0);
	return race;

fail:
	if (start_pipe[0] >= 0)
		close(start_pipe[0]);
	if (start_pipe[1] >= 0)
		close(start_pipe[1]);
	if (done_pipe[0] >= 0)
		close(done_pipe[0]);
	if (done_pipe[1] >= 0)
		close(done_pipe[1]);
	ClusterPcmOwnArray = NULL;
	munmap(race, sizeof(*race));
	return NULL;
}

/* Linux ARM's real CRC dispatcher logs its CPU choice. Keep DEBUG quiet,
 * but never turn its hardware/software disagreement ERROR into success. */
bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	return elevel >= ERROR;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	abort();
}

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *foundPtr)
{
	UT_ASSERT(size <= sizeof(fake_shmem.bytes));
	*foundPtr = fake_found;
	fake_found = true;
	return fake_shmem.bytes;
}

Size
mul_size(Size s1, Size s2)
{
	return s1 * s2;
}

void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

static void
reset_fixture(void)
{
	memset(&fake_shmem, 0xA5, sizeof(fake_shmem));
	fake_found = false;
	ClusterPcmOwnArray = NULL;
	cluster_pcm_own_shmem_init();
}

static void
assert_entry(uint64 generation, uint64 token, uint32 flags)
{
	UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[0].generation), generation);
	UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[0].reservation_token), token);
	UT_ASSERT_EQ(pg_atomic_read_u32(&ClusterPcmOwnArray[0].flags), flags);
}

static void
assert_writer_activation(uint64 token)
{
	UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[0].writer_activation_token), token);
}

static void
assert_resource_x_activation(uint64 generation)
{
	UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[0].resource_x_activation_generation),
				 generation);
}

UT_TEST(test_shmem_initializes_complete_entry)
{
	int i;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_shmem_size(), (Size)NBuffers * sizeof(ClusterPcmOwnEntry));
	UT_ASSERT_EQ(sizeof(ClusterPcmOwnEntry), 64);
	UT_ASSERT_EQ(offsetof(ClusterPcmOwnEntry, resource_x_activation_generation), 24);
	for (i = 0; i < NBuffers; i++) {
		UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[i].generation), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[i].reservation_token), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[i].writer_activation_token), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[i].resource_x_activation_generation),
					 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&ClusterPcmOwnArray[i].flags), 0);
		UT_ASSERT_EQ(ClusterPcmOwnArray[i].service_event_generation, 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[i].delivery_attempt), 0);
	}
}

UT_TEST(test_delivery_hold_blocks_idle_target_retag_after_caller_exit)
{
	ClusterPcmOwnEntry before;
	uint64 generation = 99;

	reset_fixture();
	/* No PG caller pin or grant reservation remains.  The instance still
	 * owes delivery into this descriptor.  Test the actual ordinary reuse
	 * primitive, not an emulation of the new delivery API. */
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].delivery_attempt, 41);
	memcpy(&before, &ClusterPcmOwnArray[0], sizeof(before));
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, &generation));
	UT_ASSERT_EQ(generation, 0);
	UT_ASSERT_EQ(memcmp(&before, &ClusterPcmOwnArray[0], sizeof(before)), 0);
}

UT_TEST(test_native_reservation_owner_wakes_exact_unlocked_slot)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	BufferDesc buf;
	ClusterPcmOwnEntry entries[2];
	ClusterPcmOwnSnapshot revoking, base;
	uint64 token = 0;
	uint32 state;

	transition_fixture(&buf, &entries[1], &revoking, false);
	buf.buf_id = 1;
	ClusterPcmOwnArray = entries;
	native_wait_buffer = &buf;
	native_wait_wakes = 0;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&buf, &revoking), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(native_wait_wakes, 1);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_abort_s_revoke(&buf, &revoking), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(native_wait_wakes, 1);
	state = transition_lock_header(&buf);
	cluster_pcm_own_snapshot_locked(&buf, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf.buf_id, base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&buf, state);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&buf, &base, token + 1),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(native_wait_wakes, 1);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(&buf, &base, token), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(native_wait_wakes, 2);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf.buf_id), 0);
	native_wait_buffer = NULL;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_delivery_hold_exact_t2_preserves_residency_until_real_t3)
{
	uint64 token = 0;
	uint64 committed = 0;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 0, 41), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 0, 41), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 0, 42), CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 1, 41), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 0, 42), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 1, 41), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 41);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_grant_begin_exact(0, 0, 42, &token),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_grant_begin_exact(0, 0, 41, &token), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 0, 41), CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_writer_grant_commit_exact(0, 0, token, &committed),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed, 1);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 41);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_bind_exact(0, 1, token, 51),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 1, 41), CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_clear_exact(0, 1, token, 51),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), 0);
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, NULL));
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 0, 41), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 1, 41), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_release_exact(0, 1, 41), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(cluster_pcm_own_gen_bump_checked(0, &committed));
	UT_ASSERT_EQ(committed, 2);
}

UT_TEST(test_delivery_hold_prevents_failed_direct_init_owner_from_aborting_delivery)
{
	uint64 token = 0;
	uint64 committed = 0;
	ClusterPcmOwnEntry before;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	/* Seed only the new residency field.  The production abort owner must
	 * not discard a token handed to instance-owned delivery after ERROR. */
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].delivery_attempt, 41);
	memcpy(&before, &ClusterPcmOwnArray[0], sizeof(before));
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 0, token, PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(memcmp(&before, &ClusterPcmOwnArray[0], sizeof(before)), 0);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, token, &committed), CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(committed, 0);
	UT_ASSERT_EQ(memcmp(&before, &ClusterPcmOwnArray[0], sizeof(before)), 0);
}

UT_TEST(test_delivery_hold_rejects_unrelated_s_or_x_reservation)
{
	uint64 token = 99;
	ClusterPcmOwnEntry before;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_delivery_hold_begin_exact(0, 0, 41), CLUSTER_PCM_OWN_OK);
	memcpy(&before, &ClusterPcmOwnArray[0], sizeof(before));
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(token, 0);
	UT_ASSERT_EQ(memcmp(&before, &ClusterPcmOwnArray[0], sizeof(before)), 0);
}

UT_TEST(test_real_delivery_residency_owns_exact_heap_vm_fsm_descriptor)
{
	int fork;
	int pending;

	for (fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		for (pending = 0; pending <= 1; pending++) {
			BufferDesc buf;
			ClusterPcmOwnEntry entry;
			ClusterPcmOwnSnapshot before;
			ClusterPcmOwnSnapshot after;
			ClusterPcmOwnSnapshot wrong;
			uint64 token = 21;
			uint64 generation = 0;
			uint32 flags = 0;
			ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;

			transition_fixture(&buf, &entry, &before, false);
			buf.tag.forkNum = fork;
			buf.pcm_state = PCM_STATE_N;
			buf.buffer_type = BUF_TYPE_CURRENT;
			pg_atomic_write_u32(&entry.flags, pending ? PCM_OWN_FLAG_GRANT_PENDING : 0);
			cluster_pcm_own_snapshot_locked(&buf, &before);
			wrong = before;
			wrong.tag.blockNum++;
			native_wait_buffer = &buf;
			native_wait_wakes = 0;
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_delivery_hold_begin_exact(&buf, &wrong, 41),
						 CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_delivery_hold_begin_exact(&buf, &before, 41),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_delivery_hold_begin_exact(&buf, &before, 41),
						 CLUSTER_PCM_OWN_OK);
			/* An existing GP acquired its delivery owner. The duplicate is silent. */
			UT_ASSERT_EQ(native_wait_wakes, pending ? 1 : 0);
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_snapshot_exact(&buf, &before.tag, 42, &after),
				CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_snapshot_exact(&buf, &before.tag, 41, &after),
				CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
			/* Actual BufferDesc eviction owner, with zero foreground pins. */
			UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(pg_atomic_read_u32(&buf.state)), 0);
			UT_ASSERT_EQ(cluster_pcm_own_eviction_commit_locked(&buf, &before, &generation, &flags),
						 CLUSTER_PCM_OWN_BUSY);
			UT_ASSERT(BufferTagsEqual(&buf.tag, &before.tag));
			UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
			if (pending)
				UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 17, token,
																	 PCM_OWN_FLAG_GRANT_PENDING),
							 CLUSTER_PCM_OWN_BUSY);
			else
				UT_ASSERT_EQ(
					cluster_bufmgr_pcm_own_delivery_begin_x_reservation(&buf, &before, 41, &token),
					CLUSTER_PCM_OWN_OK);
			/* The other path attached the GP to the original delivery. */
			UT_ASSERT_EQ(native_wait_wakes, 1);
			UT_ASSERT_EQ(cluster_pcm_own_writer_grant_commit_exact(0, 17, token, &generation),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(generation, 18);
			buf.pcm_state = PCM_STATE_X;
			buf.buffer_type = BUF_TYPE_XCUR;
			UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_bind_exact(0, 18, token, 41),
						 CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_clear_exact(0, 18, token, 41),
						 CLUSTER_PCM_OWN_OK);
			cluster_pcm_own_snapshot_locked(&buf, &after);
			wrong = after;
			wrong.generation--;
			native_wait_buffer = &buf;
			native_wait_wakes = 0;
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &wrong, 41, token),
				CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &after, 42, token),
				CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &after, 41, token - 1),
				CLUSTER_PCM_OWN_STALE); /* No first-release monotone exception. */
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &after, 41, token),
				CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
			UT_ASSERT_EQ(native_wait_wakes, 1);
			/* A completed T3 may be replayed after physical release but before
			 * the entry owner cleared its delivery debt. Only the same exact
			 * terminal incarnation is a release no-op. */
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &after, 41, token),
				CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(
				cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &wrong, 41, token),
				CLUSTER_PCM_OWN_STALE);
			UT_ASSERT_EQ(native_wait_wakes, 1);
			native_wait_buffer = NULL;
			/* Actual post-release reservation + refused-plan abort. No
			 * generation/bytes change, but the token is intentionally monotone. */
			{
				uint64 cancelled_token = 0;
				ClusterPcmOwnSnapshot cancelled;

				UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(
								 0, after.generation, PCM_OWN_FLAG_REVOKING, &cancelled_token),
							 CLUSTER_PCM_OWN_OK);
				UT_ASSERT_EQ(cancelled_token, after.reservation_token + 1);
				cluster_pcm_own_snapshot_locked(&buf, &cancelled);
				UT_ASSERT_EQ(
					cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &cancelled, 41, token),
					CLUSTER_PCM_OWN_INVALID);
				UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(
								 0, after.generation, cancelled_token, PCM_OWN_FLAG_REVOKING),
							 CLUSTER_PCM_OWN_OK);
				cluster_pcm_own_snapshot_locked(&buf, &cancelled);
				UT_ASSERT_EQ(cancelled.generation, after.generation);
				UT_ASSERT_EQ(cancelled.pcm_state, PCM_STATE_X);
				UT_ASSERT_EQ(cancelled.flags, 0);
				UT_ASSERT_EQ(cancelled.reservation_token, cancelled_token);
				UT_ASSERT_EQ(
					cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &cancelled, 41, token),
					CLUSTER_PCM_OWN_OK);
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_delivery_hold_release_exact(
								 &buf, &cancelled, 41, cancelled_token + 1),
							 CLUSTER_PCM_OWN_STALE);
				UT_ASSERT_EQ(cluster_bufmgr_pcm_own_delivery_hold_release_exact(&buf, &cancelled,
																				41, UINT64_MAX),
							 CLUSTER_PCM_OWN_INVALID);
			}
			UT_ASSERT_EQ(transition_pin_count, 0);
			UT_ASSERT(!transition_mapping_held && !transition_content_held);
			ClusterPcmOwnArray = saved;
		}
	}
}

UT_TEST(test_resource_x_activation_binding_is_exact_and_legacy_closed)
{
	uint64 committed_generation = 0;
	uint64 writer_token = 0;

	reset_fixture();
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &writer_token),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_writer_grant_commit_exact(0, 0, writer_token, &committed_generation),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed_generation, 1);
	assert_writer_activation(writer_token);
	assert_resource_x_activation(0);

	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation, writer_token, 0),
		CLUSTER_PCM_OWN_INVALID);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation + 1,
																  writer_token, 41),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation,
																  writer_token + 1, 41),
				 CLUSTER_PCM_OWN_STALE);
	assert_resource_x_activation(0);

	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation, writer_token, 41),
		CLUSTER_PCM_OWN_OK);
	assert_writer_activation(writer_token);
	assert_resource_x_activation(41);
	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation, writer_token, 41),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation, writer_token, 42),
		CLUSTER_PCM_OWN_STALE);
	assert_resource_x_activation(41);

	/* A generic legacy clear must not open a target Resource-X fence, and
	 * descriptor reuse cannot erase either live activation field. */
	UT_ASSERT_EQ(
		cluster_pcm_own_writer_activation_clear_exact(0, committed_generation, writer_token),
		CLUSTER_PCM_OWN_STALE);
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, NULL));
	assert_writer_activation(writer_token);
	assert_resource_x_activation(41);

	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_clear_exact(0, committed_generation,
																   writer_token, 42),
				 CLUSTER_PCM_OWN_STALE);
	assert_writer_activation(writer_token);
	assert_resource_x_activation(41);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_activation_clear_exact(0, committed_generation,
																   writer_token, 41),
				 CLUSTER_PCM_OWN_OK);
	assert_resource_x_activation(0);
	assert_writer_activation(0);
}

UT_TEST(test_resource_x_reconfig_neutralize_is_generation_exact_and_nonblocking)
{
	ClusterPcmOwnSnapshot live;
	BufferTag tag;
	uint64 committed_generation = 0;
	uint64 neutral_generation = 0;
	uint64 writer_token = 0;
	char *source;
	const char *neutralize;
	const char *neutralize_end;

	reset_fixture();
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &writer_token),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_writer_grant_commit_exact(0, 0, writer_token, &committed_generation),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_resource_x_activation_bind_exact(0, committed_generation, writer_token, 41),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_neutralize_exact(0, committed_generation, writer_token,
															 42, &neutral_generation),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(neutral_generation, 0);
	assert_writer_activation(writer_token);
	assert_resource_x_activation(41);
	UT_ASSERT_EQ(cluster_pcm_own_resource_x_neutralize_exact(0, committed_generation, writer_token,
															 41, &neutral_generation),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(neutral_generation, committed_generation + 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&ClusterPcmOwnArray[0].generation), neutral_generation);
	assert_writer_activation(0);
	assert_resource_x_activation(0);

	memset(&tag, 0, sizeof(tag));
	tag.spcOid = 1663;
	tag.dbOid = 1;
	tag.relNumber = 100;
	tag.forkNum = MAIN_FORKNUM;
	tag.blockNum = 72;
	memset(&live, 0, sizeof(live));
	live.tag = tag;
	live.generation = committed_generation;
	live.reservation_token = writer_token;
	live.writer_activation_token = writer_token;
	live.resource_x_activation_generation = 41;
	live.pcm_state = (uint8)PCM_STATE_X;
	UT_ASSERT(cluster_pcm_x_resource_x_r8_snapshot_exact(&tag, 17, 41, &live));
	UT_ASSERT(!cluster_pcm_x_resource_x_r8_snapshot_exact(&tag, 0, 41, &live));
	UT_ASSERT(!cluster_pcm_x_resource_x_r8_snapshot_exact(&tag, 17, 42, &live));

	source = read_bufmgr_source();
	neutralize = strstr(source, "\ncluster_bufmgr_resource_x_neutralize_exact(");
	neutralize_end = neutralize != NULL ? strstr(neutralize, "\n}\n") : NULL;
	UT_ASSERT_NOT_NULL(neutralize);
	UT_ASSERT_NOT_NULL(neutralize_end);
	if (neutralize != NULL && neutralize_end != NULL) {
		const char *quarantine = strstr(neutralize, "buf->pcm_state = (uint8)PCM_STATE_N");
		const char *raw_clear = strstr(neutralize, "cluster_pcm_own_resource_x_neutralize_exact(");

		UT_ASSERT_NOT_NULL(strstr(source, "PGRAC_PCM_X_FENCE_TERMINAL_OWNER(R8_NEUTRALIZE, tag,"));
		UT_ASSERT_NOT_NULL(strstr(neutralize, "BufTableLookup"));
		UT_ASSERT_NOT_NULL(strstr(neutralize, "cluster_pcm_x_resource_x_r8_snapshot_exact("));
		UT_ASSERT_NOT_NULL(strstr(neutralize, "cluster_pcm_own_resource_x_neutralize_exact("));
		UT_ASSERT_NOT_NULL(strstr(neutralize, "buf->pcm_state = (uint8)PCM_STATE_N"));
		UT_ASSERT_NOT_NULL(strstr(neutralize, "buf->buffer_type = (uint8)BUF_TYPE_PI"));
		UT_ASSERT_NOT_NULL(raw_clear);
		UT_ASSERT(quarantine != NULL && quarantine < raw_clear && raw_clear < neutralize_end);
		{
			const char *content_lock = strstr(neutralize, "BufferDescriptorGetContentLock");

			UT_ASSERT(content_lock == NULL || content_lock >= neutralize_end);
		}
	}
	free(source);
}

UT_TEST(test_writer_activation_fence_blocks_revoke_until_exact_clear)
{
	uint64 committed_generation = 0;
	uint64 revoke_token = UINT64_MAX;
	uint64 writer_token = 0;

	reset_fixture();
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &writer_token),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_own_writer_grant_commit_exact(0, 0, writer_token, &committed_generation),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed_generation, 1);
	assert_entry(1, writer_token, 0);
	assert_writer_activation(writer_token);

	/* The committed X and its not-yet-activated writer are one shared
	 * linearization.  A downgrade cannot reserve the same tuple. */
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 1, PCM_OWN_FLAG_REVOKING, &revoke_token),
		CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(revoke_token, 0);
	assert_entry(1, writer_token, 0);
	assert_writer_activation(writer_token);
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, NULL));

	pg_atomic_write_u64(&ClusterPcmOwnArray[0].writer_activation_token, writer_token + 1);
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 1, PCM_OWN_FLAG_REVOKING, &revoke_token),
		CLUSTER_PCM_OWN_CORRUPT);
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].writer_activation_token, writer_token);

	/* A delayed or wrong clear is an exact no-op. */
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_clear_exact(0, 0, writer_token),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_clear_exact(0, 1, writer_token + 1),
				 CLUSTER_PCM_OWN_STALE);
	assert_writer_activation(writer_token);

	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_clear_exact(0, 1, writer_token),
				 CLUSTER_PCM_OWN_OK);
	assert_writer_activation(0);
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 1, PCM_OWN_FLAG_REVOKING, &revoke_token),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(revoke_token, writer_token + 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 1, revoke_token, PCM_OWN_FLAG_REVOKING),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_gen_bump_checked(0, &committed_generation));
	UT_ASSERT_EQ(committed_generation, 2);
	assert_writer_activation(0);
}

UT_TEST(test_begin_abort_is_exact_and_monotonic)
{
	uint64 token = UINT64_MAX;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, 1);
	assert_entry(0, 1, PCM_OWN_FLAG_GRANT_PENDING);

	/* A second begin cannot overwrite or advance the live token. */
	token = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(token, 0);
	assert_entry(0, 1, PCM_OWN_FLAG_GRANT_PENDING);

	/* Old/wrong cleanup is a strict no-op. */
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 0, 2, PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 1, 1, PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_STALE);
	assert_entry(0, 1, PCM_OWN_FLAG_GRANT_PENDING);

	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 0, 1, PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_OK);
	assert_entry(0, 1, 0);

	/* A delayed duplicate abort cannot clear the next reservation. */
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, 2);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 0, 1, PCM_OWN_FLAG_GRANT_PENDING),
				 CLUSTER_PCM_OWN_STALE);
	assert_entry(0, 2, PCM_OWN_FLAG_GRANT_PENDING);
}

UT_TEST(test_invalid_live_flag_shapes_are_corrupt_not_busy)
{
	static const char *const classifier_contract[]
		= { "cluster_pcm_own_reservation_token_get", "cluster_pcm_own_flags_get",
			"cluster_pcm_own_classify_live_flags", "live_result != CLUSTER_PCM_OWN_OK",
			"return live_result" };
	char *source;
	uint64 token = UINT64_MAX;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 7);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags,
						PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(token, 0);
	assert_entry(0, 7, PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING);

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 7);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, (uint32)0x4);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(token, 0);
	assert_entry(0, 7, (uint32)0x4);

	/* Even a recognized singleton flag is corrupt without a published token. */
	reset_fixture();
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(token, 0);
	assert_entry(0, 0, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_classify_live_flags(0, 0), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_classify_live_flags(0, 7), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_own_classify_live_flags(PCM_OWN_FLAG_GRANT_PENDING, 7),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_classify_live_flags(PCM_OWN_FLAG_REVOKING, 7),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(
		cluster_pcm_own_classify_live_flags(PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING, 7),
		CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(cluster_pcm_own_classify_live_flags(PCM_OWN_FLAG_GRANT_PENDING, 0),
				 CLUSTER_PCM_OWN_CORRUPT);

	source = read_bufmgr_source();
	assert_ordered_in_function(source, "\ncluster_pcm_own_bump_failure(", "\nstatic ",
							   classifier_contract, lengthof(classifier_contract));
	free(source);
}

UT_TEST(test_remote_s_holder_pending_grant_is_retryable_busy)
{
	ClusterPcmOwnSnapshot snapshot;

	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.pcm_state = (uint8)PCM_STATE_N;
	snapshot.flags = PCM_OWN_FLAG_GRANT_PENDING;
	snapshot.reservation_token = 1;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_BUSY);

	/* The narrow retry classification must not hide malformed reservation
	 * evidence or an already active writer/Resource-X fence. */
	snapshot.reservation_token = 0;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_CORRUPT);
	snapshot.reservation_token = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_CORRUPT);
	snapshot.reservation_token = 1;
	snapshot.generation = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_CORRUPT);
	snapshot.generation = 0;
	snapshot.writer_activation_token = 1;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_CORRUPT);
	snapshot.writer_activation_token = 0;
	snapshot.resource_x_activation_generation = 1;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_CORRUPT);

	/* Clean S remains owned by the existing exact candidate path. */
	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.pcm_state = (uint8)PCM_STATE_S;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_pending_grant_result(&snapshot),
				 CLUSTER_PCM_OWN_INVALID);
}

UT_TEST(test_real_remote_s_candidate_waits_for_exact_local_reservation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before, after;
	uint32 flags[] = { PCM_OWN_FLAG_GRANT_PENDING, PCM_OWN_FLAG_REVOKING };
	uint64 token;
	uint32 state;

	for (int i = 0; i < lengthof(flags); i++) {
		n_predecessor_fixture(&buf, &entry, BUF_TYPE_SCUR);
		buf.pcm_state = PCM_STATE_S;
		buf.tag.forkNum = MAIN_FORKNUM;
		buf.tag.blockNum = 12516;
		state = transition_lock_header(&buf);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 48, flags[i], &token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&buf, state);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_s_holder_candidate_exact(&buf, &before),
					 CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &after), CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&before, &after));
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_LOCKED) == 0);
		state = transition_lock_header(&buf);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, 48, token, flags[i]),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&buf, state);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &after), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_s_holder_candidate_exact(&buf, &after),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_s_holder_candidate_exact(&buf, &before),
					 CLUSTER_PCM_OWN_STALE);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_real_remote_s_candidate_preserves_corruption_and_observation_guards)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot before, after;

	for (int leg = 0; leg < 16; leg++) {
		n_predecessor_fixture(&buf, &entry, BUF_TYPE_SCUR);
		buf.pcm_state = PCM_STATE_S;
		pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
		switch (leg) {
		case 0:
			pg_atomic_write_u32(&entry.flags, 3);
			break;
		case 1:
			pg_atomic_write_u32(&entry.flags, 4);
			break;
		case 2:
			pg_atomic_write_u64(&entry.reservation_token, 0);
			break;
		case 3:
			pg_atomic_write_u64(&entry.reservation_token, UINT64_MAX);
			break;
		case 4:
			pg_atomic_write_u64(&entry.generation, UINT64_MAX);
			break;
		case 5:
			pg_atomic_write_u64(&entry.writer_activation_token, 48);
			break;
		case 6:
			pg_atomic_write_u64(&entry.resource_x_activation_generation, 1);
			break;
		case 7:
			buf.buffer_type = BUF_TYPE_PI;
			break;
		case 8:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			break;
		case 9:
			pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
			break;
		case 12:
		case 13:
		case 14:
		case 15:
			pg_atomic_write_u32(&entry.flags, 0);
			pg_atomic_fetch_or_u32(&buf.state, leg == 12   ? BM_IO_IN_PROGRESS
											   : leg == 13 ? BM_DIRTY
											   : leg == 14 ? BM_JUST_DIRTIED
														   : BM_CHECKPOINT_NEEDED);
			break;
		default:
			break;
		}
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
		if (leg == 10)
			before.tag.blockNum++;
		if (leg == 11)
			before.generation++;
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_s_holder_candidate_exact(&buf, &before),
					 leg >= 12	 ? CLUSTER_PCM_OWN_BUSY
					 : leg >= 10 ? CLUSTER_PCM_OWN_STALE
								 : CLUSTER_PCM_OWN_CORRUPT);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &after), CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(after.flags, pg_atomic_read_u32(&entry.flags));
		UT_ASSERT_EQ(after.reservation_token, pg_atomic_read_u64(&entry.reservation_token));
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_LOCKED) == 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_remote_s_holder_stable_n_replay_requires_exact_idle_tuple)
{
	ClusterPcmOwnSnapshot snapshot;

	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.pcm_state = (uint8)PCM_STATE_N;
	snapshot.generation = 2;
	snapshot.reservation_token = 2;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_OK);

	/* Stable-N idempotence is narrower than the general N assertion shape:
	 * it requires the finite monotonic token left by a committed revoke and
	 * rejects every live or residual ownership axis instead of manufacturing
	 * replay identity. */
	snapshot.generation = 0;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_STALE);
	snapshot.generation = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_CORRUPT);
	snapshot.generation = 2;
	snapshot.flags = PCM_OWN_FLAG_REVOKING;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_BUSY);
	snapshot.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_OK);
	snapshot.reservation_token = 0;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_STALE);
	snapshot.reservation_token = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_CORRUPT);
	snapshot.reservation_token = 2;
	snapshot.writer_activation_token = 1;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_CORRUPT);
	snapshot.writer_activation_token = 0;
	snapshot.resource_x_activation_generation = 1;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_CORRUPT);
	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.pcm_state = (uint8)PCM_STATE_S;
	snapshot.generation = 2;
	UT_ASSERT_EQ(cluster_pcm_x_remote_s_holder_stable_n_result(&snapshot), CLUSTER_PCM_OWN_INVALID);
}

UT_TEST(test_grant_commit_is_exact_and_bumps_once)
{
	uint64 token;
	uint64 committed = UINT64_MAX;

	reset_fixture();
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);

	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, token + 1, &committed),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(0, token, PCM_OWN_FLAG_GRANT_PENDING);

	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, token, &committed), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed, 1);
	assert_entry(1, token, 0);

	committed = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, token, &committed),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(1, token, 0);

	/* A competing well-formed lifecycle is BUSY; a malformed tuple is
	 * corruption.  Neither may be flattened into a retryable stale result. */
	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 9);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, 9, &committed), CLUSTER_PCM_OWN_BUSY);
	assert_entry(0, 9, PCM_OWN_FLAG_REVOKING);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags,
						PCM_OWN_FLAG_REVOKING | PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 0, 9, &committed), CLUSTER_PCM_OWN_CORRUPT);
	assert_entry(0, 9, PCM_OWN_FLAG_REVOKING | PCM_OWN_FLAG_GRANT_PENDING);
}

UT_TEST(test_s_revoke_handoff_reuses_exact_token_and_bumps_once)
{
	uint64 committed = UINT64_MAX;
	uint64 token;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 7, PCM_OWN_FLAG_REVOKING, &token),
				 CLUSTER_PCM_OWN_OK);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING);

	/* Stale identities cannot steal or rewrite the source revoke lifecycle. */
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 8, token), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token + 1),
				 CLUSTER_PCM_OWN_STALE);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING);

	/* Handoff changes only the role of the same source lifecycle. */
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token), CLUSTER_PCM_OWN_OK);
	assert_entry(7, token, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token), CLUSTER_PCM_OWN_OK);
	assert_entry(7, token, PCM_OWN_FLAG_GRANT_PENDING);

	/* Malformed live tuples are corruption, never a stale/duplicate handoff. */
	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, token);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags,
						PCM_OWN_FLAG_REVOKING | PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token),
				 CLUSTER_PCM_OWN_CORRUPT);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING | PCM_OWN_FLAG_GRANT_PENDING);
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 0);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token),
				 CLUSTER_PCM_OWN_CORRUPT);
	assert_entry(7, 0, PCM_OWN_FLAG_REVOKING);

	/* Restore the exact handed-off tuple before its sole generation bump. */
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, token);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 7, token, &committed), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed, 8);
	assert_entry(8, token, 0);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token), CLUSTER_PCM_OWN_STALE);
}

UT_TEST(test_revoke_handoff_kinds_cover_n_s_x_with_one_lifecycle)
{
	ClusterPcmOwnSnapshot base;
	ClusterPcmOwnSnapshot live;
	uint64 committed = UINT64_MAX;
	uint64 token;
	uint8 states[] = { (uint8)PCM_STATE_N, (uint8)PCM_STATE_S, (uint8)PCM_STATE_X };
	ClusterPcmXGrantReservationKind expected_kinds[]
		= { CLUSTER_PCM_X_GRANT_RESERVATION_N_REVOKE_HANDOFF,
			CLUSTER_PCM_X_GRANT_RESERVATION_S_REVOKE_HANDOFF,
			CLUSTER_PCM_X_GRANT_RESERVATION_X_REVOKE_HANDOFF };
	int i;

	/* The added handoff arms must not broaden or shadow the ordinary new-token
	 * N reservation. */
	memset(&base, 0, sizeof(base));
	base.generation = 7;
	base.reservation_token = 4;
	base.pcm_state = (uint8)PCM_STATE_N;
	live = base;
	live.reservation_token = 5;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, 5),
				 CLUSTER_PCM_X_GRANT_RESERVATION_N_NEW);
	UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, 4),
				 CLUSTER_PCM_X_GRANT_RESERVATION_INVALID);

	for (i = 0; i < lengthof(states); i++) {
		reset_fixture();
		pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 7, PCM_OWN_FLAG_REVOKING, &token),
					 CLUSTER_PCM_OWN_OK);

		memset(&base, 0, sizeof(base));
		base.generation = 7;
		base.reservation_token = token;
		base.flags = PCM_OWN_FLAG_REVOKING;
		base.pcm_state = states[i];
		live = base;
		live.flags = PCM_OWN_FLAG_GRANT_PENDING;

		UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, token), expected_kinds[i]);
		UT_ASSERT_EQ(cluster_pcm_own_revoke_to_grant_handoff_exact(0, 7, token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, 7, token, &committed),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(committed, 8);
		assert_entry(8, token, 0);
	}
}

/*
 * Protocol pin for the t/400 fast-fail finish family (2026-07-20, loop9 and
 * loop10b DETAIL): a fresh-token GRANT_PENDING reservation taken from an
 * S/flags=0 base ("S_NEW" -- a stale-cover fallback wrongly entering the
 * legacy master acquire after an in-window X->S downgrade) must NEVER
 * become a legal finish shape.  Writer conversions are ordered by the
 * convert queue's FIFO/WFG; legalizing this shape at the finish would let
 * that fallback bypass the arbitration entirely (the original S3 unordered
 * multi-writer defect).  The fallback must re-enter the queue instead;
 * this classifier keeps refusing the bypass.
 */
UT_TEST(test_s_new_fresh_token_finish_shape_stays_invalid)
{
	ClusterPcmOwnSnapshot base;
	ClusterPcmOwnSnapshot live;

	/* The exact loop9/loop10b production tuple stays refused. */
	memset(&base, 0, sizeof(base));
	base.generation = 10;
	base.reservation_token = 5;
	base.pcm_state = (uint8)PCM_STATE_S;
	live = base;
	live.reservation_token = 6;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, 6),
				 CLUSTER_PCM_X_GRANT_RESERVATION_INVALID);

	/* A fresh-token X base is refused the same way: a live X cover never
	 * re-acquires through this path. */
	base.pcm_state = (uint8)PCM_STATE_X;
	live = base;
	live.reservation_token = 6;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, 6),
				 CLUSTER_PCM_X_GRANT_RESERVATION_INVALID);
}

UT_TEST(test_parallel_s_cover_is_rechecked_before_new_reservation)
{
	ParallelStableCoverRace *race;
	ClusterPcmOwnSnapshot base;
	ClusterPcmOwnSnapshot live;
	uint64 fresh_token = 0;

	/* The requester performs the optimistic probe before the peer publishes
	 * the compatible S grant for the same buffer. */
	race = run_parallel_stable_cover_race();
	if (race == NULL)
		return;
	UT_ASSERT_EQ(race->begin_result, CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(race->commit_result, CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(race->token, 1);
	UT_ASSERT_EQ(race->committed_generation, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&race->descriptor_state), (uint32)PCM_STATE_S);
	assert_entry(1, 1, 0);

	/* This is the exact entrance-race failure shape.  If bufmgr does not
	 * consume the stable cover under header authority, the raw begin can mint
	 * token 2 and strict finish correctly rejects the resulting S_NEW tuple. */
	memset(&base, 0, sizeof(base));
	base.generation = 1;
	base.reservation_token = 1;
	base.pcm_state = (uint8)PCM_STATE_S;
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, 1, PCM_OWN_FLAG_GRANT_PENDING, &fresh_token),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(fresh_token, 2);
	assert_entry(1, 2, PCM_OWN_FLAG_GRANT_PENDING);
	live = base;
	live.reservation_token = fresh_token;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT_EQ(cluster_pcm_x_grant_reservation_kind(&live, &base, fresh_token),
				 CLUSTER_PCM_X_GRANT_RESERVATION_INVALID);

	/* Exercise the production cover predicate directly.  S readers may accept
	 * a stable successor generation; X writers remain generation-exact. */
	UT_ASSERT(cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_S, 1, 1,
														  (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_S, 1, 1, (uint8)PCM_STATE_S, PCM_OWN_FLAG_GRANT_PENDING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_X, 1, 1,
														   (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_X, 1, 2,
														   (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_S, 1, 2,
														  (uint8)PCM_STATE_S, 0, 0, 0));

	ClusterPcmOwnArray = NULL;
	UT_ASSERT_EQ(munmap(race, sizeof(*race)), 0);
}

UT_TEST(test_share_cover_reverify_accepts_stable_successor_grant)
{
	/* Once content authority is held, a stable current S/X successor is the
	 * exact node-level grant for a read.  Generation drift alone must not open
	 * a fresh legacy reservation from S (the forbidden S_NEW shape). */
	UT_ASSERT(cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_S, UINT64_C(13), UINT64_C(14), (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_S, UINT64_C(13), UINT64_C(14), (uint8)PCM_STATE_X, 0, 0, 0));

	/* A writer keeps the stricter generation-exact gate and must re-enter the
	 * convert queue after any ownership round.  A non-covering or live
	 * lifecycle remains closed for both modes. */
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_X, UINT64_C(13), UINT64_C(14), (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_X, UINT64_C(14), UINT64_C(14), (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_X, UINT64_C(14), UINT64_C(14), (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_S, UINT64_C(14),
														   UINT64_C(14), (uint8)PCM_STATE_S,
														   PCM_OWN_FLAG_GRANT_PENDING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_S, UINT64_C(14),
														   UINT64_C(14), (uint8)PCM_STATE_S,
														   PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_N, UINT64_C(14), UINT64_C(14), (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_X, UINT64_C(14),
														   UINT64_C(14), (uint8)PCM_STATE_X, 0,
														   UINT64_C(91), 0));
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts((uint8)PCM_LOCK_MODE_X, UINT64_C(14),
														   UINT64_C(14), (uint8)PCM_STATE_X, 0,
														   UINT64_C(91), UINT64_C(22)));
}

UT_TEST(test_revoke_commit_is_exact_and_classifies_live_races)
{
	uint64 committed = UINT64_MAX;
	uint64 token;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 7, PCM_OWN_FLAG_REVOKING, &token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, 1);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING);

	/* A delayed/wrong lifecycle must not clear the current revoke. */
	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, 7, token + 1, &committed),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING);

	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, 7, token, &committed), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed, 8);
	assert_entry(8, token, 0);

	/* A duplicate cannot bump the ownership generation twice. */
	committed = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, 7, token, &committed),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(8, token, 0);

	/* A different well-formed lifecycle is contention, not corruption. */
	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 9);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, 0, 9, &committed), CLUSTER_PCM_OWN_BUSY);
	assert_entry(0, 9, PCM_OWN_FLAG_GRANT_PENDING);

	/* Malformed live metadata is corruption, not ordinary contention. */
	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 9);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags,
						PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, 0, 9, &committed), CLUSTER_PCM_OWN_CORRUPT);
	assert_entry(0, 9, PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING);
}

UT_TEST(test_revoke_retain_commit_keeps_exact_token_until_release)
{
	ClusterPcmOwnEvictionCapture capture;
	uint64 committed = UINT64_MAX;
	uint64 token;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 7, PCM_OWN_FLAG_REVOKING, &token),
				 CLUSTER_PCM_OWN_OK);

	/* The retained commit bumps ownership exactly once but deliberately keeps
	 * the same live token: descriptor reuse remains fail-closed until the
	 * matching DRAIN/RELEASE_IMAGE arrives. */
	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_commit_exact(0, 7, token + 1, &committed),
				 CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(7, token, PCM_OWN_FLAG_REVOKING);

	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_commit_exact(0, 7, token, &committed),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(committed, 8);
	assert_entry(8, token, PCM_OWN_FLAG_REVOKING);

	memset(&capture, 0, sizeof(capture));
	capture.generation = committed;
	capture.reservation_token = token;
	capture.flags = PCM_OWN_FLAG_REVOKING;
	UT_ASSERT(!cluster_pcm_own_eviction_reuse_allowed(&capture));

	/* A stale DRAIN from either the pre-commit generation or a prior token is
	 * a strict no-op and cannot unpin a newer retained round. */
	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(0, 7, token), CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(0, 8, token + 1),
				 CLUSTER_PCM_OWN_STALE);
	assert_entry(8, token, PCM_OWN_FLAG_REVOKING);

	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(0, 8, token), CLUSTER_PCM_OWN_OK);
	assert_entry(8, token, 0);
	UT_ASSERT_EQ(cluster_pcm_own_revoke_retain_release_exact(0, 8, token), CLUSTER_PCM_OWN_STALE);
}

UT_TEST(test_revoke_commit_exhaustion_is_side_effect_free)
{
	uint64 committed = UINT64_MAX;
	uint64 token;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, UINT64_MAX);
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, 17);
	pg_atomic_write_u32(&ClusterPcmOwnArray[0].flags, PCM_OWN_FLAG_REVOKING);
	token = 17;

	UT_ASSERT_EQ(cluster_pcm_own_revoke_commit_exact(0, UINT64_MAX, token, &committed),
				 CLUSTER_PCM_OWN_EXHAUSTED);
	UT_ASSERT_EQ(committed, 0);
	assert_entry(UINT64_MAX, token, PCM_OWN_FLAG_REVOKING);
}

UT_TEST(test_token_and_generation_never_wrap)
{
	uint64 token = UINT64_MAX;
	uint64 last_token;
	uint64 generation = 0;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].reservation_token, UINT64_MAX);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 0, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_EXHAUSTED);
	UT_ASSERT_EQ(token, 0);
	assert_entry(0, UINT64_MAX, 0);

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, UINT64_MAX - 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, UINT64_MAX - 1,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	last_token = token;
	UT_ASSERT_EQ(cluster_pcm_own_grant_commit_exact(0, UINT64_MAX - 1, token, &generation),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(generation, UINT64_MAX);
	assert_entry(UINT64_MAX, token, 0);

	/* MAX is terminal: begin must fail before token/flag side effects. */
	token = UINT64_MAX;
	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(0, UINT64_MAX, PCM_OWN_FLAG_GRANT_PENDING, &token),
		CLUSTER_PCM_OWN_EXHAUSTED);
	UT_ASSERT_EQ(token, 0);
	assert_entry(UINT64_MAX, last_token, 0);
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, &generation));
	UT_ASSERT_EQ(generation, UINT64_MAX);
	assert_entry(UINT64_MAX, last_token, 0);
}

UT_TEST(test_ordinary_generation_bump_rejects_live_reservation)
{
	uint64 generation = UINT64_MAX;
	uint64 token;

	reset_fixture();
	pg_atomic_write_u64(&ClusterPcmOwnArray[0].generation, 7);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, 7, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);

	/* Only the token-exact finish/revoke lifecycle may advance generation
	 * while a transient ownership flag is live.  The ordinary transition
	 * helper must be a no-op so it cannot bypass the reservation token. */
	UT_ASSERT(!cluster_pcm_own_gen_bump_checked(0, &generation));
	UT_ASSERT_EQ(generation, 7);
	assert_entry(7, token, PCM_OWN_FLAG_GRANT_PENDING);

	/* The same helper remains valid after exact cleanup makes the entry idle. */
	reset_fixture();
	UT_ASSERT(cluster_pcm_own_gen_bump_checked(0, &generation));
	UT_ASSERT_EQ(generation, 1);
	assert_entry(1, 0, 0);
}

UT_TEST(test_eviction_rejects_live_reservation_and_exhaustion)
{
	ClusterPcmOwnEvictionCapture capture;

	memset(&capture, 0, sizeof(capture));
	capture.generation = 9;
	UT_ASSERT(cluster_pcm_own_eviction_reuse_allowed(&capture));

	capture.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT(!cluster_pcm_own_eviction_reuse_allowed(&capture));
	capture.flags = PCM_OWN_FLAG_REVOKING;
	UT_ASSERT(!cluster_pcm_own_eviction_reuse_allowed(&capture));
	capture.flags = 0;
	capture.reservation_token = 3;
	/* The single token is monotonic and remains nonzero while idle; flags are
	 * the only active-lifecycle marker. */
	UT_ASSERT(cluster_pcm_own_eviction_reuse_allowed(&capture));
	capture.generation = UINT64_MAX;
	UT_ASSERT(!cluster_pcm_own_eviction_reuse_allowed(&capture));
}

UT_TEST(test_target_eviction_bufferdesc_lifecycle_is_reversible_before_local_commit)
{
	static const char *const begin_contract[]
		= { "base->pcm_state != (uint8) PCM_STATE_X",
			"cluster_pcm_own_fence_matches_locked(buf, base)",
			"cluster_pcm_own_reservation_begin_exact", "PCM_OWN_FLAG_REVOKING",
			"cluster_pcm_own_snapshot_locked(buf, revoking_out)" };
	static const char *const finish_contract[]
		= { "expected_revoking->pcm_state != (uint8) PCM_STATE_X",
			"expected_revoking->flags != PCM_OWN_FLAG_REVOKING",
			"cluster_pcm_own_fence_matches_locked(buf, expected_revoking)",
			"cluster_pcm_own_revoke_commit_exact",
			"buf->pcm_state = (uint8) PCM_STATE_N",
			"cluster_pcm_own_snapshot_locked(buf, committed_n_out)" };
	static const char *const abort_contract[]
		= { "cluster_pcm_own_fence_matches_locked(buf, expected_revoking)",
			"cluster_pcm_own_reservation_abort_exact", "PCM_OWN_FLAG_REVOKING",
			"cluster_pcm_own_snapshot_locked(buf, restored_x_out)" };
	char *source = read_bufmgr_source();

	/* The TARGET cached-X release proof must be frozen while the descriptor is
	 * still X.  These helpers define the reversible BufferDesc half: begin
	 * publishes an exact REVOKING token without changing mode or tag, finish is
	 * the sole X->N generation bump, and abort restores the same X residency.
	 * Stale identity is rejected before any sidecar mutation. */
	assert_ordered_in_function(
		source, "\ncluster_pcm_own_eviction_begin_locked(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_eviction_finish_locked(", begin_contract,
		lengthof(begin_contract));
	assert_ordered_in_function(
		source, "\ncluster_pcm_own_eviction_finish_locked(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_eviction_abort_locked(", finish_contract,
		lengthof(finish_contract));
	assert_ordered_in_function(
		source, "\ncluster_pcm_own_eviction_abort_locked(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_eviction_commit_locked(", abort_contract,
		lengthof(abort_contract));
	free(source);
}

static char *
read_bufmgr_source(void)
{
	FILE *file;
	long length;
	char *source;

	file = fopen(BUFMGR_SOURCE_PATH, "rb");
	UT_ASSERT_NOT_NULL(file);
	UT_ASSERT_EQ(fseek(file, 0, SEEK_END), 0);
	length = ftell(file);
	UT_ASSERT(length > 0);
	UT_ASSERT_EQ(fseek(file, 0, SEEK_SET), 0);
	source = malloc((size_t)length + 1);
	UT_ASSERT_NOT_NULL(source);
	UT_ASSERT_EQ(fread(source, 1, (size_t)length, file), (size_t)length);
	source[length] = '\0';
	fclose(file);
	return source;
}

static void
assert_commit_before_tail(const char *source, const char *function_start, const char *function_end)
{
	const char *begin = strstr(source, function_start);
	const char *end;
	const char *commit;
	const char *tail;

	UT_ASSERT_NOT_NULL(begin);
	if (begin == NULL)
		return;
	end = strstr(begin + strlen(function_start), function_end);
	UT_ASSERT_NOT_NULL(end);
	if (end == NULL)
		return;
	commit = strstr(begin, "cluster_pcm_own_eviction_commit_locked");
	tail = strstr(begin, "InvalidateBufferCommitTailLocked");
	UT_ASSERT_NOT_NULL(commit);
	UT_ASSERT_NOT_NULL(tail);
	if (commit == NULL || tail == NULL)
		return;
	UT_ASSERT(commit < tail);
	UT_ASSERT(commit < end);
	UT_ASSERT(tail < end);
}

static int
count_occurrences(const char *source, const char *needle)
{
	int count = 0;
	size_t needle_length = strlen(needle);

	while ((source = strstr(source, needle)) != NULL) {
		count++;
		source += needle_length;
	}
	return count;
}

static void
assert_ordered_in_function(const char *source, const char *function_start, const char *function_end,
						   const char *const *needles, int needle_count)
{
	const char *cursor = strstr(source, function_start);
	const char *end;
	int i;

	UT_ASSERT_NOT_NULL(cursor);
	if (cursor == NULL)
		return;
	end = strstr(cursor + strlen(function_start), function_end);
	UT_ASSERT_NOT_NULL(end);
	if (end == NULL)
		return;

	for (i = 0; i < needle_count; i++) {
		cursor = strstr(cursor, needles[i]);
		if (cursor == NULL) {
			printf("# Missing ordered source token: %s\n", needles[i]);
			UT_ASSERT_NOT_NULL(cursor);
			return;
		}
		UT_ASSERT(cursor < end);
		if (cursor >= end)
			return;
		cursor += strlen(needles[i]);
	}
}

static void
assert_source_range_contains(const char *start, const char *end, const char *needle)
{
	const char *found;

	UT_ASSERT_NOT_NULL(start);
	UT_ASSERT_NOT_NULL(end);
	if (start == NULL || end == NULL)
		return;
	found = strstr(start, needle);
	UT_ASSERT_NOT_NULL(found);
	if (found != NULL)
		UT_ASSERT(found < end);
}

UT_TEST(test_bufmgr_d5a_commitlocked_uses_locked_commit_and_saved_tag_release)
{
	static const char *const commit_contract[]
		= { "ClusterPcmOwnEvictionCapture eviction_capture",
			"cluster_pcm_own_eviction_capture_locked", "cluster_pcm_own_eviction_commit_locked",
			"eviction_result != CLUSTER_PCM_OWN_OK", "InvalidateBufferCommitTailLocked" };
	static const char *const tail_contract[]
		= { "InvalidateBufferUnmapLocked(buf, oldTag, oldHash, oldPartitionLock, buf_state)",
			"cluster_pcm_lock_release_saved_tag_for_eviction(", "*oldTag,",
			"StrategyFreeBuffer(buf)" };
	static const char *const unmap_contract[]
		= { "ClearBufferTag(&buf->tag)", "UnlockBufHdr", "BufTableDelete(oldTag, oldHash)",
			"LWLockRelease(oldPartitionLock)" };
	char *source = read_bufmgr_source();

	/* Descriptor reuse is a single header-authority commit.  A live token,
	 * exhausted generation, or tuple mismatch must leave the old tag resident
	 * and return fail-closed; only an exact successful commit may clear the tag
	 * and later release the master holder by the saved immutable tag. */
	assert_commit_before_tail(source, "\nInvalidateBufferCommitLocked(",
							  "\n/*\n * InvalidateBufferCommitTailLocked");
	assert_ordered_in_function(source, "\nInvalidateBufferCommitLocked(",
							   "\n/*\n * InvalidateBufferCommitTailLocked", commit_contract,
							   lengthof(commit_contract));
	assert_ordered_in_function(source, "\nInvalidateBufferUnmapLocked(",
							   "\nInvalidateBufferCommitTailLocked(", unmap_contract,
							   lengthof(unmap_contract));
	assert_ordered_in_function(source, "\nInvalidateBufferCommitTailLocked(",
							   "\n/*\n * InvalidateBufferTry", tail_contract,
							   lengthof(tail_contract));
	UT_ASSERT_NOT_NULL(strstr(source, "static bool\nInvalidateBufferCommitLocked"));
	UT_ASSERT_NOT_NULL(strstr(source, "cluster_pcm_lock_release_saved_tag_for_eviction"));
	UT_ASSERT_NULL(strstr(source, "buf->tag = *oldTag"));
	free(source);
}

UT_TEST(test_bufmgr_abort_cleanup_is_never_silent)
{
	static const char *const normal_cleanup[]
		= { "cluster_pcm_own_abort_grant_reservation", "CLUSTER_PCM_OWN_OK", "ereport(ERROR" };
	static const char *const error_cleanup[]
		= { "cluster_pcm_own_abort_grant_reservation", "CLUSTER_PCM_OWN_OK", "elog(LOG" };
	char *source = read_bufmgr_source();

	/* Every normal false/READ_IMAGE exit must prove exact cleanup or ERROR.
	 * During PG_CATCH, preserve the original error but emit LOG evidence when
	 * exact cleanup did not converge.  No call may discard the result. */
	UT_ASSERT_NULL(strstr(source, "(void) cluster_pcm_own_abort_grant_reservation"));
	assert_ordered_in_function(source, "\ncluster_pcm_own_abort_grant_or_error(",
							   "\nstatic void\ncluster_pcm_own_abort_grant_after_error(",
							   normal_cleanup, lengthof(normal_cleanup));
	assert_ordered_in_function(
		source, "\ncluster_pcm_own_abort_grant_after_error(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_abort_grant_after_master_rollback(",
		error_cleanup, lengthof(error_cleanup));
	free(source);
}

UT_TEST(test_bufmgr_legacy_rollback_is_isolated_from_ordinary_acquisition)
{
	static const char *const rollback_contract[]
		= { "cluster_pcm_own_finish_grant_reservation",
			"PG_TRY",
			"cluster_pcm_lock_release_buffer_for_eviction",
			"PG_CATCH",
			"elog(LOG",
			"PG_RE_THROW",
			"cluster_pcm_own_abort_grant_after_master_rollback",
			"ereport(ERROR" };
	char *source = read_bufmgr_source();
	const char *ordinary = strstr(source, "\ncluster_bufmgr_pcm_lock_shared(");
	const char *ordinary_end
		= ordinary != NULL ? strstr(ordinary, "/* End ordinary resident SHARE driver. */") : NULL;
	const char *legacy
		= ordinary != NULL ? strstr(ordinary, "cluster_pcm_own_finish_grant_or_rollback(") : NULL;

	/* The old exact rollback remains guarded, but neither ordinary S nor X
	 * calls it. Ordinary acquisition owns its original episode cleanup. */
	UT_ASSERT_EQ(count_occurrences(source, "cluster_pcm_own_finish_grant_or_rollback("), 1);
	UT_ASSERT_NOT_NULL(ordinary);
	UT_ASSERT_NOT_NULL(ordinary_end);
	if (ordinary_end != NULL)
		UT_ASSERT(legacy == NULL || legacy >= ordinary_end);
	assert_source_range_contains(ordinary, ordinary_end, "cluster_gcs_block_resident_read_begin(");
	assert_source_range_contains(ordinary, ordinary_end, "cluster_bufmgr_first_fill_error");
	assert_ordered_in_function(source, "\ncluster_pcm_own_finish_grant_or_rollback(", "\nstatic ",
							   rollback_contract, lengthof(rollback_contract));
	free(source);
}

UT_TEST(test_bufmgr_s_base_rollback_normalizes_to_n_under_header_authority)
{
	static const char *const s_to_n_contract[] = { "LockBufHdr",
												   "base->pcm_state != (uint8)PCM_STATE_N",
												   "base->pcm_state != (uint8)PCM_STATE_S",
												   "base->pcm_state == (uint8)PCM_STATE_S",
												   "base->generation == UINT64_MAX",
												   "cluster_pcm_own_reservation_abort_exact",
												   "base->pcm_state == (uint8)PCM_STATE_S",
												   "cluster_pcm_own_gen_bump_checked",
												   "buf->pcm_state = (uint8)PCM_STATE_N",
												   "UnlockBufHdr" };
	char *source = read_bufmgr_source();

	/* A legacy S-base acquire that reached master X cannot restore S after a
	 * failed local finish: the master rollback is X->N.  The local half must
	 * therefore exact-abort the live token and commit S->N plus one checked
	 * generation bump under a single header-lock hold.  N-base skips the bump
	 * and remains N.  All prechecks precede abort, so rejection leaves the live
	 * flag as fail-closed evidence rather than advertising successful cleanup. */
	assert_ordered_in_function(source, "\ncluster_pcm_own_abort_grant_after_master_rollback(",
							   "\ncluster_pcm_own_finish_grant_or_rollback(", s_to_n_contract,
							   lengthof(s_to_n_contract));
	free(source);
}

UT_TEST(test_bufmgr_generation_bump_failure_is_classified_under_header_lock)
{
	static const char *const diagnostic_contract[] = { "cluster_pcm_own_reservation_token_get",
													   "cluster_pcm_own_flags_get",
													   "cluster_pcm_own_classify_live_flags",
													   "live_result != CLUSTER_PCM_OWN_OK",
													   "generation == UINT64_MAX",
													   "CLUSTER_PCM_OWN_EXHAUSTED" };
	static const char *const transition_contract[]
		= { "LockBufHdr", "cluster_pcm_own_bump_locked", "UnlockBufHdr",
			"cluster_pcm_own_report_bump_failure" };
	char *source = read_bufmgr_source();

	/* A checked bump can reject either a live exact lifecycle or terminal MAX.
	 * Both observations must be made while header authority is still held and
	 * must not be collapsed into the misleading "exhausted" diagnosis. */
	assert_ordered_in_function(source, "\ncluster_pcm_own_bump_failure(", "\nstatic ",
							   diagnostic_contract, lengthof(diagnostic_contract));
	assert_ordered_in_function(source, "\ncluster_pcm_own_transition(", "\n/*", transition_contract,
							   lengthof(transition_contract));
	UT_ASSERT(count_occurrences(source, "cluster_pcm_own_bump_failure(") >= 2);
	UT_ASSERT_NOT_NULL(strstr(source, "active reservation"));
	UT_ASSERT_NOT_NULL(strstr(source, "generation exhausted"));
	UT_ASSERT_NOT_NULL(strstr(source, "LockBuffer unlock READ_IMAGE"));
	UT_ASSERT_NOT_NULL(strstr(source, "LockBuffer resident S reservation"));
	UT_ASSERT_NOT_NULL(strstr(source, "LockBuffer SHARE local-cache-off mirror"));
	free(source);
}

UT_TEST(test_read_image_lifecycle_is_exact_monotonic_and_header_atomic)
{
	typedef ClusterPcmOwnResult (*PublishReadImageFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
													  uint64, uint64 *);
	typedef ClusterPcmOwnResult (*ReleaseReadImageFn)(BufferDesc *, uint64 *);
	typedef ClusterPcmOwnResult (*ReclaimReadImageFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
													  uint64 *);
	static const char *const publish_contract[]
		= { "*published_generation_out = 0",
			"LWLockHeldByMe(BufferDescriptorGetContentLock(buf))",
			"LockBufHdr(buf)",
			"cluster_pcm_own_snapshot_locked(buf, &live)",
			"BufferTagsEqual(&live.tag, &base->tag)",
			"live.generation != base->generation",
			"live.reservation_token != reservation_token",
			"live.writer_activation_token != 0",
			"live.resource_x_activation_generation != 0",
			"live.flags != PCM_OWN_FLAG_GRANT_PENDING",
			"BM_VALID",
			"BM_IO_IN_PROGRESS",
			"BUF_TYPE_CURRENT",
			"cluster_pcm_own_grant_commit_exact",
			"buf->pcm_state = (uint8) PCM_STATE_READ_IMAGE",
			"UnlockBufHdr(buf, buf_state)" };
	static const char *const clear_contract[]
		= { "*cleared_generation_out = 0",
			"LockBufHdr(buf)",
			"cluster_pcm_own_snapshot_locked(buf, &live)",
			"cluster_pcm_own_snapshot_equal_exact(&live, published)",
			"live.pcm_state != (uint8) PCM_STATE_READ_IMAGE",
			"live.flags != 0",
			"live.writer_activation_token != 0",
			"live.resource_x_activation_generation != 0",
			"cluster_pcm_own_bump_locked",
			"buf->pcm_state = (uint8) PCM_STATE_N",
			"UnlockBufHdr(buf, buf_state)" };
	static const char *const begin_contract[]
		= { "*wait_reason = CLUSTER_PCM_GRANT_WAIT_NONE",
			"cluster_pcm_own_snapshot_locked(buf, out_base)",
			"cluster_pcm_x_read_image_begin_disposition(", "result == CLUSTER_PCM_OWN_INVALID",
			"cluster_pcm_own_reservation_begin_exact" };
	char *source = read_bufmgr_source();

	UT_ASSERT_EQ(CLUSTER_PCM_GRANT_WAIT_NONE, 0);
	UT_ASSERT_EQ(CLUSTER_PCM_GRANT_WAIT_LIVE_RESERVATION, 1);
	UT_ASSERT_EQ(CLUSTER_PCM_GRANT_WAIT_READ_IMAGE_BRACKET, 2);
	UT_ASSERT_EQ(CLUSTER_PCM_GRANT_WAIT_RESOURCE_X_BARRIER, 3);
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_pcm_own_publish_read_image_exact),
										   PublishReadImageFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_pcm_own_release_read_image_exact),
										   ReleaseReadImageFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_pcm_own_reclaim_read_image_exact),
										   ReclaimReadImageFn));

	assert_ordered_in_function(
		source, "\ncluster_pcm_own_publish_read_image_exact(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_clear_read_image_exact(", publish_contract,
		lengthof(publish_contract));
	assert_ordered_in_function(source, "\ncluster_pcm_own_clear_read_image_exact(",
							   "\nClusterPcmOwnResult\ncluster_pcm_own_release_read_image_exact(",
							   clear_contract, lengthof(clear_contract));
	assert_ordered_in_function(source, "\ncluster_pcm_own_begin_grant_reservation(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_begin_x_reservation(",
							   begin_contract, lengthof(begin_contract));
	free(source);
}

UT_TEST(test_share_current_publication_has_no_clean_n_observation_gap)
{
	static const char *const ordinary_contract[]
		= { "cluster_bufmgr_pcm_begin_grant_reservation_wait(",
			"read->pending = !covered",
			"if (!covered)",
			"cluster_gcs_block_resident_read_begin(",
			"cluster_gcs_block_first_fill_wait(",
			"cluster_bufmgr_pcm_own_acquire_claim_exact(",
			"cluster_bufmgr_pcm_own_acquire_stage_begin_exact(",
			"cluster_bufmgr_pcm_own_acquire_fill_resident_exact(",
			"resident read could not complete its original GCS acquisition",
			"read->pending = false",
			"cluster_gcs_block_first_fill_end(",
			"LWLockAcquire(BufferDescriptorGetContentLock(buf), LW_SHARED)",
			"cluster_bufmgr_pcm_own_snapshot(buf, &live)",
			"cluster_bufmgr_resident_share_page(buf, &read->base, &live, native,",
			"if (page.kind != CLUSTER_PCM_DECISION_NONE)",
			"cluster_pcm_x_cached_cover_reverify_accepts(",
			"locked = true" };
	static const char *const resident_page_contract[]
		= { "const uint32 valid = BM_TAG_VALID | BM_VALID",
			"if (sample != CLUSTER_PCM_OWN_OK)",
			"if (!BufferTagsEqual(&base->tag, &live->tag))",
			"if ((live->semantic_buf_state & (valid | BM_IO_ERROR)) != valid)",
			"cluster_pcm_decide_wait(2603, \"activated_x_input\"",
			"cluster_pcm_decide_refuse(2603, \"resident_valid_bits\"",
			"return (ClusterPcmDecision){0}" };
	static const char *const native_contract[]
		= { "LWLockHeldByMeInMode(BufferDescriptorGetContentLock(buf), LW_EXCLUSIVE)",
			"ResourceOwnerHasBufferIO(",
			"expected.flags = PCM_OWN_FLAG_GRANT_PENDING",
			"LockBufHdr(buf)",
			"cluster_pcm_own_snapshot_locked(",
			"cluster_pcm_own_snapshot_equal_exact(",
			"cluster_pcm_own_delivery_attempt_get(",
			"cluster_pcm_own_delivery_read_commit_exact(",
			"buf->pcm_state = PCM_STATE_S",
			"buf->buffer_type = BUF_TYPE_SCUR",
			"UnlockBufHdr(buf, state)" };
	static const char *const io_contract[]
		= { "cluster_bufmgr_acquire_read_cut(", "cluster_bufmgr_acquire_read_native(",
			"ResourceOwnerHasBufferIO(", "TerminateBufferIO(buf, false, BM_VALID)" };
	static const char *const completion_contract[]
		= { "if (owned.observation.request.target_mode == PCM_STATE_X)",
			"witness_main_x = entered_base.tag.forkNum == MAIN_FORKNUM",
			"LWLockAcquire(content, LW_EXCLUSIVE)",
			"cluster_bufmgr_acquire_read_continue_native(",
			"PG_FINALLY()",
			"LWLockRelease(content)",
			"cluster_bufmgr_acquire_read_terminal_observed(",
			"witness_main_x && cluster_bufmgr_acquire_dirty_owner(&refusal)",
			"cluster_pcm_own_snapshot_equal_exact(&terminal, &refusal.expected)",
			"return RESOURCE_X_APPLY_RECOVERY_BLOCKED",
			"cluster_pcm_lock_resource_x_requester_acquire_read_complete_exact(",
			"cluster_bufmgr_pcm_own_acquire_complete_disk_exact(" };
	static const char *const public_contract[]
		= { "return cluster_bufmgr_acquire_continue_disk(buf, base, episode, admission, original, "
			"NULL);" };
	char *source = read_bufmgr_source();

	/* Shared current C replaces the old one-shot READ_IMAGE publication.
	 * Header-atomic S/SCUR precedes INPUT completion; shared C and the
	 * ordinary caller's content-locked recheck precede returning readable. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_lock_shared(",
							   "/* End ordinary resident SHARE driver. */", ordinary_contract,
							   lengthof(ordinary_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_resident_share_page(",
							   "\nstatic bool\ncluster_bufmgr_pcm_lock_shared(",
							   resident_page_contract, lengthof(resident_page_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_acquire_read_native(",
							   "\n/* A completed native observation", native_contract,
							   lengthof(native_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_acquire_read_continue_native(",
							   "\n/* Observe original bytes", io_contract, lengthof(io_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_acquire_continue_disk(", "\n}",
							   completion_contract, lengthof(completion_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_acquire_continue_disk_exact(",
							   "\n}", public_contract, lengthof(public_contract));
	free(source);
}

UT_TEST(test_read_image_normal_unlock_clears_exactly_before_content_release)
{
	char *source = read_bufmgr_source();
	const char *lockbuffer = strstr(source, "\nLockBufferInternal(Buffer buffer, int mode");
	const char *unlock
		= lockbuffer != NULL ? strstr(lockbuffer, "if (mode == BUFFER_LOCK_UNLOCK)") : NULL;
	const char *unlock_end
		= unlock != NULL ? strstr(unlock, "\n\telse if (cluster_pcm_is_active()") : NULL;
	const char *release_exact
		= unlock != NULL ? strstr(unlock, "cluster_pcm_own_release_read_image_exact(") : NULL;
	const char *content_release
		= unlock != NULL ? strstr(unlock, "LWLockRelease(BufferDescriptorGetContentLock(buf))")
						 : NULL;
	const char *report_failure = release_exact != NULL
									 ? strstr(release_exact, "cluster_pcm_own_report_bump_failure(")
									 : NULL;
	const char *old_generic
		= unlock != NULL ? strstr(unlock, "cluster_pcm_own_transition(buf, (uint8) PCM_STATE_N")
						 : NULL;

	UT_ASSERT_NOT_NULL(unlock);
	UT_ASSERT_NOT_NULL(unlock_end);
	UT_ASSERT_NOT_NULL(release_exact);
	UT_ASSERT_NOT_NULL(content_release);
	UT_ASSERT_NOT_NULL(report_failure);
	if (release_exact != NULL && content_release != NULL)
		UT_ASSERT(release_exact < content_release);
	if (content_release != NULL && report_failure != NULL)
		UT_ASSERT(content_release < report_failure);
	if (old_generic != NULL && unlock_end != NULL)
		UT_ASSERT(old_generic >= unlock_end);
	free(source);
}

UT_TEST(test_read_image_abandoned_reclaim_wait_is_content_x_and_successor_exact)
{
	static const char *const reclaim_wait_contract[]
		= { "wait_reason == CLUSTER_PCM_GRANT_WAIT_READ_IMAGE_BRACKET",
			"abandoned = *base_out",
			"LWLockAcquireOrWait(",
			"LW_EXCLUSIVE",
			"PG_TRY()",
			"cluster_pcm_own_reclaim_read_image_exact(",
			"PG_FINALLY()",
			"LWLockHeldByMe(content_lock)",
			"LWLockRelease(content_lock)",
			"reclaim_result == CLUSTER_PCM_OWN_OK",
			"reclaim_result == CLUSTER_PCM_OWN_STALE",
			"continue" };
	char *source = read_bufmgr_source();

	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_begin_grant_reservation_wait(",
							   "\n\ntypedef enum ClusterBufmgrPcmRetryRearmResult",
							   reclaim_wait_contract, lengthof(reclaim_wait_contract));
	free(source);
}

UT_TEST(test_pending_x_denied_retry_drops_removed_queue_gap)
{
	static const char *const retry_contract[]
		= { "cluster_pcm_own_abort_grant_reservation", "cluster_bufmgr_resource_x_wait_retry",
			"cluster_bufmgr_pcm_begin_grant_reservation_wait" };
	char *source = read_bufmgr_source();
	const char *rearm = strstr(source, "\ncluster_bufmgr_pcm_retry_denied_rearm(");
	const char *rearm_end = rearm != NULL ? strstr(rearm, "\n}\n\nstatic ") : NULL;
	const char *old_delay
		= rearm != NULL ? strstr(rearm, "cluster_bufmgr_pcm_pending_x_retry_delay_ms") : NULL;
	const char *old_lmon = rearm != NULL ? strstr(rearm, "cluster_lmon_main_loop_interval") : NULL;
	const char *old_backoff
		= rearm != NULL ? strstr(rearm, "cluster_gcs_block_starvation_backoff_ms") : NULL;
	const char *blocking_sleep = rearm != NULL ? strstr(rearm, "pg_usleep") : NULL;

	/* R11 source removal deleted the PCM-X queue/LMON INVALIDATE pump whose
	 * two-interval gap used to drive this rearm.  Keep the exact abort and the
	 * existing short, gate-checked scheduling yield before a fresh reservation,
	 * but never inherit the removed queue's 2s..120s exponential wait. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_retry_denied_rearm(", "\nstatic ",
							   retry_contract, lengthof(retry_contract));
	UT_ASSERT_NOT_NULL(rearm);
	UT_ASSERT_NOT_NULL(rearm_end);
	if (rearm_end != NULL) {
		UT_ASSERT(old_delay == NULL || old_delay >= rearm_end);
		UT_ASSERT(old_lmon == NULL || old_lmon >= rearm_end);
		UT_ASSERT(old_backoff == NULL || old_backoff >= rearm_end);
		UT_ASSERT(blocking_sleep == NULL || blocking_sleep >= rearm_end);
	}
	UT_ASSERT_NULL(strstr(source, "\ncluster_bufmgr_pcm_pending_x_retry_delay_ms("));
	free(source);
}

UT_TEST(test_resource_x_s_barrier_aborts_one_racing_reservation_then_parks)
{
	char *source = read_bufmgr_source();
	const char *begin_wait
		= source != NULL ? strstr(source, "\ncluster_bufmgr_pcm_begin_grant_reservation_wait(")
						 : NULL;
	const char *begin_wait_end
		= begin_wait != NULL
			  ? strstr(begin_wait, "\n}\n\ntypedef enum ClusterBufmgrPcmRetryRearmResult")
			  : NULL;
	const char *reservation_begin
		= begin_wait != NULL ? strstr(begin_wait, "cluster_pcm_own_begin_grant_reservation(buf")
							 : NULL;
	const char *resource_x_barrier
		= reservation_begin != NULL
			  ? strstr(reservation_begin,
					   "cluster_gcs_block_resource_x_local_s_barrier_active(buf->tag)")
			  : NULL;
	const char *abort = resource_x_barrier != NULL
							? strstr(resource_x_barrier, "cluster_pcm_own_abort_grant_reservation(")
							: NULL;
	const char *park = abort != NULL ? strstr(abort, "\n\t\t\tdo\n") : NULL;
	const char *yield
		= park != NULL ? strstr(park, "cluster_pcm_lock_resource_x_wait_s_barrier(&base_out->tag)")
					   : NULL;
	const char *barrier_recheck
		= yield != NULL
			  ? strstr(yield, "while (cluster_gcs_block_resource_x_local_s_barrier_active(")
			  : NULL;

	/* The header-locked begin must run first so a terminal cached X can cover
	 * the read.  If a requester-local round raced that begin, abort the one
	 * exact reversible reservation and remain parked behind the same barrier;
	 * do not mint one token per retry while T1 is waiting for clean N. */
	UT_ASSERT_NOT_NULL(begin_wait);
	UT_ASSERT_NOT_NULL(begin_wait_end);
	UT_ASSERT_NOT_NULL(reservation_begin);
	UT_ASSERT_NOT_NULL(resource_x_barrier);
	UT_ASSERT_NOT_NULL(abort);
	UT_ASSERT_NOT_NULL(park);
	UT_ASSERT_NOT_NULL(yield);
	UT_ASSERT_NOT_NULL(barrier_recheck);
	if (begin_wait_end != NULL && reservation_begin != NULL && resource_x_barrier != NULL
		&& abort != NULL && park != NULL && yield != NULL && barrier_recheck != NULL)
		UT_ASSERT(reservation_begin < resource_x_barrier && resource_x_barrier < abort
				  && abort < park && park < yield && yield < barrier_recheck
				  && barrier_recheck < begin_wait_end);
	free(source);
}

UT_TEST(test_bufmgr_finish_rejects_invalid_state_and_initializes_acquire_result)
{
	static const char *const finish_gate[]
		= { "new_pcm_state != (uint8)PCM_STATE_S", "new_pcm_state != (uint8)PCM_STATE_X",
			"return CLUSTER_PCM_OWN_INVALID", "LockBufHdr" };
	char *source = read_bufmgr_source();

	/* The only durable grant mirrors are S and X.  Validate that before any
	 * header/sidecar mutation, and never let PG_TRY leave an indeterminate
	 * acquire result for its catch/finalize paths. */
	assert_ordered_in_function(source, "\ncluster_pcm_own_finish_grant_reservation(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_x_commit(",
							   finish_gate, lengthof(finish_gate));
	UT_ASSERT_NOT_NULL(strstr(source, "bool pcm_acquired = false"));
	free(source);
}

UT_TEST(test_bufmgr_finish_and_abort_gate_on_exact_base_state)
{
	static const char *const finish_contract[]
		= { "LockBufHdr", "cluster_pcm_own_snapshot_locked", "cluster_pcm_x_grant_reservation_kind",
			"cluster_pcm_own_grant_commit_exact" };
	static const char *const abort_contract[]
		= { "LockBufHdr", "BufferTagsEqual", "buf->pcm_state != base->pcm_state",
			"cluster_pcm_own_reservation_abort_exact" };
	char *source = read_bufmgr_source();

	/* Tag/gen/token/flag identity is insufficient: a concurrent ownership
	 * transition that changed only the descriptor mirror must make both exact
	 * finish and abort return STALE before touching generation or flags. */
	assert_ordered_in_function(source, "\ncluster_pcm_own_finish_grant_reservation(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_x_commit(",
							   finish_contract, lengthof(finish_contract));
	assert_ordered_in_function(source, "\ncluster_pcm_own_abort_grant_reservation(",
							   "\nstatic void\ncluster_pcm_own_abort_grant_or_error(",
							   abort_contract, lengthof(abort_contract));
	free(source);
}

UT_TEST(test_retained_release_retag_respects_pin_contract)
{
	BufferDesc buf;
	uint32 buf_state;
	uint8 type_before;
	uint32 state_before;

	/* Unpinned: the released retained image is dropped -- !BM_VALID plus a
	 * BUF_TYPE_CURRENT retag makes the next ordinary read reload the current
	 * page bytes through the buffer-IO protocol. */
	memset(&buf, 0, sizeof(buf));
	buf.buffer_type = (uint8)BUF_TYPE_PI;
	buf_state = BM_VALID | BM_TAG_VALID;
	UT_ASSERT(cluster_pcm_x_retained_release_retag(&buf.buffer_type, &buf_state));
	UT_ASSERT_EQ(buf_state & BM_VALID, 0);
	UT_ASSERT_EQ(buf.buffer_type, (uint8)BUF_TYPE_CURRENT);

	/* Pinned: a pre-existing PG pin freezes the page image -- the bytes may
	 * neither vanish (!BM_VALID under a pin breaks the pin contract and
	 * re-arms the legacy begin-over-invalid-base S_NEW mint) nor be reloaded
	 * in place (an image swap under the pin holder).  The release must keep
	 * the established PI+BM_VALID never-write/never-serve N mirror byte-exact
	 * (the passive-pin invalidate release shape): the next S acquire installs
	 * over it via an exact GRANT_PENDING and republishes CURRENT, an X
	 * convert rides the convert queue, and eviction retags after the last
	 * pin drains. */
	memset(&buf, 0, sizeof(buf));
	buf.buffer_type = (uint8)BUF_TYPE_PI;
	buf_state = (BM_VALID | BM_TAG_VALID) + BUF_REFCOUNT_ONE * 2;
	type_before = buf.buffer_type;
	state_before = buf_state;
	UT_ASSERT(!cluster_pcm_x_retained_release_retag(&buf.buffer_type, &buf_state));
	UT_ASSERT_EQ(buf.buffer_type, type_before);
	UT_ASSERT_EQ(buf_state, state_before);

	/* One pin behaves like many. */
	buf.buffer_type = (uint8)BUF_TYPE_PI;
	buf_state = (BM_VALID | BM_TAG_VALID) + BUF_REFCOUNT_ONE;
	UT_ASSERT(!cluster_pcm_x_retained_release_retag(&buf.buffer_type, &buf_state));
	UT_ASSERT(buf_state & BM_VALID);
	UT_ASSERT_EQ(buf.buffer_type, (uint8)BUF_TYPE_PI);

	/* The kept mirror is republished CURRENT only by a byte-currency proof
	 * inside the exact open legacy grant lifecycle (a shipped-image install,
	 * a storage refresh, or an SCN PASS proof): pcm N + live GRANT_PENDING +
	 * nonzero token + BM_VALID + PI.  Anything else must stay frozen so the
	 * finish valid-image gate keeps refusing an unproven stale cover. */
	UT_ASSERT(cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_N, PCM_OWN_FLAG_GRANT_PENDING, 7, true, (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_S, PCM_OWN_FLAG_GRANT_PENDING, 7, true, (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape((uint8)PCM_STATE_N, 0, 7, true,
														   (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_N, PCM_OWN_FLAG_REVOKING, 7, true, (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_N, PCM_OWN_FLAG_GRANT_PENDING, 0, true, (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_N, PCM_OWN_FLAG_GRANT_PENDING, 7, false, (uint8)BUF_TYPE_PI));
	UT_ASSERT(!cluster_pcm_x_grant_pending_republish_shape(
		(uint8)PCM_STATE_N, PCM_OWN_FLAG_GRANT_PENDING, 7, true, (uint8)BUF_TYPE_CURRENT));
}

UT_TEST(test_passive_retained_pi_is_an_n_assertion_candidate_only)
{
	/* A DRAINed retained image kept under a pre-existing pin is a legal
	 * passive N requester shape.  It may originate ASSERT_X without a local
	 * image proof, but dirty/IO/malformed variants remain closed. */
	UT_ASSERT_EQ(
		cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_CURRENT, BM_VALID),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_PI, BM_VALID),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_PI,
												 BM_VALID | BM_DIRTY),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_PI,
												 BM_VALID | BM_IO_IN_PROGRESS),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_PI, 0),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(
		cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_XCUR, BM_VALID),
		CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(cluster_pcm_x_n_assertion_shape((uint8)PCM_STATE_S, (uint8)BUF_TYPE_PI, BM_VALID),
				 CLUSTER_PCM_OWN_STALE);
}

UT_TEST(test_retained_release_and_finish_never_cover_invalid_bytes)
{
	static const char *const release_retag_contract[]
		= { "cluster_pcm_own_revoke_retain_release_exact", "cluster_pcm_x_retained_release_retag",
			"UnlockBufHdr" };
	static const char *const finish_valid_gate[]
		= { "cluster_pcm_x_grant_reservation_kind", "BUF_TYPE_PI",
			"(buf_state & (BM_VALID | BM_IO_IN_PROGRESS)) == 0", "CLUSTER_PCM_OWN_CORRUPT",
			"cluster_pcm_own_grant_commit_exact" };
	char *source = read_bufmgr_source();

	/* The retained release must route its descriptor retag through the shared
	 * pin-aware decision helper under the same header-lock hold that released
	 * the exact write-fence token.  And a grant finish must never commit a
	 * durable S/X mirror over a page image that is not current (!BM_VALID or
	 * a PI mirror): that silent cover of stale bytes is how the pinned
	 * descriptor was previously stamped S over an invalid base, re-arming the
	 * refused legacy S_NEW convert (deterministic client ERROR) -- and, on
	 * the PI arm, a Rule 8.A stale read.  The one legal !BM_VALID commit
	 * shape is the direct-init window (EXTEND/READ_MISS), whose gate still
	 * owns BM_IO_IN_PROGRESS between StartBufferIO and
	 * TerminateBufferIO(BM_VALID).  Reloading the bytes in place under a
	 * foreign pin is equally forbidden. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_release_retained_image(",
							   "\ncluster_bufmgr_pcm_own_self_handoff_probe(",
							   release_retag_contract, lengthof(release_retag_contract));
	assert_ordered_in_function(source, "\ncluster_pcm_own_finish_grant_reservation(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_x_commit(",
							   finish_valid_gate, lengthof(finish_valid_gate));
	UT_ASSERT_NULL(strstr(source, "cluster_bufmgr_pcm_reload_invalid_pinned"));
	free(source);
}

UT_TEST(test_legacy_byte_proof_republishes_kept_pi_mirror)
{
	static const char *const republish_contract[]
		= { "cluster_pcm_x_grant_pending_republish_shape", "BUF_TYPE_CURRENT", "UnlockBufHdr" };
	char *bufmgr_source = read_bufmgr_source();

	/* A kept-pinned PI mirror regains CURRENT only where its bytes were just
	 * proven current inside the still-open legacy grant lifecycle (the
	 * gcs_block install / storage-fallback call sites are pinned in
	 * test_cluster_gcs_block).  The helper flips only the exact republish
	 * shape under header authority. */
	assert_ordered_in_function(
		bufmgr_source, "\ncluster_bufmgr_pcm_own_republish_grant_pending_image(",
		"\nstatic ClusterPcmOwnResult", republish_contract, lengthof(republish_contract));
	free(bufmgr_source);
}

UT_TEST(test_d5a_release_error_keeps_descriptor_out_of_freelist)
{
	static const char *const fail_closed_contract[]
		= { "BufTableDelete", "LWLockRelease(oldPartitionLock)",
			"PG_TRY",		  "cluster_pcm_lock_release_saved_tag_for_eviction",
			"PG_CATCH",		  "elog(LOG",
			"PG_RE_THROW",	  "StrategyFreeBuffer" };
	char *source = read_bufmgr_source();

	/* A remote release may throw only after the old mapping is gone.  Emit
	 * module evidence and rethrow before StrategyFreeBuffer, leaving the
	 * descriptor unmapped and non-reusable rather than losing a master holder
	 * through descriptor reuse. */
	assert_ordered_in_function(source, "\nInvalidateBufferCommitLocked(",
							   "\n/*\n * InvalidateBufferTry", fail_closed_contract,
							   lengthof(fail_closed_contract));
	free(source);
}

UT_TEST(test_resource_x_target_cached_x_eviction_uses_native_exact_release)
{
	static const char *const lifecycle_contract[]
		= { "cluster_pcm_own_eviction_begin_locked(",
			"UnlockBufHdr",
			"LWLockRelease(partition_lock)",
			"cluster_gcs_resource_x_target_evict_prepare_exact(",
			"LWLockAcquire(partition_lock, LW_EXCLUSIVE)",
			"LockBufHdr(buf)",
			"cluster_pcm_own_eviction_finish_locked(",
			"ClearBufferTag(&buf->tag)",
			"UnlockBufHdr(buf, buf_state)",
			"BufTableDelete(tag, hash)",
			"LWLockRelease(partition_lock)",
			"plan->local_n_committed = true",
			"cluster_gcs_resource_x_target_evict_publish_exact(",
			"StrategyFreeBuffer" };
	static const char *const abort_contract[]
		= { "cluster_gcs_resource_x_target_evict_abort_exact(plan)",
			"cluster_pcm_own_eviction_abort_locked(",
			"cluster_bufmgr_resource_x_fail_closed_current()" };
	static const char *const commit_entry_contract[]
		= { "cluster_pcm_own_eviction_capture_locked", "cluster_resource_x_writer_path_snapshot(",
			"current_writer_path == RESOURCE_X_WRITER_TARGET",
			"eviction_capture.pcm_state == (uint8)PCM_STATE_X",
			"return cluster_bufmgr_resource_x_target_evict_locked(" };
	char *source = read_bufmgr_source();
	const char *helper;
	const char *helper_end;

	/* TARGET cached-X eviction is one shared four-phase lifecycle.  The helper
	 * fences X first, drops every buffer lock before PREPARE, commits the exact
	 * token only after reacquiring the same mapping/header, and publishes the
	 * frozen plan before an explicit invalidation returns it to the freelist. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_resource_x_target_evict_locked(",
							   "\n/*\n * InvalidateBufferCommitLocked", lifecycle_contract,
							   lengthof(lifecycle_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_resource_x_target_evict_locked(",
							   "\n/*\n * InvalidateBufferCommitLocked", abort_contract,
							   lengthof(abort_contract));
	assert_ordered_in_function(source, "\nInvalidateBufferCommitLocked(",
							   "\n/*\n * InvalidateBufferCommitTailLocked", commit_entry_contract,
							   lengthof(commit_entry_contract));
	helper = strstr(source, "\ncluster_bufmgr_resource_x_target_evict_locked(");
	helper_end = helper == NULL ? NULL : strstr(helper, "\n/*\n * InvalidateBufferCommitLocked");
	UT_ASSERT_NOT_NULL(helper);
	UT_ASSERT_NOT_NULL(helper_end);
	if (helper != NULL && helper_end != NULL) {
		/* Limit this assertion to the TARGET owner body. Independent native
		 * CR invalidation helpers may follow it before the next current owner. */
		const char *late_commit = strstr(helper, "cluster_pcm_own_eviction_commit_locked(");
		const char *function_end = strstr(helper, "\n}\n");

		UT_ASSERT_NOT_NULL(function_end);
		UT_ASSERT(late_commit == NULL || (function_end != NULL && late_commit >= function_end));
	}
	UT_ASSERT_NULL(strstr(source, "cluster_gcs_resource_x_target_evict_release_exact("));
	free(source);
}

UT_TEST(test_resource_x_target_clock_sweep_eviction_uses_native_exact_release)
{
	static const char *const victim_contract[]
		= { "ClusterPcmOwnEvictionCapture eviction_capture",
			"cluster_pcm_own_eviction_capture_locked",
			"cluster_resource_x_writer_path_snapshot(",
			"current_writer_path == RESOURCE_X_WRITER_TARGET",
			"eviction_capture.pcm_state == (uint8)PCM_STATE_X",
			"return cluster_bufmgr_resource_x_target_evict_locked(" };
	char *source = read_bufmgr_source();
	const char *victim = strstr(source, "\nInvalidateVictimBuffer(");
	const char *victim_end
		= victim != NULL ? strstr(victim, "\nstatic Buffer\nGetVictimBuffer(") : NULL;

	/* Clock-sweep reuse joins the same pre-fenced helper while retaining its
	 * caller pin.  It does not duplicate the protocol or rebuild kind-4 after
	 * the descriptor has become N. */
	assert_ordered_in_function(source, "\nInvalidateVictimBuffer(",
							   "\nstatic Buffer\nGetVictimBuffer(", victim_contract,
							   lengthof(victim_contract));
	UT_ASSERT_NOT_NULL(victim);
	UT_ASSERT_NOT_NULL(victim_end);
	if (victim != NULL && victim_end != NULL) {
		const char *restore = strstr(victim, "buf_hdr->tag = tag");

		UT_ASSERT(restore == NULL || restore >= victim_end);
	}
	free(source);
}

UT_TEST(test_queue_begin_requires_normalized_n_snapshot)
{
	static const char *const normalized_n_gate[]
		= { "expected->pcm_state != (uint8)PCM_STATE_N", "return CLUSTER_PCM_OWN_STALE" };
	char *source = read_bufmgr_source();

	/* Ordinary queued acquisition must use a fresh normalized N snapshot.
	 * Sole-requester S conversion has a separate exact handoff API that reuses
	 * REVOKING and therefore still cannot enter this new-token path. */
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_begin_x_reservation(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_finish_grant_reservation(",
		normalized_n_gate, lengthof(normalized_n_gate));
	free(source);
}

UT_TEST(test_queue_contract_exposes_prepare_only_begin_api)
{
	typedef ClusterPcmOwnResult (*BeginFn)(BufferDesc *, const ClusterPcmOwnSnapshot *, uint64 *);
	typedef ClusterPcmOwnResult (*HandoffFn)(BufferDesc *, const ClusterPcmOwnSnapshot *, uint64 *);
	typedef ClusterPcmOwnResult (*ReleaseSFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
											  ClusterPcmOwnSnapshot *);
	typedef ClusterPcmOwnResult (*FinishFn)(BufferDesc *, const ClusterPcmOwnSnapshot *, uint64,
											uint64 *);
	typedef ClusterPcmOwnResult (*AbortFn)(BufferDesc *, const ClusterPcmOwnSnapshot *, uint64);

	/* The queue owns timing, but not the reservation lifecycle: JOIN/WAIT must
	 * never call this begin API.  ACTIVE_TRANSFER/PREPARE stores the returned
	 * token and all later finish/abort operations are exact. */
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_begin_x_reservation),
										   BeginFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_handoff_s_revoke_to_x_reservation), HandoffFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_handoff_revoke_to_x_reservation), HandoffFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_finish_s_release_to_n), ReleaseSFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_finish_x_commit),
										   FinishFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_abort_x_reservation),
										   AbortFn));
}

UT_TEST(test_queue_contract_exposes_opaque_retained_revoke_api)
{
	typedef ClusterPcmOwnResult (*BeginRevokeFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
												 ClusterPcmOwnSnapshot *);
	typedef ClusterPcmOwnResult (*BeginHeldXRevokeFn)(
		const BufferTag *, const ClusterPcmOwnSnapshot *, ClusterPcmOwnHeldXRevoke *);
	typedef ClusterPcmOwnResult (*AbortHeldXRevokeFn)(ClusterPcmOwnHeldXRevoke *);
	typedef ClusterPcmOwnResult (*TryDrainHeldXRevokeFn)(const ClusterPcmOwnHeldXRevoke *);
	typedef ClusterPcmOwnResult (*TryDrainDropXRevokeFn)(BufferDesc *,
														 const ClusterPcmOwnSnapshot *);
	typedef ClusterPcmOwnResult (*FinishHeldXRevokeFn)(
		ClusterPcmOwnHeldXRevoke *, XLogRecPtr, ClusterPcmOwnSnapshot *,
		ClusterPcmOwnFinishRefusal *, const ResourceXSourceWalRetainedV1 *);
	typedef ClusterPcmOwnResult (*AbandonHeldXRevokeFn)(ClusterPcmOwnHeldXRevoke *);
	typedef ClusterPcmOwnResult (*PrepareNSourceFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
													ClusterPcmOwnSnapshot *, char *, XLogRecPtr *,
													uint64 *);
	typedef ClusterPcmOwnResult (*PrepareSSourceFn)(
		BufferDesc *, const ClusterPcmOwnSnapshot *, SCN, ClusterPcmOwnSnapshot *, char *,
		XLogRecPtr *, uint64 *, ClusterPcmOwnSourcePrepareRefusal *, ClusterPageWalBindingV1 *,
		uint64 *);
	typedef ClusterPcmOwnResult (*AbortRevokeFn)(BufferDesc *, const ClusterPcmOwnSnapshot *);
	typedef ClusterPcmOwnResult (*FinishRetainFn)(
		BufferDesc *, const ClusterPcmOwnSnapshot *, XLogRecPtr, ClusterPcmOwnSnapshot *,
		ClusterPcmOwnFinishRefusal *, const ResourceXSourceWalRetainedV1 *);
	typedef ClusterPcmOwnResult (*ReleaseRetainedFn)(const BufferTag *, uint64);
	typedef bool (*ContentWriteFn)(BufferDesc *);

	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_begin_x_revoke),
										   BeginRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_begin_x_revoke_held_by_tag), BeginHeldXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_abort_held_x_revoke),
										   AbortHeldXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_try_drain_held_x_revoke), TryDrainHeldXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_try_drain_drop_x_revoke), TryDrainDropXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_finish_held_x_revoke_retain), FinishHeldXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_abandon_held_x_revoke_after_fail_closed),
		AbandonHeldXRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_abort_x_revoke),
										   AbortRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_begin_s_revoke),
										   BeginRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_prepare_n_source_image), PrepareNSourceFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_prepare_s_source_image), PrepareSSourceFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_abort_n_revoke),
										   AbortRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_abort_s_revoke),
										   AbortRevokeFn));
	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_finish_revoke_retain),
										   FinishRetainFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_release_retained_image), ReleaseRetainedFn));
	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_x_content_write_permitted), ContentWriteFn));
}

UT_TEST(test_queue_n_source_refresh_is_exact_and_publishes_only_complete_image)
{
	static const char *const prepare_contract[]
		= { "PGIOAlignedBlock scratch",
			"expected_n->pcm_state != (uint8)PCM_STATE_N",
			"ReservePrivateRefCountEntry",
			"ResourceOwnerEnlargeBuffers(CurrentResourceOwner)",
			"cluster_pcm_own_fence_matches_locked",
			"BM_VALID",
			"BM_IO_ERROR",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"PinBuffer_Locked",
			"LWLockConditionalAcquire(content_lock, LW_SHARED)",
			"FlushBuffer",
			"UnpinBuffer",
			"BM_IO_IN_PROGRESS",
			"cluster_pcm_own_reservation_begin_exact",
			"PCM_OWN_FLAG_REVOKING",
			"smgrread",
			"PageIsVerifiedForFork",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"cluster_bufmgr_pcm_own_copy_source_image_exact(" };
	static const char *const copy_contract[]
		= { "cluster_pcm_own_fence_matches_locked",
			"PCM_OWN_FLAG_REVOKING",
			"BM_VALID",
			"BM_IO_ERROR",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED | BM_IO_IN_PROGRESS",
			"memcpy((char *)BufHdrGetBlock(buf), source_page, BLCKSZ)",
			"buf->buffer_type = (uint8)BUF_TYPE_CURRENT",
			"memcpy(block_data, source_page, BLCKSZ)",
			"PageGetLSN(source_page)",
			"pd_block_scn",
			"cluster_pcm_own_snapshot_locked(buf, out_revoking)" };
	char *source = read_bufmgr_source();

	/* READY may be built only after one verified storage scratch has replaced
	 * the exact fenced N descriptor and supplied all image evidence.  A dirty
	 * pre-grant N page is legal (extension / redo dirt): the contract now pins
	 * the flush-then-BUSY convergence (reserve/pin under the header lock,
	 * WAL-first FlushBuffer, unpin) ahead of the reservation, with BM_IO_ERROR
	 * judged before the dirty branch on both passes. */
	assert_ordered_in_function(
		source,
		strstr(source, "\ncluster_bufmgr_pcm_own_prepare_n_source_image_internal(")
			? "\ncluster_bufmgr_pcm_own_prepare_n_source_image_internal("
			: "\ncluster_bufmgr_pcm_own_prepare_n_source_image(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_begin_s_revoke(", prepare_contract,
		lengthof(prepare_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_copy_source_image_exact(",
							   "\n/*\n * Fence a clean N descriptor,", copy_contract,
							   lengthof(copy_contract));
	free(source);
}

UT_TEST(test_queue_s_source_dirty_flush_makes_progress_and_reports_exact_refusal)
{
	static const char *const prepare_contract[]
		= { "ReservePrivateRefCountEntry",
			"ResourceOwnerEnlargeBuffers(CurrentResourceOwner)",
			"BM_IO_ERROR",
			"BM_IO_IN_PROGRESS",
			"CLUSTER_PCM_OWN_SOURCE_PREPARE_REFUSAL_IO_IN_PROGRESS",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"PinBuffer_Locked",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"BM_IO_IN_PROGRESS",
			"CLUSTER_PCM_OWN_SOURCE_PREPARE_REFUSAL_IO_IN_PROGRESS",
			"CLUSTER_PCM_OWN_SOURCE_PREPARE_REFUSAL_CONTENT_LOCK",
			"FlushBuffer",
			"CLUSTER_PCM_OWN_SOURCE_PREPARE_REFUSAL_DIRTY_FLUSHED",
			"UnpinBuffer",
			"return CLUSTER_PCM_OWN_BUSY",
			"cluster_bufmgr_pcm_own_begin_s_revoke",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"local_page = (Page)BufHdrGetBlock(buf)",
			"if (!local_covers)",
			"CLUSTER_PCM_S_SOURCE_HARD_NO_COVER",
			"buf, &live, local_page, false, out_revoking" };
	char *source = read_bufmgr_source();

	/* A clean checkpoint can be dirtied again by a SELECT's commit hint before
	 * the S->X self handoff.  That is progress work, not a permanent refusal:
	 * pin and flush it before opening REVOKING, then retry.  Keep I/O and both
	 * content-lock refusals separately diagnosed so a native stall cannot be
	 * collapsed back into an opaque materialize-begin BUSY. */
	assert_ordered_in_function(
		source,
		strstr(source, "\ncluster_bufmgr_pcm_own_prepare_s_source_image_internal(")
			? "\ncluster_bufmgr_pcm_own_prepare_s_source_image_internal("
			: "\ncluster_bufmgr_pcm_own_prepare_s_source_image(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_abort_s_revoke(", prepare_contract,
		lengthof(prepare_contract));
	free(source);
}

UT_TEST(test_revoke_finish_mode_retains_vm_and_main_and_rejects_pinned_fsm)
{
	BufferTag tag;

	memset(&tag, 0, sizeof(tag));
	tag.forkNum = MAIN_FORKNUM;
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 0), CLUSTER_PCM_X_REVOKE_FINISH_RETAIN);
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 7), CLUSTER_PCM_X_REVOKE_FINISH_RETAIN);
	tag.forkNum = INIT_FORKNUM;
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 3), CLUSTER_PCM_X_REVOKE_FINISH_RETAIN);
	tag.forkNum = FSM_FORKNUM;
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 0), CLUSTER_PCM_X_REVOKE_FINISH_DROP);
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 1), CLUSTER_PCM_X_REVOKE_FINISH_BUSY);
	tag.forkNum = VISIBILITYMAP_FORKNUM;
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 0), CLUSTER_PCM_X_REVOKE_FINISH_RETAIN);
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, UINT32_MAX),
				 CLUSTER_PCM_X_REVOKE_FINISH_RETAIN);
	tag.forkNum = InvalidForkNumber;
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(&tag, 0), CLUSTER_PCM_X_REVOKE_FINISH_INVALID);
	UT_ASSERT_EQ(cluster_pcm_x_revoke_finish_mode(NULL, 0), CLUSTER_PCM_X_REVOKE_FINISH_INVALID);
}

UT_TEST(test_aux_passive_pin_admission_closes_on_exact_revoking_fence)
{
	char *source;
	const char *lookup_pin;
	const char *lookup_pin_end;
	const char *buffer_alloc;
	const char *buffer_alloc_end;
	const char *recent;
	const char *recent_end;
	const char *extend;
	const char *extend_end;
	static const char *const locked_gate_contract[]
		= { "cluster_bufmgr_pcm_aux_pin_admission_locked(", "PinBuffer_Locked" };

	/* REVOKING is the already-frozen admission fence.  It blocks only a new
	 * passive VM/FSM pin in the active tracked domain; inactive, untracked,
	 * non-auxiliary, and non-REVOKING shapes retain PostgreSQL pin semantics. */
	UT_ASSERT(cluster_pcm_x_aux_pin_admission_allowed(true, true, VISIBILITYMAP_FORKNUM,
													  PCM_OWN_FLAG_REVOKING));
	UT_ASSERT(
		!cluster_pcm_x_aux_pin_admission_allowed(true, true, FSM_FORKNUM, PCM_OWN_FLAG_REVOKING));
	UT_ASSERT(cluster_pcm_x_aux_pin_admission_allowed(false, true, VISIBILITYMAP_FORKNUM,
													  PCM_OWN_FLAG_REVOKING));
	UT_ASSERT(cluster_pcm_x_aux_pin_admission_allowed(true, false, VISIBILITYMAP_FORKNUM,
													  PCM_OWN_FLAG_REVOKING));
	UT_ASSERT(
		cluster_pcm_x_aux_pin_admission_allowed(true, true, MAIN_FORKNUM, PCM_OWN_FLAG_REVOKING));
	UT_ASSERT(cluster_pcm_x_aux_pin_admission_allowed(true, true, VISIBILITYMAP_FORKNUM, 0));
	UT_ASSERT(cluster_pcm_x_aux_pin_admission_allowed(true, true, VISIBILITYMAP_FORKNUM,
													  PCM_OWN_FLAG_GRANT_PENDING));

	source = read_bufmgr_source();
	lookup_pin = strstr(source, "\nPinBufferForLookup(");
	lookup_pin_end = lookup_pin != NULL ? strstr(lookup_pin, "\nstatic bool\nPinBuffer(") : NULL;
	buffer_alloc = strstr(source, "\nBufferAlloc(");
	buffer_alloc_end
		= buffer_alloc != NULL ? strstr(buffer_alloc, "\n/*\n * InvalidateBuffer") : NULL;
	recent = strstr(source, "\nReadRecentBuffer(");
	recent_end = recent != NULL ? strstr(recent, "\n/*\n * ReadBuffer") : NULL;
	extend = strstr(source, "\nstatic BlockNumber\nExtendBufferedRelSharedInternal(");
	extend_end
		= extend != NULL ? strstr(extend, "\nstatic BlockNumber\nExtendBufferedRelShared(") : NULL;
	UT_ASSERT_NOT_NULL(lookup_pin);
	UT_ASSERT_NOT_NULL(lookup_pin_end);
	UT_ASSERT_NOT_NULL(buffer_alloc);
	UT_ASSERT_NOT_NULL(buffer_alloc_end);
	UT_ASSERT_NOT_NULL(recent);
	UT_ASSERT_NOT_NULL(recent_end);
	UT_ASSERT_NOT_NULL(extend);
	UT_ASSERT_NOT_NULL(extend_end);
	if (lookup_pin != NULL && lookup_pin_end != NULL) {
		static const char *const atomic_contract[] = { "GetPrivateRefCountEntry",
													   "LockBufHdr",
													   "cluster_pcm_x_aux_pin_admission_allowed(",
													   "cluster_pcm_own_flags_get",
													   "PIN_BUFFER_LOOKUP_RETRY",
													   "BUF_REFCOUNT_ONE",
													   "UnlockBufHdr",
													   "NewPrivateRefCountEntry",
													   "ResourceOwnerRememberBuffer" };

		assert_ordered_in_function(source, "\nPinBufferForLookup(", "\nstatic bool\nPinBuffer(",
								   atomic_contract, lengthof(atomic_contract));
	}
	if (buffer_alloc != NULL && buffer_alloc_end != NULL) {
		UT_ASSERT_NOT_NULL(strstr(buffer_alloc, "PinBufferForLookup("));
		UT_ASSERT_NOT_NULL(strstr(buffer_alloc, "cluster_bufmgr_resource_x_wait_retry("));
		UT_ASSERT_NOT_NULL(strstr(buffer_alloc, "goto retry_lookup;"));
	}
	if (recent != NULL && recent_end != NULL) {
		const char *admission = strstr(recent, "cluster_pcm_x_aux_pin_admission_allowed(");
		const char *pin = admission != NULL ? strstr(admission, "PinBuffer_Locked(bufHdr)") : NULL;

		UT_ASSERT_NOT_NULL(admission);
		UT_ASSERT_NOT_NULL(pin);
		if (admission != NULL && pin != NULL)
			UT_ASSERT(admission < pin && pin < recent_end);
	}
	if (extend != NULL && extend_end != NULL) {
		const char *admission = strstr(extend, "PinBufferForLookup(existing_hdr, strategy)");
		const char *legacy = strstr(extend, "PinBuffer(existing_hdr, strategy)");
		const char *retry = strstr(extend, "goto retry_extend_collision;");
		const char *native_wait = strstr(extend, "cluster_bufmgr_resource_x_wait_retry(");
		const char *new_client_error
			= strstr(extend, "cannot reuse revoking auxiliary cluster PCM image");

		UT_ASSERT_NOT_NULL(admission);
		UT_ASSERT(admission == NULL || admission < extend_end);
		UT_ASSERT(legacy == NULL || legacy >= extend_end);
		UT_ASSERT_NOT_NULL(retry);
		UT_ASSERT(retry == NULL || retry < extend_end);
		UT_ASSERT_NOT_NULL(native_wait);
		UT_ASSERT(native_wait == NULL || native_wait < extend_end);
		UT_ASSERT(new_client_error == NULL || new_client_error >= extend_end);
	}
	assert_ordered_in_function(source, "\nstatic Buffer\nGetVictimBuffer(",
							   "\n/*\n * Limit the number of pins", locked_gate_contract,
							   lengthof(locked_gate_contract));
	assert_ordered_in_function(source, "\nSyncOneBuffer(", "\n/*\n *\t\tAtEOXact_Buffers",
							   locked_gate_contract, lengthof(locked_gate_contract));
	assert_ordered_in_function(
		source, "\nFlushRelationBuffers(",
		"\n/* ---------------------------------------------------------------------\n "
		"*\t\tFlushRelationsAllBuffers",
		locked_gate_contract, lengthof(locked_gate_contract));
	assert_ordered_in_function(
		source, "\nFlushRelationsAllBuffers(",
		"\n/* ---------------------------------------------------------------------\n "
		"*\t\tRelationCopyStorageUsingBuffer",
		locked_gate_contract, lengthof(locked_gate_contract));
	assert_ordered_in_function(source, "\nFlushDatabaseBuffers(", "\n/*\n * Flush a previously",
							   locked_gate_contract, lengthof(locked_gate_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_flush_and_release_x_for_leave(",
							   "\n#endif", locked_gate_contract, lengthof(locked_gate_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_lock_resident_for_stamp(",
							   "\nvoid\ncluster_bufmgr_unlock_resident_stamp(",
							   (const char *const[]){ "PinBufferForLookup(" }, 1);
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_lock_resident_for_exact_itl_stamp(",
		"\n/* ========================================================================\n"
		" * PGRAC MODIFICATIONS by SqlRush — spec-6.12a",
		(const char *const[]){ "PinBufferForLookup(" }, 1);
	free(source);
}

UT_TEST(test_pcm_tracking_excludes_only_fsm_for_user_and_shared_catalog_relations)
{
	BufferTag tag;

	memset(&tag, 0, sizeof(tag));
	tag.relNumber = FirstNormalObjectId;
	tag.forkNum = MAIN_FORKNUM;
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, false));
	tag.forkNum = INIT_FORKNUM;
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, false));
	tag.forkNum = VISIBILITYMAP_FORKNUM;
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, false));
	tag.forkNum = FSM_FORKNUM;
	UT_ASSERT(!cluster_pcm_x_buffer_tag_tracked(&tag, false));

	/* shared_catalog widens the relation-number domain, but must not put its
	 * advisory FSM fork back into the PCM/PCM-X authority domain. */
	tag.relNumber = FirstNormalObjectId - 1;
	tag.forkNum = MAIN_FORKNUM;
	UT_ASSERT(!cluster_pcm_x_buffer_tag_tracked(&tag, false));
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, true));
	tag.forkNum = INIT_FORKNUM;
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, true));
	tag.forkNum = VISIBILITYMAP_FORKNUM;
	UT_ASSERT(cluster_pcm_x_buffer_tag_tracked(&tag, true));
	tag.forkNum = FSM_FORKNUM;
	UT_ASSERT(!cluster_pcm_x_buffer_tag_tracked(&tag, true));
	UT_ASSERT(!cluster_pcm_x_buffer_tag_tracked(NULL, true));
}

UT_TEST(test_pcm_tracking_uses_one_tag_gate_for_acquire_direct_init_and_eviction)
{
	char *source = read_bufmgr_source();
	const char *should_track;
	const char *should_track_end;
	const char *invalidate_commit;
	const char *invalidate_tail;
	const char *victim;
	const char *victim_end;
	const char *direct_init;
	const char *direct_init_end;
	const char *direct_gate;
	const char *arm;
	const char *consume;
	const char *content_lock;

	/* A saved tag must make exactly the same fork decision as a live
	 * BufferDesc.  A relnumber-only eviction gate would leak an FSM release
	 * back into a domain from which acquire was excluded. */
	UT_ASSERT_NULL(strstr(source, "cluster_bufmgr_reln_pcm_tracked"));
	should_track = strstr(source, "\ncluster_bufmgr_should_pcm_track(");
	should_track_end = should_track != NULL ? strstr(should_track, "\n}") : NULL;
	invalidate_commit = strstr(source, "\nInvalidateBufferCommitLocked(");
	invalidate_tail = strstr(source, "\nInvalidateBufferCommitTailLocked(");
	victim = strstr(source, "\nInvalidateVictimBuffer(");
	victim_end = strstr(source, "\nstatic Buffer\nGetVictimBuffer(");
	UT_ASSERT_NOT_NULL(should_track);
	UT_ASSERT_NOT_NULL(should_track_end);
	UT_ASSERT_NOT_NULL(invalidate_commit);
	UT_ASSERT_NOT_NULL(invalidate_tail);
	UT_ASSERT_NOT_NULL(victim);
	UT_ASSERT_NOT_NULL(victim_end);
	if (should_track != NULL && should_track_end != NULL)
		assert_source_range_contains(should_track, should_track_end,
									 "cluster_pcm_x_buffer_tag_tracked");
	if (invalidate_commit != NULL && invalidate_tail != NULL)
		assert_source_range_contains(invalidate_commit, invalidate_tail,
									 "cluster_pcm_x_buffer_tag_tracked");
	if (victim != NULL && victim_end != NULL)
		assert_source_range_contains(victim, victim_end, "cluster_pcm_x_buffer_tag_tracked");

	/* The dedicated VM/FSM initialization wrapper retains provenance.  Its
	 * common tag gate decides whether PCM proof is armed: FSM falls through to
	 * the local content lock, while VM still arms and consumes the exact proof. */
	direct_init = strstr(source, "\nLockBufferForAuxiliaryPageInit(");
	direct_init_end = strstr(source, "\nBuffer\nLockBufferForVisibilityMapPageInit(");
	UT_ASSERT_NOT_NULL(direct_init);
	UT_ASSERT_NOT_NULL(direct_init_end);
	direct_gate
		= direct_init != NULL ? strstr(direct_init, "cluster_bufmgr_should_pcm_track(buf)") : NULL;
	arm = direct_init != NULL ? strstr(direct_init, "cluster_bufmgr_pcm_arm_direct_init") : NULL;
	consume
		= direct_init != NULL ? strstr(direct_init, "cluster_bufmgr_pcm_gate_direct_init") : NULL;
	content_lock = direct_init != NULL
					   ? strstr(direct_init,
								"LWLockAcquire(BufferDescriptorGetContentLock(buf), LW_EXCLUSIVE)")
					   : NULL;
	UT_ASSERT_NOT_NULL(direct_gate);
	UT_ASSERT_NOT_NULL(arm);
	UT_ASSERT_NOT_NULL(consume);
	UT_ASSERT_NOT_NULL(content_lock);
	if (direct_gate != NULL && arm != NULL && consume != NULL && content_lock != NULL)
		UT_ASSERT(direct_gate < arm && arm < consume && consume < content_lock
				  && content_lock < direct_init_end);

	free(source);
}

UT_TEST(test_queue_revoke_retains_main_but_drops_unpinned_vm_fsm)
{
	static const char *const begin_contract[] = { "expected_s->pcm_state != (uint8) PCM_STATE_S",
												  "LockBufHdr",
												  "cluster_pcm_own_gen_get",
												  "cluster_bufmgr_pcm_current_image_locked",
												  "cluster_pcm_own_classify_live_flags",
												  "cluster_pcm_own_reservation_begin_exact",
												  "PCM_OWN_FLAG_REVOKING",
												  "cluster_pcm_own_snapshot_locked",
												  "UnlockBufHdr" };
	static const char *const abort_contract[]
		= { "expected_revoking->pcm_state != (uint8) PCM_STATE_S",
			"LockBufHdr",
			"cluster_pcm_own_classify_live_flags",
			"cluster_pcm_own_reservation_abort_exact",
			"PCM_OWN_FLAG_REVOKING",
			"UnlockBufHdr" };
	static const char *const finish_contract[]
		= { "BufTableHashCode",
			"LWLockAcquire(partition_lock, LW_SHARED)",
			"BufTableLookup",
			"LockBufHdr",
			"cluster_pcm_own_fence_matches_locked",
			"cluster_bufmgr_pcm_current_image_locked",
			"BM_IO_IN_PROGRESS",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockRelease(partition_lock)",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"PG_TRY();",
			"cluster_pcm_own_fence_matches_locked",
			"PageGetLSN",
			"FlushBufferWithAttempt(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL,",
			"LockBufHdr",
			"cluster_pcm_own_fence_matches_locked",
			"cluster_bufmgr_pcm_current_image_locked",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"result = CLUSTER_PCM_OWN_BUSY",
			"PageGetLSN",
			"cluster_pcm_own_revoke_retain_commit_exact",
			"buf->pcm_state = (uint8)PCM_STATE_N",
			"buf->buffer_type = (uint8)BUF_TYPE_PI",
			"BM_DIRTY | BM_JUST_DIRTIED",
			"BM_CHECKPOINT_NEEDED | BM_IO_ERROR",
			"cluster_pcm_own_snapshot_post_state_locked(buf, buf_state, out_retained)",
			"LWLockRelease(content_lock)",
			"cluster_bufmgr_unpin_for_gcs" };
	static const char *const drop_contract[] = { "BufMappingPartitionLock",
												 "LWLockAcquire(partition_lock, LW_EXCLUSIVE)",
												 "BufTableLookup",
												 "LockBufHdr",
												 "BUF_STATE_GET_REFCOUNT",
												 "CLUSTER_PCM_X_REVOKE_FINISH_BUSY",
												 "CLUSTER_PCM_OWN_FINISH_REFUSAL_VM_FSM_PINNED",
												 "cluster_pcm_own_flags_get",
												 "BM_IO_IN_PROGRESS",
												 "CLUSTER_PCM_OWN_FINISH_REFUSAL_IO_IN_PROGRESS",
												 "CLUSTER_PCM_OWN_FINISH_REFUSAL_LIVE_FLAGS",
												 "PageGetLSN",
												 "cluster_pcm_own_revoke_commit_exact",
												 "buf->pcm_state = (uint8)PCM_STATE_N",
												 "cluster_pcm_own_snapshot_locked",
												 "InvalidateBufferCommitTailLocked" };
	static const char *const held_begin_contract[]
		= { "cluster_pcm_x_revoke_finish_mode(tag, 0)",
			"LWLockAcquire(partition_lock, LW_SHARED)",
			"BufTableLookup",
			"LockBufHdr",
			"cluster_pcm_own_fence_matches_locked",
			"cluster_bufmgr_pcm_current_image_locked",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockRelease(partition_lock)",
			"cluster_bufmgr_pcm_own_begin_x_revoke(",
			"cluster_bufmgr_unpin_for_gcs(buf)",
			"held_out->revoking = revoking",
			"held_out->flags = CLUSTER_PCM_OWN_HELD_X_REVOKE_KNOWN_MASK" };
	static const char *const held_abort_contract[]
		= { "cluster_bufmgr_pcm_own_abort_x_revoke(", "if (result != CLUSTER_PCM_OWN_OK)",
			"cluster_bufmgr_unpin_for_gcs(buf)", "memset(held, 0, sizeof(*held))" };
	static const char *const held_drain_contract[]
		= { "LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"LockBufHdr(buf)",
			"cluster_pcm_own_fence_matches_locked",
			"cluster_bufmgr_pcm_current_image_locked",
			"BM_IO_IN_PROGRESS",
			"BM_IO_ERROR",
			"UnlockBufHdr(buf, buf_state)",
			"LWLockRelease(content_lock)" };
	static const char *const held_finish_contract[]
		= { "cluster_bufmgr_pcm_own_finish_revoke_retain(", "if (result != CLUSTER_PCM_OWN_OK)",
			"cluster_bufmgr_unpin_for_gcs(buf)", "memset(held, 0, sizeof(*held))" };
	static const char *const held_abandon_contract[] = { "LockBufHdr",
														 "cluster_pcm_own_fence_matches_locked",
														 "cluster_bufmgr_pcm_current_image_locked",
														 "UnlockBufHdr",
														 "cluster_bufmgr_unpin_for_gcs(buf)",
														 "memset(held, 0, sizeof(*held))" };
	char *source = read_bufmgr_source();
	const char *begin_s;
	const char *abort_s;
	const char *begin_x;
	const char *abort_x;
	const char *drop_helper;
	const char *held_drain;
	const char *held_drain_end;
	const char *finish;
	const char *finish_end;

	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_begin_s_revoke(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_abort_s_revoke(",
							   begin_contract, lengthof(begin_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_abort_s_revoke(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_begin_x_revoke(",
							   abort_contract, lengthof(abort_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_release_retained_image(", finish_contract,
		lengthof(finish_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_finish_revoke_drop_unpinned(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_revoke_retain(", drop_contract,
		lengthof(drop_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_begin_x_revoke_held_by_tag(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_abort_held_x_revoke(",
							   held_begin_contract, lengthof(held_begin_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_abort_held_x_revoke(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_held_x_revoke_retain(",
		held_abort_contract, lengthof(held_abort_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_try_drain_held_x_revoke(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_held_x_revoke_retain(",
		held_drain_contract, lengthof(held_drain_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_finish_held_x_revoke_retain(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_abandon_held_x_revoke_after_fail_closed(",
		held_finish_contract, lengthof(held_finish_contract));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_abandon_held_x_revoke_after_fail_closed(",
		"\nstatic ClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_revoke_drop_unpinned(",
		held_abandon_contract, lengthof(held_abandon_contract));

	/* Main/init passive PG pins are not PCM holders, so their retained commit
	 * must not recreate the S3 pin ring.  VM/FSM take the separate exact-drop
	 * arm above, where a foreign pin returns BUSY before any ownership commit. */
	begin_s = strstr(source, "\ncluster_bufmgr_pcm_own_begin_s_revoke(");
	abort_s = strstr(source, "\ncluster_bufmgr_pcm_own_abort_s_revoke(");
	begin_x = strstr(source, "\ncluster_bufmgr_pcm_own_begin_x_revoke(");
	abort_x = strstr(source, "\ncluster_bufmgr_pcm_own_abort_x_revoke(");
	drop_helper = strstr(source, "\ncluster_bufmgr_pcm_own_finish_revoke_drop_unpinned(");
	finish = strstr(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(");
	finish_end = strstr(source, "\ncluster_bufmgr_pcm_own_release_retained_image(");
	held_drain = strstr(source, "\ncluster_bufmgr_pcm_own_try_drain_held_x_revoke(");
	held_drain_end
		= held_drain != NULL
			  ? strstr(held_drain,
					   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_held_x_revoke_retain(")
			  : NULL;
	UT_ASSERT_NOT_NULL(begin_s);
	UT_ASSERT_NOT_NULL(abort_s);
	UT_ASSERT_NOT_NULL(begin_x);
	UT_ASSERT_NOT_NULL(abort_x);
	UT_ASSERT_NOT_NULL(drop_helper);
	UT_ASSERT_NOT_NULL(finish);
	UT_ASSERT_NOT_NULL(finish_end);
	UT_ASSERT_NOT_NULL(held_drain);
	UT_ASSERT_NOT_NULL(held_drain_end);
	if (held_drain != NULL && held_drain_end != NULL) {
		const char *forbidden;

		forbidden = strstr(held_drain, "LWLockAcquire(content_lock");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
		forbidden = strstr(held_drain, "LWLockAcquireOrWait(");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
		forbidden = strstr(held_drain, "WaitLatch(");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
		forbidden = strstr(held_drain, "pg_usleep(");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
		forbidden = strstr(held_drain, "FlushBuffer(");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
		forbidden = strstr(held_drain, "cluster_pcm_own_revoke_retain_commit_exact(");
		UT_ASSERT(forbidden == NULL || forbidden >= held_drain_end);
	}
	/* buffer_type is a monotone hint: every exact source lifecycle must
	 * accept a yielded S+XCUR through the centralized current-image gate. */
	assert_source_range_contains(begin_s, abort_s, "cluster_bufmgr_pcm_current_image_locked");
	assert_source_range_contains(abort_s, begin_x, "cluster_bufmgr_pcm_current_image_locked");
	assert_source_range_contains(begin_x, abort_x, "cluster_bufmgr_pcm_current_image_locked");
	assert_source_range_contains(abort_x, drop_helper, "cluster_bufmgr_pcm_current_image_locked");
	assert_source_range_contains(drop_helper, finish, "cluster_bufmgr_pcm_current_image_locked");
	assert_source_range_contains(finish, finish_end, "cluster_bufmgr_pcm_current_image_locked");
	if (begin_s != NULL && begin_x != NULL)
		UT_ASSERT(strstr(begin_s, "BUF_STATE_GET_REFCOUNT") == NULL
				  || strstr(begin_s, "BUF_STATE_GET_REFCOUNT") >= begin_x);
	if (begin_x != NULL && abort_x != NULL)
		UT_ASSERT(strstr(begin_x, "BUF_STATE_GET_REFCOUNT") == NULL
				  || strstr(begin_x, "BUF_STATE_GET_REFCOUNT") >= abort_x);
	if (finish != NULL && finish_end != NULL) {
		const char *refcount = strstr(finish, "BUF_STATE_GET_REFCOUNT");
		const char *auxiliary_retry
			= strstr(finish, "if (finish_mode == CLUSTER_PCM_X_REVOKE_FINISH_DROP) {");
		const char *drop = strstr(finish, "InvalidateBuffer");
		const char *legacy_pi = strstr(finish, "cluster_bufmgr_convert_to_pi_locked");
		const char *mapping = strstr(finish, "partition_lock");
		const char *conditional
			= strstr(finish, "LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)");

		/* Only the auxiliary retry needs zero pins; retained MAIN still
		 * accepts passive pins, as exercised by the real finish tests. */
		UT_ASSERT(auxiliary_retry != NULL && refcount != NULL && auxiliary_retry < refcount
				  && refcount < finish_end);
		UT_ASSERT(drop == NULL || drop >= finish_end);
		UT_ASSERT(legacy_pi == NULL || legacy_pi >= finish_end);
		UT_ASSERT_NOT_NULL(mapping);
		UT_ASSERT_NOT_NULL(conditional);
		if (mapping != NULL && conditional != NULL)
			UT_ASSERT(mapping < conditional);
	}
	free(source);
}

UT_TEST(test_retained_image_release_and_writeback_gates_are_exact)
{
	static const char *const content_write_contract[]
		= { "LockBufHdr",
			"cluster_pcm_own_flags_get",
			"PCM_OWN_FLAG_REVOKING",
			"cluster_bufmgr_pcm_x_retained_image_locked",
			"PCM_OWN_FLAG_GRANT_PENDING",
			"UnlockBufHdr" };
	static const char *const release_contract[]
		= { "source_generation + 1",
			"BufTableHashCode",
			"LWLockAcquire(partition_lock, LW_SHARED)",
			"BufTableLookup",
			"LockBufHdr",
			"PCM_OWN_FLAG_REVOKING",
			"LWLockRelease(partition_lock)",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"LockBufHdr",
			"BufferTagsEqual",
			"BM_VALID",
			"BUF_TYPE_PI",
			"PCM_STATE_N",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED | BM_IO_ERROR",
			"PCM_OWN_FLAG_REVOKING",
			"cluster_pcm_own_revoke_retain_release_exact" };
	char *source = read_bufmgr_source();
	const char *victim;
	const char *sync;
	const char *flush;
	const char *dirty;
	const char *hint;
	const char *shared_reader;
	const char *conditional;
	const char *resident_stamp;
	const char *storage_refresh;

	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_release_retained_image(",
		"\n/* ========================================================================\n * PGRAC "
		"MODIFICATIONS by SqlRush — spec-6.12h D-h2",
		release_contract, lengthof(release_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_x_content_write_permitted(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_snapshot_by_tag(",
							   content_write_contract, lengthof(content_write_contract));

	/* The content-lock ordering is the race proof: an already-started flush
	 * owns SHARE and finishes before retain; after retain owns EXCLUSIVE, all
	 * later Sync/Flush/dirty paths see the immutable retained shape. */
	victim = strstr(source, "\nInvalidateVictimBuffer(");
	sync = strstr(source, "\nSyncOneBuffer(");
	flush = strstr(source, "\nFlushBufferWithRecovery(");
	dirty = strstr(source, "\nMarkBufferDirty(Buffer buffer)");
	hint = strstr(source, "\nMarkBufferDirtyHint(Buffer buffer, bool buffer_std)");
	shared_reader = strstr(source, "\ncluster_bufmgr_pcm_lock_shared(");
	conditional = strstr(source, "\nConditionalLockBuffer(Buffer buffer)");
	resident_stamp = strstr(source, "\ncluster_bufmgr_lock_resident_for_stamp(");
	storage_refresh = strstr(source, "\ncluster_bufmgr_refresh_block_from_storage_for_gcs(");
	UT_ASSERT_NOT_NULL(victim);
	UT_ASSERT_NOT_NULL(sync);
	UT_ASSERT_NOT_NULL(flush);
	UT_ASSERT_NOT_NULL(dirty);
	UT_ASSERT_NOT_NULL(hint);
	UT_ASSERT_NOT_NULL(shared_reader);
	UT_ASSERT_NOT_NULL(conditional);
	UT_ASSERT_NOT_NULL(resident_stamp);
	UT_ASSERT_NOT_NULL(storage_refresh);
	if (victim != NULL)
		UT_ASSERT(strstr(victim, "cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked")
				  < strstr(victim, "ClearBufferTag"));
	if (sync != NULL) {
		const char *first_gate
			= strstr(sync, "cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked");
		const char *content_share
			= strstr(sync, "LWLockAcquire(BufferDescriptorGetContentLock(bufHdr), LW_SHARED)");
		const char *second_gate
			= first_gate != NULL
				  ? strstr(first_gate + 1,
						   "cluster_bufmgr_pcm_x_retained_image_reuse_blocked_locked")
				  : NULL;

		UT_ASSERT_NOT_NULL(first_gate);
		UT_ASSERT_NOT_NULL(content_share);
		UT_ASSERT_NOT_NULL(second_gate);
		if (first_gate != NULL)
			UT_ASSERT(first_gate < strstr(sync, "result |= BUF_REUSABLE"));
		if (content_share != NULL && second_gate != NULL)
			UT_ASSERT(content_share < second_gate);
	}
	if (flush != NULL)
		UT_ASSERT(strstr(flush, "cluster_bufmgr_pcm_x_retained_image_locked")
				  < strstr(flush, "StartBufferIO(buf, false)"));
	if (dirty != NULL)
		UT_ASSERT(strstr(dirty, "cluster_bufmgr_pcm_x_content_holder_write_permitted")
				  < strstr(dirty, "buf_state |= BM_DIRTY"));
	if (hint != NULL) {
		const char *tracked = strstr(hint, "cluster_bufmgr_should_pcm_track(bufHdr)");
		const char *gate = strstr(hint, "cluster_pcm_x_content_holder_mutation_allowed(");
		const char *refuse = gate != NULL ? strstr(gate, "return;") : NULL;
		const char *dirty_flags = strstr(hint, "BM_DIRTY | BM_JUST_DIRTIED");

		/* Hint dirt is optional.  A kept pinned N/PI mirror may have its
		 * in-memory hint byte touched, but without live S/X current authority it
		 * must not regain writeback eligibility and block a later storage refresh. */
		UT_ASSERT_NOT_NULL(tracked);
		UT_ASSERT_NOT_NULL(gate);
		UT_ASSERT_NOT_NULL(refuse);
		UT_ASSERT_NOT_NULL(dirty_flags);
		if (tracked != NULL && gate != NULL && refuse != NULL && dirty_flags != NULL)
			UT_ASSERT(gate < tracked && tracked < refuse && refuse < dirty_flags);
	}
	if (shared_reader != NULL) {
		const char *reserve
			= strstr(shared_reader, "cluster_bufmgr_pcm_begin_grant_reservation_wait(");
		const char *content = strstr(
			shared_reader, "LWLockAcquire(BufferDescriptorGetContentLock(buf), LW_SHARED)");
		const char *w1_reverify
			= strstr(shared_reader, "cluster_pcm_x_cached_cover_reverify_accepts(");
		const char *end = strstr(shared_reader, "/* End ordinary resident SHARE driver. */");

		UT_ASSERT_NOT_NULL(reserve);
		UT_ASSERT_NOT_NULL(content);
		UT_ASSERT_NOT_NULL(w1_reverify);
		UT_ASSERT_NOT_NULL(end);
		if (reserve != NULL && content != NULL && w1_reverify != NULL && end != NULL)
			UT_ASSERT(reserve < content && content < w1_reverify && w1_reverify < end);
	}
	if (conditional != NULL) {
		const char *content
			= strstr(conditional, "LWLockConditionalAcquire(BufferDescriptorGetContentLock(buf)");
		const char *ownership = strstr(conditional, "cluster_pcm_x_conditional_lock_allowed(");
		const char *release
			= strstr(conditional, "LWLockRelease(BufferDescriptorGetContentLock(buf))");

		UT_ASSERT_NOT_NULL(content);
		UT_ASSERT_NOT_NULL(ownership);
		UT_ASSERT_NOT_NULL(release);
		if (content != NULL && ownership != NULL && release != NULL)
			UT_ASSERT(content < ownership && ownership < release);
	}
	if (resident_stamp != NULL) {
		const char *content = strstr(
			resident_stamp, "LWLockAcquire(BufferDescriptorGetContentLock(buf), LW_EXCLUSIVE)");
		const char *gate = strstr(resident_stamp, "cluster_bufmgr_pcm_x_retained_image_locked");

		UT_ASSERT_NOT_NULL(content);
		UT_ASSERT_NOT_NULL(gate);
		if (content != NULL && gate != NULL)
			UT_ASSERT(content < gate);
	}
	if (storage_refresh != NULL) {
		const char *content = strstr(storage_refresh, "LWLockAcquire(content_lock, LW_EXCLUSIVE)");
		const char *gate = strstr(storage_refresh, "cluster_bufmgr_pcm_x_content_write_permitted");
		const char *copy = strstr(storage_refresh, "memcpy((char *) BufHdrGetBlock(buf)");

		UT_ASSERT_NOT_NULL(content);
		UT_ASSERT_NOT_NULL(gate);
		UT_ASSERT_NOT_NULL(copy);
		if (content != NULL && gate != NULL && copy != NULL)
			UT_ASSERT(content < gate && gate < copy);
	}
	free(source);
}

UT_TEST(test_retained_drain_retags_invalid_only_after_exact_token_release)
{
	static const char *const drain_contract[]
		= { "cluster_pcm_own_revoke_retain_release_exact", "result == CLUSTER_PCM_OWN_OK",
			"cluster_pcm_x_retained_release_retag", "&buf->buffer_type", "UnlockBufHdr" };
	char *source = read_bufmgr_source();
	const char *release;
	const char *release_end;

	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_release_retained_image(",
		"\n/* ========================================================================\n * PGRAC "
		"MODIFICATIONS by SqlRush — spec-6.12h D-h2",
		drain_contract, lengthof(drain_contract));

	release = strstr(source, "\ncluster_bufmgr_pcm_own_release_retained_image(");
	release_end = release != NULL ? strstr(release + 1, "\n/* "
														"=========================================="
														"==============================\n * PGRAC ")
								  : NULL;
	UT_ASSERT_NOT_NULL(release);
	UT_ASSERT_NOT_NULL(release_end);
	if (release != NULL && release_end != NULL)
		UT_ASSERT(strstr(release, "InvalidateBufferCommitTailLocked") == NULL
				  || strstr(release, "InvalidateBufferCommitTailLocked") >= release_end);

	free(source);
}

UT_TEST(test_source_settlement_releases_fence_without_discarding_pi)
{
	static const char *const preserve_contract[]
		= { "source_generation == 0",		"cluster_pcm_own_revoke_retain_release_exact",
			"result == CLUSTER_PCM_OWN_OK", "buf->buffer_type != (uint8) BUF_TYPE_PI",
			"(buf_state & BM_VALID) == 0",	"UnlockBufHdr" };
	char *source = read_bufmgr_source();
	const char *preserve;
	const char *preserve_end;

	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_release_retained_fence_preserve_pi(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_release_retained_image(", preserve_contract,
		lengthof(preserve_contract));
	preserve = strstr(source, "\ncluster_bufmgr_pcm_own_release_retained_fence_preserve_pi(");
	preserve_end
		= preserve != NULL
			  ? strstr(preserve + 1,
					   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_release_retained_image(")
			  : NULL;
	UT_ASSERT_NOT_NULL(preserve);
	UT_ASSERT_NOT_NULL(preserve_end);
	if (preserve != NULL && preserve_end != NULL) {
		const char *retag = strstr(preserve, "cluster_pcm_x_retained_release_retag");

		UT_ASSERT(retag == NULL || retag >= preserve_end);
	}
	free(source);
}

UT_TEST(test_source_settlement_post_release_n_pi_remains_exactly_observable)
{
	static const char *const observe_contract[]
		= { "expected_n->flags != PCM_OWN_FLAG_REVOKING",
			"expected_n->flags != 0",
			"cluster_pcm_own_snapshot_equal_exact(&live, expected_n)",
			"live.flags == PCM_OWN_FLAG_REVOKING || live.flags == 0",
			"live.pcm_state == (uint8)PCM_STATE_N",
			"live.buffer_type == (uint8)BUF_TYPE_PI",
			"(live.semantic_buf_state & BM_VALID) != 0" };
	char *source = read_bufmgr_source();

	/* SourceSettlement clears the retained token before its entry-lock commit.
	 * The exact undrained pair is checked by the caller; this BufferDesc half
	 * must recognize both sides of that bounded physical-release window. */
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_n_retained_release_inflight_exact(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_n_storage_candidate_exact(",
		observe_contract, lengthof(observe_contract));
	free(source);
}

UT_TEST(test_queue_s_release_finish_is_header_exact_and_returns_fresh_n)
{
	static const char *const release_contract[] = { "expected_s->pcm_state != (uint8) PCM_STATE_S",
													"expected_s->flags != 0",
													"LockBufHdr",
													"cluster_pcm_own_fence_matches_locked",
													"cluster_pcm_own_bump_locked",
													"buf->pcm_state = (uint8) PCM_STATE_N",
													"cluster_pcm_own_snapshot_locked",
													"UnlockBufHdr" };
	char *source = read_bufmgr_source();

	/* The caller proves the exact remote RELEASE application ACK before this
	 * adapter.  The adapter then normalizes only the matching S tuple and
	 * returns the fresh N generation that PREPARE must reserve. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_finish_s_release_to_n(",
							   "\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_begin_x_reservation(",
							   release_contract, lengthof(release_contract));
	free(source);
}

UT_TEST(test_resource_x_remote_s_finish_requires_content_and_exact_revoke)
{
	typedef ClusterPcmOwnResult (*RemoteSFinishFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
												   ClusterPcmOwnSnapshot *);
	static const char *const finish_contract[]
		= { "LWLockHeldByMe(BufferDescriptorGetContentLock(buf))",
			"expected_revoking->pcm_state != (uint8)PCM_STATE_S",
			"expected_revoking->flags != PCM_OWN_FLAG_REVOKING",
			"expected_revoking->reservation_token == 0",
			"LockBufHdr(buf)",
			"cluster_pcm_own_fence_matches_locked(buf, expected_revoking)",
			"cluster_bufmgr_pcm_current_image_locked(buf, buf_state)",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"cluster_pcm_own_revoke_commit_exact(",
			"buf->pcm_state = (uint8)PCM_STATE_N",
			"buf->buffer_type = (uint8)BUF_TYPE_CURRENT",
			"cluster_pcm_own_snapshot_locked(buf, out_n_snapshot)",
			"UnlockBufHdr(buf, buf_state)" };
	char *source = read_bufmgr_source();

	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_finish_remote_s_block_to_n), RemoteSFinishFn));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_finish_remote_s_rearm_exact(",
							   "\n/*\n * Release a passively pinned MAIN/INIT S mirror",
							   finish_contract, lengthof(finish_contract));
	free(source);
}

UT_TEST(test_r11_lockbuffer_writer_selector_is_single_ingress_choice_and_exclusive)
{
	static const char *const selector_contract[]
		= { "pcm_writer_path = cluster_resource_x_writer_path_snapshot(",
			"if (pcm_writer_path != RESOURCE_X_WRITER_TARGET)",
			"cluster_bufmgr_resource_x_writer_report_failure(",
			"R11 target-only writer selector",
			"for (;;)",
			"cluster_bufmgr_pcm_x_writer_prepare_target(",
			"pcm_writer_r4_generation",
			"&pcm_x_absolute_deadline_us",
			"LWLockAcquire(",
			"cluster_bufmgr_pcm_x_writer_activate(",
			"pcm_x_writer, true",
			"LWLockRelease(",
			"cluster_lockbuffer_barrier_refusal" };
	char *source = read_bufmgr_source();
	const char *ingress
		= source != NULL ? strstr(source, "\nLockBufferInternal_trace_impl(Buffer buffer, int mode")
						 : NULL;
	const char *end = ingress != NULL ? strstr(ingress, "\nvoid\nLockBuffer(") : NULL;
	const char *choice
		= ingress != NULL ? strstr(ingress, "cluster_resource_x_writer_path_snapshot(") : NULL;
	const char *another
		= choice != NULL ? strstr(choice + 1, "cluster_resource_x_writer_path_snapshot(") : NULL;

	UT_ASSERT_NOT_NULL(source);
	if (source == NULL)
		return;
	/* Count this ingress, not independent direct-init/eviction/resident-X
	 * revalidations elsewhere. A second implementation selection here is
	 * forbidden even when the whole-file call count happens to be unchanged. */
	UT_ASSERT_NOT_NULL(ingress);
	UT_ASSERT_NOT_NULL(end);
	UT_ASSERT_NOT_NULL(choice);
	if (end != NULL && choice != NULL) {
		UT_ASSERT(choice < end);
		UT_ASSERT(another == NULL || another >= end);
	}
	assert_ordered_in_function(source, "\nLockBufferInternal_trace_impl(Buffer buffer, int mode",
							   "\nvoid\nLockBuffer(", selector_contract,
							   lengthof(selector_contract));
	/* The selected target wrapper receives the exact sampled R4 generation. */
	UT_ASSERT_NOT_NULL(strstr(source, "&pcm_x_absolute_deadline_us"));
	free(source);
}

UT_TEST(test_queue_holder_snapshot_by_tag_is_mapping_and_header_exact)
{
	typedef ClusterPcmOwnResult (*SnapshotByTagFn)(const BufferTag *, int *,
												   ClusterPcmOwnSnapshot *);
	static const char *const snapshot_contract[]
		= { "BufTableHashCode", "LWLockAcquire(partition_lock, LW_SHARED)",
			"BufTableLookup",	"GetBufferDescriptor",
			"LockBufHdr",		"BufferTagsEqual",
			"BM_VALID",			"cluster_pcm_own_snapshot_locked",
			"UnlockBufHdr",		"LWLockRelease(partition_lock)" };
	char *source = read_bufmgr_source();

	UT_ASSERT(__builtin_types_compatible_p(__typeof__(&cluster_bufmgr_pcm_own_snapshot_by_tag),
										   SnapshotByTagFn));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_snapshot_by_tag(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_finish_s_release_to_n(", snapshot_contract,
		lengthof(snapshot_contract));
	free(source);
}

UT_TEST(test_queue_passive_pinned_s_release_serializes_bytes_and_ownership)
{
	typedef ClusterPcmOwnResult (*PassiveReleaseFn)(const BufferTag *, XLogRecPtr *, uint64 *);
	static const char *const release_contract[]
		= { "BufTableHashCode",
			"LWLockAcquire(partition_lock, LW_SHARED)",
			"BufTableLookup",
			"LockBufHdr",
			"cluster_pcm_x_revoke_finish_mode(tag, shared_refcount)",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockRelease(partition_lock)",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"cluster_pcm_own_fence_matches_locked",
			"PageGetLSN",
			"FlushBuffer(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL)",
			"LockBufHdr",
			"cluster_pcm_own_fence_matches_locked",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"result = CLUSTER_PCM_OWN_BUSY",
			"cluster_pcm_own_bump_locked",
			"buf->pcm_state = (uint8) PCM_STATE_N",
			"buf->buffer_type = (uint8) BUF_TYPE_PI",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"BM_IO_ERROR",
			"cluster_bufmgr_unpin_for_gcs" };
	char *source = read_bufmgr_source();

	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_release_pinned_s_for_gcs), PassiveReleaseFn));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_release_pinned_s_for_gcs(",
		"\nClusterPcmOwnResult\ncluster_bufmgr_pcm_own_publish_installed_x_image(",
		release_contract, lengthof(release_contract));
	free(source);
}

UT_TEST(test_current_image_shape_accepts_monotone_xcur_after_x_to_s_yield)
{
	UT_ASSERT(cluster_pcm_x_current_image_shape((uint8)PCM_STATE_S, (uint8)BUF_TYPE_SCUR, true));
	UT_ASSERT(cluster_pcm_x_current_image_shape((uint8)PCM_STATE_S, (uint8)BUF_TYPE_XCUR, true));
	UT_ASSERT(!cluster_pcm_x_current_image_shape((uint8)PCM_STATE_X, (uint8)BUF_TYPE_SCUR, true));
	UT_ASSERT(cluster_pcm_x_current_image_shape((uint8)PCM_STATE_X, (uint8)BUF_TYPE_XCUR, true));
	UT_ASSERT(!cluster_pcm_x_current_image_shape((uint8)PCM_STATE_N, (uint8)BUF_TYPE_PI, true));
	UT_ASSERT(!cluster_pcm_x_current_image_shape((uint8)PCM_STATE_S, (uint8)BUF_TYPE_PI, true));
	UT_ASSERT(!cluster_pcm_x_current_image_shape((uint8)PCM_STATE_S, (uint8)BUF_TYPE_XCUR, false));
}

UT_TEST(test_conditional_lock_preserves_native_off_and_enforces_tracked_x)
{
	UT_ASSERT(
		cluster_pcm_x_conditional_lock_allowed(false, true, false, (uint8)PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(
		cluster_pcm_x_conditional_lock_allowed(true, false, false, (uint8)PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(
		!cluster_pcm_x_conditional_lock_allowed(true, true, false, (uint8)PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(
		!cluster_pcm_x_conditional_lock_allowed(true, true, false, (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(
		cluster_pcm_x_conditional_lock_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(
		!cluster_pcm_x_conditional_lock_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 7, 0));
	UT_ASSERT(
		!cluster_pcm_x_conditional_lock_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 0, 41));
	UT_ASSERT(
		!cluster_pcm_x_conditional_lock_allowed(false, false, true, (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(!cluster_pcm_x_conditional_lock_allowed(false, false, false, (uint8)PCM_STATE_X,
													  PCM_OWN_FLAG_GRANT_PENDING, 0, 0));
}

UT_TEST(test_resource_x_ordinary_mutation_gate_dominates_dirty_hint_and_flush)
{
	static const char *const dirty_contract[]
		= { "cluster_bufmgr_pcm_x_content_holder_write_permitted(",
			"pg_atomic_read_u32(&bufHdr->state)" };
	static const char *const holder_contract[]
		= { "LockBufHdr",
			"cluster_pcm_x_content_holder_mutation_allowed(",
			"cluster_bufmgr_pcm_x_retained_image_locked",
			"cluster_pcm_own_flags_get",
			"cluster_pcm_own_writer_activation_token_get",
			"cluster_pcm_own_resource_x_activation_generation_get",
			"UnlockBufHdr",
			"return permitted" };
	static const char *const hint_contract[]
		= { "LockBufHdr", "cluster_pcm_x_content_holder_mutation_allowed(", "UnlockBufHdr",
			"XLogHintBitIsNeeded()" };
	static const char *const flush_contract[]
		= { "LockBufHdr", "cluster_pcm_x_flush_fence_consistent(", "UnlockBufHdr",
			"StartBufferIO(buf, false)" };
	char *source;

	UT_ASSERT(
		cluster_pcm_x_ordinary_mutation_allowed(false, true, false, (uint8)PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(
		cluster_pcm_x_ordinary_mutation_allowed(true, false, false, (uint8)PCM_STATE_N, 0, 0, 0));
	UT_ASSERT(
		cluster_pcm_x_ordinary_mutation_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 0, 0));
	UT_ASSERT(
		!cluster_pcm_x_ordinary_mutation_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 12, 0));
	UT_ASSERT(
		!cluster_pcm_x_ordinary_mutation_allowed(true, true, false, (uint8)PCM_STATE_X, 0, 0, 41));
	UT_ASSERT(
		!cluster_pcm_x_ordinary_mutation_allowed(true, true, false, (uint8)PCM_STATE_S, 0, 0, 0));
	UT_ASSERT(cluster_pcm_x_flush_fence_consistent(false, 12, 41));
	UT_ASSERT(!cluster_pcm_x_flush_fence_consistent(true, 12, 0));
	UT_ASSERT(cluster_pcm_x_flush_fence_consistent(true, 0, 0));

	source = read_bufmgr_source();
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_x_content_holder_write_permitted(",
							   "\nbool\ncluster_bufmgr_pcm_x_ordinary_content_write_permitted(",
							   holder_contract, lengthof(holder_contract));
	assert_ordered_in_function(source, "\nMarkBufferDirty(", "\n/*\n * ReleaseAndReadBuffer",
							   dirty_contract, lengthof(dirty_contract));
	assert_ordered_in_function(source, "\nMarkBufferDirtyHint(",
							   "\n/*\n * Release buffer content locks", hint_contract,
							   lengthof(hint_contract));
	assert_ordered_in_function(source, "\nFlushBufferWithRecovery(",
							   "\n/*\n * RelationGetNumberOfBlocksInFork", flush_contract,
							   lengthof(flush_contract));
	free(source);
}

UT_TEST(test_preexisting_content_holder_can_finish_before_pre_retention_drain)
{
	static const char *const dirty_contract[]
		= { "cluster_bufmgr_pcm_x_content_holder_write_permitted(",
			"pg_atomic_read_u32(&bufHdr->state)" };
	static const char *const hint_contract[]
		= { "LockBufHdr", "cluster_pcm_x_content_holder_mutation_allowed(", "UnlockBufHdr",
			"XLogHintBitIsNeeded()" };
	static const char *const itl_write_contract[]
		= { "LWLockHeldByMeInMode(", "LockBufHdr", "cluster_pcm_x_content_holder_mutation_allowed(",
			"PCM_OWN_FLAG_REVOKING", "UnlockBufHdr" };
	char *source;
	ClusterPcmOwnSnapshot captured;
	ClusterPcmOwnSnapshot live;

	/* REVOKING still closes every new ordinary entrance.  A foreground that
	 * already owns BufferContent predates the nonblocking drain, however, and
	 * must be allowed to finish so that the drain observes BUSY, aborts the
	 * exact revoke, and returns to the event loop. */
	UT_ASSERT(!cluster_pcm_x_ordinary_mutation_allowed(true, true, false, (uint8)PCM_STATE_X,
													   PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(cluster_pcm_x_content_holder_mutation_allowed(true, true, false, (uint8)PCM_STATE_X,
															PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_content_holder_mutation_allowed(true, true, true, (uint8)PCM_STATE_X,
															 PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_content_holder_mutation_allowed(true, true, false, (uint8)PCM_STATE_S,
															 PCM_OWN_FLAG_REVOKING, 0, 0));
	UT_ASSERT(!cluster_pcm_x_content_holder_mutation_allowed(true, true, false, (uint8)PCM_STATE_X,
															 PCM_OWN_FLAG_REVOKING, 12, 0));
	UT_ASSERT(!cluster_pcm_x_content_holder_mutation_allowed(true, true, false, (uint8)PCM_STATE_X,
															 PCM_OWN_FLAG_REVOKING, 0, 41));

	/* A27: the same pre-existing content-X bracket can observe the exact
	 * nonblocking drain before or after its reversible REVOKING publication.
	 * Token/flag churn is not a new current-block authority; every immutable
	 * axis and every non-revoke lifecycle shape remains strict. */
	memset(&captured, 0, sizeof(captured));
	captured.tag.spcOid = 1;
	captured.tag.dbOid = 2;
	captured.tag.relNumber = 319;
	captured.tag.forkNum = MAIN_FORKNUM;
	captured.tag.blockNum = 7;
	captured.generation = UINT64_C(83);
	captured.reservation_token = UINT64_C(140);
	captured.pcm_state = (uint8)PCM_STATE_X;
	live = captured;
	live.reservation_token++;
	live.flags = PCM_OWN_FLAG_REVOKING;
	UT_ASSERT(cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	UT_ASSERT(cluster_pcm_x_content_holder_dml_authority_equivalent(&live, &captured));
	live.flags = 0;
	UT_ASSERT(cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.generation++;
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.tag.blockNum++;
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.pcm_state = (uint8)PCM_STATE_S;
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.flags = PCM_OWN_FLAG_REVOKING;
	live.reservation_token = 0;
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));
	live = captured;
	live.resource_x_activation_generation = UINT64_C(41);
	UT_ASSERT(!cluster_pcm_x_content_holder_dml_authority_equivalent(&captured, &live));

	source = read_bufmgr_source();
	assert_ordered_in_function(source, "\nMarkBufferDirty(", "\n/*\n * ReleaseAndReadBuffer",
							   dirty_contract, lengthof(dirty_contract));
	assert_ordered_in_function(source, "\nMarkBufferDirtyHint(",
							   "\n/*\n * Release buffer content locks", hint_contract,
							   lengthof(hint_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_block_write_permitted(", "\n#endif",
							   itl_write_contract, lengthof(itl_write_contract));
	free(source);
}

UT_TEST(test_resource_x_t2_t3_buffer_owner_is_generation_exact_and_ordered)
{
	static const char *const t2_contract[]
		= { "BufTableLookup",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"cluster_gcs_block_compute_checksum(image->page_bytes)",
			"memcpy(page, image->page_bytes, BLCKSZ)",
			"PageSetLSN",
			"cluster_pcm_own_resource_x_activation_bind_exact(",
			"cluster_pcm_own_snapshot_locked",
			"LWLockRelease(content_lock)",
			"cluster_bufmgr_unpin_for_gcs" };
	static const char *const t3_contract[]
		= { "BufTableLookup",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockConditionalAcquire(content_lock, LW_EXCLUSIVE)",
			"cluster_pcm_x_resource_x_t3_snapshot_exact",
			"cluster_pcm_own_resource_x_activation_clear_exact(",
			"cluster_pcm_own_snapshot_locked",
			"LWLockRelease(content_lock)",
			"cluster_bufmgr_unpin_for_gcs" };
	ResourceXAcquisitionRef ref;
	ClusterPcmOwnSnapshot live;
	char *source;

	memset(&ref, 0, sizeof(ref));
	ref.assertion.resource.spcOid = 1663;
	ref.assertion.resource.dbOid = 1;
	ref.assertion.resource.relNumber = 100;
	ref.assertion.resource.forkNum = MAIN_FORKNUM;
	ref.assertion.resource.blockNum = 71;
	ref.assertion.requester_node = 2;
	ref.formation = 17;
	ref.acquisition_generation = 41;
	memset(&live, 0, sizeof(live));
	live.tag = ref.assertion.resource;
	live.generation = 9;
	live.reservation_token = 12;
	live.writer_activation_token = 12;
	live.pcm_state = (uint8)PCM_STATE_X;
	UT_ASSERT_EQ(sizeof(ResourceXCurrentImage), 264);
	UT_ASSERT(cluster_pcm_x_resource_x_t2_snapshot_exact(&ref, &live));
	live.resource_x_activation_generation = ref.acquisition_generation;
	UT_ASSERT(cluster_pcm_x_resource_x_t2_snapshot_exact(&ref, &live));
	UT_ASSERT(cluster_pcm_x_resource_x_t3_snapshot_exact(&ref, &live));
	live.resource_x_activation_generation++;
	UT_ASSERT(!cluster_pcm_x_resource_x_t2_snapshot_exact(&ref, &live));
	UT_ASSERT(!cluster_pcm_x_resource_x_t3_snapshot_exact(&ref, &live));
	live.resource_x_activation_generation = ref.acquisition_generation;
	live.writer_activation_token = 0;
	UT_ASSERT(!cluster_pcm_x_resource_x_t2_snapshot_exact(&ref, &live));
	UT_ASSERT(!cluster_pcm_x_resource_x_t3_snapshot_exact(&ref, &live));

	source = read_bufmgr_source();
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_activate_x_by_tag(",
							   "\n/* T3 removes the Resource-X generation", t2_contract,
							   lengthof(t2_contract));
	assert_ordered_in_function(source,
							   "\ncluster_bufmgr_pcm_own_writer_activation_clear_by_tag_exact(",
							   "\n/* R8 reconfiguration owner", t3_contract, lengthof(t3_contract));
	free(source);
}

UT_TEST(test_queue_passive_n_mirror_is_never_gcs_ship_authority)
{
	static const char *const probe_contract[]
		= { "LockBufHdr", "cluster_bufmgr_pcm_current_image_locked", "UnlockBufHdr" };
	static const char *const copy_contract[]
		= { "LockBufHdr",
			"cluster_bufmgr_pcm_current_image_locked",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockConditionalAcquire(content_lock, copy_lock_mode)",
			"cluster_bufmgr_pcm_current_image_locked",
			"cluster_bufmgr_gcs_copy_defer_data(",
			"BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED",
			"FlushBuffer(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL)",
			"(buf_state & copy_forbidden) == 0",
			"memcpy(dst, page, BLCKSZ)" };
	static const char *const live_sge_contract[]
		= { "LockBufHdr",
			"cluster_bufmgr_pcm_current_image_locked",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockConditionalAcquire(content_lock, LW_SHARED)",
			"cluster_bufmgr_pcm_current_image_locked",
			"*out_page_addr = page" };
	static const char *const smart_contract[]
		= { "LockBufHdr",
			"cluster_bufmgr_pcm_current_image_locked",
			"cluster_bufmgr_pin_for_gcs_locked",
			"LWLockConditionalAcquire(content_lock, LW_SHARED)",
			"cluster_bufmgr_pcm_current_image_locked",
			"memcpy(dst, page, BLCKSZ)" };
	char *source = read_bufmgr_source();

	assert_ordered_in_function(source, "\ncluster_bufmgr_probe_block_for_gcs(",
							   "\n/*\n * Read the shared-storage version", probe_contract,
							   lengthof(probe_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_copy_block_for_gcs(",
							   "\n/*\n * Borrow a live shared_buffers page", copy_contract,
							   lengthof(copy_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_borrow_block_for_gcs_live_sge(",
							   "\nvoid\ncluster_bufmgr_release_block_for_gcs_live_sge(",
							   live_sge_contract, lengthof(live_sge_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_copy_block_for_gcs_smart_fusion(",
							   "\n/*\n * cluster_bufmgr_redeclare_scan_chunk", smart_contract,
							   lengthof(smart_contract));
	free(source);
}

UT_TEST(test_gcs_ship_copy_reports_exact_nonblocking_refusal_stage)
{
	static const char *const refusal_contract[]
		= { "CLUSTER_BUFMGR_GCS_COPY_REFUSAL_NOT_RESIDENT",
			"CLUSTER_BUFMGR_GCS_COPY_REFUSAL_CURRENT_INVALID",
			"CLUSTER_BUFMGR_GCS_COPY_REFUSAL_CONTENT_LOCK_FIRST",
			"CLUSTER_BUFMGR_GCS_COPY_REFUSAL_CONTENT_LOCK_SECOND",
			"CLUSTER_BUFMGR_GCS_COPY_REFUSAL_WAL_RECHECK_CHANGED" };
	char *source = read_bufmgr_source();
	const char *copy
		= source != NULL ? strstr(source, "\ncluster_bufmgr_copy_block_for_gcs(") : NULL;
	const char *copy_end
		= copy != NULL ? strstr(copy, "\n/*\n * Borrow a live shared_buffers page") : NULL;
	int i;

	/* P0-21 observation contract: every nonblocking false return that can
	 * become holder-side DENIED_MASTER_NOT_HOLDER identifies the precise
	 * residency/current-image/content-lock/WAL-recheck refusal stage. */
	UT_ASSERT_NOT_NULL(copy);
	UT_ASSERT_NOT_NULL(copy_end);
	if (copy != NULL && copy_end != NULL) {
		for (i = 0; i < lengthof(refusal_contract); i++) {
			const char *hit = strstr(copy, refusal_contract[i]);

			UT_ASSERT_NOT_NULL(hit);
			if (hit != NULL)
				UT_ASSERT(hit < copy_end);
		}
	}
	free(source);
}

UT_TEST(test_queue_installed_image_publication_is_exact_and_content_locked)
{
	typedef ClusterPcmOwnResult (*PublishImageFn)(BufferDesc *, const ClusterPcmOwnSnapshot *,
												  uint64);
	static const char *const publish_contract[]
		= { "LWLockHeldByMe(BufferDescriptorGetContentLock(buf))",
			"LockBufHdr",
			"BufferTagsEqual",
			"cluster_pcm_own_gen_get",
			"cluster_pcm_own_reservation_token_get",
			"PCM_OWN_FLAG_GRANT_PENDING",
			"buf->pcm_state != (uint8) PCM_STATE_N",
			"buf_state |= BM_VALID",
			"UnlockBufHdr" };
	char *source = read_bufmgr_source();

	UT_ASSERT(__builtin_types_compatible_p(
		__typeof__(&cluster_bufmgr_pcm_own_publish_installed_x_image), PublishImageFn));
	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_publish_installed_x_image(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_begin_grant_reservation(", publish_contract,
		lengthof(publish_contract));
	free(source);
}

UT_TEST(test_queue_self_source_handoff_is_single_lifecycle_and_readonly_drain)
{
	static const char *const handoff_contract[] = { "LWLockHeldByMe(content_lock)",
													"LockBufHdr",
													"cluster_pcm_own_classify_live_flags",
													"cluster_bufmgr_pcm_current_image_locked",
													"cluster_pcm_own_revoke_to_grant_handoff_exact",
													"UnlockBufHdr" };
	static const char *const drain_proof_contract[] = { "BufMappingPartitionLock",
														"BufTableLookup",
														"CLUSTER_PCM_OWN_OK",
														"LockBufHdr",
														"cluster_pcm_own_classify_live_flags",
														"UnlockBufHdr",
														"CLUSTER_PCM_OWN_CORRUPT" };
	char *source = read_bufmgr_source();
	const char *handoff;
	const char *handoff_end;
	const char *forbidden;

	assert_ordered_in_function(
		source, "\ncluster_bufmgr_pcm_own_handoff_revoke_to_x_reservation(",
		"\nstatic ClusterPcmOwnResult\ncluster_pcm_own_finish_grant_reservation(", handoff_contract,
		lengthof(handoff_contract));
	handoff = strstr(source, "\ncluster_bufmgr_pcm_own_handoff_revoke_to_x_reservation(");
	handoff_end
		= handoff != NULL
			  ? strstr(handoff,
					   "\nstatic ClusterPcmOwnResult\ncluster_pcm_own_finish_grant_reservation(")
			  : NULL;
	UT_ASSERT_NOT_NULL(handoff);
	UT_ASSERT_NOT_NULL(handoff_end);
	if (handoff != NULL && handoff_end != NULL) {
		forbidden = strstr(handoff, "cluster_pcm_own_reservation_begin_exact(");
		UT_ASSERT(forbidden == NULL || forbidden >= handoff_end);
		forbidden = strstr(handoff, "cluster_pcm_own_reservation_abort_exact(");
		UT_ASSERT(forbidden == NULL || forbidden >= handoff_end);
	}
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_self_handoff_probe(",
							   "\n/* ==========", drain_proof_contract,
							   lengthof(drain_proof_contract));
	free(source);
}

UT_TEST(test_pcm_x_retain_flush_error_injection_is_exact_and_pre_write)
{
	static const char *const finish_flush_contract[]
		= { "bool finish_fault_armed",
			"cluster_injection_is_armed(\"cluster-pcm-x-retain-flush-error\")",
			"forced_test_flush = finish_fault_armed &&",
			"cluster_pcm_x_retain_flush_error_target_matches(",
			"expected_revoking->tag.spcOid",
			"expected_revoking->tag.dbOid",
			"expected_revoking->tag.relNumber",
			"(int) expected_revoking->tag.forkNum",
			"expected_revoking->tag.blockNum",
			"log_non_target_finish = finish_fault_armed && !forced_test_flush",
			"if (forced_test_flush)",
			"buf_state |= BM_DIRTY | BM_JUST_DIRTIED",
			"needs_flush =",
			"cluster_pcm_x_finish_retain_flush_active = true",
			"cluster_pcm_x_finish_retain_flush_fault_active = forced_test_flush",
			"FlushBufferWithAttempt(buf, NULL, IOOBJECT_RELATION, IOCONTEXT_NORMAL,",
			"cluster_pcm_x_finish_retain_flush_fault_active = false",
			"cluster_pcm_x_finish_retain_flush_active = false",
			"cluster PCM-X retained-image finish FlushBuffer succeeded" };
	static const char *const flush_error_contract[]
		= { "if (!StartBufferIO(buf, false))",
			"cluster_pcm_x_finish_retain_flush_io_active = true",
			"cluster_pcm_x_finish_retain_flush_active",
			"cluster_pcm_x_finish_retain_flush_fault_active",
			"cluster_pcm_own_flags_get(buf->buf_id) == PCM_OWN_FLAG_REVOKING",
			"CLUSTER_INJECTION_POINT(\"cluster-pcm-x-retain-flush-error\")",
			"cluster_injection_should_skip(\"cluster-pcm-x-retain-flush-error\")",
			"errmsg(\"injected PCM-X retained-image FlushBuffer failure\")",
			"smgrwrite(",
			"TerminateBufferIO(buf, true, 0)",
			"cluster_pcm_x_finish_retain_flush_io_active = false" };
	static const char *const catch_contract[]
		= { "PG_CATCH();",
			"cluster_pcm_x_finish_retain_flush_fault_active = false",
			"cluster_pcm_x_finish_retain_flush_active = false",
			"if (cluster_pcm_x_finish_retain_flush_error_context_pushed)",
			"error_context_stack = cluster_pcm_x_finish_retain_flush_error_context_previous",
			"if (content_locked && LWLockHeldByMe(content_lock))",
			"HOLD_INTERRUPTS();",
			"if (cluster_pcm_x_finish_retain_flush_io_active)",
			"cluster_pcm_x_finish_retain_flush_io_active = false",
			"AbortBufferIO(BufferDescriptorGetBuffer(buf))",
			"LWLockRelease(content_lock)",
			"cluster_bufmgr_unpin_for_gcs(buf)",
			"PG_RE_THROW();" };
	static const char *const non_target_contract[]
		= { "PG_END_TRY();",
			"if (caller_pinned)",
			"cluster_bufmgr_unpin_for_gcs(buf)",
			"if (result == CLUSTER_PCM_OWN_OK && log_non_target_finish)",
			"cluster PCM-X retained-image finish fault skipped non-target",
			"actual=%u/%u/%u/%d/%u target=\\\"%s\\\"",
			"cluster_pcm_x_retain_flush_error_target" };
	char *source = read_bufmgr_source();
	const char *finish;
	const char *catch;
	const char *rethrow;
	const char *resume;

	/* The point is armed only at the finish-revoke-retain seam.  An exact
	 * configured BufferTag makes an otherwise already-flushed copy dirty
	 * without changing bytes, so the caller-pin/content-EXCLUSIVE FlushBuffer
	 * leg is deterministic.  An armed non-target records evidence only after
	 * successful revalidation, unlock, and unpin; it neither dirties nor enters
	 * the dispatch scope.  The generic flush path dispatches the point only
	 * while that exact matching call is active and its ownership token is still
	 * REVOKING.  ERROR clears both dynamic flags before cleanup.  It also clears
	 * process interrupt holdoff count before longjmp, so the cleanup must
	 * restore FlushBuffer's stack-local error callback, release content
	 * authority with a replacement hold, abort the exact ResourceOwner-tracked
	 * BufferIO while its raw pin is still live, and only then unpin.  Otherwise
	 * an aux worker that absorbs the ERROR reaches commit-style resource-owner
	 * cleanup and PANICs with "lost track of buffer IO".  LWLockRelease consumes
	 * the replacement hold itself; a second RESUME would underflow in cassert
	 * builds and an unconditional HOLD would leak on the no-lock path. */
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(",
							   "\ncluster_bufmgr_pcm_own_release_retained_image(",
							   finish_flush_contract, lengthof(finish_flush_contract));
	assert_ordered_in_function(source, "\nFlushBuffer(", "\n/*\n * RelationGetNumberOfBlocksInFork",
							   flush_error_contract, lengthof(flush_error_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(",
							   "\ncluster_bufmgr_pcm_own_release_retained_image(", catch_contract,
							   lengthof(catch_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(",
							   "\ncluster_bufmgr_pcm_own_release_retained_image(",
							   non_target_contract, lengthof(non_target_contract));
	finish = strstr(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(");
	UT_ASSERT_NOT_NULL(finish);
	catch = strstr(finish, "PG_CATCH();");
	UT_ASSERT_NOT_NULL(catch);
	rethrow = strstr(catch, "PG_RE_THROW();");
	UT_ASSERT_NOT_NULL(rethrow);
	resume = strstr(catch, "RESUME_INTERRUPTS();");
	UT_ASSERT(resume == NULL || resume > rethrow);
	free(source);
}

UT_TEST(test_resource_x_preuse_drift_reprobes_only_current_valid_tuple)
{
	ClusterPcmOwnSnapshot live;

	memset(&live, 0, sizeof(live));
	live.generation = UINT64_C(83);
	live.reservation_token = UINT64_C(140);
	live.pcm_state = (uint8)PCM_STATE_N;
	UT_ASSERT(cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));

	/* A successor may be settled already or may still own the exact local
	 * reservation.  Re-probing grants nothing; the ordinary target acquire
	 * must classify the current round again under the original deadline. */
	live.pcm_state = (uint8)PCM_STATE_S;
	UT_ASSERT(cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.pcm_state = (uint8)PCM_STATE_X;
	live.flags = PCM_OWN_FLAG_REVOKING;
	live.reservation_token = UINT64_C(141);
	UT_ASSERT(cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.pcm_state = (uint8)PCM_STATE_N;
	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	UT_ASSERT(cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));

	/* Formation/R4/tag drift and malformed ownership tuples never enter the
	 * local retry.  They retain the existing fail-closed classification. */
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, false, true, true));
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, false, true));
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, false));
	live.flags = PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING;
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.flags = PCM_OWN_FLAG_REVOKING;
	live.reservation_token = 0;
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.flags = 0;
	live.reservation_token = UINT64_C(140);
	live.generation = 0;
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.generation = UINT64_MAX;
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.generation = UINT64_C(83);
	live.reservation_token = UINT64_MAX;
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
	live.reservation_token = UINT64_C(140);
	live.pcm_state = UINT8_C(255);
	UT_ASSERT(!cluster_pcm_x_target_preuse_drift_retryable(&live, true, true, true));
}

UT_TEST(test_resource_x_target_writer_context_is_post_t3_and_local_cleanup_only)
{
	static const char *const target_contract[]
		= { "entry->phase = PCM_X_WRITER_LEDGER_HANDOFF",
			"cluster_gcs_resource_x_target_acquire_until_exact(",
			"absolute_deadline_us",
			"context.ref = terminal_ref",
			"context.r4_record_generation = r4_generation",
			"context.buffer_ownership_generation = granted.generation",
			"context.writer_activation_token = 0",
			"context.resource_x_activation_generation = 0",
			"cluster_gcs_resource_x_target_context_recheck_exact(",
			"&context",
			"cluster_pcm_x_target_preuse_drift_retryable(",
			"continue;",
			"entry->authority = context",
			"entry->phase = PCM_X_WRITER_LEDGER_ACQUIRING" };
	static const char *const activation_contract[]
		= { "!LWLockHeldByMe(entry->content_lock)",
			"cluster_bufmgr_pcm_own_snapshot(buf, &live)",
			"cluster_gcs_resource_x_target_context_observe_exact(",
			"if (allow_reprobe",
			"cluster_pcm_x_target_preuse_drift_retryable(",
			"cluster_bufmgr_pcm_x_writer_clear(entry)",
			"return false;",
			"entry->phase = PCM_X_WRITER_LEDGER_ACTIVE",
			"return true;" };
	static const char *const recycle_contract[]
		= { "cluster_gcs_resource_x_target_itl_recycle_begin_exact(",
			"entry->phase = PCM_X_WRITER_LEDGER_RECYCLING" };
	static const char *const recycle_relock_failure_contract[]
		= { "result = cluster_gcs_resource_x_target_itl_recycle_finish_exact(",
			"if (result != RESOURCE_X_APPLY_APPLIED)", "LWLockRelease(content_lock)",
			"cluster_bufmgr_itl_recycle_guard_cancel(buffer)", "return false;" };
	static const char *const direct_init_ledger_contract[]
		= { "cluster_pcm_lock_resource_x_gate_snapshot(&gate)",
			"current_path = cluster_resource_x_writer_path_snapshot(",
			"current_r4_generation != context->r4_record_generation",
			"granted.generation != context->buffer_ownership_generation",
			"granted.writer_activation_token != 0",
			"granted.resource_x_activation_generation != 0",
			"cluster_gcs_resource_x_target_context_observe_exact(context, resample_torn)",
			"entry->authority = *context",
			"entry->phase = PCM_X_WRITER_LEDGER_ACQUIRING" };
	static const char *const cleanup_forbidden[]
		= { "cluster_pcm_lock_release(", "cluster_pcm_lock_resource_x_release_x_exact(",
			"RESOURCE_X_WIRE_RELEASE_X" };
	char *source = read_bufmgr_source();
	const char *ledger;
	const char *ledger_end;
	size_t i;

	UT_ASSERT_NOT_NULL(source);
	if (source == NULL)
		return;
	UT_ASSERT_EQ(sizeof(ResourceXWriterUseContext), 72);
	UT_ASSERT_NOT_NULL(strstr(source, "ResourceXWriterUseContext authority"));
	UT_ASSERT_NOT_NULL(strstr(source, "CLUSTER_BUFMGR_ITL_RECYCLE_RETRY_REQUALIFY"));
	ledger = strstr(source, "typedef struct ClusterPcmXWriterLedgerEntry {");
	ledger_end = ledger != NULL ? strstr(ledger, "} ClusterPcmXWriterLedgerEntry;") : NULL;
	UT_ASSERT_NOT_NULL(ledger);
	UT_ASSERT_NOT_NULL(ledger_end);
	if (ledger != NULL && ledger_end != NULL) {
		const char *writer_path = strstr(ledger, "ResourceXWriterPath writer_path");

		UT_ASSERT(writer_path == NULL || writer_path >= ledger_end);
	}
	UT_ASSERT_NULL(strstr(source, "ResourceXWriterUseContext target"));
	UT_ASSERT_NULL(strstr(source, "RESOURCE_X_WRITER_SOURCE"));
	UT_ASSERT_NULL(strstr(source, "PcmXLocalWriterClaim"));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_x_writer_prepare_target(",
							   "\nstatic bool\ncluster_bufmgr_pcm_x_writer_activate(",
							   target_contract, lengthof(target_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_x_writer_activate(",
							   "\n/* Direct-init obtains its exact TARGET grant",
							   activation_contract, lengthof(activation_contract));
	UT_ASSERT_NOT_NULL(strstr(source, "cluster_pcm_direct_init_target_commit_validate("));
	UT_ASSERT_NOT_NULL(strstr(source, "cluster_bufmgr_pcm_x_writer_track_target_direct_init("));
	assert_ordered_in_function(source, "\ncluster_bufmgr_pcm_x_writer_track_target_direct_init(",
							   "\nstatic bool\ncluster_bufmgr_pcm_x_writer_activate(",
							   direct_init_ledger_contract, lengthof(direct_init_ledger_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_itl_recycle_guard_arm(",
							   "\nvoid\ncluster_bufmgr_itl_recycle_guard_unlock(", recycle_contract,
							   lengthof(recycle_contract));
	assert_ordered_in_function(source, "\ncluster_bufmgr_itl_recycle_guard_relock(",
							   "\nvoid\ncluster_bufmgr_itl_recycle_guard_cancel(",
							   recycle_relock_failure_contract,
							   lengthof(recycle_relock_failure_contract));
	for (i = 0; i < lengthof(cleanup_forbidden); i++)
		UT_ASSERT_NULL(strstr(source, cleanup_forbidden[i]));
	free(source);
}
static void
capture_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	acquire_source_fixture(buf, entry);
	pg_atomic_write_u32(&entry->flags, 0);
	capture_handoffs = capture_domain_checks = 0;
	capture_expected_standard_main = false;
	capture_throw = capture_domain_after_prepare = capture_peer_missing = false;
	capture_handoff_result = capture_domain_result = RESOURCE_X_APPLY_APPLIED;
	memset(&capture_work, 0, sizeof(capture_work));
	memset(&capture_block, 0, sizeof(capture_block));
	memset(&capture_admission, 0, sizeof(capture_admission));
	memset(&capture_gate, 0, sizeof(capture_gate));
	capture_work.request.logical_assertion.resource = buf->tag;
	capture_work.request.logical_assertion.requester_node = 2;
	capture_work.request.target_mode = PCM_STATE_X;
	capture_work.request.observed_mode = PCM_STATE_S;
	capture_work.request.resource_formation = 17;
	capture_work.request.master_session_incarnation = 31;
	capture_work.r4_record_generation = 77;
	capture_work.authenticated_connection_generation = 61;
	capture_work.attempt_generation = 3;
	capture_work.master_node = 0;
	capture_block.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	capture_block.has_acquire_decision = true;
	capture_block.body.acquire_decision.directory_mode = PCM_STATE_S;
	capture_block.common = capture_work.request;
	capture_admission.entered = true;
	capture_admission.record_generation = 77;
	capture_gate.formation = 17;
	transition_s_prepare = transition_copy_active = cluster_shared_config = true;
}

static ResourceXApplyResult
capture_consume(void)
{
	return gcs_block_resource_x_acquire_s_source_capture_owned(&capture_work, &capture_block,
															   &capture_admission, &capture_gate);
}

UT_TEST(test_full_a_s_forward_real_capture_hands_off_before_native_finish)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	RelFileLocator locator;
	uint32 state;

	capture_fixture(&buf, &entry);
	locator = BufTagGetRelFileLocator(&buf.tag);
	state = transition_lock_header(&buf);
	cluster_buffer_note_relation_locked(&buf, state, &locator, RELKIND_RELATION, HEAP_TABLE_AM_OID);
	UnlockBufHdr(&buf, state);
	capture_expected_standard_main = true;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(capture_domain_checks, 2);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_forward_real_capture_busy_has_no_native_handoff)
{
	for (int io = 0; io < 2; io++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		capture_fixture(&buf, &entry);
		if (io)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(capture_handoffs, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_full_a_s_forward_real_capture_refused_handoff_aborts_only_native)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_handoff_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_forward_real_capture_domain_change_aborts_before_handoff)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_domain_result = RESOURCE_X_APPLY_STALE;
	capture_domain_after_prepare = true;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(capture_handoffs, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_forward_real_capture_error_aborts_reversible_reservation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	capture_fixture(&buf, &entry);
	capture_throw = true;
	PG_TRY();
	{
		(void)capture_consume();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_forward_real_capture_preparation_error_has_own_unwind)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	capture_fixture(&buf, &entry);
	transition_wal_error = true;
	transition_page_wal.record_start = 0x120;
	PG_TRY();
	{
		(void)capture_consume();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(capture_handoffs, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_full_a_s_forward_real_capture_missing_domain_or_peer_never_mutates)
{
	for (int n = 0; n < 3; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		capture_fixture(&buf, &entry);
		if (n == 0)
			capture_domain_result = RESOURCE_X_APPLY_STALE;
		else if (n == 1)
			capture_peer_missing = true;
		else
			capture_admission.entered = false;
		UT_ASSERT(capture_consume() != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(capture_handoffs, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_full_a_s_forward_real_capture_io_error_cannot_be_busy_or_clear)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(capture_handoffs, 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	UT_ASSERT(source_finish_fuses > 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

/* The native tuple and real prepare/finish are product C. The shared pair
 * and peer admission remain explicit seams, not a complete acquisition. */
static void
compatible_source_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	acquire_source_fixture(buf, entry);
	acquire_source_mode = PCM_STATE_S;
	acquire_source_image.body.acquire_image.original_image.source_carrier_generation
		= acquire_source_prepared.generation;
}

UT_TEST(test_compatible_s_native_finish_releases_only_exact_temporary_fence)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done, expected;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	expected = acquire_source_prepared;
	expected.flags = 0;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&done, &expected));
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_SCUR);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_native_finish_exact_replay_is_idempotent)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done, replay;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &replay),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&done, &replay));
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_native_finish_cannot_release_successor_or_other_descriptor)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int n = 0; n < 3; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot done, zero = { 0 };
		compatible_source_fixture(&buf, &entry);
		if (n == 0)
			pg_atomic_fetch_add_u64(&entry.reservation_token, 1);
		else if (n == 1)
			pg_atomic_fetch_add_u64(&entry.generation, 1);
		else
			buf.tag.blockNum++;
		memset(&done, 0xa5, sizeof(done));
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
					 CLUSTER_PCM_OWN_STALE);
		UT_ASSERT(memcmp(&done, &zero, sizeof(done)) == 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_native_finish_preserves_io_error_and_invalid_shape)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int n = 0; n < 4; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot done;
		compatible_source_fixture(&buf, &entry);
		if (n == 0)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
		else if (n == 1)
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
		else if (n == 2)
			pg_atomic_fetch_and_u32(&buf.state, ~BM_VALID);
		else
			pg_atomic_write_u64(&entry.writer_activation_token, 1);
		UT_ASSERT(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done)
				  != CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		if (n == 0)
			UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_native_finish_io_busy_waits_without_releasing_fence)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_OK);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_real_gcs_finish_publishes_s_without_pi_or_generation_bump)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED;
	acquire_source_publish_result = RESOURCE_X_APPLY_DUPLICATE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_real_gcs_publication_refusal_keeps_owned_s_and_adopts_exactly)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	acquire_source_publish_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT(source_finish_fuses > 0);
	acquire_source_publish_result = RESOURCE_X_APPLY_APPLIED;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 2);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_real_capture_handoff_and_finish_preserve_current)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_work.request.target_mode = capture_block.common.target_mode = PCM_STATE_S;
	acquire_source_mode = PCM_STATE_S;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_capture_refusal_aborts_only_its_reversible_stage)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_work.request.target_mode = capture_block.common.target_mode = PCM_STATE_S;
	capture_handoff_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_completed_fence_replay_preserves_later_legal_hint_dirt)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_OK);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_source(&buf, &acquire_source_prepared, &done),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT((done.semantic_buf_state & BM_DIRTY) != 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_gcs_adopts_released_token_after_hint_without_recommit)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	compatible_source_fixture(&buf, &entry);
	acquire_source_publish_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	acquire_source_publish_result = RESOURCE_X_APPLY_APPLIED;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 2);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_compatible_s_gcs_io_busy_keeps_both_prepared_and_released_responsibility)
{
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int released = 0; released < 2; released++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		int fuses;
		compatible_source_fixture(&buf, &entry);
		if (released) {
			acquire_source_publish_result = RESOURCE_X_APPLY_STALE;
			UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
			acquire_source_publish_result = RESOURCE_X_APPLY_APPLIED;
		}
		fuses = source_finish_fuses;
		pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(source_finish_fuses, fuses);
		UT_ASSERT_EQ(acquire_source_publishes, released ? 1 : 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), released ? 0 : PCM_OWN_FLAG_REVOKING);
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS | BM_IO_ERROR);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	}
	ClusterPcmOwnArray = saved;
}


static void
s_holder_native_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	acquire_source_fixture(buf, entry);
	acquire_source_holder = true;
	memset(&acquire_source_image, 0, sizeof(acquire_source_image));
	acquire_source_image.kind = RESOURCE_X_WIRE_BLOCKED_TO_N;
	acquire_source_image.has_acquire_decision = true;
}

UT_TEST(test_non_source_s_holder_uses_actual_native_finish_without_image_lsn)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	s_holder_native_fixture(&buf, &entry);
	PageSetLSNPreserveOrigin((Page)transition_page.data, UINT64_C(0x76540));
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(acquire_source_handoffs, 1);
	UT_ASSERT_EQ(acquire_source_carrier.flags, 0);
	UT_ASSERT_EQ(acquire_source_carrier.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(acquire_source_carrier.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(acquire_source_carrier.reservation_token,
				 acquire_source_prepared.reservation_token);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(acquire_source_carrier.generation, acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(PageGetLSN((Page)transition_page.data), UINT64_C(0x76540));
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(acquire_source_handoffs, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(PageGetLSN((Page)transition_page.data), UINT64_C(0x76540));
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_non_source_s_holder_busy_waits_real_content_and_io_events)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int io = 0; io < 2; io++) {
		s_holder_native_fixture(&buf, &entry);
		if (io)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
		transition_content_busy = false;
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(acquire_source_publishes, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
	}
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_non_source_s_holder_flushes_hint_dirt_before_native_n)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	s_holder_native_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(
		pg_atomic_read_u32(&buf.state) & (BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_non_source_s_holder_replay_adopts_native_but_never_clears_io_error)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	s_holder_native_fixture(&buf, &entry);
	acquire_source_publish_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	acquire_source_publish_result = RESOURCE_X_APPLY_APPLIED;
	source_finish_fuses = 0;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	s_holder_native_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}


UT_TEST(test_non_source_s_holder_real_capture_hands_off_exact_native_before_finish)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_block.body.acquire_decision.source_node = 1;
	capture_block.body.acquire_decision.required_holders_bitmap = 1;
	capture_block.common.observed_mode = capture_work.request.observed_mode = PCM_STATE_N;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_non_source_s_holder_real_capture_refusal_aborts_only_reversible_native)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	capture_fixture(&buf, &entry);
	capture_block.body.acquire_decision.source_node = 1;
	capture_block.body.acquire_decision.required_holders_bitmap = 1;
	capture_handoff_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_non_source_s_holder_native_finish_does_not_accept_x_or_aux_mode)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done;
	ClusterPcmOwnFinishRefusal refusal;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	for (int aux = 0; aux < 2; aux++) {
		s_holder_native_fixture(&buf, &entry);
		if (aux) {
			acquire_source_prepared.tag.forkNum = FSM_FORKNUM;
			buf.tag.forkNum = FSM_FORKNUM;
		} else
			acquire_source_prepared.pcm_state = PCM_STATE_X;
		memset(&done, 0xff, sizeof(done));
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_s_holder_revoke(&buf, &acquire_source_prepared,
																   &done, &refusal),
					 CLUSTER_PCM_OWN_INVALID);
		UT_ASSERT_EQ(done.generation, 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
		UT_ASSERT_EQ(transition_pin_count, 0);
	}
	ClusterPcmOwnArray = saved;
}


UT_TEST(test_s_holder_captured_lsn_is_bound_before_setjmp_under_content_x)
{
	char *source = read_bufmgr_source();
	const char *body = strstr(source, "\ncluster_bufmgr_pcm_own_finish_revoke_retain_internal(");
	const char *content = body ? strstr(body, "content_locked = true;") : NULL;
	const char *capture
		= body ? strstr(body, "expected_lsn = PageGetLSN((Page)BufHdrGetBlock(buf));") : NULL;
	const char *begin_try = body ? strstr(body, "PG_TRY();") : NULL;
	UT_ASSERT(content != NULL && capture != NULL && begin_try != NULL);
	if (content != NULL && capture != NULL && begin_try != NULL)
		UT_ASSERT(content < capture && capture < begin_try);
	free(source);
}

UT_TEST(test_non_source_s_holder_owned_write_error_retries_same_native_lsn)
{
	static BufferDesc buf;
	static ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	s_holder_native_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	PageSetLSNPreserveOrigin((Page)transition_page.data, UINT64_C(0x76540));
	cluster_shared_config = true;
	transition_capabilities = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
	transition_real_flush = transition_flush_error = true;
	transition_error_code = ERRCODE_IO_ERROR;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(acquire_source_publishes + source_finish_fuses, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_owned_io, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf.state) & (BM_IO_ERROR | BM_IO_IN_PROGRESS), 0);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	transition_flush_error = false;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_owned_io + transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

/* Actual native/GCS X source. Shared pair and peer admission remain seams. */
static void
xs_capture_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	capture_fixture(buf, entry);
	buf->pcm_state = PCM_STATE_X;
	buf->buffer_type = BUF_TYPE_XCUR;
	capture_work.request.target_mode = capture_block.common.target_mode = PCM_STATE_S;
	capture_block.body.acquire_decision.directory_mode = PCM_STATE_X;
	acquire_source_mode = PCM_STATE_S;
	transition_s_prepare = false;
	transition_downgrade_active = true;
}
UT_TEST(test_x_to_s_real_capture_and_finish_are_exact_once)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_real_capture_busy_keeps_same_forward)
{
	for (int n = 0; n < 2; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		xs_capture_fixture(&buf, &entry);
		if (n)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(capture_handoffs, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(transition_pin_count, 0);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}
UT_TEST(test_x_to_s_real_declined_pair_aborts_only_prepare)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	capture_handoff_result = RESOURCE_X_APPLY_STALE;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_real_changed_image_retains_fence_without_downgrade)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	acquire_source_image.body.acquire_image.original_image.page_bytes[BLCKSZ - 1]++;
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_x_to_s_real_pi_first_is_owned_before_capture_and_commit)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	transition_page_wal.record_start = 0x12300;
	transition_page_wal.record_end = 0x12400;
	transition_first_binding = transition_page_wal;
	transition_first_binding.record_start = 0x11000;
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(transition_pi_records, 1);
	UT_ASSERT(transition_pi_first_present);
	UT_ASSERT_EQ(transition_first_handovers, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(transition_pi_first.record_start, 0x11000);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
	UT_ASSERT(transition_pi_first_present);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_first_without_latest_wal_cannot_disappear)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
	transition_first_binding.record_start = 0x11000;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(capture_handoffs, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(transition_first_state, CLUSTER_PAGE_WAL_FIRST_PRESENT);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_finish_waits_actual_content_and_io_event)
{
	for (int n = 0; n < 2; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		xs_capture_fixture(&buf, &entry);
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
		if (n)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		transition_content_busy = false;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(transition_pin_count, 0);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}
UT_TEST(test_x_to_s_actual_data_error_cleans_only_owned_io_and_pin)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	xs_capture_fixture(&buf, &entry);
	pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
	transition_real_flush = transition_flush_error = true;
	transition_x_error_holdoff = true;
	transition_x_interrupt_holds = 0;
	PG_TRY();
	{
		(void)capture_consume();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(capture_handoffs, 0);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(transition_owned_io, 0);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_IO_ERROR) != 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(transition_x_interrupt_holds, 0);
	transition_x_error_holdoff = false;
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_wal_or_pi_error_keeps_original_x_and_unwinds_prepare)
{
	for (int n = 0; n < 2; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		volatile bool caught = false;
		xs_capture_fixture(&buf, &entry);
		transition_page_wal.record_start = 0x12300;
		transition_wal_error = n == 0;
		transition_pi_record_error = n == 1;
		PG_TRY();
		{
			(void)capture_consume();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(capture_handoffs, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT(!transition_content_held && !transition_mapping_held);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_x_to_s_committed_scur_io_busy_keeps_original_publication)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xs_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_bufmgr_pcm_own_finish_x_source(
			&buf, &acquire_source_prepared,
			(const char *)acquire_source_image.body.acquire_image.original_image.page_bytes, &done),
		CLUSTER_PCM_OWN_OK);
	pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS | BM_DIRTY | BM_JUST_DIRTIED);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(source_finish_fuses, 0);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT((pg_atomic_read_u32(&buf.state) & BM_DIRTY) != 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}
UT_TEST(test_x_to_s_capture_error_after_prepare_preserves_x_and_no_pin)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	volatile bool caught = false;
	xs_capture_fixture(&buf, &entry);
	capture_throw = true;
	PG_TRY();
	{
		(void)capture_consume();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT(!transition_content_held && !transition_mapping_held);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}


/* Run the same actual X capture and native retain for a target-X service.
 * Only entry/pair ownership and authenticated peer/domain samples are seams. */
static void
xx_capture_fixture(BufferDesc *buf, ClusterPcmOwnEntry *entry)
{
	xs_capture_fixture(buf, entry);
	capture_work.request.target_mode = capture_block.common.target_mode = PCM_STATE_X;
	acquire_source_mode = PCM_STATE_X;
}

UT_TEST(test_x_current_real_capture_finishes_n_pi_once)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xx_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(capture_handoffs, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_x_current_capture_busy_resumes_original_forward_without_handoff)
{
	for (int n = 0; n < 2; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		xx_capture_fixture(&buf, &entry);
		if (n)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(capture_handoffs, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		transition_content_busy = false;
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(capture_handoffs, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_x_current_retained_finish_busy_waits_actual_content_or_io)
{
	for (int n = 0; n < 2; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		xx_capture_fixture(&buf, &entry);
		UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
		if (n)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(source_finish_fuses + acquire_source_publishes, 0);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		transition_content_busy = false;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(transition_pin_count, 0);
		cluster_shared_config = false;
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_x_current_native_commit_before_publication_is_adopted_not_repeated)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot done;
	ClusterPcmOwnFinishRefusal refusal;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xx_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_bufmgr_pcm_own_finish_revoke_retain(
			&buf, &acquire_source_prepared,
			PageGetLSN((Page)acquire_source_image.body.acquire_image.original_image.page_bytes),
			&done, &refusal, NULL),
		CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), acquire_source_prepared.generation + 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_x_current_changed_protected_lsn_keeps_exact_fence_fail_closed)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xx_capture_fixture(&buf, &entry);
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	PageSetLSNPreserveOrigin((Page)transition_page.data, UINT64_C(0x77540));
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_x_current_pi_first_precedes_capture_and_survives_n_commit)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	xx_capture_fixture(&buf, &entry);
	transition_page_wal.record_start = 0x12300;
	transition_page_wal.record_end = 0x12400;
	transition_first_binding = transition_page_wal;
	transition_first_binding.record_start = 0x11000;
	transition_first_state = CLUSTER_PAGE_WAL_FIRST_PRESENT;
	UT_ASSERT_EQ(capture_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(transition_pi_records, 1);
	UT_ASSERT(transition_pi_first_present);
	UT_ASSERT_EQ(transition_first_handovers, 1);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT(transition_pi_first_present);
	UT_ASSERT_EQ(transition_pi_first.record_start, 0x11000);
	UT_ASSERT_EQ(transition_pin_count, 0);
	cluster_shared_config = false;
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_pi_native_handoff_preserves_bytes_wal_and_native_generation)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot pending, quiet, again;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	PGAlignedBlock bytes;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
					 &buf, &acquire_source_prepared, UINT64_C(0x12340), &pending, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	memcpy(bytes.data, transition_page.data, BLCKSZ);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &quiet),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(quiet.generation, pending.generation);
	UT_ASSERT_EQ(quiet.flags, 0);
	UT_ASSERT_EQ(quiet.reservation_token, pending.reservation_token);
	UT_ASSERT_EQ(buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT(memcmp(&bytes, &transition_page, sizeof(bytes)) == 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &again),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&quiet, &again));
	UT_ASSERT_EQ(transition_pin_count, 0);
	UT_ASSERT(!transition_mapping_held && !transition_content_held);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_pi_native_handoff_busy_and_error_keep_fence_and_release_pin)
{
	for (int n = 0; n < 3; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot pending, output, before;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		volatile bool caught = false;
		acquire_source_fixture(&buf, &entry);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
						 &buf, &acquire_source_prepared, UINT64_C(0x12340), &pending, NULL, NULL),
					 CLUSTER_PCM_OWN_OK);
		memset(&output, 0x5d, sizeof(output));
		before = output;
		if (n == 0)
			transition_content_busy = true;
		if (n == 1)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		if (n == 2)
			read_unpin_lock_error = true;
		PG_TRY();
		{
			UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &output),
						 CLUSTER_PCM_OWN_BUSY);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, n == 2);
		UT_ASSERT(memcmp(&before, &output, sizeof(before)) == 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(transition_pin_count, 0);
		UT_ASSERT(!transition_mapping_held && !transition_content_held);
		transition_content_busy = false;
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &output),
					 CLUSTER_PCM_OWN_OK);
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_pi_native_handoff_never_releases_successor_or_damaged_descriptor)
{
	for (int n = 0; n < 7; n++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot pending, output, before;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		acquire_source_fixture(&buf, &entry);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
						 &buf, &acquire_source_prepared, UINT64_C(0x12340), &pending, NULL, NULL),
					 CLUSTER_PCM_OWN_OK);
		memset(&output, 0x31, sizeof(output));
		before = output;
		switch (n) {
		case 0:
			pg_atomic_fetch_add_u64(&entry.generation, 1);
			break;
		case 1:
			pg_atomic_fetch_add_u64(&entry.reservation_token, 1);
			break;
		case 2:
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_ERROR);
			break;
		case 3:
			pg_atomic_fetch_or_u32(&buf.state, BM_DIRTY);
			break;
		case 4:
			buf.tag.blockNum++;
			break;
		case 5:
			pg_atomic_write_u64(&entry.writer_activation_token, 29);
			break;
		case 6:
			pg_atomic_write_u64(&entry.resource_x_activation_generation, 29);
			break;
		}
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &output),
					 CLUSTER_PCM_OWN_STALE);
		UT_ASSERT(memcmp(&before, &output, sizeof(before)) == 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(transition_pin_count, 0);
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_published_pi_handoff_resumes_without_native_recommit)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot pending, quiet;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
					 &buf, &acquire_source_prepared, UINT64_C(0x12340), &pending, NULL, NULL),
				 CLUSTER_PCM_OWN_OK);
	acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED;
	acquire_source_carrier = pending;
	/* Interruption after native release but before shared receipt publication. */
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &quiet),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(acquire_source_handoffs, 1);
	UT_ASSERT_EQ(acquire_source_publishes, 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pending.generation);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_quiet_original_handoff_ignores_later_descriptor_reuse)
{
	BufferDesc buf;
	ClusterPcmOwnEntry entry;
	ClusterPcmOwnSnapshot before, after;
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	acquire_source_fixture(&buf, &entry);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
	/* The shared owner still holds A; the descriptor now belongs to B. */
	pg_atomic_fetch_add_u64(&entry.generation, 7);
	pg_atomic_fetch_add_u64(&entry.reservation_token, 8);
	pg_atomic_write_u32(&entry.flags, PCM_OWN_FLAG_GRANT_PENDING);
	buf.pcm_state = PCM_STATE_X;
	buf.buffer_type = BUF_TYPE_XCUR;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &before), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&buf, &after), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&before, &after));
	UT_ASSERT_EQ(acquire_source_handoffs, 1);
	UT_ASSERT_EQ(acquire_source_publishes, 1);
	UT_ASSERT_EQ(transition_pin_count, 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_published_pi_handoff_busy_waits_without_republishing_or_new_request)
{
	for (int io = 0; io < 2; io++) {
		BufferDesc buf;
		ClusterPcmOwnEntry entry;
		ClusterPcmOwnSnapshot pending;
		ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
		acquire_source_fixture(&buf, &entry);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(
						 &buf, &acquire_source_prepared, UINT64_C(0x12340), &pending, NULL, NULL),
					 CLUSTER_PCM_OWN_OK);
		acquire_source_pair_state = RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED;
		acquire_source_carrier = pending;
		if (io)
			pg_atomic_fetch_or_u32(&buf.state, BM_IO_IN_PROGRESS);
		else
			transition_content_busy = true;
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(source_finish_fuses, 0);
		UT_ASSERT_EQ(acquire_source_handoffs, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(acquire_source_publishes, 0);
		UT_ASSERT_EQ(transition_pin_count, 0);
		transition_content_busy = false;
		pg_atomic_fetch_and_u32(&buf.state, ~BM_IO_IN_PROGRESS);
		UT_ASSERT_EQ(acquire_source_consume(), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), pending.generation);
		UT_ASSERT_EQ(acquire_source_handoffs, 1);
		UT_ASSERT_EQ(transition_pin_count, 0);
		ClusterPcmOwnArray = saved;
	}
}

UT_TEST(test_native_relation_layout_stays_with_the_prepared_buffer)
{
	BufferDesc buf = { 0 };
	ClusterPcmOwnSnapshot prepared = { 0 };
	RelFileLocator locator = { 1663, 10, 17000 };
	ClusterPcmOwnEntry entry = { 0 };
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	uint32 state = BM_LOCKED | BM_TAG_VALID | BM_VALID;

	ClusterPcmOwnArray = &entry;
	pg_atomic_init_u64(&entry.generation, 11);
	buf.buffer_type = BUF_TYPE_CURRENT;
	InitBufferTag(&buf.tag, &locator, MAIN_FORKNUM, 2);
	prepared.tag = buf.tag;
	prepared.generation = 11;
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state, &prepared));
	cluster_buffer_note_relation_locked(&buf, state, &locator, RELKIND_INDEX, BTREE_AM_OID);
	UT_ASSERT(cluster_buffer_standard_main_locked(&buf, state, &prepared));
	prepared.generation++;
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state, &prepared));
	prepared.generation--;
	prepared.tag.blockNum++;
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state, &prepared));
	prepared.tag = buf.tag;
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state & ~BM_VALID, &prepared));
	cluster_buffer_note_relation_locked(&buf, state, &locator, RELKIND_INDEX, HASH_AM_OID);
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state, &prepared));
	locator.relNumber++;
	cluster_buffer_note_relation_locked(&buf, state, &locator, RELKIND_RELATION, HEAP_TABLE_AM_OID);
	UT_ASSERT(!cluster_buffer_standard_main_locked(&buf, state, &prepared));
	UT_ASSERT(cluster_relation_standard_main(RELKIND_RELATION, HEAP_TABLE_AM_OID));
	UT_ASSERT(cluster_relation_standard_main(RELKIND_SEQUENCE, InvalidOid));
	UT_ASSERT(!cluster_relation_standard_main(RELKIND_RELATION, InvalidOid));
	ClusterPcmOwnArray = saved;
}

int
main(void)
{
	UT_PLAN(249);
	UT_RUN(native_gp_refund_wakes_on_publication);
	UT_RUN(test_space_s_source_distinguishes_empty_and_partial_wal);
	UT_RUN(test_native_relation_layout_stays_with_the_prepared_buffer);
	UT_RUN(test_native_flush_refuses_cr_before_starting_io);
	UT_RUN(test_shared_leave_releases_dirty_and_clean_x_through_exact_owner);
	UT_RUN(test_shared_leave_write_and_sync_error_keep_x_and_mapping);
	UT_RUN(test_shared_leave_waits_for_pin_and_revoke_without_skipping_x);
	UT_RUN(test_shared_leave_closed_target_keeps_x_before_mapping_removal);
	UT_RUN(test_shared_scache_local_master_and_remote_holder_prepare);
	UT_RUN(test_shared_downgrade_records_original_wal_before_notification);
	UT_RUN(test_r_a22_downgrade_hands_first_record_to_local_pi_first);
	UT_RUN(test_r_a22_real_flush_clears_first_record_after_its_write);
	UT_RUN(test_shared_downgrade_pi_failure_keeps_x_and_releases_original_revoke);
	UT_RUN(test_pending_read_settlement_preserves_s_mapping_until_eviction_can_release_it);
	UT_RUN(test_shared_non_target_x_eviction_keeps_mapping_and_ownership);
	UT_RUN(test_shared_invalidate_rejects_mismatched_x_mode);
	UT_RUN(test_shared_old_invalidate_preserves_x_installed_after_its_pin);
	UT_RUN(test_gcs_invalidate_flushes_data_before_retry_then_discards);
	UT_RUN(test_gcs_invalidate_busy_or_skipped_flush_keeps_obligation);
	UT_RUN(test_gcs_invalidate_flush_error_keeps_data_and_releases_pin);
	UT_RUN(test_gcs_drop_data_error_aborts_only_own_io_before_unpin);
	UT_RUN(test_gcs_copy_wait_error_never_aborts_foreign_io);
	UT_RUN(test_gcs_drop_final_gate_preserves_new_dirty_and_pi);
	UT_RUN(test_gcs_drop_mapping_gap_and_no_wire_keep_dirty);
	UT_RUN(test_gcs_legacy_drop_profile_unchanged);
	UT_RUN(test_aux_creation_disposition_uses_real_beb_and_excludes_retained_context);
	UT_RUN(test_real_barrier_refusal_ignores_another_callers_pending);
	UT_RUN(test_real_barrier_refusal_abort_then_successor_is_not_own_residue);
	UT_RUN(test_real_barrier_refusal_rejects_own_lock_and_ledger);
	UT_RUN(test_real_barrier_refusal_preserves_identity_failures);
	UT_RUN(test_real_preassert_discards_completed_conversion_observation);
	UT_RUN(test_real_preassert_requalifies_late_unowned_auxiliary_retag);
	UT_RUN(test_real_preassert_requalifies_late_unowned_auxiliary_readiness);
	UT_RUN(test_real_capture_domain_preserves_owned_and_stable_refusals);
	UT_RUN(test_real_pending_recapture_keeps_original_observation);
	UT_RUN(test_real_pending_observation_rechecks_successor_and_preserves_refusals);
	UT_RUN(test_preassert_resample_is_not_an_identity_or_deadline_exception);
	UT_RUN(test_real_preassert_rechecks_changed_image_and_preserves_failures);
	UT_RUN(test_pcm_own_snapshot_equality_is_whole_object_exact);
	UT_RUN(test_bufmgr_snapshot_matches_rejects_writer_token_only_drift);
	UT_RUN(test_bufmgr_snapshot_captures_image_type);
	UT_RUN(test_bufmgr_snapshot_captures_each_semantic_buffer_bit);
	UT_RUN(test_bufmgr_owned_fence_survives_flush_but_observation_resamples);
	UT_RUN(test_bufmgr_fence_rejects_every_non_image_byte_drift);
	UT_RUN(test_bufmgr_snapshot_ignores_refcount_usage_and_pin_waiter);
	UT_RUN(test_snapshot_post_state_uses_unpublished_locked_state);
	UT_RUN(test_actual_delivery_arm_preserves_foreground_io_initializer);
	UT_RUN(test_ordinary_dispatch_binds_unformatted_vm_before_direct_init);
	UT_RUN(test_actual_delivery_arm_keeps_valid_target_and_existing_hold_guards);
	UT_RUN(test_actual_delivery_arm_rejects_unproved_initializer_without_mutation);
	UT_RUN(test_delivery_dispatch_waits_for_ordinary_read_image_owner);
	UT_RUN(test_assert_dispatch_reclaims_only_abandoned_read_image);
	UT_RUN(test_abandoned_read_image_adapter_preserves_all_refusal_boundaries);
	UT_RUN(test_abandoned_read_image_cleanup_balances_exception_and_does_not_grant);
	UT_RUN(test_native_last_pin_retires_only_quiescent_read_image);
	UT_RUN(test_last_pin_lock_error_preserves_original_pin_owner);
	UT_RUN(test_delivery_dispatch_preserves_ordinary_read_abort_then_arms);
	UT_RUN(test_real_known_new_sidecar_rejects_installed_remote_image);
	UT_RUN(test_real_remote_image_t2_t3_use_image_proof_not_page_is_new);
	UT_RUN(test_installed_claim_shape_is_exact_and_not_a_new_base);
	UT_RUN(test_real_source_copy_then_finish_preserves_owned_fence);
	UT_RUN(test_real_finish_flush_uses_current_image_and_rejects_failures);
	UT_RUN(test_s08_data_eio_retries_exact_source_without_publishing_or_losing_first);
	UT_RUN(test_s08_finish_retries_background_output_error_before_retiring_source);
	UT_RUN(test_s08_data_retry_never_absorbs_unproved_or_stale_failure);
	UT_RUN(test_s08_finish_retry_keeps_exact_foreign_wal_flush_evidence);
	UT_RUN(test_unbound_fsm_output_retries_after_eio_and_writes_bytes);
	UT_RUN(test_output_io_rechecks_hint_dirtied_current_reservation);
	UT_RUN(test_clean_pi_skips_output_io);
	UT_RUN(test_unbound_output_retry_keeps_native_and_pi_boundaries);
	UT_RUN(test_real_finish_failed_flush_rethrows_without_losing_fence);
	UT_RUN(test_real_target_prepare_traces_original_refusals_after_unlock);
	UT_RUN(test_real_source_finish_busy_is_owned_wait_not_global_failure);
	UT_RUN(test_source_finish_trace_error_after_handoff_or_release);
	UT_RUN(test_retained_drain_trace_error_after_abort_and_yield);
	UT_RUN(test_retained_content_busy_allows_another_resource_drain);
	UT_RUN(test_real_main_revoke_drain_preserves_passive_pins);
	UT_RUN(test_real_main_revoke_finish_retains_passive_pins);
	UT_RUN(test_real_source_pin_is_continuous_across_busy_and_owner_adoption);
	UT_RUN(test_real_source_tick_observation_gap_keeps_same_pin_until_completion);
	UT_RUN(test_real_selected_s_finish_wait_keeps_hard_refusals);
	UT_RUN(test_real_aux_selected_s_waits_for_preexisting_pins_without_own_pin);
	UT_RUN(test_real_source_finish_publishes_only_after_busy_clears_and_preserves_flush_error);
	UT_RUN(test_real_source_copy_returns_post_replacement_image_type);
	UT_RUN(test_snapshot_classifiers_use_the_captured_physical_inputs);
	UT_RUN(test_shmem_initializes_complete_entry);
	UT_RUN(test_delivery_hold_blocks_idle_target_retag_after_caller_exit);
	UT_RUN(test_native_reservation_owner_wakes_exact_unlocked_slot);
	UT_RUN(test_delivery_hold_exact_t2_preserves_residency_until_real_t3);
	UT_RUN(test_delivery_hold_prevents_failed_direct_init_owner_from_aborting_delivery);
	UT_RUN(test_delivery_hold_rejects_unrelated_s_or_x_reservation);
	UT_RUN(test_real_delivery_residency_owns_exact_heap_vm_fsm_descriptor);
	UT_RUN(test_resource_x_activation_binding_is_exact_and_legacy_closed);
	UT_RUN(test_resource_x_reconfig_neutralize_is_generation_exact_and_nonblocking);
	UT_RUN(test_writer_activation_fence_blocks_revoke_until_exact_clear);
	UT_RUN(test_begin_abort_is_exact_and_monotonic);
	UT_RUN(test_invalid_live_flag_shapes_are_corrupt_not_busy);
	UT_RUN(test_remote_s_holder_pending_grant_is_retryable_busy);
	UT_RUN(test_real_remote_s_candidate_waits_for_exact_local_reservation);
	UT_RUN(test_real_remote_s_candidate_preserves_corruption_and_observation_guards);
	UT_RUN(test_remote_s_holder_stable_n_replay_requires_exact_idle_tuple);
	UT_RUN(test_grant_commit_is_exact_and_bumps_once);
	UT_RUN(test_s_revoke_handoff_reuses_exact_token_and_bumps_once);
	UT_RUN(test_revoke_handoff_kinds_cover_n_s_x_with_one_lifecycle);
	UT_RUN(test_s_new_fresh_token_finish_shape_stays_invalid);
	UT_RUN(test_parallel_s_cover_is_rechecked_before_new_reservation);
	UT_RUN(test_share_cover_reverify_accepts_stable_successor_grant);
	UT_RUN(test_retained_release_retag_respects_pin_contract);
	UT_RUN(test_passive_retained_pi_is_an_n_assertion_candidate_only);
	UT_RUN(test_retained_release_and_finish_never_cover_invalid_bytes);
	UT_RUN(test_legacy_byte_proof_republishes_kept_pi_mirror);
	UT_RUN(test_revoke_commit_is_exact_and_classifies_live_races);
	UT_RUN(test_revoke_retain_commit_keeps_exact_token_until_release);
	UT_RUN(test_revoke_commit_exhaustion_is_side_effect_free);
	UT_RUN(test_token_and_generation_never_wrap);
	UT_RUN(test_ordinary_generation_bump_rejects_live_reservation);
	UT_RUN(test_eviction_rejects_live_reservation_and_exhaustion);
	UT_RUN(test_target_eviction_bufferdesc_lifecycle_is_reversible_before_local_commit);
	UT_RUN(test_bufmgr_d5a_commitlocked_uses_locked_commit_and_saved_tag_release);
	UT_RUN(test_bufmgr_abort_cleanup_is_never_silent);
	UT_RUN(test_bufmgr_legacy_rollback_is_isolated_from_ordinary_acquisition);
	UT_RUN(test_bufmgr_s_base_rollback_normalizes_to_n_under_header_authority);
	UT_RUN(test_bufmgr_generation_bump_failure_is_classified_under_header_lock);
	UT_RUN(test_read_image_lifecycle_is_exact_monotonic_and_header_atomic);
	UT_RUN(test_share_current_publication_has_no_clean_n_observation_gap);
	UT_RUN(test_read_image_normal_unlock_clears_exactly_before_content_release);
	UT_RUN(test_read_image_abandoned_reclaim_wait_is_content_x_and_successor_exact);
	UT_RUN(test_pending_x_denied_retry_drops_removed_queue_gap);
	UT_RUN(test_resource_x_s_barrier_aborts_one_racing_reservation_then_parks);
	UT_RUN(test_bufmgr_finish_rejects_invalid_state_and_initializes_acquire_result);
	UT_RUN(test_bufmgr_finish_and_abort_gate_on_exact_base_state);
	UT_RUN(test_d5a_release_error_keeps_descriptor_out_of_freelist);
	UT_RUN(test_resource_x_target_cached_x_eviction_uses_native_exact_release);
	UT_RUN(test_resource_x_target_clock_sweep_eviction_uses_native_exact_release);
	UT_RUN(test_queue_begin_requires_normalized_n_snapshot);
	UT_RUN(test_queue_contract_exposes_prepare_only_begin_api);
	UT_RUN(test_queue_contract_exposes_opaque_retained_revoke_api);
	UT_RUN(test_queue_n_source_refresh_is_exact_and_publishes_only_complete_image);
	UT_RUN(test_queue_s_source_dirty_flush_makes_progress_and_reports_exact_refusal);
	UT_RUN(test_revoke_finish_mode_retains_vm_and_main_and_rejects_pinned_fsm);
	UT_RUN(test_aux_passive_pin_admission_closes_on_exact_revoking_fence);
	UT_RUN(test_pcm_tracking_excludes_only_fsm_for_user_and_shared_catalog_relations);
	UT_RUN(test_pcm_tracking_uses_one_tag_gate_for_acquire_direct_init_and_eviction);
	UT_RUN(test_queue_revoke_retains_main_but_drops_unpinned_vm_fsm);
	UT_RUN(test_retained_image_release_and_writeback_gates_are_exact);
	UT_RUN(test_retained_drain_retags_invalid_only_after_exact_token_release);
	UT_RUN(test_source_settlement_releases_fence_without_discarding_pi);
	UT_RUN(test_source_settlement_post_release_n_pi_remains_exactly_observable);
	UT_RUN(test_queue_s_release_finish_is_header_exact_and_returns_fresh_n);
	UT_RUN(test_resource_x_remote_s_finish_requires_content_and_exact_revoke);
	UT_RUN(test_r11_lockbuffer_writer_selector_is_single_ingress_choice_and_exclusive);
	UT_RUN(test_queue_holder_snapshot_by_tag_is_mapping_and_header_exact);
	UT_RUN(test_queue_passive_pinned_s_release_serializes_bytes_and_ownership);
	UT_RUN(test_current_image_shape_accepts_monotone_xcur_after_x_to_s_yield);
	UT_RUN(test_conditional_lock_preserves_native_off_and_enforces_tracked_x);
	UT_RUN(test_resource_x_ordinary_mutation_gate_dominates_dirty_hint_and_flush);
	UT_RUN(test_preexisting_content_holder_can_finish_before_pre_retention_drain);
	UT_RUN(test_resource_x_t2_t3_buffer_owner_is_generation_exact_and_ordered);
	UT_RUN(test_queue_installed_image_publication_is_exact_and_content_locked);
	UT_RUN(test_queue_self_source_handoff_is_single_lifecycle_and_readonly_drain);
	UT_RUN(test_queue_passive_n_mirror_is_never_gcs_ship_authority);
	UT_RUN(test_gcs_ship_copy_reports_exact_nonblocking_refusal_stage);
	UT_RUN(test_pcm_x_retain_flush_error_injection_is_exact_and_pre_write);
	UT_RUN(test_resource_x_preuse_drift_reprobes_only_current_valid_tuple);
	UT_RUN(test_resource_x_target_writer_context_is_post_t3_and_local_cleanup_only);
	UT_RUN(test_real_gcs_wal_recheck_yields_without_exporting_an_image);
	UT_RUN(test_r_a22_copy_samples_first_record_with_its_image);
	UT_RUN(test_s08_copy_writes_or_carries_the_first_record);
	UT_RUN(test_s08_qualified_dirty_copy_keeps_first_and_checkpoint_obligation);
	UT_RUN(test_s08_qualified_vm_copy_cannot_drop_dirty_source);
	UT_RUN(test_s08_pinned_dirty_vm_retains_mapping_through_writeback_or_wal_handoff);
	UT_RUN(test_s08_finish_uses_pending_first_before_releasing_dirty_source);
	UT_RUN(test_s08_finish_rejects_stale_retention_and_keeps_error_ownership);
	UT_RUN(test_s08_source_consumer_moves_pin_only_after_pending_wal_finish);
	UT_RUN(test_s08_received_current_carries_dirty_responsibility_without_own_first);
	UT_RUN(test_s08_unqualified_copy_keeps_the_data_guard);
	UT_RUN(test_s08_first_drift_refuses_before_copy_or_data_write);
	UT_RUN(test_s08_qualified_copy_refusal_keeps_obligation_and_releases_locks);
	UT_RUN(test_real_gcs_exact_source_recheck_and_error_cleanup);
	UT_RUN(test_real_s_source_owns_wal_certification_cleanup);
	UT_RUN(test_real_gcs_wal_recheck_preserves_invalid_image_and_io_refusals);
	UT_RUN(test_real_eviction_pending_excludes_clock_sweep_and_keeps_one_owner);
	UT_RUN(test_real_n_predecessor_does_not_fence_a_lost_physical_observation);
	UT_RUN(test_real_n_predecessor_classifies_one_physical_image_without_mutation);
	UT_RUN(test_real_n_predecessor_clears_output_for_every_changed_snapshot_byte);
	UT_RUN(test_revoking_pi_waits_before_pair_publication);
	UT_RUN(test_real_n_predecessor_consumer_keeps_stable_image_contradictions_closed);
	UT_RUN(test_full_a_s_source_uses_real_native_finish_before_exact_publish);
	UT_RUN(test_full_a_s_source_real_busy_keeps_same_native_reservation);
	UT_RUN(test_full_a_s_source_rejects_stale_native_token_and_generation);
	UT_RUN(test_full_a_s_source_adopts_exact_commit_without_second_generation_bump);
	UT_RUN(test_full_a_s_source_published_replay_never_recommits_native);
	UT_RUN(test_full_a_s_source_publish_refusal_preserves_irreversible_n_pi);
	UT_RUN(test_full_a_s_source_does_not_use_retain_contract_for_aux_drop);
	UT_RUN(test_full_a_s_source_io_error_is_not_a_reversible_busy);
	UT_RUN(test_full_a_s_source_flush_error_unwinds_pin_without_aborting_source);
	UT_RUN(test_full_a_s_source_missing_or_changed_shared_owner_never_finishes_native);
	UT_RUN(test_full_a_s_forward_real_capture_hands_off_before_native_finish);
	UT_RUN(test_full_a_s_forward_real_capture_busy_has_no_native_handoff);
	UT_RUN(test_full_a_s_forward_real_capture_refused_handoff_aborts_only_native);
	UT_RUN(test_full_a_s_forward_real_capture_domain_change_aborts_before_handoff);
	UT_RUN(test_full_a_s_forward_real_capture_error_aborts_reversible_reservation);
	UT_RUN(test_full_a_s_forward_real_capture_preparation_error_has_own_unwind);
	UT_RUN(test_full_a_s_forward_real_capture_missing_domain_or_peer_never_mutates);
	UT_RUN(test_full_a_s_forward_real_capture_io_error_cannot_be_busy_or_clear);
	UT_RUN(test_compatible_s_native_finish_releases_only_exact_temporary_fence);
	UT_RUN(test_compatible_s_native_finish_exact_replay_is_idempotent);
	UT_RUN(test_compatible_s_native_finish_cannot_release_successor_or_other_descriptor);
	UT_RUN(test_compatible_s_native_finish_preserves_io_error_and_invalid_shape);
	UT_RUN(test_compatible_s_native_finish_io_busy_waits_without_releasing_fence);
	UT_RUN(test_compatible_s_real_gcs_finish_publishes_s_without_pi_or_generation_bump);
	UT_RUN(test_compatible_s_real_gcs_publication_refusal_keeps_owned_s_and_adopts_exactly);
	UT_RUN(test_compatible_s_real_capture_handoff_and_finish_preserve_current);
	UT_RUN(test_compatible_s_capture_refusal_aborts_only_its_reversible_stage);
	UT_RUN(test_compatible_s_completed_fence_replay_preserves_later_legal_hint_dirt);
	UT_RUN(test_compatible_s_gcs_adopts_released_token_after_hint_without_recommit);
	UT_RUN(test_compatible_s_gcs_io_busy_keeps_both_prepared_and_released_responsibility);
	UT_RUN(test_non_source_s_holder_uses_actual_native_finish_without_image_lsn);
	UT_RUN(test_non_source_s_holder_busy_waits_real_content_and_io_events);
	UT_RUN(test_non_source_s_holder_flushes_hint_dirt_before_native_n);
	UT_RUN(test_non_source_s_holder_replay_adopts_native_but_never_clears_io_error);
	UT_RUN(test_non_source_s_holder_real_capture_hands_off_exact_native_before_finish);
	UT_RUN(test_non_source_s_holder_real_capture_refusal_aborts_only_reversible_native);
	UT_RUN(test_non_source_s_holder_native_finish_does_not_accept_x_or_aux_mode);
	UT_RUN(test_s_holder_captured_lsn_is_bound_before_setjmp_under_content_x);
	UT_RUN(test_non_source_s_holder_owned_write_error_retries_same_native_lsn);
	UT_RUN(test_x_to_s_real_capture_and_finish_are_exact_once);
	UT_RUN(test_x_to_s_real_capture_busy_keeps_same_forward);
	UT_RUN(test_x_to_s_real_declined_pair_aborts_only_prepare);
	UT_RUN(test_x_to_s_real_changed_image_retains_fence_without_downgrade);
	UT_RUN(test_x_to_s_real_pi_first_is_owned_before_capture_and_commit);
	UT_RUN(test_x_to_s_first_without_latest_wal_cannot_disappear);
	UT_RUN(test_x_to_s_finish_waits_actual_content_and_io_event);
	UT_RUN(test_x_to_s_actual_data_error_cleans_only_owned_io_and_pin);
	UT_RUN(test_x_to_s_wal_or_pi_error_keeps_original_x_and_unwinds_prepare);
	UT_RUN(test_x_to_s_committed_scur_io_busy_keeps_original_publication);
	UT_RUN(test_x_to_s_capture_error_after_prepare_preserves_x_and_no_pin);
	UT_RUN(test_x_current_real_capture_finishes_n_pi_once);
	UT_RUN(test_x_current_capture_busy_resumes_original_forward_without_handoff);
	UT_RUN(test_x_current_retained_finish_busy_waits_actual_content_or_io);
	UT_RUN(test_x_current_native_commit_before_publication_is_adopted_not_repeated);
	UT_RUN(test_x_current_changed_protected_lsn_keeps_exact_fence_fail_closed);
	UT_RUN(test_x_current_pi_first_precedes_capture_and_survives_n_commit);
	UT_RUN(test_pi_native_handoff_preserves_bytes_wal_and_native_generation);
	UT_RUN(test_pi_native_handoff_busy_and_error_keep_fence_and_release_pin);
	UT_RUN(test_pi_native_handoff_never_releases_successor_or_damaged_descriptor);
	UT_RUN(test_published_pi_handoff_resumes_without_native_recommit);
	UT_RUN(test_quiet_original_handoff_ignores_later_descriptor_reuse);
	UT_RUN(test_published_pi_handoff_busy_waits_without_republishing_or_new_request);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

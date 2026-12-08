/* Actual holder source capture, native downgrade, immutable PCM pair and send.
 * Peer/session, OS locks and storage are controlled leaves. This composition
 * does not qualify multi-process contention or the complete H matrix.
 * Author: SqlRush <sqlrush@gmail.com> */
#define cluster_test_pcm_clock_gettime cluster_publish_fixture_clock_gettime
#ifdef NATIVE_HOLDER_X_REQUESTER_COMPOSITION
#include "test_cluster_native_resident_x_fixture.inc"
#elif defined(NATIVE_HOLDER_RESIDENT_READER_COMPOSITION)
#include "test_cluster_native_resident_lock_fixture.inc"
#else
#include "test_cluster_native_first_fill_fixture.inc"
#endif
#undef cluster_test_pcm_clock_gettime
#define ereport(level, rest) ordinary_report(level)
#define gcs_block_resource_x_payload_candidate holder_payload_candidate
#define RESOURCE_X_ACQUIRE_REUSE_PCM_FIXTURE
#include "test_cluster_resource_x_master_ack_fixture.inc"
#undef RESOURCE_X_ACQUIRE_REUSE_PCM_FIXTURE
#undef gcs_block_resource_x_payload_candidate

#include "cluster/cluster_itl.h"
#include "cluster/cluster_uba.h"
#include "cluster/cluster_page_online_plan.h"
#include "cluster/cluster_pi_writeback.h"
#include "test_cluster_native_holder_itl.inc"
/* This fixture executes the in-memory holder handoff. Only the separate
 * source-coverage suite supplies a sealed bgwriter PAGE plan. */
void *(palloc)(Size size)
{
	return malloc(size);
}
void(pfree)(void *pointer)
{
	free(pointer);
}
bool
rf_page_online_plan_holder_image_covers_v1(const RfPageOnlinePlanV1 *plan,
										   const ClusterPageWalBindingV1 *image,
										   const char page[BLCKSZ],
										   const ClusterPageWalBindingV1 *first,
										   const ClusterPageWalBindingV1 *last,
										   bool checksums_enabled, const char **reason)
{
	UT_ASSERT(false);
	return false;
}
static LWLock holder_mapping_lock;
static bool holder_content_busy;
#ifdef NATIVE_HOLDER_WRITEBACK
static bool (*holder_competing_content)(LWLockMode mode);
#endif
static unsigned holder_pins, holder_fuses;
static unsigned holder_interrupt_repairs, holder_interrupt_releases;
static bool holder_peer_current = true;
static uint32 holder_requester_connection = 83;
static int32 holder_requester_node = 1;
static void (*holder_after_prepare)(void);
static void
holder_pin(BufferDesc *buf, uint32 state)
{
	UT_ASSERT(buf == &request_buf);
	UT_ASSERT_EQ(fake_lwlock_depth, 1);
	holder_pins++;
	UnlockBufHdr(buf, state + BUF_REFCOUNT_ONE);
}
static void
holder_header_pin(BufferDesc *buf)
{
	uint32 state = pg_atomic_read_u32(&buf->state);
	UT_ASSERT(buf == &request_buf);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT((state & BM_LOCKED) != 0);
	holder_pins++;
	UnlockBufHdr(buf, (state & ~BM_LOCKED) + BUF_REFCOUNT_ONE);
}
static void
holder_unpin(BufferDesc *buf)
{
	UT_ASSERT(buf == &request_buf);
	UT_ASSERT(holder_pins > 0);
	holder_pins--;
	pg_atomic_fetch_sub_u32(&buf->state, BUF_REFCOUNT_ONE);
}
static bool
holder_conditional(LWLock *lock, LWLockMode mode)
{
	UT_ASSERT(lock == BufferDescriptorGetContentLock(&request_buf));
	if (holder_content_busy)
		return false;
#ifdef NATIVE_HOLDER_WRITEBACK
	if (holder_competing_content != NULL && holder_competing_content(mode))
		return false;
#endif
	LWLockAcquire(lock, mode);
	return true;
}
/* The PCM fixture's OS lock leaf has no interrupt hold. Preserve the real
 * owner's ERROR repair/release balance without leaking a synthetic hold. */
static void
holder_repair_interrupt_hold(void)
{
	UT_ASSERT(LWLockHeldByMe(BufferDescriptorGetContentLock(&request_buf)));
	holder_interrupt_repairs++;
}
static void
holder_lock_release_internal(LWLock *lock, bool source_progress pg_attribute_unused())
{
	if (holder_interrupt_repairs > holder_interrupt_releases) {
		UT_ASSERT(lock == BufferDescriptorGetContentLock(&request_buf));
		holder_interrupt_releases++;
	}
	LWLockRelease(lock);
#ifdef NATIVE_HOLDER_WRITEBACK
#include "test_cluster_native_holder_content_release.inc"
#endif
}
#define LWLockReleaseInternal holder_lock_release_internal
#define LWLockRelease holder_lock_release
#define LWLockReleaseWithoutSourceProgress holder_lock_release_without_source_progress
#include "test_cluster_native_holder_unlock.inc"
#undef LWLockReleaseWithoutSourceProgress
#undef LWLockRelease
#undef LWLockReleaseInternal
/* Storage write is outside this clean-source composition. Never forge it. */
static bool holder_write_error;
static void
holder_unexpected_write(void)
{
	UT_ASSERT(holder_write_error);
	pg_re_throw();
}
#ifdef NATIVE_HOLDER_WRITEBACK
static void holder_flush(BufferDesc *, SMgrRelation, IOObject, IOContext);
static void holder_flush_attempt(BufferDesc *, SMgrRelation, IOObject, IOContext, volatile bool *);
static void holder_flush_recovery(BufferDesc *, SMgrRelation, IOObject, IOContext,
								  const struct ClusterSpaceRecoveryBatchV1 *, volatile bool *,
								  const struct ClusterPageWalBindingV1 *, volatile bool *);
static void holder_output_abort(Buffer);
#endif
/* These clean MAIN cases never authorize a descriptor DROP or WAL/DATA
 * success. Keep an accidental dispatch an error, not a fabricated receipt. */
static void
holder_unexpected_drop(void)
{
	UT_ASSERT(false);
	pg_re_throw();
}
static bool cluster_pcm_x_finish_retain_flush_active;
#ifdef ENABLE_INJECTION
static bool cluster_pcm_x_finish_retain_flush_fault_active;
#endif
static bool cluster_pcm_x_finish_retain_flush_io_active;
static bool cluster_pcm_x_finish_retain_flush_error_context_pushed;
static ErrorContextCallback *cluster_pcm_x_finish_retain_flush_error_context_previous;
static unsigned holder_io_enters, holder_io_ends;
bool
cluster_ko_directory_io_begin_v3(RelFileLocator locator, ClusterKoDirectoryIoV3 *io)
{
	UT_ASSERT(RelFileLocatorEquals(locator, BufTagGetRelFileLocator(&request_buf.tag)));
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	io->slot = 1;
	io->serial = ++holder_io_enters;
	return true;
}
bool
cluster_ko_directory_io_end_v3(const ClusterKoDirectoryIoV3 *io)
{
	UT_ASSERT_EQ(io->slot, 1);
	UT_ASSERT(io->serial <= holder_io_enters);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	holder_io_ends++;
	if (holder_after_prepare != NULL)
		holder_after_prepare();
	return true;
}
bool
RecoveryInProgress(void)
{
	return false;
}
#ifdef NATIVE_HOLDER_WRITEBACK
static unsigned holder_wal_flushes;
XLogRecPtr
GetXLogInsertRecPtr(void)
{
	return UINT64_MAX;
}
void
XLogFlush(XLogRecPtr lsn)
{
	UT_ASSERT(lsn <= GetXLogInsertRecPtr());
	holder_wal_flushes++;
}
#else
XLogRecPtr
GetXLogInsertRecPtr(void)
{
	holder_unexpected_write();
	return InvalidXLogRecPtr;
}
void
XLogFlush(XLogRecPtr lsn)
{
	(void)lsn;
	holder_unexpected_write();
}
#endif
#define smgropen disk_open
#define smgrread disk_read
/* This composition has no backend ErrorData stack. */
int
errdetail_log_pending_error(void)
{
	return 0;
}
#ifdef NATIVE_HOLDER_WRITEBACK
#define AbortBufferIO holder_output_abort
#else
#define AbortBufferIO wait_actual_abort
#endif
#define BufTableHashCode(tag) ((void)(tag), 0)
#define BufMappingPartitionLock(hash) ((void)(hash), &holder_mapping_lock)
#define BufTableLookup(lookup, hash)                                                               \
	((void)(hash), BufferTagsEqual(lookup, &request_buf.tag) ? 0 : -1)
#define BufHdrGetBlock(buf) ((void)(buf), disk_shared.data)
#define LockBufHdr stage_header_lock
#define cluster_bufmgr_pin_for_gcs_locked holder_pin
#define cluster_bufmgr_unpin_for_gcs holder_unpin
#define LWLockConditionalAcquire holder_conditional
#define LWLockRelease holder_lock_release
#define LWLockReleaseWithoutSourceProgress holder_lock_release_without_source_progress
#undef HOLD_INTERRUPTS
#define HOLD_INTERRUPTS() holder_repair_interrupt_hold()
#ifdef NATIVE_HOLDER_WRITEBACK
#define FlushBufferWithRecovery holder_flush_recovery
#define FlushBuffer holder_flush
#define FlushBufferWithAttempt holder_flush_attempt
#else
#define FlushBufferWithRecovery(buf, rel, object, context, attempt, started, wal, owner)           \
	((void)(buf), (void)(rel), (void)(object), (void)(context), (void)(attempt), (void)(started),  \
	 (void)(wal), (void)(owner), holder_unexpected_write())
#define FlushBuffer(...) holder_unexpected_write()
#define FlushBufferWithAttempt(buf, rel, object, context, wrote)                                   \
	((void)(buf), (void)(rel), (void)(object), (void)(context), (void)(wrote),                     \
	 holder_unexpected_write())
#endif
#define InvalidateBufferCommitTailLocked(buf, tag, hash, lock, state, pcm, io)                     \
	((void)(buf), (void)(tag), (void)(hash), (void)(lock), (void)(state), (void)(pcm), (void)(io), \
	 holder_unexpected_drop())
#define CurrentMemoryContext ((MemoryContext)0)
#define MemoryContextSwitchTo(context) ((void)(context))
#define FlushErrorState() ((void)0)
#define geterrcode() ERRCODE_INTERNAL_ERROR
#define cluster_injection_is_armed(name) ((void)(name), false)
#define cluster_pcm_x_retain_flush_error_target_matches(spc, db, rel, fork, block)                 \
	((void)(spc), (void)(db), (void)(rel), (void)(fork), (void)(block), false)
#define PinBuffer_Locked(buf) holder_header_pin(buf)
#define UnpinBuffer(buf) holder_unpin(buf)
#define ReservePrivateRefCountEntry() ((void)0)
#define ResourceOwnerEnlargeBuffers(owner) ((void)(owner))
#define cluster_bufmgr_pcm_own_observe_s_source_hard_failure(                                      \
	reason, cause, buf, native, required, local, storage, state, type, result, abort_result)       \
	((void)(reason), (void)(cause), (void)(buf), (void)(native), (void)(required), (void)(local),  \
	 (void)(storage), (void)(state), (void)(type), (void)(result), (void)(abort_result))
#define cluster_bufmgr_resource_x_fail_closed_current() (holder_fuses++)
#ifdef NATIVE_HOLDER_X_REQUESTER_COMPOSITION
/* Same original bodies, distinct test lock leaves for the two roles. */
static ClusterPcmOwnResult holder_begin_s_revoke(BufferDesc *, const ClusterPcmOwnSnapshot *,
												 ClusterPcmOwnSnapshot *);
static ClusterPcmOwnResult holder_abort_s_revoke(BufferDesc *, const ClusterPcmOwnSnapshot *);
#define cluster_bufmgr_pcm_current_image_locked holder_current_image_locked
#define cluster_bufmgr_pcm_own_begin_s_revoke holder_begin_s_revoke
#define cluster_bufmgr_pcm_own_abort_s_revoke holder_abort_s_revoke
#endif
static ClusterPcmOwnResult holder_release_retained_fence(const BufferTag *, uint64, bool *);
#define cluster_bufmgr_pcm_own_release_retained_fence_preserve_pi holder_release_retained_fence
#include "test_cluster_native_holder_bufmgr.inc"
#undef cluster_bufmgr_pcm_own_release_retained_fence_preserve_pi
#undef LWLockReleaseWithoutSourceProgress
#ifdef NATIVE_HOLDER_X_REQUESTER_COMPOSITION
#undef cluster_bufmgr_pcm_current_image_locked
#undef cluster_bufmgr_pcm_own_begin_s_revoke
#undef cluster_bufmgr_pcm_own_abort_s_revoke
#endif
#undef cluster_bufmgr_resource_x_fail_closed_current
#undef cluster_bufmgr_pcm_own_observe_s_source_hard_failure
#undef ResourceOwnerEnlargeBuffers
#undef ReservePrivateRefCountEntry
#undef UnpinBuffer
#undef PinBuffer_Locked
#undef FlushBuffer
#undef geterrcode
#undef cluster_pcm_x_retain_flush_error_target_matches
#undef cluster_injection_is_armed
#undef FlushErrorState
#undef MemoryContextSwitchTo
#undef CurrentMemoryContext
#undef InvalidateBufferCommitTailLocked
#undef FlushBufferWithAttempt
#undef FlushBufferWithRecovery
#undef LWLockConditionalAcquire
#undef LWLockRelease
#undef HOLD_INTERRUPTS
#define HOLD_INTERRUPTS() (InterruptHoldoffCount++)
#undef cluster_bufmgr_unpin_for_gcs
#undef cluster_bufmgr_pin_for_gcs_locked
#undef LockBufHdr
#undef BufHdrGetBlock
#undef BufTableLookup
#undef BufMappingPartitionLock
#undef BufTableHashCode
#undef AbortBufferIO
#undef smgrread
#undef smgropen
#define gcs_block_resource_x_fail_closed_current() (holder_fuses++)
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact holder_master_peer
#define gcs_block_resource_x_target_peer_result_exact holder_peer_result

static bool
holder_master_peer(int32 node, uint32 *connection)
{
	UT_ASSERT_EQ(node, 0);
	*connection = 61;
	return true;
}
static ResourceXApplyResult
holder_peer_result(const ClusterSemanticAdmissionToken *admission, int32 node, uint32 connection)
{
	return holder_peer_current && admission->entered
				   && ((node == 0 && connection == 61)
					   || (node == holder_requester_node
						   && connection == holder_requester_connection))
			   ? RESOURCE_X_APPLY_APPLIED
			   : RESOURCE_X_APPLY_STALE;
}
static bool
holder_peer_sample(int32 node, uint32 required, uint32 *caps, uint32 *connection)
{
	UT_ASSERT(node >= 0 && node < RESOURCE_X_PROTOCOL_NODE_LIMIT);
	UT_ASSERT_EQ(required, PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1);
	*caps = required;
	*connection = holder_requester_connection;
	return true;
}
#define cluster_sf_peer_capability_word_sample holder_peer_sample
static ErrorData holder_error = { .message = "controlled storage ERROR" };
#define CurrentMemoryContext ((MemoryContext)0)
#define MemoryContextSwitchTo(context) ((void)(context))
#define CopyErrorData() (&holder_error)
#define FreeErrorData(error) ((void)(error))
#define FlushErrorState() ((void)0)
static unsigned holder_active_transfers;
#define cluster_lever_g_note_active_itl_transfer() (++holder_active_transfers)
/* This fixture sets BM_LOCKED but its legacy helper returns the prior state. */
#define LockBufHdr(buf) (stage_header_lock(buf) | BM_LOCKED)
#include "test_cluster_native_holder_gcs.inc"
#undef LockBufHdr
#undef cluster_lever_g_note_active_itl_transfer
#undef FlushErrorState
#undef FreeErrorData
#undef CopyErrorData
#undef MemoryContextSwitchTo
#undef CurrentMemoryContext
#undef cluster_sf_peer_capability_word_sample

#ifdef NATIVE_HOLDER_WRITEBACK
#include "test_cluster_native_holder_writeback_fixture.inc"
#endif

typedef struct HolderFixture {
	PublishFixture master;
	ResourceXDecodedFrame block;
	ResourceXSourceDrainWork work;
	ResourceXGateSnapshot gate;
	ClusterPcmOwnSnapshot prepared;
} HolderFixture;
static bool
holder_probe(ResourceXSourceDrainWork *work)
{
	ResourceXIntentSlot slot;
	ResourceXAcquisitionRef delivery;
	uint8 bytes[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint32 examined;
	for (int n = 0; n < 256; n++) {
		ResourceXIntentProbeResult result = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &slot, bytes, sizeof(bytes), &examined, &delivery);
		UT_ASSERT(result != RESOURCE_X_INTENT_PROBE_CORRUPT);
		if (result == RESOURCE_X_INTENT_PROBE_SOURCE_DRAIN) {
			memcpy(work, bytes, sizeof(*work));
			return true;
		}
		if (result == RESOURCE_X_INTENT_PROBE_IDLE)
			break;
	}
	return false;
}
static void
holder_native_start(PcmState mode)
{
	ClusterBufmgrFirstFill scratch;
	ordinary_start(&scratch, 2);
	BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
	ResourceOwnerForgetBufferIO(CurrentResourceOwner, 1);
	memset(&request_own, 0, sizeof(request_own));
	pg_atomic_init_u64(&request_own.generation, 901);
	pg_atomic_init_u64(&request_own.reservation_token, 77);
	request_buf.tag = make_tag(850);
	request_buf.pcm_state = mode;
	request_buf.buffer_type = mode == PCM_STATE_X ? BUF_TYPE_XCUR : BUF_TYPE_SCUR;
	pg_atomic_write_u32(&request_buf.state, BM_TAG_VALID | BM_VALID | BUF_REFCOUNT_ONE);
	((PageHeader)disk_bytes.data)->pd_checksum = pg_checksum_page(disk_bytes.data, 850);
	disk_store();
	memcpy(disk_shared.data, disk_bytes.data, BLCKSZ);
	BufferBlocks = disk_shared.data;
	request_pins = 1;
	holder_pins = holder_fuses = 0;
	holder_content_busy = false;
	holder_after_prepare = NULL;
	holder_peer_current = true;
	holder_write_error = false;
	holder_io_enters = holder_io_ends = 0;
	holder_interrupt_repairs = holder_interrupt_releases = 0;
	holder_requester_connection = 83;
	holder_requester_node = 1;
}
static bool
holder_stage_role(HolderFixture *f, PcmState mode, PcmState target, int32 holder)
{
	uint32 state;
	holder_native_start(mode);
	memset(f, 0, sizeof(*f));
	if (!publish_start(mode == PCM_STATE_X ? 1 : 2, target, &f->master))
		return false;
	publish_apply(&f->master);
	f->block = publish_decode(f->master.state->block_intents[holder].payload, true);
	UT_ASSERT_EQ(f->block.body.acquire_decision.directory_mode, mode);
	if (holder != 0) {
		/* A separate instance owns its own PCM entry, not the master's
		 * canonical queue. Only authenticated role/boot is an input. */
		acquire_reset();
		cluster_node_id = holder;
		fake_gcs_master_node = 0;
		ut_master_session = f->block.body.acquire_decision.holders[holder].boot_incarnation;
	}
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&f->gate));
	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UnlockBufHdr(&request_buf, state);
	return true;
}
static bool
holder_forward(HolderFixture *f)
{
	return cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f->block, 0, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED
		   && holder_probe(&f->work);
}
static bool
holder_start_role(HolderFixture *f, PcmState mode, PcmState target, int32 holder)
{
	return holder_stage_role(f, mode, target, holder) && holder_forward(f);
}
static bool
holder_start_target(HolderFixture *f, PcmState mode, PcmState target)
{
	return holder_start_role(f, mode, target, 0);
}
static bool
holder_start_mode(HolderFixture *f, PcmState mode)
{
	return holder_start_target(f, mode, PCM_STATE_S);
}
static bool
holder_start(HolderFixture *f)
{
	return holder_start_mode(f, PCM_STATE_X);
}
static ResourceXApplyResult
holder_capture(HolderFixture *f)
{
	return gcs_block_resource_x_acquire_s_source_capture_owned(&f->work, &f->block,
															   &request_admission, &f->gate);
}
static ResourceXApplyResult
holder_finish(HolderFixture *f)
{
	ResourceXDecodedFrame image;
	ResourceXAcquireSSourceState phase;
	int32 id;
	ResourceXApplyResult result = cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
		&f->block, 0, &id, &f->prepared, &image, &phase);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return result;
	return gcs_block_resource_x_acquire_s_source_finish_owned(&f->block, 0, 77, &request_buf,
															  &f->prepared);
}
/* Keep the later resident E dispatched while the original LMS finishes the
 * earlier master's S holder work. */
static void holder_wrong_peer(void);
#ifdef NATIVE_HOLDER_WRITEBACK
static ClusterPageWalBindingV1 writeback_install_wal(void);
#endif
static void
holder_preempt_later_x(int holder, bool dirty, PcmState target)
{
	HolderFixture f;
	ClusterGcsFirstFill later = { 0 };
	ClusterPcmOwnSnapshot quiet;
	ResourceXApplyResult result;
	uint32 state;
	uint64 token;
	int32 id;
#ifdef NATIVE_HOLDER_WRITEBACK
	ClusterPageWalBindingV1 wal = { 0 };
#endif

	if (!holder_stage_role(&f, PCM_STATE_S, target, holder)) {
		UT_ASSERT(false);
		return;
	}
	if (dirty) {
#ifdef NATIVE_HOLDER_WRITEBACK
		cluster_enabled = cluster_shared_config = true;
		cluster_page_wal_shmem_init();
		wal = writeback_install_wal();
#endif
		pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	}
	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, request_base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	cluster_shared_catalog = true;
	MyBackendType = B_BACKEND;
	MyProc = &request_proc;
	request_prepared.common.logical_assertion.resource = request_buf.tag;
	ordinary_active = &later;
	ordinary_master_session = f.block.common.master_session_incarnation;
	result = cluster_gcs_block_acquire_begin(&request_buf, &request_base, token,
											 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, &later);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(ordinary_sends, 1);
	MyBackendType = B_LMS;
	if (!holder_forward(&f)) {
		UT_ASSERT(false);
		return;
	}
	if (dirty) {
		result = holder_capture(&f);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & BM_DIRTY, 0);
	}
	/* Lose the peer after protected capture, before the immutable pair takes it. */
	holder_after_prepare = holder_wrong_peer;
	UT_ASSERT_EQ(holder_capture(&f), RESOURCE_X_APPLY_STALE);
	holder_after_prepare = NULL;
	holder_peer_current = true;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
	result = holder_capture(&f);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	if (target == PCM_STATE_S) {
		ResourceXDecodedFrame image;
		ResourceXDecodedAcquireIntent borrowed;
		ResourceXAcquireSSourceState phase;
		ClusterPcmOwnSnapshot prepared;

		/* Interrupt after the physical return and before publishing its read
		 * pair. Exactly the same S/g/t GP must allow the original LMS to resume. */
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
						 &f.block, 0, &id, &prepared, &image, &phase),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(phase, RESOURCE_X_ACQUIRE_S_SOURCE_PENDING);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_preemption_resume_exact(
						 &f.block, 0, id, &prepared, &borrowed),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_preempted_s_source(&request_buf, &prepared,
																	  &quiet, &borrowed),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(quiet.flags, 0);
		UT_ASSERT_EQ(quiet.reservation_token, token);
	}
	result = holder_finish(&f);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	if (target == PCM_STATE_S) {
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
		UT_ASSERT_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
		/* The original conversion subsequently consumes the returned GP.
		 * Replaying the read must leave that later native generation intact. */
		state = request_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_writer_grant_commit_exact(0, request_base.generation, token,
															   &quiet.generation),
					 CLUSTER_PCM_OWN_OK);
		request_buf.pcm_state = PCM_STATE_X;
		request_buf.buffer_type = BUF_TYPE_XCUR;
		UnlockBufHdr(&request_buf, state);
		UT_ASSERT_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), quiet.generation);
		UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(0), token);
		return;
	}
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), request_base.generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(&f.block, 0,
																					 &id, &quiet),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(quiet.generation, request_base.generation + 1);
	UT_ASSERT_EQ(quiet.reservation_token, token);
	UT_ASSERT_EQ(quiet.flags, 0);
	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &quiet);
	UnlockBufHdr(&request_buf, state);
	UT_ASSERT(
		cluster_pcm_lock_resource_x_resident_pi_wait_exact(id, &quiet, false, disk_shared.data));
#ifdef NATIVE_HOLDER_WRITEBACK
	if (dirty) {
		ClusterPcmLocalPiSnapshotV1 local;

		/* The earlier ordinary hint write has its native lineage but no
		 * logical PI yet. A new recorded obligation closes the empty case. */
		UT_ASSERT(cluster_pcm_local_pi_record_v1(quiet.tag, &wal));
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(quiet.tag, &local));
		UT_ASSERT(local.first.record_start != 0 && local.last.record_start != 0);
		UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(id, &quiet, true,
																	  disk_shared.data));
	}
#endif
	UT_ASSERT(!cluster_pcm_lock_resource_x_resident_pi_wait_exact(id + 1, &quiet, false,
																  disk_shared.data));
	quiet.reservation_token--;
	UT_ASSERT(
		!cluster_pcm_lock_resource_x_resident_pi_wait_exact(id, &quiet, false, disk_shared.data));
}
UT_TEST(test_holder_preempts_later_resident_x_for_compatible_S_read)
{
	holder_preempt_later_x(0, false, PCM_STATE_S);
}
/* A real local S conversion can coexist with an earlier v1 master command.
 * V1 carries no complete decision or master enqueue order. */
UT_TEST(test_legacy_control_requires_independent_local_holder_evidence)
{
	HolderFixture f;
	ClusterGcsFirstFill later = { 0 };
	ClusterPcmResourceXBootstrapRound candidate;
	ResourceXDecodedCommon *block = &candidate.preempting_block;
	uint32 state;
	uint64 token;
	ClusterPcmOwnSnapshot observed;

	if (!holder_stage_role(&f, PCM_STATE_S, PCM_STATE_X, 2)) {
		UT_ASSERT(false);
		return;
	}
	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, request_base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, state);
	cluster_shared_catalog = true;
	MyBackendType = B_BACKEND;
	MyProc = &request_proc;
	request_prepared.common.logical_assertion.resource = request_buf.tag;
	ordinary_active = &later;
	ordinary_master_session = f.block.common.master_session_incarnation;
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, token,
												 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, &later),
				 RESOURCE_X_APPLY_APPLIED);
	candidate = request_entry()->resource_x_bootstrap_round;
	*block = f.block.common;
	block->target_mode = PCM_STATE_N;
	block->observed_mode = PCM_STATE_S;
	block->source_candidate = block->retain_pi_if_dirty = block->flags = 0;
	block->authority_generation = block->base_authority_generation;
	block->sender_connection_generation = candidate.master_ingress_connection_generation;
	state = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &candidate.preempted_base);
	UnlockBufHdr(&request_buf, state);
	candidate.preempted_base.flags = 0;
	candidate.preempted_base.generation++;
	candidate.preempted_base.pcm_state = PCM_STATE_N;
	candidate.preempted_base.buffer_type = BUF_TYPE_CURRENT;
	request_entry()->resource_x_bootstrap_round = candidate;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(
					 &later.observation, &later.episode, &observed),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(observed.generation, request_base.generation + 1);
	candidate.preempting_binding = 1;
	request_entry()->resource_x_bootstrap_round = candidate;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(
					 &later.observation, &later.episode, &observed),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	candidate.preempting_binding = 0;
	block->observed_mode = PCM_STATE_X;
	request_entry()->resource_x_bootstrap_round = candidate;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(
					 &later.observation, &later.episode, &observed),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
}
UT_TEST(test_holder_preempts_later_resident_x_to_supply_image)
{
	holder_preempt_later_x(0, false, PCM_STATE_X);
}
UT_TEST(test_holder_preempts_later_resident_x_to_supply_witness)
{
	holder_preempt_later_x(2, false, PCM_STATE_X);
}

UT_TEST(test_holder_capture_native_downgrade_and_original_pair)
{
	HolderFixture f;
	ResourceXApplyResult result;
	bool started = holder_start(&f);
	UT_ASSERT(started);
	if (!started)
		return;
	result = holder_capture(&f);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT_EQ(f.master.state->holder_image_intent.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	result = holder_finish(&f);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.master.state->holder_image_intent.state, RESOURCE_X_INTENT_SLOT_ARMED);
	UT_ASSERT_EQ(holder_pins, 0);
	UT_ASSERT_EQ(holder_fuses, 0);
	complete_idle();
}
#define HOLDER_EQ(expr, expected)                                                                  \
	do {                                                                                           \
		int value = (expr);                                                                        \
		UT_ASSERT_EQ(value, (expected));                                                           \
		if (value != (expected))                                                                   \
			return;                                                                                \
	} while (0)
#define HOLDER_START(f)                                                                            \
	do {                                                                                           \
		bool ok = holder_start(f);                                                                 \
		UT_ASSERT(ok);                                                                             \
		if (!ok)                                                                                   \
			return;                                                                                \
	} while (0)
static ResourceXIntentSlot *
holder_slot(HolderFixture *f, bool image)
{
	return image ? &f->master.state->holder_image_intent
				 : &f->master.state->holder_status_intent.slot;
}
static void
holder_no_debt(void)
{
	/* Temporary scopes only. Immutable transport/native/PI owners are
	 * intentionally retained and inspected separately by each case. */
	UT_ASSERT_EQ(holder_pins, 0);
	UT_ASSERT_EQ(holder_fuses, 0);
	UT_ASSERT_EQ(holder_io_enters, holder_io_ends);
	complete_idle();
	UT_ASSERT_EQ(holder_interrupt_repairs, holder_interrupt_releases);
}
static void
holder_wrong_peer(void)
{
	holder_peer_current = false;
}
UT_TEST(test_holder_real_busy_before_capture_keeps_one_work_until_release)
{
	for (int io = 0; io < 2; io++) {
		HolderFixture f;
		ResourceXSourceDrainWork next;
		bool found;
		HOLDER_START(&f);
		if (io)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		else
			holder_content_busy = true;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
		HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
					  &f.work, RESOURCE_X_APPLY_BAD_STATE),
				  RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!holder_probe(&next));
		holder_content_busy = false;
		pg_atomic_fetch_and_u32(&request_buf.state, ~BM_IO_IN_PROGRESS);
		cluster_pcm_lock_resource_x_source_drain_content_released();
		found = holder_probe(&next);
		UT_ASSERT(found);
		if (!found)
			return;
		UT_ASSERT(next.attempt_generation > f.work.attempt_generation);
		UT_ASSERT(memcmp(&next.request, &f.work.request, sizeof(next.request)) == 0);
		f.work = next;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																		  RESOURCE_X_APPLY_APPLIED),
				  RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!holder_probe(&next));
		holder_no_debt();
	}
}
UT_TEST(test_holder_real_busy_after_capture_preserves_exact_native_fence_and_image)
{
	for (int io = 0; io < 2; io++) {
		HolderFixture f;
		ClusterPcmResourceXHolderImage before;
		uint64 token;
		HOLDER_START(&f);
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		before = f.master.state->holder_image;
		token = cluster_pcm_own_reservation_token_get(0);
		if (io)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		else
			holder_content_busy = true;
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
		UT_ASSERT(memcmp(&before, &f.master.state->holder_image, sizeof(before)) == 0);
		UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
		holder_content_busy = false;
		pg_atomic_fetch_and_u32(&request_buf.state, ~BM_IO_IN_PROGRESS);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		holder_no_debt();
	}
}
UT_TEST(test_holder_interrupted_after_native_commit_adopts_same_downgrade_once)
{
	HolderFixture f;
	ClusterPcmOwnSnapshot prepared, finished;
	ResourceXDecodedFrame image;
	ClusterPcmResourceXHolderImage before;
	ResourceXAcquireSSourceState phase;
	int32 id;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
				  &f.block, 0, &id, &prepared, &image, &phase),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_x_source(
					 &request_buf, &prepared,
					 (const char *)image.body.acquire_image.original_image.page_bytes, &finished),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	before = f.master.state->holder_image;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	UT_ASSERT(memcmp(&before, &f.master.state->holder_image, sizeof(before)) == 0);
	holder_no_debt();
}
UT_TEST(test_holder_changed_memory_image_cannot_publish_native_S)
{
	HolderFixture f;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	disk_shared.data[1024] ^= 1;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT(holder_fuses > 0);
	UT_ASSERT_EQ(holder_pins, 0);
	complete_idle();
}
UT_TEST(test_holder_changed_native_token_cannot_publish_or_clear_successor)
{
	HolderFixture f;
	uint64 next;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	next = pg_atomic_fetch_add_u64(&request_own.reservation_token, 1) + 1;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), next);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT(holder_fuses > 0);
	UT_ASSERT_EQ(holder_pins, 0);
	complete_idle();
}
UT_TEST(test_holder_peer_loss_after_native_prepare_aborts_only_unhanded_fence)
{
	HolderFixture f;
	HOLDER_START(&f);
	holder_after_prepare = holder_wrong_peer;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
	holder_no_debt();
}
UT_TEST(test_holder_storage_write_ERROR_before_shared_handoff_releases_native_fence_and_pins)
{
	HolderFixture f;
	volatile bool caught = false;
	HOLDER_START(&f);
	/* Physical write failure is a storage leaf here. Native reservation,
	 * content/pin unwind and shared service responsibility remain real. */
	holder_write_error = true;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
	PG_TRY();
	{
		(void)holder_capture(&f);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	holder_no_debt();
}
UT_TEST(test_holder_compatible_S_captures_resident_current_without_disk_read)
{
	HolderFixture f;
	bool ok = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ok);
	if (!ok)
		return;
	PGIOAlignedBlock before;
	ResourceXDecodedFrame image;
	ResourceXAcquireSSourceState phase;
	ClusterPcmOwnSnapshot native;
	int32 id;
	memcpy(before.data, disk_shared.data, BLCKSZ);
	disk_bytes.data[BLCKSZ - 1] ^= 0x5a;
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, request_buf.tag.blockNum);
	disk_store();
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(disk_opens, 0);
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f.block, 0, &id, &native,
																		  &image, &phase),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(before.data, image.body.acquire_image.original_image.page_bytes, BLCKSZ) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_ARMED);
	holder_no_debt();
}

UT_TEST(test_holder_S_current_checksum_is_not_a_disk_checksum)
{
	HolderFixture f;
	PGIOAlignedBlock before;
	ResourceXDecodedFrame image;
	ResourceXAcquireSSourceState phase;
	ClusterPcmOwnSnapshot native;
	int32 id;
	bool ok = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ok);
	if (!ok)
		return;
	((PageHeader)disk_shared.data)->pd_checksum ^= 1;
	UT_ASSERT(!PageIsVerifiedExtended(disk_shared.data, request_buf.tag.blockNum, 0));
	memcpy(before.data, disk_shared.data, BLCKSZ);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(disk_reads, 0);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f.block, 0, &id, &native,
																		  &image, &phase),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(before.data, image.body.acquire_image.original_image.page_bytes, BLCKSZ) == 0);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	holder_no_debt();
}

UT_TEST(test_holder_S_missing_current_floor_cannot_refresh_from_newer_disk)
{
	HolderFixture f;
	PGIOAlignedBlock before, output;
	ClusterPcmOwnSnapshot prepared;
	ClusterPcmOwnSourcePrepareRefusal refusal;
	ClusterPageWalBindingV1 wal;
	XLogRecPtr lsn;
	uint64 scn;
	bool ok = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ok);
	if (!ok)
		return;
	memcpy(before.data, disk_shared.data, BLCKSZ);
	((PageHeader)disk_bytes.data)->pd_block_scn = 100;
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, request_buf.tag.blockNum);
	disk_store();
	HOLDER_EQ(cluster_bufmgr_pcm_own_prepare_s_source_image(&request_buf, &request_base, 94,
															&prepared, output.data, &lsn, &scn,
															&refusal, &wal, NULL),
			  CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(disk_opens, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(prepared.reservation_token, 0);
	UT_ASSERT_EQ(lsn, InvalidXLogRecPtr);
	UT_ASSERT_EQ(scn, 0);
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	holder_no_debt();
}

UT_TEST(test_holder_S_current_keeps_exact_identity_shape_and_IO_refusals)
{
	for (unsigned cut = 0; cut < 5; cut++) {
		HolderFixture f;
		PGIOAlignedBlock before, output;
		ClusterPcmOwnSnapshot expected, prepared;
		ClusterPcmOwnSourcePrepareRefusal refusal;
		ClusterPageWalBindingV1 wal;
		XLogRecPtr lsn;
		uint64 scn;
		bool ok = holder_start_mode(&f, PCM_STATE_S);
		UT_ASSERT(ok);
		if (!ok)
			return;
		expected = request_base;
		memcpy(before.data, disk_shared.data, BLCKSZ);
		if (cut == 0)
			expected.generation++;
		if (cut == 1)
			expected.reservation_token++;
		if (cut == 2)
			request_buf.buffer_type = BUF_TYPE_PI;
		if (cut == 3)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_ERROR);
		if (cut == 4)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		HOLDER_EQ(cluster_bufmgr_pcm_own_prepare_s_source_image(&request_buf, &expected, 0,
																&prepared, output.data, &lsn, &scn,
																&refusal, &wal, NULL),
				  cut < 2	? CLUSTER_PCM_OWN_STALE
				  : cut < 4 ? CLUSTER_PCM_OWN_CORRUPT
							: CLUSTER_PCM_OWN_BUSY);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(f.master.state->holder_image.valid, 0);
		holder_no_debt();
	}
}

UT_TEST(test_holder_S_content_busy_waits_same_service_without_reading_disk)
{
	HolderFixture f;
	ResourceXSourceDrainWork next;
	bool ok = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ok);
	if (!ok)
		return;
	holder_content_busy = true;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(disk_reads, 0);
	HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																	  RESOURCE_X_APPLY_BAD_STATE),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!holder_probe(&next));
	holder_content_busy = false;
	cluster_pcm_lock_resource_x_source_drain_content_released();
	ok = holder_probe(&next);
	UT_ASSERT(ok);
	if (!ok)
		return;
	UT_ASSERT(memcmp(&next.request, &f.work.request, sizeof(next.request)) == 0);
	f.work = next;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(disk_reads, 0);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	holder_no_debt();
}
UT_TEST(test_holder_S_storage_unavailable_does_not_replace_resident_current)
{
	HolderFixture f;
	volatile bool caught = false;
	bool ok = holder_start_mode(&f, PCM_STATE_S);
	UT_ASSERT(ok);
	if (!ok)
		return;
	disk_read_error = true;
	PG_TRY();
	{
		(void)holder_capture(&f);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_ARMED);
	holder_no_debt();
}
static void holder_build_active_page(ClusterItlFlags flags);

UT_TEST(test_holder_read_downgrade_preserves_active_data_and_locker_slots)
{
	const ClusterItlFlags flags[] = { ITL_FLAG_ACTIVE, ITL_FLAG_LOCK_ONLY_ACTIVE };
	for (unsigned n = 0; n < lengthof(flags); n++) {
		HolderFixture f;
		PGIOAlignedBlock before;
		ResourceXDecodedFrame image, ack;
		ResourceXMasterSnapshot out;
		unsigned count;

		HOLDER_START(&f);
		holder_build_active_page(flags[n]);
		memcpy(before.data, disk_shared.data, BLCKSZ);
		count = holder_active_transfers;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
		UT_ASSERT_EQ(holder_active_transfers, count + 1);
		HOLDER_EQ(cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion,
																 &image),
				  RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(before.data, image.body.acquire_image.original_image.page_bytes, BLCKSZ)
				  == 0);
		HOLDER_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion,
																  &ack),
				  RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.observed_mode, PCM_STATE_X);
		UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.target_mode, PCM_STATE_S);
		HOLDER_EQ(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &out),
				  RESOURCE_X_APPLY_APPLIED);
		holder_no_debt();
	}
}
UT_TEST(test_holder_real_full_ring_keeps_immutable_pair_and_both_send_owners)
{
	HolderFixture f;
	ClusterPcmResourceXHolderImage image;
	ClusterPcmResourceXHolderStatus status;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	image = f.master.state->holder_image;
	status = f.master.state->holder_status;
	request_shared.rings[0].count = PGRAC_LMS_OUTBOUND_CAPACITY;
	for (int half = 0; half < 2; half++) {
		ResourceXIntentSlot before = *holder_slot(&f, half);
		UT_ASSERT_EQ(done_actual_lms_enqueue(0, &before, half ? 83 : 61, 9999999),
					 CLUSTER_LMS_ENQUEUE_FULL);
		UT_ASSERT(memcmp(&before, holder_slot(&f, half), sizeof(before)) == 0);
	}
	UT_ASSERT(memcmp(&image, &f.master.state->holder_image, sizeof(image)) == 0);
	UT_ASSERT(memcmp(&status, &f.master.state->holder_status, sizeof(status)) == 0);
	holder_no_debt();
}
UT_TEST(test_holder_real_transport_failure_rearms_same_payload_and_success_keeps_semantic_debt)
{
	HolderFixture f;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	for (int half = 0; half < 2; half++) {
		uint8 before[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES], after[sizeof(before)];
		ResourceXIntentSlot slot = *holder_slot(&f, half), observed, staged_slot;
		HOLDER_EQ(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(
					  &slot, &observed, before, sizeof(before)),
				  RESOURCE_X_APPLY_APPLIED);
		for (int sent = 0; sent < 2; sent++) {
			uint32 index;
			slot = *holder_slot(&f, half);
			fake_pcm_clock_us += 1000000;
			index = request_shared.rings[0].head;
			UT_ASSERT_EQ(done_actual_lms_enqueue(0, &slot, half ? 83 : 61, UINT64_C(900000000)),
						 CLUSTER_LMS_ENQUEUE_ADMITTED);
			memcpy(&staged_slot, request_shared.rings[0].ring[index].payload, sizeof(staged_slot));
			HOLDER_EQ(cluster_pcm_lock_resource_x_outbound_intent_snapshot_exact(
						  &staged_slot, &observed, after, sizeof(after)),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(memcmp(before, after, slot.payload_bytes) == 0);
			UT_ASSERT(lms_outbound_resource_x_intent_payload_valid(&observed, after));
			cluster_lms_outbound_resource_x_send_complete(&staged_slot, sent);
			UT_ASSERT_EQ(holder_slot(&f, half)->state,
						 sent ? RESOURCE_X_INTENT_SLOT_EMPTY : RESOURCE_X_INTENT_SLOT_ARMED);
		}
	}
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	holder_no_debt();
}
UT_TEST(test_holder_shared_work_retires_only_after_real_native_publish)
{
	HolderFixture f;
	ResourceXSourceDrainWork next;
	bool found;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	cluster_pcm_lock_resource_x_source_drain_content_released();
	found = holder_probe(&next);
	UT_ASSERT(found);
	if (!found)
		return;
	f.work = next;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!holder_probe(&next));
	holder_no_debt();
}
UT_TEST(test_holder_stale_master_before_capture_never_reserves_native)
{
	HolderFixture f;
	HOLDER_START(&f);
	ordinary_master_session++;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(holder_io_enters, 0);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	holder_no_debt();
}
UT_TEST(test_holder_captured_bytes_and_real_native_ACK_reach_original_master)
{
	HolderFixture f;
	ResourceXDecodedFrame image, ack;
	ResourceXMasterSnapshot out;
	HOLDER_START(&f);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion, &image),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes, disk_shared.data, BLCKSZ)
			  == 0);
	UT_ASSERT_EQ(image.body.acquire_image.original_image.page_checksum,
				 cluster_gcs_block_compute_checksum(disk_shared.data));
	UT_ASSERT_EQ(image.body.acquire_image.original_image.source_carrier_generation, 902);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.observed_mode, PCM_STATE_X);
	UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.target_mode, PCM_STATE_S);
	HOLDER_EQ(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &out),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.master.state->requests[1].final_authority_generation, 0);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_ARMED);
	holder_no_debt();
}
/* Row A has an unfinished insert or row lock. Row B is independently writable. */
static void
holder_build_active_page(ClusterItlFlags flags)
{
	Page page = disk_shared.data;
	PageHeader h = (PageHeader)page;
	ClusterItlSlotData *slot;
	const Size tuple_size = MAXALIGN(SizeofHeapTupleHeader) + sizeof(uint32);
	const TransactionId writer = 4195104;

	h->pd_flags |= PD_HAS_ITL;
	h->pd_special = h->pd_upper = BLCKSZ - CLUSTER_ITL_SPECIAL_SIZE;
	h->pd_lower = SizeOfPageHeaderData + 2 * sizeof(ItemIdData);
	memset(page + h->pd_special, 0, CLUSTER_ITL_SPECIAL_SIZE);
	slot = ClusterPageGetItlSlots(page);
	slot->flags = flags;
	slot->xid = writer;
	slot->wrap = 1;
	slot->lock_count = 1;
	slot->undo_segment_head = uba_encode(1, 0, 22, 0);
	slot->first_change_lsn = PageGetLSN(page);
	for (OffsetNumber off = FirstOffsetNumber; off <= 2; off++) {
		HeapTupleHeader row;
		uint32 key = off;

		h->pd_upper -= MAXALIGN(tuple_size);
		ItemIdSetNormal(PageGetItemId(page, off), h->pd_upper, tuple_size);
		row = (HeapTupleHeader)PageGetItem(page, PageGetItemId(page, off));
		memset(row, 0, tuple_size);
		row->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
		HeapTupleHeaderSetNatts(row, 1);
		HeapTupleHeaderSetXmin(row, FrozenTransactionId);
		row->t_infomask = HEAP_XMAX_INVALID;
		row->t_itl_slot_idx = CLUSTER_ITL_SLOT_UNALLOCATED;
		ItemPointerSet(&row->t_ctid, request_buf.tag.blockNum, off);
		memcpy((char *)row + row->t_hoff, &key, sizeof(key));
		if (off == 1 && flags == ITL_FLAG_ACTIVE) {
			HeapTupleHeaderSetXmin(row, writer);
			row->t_itl_slot_idx = 0;
		} else if (off == 1) {
			HeapTupleHeaderSetXmax(row, writer);
			row->t_infomask = HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_EXCL_LOCK;
		}
	}
	h->pd_checksum = pg_checksum_page(page, request_buf.tag.blockNum);
}

static void
holder_X_to_N_pi_handoff(ClusterItlFlags flags)
{
	HolderFixture f;
	ResourceXDecodedFrame image, ack;
	ResourceXMasterSnapshot out;
	PGIOAlignedBlock original;
	unsigned before = holder_active_transfers;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	if (flags != ITL_FLAG_FREE) {
		cluster_shared_catalog = true;
		holder_build_active_page(flags);
	}
	memcpy(original.data, disk_shared.data, BLCKSZ);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_holder_image_exact(&f.block.common.logical_assertion, &image),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes, original.data, BLCKSZ)
			  == 0);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion, &ack),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.target_mode, PCM_STATE_N);
	HOLDER_EQ(cluster_pcm_lock_resource_x_blocked_to_n_exact(&ack, 0, &out),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.master.state->requests[1].final_authority_generation, 0);
	UT_ASSERT_EQ(holder_active_transfers - before, flags == ITL_FLAG_FREE ? 0 : 1);
	holder_no_debt();
}
UT_TEST(test_holder_X_to_N_real_native_PI_handoff)
{
	holder_X_to_N_pi_handoff(ITL_FLAG_FREE);
}
UT_TEST(test_holder_X_to_N_active_data_handoff)
{
	holder_X_to_N_pi_handoff(ITL_FLAG_ACTIVE);
}
UT_TEST(test_holder_X_to_N_active_locker_handoff)
{
	holder_X_to_N_pi_handoff(ITL_FLAG_LOCK_ONLY_ACTIVE);
}
UT_TEST(test_holder_S_to_N_real_native_PI_handoff)
{
	HolderFixture f;
	bool ok = holder_start_target(&f, PCM_STATE_S, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	holder_no_debt();
}
/* Stop between actual owners to model interruption; no native post-state or
 * PCM publication is manufactured by these helpers. */
static ResourceXApplyResult
holder_retained_native(HolderFixture *f, ClusterPcmOwnSnapshot *finished)
{
	ResourceXDecodedFrame image;
	ResourceXAcquireSSourceState phase;
	int32 id;
	ResourceXApplyResult result = cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
		&f->block, 0, &id, &f->prepared, &image, &phase);
	ClusterPcmOwnFinishRefusal refusal;
	ClusterPcmOwnResult own;
	if (result != RESOURCE_X_APPLY_APPLIED)
		return result;
	own = f->block.body.acquire_decision.source_node == cluster_node_id
			  ? cluster_bufmgr_pcm_own_finish_revoke_retain(
					&request_buf, &f->prepared,
					PageGetLSN((Page)image.body.acquire_image.original_image.page_bytes), finished,
					&refusal, NULL)
			  : cluster_bufmgr_pcm_own_finish_s_holder_revoke(&request_buf, &f->prepared, finished,
															  &refusal);
	UT_ASSERT_EQ(own, CLUSTER_PCM_OWN_OK);
	return own == CLUSTER_PCM_OWN_OK ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_RECOVERY_BLOCKED;
}
static ResourceXApplyResult
holder_publish_retained(HolderFixture *f)
{
	ClusterPcmOwnSnapshot finished;
	ResourceXApplyResult result = holder_retained_native(f, &finished);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return result;
	return cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&f->block, 0, 0, &f->prepared,
																	  &finished);
}
static void
holder_clean_PI_carrier(HolderFixture *f)
{
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	/* Clean pages have no first-dirty WAL record. The original carrier
	 * still retains native and transport responsibility, never fake WAL. */
	UT_ASSERT_EQ(f->master.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f->master.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f->master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
}
UT_TEST(test_holder_N_busy_preserves_same_service_until_content_or_IO_event)
{
	for (int mode = 0; mode < 2; mode++)
		for (int io = 0; io < 2; io++) {
			HolderFixture f;
			ResourceXSourceDrainWork next;
			ClusterPcmResourceXHolderImage before;
			bool ok = holder_start_target(&f, mode ? PCM_STATE_X : PCM_STATE_S, PCM_STATE_X);
			UT_ASSERT(ok);
			if (!ok)
				return;
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
			before = f.master.state->holder_image;
			if (io)
				pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
			else
				holder_content_busy = true;
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
			UT_ASSERT(memcmp(&before, &f.master.state->holder_image, sizeof(before)) == 0);
			HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						  &f.work, RESOURCE_X_APPLY_BAD_STATE),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!holder_probe(&next));
			holder_content_busy = false;
			pg_atomic_fetch_and_u32(&request_buf.state, ~BM_IO_IN_PROGRESS);
			cluster_pcm_lock_resource_x_source_drain_content_released();
			ok = holder_probe(&next);
			UT_ASSERT(ok);
			if (!ok)
				return;
			UT_ASSERT(memcmp(&next.request, &f.work.request, sizeof(next.request)) == 0);
			f.work = next;
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
			HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						  &f.work, RESOURCE_X_APPLY_APPLIED),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!holder_probe(&next));
			holder_clean_PI_carrier(&f);
			holder_no_debt();
		}
}
UT_TEST(test_holder_N_interrupted_after_native_commit_adopts_once)
{
	for (int mode = 0; mode < 2; mode++) {
		HolderFixture f;
		ClusterPcmOwnSnapshot finished;
		bool ok = holder_start_target(&f, mode ? PCM_STATE_X : PCM_STATE_S, PCM_STATE_X);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_retained_native(&f, &finished), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(finished.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(finished.flags, PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
		UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		holder_clean_PI_carrier(&f);
		holder_no_debt();
	}
}
UT_TEST(test_holder_N_published_pair_keeps_native_fence_when_handoff_busy)
{
	for (int io = 0; io < 2; io++) {
		HolderFixture f;
		ClusterPcmResourceXPiCarrier before;
		bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_publish_retained(&f), RESOURCE_X_APPLY_APPLIED);
		before = f.master.state->pi_carrier;
		if (io)
			pg_atomic_fetch_or_u32(&request_buf.state, BM_IO_IN_PROGRESS);
		else
			holder_content_busy = true;
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
		holder_content_busy = false;
		pg_atomic_fetch_and_u32(&request_buf.state, ~BM_IO_IN_PROGRESS);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		holder_clean_PI_carrier(&f);
		holder_no_debt();
	}
}
UT_TEST(test_holder_N_interrupted_after_native_fence_release_rejoins_same_receipt)
{
	HolderFixture f;
	ClusterPcmOwnSnapshot pending, completed;
	ClusterPcmResourceXPiCarrier before;
	int32 id;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_publish_retained(&f), RESOURCE_X_APPLY_APPLIED);
	before = f.master.state->pi_carrier;
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(&f.block, 0, &id,
																				  &pending),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_release_pi_carrier_exact(id, &pending, &completed),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(completed.flags, 0);
	UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
	before.completed = completed;
	UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
	holder_clean_PI_carrier(&f);
	holder_no_debt();
}
UT_TEST(test_holder_N_handoff_never_releases_successor_token_or_generation)
{
	for (int token = 0; token < 2; token++) {
		HolderFixture f;
		ClusterPcmResourceXPiCarrier before;
		uint64 generation, reservation;
		bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_publish_retained(&f), RESOURCE_X_APPLY_APPLIED);
		before = f.master.state->pi_carrier;
		if (token)
			pg_atomic_fetch_add_u64(&request_own.reservation_token, 1);
		else
			pg_atomic_fetch_add_u64(&request_own.generation, 1);
		generation = cluster_pcm_own_gen_get(0);
		reservation = cluster_pcm_own_reservation_token_get(0);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), reservation);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
		UT_ASSERT(holder_fuses > 0);
		UT_ASSERT_EQ(holder_pins, 0);
		complete_idle();
	}
}
UT_TEST(test_holder_N_work_completion_cannot_retire_unpublished_native_responsibility)
{
	HolderFixture f;
	ResourceXSourceDrainWork next;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	cluster_pcm_lock_resource_x_source_drain_content_released();
	ok = holder_probe(&next);
	UT_ASSERT(ok);
	if (!ok)
		return;
	f.work = next;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!holder_probe(&next));
	holder_clean_PI_carrier(&f);
	holder_no_debt();
}
UT_TEST(test_holder_N_transport_backpressure_and_callbacks_do_not_retire_PI)
{
	HolderFixture f;
	ClusterPcmResourceXPiCarrier before;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	before = f.master.state->pi_carrier;
	request_shared.rings[0].count = PGRAC_LMS_OUTBOUND_CAPACITY;
	UT_ASSERT_EQ(done_actual_lms_enqueue(0, holder_slot(&f, true), 83, 9999999),
				 CLUSTER_LMS_ENQUEUE_FULL);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_ARMED);
	request_shared.rings[0].count = 0;
	for (int half = 0; half < 2; half++) {
		for (int sent = 0; sent < 2; sent++) {
			ResourceXIntentSlot slot = *holder_slot(&f, half), staged;
			uint32 index = request_shared.rings[0].head;
			fake_pcm_clock_us += 1000000;
			UT_ASSERT_EQ(done_actual_lms_enqueue(0, &slot, half ? 83 : 61, UINT64_C(900000000)),
						 CLUSTER_LMS_ENQUEUE_ADMITTED);
			memcpy(&staged, request_shared.rings[0].ring[index].payload, sizeof(staged));
			cluster_lms_outbound_resource_x_send_complete(&staged, sent);
			UT_ASSERT_EQ(holder_slot(&f, half)->state,
						 sent ? RESOURCE_X_INTENT_SLOT_EMPTY : RESOURCE_X_INTENT_SLOT_ARMED);
		}
	}
	UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	holder_clean_PI_carrier(&f);
	holder_no_debt();
}
UT_TEST(test_holder_N_finish_storage_ERROR_preserves_pair_fence_and_dirty_page)
{
	HolderFixture f;
	ClusterPcmResourceXHolderImage before;
	uint32 interrupt_holds = InterruptHoldoffCount;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	before = f.master.state->holder_image;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY | BM_JUST_DIRTIED);
	holder_write_error = true;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state) & (BM_VALID | BM_DIRTY | BM_JUST_DIRTIED),
				 BM_VALID | BM_DIRTY | BM_JUST_DIRTIED);
	UT_ASSERT(memcmp(&before, &f.master.state->holder_image, sizeof(before)) == 0);
	UT_ASSERT(holder_fuses > 0);
	UT_ASSERT_EQ(holder_pins, 0);
	UT_ASSERT_EQ(holder_interrupt_repairs, 1);
	UT_ASSERT_EQ(holder_interrupt_releases, 1);
	UT_ASSERT_EQ(InterruptHoldoffCount, interrupt_holds);
	complete_idle();
}
UT_TEST(test_other_S_holder_real_native_N_emits_only_two_control_witnesses)
{
	HolderFixture f;
	ResourceXDecodedFrame witness;
	ResourceXAcquireSSourceState phase;
	int32 id;
	ClusterPcmOwnSnapshot native;
	bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f.block, 0, &id, &native,
																		  &witness, &phase),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(witness.kind, RESOURCE_X_WIRE_BLOCKED_TO_N);
	UT_ASSERT(!witness.body.acquire_witness.has_source_proof);
	UT_ASSERT_EQ(witness.body.acquire_witness.original_ack.action_node, 2);
	UT_ASSERT_EQ(witness.body.acquire_witness.original_ack.target_mode, PCM_STATE_N);
	UT_ASSERT_EQ(holder_slot(&f, false)->payload_bytes, RESOURCE_X_WITNESS_V4_BYTES);
	UT_ASSERT_EQ(holder_slot(&f, true)->payload_bytes, RESOURCE_X_WITNESS_V4_BYTES);
	UT_ASSERT_EQ(f.master.state->pi_carrier.pi_refs, 0);
	holder_no_debt();
	/* Native release is now proven by the retained control receipt; both
	 * independent send/settlement responsibilities still remain. */
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
}
UT_TEST(test_other_S_holder_busy_keeps_original_native_fence_until_event)
{
	HolderFixture f;
	ResourceXSourceDrainWork next;
	bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	holder_content_busy = true;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																	  RESOURCE_X_APPLY_BAD_STATE),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!holder_probe(&next));
	holder_content_busy = false;
	cluster_pcm_lock_resource_x_source_drain_content_released();
	ok = holder_probe(&next);
	UT_ASSERT(ok);
	if (!ok)
		return;
	f.work = next;
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	holder_no_debt();
}
/* Full-A settlement uses a real conditional decision and CRC. The original
 * requester completion is an authenticated input here; native H and both
 * actual LMS callbacks are executed below. */
static bool
holder_control_settlement(HolderFixture *f, ResourceXDecodedFrame *request, int outcome)
{
	ResourceXDecodedFrame grant = f->block;
	ResourceXDecodedAcquireDecision decision = grant.body.acquire_decision;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = grant.common.logical_assertion.requester_node;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
										   &reject))
		return false;
	memset(request, 0, sizeof(*request));
	request->kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request->has_acquire_decision = true;
	request->payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	request->common = f->block.common;
	request->common.outcome = outcome;
	request->body.acquire_completion.decision = decision;
	request->body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	request->body.acquire_completion.native_generation
		= decision.episode.base_generation + (outcome == RESOURCE_X_OUTCOME_OK ? 1 : 0);
	if (outcome != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE) {
		request->body.acquire_completion.page_lsn = 144;
		request->body.acquire_completion.page_scn = 236;
		request->body.acquire_completion.page_crc32c = 1234;
	}
	if (outcome == RESOURCE_X_OUTCOME_OK && decision.source_node == cluster_node_id) {
		ResourceXDecodedFrame image;
		const ClusterPcmResourceXHolderImage *body = &f->master.state->holder_image;

		if (!cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, body->payload,
											body->payload_bytes, &image, &reject))
			return false;
		request->body.acquire_completion.page_lsn
			= PageGetLSN((Page)image.body.acquire_image.original_image.page_bytes);
		request->body.acquire_completion.page_scn
			= image.body.acquire_image.source.original_proof.page_scn_lsn;
		request->body.acquire_completion.page_crc32c
			= image.body.acquire_image.source.original_proof.page_checksum;
	}
	return cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, request, bytes, sizeof(bytes),
										  &length, &reject)
		   && length == sizeof(bytes)
		   && cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, request,
											 &reject);
}
static void
holder_send_control(HolderFixture *f, bool image, bool sent)
{
	ResourceXIntentSlot slot = *holder_slot(f, image), staged;
	uint32 index = request_shared.rings[0].head;
	const uint8 *payload = image ? f->master.state->holder_image.payload
								 : f->master.state->holder_status_intent.payload;
	UT_ASSERT(lms_outbound_resource_x_intent_payload_valid(&slot, payload));
	fake_pcm_clock_us += 1000000;
	UT_ASSERT_EQ(done_actual_lms_enqueue(0, &slot, image ? 83 : 61, UINT64_C(900000000)),
				 CLUSTER_LMS_ENQUEUE_ADMITTED);
	memcpy(&staged, request_shared.rings[0].ring[index].payload, sizeof(staged));
	cluster_lms_outbound_resource_x_send_complete(&staged, sent);
}
UT_TEST(test_other_S_holder_retains_exact_quiet_native_receipt)
{
	HolderFixture f;
	ClusterPcmResourceXPiCarrier before;
	ClusterPcmOwnSnapshot quiet;
	int32 id;
	bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(f.master.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.master.state->pi_carrier.pi_refs, 0);
	before = f.master.state->pi_carrier;
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(&f.block, 0, &id,
																				  &quiet),
			  RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(id, 0);
	UT_ASSERT_EQ(quiet.flags, 0);
	UT_ASSERT_EQ(quiet.generation, 902);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
	holder_no_debt();
}
UT_TEST(test_other_S_holder_settlement_waits_real_work_and_both_callbacks)
{
	const int outcomes[]
		= { RESOURCE_X_OUTCOME_OK, RESOURCE_X_OUTCOME_QUIET, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE };
	for (int n = 0; n < 3; n++) {
		HolderFixture f;
		ResourceXDecodedFrame request;
		ClusterPcmResourceXPiCarrier before;
		bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		ok = holder_control_settlement(&f, &request, outcomes[n]);
		UT_ASSERT(ok);
		if (!ok)
			return;
		before = f.master.state->pi_carrier;
		HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
				  RESOURCE_X_APPLY_LOCAL_WAIT);
		HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																		  RESOURCE_X_APPLY_APPLIED),
				  RESOURCE_X_APPLY_APPLIED);
		holder_send_control(&f, false, true);
		holder_send_control(&f, true, false);
		HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
				  RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(memcmp(&before, &f.master.state->pi_carrier, sizeof(before)) == 0);
		holder_send_control(&f, true, true);
		HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
				  RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.master.state->holder_image.valid, 0);
		UT_ASSERT_EQ(f.master.state->pi_carrier.transport_refs, 0);
		UT_ASSERT_EQ(f.master.state->settlement_retry.pending, 0);
		UT_ASSERT_EQ(f.master.state->holder_status_intent.slot.kind,
					 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		holder_send_control(&f, false, false);
		UT_ASSERT_EQ(f.master.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
		holder_send_control(&f, false, true);
		UT_ASSERT_EQ(f.master.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
		holder_no_debt();
	}
}
UT_TEST(test_other_S_holder_old_settlement_does_not_touch_reused_native_descriptor)
{
	HolderFixture f;
	ResourceXDecodedFrame request;
	BufferDesc before;
	uint64 gen, token;
	bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	ok = holder_control_settlement(&f, &request, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE);
	UT_ASSERT(ok);
	if (!ok)
		return;
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	holder_send_control(&f, false, true);
	holder_send_control(&f, true, true);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
			  RESOURCE_X_APPLY_APPLIED);
	holder_send_control(&f, false, true);
	request_buf.pcm_state = PCM_STATE_S;
	request_buf.buffer_type = BUF_TYPE_SCUR;
	gen = pg_atomic_fetch_add_u64(&request_own.generation, 7) + 7;
	token = pg_atomic_fetch_add_u64(&request_own.reservation_token, 3) + 3;
	before = request_buf;
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request, 0, 61),
			  RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&before, &request_buf, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), gen);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	holder_send_control(&f, false, true);
	holder_no_debt();
}
UT_TEST(test_other_S_holder_interruption_rejoins_only_original_native_receipt)
{
	for (int phase = 0; phase < 3; phase++) {
		HolderFixture f;
		ClusterPcmOwnSnapshot pending, completed;
		bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 3);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		if (phase == 0) {
			HOLDER_EQ(holder_retained_native(&f, &completed), RESOURCE_X_APPLY_APPLIED);
		} else {
			HOLDER_EQ(holder_publish_retained(&f), RESOURCE_X_APPLY_APPLIED);
			pending = f.master.state->pi_carrier.completed;
			if (phase == 1) {
				holder_content_busy = true;
				HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_BAD_STATE);
				UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
				holder_content_busy = false;
			} else
				UT_ASSERT_EQ(
					cluster_bufmgr_pcm_own_release_pi_carrier_exact(0, &pending, &completed),
					CLUSTER_PCM_OWN_OK);
		}
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
		UT_ASSERT_EQ(f.master.state->pi_carrier.completed.flags, 0);
		holder_no_debt();
	}
}
UT_TEST(test_other_S_holder_corrupt_receipt_cannot_release_native_fence)
{
	for (int fault = 0; fault < 6; fault++) {
		HolderFixture f;
		bool ok = holder_start_role(&f, PCM_STATE_S, PCM_STATE_X, 2);
		UT_ASSERT(ok);
		if (!ok)
			return;
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_publish_retained(&f), RESOURCE_X_APPLY_APPLIED);
		if (fault == 0)
			f.master.state->pi_carrier.completed.generation++;
		if (fault == 1)
			f.master.state->pi_carrier.completed.reservation_token++;
		if (fault == 2)
			f.master.state->pi_carrier.completed.tag.blockNum++;
		if (fault == 3)
			f.master.state->pi_carrier.image_crc++;
		if (fault == 4)
			f.master.state->pi_carrier.pi_refs = 1;
		if (fault == 5)
			f.master.state->pi_carrier.reserved[0] = 1;
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
		UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
		UT_ASSERT_EQ(f.master.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		UT_ASSERT_EQ(holder_pins, 0);
		complete_idle();
	}
}
/* Keep local unwind separate from the immutable shared service. These
 * scheduling cuts pause actual owners; they do not manufacture recovery. */
static unsigned holder_lifecycle_domain, holder_lifecycle_changes;
static bool holder_lifecycle_prepared;
static bool
holder_lifecycle_start(HolderFixture *f, unsigned role, const char *method, unsigned cut)
{
	PcmState source = role == 0 || role == 2 ? PCM_STATE_X : PCM_STATE_S;
	PcmState target = role < 2 ? PCM_STATE_S : PCM_STATE_X;
	printf("# Holder lifecycle: method=%s role=%u cut=%u\n", method, role, cut);
	holder_lifecycle_changes = 0;
	return holder_start_role(f, source, target, role == 4 ? 2 : 0);
}
static void
holder_lifecycle_change(void)
{
	ResourceXReconfigToken token;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0),
				 holder_lifecycle_prepared ? PCM_OWN_FLAG_REVOKING : 0);
	holder_after_prepare = NULL;
	holder_lifecycle_changes++;
	if (holder_lifecycle_domain == 0)
		ordinary_master_session++;
	else if (holder_lifecycle_domain == 1)
		master_durable_admission = false;
	else if (holder_lifecycle_domain == 2)
		holder_peer_current = false;
	else if (holder_lifecycle_domain == 3)
		UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &token));
	else {
		UT_ASSERT_EQ(holder_lifecycle_domain, 4);
		ordinary_unavailable = 1;
	}
}
static void
holder_lifecycle_unhanded(HolderFixture *f, const PGIOAlignedBlock *page,
						  const ClusterPcmResourceXMasterState *shared)
{
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 901);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(f->master.state->holder_status.valid, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	UT_ASSERT(memcmp(shared, f->master.state, sizeof(*shared)) == 0);
	UT_ASSERT(memcmp(page->data, disk_shared.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	holder_no_debt();
}
static void
holder_lifecycle_domains(bool prepared)
{
	for (unsigned role = 0; role < 5; role++)
		for (unsigned domain = 0; domain < 4; domain++) {
			HolderFixture f;
			PGIOAlignedBlock page;
			ClusterPcmResourceXMasterState *shared = malloc(sizeof(*shared));
			bool ok = holder_lifecycle_start(
				&f, role, prepared ? "prepared-domain" : "initial-domain", domain);
			UT_ASSERT(ok && shared != NULL);
			if (!ok || shared == NULL) {
				free(shared);
				return;
			}
			memcpy(shared, f.master.state, sizeof(*shared));
			memcpy(page.data, disk_shared.data, BLCKSZ);
			holder_lifecycle_domain = domain;
			holder_lifecycle_prepared = prepared;
			if (prepared)
				holder_after_prepare = holder_lifecycle_change;
			else
				holder_lifecycle_change();
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_STALE);
			UT_ASSERT_EQ(holder_lifecycle_changes, 1);
			UT_ASSERT_EQ(holder_io_enters, prepared ? 1 : 0);
			holder_lifecycle_unhanded(&f, &page, shared);
			free(shared);
		}
}
UT_TEST(test_holder_all_roles_domain_loss_before_native_prepare)
{
	holder_lifecycle_domains(false);
}
UT_TEST(test_holder_all_roles_domain_loss_aborts_only_unhanded_prepare)
{
	holder_lifecycle_domains(true);
}
UT_TEST(test_holder_all_roles_unknown_observation_waits_original_service_event)
{
	for (unsigned role = 0; role < 5; role++)
		for (unsigned cut = 0; cut < 2; cut++) {
			HolderFixture f;
			PGIOAlignedBlock page;
			ResourceXSourceDrainWork next;
			ClusterPcmResourceXMasterState *shared = malloc(sizeof(*shared));
			bool ok = holder_lifecycle_start(&f, role, "unknown", cut);
			UT_ASSERT(ok && shared != NULL);
			if (!ok || shared == NULL) {
				free(shared);
				return;
			}
			memcpy(shared, f.master.state, sizeof(*shared));
			memcpy(page.data, disk_shared.data, BLCKSZ);
			holder_lifecycle_domain = 4;
			holder_lifecycle_prepared = cut != 0;
			if (cut)
				holder_after_prepare = holder_lifecycle_change;
			else
				holder_lifecycle_change();
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(holder_lifecycle_changes, 1);
			holder_lifecycle_unhanded(&f, &page, shared);
			free(shared);
			HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						  &f.work, RESOURCE_X_APPLY_BAD_STATE),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!holder_probe(&next));
			cluster_pcm_lock_resource_x_source_drain_content_released();
			ok = holder_probe(&next);
			UT_ASSERT(ok);
			if (!ok)
				return;
			UT_ASSERT(memcmp(&next.request, &f.work.request, sizeof(next.request)) == 0);
			UT_ASSERT(next.attempt_generation > f.work.attempt_generation);
			f.work = next;
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
			HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						  &f.work, RESOURCE_X_APPLY_APPLIED),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!holder_probe(&next));
			holder_no_debt();
		}
}
UT_TEST(test_holder_all_roles_storage_ERROR_keeps_shared_service)
{
	for (unsigned role = 0; role < 5; role++) {
		HolderFixture f;
		PGIOAlignedBlock page;
		volatile bool caught = false;
		ClusterPcmResourceXMasterState *shared = malloc(sizeof(*shared));
		bool ok = holder_lifecycle_start(&f, role, "storage-ERROR", 0);
		UT_ASSERT(ok && shared != NULL);
		if (!ok || shared == NULL) {
			free(shared);
			return;
		}
		memcpy(shared, f.master.state, sizeof(*shared));
		memcpy(page.data, disk_shared.data, BLCKSZ);
		holder_write_error = true;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_DIRTY);
		PG_TRY();
		{
			(void)holder_capture(&f);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		holder_lifecycle_unhanded(&f, &page, shared);
		free(shared);
		UT_ASSERT((pg_atomic_read_u32(&request_buf.state) & BM_DIRTY) != 0);
	}
}
UT_TEST(test_holder_all_roles_interrupted_native_publish_rejoins_once)
{
	for (unsigned role = 0; role < 5; role++)
		for (unsigned cut = 0; cut < 3; cut++) {
			HolderFixture f;
			ClusterPcmOwnSnapshot prepared, finished;
			ClusterPcmOwnEntry native;
			ResourceXDecodedFrame image;
			ResourceXAcquireSSourceState phase;
			int32 id;
			ClusterPcmResourceXHolderImage pair;
			ResourceXSourceDrainWork next;
			bool ok = holder_lifecycle_start(&f, role, "native-rejoin", cut);
			UT_ASSERT(ok);
			if (!ok)
				return;
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
			HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
						  &f.block, 0, &id, &prepared, &image, &phase),
					  RESOURCE_X_APPLY_APPLIED);
			if (cut != 0) {
				if (role < 2) {
					ClusterPcmOwnResult own
						= role == 0 ? cluster_bufmgr_pcm_own_finish_x_source(
										  &request_buf, &prepared,
										  (const char *)
											  image.body.acquire_image.original_image.page_bytes,
										  &finished)
									: cluster_bufmgr_pcm_own_finish_s_source(&request_buf,
																			 &prepared, &finished);
					UT_ASSERT_EQ(own, CLUSTER_PCM_OWN_OK);
					if (own != CLUSTER_PCM_OWN_OK)
						return;
				} else
					HOLDER_EQ(holder_retained_native(&f, &finished), RESOURCE_X_APPLY_APPLIED);
				if (cut == 2)
					HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
								  &f.block, 0, id, &prepared, &finished),
							  RESOURCE_X_APPLY_APPLIED);
			}
			HOLDER_EQ(holder_finish(&f),
					  cut == 2 && role < 2 ? RESOURCE_X_APPLY_DUPLICATE : RESOURCE_X_APPLY_APPLIED);
			pair = f.master.state->holder_image;
			native = request_own;
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_DUPLICATE);
			UT_ASSERT(memcmp(&pair, &f.master.state->holder_image, sizeof(pair)) == 0);
			UT_ASSERT(memcmp(&native, &request_own, sizeof(native)) == 0);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), role == 1 ? 901 : 902);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
			HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						  &f.work, RESOURCE_X_APPLY_APPLIED),
					  RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(!holder_probe(&next));
			holder_no_debt();
		}
}
UT_TEST(test_holder_all_roles_wrong_native_identity_retains_shared_pair)
{
	for (unsigned role = 0; role < 5; role++)
		for (unsigned cut = 0; cut < 2; cut++) {
			HolderFixture f;
			ClusterPcmResourceXHolderImage image;
			ClusterPcmResourceXHolderStatus status;
			PGIOAlignedBlock page;
			uint64 generation, token;
			bool ok = holder_lifecycle_start(&f, role, "native-identity", cut);
			UT_ASSERT(ok);
			if (!ok)
				return;
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
			image = f.master.state->holder_image;
			status = f.master.state->holder_status;
			memcpy(page.data, disk_shared.data, BLCKSZ);
			if (cut)
				pg_atomic_fetch_add_u64(&request_own.reservation_token, 1);
			else
				pg_atomic_fetch_add_u64(&request_own.generation, 1);
			generation = cluster_pcm_own_gen_get(0);
			token = cluster_pcm_own_reservation_token_get(0);
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), generation);
			UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
			UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
			UT_ASSERT(memcmp(&image, &f.master.state->holder_image, sizeof(image)) == 0);
			UT_ASSERT(memcmp(&status, &f.master.state->holder_status, sizeof(status)) == 0);
			UT_ASSERT(memcmp(page.data, disk_shared.data, BLCKSZ) == 0);
			UT_ASSERT(holder_fuses > 0);
			UT_ASSERT_EQ(holder_pins, 0);
			complete_idle();
		}
}
UT_TEST(test_holder_all_roles_frozen_callbacks_keep_native_and_semantic_debt)
{
	for (unsigned role = 0; role < 5; role++)
		for (unsigned late = 0; late < 2; late++) {
			HolderFixture f;
			ResourceXIntentSlot staged[2];
			ResourceXReconfigToken token;
			ResourceXZeroResidualProof zero;
			ClusterPcmResourceXPiCarrier pi;
			ClusterPcmOwnEntry native;
			ClusterPcmResourceXHolderImage image;
			ClusterPcmResourceXHolderStatus status;
			PGIOAlignedBlock page;
			bool ok = holder_lifecycle_start(&f, role, "frozen-callback", late);
			UT_ASSERT(ok);
			if (!ok)
				return;
			HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
			HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
			for (unsigned half = 0; half < 2; half++) {
				ResourceXIntentSlot slot = *holder_slot(&f, half);
				uint32 index = request_shared.rings[0].head;
				fake_pcm_clock_us += 1000000;
				UT_ASSERT_EQ(done_actual_lms_enqueue(0, &slot, half ? 83 : 61, UINT64_C(900000000)),
							 CLUSTER_LMS_ENQUEUE_ADMITTED);
				memcpy(&staged[half], request_shared.rings[0].ring[index].payload,
					   sizeof(staged[half]));
			}
			if (!late)
				cluster_lms_outbound_resource_x_send_complete(&staged[1], true);
			UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &token));
			image = f.master.state->holder_image;
			status = f.master.state->holder_status;
			pi = f.master.state->pi_carrier;
			native = request_own;
			memcpy(page.data, disk_shared.data, BLCKSZ);
			cluster_lms_outbound_resource_x_send_complete(&staged[0], true);
			if (late)
				cluster_lms_outbound_resource_x_send_complete(&staged[1], true);
			UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
				&staged[0], true, ++fake_pcm_clock_us));
			UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
				&staged[1], true, ++fake_pcm_clock_us));
			UT_ASSERT_EQ(holder_slot(&f, false)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
			UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_EMPTY);
			UT_ASSERT(memcmp(&image, &f.master.state->holder_image, sizeof(image)) == 0);
			UT_ASSERT(memcmp(&status, &f.master.state->holder_status, sizeof(status)) == 0);
			UT_ASSERT(memcmp(&pi, &f.master.state->pi_carrier, sizeof(pi)) == 0);
			UT_ASSERT(memcmp(&native, &request_own, sizeof(native)) == 0);
			UT_ASSERT(memcmp(page.data, disk_shared.data, BLCKSZ) == 0);
			UT_ASSERT(!cluster_resource_x_reconfig_zero_proof_exact(&token, &zero));
			UT_ASSERT(!cluster_resource_x_reconfig_thaw_exact(&token));
			holder_no_debt();
		}
}
#ifdef NATIVE_HOLDER_WRITEBACK
/* Certified PAGE/WAL input is a provider boundary, not a fabricated DATA
 * receipt. Actual install, source flush gates, local PI and carrier run below. */
static ClusterPageWalBindingV1
writeback_install_wal_at(XLogRecPtr record_start)
{
	ClusterPageWalBindingV1 wal = { 0 };
	ClusterPageWalInstallV1 install = { 0 };
	wal.source.claim.identity.system_identifier = 123;
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	wal.source.claim.identity.thread_claim_created_at = 8;
	wal.source.claim.identity.root_lineage_seq = 9;
	wal.source.claim.identity.storage_uuid[0] = 10;
	wal.source.claim.identity.authority_uuid[0] = 11;
	wal.source.claim.database_incarnation = 12;
	wal.source.claim.max_config_generation = 13;
	wal.source.claim.claim_sha256[0] = 14;
	wal.source.timeline = 1;
	wal.identity.system_identifier = 123;
	memcpy(wal.identity.storage_uuid, wal.source.claim.identity.storage_uuid, 16);
	wal.identity.locator = BufTagGetRelFileLocator(&request_buf.tag);
	wal.identity.forknum = request_buf.tag.forkNum;
	wal.identity.blockno = request_buf.tag.blockNum;
	wal.version.segment_incarnation[0] = 15;
	wal.version.mutation_token = ((PageHeader)disk_shared.data)->pd_block_scn;
	wal.record_start = record_start;
	wal.record_end = PageGetLSN(disk_shared.data);
	wal.record_crc = 30;
	wal.rmid = RM_HEAP_ID;
	wal.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	LWLockAcquire(BufferDescriptorGetContentLock(&request_buf), LW_EXCLUSIVE);
	UT_ASSERT(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	UT_ASSERT(cluster_page_wal_prepare_install_v1(1, &wal, disk_shared.data, &install));
	UT_ASSERT(cluster_page_wal_publish_install_v1(1, &install));
	LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
	return wal;
}

static ClusterPageWalBindingV1
writeback_install_wal(void)
{
	return writeback_install_wal_at(100);
}
#endif

/* Exercise the auxiliary, no-acquire-E round on the same instance that owns
 * both the master service and its original native full-A source. */
/* No mocks for pair publication or retirement.  The cleaner shares the
 * master's native directory and reaches the same observed, E-less entry as GCS. */
static ResourceXBootstrapRoundAction
undo_observe(const HolderFixture *f, uint64 formation, uint64 session, uint64 budget,
			 ResourceXCallerWitness *caller, ResourceXDecodedFrame *dispatch)
{
	ResourceXAssertion assertion;
	ResourceXAcquisitionRef terminal;
	ClusterPcmOwnSnapshot observed;
	ResourceXBootstrapRoundAction action;

	UT_ASSERT(resource_x_assertion_init(&f->block.common.logical_assertion.resource,
										cluster_node_id, &assertion));
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);
	fake_round_detail[0] = '\0';
	fake_capture_round_log = true;
	action = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
		&assertion, cluster_node_id, formation, session, 77, 1, 1, fake_pcm_clock_us + 5000000,
		budget, fake_pcm_clock_us, 1000, 0, 0, true, true, false, 0, caller, &observed, dispatch,
		&terminal);
	fake_capture_round_log = false;
	if (*fake_round_detail)
		printf("# %s\n", fake_round_detail);
	return action;
}

typedef enum CleanPredecessorReceipt {
	CLEAN_RECEIPT_ABSENT,
	CLEAN_RECEIPT_PENDING,
	CLEAN_RECEIPT_BAD_GENERATION,
	CLEAN_RECEIPT_BAD_SCN,
	CLEAN_RECEIPT_BAD_CHECKSUM
} CleanPredecessorReceipt;

static void
check_clean_share_predecessor(CleanPredecessorReceipt cut, ResourceXBootstrapRoundAction expected)
{
	HolderFixture f;
	ResourceXDecodedFrame receipt, dispatch;
	ResourceXCallerWitness caller = { 0 };
	ClusterPcmResourceXSettlementRetry *retry;
	ResourceXWireReject reject;
	uint16 length;
	bool ready = holder_start_mode(&f, PCM_STATE_S);

	UT_ASSERT(ready);
	if (!ready)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	retry = &f.master.state->settlement_retry;
	if (cut == CLEAN_RECEIPT_BAD_GENERATION)
		retry->generation = UINT64_MAX;
	else if (cut != CLEAN_RECEIPT_ABSENT) {
		UT_ASSERT(holder_control_settlement(&f, &receipt, RESOURCE_X_OUTCOME_OK));
		HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&receipt, 0, 61),
				  RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(retry->pending, 1);
		if (cut == CLEAN_RECEIPT_BAD_SCN || cut == CLEAN_RECEIPT_BAD_CHECKSUM) {
			UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, retry->payload,
													 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES, &receipt,
													 &reject));
			if (cut == CLEAN_RECEIPT_BAD_SCN)
				receipt.body.acquire_completion.page_scn++;
			else
				receipt.body.acquire_completion.page_crc32c ^= 1;
			UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &receipt,
													 retry->payload, sizeof(retry->payload),
													 &length, &reject));
			UT_ASSERT_EQ(length, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
		}
	}
	holder_send_control(&f, false, true);
	holder_send_control(&f, true, true);
	UT_ASSERT_EQ(undo_observe(&f, f.block.common.resource_formation,
							  f.block.common.master_session_incarnation, 5000000, &caller,
							  &dispatch),
				 expected);
	UT_ASSERT_EQ(dispatch.kind, 0);
}

UT_TEST(test_clean_share_empty_retry_waits)
{
	check_clean_share_predecessor(CLEAN_RECEIPT_ABSENT,
								  RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
}

UT_TEST(test_clean_share_matching_pending_receipt_waits)
{
	check_clean_share_predecessor(CLEAN_RECEIPT_PENDING,
								  RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
}

UT_TEST(test_clean_share_invalid_retry_is_refused)
{
	check_clean_share_predecessor(CLEAN_RECEIPT_BAD_GENERATION,
								  RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
}

UT_TEST(test_clean_share_pending_wrong_page_scn_is_refused)
{
	check_clean_share_predecessor(CLEAN_RECEIPT_BAD_SCN, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
}

UT_TEST(test_clean_share_pending_wrong_page_crc_is_refused)
{
	check_clean_share_predecessor(CLEAN_RECEIPT_BAD_CHECKSUM,
								  RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
}

UT_TEST(test_clean_share_pair_precedes_local_request)
{
	HolderFixture f;
	ResourceXDecodedFrame dispatch, receipt, witness;
	ResourceXCallerWitness caller = { 0 };
	ResourceXWireReject reject;
	struct StopPcmEntryLayout *entry;
	ClusterPcmResourceXMasterState *state;
	uint64 formation, session, floor;
	int sleeps;
	bool ready = holder_start_mode(&f, PCM_STATE_S);

	UT_ASSERT(ready);
	if (!ready)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	state = f.master.state;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.block.common.logical_assertion.resource,
						HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	formation = f.block.common.resource_formation;
	session = f.block.common.master_session_incarnation;
	floor = entry->resource_x_bootstrap_round.highest_attempt_floor;
	UT_ASSERT_EQ(entry->resource_x_source_drain.r4_record_generation, 0);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(state->holder_status.valid, 2);
	UT_ASSERT_EQ(state->holder_image.valid, 2);
	UT_ASSERT_EQ(holder_slot(&f, false)->state, RESOURCE_X_INTENT_SLOT_ARMED);
	UT_ASSERT_EQ(holder_slot(&f, true)->state, RESOURCE_X_INTENT_SLOT_ARMED);

	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, floor);
	UT_ASSERT_EQ(dispatch.kind, 0);
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT(!fake_cv_prepared);
	/* An unfinished observation has an owner in the same membership.
	 * A stable refusal does not confer a grant on either caller. */
	pi_service_blocked = pi_rebuild_observation_pending = true;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	pi_rebuild_observation_pending = false;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	pi_service_blocked = false;
	state->holder_status.payload[RESOURCE_X_WITNESS_V4_BYTES - 1] ^= 1;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "predecessor_leaf=") == NULL);
	cluster_trace_tx_identity = true;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "predecessor_leaf=11") != NULL);
	UT_ASSERT(strstr(fake_round_detail, "transport_refs=0 pi_refs=0") != NULL);
	cluster_trace_tx_identity = false;
	state->holder_status.payload[RESOURCE_X_WITNESS_V4_BYTES - 1] ^= 1;
	UT_ASSERT_EQ(undo_observe(&f, formation, session + 1, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	holder_send_control(&f, false, true);
	holder_send_control(&f, true, true);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT(holder_control_settlement(&f, &receipt, RESOURCE_X_OUTCOME_OK));
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&receipt, 0, 61),
			  RESOURCE_X_APPLY_APPLIED);
	holder_send_control(&f, false, true);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
}

static void
undo_master_pair(bool published)
{
	HolderFixture f;
	ResourceXDecodedFrame dispatch, settlement;
	ResourceXCallerWitness caller = { 0 };
	ResourceXBootstrapRoundAction action;
	struct StopPcmEntryLayout *entry;
	ClusterPcmResourceXBootstrapRound *round;
	ResourceXReconfigToken freeze;
	uint64 formation, session, floor;
	int sleeps;
	bool ready = holder_start_target(&f, PCM_STATE_S, PCM_STATE_X);

	UT_ASSERT(ready);
	if (!ready)
		return;
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	if (published)
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.block.common.logical_assertion.resource,
						HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	round = &entry->resource_x_bootstrap_round;
	formation = f.block.common.resource_formation;
	session = f.block.common.master_session_incarnation;
	floor = round->highest_attempt_floor;
	UT_ASSERT_EQ(round->phase, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pi_holders_bitmap), 1);
	UT_ASSERT_EQ(f.master.state->holder_status.valid, published ? 2 : 1);
	UT_ASSERT_EQ(f.master.state->holder_image.valid, f.master.state->holder_status.valid);
	MyBackendType = B_UNDO_CLEANER;
	action = undo_observe(&f, formation, session, 5000000, &caller, &dispatch);
	printf("# undo master=%d phase=%d pair=%d witness=%u image=%u action=%d attempt=" UINT64_FORMAT
		   "\n",
		   cluster_node_id, round->phase, f.master.state->holder_status.valid,
		   f.master.state->holder_status.payload_bytes, f.master.state->holder_image.payload_bytes,
		   action, round->request.assertion_sequence);
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(round->highest_attempt_floor, floor);
	UT_ASSERT_EQ(round->request.assertion_sequence, 0);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(dispatch.kind, 0);

	/* An elapsed observation budget does not terminate this real predecessor.
	 * The CV releases all enrollment state before the caller retries. */
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us - 1, 2000),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT(!fake_cv_prepared);

	UT_ASSERT_EQ(undo_observe(&f, formation, session + 1, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P2") != NULL);
	UT_ASSERT(!cluster_pcm_rx_last_step_gate_frozen());
	f.master.state->holder_status.payload[RESOURCE_X_WITNESS_V4_BYTES - 1] ^= 1;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P2") != NULL);
	UT_ASSERT(!cluster_pcm_rx_last_step_gate_frozen());
	f.master.state->holder_status.payload[RESOURCE_X_WITNESS_V4_BYTES - 1] ^= 1;
	UT_ASSERT_EQ(round->highest_attempt_floor, floor);
	UT_ASSERT_EQ(round->request.assertion_sequence, 0);
	if (!published) {
		UT_ASSERT(cluster_resource_x_reconfig_cutover_begin_native_exact(&freeze));
		UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(strstr(fake_round_detail, "fail_branch=P1") != NULL);
		UT_ASSERT(cluster_pcm_rx_last_step_gate_frozen());
		UT_ASSERT(!cluster_pcm_rx_last_step_gate_frozen());
		UT_ASSERT_EQ(undo_observe(&f, formation + 1, session, 5000000, &caller, &dispatch),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(!cluster_pcm_rx_last_step_gate_frozen());
		UT_ASSERT_EQ(undo_observe(&f, formation, 0, 5000000, &caller, &dispatch),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT(strstr(fake_round_detail, "fail_branch=P6") != NULL);
		UT_ASSERT(!cluster_pcm_rx_last_step_gate_frozen());
		return;
	}

	/* Finish the source's original work, both sends, SourceSettlement and the
	 * physical ACK.  No cleaner's retry can substitute for any of them. */
	UT_ASSERT(holder_control_settlement(&f, &settlement, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE));
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	holder_send_control(&f, false, true);
	holder_send_control(&f, true, true);
	HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement, 0, 61),
			  RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	holder_send_control(&f, false, true);
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 1000, 2000),
			  RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 0, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P3") != NULL);
	MyBackendType = B_LMS;
	stop_new_work_allowed = false;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P4") != NULL);
	MyBackendType = B_UNDO_CLEANER;
	round->highest_attempt_floor = UINT64_MAX - 1;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P5") != NULL);
	round->highest_attempt_floor = floor;
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(round->request.assertion_sequence > floor);
	UT_ASSERT_EQ(dispatch.kind, RESOURCE_X_WIRE_PREASSERT_BOOTSTRAP);
	stop_new_work_allowed = true;
}
UT_TEST(test_undo_master_pending_full_pair)
{
	undo_master_pair(false);
}
UT_TEST(test_undo_master_published_full_pair)
{
	undo_master_pair(true);
}

UT_TEST(test_frozen_resident_round_requires_unissued_base_and_empty_head)
{
	HolderFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode = { 0 };
	ResourceXAssertion assertion;
	ResourceXReconfigToken freeze;
	ResourceXAcquisitionRef terminal;
	ResourceXDecodedFrame dispatch;
	struct StopPcmEntryLayout *entry;

	if (!holder_stage_role(&f, PCM_STATE_S, PCM_STATE_X, 0)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &base), CLUSTER_PCM_OWN_OK);
	UT_ASSERT(resource_x_assertion_init(&base.tag, cluster_node_id, &assertion));
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &base.tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	episode.requester_incarnation = cluster_qvotec_get_self_incarnation();
	episode.backend_generation = 44;
	episode.backend_id = 1;
	episode.buffer_id = request_buf.buf_id;
	episode.base_generation = base.generation;
	episode.reservation_token = base.reservation_token + 1;
	episode.cluster_epoch = 17;
	episode.r4_generation = 77;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	UT_ASSERT(cluster_resource_x_reconfig_cutover_begin_native_exact(&freeze));
	for (int fault = 0; fault < 6; fault++) {
		if (fault == 1)
			episode.base_generation++;
		if (fault == 2)
			entry->resource_x_bootstrap_round.send.pending = 1;
		if (fault == 3)
			entry->resource_x_bootstrap_round.phase = 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_round_step_exact(
						 &assertion, 0, fault == 4 ? f.gate.formation + 1 : f.gate.formation,
						 f.block.common.master_session_incarnation + (fault == 5), 77, 1, 1, 1000,
						 900, 100, 50, &base, &episode, &dispatch, &terminal),
					 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		UT_ASSERT_EQ(cluster_pcm_rx_last_step_gate_frozen(), fault == 0);
		UT_ASSERT_EQ(dispatch.kind, 0);
		UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 0);
		if (fault == 1)
			episode.base_generation--;
		if (fault == 2)
			entry->resource_x_bootstrap_round.send.pending = 0;
		if (fault == 3)
			entry->resource_x_bootstrap_round.phase = 0;
	}
}

#define TEST_RX_BOOTSTRAP_PHASE_EMPTY UINT8_C(0)
#define TEST_RX_BOOTSTRAP_PHASE_REQUEST_DISPATCHED UINT8_C(1)
#define TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED UINT8_C(4)

static void
holder_install_standalone_terminal_x(HolderFixture *f, struct StopPcmEntryLayout *entry,
									 uint64 formation, uint64 session, uint64 r4_gen,
									 uint64 ownership_gen)
{
	ClusterPcmResourceXBootstrapRound *round = &entry->resource_x_bootstrap_round;
	const ResourceXDecodedAcquireDecision *decision = &f->block.body.acquire_decision;
	ResourceXAssertion assertion;
	uint64 grant_gen = decision->holders[cluster_node_id].grant_generation;

	UT_ASSERT(resource_x_assertion_init(&f->block.common.logical_assertion.resource,
										cluster_node_id, &assertion));
	UT_ASSERT(grant_gen > 1);
	memset(round, 0, sizeof(*round));
	round->phase = TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED;
	round->current_master_node = cluster_node_id;
	round->resource_formation = formation;
	round->master_session_incarnation = session;
	round->r4_record_generation = r4_gen;
	round->requester_sender_connection_generation = 1;
	round->master_ingress_connection_generation = 1;
	round->highest_attempt_floor = 1;
	round->request.logical_assertion = assertion;
	round->request.resource_formation = formation;
	round->request.master_session_incarnation = session;
	round->request.assertion_sequence = 1;
	round->request.action_node = cluster_node_id;
	round->request.observed_mode = PCM_STATE_N;
	round->request.target_mode = PCM_STATE_X;
	round->request.sender_connection_generation = 1;
	round->accepted_base = grant_gen - 1;
	round->terminal_authority_generation = grant_gen;
	round->cached_ownership_generation = ownership_gen;
	round->terminal_ref.assertion = assertion;
	round->terminal_ref.formation = formation;
	round->terminal_ref.acquisition_generation = 1;
	entry->resource_x_retired_acquisition_generation = 1;
}

typedef struct HolderSleepWakeCtx {
	HolderFixture *f;
	struct StopPcmEntryLayout *entry;
	const ResourceXDecodedFrame *settlement;
	const ClusterPcmOwnSnapshot *pending_revoking;
	const ClusterPcmOwnSnapshot *completed_quiet;
	bool handoff_mode;
	bool ran;
	uint32 observed_wait_refs;
	int observed_lwlock_depth;
} HolderSleepWakeCtx;

static HolderSleepWakeCtx *holder_sleep_wake_ctx;

static void
holder_sleep_complete_terminator(ConditionVariable *cv, long timeout, uint32 event)
{
	HolderSleepWakeCtx *ctx = holder_sleep_wake_ctx;

	(void)timeout;
	(void)event;
	UT_ASSERT(ctx != NULL);
	UT_ASSERT(cv == &ctx->entry->wait_cv);
	UT_ASSERT(fake_cv_prepared);
	ctx->ran = true;
	ctx->observed_wait_refs = pg_atomic_read_u32(&ctx->entry->wait_refcount);
	ctx->observed_lwlock_depth = fake_lwlock_depth;
	fake_cv_sleep_hook = NULL;
	if (ctx->handoff_mode) {
		HOLDER_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
				&ctx->f->block, cluster_node_id, 0, ctx->pending_revoking, ctx->completed_quiet),
			RESOURCE_X_APPLY_APPLIED);
		return;
	}
	/* Arrival before send callbacks complete parks in settlement_retry,
	 * then replay after callbacks closes TERMINAL_X_CACHED and broadcasts. */
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(ctx->settlement, 0, 61),
		RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(ctx->f->master.state->settlement_retry.pending, 1);
	UT_ASSERT_EQ(ctx->entry->resource_x_bootstrap_round.phase,
				 TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
	HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&ctx->f->work,
																	  RESOURCE_X_APPLY_APPLIED),
			  RESOURCE_X_APPLY_APPLIED);
	holder_send_control(ctx->f, false, true);
	holder_send_control(ctx->f, true, true);
	HOLDER_EQ(
		cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(ctx->settlement, 0, 61),
		RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_standalone_terminal_x_terminator_mismatch_refuses_wait_no_orphan_hang)
{
	static const char *const case_names[] = {
		"terminal_authority_mismatch",
		"r4_record_generation_mismatch",
		"request_master_session_mismatch",
		"delivery_target_nonzero_tail",
		"round_send_pending",
		"revoking_without_source_drain",
		"retired_authority_already_consumed",
		"completed_retry_matches_current_pair",
		"pi_rebuild_observation_pending",
		"holder_pi_first_nonempty",
	};
	unsigned idx;

	for (idx = 0; idx < lengthof(case_names); idx++) {
		HolderFixture f;
		ResourceXDecodedFrame dispatch, settlement;
		ResourceXCallerWitness caller = { 0 };
		ResourceXAssertion assertion;
		ResourceXAcquisitionRef terminal;
		ClusterPcmOwnSnapshot observed;
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXBootstrapRound *round;
		ClusterPcmResourceXMasterState *state;
		uint64 formation, session, r4_gen, caller_r4, grant_gen;
		int sleeps;
		bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);

		UT_ASSERT(ok);
		if (!ok)
			return;
		entry = hash_search((HTAB *)&fake_pcm_htab_token,
							&f.block.common.logical_assertion.resource, HASH_FIND, NULL);
		UT_ASSERT(entry != NULL);
		if (entry == NULL)
			return;
		round = &entry->resource_x_bootstrap_round;
		state = f.master.state;
		formation = f.block.common.resource_formation;
		session = f.block.common.master_session_incarnation;
		r4_gen = f.block.body.acquire_decision.episode.r4_generation;
		caller_r4 = r4_gen;
		grant_gen = f.block.body.acquire_decision.holders[cluster_node_id].grant_generation;
		UT_ASSERT(resource_x_assertion_init(&f.block.common.logical_assertion.resource,
											cluster_node_id, &assertion));
		holder_install_standalone_terminal_x(&f, entry, formation, session, r4_gen, 901);
		HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
		HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(holder_control_settlement(&f, &settlement, RESOURCE_X_OUTCOME_OK));
		if (idx == 6 || idx == 7) {
			HOLDER_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement,
																					   0, 61),
					  RESOURCE_X_APPLY_LOCAL_WAIT);
			UT_ASSERT_EQ(state->settlement_retry.pending, 1);
		}
		HOLDER_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f.work,
																		  RESOURCE_X_APPLY_APPLIED),
				  RESOURCE_X_APPLY_APPLIED);
		holder_send_control(&f, false, true);
		holder_send_control(&f, true, true);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);

		switch (idx) {
		case 0:
			round->terminal_authority_generation = grant_gen + 1;
			break;
		case 1:
			round->r4_record_generation = r4_gen + 1;
			caller_r4 = r4_gen + 1;
			break;
		case 2:
			round->request.master_session_incarnation = session + 1;
			break;
		case 3:
			round->delivery_target.generation = 1;
			break;
		case 4:
			round->send.pending = 1;
			break;
		case 5:
			state->pi_carrier.completed.flags = PCM_OWN_FLAG_REVOKING;
			break;
		case 6:
			state->settlement_retry.pending = 0;
			state->settlement_retry.peer_generation = 60;
			state->settlement_retry.retired_authority = f.block.common.authority_generation;
			state->settlement_retry.retired_resource_binding
				= f.block.body.acquire_decision.resource_binding;
			state->settlement_retry.retired_formation = formation;
			state->settlement_retry.retired_master_session = session;
			state->settlement_retry.retired_master = cluster_node_id;
			break;
		case 7:
			state->settlement_retry.pending = 0;
			break;
		case 8:
			pi_service_blocked = true;
			pi_rebuild_observation_pending = true;
			break;
		case 9:
			state->holder_pi_first.source_flags = 1;
			break;
		}

		/* Prove the real terminator rejects this state: cover stays open,
		 * transport_refs stays 1, and wait_cv receives zero broadcasts. */
		{
			ResourceXApplyResult term_res;
			ClusterPcmResourceXBootstrapRound saved_round = *round;
			ClusterPcmResourceXSettlementRetry saved_retry = state->settlement_retry;
			ClusterPcmResourceXHolderStatusIntent saved_intent = state->holder_status_intent;

			fake_cv_watch = &entry->wait_cv;
			fake_cv_watch_broadcasts = 0;
			term_res = cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&settlement,
																						0, 61);
			fake_cv_watch = NULL;
			UT_ASSERT(term_res != RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
			UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
			UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
			*round = saved_round;
			state->settlement_retry = saved_retry;
			state->holder_status_intent = saved_intent;
		}

		/* Every mismatch must fail closed immediately with zero wait_cv sleeps. */
		sleeps = fake_cv_sleep_count;
		{
			ResourceXApplyResult inv_res;
			ResourceXBootstrapRoundAction step_act;
			ResourceXApplyResult wait_res;

			inv_res = cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				&assertion, cluster_node_id, formation, session, caller_r4, 1, 1, 1000, &observed);
			step_act = cluster_pcm_lock_resource_x_bootstrap_round_step_observed_exact(
				&assertion, cluster_node_id, formation, session, caller_r4, 1, 1,
				fake_pcm_clock_us + 5000000, 5000000, fake_pcm_clock_us, 1000, 0, 0, true, true,
				false, 0, &caller, &observed, &dispatch, &terminal);
			wait_res = cluster_pcm_lock_resource_x_predecessor_wait_exact(
				&request_buf.tag, cluster_node_id, session, formation, 0,
				fake_pcm_clock_us + 5000000, 2000);
			if (inv_res != RESOURCE_X_APPLY_RECOVERY_BLOCKED
				|| step_act != RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED
				|| wait_res != RESOURCE_X_APPLY_RECOVERY_BLOCKED || fake_cv_sleep_count != sleeps)
				printf("# mismatch[%u]=%s inv=%d step=%d wait=%d sleeps_delta=%d\n", idx,
					   case_names[idx], (int)inv_res, (int)step_act, (int)wait_res,
					   fake_cv_sleep_count - sleeps);
			UT_ASSERT_EQ(inv_res, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT_EQ(step_act, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			UT_ASSERT_EQ(wait_res, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
		}
		pi_service_blocked = false;
		pi_rebuild_observation_pending = false;
	}
}

UT_TEST(test_standalone_terminal_x_waits_and_wakes_on_real_settlement_broadcast)
{
	HolderFixture f;
	ResourceXDecodedFrame dispatch, settlement;
	ResourceXCallerWitness caller = { 0 };
	ResourceXAssertion assertion;
	ResourceXReconfigToken freeze;
	ClusterPcmOwnSnapshot observed, pending_revoking, completed_quiet, mutated;
	struct StopPcmEntryLayout *entry;
	ClusterPcmResourceXBootstrapRound *round;
	ClusterPcmResourceXMasterState *state;
	HolderSleepWakeCtx wake_ctx;
	uint64 formation, session, r4_gen, saved_native_gen;
	uint8 saved_transport_refs, saved_phase;
	int sleeps;
	bool ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);

	UT_ASSERT(ok);
	if (!ok)
		return;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.block.common.logical_assertion.resource,
						HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	round = &entry->resource_x_bootstrap_round;
	state = f.master.state;
	formation = f.block.common.resource_formation;
	session = f.block.common.master_session_incarnation;
	r4_gen = f.block.body.acquire_decision.episode.r4_generation;
	UT_ASSERT(resource_x_assertion_init(&f.block.common.logical_assertion.resource, cluster_node_id,
										&assertion));

	holder_install_standalone_terminal_x(&f, entry, formation, session, r4_gen, 901);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), 902);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
	UT_ASSERT(entry->resource_x_source_drain.r4_record_generation != 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);

	/* 1. Microsecond REVOKING window while local source_drain is still active:
	 * waiting is admitted and woken by real handoff_exact wait_cv broadcast. */
	completed_quiet = state->pi_carrier.completed;
	pending_revoking = completed_quiet;
	pending_revoking.flags = PCM_OWN_FLAG_REVOKING;
	state->pi_carrier.completed = pending_revoking;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &observed),
			  RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	memset(&wake_ctx, 0, sizeof(wake_ctx));
	wake_ctx.f = &f;
	wake_ctx.entry = entry;
	wake_ctx.pending_revoking = &pending_revoking;
	wake_ctx.completed_quiet = &completed_quiet;
	wake_ctx.handoff_mode = true;
	holder_sleep_wake_ctx = &wake_ctx;
	fake_cv_watch = &entry->wait_cv;
	fake_cv_watch_broadcasts = 0;
	sleeps = fake_cv_sleep_count;
	fake_cv_sleep_hook = holder_sleep_complete_terminator;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_APPLIED);
	fake_cv_watch = NULL;
	holder_sleep_wake_ctx = NULL;
	UT_ASSERT(wake_ctx.ran);
	UT_ASSERT_EQ(wake_ctx.observed_wait_refs, 1);
	UT_ASSERT_EQ(wake_ctx.observed_lwlock_depth, 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	UT_ASSERT_EQ(state->pi_carrier.completed.flags, 0);

	/* 2. Negative physical / carrier mutations must stay fail-closed. */
	mutated = observed;
	mutated.buffer_type = BUF_TYPE_CURRENT;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &mutated),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);

	mutated = observed;
	mutated.semantic_buf_state |= BM_IO_ERROR;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &mutated),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);

	mutated = observed;
	mutated.generation = 903;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &mutated),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);

	saved_native_gen = state->holder_acquire_s_native.generation;
	state->holder_acquire_s_native.generation = 900;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &observed),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	state->holder_acquire_s_native.generation = saved_native_gen;

	saved_transport_refs = state->pi_carrier.transport_refs;
	state->pi_carrier.transport_refs = 0;
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &observed),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	state->pi_carrier.transport_refs = saved_transport_refs;

	/* 3. Concurrent progression to REQUEST_DISPATCHED returns DUPLICATE (0 sleeps),
	 * never misclassifying a completed handoff as RECOVERY_BLOCKED. */
	saved_phase = round->phase;
	round->phase = TEST_RX_BOOTSTRAP_PHASE_REQUEST_DISPATCHED;
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	round->phase = saved_phase;

	/* 4. Main settlement window: waiter sleeps on wait_cv with entry_lock
	 * released; during sleep SOURCE_SETTLEMENT_V2 parks in settlement_retry
	 * then closes TERMINAL_X_CACHED -> EMPTY and broadcasts wait_cv. */
	UT_ASSERT(holder_control_settlement(&f, &settlement, RESOURCE_X_OUTCOME_OK));
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(caller.joined_request.assertion_sequence, 0);
	UT_ASSERT_EQ(dispatch.kind, 0);
	memset(&wake_ctx, 0, sizeof(wake_ctx));
	wake_ctx.f = &f;
	wake_ctx.entry = entry;
	wake_ctx.settlement = &settlement;
	wake_ctx.handoff_mode = false;
	holder_sleep_wake_ctx = &wake_ctx;
	fake_cv_watch = &entry->wait_cv;
	fake_cv_watch_broadcasts = 0;
	sleeps = fake_cv_sleep_count;
	fake_cv_sleep_hook = holder_sleep_complete_terminator;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_APPLIED);
	fake_cv_watch = NULL;
	holder_sleep_wake_ctx = NULL;
	UT_ASSERT(wake_ctx.ran);
	UT_ASSERT_EQ(wake_ctx.observed_wait_refs, 1);
	UT_ASSERT_EQ(wake_ctx.observed_lwlock_depth, 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(round->phase, TEST_RX_BOOTSTRAP_PHASE_EMPTY);
	UT_ASSERT_EQ(round->cancelled_attempt_floor, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);

	/* Finish ACK callback and verify fresh attempt 2 dispatches cleanly. */
	holder_send_control(&f, false, true);
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(dispatch.common.assertion_sequence, 2);

	/* 5. Reconfig / R4 gate freeze terminates waiting immediately with STALE. */
	ok = holder_start_target(&f, PCM_STATE_X, PCM_STATE_X);
	UT_ASSERT(ok);
	if (!ok)
		return;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.block.common.logical_assertion.resource,
						HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	formation = f.block.common.resource_formation;
	session = f.block.common.master_session_incarnation;
	r4_gen = f.block.body.acquire_decision.episode.r4_generation;
	holder_install_standalone_terminal_x(&f, entry, formation, session, r4_gen, 901);
	HOLDER_EQ(holder_capture(&f), RESOURCE_X_APPLY_APPLIED);
	HOLDER_EQ(holder_finish(&f), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_resource_x_reconfig_cutover_begin_native_exact(&freeze));
	sleeps = fake_cv_sleep_count;
	HOLDER_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(&request_buf.tag, cluster_node_id,
																 session, formation, 0,
																 fake_pcm_clock_us + 5000000, 2000),
			  RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
}

UT_TEST(test_standalone_terminal_x_without_source_predecessor_stays_fail_closed)
{
	HolderFixture f;
	ResourceXDecodedFrame dispatch;
	ResourceXCallerWitness caller = { 0 };
	ResourceXAssertion assertion;
	ClusterPcmOwnSnapshot observed;
	struct StopPcmEntryLayout *entry;
	uint64 formation, session, r4_gen;
	bool ok = holder_stage_role(&f, PCM_STATE_X, PCM_STATE_X, 0);

	UT_ASSERT(ok);
	if (!ok)
		return;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.block.common.logical_assertion.resource,
						HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry == NULL)
		return;
	formation = f.block.common.resource_formation;
	session = f.block.common.master_session_incarnation;
	r4_gen = f.block.body.acquire_decision.episode.r4_generation;
	UT_ASSERT(resource_x_assertion_init(&f.block.common.logical_assertion.resource, cluster_node_id,
										&assertion));
	holder_install_standalone_terminal_x(&f, entry, formation, session, r4_gen, 901);

	request_buf.pcm_state = PCM_STATE_N;
	request_buf.buffer_type = BUF_TYPE_PI;
	pg_atomic_write_u64(&request_own.generation, 902);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &observed), CLUSTER_PCM_OWN_OK);
	HOLDER_EQ(cluster_pcm_lock_resource_x_bootstrap_round_invalidate_ownership_loss_exact(
				  &assertion, cluster_node_id, formation, session, r4_gen, 1, 1, 1000, &observed),
			  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT_EQ(undo_observe(&f, formation, session, 5000000, &caller, &dispatch),
				 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(strstr(fake_round_detail, "fail_branch=P6") != NULL);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.phase,
				 TEST_RX_BOOTSTRAP_PHASE_TERMINAL_X_CACHED);
}

static void test_legacy_status_is_passive_and_retires_with_original_mapping(void);
static void test_legacy_control_runs_real_holder_and_replays_only_committed_status(void);
static void test_legacy_selected_s_loan_keeps_PI_until_exact_settlement(void);

#if defined(NATIVE_HOLDER_WRITEBACK) || defined(NATIVE_MASTER_HOLDER_COMPOSITION)
int
holder_clean_fixture_main(void)
#else
int
main(void)
#endif
{
	UT_PLAN(65);
	UT_RUN(test_standalone_terminal_x_terminator_mismatch_refuses_wait_no_orphan_hang);
	UT_RUN(test_standalone_terminal_x_waits_and_wakes_on_real_settlement_broadcast);
	UT_RUN(test_standalone_terminal_x_without_source_predecessor_stays_fail_closed);
	UT_RUN(test_frozen_resident_round_requires_unissued_base_and_empty_head);
	UT_RUN(test_clean_share_empty_retry_waits);
	UT_RUN(test_clean_share_matching_pending_receipt_waits);
	UT_RUN(test_clean_share_invalid_retry_is_refused);
	UT_RUN(test_clean_share_pending_wrong_page_scn_is_refused);
	UT_RUN(test_clean_share_pending_wrong_page_crc_is_refused);
	UT_RUN(test_clean_share_pair_precedes_local_request);
	UT_RUN(test_undo_master_pending_full_pair);
	UT_RUN(test_undo_master_published_full_pair);
	UT_RUN(test_legacy_status_is_passive_and_retires_with_original_mapping);
	UT_RUN(test_legacy_selected_s_loan_keeps_PI_until_exact_settlement);
	UT_RUN(test_legacy_control_runs_real_holder_and_replays_only_committed_status);
	UT_RUN(test_legacy_control_requires_independent_local_holder_evidence);
	UT_RUN(test_holder_preempts_later_resident_x_for_compatible_S_read);
	UT_RUN(test_holder_preempts_later_resident_x_to_supply_image);
	UT_RUN(test_holder_preempts_later_resident_x_to_supply_witness);
	UT_RUN(test_holder_capture_native_downgrade_and_original_pair);
	UT_RUN(test_holder_real_busy_before_capture_keeps_one_work_until_release);
	UT_RUN(test_holder_real_busy_after_capture_preserves_exact_native_fence_and_image);
	UT_RUN(test_holder_interrupted_after_native_commit_adopts_same_downgrade_once);
	UT_RUN(test_holder_changed_memory_image_cannot_publish_native_S);
	UT_RUN(test_holder_changed_native_token_cannot_publish_or_clear_successor);
	UT_RUN(test_holder_peer_loss_after_native_prepare_aborts_only_unhanded_fence);
	UT_RUN(test_holder_storage_write_ERROR_before_shared_handoff_releases_native_fence_and_pins);
	UT_RUN(test_holder_compatible_S_captures_resident_current_without_disk_read);
	UT_RUN(test_holder_S_storage_unavailable_does_not_replace_resident_current);
	UT_RUN(test_holder_S_current_checksum_is_not_a_disk_checksum);
	UT_RUN(test_holder_S_missing_current_floor_cannot_refresh_from_newer_disk);
	UT_RUN(test_holder_S_current_keeps_exact_identity_shape_and_IO_refusals);
	UT_RUN(test_holder_S_content_busy_waits_same_service_without_reading_disk);
	UT_RUN(test_holder_read_downgrade_preserves_active_data_and_locker_slots);
	UT_RUN(test_holder_real_full_ring_keeps_immutable_pair_and_both_send_owners);
	UT_RUN(test_holder_real_transport_failure_rearms_same_payload_and_success_keeps_semantic_debt);
	UT_RUN(test_holder_shared_work_retires_only_after_real_native_publish);
	UT_RUN(test_holder_stale_master_before_capture_never_reserves_native);
	UT_RUN(test_holder_captured_bytes_and_real_native_ACK_reach_original_master);
	UT_RUN(test_holder_X_to_N_real_native_PI_handoff);
	UT_RUN(test_holder_X_to_N_active_data_handoff);
	UT_RUN(test_holder_X_to_N_active_locker_handoff);
	UT_RUN(test_holder_S_to_N_real_native_PI_handoff);
	UT_RUN(test_holder_N_busy_preserves_same_service_until_content_or_IO_event);
	UT_RUN(test_holder_N_interrupted_after_native_commit_adopts_once);
	UT_RUN(test_holder_N_published_pair_keeps_native_fence_when_handoff_busy);
	UT_RUN(test_holder_N_interrupted_after_native_fence_release_rejoins_same_receipt);
	UT_RUN(test_holder_N_handoff_never_releases_successor_token_or_generation);
	UT_RUN(test_holder_N_work_completion_cannot_retire_unpublished_native_responsibility);
	UT_RUN(test_holder_N_transport_backpressure_and_callbacks_do_not_retire_PI);
	UT_RUN(test_holder_N_finish_storage_ERROR_preserves_pair_fence_and_dirty_page);
	UT_RUN(test_other_S_holder_real_native_N_emits_only_two_control_witnesses);
	UT_RUN(test_other_S_holder_busy_keeps_original_native_fence_until_event);
	UT_RUN(test_other_S_holder_retains_exact_quiet_native_receipt);
	UT_RUN(test_other_S_holder_settlement_waits_real_work_and_both_callbacks);
	UT_RUN(test_other_S_holder_old_settlement_does_not_touch_reused_native_descriptor);
	UT_RUN(test_other_S_holder_interruption_rejoins_only_original_native_receipt);
	UT_RUN(test_other_S_holder_corrupt_receipt_cannot_release_native_fence);
	UT_RUN(test_holder_all_roles_domain_loss_before_native_prepare);
	UT_RUN(test_holder_all_roles_domain_loss_aborts_only_unhanded_prepare);
	UT_RUN(test_holder_all_roles_unknown_observation_waits_original_service_event);
	UT_RUN(test_holder_all_roles_storage_ERROR_keeps_shared_service);
	UT_RUN(test_holder_all_roles_interrupted_native_publish_rejoins_once);
	UT_RUN(test_holder_all_roles_wrong_native_identity_retains_shared_pair);
	UT_RUN(test_holder_all_roles_frozen_callbacks_keep_native_and_semantic_debt);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

/* Only authenticated membership and the physical ring are fixture leaves.
 * The production v1 handler stages a real encoded STATUS and mutates the
 * original BufferDesc and E; a repeated BLOCK has no image or grant. */
static int legacy_staged, legacy_published, legacy_replayed;
static bool legacy_stage_busy;
static uint64 legacy_before, legacy_after;

static ClusterPcmOwnResult
legacy_stage(int worker, uint32 master, const void *payload, uint16 len,
			 const ClusterPcmOwnSnapshot *revoking, ClusterLmsRemoteSStatusHandle *handle)
{
	ResourceXDecodedFrame status;
	ResourceXWireReject reject;
	UT_ASSERT_EQ(worker, 0);
	UT_ASSERT_EQ(master, 0);
	UT_ASSERT_EQ(revoking->flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCKED_TO_N, payload, len, &status,
											 &reject));
	UT_ASSERT_EQ(status.common.outcome, RESOURCE_X_OUTCOME_OK);
	if (legacy_stage_busy)
		return CLUSTER_PCM_OWN_BUSY;
	legacy_staged++;
	handle->reservation_token = revoking->reservation_token;
	return CLUSTER_PCM_OWN_OK;
}

static ClusterPcmOwnResult
legacy_publish(const ClusterLmsRemoteSStatusHandle *handle, const ClusterPcmOwnSnapshot *n)
{
	UT_ASSERT_EQ(handle->reservation_token, n->reservation_token);
	UT_ASSERT_EQ(n->flags, 0);
	UT_ASSERT_EQ(n->pcm_state, PCM_STATE_N);
	legacy_published++;
	return CLUSTER_PCM_OWN_OK;
}
#define cluster_gcs_lookup_master(tag) 0
#define cluster_lms_workers 1
#define cluster_lms_shard_for_tag(tag, workers) 0
#define gcs_block_resource_x_remote_s_authority_result_exact(block, master, connection, admission) \
	(holder_peer_result(admission, master, connection))
#define gcs_block_resource_x_first_failure_from_block(evidence, ...)                               \
	memset(evidence, 0, sizeof(*(evidence)))
#define gcs_block_resource_x_first_failure_record(evidence)                                        \
	do {                                                                                           \
		legacy_before = (evidence)->buffer_generation_before;                                      \
		legacy_after = (evidence)->buffer_generation_after;                                        \
	} while (0)
#define gcs_block_resource_x_failure_decision_apply(decision) ((void)(decision))
#define cluster_lms_outbound_stage_resource_x_remote_s_status_exact legacy_stage
#define cluster_lms_outbound_publish_resource_x_remote_s_status_exact legacy_publish
#define cluster_lms_outbound_cancel_resource_x_remote_s_status_exact(handle) CLUSTER_PCM_OWN_OK
#define cluster_lms_outbound_enqueue_cap_bound(worker, type, dest, payload, length, required,      \
											   connection)                                         \
	(++legacy_replayed > 0)
#define cluster_qvotec_get_self_incarnation()                                                      \
	request_entry()->resource_x_bootstrap_round.acquire_intent.requester_incarnation
#define LWLockConditionalAcquire holder_conditional
#define LWLockRelease holder_lock_release
#include "test_cluster_native_control_s.inc"
#undef LWLockRelease
#undef LWLockConditionalAcquire
#undef cluster_qvotec_get_self_incarnation
#undef cluster_lms_outbound_enqueue_cap_bound
#undef cluster_lms_outbound_cancel_resource_x_remote_s_status_exact
#undef cluster_lms_outbound_publish_resource_x_remote_s_status_exact
#undef cluster_lms_outbound_stage_resource_x_remote_s_status_exact
#undef gcs_block_resource_x_failure_decision_apply
#undef gcs_block_resource_x_first_failure_record
#undef gcs_block_resource_x_first_failure_from_block
#undef gcs_block_resource_x_remote_s_authority_result_exact
#undef cluster_lms_shard_for_tag
#undef cluster_lms_workers
#undef cluster_gcs_lookup_master

static void
test_legacy_control_runs_real_holder_and_replays_only_committed_status(void)
{
	HolderFixture f;
	ClusterGcsFirstFill later = { 0 };
	ResourceXDecodedFrame v1 = { 0 }, decoded;
	ResourceXWireReject reject;
	ClusterPcmOwnSnapshot receipt;
	uint8 bytes[RESOURCE_X_CONTROL_V1_BYTES];
	uint16 len;
	uint32 header;
	uint64 token;
	ResourceXApplyResult result;
	if (!holder_stage_role(&f, PCM_STATE_S, PCM_STATE_X, 2)) {
		UT_ASSERT(false);
		return;
	}
	header = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, request_base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	cluster_shared_catalog = true;
	MyBackendType = B_BACKEND;
	MyProc = &request_proc;
	request_prepared.common.logical_assertion.resource = request_buf.tag;
	ordinary_active = &later;
	ordinary_master_session = f.block.common.master_session_incarnation;
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, token,
												 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, &later),
				 RESOURCE_X_APPLY_APPLIED);
	v1.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	v1.payload_bytes = RESOURCE_X_CONTROL_V1_BYTES;
	v1.common = f.block.common;
	v1.common.observed_mode = PCM_STATE_S;
	v1.common.target_mode = PCM_STATE_N;
	v1.common.source_candidate = v1.common.retain_pi_if_dirty = v1.common.flags = 0;
	v1.common.authority_generation = v1.common.base_authority_generation;
	v1.common.sender_connection_generation = 917;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &v1, bytes, sizeof(bytes),
											 &len, &reject));
	UT_ASSERT(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, len, &decoded, &reject));
	UT_ASSERT(!decoded.has_acquire_decision);
	printf("# bounded v1 status bytes %zu master state %zu\n", sizeof(ClusterPcmControlSStatus),
		   sizeof(ClusterPcmResourceXMasterState));
	legacy_staged = legacy_published = legacy_replayed = 0;
	MyBackendType = B_LMS;
	/* A busy content lock ends the loan attempt before a second snapshot. */
	holder_content_busy = true;
	legacy_after = UINT64_MAX;
	result = gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&decoded, 0, 61, 77,
																   &request_admission);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(legacy_before, request_base.generation);
	UT_ASSERT_EQ(legacy_after, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	holder_content_busy = false;
	legacy_stage_busy = true;
	result = gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&decoded, 0, 61, 77,
																   &request_admission);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token);
	legacy_stage_busy = false;
	result = gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&decoded, 0, 61, 77,
																   &request_admission);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(legacy_staged, 1);
	UT_ASSERT_EQ(legacy_published, 1);
	UT_ASSERT_EQ(legacy_replayed, 0);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_CURRENT);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(&later.observation,
																		  &later.episode, &receipt),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(receipt.generation, request_base.generation + 1);
	UT_ASSERT_EQ(receipt.reservation_token, token);
	decoded.common.assertion_sequence++;
	UT_ASSERT_EQ(gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&decoded, 0, 61, 77,
																	   &request_admission),
				 RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(legacy_replayed, 0);
	decoded.common.assertion_sequence--;
	UT_ASSERT_EQ(gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&decoded, 0, 61, 77,
																	   &request_admission),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(legacy_replayed, 1);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(0), receipt.generation);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
}

static void
legacy_selected_s_loan(void (*after_publish)(const ClusterGcsFirstFill *,
											 const ResourceXDecodedFrame *,
											 ClusterPcmResourceXMasterState *))
{
	HolderFixture f;
	ClusterGcsFirstFill later = { 0 };
	ResourceXDecodedFrame block = { 0 }, image, status, settlement, loan;
	ResourceXDecodedAcquireIntent ep;
	ResourceXSourceSettlementPlan plan;
	ResourceXSourceSettlementCommitObservation obs;
	ClusterPcmOwnSnapshot pending, prepared, pi, quiet;
	ClusterPcmOwnSourcePrepareRefusal refusal;
	ClusterPageWalBindingV1 wal;
	ClusterPcmOwnFinishRefusal finish_refusal;
	PGAlignedBlock page;
	XLogRecPtr lsn;
	uint64 scn, token;
	uint32 h;
	ResourceXApplyResult result;
	ResourceXIntentSlot si, ii;
	uint8 sbuf[RESOURCE_X_PROOF_V1_BYTES], ibuf[RESOURCE_X_IMAGE_V2_BYTES];
	if (!holder_stage_role(&f, PCM_STATE_S, PCM_STATE_X, 2)) {
		UT_ASSERT(false);
		return;
	}
	h = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, request_base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(&request_buf, &pending);
	UnlockBufHdr(&request_buf, h);
	MyBackendType = B_BACKEND;
	MyProc = &request_proc;
	cluster_shared_catalog = true;
	request_prepared.common.logical_assertion.resource = request_buf.tag;
	ordinary_active = &later;
	ordinary_master_session = f.block.common.master_session_incarnation;
	UT_ASSERT_EQ(cluster_gcs_block_acquire_begin(&request_buf, &request_base, token,
												 RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_X, &later),
				 RESOURCE_X_APPLY_APPLIED);
	block.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	block.payload_bytes = RESOURCE_X_CONTROL_V1_BYTES;
	block.common = f.block.common;
	block.common.target_mode = PCM_STATE_N;
	block.common.observed_mode = PCM_STATE_S;
	block.common.source_candidate = block.common.retain_pi_if_dirty = 1;
	block.common.flags = RESOURCE_X_COMMON_FLAG_AUTHORITY_WITH_IMAGE;
	block.common.authority_generation = block.common.base_authority_generation + 3;
	block.common.sender_connection_generation = 917;
	MyBackendType = B_LMS;
	result = cluster_pcm_lock_resource_x_control_s_loan_exact(
		&block, 0, 77, 62, later.episode.requester_incarnation, 0, &pending, &ep);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
	result = cluster_pcm_lock_resource_x_control_s_loan_exact(
		&block, 0, 77, 61, later.episode.requester_incarnation + 1, 0, &pending, &ep);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_BAD_STATE);
	block.common.observed_mode = PCM_STATE_X;
	result = cluster_pcm_lock_resource_x_control_s_loan_exact(
		&block, 0, 77, 61, later.episode.requester_incarnation, 0, &pending, &ep);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_INVALID);
	block.common.observed_mode = PCM_STATE_S;
	pi = pending;
	pi.pcm_state = PCM_STATE_N;
	pi.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_control_s_loan_exact(
					 &block, 0, 77, 61, later.episode.requester_incarnation, 0, &pi, &ep),
				 RESOURCE_X_APPLY_INVALID);
	result = cluster_pcm_lock_resource_x_control_s_loan_exact(
		&block, 0, 77, 61, later.episode.requester_incarnation, 0, &pending, &ep);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(gcs_block_resource_x_control_s_prepare(&block, &ep, &request_buf, &pending,
														&prepared, page.data, &lsn, &scn, &refusal,
														&wal),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(prepared.flags, PCM_OWN_FLAG_REVOKING);
	if (!gcs_block_pcm_x_resource_x_build_source_frames(&block, &prepared, page.data, lsn, scn,
														&wal, 83, ep.requester_incarnation,
														PCM_STATE_S, &status, &image)) {
		UT_ASSERT(false);
		return;
	}
	result = cluster_pcm_lock_resource_x_block_to_n_prepared_s_source_exact(
		&block, 0, &status, &image, &prepared, 0, 77, lsn, scn,
		image.body.image_envelope.page_checksum);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_finish_revoke_retain(&request_buf, &prepared, lsn, &pi,
															 &finish_refusal, NULL),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(pi.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(pi.buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_pair_publish_exact(
					 &block.common.logical_assertion, block.common.assertion_sequence, 0,
					 block.common.master_session_incarnation),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_intent_snapshot_exact(
					 &block.common.logical_assertion, &si, sbuf, sizeof(sbuf)),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_image_intent_snapshot_exact(
					 &block.common.logical_assertion, &ii, ibuf, sizeof(ibuf)),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_exact(&si, 105),
				 RESOURCE_X_INTENT_STAGED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&si));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_exact(&ii, 106),
				 RESOURCE_X_INTENT_STAGED);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&ii));
	{
		ResourceXWireReject reject;
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCKED_TO_N, sbuf,
												 si.payload_bytes, &settlement, &reject));
	}
	settlement.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	settlement.common.observed_mode = PCM_STATE_N;
	settlement.common.target_mode = PCM_STATE_N;
	settlement.common.source_candidate = settlement.common.retain_pi_if_dirty = 1;
	settlement.common.authority_generation = block.common.authority_generation;
	settlement.common.sender_connection_generation = 61;
	settlement.common.outcome = RESOURCE_X_OUTCOME_NONE;
	settlement.common.flags = 0;
	if (after_publish != NULL) {
		after_publish(&later, &settlement, f.master.state);
		return;
	}
	result = cluster_pcm_lock_resource_x_source_settlement_prepare_observed_exact(&settlement, 0,
																				  &plan, &obs);
	if (result != RESOURCE_X_APPLY_APPLIED)
		printf("# settlement prepare stage %d mask %u phase %d\n", obs.commit_stage,
			   obs.mismatch_mask, obs.current_round_phase);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_control_s_source_plan_exact(&plan, &loan, &ep),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(gcs_block_resource_x_control_s_release(&plan, &ep, &quiet), CLUSTER_PCM_OWN_OK);
	{
		ClusterPcmOwnSnapshot retried;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_control_s_source_plan_exact(&plan, &loan, &ep),
					 RESOURCE_X_APPLY_APPLIED);
		/* A different returned token cannot certify this interrupted release. */
		h = request_header_lock(&request_buf);
		pg_atomic_write_u64(&request_own.reservation_token, token + 2);
		UnlockBufHdr(&request_buf, h);
		UT_ASSERT_EQ(gcs_block_resource_x_control_s_release(&plan, &ep, &retried),
					 CLUSTER_PCM_OWN_STALE);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 2);
		h = request_header_lock(&request_buf);
		pg_atomic_write_u64(&request_own.reservation_token, token + 1);
		UnlockBufHdr(&request_buf, h);
		UT_ASSERT_EQ(gcs_block_resource_x_control_s_release(&plan, &ep, &retried),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT(cluster_pcm_own_snapshot_equal_exact(&retried, &quiet));
		UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
	}

	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_control_s_loan_end_exact(&loan, &ep, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_settlement_commit_exact(&settlement, 0, &plan, &obs),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_preempted_base_exact(&later.observation,
																		  &later.episode, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(0), token + 1);
}

static void
test_legacy_selected_s_loan_keeps_PI_until_exact_settlement(void)
{
	legacy_selected_s_loan(NULL);
}

static void
test_legacy_status_is_passive_and_retires_with_original_mapping(void)
{
	HolderFixture f;
	ResourceXDecodedFrame block = { 0 };
	ClusterPcmOwnSnapshot quiet;
	ResourceXApplyResult applied;
	PcmRetireRefusal why;
	uint64 binding;
	BufferTag tag, other;
	uint32 h;
	const char *reason = NULL;
	int32 before_stop, after_stop;
	if (!holder_stage_role(&f, PCM_STATE_S, PCM_STATE_X, 2)) {
		UT_ASSERT(false);
		return;
	}
	tag = request_buf.tag;
	other = tag;
	other.blockNum++;
	request_prepared.common.logical_assertion.resource = tag;
	legacy_staged = legacy_replayed = legacy_published = 0;
	legacy_stage_busy = false;
	MyBackendType = B_LMS;
	block.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	block.payload_bytes = RESOURCE_X_CONTROL_V1_BYTES;
	block.common = f.block.common;
	block.common.observed_mode = PCM_STATE_S;
	block.common.target_mode = PCM_STATE_N;
	block.common.source_candidate = block.common.retain_pi_if_dirty = block.common.flags = 0;
	block.common.authority_generation = block.common.base_authority_generation;
	block.common.sender_connection_generation = 917;
	IsUnderPostmaster = true;
	cluster_enabled = true;
	before_stop = cluster_pcm_normal_stop_poll(false, NULL, NULL, &reason);
	applied = gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&block, 0, 61, 77,
																	&request_admission);
	UT_ASSERT_EQ(applied, RESOURCE_X_APPLY_APPLIED);
	if (applied != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(legacy_published, 1);
	UT_ASSERT_EQ(legacy_replayed, 0);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_snapshot(&request_buf, &quiet), CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(quiet.flags, 0);
	UT_ASSERT_EQ(quiet.pcm_state, PCM_STATE_N);
	binding = request_entry()->binding_generation;
	after_stop = cluster_pcm_normal_stop_poll(false, NULL, NULL, &reason);
	UT_ASSERT_EQ(before_stop, CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(after_stop, before_stop);
	UT_ASSERT(cluster_bufmgr_pcm_control_s_receipt_resident(&tag, 0, quiet.generation));
	UT_ASSERT(!pcm_entry_retire_classify_exact(&tag, binding, &why));
	UT_ASSERT_EQ(why, PCM_RETIRE_REFUSAL_RETAINED_PAIR_PRESENT);
	UT_ASSERT_EQ(gcs_block_pcm_x_resource_x_remote_s_holder_block_to_n(&block, 0, 61, 77,
																	   &request_admission),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(legacy_replayed, 1);
	h = request_header_lock(&request_buf);
	request_buf.tag = other;
	UnlockBufHdr(&request_buf, h);
	UT_ASSERT(!cluster_bufmgr_pcm_control_s_receipt_resident(&tag, 0, quiet.generation));
	UT_ASSERT(pcm_entry_retire_classify_exact(&tag, binding, &why));
	UT_ASSERT(pcm_entry_try_retire_exact(&tag, binding, PCM_RETIRE_REASON_BOUNDED_RECLAIM));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_control_s_status_exact(&block, 0, 77, 61, 0, &quiet,
																	RESOURCE_X_CONTROL_S_REPLAY),
				 RESOURCE_X_APPLY_NOT_FOUND);
}

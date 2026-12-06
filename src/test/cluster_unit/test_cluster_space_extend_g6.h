/*-------------------------------------------------------------------------
 *
 * test_cluster_space_extend_g6.h
 *	  Test space extension and rollback.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_space_extend_g6.h
 *
 * NOTES
 *	  Execute the complete native extension and the isolated legacy
 *	  rollback. The native ownership sidecar and both sides of the local
 *	  rollback are real. Mapping, the master release, kernel IO and owner
 *	  scheduling are boundaries.
 *
 *-------------------------------------------------------------------------
 */
static ClusterPcmOwnEntry g6_owners[2];
static LWLock g6_partition;
static bool g6_partition_held;
static unsigned g6_pins[2], g6_waits, g6_insertions, g6_master_releases;
static uint64 g6_revoke_token;
static ClusterPcmOwnSnapshot g6_original_grant;
static unsigned g6_grant_completions, g6_gate_calls, g6_busy_reports;
static int g6_sqlstate;
static ClusterPcmOwnSnapshot g6_input_base;
static uint64 g6_input_token;
static uint8 g6_input_mode;
static unsigned g6_input_publications, g6_extension_io_starts;
static PGAlignedBlock g6_input_image;
static bool g6_unexpected_data;
static void g6_publish_prior_input(BufferDesc *buf);
static BufferTag g6_original_tag;
volatile uint32 CritSectionCount;
int NBuffers = 2;
BufferUsage pgBufferUsage;

static uint32
g6_header(BufferDesc *buf)
{
	uint32 state = pg_atomic_fetch_or_u32(&buf->state, BM_LOCKED);

	UT_ASSERT((state & BM_LOCKED) == 0);
	return state | BM_LOCKED;
}

static bool
g6_acquire(LWLock *lock, LWLockMode mode)
{
	if (lock != &g6_partition)
		return LWLockAcquire(lock, mode);
	UT_ASSERT(!g6_partition_held && mode == LW_EXCLUSIVE);
	g6_partition_held = true;
	return true;
}

static void
g6_release(LWLock *lock)
{
	if (lock != &g6_partition) {
		LWLockRelease(lock);
		return;
	}
	UT_ASSERT(g6_partition_held);
	g6_partition_held = false;
}

static int
g6_insert(const BufferTag *tag, int victim)
{
	UT_ASSERT(g6_partition_held && g6_pins[victim] == 1);
	UT_ASSERT(BufferTagsEqual(tag, &g6_original_tag));
	UT_ASSERT_EQ(victim, 0);
	g6_insertions++;
	return 1;
}

static void
g6_unpin(BufferDesc *buf)
{
	int id = buf->buf_id;

	UT_ASSERT(g6_pins[id] > 0);
	if (g6_pins[id] > 0) {
		g6_pins[id]--;
		pg_atomic_fetch_sub_u32(&buf->state, BUF_REFCOUNT_ONE);
	}
}

static bool
g6_start_io(BufferDesc *buf, bool input)
{
	uint32 state = g6_header(buf);

	UT_ASSERT(!g6_partition_held && input);
	UT_ASSERT_EQ(g6_pins[buf->buf_id], 1);
	if ((state & BM_IO_IN_PROGRESS) && g6_input_mode != PCM_STATE_N && !g6_input_publications) {
		/* The original input owner completes while StartBufferIO waits.
		 * Its valid image makes this call return false in the backend. */
		UnlockBufHdr(buf, state);
		g6_publish_prior_input(buf);
		return false;
	}
	UT_ASSERT((state & (BM_VALID | BM_IO_IN_PROGRESS)) == 0);
	g6_extension_io_starts++;
	UnlockBufHdr(buf, state | BM_IO_IN_PROGRESS);
	return true;
}

static void
g6_finish_io(BufferDesc *buf, bool dirty, uint32 flags)
{
	uint32 state = g6_header(buf);

	UT_ASSERT(!dirty && flags == BM_VALID && (state & BM_IO_IN_PROGRESS));
	UnlockBufHdr(buf, (state & ~BM_IO_IN_PROGRESS) | flags);
	init_completed++;
}

/* The scheduler drives the original owner only at a registered slot CV.
 * A timeout or retry helper cannot manufacture a successful wake. */
static ConditionVariableMinimallyPadded g6_cvs[2];
ConditionVariableMinimallyPadded *BufferIOCVArray = g6_cvs;
static ConditionVariable *g6_registered;
static unsigned g6_prepares, g6_sleeps, g6_broadcasts, g6_cancels;
static bool g6_complete_on_prepare, g6_replace_after_abort, g6_cancel_wait, g6_commit_x;
static ClusterPcmOwnSnapshot g6_grant_base, g6_revoking;
static void g6_complete_original(void);
static bool g6_check_begin_after_io, g6_freeze_at_wait, g6_thaw_before_enroll;
static unsigned g6_gate_samples;
static uint32 g6_wait_event;
static ResourceXGateSnapshot g6_gate_state;
static bool
g6_gate_snapshot(ResourceXGateSnapshot *snapshot)
{
	if (++g6_gate_samples == 2 && g6_thaw_before_enroll) {
		g6_gate_state.formation++;
		g6_gate_state.freeze_generation++;
	}
	*snapshot = g6_gate_state;
	return true;
}
static ClusterPcmOwnSnapshot g6_valid_before_io;
static void g6_remember_io(Buffer buffer);

void
ConditionVariablePrepareToSleep(ConditionVariable *cv)
{
	UT_ASSERT(cv == &g6_cvs[1].cv && g6_registered == NULL);
	UT_ASSERT_EQ(pg_atomic_read_u32(&descriptors[1].bufferdesc.state) & BM_LOCKED, 0);
	g6_registered = cv;
	g6_prepares++;
	if (g6_complete_on_prepare)
		g6_complete_original();
}

void
ConditionVariableBroadcast(ConditionVariable *cv)
{
	UT_ASSERT_EQ(pg_atomic_read_u32(&descriptors[1].bufferdesc.state) & BM_LOCKED, 0);
	if (g6_registered != NULL) {
		UT_ASSERT(cv == g6_registered);
		UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
		g6_broadcasts++;
		MyLatch->is_set = true;
	}
}

bool
ConditionVariableCancelSleep(void)
{
	if (g6_registered == NULL)
		return false;
	g6_registered = NULL;
	g6_cancels++;
	return true;
}

static int
g6_wait_latch(Latch *latch, int events, long timeout, uint32 event)
{
	UT_ASSERT(latch == MyLatch && g6_registered == &g6_cvs[1].cv);
	UT_ASSERT_EQ(events, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_NATIVE_SLOT);
	UT_ASSERT_EQ(g6_wait_event, event);
	if (++g6_sleeps > 1 || g6_cancel_wait)
		pg_re_throw();
	if (g6_freeze_at_wait) {
		/* The gate publisher selects this wait event and sets the process
		 * latch. The slot itself has not changed and issues no CV signal. */
		g6_gate_state.phase = RESOURCE_X_GATE_FROZEN;
		latch->is_set = true;
	} else {
		g6_complete_original();
		UT_ASSERT_EQ(g6_broadcasts, 1);
	}
	UT_ASSERT(latch->is_set);
	return WL_LATCH_SET;
}

static bool
g6_wait(LWLock *lock, int id, uint32 index, bool *refused, int branch, const char *predicate,
		uint64 value, uint64 request)
{
	/* A naked GP/RV is retired by its owner on the per-slot CV. */
	g6_waits++;
	pg_re_throw();
}

static void
g6_master_release(BufferDesc *buf, PcmLockMode mode)
{
	UT_ASSERT(BufferTagsEqual(&buf->tag, &g6_original_tag));
	UT_ASSERT_EQ(mode, PCM_LOCK_MODE_X);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & BM_LOCKED, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(buf->buf_id), PCM_OWN_FLAG_GRANT_PENDING);
	g6_master_releases++;
}

/* Stop at the grant boundary. Proving that the arm was consumed for the
 * exact mapped page gives this test no authority to publish X or finish IO. */
static bool g6_gate_boundary(BufferDesc *buf, ClusterPcmDirectInitKind kind,
							 ClusterPcmDirectInitProof *proof, bool *pin_replaced);
static void
g6_metric(PcmRxMetric metric)
{
	if (metric == PCM_RX_RESERVATION_CONFLICT)
		g6_busy_reports++;
}

#undef elog
#undef ereport
#define elog(level, ...)                                                                           \
	do {                                                                                           \
		if ((level) >= ERROR)                                                                      \
			pg_re_throw();                                                                         \
	} while (0)
#define ereport(level, actions)                                                                    \
	do {                                                                                           \
		if ((level) >= ERROR) {                                                                    \
			(void)(actions);                                                                       \
			pg_re_throw();                                                                         \
		}                                                                                          \
	} while (0)
#define errcode(code) (g6_sqlstate = (code))
#define errmsg(format, ...)                                                                        \
	((void)(g6_unexpected_data                                                                     \
			= strcmp(format, "unexpected data beyond EOF in block %u of relation %s") == 0))
#define errdetail(...) ((void)0)
#define errhint(...) ((void)0)
#define cluster_pcm_lock_resource_x_gate_snapshot g6_gate_snapshot
#define cluster_pcm_lock_check_shutdown_wait() ((void)0)
#define cluster_bufmgr_resident_wait_now() ((uint64)0)
#define ResourceOwnerHasBufferIO(owner, buf) false
#define WaitLatch g6_wait_latch
#undef CHECK_FOR_INTERRUPTS
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define pgstat_report_wait_start(event) (g6_wait_event = (event))
#define pgstat_report_wait_end() (g6_wait_event = 0)
#define LockBufHdr g6_header
#define cluster_pcm_lock_release_buffer_for_eviction g6_master_release
#define BufTableHashCode(tag) (0U)
#define BufMappingPartitionLock(hash) ((void)(hash), &g6_partition)
#define BufTableInsert(tag, hash, victim) ((void)(hash), g6_insert(tag, victim))
#define LWLockAcquire g6_acquire
#define LWLockRelease g6_release
#define ResourceOwnerEnlargeBufferIOs(owner) ((void)0)
#define ResourceOwnerRememberBufferIO(owner, buffer) g6_remember_io(buffer)
#define StartBufferIO g6_start_io
#define TerminateBufferIO g6_finish_io
#undef UnpinBuffer
#define UnpinBuffer g6_unpin
#define PinBufferForLookup(buf, strategy)                                                          \
	(g6_pins[(buf)->buf_id]++,                                                                     \
	 (pg_atomic_fetch_add_u32(&(buf)->state, BUF_REFCOUNT_ONE) & BM_VALID)                         \
		 ? PIN_BUFFER_LOOKUP_VALID                                                                 \
		 : PIN_BUFFER_LOOKUP_INVALID)
#define cluster_bufmgr_resource_x_wait_retry g6_wait
#define pgstat_prepare_io_time() ((instr_time){ 0 })
#define pgstat_count_io_op_time(object, context, operation, start, count)                          \
	((void)(context), (void)(start))
#define GetPrivateRefCount(buffer) (g6_pins[(buffer) - 1])
#define cluster_pcm_is_active() true
#define cluster_bufmgr_should_pcm_track(buf) cluster_pcm_x_buffer_tag_tracked(&(buf)->tag, false)
#define cluster_pcm_rx_metric_note g6_metric
#define cluster_grd_inc_block_path_failclosed() ((void)0)
#define cluster_bufmgr_pcm_arm_direct_init g6_product_arm
#define cluster_bufmgr_pcm_gate_direct_init g6_gate_boundary
#define ExtendBufferedRelSharedInternal g6_extend_internal
#define ExtendBufferedRelShared g6_extend
#include "test_cluster_space_extend_g6.inc"
#undef ExtendBufferedRelShared
#undef ExtendBufferedRelSharedInternal

static void
g6_remember_io(Buffer buffer)
{
	BufferDesc *buf = GetBufferDescriptor(buffer - 1);
	ClusterPcmOwnSnapshot input;
	uint64 token;
	uint32 state;
	ClusterPcmOwnResult result;

	UT_ASSERT_EQ(buffer, 2);
	g6_extension_io_starts++;
	if (!g6_check_begin_after_io)
		return;

	/* The resident installer took its snapshot before the collision. Run
	 * its actual header-locked begin just after the extension claimed IO. */
	state = g6_header(buf);
	cluster_pcm_own_snapshot_post_state_locked(buf, state, &input);
	UnlockBufHdr(buf, state);
	UT_ASSERT_EQ(input.semantic_buf_state, BM_TAG_VALID | BM_IO_IN_PROGRESS);
	UT_ASSERT_EQ(g6_valid_before_io.semantic_buf_state, BM_TAG_VALID | BM_VALID);
	result = cluster_bufmgr_pcm_own_begin_x_reservation(buf, &g6_valid_before_io, &token);
	UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_STALE);
	UT_ASSERT_EQ(token, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	if (result == CLUSTER_PCM_OWN_OK)
		(void)cluster_pcm_own_abort_grant_reservation(buf, &g6_valid_before_io, token);

	/* The original input owner's observation still describes its own
	 * episode. Return the test grant through its exact abort before IO ends. */
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_begin_x_reservation(buf, &input, &token),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(token, g6_valid_before_io.reservation_token + 1);
	UT_ASSERT_EQ(cluster_pcm_own_abort_grant_reservation(buf, &input, token), CLUSTER_PCM_OWN_OK);
}

static void
g6_complete_original(void)
{
	BufferDesc *buf = &descriptors[1].bufferdesc;
	ClusterPcmOwnResult result;

	UT_ASSERT(g6_registered == BufferDescriptorGetIOCV(buf));
	UT_ASSERT(!g6_partition_held && !hw_held && local_lock && owner_live && owner_armed);
	UT_ASSERT(!LWLockHeldByMe(BufferDescriptorGetContentLock(buf)));
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_LOCKED | BM_IO_IN_PROGRESS), 0);
	UT_ASSERT_EQ(zero_blocks + owner_materialized, 0);
	if (g6_revoke_token != 0) {
		result = cluster_bufmgr_pcm_own_abort_n_revoke(buf, &g6_revoking);
		g6_revoke_token = 0;
	} else if (g6_commit_x) {
		uint64 generation = 0;
		result = cluster_pcm_own_finish_grant_reservation(buf, &g6_grant_base,
														  g6_original_grant.reservation_token,
														  PCM_STATE_X, true, &generation, NULL);
		UT_ASSERT_EQ(generation, g6_grant_base.generation + 1);
	} else {
		result = cluster_pcm_own_abort_grant_reservation(buf, &g6_grant_base,
														 g6_original_grant.reservation_token);
		g6_grant_completions++;
	}
	UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_OK);
	if (result != CLUSTER_PCM_OWN_OK)
		pg_re_throw();
	if (g6_replace_after_abort) {
		uint64 token;
		uint32 state = g6_header(buf);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, g6_revoking.generation,
															 PCM_OWN_FLAG_GRANT_PENDING, &token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT(token > g6_revoking.reservation_token);
		UnlockBufHdr(buf, state);
	}
}

static void
g6_publish_prior_input(BufferDesc *buf)
{
	uint64 generation;
	uint32 state;
	ClusterPcmOwnResult result;

	UT_ASSERT_EQ(zero_blocks + owner_materialized + g6_extension_io_starts, 0);
	UT_ASSERT(BufferTagsEqual(&buf->tag, &g6_input_base.tag));
	memcpy(BufHdrGetBlock(buf), g6_input_image.data, BLCKSZ);
	result = cluster_pcm_own_finish_grant_reservation(buf, &g6_input_base, g6_input_token,
													  g6_input_mode, g6_input_mode == PCM_STATE_X,
													  &generation, NULL);
	UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_OK);
	if (result != CLUSTER_PCM_OWN_OK)
		pg_re_throw();
	UT_ASSERT_EQ(generation, g6_input_base.generation + 1);
	state = g6_header(buf);
	UT_ASSERT_EQ(state & (BM_IO_IN_PROGRESS | BM_VALID), BM_IO_IN_PROGRESS);
	UnlockBufHdr(buf, (state & ~BM_IO_IN_PROGRESS) | BM_VALID);
	g6_input_publications++;
}

static bool
g6_gate_boundary(BufferDesc *buf, ClusterPcmDirectInitKind kind, ClusterPcmDirectInitProof *proof,
				 bool *pin_replaced)
{
	ClusterPcmDirectInitSnapshot observed;
	uint32 state = g6_header(buf);
	ClusterPcmOwnResult result;

	UT_ASSERT_EQ(kind, CLUSTER_PCM_DIRECT_INIT_EXTEND);
	UT_ASSERT(proof != NULL && proof->armed);
	cluster_bufmgr_pcm_direct_init_snapshot_locked(buf, state, PageIsNew((Page)BufHdrGetBlock(buf)),
												   &observed);
	result = cluster_pcm_direct_init_proof_consume(kind, &observed, proof);
	UnlockBufHdr(buf, state);
	UT_ASSERT_EQ(result, CLUSTER_PCM_OWN_OK);
	UT_ASSERT(BufferTagsEqual(&observed.tag, &g6_original_grant.tag));
	UT_ASSERT_EQ(observed.generation, g6_original_grant.generation);
	UT_ASSERT_EQ(observed.reservation_token, g6_original_grant.reservation_token);
	UT_ASSERT_EQ(observed.flags, 0);
	g6_gate_calls++;
	pg_re_throw();
}

static BufferDesc *
g6_reset(void)
{
	BufferDesc *buf = &descriptors[1].bufferdesc;

	reset();
	relation.rd_backend = InvalidBackendId;
	reserve_expected = 1;
	memset(g6_owners, 0, sizeof(g6_owners));
	ClusterPcmOwnArray = g6_owners;
	pg_atomic_init_u64(&g6_owners[1].generation, 11);
	pg_atomic_init_u64(&g6_owners[1].reservation_token, 20);
	InitBufferTag(&g6_original_tag, &identity.key.locator, MAIN_FORKNUM, 200);
	buf->tag = g6_original_tag;
	buf->buffer_type = (uint8)BUF_TYPE_CURRENT;
	buf->pcm_state = (uint8)PCM_STATE_N;
	pg_atomic_init_u32(&buf->state, BM_TAG_VALID | BM_VALID);
	pg_atomic_init_u32(&descriptors[0].bufferdesc.state, BUF_REFCOUNT_ONE);
	g6_pins[0] = 1;
	g6_pins[1] = 0;
	g6_waits = g6_insertions = g6_master_releases = g6_sqlstate = 0;
	g6_revoke_token = 0;
	g6_input_mode = PCM_STATE_N;
	g6_input_publications = g6_extension_io_starts = 0;
	g6_unexpected_data = false;
	memset(&g6_original_grant, 0, sizeof(g6_original_grant));
	g6_grant_completions = g6_gate_calls = g6_busy_reports = 0;
	g6_partition_held = false;
	g6_check_begin_after_io = g6_freeze_at_wait = g6_thaw_before_enroll = false;
	g6_gate_samples = 0;
	g6_wait_event = 0;
	g6_gate_state = (ResourceXGateSnapshot){ .phase = RESOURCE_X_GATE_OPEN,
											 .formation = 5,
											 .freeze_generation = 1 };
	g6_registered = NULL;
	g6_prepares = g6_sleeps = g6_broadcasts = g6_cancels = 0;
	g6_complete_on_prepare = g6_replace_after_abort = g6_cancel_wait = g6_commit_x = false;
	InterruptHoldoffCount = 0;
	zero_calls = zero_blocks = zero_fail_at = init_completed = init_locks = 0;
	memset(pages, 0, sizeof(pages));
	return buf;
}

static bool
g6_run_extension_flags(Buffer *buf, uint32 *extended, uint32 flags)
{
	BufferManagerRelation bmr
		= { .rel = &relation, .smgr = &storage, .relpersistence = RELPERSISTENCE_PERMANENT };
	volatile bool returned = false;

	PG_TRY();
	{
		BlockNumber first = g6_extend(bmr, MAIN_FORKNUM, NULL, flags, 1, InvalidBlockNumber, buf,
									  extended, NULL, NULL, 0);
		UT_ASSERT_EQ(first, 200);
		returned = true;
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	reserve_expected = 2;
	return returned;
}

static bool
g6_run_extension(Buffer *buf, uint32 *extended)
{
	return g6_run_extension_flags(buf, extended, 0);
}

static void
g6_make_input_image(void)
{
	PageHeader page = (PageHeader)g6_input_image.data;

	memset(g6_input_image.data, 0, BLCKSZ);
	page->pd_lower = SizeOfPageHeaderData;
	page->pd_upper = BLCKSZ - 32;
	page->pd_special = BLCKSZ;
	g6_input_image.data[BLCKSZ - 1] = 42;
}

static void
g6_check_prior_input_image(uint8 mode)
{
	BufferDesc *buf = g6_reset();
	Buffer out = InvalidBuffer;
	uint32 extended = 0;
	uint32 state = g6_header(buf);
	bool returned;

	/* The original input backend retains its pin while our collision
	 * lookup adds a second pin to the same descriptor. */
	state = (state & ~BM_VALID) | BM_IO_IN_PROGRESS | BUF_REFCOUNT_ONE;
	g6_input_mode = mode;
	cluster_pcm_own_snapshot_post_state_locked(buf, state, &g6_input_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(buf->buf_id, g6_input_base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING,
														 &g6_input_token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(buf, state);
	g6_make_input_image();
	returned = g6_run_extension(&out, &extended);

	state = pg_atomic_read_u32(&buf->state);
	printf("# prior input mode=%u published=%u extension_io=%u zero=%u materialized=%u"
		   " extended=%u unexpected_data=%u\n",
		   mode, g6_input_publications, g6_extension_io_starts, zero_blocks, owner_materialized,
		   extended, g6_unexpected_data);
	UT_ASSERT_EQ(g6_input_publications, 1);
	UT_ASSERT(!returned && g6_unexpected_data);
	UT_ASSERT_EQ(g6_extension_io_starts + zero_blocks + owner_materialized + init_completed, 0);
	UT_ASSERT_EQ(extended, 0);
	UT_ASSERT_EQ(state & (BM_LOCKED | BM_TAG_VALID | BM_VALID | BM_IO_IN_PROGRESS),
				 BM_TAG_VALID | BM_VALID);
	UT_ASSERT_EQ(BUF_STATE_GET_REFCOUNT(state), 2);
	UT_ASSERT_EQ(g6_pins[1], 1);
	UT_ASSERT_EQ(g6_pins[0], 0);
	UT_ASSERT(BufferTagsEqual(&buf->tag, &g6_input_base.tag));
	UT_ASSERT_EQ(buf->pcm_state, mode);
	UT_ASSERT_EQ(buf->buffer_type, mode == PCM_STATE_S ? BUF_TYPE_SCUR : BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(1), g6_input_base.generation + 1);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), g6_input_token);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(1),
				 mode == PCM_STATE_X ? g6_input_token : 0);
	UT_ASSERT_EQ(memcmp(BufHdrGetBlock(buf), g6_input_image.data, BLCKSZ), 0);
}

UT_TEST(test_extend_preserves_scur_image_published_by_original_input)
{
	g6_check_prior_input_image(PCM_STATE_S);
}

UT_TEST(test_extend_preserves_xcur_image_published_by_original_input)
{
	g6_check_prior_input_image(PCM_STATE_X);
}

UT_TEST(test_extend_refuses_existing_nonzero_page_beyond_eof)
{
	BufferDesc *buf = g6_reset();
	Buffer out = InvalidBuffer;
	uint32 extended = 0;

	g6_make_input_image();
	memcpy(BufHdrGetBlock(buf), g6_input_image.data, BLCKSZ);
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT(g6_unexpected_data);
	UT_ASSERT_EQ(extended + g6_input_publications + g6_extension_io_starts + zero_blocks
					 + owner_materialized,
				 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state), BM_TAG_VALID | BM_VALID | BUF_REFCOUNT_ONE);
	UT_ASSERT_EQ(memcmp(BufHdrGetBlock(buf), g6_input_image.data, BLCKSZ), 0);
}

UT_TEST(test_locked_extend_materializes_only_after_original_grant_returns)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint64 token;
	Buffer out = InvalidBuffer;
	uint32 extended = 0;

	cluster_pcm_own_snapshot_locked(buf, &g6_grant_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(buf, &g6_original_grant);
	UnlockBufHdr(buf, state);
	UT_ASSERT_NE(token, 0);
	UT_ASSERT_EQ(g6_original_grant.reservation_token, token);
	UT_ASSERT(!g6_run_extension_flags(&out, &extended, EB_LOCK_FIRST));
	printf("# GP token=" UINT64_FORMAT " completions=%u cv={prepare:%u sleep:%u wake:%u cancel:%u} "
		   "retries=%u materialized=%u armed_at_gate=%u sqlstate=%d\n",
		   token, g6_grant_completions, g6_prepares, g6_sleeps, g6_broadcasts, g6_cancels, g6_waits,
		   owner_materialized, g6_gate_calls, g6_sqlstate);
	UT_ASSERT_EQ(g6_waits, 0);
	UT_ASSERT_EQ(g6_prepares, 1);
	UT_ASSERT_EQ(g6_sleeps, 1);
	UT_ASSERT_EQ(g6_broadcasts, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT_EQ(g6_grant_completions, 1);
	UT_ASSERT(g6_insertions > 0);
	UT_ASSERT_EQ(zero_blocks, 1);
	UT_ASSERT_EQ(owner_materialized, 1);
	UT_ASSERT_EQ(g6_busy_reports, 0);
	UT_ASSERT_EQ(g6_gate_calls, 1);
	UT_ASSERT_EQ(g6_sqlstate, 0);
	UT_ASSERT_EQ(extended, 0);
	UT_ASSERT_EQ(init_completed, 0);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
}

static void
g6_check_malformed_extension_reservation(uint32 flags, uint64 token)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	Buffer out = InvalidBuffer;
	uint32 extended = 0;

	pg_atomic_write_u64(&g6_owners[1].reservation_token, token);
	pg_atomic_write_u32(&g6_owners[1].flags, flags);
	UnlockBufHdr(buf, state);
	pages[1].data[BLCKSZ - 1] = 42;
	UT_ASSERT(!g6_run_extension_flags(&out, &extended, EB_LOCK_FIRST));
	UT_ASSERT_EQ(g6_sqlstate, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(zero_blocks + owner_materialized + init_completed, 0);
	UT_ASSERT_EQ(g6_waits + g6_gate_calls + g6_grant_completions, 0);
	UT_ASSERT_EQ(extended, 0);
	UT_ASSERT(BufferTagsEqual(&buf->tag, &g6_original_tag));
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), flags);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(1), 11);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
	UT_ASSERT_EQ(pages[1].data[BLCKSZ - 1], 42);
}

UT_TEST(test_locked_extend_rejects_zero_token_grant_before_materialization)
{
	g6_check_malformed_extension_reservation(PCM_OWN_FLAG_GRANT_PENDING, 0);
}

UT_TEST(test_locked_extend_rejects_combined_native_flags_before_materialization)
{
	g6_check_malformed_extension_reservation(PCM_OWN_FLAG_GRANT_PENDING | PCM_OWN_FLAG_REVOKING,
											 22);
}

UT_TEST(test_extend_waits_for_original_revoke_then_materializes_range)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	Buffer out = InvalidBuffer;

	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_REVOKING, &g6_revoke_token),
		CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(buf, &g6_revoking);
	UnlockBufHdr(buf, state);
	g6_complete_on_prepare = true;
	UT_ASSERT(g6_run_extension(&out, &extended));
	printf("# RV token=" UINT64_FORMAT " cv={prepare:%u sleep:%u wake:%u cancel:%u} "
		   "retries=%u materialized=%u\n",
		   g6_revoking.reservation_token, g6_prepares, g6_sleeps, g6_broadcasts, g6_cancels,
		   g6_waits, owner_materialized);
	UT_ASSERT_EQ(g6_waits, 0);
	UT_ASSERT_EQ(g6_prepares, 1);
	UT_ASSERT_EQ(g6_sleeps, 0);
	UT_ASSERT_EQ(g6_broadcasts, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT_EQ(g6_revoke_token, 0);
	UT_ASSERT_EQ(g6_master_releases, 0);
	UT_ASSERT_EQ(out, 2);
	UT_ASSERT_EQ(extended, 1);
	UT_ASSERT_EQ(zero_blocks, 1);
	UT_ASSERT_EQ(init_completed, 1);
	UT_ASSERT_EQ(owner_materialized, 1);
	UT_ASSERT_EQ(owner_ends, 1);
	UT_ASSERT_EQ(g6_pins[1], 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
}

UT_TEST(test_extend_rejects_successor_grant_after_exact_revoke_abort)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	Buffer out = InvalidBuffer;

	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_REVOKING, &g6_revoke_token),
		CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(buf, &g6_revoking);
	UnlockBufHdr(buf, state);
	g6_replace_after_abort = true;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_sleeps, 1);
	UT_ASSERT_EQ(g6_broadcasts, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT_EQ(g6_waits + zero_blocks + init_completed + extended, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), g6_revoking.reservation_token + 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
}

UT_TEST(test_resident_x_begin_cannot_claim_extension_input_io)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	Buffer out = InvalidBuffer;

	cluster_pcm_own_snapshot_locked(buf, &g6_valid_before_io);
	UnlockBufHdr(buf, state);
	g6_check_begin_after_io = true;
	UT_ASSERT(g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_extension_io_starts, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1),
				 g6_valid_before_io.reservation_token + 1);
	UT_ASSERT_EQ(extended, 1);
	UT_ASSERT_EQ(zero_blocks, 1);
}

UT_TEST(test_extend_cannot_materialize_with_another_owners_committed_x)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	uint64 token;
	Buffer out = InvalidBuffer;

	cluster_pcm_own_snapshot_locked(buf, &g6_grant_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(buf, &g6_original_grant);
	UnlockBufHdr(buf, state);
	g6_commit_x = true;
	UT_ASSERT(!g6_run_extension_flags(&out, &extended, EB_LOCK_FIRST));
	UT_ASSERT_EQ(g6_sleeps, 1);
	UT_ASSERT_EQ(g6_broadcasts, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT_EQ(zero_blocks + g6_gate_calls + g6_extension_io_starts + extended, 0);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(buf->buffer_type, BUF_TYPE_XCUR);
	UT_ASSERT_EQ(cluster_pcm_own_writer_activation_token_get(1), token);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
}

UT_TEST(test_extend_rechecks_original_gate_before_sleep_after_thaw)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	uint64 token;
	Buffer out = InvalidBuffer;

	cluster_pcm_own_snapshot_locked(buf, &g6_grant_base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	cluster_pcm_own_snapshot_locked(buf, &g6_original_grant);
	UnlockBufHdr(buf, state);
	g6_thaw_before_enroll = true;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT(g6_gate_samples >= 2);
	UT_ASSERT_EQ(g6_gate_state.formation, 6);
	UT_ASSERT_EQ(g6_sleeps + g6_broadcasts + g6_grant_completions + zero_blocks + extended, 0);
	UT_ASSERT(g6_registered == NULL);
	UT_ASSERT_EQ(g6_wait_event, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(owner_aborts, 1);
}

UT_TEST(test_extend_gate_freeze_wakes_without_retiring_grant)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	uint64 token;
	Buffer out = InvalidBuffer;

	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(buf, state);
	g6_freeze_at_wait = true;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_sleeps, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT_EQ(g6_wait_event, 0);
	UT_ASSERT_EQ(g6_gate_state.phase, RESOURCE_X_GATE_FROZEN);
	UT_ASSERT_EQ(g6_broadcasts + g6_grant_completions + g6_extension_io_starts + extended, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(owner_aborts, 1);
}

UT_TEST(test_cancel_extend_preserves_original_grant_and_range)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	uint64 token;
	Buffer out = InvalidBuffer;

	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(buf, state);
	g6_cancel_wait = true;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_prepares, 1);
	UT_ASSERT_EQ(g6_sleeps, 1);
	UT_ASSERT_EQ(g6_cancels, 1);
	UT_ASSERT(g6_registered == NULL);
	UT_ASSERT_EQ(g6_broadcasts + g6_grant_completions + zero_blocks + extended, 0);
	UT_ASSERT_EQ(owner_aborts, 1);
	UT_ASSERT_EQ(owner_ends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
}

UT_TEST(test_extend_with_prior_private_pin_keeps_original_revoke)
{
	BufferDesc *buf = g6_reset();
	uint32 state = g6_header(buf);
	uint32 extended = 0;
	Buffer out = InvalidBuffer;

	UT_ASSERT_EQ(
		cluster_pcm_own_reservation_begin_exact(1, 11, PCM_OWN_FLAG_REVOKING, &g6_revoke_token),
		CLUSTER_PCM_OWN_OK);
	g6_pins[1]++;
	UnlockBufHdr(buf, state + BUF_REFCOUNT_ONE);
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_sqlstate, ERRCODE_OBJECT_IN_USE);
	UT_ASSERT_EQ(g6_prepares + g6_sleeps + g6_cancels + zero_blocks + extended, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), g6_revoke_token);
}

UT_TEST(test_extend_rejects_contradictory_retained_mirror)
{
	BufferDesc *buf = g6_reset();
	uint32 extended = 0;
	Buffer out = InvalidBuffer;

	buf->pcm_state = (uint8)PCM_STATE_X;
	buf->buffer_type = (uint8)BUF_TYPE_PI;
	pages[1].data[BLCKSZ - 1] = 42;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_waits + zero_blocks + init_completed, 0);
	UT_ASSERT_EQ(g6_sqlstate, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(buf->buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(pages[1].data[BLCKSZ - 1], 42);
}

UT_TEST(test_extend_preserves_stable_pi_without_retirement_receipt)
{
	BufferDesc *buf = g6_reset();
	uint32 extended = 0;
	Buffer out = InvalidBuffer;
	uint64 generation = cluster_pcm_own_gen_get(1);
	uint64 token = cluster_pcm_own_reservation_token_get(1);

	buf->buffer_type = (uint8)BUF_TYPE_PI;
	pages[1].data[BLCKSZ - 1] = 42;
	UT_ASSERT(!g6_run_extension(&out, &extended));
	UT_ASSERT_EQ(g6_waits + zero_blocks + init_completed, 0);
	UT_ASSERT_EQ(g6_sqlstate, ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE);
	UT_ASSERT_EQ(extended, 0);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(buf->buffer_type, BUF_TYPE_PI);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(1), generation);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(pg_atomic_read_u32(&buf->state) & (BM_VALID | BM_IO_IN_PROGRESS), BM_VALID);
	UT_ASSERT_EQ(pages[1].data[BLCKSZ - 1], 42);
}

static void
g6_check_rollback(bool legacy_conversion)
{
	BufferDesc *buf = g6_reset();
	ClusterPcmOwnSnapshot base, live;
	uint64 generation = 0, token = 0;
	uint32 state;
	volatile bool returned = false;

	buf->pcm_state = legacy_conversion ? (uint8)PCM_STATE_S : (uint8)PCM_STATE_N;
	buf->buffer_type = legacy_conversion ? (uint8)BUF_TYPE_SCUR : (uint8)BUF_TYPE_PI;
	pages[1].data[BLCKSZ - 1] = 42;
	state = g6_header(buf);
	cluster_pcm_own_snapshot_locked(buf, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(1, base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(buf, state);
	UT_ASSERT_EQ(cluster_pcm_own_finish_grant_reservation(buf, &base, token, PCM_STATE_X, false,
														  &generation, &live),
				 legacy_conversion ? CLUSTER_PCM_OWN_STALE : CLUSTER_PCM_OWN_CORRUPT);
	PG_TRY();
	{
		cluster_pcm_own_finish_grant_or_rollback(buf, &base, token, PCM_STATE_X, PCM_LOCK_MODE_X,
												 &generation);
		returned = true;
	}
	PG_CATCH();
	{}
	PG_END_TRY();
	/* This isolated helper reports a failed finish after releasing its grant. */
	UT_ASSERT(!returned);
	UT_ASSERT_EQ(g6_sqlstate, ERRCODE_DATA_CORRUPTED);
	UT_ASSERT_EQ(g6_master_releases, 1);
	UT_ASSERT_EQ(generation, 0);
	UT_ASSERT_EQ(buf->pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), 0);
	UT_ASSERT_EQ(cluster_pcm_own_gen_get(1), base.generation + legacy_conversion);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), token);
	UT_ASSERT_EQ(pages[1].data[BLCKSZ - 1], 42);
	reserve_expected = 2;
}

UT_TEST(test_legacy_stale_s_conversion_refuses_after_rollback)
{
	g6_check_rollback(true);
}

UT_TEST(test_legacy_corrupt_pi_remains_refused_after_exact_rollback)
{
	g6_check_rollback(false);
}

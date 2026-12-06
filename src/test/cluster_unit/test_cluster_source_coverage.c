/* Versioned holders consume the retained FORWARD locally. Legacy queued jobs
 * are exercised separately through their explicit claim and cleanup APIs.
 * WAL input and native descriptor acquisition are explicit provider seams.
 * No network, physical DATA completion or native qualification is simulated.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
#include "catalog/storage_xlog.h"
#define cluster_page_wal_ref_retain_v1 replace_ref_retain
#define cluster_page_wal_ref_release_v1 replace_ref_release
#include "cluster/cluster_page_wal.h"
#undef cluster_page_wal_ref_retain_v1
#undef cluster_page_wal_ref_release_v1
#include "cluster/cluster_space_reservation.h"
#include "test_space_historical_wal.h"
#include "cluster/cluster_thread_recovery_fabric.h"
#include "cluster/cluster_buffer_desc.h"
#include "cluster/storage/cluster_smgr.h"
#include "utils/rel.h"
static PcmState coverage_holder = PCM_STATE_N;
static ForkNumber coverage_fork = MAIN_FORKNUM;
static bool coverage_native_wal_absent;
static BlockNumber coverage_space_block = 1;
static bool coverage_space, coverage_space_gap, coverage_heap_successor;
static const uint8 heap_segment[16] = { 0x07, 0x42, 0xc7, 0xb8, 0x76, 0xad, 0x27, 0x83,
										0x9c, 0x5a, 0x6d, 0x29, 0xbb, 0x52, 0xce, 0x69 };
static PcmState coverage_space_mode = PCM_STATE_X, coverage_space_target = PCM_STATE_X;
static ClusterSpaceIdentity
coverage_space_identity(const ClusterPageWalBindingV1 *wal)
{
	ClusterSpaceIdentity id = { 0 };
	id.key.system_identifier = wal->identity.system_identifier;
	id.key.database_incarnation = wal->source.claim.database_incarnation;
	id.key.locator = wal->identity.locator;
	memcpy(id.key.storage_uuid, wal->identity.storage_uuid, 16);
	memcpy(id.incarnation, wal->version.segment_incarnation, 16);
	id.sequence = id.operation = 1;
	id.state = CLUSTER_SPACE_IDENTITY_LIVE;
	return id;
}
static void
coverage_space_page(const ClusterPageWalBindingV1 *wal, BlockNumber next, Page page)
{
	ClusterSpaceReservation reservation = { coverage_space_identity(wal), next };
	if (!(wal->identity.blockno == 0
			  ? cluster_space_identity_page_encode(&reservation.identity,
												   wal->version.mutation_token, page, BLCKSZ)
			  : cluster_space_reservation_page_encode(&reservation, wal->version.mutation_token,
													  page, BLCKSZ)))
		abort();
	PageSetLSNPreserveOrigin(page, wal->record_end);
	if (!PageSetLSNOrigin(page, wal->source.claim.identity.origin_thread_id - 1))
		abort();
}
#define PGRAC_TEST_REAL_SOURCE_COVERAGE 1
#include <unistd.h>
#include <sys/wait.h>
#include "test_cluster_source_coverage_replace.inc"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_wal_inputs.h"
#include "utils/resowner.h"

/* The decoded xact fixture uses backend allocation. Keep all allocations in
 * the same family as its palloc/pfree providers on ELF and Mach-O. */
void *
repalloc(void *ptr, Size size)
{
	void *replacement;
	if (ptr == NULL)
		return palloc(size);
	replacement = realloc(ptr, size);
	if (replacement == NULL)
		abort();
	return replacement;
}
char *
pstrdup(const char *text)
{
	Size n = strlen(text) + 1;
	char *copy = palloc(n);
	memcpy(copy, text, n);
	return copy;
}
ResourceOwner CurrentResourceOwner = (ResourceOwner)1;
static ReplaceFixture *coverage_fixture;
static BufferDesc coverage_buffer;
static ClusterPageWalBindingV1 coverage_foreign;
bool
cluster_normal_stop_continuation_allowed(void)
{
	return true;
}
static bool coverage_input_wait, coverage_input_current = true, coverage_input_pinned;
static ClusterControlRootResult coverage_cut = CLUSTER_CONTROL_ROOT_ABSENT;
ClusterControlRootResult
cluster_wal_inputs_waiting_cut_v1(ClusterWalInputsV1 *inputs, bool consume)
{
	ClusterControlRootResult result = inputs ? coverage_cut : CLUSTER_CONTROL_ROOT_ABSENT;

	if (consume && result != CLUSTER_CONTROL_ROOT_RECONFIG_WAIT)
		coverage_cut = CLUSTER_CONTROL_ROOT_ABSENT;
	return result;
}

static uint64 coverage_clock;
static bool coverage_clock_fixed;
static unsigned coverage_plan_attempts;
static unsigned coverage_plans, coverage_releases, coverage_aborts, coverage_buffer_lookups;
static bool coverage_capture_error, coverage_corrupt_page;
static ClusterControlRootResult coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
void
cluster_lmon_wakeup(void)
{}
static void *
coverage_zero(Size n)
{
	void *p = palloc(n);
	memset(p, 0, n);
	return p;
}
#define palloc0 coverage_zero
#define GetBufferDescriptor(id) (&coverage_buffer)
static uint32
coverage_lock_header(BufferDesc *buf)
{
	uint32 state = pg_atomic_fetch_or_u32(&buf->state, BM_LOCKED);
	UT_ASSERT(!(state & BM_LOCKED));
	return state | BM_LOCKED;
}
#define LockBufHdr coverage_lock_header
#define LWLockHeldByMe(lock) LWLockHeldByMeInMode((lock), LW_EXCLUSIVE)
#define RelationGetSmgr(rel) ((rel)->rd_smgr) /* Already-open storage handle. */
#include "test_cluster_source_coverage_grant.inc"
#undef RelationGetSmgr
#undef LWLockHeldByMe
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_snapshot_by_tag(const BufferTag *tag, int *id, ClusterPcmOwnSnapshot *out)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(BufferTagsEqual(tag, &coverage_fixture->prepared.tag));
	coverage_buffer_lookups++;
	*id = 7;
	if (coverage_holder != PCM_STATE_N) {
		uint32 state = LockBufHdr(&coverage_buffer);
		cluster_pcm_own_snapshot_locked(&coverage_buffer, out);
		UnlockBufHdr(&coverage_buffer, state);
	} else {
		*out = coverage_fixture->prepared;
		out->flags = 0;
	}
	return CLUSTER_PCM_OWN_OK;
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_prepare_x_source_image(BufferDesc *buf, const ClusterPcmOwnSnapshot *current,
											  ClusterPcmOwnSnapshot *out, char page[BLCKSZ],
											  ClusterPageWalBindingV1 *wal,
											  ClusterPcmOwnSourcePrepareRefusal *refusal,
											  uint64 *write_generation,
											  ClusterXSourceSample *sample)
{
	*refusal = CLUSTER_PCM_OWN_SOURCE_PREPARE_REFUSAL_NONE;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(MyBackendType == B_BG_WRITER || MyBackendType == B_LMS);
	UT_ASSERT_EQ(coverage_input_pinned, MyBackendType == B_BG_WRITER);
	if (coverage_capture_error) {
		coverage_capture_error = false;
		pg_re_throw();
	}
	if (coverage_holder != PCM_STATE_N) {
		uint64 token;
		uint32 state = LockBufHdr(buf);
		ClusterPcmOwnResult result = cluster_pcm_own_reservation_begin_exact(
			buf->buf_id, current->generation, PCM_OWN_FLAG_REVOKING, &token);
		cluster_pcm_own_snapshot_locked(buf, out);
		UnlockBufHdr(buf, state);
		if (result != CLUSTER_PCM_OWN_OK)
			return result;
	} else
		*out = coverage_fixture->prepared;
	memcpy(page, coverage_fixture->page.data, BLCKSZ);
	if (coverage_corrupt_page)
		page[BLCKSZ - 1] ^= 1;
	if (coverage_native_wal_absent)
		memset(wal, 0, sizeof(*wal));
	else
		*wal = coverage_fixture->last;
	/* The native content unlock wakes the real source-drain generation. */
	cluster_pcm_lock_resource_x_source_drain_content_released();
	return CLUSTER_PCM_OWN_OK;
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_prepare_s_source_image(BufferDesc *buf, const ClusterPcmOwnSnapshot *current,
											  SCN requested, ClusterPcmOwnSnapshot *out,
											  char page[BLCKSZ], XLogRecPtr *lsn, uint64 *scn,
											  ClusterPcmOwnSourcePrepareRefusal *refusal,
											  ClusterPageWalBindingV1 *wal,
											  uint64 *write_generation)
{
	return cluster_bufmgr_pcm_own_prepare_x_source_image(buf, current, out, page, wal, refusal,
														 write_generation, NULL);
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_prepare_preempted_s_source_image(
	BufferDesc *buf, const ClusterPcmOwnSnapshot *current, SCN requested,
	ClusterPcmOwnSnapshot *out, char page[BLCKSZ], XLogRecPtr *lsn, uint64 *scn,
	ClusterPcmOwnSourcePrepareRefusal *refusal, ClusterPageWalBindingV1 *wal,
	uint64 *write_generation, const ResourceXDecodedAcquireIntent *episode)
{
	UT_ASSERT(false);
	return CLUSTER_PCM_OWN_INVALID;
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_restore_s_conversion(BufferDesc *buf, const ClusterPcmOwnSnapshot *revoking,
											const ResourceXDecodedAcquireIntent *episode)
{
	UT_ASSERT(false);
	return CLUSTER_PCM_OWN_INVALID;
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_abort_x_revoke(BufferDesc *buf, const ClusterPcmOwnSnapshot *exact)
{
	coverage_aborts++;
	if (coverage_holder != PCM_STATE_N) {
		uint32 state = LockBufHdr(buf);
		ClusterPcmOwnResult result = cluster_pcm_own_reservation_abort_exact(
			buf->buf_id, exact->generation, exact->reservation_token, PCM_OWN_FLAG_REVOKING);
		UnlockBufHdr(buf, state);
		return result;
	}
	return CLUSTER_PCM_OWN_OK;
}
ClusterPcmOwnResult
cluster_bufmgr_pcm_own_abort_s_revoke(BufferDesc *buf, const ClusterPcmOwnSnapshot *exact)
{
	return cluster_bufmgr_pcm_own_abort_x_revoke(buf, exact);
}
/* Failure reporting is a leaf, not an admission decision. Frozen-gate
 * cases expect this original refusal and still execute all product guards. */
static bool coverage_expected_fail_closed;
static unsigned coverage_refusals;
static bool coverage_close_gate;
static void
gcs_block_resource_x_fail_closed_current(void)
{
	ResourceXGateSnapshot gate;

	UT_ASSERT(coverage_expected_fail_closed);
	coverage_refusals++;
	if (coverage_close_gate) {
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
	}
}
/* Authenticated remote-master observation is an environment leaf; local
 * boot remains independent, as it is in separate instances. */
static PcmXSessionAuthResult
coverage_session_sample(const BufferTag *tag, ResourceXGateSnapshot *gate, int32 *master,
						uint64 *session)
{
	if (!cluster_pcm_lock_resource_x_gate_snapshot(gate))
		return PCM_X_SESSION_AUTH_INVALID;
	*master = fake_gcs_master_node;
	*session = coverage_fixture->block.common.master_session_incarnation;
	return PCM_X_SESSION_AUTH_OK;
}
static ResourceXApplyResult
coverage_session_recheck(const BufferTag *tag, const ResourceXGateSnapshot *expected, int32 master,
						 uint64 session)
{
	ResourceXGateSnapshot current;
	int32 node;
	uint64 actual;
	return coverage_session_sample(tag, &current, &node, &actual) == PCM_X_SESSION_AUTH_OK
				   && memcmp(expected, &current, sizeof(current)) == 0 && node == master
				   && actual == session
			   ? RESOURCE_X_APPLY_APPLIED
			   : RESOURCE_X_APPLY_STALE;
}
#define gcs_block_resource_x_gate_session_snapshot_result coverage_session_sample
#define gcs_block_resource_x_gate_session_recheck_result coverage_session_recheck
#define cluster_shared_catalog true
#define cluster_itl_page_has_active_slot(page) false
#define cluster_lever_g_note_active_itl_transfer() UT_ASSERT(false)
#include "test_cluster_source_coverage_gcs.inc"
#undef LockBufHdr
#undef cluster_lever_g_note_active_itl_transfer
#undef cluster_itl_page_has_active_slot
#undef cluster_shared_catalog
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef gcs_block_resource_x_gate_session_recheck_result
#undef GetBufferDescriptor

static void
wb_plan_rejected(ClusterControlRootResult r, RfPageProofDetailV1 d, const BufferTag *tag,
				 int32 peer, uint64 epoch, uint64 boot)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
}
#include "test_cluster_source_coverage_types.inc"
static WritebackBatch *wb_batch;
static ResourceOwner wb_scan_owner;
static void
wb_cancel(ClusterPiWritebackJobV1 *job)
{
	UT_ASSERT(job == NULL);
}
/* No DATA batch is created by these source-job cases. The original exit
 * hook still calls this independent owner even when its pointer is NULL. */
static void
wb_forget_batch(void)
{
	UT_ASSERT(wb_batch == NULL);
}
static unsigned coverage_deferred_logs;
static char coverage_last_deferred[512], coverage_last_end[512];
static void coverage_job_log(int level, const char *format, ...) pg_attribute_printf(2, 3);

static void
coverage_job_log(int level, const char *format, ...)
{
	va_list args;
	UT_ASSERT_EQ(level, LOG);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (strstr(format, "phase=END") != NULL) {
		va_start(args, format);
		vsnprintf(coverage_last_end, sizeof(coverage_last_end), format, args);
		va_end(args);
		return;
	}
	if (strstr(format, "phase=DEFER") == NULL)
		return;
	va_start(args, format);
	vsnprintf(coverage_last_deferred, sizeof(coverage_last_deferred), format, args);
	va_end(args);
	coverage_deferred_logs++;
}
#undef elog
#define elog coverage_job_log
static uint64
coverage_monotonic_us(void)
{
	if (!coverage_clock_fixed)
		coverage_clock += WB_RETRY_US;
	return coverage_clock;
}
#define cluster_storage_quorum_now_us coverage_monotonic_us
static const RfPageOnlinePlanV1 *coverage_get_page(const ClusterThreadRecoveryFabricPlanV1 *);
static void coverage_destroy(ClusterThreadRecoveryFabricPlanV1 **);
#define cluster_thread_recovery_fabric_page_plan_v1 coverage_get_page
#define cluster_thread_recovery_fabric_plan_destroy_v1 coverage_destroy
#include "storage/checksum.h"
#include "test_cluster_source_coverage_space.inc"
/* Schedule the LMS enqueue at the stop probe immediately after the local scan. */
static bool (*coverage_stop_probe)(void);
static bool
coverage_remote_unexpected(void)
{
	UT_ASSERT(false);
	return false;
}
#define cluster_normal_stop_requested() (coverage_stop_probe && coverage_stop_probe())
#define wb_process_remote_notice() coverage_remote_unexpected()
#define wb_current(...) coverage_remote_unexpected()
#define wb_request_current_v2(...) coverage_remote_unexpected()
#define wb_cleanup_register() ((void)0)
#define cluster_pi_writeback_bgwriter_quiesced_v1() ((void)0)
#include "test_cluster_source_coverage_job.inc"
#undef cluster_normal_stop_requested
#undef cluster_thread_recovery_fabric_plan_destroy_v1
#undef cluster_thread_recovery_fabric_page_plan_v1
#undef cluster_storage_quorum_now_us
#undef elog
ClusterControlRootResult
cluster_wal_inputs_begin_v1(const uint8 uuid[16], uint64 sysid, ClusterWalInputsV1 **out)
{
	UT_ASSERT_EQ(MyBackendType, B_BG_WRITER);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (coverage_begin_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return coverage_begin_result;
	*out = (void *)1;
	coverage_input_pinned = true;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_wal_inputs_resume_v1(ClusterWalInputsV1 *in)
{
	coverage_input_pinned = true;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_wal_inputs_revalidate_v1(ClusterWalInputsV1 *in)
{
	return coverage_input_current && coverage_input_pinned ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
														   : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}
ClusterControlRootResult
cluster_wal_inputs_suspend_v1(ClusterWalInputsV1 *in)
{
	coverage_input_pinned = false;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
void
cluster_wal_inputs_release_v1(ClusterWalInputsV1 **in)
{
	if (*in)
		coverage_releases++;
	*in = NULL;
	coverage_input_pinned = false;
}
/* Detached preflight is a provider seam of this fixture. SIDE consumes the
 * original record payload, verifies the typed transition and seals the chain. */
RfPageProofDetailV1
rf_page_detached_preflight_v1(XLogReaderState *record, bool space_active,
							  const RfDetachedOwnerOpsV1 *ops, RfDetachedRecordPlanV1 *plan)
{
	memset(plan, 0, sizeof(*plan));
	if (!coverage_space || !space_active || XLogRecHasAnyBlockRefs(record)
		|| rf_opcode_route_lookup_v1(XLogRecGetRmid(record), XLogRecGetInfo(record), false, true,
									 &plan->route)
			   != RF_OPCODE_ROUTE_OK)
		return RF_PAGE_PROOF_DETAIL_INVALID_ARGUMENT;
	plan->source_record = record;
	plan->preflight_complete = true;
	return RF_PAGE_PROOF_DETAIL_OK;
}
/* Generate the same COMMIT payload consumed by the retained SPACE owner. */
static Size
coverage_commit_drop(ReplaceFixture *f, PGAlignedBlock *payload, ClusterSpaceStructureChange *drop)
{
	xl_xact_commit commit = { .xact_time = 123456 };
	xl_xact_xinfo xinfo = { .xinfo = XACT_XINFO_HAS_RELFILELOCATORS | XACT_XINFO_HAS_SCN
									 | XACT_XINFO_HAS_TT_COMMIT | XACT_XINFO_HAS_SPACE_DROP };
	xl_xact_scn scn = { .scn = 99 };
	xl_xact_tt_commit tt = { .instance = 1,
							 .segment_id = 1,
							 .segment_generation = 11,
							 .slot_offset = 4,
							 .wrap = 7,
							 .xid = 802,
							 .format_version = CLUSTER_XACT_TT_COMMIT_VERSION,
							 .commit_scn = scn.scn };
	uint32 one = 1;
	char *p = payload->data;
	ClusterSpaceIdentity id = coverage_space_identity(&f->old.last);

	memset(drop, 0, sizeof(*drop));
	drop->identity.action = CLUSTER_SPACE_WAL_TOMBSTONE;
	drop->identity.nblocks = InvalidBlockNumber;
	drop->identity.expected = drop->identity.result = id;
	drop->identity.before_token = f->old.first.version.mutation_token;
	drop->identity.result.operation = drop->identity.result_token = f->last.version.mutation_token;
	drop->identity.result.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	drop->identity.result.sequence++;
	drop->reservation.action = CLUSTER_SPACE_RESERVATION_TOMBSTONE;
	drop->reservation.before.identity = id;
	drop->reservation.before.next_block = drop->reservation.result.next_block = 17;
	/* SPACE/1 ADVANCE at SCN 80 leaves SPACE/0 at its CREATE SCN. */
	drop->reservation.before_token = 80;
	drop->reservation.result.identity = drop->identity.result;
	drop->reservation.result_token = drop->identity.result_token;
#define DROP_APPEND(value)                                                                         \
	do {                                                                                           \
		memcpy(p, &(value), sizeof(value));                                                        \
		p += sizeof(value);                                                                        \
	} while (0)
	DROP_APPEND(commit);
	DROP_APPEND(xinfo);
	DROP_APPEND(one);
	DROP_APPEND(id.key.locator);
	DROP_APPEND(scn);
	DROP_APPEND(tt);
	DROP_APPEND(one);
#undef DROP_APPEND
	return cluster_space_structure_wal_encode(drop, p, CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
			   ? (Size)(p - payload->data) + CLUSTER_SPACE_STRUCTURE_WAL_BYTES
			   : 0;
}

static bool
coverage_space_plan(ReplaceFixture *f, ClusterThreadRecoveryFabricPlanV1 **out, uint64 *records)
{
	ClusterPageWalBindingV1 reservation = f->old.last;
	const ClusterPageWalBindingV1 *bindings[] = { &f->old.first, &reservation, &f->last };
	RfContributorStreamCutV1 cut = { 0 };
	ClusterThreadRecoveryFabricPlanRequestV1 req = { 0 };
	ClusterSpaceStructureChange create = { 0 };
	ClusterSpaceReservationChange advance = { 0 };

	if (f->last.rmid == RM_XACT_ID
		&& (f->last.identity.blockno == 0 || f->old.last.rmid == RM_XACT_ID)) {
		reservation.rmid = RM_SMGR_ID;
		reservation.identity.blockno = 1;
		reservation.info = XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE;
		reservation.record_start = 120;
		reservation.record_end = 144;
		reservation.version.mutation_token = 80;
	}
	*records = 0;
	cut.failed_thread = 1;
	cut.timeline_id = 1;
	cut.origin_owner_incarnation = f->last.source.claim.identity.origin_owner_incarnation;
	cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	cut.scan_begin_inclusive = bindings[0]->record_start;
	cut.scan_end_exclusive = f->last.record_end;
	req.purpose = RF_SIDE_PLAN_PI_CONTRIBUTIONS;
	req.sources = &f->last.source;
	req.physical_cuts = &cut;
	req.participant_count = 1;
	req.retention_binding_cookie = 41;
	req.space_active = true;
	req.system_identifier = f->last.identity.system_identifier;
	memcpy(req.storage_uuid, f->last.identity.storage_uuid, 16);
	if (cluster_thread_recovery_fabric_plan_create_v1(&req, out) != RF_PAGE_PROOF_DETAIL_OK)
		return false;
	create.identity.action = CLUSTER_SPACE_WAL_CREATE;
	create.identity.nblocks = InvalidBlockNumber;
	create.identity.result = coverage_space_identity(&f->last);
	create.identity.result_token = f->old.first.version.mutation_token;
	create.reservation.action = CLUSTER_SPACE_RESERVATION_INIT;
	create.reservation.result.identity = create.identity.result;
	create.reservation.result_token = create.identity.result_token;
	advance.action = CLUSTER_SPACE_RESERVATION_ADVANCE;
	advance.result = create.reservation.result;
	advance.result_token = create.reservation.result_token;
	for (int i = 0; i < 3; i++) {
		const ClusterPageWalBindingV1 *wal = bindings[i];
		PGAlignedBlock payload;
		uint8 *bytes = (uint8 *)payload.data;
		DecodedXLogRecord decoded = { 0 };
		XLogReaderState reader = { 0 };

		if (i == 1 && cluster_page_wal_same_mutation_v1(bindings[0], bindings[1]))
			continue;
		if (i == 0) {
			decoded.main_data_len = CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
			if (!cluster_space_structure_wal_encode(&create, bytes, decoded.main_data_len))
				return false;
		} else if (wal->rmid == RM_XACT_ID) {
			ClusterSpaceStructureChange drop;
			decoded.header.xl_xid = 802;
			decoded.main_data_len = coverage_commit_drop(f, &payload, &drop);
			if (!decoded.main_data_len)
				return false;
		} else {
			advance.before = advance.result;
			advance.before_token = advance.result_token;
			advance.first_block = advance.before.next_block;
			advance.granted = i == 1 ? 17 : 10;
			advance.result.next_block += advance.granted;
			advance.result_token = wal->version.mutation_token;
			decoded.main_data_len = CLUSTER_SPACE_RESERVATION_WAL_BYTES;
			if (!historical_reservation_wal(&advance, bytes, decoded.main_data_len))
				return false;
		}
		reader.record = &decoded;
		reader.system_identifier = req.system_identifier;
		reader.ReadRecPtr = decoded.lsn = wal->record_start;
		reader.EndRecPtr = decoded.next_lsn = wal->record_end;
		decoded.header.xl_rmid = i && wal->rmid == RM_XACT_ID ? RM_XACT_ID : RM_SMGR_ID;
		decoded.header.xl_info
			= decoded.header.xl_rmid == RM_XACT_ID
				  ? wal->info
				  : (i == 0 ? XLOG_SMGR_SPACE_IDENTITY : XLOG_SMGR_SPACE_RESERVATION)
						| XLR_SPECIAL_REL_UPDATE;
		decoded.header.xl_crc
			= wal->record_crc
			  + (coverage_space_gap
				 && i == (f->old.last.rmid == RM_XACT_ID ? 2 : (int)f->last.identity.blockno));
		decoded.max_block_id = -1;
		decoded.main_data = (char *)bytes;
		if (cluster_thread_recovery_fabric_plan_feed_record_v1(*out, &reader, 0)
			!= RF_PAGE_PROOF_DETAIL_OK)
			return false;
		(*records)++;
	}
	return cluster_thread_recovery_fabric_bind_database_v1(
			   *out, create.identity.result.key.database_incarnation)
		   && cluster_thread_recovery_fabric_plan_seal_v1(*out) == RF_PAGE_PROOF_DETAIL_OK;
}
ClusterControlRootResult
cluster_wal_inputs_contributions_v1(ClusterWalInputsV1 *in, bool space,
									ClusterThreadRecoveryFabricPlanV1 **out, uint64 *records,
									RfPageProofDetailV1 *detail)
{
	UT_ASSERT_EQ(MyBackendType, B_BG_WRITER);
	UT_ASSERT(coverage_input_pinned);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	*detail = RF_PAGE_PROOF_DETAIL_OK;
	coverage_plan_attempts++;
	if (coverage_input_wait)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	coverage_plans++;
	if (coverage_space) {
		bool sealed = coverage_space_plan(coverage_fixture, out, records);
		UT_ASSERT(sealed);
		return sealed ? CLUSTER_CONTROL_ROOT_OK_PRIMARY : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (coverage_foreign.record_start) {
		if (!replace_dependency_plan(coverage_fixture, true, &coverage_foreign, true))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	} else if (!replace_plan(coverage_fixture))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = (void *)coverage_fixture->plan;
	*records = 3;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
static const RfPageOnlinePlanV1 *
coverage_get_page(const ClusterThreadRecoveryFabricPlanV1 *plan)
{
	return coverage_space ? cluster_thread_recovery_fabric_page_plan_v1(plan) : (const void *)plan;
}
static void
coverage_destroy(ClusterThreadRecoveryFabricPlanV1 **plan)
{
	if (coverage_space) {
		cluster_thread_recovery_fabric_plan_destroy_v1(plan);
		return;
	}
	if (*plan)
		rf_page_online_plan_destroy_v1(&coverage_fixture->plan);
	*plan = NULL;
}
static bool
coverage_start_holder(ReplaceFixture *f, ResourceXSourceDrainWork *work, bool quiet, bool retired,
					  bool nonsource)
{
	ResourceXApplyResult r;
	if (!replace_start(f, quiet))
		return false;
	rf_page_online_plan_destroy_v1(&f->plan);
	coverage_fixture = f;
	coverage_input_wait = false;
	coverage_input_current = true;
	coverage_input_pinned = false;
	coverage_plans = coverage_releases = coverage_aborts = 0;
	coverage_buffer_lookups = 0;
	coverage_plan_attempts = 0;
	coverage_capture_error = coverage_corrupt_page = false;
	coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	NBuffers = 8;
	wb_shared = calloc(1, sizeof(*wb_shared));
	SpinLockInit(&wb_shared->lock);
	pg_atomic_init_u64(&wb_shared->local_revision, 1);
	wb_shared->bgwriter_procno = -1;
	wb_notice = NULL;
	if (retired) {
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f->old, false));
	}
	if (nonsource) {
		f->block.common.target_mode = PCM_STATE_X;
		f->block.body.acquire_decision.source_node = 2;
		f->block.body.acquire_decision.required_holders_bitmap
			= f->block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
		f->prepared.semantic_buf_state = BM_TAG_VALID | BM_VALID;
		if (!replace_block_encode(f))
			return false;
	}
	r = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f->block, 2, 77, 61);
	UT_ASSERT_EQ(r, RESOURCE_X_APPLY_APPLIED);
	return r == RESOURCE_X_APPLY_APPLIED && replace_claim(work);
}
static bool
coverage_start_phase(ReplaceFixture *f, ResourceXSourceDrainWork *work, bool quiet, bool retired)
{
	return coverage_start_holder(f, work, quiet, retired, false);
}
static bool
coverage_start(ReplaceFixture *f, ResourceXSourceDrainWork *work)
{
	/* Explicitly enqueue legacy work to exercise its original claim and cleanup. */
	coverage_space = true;
	if (!coverage_start_phase(f, work, true, false))
		return false;
	return cluster_pcm_local_pi_record_v1(f->prepared.tag, &f->last);
}
static void
coverage_end(ReplaceFixture *f)
{
	if (wb_notice) {
		coverage_destroy(&wb_notice->plan);
		cluster_wal_inputs_release_v1(&wb_notice->inputs);
		pfree(wb_notice);
		wb_notice = NULL;
	}
	free(wb_shared);
	wb_shared = NULL;
	replace_end(f);
	coverage_fixture = NULL;
	coverage_space = coverage_space_gap = coverage_native_wal_absent = false;
	coverage_space_block = 1;
	coverage_space_mode = coverage_space_target = PCM_STATE_X;
}
static ResourceXApplyResult
coverage_lms_capture(ReplaceFixture *f, const ResourceXSourceDrainWork *work)
{
	ClusterSemanticAdmissionToken admission = { 0 };
	ResourceXGateSnapshot gate;
	ResourceXApplyResult result;

	UT_ASSERT_EQ(MyBackendType, B_LMS);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(
		cluster_semantic_activation_enter(CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1,
										  CLUSTER_SEMANTIC_TARGET_SIDE, &admission),
		CLUSTER_SEMANTIC_ADMISSION_OK);
	result
		= gcs_block_resource_x_acquire_s_source_capture_owned(work, &f->block, &admission, &gate);
	cluster_semantic_activation_leave(&admission);
	return result;
}
static void
capture_without_writeback(bool imported)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPageWalBindingV1 retained;
	ClusterPcmLocalPiFloorV1 floor;
	int refs;

	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	if (imported) {
		coverage_foreign = replace_dependency(&f);
		f.last.source = coverage_foreign.source;
		UT_ASSERT(replace_dependency_plan(&f, true, &coverage_foreign, true));
		rf_page_online_plan_destroy_v1(&f.plan);
	}
	refs = replace_references;
	UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(coverage_aborts, 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT(cluster_page_wal_ref_read_v1(&f.old.source.m.state->pi_carrier.last,
										   f.last.identity.locator, f.last.identity.forknum,
										   f.last.identity.blockno, &retained));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&retained, &f.last));
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.last.source, &floor));
	if (imported)
		UT_ASSERT(floor.unbounded > 0);
	memset(&coverage_foreign, 0, sizeof(coverage_foreign));
	coverage_end(&f);
}
UT_TEST(test_nonsource_revoke_keeps_independent_local_and_carrier_wal)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmResourceXPiCarrier old;
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPageWalBindingV1 foreign;
	ClusterPcmOwnSnapshot quiet;
	ResourceXDecodedFrame witness, receipt;
	ResourceXApplyResult result;
	int refs;

	if (!coverage_start_holder(&f, &work, true, false, true)) {
		UT_ASSERT(false);
		return;
	}
	state = f.old.source.m.state;
	old = state->pi_carrier;
	foreign = replace_dependency(&f);
	refs = replace_references;
	result = coverage_lms_capture(&f, &work);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		goto done;
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	quiet = f.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f.block, 2, 7,
																			&f.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&f.block.common.logical_assertion,
																 &witness),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!witness.body.acquire_witness.has_source_proof);
	UT_ASSERT_EQ(witness.common.assertion_sequence, work.request.assertion_sequence);
	UT_ASSERT_EQ(state->holder_status.destination_node, work.master_node);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT(memcmp(&old.first, &state->pi_carrier.first, sizeof(old.first)) == 0);
	UT_ASSERT(memcmp(&old.last, &state->pi_carrier.last, sizeof(old.last)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.prepared.tag, &local));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.last, &foreign));
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
done:
	coverage_end(&f);
}
UT_TEST(test_lms_supersedes_without_writeback)
{
	capture_without_writeback(false);
}
UT_TEST(test_lms_supersedes_from_another_wal_thread)
{
	capture_without_writeback(true);
}
static bool
coverage_enqueue(ReplaceFixture *f, ResourceXSourceDrainWork *work)
{
	ClusterControlRootResult r = cluster_pi_writeback_source_begin_v1(work, &f->block);
	UT_ASSERT_EQ(r, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	return r == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
UT_TEST(test_reobserve_rearms_only_the_returned_attempt)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };
	ResourceXDecodedFrame forward;

	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_REOBSERVE),
		RESOURCE_X_APPLY_APPLIED);
	/* No unrelated content unlock occurs between returning and claiming. */
	if (!replace_claim(&next) && !replace_claim(&next)) {
		UT_ASSERT(false);
		goto done;
	}
	UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
	UT_ASSERT_EQ(next.r4_record_generation, work.r4_record_generation);
	UT_ASSERT(memcmp(&next.request, &work.request, sizeof(work.request)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_REOBSERVE),
		RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_drain_snapshot_exact(&next, &forward),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(coverage_lms_capture(&f, &next), RESOURCE_X_APPLY_APPLIED);
done:
	coverage_end(&f);
}

static int refs_before_bg_capture;
static bool changed_during_bg_capture;

static void
advance_local_pi_after_bg_sample(void)
{
	ClusterPageWalBindingV1 later;

	if (replace_references == refs_before_bg_capture) {
		object_entry_lock_hook = advance_local_pi_after_bg_sample;
		return;
	}
	later = coverage_fixture->last;
	later.version.mutation_token++;
	later.record_start = later.record_end;
	later.record_end += 24;
	changed_during_bg_capture
		= cluster_pcm_local_pi_record_v1(coverage_fixture->prepared.tag, &later);
}

UT_TEST(test_coverage_reobserve_returns_forward_to_lms)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };
	ResourceXDecodedFrame forward;

	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	if (!coverage_enqueue(&f, &work))
		goto done;
	MyBackendType = B_BG_WRITER;
	refs_before_bg_capture = replace_references;
	changed_during_bg_capture = false;
	object_entry_lock_hook = advance_local_pi_after_bg_sample;
	UT_ASSERT(wb_source_tick());
	object_entry_lock_hook = NULL;
	UT_ASSERT(changed_during_bg_capture);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(wb_notice == NULL && !coverage_input_pinned);
	UT_ASSERT_EQ(f.old.source.m.state->holder_coverage_claimed, 0);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 0);
	MyBackendType = B_LMS;
	if (!replace_claim(&next) && !replace_claim(&next)) {
		UT_ASSERT(false);
		goto done;
	}
	UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
	UT_ASSERT_EQ(next.r4_record_generation, work.r4_record_generation);
	UT_ASSERT(memcmp(&next.request, &work.request, sizeof(work.request)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_drain_snapshot_exact(&next, &forward),
				 RESOURCE_X_APPLY_APPLIED);
	/* LMS reacquired the forward claim. The LIVE page can now be captured
	 * under the fresh cut without another coverage request or plan. */
	{
		int plans = coverage_plans;

		UT_ASSERT_EQ(coverage_lms_capture(&f, &next), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(coverage_plans, plans);
	}
done:
	object_entry_lock_hook = NULL;
	coverage_end(&f);
}
UT_TEST(test_ROOT_lock_contention_keeps_the_same_service_and_PI)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	int refs;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	refs = replace_references;
	if (!coverage_enqueue(&f, &work)) {
		coverage_end(&f);
		return;
	}
	coverage_begin_result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_end(&f);
}
UT_TEST(test_source_wait_trace_follows_the_original_job_across_requeues)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	BufferTag *tag;
	char identity[192];

	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	coverage_enqueue(&f, &work);
	tag = &work.request.logical_assertion.resource;
	snprintf(identity, sizeof(identity),
			 "revision=" UINT64_FORMAT " requester=%d sequence=" UINT64_FORMAT
			 " attempt=" UINT64_FORMAT " resource=%u/%u/%u/%u/%u",
			 wb_shared->inbound_revision, work.request.logical_assertion.requester_node,
			 work.request.assertion_sequence, work.attempt_generation, tag->spcOid, tag->dbOid,
			 tag->relNumber, tag->forkNum, tag->blockNum);
	MyBackendType = B_BG_WRITER;
	coverage_begin_result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	coverage_deferred_logs = 0;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_deferred_logs, 0);

	cluster_trace_tx_identity = true;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_deferred_logs, 1);
	UT_ASSERT(strstr(coverage_last_deferred, "action=WAIT branch=inputs_begin") != NULL);
	UT_ASSERT(strstr(coverage_last_deferred, identity) != NULL);
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_deferred_logs, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);

	coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	coverage_corrupt_page = true;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_deferred_logs, 2);
	UT_ASSERT(strstr(coverage_last_deferred, "action=REQUEUE branch=source_capture") != NULL);
	UT_ASSERT(strstr(coverage_last_deferred, "coverage=space_bytes") != NULL);
	UT_ASSERT(strstr(coverage_last_deferred, identity) != NULL);
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_deferred_logs, 2);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);

	coverage_corrupt_page = false;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	cluster_trace_tx_identity = false;
	coverage_end(&f);
}
UT_TEST(test_old_DATA_completion_does_not_hide_the_new_FORWARD)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame image;
	ResourceXAcquireSSourceState phase = 0;
	ClusterPcmOwnSnapshot native;
	int32 id;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(
					 &f.block, 2, &id, &native, &image, &phase),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(phase, RESOURCE_X_ACQUIRE_S_SOURCE_FORWARD);
	coverage_end(&f);
}
UT_TEST(test_ordinary_job_capacity_release_wakes_the_parked_source)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	wb_shared->inbound_state = WB_RUNNING;
	wb_shared->inbound_pid = MyProcPid;
	wb_shared->inbound_version = 1;
	wb_shared->inbound_revision = 11;
	UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(&work, &f.block),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!replace_claim(&next));
	wb_notice = palloc0(sizeof(*wb_notice));
	wb_notice->revision = 11;
	wb_notice->version = 1;
	wb_server_finish(NULL);
	if (!replace_claim(&next))
		UT_ASSERT(replace_claim(&next));
	UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
	coverage_end(&f);
}
static void
coverage_apply_commit_tombstone(ReplaceFixture *f, BlockNumber blockno,
								ClusterSpaceStructureChange *drop)
{
	PGAlignedBlock payload;
	xl_xact_parsed_commit parsed;
	ClusterSpaceReservation old;
	PGAlignedBlock id_page, reservation_page;
	uint8 mask;
	Size len;

	f->last.rmid = RM_XACT_ID;
	f->last.info = XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO;
	len = coverage_commit_drop(f, &payload, drop);
	UT_ASSERT(len && ParseCommitRecord(f->last.info, (xl_xact_commit *)payload.data, len, &parsed));
	UT_ASSERT_EQ(parsed.nspace_drops, 1);
	UT_ASSERT(cluster_space_structure_wal_decode(parsed.space_drops,
												 CLUSTER_SPACE_STRUCTURE_WAL_BYTES, drop));
	UT_ASSERT(cluster_space_identity_page_encode(
		&drop->identity.expected, drop->identity.before_token, id_page.data, BLCKSZ));
	old = drop->reservation.before;
	UT_ASSERT(cluster_space_reservation_page_encode(&old, drop->reservation.before_token,
													reservation_page.data, BLCKSZ));
	UT_ASSERT_EQ(cluster_space_structure_apply(drop, &old.identity.key, id_page.data,
											   reservation_page.data, BLCKSZ, &mask),
				 CLUSTER_SPACE_IDENTITY_APPLY);
	UT_ASSERT_EQ(mask, 3);
	memcpy(f->page.data, blockno ? reservation_page.data : id_page.data, BLCKSZ);
	PageSetLSNPreserveOrigin(f->page.data, f->last.record_end);
	UT_ASSERT(PageSetLSNOrigin(f->page.data, 0));
}

UT_TEST(test_busy_proof_slot_ignores_unrelated_buffer_releases)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	ClusterSpaceStructureChange drop;
	unsigned lookups;

	coverage_space = true;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	coverage_apply_commit_tombstone(&f, coverage_space_block, &drop);
	wb_shared->inbound_state = WB_RUNNING;
	wb_shared->inbound_version = 1;
	wb_shared->inbound_revision = 11;
	wb_shared->inbound_pid = MyProcPid;
	UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_BAD_STATE);
	lookups = coverage_buffer_lookups;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	for (int n = 0; n < 16; n++) {
		cluster_pcm_lock_resource_x_source_drain_content_released();
		if (replace_claim(&next) || replace_claim(&next)) {
			UT_ASSERT_EQ(coverage_lms_capture(&f, &next), RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &next, RESOURCE_X_APPLY_BAD_STATE),
						 RESOURCE_X_APPLY_APPLIED);
		}
	}
	UT_ASSERT_EQ(coverage_buffer_lookups, lookups);
	wb_notice = palloc0(sizeof(*wb_notice));
	wb_notice->revision = 11;
	wb_notice->version = 1;
	wb_server_finish(NULL);
	UT_ASSERT(replace_claim(&next) || replace_claim(&next));
	UT_ASSERT_EQ(coverage_lms_capture(&f, &next), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(wb_shared->source_request.work.attempt_generation, next.attempt_generation);
	coverage_end(&f);
}

UT_TEST(test_incomplete_input_waits_then_finishes_once)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	int refs;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	refs = replace_references;
	coverage_enqueue(&f, &work);
	coverage_input_wait = true;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT(!coverage_input_pinned);
	UT_ASSERT_EQ(coverage_plans, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_input_wait = false;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plans, 1);
	UT_ASSERT_EQ(coverage_releases, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_end(&f);
}
UT_TEST(test_ready_WAL_cut_resumes_with_clock_stopped)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };
	ClusterPcmResourceXPiCarrier saved;
	int refs;

	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(f.prepared.tag.forkNum, SPACE_FORKNUM);
	UT_ASSERT_EQ(f.prepared.tag.blockNum, 1);
	UT_ASSERT_EQ(f.prepared.pcm_state, PCM_STATE_X);
	saved = f.old.source.m.state->pi_carrier;
	refs = replace_references;
	UT_ASSERT(coverage_enqueue(&f, &work));
	MyBackendType = B_BG_WRITER;
	coverage_clock = 1000000;
	coverage_clock_fixed = coverage_input_wait = true;
	wb_shared->source_yielded_us = 1; /* A peer arrived before the first proof step. */
	UT_ASSERT(wb_source_tick());
	UT_ASSERT(!coverage_input_pinned && coverage_plans == 0);
	coverage_cut = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	coverage_clock += 10000000;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plan_attempts, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	UT_ASSERT(!cluster_pi_writeback_bgwriter_needs_wakeup_v1());
	UT_ASSERT(memcmp(&saved, &f.old.source.m.state->pi_carrier, sizeof(saved)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_cut = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	coverage_input_wait = false;
	/* A nested WALR wait may clear the latch. The terminal cut stays runnable. */
	UT_ASSERT(cluster_pi_writeback_bgwriter_needs_wakeup_v1());
	UT_ASSERT(cluster_pi_writeback_bgwriter_needs_wakeup_v1());
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plans, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(wb_notice == NULL && !coverage_input_pinned);
	UT_ASSERT_EQ(coverage_releases, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(replace_references, refs);
	MyBackendType = B_LMS;
	/* The background job released the original attempt. On the same clock
	 * tick the next drain may claim only the matching request and publish it. */
	if (replace_claim(&next) || replace_claim(&next)) {
		UT_ASSERT(memcmp(&next.request, &work.request, sizeof(next.request)) == 0);
		UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.block, 2, 7, &f.prepared, &f.finished),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &next, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
	} else
		UT_ASSERT(false);
	coverage_cut = CLUSTER_CONTROL_ROOT_ABSENT;
	coverage_clock_fixed = false;
	coverage_end(&f);
}

UT_TEST(test_WAL_wait_yields_only_to_a_registered_physical_offer)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	ClusterPcmResourceXPiCarrier pi;

	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	pi = f.old.source.m.state->pi_carrier;
	coverage_enqueue(&f, &work);
	coverage_clock = 1000000;
	coverage_clock_fixed = coverage_input_wait = true;
	coverage_plan_attempts = 0;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	coverage_cut = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	for (unsigned i = 0; i < 8; i++)
		UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plan_attempts, 1);
	UT_ASSERT(!coverage_input_pinned);
	coverage_clock += WB_RETRY_US;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plan_attempts, 1);
	coverage_cut = CLUSTER_CONTROL_ROOT_ABSENT;
	coverage_clock += 10000000;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	UT_ASSERT_EQ(wb_shared->source_request.work.attempt_generation, work.attempt_generation);
	/* The endpoint tests exercise authenticated LMON registration/replay.
	 * Keep the clock fixed throughout the bgwriter handback. */
	wb_shared->source_yielded_us = 1;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(wb_notice == NULL && !coverage_input_pinned);
	UT_ASSERT(!f.old.source.m.state->holder_coverage_claimed);
	UT_ASSERT(memcmp(&pi, &f.old.source.m.state->pi_carrier, sizeof(pi)) == 0);
	MyBackendType = B_LMS;
	UT_ASSERT(replace_claim(&next) || replace_claim(&next));
	UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(&next, &f.block),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&next, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	wb_shared->source_yielded_us = 0;
	wb_shared->inbound_state = WB_RUNNING;
	wb_shared->inbound_version = 1;
	wb_shared->inbound_pid = MyProcPid;
	wb_notice = palloc0(sizeof(*wb_notice));
	wb_notice->version = 1;
	wb_notice->revision = wb_shared->inbound_revision;
	wb_server_finish(NULL);
	UT_ASSERT(replace_claim(&next) || replace_claim(&next));
	coverage_enqueue(&f, &next);
	MyBackendType = B_BG_WRITER;
	coverage_input_wait = false;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plans, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	coverage_clock_fixed = false;
	coverage_end(&f);
}
UT_TEST(test_unproved_current_retains_service_and_old_PI_then_rebuilds)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	ClusterPcmResourceXPiCarrier carrier;
	int refs;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	carrier = f.old.source.m.state->pi_carrier;
	refs = replace_references;
	coverage_enqueue(&f, &work);
	coverage_corrupt_page = true;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&carrier, &f.old.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	UT_ASSERT_EQ(coverage_aborts, 1);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_corrupt_page = false;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(coverage_plans, 2);
	coverage_end(&f);
}
UT_TEST(test_input_revalidation_failure_does_not_cancel_master_service)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	coverage_enqueue(&f, &work);
	coverage_input_current = false;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
	coverage_input_current = true;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	coverage_end(&f);
}
UT_TEST(test_BG_ERROR_requeues_the_original_job_and_claim)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	ClusterPiWritebackNoticeV1 *aborted;
	volatile bool caught = false;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	coverage_enqueue(&f, &work);
	coverage_capture_error = true;
	MyBackendType = B_BG_WRITER;
	PG_TRY();
	{
		(void)wb_source_tick();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	aborted = wb_notice;
	wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
	UT_ASSERT(wb_notice == NULL);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	/* Native input ResourceOwner callbacks are a provider seam here. */
	cluster_thread_recovery_fabric_plan_destroy_v1(&aborted->plan);
	cluster_wal_inputs_release_v1(&aborted->inputs);
	pfree(aborted);
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(coverage_plans, 2);
	coverage_end(&f);
}
UT_TEST(test_exact_cancel_preserves_PI_and_late_job_cannot_touch_successor)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };
	ResourceXDecodedFrame block, forged;
	ClusterPcmResourceXPiCarrier carrier;
	int refs;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	carrier = f.old.source.m.state->pi_carrier;
	refs = replace_references;
	coverage_enqueue(&f, &work);
	forged = f.block;
	forged.body.acquire_decision.source_service_generation++;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &forged, false, true),
		RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&carrier, &f.old.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	f.block.common.base_authority_generation = f.block.common.authority_generation++;
	f.block.body.acquire_decision.source_service_generation++;
	UT_ASSERT(replace_block_encode(&f));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_APPLIED);
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(coverage_plans, 0);
	MyBackendType = B_LMS;
	if (!replace_claim(&next))
		UT_ASSERT(replace_claim(&next));
	UT_ASSERT(next.attempt_generation > work.attempt_generation);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&next, &block),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(block.common.authority_generation, f.block.common.authority_generation);
	UT_ASSERT_EQ(replace_references, refs);
	coverage_end(&f);
}
UT_TEST(test_duplicate_begin_cannot_unclaim_an_existing_job)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame block;
	ClusterWalSourceRef saved;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	coverage_enqueue(&f, &work);
	saved = local_pi_writer;
	local_pi_writer.claim.database_incarnation++;
	UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(&work, &f.block),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_APPLIED);
	local_pi_writer = saved;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	coverage_end(&f);
}
/* The remote master may have consumed the ACK before its sender callback.
 * The real old settlement, ACK transport, PCM work and background job run. */
static bool
capacity_start(ReplaceFixture *f, ResourceXSourceDrainWork *work)
{
	return coverage_start_phase(f, work, false, false);
}
static void
capacity_wait(ReplaceFixture *f, const ResourceXSourceDrainWork *work)
{
	ResourceXApplyResult result = coverage_lms_capture(f, work);

	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(coverage_buffer_lookups, 0);
	UT_ASSERT_EQ(coverage_aborts, 0);
	UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(work, &f->block),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(f->old.source.m.state->holder_coverage_claimed, 0);
	UT_ASSERT_EQ(coverage_plans, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(work, result),
				 RESOURCE_X_APPLY_APPLIED);
}
static void
capacity_finish(ReplaceFixture *f)
{
	ResourceXSourceDrainWork next;
	if (!replace_claim(&next))
		UT_ASSERT(replace_claim(&next));
	UT_ASSERT_EQ(coverage_lms_capture(f, &next), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(coverage_plans, 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&next, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
}
UT_TEST(test_remote_successor_waits_for_original_ACK_callback)
{
	for (int staged = 0; staged < 2; staged++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work, next;
		ResourceXIntentSlot ack;
		ClusterPcmResourceXPiCarrier carrier;
		int refs;
		bool self_reclaimed;
		if (!capacity_start(&f, &work)) {
			coverage_end(&f);
			return;
		}
		if (staged)
			ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
		else
			ack = f.old.source.m.state->holder_status_intent.slot;
		carrier = f.old.source.m.state->pi_carrier;
		refs = replace_references;
		capacity_wait(&f, &work);
		UT_ASSERT(memcmp(&ack, &f.old.source.m.state->holder_status_intent.slot, sizeof(ack)) == 0);
		UT_ASSERT(memcmp(&carrier, &f.old.source.m.state->pi_carrier, sizeof(carrier)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		/* A probe can finish its prior pass before seeing a new release. */
		self_reclaimed = replace_claim(&next) || replace_claim(&next);
		UT_ASSERT(!self_reclaimed);
		if (self_reclaimed)
			(void)cluster_pcm_lock_resource_x_source_drain_complete_exact(
				&next, RESOURCE_X_APPLY_LOCAL_WAIT);
		if (!staged)
			ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&ack, true, ++fake_pcm_clock_us));
		capacity_finish(&f);
		UT_ASSERT_EQ(replace_references, refs);
		coverage_end(&f);
	}
}
UT_TEST(test_failed_ACK_keeps_old_send_and_new_service)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	ResourceXIntentSlot ack;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	capacity_wait(&f, &work);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, false,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(f.old.source.m.state->holder_status_intent.slot.state,
				 RESOURCE_X_INTENT_SLOT_ARMED);
	UT_ASSERT(!replace_claim(&next));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
					 &f.old.source.m.state->holder_status_intent.slot, ++fake_pcm_clock_us, &ack),
				 RESOURCE_X_INTENT_NOT_DUE);
	/* Advance the clock leaf through the unchanged 500ms transport backoff. */
	fake_pcm_clock_us += 500000;
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	capacity_finish(&f);
	coverage_end(&f);
}
UT_TEST(test_DATA_before_ACK_keeps_successor_and_finishes_without_old_body)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	ResourceXIntentSlot ack;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	capacity_wait(&f, &work);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT(!replace_claim(&next));
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	capacity_finish(&f);
	coverage_end(&f);
}
UT_TEST(test_duplicate_FORWARD_and_old_settlement_preserve_parked_service)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 78, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 62),
				 RESOURCE_X_APPLY_STALE);
	f.block.body.acquire_decision.source_service_generation++;
	UT_ASSERT(replace_block_encode(&f));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(clean_receive(&f.request), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	coverage_end(&f);
}
UT_TEST(test_cancel_preserves_old_ACK_PI_and_rejects_late_callback)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXIntentSlot ack;
	ClusterPcmResourceXPiCarrier carrier;
	ResourceXDecodedFrame block;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	carrier = f.old.source.m.state->pi_carrier;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&carrier, &f.old.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	UT_ASSERT(memcmp(&ack, &f.old.source.m.state->holder_status_intent.slot, sizeof(ack)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_APPLIED);
	capacity_finish(&f);
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			 ++fake_pcm_clock_us));
	coverage_end(&f);
}
UT_TEST(test_ACK_release_between_busy_and_rearm_is_not_lost)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXIntentSlot ack;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(&work, &f.block),
				 CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_BAD_STATE),
		RESOURCE_X_APPLY_APPLIED);
	capacity_finish(&f);
	coverage_end(&f);
}
UT_TEST(test_malformed_ACK_cannot_admit_successor)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	if (!replace_start(&f, false))
		return;
	f.old.source.m.state->holder_status_intent.slot.authority_generation++;
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	replace_end(&f);
}
UT_TEST(test_unsettled_transport_cannot_be_displaced_by_successor)
{
	ReplaceFixture f;
	ClusterPcmResourceXMasterState before;
	if (!replace_start_phase(&f, 0))
		return;
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->holder_coverage_forward.valid,
				 RESOURCE_X_HOLDER_SOURCE_FORWARD);
	/* Only the successor's control is parked. The old transport, both
	 * physical slots, PI and WAL must be byte-for-byte unchanged. */
	before.holder_coverage_forward = f.old.source.m.state->holder_coverage_forward;
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(clean_receive(&f.request), RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	replace_end(&f);
}

UT_TEST(test_DATA_already_retired_before_FORWARD_keeps_ACK_owner)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXIntentSlot ack;
	if (!coverage_start_phase(&f, &work, false, true)) {
		coverage_end(&f);
		return;
	}
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	capacity_wait(&f, &work);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	capacity_finish(&f);
	coverage_end(&f);
}
UT_TEST(test_original_intent_completion_also_releases_capacity)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXIntentSlot ack;
	if (!capacity_start(&f, &work)) {
		coverage_end(&f);
		return;
	}
	ack = clean_stage(&f.old.source.m.state->holder_status_intent.slot);
	capacity_wait(&f, &work);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&ack));
	capacity_finish(&f);
	coverage_end(&f);
}
UT_TEST(test_unproved_prior_domain_cannot_use_ACK_capacity)
{
	for (int domain = 0; domain < 4; domain++) {
		ReplaceFixture f;
		ClusterPcmResourceXMasterState before;
		ResourceXApplyResult result;
		if (!replace_start(&f, false))
			return;
		if (domain == 0)
			f.block.body.acquire_decision.resource_binding++;
		else if (domain == 1)
			f.block.common.master_session_incarnation++;
		else if (domain == 2)
			f.block.common.resource_formation++;
		else {
			f.block.common.authority_generation--;
			f.block.common.base_authority_generation--;
		}
		UT_ASSERT(replace_block_encode(&f));
		before = *f.old.source.m.state;
		result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61);
		UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		replace_end(&f);
	}
}
/* Original cleanup bodies run below. Native ROOT/WALR ResourceOwner
 * callbacks are explicit provider leaves, as in the existing ERROR case. */
static unsigned lifecycle_scenarios;
static ClusterPiWritebackNoticeV1 *
lifecycle_pause(ReplaceFixture *f, ResourceXSourceDrainWork *work, unsigned cut)
{
	volatile bool caught = false;
	CurrentResourceOwner = (ResourceOwner)1;
	if (!coverage_start(f, work)) {
		UT_ASSERT(false);
		return NULL;
	}
	lifecycle_scenarios++;
	UT_ASSERT(coverage_enqueue(f, work));
	MyBackendType = B_BG_WRITER;
	if (cut == 0)
		coverage_begin_result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	else if (cut == 1)
		coverage_input_wait = true;
	else
		coverage_capture_error = true;
	PG_TRY();
	{
		UT_ASSERT(wb_source_tick());
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT_EQ(caught, cut == 2);
	UT_ASSERT(wb_notice != NULL);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	UT_ASSERT_EQ(wb_shared->inbound_pid, MyProcPid);
	UT_ASSERT_EQ(f->old.source.m.state->holder_coverage_claimed, 1);
	return wb_notice;
}
static void
lifecycle_native_release(ClusterPiWritebackNoticeV1 *old)
{
	UT_ASSERT(wb_notice != old);
	cluster_thread_recovery_fabric_plan_destroy_v1(&old->plan);
	cluster_wal_inputs_release_v1(&old->inputs);
	pfree(old);
}
static void
lifecycle_service_current(ReplaceFixture *f, const ResourceXSourceDrainWork *work,
						  const WritebackSourceRequest *saved,
						  const ClusterPcmResourceXPiCarrier *pi, int refs)
{
	ResourceXDecodedFrame retained;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(work, &retained),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&retained, &f->block, sizeof(retained)) == 0);
	UT_ASSERT(memcmp(&wb_shared->source_request, saved, sizeof(*saved)) == 0);
	UT_ASSERT(memcmp(pi, &f->old.source.m.state->pi_carrier, sizeof(*pi)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
}
static void
lifecycle_finish(ReplaceFixture *f)
{
	ResourceXSourceDrainWork next = { 0 };
	coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	coverage_input_wait = coverage_capture_error = false;
	coverage_input_current = true;
	MyBackendType = B_BG_WRITER;
	if (!wb_source_tick()) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(wb_notice == NULL);
	MyBackendType = B_LMS;
	if (!replace_claim(&next) && !replace_claim(&next)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&next, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
}
static void
lifecycle_owner_release(bool commit)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		WritebackSourceRequest saved;
		ClusterPcmResourceXPiCarrier pi;
		int refs;
		ClusterPiWritebackNoticeV1 *old = lifecycle_pause(&f, &work, cut);
		if (!old) {
			coverage_end(&f);
			return;
		}
		saved = wb_shared->source_request;
		pi = f.old.source.m.state->pi_carrier;
		refs = replace_references;
		wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, commit, true, NULL);
		UT_ASSERT(wb_notice == NULL);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		UT_ASSERT_EQ(wb_shared->inbound_pid, 0);
		lifecycle_service_current(&f, &work, &saved, &pi, refs);
		lifecycle_native_release(old);
		lifecycle_finish(&f);
		coverage_end(&f);
	}
}
UT_TEST(test_source_job_abort_cleanup_preserves_original_service)
{
	lifecycle_owner_release(false);
}
UT_TEST(test_source_job_commit_cleanup_preserves_original_service)
{
	lifecycle_owner_release(true);
}
UT_TEST(test_unrelated_ResourceOwner_cannot_take_running_source_job)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPiWritebackNoticeV1 *old = lifecycle_pause(&f, &work, cut);
		if (!old) {
			coverage_end(&f);
			return;
		}
		CurrentResourceOwner = (ResourceOwner)2;
		wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		UT_ASSERT(wb_notice == old);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
		CurrentResourceOwner = (ResourceOwner)1;
		lifecycle_finish(&f);
		coverage_end(&f);
	}
}
UT_TEST(test_late_release_phases_cannot_take_source_job)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPiWritebackNoticeV1 *old = lifecycle_pause(&f, &work, cut);
		if (!old) {
			coverage_end(&f);
			return;
		}
		wb_resource_release(RESOURCE_RELEASE_LOCKS, false, true, NULL);
		UT_ASSERT(wb_notice == old);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
		wb_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, true, NULL);
		UT_ASSERT(wb_notice == old);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
		lifecycle_finish(&f);
		coverage_end(&f);
	}
}
UT_TEST(test_original_BG_exit_requeues_and_replacement_owner_finishes)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		WritebackSourceRequest saved;
		ClusterPcmResourceXPiCarrier pi;
		int refs, pid = MyProcPid;
		ClusterPiWritebackNoticeV1 *old = lifecycle_pause(&f, &work, cut);
		if (!old) {
			coverage_end(&f);
			return;
		}
		saved = wb_shared->source_request;
		pi = f.old.source.m.state->pi_carrier;
		refs = replace_references;
		wb_shared->bgwriter_pid = MyProcPid;
		wb_shared->bgwriter_procno = 3;
		wb_exit(0, (Datum)0);
		UT_ASSERT(wb_notice == NULL);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		UT_ASSERT_EQ(wb_shared->inbound_pid, 0);
		UT_ASSERT_EQ(wb_shared->bgwriter_pid, 0);
		UT_ASSERT_EQ(wb_shared->bgwriter_procno, -1);
		lifecycle_service_current(&f, &work, &saved, &pi, refs);
		lifecycle_native_release(old);
		/* Process identity/ResourceOwner are native-provider inputs; the new
		 * job still has to acquire the real original shared request. */
		MyProcPid++;
		CurrentResourceOwner = (ResourceOwner)2;
		lifecycle_finish(&f);
		MyProcPid = pid;
		CurrentResourceOwner = (ResourceOwner)1;
		coverage_end(&f);
	}
}
UT_TEST(test_BG_exit_does_not_remove_another_worker_registration)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPiWritebackNoticeV1 *old = lifecycle_pause(&f, &work, cut);
		if (!old) {
			coverage_end(&f);
			return;
		}
		wb_shared->bgwriter_pid = MyProcPid + 1;
		wb_shared->bgwriter_procno = 3;
		wb_exit(0, (Datum)0);
		UT_ASSERT(wb_notice == NULL);
		UT_ASSERT_EQ(wb_shared->bgwriter_pid, MyProcPid + 1);
		UT_ASSERT_EQ(wb_shared->bgwriter_procno, 3);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		lifecycle_native_release(old);
		lifecycle_finish(&f);
		coverage_end(&f);
	}
}
UT_TEST(test_exact_cancel_during_BG_wait_keeps_old_PI_and_WAL)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ResourceXDecodedFrame block;
		ClusterPcmResourceXPiCarrier pi;
		int refs;
		if (!lifecycle_pause(&f, &work, cut)) {
			coverage_end(&f);
			return;
		}
		pi = f.old.source.m.state->pi_carrier;
		refs = replace_references;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
			RESOURCE_X_APPLY_APPLIED);
		coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		coverage_input_wait = coverage_capture_error = false;
		UT_ASSERT(wb_source_tick());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT(wb_notice == NULL);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &block),
					 RESOURCE_X_APPLY_STALE);
		UT_ASSERT(memcmp(&pi, &f.old.source.m.state->pi_carrier, sizeof(pi)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		coverage_end(&f);
	}
}
UT_TEST(test_cancel_before_BG_claim_never_starts_new_image_capture)
{
	for (unsigned queued = 0; queued < 2; queued++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		int refs;
		if (!coverage_start(&f, &work)) {
			UT_ASSERT(false);
			return;
		}
		lifecycle_scenarios++;
		refs = replace_references;
		if (queued)
			UT_ASSERT(coverage_enqueue(&f, &work));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
			RESOURCE_X_APPLY_APPLIED);
		MyBackendType = B_BG_WRITER;
		UT_ASSERT_EQ(wb_source_tick(), queued != 0);
		UT_ASSERT_EQ(coverage_plans, 0);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(replace_references, refs);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
		coverage_end(&f);
	}
}
UT_TEST(test_late_cancel_cannot_undo_transferred_carrier_or_native_work)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next;
	ClusterPcmResourceXMasterState before;
	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	lifecycle_scenarios++;
	UT_ASSERT(coverage_enqueue(&f, &work));
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
		RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	MyBackendType = B_LMS;
	if (!replace_claim(&next))
		UT_ASSERT(replace_claim(&next));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &f.block, false, true),
		RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&next, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	coverage_end(&f);
}
UT_TEST(test_frozen_gate_keeps_unproved_source_debt)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ResourceXGateSnapshot gate;
		ClusterPcmResourceXPiCarrier pi;
		int refs;
		if (!lifecycle_pause(&f, &work, cut)) {
			coverage_end(&f);
			return;
		}
		pi = f.old.source.m.state->pi_carrier;
		refs = replace_references;
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
		coverage_begin_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		coverage_input_wait = coverage_capture_error = false;
		coverage_expected_fail_closed = true;
		coverage_refusals = 0;
		UT_ASSERT(wb_source_tick());
		coverage_expected_fail_closed = false;
		UT_ASSERT_EQ(coverage_refusals, 1);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		UT_ASSERT(!cluster_pcm_lock_resource_x_gate_open_exact(work.request.resource_formation));
		UT_ASSERT(memcmp(&pi, &f.old.source.m.state->pi_carrier, sizeof(pi)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		coverage_end(&f);
	}
}
UT_TEST(test_forged_cancel_identity_cannot_clear_original_source_job)
{
	for (unsigned cut = 0; cut < 7; cut++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work, forged;
		ResourceXDecodedFrame block;
		ClusterPcmResourceXMasterState before;
		ResourceXApplyResult result;
		if (!coverage_start(&f, &work)) {
			UT_ASSERT(false);
			return;
		}
		lifecycle_scenarios++;
		UT_ASSERT(coverage_enqueue(&f, &work));
		forged = work;
		block = f.block;
		if (cut == 0)
			forged.r4_record_generation++;
		else if (cut == 1)
			forged.authenticated_connection_generation++;
		else if (cut == 2)
			forged.attempt_generation += 2;
		else if (cut == 3)
			forged.request.master_session_incarnation++;
		else if (cut == 4)
			forged.request.logical_assertion.resource.blockNum++;
		else if (cut == 5)
			forged.request.resource_formation++;
		else
			block.body.acquire_decision.source_service_generation++;
		before = *f.old.source.m.state;
		result
			= cluster_pcm_lock_resource_x_source_coverage_claim_exact(&forged, &block, false, true);
		UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		lifecycle_finish(&f);
		coverage_end(&f);
	}
}
UT_TEST(test_old_owner_cleanup_cannot_consume_replacement_BG_notice)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPiWritebackNoticeV1 *old, *next;
	old = lifecycle_pause(&f, &work, 1);
	if (!old) {
		coverage_end(&f);
		return;
	}
	wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(wb_notice == NULL);
	lifecycle_native_release(old);
	CurrentResourceOwner = (ResourceOwner)2;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(wb_source_tick());
	next = wb_notice;
	UT_ASSERT(next != NULL);
	CurrentResourceOwner = (ResourceOwner)1;
	wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(wb_notice == next);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	CurrentResourceOwner = (ResourceOwner)2;
	lifecycle_finish(&f);
	CurrentResourceOwner = (ResourceOwner)1;
	coverage_end(&f);
	printf("# source lifecycle scenarios=%u; native input cleanup is a provider boundary\n",
		   lifecycle_scenarios);
}

UT_TEST(test_legacy_queued_reservation_covers_old_PI_and_actual_holder_bytes)
{
	for (int fault = 0; fault < 5; fault++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ResourceXDecodedFrame retained;
		int refs;
		coverage_space = true;
		coverage_space_gap = fault == 1;
		if (!coverage_start_phase(&f, &work, true, false)) {
			UT_ASSERT(false);
			coverage_space = false;
			return;
		}
		UT_ASSERT_EQ(f.prepared.pcm_state, PCM_STATE_X);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 0);
		{
			ClusterPageWalBindingV1 local = f.last;
			local.record_crc += fault == 4;
			UT_ASSERT(cluster_pcm_local_pi_record_v1(f.prepared.tag, &local));
		}
		refs = replace_references;
		if (fault == 2)
			coverage_space_page(&f.last, 28, f.page.data);
		if (fault == 3)
			f.page.data[BLCKSZ - 1] = 9;
		UT_ASSERT(coverage_enqueue(&f, &work));
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		MyBackendType = B_BG_WRITER;
		cluster_trace_tx_identity = true;
		UT_ASSERT(wb_source_tick());
		UT_ASSERT_EQ(wb_shared->inbound_state, fault ? WB_QUEUED : WB_EMPTY);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, fault ? 0 : 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(replace_references, refs);
		if (fault) {
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(&work, &retained),
				RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(strstr(coverage_last_deferred, (fault == 1 || fault == 4)
														 ? "coverage=space_ancestry"
														 : "coverage=space_bytes")
					  != NULL);
		}
		if (!fault) {
			ResourceXSourceDrainWork next = { 0 };

			UT_ASSERT_EQ(coverage_releases, 1);
			UT_ASSERT(!coverage_input_pinned && wb_notice == NULL);
			/* No idle slice between the real ADVANCE proof and the next LMS turn. */
			coverage_clock_fixed = true;
			UT_ASSERT(replace_claim(&next) || replace_claim(&next));
			UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
			UT_ASSERT(memcmp(&next.request, &work.request, sizeof(next.request)) == 0);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
							 &f.block, 2, 7, &f.prepared, &f.finished),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &next, RESOURCE_X_APPLY_APPLIED),
						 RESOURCE_X_APPLY_APPLIED);
			coverage_clock_fixed = false;
		}
		cluster_trace_tx_identity = false;
		coverage_end(&f);
		coverage_space = false;
	}
}

static void
space_version_handoff(BlockNumber blockno, PcmState holder, PcmState target, bool via_lms)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	ResourceXDecodedFrame image;
	ResourceXWireReject reject;
	ClusterPageWalBindingV1 binding;
	ResourceXApplyResult result;
	int refs;

	coverage_space = true;
	coverage_space_block = blockno;
	coverage_space_mode = holder;
	coverage_space_target = target;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	UT_ASSERT_EQ(work.request.logical_assertion.resource.forkNum, SPACE_FORKNUM);
	UT_ASSERT_EQ(work.request.logical_assertion.resource.blockNum, blockno);
	UT_ASSERT_EQ(work.request.target_mode, target);
	UT_ASSERT_EQ(f.prepared.pcm_state, holder);
	if (target == PCM_STATE_S) {
		f.page.data[((PageHeader)f.page.data)->pd_lower] ^= 1;
		coverage_expected_fail_closed = true;
		UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		coverage_expected_fail_closed = false;
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		f.page.data[((PageHeader)f.page.data)->pd_lower] ^= 1;
		((PageHeader)f.page.data)->pd_checksum ^= 1;
	} else {
		/* The WAL source may differ from this holder. A numerically high
		 * node prefix must not turn a logical regression into a new image. */
		ClusterPageWalBindingV1 forward = f.last;
		for (int i = 0; i < 3; i++) {
			f.last = forward;
			if (i == 2)
				f.last.version.segment_incarnation[0] ^= 0x7f;
			else
				f.last.version.mutation_token
					= (UINT64_C(1) << 56)
					  | (scn_local(f.old.last.version.mutation_token) - (i == 0));
			coverage_space_page(&f.last, 27, f.page.data);
			coverage_expected_fail_closed = true;
			result = via_lms ? coverage_lms_capture(&f, &work)
							 : cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
								   &work, 7, &f.prepared, f.page.data, &f.last, 83, 61, false);
			coverage_expected_fail_closed = false;
			UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
			UT_ASSERT_EQ(replace_references, refs);
		}
		f.last = forward;
		coverage_space_page(&f.last, 27, f.page.data);
	}
	result = via_lms ? coverage_lms_capture(&f, &work)
					 : cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						   &work, 7, &f.prepared, f.page.data, &f.last, 83, 61, false);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	if (result == RESOURCE_X_APPLY_APPLIED) {
		const ClusterPcmResourceXMasterState *state = f.old.source.m.state;
		UT_ASSERT_EQ(state->pi_carrier.pi_revision,
					 before.pi_carrier.pi_revision + (target == PCM_STATE_X));
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT(memcmp(&before.pi_carrier.first, &state->pi_carrier.first,
						 sizeof(before.pi_carrier.first))
				  == 0);
		UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.last, f.last.identity.locator,
											   SPACE_FORKNUM, blockno, &binding));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&binding, &f.last));
		UT_ASSERT(cluster_resource_x_wire_decode(
			RESOURCE_X_MSG_IMAGE_OR_GRANT, state->holder_image.payload,
			state->holder_image.payload_bytes, &image, &reject));
		UT_ASSERT_EQ(image.common.authority_generation, f.block.common.authority_generation);
		UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes,
						 target == PCM_STATE_S ? f.old.source.page.data : f.page.data, BLCKSZ)
				  == 0);
	}
	UT_ASSERT_EQ(replace_references, refs);
	coverage_end(&f);
}

UT_TEST(space_identity_x_forward_uses_version)
{
	space_version_handoff(0, PCM_STATE_X, PCM_STATE_X, true);
}
UT_TEST(space_reservation_x_forward_uses_version)
{
	space_version_handoff(1, PCM_STATE_X, PCM_STATE_X, true);
}
UT_TEST(space_identity_equal_successor_keeps_body)
{
	space_version_handoff(0, PCM_STATE_X, PCM_STATE_S, true);
}
UT_TEST(space_reservation_equal_successor_keeps_body)
{
	space_version_handoff(1, PCM_STATE_S, PCM_STATE_S, true);
}
UT_TEST(space_identity_newer_replaces_pi)
{
	space_version_handoff(0, PCM_STATE_X, PCM_STATE_X, false);
}
UT_TEST(space_reservation_newer_replaces_pi)
{
	space_version_handoff(1, PCM_STATE_X, PCM_STATE_X, false);
}


/* Seed the same well-formed bytes on both sides with a segment incarnation
 * that disagrees with the actual retained WAL. Byte equality cannot prove it. */
static void
space_seed_other_incarnation(Page page, ClusterPageWalBindingV1 *binding)
{
	ClusterPageWalBindingV1 other = *binding;

	other.version.segment_incarnation[0] ^= 0x7f;
	coverage_space_page(&other, 17, page);
}

/* A clean disk mirror can lack a native binding. Only a typed, identical
 * SPACE page may borrow the retained PI body for this new request. */
static void
space_equal_unbound(BlockNumber blockno, PcmState holder, PcmState target)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	ResourceXDecodedFrame image;
	ResourceXWireReject reject;
	ResourceXApplyResult applied;
	int refs;
	bool ready;

	coverage_space = true;
	coverage_space_block = blockno;
	coverage_space_mode = holder;
	coverage_space_target = target;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	for (int fault = 0; fault < 10; fault++) {
		ClusterPageWalBindingV1 typed = f.old.last;

		memset(&f.last, 0, sizeof(f.last));
		if (fault == 0)
			typed.version.segment_incarnation[0] ^= 0x7f;
		else if (fault == 1)
			typed.source.claim.database_incarnation++;
		else if (fault == 2)
			typed.version.mutation_token++;
		else if (fault == 3)
			typed.identity.locator.relNumber++;
		else if (fault == 4)
			f.last.record_crc = 123;
		else if (fault == 5) {
			f.last = f.old.last;
			f.last.record_crc++;
		} else if (fault == 6)
			f.prepared.semantic_buf_state |= BM_DIRTY;
		else if (fault == 8)
			f.prepared.semantic_buf_state |= BM_JUST_DIRTIED;
		else if (fault == 9)
			f.prepared.semantic_buf_state |= BM_CHECKPOINT_NEEDED;
		coverage_space_page(&typed, 17, f.page.data);
		if (fault == 7)
			f.page.data[((PageHeader)f.page.data)->pd_lower] ^= 1;
		coverage_expected_fail_closed = true;
		applied = coverage_lms_capture(&f, &work);
		coverage_expected_fail_closed = false;
		UT_ASSERT(applied != RESOURCE_X_APPLY_APPLIED && applied != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		f.prepared.semantic_buf_state &= ~(BM_DIRTY | BM_JUST_DIRTIED | BM_CHECKPOINT_NEEDED);
	}
	memcpy(f.page.data, f.old.source.page.data, BLCKSZ);
	PageSetLSNPreserveOrigin(f.page.data, f.old.last.record_end + 8);
	((PageHeader)f.page.data)->pd_checksum ^= 1;
	coverage_expected_fail_closed = true;
	applied = coverage_lms_capture(&f, &work);
	coverage_expected_fail_closed = false;
	UT_ASSERT_EQ(applied, RESOURCE_X_APPLY_APPLIED);
	if (applied == RESOURCE_X_APPLY_APPLIED) {
		const ClusterPcmResourceXMasterState *now = f.old.source.m.state;
		UT_ASSERT_EQ(now->pi_carrier.pi_revision, before.pi_carrier.pi_revision);
		UT_ASSERT(
			memcmp(&now->pi_carrier.first, &before.pi_carrier.first, sizeof(now->pi_carrier.first))
			== 0);
		UT_ASSERT(
			memcmp(&now->pi_carrier.last, &before.pi_carrier.last, sizeof(now->pi_carrier.last))
			== 0);
		UT_ASSERT_EQ(now->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(now->pi_carrier.pi_refs, 1);
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT,
												 now->holder_image.payload,
												 now->holder_image.payload_bytes, &image, &reject));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(
			&image.body.acquire_image.original_image.page_wal, &f.old.last));
		UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes, f.old.source.page.data,
						 BLCKSZ)
				  == 0);
		UT_ASSERT_EQ(image.common.authority_generation, f.block.common.authority_generation);
	}
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	coverage_end(&f);

	coverage_space = true;
	coverage_space_block = blockno;
	coverage_space_mode = holder;
	coverage_space_target = target;
	pi_seed_page = space_seed_other_incarnation;
	ready = coverage_start_phase(&f, &work, true, false);
	pi_seed_page = NULL;
	if (!ready) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	memset(&f.last, 0, sizeof(f.last));
	memcpy(f.page.data, f.old.source.page.data, BLCKSZ);
	coverage_expected_fail_closed = true;
	applied = coverage_lms_capture(&f, &work);
	coverage_expected_fail_closed = false;
	UT_ASSERT_EQ(applied, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	coverage_end(&f);
}
UT_TEST(space_identity_clean_unbound_equal_handoff)
{
	space_equal_unbound(0, PCM_STATE_X, PCM_STATE_X);
}
UT_TEST(space_reservation_clean_unbound_equal_handoff)
{
	space_equal_unbound(1, PCM_STATE_S, PCM_STATE_S);
}

static void
space_bound_identity_refusal(BlockNumber blockno)
{
	/* Both bodies carry a separately valid typed identity. The WAL on each
	 * side must describe its own body before its SCN can advance a PI. */
	for (int fault = 0; fault < 6; fault++) {
		ReplaceFixture f;
		ResourceXSourceDrainWork work;
		ClusterPcmResourceXMasterState before;
		ClusterPageWalBindingV1 typed;
		int refs;
		bool ready;

		coverage_space = true;
		coverage_space_block = blockno;
		pi_seed_page = fault == 3 ? space_seed_other_incarnation : NULL;
		ready = coverage_start_phase(&f, &work, true, false);
		pi_seed_page = NULL;
		if (!ready) {
			UT_ASSERT(false);
			return;
		}
		before = *f.old.source.m.state;
		refs = replace_references;
		typed = f.last;
		if (fault == 0)
			typed.version.segment_incarnation[0] ^= 0x7f;
		if (fault == 1)
			typed.source.claim.database_incarnation++;
		if (fault == 2)
			typed.identity.locator.relNumber++;
		if (fault == 4) {
			f.last.rmid = RM_XACT_ID;
			f.last.info = XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO;
		}
		if (fault == 5)
			f.last.info = XLOG_SMGR_CREATE;
		coverage_space_page(&typed, 27, f.page.data);
		coverage_expected_fail_closed = true;
		UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		coverage_expected_fail_closed = false;
		UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(replace_references, refs);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(coverage_plan_attempts, 0);
		coverage_end(&f);
	}
}
UT_TEST(space_identity_bound_body_must_match_each_wal)
{
	space_bound_identity_refusal(0);
}
UT_TEST(space_reservation_bound_body_must_match_each_wal)
{
	space_bound_identity_refusal(1);
}

/* A reservation ADVANCE only changes block one. Block zero's retained
 * upper WAL reference still points at the original two-page CREATE. */
static void
space_seed_create(Page page, ClusterPageWalBindingV1 *wal)
{
	wal->record_start = 80;
	wal->record_end = 90;
	wal->version.mutation_token = 70;
	coverage_space_page(wal, 0, page);
}

/* Seed the settled transport of the very same COMMIT used by the next
 * reader. Its first ref still belongs to CREATE. */
static void
space_seed_committed_tombstone(Page page, ClusterPageWalBindingV1 *wal)
{
	ClusterSpaceIdentity id = coverage_space_identity(wal);
	ClusterSpaceReservation reservation;

	wal->rmid = RM_XACT_ID;
	wal->info = XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO;
	wal->record_start = 160;
	wal->record_end = 200;
	wal->version.mutation_token = 90;
	id.sequence++;
	id.operation = wal->version.mutation_token;
	id.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	reservation.identity = id;
	reservation.next_block = 17;
	UT_ASSERT(
		wal->identity.blockno == 0
			? cluster_space_identity_page_encode(&id, wal->version.mutation_token, page, BLCKSZ)
			: cluster_space_reservation_page_encode(&reservation, wal->version.mutation_token, page,
													BLCKSZ));
	PageSetLSNPreserveOrigin(page, wal->record_end);
	UT_ASSERT(PageSetLSNOrigin(page, 0));
}

static void
space_commit_tombstone_handoff(BlockNumber blockno, bool same, bool unbound)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState before;
	ClusterSpaceStructureChange drop;
	int refs;
	bool ready;
	ResourceXDecodedFrame image;
	ResourceXWireReject reject;
	uint64 superseded = cluster_pcm_pi_version_events().superseded;

	coverage_space = true;
	coverage_space_block = blockno;
	pi_seed_page = same ? space_seed_committed_tombstone : blockno == 0 ? space_seed_create : NULL;
	ready = coverage_start_phase(&f, &work, true, false);
	pi_seed_page = NULL;
	if (!ready) {
		UT_ASSERT(false);
		return;
	}
	before = *f.old.source.m.state;
	refs = replace_references;
	coverage_apply_commit_tombstone(&f, blockno, &drop);
	if (same) {
		PGAlignedBlock original = f.page;
		ClusterPageWalBindingV1 exact = f.last;

		for (int fault = 0; fault < 4; fault++) {
			f.page = original;
			f.last = exact;
			if (fault == 0)
				f.page.data[BLCKSZ - 1] ^= 1;
			else if (fault == 1)
				f.last.record_crc++;
			else {
				if (fault == 2)
					f.last.version.mutation_token--;
				else
					f.last.version.mutation_token
						= scn_encode(1, scn_local(exact.version.mutation_token));
				if (blockno)
					UT_ASSERT(cluster_space_reservation_page_encode(&drop.reservation.result,
																	f.last.version.mutation_token,
																	f.page.data, BLCKSZ));
				else
					UT_ASSERT(cluster_space_identity_page_encode(
						&drop.identity.result, f.last.version.mutation_token, f.page.data, BLCKSZ));
				PageSetLSNPreserveOrigin(f.page.data, f.last.record_end);
				UT_ASSERT(PageSetLSNOrigin(f.page.data, 0));
			}
			coverage_expected_fail_closed = true;
			UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			coverage_expected_fail_closed = false;
			UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		}
		f.page = original;
		f.last = exact;
	}
	if (unbound) {
		coverage_native_wal_absent = true;
		PageSetLSNPreserveOrigin(f.page.data, f.last.record_end + 8);
		((PageHeader)f.page.data)->pd_checksum ^= 1;
	}
	coverage_expected_fail_closed = unbound;
	UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_BAD_STATE);
	coverage_expected_fail_closed = false;
	before.holder_coverage_claimed = 1;
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(replace_references, refs);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	if (!ut_current_failed) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_BAD_STATE),
					 RESOURCE_X_APPLY_APPLIED);
		MyBackendType = B_BG_WRITER;
		coverage_space_gap = true;
		UT_ASSERT(wb_source_tick());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision);
		coverage_space_gap = false;
		if (unbound) {
			/* A recapture different from the originally parked mirror must
			 * not acquire the retained body's WAL. */
			f.page.data[BLCKSZ - 1] ^= 1;
			coverage_expected_fail_closed = true;
			UT_ASSERT(wb_source_tick());
			coverage_expected_fail_closed = false;
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
			UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);
			f.page.data[BLCKSZ - 1] ^= 1;
		}
		UT_ASSERT(wb_source_tick());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(coverage_plan_attempts, unbound ? 3 : 2);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision,
					 before.pi_carrier.pi_revision + !same);
		if (same) {
			UT_ASSERT(memcmp(&before.pi_carrier.first, &f.old.source.m.state->pi_carrier.first,
							 sizeof(before.pi_carrier.first))
					  == 0);
			UT_ASSERT(memcmp(&before.pi_carrier.last, &f.old.source.m.state->pi_carrier.last,
							 sizeof(before.pi_carrier.last))
					  == 0);
		}
		UT_ASSERT(cluster_resource_x_wire_decode(
			RESOURCE_X_MSG_IMAGE_OR_GRANT, f.old.source.m.state->holder_image.payload,
			f.old.source.m.state->holder_image.payload_bytes, &image, &reject));
		UT_ASSERT_EQ(image.common.assertion_sequence, work.request.assertion_sequence);
		UT_ASSERT(cluster_page_wal_same_mutation_v1(
			&image.body.acquire_image.original_image.page_wal, &f.last));
		UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes,
						 unbound ? f.old.source.page.data : f.page.data, BLCKSZ)
				  == 0);
		UT_ASSERT_EQ(cluster_pcm_pi_version_events().superseded, superseded);
	}
	coverage_end(&f);
}
UT_TEST(space_identity_commit_tombstone_finishes_with_structural_proof)
{
	space_commit_tombstone_handoff(0, false, false);
}
UT_TEST(space_reservation_commit_tombstone_finishes_with_structural_proof)
{
	space_commit_tombstone_handoff(1, false, false);
}

UT_TEST(space_identity_same_commit_tombstone_needs_original_proof)
{
	space_commit_tombstone_handoff(0, true, false);
}
UT_TEST(space_reservation_same_commit_tombstone_needs_original_proof)
{
	space_commit_tombstone_handoff(1, true, false);
}

UT_TEST(space_identity_unbound_tombstone_uses_retained_committed_end)
{
	space_commit_tombstone_handoff(0, true, true);
}
UT_TEST(space_reservation_unbound_tombstone_uses_retained_committed_end)
{
	space_commit_tombstone_handoff(1, true, true);
}

/* The master frames and native page acquisition are fixture inputs. Each
 * holder runs its own PCM state, captures and publishes the actual IMAGE. */
static bool
space_publish_x(ReplaceFixture *f, const ResourceXSourceDrainWork *work,
				ResourceXDecodedFrame *image)
{
	ClusterPcmOwnSnapshot quiet = f->finished, native;
	ResourceXAcquireSSourceState phase;
	int32 id;

	UT_ASSERT_EQ(coverage_lms_capture(f, work), RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	quiet.flags = 0;
	return cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f->block, 2, 7, &f->finished,
																	  &quiet)
			   == RESOURCE_X_APPLY_APPLIED
		   && cluster_pcm_lock_resource_x_source_drain_complete_exact(work,
																	  RESOURCE_X_APPLY_APPLIED)
				  == RESOURCE_X_APPLY_APPLIED
		   && cluster_pcm_lock_resource_x_acquire_s_source_snapshot_exact(&f->block, 2, &id,
																		  &native, image, &phase)
				  == RESOURCE_X_APPLY_APPLIED
		   && id == 7 && phase == RESOURCE_X_ACQUIRE_S_SOURCE_PUBLISHED
		   && coverage_plan_attempts == 0 && wb_shared->inbound_state == WB_EMPTY;
}

static bool
space_return_x(ReplaceFixture *f, const ResourceXDecodedFrame *outgoing, FILE *returned)
{
	ResourceXDecodedFrame image;
	ResourceXSourceDrainWork work;
	ResourceXDecodedAcquireDecision *a = &f->block.body.acquire_decision;
	const ResourceXDecodedImageEnvelope *received = &outgoing->body.acquire_image.original_image;
	ClusterSpaceIdentity id = coverage_space_identity(&received->page_wal);
	ClusterSpaceReservationChange change = { .action = CLUSTER_SPACE_RESERVATION_ADVANCE };
	uint8 wal[CLUSTER_SPACE_RESERVATION_WAL_BYTES];
	int peer = outgoing->common.logical_assertion.requester_node;

	UT_ASSERT_EQ(peer, 3);
	UT_ASSERT_EQ(outgoing->body.acquire_image.original_common.action_node, peer);
	UT_ASSERT(cluster_space_reservation_page_decode(received->page_bytes, BLCKSZ, SPACE_FORKNUM, 1,
													&id.key, &change.before, &change.before_token));
	UT_ASSERT_EQ(change.before.next_block, 27);
	if (ut_current_failed)
		return false;
	acquire_reset();
	cluster_node_id = peer;
	ut_master_session = a->episode.requester_incarnation;
	fake_gcs_master_node = a->master_node;
	cluster_enabled = cluster_shared_config = true;
	NBuffers = 8;
	f->block.common.action_node = peer;
	f->block.common.logical_assertion.requester_node = 0;
	f->block.common.assertion_sequence++;
	f->block.common.base_authority_generation = f->block.common.authority_generation++;
	a->episode.requester_incarnation = a->holders[0].boot_incarnation;
	memset(a->holders, 0, sizeof(a->holders));
	a->holders[peer].boot_incarnation = ut_master_session;
	a->holders[peer].grant_generation = f->block.common.base_authority_generation;
	a->source_node = peer;
	a->holders_bitmap = a->required_holders_bitmap = UINT32_C(1) << peer;
	a->enqueue_order++;
	a->source_service_generation++;
	UT_ASSERT(replace_block_encode(f));
	if (ut_current_failed)
		return false;
	f->last = received->page_wal;
	f->last.source.claim.identity.origin_node_id = peer;
	f->last.source.claim.identity.origin_thread_id = peer + 1;
	f->last.source.claim.identity.origin_owner_incarnation = ut_master_session;
	f->last.record_start = 240;
	f->last.record_end = 280;
	change.first_block = change.before.next_block;
	change.granted = 10;
	change.result = change.before;
	change.result.next_block += change.granted;
	change.result_token = scn_encode(peer, scn_local(change.before_token) + 1);
	UT_ASSERT(cluster_space_reservation_wal_encode(&change, wal, sizeof(wal)));
	memcpy(f->page.data, received->page_bytes, BLCKSZ);
	UT_ASSERT_EQ(cluster_space_reservation_apply(&change, &id.key, f->page.data, BLCKSZ),
				 CLUSTER_SPACE_IDENTITY_APPLY);
	PageSetLSNPreserveOrigin(f->page.data, f->last.record_end);
	UT_ASSERT(PageSetLSNOrigin(f->page.data, peer));
	f->last.version.mutation_token = change.result_token;
	local_pi_writer = f->last.source;
	UT_ASSERT(cluster_pcm_local_pi_record_v1(f->prepared.tag, &f->last));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f->block, 2, 77, 61),
				 RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	UT_ASSERT(replace_claim(&work));
	if (ut_current_failed)
		return false;
	UT_ASSERT(space_publish_x(f, &work, &image));
	if (ut_current_failed)
		return false;
	return fwrite(&image, sizeof(image), 1, returned) == 1 && fflush(returned) == 0
		   && !ut_current_failed;
}

/* The physical provider writes the selected bytes, reads them on both sides
 * of fsync and decodes the actual post-sync token used by the PCM consumer. */
static bool
space_disk_token(FILE *disk, const void *page, const ClusterSpaceIdentityKey *key, SCN *token)
{
	PGAlignedBlock before, after;
	ClusterSpaceReservation reservation;
	int fd = fileno(disk);

	return pwrite(fd, page, BLCKSZ, 0) == BLCKSZ && pread(fd, before.data, BLCKSZ, 0) == BLCKSZ
		   && memcmp(before.data, page, BLCKSZ) == 0 && fsync(fd) == 0
		   && pread(fd, after.data, BLCKSZ, 0) == BLCKSZ
		   && memcmp(before.data, after.data, BLCKSZ) == 0
		   && cluster_space_reservation_page_decode(after.data, BLCKSZ, SPACE_FORKNUM, 1, key,
													&reservation, token);
}

static void
space_equal_data_retires_matching_carrier(BlockNumber block)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame image, delivered;
	ClusterPiDataConsumption pending = { .check_revision = true };
	ClusterPcmResourceXMasterState before;
	ClusterPageDataTargetV1 target = { 0 };
	PGAlignedBlock disk;
	uint64 conflicts;
	bool needs_image = false;

	coverage_space = true;
	coverage_space_block = block;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	if (!space_publish_x(&f, &work, &image)) {
		UT_ASSERT(false);
		goto done;
	}
	clean_send(&f.old.source.m.state->holder_status_intent.slot);
	clean_send(&f.old.source.m.state->holder_image_intent);
	delivered = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&delivered), RESOURCE_X_APPLY_APPLIED);
	before = *f.old.source.m.state;
	UT_ASSERT_EQ(before.pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(before.pi_carrier.transport_refs, 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.prepared.tag, &f.old.local));
	local_pi_covered = true;
	pi_disk_token = f.last.version.mutation_token;
	UT_ASSERT(!pi_retire(&f.old, false));
	target.identity = f.last.identity;
	target.database_incarnation = f.last.source.claim.database_incarnation;
	target.version = f.last.version;
	UT_ASSERT(cluster_pcm_local_pi_data_admissible_v1(
		&f.old.local, &target, false, &pending.carrier_revision, NULL, &needs_image));
	UT_ASSERT(needs_image);
	memcpy(disk.data, image.body.acquire_image.original_image.page_bytes, BLCKSZ);
	pending.space_disk_page = disk.data;
	/* Unused bytes are material on SPACE pages. */
	disk.data[BLCKSZ - 1] ^= 1;
	conflicts = cluster_pcm_pi_version_events().retire_not_newer;
	UT_ASSERT(!cluster_pcm_local_pi_consume_v1(&f.old.local, (const void *)&pi_receipt_fixture,
											   NULL, NULL, 0, pi_acks[0], &pending));
	UT_ASSERT_EQ(cluster_pcm_pi_version_events().retire_not_newer, conflicts + 1);
	UT_ASSERT(memcmp(&before, f.old.source.m.state, sizeof(before)) == 0);

	disk.data[BLCKSZ - 1] ^= 1;
	PageSetLSNPreserveOrigin(disk.data, PageGetLSN(disk.data) + 1);
	((PageHeader)disk.data)->pd_checksum ^= 1;
	UT_ASSERT(cluster_pcm_local_pi_consume_v1(&f.old.local, (const void *)&pi_receipt_fixture, NULL,
											  NULL, 0, pi_acks[0], &pending));
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(cluster_pcm_pi_version_events().retire_not_newer, conflicts + 1);
done:
	pi_disk_token = 0;
	coverage_end(&f);
}
UT_TEST(space_identity_equal_data_requires_carrier_bytes)
{
	space_equal_data_retires_matching_carrier(0);
}
UT_TEST(space_reservation_equal_data_requires_carrier_bytes)
{
	space_equal_data_retires_matching_carrier(1);
}

UT_TEST(space_reservation_two_holders_return_current_then_retire)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ResourceXDecodedFrame outgoing, incoming, receipt;
	ClusterSpaceIdentity id;
	ClusterSpaceReservation reservation;
	ClusterPcmResourceXMasterState *state;
	SCN token;
	uint64 revision;
	FILE *returned, *disk;
	pid_t peer;
	int status;
	bool ok;

	coverage_space = true;
	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	state = f.old.source.m.state;
	revision = state->pi_carrier.pi_revision;
	ok = space_publish_x(&f, &work, &outgoing);
	UT_ASSERT(ok);
	if (!ok)
		goto done;
	UT_ASSERT_EQ(state->pi_carrier.pi_revision, revision + 1);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	returned = tmpfile();
	UT_ASSERT(returned != NULL);
	if (!returned)
		goto done;
	fflush(NULL);
	peer = fork();
	if (peer == 0) {
		bool success = space_return_x(&f, &outgoing, returned);
		fflush(stdout);
		_exit(success ? 0 : 1);
	}
	ok = peer > 0 && waitpid(peer, &status, 0) == peer && WIFEXITED(status)
		 && WEXITSTATUS(status) == 0;
	rewind(returned);
	ok = ok && fread(&incoming, sizeof(incoming), 1, returned) == 1;
	fclose(returned);
	UT_ASSERT(ok);
	if (!ok)
		goto done;
	UT_ASSERT_EQ(incoming.body.acquire_image.original_common.action_node, 0);
	UT_ASSERT_EQ(incoming.body.acquire_image.source.decision.source_node, 3);
	id = coverage_space_identity(&f.last);
	UT_ASSERT(cluster_space_reservation_page_decode(
		incoming.body.acquire_image.original_image.page_bytes, BLCKSZ, SPACE_FORKNUM, 1, &id.key,
		&reservation, &token));
	UT_ASSERT_EQ(reservation.next_block, 37);
	UT_ASSERT(scn_time_cmp(token, f.last.version.mutation_token) > 0);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	local_pi_covered = true;
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.prepared.tag, &f.old.local));
	disk = tmpfile();
	UT_ASSERT(disk != NULL);
	if (!disk)
		goto done;
	ok = space_disk_token(disk, f.old.source.page.data, &id.key, &pi_disk_token);
	UT_ASSERT(ok);
	if (!ok) {
		fclose(disk);
		goto done;
	}
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	/* A DATA target does not carry the bytes of a same-version SPACE page. */
	pi_disk_token = f.last.version.mutation_token;
	UT_ASSERT(!pi_retire(&f.old, false));
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	if (!state->pi_carrier.pi_refs) {
		fclose(disk);
		goto done;
	}
	ok = space_disk_token(disk, incoming.body.acquire_image.original_image.page_bytes, &id.key,
						  &pi_disk_token);
	fclose(disk);
	UT_ASSERT(ok);
	if (!ok)
		goto done;
	UT_ASSERT_EQ(pi_disk_token, token);
	UT_ASSERT(pi_retire(&f.old, false));
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
done:
	pi_disk_token = 0;
	coverage_end(&f);
}
static ResourceXSourceDrainWork *interleaved_work;
static bool stop_after_enqueue;

static bool
enqueue_after_local_scan(void)
{
	coverage_stop_probe = NULL;
	MyBackendType = B_LMS;
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(coverage_enqueue(coverage_fixture, interleaved_work));
	UT_ASSERT_EQ(coverage_fixture->old.source.m.state->holder_coverage_claimed, 1);
	MyBackendType = B_BG_WRITER;
	return stop_after_enqueue;
}

static void
check_local_source_after_scan(bool stopping)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work, next = { 0 };

	if (!coverage_start(&f, &work)) {
		UT_ASSERT(false);
		return;
	}
	interleaved_work = &work;
	stop_after_enqueue = stopping;
	coverage_stop_probe = enqueue_after_local_scan;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT(coverage_stop_probe == NULL);
	UT_ASSERT_EQ(coverage_plans, 1);
	UT_ASSERT_EQ(f.old.source.m.state->holder_coverage_claimed, 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	MyBackendType = B_LMS;
	if (replace_claim(&next) || replace_claim(&next)) {
		UT_ASSERT_EQ(next.attempt_generation, work.attempt_generation + 2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.block, 2, 7, &f.prepared, &f.finished),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &next, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
	} else
		UT_ASSERT(false);
	coverage_stop_probe = NULL;
	interleaved_work = NULL;
	coverage_end(&f);
}
UT_TEST(test_remote_claim_preserves_interleaved_local_source)
{
	check_local_source_after_scan(false);
}
UT_TEST(test_stop_preserves_interleaved_local_source)
{
	check_local_source_after_scan(true);
}

static const char *coverage_executable;

UT_TEST(checksummed_disk_mutation_supersedes_quiet_pi_after_holder_writeback)
{
	char producer[MAXPGPATH];
	ResourceXDecodedImageEnvelope image;
	ResourceXSourceDrainWork work;
	ReplaceFixture f;
	ClusterPcmResourceXPiCarrier previous;
	ClusterPageWalBindingV1 last;
	FILE *stream = tmpfile();
	int status;
	pid_t pid;

	UT_ASSERT(stream != NULL);
	if (!stream)
		return;
	strlcpy(producer, coverage_executable, sizeof(producer));
	get_parent_directory(producer);
	join_path_components(producer, producer[0] ? producer : ".",
						 "test_cluster_native_holder_writeback");
	fflush(NULL);
	pid = fork();
	if (pid == 0) {
		if (dup2(fileno(stream), STDOUT_FILENO) < 0)
			_exit(126);
		execl(producer, producer, "--emit-flushed-holder-image", (char *)NULL);
		_exit(127);
	}
	UT_ASSERT(pid > 0 && waitpid(pid, &status, 0) == pid && WIFEXITED(status)
			  && WEXITSTATUS(status) == 0);
	rewind(stream);
	UT_ASSERT_EQ(fread(&image, sizeof(image), 1, stream), 1);
	UT_ASSERT_EQ(fgetc(stream), EOF);
	fclose(stream);
	if (ut_current_failed)
		return;

	if (!coverage_start_phase(&f, &work, true, false)) {
		UT_ASSERT(false);
		return;
	}
	previous = f.old.source.m.state->pi_carrier;
	memcpy(f.page.data, image.page_bytes, BLCKSZ);
	f.last = image.page_wal;
	/* A later mutation from this WAL stream follows the predecessor. */
	UT_ASSERT(cluster_page_wal_same_source_v1(&f.old.last.source, &f.last.source));
	UT_ASSERT(f.last.record_start >= f.old.last.record_end);
	replace_checksums = true;
	UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_revision, previous.pi_revision + 1);
	UT_ASSERT(
		memcmp(&previous.first, &f.old.source.m.state->pi_carrier.first, sizeof(previous.first))
		== 0);
	UT_ASSERT(cluster_page_wal_ref_read_v1(&f.old.source.m.state->pi_carrier.last,
										   f.last.identity.locator, f.last.identity.forknum,
										   f.last.identity.blockno, &last));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&last, &f.last));
	UT_ASSERT_EQ(coverage_plan_attempts, 0);
	replace_checksums = false;
	coverage_end(&f);
}

/* Start with a settled PI, grant the successor from N, and register its
 * relation under BufHdr. The LMS captures the same WAL mutation again. */
static void
check_granted_page_handoff(PcmState mode, enum ResidentTestPage kind, ForkNumber fork)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmOwnEntry entries[8] = { 0 };
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	ClusterPcmOwnSnapshot base;
	FormData_pg_class catalog = { 0 };
	SMgrRelationData smgr = { 0 };
	RelationData relation = { 0 };
	uint64 token, generation;
	uint32 state;
	bool ready;
	bool standard = kind != TEST_RAW && fork == MAIN_FORKNUM;
	char relkind = kind == TEST_HEAP ? RELKIND_RELATION : RELKIND_INDEX;
	Oid am = kind == TEST_HEAP ? HEAP_TABLE_AM_OID : kind == TEST_RAW ? HASH_AM_OID : BTREE_AM_OID;

	coverage_holder = mode;
	coverage_fork = fork;
	/* An unknown index can carry bytes shaped exactly like a heap page.
	 * The base page with no line pointers also lays out the VM bitmap. */
	resident_test_page = kind == TEST_RAW ? TEST_HEAP : kind;
	pi_seed_page = fork == VISIBILITYMAP_FORKNUM ? NULL : seed_managed_page;
	ready = coverage_start_phase(&f, &work, true, false);
	pi_seed_page = NULL;
	UT_ASSERT(ready);
	if (ready) {
		memset(&coverage_buffer, 0, sizeof(coverage_buffer));
		coverage_buffer.buf_id = 7;
		coverage_buffer.tag = f.block.common.logical_assertion.resource;
		UT_ASSERT_EQ(coverage_buffer.tag.forkNum, fork);
		pg_atomic_init_u32(&coverage_buffer.state, BM_TAG_VALID | BM_VALID);
		ClusterPcmOwnArray = entries;
		pg_atomic_init_u64(&entries[7].generation, f.old.source.finished.generation);
		state = coverage_lock_header(&coverage_buffer);
		cluster_pcm_own_snapshot_locked(&coverage_buffer, &base);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(7, base.generation,
															 PCM_OWN_FLAG_GRANT_PENDING, &token),
					 CLUSTER_PCM_OWN_OK);
		UnlockBufHdr(&coverage_buffer, state);
		UT_ASSERT_EQ(cluster_pcm_own_finish_grant_reservation(&coverage_buffer, &base, token, mode,
															  false, &generation, NULL),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(coverage_buffer.buffer_type,
					 mode == PCM_STATE_S ? BUF_TYPE_SCUR : BUF_TYPE_XCUR);
		relation.rd_rel = &catalog;
		relation.rd_locator = BufTagGetRelFileLocator(&coverage_buffer.tag);
		relation.rd_smgr = &smgr;
		catalog.relpersistence = RELPERSISTENCE_PERMANENT;
		catalog.relkind = relkind;
		catalog.relam = am;
		smgr.smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
		cluster_note_relation_page(&relation, fork, BufferDescriptorGetBuffer(&coverage_buffer));

		memcpy(f.page.data, f.old.source.page.data, BLCKSZ);
		f.last = f.old.last;
		coverage_expected_fail_closed = true;
		f.last.record_crc++;
		UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		f.last = f.old.last;
		f.page.data[kind == TEST_META ? SizeOfPageHeaderData : BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		memcpy(f.page.data, f.old.source.page.data, BLCKSZ);
		coverage_expected_fail_closed = !standard;
		f.page.data[((PageHeader)f.page.data)->pd_lower] ^= 1;
		UT_ASSERT_EQ(coverage_lms_capture(&f, &work),
					 standard ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		coverage_expected_fail_closed = false;
		if (!standard) {
			memcpy(f.page.data, f.old.source.page.data, BLCKSZ);
			UT_ASSERT_EQ(coverage_lms_capture(&f, &work), RESOURCE_X_APPLY_APPLIED);
		}
		UT_ASSERT_EQ(coverage_aborts, standard ? 2 : 3);
		coverage_end(&f);
	}
	ClusterPcmOwnArray = saved;
	coverage_holder = PCM_STATE_N;
	coverage_fork = MAIN_FORKNUM;
	memset(&coverage_buffer, 0, sizeof(coverage_buffer));
}

static void
check_granted_page_classes(PcmState mode)
{
	check_granted_page_handoff(mode, TEST_HEAP, MAIN_FORKNUM);
	check_granted_page_handoff(mode, TEST_EMPTY_LEAF, MAIN_FORKNUM);
	check_granted_page_handoff(mode, TEST_META, MAIN_FORKNUM);
	check_granted_page_handoff(mode, TEST_RAW, MAIN_FORKNUM);
	check_granted_page_handoff(mode, TEST_HEAP, VISIBILITYMAP_FORKNUM);
}
UT_TEST(granted_shared_page_class_reaches_resident_handoff)
{
	check_granted_page_classes(PCM_STATE_S);
}
UT_TEST(granted_exclusive_page_class_reaches_resident_handoff)
{
	check_granted_page_classes(PCM_STATE_X);
}

static void
seed_identity_page(Page page, ClusterPageWalBindingV1 *wal)
{
	ClusterSpaceIdentity identity = coverage_space_identity(wal);

	wal->info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
	UT_ASSERT(
		cluster_space_identity_page_encode(&identity, wal->version.mutation_token, page, BLCKSZ));
	PageSetLSNPreserveOrigin(page, wal->record_end);
	UT_ASSERT(PageSetLSNOrigin(page, wal->source.claim.identity.origin_thread_id - 1));
}

static void
seed_heap_successor(Page page, ClusterPageWalBindingV1 *wal)
{
	PageHeader h = (PageHeader)page;

	memset(page, 0, BLCKSZ);
	h->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	h->pd_lower = SizeOfPageHeaderData;
	h->pd_upper = h->pd_special = BLCKSZ;
	h->pd_block_scn = wal->version.mutation_token;
	PageSetLSNPreserveOrigin(page, wal->record_end);
	UT_ASSERT(PageSetLSNOrigin(page, wal->source.claim.identity.origin_thread_id - 1));
}

/* Handoff design, lines 70-85: revoking a non-source S preserves its quiet
 * PI when the versions match, even when the original X-to-N receipt ends at N. */
static void
check_non_source_revoke_after_quiet_x_to_n(bool newer, bool heap)
{
	ReplaceFixture f = { 0 };
	ResourceXDecodedFrame successor, receipt, retained;
	ResourceXWireReject reject;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState *state;
	ResourceXApplyResult result;
	ClusterPcmOwnSnapshot quiet;
	PGAlignedBlock resident;
	ClusterPageWalBindingV1 live;
	ClusterPcmResourceXPiCarrier original;
	ClusterPcmResourceXLocalPiBody sealed;

	coverage_heap_successor = heap;
	coverage_space = !heap;
	coverage_space_block = 0;
	pi_seed_page = heap ? seed_heap_successor : seed_identity_page;
	if (!pi_start_target_service_connection(&f.old, true, 2, PCM_STATE_S, PCM_STATE_S, 0, 2)) {
		UT_ASSERT(false);
		goto done;
	}
	successor = f.old.source.block;
	pi_end();
	if (!pi_start_target_service_connection(&f.old, true, 2, PCM_STATE_X, PCM_STATE_X, 0, 2)) {
		UT_ASSERT(false);
		goto done;
	}
	state = f.old.source.m.state;
	quiet = f.old.source.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
					 &f.old.source.block, 2, 7, &f.old.source.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	f.block = f.old.source.block;
	f.old.source.done.has_acquire_decision = true;
	f.old.source.done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.completed.pcm_state, PCM_STATE_N);
	UT_ASSERT(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, state->holder_image.payload,
									   state->holder_image.payload_bytes, &retained, &reject));
	resident = f.old.source.page;
	UT_ASSERT_EQ(((PageHeader)resident.data)->pd_block_scn, heap ? 701685 : 80);
	UT_ASSERT_EQ(retained.body.acquire_image.original_image.page_wal.version.mutation_token,
				 heap ? 701685 : 80);
	UT_ASSERT(memcmp(resident.data, retained.body.acquire_image.original_image.page_bytes, BLCKSZ)
			  == 0);

	f.block = successor;
	f.block.common.logical_assertion.requester_node = 3;
	f.block.common.assertion_sequence++;
	f.block.common.base_authority_generation = f.old.source.block.common.authority_generation;
	f.block.common.authority_generation = f.block.common.base_authority_generation + 1;
	f.block.common.target_mode = PCM_STATE_X;
	f.block.body.acquire_decision.enqueue_order++;
	f.block.body.acquire_decision.source_service_generation++;
	f.block.body.acquire_decision.episode.requester_incarnation
		= f.block.body.acquire_decision.holders[3].boot_incarnation;
	f.block.body.acquire_decision.source_node = 2;
	f.block.body.acquire_decision.required_holders_bitmap
		= f.block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	UT_ASSERT(replace_block_encode(&f));
	f.prepared = quiet;
	f.prepared.pcm_state = PCM_STATE_S;
	f.prepared.buffer_type = BUF_TYPE_SCUR;
	f.prepared.flags = PCM_OWN_FLAG_REVOKING;
	f.prepared.generation++;
	f.prepared.reservation_token += 2;
	UT_ASSERT_EQ(f.prepared.tag.forkNum, heap ? MAIN_FORKNUM : SPACE_FORKNUM);
	UT_ASSERT_EQ(f.prepared.tag.blockNum, heap ? 786 : 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work));
	if (ut_current_failed)
		goto done;
	original = state->pi_carrier;
	live = f.old.last;
	live.version.segment_incarnation[0] ^= 1;
	pi_seed_page(resident.data, &live);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &f.prepared, resident.data, &live, 83, 61, false),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&original, &state->pi_carrier, sizeof(original)) == 0);

	live = f.old.last;
	if (newer) {
		live.version.mutation_token
			= heap ? UINT64CONST(72057594038638764) : live.version.mutation_token + 1;
		live.record_start = live.record_end + 8;
		live.record_end = live.record_start + 16;
	}
	pi_seed_page(resident.data, &live);
	cluster_trace_tx_identity = true;
	result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		&work, 7, &f.prepared, resident.data, &live, 83, 61, false);
	cluster_trace_tx_identity = false;
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		goto done;
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.pi_revision, original.pi_revision + (newer ? 1 : 0));
	UT_ASSERT(memcmp(&state->pi_carrier.first, &original.first, sizeof(original.first)) == 0);
	memcpy(&sealed, state->holder_image.payload + RESOURCE_X_WITNESS_V4_BYTES, sizeof(sealed));
	UT_ASSERT_EQ(sealed.last.record_end, live.record_end);
	UT_ASSERT(memcmp(sealed.page, resident.data, BLCKSZ) == 0);
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	if (heap && !ut_current_failed) {
		ClusterPcmLocalPiSnapshotV1 before, after;
		ClusterPageWalBindingV1 later = f.old.last;

		quiet = f.finished;
		quiet.flags = 0;
		UT_ASSERT_EQ(quiet.generation, 6);
		UT_ASSERT_EQ(quiet.reservation_token, 9);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
						 &f.block, 2, 7, &f.finished, &quiet),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&state->holder_status_intent.slot);
		clean_send(&state->holder_image_intent);
		receipt = replace_receipt(&f);
		UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(quiet.tag, &before));
		if (ut_current_failed)
			goto done;
		/* The former holder still owns its original local WAL. The new
		 * seal is the same segment's successor; reading it cannot retire WAL. */
		memcpy(&sealed, state->holder_image.payload, sizeof(sealed));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&before.first, &f.old.first));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&before.last, &f.old.last));
		UT_ASSERT_EQ(before.last.version.mutation_token, 701685);
		UT_ASSERT_EQ(sealed.last.version.mutation_token, UINT64CONST(72057594038638764));
		UT_ASSERT(memcmp(sealed.page, resident.data, BLCKSZ) == 0);
		cluster_trace_tx_identity = true;
		result = cluster_pcm_lock_resource_x_resident_image_preserved_layout(&quiet, resident.data,
																			 true, &live);
		cluster_trace_tx_identity = false;
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(quiet.tag, &after));
		UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		/* A subsequent independent WAL mutation invalidates that coverage. */
		later.record_start = live.record_end + 8;
		later.record_end = later.record_start + 16;
		later.version.mutation_token = live.version.mutation_token + 1;
		UT_ASSERT(cluster_pcm_local_pi_record_v1(quiet.tag, &later));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
						 &quiet, resident.data, true, &live),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(quiet.tag, &after));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&after.last, &later));
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	}
done:
	coverage_heap_successor = false;
	pi_end();
	pi_seed_page = NULL;
	coverage_space = false;
	coverage_space_block = 1;
}
UT_TEST(test_non_source_revoke_after_quiet_x_to_n)
{
	check_non_source_revoke_after_quiet_x_to_n(false, false);
}
UT_TEST(test_non_source_revoke_supersedes_quiet_x_to_n)
{
	check_non_source_revoke_after_quiet_x_to_n(true, false);
}

UT_TEST(test_resident_read_after_non_source_newer_heap_pi)
{
	check_non_source_revoke_after_quiet_x_to_n(true, true);
}

int
main(int argc, char **argv)
{
	coverage_executable = argv[0];
	UT_PLAN(69);
	UT_RUN(space_identity_unbound_tombstone_uses_retained_committed_end);
	UT_RUN(space_reservation_unbound_tombstone_uses_retained_committed_end);
	UT_RUN(space_identity_same_commit_tombstone_needs_original_proof);
	UT_RUN(space_reservation_same_commit_tombstone_needs_original_proof);
	UT_RUN(space_identity_bound_body_must_match_each_wal);
	UT_RUN(space_reservation_bound_body_must_match_each_wal);
	UT_RUN(space_identity_commit_tombstone_finishes_with_structural_proof);
	UT_RUN(space_reservation_commit_tombstone_finishes_with_structural_proof);
	UT_RUN(space_identity_clean_unbound_equal_handoff);
	UT_RUN(space_reservation_clean_unbound_equal_handoff);
	UT_RUN(space_identity_equal_data_requires_carrier_bytes);
	UT_RUN(space_reservation_equal_data_requires_carrier_bytes);
	UT_RUN(space_reservation_two_holders_return_current_then_retire);
	UT_RUN(space_identity_x_forward_uses_version);
	UT_RUN(space_reservation_x_forward_uses_version);
	UT_RUN(space_identity_equal_successor_keeps_body);
	UT_RUN(space_reservation_equal_successor_keeps_body);
	UT_RUN(space_identity_newer_replaces_pi);
	UT_RUN(space_reservation_newer_replaces_pi);
	UT_RUN(granted_shared_page_class_reaches_resident_handoff);
	UT_RUN(granted_exclusive_page_class_reaches_resident_handoff);
	UT_RUN(checksummed_disk_mutation_supersedes_quiet_pi_after_holder_writeback);
	UT_RUN(test_remote_claim_preserves_interleaved_local_source);
	UT_RUN(test_stop_preserves_interleaved_local_source);
	UT_RUN(test_legacy_queued_reservation_covers_old_PI_and_actual_holder_bytes);
	UT_RUN(test_nonsource_revoke_keeps_independent_local_and_carrier_wal);
	UT_RUN(test_lms_supersedes_without_writeback);
	UT_RUN(test_lms_supersedes_from_another_wal_thread);
	UT_RUN(test_ROOT_lock_contention_keeps_the_same_service_and_PI);
	UT_RUN(test_reobserve_rearms_only_the_returned_attempt);
	UT_RUN(test_coverage_reobserve_returns_forward_to_lms);
	UT_RUN(test_source_wait_trace_follows_the_original_job_across_requeues);
	UT_RUN(test_old_DATA_completion_does_not_hide_the_new_FORWARD);
	UT_RUN(test_ordinary_job_capacity_release_wakes_the_parked_source);
	UT_RUN(test_busy_proof_slot_ignores_unrelated_buffer_releases);
	UT_RUN(test_incomplete_input_waits_then_finishes_once);
	UT_RUN(test_ready_WAL_cut_resumes_with_clock_stopped);
	UT_RUN(test_WAL_wait_yields_only_to_a_registered_physical_offer);
	UT_RUN(test_unproved_current_retains_service_and_old_PI_then_rebuilds);
	UT_RUN(test_input_revalidation_failure_does_not_cancel_master_service);
	UT_RUN(test_BG_ERROR_requeues_the_original_job_and_claim);
	UT_RUN(test_exact_cancel_preserves_PI_and_late_job_cannot_touch_successor);
	UT_RUN(test_duplicate_begin_cannot_unclaim_an_existing_job);
	UT_RUN(test_remote_successor_waits_for_original_ACK_callback);
	UT_RUN(test_failed_ACK_keeps_old_send_and_new_service);
	UT_RUN(test_DATA_before_ACK_keeps_successor_and_finishes_without_old_body);
	UT_RUN(test_duplicate_FORWARD_and_old_settlement_preserve_parked_service);
	UT_RUN(test_cancel_preserves_old_ACK_PI_and_rejects_late_callback);
	UT_RUN(test_ACK_release_between_busy_and_rearm_is_not_lost);
	UT_RUN(test_malformed_ACK_cannot_admit_successor);
	UT_RUN(test_unsettled_transport_cannot_be_displaced_by_successor);
	UT_RUN(test_DATA_already_retired_before_FORWARD_keeps_ACK_owner);
	UT_RUN(test_original_intent_completion_also_releases_capacity);
	UT_RUN(test_unproved_prior_domain_cannot_use_ACK_capacity);
	UT_RUN(test_source_job_abort_cleanup_preserves_original_service);
	UT_RUN(test_source_job_commit_cleanup_preserves_original_service);
	UT_RUN(test_unrelated_ResourceOwner_cannot_take_running_source_job);
	UT_RUN(test_late_release_phases_cannot_take_source_job);
	UT_RUN(test_original_BG_exit_requeues_and_replacement_owner_finishes);
	UT_RUN(test_BG_exit_does_not_remove_another_worker_registration);
	UT_RUN(test_exact_cancel_during_BG_wait_keeps_old_PI_and_WAL);
	UT_RUN(test_cancel_before_BG_claim_never_starts_new_image_capture);
	UT_RUN(test_late_cancel_cannot_undo_transferred_carrier_or_native_work);
	UT_RUN(test_frozen_gate_keeps_unproved_source_debt);
	UT_RUN(test_forged_cancel_identity_cannot_clear_original_source_job);
	UT_RUN(test_old_owner_cleanup_cannot_consume_replacement_BG_notice);
	UT_RUN(test_resident_read_after_non_source_newer_heap_pi);
	UT_RUN(test_non_source_revoke_after_quiet_x_to_n);
	UT_RUN(test_non_source_revoke_supersedes_quiet_x_to_n);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

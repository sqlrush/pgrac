/*-------------------------------------------------------------------------
 *
 * test_cluster_native_first_fill.c
 *	  Test native page acquisition on the first fill.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_native_first_fill.c
 *
 * NOTES
 *	  Ordinary first-fill: actual PCM/requester/native bodies; controlled
 *	  peers, process interrupts and OS wakeups are explicit fixture
 *	  inputs.
 *
 *-------------------------------------------------------------------------
 */
#define NATIVE_FIRST_FILL_COMPOSITION
#include "test_cluster_native_wait_fixture.inc"
#undef NATIVE_FIRST_FILL_COMPOSITION
#include "cluster/cluster_space_reservation.h"
#include "pgstat.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_pcm_wakeup.h"

int
errdetail_internal(const char *fmt, ...)
{
	(void)fmt;
	UT_ASSERT(!cluster_trace_tx_identity);
	return 0;
}

/* Retain the complete real preparation, disk/image execution and cleanup. */
static void ordinary_report(int level);
static void
cluster_bufmgr_acquire_resident_scope_cleanup(BufferDesc *buf, const ClusterPcmOwnSnapshot *base,
											  const ResourceXDecodedAcquireIntent *episode,
											  const ResourceXDeliveryClaim *prepared);
#ifndef NATIVE_RESIDENT_FILL_COMPOSITION
/* This first-fill-only composition never sets resident. Keep accidental
 * dispatch a hard failure, not an implementation of resident cleanup. */
static void
cluster_bufmgr_acquire_resident_scope_cleanup(BufferDesc *buf, const ClusterPcmOwnSnapshot *base,
											  const ResourceXDecodedAcquireIntent *episode,
											  const ResourceXDeliveryClaim *prepared)
{
	(void)buf;
	(void)base;
	(void)episode;
	(void)prepared;
	ordinary_report(PANIC);
}
#endif
uint32
LockBufHdr(BufferDesc *buf)
{
	return request_header_lock(buf);
}
#define LockBufHdr stage_header_lock
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#undef ereport
#define ereport(level, rest) ordinary_report(level)
#include "test_cluster_native_disk_guard.inc"
#include "test_cluster_native_disk_episode.inc"
#ifdef NATIVE_RESIDENT_FILL_COMPOSITION
/* Retain the actual image body while exposing the same content-lock
 * boundary leaves as the original disk staging component. */
#define LWLockAcquire stage_content_acquire
#define LWLockRelease stage_content_release
#endif
#include "test_cluster_native_image_episode.inc"
#ifdef NATIVE_RESIDENT_FILL_COMPOSITION
#undef LWLockRelease
#undef LWLockAcquire
#endif
#include "test_cluster_native_first_fill_cleanup.inc"
#undef GetPrivateRefCount
#undef LockBufHdr

static unsigned ordinary_pauses, ordinary_sends, ordinary_leaves;
static ResourceXApplyResult ordinary_wait(void);
static unsigned ordinary_panics;
/* This fixture registers the permanent PCM hook before ReadBuffer's guards. */
enum { ordinary_startup_exit_count = 1 };
/* PANIC terminates the native process without ordinary ERROR unwinding. */
static void (*ordinary_panic_hook)(void);
static void
ordinary_report(int level)
{
	if (level < ERROR)
		return;
	if (level >= PANIC) {
		ordinary_panics++;
		if (ordinary_panic_hook != NULL)
			ordinary_panic_hook();
	}
	pg_re_throw();
}
static unsigned ordinary_peer_samples, ordinary_current_calls;
static bool ordinary_session_unready_once, ordinary_peer_unready_once;
static unsigned ordinary_unavailable_after_send, ordinary_unavailable;
static unsigned ordinary_session_torn;
int cluster_gcs_block_retransmit_initial_backoff_ms = 1;
static unsigned ordinary_pause_limit, ordinary_cancel_at;
static void (*ordinary_on_pause)(void);
static bool ordinary_send_error;
static int ordinary_profile;
static uint64 ordinary_master_session = 31;
static uint32 ordinary_connection = 61;
static ClusterGcsFirstFill *ordinary_active;

/* The gate observation, HELLO store, and publication event can change
 * independently. Whole GCS begin and native reservation remain real. */
static bool ordinary_connection_missing, ordinary_hello_case;
static unsigned ordinary_hello_churn, ordinary_hello_waits;
static bool ordinary_fixed_clock, ordinary_missing_slot, ordinary_admission_pending;
static bool nested_open_wait, check_outer_event;
static long ordinary_hello_ms;
static int32 ordinary_wait_peer;
static ClusterWaitProbeReason ordinary_hello_reason;

static void
ordinary_probe(int site, int branch, const ClusterWaitProbeReason *reason, const BufferTag *tag,
			   int requester, uint64 request, uint64 session, int phase, int buffer,
			   const ClusterPcmOwnSnapshot *own)
{
	if (ordinary_hello_case && site == 24 && branch == 2401) {
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
		UT_ASSERT_EQ(request, 0);
		UT_ASSERT_EQ(phase, -1);
		ordinary_hello_reason = *reason;
	} else if (cluster_trace_tx_identity)
		cluster_wait_probe_native(site, branch, reason, tag, requester, request, session, phase,
								  buffer, own);
}

static struct {
	LWLock lock;
	ClusterSfPeerCap peer_capabilities[CLUSTER_MAX_NODES];
} ordinary_sf;
#define ClusterSfDep (&ordinary_sf)
#include "test_cluster_native_peer_hello.inc"
#undef ClusterSfDep
#define ordinary_hello (ordinary_sf.peer_capabilities[0])

static void (*ordinary_on_hello_wait)(void);
static void (*ordinary_on_hello_reset)(void);
static void
ordinary_hello_reset(Latch *latch)
{
	UT_ASSERT(latch == &MyProc->procLatch);
	latch->is_set = false;
	if (ordinary_on_hello_reset) {
		void (*hook)(void) = ordinary_on_hello_reset;
		ordinary_on_hello_reset = NULL;
		hook();
	}
}

static int
ordinary_hello_wait(Latch *latch, int flags, long ms, uint32 event)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(latch == &MyProc->procLatch
			  && (event == WAIT_EVENT_PCM_PEER_HELLO + ordinary_wait_peer
				  || event == WAIT_EVENT_PCM_PEER_OBSERVATION));
	UT_ASSERT_EQ(MyProc->wait_event_info, event);
	UT_ASSERT_EQ(flags, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH | (ms < 0 ? 0 : WL_TIMEOUT));
	UT_ASSERT(ms > 0 || (ms == -1 && ordinary_on_hello_wait != NULL));
	ordinary_hello_waits++;
	ordinary_hello_ms = ms;
	if (!ordinary_on_hello_wait) {
		fake_pcm_clock_us += (uint64)ms * 1000;
		return WL_TIMEOUT;
	}
	ordinary_on_hello_wait();
	return WL_LATCH_SET;
}

/* Explicit authenticated membership/session/peer provider inputs. Actual
 * PCM gates, E/A/I, ring handoff, native installation and IO owners remain. */
static PcmXSessionAuthResult
ordinary_session(const BufferTag *tag, ResourceXGateSnapshot *gate, int32 *master, uint64 *session)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(BufferTagsEqual(tag, &request_base.tag));
	if (check_outer_event) {
		UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_DATA_FILE_READ);
		UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
		check_outer_event = false;
	}
	if (ordinary_session_torn > 0) {
		ordinary_session_torn--;
		return PCM_X_SESSION_AUTH_CONNECTION_TORN;
	}
	if (ordinary_session_unready_once) {
		ordinary_session_unready_once = false;
		return PCM_X_SESSION_AUTH_SLOT_NOT_READY;
	}
	if (!cluster_pcm_lock_resource_x_gate_snapshot(gate) || gate->phase != RESOURCE_X_GATE_OPEN)
		return PCM_X_SESSION_AUTH_INVALID;
	*master = 0;
	if (ordinary_admission_pending) {
		*session = 0;
		return PCM_X_SESSION_AUTH_ADMISSION_NOT_READY;
	}
	if (ordinary_missing_slot) {
		*session = 0;
		return PCM_X_SESSION_AUTH_SLOT_NOT_READY;
	}
	if (!ordinary_connection_missing && ordinary_hello_churn) {
		ordinary_hello_churn--;
		cluster_sf_note_peer_hello_capabilities_gen(0, ordinary_hello.bits,
													ordinary_hello.generation + 1);
		*session = 0;
		return PCM_X_SESSION_AUTH_CONNECTION_NOT_READY;
	}
	if (ordinary_connection_missing
		|| (ordinary_hello_case
			&& (!ordinary_hello.valid
				|| !(ordinary_hello.bits & PGRAC_IC_HELLO_CAP_PCM_X_CONVERT_V1)))) {
		ordinary_connection_missing = false;
		*session = 0;
		return PCM_X_SESSION_AUTH_CONNECTION_NOT_READY;
	}
	*session = ordinary_master_session;
	return PCM_X_SESSION_AUTH_OK;
}
static ResourceXApplyResult
ordinary_current(const BufferTag *tag, const ResourceXGateSnapshot *expected, int32 master,
				 uint64 session)
{
	ResourceXGateSnapshot gate;
	int32 node;
	uint64 boot;
	if (++ordinary_current_calls > 32) {
		UT_ASSERT(false);
		pg_re_throw();
	}
	if (ordinary_unavailable != 0) {
		ordinary_unavailable--;
		return RESOURCE_X_APPLY_BAD_STATE;
	}
	if (ordinary_session(tag, &gate, &node, &boot) != PCM_X_SESSION_AUTH_OK)
		return RESOURCE_X_APPLY_STALE;
	return memcmp(&gate, expected, sizeof(gate)) == 0 && master == node && session == boot
			   ? RESOURCE_X_APPLY_APPLIED
			   : RESOURCE_X_APPLY_STALE;
}
static bool
ordinary_peer(int32 node, uint32 *generation)
{
	UT_ASSERT_EQ(node, 0);
	if (ordinary_peer_unready_once) {
		ordinary_peer_unready_once = false;
		return false;
	}
	*generation = ++ordinary_peer_samples % 2 == 1 ? 51 : ordinary_connection;
	return true;
}
static ResourceXApplyResult
ordinary_peer_result(const ClusterSemanticAdmissionToken *admission, int32 node, uint32 generation)
{
	return admission->entered && node == 0 && generation == ordinary_connection
			   ? RESOURCE_X_APPLY_APPLIED
			   : RESOURCE_X_APPLY_STALE;
}
/* The raw OPEN view can change independently of the authenticated session. */
static ClusterSemanticResourceXPeerOpenResult ordinary_open_cut
	= CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
static ClusterSemanticResourceXPeerOpenResult
ordinary_open_check(const ClusterSemanticAdmissionToken *admission, int32 node, uint32 generation)
{
	if (ordinary_open_cut != CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH)
		return ordinary_open_cut;
	return cluster_semantic_activation_resource_x_peer_open_check(admission, node, generation);
}
static bool
ordinary_peer_matches(const ClusterSemanticAdmissionToken *admission, int32 node, uint32 generation)
{
	return ordinary_open_cut == CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH
		   && ordinary_peer_result(admission, node, generation) == RESOURCE_X_APPLY_APPLIED;
}
/* A controlled R11 admission sample can race the native gate owner. */
static ClusterSemanticAdmissionResult (*ordinary_admission_sample)(void);
static ClusterSemanticAdmissionResult ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_OK;

static ClusterSemanticAdmissionResult
ordinary_enter(uint64 feature, ClusterSemanticAdmissionSide side,
			   ClusterSemanticAdmissionToken *admission)
{
	UT_ASSERT_EQ(feature, CLUSTER_SEMANTIC_FEATURE_R11_RESOURCE_X_D5_CUTOVER_V1);
	UT_ASSERT_EQ(side, CLUSTER_SEMANTIC_TARGET_SIDE);
	if (ordinary_admission_sample != NULL) {
		ClusterSemanticAdmissionResult result = ordinary_admission_sample();
		if (result != CLUSTER_SEMANTIC_ADMISSION_OK) {
			memset(admission, 0, sizeof(*admission));
			return result;
		}
	}
	if (ordinary_admission_result != CLUSTER_SEMANTIC_ADMISSION_OK) {
		memset(admission, 0, sizeof(*admission));
		return ordinary_admission_result;
	}
	*admission = request_admission;
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}
static void
ordinary_leave(ClusterSemanticAdmissionToken *admission)
{
	UT_ASSERT(admission->entered);
	admission->entered = false;
	ordinary_leaves++;
}
static void (*ordinary_on_now)(void);
static uint64
ordinary_now(void)
{
	if (ordinary_on_now != NULL) {
		void (*run)(void) = ordinary_on_now;
		ordinary_on_now = NULL;
		run();
	}
	return ordinary_fixed_clock ? fake_pcm_clock_us : ++fake_pcm_clock_us;
}
static uint64
ordinary_budget(void)
{
	return 9000000;
}
static void ordinary_deliver(void);
static void
ordinary_pause(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (ordinary_on_pause != NULL)
		ordinary_on_pause();
	if (++ordinary_pauses >= ordinary_pause_limit)
		pg_re_throw();
}
static bool check_open_send;
static uint64 open_completed_at;
static PROC_HDR *open_saved_procs;
static ClusterLmsEnqueueResult
ordinary_send(int32 master, const ResourceXDecodedFrame *frame, BufferDesc *buf,
			  const ClusterPcmOwnSnapshot *base, uint64 token, uint8 path, uint8 mode,
			  const ClusterSemanticAdmissionToken *admission, uint64 deadline_us)
{
	ClusterLmsEnqueueResult result;
	ordinary_sends++;
	if (check_open_send) {
		UT_ASSERT_EQ(fake_pcm_clock_us, open_completed_at);
		check_open_send = false;
		ordinary_fixed_clock = false;
		ProcGlobal = open_saved_procs;
	}
	request_unsent = request_entry()->resource_x_bootstrap_round;
	result = cluster_lms_outbound_enqueue_resource_x_acquire_until(
		master, frame, buf, base, token, path, mode, admission, deadline_us);
	if (ordinary_send_error)
		pg_re_throw();
	ordinary_unavailable = ordinary_unavailable_after_send;
	if (result == CLUSTER_LMS_ENQUEUE_ADMITTED)
		fake_cv_prepare_hook = ordinary_deliver;
	return result;
}
#define LockBufHdr stage_header_lock
#include "test_cluster_native_resident_preserve.inc"
#undef LockBufHdr

/* OS scheduling cut: immediately after the real admission verdict and
 * before the ordinary driver consumes it, let the original freeze owner run. */
static void (*g6_after_round)(ResourceXBootstrapRoundAction);
static ResourceXBootstrapRoundAction
g6_round_step(const ResourceXAssertion *assertion, int32 master, uint64 formation, uint64 session,
			  uint64 r4, uint32 sender, uint32 ingress, uint64 deadline, uint64 budget, uint64 now,
			  uint64 slice, const ClusterPcmOwnSnapshot *base,
			  const ResourceXDecodedAcquireIntent *episode, ResourceXDecodedFrame *dispatch,
			  ResourceXAcquisitionRef *terminal, ResourceXAcquireRoundWait *prior)
{
	ResourceXBootstrapRoundAction action
		= cluster_pcm_lock_resource_x_acquire_round_step_observe_exact(
			assertion, master, formation, session, r4, sender, ingress, deadline, budget, now,
			slice, base, episode, dispatch, terminal, prior);
	if (g6_after_round != NULL)
		g6_after_round(action);
	return action;
}

#define cluster_pcm_lock_resource_x_acquire_round_step_observe_exact g6_round_step
#define cluster_authority_wait_for_admission_publication() ordinary_admission_pending
#define gcs_block_resource_x_gate_session_snapshot_result ordinary_session
#define gcs_block_resource_x_gate_session_recheck_result ordinary_current
#define gcs_block_pcm_x_resource_x_peer_ready_exact ordinary_peer
#define cluster_semantic_activation_resource_x_peer_open_check ordinary_open_check
#define gcs_block_resource_x_target_peer_matches_exact ordinary_peer_matches
#define gcs_block_resource_x_target_peer_result_exact ordinary_peer_result
#define cluster_semantic_activation_enter ordinary_enter
#define cluster_semantic_activation_leave ordinary_leave
#define gcs_block_pcm_x_monotonic_us ordinary_now
#define gcs_block_pcm_x_retry_timeout_us ordinary_budget
#define gcs_block_resource_x_observation_pause ordinary_pause
#define cluster_lms_outbound_enqueue_resource_x_acquire_until ordinary_send
#define cluster_trace_tx_identity (ordinary_hello_case || cluster_trace_tx_identity)
#pragma push_macro("cluster_wait_probe_native")
#undef cluster_wait_probe_native
#define cluster_wait_probe_native ordinary_probe
#define ResetLatch ordinary_hello_reset
#define WaitLatch ordinary_hello_wait
#include "test_cluster_native_first_fill_gcs.inc"
#undef cluster_lms_outbound_enqueue_resource_x_acquire
#undef cluster_pcm_lock_resource_x_acquire_round_step_observe_exact
#undef WaitLatch
#undef ResetLatch
#pragma pop_macro("cluster_wait_probe_native")
#undef cluster_trace_tx_identity
#undef cluster_lms_outbound_enqueue_resource_x_acquire_until
#undef gcs_block_resource_x_observation_pause
#undef gcs_block_pcm_x_retry_timeout_us
#undef gcs_block_pcm_x_monotonic_us
#undef cluster_semantic_activation_leave
#undef cluster_semantic_activation_enter
#undef gcs_block_resource_x_target_peer_result_exact
#undef gcs_block_resource_x_target_peer_matches_exact
#undef cluster_semantic_activation_resource_x_peer_open_check
#undef gcs_block_pcm_x_resource_x_peer_ready_exact
#undef gcs_block_resource_x_gate_session_recheck_result
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef cluster_authority_wait_for_admission_publication

/* Optional native reservation implementation from a composed fixture. */
static ClusterPcmOwnResult (*ordinary_reserve_driver)(BufferDesc *, PcmLockMode,
													  ClusterPcmOwnSnapshot *, uint64 *, bool *,
													  bool *);
static ClusterPcmOwnResult
ordinary_reserve(BufferDesc *buf, PcmLockMode mode, ClusterPcmOwnSnapshot *base, uint64 *token,
				 bool *covered, bool *unused)
{
	if (ordinary_reserve_driver != NULL)
		return ordinary_reserve_driver(buf, mode, base, token, covered, unused);
	(void)unused;
	UT_ASSERT(buf == &request_buf);
	UT_ASSERT_EQ(mode, PCM_LOCK_MODE_S);
	*base = request_base;
	*token = request_token;
	*covered = false;
	return CLUSTER_PCM_OWN_OK;
}
static void
ordinary_count(IOObject object, IOContext context, IOOp op, instr_time start, uint32 count)
{
	(void)object;
	(void)context;
	(void)start;
	UT_ASSERT_EQ(op, IOOP_READ);
	UT_ASSERT_EQ(count, 1);
}
#define LockBufHdr stage_header_lock
#define TerminateBufferIO ordinary_actual_terminate
#include "test_cluster_native_disk_terminate.inc"
#undef TerminateBufferIO
#undef LockBufHdr
#define GetBufferDescriptor(id) quiet_descriptor(id)
#define relpathperm(locator, forknum) quiet_wrong_output()
#define pfree(pointer) quiet_wrong_free(pointer)
#define LockBufHdr stage_header_lock
#define TerminateBufferIO ordinary_actual_terminate
#define AbortBufferIO ordinary_actual_abort
#include "test_cluster_native_disk_abort.inc"
#undef AbortBufferIO
#undef TerminateBufferIO
#undef LockBufHdr
#undef pfree
#undef relpathperm
#undef GetBufferDescriptor
#define cluster_bufmgr_pcm_begin_grant_reservation_wait ordinary_reserve
#define LockBufHdr stage_header_lock
#define GetPrivateRefCount(buffer) request_private_pin(buffer)
#define AbortBufferIO ordinary_actual_abort
#define pgstat_prepare_io_time() ((instr_time){ 0 })
#define pgstat_count_io_op_time ordinary_count
#ifndef NATIVE_RESIDENT_REQUEST_COMPOSITION
#define cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact(...)                             \
	(ordinary_report(PANIC), RESOURCE_X_APPLY_INVALID)
#endif
#include "test_cluster_native_first_fill_native.inc"
#ifndef NATIVE_RESIDENT_REQUEST_COMPOSITION
#undef cluster_bufmgr_pcm_own_acquire_cancel_resident_wait_exact
#endif
#undef ereport
#undef pgstat_count_io_op_time
#undef pgstat_prepare_io_time
#undef AbortBufferIO
#undef GetPrivateRefCount
#undef LockBufHdr

static bool
ordinary_episode_input(ResourceXDecodedFrame *request, ResourceXDecodedFrame *legacy,
					   ResourceXIntentSlot *ticket, PcmState observed, PcmState target, uint8 path)
{
	(void)observed;
	(void)target;
	(void)path;
	*ticket = request_ticket(request);
	*legacy = ordinary_active->prepared;
	return true;
}
#define episode_begin ordinary_episode_input
#define evidence_begin ordinary_evidence_begin
#include "test_cluster_native_first_fill_evidence.inc"
#undef evidence_begin
#undef episode_begin

static EvidenceFixture ordinary_material;
static uint64 ordinary_disk_watermark;
/* Optional transport boundary for the independent master composition. */
static void (*ordinary_delivery_transport)(void);
static void
ordinary_deliver(void)
{
	ResourceXDecodedImageEnvelope *image;
	ResourceXDecodedBlockedToN *proof;
	ResourceXWireReject reject;
	uint32 component;
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (ordinary_cancel_at == 1)
		pg_re_throw();
	if (ordinary_delivery_transport != NULL) {
		ordinary_delivery_transport();
		return;
	}
	evidence_disk_watermark_scn = ordinary_disk_watermark;
	UT_ASSERT(ordinary_evidence_begin(&ordinary_material, ordinary_profile));
	evidence_disk_watermark_scn = 0;
	prepared_episode = ordinary_material.request.body.acquire_intent;
	input_observation = ordinary_active->observation;
	input_grant = ordinary_material.decision;
	input_grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	UT_ASSERT(evidence_wire(&input_grant));
	if (ordinary_profile >= 2 && ordinary_profile <= 5) {
		image = &ordinary_material.image.body.acquire_image.original_image;
		proof = &ordinary_material.image.body.acquire_image.source.original_proof;
		image->image_flags = 0;
		memset(&image->page_wal, 0, sizeof(image->page_wal));
		memcpy(image->page_bytes, disk_bytes.data, BLCKSZ);
		image->page_scn_lsn = proof->page_scn_lsn = ((PageHeader)disk_bytes.data)->pd_block_scn;
		image->page_checksum = proof->page_checksum
			= cluster_gcs_block_compute_checksum(disk_bytes.data);
		UT_ASSERT(cluster_resource_x_wire_acquire_image_crc(
			&ordinary_material.image.body.acquire_image, &component, &reject));
		proof->source_proof_crc32c = component;
		UT_ASSERT(evidence_wire(&ordinary_material.image));
	}
	input_complete(&ordinary_material, ordinary_profile);
	auth_peer_boot = 31;
	if (ordinary_cancel_at == 2)
		ordinary_master_session++;
	if (ordinary_cancel_at == 3)
		ordinary_connection++;
}

static void
ordinary_start(ClusterBufmgrFirstFill *read, int profile)
{
	EvidenceFixture unused;

	cluster_pcm_lock_register_backend_exit_hook();
	UT_ASSERT_EQ(disk_exit_count, ordinary_startup_exit_count);
	/* Initialize the existing disk/process leaves without using their
	 * prepared executor as the subject. Reset only this fresh test fixture. */
	UT_ASSERT(wait_start(&unused, 0));
	reset_fake_pcm_runtime(4);
	cluster_node_id = 1;
	ut_master_session = 101;
	master_durable_admission = true;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	fake_gcs_master_node = 0;
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	memset(read, 0, sizeof(*read));
	read->buf = &request_buf;
	ordinary_active = &read->request;
	ordinary_delivery_transport = NULL;
	ordinary_reserve_driver = NULL;
	ordinary_profile = profile;
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_panics = 0;
	ordinary_panic_hook = NULL;
	ordinary_master_session = 31;
	ordinary_connection = 61;
	ordinary_peer_samples = ordinary_current_calls = 0;
	ordinary_unavailable = ordinary_unavailable_after_send = 0;
	check_open_send = nested_open_wait = check_outer_event = false;
	ordinary_admission_pending = false;
	ordinary_session_unready_once = ordinary_peer_unready_once = false;
	ordinary_open_cut = CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
	ordinary_fixed_clock = ordinary_missing_slot = false;
	ordinary_wait_peer = 0;
	ordinary_hello_churn = ordinary_hello_waits = 0;
	ordinary_hello_ms = 0;
	ordinary_connection_missing = ordinary_hello_case = false;
	ordinary_on_hello_wait = ordinary_on_hello_reset = NULL;
	ordinary_session_torn = 0;
	ordinary_disk_watermark = 90;
	ordinary_pause_limit = 8;
	ordinary_cancel_at = 0;
	ordinary_send_error = false;
	ordinary_on_pause = NULL;
	MyBackendType = B_BACKEND;
	disk_online_join = false;
	disk_boot_decided = true;
	disk_extension = false;
	disk_on_extension = disk_on_enter = disk_on_open = disk_on_read = disk_on_end = NULL;
	disk_enter_ok = disk_end_ok = true;
	disk_open_error = disk_read_error = false;
	disk_enters = disk_ends = disk_opens = disk_reads = disk_bad_pages = disk_traces = 0;
	memset(&disk_bytes, 0x53, sizeof(disk_bytes));
	memset(disk_bytes.data, 0, SizeOfPageHeaderData);
	((PageHeader)disk_bytes.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)disk_bytes.data)->pd_upper = ((PageHeader)disk_bytes.data)->pd_special = BLCKSZ;
	((PageHeader)disk_bytes.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	((PageHeader)disk_bytes.data)->pd_block_scn = 93;
	PageSetLSNPreserveOrigin(disk_bytes.data, 12345);
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, request_base.tag.blockNum);
	disk_store();
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	stage_on_content = stage_after_content = NULL;
	complete_before_io_error = complete_after_io_error = complete_publish_error = false;
	complete_io_calls = complete_broadcasts = complete_commits = 0;
	complete_on_broadcast = NULL;
	stage_header_hook = NULL;
}

static bool
ordinary_run(ClusterBufmgrFirstFill *read)
{
	volatile bool caught = false;
	PG_TRY();
	{
		PG_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
		{
			cluster_bufmgr_first_fill_begin(&request_buf, read, IOOBJECT_RELATION,
											IOCONTEXT_NORMAL);
		}
		PG_END_ENSURE_ERROR_CLEANUP(cluster_bufmgr_first_fill_error, PointerGetDatum(read));
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT_EQ(ordinary_panics, 0);
	return !caught;
}


/* Let the first enrollment observe its own, still empty external join. The
 * second enrollment runs the same transport producer as the usual fixture. */
static uint64 g6_wait_attempt;
static int g6_sleep_before;
static bool g6_input_owner;

static void
g6_arrive_after_wait(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(fake_cv_sleep_count, g6_sleep_before + 1);
	UT_ASSERT_EQ(fake_cv_sleep_wait_event, WAIT_EVENT_PCM_ACQUIRE_MATERIAL);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(ordinary_active->observation.request.assertion_sequence, g6_wait_attempt);
	UT_ASSERT_EQ(ResourceOwnerHasBufferIO(original_io_owner, 1), g6_input_owner);
	UT_ASSERT_EQ(complete_commits, 0);
	ordinary_deliver();
	cluster_enabled = cluster_shared_config = true;
}
static void
g6_defer_first_material(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_entry()->wait_refcount), 1);
	g6_wait_attempt = ordinary_active->observation.request.assertion_sequence;
	g6_sleep_before = fake_cv_sleep_count;
	UT_ASSERT(g6_wait_attempt > 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 0);
	ordinary_delivery_transport = NULL;
	fake_cv_prepare_hook = g6_arrive_after_wait;
}


static ResourceXReconfigToken g6_freeze;
static bool g6_did_thaw, g6_is_first_fill;
static void
g6_freeze_before_round(void)
{
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
}

static void
g6_thaw_after_round(ResourceXBootstrapRoundAction action)
{
	ResourceXReconfigBatch batch;
	ResourceXGateSnapshot gate;

	g6_after_round = NULL;
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(g6_freeze.old_formation, 17);
	UT_ASSERT_EQ(g6_freeze.new_formation, 18);
	UT_ASSERT_EQ(ResourceOwnerHasBufferIO(original_io_owner, 1), g6_is_first_fill);
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_MORE);
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_DONE);
	UT_ASSERT_EQ(batch.zero_residual, 1);
	g6_did_thaw = cluster_resource_x_reconfig_thaw_exact(&g6_freeze);
	UT_ASSERT(g6_did_thaw);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(gate.formation, 18);
}
static void
g6_arm_unissued_freeze(bool first_fill)
{
	g6_is_first_fill = first_fill;
	g6_did_thaw = false;
	ordinary_on_now = g6_freeze_before_round;
	g6_after_round = g6_thaw_after_round;
}

static void
ordinary_publish_admission(void)
{
	UT_ASSERT_EQ(MyProc->wait_event_info, WAIT_EVENT_PCM_PEER_OBSERVATION);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(ordinary_hello_ms, -1);
	UT_ASSERT(ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	ordinary_admission_pending = false;
	ordinary_open_cut = CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH;
	ordinary_on_hello_wait = NULL;
	source_drain_woken_latch = NULL;
	cluster_pcm_wake_gate_waiters();
	UT_ASSERT(source_drain_woken_latch == &MyProc->procLatch);
	open_completed_at = fake_pcm_clock_us;
	ordinary_fixed_clock = true;
	if (nested_open_wait) {
		check_outer_event = true;
		source_drain_woken_latch = NULL;
	}
}

static void
first_fill_publication_completes_io(bool quorum, bool nested)
{
	ClusterBufmgrFirstFill read;
	PROC_HDR header = { 0 }, *saved_header = ProcGlobal;
	uint32 *saved_event = my_wait_event_info;

	ordinary_start(&read, 0);
	header.allProcs = MyProc;
	header.allProcCount = 1;
	ProcGlobal = &header;
	my_wait_event_info = &MyProc->wait_event_info;
	nested_open_wait = nested;
	if (nested)
		MyProc->wait_event_info = WAIT_EVENT_DATA_FILE_READ;
	ordinary_admission_pending = quorum;
	if (!quorum)
		ordinary_open_cut = CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN;
	open_saved_procs = saved_header;
	check_open_send = true;
	open_completed_at = 0;
	ordinary_on_hello_wait = ordinary_publish_admission;
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT(open_completed_at != 0 && !check_open_send);
	UT_ASSERT(!check_outer_event);
	MyProc->wait_event_info = 0;
	UT_ASSERT_EQ(ordinary_hello_waits, 1);
	UT_ASSERT_EQ(ordinary_pauses, 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT(!ResourceOwnerHasBufferIO(CurrentResourceOwner, 1));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	ProcGlobal = saved_header;
	my_wait_event_info = saved_event;
	complete_idle();
}

UT_TEST(first_fill_2404_table_publication_completes_original_io)
{
	first_fill_publication_completes_io(false, false);
}
UT_TEST(first_fill_2401_quorum_publication_completes_original_io)
{
	first_fill_publication_completes_io(true, false);
}

UT_TEST(first_fill_2404_restores_outer_wait_after_publication)
{
	first_fill_publication_completes_io(false, true);
}

UT_TEST(test_ordinary_disk_path_completes_one_original_io_and_request)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT(!read.pending);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(request_buf.buffer_type, BUF_TYPE_SCUR);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	complete_idle();
}

UT_TEST(test_ordinary_remote_current_s_and_x_never_read_disk)
{
	for (int profile = 2; profile <= 3; profile++) {
		ClusterBufmgrFirstFill read;
		ordinary_start(&read, profile);
		/* In-memory current legitimately carries its old on-disk checksum. */
		((PageHeader)disk_bytes.data)->pd_checksum ^= UINT16_MAX;
		UT_ASSERT(ordinary_run(&read));
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(complete_io_calls, 1);
		UT_ASSERT_EQ(complete_commits, 1);
		UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
		UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
		complete_idle();
	}
}

static void
ordinary_capacity_cancel(void)
{
	pg_re_throw();
}
UT_TEST(test_ordinary_capacity_cancel_retires_only_unsent_round_then_native_io)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	request_shared.rings[1].count = PGRAC_LMS_OUTBOUND_CAPACITY;
	request_on_sleep = ordinary_capacity_cancel;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.phase, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, 1);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.cancelled_attempt_floor, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_IO_ERROR);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	complete_idle();
}

UT_TEST(test_ordinary_error_inside_physical_handoff_keeps_the_exact_request_owner)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	ordinary_send_error = true;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(request_shared.rings[1].count, 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!read.pending);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	complete_idle();
}

UT_TEST(test_ordinary_cancel_while_waiting_never_creates_a_second_episode)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	ordinary_cancel_at = 1;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!read.pending);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	complete_idle();
}

UT_TEST(test_ordinary_storage_error_uses_existing_quiet_executor_cleanup)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	disk_read_error = true;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, 14);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_IO_ERROR);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!read.pending);
	complete_idle();
}

UT_TEST(test_ordinary_error_after_C_finishes_handoff_without_second_io_completion)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	complete_after_io_error = true;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_VALID);
	UT_ASSERT_EQ(cluster_pcm_own_delivery_attempt_get(0), 0);
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!read.pending);
	complete_idle();
}

UT_TEST(test_ordinary_resource_formation_is_independent_of_membership_epoch)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	reset_fake_pcm_runtime(4);
	cluster_node_id = 1;
	ut_master_session = 101;
	master_durable_admission = true;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(29),
				 RESOURCE_X_APPLY_APPLIED);
	fake_gcs_master_node = 0;
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT_EQ(read.request.gate.formation, 29);
	UT_ASSERT_EQ(read.request.episode.cluster_epoch, 17);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(ordinary_sends, 1);
	complete_idle();
}

UT_TEST(test_ordinary_completion_rechecks_master_and_transport_before_any_bytes)
{
	for (unsigned cut = 2; cut <= 3; cut++) {
		ClusterBufmgrFirstFill read;
		ordinary_start(&read, 0);
		ordinary_cancel_at = cut;
		UT_ASSERT(!ordinary_run(&read));
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(disk_reads, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose,
					 WAIT_QUIET);
		UT_ASSERT_EQ(ordinary_leaves, 1);
		UT_ASSERT(!read.pending);
		complete_idle();
	}
}

UT_TEST(test_ordinary_unavailable_observations_do_not_fail_or_repeat_request)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 0);
	ordinary_unavailable_after_send = 3;
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(ordinary_pauses, 3);
	UT_ASSERT_EQ(disk_reads, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	complete_idle();
}

UT_TEST(test_ordinary_passive_wait_rejects_lost_binding_and_closed_gate)
{
	EvidenceFixture f;
	ResourceXGateSnapshot gate;
	UT_ASSERT(wait_start(&f, 0));
	input_observation.entry_binding_generation++;
	UT_ASSERT(ordinary_wait() != RESOURCE_X_APPLY_NOT_FOUND);
	input_observation.entry_binding_generation--;
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(ordinary_wait() != RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT(!fake_cv_prepared);
	complete_idle();
}

extern ResourceXApplyResult cluster_pcm_lock_resource_x_first_fill_retire_unsent_exact(
	const ResourceXInstallClaimJoinObservation *, const ResourceXDecodedAcquireIntent *,
	ResourceXInstallClaimJoinObservation *);
extern ResourceXApplyResult cluster_pcm_lock_resource_x_requester_acquire_wait_exact(
	const ResourceXInstallClaimJoinObservation *, const ResourceXDecodedAcquireIntent *);

static ResourceXApplyResult
ordinary_unsent(const ResourceXInstallClaimJoinObservation *observation,
				const ResourceXDecodedAcquireIntent *episode,
				ResourceXInstallClaimJoinObservation *out)
{
#ifdef FIRST_FILL_PARENT_RED
	/* Parent has no exact unsent-retirement API. Retention is its only
	 * fail-closed choice; generic round clear is not an owner proof. */
	return RESOURCE_X_APPLY_BAD_STATE;
#else
	return cluster_pcm_lock_resource_x_first_fill_retire_unsent_exact(observation, episode, out);
#endif
}

static ResourceXApplyResult
ordinary_wait(void)
{
#ifdef FIRST_FILL_PARENT_RED
	return RESOURCE_X_APPLY_BAD_STATE;
#else
	return cluster_pcm_lock_resource_x_requester_acquire_wait_exact(&input_observation,
																	&prepared_episode);
#endif
}

static EvidenceFixture *ordinary_wake_fixture;
static void
ordinary_material_on_enroll(void)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT(wait_material(ordinary_wake_fixture, 0));
}

UT_TEST(test_ordinary_passive_wait_keeps_one_request_across_response_periods)
{
	EvidenceFixture f;
	ClusterPcmResourceXBootstrapRound round;
	UT_ASSERT(wait_start(&f, 0));
	round = request_entry()->resource_x_bootstrap_round;
	for (unsigned n = 0; n < 4; n++) {
		fake_pcm_clock_us += UINT64_C(60000000);
		UT_ASSERT_EQ(ordinary_wait(), RESOURCE_X_APPLY_NOT_FOUND);
		UT_ASSERT(memcmp(&round, &request_entry()->resource_x_bootstrap_round, sizeof(round)) == 0);
		UT_ASSERT_EQ(request_shared.rings[1].count, 1);
		UT_ASSERT_EQ(fake_cv_timed_sleep_timeout, 1000);
		UT_ASSERT_EQ(fake_cv_sleep_wait_event, WAIT_EVENT_PCM_COMPATIBLE_STATE_WAIT);
		UT_ASSERT(!fake_cv_prepared);
	}
	UT_ASSERT(wait_material(&f, 0));
	UT_ASSERT_EQ(ordinary_wait(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	complete_idle();
}

UT_TEST(test_ordinary_enroll_before_predicate_cannot_lose_completion)
{
	EvidenceFixture f;
	int before;
	UT_ASSERT(wait_start(&f, 0));
	ordinary_wake_fixture = &f;
	fake_cv_prepare_hook = ordinary_material_on_enroll;
	before = fake_cv_sleep_count;
	UT_ASSERT_EQ(ordinary_wait(), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(fake_cv_sleep_count, before);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	complete_idle();
}

UT_TEST(test_ordinary_incomplete_image_waits_but_wrong_stage_does_not)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	UT_ASSERT(wait_start(&f, 2));
	UT_ASSERT_EQ(evidence_offer(&f.decision, &out), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ordinary_wait(), RESOURCE_X_APPLY_NOT_FOUND);
	request_entry()->resource_x_bootstrap_round.delivery_executor_purpose = 99;
	UT_ASSERT(ordinary_wait() != RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT(!fake_cv_prepared);
	complete_idle();
}

UT_TEST(test_ordinary_unsent_round_retires_without_touching_native_io)
{
	ResourceXInstallClaimJoinObservation observation, out;
	ResourceXDecodedAcquireIntent episode;
	ClusterPcmOwnEntry own;
	uint64 attempt;
	request_start(0, false);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
					 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_FIRST_FILL,
					 &request_admission, NULL, &episode),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_install_claim_join_observe_exact(
			&request_prepared.common.logical_assertion, 0, 17, 31, 77, 51, 61, &observation),
		RESOURCE_X_APPLY_APPLIED);
	own = request_own;
	attempt = observation.request.assertion_sequence;
	UT_ASSERT_EQ(ordinary_unsent(&observation, &episode, &out), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.phase, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.highest_attempt_floor, attempt);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.cancelled_attempt_floor, attempt);
	UT_ASSERT(memcmp(&own, &request_own, sizeof(own)) == 0);
	UT_ASSERT_EQ(request_shared.rings[1].count, 0);
}

UT_TEST(test_ordinary_handoff_requires_the_original_full_e_canceler)
{
	EvidenceFixture f;
	ResourceXInstallClaimJoinObservation before, out;
	ClusterPcmResourceXBootstrapRound round;
	request_start(0, false);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_install_claim_join_observe_exact(
					 &request_prepared.common.logical_assertion, 0, 17, 31, 77, 51, 61, &before),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(wait_start(&f, 0));
	round = request_entry()->resource_x_bootstrap_round;
	UT_ASSERT_EQ(ordinary_unsent(&before, &prepared_episode, &out), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&round, &request_entry()->resource_x_bootstrap_round, sizeof(round)) == 0);
	UT_ASSERT_EQ(out.entry_binding_generation, input_observation.entry_binding_generation);
	UT_ASSERT_EQ(wait_run(), RESOURCE_X_APPLY_APPLIED);
	wait_done();
}

UT_TEST(test_ordinary_unsent_retirement_rejects_send_or_authority_debt)
{
	for (unsigned n = 0; n < 6; n++) {
		ResourceXInstallClaimJoinObservation observation, out;
		ResourceXDecodedAcquireIntent episode;
		ClusterPcmResourceXBootstrapRound round;
		request_start(0, false);
		UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(
						 &request_buf, &request_base, request_token, RESOURCE_X_ACQUIRE_FIRST_FILL,
						 &request_admission, NULL, &episode),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_install_claim_join_observe_exact(
				&request_prepared.common.logical_assertion, 0, 17, 31, 77, 51, 61, &observation),
			RESOURCE_X_APPLY_APPLIED);
		if (n == 0)
			request_entry()->resource_x_bootstrap_round.send.pending = 1;
		if (n == 1)
			request_entry()->resource_x_bootstrap_round.accepted_base = 1;
		if (n == 2)
			request_entry()->resource_x_bootstrap_round.delivery_executor_sequence = 1;
		if (n == 3)
			observation.entry_binding_generation++;
		if (n == 4)
			observation.request.assertion_sequence++;
		if (n == 5)
			request_entry()->resource_x_bootstrap_round.has_acquire_intent = 2;
		round = request_entry()->resource_x_bootstrap_round;
		UT_ASSERT(ordinary_unsent(&observation, &episode, &out) != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&round, &request_entry()->resource_x_bootstrap_round, sizeof(round)) == 0);
	}
}


UT_TEST(test_m7889_unissued_first_fill_reobserves_proved_thaw)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 2);
	g6_arm_unissued_freeze(true);
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT(g6_did_thaw);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(read.request.gate.formation, 18);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	complete_idle();
}

UT_TEST(test_m7889_original_io_waits_then_installs_image)
{
	ClusterBufmgrFirstFill read;
	ordinary_start(&read, 2);
	g6_input_owner = true;
	g6_wait_attempt = 0;
	ordinary_delivery_transport = g6_defer_first_material;
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT(g6_wait_attempt > 0);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_IN_PROGRESS | BM_IO_ERROR),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_bytes.data, disk_shared.data, BLCKSZ) == 0);
	complete_idle();
}

UT_TEST(test_m7889_changed_master_after_wait_cannot_install)
{
	ClusterBufmgrFirstFill read;
	PGIOAlignedBlock before;
	ordinary_start(&read, 2);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	ordinary_cancel_at = 2;
	UT_ASSERT(!ordinary_run(&read));
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.delivery_executor_purpose, WAIT_QUIET);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	complete_idle();
}

static int g5_thaw_case;
static bool g5_thaw_ran;
static void
g5_freeze_and_thaw_before_round(void)
{
	ResourceXReconfigBatch batch;
	ResourceXGateSnapshot gate;

	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_MORE);
	UT_ASSERT_EQ(cluster_resource_x_reconfig_sweep(&g6_freeze, 4, &batch),
				 RESOURCE_X_RECONFIG_DONE);
	UT_ASSERT_EQ(batch.zero_residual, 1);
	UT_ASSERT(cluster_resource_x_reconfig_thaw_exact(&g6_freeze));
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(gate.formation, 18);
	g5_thaw_ran = true;
}

static void
g5_gate_fault_before_round(void)
{
	ResourceXGateSnapshot gate;

	UT_ASSERT_EQ(ordinary_sends, 0);
	if (g5_thaw_case == 1) {
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
					 RESOURCE_X_APPLY_APPLIED);
		return;
	}
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
}

static void
g5_after_round_fault(ResourceXBootstrapRoundAction action)
{
	g6_after_round = NULL;
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	if (g5_thaw_case == 2) {
		reset_fake_pcm_runtime(4);
		cluster_node_id = 1;
		ut_master_session = 101;
		master_durable_admission = true;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(18),
					 RESOURCE_X_APPLY_APPLIED);
		fake_gcs_master_node = 0;
	} else if (g5_thaw_case == 3) {
		g6_thaw_after_round(action);
		ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_CLOSED;
	}
}

static void
g5_dirty_round_freeze_before_round(void)
{
	PcmEntryRef ref;
	PcmEntryAcquireResult res;

	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT(pcm_entry_ref_acquire(&request_base.tag, true, &ref, &res));
	((struct StopPcmEntryLayout *)ref.entry)->resource_x_bootstrap_round.send.pending = 1;
	pcm_entry_ref_release(&ref);
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &g6_freeze));
}

static void
g5_clear_dirty_round_and_thaw_after_round(ResourceXBootstrapRoundAction action)
{
	PcmEntryRef ref;
	PcmEntryAcquireResult res;

	g6_after_round = NULL;
	UT_ASSERT_EQ(action, RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(pcm_entry_ref_acquire(&request_base.tag, false, &ref, &res));
	((struct StopPcmEntryLayout *)ref.entry)->resource_x_bootstrap_round.send.pending = 0;
	pcm_entry_ref_release(&ref);
	g6_thaw_after_round(action);
}

UT_TEST(test_m7889_unissued_first_fill_reobserves_thaw_before_round)
{
	ClusterBufmgrFirstFill read;

	ordinary_start(&read, 2);
	g5_thaw_ran = false;
	ordinary_on_now = g5_freeze_and_thaw_before_round;
	g6_after_round = NULL;
	UT_ASSERT(ordinary_run(&read));
	UT_ASSERT(g5_thaw_ran);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(complete_commits, 1);
	UT_ASSERT_EQ(complete_io_calls, 1);
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	UT_ASSERT_EQ(read.request.gate.formation, 18);
	UT_ASSERT_EQ(pg_atomic_read_u32(&request_buf.state)
					 & (BM_VALID | BM_IO_ERROR | BM_IO_IN_PROGRESS),
				 BM_VALID);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
	complete_idle();
}

UT_TEST(test_m7889_unissued_first_fill_rejects_unthawed_blocked_forged_and_r11_closed)
{
	for (g5_thaw_case = 0; g5_thaw_case < 4; g5_thaw_case++) {
		ClusterBufmgrFirstFill read;
		PGIOAlignedBlock before;

		ordinary_start(&read, 2);
		memcpy(before.data, disk_shared.data, BLCKSZ);
		g6_is_first_fill = true;
		g6_did_thaw = false;
		ordinary_on_now = g5_gate_fault_before_round;
		g6_after_round = g5_after_round_fault;
		UT_ASSERT(!ordinary_run(&read));
		ordinary_admission_result = CLUSTER_SEMANTIC_ADMISSION_OK;
		g6_after_round = NULL;
		ordinary_on_now = NULL;
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT_EQ(ordinary_leaves, 1);
		UT_ASSERT(!read.pending);
		UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
		UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
		complete_idle();
	}
}

UT_TEST(test_m7889_unissued_first_fill_rejects_non_unissued_fail_closed_even_if_thawed)
{
	ClusterBufmgrFirstFill read;
	PGIOAlignedBlock before;

	ordinary_start(&read, 2);
	memcpy(before.data, disk_shared.data, BLCKSZ);
	g6_is_first_fill = true;
	g6_did_thaw = false;
	ordinary_on_now = g5_dirty_round_freeze_before_round;
	g6_after_round = g5_clear_dirty_round_and_thaw_after_round;
	UT_ASSERT(!ordinary_run(&read));
	g6_after_round = NULL;
	ordinary_on_now = NULL;
	UT_ASSERT(g6_did_thaw);
	UT_ASSERT_EQ(ordinary_sends, 0);
	UT_ASSERT_EQ(complete_commits, 0);
	UT_ASSERT_EQ(ordinary_leaves, 1);
	UT_ASSERT(!read.pending);
	UT_ASSERT(!ResourceOwnerHasBufferIO(original_io_owner, 1));
	UT_ASSERT(memcmp(before.data, disk_shared.data, BLCKSZ) == 0);
	complete_idle();
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(26);
	UT_RUN(test_m7889_unissued_first_fill_reobserves_proved_thaw);
	UT_RUN(test_m7889_unissued_first_fill_reobserves_thaw_before_round);
	UT_RUN(test_m7889_unissued_first_fill_rejects_unthawed_blocked_forged_and_r11_closed);
	UT_RUN(test_m7889_unissued_first_fill_rejects_non_unissued_fail_closed_even_if_thawed);
	UT_RUN(test_m7889_original_io_waits_then_installs_image);
	UT_RUN(test_m7889_changed_master_after_wait_cannot_install);
	UT_RUN(first_fill_2404_table_publication_completes_original_io);
	UT_RUN(first_fill_2401_quorum_publication_completes_original_io);
	UT_RUN(first_fill_2404_restores_outer_wait_after_publication);
	UT_RUN(test_ordinary_disk_path_completes_one_original_io_and_request);
	UT_RUN(test_ordinary_remote_current_s_and_x_never_read_disk);
	UT_RUN(test_ordinary_capacity_cancel_retires_only_unsent_round_then_native_io);
	UT_RUN(test_ordinary_error_inside_physical_handoff_keeps_the_exact_request_owner);
	UT_RUN(test_ordinary_cancel_while_waiting_never_creates_a_second_episode);
	UT_RUN(test_ordinary_storage_error_uses_existing_quiet_executor_cleanup);
	UT_RUN(test_ordinary_error_after_C_finishes_handoff_without_second_io_completion);
	UT_RUN(test_ordinary_resource_formation_is_independent_of_membership_epoch);
	UT_RUN(test_ordinary_completion_rechecks_master_and_transport_before_any_bytes);
	UT_RUN(test_ordinary_unavailable_observations_do_not_fail_or_repeat_request);
	UT_RUN(test_ordinary_passive_wait_rejects_lost_binding_and_closed_gate);
	UT_RUN(test_ordinary_unsent_round_retires_without_touching_native_io);
	UT_RUN(test_ordinary_handoff_requires_the_original_full_e_canceler);
	UT_RUN(test_ordinary_unsent_retirement_rejects_send_or_authority_debt);
	UT_RUN(test_ordinary_passive_wait_keeps_one_request_across_response_periods);
	UT_RUN(test_ordinary_enroll_before_predicate_cannot_lose_completion);
	UT_RUN(test_ordinary_incomplete_image_waits_but_wrong_stage_does_not);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

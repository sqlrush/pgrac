/* Author: SqlRush <sqlrush@gmail.com> */
/* Actual KO SPSC admission/drain, with explicit storage and ACK-queue boundary
 * fixtures. A queue-empty observation alone does not certify flush completion. */
#include "postgres.h"
#include "cluster/cluster_content_trace.h"
#include "access/xact.h"
#include "access/multixact.h"
#include "catalog/storage.h"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_hw_lease.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_ges_holder.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_lock_acquire.h"
#include "cluster/cluster_page_wal.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/storage/cluster_smgr.h"
#include "utils/memutils.h"
#include "cluster/cluster_space_storage.h"
#include "utils/resowner.h"
#include "utils/inval.h"
#include "utils/relcache.h"
#include "storage/condition_variable.h"

static unsigned ko_cv_prepare_calls;
static unsigned ko_cv_sleep_calls;
static unsigned ko_cv_cancel_calls;
static unsigned ko_cv_broadcast_calls;
static long ko_cv_last_timeout;
static uint32 ko_cv_last_wait_event;
static unsigned ko_trace_clears;
static bool ko_trace_sleep_error;
void cluster_content_trace_wait_clear(ClusterContentTraceWait kind)
{ if (kind == CLCONTENT_KO) ko_trace_clears++; }

void
ConditionVariableInit(ConditionVariable *cv)
{
	MemSet(cv, 0, sizeof(*cv));
}

void
ConditionVariablePrepareToSleep(ConditionVariable *cv pg_attribute_unused())
{
	ko_cv_prepare_calls++;
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv pg_attribute_unused(), long timeout,
							uint32 wait_event_info)
{
	ko_cv_sleep_calls++;
	ko_cv_last_timeout = timeout;
	ko_cv_last_wait_event = wait_event_info;
	if (ko_trace_sleep_error) siglongjmp(*PG_exception_stack, 1);
	return true;
}

bool
ConditionVariableCancelSleep(void)
{
	ko_cv_cancel_calls++;
	return true;
}

void
ConditionVariableBroadcast(ConditionVariable *cv pg_attribute_unused())
{
	ko_cv_broadcast_calls++;
}

/* The stop fixture exercises the legacy v2 path. Keep the newly linked v3
 * route/LOCALLOCK probes fail-closed without pulling the full GRD/lock
 * runtime into this standalone binary. Dedicated v3 tests provide the wire
 * coverage; these stubs ensure the old stop contract remains linkable. */
static bool v3_route_live;
static int holder_probe_sends;
static int holder_si_wakes;
static bool holder_probe_send_ok = true;
static TimestampTz holder_probe_clock = 1;
static ClusterPcmPiRelationScanV2 (*local_relation_scan_boundary)(RelFileLocator,
	uint64, uint32, uint32 *);
static ClusterGesHolderProbe holder_probe_sent;
bool
cluster_ges_holder_probe_send(int32 master, const ClusterGesHolderProbe *probe)
{
	holder_probe_sends++;
	holder_probe_sent = *probe;
	return holder_probe_send_ok;
}

static int32 v3_route_master_node;
static uint64 v3_route_generation;
static const ClusterICEnvelope *v3_ingress_env;
static ClusterICControlIngress v3_ingress;
static int v3_ingress_fault;
static bool v3_route_drift_flush;

bool
cluster_ic_dispatch_control_ingress(const ClusterICEnvelope *env, ClusterICControlIngress *out)
{
	memset(out, 0, sizeof(*out));
	if (env != v3_ingress_env || v3_ingress_fault == 1)
		return false;
	*out = v3_ingress;
	return true;
}

static bool marker_capable = true, v3_local_ax, drive_v3_ack, marker_error;
static bool drive_v3_failure;
static uint32 object_wire_missing_capabilities;
static ClusterICSendResult (*object_wire_send_hook)(uint8, int32, const void *, uint32);
static bool fixture_recovering;
static int failed_reply_count;
static ClusterGrdHolderId v3_local_holder;
Oid MyDatabaseId;
static int marker_registrations;
static int failure_records;
static int32 failed_peer;
static uint64 failed_batch;
static uint64 marker_batch;
static ClusterKoSharedMessageV3 sent_v3_request, sent_v3_ack;
static ClusterICSendResult v3_send_result = CLUSTER_IC_SEND_DONE;
static uint64 v3_refuse_batch;
static bool v3_send_throw;
static void (*v3_ack_send_hook)(void);
static void (*lmon_wakeup_hook)(void);
static const ClusterSpaceDropState *native_window_space;
static const ClusterKoCompletionV2 *native_window_space_owner;
static unsigned native_window_space_checks, native_window_space_releases;
static unsigned native_window_space_finishes;
static uint32 native_window_space_diagnostic = CLUSTER_KO_NATIVE_SPACE_PUBLICATION;
static bool (*native_window_space_finish_hook)(const ClusterKoCompletionV2 *,
	const ClusterKoDirectoryIoV3 *, ClusterPageWalBindingV1 *, void *);
bool
cluster_space_drop_complete_v4(const ClusterSpaceDropState *state,
	const ClusterKoCompletionV2 *completion, const ClusterKoDirectoryIoV3 *io,
	ClusterPageWalBindingV1 *terminal, void *wal, uint32 *diagnostic_stage)
{
	Assert(state == native_window_space && completion == native_window_space_owner);
	native_window_space_finishes++;
	*diagnostic_stage = native_window_space_diagnostic;
	return native_window_space_finish_hook != NULL
		&& native_window_space_finish_hook(completion, io, terminal, wal);
}
bool
cluster_space_drop_committed_owner_v4(const ClusterSpaceDropState *state,
									 const ClusterKoCompletionV2 *completion)
{
	native_window_space_checks++;
	return state != NULL && state == native_window_space && completion == native_window_space_owner;
}
void
cluster_space_drop_finish(ClusterSpaceDropState *state)
{
	Assert(state != NULL && state == native_window_space);
	native_window_space_releases++;
}
static void (*native_window_wait_hook)(void);
static unsigned native_window_errors_flushed;

int32
cluster_grd_lookup_master_gen(const ClusterResId *resid, uint64 *generation)
{
	(void)resid;
	if (v3_route_live) {
		if (generation != NULL)
			*generation = v3_route_generation;
		return v3_route_master_node;
	}
	if (generation != NULL)
		*generation = 0;
	return -1;
}

void
cluster_grd_resid_decode(const ClusterResId *resid, LOCKTAG *locktag)
{
	(void)resid;
	if (locktag != NULL)
		MemSet(locktag, 0, sizeof(*locktag));
}

/* Exact relation key at the GRD boundary of this native-wrapper fixture. */
void
cluster_grd_resid_encode(const LOCKTAG *tag, ClusterResId *resid)
{
	MemSet(resid, 0, sizeof(*resid));
	resid->field1 = tag->locktag_field1;
	resid->field2 = tag->locktag_field2;
	resid->type = tag->locktag_type;
	resid->lockmethodid = tag->locktag_lockmethodid;
}

bool
cluster_lock_current_ax_binding(const LOCKTAG *locktag, ClusterGrdHolderId *holder,
										uint64 *request_id, int32 *master_node,
										uint64 *master_generation)
{
	(void)locktag;
	if (!v3_local_ax)
		return false;
	*holder = v3_local_holder;
	*request_id = holder->request_id;
	*master_node = v3_route_master_node;
	*master_generation = v3_route_generation;
	return true;
}

static bool ko_offer_notice_fixture(const ClusterPiWritebackNoticeV1 *, uint32, uint64 *,
									ClusterPiWritebackFactV2 *);
static bool ko_offer_ack_fixture(const ClusterPiWritebackJobV1 *, uint32, uint64,
								 ClusterWalWriterToken *);
static bool ko_drop_poll_fixture(uint32 *, bool *);
static bool (*ko_drop_poll_boundary)(uint32 *, bool *);
static bool (*ko_extension_page_boundary)(RelFileLocator, BlockNumber);
static void (*ko_extension_flush_boundary)(XLogRecPtr);
static void (*ko_extension_sync_boundary)(SMgrRelation, ForkNumber);
static bool ko_extension_page_fixture(RelFileLocator, BlockNumber);
static void ko_extension_flush_fixture(XLogRecPtr);
static void ko_extension_sync_fixture(SMgrRelation, ForkNumber);
#ifndef Z_REAL_WB_PROOF
static bool ko_local_closed_fixture(RelFileLocator, uint64, uint64 *);
static bool ko_local_revision_fixture(uint64);
#endif
#define cluster_smgr_drop_work_poll ko_drop_poll_fixture
#define cluster_smgr_finish_extension_page_v3 ko_extension_page_fixture
#define XLogFlush ko_extension_flush_fixture
#define smgrimmedsync ko_extension_sync_fixture
#define cluster_pi_writeback_structure_offer_read_v2 ko_offer_notice_fixture
#define cluster_pi_writeback_structure_offer_ack_v2 ko_offer_ack_fixture
#ifndef Z_REAL_WB_PROOF
#define cluster_pi_writeback_local_relation_closed_v3 ko_local_closed_fixture
#define cluster_pi_writeback_local_revision_current_v3 ko_local_revision_fixture
#endif
#include "../../backend/cluster/cluster_ko_lock.c"
#undef cluster_smgr_drop_work_poll
#undef cluster_smgr_finish_extension_page_v3
#undef XLogFlush
#undef smgrimmedsync
#undef cluster_pi_writeback_structure_offer_read_v2
#undef cluster_pi_writeback_structure_offer_ack_v2
#undef printf
#include "unit_test.h"

UT_DEFINE_GLOBALS();

static bool
ko_extension_page_fixture(RelFileLocator locator, BlockNumber block)
{
	Assert(SpinLockFree(&ko_state->shared_lock));
	return ko_extension_page_boundary != NULL && ko_extension_page_boundary(locator, block);
}

static void
ko_extension_flush_fixture(XLogRecPtr lsn)
{
	Assert(SpinLockFree(&ko_state->shared_lock));
	if (ko_extension_flush_boundary != NULL)
		ko_extension_flush_boundary(lsn);
}

static void
ko_extension_sync_fixture(SMgrRelation smgr, ForkNumber fork)
{
	if (ko_extend_executor.active) {
		Assert(SpinLockFree(&ko_state->shared_lock));
		if (ko_extension_sync_boundary != NULL)
			ko_extension_sync_boundary(smgr, fork);
		return;
	}
	smgrimmedsync(smgr, fork);
}
PGPROC *MyProc;
static ClusterGesRedeclareResult release_poll_result = CLUSTER_GES_REDECLARE_PENDING;
static int release_poll_calls;
static bool release_poll_error;
static uint32 release_group;
static uint32 fixture_lock_group;
uint32
cluster_ges_current_lock_group(const ClusterGrdHolderId *holder)
{
	return fixture_lock_group;
}
ClusterGesRedeclareResult
cluster_ges_release_poll(ClusterGesReleaseAttempt *attempt, const ClusterResId *resid,
						 const ClusterGrdHolderId *holder, int32 master, uint64 generation,
						 uint32 group)
{
	release_poll_calls++;
	release_group = group;
	attempt->exchange.initialized = true;
	attempt->exchange.key.request_id = holder->request_id;
	if (release_poll_error) {
		release_poll_error = false;
		pg_re_throw();
	}
	return release_poll_result;
}

bool IsUnderPostmaster = true;
AuxProcType MyAuxProcType = SinvalBcastProcess;
int cluster_node_id = 0;
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;
int MyProcPid = 199;
BackendType MyBackendType = B_BACKEND;
BackendId MyBackendId = 1;
volatile sig_atomic_t InterruptPending;
volatile uint32 InterruptHoldoffCount;
volatile uint32 QueryCancelHoldoffCount;
volatile uint32 CritSectionCount;
bool cluster_enabled = true;
bool cluster_object_reuse_flush_enabled = false;
bool cluster_shared_config = false;
bool cluster_trace_normal_stop;
bool cluster_smart_fusion;
int cluster_smart_fusion_tier_min = CLUSTER_IC_TIER_1;
bool cluster_ic_suppress_caps_reply;
bool cluster_ic_suppress_gcs_done_cap;
bool cluster_ic_suppress_xid_flock_cap;
int cluster_space_affinity = CLUSTER_SPACE_AFFINITY_STATIC;
int cluster_injection_armed_count = 0;

bool
cluster_injection_is_armed(const char *name pg_attribute_unused())
{
	return false;
}
static ClusterKoShared storage;
static ClusterHwLeaseShared leases;
static ClusterNodeInfo peer;
static SMgrRelationData relation;
static bool removal_ready = true;
static bool flushing;
static int flush_count, drop_count, ack_count, wake_count;
static KoFlushAckHeader last_ack;
static uint64 current_epoch;
static uint32 existing_forks, synced_forks;
static int sync_count, sync_fail_fork, epoch_change_sync_fork;
static bool epoch_change_flush, epoch_change_drop;
static int v3_fence_drift_sync;
static bool shared_relation;
static uint64 recorded_batch;
static int record_count;
static bool barrier_active, barrier_complete, epoch_change_complete;
static int barrier_requests, barrier_waits, barrier_removes;
/* Virtual time and scheduled delivery exercise the actual origin wait and
 * ACK handler without a wall-clock sleep or a remote physical-drain claim. */
static bool barrier_clock_wait, barrier_boot_drift;
static int barrier_reply_after, barrier_stale_at, barrier_interrupt_at, barrier_identity_at;
static TimestampTz barrier_registered_deadline;
static int barrier_interrupt_sqlstate;
static void (*barrier_before_interrupt)(void);
static bool multiple_barriers;
static uint64 allocated_batch, active_batch;
static uint64 fixture_absent_ack_batch;
static unsigned fixture_absent_ack_removes;
static int barrier_record_base;
static KoFlushHeader last_request;
static bool gate_admit = true;
static ClusterFormationSnapshotV1 formation;
static ClusterWalSourceRef writer;
static ClusterSpaceIdentity space_identity;
static uint64 member_generation;
static bool capture_ok, cap_ok, space_ok, generation_race;
static bool native_commit_active;
static uint32 (*native_capability_hook)(void);
static unsigned origin_drain_calls, origin_flush_calls, origin_invalidate_calls;
static unsigned origin_sync_calls, origin_waits;
static uint32 origin_synced_forks;
static ClusterBufferDrainResult (*origin_drain_hook)(bool, uint32 *, uint32 *);
static void (*origin_sync_hook)(ForkNumber);
static void (*origin_wait_hook)(void);
static int fixture_error_level;
static unsigned fixture_log_events;
static char stop_owner_trace_detail[2048];
static unsigned peer_stage_trace_events;
static uint32 peer_stage_trace_mask;

static bool
ko_drop_poll_fixture(uint32 *cursor, bool *completed)
{
	return ko_drop_poll_boundary != NULL && ko_drop_poll_boundary(cursor, completed);
}
static int cap_missing_peer = -1, cap_zero_peer = -1, cap_change_cut_peer = -1;
static int cut_writer_samples, cut_writer_change_at, cut_cap_samples[CLUSTER_KO_SHARED_NODE_LIMIT];
static int cut_cap_change_peer = -1;
static int space_reads, send_calls, lock_calls;
static bool real_space_reader, space_current_refused, space_locked, space_pinned;
static bool allow_space_locator_mismatch;
static int ordinary_space_locks, maintenance_space_locks, space_current_refuse_at;
static PGAlignedBlock space_page;
static bool fixture_space_read_identity(RelFileLocator, ClusterSpaceIdentity *);
static bool fixture_space_read_maintenance_identity(RelFileLocator, ClusterSpaceIdentity *);
static void fixture_pcm_backend_gate(void);
static int boot_change_phase;
static bool cancel_wait;
static bool drive_shared_ack;
static bool expecting_error;
static int reported_sqlstate;
static char reported_hint[256];
static char reported_message[2048];
static char last_native_failure_log[2048];
static unsigned native_failure_log_events;
static unsigned native_fixture_error_multibyte_offset;
static ClusterKoSharedMessageV2 last_shared_request, last_shared_ack;
static ClusterPiWritebackFactV2 offered_structure;
static bool offer_notice_live;
static const ClusterPiWritebackNoticeV1 *offer_notice = (const ClusterPiWritebackNoticeV1 *)9;
static const ClusterPiWritebackJobV1 *offer_job = (const ClusterPiWritebackJobV1 *)11;
static ClusterWalWriterToken offered_peer;
static bool offer_ack_live, offer_ack_drift;
static uint32 offer_ack_slot;
static uint64 offer_ack_serial;
/* The exact opaque transport ACK is the boundary here; the writeback suite
 * verifies that the real singleton job cannot mint it from an empty reply. */
static bool
ko_offer_ack_fixture(const ClusterPiWritebackJobV1 *job, uint32 slot, uint64 serial,
					 ClusterWalWriterToken *out)
{
	if (!offer_ack_live || job != offer_job || slot != offer_ack_slot || serial != offer_ack_serial)
		return false;
	if (offer_ack_drift)
		storage.contexts[slot].serial++;
	*out = offered_peer;
	return true;
}
/* The authenticated WB notice is this unit's explicit input boundary. Its
 * runtime identity checks execute in the writeback unit; no raw public fact
 * is accepted by the KO owner. */
static bool
ko_offer_notice_fixture(const ClusterPiWritebackNoticeV1 *notice, uint32 index, uint64 *revision,
						ClusterPiWritebackFactV2 *out)
{
	if (!offer_notice_live || notice != offer_notice || index != 0)
		return false;
	*revision = 7;
	*out = offered_structure;
	return true;
}
/* PCM is the explicit read-only module boundary in this owner fixture;
 * the PCM unit exercises its actual registry/protocol table. */
static ClusterPcmPiRelationScanV2 relation_scan_result;
static uint32 relation_scan_calls, relation_scan_advance;
static bool relation_scan_epoch_drift, relation_scan_slot_drift, relation_scan_freeze_drift;
static uint64 relation_gate_freeze;
static uint64 relation_gate_formation;
static bool relation_gate_ok;
static ClusterPcmPiRelationScanV2 local_relation_scan_result;
static uint32 local_relation_scan_calls, local_relation_scan_advance;
static uint32 local_discard_calls;
static bool local_pi_only_pending;
static RelFileNumber local_scan_rel_number = 99;
static bool local_writeback_closed;
static uint64 local_writeback_revision;
static uint32 local_relation_scan_input;
static void (*local_relation_scan_hook)(RelFileLocator);
static unsigned native_window_origin_wait_limit = 8;
static unsigned local_relation_scan_drift;
static void (*relation_gate_sample_hook)(void);
static void (*local_writeback_sample_hook)(void);
bool
cluster_pcm_lock_resource_x_gate_snapshot(ResourceXGateSnapshot *out)
{
	if (relation_gate_sample_hook != NULL)
		relation_gate_sample_hook();
	if (!relation_gate_ok)
		return false;
	memset(out, 0, sizeof(*out));
	out->phase = RESOURCE_X_GATE_OPEN;
	out->formation = relation_gate_formation != 0 ? relation_gate_formation : current_epoch;
	out->freeze_generation = relation_gate_freeze;
	return true;
}
ClusterPcmPiRelationScanV2
cluster_pcm_lock_pi_relation_scan_v2(RelFileLocator locator, uint64 epoch, uint32 budget,
									 uint32 *cursor)
{
	UT_ASSERT_EQ(locator.relNumber, 99);
	UT_ASSERT_EQ(epoch, current_epoch);
	UT_ASSERT_EQ(budget, 128);
	relation_scan_calls++;
	*cursor += relation_scan_advance;
	if (relation_scan_epoch_drift)
		current_epoch++;
	if (relation_scan_slot_drift)
		storage.contexts[0].serial++;
	if (relation_scan_freeze_drift)
		relation_gate_freeze++;
	return relation_scan_result;
}

ClusterPcmPiRelationScanV2
cluster_pcm_lock_ko_local_relation_scan_v3(RelFileLocator locator, uint64 epoch, uint32 budget,
										   uint32 *cursor)
{
	if (epoch != (relation_gate_formation != 0 ? relation_gate_formation : current_epoch))
		return CLUSTER_PCM_PI_RELATION_INVALID;
	UT_ASSERT_EQ(budget, 128);
	local_relation_scan_calls++;
	local_relation_scan_input = *cursor;
	if (local_relation_scan_hook != NULL)
		local_relation_scan_hook(locator);
	if (local_relation_scan_boundary != NULL)
		return local_relation_scan_boundary(locator, epoch, budget, cursor);
	UT_ASSERT_EQ(locator.relNumber, local_scan_rel_number);
	*cursor += local_relation_scan_advance;
	if (local_relation_scan_drift == 1)
		relation_gate_freeze++;
	if (local_relation_scan_drift == 2)
		(void)pg_atomic_fetch_add_u64(&storage.peer_admission_revision, 1);
	if (local_relation_scan_drift == 3)
		relation_gate_ok = false;
	if (local_relation_scan_drift == 4)
		pg_re_throw();
	if (local_relation_scan_drift == 5)
		relation_gate_formation++;
	return local_relation_scan_result;
}

/* The actual PCM reference consumer is exercised by its linked PCM fixture. */
ClusterPcmPiRelationScanV2 cluster_pcm_lock_ko_local_relation_discard_v4(
	RelFileLocator locator, uint64 formation, uint32 budget, uint32 *cursor);
ClusterPcmPiRelationScanV2
cluster_pcm_lock_ko_local_relation_discard_v4(RelFileLocator locator, uint64 formation,
											  uint32 budget, uint32 *cursor)
{
	ClusterPcmPiRelationScanV2 result;

	local_discard_calls++;
	UT_ASSERT(cluster_ko_local_drop_discard_current_v4(locator));
	result = cluster_pcm_lock_ko_local_relation_scan_v3(locator, formation, budget, cursor);
	return local_pi_only_pending && result == CLUSTER_PCM_PI_RELATION_PENDING
		? CLUSTER_PCM_PI_RELATION_EMPTY : result;
}

ClusterPcmPiRelationScanV2
cluster_pcm_lock_ko_local_relation_scan_v3_identity(RelFileLocator locator, uint64 epoch,
														 uint32 budget, uint32 *cursor,
														 ClusterPcmPiPendingIdentityV1 *pending_out)
{
	ClusterPcmPiRelationScanV2 result
		= cluster_pcm_lock_ko_local_relation_scan_v3(locator, epoch, budget, cursor);

	if (result == CLUSTER_PCM_PI_RELATION_PENDING && pending_out != NULL) {
		memset(pending_out, 0, sizeof(*pending_out));
		pending_out->registry_slot = 530;
		pending_out->tag = (BufferTag) {
			.spcOid = 1663,
			.dbOid = 5,
			.relNumber = 99,
			.forkNum = SPACE_FORKNUM,
			.blockNum = 0
		};
		pending_out->binding_generation = 75;
		pending_out->local_pi_revision = 1;
		pending_out->pcm_state = PCM_STATE_N;
		pending_out->current_holder_node = -1;
		pending_out->master_holder_node = -1;
		pending_out->master_node = 0;
		pending_out->pi_source_node_first = 0;
		pending_out->pi_source_node_last = 0;
		pending_out->pi_source_boot_first = 11;
		pending_out->pi_source_boot_last = 11;
		pending_out->pi_source_slot_first = 1;
		pending_out->pi_source_slot_last = 1;
		pending_out->pending_predicate_mask = CLUSTER_PCM_PI_PENDING_LOCAL_PI;
		pending_out->local_pi_first.token = 6398;
		pending_out->local_pi_last.token = 6398;
		pending_out->valid = true;
	}
	return result;
}

#ifndef Z_REAL_WB_PROOF
bool
cluster_pi_writeback_local_relation_closed_v3(RelFileLocator locator, uint64 formation,
											  uint64 *revision)
{
	UT_ASSERT_EQ(locator.relNumber, local_scan_rel_number);
	UT_ASSERT_EQ(formation, current_epoch);
	*revision = local_writeback_closed ? local_writeback_revision : 0;
	return local_writeback_closed;
}

bool
cluster_pi_writeback_local_revision_current_v3(uint64 revision)
{
	bool current = revision != 0 && revision != UINT64_MAX && revision == local_writeback_revision;

	/* A WB/gate revision can change after this atomic observation, before
	 * the KO owner consumes it. No KO-protected state is changed here. */
	if (local_writeback_sample_hook != NULL)
		local_writeback_sample_hook();
	return current;
}
#undef cluster_pi_writeback_local_relation_closed_v3
#undef cluster_pi_writeback_local_revision_current_v3
#endif

static void (*exit_callback)(int, Datum);
static ResourceReleaseCallback resource_callback;
static XactCallback xact_callback;
ResourceOwner CurrentResourceOwner = (ResourceOwner)1;
ResourceOwner CurTransactionResourceOwner = (ResourceOwner)1;
ResourceOwner TopTransactionResourceOwner = (ResourceOwner)1;
MemoryContext TopTransactionContext = (MemoryContext)1;
MemoryContext TopMemoryContext = (MemoryContext)4;
MemoryContext CurrentMemoryContext = (MemoryContext)1;
/* Explicit standard-PG allocator boundary. Actual KO publication, owners,
 * queue cut and active-slot consumers execute from the product source. */
static void *native_allocations[512];
static unsigned native_allocated, native_allocate_calls, native_detaches, native_releases;
static unsigned native_free_calls;
static dsa_pointer marker_native_allocation;
static bool native_alloc_fail;
size_t
dsa_minimum_size(void)
{
	return 65536;
}
Size
add_size(Size a, Size b)
{
	Assert(a <= SIZE_MAX - b);
	return a + b;
}
int
LWLockNewTrancheId(void)
{
	return 71;
}
void
LWLockRegisterTranche(int id, const char *name)
{
	Assert(id == 71);
}
dsa_area *
dsa_create_in_place(void *place, size_t size, int tranche, dsm_segment *seg)
{
	Assert(native_allocated == 0);
	return (dsa_area *)1;
}
dsa_area *
dsa_attach_in_place(void *place, dsm_segment *seg)
{
	Assert(SpinLockFree(&storage.shared_lock));
	return (dsa_area *)1;
}
void
dsa_pin(dsa_area *area)
{
	Assert(area == (dsa_area *)1);
}
void
dsa_pin_mapping(dsa_area *area)
{
	Assert(area == (dsa_area *)1);
}
void
dsa_detach(dsa_area *area)
{
	Assert(SpinLockFree(&storage.shared_lock));
	native_detaches++;
}
void
dsa_release_in_place(void *place)
{
	Assert(SpinLockFree(&storage.shared_lock));
	native_releases++;
}
dsa_pointer
dsa_allocate_extended(dsa_area *area, size_t size, int flags)
{
	Assert(SpinLockFree(&storage.shared_lock));
	Assert(flags == (DSA_ALLOC_ZERO | DSA_ALLOC_NO_OOM));
	native_allocate_calls++;
	if (native_alloc_fail)
		return InvalidDsaPointer;
	for (unsigned i = 1; i < lengthof(native_allocations); i++)
		if (native_allocations[i] == NULL) {
			native_allocations[i] = calloc(1, size);
			native_allocated++;
			return i;
		}
	abort();
}
void *
dsa_get_address(dsa_area *area, dsa_pointer dp)
{
	Assert(SpinLockFree(&storage.shared_lock));
	Assert(dp > 0 && dp < lengthof(native_allocations) && native_allocations[dp] != NULL);
	return native_allocations[dp];
}
void
dsa_free(dsa_area *area, dsa_pointer dp)
{
	void *address = dsa_get_address(area, dp);
	free(address);
	native_allocations[dp] = NULL;
	native_allocated--;
	native_free_calls++;
}

ResourceOwner
ResourceOwnerGetParent(ResourceOwner owner)
{
	Assert(owner == (ResourceOwner)1 || owner == (ResourceOwner)2 || owner == (ResourceOwner)3);
	return owner == (ResourceOwner)3   ? (ResourceOwner)2
		   : owner == (ResourceOwner)2 ? (ResourceOwner)1
									   : NULL;
}
static int completion_allocations;
static unsigned gate_calls;
static unsigned liveness_calls;
int cluster_ges_request_timeout_ms = 100;
int cluster_sinval_ack_timeout_ms = 100;
Latch *MyLatch;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;

void *
MemoryContextAllocZero(MemoryContext context, Size size)
{
	Assert(context == TopTransactionContext || context == TopMemoryContext);
	Assert(SpinLockFree(&storage.shared_lock));
	completion_allocations++;
	return calloc(1, size);
}
void
pfree(void *p)
{
	completion_allocations--;
	free(p);
}
/* Only the allocation-free writeback codec is reachable in this fixture. */
void *
palloc0(Size size)
{
	abort();
}
void
RegisterResourceReleaseCallback(ResourceReleaseCallback callback, void *arg)
{
	Assert(arg == NULL);
	resource_callback = callback;
}

void
RegisterXactCallback(XactCallback callback, void *arg)
{
	Assert(arg == NULL);
	xact_callback = callback;
}


void
ProcessInterrupts(void)
{
	InterruptPending = false;
	if (barrier_interrupt_sqlstate != 0)
		reported_sqlstate = barrier_interrupt_sqlstate;
	pg_re_throw();
}
void
before_shmem_exit(pg_on_exit_callback function, Datum arg)
{
	Assert(arg == 0);
	exit_callback = function;
}
uint64
cluster_membership_cut_generation(void)
{
	return member_generation;
}
static uint32 native_real_capability_word(void);
#define cluster_ic_local_capability_word native_real_capability_word
#include "test_cluster_ko_native_capability.inc"
#undef cluster_ic_local_capability_word

/* Retained v3 tests explicitly simulate the old binary's capability profile.
 * New-path tests select native_real_capability_word without adding any bits. */
static uint32
native_legacy_v3_capability_word(void)
{
	uint32 caps = native_real_capability_word() & ~PGRAC_IC_HELLO_CAP_KO_COMMITTED_DISCARD_V1;

	if (cluster_shared_config && cluster_interconnect_tier == CLUSTER_IC_TIER_1)
		caps |= PGRAC_IC_HELLO_CAP_KO_OBJECT_DRAIN_V3;
	return caps;
}

uint32
cluster_ic_local_capability_word(void)
{
	if (native_capability_hook != NULL)
		return native_capability_hook();
	/* Keep each old-protocol fixture on its original binary profile. */
	if (v3_route_live)
		return native_legacy_v3_capability_word();
	return native_commit_active ? PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2 : 0;
}
bool
cluster_membership_cut_generation_current(uint64 g)
{
	return !generation_race && g != 0 && g == member_generation;
}
bool
cluster_reconfig_capture_formation_snapshot_v1(uint16 origin, ClusterFormationSnapshotV1 *out)
{
	Assert(SpinLockFree(&storage.shared_lock));
	Assert(origin == cluster_node_id + 1);
	*out = formation;
	out->local_epoch = current_epoch;
	return capture_ok;
}
bool
cluster_wal_thread_current_v2_ref(ClusterWalSourceRef *out)
{
	*out = writer;
	if (++cut_writer_samples == cut_writer_change_at)
		out->claim.identity.origin_owner_incarnation++;
	return true;
}
bool
cluster_space_relation_read_identity(RelFileLocator locator, ClusterSpaceIdentity *out)
{
	Assert(SpinLockFree(&storage.shared_lock));
	if (!allow_space_locator_mismatch)
		Assert(RelFileLocatorEquals(locator, space_identity.key.locator));
	space_reads++;
	if (real_space_reader)
		return fixture_space_read_identity(locator, out);
	*out = space_identity;
	return space_ok;
}
bool
cluster_space_relation_read_maintenance_identity(RelFileLocator locator, ClusterSpaceIdentity *out)
{
	if (!real_space_reader)
		return cluster_space_relation_read_identity(locator, out);
	space_reads++;
	return fixture_space_read_maintenance_identity(locator, out);
}

/* The buffer/current boundary is deterministic; the SPACE namespace, CRC,
 * LIVE validation, reader dispatch, and ordinary S identity gate are real. */
Buffer
ReadBufferWithoutRelcache(RelFileLocator locator, ForkNumber fork, BlockNumber block,
						 ReadBufferMode mode, BufferAccessStrategy strategy, bool permanent)
{
	Assert(fork == SPACE_FORKNUM && block == 0 && mode == RBM_NORMAL);
	Assert(!space_pinned && !space_locked);
	if (!space_ok)
		return InvalidBuffer;
	if (!cluster_space_identity_page_encode(&space_identity, 17, space_page.data, BLCKSZ))
		abort();
	space_pinned = true;
	return 1;
}
BlockNumber
smgrnblocks(SMgrRelation rel, ForkNumber fork)
{
	Assert(rel == &relation && fork == SPACE_FORKNUM);
	return 2;
}
void
LockBuffer(Buffer buffer, int mode)
{
	Assert(buffer == 1 && space_pinned && mode == BUFFER_LOCK_SHARE);
	ordinary_space_locks++;
	fixture_pcm_backend_gate();
	space_locked = true;
}
bool
ClusterLockBufferExclusiveRetryAware(Buffer buffer)
{
	Assert(buffer == 1 && space_pinned && !space_locked);
	maintenance_space_locks++;
	if (space_current_refused || maintenance_space_locks == space_current_refuse_at)
		return false;
	space_locked = true;
	return true;
}
void
ReleaseBuffer(Buffer buffer)
{
	Assert(buffer == 1 && space_pinned && !space_locked);
	space_pinned = false;
}
void
UnlockReleaseBuffer(Buffer buffer)
{
	Assert(buffer == 1 && space_pinned && space_locked);
	space_locked = false;
	ReleaseBuffer(buffer);
}
bool
cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	abort();
}
#undef BufferGetPage
#define BufferGetPage(buffer) ((void)(buffer), (Page)space_page.data)
#define BufferGetBlockNumber(buffer) ((void)(buffer), 0)
#undef BufferIsValid
#define BufferIsValid(buffer) ((buffer) != InvalidBuffer)
#define cluster_space_relation_read_identity fixture_space_read_identity
#define cluster_space_relation_read_maintenance_identity fixture_space_read_maintenance_identity
#include "test_cluster_ko_space.inc"
#undef cluster_space_relation_read_identity
#undef cluster_space_relation_read_maintenance_identity
#undef BufferGetPage
#undef BufferGetBlockNumber
#undef BufferIsValid

bool
cluster_sf_peer_capability_word_sample(int32 peer_id, uint32 required, uint32 *word,
									   uint32 *generation)
{
	Assert(peer_id >= 0 && peer_id < CLUSTER_KO_SHARED_NODE_LIMIT && peer_id != cluster_node_id
		   && (required == PGRAC_IC_HELLO_CAP_KO_SHARED_V2
			   || required == PGRAC_IC_HELLO_CAP_KO_OBJECT_DRAIN_V3
			   || required
					  == (PGRAC_IC_HELLO_CAP_KO_OBJECT_DRAIN_V3
						  | PGRAC_IC_HELLO_CAP_KO_COMMIT_FENCE_V1)
			   || required == (PGRAC_IC_HELLO_CAP_KO_COMMITTED_DISCARD_V1
							   | PGRAC_IC_HELLO_CAP_KO_COMMIT_FENCE_V1)));
	if ((required & (PGRAC_IC_HELLO_CAP_KO_OBJECT_DRAIN_V3
					 | PGRAC_IC_HELLO_CAP_KO_COMMITTED_DISCARD_V1)) != 0) {
		*word = marker_capable ? required : required & ~PGRAC_IC_HELLO_CAP_KO_COMMIT_FENCE_V1;
		*word &= ~object_wire_missing_capabilities;
		*generation = v3_route_live ? 19 : 0;
		return v3_route_live;
	}
	*word = required;
	*generation = peer_id == cap_zero_peer ? 0 : 19;
	if (++cut_cap_samples[peer_id] > 1 && peer_id == cut_cap_change_peer)
		(*generation)++;
	if (peer_id == cap_change_cut_peer)
		member_generation++;
	return cap_ok && peer_id != cap_missing_peer;
}
/* The separate catalog_inval fixture executes actual transaction ownership.
 * Here this boundary checks the original KO producer's exact registration
 * ordering and error cleanup before any request escapes. */
void
CacheInvalidateKoCommit(uint64 batch)
{
	UT_ASSERT(SpinLockFree(&storage.shared_lock));
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT(!barrier_active);
	marker_registrations++;
	marker_batch = batch;
	marker_native_allocation
		= ko_completions == NULL ? InvalidDsaPointer : ko_completions->native_allocation;
	if (marker_error)
		pg_re_throw();
}
static void
shared_send_tick(void)
{
	AuxProcType saved = MyAuxProcType;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	MyAuxProcType = saved;
}
ClusterICSendResult
cluster_ic_send_envelope(uint8 type, int32 dest, const void *bytes, uint32 length)
{
	ClusterKoSharedMessageV2 m;
	Assert(SpinLockFree(&storage.shared_lock));
	if (object_wire_send_hook != NULL)
		return object_wire_send_hook(type, dest, bytes, length);
	if (drive_v3_ack && length == CLUSTER_KO_SHARED_V3_BYTES) {
		Assert(dest == 1 && type == PGRAC_IC_MSG_KO_FLUSH);
		UT_ASSERT(cluster_ko_shared_decode_v3(bytes, length, &sent_v3_request));
		send_calls++;
		barrier_requests++;
		if (v3_send_throw) {
			v3_send_throw = false;
			pg_re_throw();
		}
		return sent_v3_request.base.batch_id == v3_refuse_batch ? CLUSTER_IC_SEND_NOT_ADMITTED
																: v3_send_result;
	}
	if (length == CLUSTER_KO_SHARED_V3_BYTES && type == PGRAC_IC_MSG_KO_FLUSH_ACK) {
		UT_ASSERT(cluster_ko_shared_decode_v3(bytes, length, &sent_v3_ack));
		UT_ASSERT_EQ(dest, sent_v3_ack.base.origin_node);
		send_calls++;
		if (v3_ack_send_hook != NULL)
			v3_ack_send_hook();
		if (v3_send_throw) {
			v3_send_throw = false;
			pg_re_throw();
		}
		if (v3_send_result == CLUSTER_IC_SEND_DONE
			|| v3_send_result == CLUSTER_IC_SEND_WOULD_BLOCK) {
			if (sent_v3_ack.base.status == CLUSTER_KO_SHARED_FAILED)
				failed_reply_count++;
			else
				ack_count++;
		}
		return v3_send_result;
	}
	Assert(dest == 1 && length == CLUSTER_KO_SHARED_V2_BYTES);
	if (!cluster_ko_shared_decode_v2(bytes, length, &m))
		abort();
	send_calls++;
	if (type == PGRAC_IC_MSG_KO_FLUSH) {
		last_shared_request = m;
		barrier_requests++;
	} else {
		Assert(type == PGRAC_IC_MSG_KO_FLUSH_ACK && m.verb == CLUSTER_KO_SHARED_ACK);
		Assert(flush_count == drop_count && drop_count == ack_count + 1);
		last_shared_ack = m;
		last_ack.batch_id = m.batch_id;
		last_ack.epoch = m.epoch;
		last_ack.status = KO_FLUSH_ACK_DONE;
		ack_count++;
	}
	return CLUSTER_IC_SEND_DONE;
}

bool
RecoveryInProgress(void)
{
	return fixture_recovering;
}
TimestampTz
GetCurrentTimestamp(void)
{
	return holder_probe_clock;
}
void
ResetLatch(Latch *latch)
{
	Assert(barrier_active || (drive_v3_ack && MyBackendType == B_BACKEND));
}
int
WaitLatch(Latch *latch, int events, long timeout, uint32 wait_event)
{
	if (native_window_wait_hook != NULL) {
		UT_ASSERT(InterruptHoldoffCount != 0);
		UT_ASSERT_EQ(timeout, barrier_active ? cluster_sinval_ack_timeout_ms : 100);
		UT_ASSERT_EQ(wait_event, WAIT_EVENT_CLUSTER_OBJECT_FLUSH_WAIT);
		if ((barrier_active ? ++barrier_waits : ++origin_waits)
			> (barrier_active ? 8 : native_window_origin_wait_limit))
			abort();
		native_window_wait_hook();
		return WL_TIMEOUT;
	}
	if (!barrier_active && drive_v3_ack && MyBackendType == B_BACKEND) {
		UT_ASSERT_EQ(wait_event, WAIT_EVENT_CLUSTER_OBJECT_FLUSH_WAIT);
		UT_ASSERT_EQ(timeout, 100);
		if (++origin_waits > 32)
			abort();
		if (origin_wait_hook != NULL)
			origin_wait_hook();
		return WL_TIMEOUT;
	}
	Assert(barrier_active && timeout > 0);
	barrier_waits++;
	if (cancel_wait)
		pg_re_throw();
	if (failure_records != 0)
		return WL_LATCH_SET;
	if (barrier_clock_wait) {
		bool owned = false;
		UT_ASSERT_EQ(wait_event, WAIT_EVENT_CLUSTER_OBJECT_FLUSH_WAIT);
		UT_ASSERT_EQ(timeout, cluster_sinval_ack_timeout_ms);
		UT_ASSERT_EQ(record_count, 0);
		UT_ASSERT_EQ(drop_count, 0);
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
			if (storage.contexts[i].used && storage.contexts[i].request.batch_id == active_batch) {
				owned = true;
				UT_ASSERT(!storage.contexts[i].complete);
			}
		UT_ASSERT(owned);
		/* An unintended loop fails deterministically instead of hanging the
		 * test. The scheduled results below need at most four timed waits. */
		if (barrier_waits > 8)
			abort();
		holder_probe_clock += (int64)timeout * USECS_PER_MSEC;
		if (barrier_waits == barrier_interrupt_at) {
			if (barrier_before_interrupt != NULL)
				barrier_before_interrupt();
			InterruptPending = true;
		}
		if (barrier_waits == barrier_identity_at) {
			if (barrier_boot_drift)
				formation.membership.last_admitted_incarnation[1]++;
			else
				current_epoch++;
		}
		return WL_TIMEOUT;
	}
	current_epoch++;
	barrier_complete = true;
	return WL_LATCH_SET;
}
int
geterrcode(void)
{
	return reported_sqlstate;
}
const char *
geterrmsg(void)
{
	return reported_message;
}
/* Standalone database-encoding boundary: fixture messages use UTF-8 and
 * the real common encoding character widths. Production uses mbutils.c. */
int
pg_mbcliplen(const char *message, int len, int limit)
{
	int bytes = 0;

	while (bytes < len && message[bytes] != '\0') {
		int width = pg_encoding_mblen(PG_UTF8, message + bytes);

		if (bytes + width > Min(len, limit))
			break;
		bytes += width;
	}
	return bytes;
}
static pg_attribute_unused() void
native_fixture_error(void)
{
	memset(reported_message, 'x', sizeof(reported_message) - 1);
	memcpy(reported_message, "fixture native ERROR\nsummary ", 28);
	if (native_fixture_error_multibyte_offset != 0)
		memcpy(reported_message + native_fixture_error_multibyte_offset, "\xe4\xb8\xad", 3);
	reported_message[sizeof(reported_message) - 1] = '\0';
	reported_sqlstate = ERRCODE_INTERNAL_ERROR;
	pg_re_throw();
}
void
FlushErrorState(void)
{
	native_window_errors_flushed++;
	strlcpy(reported_message, "fixture error state flushed", sizeof(reported_message));
}
void
pg_re_throw(void)
{
	Assert(PG_exception_stack != NULL);
	siglongjmp(*PG_exception_stack, 1);
}
int
errhint(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	vsnprintf(reported_hint, sizeof(reported_hint), format, args);
	va_end(args);
	return 0;
}
int
errdetail(const char *format, ...)
{
	if (cluster_trace_normal_stop) {
		va_list args;

		va_start(args, format);
		vsnprintf(stop_owner_trace_detail, sizeof(stop_owner_trace_detail), format, args);
		va_end(args);
	}
	return 0;
}
bool
errstart(int level, const char *domain)
{
	fixture_error_level = level;
	return level >= ERROR || level == LOG;
}
bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}
int
errmsg(const char *format, ...)
{
	va_list args;

	Assert(expecting_error || fixture_error_level == LOG);
	va_start(args, format);
	vsnprintf(reported_message, sizeof(reported_message), format, args);
	va_end(args);
	return 0;
}
int
errmsg_internal(const char *format, ...)
{
	va_list args;

	Assert(expecting_error || fixture_error_level == LOG);
	va_start(args, format);
	vsnprintf(reported_message, sizeof(reported_message), format, args);
	va_end(args);
	return 0;
}
int
errcode(int sqlstate)
{
	reported_sqlstate = sqlstate;
	return 0;
}
void
errfinish(const char *file, int line, const char *function)
{
	if (fixture_error_level == LOG) {
		fixture_log_events++;
		if (strcmp(reported_message, "KO peer stage timing") == 0) {
			const char *stages[] = { "stage=physical-flush ", "stage=physical-sync ",
				"stage=physical-verify ", "stage=committed-buffer ",
				"stage=local-grd ", "stage=local-writeback " };

			UT_ASSERT(SpinLockFree(&storage.shared_lock));
			peer_stage_trace_events++;
			for (unsigned i = 0; i < lengthof(stages); i++)
				if (strstr(stop_owner_trace_detail, stages[i]) != NULL)
					peer_stage_trace_mask |= 1u << i;
			UT_ASSERT(strstr(stop_owner_trace_detail, "locator=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "serial=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "batch=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "origin_boot=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "cursor=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "result=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "revision=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "formation=") != NULL);
			UT_ASSERT(strstr(stop_owner_trace_detail, "elapsed_us=") != NULL);
		}
		if (strstr(reported_message, "native committed producer failure") != NULL) {
			native_failure_log_events++;
			strlcpy(last_native_failure_log, reported_message, sizeof(last_native_failure_log));
		}
		return;
	}
	if (expecting_error)
		pg_re_throw();
	fprintf(stderr, "unexpected error %s:%d %s\n", file, line, function);
	abort();
}
ClusterExtendEngage
cluster_extend_liveness_engage(bool wait_for_lms)
{
	Assert(!wait_for_lms);
	liveness_calls++;
	return CLUSTER_EXTEND_ENGAGE_NATIVE;
}
ClusterLockAcquireResult
cluster_lock_acquire_seven_step(const ClusterLockAcquireRequest *req)
{
	lock_calls++;
	return CLUSTER_LOCK_ACQUIRE_OK_NATIVE;
}
ClusterLockAcquireResult
cluster_lock_acquire_s5_promote(const ClusterLockAcquireRequest *req)
{
	abort();
}
ClusterLockAcquireResult
cluster_lock_acquire_s6_release(const ClusterLockAcquireRequest *req)
{
	abort();
}
uint32
cluster_sinval_compute_alive_peer_mask(void)
{
	abort();
}
uint64
cluster_sinval_ack_wait_alloc_batch_id(void)
{
	return multiple_barriers ? ++allocated_batch : 912;
}
bool
cluster_sinval_ack_wait_begin(uint64 batch, uint32 mask, TimestampTz deadline)
{
	Assert((multiple_barriers ? batch == allocated_batch : batch == 912) && mask == (1u << 1)
		   && !barrier_active);
	active_batch = batch;
	barrier_record_base = record_count;
	barrier_active = true;
	barrier_registered_deadline = deadline;
	return true;
}
bool
cluster_sinval_ack_wait_is_complete(uint64 batch)
{
	Assert(barrier_active && batch == active_batch);
	if (drive_v3_ack) {
		ClusterICEnvelope env = { 0 };
		uint8 wire[CLUSTER_KO_SHARED_V3_BYTES];
		ClusterKoSharedMessageV3 ack;
		shared_send_tick();
		if (barrier_clock_wait && barrier_waits < barrier_reply_after)
			return false;
		ack = sent_v3_request;
		ack.base.verb = CLUSTER_KO_SHARED_ACK;
		ack.base.status = drive_v3_failure ? CLUSTER_KO_SHARED_FAILED : CLUSTER_KO_SHARED_DONE;
		if (barrier_clock_wait && barrier_waits == barrier_stale_at)
			ack.base.batch_id++;
		UT_ASSERT(cluster_ko_shared_encode_v3(&ack, wire, sizeof(wire)));
		env.source_node_id = 1;
		env.payload_length = sizeof(wire);
		cluster_ko_flush_ack_handler(&env, wire);
		barrier_complete = record_count == barrier_record_base + 1;
	}
	if (drive_shared_ack) {
		ClusterICEnvelope env = { 0 };
		uint8 bytes[CLUSTER_KO_SHARED_V2_BYTES];
		ClusterKoSharedMessageV2 ack;
		shared_send_tick();
		ack = last_shared_request;
		ack.verb = CLUSTER_KO_SHARED_ACK;
		ack.status = CLUSTER_KO_SHARED_DONE;
		if (!cluster_ko_shared_encode_v2(&ack, bytes, sizeof(bytes)))
			abort();
		env.source_node_id = 1;
		env.payload_length = sizeof(bytes);
		cluster_ko_flush_ack_handler(&env, bytes);
		barrier_complete = record_count == barrier_record_base + 1;
	}
	if (epoch_change_complete)
		current_epoch++;
	return barrier_complete;
}
void
cluster_sinval_ack_wait_remove(uint64 batch)
{
	/* The native hash lookup is a no-op for this explicitly absent waiter.
	 * Keep the original active-waiter assertion for every other fixture. */
	if (!barrier_active && fixture_absent_ack_batch != 0 && batch == fixture_absent_ack_batch) {
		fixture_absent_ack_removes++;
		return;
	}
	Assert(barrier_active && batch == active_batch);
	barrier_removes++;
	barrier_active = false;
}
void
cluster_sinval_ack_wait_record(uint64 batch, int32 acker)
{
	Assert(acker == 1 - cluster_node_id);
	recorded_batch = batch;
	record_count++;
}

void
cluster_sinval_ack_wait_record_failure(uint64 batch, int32 peer)
{
	failure_records++;
	failed_batch = batch;
	failed_peer = peer;
}

bool
cluster_sinval_ack_wait_read_failure(uint64 batch, int32 *peer)
{
	if (failure_records == 0 || batch != failed_batch)
		return false;
	if (peer != NULL)
		*peer = failed_peer;
	return true;
}

bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	return true;
}
void
LWLockRelease(LWLock *lock)
{}
void
LWLockInitialize(LWLock *lock, int tranche)
{
	abort();
}
void
cluster_shmem_register_region(const ClusterShmemRegion *region)
{
#ifdef Z_REAL_WB_PROOF
	UT_ASSERT(strcmp(region->name, "pgrac PI writeback") == 0);
	region->init_fn();
#else
	abort();
#endif
}

static bool ko_stop_requested;
static bool ko_continue_allowed = true;
#ifndef Z_REAL_STOP_GATE
bool
cluster_normal_stop_requested(void)
{
	return ko_stop_requested;
}
bool
cluster_normal_stop_continuation_allowed(void)
{
	return !ko_stop_requested || ko_continue_allowed;
}
#endif

bool
cluster_normal_stop_service_new_work(bool modifies_data)
{
	if (modifies_data)
		gate_calls++;
	return gate_admit;
}

int
s_lock(volatile slock_t *lock, const char *file, int line, const char *func)
{
	fprintf(stderr, "unexpected recursive spinlock at %s:%d %s\n", file, line, func);
	abort();
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d %s\n", file, line, condition);
	abort();
}
void *
ShmemInitStruct(const char *name, Size size, bool *found)
{
#ifdef Z_REAL_WB_PROOF
	static void *wb_memory;
	if (strcmp(name, "pgrac PI writeback") == 0) {
		free(wb_memory);
		wb_memory = calloc(1, size);
		UT_ASSERT(wb_memory != NULL);
		*found = false;
		return wb_memory;
	}
#endif
	Assert(size == cluster_ko_shmem_size());
	*found = false;
	return &storage;
}
const ClusterNodeInfo *
cluster_conf_lookup_node(int32 node)
{
	return node >= 0 && node <= 1 && node != cluster_node_id ? &peer : NULL;
}
uint64
cluster_epoch_get_current(void)
{
	return current_epoch;
}
void
cluster_sinval_set_proc_latch(void)
{
	holder_si_wakes++;
	wake_count++;
}
void
cluster_lmon_wakeup(void)
{
	wake_count++;
	if (lmon_wakeup_hook != NULL)
		lmon_wakeup_hook();
}
void
cluster_injection_run(const char *name)
{
	abort();
}
bool
cluster_injection_should_skip(const char *name)
{
	return false;
}
bool
cluster_ctrc_relation_removal_ready_shared(uint32 spc, uint32 db, uint32 rel)
{
	if (!allow_space_locator_mismatch)
		Assert(spc == 1663 && rel == (multiple_barriers ? space_identity.key.locator.relNumber : 99));
	return removal_ready;
}
SMgrRelation
smgropen(RelFileLocator locator, BackendId backend)
{
	if (!allow_space_locator_mismatch)
		Assert(locator.spcOid == 1663
			   && locator.relNumber == (multiple_barriers ? space_identity.key.locator.relNumber : 99)
			   && backend == InvalidBackendId);
	return &relation;
}
void
FlushRelationsAllBuffers(SMgrRelation *smgrs, int nrels)
{
	const char *reason;
	uint32 slot;
	Assert(nrels == 1 && *smgrs == &relation);
	flushing = true;
	/* The last item has already left the ring. Its actual actor must stay
	 * active across this call; the read-only ring poll cannot sign that. */
	if (pg_atomic_read_u32(&storage.inbound_head) == pg_atomic_read_u32(&storage.inbound_tail))
		UT_ASSERT_EQ(cluster_ko_normal_stop_poll(&slot, &reason), CLUSTER_NORMAL_STOP_READY);
	flush_count++;
	flushing = false;
	if (v3_route_drift_flush)
		v3_route_generation++;
	if (epoch_change_flush)
		current_epoch++;
	if (boot_change_phase == 1)
		formation.membership.last_admitted_incarnation[1]++;
}
static ClusterBufferDrainResult buffer_drain_result;
static unsigned buffer_drain_calls;
static bool buffer_drain_drop_only;
static uint32 buffer_drain_input;

ClusterBufferDrainResult
cluster_bufmgr_drain_relation_v3(SMgrRelation smgr, bool flush, uint32 *budget, uint32 *cursor)
{
	UT_ASSERT(smgr == &relation && *budget > 0 && *budget <= 128);
	if (drive_v3_ack && MyBackendType == B_BACKEND) {
		origin_drain_calls++;
		if (flush)
			origin_flush_calls++;
		else {
			origin_invalidate_calls++;
			UT_ASSERT_EQ(origin_synced_forks, existing_forks);
		}
		if (origin_drain_hook != NULL)
			return origin_drain_hook(flush, budget, cursor);
		return CLUSTER_BUFFER_DRAIN_EMPTY;
	}
	buffer_drain_calls++;
	buffer_drain_input = *cursor;
	if (buffer_drain_result != CLUSTER_BUFFER_DRAIN_EMPTY && (!buffer_drain_drop_only || !flush)) {
		if (buffer_drain_result == CLUSTER_BUFFER_DRAIN_MORE) {
			*cursor += *budget;
			*budget = 0;
		}
		return buffer_drain_result;
	}
	/* Native buffer iteration is tested separately. These are the existing
	 * physical I/O boundaries; neither callback is itself a READY proof. */
	if (flush)
		FlushRelationsAllBuffers(&smgr, 1);
	else
		DropRelationsAllBuffers(&smgr, 1);
	return CLUSTER_BUFFER_DRAIN_EMPTY;
}

/* Explicit bufmgr boundary: production descriptor retirement has its own tests. */
static unsigned committed_discard_calls;
static uint32 committed_discard_input;
static ClusterBufferDrainResult committed_discard_result = CLUSTER_BUFFER_DRAIN_EMPTY;
static void (*committed_discard_hook)(void);
ClusterBufferDrainResult cluster_bufmgr_discard_relation_v4(RelFileLocator locator,
														  uint32 *budget, uint32 *cursor);
ClusterBufferDrainResult
cluster_bufmgr_discard_relation_v4(RelFileLocator locator, uint32 *budget, uint32 *cursor)
{
	UT_ASSERT(SpinLockFree(&storage.shared_lock));
	UT_ASSERT(cluster_ko_local_drop_discard_current_v4(locator));
	UT_ASSERT(*budget > 0 && *budget <= 128);
	committed_discard_calls++;
	committed_discard_input = *cursor;
	if (committed_discard_hook != NULL)
		committed_discard_hook();
	if (committed_discard_result == CLUSTER_BUFFER_DRAIN_MORE) {
		*cursor += *budget;
		*budget = 0;
	}
	return committed_discard_result;
}

void
DropRelationsAllBuffers(SMgrRelation *smgrs, int nrels)
{
	Assert(!flushing
		   && (ko_peer_attempt_active ? flush_count >= drop_count + 1
									  : flush_count == drop_count + 1));
	if (cluster_shared_config && shared_relation)
		UT_ASSERT_EQ(synced_forks, existing_forks);
	drop_count++;
	if (epoch_change_drop)
		current_epoch++;
	if (boot_change_phase == 3)
		formation.membership.last_admitted_incarnation[1]++;
}
int
cluster_smgr_which_for(RelFileLocator locator, BackendId backend)
{
	if (!allow_space_locator_mismatch)
		Assert(locator.spcOid == 1663
			   && locator.relNumber == (multiple_barriers ? space_identity.key.locator.relNumber : 99)
			   && backend == InvalidBackendId);
	return shared_relation ? 1 : 0;
}
bool
smgrexists(SMgrRelation smgr, ForkNumber fork)
{
	Assert(smgr == &relation && fork >= MAIN_FORKNUM && fork <= MAX_FORKNUM);
	return (existing_forks & (1u << fork)) != 0;
}
void
smgrimmedsync(SMgrRelation smgr, ForkNumber fork)
{
	if (drive_v3_ack && MyBackendType == B_BACKEND) {
		UT_ASSERT(smgr == &relation);
		UT_ASSERT(origin_flush_calls > 0);
		origin_sync_calls++;
		origin_synced_forks |= 1u << fork;
		if (origin_sync_hook != NULL)
			origin_sync_hook(fork);
		return;
	}
	Assert(smgr == &relation && !flushing
		   && (ko_peer_attempt_active ? flush_count >= drop_count + 1
									  : flush_count == drop_count + 1));
	Assert((existing_forks & (1u << fork)) != 0);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT(flush_count >= drop_count + 1);
	sync_count++;
	if (fork == sync_fail_fork)
		pg_re_throw();
	synced_forks |= 1u << fork;
	if (sync_count == v3_fence_drift_sync) {
		/* Another identity must never inherit this accepted physical attempt. */
		ClusterKoPeerFenceV3 *entry = &storage.peer_fences[0];
		entry->request.space_mutation_token++;
		UT_ASSERT(cluster_ko_shared_encode_v3(&entry->request, entry->encoded,
											 sizeof(entry->encoded)));
	}
	if (fork == epoch_change_sync_fork)
		current_epoch++;
	if (boot_change_phase == 2)
		formation.membership.last_admitted_incarnation[1]++;
}
bool
cluster_grd_outbound_enqueue_backend_msg(uint8 type, uint32 dest, const void *payload, uint16 len)
{
	if (type == PGRAC_IC_MSG_KO_FLUSH) {
		Assert(barrier_active && len == sizeof(last_request));
		UT_ASSERT_EQ(dest, 1);
		memcpy(&last_request, payload, len);
		barrier_requests++;
		return true;
	}
	Assert(type == PGRAC_IC_MSG_KO_FLUSH_ACK && dest == 1 && len == sizeof(last_ack));
	Assert(flush_count == drop_count && drop_count == ack_count + 1);
	/* Even if the file later regrows beyond block 4, the pre-RESET range
	 * cannot be consumed after this peer has acknowledged the barrier. */
	UT_ASSERT_EQ(cluster_hw_lease_next_block((RelFileLocator){ 1663, 0, 99 }, MAIN_FORKNUM),
				 InvalidBlockNumber);
	memcpy(&last_ack, payload, len);
	ack_count++;
	return true;
}
static ClusterNormalStopPollResult
poll_queue(void)
{
	uint32 slot;
	const char *reason;
	return cluster_ko_normal_stop_poll(&slot, &reason);
}
static void
reset_test(void)
{
	Assert(completion_allocations == 0);
	Assert(native_allocated == 0);
	Assert(!ko_peer_attempt_active);
	drive_v3_failure = false;
	object_wire_missing_capabilities = 0;
	object_wire_send_hook = NULL;
	committed_discard_calls = committed_discard_input = 0;
	committed_discard_result = CLUSTER_BUFFER_DRAIN_EMPTY;
	committed_discard_hook = NULL;
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_EMPTY;
	buffer_drain_calls = buffer_drain_input = 0;
	buffer_drain_drop_only = false;
	fixture_recovering = false;
	failed_reply_count = 0;
	native_allocate_calls = 0;
	native_free_calls = 0;
	marker_native_allocation = InvalidDsaPointer;
	native_alloc_fail = false;
	native_commit_active = false;
	native_window_wait_hook = NULL;
	native_window_space = NULL;
	native_window_space_owner = NULL;
	native_window_space_checks = native_window_space_releases = 0;
	native_window_space_finishes = 0;
	native_window_space_finish_hook = NULL;
	native_window_errors_flushed = 0;
	fixture_absent_ack_batch = 0;
	fixture_absent_ack_removes = 0;
	native_capability_hook = NULL;
	origin_drain_calls = origin_flush_calls = origin_invalidate_calls = 0;
	origin_sync_calls = origin_waits = origin_synced_forks = 0;
	origin_drain_hook = NULL;
	origin_sync_hook = NULL;
	origin_wait_hook = NULL;
	ko_drop_poll_boundary = NULL;
	ko_extension_page_boundary = NULL;
	ko_extension_flush_boundary = NULL;
	ko_extension_sync_boundary = NULL;
	memset(&ko_extend_executor, 0, sizeof(ko_extend_executor));
	memset(&ko_extend_recovery, 0, sizeof(ko_extend_recovery));
	ko_extend_recovery_scan = 0;
	fixture_log_events = 0;
	peer_stage_trace_events = peer_stage_trace_mask = 0;
	cluster_trace_normal_stop = false;
	native_failure_log_events = 0;
	native_fixture_error_multibyte_offset = 0;
	last_native_failure_log[0] = '\0';
	ko_drop_scan = 0;
	ko_native_report_serial = 0;
	memset(ko_drop_report_serial, 0, sizeof(ko_drop_report_serial));
	ko_native_area = NULL;
	cluster_enabled = true;
	cluster_node_id = 0;
	MyBackendType = B_BACKEND;
	MyBackendId = 1;
	real_space_reader = space_current_refused = space_locked = space_pinned = false;
	allow_space_locator_mismatch = false;
	ordinary_space_locks = maintenance_space_locks = space_current_refuse_at = 0;
	CurrentResourceOwner = (ResourceOwner)1;
	CurTransactionResourceOwner = (ResourceOwner)1;
	TopTransactionContext = (MemoryContext)1;
	memset(&storage, 0, sizeof(storage));
	relation_scan_result = CLUSTER_PCM_PI_RELATION_PENDING;
	relation_scan_calls = relation_scan_advance = 0;
	relation_scan_epoch_drift = relation_scan_slot_drift = relation_scan_freeze_drift = false;
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
	local_scan_rel_number = 99;
	local_writeback_closed = true;
	local_writeback_revision = 1;
	local_relation_scan_calls = local_relation_scan_advance = 0;
	local_discard_calls = 0;
	local_pi_only_pending = false;
	local_relation_scan_input = local_relation_scan_drift = 0;
	local_relation_scan_hook = NULL;
	native_window_origin_wait_limit = 8;
	relation_gate_sample_hook = NULL;
	local_writeback_sample_hook = NULL;
	relation_gate_freeze = 3;
	relation_gate_formation = 0;
	relation_gate_ok = true;
	IsUnderPostmaster = false;
	cluster_ko_shmem_init();
	IsUnderPostmaster = true;
	MyAuxProcType = SinvalBcastProcess;
	flush_count = drop_count = ack_count = wake_count = 0;
	removal_ready = true;
	gate_admit = true;
	gate_calls = 0;
	liveness_calls = 0;
	cluster_shared_config = false;
	capture_ok = cap_ok = space_ok = true;
	cap_missing_peer = cap_zero_peer = cap_change_cut_peer = -1;
	cut_writer_samples = cut_writer_change_at = 0;
	memset(cut_cap_samples, 0, sizeof(cut_cap_samples));
	cut_cap_change_peer = -1;
	v3_route_live = false;
	marker_capable = true;
	v3_local_ax = drive_v3_ack = marker_error = false;
	marker_registrations = 0;
	marker_batch = 0;
	v3_send_result = CLUSTER_IC_SEND_DONE;
	v3_refuse_batch = 0;
	v3_send_throw = false;
	release_poll_calls = 0;
	release_poll_error = false;
	release_poll_result = CLUSTER_GES_REDECLARE_PENDING;
	fixture_lock_group = 0;
	barrier_before_interrupt = NULL;
	v3_ack_send_hook = lmon_wakeup_hook = NULL;
	v3_route_master_node = -1;
	v3_route_generation = 0;
	v3_ingress_fault = 0;
	v3_route_drift_flush = false;
	v3_ingress_env = NULL;
	generation_race = cancel_wait = drive_shared_ack = false;
	expecting_error = false;
	reported_sqlstate = 0;
	reported_hint[0] = '\0';
	reported_message[0] = '\0';
	InterruptPending = false;
	space_reads = send_calls = lock_calls = boot_change_phase = 0;
	member_generation = 2;
	memset(&formation, 0, sizeof(formation));
	formation.local_epoch = 1;
	formation.startup_formation_generation = 4;
	formation.membership.membership_state[0] = CLUSTER_MEMBER_MEMBER;
	formation.membership.membership_state[1] = CLUSTER_MEMBER_MEMBER;
	formation.membership.last_admitted_incarnation[0] = 11;
	formation.membership.last_admitted_incarnation[1] = 22;
	memset(&writer, 0, sizeof(writer));
	writer.claim.identity.origin_node_id = 0;
	writer.claim.identity.origin_owner_incarnation = 11;
	writer.claim.identity.system_identifier = 1234;
	writer.claim.identity.storage_uuid[0] = 42;
	writer.claim.database_incarnation = 5;
	memset(&space_identity, 0, sizeof(space_identity));
	space_identity.key.system_identifier = 1234;
	space_identity.key.database_incarnation = 5;
	space_identity.key.storage_uuid[0] = 42;
	space_identity.key.locator = (RelFileLocator){ 1663, 0, 99 };
	space_identity.incarnation[0] = 99;
	space_identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
	memset(&last_shared_request, 0, sizeof(last_shared_request));
	memset(&last_shared_ack, 0, sizeof(last_shared_ack));
	shared_relation = true;
	current_epoch = 1;
	existing_forks = (1u << MAIN_FORKNUM) | (1u << VISIBILITYMAP_FORKNUM) | (1u << SPACE_FORKNUM);
	synced_forks = 0;
	sync_count = 0;
	sync_fail_fork = epoch_change_sync_fork = -1;
	v3_fence_drift_sync = -1;
	epoch_change_flush = epoch_change_drop = false;
	recorded_batch = 0;
	record_count = 0;
	barrier_active = false;
	barrier_complete = true;
	multiple_barriers = false;
	allocated_batch = 911;
	active_batch = 0;
	barrier_record_base = 0;
	epoch_change_complete = false;
	barrier_requests = barrier_waits = barrier_removes = 0;
	barrier_clock_wait = barrier_boot_drift = false;
	barrier_reply_after = barrier_stale_at = barrier_interrupt_at = barrier_identity_at = 0;
	barrier_registered_deadline = 0;
	barrier_interrupt_sqlstate = 0;
	failure_records = 0;
	failed_peer = -1;
	failed_batch = 0;
	memset(&last_ack, 0, sizeof(last_ack));
	memset(&last_request, 0, sizeof(last_request));
	memset(&leases, 0, sizeof(leases));
	ClusterHwLeaseCtl = &leases;
	for (int i = 0; i < CLUSTER_HW_LEASE_SLOTS; i++)
		leases.slots[i].fork = -1;
}

static void test_admission_wait_uses_event_wake_with_bounded_fallback(void) pg_attribute_unused();
UT_TEST(test_admission_wait_uses_event_wake_with_bounded_fallback)
{
	unsigned cleared = ko_trace_clears;
	sigjmp_buf stack;
	sigjmp_buf *saved_stack = PG_exception_stack;
	bool caught = false;
	reset_test();
	ko_cv_prepare_calls = ko_cv_sleep_calls = ko_cv_cancel_calls = 0;
	ko_cv_broadcast_calls = 0;
	ko_cv_last_timeout = 0;
	ko_cv_last_wait_event = 0;

	cluster_ko_peer_admission_wait(100L);
	UT_ASSERT_EQ(ko_cv_prepare_calls, 1);
	UT_ASSERT_EQ(ko_cv_sleep_calls, 1);
	UT_ASSERT_EQ(ko_cv_cancel_calls, 1);
	UT_ASSERT_EQ(ko_cv_last_timeout, 100L);
	UT_ASSERT_EQ(ko_cv_last_wait_event, WAIT_EVENT_PCM_BLOCK_CONVERT_WAIT);
	UT_ASSERT_EQ(ko_trace_clears, cleared + 1);
	ko_trace_sleep_error = true; PG_exception_stack = &stack;
	if (sigsetjmp(stack, 0) == 0) cluster_ko_peer_admission_wait(100L);
	else caught = true;
	PG_exception_stack = saved_stack; ko_trace_sleep_error = false;
	UT_ASSERT(caught); UT_ASSERT_EQ(ko_trace_clears, cleared + 2);

	ko_peer_admission_wake();
	UT_ASSERT_EQ(ko_cv_broadcast_calls, 1);
}

static void
enqueue_legacy_epoch(uint64 id, uint64 epoch)
{
	ClusterICEnvelope env = { 0 };
	KoFlushHeader request = { 0 };
	request.batch_id = id;
	request.epoch = epoch;
	request.source_node = 1;
	request.spc_oid = 1663;
	request.db_oid = 0; /* Shared relations have a valid zero database OID. */
	request.rel_number = 99;
	env.source_node_id = 1;
	env.payload_length = sizeof(request);
	cluster_ko_flush_request_handler(&env, &request);
}

static ClusterKoSharedMessageV2
shared_request(uint64 id, uint64 epoch)
{
	ClusterKoSharedMessageV2 m = { 0 };
	uint64 boots[CLUSTER_KO_SHARED_NODE_LIMIT], generation;
	if (!ko_shared_members(&m, boots, &generation))
		abort();
	m.verb = CLUSTER_KO_SHARED_REQUEST;
	m.batch_id = id;
	m.epoch = epoch;
	m.key = space_identity.key;
	memcpy(m.incarnation, space_identity.incarnation, 16);
	m.origin_node = 1;
	m.peer_node = 0;
	m.origin_boot = boots[1];
	m.peer_boot = boots[0];
	return m;
}

static ClusterKoSharedMessageV3
shared_v3_request(uint64 id)
{
	ClusterKoSharedMessageV3 m = { 0 };

	m.base = shared_request(id, current_epoch);
	m.base.key.locator.dbOid = 5;
	m.ax_resid.field1 = 5;
	m.ax_resid.field2 = 4242;
	m.ax_resid.type = LOCKTAG_RELATION;
	m.ax_resid.lockmethodid = DEFAULT_LOCKMETHOD;
	m.ax_holder.node_id = m.base.origin_node;
	m.ax_holder.procno = 77;
	m.ax_holder.cluster_epoch = m.base.epoch;
	m.ax_holder.request_id = UINT64CONST(0x7172737475767778);
	m.ax_request_id = m.ax_holder.request_id;
	m.ax_master_generation = v3_route_generation;
	m.ax_master_node = v3_route_master_node;
	m.ax_mode = AccessExclusiveLock;
	m.operation = CLUSTER_KO_SHARED_V3_OPERATION_DROP;
	m.full_fork_mask = CLUSTER_KO_SHARED_V3_FULL_FORK_MASK;
	m.space_mutation_token = 88;
	return m;
}

static void
enqueue_shared(const ClusterKoSharedMessageV2 *m)
{
	ClusterICEnvelope env = { 0 };
	uint8 bytes[CLUSTER_KO_SHARED_V2_BYTES];
	if (!cluster_ko_shared_encode_v2(m, bytes, sizeof(bytes)))
		abort();
	env.source_node_id = 1;
	env.payload_length = sizeof(bytes);
	cluster_ko_flush_request_handler(&env, bytes);
}

static void
enqueue_shared_v3(const ClusterKoSharedMessageV3 *m)
{
	ClusterICEnvelope env = { 0 };
	uint8 bytes[CLUSTER_KO_SHARED_V3_BYTES];
	BackendType saved_type = MyBackendType;
	AuxProcType saved_aux = MyAuxProcType;

	if (!cluster_ko_shared_encode_v3(m, bytes, sizeof(bytes)))
		abort();
	env.source_node_id = m->base.origin_node;
	env.payload_length = sizeof(bytes);
	env.epoch = m->base.epoch;
	v3_ingress = (ClusterICControlIngress){ .serial = 77,
											.epoch = m->base.epoch,
											.owner_pid = MyProcPid,
											.source_node = m->base.origin_node,
											.carrier = CLUSTER_IC_CONTROL_TCP };
	switch (v3_ingress_fault) {
	case 2:
		v3_ingress.serial = 0;
		break;
	case 3:
		v3_ingress.serial = UINT64_MAX;
		break;
	case 4:
		v3_ingress.epoch++;
		break;
	case 5:
		v3_ingress.owner_pid++;
		break;
	case 6:
		v3_ingress.source_node++;
		break;
	case 7:
		v3_ingress.carrier = CLUSTER_IC_CONTROL_UNKNOWN;
		break;
	}
	MyBackendType = v3_ingress_fault == 8 ? B_SINVAL_BCAST : B_LMON;
	MyAuxProcType = v3_ingress_fault == 8 ? SinvalBcastProcess : LmonProcess;
	v3_ingress_env = &env;
	cluster_ko_flush_request_handler(&env, bytes);
	v3_ingress_env = NULL;
	MyBackendType = saved_type;
	MyAuxProcType = saved_aux;
}
static void
enqueue_epoch(uint64 id, uint64 epoch)
{
	if (cluster_shared_config) {
		ClusterKoSharedMessageV2 m = shared_request(id, epoch);
		enqueue_shared(&m);
	} else
		enqueue_legacy_epoch(id, epoch);
}
static bool
fixture_peer_drain(void)
{
	BackendType saved_type = MyBackendType;
	BackendId saved_id = MyBackendId;
	volatile bool progress = false;
	MyBackendType = B_SINVAL_BCAST;
	MyBackendId = InvalidBackendId;
	PG_TRY();
	{
		progress = cluster_ko_drain_inbound_and_apply();
	}
	PG_FINALLY();
	{
		MyBackendType = saved_type;
		MyBackendId = saved_id;
	}
	PG_END_TRY();
	return progress;
}

static void
drain_and_send(void)
{
	fixture_peer_drain();
	if (cluster_shared_config)
		shared_send_tick();
}

static void
enqueue(uint64 id)
{
	enqueue_epoch(id, current_epoch);
}

UT_TEST(test_only_actual_consumer_can_observe)
{
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_INVALID);
	reset_test();
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	MyAuxProcType = LmonProcess;
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_INVALID);
	MyAuxProcType = SinvalBcastProcess;
	IsUnderPostmaster = false;
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_INVALID);
}
UT_TEST(test_real_admission_flush_drop_ack_order)
{
	reset_test();
	cluster_hw_lease_install((RelFileLocator){ 1663, 0, 99 }, MAIN_FORKNUM, 4, 4);
	enqueue(42);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(ack_count, 0);
	drain_and_send();
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(sync_count, 0); /* The original nonshared path is unchanged. */
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(last_ack.batch_id, 42);
	UT_ASSERT_EQ(last_ack.status, KO_FLUSH_ACK_DONE);
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(pg_atomic_read_u64(&leases.d_consumed), 0);
	UT_ASSERT_EQ(pg_atomic_read_u64(&leases.d_orphan_zero), 4);
}

UT_TEST(test_origin_barrier_discards_lease_even_without_remote_work)
{
	RelFileLocator locator = { 1663, 0, 99 };

	for (int shared = 0; shared <= 1; shared++) {
		reset_test();
		cluster_shared_config = shared;
		formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
		cluster_hw_lease_install(locator, MAIN_FORKNUM, 4, 4);
		cluster_ko_flush_and_wait_ack(locator, RELPERSISTENCE_PERMANENT);
		UT_ASSERT_EQ(cluster_hw_lease_next_block(locator, MAIN_FORKNUM), InvalidBlockNumber);
		UT_ASSERT_EQ(pg_atomic_read_u64(&leases.d_consumed), 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&leases.d_orphan_zero), 4);
		UT_ASSERT_EQ(liveness_calls, 0); /* Shared uses the full member cut, not liveness. */
		UT_ASSERT_EQ(lock_calls, shared);
		UT_ASSERT_EQ(cluster_ko_native_count(), shared);
		if (shared) {
			UT_ASSERT_EQ(completion_allocations, 1);
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
			UT_ASSERT_EQ(completion_allocations, 0);
		}
	}
}
UT_TEST(test_full_ring_wrap_and_retained_stale_bytes)
{
	reset_test();
	for (int i = 1; i <= 64; i++)
		enqueue(i);
	UT_ASSERT_EQ(cluster_ko_inbound_full_count(), 1);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	drain_and_send();
	UT_ASSERT_EQ(ack_count, 63);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	enqueue(65);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	drain_and_send();
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(last_ack.batch_id, 65);
}
UT_TEST(test_later_invalid_slot_overrides_pending)
{
	uint32 slot;
	const char *reason;
	reset_test();
	enqueue(1);
	enqueue(2);
	storage.inbound[1].source_node = CLUSTER_MAX_NODES;
	UT_ASSERT_EQ(cluster_ko_normal_stop_poll(&slot, &reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(slot, 1);
	storage.inbound[1].source_node = 1;
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	pg_atomic_write_u32(&storage.inbound_tail, CLUSTER_KO_INBOUND_CAPACITY);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_INVALID);
}
UT_TEST(test_refused_removal_never_forges_apply_ack)
{
	reset_test();
	removal_ready = false;
	enqueue(7);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	drain_and_send();
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(flush_count, 0);
	/* The original refusal consumes the local request, not its remote ACK
	 * wait. The separate actual SI wait-table poll covers that responsibility. */
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
}
UT_TEST(test_sealed_new_request_never_enqueues_or_acks)
{
	ClusterICEnvelope env = { 0 };
	KoFlushHeader request = { 0 };
	reset_test();
	gate_admit = false;
	cluster_ko_flush_request_handler(&env, &request);
	UT_ASSERT_EQ(gate_calls, 0); /* Original validation still first. */
	enqueue(80);
	UT_ASSERT_EQ(gate_calls, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), 0);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(ack_count, 0);
	reset_test();
	enqueue(81);
	UT_ASSERT_EQ(gate_calls, 1);
	drain_and_send();
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(last_ack.batch_id, 81);
}

UT_TEST(test_shared_existing_forks_synced_before_drop_and_ack)
{
	for (int all_forks = 0; all_forks <= 1; all_forks++) {
		reset_test();
		cluster_shared_config = true;
		if (all_forks)
			existing_forks = (1u << (MAX_FORKNUM + 1)) - 1;
		enqueue(91);
		drain_and_send();
		UT_ASSERT_EQ(synced_forks, existing_forks);
		UT_ASSERT_EQ(sync_count, all_forks ? MAX_FORKNUM + 1 : 3);
		UT_ASSERT_EQ(drop_count, 1);
		UT_ASSERT_EQ(ack_count, 1);
		UT_ASSERT_EQ(last_ack.epoch, 1);
	}
	reset_test();
	cluster_shared_config = true;
	shared_relation = false;
	enqueue(92);
	drain_and_send();
	UT_ASSERT_EQ(sync_count, 0);
	UT_ASSERT_EQ(ack_count, 1);
}
UT_TEST(test_shared_sync_failure_preserves_buffers_and_never_acks)
{
	for (int fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		volatile bool caught = false;
		reset_test();
		cluster_shared_config = true;
		existing_forks = (1u << (MAX_FORKNUM + 1)) - 1;
		sync_fail_fork = fork;
		enqueue(93);
		PG_TRY();
		{
			drain_and_send();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(flush_count, 1);
		UT_ASSERT_EQ(sync_count, fork + 1);
		UT_ASSERT_EQ(drop_count, 0);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT_EQ(cluster_ko_peer_apply_count(), 0);
		UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
		drain_and_send();
		UT_ASSERT_EQ(flush_count, 1); /* Original failed request is not retried. */
	}
}
UT_TEST(test_queued_old_epoch_refused_before_page_work)
{
	reset_test();
	enqueue(94);
	current_epoch++;
	drain_and_send();
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
}
UT_TEST(test_epoch_change_during_io_never_acks_new_epoch)
{
	for (int phase = 0; phase < 3; phase++) {
		reset_test();
		cluster_shared_config = true;
		epoch_change_flush = phase == 0;
		epoch_change_sync_fork = phase == 1 ? MAIN_FORKNUM : -1;
		epoch_change_drop = phase == 2;
		enqueue(95);
		drain_and_send();
		UT_ASSERT_EQ(current_epoch, 2);
		UT_ASSERT_EQ(flush_count, 1);
		UT_ASSERT_EQ(drop_count, phase == 2 ? 1 : 0);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	}
}
UT_TEST(test_request_requires_exact_epoch_including_legacy_initial)
{
	reset_test();
	current_epoch = 3;
	enqueue_epoch(96, 0);
	enqueue_epoch(96, 2);
	enqueue_epoch(96, 4);
	UT_ASSERT_EQ(gate_calls, 0);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_READY);
	enqueue_epoch(97, 3);
	drain_and_send();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(last_ack.batch_id, 97);
	UT_ASSERT_EQ(last_ack.epoch, 3);
	reset_test();
	current_epoch = 0;
	enqueue_epoch(98, 0);
	UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
	drain_and_send();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(last_ack.epoch, 0);
}
UT_TEST(test_ack_requires_exact_epoch_including_legacy_initial)
{
	ClusterICEnvelope env = { 0 };
	KoFlushAckHeader ack = { 0 };
	reset_test();
	current_epoch = 3;
	env.source_node_id = 1;
	env.payload_length = sizeof(ack);
	ack.batch_id = 99;
	ack.acker_node = 1;
	ack.status = KO_FLUSH_ACK_DONE;
	for (int epoch = 0; epoch <= 4; epoch++) {
		if (epoch == 3)
			continue;
		ack.epoch = epoch;
		cluster_ko_flush_ack_handler(&env, &ack);
	}
	UT_ASSERT_EQ(record_count, 0);
	ack.epoch = 3;
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT_EQ(recorded_batch, 99);
	UT_ASSERT_EQ(cluster_ko_ack_received_count(), 1);
	current_epoch = ack.epoch = 0;
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 2);
}

UT_TEST(test_legacy_initial_requires_apply_after_drop_and_current_ack)
{
	ClusterICEnvelope env = { 0 };
	KoFlushAckHeader ack;
	reset_test();
	current_epoch = 0;
	enqueue_epoch(100, 0);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(record_count, 0);
	drain_and_send();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(sync_count, 0);
	UT_ASSERT_EQ(ack_count, 1);
	ack = last_ack;
	cluster_node_id = 1; /* Deliver the peer's physical ACK to its original requester. */
	env.source_node_id = 0;
	env.payload_length = sizeof(ack);
	ack.status = KO_FLUSH_ACK_FAILED;
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 0);
	ack.status = KO_FLUSH_ACK_DONE;
	current_epoch = 1;
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 0);
	current_epoch = 0;
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT_EQ(recorded_batch, 100);
}

UT_TEST(test_legacy_initial_epoch_change_never_acks_or_completes)
{
	RelFileLocator locator = { 1663, 0, 99 };
	for (int phase = 0; phase < 3; phase++) {
		reset_test();
		current_epoch = 0;
		epoch_change_flush = phase == 1;
		epoch_change_drop = phase == 2;
		enqueue_epoch(101, 0);
		if (phase == 0)
			current_epoch++;
		drain_and_send();
		UT_ASSERT_EQ(flush_count, phase == 0 ? 0 : 1);
		UT_ASSERT_EQ(ack_count, 0);
	}
	for (int phase = 0; phase < 3; phase++) {
		reset_test();
		current_epoch = 0;
		barrier_complete = phase != 1;
		epoch_change_complete = phase == 2;
		UT_ASSERT_EQ(ko_run_barrier(locator, 1u << 1), phase == 0);
		UT_ASSERT_EQ(barrier_requests, 1);
		UT_ASSERT_EQ(last_request.epoch, 0);
		UT_ASSERT_EQ(barrier_removes, 1);
		UT_ASSERT(!barrier_active);
	}
}
UT_TEST(test_origin_completion_stays_in_request_epoch)
{
	RelFileLocator locator = { 1663, 0, 99 };
	for (int phase = 0; phase < 3; phase++) {
		reset_test();
		barrier_complete = phase != 1;
		epoch_change_complete = phase == 2;
		UT_ASSERT_EQ(ko_run_barrier(locator, 1u << 1), phase == 0);
		UT_ASSERT_EQ(barrier_requests, 1);
		UT_ASSERT_EQ(last_request.epoch, 1);
		UT_ASSERT_EQ(barrier_waits, phase == 1 ? 1 : 0);
		UT_ASSERT_EQ(barrier_removes, 1);
		UT_ASSERT(!barrier_active);
	}
}

UT_TEST(test_shared_legacy_request_and_ack_refuse_before_work)
{
	ClusterICEnvelope env = { 0 };
	KoFlushAckHeader ack = { 0 };
	reset_test();
	cluster_shared_config = true;
	enqueue_legacy_epoch(99, current_epoch);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), 0);
	drain_and_send();
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(ack_count, 0);
	ack.batch_id = 99;
	ack.epoch = current_epoch;
	ack.acker_node = 1;
	env.source_node_id = 1;
	env.payload_length = sizeof(ack);
	cluster_ko_flush_ack_handler(&env, &ack);
	UT_ASSERT_EQ(record_count, 0);
}

UT_TEST(test_shared_member_digest_is_canonical_and_covers_every_boot)
{
	const uint8 golden[32] = { 0x50, 0xb5, 0xdc, 0xc7, 0xd8, 0x37, 0xf4, 0xeb, 0x87, 0x2f, 0x6d,
							   0xda, 0xa1, 0xd0, 0x7a, 0xe1, 0x47, 0x00, 0xa8, 0x14, 0xc1, 0xcd,
							   0xb0, 0xce, 0x18, 0x83, 0x91, 0x27, 0x35, 0xe9, 0xbf, 0x87 };
	ClusterKoSharedMessageV2 before = { 0 }, after = { 0 };
	uint64 boots[CLUSTER_KO_SHARED_NODE_LIMIT], generation;
	reset_test();
	UT_ASSERT(ko_shared_members(&before, boots, &generation));
	UT_ASSERT_EQ(memcmp(before.member_digest, golden, sizeof(golden)), 0);
	UT_ASSERT_EQ(before.members[0], 3);
	UT_ASSERT_EQ(boots[0], 11);
	UT_ASSERT_EQ(boots[1], 22);
	UT_ASSERT_EQ(generation, 2);
	/* Observer metadata differs legitimately on the same accepted cut. */
	formation.applied.observer_role = CLUSTER_RECONFIG_OBSERVER_SURVIVOR;
	formation.applied.applied_at = 90;
	formation.applied.event_seq = 99;
	UT_ASSERT(ko_shared_members(&after, boots, &generation));
	UT_ASSERT_EQ(memcmp(before.member_digest, after.member_digest, 32), 0);
	formation.membership.last_admitted_incarnation[127] = 70;
	UT_ASSERT(ko_shared_members(&after, boots, &generation));
	UT_ASSERT_NE(memcmp(before.member_digest, after.member_digest, 32), 0);
}

UT_TEST(test_shared_ingress_rejects_changed_cut_before_any_page_io)
{
	for (int fault = 0; fault < 14; fault++) {
		ClusterKoSharedMessageV2 message;
		reset_test();
		cluster_shared_config = true;
		message = shared_request(123, current_epoch);
		switch (fault) {
		case 0:
			message.origin_boot++;
			break;
		case 1:
			message.peer_boot++;
			break;
		case 2:
			message.key.system_identifier++;
			break;
		case 3:
			message.key.database_incarnation++;
			break;
		case 4:
			message.key.storage_uuid[1]++;
			break;
		case 5:
			message.member_digest[0] ^= 1;
			break;
		case 6:
			cap_ok = false;
			break;
		case 7:
			capture_ok = false;
			break;
		case 8:
			generation_race = true;
			break;
		case 9:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 10:
			formation.pending_join_bitmap[1] = 1;
			break;
		case 11:
			formation.prebump_sync_active = 1;
			break;
		case 12:
			formation.membership.membership_state[1] = CLUSTER_MEMBER_DEAD;
			break;
		case 13:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		}
		enqueue_shared(&message);
		UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), 0);
		UT_ASSERT_EQ(gate_calls, 0);
		drain_and_send();
		UT_ASSERT_EQ(space_reads, 0);
		UT_ASSERT_EQ(flush_count, 0);
		UT_ASSERT_EQ(ack_count, 0);
	}
}

UT_TEST(test_shared_old_segment_and_queued_boot_change_never_flush)
{
	for (int fault = 0; fault < 3; fault++) {
		ClusterKoSharedMessageV2 message;
		reset_test();
		cluster_shared_config = true;
		message = shared_request(124, current_epoch);
		enqueue_shared(&message);
		UT_ASSERT_EQ(poll_queue(), CLUSTER_NORMAL_STOP_PENDING);
		if (fault == 0)
			space_identity.incarnation[0]++;
		else if (fault == 1)
			formation.membership.last_admitted_incarnation[1]++;
		else
			space_ok = false;
		drain_and_send();
		UT_ASSERT_EQ(flush_count, 0);
		UT_ASSERT_EQ(drop_count, 0);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT_EQ(space_reads, fault == 1 ? 0 : 1);
	}
}

UT_TEST(test_shared_same_epoch_boot_change_during_each_io_never_acks)
{
	for (int phase = 1; phase <= 3; phase++) {
		reset_test();
		cluster_shared_config = true;
		enqueue(125);
		boot_change_phase = phase;
		drain_and_send();
		UT_ASSERT_EQ(current_epoch, 1);
		UT_ASSERT_EQ(flush_count, 1);
		UT_ASSERT_EQ(drop_count, phase == 3 ? 1 : 0);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT_EQ(storage.send_count, 0);
	}
}

UT_TEST(test_shared_ack_send_revalidates_boot_and_normal_stop_owner)
{
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	enqueue(126);
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(space_reads, 2); /* No read recreates SPACE after invalidation. */
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	formation.membership.last_admitted_incarnation[0]++;
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_shared_origin_uses_real_ack_handler_and_original_wait_entry)
{
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	drive_shared_ack = true;
	UT_ASSERT(ko_run_shared_barrier(space_identity.key.locator));
	UT_ASSERT_EQ(barrier_requests, 1);
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT_EQ(last_shared_request.origin_boot, 11);
	UT_ASSERT_EQ(last_shared_request.peer_boot, 22);
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_shared_origin_missing_capability_has_no_barrier_or_send)
{
	reset_test();
	cluster_shared_config = true;
	cap_ok = false;
	UT_ASSERT(!ko_run_shared_barrier(space_identity.key.locator));
	UT_ASSERT_EQ(storage.send_count, 0);
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(barrier_removes, 0);
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT(!barrier_active);
}

UT_TEST(test_shared_cancel_releases_context_and_suppresses_unsent_request)
{
	volatile bool caught = false;
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	barrier_complete = false;
	cancel_wait = true;
	PG_TRY();
	{
		(void)ko_run_shared_barrier(space_identity.key.locator);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(storage.send_count, 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_shared_ack_needs_exact_registered_original_scope)
{
	for (int fault = 0; fault < 7; fault++) {
		ClusterKoSharedMessageV2 request, ack;
		ClusterICEnvelope env = { 0 };
		uint8 bytes[CLUSTER_KO_SHARED_V2_BYTES];
		reset_test();
		cluster_shared_config = true;
		request = shared_request(912, current_epoch);
		request.origin_node = 0;
		request.origin_boot = 11;
		request.peer_node = 1;
		request.peer_boot = 22;
		storage.contexts[0].used = true;
		storage.contexts[0].pid = MyProcPid;
		storage.contexts[0].request = request;
		storage.contexts[0].peer_boots[1] = 22;
		ack = request;
		ack.verb = CLUSTER_KO_SHARED_ACK;
		ack.status = CLUSTER_KO_SHARED_DONE;
		switch (fault) {
		case 0:
			ack.batch_id++;
			break;
		case 1:
			ack.incarnation[1]++;
			break;
		case 2:
			ack.key.locator.relNumber++;
			break;
		case 3:
			ack.peer_boot++;
			break;
		case 4:
			ack.status = CLUSTER_KO_SHARED_FAILED;
			break;
		case 5:
			storage.contexts[0].used = false;
			break;
		default:
			break;
		}
		UT_ASSERT(cluster_ko_shared_encode_v2(&ack, bytes, sizeof(bytes)));
		env.source_node_id = 1;
		env.payload_length = sizeof(bytes);
		cluster_ko_flush_ack_handler(&env, bytes);
		UT_ASSERT_EQ(record_count, fault == 6 ? 1 : 0);
	}
}

UT_TEST(test_shared_capacity_and_backend_exit_preserve_other_owners)
{
	ClusterKoSharedMessageV2 request;
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		storage.contexts[i].used = true;
		storage.contexts[i].pid = MyProcPid + 1;
	}
	UT_ASSERT(!ko_run_shared_barrier(space_identity.key.locator));
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(storage.send_count, 0);
	UT_ASSERT_EQ(barrier_removes, 0);
	request = shared_request(912, current_epoch);
	request.origin_node = 0;
	request.origin_boot = 11;
	request.peer_node = 1;
	request.peer_boot = 22;
	storage.contexts[0].pid = MyProcPid;
	storage.contexts[0].request = request;
	storage.contexts[0].peer_boots[1] = 22;
	UT_ASSERT(cluster_sinval_ack_wait_begin(912, 2, 100));
	UT_ASSERT(ko_shared_enqueue(&request));
	UT_ASSERT(exit_callback != NULL);
	exit_callback(0, (Datum)0);
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!storage.contexts[0].used);
	UT_ASSERT(storage.contexts[1].used);
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
}

UT_TEST(test_shared_completion_survives_original_wait_and_checks_scope)
{
	ClusterKoCompletionV2 *completion = NULL;
	ClusterKoSharedMessageV2 projection, unchanged;
	ClusterSpaceIdentityKey key;
	uint8 incarnation[16];
	const char *reason;
	reset_test();
	cluster_shared_config = drive_shared_ack = true;
	UT_ASSERT(cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										 &completion));
	UT_ASSERT_NOT_NULL(completion);
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(strcmp(reason, "KO_SHARED_COMPLETION_OWNED"), 0);
	key = space_identity.key;
	memcpy(incarnation, space_identity.incarnation, 16);
	UT_ASSERT(cluster_ko_shared_covers_v2(completion, &key, incarnation));
	UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &projection));
	UT_ASSERT_EQ(projection.batch_id, last_shared_request.batch_id);
	UT_ASSERT_EQ(projection.origin_boot, 11);
	UT_ASSERT_EQ(projection.peer_boot, 22);
	UT_ASSERT_EQ(projection.verb, CLUSTER_KO_SHARED_REQUEST);
	UT_ASSERT_EQ(projection.status, 0);
	/* A structural owner consumes the old identity after publication; the
	 * receipt does not mistake a newly published identity for its old scope. */
	space_identity.incarnation[0]++;
	UT_ASSERT(cluster_ko_shared_covers_v2(completion, &key, incarnation));
	UT_ASSERT(!cluster_ko_shared_covers_v2(completion, &key, space_identity.incarnation));
	key.locator.relNumber++;
	UT_ASSERT(!cluster_ko_shared_covers_v2(completion, &key, incarnation));
	memset(&projection, 0x93, sizeof(projection));
	unchanged = projection;
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 0, &projection));
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 2, &projection));
	UT_ASSERT_EQ(memcmp(&projection, &unchanged, sizeof(projection)), 0);
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT(completion == NULL);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(barrier_removes, 1); /* No second removal of the wait entry. */
}

UT_TEST(test_shared_completion_rejects_other_owner_and_every_changed_cut)
{
	for (int fault = 0; fault < 7; fault++) {
		ClusterKoCompletionV2 *completion = NULL;
		ClusterKoSharedMessageV2 projection, before;
		reset_test();
		cluster_shared_config = drive_shared_ack = true;
		UT_ASSERT(cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
											 &completion));
		memset(&projection, 0xa2, sizeof(projection));
		before = projection;
		switch (fault) {
		case 0:
			CurrentResourceOwner = (ResourceOwner)2;
			break;
		case 1:
			MyProcPid++;
			break;
		case 2:
			current_epoch++;
			break;
		case 3:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 4:
			writer.claim.database_incarnation++;
			break;
		case 5:
			generation_race = true;
			break;
		case 6:
			cap_ok = false;
			break;
		}
		UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &projection));
		UT_ASSERT_EQ(memcmp(&projection, &before, sizeof(before)), 0);
		if (fault < 2) {
			cluster_ko_shared_release_v2(&completion);
			UT_ASSERT_NOT_NULL(completion);
		}
		CurrentResourceOwner = (ResourceOwner)1;
		if (fault == 1)
			MyProcPid--;
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT(completion == NULL);
	}
}

UT_TEST(test_shared_completion_cleanup_is_owner_scoped_and_no_peer_is_not_an_ack)
{
	ClusterKoCompletionV2 *completion = NULL, *other = NULL;
	ClusterKoSharedMessageV2 projection;
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
	UT_ASSERT(cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										 &completion));
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(barrier_removes, 0);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT(
		cluster_ko_shared_covers_v2(completion, &space_identity.key, space_identity.incarnation));
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 0, &projection));
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &projection));
	CurrentResourceOwner = (ResourceOwner)2;
	UT_ASSERT(
		cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT, &other));
	UT_ASSERT(resource_callback != NULL);
	resource_callback(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
	UT_ASSERT(cluster_ko_shared_covers_v2(other, &space_identity.key, space_identity.incarnation));
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
	UT_ASSERT(!cluster_ko_shared_covers_v2(other, &space_identity.key, space_identity.incarnation));
	cluster_ko_shared_release_v2(&other);
	CurrentResourceOwner = (ResourceOwner)1;
	UT_ASSERT(
		cluster_ko_shared_covers_v2(completion, &space_identity.key, space_identity.incarnation));
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	exit_callback(0, (Datum)0);
	UT_ASSERT(
		!cluster_ko_shared_covers_v2(completion, &space_identity.key, space_identity.incarnation));
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(barrier_removes, 0);
}

UT_TEST(test_shared_completion_has_no_handle_after_cancel_or_unsupported_scope)
{
	ClusterKoCompletionV2 *completion = NULL;
	volatile bool caught = false;
	const char *reason;
	reset_test();
	UT_ASSERT(!cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										  &completion));
	cluster_shared_config = true;
	UT_ASSERT(
		!cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_TEMP, &completion));
	CurrentResourceOwner = NULL;
	UT_ASSERT(!cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										  &completion));
	CurrentResourceOwner = (ResourceOwner)1;
	UT_ASSERT_EQ(barrier_requests, 0);
	barrier_complete = false;
	cancel_wait = true;
	PG_TRY();
	{
		(void)cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										 &completion);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(completion == NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(barrier_removes, 1);
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
}

UT_TEST(test_shared_completion_raw_copy_and_slot_reuse_do_not_convey_ownership)
{
	ClusterKoCompletionV2 *completion = NULL;
	ClusterKoCompletionV2 copy;
	ClusterKoSharedMessageV2 projection;
	unsigned slot;
	reset_test();
	cluster_shared_config = drive_shared_ack = true;
	UT_ASSERT(cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
										 &completion));
	copy = *completion;
	UT_ASSERT(!cluster_ko_shared_covers_v2(&copy, &space_identity.key, space_identity.incarnation));
	UT_ASSERT(!cluster_ko_shared_read_v2(&copy, 1, &projection));
	slot = completion->slot;
	/* Reusing a bounded slot, even for the same batch/PID, cannot revive or
	 * release an earlier completion. This models a changed original owner. */
	storage.contexts[slot].serial++;
	UT_ASSERT(
		!cluster_ko_shared_covers_v2(completion, &space_identity.key, space_identity.incarnation));
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &projection));
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT(completion == NULL);
	UT_ASSERT(storage.contexts[slot].used);
	UT_ASSERT(storage.contexts[slot].complete);
	memset(&storage.contexts[slot], 0, sizeof(storage.contexts[slot]));
}

UT_TEST(test_shared_subcommit_transfers_original_completion_to_parent)
{
	for (unsigned commit = 0; commit < 2; commit++) {
		ClusterKoCompletionV2 *completion = NULL;
		ClusterKoSharedMessageV2 original, observed;
		int requests, removes;
		const char *reason;
		reset_test();
		cluster_shared_config = drive_shared_ack = true;
		CurrentResourceOwner = (ResourceOwner)3;
		UT_ASSERT(cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
											 &completion));
		UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &original));
		requests = barrier_requests;
		removes = barrier_removes;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
		UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &observed));
		CurrentResourceOwner = (ResourceOwner)2;
		UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &observed));
		UT_ASSERT(memcmp(&original, &observed, sizeof(original)) == 0);
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
		UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &observed));
		CurrentResourceOwner = (ResourceOwner)1;
		UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &observed));
		UT_ASSERT(memcmp(&original, &observed, sizeof(original)) == 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, commit, true, NULL);
		UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &observed));
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT(completion == NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT_EQ(barrier_requests, requests);
		UT_ASSERT_EQ(barrier_removes, removes);
	}
}

UT_TEST(test_shared_subabort_cancels_only_the_child_completion)
{
	ClusterKoCompletionV2 *parent = NULL, *child = NULL;
	const char *reason;
	reset_test();
	cluster_shared_config = true;
	/* This case isolates ResourceOwner cleanup; the preceding test exercises
	 * real remote ACK handling. No fabricated second ACK/batch is needed. */
	formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
	UT_ASSERT(
		cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT, &parent));
	CurrentResourceOwner = (ResourceOwner)2;
	UT_ASSERT(
		cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT, &child));
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
	UT_ASSERT(!cluster_ko_shared_covers_v2(child, &space_identity.key, space_identity.incarnation));
	cluster_ko_shared_release_v2(&child);
	CurrentResourceOwner = (ResourceOwner)1;
	UT_ASSERT(cluster_ko_shared_covers_v2(parent, &space_identity.key, space_identity.incarnation));
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	cluster_ko_shared_release_v2(&parent);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
}

/* A transaction keeps original proof handles, not completed transport slots.
 * DROP claims them at commit; TRUNCATE takes each immediately. Both use the
 * actual shared codec and ACK consumer for every distinct batch. */
UT_TEST(test_native_seventy_two_relations_do_not_hold_completed_transport_slots)
{
	for (unsigned truncate = 0; truncate < 2; truncate++) {
		ClusterKoCompletionV2 *handles[72] = { 0 };
		ClusterSpaceIdentityKey keys[72];
		volatile unsigned finished = 0;
		volatile bool caught = false;
		reset_test();
		cluster_shared_config = drive_shared_ack = multiple_barriers = true;
		expecting_error = true;
		PG_TRY();
		{
			for (unsigned i = 0; i < lengthof(handles); i++) {
				space_identity.key.locator.relNumber = 1000 + i;
				keys[i] = space_identity.key;
				cluster_ko_flush_and_wait_ack(keys[i].locator, RELPERSISTENCE_PERMANENT);
				if (truncate)
					UT_ASSERT(cluster_ko_shared_claim_v2(&keys[i], space_identity.incarnation,
														 &handles[i]));
				finished++;
			}
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(!caught);
		UT_ASSERT_EQ(finished, lengthof(handles));
		UT_ASSERT_EQ(record_count, finished);
		UT_ASSERT_EQ(barrier_removes, finished);
		for (unsigned i = 0; !caught && i < finished; i++) {
			ClusterKoSharedMessageV2 request;
			if (!truncate)
				UT_ASSERT(
					cluster_ko_shared_claim_v2(&keys[i], space_identity.incarnation, &handles[i]));
			UT_ASSERT(
				cluster_ko_shared_covers_v2(handles[i], &keys[i], space_identity.incarnation));
			UT_ASSERT(cluster_ko_shared_read_v2(handles[i], 1, &request));
			UT_ASSERT_EQ(request.batch_id, 912 + i);
		}
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
			UT_ASSERT(!storage.contexts[i].used);
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_shared_barrier_is_claimed_once_by_original_space_owner)
{
	ClusterKoCompletionV2 *completion = NULL, *second = NULL;
	ClusterKoSharedMessageV2 original, observed;
	const char *reason;
	int reads, requests, sends;
	reset_test();
	cluster_shared_config = drive_shared_ack = true;
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)3;
	cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	reads = space_reads;
	requests = barrier_requests;
	sends = send_calls;
	UT_ASSERT(
		cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &completion));
	UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &original));
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &second));
	UT_ASSERT(second == NULL);
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &completion));
	UT_ASSERT(completion != NULL);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
	UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &observed));
	UT_ASSERT(memcmp(&observed, &original, sizeof(observed)) == 0);
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &second));
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
	UT_ASSERT(
		cluster_ko_shared_covers_v2(completion, &space_identity.key, space_identity.incarnation));
	/* Backend drain, not the shared transport poll, owns this live transaction. */
	UT_ASSERT_EQ(completion_allocations, 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(!cluster_ko_shared_read_v2(completion, 1, &observed));
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(space_reads, reads);
	UT_ASSERT_EQ(barrier_requests, requests);
	UT_ASSERT_EQ(send_calls, sends);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_native_completion_claim_refuses_changed_identity_and_owner)
{
	for (int fault = 0; fault < 15; fault++) {
		ClusterKoCompletionV2 *completion = NULL;
		ClusterSpaceIdentityKey key;
		uint8 incarnation[16];
		int reads, requests;
		reset_test();
		cluster_shared_config = drive_shared_ack = true;
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
		reads = space_reads;
		requests = barrier_requests;
		key = space_identity.key;
		memcpy(incarnation, space_identity.incarnation, sizeof(incarnation));
		switch (fault) {
		case 0:
			key.system_identifier++;
			break;
		case 1:
			key.database_incarnation++;
			break;
		case 2:
			key.storage_uuid[0]++;
			break;
		case 3:
			key.locator.dbOid++;
			break;
		case 4:
			key.locator.relNumber++;
			break;
		case 5:
			incarnation[0]++;
			break;
		case 6:
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 7:
			current_epoch++;
			break;
		case 8:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 9:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 10:
			capture_ok = false;
			break;
		case 11:
			generation_race = true;
			break;
		case 12:
			CritSectionCount++;
			break;
		case 13:
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
			break;
		case 14:
			formation.pending_join_bitmap[0] = 2;
			break;
		}
		UT_ASSERT(!cluster_ko_shared_claim_v2(&key, incarnation, &completion));
		UT_ASSERT(completion == NULL);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(barrier_requests, requests);
		CritSectionCount = 0;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_claim_cannot_borrow_direct_handle_and_full_capacity_refuses_before_send)
{
	ClusterKoCompletionV2 *direct = NULL, *claimed = NULL;
	volatile bool caught = false;
	reset_test();
	cluster_shared_config = drive_shared_ack = true;
	UT_ASSERT(
		cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT, &direct));
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &claimed));
	UT_ASSERT(claimed == NULL);
	cluster_ko_shared_release_v2(&direct);
	reset_test();
	cluster_shared_config = true;
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		storage.contexts[i].used = true;
		storage.contexts[i].pid = MyProcPid + 1;
	}
	expecting_error = true;
	PG_TRY();
	{
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_CLUSTER_OBJECT_FLUSH_UNAVAILABLE);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(send_calls + barrier_requests + flush_count, 0);
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &claimed));
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(storage.contexts[i].used && storage.contexts[i].pid == MyProcPid + 1);
}

UT_TEST(test_native_claim_rejects_ambiguous_repeated_barriers)
{
	ClusterKoCompletionV2 *claimed = NULL;
	int reads, requests;
	reset_test();
	cluster_shared_config = true;
	formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
	for (unsigned i = 0; i < 2; i++)
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	reads = space_reads;
	requests = barrier_requests;
	UT_ASSERT_EQ(completion_allocations, 2);
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &claimed));
	UT_ASSERT(claimed == NULL);
	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &claimed));
	UT_ASSERT_EQ(space_reads, reads);
	UT_ASSERT_EQ(barrier_requests, requests);
	UT_ASSERT_EQ(completion_allocations, 2);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_native_portal_barrier_survives_precommit_without_portal_release)
{
	for (unsigned immediate = 0; immediate < 2; immediate++) {
		ClusterKoCompletionV2 *completion = NULL;
		int reads, requests, sends;
		reset_test();
		cluster_shared_config = drive_shared_ack = true;
		/* PortalRun uses the portal child while the original transaction
		 * owner remains current for transaction resources. */
		CurrentResourceOwner = (ResourceOwner)2;
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
		reads = space_reads;
		requests = barrier_requests;
		sends = send_calls;
		if (immediate)
			UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation,
												 &completion));
		/* PreCommit_Portals -> PortalDrop(true) does NOT release a successful
		 * portal's resources before RecordTransactionCommit prepares SPACE. */
		CurrentResourceOwner = (ResourceOwner)1;
		if (!immediate)
			UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation,
												 &completion));
		UT_ASSERT(cluster_ko_shared_covers_v2(completion, &space_identity.key,
											  space_identity.incarnation));
		/* Original recursive transaction cleanup, child before parent. */
		CurrentResourceOwner = (ResourceOwner)2;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
		CurrentResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(barrier_requests, requests);
		UT_ASSERT_EQ(send_calls, sends);
	}
}

UT_TEST(test_native_portal_subtransaction_keeps_exact_transaction_scope)
{
	for (unsigned commit = 0; commit < 2; commit++) {
		ClusterKoCompletionV2 *parent = NULL, *child = NULL;
		reset_test();
		cluster_shared_config = true;
		formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
		CurTransactionResourceOwner = (ResourceOwner)2;
		CurrentResourceOwner = (ResourceOwner)3;
		UT_ASSERT(
			!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &child));
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
		UT_ASSERT(
			cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &child));
		/* Portal cleanup cannot retire the subtransaction's responsibility. */
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
		UT_ASSERT(
			cluster_ko_shared_covers_v2(child, &space_identity.key, space_identity.incarnation));
		CurrentResourceOwner = (ResourceOwner)2;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, commit, false, NULL);
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		UT_ASSERT_EQ(
			cluster_ko_shared_covers_v2(child, &space_identity.key, space_identity.incarnation),
			commit);
		UT_ASSERT(
			cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &parent));
		UT_ASSERT(
			cluster_ko_shared_covers_v2(parent, &space_identity.key, space_identity.incarnation));
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&child);
		cluster_ko_shared_release_v2(&parent);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_barrier_rejects_missing_or_unrelated_transaction_before_io)
{
	for (unsigned unrelated = 0; unrelated < 2; unrelated++) {
		volatile bool caught = false;
		reset_test();
		cluster_shared_config = drive_shared_ack = true;
		CurTransactionResourceOwner = unrelated ? (ResourceOwner)2 : NULL;
		expecting_error = true;
		PG_TRY();
		{
			cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_sqlstate, ERRCODE_CLUSTER_OBJECT_FLUSH_UNAVAILABLE);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(space_reads + barrier_requests + send_calls, 0);
		/* Also dispose of the old implementation's incorrectly accepted
		 * completion so every RED case can run and be classified. */
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	}
}

static ClusterKoCompletionV2 *
prepare_native_structure_owner(bool drop, ClusterPageWalBindingV1 *binding, uint8 *wal,
							   ResourceOwner owner, bool remote)
{
	ClusterKoCompletionV2 *completion = NULL;
	ClusterSpaceStructureChange change = { 0 };
	reset_test();
	CurrentResourceOwner = CurTransactionResourceOwner = owner;
	cluster_shared_config = drive_shared_ack = true;
	if (!remote) {
		formation.membership.membership_state[1] = CLUSTER_MEMBER_ABSENT;
		drive_shared_ack = false;
	}
	writer.claim.identity.origin_thread_id = 1;
	writer.claim.identity.thread_claim_created_at = 123;
	writer.claim.identity.root_lineage_seq = 1;
	writer.claim.identity.authority_uuid[0] = 17;
	writer.claim.max_config_generation = 1;
	writer.claim.claim_sha256[0] = 19;
	writer.timeline = 1;
	space_identity.key.locator.dbOid = 44;
	space_identity.sequence = 1;
	space_identity.operation = 10;
	cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	UT_ASSERT(
		cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &completion));
	change.identity.expected = space_identity;
	change.identity.result = space_identity;
	change.identity.result.sequence++;
	change.identity.result.operation = change.identity.result_token = 20;
	change.identity.before_token = 10;
	change.identity.action = drop ? CLUSTER_SPACE_WAL_TOMBSTONE : CLUSTER_SPACE_WAL_TRUNCATE;
	change.identity.nblocks = drop ? InvalidBlockNumber : 4;
	if (drop)
		change.identity.result.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	else
		change.identity.result.incarnation[0]++;
	change.reservation.action
		= drop ? CLUSTER_SPACE_RESERVATION_TOMBSTONE : CLUSTER_SPACE_RESERVATION_RESET;
	change.reservation.before.identity = space_identity;
	change.reservation.before.next_block = 8;
	change.reservation.before_token = 10;
	change.reservation.result.identity = change.identity.result;
	change.reservation.result.next_block = drop ? 8 : 4;
	change.reservation.first_block = drop ? 0 : 4;
	change.reservation.result_token = 20;
	UT_ASSERT(cluster_space_structure_wal_encode(&change, wal, CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
	memset(binding, 0, sizeof(*binding));
	binding->source = writer;
	binding->identity.system_identifier = space_identity.key.system_identifier;
	memcpy(binding->identity.storage_uuid, space_identity.key.storage_uuid, 16);
	binding->identity.locator = space_identity.key.locator;
	binding->identity.forknum = SPACE_FORKNUM;
	memcpy(binding->version.segment_incarnation, change.identity.result.incarnation, 16);
	binding->version.mutation_token = 20;
	binding->record_start = 0x100;
	binding->record_end = 0x180;
	binding->record_crc = 7;
	binding->rmid = drop ? RM_XACT_ID : RM_SMGR_ID;
	binding->info = drop ? XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO : XLOG_SMGR_SPACE_IDENTITY;
	binding->flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	UT_ASSERT(cluster_page_wal_binding_shape_v1(binding));
	return completion;
}

/* Observe the one actual shared structural owner created by these cases. */
static unsigned
structure_owned_slot(void)
{
	unsigned slot = CLUSTER_KO_SHARED_CAPACITY;
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		if (storage.contexts[i].used && storage.contexts[i].structure_owned) {
			UT_ASSERT_EQ(slot, CLUSTER_KO_SHARED_CAPACITY);
			slot = i;
		}
	Assert(slot < CLUSTER_KO_SHARED_CAPACITY);
	return slot;
}

static ClusterKoCompletionV2 *
prepare_native_structure(bool drop, ClusterPageWalBindingV1 *binding, uint8 *wal)
{
	return prepare_native_structure_owner(drop, binding, wal, (ResourceOwner)1, true);
}

/* Use the original KO output as-is at the real PPWB codec boundary. A
 * separately corrected fixture must not hide an incompatible native offer. */
static void
assert_structure_offer_codec(const ClusterPiWritebackFactV2 *offer)
{
	const ClusterKoSharedMessageV2 *ko = &offer->proof.structural.ko;
	ClusterPiWritebackMessageV2 message = { 0 }, decoded;
	uint8 bytes[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
	Size length = 0;
	message.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	message.count = 1;
	message.nonce = ko->batch_id;
	message.epoch = ko->epoch;
	message.peer = offer->proof.structural.terminal.binding.source;
	message.peer.claim.identity.origin_node_id = ko->peer_node;
	message.peer.claim.identity.origin_thread_id = ko->peer_node + 1;
	message.peer.claim.identity.origin_owner_incarnation = ko->peer_boot;
	message.facts[0] = *offer;
	UT_ASSERT(cluster_pi_writeback_encode_v2(&message, bytes, sizeof(bytes), &length));
	if (length != 0) {
		UT_ASSERT(cluster_pi_writeback_decode_v2(bytes, length, &decoded));
		UT_ASSERT(memcmp(&decoded.facts[0], offer, sizeof(*offer)) == 0);
	}
	message.facts[0].proof.structural.durability_flags ^= CLUSTER_PI_STRUCTURAL_BASE_DURABLE;
	UT_ASSERT(!cluster_pi_writeback_encode_v2(&message, bytes, sizeof(bytes), &length));
}

UT_TEST(test_native_space_observation_is_original_once_and_transaction_owned)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		ClusterPageWalBindingV1 binding, observed = { 0 };
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], copied[sizeof(wal)] = { 0 };
		ClusterKoCompletionV2 *completion = prepare_native_structure(drop, &binding, wal);
		int reads = space_reads, requests = barrier_requests;
		UT_ASSERT(
			!cluster_ko_shared_space_observation_v2(completion, &observed, copied, sizeof(copied)));
		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		UT_ASSERT(!cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		UT_ASSERT(
			cluster_ko_shared_space_observation_v2(completion, &observed, copied, sizeof(copied)));
		UT_ASSERT(memcmp(&observed, &binding, sizeof(binding)) == 0);
		UT_ASSERT(memcmp(copied, wal, sizeof(wal)) == 0);
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		UT_ASSERT(
			!cluster_ko_shared_space_observation_v2(completion, &observed, copied, sizeof(copied)));
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(barrier_requests, requests);
	}
}

UT_TEST(test_native_space_observation_refuses_foreign_or_changed_record)
{
	for (unsigned fault = 0; fault < 17; fault++) {
		ClusterPageWalBindingV1 binding, observed, before;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], copied[sizeof(wal)], previous[sizeof(wal)];
		ClusterKoCompletionV2 *completion = prepare_native_structure(fault % 2, &binding, wal);
		Size len = sizeof(wal);
		switch (fault) {
		case 0:
			binding.flags = 0;
			break;
		case 1:
			binding.source.claim.identity.origin_owner_incarnation++;
			break;
		case 2:
			binding.source.claim.claim_sha256[0]++;
			break;
		case 3:
			binding.source.timeline++;
			break;
		case 4:
			binding.identity.forknum = MAIN_FORKNUM;
			break;
		case 5:
			binding.identity.blockno = 1;
			break;
		case 6:
			binding.identity.locator.relNumber++;
			break;
		case 7:
			binding.version.segment_incarnation[0]++;
			break;
		case 8:
			binding.version.mutation_token++;
			break;
		case 9:
			binding.rmid = RM_HEAP_ID;
			break;
		case 10:
			binding.info = XLOG_SMGR_TRUNCATE;
			break;
		case 11:
			binding.record_start = binding.record_end;
			break;
		case 12:
			wal[40] ^= 1;
			break;
		case 13:
			len--;
			break;
		case 14:
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 15:
			current_epoch++;
			break;
		case 16:
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
			break;
		}
		memset(&before, 0x5a, sizeof(before));
		memset(previous, 0x5a, sizeof(previous));
		observed = before;
		memcpy(copied, previous, sizeof(copied));
		UT_ASSERT(!cluster_ko_shared_observe_space_v2(completion, &binding, wal, len));
		UT_ASSERT(
			!cluster_ko_shared_space_observation_v2(completion, &observed, copied, sizeof(copied)));
		UT_ASSERT(memcmp(&observed, &before, sizeof(before)) == 0);
		UT_ASSERT(memcmp(copied, previous, sizeof(previous)) == 0);
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_truncate_effect_needs_original_space_and_is_once_only)
{
	ClusterPageWalBindingV1 binding, observed = { 0 };
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], copied[sizeof(wal)] = { 0 };
	ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
	int reads = space_reads, requests = barrier_requests;

	UT_ASSERT(!cluster_ko_shared_observe_truncate_v2(completion));
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(
		!cluster_ko_shared_truncate_observation_v2(completion, &observed, copied, sizeof(copied)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	UT_ASSERT(!cluster_ko_shared_observe_truncate_v2(completion));
	UT_ASSERT(
		cluster_ko_shared_truncate_observation_v2(completion, &observed, copied, sizeof(copied)));
	UT_ASSERT(memcmp(&binding, &observed, sizeof(binding)) == 0);
	UT_ASSERT(memcmp(wal, copied, sizeof(wal)) == 0);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(
		!cluster_ko_shared_truncate_observation_v2(completion, &observed, copied, sizeof(copied)));
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(space_reads, reads);
	UT_ASSERT_EQ(barrier_requests, requests);
}

UT_TEST(test_native_truncate_effect_refuses_drop_late_or_changed_owner)
{
	for (unsigned fault = 0; fault < 6; fault++) {
		ClusterPageWalBindingV1 binding, observed, saved;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], copied[sizeof(wal)], before[sizeof(wal)];
		ClusterKoCompletionV2 *completion = prepare_native_structure(fault == 0, &binding, wal);

		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		if (fault == 1)
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
		else if (fault == 2)
			current_epoch++;
		else if (fault == 3)
			writer.claim.claim_sha256[0]++;
		else if (fault == 4)
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		else if (fault == 5)
			xact_callback(XACT_EVENT_COMMIT, NULL);
		memset(&saved, 0x5a, sizeof(saved));
		memset(before, 0x5a, sizeof(before));
		observed = saved;
		memcpy(copied, before, sizeof(copied));
		UT_ASSERT(!cluster_ko_shared_observe_truncate_v2(completion));
		UT_ASSERT(!cluster_ko_shared_truncate_observation_v2(completion, &observed, copied,
															 sizeof(copied)));
		UT_ASSERT(memcmp(&observed, &saved, sizeof(saved)) == 0);
		UT_ASSERT(memcmp(copied, before, sizeof(before)) == 0);
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_truncate_effect_export_rechecks_cut_without_changing_output)
{
	for (unsigned fault = 0; fault < 6; fault++) {
		ClusterPageWalBindingV1 binding, observed, saved;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], copied[sizeof(wal)], before[sizeof(wal)];
		ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
		Size len = sizeof(copied);

		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		if (fault == 0)
			len--;
		else if (fault == 1)
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
		else if (fault == 2)
			current_epoch++;
		else if (fault == 3)
			writer.claim.claim_sha256[0]++;
		else if (fault == 4)
			formation.membership.last_admitted_incarnation[1]++;
		else
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		memset(&saved, 0x5a, sizeof(saved));
		memset(before, 0x5a, sizeof(before));
		observed = saved;
		memcpy(copied, before, sizeof(copied));
		UT_ASSERT(!cluster_ko_shared_truncate_observation_v2(completion, &observed, copied, len));
		UT_ASSERT(memcmp(&observed, &saved, sizeof(saved)) == 0);
		UT_ASSERT(memcmp(copied, before, sizeof(before)) == 0);
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_relation_offer_requires_real_commit_and_original_effect)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterPiWritebackFactV2 offer, before;
	ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
	ClusterKoSharedMessageV2 ko;

	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	memset(&before, 0xa5, sizeof(before));
	offer = before;
	UT_ASSERT(!cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT(memcmp(&offer, &before, sizeof(before)) == 0);
	xact_callback(XACT_EVENT_COMMIT, NULL);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
	UT_ASSERT(cluster_ko_shared_read_v2(completion, 1, &ko));
	UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT_EQ(offer.kind, CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2);
	UT_ASSERT_EQ(offer.proof.structural.durability_flags, 31);
	assert_structure_offer_codec(&offer);
	UT_ASSERT(memcmp(&offer.proof.structural.terminal.binding, &binding, sizeof(binding)) == 0);
	UT_ASSERT(memcmp(&offer.proof.structural.ko, &ko, sizeof(ko)) == 0);
	UT_ASSERT_EQ(offer.proof.structural.terminal.write_cut.binding_generation, 0);
	UT_ASSERT_EQ(offer.proof.structural.terminal.storage_cut.binding_generation, 0);
	UT_ASSERT_EQ(offer.proof.structural.change.identity.nblocks, 4);
	cluster_ko_shared_postcommit_cleanup_v2();
	offer = before;
	UT_ASSERT(!cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT(memcmp(&offer, &before, sizeof(before)) == 0);
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_native_relation_offer_refuses_drop_missing_effect_and_changed_scope)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterPiWritebackFactV2 offer, before;
		ClusterKoCompletionV2 *completion = prepare_native_structure(fault == 0, &binding, wal);
		int peer = fault == 2 ? 0 : 1;

		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		if (fault >= 2)
			UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		xact_callback(fault == 6 ? XACT_EVENT_PREPARE : XACT_EVENT_COMMIT, NULL);
		if (fault == 3)
			formation.membership.last_admitted_incarnation[1]++;
		if (fault == 4)
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
		if (fault == 5)
			writer.claim.claim_sha256[0]++;
		if (fault == 7)
			resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		memset(&before, 0xa5, sizeof(before));
		offer = before;
		UT_ASSERT(!cluster_ko_shared_structure_offer_v2(completion, peer, &offer));
		UT_ASSERT(memcmp(&offer, &before, sizeof(before)) == 0);
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_structure_handoff_consumes_original_handle_without_new_work)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
	ClusterKoCompletionV2 *old;
	ClusterPiWritebackFactV2 expected, actual;
	const char *reason;
	uint32 cursor = 0;
	uint64 serial = 0, original_serial = completion->serial;
	unsigned slot;
	int sends = send_calls, syncs = sync_count, reads = space_reads, pid = MyProcPid;

	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &expected));
	old = completion;
	UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
	slot = structure_owned_slot();
	UT_ASSERT(storage.contexts[slot].serial > original_serial);
	original_serial = storage.contexts[slot].serial;
	UT_ASSERT(completion == NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(&old));
	UT_ASSERT_EQ(storage.contexts[slot].serial, original_serial);
	UT_ASSERT(storage.contexts[slot].used);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT_EQ(storage.contexts[i].used, i == slot);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
	cluster_ko_shared_postcommit_cleanup_v2();
	exit_callback(0, (Datum)0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(strcmp(reason, "KO_SHARED_STRUCTURE_OWNED") == 0);
	MyProcPid = pid + 1;
	MyBackendType = B_BG_WRITER;
	{
		ClusterPageWalBindingV1 observed, unchanged;
		uint8 bytes[sizeof(wal)], saved[sizeof(wal)];
		UT_ASSERT(cluster_ko_shared_structure_observation_v2(slot, original_serial, &observed,
															 bytes, sizeof(bytes)));
		UT_ASSERT(memcmp(&observed, &binding, sizeof(binding)) == 0);
		UT_ASSERT(memcmp(bytes, wal, sizeof(wal)) == 0);
		unchanged = observed;
		memcpy(saved, bytes, sizeof(saved));
		UT_ASSERT(!cluster_ko_shared_structure_observation_v2(slot, original_serial + 1, &observed,
															  bytes, sizeof(bytes)));
		UT_ASSERT(!cluster_ko_shared_structure_observation_v2(slot, original_serial, &observed,
															  bytes, sizeof(bytes) - 1));
		UT_ASSERT(memcmp(&observed, &unchanged, sizeof(observed)) == 0);
		UT_ASSERT(memcmp(bytes, saved, sizeof(bytes)) == 0);
	}
	UT_ASSERT(cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &actual));
	UT_ASSERT_EQ(cursor, slot + 1);
	UT_ASSERT_EQ(serial, original_serial);
	UT_ASSERT(memcmp(&actual, &expected, sizeof(actual)) == 0);
	UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &actual));
	assert_structure_offer_codec(&actual);
	UT_ASSERT_EQ(send_calls, sends);
	UT_ASSERT_EQ(sync_count, syncs);
	UT_ASSERT_EQ(space_reads, reads);
	MyProcPid = pid;
}

UT_TEST(test_structure_handoff_refuses_uncommitted_incomplete_and_wrong_owner)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *completion = prepare_native_structure(fault == 1, &binding, wal);
		ClusterKoCompletionV2 copy, *argument;
		ClusterKoSharedContext before[CLUSTER_KO_SHARED_CAPACITY];
		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		if (fault != 1 && fault != 2)
			UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		if (fault != 0)
			xact_callback(fault == 3 ? XACT_EVENT_PREPARE : XACT_EVENT_COMMIT, NULL);
		copy = *completion;
		argument = fault == 4 ? &copy : completion;
		if (fault == 5)
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
		if (fault == 6)
			formation.membership.last_admitted_incarnation[1]++;
		if (fault == 7)
			writer.claim.claim_sha256[0]++;
		if (fault == 8)
			CritSectionCount = 1;
		memcpy(before, storage.contexts, sizeof(before));
		UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(&argument));
		UT_ASSERT(argument == (fault == 4 ? &copy : completion));
		UT_ASSERT(memcmp(before, storage.contexts, sizeof(before)) == 0);
		CritSectionCount = 0;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
	UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(NULL));
}

UT_TEST(test_structure_offer_ack_only_advances_original_peer_progress)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
	ClusterPiWritebackFactV2 fact;
	const char *reason;
	uint32 cursor = 0;
	uint64 serial;

	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
	offer_ack_slot = structure_owned_slot();
	offer_ack_serial = storage.contexts[offer_ack_slot].serial;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT(cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &fact));
	memset(&offered_peer, 0, sizeof(offered_peer));
	offered_peer.ref = writer;
	offered_peer.ref.claim.identity.origin_node_id = 1;
	offered_peer.ref.claim.identity.origin_thread_id = 2;
	offered_peer.ref.claim.identity.origin_owner_incarnation = fact.proof.structural.ko.peer_boot;
	offered_peer.epoch = current_epoch;
	offer_ack_live = true;
	offer_ack_drift = false;
	UT_ASSERT(cluster_ko_shared_structure_offer_complete_v2(offer_ack_slot, serial, offer_job));
	cursor = 0;
	UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &fact));
	UT_ASSERT(storage.contexts[offer_ack_slot].used
			  && storage.contexts[offer_ack_slot].structure_owned);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(cluster_ko_shared_structure_observation_v2(offer_ack_slot, offer_ack_serial, &binding,
														 wal, sizeof(wal)));
}

UT_TEST(test_structure_offer_ack_refuses_wrong_scope_and_concurrent_slot_reuse)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
		ClusterKoSharedContext before;

		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		xact_callback(XACT_EVENT_COMMIT, NULL);
		UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
		offer_ack_slot = structure_owned_slot();
		offer_ack_serial = storage.contexts[offer_ack_slot].serial;
		MyBackendType = B_CHECKPOINTER;
		memset(&offered_peer, 0, sizeof(offered_peer));
		offered_peer.ref = writer;
		offered_peer.ref.claim.identity.origin_node_id = 1;
		offered_peer.ref.claim.identity.origin_thread_id = 2;
		offered_peer.ref.claim.identity.origin_owner_incarnation = 22;
		offered_peer.epoch = current_epoch;
		offer_ack_live = fault != 0;
		offer_ack_drift = fault == 6;
		if (fault == 1)
			offered_peer.ref.claim.identity.origin_node_id = 0;
		if (fault == 2)
			offered_peer.ref.claim.identity.origin_node_id = 16;
		if (fault == 3)
			offered_peer.ref.claim.identity.origin_owner_incarnation++;
		if (fault == 4)
			offered_peer.epoch++;
		if (fault == 5)
			offer_ack_serial++;
		if (fault == 7)
			MyBackendType = B_BACKEND;
		before = storage.contexts[offer_ack_slot];
		UT_ASSERT(!cluster_ko_shared_structure_offer_complete_v2(offer_ack_slot, offer_ack_serial,
																 offer_job));
		if (fault == 6)
			before.serial++;
		UT_ASSERT_EQ(memcmp(&before, &storage.contexts[offer_ack_slot], sizeof(before)), 0);
	}
}

UT_TEST(test_structure_background_scan_preserves_stale_responsibility)
{
	for (unsigned fault = 0; fault < 14; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
		ClusterPiWritebackFactV2 value, before;
		ClusterKoSharedContext owned;
		uint32 cursor = 0, saved_cursor;
		uint64 serial = UINT64_C(0xaabbccdd);
		int peer = 1;
		const char *reason;
		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		xact_callback(XACT_EVENT_COMMIT, NULL);
		UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
		owned = storage.contexts[0];
		MyBackendType = B_BG_WRITER;
		switch (fault) {
		case 0:
			MyBackendType = B_BACKEND;
			break;
		case 1:
			MyBackendType = B_LMON;
			break;
		case 2:
			CurrentResourceOwner = NULL;
			break;
		case 3:
			CritSectionCount = 1;
			break;
		case 4:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 5:
			formation.membership.membership_state[1] = CLUSTER_MEMBER_DEAD;
			break;
		case 6:
			current_epoch++;
			break;
		case 7:
			writer.claim.claim_sha256[0]++;
			break;
		case 8:
			writer.timeline++;
			break;
		case 9:
			peer = 0;
			break;
		case 10:
			peer = CLUSTER_KO_SHARED_NODE_LIMIT;
			break;
		case 11:
			cap_ok = false;
			break;
		case 12:
			generation_race = true;
			break;
		case 13:
			cursor = CLUSTER_KO_SHARED_CAPACITY;
			break;
		}
		saved_cursor = cursor;
		memset(&before, 0xa5, sizeof(before));
		value = before;
		UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, peer, &serial, &value));
		UT_ASSERT_EQ(cursor, saved_cursor);
		UT_ASSERT_EQ(serial, UINT64_C(0xaabbccdd));
		UT_ASSERT(memcmp(&value, &before, sizeof(before)) == 0);
		UT_ASSERT(memcmp(&owned, &storage.contexts[0], sizeof(owned)) == 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		UT_ASSERT(strcmp(reason, "KO_SHARED_STRUCTURE_OWNED") == 0);
		CritSectionCount = 0;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		exit_callback(0, (Datum)0);
		UT_ASSERT(storage.contexts[0].used);
	}
}

UT_TEST(test_structure_handoff_uses_last_free_background_slot)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion = prepare_native_structure(false, &binding, wal);
	ClusterPiWritebackFactV2 fact;
	uint32 cursor = 0;
	uint64 serial;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	for (unsigned i = 1; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		storage.contexts[i].used = true;
		storage.contexts[i].pid = MyProcPid + 10;
	}
	UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
	UT_ASSERT(!ko_run_shared_barrier(space_identity.key.locator));
	UT_ASSERT(!barrier_active);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT(cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &fact));
	UT_ASSERT_EQ(cursor, 1);
	UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &fact));
	exit_callback(0, (Datum)0);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(storage.contexts[i].used);
}

UT_TEST(test_native_full_background_region_preserves_proof_until_retry)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *completion = prepare_native_structure(drop, &binding, wal), *old;
		ClusterKoSharedContext before[CLUSTER_KO_SHARED_CAPACITY];
		ClusterPiWritebackFactV2 offered, retried;
		uint64 barrier_serial = completion->serial;
		int sends = send_calls, reads = space_reads, syncs = sync_count;
		UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		if (!drop)
			UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
		xact_callback(XACT_EVENT_COMMIT, NULL);
		if (drop)
			UT_ASSERT(cluster_ko_shared_observe_drop_v2(completion));
		UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &offered));
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
			storage.contexts[i].used = storage.contexts[i].structure_owned = true;
			storage.contexts[i].pid = MyProcPid + 1;
			storage.contexts[i].serial = ++storage.context_serial;
		}
		memcpy(before, storage.contexts, sizeof(before));
		old = completion;
		UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(&completion));
		UT_ASSERT(completion == old);
		UT_ASSERT_EQ(completion_allocations, 1);
		UT_ASSERT_EQ(memcmp(before, storage.contexts, sizeof(before)), 0);
		/* The original transaction owner still holds exactly the same proof. */
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
		UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &retried));
		UT_ASSERT_EQ(memcmp(&offered, &retried, sizeof(offered)), 0);
		memset(&storage.contexts[7], 0, sizeof(storage.contexts[7]));
		UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
		UT_ASSERT(completion == NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(&old));
		UT_ASSERT(storage.contexts[7].serial > barrier_serial);
		UT_ASSERT(storage.contexts[7].structure_owned);
		UT_ASSERT_EQ(memcmp(&storage.contexts[7].terminal, &binding, sizeof(binding)), 0);
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
			if (i != 7)
				UT_ASSERT_EQ(memcmp(&before[i], &storage.contexts[i], sizeof(before[i])), 0);
		UT_ASSERT_EQ(send_calls, sends);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(sync_count, syncs);
	}
}

UT_TEST(test_native_private_proof_survives_slot_reuse_but_not_cut_or_owner_change)
{
	ClusterKoCompletionV2 *native = NULL, *direct = NULL;
	ClusterKoCompletionV2 copy;
	ClusterKoSharedMessageV2 before, after;
	ClusterSpaceIdentityKey first;
	reset_test();
	cluster_shared_config = drive_shared_ack = multiple_barriers = true;
	first = space_identity.key;
	cluster_ko_flush_and_wait_ack(first.locator, RELPERSISTENCE_PERMANENT);
	UT_ASSERT(cluster_ko_shared_claim_v2(&first, space_identity.incarnation, &native));
	UT_ASSERT(cluster_ko_shared_read_v2(native, 1, &before));
	copy = *native;
	space_identity.key.locator.relNumber++;
	UT_ASSERT(
		cluster_ko_shared_begin_v2(space_identity.key.locator, RELPERSISTENCE_PERMANENT, &direct));
	UT_ASSERT(storage.contexts[0].used);
	UT_ASSERT(storage.contexts[0].serial > native->serial);
	UT_ASSERT(cluster_ko_shared_read_v2(native, 1, &after));
	UT_ASSERT_EQ(memcmp(&before, &after, sizeof(before)), 0);
	UT_ASSERT(!cluster_ko_shared_read_v2(&copy, 1, &after));
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
	UT_ASSERT(!cluster_ko_shared_read_v2(native, 1, &after));
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
	current_epoch++;
	UT_ASSERT(!cluster_ko_shared_read_v2(native, 1, &after));
	current_epoch--;
	formation.membership.last_admitted_incarnation[1]++;
	UT_ASSERT(!cluster_ko_shared_read_v2(native, 1, &after));
	formation.membership.last_admitted_incarnation[1]--;
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(!cluster_ko_shared_read_v2(native, 1, &after));
	cluster_ko_shared_release_v2(&native);
	cluster_ko_shared_release_v2(&direct);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_structure_one_member_keeps_local_owner_without_fake_peer)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion
		= prepare_native_structure_owner(false, &binding, wal, (ResourceOwner)1, false);
	ClusterPiWritebackFactV2 value;
	uint32 cursor = 0;
	uint64 serial = 0;
	const char *reason;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
	MyBackendType = B_BG_WRITER;
	{
		ClusterPageWalBindingV1 observed;
		uint8 copied[sizeof(wal)];
		UT_ASSERT(cluster_ko_shared_structure_observation_v2(0, storage.contexts[0].serial,
															 &observed, copied, sizeof(copied)));
		UT_ASSERT(memcmp(&observed, &binding, sizeof(binding)) == 0);
		UT_ASSERT(memcmp(copied, wal, sizeof(wal)) == 0);
	}
	UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 0, &serial, &value));
	UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &value));
	UT_ASSERT_EQ(cursor, 0);
	UT_ASSERT_EQ(serial, 0);
	exit_callback(0, (Datum)0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(strcmp(reason, "KO_SHARED_STRUCTURE_OWNED") == 0);
	UT_ASSERT_EQ(send_calls, 0);
}

/* Execute the real native sequence from ResourceOwner release through
 * pending deletes and its local KO cleanup. Storage is a boundary here:
 * reaching it is not a durability certificate. */
static ClusterKoCompletionV2 *postcommit_owner;
static ClusterPageWalBindingV1 postcommit_binding;
static uint8 postcommit_wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
static bool postcommit_drop, postcommit_error, postcommit_scope_changed;
static bool postcommit_callback_error;
static unsigned postcommit_deletes, postcommit_phases;
static unsigned postcommit_cleanup_mask;
static unsigned postcommit_native_count = 1;
static bool (*postcommit_storage_consumer)(RelFileLocator);
static void prepare_v3_postcommit(bool drop);

static void
CallXactCallbacks(XactEvent event)
{
	if (native_commit_active && event == XACT_EVENT_COMMIT)
		UT_ASSERT_EQ(storage.native_waiting, postcommit_native_count);
	if (postcommit_callback_error)
		pg_re_throw();
	if (xact_callback != NULL)
		xact_callback(event, NULL);
}
static void
AtEOXact_ClusterRelmapPublish(void)
{
	if (native_commit_active)
		UT_ASSERT_EQ(storage.native_waiting, postcommit_native_count);
}

void
ResourceOwnerRelease(ResourceOwner owner, ResourceReleasePhase phase, bool commit, bool top)
{
	ResourceOwner saved = CurrentResourceOwner;
	UT_ASSERT(owner == TopTransactionResourceOwner);
	CurrentResourceOwner = owner;
	UT_ASSERT(commit && top);
	postcommit_phases++;
	resource_callback(phase, commit, top, NULL);
	CurrentResourceOwner = saved;
}
void
AtEOXact_Buffers(bool commit)
{
	UT_ASSERT(commit);
	postcommit_cleanup_mask |= 1;
}
void
AtEOXact_RelationCache(bool commit)
{
	UT_ASSERT(commit);
	postcommit_cleanup_mask |= 2;
}
void
AtEOXact_Inval(bool commit)
{
	UT_ASSERT(commit);
	postcommit_cleanup_mask |= 4;
}
void
AtEOXact_MultiXact(void)
{
	postcommit_cleanup_mask |= 8;
}
static bool postcommit_buffer_error;
static void
native_drop_buffers(RelFileLocator locator)
{
	SMgrRelationData rel;
	SMgrRelation rels[1] = { &rel };
	int i, nrels = 1;
	memset(&rel, 0, sizeof(rel));
	rel.smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
	rel.smgr_rlocator.locator = locator;
#define DropRelationsAllBuffers(rels, nrels)                                                       \
	do {                                                                                           \
		if (postcommit_buffer_error)                                                               \
			pg_re_throw();                                                                         \
	} while (0)
#include "test_cluster_ko_drop_buffers.inc"
#undef DropRelationsAllBuffers
}
/* Execute the whole native caller, including the final per-fork branch.
 * Cache/descriptor effects are boundaries; every physical unlink is counted. */
static unsigned native_fork_unlinks, native_fork_closes, native_smgr_invalidations;
static void
native_close_fork(SMgrRelation rel, ForkNumber forknum)
{
	UT_ASSERT(forknum >= 0 && forknum <= MAX_FORKNUM);
	native_fork_closes++;
}
static void
native_unlink_fork(RelFileLocatorBackend locator, ForkNumber forknum, bool redo)
{
	UT_ASSERT(forknum >= 0 && forknum <= MAX_FORKNUM);
	native_fork_unlinks++;
}
static const struct {
	void (*smgr_close)(SMgrRelation, ForkNumber);
	void (*smgr_unlink)(RelFileLocatorBackend, ForkNumber, bool);
} native_smgrsw[]
	= { { native_close_fork, native_unlink_fork }, { native_close_fork, native_unlink_fork } };
#define smgrdounlinkall native_smgr_unlink_all
#define smgrsw native_smgrsw
#define palloc malloc
#define pfree free
#define DropRelationsAllBuffers(rels, nrels)                                                       \
	do {                                                                                           \
		if (postcommit_buffer_error)                                                               \
			pg_re_throw();                                                                         \
	} while (0)
#define CacheInvalidateSmgr(locator) ((void)(locator), native_smgr_invalidations++)
#define cluster_smgr_invalidate_unlink_pending(locator) ((void)(locator))
#define cluster_cr_pool_rel_generation_enabled() false
#define cluster_cr_pool_unlink_locator(locator) ((void)(locator))
#define cluster_cr_pool_bump_epoch() ((void)0)
#include "test_cluster_ko_unlink.inc"
#undef smgrdounlinkall
#undef smgrsw
#undef palloc
#undef pfree
#undef DropRelationsAllBuffers
#undef CacheInvalidateSmgr
#undef cluster_smgr_invalidate_unlink_pending
#undef cluster_cr_pool_rel_generation_enabled
#undef cluster_cr_pool_unlink_locator
#undef cluster_cr_pool_bump_epoch

static void
native_pending_unlink(RelFileLocator locator)
{
	SMgrRelationData rel = { 0 };
	SMgrRelation rels[1] = { &rel };
	rel.smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
	rel.smgr_rlocator.locator = locator;
	rel.smgr_rlocator.backend = InvalidBackendId;
	native_smgr_unlink_all(rels, 1, false);
}

static bool
native_handoff_after_buffers(ClusterKoCompletionV2 **owner)
{
	native_drop_buffers((*owner)->barrier_request.key.locator);
	return cluster_ko_shared_native_handoff_v2(owner);
}

void
smgrDoPendingDeletes(bool commit)
{
	ClusterPageWalBindingV1 observed = { 0 };
	uint8 copied[CLUSTER_SPACE_STRUCTURE_WAL_BYTES] = { 0 };
	ClusterKoCompletionV2 *borrowed = NULL;
	UT_ASSERT(commit);
	UT_ASSERT_EQ(postcommit_phases, 3);
	UT_ASSERT_EQ(completion_allocations, postcommit_native_count);
	if (postcommit_scope_changed)
		current_epoch++;
	UT_ASSERT_EQ(
		cluster_ko_shared_space_observation_v2(postcommit_owner, &observed, copied, sizeof(copied)),
		!postcommit_scope_changed && !native_commit_active);
	UT_ASSERT_EQ(cluster_ko_shared_pending_drop_v2(postcommit_binding.identity.locator, &borrowed),
				 postcommit_drop && !postcommit_scope_changed && !native_commit_active);
	if (!postcommit_scope_changed && !native_commit_active) {
		UT_ASSERT(memcmp(&observed, &postcommit_binding, sizeof(observed)) == 0);
		UT_ASSERT(memcmp(copied, postcommit_wal, sizeof(copied)) == 0);
	}
	UT_ASSERT(borrowed
			  == (postcommit_drop && !postcommit_scope_changed && !native_commit_active
					  ? postcommit_owner
					  : NULL));
	if (native_commit_active) {
		UT_ASSERT_EQ(cluster_ko_shared_native_drop_deferred_v2(postcommit_binding.identity.locator),
					 postcommit_drop);
		UT_ASSERT(!cluster_ko_shared_observe_drop_v2(postcommit_owner));
	}
	if (native_commit_active && postcommit_drop) {
		if (postcommit_native_count == 1)
			native_pending_unlink(postcommit_binding.identity.locator);
		else
			for (ClusterKoCompletionV2 *owned = ko_completions; owned != NULL; owned = owned->next)
				native_pending_unlink(owned->barrier_request.key.locator);
	}
	if (postcommit_storage_consumer != NULL)
		UT_ASSERT(postcommit_storage_consumer(postcommit_binding.identity.locator));
	postcommit_deletes++;
	if (postcommit_error)
		pg_re_throw();
}
static void
run_native_postcommit(void)
{
	bool is_parallel_worker = false;
	ClusterSpaceDropState *deferred_space_drop = (ClusterSpaceDropState *)native_window_space;
#include "test_cluster_ko_postcommit.inc"
}

static unsigned ko_tick_absorbed, ko_tick_writebacks;
static void
ko_tick_absorb(void)
{
	UT_ASSERT(SpinLockFree(&storage.shared_lock));
	ko_tick_absorbed++;
}
static bool
ko_tick_writeback(void)
{
	UT_ASSERT_EQ(ko_tick_absorbed, ko_tick_writebacks + 1);
	ko_tick_writebacks++;
	return false;
}
static bool
run_native_checkpointer(void)
{
	bool pi_pending = false;
#define AbsorbSyncRequests ko_tick_absorb
#define cluster_pi_writeback_checkpointer_tick_v1 ko_tick_writeback
#include "test_cluster_ko_checkpointer.inc"
#undef cluster_pi_writeback_checkpointer_tick_v1
#undef AbsorbSyncRequests
	return pi_pending;
}

static void
prepare_postcommit(bool drop)
{
	postcommit_owner = prepare_native_structure(drop, &postcommit_binding, postcommit_wal);
	postcommit_drop = drop;
	postcommit_error = postcommit_scope_changed = false;
	postcommit_callback_error = postcommit_buffer_error = false;
	postcommit_native_count = 1;
	postcommit_storage_consumer = NULL;
	postcommit_deletes = postcommit_phases = 0;
	native_fork_unlinks = native_fork_closes = native_smgr_invalidations = 0;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(postcommit_owner, &postcommit_binding,
												 postcommit_wal, sizeof(postcommit_wal)));
}

UT_TEST(test_native_postcommit_retains_exact_observation_until_pending_deletes_return)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		ClusterKoCompletionV2 *borrowed = NULL;
		const char *reason;
		int reads, requests;
		prepare_postcommit(drop);
		reads = space_reads;
		requests = barrier_requests;
		UT_ASSERT(
			!cluster_ko_shared_pending_drop_v2(postcommit_binding.identity.locator, &borrowed));
		UT_ASSERT(borrowed == NULL);
		run_native_postcommit();
		UT_ASSERT_EQ(postcommit_deletes, 1);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT(
			!cluster_ko_shared_pending_drop_v2(postcommit_binding.identity.locator, &borrowed));
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(barrier_requests, requests);
		cluster_ko_shared_release_v2(&postcommit_owner);
		UT_ASSERT(postcommit_owner == NULL);
	}
}

UT_TEST(test_native_postcommit_refuses_drift_but_always_cleans_original_local_owner)
{
	const char *reason;
	prepare_postcommit(true);
	postcommit_scope_changed = true;
	run_native_postcommit();
	UT_ASSERT_EQ(postcommit_deletes, 1);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	cluster_ko_shared_release_v2(&postcommit_owner);
}

UT_TEST(test_native_postcommit_error_and_exit_do_not_leave_a_completion)
{
	for (unsigned exiting = 0; exiting < 2; exiting++) {
		volatile bool caught = false;
		const char *reason;
		prepare_postcommit(true);
		postcommit_error = true;
		PG_TRY();
		{
			run_native_postcommit();
		}
		PG_CATCH();
		{
			caught = true;
			if (exiting)
				exit_callback(0, (Datum)0);
			else
				resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(postcommit_deletes, 1);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
		cluster_ko_shared_release_v2(&postcommit_owner);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

/* End this isolated shared-memory fixture after checking failure retention.
 * This is not a product retirement path or a recovery success witness. */
static void
native_fixture_shared_memory_end(void)
{
	CurrentResourceOwner = CurTransactionResourceOwner = TopTransactionResourceOwner;
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	for (unsigned i = 0; i < lengthof(native_allocations); i++)
		if (native_allocations[i] != NULL) {
			free(native_allocations[i]);
			native_allocations[i] = NULL;
		}
	native_allocated = 0;
}

UT_TEST(test_native_commit_accepts_portal_and_background_transaction_owner)
{
	for (unsigned actor = 0; actor < 2; actor++) {
		volatile bool caught = false;
		prepare_postcommit(false);
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(postcommit_owner));
		native_commit_active = true;
		CurrentResourceOwner = actor == 0 ? (ResourceOwner)3 : TopTransactionResourceOwner;
		MyBackendType = actor == 0 ? B_BACKEND : B_BG_WORKER;
		expecting_error = true;
		PG_TRY();
		{
			run_native_postcommit();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(!caught);
		UT_ASSERT_EQ(storage.native_waiting, 1);
		UT_ASSERT_EQ(completion_allocations, 0);
		CurrentResourceOwner = TopTransactionResourceOwner;
		MyBackendType = B_CHECKPOINTER;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
		native_fixture_shared_memory_end();
	}
}

UT_TEST(test_native_commit_missing_observation_retains_recovery_instead_of_panicking)
{
	const char *reason;
	volatile bool caught = false;
	prepare_postcommit(true);
	/* No observation was delivered before the irreversible COMMIT. */
	postcommit_owner->space_observed = false;
	memset(&postcommit_owner->terminal, 0, sizeof(postcommit_owner->terminal));
	memset(postcommit_owner->structure, 0, sizeof(postcommit_owner->structure));
	native_commit_active = expecting_error = true;
	PG_TRY();
	{
		run_native_postcommit();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(postcommit_deletes, 1);
	UT_ASSERT_EQ(native_fork_unlinks, 0);
	UT_ASSERT_EQ(native_fork_closes, MAX_FORKNUM + 1);
	UT_ASSERT_EQ(native_smgr_invalidations, 1);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(native_allocated, 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(strcmp(reason, "KO_SHARED_COMMITTED_RECOVERY_REQUIRED") == 0);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
	UT_ASSERT(!storage.contexts[0].used);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_committed_drop_suppresses_real_per_fork_tail)
{
	uint32 slot;

	prepare_v3_postcommit(true);
	native_commit_active = true;
	run_native_postcommit();
	UT_ASSERT_EQ(native_fork_unlinks, 0);
	UT_ASSERT_EQ(native_fork_closes, MAX_FORKNUM + 1);
	UT_ASSERT_EQ(native_smgr_invalidations, 1);
	UT_ASSERT_EQ(completion_allocations, 0);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
	slot = structure_owned_slot();
	UT_ASSERT(storage.contexts[slot].structure_drop_pending);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_drop_retains_legacy_owner_without_v3_predelete_authority)
{
	const char *reason;

	prepare_postcommit(true);
	native_commit_active = true;
	run_native_postcommit();
	UT_ASSERT_EQ(native_fork_unlinks, 0);
	UT_ASSERT_EQ(native_fork_closes, MAX_FORKNUM + 1);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(native_allocated, 1);
	UT_ASSERT(storage.native_recovery_required);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(strcmp(reason, "KO_SHARED_COMMITTED_RECOVERY_REQUIRED") == 0);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!storage.contexts[i].structure_owned);

	native_fixture_shared_memory_end();
}

UT_TEST(test_native_drop_suppression_does_not_change_other_storage_paths)
{
	SMgrRelationData rel = { 0 };
	SMgrRelation rels[1] = { &rel };
	prepare_postcommit(true);
	native_commit_active = true;
	cluster_ko_shared_native_commit_v2();
	rel.smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
	rel.smgr_rlocator.locator = postcommit_binding.identity.locator;
	rel.smgr_rlocator.backend = InvalidBackendId;
	native_smgr_unlink_all(rels, 1, true); /* Recovery has its original owner. */
	rel.smgr_which = 0;
	native_smgr_unlink_all(rels, 1, false);
	rel.smgr_which = CLUSTER_SMGR_SMGRSW_INDEX;
	rel.smgr_rlocator.locator.relNumber++;
	native_smgr_unlink_all(rels, 1, false);
	UT_ASSERT_EQ(native_fork_unlinks, 3 * (MAX_FORKNUM + 1));
	UT_ASSERT_EQ(native_fork_closes, 3 * (MAX_FORKNUM + 1));
	UT_ASSERT_EQ(native_smgr_invalidations, 3);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_stale_head_leaves_execution_but_keeps_failure_visible)
{
	const char *reason;
	prepare_postcommit(false);
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(postcommit_owner));
	native_commit_active = true;
	cluster_ko_shared_native_commit_v2();
	current_epoch++;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
	UT_ASSERT_EQ(storage.native_waiting, 0);
	UT_ASSERT_EQ(native_allocated, 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(strcmp(reason, "KO_SHARED_COMMITTED_RECOVERY_REQUIRED") == 0);
	current_epoch--;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_RELEASED);
	UT_ASSERT(!storage.contexts[0].used);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_stale_head_does_not_hide_later_current_work)
{
	ClusterKoCompletionV2 *next = NULL;
	ClusterSpaceStructureChange change;
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	const char *reason;
	prepare_postcommit(false);
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(postcommit_owner));
	UT_ASSERT(cluster_space_structure_wal_decode(postcommit_wal, sizeof(postcommit_wal), &change));
	current_epoch++;
	multiple_barriers = true;
	allocated_batch = last_shared_request.batch_id;
	space_identity.key.locator.relNumber = 199;
	cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &next));
	binding = postcommit_binding;
	binding.identity.locator = space_identity.key.locator;
	change.identity.expected.key.locator = change.identity.result.key.locator
		= binding.identity.locator;
	change.reservation.before.identity.key.locator = change.reservation.result.identity.key.locator
		= binding.identity.locator;
	UT_ASSERT(cluster_space_structure_wal_encode(&change, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_space_v2(next, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(next));
	native_commit_active = true;
	cluster_ko_shared_native_commit_v2();
	cluster_ko_shared_postcommit_cleanup_v2();
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
	UT_ASSERT_EQ(storage.native_waiting, 1);
	{
		ClusterKoNativeFailureV1 first = {0};

		UT_ASSERT(cluster_ko_native_failure_first("promotion_cut", &first));
		UT_ASSERT(RelFileLocatorEquals(first.locator, postcommit_binding.identity.locator));
		UT_ASSERT(first.locator.relNumber != 199);
	}
	UT_ASSERT_EQ(fixture_log_events, 2); /* Original deferred LOG + saved first-failure LOG. */
	UT_ASSERT_EQ(cluster_ko_native_failure_count("promotion_cut"), 1);
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
	UT_ASSERT_EQ(storage.contexts[0].terminal.identity.locator.relNumber, 199);
	UT_ASSERT_EQ(storage.native_waiting, 0);
	UT_ASSERT_EQ(native_allocated, 1);
	UT_ASSERT_EQ(fixture_log_events, 2); /* Original deferred LOG + saved first-failure LOG. */
	UT_ASSERT_EQ(cluster_ko_native_failure_count("promotion_cut"), 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_drop_buffer_gate_rejects_early_wrong_owner_and_failed_cleanup)
{
	volatile bool caught = false;
	RelFileLocator wrong;
	prepare_postcommit(true);
	native_commit_active = true;
	native_drop_buffers(postcommit_binding.identity.locator); /* Before real COMMIT. */
	cluster_ko_shared_native_commit_v2();
	CurTransactionResourceOwner = (ResourceOwner)2;
	native_drop_buffers(postcommit_binding.identity.locator);
	CurTransactionResourceOwner = TopTransactionResourceOwner;
	wrong = postcommit_binding.identity.locator;
	wrong.relNumber++;
	native_drop_buffers(wrong);
	postcommit_buffer_error = true;
	PG_TRY();
	{
		native_drop_buffers(postcommit_binding.identity.locator);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	postcommit_buffer_error = false;
	UT_ASSERT(caught);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PENDING);
	UT_ASSERT(!storage.contexts[0].used);
	UT_ASSERT_EQ(native_allocated, 1);
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_drop_waits_for_original_local_buffer_cleanup)
{
	uint32 slot;
	int physical_calls;

	prepare_v3_postcommit(true);
	physical_calls = flush_count + sync_count + drop_count;
	native_commit_active = true;
	cluster_ko_shared_native_commit_v2();
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PENDING);
	UT_ASSERT_EQ(storage.native_waiting, 1);
	UT_ASSERT(storage.contexts[postcommit_owner->slot].used
			  && storage.contexts[postcommit_owner->slot].v3);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!storage.contexts[i].structure_owned);
	UT_ASSERT_EQ(flush_count + sync_count + drop_count, physical_calls);
	if (!ut_current_failed) {
		MyBackendType = B_BACKEND;
		run_native_postcommit();
		MyBackendType = B_CHECKPOINTER;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
		slot = structure_owned_slot();
		UT_ASSERT(storage.contexts[slot].structure_drop_pending);
	}
	native_fixture_shared_memory_end();
}

UT_TEST(test_native_commit_transfers_before_callbacks_and_local_cleanup)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		const char *reason;
		uint32 slot;
		prepare_v3_postcommit(drop);
		if (!drop)
			UT_ASSERT(cluster_ko_shared_observe_truncate_v2(postcommit_owner));
		native_commit_active = true;
		run_native_postcommit();
		UT_ASSERT_EQ(postcommit_deletes, 1);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(storage.native_waiting, 1);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		MyBackendType = B_CHECKPOINTER;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
		slot = structure_owned_slot();
		UT_ASSERT_EQ(storage.contexts[slot].structure_drop_pending, drop);
		UT_ASSERT(
			memcmp(&storage.contexts[slot].terminal, &postcommit_binding, sizeof(postcommit_binding))
			== 0);
		UT_ASSERT_EQ(native_allocated, 0);
	}
}

UT_TEST(test_native_commit_callback_error_cannot_cancel_shared_responsibility)
{
	for (unsigned exiting = 0; exiting < 2; exiting++) {
		volatile bool caught = false;
		prepare_postcommit(true);
		native_commit_active = postcommit_callback_error = true;
		PG_TRY();
		{
			run_native_postcommit();
		}
		PG_CATCH();
		{
			caught = true;
			if (exiting)
				exit_callback(0, (Datum)0);
			else
				resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		}
		PG_END_TRY();
		postcommit_callback_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(postcommit_deletes, 0);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(storage.native_waiting, 1);
		MyBackendType = B_CHECKPOINTER;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
		UT_ASSERT(!storage.contexts[0].used);
		UT_ASSERT_EQ(native_allocated, 1);
		native_fixture_shared_memory_end();
	}
}

UT_TEST(test_native_commit_keeps_old_cut_without_executing_it)
{
	for (unsigned before = 0; before < 2; before++) {
		prepare_postcommit(true);
		native_commit_active = postcommit_scope_changed = true;
		if (before)
			current_epoch++;
		run_native_postcommit();
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(storage.native_waiting, 1);
		MyBackendType = B_CHECKPOINTER;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_INVALID);
		UT_ASSERT_EQ(storage.native_waiting, 0);
		current_epoch = last_shared_request.epoch;
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_RELEASED);
		UT_ASSERT(!storage.contexts[0].used);
		UT_ASSERT_EQ(native_allocated, 1);
		native_fixture_shared_memory_end();
	}
}

UT_TEST(test_native_checkpointer_keeps_owner_gates_and_services_sync_requests)
{
	unsigned syncs = ko_tick_absorbed, writes = ko_tick_writebacks;
	prepare_postcommit(true);
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT(!run_native_checkpointer());
	native_commit_active = true;
	MyBackendType = B_BACKEND;
	UT_ASSERT(!run_native_checkpointer());
	MyBackendType = B_CHECKPOINTER;
	CritSectionCount = 1;
	UT_ASSERT(!run_native_checkpointer());
	CritSectionCount = 0;
	CurrentResourceOwner = NULL;
	UT_ASSERT(!run_native_checkpointer());
	UT_ASSERT_EQ(ko_tick_absorbed, syncs + 4);
	UT_ASSERT_EQ(ko_tick_writebacks, writes + 4);
	UT_ASSERT_EQ(storage.native_waiting, 0);
	UT_ASSERT_EQ(fixture_log_events, 0);
	MyBackendType = B_BACKEND;
	CurrentResourceOwner = (ResourceOwner)1;
	cluster_ko_shared_release_v2(&postcommit_owner);
	UT_ASSERT_EQ(native_allocated, 0);
}

UT_TEST(test_native_subcommit_cannot_qualify_pending_drop_before_top_commit)
{
	ClusterKoCompletionV2 *borrowed = NULL;
	const char *reason;
	postcommit_owner = prepare_native_structure_owner(true, &postcommit_binding, postcommit_wal,
													  (ResourceOwner)2, true);
	postcommit_drop = true;
	postcommit_error = postcommit_scope_changed = false;
	postcommit_deletes = postcommit_phases = 0;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(postcommit_owner, &postcommit_binding,
												 postcommit_wal, sizeof(postcommit_wal)));
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, false, NULL);
	CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
	UT_ASSERT(!cluster_ko_shared_pending_drop_v2(postcommit_binding.identity.locator, &borrowed));
	UT_ASSERT(borrowed == NULL);
	UT_ASSERT_EQ(completion_allocations, 1);
	run_native_postcommit();
	UT_ASSERT_EQ(postcommit_deletes, 1);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	cluster_ko_shared_release_v2(&postcommit_owner);
}

UT_TEST(test_pending_drop_refuses_other_owner_and_changed_scope_without_touching_output)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		ClusterKoCompletionV2 *borrowed = NULL, *before;
		RelFileLocator locator;
		const char *reason;
		prepare_postcommit(true);
		/* Premature cleanup cannot cancel a still-live transaction. */
		cluster_ko_shared_postcommit_cleanup_v2();
		UT_ASSERT_EQ(completion_allocations, 1);
		CallXactCallbacks(XACT_EVENT_COMMIT);
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
		locator = postcommit_binding.identity.locator;
		switch (fault) {
		case 0:
			locator.relNumber++;
			break;
		case 1:
			CurrentResourceOwner = (ResourceOwner)2;
			break;
		case 2:
			CurTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 3:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 4:
			writer.claim.claim_sha256[0]++;
			break;
		case 5:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 6:
			CritSectionCount = 1;
			break;
		case 7:
			generation_race = true;
			break;
		case 8:
			borrowed = (ClusterKoCompletionV2 *)1;
			break;
		}
		before = borrowed;
		UT_ASSERT(!cluster_ko_shared_pending_drop_v2(locator, &borrowed));
		UT_ASSERT(borrowed == before);
		UT_ASSERT(!cluster_ko_shared_pending_drop_v2(locator, NULL));
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		CritSectionCount = 0;
		cluster_ko_shared_postcommit_cleanup_v2();
		cluster_ko_shared_postcommit_cleanup_v2();
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
		cluster_ko_shared_release_v2(&postcommit_owner);
	}
}

UT_TEST(test_pending_drop_rejects_ambiguous_original_native_completions)
{
	ClusterKoCompletionV2 *first, *second = NULL, *borrowed = NULL;
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	const char *reason;
	/* One-member barriers exercise the actual bounded completion allocator
	 * without inventing a second remote ACK in the original fixture. */
	first = prepare_native_structure_owner(true, &binding, wal, (ResourceOwner)1, false);
	UT_ASSERT(cluster_ko_shared_observe_space_v2(first, &binding, wal, sizeof(wal)));
	cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &second));
	UT_ASSERT(first != second && first->serial != second->serial);
	UT_ASSERT(cluster_ko_shared_observe_space_v2(second, &binding, wal, sizeof(wal)));
	CallXactCallbacks(XACT_EVENT_COMMIT);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
	UT_ASSERT_EQ(completion_allocations, 2);
	UT_ASSERT(!cluster_ko_shared_pending_drop_v2(binding.identity.locator, &borrowed));
	UT_ASSERT(borrowed == NULL);
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(first));
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(second));
	cluster_ko_shared_postcommit_cleanup_v2();
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	cluster_ko_shared_release_v2(&first);
	cluster_ko_shared_release_v2(&second);
}

UT_TEST(test_prepare_and_noncommit_events_never_retain_native_observation)
{
	const XactEvent events[] = { XACT_EVENT_PREPARE, XACT_EVENT_PRE_PREPARE, XACT_EVENT_PRE_COMMIT,
								 XACT_EVENT_ABORT, XACT_EVENT_PARALLEL_COMMIT };
	for (unsigned i = 0; i < lengthof(events); i++) {
		ClusterKoCompletionV2 *borrowed = NULL;
		const char *reason;
		prepare_postcommit(false); /* Native TRUNCATE can already have observed SPACE. */
		native_commit_active = true;
		CallXactCallbacks(events[i]);
		/* PrepareTransaction really uses these same two true arguments. */
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT(
			!cluster_ko_shared_pending_drop_v2(postcommit_binding.identity.locator, &borrowed));
		cluster_ko_shared_release_v2(&postcommit_owner);
	}
}

UT_TEST(test_native_drop_effect_is_once_only_after_original_top_commit)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion = prepare_native_structure(true, &binding, wal);
	ClusterKoCompletionV2 *borrowed = NULL;
	ClusterPiWritebackFactV2 offer, before;
	int reads = space_reads, requests = barrier_requests, syncs = sync_count;

	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(completion));
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
	UT_ASSERT(cluster_ko_shared_pending_drop_v2(binding.identity.locator, &borrowed));
	UT_ASSERT(borrowed == completion);
	memset(&before, 0xa5, sizeof(before));
	offer = before;
	UT_ASSERT(!cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT(memcmp(&offer, &before, sizeof(before)) == 0);
	UT_ASSERT(cluster_ko_shared_observe_drop_v2(borrowed));
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(borrowed));
	UT_ASSERT(!cluster_ko_shared_observe_truncate_v2(borrowed));
	UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT_EQ(offer.kind, CLUSTER_PI_WRITEBACK_STRUCTURE_OFFER_V2);
	UT_ASSERT_EQ(offer.proof.structural.durability_flags, 15);
	UT_ASSERT_EQ(offer.proof.structural.change.identity.action, CLUSTER_SPACE_WAL_TOMBSTONE);
	assert_structure_offer_codec(&offer);
	UT_ASSERT(memcmp(&offer.proof.structural.terminal.binding, &binding, sizeof(binding)) == 0);
	UT_ASSERT_EQ(offer.proof.structural.terminal.write_cut.binding_generation, 0);
	UT_ASSERT_EQ(offer.proof.structural.terminal.storage_cut.binding_generation, 0);
	cluster_ko_shared_postcommit_cleanup_v2();
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(borrowed));
	offer = before;
	UT_ASSERT(!cluster_ko_shared_structure_offer_v2(completion, 1, &offer));
	UT_ASSERT(memcmp(&offer, &before, sizeof(before)) == 0);
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(space_reads, reads);
	UT_ASSERT_EQ(barrier_requests, requests);
	UT_ASSERT_EQ(sync_count, syncs);
}

UT_TEST(test_native_drop_effect_refuses_wrong_lifetime_scope_or_handle)
{
	for (unsigned fault = 0; fault < 18; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *completion = prepare_native_structure(fault != 3, &binding, wal);
		ClusterKoCompletionV2 copy = *completion, *candidate = completion;
		ClusterKoSharedContext before[CLUSTER_KO_SHARED_CAPACITY];
		int pid = MyProcPid;

		if (fault != 4)
			UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
		if (fault != 0)
			xact_callback(fault == 1   ? XACT_EVENT_PREPARE
						  : fault == 2 ? XACT_EVENT_ABORT
									   : XACT_EVENT_COMMIT,
						  NULL);
		switch (fault) {
		case 5:
			CurrentResourceOwner = (ResourceOwner)2;
			break;
		case 6:
			CurTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 7:
			TopTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 8:
			MyProcPid++;
			break;
		case 9:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 10:
			writer.claim.claim_sha256[0]++;
			break;
		case 11:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 12:
			current_epoch++;
			break;
		case 13:
			CritSectionCount = 1;
			break;
		case 14:
			generation_race = true;
			break;
		case 15:
			cluster_ko_shared_postcommit_cleanup_v2();
			break;
		case 16:
			candidate = &copy;
			break;
		case 17:
			candidate = NULL;
			break;
		}
		memcpy(before, storage.contexts, sizeof(before));
		UT_ASSERT(!cluster_ko_shared_observe_drop_v2(candidate));
		UT_ASSERT(memcmp(storage.contexts, before, sizeof(before)) == 0);
		MyProcPid = pid;
		CurrentResourceOwner = CurTransactionResourceOwner = TopTransactionResourceOwner
			= (ResourceOwner)1;
		CritSectionCount = 0;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_drop_result_handoff_preserves_original_shared_obligation)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion = prepare_native_structure(true, &binding, wal), *old;
	ClusterPiWritebackFactV2 expected, actual;
	unsigned slot;
	uint64 original_serial = completion->serial, serial = 0;
	uint32 cursor = 0;
	const char *reason;
	int pid = MyProcPid, sends = send_calls, reads = space_reads, syncs = sync_count;

	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	UT_ASSERT(!cluster_ko_shared_structure_handoff_v2(&completion));
	UT_ASSERT(cluster_ko_shared_observe_drop_v2(completion));
	UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &expected));
	old = completion;
	UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
	slot = structure_owned_slot();
	UT_ASSERT(storage.contexts[slot].serial > original_serial);
	original_serial = storage.contexts[slot].serial;
	UT_ASSERT(completion == NULL);
	UT_ASSERT(!cluster_ko_shared_observe_drop_v2(old));
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(storage.contexts[slot].serial, original_serial);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, true, true, NULL);
	cluster_ko_shared_postcommit_cleanup_v2();
	exit_callback(0, (Datum)0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(strcmp(reason, "KO_SHARED_STRUCTURE_OWNED") == 0);
	MyProcPid = pid + 1;
	MyBackendType = B_BG_WRITER;
	UT_ASSERT(cluster_ko_shared_structure_offer_next_v2(&cursor, 1, &serial, &actual));
	UT_ASSERT_EQ(cursor, slot + 1);
	UT_ASSERT_EQ(serial, original_serial);
	UT_ASSERT(memcmp(&actual, &expected, sizeof(actual)) == 0);
	assert_structure_offer_codec(&actual);
	UT_ASSERT_EQ(send_calls, sends);
	UT_ASSERT_EQ(space_reads, reads);
	UT_ASSERT_EQ(sync_count, syncs);
	MyProcPid = pid;
}

static ClusterKoSharedMessageV2
structure_projection_setup(void)
{
	cluster_node_id = 0;
	reset_test();
	cluster_shared_config = true;
	MyBackendType = B_BG_WRITER;
	formation.membership.membership_state[2] = CLUSTER_MEMBER_MEMBER;
	formation.membership.last_admitted_incarnation[2] = 33;
	return shared_request(123, current_epoch);
}

static void
remote_structure_setup(bool drop)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *completion;
	cluster_node_id = 0;
	completion = prepare_native_structure(drop, &binding, wal);
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
	if (!drop)
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	if (drop)
		UT_ASSERT(cluster_ko_shared_observe_drop_v2(completion));
	UT_ASSERT(cluster_ko_shared_structure_offer_v2(completion, 1, &offered_structure));
	cluster_ko_shared_release_v2(&completion);
	UT_ASSERT_EQ(completion_allocations, 0);
	/* Add the third member to the authenticated-notice fixture's complete
	 * cut. This is not a claim that the preceding two-node KO used it. */
	formation.membership.membership_state[2] = CLUSTER_MEMBER_MEMBER;
	formation.membership.last_admitted_incarnation[2] = 33;
	offered_structure.proof.structural.ko = shared_request(123, current_epoch);
	offered_structure.proof.structural.ko.origin_node = 0;
	offered_structure.proof.structural.ko.origin_boot = 11;
	offered_structure.proof.structural.ko.peer_node = 1;
	offered_structure.proof.structural.ko.peer_boot = 22;
	assert_structure_offer_codec(&offered_structure);
	cluster_node_id = 1;
	writer.claim.identity.origin_node_id = 1;
	writer.claim.identity.origin_thread_id = 2;
	writer.claim.identity.origin_owner_incarnation = 22;
	MyBackendType = B_BG_WRITER;
	offer_notice_live = true;
}

UT_TEST(test_remote_structure_accept_preserves_responsibility_after_notice_and_exit)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		ClusterPageWalBindingV1 observed = { 0 };
		ClusterKoSharedMessageV2 projected = { 0 };
		ClusterPiWritebackFactV2 forbidden;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES] = { 0 }, expected[sizeof(wal)];
		uint32 cursor = 0;
		uint64 serial;
		const char *reason;
		int sends, syncs, reads;
		remote_structure_setup(drop);
		sends = send_calls;
		syncs = sync_count;
		reads = space_reads;
		UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
		serial = storage.contexts[0].serial;
		UT_ASSERT(serial != 0 && storage.contexts[0].used && storage.contexts[0].structure_owned);
		UT_ASSERT_EQ(storage.contexts[0].request.origin_node, 0);
		offer_notice_live = false;
		ko_shared_backend_exit(0, (Datum)0);
		UT_ASSERT(
			cluster_ko_shared_structure_observation_v2(0, serial, &observed, wal, sizeof(wal)));
		UT_ASSERT_EQ(memcmp(&observed, &offered_structure.proof.structural.terminal.binding,
							sizeof(observed)),
					 0);
		UT_ASSERT(cluster_space_structure_wal_encode(&offered_structure.proof.structural.change,
													 expected, sizeof(expected)));
		UT_ASSERT_EQ(memcmp(wal, expected, sizeof(wal)), 0);
		UT_ASSERT(cluster_ko_shared_structure_peer_v2(0, serial, 0, &projected));
		UT_ASSERT_EQ(projected.origin_node, 0);
		UT_ASSERT_EQ(projected.peer_node, 1); /* Origin is never its own peer. */
		UT_ASSERT(cluster_ko_shared_structure_peer_v2(0, serial, 2, &projected));
		UT_ASSERT_EQ(projected.origin_node, 0);
		UT_ASSERT_EQ(projected.peer_node, 2);
		UT_ASSERT(!cluster_ko_shared_structure_offer_next_v2(&cursor, 2, &serial, &forbidden));
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		UT_ASSERT_EQ(send_calls, sends);
		UT_ASSERT_EQ(sync_count, syncs);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
	cluster_node_id = 0;
}

UT_TEST(test_structure_page_scan_includes_local_single_member_and_imported_results)
{
	for (unsigned mode = 0; mode < 3; mode++) {
		ClusterPageWalBindingV1 binding, observed;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoShared before;
		uint32 cursor = 0;
		uint64 serial = 0;
		const char *reason;
		if (mode == 2) {
			remote_structure_setup(true);
			UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
			binding = offered_structure.proof.structural.terminal.binding;
		} else {
			ClusterKoCompletionV2 *completion
				= prepare_native_structure_owner(false, &binding, wal, (ResourceOwner)1, mode != 0);
			UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &binding, wal, sizeof(wal)));
			UT_ASSERT(cluster_ko_shared_observe_truncate_v2(completion));
			xact_callback(XACT_EVENT_COMMIT, NULL);
			UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&completion));
		}
		MyBackendType = B_CHECKPOINTER;
		/* All peer acceptance bits still leave local page work outstanding. */
		storage.contexts[0].structure_peers_accepted = UINT16_MAX;
		before = storage;
		UT_ASSERT(cluster_ko_shared_structure_next_v2(&cursor, &serial, &observed));
		UT_ASSERT_EQ(cursor, 1);
		UT_ASSERT_EQ(serial, before.contexts[0].serial);
		UT_ASSERT_EQ(memcmp(&observed, &binding, sizeof(binding)), 0);
		UT_ASSERT(!cluster_ko_shared_structure_next_v2(&cursor, &serial, &observed));
		UT_ASSERT_EQ(cursor, 1);
		UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		cluster_node_id = 0;
	}
}

UT_TEST(test_structure_page_scan_reaches_last_slot_and_skips_unowned_entries)
{
	ClusterPageWalBindingV1 observed, unchanged;
	ClusterKoShared before;
	uint32 cursor = 0;
	uint64 serial = 0;
	remote_structure_setup(false);
	UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
	for (uint32 i = 1; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		storage.contexts[i] = storage.contexts[0];
	for (uint32 i = 0; i < CLUSTER_KO_SHARED_CAPACITY - 1; i++) {
		switch (i % 4) {
		case 0:
			storage.contexts[i].used = false;
			break;
		case 1:
			storage.contexts[i].complete = false;
			break;
		case 2:
			storage.contexts[i].structure_owned = false;
			break;
		case 3:
			storage.contexts[i].serial = 0;
			break;
		}
	}
	before = storage;
	UT_ASSERT(cluster_ko_shared_structure_next_v2(&cursor, &serial, &observed));
	UT_ASSERT_EQ(cursor, CLUSTER_KO_SHARED_CAPACITY);
	UT_ASSERT_EQ(serial, before.contexts[CLUSTER_KO_SHARED_CAPACITY - 1].serial);
	unchanged = observed;
	UT_ASSERT(!cluster_ko_shared_structure_next_v2(&cursor, &serial, &observed));
	UT_ASSERT_EQ(cursor, CLUSTER_KO_SHARED_CAPACITY);
	UT_ASSERT_EQ(memcmp(&observed, &unchanged, sizeof(observed)), 0);
	UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
	cluster_node_id = 0;
}

UT_TEST(test_structure_page_scan_refuses_stale_cut_without_modifying_outputs)
{
	for (unsigned fault = 0; fault < 13; fault++) {
		ClusterPageWalBindingV1 observed, before;
		ClusterKoSharedContext owned;
		uint32 cursor = 0, saved;
		uint64 serial = 987;
		remote_structure_setup(false);
		UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
		owned = storage.contexts[0];
		switch (fault) {
		case 0:
			MyBackendType = B_BACKEND;
			break;
		case 1:
			MyBackendType = B_LMON;
			break;
		case 2:
			CurrentResourceOwner = NULL;
			break;
		case 3:
			CritSectionCount = 1;
			break;
		case 4:
			formation.membership.last_admitted_incarnation[0]++;
			break;
		case 5:
			formation.membership.membership_state[0] = CLUSTER_MEMBER_DEAD;
			break;
		case 6:
			current_epoch++;
			break;
		case 7:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 8:
			writer.claim.identity.storage_uuid[0]++;
			break;
		case 9:
			cap_ok = false;
			break;
		case 10:
			generation_race = true;
			break;
		case 11:
			cursor = CLUSTER_KO_SHARED_CAPACITY;
			break;
		case 12:
			cursor = UINT32_MAX;
			break;
		}
		saved = cursor;
		memset(&before, 0xa5, sizeof(before));
		observed = before;
		UT_ASSERT(!cluster_ko_shared_structure_next_v2(&cursor, &serial, &observed));
		UT_ASSERT(!cluster_ko_shared_structure_next_v2(NULL, &serial, &observed));
		UT_ASSERT(!cluster_ko_shared_structure_next_v2(&cursor, NULL, &observed));
		UT_ASSERT(!cluster_ko_shared_structure_next_v2(&cursor, &serial, NULL));
		UT_ASSERT_EQ(cursor, saved);
		UT_ASSERT_EQ(serial, 987);
		UT_ASSERT_EQ(memcmp(&observed, &before, sizeof(before)), 0);
		UT_ASSERT_EQ(memcmp(&storage.contexts[0], &owned, sizeof(owned)), 0);
		CritSectionCount = 0;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		cluster_node_id = 0;
	}
}


static void
structure_finish_setup(bool imported, bool single)
{
	cluster_node_id = 0;
	MyProcPid = 199;
	CritSectionCount = 0;
	TopTransactionResourceOwner = (ResourceOwner)1;
	if (imported) {
		remote_structure_setup(false);
		UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
	} else {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *owner
			= prepare_native_structure_owner(false, &binding, wal, (ResourceOwner)1, !single);
		UT_ASSERT(cluster_ko_shared_observe_space_v2(owner, &binding, wal, sizeof(wal)));
		UT_ASSERT(cluster_ko_shared_observe_truncate_v2(owner));
		xact_callback(XACT_EVENT_COMMIT, NULL);
		UT_ASSERT(cluster_ko_shared_structure_handoff_v2(&owner));
	}
	MyBackendType = B_CHECKPOINTER;
}

UT_TEST(test_structure_local_work_end_requires_complete_scan_and_peer_owner)
{
	for (unsigned mode = 0; mode < 3; mode++) {
		uint64 serial;
		ClusterKoSharedContext before;
		structure_finish_setup(mode == 2, mode == 1);
		serial = storage.contexts[0].serial;
		before = storage.contexts[0];
		if (mode == 0) {
			UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
						 CLUSTER_KO_STRUCTURE_PENDING);
			UT_ASSERT_EQ(relation_scan_calls, 0);
			UT_ASSERT_EQ(memcmp(&storage.contexts[0], &before, sizeof(before)), 0);
			/* This unit's completed-job boundary is checked by offer tests. */
			storage.contexts[0].structure_peers_accepted = 2;
		}
		relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
		relation_scan_advance = 128;
		UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
					 CLUSTER_KO_STRUCTURE_PROGRESS);
		UT_ASSERT_EQ(storage.contexts[0].structure_scan, 128);
		UT_ASSERT(storage.contexts[0].used);
		relation_scan_result = CLUSTER_PCM_PI_RELATION_PENDING;
		relation_scan_advance = 0;
		before = storage.contexts[0];
		UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
					 CLUSTER_KO_STRUCTURE_PENDING);
		UT_ASSERT_EQ(memcmp(&storage.contexts[0], &before, sizeof(before)), 0);
		relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
		relation_scan_advance = 64;
		UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
					 CLUSTER_KO_STRUCTURE_RELEASED);
		UT_ASSERT(!storage.contexts[0].used);
		UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
					 CLUSTER_KO_STRUCTURE_INVALID);
		cluster_node_id = 0;
	}
}

UT_TEST(test_structure_local_work_end_rejects_drift_and_invalid_scan)
{
	for (unsigned fault = 0; fault < 7; fault++) {
		ClusterKoSharedContext before;
		uint64 serial;
		structure_finish_setup(false, true);
		serial = storage.contexts[0].serial;
		relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
		relation_scan_advance = 64;
		switch (fault) {
		case 0:
			relation_scan_result = CLUSTER_PCM_PI_RELATION_INVALID;
			break;
		case 1:
			relation_scan_epoch_drift = true;
			break;
		case 2:
			relation_scan_slot_drift = true;
			break;
		case 3:
			serial++;
			break;
		case 4:
			CurrentResourceOwner = NULL;
			break;
		case 5:
			relation_gate_ok = false;
			break;
		case 6:
			relation_scan_freeze_drift = true;
			break;
		}
		before = storage.contexts[0];
		UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
					 CLUSTER_KO_STRUCTURE_INVALID);
		if (fault == 2)
			before.serial++;
		UT_ASSERT_EQ(memcmp(&storage.contexts[0], &before, sizeof(before)), 0);
		UT_ASSERT_EQ(storage.contexts[0].structure_scan, 0);
		cluster_node_id = 0;
	}
}

UT_TEST(test_structure_local_work_end_restarts_prefix_after_gate_generation_change)
{
	uint64 serial;
	structure_finish_setup(false, true);
	serial = storage.contexts[0].serial;
	relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
	relation_scan_advance = 128;
	UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
				 CLUSTER_KO_STRUCTURE_PROGRESS);
	relation_gate_freeze++;
	relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
	UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
				 CLUSTER_KO_STRUCTURE_PROGRESS);
	UT_ASSERT(storage.contexts[0].used);
	UT_ASSERT_EQ(storage.contexts[0].structure_scan, 0);
	UT_ASSERT_EQ(relation_scan_calls, 1);
	UT_ASSERT_EQ(cluster_ko_shared_structure_finish_local_v2(0, serial),
				 CLUSTER_KO_STRUCTURE_RELEASED);
	cluster_node_id = 0;
}

UT_TEST(test_remote_structure_accept_is_idempotent_and_never_overwrites_conflict)
{
	ClusterKoShared before;
	remote_structure_setup(false);
	UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
	before = storage;
	UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
	UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
	offered_structure.proof.structural.terminal.binding.record_crc++;
	UT_ASSERT(!cluster_ko_shared_structure_accept_v2(offer_notice, 0));
	UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
	cluster_node_id = 0;
}

UT_TEST(test_remote_structure_accept_full_and_stale_cut_preserve_every_slot)
{
	for (unsigned fault = 0; fault < 12; fault++) {
		ClusterKoShared before;
		remote_structure_setup(false);
		switch (fault) {
		case 0:
			offer_notice_live = false;
			break;
		case 1:
			CurrentResourceOwner = NULL;
			break;
		case 2:
			MyBackendType = B_LMON;
			break;
		case 3:
			CritSectionCount++;
			break;
		case 4:
			current_epoch++;
			break;
		case 5:
			formation.membership.last_admitted_incarnation[0]++;
			break;
		case 6:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 7:
			cap_ok = false;
			break;
		case 8:
			generation_race = true;
			break;
		case 9:
			for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
				storage.contexts[i].used = true;
				storage.contexts[i].serial = i + 1;
			}
			break;
		case 10:
			storage.context_serial = UINT64_MAX;
			break;
		case 11:
			offered_structure.kind = CLUSTER_PI_WRITEBACK_STRUCTURAL_V2;
			break;
		}
		before = storage;
		UT_ASSERT(!cluster_ko_shared_structure_accept_v2(offer_notice, 0));
		UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
		CritSectionCount = 0;
	}
	cluster_node_id = 0;
}

UT_TEST(test_remote_structure_observation_rechecks_cut_and_exact_lifetime)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterKoShared before;
		ClusterPageWalBindingV1 observed, saved;
		ClusterKoSharedMessageV2 projected, original;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], original_wal[sizeof(wal)];
		uint64 serial;
		remote_structure_setup(false);
		UT_ASSERT(cluster_ko_shared_structure_accept_v2(offer_notice, 0));
		serial = storage.contexts[0].serial;
		if (fault == 0)
			current_epoch++;
		if (fault == 1)
			formation.membership.last_admitted_incarnation[2]++;
		if (fault == 2)
			serial++;
		if (fault == 3)
			writer.claim.identity.origin_owner_incarnation++;
		if (fault == 4)
			cap_ok = false;
		before = storage;
		memset(&saved, 0x5a, sizeof(saved));
		observed = saved;
		memset(original_wal, 0x5a, sizeof(original_wal));
		memcpy(wal, original_wal, sizeof(wal));
		memset(&original, 0x5a, sizeof(original));
		projected = original;
		UT_ASSERT(
			!cluster_ko_shared_structure_observation_v2(0, serial, &observed, wal, sizeof(wal)));
		UT_ASSERT(!cluster_ko_shared_structure_peer_v2(0, serial, 2, &projected));
		UT_ASSERT_EQ(memcmp(&storage, &before, sizeof(storage)), 0);
		UT_ASSERT_EQ(memcmp(&observed, &saved, sizeof(saved)), 0);
		UT_ASSERT_EQ(memcmp(wal, original_wal, sizeof(wal)), 0);
		UT_ASSERT_EQ(memcmp(&projected, &original, sizeof(original)), 0);
	}
	cluster_node_id = 0;
}

UT_TEST(test_structure_projection_keeps_original_cut_and_origin_route)
{
	ClusterKoSharedMessageV2 request = structure_projection_setup(), result, expected;
	ClusterKoShared before = storage;
	uint8 original_bytes[CLUSTER_KO_SHARED_V2_BYTES], projected_bytes[sizeof(original_bytes)];

	UT_ASSERT(cluster_ko_shared_peer_projection_v2(&request, 2, &result));
	expected = request;
	expected.peer_node = 2;
	expected.peer_boot = 33;
	UT_ASSERT(memcmp(&expected, &result, sizeof(result)) == 0);
	UT_ASSERT(cluster_ko_shared_encode_v2(&request, original_bytes, sizeof(original_bytes)));
	UT_ASSERT(cluster_ko_shared_encode_v2(&result, projected_bytes, sizeof(projected_bytes)));
	/* Only the actual peer coordinates change; the complete original KO
	 * batch, old segment and canonical membership digest stay immutable. */
	for (unsigned i = 0; i < sizeof(original_bytes); i++)
		if ((i < 40 || i >= 48) && (i < 110 || i >= 112))
			UT_ASSERT_EQ(original_bytes[i], projected_bytes[i]);
	UT_ASSERT(cluster_ko_shared_peer_projection_v2(&request, 1, &result));
	UT_ASSERT(memcmp(&request, &result, sizeof(result)) == 0);
	UT_ASSERT_EQ(space_reads + flush_count + sync_count + drop_count + send_calls, 0);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT(memcmp(&before, &storage, sizeof(storage)) == 0);
}

UT_TEST(test_structure_projection_preserves_origin_endpoint_and_local_role)
{
	ClusterKoSharedMessageV2 request = structure_projection_setup(), result;
	cluster_node_id = 1;
	writer.claim.identity.origin_node_id = 1;
	writer.claim.identity.origin_owner_incarnation = 22;
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT(cluster_ko_shared_peer_projection_v2(&request, 2, &result));
	UT_ASSERT_EQ(result.origin_node, 1);
	UT_ASSERT_EQ(result.origin_boot, 22);
	UT_ASSERT_EQ(result.peer_node, 2);
	UT_ASSERT_EQ(result.peer_boot, 33);
	UT_ASSERT(cluster_ko_shared_peer_projection_v2(&request, 0, &result));
	UT_ASSERT(memcmp(&request, &result, sizeof(result)) == 0);
	cluster_node_id = 0;
}

UT_TEST(test_structure_projection_refuses_changed_cut_capability_and_wrong_actor)
{
	for (unsigned fault = 0; fault < 27; fault++) {
		ClusterKoSharedMessageV2 request = structure_projection_setup(), output, before;
		int32 target = 2;
		switch (fault) {
		case 0:
			request.origin_boot++;
			break;
		case 1:
			request.peer_boot++;
			break;
		case 2:
			request.epoch++;
			break;
		case 3:
			request.key.system_identifier++;
			break;
		case 4:
			request.key.database_incarnation++;
			break;
		case 5:
			request.key.storage_uuid[1]++;
			break;
		case 6:
			request.member_digest[0] ^= 1;
			break;
		case 7:
			cap_missing_peer = 1;
			break;
		case 8:
			cap_missing_peer = 2;
			break;
		case 9:
			cap_zero_peer = 1;
			break;
		case 10:
			cap_zero_peer = 2;
			break;
		case 11:
			cap_change_cut_peer = 2;
			break;
		case 12:
			generation_race = true;
			break;
		case 13:
			formation.membership.last_admitted_incarnation[2]++;
			break;
		case 14:
			formation.membership.membership_state[2] = CLUSTER_MEMBER_DEAD;
			break;
		case 15:
			capture_ok = false;
			break;
		case 16:
			target = 0;
			break;
		case 17:
			target = -1;
			break;
		case 18:
			target = CLUSTER_KO_SHARED_NODE_LIMIT;
			break;
		case 19:
			MyBackendType = B_BACKEND;
			break;
		case 20:
			MyBackendType = B_LMON;
			break;
		case 21:
			CurrentResourceOwner = NULL;
			break;
		case 22:
			CritSectionCount = 1;
			break;
		case 23:
			cluster_shared_config = false;
			break;
		case 24:
			request.verb = CLUSTER_KO_SHARED_ACK;
			request.status = CLUSTER_KO_SHARED_DONE;
			break;
		case 25:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 26:
			cluster_node_id = 2;
			writer.claim.identity.origin_node_id = 2;
			writer.claim.identity.origin_owner_incarnation = 33;
			target = 0;
			break;
		}
		memset(&before, 0xa5, sizeof(before));
		output = before;
		UT_ASSERT(!cluster_ko_shared_peer_projection_v2(&request, target, &output));
		UT_ASSERT(memcmp(&output, &before, sizeof(output)) == 0);
		UT_ASSERT_EQ(space_reads + flush_count + sync_count + drop_count + send_calls, 0);
		UT_ASSERT_EQ(completion_allocations, 0);
		CritSectionCount = 0;
		cluster_node_id = 0;
	}
	UT_ASSERT(!cluster_ko_shared_peer_projection_v2(NULL, 1, NULL));
}

UT_TEST(test_structural_cut_query_accepts_each_current_member_without_authority)
{
	for (int local = 0; local < 3; local++) {
		ClusterKoSharedMessageV2 request = structure_projection_setup();
		ClusterKoShared before = storage;
		cluster_node_id = local;
		writer.claim.identity.origin_node_id = local;
		writer.claim.identity.origin_owner_incarnation = (local + 1) * 11;
		UT_ASSERT(cluster_ko_shared_cut_current_v2(&request));
		UT_ASSERT(memcmp(&before, &storage, sizeof(storage)) == 0);
		UT_ASSERT_EQ(space_reads + flush_count + sync_count + drop_count + send_calls, 0);
		UT_ASSERT_EQ(completion_allocations, 0);
		/* A third member may inspect the cut, but not consume the KO request. */
		if (local == 2)
			UT_ASSERT(!ko_shared_control_current(&request));
	}
	cluster_node_id = 0;
}

UT_TEST(test_structural_cut_query_refuses_wire_only_nodes_before_sampling)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ClusterKoSharedMessageV2 request = structure_projection_setup();
		uint8 wire[CLUSTER_KO_SHARED_V2_BYTES];
		int node = fault % 2 == 0 ? CLUSTER_KO_SHARED_NODE_LIMIT : 127;
		if (fault < 2)
			request.origin_node = node;
		else
			request.peer_node = node;
		request.members[node / 8] |= 1u << (node % 8);
		UT_ASSERT(cluster_ko_shared_encode_v2(&request, wire, sizeof(wire)));
		cut_writer_samples = 0;
		UT_ASSERT(!cluster_ko_shared_cut_current_v2(&request));
		UT_ASSERT_EQ(cut_writer_samples, 0);
	}
}

UT_TEST(test_structural_cut_query_rejects_changed_identity_or_sample)
{
	for (unsigned fault = 0; fault < 24; fault++) {
		ClusterKoSharedMessageV2 request = structure_projection_setup(), before;
		cluster_node_id = 2;
		writer.claim.identity.origin_node_id = 2;
		writer.claim.identity.origin_owner_incarnation = 33;
		cut_writer_samples = 0;
		switch (fault) {
		case 0:
			request.origin_boot++;
			break;
		case 1:
			request.peer_boot++;
			break;
		case 2:
			request.epoch++;
			break;
		case 3:
			request.key.system_identifier++;
			break;
		case 4:
			request.key.database_incarnation++;
			break;
		case 5:
			request.key.storage_uuid[0]++;
			break;
		case 6:
			request.member_digest[0] ^= 1;
			break;
		case 7:
			formation.membership.membership_state[2] = CLUSTER_MEMBER_DEAD;
			break;
		case 8:
			formation.membership.last_admitted_incarnation[2]++;
			break;
		case 9:
			cap_missing_peer = 0;
			break;
		case 10:
			cap_missing_peer = 1;
			break;
		case 11:
			cap_zero_peer = 0;
			break;
		case 12:
			cap_zero_peer = 1;
			break;
		case 13:
			cap_change_cut_peer = 0;
			break;
		case 14:
			generation_race = true;
			break;
		case 15:
			capture_ok = false;
			break;
		case 16:
			cluster_shared_config = false;
			break;
		case 17:
			cluster_enabled = false;
			break;
		case 18:
			request.verb = CLUSTER_KO_SHARED_ACK;
			request.status = CLUSTER_KO_SHARED_DONE;
			break;
		case 19:
			cut_writer_change_at = 2;
			break;
		case 20:
			cut_cap_change_peer = 0;
			break;
		case 21:
			cut_cap_change_peer = 1;
			break;
		case 22:
			request.members[0] ^= 4;
			break;
		case 23:
			writer.claim.identity.origin_node_id = 1;
			break;
		}
		before = request;
		UT_ASSERT(!cluster_ko_shared_cut_current_v2(&request));
		UT_ASSERT(memcmp(&request, &before, sizeof(request)) == 0);
		UT_ASSERT_EQ(space_reads + flush_count + sync_count + drop_count + send_calls, 0);
		cluster_node_id = 0;
	}
	UT_ASSERT(!cluster_ko_shared_cut_current_v2(NULL));
}

/* Allocation-backed continuation is an original KO owner, not an effect
 * certificate. The active 64 slots remain the execution boundary. */

UT_TEST(test_native_committed_seventy_two_owners_survive_full_background_region)
{
	for (unsigned automatic = 0; automatic < 2; automatic++)
		for (unsigned drop = 0; drop < 2; drop++) {
			ClusterKoCompletionV2 *owners[72] = { 0 }, *template_owner;
			bool seen[72] = { false };
			ClusterPageWalBindingV1 binding, observed, expected[72];
			ClusterSpaceStructureChange change;
			uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES],
				records[72][CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
			const char *reason;
			const bool retained = automatic && drop;
			template_owner = prepare_native_structure(drop, &binding, wal);
			UT_ASSERT(cluster_space_structure_wal_decode(wal, sizeof(wal), &change));
			cluster_ko_shared_release_v2(&template_owner);
			multiple_barriers = true;
			allocated_batch = last_shared_request.batch_id;
			for (unsigned i = 0; i < lengthof(owners); i++) {
				RelFileLocator locator = space_identity.key.locator;
				locator.relNumber = 1000 + i;
				space_identity.key.locator = locator;
				cluster_ko_flush_and_wait_ack(locator, RELPERSISTENCE_PERMANENT);
				UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key,
													 space_identity.incarnation, &owners[i]));
				change.identity.expected.key.locator = change.identity.result.key.locator = locator;
				change.reservation.before.identity.key.locator
					= change.reservation.result.identity.key.locator = locator;
				UT_ASSERT(
					cluster_space_structure_wal_encode(&change, records[i], sizeof(records[i])));
				expected[i] = binding;
				expected[i].identity.locator = locator;
				UT_ASSERT(cluster_ko_shared_observe_space_v2(owners[i], &expected[i], records[i],
															 sizeof(records[i])));
				if (!drop)
					UT_ASSERT(cluster_ko_shared_observe_truncate_v2(owners[i]));
			}
			for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
				storage.contexts[i].used = true;
				storage.contexts[i].pid = MyProcPid + 1;
			}
			if (automatic) {
				postcommit_owner = owners[0];
				postcommit_binding = expected[0];
				memcpy(postcommit_wal, records[0], sizeof(postcommit_wal));
				postcommit_drop = drop;
				postcommit_error = postcommit_scope_changed = postcommit_callback_error = false;
				postcommit_native_count = lengthof(owners);
				postcommit_deletes = postcommit_phases = 0;
				postcommit_storage_consumer = NULL;
				native_commit_active = true;
				run_native_postcommit();
				UT_ASSERT_EQ(storage.native_waiting, lengthof(owners));
				UT_ASSERT_EQ(completion_allocations, 0);
				postcommit_native_count = 1;
			} else {
				xact_callback(XACT_EVENT_COMMIT, NULL);
				for (unsigned i = 0; i < lengthof(owners); i++) {
					UT_ASSERT(native_handoff_after_buffers(&owners[i]));
					UT_ASSERT(owners[i] == NULL);
				}
			}
			cluster_ko_shared_postcommit_cleanup_v2();
			exit_callback(0, (Datum)0);
			UT_ASSERT_EQ(completion_allocations, 0);
			MyBackendType = B_CHECKPOINTER;
			native_commit_active = true; /* This is the legacy structural owner. */
			ko_exit_registered = false;
			exit_callback = NULL; /* A fresh checkpointer has no prior native barrier. */
			UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PENDING);
			memset(storage.contexts, 0,
				   sizeof(storage.contexts)); /* Release the fixture's unrelated owners. */
			UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason),
				retained ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_PENDING);
			if (retained)
				UT_ASSERT(strcmp(reason, "KO_SHARED_COMMITTED_RECOVERY_REQUIRED") == 0);
			for (unsigned n = 0; n < lengthof(owners); n++) {
				uint32 i;
				const ClusterKoSharedContext *completed;
				if (n == 1) {
					ClusterKoCompletionV2 *arrival = NULL;
					ClusterPageWalBindingV1 next = binding;
					/* An independent committed arrival cannot preempt this batch. */
					MyBackendType = B_BACKEND;
					space_identity.key.locator.relNumber = 2000;
					cluster_ko_flush_and_wait_ack(space_identity.key.locator,
												  RELPERSISTENCE_PERMANENT);
					UT_ASSERT(cluster_ko_shared_claim_v2(&space_identity.key,
														 space_identity.incarnation, &arrival));
					next.identity.locator = space_identity.key.locator;
					change.identity.expected.key.locator = change.identity.result.key.locator
						= space_identity.key.locator;
					change.reservation.before.identity.key.locator
						= change.reservation.result.identity.key.locator
						= space_identity.key.locator;
					UT_ASSERT(cluster_space_structure_wal_encode(&change, wal, sizeof(wal)));
					UT_ASSERT(cluster_ko_shared_observe_space_v2(arrival, &next, wal, sizeof(wal)));
					if (!drop)
						UT_ASSERT(cluster_ko_shared_observe_truncate_v2(arrival));
					xact_callback(XACT_EVENT_COMMIT, NULL);
					UT_ASSERT(native_handoff_after_buffers(&arrival));
					MyBackendType = B_CHECKPOINTER;
				}
				UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(),
					retained ? CLUSTER_KO_STRUCTURE_INVALID : CLUSTER_KO_STRUCTURE_PROGRESS);
				if (retained) {
					ClusterKoNativeContinuation *failed;
					UT_ASSERT(DsaPointerIsValid(storage.native_failed));
					failed = dsa_get_address(ko_native_area, storage.native_failed);
					UT_ASSERT(failed->recovery_required && !failed->buffers_released
						&& !failed->predelete_ready && !failed->context.v3);
					UT_ASSERT(!storage.contexts[0].used);
					completed = &failed->context;
				} else
					completed = &storage.contexts[0];
				i = completed->terminal.identity.locator.relNumber - 1000;
				UT_ASSERT(i < lengthof(owners));
				if (i < lengthof(owners)) {
					UT_ASSERT(!seen[i]);
					seen[i] = true;
					UT_ASSERT(memcmp(&completed->terminal, &expected[i], sizeof(binding))
							  == 0);
					UT_ASSERT(memcmp(completed->structure, records[i], sizeof(wal)) == 0);
				}
				/* An undurable DROP must not be visible to any receipt consumer. */
				UT_ASSERT_EQ(cluster_ko_shared_structure_observation_v2(
								 0, storage.contexts[0].serial, &observed, wal, sizeof(wal)),
							 !drop);
				memset(
					storage.contexts, 0,
					sizeof(storage.contexts)); /* Physical/page consumer is a separate boundary. */
			}
			for (unsigned i = 0; i < lengthof(owners); i++)
				UT_ASSERT(seen[i]);
			UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
			UT_ASSERT_EQ(storage.contexts[0].terminal.identity.locator.relNumber, 2000);
			memset(storage.contexts, 0, sizeof(storage.contexts));
			UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_RELEASED);
			UT_ASSERT_EQ(native_allocated, retained ? lengthof(owners) : 0);
			UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason),
				retained ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_READY);
			if (retained) {
				unsigned count = 0;
				for (dsa_pointer at = storage.native_failed; DsaPointerIsValid(at);) {
					ClusterKoNativeContinuation *failed = dsa_get_address(ko_native_area, at);
					UT_ASSERT(failed->recovery_required);
					UT_ASSERT(++count <= lengthof(owners));
					if (count > lengthof(owners))
						break;
					at = failed->next;
				}
				UT_ASSERT_EQ(count, lengthof(owners));
				UT_ASSERT_EQ(storage.native_waiting, 0);
			}
			UT_ASSERT(exit_callback != NULL);
			{
				unsigned detached = native_detaches, released = native_releases;
				exit_callback(0, (Datum)0);
				UT_ASSERT_EQ(native_detaches, detached + 1);
				UT_ASSERT_EQ(native_releases, released + 1);
				UT_ASSERT(ko_native_area == NULL);
			}
			/* End only this isolated fixture; retained work is not retired by
			 * any successful product recovery in this negative cell. */
			if (retained)
				native_fixture_shared_memory_end();
		}
}

UT_TEST(test_native_continuation_refuses_uncommitted_or_foreign_owner)
{
	for (unsigned fault = 0; fault < 7; fault++) {
		ClusterPageWalBindingV1 binding;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		ClusterKoCompletionV2 *owner = prepare_native_structure(true, &binding, wal), *before;
		ClusterKoCompletionV2 copied;
		if (fault != 0)
			UT_ASSERT(cluster_ko_shared_observe_space_v2(owner, &binding, wal, sizeof(wal)));
		if (fault != 1)
			xact_callback(fault == 2 ? XACT_EVENT_PREPARE : XACT_EVENT_COMMIT, NULL);
		if (fault == 3)
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
		if (fault == 4)
			CritSectionCount = 1;
		if (fault == 5) {
			copied = *owner;
			owner = &copied;
		}
		if (fault == 6)
			MyBackendType = B_CHECKPOINTER;
		before = owner;
		UT_ASSERT(!cluster_ko_shared_native_handoff_v2(&owner));
		UT_ASSERT(owner == before);
		CritSectionCount = 0;
		MyBackendType = B_BACKEND;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_native_autovacuum_truncate_keeps_its_committed_continuation)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *owner = prepare_native_structure(false, &binding, wal);
	bool moved;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(owner, &binding, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_truncate_v2(owner));
	MyBackendType = B_AUTOVAC_WORKER;
	xact_callback(XACT_EVENT_COMMIT, NULL);
	moved = cluster_ko_shared_native_handoff_v2(&owner);
	UT_ASSERT(moved);
	if (moved) {
		UT_ASSERT(owner == NULL);
		MyBackendType = B_CHECKPOINTER;
		native_commit_active = true; /* This is the legacy structural owner. */
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
		UT_ASSERT(!storage.contexts[0].structure_drop_pending);
	} else
		cluster_ko_shared_release_v2(&owner);
	UT_ASSERT_EQ(native_allocated, 0);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_native_continuation_allocation_failure_precedes_space_and_cleans_owner)
{
	volatile bool caught = false;
	reset_test();
	cluster_shared_config = drive_shared_ack = true;
	native_alloc_fail = expecting_error = true;
	PG_TRY();
	{
		cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_OUT_OF_MEMORY);
	UT_ASSERT_EQ(native_allocate_calls, 1);
	UT_ASSERT_EQ(native_allocated, 0);
	UT_ASSERT(ko_completions != NULL && !ko_completions->space_observed);
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!storage.contexts[i].used);
}

UT_TEST(test_native_continuation_retains_stale_commit_but_cannot_serve_it)
{
	ClusterPageWalBindingV1 binding;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterKoCompletionV2 *owner = prepare_native_structure(true, &binding, wal), *old;
	const char *reason;
	UT_ASSERT(cluster_ko_shared_observe_space_v2(owner, &binding, wal, sizeof(wal)));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	current_epoch++;
	old = owner;
	UT_ASSERT(native_handoff_after_buffers(&owner));
	UT_ASSERT(owner == NULL);
	UT_ASSERT(!cluster_ko_shared_native_handoff_v2(&old));
	MyBackendType = B_CHECKPOINTER;
	native_commit_active = true; /* This is the legacy structural owner. */
	for (unsigned attempt = 0; attempt < 3; attempt++) {
		UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(),
					 attempt == 0 ? CLUSTER_KO_STRUCTURE_INVALID : CLUSTER_KO_STRUCTURE_RELEASED);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
		UT_ASSERT(!storage.contexts[0].used);
	}
	current_epoch--;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_RELEASED);
	UT_ASSERT_EQ(native_allocated, 1);
	native_fixture_shared_memory_end();
}


/* The storage consumer is an explicit boundary here. Its real fd/fsync
 * failure matrix remains in the storage owner's tests before activation. */
static uint32
prepare_promoted_drop(ClusterPageWalBindingV1 *binding, uint8 *wal)
{
	ClusterKoCompletionV2 *owner = prepare_native_structure(true, binding, wal);
	if (!cluster_ko_shared_observe_space_v2(owner, binding, wal, CLUSTER_SPACE_STRUCTURE_WAL_BYTES))
		abort();
	xact_callback(XACT_EVENT_COMMIT, NULL);
	if (!native_handoff_after_buffers(&owner))
		abort();
	MyBackendType = B_CHECKPOINTER;
	native_commit_active = true; /* This is the legacy structural owner. */
	if (cluster_ko_shared_native_promote_v2() != CLUSTER_KO_STRUCTURE_PROGRESS)
		abort();
	for (uint32 i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		if (storage.contexts[i].used && storage.contexts[i].structure_drop_pending)
			return i;
	abort();
}

UT_TEST(test_drop_work_preserves_same_storage_state_until_exact_finish)
{
	ClusterPageWalBindingV1 terminal, observed;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], readback[sizeof(wal)];
	uint32 slot = prepare_promoted_drop(&terminal, wal), cursor = slot;
	ClusterKoDropWorkV2 *work = NULL, *again = NULL;
	uint64 *state;
	const char *reason;
	uint64 serial = storage.contexts[slot].serial;
	UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 4 * sizeof(uint64), &work));
	UT_ASSERT_EQ(cursor, slot + 1);
	state = cluster_ko_shared_drop_work_state_v2(work, 4 * sizeof(uint64));
	UT_ASSERT(state != NULL);
	UT_ASSERT_EQ(state[0], 0);
	state[0] = 7;
	state[1] = 810; /* Original fd/stage carrier, not an effect. */
	resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	UT_ASSERT(cluster_ko_shared_drop_work_revalidate_v2(work));
	UT_ASSERT(cluster_ko_shared_drop_work_read_v2(work, &observed, readback, sizeof(readback)));
	UT_ASSERT(memcmp(&observed, &terminal, sizeof(terminal)) == 0);
	UT_ASSERT(memcmp(wal, readback, sizeof(wal)) == 0);
	UT_ASSERT(!cluster_ko_shared_structure_observation_v2(slot, serial, &observed, readback,
														  sizeof(readback)));
	cursor = slot;
	UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 4 * sizeof(uint64), &again));
	UT_ASSERT(again == work);
	UT_ASSERT(cluster_ko_shared_drop_work_state_v2(again, 4 * sizeof(uint64)) == state);
	UT_ASSERT_EQ(state[1], 810);
	UT_ASSERT(cluster_ko_shared_drop_work_state_v2(work, sizeof(uint64)) == NULL);
	/* Only the original durable storage-success branch may call this API. */
	UT_ASSERT(cluster_ko_shared_drop_work_finish_v2(&work));
	UT_ASSERT(work == NULL);
	UT_ASSERT(!cluster_ko_shared_drop_work_finish_v2(&again));
	UT_ASSERT(cluster_ko_shared_structure_observation_v2(slot, serial, &observed, readback,
														 sizeof(readback)));
	UT_ASSERT(storage.contexts[slot].used && storage.contexts[slot].structure_owned);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT_EQ(completion_allocations, 0);
}

UT_TEST(test_drop_work_rejects_owner_and_full_cut_drift_without_losing_progress)
{
	for (unsigned bad = 0; bad < 12; bad++) {
		ClusterPageWalBindingV1 terminal, observed, sentinel;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], readback[sizeof(wal)];
		uint32 slot = prepare_promoted_drop(&terminal, wal), cursor = slot;
		ClusterKoDropWorkV2 *work = NULL, *saved;
		ClusterKoSharedContext before;
		ClusterWalSourceRef source = writer;
		uint64 epoch = current_epoch;
		int pid = MyProcPid;
		ResourceOwner owner = CurrentResourceOwner;
		UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &work));
		before = storage.contexts[slot];
		saved = work;
		switch (bad) {
		case 0:
			CurrentResourceOwner = (ResourceOwner)2;
			break;
		case 1:
			MyProcPid++;
			break;
		case 2:
			MyBackendType = B_BG_WRITER;
			break;
		case 3:
			CritSectionCount = 1;
			break;
		case 4:
			current_epoch++;
			break;
		case 5:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 6:
			writer.claim.database_incarnation++;
			break;
		case 7:
			storage.contexts[slot].serial++;
			break;
		case 8:
			storage.contexts[slot].structure_drop_pending = false;
			break;
		case 9:
			storage.contexts[slot].drop_executor_pid++;
			break;
		case 10:
			storage.contexts[slot].terminal.record_start++;
			break;
		case 11:
			storage.contexts[slot].request.members[0] ^= 4;
			break;
		}
		memset(&observed, 0xa5, sizeof(observed));
		sentinel = observed;
		memset(readback, 0xa5, sizeof(readback));
		UT_ASSERT(
			!cluster_ko_shared_drop_work_read_v2(work, &observed, readback, sizeof(readback)));
		UT_ASSERT(memcmp(&observed, &sentinel, sizeof(observed)) == 0);
		for (Size i = 0; i < sizeof(readback); i++)
			UT_ASSERT_EQ(readback[i], 0xa5);
		UT_ASSERT(!cluster_ko_shared_drop_work_finish_v2(&work));
		UT_ASSERT(work == saved);
		MyProcPid = pid;
		MyBackendType = B_CHECKPOINTER;
		CurrentResourceOwner = owner;
		CritSectionCount = 0;
		current_epoch = epoch;
		writer = source;
		storage.contexts[slot] = before;
		UT_ASSERT(cluster_ko_shared_drop_work_finish_v2(&work));
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_drop_work_exit_and_slot_reuse_never_adopt_unknown_physical_progress)
{
	ClusterPageWalBindingV1 terminal;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	uint32 slot = prepare_promoted_drop(&terminal, wal), cursor = slot;
	ClusterKoDropWorkV2 *work = NULL, *other = NULL, copy, *fake;
	ClusterKoSharedContext before;
	int pid = MyProcPid;
	UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &work));
	before = storage.contexts[slot];
	copy = *work;
	fake = &copy;
	UT_ASSERT(!cluster_ko_shared_drop_work_finish_v2(&fake));
	MyProcPid++;
	cursor = slot;
	UT_ASSERT(!cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &other));
	UT_ASSERT_EQ(cursor, slot);
	UT_ASSERT(other == NULL);
	MyProcPid = pid;
	exit_callback(0, (Datum)0);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT(memcmp(&before, &storage.contexts[slot], sizeof(before)) == 0);
	MyProcPid++;
	cursor = slot;
	UT_ASSERT(!cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &other));
	UT_ASSERT(!cluster_ko_shared_drop_work_finish_v2(&work));
	UT_ASSERT(storage.contexts[slot].structure_drop_pending);
	MyProcPid = pid;
}


UT_TEST(test_drop_work_bounded_scan_continues_after_a_retained_storage_failure)
{
	ClusterPageWalBindingV1 terminal, next;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	uint32 first = prepare_promoted_drop(&terminal, wal), cursor = first;
	ClusterKoCompletionV2 *completion = NULL;
	ClusterKoDropWorkV2 *one = NULL, *two = NULL;
	ClusterSpaceStructureChange change;
	uint64 *state;
	uint32 second;
	UT_ASSERT(cluster_space_structure_wal_decode(wal, sizeof(wal), &change));
	MyBackendType = B_BACKEND;
	multiple_barriers = true;
	allocated_batch = last_shared_request.batch_id;
	space_identity.key.locator.relNumber++;
	cluster_ko_flush_and_wait_ack(space_identity.key.locator, RELPERSISTENCE_PERMANENT);
	UT_ASSERT(
		cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &completion));
	change.identity.expected.key.locator = change.identity.result.key.locator
		= space_identity.key.locator;
	change.reservation.before.identity.key.locator = change.reservation.result.identity.key.locator
		= space_identity.key.locator;
	next = terminal;
	next.identity.locator = space_identity.key.locator;
	UT_ASSERT(cluster_space_structure_wal_encode(&change, wal, sizeof(wal)));
	UT_ASSERT(cluster_ko_shared_observe_space_v2(completion, &next, wal, sizeof(wal)));
	xact_callback(XACT_EVENT_COMMIT, NULL);
	UT_ASSERT(native_handoff_after_buffers(&completion));
	MyBackendType = B_CHECKPOINTER;
	UT_ASSERT_EQ(cluster_ko_shared_native_promote_v2(), CLUSTER_KO_STRUCTURE_PROGRESS);
	UT_ASSERT(!cluster_ko_shared_drop_work_begin_v2(&cursor, 0, &one));
	UT_ASSERT(!cluster_ko_shared_drop_work_begin_v2(&cursor, MaxAllocSize, &one));
	UT_ASSERT_EQ(cursor, first);
	UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &one));
	state = cluster_ko_shared_drop_work_state_v2(one, 16);
	UT_ASSERT(state != NULL);
	state[0] = 314; /* Retained first I/O failure: do not call finish. */
	UT_ASSERT(cluster_ko_shared_drop_work_begin_v2(&cursor, 16, &two));
	second = cursor - 1;
	UT_ASSERT(second != first && two != one);
	UT_ASSERT(cluster_ko_shared_drop_work_finish_v2(&two));
	UT_ASSERT(storage.contexts[first].structure_drop_pending);
	UT_ASSERT(!storage.contexts[second].structure_drop_pending);
	UT_ASSERT_EQ(state[0], 314);
	UT_ASSERT(cluster_ko_shared_drop_work_finish_v2(&one));
	UT_ASSERT_EQ(completion_allocations, 0);
}

#include "test_cluster_ko_abandon.h"

UT_TEST(test_real_aux_space_dispatch_never_uses_backend_only_s)
{
	ClusterKoSharedMessageV2 message;
	volatile bool threw = false;
	reset_test();
	cluster_shared_config = real_space_reader = true;
	space_identity.sequence = space_identity.operation = 1;
	space_identity.key.locator.dbOid = 5;
	message = shared_request(123, current_epoch);
	enqueue_shared(&message);
	expecting_error = true;
	PG_TRY();
	{
		drain_and_send();
	}
	PG_CATCH();
	{
		threw = true;
		/* The fixture's buffer owner releases the failed ordinary acquisition. */
		space_locked = space_pinned = false;
	}
	PG_END_TRY();
	expecting_error = false;
	if (threw)
		printf("# actual SPACE dispatch refused SQLSTATE=%d level=%d ordinary_S=%d\n",
			   reported_sqlstate, fixture_error_level, ordinary_space_locks);
	UT_ASSERT(!threw);
	UT_ASSERT_EQ(ordinary_space_locks, 0);
	UT_ASSERT_EQ(maintenance_space_locks, 2);
	UT_ASSERT_EQ(space_reads, 2);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT(!space_pinned && !space_locked);
}

UT_TEST(test_peer_space_entry_checks_precede_io)
{
	for (int fault = 0; fault < 7; fault++) {
		ClusterKoSharedMessageV2 m;
		reset_test();
		cluster_shared_config = real_space_reader = true;
		MyBackendType = B_SINVAL_BCAST;
		MyBackendId = InvalidBackendId;
		m = shared_request(123, current_epoch);
		switch (fault) {
		case 0: cluster_shared_config = false; break;
		case 1: m.verb = CLUSTER_KO_SHARED_ACK; break;
		case 2: m.peer_node = 1; break;
		case 3: MyBackendType = B_BACKEND; break;
		case 4: CurrentResourceOwner = NULL; break;
		case 5: CritSectionCount = 1; break;
		}
		UT_ASSERT(!ko_shared_peer_space_current(fault == 6 ? NULL : &m));
		UT_ASSERT_EQ(space_reads, 0);
		UT_ASSERT_EQ(maintenance_space_locks + ordinary_space_locks, 0);
		CritSectionCount = 0;
	}
}

UT_TEST(test_peer_space_checks_every_identity_field_and_keeps_origin_s)
{
	for (int fault = 0; fault < 6; fault++) {
		ClusterKoSharedMessageV2 m;
		reset_test();
		cluster_shared_config = real_space_reader = true;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = space_identity.operation = 1;
		MyBackendType = B_SINVAL_BCAST;
		MyBackendId = InvalidBackendId;
		m = shared_request(123, current_epoch);
		switch (fault) {
		case 0: space_identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED; break;
		case 1: space_identity.key.system_identifier++; break;
		case 2: space_identity.key.database_incarnation++; break;
		case 3: space_identity.key.locator.relNumber++; break;
		case 4: space_identity.key.storage_uuid[1]++; break;
		case 5: space_identity.incarnation[1]++; break;
		}
		UT_ASSERT(!ko_shared_peer_space_current(&m));
		UT_ASSERT_EQ(maintenance_space_locks, 1);
		UT_ASSERT_EQ(ordinary_space_locks, 0);
		UT_ASSERT(!space_pinned && !space_locked);
	}
	reset_test();
	cluster_shared_config = real_space_reader = true;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = space_identity.operation = 1;
	{
		ClusterKoSharedMessageV2 m = shared_request(123, current_epoch);
		UT_ASSERT(ko_shared_space_current(&m));
		UT_ASSERT_EQ(ordinary_space_locks, 1);
		UT_ASSERT_EQ(maintenance_space_locks, 0);
		UT_ASSERT_EQ(MyBackendId, 1);
		UT_ASSERT(!space_pinned && !space_locked);
	}
}

UT_TEST(test_v3_space_gate_requires_exact_identity_and_mutation_token)
{
	ClusterKoSharedMessageV3 message;

	reset_test();
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 77;
	message.base = shared_request(123, current_epoch);
	message.space_mutation_token = 77;
	UT_ASSERT(ko_shared_v3_space_current(&message));

	/* A reused relfilenode, incarnation, or storage identity cannot satisfy
	 * the origin SPACE gate even when the wire token is unchanged. */
	allow_space_locator_mismatch = true;
	message.base.key.locator.relNumber++;
	UT_ASSERT(!ko_shared_v3_space_current(&message));
	message.base.key.locator.relNumber--;
	allow_space_locator_mismatch = false;
	message.base.incarnation[0]++;
	UT_ASSERT(!ko_shared_v3_space_current(&message));
	message.base.incarnation[0]--;
	message.base.key.storage_uuid[1]++;
	UT_ASSERT(!ko_shared_v3_space_current(&message));
	message.base.key.storage_uuid[1]--;
	space_identity.operation++;
	UT_ASSERT(!ko_shared_v3_space_current(&message));
	space_identity.operation--;
	message.space_mutation_token++;
	UT_ASSERT(!ko_shared_v3_space_current(&message));
}

UT_TEST(test_v3_peer_identity_consumes_registered_ax_without_current)
{
	ClusterKoSharedMessageV3 message;

	reset_test();
	cluster_shared_config = real_space_reader = true;
	MyBackendType = B_SINVAL_BCAST;
	MyBackendId = InvalidBackendId;
	v3_route_live = true;
	v3_route_master_node = 1;
	v3_route_generation = 9;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	message = shared_v3_request(124);
	/* An otherwise valid payload alone is not the accepted owner. */
	UT_ASSERT(!ko_shared_v3_peer_identity_current(&message));
	UT_ASSERT_EQ(space_reads, 0);
	enqueue_shared_v3(&message);
	UT_ASSERT_EQ(storage.peer_fence_serial, 1);
	/* The peer consumes the original authenticated AX/SPACE binding. Even
	 * unavailable current must not cause an observational current request. */
	space_current_refused = true;
	UT_ASSERT(ko_shared_v3_peer_identity_current(&message));
	UT_ASSERT_EQ(space_reads + maintenance_space_locks + ordinary_space_locks, 0);
	UT_ASSERT(!space_pinned && !space_locked);
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
	UT_ASSERT_EQ(space_reads + maintenance_space_locks + ordinary_space_locks, 0);
}

UT_TEST(test_v3_peer_identity_rejects_changed_binding_without_io)
{
	for (int fault = 0; fault < 18; fault++) {
		ClusterKoSharedMessageV3 message;

		reset_test();
		cluster_shared_config = real_space_reader = true;
		MyBackendType = B_SINVAL_BCAST;
		MyBackendId = InvalidBackendId;
		v3_route_live = true;
		v3_route_master_node = 1;
		v3_route_generation = 9;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = 1;
		space_identity.operation = 88;
		message = shared_v3_request(126);
		enqueue_shared_v3(&message);
		allow_space_locator_mismatch = true;
		switch (fault) {
		case 0: message.base.key.locator.relNumber++; break;
		case 1: message.base.incarnation[0]++; break;
		case 2: message.space_mutation_token++; break;
		case 3: message.base.key.storage_uuid[0]++; break;
		case 4: message.base.key.database_incarnation++; break;
		case 5: message.base.key.system_identifier++; break;
		case 6: message.ax_resid.field2++; break;
		case 7: message.ax_holder.procno++; break;
		case 8: message.ax_holder.request_id++; message.ax_request_id++; break;
		case 9: message.operation = CLUSTER_KO_SHARED_V3_OPERATION_TRUNCATE; break;
		case 10: message.base.batch_id++; break;
		case 11: message.full_fork_mask ^= 1; break;
		case 12: v3_route_generation++; break;
		case 13: storage.peer_fences[0].state = CLUSTER_KO_PEER_FENCE_COMMITTED; break;
		case 14: MyBackendType = B_BACKEND; break;
		case 15: CurrentResourceOwner = NULL; break;
		case 16: CritSectionCount = 1; break;
		case 17: current_epoch++; break;
		}
		UT_ASSERT(!ko_shared_v3_peer_identity_current(&message));
		UT_ASSERT_EQ(space_reads + maintenance_space_locks + ordinary_space_locks, 0);
		UT_ASSERT_EQ(flush_count + sync_count + drop_count, 0);
		CritSectionCount = 0;
	}
}

UT_TEST(test_v3_peer_rechecks_registered_identity_after_each_sync)
{
	ClusterKoSharedMessageV3 message;

	reset_test();
	cluster_shared_config = real_space_reader = true;
	v3_route_live = true;
	v3_route_master_node = 1;
	v3_route_generation = 9;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	v3_fence_drift_sync = 1;
	message = shared_v3_request(125);
	enqueue_shared_v3(&message);
	fixture_peer_drain();

	UT_ASSERT_EQ(sync_count, 1);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT_EQ(space_reads + maintenance_space_locks + ordinary_space_locks, 0);
}

UT_TEST(test_peer_current_refusal_at_either_read_releases_pin_without_ack)
{
	for (int at = 1; at <= 2; at++) {
		ClusterKoSharedMessageV2 m;
		reset_test();
		cluster_shared_config = real_space_reader = true;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = space_identity.operation = 1;
		space_current_refuse_at = at;
		m = shared_request(123, current_epoch);
		enqueue_shared(&m);
		drain_and_send();
		UT_ASSERT_EQ(maintenance_space_locks, at);
		UT_ASSERT_EQ(ordinary_space_locks, 0);
		UT_ASSERT_EQ(flush_count, at - 1);
		UT_ASSERT_EQ(drop_count, 0);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT(!space_pinned && !space_locked);
		drain_and_send();
		UT_ASSERT_EQ(maintenance_space_locks, at);
		UT_ASSERT_EQ(ack_count, 0);
	}
}

/* These exercise the peer operation owner, not a simulated physical drain. */
static ClusterKoSharedMessageV3
peer_fence_fixture(uint64 batch)
{
	reset_test();
	cluster_shared_config = true;
	MyBackendType = B_SINVAL_BCAST;
	v3_route_live = true;
	v3_route_master_node = 1;
	v3_route_generation = 9;
	return shared_v3_request(batch);
}

/* The state-machine cases below supply completed physical work as an
 * explicit module boundary. Run the real continuation scan and transition;
 * do not manufacture READY or edit its saved proof fields. */
static bool
fixture_completed_fence_ready(const ClusterKoSharedMessageV3 *request,
							  const ClusterKoPeerFenceHandleV3 *handle)
{
	ClusterKoPeerFenceV3 before;

	if (handle->slot < CLUSTER_KO_SHARED_CAPACITY
		&& storage.peer_fences[handle->slot].serial == handle->serial) {
		(void)ko_peer_fence_mark_physical_started_v3(request, NULL);
		(void)ko_peer_fence_mark_physical_applied_v3(request);
		before = storage.peer_fences[handle->slot];
		if (before.physical_applied && before.state == CLUSTER_KO_PEER_FENCE_ACTIVE)
			(void)ko_peer_fence_local_scan_v3(&before, handle);
	}
	return cluster_ko_peer_fence_ready_v3(request, handle);
}

/* GC/grant tests inject completed transport at this module boundary.
 * The real queued/sending/accepted/error transitions are exercised below. */
static void
fixture_peer_reply_accepted(ClusterKoPeerFenceV3 *entry)
{
	entry->ack_queued = true;
	entry->reply_state = KO_PEER_REPLY_TRANSPORT_OWNED;
}

UT_TEST(test_v3_control_refuses_non_tier1_even_with_peer_caps)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(300);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	UT_ASSERT(ko_shared_v3_control_current(&request));
	for (int tier = CLUSTER_IC_TIER_2; tier <= CLUSTER_IC_TIER_3; tier++) {
		cluster_interconnect_tier = tier;
		UT_ASSERT(!ko_shared_v3_control_current(&request));
		UT_ASSERT(!cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT_EQ(storage.peer_fence_serial, 0);
	}
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
}

UT_TEST(test_v3_runtime_request_does_not_create_recovery_authority)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(933);
	fixture_recovering = true;
	/* The original source/cut/capabilities remain available in this fixture.
	 * They do not authorize a runtime drain in the recovery executor. */
	UT_ASSERT(!ko_shared_v3_control_current(&request));
	enqueue_shared_v3(&request);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_head),
				 pg_atomic_read_u32(&storage.inbound_tail));
	UT_ASSERT_EQ(storage.peer_fence_serial, 0);
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(sync_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
}

UT_TEST(test_v3_retained_runtime_request_cannot_apply_during_recovery)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(934);
	enqueue_shared_v3(&request);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	fixture_recovering = true;
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(sync_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT(!storage.peer_fences[0].physical_applied);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
}

UT_TEST(test_v3_completed_local_scan_cannot_publish_recovery_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(935);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerFenceV3 before;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, NULL));
	UT_ASSERT(ko_peer_fence_mark_physical_applied_v3(&request));
	before = storage.peer_fences[handle.slot];
	UT_ASSERT(ko_peer_fence_local_scan_v3(&before, &handle));
	fixture_recovering = true;
	UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
}

UT_TEST(test_v3_receive_requires_exact_tcp_owner_before_queue)
{
	for (int fault = 0; fault <= 8; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(901);
		v3_ingress_fault = fault;
		enqueue_shared_v3(&request);
		UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), fault == 0 ? 1 : 0);
		UT_ASSERT_EQ(flush_count + drop_count + ack_count + maintenance_space_locks, 0);
		UT_ASSERT_EQ(storage.peer_fence_serial, fault == 0 ? 1 : 0);
		if (fault == 0) {
			UT_ASSERT_EQ(storage.inbound[0].ingress.serial, 77);
			UT_ASSERT_EQ(storage.inbound[0].ingress.owner_pid, MyProcPid);
			UT_ASSERT_EQ(storage.inbound[0].ingress.source_node, request.base.origin_node);
			UT_ASSERT_EQ(storage.inbound[0].ingress.epoch, request.base.epoch);
			UT_ASSERT_EQ(storage.inbound[0].peer_route_generation, v3_route_generation);
		}
	}
}

UT_TEST(test_v3_inbound_retains_peer_route_without_rewriting_origin)
{
	for (int drift = 0; drift < 4; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(902);
		real_space_reader = true;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = 1;
		space_identity.operation = 88;
		request.ax_master_generation = 31; /* Origin's local routing token. */
		enqueue_shared_v3(&request);
		UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), 1);
		UT_ASSERT_EQ(storage.inbound[0].qualified_v3.ax_master_generation, 31);
		UT_ASSERT_EQ(storage.inbound[0].peer_route_generation, 9);
		if (drift == 1)
			v3_route_generation++;
		if (drift == 2)
			v3_route_drift_flush = true;
		fixture_peer_drain();
		UT_ASSERT_EQ(flush_count, drift == 1 ? 0 : 1);
		UT_ASSERT_EQ(drop_count, drift == 0 || drift == 3 ? 1 : 0);
		UT_ASSERT_EQ(storage.send_v3_count, drift == 0 || drift == 3 ? 1 : 0);
		if (drift == 3)
			v3_route_generation++; /* Drift only after ACK is queued. */
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, drift == 0 ? 1 : 0);
		UT_ASSERT_EQ(ack_count, drift == 0 ? 1 : 0);
		if (drift == 0)
			UT_ASSERT_EQ(sent_v3_ack.ax_master_generation, 31);
	}
}

UT_TEST(test_v3_physical_pending_is_owned_and_resumed_before_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(931);

	enqueue_shared_v3(&request);
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_WAIT;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT(!storage.peer_fences[0].physical_applied);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(local_relation_scan_calls, 0);
	UT_ASSERT_EQ(buffer_drain_calls, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_head),
				 pg_atomic_read_u32(&storage.inbound_tail));
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_EMPTY;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}

UT_TEST(test_v3_ready_keeps_membership_and_resource_formation_separate)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(938);

	/* Native Resource-X cutover advances its own formation. The KO wire
	 * still authenticates the unchanged membership epoch. */
	relation_gate_formation = 2;
	UT_ASSERT_EQ(request.base.epoch, 1);
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT_EQ(storage.peer_fences[0].physical_gate.formation, 2);
	UT_ASSERT_EQ(storage.peer_fences[0].local_scan_gate.formation, 2);
	UT_ASSERT_EQ(storage.peer_fences[0].request.base.epoch, 1);
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	shared_send_tick();
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(sent_v3_ack.base.epoch, 1);
}

UT_TEST(test_v3_distinct_resource_formation_does_not_admit_stale_membership)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(939);

	relation_gate_formation = 2;
	enqueue_shared_v3(&request);
	formation.local_epoch = current_epoch = 2;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(flush_count + drop_count + storage.send_v3_count, 0);
}

UT_TEST(test_v3_resource_formation_drift_discards_physical_and_local_prefix)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(940);

	relation_gate_formation = 2;
	enqueue_shared_v3(&request);
	local_relation_scan_drift = 5;
	fixture_peer_drain();
	UT_ASSERT_EQ(local_relation_scan_calls, 1);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT(!storage.peer_fences[0].local_scan_complete);
	local_relation_scan_drift = 0;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT_EQ(storage.peer_fences[0].physical_gate.formation, 3);
	UT_ASSERT_EQ(drop_count, 2);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}

UT_TEST(test_v3_physical_cursor_resumes_and_drift_restarts_original_pass)
{
	for (unsigned drift = 0; drift < 3; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(932 + drift);
		enqueue_shared_v3(&request);
		buffer_drain_result = CLUSTER_BUFFER_DRAIN_MORE;
		fixture_peer_drain();
		UT_ASSERT_EQ(storage.peer_fences[0].physical_cursor, 128);
		if (drift == 1)
			relation_gate_freeze++;
		if (drift == 2)
			(void)pg_atomic_fetch_add_u64(&storage.peer_admission_revision, 1);
		fixture_peer_drain();
		UT_ASSERT_EQ(buffer_drain_input, drift == 0 ? 128 : 0);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		buffer_drain_result = CLUSTER_BUFFER_DRAIN_EMPTY;
		fixture_peer_drain();
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
		UT_ASSERT_EQ(storage.send_v3_count, 1);
	}
}

UT_TEST(test_v3_redirtied_physical_pass_repeats_flush_and_sync_before_drop)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(935);
	enqueue_shared_v3(&request);
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_REDIRTIED;
	buffer_drain_drop_only = true;
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(storage.peer_fences[0].physical_phase, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_EMPTY;
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 2);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}

UT_TEST(test_v3_local_protocol_pending_requires_another_physical_pass)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(936);
	enqueue_shared_v3(&request);
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_PENDING;
	fixture_peer_drain();
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT(!storage.peer_fences[0].physical_applied);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_WAIT;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(local_relation_scan_calls, 1);
	buffer_drain_result = CLUSTER_BUFFER_DRAIN_EMPTY;
	fixture_peer_drain();
	UT_ASSERT_EQ(drop_count, 2);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}

UT_TEST(test_v3_fence_registers_before_apply_and_delays_ack_until_local_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(907);

	real_space_reader = true;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_PENDING;
	enqueue_shared_v3(&request);
	UT_ASSERT_EQ(storage.peer_fence_serial, 1);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	fixture_peer_drain();
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
	UT_ASSERT_EQ(local_relation_scan_calls, 1);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);

	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
	fixture_peer_drain();
	UT_ASSERT_EQ(local_relation_scan_calls, 2);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	shared_send_tick();
	UT_ASSERT_EQ(ack_count, 1);
}

UT_TEST(test_v3_blocked_head_does_not_starve_completed_fence_continuation)
{
	ClusterKoSharedMessageV3 head = peer_fence_fixture(908);
	ClusterKoSharedMessageV3 completed = head;

	completed.base.batch_id++;
	real_space_reader = true;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	removal_ready = false;
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
	enqueue_shared_v3(&head);
	enqueue_shared_v3(&completed);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_head), 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_tail), 2);
	/* The second fence has already completed its physical consumer; only its
	 * bounded local READY/ACK continuation remains. */
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&completed, NULL));
	UT_ASSERT(ko_peer_fence_mark_physical_applied_v3(&completed));
	fixture_peer_drain();
	UT_ASSERT_EQ(pg_atomic_read_u32(&storage.inbound_head), 0);
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(local_relation_scan_calls, 1);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.peer_fences[1].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT(storage.peer_fences[1].ack_queued);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}


UT_TEST(test_v3_ready_waits_for_actual_physical_ack_handoff)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(941);
	local_writeback_closed = false;
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT(!storage.peer_fences[0].local_scan_complete);
	local_writeback_closed = true;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
}

UT_TEST(test_v3_ready_rechecks_physical_notice_arrival_after_sample)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(942);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerFenceV3 before;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, NULL));
	UT_ASSERT(ko_peer_fence_mark_physical_applied_v3(&request));
	before = storage.peer_fences[handle.slot];
	UT_ASSERT(ko_peer_fence_local_scan_v3(&before, &handle));
	local_writeback_revision++;
	UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
}

UT_TEST(test_v3_ready_scan_restarts_prefix_after_gate_or_admission_change)
{
	for (unsigned drift = 0; drift < 2; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(911 + drift);
		local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
		local_relation_scan_advance = 128;
		enqueue_shared_v3(&request);
		fixture_peer_drain();
		UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 128);
		if (drift == 0)
			relation_gate_freeze++;
		else
			(void)pg_atomic_fetch_add_u64(&storage.peer_admission_revision, 1);
		fixture_peer_drain();
		UT_ASSERT_EQ(local_relation_scan_input, 0);
		UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 128);
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
		fixture_peer_drain();
		UT_ASSERT_EQ(local_relation_scan_input, 128);
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
		UT_ASSERT_EQ(storage.send_v3_count, 1);
	}
}

UT_TEST(test_v3_ready_scan_discards_result_on_mid_scan_drift)
{
	for (unsigned drift = 1; drift <= 3; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(914 + drift);
		local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
		local_relation_scan_advance = 128;
		enqueue_shared_v3(&request);
		fixture_peer_drain();
		local_relation_scan_result = CLUSTER_PCM_PI_RELATION_EMPTY;
		local_relation_scan_drift = drift;
		fixture_peer_drain();
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
		UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 0);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		local_relation_scan_drift = 0;
		relation_gate_ok = true;
		local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
		fixture_peer_drain();
		UT_ASSERT_EQ(local_relation_scan_input, 0);
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	}
}

UT_TEST(test_v3_ready_scan_invalid_attempt_discards_partial_prefix)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(919);
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
	local_relation_scan_advance = 128;
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_INVALID;
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 0);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
	fixture_peer_drain();
	UT_ASSERT_EQ(local_relation_scan_input, 0);
}

UT_TEST(test_v3_ready_transition_requires_original_physical_completion)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(920);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, NULL));
	UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
	UT_ASSERT(ko_peer_fence_mark_physical_applied_v3(&request));
	UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
}

UT_TEST(test_v3_ready_scan_error_cannot_reuse_pre_error_prefix)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(921);
	volatile bool caught = false;

	local_relation_scan_result = CLUSTER_PCM_PI_RELATION_MORE;
	local_relation_scan_advance = 128;
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	local_relation_scan_drift = 4;
	PG_TRY();
	{
		fixture_peer_drain();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 0);
	UT_ASSERT(storage.peer_fences[0].physical_applied);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	/* The real SI cleanup invokes this after releasing the original locks
	 * and pins. Its negative operation remains retained, not resumable as
	 * though the failed proof had completed. */
	cluster_ko_peer_apply_error_v3(ERRCODE_IO_ERROR);
	local_relation_scan_drift = 0;
	fixture_peer_drain();
	UT_ASSERT_EQ(local_relation_scan_calls, 2);
	UT_ASSERT_EQ(storage.peer_fences[0].local_scan_cursor, 0);
	UT_ASSERT_EQ(storage.peer_fences[0].failure_sqlerrcode, ERRCODE_IO_ERROR);
	UT_ASSERT_EQ(flush_count, 1);
	UT_ASSERT_EQ(drop_count, 1);
}

UT_TEST(test_v3_ready_transition_rechecks_saved_scan_cut)
{
	for (unsigned drift = 0; drift < 3; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(922 + drift);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoPeerFenceV3 before;

		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, NULL));
		UT_ASSERT(ko_peer_fence_mark_physical_applied_v3(&request));
		before = storage.peer_fences[handle.slot];
		UT_ASSERT(ko_peer_fence_local_scan_v3(&before, &handle));
		if (drift == 0)
			relation_gate_freeze++;
		else if (drift == 1)
			(void)pg_atomic_fetch_add_u64(&storage.peer_admission_revision, 1);
		else
			relation_gate_ok = false;
		UT_ASSERT(!cluster_ko_peer_fence_ready_v3(&request, &handle));
		UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
	}
}

UT_TEST(test_peer_ack_refusal_keeps_original_route_cut)
{
	for (int drift = 0; drift < 2; drift++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(903);
		real_space_reader = true;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = 1;
		space_identity.operation = 88;
		request.ax_master_generation = 31;
		enqueue_shared_v3(&request);
		fixture_peer_drain();
		v3_send_result = CLUSTER_IC_SEND_NOT_ADMITTED;
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, 1);
		UT_ASSERT_EQ(storage.send_v3_count, 1);
		UT_ASSERT_EQ(ack_count, 0);
		if (drift)
			v3_route_generation++;
		v3_send_result = CLUSTER_IC_SEND_DONE;
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, drift ? 1 : 2);
		UT_ASSERT_EQ(ack_count, drift ? 0 : 1);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		UT_ASSERT_EQ(sent_v3_ack.ax_master_generation, 31);
		UT_ASSERT_EQ(storage.peer_fences[0].reply_state,
			drift ? KO_PEER_REPLY_REJECTED : KO_PEER_REPLY_TRANSPORT_OWNED);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL),
			drift ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_READY);
	}
}

static ClusterKoSharedMessageV3
peer_reply_setup(uint64 batch)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(batch);

	real_space_reader = true;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT(storage.peer_fences[0].ack_queued);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
	return request;
}

UT_TEST(test_peer_reply_hard_error_retains_stop_responsibility)
{
	const char *reason;

	(void)peer_reply_setup(940);
	v3_send_result = CLUSTER_IC_SEND_HARD_ERROR;
	shared_send_tick();
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
}

UT_TEST(test_peer_reply_error_is_not_retried_as_new_send)
{
	const char *reason;
	volatile bool caught = false;

	(void)peer_reply_setup(941);
	v3_send_throw = true;
	PG_TRY();
	{
		shared_send_tick();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	MyAuxProcType = NotAnAuxProcess;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(storage.send_v3_count, 1);
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ack_count, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
}

UT_TEST(test_peer_reply_acceptance_and_refusal_have_distinct_stop_states)
{
	for (unsigned n = 0; n < 2; n++) {
		const char *reason;

		(void)peer_reply_setup(942 + n);
		v3_send_result = CLUSTER_IC_SEND_NOT_ADMITTED;
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, 1);
		UT_ASSERT_EQ(ack_count, 0);
		UT_ASSERT_EQ(storage.send_v3_count, 1);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
		v3_send_result = n == 0 ? CLUSTER_IC_SEND_DONE : CLUSTER_IC_SEND_WOULD_BLOCK;
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, 2);
		UT_ASSERT_EQ(ack_count, 1);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		UT_ASSERT_EQ(record_count, 0); /* Transport admission is not origin consumption. */
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	}
}

static void
peer_reply_early_send(void)
{
	Assert(SpinLockFree(&storage.shared_lock));
	if (storage.send_v3_count == 0)
		return;
	lmon_wakeup_hook = NULL;
	UT_ASSERT(storage.peer_fences[0].ack_queued);
	UT_ASSERT_EQ(storage.peer_fences[0].reply_state, KO_PEER_REPLY_QUEUED);
	shared_send_tick();
}

UT_TEST(test_peer_reply_owner_is_published_before_lmon_wakeup)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(944);

	real_space_reader = true;
	space_identity.key.locator.dbOid = 5;
	space_identity.sequence = 1;
	space_identity.operation = 88;
	lmon_wakeup_hook = peer_reply_early_send;
	enqueue_shared_v3(&request);
	fixture_peer_drain();
	UT_ASSERT(lmon_wakeup_hook == NULL);
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT_EQ(storage.peer_fences[0].reply_state, KO_PEER_REPLY_TRANSPORT_OWNED);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL), CLUSTER_NORMAL_STOP_READY);
}

static int peer_reply_send_drift;
static void
peer_reply_observe_send(void)
{
	ClusterKoPeerFenceV3 *entry = &storage.peer_fences[0];

	UT_ASSERT_EQ(entry->reply_state, KO_PEER_REPLY_SENDING);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL), CLUSTER_NORMAL_STOP_PENDING);
	switch (peer_reply_send_drift) {
	case 0: break;
	case 1: entry->serial++; break;
	case 2: entry->request.base.batch_id++; break;
	case 3: entry->peer_route_generation++; break;
	case 4: {
		AuxProcType saved = MyAuxProcType;
		MyAuxProcType = SinvalBcastProcess;
		UT_ASSERT(cluster_ko_peer_commit_v3(entry->request.base.origin_node,
			entry->request.base.epoch, entry->request.base.origin_boot,
			entry->request.base.peer_boot, entry->request.base.batch_id));
		MyAuxProcType = saved;
		break;
	}
	}
}

UT_TEST(test_peer_reply_inflight_is_pending_and_result_keeps_exact_owner)
{
	for (peer_reply_send_drift = 0; peer_reply_send_drift < 5; peer_reply_send_drift++) {
		(void)peer_reply_setup(945);
		v3_ack_send_hook = peer_reply_observe_send;
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, 1);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		UT_ASSERT_EQ(record_count, 0);
		UT_ASSERT_EQ(storage.peer_fences[0].reply_state,
			peer_reply_send_drift == 0 || peer_reply_send_drift == 4
				? KO_PEER_REPLY_TRANSPORT_OWNED : KO_PEER_REPLY_SENDING);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL),
			peer_reply_send_drift == 0 || peer_reply_send_drift == 4
				? CLUSTER_NORMAL_STOP_READY : CLUSTER_NORMAL_STOP_PENDING);
		if (peer_reply_send_drift == 4)
			UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	}
}

UT_TEST(test_peer_reply_queue_requires_exact_ready_owner_and_capacity)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(946);
	ClusterKoSharedMessageV3 reply = request;
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;

	reply.base.verb = CLUSTER_KO_SHARED_ACK;
	reply.base.status = CLUSTER_KO_SHARED_DONE;
	UT_ASSERT(!ko_shared_enqueue_v3(&reply, v3_route_generation));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!ko_shared_enqueue_v3(&reply, v3_route_generation));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	for (int fault = 0; fault < 8; fault++) {
		ClusterKoSharedMessageV3 wrong = reply;
		uint64 route = v3_route_generation;

		switch (fault) {
		case 0: wrong.base.batch_id++; break;
		case 1: wrong.base.epoch++; break;
		case 2: wrong.base.origin_boot++; break;
		case 3: wrong.base.peer_boot++; break;
		case 4: wrong.ax_holder.request_id++; break;
		case 5: wrong.ax_master_generation++; break;
		case 6: route++; break;
		case 7: wrong.base.status = CLUSTER_KO_SHARED_FAILED; break;
		}
		UT_ASSERT(!ko_shared_enqueue_v3(&wrong, route));
		UT_ASSERT(!storage.peer_fences[handle.slot].ack_queued);
		UT_ASSERT(!storage.peer_fences[handle.slot].failure_queued);
		UT_ASSERT_EQ(storage.peer_fences[handle.slot].reply_state, KO_PEER_REPLY_NONE);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
	}
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(ko_shared_enqueue_v3(&request, v3_route_generation));
	UT_ASSERT(!ko_shared_enqueue_v3(&reply, v3_route_generation));
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].reply_state, KO_PEER_REPLY_NONE);
	shared_send_tick(); /* Unowned REQUESTs leave the original queue. */
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT(ko_shared_enqueue_v3(&reply, v3_route_generation));
	UT_ASSERT(!ko_shared_enqueue_v3(&reply, v3_route_generation));
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].reply_state, KO_PEER_REPLY_TRANSPORT_OWNED);
	UT_ASSERT(!ko_shared_enqueue_v3(&reply, v3_route_generation));
}

/* The exact CTRC owner is covered by test_cluster_ctrc_cleaner. This
 * boundary supplies one process-local attempt to the real KO registry. */
static ClusterCtrcCleanerReadScopeV3 cleaner_scope;
static RelFileLocator cleaner_locator;
static bool cleaner_scope_live;

bool
cluster_ctrc_cleaner_read_scope_current_v3(const ClusterCtrcCleanerReadScopeV3 *scope,
										   RelFileLocator locator, ForkNumber fork,
										   BlockNumber block)
{
	return cleaner_scope_live && scope != NULL && MyBackendType == B_UNDO_CLEANER
		   && MyAuxProcType == UndoCleanerProcess && scope->pid == MyProcPid
		   && memcmp(scope, &cleaner_scope, sizeof(*scope)) == 0
		   && RelFileLocatorEquals(locator, cleaner_locator)
		   && ((fork == MAIN_FORKNUM && block == 44) || (fork == SPACE_FORKNUM && block == 0));
}

bool
cluster_ctrc_cleaner_read_scope_snapshot_v3(RelFileLocator locator, ForkNumber fork,
											BlockNumber block, ClusterCtrcCleanerReadScopeV3 *out)
{
	if (!cluster_ctrc_cleaner_read_scope_current_v3(&cleaner_scope, locator, fork, block))
		return false;
	*out = cleaner_scope;
	return true;
}

static void
cleaner_scope_fixture(const ClusterKoSharedMessageV3 *request)
{
	memset(&cleaner_scope, 0, sizeof(cleaner_scope));
	cleaner_scope.serial = 18;
	cleaner_scope.pid = MyProcPid;
	cleaner_scope.system_identifier = request->base.key.system_identifier;
	cleaner_scope.formation_epoch = request->base.epoch;
	cleaner_scope.boot_incarnation = request->base.peer_boot;
	cleaner_locator = request->base.key.locator;
	cleaner_scope_live = true;
	MyBackendType = B_UNDO_CLEANER;
	MyAuxProcType = UndoCleanerProcess;
}

UT_TEST(test_cleaner_attempt_is_counted_before_fence_and_blocks_ready_until_finally)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(910);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerAdmissionV3 read, ordinary;

	cleaner_scope_fixture(&request);
	UT_ASSERT(cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope));
	UT_ASSERT(!cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope));
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL), CLUSTER_NORMAL_STOP_PENDING);
	MyAuxProcType = SinvalBcastProcess;
	MyBackendType = B_SINVAL_BCAST;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	MyAuxProcType = UndoCleanerProcess;
	MyBackendType = B_UNDO_CLEANER;
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(cleaner_locator, &ordinary));
	UT_ASSERT(cluster_ko_peer_read_begin_v3(cleaner_locator, MAIN_FORKNUM, 44, &read));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&read, cleaner_locator));
	SpinLockAcquire(&storage.shared_lock);
	UT_ASSERT(cluster_ko_peer_read_current_v3(&read, cleaner_locator, MAIN_FORKNUM, 44));
	UT_ASSERT(!cluster_ko_peer_read_current_v3(&read, cleaner_locator, MAIN_FORKNUM, 45));
	SpinLockRelease(&storage.shared_lock);
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(cleaner_locator, FSM_FORKNUM, 44, &ordinary));
	UT_ASSERT(cluster_ko_peer_read_begin_v3(cleaner_locator, SPACE_FORKNUM, 0, &ordinary));
	/* Concurrent receipt completion is not the end of the already running
	 * attempt. Only its exact finally exit releases this reference. */
	cleaner_scope_live = false;
	MyProcPid++;
	cluster_ko_cleaner_leave_v3(cleaner_locator, &cleaner_scope);
	MyProcPid--;
	MyAuxProcType = SinvalBcastProcess;
	MyBackendType = B_SINVAL_BCAST;
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	MyAuxProcType = UndoCleanerProcess;
	MyBackendType = B_UNDO_CLEANER;
	cluster_ko_cleaner_leave_v3(cleaner_locator, &cleaner_scope);
	UT_ASSERT(!cluster_ko_peer_read_current_v3(&read, cleaner_locator, MAIN_FORKNUM, 44));
	MyAuxProcType = SinvalBcastProcess;
	MyBackendType = B_SINVAL_BCAST;
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	cleaner_scope_fixture(&request);
	UT_ASSERT(!cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope));
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(cleaner_locator, SPACE_FORKNUM, 0, &ordinary));
	cleaner_scope_live = false;
}

UT_TEST(test_cleaner_attempt_admission_rejects_source_owner_and_terminal_drift)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(920 + fault);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		if (fault == 6 || fault == 7) {
			UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
			if (fault == 7)
				UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
													request.base.origin_boot,
													request.base.peer_boot, request.base.batch_id));
		}
		cleaner_scope_fixture(&request);
		switch (fault) {
		case 0:
			cleaner_scope.system_identifier++;
			break;
		case 1:
			cleaner_scope.formation_epoch++;
			break;
		case 2:
			cleaner_scope.boot_incarnation++;
			break;
		case 3:
			cleaner_scope.worker = CLUSTER_CTRC_CLEANER_WORKERS;
			break;
		case 4:
			cleaner_scope.serial = 0;
			break;
		case 5:
			MyBackendType = B_BACKEND;
			break;
		}
		UT_ASSERT(!cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope));
		UT_ASSERT(!storage.cleaner_work[0].used);
		cleaner_scope_live = false;
	}
}

UT_TEST(test_cleaner_entry_exit_invalidates_drain_scan_generation_without_wrapping)
{
	for (unsigned overflow = 0; overflow < 3; overflow++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(930 + overflow);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		uint64 revision;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		cleaner_scope_fixture(&request);
		if (overflow == 1)
			pg_atomic_write_u64(&storage.peer_admission_revision, UINT64_MAX - 1);
		revision = pg_atomic_read_u64(&storage.peer_admission_revision);
		UT_ASSERT_EQ(cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope), overflow != 1);
		if (overflow == 1) {
			UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision), revision);
			continue;
		}
		UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision), revision + 1);
		if (overflow == 2)
			pg_atomic_write_u64(&storage.peer_admission_revision, UINT64_MAX - 1);
		cluster_ko_cleaner_leave_v3(cleaner_locator, &cleaner_scope);
		UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision),
					 overflow == 2 ? UINT64_MAX : revision + 2);
		MyAuxProcType = SinvalBcastProcess;
		MyBackendType = B_SINVAL_BCAST;
		UT_ASSERT_EQ(fixture_completed_fence_ready(&request, &handle), overflow == 0);
	}
	cleaner_scope_live = false;
}

UT_TEST(test_raw_copy_scope_resumes_only_space_and_blocks_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1450);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoCurrentAdmissionV3 sample = { 0 }, rejected = { 0 };
	RelFileLocator locator = request.base.key.locator, other = locator;
	uint64 serial;
	const char *reason;

	UT_ASSERT(cluster_ko_copy_begin_v3(locator, &serial));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 0, &sample));
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 0, &sample));
	UT_ASSERT_EQ(sample.target.extension_serial, serial);
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 1, &rejected));
	other.relNumber++;
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, other, SPACE_FORKNUM, 0));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, MAIN_FORKNUM, 0, &rejected));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 2, &rejected));
	SpinLockAcquire(&storage.shared_lock);
	UT_ASSERT(cluster_ko_peer_current_valid_v3(&sample, locator, SPACE_FORKNUM, 0));
	SpinLockRelease(&storage.shared_lock);
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(cluster_ko_create_end_v3(serial, true));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, SPACE_FORKNUM, 0));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_copy_begin_v3(locator, &serial));
}

UT_TEST(test_raw_copy_scope_keeps_exact_owner_cut_and_error_responsibility)
{
	for (unsigned fault = 0; fault < 10; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1460 + fault);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoCurrentAdmissionV3 sample = { 0 };
		RelFileLocator locator = request.base.key.locator;
		uint64 serial;
		ClusterKoExtendWorkV3 original;
		uint32 slot;

		UT_ASSERT(cluster_ko_copy_begin_v3(locator, &serial));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		slot = ko_create_slot;
		original = storage.extend_work[slot];
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 1, &sample));
		switch (fault) {
		case 0: CurrentResourceOwner = (ResourceOwner)2; break;
		case 1: MyProcPid++; break;
		case 2: writer.claim.identity.origin_owner_incarnation++; break;
		case 3: current_epoch++; break;
		case 4: storage.extend_work[ko_create_slot].serial++; break;
		case 5: fixture_recovering = true; break;
		case 6: cluster_interconnect_tier = CLUSTER_IC_TIER_2; break;
		case 7: storage.peer_fences[handle.slot].state = CLUSTER_KO_PEER_FENCE_READY; break;
		case 8: cluster_ko_create_abort_v3(serial); break;
		case 9: ko_shared_backend_exit(1, (Datum)0); break;
		}
		if (fault == 0 || fault == 1 || fault == 8 || fault == 9) {
			SpinLockAcquire(&storage.shared_lock);
			UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, SPACE_FORKNUM, 1));
			SpinLockRelease(&storage.shared_lock);
		}
		UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 1, &sample));
		UT_ASSERT(storage.extend_work[ko_create_slot].used);
		if (fault == 8 || fault == 9) {
			/* Exit first expires permission while native ShutdownPostgres
			 * still owns locks. Run its original release phases before
			 * inspecting the shared error handoff. */
			UT_ASSERT(memcmp(&storage.extend_work[slot], &original, sizeof(original)) == 0);
			ko_shared_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
			UT_ASSERT(memcmp(&storage.extend_work[slot], &original, sizeof(original)) == 0);
			ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
			UT_ASSERT(storage.extend_work[slot].used);
			UT_ASSERT(storage.extend_work[slot].failed);
			original.failed = true;
			UT_ASSERT(memcmp(&storage.extend_work[slot], &original, sizeof(original)) == 0);
			UT_ASSERT(!ko_create_local.used && ko_create_owner == NULL);
		}
		cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	}
}

UT_TEST(test_bulk_build_uses_exact_finite_owner_and_original_error_exit)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1480 + fault);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoCurrentAdmissionV3 sample = { 0 };
		RelFileLocator locator = request.base.key.locator;
		uint64 serial, other;

		UT_ASSERT(cluster_ko_build_begin_v3(locator, &serial));
		UT_ASSERT(!cluster_ko_copy_begin_v3(locator, &other));
		UT_ASSERT(!cluster_ko_create_begin_v3(locator, &other));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 0, &sample));
		UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
		if (fault == 0) {
			UT_ASSERT(cluster_ko_create_end_v3(serial, true));
			UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, SPACE_FORKNUM, 0));
			UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
			UT_ASSERT(!cluster_ko_build_begin_v3(locator, &serial));
		} else {
			if (fault == 1)
				cluster_ko_create_abort_v3(serial);
			else
				ko_shared_backend_exit(1, (Datum)0);
			UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, SPACE_FORKNUM, 0));
			ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
			UT_ASSERT(storage.extend_work[ko_create_slot].used);
			UT_ASSERT(storage.extend_work[ko_create_slot].failed);
			UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
		}
	}
}

UT_TEST(test_buffer_copy_selects_only_next_exact_target_under_active)
{
	const ForkNumber forks[] = { MAIN_FORKNUM, FSM_FORKNUM, VISIBILITYMAP_FORKNUM };

	for (unsigned f = 0; f < lengthof(forks); f++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1500 + f);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoCurrentAdmissionV3 sample = { 0 }, old = { 0 }, rejected = { 0 };
		RelFileLocator locator = request.base.key.locator;
		uint64 serial;

		UT_ASSERT(cluster_ko_buffer_copy_begin_v3(locator, forks[f], 3, &serial));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 0, &sample));
		UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, forks[f], 0, &rejected));
		UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, forks[f], 1, &rejected));
		for (BlockNumber block = 0; block < 3; block++) {
			UT_ASSERT(cluster_ko_buffer_copy_target_v3(locator, serial, forks[f], block, &sample));
			UT_ASSERT_EQ(sample.target.extension_serial, serial);
			UT_ASSERT_EQ(sample.target.block, block);
			UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, forks[f], block, &rejected));
			UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, forks[f], block + 1, &rejected));
			SpinLockAcquire(&storage.shared_lock);
			UT_ASSERT(cluster_ko_peer_current_valid_v3(&sample, locator, forks[f], block));
			if (block > 0)
				UT_ASSERT(!cluster_ko_peer_current_valid_v3(&old, locator, forks[f], block - 1));
			SpinLockRelease(&storage.shared_lock);
			UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
			old = sample;
		}
		UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, forks[f], 0, &rejected));
		UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, forks[f], 3, &rejected));
		UT_ASSERT(cluster_ko_create_end_v3(serial, true));
		UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, forks[f], 2));
		UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
		UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, forks[f], 3, &serial));
	}
}

UT_TEST(test_buffer_copy_range_and_purpose_cannot_be_rebound)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1510);
	ClusterKoCurrentAdmissionV3 sample;
	RelFileLocator locator = request.base.key.locator, other = locator;
	uint64 serial = 99;

	other.relNumber++;
	UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, SPACE_FORKNUM, 1, &serial));
	UT_ASSERT_EQ(serial, 0);
	UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, INIT_FORKNUM, 1, &serial));
	UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 0, &serial));
	UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, InvalidBlockNumber, &serial));
	UT_ASSERT(!cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 2, NULL));
	UT_ASSERT(cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 2, &serial));
	UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
	UT_ASSERT(!cluster_ko_buffer_copy_target_v3(other, serial, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial + 1, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, FSM_FORKNUM, 0, &sample));
	UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, NULL));
	UT_ASSERT(cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT(cluster_ko_create_end_v3(serial, true));
	for (unsigned kind = 0; kind < 3; kind++) {
		(void)peer_fence_fixture(1511 + kind);
		UT_ASSERT(kind == 0	  ? cluster_ko_create_begin_v3(locator, &serial)
				  : kind == 1 ? cluster_ko_copy_begin_v3(locator, &serial)
							  : cluster_ko_build_begin_v3(locator, &serial));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, &sample));
		UT_ASSERT(cluster_ko_create_end_v3(serial, true));
	}
}

UT_TEST(test_buffer_copy_exact_owner_and_failed_scope_retain_obligation)
{
	for (unsigned fault = 0; fault < 11; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1520 + fault);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoCurrentAdmissionV3 sample, rejected;
		RelFileLocator locator = request.base.key.locator;
		uint64 serial;

		UT_ASSERT(cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 2, &serial));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, &sample));
		switch (fault) {
		case 0:
			CurrentResourceOwner = (ResourceOwner)2;
			break;
		case 1:
			MyProcPid++;
			break;
		case 2:
			writer.claim.identity.origin_owner_incarnation++;
			break;
		case 3:
			current_epoch++;
			break;
		case 4:
			storage.extend_work[ko_create_slot].serial++;
			break;
		case 5:
			fixture_recovering = true;
			break;
		case 6:
			cluster_interconnect_tier = CLUSTER_IC_TIER_2;
			break;
		case 7:
			storage.peer_fences[handle.slot].state = CLUSTER_KO_PEER_FENCE_READY;
			break;
		case 8:
			cluster_ko_create_abort_v3(serial);
			break;
		case 9:
			ko_shared_backend_exit(1, (Datum)0);
			break;
		case 10:
			pg_atomic_write_u64(&storage.peer_admission_revision, UINT64_MAX);
			break;
		}
		UT_ASSERT(!cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 1, &rejected));
		UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, MAIN_FORKNUM, 0));
		UT_ASSERT(storage.extend_work[ko_create_slot].used);
		if (fault == 8 || fault == 9) {
			ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
			UT_ASSERT(storage.extend_work[ko_create_slot].failed);
			UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
		}
		cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	}
}

UT_TEST(test_buffer_copy_samples_expire_across_revision_and_new_lifetime)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1540);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoCurrentAdmissionV3 sample, fresh;
	RelFileLocator locator = request.base.key.locator;
	uint64 serial, next;

	UT_ASSERT(cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 1, &serial));
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
	UT_ASSERT(cluster_ko_buffer_copy_target_v3(locator, serial, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT_EQ(sample.target.extension_serial, serial); /* Even before a fence exists. */
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&sample, locator, MAIN_FORKNUM, 0));
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, MAIN_FORKNUM, 0, &fresh));
	UT_ASSERT(cluster_ko_peer_current_valid_v3(&fresh, locator, MAIN_FORKNUM, 0));
	UT_ASSERT(cluster_ko_create_end_v3(serial, true));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&fresh, locator, MAIN_FORKNUM, 0));
	memset(&storage.peer_fences[handle.slot], 0, sizeof(storage.peer_fences[handle.slot]));
	UT_ASSERT(cluster_ko_buffer_copy_begin_v3(locator, MAIN_FORKNUM, 1, &next));
	UT_ASSERT(next != serial);
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, next));
	UT_ASSERT(cluster_ko_buffer_copy_target_v3(locator, next, MAIN_FORKNUM, 0, &sample));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&fresh, locator, MAIN_FORKNUM, 0));
	UT_ASSERT(cluster_ko_create_end_v3(next, true));
}

UT_TEST(test_create_reference_outlives_exact_space_children_and_blocks_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1400);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	RelFileLocator locator = request.base.key.locator, other = locator;
	ClusterKoPeerAdmissionV3 read;
	uint64 parent, child, sampled;
	const char *reason;

	UT_ASSERT(cluster_ko_create_begin_v3(locator, &parent));
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, parent));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(cluster_ko_create_current_v3(locator, &sampled));
	UT_ASSERT_EQ(sampled, parent);
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(locator, &read));
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 0, &read));
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &child, NULL));
	other.relNumber++;
	UT_ASSERT(!cluster_ko_extend_begin_v3(other, SPACE_FORKNUM, &child, NULL));
	for (unsigned i = 0; i < 2; i++) {
		UT_ASSERT(cluster_ko_extend_begin_v3(locator, SPACE_FORKNUM, &child, NULL));
		UT_ASSERT(child != parent);
		UT_ASSERT(!cluster_ko_create_end_v3(parent, true));
		UT_ASSERT(cluster_ko_create_current_v3(locator, &sampled));
		UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, SPACE_FORKNUM));
		UT_ASSERT(cluster_ko_extend_write_done_v3(locator, SPACE_FORKNUM));
		UT_ASSERT(cluster_ko_extend_end_v3(child));
		UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	}
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(cluster_ko_create_end_v3(parent, true));
	UT_ASSERT(!cluster_ko_create_current_v3(locator, &sampled));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_create_begin_v3(locator, &parent));
}

UT_TEST(test_create_capacity_reserves_progress_for_every_accepted_constructor)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1403);
	ClusterKoExtendWorkV3 parents[CLUSTER_KO_SHARED_CAPACITY];
	uint32 slots[CLUSTER_KO_SHARED_CAPACITY];
	RelFileLocator locator = request.base.key.locator;
	unsigned accepted = 0;
	int32 first_pid = MyProcPid;
	uint64 serial;
	bool retry = false;

	/* Model distinct backend-local variables; every shared reference is
	 * created by the real admission function, never filled by the fixture. */
	for (; accepted < CLUSTER_KO_SHARED_CAPACITY; accepted++) {
		memset(&ko_create_local, 0, sizeof(ko_create_local));
		ko_create_owner = NULL;
		MyProcPid = first_pid + accepted;
		if (!cluster_ko_create_begin_v3(locator, &serial))
			break;
		parents[accepted] = ko_create_local;
		slots[accepted] = ko_create_slot;
	}
	UT_ASSERT(accepted > 0 && accepted < CLUSTER_KO_SHARED_CAPACITY);
	memset(&ko_create_local, 0, sizeof(ko_create_local));
	ko_create_owner = NULL;
	MyProcPid = first_pid + CLUSTER_KO_SHARED_CAPACITY;
	/* An unrelated extension cannot consume promised child capacity. */
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, &retry));
	UT_ASSERT(retry);
	for (unsigned i = 0; i < accepted; i++) {
		bool began;
		ko_create_local = parents[i];
		ko_create_slot = slots[i];
		ko_create_owner = CurrentResourceOwner;
		ko_create_aborting = ko_create_write_armed = false;
		MyProcPid = parents[i].pid;
		for (unsigned page = 0; page < 2; page++) {
			began = cluster_ko_extend_begin_v3(locator, SPACE_FORKNUM, &serial, &retry);
			UT_ASSERT(began);
			if (began) {
				UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, SPACE_FORKNUM));
				UT_ASSERT(cluster_ko_extend_write_done_v3(locator, SPACE_FORKNUM));
				UT_ASSERT(cluster_ko_extend_end_v3(serial));
			}
		}
		UT_ASSERT(cluster_ko_create_end_v3(parents[i].serial, true));
	}
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!storage.extend_work[i].used);
	MyProcPid = first_pid;
}

UT_TEST(test_create_rejects_existing_fence_capacity_and_reused_owner)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1401);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	RelFileLocator locator = request.base.key.locator;
	uint64 serial = 42, duplicate;

	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_create_begin_v3(locator, &serial));
	UT_ASSERT_EQ(serial, 0);
	request = peer_fence_fixture(1402);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		storage.extend_work[i].used = true;
		storage.extend_work[i].serial = i + 1;
	}
	UT_ASSERT(!cluster_ko_create_begin_v3(locator, &serial));
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT_EQ(storage.extend_work[i].serial, i + 1);
	memset(storage.extend_work, 0, sizeof(storage.extend_work));
	storage.extend_serial = UINT64_MAX;
	UT_ASSERT(!cluster_ko_create_begin_v3(locator, &serial));
	storage.extend_serial = 0;
	UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
	UT_ASSERT(!cluster_ko_create_begin_v3(locator, &duplicate));
	CurrentResourceOwner = (ResourceOwner)2;
	UT_ASSERT(!cluster_ko_create_current_v3(locator, &duplicate));
	UT_ASSERT(!cluster_ko_create_end_v3(serial, true));
	CurrentResourceOwner = (ResourceOwner)1;
	UT_ASSERT(cluster_ko_create_end_v3(serial, false));
}

UT_TEST(test_create_source_epoch_and_exact_slot_drift_never_grants_child)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1410 + fault);
		RelFileLocator locator = request.base.key.locator;
		uint64 serial, sampled, child;
		const char *reason;
		UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
		UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		if (fault == 0)
			writer.claim.identity.origin_owner_incarnation++;
		if (fault == 1)
			current_epoch++;
		if (fault == 2)
			storage.extend_work[ko_create_slot].serial++;
		if (fault == 3)
			fixture_recovering = true;
		if (fault == 4)
			cluster_interconnect_tier = CLUSTER_IC_TIER_2;
		UT_ASSERT(!cluster_ko_create_current_v3(locator, &sampled));
		UT_ASSERT_EQ(sampled, 0);
		UT_ASSERT(!cluster_ko_extend_begin_v3(locator, SPACE_FORKNUM, &child, NULL));
		UT_ASSERT(!cluster_ko_create_end_v3(serial, true));
		UT_ASSERT(storage.extend_work[ko_create_slot].used);
		UT_ASSERT_EQ(storage.extend_work[ko_create_slot].failed, fault != 2);
		if (fault == 2)
			UT_ASSERT_EQ(storage.extend_work[ko_create_slot].serial, serial + 1);
		else if (fault < 3)
			UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
		cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	}
}

UT_TEST(test_create_error_keeps_partial_io_until_original_after_locks_owner)
{
	for (unsigned armed = 0; armed < 2; armed++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(1420 + armed);
		RelFileLocator locator = request.base.key.locator;
		uint64 serial, sampled;
		const char *reason;
		UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
		if (armed)
			UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
		SpinLockAcquire(&storage.shared_lock);
		cluster_ko_create_abort_v3(serial);
		SpinLockRelease(&storage.shared_lock);
		UT_ASSERT(!cluster_ko_create_current_v3(locator, &sampled));
		ko_shared_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
		UT_ASSERT(storage.extend_work[ko_create_slot].used);
		ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
		UT_ASSERT_EQ(storage.extend_work[ko_create_slot].used, armed != 0);
		UT_ASSERT_EQ(storage.extend_work[ko_create_slot].failed, armed != 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason),
					 armed ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_READY);
	}
}

UT_TEST(test_create_backend_exit_never_retires_partial_creation)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1422);
	RelFileLocator locator = request.base.key.locator;
	uint64 serial, sampled;
	const char *reason;
	UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
	UT_ASSERT(cluster_ko_create_write_begin_v3(locator, serial));
	ko_shared_backend_exit(1, (Datum)0);
	ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, true, NULL);
	UT_ASSERT(storage.extend_work[ko_create_slot].used);
	UT_ASSERT(storage.extend_work[ko_create_slot].failed);
	UT_ASSERT_EQ(storage.extend_work[ko_create_slot].serial, serial);
	UT_ASSERT(!cluster_ko_create_current_v3(locator, &sampled));
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
}

UT_TEST(test_extension_attempt_blocks_ready_and_only_reads_its_original_space)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(980);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerAdmissionV3 read;
	RelFileLocator locator = request.base.key.locator;
	uint64 serial = 0, nested = 0;
	const char *reason;

	UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
	UT_ASSERT(serial != 0);
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &nested, NULL));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(locator, &read));
	UT_ASSERT(cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 0, &read));
	UT_ASSERT(cluster_ko_peer_read_current_v3(&read, locator, SPACE_FORKNUM, 0));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&read, locator));
	UT_ASSERT(!cluster_ko_peer_read_current_v3(&read, locator, SPACE_FORKNUM, 1));
	UT_ASSERT(cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 1, &read));
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(locator, MAIN_FORKNUM, 44, &read));
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 2, &read));
	UT_ASSERT(!cluster_ko_extend_write_begin_v3(locator, FSM_FORKNUM));
	UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, MAIN_FORKNUM));
	UT_ASSERT(!cluster_ko_extend_end_v3(serial + 1));
	CurrentResourceOwner = (ResourceOwner)2;
	UT_ASSERT(!cluster_ko_extend_end_v3(serial));
	CurrentResourceOwner = (ResourceOwner)1;
	MyProcPid++;
	UT_ASSERT(!cluster_ko_extend_write_done_v3(locator, MAIN_FORKNUM));
	UT_ASSERT(!cluster_ko_extend_end_v3(serial));
	MyProcPid--;
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(cluster_ko_extend_write_done_v3(locator, MAIN_FORKNUM));
	UT_ASSERT(cluster_ko_extend_end_v3(serial));
	UT_ASSERT(!cluster_ko_peer_read_current_v3(&read, locator, SPACE_FORKNUM, 1));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
}

UT_TEST(test_exact_cleaner_current_admission_preserves_finite_owner)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(994);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoCurrentAdmissionV3 current = { 0 }, rejected = { 0 };
	RelFileLocator other = request.base.key.locator;
	cleaner_scope_fixture(&request);
	UT_ASSERT(cluster_ko_cleaner_enter_v3(cleaner_locator, &cleaner_scope));
	MyAuxProcType = SinvalBcastProcess;
	MyBackendType = B_SINVAL_BCAST;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	MyAuxProcType = UndoCleanerProcess;
	MyBackendType = B_UNDO_CLEANER;
	UT_ASSERT(cluster_ko_peer_current_begin_v3(cleaner_locator, MAIN_FORKNUM, 44, &current));
	SpinLockAcquire(&storage.shared_lock);
	UT_ASSERT(cluster_ko_peer_current_valid_v3(&current, cleaner_locator, MAIN_FORKNUM, 44));
	SpinLockRelease(&storage.shared_lock);
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&current.target, cleaner_locator));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, cleaner_locator, MAIN_FORKNUM, 45));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(cleaner_locator, MAIN_FORKNUM, 45, &rejected));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(cleaner_locator, FSM_FORKNUM, 44, &rejected));
	UT_ASSERT(cluster_ko_peer_current_begin_v3(cleaner_locator, SPACE_FORKNUM, 0, &rejected));
	other.relNumber++;
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, other, MAIN_FORKNUM, 44));
	MyProcPid++;
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, cleaner_locator, MAIN_FORKNUM, 44));
	MyProcPid--;
	MyAuxProcType = SinvalBcastProcess;
	MyBackendType = B_SINVAL_BCAST;
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, cleaner_locator, MAIN_FORKNUM, 44));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	MyAuxProcType = UndoCleanerProcess;
	MyBackendType = B_UNDO_CLEANER;
	cluster_ko_cleaner_leave_v3(cleaner_locator, &cleaner_scope);
	cleaner_scope_live = false;
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, cleaner_locator, MAIN_FORKNUM, 44));
}

UT_TEST(test_exact_extension_current_admission_expires_with_original_attempt)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(995);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoCurrentAdmissionV3 current = { 0 }, rejected = { 0 };
	RelFileLocator locator = request.base.key.locator;
	uint64 serial;
	UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 1, &current));
	SpinLockAcquire(&storage.shared_lock);
	UT_ASSERT(cluster_ko_peer_current_valid_v3(&current, locator, SPACE_FORKNUM, 1));
	SpinLockRelease(&storage.shared_lock);
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, locator, SPACE_FORKNUM, 0));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, MAIN_FORKNUM, 44, &rejected));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 2, &rejected));
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, SPACE_FORKNUM, 0, &rejected));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&current.target, locator));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	cluster_ko_extend_abort_v3(serial);
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, locator, SPACE_FORKNUM, 1));
	UT_ASSERT(cluster_ko_extend_end_v3(serial));
}

UT_TEST(test_current_sample_is_exact_target_not_generic_read_permission)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(996);
	ClusterKoCurrentAdmissionV3 current = { 0 };
	RelFileLocator locator = request.base.key.locator;
	UT_ASSERT(cluster_ko_peer_current_begin_v3(locator, MAIN_FORKNUM, 44, &current));
	UT_ASSERT(cluster_ko_peer_current_valid_v3(&current, locator, MAIN_FORKNUM, 44));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, locator, MAIN_FORKNUM, 45));
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, locator, FSM_FORKNUM, 44));
	UT_ASSERT(!cluster_ko_peer_current_begin_v3(locator, InvalidForkNumber, 44, &current));
	UT_ASSERT(
		!cluster_ko_peer_current_begin_v3(locator, MAIN_FORKNUM, InvalidBlockNumber, &current));
	pg_atomic_fetch_add_u64(&storage.peer_admission_revision, 1);
	UT_ASSERT(!cluster_ko_peer_current_valid_v3(&current, locator, MAIN_FORKNUM, 44));
}

UT_TEST(test_extension_error_cannot_retire_an_unmaterialized_reservation)
{
	for (int armed = 0; armed < 2; armed++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(981 + armed);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		RelFileLocator locator = request.base.key.locator;
		uint64 serial;
		const char *reason;

		UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
		if (armed)
			UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, MAIN_FORKNUM));
		UT_ASSERT_EQ(cluster_ko_extend_end_v3(serial), armed == 0);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason),
					 armed ? CLUSTER_NORMAL_STOP_INVALID : CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT_EQ(fixture_completed_fence_ready(&request, &handle), armed == 0);
		UT_ASSERT(!cluster_ko_extend_write_done_v3(locator, MAIN_FORKNUM));
		UT_ASSERT(!cluster_ko_extend_end_v3(serial));
	}
}

UT_TEST(test_extension_scope_refuses_source_owner_and_registry_drift)
{
	for (int fault = 0; fault < 5; fault++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(987 + fault);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoPeerAdmissionV3 read;
		RelFileLocator locator = request.base.key.locator;
		uint64 serial;

		UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 0, &read));
		if (fault == 0)
			writer.claim.identity.origin_owner_incarnation++;
		if (fault == 1)
			current_epoch++;
		if (fault == 2)
			storage.peer_fences[handle.slot].request.base.key.database_incarnation++;
		if (fault == 3)
			storage.extend_work[ko_extend_slot].serial++;
		if (fault == 4)
			MyProcPid++;
		UT_ASSERT(!cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 0, &read));
		if (fault == 4)
			MyProcPid--;
		UT_ASSERT_EQ(cluster_ko_extend_end_v3(serial), fault != 3);
	}
}

UT_TEST(test_extension_capacity_and_serial_never_recycle_running_work)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(996);
	RelFileLocator locator = request.base.key.locator;
	uint64 serial = 99;
	bool retry = false;
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerAdmissionV3 read;

	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, InvalidForkNumber, &serial, NULL));
	UT_ASSERT_EQ(serial, 0);
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAX_FORKNUM + 1, &serial, NULL));
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		storage.extend_work[i].used = true;
		storage.extend_work[i].serial = i + 1;
	}
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, &retry));
	UT_ASSERT(retry);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT_EQ(storage.extend_work[i].serial, i + 1);
	memset(storage.extend_work, 0, sizeof(storage.extend_work));
	storage.extend_serial = UINT64_MAX;
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, &retry));
	UT_ASSERT(!retry);
	UT_ASSERT_EQ(storage.extend_serial, UINT64_MAX);
	storage.extend_serial = 0;
	pg_atomic_write_u64(&storage.peer_admission_revision, 0);
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
	pg_atomic_write_u64(&storage.peer_admission_revision, UINT64_MAX);
	UT_ASSERT(!cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
	pg_atomic_write_u64(&storage.peer_admission_revision, 1);
	UT_ASSERT(cluster_ko_extend_begin_v3(locator, FSM_FORKNUM, &serial, NULL));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	/* Positional auxiliary extension has no canonical MAIN reservation. */
	UT_ASSERT(!cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 1, &read));
	UT_ASSERT(cluster_ko_extend_end_v3(serial));
}

UT_TEST(test_extension_error_expires_locally_then_retires_only_after_original_locks)
{
	for (int armed = 0; armed < 2; armed++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(998 + armed);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterKoPeerAdmissionV3 read;
		RelFileLocator locator = request.base.key.locator;
		ResourceOwner owner = CurrentResourceOwner;
		uint64 serial;

		UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(cluster_ko_peer_read_begin_v3(locator, SPACE_FORKNUM, 0, &read));
		if (armed)
			UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, MAIN_FORKNUM));
		/* ERROR may still own a content lock. Even the object lock being
		 * unavailable cannot prevent expiring this process-local scope. */
		SpinLockAcquire(&storage.shared_lock);
		cluster_ko_extend_abort_v3(serial);
		SpinLockRelease(&storage.shared_lock);
		UT_ASSERT(!cluster_ko_peer_read_current_v3(&read, locator, SPACE_FORKNUM, 0));
		UT_ASSERT(!cluster_ko_extend_write_begin_v3(locator, MAIN_FORKNUM));
		ko_shared_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, false, NULL);
		UT_ASSERT(storage.extend_work[ko_extend_slot].used);
		CurrentResourceOwner = (ResourceOwner)2;
		ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
		UT_ASSERT(storage.extend_work[ko_extend_slot].used);
		CurrentResourceOwner = owner;
		ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, false, NULL);
		UT_ASSERT_EQ(storage.extend_work[ko_extend_slot].used, armed != 0);
		UT_ASSERT_EQ(storage.extend_work[ko_extend_slot].failed, armed != 0);
		UT_ASSERT(!cluster_ko_extend_active_v3());
	}
}

UT_TEST(test_extension_backend_exit_retains_exact_unfinished_work_for_recovery)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1001);
	RelFileLocator locator = request.base.key.locator;
	const char *reason;
	uint64 serial;

	UT_ASSERT(cluster_ko_extend_begin_v3(locator, MAIN_FORKNUM, &serial, NULL));
	UT_ASSERT(cluster_ko_extend_write_begin_v3(locator, MAIN_FORKNUM));
	UT_ASSERT(resource_callback == ko_shared_resource_release);
	UT_ASSERT(exit_callback == ko_shared_backend_exit);
	ko_shared_backend_exit(1, (Datum)0);
	ko_shared_resource_release(RESOURCE_RELEASE_AFTER_LOCKS, false, true, NULL);
	UT_ASSERT(storage.extend_work[ko_extend_slot].used);
	UT_ASSERT(storage.extend_work[ko_extend_slot].failed);
	UT_ASSERT_EQ(storage.extend_work[ko_extend_slot].serial, serial);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(!cluster_ko_extend_write_done_v3(locator, MAIN_FORKNUM));
}

UT_TEST(test_peer_fence_closes_new_admission_and_invalidates_prior_sample)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(904);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterKoPeerAdmissionV3 before, after, other;
	RelFileLocator unrelated = request.base.key.locator;
	unrelated.relNumber++;
	UT_ASSERT(cluster_ko_peer_admission_begin_v3(request.base.key.locator, &before));
	UT_ASSERT(cluster_ko_peer_admission_current_v3(&before, request.base.key.locator));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&before, unrelated));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&before, request.base.key.locator));
	memset(&after, 0xa5, sizeof(after));
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(request.base.key.locator, &after));
	UT_ASSERT_EQ(after.revision, 0);
	UT_ASSERT(cluster_ko_peer_admission_begin_v3(unrelated, &other));
	UT_ASSERT(cluster_ko_peer_admission_current_v3(&other, unrelated));
	/* Repeated registration cannot churn unrelated producer samples. */
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(cluster_ko_peer_admission_current_v3(&other, unrelated));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(request.base.key.locator, &after));
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
										request.base.origin_boot, request.base.peer_boot,
										request.base.batch_id));
	UT_ASSERT(!cluster_ko_peer_admission_begin_v3(request.base.key.locator, &after));
}

UT_TEST(test_peer_admission_current_never_takes_object_lock_or_renews_identity)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(905);
	ClusterKoPeerAdmissionV3 sample;
	UT_ASSERT(cluster_ko_peer_admission_begin_v3(request.base.key.locator, &sample));
	SpinLockAcquire(&storage.shared_lock);
	/* This validation is used under the producer's own lock; a second
	 * object-lock acquisition would deadlock this deterministic case. */
	UT_ASSERT(cluster_ko_peer_admission_current_v3(&sample, request.base.key.locator));
	SpinLockRelease(&storage.shared_lock);
	sample.revision = 0;
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&sample, request.base.key.locator));
	sample.revision = UINT64_MAX;
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(&sample, request.base.key.locator));
	UT_ASSERT(!cluster_ko_peer_admission_current_v3(NULL, request.base.key.locator));
}

UT_TEST(test_retained_delivery_sample_expires_at_ready_seal)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(934);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	uint64 before, active, after, sealed;

	UT_ASSERT(cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &before));
	UT_ASSERT(cluster_ko_peer_delivery_current_v3(before));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(!cluster_ko_peer_delivery_current_v3(before));
	UT_ASSERT(cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &active));
	UT_ASSERT(cluster_ko_peer_delivery_current_v3(active));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT(!cluster_ko_peer_delivery_current_v3(active));
	sealed = pg_atomic_read_u64(&storage.peer_admission_revision);
	UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &after));
	UT_ASSERT_EQ(after, 0);
	UT_ASSERT(cluster_ko_peer_fence_ready_v3(&request, &handle));
	UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision), sealed);
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
										request.base.origin_boot, request.base.peer_boot,
										request.base.batch_id));
	UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &after));
	UT_ASSERT_EQ(after, 0);
}

UT_TEST(test_retained_delivery_sample_rejects_invalid_and_recovery_state)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(935);
	RelFileLocator bad = request.base.key.locator;
	uint64 revision;

	UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(request.base.key.locator, NULL));
	bad.relNumber = 0;
	UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(bad, &revision));
	UT_ASSERT_EQ(revision, 0);
	for (int kind = 0; kind < 2; kind++) {
		pg_atomic_write_u64(&storage.peer_admission_revision, kind ? UINT64_MAX : 0);
		UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &revision));
		UT_ASSERT_EQ(revision, 0);
		UT_ASSERT(!cluster_ko_peer_delivery_current_v3(kind ? UINT64_MAX : 0));
	}
	pg_atomic_write_u64(&storage.peer_admission_revision, 1);
	UT_ASSERT(cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &revision));
	fixture_recovering = true;
	UT_ASSERT(!cluster_ko_peer_delivery_current_v3(revision));
	UT_ASSERT(!cluster_ko_peer_delivery_begin_v3(request.base.key.locator, &revision));
	UT_ASSERT_EQ(revision, 0);
}

UT_TEST(test_ready_seal_revision_never_wraps_or_reuses_old_sample)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(936);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	pg_atomic_write_u64(&storage.peer_admission_revision, UINT64_MAX - 1);
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision), UINT64_MAX - 1);
}

UT_TEST(test_peer_fence_revision_never_uses_zero_or_wraps)
{
	const uint64 invalid[] = { 0, UINT64_MAX - 1, UINT64_MAX };

	for (unsigned i = 0; i < lengthof(invalid); i++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(906 + i);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		pg_atomic_write_u64(&storage.peer_admission_revision, invalid[i]);
		UT_ASSERT(!cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT_EQ(storage.peer_fence_serial, 0);
		UT_ASSERT_EQ(pg_atomic_read_u64(&storage.peer_admission_revision), invalid[i]);
	}
}

UT_TEST(test_peer_fence_commit_needs_exact_ready_operation)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(301);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	const char *reason;

	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(!cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	/* Wrong boot/batch does not match this operation. Wrong epoch or target
	 * boot for its exact key cannot silently terminate the retained fence. */
	UT_ASSERT(!cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch + 1,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT(!cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot + 1, request.base.batch_id));
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot + 1, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
	/* A marker does not erase this node's unsent reply obligation. */
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_PENDING);
	request.base.verb = CLUSTER_KO_SHARED_ACK;
	request.base.status = CLUSTER_KO_SHARED_DONE;
	UT_ASSERT(ko_shared_enqueue_v3(&request, v3_route_generation));
	shared_send_tick();
	UT_ASSERT_EQ(ack_count, 1);
	UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(record_count, 0);
}

UT_TEST(test_peer_fence_replay_retains_full_identity_and_revision)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(302);
	ClusterKoSharedMessageV3 changed;
	ClusterKoPeerFenceHandleV3 first, next, stale;
	ClusterKoPeerFenceStateV3 state;

	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &first, &state));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &next, &state));
	UT_ASSERT_EQ(first.slot, next.slot);
	UT_ASSERT_EQ(first.serial, next.serial);
	changed = request;
	changed.space_mutation_token++;
	UT_ASSERT(!cluster_ko_peer_fence_begin_v3(&changed, &next, &state));
	UT_ASSERT(!fixture_completed_fence_ready(&changed, &first));
	stale = first;
	stale.serial++;
	UT_ASSERT(!fixture_completed_fence_ready(&request, &stale));
	UT_ASSERT(fixture_completed_fence_ready(&request, &first));
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	/* A delayed duplicate must observe the original terminal, not reserve
	 * fresh work, even while the originating AX would still be held. */
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &next, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	UT_ASSERT_EQ(first.serial, next.serial);
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
}

UT_TEST(test_peer_fence_terminal_is_not_a_maximum_batch_watermark)
{
	ClusterKoSharedMessageV3 lower = peer_fence_fixture(303), higher = lower;
	ClusterKoPeerFenceHandleV3 lh, hh;
	ClusterKoPeerFenceStateV3 state;

	higher.base.batch_id++;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&lower, &lh, &state));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&higher, &hh, &state));
	UT_ASSERT(fixture_completed_fence_ready(&higher, &hh));
	UT_ASSERT(cluster_ko_peer_commit_v3(higher.base.origin_node, higher.base.epoch,
		higher.base.origin_boot, higher.base.peer_boot, higher.base.batch_id));
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&lower, &lh, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	ko_shared_backend_exit(0, (Datum)0);
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&higher, &hh, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_COMMITTED);
}

UT_TEST(test_peer_fence_capacity_does_not_delete_old_terminal)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(400);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;

	for (int i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		request.base.batch_id = 400 + i;
		request.base.key.locator.relNumber = local_scan_rel_number = 99 + i;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
		UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
			request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	}
	request.base.batch_id++;
	request.base.key.locator.relNumber++;
	UT_ASSERT(!cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	request.base.batch_id = 400;
	request.base.key.locator.relNumber = local_scan_rel_number = 99;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_COMMITTED);
}

UT_TEST(test_peer_fence_terminal_gc_requires_local_quiescence)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1100);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;

	for (int i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		request.base.batch_id = 1100 + i;
		request.base.key.locator.relNumber = local_scan_rel_number = 99 + i;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
		UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
											request.base.origin_boot, request.base.peer_boot,
											request.base.batch_id));
		storage.peer_fences[handle.slot].physical_applied = true;
		fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
	}
	request.base.batch_id = 1100;
	request.base.key.locator.relNumber = local_scan_rel_number = 99;
	UT_ASSERT(storage.peer_fences[0].state == CLUSTER_KO_PEER_FENCE_COMMITTED);
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_EMPTY);
	UT_ASSERT_EQ(storage.peer_fence_serial, CLUSTER_KO_SHARED_CAPACITY);
}

UT_TEST(test_peer_fence_rollback_gc_requires_exact_absent_holder)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(1200);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	ClusterGesHolderProbe reply;

	for (int i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		request.base.batch_id = 1200 + i;
		request.base.key.locator.relNumber = local_scan_rel_number = 99 + i;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
		storage.peer_fences[handle.slot].physical_applied = true;
		fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
		if (i != 0) {
			UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
												request.base.origin_boot, request.base.peer_boot,
												request.base.batch_id));
			storage.peer_fences[handle.slot].physical_applied = false;
			storage.peer_fences[handle.slot].ack_queued = false;
		}
	}
	request.base.batch_id = 1200;
	request.base.key.locator.relNumber = local_scan_rel_number = 99;
	handle.slot = 0;
	handle.serial = storage.peer_fences[0].serial;
	holder_probe_sends = 0;
	holder_probe_send_ok = true;
	holder_probe_clock = 1;
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);

	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 1);
	reply = holder_probe_sent;
	reply.reply = true;
	reply.observation = CLUSTER_GRD_HOLDER_PRESENT;
	reply.mode = AccessExclusiveLock;
	cluster_ko_peer_holder_observed(request.ax_master_node, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);

	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	holder_probe_clock += 100000;
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	reply = holder_probe_sent;
	reply.reply = true;
	reply.observation = CLUSTER_GRD_HOLDER_ABSENT;
	reply.mode = NoLock;
	cluster_ko_peer_holder_observed(request.ax_master_node, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_EMPTY);
}

/* Keep the other accepted operations ACTIVE so pressure persists while the
 * real SI/LMON query state machine drives the one completed physical owner. */
static ClusterKoSharedMessageV3
fixture_holder_gc_pressure(uint64 batch, bool all_ready)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(batch);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;

	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		request.base.batch_id = batch + i;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		if (i == 0 || all_ready) {
			UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
			fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
		}
	}
	request.base.batch_id = batch;
	holder_probe_sends = holder_si_wakes = 0;
	holder_probe_send_ok = true;
	holder_probe_clock = 1;
	return request;
}

static void
fixture_holder_lmon_tick(void)
{
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
}

static void
fixture_holder_reply(int32 master, ClusterGesHolderProbe reply,
					 ClusterGrdHolderObservation observation)
{
	reply.reply = true;
	reply.observation = observation;
	reply.mode = observation == CLUSTER_GRD_HOLDER_PRESENT ? AccessExclusiveLock : NoLock;
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_peer_holder_observed(master, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
}

UT_TEST(test_holder_begin_does_not_replace_inflight_query)
{
	ClusterKoPeerFenceHandleV3 h;
	ClusterGesHolderProbe pending;

	(void)fixture_holder_gc_pressure(1450, false);
	h.slot = 0;
	h.serial = storage.peer_fences[0].serial;
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	fixture_holder_lmon_tick();
	pending = holder_probe_sent;
	holder_probe_clock += 100000;
	UT_ASSERT(!cluster_ko_peer_holder_begin_v3(&h));
	UT_ASSERT_EQ(storage.peer_fences[0].holder_probe.nonce, pending.nonce);
}

UT_TEST(test_holder_gc_unknown_requeries_in_original_owner)
{
	ClusterKoSharedMessageV3 request = fixture_holder_gc_pressure(1400, false);
	ClusterGesHolderProbe first, second;

	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	fixture_holder_lmon_tick();
	UT_ASSERT_EQ(holder_probe_sends, 1);
	first = holder_probe_sent;
	fixture_holder_reply(request.ax_master_node, first, CLUSTER_GRD_HOLDER_UNKNOWN);
	holder_probe_clock += 100000;
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	fixture_holder_lmon_tick();
	UT_ASSERT_EQ(holder_probe_sends, 2);
	second = holder_probe_sent;
	UT_ASSERT_NE(first.nonce, second.nonce);
	/* A completed query's late duplicate cannot finish the new attempt. */
	holder_si_wakes = 0;
	fixture_holder_reply(request.ax_master_node, first, CLUSTER_GRD_HOLDER_ABSENT);
	UT_ASSERT_EQ(holder_si_wakes, 0);
	UT_ASSERT(!storage.peer_fences[0].holder_probe.reply);
	UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_READY);
	fixture_holder_reply(request.ax_master_node, second, CLUSTER_GRD_HOLDER_ABSENT);
	UT_ASSERT_EQ(holder_si_wakes, 1);
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_EMPTY);
}

UT_TEST(test_holder_gc_commit_consumes_exact_completed_query)
{
	for (unsigned before = 0; before < 2; before++)
		for (unsigned result = 0; result < 3; result++) {
			ClusterKoSharedMessageV3 request = fixture_holder_gc_pressure(1500, false);
			ClusterGesHolderProbe probe, stale;
			ClusterGrdHolderObservation observation = result == 0 ? CLUSTER_GRD_HOLDER_PRESENT
				: result == 1 ? CLUSTER_GRD_HOLDER_UNKNOWN : CLUSTER_GRD_HOLDER_ABSENT;

			UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
			fixture_holder_lmon_tick();
			probe = holder_probe_sent;
			if (before)
				fixture_holder_reply(request.ax_master_node, probe, observation);
			UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
				request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
			if (!before) {
				holder_si_wakes = 0;
				for (unsigned i = 0; i < 4; i++) {
					UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
					UT_ASSERT_EQ(storage.peer_fences[0].holder_probe.nonce, probe.nonce);
					UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_COMMITTED);
				}
				UT_ASSERT_EQ(holder_si_wakes, 0);
				stale = probe;
				stale.nonce++;
				fixture_holder_reply(request.ax_master_node, stale, observation);
				UT_ASSERT(!storage.peer_fences[0].holder_probe.reply);
				fixture_holder_reply(request.ax_master_node, probe, observation);
			}
			UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
			UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_EMPTY);
			/* Recycling a slot does not let the old query bind to its new serial. */
			{
				ClusterKoPeerFenceHandleV3 h;
				ClusterKoPeerFenceStateV3 state;
				request.base.batch_id += 100;
				request.base.key.locator.relNumber++;
				local_scan_rel_number = request.base.key.locator.relNumber;
				UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &h, &state));
				UT_ASSERT_EQ(h.slot, 0);
				UT_ASSERT(fixture_completed_fence_ready(&request, &h));
				fixture_peer_reply_accepted(&storage.peer_fences[h.slot]);
				UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
				holder_si_wakes = 0;
				fixture_holder_reply(request.ax_master_node, probe, observation);
				UT_ASSERT_EQ(holder_si_wakes, 0);
				UT_ASSERT(!storage.peer_fences[h.slot].holder_probe.reply);
			}
		}
}

UT_TEST(test_holder_gc_full_pending_has_no_self_wakeup)
{
	(void)fixture_holder_gc_pressure(1700, true);
	UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
	holder_si_wakes = 0;
	for (unsigned i = 0; i < 8; i++) {
		fixture_holder_lmon_tick();
		UT_ASSERT_EQ(holder_probe_sends, (i + 1) * 8);
		UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
	}
	UT_ASSERT_EQ(holder_si_wakes, 0);
	/* The existing retry remains bounded and does not replace any nonce. */
	fixture_holder_lmon_tick();
	UT_ASSERT_EQ(holder_probe_sends, 64);
	UT_ASSERT_EQ(storage.holder_probe_nonce, 64);
}

UT_TEST(test_holder_gc_completed_nonabsent_is_throttled_without_self_wakeup)
{
	for (unsigned unknown = 0; unknown < 2; unknown++) {
		ClusterKoSharedMessageV3 request = fixture_holder_gc_pressure(1800, true);
		ClusterGesHolderProbe replies[CLUSTER_KO_SHARED_CAPACITY];

		UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
		for (unsigned i = 0; i < 8; i++)
			fixture_holder_lmon_tick();
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
			replies[i] = storage.peer_fences[i].holder_probe;
			UT_ASSERT_NE(storage.peer_fences[i].holder_sent_at, 0);
			fixture_holder_reply(request.ax_master_node, replies[i], unknown
				? CLUSTER_GRD_HOLDER_UNKNOWN : CLUSTER_GRD_HOLDER_PRESENT);
		}
		UT_ASSERT_EQ(holder_si_wakes, 64);
		holder_si_wakes = 0;
		for (unsigned i = 0; i < 4; i++) {
			UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
			fixture_holder_lmon_tick();
		}
		UT_ASSERT_EQ(holder_si_wakes, 0);
		UT_ASSERT_EQ(holder_probe_sends, 64);
		holder_probe_clock += 100000;
		UT_ASSERT(cluster_ko_peer_fence_gc_tick_v3());
		UT_ASSERT_EQ(holder_si_wakes, 0); /* Only the LMON has new work. */
		UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
		fixture_holder_lmon_tick();
		UT_ASSERT_EQ(holder_probe_sends, 72);
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
			UT_ASSERT_EQ(storage.peer_fences[i].state, CLUSTER_KO_PEER_FENCE_READY);
			UT_ASSERT_NE(storage.peer_fences[i].holder_probe.nonce, replies[i].nonce);
		}
	}
}

/* The GES authentication boundary is explicit here. The companion real
 * GES/S3/S5 handoff suite checks the original exact grant implementation. */
static bool fresh_grant_current = true;
static int fresh_grant_checks;
static void (*fresh_grant_check_hook)(void);

bool
cluster_ges_relation_grant_is_current(const ClusterGesHwGrant *grant, const ClusterResId *resid,
	const ClusterGrdHolderId *holder, uint64 request_id, uint32 mode, bool dontwait)
{
	Assert(SpinLockFree(&storage.shared_lock));
	fresh_grant_checks++;
	if (fresh_grant_checks == 2 && fresh_grant_check_hook != NULL)
		fresh_grant_check_hook();
	return fresh_grant_current && grant->grant_observed && grant->cleanup_pending
		&& !grant->consumed && holder->node_id == cluster_node_id
		&& holder->cluster_epoch == current_epoch && holder->request_id == request_id
		&& grant->key.request_id == request_id && resid->type == LOCKTAG_RELATION
		&& mode >= AccessShareLock && mode <= AccessExclusiveLock;
}

static ClusterLockAcquireRequest
fresh_grant_fixture(const ClusterKoSharedMessageV3 *fence)
{
	ClusterLockAcquireRequest request = { 0 };

	fresh_grant_current = true;
	fresh_grant_checks = 0;
	fresh_grant_check_hook = NULL;
	request.resid = fence->ax_resid;
	request.op = CLUSTER_LOCK_OP_REQUEST;
	request.lockmode = AccessShareLock;
	request.holder = fence->ax_holder;
	request.holder.node_id = cluster_node_id;
	request.holder.request_id += 100;
	request.request_id = request.holder.request_id;
	request.ko_fence_request_id = request.request_id;
	request.ko_fence_serial_limit = cluster_ko_peer_fence_request_sample_v3();
	request.hw_grant.master = v3_route_master_node;
	request.hw_grant.master_generation = v3_route_generation;
	request.hw_grant.key.request_id = request.request_id;
	request.hw_grant.local_promoted = true;
	request.hw_grant.grant_observed = true;
	request.hw_grant.cleanup_pending = true;
	return request;
}

UT_TEST(test_peer_fence_fresh_grant_needs_original_request_sample)
{
	for (int fault = 0; fault < 12; fault++) {
		ClusterKoSharedMessageV3 fence = peer_fence_fixture(1300);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterLockAcquireRequest request;
		uint64 before = cluster_ko_peer_fence_request_sample_v3();

		if (fault == 6)
			fence.ax_holder.node_id = cluster_node_id;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&fence, &handle));
		fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
		request = fresh_grant_fixture(&fence);
		switch (fault) {
		case 0: request.ko_fence_serial_limit = 0; break;
		case 1: request.ko_fence_serial_limit = before; break;
		case 2: request.ko_fence_serial_limit = UINT64_MAX; break;
		case 3: request.ko_fence_request_id++; break;
		case 4: request.current_mode = ShareLock; break;
		case 5: request.op = CLUSTER_LOCK_OP_CONVERT; break;
		case 6:
			request.holder = fence.ax_holder;
			request.request_id = request.ko_fence_request_id
				= request.hw_grant.key.request_id = fence.ax_holder.request_id;
			break;
		case 7: request.hw_grant.local_promoted = false; break;
		case 8: request.hw_grant.consumed = true; break;
		case 9: request.hw_grant.grant_observed = false; break;
		case 10: request.hw_grant.cleanup_pending = false; break;
		case 11: fresh_grant_current = false; break;
		}
		UT_ASSERT(!cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_READY);
	}
}

UT_TEST(test_peer_fence_fresh_grant_accepts_local_and_remote_master_once)
{
	for (int local = 0; local <= 1; local++) {
		ClusterKoSharedMessageV3 fence = peer_fence_fixture(1301);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterLockAcquireRequest request;

		if (local)
			fence.ax_master_node = v3_route_master_node = cluster_node_id;
		/* Origin wire and peer-local generations need not have equal values. */
		fence.ax_master_generation = 27;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&fence, &handle));
		fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
		request = fresh_grant_fixture(&fence);
		/* Numeric request ordering is deliberately unrelated to causality. */
		request.request_id = request.ko_fence_request_id
			= request.hw_grant.key.request_id = request.holder.request_id = 1;
		holder_si_wakes = 0;
		UT_ASSERT(cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_EQ(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_EMPTY);
		UT_ASSERT_EQ(holder_si_wakes, 1);
		UT_ASSERT(!cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_EQ(holder_si_wakes, 1);
	}
}

UT_TEST(test_peer_fence_fresh_grant_cannot_clear_a_later_fence)
{
	ClusterKoSharedMessageV3 fence = peer_fence_fixture(1302);
	ClusterKoPeerFenceHandleV3 old, later;
	ClusterKoPeerFenceStateV3 state;
	ClusterLockAcquireRequest request;

	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &old, &state));
	UT_ASSERT(fixture_completed_fence_ready(&fence, &old));
	fixture_peer_reply_accepted(&storage.peer_fences[old.slot]);
	request = fresh_grant_fixture(&fence);
	fence.base.batch_id++;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &later, &state));
	UT_ASSERT(fixture_completed_fence_ready(&fence, &later));
	fixture_peer_reply_accepted(&storage.peer_fences[later.slot]);
	UT_ASSERT(cluster_ko_peer_fence_fresh_grant_v3(&request));
	UT_ASSERT_EQ(storage.peer_fences[old.slot].state, CLUSTER_KO_PEER_FENCE_EMPTY);
	UT_ASSERT_EQ(storage.peer_fences[later.slot].state, CLUSTER_KO_PEER_FENCE_READY);
}

UT_TEST(test_peer_fence_fresh_grant_keeps_full_cut_and_finite_work)
{
	for (int fault = 0; fault < 11; fault++) {
		ClusterKoSharedMessageV3 fence = peer_fence_fixture(1304);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterLockAcquireRequest request;
		ClusterKoPeerFenceV3 *entry;

		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&fence, &handle));
		entry = &storage.peer_fences[handle.slot];
		fixture_peer_reply_accepted(entry);
		request = fresh_grant_fixture(&fence);
		switch (fault) {
		case 0: entry->state = CLUSTER_KO_PEER_FENCE_ACTIVE; break;
		case 1: entry->ack_queued = false; break;
		case 2: entry->physical_applied = false; break;
		case 3: entry->holder_probe.nonce = 77; break;
		case 4:
			storage.cleaner_work[0].used = true;
			storage.cleaner_work[0].locator = fence.base.key.locator;
			break;
		case 5:
			storage.extend_work[0].used = true;
			storage.extend_work[0].locator = fence.base.key.locator;
			break;
		case 6:
			UT_ASSERT(ko_shared_enqueue_v3(&fence, v3_route_generation));
			break;
		case 7: v3_route_generation++; break;
		case 8: formation.membership.last_admitted_incarnation[1]++; break;
		case 9: request.hw_grant.master_generation++; break;
		case 10: cluster_interconnect_tier = CLUSTER_IC_TIER_2; break;
		}
		UT_ASSERT(!cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_NE(entry->state, CLUSTER_KO_PEER_FENCE_EMPTY);
	}
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
}

static int fresh_grant_drift;
static void
fresh_grant_mutate_during_proof(void)
{
	ClusterKoPeerFenceV3 *entry = &storage.peer_fences[0];

	switch (fresh_grant_drift) {
	case 0: entry->serial++; break;
	case 1: entry->encoded[40]++; break;
	case 2: entry->state = CLUSTER_KO_PEER_FENCE_ACTIVE; break;
	case 3: entry->ack_queued = false; break;
	case 4: entry->holder_probe.nonce++; break;
	case 5:
		storage.extend_work[0].used = true;
		storage.extend_work[0].locator = entry->request.base.key.locator;
		break;
	case 6: entry->reply_state = KO_PEER_REPLY_UNKNOWN; break;
	}
}

UT_TEST(test_peer_fence_fresh_grant_rechecks_after_unlocked_proof)
{
	for (fresh_grant_drift = 0; fresh_grant_drift < 7; fresh_grant_drift++) {
		ClusterKoSharedMessageV3 fence = peer_fence_fixture(1305);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;
		ClusterLockAcquireRequest request;

		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&fence, &handle, &state));
		UT_ASSERT_EQ(handle.slot, 0);
		UT_ASSERT(fixture_completed_fence_ready(&fence, &handle));
		fixture_peer_reply_accepted(&storage.peer_fences[handle.slot]);
		request = fresh_grant_fixture(&fence);
		fresh_grant_check_hook = fresh_grant_mutate_during_proof;
		UT_ASSERT(!cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_NE(storage.peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_EMPTY);
	}
	fresh_grant_check_hook = NULL;
}

UT_TEST(test_peer_reply_unaccepted_cannot_retire_through_commit_gc_or_grant)
{
	const uint8 states[] = { KO_PEER_REPLY_NONE, KO_PEER_REPLY_QUEUED,
		KO_PEER_REPLY_SENDING, KO_PEER_REPLY_UNKNOWN, KO_PEER_REPLY_REJECTED };

	for (unsigned n = 0; n < lengthof(states); n++) {
		ClusterKoSharedMessageV3 fence = fixture_holder_gc_pressure(1400, false);
		ClusterLockAcquireRequest request = fresh_grant_fixture(&fence);

		storage.peer_fences[0].reply_state = states[n];
		UT_ASSERT(cluster_ko_peer_commit_v3(fence.base.origin_node, fence.base.epoch,
			fence.base.origin_boot, fence.base.peer_boot, fence.base.batch_id));
		UT_ASSERT(!cluster_ko_peer_fence_gc_tick_v3());
		UT_ASSERT_EQ(holder_probe_sends, 0);
		UT_ASSERT(!cluster_ko_peer_fence_fresh_grant_v3(&request));
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_COMMITTED);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(NULL),
			states[n] >= KO_PEER_REPLY_UNKNOWN ? CLUSTER_NORMAL_STOP_INVALID
				: CLUSTER_NORMAL_STOP_PENDING);
	}
}

UT_TEST(test_peer_committed_request_cannot_reenter_ingress_or_physical_owner)
{
	for (int before = 0; before <= 1; before++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(500);
		ClusterKoPeerFenceHandleV3 handle;
		ClusterKoPeerFenceStateV3 state;

		real_space_reader = true;
		space_identity.key.locator.dbOid = 5;
		space_identity.sequence = 1;
		space_identity.operation = 88;
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
		if (before)
			enqueue_shared_v3(&request);
		UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
			request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
		if (!before) {
			enqueue_shared_v3(&request);
			UT_ASSERT_EQ(pg_atomic_read_u32(&ko_state->inbound_head),
				pg_atomic_read_u32(&ko_state->inbound_tail));
		}
		fixture_peer_drain();
		UT_ASSERT_EQ(flush_count, 0);
		UT_ASSERT_EQ(drop_count, 0);
		UT_ASSERT_EQ(maintenance_space_locks, 0);
		UT_ASSERT_EQ(ko_state->send_v3_count, 0);
		UT_ASSERT_EQ(pg_atomic_read_u32(&ko_state->inbound_head),
			pg_atomic_read_u32(&ko_state->inbound_tail));
		UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
		UT_ASSERT_EQ(state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	}
}

UT_TEST(test_peer_terminal_binds_operation_across_authenticated_publication_retarget)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(600);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;

	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(fixture_completed_fence_ready(&request, &handle));
	/* The original publication retry can retarget the same committed
	 * payload to a new admitted epoch. Operation source/boot/batch is
	 * unchanged, and this survivor still has the same local boot. */
	current_epoch++;
	UT_ASSERT(!cluster_ko_peer_commit_v3(request.base.origin_node, request.base.epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT(cluster_ko_peer_commit_v3(request.base.origin_node, current_epoch,
		request.base.origin_boot, request.base.peer_boot, request.base.batch_id));
	UT_ASSERT_EQ(ko_state->peer_fences[handle.slot].state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	/* Terminal consumption does not renew the old KO formation or READY. */
	UT_ASSERT_EQ(ko_state->peer_fences[handle.slot].request.base.epoch, request.base.epoch);
	UT_ASSERT(!fixture_completed_fence_ready(&request, &handle));
}

UT_TEST(test_peer_fence_shmem_creation_initializes_but_attachment_retains)
{
	reset_test();
	memset(ko_state->peer_fences, 0xa5, sizeof(ko_state->peer_fences));
	memset(ko_state->cleaner_work, 0xa5, sizeof(ko_state->cleaner_work));
	memset(ko_state->extend_work, 0xa5, sizeof(ko_state->extend_work));
	ko_state->extend_serial = 91;
	ko_state->peer_fence_serial = UINT64_MAX;
	IsUnderPostmaster = false;
	cluster_ko_shmem_init();
	IsUnderPostmaster = true;
	UT_ASSERT_EQ(ko_state->peer_fence_serial, 0);
	for (unsigned i = 0; i < CLUSTER_CTRC_CLEANER_WORKERS; i++) {
		UT_ASSERT(!ko_state->cleaner_work[i].used);
		UT_ASSERT_EQ(ko_state->cleaner_work[i].scope.serial, 0);
	}
	for (int i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		UT_ASSERT_EQ(ko_state->peer_fences[i].state, CLUSTER_KO_PEER_FENCE_EMPTY);
		UT_ASSERT_EQ(ko_state->peer_fences[i].serial, 0);
	}
	ko_state->peer_fences[0].state = CLUSTER_KO_PEER_FENCE_COMMITTED;
	ko_state->peer_fences[0].serial = ko_state->peer_fence_serial = 9;
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!ko_state->extend_work[i].used);
	UT_ASSERT_EQ(ko_state->extend_serial, 0);
	ko_state->extend_work[0].used = true;
	ko_state->extend_work[0].serial = 37;
	ko_state->extend_serial = 37;
	ko_state->cleaner_work[0].used = true;
	ko_state->cleaner_work[0].scope.serial = 12;
	cluster_ko_shmem_init();
	UT_ASSERT_EQ(ko_state->peer_fences[0].state, CLUSTER_KO_PEER_FENCE_COMMITTED);
	UT_ASSERT_EQ(ko_state->peer_fence_serial, 9);
	UT_ASSERT(ko_state->cleaner_work[0].used);
	UT_ASSERT_EQ(ko_state->cleaner_work[0].scope.serial, 12);
	UT_ASSERT(ko_state->extend_work[0].used);
	UT_ASSERT_EQ(ko_state->extend_work[0].serial, 37);
	UT_ASSERT_EQ(ko_state->extend_serial, 37);
}

UT_TEST(test_peer_holder_probe_exact_reply_is_observation_only)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(701);
	ClusterKoPeerFenceHandleV3 h;
	ClusterKoPeerFenceStateV3 state;
	ClusterGesHolderProbe reply;
	ClusterGrdHolderObservation observation;
	LOCKMODE mode;

	v3_route_generation = request.ax_master_generation + 10;
	holder_probe_sends = 0;
	holder_probe_send_ok = true;
	holder_probe_clock = 1;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &h, &state));
	UT_ASSERT(cluster_ko_peer_holder_begin_v3(&h));
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 1);
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 1);
	UT_ASSERT_EQ(holder_probe_sent.collector_generation, v3_route_generation);
	UT_ASSERT_EQ(ko_state->peer_fences[h.slot].request.ax_master_generation,
				 request.ax_master_generation);
	reply = holder_probe_sent;
	reply.reply = true;
	reply.observation = CLUSTER_GRD_HOLDER_PRESENT;
	reply.mode = AccessExclusiveLock;
	for (int field = 0; field < 6; field++) {
		ClusterGesHolderProbe bad = reply;
		if (field == 0)
			bad.nonce++;
		if (field == 1)
			bad.holder.request_id++;
		if (field == 2)
			bad.resid.field2++;
		if (field == 3)
			bad.collector_boot++;
		if (field == 4)
			bad.master_boot++;
		if (field == 5)
			bad.collector_generation++;
		cluster_ko_peer_holder_observed(request.ax_master_node, &bad);
		MyBackendType = B_SINVAL_BCAST;
		MyAuxProcType = SinvalBcastProcess;
		UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
		MyBackendType = B_LMON;
		MyAuxProcType = LmonProcess;
	}
	cluster_ko_peer_holder_observed(request.ax_master_node + 1, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_peer_holder_observed(request.ax_master_node, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	UT_ASSERT_EQ(observation, CLUSTER_GRD_HOLDER_PRESENT);
	UT_ASSERT_EQ(mode, AccessExclusiveLock);
	UT_ASSERT_EQ(ko_state->peer_fences[h.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	UT_ASSERT_EQ(flush_count, 0);
	UT_ASSERT_EQ(drop_count, 0);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT(fixture_completed_fence_ready(&request, &h));
	v3_route_generation++;
	UT_ASSERT(!cluster_ko_peer_fence_begin_v3(&request, &h, &state));
	UT_ASSERT(!fixture_completed_fence_ready(&request, &h));
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
}

UT_TEST(test_peer_holder_probe_refresh_retry_and_late_reply_keep_owner)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(702);
	ClusterKoPeerFenceHandleV3 h, stale;
	ClusterKoPeerFenceStateV3 state;
	ClusterGesHolderProbe old_reply, reply;
	ClusterGrdHolderObservation observation;
	LOCKMODE mode;

	holder_probe_sends = 0;
	holder_probe_send_ok = false;
	holder_probe_clock = 1;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &h, &state));
	UT_ASSERT(cluster_ko_peer_holder_begin_v3(&h));
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 1);
	old_reply = holder_probe_sent;
	holder_probe_clock += 100000;
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 2);
	UT_ASSERT_EQ(holder_probe_sent.nonce, old_reply.nonce);
	/* Complete the old observation before requesting a new nonce. */
	fixture_holder_reply(request.ax_master_node, old_reply, CLUSTER_GRD_HOLDER_PRESENT);
	holder_probe_clock += 100000;
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(cluster_ko_peer_holder_begin_v3(&h));
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	holder_probe_send_ok = true;
	cluster_ko_lmon_tick_v2();
	UT_ASSERT_EQ(holder_probe_sends, 3);
	UT_ASSERT_NE(holder_probe_sent.nonce, old_reply.nonce);
	reply = holder_probe_sent;
	old_reply.reply = reply.reply = true;
	old_reply.observation = reply.observation = CLUSTER_GRD_HOLDER_ABSENT;
	cluster_ko_peer_holder_observed(request.ax_master_node, &old_reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	MyBackendType = B_LMON;
	MyAuxProcType = LmonProcess;
	cluster_ko_peer_holder_observed(request.ax_master_node, &reply);
	MyBackendType = B_SINVAL_BCAST;
	MyAuxProcType = SinvalBcastProcess;
	UT_ASSERT(cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	UT_ASSERT_EQ(observation, CLUSTER_GRD_HOLDER_ABSENT);
	UT_ASSERT_EQ(ko_state->peer_fences[h.slot].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
	stale = h;
	stale.serial++;
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&stale, &observation, &mode));
	v3_route_generation++;
	UT_ASSERT(!cluster_ko_peer_holder_result_v3(&h, &observation, &mode));
	holder_probe_clock = 1;
}

static KoAxBinding
origin_marker_setup(void)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(912);
	KoAxBinding binding = { 0 };
	MyBackendType = B_BACKEND;
	MyAuxProcType = NotAnAuxProcess;
	space_identity.key.locator.dbOid = 5;
	space_identity.operation = 88;
	v3_local_ax = drive_v3_ack = true;
	binding.resid = request.ax_resid;
	binding.holder = request.ax_holder;
	binding.holder.node_id = cluster_node_id;
	v3_local_holder = binding.holder;
	binding.request_id = request.ax_request_id;
	binding.master_node = request.ax_master_node;
	binding.master_generation = request.ax_master_generation;
	return binding;
}

/* Prepare the native producer without consuming it, so faults can be placed
 * at its original allocator and publication boundaries. */
static void
v3_native_structure_setup(RelationData *relation)
{
	(void)origin_marker_setup();
	space_identity.sequence = 1;
	writer.claim.identity.origin_thread_id = 1;
	writer.claim.identity.thread_claim_created_at = 123;
	writer.claim.identity.root_lineage_seq = 1;
	writer.claim.identity.authority_uuid[0] = 17;
	writer.claim.max_config_generation = 1;
	writer.claim.claim_sha256[0] = 19;
	writer.timeline = 1;
	memset(relation, 0, sizeof(*relation));
	relation->rd_id = 4242;
	relation->rd_locator = space_identity.key.locator;
}

static ClusterKoCompletionV2 *
v3_native_structure_owner(uint16 operation)
{
	RelationData relation;
	Oid old_database = MyDatabaseId;
	ClusterKoCompletionV2 *completion;

	v3_native_structure_setup(&relation);
	MyDatabaseId = relation.rd_locator.dbOid;
	/* Run the native producer; GES, SPACE read and transport remain explicit
	 * fixture boundaries. No test manufactures the opaque completion. */
	cluster_ko_flush_and_wait_ack_relation(&relation, RELPERSISTENCE_PERMANENT, operation);
	MyDatabaseId = old_database;
	completion = ko_completions;
	if (completion == NULL)
		abort();
	UT_ASSERT(completion->native_pending && completion->barrier_v3 && completion->native_transaction
			  && completion->barrier_private);
	return completion;
}

UT_TEST(test_v3_native_reservation_precedes_publication_and_is_reused)
{
	for (uint16 op = CLUSTER_KO_SHARED_V3_OPERATION_DROP;
		 op <= CLUSTER_KO_SHARED_V3_OPERATION_REWRITE_OLD; op++) {
		ClusterKoCompletionV2 *completion = v3_native_structure_owner(op);

		UT_ASSERT_EQ(marker_registrations, 1);
		UT_ASSERT(DsaPointerIsValid(marker_native_allocation));
		UT_ASSERT_EQ(marker_native_allocation, completion->native_allocation);
		UT_ASSERT_EQ(native_allocate_calls, 1);
		UT_ASSERT_EQ(native_allocated, 1);
		UT_ASSERT_EQ(native_free_calls, 0);
		UT_ASSERT_EQ(barrier_requests, 1);
		UT_ASSERT_EQ(record_count, 1);
		cluster_ko_shared_release_v2(&completion);
		UT_ASSERT_EQ(native_allocated, 0);
		UT_ASSERT_EQ(native_free_calls, 1);
		UT_ASSERT_EQ(completion_allocations, 0);
	}
}

UT_TEST(test_v3_native_allocation_failure_precedes_object_effects)
{
	RelationData relation;
	Oid old_database = MyDatabaseId;
	volatile bool caught = false;

	v3_native_structure_setup(&relation);
	MyDatabaseId = relation.rd_locator.dbOid;
	cluster_hw_lease_install(relation.rd_locator, MAIN_FORKNUM, 4, 4);
	native_alloc_fail = expecting_error = true;
	PG_TRY();
	{
		cluster_ko_flush_and_wait_ack_relation(&relation, RELPERSISTENCE_PERMANENT,
												 CLUSTER_KO_SHARED_V3_OPERATION_DROP);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	MyDatabaseId = old_database;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_OUT_OF_MEMORY);
	UT_ASSERT_EQ(native_allocate_calls, 1);
	UT_ASSERT_EQ(native_allocated, 0);
	UT_ASSERT_EQ(native_free_calls, 0);
	UT_ASSERT_EQ(marker_registrations, 0);
	UT_ASSERT_EQ(space_reads, 0);
	UT_ASSERT_EQ(lock_calls, 0);
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(send_calls, 0);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(pg_atomic_read_u64(&leases.d_orphan_zero), 0);
	UT_ASSERT_EQ(cluster_hw_lease_next_block(relation.rd_locator, MAIN_FORKNUM), 4);
	UT_ASSERT(ko_completions == NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++)
		UT_ASSERT(!storage.contexts[i].used);
	/* Keep a failing baseline from leaking its late-created owner into the
	 * following cases; the assertions above still report that lifetime bug. */
	if (ko_completions != NULL)
		resource_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
}

UT_TEST(test_v3_native_presend_failure_releases_reserved_carrier)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		RelationData relation;
		Oid old_database = MyDatabaseId;
		volatile bool caught = false;
		unsigned retained = 0;

		v3_native_structure_setup(&relation);
		MyDatabaseId = relation.rd_locator.dbOid;
		marker_capable = fault != 0;
		marker_error = fault == 1;
		expecting_error = true;
		PG_TRY();
		{
			cluster_ko_flush_and_wait_ack_relation(&relation, RELPERSISTENCE_PERMANENT,
													 CLUSTER_KO_SHARED_V3_OPERATION_DROP);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		MyDatabaseId = old_database;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(native_allocate_calls, 1);
		UT_ASSERT_EQ(native_allocated, 0);
		UT_ASSERT_EQ(native_free_calls, 1);
		UT_ASSERT_EQ(marker_registrations, fault);
		UT_ASSERT_EQ(barrier_requests, 0);
		UT_ASSERT_EQ(send_calls, 0);
		UT_ASSERT_EQ(record_count, 0);
		UT_ASSERT_EQ(storage.send_v3_count, 0);
		UT_ASSERT(!barrier_active);
		UT_ASSERT(ko_completions == NULL);
		UT_ASSERT_EQ(completion_allocations, 0);
		/* The unused allocation is freed, but a registered operation now
		 * remains with its original owner until native S6 really finishes. */
		for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
			ClusterKoSharedContext *entry = &storage.contexts[i];
			if (!entry->used)
				continue;
			retained++;
			UT_ASSERT(entry->v3 && entry->origin_detached && !entry->ax_release_requested);
			UT_ASSERT_EQ(entry->request_sent_peers | entry->request_uncertain_peers, 0);
			UT_ASSERT_EQ(entry->request_v3.base.batch_id, marker_batch);
		}
		UT_ASSERT_EQ(retained, fault);
	}
}

UT_TEST(test_v3_native_begin_requires_shared_state_before_reservation)
{
	KoAxBinding binding = origin_marker_setup();
	ClusterKoCompletionV2 *completion = NULL;
	volatile bool caught = false, begun = false;

	ko_state = NULL;
	expecting_error = true;
	PG_TRY();
	{
		begun = ko_shared_begin_v3(space_identity.key.locator, RELPERSISTENCE_PERMANENT,
								  CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, &completion);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	ko_state = &storage;
	UT_ASSERT(!caught && !begun);
	UT_ASSERT(completion == NULL && ko_completions == NULL);
	UT_ASSERT_EQ(completion_allocations, 0);
	UT_ASSERT_EQ(native_allocate_calls, 0);
	UT_ASSERT_EQ(native_allocated, 0);
	UT_ASSERT_EQ(space_reads, 0);
	UT_ASSERT_EQ(lock_calls, 0);
	UT_ASSERT_EQ(marker_registrations, 0);
	UT_ASSERT_EQ(barrier_requests, 0);
}

UT_TEST(test_v3_native_completion_cannot_use_identity_only_claim)
{
	ClusterKoCompletionV2 *completion
		= v3_native_structure_owner(CLUSTER_KO_SHARED_V3_OPERATION_DROP);
	ClusterKoCompletionV2 *claimed = NULL;

	UT_ASSERT(
		!cluster_ko_shared_claim_v2(&space_identity.key, space_identity.incarnation, &claimed));
	UT_ASSERT(claimed == NULL && completion->native_pending);
	cluster_ko_shared_release_v2(&completion);
}

UT_TEST(test_v3_native_structure_claim_is_exact_and_once)
{
	for (uint16 op = CLUSTER_KO_SHARED_V3_OPERATION_DROP;
		 op <= CLUSTER_KO_SHARED_V3_OPERATION_REWRITE_OLD; op++) {
		ClusterKoCompletionV2 *owner = v3_native_structure_owner(op), *claimed = NULL;
		ClusterKoCompletionV2 *again = NULL;
		ClusterSpaceWalAction action = op == CLUSTER_KO_SHARED_V3_OPERATION_TRUNCATE
										   ? CLUSTER_SPACE_WAL_TRUNCATE
										   : CLUSTER_SPACE_WAL_TOMBSTONE;
		int reads = space_reads, requests = barrier_requests;

		UT_ASSERT(cluster_ko_shared_claim_structure(&space_identity, action, &claimed));
		UT_ASSERT(claimed == owner && !owner->native_pending);
		UT_ASSERT(!cluster_ko_shared_claim_structure(&space_identity, action, &again));
		UT_ASSERT(again == NULL);
		UT_ASSERT_EQ(space_reads, reads);
		UT_ASSERT_EQ(barrier_requests, requests);
		cluster_ko_shared_release_v2(&owner);
	}
}

UT_TEST(test_v3_native_structure_claim_refuses_drift_before_consumption)
{
	for (unsigned fault = 0; fault < 18; fault++) {
		ClusterKoCompletionV2 *owner
			= v3_native_structure_owner(CLUSTER_KO_SHARED_V3_OPERATION_DROP);
		ClusterKoCompletionV2 *claimed = NULL;
		ClusterSpaceIdentity identity = space_identity;
		ClusterSpaceWalAction action = CLUSTER_SPACE_WAL_TOMBSTONE;

		switch (fault) {
		case 0:
			identity.operation++;
			break;
		case 1:
			identity.incarnation[0]++;
			break;
		case 2:
			identity.key.locator.relNumber++;
			break;
		case 3:
			identity.key.storage_uuid[0]++;
			break;
		case 4:
			identity.key.database_incarnation++;
			break;
		case 5:
			identity.key.system_identifier++;
			break;
		case 6:
			identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
			break;
		case 7:
			action = CLUSTER_SPACE_WAL_TRUNCATE;
			break;
		case 8:
			action = CLUSTER_SPACE_WAL_CREATE;
			break;
		case 9:
			v3_local_ax = false;
			break;
		case 10:
			v3_local_holder.procno++;
			break;
		case 11:
			v3_local_holder.request_id++;
			break;
		case 12:
			v3_route_generation++;
			break;
		case 13:
			v3_route_master_node = 0;
			break;
		case 14:
			current_epoch++;
			break;
		case 15:
			formation.membership.last_admitted_incarnation[1]++;
			break;
		case 16:
			CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)2;
			break;
		case 17:
			CritSectionCount = 1;
			break;
		}
		UT_ASSERT(!cluster_ko_shared_claim_structure(&identity, action, &claimed));
		UT_ASSERT(claimed == NULL && owner->native_pending);
		CritSectionCount = 0;
		CurrentResourceOwner = CurTransactionResourceOwner = (ResourceOwner)1;
		cluster_ko_shared_release_v2(&owner);
	}
}

static void
v3_structure_record(bool drop, uint64 old_token, ClusterPageWalBindingV1 *binding, uint8 *wal)
{
	ClusterSpaceStructureChange change = { 0 };
	change.identity.expected = space_identity;
	change.identity.expected.operation = change.identity.before_token = old_token;
	change.identity.result = change.identity.expected;
	change.identity.result.sequence++;
	change.identity.result.operation = change.identity.result_token = old_token + 1;
	change.identity.action = drop ? CLUSTER_SPACE_WAL_TOMBSTONE : CLUSTER_SPACE_WAL_TRUNCATE;
	change.identity.nblocks = drop ? InvalidBlockNumber : 4;
	if (drop)
		change.identity.result.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	else
		change.identity.result.incarnation[0]++;
	change.reservation.action
		= drop ? CLUSTER_SPACE_RESERVATION_TOMBSTONE : CLUSTER_SPACE_RESERVATION_RESET;
	change.reservation.before.identity = change.identity.expected;
	change.reservation.before.next_block = 8;
	change.reservation.before_token = old_token;
	change.reservation.result.identity = change.identity.result;
	change.reservation.result.next_block = drop ? 8 : 4;
	change.reservation.first_block = drop ? 0 : 4;
	change.reservation.result_token = old_token + 1;
	UT_ASSERT(cluster_space_structure_wal_encode(&change, wal, CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
	memset(binding, 0, sizeof(*binding));
	binding->source = writer;
	binding->identity.system_identifier = space_identity.key.system_identifier;
	memcpy(binding->identity.storage_uuid, space_identity.key.storage_uuid, 16);
	binding->identity.locator = space_identity.key.locator;
	binding->identity.forknum = SPACE_FORKNUM;
	memcpy(binding->version.segment_incarnation, change.identity.result.incarnation, 16);
	binding->version.mutation_token = old_token + 1;
	binding->record_start = 0x100;
	binding->record_end = 0x180;
	binding->record_crc = 7;
	binding->rmid = drop ? RM_XACT_ID : RM_SMGR_ID;
	binding->info = drop ? XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO : XLOG_SMGR_SPACE_IDENTITY;
	binding->flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	UT_ASSERT(cluster_page_wal_binding_shape_v1(binding));
}

/* Native DROP success requires the original v3 AX, DATA closure and READY
 * proof. Keep the legacy producer above for its own explicit refusal cases. */
static void
prepare_v3_postcommit(bool drop)
{
	ClusterKoCompletionV2 *claimed = NULL;

	postcommit_owner = v3_native_structure_owner(drop
		? CLUSTER_KO_SHARED_V3_OPERATION_DROP : CLUSTER_KO_SHARED_V3_OPERATION_TRUNCATE);
	postcommit_drop = drop;
	postcommit_error = postcommit_scope_changed = false;
	postcommit_callback_error = postcommit_buffer_error = false;
	postcommit_native_count = 1;
	postcommit_storage_consumer = NULL;
	postcommit_deletes = postcommit_phases = 0;
	native_fork_unlinks = native_fork_closes = native_smgr_invalidations = 0;
	UT_ASSERT(cluster_ko_shared_claim_structure(&space_identity,
		drop ? CLUSTER_SPACE_WAL_TOMBSTONE : CLUSTER_SPACE_WAL_TRUNCATE, &claimed));
	UT_ASSERT(claimed == postcommit_owner);
	v3_structure_record(drop, space_identity.operation, &postcommit_binding, postcommit_wal);
	UT_ASSERT(cluster_ko_shared_observe_space_v2(postcommit_owner, &postcommit_binding,
		postcommit_wal, sizeof(postcommit_wal)));
}

UT_TEST(test_v3_observation_requires_original_operation_token_and_live_ax)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ClusterKoCompletionV2 *owner
			= v3_native_structure_owner(CLUSTER_KO_SHARED_V3_OPERATION_DROP);
		ClusterKoCompletionV2 *claimed = NULL;
		ClusterPageWalBindingV1 binding, copied;
		uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES], observed[sizeof(wal)];

		UT_ASSERT(cluster_ko_shared_claim_structure(&space_identity, CLUSTER_SPACE_WAL_TOMBSTONE,
													&claimed));
		v3_structure_record(fault != 0, space_identity.operation + (fault == 1), &binding, wal);
		if (fault == 2)
			v3_local_ax = false;
		if (fault == 3)
			v3_local_holder.procno++;
		UT_ASSERT(!cluster_ko_shared_observe_space_v2(claimed, &binding, wal, sizeof(wal)));
		UT_ASSERT(!owner->space_observed);
		v3_local_ax = true;
		v3_local_holder = owner->barrier_request_v3.ax_holder;
		v3_structure_record(true, space_identity.operation, &binding, wal);
		UT_ASSERT(cluster_ko_shared_observe_space_v2(claimed, &binding, wal, sizeof(wal)));
		UT_ASSERT(!cluster_ko_shared_observe_space_v2(claimed, &binding, wal, sizeof(wal)));
		/* Consuming the stored durable observation is not a new structural
		 * writer. It remains readable after the original AX is released. */
		v3_local_ax = false;
		UT_ASSERT(
			cluster_ko_shared_space_observation_v2(claimed, &copied, observed, sizeof(observed)));
		UT_ASSERT(memcmp(wal, observed, sizeof(wal)) == 0);
		cluster_ko_shared_release_v2(&owner);
	}
}

UT_TEST(test_v3_origin_registers_exact_marker_before_first_request)
{
	KoAxBinding binding = origin_marker_setup();
	UT_ASSERT(ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL));
	UT_ASSERT_EQ(marker_registrations, 1);
	UT_ASSERT_EQ(marker_batch, sent_v3_request.base.batch_id);
	UT_ASSERT_EQ(marker_batch, 912);
	UT_ASSERT_EQ(barrier_requests, 1);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT(!barrier_active);
}
UT_TEST(test_v3_origin_refuses_missing_marker_capability_before_publication)
{
	KoAxBinding binding = origin_marker_setup();
	marker_capable = false;
	UT_ASSERT(!ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											 CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL));
	UT_ASSERT_EQ(marker_registrations, 0);
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT(!barrier_active);
}
UT_TEST(test_v3_origin_marker_error_retains_unsent_native_release)
{
	KoAxBinding binding = origin_marker_setup();
	volatile bool caught = false;
	unsigned retained = 0;
	marker_error = true;
	PG_TRY();
	{
		(void)ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(marker_registrations, 1);
	UT_ASSERT_EQ(barrier_requests, 0);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	for (unsigned i = 0; i < CLUSTER_KO_SHARED_CAPACITY; i++) {
		ClusterKoSharedContext *entry = &ko_state->contexts[i];
		if (!entry->used)
			continue;
		retained++;
		UT_ASSERT(entry->v3 && entry->origin_detached && !entry->ax_release_requested);
		UT_ASSERT_EQ(entry->request_v3.base.batch_id, marker_batch);
		UT_ASSERT_EQ(entry->request_sent_peers | entry->request_uncertain_peers, 0);
	}
	UT_ASSERT_EQ(retained, 1);
	UT_ASSERT(!barrier_active);
}

static ClusterKoSharedMessageV3
origin_retained_send_setup(void)
{
	KoAxBinding binding = origin_marker_setup();
	ClusterKoSharedMessageV3 request = { 0 };
	uint64 boots[CLUSTER_KO_SHARED_NODE_LIMIT];
	uint32 mask;
	UT_ASSERT(ko_shared_prepare_request_v3(space_identity.key.locator,
										   CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, &request,
										   boots, &mask));
	UT_ASSERT(ko_shared_reserve_v3(&request, boots, NULL) >= 0);
	return request;
}
UT_TEST(test_v3_sender_retries_only_caller_owned_frame)
{
	ClusterKoSharedMessageV3 request = origin_retained_send_setup();
	UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
	v3_send_result = CLUSTER_IC_SEND_NOT_ADMITTED;
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ko_state->send_v3_count, 1);
	v3_send_result = CLUSTER_IC_SEND_WOULD_BLOCK;
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 2);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	/* An accepted tail is transport-owned even if an upper queue repeats. */
	UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 2);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT_EQ(record_count, 0);
}

UT_TEST(test_v3_failed_reply_reaches_original_wait_without_done)
{
	ClusterKoSharedMessageV3 request = origin_retained_send_setup();
	ClusterKoSharedMessageV3 failure = request;
	ClusterICEnvelope env = { 0 };
	uint8 wire[CLUSTER_KO_SHARED_V3_BYTES];
	UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
	shared_send_tick();
	UT_ASSERT_EQ(storage.contexts[0].request_sent_peers, 1u << request.base.peer_node);
	failure.base.verb = CLUSTER_KO_SHARED_ACK;
	failure.base.status = CLUSTER_KO_SHARED_FAILED;
	UT_ASSERT(cluster_ko_shared_encode_v3(&failure, wire, sizeof(wire)));
	env.source_node_id = failure.base.peer_node;
	env.payload_length = sizeof(wire);
	cluster_ko_flush_ack_handler(&env, wire);
	UT_ASSERT_EQ(failure_records, 1);
	UT_ASSERT_EQ(failed_batch, request.base.batch_id);
	UT_ASSERT_EQ(failed_peer, request.base.peer_node);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT(!storage.contexts[0].complete);
}

UT_TEST(test_v3_peer_io_error_retains_exact_work_and_publishes_only_failure)
{
	for (int fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		ClusterKoSharedMessageV3 request = peer_fence_fixture(930 + fork);
		ClusterKoPeerAdmissionV3 sample;
		const char *reason = NULL;
		volatile bool caught = false;
		existing_forks = (1u << (MAX_FORKNUM + 1)) - 1;
		sync_fail_fork = fork;
		enqueue_shared_v3(&request);
		PG_TRY();
		{
			fixture_peer_drain();
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught && ko_peer_attempt_active);
		/* Explicit boundary: the production SI caller releases all locks/pins
		 * before this hook. Actual KO attempt binding and cleanup run here. */
		cluster_ko_peer_apply_error_v3(ERRCODE_IO_ERROR);
		UT_ASSERT(!ko_peer_attempt_active);
		UT_ASSERT_EQ(storage.peer_fences[0].failure_sqlerrcode, ERRCODE_IO_ERROR);
		UT_ASSERT_EQ(cluster_ko_shared_normal_stop_poll_v2(&reason), CLUSTER_NORMAL_STOP_INVALID);
		UT_ASSERT(strcmp(reason, "KO_PEER_APPLY_FAILED") == 0);
		UT_ASSERT(!storage.peer_fences[0].physical_applied);
		UT_ASSERT(!cluster_ko_peer_admission_begin_v3(request.base.key.locator, &sample));
		fixture_peer_drain();
		shared_send_tick();
		UT_ASSERT_EQ(failed_reply_count, 1);
		UT_ASSERT_EQ(ack_count + drop_count, 0);
		UT_ASSERT_EQ(storage.peer_fences[0].state, CLUSTER_KO_PEER_FENCE_ACTIVE);
		UT_ASSERT(!storage.peer_fences[0].ack_queued);
		UT_ASSERT(cluster_ko_shared_result_matches_v3(&request, &sent_v3_ack));
		UT_ASSERT(!cluster_ko_shared_ack_matches_v3(&request, &sent_v3_ack));
		sync_fail_fork = -1;
		enqueue_shared_v3(&request);
		fixture_peer_drain();
		shared_send_tick();
		UT_ASSERT_EQ(flush_count, 1);
		UT_ASSERT_EQ(failed_reply_count, 1);
		UT_ASSERT_EQ(ack_count + drop_count, 0);
	}
}

UT_TEST(test_v3_failure_reply_waits_for_existing_queue_capacity)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(937);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, &ko_peer_attempt));
	ko_peer_attempt_active = true;
	cluster_ko_peer_apply_error_v3(ERRCODE_IO_ERROR);
	storage.send_v3_count = CLUSTER_KO_SHARED_CAPACITY; /* queue capacity boundary */
	fixture_peer_drain();
	UT_ASSERT(!storage.peer_fences[handle.slot].failure_queued);
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].failure_sqlerrcode, ERRCODE_IO_ERROR);
	storage.send_v3_count = 0;
	fixture_peer_drain();
	UT_ASSERT(storage.peer_fences[handle.slot].failure_queued);
	shared_send_tick();
	UT_ASSERT_EQ(failed_reply_count, 1);
	UT_ASSERT_EQ(ack_count, 0);
}

UT_TEST(test_v3_failure_cleanup_cannot_poison_reused_owner)
{
	ClusterKoSharedMessageV3 request = peer_fence_fixture(938);
	ClusterKoPeerFenceHandleV3 handle;
	ClusterKoPeerFenceStateV3 state;
	UT_ASSERT(cluster_ko_peer_fence_begin_v3(&request, &handle, &state));
	UT_ASSERT(ko_peer_fence_mark_physical_started_v3(&request, &ko_peer_attempt));
	ko_peer_attempt_active = true;
	storage.peer_fences[handle.slot].serial++;
	cluster_ko_peer_apply_error_v3(ERRCODE_IO_ERROR);
	UT_ASSERT(!ko_peer_attempt_active);
	UT_ASSERT_EQ(storage.peer_fences[handle.slot].failure_sqlerrcode, 0);
	UT_ASSERT_EQ(storage.send_v3_count, 0);
}

UT_TEST(test_v3_origin_consumes_failure_without_done)
{
	KoAxBinding binding = origin_marker_setup();
	volatile bool caught = false;
	drive_v3_failure = true;
	expecting_error = true;
	PG_TRY();
	{
		(void)ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_CLUSTER_OBJECT_FLUSH_UNAVAILABLE);
	UT_ASSERT_EQ(failure_records, 1);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT_EQ(barrier_waits, 1); /* fixture delivery wakes this same owner */
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(current_epoch, 1);
}

static KoAxBinding
origin_delayed_reply_setup(void)
{
	KoAxBinding binding = origin_marker_setup();
	barrier_clock_wait = true;
	barrier_complete = false;
	barrier_reply_after = 3;
	holder_probe_clock = 1;
	return binding;
}

UT_TEST(test_v3_origin_waits_past_timeout_for_exact_ready)
{
	KoAxBinding binding = origin_delayed_reply_setup();
	int saved_timeout = cluster_sinval_ack_timeout_ms;
	cluster_sinval_ack_timeout_ms = 5000;
	UT_ASSERT(ko_run_shared_barrier_impl_v3(space_identity.key.locator,
										  CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL));
	UT_ASSERT_EQ(barrier_waits, 3);
	UT_ASSERT_EQ(holder_probe_clock, 1 + 15000 * USECS_PER_MSEC);
	UT_ASSERT_EQ(barrier_registered_deadline, 0);
	UT_ASSERT_EQ(barrier_requests, 1);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT_EQ(recorded_batch, marker_batch);
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT(!barrier_active);
	UT_ASSERT_EQ(drop_count, 0);
	cluster_sinval_ack_timeout_ms = saved_timeout;
}

UT_TEST(test_v3_origin_rejects_late_stale_ack_until_exact_ready)
{
	KoAxBinding binding = origin_delayed_reply_setup();
	barrier_stale_at = 3;
	UT_ASSERT(ko_run_shared_barrier_impl_v3(space_identity.key.locator,
										  CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL));
	UT_ASSERT_EQ(barrier_waits, 4);
	UT_ASSERT_EQ(barrier_requests, 1);
	UT_ASSERT_EQ(record_count, 1);
	UT_ASSERT_EQ(recorded_batch, marker_batch);
	UT_ASSERT_EQ(failure_records, 0);
	UT_ASSERT_EQ(barrier_removes, 1);
}

UT_TEST(test_v3_origin_late_peer_failure_is_not_a_timeout)
{
	KoAxBinding binding = origin_delayed_reply_setup();
	volatile bool caught = false;
	drive_v3_failure = true;
	expecting_error = true;
	PG_TRY();
	{
		(void)ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_CLUSTER_OBJECT_FLUSH_UNAVAILABLE);
	UT_ASSERT_EQ(failure_records, 1);
	UT_ASSERT_EQ(failed_batch, marker_batch);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT_EQ(barrier_waits, 4); /* three timeouts, then the FAILED notification */
	UT_ASSERT_EQ(barrier_removes, 1);
	UT_ASSERT_EQ(drop_count, 0);
}

UT_TEST(test_v3_origin_missing_ack_waits_until_caller_interrupt)
{
	KoAxBinding binding = origin_delayed_reply_setup();
	volatile bool caught = false;
	barrier_reply_after = 100;
	barrier_interrupt_at = 3;
	barrier_interrupt_sqlstate = ERRCODE_QUERY_CANCELED;
	PG_TRY();
	{
		(void)ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_QUERY_CANCELED);
	UT_ASSERT_EQ(barrier_waits, 3);
	UT_ASSERT_EQ(record_count + failure_records + drop_count, 0);
	UT_ASSERT_EQ(barrier_removes, 1);
	/* This verifies the original interrupt/SQL-waiter cleanup only. It is
	 * not a proof of accepted-request cancellation or AX-owner handoff. */
	UT_ASSERT(!barrier_active);
}

UT_TEST(test_v3_origin_identity_change_still_ends_wait)
{
	for (int drift = 0; drift < 2; drift++) {
		KoAxBinding binding = origin_delayed_reply_setup();
		barrier_reply_after = 100;
		barrier_identity_at = 3;
		barrier_boot_drift = drift != 0;
		UT_ASSERT(!ko_run_shared_barrier_impl_v3(space_identity.key.locator,
											   CLUSTER_KO_SHARED_V3_OPERATION_DROP, &binding, NULL));
		UT_ASSERT_EQ(barrier_waits, 3);
		UT_ASSERT_EQ(record_count + failure_records + drop_count, 0);
		UT_ASSERT_EQ(barrier_removes, 1);
	}
}

UT_TEST(test_v2_origin_preserves_ack_deadline)
{
	reset_test();
	cluster_shared_config = true;
	barrier_clock_wait = true;
	barrier_complete = false;
	holder_probe_clock = 1;
	UT_ASSERT(!ko_run_shared_barrier(space_identity.key.locator));
	UT_ASSERT_EQ(barrier_waits, 1);
	UT_ASSERT_EQ(barrier_registered_deadline,
				 1 + (int64)cluster_sinval_ack_timeout_ms * USECS_PER_MSEC);
	UT_ASSERT_EQ(current_epoch, 1);
	UT_ASSERT_EQ(record_count, 0);
	UT_ASSERT_EQ(barrier_removes, 1);
}

UT_TEST(test_v3_native_identity_refusal_does_not_report_ack_timeout)
{
	RelationData relation;
	Oid old_database = MyDatabaseId;
	volatile bool caught = false;
	v3_native_structure_setup(&relation);
	MyDatabaseId = relation.rd_locator.dbOid;
	barrier_clock_wait = true;
	barrier_complete = false;
	barrier_reply_after = 100;
	barrier_identity_at = 3;
	holder_probe_clock = 1;
	expecting_error = true;
	PG_TRY();
	{
		cluster_ko_flush_and_wait_ack_relation(&relation, RELPERSISTENCE_PERMANENT,
											   CLUSTER_KO_SHARED_V3_OPERATION_DROP);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	MyDatabaseId = old_database;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_sqlstate, ERRCODE_CLUSTER_OBJECT_FLUSH_UNAVAILABLE);
	UT_ASSERT_EQ(barrier_waits, 3);
	UT_ASSERT(reported_hint[0] != '\0');
	UT_ASSERT(strstr(reported_hint, "cluster.sinval_ack_timeout_ms") == NULL);
	UT_ASSERT_EQ(record_count + failure_records + drop_count, 0);
	UT_ASSERT_EQ(barrier_removes, 1);
}

UT_TEST(test_v3_sender_does_not_resend_after_acceptance_or_ambiguous_error)
{
	for (int n = 0; n < 2; n++) {
		ClusterKoSharedMessageV3 request = origin_retained_send_setup();
		v3_send_result = n == 0 ? CLUSTER_IC_SEND_DONE : CLUSTER_IC_SEND_HARD_ERROR;
		UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
		UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
		shared_send_tick();
		UT_ASSERT_EQ(send_calls, 1);
		UT_ASSERT_EQ(ko_state->send_v3_count, 0);
		UT_ASSERT_EQ(record_count, 0);
	}
}

UT_TEST(test_v3_sender_bounds_retry_without_hiding_other_work)
{
	ClusterKoSharedMessageV3 first = origin_retained_send_setup(), next = first;
	uint64 boots[CLUSTER_KO_SHARED_NODE_LIMIT] = { 11, 22 };
	next.base.batch_id++;
	UT_ASSERT(ko_shared_reserve_v3(&next, boots, NULL) >= 0);
	UT_ASSERT(ko_shared_enqueue_v3(&first, first.ax_master_generation));
	UT_ASSERT(ko_shared_enqueue_v3(&next, next.ax_master_generation));
	v3_refuse_batch = first.base.batch_id;
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 2);
	UT_ASSERT_EQ(ko_state->send_v3_count, 1);
	UT_ASSERT_EQ(ko_state->send_v3[ko_state->send_v3_head].base.batch_id, first.base.batch_id);
	v3_refuse_batch = 0;
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 3);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
}
UT_TEST(test_v3_ack_requires_claim_and_resolves_exact_uncertain_send)
{
	for (int n = 0; n < 3; n++) {
		ClusterKoSharedMessageV3 ack = origin_retained_send_setup();
		ClusterICEnvelope env = { 0 };
		uint8 wire[CLUSTER_KO_SHARED_V3_BYTES];
		if (n != 0) {
			v3_send_result = n == 1 ? CLUSTER_IC_SEND_HARD_ERROR : CLUSTER_IC_SEND_DONE;
			UT_ASSERT(ko_shared_enqueue_v3(&ack, ack.ax_master_generation));
			shared_send_tick();
		}
		ack.base.verb = CLUSTER_KO_SHARED_ACK;
		ack.base.status = CLUSTER_KO_SHARED_DONE;
		UT_ASSERT(cluster_ko_shared_encode_v3(&ack, wire, sizeof(wire)));
		env.source_node_id = 1;
		env.payload_length = sizeof(wire);
		cluster_ko_flush_ack_handler(&env, wire);
		/* An exact authenticated reply resolves an armed UNKNOWN send;
		 * a never-claimed operation still cannot consume an unsolicited ACK. */
		UT_ASSERT_EQ(record_count, n != 0 ? 1 : 0);
		UT_ASSERT_EQ(ko_state->contexts[0].request_uncertain_peers, 0);
		UT_ASSERT_EQ(ko_state->contexts[0].request_done_peers, n != 0 ? 2 : 0);
	}
}

UT_TEST(test_v3_sender_error_cannot_restart_uncertain_send)
{
	ClusterKoSharedMessageV3 request = origin_retained_send_setup();
	volatile bool caught = false;
	UT_ASSERT(ko_shared_enqueue_v3(&request, request.ax_master_generation));
	v3_send_throw = true;
	PG_TRY();
	{
		shared_send_tick();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ko_state->send_v3_count, 1);
	shared_send_tick();
	UT_ASSERT_EQ(send_calls, 1);
	UT_ASSERT_EQ(ko_state->send_v3_count, 0);
	UT_ASSERT_EQ(record_count, 0);
}

int
main(void)
{
	printf("# sizeof_ClusterKoShared=%zu\n", sizeof(ClusterKoShared));
	UT_PLAN(230);
	UT_RUN(test_only_actual_consumer_can_observe);
	UT_RUN(test_create_reference_outlives_exact_space_children_and_blocks_ready);
	UT_RUN(test_create_capacity_reserves_progress_for_every_accepted_constructor);
	UT_RUN(test_create_rejects_existing_fence_capacity_and_reused_owner);
	UT_RUN(test_create_source_epoch_and_exact_slot_drift_never_grants_child);
	UT_RUN(test_create_error_keeps_partial_io_until_original_after_locks_owner);
	UT_RUN(test_create_backend_exit_never_retires_partial_creation);
	UT_RUN(test_real_aux_space_dispatch_never_uses_backend_only_s);
	UT_RUN(test_peer_space_entry_checks_precede_io);
	UT_RUN(test_peer_space_checks_every_identity_field_and_keeps_origin_s);
	UT_RUN(test_v3_space_gate_requires_exact_identity_and_mutation_token);
	UT_RUN(test_v3_peer_identity_consumes_registered_ax_without_current);
	UT_RUN(test_v3_peer_identity_rejects_changed_binding_without_io);
	UT_RUN(test_v3_peer_rechecks_registered_identity_after_each_sync);
	UT_RUN(test_peer_current_refusal_at_either_read_releases_pin_without_ack);
	UT_RUN(test_real_admission_flush_drop_ack_order);
	UT_RUN(test_origin_barrier_discards_lease_even_without_remote_work);
	UT_RUN(test_full_ring_wrap_and_retained_stale_bytes);
	UT_RUN(test_later_invalid_slot_overrides_pending);
	UT_RUN(test_refused_removal_never_forges_apply_ack);
	UT_RUN(test_sealed_new_request_never_enqueues_or_acks);
	UT_RUN(test_shared_existing_forks_synced_before_drop_and_ack);
	UT_RUN(test_shared_sync_failure_preserves_buffers_and_never_acks);
	UT_RUN(test_queued_old_epoch_refused_before_page_work);
	UT_RUN(test_epoch_change_during_io_never_acks_new_epoch);
	UT_RUN(test_request_requires_exact_epoch_including_legacy_initial);
	UT_RUN(test_ack_requires_exact_epoch_including_legacy_initial);
	UT_RUN(test_legacy_initial_requires_apply_after_drop_and_current_ack);
	UT_RUN(test_legacy_initial_epoch_change_never_acks_or_completes);
	UT_RUN(test_origin_completion_stays_in_request_epoch);
	UT_RUN(test_shared_legacy_request_and_ack_refuse_before_work);
	UT_RUN(test_shared_member_digest_is_canonical_and_covers_every_boot);
	UT_RUN(test_shared_ingress_rejects_changed_cut_before_any_page_io);
	UT_RUN(test_shared_old_segment_and_queued_boot_change_never_flush);
	UT_RUN(test_shared_same_epoch_boot_change_during_each_io_never_acks);
	UT_RUN(test_shared_ack_send_revalidates_boot_and_normal_stop_owner);
	UT_RUN(test_shared_origin_uses_real_ack_handler_and_original_wait_entry);
	UT_RUN(test_shared_origin_missing_capability_has_no_barrier_or_send);
	UT_RUN(test_shared_cancel_releases_context_and_suppresses_unsent_request);
	UT_RUN(test_shared_ack_needs_exact_registered_original_scope);
	UT_RUN(test_shared_capacity_and_backend_exit_preserve_other_owners);
	UT_RUN(test_shared_completion_survives_original_wait_and_checks_scope);
	UT_RUN(test_shared_completion_rejects_other_owner_and_every_changed_cut);
	UT_RUN(test_shared_completion_cleanup_is_owner_scoped_and_no_peer_is_not_an_ack);
	UT_RUN(test_shared_completion_has_no_handle_after_cancel_or_unsupported_scope);
	UT_RUN(test_shared_completion_raw_copy_and_slot_reuse_do_not_convey_ownership);
	UT_RUN(test_shared_subcommit_transfers_original_completion_to_parent);
	UT_RUN(test_shared_subabort_cancels_only_the_child_completion);
	UT_RUN(test_native_shared_barrier_is_claimed_once_by_original_space_owner);
	UT_RUN(test_native_seventy_two_relations_do_not_hold_completed_transport_slots);
	UT_RUN(test_native_completion_claim_refuses_changed_identity_and_owner);
	UT_RUN(test_native_claim_cannot_borrow_direct_handle_and_full_capacity_refuses_before_send);
	UT_RUN(test_native_claim_rejects_ambiguous_repeated_barriers);
	UT_RUN(test_native_portal_barrier_survives_precommit_without_portal_release);
	UT_RUN(test_native_portal_subtransaction_keeps_exact_transaction_scope);
	UT_RUN(test_native_barrier_rejects_missing_or_unrelated_transaction_before_io);
	UT_RUN(test_native_space_observation_is_original_once_and_transaction_owned);
	UT_RUN(test_native_space_observation_refuses_foreign_or_changed_record);
	UT_RUN(test_native_truncate_effect_needs_original_space_and_is_once_only);
	UT_RUN(test_native_truncate_effect_refuses_drop_late_or_changed_owner);
	UT_RUN(test_native_truncate_effect_export_rechecks_cut_without_changing_output);
	UT_RUN(test_native_relation_offer_requires_real_commit_and_original_effect);
	UT_RUN(test_native_relation_offer_refuses_drop_missing_effect_and_changed_scope);
	UT_RUN(test_structure_handoff_consumes_original_handle_without_new_work);
	UT_RUN(test_structure_page_scan_includes_local_single_member_and_imported_results);
	UT_RUN(test_structure_page_scan_reaches_last_slot_and_skips_unowned_entries);
	UT_RUN(test_structure_page_scan_refuses_stale_cut_without_modifying_outputs);
	UT_RUN(test_structure_offer_ack_only_advances_original_peer_progress);
	UT_RUN(test_structure_offer_ack_refuses_wrong_scope_and_concurrent_slot_reuse);
	UT_RUN(test_structure_handoff_refuses_uncommitted_incomplete_and_wrong_owner);
	UT_RUN(test_structure_background_scan_preserves_stale_responsibility);
	UT_RUN(test_structure_handoff_uses_last_free_background_slot);
	UT_RUN(test_native_full_background_region_preserves_proof_until_retry);
	UT_RUN(test_native_private_proof_survives_slot_reuse_but_not_cut_or_owner_change);
	UT_RUN(test_structure_one_member_keeps_local_owner_without_fake_peer);
	UT_RUN(test_native_postcommit_retains_exact_observation_until_pending_deletes_return);
	UT_RUN(test_native_postcommit_refuses_drift_but_always_cleans_original_local_owner);
	UT_RUN(test_native_postcommit_error_and_exit_do_not_leave_a_completion);
	UT_RUN(test_native_commit_accepts_portal_and_background_transaction_owner);
	UT_RUN(test_native_commit_missing_observation_retains_recovery_instead_of_panicking);
	UT_RUN(test_native_committed_drop_suppresses_real_per_fork_tail);
	UT_RUN(test_native_drop_retains_legacy_owner_without_v3_predelete_authority);
	UT_RUN(test_native_drop_suppression_does_not_change_other_storage_paths);
	UT_RUN(test_native_stale_head_leaves_execution_but_keeps_failure_visible);
	UT_RUN(test_native_stale_head_does_not_hide_later_current_work);
	UT_RUN(test_native_drop_buffer_gate_rejects_early_wrong_owner_and_failed_cleanup);
	UT_RUN(test_native_drop_waits_for_original_local_buffer_cleanup);
	UT_RUN(test_native_commit_transfers_before_callbacks_and_local_cleanup);
	UT_RUN(test_native_commit_callback_error_cannot_cancel_shared_responsibility);
	UT_RUN(test_native_commit_keeps_old_cut_without_executing_it);
	UT_RUN(test_native_checkpointer_keeps_owner_gates_and_services_sync_requests);
	UT_RUN(test_native_subcommit_cannot_qualify_pending_drop_before_top_commit);
	UT_RUN(test_pending_drop_refuses_other_owner_and_changed_scope_without_touching_output);
	UT_RUN(test_pending_drop_rejects_ambiguous_original_native_completions);
	UT_RUN(test_prepare_and_noncommit_events_never_retain_native_observation);
	UT_RUN(test_native_drop_effect_is_once_only_after_original_top_commit);
	UT_RUN(test_native_drop_effect_refuses_wrong_lifetime_scope_or_handle);
	UT_RUN(test_native_drop_result_handoff_preserves_original_shared_obligation);
	UT_RUN(test_remote_structure_accept_preserves_responsibility_after_notice_and_exit);
	UT_RUN(test_remote_structure_accept_is_idempotent_and_never_overwrites_conflict);
	UT_RUN(test_remote_structure_accept_full_and_stale_cut_preserve_every_slot);
	UT_RUN(test_remote_structure_observation_rechecks_cut_and_exact_lifetime);
	UT_RUN(test_structure_projection_keeps_original_cut_and_origin_route);
	UT_RUN(test_structure_projection_preserves_origin_endpoint_and_local_role);
	UT_RUN(test_structure_projection_refuses_changed_cut_capability_and_wrong_actor);
	UT_RUN(test_structural_cut_query_accepts_each_current_member_without_authority);
	UT_RUN(test_structural_cut_query_refuses_wire_only_nodes_before_sampling);
	UT_RUN(test_structural_cut_query_rejects_changed_identity_or_sample);
	UT_RUN(test_structure_local_work_end_requires_complete_scan_and_peer_owner);
	UT_RUN(test_structure_local_work_end_rejects_drift_and_invalid_scan);
	UT_RUN(test_structure_local_work_end_restarts_prefix_after_gate_generation_change);
	UT_RUN(test_native_committed_seventy_two_owners_survive_full_background_region);
	UT_RUN(test_native_continuation_refuses_uncommitted_or_foreign_owner);
	UT_RUN(test_native_continuation_retains_stale_commit_but_cannot_serve_it);
	UT_RUN(test_native_continuation_allocation_failure_precedes_space_and_cleans_owner);
	UT_RUN(test_native_autovacuum_truncate_keeps_its_committed_continuation);
	UT_RUN(test_drop_work_preserves_same_storage_state_until_exact_finish);
	UT_RUN(test_drop_work_rejects_owner_and_full_cut_drift_without_losing_progress);
	UT_RUN(test_drop_work_exit_and_slot_reuse_never_adopt_unknown_physical_progress);
	UT_RUN(test_drop_work_bounded_scan_continues_after_a_retained_storage_failure);
	UT_RUN(test_drop_abandon_preserves_debt_and_permanently_refuses_execution);
	UT_RUN(test_drop_abandon_authenticates_original_pointer_actor_and_size);
	UT_RUN(test_drop_abandon_scan_keeps_transient_wait_retryable);
	UT_RUN(test_drop_abandon_scan_requires_original_executor_of_replaced_context);
	UT_RUN(test_drop_abandon_requires_recovery_at_normal_stop_even_with_pending_work);
	UT_RUN(test_v3_control_refuses_non_tier1_even_with_peer_caps);
	UT_RUN(test_v3_runtime_request_does_not_create_recovery_authority);
	UT_RUN(test_v3_retained_runtime_request_cannot_apply_during_recovery);
	UT_RUN(test_v3_completed_local_scan_cannot_publish_recovery_ready);
	UT_RUN(test_v3_receive_requires_exact_tcp_owner_before_queue);
	UT_RUN(test_v3_inbound_retains_peer_route_without_rewriting_origin);
	UT_RUN(test_v3_physical_pending_is_owned_and_resumed_before_ready);
	UT_RUN(test_v3_physical_cursor_resumes_and_drift_restarts_original_pass);
	UT_RUN(test_v3_redirtied_physical_pass_repeats_flush_and_sync_before_drop);
	UT_RUN(test_v3_local_protocol_pending_requires_another_physical_pass);
	UT_RUN(test_v3_fence_registers_before_apply_and_delays_ack_until_local_ready);
	UT_RUN(test_v3_blocked_head_does_not_starve_completed_fence_continuation);
	UT_RUN(test_v3_ready_waits_for_actual_physical_ack_handoff);
	UT_RUN(test_v3_ready_rechecks_physical_notice_arrival_after_sample);
	UT_RUN(test_v3_ready_scan_restarts_prefix_after_gate_or_admission_change);
	UT_RUN(test_v3_ready_scan_discards_result_on_mid_scan_drift);
	UT_RUN(test_v3_ready_scan_invalid_attempt_discards_partial_prefix);
	UT_RUN(test_v3_ready_transition_requires_original_physical_completion);
	UT_RUN(test_v3_ready_scan_error_cannot_reuse_pre_error_prefix);
	UT_RUN(test_v3_ready_transition_rechecks_saved_scan_cut);
	UT_RUN(test_peer_ack_refusal_keeps_original_route_cut);
	UT_RUN(test_peer_reply_hard_error_retains_stop_responsibility);
	UT_RUN(test_peer_reply_error_is_not_retried_as_new_send);
	UT_RUN(test_peer_reply_acceptance_and_refusal_have_distinct_stop_states);
	UT_RUN(test_peer_reply_owner_is_published_before_lmon_wakeup);
	UT_RUN(test_peer_reply_inflight_is_pending_and_result_keeps_exact_owner);
	UT_RUN(test_peer_reply_queue_requires_exact_ready_owner_and_capacity);
	UT_RUN(test_peer_reply_unaccepted_cannot_retire_through_commit_gc_or_grant);
	UT_RUN(test_cleaner_attempt_is_counted_before_fence_and_blocks_ready_until_finally);
	UT_RUN(test_cleaner_attempt_admission_rejects_source_owner_and_terminal_drift);
	UT_RUN(test_cleaner_entry_exit_invalidates_drain_scan_generation_without_wrapping);
	UT_RUN(test_extension_attempt_blocks_ready_and_only_reads_its_original_space);
	UT_RUN(test_exact_cleaner_current_admission_preserves_finite_owner);
	UT_RUN(test_exact_extension_current_admission_expires_with_original_attempt);
	UT_RUN(test_current_sample_is_exact_target_not_generic_read_permission);
	UT_RUN(test_extension_error_cannot_retire_an_unmaterialized_reservation);
	UT_RUN(test_extension_scope_refuses_source_owner_and_registry_drift);
	UT_RUN(test_extension_capacity_and_serial_never_recycle_running_work);
	UT_RUN(test_extension_error_expires_locally_then_retires_only_after_original_locks);
	UT_RUN(test_extension_backend_exit_retains_exact_unfinished_work_for_recovery);
	UT_RUN(test_peer_fence_closes_new_admission_and_invalidates_prior_sample);
	UT_RUN(test_retained_delivery_sample_expires_at_ready_seal);
	UT_RUN(test_retained_delivery_sample_rejects_invalid_and_recovery_state);
	UT_RUN(test_ready_seal_revision_never_wraps_or_reuses_old_sample);
	UT_RUN(test_peer_admission_current_never_takes_object_lock_or_renews_identity);
	UT_RUN(test_peer_fence_revision_never_uses_zero_or_wraps);
	UT_RUN(test_peer_fence_commit_needs_exact_ready_operation);
	UT_RUN(test_peer_fence_replay_retains_full_identity_and_revision);
	UT_RUN(test_peer_fence_terminal_is_not_a_maximum_batch_watermark);
	UT_RUN(test_peer_fence_capacity_does_not_delete_old_terminal);
	UT_RUN(test_peer_fence_terminal_gc_requires_local_quiescence);
	UT_RUN(test_peer_fence_rollback_gc_requires_exact_absent_holder);
	UT_RUN(test_holder_begin_does_not_replace_inflight_query);
	UT_RUN(test_holder_gc_unknown_requeries_in_original_owner);
	UT_RUN(test_holder_gc_commit_consumes_exact_completed_query);
	UT_RUN(test_holder_gc_full_pending_has_no_self_wakeup);
	UT_RUN(test_holder_gc_completed_nonabsent_is_throttled_without_self_wakeup);
	UT_RUN(test_peer_fence_fresh_grant_needs_original_request_sample);
	UT_RUN(test_peer_fence_fresh_grant_accepts_local_and_remote_master_once);
	UT_RUN(test_peer_fence_fresh_grant_cannot_clear_a_later_fence);
	UT_RUN(test_peer_fence_fresh_grant_keeps_full_cut_and_finite_work);
	UT_RUN(test_peer_fence_fresh_grant_rechecks_after_unlocked_proof);
	UT_RUN(test_peer_committed_request_cannot_reenter_ingress_or_physical_owner);
	UT_RUN(test_peer_terminal_binds_operation_across_authenticated_publication_retarget);
	UT_RUN(test_peer_fence_shmem_creation_initializes_but_attachment_retains);
	UT_RUN(test_peer_holder_probe_exact_reply_is_observation_only);
	UT_RUN(test_peer_holder_probe_refresh_retry_and_late_reply_keep_owner);
	UT_RUN(test_v3_origin_registers_exact_marker_before_first_request);
	UT_RUN(test_v3_native_reservation_precedes_publication_and_is_reused);
	UT_RUN(test_v3_native_allocation_failure_precedes_object_effects);
	UT_RUN(test_v3_native_presend_failure_releases_reserved_carrier);
	UT_RUN(test_v3_native_begin_requires_shared_state_before_reservation);
	UT_RUN(test_v3_native_completion_cannot_use_identity_only_claim);
	UT_RUN(test_v3_native_structure_claim_is_exact_and_once);
	UT_RUN(test_v3_native_structure_claim_refuses_drift_before_consumption);
	UT_RUN(test_v3_observation_requires_original_operation_token_and_live_ax);
	UT_RUN(test_v3_origin_refuses_missing_marker_capability_before_publication);
	UT_RUN(test_v3_origin_marker_error_retains_unsent_native_release);
	UT_RUN(test_v3_sender_retries_only_caller_owned_frame);
	UT_RUN(test_v3_failed_reply_reaches_original_wait_without_done);
	UT_RUN(test_v3_peer_io_error_retains_exact_work_and_publishes_only_failure);
	UT_RUN(test_v3_failure_reply_waits_for_existing_queue_capacity);
	UT_RUN(test_v3_failure_cleanup_cannot_poison_reused_owner);
	UT_RUN(test_v3_origin_consumes_failure_without_done);
	UT_RUN(test_v3_origin_waits_past_timeout_for_exact_ready);
	UT_RUN(test_v3_origin_rejects_late_stale_ack_until_exact_ready);
	UT_RUN(test_v3_origin_late_peer_failure_is_not_a_timeout);
	UT_RUN(test_v3_origin_missing_ack_waits_until_caller_interrupt);
	UT_RUN(test_v3_origin_identity_change_still_ends_wait);
	UT_RUN(test_v2_origin_preserves_ack_deadline);
	UT_RUN(test_v3_native_identity_refusal_does_not_report_ack_timeout);
	UT_RUN(test_v3_sender_does_not_resend_after_acceptance_or_ambiguous_error);
	UT_RUN(test_v3_sender_bounds_retry_without_hiding_other_work);
	UT_RUN(test_v3_ack_requires_claim_and_resolves_exact_uncertain_send);
	UT_RUN(test_v3_sender_error_cannot_restart_uncertain_send);
	UT_RUN(test_raw_copy_scope_resumes_only_space_and_blocks_ready);
	UT_RUN(test_raw_copy_scope_keeps_exact_owner_cut_and_error_responsibility);
	UT_RUN(test_bulk_build_uses_exact_finite_owner_and_original_error_exit);
	UT_RUN(test_buffer_copy_selects_only_next_exact_target_under_active);
	UT_RUN(test_buffer_copy_range_and_purpose_cannot_be_rebound);
	UT_RUN(test_buffer_copy_exact_owner_and_failed_scope_retain_obligation);
	UT_RUN(test_buffer_copy_samples_expire_across_revision_and_new_lifetime);
	UT_RUN(test_v3_ready_keeps_membership_and_resource_formation_separate);
	UT_RUN(test_v3_distinct_resource_formation_does_not_admit_stale_membership);
	UT_RUN(test_v3_resource_formation_drift_discards_physical_and_local_prefix);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

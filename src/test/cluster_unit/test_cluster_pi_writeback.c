/* Real DATA/physical PI owner plus writeback codec, queues and endpoints.
 * The shared ROOT input scope and transport scheduling are explicit fixtures;
 * PAGE ancestry and file DATA write/fsync/read are the real implementations.
 * Author: SqlRush <sqlrush@gmail.com> */
#define PGRAC_TEST_REAL_PI_WRITEBACK 1
int page_data_boundary_test_main(void);
#define main page_data_boundary_test_main
#define ShmemInitStruct page_fixture_ShmemInitStruct
#include "test_cluster_page_data.c"
#undef ShmemInitStruct
#undef main
extern void *ShmemInitStruct(const char *name, Size size, bool *found);

#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs.h"
#include "cluster/cluster_ic_router.h"
#include "cluster/cluster_lmon.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_wal_inputs.h"
#include "cluster/cluster_pi_rebuild.h"
#include "storage/buffile.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "utils/timestamp.h"

int MyProcPid = 100;
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;
PGPROC *MyProc;
PROC_HDR *ProcGlobal;
static uint64 wb_epoch = 1, wb_nonce;
static uint64 wb_boots[3] = { 9, 9, 9 };
static uint64 wb_membership_generation = 2;
static uint32 wb_local_caps, wb_peer_caps, wb_cap_generation;
static bool wb_cap_available, wb_ko_current;
static bool wb_offer_present;
static uint32 wb_offer_slot;
static uint64 wb_offer_serial;
static uint16 wb_offer_accepted;
static unsigned wb_offer_complete_calls;
static ClusterPiWritebackFactV2 wb_offer_observed;
static int wb_cap_samples, wb_cap_drift, wb_route;
static bool wb_quorum = true, wb_stop, wb_input_current = true, wb_input_wait;
static bool wb_continue = true;
void
cluster_ko_origin_discard_detail_v1(const ClusterKoDiscardDetailV1 *detail)
{
	(void)detail; /* Diagnostic sink; never an admission or completion result. */
}
static bool wb_reconfig, wb_scan_paused;
static ClusterWalSourceRef wb_sources[3];
static ClusterPcmPiStorageCutV1 wb_storage_cut;
static ClusterPcmPiStorageCutV1 wb_vm_cut;
static bool wb_multiple;
static RfPageOnlinePlanV1 *wb_page_plan;
static unsigned wb_plan_builds, wb_input_releases, wb_sends;
static unsigned wb_census_builds;
static bool wb_census_tail_bad;
static bool wb_plan_failure_wait;
static uint32 wb_recovered_sources;
static uint64 wb_recovered_boot;
static unsigned wb_census_decodes;
static uint32 rebuild_expected_main_holders = 7;
static unsigned wb_log_calls[3];
static RfSideOnlineOperationKindV1 wb_side_kind;
static bool wb_space_valid;
static bool wb_side_mapped;
static uint32 wb_space_count;
static RfSideSpaceContributionV1 wb_space_contribution;
const RfSideOnlinePlanV1 *
cluster_thread_recovery_fabric_side_plan_v1(const ClusterThreadRecoveryFabricPlanV1 *plan)
{
	return (const RfSideOnlinePlanV1 *)plan;
}
bool
cluster_thread_recovery_fabric_pi_contributions_v1(const ClusterThreadRecoveryFabricPlanV1 *plan)
{
	return plan != NULL && (const void *)plan == wb_page_plan;
}
bool
rf_side_online_plan_pi_storage_lifecycle_v1(const RfSideOnlinePlanV1 *plan,
											const RfPageOnlineTargetViewV1 *view,
											const ClusterWalSourceRef *sources, uint32 count,
											const RfSidePiStorageCaptureV1 *capture)
{
	/* Complete input is a boundary here; the real typed lifecycle and
	 * authenticated DATA integration run in test_cluster_pi_drop_storage. */
	return (const void *)plan == wb_page_plan && view != NULL && sources != NULL && count == 3
		   && capture == NULL;
}
uint32
rf_side_online_plan_operation_count_v1(const RfSideOnlinePlanV1 *plan)
{
	return wb_side_kind == RF_SIDE_ONLINE_OPERATION_INVALID ? 0 : 1;
}
bool
rf_side_online_plan_operation_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
								 RfSideOnlineOperationV1 *out)
{
	if (index != 0 || wb_side_kind == RF_SIDE_ONLINE_OPERATION_INVALID)
		return false;
	memset(out, 0, sizeof(*out));
	out->kind = wb_side_kind;
	out->history_only = true; /* Retained predecessors also carry PI duties. */
	if (wb_space_valid || wb_side_mapped
		|| wb_side_kind == RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL) {
		RfPageOnlineTargetViewV1 view;
		UT_ASSERT(rf_page_online_plan_target_v1(wb_page_plan, 0, &view));
		for (uint32 i = 0; i < view.contributors->edge_count; i++)
			if (view.contributors->edges[i].participant_index == 2) {
				out->identity.participant_index = 2;
				out->identity.record = view.contributors->edges[i].record_identity;
				break;
			}
	}
	return true;
}
bool
rf_side_online_plan_contribution_owners_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
										   RfSideContributionOwnersV1 *out)
{
	if (index != 0
		|| (!wb_side_mapped && !wb_space_valid
			&& wb_side_kind != RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL))
		return false;
	out->space_locator_count = wb_space_valid ? wb_space_count : 0;
	out->owners = wb_space_valid ? RF_SIDE_CONTRIBUTION_SPACE : RF_SIDE_CONTRIBUTION_NATIVE_CONTROL;
	if (wb_side_kind == RF_SIDE_ONLINE_OPERATION_XACT)
		out->owners |= RF_SIDE_CONTRIBUTION_UNDO_HEADER | RF_SIDE_CONTRIBUTION_TERMINAL;
	return true;
}
/* The SIDE planner is an explicit boundary in this endpoint fixture. Its
 * typed payload/history enumeration executes separately in side_xact;
 * actual SPACE DATA/ancestry/ACK integration executes in page_data. This
 * scheduling fixture must never fabricate typed SPACE disposal authority. */
bool
rf_side_online_plan_space_covers_v1(const RfSideOnlinePlanV1 *plan,
									const ClusterSpaceIdentityKey *key, BlockNumber block,
									uint32 ancestor_operation, uint32 completed_operation,
									bool *terminal)
{
	return false;
}

bool
rf_side_online_plan_space_terminal_v1(const RfSideOnlinePlanV1 *plan,
									  const ClusterSpaceIdentityKey *key, BlockNumber block,
									  RfSideSpaceTerminalV1 *out)
{
	return false;
}

bool
rf_side_online_plan_space_incarnation_end_v1(const RfSideOnlinePlanV1 *plan,
											 const ClusterSpaceIdentityKey *key,
											 const uint8 incarnation[16],
											 uint32 completed_operation,
											 RfSideSpaceIncarnationEndV1 *out)
{
	/* Structural ancestry executes against the real SIDE planner in page_data.
	 * This transport fixture cannot fabricate a structural completion. */
	return false;
}

uint32
rf_side_online_plan_space_contribution_count_v1(const RfSideOnlinePlanV1 *plan, uint32 index)
{
	return wb_space_valid && index == 0 ? wb_space_count : UINT32_MAX;
}
bool
rf_side_online_plan_space_contribution_v1(const RfSideOnlinePlanV1 *plan, uint32 index,
										  uint32 locator, RfSideSpaceContributionV1 *out)
{
	if (!wb_space_valid || index != 0 || locator >= wb_space_count)
		return false;
	*out = wb_space_contribution;
	out->result.key.locator.relNumber += locator;
	return true;
}
bool
cluster_thread_recovery_fabric_cut_v1(const ClusterThreadRecoveryFabricPlanV1 *plan, uint32 index,
									  RfContributorStreamCutV1 *out)
{
	RfPageOnlineTargetViewV1 view;
	if (!rf_page_online_plan_target_v1(wb_page_plan, 0, &view)
		|| index >= view.contributors->participant_count)
		return false;
	*out = view.contributors->cuts[index];
	return true;
}
static const ClusterShmemRegion *wb_region;
static uint8 wb_memory[3][4 * sizeof(ClusterPiWritebackMessageV2) + 4096] pg_attribute_aligned(
	MAXIMUM_ALIGNOF);
static uint8 wb_wire[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
static uint32 wb_length;
static int32 wb_destination;
static TimestampTz wb_now = 1000000;
uint64
cluster_storage_quorum_now_us(void)
{
	return wb_now;
}
static ResourceReleaseCallback wb_release_callback;
static ClusterICSendResult wb_send_result = CLUSTER_IC_SEND_DONE;
static void (*wb_send_boundary)(void);
static bool wb_error_after_physical;
static bool wb_candidates;
static uint32 wb_scan_limit, wb_candidate_slot, wb_scan_calls;
static unsigned wb_master_completions;
static ClusterWalInputV1 wb_inputs[3];
static bool wb_inputs_pinned[3], wb_resume_wait;
static unsigned wb_resumes;
static unsigned wb_absorbs;
volatile sig_atomic_t ShutdownRequestPending;
static ClusterGrdPiRebuildCutV1 rebuild_cut;
static bool rebuild_needed, rebuild_apply_ok = true, rebuild_drift, rebuild_root_drift;
static uint32 rebuild_holders, rebuild_applies, rebuild_completions;
static unsigned rebuild_side_blocked, rebuild_logs;
static unsigned rebuild_apply_blocked, rebuild_fail_after = UINT32_MAX;
static unsigned rebuild_plan_blocked;
static RfPageProofDetailV1 rebuild_plan_failure;

void
cluster_grd_inc_pi_rebuild_side_blocked(void)
{
	rebuild_side_blocked++;
}

void
cluster_grd_inc_pi_rebuild_apply_blocked(void)
{
	rebuild_apply_blocked++;
}

void
cluster_grd_inc_pi_rebuild_plan_blocked(void)
{
	rebuild_plan_blocked++;
}

int
cluster_gcs_lookup_master_static(BufferTag tag)
{
	return 1;
}
int
cluster_grd_pi_rebuild_snapshot_v1(ClusterGrdPiRebuildCutV1 *out)
{
	*out = rebuild_cut;
	return rebuild_needed ? 1 : 0;
}
bool
cluster_grd_pi_rebuild_current_v1(const ClusterGrdPiRebuildCutV1 *cut)
{
	return rebuild_needed && memcmp(cut, &rebuild_cut, sizeof(*cut)) == 0;
}
bool
cluster_grd_pi_rebuild_gate_v1(void)
{
	return rebuild_needed;
}
bool
cluster_grd_pi_rebuild_complete_v1(const ClusterGrdPiRebuildCutV1 *cut)
{
	UT_ASSERT(wb_inputs_pinned[cluster_node_id]);
	if (!cluster_grd_pi_rebuild_current_v1(cut))
		return false;
	rebuild_completions++;
	rebuild_needed = false;
	return true;
}
bool
cluster_pcm_rebuild_pi_contributors_v1(const ClusterGrdPiRebuildCutV1 *cut, BufferTag tag,
									   uint32 holders, XLogRecPtr lsn, SCN scn)
{
	BufferTag expected;
	if (!cluster_grd_pi_rebuild_current_v1(cut))
		return false;
	UT_ASSERT_EQ(MyBackendType, B_BG_WRITER);
	UT_ASSERT(wb_inputs_pinned[cluster_node_id]);
	InitBufferTag(&expected, &target.identity.locator, tag.forkNum,
				  tag.forkNum == SPACE_FORKNUM ? tag.blockNum : target.identity.blockno);
	if (tag.forkNum == SPACE_FORKNUM) {
		UT_ASSERT(tag.relNumber >= expected.relNumber
				  && tag.relNumber - expected.relNumber < wb_space_count);
		expected.relNumber = tag.relNumber;
	}
	UT_ASSERT(BufferTagsEqual(&tag, &expected));
	UT_ASSERT_NE(lsn, 0);
	if (tag.forkNum == SPACE_FORKNUM) {
		UT_ASSERT(tag.blockNum <= 1);
		UT_ASSERT_EQ(scn, wb_space_contribution.result_token[tag.blockNum]);
		UT_ASSERT_EQ(holders, 4);
	} else {
		UT_ASSERT(tag.forkNum == MAIN_FORKNUM || tag.forkNum == VISIBILITYMAP_FORKNUM);
		UT_ASSERT_EQ(scn, tag.forkNum == MAIN_FORKNUM ? 80 : 7);
		UT_ASSERT_EQ(holders, tag.forkNum == MAIN_FORKNUM ? rebuild_expected_main_holders : 4);
	}
	rebuild_applies++;
	if (rebuild_drift)
		rebuild_cut.routing_generation++;
	if (rebuild_root_drift)
		wb_input_current = false;
	if (!rebuild_apply_ok || rebuild_applies > rebuild_fail_after)
		return false;
	rebuild_holders |= holders;
	return true;
}

void
AbsorbSyncRequests(void)
{
	UT_ASSERT_EQ(MyBackendType, B_CHECKPOINTER);
	UT_ASSERT(!locks[0] && !locks[1]);
	wb_absorbs++;
}

uint32
cluster_pcm_lock_pi_candidates_v1(uint32 *cursor, uint32 budget, BufferTag *tags, uint32 capacity)
{
	UT_ASSERT_EQ(MyBackendType, B_CHECKPOINTER);
	UT_ASSERT(capacity > 0 && budget >= capacity);
	if (wb_scan_paused)
		return 0;
	if (wb_scan_limit != 0) {
		uint32 start = *cursor;
		uint32 end = Min(start + budget, wb_scan_limit);
		UT_ASSERT_EQ(budget, 128);
		wb_scan_calls++;
		*cursor = end == wb_scan_limit ? 0 : end;
		if (wb_candidate_slot < start || wb_candidate_slot >= end)
			return 0;
	}
	if (!wb_candidates)
		return 0;
	wb_candidates = false;
	tags[0] = wb_storage_cut.resource;
	if (wb_multiple)
		tags[1] = wb_vm_cut.resource;
	return wb_multiple ? 2 : 1;
}
static Latch wb_latch;
Latch *MyLatch = &wb_latch;
extern int (*cluster_unit_wait_latch_hook)(Latch *, int, long, uint32);
static unsigned wb_wait_latch_calls, wb_wait_latch_immediate_wakes, wb_wait_latch_timeouts;
static long wb_wait_latch_last_timeout, wb_wait_latch_timeout_ms;
static int
wb_wait_latch_probe(Latch *latch, int events, long timeout, uint32 event)
{
	UT_ASSERT(latch == MyLatch);
	UT_ASSERT((events & (WL_LATCH_SET | WL_TIMEOUT)) == (WL_LATCH_SET | WL_TIMEOUT));
	(void)event;
	wb_wait_latch_calls++;
	wb_wait_latch_last_timeout = timeout;
	if (latch->is_set) {
		wb_wait_latch_immediate_wakes++;
		return WL_LATCH_SET;
	}
	wb_wait_latch_timeouts++;
	wb_wait_latch_timeout_ms += timeout;
	return WL_TIMEOUT;
}
static void
wb_wait_latch_probe_reset(void)
{
	wb_wait_latch_calls = 0;
	wb_wait_latch_immediate_wakes = 0;
	wb_wait_latch_timeouts = 0;
	wb_wait_latch_last_timeout = 0;
	wb_wait_latch_timeout_ms = 0;
	MyLatch->is_set = false;
}
void
ResetLatch(Latch *latch)
{
	UT_ASSERT(latch == MyLatch);
	latch->is_set = false;
}
bool (*cluster_pcm_identity_wait_service)(const BufferTag *tag, bool sleep);
static unsigned waiting_data_polls, identity_data_starts, reservation_resumes;
static bool identity_data_expected;
/* The DATA job is stubbed in this writeback-only fixture. */
void
cluster_pi_data_register_cleanup_v1(void)
{}
ClusterControlRootResult
cluster_pi_data_begin_v1(const ClusterSpaceIdentityKey *key, const ClusterPcmPiWriteCutV1 *cut,
						 ClusterPiDataV1 **out)
{
	/* The identity DATA cut changes to STORAGE while this request is pending. */
	if (identity_data_expected && cut->holder.assertion.resource.forkNum == SPACE_FORKNUM
		&& cut->holder.assertion.resource.blockNum == 0) {
		identity_data_starts++;
		*out = (ClusterPiDataV1 *)&identity_data_starts;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	UT_ASSERT(false);
	return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
}
ClusterControlRootResult
cluster_pi_data_poll_v1(ClusterPiDataV1 *job, ClusterPageDataReceiptV1 **out)
{
	if (job == (ClusterPiDataV1 *)&identity_data_starts)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (job == (ClusterPiDataV1 *)&waiting_data_polls) {
		waiting_data_polls++;
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	}
	UT_ASSERT(false);
	return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
}
bool
cluster_pi_data_suspend_v1(ClusterPiDataV1 *job)
{
	UT_ASSERT(job == (ClusterPiDataV1 *)&waiting_data_polls);
	return true;
}
ClusterControlRootResult
cluster_pi_data_resume_v1(ClusterPiDataV1 *job)
{
	UT_ASSERT(job == (ClusterPiDataV1 *)&waiting_data_polls);
	reservation_resumes++;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
void
cluster_pi_data_release_v1(ClusterPiDataV1 **job)
{
	if (*job == (ClusterPiDataV1 *)&waiting_data_polls
		|| *job == (ClusterPiDataV1 *)&identity_data_starts)
		*job = NULL;
	UT_ASSERT(*job == NULL);
}
bool
cluster_pcm_lock_pi_write_complete_v1(const ClusterPageDataReceiptV1 *receipt,
									  const RfPageOnlinePlanV1 *plan,
									  const ClusterWalSourceRef *sources, uint32 count,
									  const ClusterPiPhysicalAckV1 *const *acks, uint32 ack_count,
									  uint32 *holders)
{
	UT_ASSERT(false);
	return false;
}
bool
cluster_pcm_lock_pi_storage_complete_v1(const ClusterPageDataReceiptV1 *receipt,
										const RfPageOnlinePlanV1 *plan,
										const ClusterWalSourceRef *sources, uint32 count,
										const ClusterPiPhysicalAckV1 *const *acks, uint32 ack_count,
										uint32 *holders)
{
	ClusterPcmPiStorageCutV1 cut;
	ClusterPcmPiStorageCutV1 *current;
	uint32 bitmap = 0;
	UT_ASSERT_EQ(MyBackendType, B_CHECKPOINTER);
	*holders = 0;
	if (!cluster_page_data_pi_storage_proof_v1(receipt, plan, sources, count, &cut))
		return false;
	current = wb_multiple && cut.resource.forkNum == VISIBILITYMAP_FORKNUM ? &wb_vm_cut
																		   : &wb_storage_cut;
	if (memcmp(&cut, current, sizeof(cut)) != 0)
		return false;
	for (uint32 i = 0; i < ack_count; i++) {
		int32 node;
		if (!cluster_page_data_pi_ack_read_v1(acks[i], receipt, &node) || node < 0 || node >= 3
			|| (bitmap & (1u << node)))
			return false;
		bitmap |= 1u << node;
	}
	if (bitmap != cut.pi_holders_bitmap)
		return false;
	wb_master_completions++;
	*holders = bitmap;
	current->pi_holders_bitmap = 0;
	return true;
}

uint64
GetSystemIdentifier(void)
{
	return writer.claim.identity.system_identifier;
}
uint64
cluster_epoch_get_current(void)
{
	return wb_epoch;
}
bool
cluster_qvotec_in_quorum(void)
{
	return wb_quorum;
}
bool
cluster_normal_stop_requested(void)
{
	return wb_stop;
}
bool
cluster_normal_stop_continuation_allowed(void)
{
	return !wb_stop || wb_continue;
}
bool
cluster_reconfig_has_pending_prebump_stage(void)
{
	return wb_reconfig;
}
TimestampTz
GetCurrentTimestamp(void)
{
	return wb_now;
}
ClusterMembershipState
cluster_membership_get_state(int32 node)
{
	if (node >= 0 && node < 3 && (wb_recovered_sources & (1u << node)))
		return CLUSTER_MEMBER_DEAD;
	return node >= 0 && node < 3 ? CLUSTER_MEMBER_MEMBER : CLUSTER_MEMBER_ABSENT;
}
uint64
cluster_membership_cut_generation(void)
{
	return wb_membership_generation;
}
bool
cluster_membership_cut_generation_current(uint64 expected)
{
	return expected != 0 && !(expected & 1) && expected == wb_membership_generation;
}
/* External read-only identity boundaries; this never substitutes for a
 * structural receipt, retained ancestry, physical discard or opaque ACK. */
uint32
cluster_ic_local_capability_word(void)
{
	return wb_local_caps;
}
bool
cluster_sf_peer_capability_word_sample(int32 peer, uint32 required, uint32 *word,
									   uint32 *generation)
{
	UT_ASSERT(peer >= 0 && peer < 3 && peer != cluster_node_id);
	UT_ASSERT_EQ(required, PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2);
	*word = wb_peer_caps;
	*generation = wb_cap_generation;
	wb_cap_samples++;
	if (wb_cap_samples > 1 && wb_cap_drift == 1)
		(*generation)++;
	if (wb_cap_samples == 1 && wb_cap_drift == 2)
		wb_membership_generation += 2;
	if (wb_cap_samples == 1 && wb_cap_drift == 3)
		writer.claim.identity.origin_owner_incarnation++;
	return wb_cap_available && (wb_peer_caps & required) == required;
}
bool
cluster_ko_shared_cut_current_v2(const ClusterKoSharedMessageV2 *request)
{
	UT_ASSERT(request != NULL && request->verb == CLUSTER_KO_SHARED_REQUEST);
	return wb_ko_current;
}
static bool wb_formation_available = true;

bool
cluster_reconfig_capture_formation_snapshot_v1(uint16 origin, ClusterFormationSnapshotV1 *snapshot)
{
	if (!wb_formation_available || origin != cluster_node_id + 1)
		return false;
	memset(snapshot, 0, sizeof(*snapshot));
	snapshot->local_epoch = wb_epoch;
	for (unsigned n = 0; n < lengthof(wb_boots); n++) {
		snapshot->membership.membership_state[n] = CLUSTER_MEMBER_MEMBER;
		snapshot->membership.last_admitted_incarnation[n] = wb_boots[n];
	}
	return true;
}

uint64
cluster_membership_get_last_admitted_incarnation(int32 node)
{
	return node >= 0 && node < 3 ? wb_boots[node] : 0;
}
int32
cluster_gcs_lookup_master(BufferTag tag)
{
	return wb_route;
}
bool
cluster_pcm_lock_pi_write_snapshot_v1(BufferTag tag, ClusterPcmPiWriteCutV1 *out)
{
	return false;
}
bool
cluster_pcm_lock_pi_storage_snapshot_v1(BufferTag tag, ClusterPcmPiStorageCutV1 *out)
{
	if (wb_multiple && BufferTagsEqual(&tag, &wb_vm_cut.resource)) {
		*out = wb_vm_cut;
		return true;
	}
	if (!BufferTagsEqual(&tag, &wb_storage_cut.resource))
		return false;
	*out = wb_storage_cut;
	return true;
}
bool
pg_strong_random(void *ptr, size_t length)
{
	UT_ASSERT_EQ(length, sizeof(wb_nonce));
	++wb_nonce;
	memcpy(ptr, &wb_nonce, length);
	return true;
}
static unsigned wb_lmon_wakeups;
void
cluster_lmon_wakeup(void)
{
	wb_lmon_wakeups++;
}
void
SetLatch(Latch *latch)
{
	if (latch != NULL)
		latch->is_set = true;
}
void
RegisterResourceReleaseCallback(ResourceReleaseCallback callback, void *arg)
{
	wb_release_callback = callback;
}
void
before_shmem_exit(pg_on_exit_callback callback, Datum arg)
{}
void
cluster_shmem_register_region(const ClusterShmemRegion *region)
{
	wb_region = region;
}
void *
ShmemInitStruct(const char *name, Size size, bool *found)
{
	if (strcmp(name, "pgrac PI writeback") != 0)
		return page_fixture_ShmemInitStruct(name, size, found);
	UT_ASSERT(size <= sizeof(wb_memory[0]));
	*found = false;
	return wb_memory[cluster_node_id];
}
void
cluster_ic_register_msg_type(const ClusterICMsgTypeInfo *info)
{
	UT_ASSERT_EQ(info->plane, CLUSTER_IC_PLANE_CONTROL);
}
ClusterICSendResult
cluster_ic_send_envelope(uint8 type, int32 destination, const void *payload, uint32 length)
{
	UT_ASSERT_EQ(type, PGRAC_IC_MSG_PI_WRITEBACK);
	UT_ASSERT_EQ(MyBackendType, B_LMON);
	UT_ASSERT(length <= sizeof(wb_wire));
	memcpy(wb_wire, payload, length);
	wb_length = length;
	wb_destination = destination;
	wb_sends++;
	if (wb_send_boundary != NULL)
		wb_send_boundary();
	return wb_send_result;
}
ClusterControlRootResult
cluster_wal_inputs_begin_v1(const uint8 uuid[16], uint64 sysid, ClusterWalInputsV1 **out)
{
	UT_ASSERT(MyBackendType == B_BG_WRITER || MyBackendType == B_CHECKPOINTER);
	wb_inputs_pinned[cluster_node_id] = true;
	*out = (void *)1;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
uint32
cluster_wal_inputs_count_v1(ClusterWalInputsV1 *inputs)
{
	return 3;
}
const ClusterWalInputV1 *
cluster_wal_inputs_at_v1(ClusterWalInputsV1 *inputs, uint32 index)
{
	return index < 3 ? &wb_inputs[index] : NULL;
}
ClusterControlRootResult
cluster_wal_inputs_revalidate_v1(ClusterWalInputsV1 *inputs)
{
	if (wb_error_after_physical && pi_discards != 0) {
		wb_error_after_physical = false;
		pg_re_throw();
	}
	return wb_input_current && wb_inputs_pinned[cluster_node_id] ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
																 : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}
ClusterControlRootResult
cluster_wal_inputs_suspend_v1(ClusterWalInputsV1 *inputs)
{
	wb_inputs_pinned[cluster_node_id] = false;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_wal_inputs_resume_v1(ClusterWalInputsV1 *inputs)
{
	wb_resumes++;
	if (wb_resume_wait)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	wb_inputs_pinned[cluster_node_id] = true;
	return cluster_wal_inputs_revalidate_v1(inputs);
}
ClusterControlRootResult
cluster_wal_inputs_wait_failed_v1(ClusterWalInputsV1 *inputs)
{
	wb_inputs_pinned[cluster_node_id] = false;
	return wb_input_current ? CLUSTER_CONTROL_ROOT_OK_PRIMARY : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}
ClusterControlRootResult
cluster_wal_inputs_contributions_v1(ClusterWalInputsV1 *inputs, bool space_active,
									ClusterThreadRecoveryFabricPlanV1 **out, uint64 *records,
									RfPageProofDetailV1 *detail)
{
	UT_ASSERT(wb_inputs_pinned[cluster_node_id]);
	*out = NULL;
	*records = 0;
	*detail = RF_PAGE_PROOF_DETAIL_OK;
	if (wb_input_wait)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	wb_plan_builds++;
	if (rebuild_plan_failure != RF_PAGE_PROOF_DETAIL_OK) {
		*detail = rebuild_plan_failure;
		return wb_plan_failure_wait ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
									: CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	}
	*out = (void *)wb_page_plan;
	*records = 3;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
/* The physical scanner and typed decoder are separate boundaries here;
 * their real bytes/identity paths run in control_root and side_xact tests. */
static struct {
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber blockno;
	uint64 token;
} census_component;

RfPageProofDetailV1
cluster_thread_recovery_record_census_v1(XLogReaderState *record, const ClusterWalSourceRef *source,
										 const RfContributorStreamCutV1 *cut,
										 ClusterRecoveryContributionVisitorV1 visitor, void *arg)
{
	wb_census_decodes++;
	if (source->claim.identity.origin_owner_incarnation == 0
		|| source->claim.identity.origin_owner_incarnation != cut->origin_owner_incarnation
		|| source->claim.identity.origin_thread_id != cut->failed_thread
		|| source->timeline != cut->timeline_id)
		return RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
	return visitor(arg, &census_component.locator, census_component.forknum,
				   census_component.blockno, census_component.token)
			   ? RF_PAGE_PROOF_DETAIL_OK
			   : RF_PAGE_PROOF_DETAIL_WOULD_BLOCK;
}

/* ROOT/source validation is exercised by the actual input-owner tests. */
bool
cluster_wal_inputs_recovered_prefix_v1(ClusterWalInputsV1 *inputs,
									   const ClusterWalSourceRef *source, XLogRecPtr *end)
{
	int node = source->claim.identity.origin_node_id;
	UT_ASSERT(wb_inputs_pinned[cluster_node_id]);
	*end = InvalidXLogRecPtr;
	if (node < 0 || node >= 3 || !(wb_recovered_sources & (1u << node))
		|| source->claim.identity.origin_owner_incarnation != wb_recovered_boot)
		return false;
	*end = UINT64_MAX;
	return true;
}

bool
cluster_wal_inputs_recovered_owner_v1(ClusterWalInputsV1 *inputs, int32 node,
									  ClusterWalSourceRef *out)
{
	XLogRecPtr end;
	if (node < 0 || node >= 3 || !wb_inputs_pinned[cluster_node_id] || !wb_inputs[node].current
		|| wb_inputs[node].checkpoint.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
		|| !cluster_wal_inputs_recovered_prefix_v1(inputs, &wb_inputs[node].source, &end))
		return false;
	*out = wb_inputs[node].source;
	return true;
}

ClusterControlRootResult
cluster_wal_inputs_census_v1(ClusterWalInputsV1 *inputs, ClusterWalCensusVisitorV1 visitor,
							 void *arg, uint64 *records, RfPageProofDetailV1 *detail)
{
	XLogReaderState reader = { 0 };
	UT_ASSERT(wb_inputs_pinned[cluster_node_id]);
	*records = 0;
	*detail = RF_PAGE_PROOF_DETAIL_OK;
	if (wb_input_wait)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	wb_plan_builds++;
	wb_census_builds++;
	*detail = rebuild_plan_failure;
	if (*detail != RF_PAGE_PROOF_DETAIL_OK)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	for (uint32 target_index = 0; target_index < rf_page_online_plan_target_count_v1(wb_page_plan);
		 target_index++) {
		RfPageOnlineTargetViewV1 view;
		UT_ASSERT(rf_page_online_plan_target_v1(wb_page_plan, target_index, &view));
		census_component.locator = view.page_identity.locator;
		census_component.forknum = view.page_identity.forknum;
		census_component.blockno = view.page_identity.blockno;
		for (uint32 i = 0; i < view.contributors->edge_count; i++) {
			const RfPageStableEdgeInputV1 *edge = &view.contributors->edges[i];
			ClusterWalSourceRef source;
			UT_ASSERT(
				rf_page_online_plan_source_v1(wb_page_plan, edge->participant_index, &source));
			reader.ReadRecPtr = edge->record_identity.read_rec_ptr;
			reader.EndRecPtr = edge->record_identity.end_rec_ptr;
			census_component.token = edge->result_token;
			*detail
				= visitor(&reader, &source, &view.contributors->cuts[edge->participant_index], arg);
			if (*detail != RF_PAGE_PROOF_DETAIL_OK)
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
			(*records)++;
		}
	}
	if (wb_side_kind != RF_SIDE_ONLINE_OPERATION_INVALID) {
		RfSideContributionOwnersV1 owners;
		ClusterWalSourceRef source;
		RfContributorStreamCutV1 cut;
		if (!rf_side_online_plan_contribution_owners_v1((void *)wb_page_plan, 0, &owners)) {
			*detail = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		}
		UT_ASSERT(rf_page_online_plan_source_v1(wb_page_plan, 2, &source));
		UT_ASSERT(cluster_thread_recovery_fabric_cut_v1((void *)wb_page_plan, 2, &cut));
		for (uint32 i = 0; i < owners.space_locator_count; i++) {
			RfSideSpaceContributionV1 space = { 0 };
			UT_ASSERT(
				rf_side_online_plan_space_contribution_v1((void *)wb_page_plan, 0, i, &space));
			if (space.result.key.database_incarnation != source.claim.database_incarnation) {
				*detail = RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
			}
			census_component.locator = space.result.key.locator;
			census_component.forknum = SPACE_FORKNUM;
			for (uint8 block = 0; block < 2; block++) {
				if (!(space.page_mask & (1u << block)))
					continue;
				census_component.blockno = block;
				census_component.token = space.result_token[block];
				*detail = visitor(&reader, &source, &cut, arg);
				if (*detail != RF_PAGE_PROOF_DETAIL_OK)
					return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
				(*records)++;
			}
		}
	}
	if (wb_census_tail_bad) {
		*detail = RF_PAGE_PROOF_DETAIL_SOURCE_GAP;
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Native temporary file owner is replaced with a real FILE in this fixture. */
struct BufFile {
	FILE *file;
};
static unsigned census_file_open, census_file_reads;
BufFile *
BufFileCreateTemp(bool interXact)
{
	BufFile *file = malloc(sizeof(*file));
	UT_ASSERT(!interXact && file != NULL);
	file->file = tmpfile();
	UT_ASSERT(file->file != NULL);
	census_file_open++;
	return file;
}
void
BufFileClose(BufFile *file)
{
	UT_ASSERT_EQ(fclose(file->file), 0);
	census_file_open--;
	free(file);
}
void
BufFileWrite(BufFile *file, const void *ptr, size_t size)
{
	UT_ASSERT_EQ(fwrite(ptr, 1, size, file->file), size);
}
void
BufFileReadExact(BufFile *file, void *ptr, size_t size)
{
	UT_ASSERT_EQ(fread(ptr, 1, size, file->file), size);
	census_file_reads++;
}
int
BufFileSeek(BufFile *file, int fileno, off_t offset, int whence)
{
	UT_ASSERT_EQ(fileno, 0);
	return fseeko(file->file, offset, whence);
}

void
cluster_wal_inputs_release_v1(ClusterWalInputsV1 **inputs)
{
	wb_inputs_pinned[cluster_node_id] = false;
	if (*inputs != NULL)
		wb_input_releases++;
	*inputs = NULL;
}
uint32
cluster_thread_recovery_fabric_participant_count_v1(const ClusterThreadRecoveryFabricPlanV1 *plan)
{
	UT_ASSERT((const void *)plan == wb_page_plan);
	return 3;
}
const RfPageOnlinePlanV1 *
cluster_thread_recovery_fabric_page_plan_v1(const ClusterThreadRecoveryFabricPlanV1 *plan)
{
	UT_ASSERT((const void *)plan == wb_page_plan);
	return wb_page_plan;
}
void
cluster_thread_recovery_fabric_plan_destroy_v1(ClusterThreadRecoveryFabricPlanV1 **plan)
{
	*plan = NULL; /* This fixture retains the real PAGE plan until scenario end. */
}

static bool wb_allocation_error;
static void *
wb_palloc0(Size size)
{
	if (wb_allocation_error) {
		wb_allocation_error = false;
		pg_re_throw();
	}
	return palloc0(size);
}
#define palloc0 wb_palloc0
static void wb_elog(int level, const char *format, ...) pg_attribute_printf(2, 3);
static void
wb_elog(int level, const char *format, ...)
{
	char message[256];
	va_list args;
	va_start(args, format);
	vsnprintf(message, sizeof(message), format, args);
	va_end(args);
	UT_ASSERT_EQ(level, LOG);
	UT_ASSERT(strstr(message, "PGRAC_FAMILY=PI_WRITEBACK action=PAGE_DEFERRED stage=") != NULL);
	wb_log_calls[cluster_node_id]++;
}
#undef elog
#define elog wb_elog
#undef ereport
#define ereport(level, rest)                                                                       \
	do {                                                                                           \
		if ((level) >= ERROR) {                                                                    \
			InterruptHoldoffCount = 0;                                                             \
			pg_re_throw();                                                                         \
		} else if ((level) == LOG)                                                                 \
			rebuild_logs++;                                                                        \
	} while (0)
/* This transport-only boundary supplies an original owner's exported fact.
 * Real KO/sealed SIDE/PAGE construction and remote import are exercised by
 * page_data; a returned transport ACK here is not a physical-disposal test. */
static bool wb_structural_fact_ready;
static ClusterPiWritebackFactV2 wb_structural_fact;
static bool wb_structure_schedule, wb_structure_proof_ok, wb_structure_local_ok;
static ClusterKoStructurePollV2 wb_structure_finish_result;
static unsigned wb_structure_finish_calls;
static ClusterKoStructurePollV2
wb_structure_finish_for_schedule(uint32 slot, uint64 serial)
{
	UT_ASSERT_EQ(slot, 7);
	UT_ASSERT_EQ(serial, 19);
	wb_structure_finish_calls++;
	return wb_structure_finish_result;
}

static unsigned wb_structure_local_acks, wb_structure_imports, wb_structure_completions;
/* Scheduler-only opaque-owner seams. The PAGE suite separately verifies
 * real sealed ancestry, physical disposal and local/remote ACK lifetimes. */
static bool
wb_structure_next_for_schedule(uint32 *cursor, uint64 *serial, ClusterPageWalBindingV1 *terminal)
{
	if (!wb_structure_schedule || *cursor > 7)
		return false;
	*cursor = 8;
	*serial = 19;
	*terminal = wb_structural_fact.proof.structural.terminal.binding;
	return true;
}
static bool
wb_structure_receipt_for_schedule(uint32 slot, uint64 serial, const RfPageIdentityV1 *page,
								  const ClusterThreadRecoveryFabricPlanV1 *plan,
								  ClusterPageStructuralReceiptV2 **out)
{
	BufferTag tag;
	InitBufferTag(&tag, &page->locator, page->forknum, page->blockno);
	UT_ASSERT(wb_inputs_pinned[0] && cluster_node_id == 0);
	if (!wb_structure_proof_ok || slot != 7 || serial != 19 || (const void *)plan != wb_page_plan
		|| !BufferTagsEqual(&tag, &wb_storage_cut.resource))
		return false;
	*out = (void *)73;
	return true;
}
static bool
wb_structure_proof_for_schedule(const ClusterPageStructuralReceiptV2 *receipt,
								ClusterPcmPiWriteCutV1 *x, ClusterPcmPiStorageCutV1 *s)
{
	if (!wb_structure_proof_ok || receipt != (void *)73)
		return false;
	*x = wb_structural_fact.proof.structural.terminal.write_cut;
	*s = wb_structural_fact.proof.structural.terminal.storage_cut;
	return true;
}
static bool
wb_structure_local_ack_for_schedule(const ClusterPageStructuralReceiptV2 *receipt,
									ClusterWalInputsV1 *inputs, ClusterPiStructuralAckV2 **out)
{
	if (receipt != (void *)73)
		return cluster_bufmgr_ack_pi_at_structure_v2(receipt, inputs, out);
	UT_ASSERT(cluster_node_id == 0 && wb_inputs_pinned[0] && inputs == (void *)1);
	if (!wb_structure_local_ok || !wb_structure_proof_ok || receipt != (void *)73)
		return false;
	wb_structure_local_acks++;
	*out = (void *)91;
	return true;
}
static bool
wb_structure_import_for_schedule(const ClusterPiWritebackJobV1 *job, uint32 index,
								 const ClusterPageStructuralReceiptV2 *receipt,
								 ClusterWalInputsV1 *inputs, ClusterPiStructuralAckV2 **out)
{
	ClusterWalWriterToken peer;
	UT_ASSERT(cluster_node_id == 0 && wb_inputs_pinned[0] && inputs == (void *)1);
	if (!wb_structure_proof_ok
		|| !cluster_pi_writeback_structural_ack_read_v2(job, index, receipt, &peer)
		|| peer.ref.claim.identity.origin_node_id != 1)
		return false;
	wb_structure_imports++;
	*out = (void *)92;
	return true;
}
static bool
wb_structure_complete_for_schedule(const ClusterPageStructuralReceiptV2 *receipt,
								   const ClusterPiStructuralAckV2 *const *acks, uint32 count,
								   uint32 *holders)
{
	UT_ASSERT(cluster_node_id == 0 && wb_inputs_pinned[0]);
	if (!wb_structure_proof_ok || receipt != (void *)73 || count != 2 || acks[0] != (void *)91
		|| acks[1] != (void *)92)
		return false;
	wb_structure_completions++;
	*holders = 3;
	return true;
}
static void
wb_structure_receipt_free_for_schedule(ClusterPageStructuralReceiptV2 **receipt)
{
	if (*receipt == (void *)73)
		*receipt = NULL;
	else
		cluster_page_structural_receipt_free_v2(receipt);
}
static void
wb_structure_ack_free_for_schedule(ClusterPiStructuralAckV2 **ack)
{
	if (*ack == (void *)91 || *ack == (void *)92)
		*ack = NULL;
	else
		cluster_page_structural_pi_ack_free_v2(ack);
}
static bool
wb_structural_fact_for_transport(const ClusterPageStructuralReceiptV2 *receipt, int32 peer,
								 ClusterPiWritebackFactV2 *out)
{
	if (!wb_structural_fact_ready || receipt != (const void *)73 || peer != 1)
		return false;
	*out = wb_structural_fact;
	return true;
}
#define cluster_page_structural_pi_fact_v2 wb_structural_fact_for_transport
static bool wb_offer_read_for_transport(uint32 *cursor, int32 peer, uint64 *serial,
										ClusterPiWritebackFactV2 *out);
static bool wb_offer_complete_for_transport(uint32 slot, uint64 serial,
											const ClusterPiWritebackJobV1 *job);
#define cluster_ko_shared_structure_offer_next_v2 wb_offer_read_for_transport
#define cluster_ko_shared_structure_offer_complete_v2 wb_offer_complete_for_transport
#define cluster_ko_shared_structure_next_v2 wb_structure_next_for_schedule
#define cluster_ko_shared_structure_finish_local_v2 wb_structure_finish_for_schedule
#define cluster_page_structural_from_ko_v2 wb_structure_receipt_for_schedule
#define cluster_page_structural_pi_proof_v2 wb_structure_proof_for_schedule
#define cluster_bufmgr_ack_pi_at_structure_v2 wb_structure_local_ack_for_schedule
#define cluster_page_structural_pi_ack_import_v2 wb_structure_import_for_schedule
#define cluster_pcm_lock_pi_structural_complete_v2 wb_structure_complete_for_schedule
#define cluster_page_structural_receipt_free_v2 wb_structure_receipt_free_for_schedule
#define cluster_page_structural_pi_ack_free_v2 wb_structure_ack_free_for_schedule
/* Ordinary source jobs execute with actual PCM/PAGE owners in the separate
 * source_coverage composition. These endpoint cases may not enter them. */
void
cluster_pcm_lock_resource_x_source_coverage_wait_capacity(const ResourceXSourceDrainWork *work,
														  bool (*available)(void))
{
	(void)work;
	(void)available;
	UT_ASSERT(false);
}
ClusterControlRootResult
cluster_wal_inputs_waiting_cut_v1(ClusterWalInputsV1 *inputs, bool consume)
{
	(void)inputs;
	(void)consume;
	return CLUSTER_CONTROL_ROOT_ABSENT;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_source_coverage_snapshot_exact(const ResourceXSourceDrainWork *work,
														   ResourceXDecodedFrame *block)
{
	(void)work;
	(void)block;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_source_coverage_claim_exact(const ResourceXSourceDrainWork *work,
														const ResourceXDecodedFrame *block,
														bool claimed, bool cancel)
{
	(void)work;
	(void)block;
	(void)claimed;
	(void)cancel;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
ResourceXApplyResult
cluster_pcm_lock_resource_x_source_drain_complete_exact(const ResourceXSourceDrainWork *work,
														ResourceXApplyResult result)
{
	(void)work;
	(void)result;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
ResourceXApplyResult
cluster_gcs_block_resource_x_source_coverage_capture(const ResourceXSourceDrainWork *work,
													 const ResourceXDecodedFrame *block,
													 const ClusterPcmSourceCoverage *page,
													 const char **coverage_failure)
{
	(void)work;
	(void)block;
	(void)page;
	(void)coverage_failure;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}
static unsigned wb_drain_wakes;
void
cluster_pcm_lock_resource_x_source_drain_content_released(void)
{
	wb_drain_wakes++;
}
#include "../../backend/cluster/cluster_pi_writeback.c"
#undef cluster_page_structural_pi_fact_v2
#undef cluster_ko_shared_structure_offer_next_v2
#undef cluster_ko_shared_structure_offer_complete_v2
#undef cluster_ko_shared_structure_next_v2
#undef cluster_ko_shared_structure_finish_local_v2
#undef cluster_page_structural_from_ko_v2
#undef cluster_page_structural_pi_proof_v2
#undef cluster_bufmgr_ack_pi_at_structure_v2
#undef cluster_page_structural_pi_ack_import_v2
#undef cluster_pcm_lock_pi_structural_complete_v2
#undef cluster_page_structural_receipt_free_v2
#undef cluster_page_structural_pi_ack_free_v2
#include "../../backend/cluster/cluster_pi_rebuild.c"
#undef palloc0

static void
wb_select(int node, BackendType role)
{
	cluster_node_id = node;
	MyBackendType = role;
	MyProcPid = 100 + node;
	writer = wb_sources[node];
	ack_boot = wb_boots[node];
	CurrentResourceOwner = node == 0 ? (void *)1 : (void *)2;
	wb_shared = (WritebackShared *)wb_memory[node];
}

static ClusterPageDataReceiptV1 *
wb_setup(void)
{
	ClusterPageDataReceiptV1 *data = NULL;
	wb_multiple = false;
	wb_epoch = ack_writer_epoch = 1;
	wb_membership_generation = 2;
	wb_local_caps = wb_peer_caps = 0;
	wb_cap_generation = 7;
	wb_cap_available = wb_ko_current = true;
	wb_cap_samples = wb_cap_drift = wb_route = 0;
	wb_recovered_sources = 0;
	wb_recovered_boot = 9;
	wb_quorum = wb_input_current = true;
	wb_stop = wb_input_wait = false;
	wb_continue = true;
	wb_reconfig = wb_scan_paused = false;
	wb_plan_failure_wait = false;
	rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_OK;
	wb_send_result = CLUSTER_IC_SEND_DONE;
	wb_send_boundary = NULL;
	wb_error_after_physical = false;
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	wb_plan_builds = wb_input_releases = wb_sends = 0;
	memset(wb_log_calls, 0, sizeof(wb_log_calls));
	memset(wb_inputs_pinned, 0, sizeof(wb_inputs_pinned));
	wb_resumes = 0;
	wb_absorbs = 0;
	wb_lmon_wakeups = 0;
	wb_resume_wait = false;
	wb_master_completions = 0;
	wb_candidates = false;
	wb_offer_present = false;
	wb_scan_limit = wb_candidate_slot = wb_scan_calls = wb_scan_cursor = 0;
	wb_offer_accepted = 0;
	wb_offer_complete_calls = 0;
	wb_structure_schedule = false;
	wb_structure_finish_result = CLUSTER_KO_STRUCTURE_PENDING;
	wb_structure_finish_calls = 0;
	wb_structure_proof_ok = wb_structure_local_ok = true;
	wb_structure_local_acks = wb_structure_imports = wb_structure_completions = 0;
	memset(wb_offer_scan, 0, sizeof(wb_offer_scan));
	wb_offer_peer = 0;
	wb_batch_turn = WB_BATCH_STRUCTURE;
	wb_structure_scan = 0;
	memset(wb_structure_page_scan, 0, sizeof(wb_structure_page_scan));
	memset(wb_structure_serials, 0, sizeof(wb_structure_serials));
	wb_page_plan = prepare_storage_observation(wb_sources, &wb_storage_cut);
	wb_storage_cut.master_session_incarnation = 9;
	UT_ASSERT(cluster_bufmgr_observe_pi_storage_v1(&target, &wb_storage_cut, wb_page_plan,
												   wb_sources, 3, &data));
	cluster_pi_writeback_shmem_register_v1();
	for (int node = 0; node < 3; node++) {
		wb_boots[node] = 9;
		memset(&wb_inputs[node], 0, sizeof(wb_inputs[node]));
		wb_inputs[node].kind = CLUSTER_WAL_INPUT_CHECKPOINT;
		wb_inputs[node].current = true;
		wb_inputs[node].source = wb_sources[node];
		wb_inputs[node].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN;
		wb_select(node, B_LMON);
		wb_region->init_fn();
	}
	wb_select(0, B_CHECKPOINTER);
	wb_now += 1000000;
	return data;
}

static ClusterPageDataReceiptV1 *
wb_second_page(void)
{
	ClusterPageDataTargetV1 vm_target = target;
	ClusterPageDataReceiptV1 *data = NULL;
	wb_multiple = true;
	wb_vm_cut = wb_storage_cut;
	wb_vm_cut.resource.forkNum = vm_target.identity.forknum = VISIBILITYMAP_FORKNUM;
	/* The existing sealed decoded record changes both MAIN and VM to token
	 * 7; the file-backed fixture contains those same header bytes. */
	UT_ASSERT(cluster_bufmgr_observe_pi_storage_v1(&vm_target, &wb_vm_cut, wb_page_plan, wb_sources,
												   3, &data));
	return data;
}

static ClusterPiWritebackJobV1 *
wb_start(ClusterPageDataReceiptV1 *data)
{
	ClusterPiWritebackJobV1 *job = NULL;
	UT_ASSERT_EQ(cluster_pi_writeback_begin_v1((const ClusterPageDataReceiptV1 **)&data, 1,
											   &wb_sources[1], &job),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	wb_select(0, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 1);
	return job;
}

static void
wb_deliver(int source, int dest, const uint8 *wire, uint32 length)
{
	ClusterICEnvelope env = { 0 };
	wb_select(dest, B_LMON);
	env.msg_type = PGRAC_IC_MSG_PI_WRITEBACK;
	env.source_node_id = source;
	env.dest_node_id = dest;
	env.epoch = wb_epoch;
	env.payload_length = length;
	cluster_pi_writeback_ingress_v1(&env, wire);
}

UT_TEST(lost_physical_ack_replays_same_receipt_without_releasing_again)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = NULL;
	ClusterPiPhysicalAckV1 *ack = NULL;
	uint8 request[CLUSTER_PI_WRITEBACK_MAX_BYTES];
	uint32 request_length;
	int32 node;
	UT_ASSERT_EQ(cluster_pi_writeback_begin_v1((const ClusterPageDataReceiptV1 **)&data, 1,
											   &wb_sources[1], &job),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	wb_select(0, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 1);
	request_length = wb_length;
	memcpy(request, wb_wire, wb_length);
	physical_pi_from_source(&wb_sources[1], 6);
	/* The first authenticated NOTIFY arrives while the local source
	 * still has the physical slot. Replay it at release without a send. */
	wb_select(1, B_LMON);
	wb_shared->inbound_state = WB_RUNNING;
	wb_shared->inbound_version = WB_LOCAL_SOURCE;
	wb_deliver(0, 1, request, request_length);
	UT_ASSERT(wb_shared->source_yielded_us != 0);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
	wb_shared->inbound_state = WB_EMPTY;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(wb_shared->source_yielded_us, 0);
	UT_ASSERT_EQ(pi_discards, 0);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT_EQ(wb_plan_builds, 0);
	UT_ASSERT_EQ(wb_input_releases, 1);
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 0);
	/* Drop this successful send before the master receives it. Redelivery
	 * of the original NOTIFY must replay the holder's original ACK. */
	{
		uint8 lost[CLUSTER_PI_WRITEBACK_MAX_BYTES];
		Size lost_length = wb_length;
		memcpy(lost, wb_wire, lost_length);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
		wb_deliver(0, 1, request, request_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_destination, 0);
		UT_ASSERT_EQ(wb_length, lost_length);
		UT_ASSERT(memcmp(wb_wire, lost, lost_length) == 0);
		UT_ASSERT_EQ(pi_discards, 1);
	}
	wb_deliver(1, 0, wb_wire, wb_length);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_page_data_pi_ack_import_v1(job, 0, data, &ack));
	UT_ASSERT(cluster_page_data_pi_ack_read_v1(ack, data, &node));
	UT_ASSERT_EQ(node, 1);
	cluster_page_data_pi_ack_free_v1(&ack);
	/* Duplicate requests can only repeat the qualified result, not rebuild
	 * another plan or dispose a replacement PI. */
	wb_deliver(0, 1, request, request_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT_EQ(wb_plan_builds, 0);
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(first_fill_slots_allow_both_original_writer_ACKs_to_retire_PI)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job;
	ClusterPiPhysicalAckV1 *acks[2] = { 0 };
	uint32 retired = 0;

	cluster_page_data_receipt_free_v1(&data);
	wb_storage_cut.pi_holders_bitmap = 3;
	UT_ASSERT(cluster_bufmgr_observe_pi_storage_v1(&target, &wb_storage_cut, wb_page_plan,
												   wb_sources, 3, &data));
	first_fill_destination(&target.identity, true);
	UT_ASSERT(cluster_bufmgr_ack_pi_at_data_v1(data, wb_page_plan, wb_sources, 3, NULL, &acks[0]));
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 3);
	job = wb_start(data);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	first_fill_destination(&target.identity, true);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 0);
	if (wb_destination == 0)
		wb_deliver(1, 0, wb_wire, wb_length);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_page_data_pi_ack_import_v1(job, 0, data, &acks[1]));
	UT_ASSERT(cluster_pcm_lock_pi_storage_complete_v1(data, wb_page_plan, wb_sources, 3,
													  (const ClusterPiPhysicalAckV1 *const *)acks,
													  2, &retired));
	UT_ASSERT_EQ(retired, 3);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	UT_ASSERT_EQ(pi_discards, 0);
	UT_ASSERT(resident[1]);
	UT_ASSERT_EQ(pg_atomic_read_u32(&descriptors[1].bufferdesc.state),
				 BM_TAG_VALID | BM_PERMANENT | BM_IO_IN_PROGRESS | 1);
	UT_ASSERT_EQ(cluster_pcm_own_flags_get(1), PCM_OWN_FLAG_GRANT_PENDING);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_token_get(1), 11);
	pg_atomic_fetch_and_u32(&descriptors[1].bufferdesc.state, ~BM_IO_IN_PROGRESS);
	cluster_page_data_pi_ack_free_v1(&acks[0]);
	cluster_page_data_pi_ack_free_v1(&acks[1]);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_codec_has_exact_bounded_authenticated_facts)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackMessageV1 m = { 0 }, decoded, bad;
	Size length;
	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = CLUSTER_PI_WRITEBACK_MAX;
	m.nonce = m.epoch = 1;
	m.peer = wb_sources[1];
	UT_ASSERT(cluster_page_data_pi_fact_v1(data, &m.facts[0]));
	for (uint32 i = 1; i < m.count; i++) {
		m.facts[i] = m.facts[0];
		m.facts[i].binding.identity.blockno += i;
		m.facts[i].storage_cut.resource.blockNum += i;
	}
	UT_ASSERT(
		!cluster_pi_writeback_encode_v1(&m, wb_wire, CLUSTER_PI_WRITEBACK_MAX_BYTES - 1, &length));
	UT_ASSERT_EQ(length, 0);
	UT_ASSERT(cluster_pi_writeback_encode_v1(&m, wb_wire, sizeof(wb_wire), &length));
	UT_ASSERT_EQ(length, CLUSTER_PI_WRITEBACK_MAX_BYTES);
	UT_ASSERT(cluster_pi_writeback_decode_v1(wb_wire, length, &decoded));
	UT_ASSERT(memcmp(&m, &decoded, sizeof(m)) == 0);
	UT_ASSERT(!cluster_pi_writeback_decode_v1(wb_wire, length - 1, &decoded));
	for (unsigned i = 0; i < 4; i++) {
		Size offset = i == 0 ? 168 : i == 1 ? 74 : i == 2 ? 176 + 360 + 56 : 176 + 360 + 228;
		wb_wire[offset] = 1;
		UT_ASSERT(!cluster_pi_writeback_decode_v1(wb_wire, length, &decoded));
		wb_wire[offset] = 0;
	}
	bad = m;
	bad.count++;
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&bad, wb_wire, sizeof(wb_wire), &length));
	bad = m;
	bad.facts[1] = bad.facts[0];
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&bad, wb_wire, sizeof(wb_wire), &length));
	bad = m;
	bad.peer.claim.identity.origin_owner_incarnation = 0;
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&bad, wb_wire, sizeof(wb_wire), &length));
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_queued_storage_cut_roundtrips_the_full_head_identity)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackMessageV1 m = { 0 }, decoded;
	ClusterPcmPiStorageCutV1 *cut = &m.facts[0].storage_cut;
	ResourceXMasterSnapshot *head = &cut->waiting;
	Size length;

	m.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
	m.count = 1;
	m.nonce = m.epoch = 1;
	m.peer = wb_sources[1];
	UT_ASSERT(cluster_page_data_pi_fact_v1(data, &m.facts[0]));
	head->assertion.resource = cut->resource;
	head->assertion.requester_node = 2;
	head->resource_formation = cut->resource_formation;
	head->master_session_incarnation = cut->master_session_incarnation;
	head->base_authority_generation = cut->authority_generation;
	head->assertion_sequence = UINT64_C(0x100000021);
	head->source_node = -1;
	head->phase = RESOURCE_X_MASTER_QUEUED;
	head->is_head = 1;
	UT_ASSERT(cluster_pi_writeback_encode_v1(&m, wb_wire, sizeof(wb_wire), &length));
	if (length != 0) {
		UT_ASSERT(cluster_pi_writeback_decode_v1(wb_wire, length, &decoded));
		UT_ASSERT(memcmp(cut, &decoded.facts[0].storage_cut, sizeof(*cut)) == 0);
	}
	head->source_node = 1;
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&m, wb_wire, sizeof(wb_wire), &length));
	head->source_node = -1;
	head->is_head = 0;
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&m, wb_wire, sizeof(wb_wire), &length));
	head->is_head = 1;
	head->final_authority_generation = 2;
	UT_ASSERT(!cluster_pi_writeback_encode_v1(&m, wb_wire, sizeof(wb_wire), &length));
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_rejects_foreign_sender_boot_and_changed_master_cut)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	ClusterWalWriterToken rejected;
	uint8 request[CLUSTER_PI_WRITEBACK_MAX_BYTES];
	uint32 length = wb_length;
	memcpy(request, wb_wire, length);
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(2, 1, request, length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
	wb_boots[1]++;
	wb_deliver(0, 1, request, length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
	wb_boots[1]--;
	wb_deliver(0, 1, request, length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	wb_deliver(2, 0, wb_wire, wb_length);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
	wb_deliver(1, 0, wb_wire, wb_length);
	wb_storage_cut.authority.transition_count++;
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(!cluster_pi_writeback_ack_read_v1(job, 0, data, &rejected));
	UT_ASSERT_EQ(pi_discards, 1); /* Physical success cannot clear a later cut. */
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_wait_keeps_one_scope_and_stop_cancels_actual_owner)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	const char *reason;
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	wb_resume_wait = true;
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_input_releases, 0);
	UT_ASSERT_EQ(pi_discards, 0);
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	wb_stop = true;
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_input_releases, 1);
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(pi_discards, 0);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_STALE_TOKEN);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_never_acknowledges_missing_ancestry_or_busy_physical_pi)
{
	for (unsigned fault_case = 0; fault_case < 3; fault_case++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job = wb_start(data);
		ClusterWalWriterToken rejected;
		physical_pi_from_source(&wb_sources[1], fault_case == 0 ? 81 : 6);
		if (fault_case == 1)
			pg_atomic_fetch_add_u32(&descriptors[1].bufferdesc.state, 1);
		if (fault_case == 2)
			wb_input_current = false;
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, 0);
		UT_ASSERT_EQ(wb_shared->inbound_state, fault_case == 2 ? WB_EMPTY : WB_REPLIED);
		if (fault_case != 2) {
			UT_ASSERT_EQ(wb_shared->reply.count, 0);
			wb_select(1, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(1, 0, wb_wire, wb_length);
		}
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), fault_case == 2
															? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
															: CLUSTER_CONTROL_ROOT_OK_PRIMARY);
		UT_ASSERT(!cluster_pi_writeback_ack_read_v1(job, 0, data, &rejected));
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_stale_master_cannot_pin_the_completed_reply)
{
	for (int version = 1; version <= 2; version++) {
		for (int change = 0; change < 4; change++) {
			const char *reason;
			ClusterPageDataReceiptV1 *data = wb_setup();
			ClusterPiWritebackJobV1 *job;

			if (version == 2)
				wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
			job = wb_start(data);
			physical_pi_from_source(&wb_sources[1], 6);
			wb_deliver(0, 1, wb_wire, wb_length);
			wb_select(1, B_BG_WRITER);
			UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			UT_ASSERT_EQ(pi_discards, 1);
			UT_ASSERT_EQ(wb_shared->inbound_version, version);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
			UT_ASSERT(wb_shared->reply_pending);

			wb_stop = true;
			cluster_pi_writeback_bgwriter_quiesced_v1();
			wb_select(1, B_LMON);
			if (change == 0)
				wb_epoch++;
			if (change == 1)
				wb_boots[0]++;
			if (change == 2)
				wb_boots[1]++;
			if (change == 3)
				ack_boot++;
			wb_membership_generation++; /* changing view proves no successor */
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT(wb_shared->reply_pending);
			wb_membership_generation++;
			wb_drain_wakes = 0;
			wb_now += WB_RETRY_US;
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT_EQ(wb_sends, 1);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
			wb_now += WB_RETRY_US;
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT_EQ(wb_drain_wakes, 1);
			UT_ASSERT(!wb_shared->reply_pending && !wb_shared->physical_started);
			UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason),
						 CLUSTER_NORMAL_STOP_READY);
			UT_ASSERT_EQ(pi_discards, 1);
			UT_ASSERT_EQ(wb_master_completions, 0);
			wb_select(0, B_CHECKPOINTER);
			cluster_pi_writeback_release_v1(&job);
			cluster_page_data_receipt_free_v1(&data);
			rf_page_online_plan_destroy_v1(&wb_page_plan);
			clean();
		}
	}
}

UT_TEST(temporary_route_change_preserves_the_original_reply)
{
	for (int version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;

		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		physical_pi_from_source(&wb_sources[1], 6);
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(1, B_LMON);
		wb_route = 2;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(wb_shared->reply_pending);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
		UT_ASSERT_EQ(wb_sends, 1);
		wb_route = 0;
		wb_now += WB_RETRY_US;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_sends, 2);
		UT_ASSERT_EQ(wb_destination, 0);
		if (wb_destination == 0) {
			wb_deliver(1, 0, wb_wire, wb_length);
			wb_select(0, B_CHECKPOINTER);
			UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
			UT_ASSERT_EQ(version == 1 ? job->accepted.count : job->accepted_v2.count, 1);
		}
		UT_ASSERT_EQ(pi_discards, 1);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_reply_is_retired_and_retries_only_transport_refusal)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	wb_select(1, B_LMON);
	wb_send_result = CLUSTER_IC_SEND_NOT_ADMITTED;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(wb_shared->reply_pending);
	wb_now += WB_RETRY_US;
	wb_send_result = CLUSTER_IC_SEND_WOULD_BLOCK;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(!wb_shared->reply_pending);
	UT_ASSERT_EQ(wb_sends, 3);
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_sends, 3);
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_partial_registry_scan_keeps_original_owner_active)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	unsigned elapsed_ms = 0;

	/* The original D07 tag lives in slot 530 of 2048. Start just beyond
	 * it, so reaching the same responsibility requires wrapping the bounded
	 * directory cursor. A partial empty slice is not an idle owner. */
	wb_scan_limit = 2048;
	wb_candidate_slot = 530;
	wb_scan_cursor = 640;
	wb_candidates = true;
	wb_storage_cut.pi_holders_bitmap = 1;
	physical_pi_from_source(&wb_sources[0], 5);
	for (unsigned slice = 0; wb_master_completions == 0 && slice < 16; slice++) {
		bool pending = cluster_pi_writeback_checkpointer_tick_v1();
		UT_ASSERT_EQ(wb_scan_calls, slice + 1);
		if (wb_master_completions == 0) {
			UT_ASSERT_EQ(wb_plan_builds, 0);
			UT_ASSERT_EQ(pi_discards, 0);
			UT_ASSERT(!wb_inputs_pinned[0]);
			/* CheckpointerMain's existing active and idle intervals. */
			elapsed_ms += pending ? 100 : 1000;
		}
	}
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT(elapsed_ms < 5000);
	UT_ASSERT_EQ(wb_sends, 0);
	/* Work in this round can create another PI behind the cursor. Its tail
	 * stays active once; the following complete empty round becomes idle. */
	while (wb_scan_cursor != 0)
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	for (unsigned slice = 0; slice < 16; slice++)
		UT_ASSERT_EQ(cluster_pi_writeback_checkpointer_tick_v1(), slice < 15);
	UT_ASSERT_EQ(wb_scan_cursor, 0);
	/* An unscanned cursor is not permission to bypass any stop/quorum gate. */
	wb_scan_cursor = 128;
	wb_scan_calls = 0;
	wb_stop = true;
	UT_ASSERT(!cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_scan_cursor, 128);
	wb_stop = false;
	wb_quorum = false;
	UT_ASSERT(!cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_scan_calls, 0);
	wb_quorum = true;
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_nonempty_round_hint_is_consumed_at_wrap)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	wb_scan_limit = 512;
	wb_candidate_slot = 0;
	wb_candidates = true;
	wb_storage_cut.pi_holders_bitmap = 1;
	physical_pi_from_source(&wb_sources[0], 5);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT(wb_batch == NULL);
	for (unsigned slice = 1; slice < 4; slice++)
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_scan_cursor, 0);
	UT_ASSERT_EQ(wb_scan_calls, 4);
	for (unsigned slice = 0; slice < 4; slice++)
		UT_ASSERT_EQ(cluster_pi_writeback_checkpointer_tick_v1(), slice < 3);
	UT_ASSERT_EQ(wb_scan_cursor, 0);
	UT_ASSERT_EQ(wb_scan_calls, 8);
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(wb_plan_builds, 0);
	UT_ASSERT_EQ(wb_sends, 0);
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_scan_hint_cannot_outlive_gate_or_owner)
{
	/* Each case first completes real local DATA/ACK work in the first
	 * half of a scan. No old hint may activate the empty tail after a
	 * rejected tick, no scan progress, or the original lifecycle exits. */
	for (unsigned fault = 0; fault < 13; fault++) {
		ClusterPageDataReceiptV1 *previous = wb_setup();
		wb_scan_limit = 256;
		wb_candidate_slot = 0;
		wb_candidates = true;
		wb_storage_cut.pi_holders_bitmap = 1;
		physical_pi_from_source(&wb_sources[0], 5);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, 1);
		UT_ASSERT_EQ(wb_scan_cursor, 128);
		UT_ASSERT(wb_batch == NULL);
		switch (fault) {
		case 0:
			wb_stop = true;
			break;
		case 1:
			wb_quorum = false;
			break;
		case 2:
			wb_reconfig = true;
			break;
		case 3:
			wb_scan_paused = true;
			break;
		case 4:
			selected = false;
			break;
		case 5:
			CritSectionCount = 1;
			break;
		case 6:
			CurrentResourceOwner = (void *)3;
			break;
		case 7:
			wb_epoch++;
			break;
		case 8:
			writer.timeline++;
			break;
		case 9:
			wb_resource_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
			break;
		case 10:
			cluster_pi_writeback_checkpointer_release_v1();
			break;
		case 11:
			wb_exit(0, (Datum)0);
			break;
		case 12:
			cluster_enabled = false;
			break;
		}
		UT_ASSERT(!cluster_pi_writeback_checkpointer_tick_v1());
		if (fault < 6 || fault == 12) {
			UT_ASSERT_EQ(wb_scan_cursor, 128);
			UT_ASSERT_EQ(wb_scan_calls, 1);
			wb_stop = wb_reconfig = wb_scan_paused = false;
			wb_quorum = selected = cluster_enabled = true;
			CritSectionCount = 0;
			UT_ASSERT(!cluster_pi_writeback_checkpointer_tick_v1());
		}
		UT_ASSERT_EQ(wb_scan_cursor, 0);
		UT_ASSERT_EQ(wb_scan_calls, 2);
		UT_ASSERT_EQ(wb_master_completions, 1);
		UT_ASSERT(!wb_inputs_pinned[0]);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&previous);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(readback_loads_missing_space_identity_and_rechecks_the_cut)
{
	ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
	ClusterWalInputsV1 *inputs = NULL;

	UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
											 target.identity.system_identifier, &inputs),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	resident[0] = false;
	managed_identity_reads = reads = syncs = 0;
	UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT_EQ(managed_identity_reads, 0);
	UT_ASSERT_EQ(cluster_wal_inputs_suspend_v1(inputs), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_bufmgr_pi_load_deferred_identity_v1());
	UT_ASSERT_EQ(cluster_wal_inputs_resume_v1(inputs), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT_EQ(managed_identity_reads, 1);
	UT_ASSERT(!receipt && reads == 0 && syncs == 0);
	storage_cut_current = false;
	UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	storage_cut_current = true;
	UT_ASSERT(cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT_EQ(reads, 2);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(managed_identity_reads, 1);
	cluster_wal_inputs_release_v1(&inputs);
	cluster_page_data_receipt_free_v1(&receipt);
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(readback_uses_the_held_input_scope_and_survives_a_wal_origin_restart)
{
	ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
	ClusterWalInputsV1 *inputs = NULL;
	ClusterPiDataFactV1 fact;
	PGAlignedBlock disk;

	/* A resident binding is not authority to issue a receipt outside the
	 * complete source scope. The original full-binding path needs its plan. */
	UT_ASSERT(cluster_page_data_pi_fact_v1(control, &fact));
	logical_pi.resource = wb_storage_cut.resource;
	logical_pi.binding_generation = 2;
	logical_pi.revision = 7;
	logical_pi.first = logical_pi.last = fact.binding;
	UT_ASSERT(!cluster_bufmgr_observe_pi_storage_v1(&target, &wb_storage_cut, NULL, wb_sources, 3,
													&receipt));
	cluster_page_data_receipt_free_v1(&receipt);
	UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, NULL, &receipt));

	/* The stale boot is a completed WAL thread. The live master independently
	 * verifies the same page on disk; its LSN-origin annotation stays intact. */
	UT_ASSERT_EQ(pread(fileno(file), disk.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT(PageSetLSNOrigin(disk.data, 2));
	PageSetChecksumInplace(disk.data, target.identity.blockno);
	UT_ASSERT_EQ(pwrite(fileno(file), disk.data, BLCKSZ, 0), BLCKSZ);
	wb_inputs[2].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	wb_inputs[2].current = false;
	wb_boots[2]++;
	UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
											 target.identity.system_identifier, &inputs),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT(cluster_page_data_pi_fact_v1(receipt, &fact));
	UT_ASSERT_EQ(fact.readback.origin_plus_one, 3);
	UT_ASSERT_EQ(fact.storage_cut.master_node, 0);
	UT_ASSERT_EQ(fact.binding.record_start, 0);
	UT_ASSERT_EQ(fact.binding.version.mutation_token, target.version.mutation_token);
	UT_ASSERT_EQ(wb_plan_builds, 0);

	cluster_wal_inputs_release_v1(&inputs);
	cluster_page_data_receipt_free_v1(&receipt);
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(readback_refuses_unfinished_recovery_and_changed_disk_or_master_cut)
{
	for (int fault_kind = 0; fault_kind < 8; fault_kind++) {
		ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
		ClusterPageDataTargetV1 requested = target;
		ClusterPcmPiStorageCutV1 cut = wb_storage_cut;
		ClusterWalInputsV1 *inputs = NULL;
		UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
												 target.identity.system_identifier, &inputs),
					 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
		reads = syncs = 0;
		switch (fault_kind) {
		case 0:
			storage_phase = GCS_BLOCK_RECOVERING;
			break;
		case 1:
			wb_inputs[2].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
			break;
		case 2:
			bad_checksum = true;
			break;
		case 3:
			bad_bytes = true;
			break;
		case 4:
			storage_cut_changed = true;
			break;
		case 5:
			requested.version.segment_incarnation[0] ^= 1;
			break;
		case 6:
			cut.master_node = 1;
			break;
		case 7:
			cut.master_session_incarnation++;
			break;
		}
		UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&requested, &cut, inputs, &receipt));
		UT_ASSERT(!receipt && pi_discards == 0 && wb_master_completions == 0);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 7);
		if (fault_kind < 2)
			UT_ASSERT_EQ(reads + syncs, 0);
		storage_phase = GCS_BLOCK_NORMAL;
		cluster_wal_inputs_release_v1(&inputs);
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(readback_cannot_retire_a_newer_pi_or_another_incarnation)
{
	for (int counterexample = 0; counterexample < 4; counterexample++) {
		ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
		ClusterPiPhysicalAckV1 *ack = NULL;
		ClusterWalInputsV1 *inputs = NULL;
		UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
												 target.identity.system_identifier, &inputs),
					 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
		UT_ASSERT(
			cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
		if (counterexample == 1)
			identity.incarnation[0] ^= 1;
		physical_pi_from_source(&wb_sources[0], counterexample == 0 ? 8 : 7);
		if (counterexample == 2)
			storage_cut_current = false;
		if (counterexample == 3)
			wb_boots[0]++;
		UT_ASSERT(!cluster_bufmgr_ack_pi_at_data_v1(receipt, NULL, wb_sources, 3, inputs, &ack));
		UT_ASSERT(!ack && resident[1] && pi_discards == 0 && logical_pi_retire_calls == 0);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 7);
		if (counterexample == 1)
			identity.incarnation[0] ^= 1;
		cluster_wal_inputs_release_v1(&inputs);
		cluster_page_data_receipt_free_v1(&receipt);
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(readback_rejects_mixed_shapes_in_both_wire_versions)
{
	ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
	ClusterWalInputsV1 *inputs = NULL;
	ClusterPiDataFactV1 full, readback, mutated, decoded;
	uint8 wire[CLUSTER_PI_WRITEBACK_FACT_BYTES] = { 0 };
	UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
											 target.identity.system_identifier, &inputs),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT(cluster_page_data_pi_fact_v1(control, &full));
	UT_ASSERT(cluster_page_data_pi_fact_v1(receipt, &readback));
	UT_ASSERT(cluster_pi_data_is_readback(&readback) && !cluster_pi_data_is_readback(&full));
	for (int field = 0; field < 8; field++) {
		mutated = readback;
		switch (field) {
		case 0:
			mutated.binding.source = full.binding.source;
			break;
		case 1:
			mutated.binding.record_start = 1;
			break;
		case 2:
			mutated.binding.record_crc = 1;
			break;
		case 3:
			mutated.binding.rmid = 1;
			break;
		case 4:
			mutated.binding.info = 1;
			break;
		case 5:
			mutated.binding.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
			break;
		case 6:
			mutated.write_cut.binding_generation = 1;
			break;
		case 7:
			mutated = full;
			mutated.binding.record_start = 0;
			break;
		}
		UT_ASSERT(!cluster_page_data_fact_shape(&mutated));
	}
	for (int v = 1; v <= 2; v++) {
		ClusterPiWritebackMessageV1 m = { 0 }, d = { 0 };
		ClusterPiWritebackMessageV2 m2 = { 0 }, d2 = { 0 };
		uint8 bytes[CLUSTER_PI_WRITEBACK_HEADER_BYTES + CLUSTER_PI_WRITEBACK_DATA_BYTES_V2];
		Size length;
		uint32 base = CLUSTER_PI_WRITEBACK_HEADER_BYTES + (v == 2 ? 8 : 0);
		m.verb = m2.verb = CLUSTER_PI_WRITEBACK_NOTIFY;
		m.count = m2.count = m.nonce = m2.nonce = m.epoch = m2.epoch = 1;
		m.peer = m2.peer = wb_sources[1];
		m.facts[0] = m2.facts[0].proof.data = readback;
		m2.facts[0].kind = CLUSTER_PI_WRITEBACK_DATA_V2;
		UT_ASSERT(v == 1 ? cluster_pi_writeback_encode_v1(&m, bytes, sizeof(bytes), &length)
						 : cluster_pi_writeback_encode_v2(&m2, bytes, sizeof(bytes), &length));
		UT_ASSERT_EQ(length, base + CLUSTER_PI_WRITEBACK_FACT_BYTES);
		UT_ASSERT(v == 1 ? cluster_pi_writeback_decode_v1(bytes, length, &d)
						 : cluster_pi_writeback_decode_v2(bytes, length, &d2));
		decoded = v == 1 ? d.facts[0] : d2.facts[0].proof.data;
		UT_ASSERT(memcmp(&decoded, &readback, sizeof(decoded)) == 0);
		bytes[base + 232] = 1; /* A readback cannot also assert an X cut. */
		UT_ASSERT(!(v == 1 ? cluster_pi_writeback_decode_v1(bytes, length, &d)
						   : cluster_pi_writeback_decode_v2(bytes, length, &d2)));
	}
	wb_data_fact_encode(wire, &readback);
	wire[40] = 1; /* A nonzero WAL claim must survive decoding and be rejected. */
	memset(&decoded, 0, sizeof(decoded));
	UT_ASSERT(wb_data_fact_decode(wire, &decoded) && !cluster_page_data_fact_shape(&decoded));
	mutated = readback;
	mutated.binding.record_end++;
	mutated.readback.origin_plus_one = 0;
	UT_ASSERT(cluster_page_data_fact_shape(&mutated));
	cluster_wal_inputs_release_v1(&inputs);
	cluster_page_data_receipt_free_v1(&receipt);
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(readback_without_mutation_binding_retires_three_physical_holders)
{
	ClusterPageDataReceiptV1 *control = wb_setup();
	ClusterPiDataFactV1 fact;
	ClusterWalSourceRef no_source = { 0 };
	BufferTag tag = wb_storage_cut.resource;

	wb_storage_cut.pi_holders_bitmap = 7;
	wb_candidates = true;
	physical_pi_from_source(&wb_sources[0], 5);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT(wb_batch && wb_batch->receipts[0]);
	if (!wb_batch || !wb_batch->receipts[0])
		goto done;
	UT_ASSERT(cluster_page_data_pi_fact_v1(wb_batch->receipts[0], &fact));
	UT_ASSERT_EQ(fact.binding.record_start, 0);
	UT_ASSERT(memcmp(&fact.binding.source, &no_source, sizeof(no_source)) == 0);
	UT_ASSERT_EQ(fact.binding.version.mutation_token, target.version.mutation_token);
	for (int node = 1; node <= 2; node++) {
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_destination, node);
		descriptors[1].bufferdesc.tag = tag;
		physical_pi_from_source(&wb_sources[node], node + 5);
		wb_deliver(0, node, wb_wire, wb_length);
		wb_select(node, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, node + 1);
		wb_select(node, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		wb_deliver(node, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	}
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	UT_ASSERT_EQ(wb_plan_builds, 0);
done:
	cluster_pi_writeback_checkpointer_release_v1();
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

#include "../../backend/cluster/cluster_wal_retained_cut_internal.h"
#include "test_cluster_writeback_retained_sources.inc"

/* Check the next checkpoint's eligible bounds while the original reply is
 * delayed. The checkpointer owns publication, not the master ACK. */
static void
check_notice_wal_bounds(bool released)
{
	RetainedCutWork *work = calloc(1, sizeof(*work));

	UT_ASSERT(work != NULL);
	if (!work)
		return;
	UT_ASSERT(cluster_page_wal_dirty_floor_v1(&wb_sources[1], &work->dirty));
	/* This buffer's first WAL record belongs to the original writer. Until
	 * release, a foreign first record pins the holder at its published lower. */
	UT_ASSERT_EQ(work->dirty.foreign, released ? 0 : 1);
	UT_ASSERT_EQ(work->dirty.dirty, released ? 0 : 1);
	UT_ASSERT(retained_sources(work, (ClusterWalInputsV1 *)&wb_inputs, &wb_sources[1]));
	UT_ASSERT_EQ(work->self, 1);
	UT_ASSERT_EQ(work->sources[1].bound, released ? 0x400 : 0x100);
	UT_ASSERT_EQ(work->sources[0].bound, 0x50);
	UT_ASSERT_EQ(work->sources[2].bound, 0x70);
	free(work);
}

UT_TEST(delayed_notice_releases_original_holder_and_new_cut_clears_absent_pi)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	ClusterPiWritebackMessageV1 reply;
	uint64 previous_nonce = 0;
	const XLogRecPtr lower[] = { 0x50, 0x100, 0x70 };

	for (unsigned i = 0; i < lengthof(lower); i++) {
		wb_inputs[i].checkpoint.checkpoint_lower_lsn = lower[i];
		wb_inputs[i].native_redo = 0x400;
	}
	wb_storage_cut.pi_holders_bitmap = 2;
	physical_pi_from_source(&wb_sources[1], 6);
	for (int round = 0; round < 2; round++) {
		wb_candidates = true;
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_destination, 1);
		if (round == 0) {
			wb_storage_cut.authority.transition_count++;
			check_notice_wal_bounds(false);
		}
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, 1);
		UT_ASSERT(!resident[1]);
		check_notice_wal_bounds(true);
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_destination, 0);
		UT_ASSERT(cluster_pi_writeback_decode_v1(wb_wire, wb_length, &reply));
		UT_ASSERT_EQ(reply.count, 1);
		UT_ASSERT(reply.nonce > previous_nonce);
		previous_nonce = reply.nonce;
		wb_deliver(1, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, round);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, round == 0 ? 2 : 0);
		{
			ClusterPiWritebackRejectionsV1 observed;

			UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
			UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_REMOTE_ACK], 1);
		}
		check_notice_wal_bounds(true);
	}
	cluster_pi_writeback_checkpointer_release_v1();
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(older_disk_waits_without_a_local_or_peer_rejection)
{
	for (int peer = 0; peer <= 1; peer++) {
		ClusterPageDataReceiptV1 *previous = wb_setup();
		ClusterPiWritebackRejectionsV1 counters;

		wb_storage_cut.pi_holders_bitmap = 1u << peer;
		wb_candidates = true;
		physical_pi_from_source(&wb_sources[peer], target.version.mutation_token + 1);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		if (peer) {
			wb_select(0, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(0, 1, wb_wire, wb_length);
			wb_select(1, B_BG_WRITER);
			UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			UT_ASSERT_EQ(wb_shared->reply.count, 0);
			wb_select(1, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(1, 0, wb_wire, wb_length);
			wb_select(0, B_CHECKPOINTER);
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT(cluster_pi_writeback_rejections_v1(&counters));
			UT_ASSERT_EQ(counters.attempts[CLUSTER_PI_WRITEBACK_REMOTE_ACK], 0);
			wb_select(1, B_BG_WRITER);
		}
		UT_ASSERT(cluster_pi_writeback_rejections_v1(&counters));
		UT_ASSERT_EQ(counters.attempts[peer ? CLUSTER_PI_WRITEBACK_PEER_PHYSICAL
											: CLUSTER_PI_WRITEBACK_LOCAL_ACK],
					 0);
		UT_ASSERT_EQ(pi_discards, 0);
		UT_ASSERT(resident[1]);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 1u << peer);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&previous);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(checkpointer_batch_reaches_actual_local_and_remote_physical_owners)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	wb_storage_cut.pi_holders_bitmap = 3;
	wb_candidates = true;
	physical_pi_from_source(&wb_sources[0], 5);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT_EQ(wb_plan_builds, 0);
	UT_ASSERT_EQ(wb_master_completions, 0);
	UT_ASSERT_EQ(wb_input_releases, 0);
	UT_ASSERT(wb_absorbs > 0);
	wb_select(0, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 1);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT(!wb_inputs_pinned[0]);
	{
		unsigned before = wb_resumes;
		for (int i = 0; i < 100; i++) {
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT(!wb_inputs_pinned[0]);
		}
		UT_ASSERT_EQ(wb_resumes, before);
		UT_ASSERT_EQ(wb_plan_builds, 0);
	}
	/* Switch the physical fixture from A's discarded descriptor to B's
	 * independently resident PI; A's real invalidation cleared its tag. */
	InitBufferTag(&descriptors[1].bufferdesc.tag, &target.identity.locator, target.identity.forknum,
				  target.identity.blockno);
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(pi_discards, 2);
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	wb_deliver(1, 0, wb_wire, wb_length);
	wb_select(0, B_CHECKPOINTER);
	wb_resume_wait = true;
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_master_completions, 0);
	UT_ASSERT(!wb_inputs_pinned[0]);
	wb_resume_wait = false;
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_plan_builds, 0);
	UT_ASSERT_EQ(wb_input_releases, 2);
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	UT_ASSERT(!cluster_pi_writeback_checkpointer_tick_v1());
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_releases_pending_batch_before_native_checkpoint)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	wb_storage_cut.pi_holders_bitmap = 3;
	wb_candidates = true;
	physical_pi_from_source(&wb_sources[0], 5);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_input_releases, 0);
	cluster_pi_writeback_checkpointer_release_v1();
	UT_ASSERT_EQ(wb_input_releases, 1);
	UT_ASSERT_EQ(wb_master_completions, 0);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 3);
	UT_ASSERT_EQ(wb_shared->outbound_pid, 0);
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_discharges_recovered_writer_without_remote_physical_ack)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	wb_storage_cut.pi_holders_bitmap = 3;
	wb_candidates = true;
	wb_inputs[1].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	wb_recovered_sources = 2;
	wb_recovered_boot = 9;
	physical_pi_from_source(&wb_sources[0], 5);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	UT_ASSERT_EQ(pi_discards, 1); /* Only the live local PI needs disposal. */
	UT_ASSERT_EQ(wb_sends, 0);
	UT_ASSERT_EQ(wb_input_releases, 1);
	wb_recovered_sources = 0;
	cluster_pi_writeback_checkpointer_release_v1();
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_recovery_refusal_is_visible_and_keeps_all_master_bits)
{
	ClusterPageDataReceiptV1 *previous = wb_setup();
	ClusterPiWritebackRejectionsV1 counts;
	wb_storage_cut.pi_holders_bitmap = 3;
	wb_candidates = true;
	wb_inputs[1].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
	wb_recovered_sources = 2;
	wb_boots[1]++; /* A completed older boot cannot discharge this executor. */
	for (unsigned i = 0; i < 2; i++) {
		wb_candidates = true; /* The fixture registry supplies one scan at a time. */
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, 0);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 3);
		UT_ASSERT(!wb_inputs_pinned[0]);
	}
	UT_ASSERT(cluster_pi_writeback_rejections_v1(&counts));
	UT_ASSERT_EQ(counts.attempts[CLUSTER_PI_WRITEBACK_RECOVERY_PROOF], 2);
	UT_ASSERT_EQ(wb_log_calls[0], 1);
	UT_ASSERT_EQ(wb_sends, 0);
	wb_recovered_sources = 0;
	cluster_page_data_receipt_free_v1(&previous);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_mixes_recovery_and_remote_ack_only_in_original_scope)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterPageDataReceiptV1 *previous = wb_setup();
		wb_storage_cut.pi_holders_bitmap = 7;
		wb_candidates = true;
		wb_inputs[1].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
		wb_recovered_sources = 2;
		physical_pi_from_source(&wb_sources[0], 5);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, 0);
		UT_ASSERT(!wb_inputs_pinned[0]);
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_destination, 2);
		InitBufferTag(&descriptors[1].bufferdesc.tag, &target.identity.locator,
					  target.identity.forknum, target.identity.blockno);
		physical_pi_from_source(&wb_sources[2], 7);
		wb_deliver(0, 2, wb_wire, wb_length);
		wb_select(2, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(2, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		wb_deliver(2, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		if (fault == 1)
			wb_membership_generation += 2;
		if (fault == 2)
			wb_input_current = false;
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, fault == 0 ? 1 : 0);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, fault == 0 ? 0 : 7);
		UT_ASSERT(!wb_inputs_pinned[0]);
		UT_ASSERT_EQ(pi_discards, 2); /* Recovered B never supplied a physical ACK. */
		wb_recovered_sources = 0;
		cluster_page_data_receipt_free_v1(&previous);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(remote_batch_preserves_other_page_when_one_pi_retries)
{
	for (unsigned count = 1; count <= 2; count++) {
		ClusterPageDataReceiptV1 *data[2];
		ClusterPiWritebackJobV1 *job = NULL;
		ClusterPiPhysicalAckV1 *ack = NULL;
		data[0] = wb_setup();
		data[1] = wb_second_page();
		UT_ASSERT_EQ(cluster_pi_writeback_begin_v1((const ClusterPageDataReceiptV1 **)data, count,
												   &wb_sources[1], &job),
					 0);
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		physical_pi_from_source(&wb_sources[1], 6);
		pg_atomic_fetch_add_u32(&descriptors[1].bufferdesc.state, 1);
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
		UT_ASSERT_EQ(wb_shared->reply.count, count - 1);
		{
			ClusterPiWritebackRejectionsV1 observed;
			UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
			UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_PEER_PHYSICAL], 1);
			UT_ASSERT_EQ(observed.log_events, 1);
			UT_ASSERT_EQ(wb_log_calls[1], 1);
			UT_ASSERT(BufferTagsEqual(&observed.last_resource, &wb_storage_cut.resource));
		}
		UT_ASSERT_EQ(pi_discards, 0);
		UT_ASSERT_EQ(wb_plan_builds, 0);
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		if (count == 2) {
			uint8 valid[CLUSTER_PI_WRITEBACK_MAX_BYTES];
			Size valid_length = wb_length, wrong_length;
			ClusterPiWritebackMessageV1 reply, wrong;
			memcpy(valid, wb_wire, valid_length);
			UT_ASSERT(cluster_pi_writeback_decode_v1(valid, valid_length, &reply));
			for (unsigned fault = 0; fault < 3; fault++) {
				wrong = reply;
				if (fault == 0)
					wrong.nonce++;
				else if (fault == 1)
					wrong.facts[0].binding.record_crc++;
				else {
					wrong.count = 2;
					wrong.facts[1] = job->requested.facts[0];
				}
				UT_ASSERT(cluster_pi_writeback_encode_v1(&wrong, wb_wire, sizeof(wb_wire),
														 &wrong_length));
				wb_deliver(1, 0, wb_wire, wrong_length);
				wb_select(0, B_CHECKPOINTER);
				UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), CLUSTER_CONTROL_ROOT_RECONFIG_WAIT);
			}
			memcpy(wb_wire, valid, valid_length);
			wb_length = valid_length;
		}
		wb_deliver(1, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		/* A concurrent hot MAIN cut must not erase the VM's exact reply. */
		wb_storage_cut.authority.transition_count++;
		UT_ASSERT_EQ(cluster_pi_writeback_poll_v1(job), 0);
		UT_ASSERT(!cluster_page_data_pi_ack_import_v1(job, 0, data[0], &ack));
		if (count == 2) {
			UT_ASSERT(cluster_page_data_pi_ack_import_v1(job, 1, data[1], &ack));
			cluster_page_data_pi_ack_free_v1(&ack);
		}
		cluster_pi_writeback_release_v1(&job);
		pg_atomic_fetch_sub_u32(&descriptors[1].bufferdesc.state, 1);
		cluster_page_data_receipt_free_v1(&data[0]);
		cluster_page_data_receipt_free_v1(&data[1]);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(checkpointer_batch_skips_local_retry_and_retires_other_page)
{
	for (unsigned remote = 0; remote < 2; remote++) {
		ClusterPageDataReceiptV1 *data = wb_setup(), *vm = wb_second_page();
		wb_storage_cut.pi_holders_bitmap = wb_vm_cut.pi_holders_bitmap = 3;
		wb_candidates = true;
		physical_pi_from_source(&wb_sources[0], 5);
		if (!remote)
			pg_atomic_fetch_add_u32(&descriptors[1].bufferdesc.state, 1);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT(wb_batch != NULL);
		UT_ASSERT(!wb_inputs_pinned[0]);
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		if (!remote)
			pg_atomic_fetch_sub_u32(&descriptors[1].bufferdesc.state, 1);
		/* Switch from A's actual discarded descriptor to B's resident PI. */
		InitBufferTag(&descriptors[1].bufferdesc.tag, &target.identity.locator,
					  target.identity.forknum, target.identity.blockno);
		physical_pi_from_source(&wb_sources[1], 6);
		if (remote)
			pg_atomic_fetch_add_u32(&descriptors[1].bufferdesc.state, 1);
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		wb_deliver(1, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, 1);
		UT_ASSERT_EQ(wb_vm_cut.pi_holders_bitmap, 0);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 3);
		UT_ASSERT(!wb_inputs_pinned[0]);
		{
			ClusterPiWritebackRejectionsV1 observed;
			UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
			UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_REMOTE_ACK], 0);
			if (remote) {
				wb_select(1, B_BG_WRITER);
				UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
				UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_PEER_PHYSICAL], 1);
				wb_select(0, B_CHECKPOINTER);
			} else
				UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_LOCAL_ACK], 1);
			UT_ASSERT_EQ(observed.log_events, 1);
			UT_ASSERT_EQ(wb_log_calls[remote ? 1 : 0], 1);
			UT_ASSERT(BufferTagsEqual(&observed.last_resource, &wb_storage_cut.resource));
		}
		if (remote)
			pg_atomic_fetch_sub_u32(&descriptors[1].bufferdesc.state, 1);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&data);
		cluster_page_data_receipt_free_v1(&vm);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_rejections_survive_batches_and_throttle_per_boot_epoch)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackRejectionsV1 observed;
	BufferTag other = wb_storage_cut.resource;
	other.blockNum++;
	/* Actual per-page callers are covered above. Here two background roles
	 * share diagnostic state across jobs; neither nonce nor tag resets LOG. */
	wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &wb_storage_cut.resource, 0, 1, 9);
	wb_select(0, B_BG_WRITER);
	wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &other, 0, 1, 9);
	UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
	UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_LOCAL_ACK], 2);
	UT_ASSERT_EQ(observed.log_events, 1);
	UT_ASSERT(BufferTagsEqual(&observed.last_resource, &other));
	wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &other, 0, 2, 9);
	wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &other, 0, 2, 10);
	wb_rejected(CLUSTER_PI_WRITEBACK_REMOTE_ACK, &other, 1, 2, 10);
	UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
	UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_LOCAL_ACK], 4);
	UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_REMOTE_ACK], 1);
	UT_ASSERT_EQ(observed.log_events, 4);
	UT_ASSERT_EQ(wb_log_calls[0], 4);
	UT_ASSERT_EQ(observed.last_peer, 1);
	UT_ASSERT_EQ(observed.last_reason, CLUSTER_PI_WRITEBACK_REMOTE_ACK);
	/* Diagnostic overflow must not silently look like a fresh zero count. */
	wb_shared->rejections.attempts[CLUSTER_PI_WRITEBACK_LOCAL_ACK] = UINT64_MAX;
	wb_rejected(CLUSTER_PI_WRITEBACK_LOCAL_ACK, &other, 0, 2, 10);
	UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
	UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_LOCAL_ACK], UINT64_MAX);
	UT_ASSERT_EQ(observed.log_events, 4);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(space_readback_failure_keeps_directory_debt_without_building_a_plan)
{
	for (BlockNumber block = 0; block <= 1; block++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackRejectionsV1 observed;
		uint32 holders = wb_storage_cut.pi_holders_bitmap;

		data_slot = block;
		wb_storage_cut.resource.forkNum = SPACE_FORKNUM;
		wb_storage_cut.resource.blockNum = block;
		rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		for (unsigned attempt = 0; attempt < 2; attempt++) {
			wb_candidates = true;
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, holders);
			UT_ASSERT_EQ(wb_master_completions + pi_discards + wb_sends, 0);
			UT_ASSERT(!wb_inputs_pinned[0]);
		}
		UT_ASSERT_EQ(wb_plan_builds, 0);
		UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
		UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_DATA_PROOF], 2);
		UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_CONTRIBUTION_PLAN], 0);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

static void
wb_seed_space_disk(int block)
{
	ClusterSpaceReservation reservation = { 0 };
	PGAlignedBlock disk;

	reservation.identity = identity;
	reservation.next_block = 17;
	UT_ASSERT(block == 0
				  ? cluster_space_identity_page_encode(&identity, 80, disk.data, BLCKSZ)
				  : cluster_space_reservation_page_encode(&reservation, 80, disk.data, BLCKSZ));
	PageSetLSNPreserveOrigin(disk.data, 0x200);
	UT_ASSERT(PageSetLSNOrigin(disk.data, 0));
	PageSetChecksumInplace(disk.data, block);
	UT_ASSERT_EQ(pwrite(fileno(file), disk.data, BLCKSZ, 0), BLCKSZ);
	data_slot = block;
	wb_storage_cut.resource.forkNum = SPACE_FORKNUM;
	wb_storage_cut.resource.blockNum = block;
	resident[block] = false;
	wb_storage_cut.master_node = 0;
	wb_storage_cut.master_session_incarnation = wb_boots[0];
	wb_storage_cut.pi_holders_bitmap = 2;
}

/* The requester process has sent S and cannot install the grant yet.
 * Run the real writeback notification on the holder while its managed read
 * is on the stack. Let the transport deliver S only after the master
 * consumes this exact holder's retirement ACK. */
static unsigned identity_notice_version, identity_grants;
static bool
wb_retire_before_s_grant(void)
{
	bool retired;

	UT_ASSERT(!directory_io_entered && !wb_notice && !wb_inputs_pinned[1]);
	data_slot = 0;
	storage_read = true;
	wb_select(0, B_CHECKPOINTER);
	wb_candidates = true;
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	wb_select(0, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 1);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT_EQ(wb_shared->inbound_version, identity_notice_version);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT(cluster_pcm_identity_wait_service != NULL);
	if (cluster_pcm_identity_wait_service != NULL)
		UT_ASSERT(cluster_pcm_identity_wait_service(&wb_storage_cut.resource, false));
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_destination, 0);
	wb_deliver(1, 0, wb_wire, wb_length);
	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	retired = wb_master_completions == 1 && wb_storage_cut.pi_holders_bitmap == 0;
	UT_ASSERT(retired);
	wb_select(1, B_BG_WRITER);
	data_slot = 1;
	storage_read = false;
	if (retired)
		identity_grants++;
	return retired;
}

UT_TEST(space_identity_grant_after_retirement_allows_a_fresh_reservation_receipt)
{
	for (int version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *control = wb_setup(), *written = NULL;
		ClusterPageDataTargetV1 persisted;
		ClusterWalSourceRef sources[2];
		ClusterPageWalBindingV1 ancestor;
		ClusterPcmPiWriteCutV1 cut;

		cluster_page_data_receipt_free_v1(&control);
		clean();
		space_receipt_setup(1, sources, &ancestor);
		wb_sources[1] = sources[1];
		wb_inputs[1].source = sources[1];
		wb_select(1, B_BG_WRITER);
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		wb_seed_space_disk(0);
		UT_ASSERT_EQ(pread(fileno(file), space_identity_disk.data, BLCKSZ, 0), BLCKSZ);
		data_slot = 1;
		cut = data_pi_cut();
		cut.master_node = 0;
		cut.holder.master_session_incarnation = wb_boots[0];
		UT_ASSERT(!cluster_bufmgr_write_tag_data_at_cut_v1(&identity.key, &cut, &written));
		UT_ASSERT(written == NULL && cluster_bufmgr_pi_identity_read_pending_v1());
		identity_notice_version = version;
		identity_grants = 0;
		managed_identity_grant = wb_retire_before_s_grant;
		cluster_pi_writeback_service_identity_v1();
		managed_identity_grant = NULL;
		UT_ASSERT_EQ(identity_grants, 1);
		UT_ASSERT(resident[0] && descriptors[0].bufferdesc.pcm_state == PCM_STATE_S);
		UT_ASSERT(cluster_bufmgr_write_tag_data_at_cut_v1(&identity.key, &cut, &written));
		UT_ASSERT(cluster_page_data_receipt_read_v1(written, &persisted));
		UT_ASSERT(written != NULL && persisted.identity.forknum == SPACE_FORKNUM
				  && persisted.identity.blockno == 1 && persisted.version.mutation_token == 80);
		/* The same WAL record can cover a second physical write. */
		{
			ClusterPageDataTargetV1 repeated = { 0 };
			ClusterPageWalBindingV1 first = { 0 }, second = { 0 };
			ClusterPcmPiWriteCutV1 proven;
			ClusterSpaceIdentity replaced = identity;
			unsigned previous_writes = writes;

			UT_ASSERT(cluster_page_data_pi_export_v1(written, &first, &proven));
			UT_ASSERT((first.flags & CLUSTER_PAGE_WAL_NATIVE_FLUSHED) && wal_flushes > 0);
			cluster_page_data_receipt_free_v1(&written);
			pg_atomic_fetch_or_u32(&descriptors[1].bufferdesc.state, BM_DIRTY);
			UT_ASSERT(cluster_bufmgr_write_tag_data_at_cut_v1(&identity.key, &cut, &written));
			UT_ASSERT(cluster_page_data_receipt_read_v1(written, &repeated));
			UT_ASSERT(repeated.version.mutation_token == persisted.version.mutation_token);
			UT_ASSERT(memcmp(repeated.version.segment_incarnation,
							 persisted.version.segment_incarnation,
							 sizeof(repeated.version.segment_incarnation))
					  == 0);
			UT_ASSERT_EQ(writes, previous_writes + 1);
			UT_ASSERT(cluster_page_data_pi_export_v1(written, &second, &proven));
			UT_ASSERT((second.flags & CLUSTER_PAGE_WAL_NATIVE_FLUSHED)
					  && cluster_page_wal_same_mutation_v1(&first, &second));
			cluster_page_data_receipt_free_v1(&written);
			/* An identity-page incarnation change alone invalidates this cut. */
			replaced.incarnation[0]++;
			UT_ASSERT(cluster_space_identity_page_encode(&replaced, 50, pages[0].data, BLCKSZ));
			pg_atomic_fetch_or_u32(&descriptors[1].bufferdesc.state, BM_DIRTY);
			UT_ASSERT(!cluster_bufmgr_write_tag_data_at_cut_v1(&identity.key, &cut, &written));
			UT_ASSERT(written == NULL);
			UT_ASSERT_EQ(writes, previous_writes + 1);
			UT_ASSERT(pg_atomic_read_u32(&descriptors[1].bufferdesc.state) & BM_DIRTY);
		}
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_checkpointer_release_v1();
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(space_identity_precedes_its_reservation_in_the_candidate_batch)
{
	for (int related = 0; related < 2; related++) {
		ClusterPageDataReceiptV1 *control = wb_setup();
		ClusterWalSourceRef local;
		bool pending = false;

		wb_seed_space_disk(1);
		wb_vm_cut = wb_storage_cut;
		wb_vm_cut.resource.blockNum = 0;
		if (!related)
			wb_vm_cut.resource.relNumber++;
		wb_multiple = wb_candidates = true;
		UT_ASSERT(cluster_wal_thread_current_v2_ref(&local));
		UT_ASSERT(wb_batch_data_start(&local, &pending));
		if (wb_batch != NULL && wb_batch->count == 2) {
			UT_ASSERT_EQ(wb_batch->tags[0].blockNum, related ? 0 : 1);
			UT_ASSERT_EQ(wb_batch->tags[1].blockNum, related ? 1 : 0);
			for (uint32 i = 0; i < 2; i++)
				UT_ASSERT(BufferTagsEqual(&wb_batch->tags[i], &wb_batch->storage_cuts[i].resource));
		} else
			UT_ASSERT(false);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

/* Delay only remote DATA transport. The second item uses real SPACE bytes,
 * writeback notices, holder ACK, and master completion. */
UT_TEST(remote_data_wait_allows_an_independent_storage_retirement)
{
	for (int same = 0; same < 2; same++) {
		ClusterPageDataReceiptV1 *control = wb_setup();
		ClusterPiDataFactV1 fact;
		ClusterWalSourceRef local;

		wb_seed_space_disk(0);
		UT_ASSERT(cluster_wal_thread_current_v2_ref(&local));
		wb_batch_allocate(&local);
		wb_batch->count = 2;
		wb_batch->tags[0] = wb_batch->tags[1] = wb_storage_cut.resource;
		wb_batch->tags[0].blockNum = same ? 0 : 1;
		wb_batch->write_cuts[0].binding_generation = 51;
		wb_batch->write_cuts[0].holder.assertion.resource = wb_batch->tags[0];
		wb_batch->write_cuts[0].holder.assertion.requester_node = 1;
		wb_batch->storage_cuts[1] = wb_storage_cut;
		wb_batch->data_job = (ClusterPiDataV1 *)&waiting_data_polls;
		waiting_data_polls = 0;
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(waiting_data_polls, 1);
		UT_ASSERT(wb_batch != NULL);
		if (wb_batch) {
			UT_ASSERT_EQ(wb_batch->receipts[1] != NULL, !same);
			UT_ASSERT(wb_batch->data_job == (ClusterPiDataV1 *)&waiting_data_polls);
		}
		if (!same && wb_batch && wb_batch->receipts[1]) {
			UT_ASSERT(cluster_page_data_pi_fact_v1(wb_batch->receipts[1], &fact));
			UT_ASSERT(cluster_pi_data_is_readback(&fact));
			UT_ASSERT_EQ(fact.binding.identity.blockno, 0);
			wb_select(0, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(0, 1, wb_wire, wb_length);
			wb_select(1, B_BG_WRITER);
			UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			wb_select(1, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(1, 0, wb_wire, wb_length);
			wb_select(0, B_CHECKPOINTER);
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT(wb_batch && wb_batch->data_job == (ClusterPiDataV1 *)&waiting_data_polls);
			UT_ASSERT_EQ(wb_master_completions, 1);
			UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
		}
		if (same) {
			UT_ASSERT_EQ(wb_master_completions, 0);
			UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 2);
		}
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(parked_reservation_follows_its_remote_identity_completion)
{
	for (int stale = 0; stale <= 1; stale++) {
		ClusterPageDataReceiptV1 *control = wb_setup();
		ClusterWalSourceRef local;

		wb_seed_space_disk(0);
		UT_ASSERT(cluster_wal_thread_current_v2_ref(&local));
		wb_batch_allocate(&local);
		wb_batch->count = 2;
		for (int i = 0; i < 2; i++) {
			wb_batch->tags[i] = wb_storage_cut.resource;
			wb_batch->tags[i].blockNum = 1 - i;
			wb_batch->write_cuts[i].binding_generation = 51;
			wb_batch->write_cuts[i].holder.assertion.resource = wb_batch->tags[i];
			wb_batch->write_cuts[i].holder.assertion.requester_node = 1;
		}
		wb_batch->data_job = (ClusterPiDataV1 *)&waiting_data_polls;
		identity_data_expected = true;
		identity_data_starts = reservation_resumes = waiting_data_polls = 0;
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(identity_data_starts, 1);
		UT_ASSERT_EQ(reservation_resumes, 0);
		UT_ASSERT(wb_batch && wb_batch->suspended_job && wb_batch->receipts[1]);
		wb_select(0, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		wb_deliver(1, 0, wb_wire, wb_length);
		wb_select(0, B_CHECKPOINTER);
		if (stale)
			wb_storage_cut.binding_generation++;
		ResetLatch(MyLatch);
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT_EQ(wb_master_completions, !stale);
		UT_ASSERT_EQ(wb_batch != NULL, !stale);
		if (wb_batch != NULL) {
			UT_ASSERT(MyLatch->is_set);
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT(wb_batch && !wb_batch->suspended_job && wb_batch->data_index == 0);
		}
		UT_ASSERT_EQ(reservation_resumes, !stale);
		identity_data_expected = false;
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(space_disk_readback_clears_absent_remote_pi_without_building_a_plan)
{
	for (int block = 0; block <= 1; block++) {
		ClusterPageDataReceiptV1 *control = wb_setup();
		ClusterPiDataFactV1 fact;
		wb_seed_space_disk(block);
		wb_select(0, B_CHECKPOINTER);
		wb_candidates = true;
		rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
		UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		UT_ASSERT(wb_batch && wb_batch->receipts[0]);
		if (wb_batch && wb_batch->receipts[0]) {
			UT_ASSERT(cluster_page_data_pi_fact_v1(wb_batch->receipts[0], &fact));
			UT_ASSERT(cluster_pi_data_is_readback(&fact));
			UT_ASSERT_EQ(fact.binding.identity.blockno, block);
			wb_select(0, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT_EQ(wb_destination, 1);
			wb_deliver(0, 1, wb_wire, wb_length);
			wb_select(1, B_BG_WRITER);
			UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			UT_ASSERT_EQ(pi_discards, 0);
			wb_select(1, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			wb_deliver(1, 0, wb_wire, wb_length);
			wb_select(0, B_CHECKPOINTER);
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
		}
		UT_ASSERT_EQ(wb_master_completions, 1);
		UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
		UT_ASSERT_EQ(wb_plan_builds, 0);
		cluster_pi_writeback_checkpointer_release_v1();
		cluster_page_data_receipt_free_v1(&control);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(space_tombstone_requires_the_committed_end_before_clearing_a_holder)
{
	ClusterPageDataReceiptV1 *control = wb_setup();
	ClusterPiWritebackRejectionsV1 observed;

	identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	wb_seed_space_disk(0);
	rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE;
	wb_candidates = true;
	UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
	UT_ASSERT_EQ(wb_plan_builds, 1);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 2);
	UT_ASSERT_EQ(wb_master_completions + pi_discards + wb_sends, 0);
	UT_ASSERT(cluster_pi_writeback_rejections_v1(&observed));
	UT_ASSERT_EQ(observed.attempts[CLUSTER_PI_WRITEBACK_CONTRIBUTION_PLAN], 1);
	UT_ASSERT_EQ(observed.last_plan_detail, RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE);
	cluster_pi_writeback_checkpointer_release_v1();
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_initial_allocation_error_cannot_orphan_running_owner)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	volatile bool caught = false;
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	wb_allocation_error = true;
	PG_TRY();
	{
		(void)cluster_pi_writeback_bgwriter_tick_v1();
	}
	PG_CATCH();
	{
		caught = true;
		/* Original bgwriter ERROR recovery releases this ResourceOwner and
		 * resumes the same process, without invoking before_shmem_exit. */
		wb_release_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(wb_notice == NULL);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

static ClusterPageDataReceiptV1 *
rebuild_setup(void)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	wb_side_kind = RF_SIDE_ONLINE_OPERATION_INVALID;
	wb_space_valid = false;
	wb_side_mapped = false;
	wb_space_count = 1;
	memset(&wb_space_contribution, 0, sizeof(wb_space_contribution));
	wb_select(0, B_BG_WRITER);
	memset(&rebuild_cut, 0, sizeof(rebuild_cut));
	rebuild_cut.epoch = 1;
	rebuild_cut.self_boot = 9;
	rebuild_cut.affected[0] = 2;
	rebuild_needed = rebuild_apply_ok = true;
	rebuild_drift = rebuild_root_drift = false;
	rebuild_holders = rebuild_applies = rebuild_completions = 0;
	rebuild_side_blocked = rebuild_logs = 0;
	rebuild_apply_blocked = 0;
	rebuild_plan_blocked = 0;
	rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_OK;
	wb_recovered_sources = wb_census_decodes = 0;
	wb_recovered_boot = 9;
	rebuild_expected_main_holders = 7;
	rebuild_fail_after = UINT32_MAX;
	pi_rebuild_logged = false;
	return data;
}

UT_TEST(retained_rebuild_never_completes_with_unmapped_side_contributions)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	for (unsigned kind = RF_SIDE_ONLINE_OPERATION_XACT; kind <= RF_SIDE_ONLINE_OPERATION_SPACE;
		 kind++) {
		unsigned builds = wb_plan_builds;
		wb_side_kind = kind;
		UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
		for (int i = 0; i < 4; i++)
			UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
		UT_ASSERT_EQ(wb_plan_builds, builds + 1);
		UT_ASSERT_EQ(rebuild_side_blocked, 1);
		UT_ASSERT_EQ(rebuild_logs, 1);
		UT_ASSERT_EQ(rebuild_completions, 0);
		UT_ASSERT_EQ(rebuild_applies, 0);
		UT_ASSERT(!wb_inputs_pinned[0]);
		pi_rebuild_release();
	}
	wb_side_kind = RF_SIDE_ONLINE_OPERATION_NATIVE_CONTROL;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_completions, 1);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_census_does_not_materialize_history_and_checks_tail_first)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	wb_census_builds = 0;
	wb_census_tail_bad = true;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_WAIT);
	UT_ASSERT_EQ(wb_census_builds, 1);
	UT_ASSERT_EQ(rebuild_applies, 0);
	UT_ASSERT_EQ(rebuild_completions, 0);
	UT_ASSERT(!wb_inputs_pinned[0]);
	pi_rebuild_release();
	wb_census_tail_bad = false;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_IDLE);
	UT_ASSERT_EQ(wb_census_builds, 2);
	UT_ASSERT_EQ(rebuild_completions, 1);
	UT_ASSERT_EQ(rebuild_holders, 7);
	UT_ASSERT(sizeof(PiRebuildJob) < 16384);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_rebuild_restores_all_original_writers_before_complete)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_holders, 7); /* A -> B -> C, including nonterminal writers. */
	UT_ASSERT_EQ(rebuild_applies, 2);
	UT_ASSERT_EQ(rebuild_completions, 1);
	UT_ASSERT_EQ(wb_input_releases, 1);
	UT_ASSERT(!wb_inputs_pinned[0]);
	UT_ASSERT(pi_rebuild_job == NULL);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

/* D (F-D-27): an exact RECOVERY_COMPLETE prefix is ROOT-chain qualification
 * only.  The rebuild restores the recovered writer's holder bit like any
 * other writer's, still decoding its prefix in full; only the checkpointer's
 * recovered acknowledgement (actual DATA, DEAD membership of that exact
 * boot, the complete master cut) then discharges it.  A boot that does not
 * match keeps every master bit. */
UT_TEST(retained_rebuild_keeps_a_recovered_writer_until_discharged)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterPageDataReceiptV1 *data = rebuild_setup();
		wb_recovered_sources = 2;
		wb_census_tail_bad = fault == 2;
		UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(),
					 fault == 2 ? CLUSTER_PI_REBUILD_WAIT : CLUSTER_PI_REBUILD_IDLE);
		UT_ASSERT_EQ(rebuild_holders, fault == 2 ? 0 : 7);
		UT_ASSERT_EQ(rebuild_completions, fault != 2);
		UT_ASSERT(wb_census_decodes >= 3);
		UT_ASSERT(!wb_inputs_pinned[0]);
		pi_rebuild_release();
		if (fault != 2) {
			/* The rebuilt master bits of the page: A (live) and recovered B. */
			wb_storage_cut.pi_holders_bitmap = 3;
			wb_candidates = true;
			wb_inputs[1].checkpoint.lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE;
			if (fault == 1)
				wb_boots[1]++; /* B's admitted boot is not the recovered one */
			physical_pi_from_source(&wb_sources[0], 5);
			wb_select(0, B_CHECKPOINTER);
			UT_ASSERT(cluster_pi_writeback_checkpointer_tick_v1());
			UT_ASSERT_EQ(wb_master_completions, fault == 0 ? 1 : 0);
			UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, fault == 0 ? 0 : 3);
			UT_ASSERT_EQ(wb_sends, 0);
			cluster_pi_writeback_checkpointer_release_v1();
			if (fault == 1)
				wb_boots[1]--;
		}
		if (ut_current_failed)
			printf("# recovered rebuild fault %u\n", fault);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
	wb_census_tail_bad = false;
	wb_recovered_sources = 0;
}

UT_TEST(retained_rebuild_maps_both_space_pages_under_original_source)
{
	for (unsigned invalid = 0; invalid < 2; invalid++) {
		ClusterPageDataReceiptV1 *data = rebuild_setup();
		wb_side_kind = RF_SIDE_ONLINE_OPERATION_SPACE;
		wb_space_valid = true;
		wb_space_contribution.result = identity;
		wb_space_contribution.result.key.database_incarnation += invalid;
		wb_space_contribution.page_mask = 3;
		wb_space_contribution.result_token[0] = 53;
		wb_space_contribution.result_token[1] = 41;
		UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), invalid != 0);
		UT_ASSERT_EQ(rebuild_applies,
					 invalid ? 0 : 4); /* All input checks precede GRD additions. */
		UT_ASSERT_EQ(rebuild_completions, invalid ? 0 : 1);
		UT_ASSERT(!wb_inputs_pinned[0]);
		UT_ASSERT_EQ(pi_rebuild_job == NULL, invalid == 0);
		pi_rebuild_release();
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(retained_rebuild_maps_commit_drop_and_separate_non_pcm_owners)
{
	for (unsigned drop_count = 0; drop_count <= 40; drop_count += 20) {
		ClusterPageDataReceiptV1 *data = rebuild_setup();
		bool pending;
		wb_side_kind = RF_SIDE_ONLINE_OPERATION_XACT;
		wb_side_mapped = true;
		wb_space_valid = drop_count != 0;
		wb_space_count = drop_count;
		wb_space_contribution.result = identity;
		wb_space_contribution.page_mask = 3;
		wb_space_contribution.result_token[0] = 53;
		wb_space_contribution.result_token[1] = 41;
		pending = cluster_pi_rebuild_bgwriter_tick_v1();
		UT_ASSERT_EQ(pending, drop_count == 40);
		if (drop_count == 40) {
			UT_ASSERT_EQ(rebuild_applies, 64);
			UT_ASSERT_EQ(rebuild_completions, 0);
			UT_ASSERT(!wb_inputs_pinned[0]);
			UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
		}
		UT_ASSERT_EQ(rebuild_applies, 2 + 2 * drop_count);
		UT_ASSERT_EQ(rebuild_completions, 1);
		UT_ASSERT_EQ(rebuild_side_blocked, 0);
		UT_ASSERT_EQ(rebuild_logs, 0);
		pi_rebuild_release();
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(retained_rebuild_waits_unpinned_and_rejects_incomplete_or_changed_cut)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	wb_input_wait = true;
	UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT(!wb_inputs_pinned[0]);
	UT_ASSERT_EQ(rebuild_applies, 0);
	UT_ASSERT_EQ(rebuild_completions, 0);
	wb_input_wait = false;
	rebuild_drift = true;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_holders, 7); /* Additions survive, but never open service. */
	UT_ASSERT_EQ(rebuild_completions, 0);
	rebuild_drift = false;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_completions, 1);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_rebuild_root_change_or_apply_failure_never_completes)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	rebuild_apply_ok = false;
	UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_completions, 0);
	UT_ASSERT_EQ(rebuild_holders, 0);
	rebuild_apply_ok = true;
	wb_input_current = false;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_applies, 1);
	UT_ASSERT_EQ(rebuild_completions, 0);
	UT_ASSERT(!wb_inputs_pinned[0]);
	UT_ASSERT(pi_rebuild_job == NULL);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_rebuild_apply_failure_retries_original_target_without_rescan)
{
	for (unsigned space = 0; space < 2; space++) {
		ClusterPageDataReceiptV1 *data = rebuild_setup();
		rebuild_cut.epoch = 80 + space;
		if (space) {
			wb_side_kind = RF_SIDE_ONLINE_OPERATION_SPACE;
			wb_space_valid = true;
			wb_space_contribution.result = identity;
			wb_space_contribution.page_mask = 3;
			wb_space_contribution.result_token[0] = 53;
			wb_space_contribution.result_token[1] = 41;
		}
		rebuild_fail_after = 2 * space;
		for (unsigned tick = 0; tick < 5; tick++) {
			UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
			UT_ASSERT(!wb_inputs_pinned[0]);
			UT_ASSERT_EQ(rebuild_completions, 0);
			UT_ASSERT_EQ(wb_plan_builds, 1);
			UT_ASSERT_EQ(rebuild_apply_blocked, 1);
			UT_ASSERT_EQ(rebuild_logs, 1);
		}
		rebuild_fail_after = UINT32_MAX;
		UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
		UT_ASSERT_EQ(rebuild_completions, 1);
		UT_ASSERT_EQ(rebuild_applies, 7 + 2 * space);
		UT_ASSERT_EQ(wb_plan_builds, 1);
		UT_ASSERT(!wb_inputs_pinned[0]);
		pi_rebuild_release();
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(retained_rebuild_plan_failure_waits_for_changed_root_without_rescan)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	rebuild_cut.epoch = 93;
	rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_CAPACITY;
	for (unsigned tick = 0; tick < 4; tick++) {
		UT_ASSERT(cluster_pi_rebuild_bgwriter_tick_v1());
		UT_ASSERT_EQ(wb_plan_builds, 1);
		UT_ASSERT_EQ(rebuild_plan_blocked, 1);
		UT_ASSERT_EQ(rebuild_logs, 1);
		UT_ASSERT_EQ(rebuild_completions, 0);
		UT_ASSERT(!wb_inputs_pinned[0]);
	}
	/* A changed ROOT can shorten the retained window. Discard the failed
	 * scope; a fresh scope, never the failed object, must rebuild it. */
	wb_input_current = false;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT(pi_rebuild_job == NULL);
	wb_input_current = true;
	rebuild_plan_failure = RF_PAGE_PROOF_DETAIL_OK;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_plan_builds, 2);
	UT_ASSERT_EQ(rebuild_completions, 1);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_rebuild_progress_continues_without_bgwriter_delay)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	wb_side_kind = RF_SIDE_ONLINE_OPERATION_XACT;
	wb_side_mapped = wb_space_valid = true;
	wb_space_count = 80;
	wb_space_contribution.result = identity;
	wb_space_contribution.page_mask = 3;
	wb_space_contribution.result_token[0] = 53;
	wb_space_contribution.result_token[1] = 41;
	/* 2 is runnable work, distinct from a peer/capacity wait (1). */
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_MORE);
	UT_ASSERT_EQ(rebuild_applies, 64);
	UT_ASSERT(!wb_inputs_pinned[0]);
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_MORE);
	UT_ASSERT_EQ(rebuild_applies, 128);
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_applies, 162);
	UT_ASSERT_EQ(rebuild_completions, 1);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_census_spill_retries_exact_pending_without_reading_or_rescanning)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	wb_side_kind = RF_SIDE_ONLINE_OPERATION_XACT;
	wb_side_mapped = wb_space_valid = true;
	wb_space_count = 80;
	wb_space_contribution.result = identity;
	wb_space_contribution.page_mask = 3;
	wb_space_contribution.result_token[0] = 53;
	wb_space_contribution.result_token[1] = 41;
	census_file_reads = 0;
	rebuild_fail_after = 64;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_MORE);
	UT_ASSERT_EQ(census_file_open, 1);
	for (int i = 0; i < 4; i++) {
		UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_WAIT);
		UT_ASSERT_EQ(census_file_reads, 65);
		UT_ASSERT_EQ(wb_plan_builds, 1);
		UT_ASSERT_EQ(pi_rebuild_job->cursor, 64);
		UT_ASSERT(!wb_inputs_pinned[0]);
	}
	rebuild_fail_after = UINT32_MAX;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_MORE);
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_IDLE);
	UT_ASSERT_EQ(census_file_reads, 162);
	UT_ASSERT_EQ(census_file_open, 0);
	UT_ASSERT_EQ(rebuild_completions, 1);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_rebuild_error_cleanup_and_postapply_root_check)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	volatile bool caught = false;
	wb_allocation_error = true;
	PG_TRY();
	{
		(void)cluster_pi_rebuild_bgwriter_tick_v1();
	}
	PG_CATCH();
	{
		caught = true;
		pi_rebuild_owner_release(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(pi_rebuild_job == NULL);
	UT_ASSERT(!wb_inputs_pinned[0]);
	rebuild_root_drift = true;
	UT_ASSERT(!cluster_pi_rebuild_bgwriter_tick_v1());
	UT_ASSERT_EQ(rebuild_holders, 7);
	UT_ASSERT_EQ(rebuild_completions, 0);
	UT_ASSERT_EQ(wb_input_releases, 1);
	UT_ASSERT(!wb_inputs_pinned[0]);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

#include "test_cluster_pi_writeback_v2.inc"

UT_TEST(structural_reply_retires_only_after_a_stable_member_boot_advance)
{
	ClusterPageDataReceiptV1 *receipt = wb_setup();
	ClusterPiDataFactV1 data;
	ClusterPiWritebackMessageV2 request;
	uint8 bytes[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
	Size length;
	uint64 revision;

	UT_ASSERT(cluster_page_data_pi_fact_v1(receipt, &data));
	data.binding.source = wb_sources[0];
	wb_v2_offer_fixture(&request, &data, false);
	wb_offer_accept_mask = 1;
	UT_ASSERT(cluster_pi_writeback_encode_v2(&request, bytes, sizeof(bytes), &length));
	wb_deliver(0, 1, bytes, length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_shared->reply_v2.count, 1);
	revision = wb_shared->inbound_revision;
	wb_select(1, B_LMON);
	wb_drain_wakes = 0;
	wb_ko_current = false;
	wb_membership_generation += 2; /* A new view alone does not retire the reply. */
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(wb_shared->reply_pending);
	wb_boots[2]++;
	wb_membership_generation++;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(wb_shared->reply_pending);
	UT_ASSERT_EQ(wb_drain_wakes, 0);
	wb_membership_generation++;
	wb_formation_available = false;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(wb_shared->reply_pending);
	UT_ASSERT_EQ(wb_drain_wakes, 0);
	wb_formation_available = true;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(!wb_shared->reply_pending);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_drain_wakes, 1);
	UT_ASSERT_EQ(wb_sends, 0);
	wb_ko_current = true;
	request.nonce++;
	request.facts[0].proof.structural.ko.member_digest[0]++;
	UT_ASSERT(cluster_pi_writeback_encode_v2(&request, bytes, sizeof(bytes), &length));
	wb_deliver(0, 1, bytes, length);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT_EQ(wb_shared->inbound_revision, revision + 1);
	wb_select(0, B_CHECKPOINTER);
	cluster_page_data_receipt_free_v1(&receipt);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

static void
wb_ack_still_owned_at_transport(void)
{
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
	UT_ASSERT(wb_shared->reply_pending);
}

UT_TEST(writeback_ack_stays_owned_until_transport_returns)
{
	for (unsigned version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		physical_pi_from_source(&wb_sources[1], 6);
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, 1);
		wb_select(1, B_LMON);
		wb_send_boundary = wb_ack_still_owned_at_transport;
		wb_send_result = CLUSTER_IC_SEND_WOULD_BLOCK;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(!wb_shared->reply_pending);
		wb_send_boundary = NULL;
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_new_notice_cannot_replace_unaccepted_physical_reply)
{
	for (unsigned version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;
		uint8 bytes[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
		Size length;
		uint64 revision;
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		physical_pi_from_source(&wb_sources[1], 6);
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		revision = wb_shared->inbound_revision;
		if (version == 2) {
			ClusterPiWritebackMessageV2 next = wb_shared->inbound_v2;
			next.nonce++;
			UT_ASSERT(cluster_pi_writeback_encode_v2(&next, bytes, sizeof(bytes), &length));
		} else {
			ClusterPiWritebackMessageV1 next = wb_shared->inbound;
			next.nonce++;
			UT_ASSERT(cluster_pi_writeback_encode_v1(&next, bytes, sizeof(bytes), &length));
		}
		wb_deliver(0, 1, bytes, length);
		UT_ASSERT_EQ(wb_shared->inbound_revision, revision);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
		UT_ASSERT(wb_shared->reply_pending);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(!wb_shared->reply_pending);
		wb_deliver(0, 1, bytes, length);
		UT_ASSERT_EQ(wb_shared->inbound_revision, revision + 1);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_error_after_physical_keeps_original_retry_owner)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	volatile bool caught = false;
	uint64 revision;
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	revision = wb_shared->inbound_revision;
	wb_select(1, B_BG_WRITER);
	wb_error_after_physical = true;
	PG_TRY();
	{
		(void)cluster_pi_writeback_bgwriter_tick_v1();
	}
	PG_CATCH();
	{
		caught = true;
		wb_release_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
		/* Original ROOT/WALR ResourceOwner callbacks release their own pins. */
		wb_inputs_pinned[1] = false;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(pi_discards, 1);
	UT_ASSERT(wb_notice == NULL);
	UT_ASSERT_EQ(wb_shared->inbound_revision, revision);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
	UT_ASSERT(wb_shared->reply_pending);
	UT_ASSERT_EQ(pi_discards, 1);
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(!wb_shared->reply_pending);
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_local_closure_tracks_exact_original_notice_and_reply)
{
	for (unsigned version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;
		RelFileLocator locator = target.identity.locator, unrelated = locator;
		uint64 before = 0, after = 0;
		uint8 original[CLUSTER_PI_WRITEBACK_MAX_BYTES_V2];
		uint32 length;
		unrelated.relNumber++;
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		/* The master's collector is directory work, not a local installer. */
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(locator, 1, &before));
		UT_ASSERT(before != 0);
		length = wb_length;
		memcpy(original, wb_wire, length);
		wb_select(1, B_BG_WRITER);
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(locator, 1, &before));
		physical_pi_from_source(&wb_sources[1], 6);
		wb_deliver(0, 1, original, length);
		UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(before));
		UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		UT_ASSERT_EQ(after, 0);
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(unrelated, 1, &after));
		wb_select(1, B_BG_WRITER);
		wb_resume_wait = true;
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		wb_resume_wait = false;
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, 1);
		UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		UT_ASSERT(cluster_pi_writeback_local_revision_current_v3(after));
		UT_ASSERT_EQ(wb_master_completions, 0);
		wb_deliver(0, 1, original, length);
		UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(after));
		UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		/* Duplicate ACKs keep the original retry cadence. */
		wb_now += WB_RETRY_US;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(locator, 1, &after));
		UT_ASSERT_EQ(pi_discards, 1);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

static void
wb_ack_transport_error(void)
{
	uint64 revision = 123;
	UT_ASSERT(
		!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	UT_ASSERT_EQ(revision, 0);
	pg_re_throw();
}

UT_TEST(writeback_unknown_send_and_stop_never_close_local_ack)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	volatile bool caught = false;
	const char *reason = NULL;
	uint64 revision;
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	wb_select(1, B_LMON);
	wb_send_boundary = wb_ack_transport_error;
	PG_TRY();
	{
		cluster_pi_writeback_lmon_tick_v1();
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(wb_shared->reply_pending);
	wb_send_boundary = NULL;
	wb_send_result = CLUSTER_IC_SEND_HARD_ERROR;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(
		!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	wb_stop = true;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(wb_shared->reply_pending);
	UT_ASSERT(
		!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	wb_stop = false;
	wb_send_result = CLUSTER_IC_SEND_DONE;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_local_closure_rejects_bad_shape_or_exhausted_revision)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	RelFileLocator locator = target.identity.locator;
	uint64 revision = 123;
	WritebackShared *saved = wb_shared;
	wb_shared = NULL;
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &revision));
	UT_ASSERT_EQ(revision, 0);
	UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(1));
	wb_shared = saved;
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, NULL));
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 2, &revision));
	UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(0));
	UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(UINT64_MAX));
	cluster_interconnect_tier = CLUSTER_IC_TIER_2;
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &revision));
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	wb_select(1, B_LMON);
	pg_atomic_write_u64(&wb_shared->local_revision, UINT64_MAX - 1);
	wb_deliver(0, 1, wb_wire, wb_length);
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &revision));
	UT_ASSERT_EQ(revision, 0);
	UT_ASSERT(!cluster_pi_writeback_local_revision_current_v3(UINT64_MAX - 1));
	pg_atomic_write_u64(&wb_shared->local_revision, 1);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_shared->inbound.count = CLUSTER_PI_WRITEBACK_MAX + 1;
	locator.relNumber++;
	UT_ASSERT(!cluster_pi_writeback_local_relation_closed_v3(locator, 1, &revision));
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_local_closure_classifies_all_original_fact_kinds)
{
	for (unsigned kind = 0; kind < 3; kind++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiDataFactV1 fact;
		ClusterPiWritebackMessageV2 request;
		RelFileLocator other = target.identity.locator;
		uint64 revision;
		UT_ASSERT(cluster_page_data_pi_fact_v1(data, &fact));
		if (kind == 2)
			wb_v2_offer_fixture(&request, &fact, true);
		else {
			wb_v2_fixture(&request, &fact);
			request.facts[0] = request.facts[kind];
			request.count = 1;
		}
		UT_ASSERT(wb_v2_message_valid(&request));
		wb_select(1, B_LMON);
		/* Exact original notice fixture; this test exercises classification,
		 * not a structural physical receipt or a fabric handoff. */
		wb_shared->inbound_v2 = request;
		wb_shared->inbound_version = 2;
		wb_shared->inbound_revision = 1;
		wb_shared->inbound_state = WB_QUEUED;
		other.relNumber++;
		UT_ASSERT(
			!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
		UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(other, 1, &revision));
		wb_shared->reply_v2 = request;
		wb_shared->reply_v2.verb = CLUSTER_PI_WRITEBACK_ACK;
		wb_shared->inbound_state = WB_REPLIED;
		wb_shared->reply_pending = false;
		UT_ASSERT(
			cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
		wb_shared->reply_v2.nonce++;
		UT_ASSERT(
			!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_stop_empty_proof_remains_passive_and_new_work_is_rejected)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = NULL;
	uint64 revision = 0;
	wb_stop = true;
	UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	UT_ASSERT(cluster_pi_writeback_local_revision_current_v3(revision));
	UT_ASSERT_NE(cluster_pi_writeback_begin_v1((const ClusterPageDataReceiptV1 **)&data, 1,
											   &wb_sources[1], &job),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(job == NULL);
	UT_ASSERT_EQ(wb_shared->outbound_pid, 0);
	/* Observing EMPTY remains legal after the service cut; execution does not. */
	wb_continue = false;
	UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_stop_existing_reply_completes_only_before_original_cut)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	ClusterPiWritebackJobV1 *job = wb_start(data);
	uint64 revision;
	const char *reason;
	physical_pi_from_source(&wb_sources[1], 6);
	wb_deliver(0, 1, wb_wire, wb_length);
	wb_select(1, B_BG_WRITER);
	UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT(wb_shared->reply_pending);
	wb_stop = true;
	wb_continue = false;
	wb_select(1, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(wb_shared->reply_pending);
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(
		!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	wb_continue = true;
	wb_now += WB_RETRY_US;
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT(!wb_shared->reply_pending);
	UT_ASSERT(cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	wb_select(0, B_CHECKPOINTER);
	cluster_pi_writeback_release_v1(&job);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(writeback_stop_entered_io_retries_and_sends_bound_reply)
{
	for (unsigned version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;
		volatile bool caught = false;
		const char *reason;
		uint64 revision;
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		physical_pi_from_source(&wb_sources[1], 6);
		wb_deliver(0, 1, wb_wire, wb_length);
		revision = wb_shared->inbound_revision;
		wb_select(1, B_BG_WRITER);
		wb_error_after_physical = true;
		PG_TRY();
		{
			(void)cluster_pi_writeback_bgwriter_tick_v1();
		}
		PG_CATCH();
		{
			caught = true;
			wb_release_callback(RESOURCE_RELEASE_BEFORE_LOCKS, false, true, NULL);
			wb_inputs_pinned[1] = false;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(pi_discards, 1);
		UT_ASSERT(wb_shared->physical_started);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		wb_stop = true;
		wb_select(1, B_LMON);
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		UT_ASSERT_EQ(wb_shared->inbound_revision, revision);
		UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason),
					 CLUSTER_NORMAL_STOP_PENDING);
		wb_select(1, B_BG_WRITER);
		wb_continue = false;
		UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
		wb_continue = true;
		wb_resume_wait = true;
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_RUNNING);
		UT_ASSERT(cluster_pi_writeback_retained_read_current_v1(&wb_sources[0]));
		{
			ClusterWalSourceRef changed = wb_sources[0];
			changed.claim.identity.storage_uuid[0] ^= 1;
			UT_ASSERT(!cluster_pi_writeback_retained_read_current_v1(&changed));
			changed = wb_sources[0];
			changed.claim.database_incarnation++;
			UT_ASSERT(!cluster_pi_writeback_retained_read_current_v1(&changed));
			wb_shared->inbound_revision++;
			UT_ASSERT(!cluster_pi_writeback_retained_read_current_v1(&wb_sources[0]));
			wb_shared->inbound_revision--;
			wb_continue = false;
			UT_ASSERT(!cluster_pi_writeback_retained_read_current_v1(&wb_sources[0]));
			wb_continue = true;
		}
		wb_resume_wait = false;
		UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
		UT_ASSERT_EQ(pi_discards, 1);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED);
		UT_ASSERT(wb_shared->reply_pending);
		wb_select(1, B_LMON);
		wb_quorum = false;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(wb_shared->reply_pending);
		wb_quorum = true;
		wb_now += WB_RETRY_US;
		cluster_pi_writeback_lmon_tick_v1();
		UT_ASSERT(!wb_shared->reply_pending);
		wb_deliver(1, 0, wb_wire, wb_length);
		UT_ASSERT(wb_shared->outbound_complete);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_stop_rejects_new_inbound_notice_in_both_versions)
{
	for (unsigned version = 1; version <= 2; version++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job;
		if (version == 2)
			wb_local_caps = wb_peer_caps = PGRAC_IC_HELLO_CAP_PI_STRUCTURAL_V2;
		job = wb_start(data);
		wb_stop = true;
		wb_deliver(0, 1, wb_wire, wb_length);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(wb_shared->inbound_revision, 0);
		wb_select(1, B_BG_WRITER);
		(void)cluster_pi_writeback_bgwriter_tick_v1();
		UT_ASSERT_EQ(pi_discards, 0);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(withdrawn_physical_offer_releases_capacity_immediately)
{
	for (unsigned endpoint = 0; endpoint < 4; endpoint++) {
		ClusterPageDataReceiptV1 *data = wb_setup();
		ClusterPiWritebackJobV1 *job = wb_start(data);

		wb_select(1, B_LMON);
		if (endpoint >= 2) {
			wb_shared->inbound_state = WB_RUNNING;
			wb_shared->inbound_version = WB_LOCAL_SOURCE;
		}
		wb_deliver(0, 1, wb_wire, wb_length);
		wb_drain_wakes = 0;
		if (endpoint < 2) {
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
			wb_stop = true;
			if (endpoint == 0)
				cluster_pi_writeback_lmon_tick_v1();
			else {
				wb_select(1, B_BG_WRITER);
				UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			}
		} else {
			UT_ASSERT(wb_shared->source_yielded_us != 0);
			wb_shared->inbound_state = WB_EMPTY;
			if (endpoint == 2)
				wb_quorum = false;
			else {
				wb_waiting_peer.payload_length = 0; /* LMON restarted. */
				wb_checked_lmon_pid = 0;
			}
			cluster_pi_writeback_lmon_tick_v1();
		}
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		UT_ASSERT_EQ(wb_shared->source_yielded_us, 0);
		UT_ASSERT_EQ(wb_drain_wakes, 1);
		UT_ASSERT_EQ(pi_discards, 0);
		wb_select(0, B_CHECKPOINTER);
		cluster_pi_writeback_release_v1(&job);
		cluster_page_data_receipt_free_v1(&data);
		rf_page_online_plan_destroy_v1(&wb_page_plan);
		clean();
	}
}

UT_TEST(writeback_stop_unknown_state_never_certifies_idle)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	const char *reason;
	uint64 revision;
	wb_stop = true;
	wb_shared->inbound_state = WB_REPLIED + 1;
	wb_select(0, B_LMON);
	cluster_pi_writeback_lmon_tick_v1();
	UT_ASSERT_EQ(wb_shared->inbound_state, WB_REPLIED + 1);
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(
		!cluster_pi_writeback_local_relation_closed_v3(target.identity.locator, 1, &revision));
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

static unsigned wb_normal_flushes;
static bool
wb_normal_flush(WritebackContext *context)
{
	(void)context;
	wb_normal_flushes++;
	UT_ASSERT(!wb_shared->bgwriter_flush_quiesced);
	return false;
}
UT_TEST(writeback_original_bg_flush_stops_before_quiescence_is_reported)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	WritebackContext wb_context;
	bool can_hibernate;
	const char *reason;
	wb_select(0, B_BG_WRITER);
	wb_normal_flushes = 0;
#define BgBufferSync wb_normal_flush
#include "test_cluster_bgwriter_flush_cut.inc"
	UT_ASSERT_EQ(wb_normal_flushes, 1);
	UT_ASSERT(!wb_shared->bgwriter_flush_quiesced);
	wb_stop = true;
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
#include "test_cluster_bgwriter_flush_cut.inc"
#undef BgBufferSync
	UT_ASSERT(can_hibernate);
	UT_ASSERT_EQ(wb_normal_flushes, 1);
	UT_ASSERT(wb_shared->bgwriter_flush_quiesced);
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_READY);
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_bgwriter_stops_ordinary_snapshot_wal_before_service_seal)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	unsigned snapshot_writes = 0;
	TimestampTz last_snapshot_ts = wb_now - 15000000;
	XLogRecPtr last_snapshot_lsn = 1;
#undef XLogStandbyInfoActive
#define XLogStandbyInfoActive() true
#define RecoveryInProgress() false
#define GetLastImportantRecPtr() ((XLogRecPtr)0x200)
#define LogStandbySnapshot() (++snapshot_writes, (XLogRecPtr)0x400)
#define LOG_SNAPSHOT_INTERVAL_MS 15000
#include "test_cluster_bgwriter_snapshot_cut.inc"
	UT_ASSERT_EQ(snapshot_writes, 1);
	wb_stop = true;
	for (unsigned cut = 0; cut < 2; cut++) {
		wb_continue = cut == 0;
		last_snapshot_ts = wb_now - 15000000;
		last_snapshot_lsn = 1;
#include "test_cluster_bgwriter_snapshot_cut.inc"
		UT_ASSERT_EQ(snapshot_writes, 1);
	}
#undef LOG_SNAPSHOT_INTERVAL_MS
#undef LogStandbySnapshot
#undef GetLastImportantRecPtr
#undef RecoveryInProgress
#undef XLogStandbyInfoActive
#define XLogStandbyInfoActive() (wal_level >= WAL_LEVEL_REPLICA)
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(retained_bgwriter_cancels_only_original_rebuild_input_scope_on_stop)
{
	ClusterPageDataReceiptV1 *data = rebuild_setup();
	wb_census_tail_bad = true;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_WAIT);
	UT_ASSERT(pi_rebuild_job != NULL);
	UT_ASSERT_EQ(rebuild_completions, 0);
	wb_stop = true;
	UT_ASSERT_EQ(cluster_pi_rebuild_bgwriter_tick_v1(), CLUSTER_PI_REBUILD_IDLE);
	UT_ASSERT(pi_rebuild_job == NULL);
	UT_ASSERT_EQ(rebuild_completions, 0);
	UT_ASSERT(rebuild_needed);
	UT_ASSERT(!wb_inputs_pinned[0]);
	pi_rebuild_release();
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
	wb_census_tail_bad = false;
	wb_stop = false;
}

UT_TEST(checkpointer_stop_withdraws_only_deferred_first_fill)
{
	pid_t child = fork();
	int status = 0;
	pid_t done;

	if (child == 0) {
		execl(PAGE_DATA_IDENTITY_DRIVER, PAGE_DATA_IDENTITY_DRIVER, "stop-warmup", (char *)NULL);
		_exit(127);
	}
	UT_ASSERT(child > 0);
	if (child > 0) {
		do {
			done = waitpid(child, &status, 0);
		} while (done < 0 && errno == EINTR);
		UT_ASSERT(done == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
	}
}

UT_TEST(checkpointer_reads_cold_space_identity_before_fresh_cut)
{
	ClusterPageDataReceiptV1 *control = wb_setup(), *receipt = NULL;
	ClusterWalInputsV1 *inputs = NULL;
	ClusterPcmPiStorageCutV1 fresh;
	ClusterPiDataFactV1 fact;
	bool saved_trace = cluster_trace_tx_identity;

	wb_select(0, B_CHECKPOINTER);
	UT_ASSERT_EQ(cluster_wal_inputs_begin_v1(target.identity.storage_uuid,
											 target.identity.system_identifier, &inputs),
				 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	resident[0] = false;
	cluster_trace_tx_identity = true;
	managed_identity_reads = reads = syncs = 0;
	UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT(!receipt && reads == 0 && syncs == 0);
	UT_ASSERT_EQ(managed_identity_reads, 0);
	UT_ASSERT_EQ(cluster_wal_inputs_suspend_v1(inputs), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT(cluster_bufmgr_pi_load_deferred_identity_v1());
	UT_ASSERT_EQ(cluster_wal_inputs_resume_v1(inputs), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	cluster_trace_tx_identity = saved_trace;
	UT_ASSERT_EQ(managed_identity_reads, 1);
	UT_ASSERT(resident[0]);

	storage_cut_current = false;
	UT_ASSERT(!cluster_bufmgr_readback_pi_storage_v1(&target, &wb_storage_cut, inputs, &receipt));
	UT_ASSERT(!receipt && reads == 0 && syncs == 0);
	wb_storage_cut.binding_generation++;
	storage_cut_current = true;
	UT_ASSERT(cluster_pcm_lock_pi_storage_snapshot_v1(wb_storage_cut.resource, &fresh));
	UT_ASSERT(cluster_bufmgr_readback_pi_storage_v1(&target, &fresh, inputs, &receipt));
	UT_ASSERT(cluster_page_data_pi_fact_v1(receipt, &fact));
	UT_ASSERT_EQ(fact.storage_cut.binding_generation, fresh.binding_generation);
	UT_ASSERT_EQ(managed_identity_reads, 1);
	UT_ASSERT_EQ(reads, 2);
	UT_ASSERT_EQ(syncs, 1);
	cluster_page_data_receipt_free_v1(&receipt);
	cluster_wal_inputs_release_v1(&inputs);
	cluster_page_data_receipt_free_v1(&control);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

static BufferTag identity_wait_target_tag;
static unsigned identity_wait_steps;
static bool identity_wait_relay_remote;
static bool identity_wait_relay_rearmed;

static bool
wb_identity_wait_full_round_grant(void)
{
	UT_ASSERT(cluster_pcm_identity_wait_service != NULL);
	for (unsigned step = 0; step < 32; step++) {
		identity_wait_steps++;
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, false));
		if (wb_master_completions == 1 && wb_storage_cut.pi_holders_bitmap == 0) {
			identity_grants++;
			return true;
		}
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
	}
	return false;
}

static bool
wb_identity_wait_relay_grant(void)
{
	UT_ASSERT(cluster_pcm_identity_wait_service != NULL);
	for (unsigned step = 0; step < 48; step++) {
		identity_wait_steps++;
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, false));
		if (identity_wait_relay_remote && wb_batch != NULL && wb_batch->physical_job != NULL) {
			/* Waiting on a remote writeback ACK must not self-wake or spin. */
			UT_ASSERT(!MyLatch->is_set);
			UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
			UT_ASSERT_EQ(wb_wait_latch_last_timeout, 100L);
			/* Deliver remote request and ACK to wake the waiting checkpointer. */
			wb_select(0, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT_EQ(wb_destination, 1);
			wb_deliver(0, 1, wb_wire, wb_length);
			wb_select(1, B_BG_WRITER);
			UT_ASSERT(cluster_pi_writeback_bgwriter_tick_v1());
			wb_select(1, B_LMON);
			cluster_pi_writeback_lmon_tick_v1();
			UT_ASSERT_EQ(wb_destination, 0);
			wb_deliver(1, 0, wb_wire, wb_length);
			wb_select(0, B_CHECKPOINTER);
			identity_wait_relay_remote = false;
			continue;
		}
		if (!identity_wait_relay_rearmed && wb_master_completions == 1) {
			/* Releasing the completed batch must self-wake for the next slice. */
			UT_ASSERT(wb_batch == NULL);
			UT_ASSERT(MyLatch->is_set);
			identity_wait_relay_rearmed = true;
			wb_candidate_slot = 530;
			wb_candidates = true;
			wb_storage_cut.pi_holders_bitmap = 2;
			identity_wait_relay_remote = true;
		}
		if (wb_master_completions == 2 && wb_storage_cut.pi_holders_bitmap == 0) {
			identity_grants++;
			return true;
		}
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
	}
	return false;
}

static bool identity_wait_bound_verified;
static bool
wb_identity_wait_bound_probe(void)
{
	UT_ASSERT(cluster_pcm_identity_wait_service != NULL);
	/* Empty 512-slot table starting at 128: slices 128->256, 256->384, 384->0
	 * keep advancing inside the first full pass; 0->128 completes the pass and
	 * must stop self-waking to avoid spinning. */
	for (unsigned slice = 0; slice < 6; slice++) {
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, false));
		if (slice < 3)
			UT_ASSERT(MyLatch->is_set);
		else
			UT_ASSERT(!MyLatch->is_set);
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
	}
	UT_ASSERT_EQ(wb_wait_latch_immediate_wakes, 3);
	UT_ASSERT_EQ(wb_wait_latch_timeouts, 3);
	/* Paused scan (zero progress) must not self-wake and uses idle timeout. */
	wb_wait_latch_probe_reset();
	wb_scan_paused = true;
	UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, false));
	UT_ASSERT(!MyLatch->is_set);
	UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
	UT_ASSERT_EQ(wb_wait_latch_timeouts, 1);
	UT_ASSERT_EQ(wb_wait_latch_last_timeout, 1000L);
	wb_scan_paused = false;
	/* Normal stop and quorum loss must return idle without self-waking. */
	for (int gate = 0; gate < 2; gate++) {
		wb_wait_latch_probe_reset();
		if (gate == 0)
			wb_stop = true;
		else
			wb_quorum = false;
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, false));
		UT_ASSERT(!MyLatch->is_set);
		UT_ASSERT(cluster_pcm_identity_wait_service(&identity_wait_target_tag, true));
		UT_ASSERT_EQ(wb_wait_latch_timeouts, 1);
		UT_ASSERT_EQ(wb_wait_latch_last_timeout, 1000L);
		wb_stop = false;
		wb_quorum = true;
	}
	identity_wait_bound_verified = true;
	return true;
}

UT_TEST(checkpointer_identity_wait_scans_full_round_without_one_second_sleeps)
{
	ClusterPageDataReceiptV1 *control = wb_setup();
	ClusterWalSourceRef sources[2];
	ClusterPageWalBindingV1 ancestor;

	cluster_page_data_receipt_free_v1(&control);
	clean();
	space_receipt_setup(0, sources, &ancestor);
	wb_sources[0] = sources[0];
	wb_inputs[0].source = sources[0];
	wb_select(0, B_CHECKPOINTER);
	wb_seed_space_disk(0);
	UT_ASSERT_EQ(pread(fileno(file), space_identity_disk.data, BLCKSZ, 0), BLCKSZ);
	wb_storage_cut.pi_holders_bitmap = 1;
	physical_pi_from_source(&wb_sources[0], 5);
	data_slot = 0;
	storage_read = true;
	wb_scan_limit = 2048;
	wb_candidate_slot = 530;
	wb_scan_cursor = 640;
	wb_candidates = true;
	identity_wait_target_tag = wb_storage_cut.resource;
	identity_wait_steps = 0;
	identity_grants = 0;
	wb_wait_latch_probe_reset();
	cluster_unit_wait_latch_hook = wb_wait_latch_probe;
	cluster_pi_defer_identity_read(identity.key.locator);
	UT_ASSERT(cluster_bufmgr_pi_identity_read_pending_v1());
	managed_identity_grant = wb_identity_wait_full_round_grant;
	cluster_pi_writeback_service_identity_v1();
	managed_identity_grant = NULL;
	cluster_unit_wait_latch_hook = NULL;
	storage_read = false;
	UT_ASSERT_EQ(identity_grants, 1);
	UT_ASSERT_EQ(wb_master_completions, 1);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	UT_ASSERT_EQ(wb_scan_calls, 16);
	UT_ASSERT_EQ(wb_wait_latch_timeouts, 0);
	UT_ASSERT_EQ(wb_wait_latch_timeout_ms, 0);
	UT_ASSERT_EQ(wb_wait_latch_immediate_wakes, 15);
	cluster_pi_writeback_checkpointer_release_v1();
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_identity_wait_relays_completed_batch_without_spinning_on_remote_rpc)
{
	ClusterPageDataReceiptV1 *control = wb_setup();
	ClusterWalSourceRef sources[2];
	ClusterPageWalBindingV1 ancestor;

	cluster_page_data_receipt_free_v1(&control);
	clean();
	space_receipt_setup(1, sources, &ancestor);
	wb_sources[0] = sources[0];
	wb_sources[1] = sources[1];
	wb_inputs[0].source = sources[0];
	wb_inputs[1].source = sources[1];
	wb_select(0, B_CHECKPOINTER);
	wb_seed_space_disk(0);
	UT_ASSERT_EQ(pread(fileno(file), space_identity_disk.data, BLCKSZ, 0), BLCKSZ);
	data_slot = 0;
	storage_read = true;
	wb_scan_limit = 2048;
	wb_scan_cursor = 640;
	wb_candidate_slot = 700;
	wb_candidates = true;
	identity_wait_target_tag = wb_storage_cut.resource;
	identity_wait_steps = 0;
	identity_grants = 0;
	identity_wait_relay_remote = true;
	identity_wait_relay_rearmed = false;
	wb_wait_latch_probe_reset();
	cluster_unit_wait_latch_hook = wb_wait_latch_probe;
	cluster_pi_defer_identity_read(identity.key.locator);
	managed_identity_grant = wb_identity_wait_relay_grant;
	cluster_pi_writeback_service_identity_v1();
	managed_identity_grant = NULL;
	cluster_unit_wait_latch_hook = NULL;
	storage_read = false;
	UT_ASSERT(identity_wait_relay_rearmed);
	UT_ASSERT_EQ(identity_grants, 1);
	UT_ASSERT_EQ(wb_master_completions, 2);
	UT_ASSERT_EQ(wb_storage_cut.pi_holders_bitmap, 0);
	/* Two WaitLatch sleeps only while the two remote physical RPCs were in
	 * flight; zero 1000ms sleeps across batch completion and empty slices. */
	UT_ASSERT_EQ(wb_wait_latch_timeouts, 2);
	UT_ASSERT_EQ(wb_wait_latch_timeout_ms, 200);
	UT_ASSERT_EQ(wb_wait_latch_immediate_wakes, 15);
	cluster_pi_writeback_checkpointer_release_v1();
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(checkpointer_identity_wait_bounds_self_wake_to_one_full_pass_and_gates)
{
	ClusterPageDataReceiptV1 *control = wb_setup();
	ClusterWalSourceRef sources[2];
	ClusterPageWalBindingV1 ancestor;

	cluster_page_data_receipt_free_v1(&control);
	clean();
	space_receipt_setup(0, sources, &ancestor);
	wb_sources[0] = sources[0];
	wb_inputs[0].source = sources[0];
	wb_select(0, B_CHECKPOINTER);
	wb_seed_space_disk(0);
	UT_ASSERT_EQ(pread(fileno(file), space_identity_disk.data, BLCKSZ, 0), BLCKSZ);
	wb_scan_limit = 512;
	wb_scan_cursor = 128;
	wb_candidates = false;
	identity_wait_target_tag = wb_storage_cut.resource;
	identity_wait_bound_verified = false;
	wb_wait_latch_probe_reset();
	cluster_unit_wait_latch_hook = wb_wait_latch_probe;
	cluster_pi_defer_identity_read(identity.key.locator);
	managed_identity_grant = wb_identity_wait_bound_probe;
	cluster_pi_writeback_service_identity_v1();
	managed_identity_grant = NULL;
	cluster_unit_wait_latch_hook = NULL;
	UT_ASSERT(identity_wait_bound_verified);
	cluster_pi_writeback_checkpointer_release_v1();
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(normal_stop_poll_wakes_hibernating_bgwriter_and_quiesce_wakes_lmon)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	PROC_HDR hdr = { 0 };
	PGPROC procs[2];
	const char *reason = NULL;
	PGPROC *saved_proc = MyProc;
	PROC_HDR *saved_global = ProcGlobal;

	memset(procs, 0, sizeof(procs));
	procs[0].pid = 100;
	procs[0].pgprocno = 0;
	procs[1].pid = 200;
	procs[1].pgprocno = 1;
	hdr.allProcs = procs;
	hdr.allProcCount = lengthof(procs);
	ProcGlobal = &hdr;

	/* Bgwriter registers its procno/pid on an ordinary tick, then hibernates. */
	wb_select(0, B_BG_WRITER);
	MyProc = &procs[0];
	UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT_EQ(wb_shared->bgwriter_procno, 0);
	UT_ASSERT_EQ(wb_shared->bgwriter_pid, 100);
	UT_ASSERT(!wb_shared->bgwriter_flush_quiesced);
	procs[0].procLatch.is_set = false;
	procs[1].procLatch.is_set = false;
	wb_lmon_wakeups = 0;

	/* Fast shutdown arrives while bgwriter sleeps in WAIT_EVENT_BGWRITER_HIBERNATE. */
	wb_stop = true;
	wb_select(0, B_LMON);
	MyProc = &procs[1];
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(reason != NULL && strcmp(reason, "PI_WRITEBACK_PHYSICAL_COMPLETION_PENDING") == 0);
	UT_ASSERT(procs[0].procLatch.is_set);
	UT_ASSERT(!procs[1].procLatch.is_set);

	/* Bgwriter wakes up, quiesces once, and directly wakes LMON once. */
	wb_select(0, B_BG_WRITER);
	MyProc = &procs[0];
	procs[0].procLatch.is_set = false;
	cluster_pi_writeback_bgwriter_quiesced_v1();
	UT_ASSERT(wb_shared->bgwriter_flush_quiesced);
	UT_ASSERT_EQ(wb_lmon_wakeups, 1);

	/* Repeated quiesce notifications must not re-wake LMON. */
	cluster_pi_writeback_bgwriter_quiesced_v1();
	UT_ASSERT_EQ(wb_lmon_wakeups, 1);

	/* Next LMON poll sees READY and does not re-wake bgwriter. */
	wb_select(0, B_LMON);
	MyProc = &procs[1];
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT(!procs[0].procLatch.is_set);

	MyProc = saved_proc;
	ProcGlobal = saved_global;
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(bgwriter_needs_wakeup_before_sleep_catches_unquiesced_normal_stop)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	PGPROC bg = { 0 };
	PGPROC *saved_proc = MyProc;

	bg.pid = 100;
	bg.pgprocno = 0;
	wb_select(0, B_BG_WRITER);
	MyProc = &bg;
	UT_ASSERT(!cluster_pi_writeback_bgwriter_tick_v1());
	UT_ASSERT(!cluster_pi_writeback_bgwriter_needs_wakeup_v1());

	/* Stop turns true after the top-of-loop flush check, before WaitLatch. */
	wb_stop = true;
	UT_ASSERT(!wb_shared->bgwriter_flush_quiesced);
	UT_ASSERT(cluster_pi_writeback_bgwriter_needs_wakeup_v1());

	/* Once quiesced with no inbound work, needs_wakeup returns false (no spin). */
	cluster_pi_writeback_bgwriter_quiesced_v1();
	UT_ASSERT(wb_shared->bgwriter_flush_quiesced);
	UT_ASSERT(!cluster_pi_writeback_bgwriter_needs_wakeup_v1());

	MyProc = saved_proc;
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

UT_TEST(normal_stop_poll_refuses_stale_or_invalid_bgwriter_wake_target)
{
	ClusterPageDataReceiptV1 *data = wb_setup();
	PROC_HDR hdr = { 0 };
	PGPROC procs[2];
	const char *reason = NULL;
	PROC_HDR *saved_global = ProcGlobal;

	memset(procs, 0, sizeof(procs));
	procs[0].pid = 777;
	procs[0].pgprocno = 0;
	procs[1].pid = 888;
	procs[1].pgprocno = 1;
	hdr.allProcs = procs;
	hdr.allProcCount = lengthof(procs);
	ProcGlobal = &hdr;
	wb_select(0, B_LMON);

	/* 1) Normal-stop not requested: must not wake bgwriter. */
	wb_shared->bgwriter_procno = 0;
	wb_shared->bgwriter_pid = 777;
	wb_shared->bgwriter_flush_quiesced = false;
	wb_stop = false;
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT(!procs[0].procLatch.is_set);

	/* 2) Stale PID mismatch: must not wake unrelated occupant of that procno. */
	wb_stop = true;
	wb_shared->bgwriter_pid = 999;
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(!procs[0].procLatch.is_set && !procs[1].procLatch.is_set);

	/* 3) Out-of-range procno: must stay safe and wake nobody. */
	wb_shared->bgwriter_procno = 99;
	wb_shared->bgwriter_pid = 777;
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_PENDING);
	UT_ASSERT(!procs[0].procLatch.is_set && !procs[1].procLatch.is_set);

	/* 4) Corrupted inbound_state (INVALID): must return INVALID and wake nobody. */
	wb_shared->bgwriter_procno = 0;
	wb_shared->bgwriter_pid = 777;
	wb_shared->inbound_state = WB_REPLIED + 1;
	UT_ASSERT_EQ(cluster_pi_writeback_normal_stop_poll_v1(&reason), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT(!procs[0].procLatch.is_set && !procs[1].procLatch.is_set);

	ProcGlobal = saved_global;
	cluster_page_data_receipt_free_v1(&data);
	rf_page_online_plan_destroy_v1(&wb_page_plan);
	clean();
}

int
main(void)
{
	printf("# sizeof_WritebackShared=%zu\n", sizeof(WritebackShared));
	UT_PLAN(122);
	UT_RUN(retained_bgwriter_stops_ordinary_snapshot_wal_before_service_seal);
	UT_RUN(retained_bgwriter_cancels_only_original_rebuild_input_scope_on_stop);
	UT_RUN(writeback_original_bg_flush_stops_before_quiescence_is_reported);
	UT_RUN(writeback_stop_entered_io_retries_and_sends_bound_reply);
	UT_RUN(writeback_stop_rejects_new_inbound_notice_in_both_versions);
	UT_RUN(withdrawn_physical_offer_releases_capacity_immediately);
	UT_RUN(writeback_stop_unknown_state_never_certifies_idle);
	UT_RUN(writeback_stop_empty_proof_remains_passive_and_new_work_is_rejected);
	UT_RUN(writeback_stop_existing_reply_completes_only_before_original_cut);
	UT_RUN(writeback_local_closure_tracks_exact_original_notice_and_reply);
	UT_RUN(writeback_unknown_send_and_stop_never_close_local_ack);
	UT_RUN(writeback_local_closure_rejects_bad_shape_or_exhausted_revision);
	UT_RUN(writeback_local_closure_classifies_all_original_fact_kinds);
	UT_RUN(writeback_ack_stays_owned_until_transport_returns);
	UT_RUN(writeback_new_notice_cannot_replace_unaccepted_physical_reply);
	UT_RUN(writeback_error_after_physical_keeps_original_retry_owner);
	UT_RUN(writeback_v2_structure_scheduler_checks_local_work_without_wal_pins);
	UT_RUN(writeback_v2_structure_scheduler_counts_invalid_completion_and_continues);
	UT_RUN(writeback_v2_structure_scheduler_collects_all_original_page_acks);
	UT_RUN(writeback_v2_structure_scheduler_refuses_unproved_pages_and_partial_acks);
	UT_RUN(writeback_v2_structure_scheduler_yields_or_cancels_without_clearing_ko);
	UT_RUN(writeback_v2_checkpointer_dispatches_offer_without_data);
	UT_RUN(writeback_v2_checkpointer_preserves_offer_on_refusal_and_stop);
	UT_RUN(writeback_v2_checkpointer_empty_ack_keeps_offer_and_yields_to_data);
	UT_RUN(writeback_v2_checkpointer_pending_offer_yields_without_clearing_obligation);
	UT_RUN(writeback_v2_checkpointer_offer_input_wait_yields_to_data);
	UT_RUN(writeback_v2_checkpointer_owner_error_preserves_original_offer);
	UT_RUN(writeback_v2_original_offer_job_reaches_remote_acceptance);
	UT_RUN(writeback_v2_offer_refuses_missing_changed_or_reused_slot);
	UT_RUN(writeback_v2_offer_late_ack_cannot_survive_original_owner_or_slot_change);
	UT_RUN(writeback_v2_relation_offer_ack_requires_original_owner_acceptance);
	UT_RUN(writeback_v2_relation_offer_reader_rejects_lost_original_notice);
	UT_RUN(writeback_v2_structural_empty_ack_keeps_page_obligation);
	UT_RUN(writeback_v2_structural_job_binds_original_fact_and_ack);
	UT_RUN(writeback_v2_structural_job_refuses_missing_original_owner);
	UT_RUN(writeback_v2_structural_job_cannot_accept_data_or_stale_cut);
	UT_RUN(writeback_v2_data_job_reaches_actual_remote_ack);
	UT_RUN(writeback_v2_data_job_preserves_partial_ack_and_master_cut);
	UT_RUN(writeback_v2_data_job_rejects_unrelated_and_old_ack);
	UT_RUN(writeback_v2_data_job_original_owner_retires_late_ack);
	UT_RUN(writeback_v2_data_job_refuses_identity_and_capability_drift);
	UT_RUN(writeback_v2_data_begin_never_falls_back_to_old_peer);
	UT_RUN(writeback_v2_ack_preserves_selected_claim_ceiling);
	UT_RUN(writeback_v2_ingress_refuses_old_wire_unready_peers_and_relation_offers);
	UT_RUN(writeback_v2_reply_rechecks_identity_after_physical_completion);
	UT_RUN(writeback_v2_ingress_reaches_real_data_disposal_and_exact_reply);
	UT_RUN(writeback_v2_notice_is_authenticated_before_structural_consumer);
	UT_RUN(writeback_mixed_notice_retires_ordinary_data_when_structure_plan_is_unavailable);
	UT_RUN(writeback_v2_original_queue_survives_busy_drift_and_allocation_error);
	UT_RUN(writeback_v2_structural_notice_requires_its_live_original_slot);
	UT_RUN(writeback_v2_request_cut_checks_real_sender_and_recipient);
	UT_RUN(writeback_v2_request_cut_refuses_missing_or_changed_proofs);
	UT_RUN(writeback_v2_relation_offer_has_no_page_master_authority);
	UT_RUN(writeback_v2_relation_offer_rejects_misrouting_mixed_or_master_cuts);
	UT_RUN(writeback_v2_relation_offer_ack_cannot_ack_a_page_fact);
	UT_RUN(writeback_v2_relation_offer_batch_is_bounded_and_ack_ordered);
	UT_RUN(writeback_v2_origin_receives_original_master_ko);
	UT_RUN(writeback_v2_origin_rejects_retargeted_or_stale_ko);
	UT_RUN(writeback_v2_has_explicit_data_and_structural_layout);
	UT_RUN(writeback_v2_rejects_unqualified_structural_values);
	UT_RUN(writeback_v2_refusals_preserve_outputs_and_reject_old_wire);
	UT_RUN(writeback_v2_ack_is_only_an_exact_ordered_subset);
	UT_RUN(lost_physical_ack_replays_same_receipt_without_releasing_again);
	UT_RUN(writeback_queued_storage_cut_roundtrips_the_full_head_identity);
	UT_RUN(first_fill_slots_allow_both_original_writer_ACKs_to_retire_PI);
	UT_RUN(writeback_codec_has_exact_bounded_authenticated_facts);
	UT_RUN(writeback_rejects_foreign_sender_boot_and_changed_master_cut);
	UT_RUN(writeback_wait_keeps_one_scope_and_stop_cancels_actual_owner);
	UT_RUN(writeback_never_acknowledges_missing_ancestry_or_busy_physical_pi);
	UT_RUN(writeback_reply_is_retired_and_retries_only_transport_refusal);
	UT_RUN(writeback_stale_master_cannot_pin_the_completed_reply);
	UT_RUN(temporary_route_change_preserves_the_original_reply);
	UT_RUN(checkpointer_partial_registry_scan_keeps_original_owner_active);
	UT_RUN(checkpointer_nonempty_round_hint_is_consumed_at_wrap);
	UT_RUN(checkpointer_scan_hint_cannot_outlive_gate_or_owner);
	UT_RUN(delayed_notice_releases_original_holder_and_new_cut_clears_absent_pi);
	UT_RUN(checkpointer_batch_reaches_actual_local_and_remote_physical_owners);
	UT_RUN(readback_without_mutation_binding_retires_three_physical_holders);
	UT_RUN(readback_loads_missing_space_identity_and_rechecks_the_cut);
	UT_RUN(readback_uses_the_held_input_scope_and_survives_a_wal_origin_restart);
	UT_RUN(readback_refuses_unfinished_recovery_and_changed_disk_or_master_cut);
	UT_RUN(readback_rejects_mixed_shapes_in_both_wire_versions);
	UT_RUN(readback_cannot_retire_a_newer_pi_or_another_incarnation);
	UT_RUN(checkpointer_releases_pending_batch_before_native_checkpoint);
	UT_RUN(checkpointer_discharges_recovered_writer_without_remote_physical_ack);
	UT_RUN(checkpointer_recovery_refusal_is_visible_and_keeps_all_master_bits);
	UT_RUN(checkpointer_mixes_recovery_and_remote_ack_only_in_original_scope);
	UT_RUN(remote_batch_preserves_other_page_when_one_pi_retries);
	UT_RUN(checkpointer_batch_skips_local_retry_and_retires_other_page);
	UT_RUN(older_disk_waits_without_a_local_or_peer_rejection);
	UT_RUN(writeback_rejections_survive_batches_and_throttle_per_boot_epoch);
	UT_RUN(space_readback_failure_keeps_directory_debt_without_building_a_plan);
	UT_RUN(space_disk_readback_clears_absent_remote_pi_without_building_a_plan);
	UT_RUN(space_tombstone_requires_the_committed_end_before_clearing_a_holder);
	UT_RUN(remote_plan_rejection_is_visible_but_ordinary_cut_wait_is_silent);
	UT_RUN(writeback_initial_allocation_error_cannot_orphan_running_owner);
	UT_RUN(retained_rebuild_never_completes_with_unmapped_side_contributions);
	UT_RUN(retained_census_does_not_materialize_history_and_checks_tail_first);
	UT_RUN(retained_rebuild_restores_all_original_writers_before_complete);
	UT_RUN(retained_rebuild_keeps_a_recovered_writer_until_discharged);
	UT_RUN(retained_rebuild_maps_both_space_pages_under_original_source);
	UT_RUN(retained_rebuild_maps_commit_drop_and_separate_non_pcm_owners);
	UT_RUN(retained_rebuild_waits_unpinned_and_rejects_incomplete_or_changed_cut);
	UT_RUN(retained_rebuild_root_change_or_apply_failure_never_completes);
	UT_RUN(retained_rebuild_apply_failure_retries_original_target_without_rescan);
	UT_RUN(retained_rebuild_plan_failure_waits_for_changed_root_without_rescan);
	UT_RUN(retained_rebuild_progress_continues_without_bgwriter_delay);
	UT_RUN(retained_census_spill_retries_exact_pending_without_reading_or_rescanning);
	UT_RUN(retained_rebuild_error_cleanup_and_postapply_root_check);
	UT_RUN(structural_reply_retires_only_after_a_stable_member_boot_advance);
	UT_RUN(checkpointer_reads_cold_space_identity_before_fresh_cut);
	UT_RUN(checkpointer_stop_withdraws_only_deferred_first_fill);
	UT_RUN(remote_data_wait_allows_an_independent_storage_retirement);
	UT_RUN(parked_reservation_follows_its_remote_identity_completion);
	UT_RUN(space_identity_precedes_its_reservation_in_the_candidate_batch);
	UT_RUN(space_identity_grant_after_retirement_allows_a_fresh_reservation_receipt);
	UT_RUN(checkpointer_identity_wait_scans_full_round_without_one_second_sleeps);
	UT_RUN(checkpointer_identity_wait_relays_completed_batch_without_spinning_on_remote_rpc);
	UT_RUN(checkpointer_identity_wait_bounds_self_wake_to_one_full_pass_and_gates);
	UT_RUN(normal_stop_poll_wakes_hibernating_bgwriter_and_quiesce_wakes_lmon);
	UT_RUN(bgwriter_needs_wakeup_before_sleep_catches_unquiesced_normal_stop);
	UT_RUN(normal_stop_poll_refuses_stale_or_invalid_bgwriter_wake_target);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

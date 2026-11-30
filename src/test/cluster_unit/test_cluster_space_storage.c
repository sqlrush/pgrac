/*-------------------------------------------------------------------------
 *
 * test_cluster_space_storage.c
 *    Actual SPACE create/replay adapters with native I/O boundary fixtures.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_space_storage.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xact.h"
#include "access/xlogutils.h"
#include "access/visibilitymap.h"
#include "catalog/pg_class.h"
#include "catalog/pg_tablespace_d.h"
#include "catalog/storage.h"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_adg_xlog.h"
#include "cluster/cluster_backup.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_hw.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_page_producer.h"
#include "cluster/cluster_page_wal.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_space_recovery.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_undo_recovery.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/cluster_xnode_profile.h"
#include "cluster/storage/cluster_smgr.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_drop_witness.h"
#include "miscadmin.h"
#include "replication/origin.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/checksum.h"
#include "storage/freespace.h"
#include "storage/md.h"
#include "storage/fd.h"
#include "storage/smgr.h"
#include "storage/proc.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "unit_test.h"
#include "test_cluster_storage_pending_types.inc"

UT_DEFINE_GLOBALS();

bool cluster_shared_config = true, cluster_enabled = true, cluster_shared_catalog;
bool data_sync_retry;
int cluster_node_id = 0;
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;
int NBuffers = 2, NLocBuffer;
char *BufferBlocks;
Block *LocalBufferBlockPointers;
volatile uint32 CritSectionCount;
BackendType MyBackendType = B_BACKEND;
static ClusterNormalStartState space_start_state = CLUSTER_NORMAL_START_TARGET_READY;
static bool space_recovered_open = true;
static bool space_phase1_pristine;

ClusterNormalStartState
cluster_semantic_normal_start_state(void)
{
	return space_start_state;
}

bool
cluster_semantic_activation_recovered_open_current(void)
{
	return space_recovered_open;
}

bool
cluster_semantic_activation_phase1_pristine(void)
{
	return space_phase1_pristine;
}

bool cluster_recmerge_window_active, cluster_recmerge_apply_foreign;
uint64 cluster_recmerge_window_scn, cluster_recmerge_window_own_lsn;
int wal_level = WAL_LEVEL_REPLICA;
BackendId MyBackendId = 1, ParallelLeaderBackendId = InvalidBackendId;
MemoryContext TopMemoryContext = (MemoryContext)1;
MemoryContext TopTransactionContext = (MemoryContext)2;

static PGAlignedBlock pages[2];
#define page pages[0]
static SMgrRelationData storage;
static ClusterWalSourceRef ref;
static bool have_ref, shared, exists, recovering;
static uint8 pinned, locked;
static unsigned io_calls, create_calls, wal_calls, dirty_calls, release_calls;
static unsigned capture_calls, forget_calls;
static ClusterPageWalCaptureResultV1 capture_result;
static BlockNumber blocks;
static uint8 wal_bytes[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
static uint8 commit_bytes[4096];
static uint32 commit_len;
static uint8 wal_info;
static uint32 registered_len;
static unsigned main_create_calls, unlink_calls;
static bool native_owner, delete_registered;
static PendingRelDelete *native_pending;
static bool check_create_birth_on_end;
static bool abort_writeback_watch, abort_writeback_refused, abort_writeback_drift;
static unsigned abort_writeback_calls;
static RelFileLocator locator = { DEFAULTTABLESPACE_OID, 5, 16384 };
static BlockNumber main_blocks;
static unsigned truncate_calls, flush_calls, fsm_vacuums;
static bool auxiliary_forks;
static Relation fake_relation;
static unsigned fake_allocations, fake_frees;
static int nest_level;
static unsigned ko_calls;
static unsigned ko_claims;
static unsigned ko_structure_claims;
static bool ko_pending, ko_claim_unavailable;
static bool ko_drop_write_allowed;
static bool committed_drop_mode, drop_mode_unknown;
static bool commit_attribution_missing;
static bool ko_drop_write_revoke_on_read;
static int drop_resume_read_error;
static unsigned ko_drop_write_checks;
static ClusterSpaceIdentityKey ko_key;
static ClusterSpaceIdentity ko_old_identity;
static uint8 ko_incarnation[16];
static int ko_handle;
static unsigned space_observe_calls, space_observations, observation_reads;
static unsigned truncate_observations;
static unsigned observation_fault;
static unsigned current_ref_reads, restart_ref_reads;
static bool reject_current_ref;
static unsigned shared_identity_locks, maintenance_identity_locks;
static bool refuse_maintenance_lock;
static uint64 next_token;
static bool reserve_owner, writer_allowed, revoke_on_flush;
static bool extend_recovery_live;
static unsigned extend_recovery_begins, extend_recovery_records;
static ClusterSpaceReservationChange extend_recovery_record;
static XLogRecPtr extend_recovery_lsn;
int cluster_injection_armed_count;
int MyProcPid = 1234;

void
cluster_injection_run(const char *name)
{
	UT_ASSERT_STR_EQ(name, "cluster-ko-extension-reserved");
	UT_ASSERT(!pinned && !locked && CritSectionCount == 0);
}

bool
cluster_injection_is_armed(const char *name)
{
	UT_ASSERT_STR_EQ(name, "cluster-ko-extension-reserved");
	return cluster_injection_armed_count > 0;
}

bool
cluster_ko_extend_active_v3(void)
{
	return extend_recovery_live;
}

bool
cluster_ko_extend_reserve_begin_v3(const ClusterSpaceIdentity *identity)
{
	UT_ASSERT(extend_recovery_live && reserve_owner && !pinned && !locked);
	UT_ASSERT(RelFileLocatorEquals(identity->key.locator, locator));
	extend_recovery_begins++;
	return true;
}

bool
cluster_ko_extend_reserve_record_v3(const ClusterSpaceReservationChange *change, XLogRecPtr lsn)
{
	UT_ASSERT(extend_recovery_live && CritSectionCount == 1 && pinned == 2 && locked == 2);
	UT_ASSERT_EQ(wal_info, XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE);
	UT_ASSERT_EQ(lsn, UINT64_C(0x10000200));
	extend_recovery_records++;
	extend_recovery_record = *change;
	extend_recovery_lsn = lsn;
	return true;
}
static bool ko_reserve_refused, ko_reserve_revoke_on_lock, ko_reserve_revoke_on_flush;
static uint64 ko_reserve_revision;
static unsigned ko_reserve_begins, ko_reserve_checks, buffer_reads;
static bool create_refused, create_scope_live, create_scope_armed;
static bool create_revoke_on_io, create_throw_on_read, create_throw_on_release;
static unsigned create_begins, create_ends, create_aborts, create_scope_effects;
static bool hw_held, fail_hw_lock, throw_reserve_flush;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
static BufferDescPadded descriptors[2];
BufferDescPadded *BufferDescriptors = descriptors;
static bool truncate_owner, drop_owner, deleted_all, expecting_error;
static int reported_level;
static bool expect_publish_guard;
static unsigned publish_guard_assertions;
static unsigned relation_flushes, fork_syncs, invalidations, random_calls;
static unsigned base_buffer_invalidations;
static bool fail_base_invalidation, low_binding_resident;
static int fail_base_sync = -1;
static unsigned shrink_syncs;
static int fail_shrink_sync = -1;
static unsigned space_flushes, space_syncs;
static int fail_space_flush, fail_space_sync;
static PGAlignedBlock written_space[2];
static unsigned space_readbacks;
static bool readback_checksums;
static int readback_fail_block, readback_corrupt_block, readback_corruption;
static PGAlignedBlock before_space_readback[2];
static bool cold_truncate_fixture, cold_truncate_permitted, cold_vm_clear, cold_vm_stale;
static bool cold_main_missing;
static int cold_fork_flags;
static unsigned cold_vm_reads, cold_truncated_forks, cold_synced_forks;
static BlockNumber cold_fsm_size, cold_vm_size;
static const ClusterSpaceRecoveryBatchV1 *cold_batch = (const ClusterSpaceRecoveryBatchV1 *)42;
static bool cold_commit_window, cold_drop_proven;
static unsigned cold_drop_checks;
static bool cold_drop_second_refused;
static bool drop_verify_fixture, post_drop_io, post_drop_throw, post_drop_lose_namespace;
static unsigned post_drop_calls, post_drop_reads;
static uint32 post_drop_forks;
static unsigned final_sync_calls;
static unsigned final_sync_fault;
static bool final_shared_backend = true;
static bool drop_group_fixture;
enum {
	GROUP_OK,
	GROUP_SECOND_SPACE_REMAINS,
	GROUP_SECOND_RESULT_SYNC_FAILS,
	GROUP_FIRST_SPACE_REAPPEARS,
	GROUP_SECOND_DATA_SYNC_FAILS,
	GROUP_WITNESS_PUBLISH_FAILS,
	GROUP_WITNESS_RETIRE_FAILS,
	GROUP_SOURCE_LOST_AFTER_PROBE,
	GROUP_SOURCE_LOST_AFTER_FIRST_UNLINK
};
static unsigned drop_group_fault;
static unsigned drop_open_target;
static bool drop_first_changed;
static bool group_witness_active;
static unsigned group_data_syncs, group_space_unlinks, group_space_mask;
static uint8 group_witness_payload[2 * CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
static bool foreign_drop_fixture, foreign_drop_authorized, foreign_drop_synced;
static unsigned foreign_source_syncs, foreign_source_fault, foreign_proof_refuse_at;
static bool foreign_second_local, foreign_lose_after_delete, foreign_lose_after_proof;

bool
cluster_undo_recovery_cold_origin_authorized_v1(int origin)
{
	return foreign_drop_fixture && foreign_drop_authorized && origin == 1;
}

bool
cluster_undo_recovery_cold_source_sync_v1(int origin)
{
	UT_ASSERT_EQ(origin, 1);
	UT_ASSERT_EQ(post_drop_calls, 0);
	UT_ASSERT_EQ(cold_drop_checks, drop_group_fixture ? 2 : 1);
	foreign_source_syncs++;
	if (foreign_source_fault == 1)
		return false;
	if (foreign_source_fault == 2)
		foreign_drop_authorized = false;
	if (foreign_source_fault == 3)
		have_ref = false;
	if (foreign_source_fault == 4)
		elog(ERROR, "injected foreign source sync ERROR");
	foreign_drop_synced = true;
	return true;
}


/* The real native/SPACE constructors run below. Only their KO lifetime
 * boundary is substituted; the KO suite exercises the actual shared owner. */
bool
cluster_ko_create_begin_v3(RelFileLocator tag, uint64 *serial)
{
	UT_ASSERT(RelFileLocatorEquals(tag, locator) && !locked && !pinned);
	create_begins++;
	*serial = 0;
	if (create_refused || create_scope_live)
		return false;
	create_scope_live = true;
	*serial = 41;
	return true;
}

bool
cluster_undo_recovery_cold_source_synced_v1(int origin)
{
	return cluster_undo_recovery_cold_origin_authorized_v1(origin) && foreign_drop_synced;
}

const ClusterSharedFsOps *
cluster_shared_fs_get_active_ops(void)
{
	static const ClusterSharedFsOps shared_ops = { .id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS };
	static const ClusterSharedFsOps local_ops = { .id = CLUSTER_SHARED_FS_BACKEND_LOCAL };

	return final_shared_backend ? &shared_ops : &local_ops;
}

bool
cluster_shared_fs_sharedfs_sync_drop_result(RelFileLocator target)
{
	UT_ASSERT(target.spcOid == locator.spcOid && target.dbOid == locator.dbOid);
	UT_ASSERT(target.relNumber == locator.relNumber
			  || (drop_group_fixture && target.relNumber == locator.relNumber + 1));
	UT_ASSERT_EQ(post_drop_calls, 1);
	UT_ASSERT(post_drop_reads > 0 && cold_commit_window);
	final_sync_calls++;
	if (drop_group_fixture && target.relNumber == locator.relNumber + 1) {
		if (drop_group_fault == GROUP_SECOND_RESULT_SYNC_FAILS)
			return false;
		if (drop_group_fault == GROUP_FIRST_SPACE_REAPPEARS)
			drop_first_changed = true;
	}
	if (final_sync_fault == 6)
		elog(ERROR, "injected cold DROP sync ERROR");
	if (final_sync_fault == 2)
		have_ref = false;
	if (final_sync_fault == 3)
		cold_commit_window = false;
	if (final_sync_fault == 4)
		post_drop_forks |= 1U << SPACE_FORKNUM;
	return final_sync_fault != 1;
}

bool
cluster_ko_create_current_v3(RelFileLocator tag, uint64 *serial)
{
	UT_ASSERT(RelFileLocatorEquals(tag, locator) && !locked && !pinned);
	*serial = create_scope_live ? 41 : 0;
	return create_scope_live && !create_refused;
}

bool
cluster_ko_create_write_begin_v3(RelFileLocator tag, uint64 serial)
{
	UT_ASSERT(RelFileLocatorEquals(tag, locator) && serial == 41 && !locked && !pinned);
	if (!create_scope_live || create_refused)
		return false;
	create_scope_armed = true;
	return true;
}

bool
cluster_ko_create_end_v3(uint64 serial, bool complete)
{
	UT_ASSERT(serial == 41 && create_scope_live && !locked && !pinned);
	create_ends++;
	if (check_create_birth_on_end) {
		UT_ASSERT_NOT_NULL(native_pending);
		if (native_pending != NULL) {
			UT_ASSERT_EQ(native_pending->shared_create.create_serial, serial);
			UT_ASSERT_EQ(native_pending->shared_create.identity.state, CLUSTER_SPACE_IDENTITY_LIVE);
			UT_ASSERT(RelFileLocatorEquals(native_pending->shared_create.identity.key.locator,
										  locator));
		}
	}
	if (create_refused || (create_scope_armed && !complete))
		return false;
	create_scope_live = create_scope_armed = false;
	return true;
}

void
cluster_ko_create_abort_v3(uint64 serial)
{
	if (serial == 0)
		return;
	UT_ASSERT(serial == 41 && create_scope_live);
	create_aborts++;
}

bool
cluster_cold_replay_window_active_v1(void)
{
	return cold_commit_window;
}
bool
cluster_space_recovery_cold_drop_already_v1(const ClusterSpaceIdentityKey *key,
											const ClusterSpaceRecoveryInput *input,
											const ClusterSpaceColdSourceV1 *source)
{
	ClusterSpaceStructureChange drop;
	unsigned target = cold_drop_checks % ((drop_group_fixture || cold_drop_second_refused) ? 2 : 1);
	UT_ASSERT(key->locator.spcOid == locator.spcOid && key->locator.dbOid == locator.dbOid
			  && key->locator.relNumber == locator.relNumber + target);
	UT_ASSERT_EQ(key->database_incarnation, 2);
	UT_ASSERT_EQ(source->origin_thread, foreign_drop_fixture ? 2 : 1);
	UT_ASSERT_EQ(source->end_rec_ptr, UINT64_C(0x10000300));
	UT_ASSERT(cluster_space_structure_wal_decode(input->data, input->length, &drop));
	UT_ASSERT_EQ(drop.identity.action, CLUSTER_SPACE_WAL_TOMBSTONE);
	UT_ASSERT_EQ(pinned | locked, 0);
	cold_drop_checks++;
	if (foreign_lose_after_proof && cold_drop_checks == 2 * (drop_group_fixture ? 2 : 1))
		foreign_drop_authorized = false;
	return cold_drop_proven && !(cold_drop_second_refused && cold_drop_checks == 2)
		   && !(foreign_proof_refuse_at != 0 && cold_drop_checks == foreign_proof_refuse_at);
}
static PGPROC proc;
PGPROC *MyProc = &proc;
XLogRecPtr XactLastRecEnd;
int MyXactFlags;
bool cluster_smart_fusion = false;
static unsigned native_commits, commit_decisions;
static bool plain_commit_emitter;
static bool forceSyncCommit;
/* This native commit fixture owns SPACE only; TT durability has its own
 * real-owner tests. An unexpected staged TT write must not silently pass. */
static void
cluster_tt_local_commit_durable_apply(XLogRecPtr commit_lsn)
{
	UT_ASSERT(false);
}
int synchronous_commit = SYNCHRONOUS_COMMIT_OFF;
Oid MyDatabaseId = 5, MyDatabaseTableSpace = DEFAULTTABLESPACE_OID;
RepOriginId replorigin_session_origin = InvalidRepOriginId;
XLogRecPtr replorigin_session_origin_lsn;
TimestampTz replorigin_session_origin_timestamp;

/* The two real native commit critical-region fragments below retain their
 * WAL/decision/checkpoint ordering. Profiling and unrelated observers are
 * boundaries; the SPACE owner is the real linked product implementation. */
#define cluster_xp_begin(scope, bucket) ((void)(scope))
#define cluster_xp_end(scope) ((void)(scope))
void
cluster_backup_pending_commit_exit(void)
{}
bool
cluster_scn_durable_pending_fill_lsn(SCN scn, XLogRecPtr lsn)
{
	abort();
}
void
cluster_sf_publish_origin_durable_lsn(void)
{
	abort();
}
bool
cluster_scn_pending_commit_clear(SCN scn)
{
	return true;
}
XLogRecPtr
cluster_adg_emit_thread_barrier(void)
{
	abort();
}
bool
cluster_scn_durable_pending_discharge_scn(SCN scn)
{
	abort();
}
TimestampTz
GetCurrentTransactionStopTimestamp(void)
{
	return 1;
}
void
XLogSetAsyncXactLSN(XLogRecPtr lsn)
{
	abort();
}
void
TransactionIdAsyncCommitTree(TransactionId xid, int count, TransactionId *children, XLogRecPtr lsn)
{
	abort();
}
void
TransactionIdCommitTree(TransactionId xid, int count, TransactionId *children)
{
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(native_commits, 1);
	UT_ASSERT_EQ(dirty_calls, 0);
	UT_ASSERT_EQ(CritSectionCount, 1);
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 17);
	commit_decisions++;
}

#undef CLUSTER_INJECTION_POINT
#define CLUSTER_INJECTION_POINT(name) ((void)0)
#include "test_cluster_space_commit_emit.inc"

void
XLogSetRecordFlags(uint8 flags)
{
	UT_ASSERT_EQ(flags, XLOG_INCLUDE_ORIGIN);
}

void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

bool
cluster_hw_lock(const ClusterResId *resid, HwLock *lock)
{
	ClusterResId expected;

	UT_ASSERT(!hw_held);
	cluster_hw_resid_encode(locator, MAIN_FORKNUM, &expected);
	UT_ASSERT(memcmp(resid, &expected, sizeof(expected)) == 0);
	memset(lock, 0, sizeof(*lock));
	if (fail_hw_lock)
		return false;
	lock->req.resid = *resid;
	lock->req.lockmode = ExclusiveLock;
	lock->held = lock->coordinated = hw_held = true;
	return true;
}

void
cluster_hw_unlock(HwLock *lock)
{
	UT_ASSERT(hw_held && lock->held);
	lock->held = lock->coordinated = hw_held = false;
}

/* Exact KO boundary; buffer/WAL effects below remain the native producer.
 * The lock/flush fixtures can invalidate an already sampled revision. */
bool
cluster_ko_peer_current_begin_v3(RelFileLocator tag, ForkNumber fork, BlockNumber block,
								 ClusterKoCurrentAdmissionV3 *out)
{
	UT_ASSERT(reserve_owner && !pinned && !locked);
	UT_ASSERT(RelFileLocatorEquals(tag, locator));
	UT_ASSERT_EQ(fork, SPACE_FORKNUM);
	UT_ASSERT_EQ(block, CLUSTER_SPACE_RESERVATION_BLOCK);
	ko_reserve_begins++;
	if (ko_reserve_refused)
		return false;
	memset(out, 0, sizeof(*out));
	out->target.locator = tag;
	out->target.fork = fork;
	out->target.block = block;
	out->target.revision = ko_reserve_revision;
	return true;
}

bool
cluster_ko_peer_current_valid_v3(const ClusterKoCurrentAdmissionV3 *admission,
								 RelFileLocator tag, ForkNumber fork, BlockNumber block)
{
	UT_ASSERT(reserve_owner && pinned == 2 && locked == 2 && CritSectionCount == 0);
	UT_ASSERT(RelFileLocatorEquals(tag, locator));
	UT_ASSERT(RelFileLocatorEquals(admission->target.locator, tag));
	UT_ASSERT_EQ(fork, SPACE_FORKNUM);
	UT_ASSERT_EQ(block, CLUSTER_SPACE_RESERVATION_BLOCK);
	UT_ASSERT_EQ(admission->target.fork, fork);
	UT_ASSERT_EQ(admission->target.block, block);
	ko_reserve_checks++;
	return admission->target.revision == ko_reserve_revision;
}

bool
cluster_bufmgr_pcm_x_content_holder_write_permitted(BufferDesc *buffer)
{
	UT_ASSERT(reserve_owner);
	if (!truncate_owner) {
		UT_ASSERT(buffer == GetBufferDescriptor(1));
		UT_ASSERT(locked == 2 || (recovering && locked == 3));
	} else
		UT_ASSERT(locked & (1 << buffer->buf_id));
	return writer_allowed;
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	if (expect_publish_guard) {
		publish_guard_assertions++;
		pg_re_throw();
	}
	printf("# Unexpected assertion: %s at %s:%d\n", condition, file, line);
	abort();
}

bool
pg_strong_random(void *bytes, size_t len)
{
	memset(bytes, 0x45 + random_calls++, len);
	return true;
}

uint64
rf_page_mutation_token_next(void)
{
	return next_token++;
}

bool
cluster_wal_thread_current_v2_ref(ClusterWalSourceRef *out)
{
	current_ref_reads++;
	*out = ref;
	return have_ref && !reject_current_ref;
}

bool
cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	restart_ref_reads++;
	*out = ref;
	return have_ref;
}

ClusterPageWalCaptureResultV1
cluster_page_wal_capture_space_v1(Buffer buffer, const ClusterSpaceIdentityKey *key, XLogRecPtr end)
{
	UT_ASSERT(buffer >= 1 && buffer <= 2);
	UT_ASSERT(CritSectionCount > 0 && !recovering);
	UT_ASSERT((locked & (1 << (buffer - 1))) != 0);
	UT_ASSERT(RelFileLocatorEquals(key->locator, locator));
	UT_ASSERT_EQ(PageGetLSN(pages[buffer - 1].data), end);
	UT_ASSERT(((PageHeader)pages[buffer - 1].data)->pd_block_scn != 0);
	capture_calls++;
	return capture_result;
}

bool
cluster_page_wal_forget_v1(Buffer buffer)
{
	UT_ASSERT(buffer >= 1 && buffer <= 2 && (locked & (1 << (buffer - 1))) != 0);
	forget_calls++;
	return true;
}

bool
cluster_page_wal_read_v1(Buffer buffer, const ClusterSpaceIdentity *identity,
						 ClusterPageWalBindingV1 *out)
{
	ClusterSpaceIdentity actual;
	uint64 token;
	ClusterPageWalBindingV1 value = { 0 };
	UT_ASSERT_EQ(buffer, 1);
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(space_readbacks, 2);
	observation_reads++;
	if (capture_result != CLUSTER_PAGE_WAL_CAPTURED)
		return false;
	UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
												 &identity->key, &actual, &token));
	UT_ASSERT_EQ(actual.sequence, identity->sequence);
	UT_ASSERT_EQ(actual.operation, identity->operation);
	UT_ASSERT_EQ(actual.state, identity->state);
	UT_ASSERT(memcmp(actual.incarnation, identity->incarnation, 16) == 0);
	value.source = ref;
	value.identity.system_identifier = identity->key.system_identifier;
	memcpy(value.identity.storage_uuid, identity->key.storage_uuid, 16);
	value.identity.locator = identity->key.locator;
	value.identity.forknum = SPACE_FORKNUM;
	memcpy(value.version.segment_incarnation, identity->incarnation, 16);
	value.version.mutation_token = token;
	value.record_end = PageGetLSN(page.data);
	value.record_start = value.record_end - 0x100;
	value.record_crc = 7;
	value.rmid = drop_owner ? RM_XACT_ID : RM_SMGR_ID;
	value.info = wal_info;
	if (observation_fault == 3 && observation_reads == 2)
		value.record_crc++;
	*out = value;
	return true;
}

bool
cluster_page_wal_flush_source_v1(const ClusterPageWalBindingV1 *binding,
								 ClusterPageWalBindingV1 *out)
{
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(space_readbacks, 2);
	UT_ASSERT_EQ(binding->record_end, PageGetLSN(page.data));
	if (observation_fault == 2)
		return false;
	*out = *binding;
	out->flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	return true;
}

bool
cluster_ko_shared_observe_space_v2(ClusterKoCompletionV2 *completion,
								   const ClusterPageWalBindingV1 *binding, const void *wal,
								   Size length)
{
	ClusterSpaceStructureChange change;
	UT_ASSERT(completion == (ClusterKoCompletionV2 *)&ko_handle);
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(space_readbacks, 2);
	UT_ASSERT_EQ(space_syncs, 1);
	UT_ASSERT_EQ(unlink_calls, 0); /* SPACE completion is not an unlink result. */
	UT_ASSERT(cluster_space_structure_wal_decode(wal, length, &change));
	UT_ASSERT_EQ(binding->record_end, PageGetLSN(page.data));
	UT_ASSERT_EQ(binding->version.mutation_token, change.identity.result_token);
	UT_ASSERT_EQ(binding->flags, CLUSTER_PAGE_WAL_NATIVE_FLUSHED);
	UT_ASSERT(memcmp(binding->version.segment_incarnation, change.identity.result.incarnation, 16)
			  == 0);
	space_observe_calls++;
	if (observation_fault == 4)
		return false;
	space_observations++;
	return true;
}

bool
cluster_ko_shared_observe_truncate_v2(ClusterKoCompletionV2 *completion)
{
	UT_ASSERT(completion == (ClusterKoCompletionV2 *)&ko_handle);
	UT_ASSERT(truncate_owner && !drop_owner);
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(space_observations, 1);
	UT_ASSERT_EQ(space_readbacks, 2);
	UT_ASSERT_EQ(relation_flushes, 1);
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT_EQ(shrink_syncs, auxiliary_forks ? 3 : 1);
	UT_ASSERT_EQ(main_blocks, 4);
	truncate_observations++;
	return true;
}

bool
RecoveryInProgress(void)
{
	return recovering;
}

int
cluster_smgr_which_for(RelFileLocator tag, BackendId backend)
{
	if (backend != InvalidBackendId || tag.spcOid != locator.spcOid || tag.dbOid != locator.dbOid
		|| (tag.relNumber != locator.relNumber
			&& !((cold_drop_second_refused || drop_group_fixture)
				 && tag.relNumber == locator.relNumber + 1)))
		abort();
	return shared && !(foreign_second_local && tag.relNumber == locator.relNumber + 1) ? 1 : 0;
}

SMgrRelation
smgropen(RelFileLocator tag, BackendId backend)
{
	if ((!RelFileLocatorEquals(tag, locator)
		 && !(drop_group_fixture && tag.spcOid == locator.spcOid && tag.dbOid == locator.dbOid
			  && tag.relNumber == locator.relNumber + 1))
		|| backend != InvalidBackendId)
		abort();
	drop_open_target = tag.relNumber - locator.relNumber;
	io_calls++;
	return &storage;
}

bool
smgrexists(SMgrRelation rel, ForkNumber forknum)
{
	if (rel != &storage)
		abort();
	if (post_drop_io) {
		UT_ASSERT(forknum >= MAIN_FORKNUM && forknum <= MAX_FORKNUM);
		post_drop_reads++;
		if (post_drop_throw)
			elog(ERROR, "injected post-unlink read failure");
		if (forknum == SPACE_FORKNUM
			&& ((group_space_mask & (1U << drop_open_target))
				|| (drop_first_changed && drop_open_target == 0)))
			return true;
		return (post_drop_forks & (1U << forknum)) != 0;
	}
	if (deleted_all)
		return false;
	if ((recovering || truncate_owner)
		&& (forknum == FSM_FORKNUM || forknum == VISIBILITYMAP_FORKNUM))
		return auxiliary_forks;
	if ((truncate_owner || recovering) && forknum == MAIN_FORKNUM)
		return !cold_main_missing;
	if (forknum != SPACE_FORKNUM)
		abort();
	return exists;
}

void
smgrcreate(SMgrRelation rel, ForkNumber forknum, bool is_redo)
{
	if (rel != &storage || is_redo != recovering)
		abort();
	if (create_scope_live && create_scope_armed)
		create_scope_effects++;
	if (create_revoke_on_io)
		create_refused = true;
	if (forknum == MAIN_FORKNUM && (native_owner || recovering)) {
		main_create_calls++;
		return;
	}
	if (forknum != SPACE_FORKNUM || (native_owner && !delete_registered))
		abort();
	create_calls++;
	exists = true;
}

BlockNumber
smgrnblocks(SMgrRelation rel, ForkNumber forknum)
{
	if (rel != &storage)
		abort();
	if (post_drop_io && forknum == MAIN_FORKNUM) {
		if (rel->smgr_cached_nblocks[forknum] != InvalidBlockNumber)
			return rel->smgr_cached_nblocks[forknum];
		rel->smgr_cached_nblocks[forknum] = main_blocks;
		return main_blocks;
	}
	if ((recovering || truncate_owner) && forknum == MAIN_FORKNUM)
		return main_blocks;
	if ((recovering || truncate_owner) && auxiliary_forks && forknum == FSM_FORKNUM)
		return cold_fsm_size;
	if ((recovering || truncate_owner) && auxiliary_forks && forknum == VISIBILITYMAP_FORKNUM)
		return cold_vm_size;
	if (forknum != SPACE_FORKNUM)
		abort();
	return blocks;
}

void
XLogFlush(XLogRecPtr lsn)
{
	if (drop_verify_fixture) {
		UT_ASSERT_EQ(lsn, UINT64_C(0x10000300));
		UT_ASSERT_EQ(pinned | locked, 0);
		UT_ASSERT_EQ(post_drop_calls, 0);
		flush_calls++;
		return;
	}
	if (drop_owner) {
		UT_ASSERT_EQ(lsn, UINT64_C(0x10000300));
		UT_ASSERT_EQ(CritSectionCount, recovering ? 0 : 1);
		/* COMMIT consumes the private record even when its SPACE references
		 * are detached. Physical publication still requires both locked pages. */
		UT_ASSERT((pinned == 0 && locked == 0) || (pinned == 3 && locked == 3));
		flush_calls++;
		return;
	}
	if (truncate_owner) {
		UT_ASSERT_EQ(lsn, UINT64_C(0x10000200));
		UT_ASSERT_EQ(CritSectionCount, 1);
		flush_calls++;
		return;
	}
	if (reserve_owner) {
		if (recovering || lsn != UINT64_C(0x10000200) || locked != 2 || CritSectionCount != 0)
			abort();
		flush_calls++;
		if (throw_reserve_flush)
			pg_re_throw();
		if (revoke_on_flush)
			writer_allowed = false;
		if (ko_reserve_revoke_on_flush)
			ko_reserve_revision++;
		return;
	}
	if (!recovering || lsn != UINT64_C(0x20000200) || locked != 3)
		abort();
	flush_calls++;
}

bool
XLogGetLastInsertRecord(XLogRecPtr end, XLogRecPtr *start, XLogRecord *record)
{
	if (commit_attribution_missing || !drop_owner || wal_calls == 0
		|| end != UINT64_C(0x10000300))
		return false;
	memset(record, 0, sizeof(*record));
	record->xl_rmid = RM_XACT_ID;
	record->xl_info = wal_info;
	record->xl_crc = 7;
	*start = end - 0x100;
	return true;
}

bool
XLogNeedsFlush(XLogRecPtr lsn)
{
	UT_ASSERT(drop_owner && lsn == UINT64_C(0x10000300));
	return flush_calls == 0;
}

void
XLogTruncateRelation(RelFileLocator tag, ForkNumber forknum, BlockNumber count)
{
	if (!RelFileLocatorEquals(tag, locator) || forknum != MAIN_FORKNUM || count != 4)
		abort();
}

void
smgrclearowner(SMgrRelation *owner, SMgrRelation rel)
{
	if (rel != &storage || owner != &fake_relation->rd_smgr)
		abort();
	*owner = NULL;
	rel->smgr_owner = NULL;
}
void
smgrsetowner(SMgrRelation *owner, SMgrRelation rel)
{
	UT_ASSERT(rel == &storage);
	*owner = rel;
	rel->smgr_owner = owner;
}

BlockNumber
FreeSpaceMapPrepareTruncateRel(Relation rel, BlockNumber count)
{
	if (rel != fake_relation || count != 4 || !auxiliary_forks
		|| !RelFileLocatorEquals(rel->rd_locator, locator)
		|| rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
		abort();
	if (cold_truncate_fixture && cold_fsm_size <= 1)
		return InvalidBlockNumber;
	return 1;
}
BlockNumber
visibilitymap_prepare_truncate(Relation rel, BlockNumber count)
{
	if (rel != fake_relation || count != 4 || !auxiliary_forks)
		abort();
	return 1;
}
bool
visibilitymap_prepare_cold_truncate(Relation rel, BlockNumber count, BlockNumber *out)
{
	UT_ASSERT(cold_truncate_fixture && rel == fake_relation && count == 4);
	UT_ASSERT_EQ(truncate_calls, 0);
	cold_vm_reads++;
	if (cold_vm_stale)
		cold_truncate_permitted = false;
	if (!cold_vm_clear)
		return false;
	*out = auxiliary_forks ? 1 : InvalidBlockNumber;
	return true;
}
bool
cluster_space_recovery_truncate_permitted_v1(const ClusterSpaceRecoveryBatchV1 *batch,
											 const xl_smgr_truncate *truncate)
{
	return cold_truncate_fixture && cold_truncate_permitted && batch == cold_batch && recovering
		   && locked == 3 && pinned == 3 && truncate != NULL
		   && RelFileLocatorEquals(truncate->rlocator, locator)
		   && truncate->flags == cold_fork_flags && truncate->blkno == 4;
}
void
FreeSpaceMapVacuumRange(Relation rel, BlockNumber start, BlockNumber end)
{
	if (rel != fake_relation || start != 4 || end != InvalidBlockNumber || !auxiliary_forks
		|| truncate_calls == 0)
		abort();
	fsm_vacuums++;
}

void
smgrtruncate2(SMgrRelation rel, ForkNumber *forks, int nforks, BlockNumber *oldblocks,
			  BlockNumber *newblocks)
{
	if (cold_truncate_fixture) {
		unsigned expected = 0;

		UT_ASSERT(rel == &storage && locked == 3 && pinned == 3);
		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT_EQ(flush_calls, 0);
		if ((cold_fork_flags & SMGR_TRUNCATE_HEAP) && main_blocks > 4)
			expected |= 1 << MAIN_FORKNUM;
		if (auxiliary_forks && (cold_fork_flags & SMGR_TRUNCATE_FSM) && cold_fsm_size > 1)
			expected |= 1 << FSM_FORKNUM;
		if (auxiliary_forks && (cold_fork_flags & SMGR_TRUNCATE_VM) && cold_vm_size > 1)
			expected |= 1 << VISIBILITYMAP_FORKNUM;
		for (int i = 0; i < nforks; i++) {
			BlockNumber *size = forks[i] == MAIN_FORKNUM  ? &main_blocks
								: forks[i] == FSM_FORKNUM ? &cold_fsm_size
														  : &cold_vm_size;

			UT_ASSERT(forks[i] >= MAIN_FORKNUM && forks[i] <= VISIBILITYMAP_FORKNUM);
			UT_ASSERT((cold_truncated_forks & (1 << forks[i])) == 0);
			UT_ASSERT_EQ(oldblocks[i], *size);
			UT_ASSERT_EQ(newblocks[i], forks[i] == MAIN_FORKNUM ? 4 : 1);
			UT_ASSERT(newblocks[i] < oldblocks[i]);
			cold_truncated_forks |= 1 << forks[i];
			*size = newblocks[i];
		}
		UT_ASSERT_EQ(cold_truncated_forks, expected);
		truncate_calls++;
		return;
	}
	if (rel != &storage || nforks != (auxiliary_forks ? 3 : 1) || forks[0] != MAIN_FORKNUM
		|| (!truncate_owner && (locked != 3 || pinned != 3)) || CritSectionCount == 0
		|| flush_calls != (cold_truncate_fixture ? 0 : truncate_calls + 1)
		|| oldblocks[0] != main_blocks
		|| newblocks[0]
			   != (recovering && cluster_shared_config && shared ? Min(main_blocks, 4) : 4))
		abort();
	if (auxiliary_forks
		&& (forks[1] != FSM_FORKNUM || forks[2] != VISIBILITYMAP_FORKNUM || oldblocks[1] != 8
			|| oldblocks[2] != 3 || newblocks[1] != 1 || newblocks[2] != 1))
		abort();
	main_blocks = newblocks[0];
	truncate_calls++;
}

Buffer
ReadBufferWithoutRelcache(RelFileLocator tag, ForkNumber forknum, BlockNumber block,
						  ReadBufferMode mode, BufferAccessStrategy strategy, bool permanent)
{
	if (!RelFileLocatorEquals(tag, locator) || forknum != SPACE_FORKNUM || strategy != NULL
		|| !permanent)
		abort();
	if (drop_resume_read_error >= 0 && (BlockNumber)drop_resume_read_error == block)
		pg_re_throw();
	if (block == P_NEW) {
		if (create_throw_on_read)
			pg_re_throw();
		if (blocks > 1 || mode != RBM_ZERO_AND_LOCK)
			abort();
		block = blocks++;
		locked |= 1 << block;
	} else if (block > 1 || block >= blocks || mode != RBM_NORMAL)
		abort();
	if (pinned & (1 << block))
		abort();
	buffer_reads++;
	pinned |= 1 << block;
	if (ko_drop_write_revoke_on_read)
		ko_drop_write_allowed = false;
	return block + 1;
}

BlockNumber
BufferGetBlockNumber(Buffer buffer)
{
	if (buffer < 1 || buffer > 2 || !(pinned & (1 << (buffer - 1))))
		abort();
	return buffer - 1;
}

void
LockBuffer(Buffer buffer, int mode)
{
	if (buffer < 1 || buffer > 2 || !(pinned & (1 << (buffer - 1)))
		|| (locked & (1 << (buffer - 1)))
		|| (mode != BUFFER_LOCK_EXCLUSIVE && mode != BUFFER_LOCK_SHARE))
		abort();
	if (mode == BUFFER_LOCK_SHARE)
		shared_identity_locks++;
	locked |= 1 << (buffer - 1);
	if (reserve_owner && ko_reserve_revoke_on_lock)
		ko_reserve_revision++;
}

bool
ClusterLockBufferExclusiveRetryAware(Buffer buffer)
{
	maintenance_identity_locks++;
	if (refuse_maintenance_lock)
		return false;
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	return true;
}

void
ReleaseBuffer(Buffer buffer)
{
	if (buffer < 1 || buffer > 2 || !(pinned & (1 << (buffer - 1)))
		|| (locked & (1 << (buffer - 1))))
		abort();
	pinned &= ~(1 << (buffer - 1));
	release_calls++;
}

void
UnlockReleaseBuffer(Buffer buffer)
{
	if (buffer < 1 || buffer > 2 || !(pinned & (1 << (buffer - 1)))
		|| !(locked & (1 << (buffer - 1))) || CritSectionCount != 0)
		abort();
	pinned &= ~(1 << (buffer - 1));
	locked &= ~(1 << (buffer - 1));
	release_calls++;
	if (create_throw_on_release) {
		create_throw_on_release = false;
		pg_re_throw();
	}
}

void
MarkBufferDirty(Buffer buffer)
{
	if (buffer < 1 || buffer > 2 || !(pinned & (1 << (buffer - 1)))
		|| !(locked & (1 << (buffer - 1))) || CritSectionCount != 1
		|| (buffer == 1 ? !cluster_space_identity_page_valid(page.data, BLCKSZ)
						: !cluster_space_reservation_page_valid(pages[1].data, BLCKSZ)))
		abort();
	if (drop_owner && !recovering)
		UT_ASSERT_EQ(flush_calls, 1);
	dirty_calls++;
}

void
XLogBeginInsert(void)
{
	if (drop_owner)
		commit_len = 0;
	if (truncate_owner) {
		UT_ASSERT_EQ(CritSectionCount, 1);
		return;
	}
	if ((!locked && !native_owner) || CritSectionCount != 0)
		abort();
}

void
XLogRegisterData(char *bytes, uint32 len)
{
	if (drop_owner) {
		UT_ASSERT_EQ(CritSectionCount, 1);
		if (len > sizeof(commit_bytes) - commit_len)
			abort();
		memcpy(commit_bytes + commit_len, bytes, len);
		commit_len += len;
		return;
	}
	registered_len = len;
	if (native_owner && len == sizeof(xl_smgr_create) && CritSectionCount == 0)
		return;
	if (truncate_owner && len == sizeof(xl_smgr_truncate)) {
		memcpy(wal_bytes, bytes, len);
		return;
	}
	if ((len != sizeof(wal_bytes) && len != CLUSTER_SPACE_WAL_BYTES
		 && len != CLUSTER_SPACE_RESERVATION_WAL_BYTES)
		|| CritSectionCount != 1)
		abort();
	memcpy(wal_bytes, bytes, len);
}

XLogRecPtr
XLogInsert(RmgrId rmid, uint8 info)
{
	ClusterSpaceWalChange change;
	ClusterSpaceStructureChange pair;
	ClusterSpaceIdentity id;
	ClusterSpaceReservation reservation;
	uint64 token;

	if (drop_owner) {
		xl_xact_parsed_commit parsed;

		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT(MyProc->delayChkptFlags & DELAY_CHKPT_START);
		UT_ASSERT_EQ(rmid, RM_XACT_ID);
		if (plain_commit_emitter) {
			wal_info = info;
			wal_calls++;
			return XactLastRecEnd = UINT64_C(0x10000300);
		}
		UT_ASSERT_EQ(info, XLOG_XACT_COMMIT | XLOG_XACT_HAS_INFO | XLR_SPECIAL_REL_UPDATE);
		UT_ASSERT((pinned == 0 && locked == 0) || (pinned == 3 && locked == 3));
		UT_ASSERT_EQ(dirty_calls, 0);
		UT_ASSERT(ParseCommitRecord(info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		UT_ASSERT_EQ(parsed.nspace_drops, 1);
		UT_ASSERT(RelFileLocatorEquals(parsed.xlocators[0], locator));
		UT_ASSERT(cluster_space_structure_wal_decode(parsed.space_drops,
													 CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &pair));
		memcpy(wal_bytes, parsed.space_drops, sizeof(wal_bytes));
		registered_len = sizeof(wal_bytes);
		UT_ASSERT_EQ(pair.identity.action, CLUSTER_SPACE_WAL_TOMBSTONE);
		UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, pair.identity.before_token);
		UT_ASSERT_EQ(((PageHeader)pages[1].data)->pd_block_scn, pair.reservation.before_token);
		wal_info = info;
		wal_calls++;
		native_commits++;
		return XactLastRecEnd = UINT64_C(0x10000300);
	}
	if (truncate_owner) {
		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT_EQ(rmid, RM_SMGR_ID);
		if (info == (XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE)) {
			UT_ASSERT_EQ(locked, 3);
			UT_ASSERT_EQ(relation_flushes, 1);
			UT_ASSERT(fork_syncs >= 2);
			UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, registered_len, &pair));
			UT_ASSERT_EQ(pair.identity.action, CLUSTER_SPACE_WAL_TRUNCATE);
			/* Both buffers are selected for checkpoint, but retain before
			 * until the original physical shrink has completed. */
			UT_ASSERT_EQ(dirty_calls, 2);
			UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, pair.identity.before_token);
			UT_ASSERT_EQ(((PageHeader)pages[1].data)->pd_block_scn, pair.reservation.before_token);
		}
		wal_calls++;
		wal_info = info;
		return UINT64_C(0x10000200);
	}
	if (native_owner && info == (XLOG_SMGR_CREATE | XLR_SPECIAL_REL_UPDATE)
		&& registered_len == sizeof(xl_smgr_create) && rmid == RM_SMGR_ID)
		return UINT64_C(0x10000100);
	if (reserve_owner && info == (XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE)) {
		ClusterSpaceReservationChange advance;

		if (rmid != RM_SMGR_ID || CritSectionCount != 1
			|| registered_len != CLUSTER_SPACE_RESERVATION_WAL_BYTES
			|| !cluster_space_reservation_wal_decode(wal_bytes, registered_len, &advance)
			|| !cluster_space_reservation_page_decode(pages[1].data, BLCKSZ, SPACE_FORKNUM, 1,
													  &advance.result.identity.key, &reservation,
													  &token)
			|| advance.action != CLUSTER_SPACE_RESERVATION_ADVANCE || token != advance.result_token
			|| reservation.next_block != advance.result.next_block)
			abort();
		wal_calls++;
		wal_info = info;
		return UINT64_C(0x10000200);
	}
	if (rmid != RM_SMGR_ID || CritSectionCount != 1
		|| !cluster_space_wal_decode(wal_bytes, CLUSTER_SPACE_WAL_BYTES, &change)
		|| !cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
											   &change.result.key, &id, &token)
		|| token != change.result_token)
		abort();
	if (registered_len == CLUSTER_SPACE_STRUCTURE_WAL_BYTES
		&& (!cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &pair)
			|| !cluster_space_reservation_page_decode(pages[1].data, BLCKSZ, SPACE_FORKNUM, 1,
													  &change.result.key, &reservation, &token)
			|| token != change.result_token || reservation.next_block != 0))
		abort();
	wal_calls++;
	wal_info = info;
	return UINT64_C(0x10000200);
}

/* Native relation-create/pending-delete ownership is real; only memory,
 * external storage, and unused wal_level=minimal hash boundaries are faked. */
bool
IsInParallelMode(void)
{
	return false;
}
bool
IsSubTransaction(void)
{
	return nest_level > 1;
}
int
GetCurrentTransactionNestLevel(void)
{
	return nest_level;
}

/* Execute the actual native transaction gates against explicit backend state.
 * Only the state carrier is a fixture; no policy verdict is substituted. */
#include "test_cluster_storage_xact_types.inc"
typedef struct StorageGateTransactionState
{
	TBlockState blockState;
} *TransactionState;
static struct StorageGateTransactionState storage_gate_xact = {TBLOCK_STARTED};
static TransactionState CurrentTransactionState = &storage_gate_xact;
#include "test_cluster_storage_xact_gate.inc"

void *
MemoryContextAlloc(MemoryContext context, Size size)
{
	if (drop_owner && recovering && context == TopMemoryContext)
		return malloc(size);
	if (context != TopMemoryContext || !native_owner)
		abort();
	delete_registered = true;
	UT_ASSERT_EQ(size, sizeof(PendingRelDelete));
	native_pending = malloc(size);
	return native_pending;
}
void *
palloc(Size size)
{
	return malloc(size);
}
void *
palloc0(Size size)
{
	/* Real CreateFakeRelcacheEntry calls this boundary. Model a normal
	 * recovery memory context, which disallows allocation in a critical
	 * section, rather than masking the native allocation with a static rel. */
	UT_ASSERT_EQ(CritSectionCount, 0);
	if (truncate_owner && fake_relation != NULL)
		return calloc(1, size);
	if (fake_relation != NULL || size < sizeof(RelationData))
		abort();
	fake_relation = calloc(1, size);
	fake_allocations++;
	return fake_relation;
}
void *
repalloc(void *ptr, Size size)
{
	return realloc(ptr, size);
}
void
pfree(void *ptr)
{
	if (ptr == fake_relation) {
		fake_frees++;
		fake_relation = NULL;
	}
	free(ptr);
}
HTAB *
hash_create(const char *name, long count, const HASHCTL *info, int flags)
{
	(void)name;
	(void)count;
	(void)info;
	(void)flags;
	abort();
}
void *
hash_search(HTAB *hash, const void *key, HASHACTION action, bool *found)
{
	(void)hash;
	(void)key;
	(void)action;
	(void)found;
	abort();
}
void
hash_seq_init(HASH_SEQ_STATUS *status, HTAB *hash)
{
	abort();
}
void *
hash_seq_search(HASH_SEQ_STATUS *status)
{
	abort();
}
void
smgrdounlinkall(SMgrRelation *rels, int count, SmgrUnlinkMode mode)
{
	if (count != 1 || rels[0] != &storage || mode != SMGR_UNLINK_NORMAL || !delete_registered)
		abort();
	if (abort_writeback_watch)
		UT_ASSERT_EQ(abort_writeback_calls, 1);
	if (drop_owner) {
		UT_ASSERT_EQ(commit_decisions, 1);
		UT_ASSERT_EQ(space_flushes, 2);
		UT_ASSERT_EQ(space_syncs, 1);
		UT_ASSERT_EQ(space_readbacks, 2);
		UT_ASSERT_EQ(locked | pinned | CritSectionCount | MyProc->delayChkptFlags, 0);
		UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 18);
		UT_ASSERT_EQ(PageGetLSN(page.data), UINT64_C(0x10000300));
	}
	unlink_calls++;
}
void
smgrrelease(SMgrRelation rel)
{
	if (rel != &storage)
		abort();
	for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++)
		rel->smgr_cached_nblocks[fork] = InvalidBlockNumber;
}

void
smgrclose(SMgrRelation rel)
{
	if (rel != &storage)
		abort();
	if (rel->smgr_owner != NULL)
		*rel->smgr_owner = NULL;
}
void
cluster_ko_flush_and_wait_ack(RelFileLocator tag, char persistence)
{
	if (!RelFileLocatorEquals(tag, locator) || persistence != RELPERSISTENCE_PERMANENT)
		abort();
	ko_calls++;
	if (cluster_shared_config) {
		ClusterSpaceIdentity identity;
		uint64 token;
		memset(&ko_key, 0, sizeof(ko_key));
		ko_key.locator = tag;
		ko_key.system_identifier = ref.claim.identity.system_identifier;
		ko_key.database_incarnation = ref.claim.database_incarnation;
		memcpy(ko_key.storage_uuid, ref.claim.identity.storage_uuid, 16);
		ko_pending = cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
														&ko_key, &identity, &token);
		if (ko_pending) {
			memcpy(ko_incarnation, identity.incarnation, 16);
			ko_old_identity = identity;
		}
	}
}

/* KO is an explicit boundary of this native storage fixture. */
void
cluster_ko_flush_and_wait_ack_relation(Relation rel, char persistence, uint16 operation)
{
	UT_ASSERT(operation == CLUSTER_KO_SHARED_V3_OPERATION_DROP
			  || operation == CLUSTER_KO_SHARED_V3_OPERATION_TRUNCATE
			  || operation == CLUSTER_KO_SHARED_V3_OPERATION_REWRITE_OLD);
	cluster_ko_flush_and_wait_ack(rel->rd_locator, persistence);
}

bool
cluster_ko_shared_claim_v2(const ClusterSpaceIdentityKey *key, const uint8 incarnation[16],
						   ClusterKoCompletionV2 **out)
{
	ko_claims++;
	UT_ASSERT(CritSectionCount == 0);
	UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls + unlink_calls, 0);
	if (!ko_pending || ko_claim_unavailable || key == NULL || incarnation == NULL || out == NULL
		|| *out != NULL || !RelFileLocatorEquals(key->locator, ko_key.locator)
		|| key->system_identifier != ko_key.system_identifier
		|| key->database_incarnation != ko_key.database_incarnation
		|| memcmp(key->storage_uuid, ko_key.storage_uuid, 16) != 0
		|| memcmp(incarnation, ko_incarnation, 16) != 0)
		return false;
	ko_pending = false;
	*out = (ClusterKoCompletionV2 *)&ko_handle;
	return true;
}

/* Test the real SPACE producer's argument projection independently of the
 * KO implementation, which is exercised by test_cluster_ko_stop. */
bool
cluster_ko_shared_claim_structure(const ClusterSpaceIdentity *identity,
								  ClusterSpaceWalAction action, ClusterKoCompletionV2 **out)
{
	ClusterSpaceIdentity current;
	uint64 token;

	ko_structure_claims++;
	UT_ASSERT(identity != NULL);
	UT_ASSERT_EQ(action, drop_owner ? CLUSTER_SPACE_WAL_TOMBSTONE : CLUSTER_SPACE_WAL_TRUNCATE);
	UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
												 &identity->key, &current, &token));
	UT_ASSERT(memcmp(identity, &current, sizeof(current)) == 0);
	return cluster_ko_shared_claim_v2(&identity->key, identity->incarnation, out);
}

bool
cluster_ko_shared_drop_prepare_mode_v4(const ClusterKoCompletionV2 *completion,
									 bool *committed_discard)
{
	UT_ASSERT_EQ(pinned | locked | CritSectionCount, 0);
	UT_ASSERT(completion == (ClusterKoCompletionV2 *)&ko_handle && !ko_pending);
	if (drop_mode_unknown)
		return false;
	*committed_discard = committed_drop_mode;
	return true;
}

/* The real KO readiness consumer is exercised in the registration fixture.
 * Here bind the original captured identity, independently of the page bytes
 * that the SPACE producer must revalidate after reacquiring them. */
bool
cluster_ko_shared_drop_write_current(const ClusterKoCompletionV2 *completion,
									const ClusterSpaceIdentity *identity)
{
	ko_drop_write_checks++;
	UT_ASSERT(CritSectionCount == 0);
	UT_ASSERT((pinned == 0 && locked == 0) || (pinned == 3 && locked == 3));
	UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls + unlink_calls, 0);
	UT_ASSERT(completion == (ClusterKoCompletionV2 *)&ko_handle && !ko_pending);
	UT_ASSERT(identity != NULL && memcmp(identity, &ko_old_identity, sizeof(ko_old_identity)) == 0);
	return ko_drop_write_allowed;
}
int
errmsg(const char *fmt, ...)
{
	(void)fmt;
	if (expecting_error)
		return 0;
	abort();
}
bool
errstart(int level, const char *domain)
{
	reported_level = level;
	return level >= ERROR;
}
bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}
int
errmsg_internal(const char *fmt, ...)
{
	return 0;
}
int
errdetail(const char *fmt, ...)
{
	UT_ASSERT(expecting_error);
	return 0;
}
int
errhint(const char *fmt, ...)
{
	UT_ASSERT(expecting_error);
	return 0;
}
void
errfinish(const char *file, int line, const char *function)
{
	if (expecting_error)
		pg_re_throw();
	fprintf(stderr, "unexpected error %s:%d %s\n", file, line, function);
	abort();
}
void
FlushRelationBuffers(Relation rel)
{
	UT_ASSERT(truncate_owner && rel == fake_relation && locked == 0);
	UT_ASSERT_EQ(ko_calls, 1);
	relation_flushes++;
}

/* Native writeback is exercised separately with the real flush walk/writer.
 * This physical boundary checks the original pending-delete caller's order. */
bool cluster_bufmgr_flush_created_abort_v1(SMgrRelation rel);
bool
cluster_bufmgr_flush_created_abort_v1(SMgrRelation rel)
{
	UT_ASSERT(rel == &storage);
	if (abort_writeback_watch)
		UT_ASSERT(!create_scope_live);
	UT_ASSERT_EQ(pinned | locked | CritSectionCount, 0);
	abort_writeback_calls++;
	if (abort_writeback_drift) {
		ClusterSpaceIdentity changed;
		uint64 token;
		UT_ASSERT_NOT_NULL(native_pending);
		UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
						&native_pending->shared_create.identity.key, &changed, &token));
		changed.incarnation[0] ^= 1;
		UT_ASSERT(cluster_space_identity_page_encode(&changed, token, page.data, BLCKSZ));
	}
	return !abort_writeback_refused;
}
void
DropRelationBuffers(SMgrRelation rel, ForkNumber *forks, int count, BlockNumber *first)
{
	UT_ASSERT(truncate_owner && !drop_owner && rel == &storage);
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT_EQ(forks[0], MAIN_FORKNUM);
	UT_ASSERT_EQ(forks[1], VISIBILITYMAP_FORKNUM);
	UT_ASSERT_EQ(first[0] | first[1], 0);
	UT_ASSERT_EQ(relation_flushes, 1);
	UT_ASSERT_EQ(fork_syncs, auxiliary_forks ? 4 : 2);
	UT_ASSERT_EQ(locked | pinned | CritSectionCount | MyProc->delayChkptFlags, 0);
	UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls, 0);
	UT_ASSERT_EQ(random_calls, 1); /* Only the original CREATE UUID. */
	base_buffer_invalidations++;
	if (fail_base_invalidation)
		pg_re_throw();
	low_binding_resident = false;
}
void
FlushOneBuffer(Buffer buffer)
{
	UT_ASSERT(truncate_owner && buffer >= 1 && buffer <= 2);
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(pinned, 3);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(invalidations, 0);
	if (drop_owner) {
		UT_ASSERT_EQ(shrink_syncs, 0);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT_EQ(unlink_calls, 0);
	} else
		UT_ASSERT_EQ(shrink_syncs, auxiliary_forks ? 3 : 1);
	space_flushes++;
	if (buffer == fail_space_flush)
		pg_re_throw();
	memcpy(written_space[buffer - 1].data, pages[buffer - 1].data, BLCKSZ);
	if (readback_checksums)
		((PageHeader)written_space[buffer - 1].data)->pd_checksum
			= pg_checksum_page(written_space[buffer - 1].data, buffer - 1);
}

bool
DataChecksumsEnabled(void)
{
	return readback_checksums;
}

void
smgrread(SMgrRelation rel, ForkNumber fork, BlockNumber block, void *buffer)
{
	char *out = buffer;
	UT_ASSERT(truncate_owner && rel == &storage && fork == SPACE_FORKNUM && block < 2);
	UT_ASSERT_EQ(space_syncs, 1);
	UT_ASSERT_EQ(space_flushes, 2);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(pinned, 3);
	UT_ASSERT_EQ(locked, 3);
	UT_ASSERT_EQ(invalidations, 0);
	space_readbacks++;
	if ((int)block == readback_fail_block)
		pg_re_throw();
	memcpy(out, written_space[block].data, BLCKSZ);
	if ((int)block != readback_corrupt_block)
		return;
	switch (readback_corruption) {
	case 0:
		out[BLCKSZ - 1] ^= 1;
		break;
	case 1:
		memcpy(out, before_space_readback[block].data, BLCKSZ);
		break;
	case 2:
		PageSetLSN(out, PageGetLSN(out) + 8);
		break;
	case 3:
		((PageHeader)out)->pd_checksum ^= 1;
		return;
	case 4:
		memset(out, 0, BLCKSZ);
		return;
	default:
		abort();
	}
	/* A valid checksum cannot rescue stale or different content. */
	((PageHeader)out)->pd_checksum = pg_checksum_page(out, block);
}

void
smgrimmedsync(SMgrRelation rel, ForkNumber fork)
{
	UT_ASSERT((truncate_owner || recovering) && rel == &storage);
	if (truncate_owner && fork == SPACE_FORKNUM && (truncate_calls != 0 || drop_owner)) {
		UT_ASSERT_EQ(CritSectionCount, 0);
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(invalidations, 0);
		UT_ASSERT_EQ(space_flushes, 2);
		for (int i = 0; i < 2; i++) {
			PGAlignedBlock expected = pages[i];
			if (readback_checksums)
				((PageHeader)expected.data)->pd_checksum = pg_checksum_page(expected.data, i);
			UT_ASSERT_EQ(memcmp(written_space[i].data, expected.data, BLCKSZ), 0);
		}
		space_syncs++;
		if (fail_space_sync)
			pg_re_throw();
		fork_syncs++;
		return;
	}
	if (recovering && !truncate_owner) {
		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT_EQ(locked, 3);
		if (cold_truncate_fixture) {
			UT_ASSERT(fork == MAIN_FORKNUM || auxiliary_forks);
			UT_ASSERT(cold_fork_flags
					  & (fork == MAIN_FORKNUM  ? SMGR_TRUNCATE_HEAP
						 : fork == FSM_FORKNUM ? SMGR_TRUNCATE_FSM
											   : SMGR_TRUNCATE_VM));
			UT_ASSERT((cold_synced_forks & (1 << fork)) == 0);
			cold_synced_forks |= 1 << fork;
		} else
			UT_ASSERT_EQ(fork, (ForkNumber)(shrink_syncs % (auxiliary_forks ? 3 : 1)));
		UT_ASSERT_EQ(flush_calls, cold_truncate_fixture ? 0 : truncate_calls);
		shrink_syncs++;
		fork_syncs++;
		return;
	}
	UT_ASSERT_EQ(relation_flushes, 1);
	if (truncate_calls != 0) {
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT_EQ(MyProc->delayChkptFlags, DELAY_CHKPT_START | DELAY_CHKPT_COMPLETE);
		UT_ASSERT_EQ(((PageHeader)pages[0].data)->pd_block_scn, 17);
		UT_ASSERT_EQ(((PageHeader)pages[1].data)->pd_block_scn, 23);
		UT_ASSERT_EQ(fork, (ForkNumber)shrink_syncs);
		shrink_syncs++;
		if ((int)fork == fail_shrink_sync)
			pg_re_throw();
	} else {
		UT_ASSERT_EQ(locked, 0);
		if ((int)fork == fail_base_sync)
			pg_re_throw();
	}
	fork_syncs++;
}
bool
cluster_space_recovery_truncate_preflight_permitted_v1(const ClusterSpaceRecoveryBatchV1 *batch,
													   const xl_smgr_truncate *truncate)
{
	return cluster_space_recovery_truncate_permitted_v1(batch, truncate);
}

void
CacheInvalidateRelcache(Relation rel)
{
	UT_ASSERT(rel == fake_relation && truncate_owner);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT_EQ(locked, 0);
	invalidations++;
}
int
errcode(int code)
{
	(void)code;
	if (expecting_error)
		return 0;
	abort();
}

static void
reset(void)
{
	storage_gate_xact.blockState = TBLOCK_STARTED;
	MyXactFlags = 0;
	data_sync_retry = false;
	create_refused = create_scope_live = create_scope_armed = false;
	create_revoke_on_io = create_throw_on_read = false;
	create_throw_on_release = false;
	create_begins = create_ends = create_aborts = create_scope_effects = 0;
	native_pending = NULL;
	check_create_birth_on_end = false;
	abort_writeback_watch = abort_writeback_refused = abort_writeback_drift = false;
	abort_writeback_calls = 0;
	MyBackendId = 1;
	space_phase1_pristine = false;
	shared_identity_locks = maintenance_identity_locks = 0;
	refuse_maintenance_lock = false;
	space_readbacks = 0;
	readback_checksums = false;
	readback_fail_block = readback_corrupt_block = -1;
	readback_corruption = 0;
	if (fake_relation != NULL)
		abort();
	fake_allocations = fake_frees = 0;
	truncate_owner = drop_owner = deleted_all = expecting_error = false;
	reported_level = 0;
	expect_publish_guard = false;
	publish_guard_assertions = 0;
	relation_flushes = fork_syncs = invalidations = random_calls = 0;
	base_buffer_invalidations = 0;
	fail_base_invalidation = low_binding_resident = false;
	fail_base_sync = -1;
	shrink_syncs = 0;
	fail_shrink_sync = -1;
	space_flushes = space_syncs = 0;
	fail_space_flush = fail_space_sync = 0;
	memset(written_space, 0, sizeof(written_space));
	cold_truncate_fixture = cold_vm_stale = cold_main_missing = false;
	cold_fork_flags = SMGR_TRUNCATE_ALL;
	cold_vm_reads = cold_truncated_forks = cold_synced_forks = 0;
	cold_fsm_size = 8;
	cold_vm_size = 3;
	cold_commit_window = cold_drop_proven = false;
	cold_drop_checks = 0;
	cold_drop_second_refused = false;
	drop_verify_fixture = post_drop_io = post_drop_throw = post_drop_lose_namespace = false;
	post_drop_calls = post_drop_reads = post_drop_forks = 0;
	final_sync_calls = final_sync_fault = 0;
	drop_group_fixture = drop_first_changed = false;
	drop_group_fault = drop_open_target = 0;
	group_witness_active = false;
	group_data_syncs = group_space_unlinks = group_space_mask = 0;
	foreign_drop_fixture = foreign_drop_authorized = foreign_drop_synced = false;
	foreign_source_syncs = foreign_source_fault = foreign_proof_refuse_at = 0;
	foreign_second_local = foreign_lose_after_delete = foreign_lose_after_proof = false;
	final_shared_backend = true;
	cold_truncate_permitted = cold_vm_clear = true;
	native_commits = commit_decisions = 0;
	plain_commit_emitter = false;
	commit_len = 0;
	forceSyncCommit = false;
	replorigin_session_origin = InvalidRepOriginId;
	wal_level = WAL_LEVEL_REPLICA;
	memset(&proc, 0, sizeof(proc));
	descriptors[0].bufferdesc.buf_id = 0;
	descriptors[1].bufferdesc.buf_id = 1;
	memset(pages, 0, sizeof(pages));
	memset(wal_bytes, 0, sizeof(wal_bytes));
	memset(&storage, 0, sizeof(storage));
	memset(&ref, 0, sizeof(ref));
	ref.claim.identity.system_identifier = 1;
	ref.claim.identity.storage_uuid[15] = 3;
	ref.claim.database_incarnation = 2;
	ref.claim.identity.origin_node_id = 0;
	ref.claim.identity.origin_thread_id = 1;
	cluster_shared_config = cluster_enabled = have_ref = shared = true;
	cluster_interconnect_tier = CLUSTER_IC_TIER_1;
	exists = recovering = pinned = locked = false;
	cluster_recmerge_window_active = cluster_recmerge_apply_foreign = false;
	native_owner = delete_registered = false;
	main_create_calls = unlink_calls = registered_len = 0;
	main_blocks = 10;
	truncate_calls = flush_calls = fsm_vacuums = 0;
	auxiliary_forks = false;
	nest_level = 1;
	ko_calls = 0;
	ko_claims = 0;
	ko_structure_claims = 0;
	ko_pending = ko_claim_unavailable = false;
	ko_drop_write_allowed = true;
	committed_drop_mode = drop_mode_unknown = false;
	commit_attribution_missing = false;
	ko_drop_write_revoke_on_read = false;
	drop_resume_read_error = -1;
	ko_drop_write_checks = 0;
	space_observe_calls = space_observations = observation_reads = observation_fault = 0;
	truncate_observations = 0;
	current_ref_reads = restart_ref_reads = 0;
	reject_current_ref = false;
	next_token = 17;
	reserve_owner = revoke_on_flush = false;
	extend_recovery_live = false;
	extend_recovery_begins = extend_recovery_records = 0;
	extend_recovery_lsn = InvalidXLogRecPtr;
	ko_reserve_refused = ko_reserve_revoke_on_lock = ko_reserve_revoke_on_flush = false;
	ko_reserve_revision = 1;
	ko_reserve_begins = ko_reserve_checks = buffer_reads = 0;
	hw_held = fail_hw_lock = throw_reserve_flush = false;
	writer_allowed = true;
	CritSectionCount = blocks = io_calls = create_calls = wal_calls = dirty_calls = release_calls
		= 0;
	capture_calls = forget_calls = 0;
	capture_result = CLUSTER_PAGE_WAL_CAPTURED;
	BufferBlocks = page.data;
	storage.smgr_rlocator.locator = locator;
}

UT_TEST(test_real_create_binds_selected_namespace_and_wal)
{
	ClusterSpaceStructureChange change = { 0 };

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT_EQ(create_calls, 1);
	UT_ASSERT_EQ(capture_calls, 2);
	UT_ASSERT_EQ(wal_calls, 1);
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT_EQ(release_calls, 2);
	UT_ASSERT_EQ(blocks, 2);
	UT_ASSERT_EQ(registered_len, CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
	UT_ASSERT(!pinned && !locked);
	UT_ASSERT_EQ(wal_info, 0x30 | XLR_SPECIAL_REL_UPDATE);
	UT_ASSERT_EQ(PageGetLSN(page.data), UINT64_C(0x10000200));
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 17);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
	UT_ASSERT_EQ(change.identity.result.key.database_incarnation, 2);
	UT_ASSERT_EQ(change.identity.result.key.storage_uuid[15], 3);
	UT_ASSERT_EQ(change.identity.result.incarnation[15], 0x45);
	UT_ASSERT(cluster_space_reservation_page_valid(pages[1].data, BLCKSZ));
	UT_ASSERT_EQ(PageGetLSN(pages[1].data), UINT64_C(0x10000200));
}

UT_TEST(test_online_space_writes_require_recovered_open)
{
	ClusterNormalStartState saved_state = space_start_state;
	bool saved_open = space_recovered_open;

	reset();
	space_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	space_recovered_open = false;
	UT_ASSERT(!cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls + create_calls + wal_calls + dirty_calls, 0);
	space_recovered_open = true;
	UT_ASSERT(cluster_space_relation_create(locator));

	space_start_state = saved_state;
	space_recovered_open = saved_open;
}

UT_TEST(test_pristine_cohort_allows_initial_space_identity_before_open)
{
	ClusterNormalStartState saved_state = space_start_state;
	bool saved_open = space_recovered_open;
	bool saved_pristine = space_phase1_pristine;

	reset();
	space_start_state = CLUSTER_NORMAL_START_EXISTING_OTHER;
	space_recovered_open = false;
	space_phase1_pristine = true;
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT(io_calls + create_calls + wal_calls + dirty_calls > 0);

	space_start_state = saved_state;
	space_recovered_open = saved_open;
	space_phase1_pristine = saved_pristine;
}

UT_TEST(test_observed_create_captures_original_birth_without_owning_scope)
{
	ClusterSpaceCreateObservationV1 observation = {0};
	ClusterSpaceStructureChange change = {0};
	uint64 serial = 0;

	reset();
	UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
	UT_ASSERT(cluster_space_relation_create_observed_v1(locator, serial, &observation));
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
	UT_ASSERT_EQ(observation.create_serial, serial);
	UT_ASSERT_EQ(observation.identity.operation, 17);
	UT_ASSERT_EQ(observation.identity.sequence, 1);
	UT_ASSERT_EQ(observation.identity.state, CLUSTER_SPACE_IDENTITY_LIVE);
	UT_ASSERT(RelFileLocatorEquals(observation.identity.key.locator,
								  change.identity.result.key.locator));
	UT_ASSERT_EQ(observation.identity.key.system_identifier, change.identity.result.key.system_identifier);
	UT_ASSERT_EQ(observation.identity.key.database_incarnation, change.identity.result.key.database_incarnation);
	UT_ASSERT_EQ(memcmp(observation.identity.key.storage_uuid, change.identity.result.key.storage_uuid, 16), 0);
	UT_ASSERT_EQ(memcmp(observation.identity.incarnation, change.identity.result.incarnation, 16), 0);
	UT_ASSERT_EQ(memcmp(&observation.namespace_source, &ref, sizeof(ref)), 0);
	UT_ASSERT_EQ(observation.end_rec_ptr, UINT64_C(0x10000200));
	UT_ASSERT_EQ(current_ref_reads, 1);
	UT_ASSERT_EQ(create_begins, 1);
	UT_ASSERT_EQ(create_ends, 0);
	UT_ASSERT(!pinned && !locked && create_scope_live);
	UT_ASSERT(cluster_ko_create_end_v3(serial, true));
	UT_ASSERT(!create_scope_live);
	UT_ASSERT_EQ(observation.create_serial, serial); /* observation does not retain scope */
}

UT_TEST(test_observed_create_refuses_unbound_owner_before_effects)
{
	for (int scenario = 0; scenario < 12; scenario++) {
		ClusterSpaceCreateObservationV1 observation, before;
		uint64 serial = 0;

		reset();
		UT_ASSERT(cluster_ko_create_begin_v3(locator, &serial));
		memset(&observation, 0xa5, sizeof(observation));
		before = observation;
		if (scenario == 0) serial = 0;
		else if (scenario == 1) serial++;
		else if (scenario == 2) create_scope_live = false;
		else if (scenario == 3) create_refused = true;
		else if (scenario == 4) cluster_enabled = false;
		else if (scenario == 5) cluster_shared_config = false;
		else if (scenario == 6) cluster_interconnect_tier = CLUSTER_IC_TIER_2;
		else if (scenario == 7) recovering = true;
		else if (scenario == 8) shared = false;
		else if (scenario == 9) have_ref = false;
		else if (scenario == 10) exists = true;
		UT_ASSERT(!cluster_space_relation_create_observed_v1(locator, serial,
														 scenario == 11 ? NULL : &observation));
		UT_ASSERT_EQ(memcmp(&observation, &before, sizeof(before)), 0);
		/* The existing-SPACE case has a valid owner and needs the original
		 * read-only existence probe; every unbound owner still has zero I/O. */
		UT_ASSERT_EQ(io_calls, scenario == 10 ? 1 : 0);
		UT_ASSERT_EQ(create_calls + wal_calls + dirty_calls, 0);
		UT_ASSERT_EQ(create_begins, 1);
		UT_ASSERT_EQ(create_ends, 0);
	}
}

UT_TEST(test_native_pending_delete_keeps_birth_before_create_scope_ends)
{
	ClusterSpaceStructureChange change = {0};
	RelFileLocator *deletes = NULL;

	reset();
	native_owner = check_create_birth_on_end = true;
	UT_ASSERT(RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true) == &storage);
	UT_ASSERT_NOT_NULL(native_pending);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
	if (native_pending != NULL) {
		UT_ASSERT(!native_pending->atCommit);
		UT_ASSERT_EQ(native_pending->nestLevel, 1);
		UT_ASSERT_EQ(native_pending->shared_create.create_serial, 41);
		UT_ASSERT_EQ(native_pending->shared_create.identity.operation, change.identity.result.operation);
		UT_ASSERT_EQ(memcmp(native_pending->shared_create.identity.incarnation,
							 change.identity.result.incarnation, 16), 0);
		UT_ASSERT_EQ(memcmp(&native_pending->shared_create.namespace_source, &ref, sizeof(ref)), 0);
		UT_ASSERT_EQ(native_pending->shared_create.end_rec_ptr, UINT64_C(0x10000200));
	}
	UT_ASSERT(!create_scope_live);
	UT_ASSERT_EQ(smgrGetPendingDeletes(false, &deletes), 1);
	if (deletes != NULL) {
		UT_ASSERT(RelFileLocatorEquals(deletes[0], locator));
		pfree(deletes);
	}
	smgrDoPendingDeletes(false); /* original physical boundary remains a fixture */
}

UT_TEST(test_native_failed_space_create_never_invents_birth_observation)
{
	ClusterSpaceCreateObservationV1 empty = {0};
	volatile bool caught = false;

	reset();
	native_owner = expecting_error = create_throw_on_read = true;
	PG_TRY();
	{
		(void) RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_NOT_NULL(native_pending);
	if (native_pending != NULL)
		UT_ASSERT_EQ(memcmp(&native_pending->shared_create, &empty, sizeof(empty)), 0);
	UT_ASSERT(create_aborts != 0);
	UT_ASSERT_EQ(wal_calls, 0);
	smgrDoPendingDeletes(false);
}

UT_TEST(test_native_birth_survives_error_releasing_created_space)
{
	volatile bool caught = false;

	reset();
	native_owner = expecting_error = create_throw_on_release = true;
	PG_TRY();
	{
		(void) RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_NOT_NULL(native_pending);
	if (native_pending != NULL) {
		UT_ASSERT_EQ(native_pending->shared_create.create_serial, 41);
		UT_ASSERT_EQ(native_pending->shared_create.identity.operation, 17);
		UT_ASSERT_EQ(native_pending->shared_create.identity.state, CLUSTER_SPACE_IDENTITY_LIVE);
		UT_ASSERT_EQ(native_pending->shared_create.end_rec_ptr, UINT64_C(0x10000200));
		UT_ASSERT_EQ(memcmp(&native_pending->shared_create.namespace_source, &ref, sizeof(ref)), 0);
	}
	UT_ASSERT_EQ(create_ends, 0);
	UT_ASSERT(create_aborts != 0 && create_scope_live);
	/* Explicit ResourceOwner boundary: native cleanup releases the remaining
	 * fixture pin, without claiming that abort-delete retirement has run. */
	for (int i = 1; i <= 2; i++)
		if (pinned & (1 << (i - 1)))
			UnlockReleaseBuffer(i);
	smgrDoPendingDeletes(false);
}

UT_TEST(test_two_native_pending_deletes_keep_distinct_births)
{
	RelFileLocator original = locator;
	PendingRelDelete *first;
	RelFileLocator *deletes = NULL;

	reset();
	native_owner = true;
	UT_ASSERT(RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true) == &storage);
	first = native_pending;
	/* Two logical storage objects use the same producer. Only the per-object
	 * buffer/storage fixtures are reset; the real pending-delete list stays. */
	locator.relNumber++;
	exists = false;
	blocks = 0;
	memset(pages, 0, sizeof(pages));
	UT_ASSERT(RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true) == &storage);
	UT_ASSERT(native_pending != first && native_pending->next == first);
	UT_ASSERT(RelFileLocatorEquals(first->shared_create.identity.key.locator, original));
	UT_ASSERT(RelFileLocatorEquals(native_pending->shared_create.identity.key.locator, locator));
	UT_ASSERT_EQ(first->shared_create.identity.operation, 17);
	UT_ASSERT_EQ(native_pending->shared_create.identity.operation, 18);
	UT_ASSERT_EQ(smgrGetPendingDeletes(false, &deletes), 2);
	if (deletes != NULL) {
		UT_ASSERT(RelFileLocatorEquals(deletes[0], locator));
		UT_ASSERT(RelFileLocatorEquals(deletes[1], original));
		pfree(deletes);
	}
	/* End only the native registration lifetime here; physical abort-delete
	 * is deliberately not represented by the fixture's one-object unlink. */
	smgrDoPendingDeletes(true);
	UT_ASSERT_EQ(unlink_calls, 0);
	locator = original;
}

UT_TEST(test_native_space_unavailable_attribution_forgets_under_same_owner)
{
	reset();
	capture_result = CLUSTER_PAGE_WAL_UNATTRIBUTED;
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT_EQ(capture_calls, 2);
	UT_ASSERT_EQ(forget_calls, 2);
	UT_ASSERT(!locked && !pinned);
}

UT_TEST(test_no_create_on_legacy_or_unproved_namespace)
{
	reset();
	cluster_shared_config = false;
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls, 0);
	cluster_shared_config = true;
	shared = false;
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls, 0);
	shared = true;
	have_ref = false;
	UT_ASSERT(!cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls, 0);
	have_ref = true;
	ref.claim.database_incarnation = 0;
	UT_ASSERT(!cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls, 0);
}

UT_TEST(test_existing_identity_is_never_recreated)
{
	PGAlignedBlock saved;

	reset();
	exists = true;
	memset(&page, 0x5a, sizeof(page));
	saved = page;
	UT_ASSERT(!cluster_space_relation_create(locator));
	UT_ASSERT_EQ(wal_calls, 0);
	UT_ASSERT_EQ(create_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
}

UT_TEST(test_identity_read_is_exact_and_never_creates)
{
	ClusterSpaceIdentity out;
	ClusterSpaceIdentity saved;
	unsigned prior_creates;

	reset();
	memset(&out, 0xa5, sizeof(out));
	saved = out;
	UT_ASSERT(!cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT_EQ(create_calls, 0);
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT(cluster_space_relation_create(locator));
	prior_creates = create_calls;
	UT_ASSERT(cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT_EQ(out.state, CLUSTER_SPACE_IDENTITY_LIVE);
	UT_ASSERT_EQ(out.incarnation[15], 0x45);
	UT_ASSERT(!pinned && !locked);
	saved = out;
	ref.claim.database_incarnation++;
	UT_ASSERT(!cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	ref.claim.database_incarnation--;
	page.data[160] = 1;
	UT_ASSERT(!cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT_EQ(create_calls, prior_creates);
	UT_ASSERT(!pinned && !locked);
	page.data[160] = 0;
	out.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	UT_ASSERT(cluster_space_identity_page_encode(&out, 18, page.data, BLCKSZ));
	out = saved;
	UT_ASSERT(!cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_recovery_identity_uses_only_restart_namespace)
{
	ClusterSpaceIdentity out, saved;
	unsigned writes;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	writes = wal_calls;
	memset(&out, 0xa5, sizeof(out));
	saved = out;
	current_ref_reads = restart_ref_reads = 0;
	UT_ASSERT(!cluster_space_relation_read_redo_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT_EQ(restart_ref_reads, 0);
	recovering = reject_current_ref = true;
	UT_ASSERT(!cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT(cluster_space_relation_read_redo_identity(locator, &out));
	UT_ASSERT_EQ(current_ref_reads, 0);
	UT_ASSERT_EQ(restart_ref_reads, 1);
	UT_ASSERT_EQ(out.state, CLUSTER_SPACE_IDENTITY_LIVE);
	UT_ASSERT_EQ(out.incarnation[15], 0x45);
	saved = out;
	ref.claim.database_incarnation++;
	UT_ASSERT(!cluster_space_relation_read_redo_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	ref.claim.database_incarnation--;
	have_ref = false;
	UT_ASSERT(!cluster_space_relation_read_redo_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT_EQ(wal_calls, writes);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_maintenance_identity_uses_current_owner_without_backend_id)
{
	ClusterSpaceIdentity out;
	PGAlignedBlock before[2];
	unsigned writes, dirties;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	memcpy(before, pages, sizeof(before));
	writes = wal_calls;
	dirties = dirty_calls;
	MyBackendId = InvalidBackendId;
	UT_ASSERT(cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(out.state, CLUSTER_SPACE_IDENTITY_LIVE);
	UT_ASSERT_EQ(out.incarnation[15], 0x45);
	UT_ASSERT_EQ(MyBackendId, InvalidBackendId);
	UT_ASSERT_EQ(shared_identity_locks, 0);
	UT_ASSERT_EQ(maintenance_identity_locks, 1);
	UT_ASSERT_EQ(wal_calls, writes);
	UT_ASSERT_EQ(dirty_calls, dirties);
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);

	MyBackendId = 1;
	UT_ASSERT(cluster_space_relation_read_identity(locator, &out));
	UT_ASSERT_EQ(shared_identity_locks, 1);
	UT_ASSERT_EQ(maintenance_identity_locks, 1);
}

UT_TEST(test_maintenance_identity_retry_keeps_work_and_releases_pin)
{
	ClusterSpaceIdentity out, saved;
	unsigned writes, releases;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	writes = wal_calls;
	releases = release_calls;
	memset(&out, 0xa5, sizeof(out));
	saved = out;
	MyBackendId = InvalidBackendId;
	refuse_maintenance_lock = true;
	UT_ASSERT(!cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT_EQ(release_calls, releases + 1);
	UT_ASSERT_EQ(shared_identity_locks, 0);
	UT_ASSERT_EQ(wal_calls, writes);
	refuse_maintenance_lock = false;
	UT_ASSERT(cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(maintenance_identity_locks, 2);
	UT_ASSERT_EQ(pinned | locked, 0);
}

UT_TEST(test_maintenance_identity_preserves_namespace_and_live_page_checks)
{
	ClusterSpaceIdentity out, saved, tombstone;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT(cluster_space_relation_read_identity(locator, &tombstone));
	memset(&out, 0xa5, sizeof(out));
	saved = out;
	MyBackendId = InvalidBackendId;
	ref.claim.database_incarnation++;
	UT_ASSERT(!cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	ref.claim.database_incarnation--;
	page.data[160] = 1;
	UT_ASSERT(!cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	tombstone.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	UT_ASSERT(cluster_space_identity_page_encode(&tombstone, 18, page.data, BLCKSZ));
	UT_ASSERT(!cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
	recovering = true;
	UT_ASSERT(!cluster_space_relation_read_maintenance_identity(locator, &out));
	UT_ASSERT_EQ(maintenance_identity_locks, 3);
	UT_ASSERT(memcmp(&out, &saved, sizeof(out)) == 0);
}

UT_TEST(test_real_replay_exact_duplicate_and_preserved_token)
{
	DecodedXLogRecord decoded;
	XLogReaderState reader;
	PGAlignedBlock saved;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	memset(&decoded, 0, sizeof(decoded));
	memset(&reader, 0, sizeof(reader));
	decoded.header.xl_rmid = RM_SMGR_ID;
	decoded.header.xl_info = 0x30 | XLR_SPECIAL_REL_UPDATE;
	decoded.main_data = (char *)wal_bytes;
	decoded.main_data_len = sizeof(wal_bytes);
	decoded.max_block_id = -1;
	reader.record = &decoded;
	reader.EndRecPtr = UINT64_C(0x20000200);
	reader.cluster_expected_thread_id = 1;
	recovering = true;
	memset(pages, 0, sizeof(pages));
	blocks = 0;
	dirty_calls = 0;
	/* Legacy merge's SCN stamp must not replace the typed result token. */
	cluster_recmerge_window_active = true;
	cluster_recmerge_window_scn = 999;
	UT_ASSERT(cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 17);
	UT_ASSERT_EQ(dirty_calls, 2);
	saved = page;
	UT_ASSERT(cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	ref.claim.database_incarnation++;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_native_create_registers_abort_cleanup_before_space)
{
	reset();
	native_owner = true;
	UT_ASSERT(RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true) == &storage);
	UT_ASSERT_EQ(main_create_calls, 1);
	UT_ASSERT_EQ(create_calls, 1);
	UT_ASSERT_EQ(wal_calls, 1);
	UT_ASSERT(delete_registered);
	smgrDoPendingDeletes(false);
	UT_ASSERT_EQ(unlink_calls, 1);
}

UT_TEST(test_create_fence_refuses_native_main_and_direct_space_before_effects)
{
	volatile bool caught = false;
	reset();
	native_owner = expecting_error = create_refused = true;
	PG_TRY();
	{
		RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(io_calls + main_create_calls + create_calls + wal_calls + dirty_calls, 0);
	UT_ASSERT(!delete_registered);
	/* Clean the old implementation's successful creation after the RED. */
	smgrDoPendingDeletes(false);
	reset();
	create_refused = true;
	UT_ASSERT(!cluster_space_relation_create(locator));
	UT_ASSERT_EQ(io_calls + create_calls + wal_calls + dirty_calls + random_calls, 0);
	UT_ASSERT_EQ(next_token, 17);
}

UT_TEST(test_create_keeps_one_native_owner_through_both_forks)
{
	reset();
	native_owner = true;
	UT_ASSERT(RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true) == &storage);
	UT_ASSERT_EQ(create_begins, 1);
	UT_ASSERT_EQ(create_ends, 1);
	UT_ASSERT_EQ(create_scope_effects, 2);
	UT_ASSERT(!create_scope_live && !pinned && !locked);
	UT_ASSERT(delete_registered);
	UT_ASSERT_EQ(capture_calls, 2);
	smgrDoPendingDeletes(false);
}

UT_TEST(test_create_io_error_keeps_original_reference_and_abort_delete)
{
	volatile bool caught = false;
	reset();
	native_owner = expecting_error = create_throw_on_read = true;
	PG_TRY();
	{
		RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(create_scope_live && create_scope_armed);
	UT_ASSERT(create_aborts != 0);
	UT_ASSERT_EQ(create_ends, 0);
	UT_ASSERT(delete_registered);
	UT_ASSERT_EQ(wal_calls + dirty_calls, 0);
	create_throw_on_read = false;
	smgrDoPendingDeletes(false);
}

UT_TEST(test_create_scope_change_after_main_does_not_publish_space)
{
	volatile bool caught = false;
	reset();
	native_owner = expecting_error = create_revoke_on_io = true;
	PG_TRY();
	{
		RelationCreateStorage(locator, RELPERSISTENCE_PERMANENT, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT_EQ(main_create_calls, 1);
	UT_ASSERT_EQ(create_calls + wal_calls + dirty_calls, 0);
	UT_ASSERT(delete_registered && create_scope_live);
	smgrDoPendingDeletes(false);
}

UT_TEST(test_native_descriptor_recognizes_typed_record)
{
	const char *name = smgr_identify(0x30 | XLR_SPECIAL_REL_UPDATE);

	UT_ASSERT(name != NULL);
	if (name != NULL)
		UT_ASSERT(strcmp(name, "SPACE_IDENTITY") == 0);
	UT_ASSERT(smgr_identify(0xf0) == NULL);
}

static void
truncate_record(XLogReaderState *reader, DecodedXLogRecord *decoded)
{
	ClusterSpaceStructureChange pair;
	ClusterSpaceWalChange *change = &pair.identity;
	ClusterSpaceReservationChange *reservation = &pair.reservation;

	if (!cluster_space_relation_create(locator)
		|| !cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &pair))
		abort();
	change->action = CLUSTER_SPACE_WAL_TRUNCATE;
	change->nblocks = 4;
	change->expected = change->result;
	change->before_token = change->result_token;
	change->result.incarnation[0] ^= 1;
	change->result.sequence++;
	change->result.operation = ++change->result_token;
	reservation->action = CLUSTER_SPACE_RESERVATION_RESET;
	reservation->before = reservation->result;
	reservation->before.next_block = 10;
	reservation->before_token = 99;
	reservation->result.identity = change->result;
	reservation->result_token = change->result_token;
	reservation->first_block = reservation->result.next_block = 4;
	if (!cluster_space_reservation_page_encode(&reservation->before, 99, pages[1].data, BLCKSZ)
		|| !cluster_space_structure_wal_encode(&pair, wal_bytes, sizeof(wal_bytes)))
		abort();
	memset(decoded, 0, sizeof(*decoded));
	memset(reader, 0, sizeof(*reader));
	decoded->header.xl_rmid = RM_SMGR_ID;
	decoded->header.xl_info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
	decoded->main_data = (char *)wal_bytes;
	decoded->main_data_len = sizeof(wal_bytes);
	decoded->max_block_id = -1;
	reader->record = decoded;
	reader->EndRecPtr = UINT64_C(0x20000200);
	reader->cluster_expected_thread_id = 1;
	recovering = true;
}

UT_TEST(test_truncate_replay_checks_identity_before_native_shrink)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	PGAlignedBlock saved;

	reset();
	truncate_record(&reader, &decoded);
	smgr_redo(&reader);
	UT_ASSERT_EQ(main_blocks, 4);
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 18);
	UT_ASSERT(!pinned && !locked);
	saved = page;
	UT_ASSERT(cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	UT_ASSERT_EQ(dirty_calls, 4); /* Two pages, CREATE and first TRUNCATE only. */
	UT_ASSERT_EQ(fake_allocations, 1);
	UT_ASSERT_EQ(fake_frees, fake_allocations);
}

UT_TEST(test_truncate_replay_preserves_peer_extension_after_durable_identity)
{
	for (int with_auxiliary = 0; with_auxiliary < 2; with_auxiliary++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		ClusterSpaceStructureChange change;
		ClusterSpaceReservation successor;
		PGAlignedBlock saved[2];

		reset();
		truncate_record(&reader, &decoded);
		UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
		/* A's durable result means its physical shrink already completed.
		 * B subsequently reserved and checkpointed blocks above that EOF. */
		UT_ASSERT(cluster_space_identity_page_encode(
			&change.identity.result, change.identity.result_token, pages[0].data, BLCKSZ));
		successor = change.reservation.result;
		successor.next_block = 12;
		UT_ASSERT(cluster_space_reservation_page_encode(&successor, UINT64_C(0x0200000000000064),
														pages[1].data, BLCKSZ));
		main_blocks = 12;
		auxiliary_forks = with_auxiliary != 0;
		memcpy(saved, pages, sizeof(saved));
		dirty_calls = 0;
		/* Replaying only A's stream twice must preserve B's DATA and SPACE. */
		for (int retry = 0; retry < 2; retry++) {
			smgr_redo(&reader);
			UT_ASSERT_EQ(main_blocks, 12);
			UT_ASSERT_EQ(truncate_calls + flush_calls + shrink_syncs + fsm_vacuums, 0);
			UT_ASSERT_EQ(fake_allocations + fake_frees + dirty_calls, 0);
			UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
			UT_ASSERT(!pinned && !locked);
		}
	}
}

UT_TEST(test_truncate_mismatch_or_foreign_input_does_not_touch_files)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	PGAlignedBlock saved;

	reset();
	truncate_record(&reader, &decoded);
	/* No claim that the legacy local minRecoveryPoint is a foreign-WAL
	 * durability coordinate. The per-origin input binding is still required. */
	cluster_recmerge_apply_foreign = true;
	saved = page;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(truncate_calls, 0);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	cluster_recmerge_apply_foreign = false;
	reader.cluster_expected_thread_id = 2;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(truncate_calls, 0);
	UT_ASSERT_EQ(flush_calls, 0);
	reader.cluster_expected_thread_id = 1;
	((PageHeader)page.data)->pd_block_scn = 99;
	saved = page;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(truncate_calls, 0);
	UT_ASSERT_EQ(main_blocks, 10);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_truncate_replay_preserves_native_auxiliary_forks)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;

	reset();
	truncate_record(&reader, &decoded);
	auxiliary_forks = true;
	smgr_redo(&reader);
	UT_ASSERT_EQ(main_blocks, 4);
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT_EQ(fsm_vacuums, 1);
	UT_ASSERT_EQ(blocks, 2); /* SPACE was not physically truncated. */
	UT_ASSERT_EQ(fake_allocations, 1);
	UT_ASSERT_EQ(fake_frees, fake_allocations);
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 18);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_aborted_drop_keeps_existing_live_identity)
{
	RelationData rel;
	FormData_pg_class form;
	PGAlignedBlock saved;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	saved = page;
	native_owner = true;
	memset(&rel, 0, sizeof(rel));
	memset(&form, 0, sizeof(form));
	rel.rd_locator = locator;
	rel.rd_backend = InvalidBackendId;
	rel.rd_smgr = &storage;
	rel.rd_rel = &form;
	form.relpersistence = RELPERSISTENCE_PERMANENT;
	storage.smgr_owner = &rel.rd_smgr;
	RelationDropStorage(&rel);
	UT_ASSERT_EQ(ko_calls, 1);
	UT_ASSERT_EQ(unlink_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	smgrDoPendingDeletes(false);
	UT_ASSERT_EQ(unlink_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	UT_ASSERT_EQ(wal_calls, 1); /* No early irreversible tombstone. */
}

UT_TEST(test_subabort_forgets_drop_without_tombstoning)
{
	RelationData rel;
	FormData_pg_class form;
	PGAlignedBlock saved;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	saved = page;
	native_owner = true;
	nest_level = 2;
	memset(&rel, 0, sizeof(rel));
	memset(&form, 0, sizeof(form));
	rel.rd_locator = locator;
	rel.rd_backend = InvalidBackendId;
	rel.rd_smgr = &storage;
	rel.rd_rel = &form;
	form.relpersistence = RELPERSISTENCE_PERMANENT;
	storage.smgr_owner = &rel.rd_smgr;
	expecting_error = true;
	PG_TRY();
	{
		RelationDropStorage(&rel);
		UT_ASSERT(false);
	}
	PG_CATCH();
	{
		UT_ASSERT_EQ(reported_level, ERROR);
	}
	PG_END_TRY();
	UT_ASSERT_EQ(ko_calls, 0);
	UT_ASSERT(!delete_registered);
	AtSubAbort_smgr();
	nest_level = 1;
	smgrDoPendingDeletes(true);
	UT_ASSERT_EQ(unlink_calls, 0);
	UT_ASSERT(memcmp(&page, &saved, BLCKSZ) == 0);
	UT_ASSERT_EQ(wal_calls, 1);
}

UT_TEST(test_create_partial_restart_validates_before_extending)
{
	XLogReaderState reader = { 0 };
	DecodedXLogRecord decoded = { 0 };
	PGAlignedBlock saved;
	unsigned creates;

	reset();
	UT_ASSERT(cluster_space_relation_create(locator));
	decoded.header.xl_rmid = RM_SMGR_ID;
	decoded.header.xl_info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
	decoded.main_data = (char *)wal_bytes;
	decoded.main_data_len = sizeof(wal_bytes);
	decoded.max_block_id = -1;
	reader.record = &decoded;
	reader.EndRecPtr = UINT64_C(0x20000200);
	reader.cluster_expected_thread_id = 1;
	recovering = true;
	blocks = 1;
	memset(&pages[1], 0, BLCKSZ);
	((PageHeader)page.data)->pd_block_scn = 999;
	saved = page;
	creates = create_calls;
	dirty_calls = 0;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(blocks, 1);
	UT_ASSERT_EQ(create_calls, creates);
	UT_ASSERT_EQ(dirty_calls, 0);
	UT_ASSERT(memcmp(&saved, &page, BLCKSZ) == 0);
	((PageHeader)page.data)->pd_block_scn = 17;
	saved = page;
	UT_ASSERT(cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(blocks, 2);
	UT_ASSERT_EQ(dirty_calls, 1);
	UT_ASSERT(memcmp(&saved, &page, BLCKSZ) == 0);
	UT_ASSERT(cluster_space_reservation_page_valid(pages[1].data, BLCKSZ));
	decoded.main_data_len = CLUSTER_SPACE_WAL_BYTES;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(dirty_calls, 1);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_truncate_bad_reservation_cannot_change_identity_or_files)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	ClusterSpaceStructureChange change;
	PGAlignedBlock saved[2];
	unsigned dirties;

	reset();
	truncate_record(&reader, &decoded);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
	change.reservation.before.next_block++;
	UT_ASSERT(cluster_space_reservation_page_encode(
		&change.reservation.before, change.reservation.before_token, pages[1].data, BLCKSZ));
	memcpy(saved, pages, sizeof(pages));
	dirties = dirty_calls;
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT_EQ(truncate_calls, 0);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT_EQ(dirty_calls, dirties);
	UT_ASSERT_EQ(main_blocks, 10);
	UT_ASSERT(memcmp(saved, pages, sizeof(pages)) == 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_truncate_partial_restart_finishes_original_physical_owner)
{
	for (unsigned installed = 0; installed < 4; installed++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		ClusterSpaceStructureChange change;

		reset();
		truncate_record(&reader, &decoded);
		UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &change));
		if (installed & 1) {
			UT_ASSERT(cluster_space_identity_page_encode(
				&change.identity.result, change.identity.result_token, page.data, BLCKSZ));
			/* The owner cannot publish result identity before durable shrink. */
			main_blocks = 4;
		}
		if (installed & 2)
			UT_ASSERT(cluster_space_reservation_page_encode(&change.reservation.result,
															change.reservation.result_token,
															pages[1].data, BLCKSZ));
		dirty_calls = 0;
		UT_ASSERT(cluster_space_relation_redo(&reader));
		UT_ASSERT_EQ(truncate_calls, (installed & 1) ? 0 : 1);
		UT_ASSERT_EQ(flush_calls, (installed & 1) ? 0 : 1);
		UT_ASSERT_EQ(main_blocks, 4);
		UT_ASSERT_EQ(dirty_calls, 2 - ((installed & 1) != 0) - ((installed & 2) != 0));
		UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, change.identity.result_token);
		UT_ASSERT_EQ(((PageHeader)pages[1].data)->pd_block_scn, change.reservation.result_token);
		UT_ASSERT(!pinned && !locked);
	}
}

static void
reservation_owner(ClusterSpaceIdentity *identity, HwLock *lock)
{
	ClusterSpaceStructureChange creation;

	reset();
	if (!cluster_space_relation_create(locator)
		|| !cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &creation))
		abort();
	*identity = creation.identity.result;
	memset(lock, 0, sizeof(*lock));
	lock->held = lock->coordinated = true;
	lock->req.lockmode = ExclusiveLock;
	cluster_hw_resid_encode(locator, MAIN_FORKNUM, &lock->req.resid);
	reserve_owner = true;
}

UT_TEST(test_reservation_owner_uses_exact_page_and_flushes_before_grant)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservationChange advance = { 0 };
	HwLock lock;
	uint32 granted = 99;

	reservation_owner(&identity, &lock);
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 7, &granted), 0);
	UT_ASSERT_EQ(granted, 7);
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(wal_calls, 2);
	UT_ASSERT_EQ(wal_info, XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE);
	UT_ASSERT(cluster_space_reservation_wal_decode(wal_bytes, registered_len, &advance));
	UT_ASSERT_EQ(advance.before_token, 17);
	UT_ASSERT_EQ(advance.result_token, 18);
	UT_ASSERT_EQ(advance.before.next_block, 0);
	UT_ASSERT_EQ(advance.result.next_block, 7);
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 3, &granted), 7);
	UT_ASSERT_EQ(granted, 3);
	UT_ASSERT_EQ(flush_calls, 2);
	UT_ASSERT_EQ(blocks, 2);
	UT_ASSERT_EQ(main_blocks, 10); /* Caller still owns DATA extension. */
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_reservation_owner_requires_identity_hw_and_exact_pcm_permission)
{
	for (int variant = 0; variant < 6; variant++) {
		ClusterSpaceIdentity identity;
		HwLock lock;
		PGAlignedBlock saved[2];
		uint32 granted = 99;

		reservation_owner(&identity, &lock);
		memcpy(saved, pages, sizeof(pages));
		if (variant == 0)
			lock.held = false;
		if (variant == 1)
			lock.coordinated = false;
		if (variant == 2)
			lock.req.resid.field2++;
		if (variant == 3)
			identity.incarnation[15]++;
		if (variant == 4)
			writer_allowed = false;
		if (variant == 5)
			ref.claim.database_incarnation++;
		UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 7, &granted), InvalidBlockNumber);
		UT_ASSERT_EQ(granted, 0);
		UT_ASSERT_EQ(wal_calls, 1);
		UT_ASSERT_EQ(flush_calls, 0);
		UT_ASSERT(memcmp(saved, pages, sizeof(pages)) == 0);
		UT_ASSERT(!pinned && !locked);
	}
}

UT_TEST(test_extension_reservation_publishes_recovery_before_flush_or_grant)
{
	for (unsigned variant = 0; variant < 4; variant++) {
		ClusterSpaceIdentity identity;
		HwLock lock;
		uint32 granted = 99;
		volatile BlockNumber first = InvalidBlockNumber;
		volatile bool caught = false;

		reservation_owner(&identity, &lock);
		extend_recovery_live = true;
		revoke_on_flush = variant == 1;
		ko_reserve_revoke_on_flush = variant == 2;
		throw_reserve_flush = variant == 3;
		PG_TRY();
		{
			first = cluster_space_reserve(&identity, &lock, 7, &granted);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT_EQ(caught, variant == 3);
		UT_ASSERT_EQ(first, variant == 0 ? 0 : InvalidBlockNumber);
		UT_ASSERT_EQ(granted, variant == 0 ? 7 : 0);
		UT_ASSERT_EQ(extend_recovery_begins, 1);
		UT_ASSERT_EQ(extend_recovery_records, 1);
		UT_ASSERT_EQ(extend_recovery_lsn, UINT64_C(0x10000200));
		UT_ASSERT_EQ(extend_recovery_record.action, CLUSTER_SPACE_RESERVATION_ADVANCE);
		UT_ASSERT_EQ(extend_recovery_record.first_block, 0);
		UT_ASSERT_EQ(extend_recovery_record.granted, 7);
		UT_ASSERT_EQ(extend_recovery_record.before.next_block, 0);
		UT_ASSERT_EQ(extend_recovery_record.result.next_block, 7);
		UT_ASSERT_EQ(extend_recovery_record.before_token, 17);
		UT_ASSERT_EQ(extend_recovery_record.result_token, 18);
		UT_ASSERT(memcmp(&extend_recovery_record.before.identity, &identity, sizeof(identity)) == 0);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT_EQ(CritSectionCount, 0);
		if (variant != 3)
			UT_ASSERT(!pinned && !locked);
		/* The throwing boundary deliberately leaves the native pin/content
		 * lock to the ResourceOwner, as the real abort path does. */
	}
}

UT_TEST(test_reservation_object_refusal_precedes_read_and_mutation)
{
	ClusterSpaceIdentity identity;
	HwLock lock;
	PGAlignedBlock saved[2];
	uint32 granted = 99;
	unsigned reads, releases;

	reservation_owner(&identity, &lock);
	memcpy(saved, pages, sizeof(saved));
	reads = buffer_reads;
	releases = release_calls;
	ko_reserve_refused = true;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 7, &granted), InvalidBlockNumber);
	UT_ASSERT_EQ(granted, 0);
	UT_ASSERT_EQ(ko_reserve_begins, 1);
	UT_ASSERT_EQ(ko_reserve_checks, 0);
	UT_ASSERT_EQ(buffer_reads, reads);
	UT_ASSERT_EQ(release_calls, releases);
	UT_ASSERT_EQ(next_token, 18);
	UT_ASSERT_EQ(wal_calls, 1);
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT(!pinned && !locked);
	/* The private build wrapper must also return its original HW owner. */
	UT_ASSERT(!cluster_space_reserve_exact(&identity, 0, 7));
	UT_ASSERT(!hw_held && !pinned && !locked);
	UT_ASSERT_EQ(buffer_reads, reads);
	UT_ASSERT_EQ(next_token, 18);
	UT_ASSERT_EQ(wal_calls, 1);
}

UT_TEST(test_reservation_object_drift_under_content_lock_precedes_token)
{
	ClusterSpaceIdentity identity;
	HwLock lock;
	PGAlignedBlock saved[2];
	uint32 granted = 99;
	unsigned releases;

	reservation_owner(&identity, &lock);
	memcpy(saved, pages, sizeof(saved));
	releases = release_calls;
	ko_reserve_revoke_on_lock = true;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 7, &granted), InvalidBlockNumber);
	UT_ASSERT_EQ(granted, 0);
	UT_ASSERT_EQ(ko_reserve_begins, 1);
	UT_ASSERT_EQ(ko_reserve_checks, 1);
	UT_ASSERT_EQ(release_calls, releases + 1);
	UT_ASSERT_EQ(next_token, 18);
	UT_ASSERT_EQ(wal_calls, 1);
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT_EQ(flush_calls, 0);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_reservation_object_drift_after_flush_never_grants_or_reuses)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservationChange advance = { 0 };
	HwLock lock;
	uint32 granted = 99;

	reservation_owner(&identity, &lock);
	ko_reserve_revoke_on_flush = true;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 4, &granted), InvalidBlockNumber);
	UT_ASSERT_EQ(granted, 0);
	UT_ASSERT_EQ(ko_reserve_begins, 1);
	UT_ASSERT_EQ(ko_reserve_checks, 2);
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(wal_calls, 2);
	UT_ASSERT(cluster_space_reservation_wal_decode(wal_bytes, registered_len, &advance));
	UT_ASSERT_EQ(advance.before.next_block, 0);
	UT_ASSERT_EQ(advance.result.next_block, 4);
	UT_ASSERT_EQ(advance.result_token, 18);
	UT_ASSERT(!pinned && !locked);
	ko_reserve_revoke_on_flush = false;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 2, &granted), 4);
	UT_ASSERT_EQ(granted, 2);
	UT_ASSERT_EQ(ko_reserve_begins, 2);
	UT_ASSERT_EQ(ko_reserve_checks, 4);
	UT_ASSERT_EQ(flush_calls, 2);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_reservation_original_namespace_and_recovery_refuse_before_object_sample)
{
	for (int variant = 0; variant < 4; variant++) {
		ClusterSpaceIdentity identity;
		HwLock lock;
		PGAlignedBlock saved[2];
		uint32 granted = 99;
		unsigned reads;

		reservation_owner(&identity, &lock);
		memcpy(saved, pages, sizeof(saved));
		reads = buffer_reads;
		if (variant == 0)
			cluster_enabled = false;
		if (variant == 1)
			cluster_shared_config = false;
		if (variant == 2)
			shared = false;
		if (variant == 3)
			recovering = true;
		UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 7, &granted), InvalidBlockNumber);
		UT_ASSERT_EQ(granted, 0);
		UT_ASSERT_EQ(ko_reserve_begins, 0);
		UT_ASSERT_EQ(buffer_reads, reads);
		UT_ASSERT_EQ(wal_calls, 1);
		UT_ASSERT_EQ(next_token, 18);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		UT_ASSERT(!pinned && !locked);
	}
}

UT_TEST(test_reservation_other_tiers_keep_original_non_ddl_path)
{
	for (int tier = CLUSTER_IC_TIER_2; tier <= CLUSTER_IC_TIER_3; tier++) {
		ClusterSpaceIdentity identity;
		HwLock lock;
		uint32 granted = 99;

		reservation_owner(&identity, &lock);
		cluster_interconnect_tier = tier;
		ko_reserve_refused = true;
		UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 3, &granted), 0);
		UT_ASSERT_EQ(granted, 3);
		UT_ASSERT_EQ(ko_reserve_begins, 0);
		UT_ASSERT_EQ(ko_reserve_checks, 0);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT(!pinned && !locked);
	}
}

UT_TEST(test_revoked_after_flush_never_grants_or_reuses_the_reservation)
{
	ClusterSpaceIdentity identity;
	HwLock lock;
	uint32 granted = 99;

	reservation_owner(&identity, &lock);
	revoke_on_flush = true;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 4, &granted), InvalidBlockNumber);
	UT_ASSERT_EQ(granted, 0);
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(wal_calls, 2);
	/* The durable but unreturned range is not rolled back. A subsequent
	 * legitimate current-X owner continues after it. */
	revoke_on_flush = false;
	writer_allowed = true;
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 2, &granted), 4);
	UT_ASSERT_EQ(granted, 2);
	UT_ASSERT_EQ(flush_calls, 2);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_reservation_owner_last_block_then_exhausted)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation state = { 0 };
	HwLock lock;
	uint32 granted = 99;

	reservation_owner(&identity, &lock);
	state.identity = identity;
	state.next_block = MaxBlockNumber;
	UT_ASSERT(cluster_space_reservation_page_encode(&state, 17, pages[1].data, BLCKSZ));
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 2, &granted), MaxBlockNumber);
	UT_ASSERT_EQ(granted, 1);
	UT_ASSERT_EQ(cluster_space_reserve(&identity, &lock, 2, &granted), InvalidBlockNumber);
	UT_ASSERT_EQ(granted, 0);
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(wal_calls, 2);
}

static void
reservation_record(XLogReaderState *reader, DecodedXLogRecord *decoded)
{
	ClusterSpaceIdentity identity;
	HwLock lock;
	PGAlignedBlock before;
	uint32 granted;

	reservation_owner(&identity, &lock);
	before = pages[1];
	if (cluster_space_reserve(&identity, &lock, 7, &granted) != 0 || granted != 7)
		abort();
	pages[1] = before;
	memset(reader, 0, sizeof(*reader));
	memset(decoded, 0, sizeof(*decoded));
	decoded->header.xl_rmid = RM_SMGR_ID;
	decoded->header.xl_info = XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE;
	decoded->main_data = (char *)wal_bytes;
	decoded->main_data_len = CLUSTER_SPACE_RESERVATION_WAL_BYTES;
	decoded->max_block_id = -1;
	reader->record = decoded;
	reader->EndRecPtr = UINT64_C(0x20000400);
	reader->cluster_expected_thread_id = 1;
	recovering = reject_current_ref = true;
	dirty_calls = flush_calls = wal_calls = 0;
}

UT_TEST(test_reservation_native_replay_exact_before_and_duplicate)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	PGAlignedBlock identity, result;
	ClusterSpaceReservation reservation;
	ClusterSpaceReservationChange change;
	uint64 token;

	reservation_record(&reader, &decoded);
	identity = page;
	UT_ASSERT(cluster_space_reservation_wal_decode(wal_bytes, CLUSTER_SPACE_RESERVATION_WAL_BYTES,
												   &change));
	/* Numeric LSN order must not hide an exact predecessor. */
	PageSetLSN(pages[1].data, reader.EndRecPtr + 1000);
	UT_ASSERT(cluster_space_relation_redo(&reader));
	UT_ASSERT(cluster_space_reservation_page_decode(pages[1].data, BLCKSZ, SPACE_FORKNUM, 1,
													&change.result.identity.key, &reservation,
													&token));
	UT_ASSERT_EQ(reservation.next_block, 7);
	UT_ASSERT_EQ(token, 18);
	UT_ASSERT_EQ(PageGetLSN(pages[1].data), reader.EndRecPtr);
	UT_ASSERT_EQ(dirty_calls, 1);
	UT_ASSERT_EQ(flush_calls + wal_calls + truncate_calls, 0);
	UT_ASSERT(memcmp(identity.data, page.data, BLCKSZ) == 0);
	result = pages[1];
	/* Also exercise the real rmgr dispatcher for the already-result case. */
	if (token == 18)
		smgr_redo(&reader);
	UT_ASSERT_EQ(dirty_calls, 1);
	UT_ASSERT(memcmp(result.data, pages[1].data, BLCKSZ) == 0);
	UT_ASSERT(!pinned && !locked);
}

UT_TEST(test_reservation_replay_refusal_never_changes_target)
{
	for (int variant = 0; variant < 12; variant++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		PGAlignedBlock saved[2];

		reservation_record(&reader, &decoded);
		if (variant == 0)
			ref.claim.database_incarnation++;
		if (variant == 1)
			reader.cluster_expected_thread_id = 2;
		if (variant == 2)
			cluster_recmerge_apply_foreign = true;
		if (variant == 3)
			decoded.max_block_id = 0;
		if (variant == 4)
			decoded.main_data_len = 24;
		if (variant == 5)
			((PageHeader)pages[1].data)->pd_block_scn++;
		if (variant == 6)
			writer_allowed = false;
		if (variant == 7)
			blocks = 1;
		if (variant >= 8) {
			ClusterSpaceIdentity wrong;
			uint64 token;
			ClusterSpaceReservationChange c;

			UT_ASSERT(cluster_space_reservation_wal_decode(
				wal_bytes, CLUSTER_SPACE_RESERVATION_WAL_BYTES, &c));
			UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
														 &c.result.identity.key, &wrong, &token));
			if (variant == 8)
				wrong.incarnation[15]++;
			if (variant == 9)
				wrong.sequence++;
			UT_ASSERT(cluster_space_identity_page_encode(&wrong, token, page.data, BLCKSZ));
			if (variant == 10)
				memset(page.data, 0, BLCKSZ);
			if (variant == 11)
				page.data[BLCKSZ - 1] = 1;
		}
		memcpy(saved, pages, sizeof(pages));
		UT_ASSERT(!cluster_space_relation_redo(&reader));
		UT_ASSERT(memcmp(saved, pages, sizeof(pages)) == 0);
		UT_ASSERT_EQ(dirty_calls + wal_calls + flush_calls + truncate_calls, 0);
		UT_ASSERT(!pinned && !locked);
	}
}

UT_TEST(test_reservation_opcode_cannot_perform_structural_init)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	ClusterSpaceStructureChange pair;
	PGAlignedBlock saved[2];
	const char *name = smgr_identify(XLOG_SMGR_SPACE_RESERVATION);

	UT_ASSERT(name != NULL);
	if (name != NULL)
		UT_ASSERT(strcmp(name, "SPACE_RESERVATION") == 0);
	reservation_record(&reader, &decoded);
	recovering = reserve_owner = reject_current_ref = false;
	exists = false;
	blocks = 0;
	memset(pages, 0, sizeof(pages));
	UT_ASSERT(cluster_space_relation_create(locator));
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, sizeof(wal_bytes), &pair));
	UT_ASSERT(cluster_space_reservation_wal_encode(&pair.reservation, wal_bytes,
												   CLUSTER_SPACE_RESERVATION_WAL_BYTES));
	recovering = reserve_owner = true;
	dirty_calls = wal_calls = 0;
	memcpy(saved, pages, sizeof(pages));
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT(memcmp(saved, pages, sizeof(pages)) == 0);
	UT_ASSERT_EQ(dirty_calls + wal_calls + flush_calls, 0);
}

UT_TEST(test_private_owner_requires_exact_range_and_releases_hw)
{
	ClusterSpaceIdentity identity;
	HwLock lock;

	reservation_owner(&identity, &lock);
	fail_hw_lock = true;
	UT_ASSERT(!cluster_space_reserve_exact(&identity, 0, 4));
	UT_ASSERT_EQ(wal_calls, 1);
	fail_hw_lock = false;
	UT_ASSERT(cluster_space_reserve_exact(&identity, 0, 4));
	UT_ASSERT(!hw_held);
	/* Another range can never be mistaken for an empty destination. */
	UT_ASSERT(!cluster_space_reserve_exact(&identity, 0, 4));
	UT_ASSERT(!hw_held);
	UT_ASSERT(cluster_space_reserve_exact(&identity, 8, 1));
	UT_ASSERT(!hw_held);
	UT_ASSERT_EQ(flush_calls, 3);
}

UT_TEST(test_private_owner_releases_hw_on_wal_flush_error)
{
	ClusterSpaceIdentity identity;
	HwLock lock;
	volatile bool caught = false;

	reservation_owner(&identity, &lock);
	throw_reserve_flush = true;
	PG_TRY();
	{
		(void)cluster_space_reserve_exact(&identity, 0, 4);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(!hw_held);
	UT_ASSERT_EQ(CritSectionCount, 0);
}

static Relation
native_truncate_relation(void)
{
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation reservation = { 0 };
	HwLock lock;
	Relation rel;

	reservation_owner(&identity, &lock);
	reservation.identity = identity;
	reservation.next_block = 10;
	if (!cluster_space_reservation_page_encode(&reservation, 23, pages[1].data, BLCKSZ))
		abort();
	rel = CreateFakeRelcacheEntry(locator);
	rel->rd_id = locator.relNumber;
	rel->rd_smgr = &storage;
	truncate_owner = true;
	wal_calls = dirty_calls = flush_calls = capture_calls = 0;
	return rel;
}

UT_TEST(test_native_truncate_logs_pair_after_durable_base_before_publish)
{
	ClusterSpaceStructureChange change;
	Relation rel = native_truncate_relation();
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation reservation;
	uint64 token;

	RelationTruncate(rel, 4);
	UT_ASSERT_EQ(capture_calls, 2);
	UT_ASSERT_EQ(wal_info, XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE);
	UT_ASSERT_EQ(main_blocks, 4);
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT_EQ(relation_flushes, 1);
	UT_ASSERT_EQ(fork_syncs, 4);
	UT_ASSERT_EQ(shrink_syncs, 1);
	UT_ASSERT_EQ(invalidations, 1);
	UT_ASSERT_EQ(MyProc->delayChkptFlags, 0);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, registered_len, &change));
	if (registered_len == CLUSTER_SPACE_STRUCTURE_WAL_BYTES) {
		UT_ASSERT(cluster_space_identity_page_decode(
			page.data, BLCKSZ, SPACE_FORKNUM, 0, &change.identity.result.key, &identity, &token));
		UT_ASSERT_EQ(token, change.identity.result_token);
		UT_ASSERT_EQ(identity.sequence, 2);
		UT_ASSERT(memcmp(identity.incarnation, change.identity.expected.incarnation, 16) != 0);
		UT_ASSERT(cluster_space_reservation_page_decode(pages[1].data, BLCKSZ, SPACE_FORKNUM, 1,
														&identity.key, &reservation, &token));
		UT_ASSERT_EQ(reservation.next_block, 4);
		UT_ASSERT_EQ(token, change.identity.result_token);
	}
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_truncate_drains_surviving_origin_bindings_before_new_incarnation)
{
	for (unsigned auxiliary = 0; auxiliary < 2; auxiliary++) {
		Relation rel = native_truncate_relation();
		auxiliary_forks = auxiliary != 0;
		low_binding_resident = true;
		RelationTruncate(rel, 4);
		UT_ASSERT_EQ(base_buffer_invalidations, 1);
		UT_ASSERT(!low_binding_resident);
		UT_ASSERT_EQ(main_blocks, 4);
		UT_ASSERT_EQ(truncate_observations, 1);
		UT_ASSERT_EQ(locked | pinned | CritSectionCount, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_failed_origin_drain_refuses_before_structural_change)
{
	for (int stage = 0; stage < 5; stage++) {
		Relation rel = native_truncate_relation();
		PGAlignedBlock before[2];
		volatile bool caught = false;
		auxiliary_forks = low_binding_resident = true;
		/* The four base forks, then the actual buffer invalidation. */
		fail_base_sync = stage < 3 ? stage : stage == 3 ? SPACE_FORKNUM : -1;
		fail_base_invalidation = stage == 4;
		memcpy(before, pages, sizeof(before));
		PG_TRY();
		{
			RelationTruncate(rel, 4);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(base_buffer_invalidations, stage == 4 ? 1 : 0);
		UT_ASSERT(low_binding_resident);
		UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls, 0);
		UT_ASSERT_EQ(random_calls, 1);
		UT_ASSERT_EQ(locked | pinned | CritSectionCount | MyProc->delayChkptFlags, 0);
		UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
		UT_ASSERT_EQ(main_blocks, 10);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_bad_pair_refuses_before_physical_change)
{
	Relation rel = native_truncate_relation();
	PGAlignedBlock saved[2];
	volatile bool caught = false;

	pages[1].data[BLCKSZ - 1] = 1;
	memcpy(saved, pages, sizeof(pages));
	expecting_error = true;
	PG_TRY();
	{
		RelationTruncate(rel, 4);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(main_blocks, 10);
	UT_ASSERT_EQ(truncate_calls + wal_calls + dirty_calls + invalidations, 0);
	UT_ASSERT(memcmp(saved, pages, sizeof(pages)) == 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_truncate_syncs_all_shrunken_forks_before_identity)
{
	Relation rel = native_truncate_relation();

	auxiliary_forks = true;
	RelationTruncate(rel, 4);
	UT_ASSERT_EQ(shrink_syncs, 3);
	UT_ASSERT_EQ(fork_syncs, 8);
	UT_ASSERT_EQ(truncate_calls, 1);
	UT_ASSERT_EQ(invalidations, 1);
	UT_ASSERT_EQ(fsm_vacuums, 1);
	UT_ASSERT_EQ(MyProc->delayChkptFlags, 0);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_truncate_effect_follows_original_sync_and_space_readback)
{
	for (unsigned aux = 0; aux < 2; aux++) {
		Relation rel = native_truncate_relation();

		auxiliary_forks = aux;
		RelationTruncate(rel, 4);
		UT_ASSERT_EQ(truncate_observations, 1);
		UT_ASSERT_EQ(space_observations, 1);
		UT_ASSERT_EQ(shrink_syncs, aux ? 3 : 1);
		UT_ASSERT(!locked && !pinned);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_failed_sync_does_not_publish_identity)
{
	for (int fork = MAIN_FORKNUM; fork <= VISIBILITYMAP_FORKNUM; fork++) {
		Relation rel = native_truncate_relation();
		PGAlignedBlock before[2];
		volatile bool caught = false;

		auxiliary_forks = true;
		fail_shrink_sync = fork;
		memcpy(before, pages, sizeof(before));
		PG_TRY();
		{
			RelationTruncate(rel, 4);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(shrink_syncs, fork + 1);
		UT_ASSERT_EQ(truncate_observations, 0);
		UT_ASSERT_EQ(main_blocks, 4);
		UT_ASSERT_EQ(truncate_calls, 1);
		UT_ASSERT_EQ(invalidations, 0);
		UT_ASSERT_EQ(MyProc->delayChkptFlags, DELAY_CHKPT_START | DELAY_CHKPT_COMPLETE);
		UT_ASSERT_EQ(CritSectionCount, 1);
		UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
		/* The original critical I/O error terminates the process; no success
		 * or post-publication cleanup is manufactured by this fixture. */
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_persists_new_space_before_exposing_incarnation)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceStructureChange change;
	ClusterSpaceIdentity identity = { 0 };
	ClusterSpaceReservation reservation = { 0 };
	uint64 token = 0;

	RelationTruncate(rel, 4);
	UT_ASSERT_EQ(space_flushes, 2);
	UT_ASSERT_EQ(space_syncs, 1);
	UT_ASSERT_EQ(space_readbacks, 2);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, registered_len, &change));
	UT_ASSERT_EQ(space_observations, 1);
	UT_ASSERT(cluster_space_identity_page_decode(written_space[0].data, BLCKSZ, SPACE_FORKNUM, 0,
												 &change.identity.result.key, &identity, &token));
	UT_ASSERT_EQ(token, change.identity.result_token);
	UT_ASSERT_EQ(identity.sequence, change.identity.result.sequence);
	UT_ASSERT(cluster_space_reservation_page_decode(written_space[1].data, BLCKSZ, SPACE_FORKNUM, 1,
													&change.identity.result.key, &reservation,
													&token));
	UT_ASSERT_EQ(reservation.next_block, 4);
	UT_ASSERT_EQ(token, change.reservation.result_token);
	UT_ASSERT_EQ(invalidations, 1);
	UT_ASSERT_EQ(pinned | locked, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_truncate_space_write_or_sync_error_does_not_complete)
{
	for (int failure = 1; failure <= 3; failure++) {
		Relation rel = native_truncate_relation();
		volatile bool caught = false;

		fail_space_flush = failure <= 2 ? failure : 0;
		fail_space_sync = failure == 3;
		expecting_error = true;
		PG_TRY();
		{
			RelationTruncate(rel, 4);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(space_flushes, failure <= 2 ? failure : 2);
		UT_ASSERT_EQ(space_syncs, failure == 3 ? 1 : 0);
		UT_ASSERT_EQ(invalidations, 0);
		UT_ASSERT_EQ(CritSectionCount, 0);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		/* The fixture intercepts PANIC. Production must terminate before
		 * transaction cleanup exposes this not-yet-durable cached identity
		 * to another backend; ordinary ERROR would fail this assertion. */
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_readback_requires_every_exact_page)
{
	for (int block = 0; block < 2; block++) {
		for (int fault = -1; fault < 5; fault++) {
			Relation rel = native_truncate_relation();
			volatile bool caught = false;
			readback_checksums = true;
			memcpy(before_space_readback, pages, sizeof(pages));
			readback_corrupt_block = fault < 0 ? -1 : block;
			readback_corruption = fault;
			expecting_error = fault >= 0;
			PG_TRY();
			{
				RelationTruncate(rel, 4);
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			expecting_error = false;
			UT_ASSERT_EQ(caught, fault >= 0);
			UT_ASSERT_EQ(space_readbacks, fault < 0 ? 2 : block + 1);
			UT_ASSERT_EQ(space_flushes, 2);
			UT_ASSERT_EQ(space_syncs, 1);
			UT_ASSERT_EQ(main_blocks, 4);
			UT_ASSERT_EQ(space_observations, fault < 0 ? 1 : 0);
			if (fault < 0) {
				UT_ASSERT_EQ(pinned | locked, 0);
				UT_ASSERT_EQ(invalidations, 1);
			} else {
				UT_ASSERT_EQ(reported_level, PANIC);
				UT_ASSERT_EQ(pinned, 3);
				UT_ASSERT_EQ(locked, 3);
				UT_ASSERT_EQ(invalidations, 0);
			}
			FreeFakeRelcacheEntry(rel);
		}
	}
}

UT_TEST(test_native_truncate_readback_io_error_keeps_original_owner)
{
	for (int block = 0; block < 2; block++) {
		Relation rel = native_truncate_relation();
		volatile bool caught = false;
		readback_fail_block = block;
		expecting_error = true;
		PG_TRY();
		{
			RelationTruncate(rel, 4);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(space_readbacks, block + 1);
		UT_ASSERT_EQ(space_observe_calls, 0);
		UT_ASSERT_EQ(truncate_observations, 0);
		UT_ASSERT_EQ(invalidations, 0);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(CritSectionCount, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_truncate_without_shared_space_keeps_original_sync_policy)
{
	for (int variant = 0; variant < 2; variant++) {
		Relation rel = native_truncate_relation();
		PGAlignedBlock before[2];

		if (variant == 0)
			cluster_shared_config = false;
		else
			shared = false;
		auxiliary_forks = true;
		memcpy(before, pages, sizeof(before));
		RelationTruncate(rel, 4);
		UT_ASSERT_EQ(wal_info, XLOG_SMGR_TRUNCATE | XLR_SPECIAL_REL_UPDATE);
		UT_ASSERT_EQ(shrink_syncs + fork_syncs + relation_flushes, 0);
		UT_ASSERT_EQ(base_buffer_invalidations, 0);
		UT_ASSERT_EQ(truncate_calls, 1);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT_EQ(main_blocks, 4);
		UT_ASSERT_EQ(MyProc->delayChkptFlags, 0);
		UT_ASSERT_EQ(CritSectionCount, 0);
		UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_physical_truncate_uses_original_forks_without_local_wal_flush)
{
	for (int aux = 0; aux < 2; aux++) {
		xl_smgr_truncate truncate = { 4, locator, SMGR_TRUNCATE_ALL };

		reset();
		recovering = cold_truncate_fixture = true;
		auxiliary_forks = aux;
		pinned = locked = 3;
		UT_ASSERT(smgr_redo_cold_truncate(&truncate, cold_batch));
		UT_ASSERT_EQ(truncate_calls, 1);
		UT_ASSERT_EQ(main_blocks, 4);
		UT_ASSERT_EQ(shrink_syncs, aux ? 3 : 1);
		UT_ASSERT_EQ(flush_calls + main_create_calls + dirty_calls, 0);
		UT_ASSERT_EQ(fake_allocations, fake_frees);
		UT_ASSERT(fake_relation == NULL);
		UT_ASSERT_EQ(CritSectionCount, 0);
	}
}

UT_TEST(test_cold_physical_preflight_checks_vm_without_truncation_or_fsm_writes)
{
	for (int bad = 0; bad < 4; bad++) {
		xl_smgr_truncate truncate = { 4, locator, SMGR_TRUNCATE_ALL };
		reset();
		recovering = cold_truncate_fixture = auxiliary_forks = true;
		pinned = locked = 3;
		if (bad == 1)
			cold_truncate_permitted = false;
		if (bad == 2)
			cold_vm_clear = false;
		if (bad == 3)
			cold_main_missing = true;
		UT_ASSERT_EQ(smgr_cold_truncate_preflight(&truncate, cold_batch), bad == 0);
		UT_ASSERT_EQ(truncate_calls + shrink_syncs + flush_calls + main_create_calls + dirty_calls
						 + fsm_vacuums,
					 0);
		UT_ASSERT_EQ(main_blocks, 10);
		UT_ASSERT_EQ(fake_allocations, fake_frees);
	}
}

UT_TEST(test_cold_physical_truncate_refuses_owner_and_vm_before_shrink)
{
	for (int variant = 0; variant < 4; variant++) {
		xl_smgr_truncate truncate = { 4, locator, SMGR_TRUNCATE_ALL };

		reset();
		recovering = cold_truncate_fixture = auxiliary_forks = true;
		pinned = locked = 3;
		if (variant == 0)
			cold_truncate_permitted = false;
		if (variant == 1)
			cold_vm_clear = false;
		if (variant == 2)
			cold_vm_stale = true;
		if (variant == 3)
			truncate.flags = SMGR_TRUNCATE_HEAP;
		UT_ASSERT(!smgr_redo_cold_truncate(&truncate, cold_batch));
		UT_ASSERT_EQ(truncate_calls + shrink_syncs + flush_calls + main_create_calls + dirty_calls,
					 0);
		UT_ASSERT_EQ(main_blocks, 10);
		UT_ASSERT_EQ(fake_allocations, fake_frees);
		UT_ASSERT(fake_relation == NULL);
	}
}

UT_TEST(test_cold_physical_truncate_never_grows_a_short_or_retained_main)
{
	for (BlockNumber prior = 0; prior <= 2; prior++) {
		xl_smgr_truncate truncate = { 4, locator, SMGR_TRUNCATE_ALL };

		reset();
		recovering = cold_truncate_fixture = true;
		pinned = locked = 3;
		main_blocks = prior;
		UT_ASSERT(smgr_redo_cold_truncate(&truncate, cold_batch));
		UT_ASSERT_EQ(main_blocks, prior);
		UT_ASSERT_EQ(truncate_calls, 0);
		UT_ASSERT_EQ(shrink_syncs, 1);
		UT_ASSERT_EQ(flush_calls + main_create_calls, 0);
		UT_ASSERT_EQ(fake_allocations, fake_frees);
	}
}

UT_TEST(test_cold_physical_truncate_touches_only_named_forks)
{
	for (int flags = 1; flags <= SMGR_TRUNCATE_ALL; flags++) {
		xl_smgr_truncate truncate = { 4, locator, flags };

		reset();
		recovering = cold_truncate_fixture = auxiliary_forks = true;
		cold_fork_flags = flags;
		pinned = locked = 3;
		cold_vm_clear = (flags & SMGR_TRUNCATE_VM) != 0;
		UT_ASSERT(smgr_redo_cold_truncate(&truncate, cold_batch));
		UT_ASSERT_EQ(main_blocks, (flags & SMGR_TRUNCATE_HEAP) ? 4 : 10);
		UT_ASSERT_EQ(cold_fsm_size, (flags & SMGR_TRUNCATE_FSM) ? 1 : 8);
		UT_ASSERT_EQ(cold_vm_size, (flags & SMGR_TRUNCATE_VM) ? 1 : 3);
		UT_ASSERT_EQ(cold_vm_reads, (flags & SMGR_TRUNCATE_VM) ? 1 : 0);
		UT_ASSERT_EQ(cold_synced_forks, cold_truncated_forks);
		UT_ASSERT_EQ(fsm_vacuums, (flags & SMGR_TRUNCATE_FSM) ? 1 : 0);
		UT_ASSERT_EQ(flush_calls + main_create_calls, 0);
		UT_ASSERT_EQ(fake_allocations, fake_frees);
	}
}

UT_TEST(test_cold_physical_truncate_leaves_already_short_forks_alone)
{
	xl_smgr_truncate truncate = { 4, locator, SMGR_TRUNCATE_ALL };

	reset();
	recovering = cold_truncate_fixture = auxiliary_forks = true;
	pinned = locked = 3;
	main_blocks = 3;
	cold_fsm_size = cold_vm_size = 1;
	UT_ASSERT(smgr_redo_cold_truncate(&truncate, cold_batch));
	UT_ASSERT_EQ(truncate_calls + fsm_vacuums, 0);
	UT_ASSERT_EQ(shrink_syncs, 3);
	UT_ASSERT_EQ(main_blocks, 3);
	UT_ASSERT_EQ(cold_fsm_size, 1);
	UT_ASSERT_EQ(cold_vm_size, 1);
	UT_ASSERT_EQ(fake_allocations, fake_frees);
}

static void
emit_drop_commit(ClusterSpaceDropState *state, const RelFileLocator *deletes, int count)
{
	uint32 len;
	const char *data = cluster_space_drop_wal(state, &len);

	XactLogCommitRecord(1, 0, NULL, count, unconstify(RelFileLocator *, deletes), 0, NULL, 0, NULL,
						false, 0, InvalidTransactionId, NULL, InvalidScn, NULL, data, len);
}

/* Direct commit fixtures include the native pre-commit object barrier.
 * Its opaque owner matching is exercised by test_cluster_ko_stop. */
static ClusterSpaceDropState *
prepare_original_drop(const RelFileLocator *deletes, int count)
{
	cluster_ko_flush_and_wait_ack(locator, RELPERSISTENCE_PERMANENT);
	return cluster_space_drop_prepare(deletes, count);
}

UT_TEST(test_registered_drop_record_is_not_physical_write_permission)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	PGAlignedBlock saved[2];
	volatile bool caught = false;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state == NULL) {
		FreeFakeRelcacheEntry(rel);
		return;
	}
	memcpy(saved, pages, sizeof(saved));
	START_CRIT_SECTION();
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	emit_drop_commit(state, &locator, 1);
	XLogFlush(UINT64_C(0x10000300));
	expecting_error = expect_publish_guard = true;
	PG_TRY();
	{
		cluster_space_drop_publish(state, UINT64_C(0x10000300));
	}
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	expecting_error = expect_publish_guard = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(reported_level, PANIC);
	UT_ASSERT_EQ(dirty_calls + capture_calls, 0);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	MyProc->delayChkptFlags = 0;
	END_CRIT_SECTION();
	cluster_space_drop_finish(state);
	UT_ASSERT_EQ(space_flushes + space_syncs + space_readbacks + space_observations, 0);
	UT_ASSERT_EQ(pinned | locked, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_record_preparation_releases_both_pages_before_return)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	PGAlignedBlock saved[2];
	uint32 length;
	unsigned releases = release_calls;

	drop_owner = true;
	memcpy(saved, pages, sizeof(saved));
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state != NULL) {
		UT_ASSERT_EQ(pinned | locked, 0);
		UT_ASSERT_EQ(release_calls, releases + 2);
		UT_ASSERT(cluster_space_drop_wal(state, &length) != NULL);
		UT_ASSERT_EQ(length, sizeof(uint32) + CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
		UT_ASSERT_EQ(dirty_calls + wal_calls + capture_calls + space_observations, 0);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		cluster_space_drop_finish(state);
		UT_ASSERT_EQ(release_calls, releases + 2);
	}
	UT_ASSERT_EQ(pinned | locked, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_resume_rejects_changed_reservation_without_replacing_record)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	ClusterSpaceStructureChange change;
	PGAlignedBlock changed[2];
	uint8 saved[sizeof(uint32) + CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	const char *wal;
	uint32 length;
	uint64 token;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state == NULL) {
		FreeFakeRelcacheEntry(rel);
		return;
	}
	wal = cluster_space_drop_wal(state, &length);
	UT_ASSERT(length == sizeof(saved));
	memcpy(saved, wal, sizeof(saved));
	UT_ASSERT(cluster_space_structure_wal_decode(wal + sizeof(uint32),
		CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change));
	change.reservation.before.next_block++;
	UT_ASSERT(cluster_space_reservation_page_encode(&change.reservation.before,
		change.reservation.before_token, pages[1].data, BLCKSZ));
	memcpy(changed, pages, sizeof(changed));
	token = next_token;
	UT_ASSERT(!cluster_space_drop_authorize(state));
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT_EQ(next_token, token);
	UT_ASSERT(memcmp(wal, saved, sizeof(saved)) == 0);
	UT_ASSERT(memcmp(changed, pages, sizeof(changed)) == 0);
	UT_ASSERT_EQ(dirty_calls + wal_calls + capture_calls + space_observations, 0);
	cluster_space_drop_finish(state);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_resume_preserves_record_and_requires_both_exact_predecessors)
{
	for (unsigned fault = 0; fault < 10; fault++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		ClusterSpaceStructureChange change;
		PGAlignedBlock changed[2], original[2];
		uint8 saved[sizeof(uint32) + CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
		const char *wal;
		uint32 length;
		uint64 token;

		drop_owner = true;
		state = prepare_original_drop(&locator, 1);
		UT_ASSERT(state != NULL);
		if (state == NULL) { FreeFakeRelcacheEntry(rel); continue; }
		wal = cluster_space_drop_wal(state, &length);
		UT_ASSERT_EQ(length, sizeof(saved));
		memcpy(saved, wal, sizeof(saved));
		memcpy(original, pages, sizeof(original));
		UT_ASSERT(cluster_space_structure_wal_decode(wal + sizeof(uint32),
			CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change));
		if (fault == 0) {
			change.identity.expected.incarnation[0] ^= 1;
			UT_ASSERT(cluster_space_identity_page_encode(&change.identity.expected,
				change.identity.before_token, page.data, BLCKSZ));
		} else if (fault == 1) {
			UT_ASSERT(cluster_space_identity_page_encode(&change.identity.expected,
				change.identity.before_token + 1, page.data, BLCKSZ));
		} else if (fault == 2) {
			UT_ASSERT(cluster_space_reservation_page_encode(&change.reservation.before,
				change.reservation.before_token + 1, pages[1].data, BLCKSZ));
		} else if (fault == 3 || fault == 4) {
			pages[fault - 3].data[BLCKSZ - 1] ^= 1;
		} else if (fault == 5) {
			UT_ASSERT(cluster_space_identity_page_encode(&change.identity.result,
				change.identity.result_token, page.data, BLCKSZ));
		} else if (fault == 6) {
			UT_ASSERT(cluster_space_reservation_page_encode(&change.reservation.result,
				change.reservation.result_token, pages[1].data, BLCKSZ));
		} else if (fault == 7) {
			uint8 applied;
			UT_ASSERT_EQ(cluster_space_structure_apply(&change, &change.identity.expected.key,
				page.data, pages[1].data, BLCKSZ, &applied), CLUSTER_SPACE_IDENTITY_APPLY);
			UT_ASSERT_EQ(applied, 3);
		} else if (fault == 8)
			exists = false;
		else
			blocks = 1;
		memcpy(changed, pages, sizeof(changed));
		token = next_token;
		UT_ASSERT(!cluster_space_drop_authorize(state));
		UT_ASSERT_EQ(pinned | locked, 0);
		UT_ASSERT_EQ(next_token, token);
		UT_ASSERT_EQ(ko_structure_claims, 1);
		UT_ASSERT(memcmp(wal, saved, sizeof(saved)) == 0);
		UT_ASSERT(memcmp(changed, pages, sizeof(changed)) == 0);
		UT_ASSERT_EQ(dirty_calls + wal_calls + capture_calls + space_observations, 0);
		/* Restore the exact predecessor; retry consumes the same private
		 * record and original operation, without a new claim or token. */
		memcpy(pages, original, sizeof(original));
		exists = true;
		blocks = 2;
		UT_ASSERT(cluster_space_drop_authorize(state));
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(next_token, token);
		UT_ASSERT_EQ(ko_structure_claims, 1);
		UT_ASSERT(memcmp(wal, saved, sizeof(saved)) == 0);
		cluster_space_drop_finish(state);
		UT_ASSERT_EQ(pinned | locked, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_drop_resume_rechecks_permission_after_page_acquisition)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	PGAlignedBlock saved[2];
	uint64 token;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state == NULL) { FreeFakeRelcacheEntry(rel); return; }
	memcpy(saved, pages, sizeof(saved));
	token = next_token;
	ko_drop_write_revoke_on_read = true;
	UT_ASSERT(!cluster_space_drop_authorize(state));
	UT_ASSERT_EQ(ko_drop_write_checks, 2);
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT_EQ(next_token, token);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT_EQ(dirty_calls + wal_calls + capture_calls + space_observations, 0);
	cluster_space_drop_finish(state);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_resume_read_error_retains_original_cleanup_without_publication)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	PGAlignedBlock saved[2];
	volatile bool caught = false;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state == NULL) { FreeFakeRelcacheEntry(rel); return; }
	memcpy(saved, pages, sizeof(saved));
	drop_resume_read_error = 1;
	PG_TRY(); { (void)cluster_space_drop_authorize(state); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught);
	/* The first pin/content lock belongs to the original cleanup owner;
	 * an ERROR is not a clean refusal or a successful physical handoff. */
	UT_ASSERT_EQ(pinned, 1);
	UT_ASSERT_EQ(locked, 1);
	UT_ASSERT_EQ(ko_drop_write_checks, 1);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT_EQ(dirty_calls + wal_calls + capture_calls + space_observations, 0);
	drop_resume_read_error = -1;
	cluster_space_drop_finish(state);
	UT_ASSERT_EQ(pinned | locked, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_write_refusal_keeps_private_record_and_expires_previous_permission)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		PGAlignedBlock saved[2];
		const char *wal;
		uint32 len;
		volatile bool caught = false;

		drop_owner = true;
		state = prepare_original_drop(&locator, 1);
		UT_ASSERT(state != NULL);
		if (state == NULL) {
			FreeFakeRelcacheEntry(rel);
			continue;
		}
		memcpy(saved, pages, sizeof(saved));
		wal = cluster_space_drop_wal(state, &len);
		UT_ASSERT(wal != NULL && len == sizeof(uint32) + CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
		if (fault != 0)
			UT_ASSERT(cluster_space_drop_authorize(state));
		ko_drop_write_allowed = false;
		if (fault == 2)
			CritSectionCount = 1;
		UT_ASSERT(!cluster_space_drop_authorize(state));
		CritSectionCount = 0;
		UT_ASSERT_EQ(ko_drop_write_checks, fault == 0 ? 1 : fault == 1 ? 3 : 2);
		UT_ASSERT_EQ(dirty_calls + capture_calls + wal_calls + space_observations, 0);
		UT_ASSERT_EQ(pinned, fault == 2 ? 3 : 0);
		UT_ASSERT_EQ(locked, fault == 2 ? 3 : 0);
		START_CRIT_SECTION();
		MyProc->delayChkptFlags |= DELAY_CHKPT_START;
		emit_drop_commit(state, &locator, 1);
		XLogFlush(UINT64_C(0x10000300));
		expecting_error = expect_publish_guard = true;
		PG_TRY(); { cluster_space_drop_publish(state, UINT64_C(0x10000300)); }
		PG_CATCH(); { caught = true; }
		PG_END_TRY();
		expecting_error = expect_publish_guard = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(dirty_calls + capture_calls, 0);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		MyProc->delayChkptFlags = 0;
		END_CRIT_SECTION();
		cluster_space_drop_finish(state);
		UT_ASSERT_EQ(pinned | locked, 0);
		UT_ASSERT_EQ(space_flushes + space_syncs + space_readbacks, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_drop_pair_stays_live_until_native_commit_is_durable)
{
	Relation rel = native_truncate_relation();
	RelFileLocator deletes[2] = { locator, locator };
	ClusterSpaceDropState *state;
	ClusterSpaceStructureChange change;
	ClusterSpaceIdentity identity;
	ClusterSpaceReservation reservation;
	PGAlignedBlock saved[2];
	uint64 token;

	drop_owner = true;
	memcpy(saved, pages, sizeof(saved));
	state = prepare_original_drop(deletes, 2);
	UT_ASSERT(state != NULL);
	if (state == NULL) {
		FreeFakeRelcacheEntry(rel);
		return;
	}
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT_EQ(wal_calls + dirty_calls, 0);
	UT_ASSERT(cluster_space_drop_authorize(state));
	START_CRIT_SECTION();
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	emit_drop_commit(state, deletes, 2);
	UT_ASSERT_EQ(dirty_calls, 0);
	UT_ASSERT_EQ(wal_calls, 1); /* Native pending delete can contain duplicates. */
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	XLogFlush(UINT64_C(0x10000300)); /* Original forced COMMIT flush. */
	cluster_space_drop_publish(state, UINT64_C(0x10000300));
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT_EQ(capture_calls, 2);
	UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, registered_len, &change));
	UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
												 &change.identity.result.key, &identity, &token));
	UT_ASSERT_EQ(identity.state, CLUSTER_SPACE_IDENTITY_TOMBSTONED);
	UT_ASSERT_EQ(identity.sequence, 2);
	UT_ASSERT_EQ(token, change.identity.result_token);
	UT_ASSERT(memcmp(identity.incarnation, change.identity.expected.incarnation, 16) == 0);
	UT_ASSERT(cluster_space_reservation_page_decode(pages[1].data, BLCKSZ, SPACE_FORKNUM, 1,
													&identity.key, &reservation, &token));
	UT_ASSERT_EQ(reservation.next_block, 10);
	UT_ASSERT_EQ(PageGetLSN(page.data), UINT64_C(0x10000300));
	UT_ASSERT_EQ(PageGetLSN(pages[1].data), UINT64_C(0x10000300));
	MyProc->delayChkptFlags &= ~DELAY_CHKPT_START;
	END_CRIT_SECTION();
	cluster_space_drop_finish(state);
	UT_ASSERT_EQ(unlink_calls + truncate_calls + relation_flushes, 0);
	UT_ASSERT_EQ(space_flushes, 2);
	UT_ASSERT_EQ(space_syncs, 1);
	UT_ASSERT_EQ(space_readbacks, 2);
	UT_ASSERT_EQ(fork_syncs, 1);
	UT_ASSERT_EQ(space_observations, 1);
	UT_ASSERT(!locked && !pinned);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_precommit_failure_or_abandonment_preserves_live_pages)
{
	for (int corrupt = 0; corrupt <= 1; corrupt++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		PGAlignedBlock saved[2];

		drop_owner = true;
		if (corrupt)
			pages[1].data[BLCKSZ - 1] = 1;
		memcpy(saved, pages, sizeof(saved));
		state = prepare_original_drop(&locator, 1);
		UT_ASSERT((state != NULL) == !corrupt);
		if (state != NULL)
			cluster_space_drop_finish(state);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		UT_ASSERT_EQ(unlink_calls + truncate_calls + wal_calls + dirty_calls, 0);
		UT_ASSERT_EQ(space_flushes + space_syncs + space_readbacks, 0);
		UT_ASSERT(!locked && !pinned);
		FreeFakeRelcacheEntry(rel);
	}
}

static ClusterSpaceDropState *
publish_drop_for_finish(void)
{
	ClusterSpaceDropState *state;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	if (state == NULL)
		abort();
	UT_ASSERT(cluster_space_drop_authorize(state));
	START_CRIT_SECTION();
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	emit_drop_commit(state, &locator, 1);
	XLogFlush(UINT64_C(0x10000300));
	cluster_space_drop_publish(state, UINT64_C(0x10000300));
	MyProc->delayChkptFlags = 0;
	END_CRIT_SECTION();
	return state;
}

/* The linked publisher must reject invalid invocation in production as well
 * as cassert builds. The fixture catches PANIC to inspect the untouched owner;
 * an assertion alone deliberately fails this test. */
UT_TEST(test_drop_publication_requires_durable_critical_owner_at_runtime)
{
	for (unsigned fault = 0; fault < 6; fault++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		PGAlignedBlock saved[2];
		unsigned dirties, captures;
		volatile bool caught = false;

		drop_owner = true;
		state = fault == 5 ? publish_drop_for_finish() : prepare_original_drop(&locator, 1);
		UT_ASSERT(state != NULL);
		if (state == NULL) {
			FreeFakeRelcacheEntry(rel);
			continue;
		}
		if (fault != 5)
			UT_ASSERT(cluster_space_drop_authorize(state));
		memcpy(saved, pages, sizeof(saved));
		dirties = dirty_calls;
		captures = capture_calls;
		CritSectionCount = fault == 1 ? 0 : 1;
		MyProc->delayChkptFlags = fault == 2 ? 0 : DELAY_CHKPT_START;
		expecting_error = expect_publish_guard = true;
		PG_TRY();
		{
			cluster_space_drop_publish(fault == 0 ? NULL : state,
				fault == 3 ? InvalidXLogRecPtr : UINT64_C(0x10000300));
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = expect_publish_guard = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(publish_guard_assertions, 0);
		UT_ASSERT_EQ(dirty_calls, dirties);
		UT_ASSERT_EQ(capture_calls, captures);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(unlink_calls + truncate_calls, 0);
		CritSectionCount = 0;
		MyProc->delayChkptFlags = 0;
		cluster_space_drop_finish(state);
		UT_ASSERT_EQ(pinned | locked, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_drop_durable_finish_io_failure_keeps_original_owner)
{
	for (int failure = 0; failure < 5; failure++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state = publish_drop_for_finish();
		PGAlignedBlock published[2];
		volatile bool caught = false;
		unsigned releases = release_calls;

		memcpy(published, pages, sizeof(published));
		fail_space_flush = failure < 2 ? failure + 1 : 0;
		fail_space_sync = failure == 2;
		readback_fail_block = failure >= 3 ? failure - 3 : -1;
		expecting_error = true;
		PG_TRY();
		{
			cluster_space_drop_finish(state);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(space_flushes, failure < 2 ? failure + 1 : 2);
		UT_ASSERT_EQ(space_syncs, failure >= 2 ? 1 : 0);
		UT_ASSERT_EQ(space_readbacks, failure >= 3 ? failure - 2 : 0);
		UT_ASSERT_EQ(space_observe_calls, 0);
		UT_ASSERT_EQ(truncate_observations, 0);
		UT_ASSERT_EQ(release_calls, releases);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		UT_ASSERT_EQ(CritSectionCount, 0);
		UT_ASSERT_EQ(unlink_calls + invalidations, 0);
		UT_ASSERT_EQ(memcmp(published, pages, sizeof(published)), 0);
		/* Intercept PANIC only in this fixture. A durable COMMIT cannot be
		 * turned into abort or let unlink proceed after an unproved write. */
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_drop_durable_finish_requires_each_exact_page)
{
	for (int block = 0; block < 2; block++) {
		for (int fault = -1; fault < 5; fault++) {
			Relation rel = native_truncate_relation();
			ClusterSpaceDropState *state;
			volatile bool caught = false;

			readback_checksums = true;
			memcpy(before_space_readback, pages, sizeof(pages));
			state = publish_drop_for_finish();
			readback_corrupt_block = fault < 0 ? -1 : block;
			readback_corruption = fault;
			expecting_error = fault >= 0;
			PG_TRY();
			{
				cluster_space_drop_finish(state);
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			expecting_error = false;
			UT_ASSERT_EQ(caught, fault >= 0);
			UT_ASSERT_EQ(space_flushes, 2);
			UT_ASSERT_EQ(space_syncs, 1);
			UT_ASSERT_EQ(space_readbacks, fault < 0 ? 2 : block + 1);
			UT_ASSERT_EQ(space_observations, fault < 0 ? 1 : 0);
			UT_ASSERT_EQ(unlink_calls + truncate_calls + invalidations, 0);
			if (fault < 0)
				UT_ASSERT_EQ(pinned | locked, 0);
			else {
				UT_ASSERT_EQ(reported_level, PANIC);
				UT_ASSERT_EQ(pinned, 3);
				UT_ASSERT_EQ(locked, 3);
			}
			FreeFakeRelcacheEntry(rel);
		}
	}
}

UT_TEST(test_native_structure_observation_needs_attribution_and_stable_native_flush)
{
	for (unsigned drop = 0; drop < 2; drop++) {
		for (unsigned fault = 0; fault < 5; fault++) {
			Relation rel = native_truncate_relation();
			volatile bool caught = false;
			observation_fault = fault;
			if (fault == 1)
				capture_result = CLUSTER_PAGE_WAL_UNATTRIBUTED;
			if (drop) {
				ClusterSpaceDropState *state = publish_drop_for_finish();
				expecting_error = fault != 0;
				PG_TRY();
				{
					cluster_space_drop_finish(state);
				}
				PG_CATCH();
				{
					caught = true;
				}
				PG_END_TRY();
				expecting_error = false;
			} else
				RelationTruncate(rel, 4);
			UT_ASSERT_EQ(caught, drop && fault != 0);
			UT_ASSERT_EQ(space_readbacks, 2);
			UT_ASSERT_EQ(space_observe_calls, fault == 0 || fault == 4 ? 1 : 0);
			UT_ASSERT_EQ(space_observations, fault == 0 ? 1 : 0);
			UT_ASSERT_EQ(truncate_observations, !drop && fault == 0 ? 1 : 0);
			if (drop && fault != 0) {
				UT_ASSERT_EQ(pinned, 3);
				UT_ASSERT_EQ(locked, 3);
				UT_ASSERT_EQ(reported_level, PANIC);
			} else {
				UT_ASSERT_EQ(pinned | locked, 0);
				UT_ASSERT_EQ(reported_level, 0);
			}
			FreeFakeRelcacheEntry(rel);
		}
	}
}

UT_TEST(test_native_drop_requires_final_space_observation_before_release)
{
	for (unsigned fault = 1; fault < 5; fault++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		volatile bool caught = false;

		observation_fault = fault;
		if (fault == 1)
			capture_result = CLUSTER_PAGE_WAL_UNATTRIBUTED;
		state = publish_drop_for_finish();
		expecting_error = true;
		PG_TRY();
		{
			cluster_space_drop_finish(state);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(unlink_calls + invalidations, 0);
		UT_ASSERT_EQ(pinned, 3);
		UT_ASSERT_EQ(locked, 3);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_deferred_record_requires_known_original_mode_and_commit)
{
	for (unsigned unknown = 0; unknown < 2; unknown++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;

		drop_owner = committed_drop_mode = true;
		drop_mode_unknown = unknown;
		state = prepare_original_drop(&locator, 1);
		UT_ASSERT((state == NULL) == (unknown != 0));
		UT_ASSERT_EQ(dirty_calls + space_flushes + space_syncs + space_observations, 0);
		UT_ASSERT_EQ(pinned | locked, 0);
		if (state != NULL) {
			UT_ASSERT(cluster_space_drop_is_deferred_v4(state));
			UT_ASSERT(!cluster_space_drop_committed_owner_v4(state,
				(ClusterKoCompletionV2 *)&ko_handle));
			/* A later fixture mode change cannot reclassify the preparation. */
			committed_drop_mode = false;
			UT_ASSERT(cluster_space_drop_is_deferred_v4(state));
			cluster_space_drop_finish(state);
		}
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_commit_logs_decides_and_publishes_before_checkpoint_release)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *space_drop = NULL;
	ClusterSpaceDropState *deferred_space_drop = NULL;
	ClusterSpaceDropState **deferred_drop = &deferred_space_drop;
	const char *space_drop_data = NULL;
	uint32 space_drop_len = 0;
	bool wrote_xlog = true, markXidCommitted = true, forceSyncCommit = false;
	bool RelcacheInitFileInval = false, has_tt_fold = false, commit_record_flushed = false;
	bool tt_stamp_staged = false;
	int nchildren = 0, nrels = 1, ndroppedstats = 0, nmsgs = 0;
	int synchronous_commit = SYNCHRONOUS_COMMIT_OFF;
	TransactionId xid = 501, *children = NULL;
	RelFileLocator *rels = &locator;
	xl_xact_stats_item *droppedstats = NULL;
	SharedInvalidationMessage *invalMessages = NULL;
	SCN commit_scn = InvalidScn, tt_commit_scn = InvalidScn;
	xl_xact_tt_commit tt_fold = { 0 };
	ClusterSpaceIdentity identity;
	ClusterSpaceIdentityKey expected;
	uint64 token;

	drop_owner = true;
	UT_ASSERT(cluster_space_relation_read_identity(locator, &identity));
	expected = identity.key;
	native_owner = true;
	storage.smgr_owner = &rel->rd_smgr;
	RelationDropStorage(rel);
	nrels = smgrGetPendingDeletes(true, &rels);
	UT_ASSERT_EQ(nrels, 1);
#include "test_cluster_space_commit.inc"
	UT_ASSERT_EQ(ko_drop_write_checks, 2);
	UT_ASSERT_EQ(native_commits, 1);
	UT_ASSERT_EQ(commit_decisions, 1);
	UT_ASSERT_EQ(dirty_calls, 2);
	UT_ASSERT(commit_record_flushed);
	UT_ASSERT_EQ(MyProc->delayChkptFlags, 0);
	UT_ASSERT_EQ(CritSectionCount, 0);
	UT_ASSERT(space_drop == NULL);
	UT_ASSERT(!pinned && !locked);
	UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0, &expected,
												 &identity, &token));
	UT_ASSERT_EQ(identity.state, CLUSTER_SPACE_IDENTITY_TOMBSTONED);
	if (space_drop != NULL)
		cluster_space_drop_finish(space_drop); /* Release the pre-fix RED fixture. */
	smgrDoPendingDeletes(true);
	UT_ASSERT_EQ(unlink_calls, 1);
	pfree(rels);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_committed_drop_records_wal_without_precommit_physical_authorization)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *space_drop = NULL;
	ClusterSpaceDropState *deferred_space_drop = NULL;
	ClusterSpaceDropState **deferred_drop = &deferred_space_drop;
	volatile bool caught = false;
	const char *space_drop_data = NULL;
	uint32 space_drop_len = 0;
	bool wrote_xlog = true, markXidCommitted = true, forceSyncCommit = false;
	bool RelcacheInitFileInval = false, has_tt_fold = false, commit_record_flushed = false;
	bool tt_stamp_staged = false;
	int nchildren = 0, nrels = 1, ndroppedstats = 0, nmsgs = 0;
	int synchronous_commit = SYNCHRONOUS_COMMIT_OFF;
	TransactionId xid = 501, *children = NULL;
	RelFileLocator *rels = &locator;
	xl_xact_stats_item *droppedstats = NULL;
	SharedInvalidationMessage *invalMessages = NULL;
	SCN commit_scn = InvalidScn, tt_commit_scn = InvalidScn;
	xl_xact_tt_commit tt_fold = { 0 };
	ClusterSpaceIdentity identity;
	ClusterSpaceIdentityKey expected;
	uint64 token;

	drop_owner = committed_drop_mode = true;
	ko_drop_write_allowed = false;
	UT_ASSERT(cluster_space_relation_read_identity(locator, &identity));
	expected = identity.key;
	native_owner = true;
	storage.smgr_owner = &rel->rd_smgr;
	RelationDropStorage(rel);
	nrels = smgrGetPendingDeletes(true, &rels);
	UT_ASSERT_EQ(nrels, 1);
expecting_error = true;
	PG_TRY(); {
#include "test_cluster_space_commit.inc"
	}
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(!caught);
	UT_ASSERT_EQ(ko_drop_write_checks, 0);
	UT_ASSERT_EQ(native_commits, 1);
	UT_ASSERT_EQ(commit_decisions, 1);
	UT_ASSERT_EQ(dirty_calls + space_flushes + space_syncs + space_readbacks + space_observations, 0);
	UT_ASSERT(commit_record_flushed);
	UT_ASSERT_EQ(MyProc->delayChkptFlags | CritSectionCount | pinned | locked, 0);
	UT_ASSERT(space_drop == NULL && deferred_space_drop != NULL);
	if (deferred_space_drop != NULL) {
		uint32 length;
		char *record = (char *)cluster_space_drop_wal(deferred_space_drop, &length);
		uint8 saved = record[0];

		UT_ASSERT(cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&ko_handle));
		UT_ASSERT(!cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&token));
		UT_ASSERT(!cluster_space_drop_committed_owner_v4(NULL,
			(ClusterKoCompletionV2 *)&ko_handle));
		/* Neither a different serialized count nor changed original payload
		 * may authorize this collector. Restore only the test's corruption. */
		record[0] ^= 1;
		UT_ASSERT(!cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&ko_handle));
		record[0] = saved;
		record[length - 1] ^= 1;
		UT_ASSERT(!cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&ko_handle));
		record[length - 1] ^= 1;
		flush_calls = 0;
		UT_ASSERT(!cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&ko_handle));
		flush_calls = 1;
		UT_ASSERT(cluster_space_drop_committed_owner_v4(deferred_space_drop,
			(ClusterKoCompletionV2 *)&ko_handle));
	}
	UT_ASSERT(cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0, &expected,
											 &identity, &token));
	UT_ASSERT_EQ(identity.state, CLUSTER_SPACE_IDENTITY_LIVE);
	/* No native deletion is authorized by a recorded COMMIT alone. */
	UT_ASSERT_EQ(unlink_calls, 0);
	if (space_drop != NULL)
		cluster_space_drop_finish(space_drop);
	if (deferred_space_drop != NULL)
		cluster_space_drop_finish(deferred_space_drop);
	pfree(rels);
	FreeFakeRelcacheEntry(rel);
}

static Relation
drop_replay_record(XLogReaderState *reader, DecodedXLogRecord *decoded)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	if (state == NULL)
		abort();
	START_CRIT_SECTION();
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	emit_drop_commit(state, &locator, 1);
	/* Crash cut after COMMIT WAL, before publishing SPACE or unlinking.
	 * Restart begins at this record with no preceding intent state. */
	MyProc->delayChkptFlags = 0;
	END_CRIT_SECTION();
	cluster_space_drop_finish(state);
	memset(reader, 0, sizeof(*reader));
	memset(decoded, 0, sizeof(*decoded));
	decoded->header.xl_rmid = RM_XACT_ID;
	decoded->header.xl_info = wal_info;
	decoded->header.xl_xid = 501;
	decoded->header.xl_crc = UINT32_C(0x3cc5d00d);
	decoded->main_data = (char *)commit_bytes;
	decoded->main_data_len = commit_len;
	decoded->max_block_id = -1;
	reader->record = decoded;
	reader->system_identifier = 1;
	reader->ReadRecPtr = UINT64_C(0x10000200);
	reader->EndRecPtr = UINT64_C(0x10000300);
	reader->cluster_expected_thread_id = 1;
	recovering = reject_current_ref = true;
	dirty_calls = wal_calls = flush_calls = 0;
	return rel;
}

static void
native_commit_redo_prefix(XLogReaderState *record, xl_xact_parsed_commit *parsed, TransactionId xid)
{
#include "test_cluster_space_commit_redo.inc"
}

void
DropRelationFiles(RelFileLocator *locators, int nlocators, SmgrUnlinkMode mode)
{
	UT_ASSERT(drop_verify_fixture);
	UT_ASSERT_EQ(mode, drop_group_fixture ? SMGR_UNLINK_COLD_DROP : SMGR_UNLINK_REDO);
	UT_ASSERT_EQ(nlocators, drop_group_fixture ? 2 : 1);
	UT_ASSERT(RelFileLocatorEquals(locators[0], locator));
	if (drop_group_fixture) {
		RelFileLocator second = locator;

		second.relNumber++;
		UT_ASSERT(RelFileLocatorEquals(locators[1], second));
		group_space_mask = 3; /* Both SPACE forks survive native data cleanup. */
	}
	UT_ASSERT_EQ(flush_calls, foreign_drop_fixture ? 0 : 1);
	if (foreign_drop_fixture) {
		UT_ASSERT(foreign_drop_authorized && foreign_drop_synced);
		UT_ASSERT_EQ(foreign_source_syncs, 1);
		UT_ASSERT_EQ(cold_drop_checks, 2 * (drop_group_fixture ? 2 : 1));
	}
	UT_ASSERT_EQ(pinned | locked, 0);
	post_drop_calls++;
	post_drop_io = true;
	if (post_drop_lose_namespace)
		have_ref = false;
	if (foreign_lose_after_delete)
		foreign_drop_authorized = false;
}

bool
cluster_smgr_sync_cold_drop_data(RelFileLocator target)
{
	RelFileLocator expected = locator;

	expected.relNumber += group_data_syncs;
	UT_ASSERT(drop_group_fixture && post_drop_calls == 1 && group_data_syncs < 2);
	UT_ASSERT(RelFileLocatorEquals(expected, target));
	UT_ASSERT_EQ(group_space_mask, 3);
	UT_ASSERT(!group_witness_active);
	group_data_syncs++;
	return !(drop_group_fault == GROUP_SECOND_DATA_SYNC_FAILS && group_data_syncs == 2);
}

static bool
group_witness_matches(const ClusterDropWitnessV1 *group)
{
	return group->system_identifier == 1 && group->database_incarnation == 2
		&& memcmp(group->storage_uuid, ref.claim.identity.storage_uuid, 16) == 0
		&& group->origin_thread == (foreign_drop_fixture ? 2 : 1)
		&& group->read_rec_ptr == UINT64_C(0x10000200)
		&& group->end_rec_ptr == UINT64_C(0x10000300) && group->xid == 501
		&& group->record_crc == UINT32_C(0x3cc5d00d)
		&& group->count == 2 && group->payload != NULL;
}

int
cluster_drop_witness_probe(const ClusterDropWitnessV1 *group, bool *retired)
{
	if (!group_witness_active)
		return 0;
	if (!group_witness_matches(group)
		|| memcmp(group_witness_payload, group->payload, sizeof(group_witness_payload)) != 0)
		return -1;
	if (retired != NULL)
		for (unsigned i = 0; i < 2; i++)
			retired[i] = (group_space_mask & (1U << i)) == 0;
	if (drop_group_fault == GROUP_SOURCE_LOST_AFTER_PROBE && group_space_unlinks == 0)
		foreign_drop_authorized = false;
	return 1;
}

bool
cluster_drop_witness_publish(const ClusterDropWitnessV1 *group)
{
	xl_xact_parsed_commit parsed;

	UT_ASSERT(!group_witness_active && group_data_syncs == 2 && group_space_mask == 3);
	UT_ASSERT_EQ(cold_drop_checks, 4);
	UT_ASSERT(group_witness_matches(group));
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT_EQ(parsed.nspace_drops, 2);
	UT_ASSERT(memcmp(group->payload, parsed.space_drops, sizeof(group_witness_payload)) == 0);
	if (drop_group_fault == GROUP_WITNESS_PUBLISH_FAILS)
		return false;
	memcpy(group_witness_payload, group->payload, sizeof(group_witness_payload));
	group_witness_active = true;
	return true;
}

void
cluster_smgr_unlink(RelFileLocatorBackend target, ForkNumber forknum, bool is_redo)
{
	RelFileLocator expected = locator;

	expected.relNumber += group_space_unlinks;
	UT_ASSERT(group_witness_active && group_space_unlinks < 2);
	UT_ASSERT(RelFileLocatorEquals(target.locator, expected));
	UT_ASSERT(is_redo && forknum == SPACE_FORKNUM && target.backend == InvalidBackendId);
	if (!(drop_group_fault == GROUP_SECOND_SPACE_REMAINS && group_space_unlinks == 1))
		group_space_mask &= ~(1U << group_space_unlinks);
	group_space_unlinks++;
	if (drop_group_fault == GROUP_SOURCE_LOST_AFTER_FIRST_UNLINK && group_space_unlinks == 1)
		foreign_drop_authorized = false;
}

bool
cluster_drop_witness_retire(const ClusterDropWitnessV1 *group)
{
	UT_ASSERT_EQ(cluster_drop_witness_probe(group, NULL), 1);
	UT_ASSERT(group_space_mask == 0 && !drop_first_changed && final_sync_calls == 2);
	if (drop_group_fault == GROUP_WITNESS_RETIRE_FAILS)
		return false;
	group_witness_active = false;
	return true;
}

static void
native_commit_redo_drop(XLogReaderState *record, xl_xact_parsed_commit *parsed, TransactionId xid)
{
	XLogRecPtr lsn = record->EndRecPtr;

#include "test_cluster_space_commit_drop.inc"
}

/* Original private final callback, with the sealed plan getters supplied
 * by this fixture. The sequencer's successful-step/drained-source boundary
 * is covered separately in test_cluster_cold_recovery_replay. */
typedef struct ClusterColdTypedReplay {
	ClusterColdTypedV1 *typed;
	struct ClusterRecoveryFencePlan **fence_plan;
	ClusterColdDecodedV1 decoded;
	bool apply_foreign;
} ClusterColdTypedReplay;

static ClusterColdSpaceInputV1 final_input;
static unsigned final_installs;
static bool final_plan_valid;
static unsigned step_gates, step_native, step_side, step_advance, final_foreign;
static int step_fault;
static bool step_foreign, final_foreign_ok;

bool
cluster_cold_plan_step_space_v1(const ClusterColdPlanV1 *plan, uint32 step, uint32 op,
								uint32 *relation, uint32 *input)
{
	UT_ASSERT(plan == (ClusterColdPlanV1 *)42 && step == 7 && op < 2);
	if (step_fault == 2 && op == 1)
		return false;
	*relation = op;
	*input = 0;
	return true;
}
static void
cluster_typed_replay_mismatch(ClusterColdTypedReplay *rep, uint32 participant, XLogRecPtr ptr,
							  const char *reason)
{
	(void)rep;
	(void)participant;
	(void)ptr;
	elog(ERROR, "%s", reason);
}
static void
cluster_typed_replay_foreign_gate(ClusterColdTypedReplay *rep)
{
	(void)rep;
	UT_ASSERT_EQ(final_installs + step_side + step_native, 0);
	step_gates++;
	if (step_fault == 1)
		elog(ERROR, "injected foreign gate refusal");
}
static void
cluster_typed_replay_apply(XLogReaderState *reader, void *arg)
{
	ClusterColdTypedReplay *rep = arg;
	(void)reader;
	UT_ASSERT_EQ(final_installs, 2);
	UT_ASSERT(!rep->apply_foreign && !step_foreign);
	step_native++;
}
void
AdvanceNextFullTransactionIdPastXid(TransactionId xid)
{
	UT_ASSERT_EQ(xid, 501);
	UT_ASSERT_EQ(final_installs, 2);
	step_advance++;
}
bool
cluster_cold_typed_side_record_v1(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence,
								  uint32 participant, const ClusterColdRecordV1 *record)
{
	UT_ASSERT(typed != NULL && fence == (struct ClusterRecoveryFencePlan *)42);
	UT_ASSERT(participant == 1 && record->space_count == 2);
	UT_ASSERT_EQ(final_installs, 2);
	UT_ASSERT_EQ(step_gates, 1);
	step_side++;
	return step_fault != 4;
}
static bool final_abort_ok = true;
static bool final_aborted;
static unsigned final_abort_checks;

bool
cluster_cold_typed_space_abort_final_v1(const ClusterColdTypedV1 *typed, uint32 relation,
										bool *aborted)
{
	UT_ASSERT(typed->plan == (ClusterColdPlanV1 *)42 && relation == 0);
	final_abort_checks++;
	if (!final_abort_ok)
		return false;
	*aborted = final_aborted;
	return true;
}

bool
cluster_cold_typed_drop_final_v1(ClusterColdTypedV1 *typed, struct ClusterRecoveryFencePlan *fence,
								 uint32 relation)
{
	if (typed->participant_count != 2 || fence != (struct ClusterRecoveryFencePlan *)42
		|| relation != 0)
		return false;
	UT_ASSERT_EQ(final_installs, 0);
	final_foreign++;
	return final_foreign_ok;
}

bool
cluster_cold_plan_space_relation_v1(const ClusterColdPlanV1 *plan, uint32 index,
									RelFileLocator *out, uint32 *count)
{
	if (plan != (ClusterColdPlanV1 *)42 || !final_plan_valid || index != 0)
		return false;
	*out = locator;
	*count = 1;
	return true;
}

bool
cluster_cold_plan_space_input_v1(const ClusterColdPlanV1 *plan, uint32 relation, uint32 input,
								 ClusterColdSpaceInputV1 *out)
{
	if (plan != (ClusterColdPlanV1 *)42 || !final_plan_valid || relation != 0 || input != 0)
		return false;
	*out = final_input;
	return true;
}

static void
cluster_typed_replay_space_install(ClusterColdTypedReplay *rep, uint32 relation, uint32 through,
								   bool step)
{
	UT_ASSERT(rep->typed->plan == (ClusterColdPlanV1 *)42 && through == 0);
	if (step) {
		UT_ASSERT(relation < 2 && relation == final_installs);
		UT_ASSERT_EQ(step_gates, step_foreign ? 1 : 0);
		UT_ASSERT_EQ(step_side + step_native, 0);
		final_installs++;
		if (step_fault == 3 && relation == 1)
			elog(ERROR, "injected SPACE install ERROR");
		return;
	}
	UT_ASSERT_EQ(relation, 0);
	final_installs++;
	/* The actual cold installer requires the SPACE pages for TOMBSTONE.
	 * Native deletion has already removed them in this invocation. */
	if (post_drop_io && !(post_drop_forks & (1U << SPACE_FORKNUM)))
		elog(ERROR, "fixture: cannot reinstall deleted SPACE");
}

#include "test_cluster_space_cold_final.inc"

UT_TEST(test_original_space_step_orders_complete_install_before_commit)
{
	for (unsigned variant = 0; variant < 4; variant++) {
		ClusterColdTypedV1 typed = { 0 };
		struct ClusterRecoveryFencePlan *fence = (struct ClusterRecoveryFencePlan *)42;
		ClusterColdTypedReplay rep = { .typed = &typed, .fence_plan = &fence };
		ClusterColdStepV1 step = { 0 };
		XLogReaderState reader = { 0 };
		DecodedXLogRecord decoded = { 0 };
		volatile bool caught = false;
		typed.plan = (ClusterColdPlanV1 *)42;
		step_foreign = variant % 2 != 0;
		step_fault = 0;
		step_gates = step_native = step_side = step_advance = final_installs = 0;
		step.step_index = 7;
		step.space_count = 2;
		step.space_kind = variant < 2 ? CLUSTER_COLD_SPACE_DROP : CLUSTER_COLD_SPACE_CREATE;
		reader.record = &decoded;
		decoded.header.xl_xid = 501;
		rep.decoded.record.space_count = 2;
		expecting_error = true;
		PG_TRY();
		{
			cluster_typed_replay_space_step(&rep, step_foreign ? 1 : 0, &step, &reader);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(!caught);
		UT_ASSERT_EQ(final_installs, 2);
		UT_ASSERT_EQ(step_native, variant == 0);
		UT_ASSERT_EQ(step_side, variant == 1);
		UT_ASSERT_EQ(step_advance, variant == 2);
	}
}

UT_TEST(test_original_foreign_space_refusal_never_runs_commit_early)
{
	for (int fault = 1; fault <= 4; fault++) {
		ClusterColdTypedV1 typed = { 0 };
		struct ClusterRecoveryFencePlan *fence = (struct ClusterRecoveryFencePlan *)42;
		ClusterColdTypedReplay rep = { .typed = &typed, .fence_plan = &fence };
		ClusterColdStepV1 step = { 0 };
		XLogReaderState reader = { 0 };
		volatile bool caught = false;
		typed.plan = (ClusterColdPlanV1 *)42;
		step_foreign = true;
		step_fault = fault;
		step_gates = step_native = step_side = step_advance = final_installs = 0;
		step.step_index = 7;
		step.space_count = 2;
		step.space_kind = CLUSTER_COLD_SPACE_DROP;
		rep.decoded.record.space_count = 2;
		expecting_error = true;
		PG_TRY();
		{
			cluster_typed_replay_space_step(&rep, 1, &step, &reader);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(step_gates, 1);
		UT_ASSERT_EQ(final_installs, fault == 1 ? 0 : fault == 2 ? 1 : 2);
		UT_ASSERT_EQ(step_side, fault == 4);
		UT_ASSERT_EQ(step_native + step_advance, 0);
	}
	step_fault = 0;
}

UT_TEST(test_original_foreign_final_uses_exact_scope_without_reinstall)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		ClusterColdTypedV1 typed = { 0 };
		struct ClusterRecoveryFencePlan *fence = (struct ClusterRecoveryFencePlan *)42;
		ClusterColdTypedReplay rep = { .typed = &typed, .fence_plan = &fence };
		typed.plan = (ClusterColdPlanV1 *)42;
		typed.participant_count = 2;
		final_plan_valid = true;
		memset(&final_input, 0, sizeof(final_input));
		final_input.kind = CLUSTER_COLD_SPACE_DROP;
		final_input.participant = 1;
		final_foreign = final_installs = 0;
		final_foreign_ok = fault == 0;
		UT_ASSERT_EQ(cluster_typed_replay_space_final(&rep, 0), fault == 0);
		UT_ASSERT_EQ(final_foreign, 1);
		UT_ASSERT_EQ(final_installs, 0);
	}
}

static void
final_drop_fixture(ClusterColdTypedV1 *typed, XLogReaderState *reader)
{
	xl_xact_parsed_commit parsed;

	memset(typed, 0, sizeof(*typed));
	typed->plan = (ClusterColdPlanV1 *)42;
	typed->participant_count = 1;
	typed->participants[0].thread_id = 1;
	typed->participants[0].native_redo = reader->ReadRecPtr;
	typed->participants[0].tail_end = reader->EndRecPtr;
	typed->observer.system_identifier = ref.claim.identity.system_identifier;
	typed->observer.database_incarnation = ref.claim.database_incarnation;
	memcpy(typed->observer.storage_uuid, ref.claim.identity.storage_uuid, 16);
	memset(&final_input, 0, sizeof(final_input));
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	final_input.kind = CLUSTER_COLD_SPACE_DROP;
	final_input.read_rec_ptr = reader->ReadRecPtr;
	final_input.end_rec_ptr = reader->EndRecPtr;
	final_input.payload = parsed.space_drops;
	final_input.payload_length = CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
	final_plan_valid = true;
	final_installs = 0;
	cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
	native_commit_redo_prefix(reader, &parsed, 501);
	post_drop_forks = 1U << MAIN_FORKNUM;
	main_blocks = 0;
	native_commit_redo_drop(reader, &parsed, 501);
}

UT_TEST(test_cold_final_drop_checks_deleted_result_without_reinstall)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	ClusterColdTypedV1 typed;
	ClusterColdTypedReplay rep = { &typed };
	volatile bool caught = false, ok = false;
	unsigned reads, syncs;

	final_drop_fixture(&typed, &reader);
	reads = post_drop_reads;
	syncs = final_sync_calls;
	expecting_error = true;
	PG_TRY();
	{
		ok = cluster_typed_replay_space_final(&rep, 0);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(!caught && ok);
	UT_ASSERT_EQ(final_installs, 0);
	UT_ASSERT(post_drop_reads > reads);
	UT_ASSERT_EQ(post_drop_calls, 1);
	UT_ASSERT_EQ(final_sync_calls - syncs, 1);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_cold_final_drop_rejects_incomplete_or_unbound_result)
{
	for (unsigned fault = 0; fault < 20; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		ClusterColdTypedV1 typed;
		ClusterColdTypedReplay rep = { &typed };
		volatile bool caught = false, ok = false;

		final_drop_fixture(&typed, &reader);
		switch (fault) {
		case 0:
			post_drop_forks = 0;
			break;
		case 1:
			main_blocks = 1;
			break;
		case 2:
		case 3:
		case 4:
		case 5:
			post_drop_forks |= 1U << (fault - 1);
			break;
		case 6:
			post_drop_throw = true;
			break;
		case 7:
			have_ref = false;
			break;
		case 8:
			typed.observer.database_incarnation++;
			break;
		case 9:
			typed.observer.system_identifier++;
			break;
		case 10:
			typed.observer.storage_uuid[0] ^= 1;
			break;
		case 11:
			typed.participants[0].thread_id = 2;
			break;
		case 12:
			final_input.participant = 1;
			break;
		case 13:
			final_input.payload_length--;
			break;
		case 14:
			final_input.read_rec_ptr--;
			break;
		case 15:
			final_input.end_rec_ptr++;
			break;
		case 16:
			cold_commit_window = false;
			break;
		case 17:
			cluster_recmerge_apply_foreign = true;
			break;
		case 18:
			recovering = false;
			break;
		case 19:
			final_plan_valid = false;
			break;
		}
		expecting_error = true;
		PG_TRY();
		{
			ok = cluster_typed_replay_space_final(&rep, 0);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught || !ok);
		UT_ASSERT_EQ(post_drop_calls, 1);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_final_drop_sync_failure_or_lost_scope_refuses)
{
	for (unsigned fault = 1; fault <= 5; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		ClusterColdTypedV1 typed;
		ClusterColdTypedReplay rep = { &typed };
		unsigned syncs;

		final_drop_fixture(&typed, &reader);
		syncs = final_sync_calls;
		final_sync_fault = fault;
		final_shared_backend = fault != 5;
		UT_ASSERT(!cluster_typed_replay_space_final(&rep, 0));
		UT_ASSERT_EQ(final_sync_calls - syncs, fault == 5 ? 0 : 1);
		UT_ASSERT_EQ(final_installs, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_original_final_abort_checks_result_without_reinstall)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		ClusterColdTypedV1 typed = { 0 };
		ClusterColdTypedReplay rep = { .typed = &typed };

		typed.plan = (ClusterColdPlanV1 *)42;
		typed.participant_count = 2;
		final_plan_valid = true;
		memset(&final_input, 0, sizeof(final_input));
		final_input.kind = CLUSTER_COLD_SPACE_ADVANCE;
		final_installs = final_abort_checks = 0;
		post_drop_io = false;
		final_abort_ok = fault != 1;
		final_aborted = fault == 0;
		UT_ASSERT_EQ(cluster_typed_replay_space_final(&rep, 0), fault != 1);
		UT_ASSERT_EQ(final_abort_checks, 1);
		UT_ASSERT_EQ(final_installs, fault == 2 ? 1 : 0);
	}
	final_abort_ok = true;
	final_aborted = false;
}

UT_TEST(test_cold_final_non_drop_keeps_original_install)
{
	for (uint8 kind = CLUSTER_COLD_SPACE_CREATE; kind <= CLUSTER_COLD_SPACE_ADVANCE; kind++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		ClusterColdTypedV1 typed;
		ClusterColdTypedReplay rep = { &typed };

		if (kind == CLUSTER_COLD_SPACE_DROP) {
			FreeFakeRelcacheEntry(rel);
			continue;
		}
		final_drop_fixture(&typed, &reader);
		final_input.kind = kind;
		post_drop_io = false;
		UT_ASSERT(cluster_typed_replay_space_final(&rep, 0));
		UT_ASSERT_EQ(final_installs, 1);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_native_drop_requires_empty_main_and_no_auxiliary_forks)
{
	/* -2 = missing MAIN, -1 = nonempty MAIN; other values retain that fork. */
	for (int fault = -2; fault <= MAX_FORKNUM; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		unsigned created = create_calls;
		volatile bool caught = false;

		cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		native_commit_redo_prefix(&reader, &parsed, 501);
		UT_ASSERT_EQ(cold_drop_checks, 1);
		post_drop_forks = fault == -2 ? 0 : (1U << MAIN_FORKNUM);
		if (fault > MAIN_FORKNUM)
			post_drop_forks |= 1U << fault;
		main_blocks = fault == -1 ? 1 : 0;
		expecting_error = true;
		PG_TRY();
		{
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT_EQ(caught, fault != MAIN_FORKNUM);
		if (caught)
			UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT(post_drop_reads > 0);
		UT_ASSERT_EQ(create_calls, created);
		UT_ASSERT_EQ(dirty_calls + truncate_calls + unlink_calls, 0);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_native_drop_preserves_post_unlink_io_and_namespace_refusal)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		volatile bool caught = false;

		cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		native_commit_redo_prefix(&reader, &parsed, 501);
		post_drop_forks = 1U << MAIN_FORKNUM;
		main_blocks = 0;
		post_drop_throw = fault == 0;
		post_drop_lose_namespace = fault == 1;
		expecting_error = true;
		PG_TRY();
		{
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, fault == 0 ? ERROR : PANIC);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_native_drop_finishes_durability_before_return)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	xl_xact_parsed_commit parsed;

	cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	native_commit_redo_prefix(&reader, &parsed, 501);
	post_drop_forks = 1U << MAIN_FORKNUM;
	main_blocks = 0;
	native_commit_redo_drop(&reader, &parsed, 501);
	UT_ASSERT_EQ(final_sync_calls, 1);
	UT_ASSERT_EQ(post_drop_calls, 1);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_cold_native_drop_sync_refusal_cannot_return_success)
{
	for (unsigned fault = 1; fault <= 6; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		volatile bool caught = false;
		unsigned allocations, frees;

		cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		native_commit_redo_prefix(&reader, &parsed, 501);
		post_drop_forks = 1U << MAIN_FORKNUM;
		main_blocks = 0;
		final_sync_fault = fault;
		final_shared_backend = fault != 5;
		allocations = fake_allocations;
		frees = fake_frees;
		expecting_error = true;
		PG_TRY();
		{
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, fault == 6 ? ERROR : PANIC);
		UT_ASSERT_EQ(final_sync_calls, fault == 5 ? 0 : 1);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT_EQ(fake_allocations - allocations, fake_frees - frees);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

static void
cold_drop_add_second(DecodedXLogRecord *decoded)
{
	xl_xact_parsed_commit parsed;
	ClusterSpaceStructureChange drop;
	RelFileLocator second = locator;
	char *after_locators;
	int count = 2;
	uint32 drops = 2;

	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	after_locators = (char *)(parsed.xlocators + 1);
	memmove(after_locators + sizeof(second), after_locators,
			commit_len - (after_locators - (char *)commit_bytes));
	second.relNumber++;
	memcpy(after_locators, &second, sizeof(second));
	memcpy((char *)parsed.xlocators - sizeof(int), &count, sizeof(count));
	commit_len += sizeof(second);
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT(cluster_space_structure_wal_decode(parsed.space_drops,
												 CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &drop));
	drop.identity.expected.key.locator = drop.identity.result.key.locator = second;
	drop.reservation.before.identity.key.locator = drop.reservation.result.identity.key.locator
		= second;
	UT_ASSERT(cluster_space_structure_wal_encode(&drop, commit_bytes + commit_len,
												 CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
	memcpy((char *)parsed.space_drops - sizeof(drops), &drops, sizeof(drops));
	commit_len += CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
	decoded->main_data_len = commit_len;
}

static void
check_group_retirement(unsigned fault)
{
	UT_ASSERT_EQ(post_drop_calls, 1);
	UT_ASSERT_EQ(group_data_syncs, 2);
	if (fault == GROUP_SECOND_DATA_SYNC_FAILS || fault == GROUP_WITNESS_PUBLISH_FAILS) {
		UT_ASSERT(!group_witness_active);
		UT_ASSERT_EQ(group_space_unlinks + final_sync_calls, 0);
		UT_ASSERT_EQ(group_space_mask, 3);
	} else {
		UT_ASSERT_EQ(group_witness_active, fault != GROUP_OK);
		UT_ASSERT_EQ(group_space_unlinks, 2);
		UT_ASSERT_EQ(group_space_mask, fault == GROUP_SECOND_SPACE_REMAINS ? 2 : 0);
		UT_ASSERT_EQ(final_sync_calls, fault == GROUP_SECOND_SPACE_REMAINS ? 0 : 2);
	}
}

UT_TEST(test_cold_native_drop_sync_checks_entire_group_before_and_after)
{
	for (unsigned fault = GROUP_OK; fault <= GROUP_WITNESS_RETIRE_FAILS; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		volatile bool caught = false;

		cold_drop_add_second(&decoded);
		cold_commit_window = cold_drop_proven = drop_verify_fixture = drop_group_fixture = true;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		native_commit_redo_prefix(&reader, &parsed, 501);
		UT_ASSERT_EQ(cold_drop_checks, 2);
		post_drop_forks = 1U << MAIN_FORKNUM;
		main_blocks = 0;
		drop_group_fault = fault;
		expecting_error = true;
		PG_TRY();
		{
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT_EQ(caught, fault != 0);
		check_group_retirement(fault);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_native_drop_sync_rejects_changed_complete_record)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		ClusterSpaceStructureChange drop;
		volatile bool caught = false;

		cold_drop_add_second(&decoded);
		cold_commit_window = cold_drop_proven = drop_verify_fixture = drop_group_fixture = true;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		native_commit_redo_prefix(&reader, &parsed, 501);
		post_drop_forks = 1U << MAIN_FORKNUM;
		main_blocks = 0;
		if (fault == 0) {
			UT_ASSERT(cluster_space_structure_wal_decode(parsed.space_drops
															 + CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
														 CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &drop));
			drop.identity.expected.key.locator.relNumber++;
			drop.identity.result.key.locator.relNumber++;
			drop.reservation.before.identity.key.locator.relNumber++;
			drop.reservation.result.identity.key.locator.relNumber++;
			UT_ASSERT(cluster_space_structure_wal_encode(
				&drop, (uint8 *)parsed.space_drops + CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
		} else if (fault == 1)
			memcpy((uint8 *)parsed.space_drops + CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				   parsed.space_drops, CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
		else if (fault == 2)
			decoded.main_data_len--;
		else
			parsed.xlocators[1] = parsed.xlocators[0];
		expecting_error = true;
		PG_TRY();
		{
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught);
		UT_ASSERT_EQ(reported_level, PANIC);
		UT_ASSERT_EQ(final_sync_calls, 0);
		UT_ASSERT_EQ(post_drop_calls + group_data_syncs + group_space_unlinks, 0);
		UT_ASSERT(!group_witness_active);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

static Relation
cold_foreign_drop_record(XLogReaderState *reader, DecodedXLogRecord *decoded, bool group)
{
	Relation rel = drop_replay_record(reader, decoded);

	if (group)
		cold_drop_add_second(decoded);
	drop_group_fixture = group;
	cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
	foreign_drop_fixture = foreign_drop_authorized = true;
	cluster_recmerge_apply_foreign = true;
	reader->cluster_expected_thread_id = 2;
	post_drop_forks = 1U << MAIN_FORKNUM;
	main_blocks = 0;
	return rel;
}

UT_TEST(test_cold_foreign_drop_executes_exact_source_without_local_flush)
{
	for (unsigned ambient = 0; ambient < 2; ambient++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, false);

		cluster_recmerge_apply_foreign = ambient != 0;
		UT_ASSERT(cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT_EQ(cold_drop_checks, 2);
		UT_ASSERT_EQ(foreign_source_syncs, 1);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT_EQ(final_sync_calls, 1);
		UT_ASSERT_EQ(wal_calls + dirty_calls + flush_calls + pinned + locked, 0);
		UT_ASSERT_EQ(cluster_recmerge_apply_foreign, ambient != 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_foreign_final_sync_preserves_scope_and_result_checks)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, false);
		xl_xact_parsed_commit parsed;
		ClusterSpaceStructureChange change;
		ClusterSpaceRecoveryInput input;
		ClusterSpaceColdSourceV1 source = { 2, reader.EndRecPtr };
		unsigned before;
		UT_ASSERT(cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		input.data = parsed.space_drops;
		input.length = CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		UT_ASSERT(cluster_space_structure_wal_decode(input.data, input.length, &change));
		before = final_sync_calls;
		if (fault == 1)
			foreign_drop_authorized = false;
		if (fault == 2)
			source.origin_thread = 1;
		if (fault == 3)
			input.length--;
		if (fault == 4)
			final_sync_fault = 1;
		if (fault == 5)
			final_sync_fault = 2;
		if (fault == 6)
			final_sync_fault = 3;
		if (fault == 7)
			final_sync_fault = 4;
		if (fault == 8)
			source.end_rec_ptr = InvalidXLogRecPtr;
		UT_ASSERT_EQ(
			cluster_space_cold_drop_foreign_sync_v1(&change.identity.result.key, &input, &source),
			fault == 0);
		UT_ASSERT_EQ(final_sync_calls - before, fault == 0 || (fault >= 4 && fault <= 7) ? 1 : 0);
		UT_ASSERT_EQ(post_drop_calls, 1);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_preflight_proves_whole_group_without_mutation)
{
	for (unsigned fault = 0; fault < 5; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, true);

		if (fault == 1)
			cold_drop_proven = false;
		if (fault == 2)
			foreign_proof_refuse_at = 2;
		if (fault == 3)
			foreign_drop_authorized = false;
		if (fault == 4)
			cold_commit_window = false;
		UT_ASSERT_EQ(cluster_space_cold_drop_foreign_preflight_v1(&reader, 501), fault == 0);
		UT_ASSERT_EQ(cold_drop_checks, fault == 1 ? 1 : fault >= 3 ? 0 : 2);
		UT_ASSERT_EQ(foreign_source_syncs + post_drop_calls + final_sync_calls + wal_calls
						 + dirty_calls + flush_calls + pinned + locked,
					 0);
		UT_ASSERT(cluster_recmerge_apply_foreign);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_checks_all_targets_before_and_after_sync)
{
	for (unsigned fault = GROUP_OK; fault <= GROUP_WITNESS_RETIRE_FAILS; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, true);

		drop_group_fault = fault;
		UT_ASSERT_EQ(cluster_space_cold_drop_foreign_v1(&reader, 501), fault == 0);
		UT_ASSERT_EQ(cold_drop_checks, 4);
		check_group_retirement(fault);
		UT_ASSERT_EQ(flush_calls, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_rechecks_source_at_each_space_unlink)
{
	for (unsigned unlinked = 0; unlinked <= 1; unlinked++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, true);
		xl_xact_parsed_commit parsed;

		drop_group_fault = unlinked == 0 ? GROUP_SOURCE_LOST_AFTER_PROBE
										 : GROUP_SOURCE_LOST_AFTER_FIRST_UNLINK;
		UT_ASSERT(!cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT(!foreign_drop_authorized && group_witness_active);
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		UT_ASSERT_EQ(parsed.nspace_drops, 2);
		UT_ASSERT(memcmp(group_witness_payload, parsed.space_drops, sizeof(group_witness_payload)) == 0);
		UT_ASSERT_EQ(group_data_syncs, 2);
		UT_ASSERT_EQ(group_space_unlinks, unlinked);
		UT_ASSERT_EQ(group_space_mask, unlinked == 0 ? 3 : 2);
		UT_ASSERT_EQ(final_sync_calls, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_drop_deduplicates_execution_not_original_record)
{
	for (int foreign = 0; foreign <= 1; foreign++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		xl_xact_parsed_commit parsed;
		uint8 saved[sizeof(commit_bytes)];
		uint32 one = 1;

		cold_drop_add_second(&decoded);
		cold_commit_window = cold_drop_proven = drop_verify_fixture = true;
		foreign_drop_fixture = foreign_drop_authorized = cluster_recmerge_apply_foreign = foreign;
		reader.cluster_expected_thread_id = foreign ? 2 : 1;
		post_drop_forks = 1U << MAIN_FORKNUM;
		main_blocks = 0;
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		parsed.xlocators[1] = parsed.xlocators[0];
		memcpy((char *)parsed.space_drops - sizeof(one), &one, sizeof(one));
		commit_len -= CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		decoded.main_data_len = commit_len;
		memcpy(saved, commit_bytes, commit_len);
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		if (foreign)
			UT_ASSERT(cluster_space_cold_drop_foreign_v1(&reader, 501));
		else {
			native_commit_redo_prefix(&reader, &parsed, 501);
			native_commit_redo_drop(&reader, &parsed, 501);
		}
		UT_ASSERT_EQ(cold_drop_checks, 2);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT_EQ(final_sync_calls, 1);
		UT_ASSERT(memcmp(saved, commit_bytes, commit_len) == 0);
		UT_ASSERT_EQ(parsed.nrels, 2);
		UT_ASSERT_EQ(parsed.nspace_drops, 1);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_requires_active_exact_cold_source)
{
	for (unsigned fault = 0; fault < 10; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, false);

		switch (fault) {
		case 0:
			foreign_drop_authorized = false;
			break;
		case 1:
			cold_commit_window = false;
			break;
		case 2:
			recovering = false;
			break;
		case 3:
			cluster_shared_config = false;
			break;
		case 4:
			reader.cluster_expected_thread_id = 0;
			break;
		case 5:
			reader.cluster_expected_thread_id = 1;
			break;
		case 6:
			reader.cluster_expected_thread_id = 3;
			break;
		case 7:
			reader.cluster_expected_thread_id = 129;
			break;
		case 8:
			reader.system_identifier++;
			break;
		case 9:
			have_ref = false;
			break;
		}
		UT_ASSERT(!cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT_EQ(post_drop_calls + final_sync_calls + foreign_source_syncs, 0);
		UT_ASSERT_EQ(flush_calls + dirty_calls, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_keeps_native_foreign_refusal)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = cold_foreign_drop_record(&reader, &decoded, false);

	UT_ASSERT(!cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT(!cluster_space_drop_replay_verify_v1(&reader, 501));
	UT_ASSERT(!cluster_space_drop_replay_finish_v1(&reader, 501));
	UT_ASSERT_EQ(cold_drop_checks + foreign_source_syncs + post_drop_calls + final_sync_calls, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_cold_foreign_drop_refuses_partial_or_mixed_target_proof)
{
	for (unsigned fault = 0; fault < 6; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, true);

		switch (fault) {
		case 0:
			cold_drop_proven = false;
			break;
		case 1:
			foreign_proof_refuse_at = 2;
			break;
		case 2:
			foreign_proof_refuse_at = 3;
			break;
		case 3:
			foreign_proof_refuse_at = 4;
			break;
		case 4:
			foreign_second_local = true;
			break;
		case 5:
			decoded.main_data_len--;
			break;
		}
		UT_ASSERT(!cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT_EQ(post_drop_calls + final_sync_calls + flush_calls + dirty_calls, 0);
		UT_ASSERT_EQ(foreign_source_syncs, fault == 2 || fault == 3 ? 1 : 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_refuses_source_failure_or_drift_before_delete)
{
	for (unsigned fault = 1; fault <= 4; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, true);
		volatile bool caught = false, ok = false;

		foreign_source_fault = fault;
		expecting_error = true;
		PG_TRY();
		{
			ok = cluster_space_cold_drop_foreign_v1(&reader, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(!ok);
		UT_ASSERT_EQ(caught, fault == 4);
		UT_ASSERT_EQ(foreign_source_syncs, 1);
		UT_ASSERT_EQ(post_drop_calls + final_sync_calls + flush_calls, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_rechecks_scope_after_last_tombstone_proof)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = cold_foreign_drop_record(&reader, &decoded, true);

	foreign_lose_after_proof = true;
	UT_ASSERT(!cluster_space_cold_drop_foreign_v1(&reader, 501));
	UT_ASSERT_EQ(cold_drop_checks, 4);
	UT_ASSERT_EQ(foreign_source_syncs, 1);
	UT_ASSERT_EQ(post_drop_calls + final_sync_calls + flush_calls, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_cold_foreign_drop_does_not_complete_failed_physical_result)
{
	for (unsigned fault = 0; fault < 9; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, false);

		switch (fault) {
		case 0:
			foreign_lose_after_delete = true;
			break;
		case 1:
			post_drop_lose_namespace = true;
			break;
		case 2:
			main_blocks = 1;
			break;
		case 3:
			post_drop_forks = 0;
			break;
		case 4:
			post_drop_forks |= 1U << SPACE_FORKNUM;
			break;
		case 5:
			final_sync_fault = 1;
			break;
		case 6:
			final_sync_fault = 2;
			break;
		case 7:
			final_sync_fault = 3;
			break;
		case 8:
			final_sync_fault = 4;
			break;
		}
		UT_ASSERT(!cluster_space_cold_drop_foreign_v1(&reader, 501));
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT_EQ(final_sync_calls, fault >= 5 ? 1 : 0);
		UT_ASSERT_EQ(flush_calls + dirty_calls + pinned + locked, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_cold_foreign_drop_preserves_io_error_and_original_scope)
{
	for (unsigned fault = 0; fault < 2; fault++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = cold_foreign_drop_record(&reader, &decoded, false);
		volatile bool caught = false, ok = false;

		post_drop_throw = fault == 0;
		final_sync_fault = fault == 1 ? 6 : 0;
		expecting_error = true;
		PG_TRY();
		{
			ok = cluster_space_cold_drop_foreign_v1(&reader, 501);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		expecting_error = false;
		UT_ASSERT(caught && !ok);
		UT_ASSERT_EQ(post_drop_calls, 1);
		UT_ASSERT(cluster_recmerge_apply_foreign);
		UT_ASSERT_EQ(pinned | locked, 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_drop_outside_cold_owner_keeps_original_consumer)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	xl_xact_parsed_commit parsed;

	drop_verify_fixture = true;
	post_drop_throw = true;
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	native_commit_redo_drop(&reader, &parsed, 501);
	UT_ASSERT_EQ(post_drop_calls, 1);
	UT_ASSERT_EQ(post_drop_reads, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_cold_commit_uses_already_proof_without_local_flush_or_rewrite)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	xl_xact_parsed_commit parsed;
	PGAlignedBlock before[2];

	cold_commit_window = cold_drop_proven = true;
	writer_allowed = false; /* The ordinary serving-X write path is not a cold owner. */
	memcpy(before, pages, sizeof(before));
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT(cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(cold_drop_checks, 1);
	UT_ASSERT_EQ(dirty_calls + flush_calls + truncate_calls + unlink_calls, 0);
	UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_cold_commit_later_refusal_keeps_all_targets_unmodified)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	xl_xact_parsed_commit parsed;
	ClusterSpaceStructureChange drop;
	PGAlignedBlock before[2];
	RelFileLocator second = locator;
	char *after_locators;
	int count = 2;
	uint32 drops = 2;

	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	after_locators = (char *)(parsed.xlocators + 1);
	memmove(after_locators + sizeof(second), after_locators,
			commit_len - (after_locators - (char *)commit_bytes));
	second.relNumber++;
	memcpy(after_locators, &second, sizeof(second));
	memcpy((char *)parsed.xlocators - sizeof(int), &count, sizeof(count));
	commit_len += sizeof(second);
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT(cluster_space_structure_wal_decode(parsed.space_drops,
												 CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &drop));
	drop.identity.expected.key.locator = drop.identity.result.key.locator = second;
	drop.reservation.before.identity.key.locator = drop.reservation.result.identity.key.locator
		= second;
	UT_ASSERT(cluster_space_structure_wal_encode(&drop, commit_bytes + commit_len,
												 CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
	memcpy((char *)parsed.space_drops - sizeof(drops), &drops, sizeof(drops));
	commit_len += CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
	decoded.main_data_len = commit_len;
	cold_commit_window = cold_drop_proven = cold_drop_second_refused = true;
	memcpy(before, pages, sizeof(before));
	UT_ASSERT(!cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(cold_drop_checks, 2);
	UT_ASSERT_EQ(dirty_calls + flush_calls + truncate_calls + unlink_calls, 0);
	UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_cold_commit_refuses_unproved_tombstone_before_local_mutation)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	PGAlignedBlock before[2];

	cold_commit_window = true;
	memcpy(before, pages, sizeof(before));
	UT_ASSERT(!cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(cold_drop_checks, 1);
	UT_ASSERT_EQ(dirty_calls + flush_calls + truncate_calls + unlink_calls, 0);
	UT_ASSERT(memcmp(before, pages, sizeof(before)) == 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_atomic_drop_commit_replays_all_partial_tombstones)
{
	for (unsigned mask = 0; mask < 4; mask++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		ClusterSpaceStructureChange change;
		ClusterSpaceIdentity identity;
		xl_xact_parsed_commit parsed;
		uint64 token;

		UT_ASSERT(cluster_space_structure_wal_decode(wal_bytes, registered_len, &change));
		if (mask & 1)
			UT_ASSERT(cluster_space_identity_page_encode(
				&change.identity.result, change.identity.result_token, page.data, BLCKSZ));
		if (mask & 2)
			UT_ASSERT(cluster_space_reservation_page_encode(&change.reservation.result,
															change.reservation.result_token,
															pages[1].data, BLCKSZ));
		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		memset(wal_bytes, 0xEE, sizeof(wal_bytes)); /* No prior record retained. */
		native_commit_redo_prefix(&reader, &parsed, 501);
		UT_ASSERT(cluster_space_identity_page_decode(
			page.data, BLCKSZ, SPACE_FORKNUM, 0, &change.identity.result.key, &identity, &token));
		UT_ASSERT_EQ(identity.state, CLUSTER_SPACE_IDENTITY_TOMBSTONED);
		UT_ASSERT_EQ(token, change.identity.result_token);
		UT_ASSERT_EQ(PageGetLSN(page.data), reader.EndRecPtr);
		UT_ASSERT_EQ(flush_calls, 1);
		UT_ASSERT_EQ(dirty_calls, 2);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_drop_commit_refuses_missing_or_unbound_payload_before_mutation)
{
	for (int bad = 0; bad < 11; bad++) {
		XLogReaderState reader;
		DecodedXLogRecord decoded;
		Relation rel = drop_replay_record(&reader, &decoded);
		PGAlignedBlock saved[2];
		xl_xact_parsed_commit parsed;
		uint32 xinfo, count;
		char *tail;

		UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
		tail = unconstify(char *, parsed.space_drops) - sizeof(uint32);
		switch (bad) {
		case 0:
			memcpy(&xinfo, commit_bytes + MinSizeOfXactCommit, sizeof(xinfo));
			xinfo &= ~XACT_XINFO_HAS_SPACE_DROP;
			memcpy(commit_bytes + MinSizeOfXactCommit, &xinfo, sizeof(xinfo));
			decoded.main_data_len = tail - (char *)commit_bytes;
			break;
		case 1:
			decoded.header.xl_xid++;
			break;
		case 2:
			reader.cluster_expected_thread_id++;
			break;
		case 3:
			cluster_recmerge_apply_foreign = true;
			break;
		case 4:
			pages[1].data[BLCKSZ - 1] = 1;
			break;
		case 5:
			exists = false;
			break; /* Missing SPACE is not proof MAIN is absent. */
		case 6:	   /* Valid but duplicate typed payload cannot name one deletion twice. */
			memcpy(commit_bytes + commit_len, parsed.space_drops,
				   CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
			decoded.main_data_len += CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
			count = 2;
			memcpy(tail, &count, sizeof(count));
			break;
		case 7:
			count = UINT32_MAX;
			memcpy(tail, &count, sizeof(count));
			break;
		case 8:
			tail[sizeof(uint32)] ^= 1;
			break; /* Invalid typed magic. */
		case 9: {
			ClusterSpaceStructureChange foreign;

			UT_ASSERT(cluster_space_structure_wal_decode(
				parsed.space_drops, CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &foreign));
			foreign.identity.expected.key.locator.relNumber++;
			foreign.identity.result.key.locator.relNumber++;
			foreign.reservation.before.identity.key.locator.relNumber++;
			foreign.reservation.result.identity.key.locator.relNumber++;
			UT_ASSERT(cluster_space_structure_wal_encode(&foreign,
														 unconstify(char *, parsed.space_drops),
														 CLUSTER_SPACE_STRUCTURE_WAL_BYTES));
			break;
		}
		case 10:
			reader.system_identifier++;
			break;
		}
		memcpy(saved, pages, sizeof(saved));
		UT_ASSERT(!cluster_space_drop_replay_commit(&reader, 501));
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		UT_ASSERT_EQ(dirty_calls + flush_calls + truncate_calls + unlink_calls, 0);
		UT_ASSERT(!pinned && !locked);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_standalone_tombstone_has_no_commit_authority)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);
	PGAlignedBlock saved[2];

	memcpy(saved, pages, sizeof(saved));
	decoded.header.xl_rmid = RM_SMGR_ID;
	decoded.header.xl_info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
	decoded.main_data = (char *)wal_bytes;
	decoded.main_data_len = sizeof(wal_bytes);
	UT_ASSERT(!cluster_space_relation_redo(&reader));
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	UT_ASSERT(!cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(dirty_calls + flush_calls + unlink_calls, 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_replay_accepts_only_complete_physical_absence)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);

	deleted_all = true;
	UT_ASSERT(cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(flush_calls, 1);
	UT_ASSERT_EQ(dirty_calls + unlink_calls, 0);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_checkpoint_redo_may_begin_at_drop_commit)
{
	XLogReaderState reader;
	DecodedXLogRecord decoded;
	Relation rel = drop_replay_record(&reader, &decoded);

	/* CreateCheckPoint selects redo before waiting DELAY_CHKPT_START.
	 * The preceding intent may therefore be outside restart input. */
	UT_ASSERT(cluster_space_drop_replay_commit(&reader, 501));
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 18);
	UT_ASSERT(!pinned && !locked);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_commit_optional_tail_and_bounded_parser)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;
	xl_xact_parsed_commit parsed, sentinel;
	TransactionId children[2] = { 502, 503 };
	xl_xact_stats_item stats = { 0 };
	SharedInvalidationMessage msg = { 0 };
	xl_xact_tt_commit tt = { 0 };
	uint32 len;
	const char *data;

	drop_owner = true;
	state = prepare_original_drop(&locator, 1);
	UT_ASSERT(state != NULL);
	if (state == NULL) {
		FreeFakeRelcacheEntry(rel);
		return;
	}
	data = cluster_space_drop_wal(state, &len);
	forceSyncCommit = true;
	replorigin_session_origin = 7;
	replorigin_session_origin_lsn = 456;
	replorigin_session_origin_timestamp = 789;
	START_CRIT_SECTION();
	MyProc->delayChkptFlags |= DELAY_CHKPT_START;
	XactLogCommitRecord(123, 2, children, 1, &locator, 1, &stats, 1, &msg, true,
						XACT_FLAGS_ACQUIREDACCESSEXCLUSIVELOCK, InvalidTransactionId, NULL, 42, &tt,
						data, len);
	MyProc->delayChkptFlags = 0;
	END_CRIT_SECTION();
	cluster_space_drop_finish(state);
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT_EQ(parsed.nsubxacts, 2);
	UT_ASSERT_EQ(parsed.nstats, 1);
	UT_ASSERT_EQ(parsed.nmsgs, 1);
	UT_ASSERT_EQ(parsed.scn, 42);
	UT_ASSERT_EQ(parsed.origin_timestamp, 789);
	UT_ASSERT(parsed.has_tt_commit && parsed.nspace_drops == 1);
	memset(&sentinel, 0xAA, sizeof(sentinel));
	for (Size truncated = 0; truncated < commit_len; truncated++) {
		parsed = sentinel;
		UT_ASSERT(!ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, truncated, &parsed));
		UT_ASSERT(memcmp(&parsed, &sentinel, sizeof(parsed)) == 0);
	}
	UT_ASSERT(
		!ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len + 1, &parsed));
	UT_ASSERT(!ParseCommitRecord(wal_info | XLOG_XACT_COMMIT_PREPARED,
								 (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT_EQ(((PageHeader)page.data)->pd_block_scn, 17);
	UT_ASSERT_EQ(flush_calls + unlink_calls, 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_native_prepared_commit_preserves_empty_gid)
{
	Relation rel = native_truncate_relation();
	xl_xact_parsed_commit parsed;

	drop_owner = plain_commit_emitter = true;
	wal_level = WAL_LEVEL_LOGICAL;
	START_CRIT_SECTION();
	MyProc->delayChkptFlags = DELAY_CHKPT_START;
	XactLogCommitRecord(123, 0, NULL, 0, NULL, 0, NULL, 0, NULL, false, 0, 501, "", InvalidScn,
						NULL, NULL, 0);
	MyProc->delayChkptFlags = 0;
	END_CRIT_SECTION();
	memset(&parsed, 0, sizeof(parsed));
	UT_ASSERT(ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	UT_ASSERT_EQ(parsed.twophase_xid, 501);
	UT_ASSERT(parsed.twophase_gid[0] == '\0' && parsed.nspace_drops == 0);
	/* The native redo prefix has no SPACE work for this prepared commit. */
	native_commit_redo_prefix(NULL, &parsed, 501);
	UT_ASSERT_EQ(wal_calls, 1);
	UT_ASSERT_EQ(dirty_calls + flush_calls, 0);
	commit_bytes[commit_len - 1] = 'x';
	UT_ASSERT(!ParseCommitRecord(wal_info, (xl_xact_commit *)commit_bytes, commit_len, &parsed));
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_truncate_lost_original_ko_refuses_before_structural_change)
{
	Relation rel = native_truncate_relation();
	PGAlignedBlock saved[2];
	volatile bool caught = false;
	uint64 token_before = next_token;

	memcpy(saved, pages, sizeof(saved));
	ko_claim_unavailable = true;
	expecting_error = true;
	PG_TRY();
	{
		RelationTruncate(rel, 4);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	expecting_error = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(ko_calls, 1);
	UT_ASSERT_EQ(ko_claims, 1);
	UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls + unlink_calls, 0);
	UT_ASSERT_EQ(next_token, token_before);
	UT_ASSERT_EQ(pinned | locked, 0);
	UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
	FreeFakeRelcacheEntry(rel);
}

UT_TEST(test_drop_missing_or_replaced_original_ko_refuses_before_structural_change)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		Relation rel = native_truncate_relation();
		ClusterSpaceDropState *state;
		PGAlignedBlock saved[2];
		uint64 token_before = next_token;
		drop_owner = true;
		memcpy(saved, pages, sizeof(saved));
		if (fault != 0) {
			cluster_ko_flush_and_wait_ack(locator, RELPERSISTENCE_PERMANENT);
			if (fault == 1)
				ko_incarnation[0] ^= 1;
			else
				ko_key.storage_uuid[0] ^= 1;
		}
		state = cluster_space_drop_prepare(&locator, 1);
		UT_ASSERT(state == NULL);
		if (state != NULL)
			cluster_space_drop_finish(state);
		UT_ASSERT_EQ(ko_claims, 1);
		UT_ASSERT_EQ(wal_calls + dirty_calls + truncate_calls + unlink_calls, 0);
		UT_ASSERT_EQ(next_token, token_before);
		UT_ASSERT_EQ(pinned | locked, 0);
		UT_ASSERT(memcmp(saved, pages, sizeof(saved)) == 0);
		FreeFakeRelcacheEntry(rel);
	}
}

UT_TEST(test_native_structure_claim_passes_locked_identity_and_action)
{
	Relation rel = native_truncate_relation();
	ClusterSpaceDropState *state;

	RelationTruncate(rel, 4);
	UT_ASSERT_EQ(ko_structure_claims, 1);
	FreeFakeRelcacheEntry(rel);
	rel = native_truncate_relation();
	drop_owner = true;
	cluster_ko_flush_and_wait_ack(locator, RELPERSISTENCE_PERMANENT);
	state = cluster_space_drop_prepare(&locator, 1);
	UT_ASSERT(state != NULL);
	UT_ASSERT_EQ(ko_structure_claims, 1);
	if (state != NULL)
		cluster_space_drop_finish(state);
	FreeFakeRelcacheEntry(rel);
}

int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(124);
	UT_RUN(test_original_space_step_orders_complete_install_before_commit);
	UT_RUN(test_original_foreign_space_refusal_never_runs_commit_early);
	UT_RUN(test_original_foreign_final_uses_exact_scope_without_reinstall);
	UT_RUN(test_foreign_final_sync_preserves_scope_and_result_checks);
	UT_RUN(test_cold_foreign_drop_executes_exact_source_without_local_flush);
	UT_RUN(test_cold_foreign_drop_preflight_proves_whole_group_without_mutation);
	UT_RUN(test_cold_foreign_drop_checks_all_targets_before_and_after_sync);
	UT_RUN(test_cold_foreign_drop_rechecks_source_at_each_space_unlink);
	UT_RUN(test_cold_drop_deduplicates_execution_not_original_record);
	UT_RUN(test_cold_foreign_drop_requires_active_exact_cold_source);
	UT_RUN(test_cold_foreign_drop_keeps_native_foreign_refusal);
	UT_RUN(test_cold_foreign_drop_refuses_partial_or_mixed_target_proof);
	UT_RUN(test_cold_foreign_drop_refuses_source_failure_or_drift_before_delete);
	UT_RUN(test_cold_foreign_drop_rechecks_scope_after_last_tombstone_proof);
	UT_RUN(test_cold_foreign_drop_does_not_complete_failed_physical_result);
	UT_RUN(test_cold_foreign_drop_preserves_io_error_and_original_scope);
	UT_RUN(test_cold_final_drop_checks_deleted_result_without_reinstall);
	UT_RUN(test_cold_final_drop_rejects_incomplete_or_unbound_result);
	UT_RUN(test_cold_final_drop_sync_failure_or_lost_scope_refuses);
	UT_RUN(test_original_final_abort_checks_result_without_reinstall);
	UT_RUN(test_cold_final_non_drop_keeps_original_install);
	UT_RUN(test_cold_native_drop_requires_empty_main_and_no_auxiliary_forks);
	UT_RUN(test_cold_native_drop_preserves_post_unlink_io_and_namespace_refusal);
	UT_RUN(test_cold_native_drop_finishes_durability_before_return);
	UT_RUN(test_cold_native_drop_sync_refusal_cannot_return_success);
	UT_RUN(test_cold_native_drop_sync_checks_entire_group_before_and_after);
	UT_RUN(test_cold_native_drop_sync_rejects_changed_complete_record);
	UT_RUN(test_native_drop_outside_cold_owner_keeps_original_consumer);
	UT_RUN(test_observed_create_captures_original_birth_without_owning_scope);
	UT_RUN(test_observed_create_refuses_unbound_owner_before_effects);
	UT_RUN(test_native_pending_delete_keeps_birth_before_create_scope_ends);
	UT_RUN(test_native_failed_space_create_never_invents_birth_observation);
	UT_RUN(test_native_birth_survives_error_releasing_created_space);
	UT_RUN(test_two_native_pending_deletes_keep_distinct_births);
	UT_RUN(test_drop_record_preparation_releases_both_pages_before_return);
	UT_RUN(test_drop_resume_rejects_changed_reservation_without_replacing_record);
	UT_RUN(test_drop_resume_preserves_record_and_requires_both_exact_predecessors);
	UT_RUN(test_drop_resume_rechecks_permission_after_page_acquisition);
	UT_RUN(test_drop_resume_read_error_retains_original_cleanup_without_publication);
	UT_RUN(test_registered_drop_record_is_not_physical_write_permission);
	UT_RUN(test_drop_write_refusal_keeps_private_record_and_expires_previous_permission);
	UT_RUN(test_create_fence_refuses_native_main_and_direct_space_before_effects);
	UT_RUN(test_create_keeps_one_native_owner_through_both_forks);
	UT_RUN(test_create_io_error_keeps_original_reference_and_abort_delete);
	UT_RUN(test_create_scope_change_after_main_does_not_publish_space);
	UT_RUN(test_native_structure_claim_passes_locked_identity_and_action);
	UT_RUN(test_maintenance_identity_uses_current_owner_without_backend_id);
	UT_RUN(test_maintenance_identity_retry_keeps_work_and_releases_pin);
	UT_RUN(test_maintenance_identity_preserves_namespace_and_live_page_checks);
	UT_RUN(test_drop_publication_requires_durable_critical_owner_at_runtime);
	UT_RUN(test_native_drop_durable_finish_io_failure_keeps_original_owner);
	UT_RUN(test_native_drop_durable_finish_requires_each_exact_page);
	UT_RUN(test_native_structure_observation_needs_attribution_and_stable_native_flush);
	UT_RUN(test_native_drop_requires_final_space_observation_before_release);
	UT_RUN(test_cold_physical_truncate_touches_only_named_forks);
	UT_RUN(test_cold_physical_truncate_leaves_already_short_forks_alone);
	UT_RUN(test_native_truncate_persists_new_space_before_exposing_incarnation);
	UT_RUN(test_native_truncate_space_write_or_sync_error_does_not_complete);
	UT_RUN(test_native_truncate_readback_requires_every_exact_page);
	UT_RUN(test_native_truncate_readback_io_error_keeps_original_owner);
	UT_RUN(test_cold_physical_preflight_checks_vm_without_truncation_or_fsm_writes);
	UT_RUN(test_native_cold_commit_later_refusal_keeps_all_targets_unmodified);
	UT_RUN(test_native_cold_commit_uses_already_proof_without_local_flush_or_rewrite);
	UT_RUN(test_native_cold_commit_refuses_unproved_tombstone_before_local_mutation);
	UT_RUN(test_cold_physical_truncate_never_grows_a_short_or_retained_main);
	UT_RUN(test_cold_physical_truncate_uses_original_forks_without_local_wal_flush);
	UT_RUN(test_cold_physical_truncate_refuses_owner_and_vm_before_shrink);
	UT_RUN(test_real_create_binds_selected_namespace_and_wal);
	UT_RUN(test_online_space_writes_require_recovered_open);
	UT_RUN(test_pristine_cohort_allows_initial_space_identity_before_open);
	UT_RUN(test_native_space_unavailable_attribution_forgets_under_same_owner);
	UT_RUN(test_no_create_on_legacy_or_unproved_namespace);
	UT_RUN(test_existing_identity_is_never_recreated);
	UT_RUN(test_identity_read_is_exact_and_never_creates);
	UT_RUN(test_recovery_identity_uses_only_restart_namespace);
	UT_RUN(test_real_replay_exact_duplicate_and_preserved_token);
	UT_RUN(test_native_create_registers_abort_cleanup_before_space);
	UT_RUN(test_native_descriptor_recognizes_typed_record);
	UT_RUN(test_truncate_replay_checks_identity_before_native_shrink);
	UT_RUN(test_truncate_replay_preserves_peer_extension_after_durable_identity);
	UT_RUN(test_truncate_mismatch_or_foreign_input_does_not_touch_files);
	UT_RUN(test_truncate_replay_preserves_native_auxiliary_forks);
	UT_RUN(test_aborted_drop_keeps_existing_live_identity);
	UT_RUN(test_subabort_forgets_drop_without_tombstoning);
	UT_RUN(test_create_partial_restart_validates_before_extending);
	UT_RUN(test_truncate_bad_reservation_cannot_change_identity_or_files);
	UT_RUN(test_truncate_partial_restart_finishes_original_physical_owner);
	UT_RUN(test_reservation_owner_uses_exact_page_and_flushes_before_grant);
	UT_RUN(test_reservation_owner_requires_identity_hw_and_exact_pcm_permission);
	UT_RUN(test_extension_reservation_publishes_recovery_before_flush_or_grant);
	UT_RUN(test_reservation_object_refusal_precedes_read_and_mutation);
	UT_RUN(test_reservation_object_drift_under_content_lock_precedes_token);
	UT_RUN(test_reservation_object_drift_after_flush_never_grants_or_reuses);
	UT_RUN(test_reservation_original_namespace_and_recovery_refuse_before_object_sample);
	UT_RUN(test_reservation_other_tiers_keep_original_non_ddl_path);
	UT_RUN(test_revoked_after_flush_never_grants_or_reuses_the_reservation);
	UT_RUN(test_reservation_owner_last_block_then_exhausted);
	UT_RUN(test_reservation_native_replay_exact_before_and_duplicate);
	UT_RUN(test_reservation_replay_refusal_never_changes_target);
	UT_RUN(test_reservation_opcode_cannot_perform_structural_init);
	UT_RUN(test_private_owner_requires_exact_range_and_releases_hw);
	UT_RUN(test_private_owner_releases_hw_on_wal_flush_error);
	UT_RUN(test_native_truncate_logs_pair_after_durable_base_before_publish);
	UT_RUN(test_native_truncate_drains_surviving_origin_bindings_before_new_incarnation);
	UT_RUN(test_native_truncate_failed_origin_drain_refuses_before_structural_change);
	UT_RUN(test_truncate_lost_original_ko_refuses_before_structural_change);
	UT_RUN(test_drop_missing_or_replaced_original_ko_refuses_before_structural_change);
	UT_RUN(test_native_truncate_bad_pair_refuses_before_physical_change);
	UT_RUN(test_native_truncate_syncs_all_shrunken_forks_before_identity);
	UT_RUN(test_native_truncate_effect_follows_original_sync_and_space_readback);
	UT_RUN(test_native_truncate_failed_sync_does_not_publish_identity);
	UT_RUN(test_native_truncate_without_shared_space_keeps_original_sync_policy);
	UT_RUN(test_drop_pair_stays_live_until_native_commit_is_durable);
	UT_RUN(test_drop_precommit_failure_or_abandonment_preserves_live_pages);
	UT_RUN(test_native_commit_logs_decides_and_publishes_before_checkpoint_release);
	UT_RUN(test_committed_drop_records_wal_without_precommit_physical_authorization);
	UT_RUN(test_deferred_record_requires_known_original_mode_and_commit);
	UT_RUN(test_atomic_drop_commit_replays_all_partial_tombstones);
	UT_RUN(test_drop_commit_refuses_missing_or_unbound_payload_before_mutation);
	UT_RUN(test_standalone_tombstone_has_no_commit_authority);
	UT_RUN(test_drop_replay_accepts_only_complete_physical_absence);
	UT_RUN(test_checkpoint_redo_may_begin_at_drop_commit);
	UT_RUN(test_native_commit_optional_tail_and_bounded_parser);
	UT_RUN(test_native_prepared_commit_preserves_empty_gid);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

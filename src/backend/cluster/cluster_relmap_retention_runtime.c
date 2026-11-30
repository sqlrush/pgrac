/* PGRAC: private shared relmap retention coordination.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
#include "postgres.h"

#include "access/clog.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "catalog/pg_tablespace_d.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_relmap_authority.h"
#include "cluster/cluster_relmap_recovery.h"
#include "cluster/cluster_relmap_retention_runtime.h"
#include "cluster/cluster_shmem.h"
#include "miscadmin.h"
#include "postmaster/interrupt.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/relmapper.h"

#define RELMAP_RETENTION_RUNTIME_NAME "pgrac relmap retention"
#define RELMAP_RETENTION_RUNTIME_MAGIC 0x52525432U
#define RELMAP_RETENTION_RUNTIME_VERSION 3

typedef struct RelmapRetentionRuntimeShmem {
	uint32 magic;
	uint32 version;
	Size bytes;
	int tranche;
	/* All origins, begin, ACTIVE, future release and truncate/allocation guards
	 * must share this one lock. XidGenLock precedes it; no native owner call,
	 * SLRU acquisition or I/O is allowed while it is held. */
	LWLock lock;
	ClusterRelmapRetentionDirectory directories[CLUSTER_MAX_NODES];
} RelmapRetentionRuntimeShmem;

static RelmapRetentionRuntimeShmem *relmap_runtime_shmem;

/* PGRAC: only an original successful begin creates this backend's routing
 * duty. It is not shmem completeness or a release receipt. Keep it across
 * ERROR/reattachment; a different actual FullXid never inherits the duty.
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
static struct {
	uint64 top_full_xid;
	int origin;
	int pid;
	uint64 system, database, epoch, admitted, boot;
} relmap_runtime_active_owner;

static Size
relmap_runtime_shmem_size(void)
{
	return MAXALIGN(sizeof(RelmapRetentionRuntimeShmem));
}

static void
relmap_runtime_shmem_init(void)
{
	RelmapRetentionRuntimeShmem *shared;
	bool found;

	/* Never retain a previously usable process-local pointer on refusal. */
	relmap_runtime_shmem = NULL;
	shared = ShmemInitStruct(RELMAP_RETENTION_RUNTIME_NAME, relmap_runtime_shmem_size(), &found);
	if (!found) {
		memset(shared, 0, relmap_runtime_shmem_size());
		shared->magic = RELMAP_RETENTION_RUNTIME_MAGIC;
		shared->version = RELMAP_RETENTION_RUNTIME_VERSION;
		shared->bytes = relmap_runtime_shmem_size();
		shared->tranche = LWLockNewTrancheId();
		LWLockInitialize(&shared->lock, shared->tranche);
		/* Zero is UNKNOWN, never evidence of an empty qualified origin. There
		 * is deliberately no ordinary-backend COMPLETE publication interface. */
	} else if (shared->magic != RELMAP_RETENTION_RUNTIME_MAGIC
			   || shared->version != RELMAP_RETENTION_RUNTIME_VERSION
			   || shared->bytes != relmap_runtime_shmem_size() || shared->tranche <= 0
			   || shared->tranche != shared->lock.tranche)
		ereport(FATAL, (errmsg("incompatible shared relmap retention state")));

	/* EXEC_BACKEND attaches the existing lock/tranche without resetting it or
	 * touching any origin's UNKNOWN/BUILDING/COMPLETE state, pins or inflight. */
	LWLockRegisterTranche(shared->tranche, "ClusterRelmapRetention");
	relmap_runtime_shmem = shared;
}

void
cluster_relmap_retention_runtime_shmem_register(void)
{
	static const ClusterShmemRegion region = {
		.name = RELMAP_RETENTION_RUNTIME_NAME,
		.size_fn = relmap_runtime_shmem_size,
		.init_fn = relmap_runtime_shmem_init,
		.lwlock_count = 1,
		.owner_subsys = "cluster_relmap",
		.reserved_flags = 0,
	};

	cluster_shmem_register_region(&region);
}

bool
cluster_relmap_retention_runtime_recovery_invalidate_v2(void)
{
	if (!AmStartupProcess() || relmap_runtime_shmem == NULL || CritSectionCount != 0
		|| ShutdownRequestPending || LWLockHeldByMe(RelationMappingLock)
		|| LWLockHeldByMe(XidGenLock) || LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return false;

	/* Revoke the old recovery generation as one cut before observing any new
	 * source set. Invalidation preserves obligations and inflight native cuts;
	 * it neither rebuilds a directory nor authorizes a destructive consumer. */
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	for (unsigned origin = 0; origin < CLUSTER_MAX_NODES; origin++)
		cluster_relmap_retention_invalidate(&relmap_runtime_shmem->directories[origin]);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return true;
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_begin_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Namespace *identity, uint64 generation)
{
	ClusterRelmapRetentionResult result;

	if (sample == NULL || identity == NULL || sample->owner.node >= CLUSTER_MAX_NODES)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL)
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	/* The original adapter rechecks provenance/namespace and samples the real
	 * published TT receipt outside the lock. Only its pure core runs inside. */
	result = cluster_relmap_owner_retention_begin_v2(sample, identity, generation,
		&relmap_runtime_shmem->directories[sample->owner.node], &relmap_runtime_shmem->lock);
	if (result == CLUSTER_RELMAP_RETENTION_OK) {
		relmap_runtime_active_owner.top_full_xid = sample->owner.top_full_xid;
		relmap_runtime_active_owner.origin = sample->owner.node;
		relmap_runtime_active_owner.pid = sample->producer_pid;
		relmap_runtime_active_owner.system = identity->system_identifier;
		relmap_runtime_active_owner.database = identity->database_incarnation;
		relmap_runtime_active_owner.epoch = sample->owner.membership_epoch;
		relmap_runtime_active_owner.admitted = sample->owner.admitted_incarnation;
		relmap_runtime_active_owner.boot = sample->owner.boot_incarnation;
	}
	return result;
}

/* At this call site CLOG is terminal and the original backend still owns
 * the complete TT vector. RESERVED and failed publishers are not absence. */
void
cluster_relmap_retention_runtime_terminal_tt_probe_v2(TransactionId xid)
{
	ClusterRelmapRetentionDirectory *directory;
	uint64 full = relmap_runtime_active_owner.top_full_xid;

	if (!full || !relmap_runtime_shmem || !cluster_enabled || !cluster_shared_config
		|| MyBackendType != B_BACKEND || IsTransactionState() || CritSectionCount
		|| ShutdownRequestPending || MyProcPid != relmap_runtime_active_owner.pid
		|| cluster_node_id != relmap_runtime_active_owner.origin
		|| !TransactionIdIsNormal(xid) || (TransactionId)full != xid
		|| U64FromFullTransactionId(GetTopFullTransactionIdIfAny()) != full
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(XidGenLock)
		|| LWLockHeldByMe(&relmap_runtime_shmem->lock) || cluster_tt_local_has_binding(xid))
		return;
	directory = &relmap_runtime_shmem->directories[cluster_node_id];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	if (directory->state == CLUSTER_RELMAP_RETENTION_COMPLETE
		&& directory->origin == cluster_node_id
		&& directory->system_identifier == relmap_runtime_active_owner.system
		&& directory->database_incarnation == relmap_runtime_active_owner.database) {
		/* One canonical binding covers all namespaces of the FullXid. A
		 * positive sibling contradicts an empty backend vector. */
		for (int i = 0; i < CLUSTER_RELMAP_RETENTION_CAPACITY; ++i) {
			const ClusterRelmapRetentionPin *pin = &directory->pins[i];
			if (pin->occupied && pin->key.top_full_xid == full && pin->has_tt_binding)
				goto done;
		}
		for (int i = 0; i < CLUSTER_RELMAP_RETENTION_CAPACITY; ++i) {
			ClusterRelmapRetentionPin *pin = &directory->pins[i];
			if (pin->occupied && !pin->has_tt_binding && pin->key.top_full_xid == full
				&& pin->key.origin == cluster_node_id
				&& pin->key.membership_epoch == relmap_runtime_active_owner.epoch
				&& pin->key.admitted_incarnation == relmap_runtime_active_owner.admitted
				&& pin->key.boot_incarnation == relmap_runtime_active_owner.boot)
				pin->terminal_no_tt = true;
		}
	}
done:
	LWLockRelease(&relmap_runtime_shmem->lock);
}

bool
cluster_relmap_retention_runtime_debt_owner_v2(const ClusterRelmapRetentionKey *key,
	XLogRecPtr wal_end, ClusterRelmapDebtOwnerV2 *out)
{
	bool ok;

	if (MyBackendType != B_STARTUP || !AmStartupProcess() || !relmap_runtime_shmem
		|| !key || key->origin >= CLUSTER_MAX_NODES
		|| CritSectionCount || ShutdownRequestPending || LWLockHeldByMe(RelationMappingLock)
		|| LWLockHeldByMe(XidGenLock) || LWLockHeldByMe(&relmap_runtime_shmem->lock)
		|| !out || ((uintptr_t)out <= (uintptr_t)relmap_runtime_shmem
			? (uintptr_t)relmap_runtime_shmem - (uintptr_t)out < sizeof(*out)
			: (uintptr_t)out - (uintptr_t)relmap_runtime_shmem < sizeof(*relmap_runtime_shmem)))
		return false;
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	ok = cluster_relmap_retention_debt_owner_v2(&relmap_runtime_shmem->directories[key->origin], key, wal_end, out);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return ok;
}

static ClusterRelmapRetentionResult
relmap_runtime_producer_key(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Namespace *identity, uint64 generation, bool terminal,
	ClusterRelmapRetentionKey *key)
{
	if (sample == NULL || identity == NULL || generation == 0
		|| sample->owner.node >= CLUSTER_MAX_NODES)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL || LWLockHeldByMe(&relmap_runtime_shmem->lock)
		|| !(terminal ? cluster_relmap_owner_terminal_matches_v2(sample)
			: cluster_relmap_owner_matches_v2(sample)))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	if (identity->system_identifier != sample->writer.ref.claim.identity.system_identifier
		|| identity->database_incarnation != sample->writer.ref.claim.database_incarnation
		|| (identity->shared ? identity->dbid != InvalidOid
			: !OidIsValid(MyDatabaseId) || identity->dbid != MyDatabaseId))
		return CLUSTER_RELMAP_RETENTION_INVALID;
	key->identity = *identity;
	key->generation = generation;
	key->origin = sample->owner.node;
	key->top_full_xid = sample->owner.top_full_xid;
	key->membership_epoch = sample->owner.membership_epoch;
	key->admitted_incarnation = sample->owner.admitted_incarnation;
	key->boot_incarnation = sample->owner.boot_incarnation;
	return CLUSTER_RELMAP_RETENTION_OK;
}

/* Caller holds the one runtime lock. This observation alone is never stage
 * permission: the storage writer must still mark the exact pin under it. */
static ClusterRelmapRetentionResult
relmap_runtime_directory_matches(const ClusterRelmapRetentionDirectory *directory,
	const ClusterRelmapRetentionKey *key)
{
	if (directory->state != CLUSTER_RELMAP_RETENTION_COMPLETE)
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	if (directory->origin != key->origin
		|| directory->system_identifier != key->identity.system_identifier
		|| directory->database_incarnation != key->identity.database_incarnation)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	return CLUSTER_RELMAP_RETENTION_OK;
}

/* Read-only conjunct; no image/storage or terminal authority is minted. */
bool
cluster_relmap_retention_runtime_check_staged_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Image *staged)
{
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;

	if (staged == NULL || staged->pending_owner.wal_end == InvalidXLogRecPtr
		|| LWLockHeldByMe(XidGenLock)
		|| relmap_runtime_producer_key(sample, &staged->identity,
			staged->pending_generation, false, &key) != CLUSTER_RELMAP_RETENTION_OK)
		return false;
	if (staged->pending_owner.node != sample->owner.node
		|| staged->pending_owner.top_full_xid != sample->owner.top_full_xid
		|| staged->pending_owner.membership_epoch != sample->owner.membership_epoch
		|| staged->pending_owner.admitted_incarnation != sample->owner.admitted_incarnation
		|| staged->pending_owner.boot_incarnation != sample->owner.boot_incarnation)
		return false;
	directory = &relmap_runtime_shmem->directories[key.origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, &key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_stage_check(directory, &key, staged->pending_owner.wal_end);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result == CLUSTER_RELMAP_RETENTION_OK && cluster_relmap_owner_matches_v2(sample);
}

XLogRecPtr
cluster_relmap_retention_runtime_insert_pending_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Namespace *identity, uint64 generation, const RelMapFile *pending)
{
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionResult result;
	ClusterRelmapV2Image checked = { 0 };
	uint8 wire[CLUSTER_RELMAP_V2_FILE_SIZE];
	xl_relmap_update update = { 0 };
	XLogRecPtr end;

	if (pending == NULL || generation < 2
		|| relmap_runtime_producer_key(sample, identity, generation, false, &key)
			!= CLUSTER_RELMAP_RETENTION_OK
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| LWLockHeldByMe(XidGenLock)
		|| U64FromFullTransactionId(GetCurrentFullTransactionIdIfAny()) != key.top_full_xid)
		return InvalidXLogRecPtr;
	update.dbid = key.identity.dbid;
	update.tsid = key.identity.shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace;
	update.nbytes = sizeof(RelMapFile);
	if (!key.identity.shared && (!OidIsValid(update.tsid) || update.tsid == GLOBALTABLESPACE_OID))
		return InvalidXLogRecPtr;
	/* Validate and retain this call's exact native bytes before WAL construction.
	 * This temporary clean codec image grants no committed/base authority. */
	checked.identity = key.identity;
	checked.committed_generation = generation - 1;
	checked.committed = *pending;
	if (cluster_relmap_v2_encode(&checked, wire, sizeof(wire)) != CLUSTER_RELMAP_V2_VALID)
		return InvalidXLogRecPtr;

	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = cluster_relmap_retention_prepare_check(
		&relmap_runtime_shmem->directories[key.origin], &key);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK || !cluster_relmap_owner_matches_v2(sample))
		return InvalidXLogRecPtr;

	/* Original native RELMAP format/order. Never query or assign the top xid
	 * inside CRIT; XLogInsert uses the already checked original current xid.
	 * Native critical errors propagate/fail-stop with all obligations retained. */
	START_CRIT_SECTION();
	XLogBeginInsert();
	XLogRegisterData((char *) &update, MinSizeOfRelmapUpdate);
	XLogRegisterData((char *) &checked.committed, sizeof(RelMapFile));
	end = XLogInsert(RM_RELMAP_ID, XLOG_RELMAP_UPDATE);
	if (end != InvalidXLogRecPtr)
		XLogFlush(end);
	END_CRIT_SECTION();
	if (end == InvalidXLogRecPtr
		|| !cluster_relmap_retention_runtime_write_pending_v2(sample, identity, generation,
			end, &checked.committed))
		return InvalidXLogRecPtr;
	return end;
}

/* Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md */
XLogRecPtr
cluster_relmap_retention_runtime_insert_managed_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRecoveryFileIdentityV2 *registered_identity, const ClusterRelmapV2Image *intent)
{
	ClusterRelmapOwnerSampleV2 original;
	ClusterRecoveryFileIdentityV2 bound;
	ClusterRelmapV2Image image;
	ClusterRelmapFilePairV2 pair;
	ClusterRelmapRetentionKey key = {0};
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;
	unsigned char wal[CLUSTER_RELMAP_FILE_SIZE_V2];
	unsigned char pending[CLUSTER_RELMAP_FILE_SIZE_V2];
	XLogRecPtr end;

	if (sample == NULL || registered_identity == NULL || intent == NULL || !enableFsync)
		return InvalidXLogRecPtr;
	/* Keep the originally selected values across native and storage calls. */
	original = *sample;
	bound = *registered_identity;
	image = *intent;
	if (!LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| LWLockHeldByMe(XidGenLock)
		|| relmap_runtime_producer_key(&original, &image.identity,
			image.pending_generation, false, &key) != CLUSTER_RELMAP_RETENTION_OK
		|| U64FromFullTransactionId(GetCurrentFullTransactionIdIfAny()) != key.top_full_xid
		|| bound.tablespace_oid != (image.identity.shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace)
		|| memcmp(bound.storage_uuid, original.writer.ref.claim.identity.storage_uuid, 16) != 0
		|| image.pending_owner.node != original.owner.node
		|| image.pending_owner.top_full_xid != original.owner.top_full_xid
		|| image.pending_owner.membership_epoch != original.owner.membership_epoch
		|| image.pending_owner.admitted_incarnation != original.owner.admitted_incarnation
		|| image.pending_owner.boot_incarnation != original.owner.boot_incarnation
		|| !cluster_relmap_wal_encode_intent_v2(&bound, &image, wal, sizeof(wal)))
		return InvalidXLogRecPtr;

	directory = &relmap_runtime_shmem->directories[key.origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = cluster_relmap_retention_prepare_check(directory, &key);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK
		|| !cluster_relmap_authority_managed_read_v2(&bound, &pair)
		|| !pair.view.pending_complete || pair.view.has_pending
		|| pair.view.committed_generation != image.committed_generation
		|| memcmp(&pair.view.committed, &image.committed, sizeof(RelMapFile)) != 0)
		return InvalidXLogRecPtr;
	/* Base I/O cannot turn a canceled/changed preparation into WAL permission. */
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = cluster_relmap_retention_prepare_check(directory, &key);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| !cluster_relmap_owner_matches_v2(&original))
		return InvalidXLogRecPtr;

	START_CRIT_SECTION();
	XLogBeginInsert();
	XLogRegisterData((char *) wal, sizeof(wal));
	end = XLogInsert(RM_RELMAP_ID, XLOG_RELMAP_UPDATE_V2);
	if (end != InvalidXLogRecPtr)
		XLogFlush(end);
	END_CRIT_SECTION();
	if (end == InvalidXLogRecPtr || !cluster_relmap_owner_matches_v2(&original)
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| !cluster_relmap_wal_rebuild_pending_v2(wal, sizeof(wal), &bound,
			end, pending, sizeof(pending)))
		return InvalidXLogRecPtr;
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = cluster_relmap_retention_prepare_check(directory, &key);
	LWLockRelease(&relmap_runtime_shmem->lock);
	image.pending_owner.wal_end = end;
	if (result != CLUSTER_RELMAP_RETENTION_OK
		|| !cluster_relmap_authority_managed_write_pending_v2(&bound, image.pending_generation,
			&image.pending_owner, &image.pending, directory, &relmap_runtime_shmem->lock)
		|| !cluster_relmap_owner_matches_v2(&original)
		|| !cluster_relmap_authority_managed_read_v2(&bound, &pair)
		|| memcmp(pair.bytes[0], pending, sizeof(pending)) != 0
		|| memcmp(pair.bytes[1], pending, sizeof(pending)) != 0
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| !cluster_relmap_retention_runtime_check_staged_v2(&original, &image))
		return InvalidXLogRecPtr;
	return end;
}

bool
cluster_relmap_retention_runtime_write_pending_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Namespace *identity, uint64 generation, XLogRecPtr wal_end,
	const RelMapFile *pending)
{
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapV2Owner owner;
	ClusterRelmapRetentionResult result;

	if (pending == NULL || wal_end == InvalidXLogRecPtr
		|| relmap_runtime_producer_key(sample, identity, generation, false, &key) != CLUSTER_RELMAP_RETENTION_OK)
		return false;
	directory = &relmap_runtime_shmem->directories[key.origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, &key);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK)
		return false;
	owner = sample->owner;
	owner.wal_end = wal_end;
	/* Never cancel here, including a false return before the caller arms its
	 * ordinary cleanup. The storage writer owns the pre-write stage marker. */
	return cluster_relmap_authority_v2_write_pending(identity, generation, &owner, pending,
		directory, &relmap_runtime_shmem->lock) && cluster_relmap_owner_matches_v2(sample);
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_cancel_prepare_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Namespace *identity, uint64 generation)
{
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;

	result = relmap_runtime_producer_key(sample, identity, generation, false, &key);
	if (result != CLUSTER_RELMAP_RETENTION_OK)
		return result;
	directory = &relmap_runtime_shmem->directories[key.origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, &key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_cancel_prepare(directory, &key);
	if (result == CLUSTER_RELMAP_RETENTION_OK
		&& relmap_runtime_active_owner.top_full_xid == key.top_full_xid
		&& relmap_runtime_active_owner.origin == key.origin
		&& relmap_runtime_active_owner.pid == MyProcPid) {
		bool remaining = false;

		/* Only the original COMPLETE directory, after a proven zero-effect
		 * cancellation, can show that this backend has no remaining duty. */
		for (unsigned i = 0; i < CLUSTER_RELMAP_RETENTION_CAPACITY; i++)
			if (directory->pins[i].occupied
				&& directory->pins[i].key.top_full_xid == key.top_full_xid) {
				remaining = true;
				break;
			}
		if (!remaining)
			memset(&relmap_runtime_active_owner, 0, sizeof(relmap_runtime_active_owner));
	}
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

/* Native terminal I/O has finished before acquiring the original map lock.
 * ERROR follows the original backend lock unwind; no obligation is canceled. */
static ClusterRelmapV2ClearResult
relmap_runtime_finish_managed_pair(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRecoveryFileIdentityV2 *identity, const ClusterRelmapV2Image *staged,
	ClusterRelmapRetentionDirectory *directory, const ClusterRelmapRetentionKey *key,
	bool publish)
{
	ClusterRelmapRetentionResult result;
	ClusterRelmapV2ClearResult cleared = CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;

	LWLockAcquire(RelationMappingLock, LW_EXCLUSIVE);
	if (!cluster_relmap_owner_terminal_matches_v2(sample))
		goto done;
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_stage_check(directory, key, staged->pending_owner.wal_end);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK)
		goto done;
	cleared = publish ? cluster_relmap_authority_managed_publish_v2(identity, staged)
		: cluster_relmap_authority_managed_discard_pending_v2(identity, staged);
	if (cleared != CLUSTER_RELMAP_V2_CLEARED_POSTREAD
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| !cluster_relmap_owner_terminal_matches_v2(sample)) {
		cleared = CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
		goto done;
	}
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_stage_check(directory, key, staged->pending_owner.wal_end);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK)
		cleared = CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
done:
	if (LWLockHeldByMe(RelationMappingLock))
		LWLockRelease(RelationMappingLock);
	return cleared;
}

/* The original producer supplies terminal polarity. This routes storage
 * cleanup only; a staged obligation survives success, refusal and ERROR. */
static ClusterRelmapV2ClearResult
relmap_runtime_finish_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Image *staged, bool publish,
	const ClusterRecoveryFileIdentityV2 *managed)
{
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;
	ClusterRelmapV2ClearResult cleared;

	if (staged == NULL || staged->pending_owner.wal_end == InvalidXLogRecPtr
		|| relmap_runtime_producer_key(sample, &staged->identity,
			staged->pending_generation, true, &key) != CLUSTER_RELMAP_RETENTION_OK)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	if (staged->pending_owner.node != sample->owner.node
		|| staged->pending_owner.top_full_xid != sample->owner.top_full_xid
		|| staged->pending_owner.membership_epoch != sample->owner.membership_epoch
		|| staged->pending_owner.admitted_incarnation != sample->owner.admitted_incarnation
		|| staged->pending_owner.boot_incarnation != sample->owner.boot_incarnation)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	directory = &relmap_runtime_shmem->directories[key.origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, &key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_stage_check(directory, &key, staged->pending_owner.wal_end);
	LWLockRelease(&relmap_runtime_shmem->lock);
	if (result != CLUSTER_RELMAP_RETENTION_OK)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;

	if (publish) {
#ifdef USE_PGRAC_CLUSTER
		ClusterRelmapRecoveryNativeTerminal native = { 0 };

		/* The original native commit precedes this cleanup. Sync/read back
		 * that current owner's CLOG fact before clearing either pending copy;
		 * the caller's requested polarity alone is not this observation.
		 * Abort discards earlier, before its native abort record, unchanged. */
		if (!cluster_relmap_recovery_native_terminal_sync(sample, &native)
			|| native.status != TRANSACTION_STATUS_COMMITTED
			|| native.top_full_xid != key.top_full_xid
			|| native.bounds.system_identifier != key.identity.system_identifier
			|| native.bounds.database_incarnation != key.identity.database_incarnation
			|| native.bounds.origin != key.origin
			|| native.bounds.membership_epoch != key.membership_epoch
			|| native.bounds.admitted_incarnation != key.admitted_incarnation
			|| native.bounds.boot_incarnation != key.boot_incarnation
			|| native.bounds.native_floor > key.top_full_xid
			|| native.bounds.last_issued < key.top_full_xid
			|| !cluster_relmap_owner_terminal_matches_v2(sample))
			return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
		/* Native I/O can outlive the first directory/pin observation. */
		LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
		result = relmap_runtime_directory_matches(directory, &key);
		if (result == CLUSTER_RELMAP_RETENTION_OK)
			result = cluster_relmap_retention_stage_check(directory, &key, staged->pending_owner.wal_end);
		LWLockRelease(&relmap_runtime_shmem->lock);
		if (result != CLUSTER_RELMAP_RETENTION_OK)
			return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
#else
		/* Native terminal observation is unavailable without cluster support. */
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
#endif
	}

	if (managed != NULL)
		return relmap_runtime_finish_managed_pair(sample, managed, staged, directory, &key, publish);

	/* Existing storage validates the full image, writes/syncs BOTH copies and
	 * reads back this call's result, even for a clean retry. Never hold the
	 * retention lock across that I/O or the original native owner recheck. */
	cleared = publish ? cluster_relmap_authority_v2_publish(staged)
		: cluster_relmap_authority_v2_discard_pending(staged);
	if (cleared != CLUSTER_RELMAP_V2_CLEARED_POSTREAD
		|| !cluster_relmap_owner_terminal_matches_v2(sample))
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_directory_matches(directory, &key);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_stage_check(directory, &key, staged->pending_owner.wal_end);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result == CLUSTER_RELMAP_RETENTION_OK ? CLUSTER_RELMAP_V2_CLEARED_POSTREAD
		: CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
}

ClusterRelmapV2ClearResult
cluster_relmap_retention_runtime_publish_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Image *staged)
{
	return relmap_runtime_finish_v2(sample, staged, true, NULL);
}

ClusterRelmapV2ClearResult
cluster_relmap_retention_runtime_discard_pending_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRelmapV2Image *staged)
{
	return relmap_runtime_finish_v2(sample, staged, false, NULL);
}

static ClusterRelmapV2ClearResult
relmap_runtime_finish_managed_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRecoveryFileIdentityV2 *registered_identity,
	const ClusterRelmapV2Image *staged, bool publish)
{
	ClusterRelmapOwnerSampleV2 original;
	ClusterRecoveryFileIdentityV2 bound;
	ClusterRelmapV2Image image;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];

	if (sample == NULL || registered_identity == NULL || staged == NULL || !enableFsync
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(XidGenLock))
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	original = *sample;
	bound = *registered_identity;
	image = *staged;
	if (bound.tablespace_oid != (image.identity.shared ? GLOBALTABLESPACE_OID : MyDatabaseTableSpace)
		|| memcmp(bound.storage_uuid, original.writer.ref.claim.identity.storage_uuid, 16) != 0
		|| !cluster_relmap_file_encode_v2(&bound, &image, bytes, sizeof(bytes)))
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	return relmap_runtime_finish_v2(&original, &image, publish, &bound);
}

ClusterRelmapV2ClearResult
cluster_relmap_retention_runtime_publish_managed_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRecoveryFileIdentityV2 *registered_identity, const ClusterRelmapV2Image *staged)
{
	return relmap_runtime_finish_managed_v2(sample, registered_identity, staged, true);
}

ClusterRelmapV2ClearResult
cluster_relmap_retention_runtime_discard_pending_managed_v2(const ClusterRelmapOwnerSampleV2 *sample,
	const ClusterRecoveryFileIdentityV2 *registered_identity, const ClusterRelmapV2Image *staged)
{
	return relmap_runtime_finish_managed_v2(sample, registered_identity, staged, false);
}

static bool
relmap_runtime_binding_context(void)
{
	return cluster_enabled && cluster_shared_config
		&& cluster_node_id >= 0 && cluster_node_id < CLUSTER_MAX_NODES
		&& MyBackendType == B_BACKEND && MyProcPid > 0 && CritSectionCount == 0
		&& !ShutdownRequestPending && IsTransactionState() && !RecoveryInProgress();
}

/*
 * Attach only the original ACTIVE owner's existing receipt. No assignment,
 * publication or owner query occurs inside the retention lock. The global
 * relmap X lock is unnecessary: this can only strengthen existing pins.
 * Refusal returns without cancelling ACTIVE or any retention responsibility.
 */
ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_bind_current_v2(void)
{
	ClusterWalWriterToken writer;
	ClusterCanonicalTxnBinding binding;
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;
	FullTransactionId top;
	int origin, pid;

	if (relmap_runtime_shmem == NULL || !relmap_runtime_binding_context()
		|| LWLockHeldByMe(RelationMappingLock) || LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	origin = cluster_node_id;
	pid = MyProcPid;
	top = GetTopFullTransactionIdIfAny();
	if (!FullTransactionIdIsValid(top) || !TransactionIdIsNormal(XidFromFullTransactionId(top))
		|| cluster_wal_writer_begin(GetWALInsertionTimeLine(), &writer)
			!= CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| !cluster_tt_local_get_published_binding(XidFromFullTransactionId(top), &binding))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	if (!relmap_runtime_binding_context() || cluster_node_id != origin || MyProcPid != pid
		|| U64FromFullTransactionId(GetTopFullTransactionIdIfAny()) != U64FromFullTransactionId(top)
		|| GetWALInsertionTimeLine() != writer.ref.timeline
		|| cluster_wal_writer_check(&writer) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;

	directory = &relmap_runtime_shmem->directories[origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	if (directory->state != CLUSTER_RELMAP_RETENTION_COMPLETE)
		result = CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	else if (directory->origin != origin
		|| directory->system_identifier != writer.ref.claim.identity.system_identifier
		|| directory->database_incarnation != writer.ref.claim.database_incarnation)
		result = CLUSTER_RELMAP_RETENTION_INVALID;
	else
		result = cluster_relmap_retention_bind(directory, U64FromFullTransactionId(top), &binding);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

bool
cluster_relmap_retention_runtime_after_active_v2(TransactionId top_xid)
{
	FullTransactionId top;

	/* No dormant producer begin in this backend means no new v2 duty. Do
	 * not consult an UNKNOWN directory or assign an xid for ordinary v1. */
	if (relmap_runtime_active_owner.top_full_xid == 0)
		return true;
	top = GetTopFullTransactionIdIfAny();
	if (!FullTransactionIdIsValid(top) || !TransactionIdIsNormal(XidFromFullTransactionId(top)))
		return false;
	if (U64FromFullTransactionId(top) != relmap_runtime_active_owner.top_full_xid)
		return true;
	if (XidFromFullTransactionId(top) != top_xid
		|| relmap_runtime_active_owner.origin != cluster_node_id
		|| relmap_runtime_active_owner.pid != MyProcPid)
		return false;
	return cluster_relmap_retention_runtime_bind_current_v2() == CLUSTER_RELMAP_RETENTION_OK;
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_tt_release_check_v2(uint64 system_identifier,
	uint64 database_incarnation, const ClusterCanonicalTxnBinding *binding)
{
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;
	int origin;

	if (system_identifier == 0 || database_incarnation == 0 || binding == NULL
		|| binding->origin_instance == 0 || binding->origin_instance > CLUSTER_MAX_NODES)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL || LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	origin = binding->origin_instance - 1;
	directory = &relmap_runtime_shmem->directories[origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	if (directory->state != CLUSTER_RELMAP_RETENTION_COMPLETE)
		result = CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	else if (directory->origin != origin || directory->system_identifier != system_identifier
		|| directory->database_incarnation != database_incarnation)
		result = CLUSTER_RELMAP_RETENTION_INVALID;
	else
		result = cluster_relmap_retention_tt_release_check(directory, binding);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

/* Caller holds the sole runtime lock; no ordinary owner can publish COMPLETE
 * through these adapters. The receipt identifies the original directory even
 * when this backend's current node differs from the original owner's origin. */
static ClusterRelmapRetentionResult
relmap_runtime_origin_matches(const ClusterRelmapRetentionDirectory *directory,
	uint64 system_identifier, uint64 database_incarnation, uint16 origin)
{
	if (directory->state != CLUSTER_RELMAP_RETENTION_COMPLETE)
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	if (directory->origin != origin || directory->system_identifier != system_identifier
		|| directory->database_incarnation != database_incarnation)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	return CLUSTER_RELMAP_RETENTION_OK;
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_truncate_begin_v2(uint64 system_identifier,
	uint64 database_incarnation, uint16 origin, uint64 requested_cutoff,
	ClusterRelmapRetentionRuntimeTruncateV2 *reservation)
{
	ClusterRelmapRetentionRuntimeTruncateV2 prepared = { 0 };
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;

	if (system_identifier == 0 || database_incarnation == 0 || origin >= CLUSTER_MAX_NODES
		|| reservation == NULL)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL || LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	directory = &relmap_runtime_shmem->directories[origin];
	prepared.system_identifier = system_identifier;
	prepared.database_incarnation = database_incarnation;
	prepared.origin = origin;
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_origin_matches(directory, system_identifier, database_incarnation, origin);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = cluster_relmap_retention_truncate_begin(directory, requested_cutoff, &prepared.reservation);
	/* The pure core clears its output on refusal. Keep that local so a BUSY
	 * retry cannot erase the original owner's still-live routing receipt. */
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		*reservation = prepared;
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

static ClusterRelmapRetentionResult
relmap_runtime_truncate_finish(const ClusterRelmapRetentionRuntimeTruncateV2 *reservation,
	bool uncertain)
{
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;

	if (reservation == NULL || reservation->system_identifier == 0
		|| reservation->database_incarnation == 0 || reservation->origin >= CLUSTER_MAX_NODES)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL || LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	directory = &relmap_runtime_shmem->directories[reservation->origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_origin_matches(directory, reservation->system_identifier,
		reservation->database_incarnation, reservation->origin);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = uncertain
			? cluster_relmap_retention_truncate_uncertain(directory, &reservation->reservation)
			: cluster_relmap_retention_truncate_complete(directory, &reservation->reservation);
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_truncate_complete_v2(
	const ClusterRelmapRetentionRuntimeTruncateV2 *reservation)
{
	return relmap_runtime_truncate_finish(reservation, false);
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_truncate_uncertain_v2(
	const ClusterRelmapRetentionRuntimeTruncateV2 *reservation)
{
	return relmap_runtime_truncate_finish(reservation, true);
}

static ClusterRelmapRetentionResult
relmap_runtime_allocation_guard(uint64 system_identifier, uint64 database_incarnation,
	uint16 origin, uint64 candidate, ClusterRelmapRetentionAllocationPublishV2 publish,
	void *argument)
{
	ClusterRelmapRetentionDirectory *directory;
	ClusterRelmapRetentionResult result;

	if (system_identifier == 0 || database_incarnation == 0 || origin >= CLUSTER_MAX_NODES)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	if (relmap_runtime_shmem == NULL || !LWLockHeldByMeInMode(XidGenLock, LW_EXCLUSIVE)
		|| LWLockHeldByMe(&relmap_runtime_shmem->lock))
		return CLUSTER_RELMAP_RETENTION_UNAVAILABLE;
	directory = &relmap_runtime_shmem->directories[origin];
	LWLockAcquire(&relmap_runtime_shmem->lock, LW_EXCLUSIVE);
	result = relmap_runtime_origin_matches(directory, system_identifier, database_incarnation, origin);
	if (result == CLUSTER_RELMAP_RETENTION_OK)
		result = publish != NULL ? cluster_relmap_retention_allocation_observe(directory, candidate)
			: cluster_relmap_retention_allocation_check(directory, candidate);
	if (publish != NULL && result == CLUSTER_RELMAP_RETENTION_OK) {
		/* Do not escape this acquisition or unlock before the original nofail
		 * stores: a previous top could otherwise add a pin after the final cut.
		 * Keep cleanup lexical so ERROR cannot leave a stale begin/end marker
		 * that later releases some unrelated acquisition by this backend. */
		PG_TRY();
		{
			publish(argument);
		}
		PG_CATCH();
		{
			/* ERROR resets InterruptHoldoffCount. Match LWLockReleaseAll
			 * before the release resumes interrupts; never rewind even a
			 * partial publication. Native cleanup still owns XidGenLock. */
			HOLD_INTERRUPTS();
			LWLockRelease(&relmap_runtime_shmem->lock);
			PG_RE_THROW();
		}
		PG_END_TRY();
	}
	LWLockRelease(&relmap_runtime_shmem->lock);
	return result;
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_allocation_check_v2(uint64 system_identifier,
	uint64 database_incarnation, uint16 origin, uint64 candidate)
{
	return relmap_runtime_allocation_guard(system_identifier, database_incarnation,
		origin, candidate, NULL, NULL);
}

ClusterRelmapRetentionResult
cluster_relmap_retention_runtime_allocation_publish_v2(uint64 system_identifier,
	uint64 database_incarnation, uint16 origin, uint64 candidate,
	ClusterRelmapRetentionAllocationPublishV2 publish, void *argument)
{
	if (publish == NULL)
		return CLUSTER_RELMAP_RETENTION_INVALID;
	return relmap_runtime_allocation_guard(system_identifier, database_incarnation,
		origin, candidate, publish, argument);
}

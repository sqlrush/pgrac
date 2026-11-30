/*-------------------------------------------------------------------------
 *
 * cluster_space_storage.c
 *    Native buffer and WAL integration for the SPACE identity profile.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/backend/cluster/cluster_space_storage.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xact.h"
#include "catalog/pg_control.h"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_hw.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_page_producer.h"
#include "cluster/cluster_page_wal.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_mrp.h"
#include "cluster/cluster_space_recovery.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_undo_recovery.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/cluster_write_fence.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_smgr.h"
#include "cluster/storage/cluster_drop_witness.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/checksum.h"
#include "storage/md.h"
#include "storage/fd.h"
#include "storage/smgr.h"
#include "storage/proc.h"
#include "utils/catcache.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/memutils.h"
#include "utils/rel.h"

/* Backend-private adjunct, like the native relfilenumber mapping cache.
 * No cached pointer is persisted in a relcache initialization file. */
typedef struct SpaceIdentityCacheEntry {
	Oid relid;
	ClusterSpaceIdentity identity;
} SpaceIdentityCacheEntry;

static HTAB *space_identity_cache;
static uint64 space_identity_invalidations;

static bool
space_online_recovered_open(void)
{
	if (MyBackendType == B_STARTUP
		|| cluster_semantic_normal_start_state() != CLUSTER_NORMAL_START_EXISTING_OTHER)
		return true;
	/* A fresh cohort has no semantic publication to recover yet. Permit the
	 * initial SPACE identity, but never reopen this window after any publish. */
	return cluster_semantic_activation_phase1_pristine()
		   || cluster_semantic_activation_recovered_open_current();
}

bool
cluster_space_cold_install_v1(const ClusterSpaceIdentityKey *key,
							  const ClusterSpaceRecoveryInput *inputs,
							  const ClusterSpaceColdSourceV1 *sources, uint32 count, uint32 through,
							  uint8 shrink_forks)
{
	return cluster_space_recovery_cold_relation_install_v1(key, inputs, sources, count, through,
														   shrink_forks);
}

static void
space_identity_invalidate(Datum arg, Oid relid)
{
	Assert(space_identity_cache != NULL);
	if (space_identity_invalidations == UINT64_MAX)
		elog(ERROR, "SPACE identity invalidation counter exhausted");
	space_identity_invalidations++;
	if (OidIsValid(relid))
		hash_search(space_identity_cache, &relid, HASH_REMOVE, NULL);
	else {
		HASH_SEQ_STATUS scan;
		SpaceIdentityCacheEntry *entry;

		hash_seq_init(&scan, space_identity_cache);
		while ((entry = hash_seq_search(&scan)) != NULL)
			hash_search(space_identity_cache, &entry->relid, HASH_REMOVE, NULL);
	}
}

static void
space_identity_cache_init(void)
{
	HASHCTL ctl;

	if (CacheMemoryContext == NULL)
		CreateCacheMemoryContext();
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(Oid);
	ctl.entrysize = sizeof(SpaceIdentityCacheEntry);
	ctl.hcxt = CacheMemoryContext;
	space_identity_cache
		= hash_create("SPACE relation identities", 64, &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	CacheRegisterRelcacheCallback(space_identity_invalidate, (Datum)0);
}

static bool
space_identity_key_matches(const ClusterSpaceIdentityKey *a, const ClusterSpaceIdentityKey *b)
{
	return a->system_identifier == b->system_identifier
		   && a->database_incarnation == b->database_incarnation
		   && memcmp(a->storage_uuid, b->storage_uuid, sizeof(a->storage_uuid)) == 0
		   && RelFileLocatorEquals(a->locator, b->locator);
}

static bool
space_namespace_source_matches(const ClusterWalSourceRef *a, const ClusterWalSourceRef *b)
{
	return cluster_control_root_identity_equal(&a->claim.identity, &b->claim.identity)
		   && a->claim.database_incarnation == b->claim.database_incarnation
		   && a->claim.max_config_generation == b->claim.max_config_generation
		   && memcmp(a->claim.claim_sha256, b->claim.claim_sha256, sizeof(a->claim.claim_sha256)) == 0
		   && a->timeline == b->timeline;
}

static bool
space_namespace_capture(RelFileLocator locator, bool redo, ClusterSpaceIdentityKey *out,
	uint16 *thread, ClusterWalSourceRef *source)
{
	ClusterWalSourceRef ref;

	if (!cluster_enabled || !cluster_shared_config || cluster_node_id < 0 || cluster_node_id >= 16
		|| cluster_smgr_which_for(locator, InvalidBackendId) != 1)
		return false;
	if (!(redo ? cluster_wal_thread_restart_v2_ref(&ref) : cluster_wal_thread_current_v2_ref(&ref)))
		return false;
	memset(out, 0, sizeof(*out));
	out->system_identifier = ref.claim.identity.system_identifier;
	out->database_incarnation = ref.claim.database_incarnation;
	memcpy(out->storage_uuid, ref.claim.identity.storage_uuid, 16);
	out->locator = locator;
	if (thread != NULL)
		*thread = ref.claim.identity.origin_thread_id;
	if (source != NULL)
		*source = ref;
	return true;
}

static bool
space_namespace(RelFileLocator locator, bool redo, ClusterSpaceIdentityKey *out, uint16 *thread)
{
	return space_namespace_capture(locator, redo, out, thread, NULL);
}

/* Native merged recovery may remap the stored LSN into the recovering
 * thread's durable coordinate. Preserve that existing LSN handling, but
 * never replace the typed SPACE mutation token with a record's numeric SCN.
 * Full cross-origin contribution retirement is a separate mandatory gate. */
static void
space_set_lsn(Page page, XLogRecPtr lsn, uint64 token)
{
	PageSetLSN(page, lsn);
	((PageHeader)page)->pd_block_scn = token;
}

static void
space_capture_native(Buffer buffer, const ClusterSpaceIdentityKey *key, XLogRecPtr lsn)
{
	ClusterPageWalCaptureResultV1 capture;
	/* Recovery has its original retained-source owner. Never attribute it
	 * to the recovering executor's last local insertion. */
	if (RecoveryInProgress())
		return;
	capture = cluster_page_wal_capture_space_v1(buffer, key, lsn);
	if (capture == CLUSTER_PAGE_WAL_UNATTRIBUTED) {
		if (!cluster_page_wal_forget_v1(buffer))
			elog(PANIC, "SPACE WAL lost its attribution owner");
	} else if (capture != CLUSTER_PAGE_WAL_CAPTURED)
		elog(PANIC, "SPACE WAL lost its native mutation invariant");
}

static Buffer
space_read_identity_buffer(RelFileLocator locator, bool redo, ClusterSpaceIdentityKey *expected)
{
	SMgrRelation rel;

	if (RecoveryInProgress() != redo || !space_namespace(locator, redo, expected, NULL))
		return InvalidBuffer;
	rel = smgropen(locator, InvalidBackendId);
	if (!smgrexists(rel, SPACE_FORKNUM) || smgrnblocks(rel, SPACE_FORKNUM) != 2)
		return InvalidBuffer;
	return ReadBufferWithoutRelcache(locator, SPACE_FORKNUM, 0, RBM_NORMAL, NULL, true);
}

static bool
space_read_locked_identity(Buffer buffer, const ClusterSpaceIdentityKey *expected,
						   ClusterSpaceIdentity *out)
{
	ClusterSpaceIdentity identity;
	bool valid;
	uint64 token;

	valid = BufferGetBlockNumber(buffer) == 0
			&& cluster_space_identity_page_decode(BufferGetPage(buffer), BLCKSZ, SPACE_FORKNUM, 0,
												  expected, &identity, &token)
			&& identity.state == CLUSTER_SPACE_IDENTITY_LIVE;
	UnlockReleaseBuffer(buffer);
	if (valid)
		*out = identity;
	return valid;
}

static bool
space_read_identity(RelFileLocator locator, bool redo, ClusterSpaceIdentity *out)
{
	ClusterSpaceIdentityKey expected;
	Buffer buffer;

	if (out == NULL)
		return false;
	buffer = space_read_identity_buffer(locator, redo, &expected);
	if (!BufferIsValid(buffer))
		return false;
	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	return space_read_locked_identity(buffer, &expected, out);
}

bool
cluster_space_relation_read_identity(RelFileLocator locator, ClusterSpaceIdentity *out)
{
	return space_read_identity(locator, false, out);
}

static bool
space_created_abort_identity_matches(RelFileLocator locator,
									 const ClusterSpaceCreateObservationV1 *created)
{
	ClusterSpaceIdentity current;
	uint8 birth_bytes[CLUSTER_SPACE_IDENTITY_BYTES];
	uint8 current_bytes[CLUSTER_SPACE_IDENTITY_BYTES];

	/* Canonical codecs avoid padding comparisons. This is an identity check,
	 * not an interpretation of the namespace sample as WAL/death evidence. */
	if (created == NULL || created->create_serial == 0
		|| XLogRecPtrIsInvalid(created->end_rec_ptr)
		|| created->identity.state != CLUSTER_SPACE_IDENTITY_LIVE
		|| !RelFileLocatorEquals(locator, created->identity.key.locator)
		|| !cluster_space_identity_encode(&created->identity, birth_bytes, sizeof(birth_bytes))
		|| !space_read_identity(locator, false, &current)
		|| !cluster_space_identity_encode(&current, current_bytes, sizeof(current_bytes)))
		return false;
	return memcmp(birth_bytes, current_bytes, sizeof(birth_bytes)) == 0;
}

bool
cluster_space_relation_flush_created_abort_v1(RelFileLocator locator,
											const ClusterSpaceCreateObservationV1 *created)
{
	SMgrRelation rel;

	/* The native pending-delete still owns this not-published relation.
	 * Its birth identity must match before any data output; no ended CREATE
	 * scope, SQL lifecycle lock, COMMIT or tombstone is borrowed here. */
	if (!space_created_abort_identity_matches(locator, created))
		return false;
	rel = smgropen(locator, InvalidBackendId);
	if (!cluster_bufmgr_flush_created_abort_v1(rel))
		return false;
	return space_created_abort_identity_matches(locator, created);
}

bool
cluster_space_relation_read_maintenance_identity(RelFileLocator locator, ClusterSpaceIdentity *out)
{
	ClusterSpaceIdentityKey expected;
	Buffer buffer;

	if (out == NULL)
		return false;
	buffer = space_read_identity_buffer(locator, false, &expected);
	if (!BufferIsValid(buffer))
		return false;
	/* The legacy shared-read requester is backend-indexed. Maintenance
	 * already uses this current owner for its target page; use the same
	 * auxiliary-capable path for the preceding identity read. */
	if (!ClusterLockBufferExclusiveRetryAware(buffer)) {
		ReleaseBuffer(buffer);
		return false;
	}
	return space_read_locked_identity(buffer, &expected, out);
}

bool
cluster_space_relation_read_redo_identity(RelFileLocator locator, ClusterSpaceIdentity *out)
{
	return space_read_identity(locator, true, out);
}

bool
cluster_space_relation_get_identity(Relation relation, ClusterSpaceIdentity *out)
{
	if (relation == NULL || out == NULL || relation->rd_rel == NULL
		|| !OidIsValid(RelationGetRelid(relation)))
		return false;

	for (;;) {
		ClusterSpaceIdentityKey expected, current;
		ClusterSpaceIdentity identity;
		SpaceIdentityCacheEntry *entry;
		Oid relid = RelationGetRelid(relation);
		uint64 invalidations;
		bool valid;

		CHECK_FOR_INTERRUPTS();
		if (!relation->rd_isvalid) {
			if (space_identity_cache != NULL)
				space_identity_invalidate((Datum)0, relid);
			return false;
		}
		if (RecoveryInProgress() || !RelationIsPermanent(relation) || !RelationNeedsWAL(relation)
			|| !space_namespace(relation->rd_locator, false, &expected, NULL))
			return false;
		if (space_identity_cache == NULL)
			space_identity_cache_init();
		entry = hash_search(space_identity_cache, &relid, HASH_FIND, NULL);
		if (entry != NULL && space_identity_key_matches(&entry->identity.key, &expected)) {
			*out = entry->identity;
			return true;
		}
		/* Never retain an entry or SMgr pointer across native buffer access:
		 * it may process invalidations and remove the very entry just found. */
		hash_search(space_identity_cache, &relid, HASH_REMOVE, NULL);
		invalidations = space_identity_invalidations;
		valid = cluster_space_relation_read_identity(expected.locator, &identity);
		if (invalidations != space_identity_invalidations)
			continue;
		if (!valid || !relation->rd_isvalid || RelationGetRelid(relation) != relid
			|| !space_namespace(relation->rd_locator, false, &current, NULL))
			return false;
		if (!space_identity_key_matches(&expected, &current))
			continue;
		entry = hash_search(space_identity_cache, &relid, HASH_ENTER, NULL);
		entry->identity = identity;
		*out = identity;
		return true;
	}
}

bool
cluster_space_relation_identity_capture_v1(Relation relation, ClusterSpaceIdentityObservationV1 *out)
{
	ClusterSpaceIdentityObservationV1 candidate;
	RelFileLocator locator;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (relation == NULL || relation->rd_rel == NULL)
		return false;
	memset(&candidate, 0, sizeof(candidate));
	candidate.relid = RelationGetRelid(relation);
	locator = relation->rd_locator;
	if (!cluster_wal_thread_current_v2_ref(&candidate.namespace_source)
		|| !cluster_space_relation_get_identity(relation, &candidate.identity))
		return false;
	candidate.invalidations = space_identity_invalidations;
	if (!RelFileLocatorEquals(locator, candidate.identity.key.locator)
		|| !cluster_space_relation_identity_current_v1(relation, &candidate))
		return false;
	*out = candidate;
	return true;
}

bool
cluster_space_relation_identity_cached_capture_v1(Relation relation,
												const ClusterSpaceIdentity *identity,
												ClusterSpaceIdentityObservationV1 *out)
{
	ClusterSpaceIdentityObservationV1 candidate;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (relation == NULL || relation->rd_rel == NULL || identity == NULL)
		return false;
	memset(&candidate, 0, sizeof(candidate));
	candidate.identity = *identity;
	candidate.relid = RelationGetRelid(relation);
	candidate.invalidations = space_identity_invalidations;
	if (!cluster_wal_thread_current_v2_ref(&candidate.namespace_source)
		|| !cluster_space_relation_identity_current_v1(relation, &candidate))
		return false;
	*out = candidate;
	return true;
}

bool
cluster_space_relation_identity_current_v1(Relation relation,
										 const ClusterSpaceIdentityObservationV1 *expected)
{
	SpaceIdentityCacheEntry *entry;
	ClusterWalSourceRef current;

	if (relation == NULL || relation->rd_rel == NULL || !relation->rd_isvalid
		|| expected == NULL || !OidIsValid(expected->relid)
		|| RelationGetRelid(relation) != expected->relid
		|| !RelFileLocatorEquals(relation->rd_locator, expected->identity.key.locator)
		|| expected->identity.state != CLUSTER_SPACE_IDENTITY_LIVE
		|| expected->invalidations == UINT64_MAX
		|| expected->invalidations != space_identity_invalidations || space_identity_cache == NULL)
		return false;
	if (!cluster_wal_thread_current_v2_ref(&current)
		|| !space_namespace_source_matches(&current, &expected->namespace_source)
		|| current.claim.identity.system_identifier != expected->identity.key.system_identifier
		|| current.claim.database_incarnation != expected->identity.key.database_incarnation
		|| memcmp(current.claim.identity.storage_uuid, expected->identity.key.storage_uuid, 16) != 0)
		return false;
	entry = hash_search(space_identity_cache, &expected->relid, HASH_FIND, NULL);
	return entry != NULL && space_identity_key_matches(&entry->identity.key, &expected->identity.key)
		   && memcmp(entry->identity.incarnation, expected->identity.incarnation, 16) == 0
		   && entry->identity.sequence == expected->identity.sequence
		   && entry->identity.operation == expected->identity.operation
		   && entry->identity.state == expected->identity.state;
}

static bool
space_copy_prepare(const ClusterSpaceIdentity *identity, ForkNumber forknum, BlockNumber block,
				   const void *source, Page before, uint8 before_kind, Page result,
				   RfPageProducerBatchV1 *batch)
{
	ClusterSpaceIdentityKey expected;
	ClusterSpaceIdentity checked;
	uint8 encoded[CLUSTER_SPACE_IDENTITY_BYTES];
	RfPageProducerComponentV1 component;

	if (identity == NULL || source == NULL || block == InvalidBlockNumber || RecoveryInProgress()
		|| (forknum != MAIN_FORKNUM && forknum != VISIBILITYMAP_FORKNUM && forknum != FSM_FORKNUM)
		|| !space_namespace(identity->key.locator, false, &expected, NULL)
		|| !cluster_space_identity_encode(identity, encoded, sizeof(encoded))
		|| !cluster_space_identity_decode(encoded, sizeof(encoded), &expected, &checked)
		|| checked.state != CLUSTER_SPACE_IDENTITY_LIVE)
		return false;
	/* An unformatted ordinary source is not PRESENT. Its typed structural
	 * replay must be supplied before that copy shape can be admitted. */
	if ((((PageHeader)source)->pd_flags & (PD_SPACE_METADATA | PD_UNDO_SEG_HEADER)) != 0
		|| (forknum != FSM_FORKNUM && PageIsNew((Page)source)))
		return false;
	memset(&component, 0, sizeof(component));
	memset(result, 0, BLCKSZ);
	if (before_kind == RF_PAGE_STATE_UNFORMATTED) {
		/* A zero header with surviving bytes is not the new-fork base. The
		 * native copy owner holds its exclusive content lock across this
		 * exact before observation and publication. */
		if (before == NULL || memcmp(before, result, BLCKSZ) != 0)
			return false;
	} else if (before_kind != RF_PAGE_STATE_ABSENT || before != NULL)
		return false;
	if (forknum == FSM_FORKNUM) {
		component.page_class = RF_PAGE_CLASS_REBUILDABLE_FSM;
		component.before_kind = RF_PAGE_STATE_REBUILDABLE;
	} else {
		component.page_class = RF_PAGE_CLASS_ORDINARY;
		component.before_kind = before_kind;
		component.page = result;
		memcpy(component.segment_incarnation, checked.incarnation, 16);
	}
	/* Capture before copying source bytes. The original owner proves the
	 * initially empty fork and retains the object lifecycle lock. */
	if (!rf_page_producer_prepare_v1(&component, 1, batch))
		return false;
	memcpy(result, source, BLCKSZ);
	if (forknum != FSM_FORKNUM)
		((PageHeader)result)->pd_block_scn = 0;
	return rf_page_producer_stamp_v1(batch);
}

ClusterSpaceHintResult
cluster_space_hint_begin(Buffer buffer, RfPageProducerBatchV1 *batch)
{
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;
	ClusterSpaceIdentityKey expected;
	ClusterSpaceIdentity identity;
	SpaceIdentityCacheEntry *entry;
	HASH_SEQ_STATUS scan;
	const uint8 block_id = 0;
	bool found = false;

	if (!BufferIsValid(buffer) || batch == NULL)
		return CLUSTER_SPACE_HINT_SKIPPED;
	if (!cluster_shared_config || BufferIsLocal(buffer) || !BufferIsPermanent(buffer))
		return CLUSTER_SPACE_HINT_NATIVE;
	BufferGetTag(buffer, &locator, &forknum, &block);
	if (cluster_smgr_which_for(locator, InvalidBackendId) != 1 || forknum == FSM_FORKNUM)
		return CLUSTER_SPACE_HINT_NATIVE;
	if ((forknum != MAIN_FORKNUM && forknum != VISIBILITYMAP_FORKNUM) || RecoveryInProgress()
		|| CritSectionCount != 0
		|| !LWLockHeldByMeInMode(BufferDescriptorGetContentLock(GetBufferDescriptor(buffer - 1)),
								 LW_EXCLUSIVE)
		|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(GetBufferDescriptor(buffer - 1))
		|| space_identity_cache == NULL || !space_namespace(locator, false, &expected, NULL))
		return CLUSTER_SPACE_HINT_SKIPPED;

	/* The relation owner filled this cache before taking content locks and
	 * retains the lifecycle lock. A miss is never repaired while locked. */
	hash_seq_init(&scan, space_identity_cache);
	while ((entry = hash_seq_search(&scan)) != NULL) {
		if (space_identity_key_matches(&entry->identity.key, &expected)) {
			identity = entry->identity;
			found = true;
			hash_seq_term(&scan);
			break;
		}
	}
	if (!found || !cluster_space_prepare_buffer_versions(&identity, &buffer, &block_id, 1, batch))
		return CLUSTER_SPACE_HINT_SKIPPED;
	START_CRIT_SECTION();
	if (!rf_page_producer_stamp_v1(batch))
		elog(PANIC, "shared hint page version changed before mutation");
	return CLUSTER_SPACE_HINT_VERSIONED;
}

void
cluster_space_hint_finish(Buffer buffer, bool standard, const RfPageProducerBatchV1 *batch)
{
	XLogRecPtr lsn;

	if (CritSectionCount == 0 || batch == NULL || !batch->stamped || batch->entry_count != 1
		|| batch->entries[0].block_id != 0 || batch->ordinary_pages[0] != BufferGetPage(buffer))
		elog(PANIC, "shared hint has no exact prepared page version");
	MarkBufferDirty(buffer);
	XLogBeginInsert();
	XLogRegisterBuffer(0, buffer, REGBUF_FORCE_IMAGE | (standard ? REGBUF_STANDARD : 0));
	if (!rf_page_producer_register_wal_v1(batch))
		elog(PANIC, "shared hint cannot register page version");
	lsn = XLogInsert(RM_XLOG_ID, XLOG_FPI_FOR_HINT);
	PageSetLSN(BufferGetPage(buffer), lsn);
	END_CRIT_SECTION();
}

bool
cluster_space_buffer_version_component(const ClusterSpaceIdentity *identity, Buffer buffer,
									   uint8 block_id, uint16 ordinal,
									   RfPageProducerComponentV1 *component)
{
	ClusterSpaceIdentityKey expected;
	ClusterSpaceIdentity checked;
	uint8 encoded[CLUSTER_SPACE_IDENTITY_BYTES];
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;
	Page page;
	RfPageProducerComponentV1 captured;

	if (!space_online_recovered_open()
		|| identity == NULL || component == NULL || RecoveryInProgress()
		|| !space_namespace(identity->key.locator, false, &expected, NULL)
		|| !cluster_space_identity_encode(identity, encoded, sizeof(encoded))
		|| !cluster_space_identity_decode(encoded, sizeof(encoded), &expected, &checked)
		|| checked.state != CLUSTER_SPACE_IDENTITY_LIVE || !BufferIsValid(buffer)
		|| BufferIsLocal(buffer) || !BufferIsPermanent(buffer))
		return false;
	BufferGetTag(buffer, &locator, &forknum, &block);
	page = BufferGetPage(buffer);
	if (!RelFileLocatorEquals(locator, checked.key.locator) || block == InvalidBlockNumber
		|| (forknum != MAIN_FORKNUM && forknum != VISIBILITYMAP_FORKNUM)
		|| (((PageHeader)page)->pd_flags & (PD_SPACE_METADATA | PD_UNDO_SEG_HEADER)) != 0)
		return false;
	memset(&captured, 0, sizeof(captured));
	captured.block_id = block_id;
	captured.component_ordinal = ordinal;
	captured.page_class = RF_PAGE_CLASS_ORDINARY;
	captured.before_kind = RF_PAGE_STATE_PRESENT;
	captured.page = page;
	memcpy(captured.segment_incarnation, checked.incarnation, 16);
	*component = captured;
	return true;
}

bool
cluster_space_prepare_buffer_versions(const ClusterSpaceIdentity *identity, const Buffer *buffers,
									  const uint8 *block_ids, uint8 count,
									  RfPageProducerBatchV1 *batch)
{
	RfPageProducerComponentV1 components[RF_PAGE_PRODUCER_MAX_COMPONENTS];
	int i;

	if (buffers == NULL || block_ids == NULL || batch == NULL || count == 0
		|| count > RF_PAGE_PRODUCER_MAX_COMPONENTS)
		return false;
	for (i = 0; i < count; i++)
		if (!cluster_space_buffer_version_component(identity, buffers[i], block_ids[i], i,
													&components[i]))
			return false;
	return rf_page_producer_prepare_v1(components, count, batch);
}

static XLogRecPtr
space_copy_insert(const ClusterSpaceIdentity *identity, ForkNumber forknum, BlockNumber block,
				  Page result, const RfPageProducerBatchV1 *batch)
{
	RelFileLocator locator = identity->key.locator;
	XLogRecPtr recptr;

	XLogRegisterBlock(0, &locator, forknum, block, result, REGBUF_FORCE_IMAGE);
	if (!rf_page_producer_register_wal_v1(batch))
		elog(ERROR, "new SPACE page version changed before WAL registration");
	recptr = XLogInsert(RM_XLOG_ID, XLOG_FPI);
	if (!PageIsNew(result)) {
		if (forknum == FSM_FORKNUM)
			PageSetLSN(result, recptr);
		else
			space_set_lsn(result, recptr, batch->result_token);
	}
	return recptr;
}

static bool
space_copy_page_wal(const ClusterSpaceIdentity *identity, ForkNumber forknum, BlockNumber block,
					void *page, const void *zero_before, XLogRecPtr *lsn)
{
	RfPageProducerBatchV1 batch;
	PGAlignedBlock result;
	XLogRecPtr recptr;

	if (!space_online_recovered_open()
		|| lsn == NULL
		|| !space_copy_prepare(identity, forknum, block, page, (Page)zero_before,
							   zero_before == NULL ? RF_PAGE_STATE_ABSENT
												   : RF_PAGE_STATE_UNFORMATTED,
							   result.data, &batch))
		return false;
	XLogBeginInsert();
	recptr = space_copy_insert(identity, forknum, block, result.data, &batch);
	memcpy(page, result.data, BLCKSZ);
	*lsn = recptr;
	return true;
}

bool
cluster_space_copy_page_wal(const ClusterSpaceIdentity *identity, ForkNumber forknum,
							BlockNumber block, void *page, XLogRecPtr *lsn)
{
	return space_copy_page_wal(identity, forknum, block, page, NULL, lsn);
}

bool
cluster_space_btree_build_page_wal(const ClusterSpaceIdentity *identity, BlockNumber block,
								   void *page, const void *zero_before, XLogRecPtr *lsn)
{
	return space_copy_page_wal(identity, MAIN_FORKNUM, block, page, zero_before, lsn);
}

bool
cluster_space_copy_buffer_wal(const ClusterSpaceIdentity *identity, const void *source,
							  Buffer destination)
{
	RfPageProducerBatchV1 batch;
	PGAlignedBlock result;
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;
	Page target;
	XLogRecPtr lsn;

	if (!space_online_recovered_open()
		|| identity == NULL || !BufferIsValid(destination) || BufferIsLocal(destination)
		|| !BufferIsPermanent(destination))
		return false;
	BufferGetTag(destination, &locator, &forknum, &block);
	target = BufferGetPage(destination);
	if (!RelFileLocatorEquals(locator, identity->key.locator) || source == target
		|| !space_copy_prepare(identity, forknum, block, source, target, RF_PAGE_STATE_UNFORMATTED,
							   result.data, &batch))
		return false;
	XLogBeginInsert();
	START_CRIT_SECTION();
	/* A checkpoint whose redo follows this FPI must already select the
	 * destination. Its content lock prevents writeout until publication;
	 * marking it only after WAL insertion could leave a zero DATA page
	 * behind that checkpoint's redo boundary. */
	MarkBufferDirty(destination);
	lsn = space_copy_insert(identity, forknum, block, result.data, &batch);
	memcpy(target, result.data, BLCKSZ);
	if (batch.entries[0].page_class == RF_PAGE_CLASS_ORDINARY) {
		ClusterPageWalCaptureResultV1 capture;

		/* RegisterBlock described private bytes. This resident destination
		 * still owes the init/copy record, including when no DML follows. */
		capture = cluster_page_wal_capture_published_v1(destination, &batch.entries[0],
														batch.result_token, lsn);
		if (capture == CLUSTER_PAGE_WAL_INVARIANT_BROKEN
			|| (capture == CLUSTER_PAGE_WAL_UNATTRIBUTED
				&& !cluster_page_wal_forget_v1(destination)))
			elog(PANIC, "new SPACE resident page lost its native WAL owner");
	}
	END_CRIT_SECTION();
	return true;
}

bool
cluster_space_init_heap_buffer_wal(const ClusterSpaceIdentity *identity, Buffer destination)
{
	PGAlignedBlock initialized;
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;

	if (!BufferIsValid(destination) || BufferIsLocal(destination))
		return false;
	BufferGetTag(destination, &locator, &forknum, &block);
	if (forknum != MAIN_FORKNUM)
		return false;
	/* Only private bytes change here. The existing buffered publisher captures
	 * the actual all-zero predecessor before the first target mutation. */
	PageInitHeapPage(initialized.data, BLCKSZ, 0);
	return cluster_space_copy_buffer_wal(identity, initialized.data, destination);
}

bool
cluster_space_init_vm_buffer_wal(const ClusterSpaceIdentity *identity, Buffer destination)
{
	PGAlignedBlock initialized;
	RelFileLocator locator;
	ForkNumber forknum;
	BlockNumber block;

	if (!BufferIsValid(destination) || BufferIsLocal(destination))
		return false;
	BufferGetTag(destination, &locator, &forknum, &block);
	if (forknum != VISIBILITYMAP_FORKNUM)
		return false;
	/* VM has no heap tuples or ITL area. The buffered publisher proves the
	 * actual zero predecessor and stamps this private native-layout image. */
	PageInit(initialized.data, BLCKSZ, 0);
	return cluster_space_copy_buffer_wal(identity, initialized.data, destination);
}

static bool
space_relation_create(RelFileLocator locator, uint64 create_serial,
	ClusterSpaceCreateObservationV1 *observed)
{
	ClusterSpaceStructureChange change = { 0 };
	ClusterSpaceCreateObservationV1 birth = { 0 };
	ClusterSpaceWalChange *identity = &change.identity;
	PGAlignedBlock result[2];
	uint8 bytes[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	uint8 apply_mask;
	SMgrRelation rel;
	Buffer buffers[2] = { InvalidBuffer, InvalidBuffer };
	XLogRecPtr lsn;
	bool success = false;

	if (!space_online_recovered_open())
		return false;
	if (!cluster_shared_config || cluster_smgr_which_for(locator, InvalidBackendId) != 1)
		return observed == NULL;
	if (RecoveryInProgress()
		|| !space_namespace_capture(locator, false, &identity->result.key, NULL,
			observed != NULL ? &birth.namespace_source : NULL))
		return false;
	identity->action = CLUSTER_SPACE_WAL_CREATE;
	identity->nblocks = InvalidBlockNumber;
	identity->result_token = rf_page_mutation_token_next();
	identity->result.sequence = 1;
	identity->result.operation = identity->result_token;
	identity->result.state = CLUSTER_SPACE_IDENTITY_LIVE;
	if (!pg_strong_random(identity->result.incarnation, sizeof(identity->result.incarnation)))
		return false;
	change.reservation.action = CLUSTER_SPACE_RESERVATION_INIT;
	change.reservation.result.identity = identity->result;
	change.reservation.result_token = identity->result_token;
	if (!cluster_space_structure_wal_encode(&change, bytes, sizeof(bytes)))
		return false;
	/* All namespace/randomness checks precede storage mutation. An existing
	 * fork is never proof that this create owns its identity. */
	rel = smgropen(locator, InvalidBackendId);
	if (smgrexists(rel, SPACE_FORKNUM))
		return false;
	if (create_serial != 0 && !cluster_ko_create_write_begin_v3(locator, create_serial))
		return false;
	smgrcreate(rel, SPACE_FORKNUM, false);
	for (int i = 0; i < 2; i++) {
		buffers[i] = ReadBufferWithoutRelcache(locator, SPACE_FORKNUM, P_NEW, RBM_ZERO_AND_LOCK,
											   NULL, true);
		if (BufferGetBlockNumber(buffers[i]) != i)
			goto done;
		memcpy(result[i].data, BufferGetPage(buffers[i]), BLCKSZ);
	}
	if (cluster_space_structure_apply(&change, &identity->result.key, result[0].data,
									  result[1].data, BLCKSZ, &apply_mask)
			!= CLUSTER_SPACE_IDENTITY_APPLY
		|| apply_mask != 3)
		goto done;
	XLogBeginInsert();
	START_CRIT_SECTION();
	for (int i = 0; i < 2; i++) {
		memcpy(BufferGetPage(buffers[i]), result[i].data, BLCKSZ);
		MarkBufferDirty(buffers[i]);
	}
	XLogRegisterData((char *)bytes, sizeof(bytes));
	lsn = XLogInsert(RM_SMGR_ID, XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE);
	for (int i = 0; i < 2; i++) {
		space_set_lsn(BufferGetPage(buffers[i]), lsn, identity->result_token);
		space_capture_native(buffers[i], &identity->result.key, lsn);
	}
	END_CRIT_SECTION();
	if (observed != NULL) {
		birth.identity = identity->result;
		birth.create_serial = create_serial;
		birth.end_rec_ptr = lsn;
		/* The native pending-delete allocation already exists. Preserve the
		 * actual published birth before any buffer release can ERROR. This
		 * observation cannot retain or recreate the live constructor scope. */
		*observed = birth;
	}
	success = true;
done:
	for (int i = 1; i >= 0; i--)
		if (BufferIsValid(buffers[i]))
			UnlockReleaseBuffer(buffers[i]);
	return success;
}

bool
cluster_space_relation_create(RelFileLocator locator)
{
	uint64 serial = 0;
	bool owned = false;
	bool result;

	if (!cluster_enabled || !cluster_shared_config
		|| cluster_interconnect_tier != CLUSTER_IC_TIER_1 || RecoveryInProgress()
		|| cluster_smgr_which_for(locator, InvalidBackendId) != 1)
		return space_relation_create(locator, 0, NULL);
	/* The native MAIN constructor keeps its own reference. A standalone
	 * typed caller must register before token/WAL, fork creation or pinning. */
	if (!cluster_ko_create_current_v3(locator, &serial)) {
		if (!cluster_ko_create_begin_v3(locator, &serial))
			return false;
		owned = true;
	}
	PG_TRY();
	{
		result = space_relation_create(locator, serial, NULL);
	}
	PG_CATCH();
	{
		cluster_ko_create_abort_v3(serial);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (owned && !cluster_ko_create_end_v3(serial, result))
		return false;
	return result;
}

bool
cluster_space_relation_create_observed_v1(RelFileLocator locator, uint64 create_serial,
	ClusterSpaceCreateObservationV1 *out)
{
	uint64 current = 0;
	bool result;

	if (out == NULL || create_serial == 0 || !cluster_enabled || !cluster_shared_config
		|| cluster_interconnect_tier != CLUSTER_IC_TIER_1 || RecoveryInProgress()
		|| cluster_smgr_which_for(locator, InvalidBackendId) != 1
		|| !cluster_ko_create_current_v3(locator, &current) || current != create_serial)
		return false;
	PG_TRY();
	{
		result = space_relation_create(locator, create_serial, out);
	}
	PG_CATCH();
	{
		/* Keep the ordinary constructor's immediate permission expiry; the
		 * original ResourceOwner and pending-delete still own cleanup. */
		cluster_ko_create_abort_v3(create_serial);
		PG_RE_THROW();
	}
	PG_END_TRY();
	return result;
}

BlockNumber
cluster_space_reserve(const ClusterSpaceIdentity *identity, const struct HwLock *lock, uint32 want,
					  uint32 *granted)
{
	ClusterSpaceIdentityKey expected;
	ClusterSpaceIdentity checked;
	ClusterSpaceReservationChange change = { 0 };
	ClusterKoCurrentAdmissionV3 admission;
	ClusterResId resid;
	PGAlignedBlock result;
	uint8 expected_identity[CLUSTER_SPACE_IDENTITY_BYTES];
	uint8 before_identity[CLUSTER_SPACE_IDENTITY_BYTES];
	uint8 bytes[CLUSTER_SPACE_RESERVATION_WAL_BYTES];
	BlockNumber first = InvalidBlockNumber;
	Buffer buffer;
	XLogRecPtr lsn = InvalidXLogRecPtr;
	bool object_gated;
	bool extension_owner;

	if (granted == NULL)
		return InvalidBlockNumber;
	*granted = 0;
	if (!space_online_recovered_open()
		|| identity == NULL || lock == NULL || !lock->held || !lock->coordinated
		|| lock->req.lockmode != ExclusiveLock || want == 0 || RecoveryInProgress()
		|| !space_namespace(identity->key.locator, false, &expected, NULL)
		|| !cluster_space_identity_encode(identity, expected_identity, sizeof(expected_identity))
		|| !cluster_space_identity_decode(expected_identity, sizeof(expected_identity), &expected,
										  &checked)
		|| checked.state != CLUSTER_SPACE_IDENTITY_LIVE)
		return InvalidBlockNumber;
	cluster_hw_resid_encode(expected.locator, MAIN_FORKNUM, &resid);
	if (memcmp(&resid, &lock->req.resid, sizeof(resid)) != 0)
		return InvalidBlockNumber;
	object_gated = cluster_interconnect_tier == CLUSTER_IC_TIER_1;
	if (object_gated
		&& !cluster_ko_peer_current_begin_v3(expected.locator, SPACE_FORKNUM,
											 CLUSTER_SPACE_RESERVATION_BLOCK, &admission))
		return InvalidBlockNumber;
	extension_owner = object_gated && cluster_ko_extend_active_v3();
	if (extension_owner && !cluster_ko_extend_reserve_begin_v3(&checked))
		return InvalidBlockNumber;

	/* Existing HW(X) serializes reservations; existing GCS current/content-X
	 * protects the canonical bytes. No separate master counter or raw-DATA
	 * channel can grant space. A missing/unformatted target never seeds zero. */
	buffer = ReadBufferWithoutRelcache(expected.locator, SPACE_FORKNUM,
									   CLUSTER_SPACE_RESERVATION_BLOCK, RBM_NORMAL, NULL, true);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	if (BufferIsLocal(buffer) || BufferGetBlockNumber(buffer) != CLUSTER_SPACE_RESERVATION_BLOCK
		|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(GetBufferDescriptor(buffer - 1))
		|| !cluster_space_reservation_page_decode(BufferGetPage(buffer), BLCKSZ, SPACE_FORKNUM,
												  CLUSTER_SPACE_RESERVATION_BLOCK, &expected,
												  &change.before, &change.before_token)
		|| !cluster_space_identity_encode(&change.before.identity, before_identity,
										  sizeof(before_identity))
		|| memcmp(before_identity, expected_identity, sizeof(before_identity)) != 0)
		goto done;
	change.action = CLUSTER_SPACE_RESERVATION_ADVANCE;
	change.result = change.before;
	change.first_block = cluster_hw_alloc_segment(change.before.next_block, want, &change.granted,
												  &change.result.next_block);
	if (change.granted == 0)
		goto done;
	/* Revalidate the original sample under content-X before token/WAL.
	 * Never acquire or refresh object admission while holding this lock. */
	if (object_gated
		&& !cluster_ko_peer_current_valid_v3(&admission, expected.locator, SPACE_FORKNUM,
											 CLUSTER_SPACE_RESERVATION_BLOCK))
		goto done;
	change.result_token = rf_page_mutation_token_next();
	if (!cluster_space_reservation_wal_encode(&change, bytes, sizeof(bytes)))
		goto done;
	memcpy(result.data, BufferGetPage(buffer), BLCKSZ);
	if (cluster_space_reservation_apply(&change, &expected, result.data, BLCKSZ)
		!= CLUSTER_SPACE_IDENTITY_APPLY)
		goto done;
	XLogBeginInsert();
	START_CRIT_SECTION();
	memcpy(BufferGetPage(buffer), result.data, BLCKSZ);
	MarkBufferDirty(buffer);
	XLogRegisterData((char *)bytes, sizeof(bytes));
	lsn = XLogInsert(RM_SMGR_ID, XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE);
	if (extension_owner && !cluster_ko_extend_reserve_record_v3(&change, lsn))
		elog(PANIC, "shared extension lost its native reservation recovery owner");
	space_set_lsn(BufferGetPage(buffer), lsn, change.result_token);
	space_capture_native(buffer, &expected, lsn);
	END_CRIT_SECTION();
	XLogFlush(lsn);
	/* An object/membership/activation fence during the flush may deny the grant.
	 * Its durable reservation remains consumed; never roll it back or re-use
	 * its range. The original checkpoint owns eventual DATA durability. */
	if (cluster_bufmgr_pcm_x_content_holder_write_permitted(GetBufferDescriptor(buffer - 1))
		&& (!object_gated
			|| cluster_ko_peer_current_valid_v3(&admission, expected.locator, SPACE_FORKNUM,
											   CLUSTER_SPACE_RESERVATION_BLOCK))) {
		first = change.first_block;
		*granted = change.granted;
	}
done:
	UnlockReleaseBuffer(buffer);
	if (extension_owner && !XLogRecPtrIsInvalid(lsn) && cluster_injection_armed_count > 0) {
		if (cluster_injection_is_armed("cluster-ko-extension-reserved"))
			elog(LOG, "KO extension reservation injection: pid=%d locator=%u/%u/%u first=%u count=%u",
				 MyProcPid, expected.locator.spcOid, expected.locator.dbOid,
				 expected.locator.relNumber, change.first_block, change.granted);
		CLUSTER_INJECTION_POINT("cluster-ko-extension-reserved");
	}
	return first;
}

bool
cluster_space_reserve_exact(const ClusterSpaceIdentity *identity, BlockNumber first, uint32 count)
{
	ClusterResId resid;
	HwLock lock;
	BlockNumber reserved;
	uint32 granted = 0;

	if (identity == NULL || count == 0 || first == InvalidBlockNumber
		|| (uint64)first + count > InvalidBlockNumber)
		return false;
	cluster_hw_resid_encode(identity->key.locator, MAIN_FORKNUM, &resid);
	if (!cluster_hw_lock(&resid, &lock))
		return false;
	PG_TRY();
	{
		reserved = cluster_space_reserve(identity, &lock, count, &granted);
	}
	PG_FINALLY();
	{
		cluster_hw_unlock(&lock);
	}
	PG_END_TRY();
	return reserved == first && granted == count;
}

struct ClusterSpaceTruncateState {
	Buffer buffers[2];
	ClusterKoCompletionV2 *ko_completion;
	PGAlignedBlock result[2];
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	uint64 token;
	XLogRecPtr lsn;
	bool base_synced;
	bool truncate_published;
};

struct ClusterSpaceDropState {
	int count;
	bool published;
	bool write_authorized;
	bool committed_discard; /* Immutable purpose, not physical permission. */
	XLogRecPtr commit_lsn;  /* Set only by the original durable COMMIT caller. */
	XLogRecPtr commit_start;
	XLogRecord commit_record;
	ClusterWalSourceRef commit_source;
	bool commit_attributed;
	char *wal;
	uint32 wal_len;
	ClusterSpaceTruncateState *entries[FLEXIBLE_ARRAY_MEMBER];
};

StaticAssertDecl(XACT_SPACE_DROP_RECORD_BYTES == CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				 "native COMMIT and SPACE structural formats must agree");

static void
space_structure_unlock(ClusterSpaceTruncateState *state)
{
	for (int i = 1; i >= 0; i--)
		if (BufferIsValid(state->buffers[i])) {
			UnlockReleaseBuffer(state->buffers[i]);
			state->buffers[i] = InvalidBuffer;
		}
}

static void
space_truncate_release(ClusterSpaceTruncateState *state)
{
	space_structure_unlock(state);
	pfree(state);
}

static ClusterSpaceTruncateState *
space_structure_prepare(const ClusterSpaceIdentityKey *expected, ClusterSpaceWalAction action,
						BlockNumber nblocks)
{
	ClusterSpaceTruncateState *state;
	ClusterSpaceStructureChange change = { 0 };
	ClusterSpaceWalChange *identity = &change.identity;
	ClusterSpaceReservationChange *reservation = &change.reservation;
	SMgrRelation smgr;
	uint8 apply_mask;

	Assert(action == CLUSTER_SPACE_WAL_TRUNCATE || action == CLUSTER_SPACE_WAL_TOMBSTONE);
	if (!space_online_recovered_open())
		return NULL;
	smgr = smgropen(expected->locator, InvalidBackendId);
	if (!smgrexists(smgr, SPACE_FORKNUM) || smgrnblocks(smgr, SPACE_FORKNUM) != 2)
		return NULL;
	state = palloc0(sizeof(*state));
	for (int i = 0; i < 2; i++) {
		state->buffers[i] = ReadBufferWithoutRelcache(expected->locator, SPACE_FORKNUM, i,
													  RBM_NORMAL, NULL, true);
		LockBuffer(state->buffers[i], BUFFER_LOCK_EXCLUSIVE);
		if (BufferIsLocal(state->buffers[i]) || BufferGetBlockNumber(state->buffers[i]) != i
			|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(
				GetBufferDescriptor(state->buffers[i] - 1)))
			goto refused;
		memcpy(state->result[i].data, BufferGetPage(state->buffers[i]), BLCKSZ);
	}
	if (!cluster_space_identity_page_decode(state->result[0].data, BLCKSZ, SPACE_FORKNUM, 0,
											expected, &identity->expected, &identity->before_token)
		|| !cluster_space_reservation_page_decode(state->result[1].data, BLCKSZ, SPACE_FORKNUM, 1,
												  expected, &reservation->before,
												  &reservation->before_token)
		|| identity->expected.state != CLUSTER_SPACE_IDENTITY_LIVE
		|| identity->expected.sequence == UINT64_MAX
		|| (action == CLUSTER_SPACE_WAL_TRUNCATE && nblocks > reservation->before.next_block))
		goto refused;
	/* Take the original operation while the exact old identity is still
	 * locked. Its ResourceOwner retains the handle through transaction
	 * exit; preparing a replacement page does not prove durable completion. */
	if (!cluster_ko_shared_claim_structure(&identity->expected, action, &state->ko_completion))
		goto refused;
	identity->action = action;
	identity->nblocks = nblocks;
	identity->result = identity->expected;
	identity->result.sequence++;
	if (action == CLUSTER_SPACE_WAL_TRUNCATE) {
		if (!pg_strong_random(identity->result.incarnation, sizeof(identity->result.incarnation)))
			goto refused;
	} else
		identity->result.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	identity->result.operation = identity->result_token = rf_page_mutation_token_next();
	reservation->action = action == CLUSTER_SPACE_WAL_TRUNCATE
							  ? CLUSTER_SPACE_RESERVATION_RESET
							  : CLUSTER_SPACE_RESERVATION_TOMBSTONE;
	reservation->result.identity = identity->result;
	reservation->first_block = action == CLUSTER_SPACE_WAL_TRUNCATE ? nblocks : 0;
	reservation->result.next_block
		= action == CLUSTER_SPACE_WAL_TRUNCATE ? nblocks : reservation->before.next_block;
	reservation->result_token = identity->result_token;
	if (!cluster_space_structure_wal_encode(&change, state->wal, sizeof(state->wal))
		|| cluster_space_structure_apply(&change, expected, state->result[0].data,
										 state->result[1].data, BLCKSZ, &apply_mask)
			   != CLUSTER_SPACE_IDENTITY_APPLY
		|| apply_mask != 3)
		goto refused;
	state->token = identity->result_token;
	return state;
refused:
	space_truncate_release(state);
	return NULL;
}

ClusterSpaceTruncateState *
cluster_space_truncate_prepare(Relation rel, BlockNumber nblocks)
{
	ClusterSpaceIdentityKey expected;
	ClusterSpaceTruncateState *state;
	SMgrRelation smgr;

	if (rel == NULL || RecoveryInProgress() || !RelationIsPermanent(rel) || !RelationNeedsWAL(rel)
		|| nblocks == InvalidBlockNumber
		|| !space_namespace(rel->rd_locator, false, &expected, NULL))
		return NULL;
	smgr = smgropen(expected.locator, InvalidBackendId);
	if (!smgrexists(smgr, SPACE_FORKNUM) || smgrnblocks(smgr, SPACE_FORKNUM) != 2)
		return NULL;
	/* KO has drained peer buffers. No SPACE content lock is held while
	 * finishing writeback/fsync of the base inherited by the new UUID. */
	FlushRelationBuffers(rel);
	for (ForkNumber fork = MAIN_FORKNUM; fork <= SPACE_FORKNUM; fork++) {
		if (fork == INIT_FORKNUM)
			continue;
		smgr = smgropen(expected.locator, InvalidBackendId);
		if (smgrexists(smgr, fork))
			smgrimmedsync(smgr, fork);
	}
	/* End the origin's old MAIN/VM carriers, including surviving low
	 * blocks, before changing the incarnation. A clean cached-X still has
	 * its latest WAL binding and could otherwise create old PI on a later
	 * handoff. The original eviction keeps any logical PI responsibility;
	 * failure leaves the structural pages and files unchanged. */
	{
		ForkNumber forks[] = { MAIN_FORKNUM, VISIBILITYMAP_FORKNUM };
		BlockNumber first[] = { 0, 0 };
		smgr = smgropen(expected.locator, InvalidBackendId);
		DropRelationBuffers(smgr, forks, lengthof(forks), first);
	}
	state = space_structure_prepare(&expected, CLUSTER_SPACE_WAL_TRUNCATE, nblocks);
	if (state != NULL)
		state->base_synced = true;
	return state;
}

static XLogRecPtr
space_structure_log(ClusterSpaceTruncateState *state)
{
	Assert(state != NULL && CritSectionCount > 0);
	/* Mark before WAL insertion so a concurrent checkpoint cannot advance
	 * its redo past this record without selecting both still-locked pages. */
	for (int i = 0; i < 2; i++)
		MarkBufferDirty(state->buffers[i]);
	XLogBeginInsert();
	XLogRegisterData((char *)state->wal, sizeof(state->wal));
	state->lsn = XLogInsert(RM_SMGR_ID, XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE);
	return state->lsn;
}

static void
space_structure_publish(ClusterSpaceTruncateState *state, XLogRecPtr lsn)
{
	Assert(state != NULL && CritSectionCount > 0 && !XLogRecPtrIsInvalid(lsn));
	state->lsn = lsn;
	for (int i = 0; i < 2; i++) {
		memcpy(BufferGetPage(state->buffers[i]), state->result[i].data, BLCKSZ);
		space_set_lsn(BufferGetPage(state->buffers[i]), lsn, state->token);
		if (!RecoveryInProgress()) {
			ClusterSpaceStructureChange change;
			if (!cluster_space_structure_wal_decode(state->wal, sizeof(state->wal), &change))
				elog(PANIC, "SPACE publisher lost its original structural record");
			space_capture_native(state->buffers[i], &change.identity.result.key, lsn);
		}
	}
}

XLogRecPtr
cluster_space_truncate_log(ClusterSpaceTruncateState *state)
{
	return space_structure_log(state);
}

void
cluster_space_truncate_publish(ClusterSpaceTruncateState *state)
{
	space_structure_publish(state, state->lsn);
	/* The sole native caller has completed smgrtruncate2 and synced every
	 * shrunken fork inside its original critical section before publishing.
	 * Merely logging the record or publishing DROP cannot set this phase. */
	state->truncate_published = true;
}

/* The caller retains both content-X locks and relation lifecycle authority.
 * A successful sync alone is not an exact structural completion observation.
 * Check the raw storage copy, independently of ignore_checksum_failure, before
 * normalizing only the checksum that the native writer sets in its copy. */
static bool
space_structure_readback(SMgrRelation rel, Buffer buffer, BlockNumber block)
{
	PGIOAlignedBlock disk;
	const PageHeaderData *expected = (const PageHeaderData *)BufferGetPage(buffer);

	smgrread(rel, SPACE_FORKNUM, block, disk.data);
	if (PageIsNew(disk.data)
		|| (DataChecksumsEnabled()
			&& ((PageHeader)disk.data)->pd_checksum != pg_checksum_page(disk.data, block)))
		return false;
	((PageHeader)disk.data)->pd_checksum = expected->pd_checksum;
	return memcmp(disk.data, expected, BLCKSZ) == 0;
}

/* Keep the original record with its preallocated KO owner. Missing native
 * attribution cannot manufacture a structural completion or retire a PI. */
static bool
space_structure_observe(ClusterSpaceTruncateState *state)
{
	ClusterSpaceStructureChange change;
	ClusterPageWalBindingV1 before, after, certified;
	if (state->ko_completion == NULL || RecoveryInProgress())
		return false;
	if (!cluster_space_structure_wal_decode(state->wal, sizeof(state->wal), &change))
		elog(PANIC, "SPACE observation lost its original structural record");
	if (!cluster_page_wal_read_v1(state->buffers[0], &change.identity.result, &before)
		|| before.record_end != state->lsn || !cluster_page_wal_flush_source_v1(&before, &certified)
		|| !cluster_page_wal_read_v1(state->buffers[0], &change.identity.result, &after)
		|| memcmp(&before, &after, sizeof(before)) != 0)
		return false;
	if (!cluster_ko_shared_observe_space_v2(state->ko_completion, &certified, state->wal,
										 sizeof(state->wal)))
		return false;
	if (change.identity.action == CLUSTER_SPACE_WAL_TRUNCATE && state->base_synced
		&& state->truncate_published)
		(void)cluster_ko_shared_observe_truncate_v2(state->ko_completion);
	return true;
}

void
cluster_space_truncate_finish(ClusterSpaceTruncateState *state, Relation rel)
{
	Assert(state != NULL && CritSectionCount == 0);
	/* The caller still holds the relation lifecycle lock and both SPACE
	 * content locks. Persist the new incarnation before another writer can
	 * make its pages durable: an old on-disk identity cannot distinguish
	 * those pages from the retired incarnation after a crash. */
	PG_TRY();
	{
		SMgrRelation smgr;

		for (int i = 0; i < 2; i++)
			FlushOneBuffer(state->buffers[i]);
		smgr = smgropen(rel->rd_locator, InvalidBackendId);
		smgrimmedsync(smgr, SPACE_FORKNUM);
		for (int i = 0; i < 2; i++)
			if (!space_structure_readback(smgr, state->buffers[i], i))
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("truncated SPACE page does not match its durable write"),
						 errdetail("Relation %u/%u/%u, SPACE block %d.", rel->rd_locator.spcOid,
								   rel->rd_locator.dbOid, rel->rd_locator.relNumber, i),
						 errhint("Check the storage device before restarting the instance.")));
		space_structure_observe(state);
	}
	PG_CATCH();
	{
		/* The published shared pages cannot be rolled back. An ordinary
		 * transaction abort would release the locks and expose that cached
		 * incarnation to other writers without its durable SPACE anchor. */
		ereport(PANIC, (errcode(ERRCODE_IO_ERROR),
						errmsg("could not durably publish the truncated relation identity"),
						errdetail("Relation %u/%u/%u has an unconfirmed SPACE incarnation.",
								  rel->rd_locator.spcOid, rel->rd_locator.dbOid,
								  rel->rd_locator.relNumber),
						errhint("Restore storage availability and restart the instance to recover "
								"the truncation.")));
	}
	PG_END_TRY();
	space_truncate_release(state);
	if (space_identity_cache != NULL)
		space_identity_invalidate((Datum)0, RelationGetRelid(rel));
	CacheInvalidateRelcache(rel);
}

static int
space_locator_compare(const void *a, const void *b)
{
	const RelFileLocator *left = a, *right = b;

	if (left->spcOid != right->spcOid)
		return left->spcOid < right->spcOid ? -1 : 1;
	if (left->dbOid != right->dbOid)
		return left->dbOid < right->dbOid ? -1 : 1;
	if (left->relNumber != right->relNumber)
		return left->relNumber < right->relNumber ? -1 : 1;
	return 0;
}

/* Prepare the execution list separately from the immutable COMMIT. smgropen
 * returns the same handle for duplicate locators; native deletion closes
 * each supplied handle. Both cold consumers must supply it exactly once. */
RelFileLocator *
cluster_space_drop_distinct_targets(const RelFileLocator *locators, int nrels, int *count)
{
	RelFileLocator *targets = palloc((Size)nrels * sizeof(*targets));
	int distinct = 0;

	memcpy(targets, locators, (Size)nrels * sizeof(*targets));
	qsort(targets, nrels, sizeof(*targets), space_locator_compare);
	for (int i = 0; i < nrels; i++)
		if (distinct == 0 || !RelFileLocatorEquals(targets[i], targets[distinct - 1]))
			targets[distinct++] = targets[i];
	*count = distinct;
	return targets;
}

ClusterSpaceDropState *
cluster_space_drop_prepare(const RelFileLocator *locators, int count)
{
	ClusterSpaceDropState *state;
	RelFileLocator *sorted;

	if (!cluster_shared_config || RecoveryInProgress() || count <= 0 || locators == NULL
		|| (Size)count
			   > (MaxAllocSize - sizeof(*state)) / (sizeof(*sorted) + sizeof(*state->entries))
		|| (Size)count > (MaxAllocSize - sizeof(uint32)) / CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
		return NULL;
	state = palloc0(sizeof(*state) + (Size)count * sizeof(*state->entries));
	sorted = palloc((Size)count * sizeof(*sorted));
	memcpy(sorted, locators, (Size)count * sizeof(*sorted));
	qsort(sorted, count, sizeof(*sorted), space_locator_compare);
	for (int i = 0; i < count; i++) {
		ClusterSpaceIdentityKey expected;
		ClusterSpaceTruncateState *entry;
		bool committed_discard;

		if ((i != 0 && RelFileLocatorEquals(sorted[i], sorted[i - 1]))
			|| cluster_smgr_which_for(sorted[i], InvalidBackendId) != 1)
			continue;
		if (!space_namespace(sorted[i], false, &expected, NULL))
			goto refused;
		entry = space_structure_prepare(&expected, CLUSTER_SPACE_WAL_TOMBSTONE, InvalidBlockNumber);
		if (entry == NULL)
			goto refused;
		state->entries[state->count++] = entry;
		/* Retain the record and original KO owner, not page references across
		 * transaction cleanup. Physical publication requalifies the same pair. */
		space_structure_unlock(entry);
		if (!cluster_ko_shared_drop_prepare_mode_v4(entry->ko_completion, &committed_discard)
			|| (state->count != 1 && state->committed_discard != committed_discard))
			goto refused;
		state->committed_discard = committed_discard;
	}
	if (state->count != 0) {
		uint32 n = state->count;

		state->wal_len = sizeof(n) + n * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		state->wal = palloc(state->wal_len);
		memcpy(state->wal, &n, sizeof(n));
		for (int i = 0; i < state->count; i++)
			memcpy(state->wal + sizeof(n) + (Size)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				   state->entries[i]->wal, CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
	}
	pfree(sorted);
	return state;
refused:
	pfree(sorted);
	cluster_space_drop_finish(state);
	return NULL;
}

const char *
cluster_space_drop_wal(const ClusterSpaceDropState *state, uint32 *len)
{
	*len = state == NULL ? 0 : state->wal_len;
	return state == NULL ? NULL : state->wal;
}

bool
cluster_space_drop_is_deferred_v4(const ClusterSpaceDropState *state)
{
	return state != NULL && state->count > 0 && state->committed_discard;
}

/* Same native COMMIT as the existing typed tail. This saves a WAL fact only;
 * neither the old locked-page publisher nor a recovery writer is invoked. */
void
cluster_space_drop_defer_v4(ClusterSpaceDropState *state, XLogRecPtr commit_lsn)
{
	if (!cluster_space_drop_is_deferred_v4(state) || state->published || state->write_authorized
		|| !XLogRecPtrIsInvalid(state->commit_lsn) || CritSectionCount == 0 || MyProc == NULL
		|| !(MyProc->delayChkptFlags & DELAY_CHKPT_START)
		|| XLogRecPtrIsInvalid(commit_lsn) || XLogNeedsFlush(commit_lsn))
		elog(PANIC, "cannot retain SPACE deletion outside its original durable commit");
	for (int i = 0; i < state->count; i++)
		for (int j = 0; j < 2; j++)
			if (BufferIsValid(state->entries[i]->buffers[j]))
				elog(PANIC, "deferred SPACE deletion retained a buffer reference");
	state->commit_lsn = commit_lsn;
	/* Capture the successful insertion before later local cleanup can insert
	 * another record. Missing attribution retains recovery responsibility. */
	state->commit_attributed = XLogGetLastInsertRecord(commit_lsn, &state->commit_start,
		&state->commit_record)
		&& state->commit_start != InvalidXLogRecPtr && state->commit_start < commit_lsn
		&& state->commit_record.xl_rmid == RM_XACT_ID
		&& (state->commit_record.xl_info & XLOG_XACT_OPMASK) == XLOG_XACT_COMMIT
		&& (state->commit_record.xl_info & XLOG_XACT_HAS_INFO) != 0
		&& cluster_wal_thread_current_v2_ref(&state->commit_source);
}

/* Borrowed by the original committed-window collector. Compare the private
 * entry with the exact bytes that the original native COMMIT emitted. The
 * opaque completion must be the one claimed while preparing that record. */
bool
cluster_space_drop_committed_owner_v4(const ClusterSpaceDropState *state,
									 const ClusterKoCompletionV2 *completion)
{
	int matches = 0;
	uint32 count;

	if (!cluster_space_drop_is_deferred_v4(state) || completion == NULL
		|| state->published || state->write_authorized || CritSectionCount != 0
		|| XLogRecPtrIsInvalid(state->commit_lsn) || XLogNeedsFlush(state->commit_lsn)
		|| state->wal == NULL
		|| state->wal_len != sizeof(uint32) + (Size)state->count * CLUSTER_SPACE_STRUCTURE_WAL_BYTES)
		return false;
	memcpy(&count, state->wal, sizeof(count));
	if (count != state->count)
		return false;
	for (int i = 0; i < state->count; i++) {
		const ClusterSpaceTruncateState *entry = state->entries[i];

		if (entry->ko_completion != completion)
			continue;
		if (BufferIsValid(entry->buffers[0]) || BufferIsValid(entry->buffers[1])
			|| memcmp(entry->wal, state->wal + sizeof(uint32)
					  + (Size)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES, sizeof(entry->wal)) != 0)
			return false;
		matches++;
	}
	return matches == 1;
}

/* Optional caller-owned scratch only. It records the evaluating substage on
 * ERROR and the first causal refusal on a normal false return. */
static void
space_committed_stage(uint32 *diagnostic_stage, uint32 stage)
{
	if (diagnostic_stage != NULL)
		*diagnostic_stage = stage;
}

static bool
space_committed_current(const ClusterSpaceDropState *state,
	const ClusterKoCompletionV2 *completion, const ClusterKoDirectoryIoV3 *io,
	const ClusterSpaceIdentity *expected, uint32 *diagnostic_stage, uint32 current_stage)
{
	ClusterWalSourceRef current;

	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_COMMIT);
	if (!(state->commit_attributed && !RecoveryInProgress()
		&& !XLogNeedsFlush(state->commit_lsn)
		&& cluster_wal_thread_current_v2_ref(&current)
		&& memcmp(&current, &state->commit_source, sizeof(current)) == 0))
		return false;
	space_committed_stage(diagnostic_stage, current_stage);
	return cluster_ko_native_space_current_v4(completion, io, expected);
}

/* The original COMMIT-bound retained pair owns publication. Disk input only
 * excludes conflicting/corrupt files; discarded dirty SPACE need not have
 * reached DATA. A lower LIVE allocation frontier is compatible only with
 * the exact same identity and a distinct opaque token, never token ordering.
 * This private caller already holds the original current/fence/entered-I/O. */
static bool
space_committed_disk_input(const ClusterSpaceStructureChange *change, unsigned block, Page page)
{
	const uint8 *bytes = (const uint8 *)page;
	ClusterSpaceIdentityTransition transition;
	ClusterSpaceReservation reservation;
	uint8 actual[CLUSTER_SPACE_IDENTITY_BYTES], expected[CLUSTER_SPACE_IDENTITY_BYTES];
	uint64 token;
	unsigned i;

	for (i = 0; i < BLCKSZ && bytes[i] == 0; i++)
		;
	if (i == BLCKSZ)
		return true;
	if (PageIsNew(page) || (DataChecksumsEnabled()
		&& ((PageHeader)page)->pd_checksum != pg_checksum_page(page, block)))
		return false;
	if (block == 0) {
		transition = cluster_space_wal_apply(&change->identity,
			&change->identity.expected.key, page, BLCKSZ);
		return transition == CLUSTER_SPACE_IDENTITY_APPLY || transition == CLUSTER_SPACE_IDENTITY_ALREADY;
	}
	transition = cluster_space_reservation_apply(&change->reservation,
		&change->identity.expected.key, page, BLCKSZ);
	if (transition == CLUSTER_SPACE_IDENTITY_APPLY || transition == CLUSTER_SPACE_IDENTITY_ALREADY)
		return true;
	return cluster_space_reservation_page_decode(page, BLCKSZ, SPACE_FORKNUM, 1,
			&change->identity.expected.key, &reservation, &token)
		&& reservation.next_block < change->reservation.before.next_block
		&& token != change->reservation.before_token && token != change->reservation.result_token
		&& cluster_space_identity_encode(&reservation.identity, actual, sizeof(actual))
		&& cluster_space_identity_encode(&change->reservation.before.identity, expected, sizeof(expected))
		&& memcmp(actual, expected, sizeof(actual)) == 0;
}

/* No buffer/current reacquisition or old-page writeback. Publish the exact
 * prepared result of the original durable COMMIT under its entered owner.
 * Open-existing cannot create a missing file; sync/full readback are retained. */
bool
cluster_space_drop_complete_v4(const ClusterSpaceDropState *state,
	const ClusterKoCompletionV2 *completion, const ClusterKoDirectoryIoV3 *io,
	ClusterPageWalBindingV1 *terminal, void *wal, uint32 *diagnostic_stage)
{
	const ClusterSpaceTruncateState *entry = NULL;
	ClusterSpaceStructureChange change;
	ClusterPageWalBindingV1 value = {0};
	ClusterSharedFsHandle *volatile handle = NULL;
	PGIOAlignedBlock result[2], disk;
	volatile bool ready = false;

	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_ENTERED_IO);
	if (io == NULL)
		return false;
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_INPUT);
	if (terminal == NULL || wal == NULL)
		return false;
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_COMMIT);
	if (!cluster_space_drop_committed_owner_v4(state, completion))
		return false;
	/* FileClose may log and return after a failed close with this startup
	 * setting. This consumer cannot certify that outcome. Refuse before
	 * provider I/O; retain the original committed owner for recovery. */
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_PUBLICATION);
	if (data_sync_retry) {
		ereport(LOG,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("committed shared DROP completion requires data_sync_retry = off"),
				 errhint("Set data_sync_retry to off and restart the instance. "
						 "The committed physical operation remains pending.")));
		return false;
	}
	for (int i = 0; i < state->count; i++)
		if (state->entries[i]->ko_completion == completion)
			entry = state->entries[i];
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_COMMIT);
	if (entry == NULL || !cluster_space_structure_wal_decode(entry->wal, sizeof(entry->wal), &change)
		|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE)
		return false;
	if (!space_committed_current(state, completion, io, &change.identity.expected,
		diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
		return false;
	/* The prepare owner already applied this exact typed change. Canonical
	 * images are comparison witnesses only: reject damaged/mixed/unrelated
	 * retained bytes, and copy only the original pair into the I/O images. */
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_COMMIT);
	if (entry->token != change.identity.result_token)
		return false;
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_INPUT);
	if (!cluster_space_identity_page_encode(&change.identity.result,
			change.identity.result_token, disk.data, BLCKSZ)
		|| memcmp(disk.data, entry->result[0].data, BLCKSZ) != 0
		|| !cluster_space_reservation_page_encode(&change.reservation.result,
			change.reservation.result_token, disk.data, BLCKSZ)
		|| memcmp(disk.data, entry->result[1].data, BLCKSZ) != 0)
		return false;
	for (unsigned i = 0; i < 2; i++)
		memcpy(result[i].data, entry->result[i].data, BLCKSZ);
	value.source = state->commit_source;
	value.identity.system_identifier = change.identity.result.key.system_identifier;
	memcpy(value.identity.storage_uuid, change.identity.result.key.storage_uuid, 16);
	value.identity.locator = change.identity.result.key.locator;
	value.identity.forknum = SPACE_FORKNUM;
	memcpy(value.version.segment_incarnation, change.identity.result.incarnation, 16);
	value.version.mutation_token = change.identity.result_token;
	value.record_start = state->commit_start;
	value.record_end = state->commit_lsn;
	value.record_crc = state->commit_record.xl_crc;
	value.rmid = state->commit_record.xl_rmid;
	value.info = state->commit_record.xl_info;
	value.flags = CLUSTER_PAGE_WAL_NATIVE_FLUSHED;
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_COMMIT);
	if (!cluster_page_wal_binding_shape_v1(&value)
		|| value.source.claim.database_incarnation != change.identity.result.key.database_incarnation)
		return false;
	PG_TRY();
	{
		space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT);
		cluster_write_fence_reject_if_fenced("committed SPACE");
		cluster_mrp_standby_shared_write_gate("committed SPACE");
		if (!space_committed_current(state, completion, io, &change.identity.expected,
			diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
			goto finished;
		space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_PUBLICATION);
		cluster_shared_fs_open_existing(value.identity.locator, SPACE_FORKNUM, (ClusterSharedFsHandle **)&handle);
		space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_INPUT);
		if (cluster_shared_fs_nblocks(handle) != 2)
			goto finished;
		for (unsigned i = 0; i < 2; i++) {
			if (!space_committed_current(state, completion, io, &change.identity.expected,
				diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
				goto finished;
			space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_INPUT);
			if (cluster_shared_fs_read(handle, i, disk.data) != BLCKSZ
				|| !space_committed_disk_input(&change, i, disk.data))
				goto finished;
		}
		for (unsigned i = 0; i < 2; i++) {
			space_set_lsn(result[i].data, state->commit_lsn, entry->token);
			if (DataChecksumsEnabled())
				((PageHeader)result[i].data)->pd_checksum = pg_checksum_page(result[i].data, i);
			space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT);
			cluster_write_fence_reject_if_fenced("committed SPACE write");
			cluster_mrp_standby_shared_write_gate("committed SPACE write");
			if (!space_committed_current(state, completion, io, &change.identity.expected,
				diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
				goto finished;
			space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_PUBLICATION);
			if (cluster_shared_fs_write(handle, i, result[i].data) != BLCKSZ)
				goto finished;
		}
		for (unsigned pass = 0; pass < 2; pass++) {
			if (pass != 0) {
				space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT);
				cluster_write_fence_reject_if_fenced("committed SPACE sync");
				cluster_mrp_standby_shared_write_gate("committed SPACE sync");
				if (!space_committed_current(state, completion, io, &change.identity.expected,
					diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
					goto finished;
				space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_PUBLICATION);
				cluster_shared_fs_immedsync(handle);
			}
			for (unsigned i = 0; i < 2; i++) {
				if (!space_committed_current(state, completion, io, &change.identity.expected,
					diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_CURRENT))
					goto finished;
				space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_READBACK);
				if (cluster_shared_fs_read(handle, i, disk.data) != BLCKSZ
					|| memcmp(disk.data, result[i].data, BLCKSZ) != 0)
					goto finished;
			}
		}
		ready = space_committed_current(state, completion, io, &change.identity.expected,
			diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_POSTCHECK);
finished:;
	}
	PG_FINALLY();
	{
		/* Do not replace an earlier refusal/ERROR with cleanup's stage. */
		if (ready)
			space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_PUBLICATION);
		if (handle != NULL)
			cluster_shared_fs_close(handle);
	}
	PG_END_TRY();
	if (!ready || !space_committed_current(state, completion, io, &change.identity.expected,
		diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_POSTCHECK))
		return false;
	memcpy(wal, entry->wal, sizeof(entry->wal));
	*terminal = value;
	space_committed_stage(diagnostic_stage, CLUSTER_KO_NATIVE_SPACE_NONE);
	return true;
}

bool
cluster_space_drop_authorize(ClusterSpaceDropState *state)
{
	if (state == NULL)
		return false;
	state->write_authorized = false;
	if (state->published || CritSectionCount != 0 || RecoveryInProgress())
		return false;
	for (int i = 0; i < state->count; i++) {
		ClusterSpaceTruncateState *entry = state->entries[i];
		ClusterSpaceStructureChange change;
		PGAlignedBlock prepared[2];
		SMgrRelation smgr;
		uint8 apply_mask;

		if (!cluster_space_structure_wal_decode(entry->wal, sizeof(entry->wal), &change)
			|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
			|| !cluster_ko_shared_drop_write_current(entry->ko_completion, &change.identity.expected))
			goto refused;
		smgr = smgropen(change.identity.expected.key.locator, InvalidBackendId);
		if (!smgrexists(smgr, SPACE_FORKNUM) || smgrnblocks(smgr, SPACE_FORKNUM) != 2)
			goto refused;
		for (int j = 0; j < 2; j++) {
			if (!BufferIsValid(entry->buffers[j])) {
				entry->buffers[j] = ReadBufferWithoutRelcache(change.identity.expected.key.locator,
					SPACE_FORKNUM, j, RBM_NORMAL, NULL, true);
				LockBuffer(entry->buffers[j], BUFFER_LOCK_EXCLUSIVE);
			}
			if (BufferIsLocal(entry->buffers[j]) || BufferGetBlockNumber(entry->buffers[j]) != j
				|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(
					GetBufferDescriptor(entry->buffers[j] - 1)))
				goto refused;
			memcpy(prepared[j].data, BufferGetPage(entry->buffers[j]), BLCKSZ);
		}
		/* Reapply only the original typed record to private copies. An exact
		 * two-page predecessor is required; ALREADY/partial results belong to
		 * recovery, not this still-unpublished native owner. Never mint a new
		 * token or refresh the expected identity after releasing the pins. */
		if (cluster_space_structure_apply(&change, &change.identity.expected.key,
				prepared[0].data, prepared[1].data, BLCKSZ, &apply_mask)
				!= CLUSTER_SPACE_IDENTITY_APPLY
			|| apply_mask != 3
			|| !cluster_ko_shared_drop_write_current(entry->ko_completion, &change.identity.expected))
			goto refused;
		memcpy(entry->result, prepared, sizeof(prepared));
	}
	state->write_authorized = true;
	return true;
refused:
	for (int i = state->count - 1; i >= 0; i--)
		space_structure_unlock(state->entries[i]);
	return false;
}

void
cluster_space_drop_publish(ClusterSpaceDropState *state, XLogRecPtr commit_lsn)
{
	/* The native commit caller has already flushed WAL and decided COMMIT.
	 * Preserve the original checkpoint delay and locked buffers until both
	 * pages are dirty and published. Preparation and WAL insertion alone must
	 * leave the LIVE pages unmodified, including their dirty state. */
	if (state == NULL || CritSectionCount == 0 || state->published || !state->write_authorized
		|| MyProc == NULL
		|| !(MyProc->delayChkptFlags & DELAY_CHKPT_START)
		|| XLogRecPtrIsInvalid(commit_lsn) || XLogNeedsFlush(commit_lsn))
		ereport(PANIC,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("cannot publish relation deletion outside its durable commit owner"),
				 errhint("Keep the committed deletion pending and recover from its original WAL.")));
	for (int i = 0; i < state->count; i++)
		for (int j = 0; j < 2; j++)
			MarkBufferDirty(state->entries[i]->buffers[j]);
	for (int i = 0; i < state->count; i++) {
		space_structure_publish(state->entries[i], commit_lsn);
	}
	state->published = true;
}

void
cluster_space_drop_finish(ClusterSpaceDropState *state)
{
	Assert(state != NULL && CritSectionCount == 0);
	if (state->published && !RecoveryInProgress()) {
		/* COMMIT is already durable. Preserve the original locked SPACE
		 * owner until every tombstone has an exact durable observation;
		 * pending-delete unlink must not run after an unconfirmed result.
		 * An unpublished preparation/abort must never write the tombstone.
		 * Replay retains its separate recovery durability owner; it does
		 * not create this live origin's structural completion receipt. */
		PG_TRY();
		{
			for (int i = 0; i < state->count; i++) {
				ClusterSpaceTruncateState *entry = state->entries[i];
				ClusterSpaceStructureChange change;
				SMgrRelation smgr;

				if (!cluster_space_structure_wal_decode(entry->wal, sizeof(entry->wal), &change)
					|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE)
					elog(PANIC, "SPACE deletion lost its original committed record");
				for (int j = 0; j < 2; j++)
					FlushOneBuffer(entry->buffers[j]);
				smgr = smgropen(change.identity.result.key.locator, InvalidBackendId);
				smgrimmedsync(smgr, SPACE_FORKNUM);
				for (int j = 0; j < 2; j++)
					if (!space_structure_readback(smgr, entry->buffers[j], j))
						ereport(ERROR,
								(errcode(ERRCODE_DATA_CORRUPTED),
								 errmsg("deleted SPACE page does not match its durable write"),
								 errdetail("Relation %u/%u/%u, SPACE block %d.",
										   change.identity.result.key.locator.spcOid,
										   change.identity.result.key.locator.dbOid,
										   change.identity.result.key.locator.relNumber, j)));
				if (!space_structure_observe(entry))
					ereport(ERROR,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("committed relation deletion lacks a durable SPACE observation"),
							 errdetail("Relation %u/%u/%u has no final origin SPACE q.",
										change.identity.result.key.locator.spcOid,
										change.identity.result.key.locator.dbOid,
										change.identity.result.key.locator.relNumber),
							 errhint("Keep the original deletion owner for recovery.")));
			}
		}
		PG_CATCH();
		{
			/* ERROR cleanup would pretend this committed transaction aborted
			 * and expose its cached tombstone without the durable anchor. */
			ereport(PANIC,
					(errcode(ERRCODE_IO_ERROR),
					 errmsg("could not durably publish committed relation deletion"),
					 errdetail("The original SPACE owners remain held before file removal."),
					 errhint("Restore storage availability and restart the instance to recover "
							 "the committed deletion.")));
		}
		PG_END_TRY();
	}
	for (int i = state->count - 1; i >= 0; i--)
		space_truncate_release(state->entries[i]);
	if (state->published && state->count != 0 && space_identity_cache != NULL)
		space_identity_invalidate((Datum)0, InvalidOid);
	if (state->wal != NULL)
		pfree(state->wal);
	pfree(state);
}

static ClusterSpaceTruncateState *
space_drop_prepare_replay(const ClusterSpaceStructureChange *change,
						  const ClusterSpaceIdentityKey *expected)
{
	ClusterSpaceTruncateState *entry = palloc0(sizeof(*entry));
	ClusterSpaceRecoveryImage prepared;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	ClusterSpaceRecoveryInput input = { wal, sizeof(wal) };
	uint32 order;

	for (int i = 0; i < 2; i++) {
		entry->buffers[i] = ReadBufferWithoutRelcache(expected->locator, SPACE_FORKNUM, i,
													  RBM_NORMAL, NULL, true);
		LockBuffer(entry->buffers[i], BUFFER_LOCK_EXCLUSIVE);
		if (BufferIsLocal(entry->buffers[i]) || BufferGetBlockNumber(entry->buffers[i]) != i
			|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(
				GetBufferDescriptor(entry->buffers[i] - 1)))
			goto refused;
		memcpy(entry->result[i].data, BufferGetPage(entry->buffers[i]), BLCKSZ);
	}
	if (!cluster_space_structure_wal_encode(change, wal, sizeof(wal))
		|| !cluster_space_recovery_prepare(&input, 1, expected, entry->result[0].data,
										   entry->result[1].data, &order, &prepared))
		goto refused;
	memcpy(entry->result, prepared.pages, sizeof(entry->result));
	entry->token = change->identity.result_token;
	return entry;
refused:
	space_truncate_release(entry);
	return NULL;
}

/* Only the explicit foreign cold consumer can select another source. The
 * local restart ref still binds the protected namespace; the original cold
 * SPACE owner separately proves this exact source/record/target. */
static bool
space_drop_namespace(RelFileLocator locator, uint16 origin_thread, bool cold_foreign,
					 ClusterSpaceIdentityKey *out, uint16 *local_thread)
{
	uint16 thread;

	if (!space_namespace(locator, true, out, &thread) || thread == 0 || origin_thread == 0)
		return false;
	if (cold_foreign) {
		if (origin_thread > 128 || origin_thread == thread
			|| !cluster_cold_replay_window_active_v1()
			|| !cluster_undo_recovery_cold_origin_authorized_v1(origin_thread - 1))
			return false;
	} else if (origin_thread != thread)
		return false;
	if (local_thread != NULL)
		*local_thread = thread;
	return true;
}

/* Bind the file to the reopened record and independently captured namespace. */
static bool
space_drop_group_identity(XLogReaderState *record, const xl_xact_parsed_commit *parsed,
						  bool cold_foreign, ClusterDropWitnessV1 *group)
{
	ClusterSpaceStructureChange first;
	ClusterSpaceIdentityKey key;
	const ClusterSharedFsOps *ops = cluster_shared_fs_get_active_ops();

	if (ops == NULL || ops->id != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
		|| parsed->nspace_drops < 2 || parsed->nspace_drops > (uint32)parsed->nrels
		|| !cluster_space_structure_wal_decode(parsed->space_drops,
											  CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &first)
		|| !space_drop_namespace(first.identity.result.key.locator,
								 record->cluster_expected_thread_id, cold_foreign, &key, NULL)
		|| !space_identity_key_matches(&key, &first.identity.result.key)
		|| record->system_identifier != key.system_identifier)
		return false;
	group->system_identifier = key.system_identifier;
	group->database_incarnation = key.database_incarnation;
	memcpy(group->storage_uuid, key.storage_uuid, sizeof(group->storage_uuid));
	group->origin_thread = record->cluster_expected_thread_id;
	group->read_rec_ptr = record->ReadRecPtr;
	group->end_rec_ptr = record->EndRecPtr;
	group->xid = XLogRecGetXid(record);
	group->record_crc = record->record->header.xl_crc;
	group->count = parsed->nspace_drops;
	group->payload = (const uint8 *)parsed->space_drops;
	return true;
}

static bool
space_drop_replay_commit(XLogReaderState *record, TransactionId xid, bool cold_foreign,
						 bool **witness_retired)
{
	ClusterSpaceDropState *state;
	RelFileLocator *sorted;
	xl_xact_parsed_commit parsed;
	bool *retired = NULL;
	int count;
	uint32 consumed = 0;
	bool cold = cluster_shared_config && cluster_cold_replay_window_active_v1();

	if (witness_retired != NULL)
		*witness_retired = NULL;
	if (record == NULL || record->record == NULL || !RecoveryInProgress()
		|| !TransactionIdIsNormal(xid) || XLogRecGetRmid(record) != RM_XACT_ID
		|| (XLogRecGetInfo(record) & XLOG_XACT_OPMASK) != XLOG_XACT_COMMIT
		|| XLogRecGetXid(record) != xid || XLogRecHasAnyBlockRefs(record)
		|| XLogRecPtrIsInvalid(record->ReadRecPtr) || record->EndRecPtr <= record->ReadRecPtr
		|| !ParseCommitRecord(XLogRecGetInfo(record), (xl_xact_commit *)XLogRecGetData(record),
							  XLogRecGetDataLen(record), &parsed))
		return false;
	count = parsed.nrels;
	if (count == 0)
		return !cold_foreign && parsed.nspace_drops == 0;
	if ((cluster_recmerge_apply_foreign && !cold_foreign) || (cold_foreign && !cold)
		|| (Size)count
			   > (MaxAllocSize - sizeof(*state)) / (sizeof(*sorted) + sizeof(*state->entries)))
		return false;
	state = palloc0(sizeof(*state) + (Size)count * sizeof(*state->entries));
	sorted = palloc((Size)count * sizeof(*sorted));
	memcpy(sorted, parsed.xlocators, (Size)count * sizeof(*sorted));
	qsort(sorted, count, sizeof(*sorted), space_locator_compare);
	if (cold && parsed.nspace_drops > 1) {
		ClusterDropWitnessV1 group;
		int witness;

		if (!space_drop_group_identity(record, &parsed, cold_foreign, &group))
			goto refused;
		retired = palloc0((Size)group.count * sizeof(*retired));
		witness = cluster_drop_witness_probe(&group, retired);
		if (witness < 0)
			goto refused;
		if (witness == 0) {
			pfree(retired);
			retired = NULL;
		}
	}
	for (int i = 0; i < count; i++) {
		ClusterSpaceIdentityKey expected;
		ClusterSpaceStructureChange change;
		ClusterSpaceTruncateState *entry;
		SMgrRelation smgr;

		if (i != 0 && RelFileLocatorEquals(sorted[i], sorted[i - 1]))
			continue;
		if (cluster_smgr_which_for(sorted[i], InvalidBackendId) != 1) {
			/* An origin's local file cannot be deleted through the founder's
			 * native path. Every target of this adapter must be shared. */
			if (cold_foreign)
				goto refused;
			continue;
		}
		if (!space_drop_namespace(sorted[i], record->cluster_expected_thread_id, cold_foreign,
								  &expected, NULL)
			|| record->system_identifier != expected.system_identifier)
			goto refused;
		if (consumed >= parsed.nspace_drops
			|| !cluster_space_structure_wal_decode(
				parsed.space_drops + (Size)consumed * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change)
			|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
			|| !space_identity_key_matches(&expected, &change.identity.result.key))
			goto refused;
		consumed++;
		if (cold) {
			ClusterSpaceRecoveryInput input
				= { parsed.space_drops + (Size)(consumed - 1) * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
					CLUSTER_SPACE_STRUCTURE_WAL_BYTES };
			ClusterSpaceColdSourceV1 source
				= { record->cluster_expected_thread_id, record->EndRecPtr };

			if ((retired == NULL || !retired[consumed - 1])
				&& !cluster_space_recovery_cold_drop_already_v1(&expected, &input, &source))
				goto refused;
			continue;
		}
		smgr = smgropen(expected.locator, InvalidBackendId);
		if (!smgrexists(smgr, SPACE_FORKNUM)) {
			/* Native unlink removes SPACE last. A missing identity alone
			 * cannot authorize deletion of some other extant generation. */
			for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++)
				if (smgrexists(smgr, fork))
					goto refused;
			continue;
		}
		if (smgrnblocks(smgr, SPACE_FORKNUM) != 2)
			goto refused;
		entry = space_drop_prepare_replay(&change, &expected);
		if (entry == NULL)
			goto refused;
		state->entries[state->count++] = entry;
	}
	if (consumed != parsed.nspace_drops)
		goto refused;
	if (witness_retired != NULL)
		*witness_retired = retired;
	else if (retired != NULL)
		pfree(retired);
	pfree(sorted);
	if (cold) {
		/* The original COMMIT owner deletes only after every target has
		 * qualified. Its source is already pinned; no local WAL flush or
		 * SPACE rewrite is allowed for a cold ALREADY result. */
		cluster_space_drop_finish(state);
		return true;
	}
	/* All targets were checked privately. Bind minRecoveryPoint to this
	 * same local stream's COMMIT before any tombstone becomes dirty. */
	XLogFlush(record->EndRecPtr);
	START_CRIT_SECTION();
	for (int i = 0; i < state->count; i++) {
		MarkBufferDirty(state->entries[i]->buffers[0]);
		MarkBufferDirty(state->entries[i]->buffers[1]);
		space_structure_publish(state->entries[i], record->EndRecPtr);
	}
	state->published = true;
	END_CRIT_SECTION();
	cluster_space_drop_finish(state);
	return true;
refused:
	if (retired != NULL)
		pfree(retired);
	pfree(sorted);
	cluster_space_drop_finish(state);
	return false;
}

bool
cluster_space_drop_replay_commit(XLogReaderState *record, TransactionId xid)
{
	return space_drop_replay_commit(record, xid, false, NULL);
}

/* The sorted execution list may also contain local md relations. Compact it
 * only after the entire record and the witness agree on every shared target. */
static bool
space_drop_group_files(XLogReaderState *record, const xl_xact_parsed_commit *parsed,
					   RelFileLocator *targets, int count, bool cold_foreign, const bool *retired)
{
	ClusterDropWitnessV1 group;
	int pending = 0;
	uint32 member = 0;

	if (!space_drop_group_identity(record, parsed, cold_foreign, &group))
		return false;
	for (int i = 0; i < count; i++) {
		if (cluster_smgr_which_for(targets[i], InvalidBackendId) == 1) {
			ClusterSpaceStructureChange change;

			if (member >= group.count
				|| !cluster_space_structure_wal_decode(
					group.payload + (Size)member * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
					CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change)
				|| !RelFileLocatorEquals(targets[i], change.identity.result.key.locator))
				return false;
			member++;
			if (retired != NULL && retired[member - 1])
				continue;
		}
		targets[pending++] = targets[i];
	}
	if (member != group.count || !cluster_cold_replay_window_active_v1()
		|| (cold_foreign && !cluster_undo_recovery_cold_source_synced_v1(group.origin_thread - 1)))
		return false;
	if (pending > 0)
		DropRelationFiles(targets, pending, SMGR_UNLINK_COLD_DROP);
	/* A per-fork WARNING can leave an auxiliary file. Every original SPACE
	 * must survive until all data forks and reserved MAIN names are durable. */
	for (int i = 0; i < pending; i++)
		if (cluster_smgr_which_for(targets[i], InvalidBackendId) == 1
			&& !cluster_smgr_sync_cold_drop_data(targets[i]))
			return false;
	if (!cluster_cold_replay_window_active_v1()
		|| (cold_foreign && !cluster_undo_recovery_cold_source_synced_v1(group.origin_thread - 1))
		|| (retired == NULL && !cluster_drop_witness_publish(&group))
		|| cluster_drop_witness_probe(&group, NULL) != 1)
		return false;
	for (int i = 0; i < pending; i++) {
		RelFileLocatorBackend backend = {targets[i], InvalidBackendId};
		ClusterSpaceIdentityKey expected;

		if (cluster_smgr_which_for(targets[i], InvalidBackendId) != 1)
			continue;
		/* Publishing/probing and each preceding unlink can perform I/O.
		 * Recheck the protected namespace and retained source at this unlink. */
		if (!cluster_cold_replay_window_active_v1()
			|| !space_drop_namespace(targets[i], group.origin_thread, cold_foreign, &expected, NULL)
			|| expected.system_identifier != group.system_identifier
			|| expected.database_incarnation != group.database_incarnation
			|| memcmp(expected.storage_uuid, group.storage_uuid, sizeof(group.storage_uuid)) != 0
			|| (cold_foreign && !cluster_undo_recovery_cold_source_synced_v1(group.origin_thread - 1)))
			return false;
		cluster_smgr_unlink(backend, SPACE_FORKNUM, true);
	}
	return true;
}

bool
cluster_space_drop_replay_files_v1(XLogReaderState *record, TransactionId xid, bool cold_foreign)
{
	xl_xact_parsed_commit parsed;
	RelFileLocator *targets;
	bool *retired = NULL;
	int count;
	volatile bool ok = false;

	if (!cluster_shared_config || !cluster_cold_replay_window_active_v1()
		|| !space_drop_replay_commit(record, xid, cold_foreign, &retired))
		return false;
	if (!ParseCommitRecord(XLogRecGetInfo(record), (xl_xact_commit *)XLogRecGetData(record),
							  XLogRecGetDataLen(record), &parsed) || parsed.nrels <= 0
		|| (cold_foreign && !cluster_undo_recovery_cold_source_synced_v1(
								record->cluster_expected_thread_id - 1))) {
		if (retired != NULL)
			pfree(retired);
		return false;
	}
	targets = cluster_space_drop_distinct_targets(parsed.xlocators, parsed.nrels, &count);
	PG_TRY();
	{
		if (parsed.nspace_drops > 1)
			ok = space_drop_group_files(record, &parsed, targets, count, cold_foreign, retired);
		else {
			DropRelationFiles(targets, count, SMGR_UNLINK_REDO);
			ok = true;
		}
	}
	PG_FINALLY();
	{
		pfree(targets);
		if (retired != NULL)
			pfree(retired);
	}
	PG_END_TRY();
	return ok;
}

/* A postcondition only. The caller already executed the qualified native
 * deletion; this must never be used as permission to replay absent SPACE. */
static bool
space_drop_physical_result(const ClusterSpaceIdentityKey *key, uint16 origin_thread,
						   bool cold_foreign)
{
	ClusterSpaceIdentityKey expected, after;
	uint16 thread, after_thread;
	SMgrRelation smgr;

	if (!space_drop_namespace(key->locator, origin_thread, cold_foreign, &expected, &thread)
		|| !space_identity_key_matches(key, &expected))
		return false;
	smgr = smgropen(expected.locator, InvalidBackendId);
	/* The final check can revisit the handle used just after deletion.
	 * Discard recovery's cached nblocks and old fork handles before reading. */
	smgrrelease(smgr);
	if (!smgrexists(smgr, MAIN_FORKNUM) || smgrnblocks(smgr, MAIN_FORKNUM) != 0)
		return false;
	for (ForkNumber fork = MAIN_FORKNUM + 1; fork <= MAX_FORKNUM; fork++)
		if (smgrexists(smgr, fork))
			return false;
	return space_drop_namespace(key->locator, origin_thread, cold_foreign, &after, &after_thread)
		   && after_thread == thread && space_identity_key_matches(&expected, &after);
}

static bool
space_cold_drop_postcondition(const ClusterSpaceIdentityKey *key,
							  const ClusterSpaceRecoveryInput *input,
							  const ClusterSpaceColdSourceV1 *source, bool cold_foreign)
{
	ClusterSpaceStructureChange change;

	if (!cluster_shared_config || !cluster_cold_replay_window_active_v1()
		|| (cluster_recmerge_apply_foreign && !cold_foreign) || !RecoveryInProgress() || key == NULL
		|| input == NULL || source == NULL || source->origin_thread == 0
		|| XLogRecPtrIsInvalid(source->end_rec_ptr)
		|| !cluster_space_structure_wal_decode(input->data, input->length, &change)
		|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
		|| !space_identity_key_matches(key, &change.identity.result.key))
		return false;
	return space_drop_physical_result(key, source->origin_thread, cold_foreign);
}

bool
cluster_space_cold_drop_postcondition_v1(const ClusterSpaceIdentityKey *key,
										 const ClusterSpaceRecoveryInput *input,
										 const ClusterSpaceColdSourceV1 *source)
{
	return space_cold_drop_postcondition(key, input, source, false);
}

/* Record-level completion and the original sequencer's final callback both
 * retain the cold proof across physical sync. Neither grants replay from
 * absence or final ROOT publication. */
static bool
space_cold_drop_sync(const ClusterSpaceIdentityKey *key, const ClusterSpaceRecoveryInput *input,
					 const ClusterSpaceColdSourceV1 *source, bool cold_foreign)
{
	const ClusterSharedFsOps *ops = cluster_shared_fs_get_active_ops();

	if (ops == NULL || ops->id != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
		|| !space_cold_drop_postcondition(key, input, source, cold_foreign)
		|| !cluster_shared_fs_sharedfs_sync_drop_result(key->locator))
		return false;
	return space_cold_drop_postcondition(key, input, source, cold_foreign);
}

bool
cluster_space_cold_drop_sync_v1(const ClusterSpaceIdentityKey *key,
								const ClusterSpaceRecoveryInput *input,
								const ClusterSpaceColdSourceV1 *source)
{
	return space_cold_drop_sync(key, input, source, false);
}

bool
cluster_space_cold_drop_foreign_sync_v1(const ClusterSpaceIdentityKey *key,
										const ClusterSpaceRecoveryInput *input,
										const ClusterSpaceColdSourceV1 *source)
{
	return space_cold_drop_sync(key, input, source, true);
}

static bool
space_drop_replay_verify(XLogReaderState *record, TransactionId xid, bool cold_foreign)
{
	xl_xact_parsed_commit parsed;

	/* This only checks the result of the native deletion above its I/O
	 * boundary. The original preflight must already have proved every
	 * tombstone; absent files are never a substitute for that authority. */
	if (!cluster_shared_config || !cluster_cold_replay_window_active_v1()
		|| (cluster_recmerge_apply_foreign && !cold_foreign) || record == NULL
		|| record->record == NULL || !RecoveryInProgress() || !TransactionIdIsNormal(xid)
		|| XLogRecGetRmid(record) != RM_XACT_ID
		|| (XLogRecGetInfo(record) & XLOG_XACT_OPMASK) != XLOG_XACT_COMMIT
		|| XLogRecGetXid(record) != xid || XLogRecHasAnyBlockRefs(record)
		|| XLogRecPtrIsInvalid(record->ReadRecPtr) || record->EndRecPtr <= record->ReadRecPtr
		|| !ParseCommitRecord(XLogRecGetInfo(record), (xl_xact_commit *)XLogRecGetData(record),
							  XLogRecGetDataLen(record), &parsed)
		|| parsed.nrels <= 0)
		return false;
	for (int i = 0; i < parsed.nrels; i++) {
		ClusterSpaceIdentityKey expected;

		if (cluster_smgr_which_for(parsed.xlocators[i], InvalidBackendId) != 1) {
			if (cold_foreign)
				return false;
			continue;
		}
		if (!space_drop_namespace(parsed.xlocators[i], record->cluster_expected_thread_id,
								  cold_foreign, &expected, NULL)
			|| expected.system_identifier != record->system_identifier)
			return false;
		/* Shared redo keeps MAIN as an empty relfilenumber placeholder.
		 * Auxiliary unlink can report WARNING, so returning from the native
		 * delete is not sufficient to establish this physical postcondition. */
		if (!space_drop_physical_result(&expected, record->cluster_expected_thread_id,
										cold_foreign))
			return false;
	}
	/* No sync, completion publication or replay-from-absence permission.
	 * The original cold owner still owes its final durability/ROOT seal. */
	return true;
}

bool
cluster_space_drop_replay_verify_v1(XLogReaderState *record, TransactionId xid)
{
	return space_drop_replay_verify(record, xid, false);
}

/* Complete this COMMIT's structural effect before its caller continues to
 * later effects. The record-ordered cold owner already installed every exact
 * TOMBSTONE and performed native deletion. A final full-source seal is still
 * required; neither empty files nor this sync authorize replay from absence. */
static bool
space_drop_replay_finish(XLogReaderState *record, TransactionId xid, bool cold_foreign)
{
	typedef struct ColdDropResult {
		ClusterSpaceIdentityKey key;
		ClusterSpaceRecoveryInput input;
		ClusterSpaceColdSourceV1 source;
	} ColdDropResult;
	xl_xact_parsed_commit parsed;
	const ClusterSharedFsOps *ops;
	ClusterDropWitnessV1 group;
	ColdDropResult *results;
	RelFileLocator *sorted;
	uint32 count = 0;
	volatile bool ok = false;

	if (!space_drop_replay_verify(record, xid, cold_foreign)
		|| !ParseCommitRecord(XLogRecGetInfo(record), (xl_xact_commit *)XLogRecGetData(record),
							  XLogRecGetDataLen(record), &parsed)
		|| (Size)parsed.nrels > MaxAllocSize / (sizeof(*results) + sizeof(*sorted)))
		return false;
	ops = cluster_shared_fs_get_active_ops();
	if (ops == NULL || ops->id != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS)
		return false;
	/* Match the reserved MAIN inodes to this record before syncing any member. */
	if (parsed.nspace_drops > 1 && (!space_drop_group_identity(record, &parsed, cold_foreign, &group)
									|| cluster_drop_witness_probe(&group, NULL) != 1))
		return false;
	/* One bounded allocation, including the native sort view, is released on
 * every refusal and ERROR. The complete WAL payload is borrowed unchanged. */
	results = palloc0((Size)parsed.nrels * (sizeof(*results) + sizeof(*sorted)));
	sorted = (RelFileLocator *)(results + parsed.nrels);
	PG_TRY();
	{
		memcpy(sorted, parsed.xlocators, (Size)parsed.nrels * sizeof(*sorted));
		qsort(sorted, parsed.nrels, sizeof(*sorted), space_locator_compare);
		/* Match the original COMMIT preflight's sorted distinct shared targets.
 * A later malformed/unbound target must refuse before the first sync. */
		for (int i = 0; i < parsed.nrels; i++) {
			ColdDropResult *target = &results[count];

			if ((i != 0 && RelFileLocatorEquals(sorted[i], sorted[i - 1]))
				|| cluster_smgr_which_for(sorted[i], InvalidBackendId) != 1)
				continue;
			if (count >= parsed.nspace_drops
				|| !space_drop_namespace(sorted[i], record->cluster_expected_thread_id,
										 cold_foreign, &target->key, NULL)
				|| target->key.system_identifier != record->system_identifier)
				goto done;
			target->input = (ClusterSpaceRecoveryInput){
				parsed.space_drops + (Size)count * CLUSTER_SPACE_STRUCTURE_WAL_BYTES,
				CLUSTER_SPACE_STRUCTURE_WAL_BYTES
			};
			target->source = (ClusterSpaceColdSourceV1){ record->cluster_expected_thread_id,
														 record->EndRecPtr };
			if (!space_cold_drop_postcondition(&target->key, &target->input, &target->source,
											   cold_foreign))
				goto done;
			count++;
		}
		if (count != parsed.nspace_drops)
			goto done;
		for (uint32 i = 0; i < count; i++)
			if (!space_cold_drop_sync(&results[i].key, &results[i].input, &results[i].source,
									  cold_foreign))
				goto done;
		/* Revisit earlier targets after the last target's I/O. No partial set
 * can be returned as complete, even if an earlier fsync itself succeeded. */
		for (uint32 i = 0; i < count; i++)
			if (!space_cold_drop_postcondition(&results[i].key, &results[i].input,
											   &results[i].source, cold_foreign))
				goto done;
		ok = space_drop_replay_verify(record, xid, cold_foreign);
		if (ok && parsed.nspace_drops > 1)
			ok = (!cold_foreign || cluster_undo_recovery_cold_source_synced_v1(group.origin_thread - 1))
				 && cluster_drop_witness_retire(&group);
	done:;
	}
	PG_FINALLY();
	{
		pfree(results);
	}
	PG_END_TRY();
	return ok;
}

bool
cluster_space_drop_replay_finish_v1(XLogReaderState *record, TransactionId xid)
{
	return space_drop_replay_finish(record, xid, false);
}

bool
cluster_space_cold_drop_foreign_preflight_v1(XLogReaderState *record, TransactionId xid)
{
	return cluster_shared_config && cluster_cold_replay_window_active_v1()
		   && space_drop_replay_commit(record, xid, true, NULL);
}

bool
cluster_space_cold_drop_foreign_v1(XLogReaderState *record, TransactionId xid)
{
	uint16 origin;

	if (record == NULL || record->record == NULL
		|| (origin = record->cluster_expected_thread_id) == 0 || origin > 128
		|| !cluster_undo_recovery_cold_origin_authorized_v1(origin - 1)
		|| !cluster_space_cold_drop_foreign_preflight_v1(record, xid))
		return false;
	/* Sync the retained foreign source, then reprove the original record at
	 * the file boundary before executing its distinct native DROP targets. */
	return cluster_undo_recovery_cold_source_sync_v1(origin - 1)
		   && cluster_undo_recovery_cold_source_synced_v1(origin - 1)
		   && cluster_space_drop_replay_files_v1(record, xid, true)
		   && cluster_undo_recovery_cold_source_synced_v1(origin - 1)
		   && space_drop_replay_finish(record, xid, true)
		   && cluster_undo_recovery_cold_source_synced_v1(origin - 1);
}

static bool
space_reservation_redo(XLogReaderState *record)
{
	ClusterSpaceReservationChange change;
	ClusterSpaceIdentityKey expected;
	ClusterSpaceIdentity checked;
	uint8 identity[CLUSTER_SPACE_IDENTITY_BYTES];
	ClusterSpaceRecoveryImage prepared;
	ClusterSpaceRecoveryInput input = { XLogRecGetData(record), XLogRecGetDataLen(record) };
	uint32 order;
	SMgrRelation rel;
	Buffer buffer, identity_buffer;
	uint16 local_thread;
	bool success = false;

	if (!RecoveryInProgress() || cluster_recmerge_apply_foreign || XLogRecHasAnyBlockRefs(record)
		|| XLogRecPtrIsInvalid(record->EndRecPtr)
		|| !cluster_space_reservation_wal_decode(XLogRecGetData(record), XLogRecGetDataLen(record),
												 &change)
		|| change.action != CLUSTER_SPACE_RESERVATION_ADVANCE
		|| !space_namespace(change.result.identity.key.locator, true, &expected, &local_thread)
		|| local_thread == 0 || record->cluster_expected_thread_id != local_thread
		|| !cluster_space_identity_encode(&change.result.identity, identity, sizeof(identity))
		|| !cluster_space_identity_decode(identity, sizeof(identity), &expected, &checked))
		return false;
	rel = smgropen(expected.locator, InvalidBackendId);
	if (!smgrexists(rel, SPACE_FORKNUM) || smgrnblocks(rel, SPACE_FORKNUM) != 2)
		return false;
	/* Keep the independently versioned identity stable while checking and
	 * installing its reservation. Recovery follows the same block lock order
	 * as structural owners, but never mutates block zero for ADVANCE. */
	identity_buffer
		= ReadBufferWithoutRelcache(expected.locator, SPACE_FORKNUM, 0, RBM_NORMAL, NULL, true);
	LockBuffer(identity_buffer, BUFFER_LOCK_SHARE);
	buffer = ReadBufferWithoutRelcache(expected.locator, SPACE_FORKNUM,
									   CLUSTER_SPACE_RESERVATION_BLOCK, RBM_NORMAL, NULL, true);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	if (BufferIsLocal(identity_buffer) || BufferGetBlockNumber(identity_buffer) != 0
		|| BufferIsLocal(buffer) || BufferGetBlockNumber(buffer) != CLUSTER_SPACE_RESERVATION_BLOCK
		|| !cluster_bufmgr_pcm_x_content_holder_write_permitted(GetBufferDescriptor(buffer - 1)))
		goto done;
	if (!cluster_space_recovery_prepare(&input, 1, &expected, BufferGetPage(identity_buffer),
										BufferGetPage(buffer), &order, &prepared)
		|| (prepared.apply_mask & 1) != 0)
		goto done;
	if (prepared.apply_mask & 2) {
		START_CRIT_SECTION();
		memcpy(BufferGetPage(buffer), prepared.pages[1].data, BLCKSZ);
		MarkBufferDirty(buffer);
		space_set_lsn(BufferGetPage(buffer), record->EndRecPtr, change.result_token);
		END_CRIT_SECTION();
	}
	success = true;
done:
	UnlockReleaseBuffer(buffer);
	UnlockReleaseBuffer(identity_buffer);
	return success;
}

bool
cluster_space_relation_redo(XLogReaderState *record)
{
	ClusterSpaceStructureChange change;
	ClusterSpaceWalChange *identity = &change.identity;
	ClusterSpaceIdentityKey expected;
	ClusterSpaceRecoveryInput input;
	ClusterSpaceRecoveryImage prepared;
	uint32 order;
	PGAlignedBlock result[2] = { { 0 } };
	PGAlignedBlock zero = { 0 };
	uint8 check[CLUSTER_SPACE_IDENTITY_BYTES];
	SMgrRelation rel;
	BlockNumber blocks;
	Buffer buffers[2] = { InvalidBuffer, InvalidBuffer };
	uint16 local_thread;
	uint8 apply_mask;
	bool exists, success = false;

	if (record != NULL && record->record != NULL && XLogRecGetRmid(record) == RM_SMGR_ID
		&& (XLogRecGetInfo(record) & ~XLR_INFO_MASK) == XLOG_SMGR_SPACE_RESERVATION)
		return space_reservation_redo(record);
	if (record == NULL || record->record == NULL || !RecoveryInProgress()
		|| XLogRecGetRmid(record) != RM_SMGR_ID
		|| (XLogRecGetInfo(record) & ~XLR_INFO_MASK) != XLOG_SMGR_SPACE_IDENTITY
		|| XLogRecHasAnyBlockRefs(record) || XLogRecPtrIsInvalid(record->EndRecPtr)
		|| !cluster_space_structure_wal_decode(XLogRecGetData(record), XLogRecGetDataLen(record),
											   &change)
		|| !space_namespace(identity->result.key.locator, true, &expected, &local_thread))
		return false;
	/* Independently selected namespace, not the untrusted WAL payload. */
	if (!cluster_space_identity_encode(&identity->result, check, sizeof(check))
		|| !cluster_space_identity_decode(check, sizeof(check), &expected, &identity->result))
		return false;
	/* A standalone structural record has no transaction commit decision. */
	if (identity->action == CLUSTER_SPACE_WAL_TOMBSTONE)
		return false;
	/* Foreign structural replay requires its selected per-origin durability
	 * input, not the recovering thread's minRecoveryPoint. Keep it closed
	 * until that owner is wired; never flush a foreign numeric LSN locally. */
	if (identity->action != CLUSTER_SPACE_WAL_CREATE
		&& (identity->action != CLUSTER_SPACE_WAL_TRUNCATE || cluster_recmerge_apply_foreign
			|| local_thread == 0 || record->cluster_expected_thread_id != local_thread))
		return false;
	rel = smgropen(expected.locator, InvalidBackendId);
	exists = smgrexists(rel, SPACE_FORKNUM);
	if (!exists && identity->action != CLUSTER_SPACE_WAL_CREATE)
		return false;
	blocks = exists ? smgrnblocks(rel, SPACE_FORKNUM) : 0;
	if (blocks > 2 || (identity->action != CLUSTER_SPACE_WAL_CREATE && blocks != 2))
		return false;
	/* Read every existing component before any create/extend/truncate.
	 * Missing CREATE components are private zero predecessors until the
	 * complete structural record passes. Lock pages in block order. */
	for (BlockNumber i = 0; i < blocks; i++) {
		buffers[i]
			= ReadBufferWithoutRelcache(expected.locator, SPACE_FORKNUM, i, RBM_NORMAL, NULL, true);
		LockBuffer(buffers[i], BUFFER_LOCK_EXCLUSIVE);
		if (BufferGetBlockNumber(buffers[i]) != i)
			goto done;
		memcpy(result[i].data, BufferGetPage(buffers[i]), BLCKSZ);
	}
	input = (ClusterSpaceRecoveryInput){ XLogRecGetData(record), XLogRecGetDataLen(record) };
	if (!cluster_space_recovery_prepare(&input, 1, &expected, result[0].data, result[1].data,
										&order, &prepared))
		goto done;
	apply_mask = prepared.apply_mask;
	memcpy(result, prepared.pages, sizeof(result));
	if (!exists)
		smgrcreate(rel, SPACE_FORKNUM, true);
	for (BlockNumber i = blocks; i < 2; i++) {
		buffers[i] = ReadBufferWithoutRelcache(expected.locator, SPACE_FORKNUM, P_NEW,
											   RBM_ZERO_AND_LOCK, NULL, true);
		if (BufferGetBlockNumber(buffers[i]) != i
			|| memcmp(BufferGetPage(buffers[i]), zero.data, BLCKSZ) != 0)
			goto done;
	}
	if (identity->action == CLUSTER_SPACE_WAL_TRUNCATE && (apply_mask & 1)) {
		xl_smgr_truncate truncate;

		truncate.rlocator = expected.locator;
		truncate.blkno = identity->nblocks;
		truncate.flags = SMGR_TRUNCATE_ALL;
		/* Native preparation allocates memory; only its physical shrink is
		 * critical. Keep SPACE locked and finish the shrink before publishing
		 * identity. Result identity proves this shrink was already durable;
		 * repeating it could remove a peer's later checkpointed extension. */
		smgr_redo_truncate(record->EndRecPtr, &truncate);
	}
	if (apply_mask != 0) {
		START_CRIT_SECTION();
		for (int i = 0; i < 2; i++) {
			if (!(apply_mask & (1 << i)))
				continue;
			memcpy(BufferGetPage(buffers[i]), result[i].data, BLCKSZ);
			MarkBufferDirty(buffers[i]);
			space_set_lsn(BufferGetPage(buffers[i]), record->EndRecPtr, identity->result_token);
		}
		END_CRIT_SECTION();
	}
	success = true;
done:
	for (int i = 1; i >= 0; i--)
		if (BufferIsValid(buffers[i]))
			UnlockReleaseBuffer(buffers[i]);
	return success;
}

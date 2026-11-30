/*-------------------------------------------------------------------------
 *
 * test_cluster_btree_leaf_version.c
 *    Exact page versions in native btree leaf maintenance WAL.
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_btree_leaf_version.c
 *
 * NOTES
 *    Real native mutation bodies and page/SPACE/version helpers. Buffer and
 *    WAL I/O, the pre-lock identity read and key equality are fixture seams.
 *    Does not qualify distributed VACUUM, split or replay.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <setjmp.h>

#include "access/nbtree.h"
#include "access/relscan.h"
#include "access/nbtxlog.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "catalog/catalog.h"
#include "catalog/pg_class.h"
#include "catalog/pg_control.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/storage/cluster_smgr.h"
#include "miscadmin.h"
#include "storage/buf_internals.h"
#include "storage/proc.h"
#include "utils/rel.h"
#include "unit_test.h"
#include "test_cluster_target_ready_fixture.h"

UT_DEFINE_GLOBALS();
bool cluster_enabled = true, cluster_shared_config = true;
int cluster_node_id = 0, wal_level = WAL_LEVEL_REPLICA, NBuffers = 1, NLocBuffer;
char *BufferBlocks;
Block *LocalBufferBlockPointers;
volatile uint32 CritSectionCount;
bool cluster_trace_normal_stop;
int MyProcPid = 4242;
PGPROC *MyProc = NULL;
BackendId MyBackendId = 7;
BackendType MyBackendType = B_BACKEND;
static BufferDescPadded trace_descriptors[1];
BufferDescPadded *BufferDescriptors = trace_descriptors;
bool cluster_recmerge_window_active, cluster_recmerge_apply_foreign;
uint64 cluster_recmerge_window_scn, cluster_recmerge_window_own_lsn;

static PGAlignedBlock current_page, before_page, wal_image;
static RelationData relation_data;
static FormData_pg_class relform;
static FormData_pg_index indexform;
static ClusterSpaceIdentity space_identity;
static RfPageVersionEdgeEntryV1 edge;
static unsigned inserts, edges, dirties, identity_reads, releases, hints;
static uint64 next_token, edge_token;
static uint8 expected_info;
static bool begun, expecting_error, content_locked;
static jmp_buf error_jump;
static bool capture_logs, finishing_log, log_throws, unsafe_log;
static int trace_events;
static char trace_log[32768];

TimestampTz
GetCurrentTimestamp(void)
{
	return 1000001;
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	printf("# assertion %s at %s:%d\n", condition, file, line);
	abort();
}
bool
errstart(int level, const char *domain)
{
	(void)domain;
	if (capture_logs && level == LOG) {
		finishing_log = true;
		return true;
	}
	return level >= ERROR;
}
bool
errstart_cold(int level, const char *domain)
{
	return errstart(level, domain);
}
int
errmsg_internal(const char *format, ...)
{
	if (finishing_log) {
		va_list args;
		size_t used = strlen(trace_log);

		unsafe_log |= CritSectionCount != 0 || !content_locked;
		va_start(args, format);
		vsnprintf(trace_log + used, sizeof(trace_log) - used, format, args);
		va_end(args);
		strlcat(trace_log, "\n", sizeof(trace_log));
		trace_events++;
	}
	return 0;
}
int
errmsg(const char *format, ...)
{
	(void)format;
	return 0;
}
int
errcode(int code)
{
	(void)code;
	return 0;
}
void
errfinish(const char *file, int line, const char *function)
{
	if (finishing_log) {
		finishing_log = false;
		if (!log_throws)
			return;
	}
	if (!expecting_error) {
		printf("# unexpected error %s:%d %s\n", file, line, function);
		abort();
	}
	longjmp(error_jump, 1);
}
void *
palloc(Size bytes)
{
	return malloc(bytes);
}
void *
palloc0(Size bytes)
{
	return calloc(1, bytes);
}
void
pfree(void *p)
{
	free(p);
}
bool
RecoveryInProgress(void)
{
	return false;
}
bool
IsCatalogRelation(Relation rel)
{
	(void)rel;
	return false;
}
bool
cluster_wal_thread_current_v2_ref(ClusterWalSourceRef *out)
{
	memset(out, 0, sizeof(*out));
	out->claim.identity.system_identifier = 11;
	out->claim.database_incarnation = 12;
	memset(out->claim.identity.storage_uuid, 13, 16);
	return true;
}
bool
cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	(void)out;
	abort();
}
int
cluster_smgr_which_for(RelFileLocator locator, BackendId backend)
{
	UT_ASSERT_EQ(locator.dbOid, 5);
	UT_ASSERT_EQ(backend, InvalidBackendId);
	return 1;
}
static bool
fixture_get_identity(Relation rel, ClusterSpaceIdentity *out)
{
	UT_ASSERT(rel == &relation_data);
	UT_ASSERT(!content_locked && CritSectionCount == 0);
	identity_reads++;
	*out = space_identity;
	return true;
}
void
BufferGetTag(Buffer buffer, RelFileLocator *locator, ForkNumber *forknum, BlockNumber *block)
{
	UT_ASSERT_EQ(buffer, 1);
	*locator = (RelFileLocator){ 1663, 5, 900 };
	*forknum = MAIN_FORKNUM;
	*block = expected_info == XLOG_BTREE_META_CLEANUP ? 0 : 7;
}
bool
BufferIsPermanent(Buffer buffer)
{
	return buffer == 1;
}
BlockNumber
BufferGetBlockNumber(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	return expected_info == XLOG_BTREE_META_CLEANUP ? 0 : 7;
}
SCN
cluster_scn_advance(void)
{
	UT_ASSERT(content_locked && CritSectionCount == 0);
	UT_ASSERT(memcmp(current_page.data, before_page.data, BLCKSZ) == 0);
	return ++next_token;
}
Buffer
_bt_getbuf(Relation rel, BlockNumber block, int access)
{
	UT_ASSERT(rel == &relation_data && block == 0 && access == BT_READ);
	UT_ASSERT(!content_locked);
	content_locked = true;
	return 1;
}
void
_bt_unlockbuf(Relation rel, Buffer buffer)
{
	(void)rel;
	UT_ASSERT(buffer == 1 && content_locked);
	content_locked = false;
}
void
_bt_lockbuf(Relation rel, Buffer buffer, int access)
{
	(void)rel;
	UT_ASSERT(buffer == 1 && !content_locked && (access == BT_WRITE || access == BT_READ));
	content_locked = true;
}
void
_bt_relbuf(Relation rel, Buffer buffer)
{
	_bt_unlockbuf(rel, buffer);
	releases++;
}
void
MarkBufferDirty(Buffer buffer)
{
	UT_ASSERT(buffer == 1 && content_locked && CritSectionCount == 1);
	dirties++;
}
void
MarkBufferDirtyHint(Buffer buffer, bool standard)
{
	UT_ASSERT(buffer == 1 && content_locked && standard);
	hints++;
}
void
XLogBeginInsert(void)
{
	UT_ASSERT(!begun && dirties == 1 && CritSectionCount == 1);
	begun = true;
}
void
XLogRegisterBuffer(uint8 id, Buffer buffer, uint8 flags)
{
	UT_ASSERT(begun && id == 0 && buffer == 1);
	UT_ASSERT_EQ(flags, expected_info == XLOG_BTREE_META_CLEANUP
							? REGBUF_WILL_INIT | REGBUF_STANDARD
							: REGBUF_STANDARD
								  | (expected_info == XLOG_FPI_FOR_HINT ? REGBUF_FORCE_IMAGE : 0));
	memcpy(wal_image.data, current_page.data, BLCKSZ);
}
void
XLogRegisterData(char *data, uint32 length)
{
	UT_ASSERT(begun && data != NULL && length > 0);
}
void
XLogRegisterBufData(uint8 id, char *data, uint32 length)
{
	UT_ASSERT(begun && id == 0 && data != NULL && length > 0);
}
void
XLogRegisterPageVersionEdge(uint64 token, const RfPageVersionEdgeEntryV1 *entries, uint8 count)
{
	UT_ASSERT(begun && count == 1);
	edge = entries[0];
	edge_token = token;
	edges++;
}
XLogRecPtr
XLogInsert(RmgrId rmgr, uint8 info)
{
	UT_ASSERT(begun && info == expected_info);
	UT_ASSERT_EQ(rmgr, expected_info == XLOG_FPI_FOR_HINT ? RM_XLOG_ID : RM_BTREE_ID);
	begun = false;
	inserts++;
	return UINT64_C(0x9000);
}

/* Single integer key fixture; native posting-list construction stays real. */
int
_bt_keep_natts_fast(Relation rel, IndexTuple left, IndexTuple right)
{
	(void)rel;
	return *(uint64 *)((char *)left + sizeof(IndexTupleData))
				   == *(uint64 *)((char *)right + sizeof(IndexTupleData))
			   ? 2
			   : 1;
}
static bool _bt_posting_valid(IndexTuple posting);
static bool _bt_do_singleval(Relation rel, Page page, BTDedupState state, OffsetNumber minoff,
							 IndexTuple newitem);
static void _bt_singleval_fillfactor(Page page, BTDedupState state, Size newitemsz);
#define cluster_space_relation_get_identity fixture_get_identity
#include "test_cluster_btree_leaf_helpers.inc"
#undef cluster_space_relation_get_identity
#include "test_cluster_btree_leaf_dedup_helpers.inc"

static void
run_meta(Relation rel, BlockNumber num_delpages)
#include "test_cluster_btree_leaf_meta.inc"
	static void run_vacuum(Relation rel, Buffer buf, OffsetNumber *deletable, int ndeletable,
						   BTVacuumPosting *updatable, int nupdatable,
						   const ClusterSpaceIdentity *identity pg_attribute_unused())
#include "test_cluster_btree_leaf_vacuum.inc"
		static void run_delete(Relation rel, Buffer buf, TransactionId snapshotConflictHorizon,
							   bool isCatalogRel, OffsetNumber *deletable, int ndeletable,
							   BTVacuumPosting *updatable, int nupdatable,
							   const ClusterSpaceIdentity *identity pg_attribute_unused())
#include "test_cluster_btree_leaf_delete.inc"
			static void run_dedup(Relation rel, Buffer buf, IndexTuple newitem, Size newitemsz,
								  bool bottomupdedup,
								  const ClusterSpaceIdentity *identity pg_attribute_unused())
#include "test_cluster_btree_leaf_dedup.inc"

				XLogRecPtr BufferGetLSNAtomic(Buffer buffer)
{
	UT_ASSERT_EQ(buffer, 1);
	return PageGetLSN(current_page.data);
}
#include "test_cluster_btree_scan_hint.inc"

static void
run_unique_hint(bool neighbor)
{
	Relation rel pg_attribute_unused() = &relation_data;
	Buffer nbuf = neighbor ? 1 : InvalidBuffer;
	BTInsertStateData state = { 0 }, *insertstate = &state;
	Page page pg_attribute_unused() = current_page.data;
	ItemId curitemid = PageGetItemId(page, 1);
	IndexTuple curitup = (IndexTuple)PageGetItem(page, curitemid);
	BTPageOpaque opaque = BTPageGetOpaque(page);
	bool all_dead = true, inposting = false, prevalldead = false;
	int curposti = 0;
	insertstate->buf = 1;
	insertstate->version_identity = space_identity;
	if (false) {}
#include "test_cluster_btree_unique_hint.inc"
}

static void
run_cycle(BTCycleId cycleid, const ClusterSpaceIdentity *identity)
{
	Relation rel pg_attribute_unused() = &relation_data;
	Buffer buf = 1;
	Page page pg_attribute_unused() = current_page.data;
	BTPageOpaque opaque = BTPageGetOpaque(page);
	BTVacState state = { 0 }, *vstate = &state;
	int nhtidsdead = 0;

	vstate->cycleid = cycleid;
	if (identity != NULL)
		vstate->version_identity = *identity;
#include "test_cluster_btree_leaf_cycle.inc"
}

static void
reset(uint8 info, bool shared)
{
	IndexTupleData tuple[2];
	BTPageOpaque opaque;
	cluster_shared_config = shared;
	CritSectionCount = 0;
	inserts = edges = dirties = identity_reads = releases = hints = 0;
	next_token = 200;
	edge_token = 0;
	expected_info = info;
	begun = expecting_error = content_locked = false;
	cluster_trace_normal_stop = false;
	capture_logs = true;
	finishing_log = log_throws = unsafe_log = false;
	trace_events = 0;
	trace_log[0] = '\0';
	memset(trace_descriptors, 0, sizeof(trace_descriptors));
	trace_descriptors[0].bufferdesc.tag = (BufferTag){ .spcOid = 1663, .dbOid = 5,
		.relNumber = 900, .forkNum = MAIN_FORKNUM, .blockNum = 0 };
	memset(&relation_data, 0, sizeof(relation_data));
	memset(&relform, 0, sizeof(relform));
	memset(&space_identity, 0, sizeof(space_identity));
	memset(&edge, 0, sizeof(edge));
	relation_data.rd_rel = &relform;
	relation_data.rd_index = &indexform;
	indexform.indnkeyatts = indexform.indnatts = 1;
	relation_data.rd_locator = (RelFileLocator){ 1663, 5, 900 };
	relation_data.rd_backend = InvalidBackendId;
	relform.relpersistence = RELPERSISTENCE_PERMANENT;
	space_identity.key.system_identifier = 11;
	space_identity.key.database_incarnation = 12;
	memset(space_identity.key.storage_uuid, 13, 16);
	space_identity.key.locator = relation_data.rd_locator;
	memset(space_identity.incarnation, 30, 16);
	space_identity.sequence = 1;
	space_identity.operation = 40;
	space_identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
	PageInit(current_page.data, BLCKSZ, sizeof(BTPageOpaqueData));
	opaque = BTPageGetOpaque(current_page.data);
	if (info == XLOG_BTREE_META_CLEANUP) {
		BTMetaPageData *meta = BTPageGetMeta(current_page.data);
		opaque->btpo_flags = BTP_META;
		meta->btm_magic = BTREE_MAGIC;
		meta->btm_version = BTREE_VERSION;
		meta->btm_root = meta->btm_fastroot = 1;
		((PageHeader)current_page.data)->pd_lower
			= (char *)meta + sizeof(BTMetaPageData) - current_page.data;
	} else {
		opaque->btpo_flags = BTP_LEAF | BTP_HAS_GARBAGE;
		opaque->btpo_cycleid = 9;
		memset(tuple, 0, sizeof(tuple));
		tuple[0].t_info = sizeof(tuple);
		*(uint64 *)&tuple[1] = 42;
		for (int n = 1; n <= 3; n++) {
			ItemPointerSet(&tuple[0].t_tid, 2, n);
			UT_ASSERT_EQ(
				PageAddItem(current_page.data, (Item)tuple, sizeof(tuple), n, false, false), n);
		}
		content_locked = true;
	}
	((PageHeader)current_page.data)->pd_block_scn = 77;
	before_page = current_page;
	BufferBlocks = current_page.data;
}
static void
check_version(void)
{
	UT_ASSERT_EQ(edges, 1);
	UT_ASSERT_EQ(edge.before_kind, RF_PAGE_STATE_PRESENT);
	UT_ASSERT_EQ(edge.before.mutation_token, 77);
	UT_ASSERT_EQ(edge_token, 201);
	UT_ASSERT_EQ(edge.block_id, 0);
	UT_ASSERT(memcmp(edge.before.segment_incarnation, space_identity.incarnation, 16) == 0);
	UT_ASSERT_EQ(((PageHeader)current_page.data)->pd_block_scn, 201);
	UT_ASSERT_EQ(((PageHeader)wal_image.data)->pd_block_scn, 201);
	UT_ASSERT_EQ(PageGetLSN(current_page.data), 0x9000);
	UT_ASSERT_EQ(inserts, 1);
	UT_ASSERT_EQ(CritSectionCount, 0);
}
UT_TEST(test_meta_cleanup_publishes_exact_version)
{
	reset(XLOG_BTREE_META_CLEANUP, true);
	run_meta(&relation_data, 3);
	UT_ASSERT_EQ(BTPageGetMeta(current_page.data)->btm_last_cleanup_num_delpages, 3);
	check_version();
	UT_ASSERT_EQ(identity_reads, 1);
	UT_ASSERT_EQ(releases, 1);
}
UT_TEST(test_vacuum_publishes_exact_version)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_VACUUM, true);
	run_vacuum(&relation_data, 1, &remove, 1, NULL, 0, &space_identity);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 2);
	UT_ASSERT_EQ(BTPageGetOpaque(current_page.data)->btpo_cycleid, 0);
	check_version();
}
UT_TEST(test_delete_publishes_exact_version_preserves_cycle)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, true);
	run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 2);
	UT_ASSERT_EQ(BTPageGetOpaque(current_page.data)->btpo_cycleid, 9);
	check_version();
}
UT_TEST(test_dedup_restoration_preserves_before_then_result)
{
	IndexTuple item;
	reset(XLOG_BTREE_DEDUP, true);
	item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
	run_dedup(&relation_data, 1, item, 16, true, &space_identity);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 1);
	item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
	UT_ASSERT_EQ(BTreeTupleGetNPosting(item), 3);
	check_version();
}

static void
run_kind(uint8 info, const ClusterSpaceIdentity *identity)
{
	OffsetNumber remove = 2;
	IndexTuple item;

	if (info == XLOG_BTREE_META_CLEANUP)
		run_meta(&relation_data, 3);
	else if (info == XLOG_BTREE_VACUUM)
		run_vacuum(&relation_data, 1, &remove, 1, NULL, 0, identity);
	else if (info == XLOG_BTREE_DELETE)
		run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, identity);
	else {
		item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
		run_dedup(&relation_data, 1, item, 16, true, identity);
	}
}

UT_TEST(test_bad_identity_or_page_never_changes_bytes)
{
	const uint8 kinds[]
		= { XLOG_BTREE_META_CLEANUP, XLOG_BTREE_VACUUM, XLOG_BTREE_DELETE, XLOG_BTREE_DEDUP };

	for (int k = 0; k < lengthof(kinds); k++) {
		for (int variant = 0; variant < 7; variant++) {
			PGAlignedBlock before;
			reset(kinds[k], true);
			switch (variant) {
			case 0:
				space_identity.key.database_incarnation++;
				break;
			case 1:
				memset(space_identity.incarnation, 0, 16);
				break;
			case 2:
				space_identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
				break;
			case 3:
				space_identity.key.locator.relNumber++;
				break;
			case 4:
				((PageHeader)current_page.data)->pd_block_scn = 0;
				break;
			case 5:
				((PageHeader)current_page.data)->pd_flags |= PD_SPACE_METADATA;
				break;
			case 6:
				((PageHeader)current_page.data)->pd_flags |= PD_UNDO_SEG_HEADER;
				break;
			}
			before = current_page;
			expecting_error = true;
			if (setjmp(error_jump) == 0) {
				run_kind(kinds[k], &space_identity);
				UT_ASSERT(false);
			}
			expecting_error = false;
			UT_ASSERT(memcmp(before.data, current_page.data, BLCKSZ) == 0);
			UT_ASSERT_EQ(edges + inserts + dirties, 0);
			UT_ASSERT_EQ(CritSectionCount, 0);
			UT_ASSERT_EQ(next_token, 200);
		}
	}
}
UT_TEST(test_nonshared_keeps_native_behavior)
{
	const uint8 kinds[]
		= { XLOG_BTREE_META_CLEANUP, XLOG_BTREE_VACUUM, XLOG_BTREE_DELETE, XLOG_BTREE_DEDUP };
	for (int k = 0; k < lengthof(kinds); k++) {
		reset(kinds[k], false);
		run_kind(kinds[k], NULL);
		UT_ASSERT_EQ(edges + identity_reads, 0);
		UT_ASSERT_EQ(inserts, 1);
		UT_ASSERT_EQ(next_token, 200);
		UT_ASSERT_EQ(CritSectionCount, 0);
	}
}
UT_TEST(test_noop_allocates_no_token_or_wal)
{
	IndexTuple item;
	reset(XLOG_BTREE_META_CLEANUP, true);
	run_meta(&relation_data, 0);
	UT_ASSERT(memcmp(before_page.data, current_page.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(edges + inserts + dirties, 0);
	UT_ASSERT_EQ(next_token, 200);

	reset(XLOG_BTREE_DEDUP, true);
	for (int n = 1; n <= 3; n++) {
		item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, n));
		*(uint64 *)((char *)item + sizeof(IndexTupleData)) = n;
	}
	before_page = current_page;
	item = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
	run_dedup(&relation_data, 1, item, 16, true, &space_identity);
	UT_ASSERT(memcmp(before_page.data, current_page.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(edges + inserts + dirties, 0);
	UT_ASSERT_EQ(next_token, 200);
}
UT_TEST(test_posting_updates_keep_native_tid_and_wal_semantics)
{
	const uint8 kinds[] = { XLOG_BTREE_VACUUM, XLOG_BTREE_DELETE };
	for (int k = 0; k < lengthof(kinds); k++) {
		ItemPointerData tids[3];
		IndexTupleData base[2];
		IndexTuple posting, remaining;
		BTVacuumPosting update;

		reset(kinds[k], true);
		memset(base, 0, sizeof(base));
		base[0].t_info = sizeof(base);
		for (int n = 0; n < 3; n++)
			ItemPointerSet(&tids[n], 2, n + 1);
		posting = _bt_form_posting(&base[0], tids, 3);
		PageInit(current_page.data, BLCKSZ, sizeof(BTPageOpaqueData));
		BTPageGetOpaque(current_page.data)->btpo_flags = BTP_LEAF;
		UT_ASSERT_EQ(
			PageAddItem(current_page.data, (Item)posting, IndexTupleSize(posting), 1, false, false),
			1);
		pfree(posting);
		((PageHeader)current_page.data)->pd_block_scn = 77;
		before_page = current_page;
		update = palloc0(sizeof(BTVacuumPostingData) + sizeof(uint16));
		update->itup
			= (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
		update->updatedoffset = 1;
		update->ndeletedtids = 1;
		update->deletetids[0] = 1;
		if (k == 0)
			run_vacuum(&relation_data, 1, NULL, 0, &update, 1, &space_identity);
		else
			run_delete(&relation_data, 1, 23, false, NULL, 0, &update, 1, &space_identity);
		remaining = (IndexTuple)PageGetItem(current_page.data, PageGetItemId(current_page.data, 1));
		UT_ASSERT_EQ(BTreeTupleGetNPosting(remaining), 2);
		UT_ASSERT_EQ(ItemPointerGetOffsetNumber(BTreeTupleGetPostingN(remaining, 0)), 1);
		UT_ASSERT_EQ(ItemPointerGetOffsetNumber(BTreeTupleGetPostingN(remaining, 1)), 3);
		check_version();
		pfree(update);
	}
}
UT_TEST(test_vacuum_cycle_hint_publishes_exact_image)
{
	reset(XLOG_FPI_FOR_HINT, true);
	run_cycle(9, &space_identity);
	check_version();
	UT_ASSERT_EQ(BTPageGetOpaque(current_page.data)->btpo_cycleid, 0);
	UT_ASSERT_EQ(hints, 0);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 3);
}
UT_TEST(test_vacuum_cycle_hint_native_and_unchanged)
{
	reset(XLOG_FPI_FOR_HINT, false);
	run_cycle(9, NULL);
	UT_ASSERT_EQ(BTPageGetOpaque(current_page.data)->btpo_cycleid, 0);
	UT_ASSERT_EQ(hints, 1);
	UT_ASSERT_EQ(inserts + dirties + edges, 0);
	UT_ASSERT_EQ(next_token, 200);
	for (int cycleid = 0; cycleid < 9; cycleid++) {
		reset(XLOG_FPI_FOR_HINT, true);
		run_cycle(cycleid, NULL);
		UT_ASSERT_EQ(inserts + dirties + edges + hints, 0);
		UT_ASSERT_EQ(next_token, 200);
		UT_ASSERT(memcmp(current_page.data, before_page.data, BLCKSZ) == 0);
	}
}
UT_TEST(test_vacuum_cycle_hint_identity_precedes_mutation)
{
	reset(XLOG_FPI_FOR_HINT, true);
	space_identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	expecting_error = true;
	if (setjmp(error_jump) == 0) {
		run_cycle(9, &space_identity);
		UT_ASSERT(false);
	}
	expecting_error = false;
	UT_ASSERT_EQ(inserts + dirties + edges + hints + CritSectionCount, 0);
	UT_ASSERT_EQ(next_token, 200);
	UT_ASSERT(memcmp(current_page.data, before_page.data, BLCKSZ) == 0);
}
UT_TEST(test_unique_hint_versions_x_and_preserves_neighbor_read_image)
{
	reset(XLOG_FPI_FOR_HINT, true);
	run_unique_hint(false);
	check_version();
	UT_ASSERT(ItemIdIsDead(PageGetItemId(current_page.data, 1)));
	UT_ASSERT_EQ(hints, 0);
	reset(XLOG_FPI_FOR_HINT, true);
	run_unique_hint(true);
	UT_ASSERT(memcmp(before_page.data, current_page.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(hints + inserts + edges + dirties, 0);
	reset(XLOG_FPI_FOR_HINT, false);
	run_unique_hint(true);
	UT_ASSERT(ItemIdIsDead(PageGetItemId(current_page.data, 1)));
	UT_ASSERT_EQ(hints, 1);
	UT_ASSERT_EQ(inserts + edges + dirties, 0);
}
UT_TEST(test_read_scan_hint_clears_scan_state_without_shared_mutation)
{
	for (int shared = 0; shared < 2; shared++) {
		IndexScanDescData scan = { 0 };
		BTScanOpaque so = calloc(1, sizeof(BTScanOpaqueData));
		int killed = 0;
		reset(XLOG_FPI_FOR_HINT, shared);
		content_locked = false;
		scan.indexRelation = &relation_data;
		scan.opaque = so;
		so->currPos.buf = 1;
		so->currPos.currPage = 7;
		so->currPos.firstItem = so->currPos.lastItem = 0;
		so->currPos.items[0].indexOffset = 1;
		ItemPointerSet(&so->currPos.items[0].heapTid, 2, 1);
		so->numKilled = 1;
		so->killedItems = &killed;
		_bt_killitems(&scan);
		UT_ASSERT_EQ(so->numKilled, 0);
		UT_ASSERT(!content_locked);
		UT_ASSERT_EQ(hints, shared ? 0 : 1);
		UT_ASSERT_EQ(inserts + edges + dirties, 0);
		if (shared)
			UT_ASSERT(memcmp(before_page.data, current_page.data, BLCKSZ) == 0);
		else
			UT_ASSERT(ItemIdIsDead(PageGetItemId(current_page.data, 1)));
		free(so);
	}
}
UT_TEST(test_delete_trace_off_keeps_native_change_quiet)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, true);
	run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
	check_version();
	UT_ASSERT_EQ(trace_events, 0);
}

UT_TEST(test_delete_trace_on_binds_actual_tag_old_heap_tid_and_wal)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, true);
	cluster_trace_normal_stop = true;
	/* Controlled descriptor projection: ensure the logger does not guess rd_locator. */
	trace_descriptors[0].bufferdesc.tag.relNumber = 901;
	ItemIdMarkDead(PageGetItemId(current_page.data, 2));
	before_page = current_page;
	run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
	check_version();
	UT_ASSERT_EQ(trace_events, 2);
	UT_ASSERT(strstr(trace_log, "event=delete.applied") != NULL);
	UT_ASSERT(strstr(trace_log, "actual_tag=1663/5/901/0/0") != NULL);
	UT_ASSERT(strstr(trace_log, "requested_locator=1663/5/900") != NULL);
	UT_ASSERT(strstr(trace_log, "before_maxoff=3 after_maxoff=2") != NULL);
	UT_ASSERT(strstr(trace_log, "before_scn=77 after_scn=201") != NULL);
	UT_ASSERT(strstr(trace_log, "after_lsn=36864") != NULL);
	UT_ASSERT(strstr(trace_log, "conflict_horizon_known=1 conflict_horizon=23") != NULL);
	UT_ASSERT(strstr(trace_log, "ndeleted=1 nupdated=0 captured=1 omitted=0") != NULL);
	UT_ASSERT(strstr(trace_log, "old_index_offset=2 change=delete") != NULL);
	UT_ASSERT(strstr(trace_log, "lp=3") != NULL);
	UT_ASSERT(strstr(trace_log, "heap_tid_known=1 heap_tid=2/2") != NULL);
	UT_ASSERT(strstr(trace_log, "new_offset_mapping_known=0") != NULL);
	UT_ASSERT(strstr(trace_log, "caller_index_lock_retained=1") != NULL);
	UT_ASSERT(strstr(trace_log, "authoritative=0 wal_flush_known=0") != NULL);
	UT_ASSERT(!unsafe_log);
	UT_ASSERT(content_locked);
}

UT_TEST(test_vacuum_trace_uses_original_native_result)
{
	OffsetNumber remove = 1;
	reset(XLOG_BTREE_VACUUM, true);
	cluster_trace_normal_stop = true;
	run_vacuum(&relation_data, 1, &remove, 1, NULL, 0, &space_identity);
	check_version();
	UT_ASSERT_EQ(trace_events, 2);
	UT_ASSERT(strstr(trace_log, "event=vacuum.applied") != NULL);
	UT_ASSERT(strstr(trace_log, "conflict_horizon_known=0 conflict_horizon=0") != NULL);
	UT_ASSERT(strstr(trace_log, "heap_tid_known=1 heap_tid=2/1") != NULL);
	UT_ASSERT_EQ(BTPageGetOpaque(current_page.data)->btpo_cycleid, 0);
	UT_ASSERT(!unsafe_log);
}

UT_TEST(test_posting_trace_maps_removed_positions_from_owned_before_image)
{
	for (int k = 0; k < 2; k++) {
		ItemPointerData tids[3];
		IndexTupleData base[2] = {0};
		IndexTuple posting, remaining;
		BTVacuumPosting update;
		reset(k == 0 ? XLOG_BTREE_DELETE : XLOG_BTREE_VACUUM, true);
		cluster_trace_normal_stop = true;
		base[0].t_info = sizeof(base);
		for (int i = 0; i < 3; i++)
			ItemPointerSet(&tids[i], 2, i + 1);
		posting = _bt_form_posting(base, tids, 3);
		PageInit(current_page.data, BLCKSZ, sizeof(BTPageOpaqueData));
		BTPageGetOpaque(current_page.data)->btpo_flags = BTP_LEAF;
		PageAddItem(current_page.data, (Item)posting, IndexTupleSize(posting),
					1, false, false);
		pfree(posting);
		((PageHeader)current_page.data)->pd_block_scn = 77;
		before_page = current_page;
		update = palloc0(sizeof(BTVacuumPostingData) + sizeof(uint16));
		update->itup = (IndexTuple)PageGetItem(current_page.data,
											 PageGetItemId(current_page.data, 1));
		update->updatedoffset = 1;
		update->ndeletedtids = 1;
		update->deletetids[0] = 1;
		if (k == 0)
			run_delete(&relation_data, 1, 23, false, NULL, 0, &update, 1, &space_identity);
		else
			run_vacuum(&relation_data, 1, NULL, 0, &update, 1, &space_identity);
		remaining = (IndexTuple)PageGetItem(current_page.data,
										  PageGetItemId(current_page.data, 1));
		UT_ASSERT_EQ(BTreeTupleGetNPosting(remaining), 2);
		UT_ASSERT_EQ(ItemPointerGetOffsetNumber(BTreeTupleGetPostingN(remaining, 1)), 3);
		check_version();
		UT_ASSERT_EQ(trace_events, 2);
		UT_ASSERT(strstr(trace_log, "old_index_offset=1 change=posting_update") != NULL);
		UT_ASSERT(strstr(trace_log, "posting=1 posting_shape_known=1 posting_count=3") != NULL);
		UT_ASSERT(strstr(trace_log, "removed_count=1 positions_captured=1 positions_omitted=0") != NULL);
		UT_ASSERT(strstr(trace_log, "removed={1:2/2}") != NULL);
		UT_ASSERT(!unsafe_log);
		pfree(update);
	}
}

UT_TEST(test_delete_trace_nonshared_remains_quiet)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, false);
	cluster_trace_normal_stop = true;
	run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, NULL);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 2);
	UT_ASSERT_EQ(inserts, 1);
	UT_ASSERT_EQ(edges, 0);
	UT_ASSERT_EQ(trace_events, 0);
}

UT_TEST(test_delete_trace_critical_gap_is_reported_by_next_event)
{
	for (int k = 0; k < 2; k++) {
		OffsetNumber remove = 2;
#ifdef BT_DELETE_TRACE_PRESENT
		BtDeleteTrace captured;
#endif
		reset(XLOG_BTREE_DELETE, true);
		cluster_trace_normal_stop = true;
		if (k == 0) {
#ifdef BT_DELETE_TRACE_PRESENT
			_bt_delete_trace_capture(&captured, &relation_data, 1, current_page.data,
									 true, &space_identity, &remove, 1, NULL, 0);
#endif
			/* The native producer requires a noncritical entry. Test only
			 * the real logger's critical refusal after a normal mutation. */
			cluster_trace_normal_stop = false;
		}
		run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
		if (k == 0) {
			CritSectionCount = 1;
#ifdef BT_DELETE_TRACE_PRESENT
			_bt_delete_trace_emit("delete.applied", &captured, current_page.data,
								  true, true, 23);
#endif
		}
		CritSectionCount = 0;
		if (k == 0)
			UT_ASSERT_EQ(trace_events, 0);
		else {
			UT_ASSERT_EQ(trace_events, 2);
			UT_ASSERT(strstr(trace_log, "trace_critical_skipped=1") != NULL);
		}
		UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 2);
		UT_ASSERT(!unsafe_log);
	}
}

UT_TEST(test_delete_trace_log_error_is_after_native_wal_and_temporary_cleanup)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, true);
	cluster_trace_normal_stop = log_throws = expecting_error = true;
	if (setjmp(error_jump) == 0) {
		run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
		UT_ASSERT(false);
	}
	expecting_error = log_throws = false;
	check_version();
	UT_ASSERT_EQ(trace_events, 1);
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 2);
	UT_ASSERT(content_locked); /* Caller ownership was not silently released. */
	UT_ASSERT(!unsafe_log);
}

UT_TEST(test_delete_trace_cap_retains_actual_full_mutation)
{
	IndexTupleData tuple[2] = {0};
	OffsetNumber remove[35];
	reset(XLOG_BTREE_DELETE, true);
	cluster_trace_normal_stop = true;
	PageInit(current_page.data, BLCKSZ, sizeof(BTPageOpaqueData));
	BTPageGetOpaque(current_page.data)->btpo_flags = BTP_LEAF;
	tuple[0].t_info = sizeof(tuple);
	for (int i = 1; i <= 40; i++) {
		ItemPointerSet(&tuple[0].t_tid, 2, i);
		UT_ASSERT_EQ(PageAddItem(current_page.data, (Item)tuple, sizeof(tuple),
								i, false, false), i);
	}
	((PageHeader)current_page.data)->pd_block_scn = 77;
	before_page = current_page;
	for (int i = 0; i < 35; i++)
		remove[i] = i + 1;
	run_delete(&relation_data, 1, 23, false, remove, 35, NULL, 0, &space_identity);
	check_version();
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(current_page.data), 5);
	UT_ASSERT_EQ(trace_events, 33);
	UT_ASSERT(strstr(trace_log, "ndeleted=35 nupdated=0 captured=32 omitted=3") != NULL);
	UT_ASSERT(!unsafe_log);
}

UT_TEST(test_delete_trace_identity_error_does_not_emit_applied)
{
	OffsetNumber remove = 2;
	reset(XLOG_BTREE_DELETE, true);
	cluster_trace_normal_stop = expecting_error = true;
	space_identity.key.locator.relNumber++;
	if (setjmp(error_jump) == 0) {
		run_delete(&relation_data, 1, 23, false, &remove, 1, NULL, 0, &space_identity);
		UT_ASSERT(false);
	}
	expecting_error = false;
	UT_ASSERT_EQ(trace_events, 0);
	UT_ASSERT_EQ(inserts, 0);
	UT_ASSERT_EQ(memcmp(current_page.data, before_page.data, BLCKSZ), 0);
}

int
main(void)
{
	UT_PLAN(22);
	UT_RUN(test_delete_trace_off_keeps_native_change_quiet);
	UT_RUN(test_delete_trace_on_binds_actual_tag_old_heap_tid_and_wal);
	UT_RUN(test_vacuum_trace_uses_original_native_result);
	UT_RUN(test_posting_trace_maps_removed_positions_from_owned_before_image);
	UT_RUN(test_delete_trace_nonshared_remains_quiet);
	UT_RUN(test_delete_trace_critical_gap_is_reported_by_next_event);
	UT_RUN(test_delete_trace_log_error_is_after_native_wal_and_temporary_cleanup);
	UT_RUN(test_delete_trace_cap_retains_actual_full_mutation);
	UT_RUN(test_delete_trace_identity_error_does_not_emit_applied);
	UT_RUN(test_meta_cleanup_publishes_exact_version);
	UT_RUN(test_vacuum_publishes_exact_version);
	UT_RUN(test_delete_publishes_exact_version_preserves_cycle);
	UT_RUN(test_dedup_restoration_preserves_before_then_result);
	UT_RUN(test_bad_identity_or_page_never_changes_bytes);
	UT_RUN(test_nonshared_keeps_native_behavior);
	UT_RUN(test_noop_allocates_no_token_or_wal);
	UT_RUN(test_posting_updates_keep_native_tid_and_wal_semantics);
	UT_RUN(test_vacuum_cycle_hint_publishes_exact_image);
	UT_RUN(test_vacuum_cycle_hint_native_and_unchanged);
	UT_RUN(test_vacuum_cycle_hint_identity_precedes_mutation);
	UT_RUN(test_unique_hint_versions_x_and_preserves_neighbor_read_image);
	UT_RUN(test_read_scan_hint_clears_scan_state_without_shared_mutation);
	UT_DONE();
	return ut_failed_count != 0;
}

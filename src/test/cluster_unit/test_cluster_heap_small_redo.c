/*-------------------------------------------------------------------------
 *
 * test_cluster_heap_small_redo.c
 *    Detached small-record/maintenance replay versus native heap redo.
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_heap_small_redo.c
 *
 * NOTES
 *    Decoded record fixtures, actual native redo bodies and actual ITL/page
 *    helpers. Buffer and VM I/O are explicit boundaries. Does not prove a
 *    whole-record VM install, namespace admission or live recovery.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/heapam.h"
#include "access/heapam_xlog.h"
#include "access/htup_details.h"
#include "access/xlog.h"
#include "access/visibilitymap.h"
#include "access/xlogutils.h"
#include "cluster/cluster_block_apply.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_itl.h"
#include "cluster/cluster_page_online_plan.h"
#include "cluster/cluster_page_wal.h"
#include "storage/checksum.h"
#include "cluster/cluster_uba.h"
#include "cluster/storage/cluster_smgr.h"
#include "storage/bufmgr.h"
#include "storage/freespace.h"
#include "storage/standby.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();
bool cluster_enabled = true, cluster_shared_config = true, wal_log_hints;
int cluster_node_id, NBuffers = 2, NLocBuffer;
char *BufferBlocks;
Block *LocalBufferBlockPointers;
bool cluster_recmerge_window_active, cluster_recmerge_apply_foreign;
HotStandbyState standbyState = STANDBY_DISABLED;
uint64 cluster_recmerge_window_scn, cluster_recmerge_window_own_lsn;
static PGAlignedBlock native_pages[2], detached_page, original, main_data, vm_result;
#define native_page (native_pages[0])
static XLogReaderState reader;
static DecodedXLogRecord *decoded;
static unsigned dirties, releases, vm_calls;
static bool locked;
static bool checksums;
static unsigned skip_mask, restored_mask, data_reads[2];
static bool buffer_locked[2];
static const BlockNumber block_number = 17;
static char inplace_data[8] = "newvalue";

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	printf("# unexpected %s %s:%d\n", condition, file, line);
	abort();
}

XLogRedoAction
XLogReadBufferForRedo(XLogReaderState *record, uint8 id, Buffer *buffer)
{
	UT_ASSERT(record == &reader && id < 2 && !buffer_locked[id]);
	if (skip_mask & (1U << id)) {
		*buffer = InvalidBuffer;
		return BLK_NOTFOUND;
	}
	data_reads[id]++;
	buffer_locked[id] = true;
	locked = true;
	*buffer = id + 1;
	return (restored_mask & (1U << id)) ? BLK_RESTORED : BLK_NEEDS_REDO;
}
Buffer
XLogInitBufferForRedo(XLogReaderState *record, uint8 id)
{
	Buffer buffer;
	(void)XLogReadBufferForRedo(record, id, &buffer);
	return buffer;
}
XLogRedoAction
XLogReadBufferForRedoExtended(XLogReaderState *record, uint8 id, ReadBufferMode mode, bool cleanup,
							  Buffer *buffer)
{
	if ((XLogRecGetRmid(record) == RM_HEAP2_ID)
		&& (XLogRecGetInfo(record) & XLOG_HEAP_OPMASK) == XLOG_HEAP2_VISIBLE) {
		/* VM bytes have a separate real implementation test. */
		UT_ASSERT(id == 0 && mode == RBM_ZERO_ON_ERROR && !cleanup && !locked);
		*buffer = InvalidBuffer;
		return BLK_DONE;
	}
	UT_ASSERT(mode == RBM_NORMAL || mode == RBM_ZERO_AND_LOCK);
	UT_ASSERT_EQ(cleanup, (XLogRecGetInfo(record) & XLOG_HEAP_OPMASK) == XLOG_HEAP2_PRUNE);
	return XLogReadBufferForRedo(record, id, buffer);
}
void
ResolveRecoveryConflictWithSnapshot(TransactionId xid, bool catalog, RelFileLocator locator)
{
	(void)xid;
	(void)catalog;
	(void)locator;
	abort();
}
void
XLogRecordPageWithFreeSpace(RelFileLocator locator, BlockNumber block, Size space)
{
	UT_ASSERT(locator.relNumber == 900 && (block == block_number || block == block_number + 1)
			  && !locked);
	UT_ASSERT(space <= BLCKSZ);
}
BlockNumber
BufferGetBlockNumber(Buffer buffer)
{
	UT_ASSERT(buffer >= 1 && buffer <= 2 && buffer_locked[buffer - 1]);
	return block_number + buffer - 1;
}
void
MarkBufferDirty(Buffer buffer)
{
	UT_ASSERT(buffer >= 1 && buffer <= 2 && buffer_locked[buffer - 1]);
	dirties++;
}
void
UnlockReleaseBuffer(Buffer buffer)
{
	UT_ASSERT(buffer >= 1 && buffer <= 2 && buffer_locked[buffer - 1]);
	buffer_locked[buffer - 1] = false;
	locked = buffer_locked[0] || buffer_locked[1];
	releases++;
}
void
visibilitymap_clear_redo(XLogReaderState *record, RelFileLocator locator, BlockNumber block,
						 uint8 flags)
{
	UT_ASSERT(record == &reader && locator.relNumber == 900
			  && (block == block_number || block == block_number + 1));
	UT_ASSERT(flags == 0 || flags == VISIBILITYMAP_ALL_FROZEN || flags == VISIBILITYMAP_VALID_BITS);
	vm_calls++;
}
bool
DataChecksumsEnabled(void)
{
	return checksums;
}
/* Boundary only: exact VM image replay is tested by test_cluster_vm_redo. */
bool visibilitymap_set_versioned_redo(XLogReaderState *record, RelFileLocator locator,
									  BlockNumber block, uint8 flags);
bool
visibilitymap_set_versioned_redo(XLogReaderState *record, RelFileLocator locator, BlockNumber block,
								 uint8 flags)
{
	UT_ASSERT(record == &reader && locator.relNumber == 900 && block == block_number + 1);
	UT_ASSERT(!locked && (flags & VISIBILITYMAP_ALL_VISIBLE));
	vm_calls++;
	return cluster_shared_config;
}
void
LockBuffer(Buffer buffer, int mode)
{
	(void)buffer;
	(void)mode;
	abort();
}
void
ReleaseBuffer(Buffer buffer)
{
	(void)buffer;
	abort();
}
Relation
CreateFakeRelcacheEntry(RelFileLocator locator)
{
	(void)locator;
	abort();
}
void
FreeFakeRelcacheEntry(Relation rel)
{
	(void)rel;
	abort();
}
void
visibilitymap_pin(Relation rel, BlockNumber block, Buffer *buffer)
{
	(void)rel;
	(void)block;
	(void)buffer;
	abort();
}
void
visibilitymap_set(Relation rel, BlockNumber block, Buffer heapbuf, XLogRecPtr lsn, Buffer vmbuf,
				  TransactionId cutoff, uint8 flags, const struct ClusterSpaceIdentity *identity)
{
	(void)rel;
	(void)block;
	(void)heapbuf;
	(void)lsn;
	(void)vmbuf;
	(void)cutoff;
	(void)flags;
	(void)identity;
	abort();
}
int
cluster_smgr_which_for(RelFileLocator locator, BackendId backend)
{
	UT_ASSERT(locator.relNumber == 900 && backend == InvalidBackendId);
	return cluster_shared_config ? 1 : 0;
}

#include "test_cluster_heap_visible_preflight.inc"
#include "test_cluster_heap_small_scn.inc"
#include "test_cluster_heap_small_native.inc"
static void page_verify_redirects(Page page);
#include "test_cluster_heap_prune_helpers.inc"
#include "test_cluster_heap_maintenance_native.inc"

static HeapTupleHeader
tuple_at(Page page)
{
	return (HeapTupleHeader)PageGetItem(page, PageGetItemId(page, 1));
}

static void
reset(uint8 rmid, uint8 opcode, int itl_format)
{
	PGAlignedBlock tuple;
	HeapTupleHeader htup = (HeapTupleHeader)tuple.data;
	DecodedBkpBlock *block;
	xl_heap_lock rec;
	Size base_size;
	free(decoded);
	decoded = calloc(1, offsetof(DecodedXLogRecord, blocks) + sizeof(DecodedBkpBlock));
	memset(&reader, 0, sizeof(reader));
	memset(&main_data, 0, sizeof(main_data));
	memset(&tuple, 0, sizeof(tuple));
	reader.record = decoded;
	reader.EndRecPtr = 800;
	decoded->header.xl_rmid = rmid;
	decoded->header.xl_info = opcode;
	decoded->header.xl_xid = 200;
	decoded->max_block_id = 0;
	decoded->main_data = main_data.data;
	block = &decoded->blocks[0];
	block->in_use = true;
	block->rlocator = (RelFileLocator){ 1663, 5, 900 };
	block->forknum = MAIN_FORKNUM;
	block->blkno = block_number;
	if (itl_format >= 0)
		PageInitHeapPage(original.data, BLCKSZ, 0);
	else
		PageInit(original.data, BLCKSZ, 0);
	((PageHeader)original.data)->pd_block_scn = 100;
	htup->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	htup->t_infomask = HEAP_XMAX_EXCL_LOCK | HEAP_XMAX_COMMITTED | HEAP_COMBOCID;
	htup->t_infomask2 = HEAP_HOT_UPDATED | HEAP_KEYS_UPDATED | 1;
	ClusterHeapTupleHeaderInitItlSlot(htup);
	HeapTupleHeaderSetXmin(htup, 100);
	HeapTupleHeaderSetXmax(htup, 150);
	HeapTupleHeaderSetCmax(htup, 99, true);
	ItemPointerSet(&htup->t_ctid, 19, 3);
	memcpy(tuple.data + htup->t_hoff, "oldvalue", 8);
	if (PageAddItem(original.data, (Item)tuple.data, htup->t_hoff + 8, 1, false, true) != 1)
		abort();
	memset(&rec, 0, sizeof(rec));
	rec.xmax = 200;
	rec.offnum = 1;
	rec.infobits_set = XLHL_XMAX_KEYSHR_LOCK | XLHL_XMAX_LOCK_ONLY;
	if (rmid == RM_HEAP_ID && (opcode == XLOG_HEAP_CONFIRM || opcode == XLOG_HEAP_INPLACE)) {
		OffsetNumber offset = 1;
		memcpy(main_data.data, &offset, sizeof(offset));
		base_size = sizeof(offset);
		if (opcode == XLOG_HEAP_INPLACE) {
			block->has_data = true;
			block->data = inplace_data;
			block->data_len = sizeof(inplace_data);
		}
	} else {
		base_size = SizeOfHeapLock;
		rec.flags = XLH_LOCK_ALL_FROZEN_CLEARED;
		if (itl_format >= 0)
			rec.flags |= XLH_LOCK_ITL_DELTA;
		memcpy(main_data.data, &rec, base_size);
	}
	decoded->main_data_len = base_size;
	if (itl_format >= 0) {
		xl_heap_itl_delta_block header;
		xl_heap_itl_delta_v2 delta;
		xl_heap_itl_delta_v3 short_delta;
		Size size;
		memset(&header, 0, sizeof(header));
		memset(&delta, 0, sizeof(delta));
		memset(&short_delta, 0, sizeof(short_delta));
		header.ndeltas = 1;
		header.format_version = itl_format;
		delta.slot_idx = short_delta.slot_idx = 2;
		delta.flags_after = short_delta.flags_after = ITL_FLAG_LOCK_ONLY_ACTIVE;
		delta.xid = short_delta.xid = 200;
		delta.write_scn = short_delta.write_scn = 400;
		delta.undo_segment_head = short_delta.undo_segment_head = uba_encode(1, 3, 4, 5);
		memcpy(main_data.data + base_size, &header, offsetof(xl_heap_itl_delta_block, deltas));
		base_size += offsetof(xl_heap_itl_delta_block, deltas);
		size = itl_format == 0	 ? sizeof(xl_heap_itl_delta)
			   : itl_format == 1 ? sizeof(delta)
								 : sizeof(short_delta);
		memcpy(main_data.data + base_size, itl_format < 2 ? (char *)&delta : (char *)&short_delta,
			   size);
		decoded->main_data_len = base_size + size;
	}
	native_page = detached_page = original;
	BufferBlocks = native_page.data;
	dirties = releases = vm_calls = skip_mask = restored_mask = 0;
	memset(data_reads, 0, sizeof(data_reads));
	locked = false;
	memset(buffer_locked, 0, sizeof(buffer_locked));
}

static void
compare_native(void (*native)(XLogReaderState *))
{
	ClusterBlkApplyResult result;
	native(&reader);
	result = cluster_block_apply_one(&reader, 0, detached_page.data);
	UT_ASSERT_EQ(result, CLUSTER_BLKAPPLY_OK);
	if (result == CLUSTER_BLKAPPLY_OK)
		UT_ASSERT(memcmp(native_page.data, detached_page.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(dirties, 1);
	UT_ASSERT_EQ(releases, 1);
	UT_ASSERT(!locked);
}

UT_TEST(test_confirm_and_inplace_match_native)
{
	for (int shared = 0; shared < 2; shared++) {
		cluster_shared_config = shared;
		reset(RM_HEAP_ID, XLOG_HEAP_CONFIRM, -1);
		HeapTupleHeaderSetSpeculativeToken(tuple_at(original.data), 1234);
		native_page = detached_page = original;
		compare_native(heap_xlog_confirm);
		UT_ASSERT_EQ(ItemPointerGetBlockNumber(&tuple_at(native_page.data)->t_ctid), block_number);
		reset(RM_HEAP_ID, XLOG_HEAP_INPLACE, -1);
		compare_native(heap_xlog_inplace);
		UT_ASSERT(memcmp((char *)tuple_at(native_page.data) + tuple_at(native_page.data)->t_hoff,
						 inplace_data, sizeof(inplace_data))
				  == 0);
	}
}

UT_TEST(test_lock_and_updated_lock_match_native)
{
	for (int shared = 0; shared < 2; shared++)
		for (int updated = 0; updated < 2; updated++)
			for (int format = -1; format <= 3; format++)
				for (int lock_only = 0; lock_only < 2; lock_only++) {
					xl_heap_lock *rec;
					cluster_shared_config = shared;
					reset(updated ? RM_HEAP2_ID : RM_HEAP_ID,
						  updated ? XLOG_HEAP2_LOCK_UPDATED : XLOG_HEAP_LOCK, format);
					rec = (xl_heap_lock *)main_data.data;
					if (!lock_only)
						rec->infobits_set
							= XLHL_XMAX_IS_MULTI | XLHL_XMAX_EXCL_LOCK | XLHL_KEYS_UPDATED;
					compare_native(updated ? heap_xlog_lock_updated : heap_xlog_lock);
					UT_ASSERT_EQ(vm_calls, 1);
					if (format >= 0) {
						ClusterItlSlotData *slot = &ClusterPageGetItlSlots(native_page.data)[2];
						UT_ASSERT_EQ(slot->xid, 200);
						UT_ASSERT_EQ(slot->flags, ITL_FLAG_LOCK_ONLY_ACTIVE);
					}
				}
}

UT_TEST(test_zero_length_inplace_payload_matches_native)
{
	ItemId item;
	reset(RM_HEAP_ID, XLOG_HEAP_INPLACE, -1);
	item = PageGetItemId(original.data, 1);
	ItemIdSetNormal(item, ItemIdGetOffset(item), tuple_at(original.data)->t_hoff);
	decoded->blocks[0].data_len = 0;
	native_page = detached_page = original;
	compare_native(heap_xlog_inplace);
	/* Native reader may return NULL for an absent zero-length block payload. */
	detached_page = original;
	decoded->blocks[0].has_data = false;
	UT_ASSERT_EQ(cluster_block_apply_one(&reader, 0, detached_page.data), CLUSTER_BLKAPPLY_OK);
	UT_ASSERT(memcmp(native_page.data, detached_page.data, BLCKSZ) == 0);
}

UT_TEST(test_replaced_locker_refs_and_history_match_native)
{
	for (int format = 2; format <= 3; format++) {
		PGAlignedBlock tuple;
		HeapTupleHeader old = (HeapTupleHeader)tuple.data;
		ClusterItlSlotData *slot;
		reset(RM_HEAP_ID, XLOG_HEAP_LOCK, format);
		memcpy(tuple.data, tuple_at(original.data), tuple_at(original.data)->t_hoff + 8);
		old->t_infomask = HEAP_XMAX_LOCK_ONLY | HEAP_XMAX_KEYSHR_LOCK;
		UT_ASSERT_EQ(PageAddItem(original.data, (Item)old, old->t_hoff + 8, 2, false, true), 2);
		slot = &ClusterPageGetItlSlots(original.data)[2];
		slot->xid = 150;
		slot->flags = ITL_FLAG_LOCK_ONLY_COMMITTED;
		slot->wrap = 9;
		slot->write_scn = 50;
		slot->commit_scn = 60;
		native_page = detached_page = original;
		compare_native(heap_xlog_lock);
		old = (HeapTupleHeader)PageGetItem(native_page.data, PageGetItemId(native_page.data, 2));
		UT_ASSERT((old->t_infomask & HEAP_XMAX_INVALID) != 0);
		UT_ASSERT_EQ(ClusterPageGetItlSlots(native_page.data)[2].wrap, format == 3 ? 10 : 9);
	}
}

UT_TEST(test_bad_shapes_do_not_modify_output)
{
	for (int bad = 0; bad < 18; bad++) {
		PGAlignedBlock saved;
		ClusterBlkApplyResult result;
		reset(RM_HEAP_ID, XLOG_HEAP_INPLACE, -1);
		switch (bad) {
		case 0:
			decoded->main_data_len = 1;
			break;
		case 1:
			((xl_heap_inplace *)main_data.data)->offnum = 0;
			break;
		case 2:
			((xl_heap_inplace *)main_data.data)->offnum = 2;
			break;
		case 3:
			ItemIdSetDead(PageGetItemId(detached_page.data, 1));
			break;
		case 4:
			tuple_at(detached_page.data)->t_hoff = 200;
			break;
		case 5:
			decoded->blocks[0].data_len--;
			break;
		case 6:
			decoded->blocks[0].has_data = false;
			break;
		case 7:
			((PageHeader)detached_page.data)->pd_lower = BLCKSZ;
			break;
		case 8:
			decoded->blocks[0].forknum = VISIBILITYMAP_FORKNUM;
			break;
		case 9:
			decoded->header.xl_info |= XLOG_HEAP_INIT_PAGE;
			break;
		case 10:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			decoded->main_data_len--;
			break;
		case 11:
			reset(RM_HEAP2_ID, XLOG_HEAP2_LOCK_UPDATED, 3);
			((xl_heap_itl_delta_block *)(main_data.data + SizeOfHeapLock))->format_version = 100;
			break;
		case 12:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			((xl_heap_itl_delta_v3 *)(main_data.data + SizeOfHeapLock
									  + offsetof(xl_heap_itl_delta_block, deltas)))
				->undo_segment_head
				= uba_encode(1, 3, 4, 65535);
			break;
		case 13:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			((xl_heap_itl_delta_v3 *)(main_data.data + SizeOfHeapLock
									  + offsetof(xl_heap_itl_delta_block, deltas)))
				->slot_idx
				= 8;
			break;
		case 14:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			/* Invalid declared page size must not wrap the ITL-space check. */
			((PageHeader)detached_page.data)->pd_pagesize_version = 0;
			break;
		case 15:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			((PageHeader)detached_page.data)->pd_pagesize_version = 0;
			((PageHeader)detached_page.data)->pd_special = BLCKSZ - 8;
			break;
		case 16:
			reset(RM_HEAP_ID, XLOG_HEAP_LOCK, 3);
			((PageHeader)detached_page.data)->pd_special = BLCKSZ - 8;
			break;
		case 17:
			((PageHeader)detached_page.data)->pd_pagesize_version = BLCKSZ;
			break;
		}
		saved = detached_page;
		result = cluster_block_apply_one(&reader, 0, detached_page.data);
		UT_ASSERT(result == CLUSTER_BLKAPPLY_FAILED || result == CLUSTER_BLKAPPLY_UNSUPPORTED);
		UT_ASSERT(memcmp(saved.data, detached_page.data, BLCKSZ) == 0);
	}
}

static PGAlignedBlock maintenance_data;

static void
reset_insert(bool multi, bool init, int itl_format, uint8 flags)
{
	char delta[128];
	Size delta_size, main_size, cursor = 0;
	uint8 opcode = multi ? XLOG_HEAP2_MULTI_INSERT : XLOG_HEAP_INSERT;
	reset(multi ? RM_HEAP2_ID : RM_HEAP_ID, opcode | (init ? XLOG_HEAP_INIT_PAGE : 0), itl_format);
	delta_size = itl_format >= 0 ? decoded->main_data_len - SizeOfHeapLock : 0;
	if (delta_size != 0) {
		memcpy(delta, main_data.data + SizeOfHeapLock, delta_size);
		((xl_heap_itl_delta *)(delta + offsetof(xl_heap_itl_delta_block, deltas)))->flags_after
			= ITL_FLAG_ACTIVE;
		flags |= XLH_INSERT_ITL_DELTA;
	}
	memset(&main_data, 0, sizeof(main_data));
	memset(&maintenance_data, 0, sizeof(maintenance_data));
	if (multi) {
		xl_heap_multi_insert *rec = (xl_heap_multi_insert *)main_data.data;
		rec->flags = flags;
		rec->ntuples = 3;
		main_size = SizeOfHeapMultiInsert;
		if (!init) {
			for (unsigned i = 0; i < 3; i++)
				rec->offsets[i] = i + 2;
			main_size += 3 * sizeof(OffsetNumber);
		}
	} else {
		xl_heap_insert *rec = (xl_heap_insert *)main_data.data;
		rec->flags = flags;
		rec->offnum = init ? 1 : 2;
		main_size = SizeOfHeapInsert;
	}
	if (delta_size != 0)
		memcpy(main_data.data + main_size, delta, delta_size);
	decoded->main_data_len = main_size + delta_size;
	for (unsigned i = 0; i < (multi ? 3 : 1); i++) {
		uint8 hoff = MAXALIGN(SizeofHeapTupleHeader);
		Size payload = hoff - SizeofHeapTupleHeader + 5 + i;
		if (multi) {
			xl_multi_insert_tuple header;
			memset(&header, 0, sizeof(header));
			header.datalen = payload;
			header.t_hoff = hoff;
			header.t_infomask = HEAP_XMAX_INVALID;
			header.t_infomask2 = 1;
			cursor = SHORTALIGN(cursor);
			memcpy(maintenance_data.data + cursor, &header, SizeOfMultiInsertTuple);
			cursor += SizeOfMultiInsertTuple;
		} else {
			xl_heap_header header;
			memset(&header, 0, sizeof(header));
			header.t_hoff = hoff;
			header.t_infomask = HEAP_XMAX_INVALID;
			header.t_infomask2 = 1;
			memcpy(maintenance_data.data, &header, SizeOfHeapHeader);
			cursor = SizeOfHeapHeader;
		}
		memset(maintenance_data.data + cursor, 0xA0 + i, payload);
		cursor += payload;
	}
	decoded->blocks[0].has_data = true;
	decoded->blocks[0].data = maintenance_data.data;
	decoded->blocks[0].data_len = cursor;
	if (init) {
		decoded->blocks[0].flags |= BKPBLOCK_WILL_INIT;
		memset(&original, 0, sizeof(original));
	} else if (flags & XLH_INSERT_ALL_VISIBLE_CLEARED)
		PageSetAllVisible(original.data);
	native_page = detached_page = original;
}

UT_TEST(test_insert_variants_match_native)
{
	for (int shared = 0; shared < 2; shared++)
		for (int multi = 0; multi < 2; multi++)
			for (int init = 0; init < 2; init++)
				for (int format = -1; format <= 3; format++)
					for (int visible = 0; visible < (multi ? 3 : 2); visible++) {
						uint8 flags = visible == 1	 ? XLH_INSERT_ALL_VISIBLE_CLEARED
									  : visible == 2 ? XLH_INSERT_ALL_FROZEN_SET
													 : 0;
						cluster_shared_config = shared;
						reset_insert(multi, init, format, flags);
						compare_native(multi ? heap_xlog_multi_insert : heap_xlog_insert);
						UT_ASSERT_EQ(PageGetMaxOffsetNumber(native_page.data),
									 (init ? 0 : 1) + (multi ? 3 : 1));
					}
}

UT_TEST(test_delete_variants_match_native)
{
	for (int shared = 0; shared < 2; shared++)
		for (int format = -1; format <= 3; format++)
			for (int variant = 0; variant < 3; variant++) {
				xl_heap_delete *rec;
				cluster_shared_config = shared;
				/* DELETE and LOCK share their fixed native layout. */
				reset(RM_HEAP_ID, XLOG_HEAP_DELETE, format);
				rec = (xl_heap_delete *)main_data.data;
				rec->flags = XLH_DELETE_ALL_VISIBLE_CLEARED;
				if (variant == 1)
					rec->flags |= XLH_DELETE_IS_SUPER;
				if (variant == 2)
					rec->flags |= XLH_DELETE_IS_PARTITION_MOVE;
				if (format >= 0) {
					rec->flags |= XLH_DELETE_ITL_DELTA;
					((xl_heap_itl_delta *)(main_data.data + SizeOfHeapDelete
										   + offsetof(xl_heap_itl_delta_block, deltas)))
						->flags_after
						= ITL_FLAG_ACTIVE;
				}
				PageSetAllVisible(original.data);
				native_page = detached_page = original;
				compare_native(heap_xlog_delete);
				UT_ASSERT(!PageIsAllVisible(native_page.data));
			}
}

UT_TEST(test_insert_reuses_unused_pointer_and_delete_logical_trailer)
{
	reset_insert(false, false, 3, XLH_INSERT_IS_SPECULATIVE);
	((xl_heap_insert *)main_data.data)->offnum = 1;
	ItemIdSetUnused(PageGetItemId(original.data, 1));
	native_page = detached_page = original;
	compare_native(heap_xlog_insert);
	reset(RM_HEAP_ID, XLOG_HEAP_DELETE, -1);
	((xl_heap_delete *)main_data.data)->flags = XLH_DELETE_CONTAINS_OLD_KEY;
	memset(main_data.data + SizeOfHeapDelete, 0x33, 10);
	decoded->main_data_len += 10;
	compare_native(heap_xlog_delete);
}

UT_TEST(test_insert_delete_bad_shapes_do_not_modify_output)
{
	for (int bad = 0; bad < 18; bad++) {
		PGAlignedBlock saved;
		ClusterBlkApplyResult result;
		reset_insert(false, false, 3, 0);
		switch (bad) {
		case 0:
			decoded->main_data_len = 1;
			break;
		case 1:
			((xl_heap_insert *)main_data.data)->offnum = 0;
			break;
		case 2:
			((xl_heap_insert *)main_data.data)->offnum = 1;
			break;
		case 3:
			((xl_heap_itl_delta_block *)(main_data.data + SizeOfHeapInsert))->ndeltas = 0;
			break;
		case 4:
			((xl_heap_itl_delta_v3 *)(main_data.data + SizeOfHeapInsert
									  + offsetof(xl_heap_itl_delta_block, deltas)))
				->slot_idx
				= 8;
			break;
		case 5:
			((xl_heap_itl_delta_block *)(main_data.data + SizeOfHeapInsert))->format_version = 4;
			break;
		case 6:
			reset_insert(true, false, 3, 0);
			((xl_heap_multi_insert *)main_data.data)->ntuples = 65535;
			break;
		case 7:
			reset_insert(true, true, 3, 0);
			decoded->blocks[0].data_len--;
			break;
		case 8:
			reset_insert(true, false, 3, 0);
			((xl_heap_multi_insert *)main_data.data)->offsets[2] = 2;
			break;
		case 9:
			reset_insert(true, false, 3,
						 XLH_INSERT_ALL_FROZEN_SET | XLH_INSERT_ALL_VISIBLE_CLEARED);
			break;
		case 10:
			reset_insert(true, false, 3, 0);
			((xl_multi_insert_tuple *)maintenance_data.data)->datalen = 65535;
			break;
		case 11:
			reset_insert(true, false, 3, 0);
			decoded->blocks[0].data_len++;
			break;
		case 12:
			reset(RM_HEAP_ID, XLOG_HEAP_DELETE, -1);
			((xl_heap_delete *)main_data.data)->offnum = 0;
			break;
		case 13:
			reset(RM_HEAP_ID, XLOG_HEAP_DELETE, -1);
			decoded->main_data_len--;
			break;
		case 14:
			((xl_heap_header *)maintenance_data.data)->t_hoff = 255;
			break;
		case 15:
			decoded->blocks[0].flags |= BKPBLOCK_WILL_INIT;
			break;
		case 16:
			reset_insert(true, true, 3, 0);
			decoded->blocks[0].flags &= ~BKPBLOCK_WILL_INIT;
			break;
		case 17:
			decoded->main_data_len++;
			break;
		}
		saved = detached_page;
		result = cluster_block_apply_one(&reader, 0, detached_page.data);
		UT_ASSERT(result == CLUSTER_BLKAPPLY_FAILED || result == CLUSTER_BLKAPPLY_UNSUPPORTED);
		UT_ASSERT(memcmp(saved.data, detached_page.data, BLCKSZ) == 0);
	}
}

static PGAlignedBlock original_old, detached_old;

static void
reset_update(bool cross, bool init, bool hot, int format, int compression, bool visible)
{
	xl_heap_update *rec;
	xl_heap_header header;
	char delta[128];
	Size delta_size, main_size, cursor = 0;
	uint16 prefix = compression & 1 ? 2 : 0;
	uint16 suffix = compression & 2 ? 2 : 0;
	Size padding = MAXALIGN(SizeofHeapTupleHeader) - SizeofHeapTupleHeader;
	reset_insert(false, false, format, 0);
	delta_size = format >= 0 ? decoded->main_data_len - SizeOfHeapInsert : 0;
	if (delta_size != 0)
		memcpy(delta, main_data.data + SizeOfHeapInsert, delta_size);
	memset(&main_data, 0, sizeof(main_data));
	memset(&maintenance_data, 0, sizeof(maintenance_data));
	decoded->header.xl_info
		= (hot ? XLOG_HEAP_HOT_UPDATE : XLOG_HEAP_UPDATE) | (init ? XLOG_HEAP_INIT_PAGE : 0);
	if (cross) {
		decoded
			= realloc(decoded, offsetof(DecodedXLogRecord, blocks) + 2 * sizeof(DecodedBkpBlock));
		reader.record = decoded;
		decoded->max_block_id = 1;
		decoded->blocks[1] = decoded->blocks[0];
		decoded->blocks[1].has_data = false;
		decoded->blocks[1].data = NULL;
		decoded->blocks[1].data_len = 0;
		decoded->blocks[1].blkno = block_number + 1;
	}
	rec = (xl_heap_update *)main_data.data;
	rec->old_xmax = 200;
	rec->old_offnum = 1;
	rec->old_infobits_set = XLHL_KEYS_UPDATED;
	rec->new_offnum = init ? 1 : 2;
	rec->new_xmax = InvalidTransactionId;
	if (prefix != 0)
		rec->flags |= XLH_UPDATE_PREFIX_FROM_OLD;
	if (suffix != 0)
		rec->flags |= XLH_UPDATE_SUFFIX_FROM_OLD;
	if (visible)
		rec->flags |= XLH_UPDATE_OLD_ALL_VISIBLE_CLEARED | XLH_UPDATE_NEW_ALL_VISIBLE_CLEARED;
	main_size = SizeOfHeapUpdate;
	if (delta_size != 0) {
		rec->flags |= XLH_UPDATE_ITL_DELTA;
		memcpy(main_data.data + main_size, delta, delta_size);
		main_size += delta_size;
		if (cross) {
			xl_heap_itl_delta *entry
				= (xl_heap_itl_delta *)(delta + offsetof(xl_heap_itl_delta_block, deltas));
			entry->slot_idx = 3;
			entry->write_scn = 450;
			memcpy(main_data.data + main_size, delta, delta_size);
			main_size += delta_size;
		}
	}
	decoded->main_data_len = main_size;
	if (prefix != 0) {
		memcpy(maintenance_data.data + cursor, &prefix, sizeof(prefix));
		cursor += sizeof(prefix);
	}
	if (suffix != 0) {
		memcpy(maintenance_data.data + cursor, &suffix, sizeof(suffix));
		cursor += sizeof(suffix);
	}
	memset(&header, 0, sizeof(header));
	header.t_infomask = HEAP_XMAX_INVALID;
	header.t_infomask2 = hot ? HEAP_ONLY_TUPLE | 1 : 1;
	header.t_hoff = MAXALIGN(SizeofHeapTupleHeader);
	memcpy(maintenance_data.data + cursor, &header, SizeOfHeapHeader);
	cursor += SizeOfHeapHeader;
	memset(maintenance_data.data + cursor, 0, padding);
	cursor += padding;
	memcpy(maintenance_data.data + cursor, &"newvalue"[prefix], 8 - prefix - suffix);
	cursor += 8 - prefix - suffix;
	decoded->blocks[0].data_len = cursor;
	if (visible)
		PageSetAllVisible(original.data);
	original_old = original;
	if (init) {
		decoded->blocks[0].flags |= BKPBLOCK_WILL_INIT;
		memset(&original, 0, sizeof(original));
	}
	native_page = detached_page = original;
	native_pages[1] = detached_old = original_old;
}

UT_TEST(test_update_variants_match_native)
{
	for (int shared = 0; shared < 2; shared++)
		for (int shape = 0; shape < 4; shape++)
			for (int format = -1; format <= 3; format++)
				for (int visible = 0; visible < 2; visible++)
					for (int compression = 0; compression < (shape < 2 ? 4 : 1); compression++) {
						bool cross = shape >= 2, hot = shape == 1;
						ClusterBlkApplyResult result;
						cluster_shared_config = shared;
						reset_update(cross, shape == 3, hot, format, compression, visible);
						heap_xlog_update(&reader, hot);
						result = cluster_block_apply_one(&reader, 0, detached_page.data);
						UT_ASSERT_EQ(result, CLUSTER_BLKAPPLY_OK);
						if (result == CLUSTER_BLKAPPLY_OK)
							UT_ASSERT(memcmp(native_page.data, detached_page.data, BLCKSZ) == 0);
						if (cross) {
							result = cluster_block_apply_one(&reader, 1, detached_old.data);
							UT_ASSERT_EQ(result, CLUSTER_BLKAPPLY_OK);
							if (result == CLUSTER_BLKAPPLY_OK)
								UT_ASSERT(memcmp(native_pages[1].data, detached_old.data, BLCKSZ)
										  == 0);
						}
						UT_ASSERT_EQ(dirties, 2);
						UT_ASSERT_EQ(releases, cross ? 2 : 1);
						UT_ASSERT(!locked);
					}
}


/*
 * Feed the decoded INSERT/UPDATE fixtures through actual PAGE preflight and
 * detached replay. Every block 0 here is WILL_INIT; UPDATE block 1 is the
 * old page produced by the INSERT.
 */
static void
feed_heap_record(RfPageOnlinePlanV1 *plan, const ClusterWalSourceRef *source,
				 uint64 token, XLogRecPtr start, ClusterPageWalBindingV1 *old_binding)
{
	RfPageOnlineRecordIdentityV1 id = {0};
	RfDetachedRecordPlanV1 detached;
	DecodedBkpBlock *old = &decoded->blocks[decoded->max_block_id];

	reader.system_identifier = id.record.system_identifier = source->claim.identity.system_identifier;
	memcpy(id.record.storage_uuid, source->claim.identity.storage_uuid, 16);
	id.record.origin_thread = source->claim.identity.origin_thread_id;
	id.record.timeline_id = source->timeline;
	id.record.read_rec_ptr = decoded->lsn = reader.ReadRecPtr = start;
	id.record.end_rec_ptr = decoded->next_lsn = reader.EndRecPtr = start + 0x100;
	id.record.record_crc = decoded->header.xl_crc = (pg_crc32c)token;
	id.record.rmid = decoded->header.xl_rmid;
	id.record.info = decoded->header.xl_info;
	decoded->has_page_version_edge = true;
	decoded->page_version_edge.result_token = token;
	decoded->page_version_edge.entry_count = decoded->max_block_id + 1;
	for (int i = 0; i <= decoded->max_block_id; i++) {
		RfPageVersionEdgeEntryV1 *edge = &decoded->page_version_edge.entries[i];
		edge->block_id = edge->component_ordinal = decoded->blocks[i].component_ordinal = i;
		edge->page_class = RF_PAGE_CLASS_ORDINARY;
		edge->result_kind = RF_PAGE_STATE_PRESENT;
		memset(edge->result_incarnation, 7, 16);
		if (i == 0) {
			edge->before_kind = RF_PAGE_STATE_UNFORMATTED;
			edge->edge_flags = RF_PAGE_EDGE_WILL_INIT | RF_PAGE_EDGE_FULL_COVERAGE;
		} else {
			edge->before_kind = RF_PAGE_STATE_PRESENT;
			memset(edge->before.segment_incarnation, 7, 16);
			edge->before.mutation_token = token - 1;
		}
	}
	old_binding->source = *source;
	old_binding->identity.system_identifier = id.record.system_identifier;
	memcpy(old_binding->identity.storage_uuid, id.record.storage_uuid, 16);
	old_binding->identity.locator = old->rlocator;
	old_binding->identity.forknum = old->forknum;
	old_binding->identity.blockno = old->blkno;
	memset(old_binding->version.segment_incarnation, 7, 16);
	old_binding->version.mutation_token = token;
	old_binding->record_start = id.record.read_rec_ptr;
	old_binding->record_end = id.record.end_rec_ptr;
	old_binding->record_crc = id.record.record_crc;
	old_binding->rmid = id.record.rmid;
	old_binding->info = id.record.info;
	UT_ASSERT_EQ(rf_page_detached_preflight_v1(&reader, false, NULL, &detached),
				 RF_PAGE_PROOF_DETAIL_OK);
	UT_ASSERT_EQ(rf_page_online_plan_feed_record_v1(plan, &detached, &id), RF_PAGE_PROOF_DETAIL_OK);
}

UT_TEST(test_cross_update_old_page_full_holder_and_exact_data)
{
	RfContributorStreamCutV1 cut = {0};
	RfPageOnlinePlanRequestV1 request = {0};
	RfPageOnlinePlanV1 *plan = NULL;
	ClusterWalSourceRef source = {0};
	ClusterPageWalBindingV1 first = {0}, last = {0};
	PGAlignedBlock physical;
	Page page = physical.data;
	const char *reason = NULL;

	source.claim.identity.system_identifier = request.system_identifier = 99;
	memset(source.claim.identity.storage_uuid, 3, 16);
	memcpy(request.storage_uuid, source.claim.identity.storage_uuid, 16);
	source.claim.identity.authority_uuid[0] = 1;
	source.claim.identity.origin_thread_id = cut.failed_thread = 1;
	source.claim.identity.origin_owner_incarnation = cut.origin_owner_incarnation = 41;
	source.claim.identity.thread_claim_created_at = 20;
	source.claim.identity.root_lineage_seq = 10;
	source.claim.database_incarnation = source.claim.max_config_generation = 1;
	source.claim.claim_sha256[0] = 1;
	source.timeline = cut.timeline_id = 1;
	cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	cut.scan_begin_inclusive = 0x100;
	cut.scan_end_exclusive = 0x300;
	request.physical_cuts = &cut;
	request.participant_count = 1;
	request.retention_binding_cookie = 41;
	UT_ASSERT_EQ(rf_page_online_plan_create_v1(&request, &plan), RF_PAGE_PROOF_DETAIL_OK);
	if (plan == NULL)
		return;
	UT_ASSERT(rf_page_online_plan_bind_sources_v1(plan, &source, 1));
	cluster_shared_config = true;
	reset_insert(false, true, 3, 0);
	decoded->blocks[0].blkno = block_number + 1;
	feed_heap_record(plan, &source, 11, 0x100, &first);
	heap_xlog_insert(&reader);
	physical = native_page;
	((PageHeader)page)->pd_block_scn = first.version.mutation_token;
	UT_ASSERT(!PageIsFull(page));

	reset_update(true, true, false, 3, 0, false);
	native_pages[1] = physical;
	feed_heap_record(plan, &source, 12, 0x200, &last);
	heap_xlog_update(&reader, false);
	UT_ASSERT(PageIsFull(native_pages[1].data));
	UT_ASSERT(!PageIsFull(native_page.data));
	UT_ASSERT_EQ(rf_page_online_plan_seal_v1(plan), RF_PAGE_PROOF_DETAIL_OK);

	physical = native_pages[1];
	/* Independent writer invariant: heap_update marks the old page full. */
	PageSetFull(page);
	((PageHeader)page)->pd_block_scn = last.version.mutation_token;
	UT_ASSERT(PageSetLSNOrigin(page, source.claim.identity.origin_node_id));
	UT_ASSERT(cluster_page_wal_binding_matches_v1(&last, last.identity.locator,
												  MAIN_FORKNUM, last.identity.blockno, page));
	UT_ASSERT(rf_page_online_plan_image_covers_v1(plan, &last, page, &first, &last));
	UT_ASSERT(rf_page_online_plan_holder_image_covers_v1(plan, &last, page, &first, &last,
													   false, &reason));
	((PageHeader)page)->pd_checksum = pg_checksum_page(page, last.identity.blockno);
	UT_ASSERT(rf_page_online_plan_holder_image_covers_v1(plan, &last, page, &first, &last,
													   true, &reason));
	/* DATA verifies the disk checksum separately, then compares checksum-zero bytes. */
	((PageHeader)page)->pd_checksum = 0;
	PageClearFull(page);
	UT_ASSERT(!rf_page_online_plan_image_covers_v1(plan, &last, page, &first, &last));
	UT_ASSERT(!rf_page_online_plan_holder_image_covers_v1(plan, &last, page, &first, &last,
														false, &reason));
	UT_ASSERT_STR_EQ(reason, "page_header");
	rf_page_online_plan_destroy_v1(&plan);
}

UT_TEST(test_init_cold_skip_and_restored_never_reinitialize)
{
	for (int multi = 0; multi < 2; multi++) {
		PGAlignedBlock result, saved;
		void (*redo)(XLogReaderState *) = multi ? heap_xlog_multi_insert : heap_xlog_insert;
		reset_insert(multi, true, 3, 0);
		redo(&reader);
		result = native_page;
		for (int restored = 0; restored < 2; restored++) {
			reset_insert(multi, true, 3, 0);
			if (restored) {
				restored_mask = 1;
				native_page = result;
			} else {
				skip_mask = 1;
				memset(&native_page, 0xA5, sizeof(native_page));
			}
			saved = native_page;
			redo(&reader);
			UT_ASSERT(memcmp(saved.data, native_page.data, BLCKSZ) == 0);
			UT_ASSERT_EQ(data_reads[0], restored);
			UT_ASSERT_EQ(dirties, 0);
			UT_ASSERT_EQ(releases, restored);
		}
	}
	for (unsigned skip = 1; skip < 4; skip++) {
		PGAlignedBlock result[2], before[2];
		reset_update(true, true, false, 3, 0, true);
		heap_xlog_update(&reader, false);
		memcpy(result, native_pages, sizeof(result));
		reset_update(true, true, false, 3, 0, true);
		skip_mask = skip;
		for (int i = 0; i < 2; i++)
			if (skip & (1U << i))
				memset(&native_pages[i], 0xA5, BLCKSZ);
		memcpy(before, native_pages, sizeof(before));
		heap_xlog_update(&reader, false);
		for (int i = 0; i < 2; i++) {
			UT_ASSERT(memcmp(native_pages[i].data,
							 (skip & (1U << i)) ? before[i].data : result[i].data, BLCKSZ)
					  == 0);
			UT_ASSERT_EQ(data_reads[i], (skip & (1U << i)) ? 0 : 1);
		}
		UT_ASSERT(!locked);
	}
}
UT_TEST(test_update_bad_shapes_do_not_modify_output)
{
	for (int bad = 0; bad < 24; bad++) {
		PGAlignedBlock saved;
		ClusterBlkApplyResult result;
		xl_heap_update *rec;
		uint8 target = 0;
		reset_update(false, false, false, 3, 3, true);
		rec = (xl_heap_update *)main_data.data;
		switch (bad) {
		case 0:
			decoded->main_data_len = SizeOfHeapUpdate - 1;
			break;
		case 1:
			rec->old_offnum = 0;
			break;
		case 2:
			rec->old_offnum = 2;
			break;
		case 3:
			rec->new_offnum = 0;
			break;
		case 4:
			rec->new_offnum = 1;
			break;
		case 5:
			decoded->blocks[0].data_len = 1;
			break;
		case 6:
			decoded->blocks[0].data_len = 3;
			break;
		case 7:
			decoded->blocks[0].data_len = 4 + SizeOfHeapHeader - 1;
			break;
		case 8:
		case 9:
			((uint16 *)maintenance_data.data)[bad - 8] = 9;
			break;
		case 10:
			((xl_heap_header *)(maintenance_data.data + 4))->t_hoff = 255;
			break;
		case 11:
			decoded->blocks[0].has_data = false;
			break;
		case 12:
			decoded->blocks[0].forknum = VISIBILITYMAP_FORKNUM;
			break;
		case 13:
			decoded->main_data_len--;
			break;
		case 14:
			((xl_heap_itl_delta_v3 *)(main_data.data + SizeOfHeapUpdate
									  + offsetof(xl_heap_itl_delta_block, deltas)))
				->slot_idx
				= 8;
			break;
		case 15:
			decoded->header.xl_info |= XLOG_HEAP_INIT_PAGE;
			decoded->blocks[0].flags |= BKPBLOCK_WILL_INIT;
			break;
		case 16:
			reset_update(true, false, true, 3, 0, true);
			break;
		case 17:
			reset_update(true, false, false, 3, 1, true);
			break;
		case 18:
			reset_update(true, false, false, 3, 0, true);
			decoded->blocks[1].blkno = block_number;
			break;
		case 19:
			reset_update(true, false, false, 3, 0, true);
			decoded->blocks[1].rlocator.relNumber++;
			break;
		case 20:
			reset_update(true, false, false, 3, 0, true);
			decoded->main_data_len--;
			break;
		case 21:
			reset_update(true, false, false, 3, 0, true);
			((xl_heap_update *)main_data.data)->old_offnum = 2;
			target = 1;
			break;
		case 22:
			/* Old tuple has already changed privately when new tuple fails. */
			decoded->blocks[0].data_len = BLCKSZ;
			break;
		case 23:
			reset_update(true, true, false, 3, 0, true);
			decoded->blocks[0].flags &= ~BKPBLOCK_WILL_INIT;
			break;
		}
		if (target == 1)
			detached_page = detached_old;
		saved = detached_page;
		result = cluster_block_apply_one(&reader, target, detached_page.data);
		UT_ASSERT(result == CLUSTER_BLKAPPLY_FAILED || result == CLUSTER_BLKAPPLY_UNSUPPORTED);
		UT_ASSERT(memcmp(saved.data, detached_page.data, BLCKSZ) == 0);
	}
}

static void
reset_visible(bool versioned, uint8 flags)
{
	xl_heap_visible rec;
	reset(RM_HEAP2_ID, XLOG_HEAP2_VISIBLE, -1);
	decoded = realloc(decoded, offsetof(DecodedXLogRecord, blocks) + 2 * sizeof(DecodedBkpBlock));
	reader.record = decoded;
	decoded->max_block_id = 1;
	decoded->blocks[1] = decoded->blocks[0];
	decoded->blocks[1].blkno = block_number + 1;
	decoded->blocks[0].forknum = VISIBILITYMAP_FORKNUM;
	decoded->blocks[0].blkno = 0;
	decoded->has_page_version_edge = versioned;
	if (versioned) {
		PageInit(vm_result.data, BLCKSZ, 0);
		((PageHeader) vm_result.data)->pd_block_scn = 101;
		decoded->page_version_edge.result_token = 101;
		PageGetContents(vm_result.data)[HEAPBLK_TO_MAPBYTE(block_number + 1)] =
			flags << HEAPBLK_TO_OFFSET(block_number + 1);
		decoded->blocks[0].has_image = decoded->blocks[0].apply_image = true;
		decoded->blocks[0].bkp_image = vm_result.data;
		decoded->blocks[0].bimg_len = BLCKSZ;
	}
	memset(&rec, 0, sizeof(rec));
	rec.flags = flags;
	memcpy(main_data.data, &rec, SizeOfHeapVisible);
	decoded->main_data_len = SizeOfHeapVisible;
	native_pages[1] = detached_page = original;
}

UT_TEST(test_visible_heap_matches_native_and_producer_lsn)
{
	for (int versioned = 0; versioned < 2; versioned++)
		for (int hints = 0; hints < 3; hints++)
			for (int frozen = 0; frozen < 2; frozen++) {
				cluster_shared_config = versioned;
				checksums = hints == 1;
				wal_log_hints = hints == 2;
				reset_visible(versioned,
							  VISIBILITYMAP_ALL_VISIBLE | (frozen ? VISIBILITYMAP_ALL_FROZEN : 0));
				heap_xlog_visible(&reader);
				UT_ASSERT(PageIsAllVisible(native_pages[1].data));
				UT_ASSERT_EQ(PageGetLSN(native_pages[1].data),
							 versioned || hints ? reader.EndRecPtr : PageGetLSN(original.data));
				UT_ASSERT_EQ(cluster_block_apply_one(&reader, 1, detached_page.data),
							 CLUSTER_BLKAPPLY_OK);
				UT_ASSERT(memcmp(native_pages[1].data, detached_page.data, BLCKSZ) == 0);
				UT_ASSERT_EQ(dirties, 1);
				UT_ASSERT_EQ(releases, 1);
				UT_ASSERT(!locked);
			}
	checksums = wal_log_hints = false;
}

UT_TEST(test_bad_visible_heap_leaves_output_unchanged)
{
	for (int bad = 0; bad < 7; bad++) {
		PGAlignedBlock saved;
		reset_visible(true, VISIBILITYMAP_ALL_VISIBLE);
		switch (bad) {
		case 0:
			decoded->main_data_len--;
			break;
		case 1:
			((xl_heap_visible *)main_data.data)->flags = VISIBILITYMAP_ALL_FROZEN;
			break;
		case 2:
			decoded->blocks[0].rlocator.relNumber++;
			break;
		case 3:
			decoded->blocks[0].blkno++;
			break;
		case 4:
			decoded->blocks[1].forknum = VISIBILITYMAP_FORKNUM;
			break;
		case 5:
			decoded->blocks[1].flags |= BKPBLOCK_WILL_INIT;
			break;
		case 6:
			((PageHeader)detached_page.data)->pd_pagesize_version = 0;
			break;
		}
		saved = detached_page;
		UT_ASSERT_EQ(cluster_block_apply_one(&reader, 1, detached_page.data),
					 CLUSTER_BLKAPPLY_FAILED);
		UT_ASSERT(memcmp(saved.data, detached_page.data, BLCKSZ) == 0);
	}
}

static void
reset_maintenance(uint8 opcode, bool itl_page)
{
	PGAlignedBlock tuple;
	HeapTupleHeader htup = (HeapTupleHeader)tuple.data;
	reset(RM_HEAP2_ID, opcode, itl_page ? 3 : -1);
	/* ITL special space is retained byte-for-byte, not a maintenance delta. */
	memset(&main_data, 0, sizeof(main_data));
	memset(&maintenance_data, 0, sizeof(maintenance_data));
	memcpy(tuple.data, tuple_at(original.data), tuple_at(original.data)->t_hoff + 8);
	for (OffsetNumber off = 2; off <= 4; off++) {
		htup->t_infomask2 = off == 3 ? 1 : HEAP_ONLY_TUPLE | 1;
		UT_ASSERT_EQ(
			PageAddItem(original.data, (Item)tuple.data, htup->t_hoff + 8, off, false, true), off);
	}
	decoded->blocks[0].has_data = true;
	decoded->blocks[0].data = maintenance_data.data;
	if (opcode == XLOG_HEAP2_PRUNE) {
		xl_heap_prune *rec = (xl_heap_prune *)main_data.data;
		OffsetNumber offsets[] = { 1, 2, 3, 4 };
		rec->nredirected = 1;
		rec->ndead = 1;
		decoded->main_data_len = SizeOfHeapPrune;
		memcpy(maintenance_data.data, offsets, sizeof(offsets));
		decoded->blocks[0].data_len = sizeof(offsets);
	} else if (opcode == XLOG_HEAP2_VACUUM) {
		xl_heap_vacuum *rec = (xl_heap_vacuum *)main_data.data;
		OffsetNumber offsets[] = { 3, 4 };
		rec->nunused = 2;
		ItemIdSetDead(PageGetItemId(original.data, 3));
		ItemIdSetDead(PageGetItemId(original.data, 4));
		decoded->main_data_len = SizeOfHeapVacuum;
		memcpy(maintenance_data.data, offsets, sizeof(offsets));
		decoded->blocks[0].data_len = sizeof(offsets);
	} else {
		xl_heap_freeze_page *rec = (xl_heap_freeze_page *)main_data.data;
		xl_heap_freeze_plan *plans = (xl_heap_freeze_plan *)maintenance_data.data;
		OffsetNumber offsets[] = { 1, 2, 3 };
		rec->nplans = 2;
		plans[0].ntuples = 2;
		plans[0].t_infomask = HEAP_XMIN_FROZEN | HEAP_XMAX_INVALID;
		plans[0].t_infomask2 = 1;
		plans[1] = plans[0];
		plans[1].ntuples = 1;
		plans[1].frzflags = XLH_INVALID_XVAC;
		htup = (HeapTupleHeader)PageGetItem(original.data, PageGetItemId(original.data, 3));
		htup->t_infomask |= HEAP_MOVED_OFF;
		decoded->main_data_len = SizeOfHeapFreezePage;
		memcpy(maintenance_data.data + 2 * sizeof(*plans), offsets, sizeof(offsets));
		decoded->blocks[0].data_len = 2 * sizeof(*plans) + sizeof(offsets);
	}
	native_page = detached_page = original;
}

UT_TEST(test_maintenance_matches_native)
{
	for (int shared = 0; shared < 2; shared++)
		for (int itl = 0; itl < 2; itl++) {
			cluster_shared_config = shared;
			reset_maintenance(XLOG_HEAP2_PRUNE, itl);
			compare_native(heap_xlog_prune);
			UT_ASSERT(ItemIdIsRedirected(PageGetItemId(native_page.data, 1)));
			UT_ASSERT(ItemIdIsDead(PageGetItemId(native_page.data, 3)));
			reset_maintenance(XLOG_HEAP2_VACUUM, itl);
			compare_native(heap_xlog_vacuum);
			UT_ASSERT_EQ(PageGetMaxOffsetNumber(native_page.data), 2);
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, itl);
			compare_native(heap_xlog_freeze_page);
			UT_ASSERT(HeapTupleHeaderXminFrozen(tuple_at(native_page.data)));
		}
}

UT_TEST(test_maintenance_terminal_shapes_match_native)
{
	HeapTupleHeader tuple;
	xl_heap_prune *prune;
	OffsetNumber all[] = { 1, 2, 3, 4 };
	reset_maintenance(XLOG_HEAP2_PRUNE, true);
	/* The root was already redirected by an earlier prune cycle. */
	ItemIdSetRedirect(PageGetItemId(original.data, 1), 4);
	native_page = detached_page = original;
	compare_native(heap_xlog_prune);
	reset_maintenance(XLOG_HEAP2_PRUNE, true);
	prune = (xl_heap_prune *)main_data.data;
	prune->nredirected = 0;
	prune->ndead = 4;
	memcpy(maintenance_data.data, all, sizeof(all));
	for (OffsetNumber off = 1; off <= 4; off++) {
		tuple = (HeapTupleHeader)PageGetItem(original.data, PageGetItemId(original.data, off));
		HeapTupleHeaderClearHeapOnly(tuple);
	}
	native_page = detached_page = original;
	compare_native(heap_xlog_prune);
	reset_maintenance(XLOG_HEAP2_VACUUM, true);
	((xl_heap_vacuum *)main_data.data)->nunused = 4;
	memcpy(maintenance_data.data, all, sizeof(all));
	decoded->blocks[0].data_len = sizeof(all);
	for (OffsetNumber off = 1; off <= 4; off++)
		ItemIdSetDead(PageGetItemId(original.data, off));
	native_page = detached_page = original;
	compare_native(heap_xlog_vacuum);
	/* Native truncation retains the first unused line pointer. */
	UT_ASSERT_EQ(PageGetMaxOffsetNumber(native_page.data), 1);
	UT_ASSERT(!ItemIdIsUsed(PageGetItemId(native_page.data, 1)));
	reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
	((xl_heap_freeze_plan *)maintenance_data.data)[1].frzflags = XLH_FREEZE_XVAC;
	compare_native(heap_xlog_freeze_page);
}

UT_TEST(test_bad_maintenance_does_not_modify_output)
{
	for (int bad = 0; bad < 22; bad++) {
		PGAlignedBlock saved;
		ClusterBlkApplyResult result;
		reset_maintenance(XLOG_HEAP2_PRUNE, true);
		switch (bad) {
		case 0:
			decoded->main_data_len--;
			break;
		case 1:
			decoded->blocks[0].data_len--;
			break;
		case 2:
			((xl_heap_prune *)main_data.data)->nredirected = 10;
			break;
		case 3:
			((OffsetNumber *)maintenance_data.data)[0] = 0;
			break;
		case 4:
			((OffsetNumber *)maintenance_data.data)[1] = 5;
			break;
		case 5:
			((OffsetNumber *)maintenance_data.data)[3] = 2;
			break;
		case 6:
			reset_maintenance(XLOG_HEAP2_VACUUM, true);
			((OffsetNumber *)maintenance_data.data)[0] = 1;
			break;
		case 7:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			decoded->blocks[0].data_len--;
			break;
		case 8:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			((xl_heap_freeze_plan *)maintenance_data.data)[1].ntuples = 10;
			break;
		case 9:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			((OffsetNumber *)(maintenance_data.data + 2 * sizeof(xl_heap_freeze_plan)))[2] = 0;
			break;
		case 10:
			((PageHeader)detached_page.data)->pd_pagesize_version = 0;
			break;
		case 11:
			decoded->blocks[0].has_data = false;
			break;
		case 12:
			/* Overlapping physical tuples must not reach native compaction. */
			*PageGetItemId(detached_page.data, 3) = *PageGetItemId(detached_page.data, 2);
			break;
		case 13:
			((OffsetNumber *)maintenance_data.data)[2] = 1;
			break;
		case 14:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			((OffsetNumber *)(maintenance_data.data + 2 * sizeof(xl_heap_freeze_plan)))[2] = 1;
			break;
		case 15:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			((xl_heap_freeze_plan *)maintenance_data.data)[1].frzflags = 128;
			break;
		case 16:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			decoded->blocks[0].data_len += 2;
			break;
		case 17:
			reset_maintenance(XLOG_HEAP2_FREEZE_PAGE, true);
			((xl_heap_freeze_plan *)maintenance_data.data)[0].frzflags = XLH_FREEZE_XVAC;
			break;
		case 18:
			reset_maintenance(XLOG_HEAP2_VACUUM, true);
			((OffsetNumber *)maintenance_data.data)[1] = 3;
			break;
		case 19:
			((OffsetNumber *)maintenance_data.data)[0] = 65535;
			break;
		case 20:
		case 21: {
			PGAlignedBlock small;
			HeapTupleHeader tuple = (HeapTupleHeader)small.data;
			/* No native compaction in this RED: show its shared preflight
			 * wrongly accepts more tuples than the native work-array limit. */
			reset_maintenance(bad == 20 ? XLOG_HEAP2_VACUUM : XLOG_HEAP2_PRUNE, false);
			PageInit(detached_page.data, BLCKSZ, 0);
			memset(&small, 0, sizeof(small));
			tuple->t_hoff = MAXALIGN(SizeofHeapTupleHeader);
			for (OffsetNumber off = 1; off <= MaxHeapTuplesPerPage + 2; off++)
				UT_ASSERT_EQ(
					PageAddItem(detached_page.data, (Item)tuple, tuple->t_hoff, off, false, false),
					off);
			if (bad == 20) {
				ItemIdSetDead(PageGetItemId(detached_page.data, 3));
				ItemIdSetDead(PageGetItemId(detached_page.data, 4));
			} else {
				((xl_heap_prune *)main_data.data)->nredirected = 0;
				((xl_heap_prune *)main_data.data)->ndead = 1;
				decoded->blocks[0].data_len = sizeof(OffsetNumber);
			}
			break;
		}
		}
		saved = detached_page;
		result = cluster_block_apply_one(&reader, 0, detached_page.data);
		UT_ASSERT(result == CLUSTER_BLKAPPLY_FAILED || result == CLUSTER_BLKAPPLY_UNSUPPORTED);
		UT_ASSERT(memcmp(saved.data, detached_page.data, BLCKSZ) == 0);
	}
}

int
main(void)
{
	UT_PLAN(18);
	UT_RUN(test_confirm_and_inplace_match_native);
	UT_RUN(test_lock_and_updated_lock_match_native);
	UT_RUN(test_zero_length_inplace_payload_matches_native);
	UT_RUN(test_replaced_locker_refs_and_history_match_native);
	UT_RUN(test_bad_shapes_do_not_modify_output);
	UT_RUN(test_maintenance_matches_native);
	UT_RUN(test_maintenance_terminal_shapes_match_native);
	UT_RUN(test_bad_maintenance_does_not_modify_output);
	UT_RUN(test_insert_variants_match_native);
	UT_RUN(test_delete_variants_match_native);
	UT_RUN(test_insert_reuses_unused_pointer_and_delete_logical_trailer);
	UT_RUN(test_insert_delete_bad_shapes_do_not_modify_output);
	UT_RUN(test_update_variants_match_native);
	UT_RUN(test_cross_update_old_page_full_holder_and_exact_data);
	UT_RUN(test_init_cold_skip_and_restored_never_reinitialize);
	UT_RUN(test_update_bad_shapes_do_not_modify_output);
	UT_RUN(test_visible_heap_matches_native_and_producer_lsn);
	UT_RUN(test_bad_visible_heap_leaves_output_unchanged);
	UT_DONE();
	free(decoded);
	return ut_failed_count != 0;
}

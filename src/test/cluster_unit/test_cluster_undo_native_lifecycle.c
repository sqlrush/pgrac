/*-------------------------------------------------------------------------
 * test_cluster_undo_native_lifecycle.c
 *    Native typed UNDO lifecycle: real headers and physical I/O boundaries.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/stat.h>

#include <setjmp.h>

#include "cluster/cluster_side_undo.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_tt_inventory.h"
#include "cluster/cluster_uba.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/cluster_undo_smgr.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/storage/cluster_undo_block0.h"
#include "cluster/storage/cluster_undo_xlog.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();

static PGAlignedBlock disk;
/* What survives a power loss: the file as of its last fsync, or as of the
 * last checkpoint that found the segment recorded for it. */
static PGAlignedBlock durable;
static uint32 opens, writes, syncs, closes, extends, mkdirs, dirsyncs, applies, skips;
static uint32 notes;
static bool note_accept;
static bool note_pending;
static bool expect_panic;
static bool fail_sync;
static ssize_t read_length = BLCKSZ;
static int read_errno;
static struct stat predecessor_stat;
static bool fail_stat;
static size_t last_write_length;
static bool header_locked;
static uint32 header_locks, header_unlocks;
static jmp_buf panic_jump;

sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	if (expect_panic)
		longjmp(panic_jump, 1);
	abort();
}

bool
cluster_undo_block0_header_write_lock(uint32 segment, uint8 owner, uint32 *acquired)
{
	UT_ASSERT_EQ(segment, 513);
	UT_ASSERT_EQ(owner, 3);
	UT_ASSERT(!header_locked);
	header_locked = true;
	header_locks++;
	*acquired = 17;
	return true;
}

void
cluster_undo_block0_header_write_unlock(uint32 acquired)
{
	UT_ASSERT_EQ(acquired, 17);
	UT_ASSERT(header_locked);
	header_locked = false;
	header_unlocks++;
}

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d: %s\n", file, line, condition);
	abort();
}

#include "test_cluster_undo_header_identity.inc"

static int
fixture_path(int intent, uint8 instance, uint32 segment, char *path, size_t length)
{
	UT_ASSERT_EQ(intent, CLUSTER_UNDO_PATH_RECOVERY_SHARED);
	UT_ASSERT_EQ(instance, 3);
	UT_ASSERT_EQ(segment, 513);
	strlcpy(path, "undo/instance_2/seg_513.dat", length);
	return 0;
}

static int
fixture_open(const char *path, int flags)
{
	opens++;
	return 42;
}

static int
fixture_extend(int fd, off_t size)
{
	UT_ASSERT_EQ(fd, 42);
	UT_ASSERT_EQ(size, UNDO_SEGMENT_SIZE_BYTES);
	extends++;
	return 0;
}

static ssize_t
fixture_read(int fd, void *buffer, size_t length, off_t offset)
{
	UT_ASSERT_EQ(fd, 42);
	UT_ASSERT_EQ(length, BLCKSZ);
	UT_ASSERT_EQ(offset, 0);
	if (read_length > 0)
		memcpy(buffer, disk.data, read_length);
	if (read_errno)
		errno = read_errno;
	return read_length;
}

static int
fixture_fstat(int fd, struct stat *st)
{
	UT_ASSERT_EQ(fd, 42);
	UT_ASSERT(header_locked);
	if (fail_stat) {
		errno = EIO;
		return -1;
	}
	*st = predecessor_stat;
	return 0;
}

static ssize_t
fixture_write(int fd, const void *buffer, size_t length, off_t offset)
{
	UT_ASSERT_EQ(fd, 42);
	UT_ASSERT((length == BLCKSZ && offset == 0)
			  || (length == sizeof(TTSlot)
				  && offset == offsetof(UndoSegmentHeaderData, tt_slots) + 4 * sizeof(TTSlot)));
	UT_ASSERT_EQ(syncs, 0);
	writes++;
	last_write_length = length;
	memcpy(disk.data + offset, buffer, length);
	return length;
}

static int
fixture_sync(int fd)
{
	UT_ASSERT_EQ(fd, 42);
	UT_ASSERT(writes <= 1);
	UT_ASSERT_EQ(closes, 0);
	syncs++;
	if (fail_sync)
		return -1;
	memcpy(durable.data, disk.data, BLCKSZ);
	return 0;
}

static int fixture_sync(int fd);

/* Record the segment for the next checkpoint (own runtime undo) or fsync it
 * now (a path the checkpointer cannot resolve). */
bool
cluster_undo_smgr_header_unchanged_durable(ClusterUndoPathIntent intent pg_attribute_unused(),
										   uint32 segment_id, uint8 owner_instance)
{
	UT_ASSERT_EQ(segment_id, 513);
	UT_ASSERT_EQ(owner_instance, 3);
	notes++;
	if (note_accept) {
		note_pending = true;
		return true;
	}
	return fixture_sync(42) == 0;
}

static void
fixture_checkpoint(void)
{
	if (note_pending)
		memcpy(durable.data, disk.data, BLCKSZ);
	note_pending = false;
}

static void
fixture_power_loss(void)
{
	memcpy(disk.data, durable.data, BLCKSZ);
}

static int
fixture_close(int fd)
{
	UT_ASSERT_EQ(fd, 42);
	closes++;
	return 0;
}

static void
fixture_dir_sync(const char *path, bool isdir)
{
	UT_ASSERT(isdir);
	UT_ASSERT(strcmp(path, "undo/instance_2") == 0);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(closes, 1);
	dirsyncs++;
}

#undef ereport
#define ereport(level_, rest_) pg_re_throw()
/* This byte-level fixture supplies the existing FD. The storage publication
 * fixture runs the same lifecycle entry against real files and the inventory. */
#define cluster_undo_smgr_redo_open_lifecycle(intent_, seg_, owner_, path_, writer_)               \
	fixture_open(path_, O_RDWR)
#define cluster_undo_smgr_begin_redo_header(intent_, seg_, owner_, writer_) ((void)(writer_))
#define cluster_undo_smgr_finish_inventory_header(writer_, root_, gen_, page_) ((void)(writer_))
#define build_undo_segment_path fixture_path
#define cluster_undo_recovery_intent_for_owner(instance_) CLUSTER_UNDO_PATH_RECOVERY_SHARED
#define ensure_undo_instance_subdir(instance_) (mkdirs++)
#define BasicOpenFile fixture_open
#define ftruncate fixture_extend
#undef pg_pread
#undef pg_pwrite
#define pg_pread fixture_read
#define pg_pwrite fixture_write
#define pg_fsync fixture_sync
#define close fixture_close
#define fsync_fname fixture_dir_sync
#define cluster_vis_bump_recovery_undo_redo_applies() (applies++)
#define cluster_vis_bump_recovery_undo_redo_skips() (skips++)
#define fstat fixture_fstat
#include "test_cluster_undo_lifecycle_native.inc"
#undef fstat
#define cluster_undo_redo_open_segment(instance_, segment_, path_, create_) fixture_open(path_, 0)
#define cluster_tt_durable_count_redo_apply() ((void)0)
static const UBA InvalidUbaVal = InvalidUba_init; /* the legacy stamp's head reset */
#include "test_cluster_undo_bind_native.inc"

static void
reset_io(void)
{
	opens = writes = syncs = closes = extends = mkdirs = dirsyncs = applies = skips = 0;
	notes = 0;
	note_pending = false;
	fail_sync = fail_stat = false;
	read_length = BLCKSZ;
	read_errno = 0;
	predecessor_stat = (struct stat){ .st_mode = S_IFREG, .st_size = UNDO_SEGMENT_SIZE_BYTES };
	last_write_length = 0;
	header_locks = header_unlocks = 0;
	header_locked = false;
}

static void
apply_record(uint8 opcode, void *data, uint32 length)
{
	XLogReaderState reader = { 0 };
	DecodedXLogRecord record = { 0 };
	ClusterUndoDecoded decoded;

	record.header.xl_rmid = RM_CLUSTER_UNDO_ID;
	record.header.xl_info = opcode;
	record.main_data = data;
	record.main_data_len = length;
	reader.record = &record;
	reader.EndRecPtr = UINT64_C(0x2000);
	if (!cluster_undo_decode(&reader, &decoded) || !cluster_undo_preflight(&decoded)) {
		if (expect_panic)
			longjmp(panic_jump, 1);
		abort();
	}
	cluster_undo_redo_segment_lifecycle(
		&decoded, decoded.has_payload ? (const uint8 *)data + decoded.payload_offset : NULL,
		reader.EndRecPtr);
}

UT_TEST(test_private_tt_header_sequence_and_unrelated_bytes)
{
	ClusterUndoDecoded decoded = { 0 };
	PGAlignedBlock base, result, original;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)base.data;
	TTSlot *slot = &header->tt_slots[4];

	reset_io();
	cluster_undo_segment_make_header_bytes(513, 3, base.data);
	header->wrap_count = 9;
	/* Other slots, allocation metadata and every untouched byte survive. */
	header->tt_slots[5].xid = 712;
	original = base;
	decoded.kind = CLUSTER_UNDO_KIND_TT_BIND;
	decoded.opcode = XLOG_UNDO_TT_SLOT_BIND;
	decoded.instance = 3;
	decoded.segment_id = 513;
	decoded.expected_generation = 9;
	decoded.slot_offset = 4;
	decoded.wrap = 2;
	decoded.xid = 701;
	decoded.format_version = CLUSTER_UNDO_TT_BIND_VERSION;
	UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
				 CLUSTER_UNDO_HEADER_APPLY);
	if (ut_current_failed)
		return;
	UT_ASSERT(memcmp(base.data, original.data, BLCKSZ) == 0);
	base = result;
	UT_ASSERT_EQ(slot->status, TT_SLOT_ACTIVE);
	UT_ASSERT_EQ(slot->xid, 701);
	UT_ASSERT_EQ(slot->wrap, 2);
	UT_ASSERT(UBA_is_invalid(slot->first_undo_block));
	decoded.kind = CLUSTER_UNDO_KIND_TT_COMMIT;
	decoded.opcode = XLOG_UNDO_TT_SLOT_COMMIT;
	decoded.format_version = 0;
	decoded.commit_scn = 804;
	UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, base.data),
				 CLUSTER_UNDO_HEADER_APPLY);
	UT_ASSERT_EQ(slot->status, TT_SLOT_COMMITTED);
	UT_ASSERT_EQ(slot->commit_scn, 804);
	memset(slot, 0, sizeof(*slot));
	UT_ASSERT(memcmp(base.data, original.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(opens + writes + syncs, 0);
}

UT_TEST(test_private_tt_header_refuses_identity_and_conflicting_predecessor)
{
	for (int fault = 0; fault < 7; fault++) {
		ClusterUndoDecoded decoded = { 0 };
		PGAlignedBlock base, before, result, untouched;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)base.data;

		cluster_undo_segment_make_header_bytes(513, 3, base.data);
		header->wrap_count = 9;
		decoded.kind = CLUSTER_UNDO_KIND_TT_BIND;
		decoded.opcode = XLOG_UNDO_TT_SLOT_BIND;
		decoded.instance = 3;
		decoded.segment_id = 513;
		decoded.expected_generation = 9;
		decoded.slot_offset = 4;
		decoded.wrap = 2;
		decoded.xid = 701;
		decoded.format_version = CLUSTER_UNDO_TT_BIND_VERSION;
		if (fault == 0)
			header->owner_instance = 2;
		if (fault == 1)
			header->segment_id++;
		if (fault == 2)
			header->wrap_count--;
		if (fault == 3)
			header->tt_slots[4].commit_scn = 52;
		if (fault == 4)
			decoded.opcode = XLOG_UNDO_TT_SLOT_COMMIT;
		if (fault == 5)
			decoded.has_payload = true;
		if (fault == 6)
			((PageHeader)base.data)->pd_pagesize_version = 0;
		before = base;
		memset(untouched.data, 0x62, BLCKSZ);
		result = untouched;
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
					 CLUSTER_UNDO_HEADER_BLOCKED);
		UT_ASSERT(memcmp(base.data, before.data, BLCKSZ) == 0);
		UT_ASSERT(memcmp(result.data, untouched.data, BLCKSZ) == 0);
	}
}

UT_TEST(test_native_bind_uses_complete_header_identity_and_durable_slot)
{
	for (int fault = 0; fault < 4; fault++) {
		PGAlignedBlock before;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 9;
		if (fault == 1)
			header->pd_pagesize_version = 0;
		if (fault == 2)
			header->segment_size_bytes--;
		if (fault == 3)
			header->pd_flags &= ~PD_UNDO_SEG_HEADER;
		before = disk;
		reset_io();
		expect_panic = fault != 0;
		if (setjmp(panic_jump) == 0) {
			cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
			UT_ASSERT(!expect_panic);
		}
		expect_panic = false;
		if (fault == 0) {
			UT_ASSERT_EQ(header->tt_slots[4].status, TT_SLOT_ACTIVE);
			UT_ASSERT_EQ(writes, 1);
			UT_ASSERT_EQ(syncs, 1);
			UT_ASSERT_EQ(applies, 1);
			reset_io();
			cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
			/* Present state is made durable, not rewritten (F-D-29 residue). */
			UT_ASSERT_EQ(writes + applies + skips, 0);
			UT_ASSERT_EQ(notes, 1);
			UT_ASSERT_EQ(syncs, 1);
		} else {
			UT_ASSERT_EQ(writes + syncs + applies, 0);
			UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
		}
		UT_ASSERT_EQ(closes, 1);
	}
	cluster_undo_segment_make_header_bytes(513, 3, disk.data);
	((UndoSegmentHeaderData *)disk.data)->wrap_count = 10;
	reset_io();
	cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
	UT_ASSERT_EQ(writes + applies, 0);
	UT_ASSERT_EQ(notes, 1);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(skips, 1);
	((UndoSegmentHeaderData *)disk.data)->wrap_count = 9;
	reset_io();
	fail_sync = expect_panic = true;
	if (setjmp(panic_jump) == 0) {
		cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
		UT_ASSERT(false);
	}
	fail_sync = expect_panic = false;
	UT_ASSERT_EQ(writes, 1);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(closes, 1);
	UT_ASSERT_EQ(applies + skips, 0);
}

/* PU-D-9 (F-D-30): BIND redo over the same entity's durable terminal stamp
 * skips without rewriting (it only makes the present bytes durable); another
 * xid at that wrap still PANICs. */
UT_TEST(test_native_bind_replay_over_own_terminal_skips)
{
	static const uint8 terminal[] = { TT_SLOT_COMMITTED, TT_SLOT_ABORTED };

	for (int i = 0; i < (int)lengthof(terminal); i++) {
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;
		TTSlot *slot = &header->tt_slots[4];
		PGAlignedBlock before;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 9;
		slot->xid = 701;
		slot->wrap = 2;
		slot->flags = TT_FLAGS_RESERVED;
		slot->status = terminal[i];
		slot->commit_scn = terminal[i] == TT_SLOT_COMMITTED ? 804 : InvalidScn;
		before = disk;
		reset_io();
		expect_panic = false;
		if (setjmp(panic_jump) == 0)
			cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
		else
			UT_ASSERT(false);
		UT_ASSERT_EQ(writes + applies, 0);
		UT_ASSERT_EQ(notes, 1);
		UT_ASSERT_EQ(syncs, 1);
		UT_ASSERT_EQ(skips, 1);
		UT_ASSERT_EQ(closes, 1);
		UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);

		reset_io();
		expect_panic = true;
		if (setjmp(panic_jump) == 0) {
			cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 702);
			UT_ASSERT(false);
		}
		expect_panic = false;
		UT_ASSERT_EQ(writes + syncs + applies + skips, 0);
		UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
		if (ut_current_failed)
			printf("# terminal status %u\n", terminal[i]);
	}
}

/*
 * F-D-29 review P1: after a process crash the page cache may still hold a TT
 * stamp that was never fsynced, while shared memory -- and its checkpoint
 * record of unsynced header writes -- was rebuilt.  A replayed record whose
 * effect block zero already shows must therefore be made durable, or
 * recorded for the next checkpoint, like a fresh write; otherwise that
 * checkpoint moves past the record and a power loss drops the stamp.
 */
UT_TEST(test_native_replay_of_present_tt_state_survives_power_loss)
{
	/* Replay kinds: exact commit (ALREADY), bind (ALREADY), legacy commit over
	 * a newer wrap (SKIP), exact commit into a newer generation (SKIP_STALE). */
	enum { EXACT_ALREADY, BIND_ALREADY, LEGACY_SKIP, EXACT_STALE, NKINDS };

	for (int variant = 0; variant < NKINDS * 2; variant++) {
		int kind = variant / 2;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;
		TTSlot *slot = &header->tt_slots[4];

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 9;
		slot->xid = 701;
		slot->wrap = 2;
		slot->flags = TT_FLAGS_RESERVED;
		slot->first_undo_block = (UBA)InvalidUba_init;
		slot->status = kind == BIND_ALREADY ? TT_SLOT_UNUSED : TT_SLOT_ACTIVE;
		if (kind == BIND_ALREADY)
			memset(slot, 0, sizeof(*slot));
		durable = disk; /* last checkpoint: before the record */
		/* The crashed process left the record's effect -- or a newer state --
		 * in the page cache only. */
		slot->xid = 701;
		slot->wrap = kind == LEGACY_SKIP ? 3 : 2;
		slot->flags = TT_FLAGS_RESERVED;
		slot->first_undo_block = (UBA)InvalidUba_init;
		slot->status = kind == BIND_ALREADY ? TT_SLOT_ACTIVE : TT_SLOT_COMMITTED;
		slot->commit_scn = kind == BIND_ALREADY ? InvalidScn : 804;
		if (kind == EXACT_STALE)
			header->wrap_count = 10;
		reset_io();
		note_accept = variant % 2 == 0; /* own runtime undo vs recovery scope */
		expect_panic = false;
		if (setjmp(panic_jump) == 0) {
			if (kind == BIND_ALREADY)
				cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
			else if (kind == LEGACY_SKIP)
				cluster_tt_durable_redo_stamp_slot(3, 513, 4, 2, 701, 804);
			else
				cluster_tt_durable_redo_stamp_slot_exact(3, 513, 9, 4, 2, 701, 804);
		} else
			UT_ASSERT(false);
		UT_ASSERT_EQ(writes, 0);
		UT_ASSERT_EQ(notes, 1);
		UT_ASSERT_EQ(syncs, note_accept ? 0 : 1);
		fixture_checkpoint();
		fixture_power_loss();
		UT_ASSERT_EQ(slot->status, kind == BIND_ALREADY ? TT_SLOT_ACTIVE : TT_SLOT_COMMITTED);
		UT_ASSERT_EQ(slot->xid, 701);
		UT_ASSERT_EQ(slot->wrap, kind == LEGACY_SKIP ? 3 : 2);
		UT_ASSERT_EQ(header->wrap_count, kind == EXACT_STALE ? 10 : 9);
		if (ut_current_failed)
			printf("# replay durability variant %d\n", variant);
	}
	note_accept = false;

	/* A failed sync of the present state PANICs; replay never skips past it. */
	reset_io();
	fail_sync = expect_panic = true;
	if (setjmp(panic_jump) == 0) {
		cluster_tt_durable_redo_stamp_slot_exact(3, 513, 9, 4, 2, 701, 804);
		UT_ASSERT(false);
	}
	fail_sync = expect_panic = false;
	UT_ASSERT_EQ(writes, 0);
	UT_ASSERT_EQ(notes, 1);
}

static void
set_release_record_fields(ClusterUndoDecoded *decoded)
{
	decoded->kind = CLUSTER_UNDO_KIND_TT_CTRC_RELEASE;
	decoded->opcode = XLOG_UNDO_TT_SLOT_CTRC_RELEASE;
	decoded->format_version = CLUSTER_UNDO_TT_CTRC_RELEASE_VERSION;
	decoded->flags = CLUSTER_UNDO_TT_CTRC_RELEASE_ALL_TOUCHED_ACKED;
	decoded->terminal_status = TT_SLOT_ABORTED;
	decoded->cluster_epoch = 11;
	decoded->root_id = 12;
	decoded->root_generation = 13;
	decoded->formation_epoch = 14;
	decoded->admission_record_generation = 15;
	decoded->seal_generation = 16;
	decoded->touched_nodes_low = 4;
	memset(decoded->ack_set_digest, 0x5a, sizeof(decoded->ack_set_digest));
}

UT_TEST(test_private_abort_head_release_and_exact_stale_results)
{
	for (int exact = 0; exact < 2; exact++) {
		ClusterUndoDecoded decoded = { 0 };
		PGAlignedBlock base, result, untouched;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)base.data;
		TTSlot *slot = &header->tt_slots[4];

		cluster_undo_segment_make_header_bytes(513, 3, base.data);
		header->wrap_count = 9;
		slot->status = TT_SLOT_ACTIVE;
		slot->xid = 701;
		slot->wrap = 2;
		decoded.kind = CLUSTER_UNDO_KIND_TT_ABORT;
		decoded.opcode = XLOG_UNDO_TT_SLOT_ABORT;
		decoded.instance = 3;
		decoded.segment_id = 513;
		decoded.expected_generation = 9;
		decoded.slot_offset = 4;
		decoded.wrap = 2;
		decoded.xid = 701;
		decoded.format_version = exact ? CLUSTER_UNDO_TT_ABORT_EXACT_VERSION : 0;
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, base.data),
					 CLUSTER_UNDO_HEADER_APPLY);
		UT_ASSERT_EQ(slot->status, TT_SLOT_ABORTED);
		UT_ASSERT(UBA_is_invalid(slot->first_undo_block));
		memset(untouched.data, 0x6a, BLCKSZ);
		result = untouched;
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
					 CLUSTER_UNDO_HEADER_ALREADY);
		UT_ASSERT(memcmp(result.data, untouched.data, BLCKSZ) == 0);
		decoded.kind = CLUSTER_UNDO_KIND_TT_SET_HEAD;
		decoded.opcode = XLOG_UNDO_TT_SLOT_SET_HEAD;
		decoded.format_version = 0;
		decoded.first_undo_block = uba_encode(513, 2, 4, 48);
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, base.data),
					 CLUSTER_UNDO_HEADER_APPLY);
		UT_ASSERT(memcmp(&slot->first_undo_block, &decoded.first_undo_block, sizeof(UBA)) == 0);
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
					 CLUSTER_UNDO_HEADER_ALREADY);

		set_release_record_fields(&decoded);
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, base.data),
					 CLUSTER_UNDO_HEADER_APPLY);
		UT_ASSERT_EQ(slot->flags, TT_SLOT_FLAG_CTRC_RELEASE_PROVEN);
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
					 CLUSTER_UNDO_HEADER_ALREADY);
		UT_ASSERT(memcmp(result.data, untouched.data, BLCKSZ) == 0);
		header->wrap_count++;
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, result.data),
					 CLUSTER_UNDO_HEADER_SKIP_STALE);
		UT_ASSERT(memcmp(result.data, untouched.data, BLCKSZ) == 0);
	}
}

UT_TEST(test_native_init_validates_real_image_before_file_mutation)
{
	struct {
		xl_cluster_undo_segment_init header;
		char image[BLCKSZ];
	} wal = { 0 };
	PGAlignedBlock image, before;

	wal.header.instance = 3;
	wal.header.segment_id = 513;
	for (int invalid = 0; invalid < 5; invalid++) {
		cluster_undo_segment_make_header_bytes(513, 3, image.data);
		if (invalid == 1)
			((UndoSegmentHeaderData *)image.data)->owner_instance = 2;
		if (invalid == 2)
			((UndoSegmentHeaderData *)image.data)->segment_id = 514;
		if (invalid == 3)
			((PageHeader)image.data)->pd_pagesize_version = 0;
		if (invalid == 4)
			((UndoSegmentHeaderData *)image.data)->wrap_count = 1;
		memcpy(wal.image, image.data, BLCKSZ);
		memset(disk.data, 0x5b, BLCKSZ);
		before = disk;
		reset_io();
		expect_panic = invalid != 0;
		if (setjmp(panic_jump) == 0) {
			apply_record(XLOG_UNDO_SEGMENT_INIT, &wal, sizeof(wal));
			UT_ASSERT(!expect_panic);
		}
		expect_panic = false;
		if (invalid == 0) {
			UT_ASSERT(cluster_undo_segment_header_seal(image.data));
			UT_ASSERT(memcmp(disk.data, image.data, BLCKSZ) == 0);
			UT_ASSERT_EQ(writes, 1);
			UT_ASSERT_EQ(syncs, 1);
			UT_ASSERT_EQ(dirsyncs, 1);
			UT_ASSERT_EQ(applies, 1);
		} else {
			UT_ASSERT_EQ(opens + extends + mkdirs + writes + syncs + applies, 0);
			UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
		}
	}
}

UT_TEST(test_native_reuse_image_generation_and_recycle_identity)
{
	struct {
		xl_undo_segment_reuse header;
		char image[BLCKSZ];
	} wal = { 0 };
	PGAlignedBlock image, before;
	xl_undo_segment_recycle recycle = { 0 };

	wal.header.instance = recycle.instance = 3;
	wal.header.segment_id = recycle.segment_id = 513;
	wal.header.old_generation = 8;
	wal.header.new_generation = 9;
	cluster_undo_segment_make_header_bytes(513, 3, image.data);
	((UndoSegmentHeaderData *)image.data)->wrap_count = 10;
	memcpy(wal.image, image.data, BLCKSZ);
	cluster_undo_segment_make_header_bytes(513, 3, disk.data);
	((UndoSegmentHeaderData *)disk.data)->wrap_count = 8;
	before = disk;
	reset_io();
	expect_panic = true;
	if (setjmp(panic_jump) == 0) {
		apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
		UT_ASSERT(false);
	}
	expect_panic = false;
	UT_ASSERT_EQ(opens + extends + mkdirs + writes + syncs + applies, 0);
	UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);

	disk = before;
	((UndoSegmentHeaderData *)disk.data)->owner_instance = 2;
	before = disk;
	recycle.expected_generation = 8;
	recycle.old_state = SEGMENT_COMMITTED;
	recycle.new_state = SEGMENT_RECYCLABLE;
	reset_io();
	expect_panic = true;
	if (setjmp(panic_jump) == 0) {
		apply_record(XLOG_UNDO_SEGMENT_RECYCLE, &recycle, sizeof(recycle));
		UT_ASSERT(false);
	}
	expect_panic = false;
	UT_ASSERT_EQ(writes + syncs + applies, 0);
	UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
}

UT_TEST(test_native_reuse_durability_and_stale_generation)
{
	struct {
		xl_undo_segment_reuse header;
		char image[BLCKSZ];
	} wal = { 0 };
	PGAlignedBlock image, before;

	wal.header.instance = 3;
	wal.header.segment_id = 513;
	wal.header.old_generation = 8;
	wal.header.new_generation = 9;
	cluster_undo_segment_make_header_bytes(513, 3, image.data);
	((UndoSegmentHeaderData *)image.data)->wrap_count = 9;
	memcpy(wal.image, image.data, BLCKSZ);
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	for (int generation = 8; generation <= 10; generation++) {
		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		((UndoSegmentHeaderData *)disk.data)->wrap_count = generation;
		before = disk;
		reset_io();
		apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
		if (generation <= 9) {
			UT_ASSERT_EQ(writes, 1);
			UT_ASSERT_EQ(syncs, 1);
			UT_ASSERT_EQ(dirsyncs, 1);
			UT_ASSERT_EQ(applies, 1);
			UT_ASSERT(memcmp(disk.data, image.data, BLCKSZ) == 0);
		} else {
			UT_ASSERT_EQ(writes + syncs + applies, 0);
			UT_ASSERT_EQ(skips, 1);
			UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
		}
		UT_ASSERT_EQ(closes, 1);
	}
}

static bool
try_replay_record(uint8 opcode, void *payload, uint32 length)
{
	volatile bool accepted = true;

	expect_panic = true;
	if (setjmp(panic_jump) == 0)
		apply_record(opcode, payload, length);
	else
		accepted = false;
	expect_panic = false;
	return accepted;
}

typedef struct ReuseWalFixture {
	xl_undo_segment_reuse record;
	char image[BLCKSZ];
} ReuseWalFixture;

static void
init_reuse_fixture(ReuseWalFixture *wal)
{
	PGAlignedBlock image;

	wal->record = (xl_undo_segment_reuse){ .segment_id = 513, .instance = 3,
										.old_generation = 8, .new_generation = 9 };
	cluster_undo_segment_make_header_bytes(513, 3, image.data);
	((UndoSegmentHeaderData *)image.data)->wrap_count = 9;
	memcpy(wal->image, image.data, BLCKSZ);
	cluster_undo_segment_make_header_bytes(513, 3, disk.data);
	((UndoSegmentHeaderData *)disk.data)->wrap_count = 8;
	UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
	reset_io();
}

/* Run both real TT transitions and model a completed block-zero write. */
static void
replay_abort_and_head(XLogRecPtr persisted_lsn)
{
	ClusterUndoDecoded op = { .kind = CLUSTER_UNDO_KIND_TT_ABORT, .opcode = XLOG_UNDO_TT_SLOT_ABORT,
							  .instance = 3, .segment_id = 513, .slot_offset = 4, .wrap = 2, .xid = 701 };

	UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&op, NULL, 0, disk.data, disk.data),
				 CLUSTER_UNDO_HEADER_APPLY);
	op.kind = CLUSTER_UNDO_KIND_TT_SET_HEAD;
	op.opcode = XLOG_UNDO_TT_SLOT_SET_HEAD;
	op.first_undo_block = uba_encode(513, 2, 4, 48);
	UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&op, NULL, 0, disk.data, disk.data),
				 CLUSTER_UNDO_HEADER_APPLY);
	PageSetLSNPreserveOrigin(disk.data, persisted_lsn);
	if (!XLogRecPtrIsInvalid(persisted_lsn))
		UT_ASSERT(PageSetLSNOrigin(disk.data, 2));
	UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
	durable = disk;
}

UT_TEST(test_repeat_reuse_preserves_new_generation_after_abort_and_set_head)
{
	const XLogRecPtr lsns[] = { 0x2200, 0x2000, InvalidXLogRecPtr };
	ReuseWalFixture wal;

	for (unsigned i = 0; i < lengthof(lsns); i++) {
		PGAlignedBlock saved;

		init_reuse_fixture(&wal);
		apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
		UT_ASSERT_EQ(applies, 1);
		replay_abort_and_head(lsns[i]);
		saved = durable;
		fixture_power_loss();
		reset_io();
		UT_ASSERT(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
		UT_ASSERT_EQ(writes + extends + applies, 0);
		UT_ASSERT_EQ(skips, 1);
		UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
		UT_ASSERT_EQ(header_unlocks, 1);
		UT_ASSERT_EQ(closes, 1);
		replay_abort_and_head(lsns[i]);
		UT_ASSERT_EQ(memcmp(durable.data, saved.data, BLCKSZ), 0);
	}
}

UT_TEST(test_repeat_reuse_preserves_released_aborted_slot_with_head)
{
	ReuseWalFixture wal;
	ClusterUndoDecoded release = { .instance = 3, .segment_id = 513, .slot_offset = 4,
								   .expected_generation = 9, .wrap = 2, .xid = 701 };
	ClusterUndoDecoded reuse = { .kind = CLUSTER_UNDO_KIND_SEGMENT_REUSE,
								 .opcode = XLOG_UNDO_SEGMENT_REUSE, .instance = 3, .segment_id = 513,
								 .expected_generation = 8, .new_generation = 9,
								 .has_payload = true, .has_fpi = true, .payload_length = BLCKSZ };
	PGAlignedBlock saved, out;
	TTSlot *slot = &((UndoSegmentHeaderData *)disk.data)->tt_slots[4];
	const UBA head = uba_encode(513, 2, 4, 48);

	init_reuse_fixture(&wal);
	apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
	replay_abort_and_head(0x2200);
	set_release_record_fields(&release);
	UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&release, NULL, 0, disk.data, disk.data),
				 CLUSTER_UNDO_HEADER_APPLY);
	UT_ASSERT_EQ(slot->flags, TT_SLOT_FLAG_CTRC_RELEASE_PROVEN);
	UT_ASSERT_EQ(memcmp(&slot->first_undo_block, &head, sizeof(head)), 0);
	UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
	saved = durable = disk;
	fixture_power_loss();
	reset_io();
	UT_ASSERT_EQ(cluster_undo_prepare_header_at_lsn_v1(
					 &reuse, (const uint8 *)wal.image, BLCKSZ, 0x2000, disk.data, out.data),
				 CLUSTER_UNDO_HEADER_ALREADY);
	UT_ASSERT(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
	UT_ASSERT_EQ(skips, 1);
	UT_ASSERT_EQ(extends + writes + applies, 0);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(dirsyncs, 1);
	UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
	UT_ASSERT_EQ(memcmp(durable.data, saved.data, BLCKSZ), 0);
}

UT_TEST(test_repeat_reuse_preserves_progress_without_an_undo_head)
{
	ReuseWalFixture wal;
	PGAlignedBlock saved;

	init_reuse_fixture(&wal);
	apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
	reset_io();
	cluster_tt_durable_redo_bind_slot(3, 513, 9, 4, 2, 701);
	UT_ASSERT_EQ(((UndoSegmentHeaderData *)disk.data)->tt_slots[4].status, TT_SLOT_ACTIVE);
	saved = disk;
	reset_io();
	UT_ASSERT(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
	UT_ASSERT_EQ(writes + extends, 0);
	UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
}

UT_TEST(test_repeat_reuse_preserves_retired_slot_without_an_owner)
{
	ReuseWalFixture wal;
	PGAlignedBlock saved;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

	init_reuse_fixture(&wal);
	apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
	header->tt_slots[47].status = TT_SLOT_RECYCLABLE;
	UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
	saved = disk;
	reset_io();
	UT_ASSERT(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
	UT_ASSERT_EQ(writes + extends, 0);
	UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
}

UT_TEST(test_repeat_reuse_rejects_unproven_progress)
{
	enum { EARLY_LSN, OLD_GENERATION, WRONG_SEGMENT, TORN_HEAD, UNSEALED_HEAD, WRONG_SLOT, FOREIGN_LSN, UNKNOWN_FLAG, UNUSED_HEAD };
	ReuseWalFixture wal;

	for (int fault = EARLY_LSN; fault <= UNUSED_HEAD; fault++) {
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;
		PGAlignedBlock saved;

		init_reuse_fixture(&wal);
		apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
		replay_abort_and_head(fault == EARLY_LSN ? 0x1fff : 0x2200);
		if (fault == OLD_GENERATION)
			header->wrap_count = 8;
		if (fault == WRONG_SEGMENT)
			header->segment_id++;
		if (fault == WRONG_SLOT)
			header->tt_slots[4].first_undo_block = uba_encode(513, 2, 5, 48);
		if (fault == FOREIGN_LSN)
			UT_ASSERT(PageSetLSNOrigin(disk.data, 1));
		if (fault == UNKNOWN_FLAG)
			header->tt_slots[4].flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN | 0x80;
		if (fault == UNUSED_HEAD)
			header->tt_slots[4].status = TT_SLOT_UNUSED;
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		if (fault == TORN_HEAD)
			disk.data[BLCKSZ - 1] ^= 1;
		if (fault == UNSEALED_HEAD)
			header->pd_checksum = 0;
		saved = disk;
		reset_io();
		UT_ASSERT(!try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
		UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
		UT_ASSERT_EQ(writes + extends + syncs + applies + skips, 0);
	}
}

UT_TEST(test_unverified_new_generation_cannot_overwrite_record_allocation)
{
	ReuseWalFixture wal;
	PGAlignedBlock saved;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

	init_reuse_fixture(&wal);
	apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
	header->tail_block = 1;
	header->pd_checksum = 0;
	saved = disk;
	reset_io();
	UT_ASSERT(!try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
	UT_ASSERT_EQ(writes + extends + syncs, 0);
	UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
}

UT_TEST(test_repeat_reuse_requires_complete_durable_file)
{
	ReuseWalFixture wal;
	PGAlignedBlock saved;

	for (int sync_failure = 0; sync_failure <= 1; sync_failure++) {
		init_reuse_fixture(&wal);
		apply_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal));
		replay_abort_and_head(0x2200);
		saved = disk;
		reset_io();
		if (sync_failure)
			fail_sync = true;
		else
			predecessor_stat.st_size--;
		UT_ASSERT(!try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
		UT_ASSERT_EQ(writes + extends + skips + applies, 0);
		UT_ASSERT_EQ(header_unlocks, 1);
		UT_ASSERT_EQ(closes, 1);
		UT_ASSERT_EQ(memcmp(disk.data, saved.data, BLCKSZ), 0);
	}
}

UT_TEST(test_reuse_wal_image_requires_all_unused_slots_and_zero_active_count)
{
	ReuseWalFixture wal;

	for (int fault = 0; fault < 3; fault++) {
		PGAlignedBlock image, before;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)image.data;

		init_reuse_fixture(&wal);
		before = disk;
		memcpy(image.data, wal.image, BLCKSZ);
		header->tt_active_count = fault == 1 ? 0 : 1;
		if (fault != 0)
			header->tt_slots[47].status = fault == 1 ? TT_SLOT_ABORTED : TT_SLOT_ACTIVE;
		UT_ASSERT(cluster_undo_segment_header_seal(image.data));
		memcpy(wal.image, image.data, BLCKSZ);
		UT_ASSERT(!try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)));
		UT_ASSERT_EQ(opens + header_locks + writes + extends + applies, 0);
		UT_ASSERT_EQ(memcmp(disk.data, before.data, BLCKSZ), 0);
	}
}

UT_TEST(test_native_torn_tt32_reuse_requires_empty_identifiable_slots)
{
	struct {
		xl_undo_segment_reuse header;
		uint8 image[BLCKSZ];
	} wal = { 0 };
	PGAlignedBlock image, before;

	wal.header.instance = 3;
	wal.header.segment_id = 513;
	wal.header.old_generation = 8;
	wal.header.new_generation = 9;
	cluster_undo_segment_make_header_bytes(513, 3, image.data);
	((UndoSegmentHeaderData *)image.data)->wrap_count = 9;
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	memcpy(wal.image, image.data, BLCKSZ);
	for (int fault = 0; fault < 6; fault++) {
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 8;
		if (fault == 1)
			header->tt_slots[47].first_undo_block = uba_encode(513, 1, 47, 0);
		if (fault == 2)
			header->tt_slots_count--;
		if (fault == 3)
			header->segment_id = 514;
		if (fault == 4)
			header->owner_instance = 2;
		if (fault == 5)
			header->wrap_count = 7;
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		disk.data[BLCKSZ - 1] ^= 1;
		before = disk;
		reset_io();
		UT_ASSERT_EQ(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)), fault == 0);
		UT_ASSERT_EQ(writes, fault == 0);
		UT_ASSERT_EQ(syncs, fault == 0);
		UT_ASSERT_EQ(extends, fault == 0);
		UT_ASSERT_EQ(applies, fault == 0);
		UT_ASSERT_EQ(memcmp(disk.data, fault == 0 ? image.data : before.data, BLCKSZ), 0);
		UT_ASSERT_EQ(header_locks, 1);
		UT_ASSERT_EQ(header_unlocks, 1);
		UT_ASSERT_EQ(closes, 1);
	}
}

UT_TEST(test_native_reuse_requires_a_complete_predecessor_or_verified_eof)
{
	enum {
		SHORT_READ,
		READ_ERROR,
		NONEMPTY_EOF,
		EOF_WITH_ERROR,
		STAT_ERROR,
		NONREGULAR,
		WRONG_SEGMENT,
		WRONG_OWNER,
		BAD_LAYOUT,
		TOO_MANY_ACTIVE,
		BAD_NEXT_SLOT,
		ACTIVE_OLD,
		UNKNOWN_STATUS_OLD,
		INVALID_STATUS_OLD,
		HEAD_OLD,
		HEAD_NEW,
		TORN_WITH_HEAD,
		TORN_STALE,
		ZERO_PAGE,
		CLEAN_EOF
	};
	struct {
		xl_undo_segment_reuse header;
		char image[BLCKSZ];
	} wal = { 0 };

	wal.header.instance = 3;
	wal.header.segment_id = 513;
	wal.header.old_generation = 8;
	wal.header.new_generation = 9;
	cluster_undo_segment_make_header_bytes(513, 3, wal.image);
	((UndoSegmentHeaderData *)wal.image)->wrap_count = 9;

	for (int fault = SHORT_READ; fault <= CLEAN_EOF; fault++) {
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;
		PGAlignedBlock before;

		reset_io();
		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = fault == TORN_STALE ? 10 : fault == HEAD_NEW ? 9 : 8;
		if (fault == WRONG_SEGMENT)
			header->segment_id++;
		if (fault == WRONG_OWNER)
			header->owner_instance--;
		if (fault == BAD_LAYOUT)
			header->_pad_57[0] = 0xff;
		if (fault == TOO_MANY_ACTIVE)
			header->tt_active_count = TT_SLOTS_PER_SEGMENT + 1;
		if (fault == BAD_NEXT_SLOT)
			header->tt_next_free_slot = TT_SLOTS_PER_SEGMENT + 1;
		if (fault == ACTIVE_OLD || fault == UNKNOWN_STATUS_OLD || fault == INVALID_STATUS_OLD) {
			header->segment_state = SEGMENT_RECYCLABLE;
			header->tt_slots[47].xid = 2048;
			header->tt_slots[47].status = TT_SLOT_ACTIVE;
			if (fault == UNKNOWN_STATUS_OLD)
				header->tt_slots[47].status = TT_SLOT_RECYCLABLE + 1;
			if (fault == INVALID_STATUS_OLD)
				header->tt_slots[47].status = TT_SLOT_INVALID;
			header->tt_active_count = fault == ACTIVE_OLD ? 1 : 0;
		}
		if (fault == HEAD_OLD || fault == HEAD_NEW || fault == TORN_WITH_HEAD)
			header->tt_slots[47].first_undo_block = uba_encode(513, 1, 47, 0);
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		if (fault == TORN_WITH_HEAD || fault == TORN_STALE)
			disk.data[BLCKSZ - 1] ^= 1;
		if (fault == ZERO_PAGE)
			memset(disk.data, 0, BLCKSZ);
		if (fault == SHORT_READ)
			read_length = BLCKSZ - 1;
		if (fault == READ_ERROR) {
			read_length = -1;
			read_errno = EIO;
		}
		if ((fault >= NONEMPTY_EOF && fault <= NONREGULAR) || fault == CLEAN_EOF) {
			read_length = 0;
			predecessor_stat.st_size = fault == NONEMPTY_EOF ? BLCKSZ : 0;
			predecessor_stat.st_mode = fault == NONREGULAR ? S_IFDIR : S_IFREG;
			fail_stat = fault == STAT_ERROR;
			read_errno = fault == EOF_WITH_ERROR ? EIO : 0;
		}
		before = disk;
		UT_ASSERT_EQ(try_replay_record(XLOG_UNDO_SEGMENT_REUSE, &wal, sizeof(wal)),
					 fault == CLEAN_EOF);
		UT_ASSERT_EQ(extends, fault == CLEAN_EOF);
		UT_ASSERT_EQ(writes, fault == CLEAN_EOF);
		UT_ASSERT_EQ(syncs, fault == CLEAN_EOF);
		UT_ASSERT_EQ(dirsyncs, fault == CLEAN_EOF);
		UT_ASSERT_EQ(applies, fault == CLEAN_EOF);
		UT_ASSERT_EQ(skips, 0);
		if (fault != CLEAN_EOF)
			UT_ASSERT_EQ(memcmp(disk.data, before.data, BLCKSZ), 0);
		UT_ASSERT_EQ(closes, 1);
		UT_ASSERT_EQ(header_locks, 1);
		UT_ASSERT_EQ(header_unlocks, 1);
		UT_ASSERT(!header_locked);
	}
}

UT_TEST(test_private_header_decision_preserves_native_generation_and_output)
{
	ClusterUndoDecoded decoded = { 0 };
	PGAlignedBlock image, base, output, unchanged;

	decoded.kind = CLUSTER_UNDO_KIND_SEGMENT_REUSE;
	decoded.opcode = XLOG_UNDO_SEGMENT_REUSE;
	decoded.instance = 3;
	decoded.segment_id = 513;
	decoded.expected_generation = 8;
	decoded.new_generation = 9;
	decoded.has_payload = decoded.has_fpi = true;
	decoded.payload_length = BLCKSZ;
	cluster_undo_segment_make_header_bytes(513, 3, image.data);
	((UndoSegmentHeaderData *)image.data)->wrap_count = 9;
	memset(unchanged.data, 0x7d, BLCKSZ);
	for (int generation = 7; generation <= 10; generation++) {
		ClusterUndoHeaderPrepareResultV1 result;

		cluster_undo_segment_make_header_bytes(513, 3, base.data);
		((UndoSegmentHeaderData *)base.data)->wrap_count = generation;
		output = unchanged;
		result = cluster_undo_prepare_header_v1(&decoded, (const uint8 *)image.data, BLCKSZ,
												base.data, output.data);
		UT_ASSERT_EQ(result, generation == 7	? CLUSTER_UNDO_HEADER_BLOCKED
							 : generation == 10 ? CLUSTER_UNDO_HEADER_SKIP_STALE
												: CLUSTER_UNDO_HEADER_APPLY);
		UT_ASSERT(memcmp(output.data,
						 generation == 8 || generation == 9 ? image.data : unchanged.data, BLCKSZ)
				  == 0);
	}
	decoded.expected_generation = UINT32_MAX;
	decoded.new_generation = 0;
	UT_ASSERT(!cluster_undo_preflight(&decoded));
	decoded.kind = CLUSTER_UNDO_KIND_SEGMENT_RECYCLE;
	decoded.opcode = XLOG_UNDO_SEGMENT_RECYCLE;
	decoded.expected_generation = 8;
	decoded.has_payload = decoded.has_fpi = false;
	decoded.payload_length = 0;
	decoded.old_state = SEGMENT_COMMITTED;
	decoded.new_state = SEGMENT_RECYCLABLE;
	for (int state = SEGMENT_ALLOCATED; state <= SEGMENT_RECYCLABLE; state++) {
		cluster_undo_segment_make_header_bytes(513, 3, base.data);
		((UndoSegmentHeaderData *)base.data)->wrap_count = 8;
		((UndoSegmentHeaderData *)base.data)->segment_state = state;
		((UndoSegmentHeaderData *)base.data)->tt_slots[1].xid = 31;
		output = base;
		((UndoSegmentHeaderData *)output.data)->segment_state = SEGMENT_RECYCLABLE;
		UT_ASSERT_EQ(cluster_undo_prepare_header_v1(&decoded, NULL, 0, base.data, base.data),
					 CLUSTER_UNDO_HEADER_APPLY);
		UT_ASSERT(memcmp(base.data, output.data, BLCKSZ) == 0);
	}
}

UT_TEST(test_native_recycle_fsync_failure_does_not_report_completion)
{
	xl_undo_segment_recycle record = { 0 };

	record.instance = 3;
	record.segment_id = 513;
	record.expected_generation = 8;
	record.old_state = SEGMENT_COMMITTED;
	record.new_state = SEGMENT_RECYCLABLE;
	cluster_undo_segment_make_header_bytes(513, 3, disk.data);
	((UndoSegmentHeaderData *)disk.data)->wrap_count = 8;
	reset_io();
	fail_sync = expect_panic = true;
	if (setjmp(panic_jump) == 0) {
		apply_record(XLOG_UNDO_SEGMENT_RECYCLE, &record, sizeof(record));
		UT_ASSERT(false);
	}
	fail_sync = expect_panic = false;
	UT_ASSERT_EQ(writes, 1);
	UT_ASSERT_EQ(syncs, 1);
	UT_ASSERT_EQ(closes, 1);
	UT_ASSERT_EQ(applies + skips + dirsyncs, 0);
}

UT_TEST(test_native_exact_commit_rejects_bad_header_before_write)
{
	for (int fault = 0; fault < 4; fault++) {
		PGAlignedBlock before;
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 8;
		header->tt_slots[4].xid = 802;
		header->tt_slots[4].wrap = 7;
		header->tt_slots[4].status = TT_SLOT_ACTIVE;
		if (fault == 1)
			header->pd_pagesize_version = 0;
		if (fault == 2)
			header->segment_size_bytes = 0;
		if (fault == 3)
			header->pd_flags &= ~PD_UNDO_SEG_HEADER;
		before = disk;
		reset_io();
		expect_panic = fault != 0;
		if (setjmp(panic_jump) == 0) {
			cluster_tt_durable_redo_stamp_slot_exact(3, 513, 8, 4, 7, 802, 999);
			UT_ASSERT_EQ(fault, 0);
		}
		expect_panic = false;
		if (fault != 0) {
			UT_ASSERT_EQ(writes + syncs + applies, 0);
			UT_ASSERT(memcmp(disk.data, before.data, BLCKSZ) == 0);
		} else {
			UT_ASSERT_EQ(header->tt_slots[4].status, TT_SLOT_COMMITTED);
			UT_ASSERT_EQ(header->tt_slots[4].commit_scn, 999);
			UT_ASSERT_EQ(writes, 1);
			UT_ASSERT_EQ(syncs, 1);
		}
		UT_ASSERT_EQ(closes, 1);
	}
}

UT_TEST(test_native_header_writers_seal_full_pages)
{
	for (int kind = 0; kind < 6; kind++) {
		struct { xl_undo_segment_reuse record; char image[BLCKSZ]; } reuse = { 0 };
		struct { xl_cluster_undo_segment_init record; char image[BLCKSZ]; } init = { 0 };
		xl_undo_segment_recycle recycle = { 0 };
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 8;
		if (kind == 2 || kind == 3) {
			header->tt_slots[4].xid = 802;
			header->tt_slots[4].wrap = 7;
			header->tt_slots[4].status = TT_SLOT_ACTIVE;
		}
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		reset_io();
		if (kind == 0) {
			init.record.instance = 3;
			init.record.segment_id = 513;
			cluster_undo_segment_make_header_bytes(513, 3, init.image);
			apply_record(XLOG_UNDO_SEGMENT_INIT, &init, sizeof(init));
		} else if (kind == 1)
			cluster_tt_durable_redo_bind_slot(3, 513, 8, 4, 7, 802);
		else if (kind == 2)
			cluster_tt_durable_redo_stamp_slot(3, 513, 4, 7, 802, 999);
		else if (kind == 3)
			cluster_tt_durable_redo_stamp_slot_exact(3, 513, 8, 4, 7, 802, 999);
		else if (kind == 4) {
			recycle.instance = 3;
			recycle.segment_id = 513;
			recycle.expected_generation = 8;
			recycle.old_state = SEGMENT_COMMITTED;
			recycle.new_state = SEGMENT_RECYCLABLE;
			apply_record(XLOG_UNDO_SEGMENT_RECYCLE, &recycle, sizeof(recycle));
		} else {
			reuse.record.instance = 3;
			reuse.record.segment_id = 513;
			reuse.record.old_generation = 8;
			reuse.record.new_generation = 9;
			cluster_undo_segment_make_header_bytes(513, 3, reuse.image);
			((UndoSegmentHeaderData *)reuse.image)->wrap_count = 9;
			apply_record(XLOG_UNDO_SEGMENT_REUSE, &reuse, sizeof(reuse));
		}
		UT_ASSERT_EQ(writes, 1);
		UT_ASSERT_EQ(last_write_length, BLCKSZ);
		UT_ASSERT_EQ(cluster_undo_segment_header_integrity(disk.data), CLUSTER_UNDO_HEADER_VALID);
		UT_ASSERT_EQ(header_locks, 1);
		UT_ASSERT_EQ(header_unlocks, 1);
		UT_ASSERT(!header_locked);
	}
}

UT_TEST(test_native_delta_rejects_corrupt_header_before_identity)
{
	for (int kind = 0; kind < 4; kind++) {
		PGAlignedBlock before;
		xl_undo_segment_recycle recycle = { 0 };
		UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)disk.data;

		cluster_undo_segment_make_header_bytes(513, 3, disk.data);
		header->wrap_count = 8;
		if (kind != 0) {
			header->tt_slots[4].xid = 802;
			header->tt_slots[4].wrap = 7;
			header->tt_slots[4].status = TT_SLOT_ACTIVE;
		}
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		disk.data[BLCKSZ - 1] ^= 1;
		before = disk;
		reset_io();
		expect_panic = true;
		if (setjmp(panic_jump) == 0) {
			if (kind == 0)
				cluster_tt_durable_redo_bind_slot(3, 513, 8, 4, 7, 802);
			else if (kind == 1)
				cluster_tt_durable_redo_stamp_slot(3, 513, 4, 7, 802, 999);
			else if (kind == 2)
				cluster_tt_durable_redo_stamp_slot_exact(3, 513, 8, 4, 7, 802, 999);
			else {
				recycle.instance = 3;
				recycle.segment_id = 513;
				recycle.expected_generation = 8;
				recycle.old_state = SEGMENT_COMMITTED;
				recycle.new_state = SEGMENT_RECYCLABLE;
				apply_record(XLOG_UNDO_SEGMENT_RECYCLE, &recycle, sizeof(recycle));
			}
			UT_ASSERT(false);
		}
		expect_panic = false;
		UT_ASSERT_EQ(writes + syncs + applies, 0);
		UT_ASSERT(memcmp(before.data, disk.data, BLCKSZ) == 0);
		UT_ASSERT_EQ(header_locks, header_unlocks);
		UT_ASSERT(!header_locked);
	}
}

int
main(void)
{
	UT_PLAN(24);
	UT_RUN(test_repeat_reuse_preserves_new_generation_after_abort_and_set_head);
	UT_RUN(test_repeat_reuse_preserves_released_aborted_slot_with_head);
	UT_RUN(test_repeat_reuse_preserves_progress_without_an_undo_head);
	UT_RUN(test_repeat_reuse_preserves_retired_slot_without_an_owner);
	UT_RUN(test_repeat_reuse_rejects_unproven_progress);
	UT_RUN(test_unverified_new_generation_cannot_overwrite_record_allocation);
	UT_RUN(test_repeat_reuse_requires_complete_durable_file);
	UT_RUN(test_reuse_wal_image_requires_all_unused_slots_and_zero_active_count);
	UT_RUN(test_native_torn_tt32_reuse_requires_empty_identifiable_slots);
	UT_RUN(test_native_reuse_requires_a_complete_predecessor_or_verified_eof);
	UT_RUN(test_native_header_writers_seal_full_pages);
	UT_RUN(test_native_delta_rejects_corrupt_header_before_identity);
	UT_RUN(test_native_exact_commit_rejects_bad_header_before_write);
	UT_RUN(test_private_abort_head_release_and_exact_stale_results);
	UT_RUN(test_native_bind_uses_complete_header_identity_and_durable_slot);
	UT_RUN(test_native_bind_replay_over_own_terminal_skips);
	UT_RUN(test_native_replay_of_present_tt_state_survives_power_loss);
	UT_RUN(test_private_tt_header_sequence_and_unrelated_bytes);
	UT_RUN(test_private_tt_header_refuses_identity_and_conflicting_predecessor);
	UT_RUN(test_native_init_validates_real_image_before_file_mutation);
	UT_RUN(test_native_reuse_image_generation_and_recycle_identity);
	UT_RUN(test_native_reuse_durability_and_stale_generation);
	UT_RUN(test_private_header_decision_preserves_native_generation_and_output);
	UT_RUN(test_native_recycle_fsync_failure_does_not_report_completion);
	UT_DONE();
	return ut_failed_count != 0;
}

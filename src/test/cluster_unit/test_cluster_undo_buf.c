/*-------------------------------------------------------------------------
 *
 * test_cluster_undo_buf.c
 *	  pgrac spec-3.18 D1 — undo buffer pool unit tests.
 *
 *	  Links the real cluster_undo_buf.o and stubs the PG primitives it
 *	  references (ShmemInitStruct -> malloc, LWLock* -> no-op single-threaded,
 *	  cluster_undo_smgr_{read,write}_block -> capture/replay).  Verifies the
 *	  pool LOGIC (interface-lock v1.1):
 *	    U1  writeback_allowed() == false (D1 alpha gate)
 *	    U2  block 0 is NOT poolable (pin returns NULL -> caller direct path)
 *	    U3  miss reads via smgr once;  same block then hits (no 2nd read)
 *	    U4  mark_dirty write-throughs with do_fsync=false (NOT per-unpin fsync)
 *	    U5  data round-trips (modify under EXCLUSIVE pin -> write-through bytes)
 *	    U6  eviction reuses a slot when the pool is full of unpinned blocks
 *
 *	  Concurrency + the fail-closed pool-exhausted ERROR path are covered by
 *	  the integration e2e (the undo write path running on the pool), not here.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_undo_buf.c
 *
 * NOTES
 *	  pgrac-original file.
 *	  Spec: spec-3.18-write-path-performance-overhaul.md (v0.6 RE-SCOPE)
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1

#include "postgres.h"
#include "miscadmin.h"
#include "access/xlog.h"
#include "catalog/pg_tablespace_d.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "cluster/cluster_conf.h" /* ClusterConf type for the single-node latch stub */
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_tt_startup.h"
#include "cluster/cluster_undo_format.h"
#include "cluster/cluster_undo_record.h"
#include "cluster/cluster_undo_smgr.h"
#include "cluster/storage/cluster_undo_block0.h"
#include "cluster/storage/cluster_undo_buf.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/memutils.h"
#include "utils/resowner.h"

#undef printf
#undef fprintf
#undef snprintf
#undef sprintf
#undef vsnprintf
#undef vfprintf
#undef vprintf
#undef vsprintf
#undef strerror
#undef strerror_r

#include "unit_test.h"


UT_DEFINE_GLOBALS();

/*
 * Self-node stub: cluster_undo_buf.o now derives the undo path intent via the
 * cluster_undo_intent_for_owner inline (spec-5.22b D2-2), which reads
 * cluster_node_id.  The buffer-pool unit exercises own-instance segments, so
 * node 0 keeps every smgr call on the RUNTIME_SHARED (own) branch.
 */
int cluster_node_id = 0;
bool cluster_shared_config = false;
/* Linked block-zero observer is not called by this DATA-pool fixture. */
bool IsUnderPostmaster = false;
BackendType MyBackendType = B_INVALID;
AuxProcType MyAuxProcType = NotAnAuxProcess;

bool
cluster_semantic_normal_start_closed(void)
{
	/* This DATA-pool fixture cannot assert a normal-start barrier. */
	return false;
}

uint64
GetSystemIdentifier(void)
{
	/* Resolving a startup root is outside this DATA-pool test. */
	abort();
}

ClusterR4PrerequisiteSnapshot
cluster_reconfig_r4_prerequisite_snapshot(void)
{
	ClusterR4PrerequisiteSnapshot snapshot;

	memset(&snapshot, 0, sizeof(snapshot));
	snapshot.status = CLUSTER_R4_PREREQUISITE_RF_DEFERRED;
	snapshot.target_node_id = -1;
	return snapshot;
}

bool
cluster_reconfig_r4_publish_ready(
	const ClusterR4PrerequisiteSnapshot *expected pg_attribute_unused())
{
	return false;
}

/* DATA pool operations must never request a startup-local TT capability. */
bool
cluster_tt_startup_local_context_valid(const ClusterTTStartupLocalContext *context pg_attribute_unused(),
									  uint8 owner_instance pg_attribute_unused())
{
	abort();
}

bool
cluster_undo_block0_current_startup_fenced_owned(void)
{
	return false;
}

ClusterUndoSmgrFinalState
cluster_undo_smgr_probe_segment(ClusterUndoPathIntent intent pg_attribute_unused(),
								uint32 segment_id pg_attribute_unused(),
								uint8 owner_instance pg_attribute_unused(),
								char block0[BLCKSZ] pg_attribute_unused())
{
	return CLUSTER_UNDO_SMGR_FINAL_ABSENT;
}

bool
cluster_undo_smgr_provision_temp_create(ClusterUndoPathIntent intent pg_attribute_unused(),
										uint32 segment_id pg_attribute_unused(),
										uint8 owner_instance pg_attribute_unused(),
										char temp_path[MAXPGPATH] pg_attribute_unused())
{
	return false;
}

ClusterUndoSmgrPublishResult
cluster_undo_smgr_provision_temp_publish(ClusterUndoPathIntent intent pg_attribute_unused(),
										 uint32 segment_id pg_attribute_unused(),
										 uint8 owner_instance pg_attribute_unused(),
										 const char *temp_path pg_attribute_unused(),
										 const char block0[BLCKSZ] pg_attribute_unused())
{
	return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
}

bool
cluster_undo_smgr_provision_temp_cleanup(ClusterUndoPathIntent intent pg_attribute_unused(),
										 uint32 segment_id pg_attribute_unused(),
										 uint8 owner_instance pg_attribute_unused(),
										 const char *temp_path pg_attribute_unused())
{
	return false;
}

/*
 * cluster_undo_block0_resident.o now registers process-local ResourceOwner
 * cleanup for every acquired frame/pin.  This standalone buffer-pool harness
 * does not exercise abort cleanup, but it must provide the backend globals and
 * allocation hooks used to register and retire those ownership records.
 */
ResourceOwner CurrentResourceOwner = (ResourceOwner)(uintptr_t)1;
ResourceOwner CurTransactionResourceOwner = NULL;
ResourceOwner TopTransactionResourceOwner = NULL;
ResourceOwner AuxProcessResourceOwner = NULL;
MemoryContext TopMemoryContext = (MemoryContext)(uintptr_t)1;

void *
MemoryContextAlloc(MemoryContext context pg_attribute_unused(), Size size)
{
	return malloc(size);
}

void
pfree(void *pointer)
{
	free(pointer);
}

void
RegisterResourceReleaseCallback(ResourceReleaseCallback callback pg_attribute_unused(),
								void *arg pg_attribute_unused())
{}

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

/* ----- GUC globals the pool reads ----- */
int cluster_undo_buffers = 4; /* small pool for evict testing */
bool cluster_undo_buffer_writeback = false;
/* spec-4.8ab D5: advisory boundary-check mode (default ON);  the pool reads it
 * via the header extern.  ON so the eviction path exercises verdict accounting. */
int cluster_undo_writeback_boundary_check = CLUSTER_UNDO_WB_CHECK_ON;

/*
 * spec-3.18 D7 -- flush_dirty_slot() calls pgstat_report_wait_start/_end for
 * WAIT_EVENT_CLUSTER_UNDO_BUF_FLUSH.  The inline helpers reference
 * my_wait_event_info (pgstat backend global); provide a file-static fake so the
 * standalone link resolves cleanly (mirrors test_cluster_ges.c).
 */
static uint32 ut_wait_event_info_storage = 0;
uint32 *my_wait_event_info = &ut_wait_event_info_storage;
volatile uint32 InterruptHoldoffCount = 0;

/* ----- single-node latch: cluster_conf_has_peers() reads ClusterConfShmem;
 * NULL => no peers => latch does not block write-back (U1-U6 are single-node). */
ClusterConf *ClusterConfShmem = NULL;

/* ----- shmem stub:  one malloc'd region, "found" on re-init ----- */
static void *shmem_buf = NULL;
static Size shmem_sz = 0;

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size, bool *foundPtr)
{
	if (shmem_buf == NULL) {
		shmem_buf = malloc(size);
		shmem_sz = size;
		memset(shmem_buf, 0, size);
		*foundPtr = false;
	} else
		*foundPtr = true;
	return shmem_buf;
}

/* ----- LWLock stubs (single-threaded test) ----- */
static LWLock *undo_test_conditionally_held_lock = NULL;
static bool undo_test_conditional_acquire_allowed = true;
static int resident_lock_acquires;
static int resident_lock_releases;

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}
bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	resident_lock_acquires++;
	return true;
}
void
LWLockRelease(LWLock *lock)
{
	resident_lock_releases++;
	if (undo_test_conditionally_held_lock == lock)
		undo_test_conditionally_held_lock = NULL;
}
bool
LWLockConditionalAcquire(LWLock *lock, LWLockMode mode pg_attribute_unused())
{
	if (!undo_test_conditional_acquire_allowed || undo_test_conditionally_held_lock != NULL)
		return false;
	undo_test_conditionally_held_lock = lock;
	return true;
}
bool
LWLockHeldByMe(LWLock *lock)
{
	return undo_test_conditionally_held_lock == lock;
}
bool
LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode)
{
	/* This fixture retains only the exclusive prepared-consume lock. */
	return mode == LW_EXCLUSIVE && LWLockHeldByMe(lock);
}

void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

/* spec-4.8ab D1 -- flush_dirty_slot / flush_all reference the injection skip
 * API (CLUSTER_INJECTION_POINT macro + should_skip) for the L3a/L3b boundary
 * tests;  U1-U9 never arm a point.  armed_count = 0 keeps the macro on its fast
 * path (run is never called), and should_skip always reports "not armed". */
int cluster_injection_armed_count = 0;
void
cluster_injection_run(const char *name pg_attribute_unused())
{}
bool
cluster_injection_should_skip(const char *name pg_attribute_unused())
{
	return false;
}

/* ----- Size arithmetic (real ones overflow-check; stubs suffice here) ----- */
Size
add_size(Size s1, Size s2)
{
	return s1 + s2;
}
Size
mul_size(Size s1, Size s2)
{
	return s1 * s2;
}

/* ----- PG_TRY/PG_FINALLY machinery (D2b hardening wraps flush_dirty_slot in
 * PG_TRY in the evict + flush_all paths; the U1-U6 tests never throw, so these
 * only resolve the standalone link). ----- */
sigjmp_buf *PG_exception_stack = NULL;
struct ErrorContextCallback *error_context_stack = NULL;
void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}

static bool undo_test_trap_error;
static sigjmp_buf undo_test_error_jump;
static int undo_test_error_level;
static int undo_test_sqlstate;

/* ----- elog/ereport stubs (only explicit invalid-publication cases raise) ----- */
bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	undo_test_error_level = elevel;
	return true;
}
bool
errstart_cold(int elevel, const char *domain pg_attribute_unused())
{
	return errstart(elevel, domain);
}
void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	if (undo_test_trap_error)
		siglongjmp(undo_test_error_jump, 1);
	abort(); /* no U1-U6 test reaches an error */
}
int
errcode(int sqlerrcode)
{
	undo_test_sqlstate = sqlerrcode;
	return 0;
}
int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

/*
 * spec-4.8ab D1 -- cluster_undo_boundary_violation() reads CritSectionCount to
 * choose PANIC vs ERROR.  The U1-U9 tests never reach the fail-closed helper
 * (write-back gated off / pure predicates), so a file-static fake resolves the
 * link.  The boundary helper's fail-closed behaviour is covered by TAP injection.
 */
volatile uint32 CritSectionCount = 0;

/* ----- smgr stubs:  capture writes, replay reads with a per-block marker ----- */
static int smgr_read_calls = 0;
static int smgr_read_fault;
static int smgr_write_calls = 0;
static int smgr_fsync_write_calls = 0; /* spec-4.8ab D2: write-back flush (do_fsync) */
static bool smgr_last_write_fsync = true;
static uint32 smgr_last_write_block = 0;
static char smgr_last_write_byte0 = 0;
static char smgr_last_write_image[BLCKSZ];
static void (*resident_fill_probe)(uint32 segment, uint8 owner, uint32 block);
static XLogRecPtr undo_test_flushed_lsn;

/* When enabled, use a real temporary segment for the savepoint checkpoint. */
static FILE *checkpoint_file;
static XLogRecPtr checkpoint_redo, checkpoint_durable, checkpoint_flush_limit;
static uint32 checkpoint_fail_sync_block;
static unsigned checkpoint_syncs;
static const PGAlignedBlock *checkpoint_concurrent_image;
static void checkpoint_publish(uint32 block_no, const PGAlignedBlock *image);

bool
cluster_undo_smgr_read_block(ClusterUndoPathIntent intent pg_attribute_unused(), uint32 segment_id,
							 uint8 owner_instance, uint32 block_no, char *buf)
{
	smgr_read_calls++;
	if (resident_fill_probe != NULL)
		resident_fill_probe(segment_id, owner_instance, block_no);
	if (smgr_read_fault == 1)
		return false;
	if (smgr_read_fault == 2)
		pg_re_throw();
	if (checkpoint_file != NULL)
		return segment_id == 1 && owner_instance == 1
			   && pread(fileno(checkpoint_file), buf, BLCKSZ, (off_t)block_no * BLCKSZ) == BLCKSZ;
	memset(buf, 0, BLCKSZ);
	buf[0] = (char)block_no; /* marker so we can tell which block was read */
	return true;
}

bool
cluster_undo_smgr_write_block(ClusterUndoPathIntent intent pg_attribute_unused(),
							  uint32 segment_id, uint8 owner_instance, uint32 block_no,
							  const char *buf, bool do_fsync)
{
	smgr_write_calls++;
	if (do_fsync)
		smgr_fsync_write_calls++;
	smgr_last_write_fsync = do_fsync;
	smgr_last_write_block = block_no;
	smgr_last_write_byte0 = buf[0];
	memcpy(smgr_last_write_image, buf, BLCKSZ);
	if (checkpoint_file != NULL) {
		if (checkpoint_concurrent_image != NULL) {
			const PGAlignedBlock *newer = checkpoint_concurrent_image;

			checkpoint_concurrent_image = NULL;
			checkpoint_publish(block_no, newer);
		}
		if (segment_id != 1 || owner_instance != 1 || !do_fsync
			|| pwrite(fileno(checkpoint_file), buf, BLCKSZ, (off_t)block_no * BLCKSZ) != BLCKSZ
			|| block_no == checkpoint_fail_sync_block || fsync(fileno(checkpoint_file)) != 0)
			return false;
		checkpoint_syncs++;
	}
	return true;
}

/* Checkpoint header-sync seams (F-D-29): U1-U9 write no header bytes, so the
 * block-zero region hands out nothing and these are never reached. */
bool
cluster_undo_smgr_fsync_header(ClusterUndoPathIntent intent pg_attribute_unused(),
							   uint32 segment_id pg_attribute_unused(),
							   uint8 owner_instance pg_attribute_unused())
{
	abort();
}
int
data_sync_elevel(int elevel)
{
	return elevel;
}
int
errcode_for_file_access(void)
{
	return 0;
}

/* File-backed checkpoints advance simulated durable WAL only to the selected limit. */
void
XLogFlush(XLogRecPtr record)
{
	undo_test_flushed_lsn = record;
	if (checkpoint_file != NULL)
		checkpoint_durable = Max(checkpoint_durable, Min(record, checkpoint_flush_limit));
}

/* Other pool fixtures model WAL that is already durable. */
XLogRecPtr
GetFlushRecPtr(TimeLineID *insertTLI)
{
	if (insertTLI)
		*insertTLI = 0;
	if (checkpoint_file != NULL)
		return checkpoint_durable;
	return (XLogRecPtr)UINT64CONST(0x7FFFFFFFFFFFFFFF);
}

/* Supply the selected cut for the checkpoint coverage re-scan. */
XLogRecPtr
GetRedoRecPtr(void)
{
	return checkpoint_file != NULL ? checkpoint_redo : InvalidXLogRecPtr;
}

/* Re-init the pool fresh for a test (forces a new malloc'd region). */
static void
fresh_pool(void)
{
	if (shmem_buf) {
		free(shmem_buf);
		shmem_buf = NULL;
	}
	smgr_read_calls = smgr_write_calls = smgr_fsync_write_calls = 0;
	resident_fill_probe = NULL;
	smgr_read_fault = 0;
	smgr_last_write_fsync = true;
	undo_test_flushed_lsn = InvalidXLogRecPtr;
	undo_test_trap_error = false;
	cluster_shared_config = false;
	undo_test_conditionally_held_lock = NULL;
	undo_test_conditional_acquire_allowed = true;
	cluster_undo_buf_shmem_init();
}


/* ===== U1 — writeback gate: off by default (GUC off) ===== */
UT_TEST(test_undo_buf_writeback_gated_off)
{
	fresh_pool();
	cluster_undo_buffer_writeback = false; /* default */
	ClusterConfShmem = NULL;			   /* single-node */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 0);
}


/* ===== U7 — D2b gate truth table: GUC + pool + single-node latch ===== */
UT_TEST(test_undo_buf_writeback_gate_truth_table)
{
	ClusterConf conf_two_nodes;

	fresh_pool(); /* pool exists (cluster_undo_buffers = 4) */

	/* GUC on + pool + single-node (no ClusterConfShmem) -> write-back ON. */
	cluster_undo_buffer_writeback = true;
	ClusterConfShmem = NULL;
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 1);

	/* HARD SINGLE-NODE LATCH: GUC on + pool but peered -> write-back OFF. */
	memset(&conf_two_nodes, 0, sizeof(conf_two_nodes));
	conf_two_nodes.node_count = 2;
	ClusterConfShmem = &conf_two_nodes;
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 0);

	/* node_count == 1 is still single-node -> write-back ON. */
	conf_two_nodes.node_count = 1;
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 1);

	/* GUC off -> OFF regardless of topology. */
	cluster_undo_buffer_writeback = false;
	ClusterConfShmem = NULL;
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 0);

	cluster_undo_buffer_writeback = false; /* restore default for later tests */
}


/* ===== U2 — block 0 is not poolable ===== */
UT_TEST(test_undo_buf_block0_not_poolable)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool();
	img = cluster_undo_buf_pin(1, 0, 0, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NULL(img); /* caller falls back to direct smgr */
	UT_ASSERT_EQ(pin.slot, -1);
	UT_ASSERT_EQ(smgr_read_calls, 0); /* block 0 never touches the pool */
}


/* ===== U3 — miss reads once, then hits ===== */
UT_TEST(test_undo_buf_miss_then_hit)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool();

	img = cluster_undo_buf_pin(1, 0, 5, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	UT_ASSERT_EQ(smgr_read_calls, 1);			 /* disk read on miss */
	UT_ASSERT_EQ((int)(unsigned char)img[0], 5); /* read the right block */
	cluster_undo_buf_unpin(&pin);

	img = cluster_undo_buf_pin(1, 0, 5, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	UT_ASSERT_EQ(smgr_read_calls, 1); /* hit — no second read */
	UT_ASSERT_EQ((int)cluster_undo_buf_get_hit_count(), 1);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_miss_count(), 1);
	cluster_undo_buf_unpin(&pin);
}


/* ===== Spec 8.4 D4 — origin serves only an already-resident DATA image =====
 *
 * The kind-4 DATA0 origin path must never turn a cache miss into shared-disk
 * I/O.  Prime one exact image through the ordinary read-through API, then
 * prove the resident-only copy succeeds without another smgr read.  An
 * unseen key and block 0 both fail without changing the destination or
 * touching smgr.
 */
UT_TEST(test_undo_buf_copy_resident_never_fills_on_miss)
{
	ClusterUndoBufPin pin;
	char expected[BLCKSZ];
	char copied[BLCKSZ];
	char *img;

	fresh_pool();
	img = cluster_undo_buf_pin(7, 0, 5, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(img);
	memset(expected, 0x5a, sizeof(expected));
	memcpy(img, expected, sizeof(expected));
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ(smgr_read_calls, 1);

	smgr_read_calls = 0;
	memset(copied, 0xa5, sizeof(copied));
	UT_ASSERT(cluster_undo_buf_copy_resident(7, 0, 5, copied));
	UT_ASSERT_EQ(memcmp(copied, expected, sizeof(copied)), 0);
	UT_ASSERT_EQ(smgr_read_calls, 0);

	memset(copied, 0xa5, sizeof(copied));
	UT_ASSERT(!cluster_undo_buf_copy_resident(7, 0, 6, copied));
	UT_ASSERT_EQ((int)(unsigned char)copied[0], 0xa5);
	UT_ASSERT_EQ(smgr_read_calls, 0);

	UT_ASSERT(!cluster_undo_buf_copy_resident(7, 0, 0, copied));
	UT_ASSERT_EQ((int)(unsigned char)copied[0], 0xa5);
	UT_ASSERT_EQ(smgr_read_calls, 0);
}


/* Catch a wrong refusal category, changed destination, new I/O, or an extra
 * lock in the observed path. The real pool and legacy bool share the same
 * exact fixture; only OS/backend primitives are stubbed. */
static void
check_resident_observation(uint32 segment, uint8 owner, uint32 block, bool null_dst,
						   ClusterUndoBufResidentCopyResult want, bool copied, int locks)
{
	char dst[BLCKSZ], expected[BLCKSZ];
	int reads = smgr_read_calls, writes = smgr_write_calls;

	memset(expected, copied ? 0x5a : 0xa5, sizeof(expected));
	for (int entry = 0; entry < 3; entry++) {
		ClusterUndoBufResidentCopyResult result = CLUSTER_UNDO_BUF_RESIDENT_NOT_ATTEMPTED;
		bool actual;

		resident_lock_acquires = resident_lock_releases = 0;
		memset(dst, 0xa5, sizeof(dst));
		if (entry == 0)
			actual = cluster_undo_buf_copy_resident_observed(segment, owner, block,
															 null_dst ? NULL : dst, &result);
		else if (entry == 1)
			actual = cluster_undo_buf_copy_resident(segment, owner, block, null_dst ? NULL : dst);
		else
			actual = cluster_undo_buf_copy_resident_observed(segment, owner, block,
															 null_dst ? NULL : dst, NULL);
		UT_ASSERT_EQ(actual, copied);
		if (entry == 0)
			UT_ASSERT_EQ(result, want);
		UT_ASSERT_EQ(memcmp(dst, expected, sizeof(dst)), 0);
		UT_ASSERT_EQ(resident_lock_acquires, locks);
		UT_ASSERT_EQ(resident_lock_releases, locks);
		UT_ASSERT_EQ(smgr_read_calls, reads);
		UT_ASSERT_EQ(smgr_write_calls, writes);
	}
}

UT_TEST(test_resident_copy_observes_preflight_in_original_order)
{
	fresh_pool();
	check_resident_observation(7, 0, 5, true, CLUSTER_UNDO_BUF_RESIDENT_BAD_DESTINATION, false, 0);
	check_resident_observation(7, 0, 0, false, CLUSTER_UNDO_BUF_RESIDENT_BAD_BLOCK, false, 0);
	cluster_undo_buffers = 0;
	fresh_pool();
	check_resident_observation(7, 0, 0, true, CLUSTER_UNDO_BUF_RESIDENT_BAD_DESTINATION, false, 0);
	check_resident_observation(7, 0, 0, false, CLUSTER_UNDO_BUF_RESIDENT_BAD_BLOCK, false, 0);
	check_resident_observation(7, 0, 5, false, CLUSTER_UNDO_BUF_RESIDENT_DISABLED, false, 0);
	cluster_undo_buffers = 4;
	fresh_pool();
}

UT_TEST(test_resident_copy_miss_keeps_all_key_dimensions_distinct)
{
	ClusterUndoBufPin pin;
	char *image;

	fresh_pool();
	image = cluster_undo_buf_pin(7, 0, 5, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(image);
	memset(image, 0x5a, BLCKSZ);
	cluster_undo_buf_unpin(&pin);
	check_resident_observation(8, 0, 5, false, CLUSTER_UNDO_BUF_RESIDENT_MISS, false, 1);
	check_resident_observation(7, 1, 5, false, CLUSTER_UNDO_BUF_RESIDENT_MISS, false, 1);
	check_resident_observation(7, 0, 6, false, CLUSTER_UNDO_BUF_RESIDENT_MISS, false, 1);
}

static void
check_in_progress_fill(uint32 segment, uint8 owner, uint32 block)
{
	/* Invoked by smgr after the real pool reserves the exact slot and drops
	 * its map lock. Resident copy must refuse before acquiring content. */
	check_resident_observation(segment, owner, block, false, CLUSTER_UNDO_BUF_RESIDENT_FILLING,
							   false, 1);
}

UT_TEST(test_resident_copy_observes_fill_without_joining_or_reading)
{
	ClusterUndoBufPin pin;
	char *image;

	fresh_pool();
	resident_fill_probe = check_in_progress_fill;
	image = cluster_undo_buf_pin(7, 0, 5, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	resident_fill_probe = NULL;
	UT_ASSERT_NOT_NULL(image);
	UT_ASSERT_EQ(smgr_read_calls, 1);
	memset(image, 0x5a, BLCKSZ);
	cluster_undo_buf_unpin(&pin);
	check_resident_observation(7, 0, 5, false, CLUSTER_UNDO_BUF_RESIDENT_COPIED, true, 2);
}

UT_TEST(test_resident_copy_observation_preserves_copy_and_releases_pin)
{
	ClusterUndoBufPin pin;
	char *image;

	fresh_pool();
	image = cluster_undo_buf_pin(7, 0, 5, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(image);
	memset(image, 0x5a, BLCKSZ);
	cluster_undo_buf_unpin(&pin);
	check_resident_observation(7, 0, 5, false, CLUSTER_UNDO_BUF_RESIDENT_COPIED, true, 2);
	/* Enough replacements to require the copied slot to be evictable. */
	for (uint32 block = 6; block < 14; block++) {
		image = cluster_undo_buf_pin(7, 0, block, CLUSTER_UNDO_BUF_SHARED, &pin);
		UT_ASSERT_NOT_NULL(image);
		cluster_undo_buf_unpin(&pin);
	}
	check_resident_observation(7, 0, 5, false, CLUSTER_UNDO_BUF_RESIDENT_MISS, false, 1);
}


/* A heap caller may not wait for the undo DATA content lock.  Contention must
 * be reported before CTRC APPLY; after an exact conditional lock succeeds,
 * the prepared image is installed through that held lock and remains visible
 * in the same resident slot. */
UT_TEST(test_undo_buf_prepared_consume_lock_window)
{
	ClusterUndoBufPin pin;
	char successor[BLCKSZ];
	char copied[BLCKSZ];
	char *img;
	int ref_slot;

	fresh_pool();
	img = cluster_undo_buf_pin(9, 0, 7, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	ref_slot = pin.slot;
	cluster_undo_buf_addref(&pin);
	cluster_undo_buf_unpin(&pin);

	undo_test_conditional_acquire_allowed = false;
	UT_ASSERT(!cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 0, 7));
	undo_test_conditional_acquire_allowed = true;
	UT_ASSERT(!cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 0, 8));
	UT_ASSERT(cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 0, 7));

	memset(successor, 0x6d, sizeof(successor));
	cluster_undo_buf_install_ref_locked(ref_slot, 9, 0, 7, successor);
	cluster_undo_buf_unlock_ref(ref_slot);
	memset(copied, 0, sizeof(copied));
	UT_ASSERT(cluster_undo_buf_copy_resident(9, 0, 7, copied));
	UT_ASSERT_EQ(memcmp(copied, successor, sizeof(copied)), 0);
	cluster_undo_buf_unref_slot(ref_slot);
}


/* The native prepared receipt uses the original checkpoint/eviction owner,
 * even when the legacy peered/GUC write-back switch is off.  Missing dirty
 * publication would make the checkpoint silently leave the new UBA on disk. */
UT_TEST(test_native_prepared_undo_is_checkpoint_visible_with_legacy_gate_off)
{
	ClusterConf conf = { 0 };
	ClusterUndoBufPin pin;
	PGAlignedBlock successor = { 0 };
	char copied[BLCKSZ];
	UndoBlockHeader *header = (UndoBlockHeader *)successor.data;
	int ref_slot;

	fresh_pool();
	conf.node_count = 4;
	ClusterConfShmem = &conf;
	cluster_undo_buffer_writeback = false;
	cluster_shared_config = true;
	UT_ASSERT(!cluster_undo_buf_writeback_allowed());
	UT_ASSERT_NOT_NULL(cluster_undo_buf_pin(9, 1, 7, CLUSTER_UNDO_BUF_SHARED, &pin));
	ref_slot = pin.slot;
	cluster_undo_buf_addref(&pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT(cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 1, 7));
	header->magic = PGRAC_UNDO_BLOCK_MAGIC;
	header->block_version = UNDO_BLOCK_VERSION_1;
	header->block_lsn = 500;
	successor.data[128] = 0x6d;
	cluster_undo_buf_install_wal_ref_locked(ref_slot, 9, 1, 7, successor.data, 500);
	UT_ASSERT_EQ(smgr_write_calls, 0); /* No file I/O under the heap lock. */
	cluster_undo_buf_unlock_ref(ref_slot);
	cluster_undo_buf_unref_slot(ref_slot);
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(smgr_write_calls, 1);
	UT_ASSERT_EQ(smgr_fsync_write_calls, 1);
	UT_ASSERT_EQ(undo_test_flushed_lsn, 500);
	UT_ASSERT_EQ(memcmp(smgr_last_write_image, successor.data, BLCKSZ), 0);
	UT_ASSERT(cluster_undo_buf_copy_resident(9, 1, 7, copied));
	UT_ASSERT_EQ(memcmp(copied, successor.data, BLCKSZ), 0);
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(smgr_write_calls, 1); /* Completed dirty debt is retired. */
	UT_ASSERT(!cluster_undo_buf_writeback_allowed());
	cluster_shared_config = false;
	ClusterConfShmem = NULL;
}

/* Each wrong authority/LSN must PANIC before replacing a prior valid image. */
UT_TEST(test_native_prepared_undo_rejects_unowned_or_invalid_wal_before_copy)
{
	ClusterUndoBufPin pin;
	PGAlignedBlock predecessor = { 0 };
	PGAlignedBlock successor;
	char copied[BLCKSZ];
	UndoBlockHeader *header = (UndoBlockHeader *)predecessor.data;
	int ref_slot;

	fresh_pool();
	cluster_shared_config = true;
	UT_ASSERT_NOT_NULL(cluster_undo_buf_pin(9, 1, 7, CLUSTER_UNDO_BUF_SHARED, &pin));
	ref_slot = pin.slot;
	cluster_undo_buf_addref(&pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT(cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 1, 7));
	header->magic = PGRAC_UNDO_BLOCK_MAGIC;
	header->block_version = UNDO_BLOCK_VERSION_1;
	header->block_lsn = 500;
	cluster_undo_buf_install_wal_ref_locked(ref_slot, 9, 1, 7, predecessor.data, 500);
	for (int variant = 0; variant < 7; variant++) {
		uint8 owner = variant == 0 ? 2 : 1;
		XLogRecPtr lsn = variant == 1 ? InvalidXLogRecPtr : variant == 2 ? 499 : 501;

		memcpy(successor.data, predecessor.data, BLCKSZ);
		((UndoBlockHeader *)successor.data)->block_lsn = variant == 3 ? 502 : lsn;
		if (variant == 4)
			((UndoBlockHeader *)successor.data)->magic = 0;
		cluster_shared_config = variant != 5;
		cluster_node_id = variant == 6 ? -1 : 0;
		successor.data[128] = 0x6d;
		undo_test_trap_error = true;
		if (sigsetjmp(undo_test_error_jump, 1) == 0) {
			cluster_undo_buf_install_wal_ref_locked(ref_slot, 9, owner, 7, successor.data, lsn);
			UT_ASSERT(false);
		} else
			UT_ASSERT_EQ(undo_test_error_level, PANIC);
		undo_test_trap_error = false;
		cluster_undo_buf_unlock_ref(ref_slot);
		UT_ASSERT(cluster_undo_buf_copy_resident(9, 1, 7, copied));
		UT_ASSERT_EQ(memcmp(copied, predecessor.data, BLCKSZ), 0);
		UT_ASSERT(cluster_undo_buf_lock_ref_conditional(ref_slot, 9, 1, 7));
	}
	cluster_undo_buf_unlock_ref(ref_slot);
	cluster_undo_buf_unref_slot(ref_slot);
	cluster_node_id = 0;
	cluster_shared_config = false;
}

/* ===== Spec 8.4A D1 — block0 gets B=D separate sparse frames ===== */
UT_TEST(test_undo_buf_region_keeps_data_and_block0_frame_capacity_separate)
{
	ClusterUndoBufPin data_pins[4];
	ClusterUndoBlock0FrameToken block0_tokens[4];
	ClusterUndoBlock0FrameToken extra;
	char *img;

	cluster_undo_buffers = 4;
	fresh_pool();
	memset(data_pins, 0, sizeof(data_pins));
	memset(block0_tokens, 0, sizeof(block0_tokens));
	memset(&extra, 0, sizeof(extra));

	/* Fill and retain every ordinary DATA slot. */
	for (uint32 block = 1; block <= 4; block++) {
		img = cluster_undo_buf_pin(1, 0, block, CLUSTER_UNDO_BUF_SHARED, &data_pins[block - 1]);
		UT_ASSERT_NOT_NULL(img);
	}

	/* The separate block0 bank still owns all B=D frames. */
	UT_ASSERT_EQ(cluster_undo_block0_frame_reserve_batch(4, block0_tokens), CLUSTER_UNDO_BLOCK0_OK);
	UT_ASSERT_EQ(cluster_undo_block0_frame_reserve_batch(1, &extra),
				 CLUSTER_UNDO_BLOCK0_CAPACITY_UNAVAILABLE);
	for (int i = 0; i < 4; i++) {
		UT_ASSERT(block0_tokens[i].owned);
		cluster_undo_block0_frame_release(&block0_tokens[i]);
		cluster_undo_buf_unpin(&data_pins[i]);
	}
}


UT_TEST(test_undo_buf_disable_detaches_block0_frame_bank)
{
	ClusterUndoBlock0FrameToken token;

	cluster_undo_buffers = 4;
	fresh_pool();
	memset(&token, 0, sizeof(token));
	UT_ASSERT_EQ(cluster_undo_block0_frame_reserve_batch(1, &token), CLUSTER_UNDO_BLOCK0_OK);
	cluster_undo_block0_frame_release(&token);

	cluster_undo_buffers = 0;
	fresh_pool();
	memset(&token, 0, sizeof(token));
	UT_ASSERT_EQ(cluster_undo_block0_frame_reserve_batch(1, &token),
				 CLUSTER_UNDO_BLOCK0_CAPACITY_UNAVAILABLE);

	cluster_undo_buffers = 4;
	fresh_pool();
}


/* ===== U4/U5 — mark_dirty write-throughs with do_fsync=false + bytes ===== */
UT_TEST(test_undo_buf_write_through)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool();

	img = cluster_undo_buf_pin(1, 0, 7, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(img);
	img[0] = (char)0x42; /* mutate under EXCLUSIVE pin */
	cluster_undo_buf_mark_dirty(&pin, InvalidXLogRecPtr);

	/* write-through happened, NOT a per-unpin fsync */
	UT_ASSERT_EQ(smgr_write_calls, 1);
	UT_ASSERT_EQ((int)smgr_last_write_fsync, 0); /* do_fsync == false */
	UT_ASSERT_EQ((int)smgr_last_write_block, 7);
	UT_ASSERT_EQ((int)(unsigned char)smgr_last_write_byte0, 0x42);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_writethrough_count(), 1);

	cluster_undo_buf_unpin(&pin);
	/* unpin does NOT write again (write-through already flushed) */
	UT_ASSERT_EQ(smgr_write_calls, 1);
}


/* ===== U6 — eviction reuses a slot when the pool is full ===== */
UT_TEST(test_undo_buf_evicts_when_full)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool(); /* cluster_undo_buffers = 4 */

	/* Fill all 4 slots with distinct blocks, unpinning each (evictable). */
	for (uint32 b = 1; b <= 4; b++) {
		img = cluster_undo_buf_pin(1, 0, b, CLUSTER_UNDO_BUF_SHARED, &pin);
		UT_ASSERT_NOT_NULL(img);
		cluster_undo_buf_unpin(&pin);
	}
	UT_ASSERT_EQ(smgr_read_calls, 4);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_evict_count(), 0);

	/* A 5th distinct block must evict one of the unpinned slots. */
	img = cluster_undo_buf_pin(1, 0, 99, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	UT_ASSERT_EQ((int)(unsigned char)img[0], 99);
	UT_ASSERT_EQ(smgr_read_calls, 5);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_evict_count(), 1);
	cluster_undo_buf_unpin(&pin);
}


/* ===== U8 — invalidate_segment drops a segment's slots (reuse, finding 3) ===== */
UT_TEST(test_undo_buf_invalidate_segment)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool();

	/* Cache block 3 of segment 1 and block 3 of segment 2 (two misses). */
	img = cluster_undo_buf_pin(1, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	cluster_undo_buf_unpin(&pin);
	img = cluster_undo_buf_pin(2, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(img);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ(smgr_read_calls, 2);

	/* Both re-read as hits (no new disk reads). */
	img = cluster_undo_buf_pin(1, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	cluster_undo_buf_unpin(&pin);
	img = cluster_undo_buf_pin(2, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ(smgr_read_calls, 2);

	/* Invalidate segment 1 (reuse-in-place):  its slot is dropped, segment 2's survives. */
	cluster_undo_buf_invalidate_segment(1, 0);

	img = cluster_undo_buf_pin(2, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ(smgr_read_calls, 2); /* segment 2 still cached -> hit */

	img = cluster_undo_buf_pin(1, 0, 3, CLUSTER_UNDO_BUF_SHARED, &pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ(smgr_read_calls, 3); /* segment 1 dropped -> miss (re-read from disk) */
}


/* ===== D1 (spec-4.8ab) — WAL-before-data pure predicate ===== */
UT_TEST(test_undo_boundary_wal_before_data)
{
	XLogRecPtr flushed = 5000;

	/* WAL strictly below the durable bound -> safe to write the block back. */
	UT_ASSERT_EQ((int)cluster_undo_wal_before_data_holds(4999, flushed), 1);
	/* WAL exactly at the durable bound -> safe (block's WAL is durable). */
	UT_ASSERT_EQ((int)cluster_undo_wal_before_data_holds(5000, flushed), 1);
	/* WAL beyond the durable bound -> NOT safe: writing it would put an
	 * undo block on disk whose protecting WAL is not durable (torn/lost). */
	UT_ASSERT_EQ((int)cluster_undo_wal_before_data_holds(5001, flushed), 0);
	/* Invalid block_lsn (no protecting WAL at all) -> fail-closed, NOT safe. */
	UT_ASSERT_EQ((int)cluster_undo_wal_before_data_holds(InvalidXLogRecPtr, flushed), 0);
}


/* ===== D1 (spec-4.8ab) — checkpoint-coverage pure predicate =====
 *
 *	Pins the v0.3-amend discipline: the guard is NOT "block_lsn > redo".  Only a
 *	PRE-redo dirty block left unflushed is a violation (recovery starts at redo
 *	and never replays it);  a POST-redo dirty block is replayed from WAL and is
 *	perfectly legal.
 */
UT_TEST(test_undo_boundary_checkpoint_coverage)
{
	XLogRecPtr redo = 5000;

	/* PRE-redo dirty block left unflushed -> VIOLATION (lost on recovery). */
	UT_ASSERT_EQ((int)cluster_undo_checkpoint_coverage_violation(4999, redo), 1);
	/* AT the redo boundary -> NOT a violation (recovery replays from redo). */
	UT_ASSERT_EQ((int)cluster_undo_checkpoint_coverage_violation(5000, redo), 0);
	/* POST-redo dirty block -> NOT a violation (replayed from WAL).  This is
	 * the exact case the guard must NOT flag (do not write block_lsn > redo). */
	UT_ASSERT_EQ((int)cluster_undo_checkpoint_coverage_violation(5001, redo), 0);
	/* Invalid block_lsn -> nothing durable to lose -> NOT a violation. */
	UT_ASSERT_EQ((int)cluster_undo_checkpoint_coverage_violation(InvalidXLogRecPtr, redo), 0);
}


/* ===== D2 (spec-4.8ab) — dirty undo evidence is durable before eviction =====
 *
 *	Locks in the evidence-preservation invariant: under write-back, a dirty undo
 *	block's image MUST be flushed (WAL-before-data + fsync) before its pool slot
 *	is reused for a different block.  Otherwise eviction would drop undo evidence
 *	(an ITL companion image / a CR pre-version) not yet on disk -> false-visible.
 */
UT_TEST(test_undo_buf_dirty_evict_flushes_before_reuse)
{
	ClusterUndoBufPin pin;
	char *img;

	fresh_pool();						  /* cluster_undo_buffers = 4 */
	cluster_undo_buffer_writeback = true; /* D2b write-back */
	ClusterConfShmem = NULL;			  /* single-node -> write-back active */

	/* Fill all 4 slots with DIRTY blocks (write-back buffers, no flush yet). */
	for (uint32 b = 1; b <= 4; b++) {
		img = cluster_undo_buf_pin(1, 0, b, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
		UT_ASSERT_NOT_NULL(img);
		img[0] = (char)b;
		cluster_undo_buf_mark_dirty(&pin, (XLogRecPtr)(100 + b)); /* monotone valid */
		cluster_undo_buf_unpin(&pin);
	}
	UT_ASSERT_EQ((int)cluster_undo_buf_get_writethrough_count(),
				 0);						 /* buffered, not write-through */
	UT_ASSERT_EQ(smgr_fsync_write_calls, 0); /* nothing flushed yet */

	/* A 5th distinct block forces eviction of a DIRTY victim: it MUST be
	 * flushed + fsync'd before its slot is reused (the D2 invariant), and the
	 * D2 reuse guard must NOT fire (the slot is clean after the flush). */
	img = cluster_undo_buf_pin(1, 0, 99, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(img);
	UT_ASSERT_EQ((int)(unsigned char)img[0], 99);
	/*
	 * At least one dirty victim was flushed before reuse (the clock sweep may
	 * flush several -- over-flush is safe).  The invariant: EVERY write-back was
	 * fsync'd (WAL-before-data + durable), so no dirty block's evidence was
	 * dropped on eviction, and the D2 reuse guard never fired.
	 */
	UT_ASSERT_EQ(cluster_undo_buf_get_writeback_count() >= 1 ? 1 : 0, 1);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_writeback_count(), smgr_fsync_write_calls);
	UT_ASSERT_EQ(cluster_undo_buf_get_evict_count() >= 1 ? 1 : 0, 1);
	/*
	 * spec-4.8ab D5/D7:  the dirty-victim eviction accounted a write-back verdict
	 * (advisory layer, GUC default ON).  The stub GetFlushRecPtr() returns a high
	 * durable bound, so WAL-before-data holds -> the verdict is HOLD_EVIDENCE for
	 * a non-checkpoint eviction of a dirty (live-evidence) block, and at least
	 * one was counted.  No boundary VIOLATION fired (the flush made it durable).
	 */
	UT_ASSERT_EQ(cluster_undo_buf_get_writeback_held_evidence_count() >= 1 ? 1 : 0, 1);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_boundary_violation_count(), 0);
	cluster_undo_buf_unpin(&pin);

	cluster_undo_buffer_writeback = false; /* restore default for later tests */
}


/* ===== D5 (spec-4.8ab) — write-back boundary verdict, three-state (pure) =====
 *
 *	Locks the three-state decision predicate that the eviction / flush path
 *	consults.  Distinct from the global write-back-mode latch
 *	(cluster_undo_buf_writeback_allowed):  this answers "may THIS block be
 *	written back / evicted right now?".  Pure (LSN + flags), so unit-testable.
 */
UT_TEST(test_undo_buf_writeback_verdict_three_state)
{
	XLogRecPtr flushed = 5000;

	/* WAL durable + no live evidence -> OK (write back, evict if not ckpt). */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_decide(4999, flushed, false, false),
				 (int)CLUSTER_WB_OK);
	/* WAL durable + live evidence + NON-checkpoint eviction -> HOLD_EVIDENCE. */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_decide(4999, flushed, true, false),
				 (int)CLUSTER_WB_HOLD_EVIDENCE);
	/* WAL durable + live evidence + CHECKPOINT (flush-and-keep) -> OK: a
	 * checkpoint flush is not blocked by the evidence window (it writes durable
	 * but does not evict). */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_decide(4999, flushed, true, true),
				 (int)CLUSTER_WB_OK);
	/* WAL NOT durable (block_lsn > flushed) -> HOLD_WAL takes precedence over
	 * the evidence clause regardless of is_checkpoint. */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_decide(5001, flushed, false, true),
				 (int)CLUSTER_WB_HOLD_WAL);
	/* Invalid block_lsn (no protecting WAL) -> HOLD_WAL (fail-closed, 8.A). */
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_decide(InvalidXLogRecPtr, flushed, true, false),
				 (int)CLUSTER_WB_HOLD_WAL);
}


/* ===== D6 (spec-4.8ab 4.8b) — remote-undo evidence hold under a peered topology =====
 *
 *	Contract-first invariant:  with peers, write-back is gated OFF, so every undo
 *	write is write-through and its evidence is durable immediately -- the source
 *	node never async-releases an undo image a remote node might still need (Q4
 *	朝 hold).  Counted via remote_evidence_holds.  The real cross-node remote-undo
 *	READ stays fail-closed (CROSS_INSTANCE_UNSUPPORTED in cluster_cr.c, covered by
 *	t/223);  positive cross-node read is forward spec-5.57.
 */
UT_TEST(test_undo_buf_remote_evidence_hold_under_peers)
{
	ClusterConf conf_two_nodes;
	ClusterUndoBufPin pin;
	char *img;
	uint64 holds_before;

	fresh_pool();
	cluster_undo_buffer_writeback = true; /* GUC on ... */
	memset(&conf_two_nodes, 0, sizeof(conf_two_nodes));
	conf_two_nodes.node_count = 2; /* ... but PEERED -> write-back gated off */
	ClusterConfShmem = &conf_two_nodes;
	UT_ASSERT_EQ((int)cluster_undo_buf_writeback_allowed(), 0);

	/* A pinned data-block write under peers takes the write-through path and
	 * records ONE remote-evidence hold (durable now, never async-released). */
	holds_before = cluster_undo_buf_get_remote_evidence_hold_count();
	img = cluster_undo_buf_pin(1, 0, 5, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(img);
	img[0] = 0x5A;
	cluster_undo_buf_mark_dirty(&pin, InvalidXLogRecPtr); /* write-through (peered) */
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ((cluster_undo_buf_get_remote_evidence_hold_count() == holds_before + 1) ? 1 : 0,
				 1);
	UT_ASSERT_EQ((int)cluster_undo_buf_get_writethrough_count(), 1); /* write-through taken */

	/* Single-node: the SAME write buffers (write-back) and records NO remote
	 * hold -- the hold is peered-topology-only. */
	ClusterConfShmem = NULL;
	holds_before = cluster_undo_buf_get_remote_evidence_hold_count();
	img = cluster_undo_buf_pin(1, 0, 6, CLUSTER_UNDO_BUF_EXCLUSIVE, &pin);
	UT_ASSERT_NOT_NULL(img);
	img[0] = 0x6B;
	cluster_undo_buf_mark_dirty(&pin, (XLogRecPtr)500); /* write-back, valid LSN */
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_EQ((cluster_undo_buf_get_remote_evidence_hold_count() == holds_before) ? 1 : 0, 1);

	cluster_undo_buffer_writeback = false; /* restore default for later tests */
}


UT_TEST(test_observed_pool_reads_exclude_hits_and_unpoolable)
{
	ClusterUndoBufPin pin;
	volatile ClusterUndoBufReadObservation observation;
	char *image;
	fresh_pool();
	image = cluster_undo_buf_pin_observed(1, 0, 5, CLUSTER_UNDO_BUF_SHARED, &pin, &observation);
	UT_ASSERT_NOT_NULL(image);
	UT_ASSERT(observation.read_started);
	UT_ASSERT_EQ(smgr_read_calls, 1);
	cluster_undo_buf_unpin(&pin);
	image = cluster_undo_buf_pin_observed(1, 0, 5, CLUSTER_UNDO_BUF_SHARED, &pin, &observation);
	UT_ASSERT_NOT_NULL(image);
	UT_ASSERT(!observation.read_started);
	UT_ASSERT_EQ(observation.read_ns, 0);
	UT_ASSERT_EQ(smgr_read_calls, 1);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT_NULL(
		cluster_undo_buf_pin_observed(1, 0, 0, CLUSTER_UNDO_BUF_SHARED, &pin, &observation));
	UT_ASSERT(!observation.read_started);
	UT_ASSERT_EQ(observation.read_ns, 0);
}

UT_TEST(test_observed_pool_failed_read_releases_reservation_before_error)
{
	for (int fault = 1; fault <= 2; fault++) {
		ClusterUndoBufPin pins[4];
		volatile ClusterUndoBufReadObservation observation;
		volatile bool caught = false;
		fresh_pool();
		smgr_read_fault = fault;
		PG_TRY();
		{
			(void)cluster_undo_buf_pin_observed(1, 0, 5, CLUSTER_UNDO_BUF_SHARED, &pins[0],
												&observation);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		UT_ASSERT(caught);
		UT_ASSERT(observation.read_started);
		UT_ASSERT_EQ(pins[0].slot, -1);
		smgr_read_fault = 0;
		/* All four original slots must remain usable, including the failed
		 * address. A leaked reservation/fill would wait or exhaust the pool. */
		for (int i = 0; i < 4; i++)
			UT_ASSERT_NOT_NULL(cluster_undo_buf_pin_observed(1, 0, 5 + i, CLUSTER_UNDO_BUF_SHARED,
															 &pins[i], &observation));
		UT_ASSERT_EQ(smgr_read_calls, 5);
		for (int i = 0; i < 4; i++)
			cluster_undo_buf_unpin(&pins[i]);
	}
}

#include "test_cluster_undo_savepoint_checkpoint.inc"

int
main(void)
{
	UT_PLAN(25);
	UT_RUN(test_undo_buf_writeback_gated_off);
	UT_RUN(test_undo_buf_writeback_gate_truth_table);
	UT_RUN(test_undo_buf_invalidate_segment);
	UT_RUN(test_undo_buf_block0_not_poolable);
	UT_RUN(test_undo_buf_miss_then_hit);
	UT_RUN(test_undo_buf_copy_resident_never_fills_on_miss);
	UT_RUN(test_resident_copy_observes_preflight_in_original_order);
	UT_RUN(test_resident_copy_miss_keeps_all_key_dimensions_distinct);
	UT_RUN(test_resident_copy_observes_fill_without_joining_or_reading);
	UT_RUN(test_resident_copy_observation_preserves_copy_and_releases_pin);
	UT_RUN(test_undo_buf_prepared_consume_lock_window);
	UT_RUN(test_native_prepared_undo_is_checkpoint_visible_with_legacy_gate_off);
	UT_RUN(test_native_prepared_undo_rejects_unowned_or_invalid_wal_before_copy);
	UT_RUN(test_undo_buf_region_keeps_data_and_block0_frame_capacity_separate);
	UT_RUN(test_undo_buf_disable_detaches_block0_frame_bank);
	UT_RUN(test_undo_buf_write_through);
	UT_RUN(test_undo_buf_evicts_when_full);
	UT_RUN(test_undo_boundary_wal_before_data);
	UT_RUN(test_undo_boundary_checkpoint_coverage);
	UT_RUN(test_undo_buf_writeback_verdict_three_state);
	UT_RUN(test_undo_buf_remote_evidence_hold_under_peers);
	UT_RUN(test_undo_buf_dirty_evict_flushes_before_reuse);
	UT_RUN(test_observed_pool_reads_exclude_hits_and_unpoolable);
	UT_RUN(test_observed_pool_failed_read_releases_reservation_before_error);
	UT_RUN(test_savepoint_checkpoint_retries_and_restores_both_pages);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_wait_resources.c
 *	  Test collection of transaction wait resources.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_wait_resources.c
 *
 * NOTES
 *	  Exercise the extracted production TX resource collector, not a
 *	  second model.
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1
#include "postgres.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_pcm_own.h"
#include "cluster/cluster_wait_trace.h"
#include "utils/hsearch.h"
#include "miscadmin.h"
#include "storage/ipc.h"
#include "cluster/cluster_storage_quorum.h"
#include "cluster/cluster_guc.h"
#include <assert.h>
#include <stdio.h>
#undef fprintf
#undef snprintf
#undef vsnprintf

typedef struct PrivateRefCountEntry {
	Buffer buffer;
	int32 refcount;
} PrivateRefCountEntry;
typedef struct ClusterPcmXWriterLedgerEntry {
	int phase;
	int32 buffer_id;
	LWLock *content_lock;
	ResourceXWriterUseContext authority;
	ClusterPcmOwnSnapshot granted;
} ClusterPcmXWriterLedgerEntry;
#define PCM_X_WRITER_LEDGER_UNUSED 0
static PrivateRefCountEntry PrivateRefCountArray[8], overflow[48];
static HTAB *PrivateRefCountHash;
static int32 PrivateRefCountOverflowed;
static ClusterPcmXWriterLedgerEntry cluster_bufmgr_pcm_x_writer_ledger[8];
static BufferDesc buffers[64];
static int32 local_refs[2];
int NLocBuffer = 2;
int32 *LocalRefCount = local_refs;
bool cluster_trace_tx_identity;
void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s:%d: %s\n", file, line, condition);
	abort();
}
static unsigned reads, locks, emits, hash_cursor, hash_terminated;
static unsigned publications;
static ClusterWaitTrace published;
static ClusterWaitTrace observed[CLUSTER_WAIT_TRACE_RESOURCES + 1];
static ClusterWaitTraceKind kinds[CLUSTER_WAIT_TRACE_RESOURCES + 1];
static BufferDesc *
test_descriptor(int id)
{
	assert(id >= 0 && id < 64);
	reads++;
	return &buffers[id];
}
static uint32
test_lock(BufferDesc *buf)
{
	locks++;
	return pg_atomic_read_u32(&buf->state);
}
static void
test_unlock(BufferDesc *buf, uint32 state)
{
	(void)buf;
	(void)state;
	assert(locks == 1);
	locks--;
}
static bool
test_held(LWLock *lock)
{
	return lock == &buffers[0].content_lock;
}
static void
cluster_pcm_own_snapshot_post_state_locked(BufferDesc *buf, uint32 state,
										   ClusterPcmOwnSnapshot *out)
{
	assert(locks == 1);
	memset(out, 0, sizeof(*out));
	out->tag = buf->tag;
	out->semantic_buf_state = state;
	out->pcm_state = buf->pcm_state;
	out->generation = 71;
	out->reservation_token = 72;
	out->flags = 73;
	out->writer_activation_token = 74;
	out->resource_x_activation_generation = 75;
}
static void
test_hash_init(HASH_SEQ_STATUS *status, HTAB *tab)
{
	(void)status;
	assert(tab);
	hash_cursor = 0;
}
static void *
test_hash_search(HASH_SEQ_STATUS *status)
{
	(void)status;
	return hash_cursor < (unsigned)PrivateRefCountOverflowed ? &overflow[hash_cursor++] : NULL;
}
static void
test_hash_term(HASH_SEQ_STATUS *status)
{
	(void)status;
	hash_terminated++;
}
uint64
cluster_wait_trace_begin(ClusterWaitTraceKind kind)
{
	assert(kind == CLWAIT_TX_SUMMARY);
	return cluster_trace_tx_identity ? 19 : 0;
}
void
cluster_wait_trace_emit(ClusterWaitTraceKind kind, const ClusterWaitTrace *row)
{
	assert(locks == 0 && emits < lengthof(observed));
	kinds[emits] = kind;
	observed[emits++] = *row;
}
/* The original collector publishes to the process-local observation owner.
 * Capture that boundary without replacing the collector or losing its row. */
void
cluster_content_trace_wait_set(ClusterContentTraceWait kind, const ClusterWaitTrace *row)
{
	assert(locks == 0 && kind == CLCONTENT_TX && row != NULL);
	published = *row;
	publications++;
}
#define GetBufferDescriptor test_descriptor
#define LockBufHdr test_lock
#define UnlockBufHdr test_unlock
#define LWLockHeldByMe test_held
#define hash_seq_init test_hash_init
#define hash_seq_search test_hash_search
#define hash_seq_term test_hash_term
#define REFCOUNT_ARRAY_ENTRIES lengthof(PrivateRefCountArray)
static BufferDesc *
test_content_desc(LWLock *lock)
{
	return lock == &buffers[0].content_lock ? &buffers[0] : NULL;
}
#define BufferDescriptorFromContentLock test_content_desc
void
ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *arg)
{
	callback(&buffers[0].content_lock, LW_SHARED, arg);
}
#include "test_cluster_wait_resources.inc"

/* Run the production queues with a logging callback that tries to drain again. */
volatile uint32 CritSectionCount, InterruptHoldoffCount;
bool proc_exit_inprogress, shmem_exit_inprogress;
BackendType MyBackendType = B_BACKEND;
int cluster_node_id, MyProcPid, NBuffers = 64;
BufferDescPadded *BufferDescriptors;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
void
pg_re_throw(void)
{
	abort();
}
static const char *active_error;
const char *
geterrmsg(void)
{
	return active_error;
}
static uint64 probe_time = 100;
uint64
cluster_storage_quorum_now_us(void)
{
	return probe_time;
}
static unsigned output_rows;
static char last_row[8192];
static ClusterWaitProbeState nested_state = { .site = 99 };
static ClusterWaitProbeReason reason = { .field = "test" };
static void test_probe_log(const char *format, ...) pg_attribute_printf(1, 2);
static void
test_probe_log(const char *format, ...)
{
	va_list args;
	va_start(args, format);
	vsnprintf(last_row, sizeof(last_row), format, args);
	va_end(args);
	if (++output_rows == 1) {
		cluster_wait_probe_report(&nested_state, &reason);
		cluster_wait_probe_flush(true);
	}
}
#undef elog
#define elog(level, ...) test_probe_log(__VA_ARGS__)
#include "../../backend/cluster/cluster_wait_probe.c"

static void
test_probe_capture_and_drain(void)
{
	ClusterWaitProbeState state = { .site = 15 };
	cluster_trace_tx_identity = true;
	CritSectionCount = 1;
	cluster_wait_probe_report(&state, &reason);
	PrivateRefCountOverflowed = 40;
	PrivateRefCountArray[0].buffer = 1;
	PrivateRefCountArray[0].refcount = 2;
	probe_time += 5000000;
	cluster_wait_probe_report(&state, &reason);
	cluster_wait_probe_flush(true);
	assert(output_rows == 0 && hash_cursor == 0 && hash_terminated == 0);
	CritSectionCount = 0;
	InterruptHoldoffCount = 1;
	cluster_wait_probe_flush(true);
	InterruptHoldoffCount = 0;
	active_error = "original error";
	cluster_wait_probe_flush(true);
	active_error = NULL;
	shmem_exit_inprogress = true;
	cluster_wait_probe_flush(true);
	shmem_exit_inprogress = false;
	MyBackendType = B_STARTUP;
	cluster_wait_probe_flush(true);
	assert(output_rows == 0);
	MyBackendType = B_BACKEND;
	cluster_wait_probe_flush(true);
	assert(output_rows == 2 && strstr(last_row, "overflow_pins=40") && strstr(last_row, "P1:2@"));
	cluster_wait_probe_flush(true);
	assert(output_rows == 3 && strstr(last_row, "site=99"));
	cluster_wait_probe_flush(true);
	assert(output_rows == 3);
	cluster_trace_tx_identity = false;
	PrivateRefCountOverflowed = 0;
	memset(PrivateRefCountArray, 0, sizeof(PrivateRefCountArray));
	reads = 0;
}

static void
test_classified_decisions(void)
{
	ClusterWaitProbeState state = { .site = 25, .branch = 2502 };
	ClusterWaitProbeReason observed = { 0 };
	ClusterPcmDecision decision = cluster_pcm_decide_wait(2502, "write_generation", 3, 4,
														  "buffer_output", 3, "write_io_end");
	unsigned initial = output_rows;

	assert(cluster_pcm_decision_record(&observed, decision) == RESOURCE_X_APPLY_LOCAL_WAIT);
	cluster_wait_probe_report(&state, &observed);
	cluster_wait_probe_flush(true);
	assert(output_rows == initial);
	cluster_trace_tx_identity = true;
	cluster_wait_probe_report(&state, &observed);
	cluster_wait_probe_flush(true);
	assert(output_rows == initial + 1 && strstr(last_row, "decision=wait")
		   && strstr(last_row, "owner=buffer_output owner_generation=3 event=write_io_end"));
	decision = cluster_pcm_decide_resample(2502, "write_generation", 4, 3);
	assert(cluster_pcm_decision_record(&observed, decision) == RESOURCE_X_APPLY_REOBSERVE);
	cluster_wait_probe_report(&state, &observed);
	cluster_wait_probe_flush(true);
	assert(output_rows == initial + 2 && strstr(last_row, "decision=resample"));
	decision = cluster_pcm_decide_refuse(2502, "write_generation", UINT64_MAX, 4,
										 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	assert(cluster_pcm_decision_record(&observed, decision) == RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	cluster_wait_probe_report(&state, &observed);
	cluster_wait_probe_flush(true);
	assert(output_rows == initial + 3 && strstr(last_row, "decision=refuse")
		   && strstr(last_row, "stall=0"));
	cluster_trace_tx_identity = false;
}

static uint64
count_site(int site, ClusterPcmDecisionKind kind)
{
	unsigned rows;
	uint64 overflow;
	const ClusterWaitProbeTotal *table = cluster_wait_probe_totals(&rows, &overflow);

	assert(overflow == 0);
	for (unsigned i = 0; i < rows; i++)
		if (table[i].site == site)
			return table[i].counts[kind];
	return 0;
}

static void
test_survey_counts(void)
{
	ClusterWaitProbeState state = { .site = 70, .branch = 7001 };
	ClusterWaitProbeReason why = { .id = 7001, .field = "legacy" };
	ClusterPcmDecision d = cluster_pcm_decide_wait(7001, "writer", 9, 8, "IO", 9, "complete");
	ClusterWaitProbeCadence clock = { 0 };
	unsigned before;

	cluster_trace_tx_identity = false;
	cluster_pcm_decision_record(NULL, d);
	assert(count_site(7001, CLUSTER_PCM_DECISION_WAIT) == 0);
	cluster_trace_tx_identity = true;
	cluster_pcm_decision_record(NULL, d);
	cluster_pcm_decision_record(&why, d);
	before = output_rows;
	cluster_wait_probe_report(&state, &why);
	cluster_wait_probe_report(&state, &why);
	cluster_wait_probe_flush(true);
	assert(output_rows == before + 1);
	assert(count_site(7001, CLUSTER_PCM_DECISION_WAIT) == 2);
	why.decision = CLUSTER_PCM_DECISION_NONE;
	cluster_wait_probe_report(&state, &why);
	assert(count_site(7001, CLUSTER_PCM_DECISION_NONE) == 1);
	assert(cluster_wait_probe_due(&clock, 10, 12) == CLPROBE_FIRST);
	assert(!(cluster_wait_probe_due(&clock, 3000009, 12) & CLPROBE_STALL));
	assert(cluster_wait_probe_due(&clock, 3000010, 12) & CLPROBE_STALL);
	assert(cluster_wait_probe_last_reason()->id == 7001);
	cluster_wait_probe_reset_reason();
	assert(cluster_wait_probe_last_reason() == NULL);
	cluster_wait_probe_exit_summary();
	before = output_rows;
	cluster_wait_probe_exit_summary();
	assert(output_rows == before && strstr(last_row, "site=7001 observed=1 wait=2"));
	cluster_trace_tx_identity = false;
}

int
main(void)
{
	/* Same wait across token churn: first, 5s progress, then a stall every 30s.
	 * Completing the request resets the timer even if the same slot is reused. */
	ClusterWaitProbeCadence cadence = { 0 };
	ClusterWaitTrace *row;
	test_probe_capture_and_drain();
	test_classified_decisions();
	test_survey_counts();
	assert(cluster_wait_probe_due(&cadence, 100, 17) == CLPROBE_FIRST);
	assert(cluster_wait_probe_due(&cadence, 200, 17) == 0);
	assert(cluster_wait_probe_due(&cadence, 300, 18) == CLPROBE_CHANGED);
	assert(cluster_wait_probe_due(&cadence, 5000100, 18) & CLPROBE_STALL);
	assert(!(cluster_wait_probe_due(&cadence, 6000100, 18) & CLPROBE_STALL));
	assert(cluster_wait_probe_due(&cadence, 35000100, 18) & CLPROBE_STALL);
	assert(cadence.count == 6);

	/* OFF must not touch even deliberately invalid backend references. */
	PrivateRefCountArray[0].buffer = INT_MAX;
	PrivateRefCountArray[0].refcount = 1;
	cluster_buffer_trace_tx_wait(CLWAIT_SITE_TX_TARGET, 31, 4195393, 0);
	assert(reads == 0 && emits == 0 && publications == 0);
	cluster_trace_tx_identity = true;
	PrivateRefCountArray[0].buffer = 1;
	PrivateRefCountArray[0].refcount = 3;
	buffers[0].tag.spcOid = 1;
	buffers[0].tag.dbOid = 2;
	buffers[0].tag.relNumber = 3;
	buffers[0].tag.forkNum = VISIBILITYMAP_FORKNUM;
	buffers[0].tag.blockNum = 17;
	buffers[0].pcm_state = 2;
	pg_atomic_init_u32(&buffers[0].state, BM_TAG_VALID | 5);
	local_refs[1] = 2;
	cluster_bufmgr_pcm_x_writer_ledger[0].phase = 3;
	cluster_bufmgr_pcm_x_writer_ledger[0].buffer_id = 0;
	cluster_bufmgr_pcm_x_writer_ledger[0].content_lock = &buffers[0].content_lock;
	cluster_bufmgr_pcm_x_writer_ledger[0].granted.tag = buffers[0].tag;
	cluster_bufmgr_pcm_x_writer_ledger[0].granted.generation = 71;
	cluster_buffer_trace_tx_wait(CLWAIT_SITE_TX_TARGET, 31, 4195393, 0);
	assert(emits == 3 && kinds[0] == CLWAIT_TX_BUFFER && kinds[1] == CLWAIT_TX_LEDGER);
	row = &observed[0];
	assert(row->tag_known && row->tag.blockNum == 17 && row->tag.forkNum == VISIBILITYMAP_FORKNUM);
	assert(row->private_pins == 3 && row->shared_pins == 5 && row->content_held);
	assert(row->own_generation == 71 && row->reservation == 72 && row->own_flags == 73);
	assert(row->writer_activation == 74 && row->rx_activation == 75 && row->wait_seq == 31
		   && row->tx_xid == 4195393);
	assert(observed[1].ledger_phase == 3 && observed[1].content_held);
	assert(observed[2].pins_seen == 1 && observed[2].ledger_seen == 1 && observed[2].local_pins == 2
		   && observed[2].omitted == 0);
	assert(publications == 1 && memcmp(&published, &observed[2], sizeof(published)) == 0);
	/* Overflow hash is copied before logging; a bounded cut reports omitted rows. */
	memset(PrivateRefCountArray, 0, sizeof(PrivateRefCountArray));
	memset(cluster_bufmgr_pcm_x_writer_ledger, 0, sizeof(cluster_bufmgr_pcm_x_writer_ledger));
	PrivateRefCountHash = (HTAB *)1;
	PrivateRefCountOverflowed = 40;
	for (int i = 0; i < 40; i++) {
		overflow[i].buffer = i + 1;
		overflow[i].refcount = 1;
	}
	emits = 0;
	cluster_buffer_trace_tx_wait(CLWAIT_SITE_GES_TX, 32, 42, 99);
	assert(emits == CLUSTER_WAIT_TRACE_RESOURCES + 1 && hash_terminated == 1);
	row = &observed[emits - 1];
	assert(row->pins_seen == 40 && row->omitted == 8 && row->rows == 32);
	assert(row->request_known && row->request_seq == 99 && row->tx_xid == 42);
	assert(publications == 2 && memcmp(&published, row, sizeof(published)) == 0);
	puts("TX resource collector: OFF, pin/hash/ledger identity, lock release and bounded cut PASS");
	return 0;
}

/*-------------------------------------------------------------------------
 *
 * test_pgrac_aux_consumer.c
 *    Pin a VM page through its real relation-level consumer for a TAP probe.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_tap/aux_probe/test_pgrac_aux_consumer.c
 *
 * NOTES
 *    Test-only, superuser-only module. No direct buffer/PCM state mutation,
 *    synthetic grant, page initialization, timeout change or injected return.
 *    A holder can keep the real pin until the test creates its release marker.
 *    Normal resource-owner cleanup still owns errors and cancellation.
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>

#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/visibilitymap.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pi_write.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_write_fence.h"
#include "cluster/storage/cluster_smgr.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "lib/stringinfo.h"
#include "portability/instr_time.h"
#include "storage/bufmgr.h"
#include "storage/freespace.h"
#include "storage/latch.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(test_pgrac_aux_vm_pin);
PG_FUNCTION_INFO_V1(test_pgrac_aux_cycle);
PG_FUNCTION_INFO_V1(test_pgrac_aux_step);
PG_FUNCTION_INFO_V1(test_pgrac_micro_heap_step);
PG_FUNCTION_INFO_V1(test_pgrac_micro_heap_lock_step);
PG_FUNCTION_INFO_V1(test_pgrac_rx_trace_begin);
PG_FUNCTION_INFO_V1(test_pgrac_rx_trace_seal);
PG_FUNCTION_INFO_V1(test_pgrac_rx_trace_stats);
PG_FUNCTION_INFO_V1(test_pgrac_rx_trace_export);
PG_FUNCTION_INFO_V1(test_pgrac_rx_trace_release);
PG_FUNCTION_INFO_V1(test_pgrac_lease_snapshot);
PG_FUNCTION_INFO_V1(test_pgrac_clock_ticks);
PG_FUNCTION_INFO_V1(test_pgrac_pi_snapshot);

static uint64 operation_sequence;

static void
probe_superuser(void)
{
	if (!superuser())
		ereport(ERROR, (errmsg("consumer observation requires superuser")));
}

/* Test-only, postmaster-lifetime archive. All forked senders inherit the same
 * unlinked append-only file. There is no database shared-memory allocation
 * or restart state. A short append poisons the common open file description;
 * an incomplete capture can never certify zero activity. */
typedef struct ProbePiRecord {
	BufferTag tag;
	uint32 outcome;
} ProbePiRecord;
#define PROBE_PI_MAX_BYTES (128 * 1024 * 1024)
#define PROBE_PI_DISABLED CLUSTER_PI_OUTCOME_COUNT
static FILE *pi_archive;
static ProbePiRecord shutdown_records[64];
static unsigned shutdown_count;
static bool shutdown_overflow;

static void
probe_pi_invalidate(int fd)
{
	int flags = fcntl(fd, F_GETFL);
	if (flags >= 0)
		(void) fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static void
probe_pi_append(const ProbePiRecord *records, unsigned count)
{
	int fd = fileno(pi_archive);
	struct stat st;
	Size len = count * sizeof(*records);
	ssize_t written;

	if (fstat(fd, &st) != 0 || st.st_size > PROBE_PI_MAX_BYTES - (off_t) len) {
		probe_pi_invalidate(fd);
		return;
	}
	do {
		written = write(fd, records, len);
	} while (written < 0 && errno == EINTR);
	if (written != (ssize_t) len)
		probe_pi_invalidate(fd);
}

static void
probe_pi_event(const BufferTag *tag, ClusterPiTraceOutcome outcome)
{
	int saved_errno = errno;
	ProbePiRecord record;

	if (tag != NULL) {
		record.tag = *tag;
		record.outcome = cluster_trace_tx_identity ? outcome : PROBE_PI_DISABLED;
	}
	/* Only accumulate private scalars while the stop census holds its
	 * directory lock. Its NULL callback follows the lock release. */
	if (outcome == CLUSTER_PI_SHUTDOWN) {
		if (tag != NULL) {
			if (shutdown_count < lengthof(shutdown_records))
				shutdown_records[shutdown_count++] = record;
			else
				shutdown_overflow = true;
		} else {
			if (shutdown_overflow)
				probe_pi_invalidate(fileno(pi_archive));
			else if (shutdown_count != 0)
				probe_pi_append(shutdown_records, shutdown_count);
			shutdown_count = 0;
			shutdown_overflow = false;
		}
	} else if (tag != NULL)
		probe_pi_append(&record, 1);
	errno = saved_errno;
}

PGDLLEXPORT void _PG_init(void);
void
_PG_init(void)
{
#ifndef EXEC_BACKEND
	int fd, flags;

	if (!process_shared_preload_libraries_in_progress || IsUnderPostmaster
		|| !cluster_trace_tx_identity)
		return;
	pi_archive = tmpfile();
	if (pi_archive == NULL)
		return;
	fd = fileno(pi_archive);
	flags = fcntl(fd, F_GETFL);
	if (flags < 0 || fcntl(fd, F_SETFL, flags | O_APPEND) < 0
		|| fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
		fclose(pi_archive);
		pi_archive = NULL;
		return;
	}
	cluster_pcm_pi_trace_hook = probe_pi_event;
#endif
}

/* Sample all producer records up to a fixed byte boundary. The same control
 * connection serves successive calls. Cache its last exact-tag prefix. */
static bool
probe_pi_counts(const BufferTag *tag, uint64 counts[CLUSTER_PI_OUTCOME_COUNT + 1], ino_t *inode)
{
	static BufferTag previous;
	static off_t consumed;
	static uint64 totals[CLUSTER_PI_OUTCOME_COUNT + 1];
	ProbePiRecord batch[256];
	struct stat st;
	uint64 next[CLUSTER_PI_OUTCOME_COUNT + 1] = {0};
	off_t offset = 0;
	int flags, fd;

	if (pi_archive == NULL)
		return false;
	fd = fileno(pi_archive);
	flags = fcntl(fd, F_GETFL);
	if (flags < 0 || (flags & (O_APPEND | O_NONBLOCK)) != O_APPEND
		|| fstat(fd, &st) != 0 || !S_ISREG(st.st_mode)
		|| st.st_size < consumed || st.st_size > PROBE_PI_MAX_BYTES
		|| st.st_size % sizeof(ProbePiRecord) != 0)
		return false;
	if (BufferTagsEqual(tag, &previous)) {
		memcpy(next, totals, sizeof(next));
		offset = consumed;
	}
	while (offset < st.st_size) {
		Size len = Min((off_t) sizeof(batch), st.st_size - offset);
		ssize_t got;
		do {
			got = pread(fd, batch, len, offset);
		} while (got < 0 && errno == EINTR);
		if (got != (ssize_t) len)
			return false;
		for (unsigned i = 0; i < len / sizeof(*batch); i++) {
			if (batch[i].outcome > PROBE_PI_DISABLED)
				return false;
			if (BufferTagsEqual(tag, &batch[i].tag))
				next[batch[i].outcome]++;
		}
		offset += len;
	}
	flags = fcntl(fd, F_GETFL);
	if (flags < 0 || (flags & (O_APPEND | O_NONBLOCK)) != O_APPEND)
		return false;
	previous = *tag;
	consumed = offset;
	memcpy(totals, next, sizeof(next));
	memcpy(counts, next, sizeof(next));
	*inode = st.st_ino;
	return true;
}

Datum
test_pgrac_pi_snapshot(PG_FUNCTION_ARGS)
{
	Relation rel;
	ClusterSpaceIdentity identity;
	BufferTag tag;
	uint64 counts[CLUSTER_PI_OUTCOME_COUNT + 1], boot;
	instr_time sample;
	ino_t inode;
	int fork = PG_GETARG_INT32(1), block = PG_GETARG_INT32(2);
	StringInfoData json;

	probe_superuser();
	if (pi_archive == NULL || !cluster_trace_tx_identity || block < 0
		|| fork < MAIN_FORKNUM || fork > VISIBILITYMAP_FORKNUM)
		PG_RETURN_NULL();
	rel = table_open(PG_GETARG_OID(0), AccessShareLock);
	if (rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT
		|| !cluster_space_relation_get_identity(rel, &identity)) {
		table_close(rel, AccessShareLock);
		PG_RETURN_NULL();
	}
	InitBufferTag(&tag, &rel->rd_locator, fork, block);
	boot = cluster_membership_get_last_admitted_incarnation(cluster_node_id);
	INSTR_TIME_SET_CURRENT(sample);
	if (!boot || !probe_pi_counts(&tag, counts, &inode)) {
		table_close(rel, AccessShareLock);
		PG_RETURN_NULL();
	}
	table_close(rel, AccessShareLock);
	initStringInfo(&json);
	appendStringInfo(&json, "{\"enabled\":true,\"node\":%d,\"tag\":[%u,%u,%u,%d,%u],"
		"\"boot\":\"" UINT64_FORMAT "\",\"generation\":\"" UINT64_FORMAT "\",\"incarnation\":\"",
		cluster_node_id, tag.spcOid, tag.dbOid, tag.relNumber, fork, tag.blockNum,
		boot, (uint64) inode);
	for (unsigned i = 0; i < sizeof(identity.incarnation); i++)
		appendStringInfo(&json, "%02x", identity.incarnation[i]);
	appendStringInfo(&json, "\",\"sample_us\":" UINT64_FORMAT ",\"lost\":" UINT64_FORMAT ","
		"\"PI_SUPERSEDE\":{\"create\":" UINT64_FORMAT ",\"supersede\":" UINT64_FORMAT
		",\"replay\":" UINT64_FORMAT ",\"wait\":" UINT64_FORMAT ",\"reverse\":" UINT64_FORMAT
		",\"refused\":" UINT64_FORMAT "},\"PI_RETIRE\":{\"holder\":" UINT64_FORMAT
		",\"master\":" UINT64_FORMAT ",\"refused\":" UINT64_FORMAT ",\"shutdown\":" UINT64_FORMAT "}}",
		(uint64) INSTR_TIME_GET_MICROSEC(sample), counts[PROBE_PI_DISABLED], counts[CLUSTER_PI_CREATE],
		counts[CLUSTER_PI_SUPERSEDE], counts[CLUSTER_PI_REPLAY], counts[CLUSTER_PI_WAIT],
		counts[CLUSTER_PI_REVERSE], counts[CLUSTER_PI_REPLACE_REFUSED], counts[CLUSTER_PI_RELEASE_HOLDER],
		counts[CLUSTER_PI_CLEAR_MASTER], counts[CLUSTER_PI_RETIRE_REFUSED], counts[CLUSTER_PI_SHUTDOWN]);
	PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}

/* Units of the executing Linux server's /proc/pid/stat CPU counters. */
Datum
test_pgrac_clock_ticks(PG_FUNCTION_ARGS)
{
	long		ticks;

	probe_superuser();
	ticks = sysconf(_SC_CLK_TCK);
	if (ticks <= 0)
		ereport(ERROR, (errmsg("could not determine server clock ticks per second")));
	PG_RETURN_INT64((int64) ticks);
}

/* Read-only diagnostics. In particular this does not call in_quorum(), which
 * can emit admission logs, or any voting-disk/authority-refresh operation. */
Datum
test_pgrac_lease_snapshot(PG_FUNCTION_ARGS)
{
	ClusterQvotecObservation q;
	ClusterWriteFenceObservation f;
	StringInfoData result;
	instr_time began;
	instr_time ended;

	probe_superuser();
	INSTR_TIME_SET_CURRENT(began);
	cluster_qvotec_observe(&q);
	cluster_write_fence_observe(&f);
	INSTR_TIME_SET_CURRENT(ended);
	initStringInfo(&result);
	appendStringInfo(&result,
					 "{\"atomic\":false,\"node\":%d,\"pid\":%d,\"server_mono_begin_us\":%llu,"
					 "\"server_mono_end_us\":%llu,\"quorum\":{\"attached\":%s,"
					 "\"observer_frozen\":%s,\"status\":%u,\"state\":%u,\"collision\":%u,"
					 "\"disks_ok\":%u,\"disks_total\":%u,\"completed_cycles\":%u,"
					 "\"now_us\":%llu,\"epoch_at_boot\":%llu,\"last_poll_us\":%llu,"
					 "\"expiry_us\":%llu,\"last_loss_us\":%llu,\"cycle_started_us\":%llu,"
					 "\"cycle_finished_us\":%llu,\"cycle_duration_us\":%llu},"
					 "\"fence\":{\"attached\":%s,\"enforcing\":%s,\"engaged\":%s,"
					 "\"self_fenced\":%s,\"allowed\":%s,\"reason\":\"%s\","
					 "\"current_epoch\":%llu,\"authorized_epoch\":%llu,\"now_us\":%llu,"
					 "\"expiry_us\":%llu,\"last_refresh_us\":%llu,\"event_id\":%llu}}",
					 cluster_node_id, MyProcPid, (unsigned long long)INSTR_TIME_GET_MICROSEC(began),
					 (unsigned long long)INSTR_TIME_GET_MICROSEC(ended),
					 q.attached ? "true" : "false", q.observer_frozen ? "true" : "false", q.status,
					 q.quorum_state, q.collision, q.disks_ok, q.disks_total, q.completed_cycles,
					 (unsigned long long)q.now_us, (unsigned long long)q.epoch_at_boot,
					 (unsigned long long)q.last_poll_us, (unsigned long long)q.expiry_us,
					 (unsigned long long)q.last_loss_us, (unsigned long long)q.cycle_started_us,
					 (unsigned long long)q.cycle_finished_us,
					 (unsigned long long)q.cycle_duration_us, f.attached ? "true" : "false",
					 f.enforcing ? "true" : "false", f.engaged ? "true" : "false",
					 f.self_fenced ? "true" : "false", f.allowed ? "true" : "false",
					 cluster_write_fence_observation_reason(&f),
					 (unsigned long long)f.epoch_current, (unsigned long long)f.authorized_epoch,
					 (unsigned long long)f.now_us, (unsigned long long)f.expiry_us,
					 (unsigned long long)f.last_refresh_us, (unsigned long long)f.event_id);
	PG_RETURN_TEXT_P(cstring_to_text(result.data));
}

static void
probe_operation(Relation relation, ForkNumber fork, BlockNumber block, uint16 kind, uint64 sequence,
				uint64 argument)
{
	ResourceXTraceEvent event = { 0 };

	InitBufferTag(&event.assertion.resource, &relation->rd_locator, fork, block);
	event.assertion.requester_node = cluster_node_id;
	event.kind = kind;
	event.value[0] = sequence;
	event.value[1] = argument;
	cluster_pcm_lock_resource_x_trace_note(&event);
}

static uint64
probe_next_operation(void)
{
	if (operation_sequence == UINT64_MAX)
		ereport(ERROR, (errmsg("consumer observation operation sequence exhausted")));
	return ++operation_sequence;
}

static Datum aux_cycle_internal(FunctionCallInfo fcinfo, bool describe);

Datum
test_pgrac_aux_cycle(PG_FUNCTION_ARGS)
{
	return aux_cycle_internal(fcinfo, true);
}

Datum
test_pgrac_aux_step(PG_FUNCTION_ARGS)
{
	/* The finite diagnostic uses the first 16 distinct heap blocks. These
	 * map to VM block 0 and the first FSM leaf (physical block 2 at 8 KiB).
	 * No per-operation JSON or observation SQL is on the timed path. */
	if (PG_GETARG_INT32(1) < 0 || PG_GETARG_INT32(1) >= 16 || BLCKSZ != 8192)
		ereport(ERROR, (errmsg("auxiliary timed step requires one of the first 16 heap blocks")));
	return aux_cycle_internal(fcinfo, false);
}

Datum
test_pgrac_aux_vm_pin(PG_FUNCTION_ARGS)
{
	Relation relation;
	Buffer buffer = InvalidBuffer;
	Page page;
	PageHeader header;
	uint64 digest = UINT64CONST(14695981039346656037);
	bool hold = PG_GETARG_BOOL(1);
	char *release_path = NULL;
	char *result;
	int i;

	if (!superuser())
		ereport(ERROR, (errmsg("auxiliary consumer probe requires superuser")));
	if (hold) {
		release_path = psprintf("%s/aux-probe-release", DataDir);
		if (access(release_path, F_OK) == 0 || errno != ENOENT)
			ereport(ERROR, (errmsg("auxiliary consumer requires a fresh release marker path")));
	}
	relation = table_open(PG_GETARG_OID(0), AccessShareLock);
	if (relation->rd_rel->relkind != RELKIND_RELATION
		|| relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
		ereport(ERROR, (errmsg("auxiliary consumer probe requires a permanent table")));

	/* The production map reader owns both initialization and its locked
	 * PageIsNew recheck. This fixture neither initializes nor marks VM bits. */
	visibilitymap_pin(relation, 0, &buffer);
	if (!BufferIsValid(buffer) || BufferIsLocal(buffer))
		ereport(ERROR, (errmsg("auxiliary consumer did not return a shared pin")));
	page = BufferGetPage(buffer);
	header = (PageHeader)page;
	if (PageIsNew(page))
		ereport(ERROR, (errmsg("auxiliary consumer returned an uninitialized VM page")));
	for (i = SizeOfPageHeaderData; i < BLCKSZ; i++) {
		digest ^= (unsigned char)page[i];
		digest *= UINT64CONST(1099511628211);
	}
	result = psprintf("pid=%d rel=%u page_new=0 lower=%u upper=%u special=%u bitmap=%llu",
					  MyProcPid, RelationGetRelid(relation), header->pd_lower, header->pd_upper,
					  header->pd_special, (unsigned long long)digest);
	ereport(NOTICE, (errmsg("aux probe pinned: %s hold=%s", result, hold ? "true" : "false")));

	while (hold && access(release_path, F_OK) != 0) {
		if (errno != ENOENT)
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("could not read auxiliary probe release marker: %m")));
		CHECK_FOR_INTERRUPTS();
		(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 1L,
						PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
	}
	ReleaseBuffer(buffer);
	table_close(relation, AccessShareLock);
	PG_RETURN_TEXT_P(cstring_to_text(result));
}

/* A retry invalidates the old observation, not these proof obligations.
 * Recompute all of them after every caller-owned heap-lock reentry. */
static Page
aux_mutation_heap_proof(Buffer heap_buffer)
{
	Page heap_page = BufferGetPage(heap_buffer);
	OffsetNumber offset;

	if (PageIsNew(heap_page) || !PageIsAllVisible(heap_page))
		ereport(ERROR,
				(errmsg("auxiliary mutation requires an initialized all-visible heap page")));
	for (offset = FirstOffsetNumber; offset <= PageGetMaxOffsetNumber(heap_page); offset++) {
		ItemId item = PageGetItemId(heap_page, offset);
		HeapTupleHeader tuple;

		if (!ItemIdIsUsed(item))
			continue;
		if (!ItemIdIsNormal(item))
			ereport(ERROR, (errmsg("auxiliary mutation refuses non-normal heap items")));
		tuple = (HeapTupleHeader)PageGetItem(heap_page, item);
		if (!HeapTupleHeaderXminFrozen(tuple) || !(tuple->t_infomask & HEAP_XMAX_INVALID))
			ereport(ERROR, (errmsg("auxiliary mutation requires every tuple frozen without xmax")));
	}
	return heap_page;
}

/* Finite legal mutation, not a claim that a remote handoff took place.  The
 * caller assigns different frozen heap pages to concurrent workers; all may
 * share one auxiliary map page.  Table ShareLock excludes ordinary DML, and
 * content-X also protects the heap LSN written by visibilitymap_set(). */
static Datum
aux_cycle_internal(FunctionCallInfo fcinfo, bool describe)
{
	Oid relid = PG_GETARG_OID(0);
	int32 block_arg = PG_GETARG_INT32(1);
	int32 fork_arg = PG_GETARG_INT32(2);
	Relation relation;
	BlockNumber block;
	Buffer heap_buffer;
	Buffer vm_buffer = InvalidBuffer;
	Page heap_page;
	ResourceXAuxiliaryAcquireContext aux_context = { 0 };
	Size before;
	Size after;
	Size available;
	Size alternate;
	instr_time started;
	instr_time elapsed;
	char *result;
	uint64 sequence;
	BlockNumber observed_block;
	ClusterSpaceIdentity space_identity;
	const ClusterSpaceIdentity *version_identity = NULL;

	if (!superuser())
		ereport(ERROR, (errmsg("auxiliary consumer probe requires superuser")));
	if (block_arg < 0 || (fork_arg != VISIBILITYMAP_FORKNUM && fork_arg != FSM_FORKNUM))
		ereport(ERROR, (errmsg("invalid auxiliary mutation block or fork")));
	INSTR_TIME_SET_CURRENT(started);
	block = (BlockNumber)block_arg;
	relation = table_open(relid, ShareLock);
	if (relation->rd_rel->relkind != RELKIND_RELATION
		|| relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT
		|| strcmp(RelationGetRelationName(relation), "aux_mutate") != 0)
		ereport(ERROR, (errmsg("auxiliary mutation requires the permanent aux_mutate fixture")));
	if (block >= RelationGetNumberOfBlocks(relation))
		ereport(ERROR, (errmsg("auxiliary mutation block is outside the existing heap")));
	/* PGRAC: the real VM producer consumes a pre-lock identity value. */
	if (cluster_shared_config && fork_arg == VISIBILITYMAP_FORKNUM
		&& cluster_smgr_which_for(relation->rd_locator, InvalidBackendId) == 1) {
		if (!cluster_space_relation_get_identity(relation, &space_identity))
			ereport(ERROR, (errmsg("auxiliary mutation requires a live SPACE identity")));
		version_identity = &space_identity;
	}
	sequence = probe_next_operation();
	observed_block = block < 16 ? (fork_arg == VISIBILITYMAP_FORKNUM ? 0 : 2) : InvalidBlockNumber;
	probe_operation(relation, fork_arg, observed_block, RESOURCE_X_TRACE_OPERATION_BEGIN, sequence,
					block);
	if (fork_arg == VISIBILITYMAP_FORKNUM)
		visibilitymap_pin(relation, block, &vm_buffer);
	heap_buffer = ReadBuffer(relation, block);
	if (fork_arg == VISIBILITYMAP_FORKNUM)
		cluster_heap_lock_with_vm_repin(relation, block, heap_buffer, &vm_buffer);
	else
		LockBuffer(heap_buffer, BUFFER_LOCK_EXCLUSIVE);
	heap_page = aux_mutation_heap_proof(heap_buffer);

	if (fork_arg == VISIBILITYMAP_FORKNUM) {
		const uint32 heapblocks_per_byte = BITS_PER_BYTE / BITS_PER_HEAPBLOCK;
		const uint32 heapblocks_per_page
			= (uint32)(BLCKSZ - MAXALIGN(SizeOfPageHeaderData)) * heapblocks_per_byte;
		const uint32 map_byte = (block % heapblocks_per_page) / heapblocks_per_byte;
		const uint8 map_offset = (uint8)((block % heapblocks_per_byte) * BITS_PER_HEAPBLOCK);
		bool cleared = false;
		Size after_clear = 0;

		/* Acquire exclusive VM authority directly (N->X) instead of calling
		 * visibilitymap_get_status(), which takes a pre-X SHARE lock and
		 * downgrades a remote X holder to S before an S->X local upgrade. */
		for (;;) {
			Page vm_page;

			if (!BufferIsValid(vm_buffer) || !visibilitymap_pin_ok(block, vm_buffer))
				ereport(ERROR,
						(errmsg("wrong visibility map buffer pinned for auxiliary mutation")));
			if (ClusterLockBufferExclusiveAuxiliaryAware(&vm_buffer, &aux_context)) {
				const uint8 *map;

				vm_page = BufferGetPage(vm_buffer);
				map = (const uint8 *)PageGetContents(vm_page);
				if (PageIsNew(vm_page))
					before = 0;
				else
					before = (map[map_byte] >> map_offset) & VISIBILITYMAP_VALID_BITS;
				if (before != VISIBILITYMAP_VALID_BITS) {
					LockBuffer(vm_buffer, BUFFER_LOCK_UNLOCK);
					ereport(ERROR,
							(errmsg("auxiliary mutation requires a pre-frozen visibility map")));
				}
				cleared = visibilitymap_clear_locked(relation, block, vm_buffer,
													 VISIBILITYMAP_VALID_BITS);
				vm_page = BufferGetPage(vm_buffer);
				map = (const uint8 *)PageGetContents(vm_page);
				if (PageIsNew(vm_page))
					after_clear = 0;
				else
					after_clear = (map[map_byte] >> map_offset) & VISIBILITYMAP_VALID_BITS;
				LockBuffer(vm_buffer, BUFFER_LOCK_UNLOCK);
				break;
			}
			LockBuffer(heap_buffer, BUFFER_LOCK_UNLOCK);
			CHECK_FOR_INTERRUPTS();
			cluster_heap_lock_with_vm_repin(relation, block, heap_buffer, &vm_buffer);
			heap_page = aux_mutation_heap_proof(heap_buffer);
		}
		if (!cleared || after_clear != 0)
			ereport(ERROR, (errmsg("auxiliary mutation did not clear the exact visibility bits")));
		/* The page is independently proven frozen under content-X.  Clearing
		 * is conservative; only the existing WAL-producing set API restores it. */
		MarkBufferDirty(heap_buffer);
		while (!visibilitymap_set_retry_aware(
			relation, block, heap_buffer, InvalidXLogRecPtr, &vm_buffer, InvalidTransactionId,
			VISIBILITYMAP_VALID_BITS, &aux_context, version_identity)) {
			/* Clear already completed. Do not replay it or demand initial VM
			 * bits again; only a freshly re-proven heap may restore the bits. */
			LockBuffer(heap_buffer, BUFFER_LOCK_UNLOCK);
			CHECK_FOR_INTERRUPTS();
			cluster_heap_lock_with_vm_repin(relation, block, heap_buffer, &vm_buffer);
			heap_page = aux_mutation_heap_proof(heap_buffer);
			MarkBufferDirty(heap_buffer);
		}
		for (;;) {
			Page vm_page;

			if (!BufferIsValid(vm_buffer) || !visibilitymap_pin_ok(block, vm_buffer))
				ereport(ERROR,
						(errmsg("wrong visibility map buffer pinned for auxiliary mutation")));
			if (ClusterLockBufferExclusiveAuxiliaryAware(&vm_buffer, &aux_context)) {
				const uint8 *map;

				vm_page = BufferGetPage(vm_buffer);
				map = (const uint8 *)PageGetContents(vm_page);
				if (PageIsNew(vm_page))
					after = 0;
				else
					after = (map[map_byte] >> map_offset) & VISIBILITYMAP_VALID_BITS;
				LockBuffer(vm_buffer, BUFFER_LOCK_UNLOCK);
				break;
			}
			LockBuffer(heap_buffer, BUFFER_LOCK_UNLOCK);
			CHECK_FOR_INTERRUPTS();
			cluster_heap_lock_with_vm_repin(relation, block, heap_buffer, &vm_buffer);
			heap_page = aux_mutation_heap_proof(heap_buffer);
		}
		ReleaseBuffer(vm_buffer);
	} else {
		available = PageGetHeapFreeSpace(heap_page);
		before = GetRecordedFreeSpace(relation, block);
		if (available < BLCKSZ / 256 || before > available)
			ereport(ERROR, (errmsg("auxiliary mutation lacks a conservative FSM range")));
		alternate = before == 0 ? BLCKSZ / 256 : 0;
		RecordPageWithFreeSpace(relation, block, alternate);
		if (GetRecordedFreeSpace(relation, block) != alternate)
			ereport(ERROR, (errmsg("auxiliary mutation did not change the exact FSM slot")));
		RecordPageWithFreeSpace(relation, block, before);
		after = GetRecordedFreeSpace(relation, block);
	}
	if (after != before)
		ereport(ERROR, (errmsg("auxiliary mutation failed to restore its conservative value")));
	UnlockReleaseBuffer(heap_buffer);
	probe_operation(relation, fork_arg, observed_block, RESOURCE_X_TRACE_OPERATION_DONE, sequence,
					2);
	table_close(relation, ShareLock);
	if (!describe)
		PG_RETURN_VOID();
	INSTR_TIME_SET_CURRENT(elapsed);
	INSTR_TIME_SUBTRACT(elapsed, started);
	result = psprintf("{\"pid\":%d,\"heap_block\":%u,\"fork\":%d,\"changes\":2,"
					  "\"before\":%zu,\"after\":%zu,\"operation_us\":%llu}",
					  MyProcPid, block, fork_arg, before, after,
					  (unsigned long long)INSTR_TIME_GET_MICROSEC(elapsed));
	PG_RETURN_TEXT_P(cstring_to_text(result));
}

/* A real SQL UPDATE, including its ordinary TT/undo/WAL and commit costs.
 * Sixteen immutable worker IDs share the one measured existing heap block.
 * A moved tuple is an error, not a successful single-block observation. */
Datum
test_pgrac_micro_heap_step(PG_FUNCTION_ARGS)
{
	Relation relation;
	Oid types[1] = { INT4OID };
	Datum values[1];
	char *query;
	uint64 sequence;
	bool isnull;
	Datum tid;
	int result;

	probe_superuser();
	if (PG_GETARG_INT32(1) < 1 || PG_GETARG_INT32(1) > 16)
		ereport(ERROR, (errmsg("heap timed step requires a fixed worker id from 1 to 16")));
	relation = table_open(PG_GETARG_OID(0), RowExclusiveLock);
	if (relation->rd_rel->relkind != RELKIND_RELATION
		|| relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT
		|| strcmp(RelationGetRelationName(relation), "micro_heap") != 0
		|| RelationGetNumberOfBlocks(relation) != 1)
		ereport(ERROR,
				(errmsg("heap timed step requires the existing single-block micro_heap fixture")));
	query = psprintf("UPDATE %s SET value=value # 1 WHERE id=$1 RETURNING ctid",
					 quote_qualified_identifier(get_namespace_name(RelationGetNamespace(relation)),
												RelationGetRelationName(relation)));
	values[0] = PG_GETARG_DATUM(1);
	sequence = probe_next_operation();
	probe_operation(relation, MAIN_FORKNUM, 0, RESOURCE_X_TRACE_OPERATION_BEGIN, sequence,
					PG_GETARG_INT32(1));
	if (SPI_connect() != SPI_OK_CONNECT)
		ereport(ERROR, (errmsg("heap timed step could not connect SPI")));
	result = SPI_execute_with_args(query, 1, types, values, NULL, false, 0);
	if (result != SPI_OK_UPDATE_RETURNING || SPI_processed != 1 || SPI_tuptable == NULL)
		ereport(ERROR, (errmsg("heap timed step did not update exactly one row")));
	tid = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
	if (isnull || ItemPointerGetBlockNumber((ItemPointer)DatumGetPointer(tid)) != 0)
		ereport(ERROR, (errmsg("heap timed step left the exact measured block")));
	if (SPI_finish() != SPI_OK_FINISH)
		ereport(ERROR, (errmsg("heap timed step could not finish SPI")));
	probe_operation(relation, MAIN_FORKNUM, 0, RESOURCE_X_TRACE_OPERATION_DONE, sequence, 1);
	table_close(relation, RowExclusiveLock);
	PG_RETURN_VOID();
}

/* Inspect only while the caller owns a real shared/exclusive content lock.
 * The probe never repairs malformed fixtures or follows a moved tuple. */
static HeapTupleData
heap_lock_probe_tuple(Relation relation, Buffer buffer, int32 worker)
{
	HeapTupleData tuple = { 0 };
	RelFileLocator locator;
	ForkNumber fork;
	BlockNumber block;
	Page page = BufferGetPage(buffer);
	PageHeader header = (PageHeader)page;
	OffsetNumber offset;
	ItemId item;
	bool isnull;
	Datum id;

	BufferGetTag(buffer, &locator, &fork, &block);
	if (BufferIsLocal(buffer) || !RelFileLocatorEquals(locator, relation->rd_locator)
		|| fork != MAIN_FORKNUM || block != 0 || PageIsNew(page)
		|| header->pd_lower != SizeOfPageHeaderData + 16 * sizeof(ItemIdData)
		|| header->pd_lower > header->pd_upper || header->pd_upper > header->pd_special
		|| header->pd_special > BLCKSZ)
		ereport(ERROR, (errmsg("heap lock probe requires its exact sixteen-slot block")));
	for (offset = 1; offset <= 16; offset++) {
		item = PageGetItemId(page, offset);
		if (!ItemIdIsNormal(item) || ItemIdGetLength(item) < SizeofHeapTupleHeader
			|| ItemIdGetOffset(item) < header->pd_upper
			|| (Size)ItemIdGetOffset(item) + ItemIdGetLength(item) > header->pd_special)
			ereport(ERROR, (errmsg("heap lock probe found a non-normal tuple slot")));
	}
	item = PageGetItemId(page, (OffsetNumber)worker);
	tuple.t_tableOid = RelationGetRelid(relation);
	ItemPointerSet(&tuple.t_self, 0, (OffsetNumber)worker);
	tuple.t_len = ItemIdGetLength(item);
	tuple.t_data = (HeapTupleHeader)PageGetItem(page, item);
	if (HeapTupleHeaderGetNatts(tuple.t_data) != 2 || HeapTupleHasNulls(&tuple)
		|| tuple.t_data->t_hoff != MAXALIGN(SizeofHeapTupleHeader)
		|| tuple.t_len != tuple.t_data->t_hoff + 16
		|| !ItemPointerEquals(&tuple.t_self, &tuple.t_data->t_ctid))
		ereport(ERROR, (errmsg("heap lock probe found a changed tuple shape or TID")));
	id = heap_getattr(&tuple, 1, RelationGetDescr(relation), &isnull);
	if (isnull || DatumGetInt32(id) != worker)
		ereport(ERROR, (errmsg("heap lock probe worker does not match its fixed tuple slot")));
	return tuple;
}

/* A real exclusive row lock changes xmax/ITL under the ordinary heap API.
 * Unlike UPDATE it needs no new tuple version. The SQL client must commit
 * each call; repeated same-transaction locks are rejected as no-ops.
 * This measures header mutation, not the throughput of business UPDATEs. */
Datum
test_pgrac_micro_heap_lock_step(PG_FUNCTION_ARGS)
{
	int32 worker = PG_GETARG_INT32(1);
	Relation relation;
	TupleDesc descriptor;
	Buffer buffer;
	HeapTupleData before;
	HeapTupleData after;
	HeapTupleData locked = { 0 };
	HeapTuple saved;
	PageHeader header;
	LocationIndex lower, upper, special;
	TM_FailureData failure = { 0 };
	TM_Result result;
	TransactionId xid;
	uint64 sequence;

	probe_superuser();
	if (worker < 1 || worker > 16)
		ereport(ERROR, (errmsg("heap lock probe requires a fixed worker id from 1 to 16")));
	relation = table_open(PG_GETARG_OID(0), RowShareLock);
	descriptor = RelationGetDescr(relation);
	if (relation->rd_rel->relkind != RELKIND_RELATION
		|| relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT
		|| strcmp(RelationGetRelationName(relation), "micro_heap") != 0 || descriptor->natts != 2
		|| TupleDescAttr(descriptor, 0)->attisdropped || TupleDescAttr(descriptor, 1)->attisdropped
		|| TupleDescAttr(descriptor, 0)->atttypid != INT4OID
		|| TupleDescAttr(descriptor, 1)->atttypid != INT8OID
		|| RelationGetNumberOfBlocks(relation) != 1)
		ereport(ERROR,
				(errmsg("heap lock probe requires the existing single-block typed fixture")));
	sequence = probe_next_operation();
	probe_operation(relation, MAIN_FORKNUM, 0, RESOURCE_X_TRACE_OPERATION_BEGIN, sequence, worker);
	/* Acquire exclusive authority directly so the first lock on block 0 performs
	 * a remote N->X handoff instead of downgrading the remote X holder via SHARE.
	 * Subsequent heap_lock_tuple() and post-check reuse the local cached X grant. */
	buffer = ReadBuffer(relation, 0);
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	before = heap_lock_probe_tuple(relation, buffer, worker);
	saved = heap_copytuple(&before);
	header = (PageHeader)BufferGetPage(buffer);
	lower = header->pd_lower;
	upper = header->pd_upper;
	special = header->pd_special;
	UnlockReleaseBuffer(buffer);

	xid = GetCurrentTransactionId();
	if (TransactionIdEquals(HeapTupleHeaderGetRawXmax(saved->t_data), xid))
		ereport(ERROR, (errmsg("heap lock probe requires a fresh transaction for a new mutation")));
	locked.t_self = saved->t_self;
	result = heap_lock_tuple(relation, &locked, GetCurrentCommandId(false), LockTupleExclusive,
							 LockWaitBlock, false, &buffer, &failure
#ifdef USE_PGRAC_CLUSTER
							 ,
							 NULL, NULL
#endif
	);
	if (result != TM_Ok)
		ereport(ERROR, (errmsg("heap lock probe ordinary tuple lock failed: %d", (int)result)));
	LockBuffer(buffer, BUFFER_LOCK_EXCLUSIVE);
	after = heap_lock_probe_tuple(relation, buffer, worker);
	header = (PageHeader)BufferGetPage(buffer);
	if (header->pd_lower != lower || header->pd_upper != upper || header->pd_special != special
		|| after.t_len != saved->t_len || after.t_data->t_hoff != saved->t_data->t_hoff
		|| !TransactionIdEquals(HeapTupleHeaderGetRawXmin(after.t_data),
								HeapTupleHeaderGetRawXmin(saved->t_data))
		|| memcmp((char *)after.t_data + after.t_data->t_hoff,
				  (char *)saved->t_data + saved->t_data->t_hoff,
				  saved->t_len - saved->t_data->t_hoff)
			   != 0
		|| !TransactionIdEquals(HeapTupleHeaderGetRawXmax(after.t_data), xid)
		|| (after.t_data->t_infomask & (HEAP_XMAX_INVALID | HEAP_XMAX_IS_MULTI)) != 0
		|| !HEAP_XMAX_IS_LOCKED_ONLY(after.t_data->t_infomask)
		|| !HEAP_XMAX_IS_EXCL_LOCKED(after.t_data->t_infomask))
		ereport(ERROR,
				(errmsg("heap lock probe did not prove an exact fresh header-only mutation")));
	UnlockReleaseBuffer(buffer);
	heap_freetuple(saved);
	probe_operation(relation, MAIN_FORKNUM, 0, RESOURCE_X_TRACE_OPERATION_DONE, sequence, 1);
	table_close(relation, RowShareLock);
	PG_RETURN_VOID();
}

Datum
test_pgrac_rx_trace_begin(PG_FUNCTION_ARGS)
{
	Relation relation;
	BufferTag tag;
	bool accepted;
	int32 fork = PG_GETARG_INT32(1);
	int32 block = PG_GETARG_INT32(2);
	int64 epoch = PG_GETARG_INT64(3);

	probe_superuser();
	if (fork < MAIN_FORKNUM || fork > VISIBILITYMAP_FORKNUM || block < 0 || epoch <= 0)
		ereport(ERROR, (errmsg("invalid exact observation selector or epoch")));
	relation = table_open(PG_GETARG_OID(0), AccessShareLock);
	if (relation->rd_rel->relkind != RELKIND_RELATION
		|| relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT)
		ereport(ERROR, (errmsg("observation selector requires a permanent table")));
	InitBufferTag(&tag, &relation->rd_locator, fork, block);
	accepted = cluster_pcm_lock_resource_x_trace_begin(&tag, epoch);
	table_close(relation, AccessShareLock);
	PG_RETURN_BOOL(accepted);
}

Datum
test_pgrac_rx_trace_seal(PG_FUNCTION_ARGS)
{
	probe_superuser();
	PG_RETURN_BOOL(cluster_pcm_lock_resource_x_trace_seal(PG_GETARG_INT64(0)));
}

Datum
test_pgrac_rx_trace_release(PG_FUNCTION_ARGS)
{
	probe_superuser();
	PG_RETURN_BOOL(cluster_pcm_lock_resource_x_trace_release(PG_GETARG_INT64(0)));
}

Datum
test_pgrac_rx_trace_stats(PG_FUNCTION_ARGS)
{
	ResourceXTraceStats stats;
	char *result;

	probe_superuser();
	if (!cluster_pcm_lock_resource_x_trace_snapshot(&stats))
		ereport(ERROR, (errmsg("bounded observation is unavailable")));
	result = psprintf("{\"tag\":[%u,%u,%u,%d,%u],\"state\":%u,\"epoch\":%llu,"
					  "\"count\":%llu,\"overflow\":%llu,\"suppressed\":%llu,\"late_events\":%llu,\"exported\":%llu,"
					  "\"started_us\":%llu,\"sealed_us\":%llu,\"capacity\":%u,\"owner_pid\":%d,"
					  "\"record_bytes\":%zu}",
					  stats.tag.spcOid, stats.tag.dbOid, stats.tag.relNumber, stats.tag.forkNum,
					  stats.tag.blockNum, stats.state, (unsigned long long)stats.epoch,
					  (unsigned long long)stats.count, (unsigned long long)stats.overflow,
					  (unsigned long long)stats.suppressed, (unsigned long long)stats.late_events,
					  (unsigned long long)stats.exported,
					  (unsigned long long)stats.started_us, (unsigned long long)stats.sealed_us,
					  stats.capacity, stats.owner_pid, sizeof(ResourceXTraceEvent));
	PG_RETURN_TEXT_P(cstring_to_text(result));
}

Datum
test_pgrac_rx_trace_export(PG_FUNCTION_ARGS)
{
	ResourceXTraceStats stats;
	uint64 epoch = PG_GETARG_INT64(0);
	uint64 cursor = 0;
	Size bytes;
	bytea *result;

	probe_superuser();
	if (!cluster_pcm_lock_resource_x_trace_snapshot(&stats)
		|| stats.state != RESOURCE_X_TRACE_SEALED || stats.epoch != epoch
		|| stats.owner_pid != MyProcPid || stats.count > RESOURCE_X_TRACE_MAX_EVENTS)
		ereport(ERROR, (errmsg("observation export requires the exact sealed owner epoch")));
	bytes = stats.count * sizeof(ResourceXTraceEvent);
	result = palloc(bytes + VARHDRSZ);
	SET_VARSIZE(result, bytes + VARHDRSZ);
	while (cursor < stats.count) {
		/* At most 8 KiB under the observation lock. Formatting, allocation,
		 * interrupts and protocol output are all outside that lock. */
		ResourceXTraceEvent batch[64];
		uint32 copied = cluster_pcm_lock_resource_x_trace_read(epoch, cursor, batch, 64);

		if (copied == 0)
			ereport(ERROR, (errmsg("observation export lost its exact sealed epoch")));
		memcpy(VARDATA(result) + cursor * sizeof(*batch), batch, copied * sizeof(*batch));
		cursor += copied;
		CHECK_FOR_INTERRUPTS();
	}
	PG_RETURN_BYTEA_P(result);
}

/* Native buffer operations for the first-read race TAP; not linked in postgres. */
#include "postgres.h"
#include "access/relation.h"
#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_guc.h"
#include "cluster/cluster_storage_quorum.h"
#else
#include "portability/instr_time.h"
#endif
#include "fmgr.h"
#include "varatt.h"
#include "miscadmin.h"
#include "storage/buf_internals.h"
#include "storage/bufmgr.h"
#include "storage/latch.h"
#include "utils/guc.h"
#include "utils/rel.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(test_pcm_read_source_cached);
PG_FUNCTION_INFO_V1(test_pcm_read_source_page);
PG_FUNCTION_INFO_V1(test_pcm_read_source_flush);
PG_FUNCTION_INFO_V1(test_pcm_read_source_monotonic_us);

static int test_pcm_read_source_hold_shared_ms;

PGDLLEXPORT void _PG_init(void);

void
_PG_init(void)
{
	DefineCustomIntVariable("test_pcm_read_source.hold_shared_ms",
							"Pause a native test page read while holding SHARE.",
							NULL, &test_pcm_read_source_hold_shared_ms,
							0, 0, 30000, PGC_SUSET, 0, NULL, NULL, NULL);
}

static Relation
open_test_relation(Oid oid)
{
	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("superuser required")));
	return relation_open(oid, AccessShareLock);
}

Datum
test_pcm_read_source_cached(PG_FUNCTION_ARGS)
{
	Relation rel = open_test_relation(PG_GETARG_OID(0));
	BufferTag tag;
	bool found = false;
	int i;
	InitBufferTag(&tag, &rel->rd_locator, MAIN_FORKNUM, 0);
	for (i = 0; i < NBuffers; i++) {
		BufferDesc *buf = GetBufferDescriptor(i);
		uint32 state = LockBufHdr(buf);
		found = (state & BM_TAG_VALID) != 0 && BufferTagsEqual(&buf->tag, &tag);
		UnlockBufHdr(buf, state);
		if (found)
			break;
	}
	relation_close(rel, AccessShareLock);
	PG_RETURN_BOOL(found);
}

/* The four test instances share one kernel clock for the entire run. */
static int64
read_test_clock_us(void)
{
	uint64		now_us = 0;

#ifdef USE_PGRAC_CLUSTER
	now_us = cluster_storage_quorum_now_us();
#elif defined(WIN32) || defined(CLOCK_MONOTONIC)
	instr_time	now;

	INSTR_TIME_SET_CURRENT(now);
	now_us = INSTR_TIME_GET_MICROSEC(now);
#endif
	if (now_us == 0 || now_us > PG_INT64_MAX)
		elog(ERROR, "cannot sample the monotonic test clock");
	return (int64) now_us;
}

Datum
test_pcm_read_source_monotonic_us(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT64(read_test_clock_us());
}

static bytea *
read_test_page(Oid oid, bool flush)
{
	Relation rel = open_test_relation(oid);
	Buffer buffer = ReadBuffer(rel, 0);
	bytea *result = palloc(VARHDRSZ + BLCKSZ);
	bool trace_hold = !flush && test_pcm_read_source_hold_shared_ms > 0;
	int node = -1;
	int64 unlocked_us = 0;

	SET_VARSIZE(result, VARHDRSZ + BLCKSZ);
	LockBuffer(buffer, BUFFER_LOCK_SHARE);
	if (flush)
		FlushOneBuffer(buffer);
	else if (trace_hold)
	{
		const int64 hold_us = (int64) test_pcm_read_source_hold_shared_ms * 1000;
		int64 start_us;
		int64 now_us;

#ifdef USE_PGRAC_CLUSTER
		node = cluster_node_id;
#endif
		ereport(LOG, (errmsg_internal("TEST_PCM_READ_SOURCE phase=SHARED_HELD mono_us=" INT64_FORMAT
			" node=%d pid=%d tag=%u/%u/%u/0/0 buffer=%d hold_ms=%d",
			read_test_clock_us(), node, MyProcPid, rel->rd_locator.spcOid,
			rel->rd_locator.dbOid, rel->rd_locator.relNumber, buffer,
			test_pcm_read_source_hold_shared_ms)));
		/* Start the full hold after logging, as with the original pg_sleep. */
		start_us = read_test_clock_us();
		/* A signal can wake the latch early. Recompute the remaining hold. */
		for (;;)
		{
			int64 remaining_us;

			CHECK_FOR_INTERRUPTS();
			now_us = read_test_clock_us();
			if (now_us < start_us)
				elog(ERROR, "monotonic test clock moved backwards");
			remaining_us = hold_us - (now_us - start_us);
			if (remaining_us <= 0)
				break;
			(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 (long) ((remaining_us + 999) / 1000), WAIT_EVENT_PG_SLEEP);
			ResetLatch(MyLatch);
		}
	}
	memcpy(VARDATA(result), BufferGetPage(buffer), BLCKSZ);
	LockBuffer(buffer, BUFFER_LOCK_UNLOCK);
	if (trace_hold)
		unlocked_us = read_test_clock_us();
	ReleaseBuffer(buffer);
	if (trace_hold)
		ereport(LOG, (errmsg_internal("TEST_PCM_READ_SOURCE phase=SHARED_RELEASE mono_us=" INT64_FORMAT
			" node=%d pid=%d tag=%u/%u/%u/0/0 buffer=%d hold_ms=%d",
			unlocked_us, node, MyProcPid, rel->rd_locator.spcOid,
			rel->rd_locator.dbOid, rel->rd_locator.relNumber, buffer,
			test_pcm_read_source_hold_shared_ms)));
	relation_close(rel, AccessShareLock);
	return result;
}

Datum
test_pcm_read_source_page(PG_FUNCTION_ARGS)
{
	PG_RETURN_BYTEA_P(read_test_page(PG_GETARG_OID(0), false));
}

Datum
test_pcm_read_source_flush(PG_FUNCTION_ARGS)
{
	PG_RETURN_BYTEA_P(read_test_page(PG_GETARG_OID(0), true));
}

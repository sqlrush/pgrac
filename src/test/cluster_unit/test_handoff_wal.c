/*-------------------------------------------------------------------------
 *
 * test_handoff_wal.c
 *	  Capture WAL assembled during handoff.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_handoff_wal.c
 *
 * NOTES
 *	  Use the native registration, assembly and retry loop. Replace only
 *	  the insertion destination and unrelated backend services.
 *
 *-------------------------------------------------------------------------
 */
#include "../../backend/access/transam/xloginsert.c"
#include "test_handoff_wal.h"

static XLogRecPtr fixture_redo;
static bool fixture_fpw;
static XLogRecPtr stream_end[2];
XLogRecPtr handoff_retry_redo;
XLogRecPtr handoff_fpw_lsn;
unsigned handoff_attempts;
bool handoff_enable_fpw_on_insert;
int handoff_left_origin[2];
XLogRecPtr handoff_left_lsn[2];
const DecodedXLogRecord *handoff_record;
ProcessingMode Mode = NormalProcessing;
XLogRecPtr ProcLastRecPtr;
static bool consistency[RM_MAX_ID + 1];
bool *wal_consistency_checking = consistency;
int wal_compression = WAL_COMPRESSION_NONE;
RepOriginId replorigin_session_origin = InvalidRepOriginId;

void
handoff_wal_reset(XLogRecPtr redo, bool fpw)
{
	static registered_buffer buffers[4];
	static XLogRecData refs[32];
	static union {
		uint64 align;
		char bytes[HEADER_SCRATCH_SIZE];
	} scratch;

	XLogResetInsertion();
	registered_buffers = buffers;
	max_registered_buffers = lengthof(buffers);
	rdatas = refs;
	max_rdatas = lengthof(refs);
	hdr_scratch = scratch.bytes;
	fixture_redo = redo;
	fixture_fpw = fpw;
	handoff_attempts = 0;
	handoff_enable_fpw_on_insert = false;
	handoff_retry_redo = InvalidXLogRecPtr;
	stream_end[0] = 0x100000;
	stream_end[1] = 0x800000;
}

bool
XLogInsertAllowed(void)
{
	return true;
}
void
GetFullPageWriteInfo(XLogRecPtr *redo, bool *fpw)
{
	*redo = fixture_redo;
	*fpw = fixture_fpw;
}

XLogRecPtr
XLogInsertRecord(XLogRecData *rdt, XLogRecPtr fpw_lsn, uint8 flags, int num_fpi,
				 bool topxid_included)
{
	static DecodedXLogRecord *decoded;
	XLogRecord *header = (XLogRecord *)rdt->data;
	char *raw = malloc(header->xl_tot_len);
	Size used = 0;
	XLogReaderState reader = { 0 };
	char errmsg_buf[BLCKSZ];
	char *error = NULL;

	if (handoff_attempts < 2 && registered_buffers[0].in_use) {
		Page left = registered_buffers[0].page;
		int origin;

		handoff_left_lsn[handoff_attempts] = PageGetLSN(left);
		handoff_left_origin[handoff_attempts] = PageGetLSNOrigin(left, &origin) ? origin : -1;
	}
	handoff_attempts++;
	if (handoff_enable_fpw_on_insert && !fixture_fpw) {
		fixture_fpw = true;
		free(raw);
		return InvalidXLogRecPtr;
	}
	handoff_fpw_lsn = fpw_lsn;
	if (handoff_retry_redo != InvalidXLogRecPtr) {
		fixture_redo = handoff_retry_redo;
		handoff_retry_redo = InvalidXLogRecPtr;
		if (fpw_lsn != InvalidXLogRecPtr && fpw_lsn <= fixture_redo) {
			free(raw);
			return InvalidXLogRecPtr;
		}
	}
	for (; rdt; rdt = rdt->next) {
		if (rdt->len > header->xl_tot_len - used)
			abort();
		memcpy(raw + used, rdt->data, rdt->len);
		used += rdt->len;
	}
	if (used != header->xl_tot_len)
		abort();
	free(decoded);
	decoded = calloc(1, DecodeXLogRecordRequiredSpace(used));
	reader.errormsg_buf = errmsg_buf;
	ProcLastRecPtr = stream_end[cluster_node_id];
	if (!DecodeXLogRecord(&reader, decoded, (XLogRecord *)raw, ProcLastRecPtr, &error)) {
		fprintf(stderr, "WAL decode failed: %s\n", error ? error : "unknown");
		abort();
	}
	free(raw);
	handoff_record = decoded;
	stream_end[cluster_node_id] += MAXALIGN(used);
	return stream_end[cluster_node_id];
}

TransactionId
GetCurrentTransactionIdIfAny(void)
{
	return 500;
}
bool
IsSubxactTopXidLogPending(void)
{
	return false;
}
TransactionId
GetTopTransactionIdIfAny(void)
{
	abort();
}
int
errdetail_internal(const char *fmt, ...)
{
	return 0;
}
bool
rf_page_anchor_cache_record_v1(const RfPageAnchorCacheKeyV1 *key, bool inserted, bool apply)
{
	abort();
}
bool
rf_page_anchor_cache_incarnation_matches_v1(const RfPageAnchorCacheKeyV1 *key, const uint8 inc[16])
{
	abort();
}
ClusterPageWalCaptureResultV1
cluster_page_wal_capture_native_v1(Buffer buffer, const RfPageVersionEdgeEntryV1 *edge,
								   uint64 token, XLogRecPtr start, XLogRecPtr end, uint32 crc,
								   uint8 rmgr, uint8 info)
{
	return CLUSTER_PAGE_WAL_CAPTURED;
}
bool
cluster_page_wal_forget_v1(Buffer buffer)
{
	abort();
}

/*-------------------------------------------------------------------------
 *
 * cluster_cold_recovery_io.c
 *	  I/O for typed cold-crash replay: participant census, pass-1 scans,
 *	  DATA observation, the pass-2 source reader and the completion proof
 *	  and durability barrier.
 *
 *	  The census selects, from one cold read scope over every ROOT slot,
 *	  each writer generation with retained WAL: crashed ones are replayed,
 *	  older or closed ones are history only.  Pass 1 visits every retained
 *	  record of a crashed (RECOVERY_REQUIRED) root through the sealed recovery
 *	  visitor, and of a history-only generation through that read scope, and
 *	  feeds the plan; nothing visited is trusted until the visit and the
 *	  observed cut both match the ROOT.  DATA observation and the SPACE
 *	  owner's pass-1 check read storage directly, before replay touches
 *	  shared buffers.  Pass 2 re-reads the same generation through the
 *	  selected restart-input segment opener; the caller compares each record
 *	  with its pass-1 identity.  Before a replayed generation is published
 *	  recovered, its pass-2 cut is proven against its ROOT and the files
 *	  pass 2 changed are made durable (their dirty buffers written, each
 *	  fork fsynced).  Nothing else here writes; nothing locks pages or
 *	  grants replay authority.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_cold_recovery_io.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-s9p2-05-instance-and-cluster-recovery.md
 *	  Spec: spec-s9p2-03-shared-wal-and-checkpoint.md
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_relmap_checkpoint.h"

#ifdef USE_PGRAC_CLUSTER

#include <unistd.h>

#include "access/clog.h"
#include "access/commit_ts.h"
#include "access/multixact.h"
#include "access/subtrans.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_cold_relmap.h"
#include "cluster/cluster_cold_recovery_plan_internal.h"
#include "cluster/cluster_cold_recovery_census.h"
#include "cluster/cluster_control_root.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/cluster_side_online_plan.h"
#include "cluster/cluster_wal_restart_read.h"
#include "cluster/cluster_wal_tail.h"
#include "cluster/storage/cluster_undo_buf.h"
#include "pgstat.h"
#include "postmaster/bgwriter.h"
#include "storage/bufmgr.h"
#include "storage/bufpage.h"
#include "storage/smgr.h"
#include "utils/relmapper.h"

struct ClusterColdReaderV1 {
	ClusterWalSourceRef source;
	XLogReaderState *reader;
	int segment_fd;
	XLogSegNo segment_no;
};

static int
cold_reader_page_read(XLogReaderState *state, XLogRecPtr target_page, int required,
					  XLogRecPtr target_record, char *read_buffer)
{
	ClusterColdReaderV1 *cold = (ClusterColdReaderV1 *)state->private_data;
	XLogSegNo segment_no;
	int read_bytes;

	(void)target_record;
	XLByteToSeg(target_page, segment_no, state->segcxt.ws_segsize);
	if (cold->segment_fd < 0 || segment_no != cold->segment_no) {
		ClusterControlRootResult result;

		if (cold->segment_fd >= 0) {
			close(cold->segment_fd);
			cold->segment_fd = -1;
		}
		result = cluster_wal_restart_segment_open(cluster_wal_threads_dir, &cold->source,
												  cold->source.timeline, segment_no,
												  state->segcxt.ws_segsize, &cold->segment_fd);
		if (result == CLUSTER_CONTROL_ROOT_ABSENT)
			return -1; /* end of the selected stream */
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("could not open selected WAL segment of thread %u for cold replay",
							cold->source.claim.identity.origin_thread_id),
					 errdetail("Segment " UINT64_FORMAT ", root result %d.", (uint64)segment_no,
							   (int)result),
					 errhint("Preserve every original WAL generation; no fallback source is "
							 "permitted.")));
		cold->segment_no = segment_no;
	}
	pgstat_report_wait_start(WAIT_EVENT_WAL_READ);
	read_bytes = pg_pread(cold->segment_fd, read_buffer, XLOG_BLCKSZ,
						  (off_t)XLogSegmentOffset(target_page, state->segcxt.ws_segsize));
	pgstat_report_wait_end();
	if (read_bytes < required)
		return -1;
	return read_bytes;
}

ClusterColdReaderV1 *
cluster_cold_reader_open_v1(const ClusterWalSourceRef *source, uint64 system_identifier,
							XLogRecPtr start)
{
	ClusterColdReaderV1 *cold;

	if (source == NULL || source->timeline == 0 || system_identifier == 0
		|| start == InvalidXLogRecPtr || cluster_wal_threads_dir == NULL
		|| cluster_wal_threads_dir[0] == '\0')
		return NULL;
	cold = (ClusterColdReaderV1 *)palloc0(sizeof(*cold));
	cold->source = *source;
	cold->segment_fd = -1;
	cold->reader = XLogReaderAllocate(wal_segment_size, NULL,
									  XL_ROUTINE(.page_read = cold_reader_page_read), cold);
	if (cold->reader == NULL) {
		pfree(cold);
		return NULL;
	}
	cold->reader->system_identifier = system_identifier;
	cold->reader->seg.ws_tli = source->timeline;
	cold->reader->cluster_expected_thread_id = source->claim.identity.origin_thread_id;
	XLogBeginRead(cold->reader, start);
	return cold;
}

XLogReaderState *
cluster_cold_reader_next_v1(ClusterColdReaderV1 *cold, char **errormsg)
{
	if (errormsg != NULL)
		*errormsg = NULL;
	if (cold == NULL || cold->reader == NULL)
		return NULL;
	return XLogReadRecord(cold->reader, errormsg) != NULL ? cold->reader : NULL;
}

void
cluster_cold_reader_close_v1(ClusterColdReaderV1 **cold_address)
{
	ClusterColdReaderV1 *cold;

	if (cold_address == NULL || *cold_address == NULL)
		return;
	cold = *cold_address;
	if (cold->segment_fd >= 0)
		close(cold->segment_fd);
	if (cold->reader != NULL)
		XLogReaderFree(cold->reader);
	pfree(cold);
	*cold_address = NULL;
}

/* Both SPACE pages as storage holds them; zero where a block is absent. */
static void
cold_read_space_pages(RelFileLocator locator, PGAlignedBlock pages[2])
{
	SMgrRelation relation = smgropen(locator, InvalidBackendId);
	BlockNumber nblocks = 0;
	BlockNumber block;

	memset(pages, 0, 2 * sizeof(PGAlignedBlock));
	if (smgrexists(relation, SPACE_FORKNUM))
		nblocks = smgrnblocks(relation, SPACE_FORKNUM);
	for (block = 0; block < 2 && block < nblocks; block++)
		smgrread(relation, SPACE_FORKNUM, block, pages[block].data);
}

static void
cold_space_key(const ClusterColdObserverV1 *observer, RelFileLocator locator,
			   ClusterSpaceIdentityKey *key)
{
	memset(key, 0, sizeof(*key));
	key->system_identifier = observer->system_identifier;
	key->database_incarnation = observer->database_incarnation;
	memcpy(key->storage_uuid, observer->storage_uuid, 16);
	key->locator = locator;
}

/*
 * The relation's live SPACE identity names the incarnation a page header
 * belongs to.  Without one (not yet written for a relation created in the
 * replayed WAL, dropped, or unreadable) the page is reported NO_IDENTITY
 * and the planner decides.
 */
static void
cold_observe_incarnation(ClusterColdObserverV1 *observer, RelFileLocator locator,
						 ClusterColdDataV1 *out)
{
	if (!observer->cached_valid || !RelFileLocatorEquals(observer->cached_locator, locator)) {
		ClusterSpaceIdentityKey key;
		ClusterSpaceIdentity identity;
		PGAlignedBlock pages[2];
		uint64 token;

		cold_space_key(observer, locator, &key);
		cold_read_space_pages(locator, pages);
		observer->cached_no_identity
			= !cluster_space_identity_page_decode(pages[0].data, BLCKSZ, SPACE_FORKNUM, 0, &key,
												  &identity, &token)
			  || identity.state != CLUSTER_SPACE_IDENTITY_LIVE;
		memset(observer->cached_incarnation, 0, 16);
		if (!observer->cached_no_identity)
			memcpy(observer->cached_incarnation, identity.incarnation, 16);
		observer->cached_locator = locator;
		observer->cached_valid = true;
	}
	if (observer->cached_no_identity)
		out->flags |= CLUSTER_COLD_DATA_FLAG_NO_IDENTITY;
	memcpy(out->version.segment_incarnation, observer->cached_incarnation, 16);
}

bool
cluster_cold_space_check_v1(void *arg, const RelFileLocator *locator,
							const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 *order)
{
	ClusterColdObserverV1 *observer = (ClusterColdObserverV1 *)arg;
	ClusterSpaceIdentityKey key;
	ClusterSpaceRecoveryInput *owned;
	ClusterSpaceRecoveryImage *image;
	PGAlignedBlock pages[2];
	bool proven;
	uint32 i;

	if (observer == NULL || locator == NULL || inputs == NULL || order == NULL || count == 0)
		return false;
	owned = (ClusterSpaceRecoveryInput *)palloc_extended((Size)count * sizeof(*owned),
														 MCXT_ALLOC_HUGE | MCXT_ALLOC_NO_OOM);
	image = (ClusterSpaceRecoveryImage *)palloc_extended(sizeof(*image), MCXT_ALLOC_NO_OOM);
	if (owned == NULL || image == NULL) {
		if (owned != NULL)
			pfree(owned);
		if (image != NULL)
			pfree(image);
		return false;
	}
	for (i = 0; i < count; i++) {
		owned[i].data = inputs[i].payload;
		owned[i].length = inputs[i].payload_length;
	}
	cold_space_key(observer, *locator, &key);
	cold_read_space_pages(*locator, pages);
	proven = cluster_space_recovery_prepare(owned, count, &key, pages[0].data, pages[1].data, order,
											image);
	observer->space_relations_checked++;
	pfree(image);
	pfree(owned);
	return proven;
}

bool
cluster_cold_observe_data_v1(void *arg, const RfPageIdentityV1 *page, ClusterColdDataV1 *out)
{
	ClusterColdObserverV1 *observer = (ClusterColdObserverV1 *)arg;
	PGAlignedBlock block;
	SMgrRelation relation;
	ForkNumber fork;
	bool header_valid;

	if (observer == NULL || page == NULL || out == NULL || page->forknum > MAX_FORKNUM)
		return false;
	memset(out, 0, sizeof(*out));
	fork = (ForkNumber)page->forknum;
	observer->pages_observed++;
	relation = smgropen(page->locator, InvalidBackendId);
	if (!smgrexists(relation, fork) || page->blockno >= smgrnblocks(relation, fork)) {
		out->kind = CLUSTER_COLD_DATA_ABSENT;
		out->flags = CLUSTER_COLD_DATA_FLAG_CONTENT_VERIFIED;
		return true;
	}
	smgrread(relation, fork, page->blockno, block.data);
	/* The classifier compares the data checksum itself, so a page the native
	 * check passes under ignore_checksum_failure is still judged torn. */
	header_valid = PageIsVerifiedExtended((Page)block.data, page->blockno, 0);
	if (!cluster_cold_classify_page_v1(block.data, page->blockno, header_valid,
									   DataChecksumsEnabled(), out))
		return false;
	if (out->kind == CLUSTER_COLD_DATA_INVALID) {
		observer->pages_invalid++;
		return true;
	}
	cold_observe_incarnation(observer, page->locator, out);
	return true;
}

bool
cluster_cold_data_readback_v1(ClusterColdTypedV1 *typed)
{
	ClusterColdDiagV1 diag;
	ClusterColdDetailV1 detail;

	if (typed == NULL || typed->refusal != CLUSTER_COLD_OK)
		return false;
	/* SPACE redo can replace the identity cached during the initial seal. */
	typed->observer.cached_valid = false;
	detail = cluster_cold_plan_readback_v1(typed->plan, cluster_cold_observe_data_v1,
										   &typed->observer, &diag);
	if (detail != CLUSTER_COLD_OK) {
		typed->refusal = detail;
		snprintf(typed->refusal_detail, sizeof(typed->refusal_detail),
				 "PAGE readback failed: result %u participant %u record %X/%X relation %u "
				 "fork %u block %u",
				 (unsigned)detail, (unsigned)diag.participant, LSN_FORMAT_ARGS(diag.read_rec_ptr),
				 diag.page.locator.relNumber, (unsigned)diag.page.forknum, diag.page.blockno);
		return false;
	}
	return true;
}

typedef struct ColdScanWork {
	ClusterColdPlanV1 *plan;
	RfSideOnlinePlanV1 *side_plan;
	bool relmap_required;
	uint16 source_thread;
	TimeLineID timeline;
	uint32 participant;
	uint64 system_identifier;
	uint8 storage_uuid[16];
	bool space_active;
	bool foreign;
	ClusterColdDetailV1 detail;
	ClusterColdScanResultV1 *result;
	ClusterColdXidProgressV1 history_xid;
	ClusterWalRecoveryCheckpointV1 checkpoint;
	bool checkpoint_required;
	bool checkpoint_seen;
	ClusterControlRootIdentity source_identity;
	ClusterColdDecodedV1 decoded;
} ColdScanWork;

/* Observe the original rejecting reader, never a prior decoded record.
 * Failure diagnostics only: no payload, allocation or extra source read. */
static void
cold_scan_failed_record(ClusterColdScanResultV1 *result, XLogReaderState *reader)
{
	if (reader->record == NULL)
		return;
	result->failed_record_present = true;
	result->failed_record_rmid = XLogRecGetRmid(reader);
	result->failed_record_info = XLogRecGetInfo(reader);
	result->failed_record_length = XLogRecGetTotalLen(reader);
	result->failed_record_data_length = XLogRecGetDataLen(reader);
}

/* A declared external obligation cannot survive a discarded SIDE prefix. */
static RfPageProofDetailV1
cold_declared_side_capture(ColdScanWork *work, const RfPageOnlineRecordIdentityV1 *identity,
	const ClusterColdRelmapInputV1 *input)
{
	RfPageProofDetailV1 captured;
	PG_TRY();
	{
		const ClusterColdRecordV1 *record = &work->decoded.record;
		if (record->rmid == RM_RELMAP_ID && record->info == XLOG_RELMAP_CREATE_V1
			&& record->end_rec_ptr > work->checkpoint.checkpoint.redo) {
			const ClusterColdRelmapCreateInputV1 *created =
				cluster_cold_plan_relmap_create_captured_v1(work->plan, work->participant, record);
			captured = created != NULL
				? rf_side_online_plan_feed_relmap_create_v1(work->side_plan,
					&work->decoded.detached, identity, created)
				: RF_PAGE_PROOF_DETAIL_IDENTITY_MISMATCH;
		} else
			captured = input != NULL
				? rf_side_online_plan_feed_relmap_v1(work->side_plan, &work->decoded.detached,
					identity, input)
				: rf_side_online_plan_feed_record_v1(work->side_plan, &work->decoded.detached, identity);
	}
	PG_CATCH();
	{
		cluster_cold_plan_relmap_invalidate_v1(work->plan);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (captured != RF_PAGE_PROOF_DETAIL_OK)
		cluster_cold_plan_relmap_invalidate_v1(work->plan);
	return captured;
}

static bool
cold_scan_visit(XLogReaderState *reader, void *arg)
{
	ColdScanWork *work = (ColdScanWork *)arg;

	CHECK_FOR_INTERRUPTS();
	if (work->relmap_required && work->side_plan == NULL) {
		cluster_cold_plan_relmap_invalidate_v1(work->plan);
		work->detail = CLUSTER_COLD_SIDE_OWNER_MISSING;
		work->result->failed_read_rec_ptr = reader->ReadRecPtr;
		cold_scan_failed_record(work->result, reader);
		return false;
	}
	/*
	 * The selected control-file copy must describe this exact native WAL
	 * record. Keep every field, including counters, bound to its source.
	 */
	if (work->checkpoint_required && reader->ReadRecPtr == work->checkpoint.checkpoint_start) {
		uint8 info = XLogRecGetInfo(reader);

		if (work->checkpoint_seen || XLogRecGetRmid(reader) != RM_XLOG_ID
			|| (info != XLOG_CHECKPOINT_ONLINE && info != XLOG_CHECKPOINT_SHUTDOWN)
			|| XLogRecGetXid(reader) != InvalidTransactionId || XLogRecMaxBlockId(reader) >= 0
			|| XLogRecGetDataLen(reader) != sizeof(CheckPoint) || XLogRecGetData(reader) == NULL
			|| memcmp(XLogRecGetData(reader), &work->checkpoint.checkpoint, sizeof(CheckPoint))
				   != 0) {
			work->detail = CLUSTER_COLD_SOURCE_GAP;
			work->result->failed_read_rec_ptr = reader->ReadRecPtr;
			cold_scan_failed_record(work->result, reader);
			return false;
		}
		{
			const uint8 zero[160] = { 0 };
			ClusterRelmapCheckpointWindow window;
			if (memcmp(work->checkpoint.native_window, zero, 160) != 0
				&& (!cluster_control_root_identity_equal(&work->source_identity,
														 &work->checkpoint.source.claim.identity)
					|| !cluster_relmap_checkpoint_window_decode_v1(
						work->checkpoint.native_window, &work->checkpoint.checkpoint,
						reader->ReadRecPtr, reader->EndRecPtr, &work->source_identity,
						work->checkpoint.source.claim.database_incarnation, &window))) {
				work->detail = CLUSTER_COLD_SOURCE_GAP;
				work->result->failed_read_rec_ptr = reader->ReadRecPtr;
				return false;
			}
		}
		work->checkpoint_seen = true;
	}
	work->detail
		= cluster_cold_recovery_decode_v1(reader, work->system_identifier, work->storage_uuid,
										  work->space_active, work->foreign, &work->decoded);
	/* The control registration was fixed before scanning. Bind only this
	 * original decoded post-redo RMC1, then let the original feed/cut proof
	 * consume it. No second scan or retained pre-feed record batch. */
	if (work->detail == CLUSTER_COLD_OK && work->decoded.record.rmid == RM_RELMAP_ID
		&& work->decoded.record.info == XLOG_RELMAP_CREATE_V1
		&& work->decoded.record.end_rec_ptr > work->checkpoint.checkpoint.redo)
		work->detail = cluster_cold_plan_relmap_create_bind_v1(work->plan,
			work->participant, &work->checkpoint.source, &work->decoded.record);
	if (work->detail == CLUSTER_COLD_OK && work->plan->relmap_scan_owner
		&& work->participant < work->plan->relmap_scan_owner->replay_count
		&& work->decoded.record.rmid == RM_RELMAP_ID && work->decoded.record.info == XLOG_RELMAP_UPDATE_V2
		&& reader->EndRecPtr > work->checkpoint.checkpoint.redo) {
		work->relmap_required = true;
		work->detail = work->side_plan == NULL ? CLUSTER_COLD_SIDE_OWNER_MISSING
			: cold_relmap_bind_scanned_update(work->plan, work->participant,
				&work->checkpoint.source, reader, &work->decoded.record);
		if (work->detail != CLUSTER_COLD_OK) {
			work->plan->relmap_failed = true;
			work->plan->phase = COLD_PHASE_FAILED;
		}
	}
	if (work->detail == CLUSTER_COLD_OK)
		work->detail
			= cluster_cold_plan_feed_v1(work->plan, work->participant, &work->decoded.record);
	if (work->detail == CLUSTER_COLD_OK && work->history_xid.begun && !work->history_xid.failed) {
		ClusterColdXidProgressV1 *xid = &work->history_xid;
		const ClusterColdRecordV1 *record = &work->decoded.record;

		/* History still grants no physical replay. Only records at the
		 * original checkpoint's redo cut advance this read-only counter. */
		if (record->read_rec_ptr >= xid->source.native_redo)
			(void)cluster_cold_xid_record_v1(xid, &xid->source, record, &work->decoded.xid_input);
		else if (record->end_rec_ptr > xid->source.native_redo) {
			xid->failed = true;
			xid->next_xid = 0;
		}
	}
	if (work->detail == CLUSTER_COLD_OK && work->side_plan != NULL) {
		const ClusterColdRecordV1 *record = &work->decoded.record;
		RfPageOnlineRecordIdentityV1 identity = { 0 };
		RfPageProofDetailV1 captured;
		const ClusterColdRelmapInputV1 *relmap_input = record->rmid == RM_RELMAP_ID
			? cluster_cold_plan_relmap_captured_v1(work->plan, work->participant, record) : NULL;

		/* Each SIDE plan owns exactly this original source, independently
		 * of the PAGE plan's participant order and history-only sources. */
		identity.record.system_identifier = work->system_identifier;
		memcpy(identity.record.storage_uuid, work->storage_uuid, 16);
		identity.record.origin_thread = work->source_thread;
		identity.record.timeline_id = work->timeline;
		identity.record.read_rec_ptr = record->read_rec_ptr;
		identity.record.end_rec_ptr = record->end_rec_ptr;
		identity.record.record_crc = record->record_crc;
		identity.record.rmid = record->rmid;
		identity.record.info = record->info;
		captured = work->relmap_required
			? cold_declared_side_capture(work, &identity, relmap_input)
			: rf_side_online_plan_feed_record_v1(work->side_plan, &work->decoded.detached, &identity);
		if (work->relmap_required && captured != RF_PAGE_PROOF_DETAIL_OK) {
			work->decoded.route_detail = (uint8)captured;
			work->detail = captured == RF_PAGE_PROOF_DETAIL_CAPACITY
				? CLUSTER_COLD_CAPACITY : CLUSTER_COLD_SIDE_OWNER_MISSING;
		}

		if (captured == RF_PAGE_PROOF_DETAIL_SIDE_INCOMPLETE
			|| captured == RF_PAGE_PROOF_DETAIL_OPCODE_UNSUPPORTED) {
			/* The original plan above owns native/history acceptance. A
			 * narrower SIDE profile cannot invalidate it, but this source
			 * must never expose a partial SIDE plan as executable. */
			work->result->side_capture_detail = (uint8)captured;
			work->result->side_capture_read_rec_ptr = record->read_rec_ptr;
			work->side_plan = NULL;
		} else if (captured != RF_PAGE_PROOF_DETAIL_OK) {
			work->decoded.route_detail = (uint8)captured;
			work->detail = captured == RF_PAGE_PROOF_DETAIL_CAPACITY
							   ? CLUSTER_COLD_CAPACITY
							   : CLUSTER_COLD_SIDE_OWNER_MISSING;
		}
	}
	if (work->detail != CLUSTER_COLD_OK) {
		work->result->failed_read_rec_ptr = reader->ReadRecPtr;
		work->result->route_detail = work->decoded.route_detail;
		cold_scan_failed_record(work->result, reader);
		return false;
	}
	work->result->records++;
	return true;
}

static ColdScanWork *
cold_scan_work(ClusterColdPlanV1 *plan, uint32 participant, const ClusterControlRootIdentity *id,
			   bool space_active, bool foreign, ClusterColdScanResultV1 *result)
{
	ColdScanWork *work = (ColdScanWork *)palloc0(sizeof(*work));

	work->plan = plan;
	work->participant = participant;
	work->relmap_required = cluster_cold_plan_relmap_required_v1(plan, participant);
	work->system_identifier = id->system_identifier;
	work->source_identity = *id;
	memcpy(work->storage_uuid, id->storage_uuid, 16);
	work->space_active = space_active;
	work->foreign = foreign;
	work->detail = CLUSTER_COLD_OK;
	work->result = result;
	return work;
}

/* Visited records are provisional until the visit and its observed cut
 * (record count, complete end) match the ROOT record's validated tail. */
static ClusterColdDetailV1
cold_scan_finish(ColdScanWork *work, ClusterControlRootResult visit,
				 const ClusterWalTailObservation *observed, XLogRecPtr tail)
{
	ClusterColdScanResultV1 *result = work->result;
	ClusterColdDetailV1 detail = work->detail;

	cluster_cold_decoded_release_v1(&work->decoded);
	result->root_result = (int)visit;
	if (detail == CLUSTER_COLD_OK
		&& (visit != CLUSTER_CONTROL_ROOT_OK_PRIMARY || observed->records != result->records
			|| observed->complete_end != tail
			|| (work->checkpoint_required && !work->checkpoint_seen)))
		detail = CLUSTER_COLD_SOURCE_GAP;
	if (detail == CLUSTER_COLD_OK && work->history_xid.begun && !work->history_xid.failed) {
		ClusterColdXidProgressV1 *xid = &work->history_xid;
		uint64 next;

		/* While visiting, expected_records is only a byte-derived upper
		 * bound. The original full retained visit above has now proved the
		 * complete input count/cut; freeze its post-redo count, then require
		 * the ordered fold to reach that exact tail. No effect is certified. */
		xid->expected_records = xid->records;
		if (cluster_cold_xid_candidate_v1(xid, &xid->source, &next))
			result->history_xid = *xid;
	}
	if (detail == CLUSTER_COLD_OK && work->checkpoint_required && work->checkpoint_seen)
		memcpy(result->native_window, work->checkpoint.native_window,
			   sizeof(result->native_window));
	pfree(work);
	return detail;
}

/* Optional counter capture uses the original immutable checkpoint, not the
 * history participant's mutation cut at tail. Missing/unsupported inputs
 * leave no candidate without changing the original plan's acceptance. */
static void
cold_scan_history_xid_begin(ColdScanWork *work, const ClusterWalInputV1 *input)
{
	const ClusterControlRootSnapshot *root = &input->checkpoint;
	const CheckPoint *checkpoint = &input->native_checkpoint;
	ClusterColdParticipantV1 source = { 0 };

	if (!cluster_control_root_identity_equal(&root->identity, &input->source.claim.identity)
		|| input->source.timeline != root->checkpoint_tli
		|| XLogRecPtrIsInvalid(input->checkpoint_start)
		|| checkpoint->ThisTimeLineID != root->checkpoint_tli
		|| checkpoint->redo != input->native_redo)
		return;
	source.thread_id = root->identity.origin_thread_id;
	source.timeline = root->checkpoint_tli;
	source.owner_incarnation = root->identity.origin_owner_incarnation;
	source.physical_lower = root->checkpoint_lower_lsn;
	source.native_redo = checkpoint->redo;
	source.tail_end = root->validated_tail_lsn_exclusive;
	if (source.native_redo < source.physical_lower || source.native_redo > source.tail_end)
		return;
	(void)cluster_cold_xid_begin_v1(&work->history_xid, &source,
									U64FromFullTransactionId(checkpoint->nextXid),
									source.tail_end - source.native_redo);
}

static bool
cold_scan_checkpoint_valid(const ClusterControlRootSnapshot *root,
						   const ClusterWalRecoveryCheckpointV1 *checkpoint)
{
	return !XLogRecPtrIsInvalid(checkpoint->checkpoint_start)
		   && checkpoint->checkpoint_start >= root->checkpoint_lower_lsn
		   && checkpoint->checkpoint_start < root->validated_tail_lsn_exclusive
		   && !XLogRecPtrIsInvalid(checkpoint->checkpoint.redo)
		   && checkpoint->checkpoint.redo >= root->checkpoint_lower_lsn
		   && checkpoint->checkpoint.redo <= checkpoint->checkpoint_start
		   && checkpoint->checkpoint.ThisTimeLineID == root->checkpoint_tli;
}

static ClusterColdDetailV1
cold_scan_root(ClusterColdPlanV1 *plan, uint32 participant, const ClusterControlRootSnapshot *root,
			   const ClusterControlRootReadToken *token, bool space_active, bool foreign,
			   struct RfSideOnlinePlanV1 *side_plan, ClusterColdScanResultV1 *result,
			   const uint64 *deadline)
{
	ColdScanWork *work;
	ClusterWalTailObservation observed;
	ClusterControlRootResult visit;
	ClusterWalRecoveryCheckpointV1 checkpoint;

	if (result == NULL)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	memset(result, 0, sizeof(*result));
	if (plan == NULL || root == NULL || token == NULL)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	visit = deadline != NULL
				? cluster_control_root_recovery_checkpoint_deadline_v1(root, token, &checkpoint,
																	   *deadline)
				: cluster_control_root_recovery_checkpoint_v1(root, token, &checkpoint);
	result->root_result = (int)visit;
	if (visit != CLUSTER_CONTROL_ROOT_OK_PRIMARY || !cold_scan_checkpoint_valid(root, &checkpoint))
		return CLUSTER_COLD_SOURCE_GAP;
	work = cold_scan_work(plan, participant, &root->identity, space_active, foreign, result);
	work->checkpoint = checkpoint;
	work->checkpoint_required = true;
	work->side_plan = side_plan;
	work->source_thread = root->identity.origin_thread_id;
	work->timeline = root->checkpoint_tli;
	memset(&observed, 0, sizeof(observed));
	visit
		= deadline != NULL
			  ? cluster_control_root_recovery_visit_deadline_v1(root, token, cold_scan_visit, work,
																&observed, *deadline)
			  : cluster_control_root_recovery_visit(root, token, cold_scan_visit, work, &observed);
	return cold_scan_finish(work, visit, &observed, root->validated_tail_lsn_exclusive);
}

ClusterColdDetailV1
cluster_cold_scan_root_v1(ClusterColdPlanV1 *plan, uint32 participant,
						  const ClusterControlRootSnapshot *root,
						  const ClusterControlRootReadToken *token, bool space_active, bool foreign,
						  struct RfSideOnlinePlanV1 *side_plan, ClusterColdScanResultV1 *result)
{
	return cold_scan_root(plan, participant, root, token, space_active, foreign, side_plan, result,
						  NULL);
}
ClusterColdDetailV1
cluster_cold_scan_root_deadline_v1(ClusterColdPlanV1 *plan, uint32 participant,
								   const ClusterControlRootSnapshot *root,
								   const ClusterControlRootReadToken *token, bool space_active,
								   bool foreign, struct RfSideOnlinePlanV1 *side_plan,
								   ClusterColdScanResultV1 *result, uint64 deadline_ns)
{
	return cold_scan_root(plan, participant, root, token, space_active, foreign, side_plan, result,
						  &deadline_ns);
}

ClusterColdDetailV1
cluster_cold_scan_input_v1(ClusterColdPlanV1 *plan, uint32 participant, ClusterWalInputsV1 *inputs,
						   uint32 index, bool space_active, bool foreign,
						   RfSideOnlinePlanV1 *side_plan, ClusterColdScanResultV1 *result)
{
	const ClusterWalInputV1 *input;
	ColdScanWork *work;
	ClusterWalTailObservation observed;
	ClusterControlRootResult visit;
	ClusterWalRecoveryCheckpointV1 checkpoint = { 0 };

	if (result == NULL)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	memset(result, 0, sizeof(*result));
	input = inputs != NULL ? cluster_wal_inputs_at_v1(inputs, index) : NULL;
	if (plan == NULL || input == NULL || input->kind != CLUSTER_WAL_INPUT_CHECKPOINT)
		return CLUSTER_COLD_INVALID_ARGUMENT;
	checkpoint.source = input->source;
	memcpy(checkpoint.native_window, input->native_window, sizeof(checkpoint.native_window));
	checkpoint.checkpoint_start = input->checkpoint_start;
	memcpy(&checkpoint.checkpoint, &input->native_checkpoint, sizeof(checkpoint.checkpoint));
	if (!cold_scan_checkpoint_valid(&input->checkpoint, &checkpoint))
		return CLUSTER_COLD_SOURCE_GAP;
	work = cold_scan_work(plan, participant, &input->checkpoint.identity, space_active, foreign,
						  result);
	/* Bind the immutable scope copy in the original retained WAL visit. */
	work->checkpoint = checkpoint;
	work->checkpoint_required = true;
	work->side_plan = side_plan;
	work->source_thread = input->checkpoint.identity.origin_thread_id;
	work->timeline = input->checkpoint.checkpoint_tli;
	cold_scan_history_xid_begin(work, input);
	memset(&observed, 0, sizeof(observed));
	visit = cluster_wal_inputs_visit_retained_v1(inputs, index, cold_scan_visit, work, &observed);
	return cold_scan_finish(work, visit, &observed, input->checkpoint.validated_tail_lsn_exclusive);
}

/* ---- participant census (cluster_cold_recovery_census.h) ---- */

/*
 * A checkpoint input's role, or a refusal.  Its retained range is
 * [checkpoint lower, validated tail); the native redo start splits a
 * crashed generation into history and replay.
 */
static ClusterColdCensusDetailV1
census_checkpoint(const ClusterWalInputV1 *input, ClusterColdCensusEntryV1 *entry, bool *keep)
{
	const ClusterControlRootSnapshot *root = &input->checkpoint;
	bool crashed;

	*keep = false;
	if (input->current && root->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_COLD_CENSUS_LIVE_WRITER;
	crashed = input->current && root->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	if (!crashed && root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
		&& root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
		return CLUSTER_COLD_CENSUS_LIFECYCLE;
	if ((root->root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) == 0
		|| root->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| root->checkpoint_lower_lsn > root->validated_tail_lsn_exclusive
		|| (crashed
			&& (input->native_redo < root->checkpoint_lower_lsn
				|| input->native_redo > root->validated_tail_lsn_exclusive)))
		return CLUSTER_COLD_CENSUS_RANGE;
	/* Nothing retained: no ancestry to prove and nothing to replay. */
	if (!crashed && root->checkpoint_lower_lsn == root->validated_tail_lsn_exclusive)
		return CLUSTER_COLD_CENSUS_OK;
	memset(entry, 0, sizeof(*entry));
	entry->role = crashed ? CLUSTER_COLD_CENSUS_REPLAY : CLUSTER_COLD_CENSUS_HISTORY;
	entry->identity = root->identity;
	entry->source = input->source;
	entry->cut.thread_id = root->identity.origin_thread_id;
	entry->cut.timeline = root->checkpoint_tli;
	entry->cut.owner_incarnation = root->identity.origin_owner_incarnation;
	entry->cut.physical_lower = root->checkpoint_lower_lsn;
	entry->cut.tail_end = root->validated_tail_lsn_exclusive;
	/* Every retained record of a closed or recovered generation is durable. */
	entry->cut.native_redo = crashed ? input->native_redo : root->validated_tail_lsn_exclusive;
	*keep = true;
	return CLUSTER_COLD_CENSUS_OK;
}

ClusterColdCensusDetailV1
cluster_cold_census_select_v1(const ClusterWalInputV1 *const *inputs, uint32 count,
							  ClusterColdCensusEntryV1 *entries, uint32 capacity, uint32 *out_count,
							  uint32 *bad_index)
{
	uint32 kept = 0;
	uint32 i;

	if (out_count == NULL || bad_index == NULL)
		return CLUSTER_COLD_CENSUS_INVALID_ARGUMENT;
	*out_count = 0;
	*bad_index = 0;
	if ((inputs == NULL && count > 0) || (entries == NULL && capacity > 0))
		return CLUSTER_COLD_CENSUS_INVALID_ARGUMENT;
	for (i = 0; i < count; i++) {
		ClusterColdCensusEntryV1 entry;
		ClusterColdCensusDetailV1 detail = CLUSTER_COLD_CENSUS_OK;
		bool keep = false;

		*bad_index = i;
		if (inputs[i] == NULL)
			return CLUSTER_COLD_CENSUS_INVALID_ARGUMENT;
		if (inputs[i]->kind == CLUSTER_WAL_INPUT_INITIALIZER_TERMINAL) {
			/* An initialization that ended before its first checkpoint. */
			if (inputs[i]->terminal.tail.records != 0)
				return CLUSTER_COLD_CENSUS_TERMINAL;
			continue;
		}
		if (inputs[i]->kind != CLUSTER_WAL_INPUT_CHECKPOINT)
			return CLUSTER_COLD_CENSUS_LIFECYCLE;
		detail = census_checkpoint(inputs[i], &entry, &keep);
		if (detail != CLUSTER_COLD_CENSUS_OK)
			return detail;
		if (!keep)
			continue;
		if (kept >= capacity)
			return CLUSTER_COLD_CENSUS_CAPACITY;
		entry.input_index = i;
		entries[kept++] = entry;
	}
	*bad_index = 0;
	*out_count = kept;
	return CLUSTER_COLD_CENSUS_OK;
}

static bool
census_crashed_named(const ClusterColdCensusEntryV1 *entry,
					 const ClusterControlRootSnapshot *crashed, uint32 crashed_count)
{
	uint32 i;

	for (i = 0; i < crashed_count; i++)
		if (cluster_control_root_identity_equal(&crashed[i].identity, &entry->identity))
			return true;
	return false;
}

ClusterColdCensusDetailV1
cluster_cold_census_cover_v1(const ClusterColdCensusEntryV1 *entries, uint32 count,
							 const ClusterControlRootSnapshot *crashed, uint32 crashed_count,
							 uint16 *bad_thread)
{
	uint32 i;
	uint32 j;

	if (bad_thread == NULL || (entries == NULL && count > 0)
		|| (crashed == NULL && crashed_count > 0))
		return CLUSTER_COLD_CENSUS_INVALID_ARGUMENT;
	*bad_thread = 0;
	/* Each named root is a crashed generation of the census, exactly. */
	for (i = 0; i < crashed_count; i++) {
		bool found = false;

		for (j = 0; j < count && !found; j++)
			found = entries[j].role == CLUSTER_COLD_CENSUS_REPLAY
					&& cluster_control_root_identity_equal(&entries[j].identity,
														   &crashed[i].identity);
		if (!found || crashed[i].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED) {
			*bad_thread = crashed[i].identity.origin_thread_id;
			return CLUSTER_COLD_CENSUS_ORIGIN_MISSING;
		}
	}
	/* Each crashed generation is named: none is skipped. */
	for (j = 0; j < count; j++)
		if (entries[j].role == CLUSTER_COLD_CENSUS_REPLAY
			&& !census_crashed_named(&entries[j], crashed, crashed_count)) {
			*bad_thread = entries[j].cut.thread_id;
			return CLUSTER_COLD_CENSUS_UNCOVERED;
		}
	return CLUSTER_COLD_CENSUS_OK;
}

bool
cluster_cold_completion_proven_v1(const ClusterColdPlanV1 *plan,
								  const ClusterControlRootSnapshot *root,
								  const ClusterColdReplayResultV1 *result, uint32 participant)
{
	uint32 expected_space_steps = 0;
	uint32 expected_space_relations;
	uint64 expected_pages_skipped = 0;
	uint64 expected_pages_applied = 0;
	uint32 i;

	if (plan == NULL || root == NULL || result == NULL
		|| participant >= cluster_cold_plan_participant_count_v1(plan)
		|| result->detail != CLUSTER_COLD_REPLAY_OK
		|| result->steps_done != cluster_cold_plan_step_count_v1(plan)
		|| root->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (root->root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID) == 0
		|| root->tail_last_record_lsn == InvalidXLogRecPtr)
		return false;
	for (i = 0; i < cluster_cold_plan_step_count_v1(plan); i++) {
		ClusterColdStepV1 step;

		if (!cluster_cold_plan_step_v1(plan, i, &step))
			return false;
		switch (step.step_kind) {
			case CLUSTER_COLD_STEP_PAGE:
				if (step.all_skip)
					expected_pages_skipped++;
				else
					expected_pages_applied++;
				break;
			case CLUSTER_COLD_STEP_SPACE:
				expected_space_steps++;
				break;
			default:
				return false;
		}
	}
	expected_space_relations = cluster_cold_plan_space_relation_count_v1(plan);
	return result->space_steps == expected_space_steps
		   && result->space_relations_finished == expected_space_relations
		   && result->pages_skipped == expected_pages_skipped
		   && result->pages_applied == expected_pages_applied
		   && result->last_read[participant] == root->tail_last_record_lsn
		   && result->last_crc[participant] == root->tail_last_record_crc32c
		   && result->last_end[participant] == root->validated_tail_lsn_exclusive;
}

bool
cluster_cold_completion_ready_v1(const ClusterColdTypedV1 *typed,
								 const struct ClusterRecoveryFencePlan *fence,
								 const ClusterColdReplayResultV1 *result,
								 ClusterColdTouchedV1 *touched, uint16 *thread)
{
	uint16 origins;
	uint32 relations;
	uint32 i;

	*thread = 0;
	if (typed == NULL || fence == NULL || result == NULL || touched == NULL)
		return false;
	origins = cluster_recovery_merge_fence_plan_origin_count(fence);
	for (i = 0; i < origins; i++) {
		ClusterControlRootSnapshot root;
		ClusterControlRootReadToken token;
		uint32 p;

		if (!cluster_recovery_merge_fence_plan_origin(fence, (uint16)i, thread, &root, &token))
			return false;
		for (p = 0; p < typed->replay_count; p++)
			if (p != typed->own_participant && typed->participants[p].thread_id == *thread)
				break;
		if (p == typed->replay_count
			|| typed->participants[p].owner_incarnation != root.identity.origin_owner_incarnation
			|| !cluster_cold_completion_proven_v1(typed->plan, &root, result, p))
			return false;
	}
	*thread = 0;
	relations = cluster_cold_plan_space_relation_count_v1(typed->plan);
	for (i = 0; i < relations; i++) {
		RelFileLocator locator;
		uint32 count = 0;
		ForkNumber fork;

		if (!cluster_cold_plan_space_relation_v1(typed->plan, i, &locator, &count))
			return false;
		for (fork = 0; fork <= MAX_FORKNUM; fork++)
			cluster_cold_touched_add_v1(touched, &locator, fork);
	}
	return true;
}

static int
touched_compare(const RelFileLocator *a, const RelFileLocator *b)
{
	if (a->spcOid != b->spcOid)
		return a->spcOid < b->spcOid ? -1 : 1;
	if (a->dbOid != b->dbOid)
		return a->dbOid < b->dbOid ? -1 : 1;
	if (a->relNumber != b->relNumber)
		return a->relNumber < b->relNumber ? -1 : 1;
	return 0;
}

void
cluster_cold_touched_add_v1(ClusterColdTouchedV1 *touched, const RelFileLocator *locator,
							ForkNumber fork)
{
	uint32 low = 0;
	uint32 high;

	Assert(touched != NULL && locator != NULL && fork >= 0 && fork <= MAX_FORKNUM);
	high = touched->count;
	while (low < high) {
		uint32 middle = low + (high - low) / 2;
		int cmp = touched_compare(&touched->rels[middle].locator, locator);

		if (cmp == 0) {
			touched->rels[middle].forks |= UINT32_C(1) << fork;
			return;
		}
		if (cmp < 0)
			low = middle + 1;
		else
			high = middle;
	}
	if (touched->count == touched->capacity) {
		touched->capacity = touched->capacity == 0 ? 64 : touched->capacity * 2;
		touched->rels
			= touched->rels == NULL
				  ? palloc(sizeof(ClusterColdTouchedRelV1) * touched->capacity)
				  : repalloc(touched->rels, sizeof(ClusterColdTouchedRelV1) * touched->capacity);
	}
	memmove(&touched->rels[low + 1], &touched->rels[low],
			sizeof(ClusterColdTouchedRelV1) * (touched->count - low));
	touched->rels[low].locator = *locator;
	touched->rels[low].forks = UINT32_C(1) << fork;
	touched->count++;
}

/* Every block reference, and the files a creation or truncation changes. */
void
cluster_cold_touched_add_record_v1(ClusterColdTouchedV1 *touched, XLogReaderState *record)
{
	uint8 info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;
	int block_id;

	for (block_id = 0; block_id <= XLogRecMaxBlockId(record); block_id++) {
		RelFileLocator locator;
		ForkNumber fork;
		BlockNumber block;

		if (XLogRecGetBlockTagExtended(record, (uint8)block_id, &locator, &fork, &block, NULL))
			cluster_cold_touched_add_v1(touched, &locator, fork);
	}
	if (XLogRecGetRmid(record) != RM_SMGR_ID)
		return;
	if (info == XLOG_SMGR_CREATE) {
		const xl_smgr_create *create = (const xl_smgr_create *)XLogRecGetData(record);

		cluster_cold_touched_add_v1(touched, &create->rlocator, create->forkNum);
	} else if (info == XLOG_SMGR_TRUNCATE) {
		const xl_smgr_truncate *truncate = (const xl_smgr_truncate *)XLogRecGetData(record);

		cluster_cold_touched_add_v1(touched, &truncate->rlocator, MAIN_FORKNUM);
		cluster_cold_touched_add_v1(touched, &truncate->rlocator, FSM_FORKNUM);
		cluster_cold_touched_add_v1(touched, &truncate->rlocator, VISIBILITYMAP_FORKNUM);
	}
}

/* Keep relation write/fsync order, then the native checkpoint write/sync
 * order for the founder's redo caches. Foreign SIDE consumers retain their
 * own origin-scoped durable readback. This publishes no checkpoint or ROOT. */
bool
cluster_cold_durable_barrier_v1(const ClusterColdTouchedV1 *touched)
{
	SMgrRelation *smgrs;
	uint32 i;

	if (touched != NULL && touched->count != 0) {
		smgrs = palloc(sizeof(SMgrRelation) * touched->count);
		for (i = 0; i < touched->count; i++)
			smgrs[i] = smgropen(touched->rels[i].locator, InvalidBackendId);
		FlushRelationsAllBuffers(smgrs, (int)touched->count);
		for (i = 0; i < touched->count; i++) {
			ForkNumber fork;

			for (fork = 0; fork <= MAX_FORKNUM; fork++)
				if ((touched->rels[i].forks & (UINT32_C(1) << fork)) != 0
					&& smgrexists(smgrs[i], fork))
					smgrimmedsync(smgrs[i], fork);
		}
		pfree(smgrs);
	}
	/* A transaction-only source can leave dirty native caches with no
	 * touched relation at all. Writes can enqueue fsync requests, so none
	 * of these calls alone proves durability. Use the existing startup
	 * handshake after all writes; an unconfirmed sync is not completion. */
	CheckPointCLOG();
	CheckPointCommitTs();
	CheckPointSUBTRANS();
	CheckPointMultiXact();
	cluster_undo_buf_flush_all(true);
	return RequestStartupSync();
}

#endif /* USE_PGRAC_CLUSTER */

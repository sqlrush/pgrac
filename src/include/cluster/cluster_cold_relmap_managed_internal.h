/*-------------------------------------------------------------------------
 * cluster_cold_relmap_managed_internal.h
 *     Complete managed record comparisons for original cold participants.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/include/cluster/cluster_cold_relmap_managed_internal.h
 * NOTES
 *     This is a pgrac-original internal header; helpers use cold_relmap_.
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_COLD_RELMAP_MANAGED_INTERNAL_H
#define CLUSTER_COLD_RELMAP_MANAGED_INTERNAL_H
#include "access/xlogreader.h"
#include "catalog/pg_tablespace_d.h"
#include "replication/origin.h"
#include "utils/relmapper.h"
#include "common/cluster_relmap_file.h"
#include "cluster/cluster_cold_relmap.h"

/* Canonical bytes include every identity and both complete images; padding
 * in by-value inputs is not a persistence or equality contract. */
static inline bool
cold_relmap_managed_image_matches(const ClusterColdRelmapInputV1 *input,
	const ClusterRecoveryFileIdentityV2 *identity, const ClusterRelmapV2Image *image)
{
	unsigned char expected[CLUSTER_RELMAP_FILE_SIZE_V2], observed[CLUSTER_RELMAP_FILE_SIZE_V2];
	return identity != NULL && image != NULL
		&& cluster_relmap_file_encode_v2(&input->file_identity, &input->staged, expected, sizeof(expected))
		&& cluster_relmap_file_encode_v2(identity, image, observed, sizeof(observed))
		&& memcmp(expected, observed, sizeof(expected)) == 0;
}

static inline bool
cold_relmap_managed_wal_matches(const ClusterColdRelmapInputV1 *input, const XLogReaderState *reader)
{
	unsigned char expected[CLUSTER_RELMAP_FILE_SIZE_V2], observed[CLUSTER_RELMAP_FILE_SIZE_V2];
	return reader != NULL && reader->record != NULL
		&& XLogRecGetInfo(reader) == XLOG_RELMAP_UPDATE_V2
		&& cluster_relmap_file_encode_v2(&input->file_identity, &input->staged, expected, sizeof(expected))
		&& cluster_relmap_wal_rebuild_pending_v2(XLogRecGetData(reader), XLogRecGetDataLen(reader),
			&input->file_identity, reader->EndRecPtr, observed, sizeof(observed))
		&& memcmp(expected, observed, sizeof(expected)) == 0;
}

static inline bool
cold_relmap_record_matches(const ClusterColdRelmapInputV1 *input, XLogReaderState *reader)
{
	xl_relmap_update header;
	const ClusterColdRecordFrameV1 *frame = &input->frame;
	const DecodedXLogRecord *record;

	if (reader == NULL || reader->record == NULL)
		return false;
	record = reader->record;
	if (reader->ReadRecPtr != frame->read_rec_ptr || reader->EndRecPtr != frame->end_rec_ptr
		|| record->header.xl_crc != frame->record_crc || record->header.xl_rmid != frame->rmid
		|| record->header.xl_info != frame->info || record->header.xl_xid != frame->source_xid
		|| record->toplevel_xid != frame->source_top_xid || XLogRecHasAnyBlockRefs(reader)
		|| record->has_page_version_edge || XLogRecGetOrigin(reader) != InvalidRepOriginId
		|| XLogRecGetData(reader) == NULL
		|| (frame->info == XLOG_RELMAP_UPDATE_V2
			? XLogRecGetDataLen(reader) != CLUSTER_RELMAP_FILE_SIZE_V2
			: XLogRecGetDataLen(reader) != MinSizeOfRelmapUpdate + sizeof(RelMapFile)))
		return false;
	if (frame->info == XLOG_RELMAP_UPDATE_V2)
		return cold_relmap_managed_wal_matches(input, reader);
	memcpy(&header, XLogRecGetData(reader), MinSizeOfRelmapUpdate);
	return header.dbid == input->staged.identity.dbid
		&& header.tsid == (input->staged.identity.shared ? GLOBALTABLESPACE_OID : DEFAULTTABLESPACE_OID)
		&& header.nbytes == sizeof(RelMapFile)
		&& memcmp(XLogRecGetData(reader) + MinSizeOfRelmapUpdate, &input->staged.pending,
			sizeof(RelMapFile)) == 0;
}

#endif

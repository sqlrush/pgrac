/*-------------------------------------------------------------------------
 *
 * test_handoff_wal.h
 *	  Expose the WAL handoff test fixture.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_handoff_wal.h
 *
 * NOTES
 *	  Host WAL insertion fixture. The transport captures the assembled
 *	  record.
 *
 *-------------------------------------------------------------------------
 */
#ifndef TEST_HANDOFF_WAL_H
#define TEST_HANDOFF_WAL_H
#include "access/xlogreader.h"

extern void handoff_wal_reset(XLogRecPtr redo, bool fpw);
extern XLogRecPtr handoff_retry_redo;
extern XLogRecPtr handoff_fpw_lsn;
extern unsigned handoff_attempts;
extern bool handoff_enable_fpw_on_insert;
extern int handoff_left_origin[2];
extern XLogRecPtr handoff_left_lsn[2];
extern const DecodedXLogRecord *handoff_record;
#endif

/* Host WAL insertion fixture. The transport captures the assembled record. */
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

/*
 * clog.h
 *
 * PostgreSQL transaction-commit-log manager
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/clog.h
 */
#ifndef CLOG_H
#define CLOG_H

#include "access/transam.h"
#include "access/xlogreader.h"
#include "storage/sync.h"
#include "lib/stringinfo.h"

/*
 * Possible transaction statuses --- note that all-zeroes is the initial
 * state.
 *
 * A "subcommitted" transaction is a committed subtransaction whose parent
 * hasn't committed or aborted yet.
 */
typedef int XidStatus;

#define TRANSACTION_STATUS_IN_PROGRESS		0x00
#define TRANSACTION_STATUS_COMMITTED		0x01
#define TRANSACTION_STATUS_ABORTED			0x02
#define TRANSACTION_STATUS_SUB_COMMITTED	0x03

typedef struct xl_clog_truncate
{
	int			pageno;
	TransactionId oldestXact;
	Oid			oldestXactDb;
} xl_clog_truncate;

extern void TransactionIdSetTreeStatus(TransactionId xid, int nsubxids,
									   TransactionId *subxids, XidStatus status, XLogRecPtr lsn);
extern XidStatus TransactionIdGetStatus(TransactionId xid, XLogRecPtr *lsn);
#ifdef USE_PGRAC_CLUSTER
typedef enum ClusterClogProbeResult
{
	CLUSTER_CLOG_PROBE_UNAVAILABLE = 0,
	CLUSTER_CLOG_PROBE_COLD,
	CLUSTER_CLOG_PROBE_BUSY,
	CLUSTER_CLOG_PROBE_HIT
} ClusterClogProbeResult;

/* For a proven epoch-zero xid while holding XactTruncationLock. */
static inline bool
ClusterClogEpochZeroFloorCovers(TransactionId xid, TransactionId floor)
{
	return TransactionIdIsNormal(floor) && xid >= floor && !NormalTransactionIdPrecedes(xid, floor);
}

/* Live origin only. The caller holds the native prehistory reader lock across
 * this observation and its final TT inventory check, without holding a TT or
 * SLRU lock. Only HIT fills the literal status. A cold page requires a fresh
 * observation after prefetch. No result supplies a commit SCN or LSN. */
extern ClusterClogProbeResult ClusterClogProbeOwnResidentHeld(TransactionId xid,
															 XidStatus *status);
#endif
/* PGRAC: startup-only native-prehistory repair write (GCS-race round-2 RC-E) */
extern void ClusterClogAdoptNativeStatus(TransactionId xid, XidStatus status);

extern Size CLOGShmemBuffers(void);
extern Size CLOGShmemSize(void);
extern void CLOGShmemInit(void);
extern void BootStrapCLOG(void);
extern void StartupCLOG(void);
extern void TrimCLOG(void);
extern void CheckPointCLOG(void);
extern void ExtendCLOG(TransactionId newestXact);
/* Original allocator only: XidGenLock EX held, actual finite normal FullXid.
 * Records volatile page birth; raw-only legacy extension remains unqualified. */
extern void ExtendCLOGFull(FullTransactionId newestXact);
/* Original issuer preflight only. Selection is separate from page birth and
 * file I/O permission. Finish returns only this allocation's local borrows. */
typedef struct ClusterClogAllocationV2 ClusterClogAllocationV2;
extern bool CLOGAllocationRequired(void);
extern bool CLOGAllocationRangeReady(FullTransactionId first, FullTransactionId last,
									ClusterClogAllocationV2 **);
extern void CLOGPrepareForAllocation(FullTransactionId first, FullTransactionId last,
									ClusterClogAllocationV2 **);
extern void CLOGFinishAllocation(ClusterClogAllocationV2 **);
extern void TruncateCLOG(TransactionId oldestXact, Oid oldestxid_datoid);

extern int	clogsyncfiletag(const FileTag *ftag, char *path);

/* XLOG stuff */
#define CLOG_ZEROPAGE		0x00
#define CLOG_TRUNCATE		0x10

extern void clog_redo(XLogReaderState *record);
extern void clog_desc(StringInfo buf, XLogReaderState *record);
extern const char *clog_identify(uint8 info);

#endif							/* CLOG_H */

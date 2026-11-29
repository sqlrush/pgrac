/*-------------------------------------------------------------------------
 *
 * xact.h
 *	  postgres transaction system definitions
 *
 *
 * Portions Copyright (c) 1996-2023, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/access/xact.h
 *
 *-------------------------------------------------------------------------
 */
/*-------------------------------------------------------------------------
 * PGRAC MODIFICATIONS (spec-1.18)
 *
 * Modified by: SqlRush <sqlrush@gmail.com>
 *
 * What changed:
 *	1. Pull in "cluster/cluster_scn.h" so the SCN typedef is reachable
 *	   from xact.h consumers (backend + frontend pg_waldump).  The
 *	   header guards backend-only declarations behind #ifndef FRONTEND,
 *	   so this include is safe from both build worlds.
 *	2. Reserve bit 9 of xinfo as XACT_XINFO_HAS_SCN; signals an 8-byte
 *	   xl_xact_scn section follows the xinfo when the cluster SCN
 *	   subsystem captured a commit/abort SCN at WAL emit time.
 *	3. Add xl_xact_scn struct (8 bytes; one SCN field) describing the
 *	   optional WAL section.  Follows the existing xl_xact_origin
 *	   "stored unaligned!" convention; readers MUST memcpy.
 *	4. Add `SCN scn` field to xl_xact_parsed_commit + xl_xact_parsed_abort
 *	   so xact_redo_commit / xact_redo_abort can hand the value to the
 *	   recovery-side observe wrapper without re-parsing the byte stream.
 *	5. Extend XactLogCommitRecord / XactLogAbortRecord prototypes with
 *	   a trailing `SCN commit_scn` / `SCN abort_scn` parameter.  Callers
 *	   pass InvalidScn when no SCN was captured (cluster.enabled=off,
 *	   read-only commit, subxact commit) and the parameter is suppressed
 *	   from WAL when InvalidScn (no XACT_XINFO_HAS_SCN bit set, zero
 *	   bytes added to the record).
 *
 * Why:
 *	spec-1.18-wal-record-xl-scn.md §2 requires commit/abort WAL records
 *	to carry the cluster SCN so crash recovery + standby walreceivers
 *	can rebuild cluster_scn_state from WAL.  HC1 (commit AND abort 双路径
 *	对称) drives the symmetric prototype change.  HC3 documents that the
 *	overhead is +8B per commit/abort (when present) plus +4B for the
 *	xinfo header on the first record that uses xinfo.
 *
 *	Spec: spec-1.18-wal-record-xl-scn.md
 *	Design: docs/scn-protocol-design.md §3.2 + §3.4
 *	AD-008 (SCN protocol; Lamport-style distributed counters)
 *-------------------------------------------------------------------------
 */
#ifndef XACT_H
#define XACT_H

#include "access/transam.h"
#include "access/xlogreader.h"
#include "cluster/cluster_scn.h"	/* PGRAC: SCN typedef for xl_xact_scn */
#include "datatype/timestamp.h"
#include "lib/stringinfo.h"
#include "nodes/pg_list.h"
#include "storage/relfilelocator.h"
#include "storage/sinval.h"

/*
 * Maximum size of Global Transaction ID (including '\0').
 *
 * Note that the max value of GIDSIZE must fit in the uint16 gidlen,
 * specified in TwoPhaseFileHeader.
 */
#define GIDSIZE 200

/*
 * Xact isolation levels
 */
#define XACT_READ_UNCOMMITTED	0
#define XACT_READ_COMMITTED		1
#define XACT_REPEATABLE_READ	2
#define XACT_SERIALIZABLE		3

extern PGDLLIMPORT int DefaultXactIsoLevel;
extern PGDLLIMPORT int XactIsoLevel;

/*
 * We implement three isolation levels internally.
 * The two stronger ones use one snapshot per database transaction;
 * the others use one snapshot per statement.
 * Serializable uses predicate locks in addition to snapshots.
 * These macros should be used to check which isolation level is selected.
 */
#define IsolationUsesXactSnapshot() (XactIsoLevel >= XACT_REPEATABLE_READ)
#define IsolationIsSerializable() (XactIsoLevel == XACT_SERIALIZABLE)

/* Xact read-only state */
extern PGDLLIMPORT bool DefaultXactReadOnly;
extern PGDLLIMPORT bool XactReadOnly;

/* flag for logging statements in this transaction */
extern PGDLLIMPORT bool xact_is_sampled;

/*
 * Xact is deferrable -- only meaningful (currently) for read only
 * SERIALIZABLE transactions
 */
extern PGDLLIMPORT bool DefaultXactDeferrable;
extern PGDLLIMPORT bool XactDeferrable;

typedef enum
{
	SYNCHRONOUS_COMMIT_OFF,		/* asynchronous commit */
	SYNCHRONOUS_COMMIT_LOCAL_FLUSH, /* wait for local flush only */
	SYNCHRONOUS_COMMIT_REMOTE_WRITE,	/* wait for local flush and remote
										 * write */
	SYNCHRONOUS_COMMIT_REMOTE_FLUSH,	/* wait for local and remote flush */
	SYNCHRONOUS_COMMIT_REMOTE_APPLY /* wait for local and remote flush and
									 * remote apply */
}			SyncCommitLevel;

/* Define the default setting for synchronous_commit */
#define SYNCHRONOUS_COMMIT_ON	SYNCHRONOUS_COMMIT_REMOTE_FLUSH

/* Synchronous commit level */
extern PGDLLIMPORT int synchronous_commit;

/* used during logical streaming of a transaction */
extern PGDLLIMPORT TransactionId CheckXidAlive;
extern PGDLLIMPORT bool bsysscan;

/*
 * Miscellaneous flag bits to record events which occur on the top level
 * transaction. These flags are only persisted in MyXactFlags and are intended
 * so we remember to do certain things later in the transaction. This is
 * globally accessible, so can be set from anywhere in the code which requires
 * recording flags.
 */
extern PGDLLIMPORT int MyXactFlags;

/*
 * XACT_FLAGS_ACCESSEDTEMPNAMESPACE - set when a temporary object is accessed.
 * We don't allow PREPARE TRANSACTION in that case.
 */
#define XACT_FLAGS_ACCESSEDTEMPNAMESPACE		(1U << 0)

/*
 * XACT_FLAGS_ACQUIREDACCESSEXCLUSIVELOCK - records whether the top level xact
 * logged any Access Exclusive Locks.
 */
#define XACT_FLAGS_ACQUIREDACCESSEXCLUSIVELOCK	(1U << 1)

/*
 * XACT_FLAGS_NEEDIMMEDIATECOMMIT - records whether the top level statement
 * is one that requires immediate commit, such as CREATE DATABASE.
 */
#define XACT_FLAGS_NEEDIMMEDIATECOMMIT			(1U << 2)

/*
 * XACT_FLAGS_PIPELINING - set when we complete an extended-query-protocol
 * Execute message.  This is useful for detecting that an implicit transaction
 * block has been created via pipelining.
 */
#define XACT_FLAGS_PIPELINING					(1U << 3)

/*
 *	start- and end-of-transaction callbacks for dynamically loaded modules
 */
typedef enum
{
	XACT_EVENT_COMMIT,
	XACT_EVENT_PARALLEL_COMMIT,
	XACT_EVENT_ABORT,
	XACT_EVENT_PARALLEL_ABORT,
	XACT_EVENT_PREPARE,
	XACT_EVENT_PRE_COMMIT,
	XACT_EVENT_PARALLEL_PRE_COMMIT,
	XACT_EVENT_PRE_PREPARE
} XactEvent;

typedef void (*XactCallback) (XactEvent event, void *arg);

typedef enum
{
	SUBXACT_EVENT_START_SUB,
	SUBXACT_EVENT_COMMIT_SUB,
	SUBXACT_EVENT_ABORT_SUB,
	SUBXACT_EVENT_PRE_COMMIT_SUB
} SubXactEvent;

typedef void (*SubXactCallback) (SubXactEvent event, SubTransactionId mySubid,
								 SubTransactionId parentSubid, void *arg);

/* Data structure for Save/RestoreTransactionCharacteristics */
typedef struct SavedTransactionCharacteristics
{
	int			save_XactIsoLevel;
	bool		save_XactReadOnly;
	bool		save_XactDeferrable;
} SavedTransactionCharacteristics;


/* ----------------
 *		transaction-related XLOG entries
 * ----------------
 */

/*
 * XLOG allows to store some information in high 4 bits of log record xl_info
 * field. We use 3 for the opcode, and one about an optional flag variable.
 */
#define XLOG_XACT_COMMIT			0x00
#define XLOG_XACT_PREPARE			0x10
#define XLOG_XACT_ABORT				0x20
#define XLOG_XACT_COMMIT_PREPARED	0x30
#define XLOG_XACT_ABORT_PREPARED	0x40
#define XLOG_XACT_ASSIGNMENT		0x50
#define XLOG_XACT_INVALIDATIONS		0x60
/* free opcode 0x70 */

/* mask for filtering opcodes out of xl_info */
#define XLOG_XACT_OPMASK			0x70

/* does this record have a 'xinfo' field or not */
#define XLOG_XACT_HAS_INFO			0x80

/*
 * The following flags, stored in xinfo, determine which information is
 * contained in commit/abort records.
 */
#define XACT_XINFO_HAS_DBINFO			(1U << 0)
#define XACT_XINFO_HAS_SUBXACTS			(1U << 1)
#define XACT_XINFO_HAS_RELFILELOCATORS	(1U << 2)
#define XACT_XINFO_HAS_INVALS			(1U << 3)
#define XACT_XINFO_HAS_TWOPHASE			(1U << 4)
#define XACT_XINFO_HAS_ORIGIN			(1U << 5)
#define XACT_XINFO_HAS_AE_LOCKS			(1U << 6)
#define XACT_XINFO_HAS_GID				(1U << 7)
#define XACT_XINFO_HAS_DROPPED_STATS	(1U << 8)
/* PGRAC (spec-1.18): bit 9 -- cluster SCN section (xl_xact_scn, 8 bytes). */
#define XACT_XINFO_HAS_SCN				(1U << 9)
/* PGRAC (spec-3.18 D4.1): bit 10 -- durable TT-slot commit section
 * (xl_xact_tt_commit), folded in from the standalone 0x30 WAL record. */
#define XACT_XINFO_HAS_TT_COMMIT		(1U << 10)
/* Atomic native COMMIT deletion payload: uint32 count, then fixed typed pairs. */
#define XACT_XINFO_HAS_SPACE_DROP		(1U << 11)
#define XACT_SPACE_DROP_RECORD_BYTES	656

/*
 * Also stored in xinfo, these indicating a variety of additional actions that
 * need to occur when emulating transaction effects during recovery.
 *
 * They are named XactCompletion... to differentiate them from
 * EOXact... routines which run at the end of the original transaction
 * completion.
 */
#define XACT_COMPLETION_APPLY_FEEDBACK			(1U << 29)
#define XACT_COMPLETION_UPDATE_RELCACHE_FILE	(1U << 30)
#define XACT_COMPLETION_FORCE_SYNC_COMMIT		(1U << 31)

/* Access macros for above flags */
#define XactCompletionApplyFeedback(xinfo) \
	((xinfo & XACT_COMPLETION_APPLY_FEEDBACK) != 0)
#define XactCompletionRelcacheInitFileInval(xinfo) \
	((xinfo & XACT_COMPLETION_UPDATE_RELCACHE_FILE) != 0)
#define XactCompletionForceSyncCommit(xinfo) \
	((xinfo & XACT_COMPLETION_FORCE_SYNC_COMMIT) != 0)

typedef struct xl_xact_assignment
{
	TransactionId xtop;			/* assigned XID's top-level XID */
	int			nsubxacts;		/* number of subtransaction XIDs */
	TransactionId xsub[FLEXIBLE_ARRAY_MEMBER];	/* assigned subxids */
} xl_xact_assignment;

#define MinSizeOfXactAssignment offsetof(xl_xact_assignment, xsub)

/*
 * Commit and abort records can contain a lot of information. But a large
 * portion of the records won't need all possible pieces of information. So we
 * only include what's needed.
 *
 * A minimal commit/abort record only consists of a xl_xact_commit/abort
 * struct. The presence of additional information is indicated by bits set in
 * 'xl_xact_xinfo->xinfo'. The presence of the xinfo field itself is signaled
 * by a set XLOG_XACT_HAS_INFO bit in the xl_info field.
 *
 * NB: All the individual data chunks should be sized to multiples of
 * sizeof(int) and only require int32 alignment. If they require bigger
 * alignment, they need to be copied upon reading.
 */

/* sub-records for commit/abort */

typedef struct xl_xact_xinfo
{
	/*
	 * Even though we right now only require two bytes of space in xinfo we
	 * use four so following records don't have to care about alignment.
	 * Commit records can be large, so copying large portions isn't
	 * attractive.
	 */
	uint32		xinfo;
} xl_xact_xinfo;

typedef struct xl_xact_dbinfo
{
	Oid			dbId;			/* MyDatabaseId */
	Oid			tsId;			/* MyDatabaseTableSpace */
} xl_xact_dbinfo;

typedef struct xl_xact_subxacts
{
	int			nsubxacts;		/* number of subtransaction XIDs */
	TransactionId subxacts[FLEXIBLE_ARRAY_MEMBER];
} xl_xact_subxacts;
#define MinSizeOfXactSubxacts offsetof(xl_xact_subxacts, subxacts)

typedef struct xl_xact_relfilelocators
{
	int			nrels;			/* number of relations */
	RelFileLocator xlocators[FLEXIBLE_ARRAY_MEMBER];
} xl_xact_relfilelocators;
#define MinSizeOfXactRelfileLocators offsetof(xl_xact_relfilelocators, xlocators)

/*
 * A transactionally dropped statistics entry.
 *
 * Declared here rather than pgstat.h because pgstat.h can't be included from
 * frontend code, but the WAL format needs to be readable by frontend
 * programs.
 */
typedef struct xl_xact_stats_item
{
	int			kind;
	Oid			dboid;
	Oid			objoid;
} xl_xact_stats_item;

typedef struct xl_xact_stats_items
{
	int			nitems;
	xl_xact_stats_item items[FLEXIBLE_ARRAY_MEMBER];
} xl_xact_stats_items;
#define MinSizeOfXactStatsItems offsetof(xl_xact_stats_items, items)

typedef struct xl_xact_invals
{
	int			nmsgs;			/* number of shared inval msgs */
	SharedInvalidationMessage msgs[FLEXIBLE_ARRAY_MEMBER];
} xl_xact_invals;
#define MinSizeOfXactInvals offsetof(xl_xact_invals, msgs)
StaticAssertDecl(MinSizeOfXactInvals == 4,
				 "transaction invalidation WAL array offset must remain unchanged");

typedef struct xl_xact_twophase
{
	TransactionId xid;
} xl_xact_twophase;

typedef struct xl_xact_origin
{
	XLogRecPtr	origin_lsn;
	TimestampTz origin_timestamp;
} xl_xact_origin;

/*
 * PGRAC (spec-1.18): cluster SCN sub-record.  Present iff XACT_XINFO_HAS_SCN
 * bit is set in xinfo.  Stored unaligned! -- placed after xl_xact_origin
 * which itself documents the unaligned property; readers MUST use memcpy
 * (see xactdesc.c ParseCommitRecord / ParseAbortRecord).
 */
typedef struct xl_xact_scn
{
	SCN			scn;			/* commit/abort SCN captured at WAL emit */
} xl_xact_scn;

/*
 * PGRAC (spec-3.18 D4.1): durable-TT-slot commit sub-record, folded into the
 * normal commit record instead of a standalone XLOG_UNDO_TT_SLOT_COMMIT (0x30)
 * -- saves one WAL record + XLogInsert per commit.  Present iff
 * XACT_XINFO_HAS_TT_COMMIT.  Stored unaligned (like xl_xact_scn) -- readers
 * MUST memcpy.  Mirrors xl_undo_tt_slot_commit so xact_redo_commit can reuse
 * the existing redo decision (cluster_tt_durable_redo_decide).  The 2PC path
 * (PREPARE / COMMIT PREPARED) keeps the standalone 0x30 -- a prepared xact's
 * TT durability is not in a normal commit record.
 */
#define CLUSTER_XACT_TT_COMMIT_VERSION ((uint8)1)

typedef struct xl_xact_tt_commit
{
	uint32		segment_id;
	uint32		segment_generation;
	TransactionId xid;			/* exact canonical ACTIVE owner */
	uint16		slot_offset;
	uint16		wrap;
	uint8		instance;		/* owner instance (1..128) for path resolution */
	uint8		format_version;
	uint16		flags;
	uint32		reserved;
	SCN			commit_scn;
} xl_xact_tt_commit;

StaticAssertDecl(sizeof(xl_xact_tt_commit) == 32,
				 "xl_xact_tt_commit v1 must be exactly 32 bytes");
StaticAssertDecl(offsetof(xl_xact_tt_commit, segment_generation) == 4,
				 "xl_xact_tt_commit segment generation must be at offset 4");
StaticAssertDecl(offsetof(xl_xact_tt_commit, commit_scn) == 24,
				 "xl_xact_tt_commit.commit_scn must be at offset 24");

/* Explicit folded V2, distinct from the standalone COMMIT40 layout. */
#define CLUSTER_XACT_TT_COMMIT_V2_VERSION ((uint8)2)
typedef struct xl_xact_tt_commit_v2
{
	xl_xact_tt_commit delta;
	uint64 original_full_xid;
} xl_xact_tt_commit_v2;

StaticAssertDecl(sizeof(xl_xact_tt_commit_v2) == 40
				 && offsetof(xl_xact_tt_commit_v2, delta) == 0
				 && offsetof(xl_xact_tt_commit, format_version) == 17
				 && offsetof(xl_xact_tt_commit_v2, original_full_xid) == 32,
				 "folded TT V2 keeps SCN at 24 and FullXid at 32");

/* Read one bounded, possibly unaligned section. A following SPACE tail is
 * outside this section. Return consumed bytes; failure leaves out unchanged.
 * V1 remains a raw-only observation; it cannot manufacture a FullXid. */
static inline Size
cluster_xact_tt_commit_read(const void *payload, Size available, xl_xact_tt_commit_v2 *out)
{
	xl_xact_tt_commit_v2 rec = { 0 };
	Size bytes = sizeof(rec.delta);

	if (payload == NULL || out == NULL || available < bytes)
		return 0;
	memcpy(&rec.delta, payload, bytes);
	if (rec.delta.format_version == CLUSTER_XACT_TT_COMMIT_V2_VERSION) {
		bytes = sizeof(rec);
		if (available < bytes)
			return 0;
		memcpy(&rec, payload, bytes);
		if (rec.delta.flags != 0 || rec.delta.reserved != 0
			|| !TransactionIdIsNormal(rec.delta.xid)
			|| rec.original_full_xid == UINT64_MAX
			|| (TransactionId)rec.original_full_xid != rec.delta.xid
			|| !SCN_VALID(rec.delta.commit_scn) || rec.delta.commit_scn == UINT64_MAX)
			return 0;
	} else if (rec.delta.format_version != CLUSTER_XACT_TT_COMMIT_VERSION)
		return 0;
	*out = rec;
	return bytes;
}

typedef struct xl_xact_commit
{
	TimestampTz xact_time;		/* time of commit */

	/* xl_xact_xinfo follows if XLOG_XACT_HAS_INFO */
	/* xl_xact_dbinfo follows if XINFO_HAS_DBINFO */
	/* xl_xact_subxacts follows if XINFO_HAS_SUBXACT */
	/* xl_xact_relfilelocators follows if XINFO_HAS_RELFILELOCATORS */
	/* xl_xact_stats_items follows if XINFO_HAS_DROPPED_STATS */
	/* xl_xact_invals follows if XINFO_HAS_INVALS */
	/* xl_xact_twophase follows if XINFO_HAS_TWOPHASE */
	/* twophase_gid follows if XINFO_HAS_GID. As a null-terminated string. */
	/* xl_xact_origin follows if XINFO_HAS_ORIGIN, stored unaligned! */
	/* PGRAC: xl_xact_scn follows if XINFO_HAS_SCN, stored unaligned! */
} xl_xact_commit;
#define MinSizeOfXactCommit (offsetof(xl_xact_commit, xact_time) + sizeof(TimestampTz))

typedef struct xl_xact_abort
{
	TimestampTz xact_time;		/* time of abort */

	/* xl_xact_xinfo follows if XLOG_XACT_HAS_INFO */
	/* xl_xact_dbinfo follows if XINFO_HAS_DBINFO */
	/* xl_xact_subxacts follows if XINFO_HAS_SUBXACT */
	/* xl_xact_relfilelocators follows if XINFO_HAS_RELFILELOCATORS */
	/* xl_xact_stats_items follows if XINFO_HAS_DROPPED_STATS */
	/* No invalidation messages needed. */
	/* xl_xact_twophase follows if XINFO_HAS_TWOPHASE */
	/* twophase_gid follows if XINFO_HAS_GID. As a null-terminated string. */
	/* xl_xact_origin follows if XINFO_HAS_ORIGIN, stored unaligned! */
	/* PGRAC: xl_xact_scn follows if XINFO_HAS_SCN, stored unaligned! */
} xl_xact_abort;
#define MinSizeOfXactAbort sizeof(xl_xact_abort)

typedef struct xl_xact_prepare
{
	uint32		magic;			/* format identifier */
	uint32		total_len;		/* actual file length */
	TransactionId xid;			/* original transaction XID */
	Oid			database;		/* OID of database it was in */
	TimestampTz prepared_at;	/* time of preparation */
	Oid			owner;			/* user running the transaction */
	int32		nsubxacts;		/* number of following subxact XIDs */
	int32		ncommitrels;	/* number of delete-on-commit rels */
	int32		nabortrels;		/* number of delete-on-abort rels */
	int32		ncommitstats;	/* number of stats to drop on commit */
	int32		nabortstats;	/* number of stats to drop on abort */
	int32		ninvalmsgs;		/* number of cache invalidation messages */
	bool		initfileinval;	/* does relcache init file need invalidation? */
	uint16		gidlen;			/* length of the GID - GID follows the header */
	XLogRecPtr	origin_lsn;		/* lsn of this record at origin node */
	TimestampTz origin_timestamp;	/* time of prepare at origin node */
} xl_xact_prepare;

/*
 * Commit/Abort records in the above form are a bit verbose to parse, so
 * there's a deconstructed versions generated by ParseCommit/AbortRecord() for
 * easier consumption.
 */
typedef struct xl_xact_parsed_commit
{
	TimestampTz xact_time;
	uint32		xinfo;

	Oid			dbId;			/* MyDatabaseId */
	Oid			tsId;			/* MyDatabaseTableSpace */

	int			nsubxacts;
	TransactionId *subxacts;

	int			nrels;
	RelFileLocator *xlocators;

	int			nstats;
	xl_xact_stats_item *stats;

	int			nmsgs;
	SharedInvalidationMessage *msgs;

	TransactionId twophase_xid; /* only for 2PC */
	char		twophase_gid[GIDSIZE];	/* only for 2PC */
	int			nabortrels;		/* only for 2PC */
	RelFileLocator *abortlocators;	/* only for 2PC */
	int			nabortstats;	/* only for 2PC */
	xl_xact_stats_item *abortstats; /* only for 2PC */

	XLogRecPtr	origin_lsn;
	TimestampTz origin_timestamp;

	SCN			scn;			/* PGRAC (spec-1.18): InvalidScn if !HAS_SCN */
	bool		has_tt_commit;	/* PGRAC (spec-3.18 D4.1): XACT_XINFO_HAS_TT_COMMIT set */
	xl_xact_tt_commit tt_commit;	/* PGRAC (spec-3.18 D4.1): valid iff has_tt_commit */
	uint64		tt_original_full_xid; /* explicit folded V2; zero for V1 */
	uint32		nspace_drops;
	const char *space_drops;		/* unaligned fixed typed pairs in this record */
} xl_xact_parsed_commit;

typedef xl_xact_parsed_commit xl_xact_parsed_prepare;

typedef struct xl_xact_parsed_abort
{
	TimestampTz xact_time;
	uint32		xinfo;

	Oid			dbId;			/* MyDatabaseId */
	Oid			tsId;			/* MyDatabaseTableSpace */

	int			nsubxacts;
	TransactionId *subxacts;

	int			nrels;
	RelFileLocator *xlocators;

	int			nstats;
	xl_xact_stats_item *stats;

	TransactionId twophase_xid; /* only for 2PC */
	char		twophase_gid[GIDSIZE];	/* only for 2PC */

	XLogRecPtr	origin_lsn;
	TimestampTz origin_timestamp;

	SCN			scn;			/* PGRAC (spec-1.18): InvalidScn if !HAS_SCN */
} xl_xact_parsed_abort;


/* ----------------
 *		extern definitions
 * ----------------
 */
extern bool IsTransactionState(void);
extern bool IsAbortedTransactionBlockState(void);
extern TransactionId GetTopTransactionId(void);
extern TransactionId GetTopTransactionIdIfAny(void);
extern TransactionId GetCurrentTransactionId(void);
extern TransactionId GetCurrentTransactionIdIfAny(void);
extern TransactionId GetStableLatestTransactionId(void);
extern SubTransactionId GetCurrentSubTransactionId(void);
extern FullTransactionId GetTopFullTransactionId(void);
#ifdef USE_PGRAC_CLUSTER
/* Dormant opt-in before the first top XID assignment. Identity only routes to
 * the original qualified retention directory; it grants no authority. The
 * original native allocator initializes FULL CLOG before publication, and all
 * descendants use the same route. An entered assignment ERROR blocks further
 * retained assignment until the next original top-level transaction boundary.
 * No live caller, recovery completion or retention release is enabled here.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
extern FullTransactionId GetTopFullTransactionIdRelmap(uint64 system_identifier,
	uint64 database_incarnation, uint16 origin);
#endif
extern FullTransactionId GetTopFullTransactionIdIfAny(void);
extern FullTransactionId GetCurrentFullTransactionId(void);
extern FullTransactionId GetCurrentFullTransactionIdIfAny(void);
#ifdef USE_PGRAC_CLUSTER
/* PGRAC: no assignment or historical fallback; active native children only. */
extern FullTransactionId GetFullTransactionIdForSubTransactionIfAny(SubTransactionId subid);
#endif
extern void MarkCurrentTransactionIdLoggedIfAny(void);
extern bool SubTransactionIsActive(SubTransactionId subxid);
extern CommandId GetCurrentCommandId(bool used);
extern void SetParallelStartTimestamps(TimestampTz xact_ts, TimestampTz stmt_ts);
extern TimestampTz GetCurrentTransactionStartTimestamp(void);
extern TimestampTz GetCurrentStatementStartTimestamp(void);
extern TimestampTz GetCurrentTransactionStopTimestamp(void);
extern void SetCurrentStatementStartTimestamp(void);
extern int	GetCurrentTransactionNestLevel(void);
extern bool TransactionIdIsCurrentTransactionId(TransactionId xid);
extern void CommandCounterIncrement(void);
extern void ForceSyncCommit(void);
extern void StartTransactionCommand(void);
extern void SaveTransactionCharacteristics(SavedTransactionCharacteristics *s);
extern void RestoreTransactionCharacteristics(const SavedTransactionCharacteristics *s);
extern void CommitTransactionCommand(void);
extern void AbortCurrentTransaction(void);
#if defined(USE_PGRAC_CLUSTER) && !defined(FRONTEND)
extern void ClusterAbortTransactionRegisterExitGuard(void);
#endif
extern void BeginTransactionBlock(void);
extern bool EndTransactionBlock(bool chain);
extern bool PrepareTransactionBlock(const char *gid);
extern void UserAbortTransactionBlock(bool chain);
extern void BeginImplicitTransactionBlock(void);
extern void EndImplicitTransactionBlock(void);
extern void ReleaseSavepoint(const char *name);
extern void DefineSavepoint(const char *name);
extern void RollbackToSavepoint(const char *name);
extern void BeginInternalSubTransaction(const char *name);
extern void ReleaseCurrentSubTransaction(void);
extern void RollbackAndReleaseCurrentSubTransaction(void);
extern bool IsSubTransaction(void);
extern Size EstimateTransactionStateSpace(void);
extern void SerializeTransactionState(Size maxsize, char *start_address);
extern void StartParallelWorkerTransaction(char *tstatespace);
extern void EndParallelWorkerTransaction(void);
extern bool IsTransactionBlock(void);
extern bool IsTransactionOrTransactionBlock(void);
extern char TransactionBlockStatusCode(void);
extern void AbortOutOfAnyTransaction(void);
extern void PreventInTransactionBlock(bool isTopLevel, const char *stmtType);
extern void RequireTransactionBlock(bool isTopLevel, const char *stmtType);
extern void WarnNoTransactionBlock(bool isTopLevel, const char *stmtType);
extern bool IsInTransactionBlock(bool isTopLevel);
extern void RegisterXactCallback(XactCallback callback, void *arg);
extern void UnregisterXactCallback(XactCallback callback, void *arg);
extern void RegisterSubXactCallback(SubXactCallback callback, void *arg);
extern void UnregisterSubXactCallback(SubXactCallback callback, void *arg);

extern bool IsSubxactTopXidLogPending(void);
extern void MarkSubxactTopXidLogged(void);

extern int	xactGetCommittedChildren(TransactionId **ptr);

extern XLogRecPtr XactLogCommitRecord(TimestampTz commit_time,
									  int nsubxacts, TransactionId *subxacts,
									  int nrels, RelFileLocator *rels,
									  int ndroppedstats,
									  xl_xact_stats_item *droppedstats,
									  int nmsgs, SharedInvalidationMessage *msgs,
									  bool relcacheInval,
									  int xactflags,
									  TransactionId twophase_xid,
									  const char *twophase_gid,
									  SCN commit_scn,	/* PGRAC: spec-1.18 */
									  const xl_xact_tt_commit_v2 *tt_commit,
									  const char *space_drop_data, uint32 space_drop_len);

extern XLogRecPtr XactLogAbortRecord(TimestampTz abort_time,
									 int nsubxacts, TransactionId *subxacts,
									 int nrels, RelFileLocator *rels,
									 int ndroppedstats,
									 xl_xact_stats_item *droppedstats,
									 int xactflags, TransactionId twophase_xid,
									 const char *twophase_gid,
									 SCN abort_scn);	/* PGRAC: spec-1.18 */
extern void xact_redo(XLogReaderState *record);

/* xactdesc.c */
extern void xact_desc(StringInfo buf, XLogReaderState *record);
extern const char *xact_identify(uint8 info);

/* also in xactdesc.c, so they can be shared between front/backend code */
/* Refusal leaves parsed unchanged; callers must reject malformed input. */
extern bool ParseCommitRecord(uint8 info, xl_xact_commit *xlrec, Size len,
							  xl_xact_parsed_commit *parsed);
extern void ParseAbortRecord(uint8 info, xl_xact_abort *xlrec, xl_xact_parsed_abort *parsed);
extern void ParsePrepareRecord(uint8 info, xl_xact_prepare *xlrec, xl_xact_parsed_prepare *parsed);

extern void EnterParallelMode(void);
extern void ExitParallelMode(void);
extern bool IsInParallelMode(void);

#endif							/* XACT_H */

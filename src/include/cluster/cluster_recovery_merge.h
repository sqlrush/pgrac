/*-------------------------------------------------------------------------
 *
 * cluster_recovery_merge.h
 *	  pgrac k-way SCN merge replay engine (spec-4.5).
 *
 *	  Cold-crash merged recovery (engage only when no foreign node is
 *	  ALIVE) reads the WAL streams of the merge set (crash candidates
 *	  plus own) and replays their records in global SCN order.  This
 *	  header holds the PURE, unit-testable core:
 *
 *	    - cluster_recovery_merge_cmp(): the (xl_scn -> lsn -> node)
 *	      three-level ordering, delegated to scn_recovery_cmp so the
 *	      SCN-cmp gate stays satisfied.
 *	    - a small binary min-heap over per-stream cursors keyed by that
 *	      ordering (k <= 16 streams; insert/pop are O(log k)).
 *	    - cluster_recovery_record_class(): the §3.3e G/S/L/U apply
 *	      matrix as a pure rmid + has-block-ref + is-shared-block
 *	      decision (the caller supplies is_shared because the smgr
 *	      routing predicate is backend-only).
 *
 *	  The backend engine (cluster_recovery_merge.c) wraps real
 *	  XLogReaders around these and drives ApplyWalRecord; the §3.3b
 *	  freshness contract and §3.3c candidate self-recovery authority
 *	  live there.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_recovery_merge.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-4.5-kway-scn-merge-replay.md FROZEN v1.0
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_RECOVERY_MERGE_H
#define CLUSTER_RECOVERY_MERGE_H

#include "access/rmgr.h"
#include "access/xlogdefs.h"
#include "cluster/cluster_scn.h"
#include "cluster/cluster_wal_state.h"
#include "port/pg_crc32c.h" /* spec-6.14 D9 amend: merge-claim CRC */

/*
 * §3.3e apply class.  Per record, decided from the rmid white-table +
 * whether it carries a block reference + (for block records) whether
 * the first block routes to shared storage.
 */
typedef enum ClusterRecoveryRecordClass {
	CLUSTER_RECMERGE_GLOBAL = 0,		/* G: XACT/CLOG/MULTIXACT/STANDBY/COMMIT_TS --
								  * per-node replicated logical state; applied on
								  * BOTH the foreign-merge and self-recovery
								  * paths (A needs the peer's commit bits) */
	CLUSTER_RECMERGE_SHARED,			/* S: block ref routed to shared storage --
								  * the merge body; A applies, B skips <=
								  * merge_recovered_lsn */
	CLUSTER_RECMERGE_LOCAL,				/* L: node-local (catalog pages, RELMAP, XLOG
								  * housekeeping) -- A skips a foreign stream's
								  * L record (it would clobber A's own files),
								  * B applies its own */
	CLUSTER_RECMERGE_UNCLASSIFIABLE,	/* U: cannot be safely routed (DBASE/
									  * TBLSPC, or a mixed S/L block set) --
									  * fail-closed 53RA3 on the foreign path */
	CLUSTER_RECMERGE_MATERIALIZE_LOCAL, /* spec-4.5a P0-3: RM_CLUSTER_UNDO --
										 * undo is path-based
										 * pg_undo/instance_<N>/seg.dat, outside
										 * the RelFileLocator namespace and NOT
										 * shared.  The redo handler resolves the
										 * path from the record's owner_instance
										 * (not cluster_node_id), so applying a
										 * PEER's record MATERIALIZES that peer's
										 * undo into the local pg_undo tree --
										 * which is exactly what the remote
										 * UBA/TT readers need.  Applied on BOTH
										 * the foreign and own paths. */
} ClusterRecoveryRecordClass;

/*
 * cluster_recovery_record_class -- the §3.3e matrix.
 *
 *	has_block_ref: the record registered at least one buffer.
 *	first_block_is_shared: for a block record, whether the FIRST block's
 *	    RelFileLocator routes to shared storage (caller's smgr predicate;
 *	    ignored when has_block_ref is false).
 *	all_blocks_same_routing: false when a single record mixes shared and
 *	    local blocks -> U (fail-closed; expected never to occur).
 */
static inline ClusterRecoveryRecordClass
cluster_recovery_record_class(RmgrId rmid, bool has_block_ref, bool first_block_is_shared,
							  bool all_blocks_same_routing)
{
	/*
	 * spec-4.5a P0-3: cluster undo materializes locally regardless of
	 * block refs (production undo records carry none -- the redo handler
	 * pwrites the per-instance segment file directly).
	 */
	if (rmid == RM_CLUSTER_UNDO_ID)
		return CLUSTER_RECMERGE_MATERIALIZE_LOCAL;

	/* G: global logical state carried by WAL, no block reference. */
	if (!has_block_ref) {
		switch (rmid) {
		case RM_XACT_ID:
		case RM_CLOG_ID:
		case RM_MULTIXACT_ID:
		case RM_STANDBY_ID:
		case RM_COMMIT_TS_ID:
			return CLUSTER_RECMERGE_GLOBAL;
		case RM_CLUSTER_XID_STRIPE_ID:
			/* spec-6.15 stripe JOIN/RETIRE notes: cluster-wide logical
			 * facts ("slot N joined at floor F / retired"), payload-only,
			 * idempotent by slot.  A merger replaying BOTH threads builds
			 * the complete stripe view in true SCN order -- exactly the G
			 * contract.  (First co-run of merged recovery x xid striping;
			 * pre-arm these fell through to U and 53RA3'd the merge.) */
			return CLUSTER_RECMERGE_GLOBAL;
		case RM_XLOG_ID:
			/* XLOG housekeeping (checkpoint/fpw/...) is node-local. */
			return CLUSTER_RECMERGE_LOCAL;
		case RM_RELMAP_ID:
			/* A foreign relation-map update can change shared catalog
			 * routing. Until its shared owner is available it must block
			 * recovery, never disappear as local housekeeping. */
			return CLUSTER_RECMERGE_UNCLASSIFIABLE;
		case RM_SMGR_ID:
			/* smgr create/truncate name their relfile in the payload;
			 * the caller resolves its routing through the same smgr
			 * predicate and reports it via first_block_is_shared
			 * (spec-6.14 D9 amend -- pre-amend these fell through to U
			 * and 53RA3'd the merge on any foreign CREATE TABLE tail). */
			return first_block_is_shared ? CLUSTER_RECMERGE_SHARED : CLUSTER_RECMERGE_LOCAL;
		case RM_DBASE_ID:
		case RM_TBLSPC_ID:
			/* createdb / tablespace ops touch local dirs we cannot
			 * safely re-drive from a foreign stream. */
			return CLUSTER_RECMERGE_UNCLASSIFIABLE;
		default:
			/* An unlisted no-block-ref record is not safe to assume
			 * either way. */
			return CLUSTER_RECMERGE_UNCLASSIFIABLE;
		}
	}

	/* Block records: a mixed routing set is never expected -> U. */
	if (!all_blocks_same_routing)
		return CLUSTER_RECMERGE_UNCLASSIFIABLE;

	return first_block_is_shared ? CLUSTER_RECMERGE_SHARED : CLUSTER_RECMERGE_LOCAL;
}

/* ---- k-way merge min-heap (pure) ---- */

#define CLUSTER_RECMERGE_MAX_STREAMS 16

typedef struct ClusterRecmergeKey {
	uint64 scn;
	XLogRecPtr lsn;
	int32 node; /* tid - 1 */
} ClusterRecmergeKey;

typedef struct ClusterRecmergeHeapEntry {
	ClusterRecmergeKey key;
	int stream; /* index into the engine's per-stream cursor array */
} ClusterRecmergeHeapEntry;

typedef struct ClusterRecmergeHeap {
	ClusterRecmergeHeapEntry e[CLUSTER_RECMERGE_MAX_STREAMS];
	int n;
} ClusterRecmergeHeap;

typedef enum ClusterRecmergeStreamingDecision {
	CLUSTER_RECMERGE_STREAMING_NO_RECORD = 0,
	CLUSTER_RECMERGE_STREAMING_RECORD_READY = 1
} ClusterRecmergeStreamingDecision;

typedef struct ClusterRecmergeStreamingInput {
	bool record_available;
	bool heartbeat_seen;
	ClusterRecmergeKey key;
	ClusterRecmergeKey heartbeat_key;
} ClusterRecmergeStreamingInput;

/* Strict weak ordering: a < b ?  (scn -> lsn -> node, via the gated cmp). */
static inline int
cluster_recovery_merge_cmp(const ClusterRecmergeKey *a, const ClusterRecmergeKey *b)
{
	return scn_recovery_cmp((SCN)a->scn, a->lsn, (NodeId)a->node, (SCN)b->scn, b->lsn,
							(NodeId)b->node);
}

static inline void
cluster_recmerge_heap_init(ClusterRecmergeHeap *h)
{
	h->n = 0;
}

static inline void
cluster_recmerge_heap_push(ClusterRecmergeHeap *h, ClusterRecmergeKey key, int stream)
{
	int i;

	Assert(h->n < CLUSTER_RECMERGE_MAX_STREAMS);
	i = h->n++;
	h->e[i].key = key;
	h->e[i].stream = stream;
	while (i > 0) {
		int parent = (i - 1) / 2;

		if (cluster_recovery_merge_cmp(&h->e[i].key, &h->e[parent].key) >= 0)
			break;
		{
			ClusterRecmergeHeapEntry t = h->e[i];

			h->e[i] = h->e[parent];
			h->e[parent] = t;
		}
		i = parent;
	}
}

/* Pop the minimum (NULL when empty); returns the stream index + key. */
static inline bool
cluster_recmerge_heap_pop(ClusterRecmergeHeap *h, ClusterRecmergeHeapEntry *out)
{
	int i = 0;

	if (h->n == 0)
		return false;
	*out = h->e[0];
	h->e[0] = h->e[--h->n];
	while (true) {
		int l = 2 * i + 1;
		int r = 2 * i + 2;
		int sm = i;

		if (l < h->n && cluster_recovery_merge_cmp(&h->e[l].key, &h->e[sm].key) < 0)
			sm = l;
		if (r < h->n && cluster_recovery_merge_cmp(&h->e[r].key, &h->e[sm].key) < 0)
			sm = r;
		if (sm == i)
			break;
		{
			ClusterRecmergeHeapEntry t = h->e[i];

			h->e[i] = h->e[sm];
			h->e[sm] = t;
		}
		i = sm;
	}
	return true;
}

/*
 * Streaming mode selector for spec-6.4 ADG MRP.
 *
 * Heartbeats prove that a stream has no earlier concrete head through the
 * advertised heartbeat key.  A caller gets RECORD_READY only when every input
 * has either a concrete record head or a heartbeat at or beyond the selected
 * record, and at least one concrete record is available.
 */
static inline ClusterRecmergeStreamingDecision
cluster_recmerge_streaming_select(const ClusterRecmergeStreamingInput *inputs, int ninputs,
								  int *stream_out, ClusterRecmergeKey *key_out)
{
	ClusterRecmergeHeap h;
	ClusterRecmergeHeapEntry out;
	int i;

	if (stream_out == NULL || key_out == NULL || inputs == NULL || ninputs <= 0
		|| ninputs > CLUSTER_RECMERGE_MAX_STREAMS)
		return CLUSTER_RECMERGE_STREAMING_NO_RECORD;

	cluster_recmerge_heap_init(&h);
	for (i = 0; i < ninputs; i++) {
		if (!inputs[i].record_available) {
			if (!inputs[i].heartbeat_seen)
				return CLUSTER_RECMERGE_STREAMING_NO_RECORD;
			continue;
		}
		cluster_recmerge_heap_push(&h, inputs[i].key, i);
	}

	if (!cluster_recmerge_heap_pop(&h, &out))
		return CLUSTER_RECMERGE_STREAMING_NO_RECORD;
	for (i = 0; i < ninputs; i++) {
		if (inputs[i].record_available)
			continue;
		if (cluster_recovery_merge_cmp(&inputs[i].heartbeat_key, &out.key) < 0)
			return CLUSTER_RECMERGE_STREAMING_NO_RECORD;
	}

	*stream_out = out.stream;
	*key_out = out.key;
	return CLUSTER_RECMERGE_STREAMING_RECORD_READY;
}

/* ============================================================
 * Sole-merger claim (spec-6.14 D9 amend, INV-D9-R).
 *
 *	spec-4.5a Q3 assumed cold merges are SERIALIZED (the stage-4
 *	harnesses restarted nodes one at a time).  Under the spec-5.6
 *	shared control-file authority the Phase-2 rendezvous forces
 *	concurrent boots, so two nodes can pass the all-cold engage gate
 *	simultaneously and run two merged replays over the SAME shared
 *	pages -- the second merger's raw read-modify-write can regress the
 *	first merger's post-recovery live writes (lost write).  A durable
 *	claim file on the shared root serializes the whole shared-regime
 *	crash-recovery critical section: EVERY node about to run local
 *	crash redo acquires it first (blocking), so a vanilla own-stream
 *	replay can never overlap a peer's merge of the same thread either
 *	(the registry-staleness SKIPPED verdict cannot see a mid-redo node
 *	-- redo refreshes no watermarks).  The winner-of-the-moment runs
 *	its recovery (k-way merge or plain own-stream redo per the
 *	unchanged engage decision) and releases only after its
 *	end-of-recovery checkpoint has made the recovered content durable
 *	in shared storage; a waiter then acquires and proceeds, its own
 *	stream protected by the §3.3c own-bound skip when a merger already
 *	covered it.  A claim held by a node that is provably dead is
 *	NEVER taken over -- there is no early-fencing oracle to prove the
 *	holder's in-flight writes ceased (same posture as the sole-survivor
 *	bootstrap fail-close in cluster_cf_storage.c) -- boot fails closed
 *	and the operator resolves it.
 *
 *	E1 never re-adopts a persistent same-node claim. Only the live original
 *	process/ResourceOwner/boot retains its linked file and directory identity;
 *	re-entry, consumers and release must revalidate that exact custody.
 *	Resource release revokes use without removing the disk claim.
 *
 *	The pure build/classify core lives here (unit-testable, frontend-
 *	safe); the claim I/O + wait loop are backend-only below.
 * ============================================================
 */
#define CLUSTER_MERGE_CLAIM_MAGIC UINT64CONST(0x4d52474d434c4d31) /* "MRGMCLM1" */

typedef struct ClusterMergeClaimFile {
	uint64 magic;
	uint64 sysid;  /* cluster system identifier (foreign-root guard) */
	int32 node;	   /* 0-based claimant node id */
	int32 pad;	   /* zero; keeps the CRC field aligned + layout explicit */
	pg_crc32c crc; /* over the four fields above */
} ClusterMergeClaimFile;

typedef enum ClusterMergeClaimVerdict {
	CLUSTER_MERGE_CLAIM_VALID = 0,
	CLUSTER_MERGE_CLAIM_INVALID_SHORT,	  /* wrong byte count */
	CLUSTER_MERGE_CLAIM_INVALID_CRC,	  /* checksum mismatch */
	CLUSTER_MERGE_CLAIM_INVALID_MAGIC,	  /* not a claim file */
	CLUSTER_MERGE_CLAIM_INVALID_IDENTITY, /* another cluster's sysid */
	CLUSTER_MERGE_CLAIM_INVALID_NODE	  /* claimant id out of range */
} ClusterMergeClaimVerdict;

/* RF-ROOT P4 S04-11 pure shape gate.  Cold recovery has one producer for
 * both the replay and proof-origin sets: foreign must be byte-exact replay
 * minus the one own-thread bit, and the ascending vector must name every
 * foreign bit exactly once. */
static inline bool
cluster_recovery_fence_plan_shape_valid(uint16 own_thread, const uint64 replay[2],
										const uint64 foreign[2], const uint16 *origin_threads,
										uint16 origin_count)
{
	uint64 expected_foreign[2];
	uint16 counted = 0;
	uint16 previous = 0;
	uint16 i;

	if (own_thread == 0 || own_thread > CLUSTER_WAL_STATE_SLOT_COUNT || replay == NULL
		|| foreign == NULL || origin_count > CLUSTER_WAL_STATE_SLOT_COUNT
		|| (origin_count > 0 && origin_threads == NULL))
		return false;
	expected_foreign[0] = replay[0];
	expected_foreign[1] = replay[1];
	if ((expected_foreign[(own_thread - 1) / 64] & (UINT64_C(1) << ((own_thread - 1) % 64))) == 0)
		return false;
	expected_foreign[(own_thread - 1) / 64] &= ~(UINT64_C(1) << ((own_thread - 1) % 64));
	if (expected_foreign[0] != foreign[0] || expected_foreign[1] != foreign[1])
		return false;

	for (i = 0; i < origin_count; i++) {
		uint16 tid = origin_threads[i];

		if (tid == 0 || tid > CLUSTER_WAL_STATE_SLOT_COUNT || tid == own_thread || tid <= previous
			|| (foreign[(tid - 1) / 64] & (UINT64_C(1) << ((tid - 1) % 64))) == 0)
			return false;
		previous = tid;
	}
	for (i = 1; i <= CLUSTER_WAL_STATE_SLOT_COUNT; i++) {
		if ((foreign[(i - 1) / 64] & (UINT64_C(1) << ((i - 1) % 64))) != 0)
			counted++;
	}
	return counted == origin_count;
}

/* Old backup manifests carry no canonical duty/incarnation.  Any bit other
 * than the chosen replay owner is therefore a foreign destructive restore
 * and must hit the 58R17 negative gate before merged replay. */
static inline bool
cluster_recovery_restore_first_foreign(const uint64 bitmap[2], uint16 own_thread,
									   uint16 *foreign_thread)
{
	uint16 tid;

	if (bitmap == NULL || own_thread == 0 || own_thread > CLUSTER_WAL_STATE_SLOT_COUNT
		|| foreign_thread == NULL)
		return true;
	*foreign_thread = 0;
	for (tid = 1; tid <= CLUSTER_WAL_STATE_SLOT_COUNT; tid++) {
		if (tid != own_thread
			&& (bitmap[(tid - 1) / 64] & (UINT64_C(1) << ((tid - 1) % 64))) != 0) {
			*foreign_thread = tid;
			return true;
		}
	}
	return false;
}

static inline bool
cluster_recovery_restore_has_foreign(const uint64 bitmap[2], uint16 own_thread)
{
	uint16 foreign_thread;

	return cluster_recovery_restore_first_foreign(bitmap, own_thread, &foreign_thread);
}

static inline void
cluster_merge_claim_build(ClusterMergeClaimFile *f, int32 node, uint64 sysid)
{
	f->magic = CLUSTER_MERGE_CLAIM_MAGIC;
	f->sysid = sysid;
	f->node = node;
	f->pad = 0;
	INIT_CRC32C(f->crc);
	COMP_CRC32C(f->crc, f, offsetof(ClusterMergeClaimFile, crc));
	FIN_CRC32C(f->crc);
}

/*
 * Classify a claim image read back from the shared root.  CRC first (a
 * torn/garbage file must not be interpreted at all), then magic, then
 * identity, then node range -- mirrors cluster_cf_classify_buffer's
 * ordering discipline.
 */
static inline ClusterMergeClaimVerdict
cluster_merge_claim_classify(const void *buf, size_t len, uint64 expected_sysid)
{
	ClusterMergeClaimFile f;
	pg_crc32c crc;

	if (len != sizeof(ClusterMergeClaimFile))
		return CLUSTER_MERGE_CLAIM_INVALID_SHORT;
	memcpy(&f, buf, sizeof(f));

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &f, offsetof(ClusterMergeClaimFile, crc));
	FIN_CRC32C(crc);
	if (!EQ_CRC32C(crc, f.crc))
		return CLUSTER_MERGE_CLAIM_INVALID_CRC;

	if (f.magic != CLUSTER_MERGE_CLAIM_MAGIC)
		return CLUSTER_MERGE_CLAIM_INVALID_MAGIC;
	if (f.sysid != expected_sysid)
		return CLUSTER_MERGE_CLAIM_INVALID_IDENTITY;
	if (f.node < 0 || f.node >= CLUSTER_WAL_STATE_SLOT_COUNT)
		return CLUSTER_MERGE_CLAIM_INVALID_NODE;
	return CLUSTER_MERGE_CLAIM_VALID;
}

#ifndef FRONTEND

/* Backend engine (cluster_recovery_merge.c). */
typedef struct ClusterRecoveryMergeState ClusterRecoveryMergeState;
typedef struct ClusterRecoveryFencePlan ClusterRecoveryFencePlan;
/* Copy this caller's original cold Startup deadline for readonly pass 1.
 * Zero is one complete attempt; false supplies no budget or authority. */
extern bool cluster_recovery_merge_fence_plan_deadline_v1(const ClusterRecoveryFencePlan *plan,
														  uint64 *deadline_ns);

/* Engage decision (spec-4.5 §3.1).  Computed at the top of
 * PerformWalRecovery before the redo loop.  ENGAGE means: merged
 * recovery is on, this is a plain local crash with crash candidates
 * and no ALIVE foreign node, AND the 53RA3 gate passed.  Every NO_*
 * reason keeps today's single-stream recovery (never a failure). */
typedef enum ClusterMergeEngage {
	CLUSTER_MERGE_NO_DISABLED = 0,	 /* cluster.merged_recovery = off       */
	CLUSTER_MERGE_NO_NOT_CONFIGURED, /* no wal_threads_dir / legacy id     */
	CLUSTER_MERGE_NO_NO_PLAN,		 /* plan absent or failed               */
	CLUSTER_MERGE_NO_NO_CANDIDATES,	 /* nothing crashed to merge in         */
	CLUSTER_MERGE_NO_NOT_COLD,		 /* a foreign node is ALIVE (warm = 4.6) */
	CLUSTER_MERGE_ENGAGE,			 /* gate passed below; do merged replay */
	CLUSTER_MERGE_REFUSE_UNSHARED,	 /* multi-generation cold crash, unshared */
} ClusterMergeEngage;

/*
 * PRE2 recovers a cold crash that needs several WAL threads merged only
 * through the shared profile's typed plan.  The unshared profile refuses it
 * before any fence, claim or replay action; the SCN-ordered legacy merge can
 * restore one thread's older full-page image over a newer page another
 * thread already made durable.  Single-stream recovery is unaffected.
 */
static inline ClusterMergeEngage
cluster_recovery_merge_profile_gate(ClusterMergeEngage engage, bool shared_config)
{
	return engage == CLUSTER_MERGE_ENGAGE && !shared_config ? CLUSTER_MERGE_REFUSE_UNSHARED
															: engage;
}

/* RF-ROOT P4 cold caller contract.  The sole readonly producer freezes the
 * canonical replay/proof-origin sets and owns every formation/NeedSet/
 * AdmissionSet.  The caller obtains the merge claim only after this returns
 * ENGAGE, then acquires the STOP03 guard set and commits the unchanged plan
 * before copying its replay inputs. */
extern ClusterMergeEngage
cluster_recovery_merge_preflight_readonly(uint16 own_thread, XLogRecPtr own_redo,
										  ClusterRecoveryFencePlan **out_plan);
extern bool cluster_recovery_merge_fence_plan_acquire_serial(ClusterRecoveryFencePlan *plan);
/* Read-only input threads join this same pre-IR pin, never the IR set. */
extern bool cluster_recovery_merge_fence_plan_acquire_serial_inputs_v1(
	ClusterRecoveryFencePlan *plan, const uint16 *input_threads, uint16 ninput_threads);
extern bool cluster_recovery_merge_commit_plan_nowait(ClusterRecoveryFencePlan *plan);
/* Startup's original input union. A typed CF slice surrenders the old IR/pin,
 * waits only without IR, and reacquires before the unchanged commit proof. */
extern bool cluster_recovery_merge_commit_plan_inputs_v1(ClusterRecoveryFencePlan *plan,
														 const uint16 *input_threads,
														 uint16 ninput_threads);
/* Borrowed diagnostic only, valid until plan destruction. Empty before the
 * first refusal; copied before cleanup by the original Startup FATAL. */
extern const char *
cluster_recovery_merge_fence_plan_refusal_v1(const ClusterRecoveryFencePlan *plan);
extern bool cluster_recovery_merge_fence_plan_revalidate_nowait(ClusterRecoveryFencePlan *plan);
#define CLUSTER_RECOVERY_MERGE_SERIAL_SUSPEND_V1 1
/* Same process-local episode only. Suspend confirms IR release but retains
 * the original WALR pin and proof owners. A failed operation revokes execution
 * until normal release/destroy; it never replaces the original input cut.
 * Currentness may read ROOT/source metadata without IR, including under the
 * caller's existing CF barrier. It grants no serial/replay authority. Resume
 * must be called after releasing CF and uses the original absolute deadline.
 * The output id must be separate caller storage, initially zero. */
extern bool cluster_recovery_merge_fence_plan_suspend_serial_v1(
	ClusterRecoveryFencePlan *plan, uint64 *out_episode_id);
extern bool cluster_recovery_merge_fence_plan_suspended_current_v1(
	ClusterRecoveryFencePlan *plan, uint64 episode_id);
/* Local guard/pin observation for the original suspended episode under a
 * native family lock. No ROOT/source I/O, CF acquisition or wait. Full source
 * checks must surround that lock's lifetime; this grants no serial or source
 * authority. A refusal/ERROR revokes the episode without logging under the
 * caller's lock. Original pin/owner and cleanup responsibilities are retained. */
extern bool cluster_recovery_merge_fence_plan_suspended_held_current_v1(
	ClusterRecoveryFencePlan *plan, uint64 episode_id);
struct ClusterColdTypedV1;
struct ClusterControlRelmapRecoveryCreateV2;
/* Creation-only full source/cut checks outside native family locks, under the
 * caller's original CF-X. Publishing facts are temporary comparisons only.
 * Final install accepts only the original same-episode completed receipt;
 * origin() continues to return the original prepare baseline. The original
 * typed/confirmation objects must remain alive through this plan's lifetime.
 * Repeating an accepted link checks the latest tip, never replays or rebases.
 * Refusal/ERROR revokes the episode and retains all original cleanup debts. */
extern bool cluster_recovery_merge_fence_plan_suspended_confirm_current_v1(
	ClusterRecoveryFencePlan *, uint64 episode_id, const struct ClusterColdTypedV1 *,
	const struct ClusterControlRelmapRecoveryCreateV2 *);
extern bool cluster_recovery_merge_fence_plan_confirm_delta_v1(
	ClusterRecoveryFencePlan *, uint64 episode_id, const struct ClusterColdTypedV1 *,
	const struct ClusterControlRelmapRecoveryCreateV2 *);
extern bool cluster_recovery_merge_fence_plan_resume_serial_v1(
	ClusterRecoveryFencePlan *plan, uint64 episode_id);
/* Correlation stamp of the founder's original held pass-2 set. Zero after
 * release, fresh after regrant. Confers no foreign recovery authority. */
extern uint64 cluster_recovery_merge_founder_serial_v1(const ClusterRecoveryFencePlan *, uint16);
extern uint16 cluster_recovery_merge_fence_plan_origin_count(const ClusterRecoveryFencePlan *plan);
struct ClusterControlRootSnapshot;
struct ClusterControlRootReadToken;
extern bool cluster_recovery_merge_fence_plan_origin(const ClusterRecoveryFencePlan *plan,
													 uint16 index, uint16 *origin_thread,
													 struct ClusterControlRootSnapshot *root,
													 struct ClusterControlRootReadToken *token);
struct ClusterThreadRecoveryAuthorityV1;
extern bool
cluster_recovery_merge_fence_plan_authority(ClusterRecoveryFencePlan *plan, uint16 origin_thread,
											struct ClusterThreadRecoveryAuthorityV1 *out);
/* Bind original immutable input refs before pass-2 IR release. After
 * confirmed IR release and completion, retain this same plan's original
 * WALR and proof owners for the original post-EOR Start. This is not IR, a PAGE
 * grant, a new writer or ordinary RR replay authority. A non-NULL source must
 * match one exact bound ref. Any observed owner/proof loss is sticky. */
struct ClusterWalSourceRef;
extern bool cluster_recovery_merge_fence_plan_bind_tx_inputs_v1(ClusterRecoveryFencePlan *plan,
	const struct ClusterWalSourceRef *sources, uint32 count);
extern bool cluster_recovery_merge_fence_plan_tx_current_v1(ClusterRecoveryFencePlan *plan,
	const struct ClusterWalSourceRef *source);
struct ClusterWalReadPinOwnerV1;
/* Borrow original sealed WALR custody, never an acquire or replay grant. */
extern struct ClusterWalReadPinOwnerV1
cluster_recovery_merge_fence_plan_tx_owner_v1(ClusterRecoveryFencePlan *plan);
struct ClusterRecoverySerialRequest;
/* Borrow the original completed proof owner's exact old-subject request.
 * It still needs the purpose-bound current-history scope and a new IR grant. */
extern bool cluster_recovery_merge_fence_plan_tx_request_v1(ClusterRecoveryFencePlan *plan,
	const struct ClusterWalSourceRef *source, struct ClusterRecoverySerialRequest *out);
extern bool cluster_recovery_merge_fence_plan_release_serial(ClusterRecoveryFencePlan *plan);
extern void cluster_recovery_merge_fence_plan_destroy(ClusterRecoveryFencePlan **plan);

/*
 * PGRAC (S9P2-05): after typed cold replay, publish every fenced origin
 * recovered through the exclusive handoff the online recovery worker uses:
 * each origin's terminal patch is built while the serial set is held, the
 * retention pin is sealed, the serial set (IR) is released with
 * confirmation, then each root is compare-and-swapped to RECOVERY_COMPLETE
 * through the sealed pin. Bound typed inputs retain that SAME WALR through
 * later Start scopes; the original owner releases it after dependents. An
 * unbound legacy completion releases it here. The caller has proven
 * every origin's pass-2 cut and made the replayed changes durable.  On a
 * failure nothing further is published; *failed_thread / *failed_detail
 * name the origin and the callee's result.  Author: SqlRush
 * <sqlrush@gmail.com>
 */
typedef enum ClusterRecoveryFenceCompleteV1 {
	CLUSTER_RECOVERY_FENCE_COMPLETE_OK = 0,
	CLUSTER_RECOVERY_FENCE_COMPLETE_INVALID = 1,   /* not a committed, held plan */
	CLUSTER_RECOVERY_FENCE_COMPLETE_AUTHORITY = 2, /* an origin's authority is stale */
	CLUSTER_RECOVERY_FENCE_COMPLETE_PATCH = 3,	   /* its root cannot take the terminal */
	CLUSTER_RECOVERY_FENCE_COMPLETE_PIN_SEAL = 4,
	CLUSTER_RECOVERY_FENCE_COMPLETE_IR_RELEASE = 5, /* release not confirmed */
	CLUSTER_RECOVERY_FENCE_COMPLETE_FINALIZE = 6,
	CLUSTER_RECOVERY_FENCE_COMPLETE_PIN_RELEASE = 7,
	CLUSTER_RECOVERY_FENCE_COMPLETE_SOURCE = 8,
	CLUSTER_RECOVERY_FENCE_COMPLETE_PIN_HANDOFF = 9
} ClusterRecoveryFenceCompleteV1;

typedef bool (*ClusterRecoveryPostIrCheckV1)(void *arg, ClusterRecoveryFencePlan *plan);
extern bool cluster_recovery_merge_fence_plan_publish_current_v1(ClusterRecoveryFencePlan *plan);
extern ClusterRecoveryFenceCompleteV1
cluster_recovery_merge_fence_plan_complete_checked_v1(ClusterRecoveryFencePlan *plan,
													  ClusterRecoveryPostIrCheckV1 check, void *arg,
													  uint16 *failed_thread, int *failed_detail);

extern ClusterRecoveryFenceCompleteV1
cluster_recovery_merge_fence_plan_complete_v1(ClusterRecoveryFencePlan *plan, uint16 *failed_thread,
											  int *failed_detail);

/* Sole-merger claim lifecycle (spec-6.14 D9 amend; see the pure core
 * above).  acquire_blocking runs in PerformWalRecovery BEFORE the engage
 * decision (crash recovery only -- never archive/standby/restore, whose
 * recovery is unbounded or off-regime); it no-ops unless the shared-WAL
 * regime is fully configured. CLEAN/no-retained-input release follows its
 * synchronous end-of-recovery checkpoint. Retained cold recovery keeps the
 * same original claim through transaction/CTRC acceptance and private input
 * handoff; EOR alone does not end that executor's shared mutations. */
extern void cluster_recovery_merge_claim_acquire_blocking(void);
extern void cluster_recovery_merge_claim_release_if_held(void);
extern bool cluster_recovery_merge_claim_is_held(void);
/* Full original FD/name/bytes validation outside target/content locks.
 * Zero refuses; this process-local incarnation never adopts a disk claim. */
extern uint64 cluster_recovery_merge_claim_owner_v1(void);
/* Local custody only, no I/O or acquisition. Match the original creator,
 * ResourceOwner/boot and incarnation before using retained service inputs.
 * This does not replace full file revalidation across I/O or at retirement. */
extern bool cluster_recovery_merge_claim_owner_current_nowait_v1(uint64 owner);

extern ClusterRecoveryMergeState *cluster_recovery_merge_begin(const uint64 merge_bitmap[2],
															   const XLogRecPtr *start_lsn,
															   uint16 own_thread, TimeLineID tli);
extern ClusterRecoveryMergeState *
cluster_recovery_merge_begin_restore(const uint64 merge_bitmap[2], const XLogRecPtr *start_lsn,
									 const XLogRecPtr *stop_lsn, const char *wal_root,
									 uint16 own_thread, TimeLineID tli);
extern struct XLogReaderState *cluster_recovery_merge_next(ClusterRecoveryMergeState *st,
														   uint16 *thread_out, char **errmsg_out);
extern ClusterRecoveryMergeState *
cluster_recovery_merge_streaming_begin(const uint64 merge_bitmap[2], const XLogRecPtr *start_lsn,
									   TimeLineID tli);
extern struct XLogReaderState *
cluster_recovery_merge_streaming_next(ClusterRecoveryMergeState *st, const XLogRecPtr *receive_lsn,
									  const XLogRecPtr *barrier_lsn, const SCN *barrier_scn,
									  uint16 *thread_out, char **errmsg_out);
extern void cluster_recovery_merge_end(ClusterRecoveryMergeState *st);

/* §3.3b/§3.3d window (startup-process scoped).  enter/leave bracket the
 * merged replay loop; set_scn publishes the current record's xl_scn so
 * the freshness skip + central pd_block_scn stamp can read it; the GCS
 * cold bypass reads window_is_active. */
extern void cluster_recovery_merge_window_enter(void);
extern void cluster_recovery_merge_window_leave(void);
extern void cluster_recovery_merge_set_scn(uint64 scn);
extern void cluster_recovery_merge_set_own_lsn(uint64 lsn);
extern void cluster_recovery_merge_set_apply_foreign(bool foreign);
extern bool cluster_recovery_merge_window_is_active(void);
extern uint64 cluster_recovery_merge_window_scn(void);

#endif /* !FRONTEND */

/*
 * spec-4.5a §3.3b: merge-window state exported as plain globals so the
 * PageSetLSN central hook (bufpage.h) and the XLogReadBufferForRedo
 * freshness gate (xlogutils.c) can read them without pulling cluster
 * headers into PG core paths.  Written ONLY by the startup process
 * (window enter/leave/set_scn below); every backend sees false/0.
 */
extern bool cluster_recmerge_window_active;
extern uint64 cluster_recmerge_window_scn;
extern uint64 cluster_recmerge_window_own_lsn;
extern bool cluster_recmerge_apply_foreign;

/*
 * spec-4.5a: has this node EVER merged-recovered `origin_node`'s stream?
 * Authority = the per-thread wal-state slot's merge_recovered_lsn (> 0
 * means a merged replay of that thread completed here) -- persistent and
 * backend-readable, so the remote UBA/TT read paths (D8/D9/D10) can gate
 * on it after recovery finishes.  Missing/unreadable slot -> false
 * (fail-closed).
 */
extern bool cluster_merged_instance_is_materialized(int origin_node);
/* spec-4.7 D5 (Q5) — actual persisted recovered_lsn (0 = not materialized /
 * fail-closed) for the redo-before-unfreeze LSN gate. */
extern uint64 cluster_merged_instance_recovered_through(int origin_node);
extern bool cluster_merged_any_remote_materialized(void);
extern void cluster_merged_authority_publish(int origin_node, uint64 recovered_lsn);
/* spec-4.11 3b-2 (R13): online variant -- a failure raises a CATCHABLE ERROR so
 * the thread-recovery orchestrator's harness demotes it to BLOCKED (no serving
 * authority published; survivor keeps running). */
extern void cluster_merged_authority_publish_online(int origin_node, uint64 recovered_lsn);

#endif /* CLUSTER_RECOVERY_MERGE_H */

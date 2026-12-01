/*-------------------------------------------------------------------------
 *
 * cluster_tt_slot.c
 *	  pgrac per-undo-segment TT slot allocator (spec-3.4b D3).
 *
 *	  Shmem-backed allocator that hands out slot offsets in [0, 47] for
 *	  each active undo segment.  spec-3.4b MVP uses a single active
 *	  segment per node, so the shmem array is dimensioned by node_id
 *	  rather than by all possible segment_ids — current callers always
 *	  pass `segment_id == cluster_undo_active_segment_for_node_or_create(
 *	  cluster_node_id)` which derives back to the current node.  Stage 4+
 *	  multi-active-segment support can extend the shmem layout without
 *	  breaking the public alloc/free/get_wrap API.
 *
 *	  Allocation policy (three-tier, L189 recycle):
 *	    1) reuse a slot already owned by `top_xid`  (idempotent)
 *	    2) take any FREE slot
 *	    3) recycle a COMMITTED or ABORTED slot, wrap++
 *	  Returns INVALID_TT_SLOT_OFFSET when all slots are ACTIVE.
 *
 *	  In spec-3.4b MVP, commit and abort paths both call
 *	  cluster_tt_slot_free, so the in-shmem state machine effectively
 *	  toggles between FREE and ACTIVE.  COMMITTED / ABORTED status
 *	  recognition is wired so that spec-3.4c delayed cleanout can extend
 *	  this allocator without changing the public API.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.4b-real-tt-allocator-uba-encoding-production-cross-node.md
 *       (v0.3 FROZEN 2026-05-24)
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_tt_slot.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_undo_capacity.h"

#include "access/transam.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_guc.h"				 /* cluster_undo_retention_horizon_enabled */
#include "cluster/cluster_mode.h"				 /* cluster_peer_mode_enabled */
#include "cluster/cluster_scn.h"				 /* SCN_MAX_VALID_NODE_ID */
#include "cluster/cluster_shmem.h"				 /* ClusterShmemRegion */
#include "cluster/cluster_terminal_ref_census.h" /* L11/L12 release sample */
#include "cluster/cluster_tt_slot.h"
#include "cluster/cluster_tt_inventory.h"
#include "common/hashfn.h"
#include "cluster/cluster_undo_segment_init.h"
#include "utils/timestamp.h"
#include "cluster/cluster_undo_retention.h"		/* horizon + recyclable predicate */
#include "cluster/cluster_undo_cleaner.h"		/* spec-3.13 D2-A gc pass + stats */
#include "storage/spin.h"						/* protected-slot map lock (spec-3.15 D6) */
#include "cluster/storage/cluster_undo_alloc.h" /* CLUSTER_UNDO_SEGS_PER_INSTANCE */
#include "cluster/cluster_undo_horizon.h"		/* epoch fence (spec-5.22e F-D2) */
#include "miscadmin.h"
#include "port/atomics.h" /* spec-3.12 D5 retention counters */
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/elog.h"


/*
 * Per-slot allocator state.  Distinct from the on-disk TTSlot ABI (see
 * cluster_tt_slot.h); allocator state tracks only what's needed to pick
 * the next free slot and recycle completed ones.
 *
 * The ClusterTTSlotAllocStatus enum (CTS_FREE / ACTIVE / COMMITTED / ABORTED)
 * now lives in cluster_tt_slot.h so the pure retention predicate
 * cluster_tt_slot_recyclable() can name its values (spec-3.12 D2).
 *
 * spec-3.12 D2: commit_scn is recorded here at commit so the retention gate
 * (cluster_tt_slot_alloc Pass 2) can keep a COMMITTED slot alive while a
 * reader's read_scn still needs the durable segment-header TT slot.  It is
 * InvalidScn for every status other than CTS_COMMITTED.  This is shmem-only
 * allocator state, NOT the on-disk TTSlot ABI, so growing the entry does not
 * change any on-disk format or catversion.
 */
typedef struct ClusterTTSlotAllocEntry {
	TransactionId xid; /* InvalidTransactionId when CTS_FREE */
	uint16 wrap;	   /* reuse counter (L189) */
	uint8 status;	   /* ClusterTTSlotAllocStatus */
	uint8 _pad;		   /* explicit padding before commit_scn */
	SCN commit_scn;	   /* spec-3.12 D2: commit_scn when CTS_COMMITTED; else InvalidScn */
} ClusterTTSlotAllocEntry;

StaticAssertDecl(sizeof(ClusterTTSlotAllocEntry) == 16,
				 "spec-3.12 D2: allocator entry is 16 bytes (8B header + 8B commit_scn) "
				 "for predictable shmem sizing");


/* Volatile provenance only, retired by the original slot owner.  This does
 * not change the 16-byte allocator entry or the durable TT-slot layout. */
typedef struct ClusterTTSlotOriginIdentity {
	ClusterCtrcTxnKeyV1 key;
	FullTransactionId original_full_xid;
	uint64 binding_generation;
} ClusterTTSlotOriginIdentity;

typedef struct ClusterTTSlotAllocPerSegment {
	LWLock lock;
	uint32 segment_id; /* 0 = not yet initialised; otherwise == derived id */
	/* Monotonic binding identity.  It changes on every initial bind/rebind so
	 * the two-phase GC cannot accept an away-and-back segment ABA whose slot
	 * bytes happen to match its pre-I/O snapshot. */
	uint64 binding_generation;
	ClusterTTSlotAllocEntry slots[TT_SLOTS_PER_SEGMENT];
	ClusterTTSlotOriginIdentity origins[TT_SLOTS_PER_SEGMENT];
} ClusterTTSlotAllocPerSegment;


#define CLUSTER_TT_SLOT_MAX_NODES 128 /* matches SCN_MAX_VALID_NODE_ID + 1 */

/* A rollover rebinds the allocator, not the physical segment. Keep one
 * bank for this origin, addressed by logical segment, outside per_node. */
typedef struct ClusterTTInventorySegment {
	ClusterTTInventoryImageKey key;
	/* Last writer entry, image publication, verified absence, or positive stat
	 * before indexing. An overlapping lookup cannot displace a published image. */
	uint64 sequence;
	SCN recycle_horizon; /* belongs only to this staged image */
	uint64 recycle_epoch;
	uint64 indexed_namespace; /* zero until the first qualified image */
	uint32 writers;
	uint8 slot_bytes; /* layout of the indexed page, retained while dirty */
	bool overlapped;
	bool staged;
	bool covered_write; /* the sole writer began on this directory-qualified file */
} ClusterTTInventorySegment;

#define TT_INVENTORY_BUCKETS 32768
#define TT_INVENTORY_MAX_XIDS (CLUSTER_UNDO_SEGS_PER_INSTANCE * TT_SLOTS_PER_SEGMENT)

/* Zero links terminate chains. A distinct xid in one namespace consumes at most
 * one entry per physical slot, even if all 256 segments are populated. */
typedef struct ClusterTTInventoryCount {
	uint64 namespace_id;
	TransactionId xid;
	uint16 occurrences;
	uint16 next;
} ClusterTTInventoryCount;

typedef struct ClusterTTInventoryIndex {
	uint16 buckets[TT_INVENTORY_BUCKETS];
	ClusterTTInventoryCount entries[TT_INVENTORY_MAX_XIDS];
	uint16 free_head;
	uint16 used;
} ClusterTTInventoryIndex;

StaticAssertDecl(TT_INVENTORY_MAX_XIDS < UINT16_MAX, "TT inventory ordinals must fit");
StaticAssertDecl(sizeof(ClusterTTInventoryCount) <= 32, "TT inventory entry exceeds budget");
StaticAssertDecl(sizeof(ClusterTTInventoryIndex) <= 1024 * 1024, "TT xid index exceeds one MiB");

typedef struct ClusterTTInventoryBank {
	LWLock lock;
	uint64 sequence;
	uint64 presence_only_steps; /* sequence increments that only order one unindexed leaf */
	ClusterTTInventoryIndex index;
	int64 startup_time;
	uint64 cycle;
	uint32 active_writers;
	uint32 dirty_indexed;
	uint64 covered_namespace;
	ClusterTTInventoryDirectory directory;
	uint64 covered[CLUSTER_UNDO_SEGS_PER_INSTANCE / 64];
	/* Keep the last verified entry, including ENOENT, across an unordered stat. */
	uint64 needs_stat[CLUSTER_UNDO_SEGS_PER_INSTANCE / 64];
	uint8 owner_instance;
	ClusterTTInventorySegment segments[CLUSTER_UNDO_SEGS_PER_INSTANCE];
	PGAlignedBlock pages[CLUSTER_UNDO_SEGS_PER_INSTANCE];
} ClusterTTInventoryBank;

StaticAssertDecl(CLUSTER_UNDO_SEGS_PER_INSTANCE % 64 == 0,
				 "every bit in the directory coverage map must identify a segment");
StaticAssertDecl(sizeof(((ClusterTTInventoryBank *)0)->pages) == 2 * 1024 * 1024,
				 "local TT inventory mirrors must fit in two MiB");

typedef struct ClusterTTSlotShmem {
	/*
	 * spec-3.12 D5 retention observability (lock-free atomics; updated on the
	 * alloc slow path, not per-DML).  retention_horizon_scn is a GAUGE sampled
	 * at the recycle-decision point (C16); the others are monotonic event
	 * counters.
	 */
	pg_atomic_uint64 retention_horizon_scn;		/* last sampled horizon (gauge) */
	pg_atomic_uint64 tt_slot_retain_skip_count; /* COMMITTED slot kept (>= horizon) */
	pg_atomic_uint64 retention_recycle_count;	/* COMMITTED slot recycled (< horizon) */

	/*
	 * spec-3.22: a COMMITTED slot recycled while the retention gate was NOT
	 * enforcing (GUC off, or an InvalidScn horizon) -- an UNSOUND recycle for the
	 * spec-3.22 0-match theorem (the slot's commit_scn was not proven below the
	 * horizon).  Incarnation-scoped (reset to 0 on shmem init): a pre-restart
	 * unsound recycle cannot false-hide a row from any post-restart reader, whose
	 * read_scn is at or after every pre-restart commit.  Non-zero disqualifies the
	 * RECYCLED_ZERO_MATCH -> invisible shortcut for this node's lifetime
	 * (cluster_cr_retention_proof_valid fails closed).
	 */
	pg_atomic_uint64 retention_off_recycle_count;

	/*
	 * spec-6.12i CP5 (D-i4): monotonic MAX over the gate horizon of every
	 * HORIZON-GATED COMMITTED recycle this incarnation.  This is the bound
	 * the cross-instance origin verdict ships for a complete-scan 0-match:
	 * every gated recycle proved its commit_scn at/below the gate horizon,
	 * so the max over those horizons upper-bounds every recycled commit_scn
	 * — and unlike the CURRENT horizon (which falls back to the live SCN
	 * clock and Lamport-chases any observing peer forever), it only moves
	 * when a recycle actually happens, so a peer that observed it can catch
	 * up (requester leg (e) converges).  InvalidScn until the first gated
	 * recycle this incarnation -> the verdict serve refuses (fail-closed;
	 * pre-restart recycles are not covered by this incarnation's tracker).
	 */
	pg_atomic_uint64 retention_max_recycle_horizon;

	/* A validated own shutdown checkpoint, never a new GC permission. */
	pg_atomic_uint64 startup_checkpoint_scn;
	pg_atomic_uint64 startup_checkpoint_next_xid;
	/* Recovery-end nextXid, distinct from the older checkpoint cutoff.
	 * Kept even when clean checkpoint authority is refused. */
	pg_atomic_uint64 startup_cycle_next_xid;
	pg_atomic_uint32 startup_checkpoint_state; /* 0 absent, 1 captured, 2 clean, 3 refused */

	/* spec-3.13 D5: entries refused for recycle because wrap reached
	 * TT_WRAP_MAX (ABA fail-fast guard; cleared only by whole-segment
	 * rollover/reuse which resets wraps to 0).  Bumped by BOTH selection
	 * points (alloc Pass-1 and the cleaner GC pass). */
	pg_atomic_uint64 tt_slot_wrap_retired_count;

	/* spec-3.15 D6 (V-4): prepared-xact protected slots (alloc gate). */
	slock_t protected_lock;
	uint32 protected_count;
	struct {
		uint32 segment_id;
		uint16 slot_offset;
		uint16 wrap;
		TransactionId xid;
		uint32 _pad;
	} protected_slots[CLUSTER_TT_PROTECTED_MAX];

	ClusterTTSlotAllocPerSegment per_node[CLUSTER_TT_SLOT_MAX_NODES];
} ClusterTTSlotShmem;


static ClusterTTSlotShmem *ClusterTTSlotShm = NULL;
/* Same named shmem allocation, one local bank after the allocator. */
static ClusterTTInventoryBank *TTInventory = NULL;

/*
 * Map segment_id → owning node_id using the per-instance range encoding
 * (CLUSTER_UNDO_SEGS_PER_INSTANCE).  Used to index the shmem array.
 */
static inline int
cluster_tt_slot_segment_to_node(uint32 segment_id)
{
	Assert(segment_id != 0);
	return (int)((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE);
}

/* Only this allocator's live responsibilities, not the canonical TT census.
 * A rollover can remove an ACTIVE old segment from this array; its original
 * resident TT and Startup coverage must be checked independently.  Never
 * initialize an unbound entry, recycle history, or infer abort from PID loss. */
ClusterNormalStopPollResult
cluster_tt_slot_normal_stop_poll(uint32 *segment_out, int *slot_out, const char **reason_out)
{
	ClusterNormalStopPollResult result = CLUSTER_NORMAL_STOP_INVALID;
	uint32 segment = 0;
	int slot = -1;
	const char *reason = "TT_ALLOCATOR_STOP_STATE_INVALID";
	uint32 protected_index;
	int node;

	/* LMON repeats this read-only shared census at the post-STOPPED send
	 * cut. Neither caller can retire or allocate a slot through this API. */
	if (!IsUnderPostmaster || (MyBackendType != B_CHECKPOINTER && MyBackendType != B_LMON)
		|| ClusterTTSlotShm == NULL)
		goto done;
	result = CLUSTER_NORMAL_STOP_READY;
	reason = "NONE";
	SpinLockAcquire(&ClusterTTSlotShm->protected_lock);
	if (ClusterTTSlotShm->protected_count > CLUSTER_TT_PROTECTED_MAX) {
		result = CLUSTER_NORMAL_STOP_INVALID;
		reason = "TT_PROTECTED_COUNT_INVALID";
	} else {
		for (protected_index = 0; protected_index < ClusterTTSlotShm->protected_count;
			 protected_index++) {
			uint32 sid = ClusterTTSlotShm->protected_slots[protected_index].segment_id;
			uint16 off = ClusterTTSlotShm->protected_slots[protected_index].slot_offset;
			bool valid
				= sid > 0 && sid <= CLUSTER_TT_SLOT_MAX_NODES * CLUSTER_UNDO_SEGS_PER_INSTANCE
				  && off < TT_SLOTS_PER_SEGMENT
				  && ClusterTTSlotShm->protected_slots[protected_index].wrap != TT_WRAP_INVALID
				  && TransactionIdIsNormal(ClusterTTSlotShm->protected_slots[protected_index].xid);

			if (!valid || result == CLUSTER_NORMAL_STOP_READY) {
				result = valid ? CLUSTER_NORMAL_STOP_PENDING : CLUSTER_NORMAL_STOP_INVALID;
				segment = sid;
				slot = off;
				reason = valid ? "TT_PROTECTED_OWNER_PENDING" : "TT_PROTECTED_IDENTITY_INVALID";
			}
			if (!valid)
				break;
		}
	}
	SpinLockRelease(&ClusterTTSlotShm->protected_lock);
	if (result == CLUSTER_NORMAL_STOP_INVALID)
		goto done;
	for (node = 0; node < CLUSTER_TT_SLOT_MAX_NODES; node++) {
		ClusterTTSlotAllocPerSegment *seg = &ClusterTTSlotShm->per_node[node];
		int i;

		LWLockAcquire(&seg->lock, LW_SHARED);
		if ((seg->segment_id == 0) != (seg->binding_generation == 0)
			|| (seg->segment_id != 0 && cluster_tt_slot_segment_to_node(seg->segment_id) != node)) {
			result = CLUSTER_NORMAL_STOP_INVALID;
			segment = seg->segment_id;
			slot = -1;
			reason = "TT_ALLOCATOR_BINDING_INVALID";
		} else {
			for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
				const ClusterTTSlotAllocEntry *entry = &seg->slots[i];
				const ClusterTTSlotAllocEntry zero = { 0 };
				bool valid;

				if (seg->segment_id == 0)
					valid = memcmp(entry, &zero, sizeof(zero)) == 0;
				else if (entry->status == CTS_FREE)
					valid = entry->xid == InvalidTransactionId && entry->commit_scn == InvalidScn
							&& entry->wrap != TT_WRAP_INVALID && entry->_pad == 0;
				else
					valid = TransactionIdIsNormal(entry->xid) && entry->wrap != TT_WRAP_INVALID
							&& entry->_pad == 0 && entry->status <= CTS_ABORTED
							&& ((entry->status == CTS_COMMITTED && SCN_VALID(entry->commit_scn))
								|| (entry->status != CTS_COMMITTED
									&& entry->commit_scn == InvalidScn));
				if (!valid) {
					result = CLUSTER_NORMAL_STOP_INVALID;
					segment = seg->segment_id;
					slot = i;
					reason = "TT_ALLOCATOR_SLOT_INVALID";
					break;
				}
				if (entry->status == CTS_ACTIVE && result == CLUSTER_NORMAL_STOP_READY) {
					result = CLUSTER_NORMAL_STOP_PENDING;
					segment = seg->segment_id;
					slot = i;
					reason = "TT_ALLOCATOR_ACTIVE";
				}
			}
		}
		LWLockRelease(&seg->lock);
		if (result == CLUSTER_NORMAL_STOP_INVALID)
			break;
	}
done:
	if (segment_out != NULL)
		*segment_out = segment;
	if (slot_out != NULL)
		*slot_out = slot;
	if (reason_out != NULL)
		*reason_out = reason;
	return result;
}


/*
 * Return the per-segment allocator state, lazily initialising the
 * (segment_id, lock) fields on first use.  Caller must NOT hold the
 * lock (this function will take it briefly for init when needed).
 */
static ClusterTTSlotAllocPerSegment *cluster_tt_slot_get_or_init_capacity_body(uint32 segment_id);

static ClusterTTSlotAllocPerSegment *
cluster_tt_slot_get_or_init(uint32 segment_id)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	ClusterTTSlotAllocPerSegment *result;

	PG_TRY();
	{
		result = cluster_tt_slot_get_or_init_capacity_body(segment_id);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static ClusterTTSlotAllocPerSegment *
cluster_tt_slot_get_or_init_capacity_body(uint32 segment_id)
{
	int node_id;
	ClusterTTSlotAllocPerSegment *seg;

	if (ClusterTTSlotShm == NULL)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("cluster TT slot allocator shmem not initialised")));

	if (segment_id == 0 || segment_id > UINT16_MAX)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot: segment_id %u out of range (1, %u]", segment_id,
							   (unsigned)UINT16_MAX)));

	node_id = cluster_tt_slot_segment_to_node(segment_id);
	if (node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot: segment_id %u derives node_id %d outside [0, %d)",
							   segment_id, node_id, CLUSTER_TT_SLOT_MAX_NODES)));

	seg = &ClusterTTSlotShm->per_node[node_id];

	if (seg->segment_id == 0) {
		/*
		 * First-touch initialisation.  Take the lock so concurrent first
		 * touches on the same node race-free.  All other fields are zero
		 * by shmem init (CTS_FREE == 0, wrap == 0, xid == 0).
		 */
		LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
		if (seg->segment_id == 0) {
			Assert(seg->binding_generation == 0);
			cluster_undo_capacity_write_mark();
			seg->binding_generation = 1;
			seg->segment_id = segment_id;
		}
		LWLockRelease(&seg->lock);
	} else if (seg->segment_id != segment_id) {
		/*
		 * spec-3.4b MVP: single active segment per node.  A node that
		 * presents two distinct segment_ids would either mean the per-node
		 * range arithmetic is wrong or a future caller has expanded the
		 * design without updating this allocator.  Either way, refuse.
		 */
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cluster_tt_slot: node %d already bound to segment %u, refusing segment %u",
						node_id, seg->segment_id, segment_id),
				 errhint("spec-3.4b MVP allocates one active undo segment per node; "
						 "multi-segment-per-node support lands in a later spec.")));
	}

	return seg;
}


/*
 * tt_slot_entry_wrap_retired -- spec-3.13 D5.
 *
 *	A terminal-state entry whose wrap counter has reached TT_WRAP_MAX is
 *	retired for the remainder of this segment generation: recycling it
 *	again could not bump wrap (saturation) and would erode the ABA
 *	fail-fast guard.  Retire is shmem-only and generation-local (v0.2 ④):
 *	rollover/reuse reset wraps to 0 and the slot becomes usable again.
 *	Applies regardless of the retention GUC -- this is ABA safety, not
 *	retention policy.
 */
static inline bool
tt_slot_entry_wrap_retired(const ClusterTTSlotAllocEntry *e)
{
	return e->wrap >= TT_WRAP_MAX;
}

static inline void
tt_slot_count_wrap_retired(void)
{
	if (ClusterTTSlotShm != NULL)
		pg_atomic_fetch_add_u64(&ClusterTTSlotShm->tt_slot_wrap_retired_count, 1);
}

/*
 * tt_slot_note_gated_recycle_horizon / cluster_tt_slot_note_gated_recycle_
 * horizon -- spec-6.12i CP5 (D-i4): fold the gate horizon of a HORIZON-GATED
 * COMMITTED recycle into the monotonic max tracker (see the shmem field
 * comment).  Lock-free CAS max: callers hold different per-segment locks (or
 * the lifecycle lock, for the segment-granularity feed), so the max must be
 * its own atomic protocol.  scn_time_cmp keeps the SCN ordering discipline.
 */
static void
tt_slot_note_gated_recycle_horizon(SCN horizon)
{
	uint64 old;

	if (ClusterTTSlotShm == NULL || !cluster_undo_retention_scn_is_finite(horizon))
		return;
	old = pg_atomic_read_u64(&ClusterTTSlotShm->retention_max_recycle_horizon);
	while (!SCN_VALID((SCN)old) || scn_time_cmp(horizon, (SCN)old) > 0) {
		if (pg_atomic_compare_exchange_u64(&ClusterTTSlotShm->retention_max_recycle_horizon, &old,
										   (uint64)horizon))
			break;
	}
}

void
cluster_tt_slot_note_gated_recycle_horizon(SCN horizon)
{
	tt_slot_note_gated_recycle_horizon(horizon);
}

void
cluster_tt_slot_capture_startup_checkpoint(SCN scn, FullTransactionId next_xid)
{
	if (ClusterTTSlotShm == NULL)
		return;
	if (pg_atomic_read_u32(&ClusterTTSlotShm->startup_checkpoint_state) != 0 || !SCN_VALID(scn)
		|| scn_node_id(scn) != cluster_node_id || EpochFromFullTransactionId(next_xid) != 0
		|| !TransactionIdIsNormal(XidFromFullTransactionId(next_xid))) {
		pg_atomic_write_u32(&ClusterTTSlotShm->startup_checkpoint_state, 3);
		return;
	}
	pg_atomic_write_u64(&ClusterTTSlotShm->startup_checkpoint_scn, scn);
	pg_atomic_write_u64(&ClusterTTSlotShm->startup_checkpoint_next_xid,
						U64FromFullTransactionId(next_xid));
	pg_write_barrier();
	pg_atomic_write_u32(&ClusterTTSlotShm->startup_checkpoint_state, 1);
}

void
cluster_tt_slot_confirm_clean_start(bool clean, int startup_prepared_count)
{
	uint32 state;
	if (ClusterTTSlotShm == NULL)
		return;
	state = pg_atomic_read_u32(&ClusterTTSlotShm->startup_checkpoint_state);
	{
		uint64 absent = 0;
		FullTransactionId next_xid = ReadNextFullTransactionId();
		uint64 cutoff = FullTransactionIdIsValid(next_xid)
			? U64FromFullTransactionId(next_xid) : UINT64_MAX;

		/* Startup calls this after recovery/prepared prescan and before
		 * backend admission. Never replace this cycle boundary on later
		 * calls, even if the prepared list subsequently becomes empty. */
		(void)pg_atomic_compare_exchange_u64(&ClusterTTSlotShm->startup_cycle_next_xid,
										   &absent, cutoff);
	}
	/* Prepared transactions survive clean shutdown and may commit later.
	 * Refuse the whole startup bound before admission if any were recovered;
	 * a later empty runtime list must never undo this decision. */
	pg_atomic_write_u32(&ClusterTTSlotShm->startup_checkpoint_state,
						clean && startup_prepared_count == 0 && (state == 1 || state == 2) ? 2 : 3);
}

/* Only the origin resolver may combine this bound with a complete scan,
 * no-raw-reuse fence and explicit own CLOG terminal proof. */
SCN
cluster_tt_slot_startup_committed_bound(TransactionId xid)
{
	uint64 cutoff;
	SCN scn;
	if (ClusterTTSlotShm == NULL || !TransactionIdIsNormal(xid)
		|| pg_atomic_read_u32(&ClusterTTSlotShm->startup_checkpoint_state) != 2)
		return InvalidScn;
	pg_read_barrier();
	cutoff = pg_atomic_read_u64(&ClusterTTSlotShm->startup_checkpoint_next_xid);
	scn = pg_atomic_read_u64(&ClusterTTSlotShm->startup_checkpoint_scn);
	if (cutoff == 0 || cutoff > UINT32_MAX || xid >= cutoff
		|| pg_atomic_read_u32(&ClusterTTSlotShm->startup_checkpoint_state) != 2)
		return InvalidScn;
	return scn;
}


/*
 * tt_slot_entry_recycle_locked -- the single typed recycle transition
 * (spec-3.13 C-R1).  Caller holds seg->lock and has already decided
 * recyclability via cluster_tt_slot_recyclable / C6 bypass.
 *
 *	new_owner valid   -> COMMITTED/ABORTED becomes ACTIVE(new_owner)
 *	                     (alloc Pass-2 direct reuse path);
 *	new_owner invalid -> becomes CTS_FREE (cleaner D2-A proactive GC).
 *
 *	wrap++ happens HERE, at the recycle moment, in BOTH modes (saturate
 *	at TT_WRAP_MAX).  FREE -> ACTIVE allocation never bumps wrap, so a
 *	cleaner-mediated cycle (COMMITTED -> FREE -> ACTIVE) and a direct
 *	recycle (COMMITTED -> ACTIVE) leave byte-identical end states —
 *	the R1 anti-divergence property, unit-locked by T40.
 */
static void
tt_slot_entry_recycle_locked(ClusterTTSlotAllocEntry *e, TransactionId new_owner)
{
	cluster_undo_capacity_write_mark();
	e->xid = new_owner;
	e->status = TransactionIdIsValid(new_owner) ? CTS_ACTIVE : CTS_FREE;
	e->commit_scn = InvalidScn;
	if (e->wrap < TT_WRAP_MAX)
		e->wrap++;
}


/*
 * Allocate from one already-locked allocator generation.  The caller samples
 * the retention horizon before taking seg->lock (C17) and owns the exact
 * current-segment check.  Returning the assigned wrap from this same critical
 * section prevents a rollover from separating slot assignment from the
 * binding's ABA token capture.
 */
static uint16
cluster_tt_slot_alloc_locked(ClusterTTSlotAllocPerSegment *seg, uint32 segment_id,
							 TransactionId top_xid, bool gate_enabled, bool peer_mode, SCN horizon,
							 bool *out_retained_pressure, uint16 *out_wrap)
{
	int reusable_idx = -1;
	int free_idx = -1;
	bool retained_pressure = false;
	uint16 chosen;
	uint64 retain_skip_seen = 0; /* spec-3.12 D5 */
	int i;

	/* Pass 1: classify slots (idempotent reuse short-circuits). */
	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const ClusterTTSlotAllocEntry *e = &seg->slots[i];

		if (e->status == CTS_ACTIVE && e->xid == top_xid) {
			if (out_wrap)
				*out_wrap = e->wrap;
			return (uint16)i;
		}
		if (e->status == CTS_FREE) {
			if (free_idx < 0 && !cluster_tt_slot_is_protected(segment_id, (uint16)i))
				free_idx = i;
		} else if (e->status == CTS_COMMITTED || e->status == CTS_ABORTED) {
			/* A local ProcArray horizon cannot authorize destruction of evidence
			 * still needed by a peer snapshot or current-MX canonical proof. */
			bool recyclable
				= (peer_mode && (e->status == CTS_COMMITTED || e->status == CTS_ABORTED))
					  ? false
					  : (gate_enabled
							 ? cluster_tt_slot_recyclable(e->status, e->commit_scn, horizon)
							 : true);

			if (recyclable && tt_slot_entry_wrap_retired(e)) {
				recyclable = false;
				retained_pressure = true;
				tt_slot_count_wrap_retired();
			}

			if (recyclable) {
				if (reusable_idx < 0 && !cluster_tt_slot_is_protected(segment_id, (uint16)i))
					reusable_idx = i;
			} else {
				retained_pressure = true;
				retain_skip_seen++;
			}
		}
	}

	if (retain_skip_seen > 0 && ClusterTTSlotShm != NULL)
		pg_atomic_fetch_add_u64(&ClusterTTSlotShm->tt_slot_retain_skip_count, retain_skip_seen);

	/* Pass 2: prefer FREE over a retention-eligible recyclable slot. */
	if (free_idx >= 0) {
		ClusterTTSlotAllocEntry *e = &seg->slots[free_idx];

		cluster_undo_capacity_write_mark();
		memset(&seg->origins[free_idx], 0, sizeof(seg->origins[free_idx]));
		e->xid = top_xid;
		e->status = CTS_ACTIVE;
		e->commit_scn = InvalidScn;
		chosen = (uint16)free_idx;
	} else if (reusable_idx >= 0) {
		ClusterTTSlotAllocEntry *e = &seg->slots[reusable_idx];
		bool was_committed = (e->status == CTS_COMMITTED);

		tt_slot_entry_recycle_locked(e, top_xid);
		memset(&seg->origins[reusable_idx], 0, sizeof(seg->origins[reusable_idx]));
		chosen = (uint16)reusable_idx;

		if (was_committed && ClusterTTSlotShm != NULL) {
			pg_atomic_fetch_add_u64(&ClusterTTSlotShm->retention_recycle_count, 1);
			if (!gate_enabled || !cluster_undo_retention_scn_is_finite(horizon))
				pg_atomic_fetch_add_u64(&ClusterTTSlotShm->retention_off_recycle_count, 1);
			else
				tt_slot_note_gated_recycle_horizon(horizon);
		}
	} else {
		if (out_retained_pressure)
			*out_retained_pressure = retained_pressure;
		return INVALID_TT_SLOT_OFFSET;
	}

	if (out_wrap)
		*out_wrap = seg->slots[chosen].wrap;
	return chosen;
}


/*
 * cluster_tt_slot_alloc_ext
 *
 *	Three-tier fallback (L189 recycle policy) with the spec-3.12 retention
 *	gate layered on Pass 2:
 *	    1) reuse a slot already owned by `top_xid` (idempotent)
 *	    2) take any FREE slot
 *	    3) recycle a *retention-eligible* COMMITTED / ABORTED slot, wrap++
 *	A COMMITTED slot is retention-eligible only when commit_scn is older than
 *	the horizon
 *	(cluster_tt_slot_recyclable); single-node ABORTED is eligible (C7).  When the
 *	retention GUC is off, the gate is bypassed (spec-3.11 immediate recycle, C6).
 *	In peer mode, allocator Pass 2 never recycles COMMITTED directly: the local
 *	ProcArray horizon does not cover remote snapshots.  The cluster undo cleaner
 *	is the sole COMMITTED recycler there; it folds every required peer report
 *	into an epoch-paired cluster floor and fences each COMMITTED -> FREE mutation.
 *	Allocator Pass 1 may then consume that proven FREE slot.  In peer mode,
 *	ABORTED is also retained as canonical current-MX evidence until an exact
 *	reference-release owner exists.
 *
 *	Returns INVALID_TT_SLOT_OFFSET when no slot can be handed out.  In that
 *	case *out_retained_pressure (when non-NULL) distinguishes the two reasons:
 *	    true  -> at least one terminal slot is being kept alive by retention
 *	             (not all-ACTIVE); the caller may roll over to a new active
 *	             segment instead of failing (spec-3.12 D2b).
 *	    false -> every slot is ACTIVE (genuine in-flight concurrency limit).
 *
 *	spec-3.12 C17 lock ordering: the horizon is computed (taking ProcArrayLock
 *	SHARED) BEFORE seg->lock is acquired, so seg->lock is never held while
 *	ProcArrayLock is taken.
 */
static uint16 cluster_tt_slot_alloc_ext_capacity_body(uint32 segment_id, TransactionId top_xid,
													  bool *out_retained_pressure);

uint16
cluster_tt_slot_alloc_ext(uint32 segment_id, TransactionId top_xid, bool *out_retained_pressure)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	uint16 result;

	PG_TRY();
	{
		result
			= cluster_tt_slot_alloc_ext_capacity_body(segment_id, top_xid, out_retained_pressure);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static uint16
cluster_tt_slot_alloc_ext_capacity_body(uint32 segment_id, TransactionId top_xid,
										bool *out_retained_pressure)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool gate_enabled;
	bool peer_mode;
	SCN horizon = InvalidScn;
	uint16 result;

	if (out_retained_pressure)
		*out_retained_pressure = false;

	if (!TransactionIdIsValid(top_xid))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_alloc: top_xid must be valid")));

	/*
	 * C17: compute the retention horizon before taking seg->lock.  When the
	 * GUC is off we skip the scan entirely and bypass the gate.
	 */
	gate_enabled = cluster_undo_retention_horizon_enabled;
	peer_mode = cluster_peer_mode_enabled();
	if (gate_enabled) {
		horizon = cluster_undo_retention_horizon();
		/* spec-3.12 D5 / C16: sample the horizon gauge at the decision point. */
		if (ClusterTTSlotShm != NULL)
			pg_atomic_write_u64(&ClusterTTSlotShm->retention_horizon_scn, (uint64)horizon);
	}

	seg = cluster_tt_slot_get_or_init(segment_id);

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	result = cluster_tt_slot_alloc_locked(seg, segment_id, top_xid, gate_enabled, peer_mode,
										  horizon, out_retained_pressure, NULL);
	LWLockRelease(&seg->lock);
	return result;
}


/*
 * Allocate only if expected_segment_id is still the node's exact CURRENT
 * allocator generation.  A concurrent rollover/reuse is ordinary local
 * backpressure: report current_drift with zero mutation so the binding owner
 * can reread CURRENT.  The legacy segment-addressed API above intentionally
 * keeps its strict mismatch ERROR contract for callers that name a non-current
 * segment unexpectedly.
 */
static uint16 cluster_tt_slot_alloc_current_exact_capacity_body(
	int node_id, uint32 expected_segment_id, TransactionId top_xid, bool *out_retained_pressure,
	bool *out_current_drift, uint16 *out_wrap);

uint16
cluster_tt_slot_alloc_current_exact(int node_id, uint32 expected_segment_id, TransactionId top_xid,
									bool *out_retained_pressure, bool *out_current_drift,
									uint16 *out_wrap)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	uint16 result;

	PG_TRY();
	{
		result = cluster_tt_slot_alloc_current_exact_capacity_body(node_id, expected_segment_id,
																   top_xid, out_retained_pressure,
																   out_current_drift, out_wrap);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static uint16
cluster_tt_slot_alloc_current_exact_capacity_body(int node_id, uint32 expected_segment_id,
												  TransactionId top_xid,
												  bool *out_retained_pressure,
												  bool *out_current_drift, uint16 *out_wrap)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool gate_enabled;
	bool peer_mode;
	SCN horizon = InvalidScn;
	uint16 result;

	if (out_retained_pressure)
		*out_retained_pressure = false;
	if (out_current_drift)
		*out_current_drift = false;
	if (out_wrap)
		*out_wrap = TT_WRAP_INVALID;

	if (ClusterTTSlotShm == NULL)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("cluster TT slot allocator shmem not initialised")));
	if (node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES || expected_segment_id == 0
		|| expected_segment_id > UINT16_MAX
		|| cluster_tt_slot_segment_to_node(expected_segment_id) != node_id)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("cluster_tt_slot_alloc_current_exact: invalid node/segment identity")));
	if (!TransactionIdIsValid(top_xid))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_alloc_current_exact: top_xid must be valid")));

	gate_enabled = cluster_undo_retention_horizon_enabled;
	peer_mode = cluster_peer_mode_enabled();
	if (gate_enabled) {
		horizon = cluster_undo_retention_horizon();
		pg_atomic_write_u64(&ClusterTTSlotShm->retention_horizon_scn, (uint64)horizon);
	}

	seg = &ClusterTTSlotShm->per_node[node_id];
	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	/* Only the serialized fresh-segment publisher may initialize CURRENT.
	 * A zero shared-memory array says nothing about a preexisting disk TT. */
	if (seg->segment_id != expected_segment_id) {
		if (out_current_drift)
			*out_current_drift = true;
		LWLockRelease(&seg->lock);
		return INVALID_TT_SLOT_OFFSET;
	}

	result = cluster_tt_slot_alloc_locked(seg, expected_segment_id, top_xid, gate_enabled,
										  peer_mode, horizon, out_retained_pressure, out_wrap);
	LWLockRelease(&seg->lock);
	return result;
}


/*
 * cluster_tt_slot_gc_current_pass -- spec-3.13 D2-A.
 *
 *	Proactively recycle retention-eligible COMMITTED/ABORTED entries of
 *	this node's CURRENT allocator segment to CTS_FREE, so the alloc fast
 *	path finds FREE slots (Pass 1) instead of paying the Pass-2 horizon
 *	gate.  Rolled-away segments have no shmem allocator state — their
 *	durable headers are covered by the read-only scan pass (D2-B).
 *
 *	Caller computed `horizon` BEFORE any seg->lock (C17) and only calls
 *	with the retention gate enabled: with the GUC off, alloc Pass-2
 *	already recycles immediately (C6) and there is nothing to pre-free.
 *
 *	Peer-mode ABORTED entries are canonical current-MX evidence and are skipped
 *	until an exact release owner exists.  CTS_ACTIVE entries here are live
 *	in-flight transactions (this is the
 *	current segment), NOT crash residue — they are simply skipped and
 *	NOT counted as stale (HC6 stale accounting is durable-side only).
 */
static bool cluster_tt_slot_gc_current_pass_capacity_body(SCN horizon, uint64 expected_epoch,
														  ClusterUndoCleanerPassStats *stats);

bool
cluster_tt_slot_gc_current_pass(SCN horizon, uint64 expected_epoch,
								ClusterUndoCleanerPassStats *stats)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	bool result;

	PG_TRY();
	{
		result = cluster_tt_slot_gc_current_pass_capacity_body(horizon, expected_epoch, stats);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	/* A binding change can end the scan without another slot mutation.
	 * The cleaner may use this floor for old segments only in its original epoch. */
	return result && !cluster_undo_horizon_epoch_fence_tripped(expected_epoch);
}

static bool
cluster_tt_slot_gc_current_pass_capacity_body(SCN horizon, uint64 expected_epoch,
											  ClusterUndoCleanerPassStats *stats)
{
	uint32 segment_id;
	ClusterTTSlotAllocPerSegment *seg;
	uint32 gcd = 0;
	bool fence_ok = true;
	bool peer_mode;
	int i;

	Assert(stats != NULL);

	if (ClusterTTSlotShm == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		return true;

	segment_id = cluster_tt_slot_current_segment(cluster_node_id);
	if (segment_id == 0)
		return true; /* no binding yet this incarnation */

	seg = &ClusterTTSlotShm->per_node[cluster_node_id];
	peer_mode = cluster_peer_mode_enabled();

	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		ClusterTTSlotAllocEntry candidate;
		uint64 binding_generation;
		uint8 terminal_status;
		bool recyclable;

		/* Phase 1: freeze one exact allocator candidate and release the lock
		 * before any canonical block-0/current sampling. */
		LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
		if (seg->segment_id != segment_id) {
			LWLockRelease(&seg->lock);
			break;
		}
		candidate = seg->slots[i];
		binding_generation = seg->binding_generation;
		LWLockRelease(&seg->lock);

		if (candidate.status != CTS_COMMITTED && candidate.status != CTS_ABORTED)
			continue;
		if (tt_slot_entry_wrap_retired(&candidate)) {
			tt_slot_count_wrap_retired();
			stats->slots_wrap_retired++;
			continue; /* D5: ABA guard exhausted; wait for rollover/reuse */
		}

		/* Phase 2: evaluate the horizon and, in peer mode, sample the sole
		 * durable release authority with no allocator lock held.  The current
		 * 8.4D floor is inclusive; ABORTED has no invented SCN horizon. */
		if (peer_mode) {
			recyclable = candidate.status == CTS_ABORTED
							 ? candidate.commit_scn == InvalidScn
							 : cluster_undo_retention_scn_is_finite(candidate.commit_scn)
								   && cluster_undo_retention_scn_is_finite(horizon)
								   && scn_time_cmp(candidate.commit_scn, horizon) <= 0;
			terminal_status = candidate.status == CTS_COMMITTED ? (uint8)TT_SLOT_COMMITTED
																: (uint8)TT_SLOT_ABORTED;
			if (recyclable)
				recyclable = cluster_ctrc_terminal_release_sample_exact(
					segment_id, (uint16)i, candidate.xid, candidate.wrap, terminal_status,
					candidate.commit_scn, expected_epoch);
		} else
			recyclable
				= cluster_tt_slot_recyclable(candidate.status, candidate.commit_scn, horizon);

		/*
		 * spec-5.22e F-D2 epoch fence: re-verify the reconfig epoch before
		 * every slot FREE.  A mid-pass epoch bump voids the folded floor's
		 * member coverage -- abort the pass even if the sampler rejected
		 * this particular slot because it observed the same epoch change.
		 */
		if (cluster_undo_horizon_epoch_fence_tripped(expected_epoch)) {
			fence_ok = false;
			break;
		}
		if (!recyclable)
			continue;

		/* Phase 3: accept only the unchanged entry under the unchanged
		 * binding generation.  This is the mutation point and therefore the
		 * final folded-epoch fence is repeated while the candidate is owned. */
		LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
		if (seg->segment_id != segment_id || seg->binding_generation != binding_generation
			|| memcmp(&seg->slots[i], &candidate, sizeof(candidate)) != 0
			|| cluster_tt_slot_is_protected(segment_id, (uint16)i)) {
			LWLockRelease(&seg->lock);
			continue;
		}
		if (cluster_undo_horizon_epoch_fence_tripped(expected_epoch)) {
			LWLockRelease(&seg->lock);
			fence_ok = false;
			break;
		}

		if (candidate.status == CTS_COMMITTED && ClusterTTSlotShm != NULL) {
			pg_atomic_fetch_add_u64(&ClusterTTSlotShm->retention_recycle_count, 1);
			/* Only a finite gated recycle can contribute to the current cycle's
			 * bound. Account for an ungated removal separately. */
			if (!cluster_undo_retention_scn_is_finite(horizon))
				pg_atomic_fetch_add_u64(&ClusterTTSlotShm->retention_off_recycle_count, 1);
			else
				tt_slot_note_gated_recycle_horizon(horizon); /* spec-6.12i CP5 */
		}
		tt_slot_entry_recycle_locked(&seg->slots[i], InvalidTransactionId);
		memset(&seg->origins[i], 0, sizeof(seg->origins[i]));
		if (peer_mode)
			cluster_ctrc_stat_bump(CTRC_STAT_L12_RECYCLE);
		LWLockRelease(&seg->lock);
		gcd++;
	}

	stats->shmem_tt_slots_gcd += gcd;
	stats->segments_scanned++;
	return fence_ok;
}


/*
 * cluster_tt_slot_alloc
 *
 *	Back-compat 2-arg wrapper (drops the retained-pressure signal).  See
 *	cluster_tt_slot_alloc_ext for the contract.
 */
uint16
cluster_tt_slot_alloc(uint32 segment_id, TransactionId top_xid)
{
	return cluster_tt_slot_alloc_ext(segment_id, top_xid, NULL);
}


/*
 * cluster_tt_slot_free
 *
 *	Mark slot as FREE.  Called from end-of-xact path (commit + abort).
 *	Idempotent: freeing an already-FREE slot is a no-op (defensive
 *	against double-callback in xact cleanup).
 */
static void cluster_tt_slot_free_capacity_body(uint32 segment_id, uint16 slot_offset);

void
cluster_tt_slot_free(uint32 segment_id, uint16 slot_offset)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_free_capacity_body(segment_id, slot_offset);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_free_capacity_body(uint32 segment_id, uint16 slot_offset)
{
	ClusterTTSlotAllocPerSegment *seg;
	ClusterTTSlotAllocEntry *e;

	if (slot_offset >= TT_SLOTS_PER_SEGMENT)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_free: slot_offset %u out of range [0, %d)",
							   slot_offset, TT_SLOTS_PER_SEGMENT)));

	seg = cluster_tt_slot_get_or_init(segment_id);

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	e = &seg->slots[slot_offset];
	cluster_undo_capacity_write_mark();
	memset(&seg->origins[slot_offset], 0, sizeof(seg->origins[slot_offset]));
	e->status = CTS_FREE;
	e->xid = InvalidTransactionId;
	e->commit_scn = InvalidScn;
	/* wrap is preserved across FREE → next ACTIVE; only recycle bumps it */
	LWLockRelease(&seg->lock);
}


/*
 * cluster_tt_slot_pernode_structural -- return the per-node allocator that owns
 * `segment_id`, validating only that segment_id is structurally in range.
 * Unlike cluster_tt_slot_get_or_init it does NOT enforce the node's current
 * binding, so end-of-xact mark transitions can no-op on a segment the node has
 * since rolled away from (spec-3.12 D2b): that segment's retention is tracked
 * durably (segment header), not in this shmem allocator.  Caller must check
 * seg->segment_id == segment_id under the lock to detect the stale case.
 */
static ClusterTTSlotAllocPerSegment *
cluster_tt_slot_pernode_structural(uint32 segment_id, const char *fn)
{
	int node_id;

	if (ClusterTTSlotShm == NULL)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("cluster TT slot allocator shmem not initialised")));
	if (segment_id == 0 || segment_id > UINT16_MAX)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("%s: segment_id %u out of range (1, %u]", fn, segment_id,
							   (unsigned)UINT16_MAX)));
	node_id = cluster_tt_slot_segment_to_node(segment_id);
	if (node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("%s: segment_id %u derives node_id %d outside [0, %d)", fn,
							   segment_id, node_id, CLUSTER_TT_SLOT_MAX_NODES)));

	return &ClusterTTSlotShm->per_node[node_id];
}


/*
 * cluster_tt_slot_mark_committed -- spec-3.12 D2.
 *
 *	ACTIVE -> COMMITTED, retaining owner xid + wrap + commit_scn.  The slot is
 *	NOT freed at commit (unlike the spec-3.4b MVP); the retention gate in
 *	cluster_tt_slot_alloc keeps it (and therefore the durable segment-header TT
 *	slot at this offset) addressable until commit_scn drops below the horizon.
 *	Defensive: only an ACTIVE slot with the bound xid and wrap transitions, so
 *	a double end-of-xact callback (or a slot recycled by a later xact) is a
 *	no-op rather than corrupting another owner's retention state.
 *
 *	spec-3.12 D2b: if the node has rolled this segment away (seg->segment_id no
 *	longer matches), this is a no-op -- the old segment's commit_scn is already
 *	durable in its header and its retention is tracked at segment granularity.
 */
static void cluster_tt_slot_mark_committed_capacity_body(uint32 segment_id, uint16 slot_offset,
														 TransactionId xid, uint16 expected_wrap,
														 SCN commit_scn);

void
cluster_tt_slot_mark_committed(uint32 segment_id, uint16 slot_offset, TransactionId xid,
							   uint16 expected_wrap, SCN commit_scn)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_mark_committed_capacity_body(segment_id, slot_offset, xid, expected_wrap,
													 commit_scn);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_mark_committed_capacity_body(uint32 segment_id, uint16 slot_offset,
											 TransactionId xid, uint16 expected_wrap,
											 SCN commit_scn)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool transitioned = false;

	if (slot_offset >= TT_SLOTS_PER_SEGMENT)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("cluster_tt_slot_mark_committed: slot_offset %u out of range [0, %d)",
						slot_offset, TT_SLOTS_PER_SEGMENT)));

	/*
	 * rule 8.A: a COMMITTED slot without a real commit_scn would be retained
	 * forever (the gate cannot prove it recyclable) and could stall the
	 * horizon.  Commit always advances the SCN first, so this must hold.
	 */
	Assert(SCN_VALID(commit_scn));

	seg = cluster_tt_slot_pernode_structural(segment_id, "cluster_tt_slot_mark_committed");

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	if (seg->segment_id == segment_id) {
		ClusterTTSlotAllocEntry *e = &seg->slots[slot_offset];

		if (expected_wrap != TT_WRAP_INVALID && e->status == CTS_ACTIVE && e->xid == xid
			&& e->wrap == expected_wrap) {
			cluster_undo_capacity_write_mark();
			e->status = CTS_COMMITTED;
			e->commit_scn = commit_scn;
			transitioned = true;
			/* keep xid + wrap so the durable header slot stays addressable. */
		}
	}
	LWLockRelease(&seg->lock);
	if (transitioned)
		cluster_undo_cleaner_wakeup();
}


/*
 * cluster_tt_slot_mark_aborted -- spec-3.12 D2 / C7.
 *
 *	ACTIVE -> ABORTED.  commit_scn is cleared.  Single-node C7 may recycle it
 *	immediately; peer mode retains the physical slot as canonical current-MX
 *	evidence until an exact release owner exists.  Same defensive xid/wrap
 *	ownership + rolled-away (D2b) guards as mark_committed.
 */
static void cluster_tt_slot_mark_aborted_capacity_body(uint32 segment_id, uint16 slot_offset,
													   TransactionId xid, uint16 expected_wrap);

void
cluster_tt_slot_mark_aborted(uint32 segment_id, uint16 slot_offset, TransactionId xid,
							 uint16 expected_wrap)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_mark_aborted_capacity_body(segment_id, slot_offset, xid, expected_wrap);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_mark_aborted_capacity_body(uint32 segment_id, uint16 slot_offset, TransactionId xid,
										   uint16 expected_wrap)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool transitioned = false;

	if (slot_offset >= TT_SLOTS_PER_SEGMENT)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_mark_aborted: slot_offset %u out of range [0, %d)",
							   slot_offset, TT_SLOTS_PER_SEGMENT)));

	seg = cluster_tt_slot_pernode_structural(segment_id, "cluster_tt_slot_mark_aborted");

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	if (seg->segment_id == segment_id) {
		ClusterTTSlotAllocEntry *e = &seg->slots[slot_offset];

		if (expected_wrap != TT_WRAP_INVALID && e->status == CTS_ACTIVE && e->xid == xid
			&& e->wrap == expected_wrap) {
			cluster_undo_capacity_write_mark();
			e->status = CTS_ABORTED;
			e->commit_scn = InvalidScn;
			transitioned = true;
		}
	}
	LWLockRelease(&seg->lock);
	if (transitioned)
		cluster_undo_cleaner_wakeup();
}


/*
 * cluster_tt_slot_current_segment -- spec-3.12 D2b.
 *
 *	Return the segment_id the node's TT-slot allocator is currently bound to,
 *	or 0 if the node has never bound one.  The binding path uses this to keep
 *	allocating on the active segment after a rollover (rather than re-deriving
 *	the fixed spec-3.4b id).  Read under the SHARED lock so it can't tear
 *	against a concurrent rollover.
 */
uint32
cluster_tt_slot_current_segment(int node_id)
{
	ClusterTTSlotAllocPerSegment *seg;
	uint32 segment_id;

	if (ClusterTTSlotShm == NULL || node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		return 0;

	seg = &ClusterTTSlotShm->per_node[node_id];
	LWLockAcquire(&seg->lock, LW_SHARED);
	segment_id = seg->segment_id;
	LWLockRelease(&seg->lock);
	return segment_id;
}


/* No lazy bind, current acquisition or I/O for this optional source. */
static ClusterTTSlotAllocPerSegment *
tt_slot_origin_segment(const ClusterCtrcTxnKeyV1 *key)
{
	if (ClusterTTSlotShm == NULL || key == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_TT_SLOT_MAX_NODES
		|| key->format_version != CLUSTER_CTRC_FORMAT_VERSION
		|| key->origin_node_id != cluster_node_id || key->owner_instance != cluster_node_id + 1
		|| key->segment_id == 0 || key->segment_id > UINT16_MAX
		|| cluster_tt_slot_segment_to_node(key->segment_id) != cluster_node_id
		|| key->segment_generation == UINT32_MAX
		|| key->slot_offset >= TT_SLOTS_PER_SEGMENT || key->slot_wrap == TT_WRAP_INVALID
		|| !TransactionIdIsNormal(key->xid))
		return NULL;
	return &ClusterTTSlotShm->per_node[cluster_node_id];
}

/* The successful original ACTIVE publisher hands off an already protected
 * reservation.  Sample the original source before taking the allocator lock:
 * no origin/allocator lock nesting and no new mutation/retention authority. */
static bool cluster_tt_slot_origin_identity_retain_capacity_body(
	const ClusterCtrcOriginReservation *reservation);

bool
cluster_tt_slot_origin_identity_retain(const ClusterCtrcOriginReservation *reservation)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	bool result;

	PG_TRY();
	{
		result = cluster_tt_slot_origin_identity_retain_capacity_body(reservation);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static bool
cluster_tt_slot_origin_identity_retain_capacity_body(
	const ClusterCtrcOriginReservation *reservation)
{
	ClusterTTSlotAllocPerSegment *seg;
	ClusterTTSlotOriginIdentity *identity;
	const ClusterTTSlotAllocEntry *entry;
	FullTransactionId full;
	bool retained = false;

	if (reservation == NULL || !reservation->valid
		|| reservation->kind != CTRC_ORIGIN_RESERVATION_PENDING_OWNED
		|| reservation->reservation_generation == 0
		|| reservation->reservation_generation == UINT64_MAX
		|| (seg = tt_slot_origin_segment(&reservation->key)) == NULL
		|| !FullTransactionIdIsNormal(reservation->original_full_xid)
		|| U64FromFullTransactionId(reservation->original_full_xid) == UINT64_MAX
		|| !cluster_ctrc_origin_original_full_xid_shared(&reservation->key, &full)
		|| !FullTransactionIdEquals(full, reservation->original_full_xid)
		|| XidFromFullTransactionId(full) != reservation->key.xid)
		return false;

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	entry = &seg->slots[reservation->key.slot_offset];
	identity = &seg->origins[reservation->key.slot_offset];
	if (seg->segment_id == reservation->key.segment_id && seg->binding_generation != 0
		&& seg->binding_generation != UINT64_MAX && entry->status == CTS_ACTIVE
		&& entry->commit_scn == InvalidScn && entry->xid == reservation->key.xid
		&& entry->wrap == reservation->key.slot_wrap) {
		if (identity->binding_generation == 0) {
			cluster_undo_capacity_write_mark();
			identity->key = reservation->key;
			identity->original_full_xid = full;
			identity->binding_generation = seg->binding_generation;
			retained = true;
		} else
			retained = identity->binding_generation == seg->binding_generation
					   && memcmp(&identity->key, &reservation->key, sizeof(identity->key)) == 0
					   && FullTransactionIdEquals(identity->original_full_xid, full);
	}
	LWLockRelease(&seg->lock);
	return retained;
}

/* Caller validated the key's local scope and holds this allocator's lock. */
static bool
tt_slot_origin_identity_valid_locked(const ClusterTTSlotAllocPerSegment *seg,
									 const ClusterCtrcTxnKeyV1 *key)
{
	const ClusterTTSlotAllocEntry *entry = &seg->slots[key->slot_offset];
	const ClusterTTSlotOriginIdentity *identity = &seg->origins[key->slot_offset];

	return seg->segment_id == key->segment_id && seg->binding_generation != 0
		   && seg->binding_generation != UINT64_MAX
		   && identity->binding_generation == seg->binding_generation
		   && memcmp(&identity->key, key, sizeof(*key)) == 0 && entry->xid == key->xid
		   && entry->wrap == key->slot_wrap && entry->_pad == 0
		   && ((entry->status == CTS_COMMITTED && SCN_VALID(entry->commit_scn))
			   || ((entry->status == CTS_ACTIVE || entry->status == CTS_ABORTED)
				   && entry->commit_scn == InvalidScn))
		   && FullTransactionIdIsNormal(identity->original_full_xid)
		   && U64FromFullTransactionId(identity->original_full_xid) != UINT64_MAX
		   && XidFromFullTransactionId(identity->original_full_xid) == key->xid;
}

/* A copy is not a verdict.  The canonical reader still owns TT/CLOG evidence
 * and all original generation/admission/page fences.  Rolled-away/unknown
 * bindings stay unavailable; COMMIT/ABORT alone preserve the original source. */
bool
cluster_tt_slot_origin_identity_read(const ClusterCtrcTxnKeyV1 *key, FullTransactionId *out)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool valid;

	if (out == NULL)
		return false;
	*out = InvalidFullTransactionId;
	if ((seg = tt_slot_origin_segment(key)) == NULL)
		return false;
	LWLockAcquire(&seg->lock, LW_SHARED);
	valid = tt_slot_origin_identity_valid_locked(seg, key);
	if (valid)
		*out = seg->origins[key->slot_offset].original_full_xid;
	LWLockRelease(&seg->lock);
	return valid;
}

/* Discover an original terminal identity after its origin row was retired.
 * Only the original slot owner publishes/retires this provenance. No lock
 * nesting, initialization, canonical read or allocator mutation occurs here. */
bool
cluster_tt_slot_current_origin_snapshot(uint32 segment_id, uint16 slot_offset,
										ClusterCtrcTxnKeyV1 *key, ClusterTTSlotCurrentOwner *owner,
										uint64 *binding_generation)
{
	ClusterTTSlotAllocPerSegment *seg;
	const ClusterTTSlotAllocEntry *entry;
	const ClusterTTSlotOriginIdentity *identity;
	bool valid = false;

	if (key != NULL)
		memset(key, 0, sizeof(*key));
	if (owner != NULL)
		memset(owner, 0, sizeof(*owner));
	if (binding_generation != NULL)
		*binding_generation = 0;
	if (key == NULL || owner == NULL || binding_generation == NULL || ClusterTTSlotShm == NULL
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_TT_SLOT_MAX_NODES || segment_id == 0
		|| segment_id > UINT16_MAX || cluster_tt_slot_segment_to_node(segment_id) != cluster_node_id
		|| slot_offset >= TT_SLOTS_PER_SEGMENT)
		return false;
	seg = &ClusterTTSlotShm->per_node[cluster_node_id];
	LWLockAcquire(&seg->lock, LW_SHARED);
	entry = &seg->slots[slot_offset];
	identity = &seg->origins[slot_offset];
	if (seg->segment_id == segment_id && identity->key.slot_offset == slot_offset
		&& (entry->status == CTS_COMMITTED || entry->status == CTS_ABORTED)
		&& !tt_slot_entry_wrap_retired(entry) && tt_slot_origin_segment(&identity->key) == seg
		&& tt_slot_origin_identity_valid_locked(seg, &identity->key)) {
		*key = identity->key;
		owner->segment_id = segment_id;
		owner->slot_offset = slot_offset;
		owner->xid = entry->xid;
		owner->wrap = entry->wrap;
		owner->status = entry->status;
		owner->commit_scn = entry->commit_scn;
		*binding_generation = seg->binding_generation;
		valid = true;
	}
	LWLockRelease(&seg->lock);
	return valid;
}

/*
 * cluster_tt_slot_current_owner_by_xid
 *
 *	Return one exact owner snapshot from the allocator's current segment.
 *	This is a bounded shmem read (48 slots under one SHARED lock): it neither
 *	initialises an allocator binding nor consults durable TT storage.  A
 *	duplicate xid or an internally inconsistent status/commit tuple is not a
 *	canonical owner and therefore fails closed with a zeroed result.
 */
bool
cluster_tt_slot_current_owner_by_xid(int node_id, TransactionId xid, ClusterTTSlotCurrentOwner *out)
{
	ClusterTTSlotAllocPerSegment *seg;
	ClusterTTSlotCurrentOwner found;
	bool have_owner = false;
	bool valid = true;
	int i;

	if (out == NULL)
		return false;
	memset(out, 0, sizeof(*out));
	if (ClusterTTSlotShm == NULL || node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES
		|| !TransactionIdIsNormal(xid))
		return false;

	memset(&found, 0, sizeof(found));
	seg = &ClusterTTSlotShm->per_node[node_id];
	LWLockAcquire(&seg->lock, LW_SHARED);
	if (seg->segment_id == 0) {
		LWLockRelease(&seg->lock);
		return false;
	}

	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const ClusterTTSlotAllocEntry *entry = &seg->slots[i];

		if (entry->status == CTS_FREE || entry->xid != xid)
			continue;
		if (have_owner) {
			valid = false;
			break;
		}
		if ((entry->status == CTS_COMMITTED && !SCN_VALID(entry->commit_scn))
			|| ((entry->status == CTS_ACTIVE || entry->status == CTS_ABORTED)
				&& entry->commit_scn != InvalidScn)
			|| (entry->status != CTS_ACTIVE && entry->status != CTS_COMMITTED
				&& entry->status != CTS_ABORTED)) {
			valid = false;
			break;
		}

		found.segment_id = seg->segment_id;
		found.xid = entry->xid;
		found.commit_scn = entry->commit_scn;
		found.slot_offset = (uint16)i;
		found.wrap = entry->wrap;
		found.status = entry->status;
		have_owner = true;
	}
	LWLockRelease(&seg->lock);

	if (!valid || !have_owner)
		return false;
	*out = found;
	return true;
}

/*
 * cluster_tt_slot_current_snapshot -- Copy one complete allocator observation.
 * Inputs: local node and caller-owned output. Returns false without changing
 * output when unavailable. Side Effects: one bounded original SHARED lock;
 * no allocation, initialization, status proof or grant of slot ownership.
 */
bool
cluster_tt_slot_current_snapshot(int node_id, ClusterTTSlotCurrentSnapshot *out)
{
	ClusterTTSlotAllocPerSegment *seg;
	ClusterTTSlotCurrentSnapshot snapshot;

	if (out == NULL || ClusterTTSlotShm == NULL || node_id < 0
		|| node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		return false;
	memset(&snapshot, 0, sizeof(snapshot));
	seg = &ClusterTTSlotShm->per_node[node_id];
	LWLockAcquire(&seg->lock, LW_SHARED);
	snapshot.segment_id = seg->segment_id;
	snapshot.binding_generation = seg->binding_generation;
	for (unsigned i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		snapshot.slots[i].segment_id = seg->segment_id;
		snapshot.slots[i].xid = seg->slots[i].xid;
		snapshot.slots[i].slot_offset = i;
		snapshot.slots[i].wrap = seg->slots[i].wrap;
		snapshot.slots[i].status = seg->slots[i].status;
		snapshot.slots[i].commit_scn = seg->slots[i].commit_scn;
	}
	LWLockRelease(&seg->lock);
	*out = snapshot;
	return true;
}


/*
 * cluster_tt_slot_rollover -- spec-3.12 D2b.
 *
 *	Rebind the node's TT-slot allocator to `new_segment_id` and reset its 48
 *	slots to FREE (the new segment's on-disk header is fresh, so wrap restarts
 *	at 0).  The previous segment's retained COMMITTED slots are abandoned at the
 *	shmem-allocator level: their commit_scn is already durable in that segment's
 *	header and their retention is now tracked at segment granularity (no offset
 *	on the old segment is ever reused, so its durable TT slots stay resolvable
 *	by-xid).  Caller MUST serialize rollovers with lifecycle_lock (C17:
 *	lifecycle_lock is held here, then seg->lock; never the reverse).
 *
 *	spec-3.12 D3: *out_old_had_active (when non-NULL) reports whether the old
 *	segment still had any CTS_ACTIVE (in-flight) slot at reset time.  If false,
 *	the old segment is drained and the caller may transition it to
 *	SEGMENT_COMMITTED for retention reclaim (spec-3.13).
 */
static void cluster_tt_slot_rollover_capacity_body(int node_id, uint32 new_segment_id,
												   bool *out_old_had_active);

void
cluster_tt_slot_rollover(int node_id, uint32 new_segment_id, bool *out_old_had_active)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_rollover_capacity_body(node_id, new_segment_id, out_old_had_active);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_rollover_capacity_body(int node_id, uint32 new_segment_id, bool *out_old_had_active)
{
	ClusterTTSlotAllocPerSegment *seg;
	bool old_had_active = false;
	int i;

	if (out_old_had_active != NULL)
		*out_old_had_active = false;

	if (ClusterTTSlotShm == NULL)
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("cluster TT slot allocator shmem not initialised")));
	if (node_id < 0 || node_id >= CLUSTER_TT_SLOT_MAX_NODES)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_rollover: node_id %d outside [0, %d)", node_id,
							   CLUSTER_TT_SLOT_MAX_NODES)));
	if (new_segment_id == 0 || new_segment_id > UINT16_MAX)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_rollover: segment_id %u out of range (1, %u]",
							   new_segment_id, (unsigned)UINT16_MAX)));
	if (cluster_tt_slot_segment_to_node(new_segment_id) != node_id)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_rollover: segment_id %u does not belong to node %d",
							   new_segment_id, node_id)));

	seg = &ClusterTTSlotShm->per_node[node_id];
	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	if (seg->binding_generation == UINT64_MAX) {
		LWLockRelease(&seg->lock);
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						errmsg("cluster_tt_slot_rollover: binding generation exhausted for node %d",
							   node_id)));
	}
	for (i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		if (seg->slots[i].status == CTS_ACTIVE) {
			old_had_active = true;
			break;
		}
	}
	cluster_undo_capacity_write_mark();
	seg->binding_generation++;
	seg->segment_id = new_segment_id;
	memset(seg->slots, 0, sizeof(seg->slots)); /* all CTS_FREE, wrap 0, commit_scn 0 */
	/* The previous canonical header and its xid entries belong to the physical
	 * segment. Rebinding this allocator does not change those bytes. */
	memset(seg->origins, 0, sizeof(seg->origins));
	LWLockRelease(&seg->lock);

	if (out_old_had_active != NULL)
		*out_old_had_active = old_had_active;
}


/*
 * cluster_tt_slot_get_wrap
 *
 *	Return the current wrap counter.  SHARED lock since this is a pure
 *	read.
 */
uint16
cluster_tt_slot_get_wrap(uint32 segment_id, uint16 slot_offset)
{
	ClusterTTSlotAllocPerSegment *seg;
	uint16 wrap;

	if (slot_offset >= TT_SLOTS_PER_SEGMENT)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_get_wrap: slot_offset %u out of range [0, %d)",
							   slot_offset, TT_SLOTS_PER_SEGMENT)));

	seg = cluster_tt_slot_get_or_init(segment_id);

	LWLockAcquire(&seg->lock, LW_SHARED);
	wrap = seg->slots[slot_offset].wrap;
	LWLockRelease(&seg->lock);

	return wrap;
}


/* The owner retains its canonical serialization and file qualification.
 * Only the copy, its dirty state and sequence are protected by this lock.
 * A missing image never authorizes a transaction outcome. */
static int
inventory_segment_index(uint32 segment_id)
{
	if (TTInventory == NULL || cluster_node_id < 0 || cluster_node_id >= CLUSTER_TT_SLOT_MAX_NODES
		|| segment_id == 0 || cluster_tt_slot_segment_to_node(segment_id) != cluster_node_id)
		return -1;
	return (segment_id - 1) % CLUSTER_UNDO_SEGS_PER_INSTANCE;
}

static bool
inventory_same_cycle(int64 startup_time, uint64 cycle)
{
	return startup_time > 0 && startup_time == PgStartTime && cycle <= UINT32_MAX
		   && TransactionIdIsNormal((TransactionId)cycle)
		   && cycle == pg_atomic_read_u64(&ClusterTTSlotShm->startup_cycle_next_xid);
}

/* PGRD resolves a distinct root_id for every file. The xid census spans
 * all files in the local owner's shared namespace; an individual image
 * additionally requires the exact file slot. Use the descriptor producer's
 * checked arithmetic for both identities. */
static uint64
inventory_scope_namespace(const ClusterTTInventoryScope *scope, uint64 *first_file_id)
{
	uint64 namespace_id;
	uint64 first;
	uint32 first_slot;

	if (TTInventory == NULL || scope == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_TT_SLOT_MAX_NODES
		|| scope->owner_instance != cluster_node_id + 1
		|| !inventory_same_cycle(scope->startup_time, scope->cycle)
		|| scope->root.intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED
		|| !cluster_undo_root_namespace_id(scope->root.root_generation, 0, &namespace_id)
		|| !cluster_undo_root_file_slot(scope->owner_instance, 0, &first_slot)
		|| !cluster_undo_root_id(namespace_id, first_slot, &first) || scope->root.root_id < first
		|| scope->root.root_id - first >= CLUSTER_UNDO_SEGS_PER_INSTANCE)
		return 0;
	if (first_file_id != NULL)
		*first_file_id = first;
	return namespace_id;
}

bool
cluster_tt_inventory_local_scope(const ClusterUndoBlock0ResolvedRoot *root,
								 ClusterTTInventoryScope *scope)
{
	ClusterTTInventoryScope observed = { 0 };

	if (scope == NULL)
		return false;
	if (TTInventory != NULL && root != NULL) {
		observed.root = *root;
		observed.owner_instance = cluster_node_id + 1;
		observed.startup_time = PgStartTime;
		observed.cycle = pg_atomic_read_u64(&ClusterTTSlotShm->startup_cycle_next_xid);
		if (inventory_scope_namespace(&observed, NULL) != 0) {
			*scope = observed;
			return true;
		}
	}
	memset(scope, 0, sizeof(*scope));
	return false;
}

static uint64
inventory_address_namespace(const ClusterTTInventoryScope *scope, uint32 segment_id)
{
	uint64 first;
	uint64 namespace_id = inventory_scope_namespace(scope, &first);
	int index = inventory_segment_index(segment_id);

	if (namespace_id == 0 || index < 0 || scope->root.root_id - first != (uint32)index)
		return 0;
	return namespace_id;
}

static uint64
inventory_key_address_namespace(const ClusterTTInventoryImageKey *key)
{
	if (key == NULL || !key->generation.known || key->generation.value == UINT32_MAX)
		return 0;
	return inventory_address_namespace(&key->scope, key->segment_id);
}

static uint64
inventory_key_namespace(const ClusterTTInventoryImageKey *key)
{
	if (key == NULL || !key->file.exists || key->file.size != UNDO_SEGMENT_SIZE_BYTES)
		return 0;
	return inventory_key_address_namespace(key);
}

/* Compare logical identities field by field; the structs may have padding. */
static bool
inventory_same_generation(const ClusterTTInventoryImageKey *a, const ClusterTTInventoryImageKey *b)
{
	return a->segment_id == b->segment_id && a->scope.startup_time == b->scope.startup_time
		   && a->scope.cycle == b->scope.cycle && a->scope.owner_instance == b->scope.owner_instance
		   && a->scope.root.root_id == b->scope.root.root_id
		   && a->scope.root.root_generation == b->scope.root.root_generation
		   && a->generation.value == b->generation.value;
}

static bool
inventory_same_key(const ClusterTTInventoryImageKey *a, const ClusterTTInventoryImageKey *b)
{
	return inventory_same_generation(a, b) && a->file.device == b->file.device
		   && a->file.inode == b->file.inode;
}

/* Select the physical layout before reading the generation or indexing slots.
 * Return a stride only after validating the entire immutable page. */
static uint8
inventory_image_stride(const ClusterTTInventoryImageKey *key, const PGAlignedBlock *image)
{
#ifdef USE_PGRAC_CLUSTER
	const UndoSegmentHeaderDataV2 *v2;

	if (image == NULL
		|| cluster_undo_segment_header_integrity(image->data) != CLUSTER_UNDO_HEADER_VALID)
		return 0;
	if (UndoSegmentHeader_identity_matches(image->data, key->segment_id,
										   key->scope.owner_instance)) {
		const UndoSegmentHeaderData *header = (const UndoSegmentHeaderData *)image->data;

		if (header->wrap_count != key->generation.value)
			return 0;
		for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
			if (header->tt_slots[i].status > TT_SLOT_RECYCLABLE
				|| (header->tt_slots[i].flags & ~TT_SLOT_FLAGS_KNOWN) != 0)
				return 0;
		}
		return sizeof(TTSlot);
	}
	if (!UndoSegmentHeaderV2_identity_matches(image->data, BLCKSZ, key->segment_id,
											  key->scope.owner_instance))
		return 0;
	v2 = (const UndoSegmentHeaderDataV2 *)image->data;
	if (v2->wrap_count != key->generation.value
		|| (v2->pd_flags & (~PD_VALID_FLAG_BITS | PD_HAS_ITL | PD_SPACE_METADATA)) != 0
		|| v2->pd_lower != SizeOfPageHeaderData || v2->pd_upper != BLCKSZ
		|| v2->pd_special != BLCKSZ || (v2->segment_flags & ~UNDO_SEGMENT_FLAG_FULL) != 0)
		return 0;
	for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		const TTSlotV2 *slot = &v2->tt_slots[i];

		if (slot->status > TT_SLOT_RECYCLABLE || (slot->flags & ~TT_SLOT_FLAGS_KNOWN) != 0
			|| slot->wrap == TT_WRAP_INVALID || slot->commit_scn == UINT64_MAX
			|| (slot->status == TT_SLOT_ABORTED && SCN_VALID(slot->commit_scn)))
			return 0;
		if (slot->status == TT_SLOT_UNUSED) {
			if (!TTSlotV2_is_zero(slot))
				return 0;
		} else if (!TransactionIdIsNormal(slot->xid) || slot->original_full_xid == UINT64_MAX
				   || (TransactionId)slot->original_full_xid != slot->xid)
			return 0;
	}
	return sizeof(TTSlotV2);
#else
	return 0;
#endif
}

/* The slot prefix is common to both layouts. Only use the stride saved with
 * this particular page, including when removing entries left by a dirty page. */
static const char *
inventory_slot_address(const PGAlignedBlock *page, uint8 stride, uint16 offset)
{
	Assert(stride == sizeof(TTSlot) || stride == sizeof(TTSlotV2));
	Assert(offset < TT_SLOTS_PER_SEGMENT);
	return page->data + offsetof(UndoSegmentHeaderData, tt_slots) + offset * stride;
}

static TransactionId
inventory_slot_xid(const PGAlignedBlock *page, uint8 stride, uint16 offset)
{
	TransactionId xid;

	memcpy(&xid, inventory_slot_address(page, stride, offset), sizeof(xid));
	return xid;
}

static uint16 *
inventory_xid_link(ClusterTTInventoryIndex *index, uint64 namespace_id, TransactionId xid)
{
	uint16 *link = &index->buckets[hash_bytes_uint32(xid) % TT_INVENTORY_BUCKETS];

	while (*link != 0) {
		ClusterTTInventoryCount *entry = &index->entries[*link - 1];

		if (entry->xid == xid && entry->namespace_id == namespace_id)
			break;
		link = &entry->next;
	}
	return link;
}

static bool
inventory_adjust_count(ClusterTTInventoryIndex *index, uint64 namespace_id, TransactionId xid,
					   bool adding)
{
	uint16 *link;
	ClusterTTInventoryCount *entry;

	if (!TransactionIdIsValid(xid))
		return true;
	link = inventory_xid_link(index, namespace_id, xid);
	if (adding && *link == 0) {
		uint16 ordinal = index->free_head;

		if (ordinal != 0)
			index->free_head = index->entries[ordinal - 1].next;
		else if (index->used < TT_INVENTORY_MAX_XIDS)
			ordinal = ++index->used;
		else
			return false;
		entry = &index->entries[ordinal - 1];
		*entry = (ClusterTTInventoryCount){ .namespace_id = namespace_id,
											.xid = xid,
											.occurrences = 1 };
		*link = ordinal;
		return true;
	}
	if (*link == 0)
		return false;
	entry = &index->entries[*link - 1];
	if (adding) {
		if (entry->occurrences >= TT_INVENTORY_MAX_XIDS)
			return false;
		entry->occurrences++;
	} else if (--entry->occurrences == 0) {
		uint16 ordinal = *link;

		*link = entry->next;
		entry->next = index->free_head;
		index->free_head = ordinal;
	}
	return true;
}

static bool
inventory_replace_index(ClusterTTInventoryBank *bank, int index, uint64 new_namespace,
						const PGAlignedBlock *image, uint8 stride)
{
	const ClusterTTInventorySegment *segment = &bank->segments[index];
	const PGAlignedBlock *old = &bank->pages[index];
	uint64 old_namespace = segment->indexed_namespace;
	bool same_namespace = old_namespace == new_namespace;

	/* Remove before adding: at maximum occupancy a full replacement must
	 * never temporarily require a 12,289th distinct entry. */
	if (old_namespace != 0) {
		for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
			TransactionId xid = inventory_slot_xid(old, segment->slot_bytes, i);

			if ((!same_namespace || xid != inventory_slot_xid(image, stride, i))
				&& !inventory_adjust_count(&bank->index, old_namespace, xid, false))
				return false;
		}
	}
	for (int i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		TransactionId xid = inventory_slot_xid(image, stride, i);

		if ((!same_namespace || xid != inventory_slot_xid(old, segment->slot_bytes, i))
			&& !inventory_adjust_count(&bank->index, new_namespace, xid, true))
			return false;
	}
	return true;
}

/* All callers hold the inventory lock exclusively. */
static bool
inventory_bank_local_cycle(ClusterTTInventoryBank *bank, uint64 cycle)
{
	if (bank->sequence == 0) {
		bank->startup_time = PgStartTime;
		bank->cycle = cycle;
		bank->owner_instance = cluster_node_id + 1;
	}
	return bank->startup_time == PgStartTime && bank->cycle == cycle
		   && bank->owner_instance == cluster_node_id + 1;
}

static bool
inventory_covered(const ClusterTTInventoryBank *bank, int index)
{
	uint64 qualified = bank->covered[index / 64] & ~bank->needs_stat[index / 64];

	return (qualified & (UINT64CONST(1) << (index % 64))) != 0;
}

static bool
inventory_set_covered(ClusterTTInventoryBank *bank, int index, bool covered)
{
	uint64 mask = UINT64CONST(1) << (index % 64);
	uint64 *word = &bank->covered[index / 64];

	if (((*word & mask) != 0) == covered && !(bank->needs_stat[index / 64] & mask))
		return false;
	bank->needs_stat[index / 64] &= ~mask;
	if (covered) {
		*word |= mask;
		if (bank->segments[index].indexed_namespace == 0)
			bank->segments[index].sequence = bank->sequence + 1;
	} else
		*word &= ~mask;
	return true;
}

static bool
inventory_same_directory(const ClusterTTInventoryBank *bank, uint64 namespace_id,
						 const ClusterTTInventoryDirectory *directory)
{
	return bank->covered_namespace == namespace_id && bank->directory.device == directory->device
		   && bank->directory.inode == directory->inode;
}

static void
inventory_advance_observation(ClusterTTInventoryBank *bank)
{
	if (bank->sequence >= UINT64_MAX - 2)
		bank->sequence = UINT64_MAX;
	else
		bank->sequence++;
}

/* A positive stat orders earlier ENOENT on an unstaged leaf.
 * It cannot replace an active writer's sequence or erase a newer verified
 * absence. Both of those retain their existing overlap handling. */
static bool
inventory_record_unstaged_file(ClusterTTInventoryBank *bank, int index, uint64 sampled,
								bool exists, bool directory_changed)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];
	uint64 mask = UINT64CONST(1) << (index % 64);
	bool removed;

	if (!exists || segment->staged || segment->writers != 0
		|| (sampled < segment->sequence && (bank->covered[index / 64] & mask)))
		return false;
	removed = inventory_set_covered(bank, index, false);
	inventory_advance_observation(bank);
	/* A delayed stat still fences old absence scans globally, but cannot
	 * supersede a cold capture made after its lookup started. */
	if (sampled >= segment->sequence)
		segment->sequence = bank->sequence;
	if (!removed && !directory_changed && bank->sequence != UINT64_MAX)
		bank->presence_only_steps++;
	return true;
}

/* Lose completeness without discarding the last verified page or absence. */
static void
inventory_withhold_coverage(ClusterTTInventoryBank *bank, int index)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];
	uint64 mask = UINT64CONST(1) << (index % 64);

	if (segment->writers != 0)
		segment->covered_write = false;
	if (bank->covered[index / 64] & mask)
		bank->needs_stat[index / 64] |= mask;

	/* Every such observation fences earlier directory lookups and cold reads,
	 * even if coverage was already withheld. Keep the publication order of
	 * the segment itself so a later lookup can still invalidate its image. */
	inventory_advance_observation(bank);
}

static bool
inventory_same_named_file(const ClusterTTInventorySegment *segment,
						  const ClusterUndoSmgrRecoveryFileV1 *file)
{
	const ClusterUndoSmgrRecoveryFileV1 *known = &segment->key.file;

	return file->exists && file->size == UNDO_SEGMENT_SIZE_BYTES && known->exists
		   && known->size == file->size && known->device == file->device
		   && known->inode == file->inode;
}

/* A foreign root can observe the same local pathname. A physical conflict
 * with the indexed file revokes coverage, but cannot install the caller's
 * image or change which namespace owns the index. */
static bool
inventory_withhold_foreign_file(ClusterTTInventoryBank *bank, int index, uint64 namespace_id,
								const ClusterUndoSmgrRecoveryFileV1 *file)
{
	const ClusterTTInventorySegment *segment = &bank->segments[index];

	if (segment->indexed_namespace == namespace_id || !file->exists
		|| (!segment->staged && (segment->writers == 0 || !segment->covered_write))
		|| inventory_same_named_file(segment, file))
		return false;
	inventory_withhold_coverage(bank, index);
	return true;
}

/* q predates an operation on this segment. The stat itself may be on either
 * side of that operation. Only a fresh lookup may displace its result. */
static bool
inventory_conflicting_overlap(ClusterTTInventoryBank *bank, int index, uint64 namespace_id,
							  const ClusterUndoSmgrRecoveryFileV1 *file, bool lookup_verified,
							  bool missing_verified)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];
	uint64 mask = UINT64CONST(1) << (index % 64);

	if (segment->indexed_namespace == namespace_id
		&& (segment->staged || (segment->writers != 0 && segment->covered_write))) {
		if (lookup_verified && inventory_same_named_file(segment, file))
			return false;
	} else if (segment->indexed_namespace == 0 && (bank->covered[index / 64] & mask)
			   && (bank->covered_namespace == namespace_id || file->exists)) {
		/* A late positive stat must also fence a pending scan that could
		 * select another namespace. Keep the newer verified absence. */
		if (missing_verified)
			return false;
	} else
		return false;

	inventory_withhold_coverage(bank, index);
	return true;
}

static void
inventory_dirty_segment(ClusterTTInventoryBank *bank, int index)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];

	if (segment->staged)
		bank->dirty_indexed++;
	segment->staged = false;
	segment->recycle_horizon = InvalidScn;
	inventory_set_covered(bank, index, false);
}

/* A final/read-only stat can disprove absence even when its caller may not
 * install the page. It has no authority to displace a newer staged image. */
static void
inventory_note_named_file_locked(ClusterTTInventoryBank *bank, int index, uint64 before_lookup,
								 const ClusterUndoSmgrRecoveryFileV1 *named)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];
	bool same_file = inventory_same_named_file(segment, named);
	bool lookup_after_registration = before_lookup >= segment->sequence;
	uint64 mask = UINT64CONST(1) << (index % 64);

	if (segment->writers != 0) {
		/* The writer owns its sequence until retirement. */
		if (!same_file && segment->covered_write)
			inventory_withhold_coverage(bank, index);
		return;
	}
	if (segment->staged && !same_file) {
		inventory_withhold_coverage(bank, index);
		if (lookup_after_registration)
			segment->sequence = bank->sequence;
		return;
	}
	if (!segment->staged && (bank->covered[index / 64] & mask)) {
		/* A verified absence may have arrived during the stat itself. */
		inventory_withhold_coverage(bank, index);
		return;
	}

	/* Fence all pending directory lookups. A confirmation of the same file
	 * still permits the latest captured page to finish its own checks. */
	inventory_advance_observation(bank);
	if (lookup_after_registration && (segment->staged || !same_file))
		segment->sequence = bank->sequence;
	if (bank->sequence != UINT64_MAX)
		bank->presence_only_steps++;
}

/* Capture the ordering bound before stat, including when a writer is active.
 * This sample only orders pathname evidence; it cannot admit a cold read. */
uint64
cluster_tt_inventory_file_sequence(uint32 segment_id)
{
	ClusterTTInventoryBank *bank = TTInventory;
	uint64 sequence;

	if (inventory_segment_index(segment_id) < 0)
		return UINT64_MAX;
	LWLockAcquire(&bank->lock, LW_SHARED);
	sequence = bank->sequence;
	LWLockRelease(&bank->lock);
	return sequence;
}

/* Only the locally selected runtime pathname supplies this observation.
 * Like the generic writer, it needs no transaction or page-generation key. */
void
cluster_tt_inventory_note_named_file(uint32 segment_id, uint64 before_lookup,
									 const ClusterUndoSmgrRecoveryFileV1 *named)
{
	ClusterTTInventoryBank *bank = TTInventory;
	int index = inventory_segment_index(segment_id);
	uint64 cycle;

	if (index < 0 || !named->exists)
		return;
	cycle = pg_atomic_read_u64(&ClusterTTSlotShm->startup_cycle_next_xid);
	if (!inventory_same_cycle(PgStartTime, cycle))
		return;
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	if (before_lookup <= bank->sequence && bank->sequence < UINT64_MAX - 1
		&& inventory_bank_local_cycle(bank, cycle))
		inventory_note_named_file_locked(bank, index, before_lookup, named);
	LWLockRelease(&bank->lock);
}

/* Replace an unindexed or dirty page. Sequence advancement belongs to the
 * enclosing writer retirement or successful cold publication. */
static bool
inventory_install_image(ClusterTTInventoryBank *bank, int index, uint64 namespace_id,
						const ClusterTTInventoryImageKey *key, const PGAlignedBlock *image,
						uint8 stride)
{
	ClusterTTInventorySegment *segment = &bank->segments[index];

	Assert(!segment->staged);
	if (!inventory_replace_index(bank, index, namespace_id, image, stride)) {
		bank->sequence = UINT64_MAX;
		return false;
	}
	if (segment->indexed_namespace != 0)
		bank->dirty_indexed--;
	segment->indexed_namespace = namespace_id;
	segment->slot_bytes = stride;
	/* Installing bytes does not establish that this name was seen in the
	 * held directory. Only the qualified in-place writer can restore it. */
	inventory_set_covered(bank, index, false);
	memcpy(bank->pages[index].data, image->data, BLCKSZ);
	segment->key = *key;
	segment->sequence = bank->sequence + 1; /* published by the enclosing caller */
	segment->staged = true;
	return true;
}

bool
cluster_tt_inventory_begin(const ClusterTTInventoryImageKey *expected,
						   ClusterTTInventoryWrite *write)
{
	int index = expected != NULL ? inventory_segment_index(expected->segment_id) : -1;
	ClusterTTInventoryBank *bank;
	ClusterTTInventorySegment *segment;
	uint64 cycle;

	if (index < 0 || write == NULL || write->owner != NULL)
		return false;
	cycle = pg_atomic_read_u64(&ClusterTTSlotShm->startup_cycle_next_xid);
	if (!inventory_same_cycle(PgStartTime, cycle))
		return false;
	bank = TTInventory;
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	if (!inventory_bank_local_cycle(bank, cycle)) {
		LWLockRelease(&bank->lock);
		return false;
	}
	/* While a writer is active, no cold probe can select another directory.
	 * Only a successful in-place update of this same qualified file may
	 * restore its bit without another directory lookup. */
	segment->covered_write = inventory_covered(bank, index) && segment->staged
							 && inventory_key_namespace(expected) == segment->indexed_namespace
							 && inventory_same_key(&segment->key, expected);
	inventory_dirty_segment(bank, index);
	if (bank->sequence >= UINT64_MAX - 1 || bank->active_writers == UINT32_MAX) {
		bank->sequence = UINT64_MAX;
		LWLockRelease(&bank->lock);
		return false;
	}
	segment->overlapped = segment->writers != 0;
	bank->active_writers++;
	segment->writers++;
	segment->sequence = ++bank->sequence;
	write->sequence = segment->sequence;
	write->expected = *expected;
	write->startup_time = PgStartTime;
	write->cycle = cycle;
	write->recycle_horizon = InvalidScn;
	write->recycle_epoch = 0;
	write->owner = write;
	LWLockRelease(&bank->lock);
	return true;
}

bool
cluster_tt_inventory_finish(ClusterTTInventoryWrite *write, const ClusterTTInventoryImageKey *key,
							const PGAlignedBlock *image)
{
	ClusterTTInventoryBank *bank;
	ClusterTTInventorySegment *segment;
	uint64 namespace_id;
	uint8 stride = 0;
	int index;
	bool publish;
	bool retain_coverage;

	if (write == NULL || write->owner != write)
		return false;
	/* Retire against the bank that issued the handle even when the final
	 * namespace or startup check denies publication. Never charge a new bank. */
	if (TTInventory == NULL || write->expected.segment_id == 0) {
		memset(write, 0, sizeof(*write));
		return false;
	}
	index = (write->expected.segment_id - 1) % CLUSTER_UNDO_SEGS_PER_INSTANCE;
	/* The complete sealed input is private and immutable. Validate it before
	 * taking the inventory lock, including on a generation-zero segment. */
	namespace_id = inventory_key_namespace(key);
	if (namespace_id != 0 && inventory_key_namespace(&write->expected) == namespace_id
		&& inventory_same_key(&write->expected, key))
		stride = inventory_image_stride(key, image);
	bank = TTInventory;
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	if (bank->startup_time != write->startup_time || bank->cycle != write->cycle
		|| segment->writers == 0 || write->sequence > segment->sequence) {
		LWLockRelease(&bank->lock);
		memset(write, 0, sizeof(*write));
		return false;
	}
	publish = stride != 0 && segment->writers == 1 && !segment->overlapped
			  && write->sequence == segment->sequence && bank->sequence < UINT64_MAX - 1;
	retain_coverage = publish && segment->covered_write && stride == sizeof(TTSlotV2)
					  && bank->covered_namespace == namespace_id
					  && inventory_same_key(&segment->key, key);
	if (publish)
		publish = inventory_install_image(bank, index, namespace_id, key, image, stride);
	if (publish && cluster_undo_retention_scn_is_finite(write->recycle_horizon)
		&& ((const UndoSegmentHeaderData *)image->data)->segment_state == SEGMENT_RECYCLABLE) {
		/* Only the marking owner, or a repair carrying its original note,
		 * supplies this value. An ordinary writer and a cold read supply none. */
		segment->recycle_horizon = write->recycle_horizon;
		segment->recycle_epoch = write->recycle_epoch;
	}
	if (publish && retain_coverage)
		inventory_set_covered(bank, index, true);
	segment->writers--;
	bank->active_writers--;
	if (bank->sequence != UINT64_MAX)
		bank->sequence++;
	LWLockRelease(&bank->lock);
	memset(write, 0, sizeof(*write));
	return publish;
}

SCN
cluster_tt_inventory_recycle_horizon(const ClusterTTInventoryImageKey *key, uint64 epoch,
									 const char image[BLCKSZ])
{
	ClusterTTInventoryBank *bank = TTInventory;
	const ClusterTTInventorySegment *segment;
	SCN horizon = InvalidScn;
	int index;

	if (image == NULL || inventory_key_namespace(key) == 0)
		return InvalidScn;
	index = inventory_segment_index(key->segment_id);
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_SHARED);
	if (segment->staged && segment->writers == 0 && bank->sequence < UINT64_MAX - 1
		&& cluster_undo_retention_scn_is_finite(segment->recycle_horizon)
		&& segment->recycle_epoch == epoch && inventory_same_key(&segment->key, key)
		&& memcmp(bank->pages[index].data, image, BLCKSZ) == 0)
		horizon = segment->recycle_horizon;
	LWLockRelease(&bank->lock);
	return horizon;
}

/* Take q before pathname lookup. The lookup can race a complete publication,
 * including the very successor that a stale file observation would dirty. */
uint64
cluster_tt_inventory_address_sequence(const ClusterTTInventoryScope *scope, uint32 segment_id)
{
	ClusterTTInventoryBank *bank = TTInventory;
	uint64 sequence = UINT64_MAX;

	if (inventory_address_namespace(scope, segment_id) == 0)
		return sequence;
	LWLockAcquire(&bank->lock, LW_SHARED);
	/* A pristine bank can supply zero before its first writer. Once bound,
	 * its sequence belongs to the startup and origin that published it. */
	if (bank->active_writers == 0 && bank->sequence < UINT64_MAX - 1
		&& ((bank->sequence == 0 && bank->startup_time == 0)
			|| (bank->startup_time == scope->startup_time && bank->cycle == scope->cycle
				&& bank->owner_instance == scope->owner_instance)))
		sequence = bank->sequence;
	LWLockRelease(&bank->lock);
	return sequence;
}

uint64
cluster_tt_inventory_cold_sequence(const ClusterTTInventoryImageKey *key)
{
	if (key == NULL || !key->generation.known || key->generation.value == UINT32_MAX)
		return UINT64_MAX;
	return cluster_tt_inventory_address_sequence(&key->scope, key->segment_id);
}

bool
cluster_tt_inventory_finish_entry(const ClusterTTInventoryScope *scope, uint32 segment_id,
								  uint64 sequence, const ClusterTTInventoryDirectory *directory,
								  const ClusterUndoSmgrRecoveryFileV1 *file)
{
	ClusterTTInventoryBank *bank = TTInventory;
	uint64 namespace_id = inventory_address_namespace(scope, segment_id);
	int index = inventory_segment_index(segment_id);
	ClusterTTInventorySegment *segment;
	bool covered = false;
	bool changed = false;
	bool can_qualify = false;
	bool other_directory;

	if (namespace_id == 0 || file == NULL)
		return false;
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	if (sequence > bank->sequence || bank->sequence >= UINT64_MAX - 1
		|| !inventory_bank_local_cycle(bank, scope->cycle))
		goto done;
	if (inventory_withhold_foreign_file(bank, index, namespace_id, file))
		goto done;
	/* A leaf can contradict an older entry even if another segment changed.
	 * Choosing a directory or adding coverage still requires the global cut. */
	can_qualify = sequence == bank->sequence && bank->active_writers == 0;
	other_directory = directory != NULL && !inventory_same_directory(bank, namespace_id, directory);
	if (can_qualify && other_directory) {
		memset(bank->covered, 0, sizeof(bank->covered));
		memset(bank->needs_stat, 0, sizeof(bank->needs_stat));
		bank->covered_namespace = namespace_id;
		bank->directory = *directory;
		changed = true;
	}
	if (inventory_record_unstaged_file(bank, index, sequence, file->exists, changed))
		goto done;
	if (sequence < segment->sequence) {
		bool verified = directory != NULL && !other_directory;

		inventory_conflicting_overlap(bank, index, namespace_id, file, verified,
									 verified && !file->exists);
		goto done;
	}
	if (bank->covered_namespace != namespace_id || (other_directory && !can_qualify))
		goto done;

	if (segment->staged && segment->indexed_namespace == namespace_id) {
		if (directory != NULL && inventory_same_named_file(segment, file))
			covered = segment->slot_bytes == sizeof(TTSlotV2);
		else {
			/* Lost or unverified file. Keep the xid entries until repair. */
			inventory_dirty_segment(bank, index);
			changed = true;
		}
	} else
		covered = directory != NULL && !file->exists && segment->indexed_namespace == 0;

	if (!covered || can_qualify)
		changed |= inventory_set_covered(bank, index, covered);
	if (changed)
		bank->sequence++;
done:
	LWLockRelease(&bank->lock);
	return can_qualify && covered;
}

bool
cluster_tt_inventory_finish_missing(const ClusterTTInventoryScope *scope, uint32 segment_id,
									uint64 sequence, const ClusterTTInventoryDirectory *directory)
{
	const ClusterUndoSmgrRecoveryFileV1 absent = { 0 };

	return cluster_tt_inventory_finish_entry(scope, segment_id, sequence, directory, &absent);
}

bool
cluster_tt_inventory_cold_begin(const ClusterTTInventoryImageKey *key, uint64 before_lookup,
								ClusterTTInventoryColdRead *read, bool *retry_lookup)
{
	ClusterTTInventoryBank *bank = TTInventory;
	ClusterTTInventorySegment *segment;
	uint64 namespace_id = inventory_key_address_namespace(key);
	int index;
	bool captured = false;
	bool file_known;
	bool can_capture;

	if (retry_lookup != NULL)
		*retry_lookup = false;
	if (read == NULL || read->sequence != 0 || namespace_id == 0)
		return false;
	file_known = key->file.exists && key->file.size == UNDO_SEGMENT_SIZE_BYTES;
	index = inventory_segment_index(key->segment_id);
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	if (before_lookup > bank->sequence || bank->sequence >= UINT64_MAX - 1
		|| !inventory_bank_local_cycle(bank, key->scope.cycle))
		goto done;
	if (inventory_withhold_foreign_file(bank, index, namespace_id, &key->file))
		goto done;
	can_capture = bank->sequence == before_lookup && bank->active_writers == 0;
	if (!inventory_record_unstaged_file(bank, index, before_lookup, key->file.exists, false)) {
		if (before_lookup < segment->sequence) {
			bool conflict = inventory_conflicting_overlap(bank, index, namespace_id, &key->file,
														 file_known, false);

			if (retry_lookup != NULL)
				*retry_lookup = conflict;
			goto done;
		}
		if (segment->indexed_namespace == 0 && !file_known)
			inventory_withhold_coverage(bank, index);
		if (segment->staged && segment->indexed_namespace == namespace_id) {
			/* A different inode at this address invalidates any generation.
			 * An inconclusive lookup only applies to the requested generation. */
			bool replaced = file_known && !inventory_same_named_file(segment, &key->file);
			bool unverified = !file_known && segment->key.generation.value == key->generation.value;

			if (key->file.exists && !file_known
				&& segment->key.generation.value != key->generation.value) {
				/* A stale generation saw a malformed file at the same name. */
				inventory_withhold_coverage(bank, index);
				goto done;
			}
			if (replaced || unverified) {
				inventory_dirty_segment(bank, index);
				bank->sequence++;
			}
		}
	}
	if (can_capture && file_known && !segment->staged && bank->sequence < UINT64_MAX - 1) {
		/* Unstaged keys cannot serve point lookups. Retain the captured file
		 * for read-only confirmations until the next capture or install. */
		segment->key.file = key->file;
		segment->sequence = bank->sequence;
		read->expected = *key;
		read->sequence = bank->sequence;
		read->change_sequence = bank->sequence - bank->presence_only_steps;
		captured = true;
	}
done:
	LWLockRelease(&bank->lock);
	return captured;
}

bool
cluster_tt_inventory_cold_publish(ClusterTTInventoryColdRead *read, uint64 before_lookup,
								  const ClusterTTInventoryImageKey *observed,
								  const PGAlignedBlock *image)
{
	ClusterTTInventoryBank *bank = TTInventory;
	uint64 sequence;
	uint64 namespace_id;
	int index;
	bool page_valid;
	bool published = false;

	if (read == NULL || read->sequence == 0)
		return false;
	sequence = read->sequence;
	read->sequence = 0;
	if (observed == NULL || !observed->file.exists)
		return false;
	/* The selected local pathname identifies the physical segment even when
	 * the supplied root no longer qualifies the page for that segment. */
	index = inventory_segment_index(observed->segment_id);
	namespace_id = inventory_scope_namespace(&observed->scope, NULL);
	if (index < 0 || namespace_id == 0)
		return false;
	page_valid = inventory_key_namespace(observed) == namespace_id
				 && inventory_key_namespace(&read->expected) == namespace_id
				 && inventory_same_key(&read->expected, observed)
				 && inventory_image_stride(observed, image) == sizeof(TTSlotV2);
	LWLockAcquire(&bank->lock, LW_EXCLUSIVE);
	/* Presence alone can leave both the captured file and coverage intact.
	 * Require unchanged coverage and no superseding capture or publication. */
	if (before_lookup <= bank->sequence && bank->sequence < UINT64_MAX - 1
		&& inventory_bank_local_cycle(bank, observed->scope.cycle)) {
		if (page_valid && sequence <= before_lookup
			&& read->change_sequence == bank->sequence - bank->presence_only_steps
			&& sequence >= bank->segments[index].sequence && bank->active_writers == 0
			&& !bank->segments[index].staged) {
			published = inventory_install_image(bank, index, namespace_id, observed, image,
												sizeof(TTSlotV2));
			if (published)
				bank->sequence++;
		} else
			inventory_note_named_file_locked(bank, index, before_lookup, &observed->file);
	}
	LWLockRelease(&bank->lock);
	return published;
}

bool
cluster_tt_inventory_read_candidate(const ClusterTTInventoryImageKey *key, uint16 offset,
									TransactionId xid, TTSlot *slot, uint64 *original_full_xid,
									uint64 *sequence)
{
	ClusterTTInventoryBank *bank;
	ClusterTTInventorySegment *segment;
	const PGAlignedBlock *page;
	int index;
	bool found = false;

	if (original_full_xid != NULL)
		*original_full_xid = 0;
	if (slot != NULL)
		memset(slot, 0, sizeof(*slot));
	if (sequence != NULL)
		*sequence = 0;
	if (slot == NULL || sequence == NULL || !TransactionIdIsValid(xid)
		|| offset >= TT_SLOTS_PER_SEGMENT || inventory_key_namespace(key) == 0)
		return false;
	index = inventory_segment_index(key->segment_id);
	bank = TTInventory;
	segment = &bank->segments[index];
	LWLockAcquire(&bank->lock, LW_SHARED);
	page = &bank->pages[index];
	if (segment->staged && bank->active_writers == 0 && bank->sequence != UINT64_MAX
		&& inventory_same_key(&segment->key, key)
		&& inventory_slot_xid(page, segment->slot_bytes, offset) == xid) {
		const char *bytes = inventory_slot_address(page, segment->slot_bytes, offset);

		memcpy(slot, bytes, sizeof(*slot));
		if (original_full_xid != NULL && segment->slot_bytes == sizeof(TTSlotV2))
			memcpy(original_full_xid, bytes + offsetof(TTSlotV2, original_full_xid),
				   sizeof(*original_full_xid));
		*sequence = bank->sequence;
		found = true;
	}
	LWLockRelease(&bank->lock);
	return found;
}

bool
cluster_tt_inventory_candidate(const ClusterTTInventoryImageKey *key, uint16 offset,
							   TransactionId xid, TTSlot *slot, uint64 *sequence)
{
	return cluster_tt_inventory_read_candidate(key, offset, xid, slot, NULL, sequence);
}

bool
cluster_tt_inventory_count_staged(const ClusterTTInventoryScope *scope, TransactionId xid,
								  uint16 *count, uint64 *sequence)
{
	ClusterTTInventoryBank *bank;
	uint16 ordinal = 0;
	uint64 namespace_id;

	if (count != NULL)
		*count = 0;
	if (sequence != NULL)
		*sequence = 0;
	namespace_id = inventory_scope_namespace(scope, NULL);
	if (count == NULL || sequence == NULL || !TransactionIdIsValid(xid) || namespace_id == 0)
		return false;
	bank = TTInventory;
	LWLockAcquire(&bank->lock, LW_SHARED);
	if (bank->sequence != UINT64_MAX && bank->active_writers == 0 && bank->dirty_indexed == 0
		&& bank->startup_time == scope->startup_time && bank->cycle == scope->cycle
		&& bank->owner_instance == scope->owner_instance)
		ordinal = *inventory_xid_link(&bank->index, namespace_id, xid);
	if (ordinal != 0) {
		*count = bank->index.entries[ordinal - 1].occurrences;
		*sequence = bank->sequence;
	}
	LWLockRelease(&bank->lock);
	return ordinal != 0;
}

/* Four words cover all directory positions. No page access or segment walk
 * is needed under the reader lock, including on the final sequence check. */
bool
cluster_tt_inventory_count_complete(const ClusterTTInventoryScope *scope,
									const ClusterTTInventoryDirectory *directory, TransactionId xid,
									uint64 expected_sequence, uint16 *count, uint64 *sequence)
{
	ClusterTTInventoryBank *bank = TTInventory;
	uint64 namespace_id = inventory_scope_namespace(scope, NULL);
	uint16 ordinal;
	bool complete = false;

	if (count != NULL)
		*count = 0;
	if (sequence != NULL)
		*sequence = 0;
	if (namespace_id == 0 || directory == NULL || !TransactionIdIsNormal(xid) || count == NULL
		|| sequence == NULL)
		return false;
	LWLockAcquire(&bank->lock, LW_SHARED);
	if (bank->sequence == 0 || bank->sequence >= UINT64_MAX - 1 || bank->active_writers != 0
		|| bank->dirty_indexed != 0 || bank->startup_time != scope->startup_time
		|| bank->cycle != scope->cycle || bank->owner_instance != scope->owner_instance
		|| !inventory_same_directory(bank, namespace_id, directory)
		|| (expected_sequence != 0 && bank->sequence != expected_sequence))
		goto done;
	for (unsigned int i = 0; i < lengthof(bank->covered); i++) {
		if (bank->covered[i] != UINT64_MAX || bank->needs_stat[i] != 0)
			goto done;
	}
	ordinal = *inventory_xid_link(&bank->index, namespace_id, xid);
	*count = ordinal == 0 ? 0 : bank->index.entries[ordinal - 1].occurrences;
	*sequence = bank->sequence;
	complete = true;
done:
	LWLockRelease(&bank->lock);
	return complete;
}

/* ===== shmem lifecycle ===== */

/*
 * The allocator is only used when this node participates in the cluster
 * (cluster_tt_local_get_or_create_binding gates on the same condition), so size
 * to 0 when disabled.  This matters in bootstrap / single-user (cluster_init_guc
 * never runs, leaving cluster_node_id == -1): the per-node array is ~96 KB, and
 * allocating it from the small bootstrap shared-memory slop would exhaust it
 * (spec-3.12 D2 grew the entry 8 -> 16 bytes, doubling the region).
 */
Size
cluster_tt_slot_shmem_size(void)
{
	if (!cluster_enabled || cluster_node_id < 0)
		return 0;
	return MAXALIGN(sizeof(ClusterTTSlotShmem)) + MAXALIGN(sizeof(ClusterTTInventoryBank));
}


void
cluster_tt_slot_shmem_init(void)
{
	bool found;

	if (!cluster_enabled || cluster_node_id < 0)
		return; /* disabled: no allocator region (see cluster_tt_slot_shmem_size) */

	ClusterTTSlotShm = (ClusterTTSlotShmem *)ShmemInitStruct("ClusterTTSlotShmem",
															 cluster_tt_slot_shmem_size(), &found);

	TTInventory = (ClusterTTInventoryBank *)((char *)ClusterTTSlotShm
											 + MAXALIGN(sizeof(ClusterTTSlotShmem)));

	if (!found) {
		int i;

		memset(ClusterTTSlotShm, 0, sizeof(ClusterTTSlotShmem));
		pg_atomic_init_u64(&ClusterTTSlotShm->retention_horizon_scn, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->tt_slot_retain_skip_count, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->retention_recycle_count, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->retention_off_recycle_count, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->retention_max_recycle_horizon, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->startup_checkpoint_scn, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->startup_checkpoint_next_xid, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->startup_cycle_next_xid, 0);
		pg_atomic_init_u32(&ClusterTTSlotShm->startup_checkpoint_state, 0);
		pg_atomic_init_u64(&ClusterTTSlotShm->tt_slot_wrap_retired_count, 0);
		memset(TTInventory, 0, sizeof(*TTInventory));
		LWLockInitialize(&TTInventory->lock, LWTRANCHE_CLUSTER_TT_SLOT);
		SpinLockInit(&ClusterTTSlotShm->protected_lock);
		ClusterTTSlotShm->protected_count = 0;
		for (i = 0; i < CLUSTER_TT_SLOT_MAX_NODES; i++)
			LWLockInitialize(&ClusterTTSlotShm->per_node[i].lock, LWTRANCHE_CLUSTER_TT_SLOT);
	}
}


/* ===== spec-3.12 D5 retention counter accessors ===== */

uint64
cluster_tt_slot_retention_horizon_scn(void)
{
	if (ClusterTTSlotShm == NULL)
		return 0;
	return pg_atomic_read_u64(&ClusterTTSlotShm->retention_horizon_scn);
}

uint64
cluster_tt_slot_retain_skip_count(void)
{
	if (ClusterTTSlotShm == NULL)
		return 0;
	return pg_atomic_read_u64(&ClusterTTSlotShm->tt_slot_retain_skip_count);
}

uint64
cluster_tt_slot_retention_recycle_count(void)
{
	if (ClusterTTSlotShm == NULL)
		return 0;
	return pg_atomic_read_u64(&ClusterTTSlotShm->retention_recycle_count);
}

/*
 * cluster_tt_slot_max_recycle_horizon -- spec-6.12i CP5 (D-i4): the monotonic
 * max gate horizon over every horizon-gated COMMITTED recycle this
 * incarnation (slot-level AND segment-level feeds).  InvalidScn until the
 * first gated recycle -- the origin-verdict serve must then refuse a
 * below-horizon claim (fail-closed).
 */
SCN
cluster_tt_slot_max_recycle_horizon(void)
{
	if (ClusterTTSlotShm == NULL)
		return InvalidScn;
	return (SCN)pg_atomic_read_u64(&ClusterTTSlotShm->retention_max_recycle_horizon);
}

/* A volatile recycle horizon proves only this startup cycle's lost slots.
 * Older xids need the independent clean-checkpoint proof; crash/prepared
 * startup must not borrow a bound from a later transaction's recycle. */
SCN
cluster_tt_slot_recycle_bound_for_xid(TransactionId xid)
{
	uint64 cutoff;

	if (ClusterTTSlotShm == NULL || !TransactionIdIsNormal(xid))
		return InvalidScn;
	cutoff = pg_atomic_read_u64(&ClusterTTSlotShm->startup_cycle_next_xid);
	if (cutoff == 0 || cutoff > UINT32_MAX || !TransactionIdIsNormal((TransactionId)cutoff)
		|| xid < cutoff)
		return InvalidScn;
	return cluster_tt_slot_max_recycle_horizon();
}

/*
 * cluster_tt_slot_retention_off_recycle_count -- spec-3.22: count of COMMITTED
 * slots recycled this incarnation while the retention gate was NOT enforcing.
 * A non-zero value means the spec-3.22 0-match theorem cannot be trusted (an
 * unsound recycle may have removed a committed-after slot), so the xmax gate's
 * RECYCLED_ZERO_MATCH -> invisible shortcut must fail closed (53R9F).
 */
uint64
cluster_tt_slot_retention_off_recycle_count(void)
{
	if (ClusterTTSlotShm == NULL)
		return 0;
	return pg_atomic_read_u64(&ClusterTTSlotShm->retention_off_recycle_count);
}

uint64
cluster_tt_slot_wrap_retired_count(void)
{
	if (ClusterTTSlotShm == NULL)
		return 0;
	return pg_atomic_read_u64(&ClusterTTSlotShm->tt_slot_wrap_retired_count);
}


/* ============================================================
 *	spec-3.15 D6 (V-4): protected-slot map.
 *
 *	Writers: twophase recover (startup, re-pin) and prefinish resolve
 *	(unprotect).  Reader: the allocator gate below.  A tiny spinlock
 *	guards the array; all critical sections are a few comparisons.
 *	protect() is idempotent on the exact same (seg, slot, wrap, xid)
 *	tuple (C-P2: recover may replay).
 * ============================================================ */

static bool cluster_tt_slot_protect_capacity_body(uint32 segment_id, uint16 slot_offset,
												  uint16 wrap, TransactionId xid);

bool
cluster_tt_slot_protect(uint32 segment_id, uint16 slot_offset, uint16 wrap, TransactionId xid)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	bool result;

	PG_TRY();
	{
		result = cluster_tt_slot_protect_capacity_body(segment_id, slot_offset, wrap, xid);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static bool
cluster_tt_slot_protect_capacity_body(uint32 segment_id, uint16 slot_offset, uint16 wrap,
									  TransactionId xid)
{
	uint32 i;
	bool ok = false;

	if (ClusterTTSlotShm == NULL)
		return false;

	SpinLockAcquire(&ClusterTTSlotShm->protected_lock);
	for (i = 0; i < ClusterTTSlotShm->protected_count; i++) {
		if (ClusterTTSlotShm->protected_slots[i].segment_id == segment_id
			&& ClusterTTSlotShm->protected_slots[i].slot_offset == slot_offset) {
			/* idempotent when identical; conflicting owner is a bug. */
			ok = (ClusterTTSlotShm->protected_slots[i].xid == xid
				  && ClusterTTSlotShm->protected_slots[i].wrap == wrap);
			SpinLockRelease(&ClusterTTSlotShm->protected_lock);
			return ok;
		}
	}
	if (ClusterTTSlotShm->protected_count < CLUSTER_TT_PROTECTED_MAX) {
		uint32 n = ClusterTTSlotShm->protected_count;

		cluster_undo_capacity_write_mark();
		ClusterTTSlotShm->protected_slots[n].segment_id = segment_id;
		ClusterTTSlotShm->protected_slots[n].slot_offset = slot_offset;
		ClusterTTSlotShm->protected_slots[n].wrap = wrap;
		ClusterTTSlotShm->protected_slots[n].xid = xid;
		ClusterTTSlotShm->protected_slots[n]._pad = 0;
		ClusterTTSlotShm->protected_count = n + 1;
		ok = true;
	}
	SpinLockRelease(&ClusterTTSlotShm->protected_lock);
	return ok;
}

static uint32 cluster_tt_slot_unprotect_xid_capacity_body(TransactionId xid);

uint32
cluster_tt_slot_unprotect_xid(TransactionId xid)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	uint32 result;

	PG_TRY();
	{
		result = cluster_tt_slot_unprotect_xid_capacity_body(xid);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static uint32
cluster_tt_slot_unprotect_xid_capacity_body(TransactionId xid)
{
	uint32 i;
	uint32 removed = 0;

	if (ClusterTTSlotShm == NULL)
		return 0;

	SpinLockAcquire(&ClusterTTSlotShm->protected_lock);
	i = 0;
	while (i < ClusterTTSlotShm->protected_count) {
		if (ClusterTTSlotShm->protected_slots[i].xid == xid) {
			uint32 last = ClusterTTSlotShm->protected_count - 1;

			cluster_undo_capacity_write_mark();
			ClusterTTSlotShm->protected_slots[i] = ClusterTTSlotShm->protected_slots[last];
			ClusterTTSlotShm->protected_count = last;
			removed++;
			continue; /* re-check swapped-in entry at i */
		}
		i++;
	}
	SpinLockRelease(&ClusterTTSlotShm->protected_lock);
	return removed;
}

/* A negative offset asks about any prepared binding in this segment. */
static bool
tt_slot_has_protected_binding(uint32 segment_id, int slot_offset)
{
	bool hit;

	SpinLockAcquire(&ClusterTTSlotShm->protected_lock);
	hit = ClusterTTSlotShm->protected_count > CLUSTER_TT_PROTECTED_MAX;
	for (uint32 i = 0; !hit && i < ClusterTTSlotShm->protected_count; i++) {
		if (ClusterTTSlotShm->protected_slots[i].segment_id == segment_id
			&& (slot_offset < 0 || ClusterTTSlotShm->protected_slots[i].slot_offset == slot_offset))
			hit = true;
	}
	SpinLockRelease(&ClusterTTSlotShm->protected_lock);
	return hit;
}

bool
cluster_tt_slot_is_protected(uint32 segment_id, uint16 slot_offset)
{
	if (ClusterTTSlotShm == NULL || ClusterTTSlotShm->protected_count == 0)
		return false; /* empty-map fast path for the allocator */
	return tt_slot_has_protected_binding(segment_id, slot_offset);
}

bool
cluster_tt_slot_segment_allows_reuse(uint32 segment_id)
{
	return ClusterTTSlotShm != NULL && !tt_slot_has_protected_binding(segment_id, -1);
}

uint32
cluster_tt_slot_protected_count(void)
{
	uint32 n;

	if (ClusterTTSlotShm == NULL)
		return 0;
	SpinLockAcquire(&ClusterTTSlotShm->protected_lock);
	n = ClusterTTSlotShm->protected_count;
	SpinLockRelease(&ClusterTTSlotShm->protected_lock);
	return n;
}


/* ------------------------------------------------------------ */
/* shmem region registration                                    */
/* ------------------------------------------------------------ */

static const ClusterShmemRegion cluster_tt_slot_region = {
	.name = "pgrac cluster tt slot allocator",
	.size_fn = cluster_tt_slot_shmem_size,
	.init_fn = cluster_tt_slot_shmem_init,
	.lwlock_count = CLUSTER_TT_SLOT_MAX_NODES,
	.owner_subsys = "cluster_tt_slot",
	.reserved_flags = 0,
};

void
cluster_tt_slot_shmem_register(void)
{
	cluster_shmem_register_region(&cluster_tt_slot_region);
}


/*
 * cluster_tt_slot_reset_all
 *
 *	Test-only: wipe all per-node allocator state back to zeroes.
 *	Used by cluster_unit harness to set a clean baseline between cases.
 *	Production code MUST NOT call this.
 */
static void cluster_tt_slot_reset_all_capacity_body(void);

void
cluster_tt_slot_reset_all(void)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_reset_all_capacity_body();
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_reset_all_capacity_body(void)
{
	int n;

	if (ClusterTTSlotShm == NULL)
		return;

	for (n = 0; n < CLUSTER_TT_SLOT_MAX_NODES; n++) {
		ClusterTTSlotAllocPerSegment *seg = &ClusterTTSlotShm->per_node[n];

		LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
		cluster_undo_capacity_write_mark();
		seg->segment_id = 0;
		seg->binding_generation = 0;
		memset(seg->slots, 0, sizeof(seg->slots));
		memset(seg->origins, 0, sizeof(seg->origins));
		LWLockRelease(&seg->lock);
	}
}


/*
 * cluster_tt_slot_test_force_status -- test-only helper to drive the
 * L189 recycle policy (COMMITTED / ABORTED slots become recyclable).
 *
 *	Production code MUST NOT call this.  Production transitions to
 *	COMMITTED/ABORTED status happen via spec-3.4c eager cleanout (not
 *	yet wired).
 */
static void cluster_tt_slot_test_force_status_capacity_body(uint32 segment_id, uint16 slot_offset,
															uint8 new_status);

void
cluster_tt_slot_test_force_status(uint32 segment_id, uint16 slot_offset, uint8 new_status)
{
	bool entered = cluster_undo_capacity_write_scope_begin();

	PG_TRY();
	{
		cluster_tt_slot_test_force_status_capacity_body(segment_id, slot_offset, new_status);
	}
	PG_FINALLY();
	{
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
}

static void
cluster_tt_slot_test_force_status_capacity_body(uint32 segment_id, uint16 slot_offset,
												uint8 new_status)
{
	ClusterTTSlotAllocPerSegment *seg;

	if (slot_offset >= TT_SLOTS_PER_SEGMENT)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_test_force_status: slot_offset %u out of range",
							   slot_offset)));
	if (new_status != CTS_COMMITTED && new_status != CTS_ABORTED)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster_tt_slot_test_force_status: new_status must be %u or %u",
							   (unsigned)CTS_COMMITTED, (unsigned)CTS_ABORTED)));

	seg = cluster_tt_slot_get_or_init(segment_id);

	LWLockAcquire(&seg->lock, LW_EXCLUSIVE);
	cluster_undo_capacity_write_mark();
	seg->slots[slot_offset].status = new_status;
	LWLockRelease(&seg->lock);
}

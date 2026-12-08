/*-------------------------------------------------------------------------
 *
 * cluster_ko.h
 *	  KO (object-reuse flush) cross-node barrier -- spec-5.7 §3.5 / D6.
 *
 *	  When a relation's storage is physically removed or shrunk (DROP TABLE,
 *	  TRUNCATE, VACUUM trailing-page truncation) the relfilenode's file is
 *	  unlinked / truncated on shared storage.  A peer node that still holds
 *	  dirty buffers for that relfilenode would, on a later writeback, recreate
 *	  or corrupt the file -- or worse, scribble into a DIFFERENT relation that
 *	  has since reused the relfilenode (ABA).  KO is the cross-node barrier that
 *	  closes that window: before the physical op, every alive peer must drop the
 *	  relfilenode's buffers and acknowledge.
 *
 *	  KO differs from the other spec-5.7 enqueue classes (HW/DL/TT/IR), which
 *	  serialise via a GES lock.  KO's correctness gate is an APPLY-AFTER-DROP
 *	  flush barrier, not a lock: a peer ACKs only AFTER it has really dropped the
 *	  buffers (§3.6 KO-B1, KO-M6).  KO(X) (a GES lock on the relfilenode) is
 *	  taken alongside the barrier to serialise concurrent DROP/TRUNCATE of the
 *	  same relfilenode and to make holder-crash recovery (KO-M3) reconfig-driven,
 *	  but the buffer safety comes from the barrier.
 *
 *	  Timing (8.A, spec-5.7 KO Hardening): the barrier runs PRE-COMMIT, at the
 *	  DDL path (RelationDropStorage / RelationTruncate), while the dropping node
 *	  already holds the cross-node AccessExclusiveLock (spec-5.3 TM) on the
 *	  relation -- so no peer can re-dirty the relfilenode after the flush.  The
 *	  peer FLUSHES dirty buffers to shared storage, synchronizes existing shared
 *	  forks, and THEN invalidates them
 *	  (flush-then-invalidate, not pure discard): if the dropping transaction
 *	  rolls back the relation survives intact and peers re-read from storage with
 *	  no data loss, while ereport(ERROR 53RAA) is still able to abort the
 *	  statement on a barrier failure (the physical mdunlink for DROP is itself
 *	  post-commit and could not fail-closed there).
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_ko.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-5.7-misc-enqueue-classes.md (D6, §3.5/§3.6)
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_KO_H
#define CLUSTER_KO_H

#include "cluster/cluster_grd.h" /* ClusterResId */
#include "cluster/cluster_dl.h"	 /* CLUSTER_DL_RESID_TYPE (collision check) */
#include "cluster/cluster_terminal_ref_census.h"
#include "storage/relfilelocator.h" /* RelFileLocator */
#include "storage/lock.h"			/* LOCKTAG_LAST_TYPE */

struct RelationData;
struct ClusterLockAcquireRequest;

/*
 * CLUSTER_KO_RESID_TYPE -- KO resource-id namespace marker.  Above every PG
 * LockTagType, distinct from SQ (0xF0) / CF (0xF1) / HW (0xF2) / DL (0xF3) /
 * IR (0xF5).
 */
#define CLUSTER_KO_RESID_TYPE 0xF6

StaticAssertDecl(CLUSTER_KO_RESID_TYPE > LOCKTAG_LAST_TYPE,
				 "KO resid namespace must not collide with any PG LockTagType");
StaticAssertDecl(CLUSTER_KO_RESID_TYPE != CLUSTER_DL_RESID_TYPE,
				 "KO and DL resid namespaces must be distinct");

/* ---- pure layer (standalone-linkable; never ereports) --------------- */

/*
 * cluster_ko_resid_encode -- build the KO resource id for a relfilenode.  KO is
 * per-RELFILENODE (field4 = 0, no fork): a DROP/TRUNCATE removes the whole
 * relfilenode (all forks), so the barrier and KO(X) are keyed on the relfilenode
 * triple.  field2 = relNumber is the relfilenode -- ABA defence, so a stale
 * flush for a dropped incarnation never aliases a relfilenode that has since
 * been reused by a new relation.
 */
extern void cluster_ko_resid_encode(RelFileLocator rloc, ClusterResId *dst);

#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_space_identity.h"

/* Native AX cleanup keeps the original holder until its operation completes. */
extern bool cluster_ko_ax_retain_native_v3(const LOCKTAG *tag, const ClusterGrdHolderId *holder);
extern bool cluster_ko_ax_release_handoff_v3(const LOCKTAG *tag, LOCKMODE mode,
											 const ClusterGrdHolderId *holder);
extern bool cluster_ko_ax_acquire_pending_v3(const ClusterResId *resid, uint32 procno,
											 uint32 lock_group_procno_plus_one);
extern bool cluster_ko_ax_native_wait_v3(const LOCKTAG *tag, bool dontwait);

typedef struct ClusterKoAxCleanupV3 {
	uint64 revision;
	unsigned count;
	ClusterGrdHolderId holders[64];
} ClusterKoAxCleanupV3;
extern void cluster_ko_ax_cleanup_sample_v3(const ClusterResId *resid, int dead_procno,
											int32 dead_node, ClusterKoAxCleanupV3 *sample);
extern bool cluster_ko_ax_cleanup_claim_v3(const ClusterKoAxCleanupV3 *sample);
extern bool cluster_ko_ax_cleanup_retains_v3(const ClusterKoAxCleanupV3 *sample,
											 const ClusterGrdHolderId *holder);
extern void cluster_ko_ax_cleanup_finish_v3(const ClusterKoAxCleanupV3 *sample);

#define CLUSTER_KO_SHARED_V2_BYTES 160
#define CLUSTER_KO_SHARED_V3_BYTES 240
#define CLUSTER_KO_SHARED_V3_VERSION 3
#define CLUSTER_KO_SHARED_V4_BYTES 240
#define CLUSTER_KO_SHARED_V4_VERSION 4
#define CLUSTER_KO_SHARED_CONTEXT_LIMIT_V2 64
#define CLUSTER_KO_SHARED_MEMBER_BYTES 16
#define CLUSTER_KO_SHARED_REQUEST 1
#define CLUSTER_KO_SHARED_ACK 2
#define CLUSTER_KO_SHARED_REQUEST_STATUS 0
#define CLUSTER_KO_SHARED_DONE 1
#define CLUSTER_KO_SHARED_FAILED 2

/* Values only, never a wire struct. The codec validates representation, not
 * membership, physical flush completion or permission to retire a PI.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct ClusterKoSharedMessageV2 {
	uint16 verb;
	uint16 status;
	uint64 batch_id;
	uint64 epoch;
	uint64 origin_boot;
	uint64 peer_boot;
	ClusterSpaceIdentityKey key;
	uint8 incarnation[16];
	uint16 origin_node;
	uint16 peer_node;
	uint8 members[CLUSTER_KO_SHARED_MEMBER_BYTES];
	uint8 member_digest[32];
} ClusterKoSharedMessageV2;

/*
 * Object-drain v3 identity.  The v2 structural receipt remains a separate
 * legacy contract; it has no relation lock/OID or consumed-grant identity and
 * therefore cannot be accepted as a v3 READY.  Values are encoded explicitly
 * by the v3 codec below; this C layout is not a wire ABI.
 */
typedef struct ClusterKoSharedMessageV3 {
	ClusterKoSharedMessageV2 base;
	ClusterResId ax_resid;
	ClusterGrdHolderId ax_holder;
	uint64 ax_request_id;
	uint64 ax_master_generation;
	int32 ax_master_node;
	uint32 ax_mode;
	uint16 operation;
	uint16 full_fork_mask;
	uint64 space_mutation_token;
} ClusterKoSharedMessageV3;

/* Committed old-incarnation discard has a distinct wire and value type.
 * The object identity is unchanged, but a v3 flush result is not this READY
 * contract. Representation alone proves neither COMMIT nor physical closure.
 * Shared new-relfilenode TRUNCATE uses REWRITE_OLD for the removed identity;
 * the in-place TRUNCATE operation is not part of this contract. */
typedef struct ClusterKoSharedMessageV4 {
	ClusterKoSharedMessageV3 object;
} ClusterKoSharedMessageV4;

/* Last exact local PI identity observed by the native origin checkpoint.
 * Values are diagnostic snapshots only and never grant a retirement or DATA
 * proof.  A source node/boot of -1/0 explicitly means the retained WAL ref
 * could not expose that identity, rather than guessing from a slot number. */
typedef struct ClusterKoOriginCheckpointPendingV1 {
	uint32 registry_slot;
	RelFileLocator locator;
	uint32 forknum;
	uint32 blocknum;
	uint64 binding_generation;
	uint64 local_pi_revision;
	uint32 pcm_state;
	int32 current_holder_node;
	int32 master_holder_node;
	int32 master_node;
	int32 pending_x_requester_node;
	uint32 s_holders_bitmap;
	uint32 pi_holders_bitmap;
	int32 pi_source_node_first;
	int32 pi_source_node_last;
	uint64 pi_source_boot_first;
	uint64 pi_source_boot_last;
	uint16 pi_source_slot_first;
	uint16 pi_source_slot_last;
	uint32 pending_predicate_mask;
	uint64 first_token;
	uint64 last_token;
	bool valid;
} ClusterKoOriginCheckpointPendingV1;

extern bool cluster_ko_origin_checkpoint_pending_identity(ClusterKoOriginCheckpointPendingV1 *out);

/* The original peer owner retains this exact operation through publication.
 * A handle is process-independent, but is neither a READY nor an AX proof. */
typedef enum ClusterKoPeerFenceStateV3 {
	CLUSTER_KO_PEER_FENCE_EMPTY = 0,
	CLUSTER_KO_PEER_FENCE_ACTIVE,
	CLUSTER_KO_PEER_FENCE_READY,
	CLUSTER_KO_PEER_FENCE_COMMITTED
} ClusterKoPeerFenceStateV3;

typedef struct ClusterKoPeerFenceHandleV3 {
	uint32 slot;
	uint64 serial;
} ClusterKoPeerFenceHandleV3;

/* A reference to one entered synchronous directory I/O call. It carries no
 * DATA, grant or retirement authority. End only from the entering process. */
typedef struct ClusterKoDirectoryIoV3 {
	uint32 slot;
	int32 pid;
	uint64 serial;
} ClusterKoDirectoryIoV3;
extern bool cluster_ko_directory_io_begin_v3(RelFileLocator locator, ClusterKoDirectoryIoV3 *out);
extern bool cluster_ko_directory_io_end_v3(const ClusterKoDirectoryIoV3 *call);
/* Purpose-limited identity for the original checkpointer's PI observation.
 * Requires an already entered call; neither this snapshot nor a recheck
 * grants current, DATA completion, deletion or recovery permission. */
typedef struct ClusterKoPiStorageIdentityV3 {
	ClusterKoSharedMessageV3 request;
	ClusterKoDirectoryIoV3 call;
	uint64 serial;
	uint64 route_generation;
	uint64 admission_revision;
	uint64 native_owner; /* Opaque original carrier; never caller-owned. */
	uint32 slot;
	ClusterKoPeerFenceStateV3 state;
	bool origin;
} ClusterKoPiStorageIdentityV3;
extern bool cluster_ko_pi_storage_identity_v3(const ClusterSpaceIdentityKey *key,
											  const uint8 incarnation[16],
											  const ClusterKoDirectoryIoV3 *call,
											  ClusterKoPiStorageIdentityV3 *out);
extern bool cluster_ko_pi_storage_identity_current_v3(const ClusterKoPiStorageIdentityV3 *sample);
/* Positive runtime COMMIT evidence, only for canceling old-locator work.
 * Not a DATA receipt, READY, completed marker, or recovery authorization. */
extern bool cluster_ko_directory_drop_committed_v3(RelFileLocator locator);
/* Stronger than committed: original entered directory calls have drained.
 * Read outside PCM locks; immutable until shared-state reinitialization. */
extern bool cluster_ko_directory_drop_retired_v3(RelFileLocator locator);
/* Exact (locator, incarnation, namespace) retirement query for CTRC drop
 * discharge. Fails closed on zero incarnation, missing namespace, or chain
 * corruption. Reports whether SPACE TOMBSTONED has been proven on disk. */
extern bool cluster_ko_directory_drop_retired_identity_v4(RelFileLocator locator,
														  const uint8 incarnation[16],
														  bool *space_tombstoned_out);
/* Monotonically caches false->true SPACE TOMBSTONED/unlinked-empty disk proof
 * for a retired (locator, incarnation) identity after peer disk verification. */
extern bool cluster_ko_directory_drop_mark_space_tombstoned_v4(RelFileLocator locator,
															   const uint8 incarnation[16]);
/* Dead local bytes/PI only: peer retirement or this backend's exact committed
 * origin discard window. Read outside buffer/PCM locks. Not I/O authority,
 * directory retirement, final SPACE or a completed native deletion. */
extern bool cluster_ko_local_drop_discard_current_v4(RelFileLocator locator);

/* A local admission sample for one locator, not an AX or completion proof.
 * Sample outside mapping/header/PCM locks. Revalidate under the original
 * producer lock immediately before publishing its reference or image. */
typedef struct ClusterKoPeerAdmissionV3 {
	RelFileLocator locator;
	uint64 revision;
	ForkNumber fork;
	BlockNumber block;
	ClusterCtrcCleanerReadScopeV3 cleaner;
	uint64 extension_serial;
	uint64 origin_serial; /* Exact native DROP's final SPACE writer only. */
} ClusterKoPeerAdmissionV3;

extern bool cluster_ko_peer_admission_begin_v3(RelFileLocator locator,
											   ClusterKoPeerAdmissionV3 *out);
/* Wait for a KO admission state/revision change.  The timeout is only a
 * bounded fallback; callers must re-sample the admission predicate after
 * every return and must not turn a timeout into a transaction error. */
extern void cluster_ko_peer_admission_wait(long timeout_ms);
extern bool cluster_ko_peer_admission_current_v3(const ClusterKoPeerAdmissionV3 *admission,
												 RelFileLocator locator);
/* Continuation gate only for an already retained local delivery target.
 * The PCM owner must still prove its exact request/target under entry X.
 * ACTIVE may finish old work; READY/COMMITTED cannot start an installer.
 * Sample outside PCM locks, then revalidate before publishing the claim. */
extern bool cluster_ko_peer_delivery_begin_v3(RelFileLocator locator, uint64 *revision);
extern bool cluster_ko_peer_delivery_current_v3(uint64 revision);
/* Exact native read only. A cleaner sample cannot be consumed by the
 * generic publication predicate above (including CR installation). */
extern bool cluster_ko_peer_read_begin_v3(RelFileLocator locator, ForkNumber fork,
										  BlockNumber block, ClusterKoPeerAdmissionV3 *out);
extern bool cluster_ko_peer_read_current_v3(const ClusterKoPeerAdmissionV3 *admission,
											RelFileLocator locator, ForkNumber fork,
											BlockNumber block);

/* Object admission for an exact current acquisition. This is separate from
 * a read sample and never substitutes for the original PCM/grant checks.
 * Only an already registered finite owner can continue behind a fence. */
typedef struct ClusterKoCurrentAdmissionV3 {
	ClusterKoPeerAdmissionV3 target;
} ClusterKoCurrentAdmissionV3;
extern bool cluster_ko_peer_current_begin_v3(RelFileLocator locator, ForkNumber fork,
											 BlockNumber block, ClusterKoCurrentAdmissionV3 *out);
extern bool cluster_ko_peer_current_valid_v3(const ClusterKoCurrentAdmissionV3 *admission,
											 RelFileLocator locator, ForkNumber fork,
											 BlockNumber block);

/* One finite attempt per original cleaner worker, never a new work queue.
 * These calls run outside buffer/PCM/CTRC locks. */
extern bool cluster_ko_cleaner_enter_v3(RelFileLocator locator,
										const struct ClusterCtrcCleanerReadScopeV3 *scope);
extern void cluster_ko_cleaner_leave_v3(RelFileLocator locator,
										const struct ClusterCtrcCleanerReadScopeV3 *scope);

/* One finite allocation caller, registered before its first SPACE read.
 * Ordinary extension retires after its physical range is materialized.
 * A false begin is waitable only when retry is explicitly true.
 * No IO or current permission is implied. */
extern bool cluster_ko_extend_active_v3(void);
extern bool cluster_ko_extend_begin_v3(RelFileLocator locator, ForkNumber fork, uint64 *serial,
									   bool *retry);
/* Borrow an exact original lifetime without locks, IO or admission waits.
 * A completed range can start another; unfinished work cannot be replaced.
 * The outer caller must end outside content/HW locks, or abort on ERROR and
 * let its original ResourceOwner retain unfinished work after local unwind. */
extern bool cluster_ko_extend_range_begin_v3(RelFileLocator locator, ForkNumber fork,
											 uint64 serial);
extern bool cluster_ko_extend_write_begin_v3(RelFileLocator locator, ForkNumber fork);
extern bool cluster_ko_extend_write_done_v3(RelFileLocator locator, ForkNumber fork);
struct ClusterSpaceReservationChange;
/* Original canonical MAIN reservation only. Memory-only hooks bracket its
 * native WAL mutation; record runs inside the original critical section. */
extern bool cluster_ko_extend_reserve_begin_v3(const ClusterSpaceIdentity *identity);
extern bool cluster_ko_extend_reserve_record_v3(const struct ClusterSpaceReservationChange *change,
												XLogRecPtr lsn);
/* Existing checkpointer owner, one reserved page per call, before producer cut. */
extern bool cluster_ko_extend_recovery_poll_v3(void);
/* Only the selected recovery page; memory-only, no grant or new reservation. */
extern bool cluster_ko_extend_recovery_target_v3(RelFileLocator locator, ForkNumber fork,
												 BlockNumber block);
extern bool cluster_ko_extend_end_v3(uint64 serial);
extern void cluster_ko_extend_abort_v3(uint64 serial);

/* Native MAIN/SPACE construction holds one reference in the same bounded
 * table. A typed SPACE call can borrow only its exact original constructor;
 * its child SPACE extensions retain independent references. No recovery,
 * current, durability or deletion permission is conferred by these calls. */
extern bool cluster_ko_create_begin_v3(RelFileLocator locator, uint64 *serial);
/* Raw destination copy and bulk build share the finite owner/end/abort
 * lifecycle, with SPACE0/1 read admission fixed at registration. */
extern bool cluster_ko_copy_begin_v3(RelFileLocator locator, uint64 *serial);
extern bool cluster_ko_build_begin_v3(RelFileLocator locator, uint64 *serial);
/* Buffered copy additionally selects one original destination block at a
 * time, in order. Selection is outside content locks; the returned sample
 * is consumed by peer_current_valid before WAL/dirty under those locks. */
extern bool cluster_ko_buffer_copy_begin_v3(RelFileLocator locator, ForkNumber fork,
											BlockNumber nblocks, uint64 *serial);
extern bool cluster_ko_buffer_copy_target_v3(RelFileLocator locator, uint64 serial, ForkNumber fork,
											 BlockNumber block, ClusterKoCurrentAdmissionV3 *out);
extern bool cluster_ko_create_current_v3(RelFileLocator locator, uint64 *serial);
extern bool cluster_ko_create_write_begin_v3(RelFileLocator locator, uint64 serial);
extern bool cluster_ko_create_end_v3(uint64 serial, bool complete);
extern void cluster_ko_create_abort_v3(uint64 serial);

extern bool cluster_ko_peer_holder_begin_v3(const ClusterKoPeerFenceHandleV3 *handle);
extern bool cluster_ko_peer_holder_result_v3(const ClusterKoPeerFenceHandleV3 *handle,
											 ClusterGrdHolderObservation *observation,
											 LOCKMODE *mode);
extern bool cluster_ko_peer_fence_begin_v3(const ClusterKoSharedMessageV3 *request,
										   ClusterKoPeerFenceHandleV3 *handle,
										   ClusterKoPeerFenceStateV3 *state);
/* Consumes the original SI owner's recorded physical completion and stable
 * complete local scan. Neither a handle nor an empty queue can create READY. */
extern bool cluster_ko_peer_fence_ready_v3(const ClusterKoSharedMessageV3 *request,
										   const ClusterKoPeerFenceHandleV3 *handle);
/* SI-owner pressure tick.  It may reclaim only a fully quiesced COMMITTED
 * fence or a READY fence whose exact AX holder query proves ABSENT; a single
 * absent observation is never sufficient without the complete local cut. */
extern bool cluster_ko_peer_fence_gc_tick_v3(void);
/* Sample once before the original relation request's S3 reservation. Zero is
 * unsampled; UINT64_MAX is an unusable sample that must not be refreshed. */
extern uint64 cluster_ko_peer_fence_request_sample_v3(void);
/* Only the original S5 consumer may retire a passive fence, before consuming
 * its exact, locally promoted grant. Master dispatch is not acceptance. */
extern bool cluster_ko_peer_fence_fresh_grant_v3(const struct ClusterLockAcquireRequest *request);
/* Only the authenticated transaction-publication consumer may call this.
 * No matching operation is an idempotent no-op, never a new READY proof. */
extern bool cluster_ko_peer_commit_v3(int32 source_node, uint64 epoch, uint64 origin_boot,
									  uint64 peer_boot, uint64 batch_id);

#define CLUSTER_KO_SHARED_V3_OPERATION_DROP 1
#define CLUSTER_KO_SHARED_V3_OPERATION_TRUNCATE 2
#define CLUSTER_KO_SHARED_V3_OPERATION_REWRITE_OLD 3
#define CLUSTER_KO_SHARED_V3_FULL_FORK_MASK                                                        \
	((uint16)((UINT32_C(1) << (MAX_FORKNUM + 1)) - UINT32_C(1)))

/* Exact length, little-endian, unaligned buffers accepted. Refusal preserves
 * output; overlapping input and output is refused. Nonshared legacy payloads
 * below remain separate and are never accepted by these shared codecs. */
extern bool cluster_ko_shared_encode_v2(const ClusterKoSharedMessageV2 *message, void *bytes,
										size_t length);
extern bool cluster_ko_shared_decode_v2(const void *bytes, size_t length,
										ClusterKoSharedMessageV2 *out);
extern bool cluster_ko_shared_ack_matches_v2(const ClusterKoSharedMessageV2 *request,
											 const ClusterKoSharedMessageV2 *ack);
extern bool cluster_ko_shared_encode_v3(const ClusterKoSharedMessageV3 *message, void *bytes,
										size_t length);
extern bool cluster_ko_shared_decode_v3(const void *bytes, size_t length,
										ClusterKoSharedMessageV3 *out);
extern bool cluster_ko_shared_ack_matches_v3(const ClusterKoSharedMessageV3 *request,
											 const ClusterKoSharedMessageV3 *ack);
/* Full operation identity for DONE or FAILED; matching FAILED is never a
 * successful ACK. Consumers must retain its negative polarity. */
extern bool cluster_ko_shared_result_matches_v3(const ClusterKoSharedMessageV3 *request,
												const ClusterKoSharedMessageV3 *result);

/* PKO4 committed-discard codec; no v2/v3 frame fallback is permitted. */
extern bool cluster_ko_shared_encode_v4(const ClusterKoSharedMessageV4 *message, void *bytes,
										size_t length);
extern bool cluster_ko_shared_decode_v4(const void *bytes, size_t length,
										ClusterKoSharedMessageV4 *out);
extern bool cluster_ko_shared_result_matches_v4(const ClusterKoSharedMessageV4 *request,
												const ClusterKoSharedMessageV4 *result);
extern bool cluster_ko_shared_ack_matches_v4(const ClusterKoSharedMessageV4 *request,
											 const ClusterKoSharedMessageV4 *ack);
#endif

#ifndef FRONTEND

#include "cluster/cluster_ic_envelope.h" /* ClusterICEnvelope */

/* ---- wire ABI (KO_FLUSH fanout + apply-after-drop ACK; §3.6) -------- */

/*
 * KoFlushHeader -- PGRAC_IC_MSG_KO_FLUSH payload (dropping node -> each alive
 * peer).  The peer must flush + drop ALL of the relfilenode's buffers and reply
 * KO_FLUSH_ACK only AFTER the drop completes (apply-after-drop, KO-M6).
 *
 *   batch_id     -- ack_wait correlation id (shared 2.39 allocator, KO-B2)
 *   epoch        -- exact request configuration, retained through peer I/O
 *   db/rel/spc   -- the relfilenode triple to drop
 *   source_node  -- the dropping node (where to send KO_FLUSH_ACK)
 */
typedef struct KoFlushHeader {
	uint64 batch_id;   /*  8B [ 0,  8) */
	uint64 epoch;	   /*  8B [ 8, 16) HC100 */
	uint32 db_oid;	   /*  4B [16, 20) relfilenode triple */
	uint32 rel_number; /*  4B [20, 24) */
	uint32 spc_oid;	   /*  4B [24, 28) */
	int32 source_node; /*  4B [28, 32) where to ACK */
} KoFlushHeader;

StaticAssertDecl(sizeof(KoFlushHeader) == 32, "spec-5.7 D6 KoFlushHeader wire ABI 32B fixed");

/*
 * KoFlushAckStatus -- only DONE counts as fulfilled (KO-M6).  A peer that could
 * not drop the buffers either sends FAILED or sends nothing; both leave the
 * enqueuer to time out and fail closed (53RAA).  There is deliberately NO
 * "reset-pending" equivalent: SIResetAll does not drop buffer-pool dirty pages,
 * so it would not satisfy the KO barrier.
 */
typedef enum KoFlushAckStatus {
	KO_FLUSH_ACK_DONE = 0,	 /* peer really dropped the buffers (apply-after-drop) */
	KO_FLUSH_ACK_FAILED = 1, /* peer could not drop -> NOT fulfilled (enqueuer 53RAA) */
} KoFlushAckStatus;

/*
 * KoFlushAckHeader -- PGRAC_IC_MSG_KO_FLUSH_ACK payload (peer -> dropping node).
 * Sent ONLY after the peer has really dropped the relfilenode's buffers;
 * shared forks must first be synchronized.  The epoch echoes the request,
 * and a reconfiguration during the work prevents a successful ACK.
 */
typedef struct KoFlushAckHeader {
	uint64 batch_id;  /*  8B [ 0,  8) echo of the KO_FLUSH batch_id */
	uint64 epoch;	  /*  8B [ 8, 16) HC100 */
	int32 acker_node; /*  4B [16, 20) the peer that dropped + ACK'd */
	uint16 status;	  /*  2B [20, 22) KoFlushAckStatus */
	uint16 flags;	  /*  2B [22, 24) reserved (must be 0) */
} KoFlushAckHeader;

StaticAssertDecl(sizeof(KoFlushAckHeader) == 24, "spec-5.7 D6 KoFlushAckHeader wire ABI 24B fixed");

/* HC139-style producer masks: both KO wire envelopes are sent by LMON draining
 * the GRD outbound ring (tier1 fds are LMON-owned).  KO_FLUSH is enqueued by the
 * dropping backend; KO_FLUSH_ACK is enqueued by the SI Broadcaster aux after the
 * drop -- but the SEND (cluster_ic_send_envelope) always runs in LMON. */
#define CLUSTER_IC_PRODUCER_KO_FLUSH ((uint32)((1u << B_BACKEND) | (1u << B_LMON)))
#define CLUSTER_IC_PRODUCER_KO_FLUSH_ACK ((uint32)(1u << B_LMON))

/* ---- enqueuer wrapper (the §3.5/§3.6 barrier) ---------------------- */

/*
 * cluster_ko_flush_and_wait_ack -- §3.5 KO-M1: before a relation's storage is
 * physically removed/truncated, make every alive peer flush + drop the
 * relfilenode's buffers and ACK.  Acquires KO(X) on the relfilenode (serialise
 * concurrent drops), fanouts PGRAC_IC_MSG_KO_FLUSH to each alive peer, and waits
 * (apply-after-drop) until every peer has ACK'd DONE.  Returns normally when the
 * barrier is satisfied (including the no-op cases: KO disabled, single node, temp
 * relation, or no alive peers).  ereport(ERROR 53RAA) if any alive peer does not
 * ACK in time / is unreachable / the KO(X) lease cannot be guaranteed -- never
 * proceeds to the physical op with a peer still holding dirty buffers (8.A).
 *
 * Pre-commit, under the relation's cross-node AccessExclusiveLock (spec-5.3 TM),
 * so no peer can re-dirty the relfilenode after the flush; the peer FLUSHES dirty
 * buffers to shared storage before invalidating them, so a rolled-back DROP loses
 * no data.
 */
extern void cluster_ko_flush_and_wait_ack(RelFileLocator rlocator, char relpersistence);
/* R2 relation entry: bind the v3 barrier to the caller's registered AX grant. */
extern void cluster_ko_flush_and_wait_ack_relation(struct RelationData *rel, char relpersistence,
												   uint16 operation);

#ifdef USE_PGRAC_CLUSTER
/* Original operation's process/ResourceOwner-local handle. The caller still
 * holds exclusive relation lifecycle authority. A v3 registration may retain
 * the handle before its barrier; completion consumers still require the
 * original completed operation. Release before its owner ends, on every exit.
 * These APIs certify only the KO scope, never a
 * commit, a durable structural effect, an ancestor chain or PI retirement.
 * Direct begin binds CurrentResourceOwner. The native shared DDL wrapper
 * retains its completion with CurTransactionResourceOwner for SPACE. */
typedef struct ClusterKoCompletionV2 ClusterKoCompletionV2;
/* The original committed backend's entered SPACE call, never general I/O. */
extern bool cluster_ko_native_space_current_v4(const ClusterKoCompletionV2 *completion,
											   const ClusterKoDirectoryIoV3 *call,
											   const ClusterSpaceIdentity *expected);
/* Successful subtransaction cleanup transfers this original handle to its
 * parent ResourceOwner. Native observed handles span top-level commit's
 * pending deletes; all others end at the original ResourceOwner cleanup.
 * Neither is a persistent or background structural-retirement certificate. */
extern bool cluster_ko_shared_begin_v2(RelFileLocator rlocator, char relpersistence,
									   ClusterKoCompletionV2 **out);
/* Original native DDL -> SPACE owner, before its first structural change.
 * Takes an existing native-wrapper completion exactly once in that exact
 * transaction (including its portal owners). No allocation, page I/O or
 * second barrier. Refusal leaves out unchanged. */
extern bool cluster_ko_shared_claim_v2(const ClusterSpaceIdentityKey *key,
									   const uint8 incarnation[16], ClusterKoCompletionV2 **out);
/* Native structural record preparation: the locked old SPACE identity and
 * action must match the original operation. An unsent v3 DROP/REWRITE_OLD
 * registration can prepare TOMBSTONE only; it is not write permission.
 * V3 keeps its exact local AX binding. Identity-only v2 cannot consume v3. */
extern bool cluster_ko_shared_claim_structure(const ClusterSpaceIdentity *identity,
											  ClusterSpaceWalAction action,
											  ClusterKoCompletionV2 **out);
/* Read the original claimed native purpose before COMMIT. This does not
 * confer physical write permission; an unknown/mismatched owner refuses. */
extern bool cluster_ko_shared_drop_prepare_mode_v4(const ClusterKoCompletionV2 *completion,
												   bool *committed_discard);
/* Outside critical sections, validate the claimed operation's completed
 * barrier before physical write. The SPACE owner checks this before reacquiring
 * its pages and after revalidating their exact typed predecessor under lock. */
extern bool cluster_ko_shared_drop_write_current(const ClusterKoCompletionV2 *completion,
												 const ClusterSpaceIdentity *identity);
struct ClusterPageWalBindingV1;
/* Original SPACE finish, after both pages have an exact durable observation.
 * Saves only that observation in the already reserved native handle. This is
 * not COMMIT, durable unlink, per-PI ancestry or retirement authority. */
extern bool cluster_ko_shared_observe_space_v2(ClusterKoCompletionV2 *completion,
											   const struct ClusterPageWalBindingV1 *terminal,
											   const void *wal, Size wal_length);
extern bool cluster_ko_shared_space_observation_v2(const ClusterKoCompletionV2 *completion,
												   struct ClusterPageWalBindingV1 *terminal,
												   void *wal, Size wal_length);
/* Original native TRUNCATE finish only, after the inherited base and every
 * physical shrink have been synced and the SPACE observation is saved.
 * This records a local physical effect, not COMMIT or PI retirement. DROP
 * needs its separate post-commit storage owner and cannot use this entry. */
extern bool cluster_ko_shared_observe_truncate_v2(ClusterKoCompletionV2 *completion);
extern bool cluster_ko_shared_truncate_observation_v2(const ClusterKoCompletionV2 *completion,
													  struct ClusterPageWalBindingV1 *terminal,
													  void *wal, Size wal_length);
/* Original postcommit pending-delete storage owner only, after durable MAIN
 * reservation, auxiliary-fork removal and directory sync for this exact
 * TOMBSTONE. Records one local physical result in the original opaque handle;
 * it grants neither PI retirement nor a new lifetime. */
extern bool cluster_ko_shared_observe_drop_v2(ClusterKoCompletionV2 *completion);
struct ClusterPiWritebackFactV2;
/* Project a completed native TRUNCATE or durable postcommit DROP for its
 * original peer. This relation offer contains no page/master cut and grants
 * no retirement. The original transaction still owns and cleans the handle;
 * a raw value cannot extend that lifetime. Each action needs its original
 * physical owner observation; a SPACE-only result is never sufficient. */
extern bool cluster_ko_shared_structure_offer_v2(const ClusterKoCompletionV2 *completion,
												 int32 peer, struct ClusterPiWritebackFactV2 *out);
/* Transfer the actual committed native result from its preallocated original
 * owner into the bounded KO region (or its still-reserved direct-API slot).
 * Full preserves the handle and every proof for retry; success consumes it.
 * Transaction/backend exit must then preserve the shared obligation. No caller
 * activates this until the producer preserves retries and the original
 * background consumer can finish every page responsibility. */
extern bool cluster_ko_shared_structure_handoff_v2(ClusterKoCompletionV2 **completion);
struct ClusterPiWritebackNoticeV1;
/* Accept only the original authenticated relation-offer notice. A positive
 * result means the original KO region owns the responsibility, not that any
 * page, PI, retained WAL or locator may be retired. Full/conflicting slots
 * refuse without replacing an existing obligation; exact retries are idempotent. */
extern bool cluster_ko_shared_structure_accept_v2(const struct ClusterPiWritebackNoticeV1 *notice,
												  uint32 index);
/* Read an exact local/imported result's original peer scope. The page owner
 * must separately prove its sealed ancestry and current master cut. */
extern bool cluster_ko_shared_structure_peer_v2(uint32 slot, uint64 serial, int32 peer,
												ClusterKoSharedMessageV2 *out);
/* Original background owner, including a one-member cohort. Exact slot and
 * serial name an already handed-off result, never a raw receipt constructor.
 * Refusal preserves both outputs; no peer request is fabricated. */
extern bool cluster_ko_shared_structure_observation_v2(uint32 slot, uint64 serial,
													   struct ClusterPageWalBindingV1 *terminal,
													   void *wal, Size wal_length);
/* Bounded original-owner scan for local page work, including imported
 * results and a one-member cohort. Success advances cursor to slot + 1;
 * the serial/terminal are observations, never page or retirement proofs.
 * Refusal leaves every output and every shared obligation unchanged. */
extern bool cluster_ko_shared_structure_next_v2(uint32 *cursor, uint64 *serial,
												struct ClusterPageWalBindingV1 *terminal);
typedef enum ClusterKoStructurePollV2 {
	CLUSTER_KO_STRUCTURE_INVALID,
	CLUSTER_KO_STRUCTURE_PENDING,
	CLUSTER_KO_STRUCTURE_PROGRESS,
	CLUSTER_KO_STRUCTURE_RELEASED
} ClusterKoStructurePollV2;
/* Native COMMIT tail only. Uses the continuation reserved before the original
 * SPACE modification; consumes the private handle without allocation, I/O or
 * an active-slot wait. An undurable DROP is retained but cannot emit receipts.
 * Stale committed proof is retained, never made current by this transfer.
 * Native callers remain unactivated until the original physical owner and
 * postcommit cleanup are connected in the same delivery. */
extern bool cluster_ko_shared_native_handoff_v2(ClusterKoCompletionV2 **completion);
/* Native irreversible COMMIT only, before callbacks and resource cleanup.
 * Transfer preallocated work while retaining the original pending-delete
 * handle. Disabled until the full structural protocol is advertised. */
extern void cluster_ko_shared_native_commit_v2(void);
extern void cluster_ko_shared_native_publication_v3(void);
struct ClusterSpaceDropState;
extern void cluster_ko_shared_native_window_v4(const struct ClusterSpaceDropState *space_drop);
/* Native smgr only, after DropRelationsAllBuffers returns for this locator.
 * Releases only the original local-buffer gate, never physical durability. */
extern void cluster_ko_shared_native_drop_buffers_released_v2(RelFileLocator locator);
/* Native smgr only, immediately before DropRelationsAllBuffers. This
 * handoff does not claim invalidation; the following callback must still
 * publish buffers_released for the same continuation. */
extern bool cluster_ko_shared_native_prepare_drop_v2(RelFileLocator locator);
/* True suppresses the backend's obsolete pathname operation, even with a
 * now-stale cut. It conveys no physical completion or reuse permission. */
extern bool cluster_ko_shared_native_drop_deferred_v2(RelFileLocator locator);
/* One original checkpointer step into the existing bounded active region.
 * INVALID/stale and PENDING/full retain all work. RELEASED means no pending
 * native continuation, not completion of active work, PI or recovery windows. */
extern ClusterKoStructurePollV2 cluster_ko_shared_native_promote_v2(void);
/* One checkpointer tick: at most one promotion and one physical attempt.
 * True is actual progress, not permission to ignore any remaining work. */
extern bool cluster_ko_shared_native_poll_v2(void);
/* Original checkpointer only. One process-bound work item for an already
 * committed, promoted DROP. The bounded cursor skips other active work.
 * storage_bytes reserves the storage consumer's fixed fd/inode/stage carrier
 * before its first I/O; retries must request the same size. Neither begin nor
 * state creates a physical completion. Failed calls preserve all outputs. */
typedef struct ClusterKoDropWorkV2 ClusterKoDropWorkV2;
extern bool cluster_ko_shared_drop_work_begin_v2(uint32 *cursor, Size storage_bytes,
												 ClusterKoDropWorkV2 **out);
extern void *cluster_ko_shared_drop_work_state_v2(const ClusterKoDropWorkV2 *work,
												  Size storage_bytes);
extern bool cluster_ko_shared_drop_work_read_v2(const ClusterKoDropWorkV2 *work,
												struct ClusterPageWalBindingV1 *terminal, void *wal,
												Size wal_length);
/* Revalidate immediately before each physical step. State survives a failed
 * step and ordinary ResourceOwner cleanup; a different executor cannot adopt
 * unknown partial I/O. Process loss remains the retained-WAL recovery owner's
 * responsibility, never a reason to treat a missing path as completed. */
extern bool cluster_ko_shared_drop_work_revalidate_v2(const ClusterKoDropWorkV2 *work);
/* Irreversible cleanup-only access for the original PID/ResourceOwner, even
 * after its cut is lost. The caller may close only the already retained raw
 * resources; no pathname operation, sync or physical-success publication.
 * The local state and shared pending/executor remain retained for recovery.
 * An exact unchanged shared context receives only a negative diagnostic:
 * normal-stop must fail for recovery instead of waiting for impossible work.
 * An abandoned work can never read, revalidate or finish again. */
extern void *cluster_ko_shared_drop_work_abandon_v2(ClusterKoDropWorkV2 *work, Size storage_bytes);
/* One original work whose context/epoch/boot was positively replaced, or
 * which is already abandoned. Transient admission failure does not qualify.
 * Success abandons the work and advances the bounded cursor. Refusal leaves
 * outputs unchanged; use abandon_v2 to access its cleanup-only carrier. */
extern bool cluster_ko_shared_drop_work_abandon_next_v2(uint32 *cursor, Size storage_bytes,
														ClusterKoDropWorkV2 **out);
/* Only the original storage consumer's durable-success branch may call this:
 * MAIN reservation, auxiliary removals and directory sync must be complete,
 * exact identities checked, and successful physical resources closed. A
 * failed call keeps that same result carrier for retry, without repeating
 * pathname operations. Success consumes the work, admits the original
 * structural PI consumer, and grants no MAIN/WAL reclamation authority. */
extern bool cluster_ko_shared_drop_work_finish_v2(ClusterKoDropWorkV2 **work);

/* Volatile diagnostics of the original CP file responsibility; no authority. */
typedef struct ClusterKoDropTraceV1 {
	RelFileLocator locator;
	uint32 slot;
	int32 pid;
	uint64 serial, batch;
	uint32 operation;
	uint32 phase, step, provider_step, cursor, prefix_cursor, local_result;
	uint32 gate_phase;
	uint64 revision, current_revision, gate_formation, gate_freeze, selections;
	int64 observed_pg_us, last_progress_pg_us;
	int32 forknum, io_error;
	bool observed, gate_observed, io_attempted, drop_pending, failed;
} ClusterKoDropTraceV1;

#define CLUSTER_KO_DROP_TRACE_CONTEXT 1
#define CLUSTER_KO_DROP_TRACE_LOCAL 2
#define CLUSTER_KO_DROP_TRACE_PROVIDER 3
#define CLUSTER_KO_DROP_TRACE_FINISH 4

extern bool cluster_ko_drop_pending_v1(ClusterKoDropTraceV1 *out);
/* Passive per-instance records, joined across node logs; no remote authority. */
extern void cluster_ko_normal_stop_trace_v1(void);
extern void cluster_ko_drop_work_note_v1(ClusterKoDropWorkV2 *work, uint32 phase, uint32 step,
										 ForkNumber fork, bool io_attempted, int io_error);
/* End only this node's original background work, after its complete local
 * responsibility scan and, for an origin, all peer ownership handoffs.
 * Other accepted owners retain their own work. No global retirement or
 * WAL/locator reclamation certificate is produced. */
extern ClusterKoStructurePollV2 cluster_ko_shared_structure_finish_local_v2(uint32 slot,
																			uint64 serial);
/* Bounded read-only background scan, starting at *cursor (initially zero).
 * On success cursor becomes selected slot + 1 and serial identifies that
 * original slot lifetime. Only an actual remote peer gets a wire offer.
 * Refusal preserves all outputs and never cancels a stale obligation. No
 * acknowledgement, PI retirement or GC authority is returned here. */
extern bool cluster_ko_shared_structure_offer_next_v2(uint32 *cursor, int32 peer, uint64 *serial,
													  struct ClusterPiWritebackFactV2 *out);
struct ClusterPiWritebackJobV1;
/* Record only a peer's acceptance from the original completed opaque job.
 * The exact shared slot remains owned; this is neither per-page retirement
 * nor permission to release a KO slot, retained WAL or a locator. */
extern bool
cluster_ko_shared_structure_offer_complete_v2(uint32 slot, uint64 serial,
											  const struct ClusterPiWritebackJobV1 *job);
/* Reproject an original request inside its unchanged member/boot cut for a
 * background recipient. Sending back to the origin retains the original
 * origin -> master request, never a self request. This only returns wire
 * values: it cannot create a completion, an authenticated notice or PI/GC
 * authority. Refusal leaves out unchanged and performs no page or network I/O. */
extern bool cluster_ko_shared_peer_projection_v2(const ClusterKoSharedMessageV2 *request,
												 int32 peer, ClusterKoSharedMessageV2 *out);
/* Read-only full cohort/namespace/peer-cut check, also usable by a third
 * member serving as the page master. This grants no KO completion, notice,
 * disposal or GC authority and does not relax KO ingress endpoint checks. */
extern bool cluster_ko_shared_cut_current_v2(const ClusterKoSharedMessageV2 *request);
/* Borrow the original native COMMIT-DROP owner after the top commit callback
 * and before pending-delete cleanup ends. This is not a physical deletion or
 * PI certificate.
 * Refusal preserves out. The original transaction tail cancels these local
 * handles; no background lifetime is activated by this interface. */
extern bool cluster_ko_shared_pending_drop_v2(RelFileLocator locator, ClusterKoCompletionV2 **out);
extern void cluster_ko_shared_postcommit_cleanup_v2(void);
extern bool cluster_ko_shared_covers_v2(const ClusterKoCompletionV2 *completion,
										const ClusterSpaceIdentityKey *key,
										const uint8 incarnation[16]);
/* Only actual remote members have a wire projection; a one-member barrier
 * has a local completion but cannot fabricate a peer request or ACK. */
extern bool cluster_ko_shared_read_v2(const ClusterKoCompletionV2 *completion, int32 peer,
									  ClusterKoSharedMessageV2 *out);
extern void cluster_ko_shared_release_v2(ClusterKoCompletionV2 **completion);
#endif

/* ---- shmem region (counters + the SPSC peer inbound ring) ---------- */
extern Size cluster_ko_shmem_size(void);
extern void cluster_ko_shmem_init(void);
extern void cluster_ko_shmem_register(void);

/* ---- IC msg type registration + inbound handlers ------------------- */
extern void cluster_ko_register_ic_msg_types(void);
extern void cluster_ko_flush_request_handler(const ClusterICEnvelope *env, const void *payload);
extern void cluster_ko_flush_ack_handler(const ClusterICEnvelope *env, const void *payload);

/*
 * cluster_ko_drain_inbound_and_apply -- SI Broadcaster aux drain hook (KO-B1
 * peer side).  Drains the KO inbound ring and, for each request, flushes + drops
 * the relfilenode's buffers locally and THEN enqueues a KO_FLUSH_ACK (DONE).
 * Runs in the aux process (off the LMON heartbeat path) because the drop is a
 * full buffer-pool scan.
 */
/* True only when an inbound item or the original bounded peer owner advanced.
 * No progress means the SI loop may wait for another owner or input. */
extern bool cluster_ko_drain_inbound_and_apply(void);
/* Original SI error owner, after its LWLocks/pins have been released and
 * before FlushErrorState. Records only the exact active v3 attempt. */
extern void cluster_ko_peer_apply_error_v3(int sqlerrcode);
/* Original LMON drains the shared-only fixed frame queue, outside locks. */
extern void cluster_ko_lmon_tick_v2(void);

/* ---- observability counters (dump_ko; surfaced by pg_cluster_state) - */
typedef enum ClusterKoOriginCheckpointReason {
	CLUSTER_KO_ORIGIN_REASON_PROGRESS = 0,
	CLUSTER_KO_ORIGIN_REASON_CUT_CURRENT,
	CLUSTER_KO_ORIGIN_REASON_PEER_REVISION,
	CLUSTER_KO_ORIGIN_REASON_GATE_NOT_OPEN,
	CLUSTER_KO_ORIGIN_REASON_GATE_CHANGED,
	CLUSTER_KO_ORIGIN_REASON_CTRC_NOT_READY,
	CLUSTER_KO_ORIGIN_REASON_CLEANER_PENDING,
	CLUSTER_KO_ORIGIN_REASON_EXTEND_PENDING,
	CLUSTER_KO_ORIGIN_REASON_DRAIN_WAIT,
	CLUSTER_KO_ORIGIN_REASON_DRAIN_MORE,
	CLUSTER_KO_ORIGIN_REASON_DRAIN_REDIRTIED,
	CLUSTER_KO_ORIGIN_REASON_PI_SCAN_PENDING,
	CLUSTER_KO_ORIGIN_REASON_PI_SCAN_MORE,
	CLUSTER_KO_ORIGIN_REASON_WB_NOT_CLOSED,
	CLUSTER_KO_ORIGIN_REASON_WB_REVISION,
	CLUSTER_KO_ORIGIN_REASON_CONTEXT_CHANGED,
	CLUSTER_KO_ORIGIN_REASON_COUNT
} ClusterKoOriginCheckpointReason;

/* Diagnostic copies only: none of these values grants discard or I/O authority.
 * The subsystem copies its rejected tuple while holding its existing locks;
 * the origin logs it only after those locks have been released. */
typedef struct ClusterKoDiscardDetailV1 {
	RelFileLocator locator;
	int32 forknum;
	uint32 blocknum;
	uint32 slot;
	int32 pid;
	uint32 source;
	uint32 state;
	uint32 refs;
	uint32 flags;
	uint32 predicate_mask;
	uint32 projection; /* bit 0 LOCAL, bit 1 local PI, bit 2 DIRECTORY */
	int32 current_holder_node;
	uint32 s_holders;
	uint32 s_holder_refs;
	uint32 local_owner_state;
	uint32 round_phase;
	uint32 send_pending;
	uint32 delivery_buffer_id_plus_one;
	uint64 delivery_executor_purpose;
	uint64 revision;
	uint64 value;
	uint64 value2;
	bool valid;
} ClusterKoDiscardDetailV1;

#define CLUSTER_KO_DISCARD_BUFFER 1
#define CLUSTER_KO_DISCARD_DIRECTORY_IO 2
#define CLUSTER_KO_DISCARD_EXTEND 3
#define CLUSTER_KO_DISCARD_CLEANER 4
#define CLUSTER_KO_DISCARD_PCM 5
#define CLUSTER_KO_DISCARD_WB 6

typedef enum ClusterKoOriginDiscardReason {
	CLUSTER_KO_DISCARD_PEER_REVISION,
	CLUSTER_KO_DISCARD_DIRECTORY_PENDING,
	CLUSTER_KO_DISCARD_EXTEND_PENDING,
	CLUSTER_KO_DISCARD_CLEANER_PENDING,
	CLUSTER_KO_DISCARD_BUFFER_MORE,
	CLUSTER_KO_DISCARD_BUFFER_WAIT,
	CLUSTER_KO_DISCARD_BUFFER_CUT,
	CLUSTER_KO_DISCARD_BUFFER_PENDING,
	CLUSTER_KO_DISCARD_PI_MORE,
	CLUSTER_KO_DISCARD_PI_PENDING,
	CLUSTER_KO_DISCARD_WB_NOT_CLOSED,
	CLUSTER_KO_DISCARD_FINAL_CUT,
	CLUSTER_KO_DISCARD_WB_REVISION,
	CLUSTER_KO_DISCARD_FINAL_PENDING,
	CLUSTER_KO_DISCARD_REASON_COUNT
} ClusterKoOriginDiscardReason;

extern void cluster_ko_origin_discard_detail_v1(const ClusterKoDiscardDetailV1 *detail);
extern uint64 cluster_ko_origin_discard_count(const char *reason);
extern const char *cluster_ko_origin_discard_reason_name(int reason);

/* Diagnostic copies, never authority or a wire record. Zero means no failure. */
typedef enum ClusterKoNativeFailureReason {
	CLUSTER_KO_NATIVE_FAIL_NONE,
	CLUSTER_KO_NATIVE_FAIL_PUBLISH,
	CLUSTER_KO_NATIVE_FAIL_PUBLISH_IDENTITY,
	CLUSTER_KO_NATIVE_FAIL_REGISTRATION,
	CLUSTER_KO_NATIVE_FAIL_PUBLICATION,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_OWNER,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_WAIT,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_DISCARD,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_SPACE,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_CLOSE,
	CLUSTER_KO_NATIVE_FAIL_WINDOW_ERROR,
	CLUSTER_KO_NATIVE_FAIL_ABANDON,
	CLUSTER_KO_NATIVE_FAIL_PROMOTION_CUT,
	CLUSTER_KO_NATIVE_FAIL_UNTRACKED,
	CLUSTER_KO_NATIVE_FAIL_COUNT
} ClusterKoNativeFailureReason;

typedef enum ClusterKoNativeFailureStage {
	CLUSTER_KO_NATIVE_STAGE_NONE,
	CLUSTER_KO_NATIVE_STAGE_OWNER,
	CLUSTER_KO_NATIVE_STAGE_WAIT,
	CLUSTER_KO_NATIVE_STAGE_DISCARD,
	CLUSTER_KO_NATIVE_STAGE_SPACE,
	CLUSTER_KO_NATIVE_STAGE_CLOSE,
	CLUSTER_KO_NATIVE_STAGE_ABANDON,
	CLUSTER_KO_NATIVE_STAGE_PUBLISH,
	CLUSTER_KO_NATIVE_STAGE_PUBLISH_IDENTITY,
	CLUSTER_KO_NATIVE_STAGE_REGISTRATION,
	CLUSTER_KO_NATIVE_STAGE_PUBLICATION,
	CLUSTER_KO_NATIVE_STAGE_PROMOTE
} ClusterKoNativeFailureStage;

/* Diagnostic-only final SPACE substages; stable IDs, never authority. */
typedef enum ClusterKoNativeSpaceStage {
	CLUSTER_KO_NATIVE_SPACE_NONE,
	CLUSTER_KO_NATIVE_SPACE_ENTERED_IO,
	CLUSTER_KO_NATIVE_SPACE_COMMIT,
	CLUSTER_KO_NATIVE_SPACE_CURRENT,
	CLUSTER_KO_NATIVE_SPACE_INPUT,
	CLUSTER_KO_NATIVE_SPACE_PUBLICATION,
	CLUSTER_KO_NATIVE_SPACE_READBACK,
	CLUSTER_KO_NATIVE_SPACE_POSTCHECK,
	CLUSTER_KO_NATIVE_SPACE_IO_END
} ClusterKoNativeSpaceStage;

/* Stable IDs for the seven original recovery_required writes. */
typedef enum ClusterKoNativeFailureSite {
	CLUSTER_KO_NATIVE_SITE_ABANDON = 1,
	CLUSTER_KO_NATIVE_SITE_PUBLISH,
	CLUSTER_KO_NATIVE_SITE_PUBLISH_IDENTITY,
	CLUSTER_KO_NATIVE_SITE_REGISTRATION,
	CLUSTER_KO_NATIVE_SITE_PUBLICATION,
	CLUSTER_KO_NATIVE_SITE_PROMOTE,
	CLUSTER_KO_NATIVE_SITE_WINDOW
} ClusterKoNativeFailureSite;

#define CLUSTER_KO_NATIVE_ERROR_SUMMARY_BYTES 192

typedef struct ClusterKoNativeFailureV1 {
	uint32 reason, stage, site, space_stage;
	char error_message[CLUSTER_KO_NATIVE_ERROR_SUMMARY_BYTES];
	int32 sqlerrcode, pid, producer_pid;
	uint32 slot, operation;
	int64 captured_pg_us;
	RelFileLocator locator;
	uint64 serial, batch, epoch, drop_identity_serial, revision;
	uint32 drop_identity, identity_state;
	/* work: publication/predelete/buffers/recovery, low bit first. */
	uint32 work_flags, owner_flags, context_flags, entry_flags, matches, handoff;
	uint16 sent_peers, sending_peers, uncertain_peers, done_peers, failed_peers;
	uint64 terminal_start, terminal_end, source_thread, source_boot, mutation_token;
	uint32 source_timeline;
} ClusterKoNativeFailureV1;

extern const char *cluster_ko_native_failure_reason_name(int reason);
extern const char *cluster_ko_native_failure_stage_name(int stage);
extern uint64 cluster_ko_native_failure_count(const char *reason);
extern bool cluster_ko_native_failure_first(const char *reason, ClusterKoNativeFailureV1 *out);


extern uint64 cluster_ko_flush_count(void);		   /* barriers initiated (enqueuer) */
extern uint64 cluster_ko_ack_received_count(void); /* peer DONE ACKs recorded (enqueuer) */
extern uint64 cluster_ko_failclosed_count(void);   /* 53RAA fail-closed (enqueuer) */
extern uint64 cluster_ko_native_count(void);	   /* no-op: single-node / no peer / private */
extern uint64 cluster_ko_lockfail_count(void); /* KO(X) acquire failed (best-effort; barrier ran) */
extern uint64 cluster_ko_peer_apply_count(void);   /* flush+drop applied + ACK'd (peer) */
extern uint64 cluster_ko_inbound_full_count(void); /* KO inbound ring full (peer -> no ACK) */
extern uint64 cluster_ko_origin_checkpoint_restart_count(const char *reason);
extern uint64 cluster_ko_origin_checkpoint_wait_count(const char *reason);
extern const char *cluster_ko_origin_checkpoint_reason_name(ClusterKoOriginCheckpointReason reason);

#endif /* !FRONTEND */

#endif /* CLUSTER_KO_H */

/*-------------------------------------------------------------------------
 *
 * cluster_pcm_own.h
 *	  pgrac per-buffer node-local ownership generation + token + flags.
 *
 *	  The buffer manager's BufferDesc.pcm_state is this node's cached belief
 *	  of the PCM mode it holds for a block.  spec-2.31/4.7a mirror it across
 *	  grant / downgrade / invalidate, but pcm_state alone cannot distinguish
 *	  ownership ROUNDS: X->S->X and N->X->N leave pcm_state unchanged even
 *	  though the grant that produced it is different (and may carry different
 *	  page bytes).  The page LSN is a CONTENT generation, not an ownership
 *	  generation, so it cannot serve either.
 *
 *	  This module adds an INDEPENDENT monotonic per-buffer ownership
 *	  generation, a monotonic reservation token, and two transient flags,
 *	  stored in a shmem array indexed by buf_id (parallel to BufferDescriptors,
 *	  so no BufferDesc ABI change).
 *	  The generation is bumped on every COMMITTED local ownership transition;
 *	  a consumer that captured the generation before a window and finds it
 *	  changed after knows an ownership round happened even if pcm_state looks
 *	  identical.  The flags mark a grant that is in flight to install
 *	  (GRANT_PENDING) or a revoke in progress (REVOKING) so an invalidate /
 *	  BAST handler does not mistake a not-yet-finalized N for an idle block,
 *	  and a cached writer re-verifies against them.  reservation_token is one
 *	  monotonic sequence: zero means "never issued" and active ownership is
 *	  represented exclusively by the flags.  The token remains at its last
 *	  value after finish/abort, preventing delayed cleanup from aliasing a
 *	  later reservation.
 *
 *	  The (pcm_state, generation, reservation_token, flags) tuple MUST be read
 *	  and written under the SAME lock -- the buffer header spinlock -- to be
 *	  free of a read-check-act race (TOCTOU).  The transition/read helpers
 *	  that enforce that live in bufmgr.c (they need BufferDesc + LockBufHdr);
 *	  this header owns only the shmem array and the by-buf_id raw atomic
 *	  accessors.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_pcm_own.h
 *
 * NOTES
 *	  This is a pgrac-original file.  Compiled only in --enable-cluster
 *	  builds.
 *	  Spec: spec-4.7a-hold-until-revoked.md (ownership-generation wave).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_PCM_OWN_H
#define CLUSTER_PCM_OWN_H

#include "c.h"
#include "port/atomics.h"

/* Transient ownership flags (per buffer). */
#define PCM_OWN_FLAG_GRANT_PENDING ((uint32)0x1) /* a grant is in flight to install */
#define PCM_OWN_FLAG_REVOKING ((uint32)0x2)		 /* a revoke (downgrade/invalidate) started */

typedef struct ClusterPcmOwnEntry {
	pg_atomic_uint64 generation;			  /* monotone; bumped on every committed transition */
	pg_atomic_uint64 reservation_token;		  /* monotone; active iff a transient flag is set */
	pg_atomic_uint64 writer_activation_token; /* committed X not yet activated under content X */
	pg_atomic_uint64 resource_x_activation_generation; /* target T2 bound, T3 not yet open */
	pg_atomic_uint32 flags;							   /* PCM_OWN_FLAG_* */
	uint32 service_waiters;				  /* LMS worker bits, protected by the buffer header. */
	pg_atomic_uint64 delivery_attempt;	  /* non-authoritative target residency hold */
	pg_atomic_uint64 write_io_generation; /* odd: native output IO; even: completed. */
	uint64 service_event_generation;	  /* non-authoritative, under buffer header */
} ClusterPcmOwnEntry;

StaticAssertDecl(sizeof(ClusterPcmOwnEntry) == 64, "ClusterPcmOwnEntry must remain 64 bytes");
StaticAssertDecl(offsetof(ClusterPcmOwnEntry, writer_activation_token) == 16,
				 "writer activation fence offset must remain stable");
StaticAssertDecl(offsetof(ClusterPcmOwnEntry, resource_x_activation_generation) == 24,
				 "Resource-X activation generation offset must remain stable");

typedef enum ClusterPcmOwnResult {
	CLUSTER_PCM_OWN_OK = 0,
	CLUSTER_PCM_OWN_STALE,
	CLUSTER_PCM_OWN_BUSY,
	CLUSTER_PCM_OWN_EXHAUSTED,
	CLUSTER_PCM_OWN_NOT_READY,
	CLUSTER_PCM_OWN_CORRUPT,
	CLUSTER_PCM_OWN_INVALID
} ClusterPcmOwnResult;

/* Classify the sidecar's active-lifecycle shape.  Token zero is valid only
 * while idle (flags == 0), before the first reservation.  Once a singleton
 * live flag is published its exact token must be nonzero; combined or unknown
 * flag bits are corruption, never ordinary contention. */
static inline ClusterPcmOwnResult
cluster_pcm_own_classify_live_flags(uint32 flags, uint64 reservation_token)
{
	if (flags == 0)
		return CLUSTER_PCM_OWN_OK;
	if ((flags == PCM_OWN_FLAG_GRANT_PENDING || flags == PCM_OWN_FLAG_REVOKING)
		&& reservation_token != 0)
		return CLUSTER_PCM_OWN_BUSY;
	return CLUSTER_PCM_OWN_CORRUPT;
}

/* Shmem array, NBuffers entries, indexed by buf_id. */
extern PGDLLIMPORT ClusterPcmOwnEntry *ClusterPcmOwnArray;

/* Process-local publisher installed when the descriptor IO CVs are ready. */
extern PGDLLIMPORT void (*cluster_pcm_native_wakeup_hook)(int buf_id);

/* Call only after releasing BufHdr for a completed reservation change. */
static inline void
cluster_pcm_own_wake_native(int buf_id)
{
	if (cluster_pcm_native_wakeup_hook != NULL)
		cluster_pcm_native_wakeup_hook(buf_id);
}

extern Size cluster_pcm_own_shmem_size(void);
extern void cluster_pcm_own_shmem_init(void);
extern void cluster_pcm_own_shmem_register(void);

/* Native output IO witness only; never a PCM grant. Caller holds BufHdr. */
extern ClusterPcmOwnResult cluster_pcm_own_write_io_begin(int buf_id);
extern ClusterPcmOwnResult cluster_pcm_own_write_io_complete(int buf_id, uint32 *workers);

/*
 * Raw exact helpers.  PRECONDITION: the caller holds the matching
 * BufferDesc header spinlock for buf_id.  That lock serializes token + flags
 * publication and binds the sidecar mutation to tag/pcm_state authority.
 * Cross-module callers must use the opaque bufmgr wrappers instead.
 */
extern ClusterPcmOwnResult cluster_pcm_own_reservation_begin_exact(int buf_id,
																   uint64 expected_generation,
																   uint32 reservation_flag,
																   uint64 *out_token);
extern ClusterPcmOwnResult cluster_pcm_own_reservation_abort_exact(int buf_id,
																   uint64 expected_generation,
																   uint64 reservation_token,
																   uint32 reservation_flag);
/* Requester-as-source N/S/X conversion reuses one source revoke lifecycle
 * instead of allocating a parallel grant token.  This exact, idempotent role
 * handoff changes only the singleton live flag; generation and token remain
 * unchanged until grant_commit_exact performs the sole ownership bump. */
extern ClusterPcmOwnResult
cluster_pcm_own_grant_to_revoke_handoff_exact(int buf_id, uint64 generation, uint64 token);
extern ClusterPcmOwnResult cluster_pcm_own_revoke_to_grant_handoff_exact(int buf_id,
																		 uint64 expected_generation,
																		 uint64 reservation_token);
extern ClusterPcmOwnResult cluster_pcm_own_grant_commit_exact(int buf_id,
															  uint64 expected_generation,
															  uint64 reservation_token,
															  uint64 *out_committed_generation);
/* Read-executor-only singleton GP consumption. Caller proves full E/usable
 * S bytes and descriptor mode under the original BufHdr/content owners.
 * Preserves the exact delivery hold for later IO/shared completion. It is
 * neither an installer nor replay/semantic completion; old-base replay is
 * STALE. Output IO must still match the original quiet generation. */
extern ClusterPcmOwnResult cluster_pcm_own_delivery_read_commit_exact(
	int buf_id, uint64 expected_generation, uint64 reservation_token, uint64 delivery_attempt,
	uint64 expected_write_io_generation, uint64 *out_committed_generation);
extern ClusterPcmOwnResult cluster_pcm_own_revoke_commit_exact(int buf_id,
															   uint64 expected_generation,
															   uint64 reservation_token,
															   uint64 *out_committed_generation);
/* X-only combined linearization: clear the exact GRANT_PENDING lifecycle,
 * bump its ownership generation, and publish the writer activation fence
 * before the caller releases the BufferDesc header lock. */
extern ClusterPcmOwnResult
cluster_pcm_own_writer_grant_commit_exact(int buf_id, uint64 expected_generation,
										  uint64 reservation_token,
										  uint64 *out_committed_generation);
/* Clear only the exact committed generation/token after content-EXCLUSIVE
 * activation proof or after exact queue-claim cleanup. */
extern ClusterPcmOwnResult cluster_pcm_own_writer_activation_clear_exact(int buf_id,
																		 uint64 expected_generation,
																		 uint64 reservation_token);
/* Resource-X T2 binds its acquisition generation only while the exact writer
 * fence is closed.  Normal T3 clears the generation first and the writer
 * token second.  Generic legacy clear is forbidden while this binding lives. */
extern ClusterPcmOwnResult
cluster_pcm_own_resource_x_activation_bind_exact(int buf_id, uint64 expected_generation,
												 uint64 reservation_token,
												 uint64 acquisition_generation);
extern ClusterPcmOwnResult
cluster_pcm_own_resource_x_activation_clear_exact(int buf_id, uint64 expected_generation,
												  uint64 reservation_token,
												  uint64 acquisition_generation);
/* R8 recovery-owner clear: unlike normal T3, this advances the descriptor
 * ownership generation while clearing both activation fields.  The bufmgr
 * caller changes the descriptor to a non-writable N+PI shape under the same
 * header-lock hold. */
extern ClusterPcmOwnResult
cluster_pcm_own_resource_x_neutralize_exact(int buf_id, uint64 expected_generation,
											uint64 reservation_token, uint64 acquisition_generation,
											uint64 *out_neutral_generation);
/* PCM-X retained-image revoke: commit advances the ownership generation but
 * deliberately leaves the exact REVOKING token live until DRAIN proves the
 * immutable image record is no longer needed.  Release clears only that
 * committed generation/token pair.  Caller holds the BufferDesc header lock. */
extern ClusterPcmOwnResult
cluster_pcm_own_revoke_retain_commit_exact(int buf_id, uint64 expected_generation,
										   uint64 reservation_token,
										   uint64 *out_committed_generation);
extern ClusterPcmOwnResult cluster_pcm_own_revoke_retain_release_exact(int buf_id,
																	   uint64 committed_generation,
																	   uint64 reservation_token);
extern bool cluster_pcm_own_gen_bump_checked(int buf_id, uint64 *out_generation);

/* Non-authoritative descriptor residency.  The bufmgr owner must prove an
 * idle N target under the same header lock before begin; delivery identity
 * is node-unique and never permission to install.  Exact T2 may advance the
 * generation while retaining this hold.  Release requires the new exact
 * generation and the original attempt, never a caller's expired deadline. */
extern ClusterPcmOwnResult cluster_pcm_own_delivery_hold_begin_exact(int buf_id,
																	 uint64 expected_generation,
																	 uint64 delivery_attempt);
extern ClusterPcmOwnResult
cluster_pcm_own_delivery_hold_adopt_grant_exact(int buf_id, uint64 expected_generation,
												uint64 reservation_token, uint64 delivery_attempt);
extern ClusterPcmOwnResult cluster_pcm_own_delivery_grant_begin_exact(int buf_id,
																	  uint64 expected_generation,
																	  uint64 delivery_attempt,
																	  uint64 *out_token);
/* BufHdr-owned unpublished withdrawal; preserves GP and token/generation. */
extern ClusterPcmOwnResult cluster_pcm_own_delivery_hold_unadopt_grant_exact(
	int buf_id, uint64 expected_generation, uint64 reservation_token, uint64 delivery_attempt);
extern ClusterPcmOwnResult cluster_pcm_own_delivery_hold_release_exact(int buf_id,
																	   uint64 expected_generation,
																	   uint64 delivery_attempt);

static inline uint64
cluster_pcm_own_delivery_attempt_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u64(&ClusterPcmOwnArray[buf_id].delivery_attempt);
}

/*
 * Raw by-buf_id atomic accessors.  Callers that need the
 * (pcm_state,generation,reservation_token,flags) tuple coherent must hold the
 * buffer header spinlock around these AND the BufferDesc.pcm_state access (see
 * bufmgr.c cluster_pcm_own_* helpers); the atomics here are individually safe
 * but tuple coherence is the lock's job.  NULL-safe (returns 0) before shmem
 * init, so the enable-cluster-off and bootstrap paths are unaffected.
 */
static inline uint64
cluster_pcm_own_gen_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u64(&ClusterPcmOwnArray[buf_id].generation);
}

static inline uint32
cluster_pcm_own_flags_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u32(&ClusterPcmOwnArray[buf_id].flags);
}

static inline uint64
cluster_pcm_own_reservation_token_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u64(&ClusterPcmOwnArray[buf_id].reservation_token);
}

static inline uint64
cluster_pcm_own_writer_activation_token_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u64(&ClusterPcmOwnArray[buf_id].writer_activation_token);
}

static inline uint64
cluster_pcm_own_resource_x_activation_generation_get(int buf_id)
{
	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return 0;
	return pg_atomic_read_u64(&ClusterPcmOwnArray[buf_id].resource_x_activation_generation);
}

static inline void
cluster_pcm_own_flags_apply(int buf_id, uint32 set, uint32 clear)
{
	uint32 old;

	if (ClusterPcmOwnArray == NULL || buf_id < 0)
		return;
	/* Callers hold the buffer header spinlock, so a read-modify-write is race
	 * free; a plain atomic write keeps the store visible to lock-free readers. */
	old = pg_atomic_read_u32(&ClusterPcmOwnArray[buf_id].flags);
	pg_atomic_write_u32(&ClusterPcmOwnArray[buf_id].flags, (old | set) & ~clear);
}

#endif /* CLUSTER_PCM_OWN_H */

/*-------------------------------------------------------------------------
 *
 * cluster_ges.c
 *	  GES (Global Enqueue Service) request protocol skeleton — spec-2.13.
 *
 *	  Implements the 2 ICMsgType handler stubs (GES_REQUEST=4 /
 *	  GES_REPLY=5), 2 atomic defer counters, 2 read accessors, and the
 *	  cluster_ges shmem region lifecycle.
 *
 *	  See cluster_ges.h for the protocol contract and skeleton scope.
 *	  See spec-2.13-ges-request-protocol-skeleton.md (frozen v0.2) for
 *	  design rationale.
 *
 *	  AD-002 PCM vs GES 分工 + AD-011 不移植 LC/RC Lock.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_ges.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Skeleton phase: 2 handler stubs永远 DEFER (no state change beyond
 *	  the atomic counter bump);  caller-side (spec-2.14+) replaces the
 *	  DEFER body with real routing / grant / convert logic.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "cluster/cluster_clean_leave.h"

#include "access/xact.h" /* spec-5.8 D1c — GetTopTransactionIdIfAny for waiter_xid */
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_ges.h"
#include "cluster/cluster_ges_holder.h"
#include "cluster/cluster_ges_mode.h"		/* spec-5.1b D1: ges_modes_compatible (frozen matrix) */
#include "cluster/cluster_ges_reply_wait.h" /* spec-2.23 D1 5-tuple wait HTAB */
#include "cluster/cluster_grd.h"
#include "cluster/cluster_grd_outbound.h"
#include "cluster/cluster_inject.h"				 /* S3 forensics — master work-queue-full RED */
#include "cluster/cluster_lmd.h"				 /* cluster_lmd_is_ready */
#include "cluster/cluster_lmd_probe_collector.h" /* spec-5.8 D8 — shmem REPORT collect_receive */
#include "cluster/cluster_cancel_token.h"		 /* spec-5.9 D3 cluster_cancel_token_consume */
#include "cluster/cluster_signal.h"				 /* spec-5.8 D8 — cluster_ges_cancel_pending */
#include "cluster/cluster_ges_dedup.h"			 /* spec-2.27 D2 / D3 — retransmit dedup */
#include "cluster/cluster_lms.h"
#include "cluster/cluster_membership.h"		   /* RF-ROOT P6 diag */
#include "cluster/cluster_native_lock_probe.h" /* spec-2.25 D5 — probe protocol handlers */
#include "cluster/cluster_grd_work_queue.h"
#include "cluster/cluster_wait_trace.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_guc.h"		   /* cluster_node_id + cluster_ges_request_timeout_ms */
#include "cluster/cluster_touched_peers.h" /* spec-5.14 D2 class 1 */
#include "cluster/cluster_wal_retention.h" /* RF-ROOT P6 WALR conditional convert */
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic_router.h" /* spec-5.8 D8 — cluster_ic_send_envelope (REPORT send-back) */
#include "cluster/cluster_qvotec.h" /* cluster_qvotec_in_quorum */
#include "cluster/cluster_conf.h"	/* cluster_conf_lookup_node */
#include "cluster/cluster_replacement_wire.h"
#include "cluster/cluster_control_retire.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_cssd.h"		   /* spec-5.7 Direction B — peer DEAD state */
#include "cluster/cluster_extend_gate.h"   /* spec-5.7 Direction B — SOLE reclassify */
#include "cluster/cluster_xnode_profile.h" /* PGRAC: spec-5.59 D2 profiling */
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "postmaster/startup.h"
#include "storage/proc.h"		/* MyProc->cluster_grd_bast_pending (D5) */
#include "storage/procarray.h"	/* ProcSignalReason dispatch helper */
#include "storage/procsignal.h" /* SendProcSignal + PROCSIG_CLUSTER_GES_BAST */
#include "miscadmin.h"
#include "pgstat.h"
#include "port/atomics.h"
#include "portability/instr_time.h"
#include "storage/shmem.h"
#include "utils/elog.h"
#include "utils/timeout.h"
#include "utils/wait_event.h"


/* ============================================================
 * Shmem region state (Q3.1=B independent region).
 * ============================================================ */

static ClusterGesSharedState *cluster_ges_state = NULL;

#define GES_REPLACEMENT_PHASE3_REQUIRED_CAPABILITIES PGRAC_IC_HELLO_CAP_CANDIDATE2_CORRECTED_A1_V1

/* Opcode 18 is a little-endian 72-byte overlay, never a host-order
 * GesRequestPayload.  Prefix selection happens before the legacy cast so a
 * malformed/non-phase-3 replacement frame cannot enter the lock work queue. */
static bool
ges_payload_is_replacement_episode(const void *payload, uint32 payload_length)
{
	const uint8 *bytes = (const uint8 *)payload;

	return bytes != NULL && payload_length >= sizeof(uint32)
		   && bytes[0] == (uint8)GES_REQ_OPCODE_REPLACEMENT_EPISODE && bytes[1] == 0
		   && bytes[2] == 0 && bytes[3] == 0;
}

/* Only a request's real originating backend can supply its PG group. The
 * worker keeps its own holder identity for release, cancellation and exit. */
uint32
cluster_ges_current_lock_group(const ClusterGrdHolderId *holder)
{
	if (holder == NULL || MyProc == NULL || holder->node_id != (uint32)cluster_node_id
		|| holder->procno != (uint32)MyProc->pgprocno || MyProc->lockGroupLeader == NULL)
		return 0;
	return (uint32)MyProc->lockGroupLeader->pgprocno + 1;
}

static inline uint64
ges_request_holder_epoch(const GesRequestPayload *req)
{
	return ((uint64)req->holder_cluster_epoch_lo) | (((uint64)req->holder_cluster_epoch_hi) << 32);
}

/*
 * spec-5.8 D1e — the backend's currently-published D1d wait-state sequence
 * (0 if no PGPROC).  Sampled at REQUEST / CONVERT send so the master can stamp
 * it onto the WFG waiter vertex;  the D1d publish in cluster_lock_acquire.c
 * always precedes the send, so this reads THIS wait's seq.
 */
static inline uint64
ges_local_wait_seq(void)
{
	return (MyProc != NULL) ? pg_atomic_read_u64(&MyProc->cluster_lmd_wait.wait_seq) : 0;
}

static inline uint64
ges_request_holder_request_id(const GesRequestPayload *req)
{
	return ((uint64)req->holder_request_id_lo) | (((uint64)req->holder_request_id_hi) << 32);
}

static inline uint64
ges_request_shard_master_generation(const GesRequestPayload *req)
{
	return ((uint64)req->shard_master_generation_lo)
		   | (((uint64)req->shard_master_generation_hi) << 32);
}

/* Scheme A protocol gates.  STARTING is allowed to carry only the exact
 * REDECLARE/REDECLARE_DONE traffic that establishes the pre-publication GRD
 * seal.  RECOVERY_READY additionally admits the StartupProcess CF(S)/WALR(X)
 * request and release legs.  SERVING_READY retains the existing full GES
 * surface. A retained PRE2 survivor may reconstruct existing holders during
 * its exact failure episode, without granting ordinary acquisitions; an
 * unmanaged pre-Scheme-A boot retains legacy behavior. */
static bool
ges_recovery_release_resid_allowed(const ClusterResId *resid)
{
	LOCKMODE expected_mode;

	if (resid == NULL)
		return false;
	if (resid->type == CLUSTER_CF_RESID_TYPE)
		expected_mode = ShareLock;
	else if (resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE)
		expected_mode = ExclusiveLock;
	else
		return false;
	return cluster_recovery_authority_resid_mode_allowed(resid, expected_mode);
}

/* Capture once at an operation boundary. Pending owns no permission and
 * must leave the original frame/queue item with its existing owner. */
static bool
ges_serving_observe(bool *pending)
{
	*pending = false;
	/* Unmanaged permits the legacy readiness surface, but proves no quorum.
	 * Its inbound validator must still perform the original quorum check. */
	return cluster_authority_readiness_managed() && cluster_serving_ready_check(pending, NULL);
}

/* Backend admission waits before changing GRD state. A finite caller passes
 * its original deadline; retries never reset it. Async owners do not call
 * this helper and retain their item for their next pass instead. */
static bool
ges_serving_wait(TimestampTz deadline, bool *pending)
{
	bool serving;

	for (;;) {
		serving = ges_serving_observe(pending);
		if (!*pending || (deadline != 0 && GetCurrentTimestamp() >= deadline))
			return serving;
		CHECK_FOR_INTERRUPTS();
		if (AmStartupProcess() && !proc_exit_inprogress)
			HandleStartupProcInterrupts();
		(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10,
						WAIT_EVENT_CLUSTER_GES_REPLY_WAIT);
		ResetLatch(MyLatch);
	}
}

static bool
ges_readiness_allows_early_opcode(uint32 opcode, bool serving)
{
	if (!cluster_authority_readiness_managed())
		return true;
	if (serving)
		return true;
	if (opcode == GES_REQ_OPCODE_REDECLARE_DONE) {
		bool allowed;

		/*
		 * RF-ROOT P6 (crash-rejoin): accept the barrier-building DONE
		 * ingress on component currency alone (no GRD authority seal).
		 * The seal is the phase-3 recovery-authority barrier's OUTPUT,
		 * while the survivor's REDECLARE_DONE key is a required INPUT to
		 * that same barrier's cluster-wide convergence (authority-axis
		 * done slots) — the strict transport check therefore deadlocks
		 * the rejoiner (see cluster_recovery_transport_components_current).
		 * REDECLARE_DONE only mutates monotonic done arrays; every other
		 * early opcode keeps its own gate. A PRE2 survivor similarly needs
		 * these DONE inputs before it can republish its serving seal.
		 */
		allowed = cluster_recovery_transport_components_current()
				  || cluster_recovery_transport_is_current();
		return allowed;
	}
	return opcode == GES_REQ_OPCODE_REQUEST || opcode == GES_REQ_OPCODE_RELEASE
		   || opcode == GES_REQ_OPCODE_REDECLARE
		   /* Decode only; the exact sealed WALR-S gate below owns admission. */
		   || (cluster_shared_config && opcode == GES_REQ_OPCODE_REQUEST_NOWAIT);
}

/* PGRAC: a current PRE2 failure survivor reconstructs all existing registered
 * holders. Startup keeps its narrower CF(S)/WALR(X) surface. Neither branch
 * admits a new acquisition; callers must use this only for REDECLARE.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
ges_readiness_allows_redeclare(const ClusterResId *resid, LOCKMODE mode)
{
	if (resid == NULL || mode < AccessShareLock || mode > AccessExclusiveLock
		|| !cluster_recovery_transport_is_current())
		return false;
	return cluster_authority_readiness_get() == CLUSTER_AUTHORITY_SERVING_READY
		   || cluster_recovery_authority_resid_mode_allowed(resid, mode);
}

static bool
ges_readiness_allows_protocol_request(uint32 opcode, const ClusterResId *resid, LOCKMODE mode,
									  bool serving)
{
	if ((opcode == GES_REQ_OPCODE_REQUEST || opcode == GES_REQ_OPCODE_CONVERT
		 || opcode == GES_REQ_OPCODE_REQUEST_NOWAIT)
		&& !cluster_grd_control_acquire_allowed(resid, mode))
		return false;
	if (!cluster_authority_readiness_managed())
		return true;
	if (serving)
		return true;
	if (opcode == GES_REQ_OPCODE_REDECLARE)
		return ges_readiness_allows_redeclare(resid, mode);
	/* The master may enter phase 4 while a peer still owns Startup CONTROL.
	 * Keep the original opcode and canonical resource surface, independently
	 * of this master's local requester gate. No DATA permission is implied.
	 * Author: SqlRush <sqlrush@gmail.com> */
	if (((opcode == GES_REQ_OPCODE_REQUEST
		  || (opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && resid != NULL
			  && resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && mode == ShareLock))
		 && cluster_startup_control_transport_is_current(resid, mode))
		|| (opcode == GES_REQ_OPCODE_RELEASE
			&& cluster_startup_control_transport_is_current(resid, ShareLock)))
		return true;
	if (opcode == GES_REQ_OPCODE_REQUEST && cluster_grd_control_recovery_ready(resid, mode))
		return cluster_recovery_transport_is_current();
	if (!cluster_recovery_authority_is_current())
		return false;
	if (opcode == GES_REQ_OPCODE_REQUEST
		|| (cluster_shared_config && opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && resid != NULL
			&& resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && mode == ShareLock))
		return cluster_recovery_authority_resid_mode_allowed(resid, mode);
	if (opcode == GES_REQ_OPCODE_RELEASE)
		return ges_recovery_release_resid_allowed(resid);
	return false;
}

static bool
ges_readiness_allows_master_request(uint32 opcode, const ClusterResId *resid, LOCKMODE mode,
									const ClusterGrdHolderId *holder, bool serving)
{
	LOCKMODE held_mode;

	if (!ges_readiness_allows_protocol_request(opcode, resid, mode, serving))
		return false;
	if (!cluster_authority_readiness_managed() || serving || opcode != GES_REQ_OPCODE_RELEASE)
		return true;
	/* A duplicate RELEASE no longer has a mode to inspect. This only admits
	 * the exact-removal attempt: its OK/NOT_FOUND result, not a failed mode
	 * lookup, must prove retirement at the current master before any ACK. */
	return holder != NULL
		   && (!cluster_grd_holder_mode_by_id(resid, holder, &held_mode)
			   || cluster_recovery_authority_resid_mode_allowed(resid, held_mode));
}

static bool
ges_readiness_allows_grant(const ClusterGrdGrantIdentity *grant, const ClusterResId *resid,
						   bool serving)
{
	if (grant == NULL || resid == NULL)
		return false;
	if (grant->request_opcode != GES_REQ_OPCODE_REDECLARE
		&& !cluster_grd_control_acquire_allowed(resid, grant->mode))
		return false;
	if (!cluster_authority_readiness_managed())
		return true;
	if (serving)
		return true;
	if (grant == NULL || resid == NULL)
		return false;
	if (grant->request_opcode == GES_REQ_OPCODE_REDECLARE)
		return ges_readiness_allows_redeclare(resid, grant->mode);
	if ((grant->request_opcode == GES_REQ_OPCODE_REQUEST
		 || (grant->request_opcode == GES_REQ_OPCODE_REQUEST_NOWAIT
			 && resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && grant->mode == ShareLock))
		&& cluster_startup_control_transport_is_current(resid, grant->mode))
		return true;
	if (grant->request_opcode == GES_REQ_OPCODE_REQUEST
		&& cluster_grd_control_recovery_ready(resid, grant->mode))
		return cluster_recovery_transport_is_current();
	return (grant->request_opcode == GES_REQ_OPCODE_REQUEST
			|| (cluster_shared_config && grant->request_opcode == GES_REQ_OPCODE_REQUEST_NOWAIT
				&& resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && grant->mode == ShareLock))
		   && cluster_recovery_authority_is_current()
		   && cluster_recovery_authority_resid_mode_allowed(resid, grant->mode);
}

static bool
ges_readiness_allows_local_origin(uint32 opcode, const ClusterResId *resid, LOCKMODE mode,
								  LOCKMODE current_mode, bool serving)
{
	if (opcode != GES_REQ_OPCODE_REDECLARE && !cluster_grd_control_acquire_allowed(resid, mode))
		return false;
	if (!cluster_authority_readiness_managed())
		return true;
	if (serving)
		return true;
	if (current_mode != NoLock)
		return false;
	if (opcode == GES_REQ_OPCODE_REDECLARE)
		return ges_readiness_allows_redeclare(resid, mode);
	if (opcode != GES_REQ_OPCODE_REQUEST
		&& !(cluster_shared_config && opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && resid != NULL
			 && resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE && mode == ShareLock))
		return false;
	return cluster_recovery_authority_request_allowed(resid, mode, AmStartupProcess());
}

static bool
ges_readiness_allows_local_release_origin(const ClusterResId *resid, bool serving)
{
	LOCKMODE expected_mode;

	if (!cluster_authority_readiness_managed())
		return true;
	if (serving)
		return true;
	if (resid == NULL)
		return false;
	expected_mode
		= resid->type == CLUSTER_CF_RESID_TYPE
			  ? ShareLock
			  : (resid->type == CLUSTER_WAL_RETENTION_RESID_TYPE ? ExclusiveLock : NoLock);
	return expected_mode != NoLock
		   && cluster_recovery_authority_request_allowed(resid, expected_mode, AmStartupProcess());
}

/* PGRAC: a sealed startup may hand the singleton CF to its next registered
 * requester without publishing ordinary service. Components-only/failure
 * reconstruction and all other namespaces retain removal-only semantics.
 * The GRD additionally validates every queued CF mode/opcode under its lock.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
ges_startup_cf_handoff_allowed(const ClusterResId *resid)
{
	return cluster_shared_config && resid != NULL && resid->type == CLUSTER_CF_RESID_TYPE
		   && cluster_recovery_authority_resid_mode_allowed(resid, ExclusiveLock)
		   && cluster_grd_control_acquire_allowed(resid, ExclusiveLock)
		   && cluster_startup_control_transport_is_current(resid, ExclusiveLock);
}

static inline bool
ges_request_uses_dedup(uint32 opcode)
{
	return opcode == GES_REQ_OPCODE_REQUEST || opcode == GES_REQ_OPCODE_CONVERT
		   || opcode == GES_REQ_OPCODE_REDECLARE
		   || opcode == GES_REQ_OPCODE_REQUEST_NOWAIT; /* spec-5.5 D5 — idempotent retransmit */
}

/*
 * A causally later exact RELEASE proves that the requester consumed the grant
 * and cannot issue another retransmit of that acquisition on the same ordered
 * peer stream.  Retire only completed receipts; the dedup layer refuses to
 * remove an in-flight entry.  RELEASE itself bypasses dedup because
 * cluster_grd_release_and_drain performs no queue drain when the exact holder
 * is absent, making a lost-ACK replay an idempotent no-op.
 */
static void
ges_forget_holder_acquire_receipts(uint32 source_node_id, const ClusterGrdHolderId *holder,
								   uint64 shard_master_generation)
{
	static const uint32 acquisition_opcodes[] = {
		GES_REQ_OPCODE_REQUEST,
		GES_REQ_OPCODE_REQUEST_NOWAIT,
		GES_REQ_OPCODE_CONVERT,
		GES_REQ_OPCODE_REDECLARE,
	};
	ClusterGesDedupKey key;

	Assert(holder != NULL);
	memset(&key, 0, sizeof(key));
	key.origin_node_id = source_node_id;
	key.request_id = holder->request_id;
	key.cluster_epoch = holder->cluster_epoch;
	key.shard_master_generation = shard_master_generation;
	key.holder_procno = holder->procno;
	for (int i = 0; i < lengthof(acquisition_opcodes); i++) {
		key.opcode = acquisition_opcodes[i];
		(void)cluster_ges_dedup_remove_completed(&key);
	}
}

static void
ges_record_dedup_reply(uint32 source_node_id, uint32 opcode, uint64 request_id,
					   uint64 cluster_epoch, uint64 shard_master_generation, uint32 holder_procno,
					   const GesReplyPayload *reply)
{
	ClusterGesDedupKey key;

	if (!ges_request_uses_dedup(opcode) || reply == NULL)
		return;

	memset(&key, 0, sizeof(key));
	key.origin_node_id = source_node_id;
	key.opcode = opcode;
	key.request_id = request_id;
	key.cluster_epoch = cluster_epoch;
	key.shard_master_generation = shard_master_generation;
	key.holder_procno = holder_procno; /* spec-5.3 — per-request identity */
	cluster_ges_dedup_record_reply(&key, (const uint8 *)reply, sizeof(*reply));
}

static void
ges_record_dedup_reply_for_request(uint32 source_node_id, const GesRequestPayload *req,
								   const GesReplyPayload *reply)
{
	if (req == NULL)
		return;
	ges_record_dedup_reply(source_node_id, req->opcode, ges_request_holder_request_id(req),
						   ges_request_holder_epoch(req), ges_request_shard_master_generation(req),
						   req->holder_procno, reply);
}

/* ============================================================
 * Shmem region lifecycle (mirror cluster_scn pattern).
 * ============================================================ */

Size
cluster_ges_shmem_size(void)
{
	return sizeof(ClusterGesSharedState);
}

void
cluster_ges_shmem_init(void)
{
	bool found;

	cluster_ges_state = ShmemInitStruct("pgrac cluster ges", cluster_ges_shmem_size(), &found);
	if (!found) {
		/* spec-2.13 D3 init zero (Q4.1=A all-atomic, no LWLock). */
		pg_atomic_init_u64(&cluster_ges_state->request_defer_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->reply_defer_count, 0);
		/* S3 forensics step 1 — timeout-source breakdown counters. */
		pg_atomic_init_u64(&cluster_ges_state->timeout_true_wait_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->timeout_capacity_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->timeout_send_fail_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->timeout_retransmit_exhausted_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->timeout_native_probe_count, 0);
		pg_atomic_init_u64(&cluster_ges_state->timeout_master_reject_count, 0);
	}
}

static const ClusterShmemRegion cluster_ges_region = {
	.name = "pgrac cluster ges",
	.size_fn = cluster_ges_shmem_size,
	.init_fn = cluster_ges_shmem_init,
	.lwlock_count = 0, /* spec-2.13: lock-free (L106 inherit) */
	.owner_subsys = "cluster_ges",
	.reserved_flags = 0,
};

void
cluster_ges_shmem_register(void)
{
	cluster_shmem_register_region(&cluster_ges_region);
}


/* ============================================================
 * Handler stubs (spec-2.13 D2).
 *
 *	Skeleton phase: increment defer counter + DEBUG2 log + return.
 *	NO state change beyond the atomic counter (caller MUST fall back
 *	to PG-native lock manager when stub fires).
 *
 *	Handler 4 硬约束 (spec-2.3 Q6) enforced by this stub body:
 *	  (1) no block / no LWLock wait — atomic only;
 *	  (2) no catalog SQL — bare counter bump + elog;
 *	  (3) no ERROR / FATAL — only Assert (debug-build only) + DEBUG2;
 *	  (4) bounded shmem only — single 8-byte field touched.
 * ============================================================ */

/*
 * Inbound 5-item validation per spec-2.16 v0.4 L1.8 (I36-I37).
 *
 *   Returns true if payload passes all 5 checks;  false → caller
 *   drops + bumps ges_inbound_validation_fail_count.
 *
 *   For request handler (msg_type == GES_REQUEST):
 *     opcode_min=1, opcode_max=3 (REQUEST / CONVERT / RELEASE)
 *   For reply handler (msg_type == GES_REPLY):
 *     opcode_min=1, opcode_max=2 (GRANT / REJECT)
 */
static bool
ges_validate_inbound(const ClusterICEnvelope *env, uint32 payload_node_id, uint64 payload_epoch,
					 uint32 payload_opcode, uint32 opcode_min, uint32 opcode_max,
					 bool payload_node_must_be_source, bool serving)
{
	uint64 accepted_epoch;

	/*
	 * (1) Request payloads identify the remote holder and must match the
	 * envelope source.  Reply payloads echo the original local holder tuple,
	 * so holder_node_id must be this node, not the replying master.
	 */
	if (payload_node_must_be_source) {
		if (payload_node_id != env->source_node_id)
			return false;
	} else {
		if ((int32)payload_node_id != cluster_node_id)
			return false;
	}

	/* (2) payload.epoch == env.epoch */
	if (payload_epoch != env->epoch)
		return false;

	/* (3) payload.epoch == local accepted_epoch */
	accepted_epoch = cluster_epoch_get_current();
	if (payload_epoch != accepted_epoch)
		return false;

	/* (4) source node declared + in_quorum */
	if (cluster_conf_lookup_node((int32)env->source_node_id) == NULL)
		return false;
	if (!serving && !cluster_qvotec_in_quorum())
		return false;

	/* (5) opcode 属 family + self-source drop */
	if (payload_opcode < opcode_min || payload_opcode > opcode_max)
		return false;
	if ((int)env->source_node_id == cluster_node_id)
		return false;

	return true;
}

static void ges_dispatch_reject(int32 source_node_id, const ClusterGrdHolderId *holder,
								const ClusterResId *resid, uint32 reply_for_opcode,
								uint32 reject_reason, uint64 shard_master_generation);

void
cluster_ges_request_handler(const ClusterICEnvelope *env, const void *payload)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	const GesRequestPayload *req;
	uint32 opcode;
	uint64 holder_epoch;
	bool payload_node_must_be_source;

	Assert(env != NULL);
	Assert(cluster_ges_state != NULL);

	if (pending) {
		cluster_ic_dispatch_defer(env);
		return;
	}

	pg_atomic_fetch_add_u64(&cluster_ges_state->request_defer_count, 1);

	if (payload == NULL) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}
	if (env->payload_length < sizeof(uint32)) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}
	/* Separate cleanup epoch from the immutable original request epoch.
	 * Ordinary request validation below is deliberately unchanged. */
	if (cluster_shared_config && cluster_control_retire_is_frame(payload, env->payload_length)) {
		cluster_control_retire_ingress(env, payload);
		return;
	}

	if (cluster_shared_config && cluster_ges_holder_probe_is_frame(payload, env->payload_length)) {
		cluster_ges_holder_probe_ingress(env, payload);
		return;
	}

	/* Spec-5.15A opcode-18 phase-3 ingress.  The IC router has already
	 * authenticated env->source_node_id on this CONTROL connection.  Sample
	 * that connection's exact corrected-A1 capability generation, then hand
	 * the decoded observation to the process-local formation-LMON mailbox.
	 * This handler never applies JCMK/D13 or waits; malformed, non-phase-3,
	 * reconnect-stale, and full-mailbox inputs are simply withheld. */
	if (ges_payload_is_replacement_episode(payload, env->payload_length)) {
		uint32 connection_generation = 0;

		if (!ges_readiness_allows_early_opcode(GES_REQ_OPCODE_REPLACEMENT_EPISODE, serving))
			return;
		if (env->payload_length == CLUSTER_REPLACEMENT_WIRE_BYTES
			&& cluster_sf_peer_capability_family_sample(
				(int32)env->source_node_id, GES_REPLACEMENT_PHASE3_REQUIRED_CAPABILITIES, 0, NULL,
				&connection_generation))
			(void)cluster_replacement_wire_phase3_ingress_local(
				env, payload, env->payload_length, (int32)env->source_node_id, cluster_node_id,
				cluster_epoch_get_current(), connection_generation);
		return;
	}

	memcpy(&opcode, payload, sizeof(opcode));
	if (!ges_readiness_allows_early_opcode(opcode, serving))
		return;

	/*
	 * DEADLOCK_PROBE / DEADLOCK_REPORT use dedicated payload structs, not the
	 * GesRequestPayload.  Handle them before the generic request cast
	 * so a short PROBE frame cannot be misparsed as holder metadata.
	 */
	if (opcode == GES_REQ_OPCODE_DEADLOCK_PROBE) {
		const GesDeadlockProbePayload *probe;
		uint64 accepted_epoch;

		if (env->payload_length != sizeof(GesDeadlockProbePayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		probe = (const GesDeadlockProbePayload *)payload;
		accepted_epoch = cluster_epoch_get_current();
		if (probe->coordinator_node_id != env->source_node_id || env->epoch != accepted_epoch
			|| cluster_conf_lookup_node((int32)env->source_node_id) == NULL
			|| (!serving && !cluster_qvotec_in_quorum())
			|| (int)env->source_node_id == cluster_node_id) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		/* A fresh diagnostic REPORT is new service work, not an old round's
		 * completion. Preserve the validated REPORT-consumer path below. */
		if (!cluster_normal_stop_service_new_work(false))
			return;
		if (cluster_lmd_is_ready()) {
			/*
			 * spec-5.8 D8 — build this node's local wait-for REPORT and SEND it
			 * back to the coordinator (this runs in the LMON dispatch context,
			 * which is the registered CLUSTER_IC_PRODUCER_LMON producer for
			 * GES_REQUEST, mirroring the sinval ACK-from-recv pattern).  spec-
			 * 2.23 shipped the handler/format but never wired the send, and the
			 * 64-byte GES outbound ring slot cannot carry a 112-byte edge, so
			 * the REPORT goes directly via cluster_ic_send_envelope (≤16MB).
			 *
			 * The buffer is sized to the graph's own capacity
			 * (cluster.lmd_max_wait_edges), which the local graph can never
			 * exceed, so the REPORT always carries the COMPLETE local graph —
			 * no truncation.  The defensive IC-ceiling clamp below is therefore
			 * unreachable in practice (65536 edges = 7.3 MB < 16 MB); if it ever
			 * fired, a shorter REPORT is fail-safe (fewer edges can only MISS a
			 * cycle, never invent one — the victim is still gated by two-round
			 * confirm + D5 revalidate) and is logged, never silent.
			 */
			int cap_edges = cluster_lmd_max_wait_edges;
			Size buflen;
			char *report_buf;
			Size report_len;

			if (cap_edges < 64)
				cap_edges = 64;
			if (cap_edges > 65536)
				cap_edges = 65536;
			while (cap_edges > 0
				   && sizeof(GesDeadlockReportHeader) + (Size)cap_edges * sizeof(ClusterLmdWaitEdge)
						  > PGRAC_IC_PAYLOAD_MAX) {
				cap_edges /= 2;
				ereport(LOG, (errmsg("cluster LMD REPORT clamped to %d edges to fit the IC payload "
									 "ceiling (partial, fail-safe)",
									 cap_edges)));
			}

			buflen = sizeof(GesDeadlockReportHeader) + (Size)cap_edges * sizeof(ClusterLmdWaitEdge);
			report_buf = palloc(buflen);
			report_len = buflen;

			if (cluster_ges_deadlock_probe_handler(probe, report_buf, &report_len) == 0) {
				/*
				 * Best-effort send (Rule 8.A / req 6):  a transport failure or a
				 * dropped REPORT simply means the coordinator collects fewer
				 * edges this round → fewer cycles → no cancel.  It can never
				 * cause a false cancel, so the result is ignored.
				 */
				(void)cluster_ic_send_envelope(PGRAC_IC_MSG_GES_REQUEST,
											   (int32)probe->coordinator_node_id, report_buf,
											   (uint32)report_len);
			}
			pfree(report_buf);
			return;
		}
		cluster_grd_inc_deadlock_probe_drop();
		return;
	}
	if (opcode == GES_REQ_OPCODE_CANCEL_WAIT) {
		const GesCancelWaitPayload *cw;
		ClusterResId resid;
		ClusterGrdHolderId waiter;
		ClusterGrdEntryResult er;
		ClusterGrdGrantIdentity cancelled;

		/*
		 * spec-5.9 D4 — dedicated 64B payload, early-dispatched so it never hits
		 * the generic GesRequestPayload cast.  No payload-node validation: the
		 * frame names a WAITER (the victim), which can live on a node different
		 * from both this resource master and the sender (the coordinator may
		 * retransmit on the victim's behalf).  Correctness rests on the
		 * wait_seq-exact match inside the primitive — a wrong-master / stale frame
		 * simply finds no matching waiter and returns NOT_FOUND (fail-safe; the
		 * IC layer already authenticated the sender envelope).
		 */
		if (env->payload_length != sizeof(GesCancelWaitPayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		cw = (const GesCancelWaitPayload *)payload;

		memcpy(&resid, cw->resid, sizeof(resid));
		waiter.node_id = cw->waiter_node_id;
		waiter.procno = cw->waiter_procno;
		waiter.cluster_epoch = cw->waiter_cluster_epoch;
		waiter.request_id = cw->waiter_request_id;

		if (cw->kind == GES_CANCEL_WAIT_KIND_CONVERT)
			er = cluster_grd_cancel_convert_exact(&resid, &waiter, cw->wait_seq, &cancelled);
		else
			er = cluster_grd_cancel_waiter_exact(&resid, &waiter, cw->wait_seq, &cancelled);

		/* NOT_FOUND => the named waiter is gone or its wait_seq no longer matches
		 * (stale / retransmitted CANCEL_WAIT after slot reuse) — never dequeue a
		 * since-reused identity (Rule 8.A P0#2). */
		if (er != CLUSTER_GRD_ENTRY_OK)
			cluster_lmd_cancel_wait_stale_rejected_count_inc(1);
		else
			/* Dequeue is terminal, not an in-flight dedup record forever.
			 * Use only the removed request's original routing/generation after
			 * releasing GRD locks. A grant-won race never reaches this branch. */
			ges_dispatch_reject(cancelled.source_node_id, &cancelled.holder, &resid,
								cancelled.request_opcode, GES_REJECT_REASON_TIMEOUT,
								cancelled.shard_master_generation);

		/* spec-5.9 D5 — the correlated CANCEL_ACK back to the sender lands here
		 * (cancel_id is carried on the wire for that purpose). */
		return;
	}
	if (opcode == GES_REQ_OPCODE_CANCEL_ACK) {
		const GesCancelAckPayload *ack;

		if (env->payload_length != sizeof(GesCancelAckPayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		ack = (const GesCancelAckPayload *)payload;
		cluster_lmd_cancel_ack_received_count_inc(1);
		/*
		 * spec-5.9 D6 — this runs in the LMON dispatch context, but the
		 * coordinator's pending-cancel table is owned by the LMD process.  Route
		 * the ACK to LMD through the LMD-owned cancel queue (the same hand-off
		 * CANCEL_PENDING uses); LMD's drain reacts per ack_status.  Loss here only
		 * costs the coordinator one extra retransmit / the finite timeout.
		 */
		(void)cluster_lmd_cancel_queue_enqueue(env->source_node_id, ack, sizeof(*ack));
		return;
	}
	if (opcode == GES_REQ_OPCODE_DEADLOCK_REPORT) {
		const GesDeadlockReportHeader *report;
		uint64 accepted_epoch;

		if (env->payload_length < sizeof(GesDeadlockReportHeader)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		report = (const GesDeadlockReportHeader *)payload;
		accepted_epoch = cluster_epoch_get_current();
		if (report->responding_node_id != env->source_node_id || env->epoch != accepted_epoch
			|| cluster_conf_lookup_node((int32)env->source_node_id) == NULL
			|| (!serving && !cluster_qvotec_in_quorum())
			|| (int)env->source_node_id == cluster_node_id) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		/*
		 * spec-2.23 D8 — feed the coordinator's REPORT collector.  If the
		 * probe_id doesn't match the current in-flight scan, the receive
		 * helper returns false and we silently drop the late REPORT (HC8
		 * partial OK contract — a future scan tick will retry).
		 */
		(void)cluster_lmd_probe_collect_receive(report, env->payload_length);
		return;
	}
	/*
	 * PGRAC: spec-2.25 D6 / HC33 — NATIVE_LOCK_PROBE (opcode 9) & REPLY (opcode
	 * 10) use dedicated 32B payload structs.  Like DEADLOCK_PROBE/REPORT, they
	 * bypass the generic GesRequestPayload validator.  Both opcodes carry
	 * bespoke source/target validation per HC33:
	 *
	 *	NATIVE_LOCK_PROBE request:
	 *	  - envelope source must be the LMS owning the (resid-implied) shard
	 *	    (cross-checked via cluster_conf_lookup_node + quorum)
	 *	  - target (this node) processes the probe;  no explicit target field
	 *	    needed since envelope already routed to us
	 *	  - epoch must match current cluster epoch
	 *
	 *	NATIVE_LOCK_PROBE_REPLY:
	 *	  - payload.sender_node_id must equal env->source_node_id (HC33 dual
	 *	    check — prevents spoof where peer claims node A but envelope
	 *	    came from B)
	 *	  - collector slot lookup deferred to cluster_lms_native_probe_recv_reply
	 *	    (which applies HC36 stale-reply drop via probe_id epoch + expected
	 *	    bitmap match)
	 *
	 *	Skeleton:  handler body wired Step 6 (D5);  Step 1 only routes opcode
	 *	to the dispatcher + applies validation + counter accounting.  Production
	 *	dispatch lands when cluster_lms_* probe collector is online (Step 5).
	 */
	if (opcode == GES_REQ_OPCODE_NATIVE_LOCK_PROBE) {
		const GesNativeLockProbePayload *probe;
		LOCKTAG probe_locktag;
		ClusterResId probe_resid;
		int32 probe_master;
		uint64 accepted_epoch;

		if (env->payload_length != sizeof(GesNativeLockProbePayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		probe = (const GesNativeLockProbePayload *)payload;
		memcpy(&probe_locktag, probe->locktag_bytes, sizeof(probe_locktag));
		cluster_grd_resid_encode(&probe_locktag, &probe_resid);
		probe_master = cluster_grd_lookup_master(&probe_resid);
		accepted_epoch = cluster_epoch_get_current();
		if (env->epoch != accepted_epoch
			|| cluster_conf_lookup_node((int32)env->source_node_id) == NULL
			|| (!serving && !cluster_qvotec_in_quorum())
			|| (int)env->source_node_id == cluster_node_id
			|| probe_master != (int32)env->source_node_id) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		cluster_ges_handle_native_lock_probe_request(env, probe);
		return;
	}
	if (opcode == GES_REQ_OPCODE_NATIVE_LOCK_PROBE_REPLY) {
		const GesNativeLockProbeReplyPayload *reply;
		uint64 accepted_epoch;

		if (env->payload_length != sizeof(GesNativeLockProbeReplyPayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		reply = (const GesNativeLockProbeReplyPayload *)payload;
		accepted_epoch = cluster_epoch_get_current();
		/* HC33 dual-source check: payload.sender ≡ envelope source */
		if (reply->sender_node_id != env->source_node_id || env->epoch != accepted_epoch
			|| cluster_conf_lookup_node((int32)env->source_node_id) == NULL
			|| (!serving && !cluster_qvotec_in_quorum())
			|| (int)env->source_node_id == cluster_node_id) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		cluster_ges_handle_native_lock_probe_reply(env, reply);
		return;
	}
	if (env->payload_length != sizeof(GesRequestPayload)) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}
	req = (const GesRequestPayload *)payload;
	if (req->_group_pad0 != 0 || req->lock_group_procno_plus_one > (uint32)INT_MAX) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}

	holder_epoch
		= ((uint64)req->holder_cluster_epoch_lo) | (((uint64)req->holder_cluster_epoch_hi) << 32);

	/* spec-2.16 v0.4 L1.8 + v0.5:  5-item validation.
	 *
	 * spec-2.17 adds BAST as master->holder advisory, and spec-2.24
	 * activates CANCEL_PENDING as coordinator->victim advisory.  For both
	 * opcodes the payload holder node is the local target, not the envelope
	 * source.  The remaining request-family opcodes still identify the
	 * remote sender and must match env->source_node_id. */
	payload_node_must_be_source
		= (req->opcode != GES_REQ_OPCODE_BAST && req->opcode != GES_REQ_OPCODE_CANCEL_PENDING);
	/* spec-5.3 D6:  opcode_max extended to CONVERT_ROLLBACK (14) so the
	 * post-commit convert backout request passes the coarse range check
	 * (source = requester / target = this master, like CONVERT / RELEASE).
	 * spec-4.6 D3 had extended it to REDECLARE_DONE (13).  spec-5.5 D5 extends
	 * it once more to REQUEST_NOWAIT (15) for the try-lock conditional request.
	 * Opcodes 8-11 passing the coarse range check still fail closed in the
	 * explicit switch below (dedicated-payload opcodes never reach this handler
	 * legitimately — early dispatch above). */
	if (!ges_validate_inbound(env, req->holder_node_id, holder_epoch, req->opcode,
							  GES_REQ_OPCODE_REQUEST, GES_REQ_OPCODE_REQUEST_NOWAIT,
							  payload_node_must_be_source, serving)) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}

	/* spec-4.6 P0#3 cluster gate — fire-and-forget barrier announcement:
	 * record and return (no work queue, no reply, no dedup;  the sender
	 * re-announces each tick, the receiver write is a monotonic max).
	 * Amendment v1.2 (R2): the request-id field pair carries the sender's
	 * dead_bitmap hash (composite convergence key), not an event_id. */
	if (req->opcode == GES_REQ_OPCODE_REDECLARE_DONE) {
		cluster_grd_recovery_mark_peer_done((int32)env->source_node_id, holder_epoch,
											ges_request_holder_request_id(req));
		return;
	}

	{
		ClusterResId resid;

		memcpy(&resid, req->resid, sizeof(resid));
		if (!ges_readiness_allows_protocol_request(req->opcode, &resid, (LOCKMODE)req->lockmode,
												   serving))
			return;
	}

	/* spec-2.17 checkpoint dispatch.  These opcodes are accepted and
	 * accounted explicitly so they are not misclassified as validation
	 * failures.  Full BAST/CANCEL/deadlock state machines land with the
	 * caller-side activation path; until then, keep behavior fail-closed. */
	switch ((GesRequestOpcode)req->opcode) {
	case GES_REQ_OPCODE_BAST: {
		/*
		 * spec-2.23 D5 — when the holder backend lives on this node,
		 * signal it via PROCSIG_CLUSTER_GES_BAST so the existing
		 * spec-2.17 handler path sets MyProc->cluster_grd_bast_pending.
		 * The natural LockRelease at transaction commit then carries
		 * the logical BAST_ACK on its GES_RELEASE envelope (HC19).
		 *
		 * Locating the target backend by procno alone requires the
		 * ProcArray; for now we increment the receive counter (spec-
		 * 2.17 ship behaviour) and rely on the spec-2.17 ProcSignal
		 * path being driven by the LMS-side helper.  Real cross-node
		 * signal forwarding lands with spec-2.24 retransmit + compound
		 * reliability (HC22 BAST_ACK lifecycle).
		 */
		cluster_grd_inc_bast_received();
		return;
	}
	case GES_REQ_OPCODE_BAST_ACK:
		/*
		 * spec-5.1c D4 -- BAST_ACK lifecycle.  Per the Oracle enqueue model
		 * the acknowledgement rides on the holder's natural GES_RELEASE
		 * (HC19, release-coupled; see the cluster_grd_bast_pending clear path
		 * below), so the standalone GES_REQ_OPCODE_BAST_ACK packet is not
		 * sent in this spec and the handler stays counter-only.  Promoting it
		 * to a live standalone opcode is deferred to the first
		 * downconvert-decoupled consumer (Cache-Fusion block downconvert /
		 * spec-5.2 convert), which acks without a full release.
		 */
		cluster_grd_inc_bast_ack();
		return;
	case GES_REQ_OPCODE_CANCEL_PENDING: {
		/*
		 * spec-2.24 D1 / HC23 — cross-node victim cancel forwarding.
		 *
		 *	5-项 inbound validation already done above (line 260).
		 *	HC23 additional gate:  target_node_id == cluster_node_id
		 *	(envelope source is the coordinator;  payload holder_id
		 *	identifies the local victim target).  Then enqueue to
		 *	LMD-owned cancel queue;  LMD daemon tick body (D5)
		 *	performs HC24 4-tuple stale procno match and dispatches
		 *	to cluster_lmd_signal_local_victim().
		 */
		if (req->holder_node_id != (uint32)cluster_node_id) {
			cluster_grd_inc_ges_inbound_validation_fail();
			return;
		}
		if (cluster_lmd_cancel_queue_enqueue(env->source_node_id, req, sizeof(*req)))
			cluster_lmd_cross_node_cancel_received_count_inc(1);
		else {
			/*
			 * spec-5.9 D5 C2 — the LMD cancel queue is full and the dispatch path
			 * (which would otherwise ACK) is unreachable here, so the handler
			 * itself replies QUEUE_BUSY.  The coordinator backs off + retransmits
			 * instead of silently losing the cancel (F0-8).
			 */
			ClusterGrdHolderId victim;
			uint64 cancel_id = ((uint64)req->resid[0]) | (((uint64)req->resid[1]) << 32);

			cluster_lmd_cross_node_cancel_queue_full_count_inc(1);
			victim.node_id = req->holder_node_id;
			victim.procno = req->holder_procno;
			victim.cluster_epoch = ((uint64)req->holder_cluster_epoch_lo)
								   | (((uint64)req->holder_cluster_epoch_hi) << 32);
			victim.request_id
				= ((uint64)req->holder_request_id_lo) | (((uint64)req->holder_request_id_hi) << 32);
			cluster_ges_send_cancel_ack((int32)env->source_node_id, &victim, req->wait_seq,
										cancel_id, GES_CANCEL_ACK_QUEUE_BUSY);
		}
		return;
	}
	case GES_REQ_OPCODE_REQUEST:
	case GES_REQ_OPCODE_REQUEST_NOWAIT: /* spec-5.5 D5 — same work_queue path, conditional grant */
	case GES_REQ_OPCODE_CONVERT:
	case GES_REQ_OPCODE_RELEASE:
	case GES_REQ_OPCODE_REDECLARE:		  /* spec-4.6 D3 — same work_queue path */
	case GES_REQ_OPCODE_CONVERT_ROLLBACK: /* spec-5.3 D6 — same work_queue path */
		break;
	case GES_REQ_OPCODE_DEADLOCK_PROBE:
	case GES_REQ_OPCODE_DEADLOCK_REPORT:
	case GES_REQ_OPCODE_NATIVE_LOCK_PROBE:
	case GES_REQ_OPCODE_NATIVE_LOCK_PROBE_REPLY:
	case GES_REQ_OPCODE_PRIORITY_BOOST:
	case GES_REQ_OPCODE_CANCEL_WAIT:	/* spec-5.9 D4 — early-dispatched above */
	case GES_REQ_OPCODE_CANCEL_ACK:		/* spec-5.9 D5 — early-dispatched above */
	case GES_REQ_OPCODE_REDECLARE_DONE: /* handled + returned above */
		/*
			 * spec-2.25 D6:  these opcodes use dedicated payload structs +
		 * early dispatch path above (line 205-/256-).  Reaching the
		 * GesRequestPayload switch means a request-sized envelope carried
		 * a non-request opcode — fail closed.
		 */
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}

	/*
	 * spec-2.27 D3 / HC51 / HC52 — receiver-side dedup pre-lookup.
	 *
	 *	Only REQUEST / CONVERT / RELEASE share the work_queue path and are
	 *	candidates for retransmit on the caller side (BAST advisory stays
	 *	best-effort per HC85;  CANCEL_PENDING / DEADLOCK_* use dedicated
	 *	dispatch).  CONVERT is included defensively even though MVP retry
	 *	loop only retransmits REQUEST + RELEASE; future spec-2.28+ may
	 *	extend retransmit to CONVERT, and dedup is idempotent for any
	 *	registered key.
	 *
	 *	5-tuple key constructed from holder + opcode + payload-carried
	 *	shard_master_generation.  IN_FLIGHT_DUPLICATE -> drop silently
	 *	(caller will keep waiting; the original work_queue entry will
	 *	complete and cache the reply).  CACHED_REPLY -> resend cached
	 *	GesReplyPayload via lmon_reply outbound, skip work_queue.  FULL ->
	 *	REJECT_BUSY fail-closed.  MISS_REGISTERED -> proceed to enqueue.
	 */
	if (ges_request_uses_dedup(req->opcode)) {
		/* spec-5.5 D5 / §3.5 T6 — NOWAIT joins the dedup pre-lookup so a lost
		 * GRANT/REJECT reply retransmits idempotently:  the retransmit hits
		 * CACHED_REPLY (dkey.opcode == 15 distinguishes it from a blocking
		 * REQUEST) and resends the original verdict instead of re-deciding
		 * (which could see the requester's own just-built holder). */
		ClusterGesDedupKey dkey;
		uint8 dreply_buf[sizeof(GesReplyPayload)];
		uint16 dreply_len = 0;
		ClusterGesDedupLookupStatus dstatus;
		uint64 holder_request_id;

		holder_request_id = ges_request_holder_request_id(req);

		memset(&dkey, 0, sizeof(dkey));
		dkey.origin_node_id = (uint32)env->source_node_id;
		dkey.opcode = req->opcode;
		dkey.request_id = holder_request_id;
		dkey.cluster_epoch = holder_epoch;
		dkey.shard_master_generation = ges_request_shard_master_generation(req);
		dkey.holder_procno = req->holder_procno; /* spec-5.3 — per-request identity */

		dstatus = cluster_ges_dedup_lookup_or_register(&dkey, dreply_buf, sizeof(dreply_buf),
													   &dreply_len);
		switch (dstatus) {
		case CLUSTER_GES_DEDUP_IN_FLIGHT_DUPLICATE:
			/* Original request still being processed — drop the retransmit. */
			return;

		case CLUSTER_GES_DEDUP_CACHED_REPLY:
			/* Resend cached reply via lmon_reply outbound; no work_queue. */
			if (dreply_len > 0)
				cluster_grd_outbound_enqueue_lmon_reply(env->source_node_id, dreply_buf,
														(uint16)dreply_len);
			return;

		case CLUSTER_GES_DEDUP_STALE_REPROCESS:
			/* UNREACHABLE — STALE_REPROCESS is sweep-only bookkeeping
			 * (cluster_ges_dedup_drop_stale_entries counter); never
			 * returned by cluster_ges_dedup_lookup_or_register.  HC51 in
			 * cluster_ges_dedup.c §invalidation-model explicitly rejects
			 * inline stale detection (drop-and-reregister loop).  Stale
			 * entries are removed by the LMS restart sweep before the
			 * caller's retransmit arrives, after which the retransmit
			 * registers a fresh entry (MISS_REGISTERED).  Assert in debug
			 * to catch enum-misuse regressions. */
			Assert(false);
			return;

		case CLUSTER_GES_DEDUP_FULL: {
			GesReplyPayload reject;
			memset(&reject, 0, sizeof(reject));
			reject.opcode = GES_REPLY_OPCODE_REJECT;
			reject.reply_for_opcode = req->opcode;
			reject.reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;
			reject.holder_node_id = req->holder_node_id;
			reject.holder_procno = req->holder_procno;
			reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
			reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
			reject.holder_request_id_lo = req->holder_request_id_lo;
			reject.holder_request_id_hi = req->holder_request_id_hi;
			memcpy(reject.resid, req->resid, sizeof(reject.resid));
			cluster_grd_outbound_enqueue_lmon_reply(env->source_node_id, &reject, sizeof(reject));
			return;
		}

		case CLUSTER_GES_DEDUP_MISS_REGISTERED:
		default:
			/* Fresh entry registered.  Every drain path that emits a reply
			 * records the exact GesReplyPayload before enqueueing it, so later
			 * retransmits hit CACHED_REPLY instead of IN_FLIGHT_DUPLICATE. */
			break;
		}
	}

	/* Phase 1 (handler):  enqueue into work_queue.  Grant decision runs
	 * Phase 2 in LMON tick body (Step 4 D9 wires).  work_queue full →
	 * REJECT_BUSY reply via reserved pool (I46 nofail).
	 * S3 forensics step 1a inject — SKIP forces the full-queue reject so the
	 * requester-side reply-tail attribution RED is deterministic. */
	CLUSTER_INJECTION_POINT("cluster-ges-master-work-queue-full");
	if (cluster_injection_should_skip("cluster-ges-master-work-queue-full")
		|| !cluster_grd_work_queue_enqueue(env->source_node_id, payload, sizeof(*req))) {
		GesReplyPayload reject;

		cluster_grd_inc_ges_work_queue_full();
		memset(&reject, 0, sizeof(reject));
		reject.opcode = GES_REPLY_OPCODE_REJECT;
		/* PGRAC: spec-2.23 D1 / HC17 — echo original request opcode so the
		 * sender's reply wait table 5-tuple key matches.  Without this echo
		 * REQUEST and RELEASE replies sharing the same request_id slot would
		 * collide in the wait table. */
		reject.reply_for_opcode = req->opcode;
		reject.reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;
		reject.holder_node_id = req->holder_node_id;
		reject.holder_procno = req->holder_procno;
		reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
		reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
		reject.holder_request_id_lo = req->holder_request_id_lo;
		reject.holder_request_id_hi = req->holder_request_id_hi;
		memcpy(reject.resid, req->resid, sizeof(reject.resid));
		ges_record_dedup_reply_for_request(env->source_node_id, req, &reject);
		cluster_grd_outbound_enqueue_lmon_reply(env->source_node_id, &reject, sizeof(reject));
		return;
	}

	/*
	 * spec-2.18 Sprint A Step 1-6 skeleton: LMS daemon does not yet own
	 * the work_queue drain loop; LMON tick body remains the sole consumer.
	 * The cluster_lms_wake_drain() producer hook is retained as a no-op
	 * compatibility surface and will be wired (alongside the LMS-side CV
	 * consumer) in the Hardening round once the LMS ownership transfer is
	 * verified safe end-to-end.
	 */
}

void
cluster_ges_reply_handler(const ClusterICEnvelope *env, const void *payload)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	const GesReplyPayload *rep;
	uint64 holder_epoch;

	Assert(env != NULL);
	Assert(cluster_ges_state != NULL);

	if (pending) {
		cluster_ic_dispatch_defer(env);
		return;
	}

	pg_atomic_fetch_add_u64(&cluster_ges_state->reply_defer_count, 1);

	if (payload == NULL) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}
	rep = (const GesReplyPayload *)payload;

	holder_epoch
		= ((uint64)rep->holder_cluster_epoch_lo) | (((uint64)rep->holder_cluster_epoch_hi) << 32);

	if (!ges_validate_inbound(env, rep->holder_node_id, holder_epoch, rep->opcode,
							  GES_REPLY_OPCODE_GRANT, GES_REPLY_OPCODE_REJECT, false, serving)) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}

	/*
	 * PGRAC: spec-2.23 D2 / HC17 — 5-tuple reply correlation.
	 *
	 *	The reply identifies the original caller via the holder tuple
	 *	(holder_node_id == this node post-validation) plus the echoed
	 *	request_id and reply_for_opcode.  Build the same 5-tuple key
	 *	the caller used when inserting its wait entry, then look up.
	 *
	 *	Lookup miss → late reply (caller already timed out / canceled).
	 *	Drop silently (handler context cannot ereport) and bump the
	 *	late-drop counter so dump_ges surfaces it.
	 */
	{
		GesReplyWaitKey key;
		GesReplyDeliverResult dr;

		memset(&key, 0, sizeof(key));
		key.request_id
			= ((uint64)rep->holder_request_id_lo) | (((uint64)rep->holder_request_id_hi) << 32);
		key.source_node_id = cluster_node_id;		   /* this node was the sender */
		key.dest_node_id = (int32)env->source_node_id; /* replying master */
		key.request_opcode = rep->reply_for_opcode;
		key.cluster_epoch = holder_epoch;

		/* Atomic deliver (lookup + act under the HTAB lock) so a tombstone GRANT is
		 * recognized as an orphan race-free against the waiter's timeout. */
		dr = cluster_ges_reply_wait_deliver(&key, rep->opcode, rep->reject_reason);
		if (dr == GES_REPLY_DELIVER_NO_WAITER) {
			cluster_ges_inc_reply_late_drop();
			ereport(DEBUG2,
					(errmsg_internal("cluster_ges_reply: late reply (no waiter) "
									 "request_id=" UINT64_FORMAT " opcode=%u from peer %u",
									 key.request_id, rep->reply_for_opcode, env->source_node_id)));
			return;
		}
		if (dr == GES_REPLY_DELIVER_ORPHAN) {
			/*
			 * spec-5.16 (P0, Rule 8.A) — orphan-grant auto-release.  The master popped
			 * + granted a waiter this node had already abandoned at the bounded GES
			 * timeout (its reply-wait entry is a tombstone, not deleted).  Left alone
			 * the master would count US as a live holder — a phantom holder that blocks
			 * every later acquire of the key (the requester's retry conflicts with its
			 * own orphan; surfaced by spec-5.16 t/326 across a rejoin transient).  The
			 * existing master-side pop-guard/P6 only reaps a waiter whose owner NODE is
			 * dead; a timed-out-but-alive requester needs this requester-side undo.
			 * Send a fire-and-forget RELEASE with the echoed holder tuple so the
			 * master's release-drain removes the phantom holder (idempotent — a
			 * duplicate/retransmitted orphan GRANT finds the tombstone already gone and
			 * is dropped as NO_WAITER).
			 */
			GesRequestPayload rel;

			cluster_ges_inc_reply_late_drop();
			memset(&rel, 0, sizeof(rel));
			rel.opcode = GES_REQ_OPCODE_RELEASE;
			rel.holder_node_id = rep->holder_node_id;
			rel.holder_procno = rep->holder_procno;
			rel.holder_cluster_epoch_lo = rep->holder_cluster_epoch_lo;
			rel.holder_cluster_epoch_hi = rep->holder_cluster_epoch_hi;
			rel.holder_request_id_lo = rep->holder_request_id_lo;
			rel.holder_request_id_hi = rep->holder_request_id_hi;
			memcpy(rel.resid, rep->resid, sizeof(rel.resid));
			cluster_grd_outbound_enqueue_cleanup_release(env->source_node_id, &rel, sizeof(rel));
			return;
		}
		/* GES_REPLY_DELIVER_WOKE — verdict delivered to the live waiter. */
	}
}

/*
 * Build a GES_REPLY GRANT envelope addressed to a popped waiter and
 * enqueue it via the LMON reply ring.  Helper for the drain path; keeps
 * the envelope construction local to the file.
 */
static void
ges_send_grant_reply(int32 dest_node_id, const ClusterGrdHolderId *holder,
					 const ClusterResId *resid, uint32 request_opcode, GesReplyPayload *reply_out)
{
	GesReplyPayload reply;

	memset(&reply, 0, sizeof(reply));
	reply.opcode = GES_REPLY_OPCODE_GRANT;
	reply.reply_for_opcode = request_opcode;
	reply.reject_reason = GES_REJECT_REASON_NONE;
	reply.holder_node_id = (uint32)holder->node_id;
	reply.holder_procno = holder->procno;
	reply.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
	reply.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	reply.holder_request_id_lo = (uint32)(holder->request_id & 0xffffffffu);
	reply.holder_request_id_hi = (uint32)(holder->request_id >> 32);
	memcpy(reply.resid, resid, sizeof(reply.resid));
	if (reply_out != NULL)
		*reply_out = reply;
	cluster_grd_outbound_enqueue_lmon_reply((uint32)dest_node_id, &reply, sizeof(reply));
}

/*
 * spec-5.3 — wake a LOCAL waiter's reply-wait entry directly (no wire) when
 * the master and the requesting backend share this node.  Mirrors the wake the
 * reply handler performs for cross-node replies.  The convert path (and a
 * local-master convert that was enqueued then drained) routes through here.
 */
static void
ges_local_wake_reply(int32 source_node_id, uint64 request_id, uint64 cluster_epoch,
					 uint32 request_opcode, uint32 reply_opcode, uint32 reject_reason)
{
	GesReplyWaitKey key;
	GesReplyWaitEntry *entry;

	memset(&key, 0, sizeof(key));
	key.request_id = request_id;
	key.source_node_id = source_node_id; /* the requesting backend's node (this node) */
	key.dest_node_id = cluster_node_id;	 /* local master */
	key.request_opcode = request_opcode;
	key.cluster_epoch = cluster_epoch;

	entry = cluster_ges_reply_wait_lookup(&key);
	if (entry != NULL)
		cluster_ges_reply_wait_wake(entry, reply_opcode, reject_reason);
	/* else: no local waiter (already timed out / never inserted) — drop. */
}

/*
 * spec-5.3 — route a GRANT for a drained identity (REQUEST waiter or CONVERT):
 * a local source wakes its own reply-wait entry; a remote source gets a wire
 * GES_REPLY GRANT + a recorded dedup reply (so a retransmit hits CACHED_REPLY).
 */
static void
ges_dispatch_grant_identity(const ClusterGrdGrantIdentity *g, const ClusterResId *resid,
							bool serving)
{
	if (!ges_readiness_allows_grant(g, resid, serving))
		return;
	if (g->source_node_id == cluster_node_id) {
		ges_local_wake_reply(g->source_node_id, g->holder.request_id, g->holder.cluster_epoch,
							 g->request_opcode, GES_REPLY_OPCODE_GRANT, GES_REJECT_REASON_NONE);
	} else {
		GesReplyPayload reply;

		ges_send_grant_reply(g->source_node_id, &g->holder, resid, g->request_opcode, &reply);
		ges_record_dedup_reply((uint32)g->source_node_id, g->request_opcode, g->holder.request_id,
							   g->holder.cluster_epoch, g->shard_master_generation,
							   g->holder.procno, &reply);
	}
}

/*
 * cluster_ges_release_and_drain_local -- spec-5.5 P0 fix.
 *
 *	Normal-release drain when the resource master is THIS node.  The GRD entry
 *	(holder + any queued blocking waiters) lives locally, so the release must
 *	remove the holder, drain the convert queue + one FIFO waiter, and WAKE each
 *	granted identity — exactly what the remote GES_RELEASE handler does for a
 *	remote master (cluster_ges_lmon_drain_work_queue, GES_REQ_OPCODE_RELEASE).
 *	This is the single mirror of that drain pattern for the local-master path.
 *
 *	Without it, cluster_lock_acquire_s6_release's cluster_grd_release_holder_by_id
 *	deletes the holder but never pops a waiter, so a cross-node blocking
 *	pg_advisory_lock() (or any blocking enqueue) on a key mastered here would
 *	false-timeout 53R70 — or hang when cluster.ges_request_timeout_ms = -1.
 *	release_and_drain itself removes the holder, so the caller must NOT also call
 *	release_holder_by_id on this path.  The return value is a GES reject reason:
 *	NONE only after the exact holder was removed or confirmed absent under a
 *	stable local-master routing generation. Absence is an idempotent release,
 *	not a grant; unavailable GRD authority, unknown/remastered owner and invalid
 *	input remain non-affirmative.
 */
static uint32
ges_release_and_drain_local_admitted(const struct ClusterResId *resid,
									 const struct ClusterGrdHolderId *holder, bool serving)
{
	ClusterGrdGrantBatch granted = { 0 };
	uint64 generation_before;
	uint64 generation_after;
	int32 master_before;
	int32 master_after;
	int n_granted;
	int i;

	if (resid == NULL || holder == NULL)
		return GES_REJECT_REASON_TIMEOUT;
	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return GES_REJECT_REASON_SHARD_FROZEN;
	/* PGRAC: every local retirement, including recovery, must be witnessed
	 * by the current master. No missing local copy can certify a remote hold.
	 * Author: SqlRush <sqlrush@gmail.com> */
	master_before = cluster_grd_lookup_master_gen(resid, &generation_before);
	if (master_before != cluster_node_id)
		return GES_REJECT_REASON_MASTER_DEAD_NATIVE;
	if (cluster_authority_readiness_managed() && !serving
		&& !ges_startup_cf_handoff_allowed(resid)) {
		LOCKMODE held_mode;
		ClusterGrdEntryResult release_result;

		if (!ges_recovery_release_resid_allowed(resid)
			|| (cluster_grd_holder_mode_by_id(resid, holder, &held_mode)
				&& !cluster_recovery_authority_resid_mode_allowed(resid, held_mode)))
			return GES_REJECT_REASON_SHARD_FROZEN;
		release_result = cluster_grd_release_holder_by_id(resid, holder);
		if (release_result != CLUSTER_GRD_ENTRY_OK && release_result != CLUSTER_GRD_ENTRY_NOT_FOUND)
			return GES_REJECT_REASON_TIMEOUT;
		n_granted = 0; /* Repeated release cannot open ordinary waiters. */
	} else {
		n_granted = cluster_grd_release_and_drain_all(resid, holder, &granted);
		if (n_granted == CLUSTER_GRD_RELEASE_NOT_FOUND)
			n_granted = 0;
		else if (n_granted < 0) {
			cluster_grd_grant_batch_free(&granted);
			return GES_REJECT_REASON_TIMEOUT;
		}
	}

	master_after = cluster_grd_lookup_master_gen(resid, &generation_after);
	if (master_after != cluster_node_id || generation_after != generation_before) {
		cluster_grd_grant_batch_free(&granted);
		return GES_REJECT_REASON_MASTER_DEAD_NATIVE;
	}
	if (!ges_readiness_allows_local_release_origin(resid, serving)) {
		cluster_grd_grant_batch_free(&granted);
		return GES_REJECT_REASON_SHARD_FROZEN;
	}
	for (i = 0; i < n_granted; i++)
		ges_dispatch_grant_identity(&granted.items[i], resid, serving);
	cluster_grd_grant_batch_free(&granted);
	return GES_REJECT_REASON_NONE;
}

uint32
cluster_ges_release_and_drain_local(const ClusterResId *resid, const ClusterGrdHolderId *holder)
{
	bool pending;
	bool serving = ges_serving_wait(0, &pending);

	return ges_release_and_drain_local_admitted(resid, holder, serving);
}

/* Cancellation/exit and the block0 asynchronous owner cannot wait here.
 * A pending observation transfers the exact release to the existing reliable
 * cleanup queue; its local loopback feeds the ordinary LMON mutation owner.
 * This is cleanup responsibility, never a terminal release acknowledgement. */
void
cluster_ges_release_and_drain_local_deferred(const ClusterResId *resid,
											 const ClusterGrdHolderId *holder)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);
	uint64 generation;
	GesRequestPayload release = { 0 };

	if (!pending) {
		(void)ges_release_and_drain_local_admitted(resid, holder, serving);
		return;
	}
	if (resid == NULL || holder == NULL || holder->node_id != cluster_node_id
		|| holder->request_id == 0
		|| cluster_grd_lookup_master_gen(resid, &generation) != cluster_node_id)
		return;
	release.opcode = GES_REQ_OPCODE_RELEASE;
	release.holder_node_id = holder->node_id;
	release.holder_procno = holder->procno;
	release.holder_cluster_epoch_lo = (uint32)holder->cluster_epoch;
	release.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	release.holder_request_id_lo = (uint32)holder->request_id;
	release.holder_request_id_hi = (uint32)(holder->request_id >> 32);
	release.shard_master_generation_lo = (uint32)generation;
	release.shard_master_generation_hi = (uint32)(generation >> 32);
	memcpy(release.resid, resid, sizeof(*resid));
	cluster_grd_outbound_enqueue_cleanup_release(cluster_node_id, &release, sizeof(release));
}

/*
 * Ordered control retirement removes all exact request footprints. It is
 * not a holder-only RELEASE, and cannot authorize ordinary recovery traffic.
 * Author: SqlRush <sqlrush@gmail.com>
 */
ClusterControlRetireVerb
cluster_ges_control_retire_at_master(const ClusterControlRetireMessage *message,
									 const ClusterControlRequestCut *cut)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	ClusterControlRequestCut current;
	ClusterGrdGrantBatch granted = { 0 };
	const ClusterGrdHolderId *holder;
	bool receipts_done;
	int n, i;
	bool may_drain;

	if (pending)
		return CLUSTER_CONTROL_RETIRE_RETRY;

	if (MyBackendType != B_LMON || message == NULL || cut == NULL
		|| !cluster_control_retire_cut(&message->key.resid, &current)
		|| current.master != cluster_node_id || current.master != cut->master
		|| current.epoch != cut->epoch || current.generation != cut->generation
		|| message->cleanup_epoch != current.epoch)
		return CLUSTER_CONTROL_RETIRE_RETRY;
	holder = &message->key.holder;
	/* Only the sealed startup singleton CF may hand off before serving.
	 * Other recovery retirement still cannot thaw DATA or ordinary queues. */
	may_drain = !cluster_authority_readiness_managed() || serving
				|| ges_startup_cf_handoff_allowed(&message->key.resid);
	n = cluster_grd_retire_request_and_drain_all(&message->key.resid, holder,
												 message->previous_request, message->previous_mode,
												 may_drain, &granted);
	if (n == CLUSTER_GRD_RETIRE_INVALID) {
		cluster_grd_grant_batch_free(&granted);
		return CLUSTER_CONTROL_RETIRE_INVALID;
	}
	if (n == CLUSTER_GRD_RELEASE_NOT_FOUND)
		n = 0;
	if (n < 0) {
		cluster_grd_grant_batch_free(&granted);
		return CLUSTER_CONTROL_RETIRE_RETRY;
	}
	receipts_done = cluster_ges_dedup_retire_control_request(
		holder->node_id, holder->procno, holder->cluster_epoch, holder->request_id);
	if (!cluster_control_retire_cut(&message->key.resid, &current) || current.master != cut->master
		|| current.epoch != cut->epoch || current.generation != cut->generation) {
		cluster_grd_grant_batch_free(&granted);
		return CLUSTER_CONTROL_RETIRE_RETRY;
	}
	/* Even a missing dedup table must not swallow a successor already
	 * installed by the GRD. Only the retirement ACK remains nonterminal. */
	for (i = 0; i < n; i++)
		ges_dispatch_grant_identity(&granted.items[i], &message->key.resid, serving);
	cluster_grd_grant_batch_free(&granted);
	return receipts_done ? CLUSTER_CONTROL_RETIRED : CLUSTER_CONTROL_RETIRE_RETRY;
}

/* Route a convert REJECT to the exact local waiter or remote reply/dedup. */
static void
ges_dispatch_reject(int32 source_node_id, const ClusterGrdHolderId *holder,
					const ClusterResId *resid, uint32 reply_for_opcode, uint32 reject_reason,
					uint64 shard_master_generation)
{
	if (source_node_id == cluster_node_id) {
		ges_local_wake_reply(source_node_id, holder->request_id, holder->cluster_epoch,
							 reply_for_opcode, GES_REPLY_OPCODE_REJECT, reject_reason);
	} else {
		GesReplyPayload reject;

		memset(&reject, 0, sizeof(reject));
		reject.opcode = GES_REPLY_OPCODE_REJECT;
		reject.reply_for_opcode = reply_for_opcode;
		reject.reject_reason = reject_reason;
		reject.holder_node_id = (uint32)holder->node_id;
		reject.holder_procno = holder->procno;
		reject.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
		reject.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
		reject.holder_request_id_lo = (uint32)(holder->request_id & 0xffffffffu);
		reject.holder_request_id_hi = (uint32)(holder->request_id >> 32);
		memcpy(reject.resid, resid, sizeof(reject.resid));
		ges_record_dedup_reply((uint32)source_node_id, reply_for_opcode, holder->request_id,
							   holder->cluster_epoch, shard_master_generation, holder->procno,
							   &reject);
		cluster_grd_outbound_enqueue_lmon_reply((uint32)source_node_id, &reject, sizeof(reject));
	}
}

/* Ingress validation predates queueing. No queued mutation may use an
 * obsolete epoch, routing generation or master, including a late acquisition
 * that would otherwise recreate a holder after retirement.
 * Author: SqlRush <sqlrush@gmail.com> */
static uint32
ges_mutation_drain_refusal(const ClusterResId *resid, const ClusterGrdHolderId *holder,
						   int32 source, uint64 queued_generation)
{
	uint64 current_generation;
	int32 master;

	if (holder->cluster_epoch != cluster_epoch_get_current() || holder->request_id == 0
		|| holder->node_id != (uint32)source)
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	master = cluster_grd_lookup_master_gen(resid, &current_generation);
	if (master < 0 || master != cluster_node_id)
		return GES_REJECT_REASON_MASTER_DEAD_NATIVE;
	if (current_generation != queued_generation)
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	return GES_REJECT_REASON_NONE;
}

/* Original enqueue snapshot only. Remote procno never indexes local ProcGlobal;
 * its PID is joined with the exact CF_RETURN grant on the hosting node. */
static void
ges_trace_cf_blockers(const ClusterResId *resid, int mode, const ClusterGrdHolderId *waiter,
					  int32 waiter_host, const ClusterGrdConflictHolder *holders, int n_holders)
{
	ClusterGrdConflictHolder empty = { 0 };
	TimestampTz now;
	int rows;

	if (!cluster_trace_control_config || CritSectionCount != 0 || resid == NULL
		|| resid->type != CLUSTER_CF_RESID_TYPE || waiter == NULL || n_holders < 0
		|| (n_holders > 0 && holders == NULL))
		return;
	now = GetCurrentTimestamp();
	rows = Min(n_holders, 16);
	for (int i = 0; i < Max(rows, 1); ++i) {
		const ClusterGrdConflictHolder *h = rows == 0 ? &empty : &holders[i];
		ereport(LOG,
			(errmsg("PGRAC_FAMILY=CF_BLOCKER resource=CF res_type=%u lockmethod=%u field1=%u field2=%u field3=%u ts=" INT64_FORMAT
					" master_node=%d wanted_mode=%d waiter_host_node=%d waiter_node=%u waiter_procno=%u"
					" waiter_epoch=" UINT64_FORMAT " waiter_request_id=" UINT64_FORMAT
					" holder_present=%d holder_host_node=%d holder_node=%u holder_procno=%u"
					" holder_epoch=" UINT64_FORMAT " holder_request_id=" UINT64_FORMAT
					" held_mode=%d holder_pid=0 pid_known=0 conflicts=%d omitted=%d",
					resid->type, resid->lockmethodid, resid->field1, resid->field2, resid->field3,
					now, cluster_node_id, mode, waiter_host,
					waiter->node_id, waiter->procno, waiter->cluster_epoch, waiter->request_id,
					rows != 0, rows == 0 ? -1 : h->source_node_id, h->holder.node_id,
					h->holder.procno, h->holder.cluster_epoch, h->holder.request_id,
					(int)h->held_mode, n_holders, n_holders - rows)));
	}
}

int
cluster_ges_lmon_drain_work_queue(void)
{
	ClusterGrdWorkItem item;
	int drained = 0;

	while (drained < 64) {
		bool pending;
		bool serving = ges_serving_observe(&pending);
		const GesRequestPayload *req;
		ClusterGrdHolderId holder;
		ClusterResId resid;
		uint64 holder_epoch;
		uint64 holder_request_id;
		uint32 refusal;

		if (pending || !cluster_grd_work_queue_dequeue(&item))
			break;

		drained++;

		if (cluster_shared_config
			&& cluster_control_retire_is_frame(item.payload, item.payload_len)) {
			cluster_control_retire_drain(&item);
			continue;
		}
		if (cluster_shared_config
			&& cluster_ges_holder_probe_is_frame(item.payload, item.payload_len)) {
			cluster_ges_holder_probe_drain(&item);
			continue;
		}
		if (item.payload_len != sizeof(GesRequestPayload)) {
			cluster_grd_inc_ges_inbound_validation_fail();
			continue;
		}

		req = (const GesRequestPayload *)item.payload;

		holder_epoch = ges_request_holder_epoch(req);
		holder_request_id = ges_request_holder_request_id(req);

		holder.node_id = req->holder_node_id;
		holder.procno = req->holder_procno;
		holder.cluster_epoch = holder_epoch;
		holder.request_id = holder_request_id;
		memcpy(&resid, req->resid, sizeof(resid));

		/* Revalidate at the mutation owner even though ingress already gated
		 * the frame.  A readiness loss between enqueue and drain therefore
		 * produces a correlated fail-closed reply and no GRD mutation. */
		if (!ges_readiness_allows_master_request(req->opcode, &resid, (LOCKMODE)req->lockmode,
												 &holder, serving)) {
			ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
								GES_REJECT_REASON_WORK_QUEUE_FULL,
								ges_request_shard_master_generation(req));
			continue;
		}

		refusal = ges_mutation_drain_refusal(&resid, &holder, (int32)item.source_node_id,
											 item.routing_generation);
		if (refusal != GES_REJECT_REASON_NONE) {
			ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode, refusal,
								ges_request_shard_master_generation(req));
			continue;
		}

		switch ((GesRequestOpcode)req->opcode) {
		case GES_REQ_OPCODE_REQUEST:
		case GES_REQ_OPCODE_REQUEST_NOWAIT: {
			/*
				 * spec-2.23 D6 — GRD-owned conflict matrix + waiter queue.
				 *
				 *	enqueue_or_grant handles the entry lock, conflict scan
				 *	via the frozen matrix (ges_modes_compatible, spec-5.1b D1),
				 *	and either grants immediately
				 *	or enqueues a waiter carrying the full reply identity
				 *	(HC17/HC19).  conflict_holders[] surface is consumed by
				 *	Step 5 D4 cluster_ges_send_bast_targeted (HC18 BAST
				 *	target filter).
				 *
				 *	spec-5.5 D5 — REQUEST_NOWAIT (try-lock) takes the conditional
				 *	variant grant_conditional:  a conflict returns
				 *	CLUSTER_GRD_CONFLICT_NOWAIT (REJECT LOCK_CONFLICT, no waiter,
				 *	no BAST) instead of enqueuing.  The grant path is identical.
				 */
			bool conditional
				= (req->opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && req->current_mode == NoLock);
			bool conditional_convert
				= (req->opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && req->current_mode != NoLock);
			ClusterGrdConflictHolder *conflict_holders = NULL;
			int n_conflict = 0;
			ClusterGrdGrantAction action;
			uint64 generation = ges_request_shard_master_generation(req);

			/* RF-ROOT P6 S05-3H -- opcode 15 with a nonzero current_mode is
			 * the WALR-only conditional S->X conversion.  It is deliberately
			 * decided before the REQUEST path so a conflict cannot create a
			 * second holder or a converts[] waiter. */
			if (conditional_convert) {
				ClusterGrdConvertResult convert_result;

				if (resid.type != CLUSTER_WAL_RETENTION_RESID_TYPE || req->current_mode != ShareLock
					|| req->lockmode != ExclusiveLock) {
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_ILLEGAL_CONVERT, generation);
					break;
				}
				if (cluster_grd_shard_phase(cluster_grd_shard_for_resource(&resid))
					!= GRD_SHARD_NORMAL) {
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_SHARD_FROZEN, generation);
					break;
				}
				convert_result = cluster_grd_convert_nowait(
					&resid, holder.node_id, holder.procno, holder.cluster_epoch,
					(LOCKMODE)req->current_mode, (LOCKMODE)req->lockmode, holder.request_id,
					req->wait_seq, (int32)item.source_node_id, generation);
				if (convert_result == CLUSTER_GRD_CONVERT_GRANTED_INPLACE) {
					ClusterGrdGrantIdentity grant;

					memset(&grant, 0, sizeof(grant));
					grant.holder = holder;
					grant.source_node_id = (int32)item.source_node_id;
					grant.request_opcode = req->opcode;
					grant.shard_master_generation = generation;
					grant.mode = (LOCKMODE)req->lockmode;
					ges_dispatch_grant_identity(&grant, &resid, serving);
				} else {
					uint32 reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;

					if (convert_result == CLUSTER_GRD_CONVERT_CONFLICT_NOWAIT)
						reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
					else if (convert_result == CLUSTER_GRD_CONVERT_ILLEGAL)
						reject_reason = GES_REJECT_REASON_ILLEGAL_CONVERT;
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										reject_reason, generation);
				}
				break;
			}

			/*
				 * spec-4.6 D4 — master-side shard recovery gate.  A shard
				 * in FROZEN/REBUILDING must not serve new grants:  the
				 * holder rebuild (D3) is still filling holders[], so a
				 * grant decided against the partial set could double
				 * grant.  REJECT(SHARD_FROZEN);  the requester short-waits
				 * and retries (or raises 53R9I).  REDECLARE/RELEASE stay
				 * allowed (they are the rebuild traffic itself).
				 */
			if (cluster_grd_shard_phase(cluster_grd_shard_for_resource(&resid)) != GRD_SHARD_NORMAL
				&& !cluster_grd_control_recovery_ready(&resid, (LOCKMODE)req->lockmode)) {
				GesReplyPayload reject;

				memset(&reject, 0, sizeof(reject));
				reject.opcode = GES_REPLY_OPCODE_REJECT;
				reject.reply_for_opcode = req->opcode;
				reject.reject_reason = GES_REJECT_REASON_SHARD_FROZEN;
				reject.holder_node_id = req->holder_node_id;
				reject.holder_procno = req->holder_procno;
				reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
				reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
				reject.holder_request_id_lo = req->holder_request_id_lo;
				reject.holder_request_id_hi = req->holder_request_id_hi;
				memcpy(reject.resid, req->resid, sizeof(reject.resid));
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reject);
				cluster_grd_outbound_enqueue_lmon_reply(item.source_node_id, &reject,
														sizeof(reject));
				break;
			}

			action = conditional
						 ? cluster_grd_entry_grant_conditional_meta(
							   &resid, &holder, (int32)item.source_node_id, holder_request_id,
							   (ClusterGrdWaiterMeta){ req->waiter_xid, req->wait_seq,
													   req->lock_group_procno_plus_one },
							   ges_request_shard_master_generation(req), req->opcode,
							   (int)req->lockmode, &conflict_holders, &n_conflict)
						 : cluster_grd_entry_enqueue_or_grant_meta(
							   &resid, &holder, (int32)item.source_node_id, holder_request_id,
							   (ClusterGrdWaiterMeta){ req->waiter_xid, req->wait_seq,
													   req->lock_group_procno_plus_one },
							   ges_request_shard_master_generation(req), req->opcode,
							   (int)req->lockmode, &conflict_holders, &n_conflict);

			if (action == CLUSTER_GRD_GRANT_NOW) {
				if (cluster_lms_native_probe_required(&resid, (LOCKMODE)req->lockmode)) {
					if (!cluster_lms_native_probe_schedule_grant(
							&resid, (LOCKMODE)req->lockmode, &holder, (int32)item.source_node_id,
							req->opcode, ges_request_shard_master_generation(req),
							item.routing_generation,
							/* REQUEST: no convert locator */ NoLock)) {
						GesReplyPayload reject;

						(void)cluster_grd_release_holder_by_id(&resid, &holder);
						memset(&reject, 0, sizeof(reject));
						reject.opcode = GES_REPLY_OPCODE_REJECT;
						reject.reply_for_opcode = req->opcode;
						reject.reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;
						reject.holder_node_id = req->holder_node_id;
						reject.holder_procno = req->holder_procno;
						reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
						reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
						reject.holder_request_id_lo = req->holder_request_id_lo;
						reject.holder_request_id_hi = req->holder_request_id_hi;
						memcpy(reject.resid, req->resid, sizeof(reject.resid));
						ges_record_dedup_reply_for_request((uint32)item.source_node_id, req,
														   &reject);
						cluster_grd_outbound_enqueue_lmon_reply(item.source_node_id, &reject,
																sizeof(reject));
					}
				} else {
					GesReplyPayload reply;
					ges_send_grant_reply((int32)item.source_node_id, &holder, &resid, req->opcode,
										 &reply);
					ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reply);
				}
			} else if (action == CLUSTER_GRD_ENQUEUED_WAITER) {
				ges_trace_cf_blockers(&resid, (int)req->lockmode, &holder, (int32)item.source_node_id,
									  conflict_holders, n_conflict);
				/*
					 * spec-2.23 D4 / HC18 — targeted BAST.  conflict_holders
					 * was captured under entry->lock in enqueue_or_grant;
					 * send_bast_targeted re-verifies the conflict via the
					 * frozen matrix (ges_modes_compatible, spec-5.1b D1) at
					 * send time and skips entries that the concurrent
					 * release path may have already cleared.
					 */
				if (n_conflict > 0)
					cluster_ges_send_bast_targeted(&resid, (int)req->lockmode, conflict_holders,
												   n_conflict);
			} else if (action == CLUSTER_GRD_CONFLICT_NOWAIT) {
				/*
				 * spec-5.5 D5 / T5 — try-lock conflict.  REJECT LOCK_CONFLICT
				 * immediately:  no waiter was enqueued and no BAST is sent (the
				 * key behavioural difference from a blocking REQUEST conflict).
				 * The requester maps LOCK_CONFLICT -> LOCKACQUIRE_NOT_AVAIL
				 * (pg_try_advisory_lock returns false).  Record the reply so a
				 * retransmitted NOWAIT hits CACHED_REPLY (§3.5 T6 idempotent).
				 */
				GesReplyPayload reject;

				memset(&reject, 0, sizeof(reject));
				reject.opcode = GES_REPLY_OPCODE_REJECT;
				reject.reply_for_opcode = req->opcode;
				reject.reject_reason = GES_REJECT_REASON_LOCK_CONFLICT;
				reject.holder_node_id = req->holder_node_id;
				reject.holder_procno = req->holder_procno;
				reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
				reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
				reject.holder_request_id_lo = req->holder_request_id_lo;
				reject.holder_request_id_hi = req->holder_request_id_hi;
				memcpy(reject.resid, req->resid, sizeof(reject.resid));
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reject);
				cluster_grd_outbound_enqueue_lmon_reply(item.source_node_id, &reject,
														sizeof(reject));
			} else if (action == CLUSTER_GRD_WAIT_QUEUE_FULL) {
				GesReplyPayload reject;

				memset(&reject, 0, sizeof(reject));
				reject.opcode = GES_REPLY_OPCODE_REJECT;
				reject.reply_for_opcode = req->opcode;
				reject.reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;
				reject.holder_node_id = req->holder_node_id;
				reject.holder_procno = req->holder_procno;
				reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
				reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
				reject.holder_request_id_lo = req->holder_request_id_lo;
				reject.holder_request_id_hi = req->holder_request_id_hi;
				memcpy(reject.resid, req->resid, sizeof(reject.resid));
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reject);
				cluster_grd_outbound_enqueue_lmon_reply(item.source_node_id, &reject,
														sizeof(reject));
			}
			/* CLUSTER_GRD_NOT_READY → silently retry on next drain tick. */
			if (conflict_holders != NULL)
				pfree(conflict_holders);
			break;
		}
		case GES_REQ_OPCODE_CONVERT: {
			/*
			 * spec-5.3 D3 / §3.2 / §3.5 — LIVE cross-node lock conversion (TM
			 * table-lock S->X upgrade, the first real convert consumer).
			 * Locates the OLD holder by (node,procno,current_mode) and runs the
			 * 5.1b partial-order decision.  A LATERAL / no-holder conversion is
			 * fail-closed 53R74 (NOT FEATURE_NOT_SUPPORTED) — protocol rejection
			 * never uses ereport on this thread (review-2 P1); the requester
			 * maps the reason.
			 */
			LOCKMODE requested_mode = (LOCKMODE)req->lockmode;
			LOCKMODE convert_old_mode = (LOCKMODE)req->current_mode;
			uint64 generation = ges_request_shard_master_generation(req);

			/* spec-4.6 master-side shard recovery gate (mirror REQUEST). */
			if (cluster_grd_shard_phase(cluster_grd_shard_for_resource(&resid))
				!= GRD_SHARD_NORMAL) {
				ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
									GES_REJECT_REASON_SHARD_FROZEN, generation);
				break;
			}

			/*
			 * spec-5.3 §3.2 8A-2 — when the upgrade target needs a native-lock
			 * probe (remote <SUEX native holders may conflict with the >=SUEX
			 * target), the master must NOT pre-mutate.  Schedule the probe and
			 * let the LMS resolve path COMMIT the convert on CLEAR (via
			 * cluster_grd_convert_grant_by_backend), leaving the old holder
			 * untouched on TIMEOUT (fail-closed, no false-grant).  Only for
			 * REMOTE sources — a local-master requester already ran the
			 * synchronous probe in cluster_ges_send_convert_and_wait.
			 */
			if (item.source_node_id != (uint32)cluster_node_id
				&& cluster_lms_native_probe_required(&resid, requested_mode)) {
				bool sched = cluster_lms_native_probe_schedule_grant(
					&resid, requested_mode, &holder, (int32)item.source_node_id, req->opcode,
					generation, item.routing_generation, convert_old_mode);
				if (!sched)
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_WORK_QUEUE_FULL, generation);
				/* else: GRANT/REJECT sent later by the LMS resolve path. */
				break;
			}

			{
				ClusterGrdConflictHolder *conflict_holders = NULL;
				int n_conflict = 0;
				ClusterGrdConvertResult cr;

				cr = cluster_grd_convert_or_enqueue_meta(
					&resid, (int32)holder.node_id, holder.procno, holder.cluster_epoch,
					convert_old_mode, requested_mode, holder.request_id, (int32)item.source_node_id,
					generation,
					(ClusterGrdWaiterMeta){ req->waiter_xid, req->wait_seq,
											req->lock_group_procno_plus_one },
					&conflict_holders, &n_conflict);

				switch (cr) {
				case CLUSTER_GRD_CONVERT_GRANTED_INPLACE: {
					ClusterGrdGrantIdentity g;

					memset(&g, 0, sizeof(g));
					g.holder = holder; /* holder.request_id == convert_request_id (R_new) */
					g.source_node_id = (int32)item.source_node_id;
					g.request_opcode = req->opcode;
					g.shard_master_generation = generation;
					g.mode = requested_mode;
					ges_dispatch_grant_identity(&g, &resid, serving);
					break;
				}
				case CLUSTER_GRD_CONVERT_ENQUEUED:
					/* spec-5.3 D9 — advisory BAST to the conflicting holders;
					 * the requester waits (ClusterGesConvertWait) for the
					 * release drain to grant the convert. */
					if (n_conflict > 0)
						cluster_ges_send_bast_targeted(&resid, (int)requested_mode,
													   conflict_holders, n_conflict);
					break;
				case CLUSTER_GRD_CONVERT_ILLEGAL:
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_ILLEGAL_CONVERT, generation);
					break;
				case CLUSTER_GRD_CONVERT_QUEUE_FULL:
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_WORK_QUEUE_FULL, generation);
					break;
				case CLUSTER_GRD_CONVERT_NOT_READY:
				default:
					/* GRD not ready — silently retry on the next drain tick. */
					break;
				}
				if (conflict_holders != NULL)
					pfree(conflict_holders);
			}
			break;
		}
		case GES_REQ_OPCODE_CONVERT_ROLLBACK: {
			/*
			 * spec-5.3 §3.1a T4 — restore a slot upgraded by a convert back to
			 * its pre-convert (old_mode, R_old).  lockmode locates the upgraded
			 * slot; current_mode = old_mode; holder.request_id = R_old.  Strict
			 * inverse of the convert (NOT a release).  Idempotent: a no-op at
			 * the master if it never mutated (e.g. the convert was rejected /
			 * native-probe never cleared) — the requester sends this on any
			 * post-OK_CONVERTED backout to close the false-grant window.
			 */
			(void)cluster_grd_rollback_convert(&resid, (int32)holder.node_id, holder.procno,
											   (LOCKMODE)req->lockmode, (LOCKMODE)req->current_mode,
											   holder.request_id,
											   req->wait_seq /* convert_request_id */);
			{
				GesReplyPayload reply;

				ges_send_grant_reply((int32)item.source_node_id, &holder, &resid, req->opcode,
									 &reply);
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reply);
			}
			break;
		}
		case GES_REQ_OPCODE_RELEASE: {
			/*
				 * spec-5.3 D3 — release_and_drain removes the holder then drains
				 * the convert queue (priority over waiters) AND one FIFO waiter,
				 * returning each granted identity tagged REQUEST or CONVERT.
				 */
			ClusterGrdGrantBatch granted = { 0 };
			uint64 generation_before = item.routing_generation;
			uint64 generation_after;
			int n_granted;

			/* The common guard checked this exact receiver cut. Do not replace
			 * it with an intermediate observation: a cut change before removal
			 * must still prevent retirement confirmation afterwards.
			 * Author: SqlRush <sqlrush@gmail.com> */

			if (cluster_authority_readiness_managed() && !serving
				&& !ges_startup_cf_handoff_allowed(&resid)) {
				ClusterGrdEntryResult release_result;

				/* Recovery releases may remove only the exact CF/WALR holder.
				 * Promoting a pre-existing ordinary waiter would publish service
				 * before SERVING_READY. */
				n_granted = 0;
				release_result = cluster_grd_release_holder_by_id(&resid, &holder);
				if (release_result != CLUSTER_GRD_ENTRY_OK
					&& release_result != CLUSTER_GRD_ENTRY_NOT_FOUND) {
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_WORK_QUEUE_FULL,
										ges_request_shard_master_generation(req));
					cluster_grd_grant_batch_free(&granted);
					break;
				}
			} else {
				n_granted = cluster_grd_release_and_drain_all(&resid, &holder, &granted);
				if (n_granted == CLUSTER_GRD_RELEASE_NOT_READY) {
					ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
										GES_REJECT_REASON_WORK_QUEUE_FULL,
										ges_request_shard_master_generation(req));
					cluster_grd_grant_batch_free(&granted);
					break;
				}
				if (n_granted == CLUSTER_GRD_RELEASE_NOT_FOUND)
					n_granted = 0;
			}

			if (cluster_grd_lookup_master_gen(&resid, &generation_after) != cluster_node_id
				|| generation_after != generation_before) {
				ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
									GES_REJECT_REASON_MASTER_DEAD_NATIVE,
									ges_request_shard_master_generation(req));
				cluster_grd_grant_batch_free(&granted);
				break;
			}
			if (!ges_readiness_allows_protocol_request(req->opcode, &resid, (LOCKMODE)req->lockmode,
													   serving)) {
				ges_dispatch_reject((int32)item.source_node_id, &holder, &resid, req->opcode,
									GES_REJECT_REASON_WORK_QUEUE_FULL,
									ges_request_shard_master_generation(req));
				cluster_grd_grant_batch_free(&granted);
				break;
			}

			ges_forget_holder_acquire_receipts((uint32)item.source_node_id, &holder,
											   ges_request_shard_master_generation(req));

			/* Reply GRANT to the original releaser (acks the RELEASE). */
			{
				GesReplyPayload reply;
				ges_send_grant_reply((int32)item.source_node_id, &holder, &resid, req->opcode,
									 &reply);
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reply);
			}

			/* Route each drained grant — local source wakes its reply-wait
			 * entry, remote source gets a wire GES_REPLY GRANT (§3.1a). */
			for (int i = 0; i < n_granted; i++)
				ges_dispatch_grant_identity(&granted.items[i], &resid, serving);
			cluster_grd_grant_batch_free(&granted);
			break;
		}
		case GES_REQ_OPCODE_REDECLARE: {
			/*
				 * spec-4.6 D3 — cooperative holder rebind (insert-or-rebind).
				 *
				 *	The payload carries the NEW current-epoch holder
				 *	(revalidated here after the work-queue delay).
				 *	Match key for an existing holder = (node_id, procno,
				 *	lockmode) + resid;  match → overwrite the holder
				 *	identity in place (unaffected-shard rebind, idempotent
				 *	for retransmits);  no match → insert (remastered-shard
				 *	rebuild:  the new master fills holders[] from these
				 *	re-declarations ONLY).  Allowed in every shard phase —
				 *	this IS the rebuild traffic.
				 */
			ClusterGrdEntryResult rr;

			rr = cluster_grd_entry_rebind_or_insert_holder_group(
				&resid, &holder, (int32)item.source_node_id, (int)req->lockmode,
				req->lock_group_procno_plus_one);
			if (rr == CLUSTER_GRD_ENTRY_OK) {
				GesReplyPayload reply;

				ges_send_grant_reply((int32)item.source_node_id, &holder, &resid, req->opcode,
									 &reply);
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reply);
			} else {
				GesReplyPayload reject;

				memset(&reject, 0, sizeof(reject));
				reject.opcode = GES_REPLY_OPCODE_REJECT;
				reject.reply_for_opcode = req->opcode;
				reject.reject_reason = (rr == CLUSTER_GRD_ENTRY_FULL)
										   ? GES_REJECT_REASON_WORK_QUEUE_FULL
										   : GES_REJECT_REASON_LOCK_CONFLICT;
				reject.holder_node_id = req->holder_node_id;
				reject.holder_procno = req->holder_procno;
				reject.holder_cluster_epoch_lo = req->holder_cluster_epoch_lo;
				reject.holder_cluster_epoch_hi = req->holder_cluster_epoch_hi;
				reject.holder_request_id_lo = req->holder_request_id_lo;
				reject.holder_request_id_hi = req->holder_request_id_hi;
				memcpy(reject.resid, req->resid, sizeof(reject.resid));
				ges_record_dedup_reply_for_request((uint32)item.source_node_id, req, &reject);
				cluster_grd_outbound_enqueue_lmon_reply(item.source_node_id, &reject,
														sizeof(reject));
			}
			break;
		}
		default:
			/*
				 * BAST / BAST_ACK / DEADLOCK_* opcodes are dispatched in
				 * cluster_ges_request_handler; should never reach the
				 * drain path.  Count as inbound validation fail to surface
				 * any future routing regression.
				 */
			cluster_grd_inc_ges_inbound_validation_fail();
			break;
		}
	}

	return drained;
}


/* ============================================================
 * Counter accessors (spec-2.13 D4).
 *
 *	Used by cluster_debug emit_row to surface counters in
 *	pg_cluster_state (category='ges').
 * ============================================================ */

uint64
cluster_ges_request_defer_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->request_defer_count);
}

uint64
cluster_ges_reply_defer_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->reply_defer_count);
}


/* ============================================================
 * S3 forensics step 1 (07-14) — GES timeout-source breakdown.
 *
 *	Backend-local detail of the LAST failure site that will surface as
 *	FAIL_TIMEOUT / "cluster lock acquire timeout" (see cluster_ges.h).
 *	The setter also bumps the matching shmem breakdown counter so the
 *	aggregate split (true wait vs capacity vs send-fail vs retransmit
 *	vs native-probe) is provable from dump_ges after a bench run.
 * ============================================================ */

static ClusterGesTimeoutDetail ges_timeout_detail; /* backend-local */

void
cluster_ges_timeout_detail_set(ClusterGesTimeoutSrc src, int32 master_node, long elapsed_ms,
							   int attempts, int conflict_holders, int timeout_ms)
{
	ges_timeout_detail.source = src;
	ges_timeout_detail.master_node = master_node;
	ges_timeout_detail.elapsed_ms = elapsed_ms;
	ges_timeout_detail.attempts = attempts;
	ges_timeout_detail.conflict_holders = conflict_holders;
	ges_timeout_detail.timeout_ms = timeout_ms;

	if (cluster_ges_state == NULL)
		return;
	switch (src) {
	case CLUSTER_GES_TSRC_CV_WAIT_TIMEOUT:
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_true_wait_count, 1);
		break;
	case CLUSTER_GES_TSRC_REPLY_WAIT_TABLE_FULL:
	case CLUSTER_GES_TSRC_MASTER_WAIT_QUEUE_FULL:
	case CLUSTER_GES_TSRC_MASTER_REJECT_QUEUE_FULL:
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_capacity_count, 1);
		break;
	case CLUSTER_GES_TSRC_OUTBOUND_RING_FULL:
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_send_fail_count, 1);
		break;
	case CLUSTER_GES_TSRC_RETRANSMIT_EXHAUSTED:
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_retransmit_exhausted_count, 1);
		break;
	case CLUSTER_GES_TSRC_NATIVE_PROBE_TIMEOUT:
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_native_probe_count, 1);
		break;
	case CLUSTER_GES_TSRC_MASTER_REJECT_TIMEOUT:
		/* master-reported timeout (possibly a remote native-probe timeout):
		 * neither a local wait nor a local capacity event — own bucket so
		 * the six-way breakdown ledger closes (step 1b). */
		pg_atomic_fetch_add_u64(&cluster_ges_state->timeout_master_reject_count, 1);
		break;
	case CLUSTER_GES_TSRC_NONE:
	case CLUSTER_GES_TSRC_NULL_ARG:
	case CLUSTER_GES_TSRC_BLOCK0_REPLY_MISSING:
	case CLUSTER_GES_TSRC_BLOCK0_REPLY_ABANDONED:
	case CLUSTER_GES_TSRC_BLOCK0_GUARD_INCONSISTENT:
	case CLUSTER_GES_TSRC_BLOCK0_MASTER_REJECT:
		/* Exact protected failure, not a fabricated elapsed/capacity count. */
		break;
	}
}

void
cluster_ges_timeout_detail_reset(void)
{
	memset(&ges_timeout_detail, 0, sizeof(ges_timeout_detail));
	ges_timeout_detail.master_node = -1;
	ges_timeout_detail.conflict_holders = -1;
}

const ClusterGesTimeoutDetail *
cluster_ges_timeout_detail_get(void)
{
	return &ges_timeout_detail;
}

/* True wall-clock spent in the current send-and-wait (NOT the configured
 * timeout): capacity/send failures report the ~0ms they really took, so the
 * "surfaced as timeout but never waited" class is provable per incident. */
static inline long
ges_forens_elapsed_ms(TimestampTz start)
{
	return (long)((GetCurrentTimestamp() - start) / 1000);
}

const char *
cluster_ges_timeout_src_text(ClusterGesTimeoutSrc src)
{
	switch (src) {
	case CLUSTER_GES_TSRC_NONE:
		return "unattributed";
	case CLUSTER_GES_TSRC_NULL_ARG:
		return "null-argument";
	case CLUSTER_GES_TSRC_REPLY_WAIT_TABLE_FULL:
		return "reply-wait-table-full";
	case CLUSTER_GES_TSRC_MASTER_WAIT_QUEUE_FULL:
		return "master-wait-queue-full";
	case CLUSTER_GES_TSRC_OUTBOUND_RING_FULL:
		return "outbound-ring-full";
	case CLUSTER_GES_TSRC_CV_WAIT_TIMEOUT:
		return "cv-wait-timeout";
	case CLUSTER_GES_TSRC_RETRANSMIT_EXHAUSTED:
		return "retransmit-exhausted";
	case CLUSTER_GES_TSRC_NATIVE_PROBE_TIMEOUT:
		return "native-probe-timeout";
	case CLUSTER_GES_TSRC_MASTER_REJECT_QUEUE_FULL:
		return "master-reject-queue-full";
	case CLUSTER_GES_TSRC_MASTER_REJECT_TIMEOUT:
		return "master-reject-timeout";
	case CLUSTER_GES_TSRC_BLOCK0_REPLY_MISSING:
		return "block0-reply-missing";
	case CLUSTER_GES_TSRC_BLOCK0_REPLY_ABANDONED:
		return "block0-reply-abandoned";
	case CLUSTER_GES_TSRC_BLOCK0_GUARD_INCONSISTENT:
		return "block0-guard-inconsistent";
	case CLUSTER_GES_TSRC_BLOCK0_MASTER_REJECT:
		return "block0-master-reject";
	}
	return "unknown";
}

uint64
cluster_ges_timeout_true_wait_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_true_wait_count);
}

uint64
cluster_ges_timeout_capacity_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_capacity_count);
}

uint64
cluster_ges_timeout_send_fail_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_send_fail_count);
}

uint64
cluster_ges_timeout_retransmit_exhausted_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_retransmit_exhausted_count);
}

uint64
cluster_ges_timeout_native_probe_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_native_probe_count);
}

uint64
cluster_ges_timeout_master_reject_count(void)
{
	Assert(cluster_ges_state != NULL);
	return pg_atomic_read_u64(&cluster_ges_state->timeout_master_reject_count);
}


/* ============================================================
 * spec-2.21 D8 — GES request/release send-and-wait stubs.
 *
 *	Minimal real implementation for the ADVISORY MVP single-node case.
 *	Local-master requests may continue through the local S5 promote path.
 *	Remote-master requests fail closed until the real GES_REQUEST wire
 *	send/reply pipeline ships.  When spec-2.23 BAST 配套 ships that
 *	pipeline, these helpers will:
 *	  - cluster_ges_send_request_and_wait:enqueue GesRequestPayload + wait
 *	    on cluster_ges_reply cv;return reject_reason from GesReplyPayload.
 *	  - cluster_ges_send_release_and_wait:enqueue GES_RELEASE + bounded
 *	    ACK wait.
 *
 *	For now both call the local LMS handler stub directly and inc deferred
 *	counters so dump_ges remains observable.
 * ============================================================ */

/*
 * spec-5.16 (orphan-grant, Rule 8.A) — bounded tombstone lifetime for an abandoned
 * reply-wait entry.  Long enough to catch the orphan GRANT (it arrives when the
 * current holder releases the key) without lingering in the table; the master-side
 * P6 sweep is the backstop for a holder that releases later than this.
 */
#define GES_ORPHAN_TOMBSTONE_TTL_MS 30000

/*
 * P0#3 — on a bounded GES timeout, first dequeue a blocking REQUEST from the
 * remote master by its exact holder identity + the wait_seq carried on the
 * original wire request.  Then abandon the reply-wait entry as a tombstone (so
 * a late orphan GRANT is auto-released by the reply handler) instead of deleting
 * it.  If a GRANT raced just ahead of this timeout, release the unwanted grant
 * here (backend context).  `req` carries the holder tuple the master will match.
 */
static void
ges_abandon_wait_or_release(const GesReplyWaitKey *key, const GesRequestPayload *req, int32 master,
							uint32 send_opcode)
{
	TimestampTz tombstone;

	/* RF-ROOT P6 S05-3H -- an opcode-15 conversion mutates an existing
	 * holder; treating its late GRANT as an orphan REQUEST would delete the
	 * retained S holder.  Preserve the conversion request as uncertain for
	 * the caller's cleanup-only guard; it will issue the one exact S6. */
	if (send_opcode == (uint32)GES_REQ_OPCODE_REQUEST_NOWAIT && req->current_mode != NoLock) {
		cluster_ges_reply_wait_delete(key);
		return;
	}

	/*
	 * A lock-acquiring REQUEST *or* REQUEST_NOWAIT creates a master-side holder on
	 * GRANT that can be orphaned by a timeout: NOWAIT is grant-or-reject, but a
	 * granted NOWAIT still records a holder, and if the reply is delayed past the
	 * requester's bounded wire round-trip (master work queue backed up) the late
	 * GRANT lands on a missing waiter -> phantom holder, identical to REQUEST.  So
	 * both opcodes ride the tombstone + auto-release path.  REDECLARE (and any
	 * other opcode on this send-and-wait body) rebinds idempotently and creates no
	 * new holder, so a tombstone + auto-release would be wrong — just delete those.
	 */
	if (send_opcode != (uint32)GES_REQ_OPCODE_REQUEST
		&& send_opcode != (uint32)GES_REQ_OPCODE_REQUEST_NOWAIT) {
		cluster_ges_reply_wait_delete(key);
		return;
	}

	/*
	 * spec-5.16 (orphan-grant, Rule 8.A) — a DEAD master sends no further grants,
	 * and any grant it handed out before dying is reclaimed by the fail-stop
	 * remaster (the dead node's GRD/GES holder state is discarded on the epoch
	 * advance, and survivors rebuild the resource).  So an abandoned REQUEST to a
	 * DEAD master can never leave a lingering orphan holder -> delete the entry
	 * outright rather than keep a tombstone.  This also bounds tombstone growth
	 * during a leave / fail-stop reconfig, where every in-flight request to the
	 * departed master times out at once.  SUSPECTED is NOT treated as DEAD (it may
	 * recover and grant late) — those keep the tombstone, matching the dead-master-
	 * native guard's discipline at the call site.
	 */
	if (cluster_cssd_get_peer_state(master) == CLUSTER_CSSD_PEER_DEAD) {
		cluster_ges_reply_wait_delete(key);
		return;
	}

	/*
	 * A blocking REQUEST installs both a GRD waiter and a WFG edge on the
	 * remote master.  A requester-side timeout used to leave both behind until
	 * an unrelated revalidation/sweep.  Reuse the deadlock-victim authority:
	 * CANCEL_WAIT is wait_seq-exact, reliable-staged, and idempotent.  Use the
	 * sequence sampled into the ORIGINAL request, never a second MyProc read
	 * (the local wait-state may already have advanced while timeout cleanup is
	 * running).  REQUEST_NOWAIT never enqueues and therefore must not cancel.
	 */
	if (send_opcode == (uint32)GES_REQ_OPCODE_REQUEST) {
		ClusterResId resid;
		ClusterGrdHolderId waiter;

		memcpy(&resid, req->resid, sizeof(resid));
		memset(&waiter, 0, sizeof(waiter));
		waiter.node_id = (int32)req->holder_node_id;
		waiter.procno = req->holder_procno;
		waiter.cluster_epoch = ges_request_holder_epoch(req);
		waiter.request_id = ges_request_holder_request_id(req);
		cluster_ges_send_cancel_wait(master, &resid, &waiter, req->wait_seq, 0,
									 GES_CANCEL_WAIT_KIND_REQUEST);
	}

	tombstone = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), GES_ORPHAN_TOMBSTONE_TTL_MS);
	if (cluster_ges_reply_wait_mark_abandoned(key, tombstone)) {
		GesRequestPayload rel = *req;

		rel.opcode = GES_REQ_OPCODE_RELEASE;
		cluster_grd_outbound_enqueue_cleanup_release((uint32)master, &rel, sizeof(rel));
	}
}

/*
 * spec-4.6 D3 — shared body for REQUEST and REDECLARE send-and-wait.
 *	Both opcodes ride the identical GesRequestPayload + retransmit +
 *	5-tuple reply-wait machinery;  only the opcode byte differs (and
 *	REDECLARE is idempotent on the master, so retransmit stays safe).
 */
static bool
ges_request_grant_is_current(const ClusterGesHwGrant *grant, const ClusterResId *resid,
							 const ClusterGrdHolderId *holder, uint64 request_id, LOCKMODE mode,
							 uint32 opcode, bool allow_local, bool serving)
{
	uint64 generation;
	int32 master;
	const GesRequestPayload *request;

	if (grant == NULL || resid == NULL || holder == NULL || !grant->cleanup_pending
		|| !grant->grant_observed || grant->consumed)
		return false;
	request = &grant->request;
	if (request->opcode != opcode || request->lockmode != (uint32)mode
		|| request->current_mode != NoLock || memcmp(request->resid, resid, sizeof(*resid)) != 0
		|| request->holder_node_id != (uint32)holder->node_id
		|| request->holder_procno != holder->procno
		|| ges_request_holder_epoch(request) != holder->cluster_epoch
		|| ges_request_holder_request_id(request) != holder->request_id
		|| holder->request_id != request_id || grant->key.request_id != request_id
		|| grant->key.source_node_id != holder->node_id || holder->node_id != cluster_node_id
		|| grant->key.dest_node_id != grant->master || grant->master < 0
		|| (!allow_local && grant->master == cluster_node_id) || grant->key.request_opcode != opcode
		|| grant->key.cluster_epoch != holder->cluster_epoch
		|| holder->cluster_epoch != cluster_epoch_get_current()
		|| ges_request_shard_master_generation(request) != grant->master_generation)
		return false;
	if (!ges_readiness_allows_local_origin(opcode, resid, mode, NoLock, serving)
		|| (cluster_grd_shard_phase(cluster_grd_shard_for_resource(resid)) != GRD_SHARD_NORMAL
			&& !cluster_grd_control_recovery_ready(resid, mode)))
		return false;
	master = cluster_grd_lookup_master_gen(resid, &generation);
	return master == grant->master && generation == grant->master_generation;
}

bool
cluster_ges_hw_grant_is_current(const ClusterGesHwGrant *grant, const ClusterResId *resid,
								const ClusterGrdHolderId *holder, uint64 request_id)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	return !pending && resid != NULL && resid->type == CLUSTER_HW_RESID_TYPE
		   && ges_request_grant_is_current(grant, resid, holder, request_id, ExclusiveLock,
										   GES_REQ_OPCODE_REQUEST, true, serving);
}

bool
cluster_ges_relation_grant_is_current(const ClusterGesHwGrant *grant, const ClusterResId *resid,
									  const ClusterGrdHolderId *holder, uint64 request_id,
									  uint32 mode, bool dontwait)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	return !pending && resid != NULL && resid->type == LOCKTAG_RELATION && mode >= AccessShareLock
		   && mode <= AccessExclusiveLock
		   && ges_request_grant_is_current(
			   grant, resid, holder, request_id, mode,
			   dontwait ? GES_REQ_OPCODE_REQUEST_NOWAIT : GES_REQ_OPCODE_REQUEST, true, serving);
}

static bool
ges_cf_request_is_canonical(const ClusterResId *resid, uint32 mode)
{
	return resid != NULL && resid->type == CLUSTER_CF_RESID_TYPE && resid->field1 == 0
		   && resid->field2 == 0 && resid->field3 == 0 && resid->field4 == 0
		   && resid->lockmethodid == DEFAULT_LOCKMETHOD
		   && (mode == ShareLock || mode == ExclusiveLock);
}

bool
cluster_ges_cf_grant_is_current(const ClusterGesHwGrant *grant, const ClusterResId *resid,
								const ClusterGrdHolderId *holder, uint64 request_id, uint32 mode)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	return !pending && ges_cf_request_is_canonical(resid, mode)
		   && ges_request_grant_is_current(grant, resid, holder, request_id, mode,
										   GES_REQ_OPCODE_REQUEST, true, serving);
}

/* Read-only S5 observation. A pending proof keeps the exact granted owner;
 * it is neither a stale grant nor permission to publish a local holder. */
bool
cluster_ges_retained_grant_check(const ClusterGesHwGrant *grant, const ClusterResId *resid,
								 const ClusterGrdHolderId *holder, uint64 request_id, uint32 mode,
								 bool dontwait, bool *pending)
{
	bool serving;
	uint32 opcode = GES_REQ_OPCODE_REQUEST;

	if (pending == NULL)
		return false;
	*pending = false;
	if (resid == NULL)
		return false;
	if (cluster_ges_native_lock_type(resid->type)) {
		if (mode < AccessShareLock || mode > AccessExclusiveLock)
			return false;
		opcode = dontwait ? GES_REQ_OPCODE_REQUEST_NOWAIT : GES_REQ_OPCODE_REQUEST;
	} else if (resid->type == CLUSTER_HW_RESID_TYPE) {
		if (mode != ExclusiveLock)
			return false;
	} else if (!ges_cf_request_is_canonical(resid, mode))
		return false;
	serving = ges_serving_observe(pending);
	return !*pending
		   && ges_request_grant_is_current(grant, resid, holder, request_id, mode, opcode, true,
										   serving);
}

void
cluster_ges_hw_grant_abandon(ClusterGesHwGrant *grant)
{
	if (grant == NULL || !grant->cleanup_pending || grant->consumed)
		return;
	/* A retained local grant belongs to the authoritative GRD, not a
	 * requester mirror.  Cancel its queue entry and stage the normal drain;
	 * never raw-remove a holder and strand its successors. */
	if (grant->master == (int32)grant->request.holder_node_id) {
		ClusterResId resid;
		ClusterGrdHolderId holder;
		LOCKMODE mode = NoLock;

		memcpy(&resid, grant->request.resid, sizeof(resid));
		memset(&holder, 0, sizeof(holder));
		holder.node_id = grant->request.holder_node_id;
		holder.procno = grant->request.holder_procno;
		holder.cluster_epoch = ges_request_holder_epoch(&grant->request);
		holder.request_id = ges_request_holder_request_id(&grant->request);
		(void)cluster_grd_cancel_waiter_by_id(&resid, &holder);
		cluster_ges_reply_wait_delete(&grant->key);
		if (grant->grant_observed || cluster_grd_holder_mode_by_id(&resid, &holder, &mode)) {
			GesRequestPayload release = grant->request;

			release.opcode = GES_REQ_OPCODE_RELEASE;
			cluster_grd_outbound_enqueue_cleanup_release((uint32)grant->master, &release,
														 sizeof(release));
		}
		grant->cleanup_pending = false;
		return;
	}
	if (grant->local_promoted) {
		ClusterResId resid;
		ClusterGrdHolderId holder;

		memcpy(&resid, grant->request.resid, sizeof(resid));
		memset(&holder, 0, sizeof(holder));
		holder.node_id = (int32)grant->request.holder_node_id;
		holder.procno = grant->request.holder_procno;
		holder.cluster_epoch = ges_request_holder_epoch(&grant->request);
		holder.request_id = ges_request_holder_request_id(&grant->request);
		(void)cluster_grd_release_holder_by_id(&resid, &holder);
		grant->local_promoted = false;
	}
	if (grant->grant_observed) {
		GesRequestPayload release = grant->request;

		release.opcode = GES_REQ_OPCODE_RELEASE;
		cluster_grd_outbound_enqueue_cleanup_release((uint32)grant->master, &release,
													 sizeof(release));
	} else
		ges_abandon_wait_or_release(&grant->key, &grant->request, grant->master,
									grant->request.opcode);
	/* Only the existing queue/tombstone owner may retire our responsibility. */
	grant->cleanup_pending = false;
}

static void
ges_arm_local_request_grant(ClusterGesHwGrant *grant, const ClusterResId *resid,
							const ClusterGrdHolderId *holder, uint32 mode, uint32 opcode,
							uint64 master_generation)
{
	GesRequestPayload *request = &grant->request;

	memset(grant, 0, sizeof(*grant));
	grant->master = cluster_node_id;
	grant->master_generation = master_generation;
	grant->key.request_id = holder->request_id;
	grant->key.source_node_id = holder->node_id;
	grant->key.dest_node_id = cluster_node_id;
	grant->key.cluster_epoch = holder->cluster_epoch;
	grant->key.request_opcode = opcode;
	request->opcode = opcode;
	request->lockmode = mode;
	request->holder_node_id = holder->node_id;
	request->holder_procno = holder->procno;
	request->lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
	request->holder_cluster_epoch_lo = (uint32)holder->cluster_epoch;
	request->holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	request->holder_request_id_lo = (uint32)holder->request_id;
	request->holder_request_id_hi = (uint32)(holder->request_id >> 32);
	request->shard_master_generation_lo = (uint32)master_generation;
	request->shard_master_generation_hi = (uint32)(master_generation >> 32);
	request->waiter_xid = GetTopTransactionIdIfAny();
	request->wait_seq = ges_local_wait_seq();
	memcpy(request->resid, resid, sizeof(*resid));
	grant->cleanup_pending = true;
}

static void
ges_hw_wait_check_interrupts(const ClusterResId *resid)
{
	/* An index split may hold its original content LWLock while acquiring
	 * HW. Native ProcessInterrupts defers under that lock. At this wait
	 * boundary no extension has been performed: ERROR can use S4's exact
	 * waiter/grant cleanup, followed by native transaction/LWLock cleanup.
	 * Never clear the caller's holdoff counts and resume its protected work.
	 * Keep ProcDiePending set so native shutdown disconnects after unwind. */
	if (resid == NULL || resid->type != CLUSTER_HW_RESID_TYPE
		|| MyBackendType != B_BACKEND || InterruptHoldoffCount == 0
		|| CritSectionCount != 0 || QueryCancelHoldoffCount != 0)
		return;
	if (ProcDiePending)
		ereport(ERROR,
				(errcode(ERRCODE_ADMIN_SHUTDOWN),
				 errmsg("canceling statement during administrator shutdown while waiting for cluster relation extension")));
	if (QueryCancelPending) {
		bool lock_timeout, statement_timeout;

		/* Match native cancellation consumption, including EXCEPTION
		 * handlers that catch this ERROR without reaching PostgresMain. */
		QueryCancelPending = false;
		lock_timeout = get_timeout_indicator(LOCK_TIMEOUT, true);
		statement_timeout = get_timeout_indicator(STATEMENT_TIMEOUT, true);
		if (lock_timeout && statement_timeout
			&& get_timeout_finish_time(STATEMENT_TIMEOUT) < get_timeout_finish_time(LOCK_TIMEOUT))
			lock_timeout = false;
		if (lock_timeout)
			ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
							errmsg("canceling statement due to lock timeout")));
		if (statement_timeout)
			ereport(ERROR, (errcode(ERRCODE_QUERY_CANCELED),
							errmsg("canceling statement due to statement timeout")));
		ereport(ERROR,
				(errcode(ERRCODE_QUERY_CANCELED),
				 errmsg("canceling statement while waiting for cluster relation extension")));
	}
}

/* Startup uses private signal flags. Check both sides of each real sleep so
 * a reply racing SIGTERM cannot turn a cancelled wait into further recovery.
 * Original proc_exit owns CV/native-lock cleanup and shared CONTROL transfer. */
static bool
ges_timed_sleep(ConditionVariable *cv, long timeout_ms, uint32 wait_event,
				const ClusterResId *resid, uint64 request_id)
{
	bool timed_out;

	if (AmStartupProcess() && !proc_exit_inprogress)
		HandleStartupProcInterrupts();
	if (cluster_trace_tx_identity && resid != NULL && resid->type == LOCKTAG_TRANSACTION)
		cluster_buffer_trace_tx_wait(CLWAIT_SITE_GES_TX, ges_local_wait_seq(),
								 resid->field1, request_id);
	timed_out = ConditionVariableTimedSleep(cv, timeout_ms, wait_event);
#ifdef USE_PGRAC_CLUSTER
	cluster_content_trace_wait_clear(CLCONTENT_TX);
#endif
	if (AmStartupProcess() && !proc_exit_inprogress)
		HandleStartupProcInterrupts();
	return timed_out;
}

/* The retained native grant is promotable only on its original formation,
 * master and requester-side routing generation (ges_request_grant_is_current). */
static bool
ges_remote_tx_route_changed(const ClusterGesHwGrant *grant, const ClusterResId *resid)
{
	uint64 generation;

	return cluster_epoch_get_current() != grant->key.cluster_epoch
		   || cluster_grd_lookup_master_gen(resid, &generation) != grant->master
		   || generation != grant->master_generation;
}

static uint32
ges_send_request_opcode_and_wait(const struct ClusterResId *resid, uint32 lockmode,
								 uint32 current_mode, const struct ClusterGrdHolderId *holder,
								 uint64 request_id, uint64 old_request_id, int timeout_ms,
								 uint32 wait_event, uint32 send_opcode, ClusterGesHwGrant *hw_grant)
{
	int32 master;
	GesReplyWaitKey key;
	GesReplyWaitEntry *entry;
	GesRequestPayload req;
	TimestampTz deadline;
	uint64 epoch;
	uint64 master_gen;
	int effective_timeout_ms;
	uint32 reject_reason;
	int attempt;
	int backoff_ms;
	int max_attempts;
	bool perpetual;
	bool retained_tx = hw_grant != NULL && resid != NULL && send_opcode == GES_REQ_OPCODE_REQUEST
					   && resid->type == LOCKTAG_TRANSACTION && current_mode == NoLock
					   && (lockmode == ShareLock || lockmode == ExclusiveLock);
	instr_time tx_start;
	bool tx_retry_refused = false;
	bool warned_starvation;
	bool debug1_starvation_fired;
	bool retained_local_grant
		= hw_grant != NULL && resid != NULL
		  && (cluster_ges_native_lock_type(resid->type)
			  || ges_cf_request_is_canonical(resid, lockmode)
			  || (resid->type == CLUSTER_HW_RESID_TYPE && lockmode == ExclusiveLock
				  && current_mode == NoLock && send_opcode == GES_REQ_OPCODE_REQUEST));
	/* spec-5.6 Dc4b: caller-supplied wait-event label (0 = GES default). */
	uint32 wait_ev = (wait_event != 0) ? wait_event : WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
	ClusterXpScope xp_enqueue; /* PGRAC: spec-5.59 D2 profiling */
	ClusterXpScope xp_wait;	   /* PGRAC: spec-5.59 D2 profiling */
	/* S3 forensics step 1a — wall-clock base for the timeout-source detail. */
	TimestampTz forens_start = GetCurrentTimestamp();

	/* Include admission and the first enqueue in the original TX budget. */
	if (retained_tx)
		INSTR_TIME_SET_CURRENT(tx_start);

	/* PGRAC: spec-5.59 D2 profiling — whole-body REQUEST send -> grant/reject */
	cluster_xp_begin(&xp_enqueue, CLXP_W_GES_ENQUEUE);

	if (resid == NULL || holder == NULL) {
		cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_NULL_ARG, -1,
									   ges_forens_elapsed_ms(forens_start), 0, -1, timeout_ms);
		return GES_REJECT_REASON_TIMEOUT;
	}
	{
		bool pending;
		TimestampTz admission_deadline
			= cluster_ges_request_timeout_ms == -1 && timeout_ms <= 0
				  ? 0
				  : TimestampTzPlusMilliseconds(
						forens_start, timeout_ms > 0 ? timeout_ms : cluster_ges_request_timeout_ms);
		bool serving = ges_serving_wait(admission_deadline, &pending);

		if (pending) {
			cluster_xp_end(&xp_enqueue);
			return GES_REJECT_REASON_TIMEOUT;
		}

		if (!ges_readiness_allows_local_origin(send_opcode, resid, (LOCKMODE)lockmode,
											   (LOCKMODE)current_mode, serving)) {
			cluster_xp_end(&xp_enqueue);
			return GES_REJECT_REASON_SHARD_FROZEN;
		}
	}

	master = cluster_grd_lookup_master(resid);
	if (retained_local_grant && master < 0) {
		cluster_xp_end(&xp_enqueue);
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	}

	/*
	 * spec-5.14 D2 class 1: when a remote node masters this resource, this
	 * request depends on that master's GES coordination — stamp it
	 * (conservative belt, INV-TP1).  "No master yet" (-1) and a local/self
	 * master are not stamped (the stamp self-guards on self; the >= 0 guard
	 * avoids poisoning on the -1 sentinel).
	 */
	if (master >= 0 && master != cluster_node_id)
		cluster_touched_peers_stamp(master, CLUSTER_TOUCH_GES_LOCK);

	/*
	 * spec-5.3 (L11) — local-master REQUEST cluster-holder gate + 完成等待.
	 *
	 *	The spec-2.21 MVP returned an immediate grant when this node masters the
	 *	resource, skipping the GRD conflict decision entirely.  That fail-OPENs
	 *	whenever the master node itself requests a lock that conflicts with a
	 *	remote holder (e.g. node1 masters t and node0 holds SUEX while node1 asks
	 *	for AccessExclusive):  the request "granted" with no GRD check, then S5
	 *	revalidate saw the remote holder and errored (FAIL_INTERNAL) instead of
	 *	blocking.  Mirror the remote-master drain:  run the authoritative
	 *	enqueue_or_grant under the entry lock, and on conflict ENQUEUE a waiter
	 *	and block until the release drain grants it (the same waiter -> holder +
	 *	local-wake path the remote master already uses).  The holder is
	 *	registered here (enqueue_or_grant / drain), so S5 promote auto-detects the
	 *	already-registered holder and 8.A-verifies it instead of double-
	 *	registering via reservation_promote.
	 */
	if (master < 0 || master == cluster_node_id) {
		ClusterGrdConflictHolder *conflict_holders = NULL;
		int n_conflict = 0;
		ClusterGrdGrantAction action;
		bool conditional = (send_opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && current_mode == NoLock);
		bool conditional_convert
			= (send_opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && current_mode != NoLock);
		volatile bool timed_out = false; /* set in PG_TRY, read after — must be volatile */
		/* spec-5.9 D3 — set in PG_TRY when a matching cancel token is consumed;
		 * read after PG_END_TRY (returning from inside PG_TRY corrupts the
		 * exception stack).  Volatile for the same reason as timed_out. */
		volatile bool is_victim = false;

		master_gen = cluster_lms_get_shard_master_generation();
		if (conditional_convert) {
			ClusterGrdConvertResult convert_result;

			if (resid->type != CLUSTER_WAL_RETENTION_RESID_TYPE || current_mode != ShareLock
				|| lockmode != ExclusiveLock) {
				cluster_xp_end(&xp_enqueue);
				return GES_REJECT_REASON_ILLEGAL_CONVERT;
			}
			if (cluster_grd_shard_phase(cluster_grd_shard_for_resource(resid))
				!= GRD_SHARD_NORMAL) {
				cluster_xp_end(&xp_enqueue);
				return GES_REJECT_REASON_SHARD_FROZEN;
			}
			convert_result = cluster_grd_convert_nowait(
				resid, holder->node_id, holder->procno, holder->cluster_epoch,
				(LOCKMODE)current_mode, (LOCKMODE)lockmode, request_id, old_request_id,
				cluster_node_id, master_gen);
			cluster_xp_end(&xp_enqueue);
			switch (convert_result) {
			case CLUSTER_GRD_CONVERT_GRANTED_INPLACE:
				return GES_REJECT_REASON_NONE;
			case CLUSTER_GRD_CONVERT_CONFLICT_NOWAIT:
				return GES_REJECT_REASON_LOCK_CONFLICT;
			case CLUSTER_GRD_CONVERT_ILLEGAL:
				return GES_REJECT_REASON_ILLEGAL_CONVERT;
			case CLUSTER_GRD_CONVERT_QUEUE_FULL:
			case CLUSTER_GRD_CONVERT_NOT_READY:
			case CLUSTER_GRD_CONVERT_ENQUEUED:
			default:
				return GES_REJECT_REASON_WORK_QUEUE_FULL;
			}
		}
		if (retained_local_grant) {
			/* Same pre-existing PG-native barrier, now shared by every local
			 * native request; CF has no PG-native lock and needs no probe. */
			if (cluster_lms_native_probe_required(resid, (LOCKMODE)lockmode)
				&& !cluster_lms_native_probe_wait_clear(resid, (LOCKMODE)lockmode, holder, 0)) {
				cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_NATIVE_PROBE_TIMEOUT,
											   cluster_node_id, ges_forens_elapsed_ms(forens_start),
											   0, -1, 0);
				cluster_xp_end(&xp_enqueue);
				return GES_REJECT_REASON_TIMEOUT;
			}
			ges_arm_local_request_grant(hw_grant, resid, holder, lockmode, send_opcode, master_gen);
		}
		/* spec-5.5 D5 — local-master try-lock: conditional grant, never enqueue. */
		action = conditional
					 ? cluster_grd_entry_grant_conditional_meta(
						   resid, holder, cluster_node_id, request_id,
						   (ClusterGrdWaiterMeta){ GetTopTransactionIdIfAny(), ges_local_wait_seq(),
												   cluster_ges_current_lock_group(holder) },
						   master_gen, send_opcode, (int)lockmode, &conflict_holders, &n_conflict)
					 : cluster_grd_entry_enqueue_or_grant_meta(
						   resid, holder, cluster_node_id, request_id,
						   (ClusterGrdWaiterMeta){ GetTopTransactionIdIfAny(), ges_local_wait_seq(),
												   cluster_ges_current_lock_group(holder) },
						   master_gen, send_opcode, (int)lockmode, &conflict_holders, &n_conflict);

		if (action != CLUSTER_GRD_ENQUEUED_WAITER && conflict_holders != NULL) {
			pfree(conflict_holders);
			conflict_holders = NULL;
		}
		if (action == CLUSTER_GRD_GRANT_NOW) {
			if (retained_local_grant)
				hw_grant->grant_observed = true;
			if (cluster_ges_state != NULL)
				pg_atomic_fetch_add_u64(&cluster_ges_state->request_defer_count, 1);
			cluster_xp_end(&xp_enqueue);   /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_NONE; /* holder registered; S5 verify-only */
		}
		/*
		 * spec-5.5 D5 — local-master try-lock conflict:  return LOCK_CONFLICT
		 * immediately (no waiter was queued, no BAST), the requester maps it to
		 * NOT_AVAIL (false).  Reached only when conditional == true.
		 */
		if (action == CLUSTER_GRD_CONFLICT_NOWAIT) {
			if (retained_local_grant)
				hw_grant->cleanup_pending = false;
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_LOCK_CONFLICT;
		}
		if (action != CLUSTER_GRD_ENQUEUED_WAITER) {
			if (retained_local_grant)
				hw_grant->cleanup_pending = false;
			/* WAIT_QUEUE_FULL / NOT_READY / ILLEGAL — fail closed, never grant. */
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_WAIT_QUEUE_FULL, cluster_node_id,
										   ges_forens_elapsed_ms(forens_start), 0, n_conflict,
										   timeout_ms);
			return GES_REJECT_REASON_WORK_QUEUE_FULL;
		}

		ges_trace_cf_blockers(resid, (int)lockmode, holder, cluster_node_id, conflict_holders, n_conflict);
		/*
		 * Conflict — a local waiter is queued.  Register a local reply-wait
		 * entry (keyed so the release drain's local-wake finds it), advisory-
		 * BAST the conflicting holders, then block until node0's release drain
		 * grants this waiter and wakes us.  On timeout: fail closed, but cancel
		 * the still-queued waiter first so a later drain cannot grant it to a
		 * vanished requester (and accept a grant that raced the timeout).
		 */
		perpetual = (timeout_ms == -1) || (timeout_ms == 0 && cluster_ges_request_timeout_ms == -1);
		if (perpetual)
			deadline = 0;
		else {
			effective_timeout_ms = timeout_ms > 0 ? timeout_ms : cluster_ges_request_timeout_ms;
			deadline = TimestampTzPlusMilliseconds(forens_start, effective_timeout_ms);
		}

		memset(&key, 0, sizeof(key));
		key.request_id = request_id;
		key.source_node_id = (uint32)cluster_node_id;
		key.dest_node_id = (uint32)cluster_node_id; /* local master */
		key.request_opcode = send_opcode;
		key.cluster_epoch = holder->cluster_epoch;

		entry = cluster_ges_reply_wait_insert(&key, deadline);
		if (entry == NULL) {
			if (conflict_holders != NULL)
				pfree(conflict_holders);
			(void)cluster_grd_cancel_waiter_by_id(resid, holder);
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_REPLY_WAIT_TABLE_FULL, cluster_node_id,
										   ges_forens_elapsed_ms(forens_start), 0, n_conflict,
										   perpetual ? -1 : effective_timeout_ms);
			return GES_REJECT_REASON_TIMEOUT; /* fail closed */
		}

		if (n_conflict > 0)
			cluster_ges_send_bast_targeted(resid, (int)lockmode, conflict_holders, n_conflict);
		if (conflict_holders != NULL)
			pfree(conflict_holders);

		/* PGRAC: spec-5.59 D2 profiling — nested CV wait breakdown (not additive) */
		cluster_xp_begin(&xp_wait, CLXP_W_GES_WAIT);
		ConditionVariablePrepareToSleep(&entry->cv);
		PG_TRY();
		{
			while (!entry->ready) {
				int sleep_ms = 1000;

				/* spec-5.9 D3 — the LMD coordinator chose this backend as a
				 * cross-node deadlock victim.  Honor the cancel ONLY when the
				 * installed token matches this backend's live wait-state; a
				 * stale/late signal is cleared by consume() and we keep waiting
				 * (Rule 8.A P0#1 — never break the wait for a cancel we are not
				 * the subject of, which would mis-treat a non-grant as granted).
				 * On a match, remember it and break; the honor (return) happens
				 * after PG_END_TRY (returning from inside PG_TRY would corrupt the
				 * exception stack). */
				if (cluster_cancel_token_consume()) {
					is_victim = true;
					break;
				}

				if (!perpetual) {
					TimestampTz now = GetCurrentTimestamp();
					long remaining_ms;

					if (now >= deadline) {
						timed_out = true;
						break;
					}
					remaining_ms = (long)((deadline - now) / 1000);
					if (remaining_ms <= 0)
						remaining_ms = 1;
					if (remaining_ms < sleep_ms)
						sleep_ms = (int)remaining_ms;
				}

				ges_hw_wait_check_interrupts(resid);
				(void)ges_timed_sleep(&entry->cv, sleep_ms, wait_ev, resid, request_id);
				ges_hw_wait_check_interrupts(resid);
				CHECK_FOR_INTERRUPTS();
			}
		}
		PG_CATCH();
		{
			/* Query cancel / SIGTERM longjmp'd out of the sleep:  drop the
			 * still-queued waiter + reply-wait entry so a later release drain
			 * cannot grant the lock to this now-departing requester (phantom
			 * strong-mode holder). */
			ConditionVariableCancelSleep();
			/* PGRAC: spec-5.59 D2 profiling — discard scopes on error exit */
			cluster_xp_abort(&xp_wait);
			cluster_xp_abort(&xp_enqueue);
			cluster_ges_reply_wait_delete(&key);
			(void)cluster_grd_cancel_waiter_by_id(resid, holder);
			PG_RE_THROW();
		}
		PG_END_TRY();
		ConditionVariableCancelSleep();
		cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */

		/* spec-5.9 D3 — deadlock victim (matching token consumed mid-wait): drop
		 * the queued waiter + reply-wait entry and fail closed as a deadlock so
		 * lock.c ereports 40P01. */
		if (is_victim) {
			cluster_ges_reply_wait_delete(&key);
			(void)cluster_grd_cancel_waiter_by_id(resid, holder);
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_DEADLOCK_VICTIM;
		}

		if (timed_out) {
			cluster_ges_reply_wait_delete(&key);
			/* Race: the drain may have granted between the deadline check and
			 * here.  cancel_waiter removes a still-queued waiter (OK -> timeout)
			 * or reports NOT_FOUND (already granted -> accept the grant). */
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			if (cluster_grd_cancel_waiter_by_id(resid, holder) == CLUSTER_GRD_ENTRY_OK) {
				/* timed_out only sets in finite mode: effective_timeout_ms valid. */
				cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_CV_WAIT_TIMEOUT, cluster_node_id,
											   ges_forens_elapsed_ms(forens_start), 0, n_conflict,
											   effective_timeout_ms);
				return GES_REJECT_REASON_TIMEOUT; /* fail closed */
			}
			if (retained_local_grant) {
				LOCKMODE granted_mode = NoLock;

				if (!cluster_grd_holder_mode_by_id(resid, holder, &granted_mode)
					|| granted_mode != (LOCKMODE)lockmode)
					return GES_REJECT_REASON_TIMEOUT;
				hw_grant->grant_observed = true;
			}
			return GES_REJECT_REASON_NONE; /* exact grant won the race */
		}

		if (retained_local_grant) {
			GesReplyWaitVerdict verdict;
			GesReplyWaitPollResult result = cluster_ges_reply_wait_poll_consume(&key, &verdict);

			hw_grant->grant_observed = result == GES_REPLY_WAIT_POLL_DELIVERED
									   && verdict.reply_opcode == GES_REPLY_OPCODE_GRANT
									   && verdict.reject_reason == GES_REJECT_REASON_NONE;
			if (hw_grant->grant_observed)
				reject_reason = GES_REJECT_REASON_NONE;
			else if (result == GES_REPLY_WAIT_POLL_DELIVERED
					 && verdict.reply_opcode == GES_REPLY_OPCODE_REJECT
					 && verdict.reject_reason != GES_REJECT_REASON_NONE) {
				hw_grant->cleanup_pending = false;
				reject_reason = verdict.reject_reason;
			} else {
				cluster_ges_hw_grant_abandon(hw_grant);
				reject_reason = GES_REJECT_REASON_TIMEOUT;
			}
		} else {
			reject_reason = entry->reject_reason;
			cluster_ges_reply_wait_delete(&key);
		}
		/* GRANT (reject_reason == NONE) -> holder registered by the drain; S5
		 * verify-only.  A non-NONE reject means the drain consumed the waiter
		 * with a rejection — fail closed with that reason.
		 * S3 forensics step 1a — a drain-REPLIED rejection that lock.c folds
		 * into "cluster lock acquire timeout" must not surface unattributed. */
		if (reject_reason == GES_REJECT_REASON_WORK_QUEUE_FULL)
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_REJECT_QUEUE_FULL,
										   cluster_node_id, ges_forens_elapsed_ms(forens_start), 0,
										   n_conflict, perpetual ? -1 : effective_timeout_ms);
		else if (reject_reason == GES_REJECT_REASON_TIMEOUT)
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_REJECT_TIMEOUT, cluster_node_id,
										   ges_forens_elapsed_ms(forens_start), 0, n_conflict,
										   perpetual ? -1 : effective_timeout_ms);
		cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
		return reject_reason;
	}

	/*
	 * spec-2.27 D3 — Remote-master path with retransmit + dedup.
	 *
	 *	Sample shard_master_generation ONCE up front so all retransmits in
	 *	this acquire cycle carry the same value (the LMS receiver dedup
	 *	HTAB keys are stable across the retransmit loop).
	 *
	 *	timeout_ms semantics (HC53):
	 *	  -1  → perpetual wait;  no absolute deadline;  retransmit forever.
	 *	   0  → use cluster.ges_request_timeout_ms.
	 *	  >0  → caller-supplied finite timeout.
	 *
	 *	cluster.ges_retransmit_max_attempts (HC52):
	 *	  finite mode: stop retransmitting after attempts exhausted; keep
	 *	               waiting within the original caller deadline.
	 *	  perpetual:    warning threshold only (priority starvation observability).
	 */
	epoch = cluster_epoch_get_current();
	master_gen = cluster_lms_get_shard_master_generation();
	max_attempts = cluster_ges_retransmit_max_attempts;
	perpetual = (timeout_ms == -1) || (timeout_ms == 0 && cluster_ges_request_timeout_ms == -1);
	if (perpetual) {
		effective_timeout_ms = -1;
		deadline = 0;
	} else {
		effective_timeout_ms = timeout_ms > 0 ? timeout_ms : cluster_ges_request_timeout_ms;
		/* The shared reply entry records a wall-clock timestamp. */
		deadline = TimestampTzPlusMilliseconds(forens_start, effective_timeout_ms);
	}

	memset(&key, 0, sizeof(key));
	key.request_id = request_id;
	key.source_node_id = cluster_node_id;
	key.dest_node_id = master;
	key.request_opcode = send_opcode;
	key.cluster_epoch = epoch;

	entry = cluster_ges_reply_wait_insert(&key, deadline);
	if (entry == NULL) {
		/* 53R71 fail-closed at caller (spec-2.16 errcode ship). */
		ereport(WARNING,
				(errmsg_internal("cluster_ges_send_request_and_wait: reply wait table full "
								 "(request_id=" UINT64_FORMAT " dest=%d) — fail closed",
								 request_id, master)));
		cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_REPLY_WAIT_TABLE_FULL, master,
									   ges_forens_elapsed_ms(forens_start), 0, -1,
									   effective_timeout_ms);
		return GES_REJECT_REASON_TIMEOUT;
	}

	/* Build wire payload (constant across retransmits). */
	memset(&req, 0, sizeof(req));
	req.opcode = send_opcode;
	req.lockmode = lockmode;
	req.current_mode = (uint8)current_mode;
	req.holder_node_id = (uint32)holder->node_id;
	req.holder_procno = (uint32)holder->procno;
	req.lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
	req.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
	req.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	req.holder_request_id_lo = (uint32)(request_id & 0xffffffffu);
	req.holder_request_id_hi = (uint32)(request_id >> 32);
	memcpy(req.resid, resid, sizeof(req.resid));
	/* spec-2.27 D2 — composite shard_master_generation in wire (5-tuple
	 * dedup key at receiver). */
	req.shard_master_generation_lo = (uint32)(master_gen & 0xffffffffu);
	req.shard_master_generation_hi = (uint32)(master_gen >> 32);
	/* spec-5.8 D1c/D1e — carry this backend's xid + D1d wait_seq so the master
	 * can stamp the WFG waiter vertex (0 / Invalid for read-only / pre-write). */
	req.waiter_xid = (uint32)GetTopTransactionIdIfAny();
	req.wait_seq = (send_opcode == GES_REQ_OPCODE_REQUEST_NOWAIT && current_mode != NoLock)
					   ? old_request_id
					   : ges_local_wait_seq();
	if (hw_grant != NULL) {
		hw_grant->key = key;
		hw_grant->request = req;
		hw_grant->master = master;
		hw_grant->master_generation = master_gen;
		/* Arm before enqueue: an ERROR may follow acceptance by transport. */
		hw_grant->cleanup_pending = true;
	}

	if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
		/* Outbound ring full — fail closed.  Caller may retry. */
		cluster_ges_reply_wait_delete(&key);
		if (hw_grant != NULL)
			hw_grant->cleanup_pending = false;
		cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_OUTBOUND_RING_FULL, master,
									   ges_forens_elapsed_ms(forens_start), 0, -1,
									   effective_timeout_ms);
		return GES_REJECT_REASON_WORK_QUEUE_FULL;
	}

	if (cluster_ges_state != NULL)
		pg_atomic_fetch_add_u64(&cluster_ges_state->request_defer_count, 1);

	attempt = 0;
	backoff_ms = 100;
	warned_starvation = false;
	debug1_starvation_fired = false;

	/* PGRAC: spec-5.59 D2 profiling — nested CV wait breakdown (not additive) */
	cluster_xp_begin(&xp_wait, CLXP_W_GES_WAIT);
	ConditionVariablePrepareToSleep(&entry->cv);
	while (!entry->ready) {
		int sleep_ms;
		bool sleep_timed_out;

		/*
		 * spec-5.7 Direction B — dead-master native-safe abort.
		 *
		 *	If the target master has been declared CLUSTER_CSSD_PEER_DEAD by
		 *	CSSD while we wait, the in-flight remote REQUEST can never be
		 *	answered.  Re-classify liveness: only when no alive peer remains
		 *	(cluster_extend_liveness_is_sole_native() — the same SOLE->native
		 *	boundary the lock.c gate uses) is it safe to abandon the wait and
		 *	take the PG-native lock, because with zero alive peers no node can
		 *	hold or have been granted a conflicting lock.  The reclassify guard
		 *	is self-protecting: if any peer is still alive (it might hold a grant
		 *	the dead master handed out), is_sole_native() is false and we keep
		 *	the existing timeout path.  SUSPECTED is NOT treated as DEAD, and a
		 *	non-NATIVE reclassify never relaxes the timeout.
		 *
		 *	We delete the reply-wait entry and return a LOCAL-ONLY sentinel; S4
		 *	maps it to OK_NATIVE so the dispatcher cancels the S3 reservation and
		 *	the lock is taken natively with no cluster holder (the later release
		 *	is native too — it never re-contacts the dead master).
		 */
		if (cluster_cssd_get_peer_state(master) == CLUSTER_CSSD_PEER_DEAD
			&& cluster_extend_liveness_is_sole_native()) {
			cluster_ges_reply_wait_delete(&key);
			if (hw_grant != NULL)
				hw_grant->cleanup_pending = false;
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */
			ereport(LOG,
					(errmsg_internal("cluster GES: master node %d declared DEAD during lock wait"
									 " and no alive peer remains; taking PG-native lock"
									 " (request_id=" UINT64_FORMAT ")",
									 master, request_id)));
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_MASTER_DEAD_NATIVE;
		}
		/* spec-5.9 D3 — cross-node deadlock victim: honor the cancel ONLY when the
		 * installed token matches this backend's live wait-state (a stale/late
		 * signal is cleared and we keep waiting, Rule 8.A P0#1).  Match -> drop
		 * the reply-wait entry + fail closed as a deadlock so lock.c ereports
		 * 40P01 instead of waiting out the finite timeout.  (rebase: coexists
		 * with spec-5.7's dead-master-native abort above; independent guards.) */
		if (cluster_cancel_token_consume()) {
			if (hw_grant != NULL)
				cluster_ges_hw_grant_abandon(hw_grant);
			else
				cluster_ges_reply_wait_delete(&key);
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */
			/* spec-5.9 D8 — drop our queued waiter on the REMOTE master (this is
			 * the remote-master wait loop; the victim's abort LockReleaseAll
			 * releases held locks, not a queued GES waiter — without this the
			 * master-side waiter + WFG edge leak until the master's revalidate
			 * filters them).  wait_seq-exact, so a stale frame is rejected. */
			if (hw_grant == NULL)
				cluster_ges_send_cancel_wait(master, resid, holder, ges_local_wait_seq(), 0,
											 GES_CANCEL_WAIT_KIND_REQUEST);
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_DEADLOCK_VICTIM;
		}

		if (tx_retry_refused && ges_remote_tx_route_changed(hw_grant, resid)) {
			cluster_ges_hw_grant_abandon(hw_grant);
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait);
			cluster_xp_end(&xp_enqueue);
			return GES_REJECT_REASON_EPOCH_MISMATCH;
		}

		if (perpetual) {
			sleep_ms = backoff_ms;
		} else {
			int64 budget_us = (int64)effective_timeout_ms * 1000;
			int64 elapsed_us;

			if (retained_tx) {
				instr_time elapsed;

				INSTR_TIME_SET_CURRENT(elapsed);
				INSTR_TIME_SUBTRACT(elapsed, tx_start);
				elapsed_us = INSTR_TIME_GET_MICROSEC(elapsed);
			} else
				elapsed_us = GetCurrentTimestamp() - forens_start;

			if (elapsed_us >= budget_us) {
				long elapsed_ms;

				if (hw_grant != NULL)
					cluster_ges_hw_grant_abandon(hw_grant);
				else
					ges_abandon_wait_or_release(&key, &req, master, send_opcode);
				ConditionVariableCancelSleep();
				cluster_xp_end(&xp_wait);	 /* PGRAC: spec-5.59 D2 profiling */
				cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
				elapsed_ms = retained_tx ? (long)Min(elapsed_us / 1000, (int64)LONG_MAX)
										 : ges_forens_elapsed_ms(forens_start);
				cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_CV_WAIT_TIMEOUT, master, elapsed_ms,
											   attempt, -1, effective_timeout_ms);
				return GES_REJECT_REASON_TIMEOUT;
			}
			sleep_ms = (int)Min((int64)backoff_ms, Max((budget_us - elapsed_us) / 1000, 1));
		}

		ges_hw_wait_check_interrupts(resid);
		sleep_timed_out = ges_timed_sleep(&entry->cv, sleep_ms, wait_ev, resid, request_id);
		ges_hw_wait_check_interrupts(resid);
		if (!sleep_timed_out || (tx_retry_refused && ges_remote_tx_route_changed(hw_grant, resid))) {
			/* Recheck a signaled waiter or a route changed during sleep before
			 * resending, retaining the dead-master native exit's precedence. */
			continue;
		}

		/* Sleep timed out without wake — check budget then retransmit. */
		if (!retained_tx)
			attempt++;

		if (max_attempts <= 0) {
			/* Retransmit disabled: keep waiting until the normal deadline. */
			backoff_ms = backoff_ms < 1600 ? backoff_ms * 2 : 1600;
			continue;
		}

		if (!perpetual && (retained_tx ? attempt >= max_attempts : attempt > max_attempts)) {
			/* Retransmission exhaustion is not a terminal lock verdict. The
			 * original waiter still owns this request; only its existing deadline
			 * or another explicit terminal condition can abandon it. */
			backoff_ms = 1600;
			continue;
		}

		/* Back off even when the local outbound queue refuses a copy. The
		 * receiver deduplicates accepted retransmits of this exact request. */
		backoff_ms = backoff_ms < 1600 ? backoff_ms * 2 : 1600;
		if (retained_tx) {
			if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
				/* The original transaction request still owns its waiter and
				 * deadline. No wire retry or starvation budget was consumed. */
				tx_retry_refused = true;
				continue;
			}
			attempt++;
		}

		/* HC54 priority starvation observability — two one-shot events per
		 * acquire cycle (spec-2.27 §1 line 222):
		 *   1/2 threshold:  bump LMS counter + emit DEBUG1 (once).
		 *   3/4 threshold:  emit WARNING (once;  no counter inc here).
		 *
		 *	Independent flags `debug1_starvation_fired` and `warned_starvation`
		 *	enforce one-shot semantics so a slow-grant cycle bumps the counter
		 *	exactly once regardless of how many retransmit iterations land in
		 *	the [1/2, 3/4] window.  No wire message — reserved opcode 11
		 *	(GES_REQ_OPCODE_PRIORITY_BOOST) stays unused until spec-2.28+ wires
		 *	the integrated PG-core LockWaitQueueInsertAtHead receiver. */
		if (!debug1_starvation_fired && max_attempts > 0 && attempt >= ((max_attempts + 1) / 2)) {
			cluster_lms_inc_priority_starvation_observed();
			ereport(DEBUG1,
					(errmsg_internal("cluster_ges_send_request_and_wait priority starvation "
									 "observed (request_id=" UINT64_FORMAT " dest=%d attempt=%d)",
									 request_id, master, attempt)));
			debug1_starvation_fired = true;
		}
		if (!warned_starvation && max_attempts > 0 && attempt >= ((max_attempts * 3) / 4)) {
			ereport(WARNING,
					(errmsg("cluster GES retransmit budget 3/4 consumed; possible starvation"),
					 errhint("Consider raising cluster.ges_request_timeout_ms or "
							 "cluster.ges_retransmit_max_attempts, or scaling LMS.")));
			warned_starvation = true;
		}

		if (!retained_tx
			&& !cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
			if (hw_grant != NULL)
				cluster_ges_hw_grant_abandon(hw_grant);
			else
				cluster_ges_reply_wait_delete(&key);
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait);	 /* PGRAC: spec-5.59 D2 profiling */
			cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_OUTBOUND_RING_FULL, master,
										   ges_forens_elapsed_ms(forens_start), attempt, -1,
										   effective_timeout_ms);
			return GES_REJECT_REASON_WORK_QUEUE_FULL;
		}
		if (cluster_ges_state != NULL)
			pg_atomic_fetch_add_u64(&cluster_ges_state->request_defer_count, 1);
	}
	ConditionVariableCancelSleep();
	cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */

	/* Capture verdict, then delete entry (HC17 pairing invariant). */
	if (hw_grant != NULL) {
		GesReplyWaitVerdict verdict;
		GesReplyWaitPollResult result;

		result = cluster_ges_reply_wait_poll_consume(&key, &verdict);
		hw_grant->grant_observed = result == GES_REPLY_WAIT_POLL_DELIVERED
								   && verdict.reply_opcode == GES_REPLY_OPCODE_GRANT
								   && verdict.reject_reason == GES_REJECT_REASON_NONE;
		if (hw_grant->grant_observed)
			reject_reason = GES_REJECT_REASON_NONE;
		else if (result == GES_REPLY_WAIT_POLL_DELIVERED
				 && verdict.reply_opcode == GES_REPLY_OPCODE_REJECT
				 && verdict.reject_reason != GES_REJECT_REASON_NONE) {
			hw_grant->cleanup_pending = false;
			reject_reason = verdict.reject_reason;
		} else {
			cluster_ges_hw_grant_abandon(hw_grant);
			reject_reason = GES_REJECT_REASON_TIMEOUT;
		}
	} else {
		reject_reason = entry->reject_reason;
		cluster_ges_reply_wait_delete(&key);
	}

	/* S3 forensics step 1a — the REMOTE master's replied rejection (dedup
	 * table / work queue / wait queue full) folds into lock.c's "cluster
	 * lock acquire timeout"; attribute it here so the dominant S3 error is
	 * never counted as an unattributed local wait. */
	if (reject_reason == GES_REJECT_REASON_WORK_QUEUE_FULL)
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_REJECT_QUEUE_FULL, master,
									   ges_forens_elapsed_ms(forens_start), attempt, -1,
									   effective_timeout_ms);
	else if (reject_reason == GES_REJECT_REASON_TIMEOUT)
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_REJECT_TIMEOUT, master,
									   ges_forens_elapsed_ms(forens_start), attempt, -1,
									   effective_timeout_ms);

	cluster_xp_end(&xp_enqueue); /* PGRAC: spec-5.59 D2 profiling */
	return reject_reason;
}

uint32
cluster_ges_send_request_and_wait(const struct ClusterResId *resid, uint32 lockmode,
								  const struct ClusterGrdHolderId *holder, uint64 request_id,
								  int timeout_ms, uint32 wait_event)
{
	return ges_send_request_opcode_and_wait(resid, lockmode, NoLock, holder, request_id, 0,
											timeout_ms, wait_event, GES_REQ_OPCODE_REQUEST, NULL);
}

uint32
cluster_ges_send_hw_request_and_wait(const ClusterResId *resid, const ClusterGrdHolderId *holder,
									 uint64 request_id, int timeout_ms, uint32 wait_event,
									 ClusterGesHwGrant *grant)
{
	if (resid == NULL || resid->type != CLUSTER_HW_RESID_TYPE || holder == NULL || grant == NULL
		|| grant->cleanup_pending || grant->grant_observed || grant->local_promoted
		|| grant->consumed || holder->node_id != cluster_node_id || holder->request_id != request_id
		|| holder->cluster_epoch != cluster_epoch_get_current())
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	return ges_send_request_opcode_and_wait(resid, ExclusiveLock, NoLock, holder, request_id, 0,
											timeout_ms, wait_event, GES_REQ_OPCODE_REQUEST, grant);
}

uint32
cluster_ges_send_native_request_and_wait(const ClusterResId *resid, uint32 mode,
										 const ClusterGrdHolderId *holder, uint64 request_id,
										 int timeout_ms, uint32 wait_event, bool dontwait,
										 ClusterGesHwGrant *grant)
{
	if (resid == NULL || !cluster_ges_native_lock_type(resid->type) || holder == NULL
		|| grant == NULL || mode < AccessShareLock || mode > AccessExclusiveLock
		|| grant->cleanup_pending || grant->grant_observed || grant->local_promoted
		|| grant->consumed || holder->node_id != cluster_node_id || holder->request_id != request_id
		|| holder->cluster_epoch != cluster_epoch_get_current())
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	return ges_send_request_opcode_and_wait(
		resid, mode, NoLock, holder, request_id, 0, timeout_ms, wait_event,
		dontwait ? GES_REQ_OPCODE_REQUEST_NOWAIT : GES_REQ_OPCODE_REQUEST, grant);
}

uint32
cluster_ges_send_cf_request_and_wait(const ClusterResId *resid, uint32 mode,
									 const ClusterGrdHolderId *holder, uint64 request_id,
									 int timeout_ms, uint32 wait_event, ClusterGesHwGrant *grant)
{
	if (!ges_cf_request_is_canonical(resid, mode) || holder == NULL || grant == NULL
		|| request_id == 0 || grant->cleanup_pending || grant->grant_observed
		|| grant->local_promoted || grant->consumed || grant->key.request_id != 0
		|| holder->node_id != cluster_node_id || holder->request_id != request_id
		|| holder->cluster_epoch != cluster_epoch_get_current())
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	return ges_send_request_opcode_and_wait(resid, mode, NoLock, holder, request_id, 0, timeout_ms,
											wait_event, GES_REQ_OPCODE_REQUEST, grant);
}

/*
 * spec-5.5 D5 — conditional (NOWAIT) request for try-locks (pg_try_advisory_lock).
 *
 *	The master runs a non-enqueuing conditional grant:  GES_REJECT_REASON_NONE
 *	on grant, GES_REJECT_REASON_LOCK_CONFLICT on conflict (no waiter enqueued,
 *	no BAST).  timeout_ms bounds the wire round-trip (retransmit on a lost reply,
 *	dedup-idempotent per §3.5 T6) — it is NOT a lock wait, since the master
 *	replies immediately whether the lock is free or held.
 */
uint32
cluster_ges_send_request_nowait_and_wait(const struct ClusterResId *resid, uint32 lockmode,
										 const struct ClusterGrdHolderId *holder, uint64 request_id,
										 int timeout_ms, uint32 wait_event)
{
	return ges_send_request_opcode_and_wait(resid, lockmode, NoLock, holder, request_id, 0,
											timeout_ms, wait_event, GES_REQ_OPCODE_REQUEST_NOWAIT,
											NULL);
}

uint32
cluster_ges_send_convert_nowait_and_wait(const struct ClusterResId *resid, uint32 requested_mode,
										 uint32 current_mode,
										 const struct ClusterGrdHolderId *holder,
										 uint64 convert_request_id, uint64 old_request_id,
										 int timeout_ms, uint32 wait_event)
{
	return ges_send_request_opcode_and_wait(resid, requested_mode, current_mode, holder,
											convert_request_id, old_request_id, timeout_ms,
											wait_event, GES_REQ_OPCODE_REQUEST_NOWAIT, NULL);
}

/*
 * spec-4.6 D3 — send the NEW current-epoch holder to the resource's
 * current master and wait for the insert-or-rebind ack.  Caller (the
 * cooperative redeclare walker) only overwrites LOCALLOCK.cluster_holder_
 * raw AFTER this returns 0 (§2.3 step 4);  any reject/timeout leaves the
 * old holder in place — fail-closed.
 */
uint32
cluster_ges_send_redeclare_and_wait(const struct ClusterResId *resid, uint32 lockmode,
									const struct ClusterGrdHolderId *new_holder, uint64 request_id)
{
	return ges_send_request_opcode_and_wait(resid, lockmode, NoLock, new_holder, request_id, 0,
											/* timeout_ms = GUC default */ 0,
											/* wait_event = GES default */ 0,
											GES_REQ_OPCODE_REDECLARE, NULL);
}

/* Reconstruction is driven by the owning process between service ticks.
 * The stored exchange is cleanup responsibility, not independent authority.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
ges_attempt_input_matches(const ClusterGesRedeclareAttempt *attempt, const ClusterResId *resid,
						  uint32 mode, const ClusterGrdHolderId *holder, uint32 opcode)
{
	const GesRequestPayload *request = &attempt->request;

	return request->opcode == opcode && request->lockmode == mode && request->current_mode == NoLock
		   && memcmp(request->resid, resid, sizeof(*resid)) == 0
		   && request->holder_node_id == (uint32)holder->node_id
		   && request->holder_procno == holder->procno
		   && ges_request_holder_epoch(request) == holder->cluster_epoch
		   && ges_request_holder_request_id(request) == holder->request_id
		   && attempt->key.request_id == holder->request_id
		   && attempt->key.source_node_id == holder->node_id
		   && attempt->key.dest_node_id == attempt->master
		   && attempt->key.cluster_epoch == holder->cluster_epoch
		   && attempt->key.request_opcode == opcode
		   && ges_request_shard_master_generation(request) == attempt->master_generation;
}

static bool
ges_redeclare_cut_current(const ClusterGesRedeclareAttempt *attempt, const ClusterResId *resid)
{
	uint64 generation;
	int32 master = cluster_grd_lookup_master_gen(resid, &generation);

	/* A remote attempt retains its sender dedup token across local LMS
	 * restarts. Only the remote mutation owner can judge its receiver cut;
	 * our local counter is not evidence that its grant disappeared. */
	return master >= 0 && master == attempt->master
		   && (master != cluster_node_id || generation == attempt->master_generation)
		   && attempt->key.cluster_epoch == cluster_epoch_get_current();
}

static bool
ges_attempt_initialize(ClusterGesRedeclareAttempt *attempt, const ClusterResId *resid, uint32 mode,
					   const ClusterGrdHolderId *holder, uint32 opcode)
{
	uint64 generation;
	int32 master = cluster_grd_lookup_master_gen(resid, &generation);
	GesRequestPayload *request = &attempt->request;

	if (master < 0)
		return false;
	memset(attempt, 0, sizeof(*attempt));
	attempt->master = master;
	attempt->master_generation = generation;
	attempt->key.request_id = holder->request_id;
	attempt->key.source_node_id = holder->node_id;
	attempt->key.dest_node_id = master;
	attempt->key.request_opcode = opcode;
	attempt->key.cluster_epoch = holder->cluster_epoch;
	request->opcode = opcode;
	request->lockmode = mode;
	request->holder_node_id = (uint32)holder->node_id;
	request->holder_procno = holder->procno;
	request->lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
	request->holder_cluster_epoch_lo = (uint32)holder->cluster_epoch;
	request->holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	request->holder_request_id_lo = (uint32)holder->request_id;
	request->holder_request_id_hi = (uint32)(holder->request_id >> 32);
	request->shard_master_generation_lo = (uint32)generation;
	request->shard_master_generation_hi = (uint32)(generation >> 32);
	if (opcode == GES_REQ_OPCODE_REQUEST) {
		request->waiter_xid = GetTopTransactionIdIfAny();
		request->wait_seq = ges_local_wait_seq();
	}
	memcpy(request->resid, resid, sizeof(*resid));
	attempt->retry_ms = 100;
	attempt->initialized = true;
	if (master != cluster_node_id)
		cluster_touched_peers_stamp(master, CLUSTER_TOUCH_GES_LOCK);
	return true;
}

static ClusterGesRedeclareResult
ges_attempt_reply_step(ClusterGesRedeclareAttempt *attempt, bool send_remote)
{
	GesReplyWaitVerdict verdict;
	GesReplyWaitPollResult poll;
	TimestampTz now;
	bool was_sent;

	if (attempt->wait_registered) {
		poll = cluster_ges_reply_wait_poll_consume(&attempt->key, &verdict);
		if (poll == GES_REPLY_WAIT_POLL_DELIVERED) {
			attempt->wait_registered = false;
			if (verdict.reply_opcode == GES_REPLY_OPCODE_GRANT
				&& verdict.reject_reason == GES_REJECT_REASON_NONE) {
				attempt->confirmed = true;
				return CLUSTER_GES_REDECLARE_CONFIRMED;
			}
			if (verdict.reply_opcode != GES_REPLY_OPCODE_REJECT
				|| verdict.reject_reason == GES_REJECT_REASON_NONE) {
				attempt->invalid = true;
				return CLUSTER_GES_REDECLARE_INVALID;
			}
			attempt->rejected = true;
			attempt->reject_reason = verdict.reject_reason;
			return CLUSTER_GES_REDECLARE_REJECTED;
		}
		/* A missing or abandoned table entry is not a grant, nor permission
		 * to start a replacement exchange and lose this holder's identity. */
		if (poll != GES_REPLY_WAIT_POLL_PENDING)
			return CLUSTER_GES_REDECLARE_PENDING;
	} else {
		if (cluster_ges_reply_wait_insert(&attempt->key, 0) == NULL)
			return CLUSTER_GES_REDECLARE_PENDING;
		attempt->wait_registered = true;
	}
	if (!send_remote)
		return CLUSTER_GES_REDECLARE_PENDING;
	now = GetCurrentTimestamp();
	if (now < attempt->next_send_at)
		return CLUSTER_GES_REDECLARE_PENDING;
	attempt->next_send_at = TimestampTzPlusMilliseconds(now, attempt->retry_ms);
	if (attempt->retry_ms < 1600)
		attempt->retry_ms *= 2;
	was_sent = attempt->sent;
	/* Arm before enqueue can accept work and unwind. A normal refusal alone
	 * proves this particular call did not publish; previous sends still own. */
	attempt->sent = true;
	if (!cluster_grd_outbound_enqueue_backend_request((uint32)attempt->master, &attempt->request,
													  sizeof(attempt->request)))
		attempt->sent = was_sent;
	else if (cluster_ges_state != NULL)
		pg_atomic_fetch_add_u64(&cluster_ges_state->request_defer_count, 1);
	return CLUSTER_GES_REDECLARE_PENDING;
}

ClusterGesRedeclareResult
cluster_ges_redeclare_poll(ClusterGesRedeclareAttempt *attempt, const ClusterResId *resid,
						   uint32 lockmode, const ClusterGrdHolderId *new_holder)
{
	ClusterGesRedeclareResult result;

	if (attempt == NULL || resid == NULL || new_holder == NULL || lockmode < AccessShareLock
		|| lockmode > AccessExclusiveLock || new_holder->request_id == 0
		|| new_holder->cluster_epoch == 0 || new_holder->node_id != cluster_node_id
		|| cluster_node_id < 0)
		return CLUSTER_GES_REDECLARE_INVALID;
	if (attempt->initialized
		&& !ges_attempt_input_matches(attempt, resid, lockmode, new_holder,
									  GES_REQ_OPCODE_REDECLARE))
		return CLUSTER_GES_REDECLARE_INVALID;
	if (new_holder->cluster_epoch != cluster_epoch_get_current())
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (attempt->initialized && !ges_redeclare_cut_current(attempt, resid))
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (!ges_readiness_allows_redeclare(resid, (LOCKMODE)lockmode))
		return CLUSTER_GES_REDECLARE_PENDING;
	if (!attempt->initialized
		&& !ges_attempt_initialize(attempt, resid, lockmode, new_holder, GES_REQ_OPCODE_REDECLARE))
		return CLUSTER_GES_REDECLARE_PENDING;
	if (!ges_redeclare_cut_current(attempt, resid))
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (attempt->invalid)
		return CLUSTER_GES_REDECLARE_INVALID;
	if (attempt->confirmed)
		return CLUSTER_GES_REDECLARE_CONFIRMED;
	if (attempt->rejected)
		return CLUSTER_GES_REDECLARE_REJECTED;
	if (attempt->master == cluster_node_id) {
		attempt->confirmed = cluster_grd_entry_rebind_or_insert_holder_group(
								 resid, new_holder, cluster_node_id, (int)lockmode,
								 attempt->request.lock_group_procno_plus_one)
							 == CLUSTER_GRD_ENTRY_OK;
		result
			= attempt->confirmed ? CLUSTER_GES_REDECLARE_CONFIRMED : CLUSTER_GES_REDECLARE_PENDING;
	} else
		result = ges_attempt_reply_step(attempt, true);
	/* A reply or direct mutation can race the reconstruction cut. Preserve
	 * its observed outcome for cleanup, but never publish a stale ACK. */
	if (!ges_redeclare_cut_current(attempt, resid))
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (!ges_readiness_allows_redeclare(resid, (LOCKMODE)lockmode))
		return CLUSTER_GES_REDECLARE_PENDING;
	return result;
}

/* PGRAC: an auxiliary service must return to its normal dispatch loop, not
 * sleep waiting for its own transport/work queue. This is an ordinary CF
 * REQUEST with the existing exact S5 proof, not holder reconstruction.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterGesAcquireResult
cluster_ges_cf_request_poll(ClusterGesAcquireAttempt *owned, const ClusterResId *resid, uint32 mode,
							const ClusterGrdHolderId *holder, ClusterGesHwGrant *grant)
{
	bool pending;
	bool serving = ges_serving_observe(&pending);

	ClusterGesRedeclareAttempt *attempt;
	ClusterGesRedeclareResult result;
	uint64 generation;
	int32 master;

	if (owned == NULL || grant == NULL || !ges_cf_request_is_canonical(resid, mode)
		|| holder == NULL || holder->request_id == 0 || holder->node_id != cluster_node_id
		|| holder->cluster_epoch == 0 || grant->consumed)
		return CLUSTER_GES_ACQUIRE_INVALID;
	attempt = &owned->exchange;
	if (attempt->initialized
		&& !ges_attempt_input_matches(attempt, resid, mode, holder, GES_REQ_OPCODE_REQUEST))
		return CLUSTER_GES_ACQUIRE_INVALID;
	master = cluster_grd_lookup_master_gen(resid, &generation);
	if (holder->cluster_epoch != cluster_epoch_get_current()
		|| (attempt->initialized
			&& (master != attempt->master || generation != attempt->master_generation)))
		return CLUSTER_GES_ACQUIRE_CUT_CHANGED;
	if (pending || master < 0
		|| !ges_readiness_allows_local_origin(GES_REQ_OPCODE_REQUEST, resid, mode, NoLock, serving)
		|| (cluster_grd_shard_phase(cluster_grd_shard_for_resource(resid)) != GRD_SHARD_NORMAL
			&& !cluster_grd_control_recovery_ready(resid, mode)))
		return CLUSTER_GES_ACQUIRE_PENDING;
	if (!attempt->initialized
		&& !ges_attempt_initialize(attempt, resid, mode, holder, GES_REQ_OPCODE_REQUEST))
		return CLUSTER_GES_ACQUIRE_PENDING;
	if (attempt->invalid)
		return CLUSTER_GES_ACQUIRE_INVALID;
	if (attempt->rejected)
		return CLUSTER_GES_ACQUIRE_REJECTED;
	result = attempt->confirmed ? CLUSTER_GES_REDECLARE_CONFIRMED
								: ges_attempt_reply_step(attempt, master != cluster_node_id);
	if (master == cluster_node_id && result == CLUSTER_GES_REDECLARE_PENDING
		&& attempt->wait_registered && !attempt->sent) {
		ClusterGrdConflictHolder *conflicts = NULL;
		int nconflicts = 0;
		ClusterGrdGrantAction action;

		/* The reply entry exists before mutation, so a release/grant racing
		 * this return cannot vanish between enqueue and waiter registration. */
		attempt->sent = true;
		action = cluster_grd_entry_enqueue_or_grant_meta(
			resid, holder, cluster_node_id, holder->request_id,
			(ClusterGrdWaiterMeta){ attempt->request.waiter_xid, attempt->request.wait_seq,
									attempt->request.lock_group_procno_plus_one },
			attempt->master_generation, GES_REQ_OPCODE_REQUEST, mode, &conflicts, &nconflicts);
		if (action == CLUSTER_GRD_GRANT_NOW) {
			cluster_ges_reply_wait_delete(&attempt->key);
			attempt->wait_registered = false;
			attempt->confirmed = true;
			result = CLUSTER_GES_REDECLARE_CONFIRMED;
		} else if (action == CLUSTER_GRD_ENQUEUED_WAITER) {
			ges_trace_cf_blockers(resid, mode, holder, cluster_node_id, conflicts, nconflicts);
			if (nconflicts > 0)
				cluster_ges_send_bast_targeted(resid, mode, conflicts, nconflicts);
		} else {
			attempt->rejected = true;
			attempt->reject_reason = GES_REJECT_REASON_WORK_QUEUE_FULL;
			result = CLUSTER_GES_REDECLARE_REJECTED;
		}
		if (conflicts != NULL)
			pfree(conflicts);
	}
	master = cluster_grd_lookup_master_gen(resid, &generation);
	if (holder->cluster_epoch != cluster_epoch_get_current() || master != attempt->master
		|| generation != attempt->master_generation)
		return CLUSTER_GES_ACQUIRE_CUT_CHANGED;
	if (result == CLUSTER_GES_REDECLARE_CONFIRMED) {
		memset(grant, 0, sizeof(*grant));
		grant->key = attempt->key;
		grant->request = attempt->request;
		grant->master = attempt->master;
		grant->master_generation = attempt->master_generation;
		grant->cleanup_pending = grant->grant_observed = true;
		return ges_request_grant_is_current(grant, resid, holder, holder->request_id, mode,
											GES_REQ_OPCODE_REQUEST, true, serving)
				   ? CLUSTER_GES_ACQUIRE_GRANTED
				   : CLUSTER_GES_ACQUIRE_CUT_CHANGED;
	}
	if (result == CLUSTER_GES_REDECLARE_REJECTED)
		return CLUSTER_GES_ACQUIRE_REJECTED;
	if (result == CLUSTER_GES_REDECLARE_INVALID)
		return CLUSTER_GES_ACQUIRE_INVALID;
	return CLUSTER_GES_ACQUIRE_PENDING;
}

/* RELEASE cannot create a holder. Its reply entry may always be removed on
 * ERROR; the caller retains the original holder until an exact ACK is proved.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct GesReleaseWaitOwner {
	GesReplyWaitKey key;
	bool registered;
} GesReleaseWaitOwner;

static void
ges_release_wait_cleanup(volatile GesReleaseWaitOwner *owner)
{
	if (owner->registered) {
		GesReplyWaitKey key = owner->key;

		ConditionVariableCancelSleep();
		cluster_ges_reply_wait_delete(&key);
		owner->registered = false;
	}
}

static uint32
ges_release_send_owned(const struct ClusterResId *resid, const struct ClusterGrdHolderId *holder,
					   uint64 request_id, int timeout_ms, uint32 wait_event,
					   volatile GesReleaseWaitOwner *owner)
{
	bool pending;
	bool serving;
	TimestampTz started = GetCurrentTimestamp();

	int32 master;
	GesReplyWaitKey key;
	GesReplyWaitEntry *entry;
	GesRequestPayload req;
	TimestampTz deadline;
	uint64 epoch;
	uint32 reject_reason;

	if (resid == NULL || holder == NULL)
		return GES_REJECT_REASON_TIMEOUT;
	epoch = cluster_epoch_get_current();
	if (holder->node_id != cluster_node_id || request_id == 0 || request_id != holder->request_id
		|| holder->cluster_epoch != epoch)
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	deadline = cluster_ges_request_timeout_ms == -1 && timeout_ms <= 0
				   ? 0
				   : TimestampTzPlusMilliseconds(
						 started, timeout_ms > 0 ? timeout_ms
												 : (cluster_ges_request_timeout_ms > 0
														? cluster_ges_request_timeout_ms
														: 600000));
	serving = ges_serving_wait(deadline, &pending);
	if (pending)
		return GES_REJECT_REASON_TIMEOUT;

	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return GES_REJECT_REASON_SHARD_FROZEN;

	/*
	 * spec-2.23 D5 / HC19 — release-coupled logical BAST_ACK.
	 *
	 *	If the holder backend had cluster_grd_bast_pending set (spec-2.17
	 *	BAST handler flag-only contract), this GES_RELEASE doubles as the
	 *	logical BAST_ACK: clear the pending flag here and bump the BAST
	 *	ack counter for dump_ges observability.  spec-2.23 does NOT send
	 *	a standalone BAST_ACK packet (HC19); the standalone opcode stays
	 *	reserved for spec-2.24 retransmit / compound reliability.
	 */
	if (MyProc != NULL && MyProc->cluster_grd_bast_pending) {
		MyProc->cluster_grd_bast_pending = false;
		cluster_grd_inc_bast_ack();
	}

	master = cluster_grd_lookup_master(resid);

	/*
	 * Local-master path:  release runs entirely in-process (Step 4 D6
	 * release_and_pop_compatible_waiter真激活).  No CV round-trip needed.
	 */
	if (master < 0)
		return GES_REJECT_REASON_MASTER_DEAD_NATIVE;
	if (master == cluster_node_id)
		return ges_release_and_drain_local_admitted(resid, holder, serving);

	/*
	 * Remote-master path:  send GES_RELEASE + bounded ACK wait.  Reply
	 * wait key uses request_opcode = GES_REQ_OPCODE_RELEASE so REQUEST
	 * and RELEASE replies sharing the same request_id slot do not
	 * collide in the 5-tuple HTAB (HC17).
	 *
	 *	If the holder backend had cluster_grd_bast_pending set, the
	 *	RELEASE doubles as a logical BAST_ACK (HC19) — Step 5 D5 wires
	 *	the bast_ack_flag carry on the payload + increment.  Step 3
	 *	skeleton: just send the RELEASE and bump release_ack_count on
	 *	GRANT reply.
	 */
	/* spec-2.27 D3 — retransmit RELEASE.  Receiver replay safety comes from
	 * exact-holder idempotence rather than a retained dedup receipt.  Sample
	 * shard_master_generation once; perpetual timeout supported. */
	{
		uint64 master_gen = cluster_lms_get_shard_master_generation();
		int max_attempts = cluster_ges_retransmit_max_attempts;
		bool perpetual = (timeout_ms <= 0 && cluster_ges_request_timeout_ms == -1);
		int effective_timeout_ms;
		uint32 effective_wait_event
			= wait_event != 0 ? wait_event : WAIT_EVENT_CLUSTER_GES_REPLY_WAIT;
		int attempt = 0;
		int backoff_ms = 100;
		bool warned_starvation = false;
		bool debug1_starvation_fired = false;

		if (perpetual) {
			effective_timeout_ms = -1;
			deadline = 0;
		} else {
			effective_timeout_ms = timeout_ms > 0 ? timeout_ms : cluster_ges_request_timeout_ms;
			if (effective_timeout_ms <= 0)
				effective_timeout_ms = 600000;
			deadline = TimestampTzPlusMilliseconds(started, effective_timeout_ms);
		}
		memset(&key, 0, sizeof(key));
		key.request_id = request_id;
		key.source_node_id = cluster_node_id;
		key.dest_node_id = master;
		key.request_opcode = GES_REQ_OPCODE_RELEASE;
		key.cluster_epoch = epoch;

		entry = cluster_ges_reply_wait_insert(&key, deadline);
		if (entry == NULL)
			return GES_REJECT_REASON_TIMEOUT;
		owner->key = key;
		owner->registered = true;

		memset(&req, 0, sizeof(req));
		req.opcode = GES_REQ_OPCODE_RELEASE;
		req.lockmode = 0;
		req.holder_node_id = (uint32)holder->node_id;
		req.holder_procno = (uint32)holder->procno;
		req.lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
		req.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
		req.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
		req.holder_request_id_lo = (uint32)(request_id & 0xffffffffu);
		req.holder_request_id_hi = (uint32)(request_id >> 32);
		memcpy(req.resid, resid, sizeof(req.resid));
		req.shard_master_generation_lo = (uint32)(master_gen & 0xffffffffu);
		req.shard_master_generation_hi = (uint32)(master_gen >> 32);

		if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
			return GES_REJECT_REASON_WORK_QUEUE_FULL;
		}

		if (cluster_ges_state != NULL)
			pg_atomic_fetch_add_u64(&cluster_ges_state->reply_defer_count, 1);

		ConditionVariablePrepareToSleep(&entry->cv);
		while (!entry->ready) {
			int sleep_ms;
			long remaining_ms;

			if (cluster_epoch_get_current() != epoch || cluster_grd_lookup_master(resid) != master)
				return GES_REJECT_REASON_EPOCH_MISMATCH;
			serving = ges_serving_observe(&pending);
			if (!pending && !ges_readiness_allows_local_release_origin(resid, serving))
				return GES_REJECT_REASON_SHARD_FROZEN;

			/* spec-5.9 D3 — cross-node deadlock victim chosen while blocked in
			 * this CONVERT wait: honor only on a matching token (8.A P0#1), then
			 * fail closed as a deadlock (40P01) rather than waiting out the
			 * finite timeout. */
			if (cluster_cancel_token_consume()) {
				return GES_REJECT_REASON_DEADLOCK_VICTIM;
			}

			if (perpetual) {
				sleep_ms = backoff_ms;
			} else {
				TimestampTz now = GetCurrentTimestamp();
				if (now >= deadline) {
					return GES_REJECT_REASON_TIMEOUT;
				}
				remaining_ms = (long)((deadline - now) / 1000);
				if (remaining_ms <= 0)
					remaining_ms = 1;
				sleep_ms = backoff_ms;
				if ((long)sleep_ms > remaining_ms)
					sleep_ms = (int)remaining_ms;
			}

			if (!ges_timed_sleep(&entry->cv, sleep_ms, effective_wait_event, resid, holder->request_id))
				continue;

			if (pending)
				continue;

			attempt++;
			if (max_attempts <= 0) {
				backoff_ms = backoff_ms < 1600 ? backoff_ms * 2 : 1600;
				continue;
			}
			if (!perpetual && max_attempts > 0 && attempt > max_attempts) {
				return GES_REJECT_REASON_TIMEOUT;
			}

			/* HC54 priority starvation observability — two one-shot events
			 * per release cycle (spec-2.27 §1 line 222 + F3 symmetry with
			 * request path):
			 *   1/2 threshold:  bump LMS counter + DEBUG1 (once).
			 *   3/4 threshold:  WARNING (once;  no counter inc here). */
			if (!debug1_starvation_fired && max_attempts > 0
				&& attempt >= ((max_attempts + 1) / 2)) {
				cluster_lms_inc_priority_starvation_observed();
				ereport(DEBUG1, (errmsg_internal(
									"cluster_ges_send_release_and_wait priority starvation "
									"observed (request_id=" UINT64_FORMAT " dest=%d attempt=%d)",
									request_id, master, attempt)));
				debug1_starvation_fired = true;
			}
			if (!warned_starvation && max_attempts > 0 && attempt >= ((max_attempts * 3) / 4)) {
				ereport(WARNING, (errmsg("cluster GES release retransmit budget 3/4 consumed"),
								  errhint("Possible LMS starvation;  raise "
										  "cluster.ges_request_timeout_ms or scale LMS.")));
				warned_starvation = true;
			}

			if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
				return GES_REJECT_REASON_WORK_QUEUE_FULL;
			}
			if (cluster_ges_state != NULL)
				pg_atomic_fetch_add_u64(&cluster_ges_state->reply_defer_count, 1);

			backoff_ms = backoff_ms < 1600 ? backoff_ms * 2 : 1600;
		}
		ConditionVariableCancelSleep();
	}

	serving = ges_serving_wait(deadline, &pending);
	if (pending)
		return GES_REJECT_REASON_TIMEOUT;
	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return GES_REJECT_REASON_SHARD_FROZEN;

	/* Pair reply publication's write barrier before reading its full verdict. */
	pg_read_barrier();
	reject_reason = entry->reject_reason;
	if (reject_reason == GES_REJECT_REASON_NONE && entry->reply_opcode != GES_REPLY_OPCODE_GRANT)
		reject_reason = GES_REJECT_REASON_TIMEOUT;
	ges_release_wait_cleanup(owner);
	/* A remote ACK names the original master and epoch, not a new route.
	 * Sender-local LMS restart counts do not invalidate that exact ACK. */
	if (cluster_epoch_get_current() != epoch || cluster_grd_lookup_master(resid) != master)
		return GES_REJECT_REASON_EPOCH_MISMATCH;
	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return GES_REJECT_REASON_SHARD_FROZEN;

	if (reject_reason == 0)
		cluster_ges_inc_release_ack();

	return reject_reason;
}

/* Advance only the original RELEASE result slot and transport attempt. */
static ClusterGesRedeclareResult
ges_release_poll_remote(ClusterGesReleaseAttempt *owned, int32 master)
{
	ClusterGesRedeclareAttempt *attempt = &owned->exchange;
	GesReplyWaitVerdict verdict;
	GesReplyWaitPollResult poll;
	TimestampTz now;

	/* insert can ERROR after publishing a slot (pressure logging).
	 * Preserve that window in the original owner before entering it. */
	if (owned->registering) {
		poll = cluster_ges_reply_wait_poll_consume(&attempt->key, &verdict);
		if (poll == GES_REPLY_WAIT_POLL_MISSING)
			owned->registering = false;
		else if (poll == GES_REPLY_WAIT_POLL_PENDING) {
			attempt->wait_registered = true;
			owned->registering = false;
		} else {
			attempt->invalid = true;
			return CLUSTER_GES_REDECLARE_INVALID;
		}
	}
	if (!attempt->wait_registered) {
		owned->registering = true;
		if (cluster_ges_reply_wait_insert(&attempt->key, 0) == NULL) {
			owned->registering = false;
			return CLUSTER_GES_REDECLARE_PENDING;
		}
		attempt->wait_registered = true;
		owned->registering = false;
	}
	poll = cluster_ges_reply_wait_poll_consume(&attempt->key, &verdict);
	if (poll == GES_REPLY_WAIT_POLL_DELIVERED) {
		attempt->wait_registered = false;
		if (!attempt->sent || verdict.reply_opcode != GES_REPLY_OPCODE_GRANT
			|| verdict.reject_reason != GES_REJECT_REASON_NONE) {
			attempt->rejected = true;
			attempt->reject_reason = verdict.reject_reason;
			return CLUSTER_GES_REDECLARE_REJECTED;
		}
		attempt->confirmed = true;
	} else if (poll != GES_REPLY_WAIT_POLL_PENDING)
		return CLUSTER_GES_REDECLARE_PENDING;
	if (!attempt->confirmed) {
		now = GetCurrentTimestamp();
		if (now >= attempt->next_send_at) {
			bool was_sent = attempt->sent;
			attempt->next_send_at = TimestampTzPlusMilliseconds(now, attempt->retry_ms);
			attempt->retry_ms = Min(attempt->retry_ms * 2, 1600);
			attempt->sent = true;
			if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &attempt->request,
															  sizeof(attempt->request)))
				attempt->sent = was_sent;
			else if (cluster_ges_state != NULL)
				pg_atomic_fetch_add_u64(&cluster_ges_state->reply_defer_count, 1);
		}
		return CLUSTER_GES_REDECLARE_PENDING;
	}
	return CLUSTER_GES_REDECLARE_CONFIRMED;
}

/*
 * cluster_ges_release_poll -- advance an exact holder's nonblocking release.
 * Inputs: original holder, route cut and persistent-in-owner attempt state.
 * Returns: confirmed only for the original result and unchanged cut.
 * Side effects: sends or consumes the original RELEASE; never waits for IO.
 * Author: SqlRush <sqlrush@gmail.com>
 */
ClusterGesRedeclareResult
cluster_ges_release_poll(ClusterGesReleaseAttempt *owned, const ClusterResId *resid,
						 const ClusterGrdHolderId *holder, int32 master, uint64 route_generation,
						 uint32 group)
{
	ClusterGesRedeclareAttempt *attempt;
	uint64 generation;
	bool pending, serving;

	if (owned == NULL || resid == NULL || holder == NULL || holder->request_id == 0
		|| holder->node_id != (uint32)cluster_node_id || master < 0 || route_generation == 0)
		return CLUSTER_GES_REDECLARE_INVALID;
	attempt = &owned->exchange;
	if (holder->cluster_epoch != cluster_epoch_get_current()
		|| cluster_grd_lookup_master_gen(resid, &generation) != master
		|| generation != route_generation)
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	serving = ges_serving_observe(&pending);
	if (pending)
		return CLUSTER_GES_REDECLARE_PENDING;
	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (!attempt->initialized) {
		if (!ges_attempt_initialize(attempt, resid, NoLock, holder, GES_REQ_OPCODE_RELEASE))
			return CLUSTER_GES_REDECLARE_PENDING;
		attempt->request.lock_group_procno_plus_one = group;
		/* RELEASE's generation is the original sender token, not a second
		 * query of the remote master's grant. The route cut is checked above. */
		attempt->master_generation = cluster_lms_get_shard_master_generation();
		attempt->request.shard_master_generation_lo = (uint32)attempt->master_generation;
		attempt->request.shard_master_generation_hi = (uint32)(attempt->master_generation >> 32);
	}
	if (!ges_attempt_input_matches(attempt, resid, NoLock, holder, GES_REQ_OPCODE_RELEASE)
		|| attempt->master != master || attempt->request.lock_group_procno_plus_one != group)
		return CLUSTER_GES_REDECLARE_INVALID;
	if (attempt->invalid)
		return CLUSTER_GES_REDECLARE_INVALID;
	if (attempt->rejected)
		return CLUSTER_GES_REDECLARE_REJECTED;
	if (!attempt->confirmed && master == cluster_node_id) {
		uint32 reason = ges_release_and_drain_local_admitted(resid, holder, serving);
		if (reason != GES_REJECT_REASON_NONE) {
			attempt->rejected = true;
			attempt->reject_reason = reason;
			return CLUSTER_GES_REDECLARE_REJECTED;
		}
		attempt->confirmed = true;
	}
	if (!attempt->confirmed && master != cluster_node_id) {
		ClusterGesRedeclareResult result = ges_release_poll_remote(owned, master);
		if (result != CLUSTER_GES_REDECLARE_CONFIRMED)
			return result;
	}
	/* A real result must still name the original route/epoch. Local copies
	 * are removed only after remote confirmation, never as its substitute. */
	if (holder->cluster_epoch != cluster_epoch_get_current()
		|| cluster_grd_lookup_master_gen(resid, &generation) != master
		|| generation != route_generation)
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	serving = ges_serving_observe(&pending);
	if (pending)
		return CLUSTER_GES_REDECLARE_PENDING;
	if (!ges_readiness_allows_local_release_origin(resid, serving))
		return CLUSTER_GES_REDECLARE_CUT_CHANGED;
	if (master != cluster_node_id) {
		ClusterGrdEntryResult removed = cluster_grd_release_holder_by_id(resid, holder);
		if (removed != CLUSTER_GRD_ENTRY_OK && removed != CLUSTER_GRD_ENTRY_NOT_FOUND)
			return CLUSTER_GES_REDECLARE_PENDING;
	}
	return CLUSTER_GES_REDECLARE_CONFIRMED;
}

uint32
cluster_ges_send_release_and_wait(const struct ClusterResId *resid,
								  const struct ClusterGrdHolderId *holder, uint64 request_id,
								  int timeout_ms, uint32 wait_event)
{
	volatile GesReleaseWaitOwner owner = { 0 };
	uint32 result;

	PG_TRY();
	{
		result = ges_release_send_owned(resid, holder, request_id, timeout_ms, wait_event, &owner);
	}
	PG_FINALLY();
	{
		ges_release_wait_cleanup(&owner);
	}
	PG_END_TRY();
	return result;
}


/*
 * spec-5.3 D2/D3 — send opcode-2 CONVERT and wait for the GRANT/REJECT.
 *
 *	A local-master convert runs the native-lock probe synchronously here
 *	(mirroring the REQUEST fast path) then enqueues into the in-process work
 *	queue;  a remote-master convert rides the wire and the master schedules the
 *	probe.  Either way the requester blocks on WAIT_EVENT_GES_CONVERT_WAIT until
 *	the convert is granted (immediately, or later when a conflicting holder
 *	releases) or rejected.  The holder carries request_id = convert_request_id
 *	(R_new);  current_mode is the REDECLARE locator for the OLD slot.
 */
uint32
cluster_ges_send_convert_and_wait(const struct ClusterResId *resid, uint32 requested_mode,
								  uint32 current_mode, const struct ClusterGrdHolderId *holder,
								  uint64 convert_request_id, int timeout_ms)
{
	int32 master;
	GesReplyWaitKey key;
	GesReplyWaitEntry *entry;
	GesRequestPayload req;
	TimestampTz deadline;
	uint64 epoch;
	uint64 master_gen;
	int effective_timeout_ms;
	uint32 reject_reason;
	bool local_master;
	ClusterXpScope xp_convert = { .active = false }; /* PGRAC: spec-5.59 D2 profiling */
	ClusterXpScope xp_wait;							 /* PGRAC: spec-5.59 D2 profiling */
	/* S3 forensics step 1a — wall-clock base for the timeout-source detail. */
	TimestampTz forens_start = GetCurrentTimestamp();

	/* PGRAC: spec-5.59 D2 profiling — whole-body CONVERT send -> grant/reject */
	cluster_xp_begin(&xp_convert, CLXP_W_GES_CONVERT);

	if (resid == NULL || holder == NULL) {
		cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
		cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_NULL_ARG, -1,
									   ges_forens_elapsed_ms(forens_start), 0, -1, timeout_ms);
		return GES_REJECT_REASON_TIMEOUT;
	}

	master = cluster_grd_lookup_master(resid);
	local_master = (master < 0 || master == cluster_node_id);
	epoch = cluster_epoch_get_current();
	master_gen = cluster_lms_get_shard_master_generation();
	effective_timeout_ms = timeout_ms > 0 ? timeout_ms : cluster_ges_convert_timeout_ms;
	deadline = TimestampTzPlusMilliseconds(GetCurrentTimestamp(), effective_timeout_ms);

	/*
	 * spec-5.3 §3.2 8A-2 — local-master native-lock probe.  The requester IS
	 * the master, so it probes peers synchronously before committing the
	 * convert (the master-side async schedule path is only for remote
	 * requesters).  A conflict / timeout fails closed — no convert is sent.
	 */
	if (local_master && cluster_lms_native_probe_required(resid, (LOCKMODE)requested_mode)) {
		if (!cluster_lms_native_probe_wait_clear(resid, (LOCKMODE)requested_mode, holder,
												 effective_timeout_ms)) {
			cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_NATIVE_PROBE_TIMEOUT, cluster_node_id,
										   ges_forens_elapsed_ms(forens_start), 0, -1,
										   effective_timeout_ms);
			return GES_REJECT_REASON_TIMEOUT;
		}
	}

	memset(&key, 0, sizeof(key));
	key.request_id = convert_request_id;
	key.source_node_id = cluster_node_id;
	key.dest_node_id = local_master ? cluster_node_id : master;
	key.request_opcode = GES_REQ_OPCODE_CONVERT;
	key.cluster_epoch = epoch;

	entry = cluster_ges_reply_wait_insert(&key, deadline);
	if (entry == NULL) {
		cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
		cluster_ges_timeout_detail_set(
			CLUSTER_GES_TSRC_REPLY_WAIT_TABLE_FULL, local_master ? cluster_node_id : master,
			ges_forens_elapsed_ms(forens_start), 0, -1, effective_timeout_ms);
		return GES_REJECT_REASON_TIMEOUT;
	}

	memset(&req, 0, sizeof(req));
	req.opcode = GES_REQ_OPCODE_CONVERT;
	req.lockmode = requested_mode;
	req.holder_node_id = (uint32)holder->node_id;
	req.holder_procno = (uint32)holder->procno;
	req.lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
	req.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
	req.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	req.holder_request_id_lo = (uint32)(convert_request_id & 0xffffffffu);
	req.holder_request_id_hi = (uint32)(convert_request_id >> 32);
	memcpy(req.resid, resid, sizeof(req.resid));
	req.shard_master_generation_lo = (uint32)(master_gen & 0xffffffffu);
	req.shard_master_generation_hi = (uint32)(master_gen >> 32);
	req.current_mode = (uint8)current_mode;
	/* spec-5.8 D1c/D1e — converter's xid + D1d wait_seq for the WFG vertex. */
	req.waiter_xid = (uint32)GetTopTransactionIdIfAny();
	req.wait_seq = ges_local_wait_seq();

	if (local_master) {
		/* Self-source: bypass the wire (the inbound validator drops
		 * self-sourced frames);  the LMON drain processes it as master. */
		if (!cluster_grd_work_queue_enqueue(cluster_node_id, &req, sizeof(req))) {
			cluster_ges_reply_wait_delete(&key);
			cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_MASTER_WAIT_QUEUE_FULL, cluster_node_id,
										   ges_forens_elapsed_ms(forens_start), 0, -1,
										   effective_timeout_ms);
			return GES_REJECT_REASON_WORK_QUEUE_FULL;
		}
	} else {
		if (!cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req))) {
			cluster_ges_reply_wait_delete(&key);
			cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(CLUSTER_GES_TSRC_OUTBOUND_RING_FULL, master,
										   ges_forens_elapsed_ms(forens_start), 0, -1,
										   effective_timeout_ms);
			return GES_REJECT_REASON_WORK_QUEUE_FULL;
		}
	}

	/* PGRAC: spec-5.59 D2 profiling — nested CV wait breakdown (not additive) */
	cluster_xp_begin(&xp_wait, CLXP_W_GES_WAIT);
	ConditionVariablePrepareToSleep(&entry->cv);
	while (!entry->ready) {
		TimestampTz now = GetCurrentTimestamp();
		long remaining_ms;

		/* spec-5.9 D3 — cross-node deadlock victim chosen while blocked in this
		 * CONVERT wait: honor only on a matching token (8.A P0#1), then fail
		 * closed as a deadlock (40P01). */
		if (cluster_cancel_token_consume()) {
			cluster_ges_reply_wait_delete(&key);
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */

			/*
			 * PGRAC: spec-5.9 Hardening v1.0.1 (P1#2) — drop our queued CONVERT
			 * on the master with the wait_seq-exact D4 primitive, mirroring the
			 * REQUEST victim path above (which sends a KIND_REQUEST CANCEL_WAIT).
			 * Without this the convert's master-side queued entry + WFG edge leak
			 * until revalidate, and only lock.c's best-effort CONVERT_ROLLBACK
			 * cleans it.  cluster_grd_cancel_convert_by_id matches the convert by
			 * (node, procno, epoch, convert_request_id, wait_seq), so a stale or
			 * re-issued convert under the same procno is never mismatched (ABA-
			 * safe).  A deadlock-victim convert is NEVER granted (it blocked
			 * here), so only converts[] is touched — never a granted holder.
			 */
			{
				ClusterGrdHolderId cancel_holder = *holder;

				cancel_holder.request_id = convert_request_id;
				if (local_master)
					(void)cluster_grd_cancel_convert_by_id(resid, &cancel_holder, req.wait_seq);
				else
					cluster_ges_send_cancel_wait(master, resid, &cancel_holder, req.wait_seq, 0,
												 GES_CANCEL_WAIT_KIND_CONVERT);
			}
			cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
			return GES_REJECT_REASON_DEADLOCK_VICTIM;
		}

		if (now >= deadline) {
			cluster_ges_reply_wait_delete(&key);
			ConditionVariableCancelSleep();
			cluster_xp_end(&xp_wait);	 /* PGRAC: spec-5.59 D2 profiling */
			cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
			cluster_ges_timeout_detail_set(
				CLUSTER_GES_TSRC_CV_WAIT_TIMEOUT, local_master ? cluster_node_id : master,
				ges_forens_elapsed_ms(forens_start), 0, -1, effective_timeout_ms);
			return GES_REJECT_REASON_TIMEOUT;
		}
		remaining_ms = (long)((deadline - now) / 1000);
		if (remaining_ms <= 0)
			remaining_ms = 1;
		if (remaining_ms > 100)
			remaining_ms = 100;
		(void)ges_timed_sleep(&entry->cv, remaining_ms, WAIT_EVENT_GES_CONVERT_WAIT,
							  resid, convert_request_id);
	}
	ConditionVariableCancelSleep();
	cluster_xp_end(&xp_wait); /* PGRAC: spec-5.59 D2 profiling */

	reject_reason = entry->reject_reason;
	cluster_ges_reply_wait_delete(&key);
	/* S3 forensics step 1a — attribute a master-replied CONVERT rejection
	 * that the S5 mapping folds into FAIL_TIMEOUT (see the REQUEST tails). */
	if (reject_reason == GES_REJECT_REASON_WORK_QUEUE_FULL)
		cluster_ges_timeout_detail_set(
			CLUSTER_GES_TSRC_MASTER_REJECT_QUEUE_FULL, local_master ? cluster_node_id : master,
			ges_forens_elapsed_ms(forens_start), 0, -1, effective_timeout_ms);
	else if (reject_reason == GES_REJECT_REASON_TIMEOUT)
		cluster_ges_timeout_detail_set(
			CLUSTER_GES_TSRC_MASTER_REJECT_TIMEOUT, local_master ? cluster_node_id : master,
			ges_forens_elapsed_ms(forens_start), 0, -1, effective_timeout_ms);
	cluster_xp_end(&xp_convert); /* PGRAC: spec-5.59 D2 profiling */
	return reject_reason;
}

/*
 * spec-5.3 D2/D6 — send opcode-14 CONVERT_ROLLBACK (T4 post-commit backout).
 *
 *	Fire-and-forget / best-effort: restores the upgraded slot to (old_mode,
 *	R_old).  Idempotent at the master (a no-op if the slot was never upgraded),
 *	so it is safe to send on any post-OK_CONVERTED backout to close the
 *	false-grant window without waiting for an ack.  upgraded_mode locates the
 *	slot; old_request_id (R_old) + old_mode are the restore targets.
 */
void
cluster_ges_send_convert_rollback(const struct ClusterResId *resid, uint32 upgraded_mode,
								  uint32 old_mode, const struct ClusterGrdHolderId *holder,
								  uint64 old_request_id, uint64 convert_request_id)
{
	int32 master;
	GesRequestPayload req;
	uint64 master_gen;

	if (resid == NULL || holder == NULL)
		return;

	master = cluster_grd_lookup_master(resid);
	master_gen = cluster_lms_get_shard_master_generation();

	memset(&req, 0, sizeof(req));
	req.opcode = GES_REQ_OPCODE_CONVERT_ROLLBACK;
	req.lockmode = upgraded_mode; /* locates the upgraded slot */
	req.holder_node_id = (uint32)holder->node_id;
	req.holder_procno = (uint32)holder->procno;
	req.lock_group_procno_plus_one = cluster_ges_current_lock_group(holder);
	req.holder_cluster_epoch_lo = (uint32)(holder->cluster_epoch & 0xffffffffu);
	req.holder_cluster_epoch_hi = (uint32)(holder->cluster_epoch >> 32);
	req.holder_request_id_lo = (uint32)(old_request_id & 0xffffffffu); /* R_old restore target */
	req.holder_request_id_hi = (uint32)(old_request_id >> 32);
	memcpy(req.resid, resid, sizeof(req.resid));
	req.shard_master_generation_lo = (uint32)(master_gen & 0xffffffffu);
	req.shard_master_generation_hi = (uint32)(master_gen >> 32);
	req.current_mode = (uint8)old_mode; /* restore target mode */
	/*
	 * PGRAC: spec-5.9 Hardening v1.0.1 (P1#2) — carry the queued convert's OWN
	 * reply key in the wait_seq slot.  The master's stage-1 dequeue then matches
	 * (node, procno, convert_request_id) instead of (node, procno) alone, so a
	 * late rollback can no longer evict a re-issued convert under the same procno
	 * (ABA-safe).  Ignored by the stage-2 granted-slot restore (located by mode).
	 */
	req.wait_seq = convert_request_id;

	if (master < 0 || master == cluster_node_id)
		(void)cluster_grd_work_queue_enqueue(cluster_node_id, &req, sizeof(req));
	else
		(void)cluster_grd_outbound_enqueue_backend_request((uint32)master, &req, sizeof(req));
}


/* ============================================================
 * spec-2.23 D4 — TARGETED BAST (HC18).
 *
 *	HC18:  filter holder_list through the frozen matrix (ges_modes_
 *	compatible, spec-5.1b D1) so only holders whose mode actually
 *	conflicts receive a BAST advisory.
 *	Peer broadcast fanout is strictly forbidden — non-holder peers
 *	would observe BAST with no matching cluster_grd_bast_pending slot
 *	and either silently drop or spam validation-fail counters.
 *
 *	For local-node holders the routine invokes SendProcSignal directly
 *	(spec-2.17 PROCSIG_CLUSTER_GES_BAST → cluster_grd_bast_handler →
 *	MyProc->cluster_grd_bast_pending = true).  For remote-node holders
 *	the routine sends a GES_REQUEST envelope with opcode = BAST through
 *	the outbound ring;  the remote node's request_handler bumps the
 *	bast_received counter (spec-2.17 ship) — true ProcSignal-on-receive
 *	forwarding lands with spec-2.24 cross-node signal forwarding (D
 *	axis).
 * ============================================================ */
void
cluster_ges_send_bast_targeted(const struct ClusterResId *resid, int requested_mode,
							   const struct ClusterGrdConflictHolder *holders, int n_holders)
{
	if (resid == NULL || holders == NULL)
		return;

	for (int i = 0; i < n_holders; i++) {
		LOCKMODE held;
		int32 holder_node;

		held = holders[i].held_mode;
		holder_node = holders[i].source_node_id;

		/*
		 * Re-verify the conflict at send time — the conflict_holders
		 * snapshot was taken under entry->lock, but a concurrent
		 * release path may have already cleared the holder.  Skipping
		 * incompatible entries makes the routine idempotent under
		 * concurrent release races.
		 */
		/* spec-5.1b D1: frozen-matrix conflict check (see cluster_grd.c). */
		if (ges_modes_compatible(held, (LOCKMODE)requested_mode))
			continue;

		if (holder_node == cluster_node_id) {
			/*
			 * spec-5.1c D1 -- local holder delivery.  spec-2.23 left this as
			 * a counter-only no-op; complete it by mirroring the shipped +
			 * tested CANCEL delivery (cluster_lmd_tarjan.c): bound the procno,
			 * resolve the PGPROC, run the best-effort guard, then signal with
			 * proc->backendId -- NOT procno (SendProcSignal indexes
			 * psh_slot[backendId-1]; pgprocno is a 0-based allProcs index).
			 * The spec-2.17 handler only SETS cluster_grd_bast_pending (I85,
			 * never releases); the natural LockRelease carries the logical
			 * BAST_ACK (HC19), and the holder bumps bast_received in its
			 * handler.  SendProcSignal re-checks pss_pid == pid, covering a
			 * slot recycled between lookup and signal.
			 */
			uint32 target_procno = holders[i].holder.procno;
			uint32 all_proc_count = ProcGlobal->allProcCount; /* read once (no TOCTOU) */
			PGPROC *proc;
			int target_pid;
			int target_backendid;

			if (target_procno >= all_proc_count) {
				cluster_grd_inc_bast_stale_drop();
				continue;
			}
			proc = GetPGProcByNumber(target_procno);
			target_pid = proc->pid;
			target_backendid = proc->backendId;
			if (!cluster_grd_bast_local_deliver_ok(
					target_procno, (int)all_proc_count, holders[i].holder.cluster_epoch,
					cluster_epoch_get_current(), target_pid, target_backendid)) {
				cluster_grd_inc_bast_stale_drop();
				continue;
			}
			if (SendProcSignal(target_pid, PROCSIG_CLUSTER_GES_BAST, (BackendId)target_backendid)
				== 0)
				cluster_grd_inc_bast_sent();
			else
				cluster_grd_inc_bast_stale_drop();
		} else {
			GesRequestPayload bast;

			memset(&bast, 0, sizeof(bast));
			bast.opcode = GES_REQ_OPCODE_BAST;
			bast.lockmode = (uint32)requested_mode;
			bast.holder_node_id = (uint32)holders[i].holder.node_id;
			bast.holder_procno = holders[i].holder.procno;
			bast.holder_cluster_epoch_lo = (uint32)(holders[i].holder.cluster_epoch & 0xffffffffu);
			bast.holder_cluster_epoch_hi = (uint32)(holders[i].holder.cluster_epoch >> 32);
			bast.holder_request_id_lo = (uint32)(holders[i].holder.request_id & 0xffffffffu);
			bast.holder_request_id_hi = (uint32)(holders[i].holder.request_id >> 32);
			memcpy(bast.resid, resid, sizeof(bast.resid));

			if (cluster_grd_outbound_enqueue_backend_request((uint32)holder_node, &bast,
															 sizeof(bast)))
				cluster_grd_inc_bast_sent();
		}
	}
}


/* ============================================================
 * spec-2.24 D4 — cross-node victim cancel sender (HC23/HC24).
 *
 *	Reuses spec-2.17 GES_REQ_OPCODE_CANCEL_PENDING=7 enum + GesRequestPayload
 *	GesRequestPayload (holder_id 4-tuple carries victim target identity).
 *	Routes through CLUSTER_GRD_OUTBOUND_LMD_CANCEL origin — reserved
 *	pool + cleanup dirty-list nofail path;NOT silent-fail backend_
 *	request path (loss → deadlock not resolved).
 * ============================================================ */
void
cluster_ges_send_cancel_pending(int32 victim_node_id,
								const struct ClusterGrdHolderId *victim_target, uint64 wait_seq,
								uint64 cancel_id)
{
	GesRequestPayload payload;

	if (victim_target == NULL || victim_node_id < 0)
		return;

	memset(&payload, 0, sizeof(payload));
	payload.opcode = GES_REQ_OPCODE_CANCEL_PENDING;
	payload.lockmode = 0; /* not used for CANCEL */
	payload.holder_node_id = (uint32)victim_target->node_id;
	payload.holder_procno = victim_target->procno;
	payload.holder_cluster_epoch_lo = (uint32)(victim_target->cluster_epoch & 0xffffffffu);
	payload.holder_cluster_epoch_hi = (uint32)(victim_target->cluster_epoch >> 32);
	payload.holder_request_id_lo = (uint32)(victim_target->request_id & 0xffffffffu);
	payload.holder_request_id_hi = (uint32)(victim_target->request_id >> 32);
	/* spec-5.8 D1e — echo the victim's wait_seq so its node's D5 revalidate can
	 * ABA-match it against the live D1d wait-state. */
	payload.wait_seq = wait_seq;
	/* spec-5.9 D5 — CANCEL_PENDING does not use resid (it targets a holder
	 * 4-tuple, not a resource), so pack the coordinator's cancel_id into the
	 * unused resid[0..1] for the victim node to echo back in the CANCEL_ACK (no
	 * payload growth, no extra catversion). */
	payload.resid[0] = (uint32)(cancel_id & 0xffffffffu);
	payload.resid[1] = (uint32)(cancel_id >> 32);

	cluster_grd_outbound_enqueue_lmd_cancel((uint32)victim_node_id, &payload, sizeof(payload));
	cluster_lmd_cross_node_victim_cancel_sent_count_inc(1);
}


/* ============================================================
 * spec-5.9 D4 — CANCEL_WAIT sender (remote-master waiter dequeue).
 *
 *	A deadlock victim whose resource master is a REMOTE node tells that master
 *	to remove its queued waiter / convert by exact identity + wait_seq.  Routes
 *	through the reliable CLUSTER_GRD_OUTBOUND_LMD_CANCEL origin (loss => a leaked
 *	master-side WFG edge, so it must not silently drop).  The 64B payload fits
 *	the 72B outbound ring slot.  Local-master victims call
 *	cluster_grd_cancel_waiter_by_id_seq / _convert_by_id directly instead.
 * ============================================================ */
void
cluster_ges_send_cancel_wait(int32 master_node_id, const ClusterResId *resid,
							 const struct ClusterGrdHolderId *waiter, uint64 wait_seq,
							 uint64 cancel_id, uint8 kind)
{
	GesCancelWaitPayload payload;

	if (resid == NULL || waiter == NULL || master_node_id < 0)
		return;

	memset(&payload, 0, sizeof(payload));
	payload.opcode = GES_REQ_OPCODE_CANCEL_WAIT;
	payload.kind = kind;
	payload.waiter_node_id = (uint32)waiter->node_id;
	payload.waiter_procno = waiter->procno;
	payload.waiter_cluster_epoch = waiter->cluster_epoch;
	payload.waiter_request_id = waiter->request_id;
	payload.wait_seq = wait_seq;
	payload.cancel_id = cancel_id;
	memcpy(payload.resid, resid, sizeof(payload.resid));

	cluster_grd_outbound_enqueue_lmd_cancel((uint32)master_node_id, &payload, sizeof(payload));
}


/* ============================================================
 * spec-5.9 D5 — CANCEL_ACK sender (victim node -> coordinator).
 *
 *	Reports the outcome of a cross-node cancel so the coordinator's pending-
 *	cancel table can react (clear / retransmit / escalate) instead of waiting
 *	out a timeout.  Reliable outbound origin (a lost ACK only costs the
 *	coordinator one timeout + retransmit, never a wrong cancel).  48B payload.
 * ============================================================ */
void
cluster_ges_send_cancel_ack(int32 coordinator_node_id, const struct ClusterGrdHolderId *victim,
							uint64 wait_seq, uint64 cancel_id, uint8 ack_status)
{
	GesCancelAckPayload payload;

	if (victim == NULL || coordinator_node_id < 0)
		return;

	memset(&payload, 0, sizeof(payload));
	payload.opcode = GES_REQ_OPCODE_CANCEL_ACK;
	payload.ack_status = ack_status;
	payload.victim_node_id = (uint32)victim->node_id;
	payload.victim_procno = victim->procno;
	payload.victim_cluster_epoch = victim->cluster_epoch;
	payload.victim_request_id = victim->request_id;
	payload.wait_seq = wait_seq;
	payload.cancel_id = cancel_id;

	cluster_grd_outbound_enqueue_lmd_cancel((uint32)coordinator_node_id, &payload, sizeof(payload));
}


/* ============================================================
 * spec-2.22 D6 — DEADLOCK_PROBE handler scaffold.
 *
 *	Coordinator (lowest active node_id LMD) broadcasts a PROBE;each
 *	probed node's LMD handler runs this body to snapshot its own graph
 *	and prepare a REPORT.  Production send (cluster_ges_send) wired in
 *	spec-2.23 BAST 配套;本 spec ships handler + payload format only.
 *
 *	HC15 read-only:  this handler MUST NOT mutate remote state.  Only
 *	snapshot the local graph via cluster_lmd_graph_snapshot_copy().
 * ============================================================ */

int
cluster_ges_deadlock_probe_handler(const GesDeadlockProbePayload *probe, void *out_buf,
								   Size *inout_buflen)
{
	GesDeadlockReportHeader *hdr;
	Size header_size = sizeof(GesDeadlockReportHeader);
	Size edges_size;
	int max_edges;
	int n_copied;
	uint64 gen_at_snapshot;
	ClusterLmdWaitEdge *edges_dst;

	if (probe == NULL || out_buf == NULL || inout_buflen == NULL)
		return -1;
	if (probe->opcode != GES_REQ_OPCODE_DEADLOCK_PROBE)
		return -2;
	if (*inout_buflen < header_size)
		return -3; /* not enough room for even a zero-edge REPORT */

	pgstat_report_wait_start(PG_WAIT_EXTENSION | WAIT_EVENT_CLUSTER_LMD_PROBE);

	max_edges = (int)((*inout_buflen - header_size) / sizeof(ClusterLmdWaitEdge));
	if (max_edges < 0)
		max_edges = 0;

	hdr = (GesDeadlockReportHeader *)out_buf;
	memset(hdr, 0, sizeof(*hdr));
	hdr->opcode = GES_REQ_OPCODE_DEADLOCK_REPORT;
	hdr->responding_node_id = (uint32)cluster_node_id;
	hdr->probe_id = probe->probe_id;
	hdr->lmd_ready_state = (uint32)cluster_lmd_is_ready();

	edges_dst = (ClusterLmdWaitEdge *)((char *)out_buf + header_size);
	n_copied = cluster_lmd_graph_snapshot_copy(edges_dst, max_edges, &gen_at_snapshot);
	hdr->nedges = (uint32)n_copied;
	hdr->graph_generation = gen_at_snapshot;

	edges_size = (Size)n_copied * sizeof(ClusterLmdWaitEdge);
	*inout_buflen = header_size + edges_size;

	pgstat_report_wait_end();
	return 0;
}

/*
 * spec-2.25 Step 1 D6 — native-lock probe handler skeleton entries.
 *
 *	Step 1 wires the early opcode dispatch path in cluster_ges_request_handler
 *	(NATIVE_LOCK_PROBE = 9, NATIVE_LOCK_PROBE_REPLY = 10).  HC33 dual-source /
 *	epoch / quorum validation has already passed when these handlers are
 *	invoked.
 *
 *	Body activation (Step 6 D5):
 *	  - request handler:  invoke cluster_native_lock_probe_local() via D8
 *	    lock.c internal helper to scan node-local shared PG lock state for
 *	    conflict on (locktag, lockmode);  build GesNativeLockProbeReplyPayload
 *	    with status CLEAR/HOLDER_CONFLICT/WAITER_CONFLICT;  enqueue reply via
 *	    D7 cluster_grd_outbound_enqueue_lms_native_probe (origin = 5).
 *	  - reply handler:  call cluster_lms_native_probe_recv_reply(slot_idx,
 *	    sender_node_id, status);  HC36 stale-reply drop applied at collector.
 *
 *	Step 1 skeleton mirrors spec-2.17 CANCEL_PENDING bring-up pattern:
 *	dispatch wired + handler counter-stub only;  full body activation moved
 *	to dedicated step (Step 6 D5).
 */
void
cluster_ges_handle_native_lock_probe_request(const ClusterICEnvelope *env,
											 const GesNativeLockProbePayload *probe)
{
	LOCKTAG probe_tag;
	ClusterGrdHolderId remote_requester;
	ClusterNativeLockProbeReply status;
	GesNativeLockProbeReplyPayload reply;

	Assert(env != NULL);
	Assert(probe != NULL);

	/*
	 * spec-2.25 Step 6 D5 — peer-side probe execution.
	 *
	 *	1. Deserialize LOCKTAG from wire bytes.
	 *	2. Build the ORIGINAL requester identity for HC32a exclude_holder from
	 *	   the probe payload (spec-5.3 fix).  The requester is NOT necessarily on
	 *	   env->source_node_id (that is the LMS master/sender);  when the
	 *	   requester is a NON-master peer, THIS node may host it, so the
	 *	   exclude must use the requester's real (node_id, procno) to skip its
	 *	   own holder — otherwise the requester self-conflicts (fatal to a
	 *	   convert whose old lock conflicts with the upgrade).
	 *	3. Run cluster_native_lock_probe_local under partition lock (HC30
	 *	   子条 5 handled by D8 helper internally).
	 *	4. Emit reply via cluster_grd_outbound_enqueue_lms_native_probe
	 *	   (origin = 5, nofail per L141 family).
	 */
	memcpy(&probe_tag, probe->locktag_bytes, sizeof(LOCKTAG));

	memset(&remote_requester, 0, sizeof(remote_requester));
	remote_requester.node_id = probe->requester_node_id;
	remote_requester.procno = probe->requester_procno;
	/* epoch / request_id are not used by the local-scan self-exclusion (it
	 * matches (node_id, procno) only — see cluster_native_lock_probe_pg_state). */

	status
		= cluster_native_lock_probe_local(&probe_tag, (LOCKMODE)probe->lockmode, &remote_requester);

	memset(&reply, 0, sizeof(reply));
	reply.opcode = GES_REQ_OPCODE_NATIVE_LOCK_PROBE_REPLY;
	reply.status = (uint32)status;
	reply.probe_id = probe->probe_id;
	reply.sender_node_id = (uint32)cluster_node_id;

	cluster_grd_outbound_enqueue_lms_native_probe(env->source_node_id, &reply,
												  (uint16)sizeof(reply));
}

void
cluster_ges_handle_native_lock_probe_reply(const ClusterICEnvelope *env,
										   const GesNativeLockProbeReplyPayload *reply)
{
	ClusterNativeLockProbeReply status;

	Assert(env != NULL);
	Assert(reply != NULL);

	/*
	 * spec-2.25 Step 6 D5 — LMS-side reply consumption.
	 *
	 *	HC33 dual-source validation already passed in cluster_ges_request_handler
	 *	(envelope source == reply.sender_node_id).  Forward to collector,
	 *	which applies HC36 stale-reply drop via probe_id epoch + expected
	 *	bitmap match.  Collector wakes any LMS waiter via cv broadcast.
	 */
	status = (ClusterNativeLockProbeReply)reply->status;
	if (status != CLUSTER_NATIVE_LOCK_PROBE_CLEAR
		&& status != CLUSTER_NATIVE_LOCK_PROBE_WAITER_CONFLICT
		&& status != CLUSTER_NATIVE_LOCK_PROBE_HOLDER_CONFLICT) {
		cluster_grd_inc_ges_inbound_validation_fail();
		return;
	}

	cluster_lms_native_probe_recv_reply(reply->probe_id, (int32)reply->sender_node_id, status);
}

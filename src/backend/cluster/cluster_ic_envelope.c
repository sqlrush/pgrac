/*-------------------------------------------------------------------------
 *
 * cluster_ic_envelope.c
 *	  pgrac cluster IC envelope ABI implementation (spec-2.3 D2).
 *
 *	  Implements:
 *	    - cluster_ic_envelope_build      (fill fields + compute CRC)
 *	    - cluster_ic_envelope_verify     (6-step inbound path)
 *	    - cluster_ic_envelope_compute_crc (helper; tests + build/verify)
 *
 *	  Plus 4 StaticAssertDecl that lock the wire ABI:
 *	    sizeof(ClusterICEnvelope)             == 36
 *	    offsetof(ClusterICEnvelope, epoch)    == 12
 *	    offsetof(ClusterICEnvelope, scn)      == 20
 *	    offsetof(ClusterICEnvelope, payload_length) == 28
 *
 *	  Spec authority: pgrac:specs/spec-2.3-envelope-abi-ratify-
 *	  transport-agnostic-api.md frozen v0.2 (2026-05-07; user
 *	  approve Q1-Q14 + 4 hard 修订).
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_ic_envelope.c
 *
 * NOTES
 *	  pgrac-original file.  Built only in --enable-cluster mode
 *	  (USE_PGRAC_CLUSTER); function bodies are gated.  The
 *	  ClusterICEnvelope struct in cluster_ic_envelope.h is frontend-
 *	  safe so other diagnostic tools can parse wire bytes even on
 *	  --disable-cluster builds.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER

#include <string.h>

#include "port/pg_crc32c.h"

#include "cluster/cluster_conf.h"  /* cluster_conf_lookup_node (F2 L69) */
#include "cluster/cluster_epoch.h" /* cluster_epoch_get_current (spec-2.4 D1) */
#include "cluster/cluster_ic_envelope.h"
#include "cluster/cluster_ic_tier1.h"	   /* peer_stats counters (spec-2.4 D10) */
#include "cluster/cluster_scn.h"		   /* cluster_scn_observe / current (spec-2.4 D4) */
#include "cluster/cluster_touched_peers.h" /* spec-5.14 D2 class 3 */


/* ============================================================
 * Wire ABI lock (spec-2.0 §4 frozen + spec-2.3 §1.4 invariant 1).
 * Compile-time fail if any field reorders.
 * ============================================================ */

StaticAssertDecl(sizeof(ClusterICEnvelope) == PGRAC_IC_ENVELOPE_BYTES,
				 "ClusterICEnvelope must be exactly 36 bytes (spec-2.0 §4 frozen)");
StaticAssertDecl(offsetof(ClusterICEnvelope, epoch) == 12,
				 "ClusterICEnvelope.epoch offset frozen at 12");
StaticAssertDecl(offsetof(ClusterICEnvelope, scn) == 20,
				 "ClusterICEnvelope.scn offset frozen at 20");
StaticAssertDecl(offsetof(ClusterICEnvelope, payload_length) == 28,
				 "ClusterICEnvelope.payload_length offset frozen at 28");


/* ============================================================
 * Public API.
 * ============================================================ */

static uint32
envelope_compute_crc_two_part(const ClusterICEnvelope *env, const void *part1, uint32 part1_len,
							  const void *part2, uint32 part2_len)
{
	pg_crc32c crc;
	const uint8 *env_bytes = (const uint8 *)env;
	const size_t crc_offset = offsetof(ClusterICEnvelope, payload_crc32c);

	Assert(env != NULL);

	/*
	 * CRC coverage = envelope[0..32] (the 32 bytes preceding the
	 * payload_crc32c field at offset 32) + part1[0..part1_len] +
	 * part2[0..part2_len].
	 *
	 * Per spec-2.3 §3.3 + Q3 boundary clarification: even with
	 * payload_length == 0, the envelope header has multi-byte content
	 * (magic alone is 2 nonzero bytes), so the resulting CRC is
	 * effectively never zero -- "mandatory non-zero" from spec-2.0 §4
	 * is a wire-correctness invariant, not a value-of-CRC constraint.
	 */
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, env_bytes, crc_offset);
	if (part1_len > 0 && part1 != NULL)
		COMP_CRC32C(crc, part1, part1_len);
	if (part2_len > 0 && part2 != NULL)
		COMP_CRC32C(crc, part2, part2_len);
	FIN_CRC32C(crc);

	return (uint32)crc;
}

uint32
cluster_ic_envelope_compute_crc(const ClusterICEnvelope *env, const void *payload)
{
	Assert(env != NULL);
	return envelope_compute_crc_two_part(env, payload, env->payload_length, NULL, 0);
}

bool
cluster_ic_envelope_build(ClusterICEnvelope *out_env, uint8 msg_type, uint32 source_node_id,
						  uint32 dest_node_id, const void *payload, uint32 payload_length)
{
	if (out_env == NULL)
		return false;
	if (payload_length > PGRAC_IC_PAYLOAD_MAX)
		return false; /* outbound caller ereport ERROR per §3.5b */

	/*
	 * spec-2.3 hardening v1.0.1 F3 (L70 contract-API-NULL-payload):
	 * payload_length > 0 with a NULL payload buffer is a contract
	 * violation -- the CRC would silently cover only the envelope
	 * header, which lets a malicious peer forge a frame whose
	 * CRC matches but whose body never existed.  Reject at build.
	 */
	if (payload_length > 0 && payload == NULL)
		return false;

	out_env->magic = PGRAC_IC_ENVELOPE_MAGIC;
	out_env->version = PGRAC_IC_ENVELOPE_VERSION_V1;
	out_env->msg_type = msg_type;
	out_env->source_node_id = source_node_id;
	out_env->dest_node_id = dest_node_id;
	/*
	 * spec-2.4 D4: build now stamps current local epoch + SCN snapshot
	 * (was 0 / 0 in spec-2.3 Q12).  spec-2.4 期 epoch always 0 (spec-
	 * 2.29 reconfig is the first bump);scn is whatever cluster_scn
	 * currently shows -- spec-2.10 walwriter真激活 makes this advance
	 * meaningfully.
	 */
	out_env->epoch = cluster_epoch_get_current();
	out_env->scn = (uint64)cluster_scn_current();
	out_env->payload_length = payload_length;
	out_env->payload_crc32c = 0; /* placeholder; computed below */

	/*
	 * CRC compute MUST come AFTER all other fields are set, and AFTER
	 * payload_crc32c is zeroed -- coverage = env[0..32] (excluding
	 * crc field at offset 32) + payload.  compute_crc only walks the
	 * 32 bytes preceding the crc field, so the placeholder zero in
	 * payload_crc32c doesn't pollute the result.
	 */
	out_env->payload_crc32c = cluster_ic_envelope_compute_crc(out_env, payload);

	return true;
}

ClusterICEnvelopeVerifyResult
cluster_ic_envelope_verify_two_part(const ClusterICEnvelope *env, const void *part1,
									uint32 part1_len, const void *part2, uint32 part2_len,
									uint32 self_node_id, int32 peer_id, bool *out_crc_failed)
{
	if (out_crc_failed != NULL)
		*out_crc_failed = false;

	if (env == NULL)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;

	/* Step 1: magic */
	if (env->magic != PGRAC_IC_ENVELOPE_MAGIC)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;

	/* Step 2: version (anti-mixed-wire defense layer 1, spec-2.3 §3.7) */
	if (env->version != PGRAC_IC_ENVELOPE_VERSION_V1)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;

	/*
	 * Step 3: source_node_id sanity.  spec-2.3 v1.0.1 F2 (L69) +
	 * peer_id binding + ClusterConf scan.
	 */
	if (env->source_node_id == PGRAC_IC_BROADCAST)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
	if (peer_id >= 0 && (int32)env->source_node_id != peer_id)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
	if (cluster_conf_lookup_node((int32)env->source_node_id) == NULL)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;

	/* Step 4: dest = self OR broadcast */
	if (env->dest_node_id != self_node_id && env->dest_node_id != PGRAC_IC_BROADCAST)
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;

	/* Step 5: payload_length + buf-NULL contract (spec-2.3 v1.0.1 F3 L70). */
	{
		uint64 total_len = (uint64)part1_len + (uint64)part2_len;

		if (env->payload_length > PGRAC_IC_PAYLOAD_MAX || total_len > PGRAC_IC_PAYLOAD_MAX)
			return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
		if (env->payload_length != (uint32)total_len)
			return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
		if ((part1_len > 0 && part1 == NULL) || (part2_len > 0 && part2 == NULL))
			return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
	}

	/* Step 6: CRC. */
	if (env->payload_crc32c
		!= envelope_compute_crc_two_part(env, part1, part1_len, part2, part2_len)) {
		if (out_crc_failed != NULL)
			*out_crc_failed = true;
		return CLUSTER_IC_ENVELOPE_PEER_FAILURE;
	}

	/*
	 * Step 7: spec-2.4 D4 epoch enforce.  Stale epoch = DROP_NO_CLOSE
	 * (spec-2.4 hardening v1.0.1 F4 / L75 verify-tri-state-return).
	 * Per spec-2.0 §3.2 Invariant 2 + envelope.c original intent
	 * "peer NOT closed":pre-reconfig in-flight + replay frames are
	 * benign for the peer's transport health -- LMON should NOT
	 * close the peer on stale epoch.  Caller switches on enum to
	 * distinguish from PEER_FAILURE.
	 */
	/*
	 * spec-2.29 D20 + F10:  controlled max-merge observe.
	 *
	 *	v0.1 envelope verify was strict-equality drop: env_epoch != my_epoch →
	 *	DROP_NO_CLOSE.  This blocked Lamport piggyback convergence after
	 *	coordinator bumped epoch on the other node — both sides would drop
	 *	each other's frames forever.  v0.3 spec-2.29 D20 amend: tri-branch.
	 *
	 *	  env_epoch == my_epoch:                 OK (unchanged hot path)
	 *	  env_epoch >  my_epoch, delta <= MAX:   observe_remote + OK
	 *	  env_epoch >  my_epoch, delta >  MAX:   DROP_NO_CLOSE + spoof bump
	 *	  env_epoch <  my_epoch:                 DROP_NO_CLOSE + stale bump
	 *
	 *	I9 invariant:  observe_remote runs ONLY after this point in the
	 *	verify body, AFTER CRC + auth + source_node_id checks have
	 *	passed (steps 1-6 above).  Hostile / spoofed / corrupted frames
	 *	cannot reach observe — they return earlier with PEER_FAILURE or
	 *	DROP_NO_CLOSE.
	 */
	{
		uint64 my_epoch = cluster_epoch_get_current();
		uint64 env_epoch;

		memcpy(&env_epoch, &env->epoch, sizeof(uint64)); /* L34 unaligned */

		if (env_epoch == my_epoch) {
			/* common case — match, hot path OK */
		} else if (env_epoch > my_epoch) {
			uint64 delta = env_epoch - my_epoch;

			if (delta > CLUSTER_EPOCH_OBSERVE_MAX_JUMP) {
				/* R11: hostile-spoof defense — peer claims epoch
				 * unreasonably far ahead.  Drop frame, bump counter,
				 * do NOT close peer (still legitimate transport;
				 * underlying CSSD deadband will fire DEAD if peer is
				 * actually bad). */
				cluster_ic_tier1_bump_unreasonable_epoch_jump((int32)env->source_node_id);
				ereport(LOG, (errcode(ERRCODE_CLUSTER_IC_STALE_EPOCH_DROP),
							  errmsg("cluster_ic dropped envelope from node %u: "
									 "unreasonable epoch jump " UINT64_FORMAT " -> " UINT64_FORMAT
									 " (delta " UINT64_FORMAT " > MAX_JUMP %u)",
									 env->source_node_id, my_epoch, env_epoch, delta,
									 (unsigned)CLUSTER_EPOCH_OBSERVE_MAX_JUMP),
							  errdetail("spec-2.29 R11 hostile-spoof defense -- "
										"peer NOT closed.")));
				return CLUSTER_IC_ENVELOPE_DROP_NO_CLOSE;
			}

			/* Bounded advance: CAS-loop my_epoch up to env_epoch.
			 * cluster_epoch_observe_remote returns false if a concurrent
			 * observer raced ahead — still a successful observe from this
			 * frame's POV, so we count + fall through OK. */
			if (cluster_epoch_observe_remote(env_epoch))
				cluster_ic_tier1_bump_epoch_observe_advance((int32)env->source_node_id);
			/* fall through OK */
		} else {
			/* env_epoch < my_epoch:  stale frame (pre-reconfig in-flight
			 * or replay).  Original spec-2.4 stale drop behavior. */
			cluster_ic_tier1_bump_stale_epoch_drop((int32)env->source_node_id);
			ereport(LOG, (errcode(ERRCODE_CLUSTER_IC_STALE_EPOCH_DROP),
						  errmsg("cluster_ic dropped envelope from node %u: "
								 "stale epoch " UINT64_FORMAT " < current " UINT64_FORMAT,
								 env->source_node_id, env_epoch, my_epoch),
						  errdetail("spec-2.4 Invariant 2 enforce -- pre-reconfig "
									"or replay frame;peer NOT closed.")));
			return CLUSTER_IC_ENVELOPE_DROP_NO_CLOSE;
		}
	}

	return CLUSTER_IC_ENVELOPE_OK;
}

ClusterICEnvelopeVerifyResult
cluster_ic_envelope_verify(const ClusterICEnvelope *env, const void *payload, uint32 payload_len,
						   uint32 self_node_id, int32 peer_id)
{
	return cluster_ic_envelope_verify_two_part(env, payload, payload_len, NULL, 0, self_node_id,
											   peer_id, NULL);
}

/*
 * spec-2.4 §2.7 Q2 修订: Lamport SCN piggyback observe.
 *
 * STATEFUL effect.  Caller MUST have called cluster_ic_envelope_verify
 * AND received true return BEFORE calling this function.  Calling
 * observe on a not-yet-verified envelope is a contract violation:
 * forged / spoofed / stale-epoch frames must NEVER reach observe
 * (otherwise hostile peer can spoof local SCN advance via a frame
 * with future env.scn but bad CRC).
 *
 * Effects:
 *   - cluster_scn_observe(env->scn) -- Lamport `>=` advance per L21
 *   - peer_stats[source_node_id].lamport_observe_advance_count++ if
 *     SCN actually advanced
 *
 * Returns true iff local SCN advanced, false on no-op (env_scn == 0
 * or <= current).
 */
bool
cluster_ic_envelope_observe_scn(const ClusterICEnvelope *env, int32 source_node_id)
{
	uint64 env_scn;
	SCN before, after;

	if (env == NULL)
		return false;

	memcpy(&env_scn, &env->scn, sizeof(uint64)); /* L34 */
	if (env_scn == 0)
		return false;

	before = cluster_scn_current();
	cluster_scn_observe((SCN)env_scn);
	after = cluster_scn_current();

	if (after > before) {
		cluster_ic_tier1_bump_lamport_advance(source_node_id);
		/* spec-5.14 D2 class 3: our SCN clock advanced from this peer's
		 * observe — record the cross-node SCN dependency (conservative belt;
		 * usually runs in LMON, where the stamp is inert and harmless). */
		cluster_touched_peers_stamp(source_node_id, CLUSTER_TOUCH_SCN);
		return true;
	}
	return false;
}

/*
 * spec-2.4 §2.7 Q2 修订: LMON-facing wrapper.
 *
 * Calls verify() then observe_scn() in the correct order.  Returns
 * true iff verify pass (and observe_scn was invoked).  Verify reject
 * means observe_scn is NOT called -- contract preserved.
 *
 * Tier1 recv heartbeat drain + future spec-2.4 chunked dispatch use
 * this wrapper.  Lower-level callers (mock / dry-run / unit-test)
 * call verify() alone to avoid SCN pollution.
 */
ClusterICEnvelopeVerifyResult
cluster_ic_envelope_accept_and_observe(const ClusterICEnvelope *env, const void *payload,
									   uint32 payload_len, uint32 self_node_id, int32 peer_id)
{
	ClusterICEnvelopeVerifyResult rc;

	rc = cluster_ic_envelope_verify(env, payload, payload_len, self_node_id, peer_id);
	if (rc != CLUSTER_IC_ENVELOPE_OK)
		return rc; /* DROP_NO_CLOSE or PEER_FAILURE -- observe NOT called */
	cluster_ic_envelope_observe_scn(env, (int32)env->source_node_id);
	return CLUSTER_IC_ENVELOPE_OK;
}

#endif /* USE_PGRAC_CLUSTER */

/*-------------------------------------------------------------------------
 *
 * cluster_cf_phase2.h
 *	  Cross-node storage rename-contract verification (spec-5.6 Phase-2).
 *
 *	  The shared pg_control authority is written with durable_rename; that
 *	  is torn-safe for a same-node reader, but a peer only sees the new
 *	  image if the shared storage provides cross-node close-to-open /
 *	  metadata visibility for renames (L368: non-buffer-managed shared-file
 *	  coherence is a hard property, not a given).  Phase-2 PROVES that
 *	  property at bring-up via an exact nonce+ack rendezvous conducted
 *	  through the shared storage itself (the most direct test of the
 *	  property the authority depends on -- not the interconnect):
 *
 *	    1. each node writes probe.<self> = {fresh nonce} with the same
 *	       write-tmp + fsync + durable_rename + dir-fsync the authority uses;
 *	    2. each responder reads probe.<owner> and writes the responder-scoped
 *	       ack.<owner>.<responder>.<nonce>;
 *	    3. the owner accepts only the selected peer's exact tuple, proving
 *	       that peer saw this node's write and this node sees its write back.
 *
 *	  When both directions verify, the node persists CROSSNODE_VERIFIED
 *	  (bound to the storage uuid) so the multi-node bootstrap gate
 *	  may proceed.  On timeout (no peer, or storage that does not give
 *	  cross-node rename visibility) it returns false and the gate fails
 *	  closed.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_cf_phase2.h
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  Spec: spec-5.6-cf-enqueue-shared-controlfile-authority.md
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_CF_PHASE2_H
#define CLUSTER_CF_PHASE2_H

#include "port/pg_crc32c.h"

/* Subdirectory under the shared global/ dir holding the probe/ack files. */
#define CLUSTER_CF_PHASE2_DIR "global/pgrac_cf_p2"

typedef enum ClusterCfPhase2Kind {
	CLUSTER_CF_P2_PROBE = 1,
	CLUSTER_CF_P2_ACK = 2
} ClusterCfPhase2Kind;

/* Ephemeral shared-storage format; V1 records are intentionally rejected. */
typedef struct ClusterCfPhase2RecordV2 {
	uint32 magic;
	uint16 version;
	uint8 kind;
	uint8 reserved;
	int32 probe_owner_node;
	int32 responder_node; /* CLUSTER_CF_P2_PROBE uses -1 */
	uint64 probe_nonce;
	pg_crc32c crc; /* over [0, offsetof(crc)) */
} ClusterCfPhase2RecordV2;

/*
 * Single-step I/O primitives (exposed for unit testing both roles in one
 * process against a temp shared dir; the real cross-node proof is the 2-node
 * TAP).  All writes are torn-safe (tmp + fsync + durable_rename + dir-fsync);
 * all reads return false when the file is absent/short/CRC-bad.
 */
extern bool cluster_cf_phase2_write_probe(const char *shared_dir, int probe_owner,
										  uint64 probe_nonce);
extern bool cluster_cf_phase2_read_probe(const char *shared_dir, int probe_owner,
										 ClusterCfPhase2RecordV2 *out);
extern bool cluster_cf_phase2_write_ack(const char *shared_dir, int probe_owner, int responder,
										uint64 probe_nonce);
extern bool cluster_cf_phase2_read_exact_ack(const char *shared_dir, int probe_owner,
											 int expected_responder, uint64 expected_nonce);

/*
 * Steady-state probe responder (spec-5.6a): acks any configured peer's
 * fresh probe so a node crash-restarting into a live cluster can complete
 * its bootstrap rendezvous.  Called from the CSSD heartbeat cadence; no-op
 * unless the shared authority is on and the cluster is multi-node.
 */
extern void cluster_cf_phase2_respond_tick(void);

/*
 * cluster_cf_phase2_rendezvous -- run the exact nonce+ack handshake from
 * this node against `peer_id` over `shared_dir`, bounded by timeout_ms.
 * Returns true iff the selected peer's exact ack proves both storage
 * directions and its current responder execution.  Does not
 * persist anything and does not ereport; the caller persists the contract and
 * decides the fail-closed action.  `nonce` is a caller-supplied fresh nonce
 * (so the loop body stays free of randomness for deterministic resume).
 */
extern bool cluster_cf_phase2_rendezvous(const char *shared_dir, int self_id, int peer_id,
										 uint64 nonce, int timeout_ms);

/* Minimum Phase-2 cross-node storage rename rendezvous timeout (ms).
 * Preserves the default 30-second staggered-start tolerance when
 * cluster.cssd_heartbeat_interval_ms is at or below 10000 ms. */
#define CLUSTER_CF_PHASE2_TIMEOUT_MIN_MS 30000
/* Heartbeat multiplier so a late starter spans >= 3 CSSD respond ticks. */
#define CLUSTER_CF_PHASE2_HEARTBEAT_MULTIPLIER 3

/*
 * cluster_cf_phase2_rendezvous_timeout_ms -- compute the bounded timeout (ms)
 * for Phase-2 cross-node storage rename verification from the effective CSSD
 * heartbeat interval.  Pure function; decoupled from
 * cluster.cf_enqueue_timeout_ms.
 */
extern int cluster_cf_phase2_rendezvous_timeout_ms(int cssd_heartbeat_interval_ms);

/*
 * cluster_cf_phase2_verify_or_fail -- backend entry called before the
 * bootstrap role gate or shared-config mount wait when this is a multi-node
 * cluster.  Runs a fresh nonce+ack rendezvous bounded by
 * cluster_cf_phase2_rendezvous_timeout_ms(cluster_cssd_heartbeat_interval_ms)
 * and on success persists CROSSNODE_VERIFIED for this node (bound to the
 * storage uuid).  A no-op when the authority is off or the cluster is
 * single-node.  Never throws: on timeout or early-exit failure it logs a
 * WARNING and leaves the contract unverified so downstream startup gates fail
 * closed with an explicit error.
 */
extern void cluster_cf_phase2_verify_or_fail(const char *pgdata);

/*
 * cluster_cf_phase2_peer_verified -- did this bootstrap's Phase-2 rendezvous
 * prove a peer ALIVE and the shared storage cross-node verified?  The
 * multi-node bootstrap role gate uses this (NOT CSSD, which is not yet spawned
 * during StartupXLOG -- it is a phase-4 / post-PM_RUN aux process) to authorize
 * the JOIN_READONLY role.  It is strictly a peer-ALIVE proof, never a
 * sole-liveness proof: a dead-peer survivor cannot use it to take owner
 * authority and write the shared control file -- with no live peer the
 * bootstrap fails closed (no owner-write path during recovery yet).
 * Spec: spec-5.6-cf-enqueue-shared-controlfile-authority.md
 */
extern bool cluster_cf_phase2_peer_verified(void);

#endif /* CLUSTER_CF_PHASE2_H */

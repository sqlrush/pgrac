/*-------------------------------------------------------------------------
 *
 * cluster_wait_probe.h
 *	  Resource-X wait and reservation probe interface.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_wait_probe.h
 *
 * NOTES
 *	  Process-local observations. No field in this file belongs to a wire
 *	  or shared record.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_WAIT_PROBE_H
#define CLUSTER_WAIT_PROBE_H

#include "storage/buf_internals.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_pcm_decision.h"

typedef enum ClusterWaitProbeEvent {
	CLPROBE_FIRST = 1,
	CLPROBE_CHANGED = 2,
	CLPROBE_PERIODIC = 4,
	CLPROBE_STALL = 8
} ClusterWaitProbeEvent;

typedef struct ClusterWaitProbeCadence {
	uint64 count, first, last_report, next_stall;
	int reason;
} ClusterWaitProbeCadence;

static inline unsigned
cluster_wait_probe_due(ClusterWaitProbeCadence *c, uint64 now, int reason)
{
	unsigned events = 0;

	if (c->count++ == 0) {
		c->first = now;
		c->next_stall = now + UINT64_C(3000000);
		events = CLPROBE_FIRST;
	} else if (c->reason != reason)
		events = CLPROBE_CHANGED;
	else if (now - c->last_report >= UINT64_C(5000000))
		events = CLPROBE_PERIODIC;
	if (now >= c->next_stall) {
		events |= CLPROBE_STALL;
		c->next_stall = now + UINT64_C(30000000);
	}
	if (events)
		c->last_report = now;
	c->reason = reason;
	return events;
}

typedef enum ResourceXResidentPiEvent {
	RESOURCE_X_RESIDENT_PI_EVENT_NONE,
	RESOURCE_X_RESIDENT_PI_SETTLEMENT,
	RESOURCE_X_RESIDENT_PI_ACK
} ResourceXResidentPiEvent;

typedef struct ClusterWaitProbeReason {
	int id;
	const char *field;
	uint64 actual, expected;
	bool pi_known;
	uint32 pi_refs, transport_refs;
	uint64 pi_revision;
	ClusterPcmDecisionKind decision;
	ResourceXApplyResult result;
	const char *owner, *event;
	uint64 owner_generation;
	ResourceXResidentPiEvent resident_event;
} ClusterWaitProbeReason;

/* Cumulative counts belong to the producer process. An unclassified legacy
 * observation has kind NONE; it must never be interpreted as a refusal. */
typedef struct ClusterWaitProbeTotal {
	int site;
	uint64 counts[CLUSTER_PCM_DECISION_REFUSE + 1];
} ClusterWaitProbeTotal;
extern void cluster_wait_probe_classified(const ClusterPcmDecision *decision);
extern const ClusterWaitProbeTotal *cluster_wait_probe_totals(unsigned *rows, uint64 *overflow);
extern const ClusterWaitProbeReason *cluster_wait_probe_last_reason(void);
extern void cluster_wait_probe_reset_reason(void);
extern void cluster_wait_probe_exit_summary(void);

/* Stack-only observation of the owner which prevented a fresh ordinary E. */
typedef struct ResourceXAcquireRoundWait {
	ClusterWaitProbeReason reason;
	uint64 binding, sequence, head_change;
	uint64 formation, master_session, r4_generation;
	uint32 sender_connection, ingress_connection;
	ResourceXIntentBodyHandle resident_body;
	uint64 resident_authority, resident_logical;
	/* Captured before returning to the writer. Never stored in the GRD. */
	ClusterPcmDecision outcome;
	const char *producer;
	int producer_line;
	int32 master;
	uint8 purpose;
} ResourceXAcquireRoundWait;

static inline bool
cluster_resource_x_prior_wait_supported(const ResourceXAcquireRoundWait *wait)
{
	return wait->reason.decision == CLUSTER_PCM_DECISION_WAIT
		   && (wait->reason.resident_event != RESOURCE_X_RESIDENT_PI_EVENT_NONE
			   || wait->reason.id == 2301 || wait->reason.id == 2302 || wait->reason.id == 2320);
}

/* Capture under the owner's lock; the existing process-local probe formats
 * outside critical sections. A disabled probe never changes the outcome. */
static inline ResourceXApplyResult
cluster_pcm_decision_record(ClusterWaitProbeReason *reason, ClusterPcmDecision decision)
{
	cluster_wait_probe_classified(&decision);
	if (reason) {
		reason->id = decision.site;
		reason->field = decision.predicate;
		reason->actual = decision.actual;
		reason->expected = decision.expected;
		reason->decision = decision.kind;
		reason->resident_event = RESOURCE_X_RESIDENT_PI_EVENT_NONE;
		reason->result = decision.result;
		reason->owner = decision.owner;
		reason->event = decision.event;
		reason->owner_generation = decision.owner_generation;
	}
	return decision.result;
}

/* Preserve the evaluation order of the original short-circuit expression. */
static inline bool
cluster_wait_probe_mismatch(ClusterWaitProbeReason *reason, int id, const char *field,
							uint64 actual, uint64 expected)
{
	if (reason) {
		reason->id = id;
		reason->resident_event = RESOURCE_X_RESIDENT_PI_EVENT_NONE;
		reason->field = field;
		reason->actual = actual;
		reason->expected = expected;
	}
	return true;
}

/* Compare the value sampled by the caller, including atomic counters, once. */
static inline bool
cluster_wait_probe_is_zero(ClusterWaitProbeReason *reason, int id, const char *field, uint64 value)
{
	if (value == 0)
		return true;
	cluster_wait_probe_mismatch(reason, id, field, value, 0);
	return false;
}

typedef struct ClusterWaitProbeState {
	BufferTag tag;
	uint64 request, generation, token, session;
	int site, branch, requester, round, buf_id, pcm, page_type;
	uint32 flags;
	bool native_known;
	int tag_scope; /* 0 unknown, 1 slot sample only, 2 request or pinned mapping */
} ClusterWaitProbeState;

extern void cluster_wait_probe_report(const ClusterWaitProbeState *state,
									  const ClusterWaitProbeReason *reason);
static inline void
cluster_wait_probe_native(int site, int branch, const ClusterWaitProbeReason *reason,
						  const BufferTag *tag, int requester, uint64 request, uint64 session,
						  int phase, int buffer, const ClusterPcmOwnSnapshot *own)
{
	ClusterWaitProbeState state = { .tag = *tag,
									.site = site,
									.branch = branch,
									.requester = requester,
									.request = request,
									.session = session,
									.tag_scope = 2,
									.round = phase,
									.buf_id = buffer,
									.pcm = -1,
									.page_type = -1 };
	if (own) {
		state.native_known = true;
		state.generation = own->generation;
		state.token = own->reservation_token;
		state.pcm = own->pcm_state;
		state.flags = own->flags;
		state.page_type = own->buffer_type;
	}
	cluster_wait_probe_report(&state, reason);
}
extern void cluster_wait_probe_end(const BufferTag *tag, int site, uint64 request, int requester);
extern const char *cluster_wait_probe_last_edge(int buf_id, const BufferTag *tag, uint64 *time,
												uint64 *generation);
extern void cluster_wait_probe_edge(int buf_id, uint64 generation, uint64 token, uint32 old_flag,
									uint32 new_flag, const char *operation);
extern void cluster_wait_probe_flush(bool force);
/* Always bounded. Copy lock/pin identities at the event, format only at drain. */
typedef struct ClusterWaitProbeHold {
	BufferTag tag;
	Buffer buffer;
	int value;
	char kind;
} ClusterWaitProbeHold;
typedef struct ClusterWaitProbeHolds {
	ClusterWaitProbeHold rows[32];
	unsigned count, omitted, overflow_pins;
} ClusterWaitProbeHolds;
extern void cluster_buffer_probe_holds(ClusterWaitProbeHolds *out);
#endif

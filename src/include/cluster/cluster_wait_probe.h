/* Process-local observations. No field in this file belongs to a wire or shared record. */
#ifndef CLUSTER_WAIT_PROBE_H
#define CLUSTER_WAIT_PROBE_H

#include "storage/buf_internals.h"
#include "cluster/cluster_pcm_x_bufmgr.h"

typedef enum ClusterWaitProbeEvent {
	CLPROBE_FIRST = 1, CLPROBE_CHANGED = 2, CLPROBE_PERIODIC = 4, CLPROBE_STALL = 8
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
		c->next_stall = now + UINT64_C(5000000);
		events = CLPROBE_FIRST;
	} else if (c->reason != reason)
		events = CLPROBE_CHANGED;
	else if (now - c->last_report >= UINT64_C(5000000))
		events = CLPROBE_PERIODIC;
	if (now >= c->next_stall) {
		events |= CLPROBE_STALL;
		c->next_stall = now + UINT64_C(30000000);
	}
	if (events) c->last_report = now;
	c->reason = reason;
	return events;
}

typedef struct ClusterWaitProbeReason {
	int id;
	const char *field;
	uint64 actual, expected;
	bool pi_known;
	uint32 pi_refs, transport_refs;
	uint64 pi_revision;
} ClusterWaitProbeReason;

/* Preserve the evaluation order of the original short-circuit expression. */
static inline bool
cluster_wait_probe_mismatch(ClusterWaitProbeReason *reason, int id,
							const char *field, uint64 actual, uint64 expected)
{
	if (reason) {
		reason->id = id;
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

extern void cluster_wait_probe_report(const ClusterWaitProbeState *state, const ClusterWaitProbeReason *reason);
static inline void
cluster_wait_probe_native(int site, int branch, const ClusterWaitProbeReason *reason,
						  const BufferTag *tag, int requester, uint64 request, uint64 session,
						  int phase, int buffer, const ClusterPcmOwnSnapshot *own)
{
	ClusterWaitProbeState state = {.tag = *tag, .site = site, .branch = branch,
		.requester = requester, .request = request, .session = session, .tag_scope = 2,
		.round = phase, .buf_id = buffer, .pcm = -1, .page_type = -1};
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
extern const char *cluster_wait_probe_last_edge(int buf_id, const BufferTag *tag, uint64 *time, uint64 *generation);
extern void cluster_wait_probe_edge(int buf_id, uint64 generation, uint64 token, uint32 old_flag, uint32 new_flag, const char *operation);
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

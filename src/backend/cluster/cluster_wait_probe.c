/*-------------------------------------------------------------------------
 *
 * cluster_wait_probe.c
 *	  Record Resource-X waits and reservations in the local backend.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_wait_probe.c
 *
 * NOTES
 *	  Local Resource-X wait and reservation observations.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#ifdef USE_PGRAC_CLUSTER
#include "miscadmin.h"
#include "storage/ipc.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_storage_quorum.h"
#include "cluster/cluster_wait_probe.h"

/* Process-private, set associative. Reusing a bucket always resets its history. */
typedef struct WaitEntry {
	BufferTag tag;
	uint64 request, session, last;
	int site, branch, requester;
	const char *last_field;
	ClusterPcmDecisionKind last_decision;
	uint64 last_owner_generation, last_actual, last_expected;
	ResourceXApplyResult last_result;
	ClusterWaitProbeCadence cadence;
} WaitEntry;
static WaitEntry waits[128][4];

typedef struct FlagEdge {
	BufferTag tag;
	uint64 time, generation, token;
	int buffer;
	uint32 old_flag, new_flag;
	const char *operation;
} FlagEdge;

typedef struct PendingWait {
	ClusterWaitProbeState state;
	ClusterWaitProbeReason reason;
	ClusterWaitProbeHolds holds;
	uint64 time, age, count;
	unsigned event;
} PendingWait;

typedef struct ProbeBatch {
	FlagEdge edges[256];
	PendingWait records[48];
	unsigned edge_count, record_count;
	uint64 lost_edges, lost_records;
} ProbeBatch;

/* A drain owns the detached bank until its last logging callback returns. */
static ProbeBatch banks[2];
static unsigned producer;
static volatile sig_atomic_t flushing;
static uint64 last_flush;

/* Only occupied rows are scanned at exit. The index is open-addressed and
 * never evicts an earlier observation. Capture does no allocation or I/O. */
static ClusterWaitProbeTotal totals[512];
static uint16 total_index[1024];
static unsigned total_rows;
static uint64 total_overflow;
static ClusterWaitProbeReason latest;
static bool summary_emitted;

static ClusterWaitProbeTotal *
find_total(int site, bool create)
{
	unsigned slot = (unsigned)site % lengthof(total_index);

	while (total_index[slot] != 0) {
		ClusterWaitProbeTotal *row = &totals[total_index[slot] - 1];
		if (row->site == site)
			return row;
		slot = (slot + 1) % lengthof(total_index);
	}
	if (!create)
		return NULL;
	if (total_rows == lengthof(totals)) {
		total_overflow++;
		return NULL;
	}
	totals[total_rows].site = site;
	total_index[slot] = total_rows + 1;
	return &totals[total_rows++];
}

static void
count_reason(const ClusterWaitProbeReason *reason)
{
	ClusterWaitProbeTotal *row = find_total(reason->id, true);
	if (row)
		row->counts[reason->decision]++;
	latest = *reason;
}

const ClusterWaitProbeTotal *
cluster_wait_probe_totals(unsigned *rows, uint64 *overflow)
{
	*rows = total_rows;
	*overflow = total_overflow;
	return totals;
}

const ClusterWaitProbeReason *
cluster_wait_probe_last_reason(void)
{
	return latest.field ? &latest : NULL;
}

void
cluster_wait_probe_reset_reason(void)
{
	latest.field = NULL;
}

void
cluster_wait_probe_classified(const ClusterPcmDecision *d)
{
	ClusterWaitProbeReason reason;
	if (!cluster_trace_tx_identity)
		return;
	reason = (ClusterWaitProbeReason){ .id = d->site,
									   .field = d->predicate,
									   .actual = d->actual,
									   .expected = d->expected,
									   .decision = d->kind,
									   .result = d->result,
									   .owner = d->owner,
									   .event = d->event,
									   .owner_generation = d->owner_generation };
	count_reason(&reason);
}

void
cluster_wait_probe_exit_summary(void)
{
	if (!cluster_trace_tx_identity || summary_emitted || !total_rows || flushing || CritSectionCount
		|| InterruptHoldoffCount || geterrmsg() != NULL)
		return;
	summary_emitted = true;
	for (unsigned i = 0; i < total_rows; ++i) {
		const ClusterWaitProbeTotal *row = &totals[i];
		elog(LOG,
			 "PCM_DECISION_TOTAL node=%d pid=%d site=%d observed=" UINT64_FORMAT
			 " wait=" UINT64_FORMAT " resample=" UINT64_FORMAT " refuse=" UINT64_FORMAT,
			 cluster_node_id, MyProcPid, row->site, row->counts[0], row->counts[1], row->counts[2],
			 row->counts[3]);
	}
	if (total_overflow)
		elog(LOG, "PCM_DECISION_TOTAL_OVERFLOW pid=%d omitted=" UINT64_FORMAT, MyProcPid,
			 total_overflow);
}

static unsigned
wait_bucket(const BufferTag *tag, int site, uint64 request)
{
	return (tag->blockNum ^ tag->relNumber ^ tag->dbOid ^ tag->spcOid
			^ ((unsigned)tag->forkNum << 4) ^ site ^ request)
		   % lengthof(waits);
}

static bool
wait_matches(const WaitEntry *entry, const BufferTag *tag, int site, uint64 request, int requester)
{
	return entry->cadence.count && entry->request == request && entry->site == site
		   && entry->requester == requester && BufferTagsEqual(&entry->tag, tag);
}

void
cluster_wait_probe_end(const BufferTag *tag, int site, uint64 request, int requester)
{
	WaitEntry *bucket;

	if (!cluster_trace_tx_identity || !tag)
		return;
	bucket = waits[wait_bucket(tag, site, request)];
	for (int i = 0; i < lengthof(waits[0]); i++)
		if (wait_matches(&bucket[i], tag, site, request, requester))
			memset(&bucket[i], 0, sizeof(bucket[i]));
}

void
cluster_wait_probe_report(const ClusterWaitProbeState *s, const ClusterWaitProbeReason *r)
{
	WaitEntry *bucket, *entry;
	uint64 now;
	unsigned event;
	ProbeBatch *batch;
	PendingWait *record;

	if (!cluster_trace_tx_identity || !s || !r || !r->field)
		return;
	if (r->decision == CLUSTER_PCM_DECISION_NONE)
		count_reason(r);
	now = cluster_storage_quorum_now_us();
	if (now == 0)
		return;
	bucket = waits[wait_bucket(&s->tag, s->site, s->request)];
	entry = &bucket[0];
	for (int i = 0; i < lengthof(waits[0]); i++) {
		if (wait_matches(&bucket[i], &s->tag, s->site, s->request, s->requester)
			&& bucket[i].branch == s->branch) {
			entry = &bucket[i];
			break;
		}
		if (bucket[i].last < entry->last)
			entry = &bucket[i];
	}
	if (!wait_matches(entry, &s->tag, s->site, s->request, s->requester)
		|| entry->branch != s->branch || entry->session != s->session
		|| now - entry->last > UINT64_C(5000000)) {
		memset(entry, 0, sizeof(*entry));
		entry->tag = s->tag;
		entry->request = s->request;
		entry->session = s->session;
		entry->requester = s->requester;
		entry->site = s->site;
		entry->branch = s->branch;
	}
	entry->last = now;
	if (entry->last_field != r->field || entry->last_decision != r->decision
		|| entry->last_owner_generation != r->owner_generation
		|| (r->decision == CLUSTER_PCM_DECISION_REFUSE
			&& (entry->last_actual != r->actual || entry->last_expected != r->expected
				|| entry->last_result != r->result)))
		entry->cadence.reason = -1;
	entry->last_field = r->field;
	entry->last_decision = r->decision;
	entry->last_actual = r->actual;
	entry->last_expected = r->expected;
	entry->last_result = r->result;
	entry->last_owner_generation = r->owner_generation;
	event = cluster_wait_probe_due(&entry->cadence, now, r->id);
	if (!event)
		return;
	batch = &banks[producer];
	if (batch->record_count == lengthof(batch->records)) {
		batch->lost_records++;
		return;
	}
	record = &batch->records[batch->record_count];
	record->state = *s;
	record->reason = *r;
	record->time = now;
	record->age = now - entry->cadence.first;
	record->count = entry->cadence.count;
	record->event = event;
	if (r->decision == CLUSTER_PCM_DECISION_RESAMPLE || r->decision == CLUSTER_PCM_DECISION_REFUSE)
		record->event &= ~CLPROBE_STALL;
	if (record->event & CLPROBE_STALL)
		cluster_buffer_probe_holds(&record->holds);
	batch->record_count++;
}

static void
emit_wait(const PendingWait *record)
{
	const ClusterWaitProbeState *s = &record->state;
	const ClusterWaitProbeReason *r = &record->reason;
	const ClusterWaitProbeHolds *h = &record->holds;
	char holds[4096] = "-";
	const char *kind = r->decision == CLUSTER_PCM_DECISION_WAIT		  ? "wait"
					   : r->decision == CLUSTER_PCM_DECISION_RESAMPLE ? "resample"
					   : r->decision == CLUSTER_PCM_DECISION_REFUSE	  ? "refuse"
																	  : "observed";

	if (record->event & CLPROBE_STALL) {
		Size used = 0;
		for (unsigned i = 0; i < h->count; i++) {
			const ClusterWaitProbeHold *row = &h->rows[i];
			const BufferTag *tag = &row->tag;

			/* A row of fixed-width scalar values needs fewer than 100 bytes. */
			used += snprintf(holds + used, sizeof(holds) - used, "%c%d:%d@%u/%u/%u/%d/%u ",
							 row->kind, row->buffer, row->value, tag->spcOid, tag->dbOid,
							 tag->relNumber, tag->forkNum, tag->blockNum);
		}
		snprintf(holds + used, sizeof(holds) - used, "omitted=%u overflow_pins=%u", h->omitted,
				 h->overflow_pins);
	}
	elog(
		LOG,
		"%s site=%d branch=%d exit=%d predicate=%s actual=" UINT64_FORMAT " expected=" UINT64_FORMAT
		" node=%d pid=%d tag_scope=%d tag=%u/%u/%u/%d/%u requester=%d request=" UINT64_FORMAT
		" session=" UINT64_FORMAT " round=%d buf_id=%d native_known=%d pcm=%d page_type=%d flags=%u"
		" pi_known=%d pi_refs=%u transport_refs=%u pi_revision=" UINT64_FORMAT
		" generation=" UINT64_FORMAT " token=" UINT64_FORMAT " mono_us=" UINT64_FORMAT
		" age_us=" UINT64_FORMAT " count=" UINT64_FORMAT " stall=%d holds=%s"
		" decision=%s result=%d owner=%s owner_generation=" UINT64_FORMAT " event=%s",
		r->decision ? "PCM_DECISION" : "PCM_LOCAL_WAIT", s->site, s->branch, r->id, r->field,
		r->actual, r->expected, cluster_node_id, MyProcPid, s->tag_scope, s->tag.spcOid,
		s->tag.dbOid, s->tag.relNumber, s->tag.forkNum, s->tag.blockNum, s->requester, s->request,
		s->session, s->round, s->buf_id, s->native_known, s->pcm, s->page_type, s->flags,
		r->pi_known, r->pi_refs, r->transport_refs, r->pi_revision, s->generation, s->token,
		record->time, record->age, record->count, (record->event & CLPROBE_STALL) != 0, holds, kind,
		r->result, r->owner ? r->owner : "-", r->owner_generation, r->event ? r->event : "-");
}

void
cluster_wait_probe_edge(int buf_id, uint64 generation, uint64 token, uint32 old_flag,
						uint32 new_flag, const char *operation)
{
	ProbeBatch *batch = &banks[producer];
	FlagEdge *edge;

	if (!cluster_trace_tx_identity || !BufferDescriptors || buf_id < 0 || buf_id >= NBuffers)
		return;
	if (batch->edge_count == lengthof(batch->edges)) {
		batch->lost_edges++;
		return;
	}
	edge = &batch->edges[batch->edge_count];
	edge->time = cluster_storage_quorum_now_us();
	edge->tag = GetBufferDescriptor(buf_id)->tag;
	edge->buffer = buf_id;
	edge->generation = generation;
	edge->token = token;
	edge->old_flag = old_flag;
	edge->new_flag = new_flag;
	edge->operation = operation;
	batch->edge_count++;
}

/* Only unflushed records from this process can identify a local write point. */
const char *
cluster_wait_probe_last_edge(int buf_id, const BufferTag *tag, uint64 *time, uint64 *generation)
{
	const ProbeBatch *batch = &banks[producer];

	*time = *generation = 0;
	if (batch->lost_edges == 0) {
		for (unsigned i = batch->edge_count; i > 0; --i) {
			const FlagEdge *edge = &batch->edges[i - 1];

			if (edge->buffer == buf_id && BufferTagsEqual(&edge->tag, tag)) {
				*time = edge->time;
				*generation = edge->generation;
				return edge->operation;
			}
		}
	}
	return "unknown";
}

static void
emit_edges(const FlagEdge *edges, unsigned edge_count, uint64 dropped)
{
	char batch[4096];
	int used = 0;

	for (unsigned i = 0; i < edge_count; i++) {
		const FlagEdge *e = &edges[i];
		used += snprintf(
			batch + used, sizeof(batch) - used,
			" %u/%u/%u/%d/%u,%d," UINT64_FORMAT "," UINT64_FORMAT ",%u,%u," UINT64_FORMAT ",%s",
			e->tag.spcOid, e->tag.dbOid, e->tag.relNumber, e->tag.forkNum, e->tag.blockNum,
			e->buffer, e->generation, e->token, e->old_flag, e->new_flag, e->time, e->operation);
		if (sizeof(batch) - used < 256 || i + 1 == edge_count) {
			elog(LOG, "PCM_FLAG_EDGES node=%d pid=%d dropped=" UINT64_FORMAT " rows=%s",
				 cluster_node_id, MyProcPid, dropped, batch);
			used = 0;
			dropped = 0;
		}
	}
}

void
cluster_wait_probe_flush(bool force)
{
	ProbeBatch *batch = &banks[producer];
	unsigned records, edges;
	uint64 lost_records, lost_edges, now;

	if (!cluster_trace_tx_identity || flushing || CritSectionCount || InterruptHoldoffCount
		|| proc_exit_inprogress || shmem_exit_inprogress || geterrmsg() != NULL
		|| (force && !AmRegularBackendProcess() && MyBackendType != B_LMS))
		return;
	if (!batch->edge_count && !batch->record_count)
		return;
	now = cluster_storage_quorum_now_us();
	if (!force && !batch->record_count && batch->edge_count < lengthof(batch->edges) / 2
		&& now - last_flush < UINT64_C(5000000))
		return;

	flushing = true;
	producer ^= 1;
	records = batch->record_count;
	edges = batch->edge_count;
	lost_records = batch->lost_records;
	lost_edges = batch->lost_edges;
	batch->record_count = batch->edge_count = 0;
	batch->lost_records = batch->lost_edges = 0;
	last_flush = now;
	PG_TRY();
	{
		for (unsigned i = 0; i < records; i++)
			emit_wait(&batch->records[i]);
		if (lost_records)
			elog(LOG, "PCM_LOCAL_WAIT_OVERFLOW node=%d pid=%d dropped=" UINT64_FORMAT,
				 cluster_node_id, MyProcPid, lost_records);
		emit_edges(batch->edges, edges, lost_edges);
	}
	PG_FINALLY();
	{
		flushing = false;
	}
	PG_END_TRY();
}
#endif

/* Local Resource-X wait and reservation observations. */
#include "postgres.h"
#ifdef USE_PGRAC_CLUSTER
#include "miscadmin.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_storage_quorum.h"
#include "cluster/cluster_wait_probe.h"

/* Process-private, set associative. Reusing a bucket always resets its history. */
typedef struct WaitEntry {
	BufferTag tag;
	uint64 request, session, last;
	int site, branch, requester;
	const char *last_field;
	ClusterWaitProbeCadence cadence;
} WaitEntry;
static WaitEntry waits[128][4];

static unsigned
wait_bucket(const BufferTag *tag, int site, uint64 request)
{
	return (tag->blockNum ^ tag->relNumber ^ tag->dbOid ^ tag->spcOid ^
			((unsigned) tag->forkNum << 4) ^ site ^ request) % lengthof(waits);
}

static bool
wait_matches(const WaitEntry *entry, const BufferTag *tag, int site, uint64 request, int requester)
{
	return entry->cadence.count && entry->request == request && entry->site == site &&
		entry->requester == requester && BufferTagsEqual(&entry->tag, tag);
}

void
cluster_wait_probe_end(const BufferTag *tag, int site, uint64 request, int requester)
{
	WaitEntry *bucket;

	if (!cluster_trace_tx_identity || !tag) return;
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
	char holds[2048] = "-";

	if (!cluster_trace_tx_identity || !s || !r || !r->field) return;
	cluster_wait_probe_flush(false);
	now = cluster_storage_quorum_now_us();
	if (now == 0) return;
	bucket = waits[wait_bucket(&s->tag, s->site, s->request)];
	entry = &bucket[0];
	for (int i = 0; i < lengthof(waits[0]); i++) {
		if (wait_matches(&bucket[i], &s->tag, s->site, s->request, s->requester) && bucket[i].branch == s->branch) {
			entry = &bucket[i];
			break;
		}
		if (bucket[i].last < entry->last) entry = &bucket[i];
	}
	if (!wait_matches(entry, &s->tag, s->site, s->request, s->requester)
		|| entry->branch != s->branch || entry->session != s->session || now - entry->last > UINT64_C(5000000)) {
		memset(entry, 0, sizeof(*entry));
		entry->tag = s->tag;
		entry->request = s->request;
		entry->session = s->session;
		entry->requester = s->requester;
		entry->site = s->site;
		entry->branch = s->branch;
	}
	entry->last = now;
	if (entry->last_field != r->field)
		entry->cadence.reason = -1;
	entry->last_field = r->field;
	event = cluster_wait_probe_due(&entry->cadence, now, r->id);
	if (!event) return;
	if (event & CLPROBE_STALL) cluster_buffer_probe_holds(holds, sizeof(holds));
	elog(LOG, "PCM_LOCAL_WAIT site=%d branch=%d exit=%d predicate=%s actual=" UINT64_FORMAT
		 " expected=" UINT64_FORMAT " node=%d pid=%d tag_scope=%d tag=%u/%u/%u/%d/%u requester=%d request=" UINT64_FORMAT
		 " session=" UINT64_FORMAT " round=%d buf_id=%d native_known=%d pcm=%d page_type=%d flags=%u"
		 " pi_known=%d pi_refs=%u transport_refs=%u pi_revision=" UINT64_FORMAT
		 " generation=" UINT64_FORMAT " token=" UINT64_FORMAT " mono_us=" UINT64_FORMAT
		 " age_us=" UINT64_FORMAT " count=" UINT64_FORMAT " stall=%d holds=%s",
		 s->site,s->branch,r->id,r->field,r->actual,r->expected,cluster_node_id,MyProcPid,s->tag_scope,
		 s->tag.spcOid,s->tag.dbOid,s->tag.relNumber,s->tag.forkNum,s->tag.blockNum,
		 s->requester,s->request,s->session,s->round,s->buf_id,s->native_known,s->pcm,s->page_type,
		 s->flags,r->pi_known,r->pi_refs,r->transport_refs,r->pi_revision,s->generation,s->token,now,now-entry->cadence.first,entry->cadence.count,
		 (event & CLPROBE_STALL) != 0, holds);
}

/* Mutators run under the buffer header lock. Copy scalars only there; the
 * backend and LMS drain the records outside the header lock. Overflow is
 * reported so an unpaired endpoint cannot become a latency observation. */
typedef struct FlagEdge {
	BufferTag tag;
	uint64 time, generation, token;
	int buffer;
	uint32 old_flag, new_flag;
	const char *operation;
} FlagEdge;
static FlagEdge edges[256];
static unsigned edge_count;
static uint64 dropped, last_flush;

void
cluster_wait_probe_edge(int buf_id, uint64 generation, uint64 token, uint32 old_flag,
						uint32 new_flag, const char *operation)
{
	FlagEdge *edge;

	if (!cluster_trace_tx_identity || !BufferDescriptors || buf_id < 0 || buf_id >= NBuffers) return;
	if (edge_count == lengthof(edges)) {
		dropped++;
		return;
	}
	edge = &edges[edge_count++];
	edge->time = cluster_storage_quorum_now_us();
	edge->tag = GetBufferDescriptor(buf_id)->tag;
	edge->buffer = buf_id;
	edge->generation = generation;
	edge->token = token;
	edge->old_flag = old_flag;
	edge->new_flag = new_flag;
	edge->operation = operation;
}

void
cluster_wait_probe_flush(bool force)
{
	uint64 now;
	char batch[4096];
	int used = 0;

	if (!edge_count || !cluster_trace_tx_identity) return;
	now = cluster_storage_quorum_now_us();
	if (!force && edge_count < lengthof(edges)/2 && now-last_flush < UINT64_C(5000000)) return;
	last_flush = now;
	for (unsigned i = 0; i < edge_count; i++) {
		const FlagEdge *e = &edges[i];
		used += snprintf(batch+used, sizeof(batch)-used, " %u/%u/%u/%d/%u,%d," UINT64_FORMAT
						 "," UINT64_FORMAT ",%u,%u," UINT64_FORMAT ",%s",
						 e->tag.spcOid,e->tag.dbOid,e->tag.relNumber,e->tag.forkNum,e->tag.blockNum,
						 e->buffer,e->generation,e->token,e->old_flag,e->new_flag,e->time,e->operation);
		if (sizeof(batch)-used < 256 || i+1 == edge_count) {
			elog(LOG, "PCM_FLAG_EDGES node=%d pid=%d dropped=" UINT64_FORMAT " rows=%s",
				 cluster_node_id,MyProcPid,dropped,batch);
			used = 0;
			dropped = 0;
		}
	}
	edge_count = 0;
}
#endif

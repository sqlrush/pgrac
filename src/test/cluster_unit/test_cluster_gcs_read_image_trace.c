/* Exercise the real read-image waiter with controlled transport and clock
 * boundaries.  The observer is diagnostic only; no authority service is
 * replaced with a fabricated successful decision in product code. */
#include "postgres.h"

#include <setjmp.h>
#include <unistd.h>

#include "miscadmin.h"
#include "cluster/cluster_block_io_trace.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_block_io_trace.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_cssd.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_gcs_block_dedup.h"
#include "cluster/cluster_gcs_reqid.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_multixact_current_wire.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_semantic_survivor_close.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_xnode_lever.h"
#include "storage/backendid.h"
#include "storage/buf_internals.h"
#include "storage/condition_variable.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#undef printf
#undef fprintf
#undef snprintf
#undef vsnprintf
#include "unit_test.h"

UT_DEFINE_GLOBALS();

#define MAX_OUTSTANDING_BLOCK_REQUESTS_PER_BACKEND CLUSTER_GCS_BLOCK_MAX_OUTSTANDING_PER_BACKEND
#include "test_cluster_first_fill_retire_types.inc"

static struct {
	pg_atomic_uint64 retransmit_attempt_count, retransmit_send_count;
	pg_atomic_uint64 block_forward_sent_count, block_checksum_fail_count;
	pg_atomic_uint64 block_master_not_holder_count;
} fixture_shared, *ClusterGcsBlock = &fixture_shared;

int cluster_node_id = 0;
int cluster_gcs_reply_timeout_ms = 3;
int cluster_gcs_block_retransmit_max_retries = 0;
bool cluster_read_scache = false;
bool cluster_shared_config = true;
static PGAlignedBlock image;
char *BufferBlocks = image.data;
Block *LocalBufferBlockPointers;
int NBuffers = 1, NLocBuffer;
bool cluster_trace_normal_stop = false;
volatile uint32 CritSectionCount = 0;
BackendId MyBackendId = 3;
int MaxBackends = 4;
int MyProcPid = 1234;
TimestampTz MyStartTimestamp = 1000;
bool cluster_trace_gcs_capacity = false;
bool cluster_trace_tx_identity = false;
PGPROC *MyProc = NULL;
Latch *MyLatch = NULL;
sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;

static ClusterGcsBlockBackendBlock fixture_backend;
static BufferDesc fixture_buffer;
static PcmAuthoritySnapshot fixture_authority;
static TimestampTz fixture_now;
static uint64 live_epoch;
static bool survivor_closed;
enum
{
	FROZEN_BEFORE_SEND = 16,
	FROZEN_AFTER_REPLY,
	EPOCH_CHANGED_AFTER_REPLY,
	WRONG_REPLY_EPOCH,
	FROZEN_AT_CONTENT_LOCK
};
static int scenario, sends, releases, installs, cv_waits, lock_depth;
static int log_level, error_code, injected_log_failures, peer_state_queries;
/* The heartbeat verdict the next scenario observes for the X holder (node 1). */
static ClusterCssdPeerState next_holder_state = CLUSTER_CSSD_PEER_ALIVE;
static ClusterCssdPeerState fixture_holder_state = CLUSTER_CSSD_PEER_ALIVE;
static bool caught_error, result, retry_denied;
static char log_line[4096], logs[65536], error_detail[1024];
static GcsBlockForwardPayload last_forward;
static void (*fixture_wait_hook)(long timeout, uint32 event);

bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	log_level = elevel;
	return elevel >= ERROR || elevel == LOG;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

int
errmsg_internal(const char *fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	vsnprintf(log_line, sizeof(log_line), fmt, args);
	va_end(args);
	return 0;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errdetail(const char *fmt, ...)
{
	va_list args;
	va_start(args, fmt);
	vsnprintf(error_detail, sizeof(error_detail), fmt, args);
	va_end(args);
	return 0;
}

int
errcode(int code)
{
	error_code = code;
	return 0;
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	if (log_level >= ERROR)
		siglongjmp(*PG_exception_stack, 1);
	if (scenario == 10 && injected_log_failures++ == 0) {
		error_code = ERRCODE_OUT_OF_MEMORY;
		siglongjmp(*PG_exception_stack, 1);
	}
	if (lock_depth != 0)
		abort();
	strncat(logs, log_line, sizeof(logs) - strlen(logs) - 2);
	strncat(logs, "\n", sizeof(logs) - strlen(logs) - 1);
}

void
pg_re_throw(void)
{
	siglongjmp(*PG_exception_stack, 1);
}

void ExceptionalCondition(const char *condition pg_attribute_unused(),
						  const char *file pg_attribute_unused(), int line pg_attribute_unused())
{ abort(); }

TimestampTz GetCurrentTimestamp(void) { return fixture_now; }
static uint64 gcs_block_pcm_x_monotonic_us(void) { return (uint64)fixture_now; }
uint64 cluster_epoch_get_current(void) { return live_epoch; }
ClusterCssdPeerState
cluster_cssd_get_peer_state(int32 peer_id)
{
	peer_state_queries++;
	return peer_id == 1 ? fixture_holder_state : CLUSTER_CSSD_PEER_ALIVE;
}
bool cluster_pcm_lock_authority_matches(BufferTag tag pg_attribute_unused(),
										const PcmAuthoritySnapshot *a pg_attribute_unused())
{ return scenario != 7; }
bool cluster_gcs_block_resource_x_local_s_barrier_active(BufferTag tag pg_attribute_unused())
{ return false; }
void cluster_gcs_block_dedup_register_backend_exit_hook(void) {}
static ClusterGcsBlockBackendBlock *gcs_block_my_block(void) { return &fixture_backend; }
static void gcs_block_clear_slot_locked(ClusterGcsBlockOutstandingSlot *slot);
void cluster_pcm_lock_check_shutdown_wait(void) { abort(); }
void cluster_content_trace_gcs_capacity(const ClusterContentTraceGcsCapacity *value pg_attribute_unused())
{ abort(); }
void
ConditionVariableBroadcast(ConditionVariable *cv)
{
	UT_ASSERT(cv == &fixture_backend.capacity_cv);
	UT_ASSERT_EQ(lock_depth, 1);
	releases++;
}
static long gcs_block_backoff_ms_for_retry(int attempt pg_attribute_unused()) { return 1; }
SCN cluster_pcm_lock_pi_watermark_scn_query(BufferTag tag pg_attribute_unused()) { return 99; }
static uint32 gcs_block_compute_checksum(const char *data pg_attribute_unused()) { return 123; }
/* The close reader has its own real shared-memory fixture. Here the event
 * can land at the transport boundary or while acquiring the content lock. */
bool cluster_semantic_survivor_reference_current(uint64 epoch)
{ return !survivor_closed && epoch == live_epoch; }
static void gcs_block_note_install_copy(void) { installs++; }
bool cluster_bufmgr_pcm_x_content_write_permitted(BufferDesc *buf)
{ UT_ASSERT(buf == &fixture_buffer && lock_depth == 1); return scenario != 6; }
void cluster_bufmgr_pcm_own_republish_grant_pending_image(BufferDesc *buf)
{ UT_ASSERT(buf == &fixture_buffer && lock_depth == 1); }
void cluster_sf_dep_install_vec(BufferTag tag, const ClusterSfDepVec *vec)
{ (void)tag; (void)vec; abort(); }
void cluster_sf_note_dep_touched(Buffer buffer) { (void)buffer; abort(); }
void
cluster_block_io_trace_failed(BufferTag tag pg_attribute_unused(), const char *data pg_attribute_unused(),
							  const char *source pg_attribute_unused(), uint32 expected, uint32 got)
{
	UT_ASSERT(expected != got);
}
static void gcs_block_stamp_touched(int32 a pg_attribute_unused(), int32 b pg_attribute_unused()) {}
bool cluster_pcm_lock_apply_gcs_transition(BufferTag tag pg_attribute_unused(),
										 PcmLockTransition transition pg_attribute_unused(),
										 int32 node pg_attribute_unused()) { return true; }
void cluster_lever_a_note_remote_ack_degraded(void) {}

bool LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	lock_depth++;
	if (lock == BufferDescriptorGetContentLock(&fixture_buffer) && scenario == FROZEN_AT_CONTENT_LOCK)
		survivor_closed = true;
	return true;
}
void LWLockRelease(LWLock *lock pg_attribute_unused()) { lock_depth--; }
int WaitLatch(Latch *latch pg_attribute_unused(), int events pg_attribute_unused(),
			  long timeout, uint32 event pg_attribute_unused())
{
	if (fixture_wait_hook != NULL)
		fixture_wait_hook(timeout, event);
	fixture_now += timeout * 1000;
	return WL_TIMEOUT;
}
void ResetLatch(Latch *latch pg_attribute_unused()) {}
void ConditionVariablePrepareToSleep(ConditionVariable *cv pg_attribute_unused()) {}
bool ConditionVariableCancelSleep(void) { return true; }
bool ConditionVariableTimedSleep(ConditionVariable *cv pg_attribute_unused(), long timeout,
								uint32 event pg_attribute_unused())
{ cv_waits++; fixture_now += timeout * 1000; return true; }

static bool
gcs_block_stage_forward_wait(ClusterGcsBlockOutstandingSlot *slot, int32 holder pg_attribute_unused(),
							 const GcsBlockForwardPayload *fwd,
							 const PcmAuthoritySnapshot *authority pg_attribute_unused(),
							 bool *denied)
{
	UT_ASSERT(slot->in_use && !slot->reply_received);
	UT_ASSERT(BufferTagsEqual(&slot->tag, &fwd->tag));
	UT_ASSERT_EQ(slot->request_id, fwd->request_id);
	UT_ASSERT_EQ(slot->request_epoch, fwd->epoch);
	UT_ASSERT_EQ(slot->transition_id, fwd->transition_id);
	sends++;
	last_forward = *fwd;
	if (scenario == 4 || scenario == 5) {
		*denied = scenario == 4;
		return false;
	}
	if (scenario != 0) {
		slot->reply_received = true;
		slot->reply_header.request_id = fwd->request_id;
		slot->reply_header.epoch = fwd->epoch + (scenario == WRONG_REPLY_EPOCH);
		if (scenario == FROZEN_AFTER_REPLY) survivor_closed = true;
		if (scenario == EPOCH_CHANGED_AFTER_REPLY) live_epoch++;
		slot->reply_header.sender_node = 1;
		slot->reply_header.status = scenario == 3 ? GCS_BLOCK_REPLY_DENIED_PENDING_X
			: scenario == 8 ? GCS_BLOCK_REPLY_S_GRANTED_XHOLDER_DOWNGRADE
			: scenario == 9 && sends == 1 ? GCS_BLOCK_REPLY_DENIED_MASTER_NOT_HOLDER
			: scenario == 11 ? GCS_BLOCK_REPLY_DENIED_MASTER_NOT_HOLDER
			: scenario == 12 ? GCS_BLOCK_REPLY_DENIED_LOST_WRITE
			: scenario == 13 ? GCS_BLOCK_REPLY_GRANTED_FROM_HOLDER
			: GCS_BLOCK_REPLY_READ_IMAGE_FROM_XHOLDER;
		slot->reply_header.checksum = scenario == 2 ? 124 : 123;
		slot->reply_header.page_lsn = 3456;
		GcsBlockReplyHeaderSetForwardingMasterNode(&slot->reply_header, 0);
	}
	return true;
}

#include "test_cluster_gcs_read_image_trace.inc"

static void
reset_scenario(int selected, bool trace)
{
	scenario = selected;
	live_epoch = 71;
	survivor_closed = selected == FROZEN_BEFORE_SEND;
	memset(&fixture_backend, 0, sizeof(fixture_backend));
	memset(&fixture_buffer, 0, sizeof(fixture_buffer));
	memset(image.data, 0xa7, BLCKSZ);
	memset(&fixture_authority, 0, sizeof(fixture_authority));
	fixture_buffer.tag.spcOid = 1663;
	fixture_buffer.tag.dbOid = 5;
	fixture_buffer.tag.relNumber = 16388;
	fixture_buffer.tag.forkNum = MAIN_FORKNUM;
	fixture_buffer.tag.blockNum = 137;
	fixture_authority.state = PCM_STATE_X;
	fixture_authority.x_holder_node = 1;
	fixture_authority.master_holder.node_id = 1;
	fixture_authority.master_holder.procno = 29;
	fixture_authority.master_holder.cluster_epoch = 70;
	fixture_authority.master_holder.request_id = 456;
	fixture_authority.transition_count = 18;
	fixture_authority.pending_x_since_lsn = 19;
	fixture_now = 10000;
	sends = releases = installs = cv_waits = lock_depth = 0;
	error_code = injected_log_failures = peer_state_queries = 0;
	fixture_holder_state = next_holder_state;
	next_holder_state = CLUSTER_CSSD_PEER_ALIVE;
	logs[0] = error_detail[0] = '\0';
	caught_error = result = retry_denied = false;
	cluster_trace_normal_stop = trace;
	cluster_read_scache = selected == 8;
	cluster_gcs_block_retransmit_max_retries = selected == 9 || selected == 11 ? 1 : 0;
	fixture_backend.next_request_id = 51;
	fixture_wait_hook = NULL;
}

static void
run_scenario(int selected, bool trace)
{
	sigjmp_buf outer;

	reset_scenario(selected, trace);
	PG_exception_stack = &outer;
	if (sigsetjmp(outer, 0) == 0)
		result = cluster_gcs_local_master_read_image_and_wait(
			&fixture_buffer, &fixture_authority, false, &retry_denied);
	else
		caught_error = true;
	PG_exception_stack = NULL;
}

static bool
logged_request_ids(uint64 first, uint64 current)
{
	char expected[80];

	snprintf(expected, sizeof(expected), " operation_request_id=" UINT64_FORMAT
			 " request_id=" UINT64_FORMAT " ",
			 gcs_reqid_requester(cluster_node_id, MyBackendId - 1, first),
			 gcs_reqid_requester(cluster_node_id, MyBackendId - 1, current));
	return strstr(logs, expected) != NULL;
}

UT_TEST(shared_holder_grant_cannot_satisfy_a_remote_x_read_image)
{
	run_scenario(13, false);
	UT_ASSERT(caught_error && !retry_denied && installs == 0 && releases == 1);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT_EQ(peer_state_queries, 0);
}

UT_TEST(default_off_retains_timeout_and_silence)
{
	next_holder_state = CLUSTER_CSSD_PEER_DEAD;
	run_scenario(0, false);
	UT_ASSERT(caught_error && !retry_denied);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT(strstr(error_detail, "last_status=-1") != NULL);
	UT_ASSERT_EQ(sends, 1); UT_ASSERT_EQ(releases, 1); UT_ASSERT_EQ(cv_waits, 1);
	UT_ASSERT_EQ(strlen(logs), 0);
}

UT_TEST(timeout_is_observer_absence_not_server_verdict)
{
	next_holder_state = CLUSTER_CSSD_PEER_DEAD;
	run_scenario(0, true);
	UT_ASSERT(caught_error && !retry_denied && releases == 1 && installs == 0);
	UT_ASSERT(strstr(logs, "event=wait.timeout") != NULL);
	UT_ASSERT(strstr(logs, "reply_known=0 status=-1") != NULL);
	UT_ASSERT(strstr(logs, "status_source=requester_observation") != NULL);
	UT_ASSERT(strstr(logs, "event=slot.released") != NULL);
	UT_ASSERT(logged_request_ids(51, 51));
	UT_ASSERT(strstr(logs, "request_epoch=71") != NULL);
}

UT_TEST(success_preserves_one_shot_and_exact_identity)
{
	run_scenario(1, true);
	UT_ASSERT(!caught_error && !result && !retry_denied && installs == 1 && releases == 1);
	UT_ASSERT(strstr(logs, "event=install.end") != NULL);
	UT_ASSERT(strstr(logs, "event=request.finish") != NULL);
	UT_ASSERT(strstr(logs, "spc=1663 db=5 rel=16388 fork=0 block=137") != NULL);
	UT_ASSERT(strstr(logs, "holder_node=1 holder_procno=29 holder_epoch=70 holder_request_id=456") != NULL);
	UT_ASSERT(strstr(logs, "transition_count=18 pending_x_since_lsn=19") != NULL);
	UT_ASSERT(strstr(logs, "authoritative=0") != NULL);
	UT_ASSERT(strstr(logs, "process_incarnation_known=0") != NULL);
	UT_ASSERT(strstr(logs, "checksum_expected=123 checksum_actual=123") != NULL);
}

UT_TEST(checksum_failure_preserves_refusal_and_values)
{
	/* Bytes that fail verification are never a wait, live holder or not. */
	run_scenario(2, true);
	UT_ASSERT(caught_error && !retry_denied && installs == 0 && releases == 1);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT(strstr(logs, "event=checksum.reject") != NULL);
	UT_ASSERT(strstr(logs, "checksum_expected=124 checksum_actual=123") != NULL);
}

UT_TEST(pending_denial_returns_original_rearm_disposition)
{
	run_scenario(3, true);
	UT_ASSERT(!caught_error && !result && retry_denied && installs == 0 && releases == 1);
	UT_ASSERT(strstr(logs, "event=wait.reply") != NULL);
	UT_ASSERT(strstr(logs, "retry_denied=1") != NULL);
}

UT_TEST(enqueue_refusal_and_error_cleanup_are_distinct)
{
	run_scenario(4, true);
	UT_ASSERT(!caught_error && retry_denied && releases == 1);
	UT_ASSERT(strstr(logs, "event=forward.refused") != NULL);
	run_scenario(5, true);
	UT_ASSERT(caught_error && error_code == ERRCODE_CONNECTION_FAILURE && releases == 1);
	UT_ASSERT(strstr(logs, "event=slot.released.error") != NULL);
}

UT_TEST(install_error_releases_once_without_claiming_install)
{
	run_scenario(6, true);
	UT_ASSERT(caught_error && error_code == ERRCODE_DATA_CORRUPTED && releases == 1);
	UT_ASSERT(strstr(logs, "event=install.begin") != NULL);
	UT_ASSERT(strstr(logs, "event=install.end") == NULL);
	UT_ASSERT(strstr(logs, "event=slot.released.error") != NULL);
}

UT_TEST(displaced_authority_never_reserves_or_sends)
{
	run_scenario(7, true);
	UT_ASSERT(!caught_error && retry_denied && sends == 0 && releases == 0);
	UT_ASSERT(strstr(logs, "event=authority.displaced") != NULL);
	UT_ASSERT(strstr(logs, "request_id=0") != NULL);
}

UT_TEST(durable_downgrade_result_is_unchanged)
{
	run_scenario(8, true);
	UT_ASSERT(!caught_error && result && installs == 1 && releases == 1);
	UT_ASSERT(strstr(logs, "durable_s=1") != NULL);
}

UT_TEST(retry_uses_new_request_and_same_operation_parent)
{
	run_scenario(9, true);
	UT_ASSERT(!caught_error && !result && installs == 1 && releases == 1 && sends == 2);
	UT_ASSERT(logged_request_ids(51, 51));
	UT_ASSERT(logged_request_ids(51, 52));
}

UT_TEST(critical_trace_gap_is_disclosed_after_safe_reentry)
{
	const char *skipped;
	CritSectionCount = 1;
	run_scenario(1, true);
	UT_ASSERT(!caught_error && installs == 1 && releases == 1 && strlen(logs) == 0);
	CritSectionCount = 0;
	run_scenario(1, true);
	skipped = strstr(logs, "trace_critical_skipped=");
	UT_ASSERT(skipped != NULL);
	if (skipped != NULL)
		UT_ASSERT(strtoull(skipped + strlen("trace_critical_skipped="), NULL, 10) > 0);
}

UT_TEST(log_error_after_reservation_keeps_original_slot_cleanup)
{
	run_scenario(10, true);
	UT_ASSERT(caught_error && error_code == ERRCODE_OUT_OF_MEMORY);
	UT_ASSERT_EQ(releases, 1);
	UT_ASSERT_EQ(sends, 0);
	UT_ASSERT(!fixture_backend.slots[0].in_use);
}

/* A reply that never arrives is not a verdict.  While the heartbeat layer
 * still counts the holder as a peer, the reader hands its exact reservation
 * back to the caller's retry boundary instead of failing the transaction. */
UT_TEST(lost_reply_from_live_holder_rearms_without_error)
{
	run_scenario(0, false);
	UT_ASSERT(!caught_error);
	UT_ASSERT(!result && retry_denied);
	UT_ASSERT_EQ(sends, 1); UT_ASSERT_EQ(releases, 1); UT_ASSERT_EQ(installs, 0);
	UT_ASSERT_EQ(cv_waits, 1);
	UT_ASSERT(!fixture_backend.slots[0].in_use);

	next_holder_state = CLUSTER_CSSD_PEER_SUSPECTED;
	run_scenario(0, false);
	UT_ASSERT(!caught_error && !result && retry_denied && releases == 1 && installs == 0);
}

UT_TEST(lost_reply_rearm_is_visible_in_the_trace)
{
	run_scenario(0, true);
	UT_ASSERT(!caught_error && retry_denied && releases == 1);
	UT_ASSERT(strstr(logs, "event=wait.timeout") != NULL);
	UT_ASSERT(strstr(logs, "reply_known=0 status=-1") != NULL);
	UT_ASSERT(strstr(logs, "event=request.finish") != NULL);
	UT_ASSERT(strstr(logs, "retry_denied=1") != NULL);
}

/* A holder that keeps answering "cannot ship right now" past the bounded
 * in-place budget is still alive and still the exact authority: wait. */
UT_TEST(exhausted_holder_refusal_from_live_holder_rearms_without_error)
{
	run_scenario(11, false);
	UT_ASSERT(!caught_error);
	UT_ASSERT(!result && retry_denied);
	UT_ASSERT_EQ(sends, 2); UT_ASSERT_EQ(releases, 1); UT_ASSERT_EQ(installs, 0);
	/* The holder logs its own refusals; the requester adds no line per round. */
	UT_ASSERT_EQ(strlen(logs), 0);
}

/* Membership change ends the wait: a DEAD holder cannot answer, so the
 * original fail-closed terminal stays for both miss shapes. */
UT_TEST(dead_holder_keeps_the_fail_closed_terminal)
{
	next_holder_state = CLUSTER_CSSD_PEER_DEAD;
	run_scenario(0, false);
	UT_ASSERT(caught_error && !retry_denied && releases == 1 && installs == 0);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT(strstr(error_detail, "attempts=1 last_status=-1") != NULL);

	next_holder_state = CLUSTER_CSSD_PEER_DEAD;
	run_scenario(11, false);
	UT_ASSERT(caught_error && !retry_denied && releases == 1 && installs == 0);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT(strstr(error_detail, "attempts=2 last_status=6") != NULL);
}

/* An authoritative refusal is never converted into a wait. */
UT_TEST(lost_write_denial_stays_terminal_for_a_live_holder)
{
	run_scenario(12, false);
	UT_ASSERT(caught_error && !retry_denied && releases == 1 && installs == 0);
	UT_ASSERT_EQ(error_code, ERRCODE_FEATURE_NOT_SUPPORTED);
	UT_ASSERT(strstr(error_detail, "last_status=12") != NULL);
}

/* The wait is observable without the diagnostic trace: exactly one line per
 * re-armed request, none on the fail-closed terminal or on success. */
UT_TEST(rearm_logs_one_line_without_the_trace)
{
	static const char line[] = "not obtained yet; request re-armed";
	const char *first;

	run_scenario(0, false);
	first = strstr(logs, line);
	UT_ASSERT(!caught_error && retry_denied);
	UT_ASSERT(first != NULL);
	if (first != NULL)
		UT_ASSERT(strstr(first + strlen(line), line) == NULL);
	UT_ASSERT(strstr(error_detail, "attempts=1 last_status=-1") != NULL);
	UT_ASSERT(strstr(error_detail, "relNumber=16388 fork=0 block=137") != NULL);

	run_scenario(1, false);
	UT_ASSERT(!caught_error && installs == 1 && strlen(logs) == 0);

	/* The holder verdict is consulted only for a miss, never on the hot path. */
	UT_ASSERT_EQ(peer_state_queries, 0);
}

UT_TEST(frozen_current_does_not_send_or_install)
{
	run_scenario(FROZEN_BEFORE_SEND, false);
	UT_ASSERT(!caught_error && retry_denied && sends == 0 && installs == 0);
}
UT_TEST(close_after_send_preserves_buffer_and_releases_original_slot)
{
	run_scenario(FROZEN_AFTER_REPLY, false);
	UT_ASSERT(!caught_error && retry_denied && sends == 1 && releases == 1 && installs == 0);
}
UT_TEST(current_reply_cannot_cross_request_epoch)
{
	for (int which = EPOCH_CHANGED_AFTER_REPLY; which <= WRONG_REPLY_EPOCH; which++) {
		run_scenario(which, false);
		UT_ASSERT(!caught_error && retry_denied && sends == 1 && releases == 1 && installs == 0);
	}
}

UT_TEST(close_while_waiting_for_content_lock_prevents_first_byte)
{
	PGAlignedBlock original;
	memset(original.data, 0xa7, BLCKSZ);
	run_scenario(FROZEN_AT_CONTENT_LOCK, false);
	UT_ASSERT(!caught_error && retry_denied && sends == 1 && releases == 1 && installs == 0);
	UT_ASSERT_EQ(memcmp(image.data, original.data, BLCKSZ), 0);
	UT_ASSERT_EQ(lock_depth, 0);
}

int
main(void)
{
	UT_PLAN(23);
	UT_RUN(close_while_waiting_for_content_lock_prevents_first_byte);
	UT_RUN(frozen_current_does_not_send_or_install);
	UT_RUN(close_after_send_preserves_buffer_and_releases_original_slot);
	UT_RUN(current_reply_cannot_cross_request_epoch);
	UT_RUN(shared_holder_grant_cannot_satisfy_a_remote_x_read_image);
	UT_RUN(default_off_retains_timeout_and_silence);
	UT_RUN(timeout_is_observer_absence_not_server_verdict);
	UT_RUN(success_preserves_one_shot_and_exact_identity);
	UT_RUN(checksum_failure_preserves_refusal_and_values);
	UT_RUN(pending_denial_returns_original_rearm_disposition);
	UT_RUN(enqueue_refusal_and_error_cleanup_are_distinct);
	UT_RUN(install_error_releases_once_without_claiming_install);
	UT_RUN(displaced_authority_never_reserves_or_sends);
	UT_RUN(durable_downgrade_result_is_unchanged);
	UT_RUN(retry_uses_new_request_and_same_operation_parent);
	UT_RUN(critical_trace_gap_is_disclosed_after_safe_reentry);
	UT_RUN(log_error_after_reservation_keeps_original_slot_cleanup);
	UT_RUN(lost_reply_from_live_holder_rearms_without_error);
	UT_RUN(lost_reply_rearm_is_visible_in_the_trace);
	UT_RUN(exhausted_holder_refusal_from_live_holder_rearms_without_error);
	UT_RUN(dead_holder_keeps_the_fail_closed_terminal);
	UT_RUN(lost_write_denial_stays_terminal_for_a_live_holder);
	UT_RUN(rearm_logs_one_line_without_the_trace);
	UT_DONE();
	return ut_failed_count > 0 ? 1 : 0;
}

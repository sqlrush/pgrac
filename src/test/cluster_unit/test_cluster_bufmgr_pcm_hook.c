/*-------------------------------------------------------------------------
 *
 * test_cluster_bufmgr_pcm_hook.c
 *	  Unit tests for the spec-2.31 bufmgr LockBuffer PCM hook structure.
 *
 *	  spec-2.31 inserts a PGRAC MODIFICATIONS block into bufmgr.c's
 *	  LockBuffer body: PCM acquire-before-LWLock (HC64), LWLockAcquire
 *	  wrapped in PG_TRY/PG_CATCH that releases PCM on error (HC66), and
 *	  PCM release-after-LWLock on UNLOCK (HC65 reverse order).  We can't
 *	  link the full PG bufmgr in a unit test, so this binary mirrors the
 *	  hook structure in a fake_LockBuffer wrapper and asserts the
 *	  ordering / gate / success-path / failure-path / local-buffer / two
 *	  disable-mode invariants (L1-L8).
 *
 *	  L1  cluster_pcm_is_active() truth table (enabled/node_id/peers/max_entries)
 *	  L2  PCM acquire fires before LWLock acquire (call_log order)
 *	  L3  PCM release fires after LWLock release (reverse order)
 *	  L4  success path:  buf->buffer_type = SCUR / XCUR; pcm_state = S / X
 *	  L5  ereport at LWLock acquire:  PCM released via PG_CATCH;
 *	       buf->buffer_type unchanged
 *	  L6  is_local=true:  hook skipped entirely
 *	  L7  cluster_enabled=false:  hook skipped (gate Layer 2)
 *	  L8  cluster_pcm_grd_max_entries=0:  cluster_pcm_is_active()=false → skipped
 *	  L9  unlock without prior PCM ownership skips PCM release
 *
 *	  Links the sectioned PCM product source so real acquire/release behavior is
 *	  exercised;  PG-runtime stubs (ShmemInit*, LWLock*, hash_*, CV*) mirror
 *	  the same stub family used by test_cluster_pcm_lock.c.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_bufmgr_pcm_hook.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "miscadmin.h"

#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_buffer_desc.h"
#include "cluster/cluster_content_trace.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_gcs_block.h" /* spec-4.7 D1 — ClusterGcsBlockPhase + phase_for_tag proto */
#include "cluster/cluster_guc.h"
#include "cluster/cluster_inject.h"
#include "cluster/cluster_ic_tier1.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_lms.h"
#include "cluster/cluster_pcm_lock.h"
#include "cluster/cluster_pcm_x_bufmgr.h"
#include "cluster/cluster_page_stable_base.h"
#include "cluster/cluster_pi_rebuild.h"
#include "cluster/cluster_pi_write.h"
#include "cluster/cluster_shmem.h"
#include "cluster/cluster_sf_dep.h"
#include "cluster/cluster_wait_graph.h"
#include "cluster/cluster_wal_thread.h"
#include "storage/backendid.h" /* spec-6.14 D9 amend — MyBackendId stub */
#include "storage/buf_internals.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/hsearch.h"
#include "utils/timeout.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include <setjmp.h>

#undef printf

#include "unit_test.h"


UT_DEFINE_GLOBALS();

#include "test_cluster_bufmgr_pcm_identity.inc"
#include "test_cluster_pcm_source_owner_layout.inc"
#include "test_cluster_pcm_stop_fields.inc"


/* ============================================================
 * PG-runtime stubs + fake shared HTAB (mirrors test_cluster_pcm_lock.c).
 * ============================================================ */

int cluster_node_id = 0;
int NBuffers = 0;
int MaxBackends = 1; /* No native read-grant episode in this tag-only fixture. */
PROC_HDR *ProcGlobal = NULL;
PGPROC *MyProc = NULL;
int cluster_lms_workers = 1; /* Real shard mapper, one local wake destination. */
int cluster_injection_armed_count = 0;
int cluster_gcs_reply_timeout_ms = 1;
bool cluster_enabled = true; /* PGRAC: spec-2.31 D2 helper depends on this */
bool IsUnderPostmaster = false;
BackendType MyBackendType = B_BACKEND;
AuxProcType MyAuxProcType = NotAnAuxProcess;
volatile sig_atomic_t ProcDiePending = false;
volatile uint32 InterruptHoldoffCount = 0;
volatile uint32 CritSectionCount = 0;

/* One backend runs every case and retains its original exit registration. */
static pg_on_exit_callback wait_cleanup;
static Datum wait_cleanup_arg;
static unsigned int exit_registrations;
static struct StopPcmEntryLayout *exiting_wait;
static sigjmp_buf exit_return;
static unsigned int sleep_cancels;

void
before_shmem_exit(pg_on_exit_callback callback, Datum arg)
{
	UT_ASSERT(wait_cleanup == NULL);
	UT_ASSERT(callback != NULL);
	UT_ASSERT_EQ(arg, (Datum)0);
	wait_cleanup = callback;
	wait_cleanup_arg = arg;
	exit_registrations++;
}

void
cancel_before_shmem_exit(pg_on_exit_callback callback pg_attribute_unused(),
						 Datum arg pg_attribute_unused())
{
	/* No per-acquisition exit slot exists in this fixture. */
	abort();
}

/* Observation is OFF; no content-owner registry is supplied by this fixture. */
void
cluster_content_trace_wait_set(ClusterContentTraceWait kind pg_attribute_unused(),
							   const ClusterWaitTrace *row pg_attribute_unused())
{
	abort(); /* Enabling observation needs the real owner/registry fixture. */
}

void
cluster_content_trace_wait_clear(ClusterContentTraceWait kind)
{
	/* Normal PCM wait-context cleanup also clears an unarmed observation. */
	UT_ASSERT_EQ(kind, CLCONTENT_PCM);
	UT_ASSERT(!cluster_trace_tx_identity);
}

/* No shared reconfiguration or DATA receipt is supplied by this lock-order
 * fixture. Actual receipt/physical owners run in test_cluster_page_data. */
bool
cluster_ko_directory_drop_retired_v3(RelFileLocator locator pg_attribute_unused())
{
	/* No committed object identity is supplied by this legacy hook fixture. */
	return false;
}

bool
cluster_ko_local_drop_discard_current_v4(RelFileLocator locator)
{
	return cluster_ko_directory_drop_retired_v3(locator);
}

bool
cluster_wal_thread_current_v2_ref(ClusterWalSourceRef *out)
{
	memset(out, 0, sizeof(*out));
	return false;
}
bool
cluster_page_wal_ref_retain_v1(const ClusterPageWalBindingV1 *binding pg_attribute_unused(),
							   ClusterPageWalRefV1 *out pg_attribute_unused())
{
	return false;
}
bool
cluster_page_wal_ref_read_v1(const ClusterPageWalRefV1 *ref pg_attribute_unused(),
							 RelFileLocator locator pg_attribute_unused(),
							 ForkNumber forknum pg_attribute_unused(),
							 BlockNumber blockno pg_attribute_unused(),
							 ClusterPageWalBindingV1 *out)
{
	memset(out, 0, sizeof(*out));
	return false;
}
bool
cluster_page_wal_ref_release_v1(ClusterPageWalRefV1 *ref)
{
	/* Zero carries no reference. A live reference would require the real pool. */
	ClusterPageWalRefV1 empty = { 0 };
	return ref != NULL && memcmp(ref, &empty, sizeof(empty)) == 0;
}
bool
cluster_page_wal_same_mutation_v1(const ClusterPageWalBindingV1 *a pg_attribute_unused(),
								  const ClusterPageWalBindingV1 *b pg_attribute_unused())
{
	return false;
}
bool
cluster_page_data_covers_local_pi_v1(const ClusterPageDataReceiptV1 *receipt pg_attribute_unused(),
									 const RfPageOnlinePlanV1 *plan pg_attribute_unused(),
									 const ClusterWalSourceRef *sources pg_attribute_unused(),
									 uint32 count pg_attribute_unused(),
									 const ClusterPcmLocalPiSnapshotV1 *local pg_attribute_unused())
{
	return false;
}
bool
cluster_page_structural_pi_proof_v2(const ClusterPageStructuralReceiptV2 *receipt
										pg_attribute_unused(),
									ClusterPcmPiWriteCutV1 *x pg_attribute_unused(),
									ClusterPcmPiStorageCutV1 *s pg_attribute_unused())
{
	/* This buffer/PCM fixture has no completed structural owner. */
	return false;
}
bool
cluster_page_structural_covers_local_pi_v2(
	const ClusterPageStructuralReceiptV2 *receipt pg_attribute_unused(),
	const ClusterPcmLocalPiSnapshotV1 *local pg_attribute_unused())
{
	return false;
}
bool
cluster_page_structural_pi_ack_read_v2(
	const ClusterPiStructuralAckV2 *ack pg_attribute_unused(),
	const ClusterPageStructuralReceiptV2 *receipt pg_attribute_unused(), int32 *out_node)
{
	if (out_node != NULL)
		*out_node = -1;
	return false;
}
uint64
cluster_ic_tier1_resource_x_stream_generation(int32 peer pg_attribute_unused(),
											  int channel pg_attribute_unused())
{
	return 0;
}
bool
cluster_sf_peer_capability_word_sample(int32 peer pg_attribute_unused(),
									   uint32 required pg_attribute_unused(), uint32 *cap,
									   uint32 *generation)
{
	*cap = *generation = 0;
	return false;
}

uint64
cluster_qvotec_get_self_incarnation(void)
{
	return 31;
}
int
cluster_gcs_lookup_master_static(BufferTag tag pg_attribute_unused())
{
	return cluster_node_id;
}
bool
cluster_grd_pi_rebuild_blocked_v1(BufferTag tag pg_attribute_unused())
{
	return cluster_shared_config;
}
bool
cluster_grd_pi_rebuild_current_v1(const ClusterGrdPiRebuildCutV1 *cut pg_attribute_unused())
{
	return false;
}
int
cluster_grd_block_redeclare_state_v1(BufferTag tag pg_attribute_unused(),
									 uint64 epoch pg_attribute_unused(), uint64 *hash)
{
	*hash = 0;
	return -1;
}
bool
cluster_page_data_pi_proof_v1(const ClusterPageDataReceiptV1 *receipt pg_attribute_unused(),
							  const RfPageOnlinePlanV1 *plan pg_attribute_unused(),
							  const ClusterWalSourceRef *sources pg_attribute_unused(),
							  uint32 count pg_attribute_unused(), ClusterPcmPiWriteCutV1 *out)
{
	memset(out, 0, sizeof(*out));
	return false;
}
bool
cluster_page_data_pi_storage_proof_v1(const ClusterPageDataReceiptV1 *receipt pg_attribute_unused(),
									  const RfPageOnlinePlanV1 *plan pg_attribute_unused(),
									  const ClusterWalSourceRef *sources pg_attribute_unused(),
									  uint32 count pg_attribute_unused(),
									  ClusterPcmPiStorageCutV1 *out)
{
	memset(out, 0, sizeof(*out));
	return false;
}
bool
cluster_page_data_pi_ack_read_v1(const ClusterPiPhysicalAckV1 *ack pg_attribute_unused(),
								 const ClusterPageDataReceiptV1 *receipt pg_attribute_unused(),
								 int32 *out_node)
{
	*out_node = -1;
	return false;
}

bool
cluster_normal_stop_service_new_work(bool modifies_data pg_attribute_unused())
{
	/* The fixture models an open service, never a normal-stop episode. */
	return true;
}

bool
cluster_normal_stop_pi_retirement_allowed(void)
{
	return false;
}

int
s_lock(volatile slock_t *lock, const char *file pg_attribute_unused(),
	   int line pg_attribute_unused(), const char *func pg_attribute_unused())
{
	while (TAS_SPIN(lock))
		;
	return 0;
}

uint64
cluster_lms_get_shard_master_generation(void)
{
	return (UINT64_C(1) << 32) | UINT64_C(1);
}

void
cluster_lms_wakeup(int worker_id pg_attribute_unused())
{}

bool
cluster_lms_outbound_resource_x_transport_snapshot(ClusterLmsResourceXTransportSnapshot *out)
{
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	return false;
}

ResourceXSidecarNeutralizeResult
cluster_bufmgr_resource_x_neutralize_exact(const BufferTag *tag pg_attribute_unused(),
										   uint64 old_formation pg_attribute_unused(),
										   uint64 acquisition_generation pg_attribute_unused())
{
	return RESOURCE_X_SIDECAR_NEUTRALIZED;
}

/* spec-4.7a D2 — the bufmgr PCM hook reads this GUC to decide hold-until-revoked
 * (preserve buf->pcm_state on content-lock unlock).  Stubbed ON (production
 * default) so these tests exercise the preserve path; that path is single-node
 * honest (local buf->pcm_state retention, no peer liveness needed). */
bool cluster_gcs_block_local_cache = true;

/* spec-6.12a stubs — the local-master S->X upgrade branch is wave-gated off
 * (cluster_read_scache default false), so it is inert here; provide inert
 * link-surface satisfaction.  Real coverage is t/352 (2-node). */
bool cluster_read_scache = false;

bool cluster_gcs_block_local_x_upgrade(BufferTag tag);
bool
cluster_gcs_block_local_x_upgrade(BufferTag tag pg_attribute_unused())
{
	return false;
}

bool cluster_gcs_block_local_x_upgrade_until(BufferTag tag, TimestampTz deadline, bool *expired);
bool
cluster_gcs_block_local_x_upgrade_until(BufferTag tag, TimestampTz deadline pg_attribute_unused(),
										bool *expired)
{
	if (expired != NULL)
		*expired = false;
	return cluster_gcs_block_local_x_upgrade(tag);
}

/* spec-4.7a D4 — cluster_pcm_lock.o now references cluster_cssd_get_peer_state
 * (the other-live-holder gate).  This test links cluster_pcm_lock.o, so it
 * must provide the symbol; return ALIVE (this test does not exercise the D4
 * gate, only the bufmgr PCM hook).  Mirrors test_cluster_grd.c's stub. */
uint64 cluster_cssd_get_dead_generation(void);
uint64
cluster_cssd_get_dead_generation(void)
{
	return 0;
}

int /* ClusterCssdPeerState */
cluster_cssd_get_peer_state(int32 peer_id pg_attribute_unused())
{
	return 0; /* CLUSTER_CSSD_PEER_ALIVE */
}

/*
 * spec-4.7 D1 (L238) — cluster_pcm_lock.o's acquire_buffer now opens with a
 * RECOVERING gate referencing cluster_gcs_block_phase_for_tag,
 * cluster_gcs_block_recovery_wait_ms and CHECK_FOR_INTERRUPTS.  This test
 * links cluster_pcm_lock.o but not cluster_gcs_block.o / cluster_guc.o /
 * postmaster core.  phase_for_tag → NORMAL keeps the gate a no-op so the
 * bufmgr PCM hook tests exercise the local hold-until-revoked path, not the
 * recovery path (covered e2e by t/251).
 */
volatile sig_atomic_t InterruptPending = false;
void ProcessInterrupts(void);
void
ProcessInterrupts(void)
{}
int cluster_gcs_block_recovery_wait_ms = 200;
ClusterGcsBlockPhase
cluster_gcs_block_phase_for_tag(BufferTag tag pg_attribute_unused())
{
	return GCS_BLOCK_NORMAL;
}

/* spec-4.7 D3 (L238) — rebuild fn's not-double-X branch references this 4.6
 * counter via cluster_pcm_lock.o;  stub no-op. */
void cluster_grd_inc_block_path_failclosed(void);
void
cluster_grd_inc_block_path_failclosed(void)
{}

static ClusterConf fake_cluster_conf = {
	.magic = PGRAC_CLUSTER_CONF_MAGIC,
	.node_count = 2,
};
ClusterConf *ClusterConfShmem = &fake_cluster_conf;

static uint32 ut_wait_event_info_storage = 0;
uint32 *my_wait_event_info = &ut_wait_event_info_storage;

#define FAKE_PCM_MAX_ENTRIES 8

static union {
	uint64 force_align;
	/* Sized above sizeof(ClusterPcmShared): the S3-forensics step-1b
	 * per-tag watermark provenance table (8192 x 64B slots + lock) grew
	 * the header past 512KB;  the fake ShmemInitStruct asserts fit. */
	char data[1048576];
} fake_pcm_header;

/* malloc alignment and the production HASHCTL size, without a stale ABI copy. */
static void *fake_pcm_entries[FAKE_PCM_MAX_ENTRIES];

static char fake_pcm_htab_token;
static bool fake_pcm_header_found = false;
static long fake_pcm_entry_count = 0;
static long fake_pcm_entry_max = 0;
static Size fake_pcm_keysize = 0;
static Size fake_pcm_entrysize = 0;
static LWLock *fake_lwlock_held = NULL;
static LWLockMode fake_lwlock_mode = LW_EXCLUSIVE;

/* Order tracking — each call appends a tag to call_log so tests can
 * assert ordering of PCM-vs-LWLock acquire/release. */
#define CALL_LOG_MAX 32
static int call_log_len = 0;
static const char *call_log[CALL_LOG_MAX];

static void
call_log_push(const char *tag)
{
	if (call_log_len < CALL_LOG_MAX)
		call_log[call_log_len++] = tag;
}

void
ExceptionalCondition(const char *conditionName pg_attribute_unused(),
					 const char *fileName pg_attribute_unused(),
					 int lineNumber pg_attribute_unused())
{
	abort();
}

/* spec-4.6a Amendment v1.2 (R5): linker-only exception-stack stubs (the
 * linked cluster_pcm_lock.o now wraps the S->X upgrade in PG_TRY). */
sigjmp_buf *PG_exception_stack = NULL;
ErrorContextCallback *error_context_stack = NULL;

void
pg_re_throw(void)
{
	abort();
}

static BufferTag
make_tag(uint32 blockno)
{
	BufferTag tag;

	memset(&tag, 0, sizeof(tag));
	tag.spcOid = 1663;
	tag.dbOid = 1;
	tag.relNumber = 200;
	tag.forkNum = MAIN_FORKNUM;
	tag.blockNum = blockno;
	return tag;
}

void *
ShmemInitStruct(const char *name pg_attribute_unused(), Size size pg_attribute_unused(),
				bool *foundPtr)
{
	Assert(size <= sizeof(fake_pcm_header.data));
	*foundPtr = fake_pcm_header_found;
	fake_pcm_header_found = true;
	return fake_pcm_header.data;
}

HTAB *
ShmemInitHash(const char *name pg_attribute_unused(), long init_size pg_attribute_unused(),
			  long max_size, HASHCTL *infoP, int hash_flags pg_attribute_unused())
{
	Assert((hash_flags & HASH_ELEM) != 0);
	Assert(infoP->entrysize >= infoP->keysize);
	Assert(max_size <= FAKE_PCM_MAX_ENTRIES);
	fake_pcm_keysize = infoP->keysize;
	fake_pcm_entrysize = infoP->entrysize;
	fake_pcm_entry_max = max_size;
	fake_pcm_entry_count = 0;
	for (long i = 0; i < FAKE_PCM_MAX_ENTRIES; i++) {
		free(fake_pcm_entries[i]);
		fake_pcm_entries[i] = i < max_size ? calloc(1, infoP->entrysize) : NULL;
		if (i < max_size && fake_pcm_entries[i] == NULL)
			abort();
	}
	return (HTAB *)&fake_pcm_htab_token;
}

void *
hash_search(HTAB *hashp pg_attribute_unused(), const void *keyPtr, HASHACTION action,
			bool *foundPtr)
{
	long i;

	Assert(fake_pcm_keysize > 0);

	for (i = 0; i < fake_pcm_entry_count; i++) {
		char *entry = fake_pcm_entries[i];

		if (memcmp(entry, keyPtr, fake_pcm_keysize) == 0) {
			if (foundPtr != NULL)
				*foundPtr = true;
			return entry;
		}
	}

	if (action != HASH_ENTER && action != HASH_ENTER_NULL) {
		if (foundPtr != NULL)
			*foundPtr = false;
		return NULL;
	}

	if (fake_pcm_entry_count >= fake_pcm_entry_max) {
		if (action == HASH_ENTER_NULL) {
			if (foundPtr != NULL)
				*foundPtr = false;
			return NULL;
		}
		Assert(false);
	}

	memcpy(fake_pcm_entries[fake_pcm_entry_count], keyPtr, fake_pcm_keysize);
	if (foundPtr != NULL)
		*foundPtr = false;
	return fake_pcm_entries[fake_pcm_entry_count++];
}

long
hash_get_num_entries(HTAB *hashp pg_attribute_unused())
{
	return fake_pcm_entry_count;
}

void
hash_seq_init(HASH_SEQ_STATUS *status, HTAB *hashp pg_attribute_unused())
{
	status->curBucket = 0;
	status->hashp = NULL;
}

void *
hash_seq_search(HASH_SEQ_STATUS *status)
{
	if (status->curBucket >= (uint32)fake_pcm_entry_count)
		return NULL;
	return fake_pcm_entries[status->curBucket++];
}

void
hash_seq_term(HASH_SEQ_STATUS *status pg_attribute_unused())
{}

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche_id pg_attribute_unused())
{}

bool
LWLockAcquire(LWLock *lock, LWLockMode mode)
{
	fake_lwlock_held = lock;
	fake_lwlock_mode = mode;
	return true;
}

bool
LWLockConditionalAcquire(LWLock *lock, LWLockMode mode)
{
	return LWLockAcquire(lock, mode);
}

void
LWLockRelease(LWLock *lock)
{
	if (fake_lwlock_held == lock)
		fake_lwlock_held = NULL;
}

bool
LWLockHeldByMeInMode(LWLock *lock, LWLockMode mode)
{
	return fake_lwlock_held == lock && fake_lwlock_mode == mode;
}

void
ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *context)
{
	if (fake_lwlock_held != NULL)
		callback(fake_lwlock_held, fake_lwlock_mode, context);
}

void
SetLatch(Latch *latch)
{
	latch->is_set = true;
}

uint64
cluster_epoch_get_current(void)
{
	return 17;
}

TimestampTz
GetCurrentTimestamp(void)
{
	return (TimestampTz)0;
}

bool
get_timeout_active(TimeoutId id pg_attribute_unused())
{
	return false;
}

TimestampTz
get_timeout_finish_time(TimeoutId id pg_attribute_unused())
{
	return 0;
}

Size
add_size(Size s1, Size s2)
{
	return s1 + s2;
}

Size
mul_size(Size s1, Size s2)
{
	return s1 * s2;
}

void
cluster_shmem_register_region(const ClusterShmemRegion *region pg_attribute_unused())
{}

void
cluster_injection_run(const char *name pg_attribute_unused())
{}

/* PGRAC spec-2.32 D5 stubs:  cluster_pcm_lock.c calls cluster_gcs helpers
 * from each mutation entry point.  Test fixture forces local path. */
int
cluster_gcs_lookup_master(BufferTag tag pg_attribute_unused())
{
	return cluster_node_id;
}

void
cluster_gcs_send_transition_and_wait(BufferTag tag pg_attribute_unused(),
									 PcmLockTransition trans pg_attribute_unused(),
									 int master_node pg_attribute_unused())
{
	abort();
}

bool
cluster_gcs_try_send_transition_and_wait(BufferTag tag pg_attribute_unused(),
										 PcmLockTransition trans pg_attribute_unused(),
										 int master_node pg_attribute_unused())
{
	abort();
}

bool
cluster_gcs_block_resource_x_local_s_barrier_active(BufferTag tag pg_attribute_unused())
{
	return false;
}

/* spec-2.33 D3 stub:  data-plane sender unreachable in this fixture. */
bool
cluster_gcs_send_block_request_and_wait(struct BufferDesc *buf pg_attribute_unused(),
										PcmLockTransition trans pg_attribute_unused(),
										int master_node pg_attribute_unused(),
										bool clean_eligible pg_attribute_unused(),
										bool *out_retry_denied pg_attribute_unused())
{
	abort();
}

/* spec-5.2 D2 sub-case B stub: local-master read-image forward unreachable. */
bool
cluster_gcs_local_master_read_image_and_wait(
	struct BufferDesc *buf pg_attribute_unused(),
	const PcmAuthoritySnapshot *expected pg_attribute_unused(),
	bool force_one_shot pg_attribute_unused(), bool *out_retry_denied pg_attribute_unused())
{
	abort();
}

/* spec-5.2 D11 stub: local-master X-transfer forward unreachable in this unit. */
bool
cluster_gcs_local_master_x_transfer_and_wait(
	struct BufferDesc *buf pg_attribute_unused(),
	const PcmAuthoritySnapshot *expected pg_attribute_unused(),
	bool clean_eligible pg_attribute_unused(), bool *out_retry_denied pg_attribute_unused())
{
	abort();
}

/* spec-2.35 D3 stub for HC110 master_holder lifecycle counter bump. */
void
cluster_gcs_block_bump_master_holder_lifecycle(void)
{}

/* GCS-race round-4c FUNC-1 stub: the tag-only local-master grant tail calls
 * the storage-fallback SCN verify.  The standalone fixture has no
 * ClusterGcsBlockShared / no watermark (query returns InvalidScn), so the
 * real helper would short-circuit to a no-op — mirror that here. */
void
cluster_gcs_block_fallback_verify_refresh(struct BufferDesc *buf pg_attribute_unused(),
										  BufferTag tag pg_attribute_unused(),
										  SCN expected_scn pg_attribute_unused())
{}

Size
hash_estimate_size(long num_entries, Size entry_size)
{
	return num_entries * entry_size;
}

void
ConditionVariableInit(ConditionVariable *cv pg_attribute_unused())
{}

void
ConditionVariablePrepareToSleep(ConditionVariable *cv pg_attribute_unused())
{}

static void
exit_during_sleep(ConditionVariable *cv)
{
	unsigned int cancels_before = sleep_cancels;

	UT_ASSERT(exiting_wait != NULL && cv == &exiting_wait->wait_cv);
	if (exiting_wait == NULL || cv != &exiting_wait->wait_cv)
		abort();
	UT_ASSERT_EQ(pg_atomic_read_u32(&exiting_wait->pin_count), 2);
	UT_ASSERT_EQ(pg_atomic_read_u32(&exiting_wait->wait_refcount), 1);
	wait_cleanup(0, wait_cleanup_arg);
	UT_ASSERT_EQ(pg_atomic_read_u32(&exiting_wait->pin_count), 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&exiting_wait->wait_refcount), 0);
	wait_cleanup(0, wait_cleanup_arg);
	UT_ASSERT_EQ(sleep_cancels, cancels_before + 1);
	/* A process exit bypasses the acquisition's PG_FINALLY. */
	siglongjmp(exit_return, 1);
}

void
ConditionVariableSleep(ConditionVariable *cv, uint32 wait_event_info pg_attribute_unused())
{
	exit_during_sleep(cv);
}

bool
ConditionVariableTimedSleep(ConditionVariable *cv, long timeout pg_attribute_unused(),
							uint32 wait_event_info pg_attribute_unused())
{
	if (exiting_wait != NULL)
		exit_during_sleep(cv);
	return true;
}

ConditionVariableWaitResult
ConditionVariableTimedSleepWithCheck(ConditionVariable *cv, long timeout, uint32 event,
									 bool (*stop_wait)(void *), void *arg)
{
	if (stop_wait != NULL && stop_wait(arg))
		return CV_WAIT_STOPPED;
	if (timeout < 0) {
		ConditionVariableSleep(cv, event);
		return CV_WAIT_SIGNALED;
	}
	return ConditionVariableTimedSleep(cv, timeout, event) ? CV_WAIT_TIMED_OUT : CV_WAIT_SIGNALED;
}

bool
ConditionVariableCancelSleep(void)
{
	sleep_cancels++;
	return false;
}

void
ConditionVariableBroadcast(ConditionVariable *cv pg_attribute_unused())
{}

void
ConditionVariableSignal(ConditionVariable *cv pg_attribute_unused())
{}

void *
ShmemAllocUnlocked(Size size pg_attribute_unused())
{
	abort();
}

/* PG ereport stubs — cluster_pcm_lock.o references errstart/errfinish/etc.
 * for ERROR paths that none of these tests trigger (we control the gate
 * conditions explicitly). */
bool
errstart(int elevel, const char *domain pg_attribute_unused())
{
	return elevel >= ERROR;
}

bool
errstart_cold(int elevel, const char *domain)
{
	return errstart(elevel, domain);
}

void
errfinish(const char *filename pg_attribute_unused(), int lineno pg_attribute_unused(),
		  const char *funcname pg_attribute_unused())
{
	abort();
}

int
errcode(int sqlerrcode pg_attribute_unused())
{
	return 0;
}

int
errmsg(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errhint(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

int
errdetail(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}

/* spec-6.14 D9 amend: acquire_buffer's no-backend-identity guard reads
 * MyBackendId; a valid id (1) keeps the historical acquire paths open. */
BackendId MyBackendId = 1;

/* ============================================================
 * Minimal mock BufferDesc with just the fields the hook touches.
 *
 *	The real bufmgr.c LockBuffer reads buf->tag and writes
 *	buf->buffer_type / buf->pcm_state.  These are the only fields the
 *	spec-2.31 D3 hook touches.
 * ============================================================ */
typedef struct MockBufferDesc {
	BufferTag tag;
	uint8 buffer_type;
	uint8 pcm_state;
} MockBufferDesc;

#define BUFFER_LOCK_UNLOCK 0
#define BUFFER_LOCK_SHARE 1
#define BUFFER_LOCK_EXCLUSIVE 2

/* Test-controlled toggle to force the ereport branch at LWLock acquire. */
static bool fake_ereport_at_lwlock = false;

/* bufpage.h PageSetLSN merged-window hook globals (spec-4.5a §3.3b):
 * normally defined by cluster_recovery_merge.c, which this standalone
 * binary does not link.  Inactive stubs keep the inline's window gate
 * permanently false here. */
bool cluster_recmerge_window_active = false;
uint64 cluster_recmerge_window_scn = 0;
uint64 cluster_recmerge_window_own_lsn = 0;
bool cluster_recmerge_apply_foreign = false;

/* ============================================================
 * Fake LockBuffer wrapper — mirrors spec-2.31 D3 hook body verbatim.
 *
 *	Returns 0 on success, 1 on ereport caught.  Tests use 1 to verify
 *	HC66 PG_CATCH cleanup behavior without triggering real ereport
 *	(which would tear down the process).
 * ============================================================ */
static int
fake_LockBuffer(MockBufferDesc *buf, int mode, bool is_local)
{
	bool pcm_acquired = false;
	PcmLockMode pcm_mode = PCM_LOCK_MODE_N;

	if (is_local)
		return 0; /* HC68: local buffer skip */

	/* HC64: PCM acquire before LWLock acquire. */
	if (mode != BUFFER_LOCK_UNLOCK && cluster_pcm_is_active()) {
		pcm_mode = (mode == BUFFER_LOCK_SHARE) ? PCM_LOCK_MODE_S : PCM_LOCK_MODE_X;
		cluster_pcm_lock_acquire(buf->tag, pcm_mode);
		call_log_push("PCM-acquire");
		pcm_acquired = true;
	}

	if (mode == BUFFER_LOCK_UNLOCK) {
		call_log_push("LWLock-release");
	} else {
		/* Mimics the PG_TRY/PG_CATCH structure of the bufmgr hook;
		 * fake_ereport_at_lwlock=true simulates the LWLock ereport path. */
		if (fake_ereport_at_lwlock) {
			/* HC66: must release PCM before re-throw. */
			if (pcm_acquired) {
				cluster_pcm_lock_release(buf->tag);
				call_log_push("PCM-release-on-ereport");
			}
			return 1; /* simulated RE_THROW */
		}

		call_log_push("LWLock-acquire");
		if (pcm_acquired) {
			/* HC66 success path: update buffer_type + pcm_state. */
			cluster_buffer_desc_apply_pcm_ownership_fields(&buf->buffer_type, &buf->pcm_state,
														   pcm_mode);
		}
	}

	/* HC65: PCM release after LWLock release, on UNLOCK. */
	if (mode == BUFFER_LOCK_UNLOCK && cluster_pcm_is_active()
		&& buf->pcm_state != (uint8)PCM_STATE_N) {
		cluster_pcm_lock_release(buf->tag);
		call_log_push("PCM-release");
		buf->pcm_state = (uint8)cluster_pcm_lock_query(buf->tag);
	}

	return 0;
}

static void
check_entry_refs(const BufferTag *tag, uint32 expected_pins)
{
	struct StopPcmEntryLayout *entry;

	entry = hash_search((HTAB *)&fake_pcm_htab_token, tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (entry != NULL) {
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pin_count), expected_pins);
		UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	}
}

static void
reset_fixture(void)
{
	memset(&fake_pcm_header, 0, sizeof(fake_pcm_header));
	fake_pcm_header_found = false;
	fake_pcm_entry_count = 0;
	fake_pcm_entry_max = 0;
	fake_pcm_keysize = 0;
	fake_pcm_entrysize = 0;
	fake_lwlock_held = NULL;
	ut_wait_event_info_storage = 0;
	call_log_len = 0;
	fake_ereport_at_lwlock = false;
	cluster_node_id = 0;
	cluster_enabled = true;
	fake_cluster_conf.node_count = 2;
	NBuffers = 4;
	cluster_pcm_grd_max_entries = 4;
	cluster_pcm_grd_init();
}


/* ============================================================
 * Tests L1-L9.
 * ============================================================ */

UT_TEST(test_L1_is_active_triple_gate_truth_table)
{
	/* (cluster_enabled, cluster_node_id, has_peers, max_entries)
	 * → cluster_pcm_is_active(). */
	cluster_enabled = true;
	cluster_node_id = 0;
	fake_cluster_conf.node_count = 2;
	cluster_pcm_grd_max_entries = 4;
	UT_ASSERT(cluster_pcm_is_active());

	cluster_enabled = false;
	UT_ASSERT(!cluster_pcm_is_active());

	cluster_enabled = true;
	cluster_node_id = -1; /* single-node fallback / pgrac.conf not loaded */
	UT_ASSERT(!cluster_pcm_is_active());

	cluster_node_id = 0;
	fake_cluster_conf.node_count = 1;
	UT_ASSERT(!cluster_pcm_is_active());

	fake_cluster_conf.node_count = 2;
	cluster_pcm_grd_max_entries = 0;
	UT_ASSERT(!cluster_pcm_is_active());

	cluster_enabled = false;
	cluster_node_id = -1;
	cluster_pcm_grd_max_entries = 0;
	UT_ASSERT(!cluster_pcm_is_active());
}


UT_TEST(test_L2_pcm_acquired_before_lwlock)
{
	MockBufferDesc buf;
	unsigned int cancels_after_return;

	reset_fixture();
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(101);

	UT_ASSERT_EQ(fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, false), 0);
	UT_ASSERT_EQ(exit_registrations, 1);
	UT_ASSERT(wait_cleanup != NULL);
	cancels_after_return = sleep_cancels;
	wait_cleanup(0, wait_cleanup_arg);
	wait_cleanup(0, wait_cleanup_arg);
	UT_ASSERT_EQ(sleep_cancels, cancels_after_return);
	UT_ASSERT_EQ(cluster_pcm_lock_query(buf.tag), PCM_LOCK_MODE_S);
	check_entry_refs(&buf.tag, 0);
	UT_ASSERT(call_log_len >= 2);
	UT_ASSERT(strcmp(call_log[0], "PCM-acquire") == 0);
	UT_ASSERT(strcmp(call_log[1], "LWLock-acquire") == 0);
}


UT_TEST(test_L3_lwlock_released_before_pcm)
{
	MockBufferDesc buf;

	reset_fixture();
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(102);

	fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, false);
	call_log_len = 0;
	fake_LockBuffer(&buf, BUFFER_LOCK_UNLOCK, false);

	UT_ASSERT(call_log_len >= 2);
	UT_ASSERT(strcmp(call_log[0], "LWLock-release") == 0);
	UT_ASSERT(strcmp(call_log[1], "PCM-release") == 0);
}


UT_TEST(test_L4_success_path_sets_buffer_type_and_pcm_state)
{
	MockBufferDesc buf_s;
	MockBufferDesc buf_x;

	reset_fixture();
	memset(&buf_s, 0, sizeof(buf_s));
	memset(&buf_x, 0, sizeof(buf_x));
	buf_s.tag = make_tag(103);
	buf_x.tag = make_tag(104);

	fake_LockBuffer(&buf_s, BUFFER_LOCK_SHARE, false);
	UT_ASSERT_EQ((int)buf_s.buffer_type, (int)BUF_TYPE_SCUR);
	UT_ASSERT_EQ((int)buf_s.pcm_state, (int)PCM_STATE_S);

	fake_LockBuffer(&buf_x, BUFFER_LOCK_EXCLUSIVE, false);
	UT_ASSERT_EQ((int)buf_x.buffer_type, (int)BUF_TYPE_XCUR);
	UT_ASSERT_EQ((int)buf_x.pcm_state, (int)PCM_STATE_X);
	UT_ASSERT_EQ(exit_registrations, 1);
	check_entry_refs(&buf_s.tag, 0);
	check_entry_refs(&buf_x.tag, 0);
}


UT_TEST(test_L5_ereport_at_lwlock_releases_pcm_and_keeps_buffer_type)
{
	MockBufferDesc buf;
	PcmEntryRef other_pin = { 0 };
	PcmEntryAcquireResult result;

	reset_fixture();
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(105);
	buf.buffer_type = (uint8)BUF_TYPE_CURRENT;
	buf.pcm_state = (uint8)PCM_STATE_N;

	/* The error path must leave another owner's exact pin intact. */
	UT_ASSERT(pcm_entry_ref_acquire(&buf.tag, true, &other_pin, &result));
	check_entry_refs(&buf.tag, 1);
	fake_ereport_at_lwlock = true;
	UT_ASSERT_EQ(fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, false), 1);

	/* HC66: PCM released on ereport, buffer_type NOT updated. */
	UT_ASSERT_EQ((int)buf.buffer_type, (int)BUF_TYPE_CURRENT);
	UT_ASSERT_EQ((int)buf.pcm_state, (int)PCM_STATE_N);

	/* call_log: PCM-acquire then PCM-release-on-ereport. */
	UT_ASSERT(call_log_len >= 2);
	UT_ASSERT(strcmp(call_log[0], "PCM-acquire") == 0);
	UT_ASSERT(strcmp(call_log[1], "PCM-release-on-ereport") == 0);

	check_entry_refs(&buf.tag, 1);
	pcm_entry_ref_release(&other_pin);
	check_entry_refs(&buf.tag, 0);
	/* Verify PCM state actually rolled back to N (entry not held by node). */
	UT_ASSERT_EQ((int)cluster_pcm_lock_query(buf.tag), (int)PCM_LOCK_MODE_N);
}


UT_TEST(test_L6_local_buffer_skips_hook_entirely)
{
	MockBufferDesc buf;

	reset_fixture();
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(106);

	fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, true /* is_local */);

	/* HC68: no PCM call, no LWLock call (PG-native early return). */
	UT_ASSERT_EQ(call_log_len, 0);
	UT_ASSERT_EQ(exit_registrations, 0);
	UT_ASSERT_EQ((int)buf.buffer_type, (int)BUF_TYPE_CURRENT);
}


UT_TEST(test_L7_cluster_enabled_false_skips_hook)
{
	MockBufferDesc buf;

	reset_fixture();
	cluster_enabled = false;
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(107);

	fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, false);

	/* Layer 2 gate: cluster_pcm_is_active() returns false, no PCM call. */
	UT_ASSERT_EQ(call_log_len, 1);
	UT_ASSERT(strcmp(call_log[0], "LWLock-acquire") == 0);
	UT_ASSERT_EQ((int)buf.buffer_type, (int)BUF_TYPE_CURRENT);
}


UT_TEST(test_L8_max_entries_zero_skips_hook)
{
	MockBufferDesc buf;

	reset_fixture();
	cluster_pcm_grd_max_entries = 0;
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(108);

	fake_LockBuffer(&buf, BUFFER_LOCK_SHARE, false);

	/* max_entries=0 gate: cluster_pcm_is_active() false. */
	UT_ASSERT_EQ(call_log_len, 1);
	UT_ASSERT(strcmp(call_log[0], "LWLock-acquire") == 0);
}


UT_TEST(test_L9_unlock_without_prior_pcm_ownership_skips_release)
{
	MockBufferDesc buf;

	reset_fixture();
	memset(&buf, 0, sizeof(buf));
	buf.tag = make_tag(109);
	buf.pcm_state = (uint8)PCM_STATE_N;

	fake_LockBuffer(&buf, BUFFER_LOCK_UNLOCK, false);

	UT_ASSERT_EQ(call_log_len, 1);
	UT_ASSERT(strcmp(call_log[0], "LWLock-release") == 0);
	UT_ASSERT_EQ((int)cluster_pcm_lock_query(buf.tag), (int)PCM_LOCK_MODE_N);
}

UT_TEST(test_L10_read_image_is_neither_cached_cover_nor_write_authority)
{
	ClusterPcmOwnSnapshot live;
	ClusterPcmOwnSnapshot before;
	ClusterPcmGrantBeginWaitReason reason;

	memset(&live, 0, sizeof(live));
	live.tag = make_tag(110);
	live.generation = 9;
	live.reservation_token = 11;
	live.pcm_state = (uint8)PCM_STATE_READ_IMAGE;
	before = live;

	UT_ASSERT_EQ(CLUSTER_PCM_GRANT_WAIT_READ_IMAGE_BRACKET, 2);
	UT_ASSERT_EQ(cluster_pcm_x_read_image_begin_disposition(&live, BM_VALID,
															(uint8)BUF_TYPE_CURRENT, &reason),
				 CLUSTER_PCM_OWN_BUSY);
	UT_ASSERT_EQ(reason, CLUSTER_PCM_GRANT_WAIT_READ_IMAGE_BRACKET);
	UT_ASSERT_EQ(memcmp(&live, &before, sizeof(live)), 0);
	UT_ASSERT(!cluster_pcm_x_cached_cover_reverify_accepts(
		(uint8)PCM_LOCK_MODE_S, live.generation, live.generation, live.pcm_state, live.flags,
		live.writer_activation_token, live.resource_x_activation_generation));
	UT_ASSERT(!cluster_pcm_x_ordinary_mutation_allowed(true, true, false, live.pcm_state,
													   live.flags, live.writer_activation_token,
													   live.resource_x_activation_generation));

	live.flags = PCM_OWN_FLAG_GRANT_PENDING;
	reason = CLUSTER_PCM_GRANT_WAIT_READ_IMAGE_BRACKET;
	UT_ASSERT_EQ(cluster_pcm_x_read_image_begin_disposition(&live, BM_VALID,
															(uint8)BUF_TYPE_CURRENT, &reason),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(reason, CLUSTER_PCM_GRANT_WAIT_NONE);
	live = before;
	live.generation = UINT64_MAX;
	UT_ASSERT_EQ(cluster_pcm_x_read_image_begin_disposition(&live, BM_VALID,
															(uint8)BUF_TYPE_CURRENT, &reason),
				 CLUSTER_PCM_OWN_EXHAUSTED);
	live = before;
	UT_ASSERT_EQ(cluster_pcm_x_read_image_begin_disposition(&live, BM_VALID | BM_IO_IN_PROGRESS,
															(uint8)BUF_TYPE_CURRENT, &reason),
				 CLUSTER_PCM_OWN_CORRUPT);
	UT_ASSERT_EQ(
		cluster_pcm_x_read_image_begin_disposition(&live, BM_VALID, (uint8)BUF_TYPE_PI, &reason),
		CLUSTER_PCM_OWN_CORRUPT);
}

UT_TEST(test_exit_releases_only_the_pending_wait)
{
	BufferTag tag = make_tag(111);
	PcmEntryAcquireResult result;
	PcmEntryRef other_pin;
	sigjmp_buf *saved_stack = PG_exception_stack;
	bool saved_local_cache = cluster_gcs_block_local_cache;

	reset_fixture();
	/* With unlock-time release, the second node parks on the real entry CV. */
	cluster_gcs_block_local_cache = false;
	cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
	UT_ASSERT(pcm_entry_ref_acquire(&tag, false, &other_pin, &result));
	exiting_wait = (void *)other_pin.entry;
	cluster_node_id = 1;
	if (sigsetjmp(exit_return, 0) == 0) {
		cluster_pcm_lock_acquire(tag, PCM_LOCK_MODE_X);
		UT_ASSERT(false);
	}
	PG_exception_stack = saved_stack;
	cluster_gcs_block_local_cache = saved_local_cache;
	exiting_wait = NULL;
	UT_ASSERT_EQ(exit_registrations, 1);
	check_entry_refs(&tag, 1);
	cluster_node_id = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_query(tag), PCM_LOCK_MODE_X);
	pcm_entry_ref_release(&other_pin);
	check_entry_refs(&tag, 0);
}

int
main(void)
{
	UT_PLAN(11);
	UT_RUN(test_L1_is_active_triple_gate_truth_table);
	/* A local buffer must leave the backend's first hook slot unused. */
	UT_RUN(test_L6_local_buffer_skips_hook_entirely);
	UT_RUN(test_L2_pcm_acquired_before_lwlock);
	UT_RUN(test_L3_lwlock_released_before_pcm);
	UT_RUN(test_L4_success_path_sets_buffer_type_and_pcm_state);
	UT_RUN(test_L5_ereport_at_lwlock_releases_pcm_and_keeps_buffer_type);
	UT_RUN(test_L7_cluster_enabled_false_skips_hook);
	UT_RUN(test_L8_max_entries_zero_skips_hook);
	UT_RUN(test_L9_unlock_without_prior_pcm_ownership_skips_release);
	UT_RUN(test_L10_read_image_is_neither_cached_cover_nor_write_authority);
	UT_RUN(test_exit_releases_only_the_pending_wait);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

/* Whole original CLOG/SLRU over real framed temporary files. Child processes
 * keep an old cassert failure distinct from the required production ERROR. */
#define CLOG_FIXTURE_RESIDENT_PROBE
#define NATIVE_CLOG_IO_MAIN status_native_original_main
int status_native_original_main(void);
#ifdef NATIVE_STATUS_FIXTURE_SOURCE
#include NATIVE_STATUS_FIXTURE_SOURCE
#else
#include "test_cluster_clog_native_io.c"
#endif
#include <sys/wait.h>

int
errhint(const char *fmt, ...)
{
	(void) fmt;
	return 0;
}

static void
status_put(TransactionId xid, XidStatus status)
{
	unsigned shift = (xid % 4) * 2;
	unsigned byte = (xid % 32768) / 4;

	page.data[byte] = ((uint8) page.data[byte] & ~(3U << shift)) | (status << shift);
}

static XidStatus
status_get(TransactionId xid)
{
	return ((uint8) page.data[(xid % 32768) / 4] >> ((xid % 4) * 2)) & 3;
}

static void
status_reset(void)
{
	native_reset(); dirty[0] = false;
	memset(page.data, 0, BLCKSZ);
}

static bool
status_attempt(TransactionId xid, int count, TransactionId *children, XidStatus status,
			   int pageno, bool adopt)
{
	volatile bool caught = false;

	PG_TRY();
	{
		if (adopt) {
			control_held = false;
			ClusterClogAdoptNativeStatus(xid, status);
		} else
			TransactionIdSetPageStatusInternal(xid, count, children, status, 70, pageno);
	}
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	return caught;
}

static void
status_refusal(unsigned variant)
{
	TransactionId xid = 98304, children[2] = {98305, 98306};
	int count = 0;
	XidStatus status = TRANSACTION_STATUS_ABORTED;
	PGAlignedBlock before;
	ClusterClogPageIdentityV2 identity;
	ClusterClogFileBindingV2 file;
	XLogRecPtr before_lsn[2];

	status_reset();
	if (variant == 0 || variant == 5) status_put(xid, TRANSACTION_STATUS_COMMITTED);
	if (variant == 1) {
		status_put(xid, TRANSACTION_STATUS_ABORTED);
		status = TRANSACTION_STATUS_COMMITTED; count = 2;
	}
	if (variant == 2) { count = 2; status_put(children[1], TRANSACTION_STATUS_COMMITTED); }
	if (variant == 3) {
		count = 2; status = TRANSACTION_STATUS_COMMITTED;
		status_put(children[1], TRANSACTION_STATUS_ABORTED);
	}
	if (variant == 4) {
		count = 1; status = TRANSACTION_STATUS_COMMITTED;
		status_put(children[0], TRANSACTION_STATUS_COMMITTED);
	}
	if (variant == 6) { count = 1; children[0] += 32768; }
	if (variant == 7) { count = 1; children[0] = FrozenTransactionId; }
	if (variant == 8) count = -1;
	if (variant == 9) status = 4;
	if (variant == 10) xid = FrozenTransactionId;
	before = page; identity = identities[0]; file = cached_bindings[0];
	memcpy(before_lsn, lsns, sizeof(before_lsn));
	UT_ASSERT(status_attempt(xid, count, children, status, 3, variant == 5));
	UT_ASSERT(control_held && !io_held);
	UT_ASSERT_EQ(memcmp(page.data, before.data, BLCKSZ), 0);
	UT_ASSERT_EQ(memcmp(identities, &identity, sizeof(identity)), 0);
	UT_ASSERT_EQ(memcmp(cached_bindings, &file, sizeof(file)), 0);
	UT_ASSERT_EQ(memcmp(lsns, before_lsn, sizeof(before_lsn)), 0);
	UT_ASSERT(!dirty[0]);
	UT_ASSERT_EQ(native_borrows, 0);
	UT_ASSERT_EQ(inserts + writes + queues, 0);
	LWLockRelease(&control);
	UT_ASSERT_EQ(close(borrowed), 0);
}

/* A debug Assert/abort is a failing observation, not a substitute for ERROR.
 * Parent cleanup only removes this unit child's unpublished temporary file. */
static bool
status_refusal_child(unsigned variant)
{
	pid_t child;
	int result;

	fflush(NULL);
	child = fork();
	if (child < 0) abort();
	if (child == 0) {
		ut_current_failed = 0;
		status_refusal(variant);
		fflush(NULL);
		_exit(ut_current_failed != 0);
	}
	if (waitpid(child, &result, 0) != child) abort();
	if (unlink(filename) != 0 && errno != ENOENT) abort();
	return WIFEXITED(result) && WEXITSTATUS(result) == 0;
}

UT_TEST(native_terminal_conflicts_refuse_before_any_page_change)
{
	for (unsigned variant = 0; variant < 2; variant++)
		UT_ASSERT(status_refusal_child(variant));
}

UT_TEST(native_late_child_conflicts_preserve_all_bytes_and_lsn)
{
	for (unsigned variant = 2; variant < 5; variant++)
		UT_ASSERT(status_refusal_child(variant));
}

UT_TEST(native_adopt_uses_the_same_terminal_transition_guard)
{
	UT_ASSERT(status_refusal_child(5));
}

UT_TEST(native_bad_page_arguments_refuse_before_status_changes)
{
	for (unsigned variant = 6; variant < 11; variant++)
		UT_ASSERT(status_refusal_child(variant));
}

UT_TEST(native_original_legal_transitions_keep_dirty_and_group_lsn)
{
	for (unsigned current = 0; current < 4; current++)
		for (unsigned target = 1; target < 4; target++) {
			TransactionId xid = 98304;
			ClusterClogPageIdentityV2 identity;

			if (current != 0 && current != 3 && current != target) continue;
			status_reset(); identity = identities[0]; status_put(xid, current);
			UT_ASSERT(!status_attempt(target == 3 ? InvalidTransactionId : xid,
				target == 3 ? 1 : 0, &xid, target, 3, false));
			UT_ASSERT_EQ(status_get(xid), target);
			UT_ASSERT(dirty[0] && control_held && !io_held);
			UT_ASSERT_EQ(lsns[0], 70);
			UT_ASSERT_EQ(memcmp(identities, &identity, sizeof(identity)), 0);
			UT_ASSERT_EQ(native_acquires, native_releases);
			UT_ASSERT_EQ(inserts + writes + queues, 0);
			LWLockRelease(&control); close(borrowed); unlink(filename);
		}
}

UT_TEST(native_recovery_committed_subcommit_noop_remains_legal)
{
	TransactionId xid = 98304, children[2] = {98305, 98306};

	status_reset(); InRecovery = true;
	status_put(xid, TRANSACTION_STATUS_COMMITTED);
	status_put(children[0], TRANSACTION_STATUS_COMMITTED);
	status_put(children[1], TRANSACTION_STATUS_SUB_COMMITTED);
	UT_ASSERT(!status_attempt(xid, 2, children, TRANSACTION_STATUS_COMMITTED, 3, false));
	UT_ASSERT_EQ(status_get(xid), TRANSACTION_STATUS_COMMITTED);
	UT_ASSERT_EQ(status_get(children[0]), TRANSACTION_STATUS_COMMITTED);
	UT_ASSERT_EQ(status_get(children[1]), TRANSACTION_STATUS_COMMITTED);
	UT_ASSERT(dirty[0] && control_held && !io_held);
	UT_ASSERT_EQ(native_borrows + inserts + writes + queues, 0);
	LWLockRelease(&control); close(borrowed); unlink(filename);
}

UT_TEST(legacy_legal_status_path_remains_unmanaged)
{
	TransactionId xid = 98304;

	status_reset(); cluster_enabled = false; native_mode = CLUSTER_NATIVE_FILES_UNKNOWN_V2;
	memset(cached_bindings, 0, sizeof(cached_bindings));
	UT_ASSERT(!status_attempt(xid, 0, NULL, TRANSACTION_STATUS_COMMITTED, 3, false));
	UT_ASSERT_EQ(status_get(xid), TRANSACTION_STATUS_COMMITTED);
	UT_ASSERT(dirty[0] && control_held && !io_held);
	UT_ASSERT_EQ(native_acquires + inserts + writes + queues, 0);
	LWLockRelease(&control); close(borrowed); unlink(filename);
}

static LWLockPadded probe_locks[NUM_INDIVIDUAL_LWLOCKS];
LWLockPadded *MainLWLockArray = probe_locks;
static VariableCacheData probe_variables;
VariableCache ShmemVariableCache = &probe_variables;
static bool probe_origin;

bool
cluster_cr_native_origin_epoch0_provable(TransactionId xid)
{
	UT_ASSERT(!control_held && !probe_trunc_held && !io_held);
	return probe_origin && TransactionIdIsNormal(xid);
}

static void
probe_reset(void)
{
	status_reset();
	control_held = false;
	probe_trunc_held = false;
	probe_try_count = 0;
	probe_busy_lock = NULL;
	probe_origin = true;
	probe_variables.oldestClogXid = FirstNormalTransactionId;
	identities[0].identity.birth_full_xid = FullTransactionIdFromU64(98304);
}

static void
probe_end(void)
{
	UT_ASSERT(!control_held && !probe_trunc_held && !io_held);
	UT_ASSERT_EQ(native_acquires, native_releases);
	UT_ASSERT_EQ(native_borrows + native_opens + reads + closes + writes, 0);
	UT_ASSERT_EQ(native_waits + flushes + syncs + queues + inserts, 0);
	UT_ASSERT_EQ(close(borrowed), 0);
	UT_ASSERT_EQ(unlink(filename), 0);
}

UT_TEST(cold_origin_probe_does_not_read_a_file)
{
	XidStatus status = -1;
	probe_reset();
	states[0] = SLRU_PAGE_EMPTY;
	UT_ASSERT_EQ(ClusterClogProbeOwnResidentHeld(98304, &status), CLUSTER_CLOG_PROBE_COLD);
	UT_ASSERT_EQ(status, -1);
	UT_ASSERT_EQ(states[0], SLRU_PAGE_EMPTY);
	UT_ASSERT_EQ(native_acquires, 1);
	probe_end();
}

UT_TEST(hot_origin_probe_reads_literal_bits_including_dirty_and_subcommitted)
{
	probe_reset();
	for (int dirty_page = 0; dirty_page < 2; dirty_page++) {
		dirty[0] = dirty_page;
		for (int i = 0; i < 4; i++)
			status_put(98308 + i, i);
		for (int i = 0; i < 4; i++) {
			XidStatus status = -1;
			UT_ASSERT_EQ(ClusterClogProbeOwnResidentHeld(98308 + i, &status), CLUSTER_CLOG_PROBE_HIT);
			UT_ASSERT_EQ(status, i);
			UT_ASSERT_EQ(dirty[0], dirty_page);
		}
	}
	UT_ASSERT_EQ(native_acquires, 8);
	probe_end();
}

UT_TEST(busy_origin_probe_returns_without_waiting_or_exposing_bytes)
{
	for (int cut = 0; cut < 4; cut++) {
		XidStatus status = -1;
		probe_reset();
		if (cut == 0) probe_busy_lock = XactTruncationLock;
		if (cut == 1) probe_busy_lock = &control;
		if (cut == 2) states[0] = SLRU_PAGE_READ_IN_PROGRESS;
		if (cut == 3) states[0] = SLRU_PAGE_WRITE_IN_PROGRESS;
		UT_ASSERT_EQ(ClusterClogProbeOwnResidentHeld(98304, &status), CLUSTER_CLOG_PROBE_BUSY);
		UT_ASSERT_EQ(status, -1);
		UT_ASSERT_EQ(probe_try_count, cut == 0 ? 1 : 2);
		UT_ASSERT_EQ(native_acquires, cut < 2 ? 0 : 1);
		probe_end();
	}
}

UT_TEST(duplicate_resident_page_cannot_supply_status)
{
	SlruPageStatus duplicate_states[] = {SLRU_PAGE_VALID, SLRU_PAGE_VALID};
	int duplicate_numbers[] = {3, 3};
	XidStatus status = -1;

	probe_reset();
	shared.page_number = duplicate_numbers;
	shared.page_status = duplicate_states;
	shared.num_slots = lengthof(duplicate_numbers);
	UT_ASSERT_EQ(ClusterClogProbeOwnResidentHeld(98304, &status), CLUSTER_CLOG_PROBE_UNAVAILABLE);
	UT_ASSERT_EQ(status, -1);
	shared.num_slots = 1;
	shared.page_status = states;
	shared.page_number = numbers;
	probe_end();
}

UT_TEST(origin_probe_refuses_an_unqualified_file_page_or_xid)
{
	for (int cut = 0; cut < 16; cut++) {
		XidStatus status = -1;
		probe_reset();
		switch (cut) {
		case 0: probe_origin = false; break;
		case 1: probe_variables.oldestClogXid = 98305; break;
		case 2: probe_variables.oldestClogXid = InvalidTransactionId; break;
		case 3: probe_variables.oldestClogXid = 0x90000000; break;
		case 4: native_mode = CLUSTER_NATIVE_FILES_UNKNOWN_V2; break;
		case 5: native_mode = CLUSTER_NATIVE_FILES_CREATION_V2; break;
		case 6: native_missing = true; break;
		case 7: cached_bindings[0].identity.creation_generation++; break;
		case 8: identities[0].identity.birth_full_xid = FullTransactionIdFromEpochAndXid(1, 98304); break;
		case 9: identities[0].identity.birth_full_xid = FullTransactionIdFromU64(98305); break;
		case 10: identities[0].identity.page_generation = 0; break;
		case 11: identities[0].identity.logical_page++; break;
		case 12: identities[0].identity.birth_observed = false; break;
		case 13: native_current = false; break;
		case 14: states[0] = SLRU_PAGE_EMPTY; native_current = false; break;
		case 15: cached_bindings[0].segment++; break;
		}
		UT_ASSERT_EQ(ClusterClogProbeOwnResidentHeld(98304, &status), CLUSTER_CLOG_PROBE_UNAVAILABLE);
		UT_ASSERT_EQ(status, -1);
		if (cut <= 3)
			UT_ASSERT_EQ(native_acquires, 0);
		probe_end();
	}
}

int
main(void)
{
	strlcpy(directory, "/tmp/pgrac-clog-status-XXXXXX", sizeof(directory));
	UT_ASSERT_NOT_NULL(mkdtemp(directory));
	snprintf(filename, sizeof(filename), "%s/0000", directory);
	UT_PLAN(12);
	UT_RUN(native_terminal_conflicts_refuse_before_any_page_change);
	UT_RUN(native_late_child_conflicts_preserve_all_bytes_and_lsn);
	UT_RUN(native_adopt_uses_the_same_terminal_transition_guard);
	UT_RUN(native_bad_page_arguments_refuse_before_status_changes);
	UT_RUN(native_original_legal_transitions_keep_dirty_and_group_lsn);
	UT_RUN(native_recovery_committed_subcommit_noop_remains_legal);
	UT_RUN(legacy_legal_status_path_remains_unmanaged);
	UT_RUN(cold_origin_probe_does_not_read_a_file);
	UT_RUN(hot_origin_probe_reads_literal_bits_including_dirty_and_subcommitted);
	UT_RUN(busy_origin_probe_returns_without_waiting_or_exposing_bytes);
	UT_RUN(duplicate_resident_page_cannot_supply_status);
	UT_RUN(origin_probe_refuses_an_unqualified_file_page_or_xid);
	UT_ASSERT_EQ(rmdir(directory), 0);
	UT_DONE();
	return ut_failed_count != 0;
}

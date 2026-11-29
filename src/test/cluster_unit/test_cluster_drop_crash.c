/* A durable COMMIT survives its producer. A cold selected-record owner must
 * finish exactly that object's physical DROP before publishing its terminal.
 * WAL record bytes, SPACE pages, TT header and relation files are real. The
 * retained source/formation, CLOG calls and catalog candidate stream are
 * controlled unit boundaries. No postmaster or wall-clock deadline is needed.
 */
#include "postgres.h"
#include "cluster/cluster_remote_xact.h"
#include <sys/wait.h>
int drop_crash_inherited_side_main(void);
#define main drop_crash_inherited_side_main
#define cluster_space_cold_drop_foreign_preflight_v1 unused_side_drop_preflight
#define cluster_space_cold_drop_foreign_v1 unused_side_drop_apply
extern __typeof__(cluster_remote_xact_store_terminal_v2) side_fixture_store_terminal;
#define cluster_remote_xact_store_terminal_v2 side_fixture_store_terminal
#include "test_cluster_side_xact.c"
#undef cluster_remote_xact_store_terminal_v2
#undef cluster_space_cold_drop_foreign_v1
#undef cluster_space_cold_drop_foreign_preflight_v1
#undef main
#include "test_cluster_drop_crash_files.h"
#include "test_cluster_drop_crash_replay.h"
#include "test_cluster_drop_crash_space.h"

static RelFileLocator targets[2];
static unsigned target_count;
static struct stat main_before[lengthof(targets)];

enum CrashWindow
{
	AFTER_COMMIT,
	AFTER_SPACE,
	PARTIAL_UNLINK,
	OTHER_INCARNATION,
	OTHER_RECORD,
	REPEATED_TARGET,
	SOURCE_UNAVAILABLE,
	AUX_UNLINK_FAILURE,
	DANGLING_AUX_UNLINK_FAILURE,
	SECOND_AUX_UNLINK_FAILURE,
	SECOND_SPACE_UNLINK_FAILURE
};

static pg_crc32c
record_crc(const XLogRecord *record)
{
	pg_crc32c crc;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, (const char *)record + SizeOfXLogRecord, record->xl_tot_len - SizeOfXLogRecord);
	COMP_CRC32C(crc, record, offsetof(XLogRecord, xl_crc));
	FIN_CRC32C(crc);
	return crc;
}

/* Only the bytes on the shared descriptor cross this crash boundary. */
static bool
leave_committed_record(int fd, const ClusterSpaceStructureChange *drops, enum CrashWindow window)
{
	pid_t pid = fork();
	int status;

	if (pid < 0)
		return false;
	if (pid == 0) {
		PGAlignedBlock raw;
		XLogRecord *record = (XLogRecord *)raw.data;
		uint8 *data = (uint8 *)raw.data + SizeOfXLogRecord;
		FakeXactRecord fixture;
		uint32 length;

		cold_drop_commit(&fixture, drops, target_count, 4);
		if (window == REPEATED_TARGET && !append_native_drop_member(&fixture, targets[0]))
			_exit(6);
		length = fixture.u.decoded.main_data_len;
		if (length > sizeof(raw.data) - SizeOfXLogRecord - SizeOfXLogRecordDataHeaderLong)
			_exit(2);
		*record = fixture.u.decoded.header;
		record->xl_info |= XLR_SPECIAL_REL_UPDATE;
		record->xl_scn = 999;
		record->xl_prev = 100;
		record->xl_tot_len = SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong + length;
		data[0] = XLR_BLOCK_ID_DATA_LONG;
		memcpy(data + 1, &length, sizeof(length));
		memcpy(data + SizeOfXLogRecordDataHeaderLong, fixture.data, length);
		record->xl_crc = record_crc(record);
		for (unsigned i = 0; i < target_count; i++) {
			ClusterSpaceStructureChange disk = drops[i];

			if (window == OTHER_INCARNATION) {
				disk.identity.expected.incarnation[0]++;
				disk.identity.result.incarnation[0]++;
				disk.reservation.before.identity = disk.identity.expected;
				disk.reservation.result.identity = disk.identity.result;
			}
			if (!drop_crash_space_seed(&disk, 200 + MAXALIGN(record->xl_tot_len)))
				_exit(5);
		}
		if (pwrite(fd, raw.data, record->xl_tot_len, 0) != record->xl_tot_len || fsync(fd) != 0)
			_exit(3);
		_exit(ut_current_failed ? 4 : 0);
	}
	return waitpid(pid, &status, 0) == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0;
}

/* Reopen the cold input at each attempt. The sealed plan owns its copy after
 * DecodeXLogRecord's buffer and the producer are both gone. */
static RfSideOnlinePlanV1 *
read_commit_plan(int fd)
{
	PGAlignedBlock raw;
	XLogRecord *record = (XLogRecord *)raw.data;
	XLogReaderState reader = { 0 };
	char errorbuf[MAXPGPATH], *error = NULL;
	DecodedXLogRecord *decoded;
	RfSideOnlinePlanV1 *plan = NULL;
	RfPageOnlineRecordIdentityV1 identity = { 0 };
	RfDetachedRecordPlanV1 routed = { 0 };
	FakeXactRecord bind;
	XLogRecPtr lower = 100;
	RfContributorStreamCutV1 cut = { .failed_thread = 3, .timeline_id = 7,
		.origin_owner_incarnation = 19, .flags = RF_CONTRIBUTOR_CUT_COMPLETE,
		.scan_begin_inclusive = lower };
	RfSideOnlinePlanRequestV1 request = { .system_identifier = UINT64_C(0x11223344),
		.physical_cuts = &cut, .redo_starts = &lower, .participant_count = 1 };
	ssize_t bytes = pread(fd, raw.data, sizeof(raw.data), 0);

	if (bytes < (ssize_t)SizeOfXLogRecord || record->xl_tot_len != bytes
		|| record->xl_crc != record_crc(record))
		return NULL;
	reader.errormsg_buf = errorbuf;
	reader.ReadRecPtr = 200;
	reader.EndRecPtr = cut.scan_end_exclusive = reader.ReadRecPtr + MAXALIGN(bytes);
	reader.system_identifier = request.system_identifier;
	reader.cluster_expected_thread_id = cut.failed_thread;
	decoded = calloc(1, DecodeXLogRecordRequiredSpace(bytes));
	if (decoded == NULL)
		abort();
	if (!DecodeXLogRecord(&reader, decoded, record, reader.ReadRecPtr, &error))
		goto done;
	reader.record = decoded;
	decoded->next_lsn = reader.EndRecPtr;
	memset(request.storage_uuid, 0x44, 16);
	if (rf_side_online_plan_create_v1(&request, &plan) != RF_PAGE_PROOF_DETAIL_OK)
		goto done;
	undo_header_bind(&bind, 0);
	undo_header_feed(plan, &bind, lower);
	identity.record.system_identifier = request.system_identifier;
	memcpy(identity.record.storage_uuid, request.storage_uuid, 16);
	identity.record.timeline_id = cut.timeline_id;
	identity.record.origin_thread = cut.failed_thread;
	identity.record.read_rec_ptr = reader.ReadRecPtr;
	identity.record.end_rec_ptr = reader.EndRecPtr;
	identity.record.record_crc = record->xl_crc;
	identity.record.rmid = record->xl_rmid;
	identity.record.info = record->xl_info;
	routed.source_record = &reader;
	routed.preflight_complete = true;
	if (rf_opcode_route_lookup_v1(record->xl_rmid, record->xl_info, false, true, &routed.route)
			!= RF_OPCODE_ROUTE_OK
		|| rf_side_online_plan_feed_record_v1(plan, &routed, &identity) != RF_PAGE_PROOF_DETAIL_OK
		|| !rf_side_online_plan_bind_database_v1(plan, 42)
		|| rf_side_online_plan_seal_v1(plan) != RF_PAGE_PROOF_DETAIL_OK)
		rf_side_online_plan_destroy_v1(&plan);
done:
	free(decoded);
	return plan;
}

static bool
reserved_main(unsigned i)
{
	char path[MAXPGPATH];
	struct stat st;

	return drop_files_path(targets[i], MAIN_FORKNUM, path) && stat(path, &st) == 0
		&& S_ISREG(st.st_mode) && st.st_size == 0 && st.st_dev == main_before[i].st_dev
		&& st.st_ino == main_before[i].st_ino;
}

void
drop_crash_before_delete(void)
{
	UT_ASSERT(canonical_syncs > 0);
	UT_ASSERT_EQ(cold_clog_verifies, 1);
	UT_ASSERT_EQ(cold_cache_calls, 1);
	UT_ASSERT_EQ(cold_stats_calls + prepare_apply.terminal_projection_stores, 0);
}

ClusterRemoteXactMutationV2
cluster_remote_xact_store_terminal_v2(int origin, TransactionId xid, bool prepared,
	const uint8 digest[CLUSTER_REMOTE_XACT_PREPARE_DIGEST_BYTES],
	ClusterRemoteXactOutcome outcome, SCN scn, TimestampTz time, bool wrap_valid, uint16 wrap)
{
	UT_ASSERT_EQ(drop_crash_native_calls, 1);
	UT_ASSERT_EQ(drop_crash_sync_calls, target_count);
	for (unsigned i = 0; i < target_count; i++) {
		UT_ASSERT(reserved_main(i));
		for (ForkNumber f = MAIN_FORKNUM + 1; f <= MAX_FORKNUM; f++)
			UT_ASSERT(!drop_files_exists(targets[i], f));
	}
	UT_ASSERT_EQ(cold_stats_calls, 3);
	UT_ASSERT(origin == 2 && xid == 802 && !prepared && outcome == CLUSTER_REMOTE_XACT_COMMITTED
			  && scn == 999 && wrap_valid && wrap == 7);
	return side_fixture_store_terminal(origin, xid, prepared, digest, outcome, scn, time, wrap_valid, wrap);
}

/* Compare all bytes and inode identities, including the target that carries
 * another incarnation at the same locator. */
typedef struct ForkImage {
	dev_t device;
	ino_t inode;
	off_t size;
	char bytes[2 * BLCKSZ];
} ForkImage;

typedef struct ForkImages {
	ForkImage forks[MAX_FORKNUM + 1];
} ForkImages;

static bool
read_image(RelFileLocator locator, ForkNumber fork, ForkImage *image)
{
	char path[MAXPGPATH];
	struct stat st;
	int fd;
	bool ok;

	memset(image, 0, sizeof(*image));
	if (!drop_files_path(locator, fork, path) || (fd = open(path, O_RDONLY)) < 0)
		return false;
	ok = fstat(fd, &st) == 0 && S_ISREG(st.st_mode)
		&& st.st_size == BLCKSZ * (fork == SPACE_FORKNUM ? 2 : 1)
		&& pread(fd, image->bytes, st.st_size, 0) == st.st_size;
	if (close(fd) != 0 || !ok)
		return false;
	image->device = st.st_dev;
	image->inode = st.st_ino;
	image->size = st.st_size;
	return true;
}

static bool
same_fork(RelFileLocator locator, ForkNumber fork, const ForkImage *before)
{
	ForkImage after;

	return read_image(locator, fork, &after) && memcmp(before, &after, sizeof(after)) == 0;
}

static bool
read_images(RelFileLocator locator, ForkImages *images)
{
	for (ForkNumber f = MAIN_FORKNUM; f <= MAX_FORKNUM; f++)
		if (!read_image(locator, f, &images->forks[f]))
			return false;
	return true;
}

static void
check_window_at_aux(enum CrashWindow window, ForkNumber aux_fork)
{
	char root[] = "/tmp/pgrac-drop-crash-XXXXXX", mainpath[MAXPGPATH], aux[MAXPGPATH];
	ClusterSpaceStructureChange drops[] = {space_drop_fixture(16384), space_drop_fixture(16385)};
	RelFileLocator target = drops[0].identity.result.key.locator, survivor;
	ClusterRecoverySerialGuard guard = { .mode = CLUSTER_RECOVERY_SERIAL_COLD_FORMED };
	ClusterThreadRecoveryAuthorityV1 authority = { .duty = &canonical_duty, .serial_guard = &guard };
	RfSideOnlineProductionOwnerV1 owner;
	RfSideOnlineOperationV1 op;
	RfSideOnlinePlanV1 *plan = NULL;
	PGAlignedBlock header;
	FILE *wal = tmpfile();
	struct stat retained, link_before;
	ForkImages before[lengthof(targets)], saved_survivor, after;
	bool multiple = window == SECOND_AUX_UNLINK_FAILURE || window == SECOND_SPACE_UNLINK_FAILURE;
	bool aux_failure = window == AUX_UNLINK_FAILURE || window == DANGLING_AUX_UNLINK_FAILURE || multiple;
	bool installed;
	RfPageProofDetailV1 detail;

	if (wal == NULL || mkdtemp(root) == NULL || !drop_files_setup(root))
		abort();
	target_count = multiple ? 2 : 1;
	for (unsigned i = 0; i < target_count; i++) {
		targets[i] = drops[i].identity.result.key.locator;
		UT_ASSERT(drop_files_seed(targets[i]));
		UT_ASSERT(drop_files_path(targets[i], MAIN_FORKNUM, mainpath));
		UT_ASSERT(stat(mainpath, &main_before[i]) == 0 && main_before[i].st_size > 0);
	}
	UT_ASSERT(drop_files_path(targets[target_count - 1], aux_fork, aux));
	UT_ASSERT(leave_committed_record(fileno(wal), drops, window));
	if (fstat(fileno(wal), &retained) != 0)
		abort();
	drop_crash_space_set_tail(200 + MAXALIGN(retained.st_size));
	/* Probe both candidate producers and put independent bytes at the result. */
	survivor = target;
	survivor.relNumber = drop_files_allocate(target, true);
	UT_ASSERT_EQ(survivor.relNumber, target.relNumber + target_count);
	UT_ASSERT_EQ(drop_files_allocate(target, false), survivor.relNumber);
	UT_ASSERT(drop_files_seed(survivor) && read_images(survivor, &saved_survivor));
	for (unsigned i = 0; i < target_count; i++)
		UT_ASSERT(read_images(targets[i], &before[i]));
	if (ut_current_failed)
		goto done;
	plan = read_commit_plan(fileno(wal));
	UT_ASSERT_NOT_NULL(plan);
	if (plan == NULL)
		goto done;
	installed = drop_crash_space_install(plan, 1);
	UT_ASSERT_EQ(installed, window != OTHER_INCARNATION);
	/* A valid SPACE installation changes the two pages. Measure these
	 * negative cases at the point where the selected SIDE record takes over. */
	if (window == SOURCE_UNAVAILABLE || window == OTHER_RECORD || aux_failure)
		for (unsigned i = 0; i < target_count; i++)
			UT_ASSERT(read_images(targets[i], &before[i]));
	if (window == AFTER_SPACE || window == PARTIAL_UNLINK) {
		/* Lose the first recoverer's plan; retain only its on-disk work. */
		rf_side_online_plan_destroy_v1(&plan);
		if (window == PARTIAL_UNLINK)
			UT_ASSERT(truncate(mainpath, 0) == 0 && unlink(aux) == 0);
		plan = read_commit_plan(fileno(wal));
		UT_ASSERT(plan != NULL && drop_crash_space_install(plan, 1));
	}
	if (plan == NULL || !rf_side_online_plan_operation_v1(plan, 1, &op)) {
		UT_ASSERT(false);
		goto done;
	}
	if (window == DANGLING_AUX_UNLINK_FAILURE) {
		UT_ASSERT(unlink(aux) == 0 && symlink("missing-target", aux) == 0);
		UT_ASSERT(lstat(aux, &link_before) == 0 && S_ISLNK(link_before.st_mode));
	}
	if (aux_failure)
		drop_files_set_unlink_fault(aux);
	if (window == OTHER_RECORD)
		op.identity.record.record_crc++;
	native_commit_record_open(&header, &owner, &authority, true);
	cold_source_fail = window == SOURCE_UNAVAILABLE;
	drop_crash_replay_begin(&drops[0].identity.result.key, targets, target_count);
	detail = rf_side_online_production_apply_record_v1(plan, 1, &op.identity, &owner);
	if (window == OTHER_RECORD || window == OTHER_INCARNATION || window == SOURCE_UNAVAILABLE
		|| aux_failure) {
		UT_ASSERT_NE(detail, RF_PAGE_PROOF_DETAIL_OK);
		UT_ASSERT_EQ(prepare_apply.terminal_projection_stores + cold_stats_calls + drop_crash_sync_calls, 0);
		UT_ASSERT_EQ(drop_crash_native_calls, aux_failure);
		if (!aux_failure)
			UT_ASSERT_EQ(canonical_writes + cold_clog_applies, 0);
		else {
			const unsigned last = target_count - 1;

			drop_files_set_unlink_fault(NULL);
			for (unsigned i = 0; i < target_count; i++)
				UT_ASSERT(reserved_main(i));
			if (window == DANGLING_AUX_UNLINK_FAILURE) {
				struct stat remaining;

				UT_ASSERT(lstat(aux, &remaining) == 0 && S_ISLNK(remaining.st_mode) &&
						  remaining.st_dev == link_before.st_dev && remaining.st_ino == link_before.st_ino);
			} else {
				UT_ASSERT(same_fork(targets[last], aux_fork, &before[last].forks[aux_fork]));
			}
			for (unsigned i = 0; i < target_count; i++) {
				if (i == 0 && window == SECOND_SPACE_UNLINK_FAILURE)
					UT_ASSERT(!drop_files_exists(targets[i], SPACE_FORKNUM));
				else
					UT_ASSERT(same_fork(targets[i], SPACE_FORKNUM, &before[i].forks[SPACE_FORKNUM]));
				if (multiple && (i == 0 || window == SECOND_SPACE_UNLINK_FAILURE))
					for (ForkNumber f = FSM_FORKNUM; f < SPACE_FORKNUM; f++)
						UT_ASSERT(!drop_files_exists(targets[i], f));
			}
			rf_side_online_plan_destroy_v1(&plan);
			plan = read_commit_plan(fileno(wal));
			UT_ASSERT(plan != NULL && drop_crash_space_install(plan, 1)
					  == (window != SECOND_SPACE_UNLINK_FAILURE));
			/* Keep the committed TT bytes. Reopen the same record and
			 * recheck each target's own SPACE identity before retrying. */
			if (!ut_current_failed) {
				reset_prepare_apply();
				canonical_writes = canonical_syncs = cold_source_calls = cold_stats_calls = 0;
				cold_clog_applies = cold_clog_verifies = cold_cache_calls = 0;
				cold_source_ready = false;
				drop_crash_replay_begin(&drops[0].identity.result.key, targets, target_count);
				detail = rf_side_online_production_apply_record_v1(plan, 1, &op.identity, &owner);
				UT_ASSERT_EQ(canonical_writes, 0);
				if (window == SECOND_SPACE_UNLINK_FAILURE) {
					UT_ASSERT_NE(detail, RF_PAGE_PROOF_DETAIL_OK);
					UT_ASSERT_EQ(drop_crash_native_calls + drop_crash_sync_calls
								 + prepare_apply.terminal_projection_stores + cold_clog_applies, 0);
					UT_ASSERT(reserved_main(0) && reserved_main(1));
					UT_ASSERT(!drop_files_exists(targets[0], SPACE_FORKNUM));
					UT_ASSERT(same_fork(targets[1], SPACE_FORKNUM, &before[1].forks[SPACE_FORKNUM]));
				} else {
					UT_ASSERT_EQ(detail, RF_PAGE_PROOF_DETAIL_OK);
					UT_ASSERT_EQ(prepare_apply.terminal_projection_stores, 1);
					UT_ASSERT(lstat(aux, &retained) < 0 && errno == ENOENT);
				}
			}
		}
	} else {
		UT_ASSERT_EQ(detail, RF_PAGE_PROOF_DETAIL_OK);
		UT_ASSERT_EQ(prepare_apply.terminal_projection_stores, 1);
		UT_ASSERT_EQ(prepare_apply.terminal_outcome, CLUSTER_REMOTE_XACT_COMMITTED);
		UT_ASSERT(reserved_main(0));
		/* A second fresh attempt cannot turn the remaining name into SPACE
		 * incarnation proof or acquire an unrelated object's new files. */
		rf_side_online_plan_destroy_v1(&plan);
		plan = read_commit_plan(fileno(wal));
		UT_ASSERT(plan != NULL && !drop_crash_space_install(plan, 1));
	}
	UT_ASSERT_EQ(drop_files_allocate(target, true), survivor.relNumber + 1);
	UT_ASSERT_EQ(drop_files_allocate(target, false), survivor.relNumber + 1);
	UT_ASSERT(read_images(survivor, &after) && memcmp(&saved_survivor, &after, sizeof(after)) == 0);
	if (window == OTHER_INCARNATION || window == SOURCE_UNAVAILABLE || window == OTHER_RECORD)
		UT_ASSERT(read_images(target, &after) && memcmp(&before[0], &after, sizeof(after)) == 0);
	native_commit_record_close(&owner);
done:
	rf_side_online_plan_destroy_v1(&plan);
	UT_ASSERT_EQ(fclose(wal), 0);
	UT_ASSERT(rmtree(root, true));
}

static void
check_window(enum CrashWindow window)
{
	check_window_at_aux(window, FSM_FORKNUM);
}

UT_TEST(test_commit_crash_before_file_work) { check_window(AFTER_COMMIT); }
UT_TEST(test_restart_after_durable_space) { check_window(AFTER_SPACE); }
UT_TEST(test_restart_with_partial_native_unlink) { check_window(PARTIAL_UNLINK); }
UT_TEST(test_other_incarnation_preserves_files) { check_window(OTHER_INCARNATION); }
UT_TEST(test_other_commit_crc_never_deletes) { check_window(OTHER_RECORD); }
UT_TEST(test_duplicate_member_deletes_one_file_set) { check_window(REPEATED_TARGET); }
UT_TEST(test_source_sync_failure_preserves_files) { check_window(SOURCE_UNAVAILABLE); }
UT_TEST(test_retry_after_fsm_unlink_failure) { check_window_at_aux(AUX_UNLINK_FAILURE, FSM_FORKNUM); }
UT_TEST(test_retry_after_vm_unlink_failure) { check_window_at_aux(AUX_UNLINK_FAILURE, VISIBILITYMAP_FORKNUM); }
UT_TEST(test_retry_after_init_unlink_failure) { check_window_at_aux(AUX_UNLINK_FAILURE, INIT_FORKNUM); }
UT_TEST(test_retry_after_dangling_aux_unlink_failure) { check_window(DANGLING_AUX_UNLINK_FAILURE); }

UT_TEST(test_second_target_fsm_failure_retries_both_tombstones)
{
	check_window_at_aux(SECOND_AUX_UNLINK_FAILURE, FSM_FORKNUM);
}

UT_TEST(test_partial_space_retirement_refuses_reopened_commit)
{
	check_window_at_aux(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM);
}

int
main(int argc, char **argv)
{
	if (argc != 1 || !drop_crash_space_program(argv[0]))
		return 1;
	UT_PLAN(13);
	UT_RUN(test_commit_crash_before_file_work);
	UT_RUN(test_restart_after_durable_space);
	UT_RUN(test_restart_with_partial_native_unlink);
	UT_RUN(test_other_incarnation_preserves_files);
	UT_RUN(test_other_commit_crc_never_deletes);
	UT_RUN(test_duplicate_member_deletes_one_file_set);
	UT_RUN(test_source_sync_failure_preserves_files);
	UT_RUN(test_retry_after_fsm_unlink_failure);
	UT_RUN(test_retry_after_vm_unlink_failure);
	UT_RUN(test_retry_after_init_unlink_failure);
	UT_RUN(test_retry_after_dangling_aux_unlink_failure);
	UT_RUN(test_second_target_fsm_failure_retries_both_tombstones);
	UT_RUN(test_partial_space_retirement_refuses_reopened_commit);
	UT_DONE();
	return ut_failed_count != 0;
}

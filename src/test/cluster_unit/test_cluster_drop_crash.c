/* A durable COMMIT survives its producer. A cold selected-record owner must
 * finish exactly that object's physical DROP before publishing its terminal.
 * WAL record bytes, SPACE pages, TT header and relation files are real. The
 * retained source/formation, CLOG calls and catalog candidate stream are
 * controlled unit boundaries. No postmaster or wall-clock deadline is needed.
 */
#include "postgres.h"
#include "port/pg_bswap.h"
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
#include "test_cluster_drop_crash_space_passes.inc"

static RelFileLocator targets[2];
static unsigned target_count;
static unsigned expected_native_calls;
static char witness_path[MAXPGPATH];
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

enum WitnessChange {
	WITNESS_INTACT,
	WITNESS_NEVER_PUBLISHED,
	WITNESS_REMOVED,
	WITNESS_BAD_CRC,
	WITNESS_OTHER_DATABASE,
	WITNESS_OTHER_END,
	WITNESS_OTHER_XID,
	WITNESS_OTHER_RECORD_CRC,
	WITNESS_OTHER_PAYLOAD,
	WITNESS_MISSING_MAIN,
	WITNESS_REPLACED_MAIN,
	WITNESS_ALL_RETIRED
};

static bool
witness_absent(void)
{
	struct stat st;

	return lstat(witness_path, &st) < 0 && errno == ENOENT;
}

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
	ClusterWalSourceRef source = drop_pass_claim();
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
	if (!rf_side_online_plan_bind_sources_v1(plan, &source, 1)) {
		rf_side_online_plan_destroy_v1(&plan);
		goto done;
	}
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
	UT_ASSERT_EQ(drop_crash_native_calls, expected_native_calls);
	if (target_count > 1)
		UT_ASSERT(witness_absent());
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

/* Alter a single field of the persisted big-endian v1 witness and, except
 * for the CRC case, give the changed bytes a valid whole-image CRC32C. */
static bool
change_witness(enum WitnessChange change, const ClusterSpaceStructureChange *drop)
{
	enum { HEADER_BYTES = 80, CRC_OFFSET = 12 };
	uint8 bytes[HEADER_BYTES + 2 * (CLUSTER_SPACE_STRUCTURE_WAL_BYTES + 32)];
	struct stat st;
	pg_crc32c crc;
	uint32 encoded;
	int fd = open(witness_path, O_RDWR | O_NOFOLLOW);
	bool ok = false;

	if (fd < 0)
		return false;
	if (fstat(fd, &st) != 0 || st.st_size != sizeof(bytes) ||
		pread(fd, bytes, sizeof(bytes), 0) != sizeof(bytes))
		goto done;
	switch (change) {
		case WITNESS_BAD_CRC:
			bytes[CRC_OFFSET] ^= 1;
			break;
		case WITNESS_OTHER_DATABASE:
			bytes[31] ^= 1; /* database_incarnation */
			break;
		case WITNESS_OTHER_END:
			bytes[71] ^= 8; /* end_rec_ptr */
			break;
		case WITNESS_OTHER_XID:
			bytes[75] ^= 1;
			break;
		case WITNESS_OTHER_RECORD_CRC:
			bytes[79] ^= 1;
			break;
		case WITNESS_OTHER_PAYLOAD: {
			ClusterSpaceStructureChange other = *drop;

			/* A valid tombstone, but for a different object incarnation. */
			other.identity.expected.incarnation[0]++;
			other.identity.result.incarnation[0]++;
			other.reservation.before.identity = other.identity.expected;
			other.reservation.result.identity = other.identity.result;
			if (!cluster_space_structure_wal_encode(&other, bytes + HEADER_BYTES,
												   CLUSTER_SPACE_STRUCTURE_WAL_BYTES))
				goto done;
			break;
		}
		default:
			goto done;
	}
	if (change != WITNESS_BAD_CRC) {
		memset(bytes + CRC_OFFSET, 0, sizeof(encoded));
		INIT_CRC32C(crc);
		COMP_CRC32C(crc, bytes, sizeof(bytes));
		FIN_CRC32C(crc);
		encoded = pg_hton32(crc);
		memcpy(bytes + CRC_OFFSET, &encoded, sizeof(encoded));
	}
	ok = pwrite(fd, bytes, sizeof(bytes), 0) == sizeof(bytes) && fsync(fd) == 0;
done:
	return close(fd) == 0 && ok;
}

static bool
alter_partial_result(enum WitnessChange change, const ClusterSpaceStructureChange *drops)
{
	char path[MAXPGPATH], moved[MAXPGPATH];
	int fd;

	switch (change) {
		case WITNESS_INTACT:
			return true;
		case WITNESS_REMOVED:
			return unlink(witness_path) == 0;
		case WITNESS_MISSING_MAIN:
		case WITNESS_REPLACED_MAIN:
			if (!drop_files_path(targets[0], MAIN_FORKNUM, path) ||
				snprintf(moved, sizeof(moved), "%s.original", path) >= sizeof(moved) ||
				rename(path, moved) != 0)
				return false;
			if (change == WITNESS_MISSING_MAIN)
				return true;
			fd = open(path, O_CREAT | O_EXCL | O_WRONLY, 0600);
			return fd >= 0 && close(fd) == 0;
		case WITNESS_ALL_RETIRED:
			return drop_files_path(targets[1], SPACE_FORKNUM, path) && unlink(path) == 0;
		default:
			return change_witness(change, drops);
	}
}

/* The same empty MAIN and missing first SPACE can exist without publication.
 * Create this negative fixture before allowing the first recovery callback. */
static bool
partial_without_witness(void)
{
	char path[MAXPGPATH];

	for (unsigned i = 0; i < target_count; i++) {
		if (!drop_files_path(targets[i], MAIN_FORKNUM, path) || truncate(path, 0) != 0)
			return false;
		for (ForkNumber f = FSM_FORKNUM; f <= (i == 0 ? SPACE_FORKNUM : INIT_FORKNUM); f++)
			if (!drop_files_path(targets[i], f, path) || unlink(path) != 0)
				return false;
	}
	return witness_absent();
}

static void
check_window_fault(enum CrashWindow window, ForkNumber aux_fork, enum WitnessChange change)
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
	if (snprintf(witness_path, sizeof(witness_path), "%s/.pgrac-drop-%u-%016llx",
				 root, op.identity.record.origin_thread,
				 (unsigned long long)op.identity.record.end_rec_ptr) >= sizeof(witness_path))
		abort();
	UT_ASSERT(witness_absent());
	expected_native_calls = 1;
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
	if (change == WITNESS_NEVER_PUBLISHED) {
		unsigned unlinks = drop_files_unlink_attempts;

		drop_files_set_unlink_fault(NULL);
		UT_ASSERT(partial_without_witness());
		rf_side_online_plan_destroy_v1(&plan);
		plan = read_commit_plan(fileno(wal));
		UT_ASSERT(plan != NULL && !drop_crash_space_install(plan, 1));
		drop_crash_replay_begin(&drops[0].identity.result.key, targets, target_count);
		UT_ASSERT_NE(rf_side_online_production_apply_record_v1(plan, 1, &op.identity, &owner),
					 RF_PAGE_PROOF_DETAIL_OK);
		UT_ASSERT_EQ(drop_files_unlink_attempts, unlinks);
		UT_ASSERT_EQ(drop_crash_native_calls + drop_crash_sync_calls + canonical_writes
					 + cold_clog_applies + cold_cache_calls + cold_stats_calls
					 + prepare_apply.terminal_projection_stores, 0);
		UT_ASSERT(reserved_main(0) && reserved_main(1));
		UT_ASSERT(same_fork(targets[1], SPACE_FORKNUM, &before[1].forks[SPACE_FORKNUM]));
		goto check_survivor;
	}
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
			bool retryable = change == WITNESS_INTACT || change == WITNESS_ALL_RETIRED;
			unsigned unlinks;
			struct stat observed_main;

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
			if (window == SECOND_SPACE_UNLINK_FAILURE) {
				UT_ASSERT(lstat(witness_path, &retained) == 0 && S_ISREG(retained.st_mode));
				UT_ASSERT(alter_partial_result(change, drops));
				if (change == WITNESS_REPLACED_MAIN) {
					UT_ASSERT(drop_files_path(targets[0], MAIN_FORKNUM, mainpath));
					UT_ASSERT(stat(mainpath, &observed_main) == 0 && !reserved_main(0));
				}
			} else if (multiple)
				UT_ASSERT(witness_absent());
			unlinks = drop_files_unlink_attempts;
			rf_side_online_plan_destroy_v1(&plan);
			plan = read_commit_plan(fileno(wal));
			if (plan != NULL && window == SECOND_SPACE_UNLINK_FAILURE && change == WITNESS_INTACT)
				check_drop_passes(plan, 1, 0);
			UT_ASSERT(plan != NULL && drop_crash_space_install(plan, 1) == retryable);
			/* Keep the committed TT bytes. Reopen the same record and
			 * recheck each target's own SPACE identity before retrying. */
			if (!ut_current_failed) {
				reset_prepare_apply();
				canonical_writes = canonical_syncs = cold_source_calls = cold_stats_calls = 0;
				cold_clog_applies = cold_clog_verifies = cold_cache_calls = 0;
				cold_source_ready = false;
				drop_crash_replay_begin(&drops[0].identity.result.key, targets, target_count);
				expected_native_calls = change == WITNESS_ALL_RETIRED ? 0 : 1;
				detail = rf_side_online_production_apply_record_v1(plan, 1, &op.identity, &owner);
				UT_ASSERT_EQ(canonical_writes, 0);
				if (!retryable) {
					UT_ASSERT_EQ(drop_files_unlink_attempts, unlinks);
					UT_ASSERT_NE(detail, RF_PAGE_PROOF_DETAIL_OK);
					if (change == WITNESS_REMOVED)
						UT_ASSERT(witness_absent());
					else {
						struct stat witness_after;

						UT_ASSERT(lstat(witness_path, &witness_after) == 0 &&
								  witness_after.st_dev == retained.st_dev &&
								  witness_after.st_ino == retained.st_ino);
					}
					UT_ASSERT_EQ(drop_crash_native_calls + drop_crash_sync_calls
								 + cold_clog_applies + cold_cache_calls + cold_stats_calls
								 + prepare_apply.terminal_projection_stores, 0);
					UT_ASSERT(reserved_main(1));
					if (change == WITNESS_MISSING_MAIN)
						UT_ASSERT(!drop_files_exists(targets[0], MAIN_FORKNUM));
					else if (change == WITNESS_REPLACED_MAIN) {
						struct stat after_main;

						UT_ASSERT(stat(mainpath, &after_main) == 0 && after_main.st_size == 0 &&
								  after_main.st_dev == observed_main.st_dev &&
								  after_main.st_ino == observed_main.st_ino);
					} else
						UT_ASSERT(reserved_main(0));
					UT_ASSERT(!drop_files_exists(targets[0], SPACE_FORKNUM));
					UT_ASSERT(same_fork(targets[1], SPACE_FORKNUM, &before[1].forks[SPACE_FORKNUM]));
				} else {
					UT_ASSERT_EQ(detail, RF_PAGE_PROOF_DETAIL_OK);
					UT_ASSERT_EQ(prepare_apply.terminal_projection_stores, 1);
					UT_ASSERT(lstat(aux, &retained) < 0 && errno == ENOENT);
					if (multiple) {
						unlinks = drop_files_unlink_attempts;
						UT_ASSERT(witness_absent());
						rf_side_online_plan_destroy_v1(&plan);
						plan = read_commit_plan(fileno(wal));
						UT_ASSERT(plan != NULL && !drop_crash_space_install(plan, 1));
						drop_crash_replay_begin(&drops[0].identity.result.key, targets, target_count);
						UT_ASSERT_NE(rf_side_online_production_apply_record_v1(plan, 1, &op.identity, &owner),
									 RF_PAGE_PROOF_DETAIL_OK);
						UT_ASSERT_EQ(drop_crash_native_calls + drop_crash_sync_calls, 0);
						UT_ASSERT_EQ(drop_files_unlink_attempts, unlinks);
						UT_ASSERT_EQ(prepare_apply.terminal_projection_stores, 1);
					}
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
check_survivor:
	/* After deliberate loss of A's MAIN, recovery is blocked. Check the
	 * allocator against B's intact reservation in that fault case. */
	if (change == WITNESS_MISSING_MAIN)
		target = targets[1];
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
check_window_at_aux(enum CrashWindow window, ForkNumber aux_fork)
{
	check_window_fault(window, aux_fork, WITNESS_INTACT);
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

UT_TEST(test_partial_space_retirement_retries_exact_reopened_commit)
{
	check_window_at_aux(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM);
}

UT_TEST(test_partial_space_without_witness_never_deletes)
{
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_NEVER_PUBLISHED);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_REMOVED);
}

UT_TEST(test_changed_witness_cannot_discharge_original_commit)
{
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_BAD_CRC);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_OTHER_DATABASE);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_OTHER_END);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_OTHER_XID);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_OTHER_RECORD_CRC);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_OTHER_PAYLOAD);
}

UT_TEST(test_missing_or_replaced_main_refuses_before_unlink)
{
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_MISSING_MAIN);
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_REPLACED_MAIN);
}

UT_TEST(test_all_retired_with_witness_syncs_without_native_delete)
{
	check_window_fault(SECOND_SPACE_UNLINK_FAILURE, SPACE_FORKNUM, WITNESS_ALL_RETIRED);
}

int
main(int argc, char **argv)
{
	if (argc != 1 || !drop_crash_space_program(argv[0]))
		return 1;
	UT_PLAN(17);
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
	UT_RUN(test_partial_space_retirement_retries_exact_reopened_commit);
	UT_RUN(test_partial_space_without_witness_never_deletes);
	UT_RUN(test_changed_witness_cannot_discharge_original_commit);
	UT_RUN(test_missing_or_replaced_main_refuses_before_unlink);
	UT_RUN(test_all_retired_with_witness_syncs_without_native_delete);
	UT_DONE();
	return ut_failed_count != 0;
}

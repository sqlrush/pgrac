/*-------------------------------------------------------------------------
 *
 * test_cluster_undo_smgr_publication.c
 *    Unit tests for the Spec 8.4A first-publication storage seam.
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "cluster/cluster_undo_smgr.h"
#include "cluster/cluster_side_undo.h"
#include "cluster/storage/cluster_undo_xlog.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/cluster_undo_capacity.h"
#include "cluster/cluster_tt_inventory.h"
#include "cluster/cluster_tt_durable.h"
#include "access/transam.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_record_api.h"
#include "common/file_perm.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/checksum.h"
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/storage/cluster_undo_block0.h"

#undef printf
#undef fprintf
#undef snprintf

#include "unit_test.h"

UT_DEFINE_GLOBALS();
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
void
pg_re_throw(void)
{
	if (PG_exception_stack != NULL)
		siglongjmp(*PG_exception_stack, 1);
	abort();
}
static ClusterUndoCapacityChangeFence capacity_test_fence;
static bool capacity_test_attached;


int MyProcPid = 4321;
pg_time_t MyStartTime = 0;
TimestampTz MyStartTimestamp = INT64CONST(0x102030405060);
int cluster_node_id = 0;
int pg_file_create_mode = 0600;
int pg_dir_create_mode = 0700;

/* The file seam runs the production inventory in single-process shared memory. */
#include "cluster_unit_tt_inventory_shmem.h"
static ClusterTTInventoryImageKey observed_key;
static bool observe_header_io;
static bool throw_on_open;
static bool exit_on_open;
static PGAlignedBlock original_header;
static pg_on_exit_callback fd_exit_callback;
static Datum fd_exit_arg;

void
before_shmem_exit(pg_on_exit_callback function, Datum arg)
{
	fd_exit_callback = function;
	fd_exit_arg = arg;
}

static void
stage_test_image(const PGAlignedBlock *image)
{
	ClusterTTInventoryWrite write = { 0 };

	UT_ASSERT(cluster_tt_inventory_begin(&observed_key, &write));
	UT_ASSERT(cluster_tt_inventory_finish(&write, &observed_key, image));
}

static void
check_staged_slot(bool expected)
{
	TTSlot slot;
	uint16 count;
	uint64 sequence;
	bool candidate = cluster_tt_inventory_candidate(&observed_key, 0, 701, &slot, &sequence);
	bool counted = cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &sequence);

	UT_ASSERT_EQ(candidate, expected);
	UT_ASSERT_EQ(counted, expected);
	UT_ASSERT_EQ(count, expected ? 1 : 0);
}

static char publication_dir[MAXPGPATH];
static bool basic_open_forced_error = false;
static int fsync_calls = 0;
static bool observe_file_writer;
static bool redo_race_create;
static int redo_failed_fd = -1;
static bool redo_extend_error;
static bool redo_throw_on_extend;
static bool redo_throw_on_write;
static unsigned redo_extend_calls;
static int fsync_fail_on_call = 0;
static bool pwrite_forced_error = false;
static bool pread_forced_error = false;
static int product_close_calls = 0;
static int product_close_fail_on_call = 0;
static bool free_dir_forced_error = false;
static bool basic_open_swap_to_symlink = false;
static char basic_open_swap_target[MAXPGPATH];
static bool header_locked, header_write_expected, pwrite_half;
static unsigned header_writes;
static unsigned file_preads;
static bool watch_reuse_read;
static int reuse_read_fd;
static ClusterTTInventoryDirectory reuse_directory;
static uint64 reuse_directory_sequence;

bool
cluster_undo_block0_header_write_lock(uint32 segment pg_attribute_unused(),
									 uint8 owner pg_attribute_unused(), uint32 *acquired)
{
	UT_ASSERT(!header_locked);
	header_locked = true;
	*acquired = 1;
	return true;
}
void
cluster_undo_block0_header_write_unlock(uint32 acquired)
{
	if (acquired == UINT32_MAX)
		return;
	UT_ASSERT(header_locked);
	header_locked = false;
}
static bool accept_checkpoint_debt;
static int checkpoint_calls;
bool
cluster_undo_block0_note_unsynced_header(uint32 segment pg_attribute_unused(),
	uint8 owner pg_attribute_unused(), ClusterUndoPathIntent intent pg_attribute_unused())
{
	checkpoint_calls++;
	return accept_checkpoint_debt;
}

/* Backend path helpers are linked from libpgport_srv. An unexpected ERROR
 * must fail this standalone fixture, never become an accepted I/O result. */
bool
errstart_cold(int level, const char *domain)
{
	return true;
}
int
errcode(int code)
{
	return 0;
}
int
errmsg(const char *fmt, ...)
{
	return 0;
}
int
errmsg_internal(const char *fmt, ...)
{
	return 0;
}
void
errfinish(const char *file, int line, const char *function)
{
	abort();
}

void
cluster_undo_record_note_smgr_open(void)
{}
void
cluster_undo_record_note_smgr_close(void)
{}
void
cluster_undo_record_note_smgr_pread(void)
{}
void
cluster_undo_record_note_smgr_pwrite(void)
{}

void
ExceptionalCondition(const char *conditionName, const char *fileName, int lineNumber)
{
	fprintf(stderr, "assertion failed: %s at %s:%d\n", conditionName, fileName, lineNumber);
	abort();
}

int
BasicOpenFile(const char *fileName, int fileFlags)
{
	if (redo_race_create && (fileFlags & O_CREAT)) {
		int winner;

		redo_race_create = false;
		winner = open(fileName, O_RDWR | O_CREAT | O_EXCL, 0600);
		UT_ASSERT(winner >= 0);
		UT_ASSERT_EQ(pwrite(winner, "winner", 6, 0), 6);
		UT_ASSERT_EQ(close(winner), 0);
	}
	if (observe_file_writer && (fileFlags & O_CREAT))
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
	if (throw_on_open) {
		check_staged_slot(false);
		if (exit_on_open) {
			UT_ASSERT_NOT_NULL(fd_exit_callback);
			if (fd_exit_callback != NULL)
				fd_exit_callback(1, fd_exit_arg);
			/* Exit callbacks run before shmem detaches. The original
			 * writer must already be retired when they return. */
			stage_test_image(&original_header);
		}
		siglongjmp(*PG_exception_stack, 1);
	}
	if (basic_open_forced_error) {
		errno = EACCES;
		return -1;
	}
	if (basic_open_swap_to_symlink) {
		basic_open_swap_to_symlink = false;
		UT_ASSERT_EQ(unlink(fileName), 0);
		UT_ASSERT_EQ(symlink(basic_open_swap_target, fileName), 0);
	}
	return open(fileName, fileFlags, pg_file_create_mode);
}

DIR *
AllocateDir(const char *dirname)
{
	return opendir(dirname);
}

int
FreeDir(DIR *dir)
{
	int result = closedir(dir);

	if (result == 0 && free_dir_forced_error) {
		errno = EIO;
		return -1;
	}
	return result;
}

int
pg_fsync(int fd)
{
	if (observe_file_writer)
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
	fsync_calls++;
	if (fsync_fail_on_call > 0 && fsync_calls == fsync_fail_on_call) {
		errno = EIO;
		return -1;
	}
	return fsync(fd);
}

static int
test_product_ftruncate(int fd, off_t length)
{
	if (observe_file_writer)
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
	redo_extend_calls++;
	if (redo_extend_error || redo_throw_on_extend) {
		redo_failed_fd = fd;
		if (redo_throw_on_extend)
			siglongjmp(*PG_exception_stack, 1);
		errno = EIO;
		return -1;
	}
	return ftruncate(fd, length);
}

static ssize_t
test_product_pwrite(int fd, const void *buf, size_t nbytes, off_t offset)
{
	if (observe_file_writer)
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
	if (observe_header_io)
		check_staged_slot(false);
	if (capacity_test_attached) {
		uint64 sequence;
		UT_ASSERT(!cluster_undo_capacity_change_sample(&sequence));
	}
	if (header_write_expected) {
		UT_ASSERT(header_locked);
		UT_ASSERT_EQ(nbytes, BLCKSZ);
		UT_ASSERT_EQ(offset, 0);
		header_writes++;
	}
	if (redo_throw_on_write) {
		redo_failed_fd = fd;
		pg_re_throw();
	}
	if (pwrite_forced_error) {
		errno = EIO;
		return -1;
	}
	return pwrite(fd, buf, pwrite_half ? nbytes / 2 : nbytes, offset);
}

static ssize_t
test_product_pread(int fd, void *buf, size_t nbytes, off_t offset)
{
	file_preads++;
	if (watch_reuse_read) {
		uint16 count;
		uint64 sequence;
		reuse_read_fd = fd;
		UT_ASSERT(header_locked);
		if (reuse_directory_sequence != 0) {
			UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
			UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &reuse_directory,
														   701, reuse_directory_sequence, &count,
														   &sequence));
		}
	}
	if (pread_forced_error) {
		errno = EIO;
		return -1;
	}
	return pread(fd, buf, nbytes, offset);
}

static int
test_product_close(int fd)
{
	int result;

	product_close_calls++;
	result = close(fd);
	if (result == 0 && product_close_fail_on_call > 0
		&& product_close_calls == product_close_fail_on_call) {
		errno = EIO;
		return -1;
	}
	return result;
}

int
cluster_undo_path_resolve(ClusterUndoPathIntent intent pg_attribute_unused(), uint8 owner_instance,
						  uint32 segment_id, char *buf, size_t buf_size)
{
	int ret = snprintf(buf, buf_size, "%s/seg_%u.dat", publication_dir, (unsigned)segment_id);

	return ret < 0 || (size_t)ret >= buf_size ? -1 : 0;
}

static bool shared_route_available = true;

int
cluster_undo_runtime_shared_path_resolve(uint8 owner, uint32 segment, char *path, size_t capacity,
										 bool *selected)
{
	*selected = true;
	if (!shared_route_available)
		return -1;
	return cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, segment, path,
									 capacity);
}

bool
cluster_undo_segment_header_identity_ok(const char *blockbuf,
										uint32 segment_id pg_attribute_unused(),
										uint8 owner_instance pg_attribute_unused())
{
	return blockbuf != NULL && (unsigned char)blockbuf[0] == 0xa5;
}

#undef pg_pwrite
static int header_stat_error;
static void (*before_header_stat)(void);
static void (*before_leaf_stat)(void);
static void (*after_header_stat)(void);
static int
test_lstat(const char *path, struct stat *st)
{
	int rc;

	if (before_header_stat != NULL) {
		void (*action)(void) = before_header_stat;
		before_header_stat = NULL;
		action();
	}
	if (header_stat_error != 0) {
		errno = header_stat_error;
		return -1;
	}
	rc = lstat(path, st);
	if (rc == 0 && after_header_stat != NULL) {
		void (*action)(void) = after_header_stat;
		after_header_stat = NULL;
		action();
	}
	return rc;
}

static int leaf_lookup_error;
static unsigned leaf_lookups;
static void (*after_leaf_stat)(void);
static int
test_fstatat(int fd, const char *name, struct stat *st, int flags)
{
	int rc;

	leaf_lookups++;
	if (before_leaf_stat != NULL) {
		void (*action)(void) = before_leaf_stat;
		before_leaf_stat = NULL;
		action();
	}
	if (leaf_lookup_error != 0) {
		errno = leaf_lookup_error;
		rc = -1;
	} else
		rc = fstatat(fd, name, st, flags);
	if (after_leaf_stat != NULL) {
		void (*action)(void) = after_leaf_stat;
		int saved_errno = errno;

		after_leaf_stat = NULL;
		action();
		errno = saved_errno;
	}
	return rc;
}

#define fstatat test_fstatat
#define ftruncate test_product_ftruncate
#define lstat test_lstat
#define pg_pwrite test_product_pwrite
#undef pg_pread
#define pg_pread test_product_pread
#define close test_product_close
#include "../../backend/cluster/storage/cluster_undo_smgr.c"
/* Exercise the actual redo opener with the existing directory prepared. */
static ClusterUndoPathIntent redo_open_intent;
static void
ensure_undo_instance_subdir(uint8 owner)
{
	UT_ASSERT(owner >= 1);
}
#define cluster_undo_recovery_intent_for_owner(owner) redo_open_intent
#include "test_cluster_undo_redo_open_native.inc"
static unsigned lifecycle_applies, lifecycle_skips;
static void
test_redo_sync_directory(const char *path, bool is_dir)
{
	int fd = open(path, O_RDONLY);
	UT_ASSERT(is_dir);
	UT_ASSERT_EQ(strcmp(path, publication_dir), 0);
	UT_ASSERT(fd >= 0);
	if (pg_fsync(fd) != 0) {
		(void)close(fd);
		pg_re_throw();
	}
	UT_ASSERT_EQ(close(fd), 0);
}
#define build_undo_segment_path cluster_undo_path_resolve
#define fsync_fname test_redo_sync_directory
#define cluster_vis_bump_recovery_undo_redo_applies() (lifecycle_applies++)
#define cluster_vis_bump_recovery_undo_redo_skips() (lifecycle_skips++)
#pragma push_macro("ereport")
#undef ereport
static void
test_lifecycle_panic(void)
{
	/* A real PANIC does not unwind PG_FINALLY. Inspect at the report site. */
	if (watch_reuse_read) {
		UT_ASSERT(!header_locked);
		UT_ASSERT(reuse_read_fd >= 0);
		UT_ASSERT_EQ(fcntl(reuse_read_fd, F_GETFD), -1);
		UT_ASSERT_EQ(errno, EBADF);
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
	}
	siglongjmp(*PG_exception_stack, 1);
}
#define ereport(level, rest) test_lifecycle_panic()
#include "test_cluster_undo_lifecycle_native.inc"
#define cluster_tt_durable_count_redo_apply() ((void)0)
static const UBA InvalidUbaVal = InvalidUba_init;
#include "test_cluster_undo_bind_native.inc"
#undef cluster_tt_durable_count_redo_apply
#pragma pop_macro("ereport")
#undef fsync_fname
#undef build_undo_segment_path
#undef cluster_vis_bump_recovery_undo_redo_applies
#undef cluster_vis_bump_recovery_undo_redo_skips
#undef cluster_undo_recovery_intent_for_owner
#undef fstatat
#undef ftruncate
#undef lstat
#undef close
#undef pg_pwrite
#undef pg_pread

static void
resolve_final(char path[MAXPGPATH])
{
	UT_ASSERT_EQ(cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, path, MAXPGPATH),
				 0);
}

static void
remove_if_present(const char *path)
{
	if (path != NULL && path[0] != '\0')
		(void)unlink(path);
}

static void
write_segment_file(const char *path, const char *block0, off_t size)
{
	int fd = open(path, O_RDWR | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);

	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(ftruncate(fd, size), 0);
	if (size >= BLCKSZ)
		UT_ASSERT_EQ(pwrite(fd, block0, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(close(fd), 0);
}

static void
write_empty_file(const char *path)
{
	int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);

	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(close(fd), 0);
}

static void
make_page(char page[BLCKSZ], unsigned char marker)
{
	cluster_undo_segment_make_header_bytes(1, 1, page);
	page[0] = (char)marker;
	page[BLCKSZ - 1] = (char)(marker ^ 0xff);
	((PageHeader)page)->pd_checksum = pg_checksum_page(page, 0);
}

static void
resolve_root_descriptor(char path[MAXPGPATH])
{
	UT_ASSERT(snprintf(path, MAXPGPATH, "%s/pgrac_undo_root.control", publication_dir) < MAXPGPATH);
}

static int
count_root_descriptor_temps(void)
{
	DIR *dir = opendir(publication_dir);
	struct dirent *entry;
	int count = 0;

	UT_ASSERT_NOT_NULL(dir);
	if (dir == NULL)
		return -1;
	while ((entry = readdir(dir)) != NULL) {
		if (strstr(entry->d_name, "pgrac_undo_root.control.pgrac-rdtmp.") == entry->d_name)
			count++;
	}
	UT_ASSERT_EQ(closedir(dir), 0);
	return count;
}

UT_TEST(test_probe_distinguishes_absent_and_preserves_output)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	memset(page, 0x6d, sizeof(page));
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, page),
				 CLUSTER_UNDO_SMGR_FINAL_ABSENT);
	UT_ASSERT_EQ((unsigned char)page[0], 0x6d);
	UT_ASSERT_EQ((unsigned char)page[BLCKSZ - 1], 0x6d);
}

UT_TEST(test_probe_accepts_only_exact_full_identity)
{
	char final[MAXPGPATH];
	char expected[BLCKSZ];
	char observed[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(expected, 0xa5);
	write_segment_file(final, expected, UNDO_SEGMENT_SIZE_BYTES);
	memset(observed, 0, sizeof(observed));
	fsync_calls = 0;
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, observed),
				 CLUSTER_UNDO_SMGR_FINAL_EXACT);
	UT_ASSERT_EQ(fsync_calls, 1);
	UT_ASSERT_EQ(memcmp(observed, expected, BLCKSZ), 0);
	remove_if_present(final);
}

UT_TEST(test_probe_classifies_short_or_wrong_identity_as_invalid)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];
	char observed[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, BLCKSZ);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, observed),
				 CLUSTER_UNDO_SMGR_FINAL_INVALID);
	remove_if_present(final);

	make_page(page, 0x5a);
	write_segment_file(final, page, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, observed),
				 CLUSTER_UNDO_SMGR_FINAL_INVALID);
	remove_if_present(final);
}

UT_TEST(test_probe_reports_non_absent_open_failure_as_io_error)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, UNDO_SEGMENT_SIZE_BYTES);
	basic_open_forced_error = true;
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, page),
				 CLUSTER_UNDO_SMGR_FINAL_IO_ERROR);
	basic_open_forced_error = false;
	remove_if_present(final);
}

UT_TEST(test_probe_close_failure_overrides_invalid_size)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, BLCKSZ);
	product_close_calls = 0;
	product_close_fail_on_call = 1;
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, page),
				 CLUSTER_UNDO_SMGR_FINAL_IO_ERROR);
	product_close_fail_on_call = 0;
	remove_if_present(final);
}

UT_TEST(test_temp_is_same_directory_boot_unique_and_exactly_cleaned)
{
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	char sibling[MAXPGPATH];
	int fd;

	resolve_final(final);
	remove_if_present(final);
	temp[0] = '\0';
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT(strncmp(temp, publication_dir, strlen(publication_dir)) == 0);
	UT_ASSERT(strstr(temp, ".pgrac-b0tmp.") != NULL);
	UT_ASSERT(access(temp, F_OK) == 0);

	UT_ASSERT(snprintf(sibling, sizeof(sibling), "%s.sibling", temp) < (int)sizeof(sibling));
	fd = open(sibling, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(close(fd), 0);
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_cleanup(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT(access(sibling, F_OK) == 0);
	remove_if_present(sibling);
}

UT_TEST(test_cleanup_rejects_final_path)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT(
		!cluster_undo_smgr_provision_temp_cleanup(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, final));
	UT_ASSERT(access(final, F_OK) == 0);
	remove_if_present(final);
}

UT_TEST(test_startup_cleanup_removes_boot_foreign_temp_and_fsyncs_directory)
{
	char final[MAXPGPATH];
	char foreign[MAXPGPATH];

	resolve_final(final);
	UT_ASSERT(snprintf(foreign, sizeof(foreign), "%s.pgrac-b0tmp.777.888.1", final)
			  < (int)sizeof(foreign));
	remove_if_present(foreign);
	write_empty_file(foreign);

	fsync_calls = 0;
	UT_ASSERT(cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT(access(foreign, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(fsync_calls, 1);
}

UT_TEST(test_startup_cleanup_refuses_current_boot_temp)
{
	char current[MAXPGPATH];

	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, current));
	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT(access(current, F_OK) == 0);
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_cleanup(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, current));
}

UT_TEST(test_startup_cleanup_refuses_symlink_with_valid_foreign_name)
{
	char final[MAXPGPATH];
	char foreign[MAXPGPATH];

	resolve_final(final);
	UT_ASSERT(snprintf(foreign, sizeof(foreign), "%s.pgrac-b0tmp.777.888.2", final)
			  < (int)sizeof(foreign));
	remove_if_present(foreign);
	UT_ASSERT_EQ(symlink("does-not-exist", foreign), 0);

	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT_EQ(access(foreign, F_OK), -1);
	UT_ASSERT_EQ(errno, ENOENT);
	{
		struct stat st;

		UT_ASSERT_EQ(lstat(foreign, &st), 0);
		UT_ASSERT(S_ISLNK(st.st_mode));
	}
	remove_if_present(foreign);
}

UT_TEST(test_startup_cleanup_refuses_malformed_temp_and_preserves_final)
{
	char final[MAXPGPATH];
	char malformed[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT(snprintf(malformed, sizeof(malformed), "%s.pgrac-b0tmp.bad.888.3", final)
			  < (int)sizeof(malformed));
	remove_if_present(malformed);
	write_empty_file(malformed);

	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT(access(malformed, F_OK) == 0);
	UT_ASSERT(access(final, F_OK) == 0);
	remove_if_present(malformed);
	remove_if_present(final);
}

UT_TEST(test_startup_cleanup_refuses_truncated_temp_marker)
{
	char final[MAXPGPATH];
	char malformed[MAXPGPATH];

	resolve_final(final);
	UT_ASSERT(snprintf(malformed, sizeof(malformed), "%s.pgrac-b0tmp", final)
			  < (int)sizeof(malformed));
	remove_if_present(malformed);
	write_empty_file(malformed);

	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT(access(malformed, F_OK) == 0);
	remove_if_present(malformed);
}

UT_TEST(test_startup_cleanup_empty_namespace_preserves_ordinary_final)
{
	char final[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	write_segment_file(final, page, UNDO_SEGMENT_SIZE_BYTES);
	fsync_calls = 0;
	UT_ASSERT(cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	UT_ASSERT(access(final, F_OK) == 0);
	UT_ASSERT_EQ(fsync_calls, 0);
	remove_if_present(final);
}

UT_TEST(test_startup_cleanup_propagates_directory_close_failure)
{
	free_dir_forced_error = true;
	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	free_dir_forced_error = false;
}

UT_TEST(test_startup_cleanup_propagates_directory_fsync_failure)
{
	char final[MAXPGPATH];
	char foreign[MAXPGPATH];

	resolve_final(final);
	UT_ASSERT(snprintf(foreign, sizeof(foreign), "%s.pgrac-b0tmp.777.888.4", final)
			  < (int)sizeof(foreign));
	remove_if_present(foreign);
	write_empty_file(foreign);

	fsync_calls = 0;
	fsync_fail_on_call = 1;
	UT_ASSERT(!cluster_undo_smgr_cleanup_boot_foreign_temps(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1));
	fsync_fail_on_call = 0;
	UT_ASSERT(access(foreign, F_OK) != 0 && errno == ENOENT);
}

UT_TEST(test_publish_is_no_replace_and_fsyncs_file_and_parent)
{
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	char page[BLCKSZ];
	char observed[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	fsync_calls = 0;
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, page),
				 CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED);
	UT_ASSERT_EQ(fsync_calls, 2);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, observed),
				 CLUSTER_UNDO_SMGR_FINAL_EXACT);
	UT_ASSERT_EQ(memcmp(observed, page, BLCKSZ), 0);
	remove_if_present(final);
}

UT_TEST(test_eexist_loser_never_overwrites_final_and_drops_own_temp)
{
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	char winner[BLCKSZ];
	char loser[BLCKSZ];
	char observed[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(winner, 0xa5);
	winner[1] = 0x11;
	((PageHeader)winner)->pd_checksum = pg_checksum_page(winner, 0);
	write_segment_file(final, winner, UNDO_SEGMENT_SIZE_BYTES);
	make_page(loser, 0xa5);
	loser[1] = 0x22;
	((PageHeader)loser)->pd_checksum = pg_checksum_page(loser, 0);
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, loser),
				 CLUSTER_UNDO_SMGR_PUBLISH_EXISTS);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, observed),
				 CLUSTER_UNDO_SMGR_FINAL_EXACT);
	UT_ASSERT_EQ(memcmp(observed, winner, BLCKSZ), 0);
	remove_if_present(final);
}

UT_TEST(test_eexist_invalid_final_is_never_repaired_or_overwritten)
{
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	char invalid[BLCKSZ];
	char candidate[BLCKSZ];
	char observed[BLCKSZ];
	int fd;

	resolve_final(final);
	remove_if_present(final);
	make_page(invalid, 0x5a);
	invalid[1] = 0x33;
	write_segment_file(final, invalid, UNDO_SEGMENT_SIZE_BYTES);
	make_page(candidate, 0xa5);
	candidate[1] = 0x44;
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, candidate),
				 CLUSTER_UNDO_SMGR_PUBLISH_INVALID);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	fd = open(final, O_RDONLY | PG_BINARY);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pread(fd, observed, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(close(fd), 0);
	UT_ASSERT_EQ(memcmp(observed, invalid, BLCKSZ), 0);
	remove_if_present(final);
}

UT_TEST(test_eexist_retry_fsyncs_parent_after_prior_parent_fsync_failure)
{
	char final[MAXPGPATH];
	char failed_temp[MAXPGPATH];
	char retry_temp[MAXPGPATH];
	char page[BLCKSZ];

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
													  failed_temp));
	fsync_calls = 0;
	fsync_fail_on_call = 2;
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  failed_temp, page),
				 CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
	UT_ASSERT(access(final, F_OK) == 0);
	UT_ASSERT(access(failed_temp, F_OK) != 0 && errno == ENOENT);

	UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
													  retry_temp));
	fsync_calls = 0;
	fsync_fail_on_call = 0;
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  retry_temp, page),
				 CLUSTER_UNDO_SMGR_PUBLISH_EXISTS);
	UT_ASSERT_EQ(fsync_calls, 2);
	UT_ASSERT(access(retry_temp, F_OK) != 0 && errno == ENOENT);
	remove_if_present(final);
}

UT_TEST(test_temp_write_failure_closes_fd_and_removes_only_owned_temp)
{
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	char sibling[MAXPGPATH];
	char page[BLCKSZ];
	int fd;

	resolve_final(final);
	remove_if_present(final);
	make_page(page, 0xa5);
	UT_ASSERT(
		cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT(snprintf(sibling, sizeof(sibling), "%s.sibling", temp) < (int)sizeof(sibling));
	fd = open(sibling, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(close(fd), 0);

	product_close_calls = 0;
	pwrite_forced_error = true;
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, page),
				 CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
	pwrite_forced_error = false;
	UT_ASSERT_EQ(product_close_calls, 1);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT(access(sibling, F_OK) == 0);
	UT_ASSERT(access(final, F_OK) != 0 && errno == ENOENT);
	remove_if_present(sibling);
}

UT_TEST(test_root_descriptor_mirror_publish_is_exact_and_durable)
{
	char final[MAXPGPATH];
	uint8 image[512];
	uint8 observed[512];
	struct stat st;
	int i;

	resolve_root_descriptor(final);
	remove_if_present(final);
	for (i = 0; i < 512; i++)
		image[i] = (uint8)(i ^ 0x39);
	memset(observed, 0xa5, sizeof(observed));
	fsync_calls = 0;
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, image),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_PUBLISHED);
	UT_ASSERT_EQ(fsync_calls, 2);
	UT_ASSERT_EQ(count_root_descriptor_temps(), 0);
	UT_ASSERT_EQ(lstat(final, &st), 0);
	UT_ASSERT(S_ISREG(st.st_mode));
	UT_ASSERT_EQ(st.st_size, 512);
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, image, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT);
	UT_ASSERT_EQ(memcmp(observed, image, sizeof(image)), 0);
	remove_if_present(final);
}

UT_TEST(test_root_descriptor_mirror_eexist_is_validate_only)
{
	char final[MAXPGPATH];
	uint8 winner[512];
	uint8 loser[512];
	uint8 observed[512];
	int i;

	resolve_root_descriptor(final);
	remove_if_present(final);
	for (i = 0; i < 512; i++) {
		winner[i] = (uint8)(i ^ 0x6d);
		loser[i] = (uint8)(i ^ 0xc3);
	}
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, winner),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_PUBLISHED);
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, winner),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT);
	UT_ASSERT_EQ(count_root_descriptor_temps(), 0);
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, loser),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD);
	UT_ASSERT_EQ(count_root_descriptor_temps(), 0);
	memset(observed, 0, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, winner, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT);
	UT_ASSERT_EQ(memcmp(observed, winner, sizeof(winner)), 0);
	remove_if_present(final);
}

UT_TEST(test_root_descriptor_mirror_reads_exact_retry_candidate)
{
	char final[MAXPGPATH];
	uint8 image[512];
	uint8 observed[512];
	int i;

	resolve_root_descriptor(final);
	remove_if_present(final);
	for (i = 0; i < 512; i++)
		image[i] = (uint8)(i ^ 0x91);
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, image),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_PUBLISHED);
	memset(observed, 0, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_read_candidate(publication_dir, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT);
	UT_ASSERT_EQ(memcmp(observed, image, sizeof(image)), 0);
	remove_if_present(final);
}

UT_TEST(test_root_descriptor_mirror_probe_rejects_short_and_symlink)
{
	char final[MAXPGPATH];
	char target[MAXPGPATH];
	uint8 expected[512];
	uint8 sentinel[512];
	uint8 observed[512];
	int fd;

	resolve_root_descriptor(final);
	remove_if_present(final);
	memset(expected, 0x5a, sizeof(expected));
	memset(sentinel, 0x7c, sizeof(sentinel));
	observed[0] = 0;
	memcpy(observed, sentinel, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, expected, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_ABSENT);
	UT_ASSERT_EQ(memcmp(observed, sentinel, sizeof(observed)), 0);

	fd = open(final, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(write(fd, expected, 511), 511);
	UT_ASSERT_EQ(close(fd), 0);
	memcpy(observed, sentinel, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, expected, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD);
	UT_ASSERT_EQ(memcmp(observed, sentinel, sizeof(observed)), 0);
	remove_if_present(final);

	UT_ASSERT(snprintf(target, sizeof(target), "%s/root-target", publication_dir)
			  < (int)sizeof(target));
	remove_if_present(target);
	fd = open(target, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(write(fd, expected, sizeof(expected)), sizeof(expected));
	UT_ASSERT_EQ(close(fd), 0);
	UT_ASSERT_EQ(symlink(target, final), 0);
	memcpy(observed, sentinel, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, expected, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD);
	UT_ASSERT_EQ(memcmp(observed, sentinel, sizeof(observed)), 0);
	remove_if_present(final);
	remove_if_present(target);
}

UT_TEST(test_root_descriptor_mirror_probe_rejects_lstat_open_symlink_swap)
{
	char final[MAXPGPATH];
	char target[MAXPGPATH];
	uint8 expected[512];
	uint8 sentinel[512];
	uint8 observed[512];
	int fd;

	resolve_root_descriptor(final);
	remove_if_present(final);
	UT_ASSERT(snprintf(target, sizeof(target), "%s/root-race-target", publication_dir)
			  < (int)sizeof(target));
	remove_if_present(target);
	memset(expected, 0x2d, sizeof(expected));
	memset(sentinel, 0xb6, sizeof(sentinel));

	fd = open(final, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(write(fd, sentinel, sizeof(sentinel)), sizeof(sentinel));
	UT_ASSERT_EQ(close(fd), 0);
	fd = open(target, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, pg_file_create_mode);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(write(fd, expected, sizeof(expected)), sizeof(expected));
	UT_ASSERT_EQ(close(fd), 0);

	strlcpy(basic_open_swap_target, target, sizeof(basic_open_swap_target));
	basic_open_swap_to_symlink = true;
	memcpy(observed, sentinel, sizeof(observed));
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_probe(publication_dir, expected, observed),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD);
	UT_ASSERT(!basic_open_swap_to_symlink);
	UT_ASSERT_EQ(memcmp(observed, sentinel, sizeof(observed)), 0);

	remove_if_present(final);
	remove_if_present(target);
}

UT_TEST(test_root_descriptor_mirror_write_failure_cleans_owned_temp)
{
	char final[MAXPGPATH];
	uint8 image[512];

	resolve_root_descriptor(final);
	remove_if_present(final);
	memset(image, 0x4b, sizeof(image));
	pwrite_forced_error = true;
	UT_ASSERT_EQ(cluster_undo_smgr_root_descriptor_publish(publication_dir, image),
				 CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR);
	pwrite_forced_error = false;
	UT_ASSERT(access(final, F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(count_root_descriptor_temps(), 0);
}

UT_TEST(test_recovery_file_materializes_absent_without_publishing_header)
{
	char original_dir[MAXPGPATH], path[MAXPGPATH];
	PGAlignedBlock header, before, after;
	ClusterUndoSmgrRecoveryFileV1 file, materialized;

	strlcpy(original_dir, publication_dir, sizeof(original_dir));
	strlcat(publication_dir, "/instance_1", sizeof(publication_dir));
	resolve_final(path);
	make_page(header.data, 0xa5);
	UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &file, before.data));
	UT_ASSERT(!file.exists);
	UT_ASSERT(cluster_undo_smgr_recovery_read_block_v1(1, 1, 9, &file, after.data));
	UT_ASSERT(memcmp(before.data, after.data, BLCKSZ) == 0);
	UT_ASSERT(access(publication_dir, F_OK) != 0 && errno == ENOENT);
	fsync_calls = 0;
	UT_ASSERT(cluster_undo_smgr_recovery_materialize_v1(1, 1, &file, before.data, header.data));
	UT_ASSERT_EQ(fsync_calls, 3);
	UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &materialized, after.data));
	UT_ASSERT(materialized.exists && materialized.size == UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT(memcmp(before.data, after.data, BLCKSZ) == 0);
	/* A raced-in file never satisfies the old absent observation. */
	UT_ASSERT(!cluster_undo_smgr_recovery_materialize_v1(1, 1, &file, before.data, header.data));
	UT_ASSERT_EQ(unlink(path), 0);
	UT_ASSERT_EQ(rmdir(publication_dir), 0);
	strlcpy(publication_dir, original_dir, sizeof(publication_dir));
}

UT_TEST(test_recovery_file_short_tail_and_errors_are_distinct)
{
	char path[MAXPGPATH];
	PGAlignedBlock header, before, after, saved;
	ClusterUndoSmgrRecoveryFileV1 file, observed;
	int fd;

	resolve_final(path);
	make_page(header.data, 0xa5);
	write_segment_file(path, header.data, BLCKSZ + 17);
	UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &file, before.data));
	UT_ASSERT(file.exists && file.size == BLCKSZ + 17);
	UT_ASSERT(cluster_undo_smgr_recovery_read_block_v1(1, 1, 1, &file, after.data));
	memset(saved.data, 0, BLCKSZ);
	UT_ASSERT(memcmp(after.data, saved.data, BLCKSZ) == 0);
	memset(saved.data, 0x7b, BLCKSZ);
	after = saved;
	pread_forced_error = true;
	UT_ASSERT(!cluster_undo_smgr_recovery_probe_v1(1, 1, &observed, after.data));
	UT_ASSERT(memcmp(after.data, saved.data, BLCKSZ) == 0);
	UT_ASSERT(!cluster_undo_smgr_recovery_read_block_v1(1, 1, 1, &file, after.data));
	UT_ASSERT(memcmp(after.data, saved.data, BLCKSZ) == 0);
	pread_forced_error = false;
	basic_open_forced_error = true;
	UT_ASSERT(!cluster_undo_smgr_recovery_probe_v1(1, 1, &observed, after.data));
	basic_open_forced_error = false;
	/* Mutating even one observed header byte invalidates the full-image write. */
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, saved.data, 1, 100), 1);
	UT_ASSERT_EQ(close(fd), 0);
	UT_ASSERT(!cluster_undo_smgr_recovery_materialize_v1(1, 1, &file, before.data, header.data));
	UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &observed, after.data));
	UT_ASSERT_EQ(observed.size, BLCKSZ + 17);
	UT_ASSERT_EQ(unlink(path), 0);
}

UT_TEST(test_recovery_file_requires_all_durability_barriers_and_preserves_bytes)
{
	for (int failure = 1; failure <= 3; failure++) {
		char path[MAXPGPATH];
		PGAlignedBlock header, before, after;
		ClusterUndoSmgrRecoveryFileV1 file, changed;
		int fd;

		resolve_final(path);
		make_page(header.data, 0xa5);
		write_segment_file(path, header.data, BLCKSZ + 17);
		fd = open(path, O_RDWR);
		UT_ASSERT(fd >= 0);
		UT_ASSERT_EQ(pwrite(fd, "kept", 4, BLCKSZ + 1), 4);
		UT_ASSERT_EQ(close(fd), 0);
		UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &file, before.data));
		fsync_calls = 0;
		fsync_fail_on_call = failure;
		UT_ASSERT(
			!cluster_undo_smgr_recovery_materialize_v1(1, 1, &file, before.data, header.data));
		fsync_fail_on_call = 0;
		UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(1, 1, &changed, after.data));
		UT_ASSERT_EQ(changed.size, UNDO_SEGMENT_SIZE_BYTES);
		UT_ASSERT(memcmp(after.data, before.data, BLCKSZ) == 0);
		fsync_calls = 0;
		UT_ASSERT(
			cluster_undo_smgr_recovery_materialize_v1(1, 1, &changed, after.data, header.data));
		UT_ASSERT_EQ(fsync_calls, 3);
		UT_ASSERT(cluster_undo_smgr_recovery_read_block_v1(1, 1, 1, &changed, after.data));
		UT_ASSERT(memcmp(after.data + 1, "kept", 4) == 0);
		UT_ASSERT_EQ(unlink(path), 0);
	}
}

UT_TEST(test_published_header_has_whole_page_checksum)
{
	PGAlignedBlock page, observed;
	char temp[MAXPGPATH], path[MAXPGPATH];
	uint16 stored;

	resolve_final(path);
	remove_if_present(path);
	cluster_undo_segment_make_header_bytes(1, 1, page.data);
	/* Existing publication identity fixture only recognizes its marker. */
	page.data[0] = (char)0xa5;
	UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, temp));
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, temp, page.data), CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, observed.data), CLUSTER_UNDO_SMGR_FINAL_EXACT);
	stored = ((PageHeader)observed.data)->pd_checksum;
	UT_ASSERT(stored != 0);
	UT_ASSERT_EQ(stored, pg_checksum_page(observed.data, 0));
	remove_if_present(path);
}

UT_TEST(test_header_range_writer_preserves_other_slots_under_whole_page_lock)
{
	PGAlignedBlock page, observed, expected;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)page.data;
	TTSlot terminal;
	char path[MAXPGPATH];
	int fd;

	resolve_final(path);
	cluster_undo_segment_make_header_bytes(1, 1, page.data);
	header->tt_slots[4].xid = 802;
	header->tt_slots[4].wrap = 7;
	header->tt_slots[4].status = TT_SLOT_ACTIVE;
	header->tt_slots[47].xid = 900;
	header->tt_slots[47].wrap = 9;
	header->tt_slots[47].status = TT_SLOT_ACTIVE;
	/* A zero-checksum legacy page can be updated, never qualified by reading. */
	write_segment_file(path, page.data, UNDO_SEGMENT_SIZE_BYTES);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	terminal = header->tt_slots[4];
	terminal.status = TT_SLOT_COMMITTED;
	terminal.commit_scn = 999;
	expected = page;
	((UndoSegmentHeaderData *)expected.data)->tt_slots[4] = terminal;
	((PageHeader)expected.data)->pd_checksum = pg_checksum_page(expected.data, 0);
	cluster_undo_capacity_fence_init(&capacity_test_fence);
	cluster_undo_capacity_fence_attach(&capacity_test_fence);
	capacity_test_attached = true;
	header_write_expected = true;
	header_writes = fsync_calls = 0;
	UT_ASSERT(cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, offsetof(UndoSegmentHeaderData, tt_slots[4]), (char *)&terminal, sizeof(terminal)));
	{
		uint64 sequence;
		UT_ASSERT(cluster_undo_capacity_change_sample(&sequence));
	}
	capacity_test_attached = false;
	cluster_undo_capacity_fence_attach(NULL);
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT_EQ(fsync_calls, 1);
	UT_ASSERT(!header_locked);
	UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT(memcmp(observed.data, expected.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(cluster_undo_segment_header_integrity(observed.data), CLUSTER_UNDO_HEADER_VALID);
	/* A protected corrupt predecessor is not resealed by a slot update. */
	observed.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT_EQ(pwrite(fd, observed.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, offsetof(UndoSegmentHeaderData, tt_slots[4]), (char *)&terminal, sizeof(terminal)));
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT(!header_locked);
	header_write_expected = false;
	UT_ASSERT_EQ(close(fd), 0);
	remove_if_present(path);
}

UT_TEST(test_torn_header_range_write_remains_corrupt_and_blocks_next_patch)
{
	PGAlignedBlock page, observed;
	char path[MAXPGPATH], tail = 0x31;
	int fd;

	resolve_final(path);
	cluster_undo_segment_make_header_bytes(1, 1, page.data);
	((PageHeader)page.data)->pd_checksum = pg_checksum_page(page.data, 0);
	write_segment_file(path, page.data, UNDO_SEGMENT_SIZE_BYTES);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	header_write_expected = pwrite_half = true;
	header_writes = 0;
	UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, BLCKSZ - 1, &tail, 1));
	pwrite_half = false;
	UT_ASSERT(!header_locked);
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(cluster_undo_segment_header_integrity(observed.data), CLUSTER_UNDO_HEADER_CORRUPT);
	UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, BLCKSZ - 1, &tail, 1));
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT(!header_locked);
	header_write_expected = false;
	UT_ASSERT_EQ(close(fd), 0);
	remove_if_present(path);
}

static ClusterUndoBlock0ResolvedRoot
inventory_root(uint64 incarnation, uint32 segment)
{
	ClusterUndoRootDescriptorV1 descriptor = { .descriptor_incarnation = incarnation,
											   .root_kind = CLUSTER_UNDO_ROOT_KIND_SHARED,
											   .owner_node = -1,
											   .root_uuid = { 1 },
											   .system_identifier = 1 };
	ClusterUndoBlock0ResolvedRoot root;
	UT_ASSERT(cluster_undo_root_namespace_id(incarnation, 0, &descriptor.namespace_id));
	UT_ASSERT(cluster_undo_root_descriptor_resolve(&descriptor, CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1,
												   segment, &root));
	return root;
}

static void
initialize_inventory_segment(uint32 segment, ClusterTTInventoryImageKey *key, PGAlignedBlock *page,
							 char path[MAXPGPATH])
{
	ClusterUndoBlock0ResolvedRoot root = inventory_root(1, segment);
	struct stat file;
	TTSlot *slot = &((UndoSegmentHeaderData *)page->data)->tt_slots[0];

	UT_ASSERT(cluster_tt_inventory_local_scope(&root, &key->scope));
	key->segment_id = segment;
	key->generation = (ClusterUndoBlock0Generation){ true, 0 };
	cluster_undo_segment_make_header_bytes(segment, 1, page->data);
	slot->xid = 701;
	slot->status = TT_SLOT_ACTIVE;
	UT_ASSERT(cluster_undo_segment_header_seal(page->data));
	UT_ASSERT_EQ(cluster_undo_path_resolve(root.intent, 1, segment, path, MAXPGPATH), 0);
	write_segment_file(path, page->data, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT_EQ(stat(path, &file), 0);
	key->file = (ClusterUndoSmgrRecoveryFileV1){ .exists = true,
												 .device = file.st_dev,
												 .inode = file.st_ino,
												 .size = file.st_size };
}

static void
initialize_inventory_file(ClusterUndoBlock0ResolvedRoot *root, char path[MAXPGPATH])
{
	reset_inventory_bank();
	initialize_inventory_segment(1, &observed_key, &original_header, path);
	*root = observed_key.scope.root;
}

UT_TEST(test_shared_header_writers_invalidate_inventory_at_real_io)
{
	ClusterUndoBlock0ResolvedRoot root;
	enum { WHOLE, RANGE, SHORT_WRITE, SYNC_ERROR, OPEN_ERROR, BACKEND_EXIT, DIRECT_FD };
	PGAlignedBlock successor;
	const TTSlot *next_slot = &((UndoSegmentHeaderData *)successor.data)->tt_slots[0];
	char path[MAXPGPATH];
	volatile bool caught = false;
	int fd;

	initialize_inventory_file(&root, path);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	successor = original_header;
	((UndoSegmentHeaderData *)successor.data)->tt_slots[0].xid = 702;
	for (int scenario = WHOLE; scenario <= DIRECT_FD; scenario++) {
		/* Restore the exact on-disk predecessor before qualifying each case. */
		UT_ASSERT_EQ(pwrite(fd, original_header.data, BLCKSZ, 0), BLCKSZ);
		stage_test_image(&original_header);
		check_staged_slot(true);
		UT_ASSERT(cluster_undo_smgr_write_block(root.intent, 1, 1, 1, original_header.data, false));
		check_staged_slot(true); /* A data block does not change the TT. */

		observe_header_io = true;
		if (scenario == WHOLE || scenario == SHORT_WRITE) {
			pwrite_half = scenario == SHORT_WRITE;
			UT_ASSERT_EQ(cluster_undo_smgr_write_block(root.intent, 1, 1, 0, successor.data, true),
						 !pwrite_half);
			pwrite_half = false;
		} else if (scenario == OPEN_ERROR || scenario == BACKEND_EXIT) {
			caught = false;
			exit_on_open = scenario == BACKEND_EXIT;
			cluster_undo_smgr_fd_cache_reset();
			throw_on_open = true;
			PG_TRY();
			{
				(void)cluster_undo_smgr_write_header_bytes(
					root.intent, 1, 1, offsetof(UndoSegmentHeaderData, tt_slots),
					(const char *)next_slot, sizeof(*next_slot));
			}
			PG_CATCH();
			{
				caught = true;
			}
			PG_END_TRY();
			throw_on_open = false;
			UT_ASSERT(caught);
		} else if (scenario == DIRECT_FD) {
			UT_ASSERT(cluster_undo_smgr_header_writer_write(
				fd, root.intent, 1, 1, offsetof(UndoSegmentHeaderData, tt_slots),
				(const char *)next_slot, sizeof(*next_slot)));
		} else {
			fsync_fail_on_call = scenario == SYNC_ERROR ? fsync_calls + 1 : 0;
			UT_ASSERT_EQ(cluster_undo_smgr_write_header_bytes(
							 root.intent, 1, 1, offsetof(UndoSegmentHeaderData, tt_slots),
							 (const char *)next_slot, sizeof(*next_slot)),
						 scenario == RANGE);
			fsync_fail_on_call = 0;
		}
		observe_header_io = false;
		check_staged_slot(exit_on_open);
		exit_on_open = false;
		if (scenario == WHOLE || scenario == RANGE || scenario == DIRECT_FD) {
			TTSlot persisted;

			UT_ASSERT_EQ(
				pread(fd, &persisted, sizeof(persisted), offsetof(UndoSegmentHeaderData, tt_slots)),
				sizeof(persisted));
			UT_ASSERT_EQ(persisted.xid, 702);
		}
	}
	UT_ASSERT_EQ(close(fd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

static void
check_named_header(const char *path, const PGAlignedBlock *expected)
{
	PGAlignedBlock disk;
	int fd = open(path, O_RDONLY);

	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(memcmp(disk.data, expected->data, BLCKSZ), 0);
	UT_ASSERT_EQ(close(fd), 0);
}

static void
initialize_cold_inventory_file(char path[MAXPGPATH])
{
	ClusterUndoBlock0ResolvedRoot root;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)original_header.data;

	int fd;

	initialize_inventory_file(&root, path);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, original_header.data));
	header->tt_slots[47]
		= (TTSlotV2){ .xid = 701, .original_full_xid = 701, .status = TT_SLOT_ACTIVE, .wrap = 2 };
	UT_ASSERT(cluster_undo_segment_header_seal(original_header.data));
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, original_header.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(close(fd), 0);
}

UT_TEST(test_inventory_absence_requires_a_missing_leaf_in_the_held_directory)
{
	ClusterUndoBlock0ResolvedRoot root;
	char path[MAXPGPATH];
	int dirfd;
	uint64 sequence;
	const int failures[] = { EACCES, EIO, ESTALE };

	initialize_inventory_file(&root, path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	remove_if_present(path);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 2, dirfd));
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, -1));
	shared_route_available = false;
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	shared_route_available = true;
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	sequence = cluster_tt_inventory_cold_sequence(&observed_key);
	UT_ASSERT(sequence > 0 && sequence < UINT64_MAX);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), sequence);
	for (unsigned int i = 0; i < lengthof(failures); i++) {
		leaf_lookup_error = failures[i];
		UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
		leaf_lookup_error = 0;
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) > sequence);
		UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
		sequence = cluster_tt_inventory_cold_sequence(&observed_key);
	}
	UT_ASSERT_EQ(symlink("missing-target", path), 0);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	remove_if_present(path);
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_local_writer_invalidates_the_missing_record_before_io)
{
	ClusterUndoBlock0ResolvedRoot root;
	ClusterTTInventoryWrite writer = { 0 };
	char path[MAXPGPATH];
	int dirfd;
	uint64 sequence;
	uint16 count;
	unsigned lookups;
	unsigned reads;

	initialize_inventory_file(&root, path);
	remove_if_present(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	lookups = leaf_lookups;
	reads = file_preads;
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(leaf_lookups, lookups + 1);
	UT_ASSERT(!cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &sequence));
	UT_ASSERT(cluster_tt_inventory_begin(&observed_key, &writer));
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(leaf_lookups, lookups + 1);
	UT_ASSERT(!cluster_tt_inventory_finish(&writer, NULL, NULL));
	sequence = cluster_tt_inventory_cold_sequence(&observed_key);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) > sequence);
	UT_ASSERT_EQ(leaf_lookups, lookups + 2);
	UT_ASSERT_EQ(file_preads, reads);
	UT_ASSERT_EQ(close(dirfd), 0);
}

static void
advance_inventory_writer(void)
{
	ClusterTTInventoryImageKey other = { .segment_id = 2 };
	ClusterTTInventoryWrite writer = { 0 };

	UT_ASSERT(cluster_tt_inventory_begin(&other, &writer));
	UT_ASSERT(!cluster_tt_inventory_finish(&writer, NULL, NULL));
}

static void
withdraw_shared_route(void)
{
	shared_route_available = false;
}

static void
replace_inventory_directory(void)
{
	char old[MAXPGPATH];
	UT_ASSERT(snprintf(old, sizeof(old), "%s.old", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rename(publication_dir, old), 0);
	UT_ASSERT_EQ(mkdir(publication_dir, 0700), 0);
}


static ClusterTTInventoryDirectory
inventory_dir_identity(int fd)
{
	struct stat st;
	UT_ASSERT_EQ(fstat(fd, &st), 0);
	return (ClusterTTInventoryDirectory){ .device = st.st_dev, .inode = st.st_ino };
}

static void
stage_directory_range(int dirfd, uint64 incarnation, uint32 first, uint32 last)
{
	for (uint32 i = first; i <= last; i++) {
		ClusterUndoBlock0ResolvedRoot root = inventory_root(incarnation, i);
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&root, i, dirfd));
	}
}

UT_TEST(test_complete_inventory_counts_all_names_in_one_directory_at_one_sequence)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryWrite writer = { 0 };
	ClusterTTInventoryFlush flush = { 0 };
	PGAlignedBlock disk;
	ClusterTTInventoryDirectory directory;
	ClusterUndoBlock0ResolvedRoot last = inventory_root(1, 256);
	uint16 count;
	uint64 before, q;
	char path[MAXPGPATH];
	int dirfd;
	unsigned lookups, reads;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	stage_test_image(&disk);
	stage_directory_range(dirfd, 1, 1, 255);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(q, 0);
	stage_directory_range(dirfd, 1, 256, 256);
	lookups = leaf_lookups;
	reads = file_preads;
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &before));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(before != 0);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, before, &count, &q));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(q, before);
	UT_ASSERT_EQ(leaf_lookups, lookups);
	UT_ASSERT_EQ(file_preads, reads);
	((UndoSegmentHeaderDataV2 *)original_header.data)->tt_slots[0]
		= ((UndoSegmentHeaderDataV2 *)original_header.data)->tt_slots[47];
	UT_ASSERT(cluster_undo_segment_header_seal(original_header.data));
	flush.write.expected = observed_key;
	UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &original_header));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, before, &count, &q));
	cluster_undo_smgr_finish_inventory_header(&flush, &scope->root, &observed_key.generation,
											  &original_header);
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT_EQ(memcmp(original_header.data, disk.data, BLCKSZ), 0);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, before, &count, &q));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 2);
	leaf_lookup_error = EIO;
	UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&last, 256, dirfd));
	leaf_lookup_error = 0;
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	stage_directory_range(dirfd, 1, 256, 256);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT(cluster_tt_inventory_begin(&observed_key, &writer));
	UT_ASSERT(!cluster_tt_inventory_finish(&writer, NULL, NULL));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_complete_inventory_does_not_combine_directories_or_namespaces)
{
	ClusterUndoBlock0ResolvedRoot root;
	ClusterTTInventoryDirectory original, replacement;
	ClusterTTInventoryScope other;
	uint16 count;
	uint64 q;
	char path[MAXPGPATH], old[MAXPGPATH];
	int dirfd, newfd;

	initialize_inventory_file(&root, path);
	remove_if_present(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	original = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 1, 255);
	replace_inventory_directory();
	newfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(newfd >= 0);
	replacement = inventory_dir_identity(newfd);
	stage_directory_range(newfd, 1, 256, 256);
	UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &replacement, 701, 0,
												   &count, &q));
	stage_directory_range(newfd, 1, 1, 255);
	UT_ASSERT(
		!cluster_tt_inventory_count_complete(&observed_key.scope, &original, 701, 0, &count, &q));
	UT_ASSERT(
		cluster_tt_inventory_count_complete(&observed_key.scope, &replacement, 701, 0, &count, &q));
	root = inventory_root(2, 1);
	UT_ASSERT(cluster_tt_inventory_local_scope(&root, &other));
	UT_ASSERT(!cluster_tt_inventory_count_complete(&other, &replacement, 701, 0, &count, &q));
	stage_directory_range(newfd, 2, 1, 1);
	UT_ASSERT(!cluster_tt_inventory_count_complete(&other, &replacement, 701, 0, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &replacement, 701, 0,
												   &count, &q));
	UT_ASSERT_EQ(close(newfd), 0);
	UT_ASSERT_EQ(close(dirfd), 0);
	UT_ASSERT_EQ(rmdir(publication_dir), 0);
	UT_ASSERT(snprintf(old, sizeof(old), "%s.old", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rename(old, publication_dir), 0);
}

UT_TEST(test_complete_inventory_requires_a_matching_staged_tt40_file)
{
	ClusterUndoBlock0ResolvedRoot root;
	ClusterTTInventoryDirectory directory;
	uint16 count;
	uint64 q;
	char path[MAXPGPATH], old[MAXPGPATH];
	int dirfd;

	initialize_inventory_file(&root, path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 2, 256);
	stage_test_image(&original_header);
	UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&root, 1, dirfd));
	UT_ASSERT(
		!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(snprintf(old, sizeof(old), "%s/old.dat", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rename(path, old), 0);
	initialize_cold_inventory_file(path);
	stage_test_image(&original_header);
	stage_directory_range(dirfd, 1, 1, 256);
	UT_ASSERT(
		cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(rename(old, path), 0);
	UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&root, 1, dirfd));
	UT_ASSERT(
		!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &q));
	remove_if_present(path);
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_cold_install_cannot_inherit_another_namespaces_directory_bit)
{
	ClusterTTInventoryColdRead read = { 0 };
	ClusterUndoBlock0ResolvedRoot other = inventory_root(2, 1);
	ClusterTTInventoryDirectory directory;
	PGAlignedBlock disk;
	uint16 count;
	uint64 q;
	char path[MAXPGPATH], old[MAXPGPATH];
	int dirfd;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	UT_ASSERT(snprintf(old, sizeof(old), "%s/old.dat", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rename(path, old), 0);
	stage_directory_range(dirfd, 1, 1, 256);
	UT_ASSERT(
		cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(rename(old, path), 0);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&other, 1, &observed_key.generation, &read));
	UT_ASSERT(
		!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(cluster_undo_smgr_read_block(other.intent, 1, 1, 0, disk.data));
	UT_ASSERT(
		cluster_undo_smgr_finish_cold_inventory(&read, &other, &observed_key.generation, &disk));
	UT_ASSERT(
		!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0, &count, &q));
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_inventory_absence_rechecks_directory_and_writer_sequence)
{
	ClusterUndoBlock0ResolvedRoot root;
	char path[MAXPGPATH], old[MAXPGPATH];
	int dirfd;

	initialize_inventory_file(&root, path);
	remove_if_present(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	after_header_stat = advance_inventory_writer;
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT(after_header_stat == NULL);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	after_header_stat = withdraw_shared_route;
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT(after_header_stat == NULL);
	shared_route_available = true;
	after_header_stat = replace_inventory_directory;
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT(after_header_stat == NULL);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(rmdir(publication_dir), 0);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT(snprintf(old, sizeof(old), "%s.old", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rename(old, publication_dir), 0);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_inventory_absence_cannot_replace_an_indexed_segment)
{
	ClusterUndoBlock0ResolvedRoot root;
	ClusterTTInventoryColdRead read = { 0 };
	char path[MAXPGPATH];
	int dirfd;
	uint64 sequence;

	initialize_inventory_file(&root, path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	remove_if_present(path);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	sequence = cluster_tt_inventory_cold_sequence(&observed_key);
	write_segment_file(path, original_header.data, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&root, 1, &observed_key.generation, &read));
	UT_ASSERT(read.sequence > sequence);
	UT_ASSERT(
		!cluster_undo_smgr_finish_cold_inventory(&read, &root, &observed_key.generation, NULL));
	remove_if_present(path);
	initialize_inventory_file(&root, path);
	stage_test_image(&original_header);
	check_staged_slot(true);
	remove_if_present(path);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	check_staged_slot(false);
	UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&root, 1, dirfd));
	UT_ASSERT_EQ(close(dirfd), 0);
}

/* The same global publication sequence brackets the detached read even if a
 * writer on a different segment has already finished by the final check. */
UT_TEST(test_cold_inventory_rechecks_the_read_sequence)
{
	enum { UNCHANGED, OTHER_FINISHED, OTHER_OPEN, NEWER_IMAGE, INCONCLUSIVE_FILE, SECOND_READER };
	for (int scenario = UNCHANGED; scenario <= SECOND_READER; scenario++) {
		ClusterTTInventoryColdRead read = { 0 }, second = { 0 };
		ClusterTTInventoryWrite writer = { 0 };
		ClusterTTInventoryImageKey other = { .segment_id = 2 };
		PGAlignedBlock disk;
		TTSlot slot;
		uint64 q;
		uint16 count;
		char path[MAXPGPATH];
		unsigned before_read;

		initialize_cold_inventory_file(path);
		before_read = file_preads;
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, disk.data));
		if (scenario == OTHER_FINISHED || scenario == OTHER_OPEN) {
			UT_ASSERT(cluster_tt_inventory_begin(&other, &writer));
			if (scenario == OTHER_FINISHED)
				UT_ASSERT(!cluster_tt_inventory_finish(&writer, NULL, NULL));
			else
				UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(
					&observed_key.scope.root, 1, &observed_key.generation, &second));
		} else if (scenario == NEWER_IMAGE) {
			ClusterTTInventoryFlush flush = { 0 };
			PGAlignedBlock newer = disk;
			TTSlotV2 *last = &((UndoSegmentHeaderDataV2 *)newer.data)->tt_slots[47];

			last->original_full_xid = last->xid = 702;
			UT_ASSERT(cluster_undo_segment_header_seal(newer.data));
			flush.write.expected = observed_key;
			UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &newer));
			cluster_undo_smgr_finish_inventory_header(&flush, &observed_key.scope.root,
													  &observed_key.generation, &newer);
		} else if (scenario == INCONCLUSIVE_FILE) {
			header_stat_error = EIO;
			UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
															 &observed_key.generation, &second));
			header_stat_error = 0;
		} else if (scenario == SECOND_READER) {
			UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
															 &observed_key.generation, &second));
			UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&second, &observed_key.scope.root,
															  &observed_key.generation, &disk));
		}
		UT_ASSERT_EQ(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
															 &observed_key.generation, &disk),
					 scenario == UNCHANGED);
		UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
														   &observed_key.generation, &disk));
		if (scenario == OTHER_OPEN)
			UT_ASSERT(!cluster_tt_inventory_finish(&writer, NULL, NULL));
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q),
					 scenario == UNCHANGED || scenario == SECOND_READER);
		UT_ASSERT_EQ(cluster_tt_inventory_count_staged(&observed_key.scope, 702, &count, &q),
					 scenario == NEWER_IMAGE);
		if (scenario == UNCHANGED)
			UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
															  &observed_key.generation, &second));
		UT_ASSERT_EQ(file_preads - before_read, 1);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(path);
	}
}

static void
make_provision_image(uint32 segment, uint8 owner, PGAlignedBlock *page)
{
	cluster_undo_segment_make_header_bytes(segment, owner, page->data);
	page->data[0] = (char)0xa5; /* Accepted by this fixture's header identity callback. */
	UT_ASSERT(cluster_undo_segment_header_seal(page->data));
}

/* Use the same held segment-1 read across mutations on segment 2. Also
 * stage slot 0 of an existing target to distinguish global invalidation
 * from actually removing the target's stale candidate. */
UT_TEST(test_transaction_slot_redo_invalidates_inventory_only_on_write)
{
	enum { BIND, LEGACY_COMMIT, EXACT_COMMIT };
	enum { APPLY, SHORT_WRITE, WRITE_ERROR, SYNC_ERROR, WRITE_EXCEPTION, CONFLICT, ALREADY };
	static const struct {
		int operation;
		int outcome;
	} cases[] = { { BIND, APPLY },
				  { LEGACY_COMMIT, APPLY },
				  { EXACT_COMMIT, APPLY },
				  { BIND, SHORT_WRITE },
				  { BIND, WRITE_ERROR },
				  { EXACT_COMMIT, SYNC_ERROR },
				  { LEGACY_COMMIT, WRITE_EXCEPTION },
				  { EXACT_COMMIT, CONFLICT },
				  { BIND, ALREADY } };

	for (size_t i = 0; i < lengthof(cases); i++) {
		int operation = cases[i].operation, outcome = cases[i].outcome;
		bool writes = outcome != CONFLICT && outcome != ALREADY;
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryWrite writer = { 0 };
		ClusterTTInventoryImageKey key = { 0 };
		PGAlignedBlock prior, copy;
		char old_path[MAXPGPATH], target[MAXPGPATH];
		TTSlot slot;
		uint64 sequence, before;
		volatile bool caught = false;

		initialize_cold_inventory_file(old_path);
		initialize_inventory_segment(2, &key, &prior, target);
		redo_open_intent = key.scope.root.intent;
		UT_ASSERT(cluster_tt_inventory_begin(&key, &writer));
		UT_ASSERT(cluster_tt_inventory_finish(&writer, &key, &prior));
		UT_ASSERT(cluster_tt_inventory_candidate(&key, 0, 701, &slot, &sequence));
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(redo_open_intent, 1, 1, 0, copy.data));

		before = cluster_tt_inventory_cold_sequence(&observed_key);
		lifecycle_applies = 0;
		header_writes = 0;
		header_write_expected = true;
		observe_file_writer = writes;
		pwrite_half = outcome == SHORT_WRITE;
		pwrite_forced_error = outcome == WRITE_ERROR;
		redo_throw_on_write = outcome == WRITE_EXCEPTION;
		if (outcome == SYNC_ERROR)
			fsync_fail_on_call = fsync_calls + 1;
		PG_TRY();
		{
			if (operation == BIND) {
				if (outcome == ALREADY)
					cluster_tt_durable_redo_bind_slot(1, 2, 0, 0, 0, 701);
				else
					cluster_tt_durable_redo_bind_slot(1, 2, 0, 3, 0, 702);
			} else if (operation == LEGACY_COMMIT)
				cluster_tt_durable_redo_stamp_slot(1, 2, 0, 0, 701, 804);
			else
				cluster_tt_durable_redo_stamp_slot_exact(1, 2, 0, 0, 0,
														 outcome == CONFLICT ? 703 : 701, 804);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		header_write_expected = observe_file_writer = pwrite_half = redo_throw_on_write = false;
		pwrite_forced_error = false;
		if (outcome == WRITE_EXCEPTION) {
			UT_ASSERT_EQ(fcntl(redo_failed_fd, F_GETFD), -1);
			UT_ASSERT_EQ(errno, EBADF);
			redo_failed_fd = -1;
		}
		fsync_fail_on_call = 0;
		UT_ASSERT(!header_locked);
		UT_ASSERT_EQ(caught, outcome != APPLY && outcome != ALREADY);
		UT_ASSERT_EQ(lifecycle_applies, outcome == APPLY);
		UT_ASSERT_EQ(header_writes, writes);
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key) != before, writes);
		/* ALREADY uses the managed FD to sync segment 2, replacing the
		 * descriptor captured for the detached read of segment 1. */
		UT_ASSERT_EQ(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
															 &observed_key.generation, &copy),
					 outcome == CONFLICT);
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&key, 0, 701, &slot, &sequence), !writes);
		if (outcome == APPLY) {
			PGAlignedBlock disk;
			int fd = open(target, O_RDONLY);
			UT_ASSERT(fd >= 0);
			UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, 0), BLCKSZ);
			UT_ASSERT_EQ(close(fd), 0);
			UT_ASSERT(cluster_undo_segment_header_integrity(disk.data)
					  == CLUSTER_UNDO_HEADER_VALID);
			slot = ((UndoSegmentHeaderData *)disk.data)->tt_slots[operation == BIND ? 3 : 0];
			UT_ASSERT_EQ(slot.xid, operation == BIND ? 702 : 701);
			UT_ASSERT_EQ(slot.status, operation == BIND ? TT_SLOT_ACTIVE : TT_SLOT_COMMITTED);
			UT_ASSERT_EQ(slot.commit_scn, operation == BIND ? InvalidScn : 804);
		}
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(target);
		remove_if_present(old_path);
	}
}

UT_TEST(test_redo_segment_lifecycle_brackets_file_changes)
{
	enum { NEW_FILE, EXISTING, STALE, ACTIVE_PREDECESSOR, BAD_SOURCE, FILE_SYNC_ERROR, DIR_SYNC_ERROR };
	static const struct {
		uint8 opcode;
		int condition;
	} cases[] = { { XLOG_UNDO_SEGMENT_INIT, NEW_FILE },
				  { XLOG_UNDO_SEGMENT_INIT, EXISTING },
				  { XLOG_UNDO_SEGMENT_REUSE, NEW_FILE },
				  { XLOG_UNDO_SEGMENT_REUSE, EXISTING },
				  { XLOG_UNDO_SEGMENT_REUSE, ACTIVE_PREDECESSOR },
				  { XLOG_UNDO_SEGMENT_RECYCLE, EXISTING },
				  { XLOG_UNDO_SEGMENT_RECYCLE, STALE },
				  { XLOG_UNDO_SEGMENT_REUSE, STALE },
				  { XLOG_UNDO_SEGMENT_INIT, BAD_SOURCE },
				  { XLOG_UNDO_SEGMENT_RECYCLE, FILE_SYNC_ERROR },
				  { XLOG_UNDO_SEGMENT_REUSE, DIR_SYNC_ERROR } };

	for (size_t i = 0; i < lengthof(cases); i++) {
		int condition = cases[i].condition;
		bool present = condition != NEW_FILE && condition != BAD_SOURCE;
		bool skip = condition == STALE;
		bool mutate = !skip && condition != BAD_SOURCE && condition != ACTIVE_PREDECESSOR;
		bool refused = condition == BAD_SOURCE || condition == FILE_SYNC_ERROR
					   || condition == DIR_SYNC_ERROR || condition == ACTIVE_PREDECESSOR;
		ClusterUndoDecoded op = { .instance = 1, .segment_id = 2, .opcode = cases[i].opcode };
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryImageKey target_key = { 0 };
		PGAlignedBlock copy, source, prior;
		char old_path[MAXPGPATH], target[MAXPGPATH];
		volatile bool caught = false;

		if (op.opcode == XLOG_UNDO_SEGMENT_RECYCLE) {
			op.kind = CLUSTER_UNDO_KIND_SEGMENT_RECYCLE;
			op.old_state = SEGMENT_COMMITTED;
			op.new_state = SEGMENT_RECYCLABLE;
		} else {
			op.kind = op.opcode == XLOG_UNDO_SEGMENT_REUSE ? CLUSTER_UNDO_KIND_SEGMENT_REUSE
														   : CLUSTER_UNDO_KIND_SEGMENT_INIT;
			op.new_generation = op.opcode == XLOG_UNDO_SEGMENT_REUSE ? 1 : 0;
			op.has_payload = op.has_fpi = true;
			op.payload_length = BLCKSZ;
		}
		initialize_cold_inventory_file(old_path);
		redo_open_intent = CLUSTER_UNDO_PATH_RUNTIME_SHARED;
		UT_ASSERT_EQ(cluster_undo_path_resolve(redo_open_intent, 1, 2, target, sizeof(target)), 0);
		cluster_undo_segment_make_header_bytes(2, 1, source.data);
		((UndoSegmentHeaderData *)source.data)->wrap_count
			= condition == BAD_SOURCE ? 9 : op.new_generation;
		if (present) {
			ClusterTTInventoryWrite writer = { 0 };
			UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)prior.data;
			int fd;

			initialize_inventory_segment(2, &target_key, &prior, target);
			header->segment_state = SEGMENT_COMMITTED;
			if (op.opcode == XLOG_UNDO_SEGMENT_REUSE && !skip) {
				header->segment_state = SEGMENT_RECYCLABLE;
				if (condition == ACTIVE_PREDECESSOR)
					header->tt_active_count = 1;
				else {
					header->tt_slots[0].status = TT_SLOT_COMMITTED;
					header->tt_slots[0].commit_scn = 804;
					header->tt_slots[0].flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
				}
			}
			target_key.generation.value = header->wrap_count = skip ? 2 : 0;
			UT_ASSERT(cluster_undo_segment_header_seal(prior.data));
			fd = open(target, O_RDWR);
			UT_ASSERT(fd >= 0);
			UT_ASSERT_EQ(pwrite(fd, prior.data, BLCKSZ, 0), BLCKSZ);
			UT_ASSERT_EQ(close(fd), 0);
			UT_ASSERT(cluster_tt_inventory_begin(&target_key, &writer));
			UT_ASSERT(cluster_tt_inventory_finish(&writer, &target_key, &prior));
		}
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, copy.data));
		lifecycle_applies = lifecycle_skips = 0;
		observe_file_writer = mutate;
		if (condition == FILE_SYNC_ERROR)
			fsync_fail_on_call = fsync_calls + 1;
		if (condition == DIR_SYNC_ERROR)
			fsync_fail_on_call = fsync_calls + 2;
		PG_TRY();
		{
			cluster_undo_redo_segment_lifecycle(&op,
												op.has_payload ? (const uint8 *)source.data : NULL, 0x2000);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		observe_file_writer = false;
		fsync_fail_on_call = 0;
		UT_ASSERT_EQ(caught, refused);
		UT_ASSERT_EQ(lifecycle_applies, !refused && !skip);
		UT_ASSERT_EQ(lifecycle_skips, skip);
		UT_ASSERT_EQ(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
															 &observed_key.generation, &copy),
					 !mutate);
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
		if (present) {
			TTSlot slot = { 0 };
			uint64 sequence;
			UT_ASSERT_EQ(cluster_tt_inventory_candidate(&target_key, 0, 701, &slot, &sequence),
						 skip || condition == ACTIVE_PREDECESSOR);
			if (condition == ACTIVE_PREDECESSOR) {
				int fd = open(target, O_RDONLY);

				UT_ASSERT_EQ(slot.status, TT_SLOT_ACTIVE);
				UT_ASSERT(fd >= 0);
				UT_ASSERT_EQ(pread(fd, copy.data, BLCKSZ, 0), BLCKSZ);
				UT_ASSERT_EQ(memcmp(copy.data, prior.data, BLCKSZ), 0);
				UT_ASSERT_EQ(close(fd), 0);
			}
		}
		if (condition == BAD_SOURCE)
			UT_ASSERT_EQ(access(target, F_OK), -1);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(target);
		remove_if_present(old_path);
	}
}

UT_TEST(test_reuse_rejection_preserves_file_and_retires_its_writer)
{
	enum { SHORT_FILE, WRONG_SEGMENT, CORRUPT_WITH_HEAD, EXISTING_EIO, CREATED_EIO };
	for (int fault = SHORT_FILE; fault <= CREATED_EIO; fault++) {
		ClusterUndoDecoded op = { .kind = CLUSTER_UNDO_KIND_SEGMENT_REUSE,
								  .opcode = XLOG_UNDO_SEGMENT_REUSE,
								  .instance = 1,
								  .segment_id = 2,
								  .expected_generation = 8,
								  .new_generation = 9,
								  .has_payload = true,
								  .has_fpi = true,
								  .payload_length = BLCKSZ };
		PGAlignedBlock prior, source, observed;
		char old_path[MAXPGPATH], target[MAXPGPATH];
		off_t size = fault == SHORT_FILE ? BLCKSZ - 1 : fault == CREATED_EIO ? 0 : BLCKSZ;
		int fd, dirfd, initial_syncs;
		uint16 count;
		uint64 sequence;
		struct stat st;
		volatile bool caught = false;

		initialize_cold_inventory_file(old_path);
		redo_open_intent = CLUSTER_UNDO_PATH_RUNTIME_SHARED;
		UT_ASSERT_EQ(cluster_undo_path_resolve(redo_open_intent, 1, 2, target, sizeof(target)), 0);
		cluster_undo_segment_make_header_bytes(2, 1, source.data);
		((UndoSegmentHeaderData *)source.data)->wrap_count = 9;
		cluster_undo_segment_make_header_bytes(fault == WRONG_SEGMENT ? 3 : 2, 1, prior.data);
		((UndoSegmentHeaderData *)prior.data)->wrap_count = 8;
		((UndoSegmentHeaderData *)prior.data)->tt_slots[47].first_undo_block
			= uba_encode(2, 1, 47, 0);
		UT_ASSERT(cluster_undo_segment_header_seal(prior.data));
		if (fault == CORRUPT_WITH_HEAD)
			prior.data[BLCKSZ - 1] ^= 1;
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		reuse_directory_sequence = 0;
		if (fault == CREATED_EIO) {
			/* The census sees an absent leaf before redo creates it. */
			reuse_directory = inventory_dir_identity(dirfd);
			stage_test_image(&original_header);
			stage_directory_range(dirfd, 1, 1, 256);
			UT_ASSERT(cluster_tt_inventory_count_complete(
				&observed_key.scope, &reuse_directory, 701, 0, &count, &reuse_directory_sequence));
			UT_ASSERT_EQ(count, 1);
		} else {
			fd = open(target, O_CREAT | O_EXCL | O_RDWR, 0600);
			UT_ASSERT(fd >= 0);
			UT_ASSERT_EQ(pwrite(fd, prior.data, size, 0), size);
			UT_ASSERT_EQ(close(fd), 0);
		}

		initial_syncs = fsync_calls;
		lifecycle_applies = lifecycle_skips = redo_extend_calls = header_writes = 0;
		reuse_read_fd = -1;
		header_write_expected = watch_reuse_read = true;
		pread_forced_error = fault == EXISTING_EIO || fault == CREATED_EIO;
		PG_TRY();
		{
			cluster_undo_redo_segment_lifecycle(&op, (const uint8 *)source.data, 0x2000);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		watch_reuse_read = header_write_expected = pread_forced_error = false;
		UT_ASSERT(caught);
		UT_ASSERT(!header_locked);
		UT_ASSERT_EQ(redo_extend_calls + header_writes + lifecycle_applies + lifecycle_skips, 0);
		UT_ASSERT_EQ(fsync_calls, initial_syncs);
		UT_ASSERT(reuse_read_fd >= 0);
		UT_ASSERT_EQ(fcntl(reuse_read_fd, F_GETFD), -1);
		UT_ASSERT_EQ(errno, EBADF);
		fd = open(target, O_RDONLY);
		UT_ASSERT(fd >= 0);
		UT_ASSERT_EQ(fstat(fd, &st), 0);
		UT_ASSERT_EQ(st.st_size, size);
		UT_ASSERT_EQ(pread(fd, observed.data, size, 0), size);
		UT_ASSERT_EQ(memcmp(observed.data, prior.data, size), 0);
		if (fault == CREATED_EIO)
			UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &reuse_directory,
														   701, reuse_directory_sequence, &count,
														   &sequence));
		UT_ASSERT_EQ(close(fd), 0);
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(target);
		remove_if_present(old_path);
	}
}

UT_TEST(test_redo_first_touch_invalidates_detached_reads_before_creation)
{
	enum {
		CREATE,
		RECOVERY_CREATE,
		EXTEND_ERROR,
		EXISTING,
		DELTA_MISSING,
		OPEN_DENIED,
		FOREIGN_COPY
	};
	for (int scenario = CREATE; scenario <= FOREIGN_COPY; scenario++) {
		ClusterTTInventoryColdRead read = { 0 };
		PGAlignedBlock copy;
		char old_path[MAXPGPATH], target[MAXPGPATH];
		bool mutates_local
			= scenario == CREATE || scenario == RECOVERY_CREATE || scenario == EXTEND_ERROR;
		uint8 owner = scenario == FOREIGN_COPY ? 2 : 1;
		uint32 segment = owner == 2 ? CLUSTER_UNDO_SEGS_PER_INSTANCE + 1 : 2;
		struct stat st;
		int fd;
		int saved_errno;

		initialize_cold_inventory_file(old_path);
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, copy.data));
		redo_open_intent = owner == 2					 ? CLUSTER_UNDO_PATH_MATERIALIZED_LOCAL
						   : scenario == RECOVERY_CREATE ? CLUSTER_UNDO_PATH_RECOVERY_SHARED
														 : CLUSTER_UNDO_PATH_RUNTIME_SHARED;
		UT_ASSERT_EQ(
			cluster_undo_path_resolve(redo_open_intent, owner, segment, target, sizeof(target)), 0);
		if (scenario == EXISTING)
			write_segment_file(target, copy.data, UNDO_SEGMENT_SIZE_BYTES);
		observe_file_writer = mutates_local;
		redo_extend_error = scenario == EXTEND_ERROR;
		basic_open_forced_error = scenario == OPEN_DENIED;
		redo_extend_calls = 0;
		fd = cluster_undo_redo_open_segment(owner, segment, target, scenario != DELTA_MISSING);
		saved_errno = errno;
		basic_open_forced_error = redo_extend_error = observe_file_writer = false;
		if (scenario == EXTEND_ERROR) {
			UT_ASSERT(redo_failed_fd >= 0);
			UT_ASSERT_EQ(fcntl(redo_failed_fd, F_GETFD), -1);
			UT_ASSERT_EQ(errno, EBADF);
		}
		if (scenario == EXTEND_ERROR || scenario == DELTA_MISSING || scenario == OPEN_DENIED) {
			UT_ASSERT_EQ(fd, -1);
			UT_ASSERT_EQ(saved_errno, scenario == EXTEND_ERROR	  ? EIO
									  : scenario == DELTA_MISSING ? ENOENT
																  : EACCES);
		} else {
			UT_ASSERT(fd >= 0);
			UT_ASSERT_EQ(fstat(fd, &st), 0);
			UT_ASSERT_EQ(st.st_size, UNDO_SEGMENT_SIZE_BYTES);
			UT_ASSERT_EQ(close(fd), 0);
		}
		UT_ASSERT_EQ(redo_extend_calls, mutates_local || scenario == FOREIGN_COPY ? 1 : 0);
		UT_ASSERT_EQ(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
															 &observed_key.generation, &copy),
					 !mutates_local);
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(target);
		remove_if_present(old_path);
	}
}

UT_TEST(test_redo_first_touch_rejects_path_change_and_retires_on_error)
{
	char old_path[MAXPGPATH], target[MAXPGPATH], changed[MAXPGPATH];
	volatile bool caught = false;
	uint64 sequence;
	int fd;

	initialize_cold_inventory_file(old_path);
	sequence = cluster_tt_inventory_cold_sequence(&observed_key);
	redo_open_intent = CLUSTER_UNDO_PATH_RUNTIME_SHARED;
	UT_ASSERT_EQ(cluster_undo_path_resolve(redo_open_intent, 1, 2, target, sizeof(target)), 0);
	snprintf(changed, sizeof(changed), "%s/changed.dat", publication_dir);
	fd = cluster_undo_redo_open_segment(1, 2, changed, true);
	UT_ASSERT_EQ(fd, -1);
	if (fd >= 0)
		close(fd);
	UT_ASSERT_EQ(access(changed, F_OK), -1);
	UT_ASSERT_EQ(access(target, F_OK), -1);
	UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), sequence);

	redo_failed_fd = -1;
	redo_throw_on_extend = observe_file_writer = true;
	PG_TRY();
	{
		(void)cluster_undo_redo_open_segment(1, 2, target, true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	observe_file_writer = redo_throw_on_extend = false;
	UT_ASSERT(caught);
	UT_ASSERT(redo_failed_fd >= 0);
	UT_ASSERT_EQ(fcntl(redo_failed_fd, F_GETFD), -1);
	UT_ASSERT_EQ(errno, EBADF);
	UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
	UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != sequence);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(changed);
	remove_if_present(target);
	remove_if_present(old_path);
}

UT_TEST(test_redo_first_touch_leaves_concurrent_creator_file_intact)
{
	char path[MAXPGPATH], bytes[6];
	struct stat st;
	int fd;

	redo_open_intent = CLUSTER_UNDO_PATH_RECOVERY_SHARED;
	UT_ASSERT_EQ(cluster_undo_path_resolve(redo_open_intent, 1, 2, path, sizeof(path)), 0);
	redo_race_create = true;
	redo_extend_calls = 0;
	fd = cluster_undo_redo_open_segment(1, 2, path, true);
	UT_ASSERT(!redo_race_create);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(fstat(fd, &st), 0);
	UT_ASSERT_EQ(st.st_size, sizeof(bytes));
	UT_ASSERT_EQ(pread(fd, bytes, sizeof(bytes), 0), sizeof(bytes));
	UT_ASSERT_EQ(memcmp(bytes, "winner", sizeof(bytes)), 0);
	UT_ASSERT_EQ(redo_extend_calls, 0);
	UT_ASSERT_EQ(close(fd), 0);
	remove_if_present(path);
}

/* A file operation on segment 2 must invalidate an outstanding cold read on
 * segment 1, even when both its descriptor and inode remain unchanged. */
UT_TEST(test_segment_file_writers_invalidate_detached_reads)
{
	enum {
		FIRST_LINK,
		DIRECTORY_SYNC_FAILURE,
		RECOVER_CREATE,
		RECOVER_RESIZE,
		RECOVER_SYNC_FAILURE,
		PRIVATE_TEMP_ONLY,
		INVALID_TEMP,
		WRONG_RECOVERY_FILE,
		FOREIGN_RECOVERY
	};
	for (int scenario = FIRST_LINK; scenario <= FOREIGN_RECOVERY; scenario++) {
		ClusterTTInventoryColdRead read = { 0 };
		ClusterUndoSmgrRecoveryFileV1 file;
		PGAlignedBlock old_page, source, before;
		char old_path[MAXPGPATH], path[MAXPGPATH], temp[MAXPGPATH];
		uint8 owner = scenario == FOREIGN_RECOVERY ? 2 : 1;
		uint32 segment = owner == 2 ? CLUSTER_UNDO_SEGS_PER_INSTANCE + 1 : 2;
		bool local_change = scenario <= RECOVER_SYNC_FAILURE;

		initialize_cold_inventory_file(old_path);
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(
			cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, old_page.data));
		UT_ASSERT_EQ(cluster_undo_path_resolve(observed_key.scope.root.intent, owner, segment, path,
											   MAXPGPATH),
					 0);
		make_provision_image(segment, owner, &source);
		if (scenario == FIRST_LINK || scenario == DIRECTORY_SYNC_FAILURE
			|| scenario == PRIVATE_TEMP_ONLY || scenario == INVALID_TEMP) {
			UT_ASSERT(cluster_undo_smgr_provision_temp_create(observed_key.scope.root.intent,
															  segment, owner, temp));
			if (scenario == INVALID_TEMP)
				UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(
								 observed_key.scope.root.intent, segment, owner, path, source.data),
							 CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
			if (scenario == PRIVATE_TEMP_ONLY || scenario == INVALID_TEMP) {
				UT_ASSERT(cluster_undo_smgr_provision_temp_cleanup(observed_key.scope.root.intent,
																   segment, owner, temp));
			} else {
				observe_file_writer = true;
				fsync_fail_on_call = scenario == DIRECTORY_SYNC_FAILURE ? fsync_calls + 2 : 0;
				UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(
								 observed_key.scope.root.intent, segment, owner, temp, source.data),
							 scenario == FIRST_LINK ? CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED
													: CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
				fsync_fail_on_call = 0;
				UT_ASSERT_EQ(access(path, F_OK), 0);
			}
			UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
		} else {
			if (scenario == RECOVER_RESIZE || scenario == WRONG_RECOVERY_FILE)
				write_segment_file(path, source.data, BLCKSZ);
			UT_ASSERT(cluster_undo_smgr_recovery_probe_v1(segment, owner, &file, before.data));
			if (scenario == WRONG_RECOVERY_FILE)
				file.inode++;
			observe_file_writer = local_change;
			fsync_fail_on_call = scenario == RECOVER_SYNC_FAILURE ? fsync_calls + 1 : 0;
			UT_ASSERT_EQ(cluster_undo_smgr_recovery_materialize_v1(segment, owner, &file,
																   before.data, source.data),
						 scenario != RECOVER_SYNC_FAILURE && scenario != WRONG_RECOVERY_FILE);
			fsync_fail_on_call = 0;
			UT_ASSERT_EQ(access(path, F_OK), 0);
		}
		observe_file_writer = false;
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
		/* Recovery closes the process-local fd cache. Inspect the bank sequence
		 * itself so a descriptor refusal cannot mask a missing writer. */
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key) != read.sequence,
					 local_change);
		if (scenario == FIRST_LINK || scenario == DIRECTORY_SYNC_FAILURE
			|| scenario == PRIVATE_TEMP_ONLY || scenario == INVALID_TEMP)
			UT_ASSERT_EQ(cluster_undo_smgr_finish_cold_inventory(
							 &read, &observed_key.scope.root, &observed_key.generation, &old_page),
						 !local_change);
		else {
			ClusterTTInventoryImageKey final = observed_key;
			uint64 before_lookup = cluster_tt_inventory_file_sequence(final.segment_id);

			UT_ASSERT(header_named_file(old_path, &final.file));
			UT_ASSERT_EQ(cluster_tt_inventory_cold_publish(&read, before_lookup, &final, &old_page),
						 !local_change);
		}
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(path);
		remove_if_present(old_path);
	}
}

UT_TEST(test_provision_owner_holds_inventory_until_resident_install)
{
	enum { NEW_FILE, EXISTING_WINNER, SYNC_FAILURE, OPEN_ERROR };
	for (int scenario = NEW_FILE; scenario <= OPEN_ERROR; scenario++) {
		volatile ClusterTTInventoryFlush owner = { 0 };
		ClusterUndoBlock0ResolvedRoot root;
		ClusterUndoSmgrPublishResult result;
		volatile bool caught = false;
		char path[MAXPGPATH], temp[MAXPGPATH];
		PGAlignedBlock proposal;

		initialize_inventory_file(&root, path);
		stage_test_image(&original_header);
		UT_ASSERT_EQ(unlink(path), 0);
		make_provision_image(1, 1, &proposal);
		if (scenario == EXISTING_WINNER)
			write_segment_file(path, proposal.data, UNDO_SEGMENT_SIZE_BYTES);
		UT_ASSERT(cluster_undo_smgr_provision_temp_create(root.intent, 1, 1, temp));
		check_staged_slot(true);
		fsync_fail_on_call = scenario == SYNC_FAILURE ? fsync_calls + 2 : 0;
		throw_on_open = scenario == OPEN_ERROR;
		PG_TRY();
		{
			result = cluster_undo_smgr_provision_inventory_publish(
				root.intent, 1, 1, temp, proposal.data, (ClusterTTInventoryFlush *)&owner);
			UT_ASSERT_EQ(result, scenario == NEW_FILE ? CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED
								 : scenario == EXISTING_WINNER
									 ? CLUSTER_UNDO_SMGR_PUBLISH_EXISTS
									 : CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
		}
		PG_CATCH();
		{
			caught = true;
		}
		PG_END_TRY();
		throw_on_open = false;
		fsync_fail_on_call = 0;
		UT_ASSERT_EQ(caught, scenario == OPEN_ERROR);
		check_staged_slot(false);
		UT_ASSERT_EQ(cluster_tt_inventory_cold_sequence(&observed_key), UINT64_MAX);
		cluster_undo_smgr_finish_inventory_header((ClusterTTInventoryFlush *)&owner, NULL, NULL,
												  NULL);
		check_staged_slot(false);
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) != UINT64_MAX);
		UT_ASSERT_NULL(owner.write.owner);
		remove_if_present(temp);
		remove_if_present(path);
	}
}

static void
publish_next_cold_generation(void)
{
	ClusterTTInventoryFlush flush = { 0 };
	PGAlignedBlock next = original_header;

	observed_key.generation.value++;
	((UndoSegmentHeaderDataV2 *)next.data)->wrap_count = observed_key.generation.value;
	UT_ASSERT(cluster_undo_segment_header_seal(next.data));
	flush.write.expected = observed_key;
	UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &next));
	cluster_undo_smgr_finish_inventory_header(&flush, &observed_key.scope.root,
											  &observed_key.generation, &next);
}

UT_TEST(test_cold_capture_during_file_check_preserves_new_publication)
{
	ClusterTTInventoryColdRead read = { 0 };
	ClusterUndoBlock0Generation old;
	PGAlignedBlock disk;
	char path[MAXPGPATH];
	TTSlot slot;
	uint64 q;

	initialize_cold_inventory_file(path);
	old = observed_key.generation;
	UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, disk.data));
	after_header_stat = publish_next_cold_generation;
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1, &old, &read));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	/* The request may also reach capture after the successor is already staged. */
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1, &old, &read));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_cold_inventory_repairs_an_unverified_staged_file)
{
	ClusterTTInventoryColdRead read = { 0 };
	PGAlignedBlock disk;
	TTSlot slot;
	uint16 count;
	uint64 q;
	char path[MAXPGPATH];

	initialize_cold_inventory_file(path);
	stage_test_image(&original_header);
	UT_ASSERT(cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &q));
	header_stat_error = EIO;
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
													  &observed_key.generation, &read));
	header_stat_error = 0;
	UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	UT_ASSERT(!cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &q));
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
													 &observed_key.generation, &read));
	UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
													  &observed_key.generation, &disk));
	UT_ASSERT(cluster_tt_inventory_count_staged(&observed_key.scope, 701, &count, &q));
	UT_ASSERT_EQ(count, 1);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

/* The leaf stat has returned its bytes when the hook runs. Finish a real
 * in-place write on another covered segment before the first lookup resumes. */
static ClusterTTInventoryImageKey other_write_key;
static PGAlignedBlock other_write_page;
static ClusterTTInventoryFlush other_flush;
static bool leave_other_writer_open;

static void
finish_other_write(void)
{
	UT_ASSERT(cluster_undo_smgr_finish_inventory_header(&other_flush, &other_write_key.scope.root,
														&other_write_key.generation, &other_write_page));
}

static void
write_other_covered_segment(void)
{
	other_flush = (ClusterTTInventoryFlush){ 0 };
	other_flush.write.expected = other_write_key;
	UT_ASSERT(cluster_undo_smgr_write_inventory_header(&other_flush, &other_write_page));
	if (!leave_other_writer_open)
		finish_other_write();
}

static void
initialize_other_covered_segment(char path[MAXPGPATH])
{
	PGAlignedBlock disk;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)other_write_page.data;

	initialize_inventory_segment(2, &other_write_key, &other_write_page, path);
	UT_ASSERT(cluster_undo_smgr_read_block(other_write_key.scope.root.intent, 2, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(2, 1, other_write_page.data));
	UT_ASSERT(cluster_undo_segment_header_seal(other_write_page.data));
	leave_other_writer_open = false;
	write_other_covered_segment();
	header->tt_slots[1] = (TTSlotV2){ .xid = 880, .original_full_xid = 880,
									 .status = TT_SLOT_ACTIVE, .wrap = 1 };
	UT_ASSERT(cluster_undo_segment_header_seal(other_write_page.data));
}

UT_TEST(test_other_segment_write_cannot_hide_cold_file_replacement)
{
	for (unsigned finish_later = 0; finish_later < 2; finish_later++) {
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryScope *scope = &observed_key.scope;
		ClusterTTInventoryDirectory directory;
		PGAlignedBlock disk;
		UndoSegmentHeaderDataV2 *next = (UndoSegmentHeaderDataV2 *)original_header.data;
		TTSlot slot;
		uint64 before, q;
		uint16 count;
		char path[MAXPGPATH], old[MAXPGPATH], other[MAXPGPATH];
		int dirfd;

		initialize_cold_inventory_file(path);
		stage_test_image(&original_header);
		initialize_other_covered_segment(other);
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		directory = inventory_dir_identity(dirfd);
		stage_directory_range(dirfd, 1, 1, 256);
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &before));
		UT_ASSERT_EQ(count, 1);

		UT_ASSERT(snprintf(old, sizeof(old), "%s.old", path) < (int)sizeof(old));
		UT_ASSERT_EQ(rename(path, old), 0);
		next->tt_slots[47].original_full_xid = next->tt_slots[47].xid = 702;
		UT_ASSERT(cluster_undo_segment_header_seal(original_header.data));
		write_segment_file(path, original_header.data, UNDO_SEGMENT_SIZE_BYTES);
		leave_other_writer_open = finish_later;
		after_header_stat = write_other_covered_segment;
		UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
														  &observed_key.generation, &read));
		UT_ASSERT(after_header_stat == NULL);
		if (finish_later)
			finish_other_write();
		UT_ASSERT(cluster_tt_inventory_cold_sequence(&observed_key) > before);
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
		UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		UT_ASSERT_EQ(read.sequence, 0);
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
														  &observed_key.generation, &disk));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
		UT_ASSERT_EQ(count, 1);
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(count, 0);
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 880, 0, &count, &q));
		UT_ASSERT_EQ(count, 1);
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(old);
		remove_if_present(path);
		remove_if_present(other);
	}
}

UT_TEST(test_directory_observation_survives_another_covered_segments_write)
{
	enum { REPLACED, REMOVED, APPEARED, LOOKUP_ERROR, STILL_PRESENT, STILL_ABSENT,
		   UNCOVERED_PRESENT, UNCOVERED_ABSENT };

	for (int scenario = REPLACED; scenario <= UNCOVERED_ABSENT; scenario++) {
		ClusterTTInventoryScope *scope = &observed_key.scope;
		ClusterTTInventoryDirectory directory;
		PGAlignedBlock replacement;
		TTSlot slot;
		uint64 before, q;
		uint16 count;
		char path[MAXPGPATH], old[MAXPGPATH], other[MAXPGPATH];
		int dirfd;
		bool uncovered = scenario == UNCOVERED_PRESENT || scenario == UNCOVERED_ABSENT;
		bool was_present = scenario != APPEARED && scenario != STILL_ABSENT
						   && scenario != UNCOVERED_ABSENT;
		bool unchanged = scenario == STILL_PRESENT || scenario == STILL_ABSENT;

		initialize_cold_inventory_file(path);
		if (was_present)
			stage_test_image(&original_header);
		else
			remove_if_present(path);
		initialize_other_covered_segment(other);
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		directory = inventory_dir_identity(dirfd);
		stage_directory_range(dirfd, 1, uncovered ? 2 : 1, 256);
		before = cluster_tt_inventory_address_sequence(scope, 1);
		UT_ASSERT_EQ(cluster_tt_inventory_count_complete(scope, &directory, 701, before, &count, &q),
					 !uncovered);
		if (!uncovered)
			UT_ASSERT_EQ(count, was_present ? 1 : 0);
		UT_ASSERT(snprintf(old, sizeof(old), "%s.old", path) < (int)sizeof(old));
		if (scenario == REMOVED || scenario == REPLACED)
			UT_ASSERT_EQ(rename(path, old), 0);
		if (scenario == APPEARED || scenario == REPLACED) {
			TTSlotV2 *new_slot = &((UndoSegmentHeaderDataV2 *)replacement.data)->tt_slots[47];

			replacement = original_header;
			new_slot->original_full_xid = new_slot->xid = 702;
			UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
			write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
		}
		after_leaf_stat = write_other_covered_segment;
		leaf_lookup_error = scenario == LOOKUP_ERROR ? EIO : 0;
		UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		leaf_lookup_error = 0;
		UT_ASSERT(after_leaf_stat == NULL);
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, before, &count, &q));
		UT_ASSERT_EQ(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q),
					 unchanged);
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q),
					 scenario == STILL_PRESENT || scenario == UNCOVERED_PRESENT);

		/* A rejected observation cannot stage a file or certify absence. */
		if (scenario == REPLACED || scenario == APPEARED || scenario == LOOKUP_ERROR) {
			ClusterTTInventoryColdRead read = { 0 };
			PGAlignedBlock disk;

			UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
															 &observed_key.generation, &read));
			UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
			UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
															  &observed_key.generation, &disk));
			UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
			UT_ASSERT_EQ(count, scenario == LOOKUP_ERROR ? 0 : 1);
		} else if (scenario == REMOVED)
			UT_ASSERT(!cluster_undo_smgr_stage_missing_inventory(&scope->root, 1, dirfd));
		else if (uncovered) {
			UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
			UT_ASSERT_EQ(count, was_present ? 1 : 0);
		}
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(old);
		remove_if_present(path);
		remove_if_present(other);
	}
}

static char overlap_path[MAXPGPATH], overlap_saved[MAXPGPATH];
static ClusterTTInventoryDirectory overlap_directory;
static void
check_before_cold_retry_stat(void)
{
	TTSlot slot;
	uint16 count;
	uint64 q;

	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &overlap_directory,
												   702, 0, &count, &q));
}

static void
replace_inventory_file(const char *path, const char *saved)
{
	PGAlignedBlock replacement = original_header;
	TTSlotV2 *slot = &((UndoSegmentHeaderDataV2 *)replacement.data)->tt_slots[47];
	struct stat st;

	UT_ASSERT_EQ(rename(path, saved), 0);
	slot->original_full_xid = slot->xid = 702;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT_EQ(stat(path, &st), 0);
	UT_ASSERT(st.st_ino != observed_key.file.inode);
}

static void
publish_then_replace_before_stat(void)
{
	ClusterTTInventoryFlush flush = { 0 };
	uint64 q;
	uint16 count;

	flush.write.expected = observed_key;
	UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &original_header));
	UT_ASSERT(cluster_undo_smgr_finish_inventory_header(&flush, &observed_key.scope.root,
														&observed_key.generation, &original_header));
	UT_ASSERT(cluster_tt_inventory_count_complete(&observed_key.scope, &overlap_directory,
												 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	replace_inventory_file(overlap_path, overlap_saved);
}

static void
publish_then_replace_before_cold_stat(void)
{
	publish_then_replace_before_stat();
	before_header_stat = check_before_cold_retry_stat;
}

UT_TEST(test_same_segment_publish_and_replace_before_file_lookup)
{
	for (unsigned cold = 0; cold < 2; cold++) {
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryScope *scope = &observed_key.scope;
		PGAlignedBlock disk;
		TTSlot slot;
		uint64 q;
		uint16 count;
		int dirfd;

		initialize_cold_inventory_file(overlap_path);
		UT_ASSERT(snprintf(overlap_saved, sizeof(overlap_saved), "%s.saved", overlap_path)
				  < (int)sizeof(overlap_saved));
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		overlap_directory = inventory_dir_identity(dirfd);
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		stage_test_image(&original_header);
		stage_directory_range(dirfd, 1, 1, 256);
		if (cold) {
			before_header_stat = publish_then_replace_before_cold_stat;
			UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
															 &observed_key.generation, &read));
			UT_ASSERT(before_header_stat == NULL);
		} else {
			before_leaf_stat = publish_then_replace_before_stat;
			UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			UT_ASSERT(before_leaf_stat == NULL);
			UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		}
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &overlap_directory, 702, 0, &count, &q));
		if (!cold) {
			UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
			UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
															 &observed_key.generation, &read));
		}
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)disk.data)->tt_slots[47].xid, 702);
		UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
														  &observed_key.generation, &disk));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &overlap_directory, 702, 0, &count, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &overlap_directory, 702, 0, &count, &q));
		UT_ASSERT_EQ(count, 1);
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &overlap_directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(count, 0);
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(overlap_path);
		remove_if_present(overlap_saved);
	}
}

/* Split the real lookup from registration to interleave two readers on A.
 * The older reader observes the replacement after the second reader has
 * already inspected the old inode, but before it registers that result. */
static void
check_stale_directory_scan(bool was_covered, bool cold_lookup)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 old = { 0 };
	ClusterTTInventoryImageKey replacement;
	ClusterTTInventoryColdRead read = { 0 };
	PGAlignedBlock disk;
	char path[MAXPGPATH], saved[MAXPGPATH];
	TTSlot slot;
	uint16 count;
	uint64 before, scanned, q;
	int dirfd;

	initialize_cold_inventory_file(path);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.old", path) < (int)sizeof(saved));
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 2, 256);
	if (was_covered) {
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		stage_test_image(&original_header);
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(count, 1);
	}
	before = cluster_tt_inventory_address_sequence(scope, 1);
	if (was_covered) {
		ClusterTTInventoryFlush flush = { 0 };

		flush.write.expected = observed_key;
		UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &original_header));
		UT_ASSERT(cluster_undo_smgr_finish_inventory_header(&flush, &scope->root,
															&observed_key.generation, &original_header));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		leaf_lookup_error = EIO;
		UT_ASSERT(!inventory_lookup_leaf(scope, 1, dirfd, &directory, &old));
		leaf_lookup_error = 0;
		UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, before, NULL, &old));
	} else {
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
														  &observed_key.generation, &disk));
	}
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	scanned = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(scanned > before && scanned != UINT64_MAX);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &old));
	UT_ASSERT(undo_recovery_file_same(&old, &observed_key.file));

	replace_inventory_file(path, saved);
	replacement = observed_key;
	if (cold_lookup) {
		bool retry;

		UT_ASSERT(header_named_file(path, &replacement.file));
		UT_ASSERT(!cluster_tt_inventory_cold_begin(&replacement, before, &read, &retry));
		UT_ASSERT(retry);
	} else {
		UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &replacement.file));
		UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, before, &directory, &replacement.file));
	}
	UT_ASSERT(!undo_recovery_file_same(&old, &replacement.file));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &old));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));

	/* A lookup sampled after the publication can still invalidate this page
	 * even when another reader has since advanced the global sequence. */
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &replacement.file));
	UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation,
													 &read));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
													  &observed_key.generation, &disk));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, q, &count, &q));
	UT_ASSERT_EQ(count, 0);
	cluster_undo_smgr_fd_cache_reset();
	UT_ASSERT_EQ(close(dirfd), 0);
	remove_if_present(saved);
	remove_if_present(path);
}

enum FirstPresentLookup {
	DIRECTORY_PRESENT,
	COLD_PRESENT,
	DIRECTORY_UNVERIFIED,
	DIRECTORY_SHORT_FILE,
	COLD_SHORT_FILE,
	LATE_DIRECTORY_PRESENT,
	LATE_COLD_PRESENT
};

static void
check_first_present_lookup(enum FirstPresentLookup lookup)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 missing = { 0 };
	ClusterTTInventoryColdRead read = { 0 };
	PGAlignedBlock disk;
	char path[MAXPGPATH], saved[MAXPGPATH];
	uint64 first, before, after, q;
	uint16 count;
	int dirfd;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	stage_directory_range(dirfd, 1, 2, 256);
	first = cluster_tt_inventory_address_sequence(scope, 1);
	if (lookup == LATE_DIRECTORY_PRESENT || lookup == LATE_COLD_PRESENT)
		UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));

	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.held", path) < (int)sizeof(saved));
	UT_ASSERT_EQ(rename(path, saved), 0);
	before = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(saved, path), 0);

	if (lookup == DIRECTORY_SHORT_FILE || lookup == COLD_SHORT_FILE)
		UT_ASSERT_EQ(truncate(path, UNDO_SEGMENT_SIZE_BYTES - 1), 0);
	switch (lookup) {
		case DIRECTORY_UNVERIFIED:
			after_leaf_stat = withdraw_shared_route;
			UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			UT_ASSERT(after_leaf_stat == NULL && !shared_route_available);
			shared_route_available = true;
			break;
		case DIRECTORY_PRESENT:
		case DIRECTORY_SHORT_FILE:
			UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
			break;
		case COLD_PRESENT:
		case COLD_SHORT_FILE:
			UT_ASSERT_EQ(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
																&observed_key.generation, &read),
						 lookup == COLD_PRESENT);
			break;
		case LATE_DIRECTORY_PRESENT:
		case LATE_COLD_PRESENT:
		{
			ClusterTTInventoryImageKey present = observed_key;

			UT_ASSERT(first < before);
			if (lookup == LATE_DIRECTORY_PRESENT) {
				UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &present.file));
				UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, first, &directory, &present.file));
			} else {
				UT_ASSERT(header_named_file(path, &present.file));
				UT_ASSERT(!cluster_tt_inventory_cold_begin(&present, first, &read, NULL));
			}
			break;
		}
	}
	after = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(after > before && after != UINT64_MAX);
	if (lookup == COLD_PRESENT)
		UT_ASSERT_EQ(read.sequence, after);
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, before, &directory, &missing));
	UT_ASSERT_EQ(cluster_tt_inventory_address_sequence(scope, 1), after);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	if (lookup == DIRECTORY_SHORT_FILE || lookup == COLD_SHORT_FILE)
		UT_ASSERT_EQ(truncate(path, UNDO_SEGMENT_SIZE_BYTES), 0);
	if (lookup != COLD_PRESENT)
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation,
														 &read));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)disk.data)->tt_slots[47].xid, 701);
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
													  &observed_key.generation, &disk));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_first_directory_file_fences_older_absence)
{
	check_first_present_lookup(DIRECTORY_PRESENT);
	check_first_present_lookup(DIRECTORY_UNVERIFIED);
	check_first_present_lookup(DIRECTORY_SHORT_FILE);
}

UT_TEST(test_first_cold_file_fences_older_absence)
{
	check_first_present_lookup(COLD_PRESENT);
	check_first_present_lookup(COLD_SHORT_FILE);
}

UT_TEST(test_late_present_file_orders_unpublished_segment)
{
	check_first_present_lookup(LATE_DIRECTORY_PRESENT);
	check_first_present_lookup(LATE_COLD_PRESENT);
}

enum ColdFinishFile {
	FINISH_MATCH,
	FINISH_NO_IMAGE,
	FINISH_BAD_IMAGE,
	FINISH_OTHER_ROOT,
	FINISH_REPLACED,
	FINISH_SHORT,
	FINISH_ABSENT
};

static void
check_finish_after_verified_absence(enum ColdFinishFile scenario)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryColdRead read = { 0 };
	ClusterUndoBlock0ResolvedRoot other = inventory_root(1, 2);
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 missing = { 0 };
	PGAlignedBlock page;
	char path[MAXPGPATH], saved[MAXPGPATH];
	uint64 scanned, pending, q;
	uint16 count;
	int dirfd;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	stage_directory_range(dirfd, 1, 2, 256);
	UT_ASSERT(
		cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &read));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, page.data));
	UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)page.data)->tt_slots[47].xid, 701);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.held", path) < (int)sizeof(saved));
	UT_ASSERT_EQ(rename(path, saved), 0);
	scanned = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT_EQ(scanned, read.sequence);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(saved, path), 0);
	UT_ASSERT(cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &missing));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 0);

	/* Leave a second ENOENT in flight across the final pathname check. */
	UT_ASSERT_EQ(rename(path, saved), 0);
	pending = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	if (scenario == FINISH_REPLACED)
		write_segment_file(path, page.data, UNDO_SEGMENT_SIZE_BYTES);
	else if (scenario != FINISH_ABSENT)
		UT_ASSERT_EQ(rename(saved, path), 0);
	if (scenario == FINISH_SHORT)
		UT_ASSERT_EQ(truncate(path, BLCKSZ), 0);
	if (scenario == FINISH_BAD_IMAGE)
		page.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(
		&read, scenario == FINISH_OTHER_ROOT ? &other : &scope->root, &observed_key.generation,
		scenario == FINISH_NO_IMAGE ? NULL : &page));
	UT_ASSERT_EQ(read.sequence, 0);
	UT_ASSERT_EQ(cluster_tt_inventory_finish_entry(scope, 1, pending, &directory, &missing),
				 scenario == FINISH_ABSENT);
	UT_ASSERT_EQ(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q),
				 scenario == FINISH_ABSENT);

	if (scenario == FINISH_ABSENT)
		UT_ASSERT_EQ(rename(saved, path), 0);
	if (scenario == FINISH_SHORT)
		UT_ASSERT_EQ(truncate(path, UNDO_SEGMENT_SIZE_BYTES), 0);
	UT_ASSERT(
		cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &read));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, page.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root, &observed_key.generation,
													  &page));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
	remove_if_present(saved);
}

UT_TEST(test_stale_cold_finish_revokes_verified_and_pending_absence)
{
	check_finish_after_verified_absence(FINISH_MATCH);
}

UT_TEST(test_rejected_cold_page_retains_the_actual_named_observation)
{
	for (enum ColdFinishFile scenario = FINISH_NO_IMAGE; scenario <= FINISH_ABSENT; scenario++)
		check_finish_after_verified_absence(scenario);
}

UT_TEST(test_stale_finish_preserves_newer_capture_and_rejects_inflight_absence)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryColdRead older = { 0 }, newer = { 0 }, last = { 0 };
	TTSlot slot;
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 missing = { 0 };
	PGAlignedBlock page;
	char path[MAXPGPATH], saved[MAXPGPATH];
	uint64 scanned, q;
	uint16 count;
	int dirfd;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	stage_directory_range(dirfd, 1, 2, 256);
	UT_ASSERT(
		cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &last));
	UT_ASSERT(
		cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &older));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, page.data));
	UT_ASSERT(
		cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &newer));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, page.data));
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.held", path) < (int)sizeof(saved));
	UT_ASSERT_EQ(rename(path, saved), 0);
	scanned = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(saved, path), 0);
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&older, &scope->root,
													   &observed_key.generation, &page));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &missing));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&newer, &scope->root,
													  &observed_key.generation, &page));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	/* The last outstanding reader confirms the name after a newer page has
	 * been published. An earlier missing lookup cannot evict those bytes. */
	UT_ASSERT_EQ(rename(path, saved), 0);
	scanned = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(saved, path), 0);
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&last, &scope->root,
													   &observed_key.generation, &page));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &missing));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_local_fd_limit_and_read_only_owner_check_order_named_presence)
{
	enum { FD_LIMIT, FD_MAX, OWNER_CHECK };
	for (int scenario = FD_LIMIT; scenario <= OWNER_CHECK; scenario++) {
		ClusterTTInventoryScope *scope = &observed_key.scope;
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryDirectory directory;
		ClusterUndoSmgrRecoveryFileV1 missing = { 0 }, owner = { 0 };
		PGAlignedBlock page;
		char path[MAXPGPATH], saved[MAXPGPATH];
		uint64 scanned, q;
		uint16 count;
		int dirfd;

		initialize_cold_inventory_file(path);
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		stage_directory_range(dirfd, 1, 2, 256);
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, page.data));
		UT_ASSERT(snprintf(saved, sizeof(saved), "%s.held", path) < (int)sizeof(saved));
		UT_ASSERT_EQ(rename(path, saved), 0);
		scanned = cluster_tt_inventory_address_sequence(scope, 1);
		UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
		UT_ASSERT(!missing.exists);
		UT_ASSERT_EQ(rename(saved, path), 0);
		if (scenario == OWNER_CHECK)
			UT_ASSERT(cluster_undo_smgr_owner_header_file(scope->root.intent, 1, 1, &owner));
		else {
			uint64 saved_generation = cached_fd_generation;
			unsigned reads = file_preads;

			cached_fd_generation = scenario == FD_MAX ? UINT64_MAX : UINT64_MAX - 1;
			UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
															  &observed_key.generation, &read));
			UT_ASSERT_EQ(read.sequence, 0);
			UT_ASSERT_EQ(file_preads, reads);
			cached_fd_generation = saved_generation;
		}
		UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, scanned, &directory, &missing));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(path);
	}
}

UT_TEST(test_newer_same_segment_capture_survives_old_publication_attempt)
{
	ClusterTTInventoryColdRead older = { 0 }, newer = { 0 };
	ClusterTTInventoryScope *scope = &observed_key.scope;
	PGAlignedBlock disk;
	TTSlot slot;
	uint64 q;
	char path[MAXPGPATH];

	initialize_cold_inventory_file(path);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation,
													 &older));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation,
													 &newer));
	UT_ASSERT(newer.sequence > older.sequence);
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&older, &scope->root,
													   &observed_key.generation, &disk));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&newer, &scope->root,
													  &observed_key.generation, &disk));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_late_present_file_fences_missing_scan_of_another_namespace)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterUndoBlock0ResolvedRoot root = inventory_root(2, 1);
	ClusterTTInventoryScope other;
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 missing = { 0 }, present = { 0 };
	uint64 first, scanned;
	char path[MAXPGPATH], saved[MAXPGPATH];
	int dirfd;

	initialize_cold_inventory_file(path);
	UT_ASSERT(cluster_tt_inventory_local_scope(&root, &other));
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.held", path) < (int)sizeof(saved));
	UT_ASSERT_EQ(rename(path, saved), 0);
	first = cluster_tt_inventory_address_sequence(&other, 1);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&scope->root, 1, dirfd));
	scanned = cluster_tt_inventory_address_sequence(&other, 1);
	UT_ASSERT(inventory_lookup_leaf(&other, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(saved, path), 0);
	UT_ASSERT(inventory_lookup_leaf(&other, 1, dirfd, &directory, &present));
	UT_ASSERT(present.exists && first < scanned);
	UT_ASSERT(!cluster_tt_inventory_finish_entry(&other, 1, first, &directory, &present));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(&other, 1, scanned, &directory, &missing));
	UT_ASSERT_EQ(close(dirfd), 0);
	remove_if_present(path);
}

/* Reading A and independently capturing a read of B changes no directory bit.
 * A's publication in turn changes the index and B must recheck its page. */
UT_TEST(test_cold_reads_of_unindexed_segments_make_progress)
{
	ClusterTTInventoryImageKey other;
	ClusterTTInventoryColdRead a = { 0 }, b = { 0 };
	ClusterTTInventoryScope *scope = &observed_key.scope;
	PGAlignedBlock disk;
	ClusterTTInventoryDirectory directory;
	char path[MAXPGPATH], other_path[MAXPGPATH];
	uint16 count;
	uint64 q;
	int fd, dirfd;

	initialize_cold_inventory_file(path);
	initialize_inventory_segment(2, &other, &disk, other_path);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(2, 1, disk.data));
	((UndoSegmentHeaderDataV2 *)disk.data)->tt_slots[47]
		= ((UndoSegmentHeaderDataV2 *)original_header.data)->tt_slots[47];
	UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
	fd = open(other_path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, disk.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(close(fd), 0);

	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 3, 256);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &observed_key.generation, &a));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&other.scope.root, 2, dirfd));
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&other.scope.root, 2, &other.generation, &b));
	UT_ASSERT(b.sequence > a.sequence);
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&a, &scope->root, &observed_key.generation, &disk));
	UT_ASSERT(cluster_undo_smgr_read_block(other.scope.root.intent, 2, 1, 0, disk.data));
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&b, &other.scope.root, &other.generation, &disk));
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&other.scope.root, 2, &other.generation, &b));
	UT_ASSERT(cluster_undo_smgr_read_block(other.scope.root.intent, 2, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&b, &other.scope.root, &other.generation, &disk));
	stage_directory_range(dirfd, 1, 1, 2);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 2);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(other_path);
	remove_if_present(path);
}

UT_TEST(test_cold_read_rejects_directory_or_coverage_change_on_another_segment)
{
	for (int known_directory = 0; known_directory <= 1; known_directory++) {
		ClusterTTInventoryScope *scope = &observed_key.scope;
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryImageKey other;
		PGAlignedBlock disk, other_page;
		char path[MAXPGPATH], other_path[MAXPGPATH];
		int dirfd;

		initialize_cold_inventory_file(path);
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		if (known_directory)
			stage_directory_range(dirfd, 1, 2, 2);
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		initialize_inventory_segment(2, &other, &other_page, other_path);
		/* This stat either selects the directory or revokes its verified
		 * absence for B. Neither is a presence-only change. */
		UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&other.scope.root, 2, dirfd));
		UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
														   &observed_key.generation, &disk));
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
														  &observed_key.generation, &disk));
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(path);
		remove_if_present(other_path);
	}
}

UT_TEST(test_repeated_directory_conflict_rejects_inflight_coverage)
{
	check_stale_directory_scan(true, false);
}

UT_TEST(test_repeated_cold_conflict_rejects_inflight_coverage)
{
	check_stale_directory_scan(true, true);
}

UT_TEST(test_conflict_on_uncovered_staged_page_rejects_inflight_coverage)
{
	check_stale_directory_scan(false, false);
}

UT_TEST(test_late_directory_file_cannot_revoke_newer_verified_absence)
{
	ClusterTTInventoryDirectory directory;
	ClusterTTInventoryColdRead read = { 0 };
	ClusterTTInventoryImageKey inconclusive;
	bool retry;
	uint64 before, q;
	uint16 count;
	char path[MAXPGPATH];
	int dirfd;

	initialize_cold_inventory_file(path);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 2, 256);
	before = cluster_tt_inventory_address_sequence(&observed_key.scope, 1);
	remove_if_present(path);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&observed_key.scope.root, 1, dirfd));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(&observed_key.scope, 1, before, &directory,
												&observed_key.file));
	UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0,
												  &count, &q));
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&observed_key.scope.root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0,
												 &count, &q));
	UT_ASSERT_EQ(count, 0);
	/* An old verified ENOENT agrees with the recorded entry. A cold lookup
	 * without a file identity cannot corroborate that absence. */
	UT_ASSERT(!cluster_tt_inventory_finish_missing(&observed_key.scope, 1, before, &directory));
	UT_ASSERT(cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0,
												 &count, &q));
	inconclusive = observed_key;
	memset(&inconclusive.file, 0, sizeof(inconclusive.file));
	UT_ASSERT(!cluster_tt_inventory_cold_begin(&inconclusive, before, &read, &retry));
	UT_ASSERT(retry);
	UT_ASSERT(!cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0,
												  &count, &q));
	UT_ASSERT(!cluster_tt_inventory_cold_begin(&observed_key, before, &read, &retry));
	UT_ASSERT(retry);
	UT_ASSERT(cluster_undo_smgr_stage_missing_inventory(&observed_key.scope.root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(&observed_key.scope, &directory, 701, 0,
												 &count, &q));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(close(dirfd), 0);
}

UT_TEST(test_late_file_observation_preserves_newer_same_segment_publication)
{
	for (unsigned cold = 0; cold < 2; cold++) {
		ClusterTTInventoryScope *scope = &observed_key.scope;
		ClusterTTInventoryImageKey observed;
		bool retry;
		ClusterTTInventoryColdRead read = { 0 };
		ClusterTTInventoryDirectory directory;
		ClusterTTInventoryFlush flush = { 0 };
		struct stat st;
		PGAlignedBlock disk;
		TTSlot slot;
		uint64 before, q;
		uint16 count;
		char path[MAXPGPATH], saved[MAXPGPATH];
		int dirfd;

		initialize_cold_inventory_file(path);
		dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
		UT_ASSERT(dirfd >= 0);
		directory = inventory_dir_identity(dirfd);
		stage_directory_range(dirfd, 1, 2, 256);
		before = cluster_tt_inventory_cold_sequence(&observed_key);
		UT_ASSERT(snprintf(saved, sizeof(saved), "%s.saved", path) < (int)sizeof(saved));
		UT_ASSERT_EQ(rename(path, saved), 0);
		write_segment_file(path, original_header.data, UNDO_SEGMENT_SIZE_BYTES);
		UT_ASSERT_EQ(stat(path, &st), 0);
		observed = observed_key;
		observed.file.device = st.st_dev;
		observed.file.inode = st.st_ino;
		UT_ASSERT(observed.file.inode != observed_key.file.inode);
		UT_ASSERT_EQ(rename(saved, path), 0);
		if (cold)
			UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
															 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
		if (cold)
			UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root,
															  &observed_key.generation, &disk));
		else {
			flush.write.expected = observed_key;
			UT_ASSERT(cluster_undo_smgr_write_inventory_header(&flush, &disk));
			UT_ASSERT(cluster_undo_smgr_finish_inventory_header(&flush, &scope->root,
																&observed_key.generation, &disk));
		}
		UT_ASSERT(!cluster_tt_inventory_cold_begin(&observed, before, &read, NULL));
		UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, before, &directory, &observed.file));
		UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(!cluster_tt_inventory_cold_begin(&observed, before, &read, NULL));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(count, 1);
		UT_ASSERT(!cluster_tt_inventory_cold_begin(&observed_key, before, &read, &retry));
		UT_ASSERT(!retry);
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		/* A failed directory check cannot establish a match even when the
		 * leaf fields are present. Keep the point lookup until a fresh stat. */
		UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, before, NULL, &observed_key.file));
		UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
		UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
		UT_ASSERT_EQ(close(dirfd), 0);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(path);
	}
}

UT_TEST(test_cold_generation_change_invalidates_replaced_inventory_file)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterUndoBlock0Generation next;
	ClusterTTInventoryColdRead read = { 0 };
	ClusterTTInventoryDirectory directory;
	ClusterUndoBlock0ResolvedRoot other = inventory_root(2, 1);
	PGAlignedBlock replacement, disk;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)replacement.data;
	uint16 count;
	uint64 before, q;
	unsigned reads;
	bool captured;
	char path[MAXPGPATH], old[MAXPGPATH];
	int dirfd;

	initialize_cold_inventory_file(path);
	stage_test_image(&original_header);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 1, 256);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &before));
	UT_ASSERT_EQ(count, 0);
	next = observed_key.generation;
	next.value++;
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&other, 1, &next, &read));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, before, &count, &q));
	UT_ASSERT_EQ(count, 1);
	/* A queued generation alone cannot invalidate this inode. */
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &next, &read));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, before, &count, &q));
	UT_ASSERT_EQ(count, 1);

	UT_ASSERT(snprintf(old, sizeof(old), "%s.old", path) < (int)sizeof(old));
	UT_ASSERT_EQ(rename(path, old), 0);
	replacement = original_header;
	header->wrap_count = next.value;
	header->tt_slots[47].original_full_xid = header->tt_slots[47].xid = 702;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);

	reads = file_preads;
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&other, 1, &next, &read));
	UT_ASSERT_EQ(read.sequence, 0);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	captured = cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &next, &read);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, before, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT(!cluster_tt_inventory_count_staged(scope, 701, &count, &q));
	UT_ASSERT(captured);
	UT_ASSERT_EQ(file_preads, reads);
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &scope->root, &next, &disk));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(q != before);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, q, &count, &q));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(file_preads, reads + 1);
	cluster_undo_smgr_fd_cache_reset();
	UT_ASSERT_EQ(close(dirfd), 0);
	remove_if_present(old);
	remove_if_present(path);
}

/* The other namespace cannot select a new directory or publish an index on
 * the strength of a conflicting stat. An earlier lookup of the old inode
 * cannot restore coverage after that stat, either. */
UT_TEST(test_other_namespace_leaf_conflict_rejects_pending_directory_coverage)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterUndoBlock0ResolvedRoot other = inventory_root(2, 1);
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 old = { 0 };
	TTSlot slot;
	uint16 count;
	uint64 sampled, q;
	char path[MAXPGPATH], saved[MAXPGPATH];
	int dirfd;

	initialize_cold_inventory_file(path);
	stage_test_image(&original_header);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	stage_directory_range(dirfd, 1, 1, 256);
	sampled = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &old));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, sampled, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.saved", path) < (int)sizeof(saved));
	replace_inventory_file(path, saved);
	UT_ASSERT(!cluster_undo_smgr_stage_inventory_entry(&other, 1, dirfd));
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, sampled, &directory, &old));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));

	/* Restoring the original name and rechecking just this leaf suffices
	 * only if the foreign lookup preserved the original directory. */
	UT_ASSERT_EQ(rename(saved, path), 0);
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_old_generation_short_file_withholds_indexed_count)
{
	ClusterTTInventoryColdRead read = { 0 };
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterUndoBlock0Generation stale;
	ClusterTTInventoryDirectory directory;
	TTSlot slot;
	uint64 q;
	uint16 count;
	char path[MAXPGPATH];
	int fd, dirfd;

	initialize_cold_inventory_file(path);
	/* Stage generation one, then let a request for generation zero stat it. */
	observed_key.generation.value = 1;
	((UndoSegmentHeaderDataV2 *)original_header.data)->wrap_count = 1;
	UT_ASSERT(cluster_undo_segment_header_seal(original_header.data));
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	UT_ASSERT_EQ(pwrite(fd, original_header.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(close(fd), 0);
	stage_test_image(&original_header);
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	directory = inventory_dir_identity(dirfd);
	stage_directory_range(dirfd, 1, 1, 256);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	stale = observed_key.generation;
	stale.value--;
	header_stat_error = EIO;
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &stale, &read));
	header_stat_error = 0;
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));

	UT_ASSERT_EQ(truncate(path, BLCKSZ), 0);
	UT_ASSERT(!cluster_undo_smgr_begin_cold_inventory(&scope->root, 1, &stale, &read));
	UT_ASSERT_EQ(read.sequence, 0);
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
	UT_ASSERT_EQ(truncate(path, UNDO_SEGMENT_SIZE_BYTES), 0);
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

static ClusterTTInventoryColdRead replacement_read;

static void
capture_replacement_after_old_stat(void)
{
	replace_inventory_file(overlap_path, overlap_saved);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
													 &observed_key.generation, &replacement_read));
	UT_ASSERT(replacement_read.expected.file.inode != observed_key.file.inode);
}

UT_TEST(test_late_old_inode_stat_preserves_replacement_read)
{
	ClusterTTInventoryScope *scope = &observed_key.scope;
	ClusterTTInventoryColdRead old = { 0 };
	ClusterTTInventoryDirectory directory;
	ClusterUndoSmgrRecoveryFileV1 missing = { 0 };
	PGAlignedBlock disk;
	uint64 sampled, q;
	uint16 count;
	int dirfd;

	initialize_cold_inventory_file(overlap_path);
	UT_ASSERT(snprintf(overlap_saved, sizeof(overlap_saved), "%s.held", overlap_path)
			  < (int)sizeof(overlap_saved));
	dirfd = open(publication_dir, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(dirfd >= 0);
	stage_directory_range(dirfd, 1, 2, 256);
	UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&scope->root, 1,
													 &observed_key.generation, &old));
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)disk.data)->tt_slots[47].xid, 701);

	UT_ASSERT_EQ(rename(overlap_path, overlap_saved), 0);
	sampled = cluster_tt_inventory_address_sequence(scope, 1);
	UT_ASSERT(inventory_lookup_leaf(scope, 1, dirfd, &directory, &missing));
	UT_ASSERT(!missing.exists);
	UT_ASSERT_EQ(rename(overlap_saved, overlap_path), 0);
	replacement_read = (ClusterTTInventoryColdRead){ 0 };
	after_header_stat = capture_replacement_after_old_stat;
	UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&old, &scope->root,
													   &observed_key.generation, &disk));
	UT_ASSERT(after_header_stat == NULL && replacement_read.sequence > sampled);
	UT_ASSERT(!cluster_tt_inventory_finish_entry(scope, 1, sampled, &directory, &missing));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));

	/* Finish the originally issued replacement handle, without recapturing. */
	UT_ASSERT(cluster_undo_smgr_read_block(scope->root.intent, 1, 1, 0, disk.data));
	UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)disk.data)->tt_slots[47].xid, 702);
	UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&replacement_read, &scope->root,
													  &observed_key.generation, &disk));
	UT_ASSERT(!cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT(cluster_undo_smgr_stage_inventory_entry(&scope->root, 1, dirfd));
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 702, 0, &count, &q));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_tt_inventory_count_complete(scope, &directory, 701, q, &count, &q));
	UT_ASSERT_EQ(count, 0);
	UT_ASSERT_EQ(close(dirfd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(overlap_path);
	remove_if_present(overlap_saved);
}

UT_TEST(test_cold_retry_reads_the_replacement_segment_file)
{
	for (int failed_read = 0; failed_read <= 1; failed_read++) {
		ClusterTTInventoryColdRead read = { 0 };
		PGAlignedBlock page, replacement;
		UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)replacement.data;
		TTSlot slot;
		uint64 q;
		unsigned reads;
		char path[MAXPGPATH], old[MAXPGPATH];

		initialize_cold_inventory_file(path);
		reads = file_preads;
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		pread_forced_error = failed_read;
		UT_ASSERT_EQ(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0,
												  page.data), !failed_read);
		pread_forced_error = false;
		UT_ASSERT(snprintf(old, sizeof(old), "%s.old", path) < (int)sizeof(old));
		UT_ASSERT_EQ(rename(path, old), 0);
		replacement = original_header;
		header->tt_slots[47].original_full_xid = header->tt_slots[47].xid = 702;
		UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
		write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
		UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
														   &observed_key.generation,
														   failed_read ? NULL : &page));
		UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));

		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		observed_key.file = read.expected.file;
		UT_ASSERT(cluster_undo_smgr_read_block(observed_key.scope.root.intent, 1, 1, 0, page.data));
		UT_ASSERT(cluster_undo_smgr_finish_cold_inventory(&read, &observed_key.scope.root,
														  &observed_key.generation, &page));
		UT_ASSERT_EQ(memcmp(page.data, replacement.data, BLCKSZ), 0);
		UT_ASSERT(cluster_tt_inventory_candidate(&observed_key, 47, 702, &slot, &q));
		UT_ASSERT_EQ(file_preads - reads, 2);
		cluster_undo_smgr_fd_cache_reset();
		remove_if_present(old);
		remove_if_present(path);
	}
}

UT_TEST(test_cold_inventory_rechecks_the_owner_and_physical_file)
{
	enum {
		CHANGED_FILE,
		CHANGED_ROOT,
		CHANGED_GENERATION,
		NO_GENERATION,
		BAD_SEAL,
		LOST_ROUTE,
		LEGACY,
		REOPENED_FD,
		READ_FAILED
	};
	for (int scenario = CHANGED_FILE; scenario <= READ_FAILED; scenario++) {
		ClusterTTInventoryColdRead read = { 0 };
		ClusterUndoBlock0ResolvedRoot root;
		ClusterUndoBlock0Generation generation;
		PGAlignedBlock disk;
		TTSlot slot;
		uint64 q;
		char path[MAXPGPATH], moved[MAXPGPATH];

		initialize_cold_inventory_file(path);
		root = observed_key.scope.root;
		generation = observed_key.generation;
		UT_ASSERT(cluster_undo_smgr_begin_cold_inventory(&observed_key.scope.root, 1,
														 &observed_key.generation, &read));
		UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, disk.data));
		switch (scenario) {
		case CHANGED_FILE:
			UT_ASSERT(snprintf(moved, sizeof(moved), "%s.old", path) < (int)sizeof(moved));
			UT_ASSERT_EQ(rename(path, moved), 0);
			write_segment_file(path, disk.data, UNDO_SEGMENT_SIZE_BYTES);
			break;
		case CHANGED_ROOT:
			root.root_generation++;
			break;
		case CHANGED_GENERATION:
			generation.value++;
			break;
		case NO_GENERATION:
			generation.known = false;
			break;
		case BAD_SEAL:
			disk.data[BLCKSZ - 1] ^= 1;
			break;
		case LOST_ROUTE:
			shared_route_available = false;
			break;
		case LEGACY:
			cluster_undo_segment_make_header_bytes(1, 1, disk.data);
			UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
			break;
		case REOPENED_FD:
			cluster_undo_smgr_fd_cache_reset();
			UT_ASSERT(get_segment_fd(root.intent, 1, 1) >= 0);
			break;
		case READ_FAILED:
			break;
		}
		UT_ASSERT(!cluster_undo_smgr_finish_cold_inventory(&read, &root, &generation,
														   scenario == READ_FAILED ? NULL : &disk));
		UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 47, 701, &slot, &q));
		shared_route_available = true;
		cluster_undo_smgr_fd_cache_reset();
		if (scenario == CHANGED_FILE)
			remove_if_present(moved);
		remove_if_present(path);
	}
}

UT_TEST(test_owner_flush_stages_only_the_durable_requalified_file)
{
	enum {
		MATCH,
		GENERATION_CHANGED,
		REPLACED,
		SYNC_FAILED,
		OVERLAPPED,
		PREFILE_REPLACED,
		PREFILE_ABSENT,
		EXIT_AFTER_FSYNC,
		ROUTE_WITHDRAWN
	};
	ClusterUndoBlock0ResolvedRoot root;
	PGAlignedBlock successor, replacement, disk;
	char path[MAXPGPATH], moved[MAXPGPATH];
	TTSlot slot;
	uint16 count;
	uint64 sequence;
	int fd;

	initialize_inventory_file(&root, path);
	UT_ASSERT(snprintf(moved, sizeof(moved), "%s.old", path) < (int)sizeof(moved));
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	successor = original_header;
	((UndoSegmentHeaderData *)successor.data)->segment_state = SEGMENT_RECYCLABLE;
	((UndoSegmentHeaderData *)successor.data)->tt_slots[0]
		= (TTSlot){ .xid = 702,
					.status = TT_SLOT_COMMITTED,
					.wrap = 1,
					.commit_scn = 10,
					.flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN };
	UT_ASSERT(cluster_undo_segment_header_seal(successor.data));
	replacement = original_header;
	((UndoSegmentHeaderData *)replacement.data)->tt_slots[1].xid = 704;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	for (int scenario = MATCH; scenario <= ROUTE_WITHDRAWN; scenario++) {
		ClusterTTInventoryFlush flush = { 0 };
		ClusterUndoBlock0Generation final = observed_key.generation;
		ClusterTTInventoryWrite other = { 0 };
		int sync_before = fsync_calls;
		bool conflict = scenario == PREFILE_REPLACED || scenario == PREFILE_ABSENT;

		UT_ASSERT_EQ(pwrite(fd, original_header.data, BLCKSZ, 0), BLCKSZ);
		stage_test_image(&original_header);
		UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, disk.data));
		UT_ASSERT_EQ(memcmp(disk.data, original_header.data, BLCKSZ), 0);
		flush.write.expected = observed_key;
		memset(&flush.write.expected.file, 0, sizeof(flush.write.expected.file));
		if (conflict) {
			UT_ASSERT_EQ(rename(path, moved), 0);
			if (scenario == PREFILE_REPLACED)
				write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
		}
		observe_header_io = true;
		fsync_fail_on_call = scenario == SYNC_FAILED ? fsync_calls + 1 : 0;
		UT_ASSERT_EQ(cluster_undo_smgr_write_inventory_header(&flush, &successor),
					 scenario != SYNC_FAILED && !conflict);
		UT_ASSERT_EQ(fsync_calls - sync_before, conflict ? 0 : 1);
		fsync_fail_on_call = 0;
		observe_header_io = false;
		check_staged_slot(false);
		UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 0, 702, &slot, &sequence));
		UT_ASSERT(!cluster_tt_inventory_count_staged(&observed_key.scope, 702, &count, &sequence));
		if (scenario == REPLACED) {
			UT_ASSERT_EQ(rename(path, moved), 0);
			write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
		} else if (scenario == GENERATION_CHANGED)
			final.value++;
		else if (scenario == OVERLAPPED) {
			UT_ASSERT(cluster_tt_inventory_begin(&observed_key, &other));
			UT_ASSERT(!cluster_tt_inventory_finish(&other, NULL, NULL));
		}
		UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(memcmp(disk.data, conflict ? original_header.data : successor.data, BLCKSZ),
					 0);
		if (scenario == EXIT_AFTER_FSYNC) {
			UT_ASSERT_NOT_NULL(fd_exit_callback);
			fd_exit_callback(1, fd_exit_arg);
			UT_ASSERT_NULL(flush.write.owner);
		}
		/* The owner supplies its original note only at the final publication. */
		flush.write.recycle_horizon = 100;
		flush.write.recycle_epoch = 8;
		shared_route_available = scenario != ROUTE_WITHDRAWN;
		UT_ASSERT_EQ(cluster_undo_smgr_finish_inventory_header(&flush, &root, &final, &successor),
					 scenario == MATCH);
		shared_route_available = true;
		UT_ASSERT_EQ(cluster_tt_inventory_recycle_horizon(&observed_key, 8, disk.data),
					 scenario == MATCH ? 100 : InvalidScn);
		cluster_undo_smgr_finish_inventory_header(&flush, NULL, NULL, NULL);
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&observed_key, 0, 702, &slot, &sequence),
					 scenario == MATCH);
		UT_ASSERT_EQ(cluster_tt_inventory_count_staged(&observed_key.scope, 702, &count, &sequence),
					 scenario == MATCH);
		UT_ASSERT_EQ(count, scenario == MATCH ? 1 : 0);
		check_staged_slot(false);
		if (scenario == PREFILE_ABSENT) {
			UT_ASSERT(access(path, F_OK) < 0 && errno == ENOENT);
			UT_ASSERT_EQ(rename(moved, path), 0);
		} else if (scenario == REPLACED || scenario == PREFILE_REPLACED) {
			check_named_header(path, &replacement);
			UT_ASSERT_EQ(unlink(path), 0);
			UT_ASSERT_EQ(rename(moved, path), 0);
		}
	}
	UT_ASSERT_EQ(close(fd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_unqualified_header_writers_refuse_replaced_cache)
{
	ClusterUndoBlock0ResolvedRoot root;
	PGAlignedBlock replacement, disk;
	char path[MAXPGPATH], saved[MAXPGPATH];

	initialize_inventory_file(&root, path);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.old", path) < (int)sizeof(saved));
	replacement = original_header;
	((UndoSegmentHeaderData *)replacement.data)->tail_block = 17;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	for (int patch = 0; patch <= 1; patch++) {
		int fd = open(path, O_RDONLY);
		int sync_before = fsync_calls;

		UT_ASSERT(fd >= 0);
		stage_test_image(&original_header);
		UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, disk.data));
		UT_ASSERT_EQ(rename(path, saved), 0);
		write_segment_file(path, replacement.data, UNDO_SEGMENT_SIZE_BYTES);
		if (patch)
			UT_ASSERT(!cluster_undo_smgr_write_header_bytes(
				root.intent, 1, 1, offsetof(UndoSegmentHeaderData, tail_block),
				replacement.data + offsetof(UndoSegmentHeaderData, tail_block), sizeof(uint32)));
		else
			UT_ASSERT(!cluster_undo_smgr_write_block(root.intent, 1, 1, 0, replacement.data, true));
		UT_ASSERT_EQ(fsync_calls, sync_before);
		check_staged_slot(false);
		UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(memcmp(disk.data, original_header.data, BLCKSZ), 0);
		check_named_header(path, &replacement);
		UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, disk.data));
		UT_ASSERT_EQ(memcmp(disk.data, replacement.data, BLCKSZ), 0);
		UT_ASSERT_EQ(close(fd), 0);
		cluster_undo_smgr_fd_cache_reset();
		UT_ASSERT_EQ(rename(saved, path), 0);
	}
	remove_if_present(path);
}

static ClusterUndoBlock0Pin patch_owners[2];
static const PGAlignedBlock *patch_frames[2];

const PGAlignedBlock *
cluster_undo_block0_inventory_pin_image(const ClusterUndoBlock0Pin *pin,
										const ClusterTTInventoryImageKey *key)
{
	for (size_t i = 0; i < lengthof(patch_owners); i++) {
		if (pin == &patch_owners[i] && key->segment_id == i + 1)
			return patch_frames[i];
	}
	return NULL;
}

UT_TEST(test_slot_owner_generation_is_checked_before_any_write)
{
	enum { CACHED, DEDICATED, COLD_CACHE, STALE_PIN };
	ClusterUndoBlock0ResolvedRoot root;
	PGAlignedBlock disk;
	char path[MAXPGPATH];
	TTSlot next;

	initialize_inventory_file(&root, path);
	next = ((UndoSegmentHeaderData *)original_header.data)->tt_slots[0];
	next.xid++;
	for (int scenario = CACHED; scenario <= STALE_PIN; scenario++) {
		ClusterTTInventorySlotFlush patch = { 0 };
		int fd = cluster_undo_smgr_header_writer_open(root.intent, 1, 1);
		int sync_before = fsync_calls, checkpoint_before = checkpoint_calls;
		unsigned writes_before = header_writes;

		UT_ASSERT(fd >= 0);
		disk = original_header;
		((UndoSegmentHeaderData *)disk.data)->wrap_count = scenario == STALE_PIN ? 0 : 1;
		UT_ASSERT(cluster_undo_segment_header_seal(disk.data));
		UT_ASSERT_EQ(pwrite(fd, disk.data, BLCKSZ, 0), BLCKSZ);
		patch.flush.write.expected = observed_key;
		patch.pin = &patch_owners[0];
		patch_owners[0].observed_generation = observed_key.generation;
		if (scenario == STALE_PIN)
			patch_owners[0].observed_generation.value++;
		patch_frames[0] = &original_header;
		if (scenario == COLD_CACHE)
			cluster_undo_smgr_fd_cache_reset();
		accept_checkpoint_debt = scenario == DEDICATED;
		header_write_expected = true;
		UT_ASSERT(!cluster_undo_smgr_patch_header(scenario == DEDICATED ? fd : -1, root.intent, 1,
												  1, offsetof(UndoSegmentHeaderData, tt_slots),
												  (const char *)&next, sizeof(next), &patch));
		header_write_expected = false;
		accept_checkpoint_debt = false;
		UT_ASSERT_EQ(header_writes, writes_before);
		UT_ASSERT_EQ(checkpoint_calls, checkpoint_before);
		UT_ASSERT_EQ(fsync_calls, sync_before);
		check_named_header(path, &disk);
		UT_ASSERT_NULL(patch.flush.write.owner);
		cluster_undo_smgr_finish_inventory_header(&patch.flush, NULL, NULL, NULL);
		UT_ASSERT_EQ(close(fd), 0);
	}
	patch_frames[0] = NULL;
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_owner_predecessor_file_tracks_the_descriptor_that_supplied_the_page)
{
	ClusterUndoBlock0ResolvedRoot root;
	ClusterUndoSmgrRecoveryFileV1 original = { 0 }, reopened = { 0 };
	ClusterTTInventorySlotFlush patch = { 0 };
	TTSlot next;
	PGAlignedBlock readback;
	char path[MAXPGPATH], saved[MAXPGPATH];
	int old_fd;

	initialize_inventory_file(&root, path);
	((UndoSegmentHeaderData *)original_header.data)->segment_state = SEGMENT_RECYCLABLE;
	UT_ASSERT(cluster_undo_segment_header_seal(original_header.data));
	old_fd = open(path, O_RDWR);
	UT_ASSERT(old_fd >= 0);
	UT_ASSERT_EQ(pwrite(old_fd, original_header.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, readback.data));
	UT_ASSERT(cluster_undo_smgr_owner_header_file(root.intent, 1, 1, &original));
	stage_test_image(&original_header);
	check_staged_slot(true);
	UT_ASSERT(snprintf(saved, sizeof(saved), "%s.old", path) < (int)sizeof(saved));
	UT_ASSERT_EQ(rename(path, saved), 0);
	write_segment_file(path, original_header.data, UNDO_SEGMENT_SIZE_BYTES);
	/* Identical valid block-zero bytes cannot establish file identity. */
	UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, readback.data));
	UT_ASSERT_EQ(memcmp(readback.data, original_header.data, BLCKSZ), 0);
	UT_ASSERT(!cluster_undo_smgr_owner_header_file(root.intent, 1, 1, &original));
	check_staged_slot(false);
	UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, readback.data));
	UT_ASSERT(cluster_undo_smgr_owner_header_file(root.intent, 1, 1, &reopened));
	UT_ASSERT(original.inode != reopened.inode || original.device != reopened.device);
	UT_ASSERT(!cluster_undo_smgr_owner_header_file(root.intent, 1, 1, &original));
	patch.pin = &patch_owners[0];
	patch_owners[0].observed_generation = observed_key.generation;
	patch_frames[0] = &original_header;
	patch.flush.write.expected = observed_key;
	next = ((UndoSegmentHeaderData *)original_header.data)->tt_slots[0];
	next.xid++;
	UT_ASSERT(!cluster_undo_smgr_patch_header(-1, root.intent, 1, 1,
											  offsetof(UndoSegmentHeaderData, tt_slots),
											  (const char *)&next, sizeof(next), &patch));
	cluster_undo_smgr_finish_inventory_header(&patch.flush, NULL, NULL, NULL);
	patch_frames[0] = NULL;
	UT_ASSERT_EQ(pread(old_fd, readback.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(memcmp(readback.data, original_header.data, BLCKSZ), 0);
	check_named_header(path, &original_header);
	UT_ASSERT_EQ(close(old_fd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
	remove_if_present(saved);
}

UT_TEST(test_shared_header_io_requires_named_full_segment)
{
	ClusterUndoBlock0ResolvedRoot root;
	char path[MAXPGPATH];
	TTSlot next;
	int fd;

	initialize_inventory_file(&root, path);
	fd = cluster_undo_smgr_header_writer_open(root.intent, 1, 1);
	UT_ASSERT(fd >= 0);
	next = ((UndoSegmentHeaderData *)original_header.data)->tt_slots[0];
	next.xid++;
	for (int fault = 0; fault < 4; fault++) {
		for (int writer = 0; writer < 3; writer++) {
			ClusterTTInventorySlotFlush patch = { 0 };
			PGAlignedBlock successor = original_header;
			unsigned before = header_writes;
			int debt = checkpoint_calls, sync = fsync_calls;
			((UndoSegmentHeaderData *)successor.data)->tt_slots[0] = next;
			UT_ASSERT_EQ(pwrite(fd, original_header.data, BLCKSZ, 0), BLCKSZ);
			if (fault == 2)
				UT_ASSERT_EQ(ftruncate(fd, BLCKSZ), 0);
			else if (fault == 3)
				shared_route_available = false;
			else
				header_stat_error = fault == 0 ? EACCES : EIO;
			header_write_expected = true;
			if (writer == 0)
				UT_ASSERT(
					!cluster_undo_smgr_write_block(root.intent, 1, 1, 0, successor.data, true));
			else {
				patch.pin = &patch_owners[0];
				patch_owners[0].observed_generation = observed_key.generation;
				patch_frames[0] = &original_header;
				patch.flush.write.expected = observed_key;
				UT_ASSERT(!cluster_undo_smgr_patch_header(
					fd, root.intent, 1, 1, offsetof(UndoSegmentHeaderData, tt_slots),
					(const char *)&next, sizeof(next), writer == 1 ? &patch : NULL));
				cluster_undo_smgr_finish_inventory_header(&patch.flush, NULL, NULL, NULL);
			}
			header_stat_error = 0;
			shared_route_available = true;
			header_write_expected = false;
			UT_ASSERT_EQ(header_writes, before);
			UT_ASSERT_EQ(checkpoint_calls, debt);
			UT_ASSERT_EQ(fsync_calls, sync);
			check_named_header(path, &original_header);
			UT_ASSERT_EQ(ftruncate(fd, UNDO_SEGMENT_SIZE_BYTES), 0);
		}
	}
	patch_frames[0] = NULL;
	UT_ASSERT_EQ(close(fd), 0);
	cluster_undo_smgr_fd_cache_reset();
	remove_if_present(path);
}

UT_TEST(test_slot_writers_finish_in_registration_order)
{
	enum { FINISH_BOTH, CANCEL_FIRST, EXIT_WITH_SECOND_OPEN, SAME_SEGMENT };
	ClusterTTInventoryImageKey keys[2];
	PGAlignedBlock resident[2];
	char paths[2][MAXPGPATH];
	int fds[2];

	reset_inventory_bank();
	for (int i = 0; i < 2; i++) {
		initialize_inventory_segment(i + 1, &keys[i], &resident[i], paths[i]);
		fds[i] = open(paths[i], O_RDWR);
		UT_ASSERT(fds[i] >= 0);
		patch_owners[i].observed_generation = keys[i].generation;
		patch_frames[i] = &resident[i];
	}
	for (int scenario = FINISH_BOTH; scenario <= SAME_SEGMENT; scenario++) {
		ClusterTTInventorySlotFlush writes[2] = { 0 };
		TTSlot slot;
		uint64 sequence;
		for (int i = 0; i < 2; i++) {
			int seg = scenario == SAME_SEGMENT ? 0 : i;
			TTSlot next = ((UndoSegmentHeaderData *)resident[seg].data)->tt_slots[0];

			next.xid = 721 + i;
			writes[i].pin = &patch_owners[seg];
			writes[i].flush.write.expected = keys[seg];
			UT_ASSERT(cluster_undo_smgr_patch_header(fds[seg], keys[seg].scope.root.intent, seg + 1,
													 1, offsetof(UndoSegmentHeaderData, tt_slots),
													 (const char *)&next, sizeof(next),
													 &writes[i]));
			UT_ASSERT_NOT_NULL(writes[i].flush.write.owner);
			UT_ASSERT_EQ(pread(fds[seg], resident[seg].data, BLCKSZ, 0), BLCKSZ);
		}
		if (scenario == CANCEL_FIRST)
			cluster_undo_smgr_finish_inventory_header(&writes[0].flush, NULL, NULL, NULL);
		else
			cluster_undo_smgr_finish_inventory_header(&writes[0].flush, &keys[0].scope.root,
													  &keys[0].generation, &resident[0]);
		UT_ASSERT_NULL(writes[0].flush.write.owner);
		UT_ASSERT_NOT_NULL(writes[1].flush.write.owner);
		UT_ASSERT(!cluster_tt_inventory_candidate(&keys[0], 0, 721, &slot, &sequence));
		if (scenario == EXIT_WITH_SECOND_OPEN)
			fd_exit_callback(1, fd_exit_arg);
		else {
			int seg = scenario == SAME_SEGMENT ? 0 : 1;
			cluster_undo_smgr_finish_inventory_header(&writes[1].flush, &keys[seg].scope.root,
													  &keys[seg].generation, &resident[seg]);
		}
		UT_ASSERT_NULL(writes[1].flush.write.owner);
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&keys[0], 0, 721, &slot, &sequence),
					 scenario == FINISH_BOTH || scenario == EXIT_WITH_SECOND_OPEN);
		if (scenario != SAME_SEGMENT)
			UT_ASSERT_EQ(cluster_tt_inventory_candidate(&keys[1], 0, 722, &slot, &sequence),
						 scenario != EXIT_WITH_SECOND_OPEN);
		else
			UT_ASSERT(!cluster_tt_inventory_candidate(&keys[0], 0, 722, &slot, &sequence));
		/* Duplicate cleanup and backend exit may not charge a retired writer again. */
		cluster_undo_smgr_finish_inventory_header(&writes[0].flush, NULL, NULL, NULL);
		fd_exit_callback(1, fd_exit_arg);
	}
	for (int i = 0; i < 2; i++) {
		patch_frames[i] = NULL;
		UT_ASSERT_EQ(close(fds[i]), 0);
		remove_if_present(paths[i]);
	}
}

UT_TEST(test_slot_patch_publishes_only_the_exact_written_page)
{
	enum { CACHED, DEDICATED, CHECKPOINT, OTHER_SLOT, WRONG_FILE, FAILED_SYNC, LOST_PIN, NO_SEAL };
	ClusterUndoBlock0ResolvedRoot root;
	PGAlignedBlock before, resident, disk;
	TTSlot next, found;
	uint16 count;
	uint64 sequence;
	char path[MAXPGPATH], other_path[MAXPGPATH];

	initialize_inventory_file(&root, path);
	UT_ASSERT(snprintf(other_path, sizeof(other_path), "%s.other", path) < (int)sizeof(other_path));
	next = ((UndoSegmentHeaderData *)original_header.data)->tt_slots[0];
	next.xid = 702;
	for (int scenario = CACHED; scenario <= NO_SEAL; scenario++) {
		ClusterTTInventorySlotFlush patch = { 0 };
		bool publish = scenario == CACHED || scenario == DEDICATED || scenario == CHECKPOINT;
		int sync_before;
		int fd;

		before = original_header;
		if (scenario == NO_SEAL)
			((PageHeader)before.data)->pd_checksum = 0;
		fd = cluster_undo_smgr_header_writer_open(root.intent, 1, 1);
		UT_ASSERT(fd >= 0);
		UT_ASSERT_EQ(pwrite(fd, before.data, BLCKSZ, 0), BLCKSZ);
		if (scenario == WRONG_FILE) {
			UT_ASSERT_EQ(close(fd), 0);
			write_segment_file(other_path, before.data, UNDO_SEGMENT_SIZE_BYTES);
			fd = open(other_path, O_RDWR);
			UT_ASSERT(fd >= 0);
		}
		stage_test_image(&original_header);
		UT_ASSERT(cluster_undo_smgr_read_block(root.intent, 1, 1, 0, disk.data));
		if (scenario == DEDICATED)
			cluster_undo_smgr_fd_cache_reset();
		patch_owners[0].observed_generation = observed_key.generation;
		patch.pin = &patch_owners[0];
		patch_frames[0] = &resident;
		patch.flush.write.expected = observed_key;
		accept_checkpoint_debt = scenario == CHECKPOINT;
		sync_before = fsync_calls;
		observe_header_io = true;
		fsync_fail_on_call = scenario == FAILED_SYNC ? fsync_calls + 1 : 0;
		UT_ASSERT_EQ(cluster_undo_smgr_patch_header(scenario == CACHED ? -1 : fd, root.intent, 1, 1,
													offsetof(UndoSegmentHeaderData, tt_slots),
													(const char *)&next, sizeof(next), &patch),
					 scenario != FAILED_SYNC && scenario != WRONG_FILE);
		accept_checkpoint_debt = false;
		UT_ASSERT_EQ(fsync_calls - sync_before,
					 scenario == CHECKPOINT || scenario == WRONG_FILE ? 0 : 1);
		fsync_fail_on_call = 0;
		observe_header_io = false;
		check_staged_slot(false);
		UT_ASSERT(!cluster_tt_inventory_candidate(&observed_key, 0, 702, &found, &sequence));
		resident = before;
		((UndoSegmentHeaderData *)resident.data)->tt_slots[0] = next;
		UT_ASSERT(cluster_undo_segment_header_seal(resident.data));
		UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(
			memcmp(disk.data, scenario == WRONG_FILE ? before.data : resident.data, BLCKSZ), 0);
		if (scenario == WRONG_FILE)
			check_named_header(path, &before);
		if (scenario == OTHER_SLOT) {
			((UndoSegmentHeaderData *)resident.data)->tt_slots[1].xid = 703;
			UT_ASSERT(cluster_undo_segment_header_seal(resident.data));
		}
		if (scenario == LOST_PIN)
			patch_frames[0] = NULL;
		cluster_undo_smgr_finish_inventory_header(&patch.flush, &root, &observed_key.generation,
												  &resident);
		UT_ASSERT_EQ(cluster_tt_inventory_candidate(&observed_key, 0, 702, &found, &sequence),
					 publish);
		UT_ASSERT_EQ(cluster_tt_inventory_count_staged(&observed_key.scope, 702, &count, &sequence),
					 publish);
		UT_ASSERT_EQ(count, publish ? 1 : 0);
		UT_ASSERT(!cluster_tt_inventory_count_staged(&observed_key.scope, 703, &count, &sequence));
		cluster_undo_smgr_finish_inventory_header(&patch.flush, NULL, NULL, NULL);
		UT_ASSERT_EQ(close(fd), 0);
	}
	cluster_undo_smgr_fd_cache_reset();
	patch_frames[0] = NULL;
	remove_if_present(other_path);
	remove_if_present(path);
}

int
main(void)
{
	char template[] = "/tmp/pgrac-b0pub-XXXXXX";

	UT_ASSERT_NOT_NULL(mkdtemp(template));
	strlcpy(publication_dir, template, sizeof(publication_dir));
	UT_PLAN(84);
	UT_RUN(test_reuse_rejection_preserves_file_and_retires_its_writer);
	UT_RUN(test_cold_install_cannot_inherit_another_namespaces_directory_bit);
	UT_RUN(test_complete_inventory_requires_a_matching_staged_tt40_file);
	UT_RUN(test_complete_inventory_counts_all_names_in_one_directory_at_one_sequence);
	UT_RUN(test_complete_inventory_does_not_combine_directories_or_namespaces);
	UT_RUN(test_local_writer_invalidates_the_missing_record_before_io);
	UT_RUN(test_inventory_absence_requires_a_missing_leaf_in_the_held_directory);
	UT_RUN(test_inventory_absence_rechecks_directory_and_writer_sequence);
	UT_RUN(test_inventory_absence_cannot_replace_an_indexed_segment);
	UT_RUN(test_transaction_slot_redo_invalidates_inventory_only_on_write);
	UT_RUN(test_redo_segment_lifecycle_brackets_file_changes);
	UT_RUN(test_redo_first_touch_rejects_path_change_and_retires_on_error);
	UT_RUN(test_redo_first_touch_invalidates_detached_reads_before_creation);
	UT_RUN(test_redo_first_touch_leaves_concurrent_creator_file_intact);
	UT_RUN(test_provision_owner_holds_inventory_until_resident_install);
	UT_RUN(test_segment_file_writers_invalidate_detached_reads);
	UT_RUN(test_cold_inventory_repairs_an_unverified_staged_file);
	UT_RUN(test_cold_capture_during_file_check_preserves_new_publication);
	UT_RUN(test_cold_inventory_rechecks_the_read_sequence);
	UT_RUN(test_cold_inventory_rechecks_the_owner_and_physical_file);
	UT_RUN(test_directory_observation_survives_another_covered_segments_write);
	UT_RUN(test_same_segment_publish_and_replace_before_file_lookup);
	UT_RUN(test_first_directory_file_fences_older_absence);
	UT_RUN(test_first_cold_file_fences_older_absence);
	UT_RUN(test_late_present_file_orders_unpublished_segment);
	UT_RUN(test_stale_cold_finish_revokes_verified_and_pending_absence);
	UT_RUN(test_rejected_cold_page_retains_the_actual_named_observation);
	UT_RUN(test_stale_finish_preserves_newer_capture_and_rejects_inflight_absence);
	UT_RUN(test_local_fd_limit_and_read_only_owner_check_order_named_presence);
	UT_RUN(test_newer_same_segment_capture_survives_old_publication_attempt);
	UT_RUN(test_late_present_file_fences_missing_scan_of_another_namespace);
	UT_RUN(test_cold_reads_of_unindexed_segments_make_progress);
	UT_RUN(test_cold_read_rejects_directory_or_coverage_change_on_another_segment);
	UT_RUN(test_repeated_directory_conflict_rejects_inflight_coverage);
	UT_RUN(test_repeated_cold_conflict_rejects_inflight_coverage);
	UT_RUN(test_conflict_on_uncovered_staged_page_rejects_inflight_coverage);
	UT_RUN(test_late_directory_file_cannot_revoke_newer_verified_absence);
	UT_RUN(test_late_file_observation_preserves_newer_same_segment_publication);
	UT_RUN(test_other_segment_write_cannot_hide_cold_file_replacement);
	UT_RUN(test_cold_generation_change_invalidates_replaced_inventory_file);
	UT_RUN(test_other_namespace_leaf_conflict_rejects_pending_directory_coverage);
	UT_RUN(test_old_generation_short_file_withholds_indexed_count);
	UT_RUN(test_late_old_inode_stat_preserves_replacement_read);
	UT_RUN(test_cold_retry_reads_the_replacement_segment_file);
	UT_RUN(test_owner_predecessor_file_tracks_the_descriptor_that_supplied_the_page);
	UT_RUN(test_shared_header_io_requires_named_full_segment);
	UT_RUN(test_slot_owner_generation_is_checked_before_any_write);
	UT_RUN(test_slot_writers_finish_in_registration_order);
	UT_RUN(test_unqualified_header_writers_refuse_replaced_cache);
	UT_RUN(test_slot_patch_publishes_only_the_exact_written_page);
	UT_RUN(test_owner_flush_stages_only_the_durable_requalified_file);
	UT_RUN(test_shared_header_writers_invalidate_inventory_at_real_io);
	UT_RUN(test_header_range_writer_preserves_other_slots_under_whole_page_lock);
	UT_RUN(test_torn_header_range_write_remains_corrupt_and_blocks_next_patch);
	UT_RUN(test_published_header_has_whole_page_checksum);
	UT_RUN(test_recovery_file_materializes_absent_without_publishing_header);
	UT_RUN(test_recovery_file_short_tail_and_errors_are_distinct);
	UT_RUN(test_recovery_file_requires_all_durability_barriers_and_preserves_bytes);
	UT_RUN(test_probe_distinguishes_absent_and_preserves_output);
	UT_RUN(test_probe_accepts_only_exact_full_identity);
	UT_RUN(test_probe_classifies_short_or_wrong_identity_as_invalid);
	UT_RUN(test_probe_reports_non_absent_open_failure_as_io_error);
	UT_RUN(test_probe_close_failure_overrides_invalid_size);
	UT_RUN(test_temp_is_same_directory_boot_unique_and_exactly_cleaned);
	UT_RUN(test_cleanup_rejects_final_path);
	UT_RUN(test_startup_cleanup_removes_boot_foreign_temp_and_fsyncs_directory);
	UT_RUN(test_startup_cleanup_refuses_current_boot_temp);
	UT_RUN(test_startup_cleanup_refuses_symlink_with_valid_foreign_name);
	UT_RUN(test_startup_cleanup_refuses_malformed_temp_and_preserves_final);
	UT_RUN(test_startup_cleanup_refuses_truncated_temp_marker);
	UT_RUN(test_startup_cleanup_empty_namespace_preserves_ordinary_final);
	UT_RUN(test_startup_cleanup_propagates_directory_close_failure);
	UT_RUN(test_startup_cleanup_propagates_directory_fsync_failure);
	UT_RUN(test_publish_is_no_replace_and_fsyncs_file_and_parent);
	UT_RUN(test_eexist_loser_never_overwrites_final_and_drops_own_temp);
	UT_RUN(test_eexist_invalid_final_is_never_repaired_or_overwritten);
	UT_RUN(test_eexist_retry_fsyncs_parent_after_prior_parent_fsync_failure);
	UT_RUN(test_temp_write_failure_closes_fd_and_removes_only_owned_temp);
	UT_RUN(test_root_descriptor_mirror_publish_is_exact_and_durable);
	UT_RUN(test_root_descriptor_mirror_eexist_is_validate_only);
	UT_RUN(test_root_descriptor_mirror_reads_exact_retry_candidate);
	UT_RUN(test_root_descriptor_mirror_probe_rejects_short_and_symlink);
	UT_RUN(test_root_descriptor_mirror_probe_rejects_lstat_open_symlink_swap);
	UT_RUN(test_root_descriptor_mirror_write_failure_cleans_owned_temp);
	UT_ASSERT_EQ(rmdir(publication_dir), 0);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

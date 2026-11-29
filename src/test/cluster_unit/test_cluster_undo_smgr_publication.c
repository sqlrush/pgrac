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
#include "cluster/cluster_undo_capacity.h"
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

static char publication_dir[MAXPGPATH];
static bool basic_open_forced_error = false;
static int fsync_calls = 0;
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
bool
cluster_undo_block0_note_unsynced_header(uint32 segment pg_attribute_unused(),
	uint8 owner pg_attribute_unused(), ClusterUndoPathIntent intent pg_attribute_unused())
{
	return false;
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
	fsync_calls++;
	if (fsync_fail_on_call > 0 && fsync_calls == fsync_fail_on_call) {
		errno = EIO;
		return -1;
	}
	return fsync(fd);
}

static ssize_t
test_product_pwrite(int fd, const void *buf, size_t nbytes, off_t offset)
{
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
	if (pwrite_forced_error) {
		errno = EIO;
		return -1;
	}
	return pwrite(fd, buf, pwrite_half ? nbytes / 2 : nbytes, offset);
}

static ssize_t
test_product_pread(int fd, void *buf, size_t nbytes, off_t offset)
{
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

#undef pg_pwrite
#define pg_pwrite test_product_pwrite
#undef pg_pread
#define pg_pread test_product_pread
#define close test_product_close
#include "../../backend/cluster/storage/cluster_undo_smgr.c"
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
	((UndoSegmentHeaderData *)page)->segment_id = 2;
	UT_ASSERT(cluster_undo_segment_header_seal(page));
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
	write_segment_file(path, page.data, BLCKSZ);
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
	write_segment_file(path, page.data, BLCKSZ);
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

static void
make_tt40_publication_page(char page[BLCKSZ])
{
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)page;

	make_page(page, 0xa5);
	header->tt_layout_version = 2;
	header->tt_slot_bytes = 40;
	header->wrap_count = 7;
	((UndoSegmentHeaderData *)page)->wrap_count = 91; /* V2 bitmap, not generation */
	header->tt_slots[0].status = TT_SLOT_ACTIVE;
	header->tt_slots[0].xid = 700;
	header->tt_slots[0].wrap = 3;
	header->tt_slots[0].original_full_xid = (UINT64CONST(2) << 32) | 700;
	header->tt_slots[47].status = TT_SLOT_COMMITTED;
	header->tt_slots[47].xid = 701;
	header->tt_slots[47].wrap = 4;
	header->tt_slots[47].commit_scn = 70;
	header->tt_slots[47].original_full_xid = (UINT64CONST(2) << 32) | 701;
	UT_ASSERT(cluster_undo_segment_header_seal(page));
}

UT_TEST(test_tt40_publish_probe_preserves_complete_identity_and_original_barriers)
{
	PGAlignedBlock page;
	PGAlignedBlock observed;
	char final[MAXPGPATH];
	char temp[MAXPGPATH];

	resolve_final(final);
	make_tt40_publication_page(page.data);
	UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	fsync_calls = 0;
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, page.data), CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED);
	UT_ASSERT_EQ(fsync_calls, 2);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
												  observed.data), CLUSTER_UNDO_SMGR_FINAL_EXACT);
	UT_ASSERT_EQ(fsync_calls, 3);
	UT_ASSERT_EQ(memcmp(page.data, observed.data, BLCKSZ), 0);
	UT_ASSERT_EQ(((UndoSegmentHeaderDataV2 *)observed.data)->wrap_count, 7);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	/* Cleanup is fixture-owned even when the original parent refuses V2. */
	remove_if_present(temp);
	remove_if_present(final);
}

UT_TEST(test_tt40_eexist_keeps_original_winner_including_last_fullxid)
{
	PGAlignedBlock winner;
	PGAlignedBlock loser;
	PGAlignedBlock observed;
	char final[MAXPGPATH];
	char temp[MAXPGPATH];

	resolve_final(final);
	make_tt40_publication_page(winner.data);
	memcpy(loser.data, winner.data, BLCKSZ);
	((UndoSegmentHeaderDataV2 *)loser.data)->tt_slots[47].original_full_xid
		= (UINT64CONST(3) << 32) | 701;
	write_segment_file(final, winner.data, UNDO_SEGMENT_SIZE_BYTES);
	UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
	UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  temp, loser.data), CLUSTER_UNDO_SMGR_PUBLISH_EXISTS);
	UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
													  observed.data), CLUSTER_UNDO_SMGR_FINAL_EXACT);
	UT_ASSERT_EQ(memcmp(winner.data, observed.data, BLCKSZ), 0);
	UT_ASSERT(access(temp, F_OK) != 0 && errno == ENOENT);
	remove_if_present(temp);
	remove_if_present(final);
}

UT_TEST(test_tt40_unknown_or_fullxid_conflict_never_publishes_or_repairs_a_winner)
{
	PGAlignedBlock good;
	PGAlignedBlock bad;
	PGAlignedBlock observed;
	PGAlignedBlock sentinel;
	char final[MAXPGPATH];
	char temp[MAXPGPATH];
	int fd;

	resolve_final(final);
	make_tt40_publication_page(good.data);
	for (unsigned variant = 0; variant < 2; variant++) {
		UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)bad.data;

		memcpy(bad.data, good.data, BLCKSZ);
		if (variant == 0)
			header->tt_layout_version = 3;
		else
			header->tt_slots[47].original_full_xid ^= 1;
		UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
		fsync_calls = 0;
		UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
															  temp, bad.data), CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR);
		UT_ASSERT_EQ(fsync_calls, 0);
		UT_ASSERT(access(final, F_OK) != 0 && errno == ENOENT);
		remove_if_present(temp);
		write_segment_file(final, bad.data, UNDO_SEGMENT_SIZE_BYTES);
		memset(sentinel.data, 0x6d, BLCKSZ);
		memcpy(observed.data, sentinel.data, BLCKSZ);
		UT_ASSERT_EQ(cluster_undo_smgr_probe_segment(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
														  observed.data), CLUSTER_UNDO_SMGR_FINAL_INVALID);
		UT_ASSERT_EQ(memcmp(observed.data, sentinel.data, BLCKSZ), 0);
		UT_ASSERT(cluster_undo_smgr_provision_temp_create(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1, temp));
		UT_ASSERT_EQ(cluster_undo_smgr_provision_temp_publish(CLUSTER_UNDO_PATH_RUNTIME_SHARED, 1, 1,
															  temp, good.data), CLUSTER_UNDO_SMGR_PUBLISH_INVALID);
		fd = open(final, O_RDONLY);
		UT_ASSERT(fd >= 0);
		UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(close(fd), 0);
		UT_ASSERT_EQ(memcmp(observed.data, bad.data, BLCKSZ), 0);
		remove_if_present(temp);
		remove_if_present(final);
	}
}

UT_TEST(test_tt40_whole_header_writer_preserves_full_slot_and_durability)
{
	PGAlignedBlock before, replacement, observed;
	UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)replacement.data;
	char path[MAXPGPATH];
	int fd;

	resolve_final(path);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, before.data));
	((UndoSegmentHeaderDataV2 *)before.data)->wrap_count = 7;
	UT_ASSERT(cluster_undo_segment_header_seal(before.data));
	replacement = before;
	header->tt_slots[7].xid = 700;
	header->tt_slots[7].wrap = 3;
	header->tt_slots[7].status = TT_SLOT_ACTIVE;
	header->tt_slots[7].original_full_xid = (UINT64CONST(2) << 32) | 700;
	header->tt_slots[7].first_undo_block.raw[0] = UINT64CONST(0x800000001);
	header->tt_slots[7].first_undo_block.raw[1] = 7;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	write_segment_file(path, before.data, BLCKSZ);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	header_write_expected = true;
	header_writes = fsync_calls = 0;
	UT_ASSERT(cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, 0, replacement.data, BLCKSZ));
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT_EQ(fsync_calls, 1);
	UT_ASSERT(!header_locked);
	UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(memcmp(observed.data, replacement.data, BLCKSZ), 0);
	UT_ASSERT_EQ(cluster_undo_segment_header_integrity(observed.data), CLUSTER_UNDO_HEADER_VALID);
	header_write_expected = false;
	UT_ASSERT_EQ(close(fd), 0);
	remove_if_present(path);
}

UT_TEST(test_tt40_header_writer_refuses_partial_conversion_or_unknown_framing)
{
	PGAlignedBlock before, replacement, observed;
	char path[MAXPGPATH];
	int fd;

	resolve_final(path);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, before.data));
	UT_ASSERT(cluster_undo_segment_header_seal(before.data));
	for (unsigned fault = 0; fault < 8; fault++) {
		uint32 offset = 0, length = BLCKSZ;
		UndoSegmentHeaderDataV2 *header = (UndoSegmentHeaderDataV2 *)replacement.data;

		replacement = before;
		if (fault == 0) { offset = offsetof(UndoSegmentHeaderData, tt_slots[7]); length = sizeof(TTSlot); }
		else if (fault == 1) header->tt_layout_version = 3;
		else if (fault == 2) header->tt_slot_bytes = 32;
		else if (fault == 3) header->tt_layout_reserved = 1;
		else if (fault == 4) cluster_undo_segment_make_header_bytes(1, 1, replacement.data);
		else if (fault == 5) header->segment_id++;
		else if (fault == 6) header->wrap_count++;
		UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
		if (fault == 7) replacement.data[BLCKSZ - 1] ^= 1;
		write_segment_file(path, before.data, BLCKSZ);
		fd = open(path, O_RDWR);
		UT_ASSERT(fd >= 0);
		header_writes = 0;
		header_write_expected = true;
		UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
			1, 1, offset, replacement.data, length));
		UT_ASSERT_EQ(header_writes, 0);
		UT_ASSERT(!header_locked);
		UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
		UT_ASSERT_EQ(memcmp(observed.data, before.data, BLCKSZ), 0);
		header_write_expected = false;
		UT_ASSERT_EQ(close(fd), 0);
		remove_if_present(path);
	}
}

UT_TEST(test_tt40_torn_header_write_cannot_launder_corrupt_predecessor)
{
	PGAlignedBlock before, replacement, observed;
	char path[MAXPGPATH];
	int fd;

	resolve_final(path);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, before.data));
	UT_ASSERT(cluster_undo_segment_header_seal(before.data));
	replacement = before;
	replacement.data[BLCKSZ - 1] = 1;
	UT_ASSERT(cluster_undo_segment_header_seal(replacement.data));
	write_segment_file(path, before.data, BLCKSZ);
	fd = open(path, O_RDWR);
	UT_ASSERT(fd >= 0);
	header_write_expected = pwrite_half = true;
	header_writes = 0;
	UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, 0, replacement.data, BLCKSZ));
	pwrite_half = false;
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT(!header_locked);
	UT_ASSERT_EQ(pread(fd, observed.data, BLCKSZ, 0), BLCKSZ);
	UT_ASSERT_EQ(cluster_undo_segment_header_integrity(observed.data), CLUSTER_UNDO_HEADER_CORRUPT);
	UT_ASSERT(!cluster_undo_smgr_header_writer_write(fd, CLUSTER_UNDO_PATH_RUNTIME_SHARED,
		1, 1, 0, replacement.data, BLCKSZ));
	UT_ASSERT_EQ(header_writes, 1);
	UT_ASSERT(!header_locked);
	header_write_expected = false;
	UT_ASSERT_EQ(close(fd), 0);
	remove_if_present(path);
}

int
main(void)
{
	char template[] = "/tmp/pgrac-b0pub-XXXXXX";
	char instance_dir[MAXPGPATH];

	UT_ASSERT_NOT_NULL(mkdtemp(template));
	strlcpy(publication_dir, template, sizeof(publication_dir));
	UT_PLAN(38);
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
	UT_RUN(test_tt40_publish_probe_preserves_complete_identity_and_original_barriers);
	UT_RUN(test_tt40_eexist_keeps_original_winner_including_last_fullxid);
	UT_RUN(test_tt40_unknown_or_fullxid_conflict_never_publishes_or_repairs_a_winner);
	UT_RUN(test_tt40_whole_header_writer_preserves_full_slot_and_durability);
	UT_RUN(test_tt40_header_writer_refuses_partial_conversion_or_unknown_framing);
	UT_RUN(test_tt40_torn_header_write_cannot_launder_corrupt_predecessor);
	UT_ASSERT(snprintf(instance_dir, sizeof(instance_dir), "%s/instance_1", publication_dir) < MAXPGPATH);
	UT_ASSERT_EQ(rmdir(instance_dir), 0);
	UT_ASSERT_EQ(rmdir(publication_dir), 0);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

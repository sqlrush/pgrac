/*-------------------------------------------------------------------------
 *
 * test_cluster_space_drop_probe.c
 *    Real POSIX sharedfs + cluster_space_storage read-only drop disk probe.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_space_drop_probe.c
 *
 * NOTES
 *    Links the production cluster_space_drop_probe_disk_state_v4() object
 *    against the production cluster_shared_fs_sharedfs_read_drop_probe()
 *    implementation over real temporary POSIX directories and files.
 *-------------------------------------------------------------------------
 */
int sharedfs_existing_tests_main(void);
#define main sharedfs_existing_tests_main
#include "test_cluster_shared_fs_sharedfs.c"
#undef main
#include "cluster/cluster_space_identity.h"
#include "cluster/cluster_space_storage.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/storage/cluster_smgr.h"
#include "storage/checksum.h"
#include "../../backend/cluster/storage/cluster_shared_fs_sharedfs.c"

static ClusterSpaceIdentity drop_identity;
static char drop_paths[MAX_FORKNUM + 1][MAXPGPATH];
static char drop_directory[MAXPGPATH];

static int
drop_descriptor_count(void)
{
	int fd;
	int count = 0;

	for (fd = 0; fd < 1024; fd++)
		if (fcntl(fd, F_GETFD) >= 0)
			count++;
	return count;
}

static void
write_drop_file(const char *path, const void *bytes, size_t length)
{
	int fd = open(path, O_RDWR | O_CREAT | O_EXCL, 0600);

	if (fd < 0 || (length > 0 && write(fd, bytes, length) != (ssize_t)length) || close(fd) != 0)
		abort();
}

/* Production globals and minimal boundary stubs for cluster_space_storage_product.o. */
bool cluster_enabled = true;
bool cluster_shared_config = true;
int cluster_interconnect_tier = CLUSTER_IC_TIER_1;

static bool probe_recovering = false;
static bool probe_checksums_enabled = true;
static bool probe_wal_ref_ok = true;
static ClusterWalSourceRef probe_wal_ref;
static ClusterSharedFsOps probe_active_ops = { .id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS };
static const ClusterSharedFsOps *probe_ops_ptr = &probe_active_ops;

bool
RecoveryInProgress(void)
{
	return probe_recovering;
}

bool
DataChecksumsEnabled(void)
{
	return probe_checksums_enabled;
}

int
cluster_smgr_which_for(RelFileLocator locator pg_attribute_unused(),
					   BackendId backend pg_attribute_unused())
{
	return 1;
}

bool
cluster_wal_thread_current_v2_ref(ClusterWalSourceRef *out)
{
	if (!probe_wal_ref_ok)
		return false;
	*out = probe_wal_ref;
	return true;
}

bool
cluster_wal_thread_restart_v2_ref(ClusterWalSourceRef *out)
{
	return cluster_wal_thread_current_v2_ref(out);
}

const ClusterSharedFsOps *
cluster_shared_fs_get_active_ops(void)
{
	return probe_ops_ptr;
}

static const uint8 PROBE_INC_A[16] = { 0x31, 0x31, 0x31, 0x31, 0x31, 0x31, 0x31, 0x31,
									   0x31, 0x31, 0x31, 0x31, 0x31, 0x31, 0x31, 0x31 };
static const uint8 PROBE_INC_B[16] = { 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42,
									   0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42, 0x42 };
static const uint8 PROBE_INC_ZERO[16] = { 0 };

static void
probe_init_namespace(const char *tag)
{
	fresh_root(tag);
	cluster_enabled = true;
	cluster_shared_config = true;
	cluster_node_id = 0;
	probe_recovering = false;
	probe_checksums_enabled = true;
	probe_wal_ref_ok = true;
	probe_active_ops.id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS;
	probe_ops_ptr = &probe_active_ops;

	MemSet(&probe_wal_ref, 0, sizeof(probe_wal_ref));
	probe_wal_ref.claim.identity.system_identifier = 71;
	probe_wal_ref.claim.database_incarnation = 13;
	memset(probe_wal_ref.claim.identity.storage_uuid, 0x21, 16);

	MemSet(&drop_identity, 0, sizeof(drop_identity));
	drop_identity.key.system_identifier = 71;
	drop_identity.key.database_incarnation = 13;
	memset(drop_identity.key.storage_uuid, 0x21, 16);
	drop_identity.key.locator = (RelFileLocator){ 1663, 5, 16384 };
	memcpy(drop_identity.incarnation, PROBE_INC_A, 16);
	drop_identity.sequence = 2;
	drop_identity.operation = 8;
	drop_identity.state = CLUSTER_SPACE_IDENTITY_LIVE;

	snprintf(drop_directory, sizeof(drop_directory), "%s/base/5", test_root);
	if (pg_mkdir_p(drop_directory, 0700) != 0)
		abort();
	for (ForkNumber fork = 0; fork <= MAX_FORKNUM; fork++) {
		char *path = cluster_shared_fs_sharedfs_relpath(drop_identity.key.locator, fork);

		snprintf(drop_paths[fork], sizeof(drop_paths[fork]), "%s", path);
		pfree(path);
	}
}

static void
write_space_pair_file(const ClusterSpaceIdentity *identity, bool set_checksum, bool corrupt_bit,
					  size_t write_len)
{
	PGIOAlignedBlock pages[2];
	int fd;

	MemSet(pages, 0, sizeof(pages));
	if (!cluster_space_identity_page_encode(identity, 17, pages[0].data, BLCKSZ))
		abort();
	memcpy(pages[1].data, pages[0].data, BLCKSZ);
	if (set_checksum) {
		((PageHeader)pages[0].data)->pd_checksum = pg_checksum_page(pages[0].data, 0);
		((PageHeader)pages[1].data)->pd_checksum = pg_checksum_page(pages[1].data, 1);
	}
	if (corrupt_bit)
		pages[0].data[BLCKSZ - 1] ^= 0x01;

	unlink(drop_paths[SPACE_FORKNUM]);
	fd = open(drop_paths[SPACE_FORKNUM], O_RDWR | O_CREAT | O_EXCL, 0600);
	if (fd < 0 || (write_len > 0 && write(fd, pages, write_len) != (ssize_t)write_len)
		|| close(fd) != 0)
		abort();
}

/*
 * LIVE(A) -> LIVE_SAME; TOMBSTONED(A) -> TOMBSTONED_SAME;
 * LIVE(B!=A) and TOMBSTONED(B!=A) -> INVALID (never treated as safe);
 * no fd leaks across calls.
 */
UT_TEST(test_probe_space_live_tombstoned_and_incarnation_mismatch)
{
	ClusterSpaceIdentity other_inc;
	int fds_before;

	probe_init_namespace("probe_live_tomb");
	fds_before = drop_descriptor_count();

	/* LIVE(A) with valid checksum -> LIVE_SAME */
	drop_identity.state = CLUSTER_SPACE_IDENTITY_LIVE;
	write_space_pair_file(&drop_identity, true, false, 2 * BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_LIVE_SAME);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* TOMBSTONED(A) with valid checksum -> TOMBSTONED_SAME */
	drop_identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	write_space_pair_file(&drop_identity, true, false, 2 * BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_TOMBSTONED_SAME);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* LIVE(B != A) -> INVALID (reused locator under different incarnation). */
	other_inc = drop_identity;
	other_inc.state = CLUSTER_SPACE_IDENTITY_LIVE;
	memcpy(other_inc.incarnation, PROBE_INC_B, 16);
	write_space_pair_file(&other_inc, true, false, 2 * BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* TOMBSTONED(B != A) -> INVALID. */
	other_inc.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;
	write_space_pair_file(&other_inc, true, false, 2 * BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);
}

/*
 * SPACE == ENOENT requires MAIN to exist as a 0-byte regular file for
 * UNLINKED_EMPTY. Missing MAIN, non-empty MAIN, symlink MAIN, or directory
 * MAIN all return INVALID and never create any file on disk.
 */
UT_TEST(test_probe_space_enoent_strict_main_zero_byte_regular_file)
{
	int fds_before;
	char dummy_target[MAXPGPATH];

	/* 1. SPACE ENOENT + MAIN ENOENT -> INVALID (and neither file created). */
	probe_init_namespace("probe_enoent_both");
	fds_before = drop_descriptor_count();
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT(access(drop_paths[SPACE_FORKNUM], F_OK) != 0 && errno == ENOENT);
	UT_ASSERT(access(drop_paths[MAIN_FORKNUM], F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* 2. SPACE ENOENT + MAIN 0-byte regular file -> UNLINKED_EMPTY. */
	write_drop_file(drop_paths[MAIN_FORKNUM], "", 0);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_UNLINKED_EMPTY);
	UT_ASSERT(access(drop_paths[SPACE_FORKNUM], F_OK) != 0 && errno == ENOENT);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* 3. SPACE ENOENT + MAIN non-empty (1 byte and 8192 bytes) -> INVALID. */
	unlink(drop_paths[MAIN_FORKNUM]);
	write_drop_file(drop_paths[MAIN_FORKNUM], "x", 1);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	unlink(drop_paths[MAIN_FORKNUM]);
	{
		PGAlignedBlock page;

		MemSet(page.data, 0x55, BLCKSZ);
		write_drop_file(drop_paths[MAIN_FORKNUM], page.data, BLCKSZ);
	}
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* 4. SPACE ENOENT + MAIN symlink to 0-byte file -> INVALID (O_NOFOLLOW). */
	unlink(drop_paths[MAIN_FORKNUM]);
	snprintf(dummy_target, sizeof(dummy_target), "%s/zero_target", drop_directory);
	write_drop_file(dummy_target, "", 0);
	UT_ASSERT_EQ(symlink(dummy_target, drop_paths[MAIN_FORKNUM]), 0);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);

	/* 5. SPACE ENOENT + MAIN directory -> INVALID (!S_ISREG). */
	unlink(drop_paths[MAIN_FORKNUM]);
	UT_ASSERT_EQ(mkdir(drop_paths[MAIN_FORKNUM], 0700), 0);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);
}

/*
 * Checksum verification, short/zero SPACE file, symlink SPACE file, namespace
 * mismatch, non-sharedfs backend, recovery, and zero expected incarnation all
 * fail closed as INVALID.
 */
UT_TEST(test_probe_checksum_short_file_namespace_and_precondition_guards)
{
	int fds_before;
	char dummy_target[MAXPGPATH];

	probe_init_namespace("probe_guards");
	fds_before = drop_descriptor_count();
	drop_identity.state = CLUSTER_SPACE_IDENTITY_TOMBSTONED;

	/* 1. Corrupt checksum fails when DataChecksumsEnabled() is true. */
	write_space_pair_file(&drop_identity, true, true, 2 * BLCKSZ);
	probe_checksums_enabled = true;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);

	/* 2. Short (1-block) and 0-byte SPACE files fail closed. */
	write_space_pair_file(&drop_identity, true, false, BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	write_space_pair_file(&drop_identity, true, false, 0);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);

	/* 3. Symlink SPACE file fails closed (O_NOFOLLOW). */
	unlink(drop_paths[SPACE_FORKNUM]);
	snprintf(dummy_target, sizeof(dummy_target), "%s/space_target", drop_directory);
	{
		PGIOAlignedBlock pages[2];

		MemSet(pages, 0, sizeof(pages));
		UT_ASSERT(cluster_space_identity_page_encode(&drop_identity, 17, pages[0].data, BLCKSZ));
		((PageHeader)pages[0].data)->pd_checksum = pg_checksum_page(pages[0].data, 0);
		memcpy(pages[1].data, pages[0].data, BLCKSZ);
		write_drop_file(dummy_target, pages, 2 * BLCKSZ);
	}
	UT_ASSERT_EQ(symlink(dummy_target, drop_paths[SPACE_FORKNUM]), 0);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);

	/* Restore valid TOMBSTONED(A) file and test namespace + precondition guards. */
	write_space_pair_file(&drop_identity, true, false, 2 * BLCKSZ);
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_TOMBSTONED_SAME);

	/* Zero expected incarnation -> INVALID. */
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_ZERO),
				 CLUSTER_SPACE_DROP_DISK_INVALID);

	/* Namespace 4-tuple mismatches -> INVALID. */
	probe_wal_ref.claim.identity.system_identifier ^= 1;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	probe_wal_ref.claim.identity.system_identifier ^= 1;

	probe_wal_ref.claim.database_incarnation ^= 1;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	probe_wal_ref.claim.database_incarnation ^= 1;

	probe_wal_ref.claim.identity.storage_uuid[0] ^= 1;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	probe_wal_ref.claim.identity.storage_uuid[0] ^= 1;

	/* Recovery or non-cluster_fs backend -> INVALID. */
	probe_recovering = true;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	probe_recovering = false;

	probe_active_ops.id = CLUSTER_SHARED_FS_BACKEND_BLOCK_DEVICE;
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_INVALID);
	probe_active_ops.id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS;

	/* Final sanity check: still TOMBSTONED_SAME, zero fd leak. */
	UT_ASSERT_EQ(cluster_space_drop_probe_disk_state_v4(drop_identity.key.locator, PROBE_INC_A),
				 CLUSTER_SPACE_DROP_DISK_TOMBSTONED_SAME);
	UT_ASSERT_EQ(drop_descriptor_count(), fds_before);
}

int
main(void)
{
	UT_PLAN(3);
	UT_RUN(test_probe_space_live_tombstoned_and_incarnation_mismatch);
	UT_RUN(test_probe_space_enoent_strict_main_zero_byte_regular_file);
	UT_RUN(test_probe_checksum_short_file_namespace_and_precondition_guards);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

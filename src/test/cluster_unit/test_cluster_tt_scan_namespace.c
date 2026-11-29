/* Drive the cold reader and both by-xid scans through real file operations.
 * Only the selected table, root provider and the instant of rename are supplied. */
#include "postgres.h"
#include <unistd.h>

#include "access/xlogutils.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_undo_gcs.h"
#include "cluster/cluster_undo_recovery.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "cluster/storage/cluster_undo_block0.h"

static unsigned file_reads;
static const char *swap_from, *swap_to;
static ssize_t
namespace_pread(int fd, void *buf, size_t size, off_t offset)
{
	ssize_t		n = pread(fd, buf, size, offset);

	file_reads++;
	if (swap_from != NULL) {
		if (rename(swap_from, swap_to) != 0)
			abort();
		swap_from = NULL;
	}
	return n;
}

#define pread namespace_pread
#define UNDO_NATIVE_TT_READ_MAIN native_tt_read_fixture_main
int native_tt_read_fixture_main(void);
#include "test_cluster_undo_native_tt_read.c"
#undef pread

int errhint(const char *fmt, ...) { return 0; }
bool InRecovery;
char *DataDir;
bool cluster_undo_gcs_coherence;
static bool refuse_resolution, revoke_on_recheck;
static unsigned owner_lookups;
static const PGAlignedBlock *publish_on_lookup;

/* Model the original table's complete AVAILABLE and RESERVED vectors. */
static ClusterControlNativeInventoryV2 table_copy;
static ClusterRecoveryFileReservationV1 reservation;
static uint64 reserved_segment;
static bool table_busy, copy_live;
static uint64 table_generation = 41, startup_generation = 1;
static bool advance_table, advance_startup, stale_copy;
static unsigned table_copies;

bool
cluster_control_native_files_info_v2(ClusterControlNativeTableInfoV2 *out)
{
	memset(out, 0, sizeof(*out));
	out->mode = selected_mode;
	out->table_generation = table_generation;
	out->startup_generation = startup_generation;
	return selected_mode != CLUSTER_NATIVE_FILES_UNKNOWN_V2;
}

ClusterControlNativeResultV2
cluster_control_native_files_inventory_v2(Size budget, ClusterControlNativeInventoryV2 **out)
{
	UT_ASSERT_EQ(budget, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2);
	UT_ASSERT(*out == NULL && !copy_live && selected_borrows == 0);
	table_copies++;
	if (table_busy || selected_mode != CLUSTER_NATIVE_FILES_MANAGED_V2)
		return CLUSTER_NATIVE_FILES_BUSY_V2;
	if (advance_table)
		table_generation++;
	if (advance_startup)
		startup_generation++;
	memset(&table_copy, 0, sizeof(table_copy));
	cluster_control_native_files_info_v2(&table_copy.info);
	table_copy.info.count = selected_missing ? 0 : 1;
	table_copy.files = &selected;
	reservation.expected = selected;
	if (reserved_segment) {
		reservation.expected.object_id = reserved_segment;
		reservation.expected.origin = (reserved_segment - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE;
		reservation.state = CLUSTER_RECOVERY_FILE_RESERVED_V1;
	}
	table_copy.info.reservation_count = reserved_segment ? 1 : 0;
	table_copy.reservations = &reservation;
	copy_live = true;
	*out = &table_copy;
	return CLUSTER_NATIVE_FILES_OK_V2;
}

bool
cluster_control_native_files_inventory_current_v2(const ClusterControlNativeInventoryV2 *saved)
{
	UT_ASSERT(copy_live && saved == &table_copy);
	return !stale_copy && saved->info.table_generation == table_generation
		&& saved->info.startup_generation == startup_generation;
}

void
cluster_control_native_inventory_destroy_v2(ClusterControlNativeInventoryV2 **saved)
{
	UT_ASSERT(copy_live && *saved == &table_copy);
	copy_live = false;
	*saved = NULL;
}

ClusterConf *ClusterConfShmem;
bool cluster_undo_path_uses_shared_root(ClusterUndoPathIntent intent, bool peers, bool coherence)
{ return true; }
ClusterUndoPathIntent cluster_undo_recovery_intent_for_owner(uint8 owner)
{ return CLUSTER_UNDO_PATH_RUNTIME_SHARED; }
int cluster_undo_recovery_path_resolve_v1(uint8 owner, uint32 seg, char *path, size_t size)
{ abort(); }
int cluster_shared_fs_undo_path_resolve(uint8 owner, uint32 seg, char *path, size_t size)
{
	if (refuse_resolution || (revoke_on_recheck && seg == 1 && ++owner_lookups % 2 == 0)) {
		errno = ENOENT; /* A failed selector cannot certify a missing file. */
		return -1;
	}
	if (cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RUNTIME_SHARED, owner, seg, path, size) != 0)
		return -1;
	if (publish_on_lookup != NULL && seg == 1) {
		write_segment_file(path, publish_on_lookup->data, BLCKSZ);
		publish_on_lookup = NULL;
	}
	return 0;
}
void cluster_tt_durable_count_by_xid_scan(void) {}
void cluster_tt_durable_io_wait_start(void) {}
void cluster_tt_durable_io_wait_end(void) {}

static void
commit_first_slot(PGAlignedBlock *page)
{
	TTSlotV2 *slot = &((UndoSegmentHeaderDataV2 *)page->data)->tt_slots[0];

	slot->status = TT_SLOT_COMMITTED;
	slot->xid = 700;
	slot->original_full_xid = (UINT64CONST(2) << 32) | 700;
	slot->commit_scn = 80;
	UT_ASSERT(cluster_undo_segment_header_seal(page->data));
}

UT_TEST(cold_read_rejects_a_replaced_name_before_or_during_the_single_pread)
{
	for (int during = 0; during < 2; during++) {
		ClusterControlFileKeyV2 key = { .kind = CLUSTER_RECOVERY_FILE_UNDO_V2, .object_id = 1 };
		ClusterControlNativeFileBorrowV2 borrow = {0};
		ClusterUndoBlock0Generation generation = { .known = true, .value = 0 };
		PGAlignedBlock saved, page, output;
		char path[MAXPGPATH], other[MAXPGPATH];

		reset_selected(&page, path);
		UT_ASSERT(cluster_control_native_file_acquire_v2(&key, &borrow));
		file_reads = 0;
		UT_ASSERT(cluster_tt_durable_read_cold_header(&borrow, &generation, &output));
		UT_ASSERT_EQ(file_reads, 1);
		commit_first_slot(&page);
		UT_ASSERT(snprintf(other, sizeof(other), "%s/new", publication_dir) < sizeof(other));
		write_segment_file(other, page.data, BLCKSZ);
		if (during) {
			swap_from = other;
			swap_to = path;
		} else
			UT_ASSERT_EQ(rename(other, path), 0);
		memset(saved.data, 0xa5, BLCKSZ);
		output = saved;
		file_reads = 0;
		UT_ASSERT(!cluster_tt_durable_read_cold_header(&borrow, &generation, &output));
		UT_ASSERT_EQ(memcmp(output.data, saved.data, BLCKSZ), 0);
		UT_ASSERT_EQ(file_reads, during ? 1 : 0);
		UT_ASSERT(swap_from == NULL);
		file_reads = 0;
		UT_ASSERT(cluster_tt_durable_read_cold_header(&borrow, &generation, &output));
		UT_ASSERT_EQ(memcmp(output.data, page.data, BLCKSZ), 0);
		UT_ASSERT_EQ(file_reads, 1);
		UT_ASSERT(cluster_control_native_file_release_v2(&borrow));
		finish_selected(path);
	}
}

static void
check_scan(bool complete)
{
	SCN scn = 77;
	uint16 segment = 11, slot = 12, wrap = 13;
	uint8 status = 14;

	UT_ASSERT_EQ(cluster_tt_slot_durable_resolve_by_xid_origin(0, 700, CLUSTER_TT_WRAP_ANY,
				 &scn, &segment, &slot, &wrap), complete ? CLUSTER_TT_DURABLE_RECYCLED_ZERO_MATCH
														: CLUSTER_TT_DURABLE_SCAN_UNAVAILABLE);
	UT_ASSERT_EQ(scn, InvalidScn);
	UT_ASSERT_EQ(cluster_tt_slot_durable_locate_any_by_xid_origin(0, 700, &segment, &slot,
				 &wrap, &status), complete ? CLUSTER_TT_DURABLE_LOCATE_MISSING
										   : CLUSTER_TT_DURABLE_LOCATE_SCAN_UNAVAILABLE);
	UT_ASSERT_EQ(segment, 11);
	UT_ASSERT_EQ(slot, 12);
	UT_ASSERT_EQ(wrap, 13);
	UT_ASSERT_EQ(status, 14);
}

UT_TEST(registered_committed_segment_lost_on_disk_makes_both_scans_unavailable)
{
	char path[MAXPGPATH];
	PGAlignedBlock page;
	SCN scn = InvalidScn;
	uint16 segment = 0, slot = 3;
	uint8 state = 0;

	reset_selected(&page, path);
	commit_first_slot(&page);
	remove_if_present(path);
	write_segment_file(path, page.data, BLCKSZ);
	UT_ASSERT_EQ(cluster_tt_slot_durable_resolve_by_xid_origin(0, 700, CLUSTER_TT_WRAP_ANY,
				 &scn, &segment, &slot, NULL), CLUSTER_TT_DURABLE_RESOLVED_SCN);
	UT_ASSERT_EQ(scn, 80);
	UT_ASSERT_EQ(cluster_tt_slot_durable_locate_any_by_xid_origin(0, 700, &segment,
				 &slot, NULL, &state), CLUSTER_TT_DURABLE_LOCATE_FOUND);
	UT_ASSERT_EQ(segment, 1);
	UT_ASSERT_EQ(slot, 0);
	UT_ASSERT_EQ(state, TT_SLOT_COMMITTED);
	UT_ASSERT_EQ(unlink(path), 0);
	check_scan(false);
	finish_selected(path);
}

UT_TEST(only_a_missing_leaf_in_the_selected_directory_completes_both_scans)
{
	char path[MAXPGPATH], saved_dir[MAXPGPATH];
	PGAlignedBlock page;

	reset_selected(&page, path);
	remove_if_present(path);
	selected_missing = true; /* No registered row and no leaf. */
	check_scan(true);
	refuse_resolution = true;
	check_scan(false);
	refuse_resolution = false;
	revoke_on_recheck = true;
	check_scan(false);
	revoke_on_recheck = false;
	strlcpy(saved_dir, publication_dir, sizeof(saved_dir));
	strlcat(publication_dir, "/missing-owner", sizeof(publication_dir));
	check_scan(false);
	strlcpy(publication_dir, saved_dir, sizeof(publication_dir));
	UT_ASSERT_EQ(symlink("absent-target", path), 0);
	check_scan(false);
	remove_if_present(path);
	selected_missing = false;
	commit_first_slot(&page);
	write_segment_file(path, page.data, BLCKSZ);
	/* Also exercise refusal under privileged test runners. */
	basic_open_forced_error = true;
	check_scan(false);
	basic_open_forced_error = false;
	/* Real directory search denial with a registered segment still present. */
	if (geteuid() != 0) {
		UT_ASSERT_EQ(chmod(publication_dir, 0), 0);
		check_scan(false);
		UT_ASSERT_EQ(chmod(publication_dir, 0700), 0);
	}
	finish_selected(path);
}

UT_TEST(incomplete_or_changed_table_cannot_certify_missing_leaves)
{
	char path[MAXPGPATH];
	PGAlignedBlock page;

	reset_selected(&page, path);
	remove_if_present(path);
	selected_missing = true;
	table_copies = 0;
	reserved_segment = selected.object_id;
	check_scan(false);
	reserved_segment = 0;
	table_busy = true;
	check_scan(false);
	table_busy = false;
	advance_table = true;
	check_scan(false);
	advance_table = false;
	advance_startup = true;
	check_scan(false);
	advance_startup = false;
	stale_copy = true;
	check_scan(false);
	stale_copy = false;
	check_scan(true);
	UT_ASSERT_EQ(table_copies, 12);
	UT_ASSERT(!copy_live);
	selected_mode = CLUSTER_NATIVE_FILES_UNKNOWN_V2;
	check_scan(false);
	selected_mode = CLUSTER_NATIVE_FILES_CREATION_V2;
	check_scan(false);
	finish_selected(path);
}

UT_TEST(missing_last_segment_invalidates_a_match_in_the_first_segment)
{
	char path[MAXPGPATH];
	PGAlignedBlock page;
	SCN scn = InvalidScn;

	reset_selected(&page, path);
	commit_first_slot(&page);
	remove_if_present(path);
	write_segment_file(path, page.data, BLCKSZ);
	reserved_segment = CLUSTER_UNDO_SEGS_PER_INSTANCE;
	check_scan(false);
	reserved_segment = CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	UT_ASSERT_EQ(cluster_tt_slot_durable_resolve_by_xid_origin(0, 700, CLUSTER_TT_WRAP_ANY,
				 &scn, NULL, NULL, NULL), CLUSTER_TT_DURABLE_RESOLVED_SCN);
	UT_ASSERT_EQ(scn, 80);
	UT_ASSERT_EQ(cluster_tt_slot_durable_locate_any_by_xid_origin(0, 700, NULL, NULL,
				 NULL, NULL), CLUSTER_TT_DURABLE_LOCATE_FOUND);
	reserved_segment = 0;
	finish_selected(path);
}

UT_TEST(segment_first_published_during_probe_is_read_by_both_scans)
{
	for (int locate = 0; locate < 2; locate++) {
		char path[MAXPGPATH];
		PGAlignedBlock page;
		SCN scn = InvalidScn;
		uint16 segment = 0, offset = 3;

		reset_selected(&page, path);
		remove_if_present(path);
		commit_first_slot(&page);
		publish_on_lookup = &page;
		file_reads = 0;
		if (locate) {
			UT_ASSERT_EQ(cluster_tt_slot_durable_locate_any_by_xid_origin(0, 700, &segment,
						 &offset, NULL, NULL), CLUSTER_TT_DURABLE_LOCATE_FOUND);
		} else {
			UT_ASSERT_EQ(cluster_tt_slot_durable_resolve_by_xid_origin(0, 700, CLUSTER_TT_WRAP_ANY,
						 &scn, &segment, &offset, NULL), CLUSTER_TT_DURABLE_RESOLVED_SCN);
			UT_ASSERT_EQ(scn, 80);
		}
		UT_ASSERT_EQ(segment, 1);
		UT_ASSERT_EQ(offset, 0);
		UT_ASSERT(publish_on_lookup == NULL);
		UT_ASSERT_EQ(selected_acquires, CLUSTER_UNDO_SEGS_PER_INSTANCE + 1);
		UT_ASSERT_EQ(file_reads, 1);
		finish_selected(path);
	}
}

int
main(void)
{
	char dir[] = "/tmp/pgrac-tt-namespace-XXXXXX";

	if (!mkdtemp(dir))
		return 1;
	strlcpy(publication_dir, dir, sizeof(publication_dir));
	UT_PLAN(6);
	UT_RUN(cold_read_rejects_a_replaced_name_before_or_during_the_single_pread);
	UT_RUN(registered_committed_segment_lost_on_disk_makes_both_scans_unavailable);
	UT_RUN(only_a_missing_leaf_in_the_selected_directory_completes_both_scans);
	UT_RUN(incomplete_or_changed_table_cannot_certify_missing_leaves);
	UT_RUN(missing_last_segment_invalidates_a_match_in_the_first_segment);
	UT_RUN(segment_first_published_during_probe_is_read_by_both_scans);
	if (rmdir(dir) != 0) {
		perror("remove test directory");
		return 1;
	}
	UT_DONE();
	return ut_failed_count != 0;
}

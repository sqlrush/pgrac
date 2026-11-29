/* A cold TT observation reads one private page. Drive the production reader
 * with a scheduled file-table borrow and actual full/short preads. */
#include "postgres.h"
#include <unistd.h>
#include "access/clog_file.h"
#include "access/xlogutils.h"
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/cluster_undo_smgr.h"
#include "cluster/storage/cluster_undo_block0.h"
#include "unit_test.h"

UT_DEFINE_GLOBALS();

bool cluster_enabled;
bool InRecovery;
int cluster_node_id;
static ClusterControlNativeFileBorrowV2 selected;
static ClusterControlNativeModeV2 mode;
static ClusterUndoBlock0Generation generation;
static PGAlignedBlock image, output, sentinel;
static FILE *backing;
static unsigned reads, checks;
static bool current, retire_during_read;

void
ExceptionalCondition(const char *condition, const char *file, int line)
{
	fprintf(stderr, "%s at %s:%d\n", condition, file, line);
	abort();
}

ClusterControlNativeModeV2
cluster_control_native_files_mode_v2(void)
{
	return mode;
}

bool
cluster_control_native_file_current_v2(const ClusterControlNativeFileBorrowV2 *borrow)
{
	checks++;
	return borrow == &selected && current;
}

bool
cluster_undo_smgr_read_block(ClusterUndoPathIntent intent, uint32 segment_id,
							 uint8 owner, uint32 block_no, char *buf)
{
	reads++;
	UT_ASSERT_EQ(intent, CLUSTER_UNDO_PATH_RUNTIME_SHARED);
	UT_ASSERT_EQ(segment_id, selected.expected.object_id);
	UT_ASSERT_EQ(owner, selected.expected.origin + 1);
	UT_ASSERT_EQ(block_no, 0);
	if (retire_during_read)
		current = false;
	return pread(fileno(backing), buf, BLCKSZ, 0) == BLCKSZ;
}

static void
reset_case(void)
{
	UndoSegmentHeaderDataV2 *h = (UndoSegmentHeaderDataV2 *)image.data;

	cluster_enabled = true;
	cluster_node_id = 0;
	InRecovery = false;
	mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
	current = true;
	retire_during_read = false;
	reads = checks = 0;
	selected.expected = (ClusterRecoveryFileIdentityV2){
		.kind = CLUSTER_RECOVERY_FILE_UNDO_V2, .format_id = CLUSTER_RECOVERY_FORMAT_ID_V2,
		.format_version = CLUSTER_RECOVERY_FORMAT_VERSION_V2,
		.system_identifier = 123, .database_incarnation = 456, .storage_uuid = {1},
		.redo_branch_uuid = {2}, .redo_branch_generation = 3, .redo_timeline = 1,
		.object_id = 1, .registration_generation = 4, .creation_generation = 5
	};
	generation = (ClusterUndoBlock0Generation){ .known = true, .value = 0 };
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, image.data));
	h->tt_slots[47].status = TT_SLOT_COMMITTED;
	h->tt_slots[47].xid = 100;
	h->tt_slots[47].original_full_xid = (UINT64CONST(7) << 32) + 100;
	h->tt_slots[47].commit_scn = 77;
	UT_ASSERT(cluster_tt_file_reference_prepare_v2(image.data, BLCKSZ, &selected.expected));
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	memset(sentinel.data, 0xa5, BLCKSZ);
	output = sentinel;
}

static void
store_image(Size size)
{
	UT_ASSERT_EQ(ftruncate(fileno(backing), 0), 0);
	UT_ASSERT_EQ(pwrite(fileno(backing), image.data, size, 0), size);
}

UT_TEST(exact_file_and_segment_generation_return_one_complete_image)
{
	reset_case();
	store_image(BLCKSZ);
	UT_ASSERT(cluster_tt_durable_read_cold_header(&selected, &generation, &output));
	UT_ASSERT_EQ(reads, 1);
	UT_ASSERT(checks >= 2);
	UT_ASSERT_EQ(memcmp(output.data, image.data, BLCKSZ), 0);

	reset_case();
	cluster_node_id = selected.expected.origin = 1;
	selected.expected.object_id = 257;
	generation.value = 5;
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(257, 2, image.data));
	((UndoSegmentHeaderDataV2 *)image.data)->wrap_count = generation.value;
	UT_ASSERT(cluster_tt_file_reference_prepare_v2(image.data, BLCKSZ, &selected.expected));
	UT_ASSERT(cluster_undo_segment_header_seal(image.data));
	store_image(BLCKSZ);
	UT_ASSERT(cluster_tt_durable_read_cold_header(&selected, &generation, &output));
	UT_ASSERT_EQ(reads, 1);
	UT_ASSERT_EQ(memcmp(output.data, image.data, BLCKSZ), 0);
}

UT_TEST(ineligible_requests_never_start_a_read)
{
	for (int cut = 0; cut < 15; cut++) {
		ClusterControlNativeFileBorrowV2 copy;
		const ClusterControlNativeFileBorrowV2 *borrow = &selected;
		reset_case();
		store_image(BLCKSZ);
		switch (cut) {
		case 0: cluster_enabled = false; break;
		case 1: InRecovery = true; break;
		case 2: mode = CLUSTER_NATIVE_FILES_CREATION_V2; break;
		case 3: mode = CLUSTER_NATIVE_FILES_UNKNOWN_V2; break;
		case 4: cluster_node_id = 1; break;
		case 5: generation.known = false; break;
		case 6: selected.expected.object_id = 257; break;
		case 7: selected.expected.object_id = UINT64CONST(0x100000001); break;
		case 8: selected.expected.kind = CLUSTER_RECOVERY_FILE_CLOG_V2; break;
		case 9: current = false; break;
		case 10: copy = selected; borrow = &copy; break;
		case 11: borrow = NULL; break;
		case 12: selected.expected.database_oid = 1; break;
		case 13: selected.expected.tablespace_oid = 1; break;
		case 14:
			generation.value = UINT32_MAX;
			((UndoSegmentHeaderDataV2 *)image.data)->wrap_count = generation.value;
			UT_ASSERT(cluster_undo_segment_header_seal(image.data));
			store_image(BLCKSZ);
			break;
		}
		UT_ASSERT(!cluster_tt_durable_read_cold_header(borrow, &generation, &output));
		UT_ASSERT_EQ(reads, 0);
		UT_ASSERT_EQ(memcmp(output.data, sentinel.data, BLCKSZ), 0);
	}
}

UT_TEST(failed_or_stale_observation_leaves_the_entire_output_untouched)
{
	for (int cut = 0; cut < 11; cut++) {
		UndoSegmentHeaderDataV2 *h = (UndoSegmentHeaderDataV2 *)image.data;
		Size size = BLCKSZ;

		reset_case();
		switch (cut) {
		case 0: size--; break;
		case 1: size = 0; break;
		case 2: image.data[BLCKSZ - 1] ^= 1; break;
		case 3: h->pd_checksum = 0; break;
		case 4: generation.value = 1; break;
		case 5: selected.expected.creation_generation++; break;
		case 6: selected.expected.storage_uuid[7] ^= 1; break;
		case 7: retire_during_read = true; break;
		case 8: h->tt_slots[47].original_full_xid++; break;
		case 9: h->tt_slots[0].original_full_xid = 1; break;
		case 10: cluster_undo_segment_make_header_bytes(1, 1, image.data); break;
		}
		if (cut >= 8)
			UT_ASSERT(cluster_undo_segment_header_seal(image.data));
		store_image(size);
		UT_ASSERT(!cluster_tt_durable_read_cold_header(&selected, &generation, &output));
		UT_ASSERT_EQ(reads, 1);
		UT_ASSERT_EQ(memcmp(output.data, sentinel.data, BLCKSZ), 0);
	}
}

int
main(void)
{
	backing = tmpfile();
	if (backing == NULL)
		return 1;
	UT_PLAN(3);
	UT_RUN(exact_file_and_segment_generation_return_one_complete_image);
	UT_RUN(ineligible_requests_never_start_a_read);
	UT_RUN(failed_or_stale_observation_leaves_the_entire_output_untouched);
	UT_DONE();
	fclose(backing);
	return ut_failed_count != 0;
}

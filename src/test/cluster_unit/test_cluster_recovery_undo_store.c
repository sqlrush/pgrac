/* Actual namespace/segment files through the original TT/UBA graph readers.
 * Author: SqlRush <sqlrush@gmail.com>
 * Copyright (c) 2026, pgrac contributors. */
int namespace_fixture_main(void);
#define main namespace_fixture_main
#include "test_cluster_recovery_namespace.c"
#undef main
#include "test_cluster_recovery_crypto_boundary.h"
#include "cluster/cluster_recovery_undo_store.h"
#include "cluster/cluster_recovery_page_census.h"
#include "access/htup_details.h"
#include "../../common/cluster_undo_segment_init.c"
#include "../../backend/cluster/cluster_uba.c"
#include "test_cluster_heap_small_scn.inc"
#include "../../backend/cluster/cluster_recovery_undo_scan.c"
#include "../../backend/cluster/cluster_recovery_reference_graph.c"
#define pread namespace_test_pread
#include "../../backend/cluster/cluster_recovery_root_set.c"
#undef pread
#include "../../backend/cluster/cluster_recovery_undo_store.c"
#include "../../backend/cluster/cluster_recovery_relation_scan.c"
#include "../../backend/cluster/cluster_recovery_heap_scan.c"
#include "../../backend/cluster/cluster_recovery_page_history.c"
#include "../../backend/cluster/cluster_recovery_page_census.c"
#include "../../backend/cluster/cluster_recovery_relation_census.c"
#include "../../backend/cluster/cluster_recovery_page_roots.c"

static const uint8 store_uuid[16] = { 9, 3, 7 };

static ClusterRecoveryTxnKey
store_key(void)
{
	ClusterRecoveryTxnKey key = { 0 };

	key.system_identifier = 817;
	key.database_incarnation = 91;
	key.origin_node_id = 1;
	key.segment_id = 257;
	key.segment_generation = 0;
	key.slot_offset = 6;
	key.slot_wrap = 1;
	key.xid = 4195136;
	return key;
}

static void
store_record(char page[BLCKSZ], uint32 relation, UBA previous)
{
	UndoBlockHeader block = { 0 };
	UndoSlotDirEntry directory = { 0 };
	UndoRecordHeader header = { 0 };
	UndoInsertPayload payload = { 32, 0 };
	ClusterRecoveryTxnKey key = store_key();

	memset(page, 0, BLCKSZ);
	block.magic = PGRAC_UNDO_BLOCK_MAGIC;
	block.block_version = UNDO_BLOCK_VERSION_1;
	block.slot_count = 1;
	block.free_offset = sizeof(block) + sizeof(header) + sizeof(payload);
	header.record_type = UNDO_RECORD_INSERT;
	header.flags = UBA_is_invalid(previous) ? UNDO_REC_FLAG_FIRST_IN_TX : 0;
	header.payload_length = sizeof(payload);
	header.xid = key.xid;
	header.origin_node_id = key.origin_node_id;
	header.tt_slot_segment_id = key.segment_id;
	header.tt_slot_id = key.slot_offset + 1;
	header.tt_wrap_plus1 = key.slot_wrap + 1;
	header.prev_uba = previous;
	header.write_scn = 3;
	header.target_locator = (RelFileLocator){ 1663, 5, relation };
	header.target_fork = MAIN_FORKNUM;
	header.target_block = 0;
	header.target_offset = 1;
	directory.record_offset = sizeof(block);
	directory.record_length = sizeof(header) + sizeof(payload);
	directory.record_type = header.record_type;
	directory.flags = header.flags;
	memcpy(page, &block, sizeof(block));
	memcpy(page + sizeof(block), &header, sizeof(header));
	memcpy(page + sizeof(block) + sizeof(header), &payload, sizeof(payload));
	memcpy(page + UNDO_SLOT_DIR_OFFSET(0), &directory, sizeof(directory));
}

static void
store_file(int fd, uint32 segment, uint32 generation, UBA head, uint32 relation, UBA previous)
{
	UndoSegmentHeaderData header;
	ClusterRecoveryTxnKey key = store_key();
	char page[BLCKSZ], path[96];
	int file;

	cluster_undo_segment_make_header_bytes(segment, 2, (char *)&header);
	header.wrap_count = generation;
	if (!UBA_is_invalid(head)) {
		TTSlot *slot = &header.tt_slots[key.slot_offset];

		slot->xid = key.xid;
		slot->wrap = key.slot_wrap;
		slot->status = TT_SLOT_COMMITTED;
		slot->commit_scn = 100;
		slot->flags = TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
		slot->first_undo_block = head;
	}
	/* An unreferenced raw terminal is still an inventory item. */
	header.tt_slots[47].status = TT_SLOT_RECYCLABLE;
	header.tt_slots[47].xid = 4195144;
	header.tt_slots[47].commit_scn = InvalidScn;
	store_record(page, relation, previous);
	snprintf(path, sizeof(path), "pg_undo/instance_1/seg_%u.dat", segment);
	file = openat(fd, path, O_CREAT | O_EXCL | O_WRONLY, 0600);
	if (file < 0 || write(file, &header, BLCKSZ) != BLCKSZ || write(file, page, BLCKSZ) != BLCKSZ
		|| close(file) != 0)
		abort();
}

static int
store_files(void)
{
	int fd = new_root();
	UBA first = uba_encode(257, 1, 6, 0), last = uba_encode(258, 1, 6, 0);

	UT_ASSERT_EQ(mkdirat(fd, "pg_undo", 0700), 0);
	UT_ASSERT_EQ(mkdirat(fd, "pg_undo/instance_1", 0700), 0);
	store_file(fd, 257, 0, last, 16385, (UBA){ { 0, 0 } });
	store_file(fd, 258, 7, (UBA){ { 0, 0 } }, 16388, first);
	return fd;
}

static ClusterRecoveryRootSet *
store_roots(int fd)
{
	ClusterRecoveryRootSet *roots = NULL;
	ClusterRecoveryRootsEvent event;
	ClusterRecoveryRootsResult result;

	result = cluster_recovery_root_set_begin(fd, 817, 91, store_uuid, 1024 * 1024, &roots);
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_ROOTS_MORE);
	for (unsigned i = 0; roots != NULL && i < 1000; i++) {
		result = cluster_recovery_root_set_step(roots, &event);
		if (result >= CLUSTER_RECOVERY_ROOTS_OBSERVED)
			break;
	}
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_ROOTS_OBSERVED);
	return roots;
}

static ClusterRecoveryUndoStore *
open_store(ClusterRecoveryRootSet *roots)
{
	ClusterRecoveryUndoStore *store = NULL;

	UT_ASSERT_EQ(cluster_recovery_undo_store_begin(roots, 1024 * 1024, &store),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	return store;
}

static void
assert_store_begin_is_bounded(ClusterRecoveryRootSet *roots)
{
	ClusterRecoveryUndoStore *store = NULL;
	unsigned calls = 0;
	ClusterRecoveryUndoEntry entry;
	ClusterRecoveryGraphResult result;

	UT_ASSERT_EQ(cluster_recovery_undo_store_begin(roots, 1024 * 1024, &store),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	while (store != NULL && calls++ < 1000
		   && (result = cluster_recovery_undo_store_next(store, &entry))
				  == CLUSTER_RECOVERY_GRAPH_MORE)
		;
	UT_ASSERT(store != NULL);
	UT_ASSERT(calls >= 1);
	/* The fixture has two undo files; indexing and file-array assembly are
	 * deliberately returned as MORE before the first TT slot. */
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_GRAPH_RECORD);
	cluster_recovery_undo_store_destroy(store);
}

static ClusterRecoveryGraphResult
inventory(ClusterRecoveryUndoStore *store, unsigned *slots)
{
	for (unsigned i = 0; i < 1000; i++) {
		ClusterRecoveryUndoEntry entry;
		ClusterRecoveryGraphResult result = cluster_recovery_undo_store_next(store, &entry);

		if (result == CLUSTER_RECOVERY_GRAPH_RECORD) {
			(*slots)++;
		} else if (result != CLUSTER_RECOVERY_GRAPH_MORE)
			return result;
	}
	return CLUSTER_RECOVERY_GRAPH_MORE;
}

UT_TEST(test_real_untouched_segment_files_feed_all_slots_and_the_full_transaction_chain)
{
	int fd = store_files();
	ClusterRecoveryRootSet *roots = store_roots(fd);
	ClusterRecoveryUndoStore *store = open_store(roots);
	ClusterRecoveryReferenceGraph *graph = NULL;
	unsigned slots = 0, records = 0, zero_generation = 0, other_generation = 0;
	ClusterRecoveryGraphResult result = CLUSTER_RECOVERY_GRAPH_INVALID;
	uint64 relation_sum = 0;

	if (store == NULL)
		goto done;
	cluster_recovery_undo_store_destroy(store);
	assert_store_begin_is_bounded(roots);
	store = open_store(roots);
	UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
	UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
	graph = cluster_recovery_undo_store_graph(store);
	UT_ASSERT(graph != NULL);
	if (graph == NULL)
		goto done;
	UT_ASSERT_EQ(slots, 96);
	UT_ASSERT(cluster_recovery_undo_store_header(store, 257) != NULL);
	UT_ASSERT_EQ(cluster_recovery_undo_store_header(store, 258)->wrap_count, 7);
	for (unsigned i = 0; i < 1000; i++) {
		ClusterRecoveryGraphRecord record;

		result = cluster_recovery_reference_graph_step(graph, &record);
		if (result == CLUSTER_RECOVERY_GRAPH_RECORD) {
			records++;
			relation_sum += record.record->header.target_locator.relNumber;
			zero_generation += record.record_segment_generation == 0;
			other_generation += record.record_segment_generation == 7;
			UT_ASSERT_EQ(record.transaction.segment_generation, 0);
		} else if (result != CLUSTER_RECOVERY_GRAPH_MORE)
			break;
	}
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_GRAPH_DRAINED);
	UT_ASSERT_EQ(records, 2);
	UT_ASSERT_EQ(relation_sum, 16385 + 16388);
	UT_ASSERT_EQ(zero_generation, 1);
	UT_ASSERT_EQ(other_generation, 1);
	UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_MORE);
	UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_MORE);
	UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_DRAINED);
done:
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_missing_segment_or_short_or_failed_read_is_not_an_empty_chain)
{
	for (unsigned mode = 0; mode < 3; mode++) {
		int fd = store_files();
		ClusterRecoveryRootSet *roots = store_roots(fd);
		ClusterRecoveryUndoStore *store = open_store(roots);
		ClusterRecoveryUndoRecord record;
		ClusterRecoveryTxnKey key = store_key();
		uint32 generation = 123;
		unsigned slots = 0;

		if (store != NULL) {
			UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
			inject_pread_fault = mode;
			UT_ASSERT_EQ(
				cluster_recovery_undo_store_read(
					store, &key, uba_encode(mode == 0 ? 259 : 258, 1, 6, 0), &record, &generation),
				CLUSTER_RECOVERY_GRAPH_IO);
			inject_pread_fault = 0;
			UT_ASSERT_EQ(generation, 0);
			UT_ASSERT(UBA_is_invalid(record.address));
		}
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_foreign_database_or_tt_identity_never_selects_a_local_record)
{
	for (unsigned mode = 0; mode < 4; mode++) {
		int fd = store_files();
		ClusterRecoveryRootSet *roots = store_roots(fd);
		ClusterRecoveryUndoStore *store = open_store(roots);
		ClusterRecoveryUndoRecord record;
		ClusterRecoveryTxnKey key = store_key();
		uint32 generation;
		unsigned slots = 0;

		if (store != NULL) {
			UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
			if (mode == 0)
				key.database_incarnation++;
			else if (mode == 1)
				key.segment_generation++;
			else if (mode == 2)
				key.xid++;
			else
				key.slot_wrap++;
			UT_ASSERT_EQ(cluster_recovery_undo_store_read(store, &key, uba_encode(258, 1, 6, 0),
														  &record, &generation),
						 CLUSTER_RECOVERY_GRAPH_IDENTITY);
			UT_ASSERT(UBA_is_invalid(record.address));
			UT_ASSERT_EQ(generation, 0);
		}
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_segment_header_changed_after_the_graph_invalidates_recheck)
{
	int fd = store_files();
	ClusterRecoveryRootSet *roots = store_roots(fd);
	ClusterRecoveryUndoStore *store = open_store(roots);
	unsigned slots = 0;
	uint32 generation = 99;
	int file;

	if (store != NULL) {
		UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
		file = openat(fd, "pg_undo/instance_1/seg_257.dat", O_WRONLY);
		UT_ASSERT_EQ(pwrite(file, &generation, sizeof(generation),
							offsetof(UndoSegmentHeaderData, wrap_count)),
					 sizeof(generation));
		close(file);
		UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_CHANGED);
		UT_ASSERT(cluster_recovery_undo_store_header(store, 257) == NULL);
	}
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_budget_and_unobserved_namespace_refuse_before_exporting_slots)
{
	int fd = store_files();
	ClusterRecoveryRootSet *roots = store_roots(fd);
	ClusterRecoveryUndoStore *store = (void *)1;

	UT_ASSERT_EQ(cluster_recovery_undo_store_begin(roots, 1, &store),
				 CLUSTER_RECOVERY_GRAPH_CAPACITY);
	UT_ASSERT(store == NULL);
	cluster_recovery_root_set_destroy(roots);
	roots = NULL;
	UT_ASSERT_EQ(cluster_recovery_root_set_begin(fd, 817, 91, store_uuid, 1024 * 1024, &roots),
				 CLUSTER_RECOVERY_ROOTS_MORE);
	UT_ASSERT_EQ(cluster_recovery_undo_store_begin(roots, 1024 * 1024, &store),
				 CLUSTER_RECOVERY_GRAPH_INVALID);
	UT_ASSERT(store == NULL);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

static void
load_store_header(int fd, uint32 segment, UndoSegmentHeaderData *header)
{
	char path[96];
	int file;

	snprintf(path, sizeof(path), "pg_undo/instance_1/seg_%u.dat", segment);
	file = openat(fd, path, O_RDONLY);
	UT_ASSERT(file >= 0);
	UT_ASSERT_EQ(read(file, header, sizeof(*header)), sizeof(*header));
	close(file);
}

static void
replace_store_header(int fd, uint32 segment, const UndoSegmentHeaderData *header)
{
	char path[96];
	int file;

	snprintf(path, sizeof(path), "pg_undo/instance_1/seg_%u.dat", segment);
	file = openat(fd, path, O_WRONLY);
	UT_ASSERT(file >= 0);
	UT_ASSERT_EQ(pwrite(file, header, sizeof(*header), 0), sizeof(*header));
	close(file);
}

static ClusterRecoveryGraphResult
drain_store_graph(ClusterRecoveryReferenceGraph *graph, unsigned *records)
{
	for (unsigned i = 0; i < 1000; i++) {
		ClusterRecoveryGraphRecord record;
		ClusterRecoveryGraphResult result = cluster_recovery_reference_graph_step(graph, &record);

		if (result == CLUSTER_RECOVERY_GRAPH_RECORD)
			(*records)++;
		else if (result != CLUSTER_RECOVERY_GRAPH_MORE)
			return result;
	}
	return CLUSTER_RECOVERY_GRAPH_MORE;
}

UT_TEST(test_every_raw_tt_status_and_no_uba_obligation_survives_graph_collection)
{
	for (unsigned mode = 0; mode < 10; mode++) {
		int fd = store_files();
		UndoSegmentHeaderData header;
		ClusterRecoveryRootSet *roots;
		ClusterRecoveryUndoStore *store;
		ClusterRecoveryReferenceGraph *graph;
		unsigned slots = 0, records = 0;
		uint8 status = mode % 5;

		load_store_header(fd, 257, &header);
		header.tt_slots[6].status = status;
		header.tt_slots[6].flags = mode < 5 ? 0 : TT_SLOT_FLAG_CTRC_RELEASE_PROVEN;
		header.tt_slots[6].commit_scn = InvalidScn;
		header.tt_slots[47].status = status;
		header.tt_slots[47].wrap = TT_WRAP_INVALID;
		replace_store_header(fd, 257, &header);
		roots = store_roots(fd);
		store = open_store(roots);
		UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
					 CLUSTER_RECOVERY_GRAPH_MORE);
		UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
		UT_ASSERT_EQ(slots, 96);
		UT_ASSERT(cluster_recovery_undo_store_header(store, 257) != NULL);
		if (cluster_recovery_undo_store_header(store, 257) != NULL)
			UT_ASSERT(memcmp(cluster_recovery_undo_store_header(store, 257), &header, BLCKSZ) == 0);
		graph = cluster_recovery_undo_store_graph(store);
		UT_ASSERT(graph != NULL);
		UT_ASSERT_EQ(cluster_recovery_reference_graph_count(graph), 1);
		if (graph != NULL) {
			UT_ASSERT_EQ(drain_store_graph(graph, &records), CLUSTER_RECOVERY_GRAPH_DRAINED);
			UT_ASSERT_EQ(records, 2);
		}
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_partial_inventory_graph_is_never_exposed)
{
	int fd = store_files();
	ClusterRecoveryRootSet *roots = store_roots(fd);
	ClusterRecoveryUndoStore *store = open_store(roots);
	ClusterRecoveryGraphResult result = CLUSTER_RECOVERY_GRAPH_INVALID;
	unsigned slots = 0;

	UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	for (unsigned i = 0; i < 1000; i++) {
		ClusterRecoveryUndoEntry entry;

		UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
		result = cluster_recovery_undo_store_next(store, &entry);
		if (result == CLUSTER_RECOVERY_GRAPH_RECORD)
			slots++;
		else if (result != CLUSTER_RECOVERY_GRAPH_MORE)
			break;
	}
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_GRAPH_DRAINED);
	UT_ASSERT_EQ(slots, 96);
	UT_ASSERT(cluster_recovery_undo_store_graph(store) != NULL);
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_invalid_tt_key_or_address_refuses_the_complete_inventory)
{
	for (unsigned mode = 0; mode < 6; mode++) {
		int fd = store_files();
		UndoSegmentHeaderData header;
		ClusterRecoveryRootSet *roots;
		ClusterRecoveryUndoStore *store;
		ClusterRecoveryUndoEntry entry;
		ClusterRecoveryGraphResult result;
		unsigned slots = 0;

		load_store_header(fd, 257, &header);
		if (mode == 0)
			header.tt_slots[6].xid = InvalidTransactionId;
		else if (mode == 1)
			header.tt_slots[6].xid = BootstrapTransactionId;
		else if (mode == 2)
			header.tt_slots[6].wrap = TT_WRAP_INVALID;
		else if (mode == 3)
			header.tt_slots[6].first_undo_block = uba_encode(1, 1, 6, 0);
		else if (mode == 4)
			header.tt_slots[6].first_undo_block = uba_encode(258, 1, 7, 0);
		else
			header.tt_slots[6].first_undo_block = uba_encode(258, 0, 6, 0);
		replace_store_header(fd, 257, &header);
		roots = store_roots(fd);
		store = open_store(roots);
		UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
					 CLUSTER_RECOVERY_GRAPH_MORE);
		result = inventory(store, &slots);
		UT_ASSERT_EQ(result,
					 mode < 3 ? CLUSTER_RECOVERY_GRAPH_INVALID : CLUSTER_RECOVERY_GRAPH_IDENTITY);
		UT_ASSERT_EQ(slots, 6);
		UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
		UT_ASSERT(cluster_recovery_undo_store_header(store, 257) == NULL);
		memset(&entry, 0x77, sizeof(entry));
		UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, &entry), result);
		UT_ASSERT_EQ(entry.segment_id, 0);
		UT_ASSERT(UBA_is_invalid(entry.slot.first_undo_block));
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_graph_binding_is_early_exact_single_use_and_budgeted)
{
	for (unsigned mode = 0; mode < 8; mode++) {
		int fd = store_files();
		ClusterRecoveryRootSet *roots = store_roots(fd);
		ClusterRecoveryUndoStore *store = open_store(roots);
		ClusterRecoveryUndoEntry entry;
		ClusterRecoveryGraphResult result;
		unsigned slots = 0;

		if (mode == 0)
			UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, &entry),
						 CLUSTER_RECOVERY_GRAPH_MORE);
		else if (mode == 1)
			UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
		else if (mode == 2)
			UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
						 CLUSTER_RECOVERY_GRAPH_MORE);
		result = cluster_recovery_undo_store_graph_begin(store,
														 mode == 3	 ? 818
														 : mode == 4 ? 0
																	 : 817,
														 mode == 5	 ? 92
														 : mode == 6 ? 0
																	 : 91,
														 mode == 7 ? 1 : 1024 * 1024);
		UT_ASSERT_EQ(result, mode < 3	 ? CLUSTER_RECOVERY_GRAPH_INVALID
							 : mode == 7 ? CLUSTER_RECOVERY_GRAPH_CAPACITY
										 : CLUSTER_RECOVERY_GRAPH_IDENTITY);
		UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
		UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, &entry), result);
		UT_ASSERT_EQ(entry.segment_id, 0);
		UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024), result);
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_graph_capacity_after_one_root_does_not_export_a_prefix)
{
	int fd = store_files();
	UndoSegmentHeaderData header;
	ClusterRecoveryRootSet *roots;
	ClusterRecoveryUndoStore *store;
	ClusterRecoveryUndoEntry entry;
	unsigned slots = 0;
	size_t budget
		= sizeof(ClusterRecoveryReferenceGraph) + sizeof(RecoveryRecordNode) + 5 * sizeof(uint32);

	load_store_header(fd, 258, &header);
	header.tt_slots[6].xid = store_key().xid;
	header.tt_slots[6].wrap = store_key().slot_wrap;
	header.tt_slots[6].first_undo_block = uba_encode(258, 1, 6, 0);
	replace_store_header(fd, 258, &header);
	roots = store_roots(fd);
	store = open_store(roots);
	UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, budget),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_CAPACITY);
	UT_ASSERT_EQ(slots, 48 + 6);
	UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
	UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, &entry), CLUSTER_RECOVERY_GRAPH_CAPACITY);
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_read_and_final_recheck_failures_poison_already_borrowed_graph)
{
	for (unsigned mode = 0; mode < 7; mode++) {
		int fd = store_files();
		ClusterRecoveryRootSet *roots = store_roots(fd);
		ClusterRecoveryUndoStore *store = open_store(roots);
		ClusterRecoveryReferenceGraph *graph;
		ClusterRecoveryGraphRecord record;
		ClusterRecoveryGraphResult result;
		unsigned slots = 0, records = 0;

		UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
					 CLUSTER_RECOVERY_GRAPH_MORE);
		UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
		graph = cluster_recovery_undo_store_graph(store);
		UT_ASSERT(graph != NULL);
		if (graph == NULL)
			goto done;
		UT_ASSERT_EQ(drain_store_graph(graph, &records), CLUSTER_RECOVERY_GRAPH_DRAINED);
		UT_ASSERT_EQ(records, 2);
		if (mode < 2) {
			inject_pread_fault = mode + 1;
			result = cluster_recovery_undo_store_recheck(store);
			inject_pread_fault = 0;
			UT_ASSERT_EQ(result, CLUSTER_RECOVERY_GRAPH_IO);
		} else if (mode == 2) {
			UndoSegmentHeaderData header;

			load_store_header(fd, 257, &header);
			header.tt_slots[47].xid++;
			replace_store_header(fd, 257, &header);
			UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store),
						 CLUSTER_RECOVERY_GRAPH_CHANGED);
		} else if (mode == 3) {
			cluster_recovery_root_set_invalidate(roots);
			UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
		} else if (mode == 4) {
			UT_ASSERT_EQ(unlinkat(fd, "pg_undo/instance_1/seg_257.dat", 0), 0);
			UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store),
						 CLUSTER_RECOVERY_GRAPH_CHANGED);
		} else if (mode == 5) {
			UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, NULL),
						 CLUSTER_RECOVERY_GRAPH_INVALID);
		} else {
			ClusterRecoveryUndoRecord undo;
			ClusterRecoveryTxnKey key = store_key();
			uint32 generation;

			UT_ASSERT_EQ(cluster_recovery_undo_store_read(store, &key, uba_encode(259, 1, 6, 0),
														  &undo, &generation),
						 CLUSTER_RECOVERY_GRAPH_IO);
		}
		UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
		memset(&record, 0x77, sizeof(record));
		UT_ASSERT(cluster_recovery_reference_graph_step(graph, &record)
				  >= CLUSTER_RECOVERY_GRAPH_INVALID);
		UT_ASSERT(record.record == NULL);
		UT_ASSERT(cluster_recovery_undo_store_recheck(store) >= CLUSTER_RECOVERY_GRAPH_INVALID);
		UT_ASSERT(cluster_recovery_undo_store_header(store, 257) == NULL);
	done:
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

#include "test_cluster_recovery_page_census.inc"
#include "test_cluster_recovery_relation_census.inc"
#include "test_cluster_recovery_page_roots.inc"

static void
store_tt40_header(int fd, uint32 segment, uint32 epoch)
{
	UndoSegmentHeaderData legacy;
	UndoSegmentHeaderDataV2 header;

	load_store_header(fd, segment, &legacy);
	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(segment, 2, (char *)&header));
	header.wrap_count = legacy.wrap_count;
	for (unsigned i = 0; i < TT_SLOTS_PER_SEGMENT; i++) {
		memcpy(&header.tt_slots[i], &legacy.tt_slots[i], sizeof(TTSlot));
		if (header.tt_slots[i].status != TT_SLOT_UNUSED)
			header.tt_slots[i].original_full_xid
				= ((uint64)epoch << 32) | header.tt_slots[i].xid;
	}
	UT_ASSERT(cluster_undo_segment_header_seal(&header));
	replace_store_header(fd, segment, (const UndoSegmentHeaderData *)&header);
}

UT_TEST(test_tt40_inventory_and_saved_indexes_keep_all_exact_original_identities)
{
	int fd = store_files();
	ClusterRecoveryRootSet *roots;
	ClusterRecoveryUndoStore *store;
	ClusterRecoveryUndoEntry entry;
	ClusterRecoveryGraphResult result = CLUSTER_RECOVERY_GRAPH_INVALID;
	unsigned slots = 0;
	bool exact = true;

	store_tt40_header(fd, 257, 0);
	store_tt40_header(fd, 258, 9);
	roots = store_roots(fd);
	store = open_store(roots);
	for (unsigned i = 0; i < 1000; i++) {
		result = cluster_recovery_undo_store_next(store, &entry);
		if (result == CLUSTER_RECOVERY_GRAPH_RECORD) {
			uint32 segment = slots < 48 ? 257 : 258;
			uint16 offset = slots % 48;
			uint64 full = offset == 47 ? UINT64CONST(4195144)
						 : segment == 257 && offset == 6 ? UINT64CONST(4195136) : 0;

			if (full != 0 && segment == 258)
				full |= UINT64CONST(9) << 32;
			exact = exact && entry.segment_id == segment && entry.slot_offset == offset
					&& entry.segment_generation == (segment == 257 ? 0 : 7)
					&& entry.owner_instance == 2 && entry.tt_layout_version == 2
					&& entry.original_full_xid == full;
			slots++;
		} else if (result != CLUSTER_RECOVERY_GRAPH_MORE)
			break;
	}
	UT_ASSERT_EQ(result, CLUSTER_RECOVERY_GRAPH_DRAINED);
	UT_ASSERT_EQ(slots, 96);
	UT_ASSERT(exact);
	UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 6, &entry),
				 CLUSTER_RECOVERY_GRAPH_RECORD);
	UT_ASSERT_EQ(entry.segment_generation, 0);
	UT_ASSERT_EQ(entry.slot.xid, 4195136);
	UT_ASSERT_EQ(entry.slot.wrap, 1);
	UT_ASSERT_EQ(entry.slot.status, TT_SLOT_COMMITTED);
	UT_ASSERT_EQ(entry.slot.commit_scn, 100);
	UT_ASSERT_EQ(entry.tt_layout_version, 2);
	UT_ASSERT_EQ(entry.original_full_xid, UINT64CONST(4195136));
	UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 95, &entry),
				 CLUSTER_RECOVERY_GRAPH_RECORD);
	UT_ASSERT_EQ(entry.segment_generation, 7);
	UT_ASSERT_EQ(entry.slot.status, TT_SLOT_RECYCLABLE);
	UT_ASSERT_EQ(entry.original_full_xid, (UINT64CONST(9) << 32) | UINT64CONST(4195144));
	memset(&entry, 0x77, sizeof(entry));
	UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 96, &entry),
				 CLUSTER_RECOVERY_GRAPH_DRAINED);
	UT_ASSERT_EQ(entry.original_full_xid, 0);
	UT_ASSERT_EQ(entry.tt_layout_version, 0);
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_tt40_canonical_base_and_physical_uba_generations_remain_distinct)
{
	for (unsigned mixed = 0; mixed < 2; mixed++) {
		int fd = store_files();
		ClusterRecoveryRootSet *roots;
		ClusterRecoveryUndoStore *store;
		ClusterRecoveryReferenceGraph *graph;
		ClusterRecoveryUndoRecord record;
		ClusterRecoveryTxnKey key = store_key(), base;
		ClusterRecoveryUndoEntry entry;
		unsigned slots = 0, records = 0;
		uint32 generation = 99;

		store_tt40_header(fd, 257, 0);
		if (!mixed)
			store_tt40_header(fd, 258, 9);
		roots = store_roots(fd);
		store = open_store(roots);
		UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
					 CLUSTER_RECOVERY_GRAPH_MORE);
		UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
		UT_ASSERT_EQ(slots, 96);
		graph = cluster_recovery_undo_store_graph(store);
		UT_ASSERT(graph != NULL);
		if (graph == NULL)
			goto done;
		UT_ASSERT_EQ(drain_store_graph(graph, &records), CLUSTER_RECOVERY_GRAPH_DRAINED);
		UT_ASSERT_EQ(records, 2);
		UT_ASSERT_EQ(cluster_recovery_undo_store_read(store, &key, uba_encode(258, 1, 6, 0),
													  &record, &generation),
					 CLUSTER_RECOVERY_GRAPH_RECORD);
		UT_ASSERT_EQ(generation, 7);
		UT_ASSERT_EQ(record.header.xid, 4195136);
		UT_ASSERT_EQ(record.header.tt_slot_segment_id, 257);
		UT_ASSERT_EQ(cluster_recovery_undo_store_read_base(store, uba_encode(258, 1, 6, 0),
														   4195136, &base, &record, &generation),
					 CLUSTER_RECOVERY_GRAPH_RECORD);
		UT_ASSERT_EQ(base.segment_id, 257);
		UT_ASSERT_EQ(base.segment_generation, 0);
		UT_ASSERT_EQ(base.slot_offset, 6);
		UT_ASSERT_EQ(base.slot_wrap, 1);
		UT_ASSERT_EQ(generation, 7);
		UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 6, &entry),
					 CLUSTER_RECOVERY_GRAPH_RECORD);
		UT_ASSERT_EQ(entry.original_full_xid, UINT64CONST(4195136));
		UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 95, &entry),
					 CLUSTER_RECOVERY_GRAPH_RECORD);
		UT_ASSERT_EQ(entry.tt_layout_version, mixed ? 0 : 2);
		UT_ASSERT_EQ(entry.original_full_xid,
					 mixed ? 0 : (UINT64CONST(9) << 32) | UINT64CONST(4195144));
		UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_MORE);
		UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_MORE);
		UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_DRAINED);
	done:
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

UT_TEST(test_tt40_full_identity_only_drift_revokes_the_saved_store_and_graph)
{
	int fd = store_files();
	UndoSegmentHeaderDataV2 header;
	ClusterRecoveryRootSet *roots;
	ClusterRecoveryUndoStore *store;
	ClusterRecoveryReferenceGraph *graph;
	ClusterRecoveryUndoEntry entry;
	ClusterRecoveryGraphRecord record;
	unsigned slots = 0, records = 0;

	store_tt40_header(fd, 257, 0);
	store_tt40_header(fd, 258, 9);
	roots = store_roots(fd);
	store = open_store(roots);
	UT_ASSERT_EQ(cluster_recovery_undo_store_graph_begin(store, 817, 91, 1024 * 1024),
				 CLUSTER_RECOVERY_GRAPH_MORE);
	UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_DRAINED);
	graph = cluster_recovery_undo_store_graph(store);
	UT_ASSERT(graph != NULL);
	if (graph == NULL)
		goto done;
	UT_ASSERT_EQ(drain_store_graph(graph, &records), CLUSTER_RECOVERY_GRAPH_DRAINED);
	UT_ASSERT_EQ(records, 2);
	load_store_header(fd, 257, (UndoSegmentHeaderData *)&header);
	header.tt_slots[6].original_full_xid |= UINT64CONST(1) << 32;
	UT_ASSERT(cluster_undo_segment_header_seal(&header));
	replace_store_header(fd, 257, (const UndoSegmentHeaderData *)&header);
	UT_ASSERT_EQ(cluster_recovery_undo_store_recheck(store), CLUSTER_RECOVERY_GRAPH_CHANGED);
	UT_ASSERT(cluster_recovery_undo_store_graph(store) == NULL);
	memset(&entry, 0x77, sizeof(entry));
	UT_ASSERT_EQ(cluster_recovery_undo_store_at(store, 6, &entry), CLUSTER_RECOVERY_GRAPH_CHANGED);
	UT_ASSERT_EQ(entry.original_full_xid, 0);
	UT_ASSERT_EQ(entry.tt_layout_version, 0);
	UT_ASSERT_EQ(cluster_recovery_reference_graph_step(graph, &record),
				 CLUSTER_RECOVERY_GRAPH_INVALID);
	UT_ASSERT(record.record == NULL);
	done:
	cluster_recovery_undo_store_destroy(store);
	cluster_recovery_root_set_destroy(roots);
	remove_root(fd);
}

UT_TEST(test_bad_late_tt40_identity_exports_no_prefix_and_stays_failed)
{
	for (unsigned mode = 0; mode < 4; mode++) {
		int fd = store_files();
		UndoSegmentHeaderDataV2 header;
		ClusterRecoveryRootSet *roots;
		ClusterRecoveryUndoStore *store;
		ClusterRecoveryUndoEntry entry;
		unsigned slots = 0;

		store_tt40_header(fd, 257, 0);
		load_store_header(fd, 257, (UndoSegmentHeaderData *)&header);
		if (mode == 0)
			header.tt_slots[47].original_full_xid = 0;
		else if (mode == 1)
			header.tt_slots[47].original_full_xid++;
		else if (mode == 2)
			header.tt_slot_bytes = 32;
		else
			header.tt_layout_version = 99;
		UT_ASSERT(cluster_undo_segment_header_seal(&header));
		replace_store_header(fd, 257, (const UndoSegmentHeaderData *)&header);
		roots = store_roots(fd);
		store = open_store(roots);
		UT_ASSERT_EQ(inventory(store, &slots), CLUSTER_RECOVERY_GRAPH_CORRUPT);
		UT_ASSERT_EQ(slots, 0);
		UT_ASSERT(cluster_recovery_undo_store_header(store, 257) == NULL);
		memset(&entry, 0x77, sizeof(entry));
		UT_ASSERT_EQ(cluster_recovery_undo_store_next(store, &entry),
					 CLUSTER_RECOVERY_GRAPH_CORRUPT);
		UT_ASSERT_EQ(entry.original_full_xid, 0);
		UT_ASSERT_EQ(entry.tt_layout_version, 0);
		cluster_recovery_undo_store_destroy(store);
		cluster_recovery_root_set_destroy(roots);
		remove_root(fd);
	}
}

int
main(void)
{
	UT_PLAN(31);
	UT_RUN(test_page_root_binding_keeps_canonical_and_physical_generations_distinct);
	UT_RUN(test_page_root_reused_or_unknown_binding_remains_unresolved);
	UT_RUN(test_page_roots_find_inverse_only_transaction_before_graph_walk);
	UT_RUN(test_page_roots_read_failures_revoke_the_original_owners);
	UT_RUN(test_page_roots_budget_and_lifetime_refuse_late_seeding);
	UT_RUN(test_real_untouched_segment_files_feed_all_slots_and_the_full_transaction_chain);
	UT_RUN(test_missing_segment_or_short_or_failed_read_is_not_an_empty_chain);
	UT_RUN(test_foreign_database_or_tt_identity_never_selects_a_local_record);
	UT_RUN(test_segment_header_changed_after_the_graph_invalidates_recheck);
	UT_RUN(test_budget_and_unobserved_namespace_refuse_before_exporting_slots);
	UT_RUN(test_every_raw_tt_status_and_no_uba_obligation_survives_graph_collection);
	UT_RUN(test_partial_inventory_graph_is_never_exposed);
	UT_RUN(test_invalid_tt_key_or_address_refuses_the_complete_inventory);
	UT_RUN(test_graph_binding_is_early_exact_single_use_and_budgeted);
	UT_RUN(test_graph_capacity_after_one_root_does_not_export_a_prefix);
	UT_RUN(test_read_and_final_recheck_failures_poison_already_borrowed_graph);
	UT_RUN(test_physical_relation_page_joins_the_original_tt_forest_and_history);
	UT_RUN(test_page_reference_cannot_borrow_a_new_slot_generation);
	UT_RUN(test_each_itl_is_checked_before_page_inverse);
	UT_RUN(test_history_without_a_record_or_prior_base_never_drains);
	UT_RUN(test_page_census_rejects_partial_changed_or_invalid_inputs);
	UT_RUN(test_final_whole_namespace_change_revokes_completed_page_census);
	UT_RUN(test_whole_relation_union_keeps_all_roots_pages_and_history);
	UT_RUN(test_whole_relation_missing_wal_target_is_not_an_empty_fork);
	UT_RUN(test_whole_relation_missing_history_revokes_both_owners);
	UT_RUN(test_whole_relation_io_and_short_reads_have_no_prefix);
	UT_RUN(test_whole_relation_final_reobservation_includes_untouched_files);
	UT_RUN(test_whole_relation_lifecycle_failure_stays_revoked);
	UT_RUN(test_whole_relation_arguments_and_owned_budget);
	UT_RUN(test_whole_relation_many_nonrelation_roots_remain_stepwise);
	UT_RUN(test_page_reference_retains_complete_current_and_inverse_versions);
	UT_RUN(test_tt40_inventory_and_saved_indexes_keep_all_exact_original_identities);
	UT_RUN(test_tt40_canonical_base_and_physical_uba_generations_remain_distinct);
	UT_RUN(test_tt40_full_identity_only_drift_revokes_the_saved_store_and_graph);
	UT_RUN(test_bad_late_tt40_identity_exports_no_prefix_and_stays_failed);
	UT_DONE();
	return ut_failed_count != 0;
}

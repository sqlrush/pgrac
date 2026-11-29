/* Exercise the real DATA pool and checkpoint with a file-backed smgr seam.
 * WAL flush positions and the two source images are controlled by this test.
 * Author: SqlRush <sqlrush@gmail.com>
 * Copyright (c) 2026, pgrac contributors. */
enum { CHECKPOINT_MEMBER_BLOCK = 8, CHECKPOINT_CONTROL_BLOCK = 9 };

static void
checkpoint_page(PGAlignedBlock *image, uint32 block_no, uint8 state, XLogRecPtr lsn)
{
	UndoBlockHeader *block = (UndoBlockHeader *)image->data;
	UndoRecordHeader record = { .flags = UNDO_REC_FLAG_HAS_OPERATION,
		.xid = 42, .write_scn = 10, .tt_slot_segment_id = 1, .tt_slot_id = 1,
		.tt_wrap_plus1 = 1 };
	UndoOperationTrailer operation = { .version = UNDO_OPERATION_TRAILER_VERSION,
		.length = sizeof(operation), .effect_state = CLUSTER_SAVEPOINT_EFFECT_LIVE,
		.canonical_top_fxid = (UINT64CONST(1) << 32) | 41,
		.operation_fxid = (UINT64CONST(1) << 32) | 42, .subid = 2, .operation_sequence = 1 };
	UndoSlotDirEntry slot = { .record_offset = sizeof(*block) };
	char *payload = image->data + sizeof(*block) + sizeof(record);

	memset(image, 0, sizeof(*image));
	if (block_no == CHECKPOINT_MEMBER_BLOCK) {
		UndoInsertPayload insert = { .inserted_tuple_len = 32 };
		UndoItlHistoryTrailer history = { .magic = UNDO_ITL_HISTORY_MAGIC,
			.version = UNDO_ITL_HISTORY_VERSION, .count = 1 };

		record.record_type = UNDO_RECORD_INSERT;
		record.flags |= UNDO_REC_FLAG_FIRST_IN_TX | UNDO_REC_FLAG_HAS_ITL_HISTORY;
		record.target_locator = (RelFileLocator){ DEFAULTTABLESPACE_OID, 5, 16384 };
		record.target_offset = 1;
		record.payload_length = sizeof(insert) + sizeof(history) + sizeof(operation);
		operation.operation_sequence++;
		operation.effect_state = state;
		history.entries[0].after_kind = ITL_FLAG_ACTIVE;
		history.entries[0].after_write_scn = record.write_scn;
		memcpy(payload, &insert, sizeof(insert));
		memcpy(payload + sizeof(insert), &history, sizeof(history));
		memcpy(payload + sizeof(insert) + sizeof(history), &operation, sizeof(operation));
	} else {
		UndoSavepointRollbackPayload body = { .version = UNDO_SAVEPOINT_ROLLBACK_VERSION,
			.length = sizeof(body), .phase = state, .rollback_sequence = operation.operation_sequence,
			.scope_child_fxid = operation.operation_fxid };

		record.record_type = UNDO_RECORD_SAVEPOINT_ROLLBACK;
		record.payload_length = UNDO_SAVEPOINT_ROLLBACK_PAYLOAD_LENGTH;
		record.prev_uba = body.start_uba = uba_encode(1, CHECKPOINT_MEMBER_BLOCK, 0, 0);
		body.next_uba = state == UNDO_SAVEPOINT_ROLLBACK_PENDING ? body.start_uba : body.stop_uba;
		if (state != UNDO_SAVEPOINT_ROLLBACK_PENDING) {
			body.visited_count = 1;
			body.last_effect_wal_lsn = 200;
		}
		UT_ASSERT(cluster_undo_record_encode_rollback_payload(&record, &body, &operation,
															  payload, record.payload_length));
	}
	block->magic = PGRAC_UNDO_BLOCK_MAGIC;
	block->block_version = UNDO_BLOCK_VERSION_1;
	block->slot_count = 1;
	block->block_lsn = lsn;
	slot.record_type = record.record_type;
	slot.flags = record.flags;
	slot.record_length = sizeof(record) + record.payload_length;
	block->free_offset = slot.record_offset + slot.record_length;
	memcpy(image->data + slot.record_offset, &record, sizeof(record));
	memcpy(image->data + UNDO_SLOT_DIR_OFFSET(0), &slot, sizeof(slot));
}

static void
checkpoint_publish(uint32 block_no, const PGAlignedBlock *image)
{
	ClusterUndoBufPin pin;
	int ref;
	const UndoBlockHeader *block = (const UndoBlockHeader *)image->data;

	UT_ASSERT_NOT_NULL(cluster_undo_buf_pin(1, 1, block_no, CLUSTER_UNDO_BUF_SHARED, &pin));
	ref = pin.slot;
	cluster_undo_buf_addref(&pin);
	cluster_undo_buf_unpin(&pin);
	UT_ASSERT(cluster_undo_buf_lock_ref_conditional(ref, 1, 1, block_no));
	cluster_undo_buf_install_wal_ref_locked(ref, 1, 1, block_no, image->data, block->block_lsn);
	cluster_undo_buf_unlock_ref(ref);
	cluster_undo_buf_unref_slot(ref);
}

static bool
checkpoint_flush_failed(void)
{
	volatile bool caught = false;

	undo_test_sqlstate = undo_test_error_level = 0;
	PG_TRY();
	{
		cluster_undo_buf_flush_all(true);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	return caught;
}

UT_TEST(test_savepoint_checkpoint_retries_and_restores_both_pages)
{
	PGAlignedBlock member, control, complete, disk;
	ClusterUndoBufPin pin;
	const char *loaded;
	ClusterConf conf = { .node_count = 4 };
	int fd;

	fresh_pool();
	checkpoint_file = tmpfile();
	UT_ASSERT_NOT_NULL(checkpoint_file);
	if (checkpoint_file == NULL)
		return;
	fd = fileno(checkpoint_file);
	checkpoint_syncs = 0;
	checkpoint_fail_sync_block = 0;
	checkpoint_durable = InvalidXLogRecPtr;
	checkpoint_concurrent_image = NULL;
	checkpoint_page(&member, CHECKPOINT_MEMBER_BLOCK, CLUSTER_SAVEPOINT_EFFECT_LIVE, 100);
	checkpoint_page(&control, CHECKPOINT_CONTROL_BLOCK, UNDO_SAVEPOINT_ROLLBACK_PENDING, 110);
	UT_ASSERT_EQ(pwrite(fd, member.data, BLCKSZ, CHECKPOINT_MEMBER_BLOCK * BLCKSZ), BLCKSZ);
	UT_ASSERT_EQ(pwrite(fd, control.data, BLCKSZ, CHECKPOINT_CONTROL_BLOCK * BLCKSZ), BLCKSZ);
	UT_ASSERT_EQ(fsync(fd), 0);
	cluster_shared_config = true;
	ClusterConfShmem = &conf;
	cluster_undo_buffer_writeback = false;
	UT_ASSERT(!cluster_undo_buf_writeback_allowed());

	checkpoint_page(&member, CHECKPOINT_MEMBER_BLOCK, CLUSTER_SAVEPOINT_EFFECT_DISCARDED, 200);
	checkpoint_publish(CHECKPOINT_MEMBER_BLOCK, &member);
	checkpoint_redo = 201;
	checkpoint_flush_limit = 199;
	UT_ASSERT(checkpoint_flush_failed());
	UT_ASSERT_EQ(undo_test_error_level, ERROR);
	UT_ASSERT_EQ(undo_test_sqlstate, ERRCODE_CLUSTER_UNDO_WRITEBACK_BOUNDARY_VIOLATION);
	UT_ASSERT_EQ(undo_test_flushed_lsn, 200);
	UT_ASSERT_EQ(smgr_write_calls, 0);
	checkpoint_flush_limit = 200;
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(checkpoint_syncs, 1);
	UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, CHECKPOINT_MEMBER_BLOCK * BLCKSZ), BLCKSZ);
	UT_ASSERT_EQ(memcmp(disk.data, member.data, BLCKSZ), 0);
	UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, CHECKPOINT_CONTROL_BLOCK * BLCKSZ), BLCKSZ);
	UT_ASSERT_EQ(memcmp(disk.data, control.data, BLCKSZ), 0);

	checkpoint_page(&control, CHECKPOINT_CONTROL_BLOCK, UNDO_SAVEPOINT_ROLLBACK_MARKING, 210);
	checkpoint_publish(CHECKPOINT_CONTROL_BLOCK, &control);
	/* Publish COMPLETE while the checkpointer holds a private MARKING snapshot.
	 * The later WAL may be replayed from this cut. Its dirty debt must survive. */
	checkpoint_page(&complete, CHECKPOINT_CONTROL_BLOCK, UNDO_SAVEPOINT_ROLLBACK_COMPLETE, 220);
	checkpoint_redo = 211;
	checkpoint_flush_limit = 210;
	checkpoint_concurrent_image = &complete;
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_NULL(checkpoint_concurrent_image);
	UT_ASSERT_EQ(checkpoint_syncs, 2);
	UT_ASSERT_EQ(undo_test_flushed_lsn, 210);
	UT_ASSERT_EQ(pread(fd, disk.data, BLCKSZ, CHECKPOINT_CONTROL_BLOCK * BLCKSZ), BLCKSZ);
	UT_ASSERT_EQ(memcmp(disk.data, control.data, BLCKSZ), 0);
	UT_ASSERT(cluster_undo_buf_copy_resident(1, 1, CHECKPOINT_CONTROL_BLOCK, disk.data));
	UT_ASSERT_EQ(memcmp(disk.data, complete.data, BLCKSZ), 0);
	checkpoint_redo = 221;
	checkpoint_flush_limit = 220;
	/* The pwrite succeeds, then the file sync fails. Visible file bytes alone
	 * must not retire the dirty slot or let this checkpoint complete. */
	checkpoint_fail_sync_block = CHECKPOINT_CONTROL_BLOCK;
	UT_ASSERT(checkpoint_flush_failed());
	UT_ASSERT_EQ(undo_test_error_level, ERROR);
	UT_ASSERT_EQ(undo_test_sqlstate, ERRCODE_CLUSTER_UNDO_RECORD_INVALID_UBA);
	UT_ASSERT_EQ(undo_test_flushed_lsn, 220);
	UT_ASSERT_EQ(smgr_write_calls, 3);
	UT_ASSERT_EQ(checkpoint_syncs, 2);
	checkpoint_fail_sync_block = 0;
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(smgr_write_calls, 4);
	UT_ASSERT_EQ(checkpoint_syncs, 3);
	cluster_undo_buf_flush_all(true);
	UT_ASSERT_EQ(smgr_write_calls, 4);

	/* Discard all pool bytes. Only the two file-backed misses supply data. */
	fresh_pool();
	cluster_shared_config = true;
	loaded = cluster_undo_buf_pin(1, 1, CHECKPOINT_MEMBER_BLOCK, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(loaded);
	if (loaded != NULL) {
		UT_ASSERT_EQ(memcmp(loaded, member.data, BLCKSZ), 0);
		cluster_undo_buf_unpin(&pin);
	}
	loaded = cluster_undo_buf_pin(1, 1, CHECKPOINT_CONTROL_BLOCK, CLUSTER_UNDO_BUF_SHARED, &pin);
	UT_ASSERT_NOT_NULL(loaded);
	if (loaded != NULL) {
		UT_ASSERT_EQ(memcmp(loaded, complete.data, BLCKSZ), 0);
		cluster_undo_buf_unpin(&pin);
	}
	UT_ASSERT_EQ(smgr_read_calls, 2);
	UT_ASSERT_EQ(smgr_write_calls, 0);
	UT_ASSERT_EQ(fclose(checkpoint_file), 0);
	checkpoint_file = NULL;
	ClusterConfShmem = NULL;
	cluster_shared_config = false;
}

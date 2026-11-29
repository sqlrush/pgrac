/*-------------------------------------------------------------------------
 * test_cluster_tt_live_head_v2.inc
 *    TT40 consumes the original live operation-head owner and WAL window.
 *
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Current, admission, storage and WAL are controlled boundaries. The linked
 * publisher must preserve the whole original FullXid and the current page.
 *-------------------------------------------------------------------------
 */
static xl_undo_tt_slot_set_head_operation_v2 live_head_v2_emitted;
static unsigned live_head_v2_emits;
static unsigned live_head_v2_drift;

XLogRecPtr
cluster_undo_emit_tt_slot_set_head_operation_v2(
	const xl_undo_tt_slot_set_head_operation_v2 *record)
{
	live_head_v2_emitted = *record;
	live_head_v2_emits++;
	live_head_emit_calls++;
	UT_ASSERT(!g_current_active && g_pin_reserved);
	UT_ASSERT_EQ(g_writer_fd_open, 1);
	UT_ASSERT_EQ(g_write_hdr_calls, 0);
	UT_ASSERT(CritSectionCount > 0);
	UT_ASSERT(MyProc->delayChkptFlags & DELAY_CHKPT_START);
	return live_head_emit_lsn;
}

static void
live_head_v2_flush(XLogRecPtr cut)
{
	UndoSegmentHeaderDataV2 *resident = (UndoSegmentHeaderDataV2 *)g_current_resident;

	live_head_flush(cut);
	if (live_head_v2_drift == 1)
		resident->tt_slots[7].original_full_xid += UINT64_C(1) << 32;
	else if (live_head_v2_drift == 2)
		resident->tt_slots[7].first_undo_block = uba_encode(1, 13, 7, 0);
	else if (live_head_v2_drift == 3)
		resident->tt_layout_version = 3;
	else if (live_head_v2_drift == 4)
		resident->wrap_count++;
	else if (live_head_v2_drift == 5) {
		resident->tt_slots[8] = resident->tt_slots[7];
		resident->tt_slots[8].xid++;
		resident->tt_slots[8].original_full_xid++;
	}
	UT_ASSERT(cluster_undo_segment_header_seal(resident));
}

static TestLiveHeadCall
live_head_v2_setup(bool target, UBA previous)
{
	TestLiveHeadCall call = live_head_setup(target);
	UndoSegmentHeaderDataV2 *disk = (UndoSegmentHeaderDataV2 *)g_canned_block;

	UT_ASSERT(cluster_undo_segment_make_header_v2_bytes(1, 1, g_canned_block));
	disk->wrap_count = 4;
	disk->tt_slots[7].xid = call.record.head.xid;
	disk->tt_slots[7].original_full_xid = call.record.operation.canonical_top_fxid;
	disk->tt_slots[7].wrap = call.record.head.wrap;
	disk->tt_slots[7].status = TT_SLOT_ACTIVE;
	disk->tt_slots[7].first_undo_block = previous;
	UT_ASSERT(cluster_undo_segment_header_seal(disk));
	memcpy(g_current_resident, disk, BLCKSZ);
	call.previous = previous;
	live_head_v2_emits = live_head_v2_drift = 0;
	memset(&live_head_v2_emitted, 0, sizeof(live_head_v2_emitted));
	g_live_head_flush_hook = live_head_v2_flush;
	return call;
}

UT_TEST(test_live_head_v2_uses_original_full_identity_and_wal_window)
{
	for (unsigned target = 0; target < 2; target++)
		for (unsigned prior = 0; prior < 3; prior++) {
			UBA previous = prior == 0 ? (UBA)InvalidUba_init
				: uba_encode(prior == 1 ? 2 : 1, 9, 7, 0);
			TestLiveHeadCall call = live_head_v2_setup(target, previous);
			UndoSegmentHeaderDataV2 *disk = (UndoSegmentHeaderDataV2 *)g_canned_block;
			TTSlotV2 expected = disk->tt_slots[7];

			expected.first_undo_block = call.record.head.first_undo_block;
			UT_ASSERT(!live_head_call(&call, false, false));
			UT_ASSERT_EQ(call.result, live_head_emit_lsn);
			UT_ASSERT_EQ(live_head_v2_emits, 1);
			UT_ASSERT_EQ(live_head_v2_emitted.head.identity.original_full_xid,
				call.record.operation.canonical_top_fxid);
			UT_ASSERT_EQ(live_head_v2_emitted.head.identity.segment_generation, 4);
			UT_ASSERT_EQ(live_head_v2_emitted.head.identity.format_version,
				CLUSTER_UNDO_TT_IDENTITY_V2_VERSION);
			UT_ASSERT_EQ(live_head_v2_emitted.head.identity.flags,
				CLUSTER_UNDO_TT_SET_HEAD_OPERATION_FLAG);
			UT_ASSERT_EQ(memcmp(&live_head_v2_emitted.operation,
				&call.record.operation, sizeof(call.record.operation)), 0);
			UT_ASSERT_EQ(memcmp(&disk->tt_slots[7], &expected, sizeof(expected)), 0);
			UT_ASSERT_EQ(memcmp(g_canned_block, g_current_resident, BLCKSZ), 0);
			UT_ASSERT(!g_write_before_flush);
			UT_ASSERT_EQ(g_write_hdr_calls, prior == 2 ? 0 : 1);
			live_head_resources_released();
		}
}

UT_TEST(test_sample_head_v2_returns_original_chain_without_publishing)
{
	for (unsigned target = 0; target < 2; target++) {
		UBA previous = uba_encode(2, 8, 7, 3), sampled;
		TestLiveHeadCall call = live_head_v2_setup(target, previous);
		PGAlignedBlock before;
		bool result;

		memcpy(before.data, g_canned_block, BLCKSZ);
		UT_ASSERT(!sample_head_call(&call, &sampled, &result));
		UT_ASSERT(result && cluster_undo_record_uba_equal(sampled, previous));
		UT_ASSERT_EQ(memcmp(before.data, g_canned_block, BLCKSZ), 0);
		sample_head_no_effects();
	}
}

UT_TEST(test_live_head_v2_refuses_unknown_layout_or_equal_raw_wrong_fullxid)
{
	for (unsigned fault = 0; fault < 8; fault++) {
		TestLiveHeadCall call = live_head_v2_setup(false, (UBA)InvalidUba_init);
		UndoSegmentHeaderDataV2 *disk = (UndoSegmentHeaderDataV2 *)g_canned_block;
		PGAlignedBlock before;

		switch (fault) {
		case 0: disk->tt_slots[7].original_full_xid += UINT64_C(1) << 32; break;
		case 1: disk->tt_layout_version = 3; break;
		case 2: disk->tt_slot_bytes = 32; break;
		case 3: disk->tt_layout_reserved = 1; break;
		case 4: disk->tt_slots[7].original_full_xid++; break;
		case 5: disk->tt_slots[7].flags = 0x80; break;
		case 6: disk->tt_slots[7].status = TT_SLOT_ABORTED; break;
		case 7: disk->wrap_count++; break;
		}
		UT_ASSERT(cluster_undo_segment_header_seal(disk));
		memcpy(g_current_resident, disk, BLCKSZ);
		memcpy(before.data, disk, BLCKSZ);
		UT_ASSERT(live_head_call(&call, false, false));
		UT_ASSERT_EQ(last_ereport_elevel, ERROR);
		UT_ASSERT_EQ(memcmp(before.data, disk, BLCKSZ), 0);
		live_head_no_publication();
	}
}

UT_TEST(test_live_head_v2_post_flush_drift_never_writes_or_returns_success)
{
	for (unsigned fault = 1; fault <= 4; fault++) {
		TestLiveHeadCall call = live_head_v2_setup(false, (UBA)InvalidUba_init);
		PGAlignedBlock before;

		memcpy(before.data, g_canned_block, BLCKSZ);
		live_head_v2_drift = fault;
		UT_ASSERT(live_head_call(&call, false, false));
		UT_ASSERT_EQ(live_head_v2_emits, 1);
		UT_ASSERT_EQ(last_ereport_elevel, PANIC);
		UT_ASSERT_EQ(g_write_hdr_calls, 0);
		UT_ASSERT_EQ(memcmp(before.data, g_canned_block, BLCKSZ), 0);
		live_head_resources_released();
	}
}

UT_TEST(test_live_head_v2_keeps_other_slots_changed_during_flush)
{
	TestLiveHeadCall call = live_head_v2_setup(false, (UBA)InvalidUba_init);
	UndoSegmentHeaderDataV2 *disk = (UndoSegmentHeaderDataV2 *)g_canned_block;
	TTSlotV2 expected = disk->tt_slots[7];

	live_head_v2_drift = 5;
	UT_ASSERT(!live_head_call(&call, false, false));
	UT_ASSERT_EQ(live_head_v2_emits, 1);
	UT_ASSERT_EQ(disk->tt_slots[8].original_full_xid, expected.original_full_xid + 1);
	UT_ASSERT_EQ(disk->tt_slots[8].xid, expected.xid + 1);
	expected.first_undo_block = call.record.head.first_undo_block;
	UT_ASSERT_EQ(memcmp(&disk->tt_slots[7], &expected, sizeof(expected)), 0);
	UT_ASSERT_EQ(memcmp(g_canned_block, g_current_resident, BLCKSZ), 0);
	UT_ASSERT_EQ(cluster_undo_segment_header_integrity(g_canned_block), CLUSTER_UNDO_HEADER_VALID);
	live_head_resources_released();
}

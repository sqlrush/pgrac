/*-------------------------------------------------------------------------
 *
 * test_cluster_ctrc_drop_retire.c
 *    CTRC receipt discharge for KO-retired relations by SPACE incarnation.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_ctrc_drop_retire.c
 *
 * NOTES
 *    Exercises the real shared CTRC cleaner driver, pure and shared drop
 *    discharge helpers, R4 semantic admission boundary, and canonical row
 *    encoding when a relation has entered irreversible KO drop retirement.
 *-------------------------------------------------------------------------
 */
int ctrc_cleaner_original_main(void);
#define main ctrc_cleaner_original_main
#include "test_cluster_ctrc_cleaner.c"
#undef main

static const uint8 INC_A[16] = { 0x10, 0x21, 0x32, 0x43, 0x54, 0x65, 0x76, 0x87,
								 0x98, 0xa9, 0xba, 0xcb, 0xdc, 0xed, 0xfe, 0x0f };
static const uint8 INC_B[16] = { 0xfe, 0xed, 0xdc, 0xcb, 0xba, 0xa9, 0x98, 0x87,
								 0x76, 0x65, 0x54, 0x43, 0x32, 0x21, 0x10, 0x01 };
static const uint8 INC_ZERO[16] = { 0 };

/* Configurable test fixture state for KO / SPACE / R4 admission boundaries. */
static bool stub_ko_retired;
static bool stub_ko_tombstoned;
static RelFileLocator stub_ko_locator;
static uint8 stub_ko_incarnation[16];
static unsigned stub_ko_lookup_calls;
static unsigned stub_ko_mark_calls;
static ClusterSpaceDropDiskState stub_disk_state;
static unsigned stub_disk_probe_calls;

static ClusterSemanticAdmissionResult stub_r4_enter_result;
static uint64 stub_r4_formation_epoch;
static uint64 stub_r4_record_generation;
static bool stub_r4_recheck_ok;
static unsigned stub_r4_enter_calls;
static unsigned stub_r4_recheck_calls;
static unsigned stub_r4_leave_calls;
static bool stub_terminal_ok;

static void
reset_drop_retire_stubs(void)
{
	stub_ko_retired = false;
	stub_ko_tombstoned = false;
	stub_ko_locator = (RelFileLocator){ 1663, 5, 9001 };
	memcpy(stub_ko_incarnation, INC_A, sizeof(stub_ko_incarnation));
	stub_ko_lookup_calls = 0;
	stub_ko_mark_calls = 0;
	stub_disk_state = CLUSTER_SPACE_DROP_DISK_INVALID;
	stub_disk_probe_calls = 0;
	stub_r4_enter_result = CLUSTER_SEMANTIC_ADMISSION_OK;
	stub_r4_formation_epoch = 23;
	stub_r4_record_generation = 29;
	stub_r4_recheck_ok = true;
	stub_r4_enter_calls = 0;
	stub_r4_recheck_calls = 0;
	stub_r4_leave_calls = 0;
	stub_terminal_ok = true;
}

static bool
stub_drop_retired_identity(RelFileLocator locator, const uint8 incarnation[16],
						   bool *space_tombstoned_out)
{
	stub_ko_lookup_calls++;
	if (!stub_ko_retired)
		return false;
	if (!RelFileLocatorEquals(locator, stub_ko_locator)
		|| memcmp(incarnation, stub_ko_incarnation, 16) != 0)
		return false;
	if (space_tombstoned_out != NULL)
		*space_tombstoned_out = stub_ko_tombstoned;
	return true;
}

static bool
stub_drop_mark_tombstoned(RelFileLocator locator, const uint8 incarnation[16])
{
	stub_ko_mark_calls++;
	if (stub_ko_retired && RelFileLocatorEquals(locator, stub_ko_locator)
		&& memcmp(incarnation, stub_ko_incarnation, 16) == 0) {
		stub_ko_tombstoned = true;
		return true;
	}
	return false;
}

static ClusterSpaceDropDiskState
stub_drop_probe_disk(RelFileLocator locator, const uint8 expected_incarnation[16])
{
	stub_disk_probe_calls++;
	UT_ASSERT(RelFileLocatorEquals(locator, stub_ko_locator));
	UT_ASSERT_EQ(memcmp(expected_incarnation, stub_ko_incarnation, 16), 0);
	return stub_disk_state;
}

static ClusterSemanticAdmissionResult
stub_r4_enter(ClusterSemanticAdmissionToken *token)
{
	stub_r4_enter_calls++;
	if (token != NULL)
		MemSet(token, 0, sizeof(*token));
	if (stub_r4_enter_result != CLUSTER_SEMANTIC_ADMISSION_OK)
		return stub_r4_enter_result;
	if (token != NULL) {
		token->entered = true;
		token->formation_epoch = stub_r4_formation_epoch;
		token->record_generation = stub_r4_record_generation;
	}
	return CLUSTER_SEMANTIC_ADMISSION_OK;
}

static bool
stub_r4_recheck(const ClusterSemanticAdmissionToken *token)
{
	stub_r4_recheck_calls++;
	return token != NULL && token->entered && stub_r4_recheck_ok;
}

static void
stub_r4_leave(ClusterSemanticAdmissionToken *token)
{
	stub_r4_leave_calls++;
	if (token != NULL)
		token->entered = false;
}

static bool
stub_terminal_sample(const ClusterCtrcTxnKeyV1 *key pg_attribute_unused(),
					 ClusterCtrcTerminalStatus *status_out, SCN *commit_scn_out)
{
	if (!stub_terminal_ok)
		return false;
	if (status_out != NULL)
		*status_out = CTRC_TERMINAL_COMMITTED;
	if (commit_scn_out != NULL)
		*commit_scn_out = UINT64_C(500);
	return true;
}

static void
install_drop_retire_hooks(void)
{
	drop_retired_identity_hook = stub_drop_retired_identity;
	drop_mark_tombstoned_hook = stub_drop_mark_tombstoned;
	drop_probe_disk_hook = stub_drop_probe_disk;
	r4_admission_enter_hook = stub_r4_enter;
	r4_admission_recheck_hook = stub_r4_recheck;
	r4_admission_leave_hook = stub_r4_leave;
	read_driver_terminal_hook = stub_terminal_sample;
	capture_log_enabled = true;
	cluster_shared_config = true;
}

static void
make_remote_origin_identity(uint16 origin_node, uint32 xid, ClusterCtrcTxnKeyV1 *key_out,
							ClusterCtrcParticipantIdentity *id_out)
{
	MemSet(key_out, 0, sizeof(*key_out));
	key_out->format_version = CLUSTER_CTRC_FORMAT_VERSION;
	key_out->owner_instance = (uint8)(origin_node + 1);
	key_out->origin_node_id = origin_node;
	key_out->segment_id = (uint32)origin_node * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	key_out->segment_generation = 1;
	key_out->slot_offset = 0;
	key_out->slot_wrap = 1;
	key_out->xid = xid;
	key_out->cluster_epoch = test_cluster_epoch;
	key_out->system_identifier = 42;
	key_out->origin_boot_incarnation = 1101 + origin_node;
	key_out->formation_epoch = 23;
	key_out->admission_record_generation = 29;
	key_out->root_descriptor_incarnation = 43;
	key_out->root_id = 37;
	key_out->root_generation = 43;

	MemSet(id_out, 0, sizeof(*id_out));
	id_out->node_id = 0;
	id_out->boot_incarnation = 1101;
	id_out->capability_record_generation = test_capability_generation;
	id_out->formation_epoch = 23;
	id_out->admission_record_generation = 29;
}

static bool
seed_itl_receipt_for_key(const ClusterCtrcTxnKeyV1 *key,
						 const ClusterCtrcParticipantIdentity *participant_id, uint32 grant_gen,
						 uint64 seal_gen, uint64 op_id, const uint8 incarnation[16], bool needs_wal,
						 bool close_participant, ClusterCtrcReceiptHandle *handle_out)
{
	ClusterCtrcPublicationIdV1 publication = { 0 };
	ClusterCtrcTargetV1 target = { 0 };
	ClusterCtrcApplyToken token;

	publication.requester_node_id = 0;
	publication.requester_boot_incarnation = participant_id->boot_incarnation;
	publication.capability_record_generation = participant_id->capability_record_generation;
	publication.requester_backend_id = 11;
	publication.wire_request_id = 101 + op_id;
	publication.operation_id = op_id;
	publication.attempt_generation = 1;
	publication.member_ordinal = UINT16_MAX;
	publication.reference_kind = CTRC_REF_HEAP_ITL_UBA;
	publication.target_kind = CTRC_TARGET_PAGE_PENDING_ITL_SLOT;
	publication.grant_generation = grant_gen;

	target.kind = CTRC_TARGET_PAGE_PENDING_ITL_SLOT;
	target.spc_oid = 1663;
	target.db_oid = 5;
	target.rel_number = 9001;
	target.block_number = 44;
	target.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
	target.publication_own_generation = 17;
	target.publication_acquisition_epoch = 19;
	target.relation_persistence = 'p';
	target.needs_wal = needs_wal;
	target.page_operation_kind = 1;
	memcpy(target.space_incarnation, incarnation, sizeof(target.space_incarnation));

	if (cluster_ctrc_receipt_prepare_shared(key, participant_id, grant_gen, &publication, &target,
											handle_out)
		!= CLUSTER_CTRC_PREPARE_READY)
		return false;

	target.kind = CTRC_TARGET_EXACT_ITL_SLOT;
	target.itl_xid = key->xid;
	target.itl_class = 1;
	target.itl_slot_wrap = 1;
	target.uba[0] = 1;
	target.planned_predecessor_sha256[0] = 1;
	target.planned_successor_sha256[0] = 2;
	if (cluster_ctrc_receipt_apply_shared(handle_out, &target, &token)
		!= CLUSTER_CTRC_APPLY_APPLIED)
		return false;

	if (close_participant
		&& cluster_ctrc_participant_close(handle_out->participant, participant_id, grant_gen,
										  seal_gen)
			   != CLUSTER_CTRC_CLOSE_PENDING_DRAIN)
		return false;

	CtrcWorkerId = 0;
	MyBackendType = B_UNDO_CLEANER;
	MyAuxProcType = UndoCleanerProcess;
	return true;
}

static bool
seed_itl_receipt(ClusterCtrcOriginEntry *origin, uint64 op_id, const uint8 incarnation[16],
				 bool needs_wal, bool close_participant, ClusterCtrcReceiptHandle *handle_out)
{
	return seed_itl_receipt_for_key(&origin->key, &origin->touched[0], origin->grant_generation,
									origin->seal_generation, op_id, incarnation, needs_wal,
									close_participant, handle_out);
}

static bool
seed_mx_receipt_for_key(const ClusterCtrcTxnKeyV1 *key,
						const ClusterCtrcParticipantIdentity *participant_id, uint32 grant_gen,
						uint64 seal_gen, uint64 op_id, ClusterCtrcReferenceKind ref_kind,
						const uint8 incarnation[16], bool close_participant,
						ClusterCtrcReceiptHandle *handle_out)
{
	ClusterCtrcPublicationIdV1 publication = { 0 };
	ClusterCtrcTargetV1 target = { 0 };
	ClusterCtrcApplyToken token;

	publication.requester_node_id = 0;
	publication.requester_boot_incarnation = participant_id->boot_incarnation;
	publication.capability_record_generation = participant_id->capability_record_generation;
	publication.requester_backend_id = 11;
	publication.wire_request_id = 201 + op_id;
	publication.operation_id = op_id;
	publication.attempt_generation = 1;
	publication.descriptor_hash = UINT64_C(0x9988776655443322) + op_id;
	publication.member_ordinal = 0;
	publication.member_role = 1;
	publication.reference_kind = ref_kind;
	publication.target_kind = CTRC_TARGET_PAGE_PENDING_OFFNUM;
	publication.grant_generation = grant_gen;

	target.kind = CTRC_TARGET_PAGE_PENDING_OFFNUM;
	target.spc_oid = 1663;
	target.db_oid = 5;
	target.rel_number = 9001;
	target.block_number = 44;
	target.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
	target.publication_own_generation = 17;
	target.publication_acquisition_epoch = 19;
	target.relation_persistence = 'p';
	target.needs_wal = true;
	target.intended_descriptor_hash = publication.descriptor_hash;
	memcpy(target.space_incarnation, incarnation, sizeof(target.space_incarnation));

	if (cluster_ctrc_receipt_prepare_shared(key, participant_id, grant_gen, &publication, &target,
											handle_out)
		!= CLUSTER_CTRC_PREPARE_READY)
		return false;

	target.kind = CTRC_TARGET_EXACT_TID;
	target.offset_number = 4;
	target.itemid_flags = LP_NORMAL;
	target.itemid_offset = 128;
	target.itemid_length = 40;
	target.tuple_header_sha256[0] = 0x33;
	target.mx_origin_node_id = key->origin_node_id;
	target.multixact_id = 1100 + (uint32)op_id;
	target.mx_cluster_epoch = test_cluster_epoch;
	target.descriptor_hash = publication.descriptor_hash;
	target.intended_descriptor_hash = 0;
	if (ref_kind == CTRC_REF_HOT_FOLLOW_EDGE)
		target.successor_topology_sha256[0] = 0x77;
	if (cluster_ctrc_receipt_apply_shared(handle_out, &target, &token)
		!= CLUSTER_CTRC_APPLY_APPLIED)
		return false;

	if (close_participant
		&& cluster_ctrc_participant_close(handle_out->participant, participant_id, grant_gen,
										  seal_gen)
			   != CLUSTER_CTRC_CLOSE_PENDING_DRAIN)
		return false;

	CtrcWorkerId = 0;
	MyBackendType = B_UNDO_CLEANER;
	MyAuxProcType = UndoCleanerProcess;
	return true;
}

static bool
seed_mx_receipt(ClusterCtrcOriginEntry *origin, uint64 op_id, ClusterCtrcReferenceKind ref_kind,
				const uint8 incarnation[16], bool close_participant,
				ClusterCtrcReceiptHandle *handle_out)
{
	return seed_mx_receipt_for_key(&origin->key, &origin->touched[0], origin->grant_generation,
								   origin->seal_generation, op_id, ref_kind, incarnation,
								   close_participant, handle_out);
}

/*
 * U1: Retired ITL receipt discharges through the real shared cleaner without
 * entering live read scope, respects needs_wal durability coordinate, emits
 * LOG-once and freezes a valid LocalReleaseAckV1.
 */
UT_TEST(test_u1_retired_itl_receipt_discharges_and_freezes_ack)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcParticipantEntry participant_copy;
	ClusterCtrcReceipt receipt_copy;
	ClusterCtrcDurability durability;
	ClusterCtrcLocalReleaseAckV1 ack;
	uint64 pi, ri;

	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 81, INC_A, true, true, &handle));
	pi = handle.participant_index;
	ri = handle.receipt_index;

	stub_ko_retired = true;
	stub_ko_tombstoned = true;
	read_scope_enter_refused = true;
	read_driver_mode = 0;
	read_driver_calls = 0;

	/* needs_wal=true with invalid local_flush_lsn must retain instead of forging 0. */
	test_flush_lsn = InvalidXLogRecPtr;
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(read_driver_calls, 0);
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_APPLIED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 0);
	UT_ASSERT_EQ(stub_r4_enter_calls, 1);
	UT_ASSERT_EQ(stub_r4_leave_calls, 1);

	/* Once local_flush_lsn is valid, the receipt discharges and records it. */
	test_flush_lsn = UINT64_C(0x4200);
	UT_ASSERT(read_driver_next());
	UT_ASSERT_EQ(read_driver_calls, 0);
	UT_ASSERT_EQ(stub_disk_probe_calls, 0);
	UT_ASSERT_EQ(stub_r4_enter_calls, 2);
	UT_ASSERT_EQ(stub_r4_recheck_calls, 1);
	UT_ASSERT_EQ(stub_r4_leave_calls, 2);
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].state, CTRC_RECEIPT_CLEANED);
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].disposition, CTRC_RELEASE_CLEANED_ABSENT);
	UT_ASSERT_EQ(ctrc_receipt_entries()[ri].highest_local_wal_lsn, UINT64_C(0x4200));
	UT_ASSERT_EQ(ctrc_participant_entries()[pi].applied_count, 0);
	UT_ASSERT_EQ(ctrc_participant_entries()[pi].cleaned_count, 1);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_PROBE_INVALID), 0);
	UT_ASSERT_EQ(captured_drop_retire_logs, 1);
	UT_ASSERT(strstr(captured_last_errdetail, "PGRAC_FAMILY=CTRC_DROP_RETIRE ") != NULL);
	UT_ASSERT(strstr(captured_last_errdetail, "disk_state=CACHED_TOMBSTONED") != NULL);
	UT_ASSERT_EQ(held_count, 0);

	/* Freezing LocalReleaseAckV1 from the discharged receipt succeeds cleanly. */
	participant_copy = ctrc_participant_entries()[pi];
	participant_copy.state = CTRC_PARTICIPANT_ACK_READY;
	receipt_copy = ctrc_receipt_entries()[ri];
	MemSet(&durability, 0, sizeof(durability));
	durability.local_flush_lsn = UINT64_C(0x4200);
	UT_ASSERT_EQ(cluster_ctrc_participant_ack_from_snapshot(&participant_copy, &receipt_copy, 1,
															&durability, &ack),
				 CLUSTER_CTRC_ACK_RELEASED);
	UT_ASSERT_EQ(ack.cleaned_count, UINT64_C(1));
	UT_ASSERT_EQ(ack.highest_local_cleanout_lsn, UINT64_C(0x4200));
	UT_ASSERT_NE(ack.crc32c, 0);
}

/*
 * U2: Negative guards covering OPEN participant refusal, mismatched incarnation,
 * zero incarnation, non-retired KO, untombstoned pure discharge, foreign ITL
 * origin, and unverified terminal sample.
 */
UT_TEST(test_u2_negative_guards_and_open_participant_refusal)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;
	ClusterCtrcDurability durability;
	RelFileLocator locator = { 1663, 5, 9001 };

	/* 1. OPEN participant must be refused by both pure and shared discharge. */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 82, INC_A, true, false, &handle));
	UT_ASSERT_EQ(ctrc_participant_entries()[handle.participant_index].state, CTRC_PARTICIPANT_OPEN);
	MemSet(&durability, 0, sizeof(durability));
	durability.local_flush_lsn = UINT64_C(0x4200);
	durability.highest_local_lsn = UINT64_C(0x4200);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped(
					 &ctrc_participant_entries()[handle.participant_index],
					 &ctrc_receipt_entries()[handle.receipt_index], locator, INC_A, true, true,
					 &durability),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped_shared(&handle, locator, INC_A, true, true,
															   &durability, "CACHED_TOMBSTONED"),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 0);

	/* 2. Pure discharge rejects ko_drop_retired=false, space_tombstoned=false,
	 *    mismatched incarnation, and zero incarnation even when CLOSED_DRAINING. */
	UT_ASSERT_EQ(cluster_ctrc_participant_close(handle.participant, &origin->touched[0],
												origin->grant_generation, origin->seal_generation),
				 CLUSTER_CTRC_CLOSE_PENDING_DRAIN);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped(handle.participant, handle.receipt, locator,
														INC_A, false, true, &durability),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped(handle.participant, handle.receipt, locator,
														INC_A, true, false, &durability),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped(handle.participant, handle.receipt, locator,
														INC_B, true, true, &durability),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped(handle.participant, handle.receipt, locator,
														INC_ZERO, true, true, &durability),
				 CLUSTER_CTRC_DISCHARGE_RETAIN);
	UT_ASSERT_EQ(handle.receipt->state, CTRC_RECEIPT_APPLIED);

	/* 3. Driver refuses ITL receipt with different incarnation (B != A). */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 83, INC_B, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = true;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4200);
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(stub_ko_lookup_calls, 1);
	UT_ASSERT_EQ(stub_r4_enter_calls, 0);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);

	/* 4. Driver refuses ITL receipt with zero incarnation (does not even query KO). */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 84, INC_ZERO, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = true;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4200);
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(stub_ko_lookup_calls, 0);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);

	/* 5. Driver refuses ITL receipt when terminal sample is not proven. */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 85, INC_A, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = true;
	stub_terminal_ok = false;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4200);
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
	UT_ASSERT_EQ(stub_r4_enter_calls, 1);
	UT_ASSERT_EQ(stub_r4_leave_calls, 1);

	/* 6. Driver refuses ITL receipt when origin_node_id != cluster_node_id. */
	{
		ClusterCtrcTxnKeyV1 remote_key;
		ClusterCtrcParticipantIdentity local_pid;

		reset_fixture();
		reset_drop_retire_stubs();
		install_drop_retire_hooks();
		make_remote_origin_identity(2, 7086, &remote_key, &local_pid);
		UT_ASSERT(seed_itl_receipt_for_key(&remote_key, &local_pid, 7, 41, 86, INC_A, true, true,
										   &handle));
		stub_ko_retired = true;
		stub_ko_tombstoned = true;
		read_scope_enter_refused = true;
		test_flush_lsn = UINT64_C(0x4200);
		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(stub_r4_enter_calls, 1);
		UT_ASSERT_EQ(stub_r4_leave_calls, 1);
		UT_ASSERT_EQ(held_count, 0);
	}
}

/*
 * U2b: R4 semantic admission enter / epoch / generation / recheck guards and
 * exact symmetric leave on every exit path.
 */
UT_TEST(test_u2b_r4_admission_guards_and_symmetric_leave)
{
	for (unsigned fault = 0; fault < 4; fault++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle handle;

		reset_fixture();
		reset_drop_retire_stubs();
		install_drop_retire_hooks();
		origin = seed_origin(0, 1);
		UT_ASSERT(seed_itl_receipt(origin, 90 + fault, INC_A, true, true, &handle));
		stub_ko_retired = true;
		stub_ko_tombstoned = true;
		read_scope_enter_refused = true;
		test_flush_lsn = UINT64_C(0x4200);

		switch (fault) {
		case 0:
			stub_r4_enter_result = CLUSTER_SEMANTIC_ADMISSION_CLOSED;
			break;
		case 1:
			stub_r4_formation_epoch = 999;
			break;
		case 2:
			stub_r4_record_generation = 999;
			break;
		case 3:
			stub_r4_recheck_ok = false;
			break;
		}

		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 0);
		UT_ASSERT_EQ(stub_r4_enter_calls, 1);
		UT_ASSERT_EQ(stub_r4_leave_calls, fault == 0 ? 0 : 1);
		UT_ASSERT_EQ(stub_r4_recheck_calls, fault == 3 ? 1 : 0);
		UT_ASSERT_EQ(held_count, 0);
	}
}

/*
 * U3: Same locator with mixed retired (inc=A) and live (inc=B) receipts under
 * both (A, B) and (B, A) insertion orders. Only A discharges; B stays APPLIED
 * and participant never freezes prematurely.
 */
UT_TEST(test_u3_mixed_same_locator_two_incarnations_both_orders)
{
	for (unsigned order = 0; order < 2; order++) {
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle h_retired;
		ClusterCtrcReceiptHandle h_live;
		uint64 pi;
		unsigned discharged = 0;

		reset_fixture();
		reset_drop_retire_stubs();
		install_drop_retire_hooks();
		origin = seed_origin(0, 1);

		if (order == 0) {
			UT_ASSERT(seed_itl_receipt(origin, 101, INC_A, true, false, &h_retired));
			UT_ASSERT(seed_itl_receipt(origin, 102, INC_B, true, true, &h_live));
		} else {
			UT_ASSERT(seed_itl_receipt(origin, 101, INC_B, true, false, &h_live));
			UT_ASSERT(seed_itl_receipt(origin, 102, INC_A, true, true, &h_retired));
		}
		pi = h_retired.participant_index;
		UT_ASSERT_EQ(pi, h_live.participant_index);
		UT_ASSERT_EQ(ctrc_participant_entries()[pi].applied_count, 2);

		stub_ko_retired = true;
		stub_ko_tombstoned = true;
		read_scope_enter_refused = true;
		read_driver_mode = 0;
		read_driver_calls = 0;
		test_flush_lsn = UINT64_C(0x4500);

		/* Scan enough times to visit both receipts regardless of list order. */
		for (unsigned step = 0; step < 4; step++) {
			if (read_driver_next())
				discharged++;
		}
		UT_ASSERT_EQ(discharged, 1);
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_retired.receipt_index].state, CTRC_RECEIPT_CLEANED);
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_retired.receipt_index].disposition,
					 CTRC_RELEASE_CLEANED_ABSENT);
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_live.receipt_index].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(ctrc_participant_entries()[pi].applied_count, 1);
		UT_ASSERT_EQ(ctrc_participant_entries()[pi].cleaned_count, 1);
		UT_ASSERT_EQ(ctrc_participant_entries()[pi].state, CTRC_PARTICIPANT_CLOSED_DRAINING);

		/* Live receipt B still enters normal read scope once live scope is allowed. */
		read_scope_enter_refused = false;
		read_driver_mode = 1;
		read_driver_calls = 0;
		UT_ASSERT(read_driver_next());
		UT_ASSERT_EQ(read_driver_calls, 1);
		UT_ASSERT_EQ(held_count, 0);
	}
}

/*
 * U4: Peer disk probe state machine for space_tombstoned==false covering all
 * four states: LIVE_SAME (silent retry), TOMBSTONED_SAME (cache+discharge),
 * UNLINKED_EMPTY (cache+discharge), and INVALID (retain+stat+LOG-once).
 */
UT_TEST(test_u4_peer_disk_state_machine_all_four_states)
{
	ClusterCtrcOriginEntry *origin;
	ClusterCtrcReceiptHandle handle;

	/* 1. LIVE_SAME: silent retry, no INVALID stat, no LOG. */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 111, INC_A, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = false;
	stub_disk_state = CLUSTER_SPACE_DROP_DISK_LIVE_SAME;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4600);
	UT_ASSERT(!read_driver_next());
	UT_ASSERT_EQ(stub_disk_probe_calls, 1);
	UT_ASSERT_EQ(stub_ko_mark_calls, 0);
	UT_ASSERT(!stub_ko_tombstoned);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_PROBE_INVALID), 0);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_TARGET_RETAINED), 0);
	UT_ASSERT_EQ(captured_drop_invalid_logs, 0);

	/* 2. TOMBSTONED_SAME: marks KO cache true and discharges. */
	stub_disk_state = CLUSTER_SPACE_DROP_DISK_TOMBSTONED_SAME;
	UT_ASSERT(read_driver_next());
	UT_ASSERT_EQ(stub_disk_probe_calls, 2);
	UT_ASSERT_EQ(stub_ko_mark_calls, 1);
	UT_ASSERT(stub_ko_tombstoned);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_CLEANED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);
	UT_ASSERT_EQ(captured_drop_retire_logs, 1);
	UT_ASSERT(strstr(captured_last_errdetail, "disk_state=TOMBSTONED_SAME") != NULL);

	/* 3. UNLINKED_EMPTY: marks KO cache true and discharges. */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 112, INC_A, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = false;
	stub_disk_state = CLUSTER_SPACE_DROP_DISK_UNLINKED_EMPTY;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4700);
	UT_ASSERT(read_driver_next());
	UT_ASSERT_EQ(stub_disk_probe_calls, 1);
	UT_ASSERT_EQ(stub_ko_mark_calls, 1);
	UT_ASSERT(stub_ko_tombstoned);
	UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_CLEANED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);
	UT_ASSERT(strstr(captured_last_errdetail, "disk_state=UNLINKED_EMPTY") != NULL);

	/* 4. INVALID: retains receipt, increments both counters each retry, LOG-once == 1. */
	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin = seed_origin(0, 1);
	UT_ASSERT(seed_itl_receipt(origin, 113, INC_A, true, true, &handle));
	stub_ko_retired = true;
	stub_ko_tombstoned = false;
	stub_disk_state = CLUSTER_SPACE_DROP_DISK_INVALID;
	read_scope_enter_refused = true;
	test_flush_lsn = UINT64_C(0x4800);
	for (unsigned attempt = 1; attempt <= 3; attempt++) {
		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(ctrc_receipt_entries()[handle.receipt_index].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_PROBE_INVALID), attempt);
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_TARGET_RETAINED), attempt);
		UT_ASSERT_EQ(captured_drop_invalid_logs, 1);
	}
	UT_ASSERT_EQ(stub_ko_mark_calls, 0);
	UT_ASSERT(!stub_ko_tombstoned);
	UT_ASSERT(strstr(captured_last_errdetail, "PGRAC_FAMILY=CTRC_DROP_RETIRE_INVALID ") != NULL);
	UT_ASSERT_EQ(held_count, 0);
}

/*
 * U5: All four Current-MX reference kinds (including remote origin node)
 * discharge on matching incarnation A and retain on non-matching incarnation B.
 */
UT_TEST(test_u5_current_mx_all_four_reference_kinds_and_remote_origin)
{
	static const ClusterCtrcReferenceKind kinds[4]
		= { CTRC_REF_CURRENT_MX_LOCKER, CTRC_REF_CURRENT_MX_UPDATER, CTRC_REF_RECOMPOSED_SURVIVOR,
			CTRC_REF_HOT_FOLLOW_EDGE };

	for (unsigned k = 0; k < 4; k++) {
		ClusterCtrcTxnKeyV1 remote_key;
		ClusterCtrcParticipantIdentity local_pid;
		ClusterCtrcOriginEntry *origin;
		ClusterCtrcReceiptHandle h_match;
		ClusterCtrcReceiptHandle h_other;

		/* Matching incarnation A discharges (even with remote origin node). */
		reset_fixture();
		reset_drop_retire_stubs();
		install_drop_retire_hooks();
		make_remote_origin_identity(3, 7120 + k, &remote_key, &local_pid);
		UT_ASSERT(seed_mx_receipt_for_key(&remote_key, &local_pid, 7, 41, 120 + k, kinds[k], INC_A,
										  true, &h_match));
		stub_ko_retired = true;
		stub_ko_tombstoned = true;
		stub_terminal_ok = false; /* MX path must not require local TT origin sample. */
		read_scope_enter_refused = true;
		test_flush_lsn = UINT64_C(0x4900);
		UT_ASSERT(read_driver_next());
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_match.receipt_index].state, CTRC_RECEIPT_CLEANED);
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_match.receipt_index].disposition,
					 CTRC_RELEASE_CLEANED_ABSENT);
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);

		/* Different incarnation B is never discharged. */
		reset_fixture();
		reset_drop_retire_stubs();
		install_drop_retire_hooks();
		origin = seed_origin(0, 1);
		UT_ASSERT(seed_mx_receipt(origin, 130 + k, kinds[k], INC_B, true, &h_other));
		stub_ko_retired = true;
		stub_ko_tombstoned = true;
		read_scope_enter_refused = true;
		test_flush_lsn = UINT64_C(0x4900);
		UT_ASSERT(!read_driver_next());
		UT_ASSERT_EQ(ctrc_receipt_entries()[h_other.receipt_index].state, CTRC_RECEIPT_APPLIED);
		UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 0);
	}
}

/*
 * U6: Idempotency of repeated shared discharge, instance-wide LOG-once across
 * multiple receipts, exact target encoding lengths with TLV tag 14, and strict
 * space_incarnation equality in finalizes_exact helpers.
 */
UT_TEST(test_u6_idempotency_log_once_and_exact_encoding_guards)
{
	ClusterCtrcOriginEntry *origin1;
	ClusterCtrcOriginEntry *origin2;
	ClusterCtrcReceiptHandle h1;
	ClusterCtrcReceiptHandle h2;
	ClusterCtrcDurability durability;
	RelFileLocator locator = { 1663, 5, 9001 };
	uint8 encoded[CLUSTER_CTRC_TARGET_ENCODING_MAX_BYTES];
	Size encoded_len = 0;
	ClusterCtrcTargetV1 pending_itl = { 0 };
	ClusterCtrcTargetV1 exact_itl = { 0 };
	ClusterCtrcTargetV1 pending_off = { 0 };
	ClusterCtrcTargetV1 exact_tid = { 0 };
	unsigned wakes_after_first;

	reset_fixture();
	reset_drop_retire_stubs();
	install_drop_retire_hooks();
	origin1 = seed_origin(0, 1);
	origin2 = seed_origin(1, 1);
	UT_ASSERT(seed_itl_receipt(origin1, 141, INC_A, true, true, &h1));
	UT_ASSERT(seed_itl_receipt(origin2, 142, INC_A, true, true, &h2));

	MemSet(&durability, 0, sizeof(durability));
	durability.local_flush_lsn = UINT64_C(0x5000);
	durability.highest_local_lsn = UINT64_C(0x5000);

	/* First discharge transitions APPLIED -> CLEANED and logs once. */
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped_shared(&h1, locator, INC_A, true, true,
															   &durability, "CACHED_TOMBSTONED"),
				 CLUSTER_CTRC_DISCHARGE_CLEANED);
	wakes_after_first = wake_count;
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);
	UT_ASSERT_EQ(captured_drop_retire_logs, 1);

	/* Repeated discharge on already-CLEANED receipt is idempotent: no double count/wake/log. */
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped_shared(&h1, locator, INC_A, true, true,
															   &durability, "CACHED_TOMBSTONED"),
				 CLUSTER_CTRC_DISCHARGE_CLEANED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 1);
	UT_ASSERT_EQ(captured_drop_retire_logs, 1);
	UT_ASSERT_EQ(wake_count, wakes_after_first);

	/* Second distinct receipt increments stat to 2, but keeps instance LOG-once == 1. */
	UT_ASSERT_EQ(cluster_ctrc_receipt_discharge_dropped_shared(&h2, locator, INC_A, true, true,
															   &durability, "CACHED_TOMBSTONED"),
				 CLUSTER_CTRC_DISCHARGE_CLEANED);
	UT_ASSERT_EQ(cluster_ctrc_stat_get(CTRC_STAT_RECEIPT_DROP_RETIRED), 2);
	UT_ASSERT_EQ(captured_drop_retire_logs, 1);

	/* Exact target TLV lengths (with tag 14 space_incarnation): 246 / 134 / 259 / 141. */
	pending_itl.kind = CTRC_TARGET_PAGE_PENDING_ITL_SLOT;
	pending_itl.spc_oid = 1663;
	pending_itl.db_oid = 5;
	pending_itl.rel_number = 9001;
	pending_itl.relation_persistence = 'p';
	pending_itl.page_operation_kind = 1;
	memcpy(pending_itl.space_incarnation, INC_A, 16);
	UT_ASSERT(ctrc_target_encode(&pending_itl, encoded, &encoded_len));
	UT_ASSERT_EQ(encoded_len, 134);

	exact_itl = pending_itl;
	exact_itl.kind = CTRC_TARGET_EXACT_ITL_SLOT;
	exact_itl.itl_xid = 7001;
	exact_itl.itl_class = 1;
	exact_itl.uba[0] = 1;
	UT_ASSERT(ctrc_target_encode(&exact_itl, encoded, &encoded_len));
	UT_ASSERT_EQ(encoded_len, 246);

	pending_off = pending_itl;
	pending_off.kind = CTRC_TARGET_PAGE_PENDING_OFFNUM;
	pending_off.page_operation_kind = 0;
	pending_off.intended_descriptor_hash = 88;
	UT_ASSERT(ctrc_target_encode(&pending_off, encoded, &encoded_len));
	UT_ASSERT_EQ(encoded_len, 141);

	exact_tid = pending_off;
	exact_tid.kind = CTRC_TARGET_EXACT_TID;
	exact_tid.intended_descriptor_hash = 0;
	exact_tid.offset_number = 4;
	exact_tid.itemid_flags = LP_NORMAL;
	exact_tid.itemid_offset = 128;
	exact_tid.itemid_length = 40;
	exact_tid.multixact_id = 1100;
	exact_tid.descriptor_hash = 88;
	UT_ASSERT(ctrc_target_encode(&exact_tid, encoded, &encoded_len));
	UT_ASSERT_EQ(encoded_len, 259);

	/* Finalize exact helpers must reject even a 1-byte space_incarnation mismatch. */
	pending_itl.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
	pending_itl.publication_own_generation = 17;
	pending_itl.publication_acquisition_epoch = 19;
	exact_itl.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
	exact_itl.publication_own_generation = 17;
	exact_itl.publication_acquisition_epoch = 19;
	exact_itl.itl_slot_wrap = 1;
	exact_itl.planned_predecessor_sha256[0] = 1;
	exact_itl.planned_successor_sha256[0] = 2;
	UT_ASSERT(ctrc_target_itl_finalizes_exact(&pending_itl, &exact_itl));
	exact_itl.space_incarnation[15] ^= 0x01;
	UT_ASSERT(!ctrc_target_itl_finalizes_exact(&pending_itl, &exact_itl));

	{
		ClusterCtrcPublicationIdV1 mx_pub = { 0 };

		mx_pub.reference_kind = CTRC_REF_CURRENT_MX_LOCKER;
		mx_pub.target_kind = CTRC_TARGET_PAGE_PENDING_OFFNUM;
		mx_pub.descriptor_hash = 88;
		pending_off.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
		pending_off.publication_own_generation = 17;
		pending_off.publication_acquisition_epoch = 19;
		exact_tid.predecessor_page_lsn_origin_node_id = CLUSTER_CTRC_PAGE_LSN_ORIGIN_INVALID;
		exact_tid.publication_own_generation = 17;
		exact_tid.publication_acquisition_epoch = 19;
		exact_tid.tuple_header_sha256[0] = 0x33;
		exact_tid.mx_cluster_epoch = test_cluster_epoch;
		UT_ASSERT(ctrc_target_offnum_finalizes_exact(&mx_pub, &pending_off, &exact_tid));
		exact_tid.space_incarnation[0] ^= 0x01;
		UT_ASSERT(!ctrc_target_offnum_finalizes_exact(&mx_pub, &pending_off, &exact_tid));
	}
	UT_ASSERT_EQ(held_count, 0);
}

UT_TEST(test_drop_retire_observability_stat_registered)
{
	bool found_retired = false;
	bool found_invalid = false;

	for (int i = 0; i < CTRC_STAT_COUNT; i++) {
		const char *name = cluster_ctrc_stat_name((ClusterCtrcStatId)i);

		if (name != NULL && strcmp(name, "receipt_drop_retired_count") == 0)
			found_retired = true;
		if (name != NULL && strcmp(name, "receipt_drop_probe_invalid_count") == 0)
			found_invalid = true;
	}
	UT_ASSERT(found_retired);
	UT_ASSERT(found_invalid);
}

int
main(void)
{
	UT_PLAN(8);
	UT_RUN(test_u1_retired_itl_receipt_discharges_and_freezes_ack);
	UT_RUN(test_u2_negative_guards_and_open_participant_refusal);
	UT_RUN(test_u2b_r4_admission_guards_and_symmetric_leave);
	UT_RUN(test_u3_mixed_same_locator_two_incarnations_both_orders);
	UT_RUN(test_u4_peer_disk_state_machine_all_four_states);
	UT_RUN(test_u5_current_mx_all_four_reference_kinds_and_remote_origin);
	UT_RUN(test_u6_idempotency_log_once_and_exact_encoding_guards);
	UT_RUN(test_drop_retire_observability_stat_registered);
	free(CtrcShared);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

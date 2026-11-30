#define rf_side_online_plan_bind_database_v1 fixture_rf_side_online_plan_bind_database_v1
#define rf_side_online_plan_bind_sources_v1 fixture_rf_side_online_plan_bind_sources_v1
#define rf_side_online_plan_create_v1 fixture_rf_side_online_plan_create_v1
#define rf_side_online_plan_destroy_v1 fixture_rf_side_online_plan_destroy_v1
#define rf_side_online_plan_native_creation_v1 fixture_rf_side_online_plan_native_creation_v1
#define rf_side_online_plan_operation_count_v1 fixture_rf_side_online_plan_operation_count_v1
#define rf_side_online_plan_operation_v1 fixture_rf_side_online_plan_operation_v1
#define rf_side_online_plan_recovery_abort_sources_v1 fixture_rf_side_online_plan_recovery_abort_sources_v1
#define rf_side_online_plan_replay_start_matches_v1 fixture_rf_side_online_plan_replay_start_matches_v1
#define rf_side_online_plan_seal_v1 fixture_rf_side_online_plan_seal_v1
#define rf_side_online_plan_source_matches_v1 fixture_rf_side_online_plan_source_matches_v1
#define rf_side_online_production_apply_record_v1 fixture_rf_side_online_production_apply_record_v1
#define rf_side_online_production_bind_undo_v1 fixture_rf_side_online_production_bind_undo_v1
#define rf_side_online_production_owner_init_v1 fixture_rf_side_online_production_owner_init_v1
#define cluster_cold_scan_root_v1 fixture_cluster_cold_scan_root_v1
#define cluster_cold_scan_root_deadline_v1 fixture_cluster_cold_scan_root_deadline_v1
int startup_fixture_main(void);
#define main startup_fixture_main
#include "test_cluster_cold_recovery_startup.c"
#undef main
#undef rf_side_online_plan_bind_database_v1
#undef rf_side_online_plan_bind_sources_v1
#undef rf_side_online_plan_create_v1
#undef rf_side_online_plan_destroy_v1
#undef rf_side_online_plan_native_creation_v1
#undef rf_side_online_plan_operation_count_v1
#undef rf_side_online_plan_operation_v1
#undef rf_side_online_plan_recovery_abort_sources_v1
#undef rf_side_online_plan_replay_start_matches_v1
#undef rf_side_online_plan_seal_v1
#undef rf_side_online_plan_source_matches_v1
#undef rf_side_online_production_apply_record_v1
#undef rf_side_online_production_bind_undo_v1
#undef rf_side_online_production_owner_init_v1
#undef cluster_cold_scan_root_v1
#undef cluster_cold_scan_root_deadline_v1
#include "common/cluster_relmap_create.h"
#include "cluster/cluster_block_apply.h"

typedef struct StartupScanRecord {
	XLogReaderState reader;
	union { uint64 align; char bytes[BLCKSZ]; } data;
	DecodedXLogRecord decoded;
} StartupScanRecord;
/* These PAGE execution leaves must remain unreachable in this no-block test. */
ClusterBlkApplyResult cluster_block_apply_one(XLogReaderState *r, uint8 id, char *page)
{ (void)r; (void)id; (void)page; abort(); }
bool rf_page_version_present_v1(const RfPageVersionV1 *version)
{ (void)version; abort(); }
static bool emit_creation;
static unsigned registry_fault;
static bool emit_update;
static unsigned update_fault;
static bool second_update;
static unsigned extra_updates;
static unsigned real_visits, real_records;

static void scan_record(StartupScanRecord *r, uint16 thread, uint8 rmid,
					   uint8 info, XLogRecPtr begin, XLogRecPtr end, XLogRecPtr prev)
{
	memset(r, 0, sizeof(*r));
	r->reader.record = &r->decoded;
	r->reader.system_identifier = 9;
	r->reader.seg.ws_tli = 1;
	r->decoded.lsn = begin;
	r->decoded.next_lsn = end;
	r->decoded.header.xl_tot_len = SizeOfXLogRecord;
	r->reader.ReadRecPtr = begin;
	r->reader.EndRecPtr = end;
	r->reader.cluster_expected_thread_id = thread;
	r->decoded.header.xl_rmid = rmid;
	r->decoded.header.xl_info = info;
	r->decoded.header.xl_prev = prev;
	r->decoded.header.xl_scn = 23;
	r->decoded.max_block_id = -1;
	r->decoded.main_data = r->data.bytes;
}

static void scan_creation(StartupScanRecord *r)
{
	ClusterRecoveryFileIdentityV2 id = {0};
	RelMapFile map = {0};
	uint8 batch[16] = {7};
	id.kind = CLUSTER_RECOVERY_FILE_RELMAP_V2;
	id.format_id = CLUSTER_RECOVERY_FORMAT_ID_V2;
	id.format_version = CLUSTER_RECOVERY_FORMAT_VERSION_V2;
	id.system_identifier = 9;
	id.database_incarnation = 5;
	memset(id.storage_uuid, 1, 16);
	id.redo_branch_uuid[0] = 9;
	id.redo_branch_generation = 4;
	id.redo_timeline = 1;
	id.database_oid = 2000;
	id.tablespace_oid = DEFAULTTABLESPACE_OID;
	id.origin = 0;
	id.creation_generation = 11;
	id.registration_generation = 41;
	map.magic = RELMAPPER_FILEMAGIC;
	map.num_mappings = 1;
	map.mappings[0] = (RelMapping){1259, 9001};
	INIT_CRC32C(map.crc);
	COMP_CRC32C(map.crc, &map, offsetof(RelMapFile, crc));
	FIN_CRC32C(map.crc);
	if (!cluster_relmap_create_encode_v1(&id, batch, &map, r->data.bytes,
									   CLUSTER_RELMAP_CREATE_WAL_SIZE_V1)) abort();
	r->decoded.main_data_len = CLUSTER_RELMAP_CREATE_WAL_SIZE_V1;
	r->decoded.header.xl_tot_len += 5 + CLUSTER_RELMAP_CREATE_WAL_SIZE_V1;
}

static void
scan_managed_update(StartupScanRecord *r, unsigned ordinal)
{
	ClusterRecoveryFileIdentityV2 id = registry_entries[0].expected;
	ClusterRelmapV2Image intent = {0};
	uint16 thread = r->reader.cluster_expected_thread_id;
	RelMapFile *map = &intent.committed;
	id.database_oid += ordinal;
	if (thread == 2 && update_fault != 5)
		id.database_oid += extra_updates + 1;
	intent.identity = (ClusterRelmapV2Namespace){9, 5, id.database_oid, false};
	intent.committed_generation = 7;
	intent.pending_generation = 8;
	intent.pending_owner = (ClusterRelmapV2Owner){.node = thread - 1, .top_full_xid = UINT64CONST(0x100000123),
		.membership_epoch = 4, .admitted_incarnation = update_fault == 3 ? 12 : 10 + thread,
		.boot_incarnation = 19};
	map->magic = RELMAPPER_FILEMAGIC;
	map->num_mappings = 1;
	map->mappings[0] = (RelMapping){1259, 9010};
	INIT_CRC32C(map->crc);
	COMP_CRC32C(map->crc, map, offsetof(RelMapFile, crc));
	FIN_CRC32C(map->crc);
	intent.pending = *map;
	intent.pending.mappings[0].mapfilenumber++;
	INIT_CRC32C(intent.pending.crc);
	COMP_CRC32C(intent.pending.crc, &intent.pending, offsetof(RelMapFile, crc));
	FIN_CRC32C(intent.pending.crc);
	if (!cluster_relmap_wal_encode_intent_v2(&id, &intent, r->data.bytes, CLUSTER_RELMAP_FILE_SIZE_V2))
		abort();
	r->decoded.header.xl_xid = (TransactionId)intent.pending_owner.top_full_xid;
	r->decoded.main_data_len = CLUSTER_RELMAP_FILE_SIZE_V2;
	r->decoded.header.xl_tot_len += 5 + CLUSTER_RELMAP_FILE_SIZE_V2;
}

ClusterControlRootResult
cluster_control_root_recovery_visit(const ClusterControlRootSnapshot *root,
	const ClusterControlRootReadToken *token, ClusterWalRecordVisitor visit,
	void *arg, ClusterWalTailObservation *out)
{
	StartupScanRecord r;
	uint16 t = root->identity.origin_thread_id;
	unsigned extra = t == 1 ? extra_updates : 0;
	XLogRecPtr checkpoint = 0x1800 + (XLogRecPtr)extra * 0x1000;
	if (memcmp(root, &roots[t], sizeof(*root)) ||
		memcmp(token, &tokens[t], sizeof(*token))) return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	UT_ASSERT(!registry_cf_held);
	++real_visits;
	if (registry_fault == 1 && real_visits == 1) registry_drift = true;
	if (registry_fault == 2 && real_visits == 1) registry_entries[0].batch_uuid[0] ^= 1;
	if (registry_fault == 3 && real_visits == 1) source_result[2] = CLUSTER_CONTROL_ROOT_IO_ERROR;
	scan_record(&r, t, RM_XLOG_ID, XLOG_NOOP, 0x100, 0x800, 0x10);
	++real_records;
	if (!visit(&r.reader, arg)) return CLUSTER_CONTROL_ROOT_IO_ERROR;
	scan_record(&r, t, emit_creation && t == 1 ? RM_RELMAP_ID : RM_XLOG_ID,
		emit_creation && t == 1 ? XLOG_RELMAP_CREATE_V1 : XLOG_NOOP,
		0x800, 0x1800, 0x100);
	if (emit_creation && t == 1) scan_creation(&r);
	if (emit_update && (t == 1 || (t == 2 && second_update))) {
		r.decoded.header.xl_rmid = RM_RELMAP_ID;
		r.decoded.header.xl_info = XLOG_RELMAP_UPDATE_V2;
		scan_managed_update(&r, 0);
	}
	++real_records;
	if (!visit(&r.reader, arg)) return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (emit_update && t == 1) {
		if (update_fault == 6)
			registry_drift = true;
		if (update_fault == 7)
			pg_re_throw();
	}
	for (unsigned i = 1; i <= extra; ++i) {
		XLogRecPtr begin = 0x800 + (XLogRecPtr)i * 0x1000;
		scan_record(&r, t, RM_RELMAP_ID, XLOG_RELMAP_UPDATE_V2, begin, begin + 0x1000, begin - 0x1000);
		scan_managed_update(&r, i);
		++real_records;
		if (!visit(&r.reader, arg)) return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	scan_record(&r, t, RM_XLOG_ID, XLOG_CHECKPOINT_ONLINE, checkpoint, checkpoint + 0x800, checkpoint - 0x1000);
	native_checkpoint[t].checkpoint.redo = native_redo[t];
	memcpy(r.data.bytes, &native_checkpoint[t].checkpoint, sizeof(CheckPoint));
	r.decoded.main_data_len = sizeof(CheckPoint);
	r.decoded.header.xl_tot_len += 2 + sizeof(CheckPoint);
	++real_records;
	if (!visit(&r.reader, arg)) return CLUSTER_CONTROL_ROOT_IO_ERROR;
	memset(out, 0, sizeof(*out));
	out->complete_end = checkpoint + 0x800;
	out->last_record_start = checkpoint;
	out->records = 3 + extra;
	out->database_incarnation = 5;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_control_root_recovery_visit_deadline_v1(const ClusterControlRootSnapshot *root,
	const ClusterControlRootReadToken *token, ClusterWalRecordVisitor visit,
	void *arg, ClusterWalTailObservation *out, uint64 deadline)
{
	(void) deadline;
	return cluster_control_root_recovery_visit(root, token, visit, arg, out);
}

static ClusterColdTypedV1 *real_prepare(bool create)
{
	fixture();
	registry_probe_active = prepare_probe_active = true;
	prepare_probe_now = prepare_probe_deadline = 0;
	prepare_probe_expire = prepare_probe_checkpoints = prepare_probe_seen = 0;
	prepare_probe_census_read = false;
	prepare_probe_typed = NULL;
	cluster_shared_config = true;
	MyBackendType = B_STARTUP;
	MyAuxProcType = StartupProcess;
	registry_managed = registry_ok = registry_unlock_ok = true;
	registry_error = registry_drift = registry_cf_held = false;
	registry_publishes = registry_locks = registry_releases = registry_checks = 0;
	registry_count = create ? 1 : 0;
	memset(registry_entries, 0, sizeof(registry_entries));
	/* Independent preexisting persistent registration, never decoded from WAL. */
	registry_entries[0].expected = (ClusterRecoveryFileIdentityV2){
		.kind=CLUSTER_RECOVERY_FILE_RELMAP_V2,
		.format_id=CLUSTER_RECOVERY_FORMAT_ID_V2, .format_version=CLUSTER_RECOVERY_FORMAT_VERSION_V2,
		.system_identifier=9, .database_incarnation=5, .redo_branch_generation=4,
		.redo_timeline=1, .database_oid=2000, .tablespace_oid=DEFAULTTABLESPACE_OID,
		.creation_generation=11, .registration_generation=41};
	memset(registry_entries[0].expected.storage_uuid, 1, 16);
	registry_entries[0].expected.redo_branch_uuid[0]=9;
	registry_entries[0].batch_uuid[0]=7;
	registry_file_count = emit_update && update_fault != 1 ? 1 : 0;
	registry_files[0] = registry_entries[0].expected;
	if (update_fault == 2) ++registry_files[0].creation_generation;
	if (update_fault == 4 || (second_update && update_fault != 5)) {
		registry_files[1] = registry_files[0];
		if (second_update)
			++registry_files[1].database_oid;
		++registry_file_count;
	}
	for (unsigned i = 0; i < extra_updates; ++i) {
		registry_files[registry_file_count] = registry_files[registry_file_count - 1];
		++registry_files[registry_file_count].database_oid;
		++registry_file_count;
	}
	memset(&registry_reference, 0, sizeof(registry_reference));
	if (registry_fault == 4) registry_count = 0;
	if (registry_fault == 5) registry_entries[0].batch_uuid[0] ^= 1;
	if (registry_fault == 6) registry_unlock_ok = false;
	if (registry_fault == 7) registry_error = true;
	emit_creation = create;
	native_side_complete_claims = true;
	real_visits = real_records = 0;
	for (uint16 t = 1; t <= NROOTS; ++t) {
		native_checkpoint[t].checkpoint_start = 0x1800 + (t == 1 ? extra_updates * 0x1000 : 0);
		native_checkpoint[t].checkpoint.PrevTimeLineID = 1;
		native_checkpoint[t].checkpoint.redo = native_redo[t];
		roots[t].tail_last_record_lsn = native_checkpoint[t].checkpoint_start;
		roots[t].validated_tail_lsn_exclusive = roots[t].tail_last_record_lsn + 0x800;
	}
	return prepare(0x800);
}
UT_TEST(original_prepare_real_scan_control)
{
	ClusterColdTypedV1 *typed = real_prepare(false);
	printf("# control refusal=%u scans=%u records=%u detail=%s\n",
		typed->refusal, real_visits, real_records, typed->refusal_detail);
	UT_ASSERT_EQ(typed->refusal, CLUSTER_COLD_OK);
	UT_ASSERT(real_visits > 0);
	cluster_cold_typed_destroy_v1(&typed);
}
UT_TEST(original_prepare_complete_creation)
{
	ClusterColdTypedV1 *typed = real_prepare(true);
	ClusterControlNativeTableInfoV2 table = {0};
	printf("# creation refusal=%u scans=%u records=%u detail=%s\n",
		typed->refusal, real_visits, real_records, typed->refusal_detail);
	/* Frozen intended behavior. Independent registry declaration, execution
	 * barrier and final owner conjunction are still absent from this parent. */
	UT_ASSERT_EQ(typed->refusal, CLUSTER_COLD_OK);
	UT_ASSERT_EQ(real_visits, 3);
	UT_ASSERT_EQ(real_records, 9);
	UT_ASSERT_EQ(registry_publishes, 1);
	UT_ASSERT_EQ(registry_locks, registry_releases);
	UT_ASSERT_NOT_NULL(typed->plan);
	if (typed->plan) UT_ASSERT_EQ(typed->plan->relmap_create_count, 1);
	UT_ASSERT(cluster_cold_typed_native_table_v2(typed, &table));
	UT_ASSERT_EQ(table.table_generation, 17);
	registry_cf_held = true;
	UT_ASSERT(cluster_cold_typed_native_registry_current_locked_v2(typed));
	registry_entries[0].batch_uuid[0] ^= 1;
	UT_ASSERT(!cluster_cold_typed_native_registry_current_locked_v2(typed));
	registry_cf_held = false;
	cluster_cold_typed_destroy_v1(&typed);
}
UT_TEST(original_prepare_registry_drift_refuses_without_rebase)
{
	for (registry_fault = 1; registry_fault <= 3; ++registry_fault) {
		ClusterColdTypedV1 *typed = real_prepare(true);
		UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(registry_publishes, 1);
		UT_ASSERT_EQ(registry_locks, registry_releases);
		UT_ASSERT(!registry_cf_held);
		cluster_cold_typed_destroy_v1(&typed);
	}
	registry_fault = 0;
}
UT_TEST(original_prepare_missing_registration_and_uncertain_release_keep_debt)
{
	for (registry_fault = 4; registry_fault <= 6; ++registry_fault) {
		ClusterColdTypedV1 *typed = real_prepare(true);
		UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(registry_locks, registry_releases);
		UT_ASSERT_EQ(registry_cf_held, registry_fault == 6);
		if (registry_fault == 6) UT_ASSERT_EQ(real_visits, 0);
		cluster_cold_typed_destroy_v1(&typed);
		registry_cf_held = false; /* Only fixture teardown, never product retry. */
	}
	registry_fault = 0;
}
UT_TEST(original_prepare_error_revokes_without_scanning_or_retry)
{
	volatile bool threw = false;
	registry_fault = 7;
	PG_TRY(); { (void)real_prepare(true); }
	PG_CATCH(); { threw = true; } PG_END_TRY();
	UT_ASSERT(threw);
	UT_ASSERT(prepare_probe_typed != NULL);
	UT_ASSERT_EQ(prepare_probe_typed->refusal, CLUSTER_COLD_SOURCE_GAP);
	UT_ASSERT_EQ(real_visits, 0);
	UT_ASSERT_EQ(registry_locks, registry_releases);
	UT_ASSERT(!registry_cf_held);
	cluster_cold_typed_destroy_v1(&prepare_probe_typed);
	registry_fault = 0;
}
/* Control metadata remains a leaf here; the actual ROOT publisher and exact
 * token/control receipt producer run in test_cluster_control_relmap_creation. */
static ClusterColdTypedV1 *prepare_confirm_delta(void)
{
	ClusterColdTypedV1 *t = real_prepare(true);
	InRecovery = true;
	restart_ref = t->sources[0];
	cluster_cold_replay_window_enter_v1();
	confirm_typed = t;
	UT_ASSERT_EQ(t->refusal, CLUSTER_COLD_OK);
	confirm_before = t->native_registry->inventory->info;
	confirm_after = confirm_before;
	confirm_after.table_generation++;
	confirm_after.control.root_pair_sha256[0] = 0x91;
	confirm_after.control.registry_reference[0] = 0x92;
	registry_reference = confirm_after.control;
	registry_drift = true;
	registry_cf_held = true;
	create_barrier_suspended = create_barrier_probe_active = true;
	confirm_metadata_ok = true;
	confirm_install_ok = true;
	confirm_install_error = false;
	confirm_installs = 0;
	return t;
}
static void finish_confirm_delta(ClusterColdTypedV1 **typed)
{
	create_barrier_suspended = create_barrier_probe_active = false;
	registry_cf_held = false;
	cluster_cold_replay_window_leave_v1();
	InRecovery = false;
	cluster_cold_typed_destroy_v1(typed);
}
UT_TEST(post_confirm_exact_delta_keeps_original_prepare_baseline)
{
	ClusterColdTypedV1 *typed = prepare_confirm_delta();
	ClusterControlRelmapReferenceV2 original = typed->native_registry->inventory->info.control;
	ClusterControlNativeTableInfoV2 table;
	UT_ASSERT(!cluster_cold_typed_native_registry_current_locked_v2(typed));
	UT_ASSERT(cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
		(void *)&fixture_context, 73, &registry_entries[0].expected,
		registry_entries[0].batch_uuid, (void *)&confirm_fixture));
	UT_ASSERT_EQ(confirm_installs, 1);
	UT_ASSERT(cluster_cold_typed_native_registry_current_locked_v2(typed));
	UT_ASSERT(cluster_cold_typed_native_table_v2(typed, &table));
	UT_ASSERT_EQ(table.table_generation, 18);
	UT_ASSERT(!memcmp(&original, &typed->native_registry->inventory->info.control, sizeof(original)));
	UT_ASSERT(cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
		(void *)&fixture_context, 73, &registry_entries[0].expected,
		registry_entries[0].batch_uuid, (void *)&confirm_fixture));
	UT_ASSERT_EQ(confirm_installs, 1);
	registry_reference.registry_reference[1] ^= 1;
	UT_ASSERT(!cluster_cold_typed_native_registry_current_locked_v2(typed));
	UT_ASSERT(!memcmp(&original, &typed->native_registry->inventory->info.control, sizeof(original)));
	finish_confirm_delta(&typed);
}
UT_TEST(unproved_confirm_delta_revokes_without_rebasing)
{
	ClusterColdTypedV1 *typed = prepare_confirm_delta();
	ClusterControlRelmapReferenceV2 original = typed->native_registry->inventory->info.control;
	confirm_metadata_ok = false;
	UT_ASSERT(!cluster_cold_typed_relmap_create_accept_delta_v2(typed,
		(void *)&fixture_context, 73, 0, (void *)&confirm_fixture));
	UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
	UT_ASSERT(!memcmp(&original, &typed->native_registry->inventory->info.control, sizeof(original)));
	finish_confirm_delta(&typed);
}
UT_TEST(confirmation_requires_original_exact_identity_and_batch)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		ClusterColdTypedV1 *typed = prepare_confirm_delta();
		ClusterColdRelmapCreateExpectedV1 original = registry_entries[0], changed = original;
		if (fault) changed.batch_uuid[0] ^= 1;
		else changed.expected.object_id++;
		UT_ASSERT(!cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
			(void *)&fixture_context, 73, &changed.expected, changed.batch_uuid,
			(void *)&confirm_fixture));
		UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(typed->native_registry->confirm_count, 0);
		UT_ASSERT(!memcmp(&typed->native_registry->entries[0], &original, sizeof(original)));
		finish_confirm_delta(&typed);
	}
}
UT_TEST(final_install_refusal_or_error_cannot_append_confirmation)
{
	for (unsigned error = 0; error < 2; ++error) {
		ClusterColdTypedV1 *typed = prepare_confirm_delta();
		ClusterControlRelmapReferenceV2 original = typed->native_registry->inventory->info.control;
		volatile bool threw = false, accepted = false;
		confirm_install_ok = false;
		confirm_install_error = error != 0;
		PG_TRY();
		{
			accepted = cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
				(void *)&fixture_context, 73, &registry_entries[0].expected,
				registry_entries[0].batch_uuid, (void *)&confirm_fixture);
		}
		PG_CATCH(); { threw = true; } PG_END_TRY();
		UT_ASSERT(!accepted);
		UT_ASSERT_EQ(threw, error != 0);
		UT_ASSERT_EQ(confirm_installs, 1);
		UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(typed->native_registry->confirm_count, 0);
		UT_ASSERT(!memcmp(&original, &typed->native_registry->inventory->info.control, sizeof(original)));
		/* Reentry cannot call H again or consume the borrowed confirmation. */
		UT_ASSERT(!cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
			(void *)&fixture_context, 73, &registry_entries[0].expected,
			registry_entries[0].batch_uuid, (void *)&confirm_fixture));
		UT_ASSERT_EQ(confirm_installs, 1);
		finish_confirm_delta(&typed);
	}
}
UT_TEST(confirmed_receipts_outlive_original_fence_cleanup)
{
	for (unsigned fault = 0; fault < 2; ++fault) {
		ClusterColdTypedV1 *typed = prepare_confirm_delta();
		volatile bool threw = false;
		unsigned destroyed = tx_fences_destroyed;
		UT_ASSERT(cluster_cold_typed_relmap_create_accept_confirmation_v2(typed,
			(void *)&fixture_context, 73, &registry_entries[0].expected,
			registry_entries[0].batch_uuid, (void *)&confirm_fixture));
		typed->tx_fence = (void *)&fixture_context;
		tx_fence_confirm_cleanup_observer = typed;
		tx_fence_confirm_release_ok = fault == 0;
		PG_TRY(); { cluster_cold_typed_destroy_v1(&typed); }
		PG_CATCH(); { threw = true; } PG_END_TRY();
		UT_ASSERT_EQ(threw, fault != 0);
		if (fault) {
			UT_ASSERT(typed != NULL && typed->plan != NULL && typed->replay_roots != NULL);
			UT_ASSERT_EQ(typed->native_registry->confirm_count, 1);
			UT_ASSERT_EQ(tx_fences_destroyed, destroyed);
			/* The fixture alone retires the fake owner after simulated FATAL. */
			typed->tx_fence = NULL;
		} else {
			UT_ASSERT(typed == NULL);
			UT_ASSERT_EQ(tx_fences_destroyed, destroyed + 1);
		}
		tx_fence_confirm_cleanup_observer = NULL;
		tx_fence_confirm_release_ok = true;
		finish_confirm_delta(&typed);
	}
}

UT_TEST(original_prepare_binds_managed_update_to_saved_birth_and_writer)
{
	ClusterColdTypedV1 *typed;
	ClusterColdHandshakeV1 wired = {true, true, true, true, true, true};
	char reason[512];
	emit_update = second_update = true;
	extra_updates = CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS - 1;
	typed = real_prepare(false);
	UT_ASSERT_EQ(typed->refusal, CLUSTER_COLD_OK);
	UT_ASSERT_EQ(real_records, 9 + extra_updates);
	UT_ASSERT_EQ(typed->plan->relmap_count, 2 + extra_updates);
	if (typed->plan->relmap_count == 2 + extra_updates) {
		const ColdRelmapInput *entry = &typed->plan->relmap_inputs[0];
		UT_ASSERT(entry->captured && !entry->applied);
		UT_ASSERT_EQ(entry->input.staged.pending_owner.wal_end, 0x1800);
		UT_ASSERT_EQ(entry->input.staged.committed.mappings[0].mapfilenumber, 9010);
		UT_ASSERT_EQ(entry->input.staged.pending.mappings[0].mapfilenumber, 9011);
		UT_ASSERT_EQ(entry->input.file_identity.creation_generation, 11);
		UT_ASSERT_EQ(entry->input.source.claim.identity.origin_owner_incarnation, 11);
		UT_ASSERT_EQ(rf_side_online_plan_relmap_count_v1(typed->side_plans[0], &typed->sources[0]), 1 + extra_updates);
		entry += 1 + extra_updates;
		UT_ASSERT(entry->captured && !entry->applied && entry->input.file_identity.origin == 0);
		UT_ASSERT_EQ(entry->input.file_identity.database_oid, 2001 + extra_updates);
		UT_ASSERT_EQ(entry->input.staged.pending_owner.node, 1);
		UT_ASSERT_EQ(rf_side_online_plan_relmap_count_v1(typed->side_plans[1], &typed->sources[1]), 1);
	}
	UT_ASSERT(cluster_cold_typed_ready_v1(typed, &wired, reason, sizeof(reason)));
	{
		ClusterColdHandshakeV1 incomplete = wired;
		char tiny[1];
		incomplete.side_owners = false;
		UT_ASSERT(!cluster_cold_typed_ready_v1(typed, &incomplete, tiny, sizeof(tiny)));
		UT_ASSERT_EQ(tiny[0], 0);
	}
	UT_ASSERT(cluster_cold_plan_relmap_recovery_held_v1(typed->plan));
	if (typed->plan->relmap_recovery) {
		ClusterRelmapRecoveryPins *pins = typed->plan->relmap_recovery;
		UT_ASSERT_EQ(pins->count, 2 + extra_updates);
		UT_ASSERT_EQ(pins->expected, 2 + extra_updates);
		UT_ASSERT(!pins->restored && !pins->staged[0] && !pins->staged[1]);
		UT_ASSERT_NOT_NULL(pins->segments);
		if (pins->segments)
			UT_ASSERT_EQ(pins->segments->images[0].pending_owner.wal_end, 0x1800);
		/* An unpublished carrier survives normal cleanup. End this fixture
		 * by releasing its local storage only after asserting that result. */
		cluster_cold_typed_destroy_v1(&typed);
		UT_ASSERT(typed != NULL);
		pins->count = 0;
	}
	cluster_cold_typed_destroy_v1(&typed);
	emit_update = second_update = false;
	extra_updates = registry_file_count = 0;
}
UT_TEST(original_prepare_refuses_missing_wrong_or_ambiguous_managed_birth_and_wrong_writer)
{
	emit_update = true;
	for (update_fault = 1; update_fault <= 5; ++update_fault) {
		ClusterColdTypedV1 *typed;
		second_update = update_fault == 5;
		typed = real_prepare(false);
		UT_ASSERT(typed->refusal != CLUSTER_COLD_OK);
		UT_ASSERT_EQ(registry_locks, registry_releases);
		UT_ASSERT_EQ(real_records, second_update ? 5 : 2);
		cluster_cold_typed_destroy_v1(&typed);
	}
	update_fault = registry_file_count = 0;
	emit_update = second_update = false;
}
UT_TEST(original_prepare_revokes_saved_update_on_late_registry_drift_or_scan_error)
{
	emit_update = true;
	for (update_fault = 6; update_fault <= 7; ++update_fault) {
		volatile bool threw = false;
		ClusterColdTypedV1 *typed;
		PG_TRY();
		{
			(void) real_prepare(false);
		}
		PG_CATCH();
		{
			threw = true;
		}
		PG_END_TRY();
		typed = prepare_probe_typed;
		UT_ASSERT_EQ(threw, update_fault == 7);
		UT_ASSERT(typed && typed->refusal != CLUSTER_COLD_OK);
		if (typed && typed->plan) {
			UT_ASSERT_EQ(typed->plan->relmap_count, 1);
			UT_ASSERT(typed->plan->relmap_inputs[0].captured);
			UT_ASSERT(!typed->plan->relmap_scan_owner && !typed->plan->relmap_recovery);
			UT_ASSERT(typed->plan->relmap_failed && typed->plan->phase == COLD_PHASE_FAILED);
		}
		UT_ASSERT(!registry_cf_held && registry_locks == registry_releases);
		cluster_cold_typed_destroy_v1(&prepare_probe_typed);
	}
	update_fault = registry_file_count = 0;
	emit_update = false;
}

int main(void)
{
	UT_PLAN(13);
	UT_RUN(confirmed_receipts_outlive_original_fence_cleanup);
	UT_RUN(final_install_refusal_or_error_cannot_append_confirmation);
	UT_RUN(confirmation_requires_original_exact_identity_and_batch);

	UT_RUN(original_prepare_binds_managed_update_to_saved_birth_and_writer);
	UT_RUN(original_prepare_refuses_missing_wrong_or_ambiguous_managed_birth_and_wrong_writer);
	UT_RUN(original_prepare_revokes_saved_update_on_late_registry_drift_or_scan_error);
	UT_RUN(original_prepare_real_scan_control);
	UT_RUN(original_prepare_complete_creation);
	UT_RUN(original_prepare_registry_drift_refuses_without_rebase);
	UT_RUN(original_prepare_missing_registration_and_uncertain_release_keep_debt);
	UT_RUN(original_prepare_error_revokes_without_scanning_or_retry);
	UT_RUN(post_confirm_exact_delta_keeps_original_prepare_baseline);
	UT_RUN(unproved_confirm_delta_revokes_without_rebasing);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

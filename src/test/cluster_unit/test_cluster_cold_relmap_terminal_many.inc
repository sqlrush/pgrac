/*-------------------------------------------------------------------------
 * test_cluster_cold_relmap_terminal_many.inc
 *     Complete native terminal batches span more than one receipt page.
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_cold_relmap_terminal_many.inc
 * NOTES
 *     Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md
 *-------------------------------------------------------------------------
 */
extern bool test_terminal_digest_binds_registration(const ClusterColdPlanV1 *, uint32 slot);

static ColdRelmapInput *terminal_many_inputs;
static ClusterRelmapRecoverySegment *terminal_many_overflow;
static uint32 terminal_many_count, terminal_many_creation_count;

static void
terminal_many_setup(uint32 count, bool aborted)
{
	int fd;
	UT_ASSERT(count > 1 && count <= 129);
	terminal_namespace_count = count;
	terminal_namespace_images = calloc(count, sizeof(*terminal_namespace_images));
	terminal_namespace_records = calloc(count, sizeof(*terminal_namespace_records));
	terminal_many_inputs = calloc(count, sizeof(*terminal_many_inputs));
	terminal_many_count = count;
	if (cold_cohort_shape == COLD_COHORT_FOUNDER_FOREIGN_EMPTY)
		cold_original_feed = terminal_managed_side_feed;
#ifdef TEST_TERMINAL_REAL_START
	/* The original Start bridge intentionally retains its creation refusal.
	 * Its batch starts pending-only; the other target tests the mixed plan. */
	terminal_setup(aborted);
	terminal_many_creation_count = 0;
#else
	pending_terminal_setup(aborted);
	terminal_many_creation_count = 1;
#endif
	cold_original_feed = NULL;
	terminal_namespace_count = 0;
	fd = open(test_root, O_RDONLY | O_DIRECTORY); UT_ASSERT(fd >= 0);
	for (uint32 i = 0; i < count; ++i) {
		ClusterRelmapRecoverySegment *segment = NULL;
		char path[MAXPGPATH];
		terminal_many_inputs[i] = terminal_input;
		terminal_many_inputs[i].input.staged = terminal_namespace_images[i];
		terminal_many_inputs[i].input.frame.read_rec_ptr = terminal_namespace_records[i].record_start;
		terminal_many_inputs[i].input.frame.end_rec_ptr = terminal_namespace_records[i].exclusive_end;
		if (terminal_namespace_managed(i)) {
			ClusterColdRelmapInputV1 *in = &terminal_many_inputs[i].input;
			in->frame.info = XLOG_RELMAP_UPDATE_V2;
			in->frame.source_xid = 99;
			in->frame.record_crc = terminal_namespace_records[i].record_crc;
			in->file_identity = terminal_file_identity(&in->source, in->staged.identity.dbid, 91);
		}
		if (i != 0) {
			snprintf(path, sizeof(path), "base/%u", terminal_namespace_images[i].identity.dbid);
			UT_ASSERT_EQ(mkdirat(fd, path, 0700), 0);
			for (unsigned copy = 0; copy < 2; ++copy) {
				snprintf(path, sizeof(path), "base/%u/pgrac_relmap_authority%s",
					terminal_namespace_images[i].identity.dbid, copy == 0 ? "" : ".bak");
				if (terminal_namespace_managed(i)) {
					uint8 bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
					const ClusterColdRelmapInputV1 *in = &terminal_many_inputs[i].input;
					int file = openat(fd, path, O_WRONLY | O_CREAT | O_EXCL, 0600);
					UT_ASSERT(file >= 0);
					UT_ASSERT(cluster_relmap_file_encode_v2(&in->file_identity, &in->staged, bytes, sizeof(bytes)));
					UT_ASSERT_EQ(write(file, bytes, sizeof(bytes)), sizeof(bytes));
					UT_ASSERT_EQ(close(file), 0);
				} else
					relmap_census_file(fd, path, &terminal_namespace_images[i]);
			}
		}
		if (i < 64) {
			terminal_pins.images[i] = terminal_namespace_images[i];
			terminal_pins.attempted[i] = terminal_pins.staged[i] = true;
		} else {
			ClusterRelmapRecoverySegment **at = &terminal_pins.segments;
			uint32 index = (i - 64) % 64;
			for (uint32 n = 0; n < (i - 64) / 64; ++n) at = &(*at)->next;
			if (*at == NULL) *at = calloc(1, sizeof(**at));
			segment = *at;
			segment->images[index] = terminal_namespace_images[i];
			segment->attempted[index] = segment->staged[index] = true;
		}
	}
	UT_ASSERT_EQ(close(fd), 0);
	terminal_many_overflow = terminal_pins.segments;
	terminal_pins.expected = terminal_pins.count = count;
	terminal_plan.relmap_count = terminal_plan.relmap_input_capacity = count;
	terminal_plan.relmap_inputs = terminal_many_inputs;
}

static bool
terminal_many_leave(void)
{
#ifdef TEST_TERMINAL_REAL_START
	return terminal_bind_original_start();
#else
	terminal_leave();
	return true;
#endif
}

static void
terminal_many_done(void)
{
	int fd = open(test_root, O_RDONLY | O_DIRECTORY);
	UT_ASSERT(fd >= 0);
	for (uint32 i = 1; i < terminal_many_count; ++i) {
		char path[MAXPGPATH];
		for (unsigned copy = 0; copy < 2; ++copy) {
			snprintf(path, sizeof(path), "base/%u/pgrac_relmap_authority%s",
				terminal_namespace_images[i].identity.dbid, copy == 0 ? "" : ".bak");
			UT_ASSERT_EQ(unlinkat(fd, path, 0), 0);
		}
		snprintf(path, sizeof(path), "base/%u", terminal_namespace_images[i].identity.dbid);
		UT_ASSERT_EQ(unlinkat(fd, path, AT_REMOVEDIR), 0);
	}
	UT_ASSERT_EQ(close(fd), 0);
	terminal_done();
	while (terminal_many_overflow != NULL) {
		ClusterRelmapRecoverySegment *next = terminal_many_overflow->next;
		free(terminal_many_overflow); terminal_many_overflow = next;
	}
	terminal_pins.segments = NULL;
	free(terminal_many_inputs); free(terminal_namespace_images); free(terminal_namespace_records);
	terminal_many_inputs = NULL; terminal_namespace_images = NULL; terminal_namespace_records = NULL;
	terminal_many_count = 0;
	managed_namespace_index = 0;
	managed_namespace_batch = false;
	cold_cohort_shape = 0;
}

UT_TEST(test_managed_terminal_uses_original_wal_and_file_birth)
{
	for (unsigned fault = 0; fault < 4; ++fault) {
		ClusterColdRelmapTerminalPageV2 *page = calloc(1, sizeof(*page));
		ClusterColdRelmapTerminalCheckV1 *v1 = calloc(1, sizeof(*v1));
		bool captured;
		uint32 slot = fault == 3 ? 64 : 1;

		managed_namespace_index = slot;
		managed_wal_birth = fault == 1 ? 90 : 91;
		terminal_many_setup(slot + 1, fault == 3);
		if (fault == 2) ++terminal_many_inputs[slot].input.frame.record_crc;
		captured = cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence);
		UT_ASSERT_EQ(captured, fault == 0 || fault == 3);
		if (captured) {
			bool entered = terminal_many_leave();
			UT_ASSERT(test_terminal_digest_binds_registration(&terminal_plan, slot));
			UT_ASSERT(entered);
			if (entered) {
				UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 0, v1));
				memset(page, 0xa5, sizeof(*page));
				UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
				UT_ASSERT_EQ(memcmp(v1, &page->terminal, sizeof(*v1)), 0);
				UT_ASSERT(terminal_segment_empty(&page->files[0], sizeof(page->files[0])));
				UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, slot, page));
				UT_ASSERT_EQ(page->terminal.offset, slot);
				UT_ASSERT_EQ(page->terminal.total_count, slot + 1);
				UT_ASSERT_EQ(page->terminal.count, 1);
				UT_ASSERT_EQ(page->terminal.entries[0].status, fault == 3 ? TRANSACTION_STATUS_ABORTED : TRANSACTION_STATUS_COMMITTED);
				UT_ASSERT_EQ(memcmp(page->terminal.digest, v1->digest, sizeof(v1->digest)), 0);
				UT_ASSERT_EQ(memcmp(&page->files[0], &terminal_many_inputs[slot].input.file_identity, sizeof(page->files[0])), 0);
				UT_ASSERT(terminal_segment_empty(page->files + 1, sizeof(page->files) - sizeof(page->files[0])));
				++terminal_many_inputs[slot].input.file_identity.creation_generation;
				UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
				UT_ASSERT(terminal_segment_empty(page, sizeof(*page)));
				UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, slot + 1);
			}
		} else if (fault == 1 || fault == 2) {
			UT_ASSERT(terminal_plan.relmap_failed && terminal_plan.relmap_terminal_attempted);
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 1);
		}
		UT_ASSERT(!retained_mapping_shared && !terminal_pins.transferred);
		free(page);
		free(v1);
		terminal_many_done();
	}
}

UT_TEST(test_managed_terminal_page_guards_the_entire_output)
{
	ClusterColdRelmapTerminalPageV2 *page = malloc(sizeof(*page));
	ClusterColdRelmapTerminalPageV2 *before = malloc(sizeof(*before));
	const struct ClusterRecoveryStartV1 *original_start;
	volatile bool threw = false;
	unsigned calls;

	pending_terminal_setup(false);
	UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	terminal_leave();
	original_start = terminal_start;
	calls = terminal_current_calls;
	memset(page, 0xa5, sizeof(*page));
	memcpy(before, page, sizeof(*page));
	/* Only the V2 suffix overlaps Start. The V1 prefix alone is disjoint. */
	terminal_start = (const struct ClusterRecoveryStartV1 *)&page->files[0];
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
	UT_ASSERT_EQ(terminal_current_calls, calls);
	UT_ASSERT(!terminal_revoked);
	UT_ASSERT_EQ(memcmp(before, page, sizeof(*page)), 0);
	free(before);
	terminal_start = original_start;
	terminal_throw = true;
	PG_TRY(); {
		(void)cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page);
	}
	PG_CATCH(); { threw = true; }
	PG_END_TRY();
	terminal_throw = false;
	UT_ASSERT(threw && terminal_revoked && terminal_segment_empty(page, sizeof(*page)));
	UT_ASSERT(!terminal_pins.transferred && terminal_pins.count == 1);
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 1);
	free(page);
	terminal_done();
}

UT_TEST(test_terminal_many_complete_pages_commit_abort)
{
	for (unsigned aborted = 0; aborted < 2; ++aborted) {
		ClusterColdRelmapTerminalCheckV1 *out = calloc(1, sizeof(*out));
		uint8 digest[32];
		uint32 seen = 0;
		unsigned reads, syncs;
		terminal_many_setup(aborted ? 129 : 65, aborted != 0);
		UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
		UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, terminal_many_count);
		if (!terminal_many_leave()) {
			UT_ASSERT(false); free(out); terminal_many_done(); return;
		}
		reads = prefix_base_reads;
		syncs = test_relmap_native_clog_stats().file_syncs;
		for (uint32 offset = 0; offset < terminal_many_count; offset += 64) {
			uint32 expected = Min(64, terminal_many_count - offset);
			bool accepted = cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, offset, out);
			UT_ASSERT(accepted);
			if (!accepted) break;
			UT_ASSERT_EQ(out->count, expected);
			if (out->count != expected) break;
			UT_ASSERT_EQ(out->offset, offset); UT_ASSERT_EQ(out->total_count, terminal_many_count);
			if (offset == 0) memcpy(digest, out->digest, sizeof(digest));
			UT_ASSERT_EQ(memcmp(digest, out->digest, sizeof(digest)), 0);
			UT_ASSERT(!terminal_segment_empty(digest, sizeof(digest)));
			for (uint32 i = 0; i < out->count; ++i) {
				UT_ASSERT_EQ(out->entries[i].identity.dbid, terminal_namespace_images[offset + i].identity.dbid);
				UT_ASSERT_EQ(out->entries[i].status, aborted ? TRANSACTION_STATUS_ABORTED : TRANSACTION_STATUS_COMMITTED);
				UT_ASSERT_EQ(memcmp(&out->entries[i].staged, &terminal_namespace_images[offset + i], sizeof(out->entries[i].staged)), 0);
				seen++;
			}
		}
		UT_ASSERT_EQ(seen, terminal_many_count);
		UT_ASSERT_EQ(prefix_base_reads, reads);
		UT_ASSERT_EQ(test_relmap_native_clog_stats().file_syncs, syncs);
		UT_ASSERT(!terminal_pins.transferred && terminal_pins.count == terminal_many_count);
		UT_ASSERT(terminal_plan.relmap_create_count == terminal_many_creation_count);
		UT_ASSERT(!terminal_many_creation_count || !pending_terminal_creation.entries[0].attempted);
		free(out); terminal_many_done();
	}
}

UT_TEST(test_terminal_requires_each_recovery_pin_to_finish_staging)
{
	const uint32 tail = CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS;
	ClusterColdRelmapTerminalPageV2 *page = calloc(1, sizeof(*page));

	for (unsigned fault = 0; fault < 3; ++fault) {
		bool *flag;

		managed_namespace_index = tail;
		managed_wal_birth = 91;
		terminal_many_setup(tail + 1, false);
		flag = fault == 1 ? &terminal_many_overflow->attempted[0]
			: &terminal_many_overflow->staged[0];
		if (fault == 0) {
			*flag = false;
			UT_ASSERT(cluster_relmap_recovery_check(&terminal_pins, &terminal_many_inputs[tail].input.staged));
			UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 0);
		} else {
			UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
			if (!terminal_many_leave()) {
				UT_ASSERT(false); terminal_many_done(); break;
			}
			*flag = false;
			memset(page, 0xa5, sizeof(*page));
			UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
			UT_ASSERT(terminal_segment_empty(page, sizeof(*page)));
			*flag = true;
			UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, tail, &page->terminal));
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, tail + 1);
		}
		UT_ASSERT(terminal_plan.relmap_failed && terminal_plan.relmap_terminal_attempted);
		UT_ASSERT(!terminal_pins.transferred && terminal_pins.count == tail + 1);
		terminal_many_done();
	}
	free(page);
}

UT_TEST(test_terminal_many_tail_failure_revokes_prefix)
{
	ClusterColdRelmapTerminalCheckV1 *out = calloc(1, sizeof(*out));
	terminal_many_setup(65, false);
	UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	if (!terminal_many_leave()) {
		UT_ASSERT(false); free(out); terminal_many_done(); return;
	}
	UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 0, out));
	test_relmap_native_clog_reopen_fault(terminal_last_native, 7);
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 0, out));
	UT_ASSERT(terminal_segment_empty(out, sizeof(*out)) && terminal_plan.relmap_failed);
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 64, out));
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, terminal_many_count);
	UT_ASSERT(!terminal_pins.transferred && terminal_pins.count == terminal_many_count);
	free(out); terminal_many_done();
}

UT_TEST(test_terminal_many_prefix_failure_refuses_tail)
{
	ClusterColdRelmapTerminalCheckV1 *out = calloc(1, sizeof(*out));
	terminal_many_setup(65, true);
	UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	if (!terminal_many_leave()) {
		UT_ASSERT(false); free(out); terminal_many_done(); return;
	}
	UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 64, out));
	terminal_many_inputs[0].input.staged.pending_generation++;
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 64, out));
	UT_ASSERT(terminal_segment_empty(out, sizeof(*out)) && terminal_plan.relmap_failed);
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v1(terminal_start, 0, out));
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, terminal_many_count);
	UT_ASSERT(!terminal_pins.transferred && terminal_plan.relmap_create_count == terminal_many_creation_count);
	free(out); terminal_many_done();
}

UT_TEST(test_terminal_many_partial_capture_error_keeps_all_debt)
{
	volatile bool threw = false;
	unsigned reads;
	terminal_many_setup(65, false);
	terminal_capture_throw_after_detach = true;
	PG_TRY(); { UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence)); }
	PG_CATCH(); { threw = true; } PG_END_TRY();
	terminal_capture_throw_after_detach = false;
	UT_ASSERT(threw && terminal_plan.relmap_failed && terminal_plan.relmap_terminal_attempted);
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 1);
	reads = prefix_base_reads;
	UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	UT_ASSERT_EQ(prefix_base_reads, reads);
	UT_ASSERT(!terminal_pins.transferred && terminal_pins.count == terminal_many_count);
	terminal_many_done();
}

/* Model the sequencer's already captured post-redo receipt. The product
 * checks the immutable cuts and source claims in the original plan. */
static void
terminal_managed_cohort(void)
{
	static ColdParticipant selected[3];
	static uint32 canonical[3] = {0, 1, 2};
	ClusterColdXidReceiptV1 *receipt = &terminal_typed.xid_receipt;

	UT_ASSERT_EQ(cold_cohort_bound_count, 3);
	terminal_typed.participant_count = terminal_typed.replay_count = 3;
	terminal_plan.participant_count = 3;
	terminal_plan.participants = selected;
	terminal_plan.canonical = canonical;
	for (uint32 p = 0; p < 3; ++p) {
		const ClusterWalSourceRef *source = &cold_cohort_bound[founder_wal && p < 2 ? 1 - p : p];
		ClusterColdParticipantV1 cut = terminal_input.input.cut;
		cut.thread_id = source->claim.identity.origin_thread_id;
		cut.owner_incarnation = source->claim.identity.origin_owner_incarnation;
		if (p == 2)
			cut.native_redo = cut.tail_end;
		selected[p].cut = terminal_typed.participants[p] = cut;
		receipt->sources[p] = terminal_typed.sources[p] = *source;
		receipt->next_xid[p] = 100;
	}
	terminal_typed.side_plans[0] = NULL;
	terminal_typed.side_plans[terminal_wal_participant()] = cold_original_plan;
	terminal_typed.source_drained[1] = true;
	UT_ASSERT(!terminal_typed.source_drained[0] && !terminal_typed.source_drained[2]);
	terminal_typed.xid_next_after_redo = 100;
	receipt->system_identifier = terminal_typed.system_identifier;
	receipt->replay_count = receipt->participant_count = 3;
	receipt->plan = &terminal_plan;
	for (uint32 i = 0; i < terminal_plan.relmap_count; ++i) {
		ClusterColdRelmapInputV1 *in = &terminal_plan.relmap_inputs[i].input;
		in->participant = in->frame.participant = terminal_wal_participant();
	}
}

static void
terminal_deferred_scenarios(unsigned count)
{
	for (unsigned scenario = 0; scenario < count; ++scenario) {
		bool aborted = scenario == 1 || (!founder_wal && scenario == 3);
		ColdRelmapInput *entry;
		ClusterColdNativeRegistryV2 registry = {0};
		ClusterControlNativeInventoryV2 inventory = {0};
		ClusterRelmapV2Image clean = {0};
		unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
		ClusterColdRelmapTerminalPageV2 *page = calloc(1, sizeof(*page));
		char path[MAXPGPATH];
		volatile bool captured = false, panicked = false;
		managed_namespace_index = 1;
		managed_wal_birth = 91;
		cold_cohort_shape = COLD_COHORT_FOUNDER_FOREIGN_EMPTY;
		terminal_many_setup(2, aborted);
		entry = &terminal_many_inputs[1];
		terminal_plan.relmap_inputs = entry;
		terminal_plan.relmap_count = terminal_plan.relmap_input_capacity = 1;
		terminal_pins.images[0] = entry->input.staged;
		terminal_pins.count = terminal_pins.expected = 1;
		terminal_pins.staged[0] = terminal_pins.attempted[0] = false;
		terminal_plan.relmap_disk_checked = terminal_plan.relmap_disk_required = true;
		entry->cut = !founder_wal && scenario == 3 ? RELMAP_CUT_NEW_NEW : RELMAP_CUT_OLD_OLD;
		inventory.info.count = inventory.info.capacity = 1;
		inventory.info.mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
		inventory.files = &entry->input.file_identity;
		registry.inventory = &inventory;
		terminal_typed.native_registry = &registry;
		terminal_managed_cohort();
		if (founder_wal) {
			cluster_node_id = 0;
			test_relmap_native_clog_founder(true);
			if (scenario == 2)
				test_relmap_native_clog_fault(2, 0); /* short original segment */
			if (scenario == 3) test_relmap_native_clog_fault(8, 0);
		}
		if (scenario == 5) terminal_typed.source_drained[1] = false;
		if (scenario == 6) terminal_typed.xid_receipt.plan = NULL;
		if (scenario == 7) terminal_typed.source_drained[2] = true;
		if (scenario == 8) terminal_typed.xid_receipt.sources[0].timeline++;
		clean.identity = entry->input.staged.identity;
		clean.committed_generation = !founder_wal && scenario == 3 ? entry->input.staged.pending_generation : entry->input.staged.committed_generation;
		clean.committed = !founder_wal && scenario == 3 ? entry->input.staged.pending : entry->input.staged.committed;
		UT_ASSERT(cluster_relmap_file_encode_v2(&entry->input.file_identity, &clean, bytes, sizeof(bytes)));
		for (int i = 0; i < 2; ++i) {
			int fd;
			snprintf(path, sizeof(path), "%s/base/%u/pgrac_relmap_authority%s",
				test_root, clean.identity.dbid, i ? ".bak" : "");
			fd = open(path, O_WRONLY | O_TRUNC);
			UT_ASSERT(fd >= 0 && write(fd, bytes, sizeof(bytes)) == sizeof(bytes));
			UT_ASSERT_EQ(close(fd), 0);
		}
		physical_checks_under_x = 0;
		terminal_exclusive_grants = 0;
		revoke_on_finish_grant = !founder_wal && scenario == 2;
		attempt_on_finish_grant = scenario == 4 ? &terminal_pins : NULL;
		test_capture_error_level = true;
		test_last_error_level = 0;
		PG_TRY(); { captured = cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence); }
		PG_CATCH(); { panicked = true; }
		PG_END_TRY();
		test_capture_error_level = false;
		revoke_on_finish_grant = false;
		attempt_on_finish_grant = NULL;
		UT_ASSERT_EQ(captured, scenario < 2);
		UT_ASSERT_EQ(physical_checks_under_x, 0);
		UT_ASSERT_EQ(panicked, !founder_wal && scenario == 3);
		if (panicked)
			UT_ASSERT_EQ(test_last_error_level, PANIC);
		if (scenario >= 2) {
			unsigned char got[CLUSTER_RELMAP_FILE_SIZE_V2];
			if (scenario >= 5 || founder_wal) {
				UT_ASSERT_EQ(terminal_exclusive_grants, 0);
				UT_ASSERT(!terminal_pins.attempted[0]);
				UT_ASSERT_EQ(entry->settled, RELMAP_CUT_INVALID);
				UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, founder_wal ? 0 : 1);
				UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
			}
			if (scenario == 4)
				UT_ASSERT(terminal_pins.attempted[0] && !terminal_pins.staged[0]);
			for (int i = 0; i < 2; ++i) {
				int fd;
				snprintf(path, sizeof(path), "%s/base/%u/pgrac_relmap_authority%s",
						 test_root, clean.identity.dbid, i ? ".bak" : "");
				fd = open(path, O_RDONLY);
				UT_ASSERT(fd >= 0 && read(fd, got, sizeof(got)) == sizeof(got));
				UT_ASSERT_EQ(close(fd), 0);
				UT_ASSERT(memcmp(bytes, got, sizeof(bytes)) == 0);
			}
			UT_ASSERT(terminal_plan.relmap_failed && !terminal_pins.transferred);
		}
		if (captured) {
			UT_ASSERT_EQ(entry->settled, aborted ? RELMAP_CUT_OLD_OLD : RELMAP_CUT_NEW_NEW);
			UT_ASSERT(!terminal_pins.staged[0] && !terminal_pins.transferred);
			UT_ASSERT(terminal_many_leave());
			UT_ASSERT(cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
			UT_ASSERT_EQ(page->terminal.entries[0].status, aborted ? TRANSACTION_STATUS_ABORTED : TRANSACTION_STATUS_COMMITTED);
			{
				ClusterColdRelmapDebtPageV2 *debt = calloc(1, sizeof(*debt));
				UT_ASSERT(cluster_cold_relmap_pending_debt_page_v2(terminal_start, 0, debt));
				UT_ASSERT_EQ(debt->total_count, 1);
				UT_ASSERT_EQ(debt->entries[0].before, RELMAP_CUT_OLD_OLD);
				UT_ASSERT_EQ(debt->entries[0].after, entry->settled);
				UT_ASSERT_EQ(debt->entries[0].terminal.status, page->terminal.entries[0].status);
				UT_ASSERT(memcmp(debt->digest, page->terminal.digest, sizeof(debt->digest)) == 0);
				free(debt);
			}
			/* A deferred cut never issued a stage receipt. A later attempt
			 * on that same pin cannot qualify the original Start. */
			UT_ASSERT(cluster_relmap_recovery_stage_start(&terminal_pins, &entry->input.staged));
			if (aborted)
				UT_ASSERT(cluster_relmap_recovery_stage_finish(&terminal_pins, &entry->input.staged));
			memset(page, 0xa5, sizeof(*page));
			UT_ASSERT(!cluster_cold_relmap_pending_terminal_recheck_segment_v2(terminal_start, 0, page));
			UT_ASSERT(terminal_segment_empty(page, sizeof(*page)));
			UT_ASSERT(terminal_plan.relmap_failed && !terminal_pins.transferred);
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 1);
		}
		if (founder_wal) { test_relmap_native_clog_founder(false); cluster_node_id = 1; }
		terminal_typed.native_registry = NULL;
		free(page);
		terminal_many_done();
	}
}

UT_TEST(test_deferred_cut_uses_original_terminal)
{
	terminal_deferred_scenarios(9);
}

UT_TEST(test_founder_managed_terminal)
{
	founder_wal = true;
	terminal_deferred_scenarios(4);
	founder_wal = false;
}

/* Two native WAL threads in one ROOT and two independent physical CLOGs.
 * The foreign abort is captured first so a missing founder commit must keep
 * its FD and leave BOTH clean file pairs untouched. */
static void
terminal_mixed_foreign_side(void)
{
	const ClusterWalInputV1 *f = &mixed_foreign_source;
	ClusterRelmapPendingSideSource input = {0};
	RfSideOnlinePlanRequestV1 request = {0};
	ClusterWalTailObservation end = {0};
	RelmapRetainedSideFeed feed = {&input, 0, 0, &mixed_foreign_image};
	XLogRecPtr redo = f->native_redo;

	UT_ASSERT_EQ(cluster_control_root_v3_read_canonical(f->source.claim.identity.origin_thread_id,
		&f->source.claim.identity, &mixed_foreign_source.checkpoint, &mixed_foreign_token), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	input.source = f->source;
	input.cut.failed_thread = f->source.claim.identity.origin_thread_id;
	input.cut.origin_owner_incarnation = f->source.claim.identity.origin_owner_incarnation;
	input.cut.timeline_id = f->source.timeline;
	input.cut.flags = RF_CONTRIBUTOR_CUT_COMPLETE;
	input.cut.scan_begin_inclusive = f->checkpoint.checkpoint_lower_lsn;
	input.cut.scan_end_exclusive = f->checkpoint.validated_tail_lsn_exclusive;
	request.system_identifier = f->source.claim.identity.system_identifier;
	memcpy(request.storage_uuid, f->source.claim.identity.storage_uuid, 16);
	request.physical_cuts = &input.cut;
	request.redo_starts = &redo;
	request.participant_count = 1;
	request.purpose = RF_SIDE_PLAN_RECOVERY;
	UT_ASSERT_EQ(rf_side_online_plan_create_v1(&request, &mixed_foreign_side), RF_PAGE_PROOF_DETAIL_OK);
	input.plan = mixed_foreign_side;
	UT_ASSERT(rf_side_online_plan_bind_sources_v1(mixed_foreign_side, cold_cohort_bound, cold_cohort_bound_count));
	UT_ASSERT(rf_side_online_plan_bind_database_v1(mixed_foreign_side, f->source.claim.database_incarnation));
	UT_ASSERT_EQ(cluster_control_root_recovery_visit(&f->checkpoint, &mixed_foreign_token,
		terminal_managed_side_feed, &feed, &end), CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	UT_ASSERT_EQ(end.complete_end, input.cut.scan_end_exclusive);
	UT_ASSERT_EQ(rf_side_online_plan_seal_v1(mixed_foreign_side), RF_PAGE_PROOF_DETAIL_OK);
}

static void
terminal_mixed_batch(bool foreign_commits)
{
	const unsigned own_index = foreign_commits ? 0 : 1;
	const XidStatus foreign_status = foreign_commits ? TRANSACTION_STATUS_COMMITTED : TRANSACTION_STATUS_ABORTED;

	for (unsigned missing = 0; missing < 2; ++missing) {
		bool short_at_capture = missing && !foreign_commits;
		bool short_at_grant = missing && foreign_commits;
		ColdRelmapInput *foreign, *own;
		ClusterColdRelmapDebtPageV2 *page = calloc(1, sizeof(*page));
		ClusterColdNativeRegistryV2 registry = {0};
		ClusterControlNativeInventoryV2 inventory = {0};
		ClusterRecoveryFileIdentityV2 files[2];
		char dir[MAXPGPATH], path[MAXPGPATH];
		uint8 bytes[2][CLUSTER_RELMAP_FILE_SIZE_V2];
		struct stat before[2][2];
		int fd;
		bool captured;
		founder_wal = mixed_terminal_wal = true;
		managed_namespace_index = 1;
		managed_wal_birth = 91;
		cold_cohort_shape = COLD_COHORT_FOUNDER_FOREIGN_EMPTY;
		terminal_many_setup(2, foreign_commits);
		terminal_managed_cohort();
		terminal_mixed_foreign_side();
		terminal_typed.side_plans[1] = mixed_foreign_side;
		foreign = &terminal_many_inputs[1 - own_index];
		own = &terminal_many_inputs[own_index];
		*own = terminal_many_inputs[1];
		*foreign = *own;
		foreign->input.participant = foreign->input.frame.participant = 1;
		foreign->input.staged = mixed_foreign_image;
		foreign->input.source = mixed_foreign_source.source;
		foreign->input.frame.read_rec_ptr = mixed_foreign_record.record_start;
		foreign->input.frame.end_rec_ptr = mixed_foreign_record.exclusive_end;
		foreign->input.frame.record_crc = mixed_foreign_record.record_crc;
		foreign->input.file_identity = terminal_file_identity(&mixed_foreign_source.source,
			mixed_foreign_image.identity.dbid, managed_wal_birth);
		foreign->input.cut = terminal_typed.participants[1];
		foreign->input.cut.physical_lower = mixed_foreign_source.checkpoint.checkpoint_lower_lsn;
		foreign->input.cut.native_redo = mixed_foreign_source.native_redo;
		foreign->input.cut.tail_end = mixed_foreign_source.checkpoint.validated_tail_lsn_exclusive;
		terminal_typed.participants[1] = terminal_plan.participants[1].cut = foreign->input.cut;
		snprintf(dir, sizeof(dir), "%s/base/%u", test_root, mixed_foreign_image.identity.dbid);
		UT_ASSERT_EQ(mkdir(dir, 0700), 0);
		inventory.info.count = inventory.info.capacity = 2;
		inventory.info.mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
		inventory.files = files; registry.inventory = &inventory;
		terminal_typed.native_registry = &registry;
		terminal_plan.relmap_disk_checked = terminal_plan.relmap_disk_required = true;
		for (unsigned i = 0; i < 2; ++i) {
			ColdRelmapInput *row = &terminal_many_inputs[i];
			ClusterRelmapV2Image clean = {0};
			files[i] = row->input.file_identity;
			terminal_pins.images[i] = row->input.staged;
			terminal_pins.staged[i] = terminal_pins.attempted[i] = false;
			row->cut = RELMAP_CUT_OLD_OLD;
			clean.identity = row->input.staged.identity;
			clean.committed = row->input.staged.committed;
			clean.committed_generation = row->input.staged.committed_generation;
			UT_ASSERT(cluster_relmap_file_encode_v2(&files[i], &clean, bytes[i], sizeof(bytes[i])));
			for (unsigned copy = 0; copy < 2; ++copy) {
				snprintf(path, sizeof(path), "%s/base/%u/pgrac_relmap_authority%s",
					test_root, clean.identity.dbid, copy ? ".bak" : "");
				fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
				UT_ASSERT(fd >= 0 && write(fd, bytes[i], sizeof(bytes[i])) == sizeof(bytes[i]));
				UT_ASSERT_EQ(fstat(fd, &before[i][copy]), 0);
				UT_ASSERT_EQ(close(fd), 0);
			}
		}
		cluster_node_id = 0;
		test_relmap_native_clog_founder(true);
		test_relmap_native_clog_peer(true, mixed_foreign_image.pending_owner.node, foreign_status);
		if (short_at_capture)
			test_relmap_native_clog_fault(2, 0);
		/* In this order the founder abort already matches both files.
		 * The second grant is for the first row that must physically write. */
		truncate_founder_at_grant = short_at_grant ? 2 : 0;
		physical_checks_under_x = 0;
		terminal_exclusive_grants = syncs_at_second_grant = 0;
		captured = cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence);
		UT_ASSERT_EQ(captured, !missing);
		if (foreign_commits)
			UT_ASSERT_EQ(cold_native_syncs > syncs_at_second_grant, !missing);
		UT_ASSERT_EQ(physical_checks_under_x, 0);
		UT_ASSERT(!retained_mapping_shared);
		UT_ASSERT_EQ(truncate_founder_at_grant, 0);
		if (captured) {
			UT_ASSERT(terminal_many_leave());
			UT_ASSERT(cluster_cold_relmap_pending_debt_page_v2(terminal_start, 0, page));
			UT_ASSERT_EQ(page->count, 2);
			UT_ASSERT_EQ(page->entries[own_index].frame.participant, 0);
			UT_ASSERT_EQ(page->entries[1 - own_index].frame.participant, 1);
			UT_ASSERT_EQ(page->entries[0].terminal.status, TRANSACTION_STATUS_ABORTED);
			UT_ASSERT_EQ(page->entries[1].terminal.status, TRANSACTION_STATUS_COMMITTED);
			UT_ASSERT_EQ(page->entries[0].after, RELMAP_CUT_OLD_OLD);
			UT_ASSERT_EQ(page->entries[1].after, RELMAP_CUT_NEW_NEW);
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 2);
		} else if (missing) {
			UT_ASSERT(terminal_plan.relmap_failed && !terminal_pins.transferred);
			UT_ASSERT(!terminal_pins.attempted[0] && !terminal_pins.attempted[1]);
			UT_ASSERT_EQ(terminal_exclusive_grants, short_at_capture ? 0 : 2);
			UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, short_at_capture ? 1 : 2);
			UT_ASSERT(terminal_plan.relmap_terminal_attempted && terminal_plan.relmap_recovery == &terminal_pins);
			UT_ASSERT_EQ(terminal_pins.count, 2);
			UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
			for (unsigned i = 0; i < 2; ++i) for (unsigned copy = 0; copy < 2; ++copy) {
				uint8 disk[CLUSTER_RELMAP_FILE_SIZE_V2];
				struct stat after;
				snprintf(path, sizeof(path), "%s/base/%u/pgrac_relmap_authority%s",
					test_root, files[i].database_oid, copy ? ".bak" : "");
				fd = open(path, O_RDONLY);
				UT_ASSERT(fd >= 0 && read(fd, disk, sizeof(disk)) == sizeof(disk));
				UT_ASSERT_EQ(fstat(fd, &after), 0);
				UT_ASSERT(before[i][copy].st_dev == after.st_dev && before[i][copy].st_ino == after.st_ino);
				UT_ASSERT_EQ(close(fd), 0);
				UT_ASSERT(memcmp(bytes[i], disk, sizeof(disk)) == 0);
			}
		}
		UT_ASSERT(!terminal_typed.source_drained[0]);
		cold_relmap_terminal_cleanup(&terminal_plan);
		test_relmap_native_clog_peer(false, mixed_foreign_image.pending_owner.node, foreign_status);
		test_relmap_native_clog_founder(false);
		cluster_node_id = 1;
		for (unsigned copy = 0; copy < 2; ++copy) {
			snprintf(path, sizeof(path), "%s/pgrac_relmap_authority%s", dir, copy ? ".bak" : "");
			UT_ASSERT_EQ(unlink(path), 0);
		}
		UT_ASSERT_EQ(rmdir(dir), 0);
		rf_side_online_plan_destroy_v1(&mixed_foreign_side);
		terminal_typed.native_registry = NULL;
		terminal_many_done();
		free(page);
		mixed_terminal_wal = founder_wal = false;
	}
}

UT_TEST(test_mixed_origin_terminal_batch)
{
	terminal_mixed_batch(false);
}

UT_TEST(test_mixed_terminal_founder_lost_at_foreign_write)
{
	terminal_mixed_batch(true);
}

UT_TEST(test_start_managed_debt_pages_bind_the_whole_batch)
{
	const uint32 count = CLUSTER_COLD_RELMAP_MAX_INPUTS + 1;
	ClusterColdRelmapDebtPageV2 *page = calloc(1, sizeof(*page));
	ClusterColdNativeRegistryV2 registry = {0};
	ClusterControlNativeInventoryV2 inventory = {0};
	ClusterRecoveryFileIdentityV2 *files = calloc(count, sizeof(*files));
	uint8 digest[32];

	managed_namespace_batch = true;
	managed_namespace_index = 1;
	managed_wal_birth = 91;
	/* The legacy frame ends at redo. All 65 replay updates are managed. */
	cold_cohort_shape = COLD_COHORT_FOUNDER_FOREIGN_EMPTY;
	terminal_many_setup(count + 1, false);
	UT_ASSERT_EQ(terminal_namespace_records[0].exclusive_end, prefix_base_expected.native_redo);
	UT_ASSERT_EQ(terminal_namespace_records[1].record_start, prefix_base_expected.native_redo);
	terminal_plan.relmap_inputs = terminal_many_inputs + 1;
	terminal_plan.relmap_count = terminal_plan.relmap_input_capacity = count;
	terminal_pins.count = terminal_pins.expected = count;
	for (uint32 i = 0; i < count; ++i) {
		ColdRelmapInput *entry = &terminal_plan.relmap_inputs[i];
		*cluster_relmap_recovery_image_at(&terminal_pins, i) = entry->input.staged;
		files[i] = entry->input.file_identity;
		entry->cut = RELMAP_CUT_STAGE_STAGE;
	}
	terminal_plan.relmap_disk_checked = terminal_plan.relmap_disk_required = true;
	inventory.info.count = inventory.info.capacity = count;
	inventory.info.mode = CLUSTER_NATIVE_FILES_MANAGED_V2;
	inventory.files = files;
	registry.inventory = &inventory;
	terminal_typed.native_registry = &registry;
	terminal_managed_cohort();
	UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	UT_ASSERT(terminal_many_leave());
	UT_ASSERT(!cluster_cold_relmap_pending_debt_page_v2(terminal_start, 0,
		(ClusterColdRelmapDebtPageV2 *)&terminal_pins.segments->images[0]));
	UT_ASSERT(!terminal_plan.relmap_failed && terminal_pins.segments->staged[0]);
	for (uint32 off = 0; off < count; off += CLUSTER_COLD_RELMAP_MAX_INPUTS) {
		memset(page, 0xa5, sizeof(*page));
		UT_ASSERT(cluster_cold_relmap_pending_debt_page_v2(terminal_start, off, page));
		UT_ASSERT_EQ(page->count, Min(count - off, CLUSTER_COLD_RELMAP_MAX_INPUTS));
		UT_ASSERT_EQ(page->offset, off);
		UT_ASSERT_EQ(page->total_count, count);
		if (!off) memcpy(digest, page->digest, sizeof(digest));
		else UT_ASSERT(memcmp(page->digest, digest, sizeof(digest)) == 0);
		for (uint32 i = 0; i < Min(count - off, CLUSTER_COLD_RELMAP_MAX_INPUTS); ++i) {
			const ClusterColdRelmapInputV1 *in = &terminal_plan.relmap_inputs[off + i].input;
			const ClusterColdRelmapDebtInputV2 *row = &page->entries[i];
			UT_ASSERT(memcmp(&row->file, &files[off + i], sizeof(row->file)) == 0);
			UT_ASSERT(memcmp(&row->source, &in->source, sizeof(row->source)) == 0);
			UT_ASSERT(memcmp(&row->cut, &in->cut, sizeof(row->cut)) == 0);
			UT_ASSERT(memcmp(&row->frame, &in->frame, sizeof(row->frame)) == 0);
			UT_ASSERT(memcmp(&row->identity, &in->staged.identity, sizeof(row->identity)) == 0);
			UT_ASSERT_EQ(row->pending_generation, in->staged.pending_generation);
			UT_ASSERT(memcmp(&row->pending_owner, &in->staged.pending_owner, sizeof(row->pending_owner)) == 0);
			UT_ASSERT_EQ(row->before, RELMAP_CUT_STAGE_STAGE);
			UT_ASSERT_EQ(row->after, RELMAP_CUT_STAGE_STAGE);
			UT_ASSERT_EQ(row->terminal.top_full_xid, in->staged.pending_owner.top_full_xid);
			UT_ASSERT_EQ(row->terminal.status, TRANSACTION_STATUS_COMMITTED);
			UT_ASSERT(row->terminal.terminal_start >= row->pending_owner.wal_end);
			UT_ASSERT(row->terminal.terminal_end > row->terminal.terminal_start);
			UT_ASSERT_EQ(row->terminal.source_cut, in->cut.tail_end);
		}
	}
	UT_ASSERT(terminal_segment_empty(page->entries + 1, sizeof(page->entries) - sizeof(page->entries[0])));
	terminal_pins.segments->staged[0] = false;
	UT_ASSERT(!cluster_cold_relmap_pending_debt_page_v2(terminal_start, 0, page));
	UT_ASSERT(terminal_segment_empty(page, sizeof(*page)));
	UT_ASSERT(terminal_plan.relmap_failed && !terminal_pins.transferred);
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, count);
	terminal_typed.native_registry = NULL;
	free(files);
	free(page);
	terminal_many_done();
}

/* The WAL is intact in all cases. Vary the sealed witness set or the
 * declared birth without changing the original pending bytes on disk. */
UT_TEST(test_managed_terminal_requires_exact_sealed_side)
{
	enum { MISSING, EXTRA, WRONG_BIRTH };
	for (unsigned fault = MISSING; fault <= WRONG_BIRTH; ++fault) {
		ColdRelmapInput *entry;

		managed_namespace_index = 1;
		managed_namespace_batch = true;
		managed_wal_birth = 91;
		cold_cohort_shape = COLD_COHORT_FOUNDER_FOREIGN_EMPTY;
		omit_managed_side_witness = fault == MISSING;
		terminal_many_setup(fault == EXTRA ? 3 : 2, false);
		omit_managed_side_witness = false;
		entry = &terminal_many_inputs[1];
		terminal_plan.relmap_inputs = entry;
		terminal_plan.relmap_count = terminal_plan.relmap_input_capacity = 1;
		terminal_pins.images[0] = entry->input.staged;
		terminal_pins.count = terminal_pins.expected = 1;
		terminal_managed_cohort();
		if (fault == WRONG_BIRTH)
			++entry->input.file_identity.creation_generation;
		UT_ASSERT_EQ(terminal_side_count(cold_original_plan, &entry->input.source),
					 fault == EXTRA ? 2 : fault == MISSING ? 0 : 1);
		UT_ASSERT_EQ(terminal_side_input(cold_original_plan, &entry->input), fault == EXTRA);
		terminal_exclusive_grants = 0;
		UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
		UT_ASSERT(terminal_plan.relmap_failed && terminal_plan.relmap_terminal_attempted);
		UT_ASSERT(!cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
		UT_ASSERT_EQ(test_relmap_native_clog_stats().calls, 0);
		UT_ASSERT_EQ(terminal_exclusive_grants, 0);
		UT_ASSERT(terminal_pins.count == 1 && !terminal_pins.transferred);
		terminal_many_done();
	}
}

UT_TEST(test_start_debt_page_refuses_unclassified_pending)
{
	ClusterColdRelmapDebtPageV2 *page = malloc(sizeof(*page));

	managed_namespace_index = 1;
	managed_wal_birth = 91;
	terminal_many_setup(2, false);
	UT_ASSERT(cluster_cold_relmap_pending_terminal_capture_v1(&terminal_typed, terminal_fence));
	UT_ASSERT(terminal_many_leave());
	memset(page, 0xa5, sizeof(*page));
	/* Offset 1 names a managed WAL record. Its legacy neighbour and missing
	 * physical classification preclude handing this batch to the debt owner. */
	UT_ASSERT(!cluster_cold_relmap_pending_debt_page_v2(terminal_start, 1, page));
	UT_ASSERT(terminal_segment_empty(page, sizeof(*page)));
	UT_ASSERT(terminal_plan.relmap_failed && !terminal_pins.transferred);
	UT_ASSERT_EQ(test_relmap_native_clog_stats().open_fds, 2);
	free(page);
	terminal_many_done();
}

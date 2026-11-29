/*-------------------------------------------------------------------------
 * test_cluster_control_debt_publish.c
 *     Protective ROOT replacement and complete immutable debt readback.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_control_debt_publish.c
 * NOTES
 *     Real files, codecs, store and writer body; owner/CF and backend syscall
 *     wrappers are controlled. No live Start acceptance or protection transfer.
 *     Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md
 *-------------------------------------------------------------------------
 */
#define CONTROL_DEBT_RESTART_TEST_MAIN debt_publish_old_restart_main
int debt_publish_old_restart_main(void);
#include "test_cluster_control_debt_restart.c"
#include "utils/resowner.h"
#include "storage/lwlock.h"
#include "cluster/cluster_control_debt_transition.h"
#include "cluster/cluster_recovery_debt_internal.h"

#ifndef CONTROL_DEBT_SHARED_ACTOR_TEST
ResourceOwner CurrentResourceOwner = (ResourceOwner)(uintptr_t)1;
int MyProcPid;
volatile uint32 CritSectionCount;
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
void pg_re_throw(void);
void pg_re_throw(void) { siglongjmp(*PG_exception_stack, 1); }
static bool publisher_lwlock;
void ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *p);
void ForEachLWLockHeldByMe(void (*callback)(LWLock *, LWLockMode, void *), void *p)
{ if (publisher_lwlock) callback(NULL, LW_EXCLUSIVE, p); }
#else
/* A linked original-Start fixture owns the actor, CF and ERROR stack. */
static bool publisher_lwlock;
#endif

#ifndef CONTROL_DEBT_SHARED_ACTOR_TEST
static char publisher_start[2048], publisher_selection[2048];
static bool publisher_start_distinct(const struct ClusterRecoveryStartV1 *s, const void *p, Size n)
{ return s == (const void *)publisher_start && !debt_overlap(s, sizeof(publisher_start), p, n); }
static bool publisher_selection_distinct(const ClusterControlRelmapSelectionV2 *s, const void *p, Size n)
{ return s == (const void *)publisher_selection && !debt_overlap(s, sizeof(publisher_selection), p, n); }
#define cluster_recovery_plan_output_distinct_v1 publisher_start_distinct
#define cluster_control_root_relmap_selection_output_distinct_v4 publisher_selection_distinct
#else
static char publisher_start[2048], publisher_selection[2048];
#endif
#define cluster_control_root_debt_transition_get_v2 publisher_transition_get_v2
#include "../../backend/cluster/cluster_control_debt_transition_v2.inc"
#undef cluster_control_root_relmap_selection_output_distinct_v4
#undef cluster_recovery_plan_output_distinct_v1

static unsigned publisher_renames, publisher_fault, publisher_fault_at;
/* Child-only crash points before/after each original durable ROOT rename. */
static unsigned publisher_interrupt_stage;
static char publisher_primary[MAXPGPATH], publisher_backup[MAXPGPATH];
static bool publisher_regular(const char *path, bool absent)
{ struct stat st; return lstat(path, &st) ? absent && errno == ENOENT : S_ISREG(st.st_mode); }
static bool publisher_parent_sync(void) { return fsync(store_global) == 0; }
static ClusterControlRootResult publisher_legacy_read(const char *p, uint8 *b)
{ (void)p; (void)b; abort(); }
static int publisher_rename(const char *a, const char *b, int severity)
{
	(void)severity;
	++publisher_renames;
	if (publisher_interrupt_stage == 1 + 2 * (publisher_renames - 1))
		kill(getpid(), SIGKILL);
	if (publisher_fault_at == publisher_renames && publisher_fault == 1) return -1;
	if (rename(a, b) || fsync(store_global)) return -1;
	if (publisher_interrupt_stage == 2 * publisher_renames)
		kill(getpid(), SIGKILL);
	if (publisher_fault_at == publisher_renames) {
		if (publisher_fault == 2) cf_held = false;
		if (publisher_fault == 3) restart_cf_sequence++;
		if (publisher_fault == 4) {
			uint8 hash[32], byte; char file[96]; int dir, fd;
			debt_sha(image->pages + image->page_bytes - 33024, 33024, hash);
			debt_store_name(hash, false, file);
			dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
			fd = dir < 0 ? -1 : openat(dir, file, O_RDWR);
			if (fd < 0 || pread(fd, &byte, 1, 257) != 1) abort();
			byte ^= 1;
			if (pwrite(fd, &byte, 1, 257) != 1) abort();
			close(fd); close(dir);
		}
		if (publisher_fault == 5) siglongjmp(*PG_exception_stack, 1);
		if (publisher_fault == 6) {
			char name[96]; int dir;
			debt_store_basis_name(debt_batches[restart_nb - 1].basis_ref, name);
			dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
			if (dir < 0 || unlinkat(dir, name, 0)) abort();
			close(dir);
		}
	}
	return 0;
}

#ifndef DEBT_PUBLISH_BASELINE
#define regular_or_absent_nosymlink publisher_regular
#define fsync_parent_global publisher_parent_sync
#define read_exact_file publisher_legacy_read
#define BasicOpenFilePerm open
#define OpenTransientFile open
#define CloseTransientFile close
#define durable_rename publisher_rename
#define pg_fsync fsync
#define history_ranges_overlap debt_overlap
#ifndef CONTROL_DEBT_SHARED_ACTOR_TEST
int cluster_node_id;
#endif
#include "test_cluster_control_debt_writer.inc"
/* Original Start and normal retention are independent controlled leaves here.
 * The publisher still traverses its own immutable rows and real ROOT files. */
#include "cluster/cluster_relmap_terminal_internal.h"
#include "cluster/cluster_relmap_retention_runtime.h"
static uint64 owner_fault_generation;
static bool terminal_drift;
static int drift_after_rename = -1;
static bool
publisher_normal_owner(const ClusterRelmapRetentionKey *key, XLogRecPtr wal_end, ClusterRelmapDebtOwnerV2 *out)
{
	const ControlDebtWireEntryV1 *e;

	if (key->generation < 100 || key->generation - 100 >= RESTART_MAX_ENTRIES)
		return false;
	e = &restart_entries[key->generation - 100];
	if (wal_end != e->pin.wal_end || key->top_full_xid != e->pin.key.top_full_xid || key->origin != e->pin.key.origin)
		return false;
	out->generation = e->entry.owner_generation + (key->generation == owner_fault_generation
		&& (drift_after_rename < 0 || publisher_renames >= (unsigned)drift_after_rename));
	out->has_binding = e->pin.has_tt_binding;
	out->binding = e->pin.binding;
#ifdef CONTROL_DEBT_SHARED_ACTOR_TEST
	if (key->generation == 229) /* last row of the linked 130-row fixture */
		start_debt_files_last_owner_step(publisher_renames);
#endif
	return true;
}
static bool
publisher_terminal_page(const struct ClusterRecoveryStartV1 *start, uint32 offset,
	ClusterColdRelmapDebtPageV2 *out)
{
	uint32 total = 0;
	for (unsigned b = 0; b < restart_nb; ++b) total += debt_batches[b].entry_count;
	if (!start || offset >= total) return false;
	out->total_count = total; out->offset = offset;
	out->count = Min(total - offset, CLUSTER_COLD_RELMAP_MAX_INPUTS);
	for (uint32 i = 0; i < out->count; ++i) {
		const ControlDebtWireEntryV1 *e = &restart_entries[offset + i];
		ClusterColdRelmapDebtInputV2 *r = &out->entries[i];
		r->identity = e->pin.key.identity;
		r->file = e->entry.file; r->source = e->entry.source;
		r->pending_generation = e->pin.key.generation;
		r->pending_owner = (ClusterRelmapV2Owner) {
			.node=e->pin.key.origin, .top_full_xid=e->pin.key.top_full_xid,
			.membership_epoch=e->pin.key.membership_epoch, .admitted_incarnation=e->pin.key.admitted_incarnation,
			.boot_incarnation=e->pin.key.boot_incarnation, .wal_end=e->pin.wal_end};
		r->frame.end_rec_ptr = e->pin.wal_end;
		r->cut.native_redo = e->entry.retain_start; r->cut.tail_end = e->entry.retain_end;
		r->before = e->pin.may_be_staged ? RELMAP_CUT_STAGE_STAGE : RELMAP_CUT_OLD_OLD;
		if (terminal_drift && offset+i == total-1) ++r->source.timeline;
	}
	return true;
}
#define cluster_relmap_retention_runtime_debt_owner_v2 publisher_normal_owner
#define cluster_cold_relmap_pending_debt_page_v2 publisher_terminal_page
static bool control_debt_selection_directory_v2(const ClusterControlRelmapSelectionV2 *, int);
#ifndef cluster_control_root_debt_transition_readback_v2
#define cluster_control_root_debt_transition_readback_v2 publisher_component_readback_v2
bool publisher_component_readback_v2(const ClusterControlDebtTransitionV2 *, int, Size);
#endif
#include "../../backend/cluster/cluster_control_debt_publish_v2.inc"

/* The fixture supplies the selection's original pathname and held descriptor.
 * Real descriptors and the production identity check cover name replacement. */
static bool
control_debt_selection_directory_v2(const ClusterControlRelmapSelectionV2 *selection, int directory)
{
	return selection && control_debt_named_directory_v2(store_path, store_global, directory);
}
#undef cluster_relmap_retention_runtime_debt_owner_v2
#undef cluster_cold_relmap_pending_debt_page_v2
#undef history_ranges_overlap
#undef pg_fsync
#undef durable_rename
#undef CloseTransientFile
#undef OpenTransientFile
#undef BasicOpenFilePerm
#undef read_exact_file
#undef fsync_parent_global
#undef regular_or_absent_nosymlink
#else
/* Missing physical publisher: an unpublished candidate cannot alter ROOT. */
static bool control_debt_transition_publish_files_v2(ClusterControlDebtTransitionV2 *t,
	int fd, const char *p, const char *b, Size budget)
{ (void)t; (void)fd; (void)p; (void)b; (void)budget; return false; }
#endif
#undef cluster_control_root_debt_transition_get_v2

static ClusterControlDebtTransitionV2 *publisher_begin(uint64 n, unsigned nb)
{
	MyProcPid = (int)getpid(); CurrentResourceOwner = (ResourceOwner)(uintptr_t)1;
	publisher_fault = publisher_fault_at = publisher_renames = 0;
	publisher_interrupt_stage = 0;
	publisher_lwlock = false; CritSectionCount = 0;
	restart_begin(n, nb);
	if (snprintf(publisher_primary, sizeof(publisher_primary), "%s/pgrac_control_root", store_path) >= sizeof(publisher_primary)
		|| snprintf(publisher_backup, sizeof(publisher_backup), "%s/pgrac_control_root.bak", store_path) >= sizeof(publisher_backup)) abort();
	return control_debt_transition_build_v2((const void *)publisher_start,
		(const void *)publisher_selection, restart_before, sizeof(restart_before),
		image, debt_batches, nb, RESTART_BUDGET);
}
static bool publisher_run(ClusterControlDebtTransitionV2 *t)
{ return control_debt_transition_publish_files_v2(t, store_global, publisher_primary, publisher_backup, RESTART_BUDGET); }
static void publisher_end(ClusterControlDebtTransitionV2 **t)
{ cf_held = true; CritSectionCount = 0; publisher_lwlock = false; control_debt_transition_destroy_v2(t); restart_end(); }
static bool publisher_pair_matches(const uint8 *pair)
{
	uint8 *actual = malloc(133120); ControlRootImage *meta = malloc(sizeof(*meta));
	bool ok = actual && meta && cluster_control_root_registry_capture_v4(store_global,
		restart_storage, restart_system, actual, meta) && !memcmp(actual, pair, 133120);
	free(meta); free(actual); return ok;
}
UT_TEST(publisher_rechecks_last_relmap_owner_and_original_source)
{
	ClusterControlDebtTransitionV2 *t = publisher_begin(130, 2);
	UT_ASSERT(t != NULL);
	if (t) {
		UT_ASSERT(control_debt_relmap_rows_current(&t->view, true));
		owner_fault_generation = 229;
		UT_ASSERT(!control_debt_relmap_rows_current(&t->view, true));
		UT_ASSERT(!control_debt_relmap_rows_current(&t->view, false));
		owner_fault_generation = 0;
		terminal_drift = true;
		UT_ASSERT(!control_debt_relmap_rows_current(&t->view, true));
		terminal_drift = false;
	}
	publisher_end(&t);
}
static bool
publisher_test_current(const struct ClusterRecoveryStartV1 *start,
	const ClusterControlDebtTransitionV2 *t, bool check_holders)
{
	return start == t->view.start && cf_held;
}

UT_TEST(publisher_checks_ranges_against_each_original_batch)
{
	ClusterControlDebtTransitionV2 *t;
	ClusterControlDebtTransitionViewV2 view;
	uint8 *pages;

	restart_distinct_bases = true;
	t = publisher_begin(130, 2);
	UT_ASSERT(t != NULL);
	if (t) {
		view = t->view;
		pages = malloc(view.page_bytes);
		UT_ASSERT(pages != NULL);
		if (pages) {
			view.pages = pages;
			memcpy(pages, t->view.pages, view.page_bytes);
			UT_ASSERT(control_debt_relmap_rows_current(&view, true));
			/* Swap only WAL or only page bounds at the last row of each
			 * 65-entry batch. Keep the row CRC valid for every case. */
			for (unsigned batch = 0; batch < 2; ++batch) {
				Size offset = (2 * batch + 1) * 33024 + 256;
				const uint8 *other = t->view.pages + (2 * (1 - batch) + 1) * 33024 + 256;
				for (unsigned field = 296; field <= 312; field += 16) {
					memcpy(pages + offset + field, other + field, 16);
					debt_put(pages + offset, 508, debt_crc(pages + offset, 508), 4);
					UT_ASSERT(!control_debt_relmap_rows_current(&view, true));
					memcpy(pages + offset, t->view.pages + offset, 512);
				}
			}
			free(pages);
		}
		t->publication_current = publisher_test_current;
		UT_ASSERT(publisher_run(t) && publisher_pair_matches(restart_after));
	}
	publisher_end(&t);
}

UT_TEST(publisher_refuses_normal_owner_drift_at_each_durable_boundary)
{
	for (int cut = 0; cut <= 2; ++cut) {
		ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
		UT_ASSERT(t != NULL);
		if (t) {
			t->publication_current = publisher_test_current;
			owner_fault_generation = 164;
			drift_after_rename = cut;
			UT_ASSERT(!publisher_run(t));
			UT_ASSERT_EQ(publisher_renames, (unsigned)cut);
			UT_ASSERT(!publisher_run(t));
			if (cut == 2) {
				UT_ASSERT(publisher_pair_matches(restart_after));
				UT_ASSERT(!cluster_control_root_debt_transition_readback_v2(t, store_global, RESTART_BUDGET));
			}
			owner_fault_generation = 0;
			drift_after_rename = -1;
		}
		publisher_end(&t);
	}
}
UT_TEST(publisher_replaces_only_primary_and_reloads_every_batch_page)
{
	for (unsigned i = 0; i < 3; i++) {
		restart_distinct_bases = i == 1;
		ClusterControlDebtTransitionV2 *t = publisher_begin(i == 0 ? 65 : i == 1 ? 130 : 4097, i == 1 ? 2 : 1);
		ControlDebtWireImageV1 *loaded = NULL;
		UT_ASSERT(t && publisher_run(t));
		UT_ASSERT_EQ(publisher_renames, 2);
		UT_ASSERT(publisher_pair_matches(restart_after));
		UT_ASSERT(control_debt_store_load_selected_v4(store_global, restart_after, 133120,
			restart_storage, restart_system, RESTART_BUDGET, &loaded));
		UT_ASSERT(loaded && !memcmp(loaded->pages, image->pages, image->page_bytes));
		if (loaded) UT_ASSERT(!memcmp(loaded->registry, image->registry, image->registry_bytes));
		unsigned before = writes;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, before);
		control_debt_wire_destroy_v1(&loaded); publisher_end(&t);
	}
}
UT_TEST(publisher_complete_before_mismatch_writes_nothing_and_cannot_retry)
{
	ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
	write_root(store_global, "pgrac_control_root.bak", restart_after);
	reset_faults(); UT_ASSERT(!publisher_run(t));
	UT_ASSERT_EQ(writes, 0); UT_ASSERT_EQ(publisher_renames, 0);
	write_root(store_global, "pgrac_control_root.bak", restart_before + 66560);
	UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, 0);
	publisher_end(&t);
}
UT_TEST(publisher_lock_or_owner_refusal_precedes_all_mutation)
{
	for (unsigned i = 0; i < 5; i++) {
		ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
		reset_faults();
		if (i == 0) cf_held = false;
		if (i == 1) restart_cf_sequence++;
		if (i == 2) CurrentResourceOwner = (ResourceOwner)(uintptr_t)2;
		if (i == 3) publisher_lwlock = true;
		if (i == 4) CritSectionCount = 1;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, 0); UT_ASSERT_EQ(publisher_renames, 0);
		CurrentResourceOwner = (ResourceOwner)(uintptr_t)1;
		publisher_end(&t);
	}
}
UT_TEST(publisher_failed_store_does_not_publish_or_erase_debt)
{
	for (unsigned i = 0; i < 3; i++) {
		ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
		if (i == 0) fail_write = 2;
		if (i == 1) fail_sync = 2;
		if (i == 2) fail_read = 5;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(publisher_renames, 0);
		unsigned before = writes;
		reset_faults(); UT_ASSERT(publisher_pair_matches(restart_before));
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, 0);
		UT_ASSERT(before > 0 || i == 2); publisher_end(&t);
	}
}
UT_TEST(publisher_failure_after_each_root_step_is_sticky_and_preserves_objects)
{
	for (unsigned step = 1; step <= 2; step++) for (unsigned fault = 1; fault <= 3; fault++) {
		ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
		publisher_fault = fault; publisher_fault_at = step;
		UT_ASSERT(!publisher_run(t));
		unsigned before = writes, renames = publisher_renames;
		cf_held = true; publisher_fault = 0;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, before); UT_ASSERT_EQ(publisher_renames, renames);
		ControlDebtWireImageV1 *loaded = NULL;
		UT_ASSERT(control_debt_store_load_v1(store_global, image->reference, RESTART_BUDGET, &loaded));
		UT_ASSERT(loaded && !memcmp(loaded->pages, image->pages, image->page_bytes));
		control_debt_wire_destroy_v1(&loaded); publisher_end(&t);
	}
}
UT_TEST(publisher_final_readback_includes_every_page_and_old_basis)
{
	for (unsigned fault = 4; fault <= 6; fault += 2) {
		restart_distinct_bases = true;
		ClusterControlDebtTransitionV2 *t = publisher_begin(130, 2);
		publisher_fault = fault; publisher_fault_at = 2;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(publisher_renames, 2);
		UT_ASSERT(publisher_pair_matches(restart_after));
		unsigned before = writes;
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, before);
		publisher_end(&t);
	}
}
UT_TEST(publisher_error_after_primary_preserves_once_only_attempt_and_files)
{
	ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
	volatile bool caught = false;
	publisher_fault = 5; publisher_fault_at = 2;
	PG_TRY(); { (void)publisher_run(t); }
	PG_CATCH(); { caught = true; }
	PG_END_TRY();
	UT_ASSERT(caught); UT_ASSERT(publisher_pair_matches(restart_after));
	unsigned before = writes;
	UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, before);
	publisher_end(&t);
}
UT_TEST(publisher_budget_and_wrong_directory_cannot_be_retried)
{
	for (unsigned i = 0; i < 2; i++) {
		ClusterControlDebtTransitionV2 *t = publisher_begin(65, 1);
		int other = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
		UT_ASSERT(other >= 0);
		UT_ASSERT(!control_debt_transition_publish_files_v2(t, i ? other : store_global,
			publisher_primary, publisher_backup, i ? RESTART_BUDGET : 1024));
		UT_ASSERT_EQ(writes, 0); UT_ASSERT_EQ(publisher_renames, 0);
		if (other >= 0) close(other);
		UT_ASSERT(!publisher_run(t)); UT_ASSERT_EQ(writes, 0);
		publisher_end(&t);
	}
}

/* Only the child runs the real publisher. It must bind its own process ID;
 * neither a copied transition nor the parent's unattempted receipt is reused.
 * The crash happens inside the original writer's syscall boundary, without
 * normal/ERROR cleanup or the fixture-owned restart ROOT installer. */
static int
publisher_interrupt(unsigned stage)
{
	pid_t child;
	int status = 0;

	fflush(stdout);
	child = fork();
	if (child < 0) restart_fixture_abort(__LINE__);
	if (child == 0) {
		ClusterControlDebtTransitionV2 *t;
		MyProcPid = (int)getpid();
		t = control_debt_transition_build_v2((const void *)publisher_start,
			(const void *)publisher_selection, restart_before, sizeof(restart_before),
			image, debt_batches, restart_nb, RESTART_BUDGET);
		if (!t) _exit(3);
		publisher_interrupt_stage = stage;
		(void)publisher_run(t);
		_exit(4); /* An ordinary return cannot satisfy a killed-writer case. */
	}
	if (waitpid(child, &status, 0) != child) restart_fixture_abort(__LINE__);
	return status;
}

UT_TEST(publisher_killed_before_primary_retains_original_selection)
{
	for (unsigned stage = 1; stage <= 3; stage++) {
		restart_distinct_bases = true;
		ClusterControlDebtTransitionV2 *t = publisher_begin(130, 2);
		ControlDebtWireImageV1 *loaded = NULL;
		uint8 pair[133120];
		UT_ASSERT(restart_killed(publisher_interrupt(stage)));
		control_debt_transition_destroy_v2(&t);
		restart_forget();
		int global = restart_open();
		ControlRootImage *metadata = malloc(sizeof(*metadata));
		if (!metadata) restart_fixture_abort(__LINE__);
		bool captured = cluster_control_root_registry_capture_v4(global,
			restart_storage, restart_system, pair, metadata);
		UT_ASSERT(captured);
		/* Immutable objects alone cannot select the unpublished candidate. */
		if (captured) {
			UT_ASSERT(!control_debt_store_load_selected_v4(global, pair, sizeof(pair),
				restart_storage, restart_system, RESTART_BUDGET, &loaded));
			UT_ASSERT(loaded == NULL);
			UT_ASSERT(!memcmp(pair, restart_before, sizeof(pair)));
			UT_ASSERT(restart_basis_complete(global, pair));
		}
		free(metadata);
		UT_ASSERT(control_debt_store_load_v1(global, restart_reference,
			RESTART_BUDGET, &loaded));
		UT_ASSERT(restart_image_complete(loaded));
		control_debt_wire_destroy_v1(&loaded);
		UT_ASSERT(close(global) == 0);
		publisher_end(&t);
	}
}

UT_TEST(publisher_killed_after_primary_reloads_whole_multibatch_and_many_pages)
{
	for (unsigned shape = 0; shape < 2; shape++) {
		restart_distinct_bases = shape == 0;
		restart_tt_binding = shape == 0;
		ClusterControlDebtTransitionV2 *t = publisher_begin(shape ? 4097 : 130, shape ? 1 : 2);
		ControlDebtWireImageV1 *loaded = NULL;
		uint8 pair[133120], before[32], after[32];
		UT_ASSERT(restart_killed(publisher_interrupt(4)));
		control_debt_transition_destroy_v2(&t);
		restart_forget();
		int global = restart_open();
		uint64 files = restart_tree_digest(before);
		bool reloaded = restart_reload(global, pair, &loaded);
		UT_ASSERT(reloaded);
		if (reloaded) {
			UT_ASSERT(!memcmp(pair, restart_after, sizeof(pair)));
			UT_ASSERT(restart_image_complete(loaded));
			UT_ASSERT_EQ(loaded ? loaded->page_bytes / 33024 : 0, shape ? 65 : 4);
			UT_ASSERT(restart_basis_complete(global, pair + 66560));
		}
		UT_ASSERT_EQ(restart_tree_digest(after), files);
		UT_ASSERT(!memcmp(before, after, sizeof(before)));
		control_debt_wire_destroy_v1(&loaded);
		UT_ASSERT(close(global) == 0);
		publisher_end(&t);
	}
}

UT_TEST(publisher_killed_after_primary_missing_material_has_no_backup_fallback)
{
	for (unsigned fault = 0; fault < 3; fault++) {
		restart_distinct_bases = true;
		ClusterControlDebtTransitionV2 *t = publisher_begin(130, 2);
		uint8 before[32], after[32];
		UT_ASSERT(restart_killed(publisher_interrupt(4)));
		control_debt_transition_destroy_v2(&t);
		restart_forget();
		int global = restart_open();
		if (fault == 0) {
			int fd = restart_open_page(global, 3, O_RDWR);
			UT_ASSERT(fd >= 0 && ftruncate(fd, 33023) == 0);
			if (fd >= 0) UT_ASSERT(close(fd) == 0);
		} else if (fault == 1) {
			char name[96];
			int dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
			debt_store_basis_name(restart_older_ref, name);
			UT_ASSERT(dir >= 0 && unlinkat(dir, name, 0) == 0);
			if (dir >= 0) UT_ASSERT(close(dir) == 0);
		} else {
			int fd = openat(global, "pgrac_control_root.bak", O_RDWR | O_NOFOLLOW);
			UT_ASSERT(fd >= 0 && ftruncate(fd, 66559) == 0);
			if (fd >= 0) UT_ASSERT(close(fd) == 0);
		}
		uint64 files = restart_tree_digest(before);
		restart_expect_refusal(global);
		UT_ASSERT_EQ(restart_tree_digest(after), files);
		UT_ASSERT(!memcmp(before, after, sizeof(before)));
		UT_ASSERT(close(global) == 0);
		publisher_end(&t);
	}
}
#ifndef CONTROL_DEBT_PUBLISH_TEST_MAIN
#define CONTROL_DEBT_PUBLISH_TEST_MAIN main
#endif
int CONTROL_DEBT_PUBLISH_TEST_MAIN(void)
{
	UT_PLAN(14);
	UT_RUN(publisher_checks_ranges_against_each_original_batch);
	UT_RUN(publisher_refuses_normal_owner_drift_at_each_durable_boundary);
	UT_RUN(publisher_rechecks_last_relmap_owner_and_original_source);
	UT_RUN(publisher_replaces_only_primary_and_reloads_every_batch_page);
	UT_RUN(publisher_complete_before_mismatch_writes_nothing_and_cannot_retry);
	UT_RUN(publisher_lock_or_owner_refusal_precedes_all_mutation);
	UT_RUN(publisher_failed_store_does_not_publish_or_erase_debt);
	UT_RUN(publisher_failure_after_each_root_step_is_sticky_and_preserves_objects);
	UT_RUN(publisher_final_readback_includes_every_page_and_old_basis);
	UT_RUN(publisher_error_after_primary_preserves_once_only_attempt_and_files);
	UT_RUN(publisher_budget_and_wrong_directory_cannot_be_retried);
	UT_RUN(publisher_killed_before_primary_retains_original_selection);
	UT_RUN(publisher_killed_after_primary_reloads_whole_multibatch_and_many_pages);
	UT_RUN(publisher_killed_after_primary_missing_material_has_no_backup_fallback);
	UT_DONE(); return ut_failed_count != 0;
}

/*-------------------------------------------------------------------------
 * cluster_control_debt_publish_v2.inc
 *     Private protective ROOT file publication in the original control owner.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/backend/cluster/cluster_control_debt_publish_v2.inc
 * NOTES
 *     Physical component only. No production caller until the original Start
 *     credentials and all ROOT delta consumers are connected. A true result
 *     does not authorize protection transfer, retirement, completion or OPEN.
 *     Spec: 2026-11-01-pre2-e1-format-closure-v1.2-path-c.md
 *-------------------------------------------------------------------------
 */
#include "cluster/cluster_relmap_terminal_internal.h"
#include "cluster/cluster_relmap_retention_runtime.h"

/* The physical terminal and the normal retirement directory are independent
 * witnesses. Only the latter supplies owner_generation and the TT receipt. */
static inline ClusterRelmapRetentionKey
debt_replay_key(const ClusterColdRelmapDebtInputV2 *r)
{
	return (ClusterRelmapRetentionKey) {
		.identity = r->identity, .generation = r->pending_generation,
		.origin = r->pending_owner.node, .top_full_xid = r->pending_owner.top_full_xid,
		.membership_epoch = r->pending_owner.membership_epoch,
		.admitted_incarnation = r->pending_owner.admitted_incarnation,
		.boot_incarnation = r->pending_owner.boot_incarnation
	};
}

/* Materialize the persistent row from independently owned observations.
 * Before ROOT replacement the caller compares every encoded byte against
 * its proposed transition; neither a wire field nor file size supplies data. */
static inline bool
control_debt_relmap_project_row(const ClusterColdRelmapDebtInputV2 *r,
	const ClusterRecoveryCheckpointCoverageV2 *coverage, uint64 ordinal,
	ControlDebtWireEntryV1 *out)
{
	ControlDebtWireEntryV1 row = {0};
	ClusterRelmapDebtOwnerV2 owner;
	ControlDebtRangeV1 range;
	uint8 file[128], source[136];

	row.pin.key = debt_replay_key(r);
	debt_source(&r->source, source);
	if (!coverage || r->pending_owner.wal_end != r->frame.end_rec_ptr
		|| !cluster_recovery_file_identity_encode_v2(&r->file, file, sizeof(file))
		|| !debt_registered_range(coverage, file, source, &range)
		|| !cluster_relmap_retention_runtime_debt_owner_v2(&row.pin.key, r->frame.end_rec_ptr, &owner))
		return false;
	row.pin.occupied = true;
	row.pin.wal_end = r->frame.end_rec_ptr;
	row.pin.may_be_staged = r->before == RELMAP_CUT_STAGE_STAGE;
	row.pin.has_tt_binding = owner.has_binding;
	row.pin.binding = owner.binding;
	row.entry.ordinal = ordinal;
	row.entry.file = r->file;
	row.entry.source = r->source;
	row.entry.top_full_xid = FullTransactionIdFromU64(row.pin.key.top_full_xid);
	row.entry.namespace_id = r->identity.dbid;
	row.entry.object_generation = r->pending_generation;
	row.entry.first_page = range.first_page;
	row.entry.page_count = range.page_count;
	row.entry.retain_start = range.redo;
	row.entry.retain_end = range.replay_end;
	row.entry.owner = CLUSTER_RECOVERY_DEBT_OWNER_RELMAP_V2;
	row.entry.owner_generation = owner.generation;
	*out = row;
	return true;
}

static inline bool
control_debt_relmap_row_current(const uint8 p[512], const ClusterColdRelmapDebtInputV2 *r,
	const ClusterRecoveryCheckpointCoverageV2 *coverage)
{
	const uint8 *v = p + 352;
	ClusterRelmapRetentionPin pin = {0};
	ClusterRelmapDebtOwnerV2 owner;
	uint8 encoded[512];

	if (r) {
		ControlDebtWireEntryV1 row;
		return control_debt_relmap_project_row(r, coverage, debt_get(p, 0, 8), &row)
			&& debt_entry_encode(&row, encoded) && !memcmp(p, encoded, sizeof(encoded));
	}
	/* After primary publication the original before-ROOT cannot be
	 * reselected. Re-probe the exact key from its immutable verified row. */
	pin.key.identity.system_identifier = debt_get(v, 0, 8);
	pin.key.identity.database_incarnation = debt_get(v, 8, 8);
	pin.key.identity.dbid = debt_get(v, 16, 4);
	pin.key.identity.shared = v[20] != 0;
	pin.key.generation = debt_get(v, 24, 8);
	pin.key.origin = debt_get(v, 32, 2);
	pin.key.top_full_xid = debt_get(v, 40, 8);
	pin.key.membership_epoch = debt_get(v, 48, 8);
	pin.key.admitted_incarnation = debt_get(v, 56, 8);
	pin.key.boot_incarnation = debt_get(v, 64, 8);
	pin.wal_end = debt_get(v, 72, 8);
	pin.may_be_staged = (debt_get(v, 80, 4) & 4) != 0;
	if (!cluster_relmap_retention_runtime_debt_owner_v2(&pin.key, pin.wal_end, &owner)
		|| owner.generation != debt_get(p, 336, 8))
		return false;
	pin.occupied = true;
	pin.has_tt_binding = owner.has_binding;
	pin.binding = owner.binding;
	debt_pin_encode(&pin, encoded);
	return !memcmp(v, encoded, 128);
}

typedef struct ControlDebtRelmapReplayV2 {
	ClusterColdRelmapDebtPageV2 page;
	ClusterRecoveryRegistryDecodedV3 *basis;
} ControlDebtRelmapReplayV2;

/* The immutable transition has already passed the complete basis and codec
 * validation. Wire pages restart at batch boundaries, Start pages do not. */
static inline bool
control_debt_relmap_rows_current(const ClusterControlDebtTransitionViewV2 *v, bool replay)
{
	const ClusterRecoveryCheckpointCoverageV2 *coverage = NULL;
	ControlDebtRelmapReplayV2 *work = NULL;
	uint64 batch = 0;
	uint64 count = debt_get(v->registry, 152, 8);
	ClusterColdRelmapDebtPageV2 *page = NULL;
	uint32 seen = 0;
	volatile bool ok = false;

	if (!count || count >= UINT32_MAX || !v->page_bytes || v->page_bytes % 33024)
		return false;
	if (replay) {
		work = calloc(1, sizeof(*work));
		if (!work)
			return false;
		page = &work->page;
	}
	PG_TRY();
	{
		for (Size at = 0; at < v->page_bytes; at += 33024) {
			const uint8 *wire = v->pages + at;
			uint32 used = debt_get(wire, 72, 4);
			if (!used || used > 64 || used > count - seen)
				goto done;
			/* Page zero starts a new immutable batch. Its original basis can
			 * differ from the selected ROOT and from the preceding batch. */
			if (replay && debt_get(wire, 40, 8) == 0) {
				const ClusterControlDebtBasisViewV2 *original;

				if (batch >= v->batch_count)
					goto done;
				original = &v->batches[batch++];
				cluster_recovery_registry_destroy_v3(&work->basis);
				/* The complete store validation reserves eight times the
				 * largest original basis, in addition to its I/O scratch. */
				if (original->basis_bytes > SIZE_MAX / 8
					|| !debt_sha_matches(original->basis_reference, 128, wire + 128)
					|| !debt_old_open(original->basis, original->basis_bytes,
						original->basis_reference, original->basis_bytes * 8, &work->basis))
					goto done;
				coverage = &cluster_recovery_registry_view_v3(work->basis)->available.coverage;
			}
			for (uint32 i = 0; i < used; ++i, ++seen) {
				const ClusterColdRelmapDebtInputV2 *r = NULL;
				if (page) {
					if (seen % CLUSTER_COLD_RELMAP_MAX_INPUTS == 0
						&& (!cluster_cold_relmap_pending_debt_page_v2(v->start, seen, page)
							|| page->offset != seen || page->total_count != count
							|| page->count != Min(count - seen, CLUSTER_COLD_RELMAP_MAX_INPUTS)))
						goto done;
					r = &page->entries[seen - page->offset];
				}
				if (!control_debt_relmap_row_current(wire + 256 + (Size)i * 512, r, coverage))
					goto done;
			}
		}
		ok = seen == count && (!replay || batch == v->batch_count);
	done:;
	}
	PG_FINALLY();
	{
		if (work) {
			cluster_recovery_registry_destroy_v3(&work->basis);
			free(work);
		}
	}
	PG_END_TRY();
	return ok;
}

typedef struct ControlDebtPublishWorkV2 {
	ControlRootCaptureWorkV4 capture;
	ControlRootImage metadata;
	uint8 pair[133120], readback[66560];
	char directory[MAXPGPATH], primary[MAXPGPATH], backup[MAXPGPATH];
	struct stat original_directory;
	ControlDebtWireBatchV1 *basis;
	uint8 *scratch;
	int immutable;
	ControlDebtStoreWorkV1 store;
} ControlDebtPublishWorkV2;

/* Compare directory identity, so a separately opened FD for the same
 * directory is valid while an identical file set in another directory is not. */
static bool
control_debt_named_directory_v2(const char *path, int original_fd, int directory)
{
	struct stat used, held, named;

	return fstat(directory, &used) == 0 && fstat(original_fd, &held) == 0
		&& lstat(path, &named) == 0 && S_ISDIR(named.st_mode)
		&& used.st_dev == held.st_dev && used.st_ino == held.st_ino
		&& named.st_dev == held.st_dev && named.st_ino == held.st_ino;
}

static void
control_debt_held_lwlock_v2(LWLock *lock, LWLockMode mode, void *held)
{
	(void)lock; (void)mode;
	*(bool *)held = true;
}

/* This narrow check cannot call the original Start's full Current: that
 * consumer still expects before ROOT until its complete delta is accepted. */
static inline bool
control_debt_publish_current_v2(ClusterControlDebtTransitionV2 *t,
	int global, ControlDebtPublishWorkV2 *w, bool check_holders)
{
	ClusterControlDebtTransitionViewV2 view;
	struct stat held, named;
	if (!cluster_control_root_debt_transition_get_v2(t, &view))
		return false;
	if (check_holders && t->publication_current &&
		(!t->publication_current(view.start, t, true) || !control_debt_relmap_rows_current(&view, true)))
		return false;

	/* A directory lookup can wait after we checked the sources. Recheck
	 * every original holder last, at both pre-publication write boundaries. */
	return !fstat(global, &held) && !lstat(w->directory, &named)
		&& S_ISDIR(named.st_mode) && debt_store_directory_safe(global)
		&& held.st_dev == w->original_directory.st_dev
		&& held.st_ino == w->original_directory.st_ino
		&& named.st_dev == held.st_dev && named.st_ino == held.st_ino
		&& (!t->publication_current || t->publication_current(view.start, t, check_holders));
}

static inline bool
control_debt_publish_capture_v2(ClusterControlDebtTransitionV2 *t,
	int global, ControlDebtPublishWorkV2 *w)
{
	return control_debt_publish_current_v2(t, global, w, false)
		&& cluster_control_root_registry_capture_reserved_v4(global,
			t->view.registry + 32, debt_get(t->view.registry, 16, 8),
			w->pair, &w->metadata, &w->capture)
		&& control_debt_publish_current_v2(t, global, w, false);
}

/* No new authorization entry point. Its future caller is the original owner,
 * after full original Start/selection admission and with their lifetime held.
 * The immutable transition is captured by that same owner, not caller input.
 * Once entered, refusal or ERROR retains all physical effects and is once-only.
 * The original Start caller must retain its existing failure duty on false;
 * the transition getter continues to expose data only, never a success flag. */
static inline bool
control_debt_transition_publish_files_v2(ClusterControlDebtTransitionV2 *t,
	int global, const char *primary, const char *backup, Size budget)
{
	ClusterControlDebtTransitionViewV2 v;
	ControlDebtPublishWorkV2 *w;
	ControlDebtWireImageV1 image;
	ControlDebtStoreAttemptV1 attempt = {0};
	Size reserve = 0, scratch = 33024;
	bool held = false;
	volatile bool ok = false;
	const char *name;
	if (!t || !primary || !backup || CritSectionCount
		|| !cluster_control_root_debt_transition_get_v2(t, &v)
		|| t->publish_attempted) return false;
	ForEachLWLockHeldByMe(control_debt_held_lwlock_v2, &held);
	if (held) return false;
	t->publish_attempted = true;
	if (v.batch_count > SIZE_MAX / sizeof(*w->basis)
		|| !debt_add(&reserve, 1, sizeof(*w), budget)
		|| (t->publication_current && !debt_add(&reserve, 1, sizeof(ControlDebtRelmapReplayV2), budget))
		|| !debt_add(&reserve, v.batch_count, sizeof(*w->basis), budget)
		|| !debt_add(&reserve, 1, sizeof(*t), budget)
		|| !debt_add(&reserve, v.batch_count, sizeof(*t->batches), budget)
		|| !debt_add(&reserve, t->byte_count, 1, budget)) return false;
	for (uint64 i = 0; i < v.batch_count; i++)
		scratch = Max(scratch, v.batches[i].basis_bytes);
	scratch = Max(scratch, v.registry_bytes);
	if (!debt_add(&reserve, scratch, 1, budget)) return false;
	w = calloc(1, sizeof(*w));
	if (!w) return false;
	w->immutable = -1;
	w->store.dir = -1;
	PG_TRY();
	{
		w->basis = calloc((Size)v.batch_count, sizeof(*w->basis));
		w->scratch = malloc(scratch);
		name = strrchr(primary, '/');
		if (w->basis && w->scratch && name && name != primary
			&& !strcmp(name + 1, "pgrac_control_root")
			&& strlen(primary) < sizeof(w->primary) && strlen(backup) < sizeof(w->backup)
			&& name - primary < sizeof(w->directory)) {
			memcpy(w->directory, primary, name - primary);
			memcpy(w->primary, primary, strlen(primary) + 1);
			snprintf(w->backup, sizeof(w->backup), "%s/pgrac_control_root.bak", w->directory);
			if (!strcmp(w->backup, backup) && !fstat(global, &w->original_directory)) {
				for (uint64 i = 0; i < v.batch_count; i++) {
					const ClusterControlDebtBasisViewV2 *b = v.batches + i;
					ControlDebtWireBatchV1 *to = w->basis + i;
					to->episode = b->episode; to->prepare = b->prepare;
					to->basis = b->basis; to->basis_bytes = b->basis_bytes;
					memcpy(to->basis_ref, b->basis_reference, 128);
					to->entry_count = debt_get(v.registry,
						debt_get(v.registry, 112, 8) + i * 384 + 56, 8);
				}
				memset(&image, 0, sizeof(image));
				image.registry = (uint8 *)v.registry; image.registry_bytes = v.registry_bytes;
				image.pages = (uint8 *)v.pages; image.page_bytes = v.page_bytes;
				image.batch_count = v.batch_count;
				memcpy(image.reference, v.prepared_reference, 128);
				/* Check the original holders after the last basis read and again
				 * after normalizing the backup, while ROOT still selects the old primary. */
				if (control_debt_root_candidate_v4(v.before_root, v.root_pair_bytes,
						&image, w->basis, v.batch_count, budget - reserve,
						w->pair, sizeof(w->pair))
					&& !memcmp(w->pair, v.after_root, sizeof(w->pair))
					&& control_debt_publish_capture_v2(t, global, w)
					&& !memcmp(w->pair, v.before_root, sizeof(w->pair))
					&& control_debt_store_prepare_v1(global, &image, w->basis,
						v.batch_count, budget - reserve, &attempt, NULL, &w->store)
					&& control_debt_publish_current_v2(t, global, w, true)
					&& control_debt_store_install_v1(global, &image, w->basis, v.batch_count, &w->store)
					&& control_debt_store_close_v1(&w->store)
					&& control_debt_publish_capture_v2(t, global, w)
					&& !memcmp(w->pair, v.before_root, sizeof(w->pair))
					&& write_durable_image_size_reserved(w->backup, v.before_root, 66560, w->readback)
					&& control_debt_publish_capture_v2(t, global, w)
					&& !memcmp(w->pair, v.before_root, 66560)
					&& !memcmp(w->pair + 66560, v.before_root, 66560)
					&& control_debt_publish_current_v2(t, global, w, true)
					&& write_durable_image_size_reserved(w->primary, v.after_root, 66560, w->readback)
					&& control_debt_publish_capture_v2(t, global, w)
					&& !memcmp(w->pair, v.after_root, sizeof(w->pair))) {
					char file[96];
					w->immutable = openat(global, "pgrac_recovery_registry",
						O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
					ok = w->immutable >= 0 && debt_store_directory_current(global, w->immutable);
					for (Size at = 0; ok && at < v.page_bytes; at += 33024) {
						uint8 hash[32]; debt_sha(v.pages + at, 33024, hash);
						debt_store_name(hash, false, file);
						ok = debt_store_object(w->immutable, file, image.pages + at, 33024,
							w->scratch, false, true);
					}
					debt_store_name(v.prepared_reference + 64, true, file);
					ok = ok && debt_store_object(w->immutable, file, image.registry,
						v.registry_bytes, w->scratch, false, true);
					for (uint64 i = 0; ok && i < v.batch_count; i++)
						ok = debt_store_basis_matches(w->immutable, w->basis + i, w->scratch);
					ok = ok && debt_store_directory_current(global, w->immutable)
						&& control_debt_publish_capture_v2(t, global, w)
						&& !memcmp(w->pair, v.after_root, sizeof(w->pair))
						&& (!t->publication_current || control_debt_relmap_rows_current(&v, false));
				}
			}
		}
	}
	PG_FINALLY();
	{
		if (!control_debt_store_close_v1(&w->store)) ok = false;
		if (w->immutable >= 0 && close(w->immutable)) ok = false;
		ok = ok && control_debt_publish_current_v2(t, global, w, false);
		free(w->scratch); free(w->basis); free(w);
	}
	PG_END_TRY();
	return ok;
}

/* Use the path and FD of the same private selection. The original Start must
 * still authorize this particular transition at each ROOT publication step. */
static inline bool
control_debt_publish_bound_v2(ClusterControlDebtTransitionV2 *transition, int directory,
	const char *selected_path, Size budget)
{
	ClusterControlDebtTransitionViewV2 view;
	char primary[MAXPGPATH], backup[MAXPGPATH];
	int nprimary, nbackup;

	if (!selected_path || !cluster_control_root_debt_transition_get_v2(transition, &view)
		|| !ClusterColdRecoveryDebtPublishingV2(view.start, transition, false))
		return false;
	nprimary = snprintf(primary, sizeof(primary), "%s/pgrac_control_root", selected_path);
	nbackup = snprintf(backup, sizeof(backup), "%s/pgrac_control_root.bak", selected_path);
	if (nprimary < 0 || (Size)nprimary >= sizeof(primary)
		|| nbackup < 0 || (Size)nbackup >= sizeof(backup))
		return false;
	transition->publication_current = ClusterColdRecoveryDebtPublishingV2;
	return control_debt_transition_publish_files_v2(transition, directory, primary, backup, budget);
}

/* This independent observer is deliberately separate from the publisher's
 * result. Candidate bytes alone, or the old backup alone, never select debt.
 * All original snapshots stay private and unchanged even when I/O refuses. */
bool
cluster_control_root_debt_transition_readback_v2(const ClusterControlDebtTransitionV2 *t,
	int global, Size budget)
{
	ClusterControlDebtTransitionViewV2 v, confirmed;
	struct stat directory, final_directory;
	ControlDebtWireImageV1 image;
	struct ReadbackWork {
		ControlDebtWireImageV1 *loaded;
		ControlDebtWireBatchV1 *basis;
		uint8 candidate[133120];
	} *w;
	Size reserve = 0;
	bool held = false;
	volatile bool ok = false;

	if (global < 0 || CritSectionCount
		|| !cluster_control_root_debt_transition_get_v2(t, &v))
		return false;
	ForEachLWLockHeldByMe(control_debt_held_lwlock_v2, &held);
	if (held || !debt_add(&reserve, 1, sizeof(*w), budget)
		|| !debt_add(&reserve, 1, sizeof(*t), budget)
		|| !debt_add(&reserve, t->byte_count, 1, budget)
		|| !debt_add(&reserve, v.batch_count, sizeof(*t->batches), budget)
		|| !debt_add(&reserve, v.batch_count, sizeof(*w->basis), budget)
		|| fstat(global, &directory) || !S_ISDIR(directory.st_mode)
		|| !debt_store_directory_safe(global)
		|| !control_debt_selection_directory_v2(v.selection, global))
		return false;
	w = calloc(1, sizeof(*w));
	if (!w)
		return false;
	PG_TRY();
	{
		w->basis = calloc((Size)v.batch_count, sizeof(*w->basis));
		if (w->basis) {
			for (uint64 i = 0; i < v.batch_count; i++) {
				const ClusterControlDebtBasisViewV2 *b = v.batches + i;
				ControlDebtWireBatchV1 *to = w->basis + i;

				to->episode = b->episode; to->prepare = b->prepare;
				to->basis = b->basis; to->basis_bytes = b->basis_bytes;
				memcpy(to->basis_ref, b->basis_reference, 128);
				to->entry_count = debt_get(v.registry,
					debt_get(v.registry, 112, 8) + i * 384 + 56, 8);
			}
			memset(&image, 0, sizeof(image));
			image.registry = (uint8 *)v.registry; image.registry_bytes = v.registry_bytes;
			image.pages = (uint8 *)v.pages; image.page_bytes = v.page_bytes;
			image.batch_count = v.batch_count;
			memcpy(image.reference, v.prepared_reference, 128);
			ok = control_debt_root_candidate_v4(v.before_root, v.root_pair_bytes,
					&image, w->basis, v.batch_count, budget - reserve,
					w->candidate, sizeof(w->candidate))
				&& !memcmp(w->candidate, v.after_root, sizeof(w->candidate))
				&& control_debt_store_load_selected_v4(global, v.after_root,
					v.root_pair_bytes, v.registry + 32, debt_get(v.registry, 16, 8),
					budget - reserve, &w->loaded)
				&& w->loaded->batch_count == v.batch_count
				&& w->loaded->registry_bytes == v.registry_bytes
				&& w->loaded->page_bytes == v.page_bytes
				&& !memcmp(w->loaded->reference, v.prepared_reference, 128)
				&& !memcmp(w->loaded->registry, v.registry, v.registry_bytes)
				&& !memcmp(w->loaded->pages, v.pages, v.page_bytes)
				&& !fstat(global, &final_directory)
				&& directory.st_dev == final_directory.st_dev
				&& directory.st_ino == final_directory.st_ino
				&& debt_store_directory_safe(global)
				&& cluster_control_root_debt_transition_get_v2(t, &confirmed)
				&& !memcmp(&v, &confirmed, sizeof(v))
				&& control_debt_selection_directory_v2(confirmed.selection, global)
				&& control_debt_relmap_rows_current(&confirmed, false);
		}
	}
	PG_FINALLY();
	{
		control_debt_wire_destroy_v1(&w->loaded);
		free(w->basis); free(w);
	}
	PG_END_TRY();
	return ok;
}

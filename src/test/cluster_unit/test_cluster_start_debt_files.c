/*-------------------------------------------------------------------------
 *
 * test_cluster_start_debt_files.c
 *    Original control publisher and reader linked to the original Start actor.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_start_debt_files.c
 *
 * NOTES
 *    Files, complete codecs, publisher and reader are real. The linked Start
 *    fixture supplies the shared actor, CF and exception stack. Its process
 *    identity is controlled; this is not a backend recovery execution.
 *
 *-------------------------------------------------------------------------
 */
#define USE_PGRAC_CLUSTER 1
#include "postgres.h"
#include "miscadmin.h"
#include <unistd.h>
#include "storage/fd.h"
#include "unit_test.h"
#include "test_cluster_start_debt_files.h"
#include "cluster/cluster_recovery_debt_internal.h"
#undef UT_DEFINE_GLOBALS
#define UT_DEFINE_GLOBALS() /* The ROOT object also links its native durable-file path. */
bool enableFsync = true;
int pg_fsync(int fd) { return fsync(fd); }

/* The original Start fixture owns TAP bookkeeping. */

#include "../../backend/cluster/cluster_control_root_registry_private.h"

/* Deliver the fault only after the real reader reread and closed both ROOTs. */
static bool
start_debt_files_capture_pair(int dir, const uint8 storage[16], uint64 sys,
	uint8 pair[133120], ControlRootImage *metadata, ControlRootCaptureWorkV4 *work)
{
	if (!cluster_control_root_registry_capture_reserved_v4(dir, storage, sys, pair, metadata, work))
		return false;
	start_debt_files_root_step();
	return true;
}

/* The original Start fixture uses PID 81 throughout its complete inputs. */
static pid_t start_debt_files_process(void) { return 81; }
#define getpid start_debt_files_process
#define CONTROL_DEBT_SHARED_ACTOR_TEST 1
#define CONTROL_DEBT_RESTART_READ_HOOK start_debt_files_read_step
#define CONTROL_DEBT_PUBLISH_TEST_MAIN start_debt_files_old_main
int start_debt_files_old_main(void);
#define cluster_control_root_debt_transition_readback_v2 start_debt_files_readback_v2
#define cluster_control_root_registry_capture_reserved_v4 start_debt_files_capture_pair
#include "test_cluster_control_debt_publish.c"
#undef cluster_control_root_registry_capture_reserved_v4
#undef cluster_control_root_debt_transition_readback_v2
#undef getpid

bool
cluster_control_root_debt_transition_get_v2(const ClusterControlDebtTransitionV2 *t,
	ClusterControlDebtTransitionViewV2 *out)
{
	return publisher_transition_get_v2(t, out);
}

int
start_debt_files_before(uint8 *pair, Size bytes, ClusterControlRootFileToken *primary,
	uint8 storage[16])
{
	ControlRootImage *meta = malloc(sizeof(*meta));
	pg_crc32c crc;
	if (!meta || bytes != sizeof(restart_before)) abort();
	publisher_renames = 0;
	restart_distinct_bases = true;
	restart_begin(130, 2);
	if (snprintf(publisher_primary, sizeof(publisher_primary), "%s/pgrac_control_root", store_path) >= sizeof(publisher_primary)
		|| snprintf(publisher_backup, sizeof(publisher_backup), "%s/pgrac_control_root.bak", store_path) >= sizeof(publisher_backup)) abort();
	if (!cluster_control_root_registry_decode_v4(restart_before, bytes / 2,
		restart_storage, restart_system, meta)) abort();
	memset(primary, 0, sizeof(*primary));
	memcpy(storage, restart_storage, 16);
	memcpy(primary->authority_uuid, meta->header.authority_uuid, 16);
	primary->format_version = 4;
	primary->record_count = CLUSTER_CONTROL_ROOT_RECORD_COUNT;
	primary->file_txn_seq = meta->header.file_txn_seq;
	primary->system_identifier = restart_system;
	primary->activation_state = meta->header.activation_state;
	primary->body_crc32c = meta->header.body_crc32c;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, restart_before, CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_BYTES - 4);
	FIN_CRC32C(crc);
	primary->header_crc32c = crc;
	debt_sha(restart_before, bytes / 2, primary->image_sha256);
	free(meta);
	memcpy(pair, restart_before, bytes);
	return store_global;
}

ClusterControlDebtTransitionV2 *
start_debt_files_build(const struct ClusterRecoveryStartV1 *start,
	const ClusterControlRelmapSelectionV2 *selection)
{
	return control_debt_transition_build_v2(start, selection, restart_before,
		sizeof(restart_before), image, debt_batches, restart_nb, START_DEBT_FILES_BUDGET);
}

bool start_debt_files_publish(ClusterControlDebtTransitionV2 *t) { return publisher_run(t); }
bool
cluster_control_debt_publish_selected_v2(ClusterControlDebtTransitionV2 *t, int directory, Size budget)
{
	return directory == store_global && control_debt_publish_bound_v2(t, directory, store_path, budget);
}

static char moved_directory[MAXPGPATH];

void
start_debt_files_move_directory(void)
{
	strlcpy(moved_directory, "/tmp/pgrac-debt-moved-XXXXXX", sizeof(moved_directory));
	if (!mkdtemp(moved_directory) || rename(store_path, moved_directory) || mkdir(store_path, 0700))
		abort();
}

void
start_debt_files_restore_directory(void)
{
	if (rename(moved_directory, store_path)) abort();
}

bool
start_debt_files_old_primary(void)
{
	uint8 *pair = malloc(sizeof(restart_before));
	ControlRootImage *metadata = malloc(sizeof(*metadata));
	bool ok = pair && metadata && cluster_control_root_registry_capture_v4(store_global,
		restart_storage, restart_system, pair, metadata) && !memcmp(pair, restart_before, 66560);

	free(metadata);
	free(pair);
	return ok;
}

bool
start_debt_files_immutable_current(void)
{
	ControlDebtWireImageV1 *loaded = NULL;
	bool ok = control_debt_store_load_v1(store_global, image->reference, START_DEBT_FILES_BUDGET, &loaded)
		&& loaded->page_bytes == image->page_bytes && !memcmp(loaded->pages, image->pages, image->page_bytes)
		&& loaded->registry_bytes == image->registry_bytes && !memcmp(loaded->registry, image->registry, image->registry_bytes);

	control_debt_wire_destroy_v1(&loaded);
	return ok;
}

void start_debt_files_reset(void) { reset_faults(); }
void
start_debt_files_counts(unsigned *r, unsigned *w, unsigned *s)
{
	*r = reads; *w = writes; *s = syncs;
}
uint64 start_debt_files_digest(uint8 digest[32]) { return restart_tree_digest(digest); }

void
start_debt_files_damage(unsigned kind)
{
	int fd, dir;
	uint8 byte;
	char name[96];
	if (kind < 2) {
		fd = openat(store_global, kind ? "pgrac_control_root.bak" : "pgrac_control_root", O_RDWR);
		if (fd < 0 || pread(fd, &byte, 1, 1400) != 1) abort();
		byte ^= 1;
		if (pwrite(fd, &byte, 1, 1400) != 1 || close(fd)) abort();
		return;
	}
	dir = openat(store_global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY);
	if (dir < 0) abort();
	if (kind == 2) {
		uint8 hash[32];
		debt_sha(image->pages + image->page_bytes - 33024, 33024, hash);
		debt_store_name(hash, false, name);
	} else if (kind == 3) debt_store_name(image->reference + 64, true, name);
	else if (kind == 4) debt_store_basis_name(restart_older_ref, name);
	else abort();
	if (unlinkat(dir, name, 0) || close(dir)) abort();
}

void
start_debt_files_end(ClusterControlDebtTransitionV2 **t)
{
	control_debt_transition_destroy_v2(t);
	restart_end();
}

/* Exercise the same post-Accept directory reader as the retained WAL scope. */
bool
start_debt_files_selected(const struct ClusterRecoveryDebtProjectionV2 *accepted)
{
	ControlRootImage *meta = malloc(sizeof(*meta));
	uint8 *pair = malloc(sizeof(restart_before));
	ClusterControlRootFileToken token;
	bool ok = meta && pair && cluster_control_debt_read_selected_v2(accepted, store_global,
		restart_storage, restart_system, pair, meta, &token);
	free(pair);
	free(meta);
	return ok;
}

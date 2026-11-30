/*-------------------------------------------------------------------------
 *
 * cluster_undo_smgr.c
 *	  pgrac undo segment file I/O abstraction layer (spec-3.7 D7 carryover,
 *	  spec-3.8 真 ship implementation).
 *
 *	  Provides block-level read/write/create/fsync of per-instance undo
 *	  segment files.  Wraps the same BasicOpenFile + pg_pread/pwrite +
 *	  pg_fsync I/O pattern used inline by cluster_undo_record.c +
 *	  cluster_undo_alloc.c.
 *
 *	  The spec-3.8 hardening path wires cluster_undo_record.c and the
 *	  lifecycle helpers through this layer so undo I/O has one block-level
 *	  abstraction.  spec-3.9 CR construction + spec-3.10 CR cache will hook
 *	  above this layer.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * Spec: spec-3.8-undo-segment-lifecycle-autoextend.md (FROZEN v0.3 +
 *       Hardening v1.0.1;  D7 carryover from spec-3.7 Hardening v1.0.3)
 *
 * IDENTIFICATION
 *	  src/backend/cluster/storage/cluster_undo_smgr.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_undo_capacity.h"
#include "cluster/cluster_tt_inventory.h"
#include "cluster/cluster_undo_recovery.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "miscadmin.h"
#include "common/file_perm.h"
#include "storage/fd.h"
#include "storage/ipc.h" /* before_shmem_exit (fd cache cleanup) */
#include "utils/elog.h"
#include "utils/resowner.h"

#include "cluster/cluster_undo_gcs.h"		 /* cluster_undo_intent_for_owner (D2-2) */
#include "cluster/cluster_recovery_ctrc_record.h"
#include "cluster/cluster_undo_record_api.h" /* smgr syscall counter bumps */
#include "cluster/cluster_undo_smgr.h"
#include "cluster/cluster_recovery_ctrc_record.h"
#include "cluster/cluster_undo_segment.h"
#include "cluster/cluster_undo_segment_init.h"
#include "cluster/cluster_wal_inputs.h"
#include "cluster/storage/cluster_undo_alloc.h"
#include "cluster/storage/cluster_undo_block0.h"

#ifdef USE_PGRAC_CLUSTER
#include "access/clog_file.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_wal_thread.h"
#include "common/cluster_recovery_bootstrap.h"
#endif


/*
 * P0 perf hardening (2026-05-31): per-backend undo segment fd cache.
 *
 *	The hot undo write path called open()+pread/pwrite()+close() per record
 *	(8.5 open + 8.5 close per TPC-B txn).  Cache ONE O_RDWR fd for the
 *	most-recently-used (segment, owner) — O_RDWR serves both read_block and
 *	write_block.  Self-heals on (segment, owner) mismatch (close old + open
 *	new).  Normal COMMIT preserves the cache; PREPARE/ABORT full teardown,
 *	cache-key mismatch, and before_shmem_exit close it.  Per-backend fds to a
 *	shared segment file are independent; each pwrites its own offset range, so
 *	DATA writes remain disjoint; block-zero writes use its content lock.
 */
static uint32 cached_fd_segment = 0; /* 0 = empty */
static uint8 cached_fd_owner = 0;
/*
 * spec-5.22b D2-2: the intent is part of the cache key.  A given (segment,
 * owner) resolves to a DIFFERENT physical path for RUNTIME_SHARED (shared
 * root) vs MATERIALIZED_LOCAL (local DataDir), so a cached fd opened under
 * one intent must never be reused for the other.
 */
static ClusterUndoPathIntent cached_fd_intent = CLUSTER_UNDO_PATH_RUNTIME_SHARED;
static int cached_fd = -1;
/* A reopened file may reuse both the descriptor number and the same inode. */
static uint64 cached_fd_generation;
static bool cached_fd_exit_registered = false;
static uint64 provision_temp_counter = 0;

/* Backend-local, stack-owned registrations. A FATAL takes the shmem exit
 * path without unwinding PG_FINALLY. Retire these before the bank detaches. */
static dlist_head active_header_writers = DLIST_STATIC_INIT(active_header_writers);

static bool
header_inventory_registered(const ClusterTTInventoryFlush *writer)
{
	return writer != NULL && writer->write.owner == &writer->write
		   && !dlist_node_is_detached(&writer->registration);
}

static bool
header_inventory_retire(ClusterTTInventoryFlush *writer, const ClusterTTInventoryImageKey *key,
						const PGAlignedBlock *image)
{
	bool published = false;

	if (header_inventory_registered(writer)) {
		int saved_errno = errno;

		published = cluster_tt_inventory_finish(&writer->write, key, image);
		dlist_delete_thoroughly(&writer->registration);
		writer->slot_patch = NULL;
		writer->written = false;
		errno = saved_errno;
	}
	return published;
}

static void
header_inventory_end(ClusterTTInventoryFlush *writer)
{
	header_inventory_retire(writer, NULL, NULL);
}

static void header_inventory_begin(ClusterUndoPathIntent intent, uint32 segment_id,
								   uint8 owner_instance, ClusterTTInventoryFlush *writer);
static bool provision_fsync_parent(const char *final_path);
static bool header_write_recorded(int fd, ClusterUndoPathIntent intent, uint32 segment_id,
								  uint8 owner_instance);

#define PGRD_MIRROR_NAME "pgrac_undo_root.control"
#define PGRD_MIRROR_TEMP_MARKER ".pgrac-rdtmp."

typedef enum ProvisionTempNameClass {
	PROVISION_TEMP_NAME_ORDINARY,
	PROVISION_TEMP_NAME_CURRENT_BOOT,
	PROVISION_TEMP_NAME_BOOT_FOREIGN,
	PROVISION_TEMP_NAME_MALFORMED
} ProvisionTempNameClass;

static bool
provision_decimal_token(const char **cursor, uint64 *value)
{
	const char *p = *cursor;
	uint64 result = 0;

	if (*p < '0' || *p > '9')
		return false;
	if (*p == '0' && p[1] >= '0' && p[1] <= '9')
		return false;
	while (*p >= '0' && *p <= '9') {
		uint64 digit = (uint64)(*p - '0');

		if (result > (UINT64_MAX - digit) / 10)
			return false;
		result = result * 10 + digit;
		p++;
	}
	*cursor = p;
	*value = result;
	return true;
}

static ProvisionTempNameClass
provision_temp_name_class(const char *name, uint8 owner_instance)
{
	static const char marker[] = ".dat.pgrac-b0tmp.";
	const char *p;
	const char *start_begin;
	const char *pid_begin;
	const char *pid_end;
	char current_start[32];
	char current_pid[32];
	uint64 segment_id;
	uint64 ignored;
	int start_len;
	int pid_len;

	if (strstr(name, ".pgrac-b0tmp") == NULL)
		return PROVISION_TEMP_NAME_ORDINARY;
	if (strncmp(name, "seg_", 4) != 0)
		return PROVISION_TEMP_NAME_MALFORMED;
	p = name + 4;
	if (!provision_decimal_token(&p, &segment_id) || segment_id == 0 || segment_id > UINT16_MAX
		|| strncmp(p, marker, sizeof(marker) - 1) != 0
		|| ((segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE) + 1 != (uint64)owner_instance)
		return PROVISION_TEMP_NAME_MALFORMED;
	p += sizeof(marker) - 1;
	start_begin = p;
	if (!provision_decimal_token(&p, &ignored) || *p++ != '.')
		return PROVISION_TEMP_NAME_MALFORMED;
	pid_begin = p;
	if (!provision_decimal_token(&p, &ignored))
		return PROVISION_TEMP_NAME_MALFORMED;
	pid_end = p;
	if (*p++ != '.' || !provision_decimal_token(&p, &ignored) || ignored == 0 || *p != '\0')
		return PROVISION_TEMP_NAME_MALFORMED;

	start_len = snprintf(current_start, sizeof(current_start), "%lld", (long long)MyStartTimestamp);
	pid_len = snprintf(current_pid, sizeof(current_pid), "%d", MyProcPid);
	if (start_len < 0 || start_len >= (int)sizeof(current_start) || pid_len < 0
		|| pid_len >= (int)sizeof(current_pid))
		return PROVISION_TEMP_NAME_MALFORMED;
	if ((size_t)start_len == (size_t)((pid_begin - 1) - start_begin)
		&& memcmp(start_begin, current_start, (size_t)start_len) == 0
		&& (size_t)pid_len == (size_t)(pid_end - pid_begin)
		&& memcmp(pid_begin, current_pid, (size_t)pid_len) == 0)
		return PROVISION_TEMP_NAME_CURRENT_BOOT;
	return PROVISION_TEMP_NAME_BOOT_FOREIGN;
}

static void
fd_cache_close(void)
{
	if (cached_fd >= 0) {
		close(cached_fd);
		cluster_undo_record_note_smgr_close();
		cached_fd = -1;
		cached_fd_segment = 0;
		cached_fd_owner = 0;
	}
}

static void
fd_cache_on_exit(int code, Datum arg)
{
	(void)code;
	(void)arg;
	while (!dlist_is_empty(&active_header_writers))
		header_inventory_end(
			dlist_head_element(ClusterTTInventoryFlush, registration, &active_header_writers));
	fd_cache_close();
}

void
cluster_undo_smgr_ensure_exit_hook(void)
{
	if (!cached_fd_exit_registered) {
		before_shmem_exit(fd_cache_on_exit, (Datum)0);
		cached_fd_exit_registered = true;
	}
}

/*
 * get_segment_fd -- return a cached O_RDWR fd for (segment, owner), opening
 *	(and caching) one on a miss.  Returns -1 on open failure.  The caller MUST
 *	NOT close the returned fd (the cache owns it).
 */
static int
get_segment_fd(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance)
{
	char path[MAXPGPATH];
	int fd;
	bool resolved = false;

	/* A cached descriptor carries no recovery authority. */
	if (intent == CLUSTER_UNDO_PATH_RECOVERY_SHARED) {
		if (cluster_undo_path_resolve(intent, owner_instance, segment_id, path, sizeof(path))
			!= 0) {
			fd_cache_close();
			return -1;
		}
		resolved = true;
	}

	if (cached_fd >= 0 && cached_fd_segment == segment_id && cached_fd_owner == owner_instance
		&& cached_fd_intent == intent)
		return cached_fd; /* hit */

	fd_cache_close(); /* miss: drop the stale fd first */

	if (!resolved
		&& cluster_undo_path_resolve(intent, owner_instance, segment_id, path, sizeof(path)) != 0)
		return -1;
	fd = BasicOpenFile(path, O_RDWR | PG_BINARY);
	if (fd < 0)
		return -1;
	cluster_undo_record_note_smgr_open();

	cached_fd = fd;
	if (cached_fd_generation != UINT64_MAX)
		cached_fd_generation++;
	cached_fd_segment = segment_id;
	cached_fd_owner = owner_instance;
	cached_fd_intent = intent;
	cluster_undo_smgr_ensure_exit_hook();
	return fd;
}

/*
 * cluster_undo_smgr_fd_cache_reset -- close the cached fd during full local
 *	teardown or explicit cache invalidation.  Normal COMMIT does not call it.
 */
void
cluster_undo_smgr_fd_cache_reset(void)
{
	fd_cache_close();
}

static bool
undo_recovery_file_stat(int fd, ClusterUndoSmgrRecoveryFileV1 *file)
{
	struct stat st;

	if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0)
		return false;
	memset(file, 0, sizeof(*file));
	file->exists = true;
	file->device = st.st_dev;
	file->inode = st.st_ino;
	file->size = st.st_size;
	return true;
}

static bool
undo_recovery_file_same(const ClusterUndoSmgrRecoveryFileV1 *a,
						const ClusterUndoSmgrRecoveryFileV1 *b)
{
	return a->exists == b->exists && a->device == b->device && a->inode == b->inode
		   && a->size == b->size;
}

static bool
undo_recovery_read(int fd, uint64 size, uint32 block, char out[BLCKSZ])
{
	uint64 offset = (uint64)block * BLCKSZ;
	Size length = size <= offset ? 0 : Min(size - offset, BLCKSZ);

	memset(out, 0, BLCKSZ);
	if (length == 0)
		return true;
	/* Known EOF is zero extension. An unexpected short/error read is not. */
	return pg_pread(fd, out, length, (off_t)offset) == (ssize_t)length;
}

#ifdef USE_PGRAC_CLUSTER
/* An unpublished creation child has no crash-left runtime TT to resolve.
 * Validate the COMPLETE original BOOT batch instead. Only an explicitly
 * registered initial TT is read, through the original smgr path and one
 * address-bound native borrow; the cohort's unregistered local seg_0 seed is
 * never opened. This grants neither a runtime/redo owner nor a TT writer. */
bool
cluster_undo_smgr_creation_startup_v2(void)
{
	const PgracInitdbRecoveryContext *creator = cluster_wal_thread_initdb_recovery_context();
	ClusterControlNativeTableInfoV2 selected, current;
	ClusterRecoveryFileIdentityV2 boot[PGRAC_INITDB_BOOT_FILES_V2];
	ClusterControlNativeModeV2 mode = cluster_control_native_files_mode_v2();
	uint64 relmaps;

	if (creator == NULL && mode != CLUSTER_NATIVE_FILES_CREATION_V2)
		return false;
	if (creator == NULL || mode != CLUSTER_NATIVE_FILES_CREATION_V2
		|| MyBackendType != B_STANDALONE_BACKEND || IsUnderPostmaster
		|| IsPostmasterEnvironment || cluster_node_id != -1
		|| !(IsBootstrapProcessingMode() || IsInitProcessingMode())
		|| RecoveryInProgress() || HotStandbyActive()
		|| !cluster_control_native_files_info_v2(&selected)
		|| selected.mode != CLUSTER_NATIVE_FILES_CREATION_V2
		|| selected.table_generation == 0 || creator->creator_pid == 0
		|| selected.startup_generation != creator->creator_pid
		|| selected.reservation_count != 0
		|| memcmp(&selected.creation, creator, sizeof(*creator)) != 0
		|| !pgrac_initdb_recovery_boot_v2(&selected.creation, boot))
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("native creation startup requires its original complete BOOT batch")));
	relmaps = (selected.creation.cohort[0] || selected.creation.cohort[1])
		&& selected.creation.cohort_origin != 0 ? 0 : 4;
	if (selected.count != relmaps + selected.creation.boot_file_count)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("native creation startup has an incomplete file inventory")));
	for (unsigned i = 0; i < selected.creation.boot_file_count; i++) {
		ClusterControlNativeFileBorrowV2 borrow = {0};
		ClusterControlFileKeyV2 key = {0};
		uint8 reference[CLUSTER_CLOG_FILE_REFERENCE_BYTES];
		volatile int fd = -1;
		volatile bool ok = false;

		key.kind = boot[i].kind;
		key.origin = boot[i].origin;
		key.object_id = boot[i].object_id;
		if (!cluster_control_native_file_acquire_v2(&key, &borrow))
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("native creation BOOT file is not registered")));
		PG_TRY();
		{
			ok = borrow.table_generation == selected.table_generation
				&& borrow.startup_generation == selected.startup_generation
				&& cluster_recovery_file_identity_encode_v2(&boot[i], reference, sizeof(reference))
				&& cluster_recovery_file_identity_matches_v2(reference, sizeof(reference), &borrow.expected)
				&& cluster_control_native_file_current_v2(&borrow);
			if (ok && boot[i].kind == CLUSTER_RECOVERY_FILE_UNDO_V2) {
				ClusterRecoveryBootFileV2 observed;
				char path[MAXPGPATH];
				struct stat before, after, named;

				/* The creator parser admits only its explicit initial TT0 here.
				 * The BOOT reader compares its full pristine TT40 image and
				 * zero tail, not a terminal bit or a fabricated local owner. */
				ok = cluster_undo_path_resolve(CLUSTER_UNDO_PATH_MATERIALIZED_LOCAL,
					boot[i].origin + 1, boot[i].object_id, path, sizeof(path)) == 0
					&& (fd = BasicOpenFile(path, O_RDONLY | PG_BINARY | O_NOFOLLOW)) >= 0
					&& fstat(fd, &before) == 0
					&& cluster_control_native_file_current_v2(&borrow)
					&& cluster_undo_bootstrap_read_v2(fd, &boot[i], &observed)
					&& fstat(fd, &after) == 0
					&& fstatat(AT_FDCWD, path, &named, AT_SYMLINK_NOFOLLOW) == 0
					&& before.st_dev == after.st_dev && before.st_ino == after.st_ino
					&& before.st_size == after.st_size && after.st_dev == named.st_dev
					&& after.st_ino == named.st_ino && after.st_size == named.st_size
					&& cluster_control_native_file_current_v2(&borrow);
			}
		}
		PG_FINALLY();
		{
			if (fd >= 0 && close(fd) != 0)
				ok = false;
			if (!cluster_control_native_file_release_v2(&borrow))
				ereport(PANIC, (errcode(ERRCODE_INTERNAL_ERROR),
								errmsg("could not return native creation BOOT file borrow")));
		}
		PG_END_TRY();
		if (!ok)
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("native creation BOOT file does not match its initial identity")));
	}
	if (creator != cluster_wal_thread_initdb_recovery_context()
		|| !cluster_control_native_files_info_v2(&current)
		|| current.mode != selected.mode || current.table_generation != selected.table_generation
		|| current.startup_generation != selected.startup_generation
		|| current.count != selected.count || current.reservation_count != 0
		|| memcmp(&current.creation, &selected.creation, sizeof(current.creation)) != 0)
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("native creation startup batch changed during validation")));
	return true;
}

#endif

bool
cluster_undo_smgr_recovery_probe_v1(uint32 segment, uint8 instance,
									ClusterUndoSmgrRecoveryFileV1 *file, char block0[BLCKSZ])
{
	ClusterUndoSmgrRecoveryFileV1 observed = { 0 };
	PGAlignedBlock page = { 0 };
	char path[MAXPGPATH];
	int flags = O_RDONLY | PG_BINARY;
	int fd;
	bool ok;

	if (file == NULL || block0 == NULL
		|| cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, instance, segment, path,
									 sizeof(path))
			   != 0)
		return false;
#ifdef O_NOFOLLOW
	flags |= O_NOFOLLOW;
#endif
	fd = BasicOpenFile(path, flags);
	if (fd < 0) {
		if (errno != ENOENT)
			return false;
	} else {
		ok = undo_recovery_file_stat(fd, &observed)
			 && undo_recovery_read(fd, observed.size, 0, page.data);
		if (close(fd) != 0)
			ok = false;
		if (!ok)
			return false;
	}
	*file = observed;
	memcpy(block0, page.data, BLCKSZ);
	return true;
}

bool
cluster_undo_smgr_recovery_read_block_v1(uint32 segment, uint8 instance, uint32 block,
										 const ClusterUndoSmgrRecoveryFileV1 *expected,
										 char out[BLCKSZ])
{
	ClusterUndoSmgrRecoveryFileV1 observed;
	PGAlignedBlock page;
	char path[MAXPGPATH];
	int flags = O_RDONLY | PG_BINARY;
	int fd;
	bool ok;

	if (expected == NULL || out == NULL || block >= UNDO_BLOCKS_PER_SEGMENT
		|| cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, instance, segment, path,
									 sizeof(path))
			   != 0)
		return false;
#ifdef O_NOFOLLOW
	flags |= O_NOFOLLOW;
#endif
	fd = BasicOpenFile(path, flags);
	if (fd < 0) {
		if (errno != ENOENT || expected->exists)
			return false;
		memset(out, 0, BLCKSZ);
		return true;
	}
	ok = undo_recovery_file_stat(fd, &observed) && undo_recovery_file_same(expected, &observed)
		 && undo_recovery_read(fd, observed.size, block, page.data);
	if (close(fd) != 0)
		ok = false;
	if (ok)
		memcpy(out, page.data, BLCKSZ);
	return ok;
}

static bool cluster_undo_smgr_recovery_materialize_v1_capacity_body(
	uint32 segment, uint8 instance, const ClusterUndoSmgrRecoveryFileV1 *expected,
	const char block0[BLCKSZ], const char final_header[BLCKSZ], ClusterTTInventoryFlush *writer);

bool
cluster_undo_smgr_recovery_materialize_v1(uint32 segment, uint8 instance,
										  const ClusterUndoSmgrRecoveryFileV1 *expected,
										  const char block0[BLCKSZ],
										  const char final_header[BLCKSZ])
{
	volatile ClusterTTInventoryFlush writer = { 0 };
	bool entered = cluster_undo_capacity_write_scope_begin();
	bool result;

	PG_TRY();
	{
		result = cluster_undo_smgr_recovery_materialize_v1_capacity_body(
			segment, instance, expected, block0, final_header, (ClusterTTInventoryFlush *)&writer);
	}
	PG_FINALLY();
	{
		header_inventory_end((ClusterTTInventoryFlush *)&writer);
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static bool
cluster_undo_smgr_recovery_materialize_v1_capacity_body(
	uint32 segment, uint8 instance, const ClusterUndoSmgrRecoveryFileV1 *expected,
	const char block0[BLCKSZ], const char final_header[BLCKSZ], ClusterTTInventoryFlush *writer)
{
	ClusterUndoSmgrRecoveryFileV1 observed;
	PGAlignedBlock page;
	char path[MAXPGPATH], checked[MAXPGPATH], parent[MAXPGPATH];
	int flags = O_RDWR | PG_BINARY;
	int fd;
	bool ok;

	if (expected == NULL || block0 == NULL || final_header == NULL
		|| !cluster_undo_segment_header_identity_ok(final_header, segment, instance)
		|| cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, instance, segment, path,
									 sizeof(path))
			   != 0)
		return false;
	fd_cache_close();
	strlcpy(parent, path, sizeof(parent));
	get_parent_directory(parent);
	if (!expected->exists) {
		/* The canonical undo root already exists; create only this instance's
		 * native directory, never an alternative local root. */
		if (mkdir(parent, pg_dir_create_mode) != 0 && errno != EEXIST)
			return false;
		flags |= O_CREAT | O_EXCL;
	}
#ifdef O_NOFOLLOW
	flags |= O_NOFOLLOW;
#endif
	if (cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, instance, segment, checked,
								  sizeof(checked))
			!= 0
		|| strcmp(path, checked) != 0)
		return false;
	/* Creation makes the name visible at open. An existing file is changed
	 * only after its predecessor has matched below. */
	if (!expected->exists) {
		header_inventory_begin(CLUSTER_UNDO_PATH_RECOVERY_SHARED, segment, instance, writer);
		cluster_undo_capacity_write_mark();
	}
	fd = BasicOpenFile(path, flags);
	if (fd < 0)
		return false;
	ok = undo_recovery_file_stat(fd, &observed);
	if (ok && expected->exists)
		ok = undo_recovery_file_same(expected, &observed)
			 && undo_recovery_read(fd, observed.size, 0, page.data)
			 && memcmp(page.data, block0, BLCKSZ) == 0;
	if (ok)
		ok = cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, instance, segment,
									   checked, sizeof(checked))
				 == 0
			 && strcmp(path, checked) == 0;
	if (ok) {
		if (expected->exists)
			header_inventory_begin(CLUSTER_UNDO_PATH_RECOVERY_SHARED, segment, instance, writer);
		cluster_undo_capacity_write_mark();
		ok = ftruncate(fd, UNDO_SEGMENT_SIZE_BYTES) == 0 && pg_fsync(fd) == 0;
	}
	if (close(fd) != 0)
		ok = false;
	/* Sync both the file name and the possibly newly created instance dir.
	 * Do this on retries too: a previous directory sync may have failed. */
	return ok && provision_fsync_parent(path) && provision_fsync_parent(parent);
}


bool
cluster_undo_smgr_read_block(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
							 uint32 block_no, char *buf)
{
	int fd;
	off_t offset;
	ssize_t nread;
	bool ok;

	if (buf == NULL || block_no >= UNDO_BLOCKS_PER_SEGMENT)
		return false;

	fd = get_segment_fd(intent, segment_id, owner_instance);
	if (fd < 0)
		return false;

	offset = (off_t)block_no * BLCKSZ;
	nread = pg_pread(fd, buf, BLCKSZ, offset);
	cluster_undo_record_note_smgr_pread();
	ok = (nread == BLCKSZ);
	return ok;
}


/* These generic writers serialize I/O but do not carry the admitted root and
 * generation. Invalidate even on ERROR; only the original owner may restage
 * a qualified image after its entire canonical update has completed. */
static void
header_inventory_register(const ClusterTTInventoryImageKey *key, ClusterTTInventoryFlush *writer)
{
	cluster_undo_smgr_ensure_exit_hook();
	if (cluster_tt_inventory_begin(key, &writer->write))
		dlist_push_head(&active_header_writers, &writer->registration);
}

static void
header_inventory_begin(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
					   ClusterTTInventoryFlush *writer)
{
	ClusterTTInventoryImageKey key = { .segment_id = segment_id };

	if ((intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED && intent != CLUSTER_UNDO_PATH_RECOVERY_SHARED)
		|| cluster_node_id < 0 || owner_instance != cluster_node_id + 1)
		return;
	header_inventory_register(&key, writer);
}

/* Validate the original WAL-selected name before creating an empty file.
 * A competing creator retains its file and its original length. */
static int
redo_create_file(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
				 const char *expected_path, ClusterTTInventoryFlush *writer, bool *created)
{
	char path[MAXPGPATH];
	int fd;

	*created = false;
	if (expected_path == NULL || owner_instance == 0 || owner_instance > UNDO_OWNER_INSTANCE_MAX
		|| segment_id == 0
		|| (segment_id - 1) / CLUSTER_UNDO_SEGS_PER_INSTANCE + 1 != owner_instance
		|| (intent != CLUSTER_UNDO_PATH_RECOVERY_SHARED
			&& intent != cluster_undo_intent_for_owner(owner_instance))) {
		errno = EINVAL;
		return -1;
	}
	if (cluster_undo_path_resolve(intent, owner_instance, segment_id, path, sizeof(path)) != 0
		|| strcmp(path, expected_path) != 0) {
		errno = ESTALE;
		return -1;
	}

	header_inventory_begin(intent, segment_id, owner_instance, writer);
	fd = BasicOpenFile(path, O_CREAT | O_EXCL | O_RDWR | PG_BINARY);
	if (fd >= 0)
		*created = true;
	else if (errno == EEXIST)
		fd = BasicOpenFile(path, O_RDWR | PG_BINARY);
	return fd;
}

/* INIT/REUSE decide whether to resize after checking the predecessor. */
int
cluster_undo_smgr_redo_open_lifecycle(ClusterUndoPathIntent intent, uint32 segment_id,
									  uint8 owner_instance, const char *path,
									  ClusterTTInventoryFlush *writer)
{
	bool created;
	int fd;

	Assert(writer != NULL);
	fd = BasicOpenFile(path, O_RDWR | PG_BINARY);
	if (fd >= 0 || errno != ENOENT)
		return fd;
	return redo_create_file(intent, segment_id, owner_instance, path, writer, &created);
}

void
cluster_undo_smgr_begin_redo_header(ClusterUndoPathIntent intent, uint32 segment_id,
									uint8 owner_instance, ClusterTTInventoryFlush *writer)
{
	/* Creation may already have registered this operation. */
	if (!header_inventory_registered(writer))
		header_inventory_begin(intent, segment_id, owner_instance, writer);
}

int
cluster_undo_smgr_redo_create_segment(ClusterUndoPathIntent intent, uint32 segment_id,
									  uint8 owner_instance, const char *expected_path)
{
	volatile ClusterTTInventoryFlush writer = { 0 };
	volatile int fd = -1;
	volatile bool ready = false;

	PG_TRY();
	{
		bool created;

		fd = redo_create_file(intent, segment_id, owner_instance, expected_path,
							  (ClusterTTInventoryFlush *)&writer, &created);
		ready = fd >= 0 && (!created || ftruncate(fd, (off_t)UNDO_SEGMENT_SIZE_BYTES) == 0);
	}
	PG_FINALLY();
	{
		int saved_errno = errno;

		if (fd >= 0 && !ready) {
			(void)close(fd);
			fd = -1;
		}
		header_inventory_end((ClusterTTInventoryFlush *)&writer);
		errno = saved_errno;
	}
	PG_END_TRY();
	return fd;
}

/* The shared file must be identifiable and full-sized before block-zero I/O
 * can change it. Other physical routes retain their own checks. */
typedef enum HeaderFileStatus {
	HEADER_FILE_UNVERIFIED,
	HEADER_FILE_MATCH,
	HEADER_FILE_INVALID
} HeaderFileStatus;

static int
header_cached_fd(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance)
{
	return cached_fd_intent == intent && cached_fd_segment == segment_id
				   && cached_fd_owner == owner_instance
			   ? cached_fd
			   : -1;
}

static HeaderFileStatus
header_shared_path(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
				   char path[MAXPGPATH])
{
	bool selected;

	if (intent != CLUSTER_UNDO_PATH_RUNTIME_SHARED || cluster_node_id < 0
		|| owner_instance != cluster_node_id + 1)
		return HEADER_FILE_UNVERIFIED;
	if (cluster_undo_runtime_shared_path_resolve(owner_instance, segment_id, path, MAXPGPATH,
												 &selected)
		!= 0)
		return selected ? HEADER_FILE_INVALID : HEADER_FILE_UNVERIFIED;
	return HEADER_FILE_MATCH;
}

static bool
header_named_file(const char *path, ClusterUndoSmgrRecoveryFileV1 *file)
{
	struct stat named;

	if (lstat(path, &named) != 0)
		return false;
	if (!S_ISREG(named.st_mode) || named.st_size != UNDO_SEGMENT_SIZE_BYTES) {
		errno = ESTALE;
		return false;
	}
	*file = (ClusterUndoSmgrRecoveryFileV1){ .exists = true,
											 .device = named.st_dev,
											 .inode = named.st_ino,
											 .size = named.st_size };
	return true;
}

static HeaderFileStatus
header_file_status(int fd, ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
				   const ClusterUndoSmgrRecoveryFileV1 *expected,
				   ClusterUndoSmgrRecoveryFileV1 *file)
{
	char path[MAXPGPATH];
	ClusterUndoSmgrRecoveryFileV1 named;
	HeaderFileStatus status;

	if (fd < 0)
		return HEADER_FILE_UNVERIFIED;
	status = header_shared_path(intent, segment_id, owner_instance, path);
	if (status != HEADER_FILE_MATCH)
		return status;
	if (!undo_recovery_file_stat(fd, file) || !header_named_file(path, &named))
		return HEADER_FILE_INVALID;
	if (!undo_recovery_file_same(&named, file)
		|| (expected != NULL && expected->exists && !undo_recovery_file_same(expected, file))) {
		errno = ESTALE;
		return HEADER_FILE_INVALID;
	}
	return HEADER_FILE_MATCH;
}

static bool
reject_header_fd(int fd)
{
	int saved_errno = errno;

	if (fd >= 0 && fd == cached_fd)
		fd_cache_close();
	errno = saved_errno;
	return false;
}

bool
cluster_undo_smgr_owner_header_file(ClusterUndoPathIntent intent, uint32 segment, uint8 owner,
									ClusterUndoSmgrRecoveryFileV1 *file)
{
	ClusterTTInventoryFlush dirty = { 0 };
	ClusterUndoSmgrRecoveryFileV1 observed;
	int fd = header_cached_fd(intent, segment, owner);
	HeaderFileStatus status = header_file_status(fd, intent, segment, owner, file, &observed);

	if (status == HEADER_FILE_MATCH) {
		*file = observed;
		return true;
	}
	/* A cached inventory entry for the old file is no longer usable. */
	header_inventory_begin(intent, segment, owner, &dirty);
	header_inventory_end(&dirty);
	return reject_header_fd(fd);
}

/* Compare the held directory to the selected name on both sides of the
 * leaf lookup. An absent ancestor or a dangling leaf symlink is not ENOENT
 * for a missing segment in this directory. */
static bool
inventory_directory_matches(const char *path, const struct stat *held)
{
	struct stat named;

	return lstat(path, &named) == 0 && S_ISDIR(named.st_mode) && named.st_nlink != 0
		   && named.st_dev == held->st_dev && named.st_ino == held->st_ino;
}

static bool
inventory_lookup_leaf(const ClusterTTInventoryScope *scope, uint32 segment_id, int dirfd,
					  ClusterTTInventoryDirectory *directory, ClusterUndoSmgrRecoveryFileV1 *file)
{
	char path[MAXPGPATH];
	char selected[MAXPGPATH];
	char *leaf;
	struct stat held;
	struct stat entry;

	if (dirfd < 0
		|| header_shared_path(scope->root.intent, segment_id, scope->owner_instance, path)
			   != HEADER_FILE_MATCH)
		return false;
	leaf = strrchr(path, '/');
	if (leaf == NULL || leaf == path || leaf[1] == '\0')
		return false;
	*leaf++ = '\0';
	if (fstat(dirfd, &held) != 0 || !S_ISDIR(held.st_mode) || held.st_nlink == 0
		|| !inventory_directory_matches(path, &held))
		return false;
	if (fstatat(dirfd, leaf, &entry, AT_SYMLINK_NOFOLLOW) == 0) {
		if (!S_ISREG(entry.st_mode) || entry.st_size != UNDO_SEGMENT_SIZE_BYTES)
			return false;
		*file = (ClusterUndoSmgrRecoveryFileV1){ .exists = true,
												 .device = entry.st_dev,
												 .inode = entry.st_ino,
												 .size = entry.st_size };
	} else if (errno != ENOENT)
		return false;
	if (!inventory_directory_matches(path, &held))
		return false;
	leaf[-1] = '/';
	if (header_shared_path(scope->root.intent, segment_id, scope->owner_instance, selected)
			!= HEADER_FILE_MATCH
		|| strcmp(path, selected) != 0)
		return false;
	directory->device = held.st_dev;
	directory->inode = held.st_ino;
	return true;
}

static bool
stage_inventory_entry(const ClusterUndoBlock0ResolvedRoot *root, uint32 segment_id,
					  int instance_dirfd, bool missing_only)
{
	ClusterTTInventoryScope scope;
	ClusterTTInventoryDirectory directory;
	uint64 sequence;
	ClusterUndoSmgrRecoveryFileV1 file = { 0 };
	bool verified;

	if (!cluster_tt_inventory_local_scope(root, &scope))
		return false;
	sequence = cluster_tt_inventory_address_sequence(&scope, segment_id);
	if (sequence == UINT64_MAX)
		return false;
	verified = inventory_lookup_leaf(&scope, segment_id, instance_dirfd, &directory, &file);
	return cluster_tt_inventory_finish_entry(&scope, segment_id, sequence,
											 verified ? &directory : NULL, &file)
		   && (!missing_only || !file.exists);
}

bool
cluster_undo_smgr_stage_inventory_entry(const ClusterUndoBlock0ResolvedRoot *root,
										uint32 segment_id, int instance_dirfd)
{
	return stage_inventory_entry(root, segment_id, instance_dirfd, false);
}

bool
cluster_undo_smgr_stage_missing_inventory(const ClusterUndoBlock0ResolvedRoot *root,
										  uint32 segment_id, int instance_dirfd)
{
	return stage_inventory_entry(root, segment_id, instance_dirfd, true);
}

bool
cluster_undo_smgr_begin_cold_inventory(const ClusterUndoBlock0ResolvedRoot *root, uint32 segment_id,
									   const ClusterUndoBlock0Generation *generation,
									   ClusterTTInventoryColdRead *read)
{
	ClusterTTInventoryImageKey key = { .segment_id = segment_id };
	char path[MAXPGPATH];
	uint64 sequence;
	uint64 fd_generation;

	if (read == NULL || read->sequence != 0 || generation == NULL
		|| !cluster_tt_inventory_local_scope(root, &key.scope))
		return false;
	key.generation = *generation;
	sequence = cluster_tt_inventory_cold_sequence(&key);
	if (sequence == UINT64_MAX)
		return false;
	if (header_shared_path(root->intent, segment_id, key.scope.owner_instance, path)
		== HEADER_FILE_MATCH)
		(void)header_named_file(path, &key.file);
	/* The ordinary reader reuses this descriptor or installs exactly one
	 * on a miss. A later eviction cannot vouch for the returned bytes. */
	fd_generation = cached_fd_generation;
	if (fd_generation >= UINT64_MAX - 1)
		return false;
	if (header_cached_fd(root->intent, segment_id, key.scope.owner_instance) < 0)
		fd_generation++;
	if (!cluster_tt_inventory_cold_begin(&key, sequence, read))
		return false;
	read->fd_generation = fd_generation;
	return true;
}

bool
cluster_undo_smgr_finish_cold_inventory(ClusterTTInventoryColdRead *read,
										const ClusterUndoBlock0ResolvedRoot *root,
										const ClusterUndoBlock0Generation *generation,
										const PGAlignedBlock *image)
{
	ClusterTTInventoryImageKey final;
	int fd;

	if (read == NULL || read->sequence == 0)
		return false;
	/* The managed reader used the cached descriptor. Verify it against the
	 * still-selected name before taking the inventory lock. A late failure
	 * only discards this read; a concurrent writer keeps its own publication. */
	final = read->expected;
	if (image != NULL && generation != NULL && cached_fd_generation == read->fd_generation
		&& cluster_tt_inventory_local_scope(root, &final.scope)) {
		final.generation = *generation;
		fd = header_cached_fd(root->intent, final.segment_id, final.scope.owner_instance);
		if (header_file_status(fd, root->intent, final.segment_id, final.scope.owner_instance,
							   &read->expected.file, &final.file)
			== HEADER_FILE_MATCH)
			return cluster_tt_inventory_cold_publish(read, &final, image);
	}
	read->sequence = 0;
	return false;
}

static bool cluster_undo_smgr_write_block_capacity_body(ClusterUndoPathIntent intent,
														uint32 segment_id, uint8 owner_instance,
														uint32 block_no, const char *buf,
														bool do_fsync, int fd);

bool
cluster_undo_smgr_write_block(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
							  uint32 block_no, const char *buf, bool do_fsync)
{
	ClusterTTInventoryFlush writer;
	bool header = buf != NULL && block_no == 0;
	volatile bool entered = false;
	bool result;

	if (header) {
		memset(&writer, 0, sizeof(writer));
		header_inventory_begin(intent, segment_id, owner_instance, &writer);
	}
	PG_TRY();
	{
		entered = cluster_undo_capacity_write_scope_begin();
		result = cluster_undo_smgr_write_block_capacity_body(intent, segment_id, owner_instance,
															 block_no, buf, do_fsync, -1);
	}
	PG_FINALLY();
	{
		if (header)
			header_inventory_end(&writer);
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static bool
cluster_undo_smgr_write_block_capacity_body(ClusterUndoPathIntent intent, uint32 segment_id,
											uint8 owner_instance, uint32 block_no, const char *buf,
											bool do_fsync, int fd)
{
	off_t offset;
	ssize_t nwritten;
	bool ok = true;
	uint32 acquired = UINT32_MAX;
	PGAlignedBlock header;
	bool verified_fd = fd >= 0;

	if (buf == NULL || block_no >= UNDO_BLOCKS_PER_SEGMENT)
		return false;
	if (fd < 0)
		fd = get_segment_fd(intent, segment_id, owner_instance);
	if (fd < 0)
		return false;
	if (block_no == 0) {
		ClusterUndoSmgrRecoveryFileV1 file;

		memcpy(header.data, buf, BLCKSZ);
		if (!cluster_undo_segment_header_seal(header.data)
			|| !cluster_undo_block0_header_write_lock(segment_id, owner_instance, &acquired))
			return false;
		if (!verified_fd
			&& header_file_status(fd, intent, segment_id, owner_instance, NULL, &file)
				   == HEADER_FILE_INVALID) {
			cluster_undo_block0_header_write_unlock(acquired);
			return reject_header_fd(fd);
		}
		buf = header.data;
	}
	offset = (off_t)block_no * BLCKSZ;
	if (block_no == 0)
		cluster_undo_capacity_write_mark();
	nwritten = pg_pwrite(fd, buf, BLCKSZ, offset);
	cluster_undo_record_note_smgr_pwrite();
	if (nwritten != BLCKSZ)
		ok = false;
	if (ok && do_fsync)
		ok = pg_fsync(fd) == 0;
	if (ok && block_no == 0 && !do_fsync)
		ok = header_write_recorded(fd, intent, segment_id, owner_instance);
	if (block_no == 0)
		cluster_undo_block0_header_write_unlock(acquired);
	return ok;
}

bool
cluster_undo_smgr_write_inventory_header(ClusterTTInventoryFlush *flush,
										 const PGAlignedBlock *image)
{
	ClusterTTInventoryImageKey key = flush->write.expected;
	int fd = header_cached_fd(key.scope.root.intent, key.segment_id, key.scope.owner_instance);
	HeaderFileStatus status
		= header_file_status(fd, key.scope.root.intent, key.segment_id, key.scope.owner_instance,
							 &flush->write.expected.file, &key.file);

	if (status == HEADER_FILE_INVALID
		|| (flush->write.expected.file.exists && status != HEADER_FILE_MATCH)) {
		header_inventory_register(&key, flush);
		header_inventory_end(flush);
		return reject_header_fd(fd);
	}
	if (status != HEADER_FILE_MATCH)
		return cluster_undo_smgr_write_block(key.scope.root.intent, key.segment_id,
											 key.scope.owner_instance, 0, image->data, true);
	header_inventory_register(&key, flush);
	/* The resident flush owns the capacity scope, fsync, and eventual install. */
	flush->written = cluster_undo_smgr_write_block_capacity_body(
		key.scope.root.intent, key.segment_id, key.scope.owner_instance, 0, image->data, true, fd);
	return flush->written;
}

/* A partial writer can legitimately have updated a different full predecessor
 * than the resident installer. The changed slot or either checksum in isolation
 * cannot vouch for the other 47 slots. */
static bool
header_inventory_recheck_file(const ClusterTTInventoryFlush *flush, ClusterTTInventoryImageKey *key,
							  const PGAlignedBlock *resident)
{
	const ClusterTTInventorySlotFlush *patch = flush->slot_patch;
	int fd;

	if (patch == NULL)
		fd = header_cached_fd(key->scope.root.intent, key->segment_id, key->scope.owner_instance);
	else {
		if (cluster_undo_block0_inventory_pin_image(patch->pin, key) != resident
			|| patch->pin->observed_generation.value != key->generation.value
			|| resident == &patch->image || memcmp(resident->data, patch->image.data, BLCKSZ) != 0)
			return false;
		fd = patch->fd;
	}
	return header_file_status(fd, key->scope.root.intent, key->segment_id,
							  key->scope.owner_instance, &flush->write.expected.file, &key->file)
		   == HEADER_FILE_MATCH;
}

bool
cluster_undo_smgr_finish_inventory_header(ClusterTTInventoryFlush *flush,
										  const ClusterUndoBlock0ResolvedRoot *root,
										  const ClusterUndoBlock0Generation *generation,
										  const PGAlignedBlock *resident)
{
	ClusterTTInventoryImageKey final;
	int saved_errno = errno;
	bool published = false;

	if (!header_inventory_registered(flush))
		return false;
	final = flush->write.expected;
	if (flush->written && root != NULL && generation != NULL && resident != NULL
		&& cluster_tt_inventory_local_scope(root, &final.scope)
		&& header_inventory_recheck_file(flush, &final, resident)) {
		final.generation = *generation;
		published = header_inventory_retire(flush, &final, resident);
	} else
		header_inventory_end(flush);
	errno = saved_errno;
	return published;
}

/*
 * cluster_undo_smgr_read_header_bytes / _write_header_bytes (spec-3.11 D2)
 *
 *   Reads preserve the caller's byte-range API. Writes serialize on the
 *   existing block-zero content owner and perform a whole-page RMW, checksum
 *   included. Holding the lock through checkpoint registration/fsync prevents
 *   different slot/prefix writers from losing each other's changes.
 *   A protected corrupt predecessor is never laundered by a partial update.
 *   Zero-checksum legacy input is unverified; a successful write seals the
 *   resulting whole page, without granting recovery qualification.
 */
bool
cluster_undo_smgr_read_header_bytes(ClusterUndoPathIntent intent, uint32 segment_id,
									uint8 owner_instance, uint32 offset, char *buf, uint32 len)
{
	int fd;
	ssize_t nread;

	if (buf == NULL || len == 0 || (uint64)offset + (uint64)len > (uint64)BLCKSZ)
		return false;

	fd = get_segment_fd(intent, segment_id, owner_instance);
	if (fd < 0)
		return false;

	nread = pg_pread(fd, buf, len, (off_t)offset);
	cluster_undo_record_note_smgr_pread();
	return (nread == (ssize_t)len);
}


bool
cluster_undo_smgr_write_header_bytes(ClusterUndoPathIntent intent, uint32 segment_id,
									 uint8 owner_instance, uint32 offset, const char *buf,
									 uint32 len)
{
	return cluster_undo_smgr_patch_header(-1, intent, segment_id, owner_instance, offset, buf, len,
										  NULL);
}

/* Leave a written header range to the checkpoint's fsync, or fsync it now
 * through the descriptor this process resolved (for a recovery-scoped path,
 * inside the recoverer's scope). */
static bool
header_write_recorded(int fd, ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance)
{
	if (cluster_undo_block0_note_unsynced_header(segment_id, owner_instance, intent))
		return true;
	return pg_fsync(fd) == 0;
}

int
cluster_undo_smgr_header_writer_open(ClusterUndoPathIntent intent, uint32 segment_id,
									 uint8 owner_instance)
{
	int fd = get_segment_fd(intent, segment_id, owner_instance);

	return fd < 0 ? -1 : dup(fd);
}

static bool
cluster_undo_smgr_header_writer_write_capacity_body(int fd, ClusterUndoPathIntent intent,
													uint32 segment_id, uint8 owner_instance,
													uint32 offset, const char *buf, uint32 len,
													const ClusterTTInventoryImageKey *owner_key,
													ClusterTTInventorySlotFlush *patch)
{
	PGAlignedBlock scratch;
	PGAlignedBlock *page = patch ? &patch->image : &scratch;
	ClusterUndoHeaderIntegrity integrity;
	ClusterUndoSmgrRecoveryFileV1 file;
	uint32 acquired;
	bool ok = false;

	if (!cluster_undo_block0_header_write_lock(segment_id, owner_instance, &acquired))
		return false;
	if (patch == NULL) {
		HeaderFileStatus status = header_file_status(fd, intent, segment_id, owner_instance,
													 owner_key ? &owner_key->file : NULL, &file);
		if (status == HEADER_FILE_INVALID || (owner_key != NULL && status != HEADER_FILE_MATCH)) {
			cluster_undo_block0_header_write_unlock(acquired);
			return reject_header_fd(fd);
		}
	}
	if (pg_pread(fd, page->data, BLCKSZ, 0) != BLCKSZ) {
		cluster_undo_record_note_smgr_pread();
		goto done;
	}
	cluster_undo_record_note_smgr_pread();
	integrity = cluster_undo_segment_header_integrity(page->data);
	if (integrity == CLUSTER_UNDO_HEADER_CORRUPT
		|| !UndoSegmentHeader_identity_matches(page->data, segment_id, owner_instance)
		|| (owner_key != NULL
			&& ((const UndoSegmentHeaderData *)page->data)->wrap_count
				   != owner_key->generation.value))
		goto done;
	memcpy(page->data + offset, buf, len);
	if (!cluster_undo_segment_header_seal(page->data))
		goto done;
	cluster_undo_capacity_write_mark();
	ok = pg_pwrite(fd, page->data, BLCKSZ, 0) == BLCKSZ;
	cluster_undo_record_note_smgr_pwrite();
	if (ok)
		ok = header_write_recorded(fd, intent, segment_id, owner_instance);
	if (ok && patch != NULL && integrity == CLUSTER_UNDO_HEADER_VALID)
		patch->flush.written = true;
done:
	cluster_undo_block0_header_write_unlock(acquired);
	return ok;
}

bool
cluster_undo_smgr_header_writer_write(int fd, ClusterUndoPathIntent intent, uint32 segment_id,
									  uint8 owner_instance, uint32 offset, const char *buf,
									  uint32 len)
{
	return fd >= 0
		   && cluster_undo_smgr_patch_header(fd, intent, segment_id, owner_instance, offset, buf,
											 len, NULL);
}

static bool
header_full_slot(uint32 offset, uint32 len)
{
	const size_t start = offsetof(UndoSegmentHeaderData, tt_slots);

	return len == sizeof(TTSlot) && offset >= start
		   && offset < start + TT_SLOTS_PER_SEGMENT * sizeof(TTSlot)
		   && (offset - start) % sizeof(TTSlot) == 0;
}

static bool
header_slot_owner_matches(const ClusterTTInventorySlotFlush *patch,
						  const ClusterTTInventoryImageKey *key, uint32 segment_id,
						  uint8 owner_instance)
{
	return patch->flush.write.owner == NULL
		   && key->scope.root.intent == CLUSTER_UNDO_PATH_RUNTIME_SHARED
		   && key->segment_id == segment_id && key->scope.owner_instance == owner_instance
		   && key->generation.known && key->generation.value != UINT32_MAX
		   && cluster_undo_block0_inventory_pin_image(patch->pin, key) != NULL
		   && patch->pin->observed_generation.value == key->generation.value;
}

bool
cluster_undo_smgr_patch_header(int fd, ClusterUndoPathIntent intent, uint32 segment_id,
							   uint8 owner_instance, uint32 offset, const char *buf, uint32 len,
							   ClusterTTInventorySlotFlush *patch)
{
	ClusterTTInventoryFlush generic = { 0 };
	ClusterTTInventorySlotFlush *qualified = NULL;
	const ClusterTTInventoryImageKey *owner_key = NULL;
	volatile bool entered = false;
	bool result;

	if (fd < -1 || buf == NULL || len == 0 || (uint64)offset + len > BLCKSZ)
		return false;
	if (patch != NULL && intent == CLUSTER_UNDO_PATH_RUNTIME_SHARED
		&& header_full_slot(offset, len)) {
		ClusterTTInventoryImageKey key = patch->flush.write.expected;
		int target = fd >= 0 ? fd : header_cached_fd(intent, segment_id, owner_instance);
		HeaderFileStatus status = header_file_status(target, intent, segment_id, owner_instance,
													 &patch->flush.write.expected.file, &key.file);

		if (status == HEADER_FILE_INVALID
			|| !header_slot_owner_matches(patch, &key, segment_id, owner_instance)) {
			header_inventory_begin(intent, segment_id, owner_instance, &generic);
			header_inventory_end(&generic);
			return status == HEADER_FILE_INVALID ? reject_header_fd(target) : false;
		}
		/* The pin constrains the physical write even on a cold fd cache or
		 * without a bank registration. Compare against the locked disk read. */
		owner_key = &patch->flush.write.expected;
		if (status == HEADER_FILE_MATCH) {
			header_inventory_register(&key, &patch->flush);
			if (header_inventory_registered(&patch->flush)) {
				patch->fd = target;
				patch->flush.slot_patch = patch;
				patch->flush.written = false;
				qualified = patch;
			}
		}
	}
	if (qualified == NULL)
		header_inventory_begin(intent, segment_id, owner_instance, &generic);
	PG_TRY();
	{
		int target = fd;

		entered = cluster_undo_capacity_write_scope_begin();
		if (qualified != NULL)
			target = qualified->fd;
		else if (target < 0)
			target = get_segment_fd(intent, segment_id, owner_instance);
		result = target >= 0
				 && cluster_undo_smgr_header_writer_write_capacity_body(target, intent, segment_id,
																		owner_instance, offset, buf,
																		len, owner_key, qualified);
	}
	PG_FINALLY();
	{
		if (qualified == NULL)
			header_inventory_end(&generic);
		else if (!qualified->flush.written)
			header_inventory_end(&qualified->flush);
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

void
cluster_undo_smgr_header_writer_close(int fd)
{
	if (fd >= 0)
		(void)close(fd);
}

/* Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
typedef enum RecoveryHeaderStampKind {
	RECOVERY_HEADER_ABORT_C0 = 1,
	RECOVERY_HEADER_CTRC_D0
} RecoveryHeaderStampKind;

typedef struct RecoveryHeaderStamp {
	int fd;
	ResourceOwner owner;
	uint64 token;
	RecoveryHeaderStampKind kind;
	ClusterTTInventoryWrite inventory; /* retired before the original held FD is released */
	bool failed;
	bool durable;
	ClusterRecoveryTTAbortV1 record;
	ClusterWalInputsV1 *tx_inputs; /* only original post-EOR C0 */
	struct stat file;
	uint32 slot_offset;
#ifdef USE_PGRAC_CLUSTER
	uint8 ctrc_payload[CLUSTER_RECOVERY_CTRC_BYTES];
#endif
	PGAlignedBlock before;
	PGAlignedBlock after;
} RecoveryHeaderStamp;

/* One serial recovery stamp, with no stack callback or re-openable VFD. */
static RecoveryHeaderStamp recovery_header_stamp = { .fd = -1 };
static uint64 recovery_header_stamp_serial;
static bool recovery_header_stamp_registered;
static bool recovery_header_stamp_exit_registered;

static bool
recovery_header_stamp_release(void)
{
	int fd = recovery_header_stamp.fd;
	bool ok;

	if (fd < 0)
		return false;
	/* The ResourceOwner and shmem-exit callbacks also cover an interrupted write. */
	cluster_tt_inventory_finish(&recovery_header_stamp.inventory, NULL, NULL);
	memset(&recovery_header_stamp, 0, sizeof(recovery_header_stamp));
	recovery_header_stamp.fd = -1;
	ok = close(fd) == 0;
	cluster_undo_record_note_smgr_close();
	ReleaseExternalFD();
	return ok;
}

static void
recovery_header_stamp_resource_release(ResourceReleasePhase phase, bool isCommit, bool isTopLevel,
									   void *arg)
{
	if (phase == RESOURCE_RELEASE_AFTER_LOCKS && recovery_header_stamp.fd >= 0
		&& recovery_header_stamp.owner == CurrentResourceOwner)
		(void)recovery_header_stamp_release();
}

static void
recovery_header_stamp_exit(int code, Datum arg)
{
	(void)recovery_header_stamp_release();
}

static bool
recovery_header_stamp_file_matches(const struct stat *observed)
{
	const struct stat *expected = &recovery_header_stamp.file;

	return S_ISREG(observed->st_mode) && observed->st_nlink > 0
		   && observed->st_dev == expected->st_dev && observed->st_ino == expected->st_ino
		   && observed->st_size == expected->st_size;
}

static bool
recovery_header_stamp_open_path(const char *path)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;
	int fd;

	if (path == NULL)
		return false;
	/* Registration and descriptor reservation precede opening the target. */
	if (!recovery_header_stamp_registered) {
		RegisterResourceReleaseCallback(recovery_header_stamp_resource_release, NULL);
		recovery_header_stamp_registered = true;
	}
	if (!recovery_header_stamp_exit_registered) {
		before_shmem_exit(recovery_header_stamp_exit, (Datum)0);
		recovery_header_stamp_exit_registered = true;
	}
	if (!AcquireExternalFD())
		return false;
	fd = BasicOpenFile(path, O_RDWR | O_NOFOLLOW | PG_BINARY);
	if (fd < 0) {
		ReleaseExternalFD();
		return false;
	}
	cluster_undo_record_note_smgr_open();
	stage->fd = fd;
	stage->owner = CurrentResourceOwner;
	if (fstat(fd, &stage->file) != 0 || !S_ISREG(stage->file.st_mode) || stage->file.st_nlink == 0
		|| stage->file.st_size != UNDO_SEGMENT_SIZE_BYTES)
		goto refused;
	if (pg_pread(fd, stage->before.data, BLCKSZ, 0) != BLCKSZ) {
		cluster_undo_record_note_smgr_pread();
		goto refused;
	}
	cluster_undo_record_note_smgr_pread();
	return true;

refused:
	(void)recovery_header_stamp_release();
	return false;
}

/* The original C0/D0 recovery path remains distinct from the already
 * authenticated post-EOR TX_CLOSURE path. Never fall back between them. */
static bool
recovery_header_stamp_open(uint32 segment_id, uint8 owner_instance)
{
	char path[MAXPGPATH];
	if (cluster_undo_path_resolve(CLUSTER_UNDO_PATH_RECOVERY_SHARED, owner_instance,
			segment_id, path, sizeof(path)) != 0)
		return false;
	return recovery_header_stamp_open_path(path);
}

static bool
recovery_abort_prepare_path(const ClusterRecoveryTTAbortV1 *record, const char *path,
	ClusterUndoSmgrRecoveryStampV1 *out)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;
	UndoSegmentHeaderData *header = (UndoSegmentHeaderData *)stage->before.data;
	struct stat after;

	if (out == NULL)
		return false;
	out->token = 0;
	if (CurrentResourceOwner == NULL || stage->fd >= 0 || recovery_header_stamp_serial == UINT64_MAX
		|| !cluster_recovery_tt_abort_valid_v1(record)
		|| !(path != NULL ? recovery_header_stamp_open_path(path)
			 : recovery_header_stamp_open(record->exact.segment_id, record->exact.instance)))
		return false;
	if (cluster_undo_segment_header_integrity(stage->before.data) != CLUSTER_UNDO_HEADER_VALID
		|| !UndoSegmentHeader_identity_matches(stage->before.data, record->exact.segment_id,
											record->exact.instance)
		|| cluster_recovery_tt_abort_match_v1(record, header->wrap_count,
											  &header->tt_slots[record->exact.slot_offset])
			   == CLUSTER_RECOVERY_TT_ABORT_REFUSED
		|| fstat(stage->fd, &after) != 0 || !recovery_header_stamp_file_matches(&after))
		goto refused;
	stage->slot_offset = offsetof(UndoSegmentHeaderData, tt_slots)
						 + (uint32)record->exact.slot_offset * sizeof(TTSlot);
	memcpy(stage->after.data, stage->before.data, BLCKSZ);
	((UndoSegmentHeaderData *)stage->after.data)->tt_slots[record->exact.slot_offset].status
		= TT_SLOT_ABORTED;
	if (!cluster_undo_segment_header_seal(stage->after.data))
		goto refused;
	stage->record = *record;
	stage->kind = RECOVERY_HEADER_ABORT_C0;
	stage->token = ++recovery_header_stamp_serial;
	out->token = stage->token;
	return true;

refused:
	(void)recovery_header_stamp_release();
	return false;
}

bool
cluster_undo_smgr_recovery_abort_prepare_v1(const ClusterRecoveryTTAbortV1 *record,
	ClusterUndoSmgrRecoveryStampV1 *out)
{
	return recovery_abort_prepare_path(record, NULL, out);
}

bool
cluster_undo_smgr_recovery_abort_prepare_tx_v1(ClusterWalInputsV1 *inputs,
	const ClusterRecoveryTTAbortV1 *record, ClusterUndoSmgrRecoveryStampV1 *out)
{
	char path[MAXPGPATH];

	if (out == NULL)
		return false;
	out->token = 0;
	if (CurrentResourceOwner == NULL || recovery_header_stamp.fd >= 0
		|| recovery_header_stamp_serial == UINT64_MAX || !cluster_recovery_tt_abort_valid_v1(record)
		|| !cluster_wal_inputs_tx_abort_authorized_v1(inputs, record)
		|| !cluster_wal_inputs_tx_abort_path_v1(inputs, record, path, sizeof(path)))
		return false;
	if (!recovery_abort_prepare_path(record, path, out))
		return false;
	recovery_header_stamp.tx_inputs = inputs;
	if (!cluster_wal_inputs_tx_abort_authorized_v1(inputs, record)) {
		(void)recovery_header_stamp_release();
		out->token = 0;
		return false;
	}
	return true;
}

static bool recovery_header_stamp_write_capacity_body(ClusterUndoSmgrRecoveryStampV1 stamp,
													  RecoveryHeaderStampKind kind,
													  volatile bool *registered);

static bool
recovery_header_stamp_write(ClusterUndoSmgrRecoveryStampV1 stamp, RecoveryHeaderStampKind kind)
{
	bool entered = cluster_undo_capacity_write_scope_begin();
	volatile bool registered = false;
	bool result;

	PG_TRY();
	{
		result = recovery_header_stamp_write_capacity_body(stamp, kind, &registered);
	}
	PG_FINALLY();
	{
		int saved_errno = errno;

		if (registered && recovery_header_stamp.token == stamp.token)
			cluster_tt_inventory_finish(&recovery_header_stamp.inventory, NULL, NULL);
		cluster_undo_capacity_write_scope_end(entered);
		errno = saved_errno;
	}
	PG_END_TRY();
	return result;
}

static bool
recovery_header_stamp_write_capacity_body(ClusterUndoSmgrRecoveryStampV1 stamp,
										  RecoveryHeaderStampKind kind, volatile bool *registered)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;
	PGAlignedBlock observed;
	struct stat file;
	ssize_t size;
	uint32 acquired_slot = UINT32_MAX;
	const UndoSegmentHeaderData *header = (const UndoSegmentHeaderData *)stage->before.data;

	if (stamp.token == 0 || stage->fd < 0 || stage->token != stamp.token
		|| stage->owner != CurrentResourceOwner || stage->kind != kind || stage->failed)
		return false;
	stage->durable = false;
	if (stage->tx_inputs != NULL
		&& !cluster_wal_inputs_tx_abort_authorized_v1(stage->tx_inputs, &stage->record))
		goto refused;
	if (!cluster_undo_block0_header_write_lock(header->segment_id, header->owner_instance,
												 &acquired_slot))
		goto refused;
	/* No allocation, path/scope resolution or checkpoint delegation here. */
	if (fstat(stage->fd, &file) != 0 || !recovery_header_stamp_file_matches(&file))
		goto refused;
	size = pg_pread(stage->fd, observed.data, BLCKSZ, 0);
	cluster_undo_record_note_smgr_pread();
	if (size != BLCKSZ || memcmp(observed.data, stage->before.data, BLCKSZ) != 0)
		goto refused;
	/* The local header lock and file reads may have waited. Recheck the
	 * original no-I/O guard at the mutation boundary after those waits. */
	if (stage->tx_inputs != NULL
		&& !cluster_wal_inputs_tx_abort_authorized_v1(stage->tx_inputs, &stage->record))
		goto refused;
	if (memcmp(stage->before.data, stage->after.data, BLCKSZ) != 0) {
		/* The validated header names the actual target, which may be
		 * foreign. Only a segment in this bank can acquire a writer.
		 * Keep it dirty through sync and the original final readback. */
		ClusterTTInventoryImageKey key = { .segment_id = header->segment_id };

		if (header->owner_instance == cluster_node_id + 1) {
			*registered = cluster_tt_inventory_begin(&key, &stage->inventory);
			/* Registration can wait for a publisher. Recheck the original
			 * post-EOR guard before using the held descriptor. */
			if (stage->tx_inputs != NULL
				&& !cluster_wal_inputs_tx_abort_authorized_v1(stage->tx_inputs, &stage->record))
				goto refused;
		}
		cluster_undo_capacity_write_mark();
		size = pg_pwrite(stage->fd, stage->after.data, BLCKSZ, 0);
		cluster_undo_record_note_smgr_pwrite();
		if (size != BLCKSZ)
			goto refused;
	}
	/* An already-result observation must also become durable. */
	if (pg_fsync(stage->fd) != 0) {
		int save_errno = errno;

		stage->failed = true;
		cluster_undo_block0_header_write_unlock(acquired_slot);
		errno = save_errno;
		if (kind == RECOVERY_HEADER_CTRC_D0)
			ereport(data_sync_elevel(ERROR),
					(errcode_for_file_access(), errmsg("could not fsync recovery CTRC target: %m")));
		else
			ereport(data_sync_elevel(ERROR),
				(errcode_for_file_access(),
				 errmsg("could not synchronize cold recovery C0 undo segment %u: %m",
						header->segment_id)));
		return false;
	}
	size = pg_pread(stage->fd, observed.data, BLCKSZ, 0);
	cluster_undo_record_note_smgr_pread();
	if (size != BLCKSZ || memcmp(observed.data, stage->after.data, BLCKSZ) != 0
		|| fstat(stage->fd, &file) != 0 || !recovery_header_stamp_file_matches(&file))
		goto refused;
	if (stage->tx_inputs != NULL
		&& !cluster_wal_inputs_tx_abort_authorized_v1(stage->tx_inputs, &stage->record))
		goto refused;
	memcpy(stage->before.data, stage->after.data, BLCKSZ);
	stage->durable = true;
	cluster_undo_block0_header_write_unlock(acquired_slot);
	return true;

refused:
	cluster_undo_block0_header_write_unlock(acquired_slot);
	stage->failed = true;
	return false;
}

bool
cluster_undo_smgr_recovery_abort_write_v1(ClusterUndoSmgrRecoveryStampV1 stamp)
{
	return recovery_header_stamp_write(stamp, RECOVERY_HEADER_ABORT_C0);
}

bool
cluster_undo_smgr_recovery_abort_durable_v1(ClusterUndoSmgrRecoveryStampV1 stamp,
	const ClusterRecoveryTTAbortV1 *record)
{
	const RecoveryHeaderStamp *stage = &recovery_header_stamp;

	return stamp.token != 0 && stage->fd >= 0 && stage->token == stamp.token
		&& CurrentResourceOwner != NULL && stage->owner == CurrentResourceOwner
		&& stage->kind == RECOVERY_HEADER_ABORT_C0 && !stage->failed && stage->durable && record != NULL
		&& memcmp(record, &stage->record, sizeof(*record)) == 0;
}

static bool
recovery_header_stamp_close(ClusterUndoSmgrRecoveryStampV1 stamp, RecoveryHeaderStampKind kind)
{
	if (stamp.token == 0 || recovery_header_stamp.fd < 0
		|| recovery_header_stamp.token != stamp.token
		|| recovery_header_stamp.owner != CurrentResourceOwner
		|| recovery_header_stamp.kind != kind)
		return false;
	return recovery_header_stamp_release();
}

bool
cluster_undo_smgr_recovery_abort_close_v1(ClusterUndoSmgrRecoveryStampV1 stamp)
{
	return recovery_header_stamp_close(stamp, RECOVERY_HEADER_ABORT_C0);
}

#ifdef USE_PGRAC_CLUSTER
bool
cluster_undo_smgr_recovery_ctrc_prepare_v2(const uint8 *payload, size_t length,
										   uint64 system_identifier,
										   ClusterUndoSmgrRecoveryStampV1 *out)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;
	ClusterRecoveryCTRCReleaseV2 record;
	struct stat after;

	if (out == NULL)
		return false;
	out->token = 0;
	/* Decode/hash and reserve the descriptor before entering any window. */
	if (CritSectionCount != 0 || CurrentResourceOwner == NULL || stage->fd >= 0
		|| recovery_header_stamp_serial == UINT64_MAX
		|| !cluster_recovery_ctrc_decode_v2(payload, length, system_identifier, &record)
		|| !recovery_header_stamp_open(record.segment_id, (uint8)record.target_owner))
		return false;
	if (!cluster_recovery_ctrc_target_image_v2(payload, length, system_identifier,
											   stage->before.data, BLCKSZ, stage->after.data,
											   BLCKSZ)
		|| fstat(stage->fd, &after) != 0 || !recovery_header_stamp_file_matches(&after))
		goto refused;
	memcpy(stage->ctrc_payload, payload, CLUSTER_RECOVERY_CTRC_BYTES);
	stage->kind = RECOVERY_HEADER_CTRC_D0;
	stage->token = ++recovery_header_stamp_serial;
	out->token = stage->token;
	return true;

refused:
	(void)recovery_header_stamp_release();
	return false;
}

bool
cluster_undo_smgr_recovery_ctrc_matches_v2(ClusterUndoSmgrRecoveryStampV1 stamp,
	const uint8 *payload, size_t length)
{
	const RecoveryHeaderStamp *stage = &recovery_header_stamp;

	/* Only inspect the caller-owned prepared stage. This does not replace
	 * the post-insert exact-before/write/sync/readback checks or reserve a
	 * new target, and refusal must not poison a still-cancelable operation. */
	return stamp.token != 0 && stage->fd >= 0 && stage->token == stamp.token
		&& CurrentResourceOwner != NULL && stage->owner == CurrentResourceOwner
		&& stage->kind == RECOVERY_HEADER_CTRC_D0 && !stage->failed
		&& payload != NULL && length == CLUSTER_RECOVERY_CTRC_BYTES
		&& memcmp(stage->ctrc_payload, payload, CLUSTER_RECOVERY_CTRC_BYTES) == 0;
}

bool
cluster_undo_smgr_recovery_ctrc_write_v2(ClusterUndoSmgrRecoveryStampV1 stamp)
{
	return recovery_header_stamp_write(stamp, RECOVERY_HEADER_CTRC_D0);
}

bool
cluster_undo_smgr_recovery_ctrc_write_bound_v2(ClusterUndoSmgrRecoveryStampV1 stamp,
											   const uint8 *payload, size_t length)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;

	/* A foreign token, owner or kind cannot poison another prepared duty. */
	if (stamp.token == 0 || stage->fd < 0 || stage->token != stamp.token
		|| stage->owner != CurrentResourceOwner || stage->kind != RECOVERY_HEADER_CTRC_D0
		|| stage->failed)
		return false;
	/* The same target image is insufficient: bind the whole canonical D0,
	 * including its graph/input identity, before any lock or target I/O. */
	if (payload == NULL || length != CLUSTER_RECOVERY_CTRC_BYTES
		|| memcmp(stage->ctrc_payload, payload, CLUSTER_RECOVERY_CTRC_BYTES) != 0) {
		stage->failed = true;
		return false;
	}
	return recovery_header_stamp_write(stamp, RECOVERY_HEADER_CTRC_D0);
}

bool
cluster_undo_smgr_recovery_ctrc_readback_v2(ClusterUndoSmgrRecoveryStampV1 stamp,
	const uint8 *payload, size_t length)
{
	RecoveryHeaderStamp *stage = &recovery_header_stamp;
	PGAlignedBlock expected, observed;
	const UndoSegmentHeaderData *header = (const UndoSegmentHeaderData *)expected.data;
	uint8 fixed_payload[CLUSTER_RECOVERY_CTRC_BYTES];
	volatile uint32 acquired_slot = UINT32_MAX;
	volatile bool valid = false;
	ResourceOwner owner;
	int fd;

	/* Foreign/preparation-only observations neither enter native I/O nor
	 * poison an otherwise valid, still caller-owned operation. */
	if (CritSectionCount != 0
		|| !cluster_undo_smgr_recovery_ctrc_matches_v2(stamp, payload, length)
		|| !stage->durable)
		return false;
	fd = stage->fd;
	owner = stage->owner;
	memcpy(fixed_payload, payload, sizeof(fixed_payload));
	memcpy(expected.data, stage->after.data, BLCKSZ);
	PG_TRY();
	{
		uint32 acquired = UINT32_MAX;
		struct stat file;

		if (cluster_undo_block0_header_write_lock(header->segment_id,
				header->owner_instance, &acquired)) {
			acquired_slot = acquired;
			/* The lock may have waited. Recheck the complete stage before
			 * using its saved descriptor, never a newly resolved pathname. */
			valid = stage->fd == fd && stage->owner == owner && stage->durable
				&& cluster_undo_smgr_recovery_ctrc_matches_v2(stamp, payload, length)
				&& memcmp(payload, fixed_payload, sizeof(fixed_payload)) == 0
				&& memcmp(stage->after.data, expected.data, BLCKSZ) == 0
				&& fstat(fd, &file) == 0 && recovery_header_stamp_file_matches(&file);
			if (valid) {
				ssize_t size = pg_pread(fd, observed.data, BLCKSZ, 0);

				cluster_undo_record_note_smgr_pread();
				valid = size == BLCKSZ && memcmp(observed.data, expected.data, BLCKSZ) == 0
					&& fstat(fd, &file) == 0 && recovery_header_stamp_file_matches(&file);
			}
		}
	}
	PG_CATCH();
	{
		/* Never invalidate a replacement stage or release a borrowed lock.
		 * The original raw FD and recovery protections remain outstanding. */
		if (stage->fd == fd && stage->owner == owner && stage->token == stamp.token
			&& stage->kind == RECOVERY_HEADER_CTRC_D0)
			stage->failed = true;
		/* ERROR cleared the lock's original holdoff. Restore exactly the
		 * one consumed by our unlock; a borrowed lock is the caller's duty. */
		if (acquired_slot != UINT32_MAX) {
			HOLD_INTERRUPTS();
			cluster_undo_block0_header_write_unlock(acquired_slot);
		}
		PG_RE_THROW();
	}
	PG_END_TRY();
	cluster_undo_block0_header_write_unlock(acquired_slot);
	valid = valid && stage->fd == fd && stage->owner == owner && stage->durable
		&& cluster_undo_smgr_recovery_ctrc_matches_v2(stamp, payload, length)
		&& memcmp(payload, fixed_payload, sizeof(fixed_payload)) == 0
		&& memcmp(stage->after.data, expected.data, BLCKSZ) == 0;
	if (!valid && stage->fd == fd && stage->owner == owner && stage->token == stamp.token
		&& stage->kind == RECOVERY_HEADER_CTRC_D0)
		stage->failed = true;
	return valid;
}

bool
cluster_undo_smgr_recovery_ctrc_close_v2(ClusterUndoSmgrRecoveryStampV1 stamp)
{
	return recovery_header_stamp_close(stamp, RECOVERY_HEADER_CTRC_D0);
}

static bool
recovery_header_stamp_overlap(const void *a, size_t a_length,
	const void *b, size_t b_length)
{
	uintptr_t ap = (uintptr_t)a;
	uintptr_t bp = (uintptr_t)b;

	return a_length != 0 && b_length != 0
		&& (ap >= bp ? ap - bp < b_length : bp - ap < a_length);
}

bool
cluster_undo_smgr_recovery_ctrc_prepare_record_v2(const XLogReaderState *reader,
	uint32 source_index, const uint8 source_identity_digest[32], const uint8 *raw,
	size_t raw_length, ClusterUndoSmgrRecoveryStampV1 *out,
	ClusterRecoveryCTRCReferenceV2 *reference)
{
	ClusterRecoveryCTRCReferenceV2 bound;
	ClusterUndoSmgrRecoveryStampV1 prepared;
	uint8 payload[CLUSTER_RECOVERY_CTRC_BYTES];
	const void *inputs[6];
	size_t lengths[6];
	size_t i;

	if (CritSectionCount != 0 || CurrentResourceOwner == NULL
		|| reader == NULL || reader->record == NULL
		|| source_identity_digest == NULL
		|| out == NULL || reference == NULL || recovery_header_stamp.fd >= 0
		|| recovery_header_stamp_overlap(out, sizeof(*out), reference, sizeof(*reference)))
		return false;

	/* NULL/0 selects the original current-reader snapshot, never a rebuilt
	 * header or the mutable read buffer. Other pointer/length pairs retain
	 * the explicit immutable-snapshot contract. Resolve before alias checks. */
	if (raw == NULL && raw_length == 0) {
		raw = XLogReaderGetClusterD0RawRecord(reader);
		raw_length = SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong
			+ CLUSTER_RECOVERY_CTRC_BYTES;
	}
	if (raw == NULL || raw_length != SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong
			+ CLUSTER_RECOVERY_CTRC_BYTES)
		return false;

	/* Publishing either result must not overwrite the original record, its
	 * provenance, or the held-descriptor state. Do this before hashing or I/O. */
	inputs[0] = reader; lengths[0] = sizeof(*reader);
	inputs[1] = reader->record; lengths[1] = sizeof(*reader->record);
	inputs[2] = reader->record->main_data; lengths[2] = reader->record->main_data_len;
	inputs[3] = raw; lengths[3] = raw_length;
	inputs[4] = source_identity_digest; lengths[4] = 32;
	inputs[5] = &recovery_header_stamp; lengths[5] = sizeof(recovery_header_stamp);
	for (i = 0; i < lengthof(inputs); i++)
		if (recovery_header_stamp_overlap(out, sizeof(*out), inputs[i], lengths[i])
			|| recovery_header_stamp_overlap(reference, sizeof(*reference), inputs[i], lengths[i]))
			return false;

	/* The existing reference reader binds the full native header, payload and
	 * CRC to this completed record and its actual positions, before acquiring
	 * a target descriptor. ROOT/source/cut/graph qualification remains caller's. */
	if (!cluster_recovery_ctrc_reference_v2(reader, source_index,
			source_identity_digest, raw, raw_length, &bound))
		return false;
	memcpy(payload, raw + SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong,
		CLUSTER_RECOVERY_CTRC_BYTES);
	if (!cluster_undo_smgr_recovery_ctrc_prepare_v2(payload, sizeof(payload),
			reader->system_identifier, &prepared))
		return false;

	/* Preparation owns the original ResourceOwner cleanup and ERROR behavior.
	 * No target write has occurred; publish both private results only now. */
	memcpy(out, &prepared, sizeof(prepared));
	memcpy(reference, &bound, sizeof(bound));
	return true;
}

bool
cluster_undo_smgr_recovery_ctrc_finish_record_v2(ClusterUndoSmgrRecoveryStampV1 stamp,
	const XLogReaderState *reader, uint32 source_index,
	const uint8 source_identity_digest[32], const uint8 *raw, size_t raw_length,
	const ClusterRecoveryCTRCReferenceV2 *prepared_reference)
{
	ClusterRecoveryCTRCReferenceV2 prepared, observed;
	uint8 payload[CLUSTER_RECOVERY_CTRC_BYTES];

	if (CritSectionCount != 0 || CurrentResourceOwner == NULL || prepared_reference == NULL)
		return false;
	/* Preparation may have borrowed the native snapshot. Reacquire only the
	 * current record; the original R comparison below rejects any advance. */
	if (raw == NULL && raw_length == 0) {
		raw = XLogReaderGetClusterD0RawRecord(reader);
		raw_length = SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong
			+ CLUSTER_RECOVERY_CTRC_BYTES;
	}
	/* The caller retains this structural reference from preparation. Rebuild
	 * it from the original completed reader, not a window or a guessed end.
	 * No target I/O or ownership change may precede the full-record binding. */
	memcpy(&prepared, prepared_reference, sizeof(prepared));
	if (!cluster_recovery_ctrc_reference_v2(reader, source_index,
			source_identity_digest, raw, raw_length, &observed)
		/* Compare logical members, never ABI-dependent structure padding. */
		|| observed.source_index != prepared.source_index || observed.start != prepared.start
		|| observed.end != prepared.end || observed.raw_length != prepared.raw_length
		|| memcmp(observed.raw_record_sha256, prepared.raw_record_sha256,
			sizeof(observed.raw_record_sha256)) != 0)
		return false;
	memcpy(payload, raw + SizeOfXLogRecord + SizeOfXLogRecordDataHeaderLong,
		CLUSTER_RECOVERY_CTRC_BYTES);
	if (!cluster_undo_smgr_recovery_ctrc_matches_v2(stamp, payload, sizeof(payload)))
		return false;

	/* Leave the caller's exact stage/token available on target refusal or
	 * native ERROR. Only a durable readback permits the original close; false
	 * after close is still not completion. No window or pin is retired here. */
	if (!cluster_undo_smgr_recovery_ctrc_write_bound_v2(stamp, payload, sizeof(payload)))
		return false;
	return cluster_undo_smgr_recovery_ctrc_close_v2(stamp);
}
#endif

bool
cluster_undo_smgr_header_unchanged_durable(ClusterUndoPathIntent intent, uint32 segment_id,
										   uint8 owner_instance)
{
	int fd = get_segment_fd(intent, segment_id, owner_instance);

	return fd >= 0 && header_write_recorded(fd, intent, segment_id, owner_instance);
}

bool
cluster_undo_smgr_fsync_header(ClusterUndoPathIntent intent, uint32 segment_id,
							   uint8 owner_instance)
{
	int fd = get_segment_fd(intent, segment_id, owner_instance);

	return fd >= 0 && pg_fsync(fd) == 0;
}


ClusterUndoSmgrFinalState
cluster_undo_smgr_probe_segment(ClusterUndoPathIntent intent, uint32 segment_id,
								uint8 owner_instance, char block0[BLCKSZ])
{
	PGAlignedBlock private_block;
	char path[MAXPGPATH];
	struct stat st;
	ssize_t nread;
	int fd;
	int save_errno;

	if (block0 == NULL
		|| cluster_undo_path_resolve(intent, owner_instance, segment_id, path, sizeof(path)) != 0)
		return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	fd = BasicOpenFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return errno == ENOENT ? CLUSTER_UNDO_SMGR_FINAL_ABSENT : CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	if (fstat(fd, &st) != 0) {
		save_errno = errno;
		(void)close(fd);
		errno = save_errno;
		return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	}
	if (st.st_size != UNDO_SEGMENT_SIZE_BYTES) {
		if (close(fd) != 0)
			return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
		return CLUSTER_UNDO_SMGR_FINAL_INVALID;
	}
	nread = pg_pread(fd, private_block.data, BLCKSZ, 0);
	cluster_undo_record_note_smgr_pread();
	if (nread < 0) {
		save_errno = errno;
		(void)close(fd);
		errno = save_errno;
		return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	}
	if (close(fd) != 0)
		return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	if (nread != BLCKSZ
		|| cluster_undo_segment_header_integrity(private_block.data) == CLUSTER_UNDO_HEADER_CORRUPT
		|| !cluster_undo_segment_header_identity_ok(private_block.data, segment_id, owner_instance))
		return CLUSTER_UNDO_SMGR_FINAL_INVALID;
	if (!provision_fsync_parent(path))
		return CLUSTER_UNDO_SMGR_FINAL_IO_ERROR;
	memcpy(block0, private_block.data, BLCKSZ);
	return CLUSTER_UNDO_SMGR_FINAL_EXACT;
}


static bool
provision_temp_prefix(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
					  char final_path[MAXPGPATH], char prefix[MAXPGPATH])
{
	int ret;

	if (cluster_undo_path_resolve(intent, owner_instance, segment_id, final_path, MAXPGPATH) != 0)
		return false;
	ret = snprintf(prefix, MAXPGPATH, "%s.pgrac-b0tmp.%lld.%d.", final_path,
				   (long long)MyStartTimestamp, MyProcPid);
	return ret >= 0 && ret < MAXPGPATH;
}


static bool
provision_temp_owned(ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance,
					 const char *temp_path, char final_path[MAXPGPATH])
{
	char prefix[MAXPGPATH];
	const char *suffix;

	if (temp_path == NULL
		|| !provision_temp_prefix(intent, segment_id, owner_instance, final_path, prefix)
		|| strncmp(temp_path, prefix, strlen(prefix)) != 0)
		return false;
	suffix = temp_path + strlen(prefix);
	if (*suffix == '\0')
		return false;
	while (*suffix != '\0') {
		if (*suffix < '0' || *suffix > '9')
			return false;
		suffix++;
	}
	return true;
}


bool
cluster_undo_smgr_provision_temp_create(ClusterUndoPathIntent intent, uint32 segment_id,
										uint8 owner_instance, char temp_path[MAXPGPATH])
{
	char final_path[MAXPGPATH];
	char prefix[MAXPGPATH];
	uint64 counter;
	int ret;
	int fd;

	if (temp_path == NULL
		|| !provision_temp_prefix(intent, segment_id, owner_instance, final_path, prefix))
		return false;
	counter = ++provision_temp_counter;
	ret = snprintf(temp_path, MAXPGPATH, "%s" UINT64_FORMAT, prefix, counter);
	if (ret < 0 || ret >= MAXPGPATH) {
		temp_path[0] = '\0';
		return false;
	}
	fd = BasicOpenFile(temp_path, O_RDWR | O_CREAT | O_EXCL | PG_BINARY);
	if (fd < 0) {
		temp_path[0] = '\0';
		return false;
	}
	if (close(fd) != 0) {
		int save_errno = errno;

		(void)unlink(temp_path);
		temp_path[0] = '\0';
		errno = save_errno;
		return false;
	}
	return true;
}


bool
cluster_undo_smgr_provision_temp_cleanup(ClusterUndoPathIntent intent, uint32 segment_id,
										 uint8 owner_instance, const char *temp_path)
{
	char final_path[MAXPGPATH];

	if (!provision_temp_owned(intent, segment_id, owner_instance, temp_path, final_path))
		return false;
	return unlink(temp_path) == 0 || errno == ENOENT;
}


bool
cluster_undo_smgr_cleanup_boot_foreign_temps(ClusterUndoPathIntent intent, uint8 owner_instance)
{
	char final_path[MAXPGPATH];
	char directory[MAXPGPATH];
	char candidate[MAXPGPATH];
	uint32 first_segment;
	DIR *dir;
	struct dirent *entry;
	bool removed = false;
	bool ok = true;

	if (owner_instance < 1 || owner_instance > UNDO_OWNER_INSTANCE_MAX)
		return false;
	first_segment = ((uint32)owner_instance - 1) * CLUSTER_UNDO_SEGS_PER_INSTANCE + 1;
	if (cluster_undo_path_resolve(intent, owner_instance, first_segment, final_path,
								  sizeof(final_path))
		!= 0)
		return false;
	strlcpy(directory, final_path, sizeof(directory));
	get_parent_directory(directory);
	dir = AllocateDir(directory);
	if (dir == NULL)
		return false;

	errno = 0;
	while ((entry = readdir(dir)) != NULL) {
		ProvisionTempNameClass name_class;
		struct stat st;
		int ret;

		name_class = provision_temp_name_class(entry->d_name, owner_instance);
		if (name_class == PROVISION_TEMP_NAME_ORDINARY)
			continue;
		if (name_class == PROVISION_TEMP_NAME_CURRENT_BOOT
			|| name_class == PROVISION_TEMP_NAME_MALFORMED) {
			ok = false;
			break;
		}
		ret = snprintf(candidate, sizeof(candidate), "%s/%s", directory, entry->d_name);
		if (ret < 0 || ret >= (int)sizeof(candidate) || lstat(candidate, &st) != 0
			|| !S_ISREG(st.st_mode) || unlink(candidate) != 0) {
			ok = false;
			break;
		}
		removed = true;
		errno = 0;
	}
	if (entry == NULL && errno != 0)
		ok = false;
	if (FreeDir(dir) != 0)
		ok = false;
	if (removed && !provision_fsync_parent(final_path))
		ok = false;
	return ok;
}


static bool
root_descriptor_path(const char *root_directory, char final_path[MAXPGPATH])
{
	int ret;

	if (root_directory == NULL || root_directory[0] == '\0')
		return false;
	ret = snprintf(final_path, MAXPGPATH, "%s/%s", root_directory, PGRD_MIRROR_NAME);
	return ret >= 0 && ret < MAXPGPATH;
}


static ClusterUndoSmgrRootMirrorState
root_descriptor_read(const char *root_directory,
					 const uint8 expected[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
					 uint8 observed[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	char final_path[MAXPGPATH];
	uint8 image[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	struct stat path_st;
	struct stat fd_st;
	ssize_t nread;
	int save_errno;
	int open_flags = O_RDONLY | PG_BINARY;
	int fd;

	if (observed == NULL || !root_descriptor_path(root_directory, final_path))
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	if (lstat(final_path, &path_st) != 0)
		return errno == ENOENT ? CLUSTER_UNDO_SMGR_ROOT_MIRROR_ABSENT
							   : CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	if (!S_ISREG(path_st.st_mode) || path_st.st_size != CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD;

#ifdef O_NOFOLLOW
	open_flags |= O_NOFOLLOW;
#endif
	fd = BasicOpenFile(final_path, open_flags);
	if (fd < 0) {
#ifdef ELOOP
		if (errno == ELOOP)
			return CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD;
#endif
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}
	if (fstat(fd, &fd_st) != 0) {
		save_errno = errno;
		(void)close(fd);
		errno = save_errno;
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}
	if (!S_ISREG(fd_st.st_mode) || fd_st.st_size != CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES
		|| fd_st.st_dev != path_st.st_dev || fd_st.st_ino != path_st.st_ino) {
		if (close(fd) != 0)
			return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD;
	}
	nread = pg_pread(fd, image, sizeof(image), 0);
	if (nread < 0) {
		save_errno = errno;
		(void)close(fd);
		errno = save_errno;
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}
	if (close(fd) != 0)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	if (nread != sizeof(image) || (expected != NULL && memcmp(image, expected, sizeof(image)) != 0))
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD;
	if (!provision_fsync_parent(final_path))
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	memcpy(observed, image, sizeof(image));
	return CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT;
}


ClusterUndoSmgrRootMirrorState
cluster_undo_smgr_root_descriptor_probe(const char *root_directory,
										const uint8 expected[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES],
										uint8 observed[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	if (expected == NULL)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	return root_descriptor_read(root_directory, expected, observed);
}


ClusterUndoSmgrRootMirrorState
cluster_undo_smgr_root_descriptor_read_candidate(const char *root_directory,
												 uint8 observed[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	return root_descriptor_read(root_directory, NULL, observed);
}


ClusterUndoSmgrRootMirrorState
cluster_undo_smgr_root_descriptor_publish(const char *root_directory,
										  const uint8 image[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES])
{
	char final_path[MAXPGPATH];
	char temp_path[MAXPGPATH];
	uint8 observed[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	ClusterUndoSmgrRootMirrorState state;
	uint64 counter;
	ssize_t nwritten;
	bool temp_ok = true;
	int ret;
	int fd;

	if (image == NULL || !root_descriptor_path(root_directory, final_path))
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	counter = ++provision_temp_counter;
	if (counter == 0)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	ret = snprintf(temp_path, sizeof(temp_path), "%s%s%lld.%d." UINT64_FORMAT, final_path,
				   PGRD_MIRROR_TEMP_MARKER, (long long)MyStartTimestamp, MyProcPid, counter);
	if (ret < 0 || ret >= (int)sizeof(temp_path))
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	fd = BasicOpenFile(temp_path, O_RDWR | O_CREAT | O_EXCL | PG_BINARY);
	if (fd < 0)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	nwritten = pg_pwrite(fd, image, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES, 0);
	if (nwritten != CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES)
		temp_ok = false;
	if (temp_ok && pg_fsync(fd) != 0)
		temp_ok = false;
	if (close(fd) != 0)
		temp_ok = false;
	if (!temp_ok) {
		(void)unlink(temp_path);
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}

	if (link(temp_path, final_path) == 0) {
		bool parent_ok = provision_fsync_parent(final_path);
		bool cleanup_ok = unlink(temp_path) == 0;

		return parent_ok && cleanup_ok ? CLUSTER_UNDO_SMGR_ROOT_MIRROR_PUBLISHED
									   : CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}
	if (errno != EEXIST) {
		(void)unlink(temp_path);
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	}
	if (unlink(temp_path) != 0)
		return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
	state = cluster_undo_smgr_root_descriptor_probe(root_directory, image, observed);
	if (state == CLUSTER_UNDO_SMGR_ROOT_MIRROR_EXACT)
		return state;
	if (state == CLUSTER_UNDO_SMGR_ROOT_MIRROR_HOLD)
		return state;
	return CLUSTER_UNDO_SMGR_ROOT_MIRROR_IO_ERROR;
}


static bool
provision_fsync_parent(const char *final_path)
{
	char parent[MAXPGPATH];
	int fd;
	bool ok;

	strlcpy(parent, final_path, sizeof(parent));
	get_parent_directory(parent);
	fd = BasicOpenFile(parent, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return false;
	ok = pg_fsync(fd) == 0;
	if (close(fd) != 0)
		ok = false;
	return ok;
}


static ClusterUndoSmgrPublishResult cluster_undo_smgr_provision_temp_publish_capacity_body(
	ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance, const char *temp_path,
	const char block0[BLCKSZ], ClusterTTInventoryFlush *writer);

ClusterUndoSmgrPublishResult
cluster_undo_smgr_provision_temp_publish(ClusterUndoPathIntent intent, uint32 segment_id,
										 uint8 owner_instance, const char *temp_path,
										 const char block0[BLCKSZ])
{
	return cluster_undo_smgr_provision_inventory_publish(intent, segment_id, owner_instance,
														 temp_path, block0, NULL);
}

ClusterUndoSmgrPublishResult
cluster_undo_smgr_provision_inventory_publish(ClusterUndoPathIntent intent, uint32 segment_id,
											  uint8 owner_instance, const char *temp_path,
											  const char block0[BLCKSZ],
											  ClusterTTInventoryFlush *owner)
{
	volatile ClusterTTInventoryFlush local = { 0 };
	bool entered;
	ClusterUndoSmgrPublishResult result;

	if (owner != NULL && owner->write.owner != NULL)
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	entered = cluster_undo_capacity_write_scope_begin();
	PG_TRY();
	{
		result = cluster_undo_smgr_provision_temp_publish_capacity_body(
			intent, segment_id, owner_instance, temp_path, block0,
			owner != NULL ? owner : (ClusterTTInventoryFlush *)&local);
	}
	PG_FINALLY();
	{
		if (owner == NULL)
			header_inventory_end((ClusterTTInventoryFlush *)&local);
		cluster_undo_capacity_write_scope_end(entered);
	}
	PG_END_TRY();
	return result;
}

static ClusterUndoSmgrPublishResult
cluster_undo_smgr_provision_temp_publish_capacity_body(ClusterUndoPathIntent intent,
													   uint32 segment_id, uint8 owner_instance,
													   const char *temp_path,
													   const char block0[BLCKSZ],
													   ClusterTTInventoryFlush *writer)
{
	char final_path[MAXPGPATH];
	PGAlignedBlock observed, sealed;
	ClusterUndoSmgrFinalState final_state;
	ssize_t nwritten;
	bool temp_ok = true;
	int fd;
	int save_errno;

	if (block0 == NULL
		|| !cluster_undo_segment_header_identity_ok(block0, segment_id, owner_instance)
		|| !provision_temp_owned(intent, segment_id, owner_instance, temp_path, final_path))
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	memcpy(sealed.data, block0, BLCKSZ);
	if (!cluster_undo_segment_header_seal(sealed.data))
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	/* A previous link may have made this inode visible before temp cleanup. */
	header_inventory_begin(intent, segment_id, owner_instance, writer);
	fd = BasicOpenFile(temp_path, O_RDWR | PG_BINARY);
	if (fd < 0)
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	if (ftruncate(fd, (off_t)UNDO_SEGMENT_SIZE_BYTES) != 0) {
		save_errno = errno;
		(void)close(fd);
		errno = save_errno;
		(void)cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
													   temp_path);
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	}
	nwritten = pg_pwrite(fd, sealed.data, BLCKSZ, 0);
	cluster_undo_record_note_smgr_pwrite();
	if (nwritten != BLCKSZ)
		temp_ok = false;
	if (temp_ok && pg_fsync(fd) != 0)
		temp_ok = false;
	if (close(fd) != 0)
		temp_ok = false;
	if (!temp_ok) {
		(void)cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
													   temp_path);
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	}

	cluster_undo_capacity_write_mark();
	if (link(temp_path, final_path) == 0) {
		if (!provision_fsync_parent(final_path)) {
			/*
			 * The two names now reference the same inode.  Never leave the
			 * private name available for a retry: rewriting it would rewrite
			 * the already-visible final file and defeat no-replace publication.
			 */
			(void)cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
														   temp_path);
			return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
		}
		if (!cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
													  temp_path))
			return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
		return CLUSTER_UNDO_SMGR_PUBLISH_PUBLISHED;
	}
	if (errno != EEXIST) {
		(void)cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
													   temp_path);
		return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
	}

	final_state
		= cluster_undo_smgr_probe_segment(intent, segment_id, owner_instance, observed.data);
	if (final_state == CLUSTER_UNDO_SMGR_FINAL_EXACT) {
		if (!cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance,
													  temp_path))
			return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
		return CLUSTER_UNDO_SMGR_PUBLISH_EXISTS;
	}
	(void)cluster_undo_smgr_provision_temp_cleanup(intent, segment_id, owner_instance, temp_path);
	if (final_state == CLUSTER_UNDO_SMGR_FINAL_INVALID)
		return CLUSTER_UNDO_SMGR_PUBLISH_INVALID;
	return CLUSTER_UNDO_SMGR_PUBLISH_IO_ERROR;
}


int
cluster_undo_smgr_create_segment_file(uint32 segment_id, uint8 owner_instance)
{
	if (owner_instance < 1 || owner_instance > UNDO_OWNER_INSTANCE_MAX)
		return -2;

	/*
	 * cluster_undo_segment_allocate is idempotent — if file already
	 * exists with valid header, no rewrite;  if it doesn't, create +
	 * init + WAL-protect.  May ereport(ERROR) on FS error.
	 */
	cluster_undo_segment_allocate(segment_id, owner_instance);

	/* Verify file exists after the call. */
	{
		char path[MAXPGPATH];
		int ret;
		int fd;

		ret = cluster_undo_path_resolve(cluster_undo_intent_for_owner(owner_instance),
										owner_instance, segment_id, path, sizeof(path));
		if (ret != 0)
			return -2;

		fd = BasicOpenFile(path, O_RDONLY | PG_BINARY);
		if (fd < 0)
			return -1;
		close(fd);
	}

	return 0;
}


bool
cluster_undo_smgr_fsync_segment_file(uint32 segment_id, uint8 owner_instance)
{
	int fd;

	fd = get_segment_fd(cluster_undo_recovery_intent_for_owner(owner_instance), segment_id,
						owner_instance);
	if (fd < 0)
		return false;

	return (pg_fsync(fd) == 0);
}

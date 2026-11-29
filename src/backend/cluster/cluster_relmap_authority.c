/*-------------------------------------------------------------------------
 *
 * cluster_relmap_authority.c
 *	  Shared relmapper (pg_filenode.map) single authority: durable substrate
 *	  (spec-6.14 D5).
 *
 *	  Torn-safe two-phase authority file (mirrors cluster_cf_authority): a
 *	  fixed-size on-disk image
 *	      [ header ][ committed slot ][ pending slot ]
 *	  written via temp + fsync + .bak roll + durable_rename.  Readers adopt the
 *	  committed slot only (INV-14-7); writers stage the pending slot and later
 *	  publish (pending -> committed).  The header carries the two generations
 *	  and the crash-arbitration owner identity (spec §2.1).  Image bytes are
 *	  opaque (they carry RelMapFile's own CRC, checked by the relmapper on
 *	  load), so the header CRC covers only the header.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/cluster_relmap_authority.c
 *
 * NOTES
 *	  This is a pgrac-original file.
 *	  Spec: spec-6.14-shared-catalog-single-authority.md (D5, §2.1)
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "cluster/cluster_guc.h" /* cluster_shared_data_dir */
#include "cluster/cluster_relmap_authority.h"
#include "cluster/cluster_relmap_lock.h"
#include "cluster/cluster_relmap_retention.h"
#include "cluster/cluster_relmap_recovery_internal.h"
#include "cluster/cluster_relmap_recovery.h"
#include "cluster/cluster_wal_source.h"
#include "miscadmin.h"
#include "replication/origin.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "utils/relmapper.h"

#define COMMITTED_SLOT_OFFSET CLUSTER_RELMAP_COMMITTED_OFFSET
#define PENDING_SLOT_OFFSET CLUSTER_RELMAP_PENDING_OFFSET

/* Relative authority path within cluster_shared_data_dir. */
#define AUTHORITY_BASENAME "pgrac_relmap_authority"

/* ============================================================
 * Pure classification (standalone-linkable).
 * ============================================================ */

ClusterRelmapAuthorityValidity
cluster_relmap_authority_classify(const char *buf, size_t len)
{
	ClusterRelmapAuthorityHeader hdr;
	pg_crc32c crc;

	if (buf == NULL || len < (size_t)CLUSTER_RELMAP_AUTHORITY_FILE_SIZE)
		return CLUSTER_RELMAP_AUTHORITY_INVALID_SHORT;

	memcpy(&hdr, buf, sizeof(hdr));

	if (hdr.magic != CLUSTER_RELMAP_AUTHORITY_MAGIC)
		return CLUSTER_RELMAP_AUTHORITY_INVALID_MAGIC;

	if (hdr.image_size == 0 || hdr.image_size > CLUSTER_RELMAP_IMAGE_MAX)
		return CLUSTER_RELMAP_AUTHORITY_INVALID_IMAGE_SIZE;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, buf, offsetof(ClusterRelmapAuthorityHeader, crc));
	FIN_CRC32C(crc);
	if (!EQ_CRC32C(crc, hdr.crc))
		return CLUSTER_RELMAP_AUTHORITY_INVALID_CRC;

	return CLUSTER_RELMAP_AUTHORITY_VALID;
}

/* ============================================================
 * Path resolution.
 * ============================================================ */

/*
 * build_authority_path -- compose the authority path for (shared_map, dbid)
 * with the given suffix ("" / ".bak" / ".tmp" / ".bak.tmp").  Shared maps live
 * under global/; per-db maps under base/<dbid>/ (default-tablespace case;
 * non-default-tablespace relmap is a D5-activation forward item).  Returns
 * false when the shared root is not configured.
 */
static bool
build_authority_path(char *dst, size_t dstlen, bool shared_map, Oid dbid, const char *suffix)
{
	if (cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] == '\0')
		return false;

	if (shared_map)
		snprintf(dst, dstlen, "%s/global/%s%s", cluster_shared_data_dir, AUTHORITY_BASENAME,
				 suffix);
	else
		snprintf(dst, dstlen, "%s/base/%u/%s%s", cluster_shared_data_dir, dbid, AUTHORITY_BASENAME,
				 suffix);
	return true;
}

/* ============================================================
 * Torn-safe file I/O (mirrors cluster_cf_authority).
 * ============================================================ */

static void
write_durable(const char *tmp, const char *final, const char *buf)
{
	int fd;

	fd = OpenTransientFile(tmp, O_RDWR | O_CREAT | O_TRUNC | PG_BINARY);
	if (fd < 0)
		ereport(PANIC, (errcode_for_file_access(), errmsg("could not open file \"%s\": %m", tmp)));

	errno = 0;
	if (write(fd, buf, CLUSTER_RELMAP_AUTHORITY_FILE_SIZE) != CLUSTER_RELMAP_AUTHORITY_FILE_SIZE) {
		if (errno == 0)
			errno = ENOSPC;
		ereport(PANIC, (errcode_for_file_access(), errmsg("could not write file \"%s\": %m", tmp)));
	}

	if (pg_fsync(fd) != 0)
		ereport(PANIC, (errcode_for_file_access(), errmsg("could not fsync file \"%s\": %m", tmp)));

	if (CloseTransientFile(fd) != 0)
		ereport(PANIC, (errcode_for_file_access(), errmsg("could not close file \"%s\": %m", tmp)));

	if (durable_rename(tmp, final, PANIC) != 0)
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not rename file \"%s\" to \"%s\": %m", tmp, final)));
}

static void
roll_primary_to_bak(const char *primary, const char *bak, const char *baktmp)
{
	char buf[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE];
	int fd;
	int r;

	fd = OpenTransientFile(primary, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return; /* first write: no prior primary */

	r = read(fd, buf, CLUSTER_RELMAP_AUTHORITY_FILE_SIZE);
	CloseTransientFile(fd);
	if (r != CLUSTER_RELMAP_AUTHORITY_FILE_SIZE)
		return;

	write_durable(baktmp, bak, buf);
}

/*
 * read_whole -- read a candidate authority file into image (must be at least
 * CLUSTER_RELMAP_AUTHORITY_FILE_SIZE) and classify it.
 */
static ClusterRelmapAuthorityValidity
read_whole(const char *path, char *image)
{
	int fd;
	int r;

	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return CLUSTER_RELMAP_AUTHORITY_INVALID_SHORT;

	r = read(fd, image, CLUSTER_RELMAP_AUTHORITY_FILE_SIZE);
	CloseTransientFile(fd);
	if (r != CLUSTER_RELMAP_AUTHORITY_FILE_SIZE)
		return CLUSTER_RELMAP_AUTHORITY_INVALID_SHORT;

	return cluster_relmap_authority_classify(image, CLUSTER_RELMAP_AUTHORITY_FILE_SIZE);
}

/*
 * load_authority -- fail-closed load of the whole authority image (primary
 * then .bak).  Returns false when neither is trustworthy.
 */
static bool
load_authority(bool shared_map, Oid dbid, char *image)
{
	char primary[MAXPGPATH];
	char bak[MAXPGPATH];

	if (!build_authority_path(primary, sizeof(primary), shared_map, dbid, "")
		|| !build_authority_path(bak, sizeof(bak), shared_map, dbid, ".bak"))
		return false;

	if (read_whole(primary, image) == CLUSTER_RELMAP_AUTHORITY_VALID)
		return true;
	if (read_whole(bak, image) == CLUSTER_RELMAP_AUTHORITY_VALID)
		return true;
	return false;
}

/*
 * store_authority -- torn-safe write of the whole authority image (roll
 * primary -> .bak, then temp + durable_rename).
 */
static void
store_authority(bool shared_map, Oid dbid, const char *image)
{
	char primary[MAXPGPATH];
	char bak[MAXPGPATH];
	char tmp[MAXPGPATH];
	char baktmp[MAXPGPATH];

	if (!build_authority_path(primary, sizeof(primary), shared_map, dbid, "")
		|| !build_authority_path(bak, sizeof(bak), shared_map, dbid, ".bak")
		|| !build_authority_path(tmp, sizeof(tmp), shared_map, dbid, ".tmp")
		|| !build_authority_path(baktmp, sizeof(baktmp), shared_map, dbid, ".bak.tmp"))
		ereport(PANIC, (errmsg("cluster shared_data_dir is not configured")));

	roll_primary_to_bak(primary, bak, baktmp);
	write_durable(tmp, primary, image);
}

/*
 * finalize_header_crc -- (re)compute the header CRC in place inside image.
 */
static void
finalize_header_crc(char *image)
{
	ClusterRelmapAuthorityHeader *hdr = (ClusterRelmapAuthorityHeader *)image;

	INIT_CRC32C(hdr->crc);
	COMP_CRC32C(hdr->crc, image, offsetof(ClusterRelmapAuthorityHeader, crc));
	FIN_CRC32C(hdr->crc);
}

/* ============================================================
 * Public API.
 * ============================================================ */

bool
cluster_relmap_authority_read_committed(bool shared_map, Oid dbid, char *map_out, uint32 *out_len)
{
	char image[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE];
	ClusterRelmapAuthorityHeader hdr;

	if (!load_authority(shared_map, dbid, image))
		return false;

	memcpy(&hdr, image, sizeof(hdr));
	memcpy(map_out, image + COMMITTED_SLOT_OFFSET, hdr.image_size);
	*out_len = hdr.image_size;
	return true;
}

bool
cluster_relmap_authority_read_header(bool shared_map, Oid dbid, ClusterRelmapAuthorityHeader *out)
{
	char image[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE];

	if (!load_authority(shared_map, dbid, image))
		return false;

	memcpy(out, image, sizeof(*out));
	return true;
}

void
cluster_relmap_authority_write_pending(bool shared_map, Oid dbid, const char *map_image,
									   uint32 image_size, uint64 pending_generation,
									   const ClusterRelmapOwner *owner)
{
	char image[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE];
	ClusterRelmapAuthorityHeader *hdr = (ClusterRelmapAuthorityHeader *)image;
	bool have_prior;

	if (image_size == 0 || image_size > CLUSTER_RELMAP_IMAGE_MAX)
		ereport(PANIC, (errmsg("relmap authority image size %u out of range", image_size)));

	/* Start from the current authority if any, else a zeroed image. */
	have_prior = load_authority(shared_map, dbid, image);
	if (!have_prior)
		memset(image, 0, sizeof(image));

	hdr->magic = CLUSTER_RELMAP_AUTHORITY_MAGIC;
	hdr->version = CLUSTER_RELMAP_AUTHORITY_VERSION;
	hdr->dbid = dbid;
	hdr->shared_map = shared_map ? 1 : 0;
	hdr->pad0 = 0;
	hdr->image_size = image_size;
	hdr->pad1 = 0;

	/* Stage the new image in the pending slot; committed slot untouched. */
	memset(image + PENDING_SLOT_OFFSET, 0, CLUSTER_RELMAP_IMAGE_MAX);
	memcpy(image + PENDING_SLOT_OFFSET, map_image, image_size);
	hdr->pending_generation = pending_generation;

	/* Owner identity for crash arbitration (spec §2.1). */
	hdr->owner_node = owner->owner_node;
	hdr->owner_xid = owner->owner_xid;
	hdr->owner_epoch = owner->owner_epoch;
	hdr->relmap_lsn = owner->relmap_lsn;

	/*
	 * First-ever write: seed the committed slot from the same image and set
	 * committed_generation so a reader before the first publish still adopts a
	 * valid map (there is no "old committed" to preserve).
	 */
	if (!have_prior) {
		memset(image + COMMITTED_SLOT_OFFSET, 0, CLUSTER_RELMAP_IMAGE_MAX);
		memcpy(image + COMMITTED_SLOT_OFFSET, map_image, image_size);
		hdr->committed_generation = pending_generation;
	}

	finalize_header_crc(image);
	store_authority(shared_map, dbid, image);
}

void
cluster_relmap_authority_publish(bool shared_map, Oid dbid, uint64 generation)
{
	char image[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE];
	ClusterRelmapAuthorityHeader *hdr = (ClusterRelmapAuthorityHeader *)image;

	if (!load_authority(shared_map, dbid, image))
		ereport(PANIC, (errmsg("relmap authority unavailable at publish for db %u", dbid)));

	if (hdr->pending_generation != generation) {
		/*
		 * Already published (idempotent retry) or a stale generation.  If the
		 * committed generation already matches, treat as done; otherwise this
		 * is a programming error in the activation layer.
		 */
		if (hdr->committed_generation == generation)
			return;
		ereport(PANIC, (errmsg("relmap authority publish generation mismatch: "
							   "pending %llu committed %llu requested %llu",
							   (unsigned long long)hdr->pending_generation,
							   (unsigned long long)hdr->committed_generation,
							   (unsigned long long)generation)));
	}

	/* Flip pending -> committed: copy the pending slot over the committed slot. */
	memcpy(image + COMMITTED_SLOT_OFFSET, image + PENDING_SLOT_OFFSET, CLUSTER_RELMAP_IMAGE_MAX);
	hdr->committed_generation = generation;
	hdr->pending_generation = 0;

	finalize_header_crc(image);
	store_authority(shared_map, dbid, image);
}

void
cluster_relmap_authority_discard_pending(bool shared_map, Oid dbid, uint64 generation)
{
	char image[CLUSTER_RELMAP_AUTHORITY_FILE_SIZE] = { 0 }; /* zero-init: cppcheck
														   * cannot see through
														   * load_authority()'s
														   * fill of image */
	ClusterRelmapAuthorityHeader *hdr = (ClusterRelmapAuthorityHeader *)image;

	if (!load_authority(shared_map, dbid, image)) {
		/*
		 * Must not throw (abort-path callable).  The unresolved pending, if
		 * any survives on disk, keeps relmap writes fail-closed until a
		 * trustworthy authority reappears.
		 */
		elog(LOG,
			 "relmap authority for db %u unavailable at pending discard; "
			 "leaving it for arbitration",
			 dbid);
		return;
	}

	if (hdr->pending_generation != generation)
		return; /* already discarded or published */

	hdr->pending_generation = 0;
	hdr->owner_node = 0;
	hdr->owner_xid = 0;
	hdr->owner_epoch = 0;
	hdr->relmap_lsn = 0;
	memset(image + PENDING_SLOT_OFFSET, 0, CLUSTER_RELMAP_IMAGE_MAX);

	finalize_header_crc(image);
	store_authority(shared_map, dbid, image);
}

/*
 * V2 storage.  Keep descriptors bounded and process no interrupts or ereports
 * while they are open.  All exits close them; the caller supplies the original
 * precommit/postcommit error polarity and retains any unresolved obligation.
 *
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md
 */
typedef struct RelmapV2Directory {
	int root;
	int base;
	int map;
	struct stat root_stat;
	struct stat base_stat;
	struct stat map_stat;
	char dbname[32];
	bool shared;
} RelmapV2Directory;

typedef struct RelmapV2Copy {
	bool present;
	struct stat stat;
	size_t length;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
} RelmapV2Copy;

static const char *const relmap_v2_names[] = { AUTHORITY_BASENAME, AUTHORITY_BASENAME ".bak" };
static const char *const relmap_v2_temps[] = { AUTHORITY_BASENAME ".tmp",
											AUTHORITY_BASENAME ".bak.tmp" };

static bool
relmap_v2_same_inode(const struct stat *a, const struct stat *b)
{
	return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

static bool
relmap_v2_regular(const struct stat *st)
{
	return S_ISREG(st->st_mode) && st->st_nlink == 1;
}

static bool
relmap_v2_entry(int dir, const char *name, const struct stat *expected)
{
	struct stat st;

	return fstatat(dir, name, &st, AT_SYMLINK_NOFOLLOW) == 0 && relmap_v2_regular(&st)
		   && relmap_v2_same_inode(&st, expected);
}

static bool
relmap_v2_dirs_current(const RelmapV2Directory *dirs)
{
	struct stat st;

	if (lstat(cluster_shared_data_dir, &st) != 0 || !S_ISDIR(st.st_mode)
		|| !relmap_v2_same_inode(&st, &dirs->root_stat))
		return false;
	if (dirs->shared)
		return fstatat(dirs->root, "global", &st, AT_SYMLINK_NOFOLLOW) == 0
			   && S_ISDIR(st.st_mode) && relmap_v2_same_inode(&st, &dirs->map_stat);
	return fstatat(dirs->root, "base", &st, AT_SYMLINK_NOFOLLOW) == 0 && S_ISDIR(st.st_mode)
		   && relmap_v2_same_inode(&st, &dirs->base_stat)
		   && fstatat(dirs->base, dirs->dbname, &st, AT_SYMLINK_NOFOLLOW) == 0
		   && S_ISDIR(st.st_mode) && relmap_v2_same_inode(&st, &dirs->map_stat);
}

static bool
relmap_v2_close_dirs(RelmapV2Directory *dirs)
{
	bool ok = true;

	if (dirs->map >= 0 && close(dirs->map) != 0)
		ok = false;
	if (dirs->base >= 0 && close(dirs->base) != 0)
		ok = false;
	if (dirs->root >= 0 && close(dirs->root) != 0)
		ok = false;
	return ok;
}

static bool
relmap_v2_open_dirs(const ClusterRelmapV2Namespace *expected, RelmapV2Directory *dirs)
{
	const int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;

	memset(dirs, 0, sizeof(*dirs));
	dirs->root = dirs->base = dirs->map = -1;
	if (expected == NULL || expected->system_identifier == 0
		|| expected->database_incarnation == 0 || expected->shared != (expected->dbid == InvalidOid)
		|| cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] != '/')
		return false;
	dirs->shared = expected->shared;
	dirs->root = open(cluster_shared_data_dir, flags);
	if (dirs->root < 0 || fstat(dirs->root, &dirs->root_stat) != 0)
		return false;
	if (expected->shared)
		dirs->map = openat(dirs->root, "global", flags);
	else {
		dirs->base = openat(dirs->root, "base", flags);
		if (dirs->base < 0 || fstat(dirs->base, &dirs->base_stat) != 0)
			return false;
		snprintf(dirs->dbname, sizeof(dirs->dbname), "%u", expected->dbid);
		dirs->map = openat(dirs->base, dirs->dbname, flags);
	}
	return dirs->map >= 0 && fstat(dirs->map, &dirs->map_stat) == 0 && relmap_v2_dirs_current(dirs);
}

/* A missing or short copy can only yield a degraded view.  Unsafe paths and
 * inode replacement are refusals, even when the other copy is valid. */
static bool
relmap_v2_read_copy(int dir, int which, RelmapV2Copy *copy)
{
	struct stat opened;
	struct stat after;
	int fd;
	size_t done = 0;
	bool ok = false;

	memset(copy, 0, sizeof(*copy));
	if (fstatat(dir, relmap_v2_names[which], &copy->stat, AT_SYMLINK_NOFOLLOW) != 0)
		return errno == ENOENT;
	if (!relmap_v2_regular(&copy->stat) || copy->stat.st_size < 0)
		return false;
	copy->present = true;
	fd = openat(dir, relmap_v2_names[which], O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK | PG_BINARY);
	if (fd < 0)
		return false;
	if (fstat(fd, &opened) != 0 || !relmap_v2_regular(&opened)
		|| !relmap_v2_same_inode(&opened, &copy->stat) || opened.st_size != copy->stat.st_size)
		goto done;
	/* Keep an overlength marker without reading outside the bounded buffer. */
	copy->length = Min((uint64)opened.st_size, (uint64)sizeof(copy->bytes) + 1);
	while (done < Min(copy->length, sizeof(copy->bytes))) {
		ssize_t n = read(fd, copy->bytes + done, Min(copy->length, sizeof(copy->bytes)) - done);

		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			goto done;
		done += n;
	}
	ok = fstat(fd, &after) == 0 && after.st_size == opened.st_size
		 && relmap_v2_same_inode(&after, &opened)
		 && relmap_v2_entry(dir, relmap_v2_names[which], &opened);
done:
	if (close(fd) != 0)
		ok = false;
	return ok;
}

static bool
relmap_v2_copies_current(int dir, const RelmapV2Copy copies[2])
{
	struct stat st;

	for (int i = 0; i < 2; i++) {
		if (copies[i].present) {
			if (!relmap_v2_entry(dir, relmap_v2_names[i], &copies[i].stat))
				return false;
		} else if (fstatat(dir, relmap_v2_names[i], &st, AT_SYMLINK_NOFOLLOW) == 0 || errno != ENOENT)
			return false;
	}
	return true;
}

static ClusterRelmapV2PairResult
relmap_v2_load(const RelmapV2Directory *dirs, const ClusterRelmapV2Namespace *expected,
			   RelmapV2Copy copies[2], ClusterRelmapV2View *view)
{
	if (!relmap_v2_read_copy(dirs->map, 0, &copies[0])
		|| !relmap_v2_read_copy(dirs->map, 1, &copies[1]) || !relmap_v2_dirs_current(dirs)
		|| !relmap_v2_copies_current(dirs->map, copies))
		return CLUSTER_RELMAP_V2_PAIR_INVALID;
	return cluster_relmap_v2_read_pair(copies[0].bytes, copies[0].length,
									 copies[1].bytes, copies[1].length, expected, view);
}

ClusterRelmapV2PairResult
cluster_relmap_authority_v2_read(const ClusterRelmapV2Namespace *expected,
								ClusterRelmapV2View *output)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	ClusterRelmapV2PairResult result = CLUSTER_RELMAP_V2_PAIR_INVALID;

	if (output == NULL)
		return result;
	memset(output, 0, sizeof(*output));
	if (relmap_v2_open_dirs(expected, &dirs))
		result = relmap_v2_load(&dirs, expected, copies, &view);
	if (!relmap_v2_close_dirs(&dirs))
		result = CLUSTER_RELMAP_V2_PAIR_INVALID;
	if (result == CLUSTER_RELMAP_V2_PAIR_VALID || result == CLUSTER_RELMAP_V2_PAIR_DEGRADED)
		*output = view;
	return result;
}

bool
cluster_relmap_authority_v2_check_staged(const ClusterRelmapV2Image *staged)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	unsigned char bytes[CLUSTER_RELMAP_V2_FILE_SIZE];
	bool ok = false;

	if (!enableFsync || !cluster_relmap_authority_x_held() || staged == NULL
		|| staged->pending_generation == 0
		|| cluster_relmap_v2_encode(staged, bytes, sizeof(bytes)) != CLUSTER_RELMAP_V2_VALID)
		return false;
	if (!relmap_v2_open_dirs(&staged->identity, &dirs))
		goto done;
	/* A complete union can retain only one pending copy at a legal cut. The
	 * original producer needs both current copies to remain its exact stage. */
	ok = relmap_v2_load(&dirs, &staged->identity, copies, &view) == CLUSTER_RELMAP_V2_PAIR_VALID
		&& copies[0].length == sizeof(bytes) && copies[1].length == sizeof(bytes)
		&& memcmp(copies[0].bytes, bytes, sizeof(bytes)) == 0
		&& memcmp(copies[1].bytes, bytes, sizeof(bytes)) == 0
		&& cluster_relmap_authority_x_held();
done:
	if (!relmap_v2_close_dirs(&dirs))
		ok = false;
	return ok;
}

bool
cluster_relmap_authority_v2_read_committed(const ClusterRelmapV2Namespace *expected,
										RelMapFile *map_out, uint64 *generation_out)
{
	ClusterRelmapV2View view;

	if (map_out == NULL || generation_out == NULL)
		return false;
	memset(map_out, 0, sizeof(*map_out));
	*generation_out = 0;
	/* The full pair reader is also used by unpublished cold BUILDING restore.
	 * Only this committed runtime facade requires the namespace X lock. */
	if (expected == NULL || !cluster_relmap_authority_x_held())
		return false;
	if (cluster_relmap_authority_v2_read(expected, &view) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| !view.pending_complete)
		return false;
	/* The raw pair read performs disk I/O; do not publish its result if the
	 * caller dropped the runtime serialization lock during that call. */
	if (!cluster_relmap_authority_x_held())
		return false;
	*map_out = view.committed;
	*generation_out = view.committed_generation;
	return true;
}

#ifdef USE_PGRAC_CLUSTER
ClusterRelmapPendingResult
cluster_relmap_authority_v2_read_rebuild_pending(
	const ClusterRelmapV2Namespace *expected,
	const ClusterRelmapPendingDescriptor *descriptors, size_t descriptor_count,
	ClusterRelmapPendingSet *pending_out, RelMapFile *committed_out,
	uint64 *generation_out)
{
	ClusterRelmapV2View view;
	ClusterRelmapV2PairResult pair_result;
	ClusterRelmapPendingResult rebuild_result;

	if (expected == NULL || pending_out == NULL || committed_out == NULL ||
		generation_out == NULL)
		return CLUSTER_RELMAP_PENDING_INVALID_INPUT;
	memset(committed_out, 0, sizeof(*committed_out));
	*generation_out = 0;
	pair_result = cluster_relmap_authority_v2_read(expected, &view);
	if (pair_result != CLUSTER_RELMAP_V2_PAIR_VALID || !view.pending_complete ||
		view.committed_generation == 0)
		return CLUSTER_RELMAP_PENDING_NOT_READY;
	rebuild_result = cluster_relmap_pending_rebuild_from_committed(
		pending_out, expected, pair_result, &view, descriptors, descriptor_count);
	if (rebuild_result != CLUSTER_RELMAP_PENDING_OK)
		return rebuild_result;
	*committed_out = view.committed;
	*generation_out = view.committed_generation;
	return CLUSTER_RELMAP_PENDING_OK;
}
#endif

/* Saved native frame/source are only inputs from the original coordinator;
 * they never grant authority on their own. No callbacks, I/O or allocation. */
typedef struct RelmapManagedReplayGuard {
	const ClusterWalSourceRef *source;
	ClusterWalSourceRef saved_source;
	const XLogReaderState *reader;
	XLogRecord header;
	XLogRecPtr read_rec_ptr;
	TransactionId top_xid;
	ClusterRelmapRecoveryPins *pins;
	ClusterRelmapV2Image image;
} RelmapManagedReplayGuard;

static bool
relmap_managed_replay_current(const RelmapManagedReplayGuard *replay,
	const ClusterRecoveryFileIdentityV2 *identity, const unsigned char *expected)
{
	const ClusterWalSourceRef *source = replay->source;
	const XLogReaderState *reader = replay->reader;
	const ClusterRelmapV2Image *image = &replay->image;
	const ClusterRelmapV2Owner *owner = &image->pending_owner;
	unsigned char rebuilt[CLUSTER_RELMAP_FILE_SIZE_V2];
	TransactionId raw = (uint32)owner->top_full_xid;

	return LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		&& memcmp(source, &replay->saved_source, sizeof(*source)) == 0
		&& cluster_wal_claim_v2_ref_valid(&source->claim) && source->timeline != 0
		&& source->claim.identity.system_identifier == identity->system_identifier
		&& source->claim.database_incarnation == identity->database_incarnation
		&& memcmp(source->claim.identity.storage_uuid, identity->storage_uuid, 16) == 0
		&& source->claim.identity.origin_node_id == owner->node
		&& source->claim.identity.origin_owner_incarnation == owner->admitted_incarnation
		&& reader->system_identifier == identity->system_identifier
		&& reader->cluster_expected_thread_id == source->claim.identity.origin_thread_id
		&& reader->seg.ws_tli == source->timeline
		&& reader->record != NULL && reader->ReadRecPtr != InvalidXLogRecPtr
		&& reader->ReadRecPtr == replay->read_rec_ptr
		&& reader->EndRecPtr > reader->ReadRecPtr && reader->EndRecPtr == owner->wal_end
		&& reader->record->lsn == reader->ReadRecPtr
		&& reader->record->next_lsn == reader->EndRecPtr
		&& memcmp(&reader->record->header, &replay->header, sizeof(replay->header)) == 0
		&& XLogRecGetTotalLen(reader) >= SizeOfXLogRecord + CLUSTER_RELMAP_FILE_SIZE_V2
		&& XLogRecGetTotalLen(reader) <= reader->EndRecPtr - reader->ReadRecPtr
		&& XLogRecGetRmid(reader) == RM_RELMAP_ID
		&& XLogRecGetInfo(reader) == XLOG_RELMAP_UPDATE_V2
		&& XLogRecGetXid(reader) == raw && XLogRecGetTopXid(reader) == replay->top_xid
		&& (!TransactionIdIsValid(replay->top_xid) || replay->top_xid == raw)
		&& XLogRecGetOrigin(reader) == InvalidRepOriginId
		&& !XLogRecHasAnyBlockRefs(reader) && !XLogRecHasPageVersionEdge(reader)
		&& XLogRecGetData(reader) != NULL
		&& XLogRecGetDataLen(reader) == CLUSTER_RELMAP_FILE_SIZE_V2
		&& cluster_relmap_wal_rebuild_pending_v2(XLogRecGetData(reader),
			XLogRecGetDataLen(reader), identity, reader->EndRecPtr, rebuilt, sizeof(rebuilt))
		&& memcmp(rebuilt, expected, sizeof(rebuilt)) == 0
		&& cluster_relmap_recovery_check(replay->pins, image);
}

/* An optional registered-file guard leaves the original raw-v2 path intact. */
typedef struct RelmapManagedWriteGuard {
	const ClusterRecoveryFileIdentityV2 *identity;
	const unsigned char *bytes;
	const RelmapManagedReplayGuard *replay;
	bool (*terminal_current)(void *);
	void *terminal_arg;
} RelmapManagedWriteGuard;

static bool
relmap_managed_write_current(const RelmapManagedWriteGuard *guard)
{
	ClusterRelmapV2Image checked;
	return guard == NULL || (enableFsync && cluster_relmap_authority_x_held()
		&& LWLockHeldByMe(RelationMappingLock)
		&& cluster_relmap_file_decode_v2(guard->bytes, CLUSTER_RELMAP_FILE_SIZE_V2,
			guard->identity, &checked)
		&& (!guard->terminal_current || (LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
			&& guard->terminal_current(guard->terminal_arg)))
		&& (guard->replay == NULL
			|| relmap_managed_replay_current(guard->replay, guard->identity, guard->bytes)));
}

static bool
relmap_managed_directory_safe(int fd)
{
	struct stat st;
	return fstat(fd, &st) == 0 && S_ISDIR(st.st_mode)
		&& st.st_uid == geteuid() && (st.st_mode & 0022) == 0;
}

static bool
relmap_managed_copies_safe(const RelmapV2Directory *dirs, const RelmapV2Copy copies[2])
{
	struct stat st;
	if (!relmap_managed_directory_safe(dirs->root)
		|| !relmap_managed_directory_safe(dirs->map)
		|| (!dirs->shared && !relmap_managed_directory_safe(dirs->base)))
		return false;
	for (int i = 0; i < 2; ++i) {
		if (!copies[i].present || copies[i].length != CLUSTER_RELMAP_FILE_SIZE_V2
			|| fstatat(dirs->map, relmap_v2_names[i], &st, AT_SYMLINK_NOFOLLOW) != 0
			|| !relmap_v2_regular(&st) || !relmap_v2_same_inode(&st, &copies[i].stat)
			|| st.st_size != CLUSTER_RELMAP_FILE_SIZE_V2
			|| st.st_uid != geteuid() || (st.st_mode & 0022) != 0
			|| st.st_mode != copies[i].stat.st_mode || st.st_uid != copies[i].stat.st_uid
			|| st.st_mtime != copies[i].stat.st_mtime || st.st_ctime != copies[i].stat.st_ctime)
			return false;
	}
	return true;
}

static ClusterRelmapV2PairResult
relmap_managed_load(const RelmapV2Directory *dirs,
	const ClusterRecoveryFileIdentityV2 *identity, RelmapV2Copy copies[2],
	ClusterRelmapV2View *view)
{
	ClusterRelmapV2Image image[2];
	if (!relmap_v2_read_copy(dirs->map, 0, &copies[0])
		|| !relmap_v2_read_copy(dirs->map, 1, &copies[1])
		|| !relmap_v2_dirs_current(dirs) || !relmap_managed_copies_safe(dirs, copies)
		|| !cluster_relmap_file_decode_v2(copies[0].bytes, copies[0].length, identity, &image[0])
		|| !cluster_relmap_file_decode_v2(copies[1].bytes, copies[1].length, identity, &image[1]))
		return CLUSTER_RELMAP_V2_PAIR_INVALID;
	return cluster_relmap_v2_read_pair(copies[0].bytes + CLUSTER_RELMAP_FILE_HEADER_SIZE_V2,
		CLUSTER_RELMAP_V2_FILE_SIZE, copies[1].bytes + CLUSTER_RELMAP_FILE_HEADER_SIZE_V2,
		CLUSTER_RELMAP_V2_FILE_SIZE, &image[0].identity, view);
}

/* Each replacement is file sync -> rename -> directory sync -> exact inode
 * and full byte readback.  Never roll the old primary into backup: the backup
 * must receive the same new pending obligation before stage can succeed. */
static bool
relmap_v2_install(const RelmapV2Directory *dirs, int which,
				  const unsigned char *bytes, size_t length, RelmapV2Copy copies[2],
				  const RelmapManagedWriteGuard *guard)
{
	RelmapV2Copy actual;
	struct stat temp_stat;
	struct stat synced_temp;
	int fd = -1;
	size_t done = 0;
	bool own_temp = false;
	bool installed = false;
	bool ok = false;

	if ((length != CLUSTER_RELMAP_V2_FILE_SIZE && length != CLUSTER_RELMAP_FILE_SIZE_V2)
		|| !relmap_managed_write_current(guard))
		return false;
	fd = openat(dirs->map, relmap_v2_temps[which],
				O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC | PG_BINARY, 0600);
	if (fd < 0 || fstat(fd, &temp_stat) != 0 || !relmap_v2_regular(&temp_stat))
		goto cleanup;
	own_temp = true;
	while (done < length) {
		ssize_t n;
		if (!relmap_managed_write_current(guard))
			goto cleanup;
		n = write(fd, bytes + done, length - done);

		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			goto cleanup;
		done += n;
	}
	if (pg_fsync(fd) != 0 || !relmap_managed_write_current(guard) || !relmap_v2_dirs_current(dirs)
		|| !relmap_v2_copies_current(dirs->map, copies)
		|| !relmap_v2_entry(dirs->map, relmap_v2_temps[which], &temp_stat)
		|| (guard != NULL && (!relmap_managed_copies_safe(dirs, copies)
			|| fstat(fd, &synced_temp) != 0 || !relmap_v2_regular(&synced_temp)
			|| !relmap_v2_same_inode(&synced_temp, &temp_stat)
			|| synced_temp.st_size != length || synced_temp.st_uid != geteuid()
			|| (synced_temp.st_mode & 0022) != 0)))
		goto cleanup;
	if (renameat(dirs->map, relmap_v2_temps[which], dirs->map, relmap_v2_names[which]) != 0)
		goto cleanup;
	installed = true;
	if (pg_fsync(dirs->map) != 0 || !relmap_managed_write_current(guard) || !relmap_v2_dirs_current(dirs)
		|| !relmap_v2_read_copy(dirs->map, which, &actual) || !actual.present
		|| actual.length != length
		|| !relmap_v2_same_inode(&actual.stat, &temp_stat)
		|| memcmp(actual.bytes, bytes, length) != 0)
		goto cleanup;
	copies[which] = actual;
	ok = relmap_managed_write_current(guard);
cleanup:
	if (fd >= 0 && close(fd) != 0)
		ok = false;
	/* A preexisting or replaced temp belongs to somebody else. */
	if (own_temp && !installed && relmap_v2_entry(dirs->map, relmap_v2_temps[which], &temp_stat))
		if (unlinkat(dirs->map, relmap_v2_temps[which], 0) != 0)
			ok = false;
	return ok && relmap_managed_write_current(guard)
		&& (guard == NULL || relmap_managed_copies_safe(dirs, copies));
}

static bool
relmap_v2_store_pair(const RelmapV2Directory *dirs, const ClusterRelmapV2Namespace *expected,
					const unsigned char bytes[CLUSTER_RELMAP_V2_FILE_SIZE], RelmapV2Copy copies[2])
{
	RelmapV2Copy final[2];
	ClusterRelmapV2View view;

	if (!relmap_v2_install(dirs, 0, bytes, CLUSTER_RELMAP_V2_FILE_SIZE, copies, NULL)
		|| !relmap_v2_install(dirs, 1, bytes, CLUSTER_RELMAP_V2_FILE_SIZE, copies, NULL))
		return false;
	/* Recheck both after the second install, not just each one in isolation. */
	return relmap_v2_load(dirs, expected, final, &view) == CLUSTER_RELMAP_V2_PAIR_VALID
		   && relmap_v2_same_inode(&final[0].stat, &copies[0].stat)
		   && relmap_v2_same_inode(&final[1].stat, &copies[1].stat)
		   && memcmp(final[0].bytes, bytes, CLUSTER_RELMAP_V2_FILE_SIZE) == 0
		   && memcmp(final[1].bytes, bytes, CLUSTER_RELMAP_V2_FILE_SIZE) == 0;
}

/* Compare both full envelopes, including the original file birth and each
 * byte of both maps. This recovery-only reader also recognizes NEW/OLD, the
 * cut after the primary rename in a direct OLD/OLD -> NEW/NEW repair. */
typedef struct RelmapCutImages {
	unsigned char old[CLUSTER_RELMAP_FILE_SIZE_V2];
	unsigned char staged[CLUSTER_RELMAP_FILE_SIZE_V2];
	unsigned char next[CLUSTER_RELMAP_FILE_SIZE_V2];
} RelmapCutImages;

static ClusterRelmapDiskCut
relmap_cut_read(const RelmapV2Directory *dirs, const ClusterRecoveryFileIdentityV2 *id,
	const ClusterRelmapV2Image *staged, RelmapV2Copy copies[2], RelmapCutImages *bytes)
{
	ClusterRelmapV2Image clean = {0};
	const size_t len = sizeof(bytes->old);
	const unsigned char *p = copies[0].bytes, *b = copies[1].bytes;
	clean.identity = staged->identity;
	clean.committed_generation = staged->committed_generation;
	clean.committed = staged->committed;
	if (!staged->pending_generation || !cluster_relmap_file_encode_v2(id, staged, bytes->staged, len)
		|| !cluster_relmap_file_encode_v2(id, &clean, bytes->old, len))
		return RELMAP_CUT_INVALID;
	clean.committed_generation = staged->pending_generation;
	clean.committed = staged->pending;
	if (!cluster_relmap_file_encode_v2(id, &clean, bytes->next, len)
		|| !relmap_v2_read_copy(dirs->map, 0, &copies[0])
		|| !relmap_v2_read_copy(dirs->map, 1, &copies[1])
		|| !relmap_v2_dirs_current(dirs) || !relmap_managed_copies_safe(dirs, copies))
		return RELMAP_CUT_INVALID;
	if (!memcmp(b, bytes->old, len)) {
		if (!memcmp(p, bytes->old, len)) return RELMAP_CUT_OLD_OLD;
		if (!memcmp(p, bytes->staged, len)) return RELMAP_CUT_STAGE_OLD;
		if (!memcmp(p, bytes->next, len)) return RELMAP_CUT_NEW_OLD;
	} else if (!memcmp(b, bytes->staged, len)) {
		if (!memcmp(p, bytes->old, len)) return RELMAP_CUT_OLD_STAGE;
		if (!memcmp(p, bytes->staged, len)) return RELMAP_CUT_STAGE_STAGE;
		if (!memcmp(p, bytes->next, len)) return RELMAP_CUT_NEW_STAGE;
	} else if (!memcmp(b, bytes->next, len) && !memcmp(p, bytes->next, len))
		return RELMAP_CUT_NEW_NEW;
	return RELMAP_CUT_INVALID;
}

ClusterRelmapDiskCut
cluster_relmap_recovery_disk_cut(const ClusterRecoveryFileIdentityV2 *id, const ClusterRelmapV2Image *image)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	RelmapCutImages bytes;
	ClusterRelmapDiskCut cut = RELMAP_CUT_INVALID;
	if (!id || !image || !enableFsync || !cluster_relmap_authority_x_held()
		|| !LWLockHeldByMe(RelationMappingLock))
		return cut;
	if (relmap_v2_open_dirs(&image->identity, &dirs))
		cut = relmap_cut_read(&dirs, id, image, copies, &bytes);
	return relmap_v2_close_dirs(&dirs) && enableFsync && cluster_relmap_authority_x_held()
		&& LWLockHeldByMe(RelationMappingLock) ? cut : RELMAP_CUT_INVALID;
}

bool
cluster_relmap_recovery_cut_permits(ClusterRelmapDiskCut cut, XidStatus status)
{
	if (status != TRANSACTION_STATUS_COMMITTED && status != TRANSACTION_STATUS_ABORTED)
		return false;
	switch (cut) {
		case RELMAP_CUT_OLD_OLD:
		case RELMAP_CUT_STAGE_OLD: return true;
		case RELMAP_CUT_OLD_STAGE: return status == TRANSACTION_STATUS_ABORTED;
		case RELMAP_CUT_NEW_STAGE:
		case RELMAP_CUT_NEW_OLD:
		case RELMAP_CUT_NEW_NEW: return status == TRANSACTION_STATUS_COMMITTED;
		default: return false;
	}
}

bool
cluster_relmap_recovery_finish_cut(const ClusterRecoveryFileIdentityV2 *id, const ClusterRelmapV2Image *image,
	ClusterRelmapDiskCut expected, const ClusterRelmapRecoveryTerminalV1 *terminal,
	bool (*current)(void *), void *arg)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	RelmapCutImages bytes;
	ClusterRelmapFilePairV2 final;
	RelmapManagedWriteGuard guard = {id, NULL, NULL, current, arg};
	const size_t len = sizeof(bytes.old);
	bool ok = false;
	if (!id || !image || !current || !terminal || terminal->top_full_xid != image->pending_owner.top_full_xid
		|| terminal->terminal_start < image->pending_owner.wal_end
		|| terminal->terminal_end <= terminal->terminal_start || terminal->terminal_end > terminal->source_cut
		|| !cluster_relmap_recovery_cut_permits(expected, terminal->status)
		|| !enableFsync || !cluster_relmap_authority_x_held() || !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE)
		|| !current(arg))
		return false;
	guard.bytes = terminal->status == TRANSACTION_STATUS_COMMITTED ? bytes.next : bytes.old;
	if (relmap_v2_open_dirs(&image->identity, &dirs)
		&& relmap_cut_read(&dirs, id, image, copies, &bytes) == expected) {
		ok = true;
		for (int i = 0; i < 2 && ok; ++i)
			if (memcmp(copies[i].bytes, guard.bytes, len))
				ok = relmap_v2_install(&dirs, i, guard.bytes, len, copies, &guard);
		ok = ok && relmap_managed_write_current(&guard)
			&& cluster_relmap_file_pair_checkpoint_v2(dirs.map, id, &final)
			&& relmap_v2_dirs_current(&dirs) && !memcmp(final.bytes[0], guard.bytes, len)
			&& !memcmp(final.bytes[1], guard.bytes, len);
	}
	return relmap_v2_close_dirs(&dirs) && ok && relmap_managed_write_current(&guard);
}

static bool
relmap_managed_store_pair(const RelmapV2Directory *dirs,
	const ClusterRecoveryFileIdentityV2 *bound, const RelmapManagedWriteGuard *guard,
	RelmapV2Copy copies[2])
{
	RelmapV2Copy final[2];
	ClusterRelmapV2View view;
	if (!relmap_managed_copies_safe(dirs, copies)
		|| !relmap_v2_install(dirs, 0, guard->bytes, CLUSTER_RELMAP_FILE_SIZE_V2, copies, guard)
		|| !relmap_managed_copies_safe(dirs, copies)
		|| !relmap_v2_install(dirs, 1, guard->bytes, CLUSTER_RELMAP_FILE_SIZE_V2, copies, guard))
		return false;
	return relmap_managed_load(dirs, bound, final, &view) == CLUSTER_RELMAP_V2_PAIR_VALID
		&& relmap_v2_same_inode(&final[0].stat, &copies[0].stat)
		&& relmap_v2_same_inode(&final[1].stat, &copies[1].stat)
		&& memcmp(final[0].bytes, guard->bytes, CLUSTER_RELMAP_FILE_SIZE_V2) == 0
		&& memcmp(final[1].bytes, guard->bytes, CLUSTER_RELMAP_FILE_SIZE_V2) == 0
		&& relmap_managed_write_current(guard);
}

/* Decode only clean conversion inputs. V1 has no FullXid or namespace
 * incarnation: the original owner authenticates expected, and no inactive
 * owner or pending bytes are promoted into a v2 obligation. */
static bool
relmap_v2_conversion_image(const RelmapV2Copy *copy, const ClusterRelmapV2Namespace *expected,
						   unsigned char bytes[CLUSTER_RELMAP_V2_FILE_SIZE])
{
	ClusterRelmapV2Image image;
	ClusterRelmapAuthorityHeader hdr;

	StaticAssertDecl(CLUSTER_RELMAP_AUTHORITY_FILE_SIZE < CLUSTER_RELMAP_V2_FILE_SIZE,
					 "v1 conversion input must fit the bounded v2 copy buffer");
	if (!copy->present)
		return false;
	if (copy->length == CLUSTER_RELMAP_V2_FILE_SIZE) {
		if (cluster_relmap_v2_decode(copy->bytes, copy->length, expected, &image)
				!= CLUSTER_RELMAP_V2_VALID
			|| image.pending_generation != 0)
			return false;
		memcpy(bytes, copy->bytes, CLUSTER_RELMAP_V2_FILE_SIZE);
		return true;
	}
	if (copy->length != CLUSTER_RELMAP_AUTHORITY_FILE_SIZE
		|| cluster_relmap_authority_classify((const char *)copy->bytes, copy->length)
			   != CLUSTER_RELMAP_AUTHORITY_VALID)
		return false;
	memcpy(&hdr, copy->bytes, sizeof(hdr));
	if (hdr.version != 1 || hdr.committed_generation == 0 || hdr.pending_generation != 0
		|| hdr.dbid != expected->dbid || hdr.shared_map != (uint8)expected->shared
		|| hdr.pad0 != 0 || hdr.pad1 != 0 || hdr.image_size != sizeof(RelMapFile))
		return false;
	/* Encoding validates the native image, but must not silently discard
	 * nonzero bytes beyond that image in the original committed slot. */
	for (size_t i = sizeof(RelMapFile); i < CLUSTER_RELMAP_IMAGE_MAX; i++)
		if (copy->bytes[COMMITTED_SLOT_OFFSET + i] != 0)
			return false;
	memset(&image, 0, sizeof(image));
	image.identity = *expected;
	image.committed_generation = hdr.committed_generation;
	memcpy(&image.committed, copy->bytes + COMMITTED_SLOT_OFFSET, sizeof(RelMapFile));
	return cluster_relmap_v2_encode(&image, bytes, CLUSTER_RELMAP_V2_FILE_SIZE)
		   == CLUSTER_RELMAP_V2_VALID;
}

bool
cluster_relmap_authority_v2_convert_clean(const ClusterRelmapV2Namespace *expected)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	RelmapV2Copy final[2];
	ClusterRelmapV2View view;
	unsigned char bytes[2][CLUSTER_RELMAP_V2_FILE_SIZE];
	bool ok = false;

	if (!enableFsync || !cluster_relmap_authority_x_held())
		return false;
	if (!relmap_v2_open_dirs(expected, &dirs))
		goto done;
	if (!relmap_v2_read_copy(dirs.map, 0, &copies[0])
		|| !relmap_v2_read_copy(dirs.map, 1, &copies[1]) || !relmap_v2_dirs_current(&dirs)
		|| !relmap_v2_copies_current(dirs.map, copies)
		|| !relmap_v2_conversion_image(&copies[0], expected, bytes[0])
		|| !relmap_v2_conversion_image(&copies[1], expected, bytes[1])
		|| memcmp(bytes[0], bytes[1], sizeof(bytes[0])) != 0)
		goto done;
	/* The sole mixed retry cut is v1 primary / v2 backup with the exact same
	 * clean committed image. Two v1 inputs must agree even in inactive bytes. */
	if (copies[1].length == CLUSTER_RELMAP_AUTHORITY_FILE_SIZE
		&& (copies[0].length != CLUSTER_RELMAP_AUTHORITY_FILE_SIZE
			|| memcmp(copies[0].bytes, copies[1].bytes, copies[0].length) != 0))
		goto done;
	if (!cluster_relmap_authority_x_held())
		goto done;
	/* Frozen conversion order differs from ordinary v2 stage/publish: sync
	 * backup first, retaining the v1 primary until its v2 copy is durable.
	 * Already-v2 retries also sync both copies; byte equality is not a receipt. */
	if (!relmap_v2_install(&dirs, 1, bytes[0], CLUSTER_RELMAP_V2_FILE_SIZE, copies, NULL)
		|| !relmap_v2_install(&dirs, 0, bytes[0], CLUSTER_RELMAP_V2_FILE_SIZE, copies, NULL))
		goto done;
	ok = relmap_v2_load(&dirs, expected, final, &view) == CLUSTER_RELMAP_V2_PAIR_VALID
		 && relmap_v2_same_inode(&final[0].stat, &copies[0].stat)
		 && relmap_v2_same_inode(&final[1].stat, &copies[1].stat)
		 && memcmp(final[0].bytes, bytes[0], sizeof(bytes[0])) == 0
		 && memcmp(final[1].bytes, bytes[0], sizeof(bytes[0])) == 0
		 && cluster_relmap_authority_x_held();
done:
	if (!relmap_v2_close_dirs(&dirs))
		ok = false;
	return ok;
}

static bool
relmap_write_pending(const ClusterRelmapV2Namespace *expected,
	uint64 generation, const ClusterRelmapV2Owner *owner, const RelMapFile *pending,
	ClusterRelmapRetentionDirectory *retention, LWLock *retention_lock,
	const ClusterRecoveryFileIdentityV2 *managed)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	ClusterRelmapV2Image image;
	ClusterRelmapRetentionKey key = { 0 };
	ClusterRelmapRetentionResult retained;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	ClusterRecoveryFileIdentityV2 bound;
	RelmapManagedWriteGuard guard = {managed, bytes, NULL};
	bool ok = false;

	/* No I/O can turn a disabled sync policy into durable stage permission. */
	if (!enableFsync || owner == NULL || pending == NULL || retention == NULL
		|| retention_lock == NULL || LWLockHeldByMe(retention_lock)
		|| !cluster_relmap_authority_x_held()
		|| (managed != NULL && !LWLockHeldByMe(RelationMappingLock)))
		return false;
	if (managed != NULL)
		bound = *managed;
	if (!relmap_v2_open_dirs(expected, &dirs))
		goto done;
	if ((managed ? relmap_managed_load(&dirs, &bound, copies, &view)
		: relmap_v2_load(&dirs, expected, copies, &view)) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| view.has_pending || view.committed_generation == PG_UINT64_MAX
		|| generation != view.committed_generation + 1)
		goto done;
	memset(&image, 0, sizeof(image));
	image.identity = *expected;
	image.committed_generation = view.committed_generation;
	image.committed = view.committed;
	image.pending_generation = generation;
	image.pending_owner = *owner;
	image.pending = *pending;
	if (managed ? !cluster_relmap_file_encode_v2(&bound, &image, bytes, sizeof(bytes))
		: cluster_relmap_v2_encode(&image, bytes, CLUSTER_RELMAP_V2_FILE_SIZE) != CLUSTER_RELMAP_V2_VALID)
		goto done;
	/* Bind the pin to the bytes being installed, never to a caller-supplied
	 * "retained" boolean. Preparation/cancellation may race the read-only
	 * preflight, so check and mark under the same lock immediately before the
	 * first possible pending write. No I/O or other lock runs under it. */
	key.identity = image.identity;
	key.generation = image.pending_generation;
	key.origin = image.pending_owner.node;
	key.top_full_xid = image.pending_owner.top_full_xid;
	key.membership_epoch = image.pending_owner.membership_epoch;
	key.admitted_incarnation = image.pending_owner.admitted_incarnation;
	key.boot_incarnation = image.pending_owner.boot_incarnation;
	if (!relmap_managed_write_current(managed ? &guard : NULL))
		goto done;
	LWLockAcquire(retention_lock, LW_EXCLUSIVE);
	retained = cluster_relmap_retention_stage_start(retention, &key, image.pending_owner.wal_end);
	LWLockRelease(retention_lock);
	if (retained != CLUSTER_RELMAP_RETENTION_OK)
		goto done;
	/* Every later failure keeps may_be_staged, including a failed first write
	 * or directory close. Ordinary ERROR cleanup must not cancel this pin. */
	ok = managed ? relmap_managed_store_pair(&dirs, &bound, &guard, copies)
		: relmap_v2_store_pair(&dirs, expected, bytes, copies);
done:
	if (!relmap_v2_close_dirs(&dirs))
		ok = false;
	return ok && relmap_managed_write_current(managed ? &guard : NULL);
}

bool
cluster_relmap_authority_v2_write_pending(const ClusterRelmapV2Namespace *expected,
	uint64 generation, const ClusterRelmapV2Owner *owner, const RelMapFile *pending,
	ClusterRelmapRetentionDirectory *retention, LWLock *retention_lock)
{
	return relmap_write_pending(expected, generation, owner, pending, retention, retention_lock, NULL);
}

bool
cluster_relmap_authority_managed_write_pending_v2(const ClusterRecoveryFileIdentityV2 *identity,
	uint64 generation, const ClusterRelmapV2Owner *owner, const RelMapFile *pending,
	ClusterRelmapRetentionDirectory *retention, LWLock *retention_lock)
{
	ClusterRelmapV2Namespace ns;
	if (identity == NULL)
		return false;
	ns = (ClusterRelmapV2Namespace) {identity->system_identifier, identity->database_incarnation,
		identity->database_oid, identity->database_oid == InvalidOid};
	return relmap_write_pending(&ns, generation, owner, pending, retention, retention_lock, identity);
}

bool
cluster_relmap_authority_v2_write_recovery_pending(const ClusterRelmapV2Image *image,
	ClusterRelmapRecoveryPins *pins)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	unsigned char bytes[CLUSTER_RELMAP_V2_FILE_SIZE];
	bool ok = false;
	if (!enableFsync || !cluster_relmap_authority_x_held()
		|| !cluster_relmap_recovery_stage_start(pins, image))
		return false;
	if (!relmap_v2_open_dirs(&image->identity, &dirs)) goto done;
	if (relmap_v2_load(&dirs, &image->identity, copies, &view) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| view.has_pending || view.committed_generation != image->committed_generation
		|| memcmp(&view.committed, &image->committed, sizeof(view.committed)) != 0
		|| cluster_relmap_v2_encode(image, bytes, sizeof(bytes)) != CLUSTER_RELMAP_V2_VALID
		|| !cluster_relmap_authority_x_held() || !cluster_relmap_recovery_check(pins, image))
		goto done;
	/* Custody was latched for the complete original batch before pass-1.
	 * Recheck immediately before the SAME real pair writer; never call the
	 * ordinary COMPLETE stage_start or convert BUILDING into a directory. */
	ok = relmap_v2_store_pair(&dirs, &image->identity, bytes, copies)
		&& cluster_relmap_recovery_check(pins, image);
done:
	if (!relmap_v2_close_dirs(&dirs)) ok = false;
	return ok && cluster_relmap_recovery_stage_finish(pins, image);
}

bool
cluster_relmap_authority_managed_replay_v2(const ClusterRecoveryFileIdentityV2 *identity,
	const ClusterRelmapV2Image *image, const ClusterWalSourceRef *source,
	XLogReaderState *reader, ClusterRelmapRecoveryPins *pins)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	ClusterRecoveryFileIdentityV2 bound;
	RelmapManagedReplayGuard replay;
	unsigned char bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	RelmapManagedWriteGuard guard = {identity, bytes, &replay};
	bool ok = false;

	if (identity == NULL || image == NULL || source == NULL || reader == NULL
		|| reader->record == NULL || !enableFsync || !cluster_relmap_authority_x_held()
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE))
		return false;
	bound = *identity;
	replay.source = source;
	replay.saved_source = *source;
	replay.reader = reader;
	replay.header = reader->record->header;
	replay.read_rec_ptr = reader->ReadRecPtr;
	replay.top_xid = XLogRecGetTopXid(reader);
	replay.pins = pins;
	replay.image = *image;
	/* Consume only the original entry. A false/ERROR after this point cannot
	 * be retried even when no file changed, nor turned into an ordinary pin. */
	if (!cluster_relmap_recovery_stage_start(pins, &replay.image)
		|| !cluster_relmap_file_encode_v2(&bound, &replay.image, bytes, sizeof(bytes))
		|| !relmap_managed_write_current(&guard))
		return false;
	if (!relmap_v2_open_dirs(&replay.image.identity, &dirs)) goto done;
	if (relmap_managed_load(&dirs, &bound, copies, &view) != CLUSTER_RELMAP_V2_PAIR_VALID
		|| !view.pending_complete || view.has_pending
		|| view.committed_generation != replay.image.committed_generation
		|| memcmp(&view.committed, &replay.image.committed, sizeof(view.committed)) != 0
		|| !relmap_managed_write_current(&guard))
		goto done;
	ok = relmap_managed_store_pair(&dirs, &bound, &guard, copies);
done:
	if (!relmap_v2_close_dirs(&dirs)) ok = false;
	return ok && relmap_managed_write_current(&guard)
		&& cluster_relmap_recovery_stage_finish(pins, &replay.image);
}

static ClusterRelmapV2ClearResult
relmap_v2_finish(const ClusterRelmapV2Image *staged, bool publish,
	const ClusterRecoveryFileIdentityV2 *managed)
{
	RelmapV2Directory dirs;
	RelmapV2Copy copies[2];
	ClusterRelmapV2View view;
	ClusterRelmapV2Image clean;
	unsigned char staged_bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	unsigned char original_bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	unsigned char final_bytes[CLUSTER_RELMAP_FILE_SIZE_V2];
	ClusterRecoveryFileIdentityV2 bound;
	RelmapManagedWriteGuard guard = {managed, final_bytes, NULL};
	size_t length = managed ? CLUSTER_RELMAP_FILE_SIZE_V2 : CLUSTER_RELMAP_V2_FILE_SIZE;
	bool ok = false;

	if (!enableFsync || staged == NULL || staged->pending_generation == 0
		|| !cluster_relmap_authority_x_held()
		|| (managed != NULL && !LWLockHeldByMe(RelationMappingLock)))
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	if (managed != NULL)
		bound = *managed;
	if (managed ? !cluster_relmap_file_encode_v2(&bound, staged, staged_bytes, length)
		: cluster_relmap_v2_encode(staged, staged_bytes, length) != CLUSTER_RELMAP_V2_VALID)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	clean = *staged;
	clean.pending_generation = 0;
	memset(&clean.pending_owner, 0, sizeof(clean.pending_owner));
	memset(&clean.pending, 0, sizeof(clean.pending));
	if (managed ? !cluster_relmap_file_encode_v2(&bound, &clean, original_bytes, length)
		: cluster_relmap_v2_encode(&clean, original_bytes, length) != CLUSTER_RELMAP_V2_VALID)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	if (publish) {
		clean.committed_generation = staged->pending_generation;
		clean.committed = staged->pending;
	}
	if (managed ? !cluster_relmap_file_encode_v2(&bound, &clean, final_bytes, length)
		: cluster_relmap_v2_encode(&clean, final_bytes, length) != CLUSTER_RELMAP_V2_VALID)
		return CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
	if (!relmap_v2_open_dirs(&clean.identity, &dirs))
		goto done;
	if ((managed ? relmap_managed_load(&dirs, &bound, copies, &view)
		: relmap_v2_load(&dirs, &clean.identity, copies, &view)) != CLUSTER_RELMAP_V2_PAIR_VALID)
		goto done;
	for (int i = 0; i < 2; i++) {
		/* No other owner, old image, generation or pending payload may be cleared. */
		if (memcmp(copies[i].bytes, staged_bytes, length) != 0
			&& memcmp(copies[i].bytes, original_bytes, length) != 0
			&& memcmp(copies[i].bytes, final_bytes, length) != 0)
			goto done;
		/* A clean old pair is not evidence that a new map was staged. */
		if (!view.has_pending
			&& memcmp(copies[i].bytes, final_bytes, length) != 0)
			goto done;
	}
	/* Even a clean retry must establish sync and postread in this call. */
	ok = managed ? relmap_managed_store_pair(&dirs, &bound, &guard, copies)
		: relmap_v2_store_pair(&dirs, &clean.identity, final_bytes, copies);
done:
	if (!relmap_v2_close_dirs(&dirs))
		ok = false;
	return ok && relmap_managed_write_current(managed ? &guard : NULL)
		? CLUSTER_RELMAP_V2_CLEARED_POSTREAD : CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
}

ClusterRelmapV2ClearResult
cluster_relmap_authority_v2_publish(const ClusterRelmapV2Image *staged)
{
	return relmap_v2_finish(staged, true, NULL);
}

ClusterRelmapV2ClearResult
cluster_relmap_authority_v2_discard_pending(const ClusterRelmapV2Image *staged)
{
	return relmap_v2_finish(staged, false, NULL);
}

ClusterRelmapV2ClearResult
cluster_relmap_authority_managed_publish_v2(const ClusterRecoveryFileIdentityV2 *identity,
	const ClusterRelmapV2Image *staged)
{
	return identity ? relmap_v2_finish(staged, true, identity) : CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
}

ClusterRelmapV2ClearResult
cluster_relmap_authority_managed_discard_pending_v2(const ClusterRecoveryFileIdentityV2 *identity,
	const ClusterRelmapV2Image *staged)
{
	return identity ? relmap_v2_finish(staged, false, identity) : CLUSTER_RELMAP_V2_RETAINED_UNKNOWN;
}

/* Managed readers share the original authority path and serialization lock.
 * Registration belongs to the original control owner, not this file layer. */
static bool
relmap_managed_observe(const ClusterRecoveryFileIdentityV2 *identity,
					   ClusterRelmapFilePairV2 *output, bool checkpoint)
{
	RelmapV2Directory dirs;
	ClusterRelmapV2Namespace ns;
	ClusterRelmapFilePairV2 pair;
	ClusterRelmapV2Image checked;
	ClusterRecoveryFileIdentityV2 bound;
	uintptr_t a = (uintptr_t) identity, b = (uintptr_t) output;
	bool ok = false;

	if (identity == NULL || output == NULL
		|| (a <= b ? b - a < sizeof(*identity) : a - b < sizeof(*output))
		|| !LWLockHeldByMe(RelationMappingLock)
		|| (checkpoint && !enableFsync))
		return false;
	memcpy(&bound, identity, sizeof(bound));
	ns = (ClusterRelmapV2Namespace) {bound.system_identifier,
		bound.database_incarnation, bound.database_oid, bound.database_oid == InvalidOid};
	if (relmap_v2_open_dirs(&ns, &dirs))
		ok = (checkpoint ? cluster_relmap_file_pair_checkpoint_v2(dirs.map, &bound, &pair)
						 : cluster_relmap_file_pair_read_v2(dirs.map, &bound, &pair))
			&& relmap_v2_dirs_current(&dirs) && LWLockHeldByMe(RelationMappingLock)
			&& cluster_relmap_file_decode_v2(pair.bytes[0], sizeof(pair.bytes[0]), identity, &checked);
	if (!relmap_v2_close_dirs(&dirs))
		ok = false;
	if (ok)
		ok = LWLockHeldByMe(RelationMappingLock) && (!checkpoint || enableFsync)
			&& cluster_relmap_file_decode_v2(pair.bytes[0], sizeof(pair.bytes[0]), identity, &checked);
	if (ok)
		*output = pair;
	return ok;
}

bool
cluster_relmap_authority_managed_read_v2(const ClusterRecoveryFileIdentityV2 *identity,
									  ClusterRelmapFilePairV2 *output)
{
	return relmap_managed_observe(identity, output, false);
}

bool
cluster_relmap_authority_managed_checkpoint_v2(const ClusterRecoveryFileIdentityV2 *identity,
										ClusterRelmapFilePairV2 *output)
{
	return relmap_managed_observe(identity, output, true);
}

/* Original creator/replayer supplies the independent target registration and
 * file duty before entering under global X and MappingLock-X. */
static bool
relmap_managed_create(const ClusterRecoveryFileIdentityV2 *identity,
	const RelMapFile *committed, ClusterRelmapFilePairV2 *output, bool replay)
{
	RelmapV2Directory dirs;
	ClusterRecoveryFileIdentityV2 bound;
	ClusterRelmapV2Namespace ns;
	ClusterRelmapFilePairV2 pair;
	bool ok = false;
	uintptr_t a = (uintptr_t)identity, b = (uintptr_t)output, c = (uintptr_t)committed;

	if (!identity || !committed || !output || !enableFsync
		|| (a <= b ? b - a < sizeof(*identity) : a - b < sizeof(*output))
		|| (c <= b ? b - c < sizeof(*committed) : c - b < sizeof(*output))
		|| !cluster_relmap_authority_x_held()
		|| !LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE))
		return false;
	bound = *identity;
	ns = (ClusterRelmapV2Namespace){bound.system_identifier,
		bound.database_incarnation, bound.database_oid, bound.database_oid == InvalidOid};
	if (relmap_v2_open_dirs(&ns, &dirs))
		ok = (replay ? cluster_relmap_file_pair_replay_create_v2(dirs.map, &bound, committed, &pair)
			: cluster_relmap_file_pair_create_v2(dirs.map, &bound, committed, &pair))
			&& relmap_v2_dirs_current(&dirs);
	if (!relmap_v2_close_dirs(&dirs)) ok = false;
	if (ok) ok = !memcmp(identity, &bound, sizeof(bound)) && enableFsync
		&& cluster_relmap_authority_x_held()
		&& LWLockHeldByMeInMode(RelationMappingLock, LW_EXCLUSIVE);
	if (ok) *output = pair;
	return ok;
}

bool
cluster_relmap_authority_managed_create_v2(const ClusterRecoveryFileIdentityV2 *identity,
	const RelMapFile *committed, ClusterRelmapFilePairV2 *output)
{
	return relmap_managed_create(identity, committed, output, false);
}

bool
cluster_relmap_authority_managed_replay_create_v2(const ClusterRecoveryFileIdentityV2 *identity,
	const RelMapFile *committed, ClusterRelmapFilePairV2 *output)
{
	return relmap_managed_create(identity, committed, output, true);
}

/*-------------------------------------------------------------------------
 *
 * cluster_shared_fs_sharedfs.c
 *	  Shared-filesystem cluster_shared_fs backend (Stage 4.5a, id 3
 *	  CLUSTER_FS).
 *
 *	  The first cluster_shared_fs backend that stores relation files on
 *	  storage genuinely SHARED across nodes.  It mirrors the local
 *	  backend's 13-callback shape but resolves every relation path under
 *	  a single configured root, cluster.shared_data_dir, instead of each
 *	  node's own PGDATA:
 *
 *	    local backend:   relpathperm(rlocator)            (per-node PGDATA)
 *	    sharedfs:        <shared_data_dir>/<relpathperm>  (one shared tree)
 *
 *	  Because the path is owner-agnostic, any node that resolves the same
 *	  (spcOid, dbOid, relNumber, forknum) lands on the SAME file.  Two
 *	  nodes running the same DDL therefore agree on the relfilenode and
 *	  write the same shared file -- which is what lets spec-4.5 k-way
 *	  merged recovery honestly apply a crashed peer's SHARED-storage page
 *	  (spec-3.18 V-2 / spec-4.5 A-closure described why local/stub could
 *	  not: their pages are per-node).
 *
 *	  Non-properties (AD-004, like the local backend): this is a
 *	  passthrough over PG's fd.c VFD layer on a shared mount.  No SCSI-3
 *	  PR, no fence, no 1GB segment splitting, no stripe, no
 *	  redundancy -- the shared filesystem / block layer (GFS2, OCFS2,
 *	  multi-attach + cluster FS, NVMe-oF) provides the cross-node
 *	  coherence.  pgrac does not self-build a volume manager.
 *	  Relation forks honor debug_io_direct=data through PG's VFD layer;
 *	  this bypasses data caching but does not replace the fsync barrier.
 *
 *	  Production deployment additionally needs cross-node agreement on the
 *	  relfilenode <-> table mapping (feature #11 catalog coordination),
 *	  which spec-4.5a explicitly scopes out: the spec-4.5a harness relies
 *	  on the same-DDL same-relfile coincidence (asserted by t/248 L0
 *	  pg_relation_filepath preflight), not on #11.
 *
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/backend/cluster/storage/cluster_shared_fs_sharedfs.c
 *
 * NOTES
 *	  This is a pgrac-original file (no derivation from PostgreSQL).
 *	  The cluster_shared_fs_sharedfs_* symbols are available only when
 *	  configured with --enable-cluster (USE_PGRAC_CLUSTER defined).
 *
 *	  Spec: spec-4.5a-shared-storage-data-backend.md (FROZEN v1.0, D1)
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#if defined(__linux__)
#include <sys/vfs.h>
#elif defined(__APPLE__)
#include <sys/mount.h>
#endif
#include <unistd.h>

#include "common/file_perm.h"
#include "common/relpath.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/block.h"
#include "storage/fd.h"
#include "storage/sync.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#include "cluster/cluster_conf.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_inject.h"
#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_ko.h"
#include "cluster/cluster_page_wal.h"
#endif
#include "cluster/cluster_space_identity.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/storage/cluster_shared_fs.h"


#ifdef USE_PGRAC_CLUSTER

static const ClusterSharedFsCaps cluster_shared_fs_sharedfs_caps = {
	.supports_odirect = PG_O_DIRECT != 0 && BLCKSZ % PG_IO_ALIGN_SIZE == 0,
	/* The backend aligns unaligned callers internally. */
	.required_io_alignment = 0,
	.supports_scsi3_pr = false,
	.durability_class = CLUSTER_DURABILITY_BUFFERED,
	.max_nodes = CLUSTER_MAX_NODES,
};

#define CLUSTER_SHAREDFS_EOF_RECHECK_ATTEMPTS 100
#define CLUSTER_SHAREDFS_EOF_RECHECK_US 1000L

/*
 * Per-fork open-file state.  Identical shape to the local backend's
 * handle: the only difference between the two backends is which path
 * relpath() resolves to, so the in-memory state is the same.  Lives in
 * TopMemoryContext to survive the smgr open-at-first-touch /
 * close-at-release pattern.
 */
struct ClusterSharedFsHandle {
	RelFileLocator rlocator;
	ForkNumber forknum;
	File vfd;
	bool opened;
};

/* PG keeps this startup-only flag with the VFD, including eviction/reopen.
 * Unsupported direct I/O is an error, never a buffered fallback. */
static int
cluster_shared_fs_sharedfs_open_flags(void)
{
	int flags = O_RDWR | PG_BINARY;

	if (io_direct_flags & IO_DIRECT_DATA) {
		if (!cluster_shared_fs_sharedfs_caps.supports_odirect)
			ereport(
				ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cluster_fs direct I/O is not supported with this platform or block size"),
				 errhint("Use a platform and block size supported by debug_io_direct=data.")));
		flags |= PG_O_DIRECT;
	}
	return flags;
}


/*
 * cluster_shared_fs_sharedfs_relpath -- relation path under the shared
 *	root.  Unlike the local backend (relpathperm = relative to each
 *	node's PGDATA cwd), this prepends the configured shared_data_dir so
 *	every node resolves to the same shared file.
 *
 *	FATAL-free guard: shared_data_dir must be a non-empty absolute path.
 *	cluster.shared_data_dir is PGC_POSTMASTER and cross-checked at
 *	startup (cluster_shared_fs_init), so an empty value here means the
 *	backend was activated without its required configuration; report a
 *	clear ERROR rather than silently writing under a relative cwd.
 */
static char *
cluster_shared_fs_sharedfs_relpath(RelFileLocator rlocator, ForkNumber forknum)
{
	char *rel;
	char *full;

	if (cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] == '\0')
		ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
						errmsg("cluster.shared_data_dir must be set when "
							   "cluster.shared_storage_backend=cluster_fs"),
						errhint("Set cluster.shared_data_dir to an absolute path on the "
								"shared mount that every node points at.")));

	rel = relpathperm(rlocator, forknum); /* base/<db>/<relfile> */
	full = psprintf("%s/%s", cluster_shared_data_dir, rel);
	pfree(rel);
	return full; /* <root>/base/<db>/<relfile> */
}


/*
 * cluster_shared_fs_sharedfs_ensure_parent -- mkdir -p the directory
 *	holding `path`.
 *
 *	The local backend relies on PG's TablespaceCreateDbspace having
 *	already created base/<db> under PGDATA.  Under the shared root those
 *	directories do not exist yet, so create() must materialise the parent
 *	tree (<root>/base, <root>/base/<db>) before opening the file.  The
 *	root itself is the user's responsibility (and is validated, with its
 *	cross-node sentinel, at startup).
 */
static void
cluster_shared_fs_sharedfs_ensure_parent(const char *path)
{
	char *dir = pstrdup(path);
	char *slash = strrchr(dir, '/');

	if (slash != NULL && slash != dir) {
		*slash = '\0';
		/* pg_mkdir_p creates every missing component; EEXIST is fine. */
		if (pg_mkdir_p(dir, pg_dir_create_mode) != 0 && errno != EEXIST)
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("cluster_shared_fs.shared_fs: could not create parent "
								   "directory \"%s\": %m",
								   dir)));
	}
	pfree(dir);
}


static bool
cluster_shared_fs_sharedfs_exists(RelFileLocator rlocator, ForkNumber forknum)
{
	char *path;
	struct stat st;
	bool result;

	path = cluster_shared_fs_sharedfs_relpath(rlocator, forknum);

	/*
	 * Distinguish ENOENT ("file does not exist") from other stat()
	 * failures (EACCES, EIO, ENOTDIR).  Mirrors the local backend's
	 * spec-1.7.2 F3 fix: treating every failure as "missing" would hide
	 * a permission/IO error as a vanished relation.
	 */
	if (stat(path, &st) == 0)
		result = true;
	else if (errno == ENOENT)
		result = false;
	else {
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("cluster_shared_fs.shared_fs: could not stat file \"%s\": %m", path),
						errhint("Check shared-filesystem permissions and health.")));
		result = false; /* unreachable */
	}

	pfree(path);
	return result;
}


static void
cluster_shared_fs_sharedfs_open_existing(RelFileLocator rlocator, ForkNumber forknum,
										 ClusterSharedFsHandle **out_handle)
{
	ClusterSharedFsHandle *handle;
	char *path;
	File vfd;
	MemoryContext oldcxt;

	CLUSTER_INJECTION_POINT("cluster-shared-fs-sharedfs-open");

	path = cluster_shared_fs_sharedfs_relpath(rlocator, forknum);

	vfd = PathNameOpenFile(path, cluster_shared_fs_sharedfs_open_flags());
	if (vfd < 0)
		ereport(
			ERROR,
			(errcode_for_file_access(),
			 errmsg("cluster_shared_fs.shared_fs: could not open existing file \"%s\": %m", path)));

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	handle = (ClusterSharedFsHandle *)palloc0(sizeof(ClusterSharedFsHandle));
	MemoryContextSwitchTo(oldcxt);

	handle->rlocator = rlocator;
	handle->forknum = forknum;
	handle->vfd = vfd;
	handle->opened = true;

	*out_handle = handle;

	pfree(path);
}


static void
cluster_shared_fs_sharedfs_create(RelFileLocator rlocator, ForkNumber forknum, bool isRedo,
								  ClusterSharedFsHandle **out_handle)
{
	ClusterSharedFsHandle *handle;
	char *path;
	File vfd;
	MemoryContext oldcxt;

	CLUSTER_INJECTION_POINT("cluster-shared-fs-sharedfs-open");

	path = cluster_shared_fs_sharedfs_relpath(rlocator, forknum);

	/* The shared root has no pre-created base/<db>; materialise it. */
	cluster_shared_fs_sharedfs_ensure_parent(path);

	/*
	 * Owner-agnostic create (spec-4.5a §3.1).  Unlike md.c mdcreate's
	 * O_EXCL (a per-node data dir, where an existing file can only be a
	 * stale crashed CREATE), the shared root is written by EVERY
	 * participant: a peer that ran the same DDL has legitimately created
	 * this relfilenode file already, and its blocks ARE the shared
	 * relation.  Adopting the existing file is the point of a shared-data
	 * backend; per-relation creation ownership needs the cluster catalog
	 * protocol (feature #11), not file-level O_EXCL.  isRedo keeps the
	 * same open-existing behaviour.  With the single shared catalog, however,
	 * each new relation has one creator: an existing main fork is a candidate
	 * collision, never evidence that this CREATE owns the file.  Preserve
	 * auxiliary-fork creation and the legacy per-node-catalog profile.
	 */
	vfd = PathNameOpenFile(path, cluster_shared_fs_sharedfs_open_flags() | O_CREAT | O_EXCL);
	if (vfd < 0 && errno == EEXIST
		&& (isRedo || !cluster_shared_catalog || forknum != MAIN_FORKNUM)) {
		vfd = PathNameOpenFile(path, cluster_shared_fs_sharedfs_open_flags());
		if (vfd >= 0 && !isRedo)
			elog(DEBUG1, "cluster_shared_fs.shared_fs: adopting existing shared file \"%s\"", path);
	}
	if (vfd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("cluster_shared_fs.shared_fs: could not create file \"%s\": %m", path)));

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	handle = (ClusterSharedFsHandle *)palloc0(sizeof(ClusterSharedFsHandle));
	MemoryContextSwitchTo(oldcxt);

	handle->rlocator = rlocator;
	handle->forknum = forknum;
	handle->vfd = vfd;
	handle->opened = true;

	*out_handle = handle;

	pfree(path);
}


static void
cluster_shared_fs_sharedfs_close(ClusterSharedFsHandle *handle)
{
	if (handle == NULL)
		return;
	if (handle->opened) {
		FileClose(handle->vfd);
		handle->opened = false;
	}
	pfree(handle);
}


static int
cluster_shared_fs_sharedfs_read(ClusterSharedFsHandle *handle, BlockNumber blocknum, char *buf)
{
	off_t offset;
	int nbytes;
	PGIOAlignedBlock bounce;
	char *buffer = buf;

	Assert(handle != NULL && handle->opened);

	if ((io_direct_flags & IO_DIRECT_DATA) && (uintptr_t)buf % PG_IO_ALIGN_SIZE != 0)
		buffer = bounce.data;
	offset = (off_t)blocknum * BLCKSZ;
	nbytes = FileRead(handle->vfd, buffer, BLCKSZ, offset, WAIT_EVENT_DATA_FILE_READ);

	if (nbytes < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("cluster_shared_fs.shared_fs: could not read block %u: %m", blocknum)));

	if (nbytes != BLCKSZ)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("cluster_shared_fs.shared_fs: short read of block %u (got %d, expected %d)",
						blocknum, nbytes, BLCKSZ)));
	/* A partial/error read must not publish the bounce buffer to the caller. */
	if (buffer != buf)
		memcpy(buf, buffer, BLCKSZ);
	return nbytes;
}


static int
cluster_shared_fs_sharedfs_write(ClusterSharedFsHandle *handle, BlockNumber blocknum,
								 const char *buf)
{
	off_t offset;
	int nbytes;
	PGIOAlignedBlock bounce;
	const char *buffer = buf;

	Assert(handle != NULL && handle->opened);

	if ((io_direct_flags & IO_DIRECT_DATA) && (uintptr_t)buf % PG_IO_ALIGN_SIZE != 0) {
		memcpy(bounce.data, buf, BLCKSZ);
		buffer = bounce.data;
	}
	offset = (off_t)blocknum * BLCKSZ;
	nbytes = FileWrite(handle->vfd, buffer, BLCKSZ, offset, WAIT_EVENT_DATA_FILE_WRITE);

	if (nbytes < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("cluster_shared_fs.shared_fs: could not write block %u: %m", blocknum)));

	if (nbytes != BLCKSZ)
		ereport(
			ERROR,
			(errcode(ERRCODE_DISK_FULL),
			 errmsg("cluster_shared_fs.shared_fs: short write of block %u (wrote %d, expected %d)",
					blocknum, nbytes, BLCKSZ)));
	return nbytes;
}


static void
cluster_shared_fs_sharedfs_extend(ClusterSharedFsHandle *handle, BlockNumber blocknum)
{
	/* Zero-fill the new tail block; mirrors mdextend(). */
	PGIOAlignedBlock zerobuf;

	memset(zerobuf.data, 0, BLCKSZ);
	cluster_shared_fs_sharedfs_write(handle, blocknum, zerobuf.data);
}

bool
cluster_shared_fs_sharedfs_preserve_extension_v3(ClusterSharedFsHandle *handle, BlockNumber block)
{
	if (handle == NULL || !handle->opened || handle->forknum != MAIN_FORKNUM
		|| !cluster_ko_extend_recovery_target_v3(handle->rlocator, handle->forknum, block))
		return false;
#if defined(__linux__)
	{
		int fd;
		int result;
		int saved_errno;

		/* Native mode zero allocates only absent storage and grows EOF
		 * atomically; it never zeroes existing bytes or shrinks a later tail.
		 * FileFallocate cannot be used: its FileZero fallback overwrites data. */
		do {
			CHECK_FOR_INTERRUPTS();
			fd = FileGetRawDesc(handle->vfd);
			if (fd < 0)
				ereport(ERROR, (errcode_for_file_access(),
								errmsg("could not open abandoned extension file: %m")));
			pgstat_report_wait_start(WAIT_EVENT_DATA_FILE_EXTEND);
			result = fallocate(fd, 0, (off_t)block * BLCKSZ, BLCKSZ);
			saved_errno = errno;
			pgstat_report_wait_end();
			errno = saved_errno;
		} while (result < 0 && errno == EINTR);
		if (result < 0)
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("could not finish abandoned extension block %u: %m", block)));
		return true;
	}
#else
	return false;
#endif
}


static BlockNumber
cluster_shared_fs_sharedfs_nblocks(ClusterSharedFsHandle *handle)
{
	off_t size = -1;
	int recheck;

	Assert(handle != NULL && handle->opened);

	/*
	 * An extending 8 KiB pwrite can make the first 4 KiB page visible in
	 * i_size before the syscall publishes the second page.  A concurrent
	 * nblocks reader must not turn that in-flight, pre-return state into a
	 * cluster-wide corruption verdict.  Re-sample for one short fixed budget;
	 * aligned observations remain the only values ever returned.
	 */
	for (recheck = 0; recheck < CLUSTER_SHAREDFS_EOF_RECHECK_ATTEMPTS; recheck++) {
		size = FileSize(handle->vfd);
		if (size < 0)
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("cluster_shared_fs.shared_fs: could not stat file: %m")));
		if (size % BLCKSZ == 0)
			return (BlockNumber)(size / BLCKSZ);
		if (recheck + 1 < CLUSTER_SHAREDFS_EOF_RECHECK_ATTEMPTS)
			pg_usleep(CLUSTER_SHAREDFS_EOF_RECHECK_US);
	}

	/*
	 * File size MUST be a whole multiple of BLCKSZ; a partial tail block
	 * that persists across the bounded concurrent-extend recheck is storage
	 * corruption (post-crash truncated tail, misalignment) and is reported
	 * rather than silently truncated by integer division.  Mirrors the local
	 * backend's Sprint A hardening after excluding the live-write window.
	 */
	ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
					errmsg("cluster_shared_fs.shared_fs: relation file size " INT64_FORMAT
						   " is not a multiple of BLCKSZ %d",
						   (int64)size, BLCKSZ),
					errhint("This indicates shared-storage corruption (truncated tail / "
							"misalignment).  Restore from a known-good backup.")));
	return InvalidBlockNumber;
}


static void
cluster_shared_fs_sharedfs_truncate(ClusterSharedFsHandle *handle, BlockNumber nblocks)
{
	off_t newsize;

	Assert(handle != NULL && handle->opened);

	newsize = (off_t)nblocks * BLCKSZ;
	if (FileTruncate(handle->vfd, newsize, WAIT_EVENT_DATA_FILE_TRUNCATE) < 0)
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("cluster_shared_fs.shared_fs: could not truncate to %u blocks: %m",
							   nblocks)));
}


static void
cluster_shared_fs_sharedfs_immedsync(ClusterSharedFsHandle *handle)
{
	Assert(handle != NULL && handle->opened);

	if (FileSync(handle->vfd, WAIT_EVENT_DATA_FILE_IMMEDIATE_SYNC) < 0)
		ereport(data_sync_elevel(ERROR),
				(errcode_for_file_access(),
				 errmsg("cluster_shared_fs.shared_fs: could not fsync: %m")));
}


static void
cluster_shared_fs_sharedfs_unlink(RelFileLocator rlocator, ForkNumber forknum)
{
	char *path = cluster_shared_fs_sharedfs_relpath(rlocator, forknum);

	/* Auxiliary post-commit cleanup cannot abort. MAIN keeps the existing
	 * checkpointer failure contract; any retained fork excludes the locator. */
	if (unlink(path) < 0 && errno != ENOENT)
		ereport(forknum == MAIN_FORKNUM ? ERROR : WARNING,
				(errcode_for_file_access(),
				 errmsg("cluster_shared_fs.shared_fs: could not unlink \"%s\": %m", path)));

	pfree(path);
}

typedef struct SharedFsDropFork {
	int fd;
	const char *name;
	struct stat identity;
	bool removed;
} SharedFsDropFork;

static bool
sharedfs_drop_same_file(const struct stat *left, const struct stat *right)
{
	return left->st_dev == right->st_dev && left->st_ino == right->st_ino;
}

static bool
sharedfs_drop_space_matches(int fd, const ClusterSpaceIdentity *expected,
							const uint8 *expected_bytes, uint64 expected_token)
{
	PGIOAlignedBlock page;
	ClusterSpaceIdentity actual;
	uint8 bytes[CLUSTER_SPACE_IDENTITY_BYTES];
	uint64 token;
	ssize_t nread;

	do {
		nread = pread(fd, page.data, BLCKSZ, 0);
	} while (nread < 0 && errno == EINTR);
	return nread == BLCKSZ
		   && cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
												 &expected->key, &actual, &token)
		   && token == expected_token
		   && cluster_space_identity_encode(&actual, bytes, sizeof(bytes))
		   && memcmp(bytes, expected_bytes, sizeof(bytes)) == 0;
}

static bool
sharedfs_drop_name_absent(int directory, const char *name)
{
	struct stat current;

	return fstatat(directory, name, &current, AT_SYMLINK_NOFOLLOW) < 0 && errno == ENOENT;
}

bool
cluster_shared_fs_sharedfs_drop_aux_absent(RelFileLocator locator)
{
	for (ForkNumber f = MAIN_FORKNUM + 1; f < SPACE_FORKNUM; f++) {
		char *path = cluster_shared_fs_sharedfs_relpath(locator, f);
		bool absent = sharedfs_drop_name_absent(AT_FDCWD, path);

		pfree(path);
		if (!absent)
			return false;
	}
	return true;
}

static bool
sharedfs_drop_namespace_matches(int directory, const char *path, const struct stat *original,
								const SharedFsDropFork *forks, bool main_zero, bool two_page_space)
{
	struct stat current;
	ForkNumber fork;

	if (lstat(path, &current) != 0 || !S_ISDIR(current.st_mode)
		|| !sharedfs_drop_same_file(original, &current))
		return false;
	for (fork = 0; fork <= MAX_FORKNUM; fork++) {
		const SharedFsDropFork *f = &forks[fork];

		if (f->fd < 0 || f->removed) {
			if (!sharedfs_drop_name_absent(directory, f->name))
				return false;
			if (f->fd >= 0 && (fstat(f->fd, &current) != 0 || current.st_nlink != 0))
				return false;
		} else if (fstatat(directory, f->name, &current, AT_SYMLINK_NOFOLLOW) != 0
				   || !S_ISREG(current.st_mode) || current.st_nlink != 1
				   || !sharedfs_drop_same_file(&f->identity, &current)
				   || (main_zero && fork == MAIN_FORKNUM && current.st_size != 0)
				   || (two_page_space && fork == SPACE_FORKNUM && current.st_size != 2 * BLCKSZ))
			return false;
	}
	return true;
}

/* The original KO owner excludes other qualified writers throughout this
 * operation. Keep every original inode open and recheck its namespace; a
 * later ENOENT, replacement, or error is not this DROP's durability result.
 * Allocation precedes all descriptor acquisition. I/O failures return false
 * without ERROR, so the postcommit caller can preserve its holdoff counters.
 * This metadata operation does not change the data-fork O_DIRECT contract.
 * Author: SqlRush <sqlrush@gmail.com> */
bool
cluster_shared_fs_sharedfs_drop_durable(const ClusterSpaceIdentity *identity, uint64 mutation_token)
{
	SharedFsDropFork forks[MAX_FORKNUM + 1];
	char *paths[MAX_FORKNUM + 1];
	char *parent;
	char *separator;
	struct stat parent_identity;
	uint8 expected_bytes[CLUSTER_SPACE_IDENTITY_BYTES];
	int directory = -1;
	int saved_errno;
	bool durable = false;
	ForkNumber fork;

	if (!enableFsync || identity == NULL || mutation_token == 0
		|| identity->state != CLUSTER_SPACE_IDENTITY_TOMBSTONED
		|| !cluster_space_identity_encode(identity, expected_bytes, sizeof(expected_bytes))) {
		errno = EINVAL;
		return false;
	}
	memset(forks, 0, sizeof(forks));
	for (fork = 0; fork <= MAX_FORKNUM; fork++) {
		paths[fork] = cluster_shared_fs_sharedfs_relpath(identity->key.locator, fork);
		forks[fork].fd = -1;
		forks[fork].name = strrchr(paths[fork], '/') + 1;
	}
	parent = pstrdup(paths[MAIN_FORKNUM]);
	separator = strrchr(parent, '/');
	*separator = '\0';

	/* No creation/adoption, symlink final components, or blocking special files.
	 * The bounded raw descriptors are closed on every following exit. */
	directory = open(parent, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
	if (directory < 0 || fstat(directory, &parent_identity) != 0)
		goto done;
	for (fork = 0; fork <= MAX_FORKNUM; fork++) {
		SharedFsDropFork *f = &forks[fork];

		f->fd = openat(directory, f->name,
					   (fork == MAIN_FORKNUM ? O_RDWR : O_RDONLY) | O_NOFOLLOW | O_NONBLOCK
						   | PG_BINARY);
		if (f->fd < 0) {
			if (errno == ENOENT && fork != MAIN_FORKNUM && fork != SPACE_FORKNUM)
				continue;
			goto done;
		}
		if (fstat(f->fd, &f->identity) != 0 || !S_ISREG(f->identity.st_mode)
			|| f->identity.st_nlink != 1)
			goto done;
	}
	if (!sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, false, false)
		|| !sharedfs_drop_space_matches(forks[SPACE_FORKNUM].fd, identity, expected_bytes,
										mutation_token))
		goto done;
	if (ftruncate(forks[MAIN_FORKNUM].fd, 0) != 0 || pg_fsync(forks[MAIN_FORKNUM].fd) != 0)
		goto done;

	for (fork = 1; fork <= MAX_FORKNUM; fork++) {
		SharedFsDropFork *f = &forks[fork];

		if (!sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, true, false)
			|| !sharedfs_drop_space_matches(forks[SPACE_FORKNUM].fd, identity, expected_bytes,
											mutation_token))
			goto done;
		if (f->fd < 0)
			continue; /* absent before mutation, never an unlink success */
		if (unlinkat(directory, f->name, 0) != 0)
			goto done;
		f->removed = true;
	}
	if (pg_fsync(directory) != 0
		|| !sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, true, false)
		|| !sharedfs_drop_space_matches(forks[SPACE_FORKNUM].fd, identity, expected_bytes,
										mutation_token))
		goto done;
	durable = true;

done:
	saved_errno = errno != 0 ? errno : EIO;
	for (fork = 0; fork <= MAX_FORKNUM; fork++) {
		if (forks[fork].fd >= 0 && close(forks[fork].fd) != 0) {
			durable = false;
			saved_errno = errno;
		}
		pfree(paths[fork]);
	}
	if (directory >= 0 && close(directory) != 0) {
		durable = false;
		saved_errno = errno;
	}
	pfree(parent);
	errno = durable ? 0 : saved_errno;
	return durable;
}

/* The exclusive cold owner has qualified the exact tombstone. Sync MAIN and
 * its directory either side of SPACE unlink. While SPACE remains, keep its
 * descriptor and check the same two-page inode across both syncs. */
static bool
sharedfs_sync_drop(RelFileLocator locator, bool retain_space)
{
	SharedFsDropFork forks[MAX_FORKNUM + 1];
	char *paths[MAX_FORKNUM + 1];
	char *parent;
	struct stat parent_identity;
	int directory = -1;
	int saved_errno;
	bool synced = false;

	if (!enableFsync || !OidIsValid(locator.relNumber)) {
		errno = EINVAL;
		return false;
	}
	memset(forks, 0, sizeof(forks));
	for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		paths[fork] = cluster_shared_fs_sharedfs_relpath(locator, fork);
		forks[fork].fd = -1;
		forks[fork].name = strrchr(paths[fork], '/') + 1;
	}
	parent = pstrdup(paths[MAIN_FORKNUM]);
	*strrchr(parent, '/') = '\0';
	directory = open(parent, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
	if (directory < 0 || fstat(directory, &parent_identity) != 0)
		goto done;
	forks[MAIN_FORKNUM].fd
		= openat(directory, forks[MAIN_FORKNUM].name, O_RDWR | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
	if (forks[MAIN_FORKNUM].fd < 0
		|| fstat(forks[MAIN_FORKNUM].fd, &forks[MAIN_FORKNUM].identity) != 0)
		goto done;
	if (retain_space) {
		SharedFsDropFork *space = &forks[SPACE_FORKNUM];

		space->fd = openat(directory, space->name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
		if (space->fd < 0 || fstat(space->fd, &space->identity) != 0)
			goto done;
	}
	if (!sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, true, retain_space)
		|| pg_fsync(forks[MAIN_FORKNUM].fd) != 0
		|| !sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, true, retain_space)
		|| pg_fsync(directory) != 0
		|| !sharedfs_drop_namespace_matches(directory, parent, &parent_identity, forks, true, retain_space))
		goto done;
	synced = true;

done:
	saved_errno = errno != 0 ? errno : EIO;
	for (ForkNumber fork = MAIN_FORKNUM; fork <= MAX_FORKNUM; fork++) {
		if (forks[fork].fd >= 0 && close(forks[fork].fd) != 0) {
			synced = false;
			saved_errno = errno;
		}
		pfree(paths[fork]);
	}
	if (directory >= 0 && close(directory) != 0) {
		synced = false;
		saved_errno = errno;
	}
	pfree(parent);
	errno = synced ? 0 : saved_errno;
	return synced;
}

bool
cluster_shared_fs_sharedfs_sync_drop_data(RelFileLocator locator)
{
	return sharedfs_sync_drop(locator, true);
}

bool
cluster_shared_fs_sharedfs_sync_drop_result(RelFileLocator locator)
{
	return sharedfs_sync_drop(locator, false);
}

typedef struct SharedFsCreateDirectory {
	int fd;
	char *name;
	struct stat identity;
} SharedFsCreateDirectory;

static bool
sharedfs_create_namespace_matches(const SharedFsCreateDirectory *dirs, unsigned count,
								  const char *name, const struct stat *file)
{
	struct stat current;

	for (unsigned i = 0; i < count; i++) {
		int rc = i == 0 ? lstat(dirs[i].name, &current)
						: fstatat(dirs[i - 1].fd, dirs[i].name, &current, AT_SYMLINK_NOFOLLOW);

		if (rc != 0 || !S_ISDIR(current.st_mode)
			|| !sharedfs_drop_same_file(&dirs[i].identity, &current))
			return false;
	}
	return fstatat(dirs[count - 1].fd, name, &current, AT_SYMLINK_NOFOLLOW) == 0
		   && S_ISREG(current.st_mode) && current.st_nlink == 1
		   && sharedfs_drop_same_file(file, &current) && file->st_size == current.st_size;
}

/* mkdir-p can introduce ancestors as well as the final file. The original
 * cold owner excludes writers; sync its existing result leaf-to-root without
 * adopting a changed namespace. Allocate before opening any raw descriptors,
 * then use non-throwing I/O and close every descriptor on every exit. The
 * configured shared root is pre-existing deployment state; its parent is not
 * a directory created by relation redo. No bytes or directory entries change. */
bool
cluster_shared_fs_sharedfs_sync_create_result(RelFileLocator locator, ForkNumber forknum)
{
	SharedFsCreateDirectory *dirs;
	struct stat file_identity;
	char *relative, *root, *name, *next;
	unsigned count = 1, index = 1;
	Size root_length;
	int file = -1, saved_errno;
	bool synced = false;

	if (!enableFsync || !OidIsValid(locator.relNumber)
		|| (forknum != MAIN_FORKNUM && forknum != SPACE_FORKNUM) || cluster_shared_data_dir == NULL
		|| cluster_shared_data_dir[0] != '/') {
		errno = EINVAL;
		return false;
	}
	relative = relpathperm(locator, forknum);
	root = pstrdup(cluster_shared_data_dir);
	root_length = strlen(root);
	while (root_length > 1 && root[root_length - 1] == '/')
		root[--root_length] = '\0';
	for (name = relative; *name != '\0'; name++)
		if (*name == '/')
			count++;
	dirs = palloc0(sizeof(*dirs) * count);
	for (unsigned i = 0; i < count; i++)
		dirs[i].fd = -1;
	dirs[0].name = root;
	name = relative;
	while ((next = strchr(name, '/')) != NULL) {
		*next = '\0';
		dirs[index++].name = name;
		name = next + 1;
	}
	/* Native locator paths cannot climb out of, or alias, the shared root. */
	for (unsigned i = 1; i < count; i++)
		if (dirs[i].name[0] == '\0' || strcmp(dirs[i].name, ".") == 0
			|| strcmp(dirs[i].name, "..") == 0)
			goto done;
	if (name[0] == '\0')
		goto done;
	for (unsigned i = 0; i < count; i++) {
		dirs[i].fd = i == 0 ? open(root, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY)
							: openat(dirs[i - 1].fd, dirs[i].name,
									 O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
		if (dirs[i].fd < 0 || fstat(dirs[i].fd, &dirs[i].identity) != 0
			|| !S_ISDIR(dirs[i].identity.st_mode))
			goto done;
	}
	file = openat(dirs[count - 1].fd, name, O_RDWR | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
	if (file < 0 || fstat(file, &file_identity) != 0 || !S_ISREG(file_identity.st_mode)
		|| file_identity.st_nlink != 1
		|| !sharedfs_create_namespace_matches(dirs, count, name, &file_identity)
		|| pg_fsync(file) != 0
		|| !sharedfs_create_namespace_matches(dirs, count, name, &file_identity))
		goto done;
	for (unsigned i = count; i > 0; i--)
		if (pg_fsync(dirs[i - 1].fd) != 0
			|| !sharedfs_create_namespace_matches(dirs, count, name, &file_identity))
			goto done;
	synced = true;

done:
	saved_errno = errno != 0 ? errno : EIO;
	if (file >= 0 && close(file) != 0) {
		synced = false;
		saved_errno = errno;
	}
	for (unsigned i = count; i > 0; i--)
		if (dirs[i - 1].fd >= 0 && close(dirs[i - 1].fd) != 0) {
			synced = false;
			saved_errno = errno;
		}
	pfree(dirs);
	pfree(relative);
	pfree(root);
	errno = synced ? 0 : saved_errno;
	return synced;
}

/* Original checkpointer work owns these raw descriptors across ERROR cleanup.
 * No pointer into a transaction/checkpointer scratch context is retained. */
typedef struct SharedFsDropWorkFork {
	int fd;
	bool absent;
	bool removed;
	struct stat identity;
	char name[64];
} SharedFsDropWorkFork;

typedef struct SharedFsDropWorkState {
	bool initialized;
	bool directory_bound;
	bool truncated;
	bool main_synced;
	bool directory_synced;
	bool closing;
	bool durable;
	bool failed;
	int directory;
	uint32 forget_next;
	uint32 open_next;
	uint32 unlink_next;
	uint32 close_next;
	struct stat directory_identity;
	ClusterSpaceIdentity identity;
	uint64 token;
	uint8 identity_bytes[CLUSTER_SPACE_IDENTITY_BYTES];
	char parent[MAXPGPATH];
	SharedFsDropWorkFork forks[MAX_FORKNUM + 1];
} SharedFsDropWorkState;

Size
cluster_shared_fs_sharedfs_drop_work_size(void)
{
	return sizeof(SharedFsDropWorkState);
}

/* The original owner may dispose its descriptors after losing the execution
 * cut. Abandon never clears shared WAL/structure responsibility or completes
 * the work. An uncertain close must not later close a reused descriptor. */
void
cluster_shared_fs_sharedfs_drop_work_abandon(ClusterKoDropWorkV2 *work)
{
	SharedFsDropWorkState *state = cluster_ko_shared_drop_work_abandon_v2(work, sizeof(*state));
	int saved_errno = errno;

	if (state == NULL || !state->initialized)
		return;
	state->failed = true;
	for (ForkNumber fork = 0; fork <= MAX_FORKNUM; fork++) {
		int fd = state->forks[fork].fd;

		if (fd < 0)
			continue;
		state->forks[fork].fd = -1;
		(void)close(fd);
		ReleaseExternalFD();
	}
	if (state->directory >= 0) {
		int fd = state->directory;

		state->directory = -1;
		(void)close(fd);
		ReleaseExternalFD();
	}
	errno = saved_errno;
}

/* A known namespace/identity contradiction cannot be retried as new work. */
static bool
sharedfs_drop_work_invalid(SharedFsDropWorkState *state)
{
	state->failed = true;
	errno = ESTALE;
	return false;
}

/* Retained DROP requires unlink of an open inode, without NFS silly rename. */
static bool
sharedfs_drop_work_unlink_supported(int fd)
{
#if defined(__linux__) || defined(__APPLE__)
	struct statfs filesystem;

	if (fstatfs(fd, &filesystem) != 0)
		return false;
#ifdef __linux__
	if (filesystem.f_type != 0x6969) /* NFS_SUPER_MAGIC */
#else
	if (strcmp(filesystem.f_fstypename, "nfs") != 0)
#endif
		return true;
#else
	(void)fd;
#endif
	errno = ENOTSUP;
	return false;
}

static bool
sharedfs_drop_work_namespace(const ClusterKoDropWorkV2 *work, SharedFsDropWorkState *state)
{
	struct stat current;
	PGIOAlignedBlock page;
	ClusterSpaceIdentity actual;
	uint8 bytes[CLUSTER_SPACE_IDENTITY_BYTES];
	uint64 token;
	ssize_t nread;

	if (!cluster_ko_shared_drop_work_revalidate_v2(work) || lstat(state->parent, &current) != 0)
		return false;
	if (!S_ISDIR(current.st_mode) || !sharedfs_drop_same_file(&state->directory_identity, &current))
		return sharedfs_drop_work_invalid(state);
	if (!cluster_ko_shared_drop_work_revalidate_v2(work) || fstat(state->directory, &current) != 0)
		return false;
	if (!sharedfs_drop_same_file(&state->directory_identity, &current))
		return sharedfs_drop_work_invalid(state);
	for (ForkNumber fork = 0; fork <= MAX_FORKNUM; fork++) {
		SharedFsDropWorkFork *f = &state->forks[fork];
		int result;

		if (!cluster_ko_shared_drop_work_revalidate_v2(work))
			return false;
		result = fstatat(state->directory, f->name, &current, AT_SYMLINK_NOFOLLOW);
		if (f->absent || f->removed) {
			if (result == 0)
				return sharedfs_drop_work_invalid(state);
			if (errno != ENOENT)
				return false;
		} else if (result != 0) {
			if (errno != ENOENT)
				return false;
			/* A lost unlink result can be resolved only with the original
			 * still-open inode. A bare absent name or a renamed inode is
			 * not a successful deletion. MAIN must always remain present. */
			if (fork == MAIN_FORKNUM)
				return sharedfs_drop_work_invalid(state);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work) || fstat(f->fd, &current) != 0)
				return false;
			if (!sharedfs_drop_same_file(&f->identity, &current) || current.st_nlink != 0)
				return sharedfs_drop_work_invalid(state);
			f->removed = true;
		} else {
			if (!S_ISREG(current.st_mode) || current.st_nlink != 1
				|| !sharedfs_drop_same_file(&f->identity, &current)
				|| (fork == MAIN_FORKNUM && state->truncated && current.st_size != 0))
				return sharedfs_drop_work_invalid(state);
		}
		if (f->absent)
			continue;
		if (!cluster_ko_shared_drop_work_revalidate_v2(work) || fstat(f->fd, &current) != 0)
			return false;
		if (!sharedfs_drop_same_file(&f->identity, &current)
			|| current.st_nlink != (f->removed ? 0 : 1)
			|| (fork == MAIN_FORKNUM && state->truncated && current.st_size != 0))
			return sharedfs_drop_work_invalid(state);
	}
	if (!cluster_ko_shared_drop_work_revalidate_v2(work))
		return false;
	nread = pread(state->forks[SPACE_FORKNUM].fd, page.data, BLCKSZ, 0);
	if (nread < 0)
		return false; /* Including EINTR: the original owner supplies the next tick. */
	if (nread != BLCKSZ
		|| !cluster_space_identity_page_decode(page.data, BLCKSZ, SPACE_FORKNUM, 0,
											   &state->identity.key, &actual, &token)
		|| token != state->token || !cluster_space_identity_encode(&actual, bytes, sizeof(bytes))
		|| memcmp(bytes, state->identity_bytes, sizeof(bytes)) != 0)
		return sharedfs_drop_work_invalid(state);
	return true;
}

enum SharedFsDropTraceStep {
	SHAREDFS_DROP_TRACE_POLICY = 1, SHAREDFS_DROP_TRACE_FORGET,
	SHAREDFS_DROP_TRACE_DIRECTORY_OPEN, SHAREDFS_DROP_TRACE_DIRECTORY_BIND,
	SHAREDFS_DROP_TRACE_FORK_OPEN, SHAREDFS_DROP_TRACE_NAMESPACE,
	SHAREDFS_DROP_TRACE_MAIN_TRUNCATE, SHAREDFS_DROP_TRACE_MAIN_SYNC,
	SHAREDFS_DROP_TRACE_AUX_UNLINK, SHAREDFS_DROP_TRACE_DIRECTORY_SYNC,
	SHAREDFS_DROP_TRACE_CLOSE
};

static void
sharedfs_drop_work_note(ClusterKoDropWorkV2 *work, uint32 step, ForkNumber fork)
{
	cluster_ko_drop_work_note_v1(work, CLUSTER_KO_DROP_TRACE_PROVIDER, step, fork, false, 0);
}

static bool
sharedfs_drop_work_io_error(ClusterKoDropWorkV2 *work, uint32 step, ForkNumber fork)
{
	int error = errno;
	cluster_ko_drop_work_note_v1(work, CLUSTER_KO_DROP_TRACE_PROVIDER, step, fork, true, error);
	return false;
}

/* One bounded attempt on the original state. False never clears responsibility;
 * after all I/O and closes succeed, future attempts perform no pathname I/O. */
static bool
sharedfs_drop_work_attempt(ClusterKoDropWorkV2 *work, SharedFsDropWorkState *state)
{
	ClusterPageWalBindingV1 terminal;
	ClusterSpaceStructureChange change;
	uint8 wal[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
	uint8 identity_bytes[CLUSTER_SPACE_IDENTITY_BYTES];

	sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_POLICY, InvalidForkNumber);
	if (state == NULL || state->failed || !enableFsync
		|| !cluster_ko_shared_drop_work_read_v2(work, &terminal, wal, sizeof(wal))
		|| !cluster_space_structure_wal_decode(wal, sizeof(wal), &change)
		|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
		|| !RelFileLocatorEquals(change.identity.result.key.locator, terminal.identity.locator)
		|| change.identity.result.key.system_identifier != terminal.identity.system_identifier
		|| change.identity.result.key.database_incarnation
			   != terminal.source.claim.database_incarnation
		|| memcmp(change.identity.result.key.storage_uuid, terminal.identity.storage_uuid, 16) != 0
		|| memcmp(change.identity.result.incarnation, terminal.version.segment_incarnation, 16) != 0
		|| change.identity.result_token != terminal.version.mutation_token
		|| !cluster_space_identity_encode(&change.identity.result, identity_bytes,
										  sizeof(identity_bytes)))
		return false;
	if (!state->initialized) {
		for (ForkNumber fork = 0; fork <= MAX_FORKNUM; fork++) {
			char *path
				= cluster_shared_fs_sharedfs_relpath(change.identity.result.key.locator, fork);
			char *name = strrchr(path, '/');
			Size parent_bytes = name == NULL ? 0 : name - path;
			bool fits = name != NULL && parent_bytes > 0 && parent_bytes < sizeof(state->parent)
						&& strlen(name + 1) < sizeof(state->forks[fork].name);

			if (fits) {
				memcpy(state->parent, path, parent_bytes);
				state->parent[parent_bytes] = '\0';
				strcpy(state->forks[fork].name, name + 1);
			}
			pfree(path);
			if (!fits) {
				errno = ENAMETOOLONG;
				return false;
			}
			state->forks[fork].fd = -1;
		}
		state->directory = -1;
		state->forget_next = state->unlink_next = MAIN_FORKNUM + 1;
		state->identity = change.identity.result;
		state->token = change.identity.result_token;
		memcpy(state->identity_bytes, identity_bytes, sizeof(identity_bytes));
		state->initialized = true;
	} else if (state->token != change.identity.result_token
			   || memcmp(state->identity_bytes, identity_bytes, sizeof(identity_bytes)) != 0)
		return sharedfs_drop_work_invalid(state);
	if (state->durable)
		return true;

	/* Forget only auxiliary sync requests; MAIN is never queued for reclaim. */
	for (; state->forget_next <= MAX_FORKNUM; state->forget_next++) {
		FileTag tag;

		sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_FORGET, state->forget_next);
		memset(&tag, 0, sizeof(tag));
		tag.handler = SYNC_HANDLER_CLUSTER_SHARED;
		tag.rlocator = state->identity.key.locator;
		tag.forknum = state->forget_next;
		if (!cluster_ko_shared_drop_work_revalidate_v2(work)
			|| !RegisterSyncRequest(&tag, SYNC_FORGET_REQUEST, true))
			return false;
	}
	if (!state->closing) {
		if (state->directory < 0) {
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_DIRECTORY_OPEN, InvalidForkNumber);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work) || !AcquireExternalFD())
				return false;
			if (!cluster_ko_shared_drop_work_revalidate_v2(work)) {
				ReleaseExternalFD();
				return false;
			}
			state->directory = open(state->parent, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
			if (state->directory < 0) {
				int error = errno;
				cluster_ko_drop_work_note_v1(work, CLUSTER_KO_DROP_TRACE_PROVIDER,
					SHAREDFS_DROP_TRACE_DIRECTORY_OPEN, InvalidForkNumber, true, error);
				ReleaseExternalFD();
				return false;
			}
		}
		if (!state->directory_bound) {
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_DIRECTORY_BIND, InvalidForkNumber);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work)
				|| fstat(state->directory, &state->directory_identity) != 0)
				return false;
			if (!S_ISDIR(state->directory_identity.st_mode))
				return sharedfs_drop_work_invalid(state);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work))
				return false;
			if (!sharedfs_drop_work_unlink_supported(state->directory)) {
				if (errno == ENOTSUP)
					state->failed = true;
				return false;
			}
			state->directory_bound = true;
		}
		for (; state->open_next <= MAX_FORKNUM; state->open_next++) {
			SharedFsDropWorkFork *f = &state->forks[state->open_next];

			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_FORK_OPEN, state->open_next);
			if (f->fd < 0) {
				if (!cluster_ko_shared_drop_work_revalidate_v2(work) || !AcquireExternalFD())
					return false;
				if (!cluster_ko_shared_drop_work_revalidate_v2(work)) {
					ReleaseExternalFD();
					return false;
				}
				f->fd = openat(state->directory, f->name,
							   (state->open_next == MAIN_FORKNUM ? O_RDWR : O_RDONLY) | O_NOFOLLOW
								   | O_NONBLOCK | PG_BINARY);
				if (f->fd < 0) {
					int error = errno;

					cluster_ko_drop_work_note_v1(work, CLUSTER_KO_DROP_TRACE_PROVIDER,
						SHAREDFS_DROP_TRACE_FORK_OPEN, state->open_next, true, error);
					ReleaseExternalFD();
					if (error != ENOENT || state->open_next == MAIN_FORKNUM
						|| state->open_next == SPACE_FORKNUM) {
						errno = error;
						return false;
					}
					f->absent = true;
					continue;
				}
			}
			if (!cluster_ko_shared_drop_work_revalidate_v2(work) || fstat(f->fd, &f->identity) != 0)
				return false;
			if (!S_ISREG(f->identity.st_mode) || f->identity.st_nlink != 1)
				return sharedfs_drop_work_invalid(state);
		}
		sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_NAMESPACE, InvalidForkNumber);
		if (!sharedfs_drop_work_namespace(work, state))
			return false;
		if (!state->truncated) {
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_MAIN_TRUNCATE, MAIN_FORKNUM);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work))
				return false;
			if (ftruncate(state->forks[MAIN_FORKNUM].fd, 0) != 0)
				return sharedfs_drop_work_io_error(work, SHAREDFS_DROP_TRACE_MAIN_TRUNCATE,
					MAIN_FORKNUM);
			state->truncated = true;
		}
		if (!state->main_synced) {
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_MAIN_SYNC, MAIN_FORKNUM);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work))
				return false;
			if (pg_fsync(state->forks[MAIN_FORKNUM].fd) != 0) {
				/* The OS may have discarded dirty bytes. A later successful
				 * fsync is not proof; retain the original WAL obligation. */
				state->failed = true;
				return sharedfs_drop_work_io_error(work, SHAREDFS_DROP_TRACE_MAIN_SYNC, MAIN_FORKNUM);
			}
			state->main_synced = true;
		}
		for (; state->unlink_next <= MAX_FORKNUM; state->unlink_next++) {
			SharedFsDropWorkFork *f = &state->forks[state->unlink_next];

			if (f->absent || f->removed)
				continue;
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_NAMESPACE, state->unlink_next);
			if (!sharedfs_drop_work_namespace(work, state))
				return false;
			if (f->removed)
				continue;
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_AUX_UNLINK, state->unlink_next);
			if (!cluster_ko_shared_drop_work_revalidate_v2(work))
				return false;
			if (unlinkat(state->directory, f->name, 0) != 0)
				return sharedfs_drop_work_io_error(work, SHAREDFS_DROP_TRACE_AUX_UNLINK,
					state->unlink_next);
			f->removed = true;
		}
		if (!state->directory_synced) {
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_NAMESPACE, InvalidForkNumber);
			if (!sharedfs_drop_work_namespace(work, state)
				|| !cluster_ko_shared_drop_work_revalidate_v2(work))
				return false;
			sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_DIRECTORY_SYNC, InvalidForkNumber);
			if (pg_fsync(state->directory) != 0) {
				state->failed = true;
				return sharedfs_drop_work_io_error(work, SHAREDFS_DROP_TRACE_DIRECTORY_SYNC,
					InvalidForkNumber);
			}
			state->directory_synced = true;
		}
		sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_NAMESPACE, InvalidForkNumber);
		if (!sharedfs_drop_work_namespace(work, state))
			return false;
		state->closing = true;
	}
	for (; state->close_next <= MAX_FORKNUM + 1; state->close_next++) {
		int *fd = state->close_next <= MAX_FORKNUM ? &state->forks[state->close_next].fd
												   : &state->directory;
		int result, close_error;

		if (*fd < 0)
			continue;
		sharedfs_drop_work_note(work, SHAREDFS_DROP_TRACE_CLOSE,
			state->close_next <= MAX_FORKNUM ? (ForkNumber)state->close_next : InvalidForkNumber);
		if (!cluster_ko_shared_drop_work_revalidate_v2(work))
			return false;
		result = close(*fd);
		close_error = result != 0 ? errno : 0;
		*fd = -1;
		ReleaseExternalFD();
		/* close failure has platform-dependent descriptor ownership. Never
		 * close that number again or turn an uncertain close into success. */
		if (result != 0) {
			state->failed = true;
			cluster_ko_drop_work_note_v1(work, CLUSTER_KO_DROP_TRACE_PROVIDER,
				SHAREDFS_DROP_TRACE_CLOSE,
				state->close_next <= MAX_FORKNUM ? (ForkNumber)state->close_next : InvalidForkNumber,
				true, close_error);
			return false;
		}
	}
	state->durable = true;
	return true;
}

bool
cluster_shared_fs_sharedfs_drop_work(ClusterKoDropWorkV2 *work, bool *failed)
{
	SharedFsDropWorkState *state;
	bool completed;

	if (failed == NULL)
		return false;
	*failed = false;
	state = cluster_ko_shared_drop_work_state_v2(work, sizeof(*state));
	if (state == NULL)
		return false;
	completed = sharedfs_drop_work_attempt(work, state);
	/* This original state was authenticated before the attempt. Once an I/O
	 * failure is known, a subsequent unavailable execution cut cannot hide
	 * it from the original owner's cleanup-only abandon boundary. This is
	 * never new permission to mutate storage or finish the obligation. */
	*failed = state->failed;
	return completed;
}


/* ----------------------------------------------------------------
 * Cross-node shared-root sentinel (spec-4.5a D2).
 *
 *	<shared_data_dir>/pgrac_shared.control is a small fixed-size control
 *	file that PROVES two nodes point at the same shared root.  Each node
 *	records its cluster.node_id in the participant set on attach; the
 *	merged-recovery capability gate (cluster_recovery_merge.c) only
 *	engages for a crashed peer whose node_id is a participant -- a lone
 *	node pointing at its own empty directory is the only participant, so
 *	the gate stays fail-closed.
 *
 *	Written THROUGH backend-internal raw path I/O (open/pread/pwrite/
 *	fsync), NOT the ClusterSharedFsOps vtable (which only addresses
 *	relation files by RelFileLocator/forknum -- there is no arbitrary
 *	control-file callback).  Cross-node sharedness still holds because
 *	every node's backend resolves the SAME absolute path under the root.
 *
 *	Cross-node write serialization uses flock(); on a shared mount where
 *	advisory locks are unreliable a clobbered append merely drops a
 *	participant, which makes the capability gate fail CLOSED (the node
 *	re-attaches on its next start) -- never a false engage.
 * ----------------------------------------------------------------
 */
#define PGRAC_SHARED_CONTROL_MAGIC 0x50475343 /* 'PGSC' */
#define PGRAC_SHARED_CONTROL_VERSION 1
#define PGRAC_SHARED_CONTROL_FILE "pgrac_shared.control"
/* storage_uuid is 32 hex chars + NUL; the length lives in the public header
 * (CLUSTER_SHARED_UUID_LEN) so the spec-5.6 CF contract can size matching
 * buffers without duplicating the literal. */

typedef struct PgracSharedControl {
	uint32 magic;
	uint32 layout_version;
	char storage_uuid[CLUSTER_SHARED_UUID_LEN];
	char _pad[3];
	uint32 participant_count;
	int32 participant_node_ids[CLUSTER_MAX_NODES];
	pg_crc32c crc; /* over [0, offsetof(crc)) */
} PgracSharedControl;

static char *
cluster_shared_fs_sentinel_path(void)
{
	return psprintf("%s/%s", cluster_shared_data_dir, PGRAC_SHARED_CONTROL_FILE);
}

static pg_crc32c
cluster_shared_fs_sentinel_crc(const PgracSharedControl *c)
{
	pg_crc32c crc;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, c, offsetof(PgracSharedControl, crc));
	FIN_CRC32C(crc);
	return crc;
}

static void
cluster_shared_fs_sentinel_gen_uuid(char *out)
{
	uint8 raw[16];
	static const char hex[] = "0123456789abcdef";
	int i;

	if (!pg_strong_random(raw, sizeof(raw)))
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("cluster_shared_fs: could not generate storage uuid")));
	for (i = 0; i < 16; i++) {
		out[i * 2] = hex[(raw[i] >> 4) & 0xf];
		out[i * 2 + 1] = hex[raw[i] & 0xf];
	}
	out[32] = '\0';
}

/*
 * Read + validate the control file.  Returns true on a structurally valid
 * record; sets *reason on failure (a zero-length file fails with "empty").
 */
static bool
cluster_shared_fs_sentinel_read(int fd, PgracSharedControl *out, const char **reason)
{
	ssize_t n = pg_pread(fd, out, sizeof(*out), 0);

	if (n == 0) {
		*reason = "empty";
		return false;
	}
	if (n != (ssize_t)sizeof(*out)) {
		*reason = "short read";
		return false;
	}
	if (out->magic != PGRAC_SHARED_CONTROL_MAGIC) {
		*reason = "bad magic";
		return false;
	}
	if (out->layout_version != PGRAC_SHARED_CONTROL_VERSION) {
		*reason = "bad version";
		return false;
	}
	if (out->crc != cluster_shared_fs_sentinel_crc(out)) {
		*reason = "bad crc";
		return false;
	}
	if (out->participant_count > CLUSTER_MAX_NODES) {
		*reason = "bad participant_count";
		return false;
	}
	return true;
}

/* The configuration spelling may contain UUID separators; the existing
 * sentinel and storage identity accessors always use 32 lowercase digits. */
static bool
sharedfs_preset_uuid(const char *text, char out[CLUSTER_SHARED_UUID_LEN])
{
	size_t len = strlen(text);
	size_t used = 0;
	bool nonzero = false;

	if (len != 32 && len != 36)
		return false;
	for (size_t i = 0; i < len; i++) {
		char ch = text[i];
		if (len == 36 && (i == 8 || i == 13 || i == 18 || i == 23)) {
			if (ch != '-')
				return false;
			continue;
		}
		if (!((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) || used >= 32)
			return false;
		out[used++] = ch;
		nonzero |= ch != '0';
	}
	out[used] = '\0';
	return used == 32 && nonzero;
}

static bool
sharedfs_recovery_stat_same(const struct stat *before, const struct stat *after)
{
	if (before->st_dev != after->st_dev || before->st_ino != after->st_ino
		|| before->st_mode != after->st_mode || before->st_uid != after->st_uid
		|| before->st_gid != after->st_gid || before->st_nlink != after->st_nlink
		|| before->st_size != after->st_size)
		return false;
#ifdef __APPLE__
	return before->st_mtimespec.tv_sec == after->st_mtimespec.tv_sec
		   && before->st_mtimespec.tv_nsec == after->st_mtimespec.tv_nsec
		   && before->st_ctimespec.tv_sec == after->st_ctimespec.tv_sec
		   && before->st_ctimespec.tv_nsec == after->st_ctimespec.tv_nsec;
#else
	return before->st_mtim.tv_sec == after->st_mtim.tv_sec
		   && before->st_mtim.tv_nsec == after->st_mtim.tv_nsec
		   && before->st_ctim.tv_sec == after->st_ctim.tv_sec
		   && before->st_ctim.tv_nsec == after->st_ctim.tv_nsec;
#endif
}

static bool
sharedfs_recovery_root_matches(int root_fd, int sentinel_fd, const char *path,
							   const struct stat *root, const struct stat *sentinel)
{
	struct stat current;

	return fstat(root_fd, &current) == 0 && sharedfs_recovery_stat_same(root, &current)
		   && lstat(path, &current) == 0 && sharedfs_recovery_stat_same(root, &current)
		   && fstat(sentinel_fd, &current) == 0 && sharedfs_recovery_stat_same(sentinel, &current)
		   && fstatat(root_fd, PGRAC_SHARED_CONTROL_FILE, &current, AT_SYMLINK_NOFOLLOW) == 0
		   && sharedfs_recovery_stat_same(sentinel, &current);
}

int
cluster_shared_fs_recovery_root_open_v1(const uint8 expected_uuid[16])
{
	static const char hex[] = "0123456789abcdef";
	char path[MAXPGPATH], sentinel_path[MAXPGPATH], uuid[CLUSTER_SHARED_UUID_LEN];
	int volatile root_fd = -1, sentinel_fd = -1;
	volatile bool observed = false;
	bool nonzero = false;
	struct stat root, sentinel;
	PgracSharedControl before, after;
	const char *reason = NULL;

	if (expected_uuid == NULL
		|| cluster_shared_storage_backend != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
		|| cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] != '/')
		return -1;
	if (strlcpy(path, cluster_shared_data_dir, sizeof(path)) >= sizeof(path)
		|| snprintf(sentinel_path, sizeof(sentinel_path), "%s/%s", path, PGRAC_SHARED_CONTROL_FILE)
			   >= sizeof(sentinel_path))
		return -1;
	for (unsigned i = 0; i < 16; i++) {
		nonzero |= expected_uuid[i] != 0;
		uuid[i * 2] = hex[expected_uuid[i] >> 4];
		uuid[i * 2 + 1] = hex[expected_uuid[i] & 15];
	}
	uuid[32] = '\0';
	if (!nonzero)
		return -1;
	PG_TRY();
	{
		do {
			/* fd.c tracks these raw descriptors, without VFD eviction/reopen.
			 * No caller path, sentinel attach or namespace mutation is used. */
			root_fd = OpenTransientFile(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC
												  | PG_BINARY);
			if (root_fd < 0 || fstat(root_fd, &root) != 0 || !S_ISDIR(root.st_mode))
				break;
			sentinel_fd = OpenTransientFile(sentinel_path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK
															   | O_CLOEXEC | PG_BINARY);
			if (sentinel_fd < 0 || fstat(sentinel_fd, &sentinel) != 0 || !S_ISREG(sentinel.st_mode)
				|| sentinel.st_nlink != 1 || sentinel.st_size != sizeof(before)
				|| !sharedfs_recovery_root_matches(root_fd, sentinel_fd, path, &root, &sentinel)
				|| !cluster_shared_fs_sentinel_read(sentinel_fd, &before, &reason)
				|| memcmp(before.storage_uuid, uuid, sizeof(uuid)) != 0
				|| !cluster_shared_fs_sentinel_read(sentinel_fd, &after, &reason)
				|| memcmp(&before, &after, sizeof(before)) != 0
				|| !sharedfs_recovery_root_matches(root_fd, sentinel_fd, path, &root, &sentinel)
				|| cluster_shared_storage_backend != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
				|| cluster_shared_data_dir == NULL || strcmp(cluster_shared_data_dir, path) != 0)
				break;
			observed = true;
		} while (false);
	}
	PG_FINALLY();
	{
		if (sentinel_fd >= 0 && CloseTransientFile(sentinel_fd) != 0)
			observed = false;
		if (!observed && root_fd >= 0)
			(void)CloseTransientFile(root_fd);
	}
	PG_END_TRY();
	return observed ? root_fd : -1;
}

/*
 * cluster_shared_fs_sentinel_attach -- record this node in the shared-root
 *	participant set (postmaster-once; see the init callback).
 */
void
cluster_shared_fs_sentinel_attach(void)
{
	char *path = cluster_shared_fs_sentinel_path();
	int fd;
	PgracSharedControl ctl;
	const char *reason = NULL;
	bool found = false;
	uint32 i;
	char preset[CLUSTER_SHARED_UUID_LEN];
	bool have_preset
		= cluster_shared_storage_uuid != NULL && cluster_shared_storage_uuid[0] != '\0';

	if (have_preset && !sharedfs_preset_uuid(cluster_shared_storage_uuid, preset))
		ereport(FATAL, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("cluster.shared_storage_uuid is not a valid storage UUID")));

	fd = OpenTransientFile(path, O_RDWR | PG_BINARY);
	if (fd < 0 && errno == ENOENT)
		fd = OpenTransientFile(path, O_RDWR | O_CREAT | PG_BINARY);
	if (fd < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("cluster_shared_fs: could not open shared-root sentinel \"%s\": %m",
							   path)));

	if (flock(fd, LOCK_EX) != 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("cluster_shared_fs: could not lock sentinel \"%s\": %m", path)));

	if (!cluster_shared_fs_sentinel_read(fd, &ctl, &reason)) {
		off_t sz = lseek(fd, 0, SEEK_END);

		/* A non-empty file that fails validation is corruption: fail-closed. */
		if (sz != 0)
			ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("cluster_shared_fs: shared-root sentinel \"%s\" is corrupt (%s)",
								   path, reason)));
		memset(&ctl, 0, sizeof(ctl));
		ctl.magic = PGRAC_SHARED_CONTROL_MAGIC;
		ctl.layout_version = PGRAC_SHARED_CONTROL_VERSION;
		if (have_preset)
			strlcpy(ctl.storage_uuid, preset, sizeof(ctl.storage_uuid));
		else
			cluster_shared_fs_sentinel_gen_uuid(ctl.storage_uuid);
	}

	/* An external preset uuid must match the recorded identity. */
	if (have_preset && strcmp(ctl.storage_uuid, preset) != 0)
		ereport(
			FATAL,
			(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			 errmsg("cluster_shared_fs: shared-root sentinel uuid \"%s\" does not match "
					"cluster.shared_storage_uuid \"%s\"",
					ctl.storage_uuid, cluster_shared_storage_uuid),
			 errhint("Two nodes point at different shared roots, or a stale sentinel exists.")));

	for (i = 0; i < ctl.participant_count; i++) {
		if (ctl.participant_node_ids[i] == cluster_node_id) {
			found = true;
			break;
		}
	}

	if (!found) {
		if (ctl.participant_count >= CLUSTER_MAX_NODES)
			ereport(FATAL, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
							errmsg("cluster_shared_fs: shared-root participant set is full (%d)",
								   CLUSTER_MAX_NODES)));
		ctl.participant_node_ids[ctl.participant_count++] = cluster_node_id;
		ctl.crc = cluster_shared_fs_sentinel_crc(&ctl);
		if (pg_pwrite(fd, &ctl, sizeof(ctl), 0) != (ssize_t)sizeof(ctl))
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("cluster_shared_fs: could not write sentinel \"%s\": %m", path)));
		if (pg_fsync(fd) != 0)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("cluster_shared_fs: could not fsync sentinel \"%s\": %m", path)));
	}

	if (flock(fd, LOCK_UN) != 0)
		ereport(WARNING, (errcode_for_file_access(),
						  errmsg("cluster_shared_fs: could not unlock sentinel \"%s\": %m", path)));
	CloseTransientFile(fd);

	elog(LOG,
		 "cluster_shared_fs: attached to shared root \"%s\" (uuid %s, node %d, %u participant(s))",
		 cluster_shared_data_dir, ctl.storage_uuid, cluster_node_id, ctl.participant_count);
	pfree(path);
}

/*
 * cluster_shared_fs_sentinel_has_participant -- is node_id in the shared-
 *	root participant set?  A missing or corrupt sentinel returns false
 *	(fail-closed: participation cannot be proven, so the capability gate
 *	must not engage for that peer).
 */
bool
cluster_shared_fs_sentinel_has_participant(int node_id)
{
	char *path = cluster_shared_fs_sentinel_path();
	int fd;
	PgracSharedControl ctl;
	const char *reason = NULL;
	bool found = false;

	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0) {
		pfree(path);
		return false;
	}
	if (cluster_shared_fs_sentinel_read(fd, &ctl, &reason)) {
		uint32 i;

		for (i = 0; i < ctl.participant_count; i++) {
			if (ctl.participant_node_ids[i] == node_id) {
				found = true;
				break;
			}
		}
	}
	CloseTransientFile(fd);
	pfree(path);
	return found;
}

/*
 * cluster_shared_fs_get_storage_uuid -- copy the recorded shared-storage uuid
 *	into `out`.  Writes "" when cluster.shared_data_dir is unset or the
 *	sentinel is missing/corrupt, so callers treat an unknown identity as
 *	"cannot bind" (fail-closed).  Read-only, no shmem dependency: usable from
 *	the startup process before cluster shmem is fully up, mirroring
 *	cluster_shared_fs_sentinel_has_participant.
 */
void
cluster_shared_fs_get_storage_uuid(char *out, size_t outlen)
{
	char *path;
	int fd;
	PgracSharedControl ctl;
	const char *reason = NULL;

	if (out == NULL || outlen == 0)
		return;
	out[0] = '\0';

	if (cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] == '\0')
		return;

	path = cluster_shared_fs_sentinel_path();
	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0) {
		pfree(path);
		return;
	}
	if (cluster_shared_fs_sentinel_read(fd, &ctl, &reason))
		strlcpy(out, ctl.storage_uuid, outlen);
	CloseTransientFile(fd);
	pfree(path);
}


/*
 * Lifecycle.  The shared_fs backend attaches to the cross-node sentinel on
 * init, postmaster-once: cluster_shared_fs_init runs from
 * CreateSharedMemoryAndSemaphores (ipci.c), which the postmaster calls
 * directly (IsUnderPostmaster == false) and EXEC_BACKEND children re-run
 * (IsUnderPostmaster == true).  The attach is idempotent, but the guard
 * keeps the single-writer intent explicit (CLAUDE.md rule 16).
 */
static void
cluster_shared_fs_sharedfs_init(void)
{
	/* Validate before any sentinel mutation; ordinary PG GUC checks do this
	 * too, but backend activation must not silently bypass that contract. */
	(void)cluster_shared_fs_sharedfs_open_flags();
	if (!IsUnderPostmaster)
		cluster_shared_fs_sentinel_attach();
}
static void
cluster_shared_fs_sharedfs_shutdown(void)
{}

static int
cluster_shared_fs_sharedfs_barrier_sync(ClusterSharedFsHandle *handle)
{
	cluster_shared_fs_sharedfs_immedsync(handle);
	return 0;
}

static int
cluster_shared_fs_sharedfs_register_fence_key(int node_id)
{
	(void)node_id;
	return EOPNOTSUPP;
}

static ClusterFenceCapability
cluster_shared_fs_sharedfs_fence_capability(void)
{
	return CLUSTER_FENCE_CAP_NONE;
}

static bool
cluster_shared_fs_sharedfs_prefetch(ClusterSharedFsHandle *handle, BlockNumber blocknum)
{
	off_t offset;

	if (handle == NULL || !handle->opened || (io_direct_flags & IO_DIRECT_DATA))
		return false;

	offset = (off_t)blocknum * BLCKSZ;
	return FilePrefetch(handle->vfd, offset, BLCKSZ, WAIT_EVENT_DATA_FILE_PREFETCH) == 0;
}

static void
cluster_shared_fs_sharedfs_writeback(ClusterSharedFsHandle *handle, BlockNumber blocknum,
									 BlockNumber nblocks)
{
	off_t offset;
	off_t nbytes;

	if (handle == NULL || !handle->opened || nblocks == 0 || (io_direct_flags & IO_DIRECT_DATA))
		return;

	offset = (off_t)blocknum * BLCKSZ;
	nbytes = (off_t)nblocks * BLCKSZ;
	FileWriteback(handle->vfd, offset, nbytes, WAIT_EVENT_DATA_FILE_FLUSH);
}


const ClusterSharedFsOps cluster_shared_fs_sharedfs_ops = {
	.name = "shared_fs",
	.id = CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS,
	.caps = &cluster_shared_fs_sharedfs_caps,

	.exists = cluster_shared_fs_sharedfs_exists,
	.open_existing = cluster_shared_fs_sharedfs_open_existing,
	.create = cluster_shared_fs_sharedfs_create,
	.close = cluster_shared_fs_sharedfs_close,
	.read = cluster_shared_fs_sharedfs_read,
	.write = cluster_shared_fs_sharedfs_write,
	.extend = cluster_shared_fs_sharedfs_extend,
	.nblocks = cluster_shared_fs_sharedfs_nblocks,
	.truncate = cluster_shared_fs_sharedfs_truncate,
	.immedsync = cluster_shared_fs_sharedfs_immedsync,
	.unlink = cluster_shared_fs_sharedfs_unlink,

	.init = cluster_shared_fs_sharedfs_init,
	.shutdown = cluster_shared_fs_sharedfs_shutdown,

	.barrier_sync = cluster_shared_fs_sharedfs_barrier_sync,
	.register_fence_key = cluster_shared_fs_sharedfs_register_fence_key,
	.fence_capability = cluster_shared_fs_sharedfs_fence_capability,
	.prefetch = cluster_shared_fs_sharedfs_prefetch,
	.writeback = cluster_shared_fs_sharedfs_writeback,
};

#endif /* USE_PGRAC_CLUSTER */

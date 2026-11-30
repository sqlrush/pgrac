/* Durable multi-target SPACE retirement under the original exclusive cold
 * scope. A retained empty MAIN reserves its name. Only the pre-unlink witness
 * connects that inode to the selected COMMIT after its SPACE pages are gone. */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/fs.h>
#include <sys/syscall.h>
#endif

#include "access/transam.h"
#include "access/xlog.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_space_reservation.h"
#include "cluster/storage/cluster_drop_witness.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "common/relpath.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/bufpage.h"
#include "storage/checksum.h"
#include "storage/fd.h"
#include "utils/memutils.h"

#ifdef USE_PGRAC_CLUSTER

/* Big-endian header followed by one immutable WAL payload and four uint64
 * values (MAIN and SPACE device/inode pairs) per target. CRC covers the
 * complete file with its own field zeroed. Read only the size derived from
 * the selected COMMIT, never an allocation size supplied by the sidecar. */
#define DROP_WITNESS_MAGIC UINT32_C(0x50474457)
#define DROP_HEADER 80
#define DROP_CRC 12
#define DROP_ENTRY (CLUSTER_SPACE_STRUCTURE_WAL_BYTES + 32)

typedef enum DropWitnessAction {
	DROP_PROBE, DROP_PUBLISH, DROP_RETIRE
} DropWitnessAction;

typedef struct DropWitnessTarget {
	char *directory;
	RelFileNumber number;
	bool retired;
} DropWitnessTarget;

typedef struct DropWitnessFile {
	const ClusterDropWitnessV1 *group;
	DropWitnessTarget *targets;
	uint8 *image;
	size_t length;
	uint8 header[DROP_HEADER];
	char name[80];
	int root;
	struct stat root_stat;
} DropWitnessFile;

static void
dw_u32(uint8 *bytes, uint32 value)
{
	value = pg_hton32(value);
	memcpy(bytes, &value, sizeof(value));
}

static void
dw_u64(uint8 *bytes, uint64 value)
{
	value = pg_hton64(value);
	memcpy(bytes, &value, sizeof(value));
}

static bool
dw_before(RelFileLocator a, RelFileLocator b)
{
	if (a.spcOid != b.spcOid)
		return a.spcOid < b.spcOid;
	if (a.dbOid != b.dbOid)
		return a.dbOid < b.dbOid;
	return a.relNumber < b.relNumber;
}

/* All potentially throwing path allocations precede acquisition of raw fds. */
static bool
dw_prepare(DropWitnessFile *file, const ClusterDropWitnessV1 *group)
{
	RelFileLocator prev = {0};
	uint8 *header = file->header;
	const ClusterSharedFsOps *ops = cluster_shared_fs_get_active_ops();

	if (ops == NULL || ops->id != CLUSTER_SHARED_FS_BACKEND_CLUSTER_FS
		|| !enableFsync || cluster_shared_data_dir == NULL || cluster_shared_data_dir[0] != '/'
		|| group == NULL || group->payload == NULL || group->count < 2
		|| group->count > (MaxAllocSize - DROP_HEADER) / DROP_ENTRY
		|| group->origin_thread == 0 || group->origin_thread > 128
		|| XLogRecPtrIsInvalid(group->read_rec_ptr) || group->read_rec_ptr >= group->end_rec_ptr
		|| !TransactionIdIsNormal(group->xid))
		return false;
	file->group = group;
	file->length = DROP_HEADER + (size_t)group->count * DROP_ENTRY;
	file->targets = palloc0(group->count * sizeof(*file->targets));
	for (uint32 i = 0; i < group->count; i++) {
		const uint8 *payload = group->payload + (size_t)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		ClusterSpaceStructureChange change;
		const ClusterSpaceIdentityKey *key = &change.identity.result.key;

		if (!cluster_space_structure_wal_decode(payload, CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change)
			|| change.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE
			|| key->system_identifier != group->system_identifier
			|| key->database_incarnation != group->database_incarnation
			|| memcmp(key->storage_uuid, group->storage_uuid, sizeof(group->storage_uuid)) != 0
			|| (i > 0 && !dw_before(prev, key->locator)))
			return false;
		prev = key->locator;
		file->targets[i].directory = GetDatabasePath(prev.dbOid, prev.spcOid);
		file->targets[i].number = prev.relNumber;
	}
	file->image = palloc0(file->length);
	dw_u32(header, DROP_WITNESS_MAGIC);
	dw_u32(header + 4, 1);
	dw_u32(header + 8, (uint32)file->length);
	dw_u64(header + 16, group->system_identifier);
	dw_u64(header + 24, group->database_incarnation);
	memcpy(header + 32, group->storage_uuid, sizeof(group->storage_uuid));
	dw_u32(header + 48, group->origin_thread);
	dw_u32(header + 52, group->count);
	dw_u64(header + 56, group->read_rec_ptr);
	dw_u64(header + 64, group->end_rec_ptr);
	dw_u32(header + 72, group->xid);
	dw_u32(header + 76, group->record_crc);
	snprintf(file->name, sizeof(file->name), ".pgrac-drop-%u-%016llx", group->origin_thread,
			 (unsigned long long)group->end_rec_ptr);
	return true;
}

static bool
dw_io(int fd, void *bytes, size_t length, bool writing)
{
	size_t used = 0;

	while (used < length) {
		ssize_t amount = writing ? pwrite(fd, (char *)bytes + used, length - used, used)
								: pread(fd, (char *)bytes + used, length - used, used);
		if (amount < 0 && errno == EINTR)
			continue;
		if (amount <= 0)
			return false;
		used += amount;
	}
	return true;
}

static bool
dw_same(const struct stat *a, const struct stat *b)
{
	return a->st_dev == b->st_dev && a->st_ino == b->st_ino;
}

static bool
dw_current(int dir, const char *name, const struct stat *held)
{
	struct stat st;

	return fstatat(dir, name, &st, AT_SYMLINK_NOFOLLOW) == 0 && dw_same(held, &st)
		   && (S_ISDIR(held->st_mode) ? S_ISDIR(st.st_mode) :
			   S_ISREG(st.st_mode) && st.st_nlink == 1 && st.st_size == held->st_size);
}

static bool
dw_root_current(const DropWitnessFile *file)
{
	return dw_current(AT_FDCWD, cluster_shared_data_dir, &file->root_stat);
}

static bool
dw_absent(int dir, const char *name)
{
	struct stat st;

	return fstatat(dir, name, &st, AT_SYMLINK_NOFOLLOW) < 0 && errno == ENOENT;
}

static bool
dw_space(int fd, const ClusterSpaceStructureChange *change, const ClusterDropWitnessV1 *group)
{
	PGAlignedBlock pages[2];
	uint8 mask;

	if (!dw_io(fd, pages, sizeof(pages), false))
		return false;
	for (BlockNumber i = 0; i < 2; i++) {
		int origin;
		Page page = pages[i].data;

		if (PageGetLSN(page) != group->end_rec_ptr || !PageGetLSNOrigin(page, &origin)
			|| origin != group->origin_thread - 1
			|| (DataChecksumsEnabled() && ((PageHeader)page)->pd_checksum != pg_checksum_page(page, i)))
			return false;
	}
	/* Both canonical typed payloads, tokens, page headers and padding must
	 * already match. Applying a predecessor or accepting a successor is unsafe. */
	return cluster_space_structure_apply(change, &change->identity.result.key, pages[0].data,
										 pages[1].data, BLCKSZ, &mask) == CLUSTER_SPACE_IDENTITY_ALREADY
		   && mask == 0;
}

static bool
dw_identity(uint8 *pair, const struct stat *st, bool capture)
{
	uint8 identity[16];

	dw_u64(identity, (uint64)st->st_dev);
	dw_u64(identity + 8, (uint64)st->st_ino);
	if (capture)
		memcpy(pair, identity, sizeof(identity));
	return memcmp(pair, identity, sizeof(identity)) == 0;
}

/* Directory and inode pins remain live across all checks on one target.
 * The caller keeps the formed cold scope across the complete group. */
static bool
dw_target(DropWitnessFile *file, uint32 i, bool capture)
{
	const ClusterDropWitnessV1 *group = file->group;
	const uint8 *payload = group->payload + (size_t)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
	uint8 *entry = file->image + DROP_HEADER + (size_t)i * DROP_ENTRY;
	uint8 *identity = entry + CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
	DropWitnessTarget *target = &file->targets[i];
	ClusterSpaceStructureChange change;
	struct stat directory, main, space;
	char main_name[32], space_name[32], aux[32];
	int dir = -1, main_fd = -1, space_fd = -1;
	bool ok = false;

	if (capture)
		memcpy(entry, payload, CLUSTER_SPACE_STRUCTURE_WAL_BYTES);
	if (memcmp(entry, payload, CLUSTER_SPACE_STRUCTURE_WAL_BYTES) != 0
		|| !cluster_space_structure_wal_decode(payload, CLUSTER_SPACE_STRUCTURE_WAL_BYTES, &change))
		return false;
	dir = openat(file->root, target->directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
	if (dir < 0 || fstat(dir, &directory) != 0)
		goto done;
	snprintf(main_name, sizeof(main_name), "%u", target->number);
	snprintf(space_name, sizeof(space_name), "%u_%s", target->number, forkNames[SPACE_FORKNUM]);
	main_fd = openat(dir, main_name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
	if (main_fd < 0 || fstat(main_fd, &main) != 0 || !S_ISREG(main.st_mode) || main.st_nlink != 1
		|| main.st_size != 0 || !dw_identity(identity, &main, capture))
		goto done;
	for (ForkNumber fork = MAIN_FORKNUM + 1; fork < SPACE_FORKNUM; fork++) {
		snprintf(aux, sizeof(aux), "%u_%s", target->number, forkNames[fork]);
		if (!dw_absent(dir, aux))
			goto done;
	}
	space_fd = openat(dir, space_name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
	if (space_fd < 0) {
		if (errno != ENOENT || capture || !dw_absent(dir, space_name))
			goto done;
	} else if (fstat(space_fd, &space) != 0 || !S_ISREG(space.st_mode) || space.st_nlink != 1
			   || space.st_size != 2 * BLCKSZ || !dw_identity(identity + 16, &space, capture)
			   || !dw_space(space_fd, &change, group) || !dw_current(dir, space_name, &space))
		goto done;
	target->retired = space_fd < 0;
	ok = dw_current(dir, main_name, &main) && dw_current(file->root, target->directory, &directory)
		 && dw_root_current(file);
done:
	if (space_fd >= 0 && close(space_fd) != 0)
		ok = false;
	if (main_fd >= 0 && close(main_fd) != 0)
		ok = false;
	if (dir >= 0 && close(dir) != 0)
		ok = false;
	return ok;
}

static uint32
dw_crc(const DropWitnessFile *file)
{
	pg_crc32c crc;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, file->image, file->length);
	FIN_CRC32C(crc);
	return crc;
}

static bool
dw_check_image(DropWitnessFile *file)
{
	uint8 expected[4], recorded[4];

	memcpy(recorded, file->image + DROP_CRC, sizeof(recorded));
	memset(file->image + DROP_CRC, 0, sizeof(recorded));
	dw_u32(expected, dw_crc(file));
	if (memcmp(expected, recorded, sizeof(recorded)) != 0
		|| memcmp(file->header, file->image, DROP_HEADER) != 0)
		return false;
	memcpy(file->image + DROP_CRC, recorded, sizeof(recorded));
	return true;
}

static bool
dw_readback(int fd, const DropWitnessFile *file)
{
	uint8 chunk[BLCKSZ];
	size_t offset = 0;

	while (offset < file->length) {
		ssize_t n = pread(fd, chunk, Min(sizeof(chunk), file->length - offset), offset);

		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0 || memcmp(chunk, file->image + offset, n) != 0)
			return false;
		offset += n;
	}
	return true;
}

static bool
dw_targets(DropWitnessFile *file, bool capture, bool require_retired)
{
	for (uint32 i = 0; i < file->group->count; i++)
		if (!dw_target(file, i, capture) || (require_retired && !file->targets[i].retired))
			return false;
	return true;
}

static int
dw_rename_new(int dir, const char *from, const char *to)
{
#ifdef __APPLE__
	return renameatx_np(dir, from, dir, to, RENAME_EXCL);
#elif defined(__linux__) && defined(SYS_renameat2)
	return syscall(SYS_renameat2, dir, from, dir, to, RENAME_NOREPLACE);
#else
	errno = ENOTSUP;
	return -1;
#endif
}

static bool
dw_write(DropWitnessFile *file)
{
	char tmp[sizeof(file->name) + 4];
	struct stat st;
	bool ok = false;
	int fd;

	snprintf(tmp, sizeof(tmp), "%s.tmp", file->name);
	/* A leftover private temp after process death is never positive proof.
	 * Only the exclusive owner may discard it after a new full preflight. */
	if (fstatat(file->root, tmp, &st, AT_SYMLINK_NOFOLLOW) == 0) {
		if (!S_ISREG(st.st_mode) || st.st_uid != geteuid() || st.st_nlink != 1
			|| (st.st_mode & 077) != 0 || unlinkat(file->root, tmp, 0) != 0)
			return false;
	} else if (errno != ENOENT)
		return false;
	fd = openat(file->root, tmp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | PG_BINARY, 0600);
	if (fd < 0)
		return false;
	ok = dw_io(fd, file->image, file->length, true) && pg_fsync(fd) == 0 && fstat(fd, &st) == 0
		 && st.st_size == (off_t)file->length && dw_current(file->root, tmp, &st);
	if (close(fd) != 0)
		ok = false;
	return ok && dw_root_current(file) && dw_rename_new(file->root, tmp, file->name) == 0
		   && pg_fsync(file->root) == 0 && dw_root_current(file);
}

/* An installed witness may have survived failure immediately after rename.
 * Observe its bytes and make the name durable before granting a positive
 * result. Recheck the whole target set after I/O under the original scope. */
static int
dw_existing(DropWitnessFile *file, bool retire)
{
	struct stat st;
	int fd = openat(file->root, file->name, O_RDWR | O_NOFOLLOW | O_NONBLOCK | PG_BINARY);
	bool ok;

	if (fd < 0)
		return errno == ENOENT && dw_root_current(file) && dw_absent(file->root, file->name) ? 0 : -1;
	ok = fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_nlink == 1 && st.st_size == (off_t)file->length
		 && dw_io(fd, file->image, file->length, false) && dw_check_image(file)
		 && dw_current(file->root, file->name, &st) && dw_targets(file, false, retire)
		 && pg_fsync(fd) == 0 && pg_fsync(file->root) == 0 && dw_root_current(file)
		 && dw_readback(fd, file) && dw_targets(file, false, retire)
		 && dw_current(file->root, file->name, &st);
	if (close(fd) != 0)
		ok = false;
	if (ok && retire) {
		if (!dw_current(file->root, file->name, &st) || unlinkat(file->root, file->name, 0) != 0)
			return -1;
		if (pg_fsync(file->root) != 0) {
			/* The post-unlink directory sync failed. Preserve the already
			 * verified witness for retry if the filesystem still accepts I/O;
			 * lack of SPACE can never create a new witness on its own. */
			if (dw_root_current(file) && dw_absent(file->root, file->name))
				(void)dw_write(file);
			return -1;
		}
		ok = dw_root_current(file) && dw_absent(file->root, file->name);
	}
	return ok ? 1 : -1;
}

static int
dw_run(const ClusterDropWitnessV1 *group, DropWitnessAction action, bool *retired)
{
	DropWitnessFile file = { .root = -1 };
	int result = -1;

	if (!dw_prepare(&file, group))
		goto done;
	file.root = open(cluster_shared_data_dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | PG_BINARY);
	if (file.root < 0 || fstat(file.root, &file.root_stat) != 0 || !dw_root_current(&file))
		goto done;
	result = dw_existing(&file, action == DROP_RETIRE);
	if (action == DROP_PUBLISH && result == 0) {
		memcpy(file.image, file.header, DROP_HEADER);
		result = -1;
		if (dw_targets(&file, true, false)) {
			dw_u32(file.image + DROP_CRC, dw_crc(&file));
			if (dw_write(&file))
				result = dw_existing(&file, false);
		}
	}
done:
	if (file.root >= 0 && close(file.root) != 0)
		result = -1;
	if (result == 1 && retired != NULL)
		for (uint32 i = 0; i < group->count; i++)
			retired[i] = file.targets[i].retired;
	if (file.targets != NULL) {
		for (uint32 i = 0; i < group->count; i++)
			if (file.targets[i].directory != NULL)
				pfree(file.targets[i].directory);
		pfree(file.targets);
	}
	if (file.image != NULL)
		pfree(file.image);
	return result;
}

int
cluster_drop_witness_probe(const ClusterDropWitnessV1 *group, bool *retired)
{
	return dw_run(group, DROP_PROBE, retired);
}

bool
cluster_drop_witness_publish(const ClusterDropWitnessV1 *group)
{
	return dw_run(group, DROP_PUBLISH, NULL) == 1;
}

bool
cluster_drop_witness_retire(const ClusterDropWitnessV1 *group)
{
	return dw_run(group, DROP_RETIRE, NULL) == 1;
}
#endif

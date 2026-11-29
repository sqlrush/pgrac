/* Borrowed-FD CLOG observations. Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>

#include "access/clog_storage.h"

static bool
clog_storage_overlap(const void *left, Size left_bytes,
					 const void *right, Size right_bytes)
{
	uintptr_t a = (uintptr_t)left, b = (uintptr_t)right;

	return a <= b ? b - a < left_bytes : a - b < right_bytes;
}

static bool
clog_storage_read(int fd, void *bytes, Size length, off_t offset)
{
	ssize_t count = pg_pread(fd, bytes, length, offset);

	if (count == (ssize_t)length)
		return true;
	if (count >= 0)
		errno = EIO;
	return false;
}

static bool
clog_storage_extent(const struct stat *st, uint64 end)
{
	return S_ISREG(st->st_mode) && st->st_size >= (off_t)end &&
		st->st_size <= CLUSTER_CLOG_FILE_HEADER_BYTES +
			CLUSTER_CLOG_PAGES_PER_FILE * CLUSTER_CLOG_FRAME_BYTES;
}

/* Derive the address from the caller's registration before touching the FD. */
static bool
clog_storage_address(const ClusterClogFileBindingV2 *binding, uint64 logical_page,
					 uint64 *offset)
{
	uint8		header[CLUSTER_CLOG_FILE_HEADER_BYTES];

	if (binding == NULL || logical_page >= 131072 ||
		logical_page / CLUSTER_CLOG_PAGES_PER_FILE != binding->segment ||
		!cluster_clog_file_header_encode_v2(binding, header, sizeof(header)) ||
		!cluster_clog_file_offset_v2(logical_page % CLUSTER_CLOG_PAGES_PER_FILE, offset))
	{
		errno = EINVAL;
		return false;
	}
	return true;
}

static bool
clog_storage_check_header(int fd, const ClusterClogFileBindingV2 *binding, int mismatch)
{
	uint8		header[CLUSTER_CLOG_FILE_HEADER_BYTES];

	if (!clog_storage_read(fd, header, sizeof(header), 0))
		return false;
	if (!cluster_clog_file_header_matches_v2(header, sizeof(header), binding))
	{
		errno = mismatch;
		return false;
	}
	return true;
}

bool
cluster_clog_storage_read_page_v2(int fd, const ClusterClogFileBindingV2 *expected,
								 uint64 logical_page, ClusterClogPageIdentityV2 *page_out,
								 void *payload_out, Size payload_length)
{
	ClusterClogFileBindingV2 binding;
	ClusterClogPageIdentityV2 page;
	uint8 frame[CLUSTER_CLOG_FRAME_BYTES];
	uint8 payload[CLUSTER_CLOG_PAGE_BYTES];
	struct stat before, after;
	uint64 offset;

	if (fd < 0 || expected == NULL || page_out == NULL || payload_out == NULL ||
		payload_length != sizeof(payload) ||
		clog_storage_overlap(page_out, sizeof(*page_out), payload_out, payload_length) ||
		clog_storage_overlap(expected, sizeof(*expected), page_out, sizeof(*page_out)) ||
		clog_storage_overlap(expected, sizeof(*expected), payload_out, payload_length))
	{
		errno = EINVAL;
		return false;
	}
	binding = *expected;
	if (!clog_storage_address(&binding, logical_page, &offset))
		return false;
	if (fstat(fd, &before) != 0)
		return false;
	/* Require this complete frame. Another page may be extending the same
	 * segment under its own I/O lock. Metadata never supplies a birth identity. */
	if (!clog_storage_extent(&before, offset + sizeof(frame)))
	{
		errno = EILSEQ;
		return false;
	}
	if (!clog_storage_check_header(fd, &binding, EILSEQ))
		return false;
	if (!clog_storage_read(fd, frame, sizeof(frame), (off_t)offset))
		return false;
	if (!cluster_clog_file_page_decode_v2(&binding, logical_page, frame, sizeof(frame),
										&page, payload, sizeof(payload)))
	{
		errno = EILSEQ;
		return false;
	}
	/* The returned page remains private until the immutable header and held
	 * file are rechecked. No partial observation escapes on a late failure. */
	if (!clog_storage_check_header(fd, &binding, EIO) || fstat(fd, &after) != 0)
		return false;
	if (before.st_dev != after.st_dev || before.st_ino != after.st_ino ||
		!clog_storage_extent(&after, offset + sizeof(frame)))
	{
		errno = EIO;
		return false;
	}
	memcpy(payload_out, payload, sizeof(payload));
	*page_out = page;
	return true;
}

enum
{
	CLOG_COLD_INACTIVE,
	CLOG_COLD_HEADER,
	CLOG_COLD_FRAME,
	CLOG_COLD_RECHECK
};

bool
cluster_clog_storage_cold_begin_v2(ClusterClogColdReadV2 *read, int fd,
								   const ClusterClogFileBindingV2 *expected,
								   uint64 logical_page)
{
	struct stat	st;
	uint64		offset;

	if (read == NULL || (expected != NULL &&
		clog_storage_overlap(read, sizeof(*read), expected, sizeof(*expected))))
	{
		errno = EINVAL;
		return false;
	}
	read->phase = CLOG_COLD_INACTIVE;
	if (fd < 0)
	{
		errno = EBADF;
		return false;
	}
	if (!clog_storage_address(expected, logical_page, &offset) || fstat(fd, &st) != 0)
		return false;
	if (!clog_storage_extent(&st, offset + sizeof(read->frame)))
	{
		errno = EILSEQ;
		return false;
	}
	read->fd = fd;
	read->binding = *expected;
	read->logical_page = logical_page;
	read->offset = offset;
	read->device = st.st_dev;
	read->inode = st.st_ino;
	read->frame_read = 0;
	read->phase = CLOG_COLD_HEADER;
	return true;
}

static bool
clog_storage_same_file(const ClusterClogColdReadV2 *read)
{
	struct stat	st;

	if (fstat(read->fd, &st) != 0)
		return false;
	if (st.st_dev != read->device || st.st_ino != read->inode ||
		!clog_storage_extent(&st, read->offset + sizeof(read->frame)))
	{
		errno = EIO;
		return false;
	}
	return true;
}

ClusterClogColdResultV2
cluster_clog_storage_cold_step_v2(ClusterClogColdReadV2 *read,
								  ClusterClogPageIdentityV2 *page_out,
								  void *payload_out, Size payload_length)
{
	unsigned	phase;

	if (read == NULL || page_out == NULL || payload_out == NULL ||
		payload_length != CLUSTER_CLOG_PAGE_BYTES ||
		clog_storage_overlap(page_out, sizeof(*page_out), payload_out, payload_length) ||
		clog_storage_overlap(read, sizeof(*read), payload_out, payload_length) ||
		clog_storage_overlap(read, sizeof(*read), page_out, sizeof(*page_out)) ||
		read->phase < CLOG_COLD_HEADER || read->phase > CLOG_COLD_RECHECK)
	{
		errno = EINVAL;
		return CLUSTER_CLOG_COLD_FAILED;
	}
	phase = read->phase;
	/* An I/O failure consumes this continuation; no partial frame is usable. */
	read->phase = CLOG_COLD_INACTIVE;
	if (!clog_storage_same_file(read))
		return CLUSTER_CLOG_COLD_FAILED;
	if (phase == CLOG_COLD_HEADER)
	{
		if (!clog_storage_check_header(read->fd, &read->binding, EILSEQ))
			return CLUSTER_CLOG_COLD_FAILED;
		read->phase = CLOG_COLD_FRAME;
		return CLUSTER_CLOG_COLD_MORE;
	}
	if (phase == CLOG_COLD_FRAME)
	{
		uint64		pos = read->offset + read->frame_read;
		Size		to_boundary = CLUSTER_CLOG_PAGE_BYTES - pos % CLUSTER_CLOG_PAGE_BYTES;
		Size		length = Min(sizeof(read->frame) - read->frame_read, to_boundary);

		if (!clog_storage_read(read->fd, read->frame + read->frame_read, length, (off_t) pos))
			return CLUSTER_CLOG_COLD_FAILED;
		read->frame_read += length;
		read->phase = read->frame_read == sizeof(read->frame) ? CLOG_COLD_RECHECK : CLOG_COLD_FRAME;
		return CLUSTER_CLOG_COLD_MORE;
	}
	if (!clog_storage_check_header(read->fd, &read->binding, EIO) ||
		!clog_storage_same_file(read))
		return CLUSTER_CLOG_COLD_FAILED;
	/* The common codec validates the entire frame before changing either output. */
	if (!cluster_clog_file_page_decode_v2(&read->binding, read->logical_page,
										  read->frame, sizeof(read->frame),
										  page_out, payload_out, payload_length))
	{
		errno = EILSEQ;
		return CLUSTER_CLOG_COLD_FAILED;
	}
	return CLUSTER_CLOG_COLD_READY;
}

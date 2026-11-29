/* Explicit complete registry bytes; never native struct overlays or authority. */
#ifdef FRONTEND
#include "postgres_fe.h"
#else
#include "postgres.h"
#endif
#include "common/cluster_recovery_registry.h"
#include "common/cluster_recovery_reservations.h"
#include "cluster/cluster_recovery_coverage_format.h"
#include "cluster/cluster_recovery_debt_format.h"
#include "sha2_int.h"
#include "port/pg_crc32c.h"

static bool overlap(const void *a, Size na, const void *b, Size nb)
{
	uintptr_t x = (uintptr_t)a, y = (uintptr_t)b;
	return a && b && na && nb && (x <= y ? y - x < na : x - y < nb);
}
static bool nonzero(const uint8 *p, Size n)
{
	for (Size i = 0; i < n; i++)
		if (p[i])
			return true;
	return false;
}
static bool counter(uint64 n)
{
	return n && n != UINT64_MAX;
}
static void put(uint8 *p, Size o, uint64 n, unsigned w)
{
	for (unsigned i = 0; i < w; i++)
		p[o + i] = (uint8)(n >> (8 * (w - i - 1)));
}
static uint64 get(const uint8 *p, Size o, unsigned w)
{
	uint64 n = 0;
	for (unsigned i = 0; i < w; i++)
		n = (n << 8) | p[o + i];
	return n;
}
static uint32 crc(const uint8 *p, Size n)
{
	pg_crc32c c;
	INIT_CRC32C(c);
	COMP_CRC32C(c, p, n);
	FIN_CRC32C(c);
	return c;
}
static bool sha(const uint8 *p, Size n, uint8 out[32])
{
	pg_sha256_ctx ctx;
	pg_sha256_init(&ctx);
	pg_sha256_update(&ctx, p, n);
	pg_sha256_final(&ctx, out);
	return true;
}
static bool extend(Size *n, uint64 count, Size width, Size budget)
{
	if (*n > budget || count > (budget - *n) / width)
		return false;
	*n += (Size)count * width;
	return true;
}
static bool dimensions_width(const ClusterRecoveryRegistryV2 *r, Size budget, Size *n, Size file_bytes)
{
	Size size = 256;
	const ClusterRecoveryCheckpointCoverageV2 *c;
	if (!r || !(c = &r->coverage)->sources || !c->files || !c->source_count || !c->file_count ||
		c->source_count > SIZE_MAX / sizeof(*c->sources) ||
		c->file_count > SIZE_MAX / sizeof(*c->files) ||
		!extend(&size, c->source_count, 288, budget) || !extend(&size, c->file_count, file_bytes, budget))
		return false;
	for (uint64 i = 0; i < c->file_count; i++)
		if (!c->files[i].sources || !c->files[i].source_count ||
			c->files[i].source_count > c->source_count ||
			c->files[i].source_count > SIZE_MAX / sizeof(*c->files[i].sources) ||
			!extend(&size, c->files[i].source_count, 24, budget))
			return false;
	*n = size;
	return true;
}
/* Selection is made from caller-owned records only after the complete
 * minimum-width bounds check; a decoder selects from exact family bytes. */
static Size file_record_bytes(const ClusterRecoveryRegistryV2 *r)
{
	if (r->coverage_format_version == 2)
		return CLUSTER_RECOVERY_CHECKPOINT_FILE_V2_BYTES;
	if (r->coverage_format_version == CLUSTER_RECOVERY_COVERAGE_FORMAT_VERSION_V4)
		return CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES;
	if (r->coverage_format_version) return 0;
	for (uint64 i = 0; i < r->coverage.file_count; i++)
		if (nonzero(r->coverage.files[i].creation_batch_uuid, 16))
			return CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES;
	return CLUSTER_RECOVERY_CHECKPOINT_FILE_V2_BYTES;
}
static bool dimensions(const ClusterRecoveryRegistryV2 *r, Size budget, Size *n)
{
	Size base;
	if (!dimensions_width(r, budget, &base, CLUSTER_RECOVERY_CHECKPOINT_FILE_V2_BYTES))
		return false;
	return file_record_bytes(r) != 0
		&& dimensions_width(r, budget, n, file_record_bytes(r));
}
static Size family_width(const uint8 *p, bool reference)
{
	if (!p) return 0;
	if (!memcmp(p, reference ? "PRCREF2\0" : "PRCREG2\0", 8)
		&& get(p, 8, 4) == CLUSTER_RECOVERY_FORMAT_ID_V2 && get(p, 12, 4) == 2)
		return CLUSTER_RECOVERY_CHECKPOINT_FILE_V2_BYTES;
	if (!memcmp(p, reference ? CLUSTER_RECOVERY_COVERAGE_ROOT_REFERENCE_MAGIC_V4
			: CLUSTER_RECOVERY_COVERAGE_HEADER_MAGIC_V4, 8)
		&& cluster_recovery_coverage_format_registered_v4(get(p, 8, 4), get(p, 12, 4),
			CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES, CATALOG_VERSION_NO))
		return CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES;
	return 0;
}
static void source_bytes(const ClusterRecoveryCheckpointSourceV2 *s, uint8 p[288])
{
	const ClusterControlRootIdentity *id = &s->source.claim.identity;
	const CheckPoint *cp = &s->checkpoint;
	memset(p, 0, 288);
	put(p, 0, id->system_identifier, 8);
	memcpy(p + 8, id->storage_uuid, 16);
	memcpy(p + 24, id->authority_uuid, 16);
	put(p, 40, id->origin_thread_id, 2);
	put(p, 44, id->origin_node_id, 4);
	put(p, 48, id->thread_claim_created_at, 8);
	put(p, 56, id->thread_claim_crc32c, 4);
	put(p, 64, id->origin_owner_incarnation, 8);
	put(p, 72, id->root_lineage_seq, 8);
	put(p, 80, s->source.claim.database_incarnation, 8);
	put(p, 88, s->source.claim.max_config_generation, 8);
	memcpy(p + 96, s->source.claim.claim_sha256, 32);
	put(p, 128, s->source.timeline, 4);
	put(p, 136, cp->redo, 8);
	put(p, 144, cp->ThisTimeLineID, 4);
	put(p, 148, cp->PrevTimeLineID, 4);
	p[152] = cp->fullPageWrites ? 1 : 0;
	put(p, 160, U64FromFullTransactionId(cp->nextXid), 8);
	put(p, 168, cp->nextOid, 4);
	put(p, 172, cp->nextMulti, 4);
	put(p, 176, cp->nextMultiOffset, 4);
	put(p, 180, cp->oldestXid, 4);
	put(p, 184, cp->oldestXidDB, 4);
	put(p, 188, cp->oldestMulti, 4);
	put(p, 192, cp->oldestMultiDB, 4);
	put(p, 200, (uint64)cp->time, 8);
	put(p, 208, cp->oldestCommitTsXid, 4);
	put(p, 212, cp->newestCommitTsXid, 4);
	put(p, 216, cp->oldestActiveXid, 4);
	put(p, 224, s->checkpoint_start, 8);
	put(p, 232, s->checkpoint_end, 8);
	put(p, 240, s->redo_start, 8);
	put(p, 248, s->replay_end, 8);
	put(p, 256, U64FromFullTransactionId(s->native_floor), 8);
	put(p, 264, U64FromFullTransactionId(s->post_flush_issued), 8);
	put(p, 272, U64FromFullTransactionId(s->next_full_xid), 8);
	put(p, 280, s->oldest_clog_xid, 4);
	p[284] = s->local_bounds_observed ? 1 : 0;
}
/* Bounds and complete-key checks precede allocation/output or any I/O. */
/* File birth registration stays immutable across later complete registries. */
static bool valid_width(const ClusterRecoveryRegistryV2 *r, Size n, Size file_bytes)
{
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	uint8 a[288], b[288], id[128], prior[128];
	Size actual;
	if ((r->coverage_format_version && file_record_bytes(r) != file_bytes)
		|| !dimensions_width(r, n, &actual, file_bytes) || actual != n || !counter(r->system_identifier) ||
		!counter(r->database_incarnation) || !counter(r->redo_branch_generation) ||
		!nonzero(r->storage_uuid, 16) || !nonzero(r->redo_branch_uuid, 16) ||
		!counter(c->control_generation) || !counter(c->registration_generation) ||
		!counter(c->checkpoint_generation) || !counter(c->commit_generation))
		return false;
	for (uint64 i = 0; i < c->source_count; i++)
	{
		const ClusterRecoveryCheckpointSourceV2 *s = &c->sources[i];
		const ClusterControlRootIdentity *key = &s->source.claim.identity;
		if (key->system_identifier != r->system_identifier ||
			memcmp(key->storage_uuid, r->storage_uuid, 16) ||
			s->source.claim.database_incarnation != r->database_incarnation ||
			key->origin_node_id < 0 || key->origin_node_id >= 128 ||
			key->origin_thread_id != key->origin_node_id + 1 || key->reserved42 ||
			key->reserved60 || !counter(key->origin_owner_incarnation) ||
			!counter(key->root_lineage_seq) || key->thread_claim_created_at == 0 ||
			!nonzero(key->authority_uuid, 16) || !counter(s->source.claim.max_config_generation) ||
			!nonzero(s->source.claim.claim_sha256, 32) || !s->source.timeline ||
			s->checkpoint_start >= s->checkpoint_end || s->redo_start > s->replay_end ||
			s->checkpoint_end > s->replay_end ||
			(!s->local_bounds_observed &&
			 (U64FromFullTransactionId(s->next_full_xid) || s->oldest_clog_xid)))
			return false;
		source_bytes(s, a);
		for (uint64 j = 0; j < i; j++)
		{
			source_bytes(&c->sources[j], b);
			if (!memcmp(a, b, 136))
				return false;
		}
	}
	for (uint64 i = 0; i < c->file_count; i++)
	{
		const ClusterRecoveryCheckpointFileV2 *f = &c->files[i];
		uint64 copies = 0;
		if ((file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V2_BYTES
			 && nonzero(f->creation_batch_uuid, 16)) ||
			!cluster_recovery_file_identity_encode_v2(&f->identity, id, 128) ||
			f->identity.system_identifier != r->system_identifier ||
			f->identity.database_incarnation != r->database_incarnation ||
			memcmp(f->identity.storage_uuid, r->storage_uuid, 16) ||
			memcmp(f->identity.redo_branch_uuid, r->redo_branch_uuid, 16) ||
			f->identity.redo_branch_generation != r->redo_branch_generation ||
			f->identity.registration_generation > c->registration_generation || !f->synced_bytes ||
			!f->page_count || f->first_page > UINT64_MAX - f->page_count || !f->copy_count ||
			f->copy_index >= f->copy_count || !nonzero(f->image_digest, 32) ||
			f->source_count > c->source_count)
			return false;
		for (uint64 j = 0; j < c->file_count; j++)
		{
			if (!cluster_recovery_file_identity_encode_v2(&c->files[j].identity, prior, 128))
				return false;
			if (!memcmp(id, prior, 128))
			{
				if (memcmp(c->files[j].creation_batch_uuid, f->creation_batch_uuid, 16) ||
					c->files[j].copy_count != f->copy_count ||
					(i != j && c->files[j].copy_index == f->copy_index))
					return false;
				copies++;
			}
		}
		if (copies != f->copy_count)
			return false;
		for (uint64 j = 0; j < f->source_count; j++)
		{
			const ClusterRecoveryCheckpointFileSourceV2 *v = &f->sources[j];
			const ClusterRecoveryCheckpointSourceV2 *s;
			if (v->source_index >= c->source_count)
				return false;
			s = &c->sources[v->source_index];
			if (v->redo_start > v->replay_end || v->redo_start < s->redo_start ||
				v->replay_end > s->replay_end)
				return false;
			for (uint64 k = 0; k < j; k++)
				if (f->sources[k].source_index == v->source_index)
					return false;
		}
	}
	return true;
}
static bool valid(const ClusterRecoveryRegistryV2 *r, Size n)
{
	Size actual;
	return dimensions(r, n, &actual) && actual == n
		&& valid_width(r, n, file_record_bytes(r));
}
static bool aliases(const ClusterRecoveryRegistryV2 *r, const void *out, Size n)
{
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	if (overlap(r, sizeof(*r), out, n) ||
		overlap(c->sources, c->source_count * sizeof(*c->sources), out, n) ||
		overlap(c->files, c->file_count * sizeof(*c->files), out, n))
		return true;
	for (uint64 i = 0; i < c->file_count; i++)
		if (overlap(c->files[i].sources, c->files[i].source_count * sizeof(*c->files[i].sources),
					out, n))
			return true;
	return false;
}
bool cluster_recovery_registry_size_v2(const ClusterRecoveryRegistryV2 *r, Size budget, Size *n)
{
	Size size;
	if (!n || !dimensions(r, budget, &size) || aliases(r, n, sizeof(*n)) || !valid(r, size))
		return false;
	*n = size;
	return true;
}
static bool build(const ClusterRecoveryRegistryV2 *r, uint8 *p, Size n, uint8 ref[128],
	Size file_bytes)
{
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	Size file = 256 + c->source_count * 288, interval = file + c->file_count * file_bytes, at = interval;
	uint64 first = 0;
	memset(p, 0, n);
	memset(ref, 0, 128);
	memcpy(p, file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES
		? CLUSTER_RECOVERY_COVERAGE_HEADER_MAGIC_V4 : "PRCREG2\0", 8);
	put(p, 8, file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES
		? CLUSTER_RECOVERY_COVERAGE_FORMAT_ID_V4 : CLUSTER_RECOVERY_FORMAT_ID_V2, 4);
	put(p, 12, file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES
		? CLUSTER_RECOVERY_COVERAGE_FORMAT_VERSION_V4 : 2, 4);
	put(p, 16, 256, 4);
	put(p, 24, r->system_identifier, 8);
	put(p, 32, r->database_incarnation, 8);
	memcpy(p + 40, r->storage_uuid, 16);
	memcpy(p + 56, r->redo_branch_uuid, 16);
	put(p, 72, r->redo_branch_generation, 8);
	put(p, 80, c->control_generation, 8);
	put(p, 88, c->registration_generation, 8);
	put(p, 96, c->checkpoint_generation, 8);
	put(p, 104, c->commit_generation, 8);
	put(p, 112, c->source_count, 8);
	put(p, 120, c->file_count, 8);
	put(p, 128, (n - interval) / 24, 8);
	put(p, 136, 256, 8);
	put(p, 144, file, 8);
	put(p, 152, interval, 8);
	put(p, 160, n, 8);
	for (uint64 i = 0; i < c->source_count; i++)
		source_bytes(&c->sources[i], p + 256 + i * 288);
	for (uint64 i = 0; i < c->file_count; i++)
	{
		const ClusterRecoveryCheckpointFileV2 *f = &c->files[i];
		uint8 *q = p + file + i * file_bytes;
		if (!cluster_recovery_file_identity_encode_v2(&f->identity, q, 128))
			return false;
		put(q, 128, f->synced_bytes, 8);
		put(q, 136, f->first_page, 8);
		put(q, 144, f->page_count, 8);
		put(q, 152, f->copy_index, 4);
		put(q, 156, f->copy_count, 4);
		memcpy(q + 160, f->image_digest, 32);
		put(q, 192, f->source_count, 8);
		put(q, 200, first, 8);
		if (file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES)
			memcpy(q + CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_CREATION_BATCH_UUID_OFFSET,
				f->creation_batch_uuid, 16);
		first += f->source_count;
		for (uint64 j = 0; j < f->source_count; j++, at += 24)
		{
			put(p, at, f->sources[j].source_index, 8);
			put(p, at + 8, f->sources[j].redo_start, 8);
			put(p, at + 16, f->sources[j].replay_end, 8);
		}
	}
	if (!sha(p + 256, file - 256, p + 168) || !sha(p + file, n - file, p + 200))
		return false;
	put(p, 232, crc(p + 256, n - 256), 4);
	put(p, 236, crc(p, 256), 4);
	memcpy(ref, file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES
		? CLUSTER_RECOVERY_COVERAGE_ROOT_REFERENCE_MAGIC_V4 : "PRCREF2\0", 8);
	put(ref, 8, get(p, 8, 4), 4);
	put(ref, 12, get(p, 12, 4), 4);
	memcpy(ref + 16, p + 80, 32);
	put(ref, 48, n, 8);
	put(ref, 56, c->source_count, 8);
	put(ref, 64, c->file_count, 8);
	if (!sha(p, n, ref + 72))
		return false;
	put(ref, 104, crc(ref, 128), 4);
	return true;
}
bool cluster_recovery_registry_encode_v2(const ClusterRecoveryRegistryV2 *r, uint8 *out, Size n,
										 uint8 ref[128])
{
	uint8 *tmp, reference[128];
	bool ok;
	if (!out || !ref || !r || !valid(r, n) || aliases(r, out, n) || aliases(r, ref, 128) ||
		overlap(out, n, ref, 128))
		return false;
	tmp = malloc(n);
	if (!tmp)
		return false;
	ok = build(r, tmp, n, reference, file_record_bytes(r));
	if (ok)
	{
		memcpy(out, tmp, n);
		memcpy(ref, reference, 128);
	}
	free(tmp);
	return ok;
}
bool cluster_recovery_registry_reference_valid_v2(const uint8 ref[128])
{
	uint8 tmp[128];
	Size minimum = 256, file_bytes = family_width(ref, true);
	uint64 size;
	if (!file_bytes || nonzero(ref + 108, 20) || !nonzero(ref + 72, 32))
		return false;
	for (int i = 16; i < 48; i += 8)
		if (!counter(get(ref, i, 8)))
			return false;
	size = get(ref, 48, 8);
	if (size > SIZE_MAX || !get(ref, 56, 8) || !get(ref, 64, 8) ||
		!extend(&minimum, get(ref, 56, 8), 288, (Size)size) ||
		!extend(&minimum, get(ref, 64, 8), file_bytes + 24, (Size)size))
		return false;
	memcpy(tmp, ref, 128);
	memset(tmp + 104, 0, 4);
	return get(ref, 104, 4) == crc(tmp, 128);
}
bool cluster_recovery_registry_matches_v2(const uint8 *p, Size n,
										  const ClusterRecoveryRegistryV2 *r, const uint8 ref[128])
{
	uint8 *expected, reference[128];
	Size file_bytes = family_width(ref, true);
	bool ok;
	if (!p || !r || !cluster_recovery_registry_reference_valid_v2(ref) || n < 256
		|| family_width(p, false) != file_bytes || !valid_width(r, n, file_bytes) ||
		aliases(r, p, n) || aliases(r, ref, 128) || overlap(p, n, ref, 128))
		return false;
	expected = malloc(n);
	if (!expected)
		return false;
	ok =
		build(r, expected, n, reference, file_bytes) && !memcmp(p, expected, n) && !memcmp(ref, reference, 128);
	free(expected);
	return ok;
}

struct ClusterRecoveryRegistryDecodedV2 {
	ClusterRecoveryRegistryV2 registry;
	ClusterRecoveryCheckpointSourceV2 *sources;
	ClusterRecoveryCheckpointFileV2 *files;
	ClusterRecoveryCheckpointFileSourceV2 *intervals;
};
const ClusterRecoveryRegistryV2 *
cluster_recovery_registry_view_v2(const ClusterRecoveryRegistryDecodedV2 *d)
{
	return d ? &d->registry : NULL;
}
void
cluster_recovery_registry_destroy_v2(ClusterRecoveryRegistryDecodedV2 **owner)
{
	ClusterRecoveryRegistryDecodedV2 *d;
	if (!owner || !(d = *owner))
		return;
	*owner = NULL;
	free(d->intervals);
	free(d->files);
	free(d->sources);
	memset(d, 0, sizeof(*d));
	free(d);
}
static void
decode_source(const uint8 *p, ClusterRecoveryCheckpointSourceV2 *s)
{
	ClusterControlRootIdentity *id = &s->source.claim.identity;
	CheckPoint *c = &s->checkpoint;
	id->system_identifier = get(p, 0, 8);
	memcpy(id->storage_uuid, p + 8, 16);
	memcpy(id->authority_uuid, p + 24, 16);
	id->origin_thread_id = get(p, 40, 2);
	id->origin_node_id = (int32)get(p, 44, 4);
	id->thread_claim_created_at = get(p, 48, 8);
	id->thread_claim_crc32c = get(p, 56, 4);
	id->origin_owner_incarnation = get(p, 64, 8);
	id->root_lineage_seq = get(p, 72, 8);
	s->source.claim.database_incarnation = get(p, 80, 8);
	s->source.claim.max_config_generation = get(p, 88, 8);
	memcpy(s->source.claim.claim_sha256, p + 96, 32);
	s->source.timeline = get(p, 128, 4);
	c->redo = get(p, 136, 8);
	c->ThisTimeLineID = get(p, 144, 4);
	c->PrevTimeLineID = get(p, 148, 4);
	c->fullPageWrites = p[152] != 0;
	c->nextXid = FullTransactionIdFromU64(get(p, 160, 8));
	c->nextOid = get(p, 168, 4);
	c->nextMulti = get(p, 172, 4);
	c->nextMultiOffset = get(p, 176, 4);
	c->oldestXid = get(p, 180, 4);
	c->oldestXidDB = get(p, 184, 4);
	c->oldestMulti = get(p, 188, 4);
	c->oldestMultiDB = get(p, 192, 4);
	c->time = (int64)get(p, 200, 8);
	c->oldestCommitTsXid = get(p, 208, 4);
	c->newestCommitTsXid = get(p, 212, 4);
	c->oldestActiveXid = get(p, 216, 4);
	s->checkpoint_start = get(p, 224, 8);
	s->checkpoint_end = get(p, 232, 8);
	s->redo_start = get(p, 240, 8);
	s->replay_end = get(p, 248, 8);
	s->native_floor = FullTransactionIdFromU64(get(p, 256, 8));
	s->post_flush_issued = FullTransactionIdFromU64(get(p, 264, 8));
	s->next_full_xid = FullTransactionIdFromU64(get(p, 272, 8));
	s->oldest_clog_xid = get(p, 280, 4);
	s->local_bounds_observed = p[284] != 0;
}
bool
cluster_recovery_registry_decode_v2(const uint8 *p, Size n, const uint8 ref[128], Size budget,
									ClusterRecoveryRegistryDecodedV2 **out)
{
	ClusterRecoveryRegistryDecodedV2 *d = NULL;
	ClusterRecoveryRegistryV2 *r;
	uint64 ns, nf, ni, first = 0;
	Size file = 256, interval, file_bytes;
	bool ok = false;
	if (!out || !p || !ref || n < 256 || n > budget || overlap(p, n, out, sizeof(*out))
		|| overlap(ref, 128, out, sizeof(*out)) || *out
		|| !cluster_recovery_registry_reference_valid_v2(ref) || get(ref, 48, 8) != n)
		return false;
	file_bytes = family_width(ref, true);
	if (!file_bytes || family_width(p, false) != file_bytes) return false;
	ns = get(p, 112, 8);
	nf = get(p, 120, 8);
	ni = get(p, 128, 8);
	if (!ns || !nf || !ni || ns != get(ref, 56, 8) || nf != get(ref, 64, 8)
		|| !extend(&file, ns, 288, n) || !(interval = file) || !extend(&interval, nf, file_bytes, n)
		|| ni != (n - interval) / 24 || (n - interval) % 24 || get(p, 136, 8) != 256
		|| get(p, 144, 8) != file || get(p, 152, 8) != interval
		|| ns > SIZE_MAX / sizeof(*d->sources) || nf > SIZE_MAX / sizeof(*d->files)
		|| ni > SIZE_MAX / sizeof(*d->intervals))
		return false;
	d = calloc(1, sizeof(*d));
	if (!d)
		return false;
	d->sources = calloc(ns, sizeof(*d->sources));
	d->files = calloc(nf, sizeof(*d->files));
	d->intervals = calloc(ni, sizeof(*d->intervals));
	if (!d->sources || !d->files || !d->intervals)
		goto done;
	r = &d->registry;
	r->coverage_format_version = (uint32)get(p, 12, 4);
	r->system_identifier = get(p, 24, 8);
	r->database_incarnation = get(p, 32, 8);
	memcpy(r->storage_uuid, p + 40, 16);
	memcpy(r->redo_branch_uuid, p + 56, 16);
	r->redo_branch_generation = get(p, 72, 8);
	r->coverage.control_generation = get(p, 80, 8);
	r->coverage.registration_generation = get(p, 88, 8);
	r->coverage.checkpoint_generation = get(p, 96, 8);
	r->coverage.commit_generation = get(p, 104, 8);
	r->coverage.sources = d->sources;
	r->coverage.source_count = ns;
	r->coverage.files = d->files;
	r->coverage.file_count = nf;
	for (uint64 i = 0; i < ns; i++)
		decode_source(p + 256 + i * 288, &d->sources[i]);
	for (uint64 i = 0; i < ni; i++) {
		const uint8 *v = p + interval + i * 24;
		d->intervals[i].source_index = get(v, 0, 8);
		d->intervals[i].redo_start = get(v, 8, 8);
		d->intervals[i].replay_end = get(v, 16, 8);
	}
	for (uint64 i = 0; i < nf; i++) {
		ClusterRecoveryCheckpointFileV2 *f = &d->files[i];
		const uint8 *q = p + file + i * file_bytes;
		uint64 count = get(q, 192, 8);
		if (!cluster_recovery_file_identity_decode_v2(q, 128, &f->identity) || !count || count > ns
			|| first > ni || count > ni - first || get(q, 200, 8) != first)
			goto done;
		f->synced_bytes = get(q, 128, 8);
		f->first_page = get(q, 136, 8);
		f->page_count = get(q, 144, 8);
		f->copy_index = get(q, 152, 4);
		f->copy_count = get(q, 156, 4);
		memcpy(f->image_digest, q + 160, 32);
		if (file_bytes == CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_BYTES)
			memcpy(f->creation_batch_uuid,
				q + CLUSTER_RECOVERY_CHECKPOINT_FILE_V4_CREATION_BATCH_UUID_OFFSET, 16);
		f->source_count = count;
		f->sources = d->intervals + first;
		first += count;
	}
	/* Original validator + complete re-encoding catches every reserved byte,
	 * boolean, duplicate/copy/interval error, count, digest and CRC, not a prefix. */
	ok = first == ni && cluster_recovery_registry_matches_v2(p, n, r, ref);
	if (ok) {
		memcpy(r->coverage.source_set_digest, p + 168, 32);
		memcpy(r->coverage.file_set_digest, p + 200, 32);
		*out = d;
		d = NULL;
	}
done:
	cluster_recovery_registry_destroy_v2(&d);
	return ok;
}

#ifdef WIN32
bool cluster_recovery_registry_create_v2(int d, const ClusterRecoveryRegistryV2 *r, Size b,
										 uint8 ref[128])
{
	return false;
}
bool cluster_recovery_registry_read_v2(int d, const ClusterRecoveryRegistryV2 *r,
									   const uint8 ref[128], Size b)
{
	return false;
}
bool
cluster_recovery_registry_load_selected_v2(int d, const uint8 ref[128], Size b,
										   ClusterRecoveryRegistryDecodedV2 **out)
{
	return false;
}
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#ifndef FRONTEND
#include "miscadmin.h"
#include "storage/fd.h"
#endif
static int registry_sync(int fd)
{
#ifdef FRONTEND
	return fsync(fd);
#else
	return enableFsync ? pg_fsync(fd) : -1;
#endif
}
static bool directory_safe(int fd)
{
	struct stat st;
	return fstat(fd, &st) == 0 && S_ISDIR(st.st_mode) && st.st_uid == geteuid() &&
		   !(st.st_mode & 0022);
}
static bool same_stat(const struct stat *a, const struct stat *b)
{
	return a->st_dev == b->st_dev && a->st_ino == b->st_ino && a->st_mode == b->st_mode &&
		   a->st_nlink == b->st_nlink && a->st_uid == b->st_uid && a->st_size == b->st_size &&
		   a->st_mtime == b->st_mtime && a->st_ctime == b->st_ctime;
}
static bool current_file(int dir, const char *name, int fd, Size n)
{
	struct stat a, b;
	return fstat(fd, &a) == 0 && fstatat(dir, name, &b, AT_SYMLINK_NOFOLLOW) == 0 &&
		   S_ISREG(a.st_mode) && a.st_nlink == 1 && a.st_uid == geteuid() && !(a.st_mode & 0022) &&
		   a.st_size >= 0 && (uint64)a.st_size == n && same_stat(&a, &b);
}
static bool current_directory(int global, int dir)
{
	struct stat a, b;
	return directory_safe(global) && directory_safe(dir) && fstat(dir, &a) == 0 &&
		   fstatat(global, "pgrac_recovery_registry", &b, AT_SYMLINK_NOFOLLOW) == 0 &&
		   same_stat(&a, &b);
}
static void registry_name(const uint8 ref[128], char name[56])
{
	snprintf(name, 56, "%016llx-%016llx-%016llx.v2", (unsigned long long)get(ref, 24, 8),
			 (unsigned long long)get(ref, 32, 8), (unsigned long long)get(ref, 40, 8));
}
static bool exact_io(int fd, uint8 *bytes, Size n, bool writing)
{
	Size done = 0;
	while (done < n)
	{
		Size amount = Min(n - done, (Size)1024 * 1024);
		ssize_t moved = writing ? pwrite(fd, bytes + done, amount, (off_t)done)
								: pread(fd, bytes + done, amount, (off_t)done);
		if (moved < 0 && errno == EINTR)
			continue;
		if (moved <= 0)
			return false;
		done += (Size)moved;
	}
	return true;
}
typedef enum RegistryFileMode
{
	REGISTRY_FILE_READ,
	REGISTRY_FILE_CREATE,
	REGISTRY_FILE_STAGE_OPEN
} RegistryFileMode;

/* Existing general creators stay exclusive. Only an OPEN retry may sync an
 * already complete, byte-identical object, through a read-only descriptor. */
static bool
registry_materialize_file(int global, int dir, const char *name, uint8 *bytes, Size length,
						  uint8 *readback, RegistryFileMode mode, int *fd)
{
	int flags = O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY;

	*fd = openat(dir, name, O_RDWR | O_CREAT | O_EXCL | flags, 0600);
	if (*fd >= 0) {
		if (!current_file(dir, name, *fd, 0) || !exact_io(*fd, bytes, length, true))
			return false;
	} else {
		if (mode != REGISTRY_FILE_STAGE_OPEN || errno != EEXIST)
			return false;
		*fd = openat(dir, name, O_RDONLY | flags);
		if (*fd < 0 || !current_file(dir, name, *fd, length) ||
			!exact_io(*fd, readback, length, false) || memcmp(readback, bytes, length) ||
			!current_file(dir, name, *fd, length))
			return false;
	}
	return registry_sync(*fd) == 0 && registry_sync(dir) == 0 && registry_sync(global) == 0;
}

static bool registry_io(int global, const ClusterRecoveryRegistryV2 *r, Size budget,
						const uint8 *selected, uint8 *output, RegistryFileMode mode)
{
	int dir = -1, fd = -1;
	Size n;
	uint8 *bytes = NULL, *readback = NULL, ref[128];
	char name[56];
	bool writing = mode != REGISTRY_FILE_READ;
	bool ok = false;
	struct stat before, after;
	if (!r || !cluster_recovery_registry_size_v2(r, budget, &n) || n > PG_INT64_MAX ||
		(writing && (!output || aliases(r, output, 128))) ||
		(!writing && (!selected || aliases(r, selected, 128))) || !directory_safe(global))
		return false;
	bytes = malloc(n);
	readback = malloc(n);
	if (!bytes || !readback || !build(r, bytes, n, ref, file_record_bytes(r)) || (!writing && memcmp(ref, selected, 128)))
		goto done;
	if (mode == REGISTRY_FILE_CREATE && mkdirat(global, "pgrac_recovery_registry", 0700) != 0 && errno != EEXIST)
		goto done;
	dir =
		openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
	if (dir < 0 || !current_directory(global, dir))
		goto done;
	registry_name(ref, name);
	if (writing) {
		if (!registry_materialize_file(global, dir, name, bytes, n, readback, mode, &fd))
			goto done;
	} else {
		fd = openat(dir, name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
		if (fd < 0)
			goto done;
	}
	if (!current_file(dir, name, fd, n) || fstat(fd, &before) != 0)
		goto done;
	/* Independent complete readback twice, retaining the same exact descriptor. */
	for (int pass = 0; pass < 2; pass++)
		if (!exact_io(fd, readback, n, false) || memcmp(readback, bytes, n) ||
			!current_file(dir, name, fd, n) || fstat(fd, &after) != 0 ||
			!same_stat(&before, &after))
			goto done;
	ok = current_directory(global, dir) &&
		 cluster_recovery_registry_matches_v2(readback, n, r, ref) &&
		 (!selected || !memcmp(selected, ref, 128));
done:
	if (fd >= 0 && close(fd) != 0)
		ok = false;
	if (ok)
	{
		struct stat named;
		ok = fstatat(dir, name, &named, AT_SYMLINK_NOFOLLOW) == 0 && same_stat(&before, &named) &&
			 current_directory(global, dir) &&
			 cluster_recovery_registry_matches_v2(readback, n, r, ref);
	}
	if (dir >= 0 && close(dir) != 0)
		ok = false;
	if (ok && output)
		memcpy(output, ref, 128);
	free(readback);
	free(bytes);
	return ok;
}
bool cluster_recovery_registry_create_v2(int global, const ClusterRecoveryRegistryV2 *r,
										 Size budget, uint8 ref[128])
{
	return registry_io(global, r, budget, NULL, ref, REGISTRY_FILE_CREATE);
}
bool cluster_recovery_registry_read_v2(int global, const ClusterRecoveryRegistryV2 *r,
									   const uint8 ref[128], Size budget)
{
	return registry_io(global, r, budget, ref, NULL, REGISTRY_FILE_READ);
}
bool
cluster_recovery_registry_load_selected_v2(int global, const uint8 ref[128], Size budget,
										   ClusterRecoveryRegistryDecodedV2 **out)
{
	int dir = -1, fd = -1;
	Size n;
	bool ok = false;
	uint8 *bytes = NULL, *again = NULL;
	char name[56];
	struct stat before, after;
	ClusterRecoveryRegistryDecodedV2 *decoded = NULL;
	if (!out || !ref || overlap(ref, 128, out, sizeof(*out)) || *out
		|| !cluster_recovery_registry_reference_valid_v2(ref) || get(ref, 48, 8) > budget
		|| get(ref, 48, 8) > PG_INT64_MAX || !directory_safe(global))
		return false;
	n = (Size)get(ref, 48, 8);
	bytes = malloc(n);
	again = malloc(n);
	if (!bytes || !again)
		goto done;
	dir = openat(global, "pgrac_recovery_registry",
				 O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
	if (dir < 0 || !current_directory(global, dir))
		goto done;
	registry_name(ref, name);
	fd = openat(dir, name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
	if (fd < 0 || !current_file(dir, name, fd, n) || fstat(fd, &before)
		|| !exact_io(fd, bytes, n, false) || !exact_io(fd, again, n, false)
		|| memcmp(bytes, again, n) || !current_file(dir, name, fd, n) || fstat(fd, &after)
		|| !same_stat(&before, &after) || !current_directory(global, dir)
		|| !cluster_recovery_registry_decode_v2(bytes, n, ref, budget, &decoded))
		goto done;
	ok = true;
done:
	if (fd >= 0 && close(fd))
		ok = false;
	if (ok)
		ok = fstatat(dir, name, &after, AT_SYMLINK_NOFOLLOW) == 0 && same_stat(&before, &after)
			 && current_directory(global, dir);
	if (dir >= 0 && close(dir))
		ok = false;
	if (ok) {
		*out = decoded;
		decoded = NULL;
	}
	cluster_recovery_registry_destroy_v2(&decoded);
	free(again);
	free(bytes);
	return ok;
}
#endif

/* V3 embeds the unchanged complete coverage codec and adds a disjoint vector. */
static bool reservation_key_equal(const ClusterRecoveryFileIdentityV2 *a,
								  const ClusterRecoveryFileIdentityV2 *b)
{
	return a->kind == b->kind && a->origin == b->origin &&
		a->database_oid == b->database_oid && a->tablespace_oid == b->tablespace_oid &&
		a->object_id == b->object_id;
}
static bool dimensions_v3(const ClusterRecoveryRegistryV3 *r, Size budget, Size *n, Size *coverage)
{
	Size size = 256, old;
	if (!r || (r->reservation_count && !r->reservations) ||
		r->reservation_count > SIZE_MAX / sizeof(*r->reservations) || budget < size ||
		!cluster_recovery_registry_size_v2(&r->available, budget - size, &old) ||
		!extend(&size, old, 1, budget) ||
		!extend(&size, r->reservation_count, 256, budget))
		return false;
	*n = size;
	*coverage = old;
	return true;
}
static bool valid_v3(const ClusterRecoveryRegistryV3 *r, Size budget, Size *n, Size *coverage)
{
	const ClusterRecoveryRegistryV2 *a;
	uint8 bytes[128], prior[128];
	if (!dimensions_v3(r, budget, n, coverage) ||
		!cluster_recovery_registry_reservation_format_registered_v1(
			CLUSTER_RECOVERY_REGISTRY_RESERVATION_FORMAT_ID_V1,
			CLUSTER_RECOVERY_REGISTRY_WITH_RESERVATIONS_VERSION,
			CLUSTER_RECOVERY_REGISTRY_RESERVATION_RECORD_VERSION_V1, r->catalog_version))
		return false;
	a = &r->available;
	/* Multiple physical copies may share one identity, never two identities
	 * at the same logical address in one available vector. */
	for (uint64 i = 0; i < a->coverage.file_count; i++)
		for (uint64 j = 0; j < i; j++)
			if (reservation_key_equal(&a->coverage.files[i].identity, &a->coverage.files[j].identity) &&
				(!cluster_recovery_file_identity_encode_v2(&a->coverage.files[i].identity, bytes, 128) ||
				 !cluster_recovery_file_identity_encode_v2(&a->coverage.files[j].identity, prior, 128) ||
				 memcmp(bytes, prior, 128)))
				return false;
	for (uint64 i = 0; i < r->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *v = &r->reservations[i];
		const ClusterRecoveryFileIdentityV2 *id = &v->expected;
		const ClusterControlRootIdentity *owner = &v->creation_owner;
		if (!cluster_recovery_file_identity_encode_v2(id, bytes, 128) ||
			id->system_identifier != a->system_identifier ||
			id->database_incarnation != a->database_incarnation ||
			memcmp(id->storage_uuid, a->storage_uuid, 16) ||
			memcmp(id->redo_branch_uuid, a->redo_branch_uuid, 16) ||
			id->redo_branch_generation != a->redo_branch_generation ||
			id->registration_generation > a->coverage.registration_generation ||
			!nonzero(v->batch_uuid, 16) || !counter(v->owner_generation) ||
			v->state != CLUSTER_RECOVERY_FILE_RESERVED_V1 ||
			owner->system_identifier != a->system_identifier ||
			memcmp(owner->storage_uuid, a->storage_uuid, 16) ||
			!nonzero(owner->authority_uuid, 16) || owner->origin_node_id < 0 ||
			owner->origin_node_id >= 128 || owner->origin_thread_id != owner->origin_node_id + 1 ||
			owner->reserved42 || owner->reserved60 || owner->thread_claim_created_at == 0 ||
			!counter(owner->origin_owner_incarnation) || !counter(owner->root_lineage_seq))
			return false;
		for (uint64 j = 0; j < i; j++)
			if (reservation_key_equal(id, &r->reservations[j].expected))
				return false;
		for (uint64 j = 0; j < a->coverage.file_count; j++)
			if (reservation_key_equal(id, &a->coverage.files[j].identity))
				return false;
	}
	return true;
}
static bool aliases_v3(const ClusterRecoveryRegistryV3 *r, const void *p, Size n)
{
	return overlap(r, sizeof(*r), p, n) || aliases(&r->available, p, n) ||
		overlap(r->reservations, (Size)r->reservation_count * sizeof(*r->reservations), p, n);
}
bool cluster_recovery_registry_size_v3(const ClusterRecoveryRegistryV3 *r, Size budget, Size *length)
{
	Size n, coverage;
	if (!length || !valid_v3(r, budget, &n, &coverage) || aliases_v3(r, length, sizeof(*length)))
		return false;
	*length = n;
	return true;
}
static bool build_v3(const ClusterRecoveryRegistryV3 *r, uint8 *p, Size n, uint8 ref[128])
{
	Size size, coverage;
	if (!valid_v3(r, n, &size, &coverage) || n != size)
		return false;
	memset(p, 0, n);
	memcpy(p, "PRCREG3\0", 8);
	put(p, 8, CLUSTER_RECOVERY_REGISTRY_RESERVATION_FORMAT_ID_V1, 4);
	put(p, 12, CLUSTER_RECOVERY_REGISTRY_WITH_RESERVATIONS_VERSION, 4);
	put(p, 16, 256, 4); put(p, 20, r->catalog_version, 4);
	put(p, 24, n, 8); put(p, 32, 256, 8); put(p, 40, coverage, 8);
	put(p, 48, 256 + coverage, 8); put(p, 56, r->reservation_count, 8);
	put(p, 64, CLUSTER_RECOVERY_REGISTRY_RESERVATION_RECORD_VERSION_V1, 4);
	put(p, 68, 256, 4);
	if (!cluster_recovery_registry_encode_v2(&r->available, p + 256, coverage, p + 128))
		return false;
	for (uint64 i = 0; i < r->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *v = &r->reservations[i];
		uint8 *record = p + 256 + coverage + (Size)i * 256;
		ClusterRecoveryCheckpointSourceV2 owner;
		uint8 encoded_owner[288];
		memset(&owner, 0, sizeof(owner));
		owner.source.claim.identity = v->creation_owner;
		source_bytes(&owner, encoded_owner);
		if (!cluster_recovery_file_identity_encode_v2(&v->expected, record, 128))
			return false;
		memcpy(record + 128, v->batch_uuid, 16);
		memcpy(record + 144, encoded_owner, 80);
		put(record, 224, v->owner_generation, 8);
		put(record, 232, v->state, 4);
		put(record, 236, CLUSTER_RECOVERY_REGISTRY_RESERVATION_RECORD_VERSION_V1, 4);
	}
	put(p, 72, crc(p + 256, n - 256), 4);
	put(p, 76, crc(p, 256), 4);
	memcpy(ref, p + 128, 128);
	memcpy(ref, "PRCREF3\0", 8);
	put(ref, 8, CLUSTER_RECOVERY_REGISTRY_RESERVATION_FORMAT_ID_V1, 4);
	put(ref, 12, CLUSTER_RECOVERY_REGISTRY_WITH_RESERVATIONS_VERSION, 4);
	put(ref, 48, n, 8);
	sha(p, n, ref + 72);
	put(ref, 104, 0, 4);
	put(ref, 108, CLUSTER_RECOVERY_REGISTRY_RESERVATION_RECORD_VERSION_V1, 4);
	put(ref, 112, r->reservation_count, 8);
	put(ref, 120, r->catalog_version, 4);
	put(ref, 104, crc(ref, 128), 4);
	return true;
}
bool cluster_recovery_registry_encode_v3(const ClusterRecoveryRegistryV3 *r, uint8 *p, Size n,
											uint8 ref[128])
{
	uint8 *bytes, reference[128];
	Size size, coverage;
	bool ok;
	if (!p || !ref || !valid_v3(r, n, &size, &coverage) || size != n ||
		aliases_v3(r, p, n) || aliases_v3(r, ref, 128) || overlap(p, n, ref, 128))
		return false;
	bytes = malloc(n);
	if (!bytes) return false;
	ok = build_v3(r, bytes, n, reference);
	if (ok) { memcpy(p, bytes, n); memcpy(ref, reference, 128); }
	free(bytes);
	return ok;
}
bool cluster_recovery_registry_debt_reference_valid_v1(const uint8 ref[128], uint32 catalog)
{
	Size n = 256;
	uint64 bytes, embedded, batches, pages, entries;
	if (!ref || get(ref, 0, 4) != CLUSTER_RECOVERY_DEBT_ROOT_REF_FORMAT_ID_V1 ||
		!cluster_recovery_debt_format_registered_v1(CLUSTER_RECOVERY_DEBT_REGISTRY_FORMAT_ID_V1,
			get(ref, 4, 4), catalog) || get(ref, 8, 4) != 128 ||
		get(ref, 12, 4) != catalog || !counter(get(ref, 16, 8)) ||
		!nonzero(ref + 64, 32) || nonzero(ref + 96, 28) || get(ref, 124, 4) != crc(ref, 124))
		return false;
	bytes = get(ref, 24, 8); embedded = get(ref, 32, 8);
	batches = get(ref, 40, 8); pages = get(ref, 48, 8); entries = get(ref, 56, 8);
	return bytes <= SIZE_MAX && bytes <= PG_INT64_MAX && embedded >= 512 && batches &&
		batches <= pages && pages <= entries && entries / 64 + (entries % 64 != 0) <= pages &&
		extend(&n, embedded, 1, (Size)bytes) && extend(&n, batches, 384, (Size)bytes) &&
		extend(&n, pages, 128, (Size)bytes) && n == bytes;
}
bool cluster_recovery_registry_reference_valid_v3(const uint8 ref[128], uint32 catalog)
{
	uint8 tmp[128];
	Size minimum = 512;
	uint64 n;
	if (!ref || memcmp(ref, "PRCREF3\0", 8) || nonzero(ref + 124, 4) ||
		!nonzero(ref + 72, 32) || get(ref, 120, 4) != catalog ||
		!cluster_recovery_registry_reservation_format_registered_v1(get(ref, 8, 4),
			get(ref, 12, 4), get(ref, 108, 4), catalog))
		return false;
	for (int i = 16; i < 48; i += 8)
		if (!counter(get(ref, i, 8))) return false;
	n = get(ref, 48, 8);
	if (n > SIZE_MAX || !get(ref, 56, 8) || !get(ref, 64, 8) ||
		!extend(&minimum, get(ref, 56, 8), 288, (Size)n) ||
		!extend(&minimum, get(ref, 64, 8), 232, (Size)n) ||
		!extend(&minimum, get(ref, 112, 8), 256, (Size)n))
		return false;
	memcpy(tmp, ref, 128); memset(tmp + 104, 0, 4);
	return get(ref, 104, 4) == crc(tmp, 128);
}
bool cluster_recovery_registry_matches_v3(const uint8 *p, Size n,
											const ClusterRecoveryRegistryV3 *r, const uint8 ref[128])
{
	uint8 *expected, reference[128];
	Size size, coverage;
	bool ok;
	if (!p || !valid_v3(r, n, &size, &coverage) || size != n ||
		!cluster_recovery_registry_reference_valid_v3(ref, r->catalog_version) ||
		aliases_v3(r, p, n) || aliases_v3(r, ref, 128) || overlap(p, n, ref, 128))
		return false;
	expected = malloc(n);
	if (!expected) return false;
	ok = build_v3(r, expected, n, reference) && !memcmp(p, expected, n) && !memcmp(ref, reference, 128);
	free(expected);
	return ok;
}
struct ClusterRecoveryRegistryDecodedV3 {
	ClusterRecoveryRegistryV3 registry;
	ClusterRecoveryRegistryDecodedV2 *coverage;
	ClusterRecoveryFileReservationV1 *reservations;
};
const ClusterRecoveryRegistryV3 *
cluster_recovery_registry_view_v3(const ClusterRecoveryRegistryDecodedV3 *d)
{
	return d ? &d->registry : NULL;
}
void cluster_recovery_registry_destroy_v3(ClusterRecoveryRegistryDecodedV3 **owner)
{
	ClusterRecoveryRegistryDecodedV3 *d;
	if (!owner || !(d = *owner)) return;
	*owner = NULL;
	cluster_recovery_registry_destroy_v2(&d->coverage);
	free(d->reservations);
	free(d);
}
bool cluster_recovery_registry_decode_v3(const uint8 *p, Size n, const uint8 ref[128],
										 uint32 catalog, Size budget, ClusterRecoveryRegistryDecodedV3 **out)
{
	ClusterRecoveryRegistryDecodedV3 *d = NULL;
	uint64 old, count;
	Size size;
	bool ok = false;
	if (!p || !out || !ref || overlap(p, n, out, sizeof(*out)) ||
		overlap(ref, 128, out, sizeof(*out)) || overlap(p, n, ref, 128) || *out ||
		n < 512 || n > budget || !cluster_recovery_registry_reference_valid_v3(ref, catalog) ||
		get(ref, 48, 8) != n || get(p, 24, 8) != n || get(p, 32, 8) != 256)
		return false;
	old = get(p, 40, 8); count = get(p, 56, 8); size = 256;
	if (old < 256 || !extend(&size, old, 1, n) || get(p, 48, 8) != size ||
		count > SIZE_MAX / sizeof(ClusterRecoveryFileReservationV1) ||
		!extend(&size, count, 256, n) || size != n)
		return false;
	d = calloc(1, sizeof(*d));
	if (!d) return false;
	if (!cluster_recovery_registry_decode_v2(p + 256, (Size)old, p + 128, budget, &d->coverage))
		goto done;
	d->registry.available = *cluster_recovery_registry_view_v2(d->coverage);
	d->registry.catalog_version = catalog;
	d->registry.reservation_count = count;
	if (count && !(d->reservations = calloc((Size)count, sizeof(*d->reservations)))) goto done;
	d->registry.reservations = d->reservations;
	for (uint64 i = 0; i < count; i++) {
		const uint8 *record = p + 256 + (Size)old + (Size)i * 256;
		ClusterRecoveryFileReservationV1 *v = &d->reservations[i];
		ClusterRecoveryCheckpointSourceV2 owner = {0};
		uint8 encoded_owner[288] = {0};
		if (!cluster_recovery_file_identity_decode_v2(record, 128, &v->expected)) goto done;
		memcpy(v->batch_uuid, record + 128, 16);
		memcpy(encoded_owner, record + 144, 80);
		decode_source(encoded_owner, &owner);
		v->creation_owner = owner.source.claim.identity;
		v->owner_generation = get(record, 224, 8);
		v->state = get(record, 232, 4);
	}
	ok = cluster_recovery_registry_matches_v3(p, n, &d->registry, ref);
	if (ok) { *out = d; d = NULL; }
done:
	cluster_recovery_registry_destroy_v3(&d);
	return ok;
}

#ifdef WIN32
bool cluster_recovery_registry_create_v3(int dir, const ClusterRecoveryRegistryV3 *r, Size b,
											uint8 ref[128]) { return false; }
bool cluster_recovery_registry_load_selected_v3(int dir, const uint8 ref[128], uint32 c, Size b,
													  ClusterRecoveryRegistryDecodedV3 **out) { return false; }
#else
static void registry_name_v3(const uint8 ref[128], char name[56])
{
	registry_name(ref, name);
	name[strlen(name) - 1] = '3';
}
static bool
registry_write_v3(int global, const ClusterRecoveryRegistryV3 *r, Size budget,
				  uint8 output[128], RegistryFileMode mode)
{
	int dir = -1, fd = -1;
	Size n;
	uint8 *bytes = NULL, *readback = NULL, ref[128];
	char name[56];
	bool ok = false;
	struct stat before, after;
	if (!output || !cluster_recovery_registry_size_v3(r, budget, &n) || n > PG_INT64_MAX ||
		aliases_v3(r, output, 128) || !directory_safe(global)) return false;
	bytes = malloc(n); readback = malloc(n);
	if (!bytes || !readback || !build_v3(r, bytes, n, ref)) goto done;
	if (mode == REGISTRY_FILE_CREATE && mkdirat(global, "pgrac_recovery_registry", 0700) != 0 && errno != EEXIST) goto done;
	dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
	if (dir < 0 || !current_directory(global, dir)) goto done;
	registry_name_v3(ref, name);
	if (!registry_materialize_file(global, dir, name, bytes, n, readback, mode, &fd) ||
		!current_file(dir, name, fd, n) || fstat(fd, &before)) goto done;
	for (int pass = 0; pass < 2; pass++)
		if (!exact_io(fd, readback, n, false) || memcmp(bytes, readback, n) ||
			!current_file(dir, name, fd, n) || fstat(fd, &after) || !same_stat(&before, &after)) goto done;
	ok = current_directory(global, dir) && cluster_recovery_registry_matches_v3(readback, n, r, ref);
done:
	if (fd >= 0 && close(fd)) ok = false;
	if (ok) ok = fstatat(dir, name, &after, AT_SYMLINK_NOFOLLOW) == 0 && same_stat(&before, &after) &&
		current_directory(global, dir) && cluster_recovery_registry_matches_v3(readback, n, r, ref);
	if (dir >= 0 && close(dir)) ok = false;
	if (ok) memcpy(output, ref, 128);
	free(readback); free(bytes);
	return ok;
}
bool cluster_recovery_registry_create_v3(int global, const ClusterRecoveryRegistryV3 *r, Size budget,
										 uint8 output[128])
{
	return registry_write_v3(global, r, budget, output, REGISTRY_FILE_CREATE);
}
bool cluster_recovery_registry_load_selected_v3(int global, const uint8 ref[128], uint32 catalog,
													  Size budget, ClusterRecoveryRegistryDecodedV3 **out)
{
	int dir = -1, fd = -1;
	Size n;
	bool ok = false;
	uint8 *bytes = NULL, *again = NULL;
	char name[56];
	struct stat before, after;
	ClusterRecoveryRegistryDecodedV3 *d = NULL;
	if (!out || !ref || overlap(ref, 128, out, sizeof(*out)) || *out ||
		!cluster_recovery_registry_reference_valid_v3(ref, catalog) ||
		get(ref, 48, 8) > budget || get(ref, 48, 8) > PG_INT64_MAX || !directory_safe(global)) return false;
	n = (Size)get(ref, 48, 8);
	bytes = malloc(n); again = malloc(n);
	if (!bytes || !again) goto done;
	dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
	if (dir < 0 || !current_directory(global, dir)) goto done;
	registry_name_v3(ref, name);
	fd = openat(dir, name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
	if (fd < 0 || !current_file(dir, name, fd, n) || fstat(fd, &before) ||
		!exact_io(fd, bytes, n, false) || !exact_io(fd, again, n, false) || memcmp(bytes, again, n) ||
		!current_file(dir, name, fd, n) || fstat(fd, &after) || !same_stat(&before, &after) ||
		!current_directory(global, dir) ||
		!cluster_recovery_registry_decode_v3(bytes, n, ref, catalog, budget, &d)) goto done;
	ok = true;
done:
	if (fd >= 0 && close(fd)) ok = false;
	if (ok) ok = fstatat(dir, name, &after, AT_SYMLINK_NOFOLLOW) == 0 && same_stat(&before, &after) &&
		current_directory(global, dir);
	if (dir >= 0 && close(dir)) ok = false;
	if (ok) { *out = d; d = NULL; }
	cluster_recovery_registry_destroy_v3(&d);
	free(again); free(bytes);
	return ok;
}
#endif

bool
cluster_recovery_registry_stage_open_v4(int global, const uint8 selected[128], uint64 sequence,
										uint32 catalog, Size budget, uint8 staged[128])
{
#ifdef WIN32
	return false;
#else
	ClusterRecoveryRegistryDecodedV2 *ordinary = NULL;
	ClusterRecoveryRegistryDecodedV3 *reserved = NULL;
	ClusterRecoveryRegistryV3 next = {0};
	ClusterRecoveryCheckpointCoverageV2 *coverage = &next.available.coverage;
	uint8 before[128], after[128];
	bool has_reservations;
	bool ok = false;

	if (catalog != CATALOG_VERSION_NO || !selected || !staged || overlap(selected, 128, staged, 128))
		return false;
	memcpy(before, selected, sizeof(before));
	if (!counter(sequence) || get(before, 16, 8) != sequence ||
		sequence >= UINT64_MAX - 1 || get(before, 40, 8) >= UINT64_MAX - 1)
		return false;
	has_reservations = cluster_recovery_registry_reference_valid_v3(before, catalog);
	if (has_reservations) {
		if (!cluster_recovery_registry_load_selected_v3(global, before, catalog, budget, &reserved))
			goto done;
		next = *cluster_recovery_registry_view_v3(reserved);
	} else {
		if (!cluster_recovery_registry_load_selected_v2(global, before, budget, &ordinary))
			goto done;
		next.available = *cluster_recovery_registry_view_v2(ordinary);
	}
	if (memcmp(before, selected, sizeof(before)))
		goto done;
	coverage->control_generation++;
	coverage->commit_generation++;
	ok = has_reservations
		? registry_write_v3(global, &next, budget, after, REGISTRY_FILE_STAGE_OPEN)
		: registry_io(global, &next.available, budget, NULL, after, REGISTRY_FILE_STAGE_OPEN);
	/* A successor can outlive its failed publication. Its successful readback
	 * is useful only while the independent original selection still exists. */
	if (ok && has_reservations) {
		cluster_recovery_registry_destroy_v3(&reserved);
		ok = cluster_recovery_registry_load_selected_v3(global, before, catalog, budget, &reserved);
	} else if (ok) {
		ok = cluster_recovery_registry_read_v2(global, cluster_recovery_registry_view_v2(ordinary),
											   before, budget);
	}
	ok = ok && memcmp(before, selected, sizeof(before)) == 0;
	if (ok)
		memcpy(staged, after, sizeof(after));
done:
	cluster_recovery_registry_destroy_v2(&ordinary);
	cluster_recovery_registry_destroy_v3(&reserved);
	return ok;
#endif
}

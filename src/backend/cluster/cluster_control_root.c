/*-------------------------------------------------------------------------
 *
 * cluster_control_root.c
 *	  Survivor-readable failed-origin control-root carrier (RF-ROOT P1).
 *
 * The carrier is the user-approved PGRAC adaptation in frozen private spec
 * Stage 8 contract section 17.  It does not claim that these
 * bytes are Oracle control-file bytes.  Oracle alignment is at the authority
 * boundary: shared durable control metadata serialized by the CF enqueue.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_PGRAC_CLUSTER
#include "cluster/cluster_control_recovered_open.h"
#include "cluster/cluster_recovery_debt_internal.h"
#include "common/cluster_recovery_reservations.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "catalog/pg_tablespace_d.h"
#include "cluster/cluster_cf_authority.h"
#include "cluster/cluster_clean_leave.h"
#include "cluster/cluster_cf_enqueue.h"
#include "cluster/cluster_cf_storage.h"
#include "cluster/cluster_conf.h"
#include "cluster/cluster_control_root.h"
#include "cluster/cluster_control_root_prepared.h"
#include "cluster/cluster_epoch.h"
#include "cluster/cluster_grd.h"
#include "cluster/cluster_external_fence.h"
#include "cluster/cluster_ir.h"
#include "cluster/cluster_membership.h"
#include "cluster/cluster_reconfig.h"
#include "cluster/cluster_recovery_merge.h"
#include "cluster/cluster_recovery_plan.h"
#include "cluster/cluster_startup_phase.h"
#include "cluster/cluster_wal_retention.h"
#include "cluster/cluster_guc.h"
#include "cluster/cluster_qvotec.h"
#include "cluster/cluster_semantic_activation.h"
#include "cluster/cluster_shared_config.h"
#include "cluster/cluster_wal_claim.h"
#include "cluster/cluster_wal_source.h"
#include "cluster/cluster_wal_writer.h"
#include "cluster/cluster_wal_state.h"
#include "cluster/cluster_wal_tail.h"
#include "cluster/cluster_wal_thread.h"
#include "cluster/cluster_write_fence.h"
#include "cluster_control_root_private.h"
#include "cluster_control_root_registry_private.h"
#include "cluster/cluster_control_file_identity.h"
#include "cluster/cluster_control_registry_batch.h"
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_control_relmap_recovery.h"
#include "cluster/cluster_recovery_coverage_format.h"
#include "cluster/cluster_cold_recovery_plan_internal.h"
#include "cluster/cluster_relmap_checkpoint.h"
#include "cluster_recovery_anchor_private.h"
#include "cluster/cluster_relmap_checkpoint.h"
#include "cluster/storage/cluster_shared_fs.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "portability/instr_time.h"
#include "postmaster/interrupt.h"
#include "postmaster/startup.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "utils/resowner.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "utils/timestamp.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#define CONTROL_ROOT_HEADER_MAGIC "PGCH"
#define CONTROL_ROOT_RECORD_MAGIC "PGRT"
#define CONTROL_ROOT_FORMAT_VERSION UINT16_C(1)
#define CONTROL_ROOT_ENDIAN_TAG UINT32_C(0x01020304)
#define CONTROL_ROOT_READER_VERSION UINT16_C(1)
#define CONTROL_ROOT_WRITER_VERSION UINT16_C(1)
#define CONTROL_ROOT_HEADER_VERSION_V2 UINT16_C(2)
#define CONTROL_ROOT_RECORD_VERSION_V2 UINT16_C(2)
#define CONTROL_ROOT_HEADER_VERSION_V3 UINT16_C(3)
#define CONTROL_ROOT_RECORD_VERSION_V3 UINT16_C(3)
#define CONTROL_ROOT_SOURCE_PRIMARY UINT8_C(1)
#define CONTROL_ROOT_SOURCE_BAK_BLOCKED UINT8_C(2)
#define CONTROL_ROOT_SOURCE_BOOTSTRAP_PRIMARY UINT8_C(3)

#define CONTROL_ROOT_HEADER_CRC_OFFSET 504
#define CONTROL_ROOT_RECORD_CRC_OFFSET 504
#define CONTROL_ROOT_BODY_OFFSET CLUSTER_CONTROL_ROOT_HEADER_BYTES

static uint16
read_u16_le(const uint8 *src)
{
	return (uint16)src[0] | ((uint16)src[1] << 8);
}

static uint32
read_u32_le(const uint8 *src)
{
	return (uint32)src[0] | ((uint32)src[1] << 8) | ((uint32)src[2] << 16) | ((uint32)src[3] << 24);
}

static uint64
read_u64_le(const uint8 *src)
{
	uint64 value = 0;
	int i;

	for (i = 7; i >= 0; i--)
		value = (value << 8) | src[i];
	return value;
}

static void make_file_token(const ControlRootImage *image, ClusterControlRootFileToken *token);

static void
write_u16_le(uint8 *dst, uint16 value)
{
	dst[0] = (uint8)value;
	dst[1] = (uint8)(value >> 8);
}

static void
write_u32_le(uint8 *dst, uint32 value)
{
	dst[0] = (uint8)value;
	dst[1] = (uint8)(value >> 8);
	dst[2] = (uint8)(value >> 16);
	dst[3] = (uint8)(value >> 24);
}

static void
write_u64_le(uint8 *dst, uint64 value)
{
	int i;

	for (i = 0; i < 8; i++) {
		dst[i] = (uint8)value;
		value >>= 8;
	}
}

static uint32
control_root_crc(const uint8 *bytes, size_t len)
{
	pg_crc32c crc;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, bytes, len);
	FIN_CRC32C(crc);
	return (uint32)crc;
}

static bool
control_root_sha256(const uint8 *bytes, size_t len, uint8 digest[PG_SHA256_DIGEST_LENGTH])
{
	pg_cryptohash_ctx *ctx;
	bool ok = false;

	ctx = pg_cryptohash_create(PG_SHA256);
	if (ctx == NULL)
		return false;
	if (pg_cryptohash_init(ctx) >= 0 && pg_cryptohash_update(ctx, bytes, len) >= 0
		&& pg_cryptohash_final(ctx, digest, PG_SHA256_DIGEST_LENGTH) >= 0)
		ok = true;
	pg_cryptohash_free(ctx);
	return ok;
}

static bool
bytes_are_zero(const void *ptr, size_t len)
{
	const uint8 *bytes = ptr;
	size_t i;

	for (i = 0; i < len; i++) {
		if (bytes[i] != 0)
			return false;
	}
	return true;
}

static bool publish_updated_image(const ControlRootImage *old_image,
								  const ControlRootImage *new_image);

static bool
uuid_v4_valid(const uint8 uuid[16])
{
	return !bytes_are_zero(uuid, 16) && (uuid[6] & UINT8_C(0xf0)) == UINT8_C(0x40)
		   && (uuid[8] & UINT8_C(0xc0)) == UINT8_C(0x80);
}

bool
cluster_control_root_identity_equal(const ClusterControlRootIdentity *left,
									const ClusterControlRootIdentity *right)
{
	return left != NULL && right != NULL && left->system_identifier == right->system_identifier
		   && memcmp(left->storage_uuid, right->storage_uuid, 16) == 0
		   && memcmp(left->authority_uuid, right->authority_uuid, 16) == 0
		   && left->origin_thread_id == right->origin_thread_id && left->reserved42 == 0
		   && right->reserved42 == 0 && left->origin_node_id == right->origin_node_id
		   && left->thread_claim_created_at == right->thread_claim_created_at
		   && left->thread_claim_crc32c == right->thread_claim_crc32c && left->reserved60 == 0
		   && right->reserved60 == 0
		   && left->origin_owner_incarnation == right->origin_owner_incarnation
		   && left->root_lineage_seq == right->root_lineage_seq;
}

/* A failed startup claim is the next incarnation of the same origin.  Its
 * owner incarnation, lineage, claim timestamp and claim CRC are deliberately
 * different from the currently selected root; only the immutable database,
 * authority, thread and node namespace may be shared across the rejoin proof.
 */
static bool
rejoin_terminal_namespace_equal(const ClusterControlRootIdentity *left,
								const ClusterControlRootIdentity *right)
{
	return left != NULL && right != NULL && left->system_identifier == right->system_identifier
		   && memcmp(left->storage_uuid, right->storage_uuid, 16) == 0
		   && memcmp(left->authority_uuid, right->authority_uuid, 16) == 0
		   && left->origin_thread_id == right->origin_thread_id
		   && left->origin_node_id == right->origin_node_id && left->reserved42 == 0
		   && right->reserved42 == 0 && left->reserved60 == 0 && right->reserved60 == 0;
}

bool
cluster_control_root_feature_bitmap_is_known(uint64 active_feature_bitmap)
{
	return (active_feature_bitmap & ~PGRAC_CONTROL_ROOT_FEATURE_KNOWN_MASK_V1) == 0;
}

static bool
build_control_path(char *dst, size_t dstlen, const char *relative)
{
	int written;

	if (dst == NULL || dstlen == 0 || relative == NULL || cluster_shared_data_dir == NULL
		|| cluster_shared_data_dir[0] == '\0')
		return false;
	written = snprintf(dst, dstlen, "%s/%s", cluster_shared_data_dir, relative);
	return written > 0 && (size_t)written < dstlen;
}

static bool
regular_or_absent_nosymlink(const char *path, bool allow_absent)
{
	struct stat st;

	if (lstat(path, &st) != 0)
		return allow_absent && errno == ENOENT;
	return S_ISREG(st.st_mode);
}

static bool
control_paths_safe(void)
{
	char global_path[MAXPGPATH];
	char primary[MAXPGPATH];
	char bak[MAXPGPATH];
	struct stat st;

	if (cluster_shared_data_dir == NULL || lstat(cluster_shared_data_dir, &st) != 0
		|| !S_ISDIR(st.st_mode))
		return false;
	if (snprintf(global_path, sizeof(global_path), "%s/global", cluster_shared_data_dir) <= 0
		|| lstat(global_path, &st) != 0 || !S_ISDIR(st.st_mode))
		return false;
	if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(bak, sizeof(bak), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return false;
	return regular_or_absent_nosymlink(primary, true) && regular_or_absent_nosymlink(bak, true);
}

static int
hex_digit_value(char ch)
{
	if (ch >= '0' && ch <= '9')
		return ch - '0';
	if (ch >= 'a' && ch <= 'f')
		return ch - 'a' + 10;
	return -1;
}

static bool
current_storage_uuid(uint8 uuid[16])
{
	char text[CLUSTER_SHARED_UUID_LEN];
	int i;

	memset(text, 0, sizeof(text));
	cluster_shared_fs_get_storage_uuid(text, sizeof(text));
	if (strlen(text) != 32)
		return false;
	for (i = 0; i < 16; i++) {
		int high = hex_digit_value(text[i * 2]);
		int low = hex_digit_value(text[i * 2 + 1]);

		if (high < 0 || low < 0)
			return false;
		uuid[i] = (uint8)((high << 4) | low);
	}
	return !bytes_are_zero(uuid, 16);
}

static ClusterControlRootResult
storage_contract_check(const uint8 *expected_storage_uuid, bool require_local_probe)
{
	uint8 current_uuid[16];
	ClusterCfContractState state;
	bool multi_node;

	if (!current_storage_uuid(current_uuid))
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	if (expected_storage_uuid != NULL && memcmp(current_uuid, expected_storage_uuid, 16) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (DataDir == NULL || DataDir[0] == '\0')
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	state = cluster_cf_contract_load(DataDir);
	multi_node = cluster_conf_node_count() > 1;
	if ((multi_node && !cluster_cf_storage_write_allowed(state, true))
		|| (!multi_node && require_local_probe && !cluster_cf_storage_probe_local()))
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	if (!control_paths_safe())
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
snapshot_reserved_zero(const ClusterControlRootSnapshot *snapshot)
{
	return snapshot->identity.reserved42 == 0 && snapshot->identity.reserved60 == 0
		   && snapshot->reserved96 == 0 && snapshot->reserved122 == 0 && snapshot->reserved124 == 0
		   && snapshot->reserved160 == 0 && snapshot->reserved208 == 0;
}

static ClusterControlRootResult
snapshot_validate(const ClusterControlRootSnapshot *snapshot, uint16 expected_thread,
				  uint64 system_identifier, const uint8 storage_uuid[16],
				  const uint8 authority_uuid[16], bool v2)
{
	/* PGRAC: v2 validity flags and exact WAL/claim checks prove presence.
	 * Zero is a possible CRC32C, not an absence sentinel. Keep v1 unchanged.
	 * Author: SqlRush <sqlrush@gmail.com>
	 */
	uint32 flags;
	bool checkpoint_valid;
	bool tail_valid;
	bool recovered_valid;
	bool tail_last_valid;
	bool recovered_last_valid;
	bool bound_valid;

	if (snapshot == NULL || !snapshot_reserved_zero(snapshot))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (snapshot->identity.system_identifier != system_identifier
		|| memcmp(snapshot->identity.storage_uuid, storage_uuid, 16) != 0
		|| memcmp(snapshot->identity.authority_uuid, authority_uuid, 16) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (snapshot->identity.origin_thread_id != expected_thread
		|| snapshot->identity.origin_node_id < 0
		|| snapshot->identity.origin_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| snapshot->identity.thread_claim_created_at == 0
		|| (!v2 && snapshot->identity.thread_claim_crc32c == 0)
		|| snapshot->identity.origin_owner_incarnation == 0
		|| snapshot->identity.root_lineage_seq == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (snapshot->lifecycle < CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| snapshot->lifecycle > CLUSTER_CONTROL_ROOT_LIFECYCLE_RETIRED
		|| snapshot->root_publish_seq == 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	flags = snapshot->root_flags;
	if ((flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0
		|| (flags & CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID) == 0)
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	checkpoint_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID) != 0;
	tail_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) != 0;
	recovered_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID) != 0;
	tail_last_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID) != 0;
	recovered_last_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID) != 0;
	bound_valid = (flags & CLUSTER_CONTROL_ROOT_FLAG_CONSERVATIVE_SCN_VALID) != 0;

	if (!checkpoint_valid || snapshot->checkpoint_tli == 0 || snapshot->checkpoint_lower_lsn == 0
		|| (!v2 && snapshot->checkpoint_record_crc32c == 0)
		|| (snapshot->checkpoint_source_kind != CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1
			&& snapshot->checkpoint_source_kind
				   != CLUSTER_CONTROL_ROOT_CHECKPOINT_RECOVERY_ANCHOR_V1))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (tail_valid) {
		if (snapshot->tail_tli == 0
			|| snapshot->tail_validation_kind != CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1
			|| snapshot->validated_tail_lsn_exclusive < snapshot->checkpoint_lower_lsn)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (snapshot->validated_tail_lsn_exclusive == snapshot->checkpoint_lower_lsn) {
			if (tail_last_valid || snapshot->tail_last_record_lsn != 0
				|| snapshot->tail_last_record_crc32c != 0)
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		} else if (!tail_last_valid || snapshot->tail_last_record_lsn == 0
				   || (!v2 && snapshot->tail_last_record_crc32c == 0)
				   || snapshot->tail_last_record_lsn >= snapshot->validated_tail_lsn_exclusive)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	} else if (snapshot->tail_tli != 0 || snapshot->tail_validation_kind != 0
			   || snapshot->validated_tail_lsn_exclusive != 0 || tail_last_valid
			   || snapshot->tail_last_record_lsn != 0 || snapshot->tail_last_record_crc32c != 0)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;

	if (recovered_valid) {
		if (!tail_valid || snapshot->recovered_tli == 0
			|| snapshot->recovered_through_lsn_exclusive < snapshot->checkpoint_lower_lsn
			|| snapshot->recovered_through_lsn_exclusive > snapshot->validated_tail_lsn_exclusive)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (snapshot->recovered_through_lsn_exclusive == snapshot->checkpoint_lower_lsn) {
			if (recovered_last_valid || snapshot->recovered_last_record_lsn != 0
				|| snapshot->recovered_last_record_crc32c != 0)
				return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		} else if (!recovered_last_valid || snapshot->recovered_last_record_lsn == 0
				   || (!v2 && snapshot->recovered_last_record_crc32c == 0)
				   || snapshot->recovered_last_record_lsn
						  >= snapshot->recovered_through_lsn_exclusive)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	} else if (snapshot->recovered_tli != 0 || recovered_last_valid
			   || snapshot->recovered_last_record_lsn != 0
			   || snapshot->recovered_last_record_crc32c != 0
			   || (snapshot->recovered_through_lsn_exclusive != 0
				   && snapshot->recovered_through_lsn_exclusive != snapshot->checkpoint_lower_lsn))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;

	if (bound_valid) {
		if (snapshot->conservative_bound_kind != CLUSTER_CONTROL_ROOT_BOUND_R14_M1_PARTITION_S_V1
			|| snapshot->conservative_commit_scn == 0)
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	} else if (snapshot->conservative_bound_kind != CLUSTER_CONTROL_ROOT_BOUND_NONE
			   || snapshot->conservative_commit_scn != 0)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (snapshot->lifecycle_reason < CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT
		|| snapshot->lifecycle_reason > CLUSTER_CONTROL_ROOT_PUBLISH_COPY_REPAIR)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: explicit v2 extensions; legacy callers retain strict v1 wrappers.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
common_v2_validate(const ControlRootCommonV2 *common)
{
	if (common->reserved4 != 0)
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (common->database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| common->database_state > CLUSTER_CONTROL_ROOT_DATABASE_CLOSED)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (common->database_incarnation == 0 || common->formation_seq == 0
		|| (common->configured[0] == 0 && common->configured[1] == 0)
		|| (common->serving[0] & ~common->configured[0]) != 0
		|| (common->serving[1] & ~common->configured[1]) != 0 || common->config_generation == 0
		|| bytes_are_zero(common->config_sha256, 32) || common->control_image_generation == 0
		|| bytes_are_zero(common->control_image_sha256, 32)
		|| common->catalog_manifest_generation == 0
		|| bytes_are_zero(common->catalog_manifest_sha256, 32)
		|| common->global_scn_high_water == 0)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
record_refs_v2_validate(const ControlRootRecordRefsV2 *refs)
{
	if ((refs->history_generation == 0) != bytes_are_zero(refs->history_sha256, 32)
		|| refs->anchor_generation == 0 || bytes_are_zero(refs->anchor_sha256, 32)
		|| bytes_are_zero(refs->claim_sha256, 32))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static void
encode_record_version(uint8 *dst, const ClusterControlRootSnapshot *snapshot,
					  uint64 publisher_incarnation, uint32 publisher_node,
					  ClusterControlRootPublishReason reason, uint16 version,
					  const ControlRootRecordRefsV2 *refs, const ControlRootStartupRefV3 *startup)
{
	memset(dst, 0, CLUSTER_CONTROL_ROOT_RECORD_BYTES);
	memcpy(dst, CONTROL_ROOT_RECORD_MAGIC, 4);
	write_u16_le(dst + 4, version);
	write_u16_le(dst + 6, CLUSTER_CONTROL_ROOT_RECORD_BYTES);
	write_u16_le(dst + 8, snapshot->identity.origin_thread_id);
	dst[10] = (uint8)snapshot->lifecycle;
	write_u32_le(dst + 12, (uint32)snapshot->identity.origin_node_id);
	write_u64_le(dst + 16, snapshot->root_publish_seq);
	write_u64_le(dst + 24, snapshot->identity.root_lineage_seq);
	write_u64_le(dst + 32, snapshot->identity.system_identifier);
	memcpy(dst + 40, snapshot->identity.storage_uuid, 16);
	memcpy(dst + 56, snapshot->identity.authority_uuid, 16);
	write_u64_le(dst + 72, (uint64)snapshot->identity.thread_claim_created_at);
	write_u64_le(dst + 80, snapshot->identity.origin_owner_incarnation);
	write_u32_le(dst + 96, snapshot->checkpoint_tli);
	write_u32_le(dst + 100, snapshot->tail_tli);
	write_u32_le(dst + 104, snapshot->recovered_tli);
	write_u32_le(dst + 108, snapshot->root_flags);
	write_u64_le(dst + 112, snapshot->checkpoint_lower_lsn);
	write_u64_le(dst + 120, snapshot->validated_tail_lsn_exclusive);
	write_u64_le(dst + 128, snapshot->recovered_through_lsn_exclusive);
	write_u64_le(dst + 136, snapshot->conservative_commit_scn);
	write_u64_le(dst + 144, publisher_incarnation);
	write_u32_le(dst + 152, publisher_node);
	write_u32_le(dst + 156, (uint32)reason);
	write_u64_le(dst + 160, (uint64)snapshot->published_at_usec);
	write_u32_le(dst + 168, snapshot->identity.thread_claim_crc32c);
	write_u32_le(dst + 172, snapshot->checkpoint_record_crc32c);
	write_u64_le(dst + 176, snapshot->tail_last_record_lsn);
	write_u32_le(dst + 184, snapshot->tail_last_record_crc32c);
	write_u32_le(dst + 188, snapshot->recovered_last_record_crc32c);
	write_u16_le(dst + 192, snapshot->tail_validation_kind);
	write_u16_le(dst + 194, snapshot->checkpoint_source_kind);
	write_u16_le(dst + 196, snapshot->conservative_bound_kind);
	write_u64_le(dst + 208, snapshot->recovered_last_record_lsn);
	if (version == CONTROL_ROOT_RECORD_VERSION_V2 || version == CONTROL_ROOT_RECORD_VERSION_V3) {
		write_u64_le(dst + 216, refs->history_generation);
		memcpy(dst + 224, refs->history_sha256, 32);
		write_u64_le(dst + 256, refs->anchor_generation);
		memcpy(dst + 264, refs->anchor_sha256, 32);
		memcpy(dst + 296, refs->claim_sha256, 32);
	}
	if (version == CONTROL_ROOT_RECORD_VERSION_V3) {
		write_u64_le(dst + 328, startup->generation);
		memcpy(dst + 336, startup->sha256, 32);
	}
	write_u32_le(dst + CONTROL_ROOT_RECORD_CRC_OFFSET,
				 control_root_crc(dst, CONTROL_ROOT_RECORD_CRC_OFFSET));
}

static void
encode_record(uint8 *dst, const ClusterControlRootSnapshot *snapshot, uint64 publisher_incarnation,
			  uint32 publisher_node, ClusterControlRootPublishReason reason)
{
	encode_record_version(dst, snapshot, publisher_incarnation, publisher_node, reason,
						  CONTROL_ROOT_FORMAT_VERSION, NULL, NULL);
}

static ClusterControlRootResult
decode_record(const uint8 *src, uint16 expected_thread, const ControlRootHeader *header,
			  ClusterControlRootSnapshot *snapshot, uint32 *crc_out, uint16 expected_version,
			  ControlRootRecordRefsV2 *refs, ControlRootStartupRefV3 *startup)
{
	ClusterControlRootResult result;
	uint64 publisher_incarnation;
	uint32 publisher_node;
	uint32 reason;
	uint32 stored_crc;
	bool extended = expected_version == CONTROL_ROOT_RECORD_VERSION_V2
					|| expected_version == CONTROL_ROOT_RECORD_VERSION_V3;
	size_t reserved_start = expected_version == CONTROL_ROOT_RECORD_VERSION_V3 ? 368
							: extended										   ? 328
																			   : 216;

	memset(snapshot, 0, sizeof(*snapshot));
	if (bytes_are_zero(src, CLUSTER_CONTROL_ROOT_RECORD_BYTES)) {
		*crc_out = 0;
		return CLUSTER_CONTROL_ROOT_ABSENT;
	}
	if (memcmp(src, CONTROL_ROOT_RECORD_MAGIC, 4) != 0)
		return CLUSTER_CONTROL_ROOT_BAD_MAGIC;
	if (read_u16_le(src + 4) != expected_version
		|| read_u16_le(src + 6) != CLUSTER_CONTROL_ROOT_RECORD_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	stored_crc = read_u32_le(src + CONTROL_ROOT_RECORD_CRC_OFFSET);
	if (stored_crc != control_root_crc(src, CONTROL_ROOT_RECORD_CRC_OFFSET))
		return CLUSTER_CONTROL_ROOT_BAD_RECORD_CRC;
	if (src[11] != 0 || !bytes_are_zero(src + 88, 8) || !bytes_are_zero(src + 198, 10)
		|| !bytes_are_zero(src + reserved_start, 504 - reserved_start)
		|| !bytes_are_zero(src + 508, 4))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (read_u16_le(src + 8) != expected_thread)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;

	snapshot->identity.system_identifier = read_u64_le(src + 32);
	memcpy(snapshot->identity.storage_uuid, src + 40, 16);
	memcpy(snapshot->identity.authority_uuid, src + 56, 16);
	snapshot->identity.origin_thread_id = read_u16_le(src + 8);
	snapshot->identity.origin_node_id = (int32)read_u32_le(src + 12);
	snapshot->identity.thread_claim_created_at = (int64)read_u64_le(src + 72);
	snapshot->identity.thread_claim_crc32c = read_u32_le(src + 168);
	snapshot->identity.origin_owner_incarnation = read_u64_le(src + 80);
	snapshot->identity.root_lineage_seq = read_u64_le(src + 24);
	snapshot->lifecycle = src[10];
	snapshot->root_flags = read_u32_le(src + 108);
	snapshot->root_publish_seq = read_u64_le(src + 16);
	snapshot->checkpoint_tli = read_u32_le(src + 96);
	snapshot->tail_tli = read_u32_le(src + 100);
	snapshot->recovered_tli = read_u32_le(src + 104);
	snapshot->checkpoint_source_kind = read_u16_le(src + 194);
	snapshot->tail_validation_kind = read_u16_le(src + 192);
	snapshot->conservative_bound_kind = read_u16_le(src + 196);
	snapshot->checkpoint_lower_lsn = read_u64_le(src + 112);
	snapshot->validated_tail_lsn_exclusive = read_u64_le(src + 120);
	snapshot->recovered_through_lsn_exclusive = read_u64_le(src + 128);
	snapshot->conservative_commit_scn = read_u64_le(src + 136);
	snapshot->tail_last_record_lsn = read_u64_le(src + 176);
	snapshot->recovered_last_record_lsn = read_u64_le(src + 208);
	snapshot->published_at_usec = (int64)read_u64_le(src + 160);
	snapshot->tail_last_record_crc32c = read_u32_le(src + 184);
	snapshot->checkpoint_record_crc32c = read_u32_le(src + 172);
	snapshot->recovered_last_record_crc32c = read_u32_le(src + 188);
	snapshot->lifecycle_reason = read_u32_le(src + 156);

	publisher_incarnation = read_u64_le(src + 144);
	publisher_node = read_u32_le(src + 152);
	reason = read_u32_le(src + 156);
	if (publisher_incarnation == 0 || publisher_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| reason < CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT
		|| reason > CLUSTER_CONTROL_ROOT_PUBLISH_COPY_REPAIR)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	result = snapshot_validate(snapshot, expected_thread, header->system_identifier,
							   header->storage_uuid, header->authority_uuid, extended);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (extended) {
		if (snapshot->identity.origin_node_id != (int32)expected_thread - 1)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		refs->history_generation = read_u64_le(src + 216);
		memcpy(refs->history_sha256, src + 224, 32);
		refs->anchor_generation = read_u64_le(src + 256);
		memcpy(refs->anchor_sha256, src + 264, 32);
		memcpy(refs->claim_sha256, src + 296, 32);
		result = record_refs_v2_validate(refs);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (expected_version == CONTROL_ROOT_RECORD_VERSION_V3) {
		startup->generation = read_u64_le(src + 328);
		memcpy(startup->sha256, src + 336, 32);
		if ((startup->generation == 0) != bytes_are_zero(startup->sha256, 32))
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	}
	*crc_out = stored_crc;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: retained-writer codec; Author: SqlRush <sqlrush@gmail.com>. */
static bool
history_overlaps_output(const void *input, size_t len, const ClusterWalHistoryImage *out)
{
	uintptr_t a = (uintptr_t)input, b = (uintptr_t)out;
	return input != NULL && out != NULL && (a <= b ? b - a < len : a - b < sizeof(*out));
}

static ClusterControlRootResult
history_terminal_set_validate(const ControlRootImage *root, uint32 node,
							  const ClusterWalHistoryImage *history)
{
	if (history->count > CLUSTER_WAL_HISTORY_MAX_RECORDS
		|| history->terminal_count > CLUSTER_WAL_HISTORY_MAX_RECORDS - history->count)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	for (uint32 i = 0; i < history->terminal_count; i++) {
		const ClusterWalTerminalRef *ref = &history->terminals[i];
		if (ref->incarnation == 0 || ref->generation == 0 || bytes_are_zero(ref->sha256, 32)
			|| (i > 0 && ref->incarnation <= history->terminals[i - 1].incarnation))
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (ref->incarnation == root->records[node].identity.origin_owner_incarnation)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		for (uint32 j = 0; j < history->count; j++)
			if (ref->incarnation == history->records[j].snapshot.identity.origin_owner_incarnation)
				return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
decode_history_version(const uint8 *bytes, size_t len, const ControlRootImage *root,
					   uint32 origin_node, ClusterWalHistoryImage *out, uint16 version)
{
	ClusterControlRootResult result;
	uint8 hash[32];
	uint32 count, terminals = 0;
	uint16 manifest_version, header_bytes;
	uint64 body_bytes;
	bool valid_size = len >= 68 && len <= CLUSTER_WAL_HISTORY_MAX_BYTES;
	bool alias = history_overlaps_output(root, sizeof(*root), out)
				 || (valid_size && history_overlaps_output(bytes, len, out));

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (alias || bytes == NULL || root == NULL || origin_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!valid_size)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (root->header.format_version != version
		&& !(version == 3 && control_root_has_v3_records(root)))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (!root->present[origin_node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (root->refs[origin_node].history_generation == 0
		&& bytes_are_zero(root->refs[origin_node].history_sha256, 32))
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (root->refs[origin_node].history_generation == 0
		|| bytes_are_zero(root->refs[origin_node].history_sha256, 32))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (memcmp(bytes, "PGWH", 4) != 0)
		return CLUSTER_CONTROL_ROOT_BAD_MAGIC;
	manifest_version = read_u16_le(bytes + 4);
	if (manifest_version != 1 && !(manifest_version == 2 && version == 3))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	header_bytes = manifest_version == 1 ? CLUSTER_WAL_HISTORY_HEADER_BYTES
										 : CLUSTER_WAL_HISTORY_V2_HEADER_BYTES;
	if (len < header_bytes + 4)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (manifest_version == 2) {
		terminals = read_u32_le(bytes + 64);
		if (!bytes_are_zero(bytes + 72, 24))
			return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
		if (terminals == 0 || terminals > CLUSTER_WAL_HISTORY_MAX_RECORDS
			|| read_u32_le(bytes + 68) != CLUSTER_WAL_TERMINAL_REF_BYTES)
			return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	}
	count = read_u32_le(bytes + 8);
	body_bytes = (uint64)count * CLUSTER_CONTROL_ROOT_RECORD_BYTES
				 + (uint64)terminals * CLUSTER_WAL_TERMINAL_REF_BYTES;
	if (read_u16_le(bytes + 6) != header_bytes
		|| count > CLUSTER_WAL_HISTORY_MAX_RECORDS - terminals
		|| read_u32_le(bytes + 12) != CLUSTER_CONTROL_ROOT_RECORD_BYTES
		|| read_u64_le(bytes + 16) != body_bytes || len != header_bytes + body_bytes + 4)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (read_u64_le(bytes + 24) != root->header.system_identifier
		|| memcmp(bytes + 32, root->header.storage_uuid, 16) != 0
		|| memcmp(bytes + 48, root->header.authority_uuid, 16) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (read_u32_le(bytes + len - 4) != control_root_crc(bytes, len - 4))
		return CLUSTER_CONTROL_ROOT_BAD_BODY_CRC;
	if (!control_root_sha256(bytes, len, hash))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (memcmp(hash, root->refs[origin_node].history_sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;

	for (uint32 i = 0; i < count; i++) {
		const uint8 *src = bytes + header_bytes + (size_t)i * CLUSTER_CONTROL_ROOT_RECORD_BYTES;
		ClusterWalHistoryRecord *record = &out->records[i];
		uint64 incarnation;

		result = decode_record(src, origin_node + 1, &root->header, &record->snapshot,
							   &record->record_crc32c, CONTROL_ROOT_RECORD_VERSION_V2,
							   &record->refs, NULL);
		if (result == CLUSTER_CONTROL_ROOT_ABSENT)
			result = CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto refused;
		incarnation = record->snapshot.identity.origin_owner_incarnation;
		if (incarnation == root->records[origin_node].identity.origin_owner_incarnation) {
			result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
			goto refused;
		}
		/* A flat set preserves all retained writers without recursive traversal.
		 * Namespace aliases must not create two claims for one generation path.
		 * Numeric ordering here is canonical encoding only, never a redo order.
		 */
		if (record->refs.history_generation != 0 || !bytes_are_zero(record->refs.history_sha256, 32)
			|| (i > 0
				&& incarnation <= out->records[i - 1].snapshot.identity.origin_owner_incarnation)) {
			result = CLUSTER_CONTROL_ROOT_RANGE_INVALID;
			goto refused;
		}
		record->publisher_incarnation = read_u64_le(src + 144);
		record->publisher_node = read_u32_le(src + 152);
	}
	out->count = count;
	out->terminal_count = terminals;
	for (uint32 i = 0; i < terminals; i++) {
		const uint8 *src = bytes + header_bytes + (size_t)count * CLUSTER_CONTROL_ROOT_RECORD_BYTES
						   + (size_t)i * CLUSTER_WAL_TERMINAL_REF_BYTES;
		out->terminals[i].incarnation = read_u64_le(src);
		out->terminals[i].generation = read_u64_le(src + 8);
		memcpy(out->terminals[i].sha256, src + 16, 32);
	}
	result = history_terminal_set_validate(root, origin_node, out);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto refused;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
refused:
	memset(out, 0, sizeof(*out));
	return result;
}

/* PGRAC: bounded encoder inputs cannot alias either caller-owned output.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static bool
history_ranges_overlap(const void *a, size_t na, const void *b, size_t nb)
{
	uintptr_t x = (uintptr_t)a, y = (uintptr_t)b;
	return a != NULL && b != NULL && (x <= y ? y - x < na : x - y < nb);
}

static ClusterControlRootResult
encode_history_version(const ControlRootImage *root, uint32 origin_node,
					   const ClusterWalHistoryImage *history,
					   uint8 bytes[CLUSTER_WAL_HISTORY_MAX_BYTES], size_t *length, uint16 version)
{
	ClusterControlRootResult result;
	size_t len, header_bytes;
	bool alias
		= history_ranges_overlap(root, sizeof(*root), bytes, CLUSTER_WAL_HISTORY_MAX_BYTES)
		  || history_ranges_overlap(history, sizeof(*history), bytes, CLUSTER_WAL_HISTORY_MAX_BYTES)
		  || history_ranges_overlap(root, sizeof(*root), length, sizeof(*length))
		  || history_ranges_overlap(history, sizeof(*history), length, sizeof(*length))
		  || history_ranges_overlap(bytes, CLUSTER_WAL_HISTORY_MAX_BYTES, length, sizeof(*length));

	if (bytes != NULL)
		memset(bytes, 0, CLUSTER_WAL_HISTORY_MAX_BYTES);
	if (length != NULL)
		*length = 0;
	if (alias || root == NULL || history == NULL || bytes == NULL || length == NULL
		|| origin_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (root->header.format_version != version)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (!root->present[origin_node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (history->terminal_count != 0 && version != 3)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	result = history_terminal_set_validate(root, origin_node, history);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (root->records[origin_node].identity.origin_node_id != (int32)origin_node)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	result = snapshot_validate(&root->records[origin_node], origin_node + 1,
							   root->header.system_identifier, root->header.storage_uuid,
							   root->header.authority_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	for (uint32 i = 0; i < history->count; i++) {
		const ClusterWalHistoryRecord *r = &history->records[i];
		uint64 incarnation = r->snapshot.identity.origin_owner_incarnation;
		result = snapshot_validate(&r->snapshot, origin_node + 1, root->header.system_identifier,
								   root->header.storage_uuid, root->header.authority_uuid, true);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = record_refs_v2_validate(&r->refs);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (r->snapshot.identity.origin_node_id != (int32)origin_node
			|| incarnation == root->records[origin_node].identity.origin_owner_incarnation)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		if (r->refs.history_generation != 0 || !bytes_are_zero(r->refs.history_sha256, 32)
			|| (i > 0
				&& incarnation
					   <= history->records[i - 1].snapshot.identity.origin_owner_incarnation))
			return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
		if (r->publisher_incarnation == 0 || r->publisher_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
			|| r->snapshot.lifecycle_reason < CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT
			|| r->snapshot.lifecycle_reason > CLUSTER_CONTROL_ROOT_PUBLISH_COPY_REPAIR)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	}
	header_bytes = history->terminal_count == 0 ? CLUSTER_WAL_HISTORY_HEADER_BYTES
												: CLUSTER_WAL_HISTORY_V2_HEADER_BYTES;
	len = header_bytes + (size_t)history->count * CLUSTER_CONTROL_ROOT_RECORD_BYTES
		  + (size_t)history->terminal_count * CLUSTER_WAL_TERMINAL_REF_BYTES + 4;
	memcpy(bytes, "PGWH", 4);
	write_u16_le(bytes + 4, history->terminal_count == 0 ? 1 : 2);
	write_u16_le(bytes + 6, header_bytes);
	write_u32_le(bytes + 8, history->count);
	write_u32_le(bytes + 12, CLUSTER_CONTROL_ROOT_RECORD_BYTES);
	write_u64_le(bytes + 16, len - header_bytes - 4);
	write_u64_le(bytes + 24, root->header.system_identifier);
	memcpy(bytes + 32, root->header.storage_uuid, 16);
	memcpy(bytes + 48, root->header.authority_uuid, 16);
	if (history->terminal_count != 0) {
		write_u32_le(bytes + 64, history->terminal_count);
		write_u32_le(bytes + 68, CLUSTER_WAL_TERMINAL_REF_BYTES);
	}
	for (uint32 i = 0; i < history->count; i++) {
		const ClusterWalHistoryRecord *r = &history->records[i];
		encode_record_version(bytes + header_bytes + (size_t)i * CLUSTER_CONTROL_ROOT_RECORD_BYTES,
							  &r->snapshot, r->publisher_incarnation, r->publisher_node,
							  (ClusterControlRootPublishReason)r->snapshot.lifecycle_reason,
							  CONTROL_ROOT_RECORD_VERSION_V2, &r->refs, NULL);
	}
	for (uint32 i = 0; i < history->terminal_count; i++) {
		const ClusterWalTerminalRef *ref = &history->terminals[i];
		uint8 *dst = bytes + header_bytes
					 + (size_t)history->count * CLUSTER_CONTROL_ROOT_RECORD_BYTES
					 + (size_t)i * CLUSTER_WAL_TERMINAL_REF_BYTES;
		write_u64_le(dst, ref->incarnation);
		write_u64_le(dst + 8, ref->generation);
		memcpy(dst + 16, ref->sha256, 32);
	}
	write_u32_le(bytes + len - 4, control_root_crc(bytes, len - 4));
	*length = len;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v2_history_decode(const uint8 *bytes, size_t len, const ControlRootImage *root,
									   uint32 origin_node, ClusterWalHistoryImage *out)
{
	return decode_history_version(bytes, len, root, origin_node, out,
								  CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v2_history_encode(const ControlRootImage *root, uint32 origin_node,
									   const ClusterWalHistoryImage *history,
									   uint8 bytes[CLUSTER_WAL_HISTORY_MAX_BYTES], size_t *length)
{
	return encode_history_version(root, origin_node, history, bytes, length,
								  CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v3_history_decode(const uint8 *bytes, size_t len, const ControlRootImage *root,
									   uint32 origin_node, ClusterWalHistoryImage *out)
{
	return decode_history_version(bytes, len, root, origin_node, out,
								  CONTROL_ROOT_HEADER_VERSION_V3);
}

ClusterControlRootResult
cluster_control_root_v3_history_encode(const ControlRootImage *root, uint32 origin_node,
									   const ClusterWalHistoryImage *history,
									   uint8 bytes[CLUSTER_WAL_HISTORY_MAX_BYTES], size_t *length)
{
	return encode_history_version(root, origin_node, history, bytes, length,
								  CONTROL_ROOT_HEADER_VERSION_V3);
}

static void
encode_header_version(ControlRootImage *image, uint16 version)
{
	uint8 *dst = image->bytes;

	memset(dst, 0, CLUSTER_CONTROL_ROOT_HEADER_BYTES);
	memcpy(dst, CONTROL_ROOT_HEADER_MAGIC, 4);
	write_u16_le(dst + 4, version);
	write_u16_le(dst + 6, CLUSTER_CONTROL_ROOT_HEADER_BYTES);
	write_u16_le(dst + 8, CLUSTER_CONTROL_ROOT_RECORD_BYTES);
	write_u16_le(dst + 10, CLUSTER_CONTROL_ROOT_RECORD_COUNT);
	write_u32_le(dst + 12, CONTROL_ROOT_ENDIAN_TAG);
	write_u64_le(dst + 16, image->header.file_txn_seq);
	write_u64_le(dst + 24, image->header.system_identifier);
	memcpy(dst + 32, image->header.storage_uuid, 16);
	memcpy(dst + 48, image->header.authority_uuid, 16);
	write_u64_le(dst + 64, image->header.lineage_kind == PGRAC_CONTROL_LINEAGE_CREATION_V1
							   ? CLUSTER_CONTROL_ROOT_FORMAT_CREATION_FLAGS_V1
							   : CLUSTER_CONTROL_ROOT_FORMAT_FLAGS_V1);
	write_u16_le(dst + 72, version);
	write_u16_le(dst + 74, version);
	write_u32_le(dst + 76, image->header.activation_state);
	write_u64_le(dst + 80, (uint64)image->header.created_at_usec);
	write_u64_le(dst + 88, (uint64)image->header.published_at_usec);
	image->header.body_crc32c
		= control_root_crc(image->bytes + CONTROL_ROOT_BODY_OFFSET,
						   CLUSTER_CONTROL_ROOT_FILE_BYTES - CONTROL_ROOT_BODY_OFFSET);
	write_u32_le(dst + 96, image->header.body_crc32c);
	memcpy(dst + 100, image->header.migration_round_sha256, PG_SHA256_DIGEST_LENGTH);
	memcpy(dst + 132, image->header.source_wal_state_sha256, PG_SHA256_DIGEST_LENGTH);
	write_u64_le(dst + 164, image->header.migration_prepare_generation);
	write_u64_le(dst + 172, image->header.migration_transition_epoch);
	write_u64_le(dst + 180, image->header.source_feature_bitmap);
	write_u64_le(dst + 188, image->header.target_feature_bitmap);
	image->header.format_version = version;
	if (version == CONTROL_ROOT_HEADER_VERSION_V2 || version == CONTROL_ROOT_HEADER_VERSION_V3) {
		const ControlRootCommonV2 *common = &image->header.v2;

		write_u32_le(dst + 196, common->database_state);
		write_u64_le(dst + 200, common->database_incarnation);
		write_u64_le(dst + 208, common->formation_seq);
		write_u64_le(dst + 216, common->configured[0]);
		write_u64_le(dst + 224, common->configured[1]);
		write_u64_le(dst + 232, common->serving[0]);
		write_u64_le(dst + 240, common->serving[1]);
		write_u64_le(dst + 248, common->config_generation);
		memcpy(dst + 256, common->config_sha256, 32);
		write_u64_le(dst + 288, common->control_image_generation);
		memcpy(dst + 296, common->control_image_sha256, 32);
		write_u64_le(dst + 328, common->catalog_manifest_generation);
		write_u64_le(dst + 336, common->global_scn_high_water);
		memcpy(dst + 344, common->catalog_manifest_sha256, 32);
	}
	image->header.header_crc32c = control_root_crc(dst, CONTROL_ROOT_HEADER_CRC_OFFSET);
	write_u32_le(dst + CONTROL_ROOT_HEADER_CRC_OFFSET, image->header.header_crc32c);
}

static void
encode_header(ControlRootImage *image)
{
	encode_header_version(image, CONTROL_ROOT_FORMAT_VERSION);
}

static ClusterControlRootResult
startup_ref_validate(const ControlRootImage *image, uint16 node)
{
	const ControlRootStartupRefV3 *ref = &image->startup[node];
	const ControlRootCommonV2 *common = &image->header.v2;
	uint64 bit = UINT64_C(1) << (node % 64);
	uint32 lifecycle = image->records[node].lifecycle;

	if ((ref->generation == 0) != bytes_are_zero(ref->sha256, 32))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (ref->generation == 0)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	if (!image->present[node] || (common->configured[node / 64] & bit) == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if ((common->serving[node / 64] & bit) != 0
		|| (lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			&& lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
		|| common->database_state >= CLUSTER_CONTROL_ROOT_DATABASE_CLOSED)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
decode_image_version(ControlRootImage *image, const uint8 current_uuid[16], uint64 current_sysid,
					 uint16 expected_version)
{
	const uint8 *src = image->bytes;
	uint32 stored_crc;
	uint16 i;
	bool extended = expected_version == CONTROL_ROOT_HEADER_VERSION_V2
					|| expected_version == CONTROL_ROOT_HEADER_VERSION_V3;

	memset(&image->header, 0, sizeof(image->header));
	memset(image->records, 0, sizeof(image->records));
	memset(image->refs, 0, sizeof(image->refs));
	memset(image->startup, 0, sizeof(image->startup));
	memset(image->publisher_incarnation, 0, sizeof(image->publisher_incarnation));
	memset(image->publisher_node, 0, sizeof(image->publisher_node));
	memset(image->record_crc32c, 0, sizeof(image->record_crc32c));
	memset(image->present, 0, sizeof(image->present));
	if (memcmp(src, CONTROL_ROOT_HEADER_MAGIC, 4) != 0)
		return CLUSTER_CONTROL_ROOT_BAD_MAGIC;
	if (read_u16_le(src + 4) != expected_version
		|| read_u16_le(src + 6) != CLUSTER_CONTROL_ROOT_HEADER_BYTES
		|| read_u16_le(src + 8) != CLUSTER_CONTROL_ROOT_RECORD_BYTES
		|| read_u16_le(src + 10) != CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| read_u16_le(src + 72) != expected_version || read_u16_le(src + 74) != expected_version
		|| (read_u64_le(src + 64) != CLUSTER_CONTROL_ROOT_FORMAT_FLAGS_V1
			&& !(expected_version == CONTROL_ROOT_HEADER_VERSION_V3
				 && read_u64_le(src + 64) == CLUSTER_CONTROL_ROOT_FORMAT_CREATION_FLAGS_V1)))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (read_u32_le(src + 12) != CONTROL_ROOT_ENDIAN_TAG)
		return CLUSTER_CONTROL_ROOT_BAD_ENDIAN;
	stored_crc = read_u32_le(src + CONTROL_ROOT_HEADER_CRC_OFFSET);
	if (stored_crc != control_root_crc(src, CONTROL_ROOT_HEADER_CRC_OFFSET))
		return CLUSTER_CONTROL_ROOT_BAD_HEADER_CRC;
	if (!bytes_are_zero(src + (extended ? 376 : 196), extended ? 128 : 308)
		|| !bytes_are_zero(src + 508, 4))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	image->header.file_txn_seq = read_u64_le(src + 16);
	image->header.system_identifier = read_u64_le(src + 24);
	memcpy(image->header.storage_uuid, src + 32, 16);
	memcpy(image->header.authority_uuid, src + 48, 16);
	image->header.activation_state = read_u32_le(src + 76);
	image->header.lineage_kind
		= read_u64_le(src + 64) == CLUSTER_CONTROL_ROOT_FORMAT_CREATION_FLAGS_V1
			  ? PGRAC_CONTROL_LINEAGE_CREATION_V1
			  : PGRAC_CONTROL_LINEAGE_MIGRATION_V1;
	image->header.created_at_usec = (int64)read_u64_le(src + 80);
	image->header.published_at_usec = (int64)read_u64_le(src + 88);
	image->header.body_crc32c = read_u32_le(src + 96);
	memcpy(image->header.migration_round_sha256, src + 100, PG_SHA256_DIGEST_LENGTH);
	memcpy(image->header.source_wal_state_sha256, src + 132, PG_SHA256_DIGEST_LENGTH);
	image->header.migration_prepare_generation = read_u64_le(src + 164);
	image->header.migration_transition_epoch = read_u64_le(src + 172);
	image->header.source_feature_bitmap = read_u64_le(src + 180);
	image->header.target_feature_bitmap = read_u64_le(src + 188);
	image->header.header_crc32c = stored_crc;
	image->header.format_version = expected_version;
	if (image->header.file_txn_seq == 0 || image->header.system_identifier == 0
		|| image->header.system_identifier != current_sysid
		|| memcmp(image->header.storage_uuid, current_uuid, 16) != 0
		|| !uuid_v4_valid(image->header.authority_uuid))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (image->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_PREPARED
		&& image->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (bytes_are_zero(image->header.migration_round_sha256, PG_SHA256_DIGEST_LENGTH)
		|| bytes_are_zero(image->header.source_wal_state_sha256, PG_SHA256_DIGEST_LENGTH)
		|| image->header.migration_prepare_generation == 0
		|| (image->header.lineage_kind == PGRAC_CONTROL_LINEAGE_CREATION_V1
			&& (image->header.migration_prepare_generation != 1
				|| image->header.migration_transition_epoch != 0
				|| image->header.source_feature_bitmap != 0))
		|| !cluster_control_root_feature_bitmap_is_known(image->header.source_feature_bitmap)
		|| !cluster_control_root_feature_bitmap_is_known(image->header.target_feature_bitmap)
		|| (image->header.target_feature_bitmap
			& PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0)
		return CLUSTER_CONTROL_ROOT_MIXED_VERSION;
	if (extended) {
		ControlRootCommonV2 *common = &image->header.v2;
		ClusterControlRootResult result;

		common->database_state = read_u32_le(src + 196);
		common->database_incarnation = read_u64_le(src + 200);
		common->formation_seq = read_u64_le(src + 208);
		common->configured[0] = read_u64_le(src + 216);
		common->configured[1] = read_u64_le(src + 224);
		common->serving[0] = read_u64_le(src + 232);
		common->serving[1] = read_u64_le(src + 240);
		common->config_generation = read_u64_le(src + 248);
		memcpy(common->config_sha256, src + 256, 32);
		common->control_image_generation = read_u64_le(src + 288);
		memcpy(common->control_image_sha256, src + 296, 32);
		common->catalog_manifest_generation = read_u64_le(src + 328);
		common->global_scn_high_water = read_u64_le(src + 336);
		memcpy(common->catalog_manifest_sha256, src + 344, 32);
		result = common_v2_validate(common);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (image->header.body_crc32c
		!= control_root_crc(src + CONTROL_ROOT_BODY_OFFSET,
							CLUSTER_CONTROL_ROOT_FILE_BYTES - CONTROL_ROOT_BODY_OFFSET))
		return CLUSTER_CONTROL_ROOT_BAD_BODY_CRC;

	for (i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; i++) {
		const uint8 *record = src + CLUSTER_CONTROL_ROOT_HEADER_BYTES
							  + (size_t)i * CLUSTER_CONTROL_ROOT_RECORD_BYTES;
		ClusterControlRootResult result = decode_record(
			record, (uint16)(i + 1), &image->header, &image->records[i], &image->record_crc32c[i],
			expected_version, &image->refs[i], &image->startup[i]);

		if (result == CLUSTER_CONTROL_ROOT_ABSENT)
			continue;
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		image->present[i] = true;
		image->publisher_incarnation[i] = read_u64_le(record + 144);
		image->publisher_node[i] = read_u32_le(record + 152);
		if (expected_version == CONTROL_ROOT_HEADER_VERSION_V3) {
			result = startup_ref_validate(image, i);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
		}
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: these codecs validate representation, not proof of publication.
 * Existing v1 file APIs never call them. Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
decode_extended_image(const uint8 *bytes, size_t len, const uint8 storage_uuid[16],
					  uint64 system_identifier, ControlRootImage *out, uint16 version)
{
	ClusterControlRootResult result;
	uint8 expected_uuid[16];

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (bytes == NULL || storage_uuid == NULL || system_identifier == 0
		|| bytes_are_zero(storage_uuid, 16)) {
		memset(out, 0, sizeof(*out));
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	}
	if (len != CLUSTER_CONTROL_ROOT_FILE_BYTES) {
		memset(out, 0, sizeof(*out));
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	}
	memcpy(expected_uuid, storage_uuid, sizeof(expected_uuid));
	memmove(out->bytes, bytes, len);
	result = decode_image_version(out, expected_uuid, system_identifier, version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

static ClusterControlRootResult
encode_extended_image(ControlRootImage *image, uint16 version)
{
	ClusterControlRootResult result;
	uint8 expected_uuid[16];
	uint64 system_identifier;
	uint16 i;

	if (image == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(image->bytes, 0, sizeof(image->bytes));
	if (image->header.format_version != version
		|| (image->header.lineage_kind != PGRAC_CONTROL_LINEAGE_MIGRATION_V1
			&& !(version == CONTROL_ROOT_HEADER_VERSION_V3
				 && image->header.lineage_kind == PGRAC_CONTROL_LINEAGE_CREATION_V1)))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (version != CONTROL_ROOT_HEADER_VERSION_V3
		&& !bytes_are_zero(image->startup, sizeof(image->startup)))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (bytes_are_zero(image->header.storage_uuid, 16))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	result = common_v2_validate(&image->header.v2);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	for (i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++i) {
		if (!image->present[i]) {
			if (!bytes_are_zero(&image->records[i], sizeof(image->records[i]))
				|| !bytes_are_zero(&image->refs[i], sizeof(image->refs[i]))
				|| !bytes_are_zero(&image->startup[i], sizeof(image->startup[i]))
				|| image->publisher_incarnation[i] != 0 || image->publisher_node[i] != 0)
				return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
			continue;
		}
		result = snapshot_validate(&image->records[i], i + 1, image->header.system_identifier,
								   image->header.storage_uuid, image->header.authority_uuid, true);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (image->records[i].identity.origin_node_id != i)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		if (image->publisher_incarnation[i] == 0 || image->publisher_node[i] >= 128)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		result = record_refs_v2_validate(&image->refs[i]);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (version == CONTROL_ROOT_HEADER_VERSION_V3) {
			result = startup_ref_validate(image, i);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
		}
	}
	for (i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++i)
		if (image->present[i])
			encode_record_version(
				image->bytes + CLUSTER_CONTROL_ROOT_HEADER_BYTES
					+ (size_t)i * CLUSTER_CONTROL_ROOT_RECORD_BYTES,
				&image->records[i], image->publisher_incarnation[i], image->publisher_node[i],
				(ClusterControlRootPublishReason)image->records[i].lifecycle_reason, version,
				&image->refs[i], &image->startup[i]);
	encode_header_version(image, version);
	memcpy(expected_uuid, image->header.storage_uuid, sizeof(expected_uuid));
	system_identifier = image->header.system_identifier;
	result = decode_image_version(image, expected_uuid, system_identifier, version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(image->bytes, 0, sizeof(image->bytes));
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_decode(const uint8 *bytes, size_t len, const uint8 storage_uuid[16],
							   uint64 system_identifier, ControlRootImage *out)
{
	return decode_extended_image(bytes, len, storage_uuid, system_identifier, out,
								 CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v3_decode(const uint8 *bytes, size_t len, const uint8 storage_uuid[16],
							   uint64 system_identifier, ControlRootImage *out)
{
	return decode_extended_image(bytes, len, storage_uuid, system_identifier, out,
								 CONTROL_ROOT_HEADER_VERSION_V3);
}

ClusterControlRootResult
cluster_control_root_v2_encode(ControlRootImage *image)
{
	return encode_extended_image(image, CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v3_encode(ControlRootImage *image)
{
	return encode_extended_image(image, CONTROL_ROOT_HEADER_VERSION_V3);
}

/* PGRAC: immutable pending input, not proof of isolation, durable native
 * initialization or permission to serve. Author: SqlRush <sqlrush@gmail.com> */
static bool
startup_retained_predecessor_matches(const ClusterWalHistoryRecord *input,
									 const ClusterControlRootSnapshot *snapshot,
									 const ControlRootRecordRefsV2 *refs,
									 uint64 publisher_incarnation, uint32 publisher_node)
{
	/* Only the enclosing history reference changes when flattening a set.
	 * Every actual checkpoint/claim/anchor identity remains exact. */
	return memcmp(&input->snapshot, snapshot, sizeof(*snapshot)) == 0
		   && input->publisher_incarnation == publisher_incarnation
		   && input->publisher_node == publisher_node
		   && input->refs.anchor_generation == refs->anchor_generation
		   && memcmp(input->refs.anchor_sha256, refs->anchor_sha256, 32) == 0
		   && memcmp(input->refs.claim_sha256, refs->claim_sha256, 32) == 0;
}

static bool
startup_predecessor_in_union(const ClusterWalHistoryRecord *input, const ControlRootImage *root,
							 uint32 node, const ClusterWalHistoryImage *history)
{
	if (history->count > CLUSTER_WAL_HISTORY_MAX_RECORDS)
		return false;
	if (startup_retained_predecessor_matches(input, &root->records[node], &root->refs[node],
											 root->publisher_incarnation[node],
											 root->publisher_node[node]))
		return true;
	for (uint32 i = 0; i < history->count; i++) {
		const ClusterWalHistoryRecord *r = &history->records[i];
		if (startup_retained_predecessor_matches(input, &r->snapshot, &r->refs,
												 r->publisher_incarnation, r->publisher_node))
			return true;
	}
	return false;
}

/* An initialized source is a closed creation input, never evidence that an
 * admitted instance has exited.  Only its original creator can publish it.
 * These pure checks confer neither that ownership nor writer permission.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
startup_initialized_record(const ClusterControlRootSnapshot *record,
						   const ControlRootRecordRefsV2 *refs)
{
	return record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
		   && record->identity.root_lineage_seq == 1 && record->root_publish_seq == 1
		   && record->checkpoint_lower_lsn == record->tail_last_record_lsn
		   && record->tail_last_record_crc32c == record->checkpoint_record_crc32c
		   && (record->root_flags
			   & (CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
				  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID))
				  == 0
		   && record->recovered_through_lsn_exclusive == InvalidXLogRecPtr
		   && refs->history_generation == 0 && bytes_are_zero(refs->history_sha256, 32)
		   && refs->anchor_generation == 1;
}

static bool
startup_initialized_root(const ControlRootImage *root)
{
	if (root->header.lineage_kind != PGRAC_CONTROL_LINEAGE_CREATION_V1
		|| root->header.file_txn_seq != 1
		|| root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| root->header.v2.formation_seq != 1 || root->header.v2.serving[0] != 0
		|| root->header.v2.serving[1] != 0 || root->header.v2.config_generation != 1
		|| root->header.v2.control_image_generation != 1
		|| root->header.v2.catalog_manifest_generation != 1)
		return false;
	for (unsigned i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; i++) {
		bool required = (root->header.v2.configured[i / 64] & (UINT64_C(1) << (i % 64))) != 0;
		if (required != root->present[i])
			return false;
		if (required) {
			if (root->startup[i].generation != 1 || bytes_are_zero(root->startup[i].sha256, 32)
				|| !startup_initialized_record(&root->records[i], &root->refs[i]))
				return false;
		} else if (root->startup[i].generation != 0 || !bytes_are_zero(root->startup[i].sha256, 32))
			return false;
	}
	return true;
}

/* Canonical binding of original common objects and this immutable input.
 * Target/formation fields are deliberately excluded; hashing caller bytes
 * alone is not a creation/durability proof.  No on-disk fields are added. */
static bool
startup_initialized_digest(const ControlRootImage *root, const uint8 *input, uint8 hash[32])
{
	static const char domain[] = "PGRAC-INITIALIZED-V1";
	uint8 bytes[sizeof(domain) + 748], *p = bytes;

	memcpy(p, domain, sizeof(domain));
	p += sizeof(domain);
	memcpy(p, root->header.storage_uuid, 16);
	memcpy(p + 16, root->header.authority_uuid, 16);
	write_u64_le(p + 32, root->header.system_identifier);
	write_u64_le(p + 40, root->header.v2.database_incarnation);
	write_u64_le(p + 48, root->header.v2.configured[0]);
	write_u64_le(p + 56, root->header.v2.configured[1]);
	write_u64_le(p + 64, root->header.v2.config_generation);
	memcpy(p + 72, root->header.v2.config_sha256, 32);
	write_u64_le(p + 104, root->header.v2.control_image_generation);
	memcpy(p + 112, root->header.v2.control_image_sha256, 32);
	write_u64_le(p + 144, root->header.v2.catalog_manifest_generation);
	memcpy(p + 152, root->header.v2.catalog_manifest_sha256, 32);
	p += 184;
	memcpy(p, input + 16, 16);
	memcpy(p + 16, input + 256, 512);
	memcpy(p + 528, input + 152, 32);
	memcpy(p + 560, input + 116, 4);
	return control_root_sha256(bytes, sizeof(bytes), hash);
}

static ClusterControlRootResult
startup_decode_fields(const uint8 *bytes, const ControlRootImage *root, uint32 node,
					  const ControlRootStartupRefV3 *selected,
					  const ClusterWalHistoryImage *retained, ClusterWalStartupImage *out)
{
	ClusterControlRootResult result;
	ClusterWalThreadClaimRefV2 claim_ref;
	const uint8 *claim = bytes + 1280;
	uint8 hash[32];
	ClusterWalHistoryRecord *input = &out->predecessor;
	ClusterWalHistoryRecord *successor = &out->successor;
	uint64 segment_mask;
	bool initialized, seed;

	if (!control_root_has_v3_records(root))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (!root->present[node] || selected->generation == 0)
		return CLUSTER_CONTROL_ROOT_ABSENT;
	result = common_v2_validate(&root->header.v2);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (retained == NULL) {
		result = startup_ref_validate(root, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (memcmp(bytes, "PGWG", 4) != 0)
		return CLUSTER_CONTROL_ROOT_BAD_MAGIC;
	if (read_u16_le(bytes + 4) != 1)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (read_u16_le(bytes + 6) != CLUSTER_WAL_STARTUP_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (read_u32_le(bytes + 1532) != control_root_crc(bytes, 1532))
		return CLUSTER_CONTROL_ROOT_BAD_BODY_CRC;
	if (!bytes_are_zero(bytes + 184, 72) || !bytes_are_zero(bytes + 1424, 108))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (!control_root_sha256(bytes, CLUSTER_WAL_STARTUP_BYTES, hash))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (memcmp(hash, selected->sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;

	out->phase = read_u32_le(bytes + 8);
	out->input_kind = read_u32_le(bytes + 12);
	memcpy(out->operation_uuid, bytes + 16, 16);
	out->database_incarnation = read_u64_le(bytes + 32);
	out->config_generation = read_u64_le(bytes + 40);
	out->formation_epoch = read_u64_le(bytes + 48);
	out->predecessor_file_sequence = read_u64_le(bytes + 56);
	memcpy(out->predecessor_file_sha256, bytes + 64, 32);
	out->generation = read_u64_le(bytes + 96);
	out->first_segment_lsn = read_u64_le(bytes + 104);
	out->timeline = read_u32_le(bytes + 112);
	out->segment_size = read_u32_le(bytes + 116);
	memcpy(out->predecessor_evidence_sha256, bytes + 120, 32);
	out->input_record_start = read_u64_le(bytes + 152);
	out->input_record_end = read_u64_le(bytes + 160);
	out->input_record_crc = read_u32_le(bytes + 168);
	out->input_timeline = read_u32_le(bytes + 172);
	out->sealed_input_end = read_u64_le(bytes + 176);
	initialized = out->input_kind == CLUSTER_WAL_STARTUP_INITIALIZED;
	if (initialized && root->header.lineage_kind != PGRAC_CONTROL_LINEAGE_CREATION_V1)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	seed = initialized && out->formation_epoch == 0;
	if (out->phase < CLUSTER_WAL_STARTUP_RESERVED || out->phase > CLUSTER_WAL_STARTUP_DURABLE
		|| (out->input_kind != CLUSTER_WAL_STARTUP_CLEAN
			&& out->input_kind != CLUSTER_WAL_STARTUP_RECOVERED && !initialized))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (bytes_are_zero(out->operation_uuid, 16)
		|| bytes_are_zero(out->predecessor_evidence_sha256, 32) || out->config_generation == 0
		|| out->config_generation > root->header.v2.config_generation)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (seed) {
		if (out->phase != CLUSTER_WAL_STARTUP_RESERVED || out->generation != 1
			|| out->predecessor_file_sequence != 0
			|| !bytes_are_zero(out->predecessor_file_sha256, 32)
			|| out->first_segment_lsn != InvalidXLogRecPtr || !bytes_are_zero(bytes + 768, 656)
			|| retained != NULL || !startup_initialized_root(root))
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	} else if (out->formation_epoch == 0 || out->predecessor_file_sequence == 0
			   || out->predecessor_file_sequence >= root->header.file_txn_seq
			   || bytes_are_zero(out->predecessor_file_sha256, 32))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (out->database_incarnation != root->header.v2.database_incarnation
		|| out->generation != selected->generation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;

	result
		= decode_record(bytes + 256, node + 1, &root->header, &input->snapshot,
						&input->record_crc32c, CONTROL_ROOT_RECORD_VERSION_V2, &input->refs, NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result == CLUSTER_CONTROL_ROOT_ABSENT ? CLUSTER_CONTROL_ROOT_RANGE_INVALID : result;
	input->publisher_incarnation = read_u64_le(bytes + 256 + 144);
	input->publisher_node = read_u32_le(bytes + 256 + 152);
	if (retained != NULL
			? !startup_predecessor_in_union(input, root, node, retained)
			: (memcmp(&input->snapshot, &root->records[node], sizeof(input->snapshot)) != 0
			   || memcmp(&input->refs, &root->refs[node], sizeof(input->refs)) != 0
			   || input->publisher_incarnation != root->publisher_incarnation[node]
			   || input->publisher_node != root->publisher_node[node]))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (input->snapshot.lifecycle
		!= (out->input_kind == CLUSTER_WAL_STARTUP_RECOVERED
				? CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
				: CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (initialized
		&& (!startup_initialized_record(&input->snapshot, &input->refs)
			|| out->config_generation != 1 || (!seed && out->predecessor_file_sequence != 1)
			|| out->input_record_end != out->sealed_input_end))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if ((input->snapshot.root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) == 0
		|| (out->input_kind != CLUSTER_WAL_STARTUP_RECOVERED
			&& out->input_record_start != input->snapshot.tail_last_record_lsn)
		|| out->input_record_start < input->snapshot.checkpoint_lower_lsn
		|| out->input_record_crc != input->snapshot.checkpoint_record_crc32c
		|| out->input_timeline != input->snapshot.checkpoint_tli
		|| out->timeline != out->input_timeline || input->snapshot.tail_tli != out->input_timeline
		|| out->sealed_input_end != input->snapshot.validated_tail_lsn_exclusive
		|| out->input_record_end <= out->input_record_start
		|| out->input_record_end > out->sealed_input_end)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (out->input_kind == CLUSTER_WAL_STARTUP_RECOVERED
		&& ((input->snapshot.root_flags & CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID) == 0
			|| input->snapshot.recovered_through_lsn_exclusive != out->sealed_input_end
			|| input->snapshot.recovered_tli != out->input_timeline))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (!IsValidWalSegSize(out->segment_size))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (initialized && retained == NULL) {
		if (!startup_initialized_digest(root, bytes, hash))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (memcmp(hash, out->predecessor_evidence_sha256, 32) != 0)
			return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	}
	/* This selected creation input carries no target claim or mutation grant.
	 * Existing startup publishers continue to require a bound operation. */
	if (seed)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	segment_mask = out->segment_size - 1;
	if (out->sealed_input_end > UINT64_MAX - segment_mask
		|| out->first_segment_lsn != ((out->sealed_input_end + segment_mask) & ~segment_mask)
		|| out->first_segment_lsn > UINT64_MAX - SizeOfXLogLongPHD)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;

	/* The source identity constrains the database/origin. The new claim's CRC
 * and namespace are checked by the real claim decoder, independently of any
 * future successor record. Equality of bytes is not writer admission. */
	memset(&claim_ref, 0, sizeof(claim_ref));
	claim_ref.identity = input->snapshot.identity;
	claim_ref.identity.origin_owner_incarnation = read_u64_le(claim + 32);
	claim_ref.identity.root_lineage_seq = read_u64_le(claim + 72);
	claim_ref.identity.thread_claim_created_at = read_u64_le(claim + 80);
	claim_ref.identity.thread_claim_crc32c = read_u32_le(claim + 104);
	claim_ref.database_incarnation = out->database_incarnation;
	claim_ref.max_config_generation = out->config_generation;
	if (!control_root_sha256(claim, CLUSTER_WAL_CLAIM_V2_BYTES, claim_ref.claim_sha256))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result
		= cluster_wal_claim_v2_decode(claim, CLUSTER_WAL_CLAIM_V2_BYTES, &claim_ref, &out->claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (out->claim.config_generation != out->config_generation
		|| out->claim.identity.origin_owner_incarnation
			   == input->snapshot.identity.origin_owner_incarnation
		|| out->claim.identity.root_lineage_seq == input->snapshot.identity.root_lineage_seq)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (initialized && out->claim.identity.root_lineage_seq != 2)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (out->phase != CLUSTER_WAL_STARTUP_DURABLE) {
		if (!bytes_are_zero(bytes + 768, 512) || !bytes_are_zero(bytes + 1392, 32))
			return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}

	result = decode_record(bytes + 768, node + 1, &root->header, &successor->snapshot,
						   &successor->record_crc32c, CONTROL_ROOT_RECORD_VERSION_V2,
						   &successor->refs, NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result == CLUSTER_CONTROL_ROOT_ABSENT ? CLUSTER_CONTROL_ROOT_RANGE_INVALID : result;
	successor->publisher_incarnation = read_u64_le(bytes + 768 + 144);
	successor->publisher_node = read_u32_le(bytes + 768 + 152);
	if (!cluster_control_root_identity_equal(&successor->snapshot.identity, &out->claim.identity)
		|| memcmp(successor->refs.claim_sha256, claim_ref.claim_sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (successor->snapshot.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (!bytes_are_zero(bytes + 1392, 32))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (successor->snapshot.checkpoint_tli != out->timeline
		|| successor->snapshot.tail_tli != out->timeline
		|| successor->snapshot.checkpoint_lower_lsn < out->first_segment_lsn + SizeOfXLogLongPHD
		|| successor->snapshot.tail_last_record_lsn != successor->snapshot.checkpoint_lower_lsn
		|| successor->snapshot.validated_tail_lsn_exclusive
			   <= successor->snapshot.tail_last_record_lsn
		|| successor->snapshot.tail_last_record_crc32c
			   != successor->snapshot.checkpoint_record_crc32c
		|| (successor->snapshot.root_flags & CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID) != 0)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_startup_decode(const uint8 *bytes, size_t len, const ControlRootImage *root,
									   uint32 origin_node, ClusterWalStartupImage *out)
{
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(root, sizeof(*root), out, sizeof(*out))
				 || (len == CLUSTER_WAL_STARTUP_BYTES
					 && history_ranges_overlap(bytes, len, out, sizeof(*out)));

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (alias || bytes == NULL || root == NULL || origin_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (len != CLUSTER_WAL_STARTUP_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	result
		= startup_decode_fields(bytes, root, origin_node, &root->startup[origin_node], NULL, out);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

ClusterControlRootResult
cluster_wal_terminal_decode(const uint8 *bytes, size_t length, const ControlRootImage *root,
							uint32 node, const ClusterWalHistoryImage *history,
							const ClusterWalTerminalRef *ref, ClusterWalTerminalImage *out)
{
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	ClusterWalStartupObservation *observation;
	uint8 hash[32];
	bool alias = history_ranges_overlap(root, sizeof(*root), out, sizeof(*out))
				 || history_ranges_overlap(history, sizeof(*history), out, sizeof(*out))
				 || history_ranges_overlap(ref, sizeof(*ref), out, sizeof(*out))
				 || (length == CLUSTER_WAL_TERMINAL_BYTES
					 && history_ranges_overlap(bytes, length, out, sizeof(*out)));

	if (out == NULL)
		return result;
	memset(out, 0, sizeof(*out));
	if (alias || bytes == NULL || root == NULL || history == NULL || ref == NULL
		|| node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return result;
	if (!control_root_has_v3_records(root))
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (!root->present[node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (length != CLUSTER_WAL_TERMINAL_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (memcmp(bytes, "PGWG", 4) != 0)
		return CLUSTER_CONTROL_ROOT_BAD_MAGIC;
	if (read_u16_le(bytes + 4) != 2)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (read_u16_le(bytes + 6) != CLUSTER_WAL_TERMINAL_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	if (read_u32_le(bytes + 8) != CLUSTER_WAL_INITIALIZATION_TERMINATED)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (read_u32_le(bytes + 2300) != control_root_crc(bytes, 2300))
		return CLUSTER_CONTROL_ROOT_BAD_BODY_CRC;
	if (!bytes_are_zero(bytes + 108, 4) || !bytes_are_zero(bytes + 224, 32)
		|| !bytes_are_zero(bytes + 1792, 256) || !bytes_are_zero(bytes + 2120, 180))
		return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
	if (ref->incarnation == 0 || ref->generation == 0 || bytes_are_zero(ref->sha256, 32))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!control_root_sha256(bytes, length, hash))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (memcmp(hash, ref->sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	result = history_terminal_set_validate(root, node, history);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;

	out->closure_version = read_u32_le(bytes + 12);
	memcpy(out->operation_uuid, bytes + 16, 16);
	out->generation = read_u64_le(bytes + 32);
	out->database_incarnation = read_u64_le(bytes + 40);
	out->sealing_sequence = read_u64_le(bytes + 48);
	memcpy(out->sealing_sha256, bytes + 56, 32);
	out->formation_epoch = read_u64_le(bytes + 88);
	out->recoverer_incarnation = read_u64_le(bytes + 96);
	out->recoverer_node = read_u32_le(bytes + 104);
	out->ir_request_id = read_u64_le(bytes + 112);
	out->original_ref.generation = read_u64_le(bytes + 120);
	memcpy(out->original_ref.sha256, bytes + 128, 32);
	memcpy(out->isolation_sha256, bytes + 160, 32);
	memcpy(out->closure_sha256, bytes + 192, 32);
	memcpy(out->original, bytes + 256, CLUSTER_WAL_STARTUP_BYTES);
	result = CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (out->closure_version != 1 || out->generation != ref->generation
		|| out->database_incarnation != root->header.v2.database_incarnation
		|| out->sealing_sequence == 0 || out->sealing_sequence > root->header.file_txn_seq
		|| bytes_are_zero(out->sealing_sha256, 32) || out->formation_epoch == 0
		|| out->recoverer_incarnation == 0
		|| out->recoverer_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT || out->ir_request_id == 0
		|| bytes_are_zero(out->isolation_sha256, 32) || bytes_are_zero(out->closure_sha256, 32))
		goto refused;
	/* Historical validation retains the original hash and every predecessor
	 * field except its former enclosing history reference. Never follow that
	 * obsolete pointer and never interpret this as an active startup intent. */
	result = startup_decode_fields(out->original, root, node, &out->original_ref, history,
								   &out->initialization);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto refused;
	result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (out->initialization.phase != CLUSTER_WAL_STARTUP_INITIALIZING
		|| out->initialization.claim.identity.origin_owner_incarnation != ref->incarnation
		|| (out->recoverer_node == out->initialization.claim.identity.origin_node_id
			&& out->recoverer_incarnation == ref->incarnation)
		|| memcmp(out->operation_uuid, out->initialization.operation_uuid, 16) != 0
		|| out->initialization.predecessor_file_sequence >= out->sealing_sequence
		|| read_u32_le(bytes + 2068) != out->initialization.timeline)
		goto refused;
	observation = &out->observation;
	/* The selected embedded claim already binds this namespace. Keep the
	 * in-memory observation complete without adding a second disk field. */
	observation->tail.database_incarnation = out->initialization.claim.database_incarnation;
	observation->tail.complete_end = read_u64_le(bytes + 2048);
	observation->tail.last_record_start = read_u64_le(bytes + 2056);
	observation->tail.last_record_crc = read_u32_le(bytes + 2064);
	observation->tail.records = read_u64_le(bytes + 2072);
	observation->fpw_records = read_u64_le(bytes + 2080);
	observation->parameter_records = read_u64_le(bytes + 2088);
	result = CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	for (size_t offset = 2096; offset <= 2112; offset += 4)
		if (read_u32_le(bytes + offset) > PG_INT32_MAX)
			goto refused;
	observation->max_connections = read_u32_le(bytes + 2096);
	observation->max_worker_processes = read_u32_le(bytes + 2100);
	observation->max_wal_senders = read_u32_le(bytes + 2104);
	observation->max_prepared_xacts = read_u32_le(bytes + 2108);
	observation->max_locks_per_xact = read_u32_le(bytes + 2112);
	if (read_u32_le(bytes + 2116) > 1)
		goto refused;
	observation->fpw_disabled = read_u32_le(bytes + 2116) != 0;
	if (observation->fpw_records > observation->tail.records
		|| observation->parameter_records != observation->tail.records - observation->fpw_records
		|| (observation->fpw_records == 0 && observation->fpw_disabled)
		|| (observation->parameter_records == 0
				? !bytes_are_zero(bytes + 2096, 20)
				: observation->max_connections == 0 || observation->max_locks_per_xact == 0))
		goto refused;
	if (observation->tail.records == 0) {
		if (observation->tail.complete_end != 0 || observation->tail.last_record_start != 0
			|| observation->tail.last_record_crc != 0)
			goto refused;
	} else {
		if (observation->tail.last_record_start
				< out->initialization.first_segment_lsn + SizeOfXLogLongPHD
			|| observation->tail.complete_end <= observation->tail.last_record_start)
			goto refused;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
refused:
	memset(out, 0, sizeof(*out));
	return result;
}

ClusterControlRootResult
cluster_wal_terminal_encode(const ControlRootImage *root, uint32 node,
							const ClusterWalHistoryImage *history,
							const ClusterWalTerminalImage *terminal,
							uint8 bytes[CLUSTER_WAL_TERMINAL_BYTES], ClusterWalTerminalRef *ref)
{
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	ClusterWalTerminalImage check = { 0 };
	const ClusterWalStartupObservation *o;
	bool alias
		= history_ranges_overlap(root, sizeof(*root), bytes, CLUSTER_WAL_TERMINAL_BYTES)
		  || history_ranges_overlap(history, sizeof(*history), bytes, CLUSTER_WAL_TERMINAL_BYTES)
		  || history_ranges_overlap(terminal, sizeof(*terminal), bytes, CLUSTER_WAL_TERMINAL_BYTES)
		  || history_ranges_overlap(root, sizeof(*root), ref, sizeof(*ref))
		  || history_ranges_overlap(history, sizeof(*history), ref, sizeof(*ref))
		  || history_ranges_overlap(terminal, sizeof(*terminal), ref, sizeof(*ref))
		  || history_ranges_overlap(bytes, CLUSTER_WAL_TERMINAL_BYTES, ref, sizeof(*ref));
	if (bytes != NULL)
		memset(bytes, 0, CLUSTER_WAL_TERMINAL_BYTES);
	if (ref != NULL)
		memset(ref, 0, sizeof(*ref));
	if (alias || root == NULL || history == NULL || terminal == NULL || bytes == NULL || ref == NULL
		|| node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return result;
	if (root->header.format_version != CONTROL_ROOT_HEADER_VERSION_V3)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	result = startup_decode_fields(terminal->original, root, node, &terminal->original_ref, history,
								   &check.initialization);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	o = &terminal->observation;
	if (o->tail.database_incarnation != check.initialization.claim.database_incarnation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (o->checkpoint_records != 0 || o->checkpoint_start != 0 || o->checkpoint_end != 0
		|| o->checkpoint_crc != 0 || o->checkpoint_info != 0 || o->unsupported_records != 0
		|| !bytes_are_zero((const uint8 *)&o->checkpoint, sizeof(o->checkpoint)))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	memcpy(bytes, "PGWG", 4);
	write_u16_le(bytes + 4, 2);
	write_u16_le(bytes + 6, CLUSTER_WAL_TERMINAL_BYTES);
	write_u32_le(bytes + 8, CLUSTER_WAL_INITIALIZATION_TERMINATED);
	write_u32_le(bytes + 12, terminal->closure_version);
	memcpy(bytes + 16, terminal->operation_uuid, 16);
	write_u64_le(bytes + 32, terminal->generation);
	write_u64_le(bytes + 40, terminal->database_incarnation);
	write_u64_le(bytes + 48, terminal->sealing_sequence);
	memcpy(bytes + 56, terminal->sealing_sha256, 32);
	write_u64_le(bytes + 88, terminal->formation_epoch);
	write_u64_le(bytes + 96, terminal->recoverer_incarnation);
	write_u32_le(bytes + 104, terminal->recoverer_node);
	write_u64_le(bytes + 112, terminal->ir_request_id);
	write_u64_le(bytes + 120, terminal->original_ref.generation);
	memcpy(bytes + 128, terminal->original_ref.sha256, 32);
	memcpy(bytes + 160, terminal->isolation_sha256, 32);
	memcpy(bytes + 192, terminal->closure_sha256, 32);
	memcpy(bytes + 256, terminal->original, CLUSTER_WAL_STARTUP_BYTES);
	write_u64_le(bytes + 2048, o->tail.complete_end);
	write_u64_le(bytes + 2056, o->tail.last_record_start);
	write_u32_le(bytes + 2064, o->tail.last_record_crc);
	write_u32_le(bytes + 2068, check.initialization.timeline);
	write_u64_le(bytes + 2072, o->tail.records);
	write_u64_le(bytes + 2080, o->fpw_records);
	write_u64_le(bytes + 2088, o->parameter_records);
	write_u32_le(bytes + 2096, o->max_connections);
	write_u32_le(bytes + 2100, o->max_worker_processes);
	write_u32_le(bytes + 2104, o->max_wal_senders);
	write_u32_le(bytes + 2108, o->max_prepared_xacts);
	write_u32_le(bytes + 2112, o->max_locks_per_xact);
	write_u32_le(bytes + 2116, o->fpw_disabled ? 1 : 0);
	write_u32_le(bytes + 2300, control_root_crc(bytes, 2300));
	ref->incarnation = check.initialization.claim.identity.origin_owner_incarnation;
	ref->generation = terminal->generation;
	if (!control_root_sha256(bytes, CLUSTER_WAL_TERMINAL_BYTES, ref->sha256)) {
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		goto refused;
	}
	result = cluster_wal_terminal_decode(bytes, CLUSTER_WAL_TERMINAL_BYTES, root, node, history,
										 ref, &check);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
refused:
	memset(bytes, 0, CLUSTER_WAL_TERMINAL_BYTES);
	memset(ref, 0, sizeof(*ref));
	return result;
}

/* Shared field encoding only. Each caller validates the complete object set
 * through the existing decoder before returning any selected output. */
static void
startup_encode_fields(const ClusterWalStartupImage *startup, uint8 bytes[CLUSTER_WAL_STARTUP_BYTES])
{
	memcpy(bytes, "PGWG", 4);
	write_u16_le(bytes + 4, 1);
	write_u16_le(bytes + 6, CLUSTER_WAL_STARTUP_BYTES);
	write_u32_le(bytes + 8, startup->phase);
	write_u32_le(bytes + 12, startup->input_kind);
	memcpy(bytes + 16, startup->operation_uuid, 16);
	write_u64_le(bytes + 32, startup->database_incarnation);
	write_u64_le(bytes + 40, startup->config_generation);
	write_u64_le(bytes + 48, startup->formation_epoch);
	write_u64_le(bytes + 56, startup->predecessor_file_sequence);
	memcpy(bytes + 64, startup->predecessor_file_sha256, 32);
	write_u64_le(bytes + 96, startup->generation);
	write_u64_le(bytes + 104, startup->first_segment_lsn);
	write_u32_le(bytes + 112, startup->timeline);
	write_u32_le(bytes + 116, startup->segment_size);
	memcpy(bytes + 120, startup->predecessor_evidence_sha256, 32);
	write_u64_le(bytes + 152, startup->input_record_start);
	write_u64_le(bytes + 160, startup->input_record_end);
	write_u32_le(bytes + 168, startup->input_record_crc);
	write_u32_le(bytes + 172, startup->input_timeline);
	write_u64_le(bytes + 176, startup->sealed_input_end);
	encode_record_version(
		bytes + 256, &startup->predecessor.snapshot, startup->predecessor.publisher_incarnation,
		startup->predecessor.publisher_node,
		(ClusterControlRootPublishReason)startup->predecessor.snapshot.lifecycle_reason,
		CONTROL_ROOT_RECORD_VERSION_V2, &startup->predecessor.refs, NULL);
	if (startup->phase == CLUSTER_WAL_STARTUP_DURABLE) {
		encode_record_version(
			bytes + 768, &startup->successor.snapshot, startup->successor.publisher_incarnation,
			startup->successor.publisher_node,
			(ClusterControlRootPublishReason)startup->successor.snapshot.lifecycle_reason,
			CONTROL_ROOT_RECORD_VERSION_V2, &startup->successor.refs, NULL);
	}
}

ClusterControlRootResult
cluster_control_root_v3_startup_encode(const ControlRootImage *root, uint32 origin_node,
									   const ClusterWalStartupImage *startup,
									   uint8 bytes[CLUSTER_WAL_STARTUP_BYTES],
									   ControlRootStartupRefV3 *out_ref)
{
	ClusterControlRootResult result;
	ControlRootImage *prospective;
	ClusterWalStartupImage decoded;
	ControlRootStartupRefV3 ref;
	bool alias
		= history_ranges_overlap(root, sizeof(*root), bytes, CLUSTER_WAL_STARTUP_BYTES)
		  || history_ranges_overlap(startup, sizeof(*startup), bytes, CLUSTER_WAL_STARTUP_BYTES)
		  || history_ranges_overlap(root, sizeof(*root), out_ref, sizeof(*out_ref))
		  || history_ranges_overlap(startup, sizeof(*startup), out_ref, sizeof(*out_ref))
		  || history_ranges_overlap(bytes, CLUSTER_WAL_STARTUP_BYTES, out_ref, sizeof(*out_ref));

	if (bytes != NULL)
		memset(bytes, 0, CLUSTER_WAL_STARTUP_BYTES);
	if (out_ref != NULL)
		memset(out_ref, 0, sizeof(*out_ref));
	if (alias || root == NULL || startup == NULL || bytes == NULL || out_ref == NULL
		|| origin_node >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (root->header.format_version != CONTROL_ROOT_HEADER_VERSION_V3)
		return CLUSTER_CONTROL_ROOT_BAD_VERSION;
	if (!root->present[origin_node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (startup->generation == 0)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	/* Validate wide logical values before the narrow record encoding. The
	 * decoder must not accidentally bless a truncated lifecycle or identity. */
	for (unsigned i = 0; i < 2; i++) {
		const ClusterWalHistoryRecord *record
			= i == 0 ? &startup->predecessor : &startup->successor;

		if (i == 1 && startup->phase != CLUSTER_WAL_STARTUP_DURABLE) {
			if (!bytes_are_zero((const uint8 *)record, sizeof(*record)))
				return CLUSTER_CONTROL_ROOT_BAD_RESERVED;
			continue;
		}
		result
			= snapshot_validate(&record->snapshot, origin_node + 1, root->header.system_identifier,
								root->header.storage_uuid, root->header.authority_uuid, true);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (startup->input_kind == CLUSTER_WAL_STARTUP_INITIALIZED && startup->formation_epoch == 0) {
		if (!bytes_are_zero((const uint8 *)&startup->claim, sizeof(startup->claim))) {
			result = CLUSTER_CONTROL_ROOT_BAD_RESERVED;
			goto refused;
		}
	} else {
		result = cluster_wal_claim_v2_encode(&startup->claim, bytes + 1280);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto refused;
	}
	startup_encode_fields(startup, bytes);
	write_u32_le(bytes + 1532, control_root_crc(bytes, 1532));
	memset(&ref, 0, sizeof(ref));
	ref.generation = startup->generation;
	if (!control_root_sha256(bytes, CLUSTER_WAL_STARTUP_BYTES, ref.sha256)) {
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		goto refused;
	}
	/* Qualify the exact future binding without changing the selected root.
	 * A successful encoding is not a successful CAS or an admission decision. */
	prospective = palloc(sizeof(*prospective));
	*prospective = *root;
	prospective->startup[origin_node] = ref;
	result = cluster_control_root_v3_startup_decode(bytes, CLUSTER_WAL_STARTUP_BYTES, prospective,
													origin_node, &decoded);
	pfree(prospective);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out_ref = ref;
		return result;
	}
refused:
	memset(bytes, 0, CLUSTER_WAL_STARTUP_BYTES);
	return result;
}

/* The original creator constructs all references in memory before qualifying
 * the set. No sentinel reference is ever emitted or used as publication proof.
 * Ordinary startup consumes persisted inputs; it cannot call this to repair
 * an incomplete creation. Author: SqlRush <sqlrush@gmail.com> */
ClusterControlRootResult
cluster_control_root_v3_initialized_inputs(
	const ControlRootImage *sources,
	const uint8 operation_ids[CLUSTER_CONTROL_ROOT_RECORD_COUNT][16], uint32 segment_size,
	ControlRootImage *root,
	uint8 inputs[CLUSTER_CONTROL_ROOT_RECORD_COUNT][CLUSTER_WAL_STARTUP_BYTES])
{
	const Size inputs_size = CLUSTER_CONTROL_ROOT_RECORD_COUNT * CLUSTER_WAL_STARTUP_BYTES;
	const Size ids_size = CLUSTER_CONTROL_ROOT_RECORD_COUNT * 16;
	ControlRootImage *work;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	bool alias = history_ranges_overlap(sources, sizeof(*sources), root, sizeof(*root))
				 || history_ranges_overlap(sources, sizeof(*sources), inputs, inputs_size)
				 || history_ranges_overlap(operation_ids, ids_size, root, sizeof(*root))
				 || history_ranges_overlap(operation_ids, ids_size, inputs, inputs_size)
				 || history_ranges_overlap(root, sizeof(*root), inputs, inputs_size);

	/* In contrast to ordinary distinct outputs, an overlapping destination
	 * must not destroy the caller's source before it can report refusal. */
	if (alias)
		return result;
	if (root != NULL)
		memset(root, 0, sizeof(*root));
	if (inputs != NULL)
		memset(inputs, 0, inputs_size);
	if (sources == NULL || operation_ids == NULL || root == NULL || inputs == NULL)
		return result;
	if (!IsValidWalSegSize(segment_size))
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (!bytes_are_zero(sources->startup, sizeof(sources->startup)))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	work = palloc(sizeof(*work));
	*work = *sources;
	/* Validates the original wide carriers, namespace and references before
	 * any narrow encoding. It does not grant ownership of referenced files. */
	result = cluster_control_root_v3_encode(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto refused;
	for (unsigned node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++node) {
		const ClusterControlRootSnapshot *record = &work->records[node];
		ClusterWalStartupImage op = { 0 };
		uint8 *bytes = inputs[node];
		bool required = (work->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) != 0;

		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		if (required != work->present[node] || required == bytes_are_zero(operation_ids[node], 16))
			goto refused;
		if (!required)
			continue;
		if (!startup_initialized_record(record, &work->refs[node])) {
			result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			goto refused;
		}
		for (unsigned earlier = 0; earlier < node; ++earlier)
			if (memcmp(operation_ids[node], operation_ids[earlier], 16) == 0)
				goto refused;
		op.phase = CLUSTER_WAL_STARTUP_RESERVED;
		op.input_kind = CLUSTER_WAL_STARTUP_INITIALIZED;
		memcpy(op.operation_uuid, operation_ids[node], 16);
		op.database_incarnation = work->header.v2.database_incarnation;
		op.config_generation = 1;
		op.generation = 1;
		op.segment_size = segment_size;
		op.timeline = op.input_timeline = record->checkpoint_tli;
		op.input_record_start = record->tail_last_record_lsn;
		op.input_record_end = op.sealed_input_end = record->validated_tail_lsn_exclusive;
		op.input_record_crc = record->tail_last_record_crc32c;
		op.predecessor.snapshot = *record;
		op.predecessor.refs = work->refs[node];
		op.predecessor.publisher_incarnation = work->publisher_incarnation[node];
		op.predecessor.publisher_node = work->publisher_node[node];
		startup_encode_fields(&op, bytes);
		if (!startup_initialized_digest(work, bytes, bytes + 120)) {
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			goto refused;
		}
		write_u32_le(bytes + 1532, control_root_crc(bytes, 1532));
		work->startup[node].generation = 1;
		if (!control_root_sha256(bytes, CLUSTER_WAL_STARTUP_BYTES, work->startup[node].sha256)) {
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			goto refused;
		}
	}
	if (!startup_initialized_root(work)) {
		result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		goto refused;
	}
	result = cluster_control_root_v3_encode(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto refused;
	for (unsigned node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++node) {
		ClusterWalStartupImage decoded;
		if (!work->present[node])
			continue;
		result = cluster_control_root_v3_startup_decode(inputs[node], CLUSTER_WAL_STARTUP_BYTES,
														work, node, &decoded);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto refused;
	}
	*root = *work;
	pfree(work);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
refused:
	pfree(work);
	memset(inputs, 0, inputs_size);
	return result;
}

static ClusterControlRootResult
read_exact_file(const char *path, uint8 *bytes)
{
	struct stat st;
	size_t done = 0;
	int fd;

	if (!regular_or_absent_nosymlink(path, true))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return errno == ENOENT ? CLUSTER_CONTROL_ROOT_ABSENT : CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (fstat(fd, &st) != 0) {
		CloseTransientFile(fd);
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	if (st.st_size != CLUSTER_CONTROL_ROOT_FILE_BYTES) {
		CloseTransientFile(fd);
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	}
	while (done < CLUSTER_CONTROL_ROOT_FILE_BYTES) {
		ssize_t n = read(fd, bytes + done, CLUSTER_CONTROL_ROOT_FILE_BYTES - done);

		if (n <= 0) {
			CloseTransientFile(fd);
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
		done += (size_t)n;
	}
	if (CloseTransientFile(fd) != 0)
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
read_one_image_version(const char *path, const uint8 current_uuid[16], uint64 current_sysid,
					   ControlRootImage *image, uint16 version)
{
	ClusterControlRootResult result;

	result = read_exact_file(path, image->bytes);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return decode_image_version(image, current_uuid, current_sysid, version);
}

static ClusterControlRootResult
read_one_image(const char *path, const uint8 current_uuid[16], uint64 current_sysid,
			   ControlRootImage *image)
{
	return read_one_image_version(path, current_uuid, current_sysid, image,
								  CONTROL_ROOT_FORMAT_VERSION);
}

static bool
same_immutable_header(const ControlRootImage *left, const ControlRootImage *right)
{
	return left->header.lineage_kind == right->header.lineage_kind
		   && left->header.system_identifier == right->header.system_identifier
		   && memcmp(left->header.storage_uuid, right->header.storage_uuid, 16) == 0
		   && memcmp(left->header.authority_uuid, right->header.authority_uuid, 16) == 0
		   && memcmp(left->header.migration_round_sha256, right->header.migration_round_sha256,
					 PG_SHA256_DIGEST_LENGTH)
				  == 0
		   && memcmp(left->header.source_wal_state_sha256, right->header.source_wal_state_sha256,
					 PG_SHA256_DIGEST_LENGTH)
				  == 0
		   && left->header.migration_prepare_generation
				  == right->header.migration_prepare_generation
		   && left->header.migration_transition_epoch == right->header.migration_transition_epoch
		   && left->header.source_feature_bitmap == right->header.source_feature_bitmap
		   && left->header.target_feature_bitmap == right->header.target_feature_bitmap;
}

static ClusterControlRootResult
read_canonical_pair_version(ControlRootImage *primary, ControlRootImage *bak,
							const uint8 current_uuid[16], uint64 current_sysid, uint16 version)
{
	char primary_path[MAXPGPATH];
	char bak_path[MAXPGPATH];
	ClusterControlRootResult primary_result;
	ClusterControlRootResult bak_result;

	if (!build_control_path(primary_path, sizeof(primary_path), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(bak_path, sizeof(bak_path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	primary_result
		= read_one_image_version(primary_path, current_uuid, current_sysid, primary, version);
	bak_result = read_one_image_version(bak_path, current_uuid, current_sysid, bak, version);
	if (primary_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (bak_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (!same_immutable_header(primary, bak)
				|| bak->header.file_txn_seq > primary->header.file_txn_seq
				|| (bak->header.file_txn_seq == primary->header.file_txn_seq
					&& memcmp(primary->bytes, bak->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0))
				return CLUSTER_CONTROL_ROOT_COPY_DIVERGENT;
			return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
		}
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED;
	}
	if (bak_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return CLUSTER_CONTROL_ROOT_OK_BAK_BLOCKED;
	if (primary_result != CLUSTER_CONTROL_ROOT_ABSENT)
		return primary_result;
	return bak_result;
}

static ClusterControlRootResult
read_canonical_pair(ControlRootImage *primary, ControlRootImage *bak)
{
	uint8 current_uuid[16];
	uint64 current_sysid;

	if (!current_storage_uuid(current_uuid))
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	current_sysid = GetSystemIdentifier();
	if (current_sysid == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	return read_canonical_pair_version(primary, bak, current_uuid, current_sysid,
									   CONTROL_ROOT_FORMAT_VERSION);
}

/* PGRAC: read the exact common image selected by a primary v2 root. Holding
 * CF-S/X prevents an installer/GC from replacing the root or unlinking its
 * selected object during this read. No nested lock, projection or bak fallback.
 * This is deliberately NOT a per-thread startup view or admission decision.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
read_control_version(const uint8 storage_uuid[16], uint64 system_identifier, ControlRootImage *root,
					 ControlFileData *common, ClusterControlRootFileToken *token, uint16 version)
{
	ControlRootImage *bak;
	ClusterControlRootResult result;
	ClusterControlRootResult root_result;

	if (root != NULL)
		memset(root, 0, sizeof(*root));
	if (common != NULL)
		memset(common, 0, sizeof(*common));
	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (root == NULL || common == NULL || token == NULL || storage_uuid == NULL
		|| bytes_are_zero(storage_uuid, 16) || system_identifier == 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	/* Never run a write probe while holding CF. The enclosing adapter must
	 * already have qualified the storage contract and revalidate its writer
	 * authority separately if it intends to publish anything.
	 */
	result = storage_contract_check(storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* A single configured/surviving instance does not turn shared v2 storage
	 * into the legacy local-file profile. Qualification remains mandatory.
	 */
	if (cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	bak = palloc(sizeof(*bak));
	root_result = read_canonical_pair_version(root, bak, storage_uuid, system_identifier, version);
	pfree(bak);
	result = root_result;
	if (root_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| root_result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		result = cluster_cf_control_image_read_locked(root->header.v2.control_image_generation,
													  root->header.v2.control_image_sha256,
													  system_identifier, common);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			ClusterSharedConfigRef ref;
			ClusterSharedConfigImage config;

			/* PGRAC: a generation/hash without its exact configuration object
			 * is not a complete root view. This checks binding/representation,
			 * not GUC application or permission to serve.
			 * Author: SqlRush <sqlrush@gmail.com>
			 */
			memset(&ref, 0, sizeof(ref));
			ref.identity.system_identifier = system_identifier;
			ref.identity.database_incarnation = root->header.v2.database_incarnation;
			ref.identity.generation = root->header.v2.config_generation;
			memcpy(ref.identity.storage_uuid, root->header.storage_uuid, 16);
			memcpy(ref.identity.authority_uuid, root->header.authority_uuid, 16);
			memcpy(ref.identity.configured, root->header.v2.configured,
				   sizeof(ref.identity.configured));
			memcpy(ref.sha256, root->header.v2.config_sha256, 32);
			result = cluster_shared_config_read_locked(cluster_shared_data_dir, &ref, &config);
			cluster_shared_config_free(&config);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			make_file_token(root, token);
			if (token->file_txn_seq == 0)
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			else
				return root_result;
		}
	}
	/* A valid root alone must not escape after its selected image failed. */
	memset(root, 0, sizeof(*root));
	memset(common, 0, sizeof(*common));
	memset(token, 0, sizeof(*token));
	return result;
}

/* Read the claim and immutable anchor named by this selection. The caller
 * owns the CF grant and authenticates the ROOT and common control image. */
static ClusterControlRootResult
read_selected_thread_checkpoint(const ClusterControlRootIdentity *self, const ControlRootImage *root,
								const ControlFileData *common, ControlFileData *out,
								bool native_input, uint8 native_window[160])
{
	ClusterRecoveryAnchorRefV2 ref;
	ClusterWalThreadClaimRefV2 claim_ref;
	ClusterWalThreadClaimV2 claim;
	ClusterControlRootResult result;
	int index;

	if (!self->origin_thread_id || self->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	index = self->origin_thread_id - 1;
	if (!root->present[index])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	if (!cluster_control_root_identity_equal(self, &root->records[index].identity))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	/* PGRAC: neither the directory name nor an anchor substitutes for the
	 * physical root-selected generation claim. Keep the existing CF interval.
	 * Author: SqlRush <sqlrush@gmail.com>
	 */
	memset(&claim_ref, 0, sizeof(claim_ref));
	claim_ref.identity = root->records[index].identity;
	claim_ref.database_incarnation = root->header.v2.database_incarnation;
	claim_ref.max_config_generation = root->header.v2.config_generation;
	memcpy(claim_ref.claim_sha256, root->refs[index].claim_sha256, 32);
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &claim_ref, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	memset(&ref, 0, sizeof(ref));
	ref.identity = root->records[index].identity;
	ref.database_incarnation = root->header.v2.database_incarnation;
	ref.max_config_generation = root->header.v2.config_generation;
	ref.anchor_generation = root->refs[index].anchor_generation;
	memcpy(ref.anchor_sha256, root->refs[index].anchor_sha256, 32);
	memcpy(ref.claim_sha256, root->refs[index].claim_sha256, 32);
	if (native_input && native_window != NULL)
		result = cluster_recovery_anchor_v3_read_native_window_locked(&ref, common, out,
																	  native_window);
	else
		result = native_input ? cluster_recovery_anchor_v2_read_native_locked(&ref, common, out)
							  : cluster_recovery_anchor_v2_read_locked(&ref, common, out);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return cluster_recovery_anchor_v2_thread_state(&ref, &root->records[index], out);
}

/* PGRAC: root-selected common fields plus this exact thread's restart inputs.
 * All objects are consumed under the caller's existing CF-S/X; no nested CF
 * or compatibility fallback. The returned root remains necessary for the
 * subsequent lifecycle/config/admission checks, which this read cannot grant.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
read_thread_input_window(const ClusterControlRootIdentity *self, ControlRootImage *root,
						 ControlFileData *out, ClusterControlRootFileToken *token, uint16 version,
						 bool native_input, uint8 native_window[160])
{
	ControlFileData common;
	ClusterControlRootResult result, root_result;

	if (native_window != NULL)
		memset(native_window, 0, 160);
	if (root != NULL)
		memset(root, 0, sizeof(*root));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (self == NULL || root == NULL || out == NULL || token == NULL || self->origin_thread_id == 0
		|| self->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION)
		root_result = cluster_control_root_read_wal_inputs_locked(
			self->storage_uuid, self->system_identifier, root, &common, token);
	else
		root_result = read_control_version(self->storage_uuid, self->system_identifier, root,
										   &common, token, version);
	result = root_result;
	if (root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		goto fail;
	if (version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION && token->format_version != version) {
		result = CLUSTER_CONTROL_ROOT_MIXED_VERSION;
		goto fail;
	}
	result = read_selected_thread_checkpoint(self, root, &common, out, native_input, native_window);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto fail;
	return root_result;
fail:
	if (native_window != NULL)
		memset(native_window, 0, 160);
	memset(root, 0, sizeof(*root));
	memset(out, 0, sizeof(*out));
	memset(token, 0, sizeof(*token));
	return result;
}

static ClusterControlRootResult
read_thread_input(const ClusterControlRootIdentity *self, ControlRootImage *root,
				  ControlFileData *out, ClusterControlRootFileToken *token, uint16 version,
				  bool native_input)
{
	return read_thread_input_window(self, root, out, token, version, native_input, NULL);
}

static ClusterControlRootResult
read_thread_version(const ClusterControlRootIdentity *self, ControlRootImage *root,
					ControlFileData *out, ClusterControlRootFileToken *token, uint16 version)
{
	return read_thread_input(self, root, out, token, version, false);
}

ClusterControlRootResult
cluster_control_root_v2_read_control_locked(const uint8 storage_uuid[16], uint64 system_identifier,
											ControlRootImage *root, ControlFileData *common,
											ClusterControlRootFileToken *token)
{
	return read_control_version(storage_uuid, system_identifier, root, common, token,
								CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v2_read_thread_locked(const ClusterControlRootIdentity *self,
										   ControlRootImage *root, ControlFileData *out,
										   ClusterControlRootFileToken *token)
{
	return read_thread_version(self, root, out, token, CONTROL_ROOT_HEADER_VERSION_V2);
}

ClusterControlRootResult
cluster_control_root_v3_read_control_locked(const uint8 storage_uuid[16], uint64 system_identifier,
											ControlRootImage *root, ControlFileData *common,
											ClusterControlRootFileToken *token)
{
	return read_control_version(storage_uuid, system_identifier, root, common, token,
								CONTROL_ROOT_HEADER_VERSION_V3);
}

ClusterControlRootResult
cluster_control_root_v3_read_thread_locked(const ClusterControlRootIdentity *self,
										   ControlRootImage *root, ControlFileData *out,
										   ClusterControlRootFileToken *token)
{
	return read_thread_version(self, root, out, token, CONTROL_ROOT_HEADER_VERSION_V3);
}

/* PGRAC: derive observations for every configured predecessor, never an
 * ALIVE-based subset. A decoded clean state is still not exit evidence.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterControlRootResult
cluster_control_root_v3_clean_exit_cut(const uint8 *bytes, Size length,
									   const uint8 storage_uuid[16], uint64 system_identifier,
									   const ClusterFormationSnapshotV1 *formation,
									   ClusterStartupExitCut *out)
{
	ControlRootImage *root;
	ClusterStartupExitCut cut = { 0 };
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(bytes, length, out, sizeof(*out))
				 || history_ranges_overlap(storage_uuid, 16, out, sizeof(*out))
				 || history_ranges_overlap(formation, sizeof(*formation), out, sizeof(*out));
	int coordinator = -1;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || out == NULL || formation == NULL || bytes == NULL || storage_uuid == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (formation->local_epoch == 0 || formation->prebump_sync_active != 0
		|| formation->self_join_failed != 0
		|| !bytes_are_zero(formation->reserved, sizeof(formation->reserved))
		|| !bytes_are_zero(formation->pending_join_bitmap, sizeof(formation->pending_join_bitmap)))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	root = palloc(sizeof(*root));
	result = cluster_control_root_v3_decode(bytes, length, storage_uuid, system_identifier, root);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_CLOSED) {
		result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		goto done;
	}
	memcpy(cut.required, root->header.v2.configured, sizeof(cut.required));
	result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		uint8 bit = (uint8)(1u << (node % 8));
		if ((cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0) {
			if (formation->membership.membership_state[node] == CLUSTER_MEMBER_MEMBER)
				goto done;
			continue;
		}
		if (!root->present[node] || root->startup[node].generation != 0
			|| root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			|| formation->membership.membership_state[node] != CLUSTER_MEMBER_MEMBER
			|| ((formation->excluded_bitmap[node / 8] | formation->clean_departed_bitmap[node / 8]
				 | formation->removed_bitmap[node / 8])
				& bit)
				   != 0)
			goto done;
		cut.predecessor[node] = root->records[node].identity.origin_owner_incarnation;
		cut.observer[node] = formation->membership.last_admitted_incarnation[node];
		if (cut.predecessor[node] == 0 || cut.observer[node] <= cut.predecessor[node])
			goto done;
		/* Existing formation coordinator rule: the lowest MEMBER, not a
		 * new election or an independently liveness-filtered candidate. */
		if (coordinator < 0)
			coordinator = (int)node;
	}
	if (coordinator < 0)
		goto done;
	cut.key.coordinator = (uint32)coordinator;
	cut.key.coordinator_incarnation = cut.observer[coordinator];
	cut.key.epoch = formation->local_epoch;
	cut.key.root_sequence = root->header.file_txn_seq;
	cut.key.system_identifier = root->header.system_identifier;
	cut.key.database_incarnation = root->header.v2.database_incarnation;
	cut.key.config_generation = root->header.v2.config_generation;
	memcpy(cut.key.storage_uuid, root->header.storage_uuid, 16);
	memcpy(cut.key.authority_uuid, root->header.authority_uuid, 16);
	if (!control_root_sha256(root->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES, cut.key.root_sha256)) {
		result = CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
		goto done;
	}
	*out = cut;
	result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
done:
	pfree(root);
	return result;
}

/* PGRAC: a read-only runtime view requires a live exact local owner; this is
 * not the early postmaster sizing read or the recovery owner's read API.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
runtime_v2_owner_check(uint64 epoch, uint64 incarnation, bool admitted)
{
	bool pending = false;
	bool serving;

	if (!cluster_shared_config || !cluster_enabled || !cluster_controlfile_shared_authority
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES || epoch == 0
		|| incarnation == 0 || cluster_qvotec_get_self_incarnation() != incarnation
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(cluster_node_id) != incarnation
		|| !cluster_wal_thread_dir_validated()
		|| cluster_wal_thread_id() != (uint16)(cluster_node_id + 1)
		|| cluster_reconfig_has_pending_prebump_stage())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	serving = cluster_serving_ready_check(&pending, NULL);
	if ((!serving && !pending) || !cluster_write_fence_allowed()
		|| cluster_epoch_get_current() != epoch)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	/* A read cannot invent admission. Only the configuration owner that
	 * already checked its exact cut under CF-X may finish that operation
	 * across a refresh overlap; known loss above always wins. */
	return pending && !admitted ? CLUSTER_CONTROL_ROOT_ADMISSION_PENDING
								: CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
runtime_recovery_checkpoint_owner_check(
	uint64 epoch, uint64 incarnation, const struct ClusterRecoveryCheckpointScopeV1 *scope,
	const ClusterWalWriterToken *writer)
{
	ClusterWalWriterToken observed;

	/* The original recovered owner replaces only SQL serving. Keep the
	 * ordinary reader's independent identity, membership and fence checks.
	 * Author: SqlRush <sqlrush@gmail.com> */
	if (!AmCheckpointerProcess() || !cluster_shared_config || !cluster_enabled
		|| !cluster_controlfile_shared_authority || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || epoch == 0 || incarnation == 0
		|| cluster_qvotec_get_self_incarnation() != incarnation
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(cluster_node_id) != incarnation
		|| !cluster_wal_thread_dir_validated()
		|| cluster_wal_thread_id() != (uint16)(cluster_node_id + 1)
		|| cluster_reconfig_has_pending_prebump_stage() || !cluster_write_fence_allowed()
		|| scope == NULL || writer == NULL
		|| !cluster_recovery_checkpoint_current_v1(scope, &observed)
		|| memcmp(&observed, writer, sizeof(observed)) != 0 || observed.epoch != epoch
		|| observed.ref.claim.identity.origin_node_id != cluster_node_id
		|| observed.ref.claim.identity.origin_thread_id != (uint16)(cluster_node_id + 1)
		|| observed.ref.claim.identity.origin_owner_incarnation != incarnation
		|| observed.ref.timeline == 0 || cluster_epoch_get_current() != epoch)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
read_runtime_local_version(ControlFileData *out, uint16 version,
						   const struct ClusterRecoveryCheckpointScopeV1 *recovery_scope)
{
	ControlRootImage *root;
	ControlFileData common, thread;
	ClusterControlRootIdentity self;
	ClusterControlRootFileToken token;
	ClusterControlRootResult result;
	ClusterControlRootResult owner_result;
	ClusterWalWriterToken recovery_writer;
	uint8 storage_uuid[16];
	uint64 epoch, incarnation, sysid;
	int node;

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (!cluster_shared_config || !cluster_enabled || !cluster_controlfile_shared_authority
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	node = cluster_node_id;
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	if (recovery_scope != NULL) {
		if (version != CONTROL_ROOT_HEADER_VERSION_V3
			|| !cluster_recovery_checkpoint_current_v1(recovery_scope, &recovery_writer))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = runtime_recovery_checkpoint_owner_check(epoch, incarnation, recovery_scope,
														 &recovery_writer);
	} else
		result = runtime_v2_owner_check(epoch, incarnation, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!current_storage_uuid(storage_uuid))
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	sysid = GetSystemIdentifier();
	if (sysid == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	root = palloc(sizeof(*root));
	result = read_control_version(storage_uuid, sysid, root, &common, &token, version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		goto done;
	if (!root->present[node]
		|| root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
		result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		goto done;
	}
	if (recovery_scope != NULL) {
		if ((root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			 && root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)
			|| (root->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) != 0) {
			result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			goto done;
		}
		if (!cluster_control_root_identity_equal(&root->records[node].identity,
												   &recovery_writer.ref.claim.identity)
			|| root->records[node].checkpoint_tli != recovery_writer.ref.timeline
			|| root->header.v2.database_incarnation != recovery_writer.ref.claim.database_incarnation
			|| root->header.v2.config_generation != recovery_writer.ref.claim.max_config_generation
			|| memcmp(root->refs[node].claim_sha256, recovery_writer.ref.claim.claim_sha256, 32) != 0) {
			result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
			goto done;
		}
	} else if (root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			   || (root->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) == 0) {
		result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		goto done;
	}
	self = root->records[node].identity;
	if (self.origin_owner_incarnation != incarnation) {
		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		goto done;
	}
	/* The same externally held CF interval pins the selected root across both
	 * reads. The second composes the exact physical claim and thread anchor.
	 */
	result = read_thread_version(&self, root, &thread, &token, version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		goto done;
	owner_result = recovery_scope != NULL
					   ? runtime_recovery_checkpoint_owner_check(epoch, incarnation, recovery_scope,
																 &recovery_writer)
					   : runtime_v2_owner_check(epoch, incarnation, false);
	if (owner_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		result = owner_result;
		goto done;
	}
	*out = thread;
done:
	pfree(root);
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_read_runtime_local_locked(ControlFileData *out)
{
	return read_runtime_local_version(out, CONTROL_ROOT_HEADER_VERSION_V2, NULL);
}

/*
 * cluster_control_root_restore_bit22_latch_if_active -- RF-ROOT P9 verification
 *	(contract): re-arm the bit22 cutover latch across a postmaster restart.
 *	The shmem latch lives only as long as the postmaster; a durable ACTIVE
 *	root whose target bitmap carries bit22 means the cutover round
 *	completed and the dual-path gate (§17.8) must read as post-bit22 on
 *	the next boot.  The round identity is re-bound from the root header
 *	(migration_transition_epoch / migration_prepare_generation) through
 *	the same 0->1 CAS the in-round apply uses — a concurrent winner or an
 *	already-armed latch is a no-op, and a census-RED apply fails closed
 *	(the gate then stays pre-bit22, the registry path: safe direction).
 *	Returns whether the gate reads as post-bit22 afterwards.
 */
bool
cluster_control_root_restore_bit22_latch_if_active(void)
{
	uint8 selected[CLUSTER_SEMANTIC_ACTIVATION_RECORD_BYTES];
	ClusterSemanticActivationRecord open;
	ControlRootImage primary;
	ControlRootImage bak;
	ClusterSemanticActivationResult qv_result;
	ClusterControlRootResult root_result;
	bool implicit_open = false;

	if (cluster_r4_bit22_cutover_active())
		return true;
	/* RF-ROOT P9 verification (verified implementation): the latch restores only on
	 * the DURABLE Target OPEN proof — a strict-majority OPEN(P+2) record
	 * on the voting disks (the cutover round's own final record), cross-
	 * matched to the ACTIVE canonical root's round identity (root
	 * migration_transition_epoch == OPEN.transition_epoch AND root
	 * migration_prepare_generation + 2 == OPEN.record_generation).
	 * Neither the root ACTIVE state alone (the all-member OPEN_APPLIED
	 * may not have completed) nor any record lifecycle axis is used.
	 * The apply lands at TARGET_BOOTSTRAP (recovery planning may select
	 * TARGET_VERIFIED before ordinary serving.
	 * R4 cutover contract (verified implementation): `implicit_open` only reports
	 * whether the majority-selected image is the all-zero pre-R4 sentinel
	 * — a REAL durable OPEN(P+2) record reads back nonzero, so the flag
	 * must NOT gate the restore (a post-bit22 restart would never re-arm
	 * the latch and the control-plane gates would stay closed). */
	qv_result = cluster_qvotec_bootstrap_read_semantic_activation(selected, &implicit_open);
	(void)implicit_open;
	if (qv_result != CLUSTER_SEMANTIC_ACTIVATION_OK
		|| !cluster_semantic_activation_record_decode(selected, &open, NULL)
		|| open.phase != CLUSTER_SEMANTIC_PHASE_OPEN)
		return false;
	root_result = read_canonical_pair(&primary, &bak);
	if (root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return false;
	if (primary.header.lineage_kind != PGRAC_CONTROL_LINEAGE_MIGRATION_V1
		|| primary.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (primary.header.target_feature_bitmap
			& PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0
		|| primary.header.migration_transition_epoch != open.transition_epoch
		|| primary.header.migration_prepare_generation == UINT64_MAX
		|| primary.header.migration_prepare_generation + 2 != open.record_generation)
		return false;
	return cluster_r4_bit22_cutover_latch_apply(open.transition_epoch, open.record_generation);
}

/*
 * cluster_control_root_bootstrap_validate_active_round -- RF-ROOT P9 verification
 *	#2 closure (verified implementation): startup/member-side verification that the
 *	canonical root is ACTIVE and bound to exactly this cutover round
 *	(migration_round_sha256 == round_sha256(round)).  Full canonical
 *	validation (storage uuid / sysid / header+body CRC / primary-bak
 *	coherence) via read_canonical_pair.  Forms a read-only proof: it
 *	grants no token authority beyond the returned file token.
 */
ClusterControlRootResult
cluster_control_root_bootstrap_validate_active_round(
	const ClusterControlRootMigrationRoundV1 *round, ClusterControlRootFileToken *token)
{
	ControlRootImage primary;
	ControlRootImage bak;
	uint8 sha[PG_SHA256_DIGEST_LENGTH];
	ClusterControlRootResult result;

	if (round == NULL || !cluster_control_root_round_sha256(round, sha))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = read_canonical_pair(&primary, &bak);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (primary.header.lineage_kind != PGRAC_CONTROL_LINEAGE_MIGRATION_V1
		|| primary.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| memcmp(primary.header.migration_round_sha256, sha, PG_SHA256_DIGEST_LENGTH) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (token != NULL)
		make_file_token(&primary, token);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/*
 * cluster_control_root_bootstrap_validate_active_round_fields -- RF-ROOT
 * P9 verification (cold-formation): member-side twin of
 * bootstrap_validate_active_round for the bit22 cutover round.  The full
 * round (and its sha) is coordinator-local (the seam lives in coordinator
 * shmem, which other NODES cannot see), so a member cannot recompute
 * round_sha256.  It binds the ACTIVE root to the round identity it DOES
 * hold — the ACK table's transition_epoch / prepare_generation (= table
 * generation - 1) / source+target feature bitmaps — plus the invariant
 * that the root carries a non-zero round sha (the coordinator wrote it
 * under the create/activate proofs; header+body CRCs and the primary/bak
 * coherence already validated).  Full canonical validation via
 * read_canonical_pair; read-only, grants no token authority.
 */
ClusterControlRootResult
cluster_control_root_bootstrap_validate_active_round_fields(uint64 transition_epoch,
															uint64 prepare_generation,
															uint64 source_feature_bitmap,
															uint64 target_feature_bitmap)
{
	ControlRootImage primary;
	ControlRootImage bak;
	ClusterControlRootResult result;

	result = read_canonical_pair(&primary, &bak);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (primary.header.lineage_kind != PGRAC_CONTROL_LINEAGE_MIGRATION_V1
		|| primary.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| primary.header.migration_transition_epoch != transition_epoch
		|| primary.header.migration_prepare_generation != prepare_generation
		|| primary.header.source_feature_bitmap != source_feature_bitmap
		|| primary.header.target_feature_bitmap != target_feature_bitmap
		|| bytes_are_zero(primary.header.migration_round_sha256,
						  sizeof(primary.header.migration_round_sha256)))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static void
make_read_token(const ControlRootImage *image, uint16 thread_id, uint8 source,
				ClusterControlRootReadToken *token)
{
	const ClusterControlRootSnapshot *snapshot = &image->records[thread_id - 1];

	memset(token, 0, sizeof(*token));
	memcpy(token->authority_uuid, snapshot->identity.authority_uuid, 16);
	token->origin_thread_id = thread_id;
	token->source = source;
	token->lifecycle = (uint8)snapshot->lifecycle;
	token->root_lineage_seq = snapshot->identity.root_lineage_seq;
	token->file_txn_seq = image->header.file_txn_seq;
	token->root_publish_seq = snapshot->root_publish_seq;
	token->record_crc32c = image->record_crc32c[thread_id - 1];
	token->root_flags = snapshot->root_flags;
}

static bool
read_token_equal(const ClusterControlRootReadToken *left, const ClusterControlRootReadToken *right)
{
	return left != NULL && right != NULL && memcmp(left, right, sizeof(*left)) == 0;
}

static bool
acquire_clusterwide_cf(LOCKMODE mode)
{
	if (!cluster_cf_lock(mode)) {
		if (MyBackendType == B_STARTUP)
			ereport(LOG,
					(errmsg("native startup could not acquire the control-file lock"),
					 errdetail("PGRAC_FAMILY=STARTUP_CONTROL operation=root_cf_acquire mode=%d",
							   (int)mode)));
		return false;
	}
	if (!cluster_cf_held_is_clusterwide(mode)) {
		(void)cluster_cf_unlock_confirmed(mode);
		return false;
	}
	return true;
}

static ClusterControlRootResult
release_cf(LOCKMODE mode, ClusterControlRootResult result)
{
	if (cluster_cf_unlock_confirmed(mode) != CLUSTER_CF_RELEASE_CONFIRMED)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	return result;
}

/* The original startup caller keeps this snapshot on its own stack. It is
 * neither a ROOT observation nor authority for a new CF request. */
typedef struct RootRetentionCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	const ClusterControlRootIdentity *input;
	ClusterControlRootIdentity expected;
	int pid, node;
	uint64 epoch, generation, boot, system_identifier;
	bool recovery;
} RootRetentionCfWait;

static void
retention_startup_cf_capture(RootRetentionCfWait *original, const ClusterControlRootIdentity *input)
{
	memset(original, 0, sizeof(*original));
	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	original->input = input;
	original->expected = *input;
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->recovery = RecoveryInProgress();
}

static bool
retention_startup_cf_current(const RootRetentionCfWait *original)
{
	return original->proc != NULL && original->latch != NULL && original->owner != NULL
		   && original->input != NULL && MyProc == original->proc && MyLatch == original->latch
		   && MyProcPid == original->pid && CurrentResourceOwner == original->owner
		   && MyBackendType == B_STARTUP && AmStartupProcess() && CritSectionCount == 0
		   && !LWLockHeldByMe(ControlFileLock) && !ShutdownRequestPending
		   && cluster_node_id == original->node && original->epoch != 0 && original->generation != 0
		   && original->boot != 0 && GetSystemIdentifier() == original->system_identifier
		   && cluster_epoch_get_current() == original->epoch
		   && cluster_grd_redeclare_generation() == original->generation
		   && cluster_qvotec_get_self_incarnation() == original->boot
		   && RecoveryInProgress() == original->recovery
		   && cluster_recovery_transport_components_current()
		   && cluster_control_root_identity_equal(original->input, &original->expected)
		   && runtime_v2_owner_check(original->epoch, original->boot, false)
				  == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static void
retention_startup_cf_wait(const RootRetentionCfWait *original,
						  const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!retention_startup_cf_current(original) || cluster_cf_held(ExclusiveLock))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(ShareLock, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!retention_startup_cf_current(original))
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(ShareLock);
		if (!held && !cluster_cf_held(ExclusiveLock)) {
			if (!empty && cluster_cf_release_completed(ShareLock, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(ExclusiveLock)
			|| !cluster_cf_retirement_snapshot(ShareLock, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(ShareLock))
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("startup WAL retention cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=wal_retention reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  reason, attempt->control_owner_id, attempt->request_id)));
}

/* PGRAC: a normal checkpoint may reclaim only its exact live writer's
 * generation. Never upgrade this purpose into a recovery/history read.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
read_retention_version(const ClusterControlRootIdentity *self, ClusterControlRootSnapshot *out,
					   ClusterControlRootReadToken *token, uint16 version)
{
	ControlRootImage *root;
	ControlFileData thread;
	ClusterControlRootIdentity expected;
	ClusterControlRootFileToken file_token;
	ClusterControlRootReadToken selected;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	ClusterControlRootResult owner_result;
	volatile bool held = false;
	uint64 epoch, incarnation;
	uint32 index;
	RootRetentionCfWait original;
	bool startup = MyBackendType == B_STARTUP;
	bool waited = false;

	if (self != NULL)
		expected = *self;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (self == NULL || out == NULL || token == NULL || !cluster_shared_config || !cluster_enabled
		|| !cluster_controlfile_shared_authority || expected.origin_node_id != cluster_node_id
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| expected.origin_thread_id != cluster_node_id + 1
		|| expected.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	if (expected.origin_owner_incarnation != incarnation)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = runtime_v2_owner_check(epoch, incarnation, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (startup)
		retention_startup_cf_capture(&original, self);
	index = expected.origin_thread_id - 1;
	root = palloc(sizeof(*root));
	result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	PG_TRY();
	{
		for (;;) {
			ClusterCfAttemptObservation attempt;
			uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

			if (cluster_cf_lock(ShareLock))
				break;
			if (!startup || !cluster_cf_last_attempt_since(before, &attempt)
				|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
				goto retention_read_done;
			retention_startup_cf_wait(&original, &attempt);
			waited = true;
		}
		{
			held = true;
			if (waited && !retention_startup_cf_current(&original))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			else if (cluster_cf_held_is_clusterwide(ShareLock)) {
				result = read_thread_version(&expected, root, &thread, &file_token, version);
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
					|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
					if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
						|| root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
						|| root->records[index].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
						|| (root->header.v2.serving[index / 64] & (UINT64_C(1) << (index % 64)))
							   == 0)
						result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
					else {
						owner_result = runtime_v2_owner_check(epoch, incarnation, false);
						if (owner_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
							result = owner_result;
						else
							make_read_token(root, expected.origin_thread_id,
											CONTROL_ROOT_SOURCE_PRIMARY, &selected);
					}
				}
			}
			result = release_cf(ShareLock, result);
			held = false;
		}
	retention_read_done:;
	}
	PG_CATCH();
	{
		ClusterControlRootResult cleanup = CLUSTER_CONTROL_ROOT_IO_ERROR;

		if (held)
			cleanup = release_cf(ShareLock, cleanup);
		pfree(root);
		if (cleanup == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm control-root retention read-lock cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		*out = root->records[index];
		*token = selected;
	}
	pfree(root);
	/* E1 normally treats unavailable authority as retain-and-continue. An
	 * unconfirmed CF release is not such a refusal: terminate this owner
	 * instead of leaving a hidden hold that blocks every later checkpoint.
	 * Keep this at the actual reader so no bool/guard adapter can erase it. */
	if (result == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
		elog(FATAL, "could not confirm control-root retention read-lock release");
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_read_retention_current(const ClusterControlRootIdentity *self,
											   ClusterControlRootSnapshot *out,
											   ClusterControlRootReadToken *token)
{
	return read_retention_version(self, out, token, CONTROL_ROOT_HEADER_VERSION_V2);
}

/* PGRAC: one process-local observation, not a cached CF authorization. A
 * service caller may receive it only after the original exact release and
 * only at the same input/cut. A background poll can retire the lock even if
 * this caller never asks again. Author: SqlRush <sqlrush@gmail.com> */
typedef struct CanonicalAuxRead {
	bool pending;
	bool has_expected;
	bool stop_observation;
	bool recovery_observation;
	uint16 format_version;
	uint16 thread;
	uint64 admitted_incarnation;
	ClusterControlRootStopObservation stop;
	uint64 cookie, epoch, generation, routing;
	int32 master;
	ClusterControlRootIdentity expected;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ClusterControlRecoverySubject recovery;
	ClusterControlRootResult result;
} CanonicalAuxRead;

static CanonicalAuxRead canonical_aux_read;

static bool
canonical_aux_actor(void)
{
	return cluster_shared_config && (MyBackendType == B_LMON || MyBackendType == B_LMS);
}

static bool
canonical_aux_capture_cut(CanonicalAuxRead *read)
{
	const ClusterResId resid
		= { .type = CLUSTER_CF_RESID_TYPE, .lockmethodid = DEFAULT_LOCKMETHOD };

	read->epoch = cluster_epoch_get_current();
	read->generation = cluster_grd_redeclare_generation();
	read->master = cluster_grd_lookup_master_gen(&resid, &read->routing);
	return read->epoch != 0 && read->master >= 0 && read->routing != 0
		   && read->epoch == cluster_epoch_get_current();
}

static bool
canonical_aux_finish(uint16 thread, const ClusterControlRootIdentity *expected,
					 ClusterControlRootSnapshot *out, ClusterControlRootReadToken *token,
					 uint64 admitted_incarnation, ClusterControlRootStopObservation *stop,
					 ClusterControlRootResult *result, uint16 version,
					 ClusterControlRecoverySubject *recovery)
{
	CanonicalAuxRead now = { 0 };
	CanonicalAuxRead *pending = &canonical_aux_read;
	bool valid;

	cluster_cf_retirement_poll();
	if (!pending->pending)
		return false;
	*result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!cluster_cf_release_completed(ShareLock, pending->cookie)) {
		/* A different completed owner is not this owner's release proof.
		 * Discard the observation when no matching pending hold remains. */
		if (!cluster_cf_held(ShareLock))
			memset(pending, 0, sizeof(*pending));
		return true;
	}
	valid
		= pending->format_version == version && pending->thread == thread
		  && pending->has_expected == (expected != NULL)
		  && pending->stop_observation == (stop != NULL)
		  && pending->recovery_observation == (recovery != NULL)
		  && pending->admitted_incarnation == admitted_incarnation
		  && (expected == NULL || cluster_control_root_identity_equal(&pending->expected, expected))
		  && canonical_aux_capture_cut(&now) && now.epoch == pending->epoch
		  && now.generation == pending->generation && now.master == pending->master
		  && now.routing == pending->routing;
	if (valid) {
		*result = pending->result;
		if (*result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| *result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
			if (out != NULL)
				*out = pending->snapshot;
			if (token != NULL)
				*token = pending->token;
			if (stop != NULL) {
				*stop = pending->stop;
			}
			if (recovery != NULL)
				*recovery = pending->recovery;
		}
	}
	memset(pending, 0, sizeof(*pending));
	return true;
}

/* PGRAC: a shutdown checkpoint is an exact persistent tail. An installed
 * startup checkpoint remains only a prefix of its now-OPEN writer's WAL;
 * classifying it ACTIVE must not require that writer to have stayed idle.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
checkpoint_v2_record_input(const ControlRootImage *root, const ClusterControlRootSnapshot *record,
						   const ControlRootRecordRefsV2 *refs, const ControlFileData *raw)
{
	ClusterWalSourceRef ref = { 0 };
	ClusterWalTailObservation tail;
	ClusterControlRootResult result;

	if (raw->state != DB_SHUTDOWNED || raw->checkPointCopy.redo != raw->checkPoint
		|| record->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| record->checkpoint_lower_lsn > raw->checkPoint
		|| (root->header.format_version < 3 && record->checkpoint_lower_lsn != raw->checkPoint)
		|| (record->root_flags
			& (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
			   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID))
			   != (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID)
		|| record->tail_tli != record->checkpoint_tli
		|| record->tail_last_record_lsn != raw->checkPoint
		|| record->tail_last_record_crc32c != record->checkpoint_record_crc32c
		|| record->validated_tail_lsn_exclusive <= raw->checkPoint)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	ref.claim.identity = record->identity;
	ref.claim.database_incarnation = root->header.v2.database_incarnation;
	ref.claim.max_config_generation = root->header.v2.config_generation;
	memcpy(ref.claim.claim_sha256, refs->claim_sha256, 32);
	ref.timeline = record->checkpoint_tli;
	if (root->header.format_version >= 3 && record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		&& record->lifecycle_reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN)
		result = cluster_wal_checkpoint_prefix_observe(
			cluster_wal_threads_dir, &ref, wal_segment_size, record->checkpoint_lower_lsn,
			record->validated_tail_lsn_exclusive, raw->checkPoint, record->checkpoint_record_crc32c,
			&tail);
	else
		result = cluster_wal_tail_observe_checkpoint(
			cluster_wal_threads_dir, &ref, wal_segment_size, record->checkpoint_lower_lsn,
			record->validated_tail_lsn_exclusive, raw->checkPoint, record->checkpoint_record_crc32c,
			&tail);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (tail.complete_end != record->validated_tail_lsn_exclusive
		|| tail.last_record_start != record->tail_last_record_lsn
		|| tail.last_record_crc != record->tail_last_record_crc32c)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* The selected record may be retained history or a configured non-serving
 * peer. Do not impose the current serving roster on its old writer identity,
 * and do not infer recovery-terminal proof from a lifecycle enum. */
static ClusterControlRootResult
closed_v2_record_locked(const ControlRootImage *root, const ClusterControlRootSnapshot *record,
						const ControlRootRecordRefsV2 *refs, const ControlFileData *common)
{
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ClusterWalThreadClaimRefV2 claim_ref = { 0 };
	ClusterWalThreadClaimV2 claim;
	ControlFileData raw;
	ClusterControlRootResult result;

	if (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	claim_ref.identity = record->identity;
	claim_ref.database_incarnation = root->header.v2.database_incarnation;
	claim_ref.max_config_generation = root->header.v2.config_generation;
	memcpy(claim_ref.claim_sha256, refs->claim_sha256, 32);
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &claim_ref, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	anchor.identity = record->identity;
	anchor.database_incarnation = root->header.v2.database_incarnation;
	anchor.max_config_generation = root->header.v2.config_generation;
	anchor.anchor_generation = refs->anchor_generation;
	memcpy(anchor.anchor_sha256, refs->anchor_sha256, 32);
	memcpy(anchor.claim_sha256, refs->claim_sha256, 32);
	result = cluster_recovery_anchor_v2_read_locked(&anchor, common, &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_recovery_anchor_v2_thread_state(&anchor, record, &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return checkpoint_v2_record_input(root, record, refs, &raw);
}

/* The projected native view deliberately says IN_PRODUCTION while the
 * writer is OPEN. A normal-stop consumer must inspect the selected raw
 * anchor instead; neither that projection nor a legacy STOPPED slot proves
 * a shutdown checkpoint. Caller owns CF-S throughout these exact reads. */
static ClusterControlRootResult
stop_phase_v2_locked(const ControlRootImage *root, uint32 index, const ControlFileData *view,
					 uint64 admitted_incarnation, ClusterControlRootStopPhase *phase)
{
	const ClusterControlRootSnapshot *record = &root->records[index];
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ControlFileData raw;
	ClusterControlRootResult result;

	*phase = CLUSTER_CONTROL_ROOT_STOP_UNKNOWN;
	if (record->identity.origin_node_id != (int32)index
		|| record->identity.origin_owner_incarnation != admitted_incarnation
		|| record->identity.thread_claim_created_at <= 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			&& root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_CLOSED)
		|| (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			&& record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
		|| (root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED
			&& record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
		|| (root->header.v2.serving[index / 64] & (UINT64_C(1) << (index % 64))) == 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	anchor.identity = record->identity;
	anchor.database_incarnation = root->header.v2.database_incarnation;
	anchor.max_config_generation = root->header.v2.config_generation;
	anchor.anchor_generation = root->refs[index].anchor_generation;
	memcpy(anchor.anchor_sha256, root->refs[index].anchor_sha256, 32);
	memcpy(anchor.claim_sha256, root->refs[index].claim_sha256, 32);
	result = cluster_recovery_anchor_v2_read_locked(&anchor, view, &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (raw.state == DB_IN_PRODUCTION) {
		if (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		*phase = CLUSTER_CONTROL_ROOT_STOP_ACTIVE;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	result = checkpoint_v2_record_input(root, record, &root->refs[index], &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* The native startup checkpoint is genuinely SHUTDOWNED, but INSTALL
	 * starts a new OPEN writer. Only its later checkpointer publication can
	 * supply this boot's normal-stop checkpoint. Keep the actual anchor bytes. */
	if (root->header.format_version >= 3 && record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		&& record->lifecycle_reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN) {
		*phase = CLUSTER_CONTROL_ROOT_STOP_ACTIVE;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	*phase = record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
				 ? CLUSTER_CONTROL_ROOT_STOP_CLOSED
				 : CLUSTER_CONTROL_ROOT_STOP_CHECKPOINT;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: discover the exact failed generation without relabeling its clean
 * predecessor. Only a value observation leaves this CF interval; physical
 * scanning and recovery still require independent isolation/WALR/IR owners.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
read_recovery_subject_locked(uint16 thread_id, const uint8 storage_uuid[16],
							 uint64 system_identifier, const ClusterControlRootIdentity *expected,
							 ControlRootImage *root, ClusterControlRecoverySubject *out)
{
	ClusterControlRootFileToken before, token;
	ClusterControlRootIdentity current;
	ControlFileData view;
	ClusterWalOriginInputs *inputs;
	ClusterControlRootResult result;
	uint32 node = thread_id - 1;
	memset(out, 0, sizeof(*out));
	result = read_control_version(storage_uuid, system_identifier, root, &view, &before, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!root->present[node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	current = root->records[node].identity;
	result = read_thread_version(&current, root, &view, &token, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&before, &token, sizeof(token)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	inputs = palloc0(sizeof(*inputs));
	result = cluster_wal_origin_inputs_read_locked(root, node, inputs);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && inputs->has_pending) {
		const ClusterWalStartupImage *op = &inputs->pending;
		ClusterWalSourceRef ref = { 0 };
		ClusterWalThreadClaimV2 claim;
		uint8 bytes[CLUSTER_WAL_CLAIM_V2_BYTES];
		if ((op->phase != CLUSTER_WAL_STARTUP_INITIALIZING
			 && op->phase != CLUSTER_WAL_STARTUP_DURABLE)
			|| (root->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) != 0) {
			result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			goto done;
		}
		ref.claim.identity = op->claim.identity;
		ref.claim.database_incarnation = op->database_incarnation;
		ref.claim.max_config_generation = op->config_generation;
		ref.timeline = op->timeline;
		result = cluster_wal_claim_v2_encode(&op->claim, bytes);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
		if (!control_root_sha256(bytes, sizeof(bytes), ref.claim.claim_sha256)) {
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			goto done;
		}
		result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &ref.claim, &claim);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
		/* Discover the exact obligation, not whether its WAL is empty or
		 * complete. The isolated recovery owner performs that census; an
		 * obsolete group-flush prefix is not an identity prerequisite. */
		out->kind = CLUSTER_CONTROL_RECOVERY_PENDING_INITIALIZER;
		out->duty = op->claim.identity;
		out->pending.file = token;
		out->pending.generation = root->startup[node].generation;
		memcpy(out->pending.sha256, root->startup[node].sha256, 32);
		memcpy(out->pending.operation_uuid, op->operation_uuid, 16);
	} else if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		out->kind = CLUSTER_CONTROL_RECOVERY_CURRENT_CHECKPOINT;
		out->duty = current;
		out->current = root->records[node];
		make_read_token(root, thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &out->current_token);
	}
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && expected != NULL
		&& !cluster_control_root_identity_equal(expected, &out->duty))
		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
done:
	pfree(inputs);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

/* PGRAC: recovery owners may inspect a failed peer, not only their own live
 * writer. Select and authenticate the v2 root/config/claim/anchor under one
 * owned CF-S interval. This mints an observation, never serving permission,
 * isolation proof, a retention pin or permission to finish recovery.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
read_canonical_version(uint16 thread_id, const ClusterControlRootIdentity *expected_identity,
					   ClusterControlRootSnapshot *out, ClusterControlRootReadToken *token,
					   uint64 admitted_incarnation, ClusterControlRootStopObservation *stop,
					   uint16 version, ClusterControlRecoverySubject *recovery,
					   const RootRetentionCfWait *retention, uint64 deadline_ns)
{
	ControlRootImage *root;
	ControlRootImage *peer_root;
	ControlFileData thread;
	ClusterControlRootIdentity expected;
	ClusterControlRootFileToken discovered, file_token;
	ClusterControlRootReadToken selected;
	ClusterControlRootResult result;
	volatile bool held = false;
	uint8 storage_uuid[16];
	uint64 system_identifier;
	uint32 index;
	bool auxiliary = canonical_aux_actor();
	CanonicalAuxRead continuation = { 0 };
	ClusterControlRootStopObservation stop_sample = { 0 };
	ClusterControlRecoverySubject subject = { 0 };

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (token != NULL)
		memset(token, 0, sizeof(*token));
	if (stop != NULL)
		memset(stop, 0, sizeof(*stop));
	if (recovery != NULL)
		memset(recovery, 0, sizeof(*recovery));
	if (!cluster_shared_config || !cluster_enabled || !cluster_controlfile_shared_authority
		|| thread_id == 0 || thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| (stop != NULL && (admitted_incarnation == 0 || admitted_incarnation == UINT64_MAX)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!current_storage_uuid(storage_uuid))
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	system_identifier = GetSystemIdentifier();
	if (system_identifier == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (expected_identity != NULL) {
		expected = *expected_identity;
		if (expected.origin_thread_id != thread_id
			|| expected.system_identifier != system_identifier
			|| memcmp(expected.storage_uuid, storage_uuid, 16) != 0)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	}
	result = storage_contract_check(storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (auxiliary
		&& canonical_aux_finish(thread_id, expected_identity, out, token, admitted_incarnation,
								stop, &result, version, recovery))
		return result;
	if (cluster_cf_held(ExclusiveLock)
		|| (cluster_cf_held(ShareLock) && !(auxiliary && cluster_cf_acquire_pending(ShareLock))))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	index = thread_id - 1;
	root = palloc(sizeof(*root));
	peer_root = stop != NULL ? palloc(sizeof(*peer_root)) : NULL;
	result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	PG_TRY();
	{
		if (auxiliary		   ? cluster_cf_lock_poll(ShareLock)
			: deadline_ns != 0 ? cluster_cf_lock_deadline_v1(ShareLock, deadline_ns)
							   : cluster_cf_lock(ShareLock)) {
			held = true;
			if (retention != NULL && !retention_startup_cf_current(retention))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			else if (cluster_cf_held_is_clusterwide(ShareLock)
					 && (!auxiliary || canonical_aux_capture_cut(&continuation))) {
				if (recovery != NULL)
					result
						= read_recovery_subject_locked(thread_id, storage_uuid, system_identifier,
													   expected_identity, root, &subject);
				else {
					if (expected_identity == NULL) {
						result = read_control_version(storage_uuid, system_identifier, root,
													  &thread, &discovered, version);
						if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
							|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
							if (!root->present[index])
								result = CLUSTER_CONTROL_ROOT_ABSENT;
							else
								expected = root->records[index].identity;
						}
					} else
						result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
					if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
						|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
						result
							= read_thread_version(&expected, root, &thread, &file_token, version);
						/* A current-record-only observation cannot certify an unfinished
					 * successor as the clean predecessor. Full-stop observation must
					 * also retain non-serving pending participants. */
						if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
							 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
							&& version == CONTROL_ROOT_HEADER_VERSION_V3) {
							for (uint32 peer = 0; peer < CLUSTER_CONTROL_ROOT_RECORD_COUNT; peer++)
								if ((peer == index || stop != NULL)
									&& root->startup[peer].generation != 0) {
									result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
									break;
								}
						}
						if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
							|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
							if (expected_identity == NULL
								&& memcmp(&discovered, &file_token, sizeof(file_token)) != 0)
								result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
							else {
								if (stop != NULL) {
									/* Keep the original selected root immutable. Each
								 * serving thread must authenticate its own claim,
								 * anchor and phase under this same CF interval. */
									for (uint32 peer = 0; peer < CLUSTER_CONTROL_ROOT_RECORD_COUNT;
										 peer++) {
										ControlFileData peer_view;
										ClusterControlRootFileToken peer_token;
										const ClusterControlRootIdentity *id
											= &root->records[peer].identity;
										if ((root->header.v2.serving[peer / 64]
											 & (UINT64_C(1) << (peer % 64)))
											== 0)
											continue;
										result = read_thread_version(id, peer_root, &peer_view,
																	 &peer_token, version);
										if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
											&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
											break;
										if (memcmp(&peer_token, &file_token, sizeof(peer_token))
											!= 0) {
											result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
											break;
										}
										result = stop_phase_v2_locked(
											peer_root, peer, &peer_view,
											id->origin_owner_incarnation,
											&stop_sample.members[peer].phase);
										if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
											break;
										stop_sample.members[peer].incarnation
											= id->origin_owner_incarnation;
										stop_sample.members[peer].claim_created_at
											= id->thread_claim_created_at;
									}
									if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
										result = stop_phase_v2_locked(root, index, &thread,
																	  admitted_incarnation,
																	  &stop_sample.phase);
								}
								make_read_token(root, thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
												&selected);
							}
						}
					}
				}
			}
			if (auxiliary) {
				continuation.cookie = cluster_cf_owner_cookie(ShareLock);
				continuation.thread = thread_id;
				continuation.format_version = version;
				continuation.has_expected = expected_identity != NULL;
				continuation.stop_observation = stop != NULL;
				continuation.recovery_observation = recovery != NULL;
				continuation.admitted_incarnation = admitted_incarnation;
				if (expected_identity != NULL)
					continuation.expected = *expected_identity;
				continuation.result = result;
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
					|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
					if (recovery != NULL)
						continuation.recovery = subject;
					else {
						continuation.snapshot = root->records[index];
						continuation.token = selected;
					}
					if (stop != NULL) {
						stop_sample.snapshot = root->records[index];
						stop_sample.token = selected;
						continuation.stop = stop_sample;
					}
				}
			}
			result = release_cf(ShareLock, result);
			held = false;
			if (auxiliary) {
				/* Immediate release is not permission to publish an old-cut
				 * observation either. Use the same exact completion/cut check
				 * as a release completed by a later service iteration. */
				result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
				if (continuation.cookie != 0) {
					continuation.pending = true;
					canonical_aux_read = continuation;
					(void)canonical_aux_finish(thread_id, expected_identity, out, token,
											   admitted_incarnation, stop, &result, version,
											   recovery);
				}
			}
		}
	}
	PG_CATCH();
	{
		ClusterControlRootResult cleanup = CLUSTER_CONTROL_ROOT_IO_ERROR;

		if (held)
			cleanup = release_cf(ShareLock, cleanup);
		if (peer_root != NULL)
			pfree(peer_root);
		pfree(root);
		if (!auxiliary && cleanup == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm canonical control-root read-lock cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		if (recovery != NULL)
			*recovery = subject;
		if (out != NULL)
			*out = root->records[index];
		if (token != NULL)
			*token = selected;
		if (stop != NULL) {
			stop_sample.snapshot = root->records[index];
			stop_sample.token = selected;
			*stop = stop_sample;
		}
	}
	if (peer_root != NULL)
		pfree(peer_root);
	pfree(root);
	if (result == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
		elog(FATAL, "could not confirm canonical control-root read-lock release");
	return result;
}

static ClusterControlRootResult
read_canonical_v2(uint16 thread, const ClusterControlRootIdentity *expected,
				  ClusterControlRootSnapshot *out, ClusterControlRootReadToken *token,
				  uint64 admitted_incarnation, ClusterControlRootStopObservation *stop)
{
	return read_canonical_version(thread, expected, out, token, admitted_incarnation, stop,
								  CONTROL_ROOT_HEADER_VERSION_V2, NULL, NULL, 0);
}

ClusterControlRootResult
cluster_control_root_v2_read_canonical(uint16 thread, const ClusterControlRootIdentity *expected,
									   ClusterControlRootSnapshot *out,
									   ClusterControlRootReadToken *token)
{
	return read_canonical_v2(thread, expected, out, token, 0, NULL);
}

ClusterControlRootResult
cluster_control_root_v2_stop_phase_read(uint16 thread, uint64 admitted_incarnation,
										ClusterControlRootStopObservation *out)
{
	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return read_canonical_v2(thread, NULL, NULL, NULL, admitted_incarnation, out);
}

ClusterControlRootResult
cluster_control_root_v3_read_runtime_local_locked(ControlFileData *out)
{
	return read_runtime_local_version(out, CONTROL_ROOT_HEADER_VERSION_V3, NULL);
}

ClusterControlRootResult
cluster_control_root_v3_read_recovery_checkpoint_locked(
	const struct ClusterRecoveryCheckpointScopeV1 *scope, ControlFileData *out)
{
	if (scope == NULL) {
		if (out != NULL)
			memset(out, 0, sizeof(*out));
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	}
	return read_runtime_local_version(out, CONTROL_ROOT_HEADER_VERSION_V3, scope);
}

ClusterControlRootResult
cluster_control_root_v3_read_retention_current(const ClusterControlRootIdentity *self,
											   ClusterControlRootSnapshot *out,
											   ClusterControlRootReadToken *token)
{
	return read_retention_version(self, out, token, CONTROL_ROOT_HEADER_VERSION_V3);
}

ClusterControlRootResult
cluster_control_root_v3_read_canonical(uint16 thread, const ClusterControlRootIdentity *expected,
									   ClusterControlRootSnapshot *out,
									   ClusterControlRootReadToken *token)
{
	return read_canonical_version(thread, expected, out, token, 0, NULL,
								  CONTROL_ROOT_HEADER_VERSION_V3, NULL, NULL, 0);
}

/* One canonical attempt under the merge owner's existing absolute deadline.
 * This never starts a retry or transfers cleanup ownership. */
ClusterControlRootResult
cluster_control_root_v3_read_canonical_deadline_v1(uint16 thread,
												   const ClusterControlRootIdentity *expected,
												   ClusterControlRootSnapshot *out,
												   ClusterControlRootReadToken *token,
												   uint64 deadline_ns)
{
	return read_canonical_version(thread, expected, out, token, 0, NULL,
								  CONTROL_ROOT_HEADER_VERSION_V3, NULL, NULL, deadline_ns);
}

ClusterControlRootResult
cluster_control_root_v3_stop_phase_read(uint16 thread, uint64 admitted_incarnation,
										ClusterControlRootStopObservation *out)
{
	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return read_canonical_version(thread, NULL, NULL, NULL, admitted_incarnation, out,
								  CONTROL_ROOT_HEADER_VERSION_V3, NULL, NULL, 0);
}

ClusterControlRootResult
cluster_control_root_read_recovery_subject(uint16 origin_thread,
										   const ClusterControlRootIdentity *expected,
										   ClusterControlRecoverySubject *out)
{
	if (out == NULL || history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return read_canonical_version(origin_thread, expected, NULL, NULL, 0, NULL,
								  CONTROL_ROOT_HEADER_VERSION_V3, out, NULL, 0);
}

ClusterControlRootResult
cluster_control_root_read_canonical(uint16 origin_thread_id,
									const ClusterControlRootIdentity *expected_identity,
									ClusterControlRootReadMode mode,
									ClusterControlRootSnapshot *out_snapshot,
									ClusterControlRootReadToken *out_token)
{
	ControlRootImage *primary;
	ControlRootImage *bak;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ClusterControlRootResult result;
	uint8 expected_storage[16];
	bool strong;

	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	strong = mode == CLUSTER_CONTROL_ROOT_READ_STRONG;
	if (origin_thread_id == 0 || origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| (mode != CLUSTER_CONTROL_ROOT_READ_STRONG
			&& mode != CLUSTER_CONTROL_ROOT_READ_BOOTSTRAP_VALIDATE)
		|| (strong && expected_identity == NULL))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_shared_config) {
		if (!strong)
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		return cluster_control_root_v3_read_canonical(origin_thread_id, expected_identity,
													  out_snapshot, out_token);
	}
	if (expected_identity != NULL)
		memcpy(expected_storage, expected_identity->storage_uuid, 16);
	result = storage_contract_check(expected_identity != NULL ? expected_storage : NULL, strong);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (strong && !acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;

	primary = palloc(sizeof(*primary));
	bak = palloc(sizeof(*bak));
	result = read_canonical_pair(primary, bak);
	if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		&& !primary->present[origin_thread_id - 1])
		result = CLUSTER_CONTROL_ROOT_ABSENT;
	if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		&& expected_identity != NULL
		&& !cluster_control_root_identity_equal(expected_identity,
												&primary->records[origin_thread_id - 1].identity))
		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		snapshot = primary->records[origin_thread_id - 1];
		memset(&token, 0, sizeof(token));
		if (strong) {
			make_read_token(primary, origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &token);
			/* RF-ROOT P9 verification (implementation): a STRONG read is the CF(S)-
			 * bound phase-4 revalidation — upgrade a bootstrapped bit22
			 * latch to TARGET_VERIFIED (the serving/admission gate).
			 * Idempotent; a SOURCE latch is left untouched. */
			(void)cluster_r4_bit22_cutover_latch_verify();
		}
	}
	pfree(bak);
	pfree(primary);
	if (strong)
		result = release_cf(ShareLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		if (out_snapshot != NULL)
			*out_snapshot = snapshot;
		if (strong && out_token != NULL)
			*out_token = token;
	}
	return result;
}

/*
 * cluster_control_root_read_canonical_discovered -- RF-ROOT P7 (Stage 8 contract
 *	contract §A, contract follow-up): the legal no-prior-identity STRONG read.
 *	A STRONG read requires a bound expected_identity (control_root.c arg
 *	check: STRONG+NULL -> INVALID_ARGUMENT), so a caller that does not yet
 *	know the record's identity performs the committed two-step pattern
 *	(wal_retention.c precedent): BOOTSTRAP_VALIDATE discovers the identity
 *	(validation semantics only — no CF hold, no token minted), then the
 *	STRONG read binds that exact identity and mints the token.  A republish
 *	between the steps lands IDENTITY_MISMATCH (fail-closed; the caller's
 *	next pass retries).  BOOTSTRAP output never serves a correctness
 *	decision directly.
 */
ClusterControlRootResult
cluster_control_root_read_canonical_discovered(uint16 origin_thread_id,
											   ClusterControlRootSnapshot *out_snapshot,
											   ClusterControlRootReadToken *out_token)
{
	ClusterControlRootSnapshot bootstrap;
	ClusterControlRootIdentity discovered;
	ClusterControlRootResult result;

	/* Clear the caller's outputs up front: a failed discovery must never
	 * leak stale caller data (fail-closed hygiene, mirrors read_canonical). */
	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	/* PRE2 discovery is inside the same owned CF interval as the exact
	 * object reads, never a legacy lock-free bootstrap permission. */
	if (cluster_shared_config)
		return cluster_control_root_v3_read_canonical(origin_thread_id, NULL, out_snapshot,
													  out_token);
	memset(&bootstrap, 0, sizeof(bootstrap));
	result = cluster_control_root_read_canonical(
		origin_thread_id, NULL, CLUSTER_CONTROL_ROOT_READ_BOOTSTRAP_VALIDATE, &bootstrap, NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	discovered = bootstrap.identity;
	return cluster_control_root_read_canonical(
		origin_thread_id, &discovered, CLUSTER_CONTROL_ROOT_READ_STRONG, out_snapshot, out_token);
}

/*
 * cluster_control_root_read_canonical_dead_origin -- Stage 8 contract
 *	(verified implementation): lock-free canonical read for a DEAD origin's thread.
 *
 *	The STRONG read's clusterwide CF share lock guards against a republish
 *	racing the identity between discovery and bind.  A dead origin has no
 *	live writer (its only publisher was the dead postmaster) and the GRD
 *	recovery episode adopts each shard to exactly one survivor, so no
 *	concurrent republish exists: the lock-free read is the final value.
 *	"BOOTSTRAP output never serves a correctness decision" targets live
 *	contested reads; here the data is static.  Used by the post-bit22
 *	hw-remaster path while the GRD recovery still holds the CF shard
 *	FROZEN (CF(S) itself unavailable), breaking the
 *	remaster -> unfreeze -> CF-shard-NORMAL deadlock.
 */
ClusterControlRootResult
cluster_control_root_read_canonical_dead_origin(uint16 origin_thread_id,
												ClusterControlRootSnapshot *out_snapshot)
{
	ControlRootImage *primary;
	ControlRootImage *bak;
	ClusterControlRootResult result;

	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	/* A failed PRE2 writer does not freeze the shared root: the recovery
	 * owner and other threads may still publish it. No lock-free fallback. */
	if (cluster_shared_config || origin_thread_id == 0
		|| origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = storage_contract_check(NULL, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;

	primary = palloc(sizeof(*primary));
	bak = palloc(sizeof(*bak));
	result = read_canonical_pair(primary, bak);
	if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		&& !primary->present[origin_thread_id - 1])
		result = CLUSTER_CONTROL_ROOT_ABSENT;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		if (out_snapshot != NULL)
			*out_snapshot = primary->records[origin_thread_id - 1];
	}
	pfree(bak);
	pfree(primary);
	return result;
}

ClusterControlRootResult
cluster_control_root_lookup_owner_deadline_v1(int32 old_node_id,
											  ClusterControlRootIdentity *out_identity,
											  ClusterControlRootSnapshot *out_snapshot,
											  ClusterControlRootReadToken *out_token,
											  uint64 deadline_ns)
{
	ControlRootImage *primary;
	ControlRootImage *bak;
	ClusterControlRootIdentity identity;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ClusterControlRootResult result;
	uint16 thread_id;

	if (out_identity != NULL)
		memset(out_identity, 0, sizeof(*out_identity));
	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (old_node_id < 0 || old_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	thread_id = (uint16)(old_node_id + 1);
	if (cluster_shared_config) {
		result = cluster_control_root_v3_read_canonical_deadline_v1(thread_id, NULL, &snapshot,
																	&token, deadline_ns);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
			if (snapshot.identity.origin_node_id != old_node_id)
				return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
			if (out_identity != NULL)
				*out_identity = snapshot.identity;
			if (out_snapshot != NULL)
				*out_snapshot = snapshot;
			if (out_token != NULL)
				*out_token = token;
		}
		return result;
	}
	if (deadline_ns != 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = storage_contract_check(NULL, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	primary = palloc(sizeof(*primary));
	bak = palloc(sizeof(*bak));
	result = read_canonical_pair(primary, bak);
	if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		&& (!primary->present[thread_id - 1]
			|| primary->records[thread_id - 1].identity.origin_node_id != old_node_id))
		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		identity = primary->records[thread_id - 1].identity;
		snapshot = primary->records[thread_id - 1];
		make_read_token(primary, thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &token);
	}
	pfree(bak);
	pfree(primary);
	result = release_cf(ShareLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		if (out_identity != NULL)
			*out_identity = identity;
		if (out_snapshot != NULL)
			*out_snapshot = snapshot;
		if (out_token != NULL)
			*out_token = token;
	}
	return result;
}

ClusterControlRootResult
cluster_control_root_lookup_owner_by_node_runtime(int32 old_node_id,
												  ClusterControlRootIdentity *out_identity,
												  ClusterControlRootSnapshot *out_snapshot,
												  ClusterControlRootReadToken *out_token)
{
	return cluster_control_root_lookup_owner_deadline_v1(old_node_id, out_identity, out_snapshot,
														 out_token, 0);
}

/* PRE2: the external-fence rejoin consumer must authenticate a typed
 * checkpoint-less terminal from the same root cut that supplied the failed
 * identity.  A lifecycle value alone is never sufficient: the terminal is
 * selected through the root's retained PGWG union, its embedded initializer
 * claim must match the failed identity, and a replacement initializer for the
 * same origin must not be pending.  This function owns only a CF-S read
 * interval; it grants no recovery, serving, or provider authority. */
ClusterControlRootResult
cluster_control_root_v3_validate_rejoin_terminal(
	const ClusterControlRootIdentity *expected_identity, uint64 failed_incarnation,
	const ClusterControlRootSnapshot *expected_snapshot,
	const ClusterControlRootReadToken *expected_token,
	ClusterControlRootRejoinTerminalProofV1 *out_proof)
{
	ClusterControlRootSnapshot observed_snapshot;
	ClusterControlRootReadToken observed_token;
	ControlRootImage *root = NULL;
	ControlFileData common;
	ClusterControlRootFileToken file_token;
	ClusterControlRootReadToken current_token;
	ClusterWalHistoryImage history;
	ClusterWalTerminalImage terminal;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	uint32 node;
	volatile bool held = false;

	if (out_proof != NULL)
		memset(out_proof, 0, sizeof(*out_proof));
	if (expected_identity == NULL || expected_snapshot == NULL || expected_token == NULL
		|| out_proof == NULL || failed_incarnation == 0 || expected_identity->origin_thread_id == 0
		|| expected_identity->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| expected_identity->origin_node_id < 0
		|| expected_identity->origin_node_id >= CLUSTER_MAX_NODES
		|| expected_identity->root_lineage_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* First obtain a strong cut through the normal public reader.  The caller's
	 * snapshot/token must still denote that exact cut; otherwise the rejoin
	 * operation is stale and must be retried from the root lookup. */
	memset(&observed_snapshot, 0, sizeof(observed_snapshot));
	memset(&observed_token, 0, sizeof(observed_token));
	result = cluster_control_root_v3_read_canonical(expected_identity->origin_thread_id,
													expected_identity, &observed_snapshot,
													&observed_token);
	if ((result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 && result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		|| memcmp(&observed_snapshot, expected_snapshot, sizeof(observed_snapshot)) != 0
		|| !read_token_equal(&observed_token, expected_token))
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED
					   || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				   ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
				   : result;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	root = palloc0(sizeof(*root));
	PG_TRY();
	{
		if (!cluster_cf_lock(ShareLock)) {
			result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
			goto terminal_done;
		}
		held = true;
		result = read_control_version(expected_identity->storage_uuid,
									  expected_identity->system_identifier, root, &common,
									  &file_token, CONTROL_ROOT_HEADER_VERSION_V3);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
			make_read_token(root, expected_identity->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
							&current_token);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
			goto terminal_done;
		if (!read_token_equal(&observed_token, &current_token)) {
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			goto terminal_done;
		}
		node = expected_identity->origin_thread_id - 1;
		if (!root->present[node]
			|| !cluster_control_root_identity_equal(expected_identity,
													&root->records[node].identity)
			|| root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
			|| (root->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) != 0
			|| root->startup[node].generation != 0
			|| (root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
				&& root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
				&& root->records[node].lifecycle
					   != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)) {
			result = root->startup[node].generation != 0 ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
														 : CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			goto terminal_done;
		}
		result = cluster_wal_history_read_locked(root, node, &history);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto terminal_done;
		result = CLUSTER_CONTROL_ROOT_ABSENT;
		for (uint32 i = 0; i < history.terminal_count; i++) {
			const ClusterWalTerminalRef *ref = &history.terminals[i];

			if (ref->incarnation != failed_incarnation)
				continue;
			result = cluster_wal_terminal_read_locked(root, node, i, &terminal);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				break;
			if (!rejoin_terminal_namespace_equal(expected_identity,
												 &terminal.initialization.claim.identity)
				|| terminal.initialization.claim.identity.origin_owner_incarnation
					   != failed_incarnation
				|| terminal.initialization.claim.identity.root_lineage_seq
					   != expected_identity->root_lineage_seq + 1
				|| terminal.initialization.claim.identity.thread_claim_created_at == 0
				|| terminal.initialization.claim.identity.thread_claim_crc32c == 0
				|| terminal.generation != ref->generation
				|| bytes_are_zero(terminal.operation_uuid, sizeof(terminal.operation_uuid))
				|| bytes_are_zero(terminal.isolation_sha256, sizeof(terminal.isolation_sha256))
				|| bytes_are_zero(terminal.closure_sha256, sizeof(terminal.closure_sha256))) {
				result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
				break;
			}
			out_proof->failed_incarnation = ref->incarnation;
			out_proof->terminal_generation = ref->generation;
			memcpy(out_proof->terminal_sha256, ref->sha256, sizeof(out_proof->terminal_sha256));
			memcpy(out_proof->operation_uuid, terminal.operation_uuid,
				   sizeof(out_proof->operation_uuid));
			result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
			break;
		}
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			memset(out_proof, 0, sizeof(*out_proof));
	terminal_done:
		if (held) {
			ClusterControlRootResult release_result = release_cf(ShareLock, result);

			held = false;
			result = release_result;
		}
	}
	PG_CATCH();
	{
		ClusterControlRootResult cleanup = CLUSTER_CONTROL_ROOT_IO_ERROR;

		if (held)
			cleanup = release_cf(ShareLock, cleanup);
		if (root != NULL)
			pfree(root);
		if (cleanup == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm rejoin terminal read-lock cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (root != NULL)
		pfree(root);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out_proof, 0, sizeof(*out_proof));
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_terminal_history_blocked(
	const ClusterControlRootIdentity *expected_identity, bool *out_blocked)
{
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ControlRootImage *root = NULL;
	ControlFileData common;
	ClusterControlRootFileToken file_token;
	ClusterControlRootReadToken current_token;
	ClusterWalHistoryImage history;
	ClusterControlRootResult result;
	volatile bool held = false;
	ClusterControlRootIdentity expected;
	RootRetentionCfWait original;
	bool startup = MyBackendType == B_STARTUP;
	bool waited = false;

	if (out_blocked != NULL)
		*out_blocked = true;
	if (expected_identity == NULL || out_blocked == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	expected = *expected_identity;
	if (startup)
		retention_startup_cf_capture(&original, expected_identity);
	memset(&snapshot, 0, sizeof(snapshot));
	memset(&token, 0, sizeof(token));
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		result = read_canonical_version(expected.origin_thread_id, &expected, &snapshot, &token, 0,
										NULL, CONTROL_ROOT_HEADER_VERSION_V3, NULL,
										waited ? &original : NULL, 0);
		if (result != CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE || !startup
			|| !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
			break;
		retention_startup_cf_wait(&original, &attempt);
		waited = true;
	}
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	root = palloc0(sizeof(*root));
	PG_TRY();
	{
		for (;;) {
			ClusterCfAttemptObservation attempt;
			uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

			if (cluster_cf_lock(ShareLock))
				break;
			result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
			if (!startup || !cluster_cf_last_attempt_since(before, &attempt)
				|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
				goto retention_done;
			retention_startup_cf_wait(&original, &attempt);
			waited = true;
		}
		held = true;
		if (waited && !retention_startup_cf_current(&original)) {
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			goto retention_done;
		}
		result = read_control_version(expected.storage_uuid, expected.system_identifier, root,
									  &common, &file_token, CONTROL_ROOT_HEADER_VERSION_V3);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
			make_read_token(root, expected.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
							&current_token);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
			goto retention_done;
		if (!read_token_equal(&token, &current_token)) {
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			goto retention_done;
		}
		result = cluster_wal_history_read_locked(root, expected.origin_thread_id - 1, &history);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			*out_blocked = history.terminal_count != 0;
	retention_done:
		if (held) {
			ClusterControlRootResult release_result = release_cf(ShareLock, result);

			held = false;
			result = release_result;
		}
	}
	PG_CATCH();
	{
		ClusterControlRootResult cleanup = CLUSTER_CONTROL_ROOT_IO_ERROR;

		if (held)
			cleanup = release_cf(ShareLock, cleanup);
		if (root != NULL)
			pfree(root);
		if (cleanup == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm terminal retention read-lock cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (root != NULL)
		pfree(root);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out_blocked = true;
	return result;
}

/* PGRAC: provider rejoin consumes membership authority, not retained restart
 * inputs. Authenticate the exact selected terminal but defer its retirement
 * to the serving successor's checkpoint, which transfers all obligations.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterControlRootResult
cluster_control_root_v3_consume_rejoin_terminal(
	const ClusterControlRootIdentity *expected_identity, uint64 candidate_incarnation,
	const ClusterControlRootSnapshot *expected_snapshot,
	const ClusterControlRootReadToken *expected_token,
	const ClusterControlRootRejoinTerminalProofV1 *proof, bool *out_consumed)
{
	ClusterControlRootRejoinTerminalProofV1 selected;
	ClusterControlRootResult result;

	if (out_consumed != NULL)
		*out_consumed = false;
	if (proof == NULL || out_consumed == NULL || proof->failed_incarnation == 0
		|| candidate_incarnation <= proof->failed_incarnation)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = cluster_control_root_v3_validate_rejoin_terminal(
		expected_identity, proof->failed_incarnation, expected_snapshot, expected_token, &selected);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&selected, proof, sizeof(selected)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
}

static bool
encode_round(const ClusterControlRootMigrationRoundV1 *round, uint8 bytes[80])
{
	if (round == NULL || memcmp(round->magic, "PCRM", 4) != 0 || round->version != 1
		|| round->bytes != sizeof(*round) || round->prepare_generation == 0
		|| round->coordinator_incarnation == 0
		|| round->coordinator_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT || round->reserved76 != 0
		|| !cluster_control_root_feature_bitmap_is_known(round->source_feature_bitmap)
		|| !cluster_control_root_feature_bitmap_is_known(round->target_feature_bitmap)
		/* STOP04 §11.7: this package has no selected/certified production
		 * provider, so a migration image must not activate bit24. */
		|| (round->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_EXTERNAL_FENCE_V1) != 0
		|| (round->target_feature_bitmap & PGRAC_CONTROL_ROOT_FEATURE_RECOVERY_DUTY_IDENTITY_V1)
			   == 0)
		return false;
	memset(bytes, 0, 80);
	memcpy(bytes, "PCRM", 4);
	write_u16_le(bytes + 4, 1);
	write_u16_le(bytes + 6, 80);
	write_u64_le(bytes + 8, round->prepare_generation);
	write_u64_le(bytes + 16, round->transition_epoch);
	write_u64_le(bytes + 24, round->source_feature_bitmap);
	write_u64_le(bytes + 32, round->target_feature_bitmap);
	write_u64_le(bytes + 40, round->admitted_bitmap_low);
	write_u64_le(bytes + 48, round->admitted_bitmap_high);
	write_u64_le(bytes + 56, round->capability_sample_digest);
	write_u64_le(bytes + 64, round->coordinator_incarnation);
	write_u32_le(bytes + 72, round->coordinator_node_id);
	return true;
}

static bool
migration_image_validate(const ClusterControlRootMigrationImage *image,
						 const ClusterControlRootMigrationRoundV1 *round)
{
	uint32 assigned = 0;
	uint16 i;

	if (image == NULL || round == NULL || image->system_identifier == 0
		|| image->system_identifier != GetSystemIdentifier() || image->reserved52 != 0
		|| image->assigned_record_count > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| !uuid_v4_valid(image->authority_uuid))
		return false;
	for (i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; i++) {
		const ClusterControlRootSnapshot *snapshot = &image->records[i];

		if (snapshot->identity.system_identifier == 0) {
			if (!bytes_are_zero(snapshot, sizeof(*snapshot)))
				return false;
			continue;
		}
		if (snapshot_validate(snapshot, (uint16)(i + 1), image->system_identifier,
							  image->storage_uuid, image->authority_uuid, false)
			!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return false;
		if (snapshot->identity.root_lineage_seq != 1)
			return false;
		if (snapshot->lifecycle_reason != CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT)
			return false;
		assigned++;
	}
	return assigned == image->assigned_record_count;
}

static bool
read_thread_claim_exact(uint16 thread_id, int32 node_id, const ClusterControlRootIdentity *expected)
{
	ClusterWalThreadClaim claim;
	char dirname[MAXPGPATH];
	char dirpath[MAXPGPATH];
	char path[MAXPGPATH];
	struct stat st;
	size_t done = 0;
	int fd;
	int written;

	cluster_wal_thread_dir_name(thread_id, dirname, sizeof(dirname));
	written = snprintf(dirpath, sizeof(dirpath), "%s/%s", cluster_wal_threads_dir, dirname);
	if (dirname[0] == '\0' || written <= 0 || (size_t)written >= sizeof(dirpath)
		|| lstat(dirpath, &st) != 0 || !S_ISDIR(st.st_mode))
		return false;
	written = snprintf(path, sizeof(path), "%s/%s", dirpath, CLUSTER_WAL_THREAD_CLAIM_FILENAME);
	if (written <= 0 || (size_t)written >= sizeof(path)
		|| !regular_or_absent_nosymlink(path, false))
		return false;
	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0 || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size != sizeof(claim)) {
		if (fd >= 0)
			CloseTransientFile(fd);
		return false;
	}
	while (done < sizeof(claim)) {
		ssize_t n = read(fd, (uint8 *)&claim + done, sizeof(claim) - done);

		if (n <= 0) {
			CloseTransientFile(fd);
			return false;
		}
		done += (size_t)n;
	}
	if (CloseTransientFile(fd) != 0
		|| !cluster_wal_thread_claim_validate(&claim, thread_id, node_id, NULL)
		|| !bytes_are_zero(claim._pad_12, sizeof(claim._pad_12))
		|| !bytes_are_zero(claim._reserved_24, sizeof(claim._reserved_24))
		|| !bytes_are_zero(claim._pad_36, sizeof(claim._pad_36)))
		return false;
	return claim.created_at == expected->thread_claim_created_at
		   && claim.crc == expected->thread_claim_crc32c;
}

static ClusterControlRootResult
read_source_wal_state(const ClusterControlRootSnapshot *expected_records,
					  const uint8 *expected_hash, uint8 hash_out[PG_SHA256_DIGEST_LENGTH],
					  const ClusterControlRootMigrationRoundV1 *round)
{
	uint8 *first;
	uint8 *second;
	char path[MAXPGPATH];
	struct stat st;
	uint16 bad_thread;
	const char *reason;
	size_t done;
	int fd;
	int pass;
	uint16 i;
	uint32 assigned = 0;
	uint32 expected_assigned = 0;

	if (cluster_wal_threads_dir == NULL || cluster_wal_threads_dir[0] == '\0'
		|| lstat(cluster_wal_threads_dir, &st) != 0 || !S_ISDIR(st.st_mode)
		|| snprintf(path, sizeof(path), "%s/%s", cluster_wal_threads_dir,
					CLUSTER_WAL_STATE_FILENAME)
			   <= 0
		|| !regular_or_absent_nosymlink(path, false))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	first = palloc(CLUSTER_WAL_STATE_FILE_SIZE);
	second = palloc(CLUSTER_WAL_STATE_FILE_SIZE);
	for (pass = 0; pass < 2; pass++) {
		uint8 *dst = pass == 0 ? first : second;

		fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
		if (fd < 0 || fstat(fd, &st) != 0 || st.st_size != CLUSTER_WAL_STATE_FILE_SIZE) {
			if (fd >= 0)
				CloseTransientFile(fd);
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_BAD_SIZE;
		}
		done = 0;
		while (done < CLUSTER_WAL_STATE_FILE_SIZE) {
			ssize_t n = read(fd, dst + done, CLUSTER_WAL_STATE_FILE_SIZE - done);

			if (n <= 0) {
				CloseTransientFile(fd);
				pfree(second);
				pfree(first);
				return CLUSTER_CONTROL_ROOT_IO_ERROR;
			}
			done += (size_t)n;
		}
		if (CloseTransientFile(fd) != 0
			|| !cluster_wal_state_image_validate(dst, CLUSTER_WAL_STATE_FILE_SIZE, &bad_thread,
												 &reason)) {
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
		}
	}
	if (memcmp(first, second, CLUSTER_WAL_STATE_FILE_SIZE) != 0) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	}
	for (i = 0; i < CLUSTER_WAL_STATE_SLOT_COUNT; i++) {
		ClusterWalStateSlot slot;
		ClusterWalSlotVerdict verdict;
		const ClusterControlRootSnapshot *expected = &expected_records[i];

		if (expected->identity.system_identifier != 0)
			expected_assigned++;
		memcpy(&slot, first + CLUSTER_WAL_STATE_SLOT_OFFSET(i + 1), sizeof(slot));
		verdict = cluster_wal_state_slot_classify(&slot, (uint16)(i + 1), -1, NULL);
		if (verdict == CLUSTER_WAL_SLOT_EMPTY) {
			if (expected->identity.system_identifier != 0) {
				pfree(second);
				pfree(first);
				return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
			}
			continue;
		}
		if (verdict != CLUSTER_WAL_SLOT_OK
			|| (slot.state != CLUSTER_WAL_SLOT_STATE_STOPPED
				&& !(slot.state == CLUSTER_WAL_SLOT_STATE_ACTIVE && round != NULL
					 && cluster_r4_bit22_source_close_current(round->transition_epoch,
															  round->prepare_generation)))
			|| slot.checkpoint_redo_lsn == 0 || slot.merge_recovered_lsn != 0
			|| expected->identity.system_identifier == 0
			|| expected->identity.origin_node_id != slot.node_id
			|| !read_thread_claim_exact((uint16)(i + 1), slot.node_id, &expected->identity)) {
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
		}
		assigned++;
	}
	if (assigned != expected_assigned) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	}
	if (!control_root_sha256(first, CLUSTER_WAL_STATE_FILE_SIZE, hash_out)) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	pfree(second);
	pfree(first);
	if (expected_hash != NULL && memcmp(expected_hash, hash_out, PG_SHA256_DIGEST_LENGTH) != 0)
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
sync_control_path(const char *path, int flags, bool missing_ok)
{
	int fd = OpenTransientFile(path, flags | PG_BINARY);
	bool fsync_ok;
	bool close_ok;

	if (fd < 0)
		return missing_ok && errno == ENOENT;
	fsync_ok = pg_fsync(fd) == 0;
	close_ok = CloseTransientFile(fd) == 0;
	return fsync_ok && close_ok;
}

static bool
fsync_parent_global(void)
{
	char path[MAXPGPATH];

	if (!build_control_path(path, sizeof(path), "global"))
		return false;
	return sync_control_path(path, O_RDONLY, false);
}

/* The staging file has already been synced and closed. Sync the old
 * target as in durable_rename(), but check the grant after that blocking
 * sync and immediately before the namespace change. */
typedef enum CloseRenameResult {
	CLOSE_STAGE_NOT_CREATED,
	CLOSE_RENAME_IO_ERROR,
	CLOSE_RENAME_OK,
	CLOSE_RENAME_REFUSED,
	CLOSE_RENAME_LOST
} CloseRenameResult;

static CloseRenameResult
rename_thread_close_image(const char *staged, const char *target, bool *renamed)
{
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLOSE_RENAME_REFUSED;
	if (!sync_control_path(target, O_RDWR | O_NOFOLLOW, true))
		return CLOSE_RENAME_IO_ERROR;
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLOSE_RENAME_REFUSED;
	if (rename(staged, target) != 0)
		return CLOSE_RENAME_IO_ERROR;
	*renamed = true;
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLOSE_RENAME_LOST;
	if (!sync_control_path(target, O_RDWR | O_NOFOLLOW, false))
		return CLOSE_RENAME_IO_ERROR;
	return cluster_cf_held_is_clusterwide(ExclusiveLock) ? CLOSE_RENAME_OK : CLOSE_RENAME_LOST;
}

static bool
write_durable_image_guarded(const char *final_path, const uint8 *bytes, Size length,
	uint8 *readback, int (*durable_replace)(const char *, const char *, void *), void *context,
	CloseRenameResult *close_rename)
{
	uint8 random_bytes[8];
	char temp_path[MAXPGPATH];
	char suffix[17];
	const char *base;
	size_t done = 0;
	int fd = -1;
	int i;
	bool created = false;
	bool renamed = false;
	bool ok = false;

	if (close_rename)
		*close_rename = CLOSE_STAGE_NOT_CREATED;
	if (!readback || !bytes || !final_path
		|| history_ranges_overlap(bytes, length, readback, length)
		|| (length != CLUSTER_CONTROL_ROOT_FILE_BYTES && length != 66560)
		|| !regular_or_absent_nosymlink(final_path, true) || !pg_strong_random(random_bytes, 8))
		return false;
	for (i = 0; i < 8; i++)
		snprintf(suffix + i * 2, 3, "%02x", random_bytes[i]);
	suffix[16] = '\0';
	base = strrchr(final_path, '/');
	if (base == NULL)
		return false;
	if (snprintf(temp_path, sizeof(temp_path), "%.*s/%s.tmp.%d.%ld.%s", (int)(base - final_path),
				 final_path, base + 1, cluster_node_id, (long)getpid(), suffix)
		<= 0)
		return false;
	fd = BasicOpenFilePerm(temp_path, O_WRONLY | O_CREAT | O_EXCL | PG_BINARY, 0600);
	if (fd < 0)
		return false;
	created = true;
	if (close_rename)
		*close_rename = CLOSE_RENAME_IO_ERROR;
	while (done < length) {
		ssize_t n = write(fd, bytes + done, length - done);

		if (n <= 0)
			goto cleanup;
		done += (size_t)n;
	}
	if (pg_fsync(fd) != 0) {
		(void)close(fd);
		fd = -1;
		goto cleanup_closed;
	}
	if (close(fd) != 0) {
		fd = -1;
		goto cleanup_closed;
	}
	fd = -1;
	if (close_rename) {
		*close_rename = rename_thread_close_image(temp_path, final_path, &renamed);
		if (*close_rename != CLOSE_RENAME_OK)
			goto cleanup_closed;
	} else if (durable_replace) {
		volatile int rc = -1;

		PG_TRY();
		{
			rc = durable_replace(temp_path, final_path, context);
		}
		PG_CATCH();
		{
			(void)unlink(temp_path);
			PG_RE_THROW();
		}
		PG_END_TRY();
		if (rc != 0)
			goto cleanup_closed;
	} else if (durable_rename(temp_path, final_path, LOG) != 0)
		goto cleanup_closed;
	if (!close_rename)
		renamed = true;
	if (!fsync_parent_global())
		goto cleanup_closed;
	{
		if (length == CLUSTER_CONTROL_ROOT_FILE_BYTES) {
			ClusterControlRootResult result = read_exact_file(final_path, readback);
			ok = result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !memcmp(readback, bytes, length);
		} else {
			int held = OpenTransientFile(final_path, O_RDONLY | O_NOFOLLOW | PG_BINARY);
			struct stat st;
			Size read = 0;
			bool closed;
			while (held >= 0 && read < length) {
				ssize_t n = pread(held, readback + read, length - read, read);
				if (n < 0 && errno == EINTR)
					continue;
				if (n <= 0)
					break;
				read += n;
			}
			ok = held >= 0 && read == length && fstat(held, &st) == 0 && S_ISREG(st.st_mode)
				 && st.st_size == length && !memcmp(readback, bytes, length);
			closed = held >= 0 && CloseTransientFile(held) == 0;
			ok = ok && closed;
		}
	}
	return ok;

cleanup:
	(void)close(fd);
	fd = -1;
cleanup_closed:
	if (created && !renamed)
		(void)unlink(temp_path);
	return false;
}

static bool
write_durable_image_checked(const char *path, const uint8 *bytes, Size length,
							uint8 *readback, CloseRenameResult *result)
{
	return write_durable_image_guarded(path, bytes, length, readback, NULL, NULL, result);
}

static bool
write_durable_image_size_reserved(const char *path, const uint8 *bytes, Size length, uint8 *readback)
{
	return write_durable_image_checked(path, bytes, length, readback, NULL);
}

/* Existing callers keep their writer; protective publication reserves its
 * readback storage before any immutable or ROOT mutation. */
static bool
write_durable_image_size(const char *final_path, const uint8 *bytes, Size length)
{
	uint8 *readback;
	bool ok;
	if (length != CLUSTER_CONTROL_ROOT_FILE_BYTES && length != 66560)
		return false;
	readback = palloc(length);
	ok = write_durable_image_size_reserved(final_path, bytes, length, readback);
	pfree(readback);
	return ok;
}

static bool
write_durable_image(const char *final_path, const uint8 *bytes)
{
	return write_durable_image_size(final_path, bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES);
}

static bool
publish_initial_image(const ControlRootImage *image)
{
	char primary[MAXPGPATH];
	char bak[MAXPGPATH];
	struct stat st;

	if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(bak, sizeof(bak), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return false;
	if (lstat(primary, &st) == 0 || errno != ENOENT)
		return false;
	if (lstat(bak, &st) == 0 || errno != ENOENT)
		return false;
	return write_durable_image(bak, image->bytes) && write_durable_image(primary, image->bytes);
}

static bool
publish_updated_image(const ControlRootImage *old_image, const ControlRootImage *new_image)
{
	char primary[MAXPGPATH];
	char bak[MAXPGPATH];

	if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(bak, sizeof(bak), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return false;
	return write_durable_image(bak, old_image->bytes)
		   && write_durable_image(primary, new_image->bytes);
}

/*
 * A failed durable_rename can already have replaced the primary. Classify
 * it while the original CF X still protects both images. Only the exact
 * preimage can return to the ordinary OPEN retry path. The temp file was
 * synced before rename; finish the file and directory syncs for the exact
 * new image, then let the publisher do its usual fresh validated readback.
 */
static bool
finish_visible_thread_close(const ControlRootImage *before, const ControlRootImage *after,
							uint8 *readback)
{
	char path[MAXPGPATH];

	/* The writer can have seen a writeback error. A later fsync may
	 * succeed even after the kernel discarded dirty data. */
	if (!data_sync_retry)
		ereport(PANIC, (errmsg("could not durably publish the control root for thread close")));
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock)
		|| !build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| read_exact_file(path, readback) != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock))
		ereport(PANIC, (errmsg("could not read the control root after thread close failed")));
	if (memcmp(readback, before->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) == 0)
		return false;
	if (memcmp(readback, after->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		ereport(PANIC, (errmsg("control root changed unexpectedly during thread close")));
	if (!sync_control_path(path, O_RDWR | O_NOFOLLOW, false)
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock) || !fsync_parent_global())
		ereport(PANIC, (errmsg("could not finish syncing the control root for thread close")));
	return true;
}

/* Preserve the old primary in the backup first. Until the primary rename
 * is attempted, a lost grant leaves OPEN intact for the ordinary retry. */
static ClusterControlRootResult
publish_thread_close(const ControlRootImage *before, const ControlRootImage *after, uint8 *readback)
{
	char primary[MAXPGPATH];
	char backup[MAXPGPATH];
	CloseRenameResult rename_result;

	if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(backup, sizeof(backup), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;

	if (!write_durable_image_checked(backup, before->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES,
									 readback, &rename_result)) {
		/* No backup write was issued and the OPEN primary is still current. */
		if (rename_result == CLOSE_STAGE_NOT_CREATED)
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (rename_result == CLOSE_RENAME_REFUSED || rename_result == CLOSE_RENAME_LOST)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (!data_sync_retry)
			ereport(PANIC, (errmsg("could not durably preserve the control root before thread close")));
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (write_durable_image_checked(primary, after->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES,
									readback, &rename_result))
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	if (rename_result == CLOSE_RENAME_REFUSED)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (rename_result == CLOSE_RENAME_LOST)
		ereport(PANIC, (errmsg("lost the control-file lock after thread close was published")));
	return finish_visible_thread_close(before, after, readback)
			   ? CLUSTER_CONTROL_ROOT_OK_PRIMARY : CLUSTER_CONTROL_ROOT_IO_ERROR;
}

static void
make_file_token(const ControlRootImage *image, ClusterControlRootFileToken *token)
{
	memset(token, 0, sizeof(*token));
	memcpy(token->authority_uuid, image->header.authority_uuid, 16);
	token->file_txn_seq = image->header.file_txn_seq;
	token->body_crc32c = image->header.body_crc32c;
	token->header_crc32c = image->header.header_crc32c;
	token->activation_state = image->header.activation_state;
	token->format_version = image->header.format_version;
	token->record_count = CLUSTER_CONTROL_ROOT_RECORD_COUNT;
	token->system_identifier = image->header.system_identifier;
	if (!control_root_sha256(image->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES, token->image_sha256))
		memset(token, 0, sizeof(*token));
}

static bool
file_token_equal(const ClusterControlRootFileToken *left, const ClusterControlRootFileToken *right)
{
	return left != NULL && right != NULL && memcmp(left, right, sizeof(*left)) == 0;
}

/* PGRAC: a normal checkpoint is an owner operation, not a generic root patch.
 * Root freshness, runtime authority and local WAL durability are independent.
 * No caller-provided flag can stand in for any of them.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static bool
checkpoint_owner_current(const ClusterControlRootIdentity *self, uint64 epoch, TimeLineID tli,
						 XLogRecPtr checkpoint_end, bool admitted, bool *pending,
						 const struct ClusterRecoveryCheckpointScopeV1 *recovery_scope,
						 const ClusterWalWriterToken *recovery_writer)
{
	bool observation_pending = false;
	bool serving;
	ClusterWalWriterToken observed;
	TimeLineID flushed_tli = 0;
	XLogRecPtr flushed;

	if (pending != NULL)
		*pending = false;
	if (!AmCheckpointerProcess() || !cluster_enabled || !cluster_controlfile_shared_authority
		|| self->origin_node_id != cluster_node_id || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES
		|| self->origin_thread_id != (uint16)(cluster_node_id + 1)
		|| self->origin_owner_incarnation == 0
		|| cluster_qvotec_get_self_incarnation() != self->origin_owner_incarnation
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(cluster_node_id)
			   != self->origin_owner_incarnation
		|| !cluster_wal_thread_dir_validated() || cluster_wal_thread_id() != self->origin_thread_id
		|| cluster_epoch_get_current() != epoch || cluster_reconfig_has_pending_prebump_stage()
		|| !cluster_write_fence_allowed())
		return false;
	if (recovery_scope != NULL) {
		/* Only the original recovered INSTALL/native-DONE shared owner can
		 * replace SQL serving. This is a borrowed, revocable input, not a role
		 * override or a checkpoint/C0 write grant. */
		if (recovery_writer == NULL
			|| !cluster_recovery_checkpoint_current_v1(recovery_scope, &observed)
			|| memcmp(&observed, recovery_writer, sizeof(observed)) != 0
			|| observed.epoch != epoch || observed.ref.timeline != tli
			|| !cluster_control_root_identity_equal(&observed.ref.claim.identity, self))
			return false;
	} else {
		serving = cluster_serving_ready_check(&observation_pending, NULL);
		if (!serving && !(admitted && observation_pending)) {
			if (pending != NULL)
				*pending = observation_pending;
			return false;
		}
	}
	/* Only this already-admitted owner may finish through an incomplete
	 * refresh. A new call cannot inherit it. Known loss still rejects, and
	 * every identity, fence, WAL and durable ROOT check remains independent.
	 * Never wait under CF or restart an already durable publication. */
	flushed = GetFlushRecPtr(&flushed_tli);
	return flushed_tli == tli && flushed >= checkpoint_end && cluster_epoch_get_current() == epoch;
}

static bool
checkpoint_v2_owner_current(const ClusterControlRootIdentity *self, uint64 epoch, TimeLineID tli,
							XLogRecPtr checkpoint_end, bool admitted, bool *pending)
{
	return checkpoint_owner_current(self, epoch, tli, checkpoint_end, admitted, pending, NULL, NULL);
}

/* PGRAC: configuration has one root publication, not a local auto.conf truth.
 * Keep all fallible ownership on heap so ERROR unwinds staging and CF without
 * reverting a possibly published root. No native assign hooks run under CF.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct ConfigPublishWork {
	ControlRootImage base;
	ControlRootImage next;
	ControlFileData thread;
	ClusterControlRootIdentity self;
	ClusterControlRootFileToken before, after;
	ClusterSharedConfigRef ref;
	ClusterSharedConfigImage image;
	ClusterSharedConfigStage stage;
	LOCKMODE cf_mode;
	uint64 epoch;
	uint64 incarnation;
	uint8 storage_uuid[16];
	bool changed;
	bool admitted;
} ConfigPublishWork;

static void
config_root_reference(const ControlRootImage *root, ClusterSharedConfigRef *ref)
{
	memset(ref, 0, sizeof(*ref));
	ref->identity.system_identifier = root->header.system_identifier;
	ref->identity.database_incarnation = root->header.v2.database_incarnation;
	ref->identity.generation = root->header.v2.config_generation;
	memcpy(ref->identity.storage_uuid, root->header.storage_uuid, 16);
	memcpy(ref->identity.authority_uuid, root->header.authority_uuid, 16);
	memcpy(ref->identity.configured, root->header.v2.configured, sizeof(ref->identity.configured));
	memcpy(ref->sha256, root->header.v2.config_sha256, 32);
}

static ClusterControlRootResult
config_publish_read(ConfigPublishWork *work, ControlRootImage *root,
					ClusterControlRootFileToken *token, bool initial)
{
	ClusterControlRootResult result;
	ClusterControlRootIdentity self;
	int node = cluster_node_id;

	result = runtime_v2_owner_check(work->epoch, work->incarnation, work->admitted);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = read_control_version(work->storage_uuid, GetSystemIdentifier(), root, &work->thread,
								  token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!root->present[node]
		|| root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| (root->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) == 0
		|| root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	self = root->records[node].identity;
	if (self.origin_node_id != node || self.origin_thread_id != node + 1
		|| self.origin_owner_incarnation != work->incarnation
		|| (!initial && !cluster_control_root_identity_equal(&self, &work->self)))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	/* A pending initializer pins its config generation. Let its existing
	 * owner close it; do not invalidate that exact operation or shrink the
	 * scan to currently serving/ALIVE peers. Even another origin matters. */
	for (int i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++i)
		if (root->startup[i].generation != 0)
			return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = read_thread_version(&self, root, &work->thread, token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (work->thread.state != DB_IN_PRODUCTION)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	result = runtime_v2_owner_check(work->epoch, work->incarnation, work->admitted);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (initial)
		work->self = self;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: copy the selected online input while the caller pins CF. This
 * read deliberately does not depend on data/writer permission: application
 * must still be able to progress when a dependent data gate is held.
 * It neither applies settings nor releases the caller's CF responsibility.
 * Author: SqlRush <sqlrush@gmail.com>
 */
typedef struct ConfigSelectedWork {
	ControlRootImage root;
	ControlFileData common;
	ClusterSharedConfigSelected selected;
	ClusterSharedConfigImage image;
} ConfigSelectedWork;

static ClusterControlRootResult
config_selected_read(const ClusterSharedConfigRef *prior, ConfigSelectedWork *work)
{
	ClusterSharedConfigIdentity identity;
	ClusterControlRootResult root_result, result;
	root_result = read_control_version(
		prior->identity.storage_uuid, prior->identity.system_identifier, &work->root, &work->common,
		&work->selected.root, CONTROL_ROOT_HEADER_VERSION_V3);
	if (root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& root_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return root_result;
	/* Reading the selected configuration is also required before DATA opens.
	 * It grants no writer, recovery or serving permission. */
	if (work->root.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			&& work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_CLOSED
			&& work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			&& work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	config_root_reference(&work->root, &work->selected.ref);
	identity = work->selected.ref.identity;
	identity.generation = prior->identity.generation;
	if (memcmp(&identity, &prior->identity, sizeof(identity)) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (work->selected.ref.identity.generation < prior->identity.generation)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (work->selected.ref.identity.generation == prior->identity.generation
		&& memcmp(&work->selected.ref, prior, sizeof(*prior)) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	/* Read-control validates the full selected composition. Keep the same CF
	 * interval while retaining the config bytes, so neither GC nor a newer
	 * publisher can change this input between its selection and owned copy. */
	result = cluster_shared_config_read_locked(cluster_shared_data_dir, &work->selected.ref,
											   &work->image);
	return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? root_result : result;
}

ClusterControlRootResult
cluster_control_root_config_read_locked(const ClusterSharedConfigRef *prior,
										ClusterSharedConfigSelected *out,
										ClusterSharedConfigImage *image)
{
	MemoryContext caller = CurrentMemoryContext;
	MemoryContext context;
	ClusterSharedConfigSelected selected;
	ClusterSharedConfigImage copied = { 0 };
	ClusterControlRootResult result;
	if (history_ranges_overlap(prior, sizeof(*prior), out, sizeof(*out))
		|| history_ranges_overlap(prior, sizeof(*prior), image, sizeof(*image))
		|| history_ranges_overlap(out, sizeof(*out), image, sizeof(*image)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (image != NULL)
		memset(image, 0, sizeof(*image));
	if (prior == NULL || out == NULL || image == NULL || prior->identity.generation == 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	context = AllocSetContextCreate(caller, "selected configuration input", ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(context);
	PG_TRY();
	{
		ConfigSelectedWork *work = palloc0(sizeof(*work));
		result = config_selected_read(prior, work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
			/* Transfer only the successful owned bytes, never lower readers'
			 * temporary state. All fallible allocation precedes output. */
			copied.bytes = MemoryContextAlloc(caller, work->image.len + 1);
			copied.len = work->image.len;
			memcpy(copied.bytes, work->image.bytes, copied.len + 1);
			selected = work->selected;
		}
		cluster_shared_config_free(&work->image);
		pfree(work);
	}
	PG_CATCH();
	{
		/* Also owns scratch that a lower reader has not yet returned. */
		MemoryContextSwitchTo(caller);
		MemoryContextDelete(context);
		PG_RE_THROW();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(caller);
	MemoryContextDelete(context);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		*out = selected;
		*image = copied;
	}
	return result;
}

/* PGRAC: the control role retains its read until the original CF release.
 * Only owned value bytes survive between ticks; no CF authority is cached.
 * Author: SqlRush <sqlrush@gmail.com>
 */
static const char config_aux_caller;

typedef struct ConfigAuxCut {
	uint64 epoch, generation, routing, incarnation;
	int32 master;
} ConfigAuxCut;

typedef struct ConfigAuxRead {
	bool pending;
	uint64 cookie;
	ConfigAuxCut cut;
	ClusterSharedConfigRef prior;
	ClusterSharedConfigSelected selected;
	ClusterSharedConfigImage image;
	ClusterControlRootResult result;
} ConfigAuxRead;

static ConfigAuxRead config_aux_read;

/* Process-local observations only; no diagnostic operation advances CF. */
typedef struct ConfigAuxTrace {
	TimestampTz now;
	uint64 before;
	const char *stage;
	uint64 cookie;
	bool reader_present, release_checked, release_complete, cut_present;
	ClusterControlRootResult reader_result;
	ConfigAuxCut cut;
} ConfigAuxTrace;

static ConfigAuxTrace *
config_aux_trace_begin(ConfigAuxTrace *trace)
{
	static TimestampTz last_log;
	TimestampTz now;

	if (!cluster_trace_control_config || CritSectionCount != 0)
		return NULL;
	now = GetCurrentTimestamp();
	if (last_log != 0 && now >= last_log && now - last_log < INT64_C(5000000))
		return NULL;
	last_log = now;
	memset(trace, 0, sizeof(*trace));
	trace->now = now;
	trace->before = cluster_cf_attempt_sequence();
	trace->stage = "acquire_poll";
	return trace;
}

static void
config_aux_trace_end(ConfigAuxTrace *trace, const ClusterSharedConfigRef *prior,
					 ClusterControlRootResult result)
{
	ClusterCfAttemptObservation attempt;
	bool present;

	if (trace == NULL || CritSectionCount != 0)
		return;
	present = cluster_cf_last_attempt_since(trace->before, &attempt);
	ereport(LOG,
			(errmsg("PGRAC_FAMILY=CF_CONFIG task=config_select ts=" INT64_FORMAT
					" node=%d pid=%d role=%d config_generation=" UINT64_FORMAT
					" stage=%s result=%d s_held=%d s_usable=%d s_own=%d s_cookie=" UINT64_FORMAT
					" x_held=%d x_usable=%d x_own=%d x_cookie=" UINT64_FORMAT
					" expected_cookie=" UINT64_FORMAT
					" reader_present=%d reader_result=%d release_checked=%d release_complete=%d"
					" cut_present=%d cut_epoch=" UINT64_FORMAT " cut_generation=" UINT64_FORMAT
					" cut_routing=" UINT64_FORMAT " cut_incarnation=" UINT64_FORMAT " cut_master=%d"
					" attempt_present=%d attempt_own=%d attempt_sequence=" UINT64_FORMAT
					" attempt_mode=%d cooperative=%d acquire_result=%d acquire_source=%d owner_state=%d"
					" request_id=" UINT64_FORMAT " request_epoch=" UINT64_FORMAT
					" control_owner_id=" UINT64_FORMAT,
					trace->now, cluster_node_id, MyProcPid, (int)MyBackendType,
					prior->identity.generation, trace->stage, (int)result,
					cluster_cf_held(ShareLock), cluster_cf_held_is_usable(ShareLock),
					cluster_cf_held_by(ShareLock, &config_aux_caller), cluster_cf_owner_cookie(ShareLock),
					cluster_cf_held(ExclusiveLock), cluster_cf_held_is_usable(ExclusiveLock),
					cluster_cf_held_by(ExclusiveLock, &config_aux_caller), cluster_cf_owner_cookie(ExclusiveLock),
					trace->cookie, trace->reader_present, (int)trace->reader_result,
					trace->release_checked, trace->release_complete, trace->cut_present,
					trace->cut.epoch, trace->cut.generation, trace->cut.routing,
					trace->cut.incarnation, trace->cut.master, present,
					present && attempt.caller == &config_aux_caller,
					attempt.sequence, (int)attempt.mode, attempt.cooperative,
					(int)attempt.result, (int)attempt.source, (int)attempt.owner_state_at_return,
					attempt.request_id, attempt.request_epoch, attempt.control_owner_id)));
}

static bool
config_aux_cut(ConfigAuxCut *cut)
{
	const ClusterResId resid
		= { .type = CLUSTER_CF_RESID_TYPE, .lockmethodid = DEFAULT_LOCKMETHOD };
	memset(cut, 0, sizeof(*cut));
	cut->epoch = cluster_epoch_get_current();
	cut->generation = cluster_grd_redeclare_generation();
	cut->incarnation = cluster_qvotec_get_self_incarnation();
	cut->master = cluster_grd_lookup_master_gen(&resid, &cut->routing);
	return cut->epoch != 0 && cut->incarnation != 0 && cut->incarnation != UINT64_MAX
		   && cut->master >= 0 && cut->routing != 0 && cut->epoch == cluster_epoch_get_current();
}

static void
config_aux_clear(void)
{
	cluster_shared_config_free(&config_aux_read.image);
	memset(&config_aux_read, 0, sizeof(config_aux_read));
}

static ClusterControlRootResult
config_aux_finish(const ClusterSharedConfigRef *prior, ClusterSharedConfigSelected *out,
				  ClusterSharedConfigImage *image, ConfigAuxTrace *trace)
{
	ConfigAuxRead *pending = &config_aux_read;
	ConfigAuxCut now;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;

	if (trace != NULL) {
		trace->cookie = pending->cookie;
		trace->reader_present = true;
		trace->reader_result = pending->result;
		trace->cut_present = true;
		trace->cut = pending->cut;
		trace->release_checked = true;
		trace->stage = "release_wait";
	}
	cluster_cf_retirement_poll();
	if (!cluster_cf_release_completed(ShareLock, pending->cookie)) {
		if (cluster_cf_held_by(ShareLock, &config_aux_caller))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (trace != NULL)
			trace->stage = "release_lost";
		config_aux_clear(); /* A different owner's completion is not ours. */
		return result;
	}
	if (trace != NULL) {
		trace->release_complete = true;
		trace->stage = "cut_stale";
	}
	if (memcmp(prior, &pending->prior, sizeof(*prior)) == 0 && config_aux_cut(&now)
		&& memcmp(&now, &pending->cut, sizeof(now)) == 0) {
		result = pending->result;
		if (trace != NULL)
			trace->stage = "reader_result";
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
			*out = pending->selected;
			*image = pending->image;
			memset(&pending->image, 0, sizeof(pending->image)); /* Transfer ownership. */
		}
	}
	config_aux_clear();
	return result;
}

ClusterControlRootResult
cluster_control_root_config_poll(const ClusterSharedConfigRef *prior,
								 ClusterSharedConfigSelected *out, ClusterSharedConfigImage *image)
{
	MemoryContext caller = CurrentMemoryContext;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	ConfigAuxRead *pending = &config_aux_read;
	ConfigAuxTrace observed;
	ConfigAuxTrace *trace;

	if (history_ranges_overlap(prior, sizeof(*prior), out, sizeof(*out))
		|| history_ranges_overlap(prior, sizeof(*prior), image, sizeof(*image))
		|| history_ranges_overlap(out, sizeof(*out), image, sizeof(*image)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (image != NULL)
		memset(image, 0, sizeof(*image));
	if (prior == NULL || out == NULL || image == NULL || prior->identity.generation == 0
		|| !cluster_shared_config || !cluster_enabled || MyBackendType != B_LMON)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	trace = config_aux_trace_begin(&observed);
	PG_TRY();
	{
		/* An acquisition invalidated by control reconstruction may already
		 * have been abandoned before any image existed. Keep that duty moving. */
		cluster_cf_retirement_poll();
		if (pending->pending)
			result = config_aux_finish(prior, out, image, trace);
		else if (cluster_cf_held(ExclusiveLock)) {
			if (trace != NULL)
				trace->stage = "blocked_x";
		} else if (cluster_cf_held(ShareLock)
				   && !cluster_cf_acquire_pending_owned(ShareLock, &config_aux_caller)) {
			if (trace != NULL)
				trace->stage = "blocked_s";
		} else if (cluster_cf_lock_poll_owned(ShareLock, &config_aux_caller)) {
			pending->cookie = cluster_cf_owner_cookie(ShareLock);
			if (!cluster_cf_held_is_clusterwide(ShareLock) || pending->cookie == 0
				|| !config_aux_cut(&pending->cut)) {
				if (trace != NULL)
					trace->stage = "grant_unproven";
				cluster_control_root_config_cancel();
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			} else {
				pending->prior = *prior;
				/* Only the returned image outlives this tick's context. The
				 * lower reader cleans all of its own scratch on success/ERROR. */
				MemoryContextSwitchTo(TopMemoryContext);
				pending->result = cluster_control_root_config_read_locked(prior, &pending->selected,
																		  &pending->image);
				MemoryContextSwitchTo(caller);
				pending->pending = true;
				(void)cluster_cf_unlock_owned(ShareLock, &config_aux_caller);
				result = config_aux_finish(prior, out, image, trace);
			}
		}
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		cluster_control_root_config_cancel();
		PG_RE_THROW();
	}
	PG_END_TRY();
	config_aux_trace_end(trace, prior, result);
	return result;
}

void
cluster_control_root_config_cancel(void)
{
	if (MyBackendType != B_LMON)
		return;
	config_aux_clear();
	if (cluster_cf_held_by(ShareLock, &config_aux_caller))
		(void)cluster_cf_unlock_owned(ShareLock, &config_aux_caller);
}

/* PGRAC: INSTALL leaves MOUNTED. Only the existing live OPEN owner can
 * supply the serving cut; this publisher records it, never creates it.
 * CF is polled and released by one tagged LMON duty, without remote waits.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct ServingCut {
	ConfigAuxCut control;
	uint64 formation;
	uint64 members[CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT];
	bool recovery_owner_valid;
	ClusterRecoveryCheckpointObservationV1 recovery_owner;
} ServingCut;

typedef struct ServingPublication {
	bool pending;
	bool owner_wait;
	LOCKMODE mode;
	uint64 cookie;
	ServingCut cut;
	ClusterSemanticActivationRecord open;
	uint8 descriptor[CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES];
	ClusterControlRootResult result;
	ClusterControlRootFileToken selected;
	uint64 table_generation;
	ClusterControlRelmapReferenceV2 table_reference;
	ClusterPeerRecoveredOpenV4 peer;
} ServingPublication;

static ClusterControlRootResult read_selected_control_locked(
	const uint8 uuid[16], uint64 system, ControlRootImage *root, ControlFileData *common,
	ClusterControlRootFileToken *token, ClusterControlRelmapReferenceV2 *reference,
	ClusterPeerOpenPredecessorV4 *previous);

static const char serving_caller;
static ServingPublication serving_publication;

/* Only the serving poll can borrow its cooperative CF grant to observe a
 * committed inventory. Peers hold CF-S; the coordinator already holds CF-X. */
static bool
serving_debt_observer_current(const ControlRootImage *root)
{
	LOCKMODE mode = cluster_node_id == 0 ? ExclusiveLock : ShareLock;

	return MyBackendType == B_LMON && !CritSectionCount
		&& (root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			|| (cluster_node_id == 0 && serving_publication.cut.recovery_owner_valid
				&& root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING))
		&& cluster_cf_held_by(mode, &serving_caller) && cluster_cf_held_is_clusterwide(mode);
}

static ClusterControlRootResult
serving_formation_read(const ClusterSemanticActivationRecord *open, uint64 current_epoch,
					   ServingCut *cut)
{
	ClusterFormationSnapshotV1 formation;
	ClusterFenceAuthorityProof authority;

	if (!config_aux_cut(&cut->control)
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| formation.local_epoch != cut->control.epoch || current_epoch != formation.local_epoch
		|| formation.startup_formation_generation == 0
		|| formation.startup_formation_generation == UINT64_MAX || formation.self_join_admitted != 1
		|| formation.self_join_failed || formation.prebump_sync_active
		|| cluster_reconfig_has_pending_prebump_stage()
		|| !bytes_are_zero(formation.reserved, sizeof(formation.reserved))
		|| !bytes_are_zero(formation.pending_join_bitmap, sizeof(formation.pending_join_bitmap))
		|| !bytes_are_zero(formation.excluded_bitmap, sizeof(formation.excluded_bitmap))
		|| !bytes_are_zero(formation.clean_departed_bitmap, sizeof(formation.clean_departed_bitmap))
		|| !bytes_are_zero(formation.removed_bitmap, sizeof(formation.removed_bitmap))
		|| !cluster_qvotec_in_quorum() || !cluster_write_fence_allowed()
		|| !cluster_write_fence_enforcing()
		|| cluster_write_fence_read_durable_authority(&authority) != CLUSTER_FENCE_AUTHORITY_OK
		|| authority.marker.fence_epoch != cut->control.epoch)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool required = node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT
						&& (open->admitted_members_lo & (UINT64_C(1) << node)) != 0;
		if (required != (formation.membership.membership_state[node] == CLUSTER_MEMBER_MEMBER))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (required
			&& (cut->members[node] == 0 || cut->members[node] == UINT64_MAX
				|| formation.membership.last_admitted_incarnation[node] != cut->members[node]
				|| cluster_fence_marker_node_is_fenced(authority.marker.fenced_dead_bitmap, node)))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (cut->members[cluster_node_id] != cut->control.incarnation
		|| cluster_epoch_get_current() != cut->control.epoch)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	cut->formation = formation.startup_formation_generation;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
serving_cut_read(const ClusterSemanticActivationRecord *open, const uint8 *descriptor,
				 ServingCut *cut)
{
	ClusterControlRootResult result;
	ClusterNormalStopPollResult matched;
	uint64 current_epoch;

	memset(cut, 0, sizeof(*cut));
	matched = cluster_semantic_normal_stop_match(open, descriptor, cut->members, NULL);
	if (matched != CLUSTER_NORMAL_STOP_READY)
		return matched == CLUSTER_NORMAL_STOP_PENDING ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
													  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	matched = cluster_semantic_normal_stop_current_epoch(open, descriptor, &current_epoch);
	if (matched != CLUSTER_NORMAL_STOP_READY)
		return matched == CLUSTER_NORMAL_STOP_PENDING ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
													  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = serving_formation_read(open, current_epoch, cut);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	cut->recovery_owner_valid = cluster_recovery_checkpoint_observe_v1(&cut->recovery_owner);
	if (cut->recovery_owner_valid
		&& (cut->recovery_owner.owner.owner_boot != cut->control.incarnation
			|| cut->recovery_owner.owner.writer.epoch != cut->control.epoch
			|| cut->recovery_owner.owner.writer.ref.claim.identity.system_identifier
				!= GetSystemIdentifier()
			|| cut->recovery_owner.owner.writer.ref.claim.identity.origin_node_id != cluster_node_id
			|| cut->recovery_owner.owner.writer.ref.claim.identity.origin_thread_id != cluster_node_id + 1
			|| cut->recovery_owner.owner.writer.ref.claim.identity.origin_owner_incarnation
				!= cut->control.incarnation))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static const ClusterPeerRecoveredOpenV4 *peer_open_lent;

bool
cluster_control_root_peer_open_lending_v4(const ClusterPeerRecoveredOpenV4 *peer)
{
	return peer && peer == peer_open_lent && peer == &serving_publication.peer;
}

static bool
serving_recovery_owner_current(const ServingCut *cut)
{
	/* RECOVERED owner validation remains fail-closed at this consumer. */
	ClusterRecoveryCheckpointObservationV1 observed;

	if (cut == NULL)
		return false;
	/* This publisher creates the serving ROOT. Requiring its downstream
	 * recovered-OPEN completion here would make the handoff circular. */
	if (cluster_semantic_normal_start_state() == CLUSTER_NORMAL_START_EXISTING_OTHER
		&& !cut->recovery_owner_valid)
		return false;
	return !cut->recovery_owner_valid
		|| (cluster_recovery_checkpoint_observe_v1(&observed)
			&& observed.slot_generation != 0
			&& observed.slot_generation != UINT64_MAX
			&& observed.owner.writer.ref.claim.identity.system_identifier == GetSystemIdentifier()
			&& cluster_wal_thread_recovered_writer_matches(&observed.owner.writer.ref,
													 observed.owner.writer.epoch)
			&& memcmp(&observed, &cut->recovery_owner, sizeof(observed)) == 0);
}

static bool
serving_writer_claim_matches(const ControlRootImage *root, unsigned node,
							 const ClusterWalWriterToken *writer)
{
	return cluster_control_root_identity_equal(&root->records[node].identity,
											   &writer->ref.claim.identity)
		&& root->header.v2.database_incarnation == writer->ref.claim.database_incarnation
		&& root->header.v2.config_generation == writer->ref.claim.max_config_generation
		&& !memcmp(root->refs[node].claim_sha256, writer->ref.claim.claim_sha256, 32)
		&& root->records[node].checkpoint_tli == writer->ref.timeline;
}

/* Authenticate every selected installed writer under this same CF interval.
 * History and immutable creation lineage are carried unchanged by the CAS. */
static ClusterControlRootResult
serving_member_checkpoints(const ServingPublication *pending, const ControlRootImage *root,
						   ControlRootImage *scratch, const ClusterControlRootFileToken *token,
						   const ControlFileData *selected_common)
{
	ControlFileData view;
	ClusterControlRootFileToken peer;
	ClusterControlRootResult result;
	bool opened;

	opened = root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN;
	if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (!opened && root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			&& !(pending->cut.recovery_owner_valid
				 && root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING))
		|| root->header.v2.configured[0] != pending->open.admitted_members_lo
		|| root->header.v2.configured[1] != pending->open.admitted_members_hi
		|| root->header.v2.serving[1] != 0
		|| root->header.v2.serving[0] != (opened ? pending->open.admitted_members_lo : 0)
		|| root->header.v2.formation_seq > pending->cut.formation
		|| (opened && root->header.v2.formation_seq != pending->cut.formation))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	for (unsigned node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; node++) {
		if (root->startup[node].generation != 0)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		if (node >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT || pending->cut.members[node] == 0)
			continue;
		if (!root->present[node]
			|| root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| root->records[node].identity.origin_owner_incarnation != pending->cut.members[node]
			|| root->publisher_node[node] != node
			|| root->publisher_incarnation[node] != pending->cut.members[node])
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		/* A local recovery checkpoint is still the original installed writer,
		 * not a second INSTALL or another member's service proof. */
		if (!opened
			&& root->records[node].lifecycle_reason != CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN) {
			const ClusterWalWriterToken *writer = &pending->cut.recovery_owner.owner.writer;

			if (node != cluster_node_id || !pending->cut.recovery_owner_valid
				|| root->records[node].lifecycle_reason != CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE
				|| !serving_writer_claim_matches(root, node, writer)
				|| writer->startup_first_lsn == InvalidXLogRecPtr
				|| root->records[node].checkpoint_lower_lsn < writer->startup_first_lsn)
				return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		}
		if (selected_common) {
			result = read_selected_thread_checkpoint(&root->records[node].identity, root,
													 selected_common, &view, false, NULL);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
			continue;
		}
		result = read_thread_version(&root->records[node].identity, scratch, &view, &peer,
									 token->format_version);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
			return result;
		if (!file_token_equal(token, &peer))
			return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
serving_root_read(ServingPublication *pending, const uint8 storage_uuid[16],
				  ControlRootImage *root, ControlRootImage *scratch,
				  ClusterControlRootFileToken *token)
{
	ControlFileData view;
	ClusterControlRelmapReferenceV2 reference;
	ClusterControlRootResult result;
	bool committed = false;
	ClusterPeerOpenPredecessorV4 previous = {0};

	if (!serving_recovery_owner_current(&pending->cut))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = read_selected_control_locked(storage_uuid, GetSystemIdentifier(), root, &view,
										 token, &reference, &previous);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (token->format_version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION) {
		uint64 generation = cluster_control_native_files_serving_generation_v2(
			pending->cut.control.incarnation, &reference);

		if (generation == UINT64_MAX) {
			ClusterControlNativeTableInfoV2 local;
			ClusterPeerRecoveredOpenV4 peer = {0};

			if (!pending->cut.recovery_owner_valid
				|| bytes_are_zero(previous.primary_sha256, sizeof(previous.primary_sha256))
				|| !cluster_control_native_files_info_v2(&local)
				|| local.mode != CLUSTER_NATIVE_FILES_MANAGED_V2 || local.borrowed
				|| local.startup_generation != pending->cut.control.incarnation
				|| !local.table_generation || local.table_generation >= UINT64_MAX - 1
				|| memcmp(&local.control.config, &reference.config, sizeof(reference.config))
				|| local.control.logical_count != reference.logical_count
				|| local.control.source_count != reference.source_count
				|| memcmp(local.control.registry_reference, previous.registry_reference,
						  sizeof(previous.registry_reference)))
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			peer.before = local.control;
			peer.after = reference;
			peer.previous = previous;
			memcpy(peer.primary_sha256, token->image_sha256, sizeof(peer.primary_sha256));
			peer.boot = local.startup_generation;
			peer.table = local.table_generation;
			peer.owner = &pending->cut.recovery_owner;
			if (pending->peer.table && memcmp(&pending->peer, &peer, sizeof(peer)))
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			pending->peer = peer;
			generation = local.table_generation;
			if (root->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN)
				generation++;
		} else if (pending->peer.table)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (pending->table_generation
			&& (pending->table_generation != generation
				|| memcmp(&pending->table_reference, &reference, sizeof(reference))))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		committed = cluster_recovery_registry_debt_reference_valid_v1(reference.registry_reference,
																	 CATALOG_VERSION_NO);
		pending->table_reference = reference;
		pending->table_generation = generation;
	} else if (pending->table_generation
			   || cluster_control_native_files_serving_generation_v2(
				   pending->cut.control.incarnation, NULL) != 0)
		return CLUSTER_CONTROL_ROOT_MIXED_VERSION;
	result = serving_member_checkpoints(pending, root, scratch, token, committed ? &view : NULL);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (committed) {
		ClusterControlRootFileToken after;
		ClusterControlRelmapReferenceV2 current;

		result = read_selected_control_locked(storage_uuid, GetSystemIdentifier(), scratch, &view,
											  &after, &current, NULL);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (!file_token_equal(token, &after) || memcmp(&current, &reference, sizeof(current)))
			return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	}
	if (!serving_recovery_owner_current(&pending->cut))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
serving_open_before_current(const ServingPublication *p)
{
	if (p->peer.table)
		return cluster_control_native_files_open_before_current_v4(&p->peer.before,
			p->peer.previous.primary_sha256, p->peer.table, &p->cut.recovery_owner);
	return cluster_control_native_files_open_before_current_v4(&p->table_reference,
		p->selected.image_sha256, p->table_generation, &p->cut.recovery_owner);
}

static ClusterControlRootResult
serving_publish_locked(ServingPublication *pending)
{
	/* Scratch is in the caller's tick context, never retained across ticks. */
	ControlRootImage *base = palloc0(sizeof(*base));
	ControlRootImage *next = palloc0(sizeof(*next));
	ControlRootImage *observed = palloc0(sizeof(*observed));
	ClusterControlRootFileToken before, after;
	ServingCut now;
	uint8 storage_uuid[16];
	ClusterControlRootResult result;

	result = serving_cut_read(&pending->open, pending->descriptor, &pending->cut);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (!current_storage_uuid(storage_uuid)) {
		result = CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
		goto done;
	}
	result = serving_root_read(pending, storage_uuid, base, observed, &before);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (base->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN) {
		/* A managed OPEN needs a new immutable control registration. Wait
		 * for its owner just as a peer waits for the legacy coordinator. */
		if (cluster_node_id != 0
			|| (before.format_version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION
				&& !pending->cut.recovery_owner_valid)) {
			result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
			goto done;
		}
		if (base->header.file_txn_seq == UINT64_MAX) {
			result = CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
			goto done;
		}
	}
	result = serving_root_read(pending, storage_uuid, observed, next, &after);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (!file_token_equal(&before, &after)) {
		result = CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
		goto done;
	}
	result = serving_cut_read(&pending->open, pending->descriptor, &now);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto done;
	if (memcmp(&now, &pending->cut, sizeof(now)) != 0) {
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		goto done;
	}
	/* Both physical selections and member checkpoints match. A managed
	 * coordinator with BEFORE still installed can now ask its checkpointer
	 * to publish (or finish) OPEN. LMON never installs the bank here. */
	if (cluster_node_id == 0 && before.format_version == CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION
		&& (base->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN || pending->peer.table)) {
		pending->selected = before;
		pending->owner_wait = pending->cut.recovery_owner_valid && serving_open_before_current(pending);
		result = CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		goto done;
	}
	*next = *base;
	if (base->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN) {
		next->header.file_txn_seq++;
		next->header.published_at_usec = GetCurrentTimestamp();
		next->header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_OPEN;
		next->header.v2.formation_seq = pending->cut.formation;
		next->header.v2.serving[0] = pending->open.admitted_members_lo;
		result = cluster_control_root_v3_encode(next);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			goto done;
		if (!publish_updated_image(base, next)) {
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			goto done;
		}
		make_file_token(next, &pending->selected);
	} else {
		/* Every ROOT producer fsyncs its temporary file before rename. A
		 * visible OPEN may still be the residue of failed directory sync;
		 * coordinator and read-only members must finish that durability
		 * before readback. No bytes or generation are changed here. */
		if (!fsync_parent_global()) {
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			goto done;
		}
		pending->selected = before;
	}
	result = serving_root_read(pending, storage_uuid, observed, base, &after);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& (!file_token_equal(&pending->selected, &after)
			|| observed->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN))
		result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && pending->peer.table) {
		result = serving_cut_read(&pending->open, pending->descriptor, &now);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			if (!memcmp(&now, &pending->cut, sizeof(now))
				&& cluster_cf_held_is_clusterwide(ShareLock)) {
				PG_TRY();
				{
					peer_open_lent = &pending->peer;
					if (cluster_control_native_files_accept_peer_open_v4(peer_open_lent))
						result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
				}
				PG_FINALLY();
				{
					peer_open_lent = NULL;
				}
				PG_END_TRY();
			}
		}
	}
done:
	pfree(base);
	pfree(next);
	pfree(observed);
	return result;
}

static ClusterControlRootResult
serving_finish(const ClusterSemanticActivationRecord *open, const uint8 *descriptor,
			   ClusterControlRootFileToken *out, bool *owner_wait)
{
	ServingPublication *pending = &serving_publication;
	ServingCut now;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;

	cluster_cf_retirement_poll();
	if (!cluster_cf_release_completed(pending->mode, pending->cookie)) {
		if (cluster_cf_held_by(pending->mode, &serving_caller))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	} else if (memcmp(open, &pending->open, sizeof(*open)) == 0
			   && memcmp(descriptor, pending->descriptor, sizeof(pending->descriptor)) == 0) {
		result = pending->result;
		if (owner_wait && pending->owner_wait && result == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT) {
			*owner_wait = serving_cut_read(open, descriptor, &now) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& !memcmp(&now, &pending->cut, sizeof(now)) && serving_open_before_current(pending);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			result = serving_cut_read(open, descriptor, &now);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
				const ClusterControlRelmapReferenceV2 *reference =
					pending->table_generation ? &pending->table_reference : NULL;

				if (memcmp(&now, &pending->cut, sizeof(now)) == 0
					&& cluster_control_native_files_serving_generation_v2(now.control.incarnation,
																		 reference) == pending->table_generation)
					*out = pending->selected;
				else
					result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			}
		}
	}
	memset(pending, 0, sizeof(*pending));
	return result;
}

ClusterControlRootResult
cluster_control_root_serving_poll_owner_wait(const ClusterSemanticActivationRecord *open,
	const uint8 *root_descriptor, ClusterControlRootFileToken *out, bool *owner_wait)
{
	ServingPublication *pending = &serving_publication;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	MemoryContext caller = CurrentMemoryContext;
	MemoryContext context;
	LOCKMODE mode = cluster_node_id == 0 ? ExclusiveLock : ShareLock;

	if (owner_wait && (history_ranges_overlap(owner_wait, sizeof(*owner_wait), open, sizeof(*open))
		|| history_ranges_overlap(owner_wait, sizeof(*owner_wait), root_descriptor, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES)
		|| history_ranges_overlap(owner_wait, sizeof(*owner_wait), out, sizeof(*out))))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (owner_wait)
		*owner_wait = false;
	if (history_ranges_overlap(open, sizeof(*open), out, sizeof(*out))
		|| history_ranges_overlap(root_descriptor, CLUSTER_UNDO_ROOT_DESCRIPTOR_BYTES, out,
								  sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (open == NULL || root_descriptor == NULL || out == NULL || !cluster_shared_config
		|| !cluster_enabled || !cluster_controlfile_shared_authority || !enableFsync
		|| MyBackendType != B_LMON || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT
		|| open->admitted_members_hi != 0 || open->admitted_members_lo == 0
		|| (open->admitted_members_lo & ~UINT64_C(15)) != 0
		|| (open->admitted_members_lo & (UINT64_C(1) << cluster_node_id)) == 0
		|| (open->admitted_members_lo & 1) == 0 || open->coordinator_node != 0)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	context = AllocSetContextCreate(caller, "ROOT serving publication", ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(context);
	PG_TRY();
	{
		cluster_cf_retirement_poll();
		if (pending->pending)
			result = serving_finish(open, root_descriptor, out, owner_wait);
		else if (!cluster_cf_held(mode == ExclusiveLock ? ShareLock : ExclusiveLock)
				 && (!cluster_cf_held(mode)
					 || cluster_cf_acquire_pending_owned(mode, &serving_caller))
				 && cluster_cf_lock_poll_owned(mode, &serving_caller)) {
			pending->mode = mode;
			pending->cookie = cluster_cf_owner_cookie(mode);
			pending->open = *open;
			memcpy(pending->descriptor, root_descriptor, sizeof(pending->descriptor));
			pending->result = !cluster_cf_held_is_clusterwide(mode) || pending->cookie == 0
								  ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
								  : serving_publish_locked(pending);
			pending->pending = true;
			(void)cluster_cf_unlock_owned(mode, &serving_caller);
			result = serving_finish(open, root_descriptor, out, owner_wait);
		}
	}
	PG_CATCH();
	{
		MemoryContextSwitchTo(caller);
		MemoryContextDelete(context);
		cluster_control_root_v3_serving_cancel();
		PG_RE_THROW();
	}
	PG_END_TRY();
	MemoryContextSwitchTo(caller);
	MemoryContextDelete(context);
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_serving_poll(const ClusterSemanticActivationRecord *open,
									 const uint8 *root_descriptor, ClusterControlRootFileToken *out)
{
	return cluster_control_root_serving_poll_owner_wait(open, root_descriptor, out, NULL);
}

void
cluster_control_root_v3_serving_cancel(void)
{
	if (MyBackendType != B_LMON)
		return;
	memset(&serving_publication, 0, sizeof(serving_publication));
	if (cluster_cf_held_by(ShareLock, &serving_caller))
		(void)cluster_cf_unlock_owned(ShareLock, &serving_caller);
	if (cluster_cf_held_by(ExclusiveLock, &serving_caller))
		(void)cluster_cf_unlock_owned(ExclusiveLock, &serving_caller);
}

static ClusterControlRootResult
config_publish_cleanup(ConfigPublishWork *work, ClusterControlRootResult result)
{
	LOCKMODE mode = work->cf_mode;
	/* Release can consume caller cancellation while waiting for retirement.
	 * Retire private staging first, before that fallible wait loses the query
	 * context. No formal object or root can be removed by discard. */
	cluster_shared_config_free(&work->image);
	if (work->stage.state != 0) {
		ClusterControlRootResult cleanup
			= cluster_shared_config_discard(cluster_shared_data_dir, &work->stage);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cleanup;
	}
	work->cf_mode = NoLock;
	if (mode != NoLock && cluster_cf_held(mode))
		result = release_cf(mode, result);
	return result;
}

static ClusterControlRootResult
config_publish_work(ConfigPublishWork *work, const ClusterSharedConfigEntry *change,
					ClusterSharedConfigPolicyReport *report)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken observed;
	ClusterSharedConfigRef installed;
	uint8 uuid[16];

	work->cf_mode = ShareLock;
	/* An unsuccessful acquisition can still own a retiring request. Entry
	 * excludes pre-existing CF ownership, so cleanup owns exactly this debt. */
	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = config_publish_read(work, &work->base, &work->before, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	config_root_reference(&work->base, &work->ref);
	result = cluster_shared_config_read_locked(cluster_shared_data_dir, &work->ref, &work->image);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!pg_strong_random(uuid, sizeof(uuid)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	uuid[6] = (uuid[6] & 0x0f) | 0x40;
	uuid[8] = (uuid[8] & 0x3f) | 0x80;
	result = cluster_shared_config_prepare_change(cluster_shared_data_dir, work->image.bytes,
												  work->image.len, &work->ref, change, uuid,
												  &work->stage, &work->changed, report);
	cluster_shared_config_free(&work->image);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = runtime_v2_owner_check(work->epoch, work->incarnation, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->cf_mode = ExclusiveLock;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = config_publish_read(work, &work->next, &observed, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!file_token_equal(&work->before, &observed))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	/* This exact owner and ROOT are qualified while CF-X remains held.
	 * A later refresh overlap may not restart a durable publication. */
	work->admitted = true;
	if (!work->changed) {
		work->after = observed;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	if (work->next.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	result = cluster_shared_config_install(cluster_shared_data_dir, &work->stage);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_shared_config_read_locked(cluster_shared_data_dir, &work->stage.ref,
											   &work->image);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	cluster_shared_config_free(&work->image);
	work->next.header.v2.config_generation = work->stage.ref.identity.generation;
	memcpy(work->next.header.v2.config_sha256, work->stage.ref.sha256, 32);
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	result = encode_extended_image(&work->next, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = runtime_v2_owner_check(work->epoch, work->incarnation, work->admitted);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	/* Post-read, never rollback. A failed write or caller cancellation can
	 * leave the new root durable; its application no longer belongs to SQL. */
	result = config_publish_read(work, &work->base, &work->after, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	config_root_reference(&work->base, &installed);
	if (memcmp(&installed, &work->stage.ref, sizeof(installed)) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	work->ref = installed;
	result = cluster_cf_control_projection_write_locked(&work->thread);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = runtime_v2_owner_check(work->epoch, work->incarnation, work->admitted);
	return result;
}

ClusterControlRootResult
cluster_control_root_config_change(const ClusterSharedConfigEntry *change,
								   ClusterSharedConfigPublication *out,
								   ClusterSharedConfigPolicyReport *report)
{
	ConfigPublishWork *work;
	ClusterControlRootResult result;
	uint8 uuid[16];
	uint64 epoch, incarnation;

	if (history_ranges_overlap(change, sizeof(*change), out, sizeof(*out))
		|| history_ranges_overlap(change, sizeof(*change), report, sizeof(*report))
		|| history_ranges_overlap(out, sizeof(*out), report, sizeof(*report)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (report != NULL)
		memset(report, 0, sizeof(*report));
	if (change == NULL || out == NULL || report == NULL || change->name == NULL
		|| MyBackendType != B_BACKEND || !enableFsync || !cluster_shared_config || !cluster_enabled
		|| !cluster_controlfile_shared_authority)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	result = runtime_v2_owner_check(epoch, incarnation, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!current_storage_uuid(uuid))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->epoch = epoch;
	work->incarnation = incarnation;
	memcpy(work->storage_uuid, uuid, sizeof(uuid));
	PG_TRY();
	{
		result = config_publish_work(work, change, report);
		result = config_publish_cleanup(work, result);
	}
	PG_CATCH();
	{
		(void)config_publish_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		out->ref = work->ref;
		out->root = work->after;
		out->changed = work->changed;
	}
	pfree(work);
	return result;
}

typedef enum CheckpointV2Purpose {
	CHECKPOINT_V2_ONLINE,
	CHECKPOINT_V3_RECOVERY_ONLINE,
	CHECKPOINT_V2_SHUTDOWN_EVIDENCE,
	CHECKPOINT_V3_RECOVERED_EVIDENCE
} CheckpointV2Purpose;

typedef struct CheckpointV2Work {
	bool serving_admitted;
	CheckpointV2Purpose purpose;
	uint16 format_version;
	uint8 native_window[160];
	/* Borrowed from the checkpointer; this work never ends the caller's scope. */
	const struct ClusterRecoveryCheckpointScopeV1 *recovery_scope;
	ClusterWalWriterToken recovery_writer;
	ControlRootImage base;
	ControlRootImage next;
	ClusterWalHistoryImage *close_history;
	ClusterWalHistoryImage *checkpoint_history;
	ClusterWalHistoryImage *checkpoint_history_check;
	ClusterWalHistoryStage checkpoint_history_stage;
	ClusterWalStartupObservation terminal_obligations;
	bool checkpoint_history_changed;
	ControlFileData old_view;
	ControlFileData new_view;
	ClusterControlRootReadToken thread_token;
	ClusterControlRootFileToken before, after;
	ClusterRecoveryAnchorStageV2 stage;
	ClusterWalRootPublishGuard *walr;
	LOCKMODE cf_mode;
	/* PGRAC: exact generation WAL readback, released on all return/ERROR paths. */
	int wal_dirs[3];
	/* A native checkpoint fits within two pages, hence at most two segments. */
	int wal_segments[2];
	XLogSegNo wal_segment_numbers[2];
	XLogReaderState *wal_reader;
	uint16 wal_thread;
	TimeLineID wal_tli;
	ClusterControlRootResult wal_read_result;
	ClusterWalSourceRef source_ref;
	uint32 checkpoint_crc;
	/* Original physical responsibility, independent of the selected native redo. */
	XLogRecPtr retained_lower;
	/* PGRAC: the retained prefix is read once, outside CF.  Later cuts of the
	 * same input prove its namespace identity instead of re-reading it. */
	ClusterWalPrefixIdentity *prefix_identity;
	ClusterWalSourceRef prefix_source;
	XLogRecPtr prefix_lower, prefix_end, prefix_checkpoint;
	uint32 prefix_crc;
} CheckpointV2Work;

static bool
checkpoint_wal_owned(const struct stat *st, bool directory)
{
	return (directory ? S_ISDIR(st->st_mode) : S_ISREG(st->st_mode) && st->st_nlink == 1)
		   && st->st_uid == geteuid() && (st->st_mode & (S_IWGRP | S_IWOTH)) == 0;
}

/* Keep each segment pinned across all decoder callbacks and publication. In
 * particular, a verified long header and its short pages must not come from
 * different inodes after a pathname replacement. Work cleanup owns every fd,
 * including on ERROR. Missing segments are a refusal, never natural EOF. */
static int
checkpoint_v2_wal_page(XLogReaderState *reader, XLogRecPtr pageptr, int required,
					   XLogRecPtr recordptr pg_attribute_unused(), char *page)
{
	CheckpointV2Work *work = reader->private_data;
	XLogSegNo segno;
	char filename[MAXFNAMELEN];
	struct stat st;
	int fd = -1;
	size_t used = 0;
	XLogPageHeader header;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_IO_ERROR;

	if (required < 0 || required > XLOG_BLCKSZ || pageptr % XLOG_BLCKSZ != 0)
		return XLREAD_FAIL;
	XLByteToSeg(pageptr, segno, reader->segcxt.ws_segsize);
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i) {
		if (work->wal_segments[i] >= 0) {
			if (work->wal_segment_numbers[i] == segno) {
				fd = work->wal_segments[i];
				break;
			}
			continue;
		}
		XLogFileName(filename, work->wal_tli, segno, reader->segcxt.ws_segsize);
		fd = openat(work->wal_dirs[2], filename,
					O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK | PG_BINARY);
		if (fd < 0) {
			work->wal_read_result = errno == ENOENT ? CLUSTER_CONTROL_ROOT_ABSENT : result;
			return XLREAD_FAIL;
		}
		work->wal_segments[i] = fd;
		work->wal_segment_numbers[i] = segno;
		break;
	}
	if (fd < 0) {
		work->wal_read_result = CLUSTER_CONTROL_ROOT_BAD_SIZE;
		return XLREAD_FAIL;
	}
	if (fstat(fd, &st) != 0 || !checkpoint_wal_owned(&st, false))
		goto done;
	if (st.st_size != reader->segcxt.ws_segsize) {
		result = CLUSTER_CONTROL_ROOT_BAD_SIZE;
		goto done;
	}
	while (used < XLOG_BLCKSZ) {
		ssize_t count = pread(fd, page + used, XLOG_BLCKSZ - used,
							  XLogSegmentOffset(pageptr, reader->segcxt.ws_segsize) + used);
		if (count < 0 && errno == EINTR)
			continue;
		if (count <= 0)
			goto done;
		used += count;
	}
	header = (XLogPageHeader)page;
	if (header->xlp_thread_id != work->wal_thread || header->xlp_tli != work->wal_tli) {
		result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		goto done;
	}
	result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
done:
	work->wal_read_result = result;
	return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? XLOG_BLCKSZ : XLREAD_FAIL;
}

static bool
checkpoint_wal_matches(const CheckPoint *actual, const CheckPoint *expected)
{
#define CHECK_FIELD(field)                                                                         \
	if (actual->field != expected->field)                                                          \
	return false
	CHECK_FIELD(redo);
	CHECK_FIELD(ThisTimeLineID);
	CHECK_FIELD(PrevTimeLineID);
	CHECK_FIELD(fullPageWrites);
	if (!FullTransactionIdEquals(actual->nextXid, expected->nextXid))
		return false;
	CHECK_FIELD(nextOid);
	CHECK_FIELD(nextMulti);
	CHECK_FIELD(nextMultiOffset);
	CHECK_FIELD(oldestXid);
	CHECK_FIELD(oldestXidDB);
	CHECK_FIELD(oldestMulti);
	CHECK_FIELD(oldestMultiDB);
	CHECK_FIELD(time);
	CHECK_FIELD(oldestCommitTsXid);
	CHECK_FIELD(newestCommitTsXid);
	CHECK_FIELD(oldestActiveXid);
#undef CHECK_FIELD
	return true;
}

static bool
checkpoint_v2_wal_paths_current(const CheckpointV2Work *work,
								const ClusterControlRootIdentity *self)
{
	char thread[32], generation[48];
	const char *parts[] = { thread, generation };
	struct stat current, pinned;

	snprintf(thread, sizeof(thread), "thread_%u", self->origin_thread_id);
	snprintf(generation, sizeof(generation), "generation_" UINT64_FORMAT,
			 self->origin_owner_incarnation);
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i) {
		if (work->wal_dirs[i] < 0 || fstat(work->wal_dirs[i], &pinned) != 0
			|| (i == 0
					? lstat(cluster_wal_threads_dir, &current)
					: fstatat(work->wal_dirs[i - 1], parts[i - 1], &current, AT_SYMLINK_NOFOLLOW))
				   != 0
			|| !checkpoint_wal_owned(&current, true) || !checkpoint_wal_owned(&pinned, true)
			|| current.st_dev != pinned.st_dev || current.st_ino != pinned.st_ino)
			return false;
	}
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i) {
		char filename[MAXFNAMELEN];

		if (work->wal_segments[i] < 0)
			continue;
		XLogFileName(filename, work->wal_tli, work->wal_segment_numbers[i],
					 work->wal_reader->segcxt.ws_segsize);
		if (fstat(work->wal_segments[i], &pinned) != 0
			|| fstatat(work->wal_dirs[2], filename, &current, AT_SYMLINK_NOFOLLOW) != 0
			|| !checkpoint_wal_owned(&current, false) || !checkpoint_wal_owned(&pinned, false)
			|| current.st_dev != pinned.st_dev || current.st_ino != pinned.st_ino
			|| pinned.st_size != work->wal_reader->segcxt.ws_segsize
			|| current.st_size != pinned.st_size)
			return false;
	}
	return true;
}

static ClusterControlRootResult
checkpoint_v2_wal_verify(CheckpointV2Work *work, const ClusterControlRootIdentity *self,
						 const ControlFileData *control, XLogRecPtr end)
{
	const int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
	char thread[32], generation[48];
	const char *parts[] = { thread, generation };
	struct stat st;
	XLogRecord *record;
	CheckPoint checkpoint;
	char *error = NULL;

	if (cluster_wal_threads_dir == NULL || cluster_wal_threads_dir[0] == '\0'
		|| !IsValidWalSegSize(wal_segment_size))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (work->wal_reader != NULL) {
		if (!checkpoint_v2_wal_paths_current(work, self))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		/* Drop all cached decoder pages while retaining the pinned files. */
		XLogReaderFree(work->wal_reader);
		work->wal_reader = NULL;
	} else {
		snprintf(thread, sizeof(thread), "thread_%u", self->origin_thread_id);
		snprintf(generation, sizeof(generation), "generation_" UINT64_FORMAT,
				 self->origin_owner_incarnation);
		work->wal_dirs[0] = open(cluster_wal_threads_dir, flags);
		if (work->wal_dirs[0] < 0 || fstat(work->wal_dirs[0], &st) != 0
			|| !checkpoint_wal_owned(&st, true))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		for (size_t i = 0; i < lengthof(parts); ++i) {
			work->wal_dirs[i + 1] = openat(work->wal_dirs[i], parts[i], flags);
			if (work->wal_dirs[i + 1] < 0 || fstat(work->wal_dirs[i + 1], &st) != 0
				|| !checkpoint_wal_owned(&st, true))
				return CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
	}
	work->wal_thread = self->origin_thread_id;
	work->wal_tli = control->checkPointCopy.ThisTimeLineID;
	work->wal_read_result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	work->wal_reader = XLogReaderAllocate(wal_segment_size, NULL,
										  XL_ROUTINE(.page_read = checkpoint_v2_wal_page), work);
	if (work->wal_reader == NULL)
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	work->wal_reader->system_identifier = self->system_identifier;
	work->wal_reader->cluster_expected_thread_id = self->origin_thread_id;
	work->wal_reader->seg.ws_tli = work->wal_tli;
	XLogBeginRead(work->wal_reader, control->checkPoint);
	record = XLogReadRecord(work->wal_reader, &error);
	if (work->wal_read_result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return work->wal_read_result;
	if (record == NULL || work->wal_reader->ReadRecPtr != control->checkPoint
		|| (work->purpose == CHECKPOINT_V3_RECOVERED_EVIDENCE
				? work->wal_reader->EndRecPtr > end : work->wal_reader->EndRecPtr != end)
		|| record->xl_rmid != RM_XLOG_ID
		|| (work->purpose == CHECKPOINT_V3_RECOVERED_EVIDENCE
				? ((record->xl_info & ~XLR_INFO_MASK) != XLOG_CHECKPOINT_SHUTDOWN
				   && (record->xl_info & ~XLR_INFO_MASK) != XLOG_CHECKPOINT_ONLINE)
				: (record->xl_info & ~XLR_INFO_MASK)
					  != (work->purpose == CHECKPOINT_V2_SHUTDOWN_EVIDENCE
							  ? XLOG_CHECKPOINT_SHUTDOWN : XLOG_CHECKPOINT_ONLINE))
		|| XLogRecGetDataLen(work->wal_reader) != sizeof(CheckPoint)
		|| XLogRecHasAnyBlockRefs(work->wal_reader))
		return CLUSTER_CONTROL_ROOT_BAD_RECORD_CRC;
	memcpy(&checkpoint, XLogRecGetData(work->wal_reader), sizeof(checkpoint));
	work->checkpoint_crc = record->xl_crc;
	return checkpoint_wal_matches(&checkpoint, &control->checkPointCopy)
			   ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
			   : CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
}

/* Re-read native input at each publication cut. Live checkpoint callers also
 * revalidate their native flush frontier and writer owner. A shutdown input
 * must end at this exact record; later complete WAL invalidates a clean cut.
 * Neither a readable record nor a claim alone grants durability or ownership.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
checkpoint_v2_input_observe(CheckpointV2Work *work, const ControlFileData *control, XLogRecPtr end,
							uint32 crc)
{
	ClusterWalThreadClaimV2 claim;
	ClusterWalTailObservation tail;
	bool scanned
		= work->prefix_identity != NULL && work->prefix_lower == work->retained_lower
		  && work->prefix_end == end && work->prefix_checkpoint == control->checkPoint
		  && work->prefix_crc == crc
		  && memcmp(&work->prefix_source, &work->source_ref, sizeof(work->source_ref)) == 0;
	ClusterControlRootResult result
		= cluster_wal_claim_v2_read(cluster_wal_threads_dir, &work->source_ref.claim, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* PGRAC: the retained history before the checkpoint record is immutable
	 * and held by WALR.  Validate it once per publication; every later cut
	 * stats the same files and rereads only the checkpoint (and, at shutdown,
	 * the absence of a later record), never the whole history inside CF-X. */
	if (work->retained_lower != InvalidXLogRecPtr && !scanned) {
		cluster_wal_prefix_identity_free(&work->prefix_identity);
		result = work->purpose == CHECKPOINT_V2_SHUTDOWN_EVIDENCE
					 ? cluster_wal_tail_observe_checkpoint_identity(
						   cluster_wal_threads_dir, &work->source_ref, wal_segment_size,
						   work->retained_lower, end, control->checkPoint, crc, &tail,
						   &work->prefix_identity)
					 : cluster_wal_checkpoint_prefix_observe_identity(
						   cluster_wal_threads_dir, &work->source_ref, wal_segment_size,
						   work->retained_lower, end, control->checkPoint, crc, &tail,
						   &work->prefix_identity);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->prefix_source = work->source_ref;
		work->prefix_lower = work->retained_lower;
		work->prefix_end = end;
		work->prefix_checkpoint = control->checkPoint;
		work->prefix_crc = crc;
	} else if (work->retained_lower != InvalidXLogRecPtr) {
		result = cluster_wal_prefix_identity_recheck(cluster_wal_threads_dir, &work->source_ref,
													 work->prefix_identity);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (work->purpose == CHECKPOINT_V2_SHUTDOWN_EVIDENCE) {
		if (work->retained_lower == InvalidXLogRecPtr || scanned)
			result = cluster_wal_tail_observe_checkpoint(cluster_wal_threads_dir, &work->source_ref,
														 wal_segment_size, control->checkPoint, end,
														 control->checkPoint, crc, &tail);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		return tail.complete_end == end && tail.last_record_start == control->checkPoint
					   && tail.last_record_crc == crc
				   ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
				   : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	result = checkpoint_v2_wal_verify(work, &work->source_ref.claim.identity, control, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return work->checkpoint_crc == crc ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
									   : CLUSTER_CONTROL_ROOT_BAD_RECORD_CRC;
}

/* PGRAC: cleanup uncertainty must not become another publication attempt.
 * Preserve the first hard result and report every later failed action.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
checkpoint_cleanup_result_merge(ClusterControlRootResult primary, ClusterControlRootResult cleanup,
								const char *action)
{
	ClusterControlRootResult hard = cleanup;

	if (cleanup == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return primary;
	if (cleanup == CLUSTER_CONTROL_ROOT_CAS_CONFLICT
		|| cleanup == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE
		|| cleanup == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
		|| cleanup == CLUSTER_CONTROL_ROOT_ADMISSION_PENDING)
		hard = CLUSTER_CONTROL_ROOT_IO_ERROR;
	ereport(LOG,
			(errmsg("checkpoint cleanup could not confirm resource release"),
			 errdetail("PGRAC_FAMILY=CHECKPOINT_CLEANUP action=%s primary=%d result=%d hard=%d",
					   action, (int)primary, (int)cleanup, (int)hard)));
	if (primary == CLUSTER_CONTROL_ROOT_OK_PRIMARY || primary == CLUSTER_CONTROL_ROOT_CAS_CONFLICT
		|| primary == CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE
		|| primary == CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
		|| primary == CLUSTER_CONTROL_ROOT_ADMISSION_PENDING)
		return hard;
	return primary;
}

static ClusterControlRootResult
checkpoint_v2_cleanup(CheckpointV2Work *work, ClusterControlRootResult result)
{
	if (work->close_history != NULL) {
		ClusterWalHistoryImage *history = work->close_history;
		work->close_history = NULL;
		pfree(history);
	}
	if (work->checkpoint_history != NULL) {
		ClusterWalHistoryImage *history = work->checkpoint_history;
		work->checkpoint_history = NULL;
		pfree(history);
	}
	if (work->checkpoint_history_check != NULL) {
		ClusterWalHistoryImage *history = work->checkpoint_history_check;
		work->checkpoint_history_check = NULL;
		pfree(history);
	}
	cluster_wal_prefix_identity_free(&work->prefix_identity);
	if (work->wal_reader != NULL) {
		XLogReaderState *reader = work->wal_reader;
		work->wal_reader = NULL;
		XLogReaderFree(reader);
	}
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i) {
		int fd = work->wal_segments[i];
		work->wal_segments[i] = -1;
		if (fd >= 0 && close(fd) != 0)
			result = checkpoint_cleanup_result_merge(result, CLUSTER_CONTROL_ROOT_IO_ERROR,
													 "close_wal_segment");
	}
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i) {
		int fd = work->wal_dirs[i];
		work->wal_dirs[i] = -1;
		if (fd >= 0 && close(fd) != 0)
			result = checkpoint_cleanup_result_merge(result, CLUSTER_CONTROL_ROOT_IO_ERROR,
													 "close_wal_directory");
	}
	if (work->cf_mode != NoLock) {
		LOCKMODE mode = work->cf_mode;
		uint64 cookie = cluster_cf_owner_cookie(mode);
		ClusterControlRootResult released;

		work->cf_mode = NoLock;
		released = release_cf(mode, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
		if (released != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			ereport(LOG, (errmsg("checkpoint control-file release remains unconfirmed"),
						  errdetail("PGRAC_FAMILY=CHECKPOINT_CLEANUP action=release_cf mode=%d "
									"caller_cookie=" UINT64_FORMAT,
									(int)mode, cookie)));
		result = checkpoint_cleanup_result_merge(result, released, "release_cf");
	}
	if (work->walr != NULL) {
		ClusterWalRootPublishGuard *guard = work->walr;
		work->walr = NULL;
		/* The retention owner keeps an unconfirmed guard in stable storage. */
		if (cluster_wal_retention_root_publish_end(&guard) != CLUSTER_WALR_RELEASE_CONFIRMED)
			result = checkpoint_cleanup_result_merge(result, CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN,
													 "release_walr");
	}
	/* Discard only the operation's own temporary entry, never a formal object.
	 * This is also safe after root publication or ERROR during CF acquisition. */
	if (work->checkpoint_history_stage.owner_pid != 0) {
		ClusterWalHistoryStage stage = work->checkpoint_history_stage;
		memset(&work->checkpoint_history_stage, 0, sizeof(work->checkpoint_history_stage));
		result = checkpoint_cleanup_result_merge(result, cluster_wal_history_discard(&stage),
												 "discard_checkpoint_history");
	}
	if (work->stage.owner_pid != 0) {
		ClusterRecoveryAnchorStageV2 stage = work->stage;
		memset(&work->stage, 0, sizeof(work->stage));
		result = checkpoint_cleanup_result_merge(result, cluster_recovery_anchor_v2_discard(&stage),
												 "discard_recovery_anchor");
	}
	return result;
}

/* PGRAC: a clean restart reserves the complete declared roster in one CAS.
 * Prior-exit evidence is collected by existing LMON, not supplied as a boolean
 * by the caller. The old generations stay current and immutable; this grants
 * neither native mutation nor ordinary serving. Author: SqlRush <sqlrush@gmail.com> */
typedef struct ReserveCleanWork {
	ControlRootImage base, next;
	CheckpointV2Work scan;
	ClusterFormationSnapshotV1 formation;
	ClusterStartupExitCut cut;
	ClusterWalStartupImage operations[CLUSTER_MAX_NODES];
	ClusterWalStartupStage stages[CLUSTER_MAX_NODES];
	uint8 evidence[32];
	LOCKMODE cf_mode;
	/* Recovered reservations hold every old generation through the one CAS.
	 * Their actual checkpoint need not be the physical retained lower bound. */
	bool recovered;
	uint64 recovered_claim_owner;
	ControlFileData recovered_control[CLUSTER_MAX_NODES];
	XLogRecPtr recovered_checkpoint_end[CLUSTER_MAX_NODES];
	ClusterWalSourceRef recovered_source[CLUSTER_MAX_NODES];
	ClusterControlRootReadToken recovered_token[CLUSTER_MAX_NODES];
	ClusterControlRootReadToken recovered_roots[CLUSTER_MAX_NODES];
	ClusterWalRootPublishGuard *recovered_walr;
	ClusterWalPrefixIdentity *recovered_prefix[CLUSTER_MAX_NODES];
} ReserveCleanWork;

/* A mixed CLOSED/COMPLETE cohort still belongs to its original recoverer.
 * The lowest clean-start member cannot stand in for that live creator.
 * Capture the incarnation once per transition; reacquisition cannot rebind
 * an in-flight scan, staging operation or publication to a different claim.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
startup_recovery_claim_current(uint64 owner)
{
	return cluster_recovery_merge_claim_owner_current_nowait_v1(owner)
		&& cluster_recovery_merge_claim_owner_v1() == owner;
}

static bool
startup_has_recovered_input(const ControlRootImage *root)
{
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node)
		if ((root->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) != 0
			&& root->records[node].lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
			return true;
	return false;
}

/* INSTALL may move the last current COMPLETE into immutable history while
 * another origin still has its original CLEAN pending. That peer remains
 * dependent on this recovery episode. Older retained COMPLETE generations
 * from before its selected predecessor ROOT do not classify a new episode.
 * This readonly dependency test grants no replay, writer or serving right.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
startup_recovery_dependency_locked(const ControlRootImage *root,
								  const ClusterWalStartupImage *selected, bool *recovered)
{
	ClusterWalHistoryImage *history;
	ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;

	*recovered = false;
	if (selected->input_kind == CLUSTER_WAL_STARTUP_RECOVERED || startup_has_recovered_input(root)) {
		*recovered = true;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	if (selected->input_kind != CLUSTER_WAL_STARTUP_CLEAN)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	history = palloc(sizeof(*history));
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		const ClusterControlRootSnapshot *current = &root->records[node];

		if ((root->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) == 0
			|| root->startup[node].generation != 0
			|| current->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| root->refs[node].history_generation <= selected->predecessor_file_sequence)
			continue;
		result = cluster_wal_history_read_locked(root, node, history);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			break;
		for (uint32 i = 0; i < history->count; i++) {
			const ClusterControlRootSnapshot *old = &history->records[i].snapshot;

			if (old->identity.root_lineage_seq < current->identity.root_lineage_seq
				&& current->identity.root_lineage_seq - old->identity.root_lineage_seq == 1
				&& old->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE)
				*recovered = true;
		}
	}
	pfree(history);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*recovered = false;
	return result;
}

static bool
startup_owner_for_input(uint64 system_identifier, uint64 epoch, uint64 incarnation,
						const uint64 required[2], uint32 kind)
{
	ClusterFenceAuthorityProof authority;

	if (MyBackendType != B_STARTUP || ShutdownRequestPending || !enableFsync || !cluster_enabled
		|| !cluster_shared_config || !cluster_controlfile_shared_authority || system_identifier == 0
		|| GetSystemIdentifier() != system_identifier || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || epoch == 0 || incarnation == 0
		|| cluster_qvotec_get_self_incarnation() != incarnation
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(cluster_node_id) != incarnation
		|| !cluster_qvotec_in_quorum() || cluster_reconfig_has_pending_prebump_stage()
		|| (kind != CLUSTER_WAL_STARTUP_CLEAN && kind != CLUSTER_WAL_STARTUP_INITIALIZED
			&& kind != CLUSTER_WAL_STARTUP_RECOVERED)
		|| !cluster_write_fence_enforcing() || !cluster_write_fence_allowed()
		|| cluster_epoch_get_current() != epoch
		|| cluster_write_fence_read_durable_authority(&authority) != CLUSTER_FENCE_AUTHORITY_OK
		|| authority.marker.fence_epoch != epoch)
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node)
		if ((required[node / 64] & (UINT64_C(1) << (node % 64))) != 0
			&& cluster_fence_marker_node_is_fenced(authority.marker.fenced_dead_bitmap, node))
			return false;
	return cluster_epoch_get_current() == epoch && cluster_write_fence_allowed();
}

static bool
startup_owner_current(uint64 system_identifier, uint64 epoch, uint64 incarnation,
					  const uint64 required[2])
{
	return startup_owner_for_input(system_identifier, epoch, incarnation, required,
								   CLUSTER_WAL_STARTUP_CLEAN);
}

/* CLEAN proves collective exit; kind4 proves no previous admitted writer.
 * RECOVERED additionally requires the complete cache-recovery cut below.
 * Every input still requires the complete current formation and durable fence. */
static bool
startup_complete_formation(const ControlRootImage *root,
						   const ClusterFormationSnapshotV1 *formation, bool seed, uint32 kind)
{
	/* Native writer installation precedes self_join_admitted. The accepted
	 * formation, not the later serving gate, authorizes this startup work. */
	if (formation->self_join_admitted > 1 || formation->self_join_failed
		|| formation->startup_formation_generation == 0
		|| (!seed && root->header.v2.formation_seq != formation->startup_formation_generation)
		|| formation->local_epoch == 0 || formation->local_epoch != cluster_epoch_get_current()
		|| formation->prebump_sync_active != 0
		|| !bytes_are_zero(formation->reserved, sizeof(formation->reserved))
		|| !bytes_are_zero(formation->pending_join_bitmap, sizeof(formation->pending_join_bitmap))
		|| !bytes_are_zero(formation->excluded_bitmap, sizeof(formation->excluded_bitmap))
		|| !bytes_are_zero(formation->clean_departed_bitmap,
						   sizeof(formation->clean_departed_bitmap))
		|| !bytes_are_zero(formation->removed_bitmap, sizeof(formation->removed_bitmap)))
		return false;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		bool required = (root->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) != 0;
		if (required != (formation->membership.membership_state[node] == CLUSTER_MEMBER_MEMBER))
			return false;
		if (required
			&& (formation->membership.last_admitted_incarnation[node] == 0
				|| (seed
					&& formation->membership.last_admitted_incarnation[node]
						   == root->records[node].identity.origin_owner_incarnation)))
			return false;
	}
	/* RECOVERED namespace creation precedes native INSTALL. Its original
	 * COMPLETE/CLOSED inputs and current formation/fence authorize this work;
	 * the later checkpoint-owner publication belongs to service handoff. */
	return startup_owner_for_input(root->header.system_identifier, formation->local_epoch,
								   cluster_qvotec_get_self_incarnation(),
								   root->header.v2.configured, kind);
}

static bool
startup_operation_owner(const ControlRootImage *root, const ClusterWalStartupImage *op)
{
	ClusterFormationSnapshotV1 formation;

	if (root == NULL || op == NULL
		|| (op->input_kind == CLUSTER_WAL_STARTUP_RECOVERED
			&& (!cluster_reconfig_capture_formation_snapshot_v1(
						 op->claim.identity.origin_thread_id, &formation)
				|| formation.local_epoch != op->formation_epoch)))
		return false;
	return startup_owner_for_input(op->claim.identity.system_identifier, op->formation_epoch,
								   op->claim.identity.origin_owner_incarnation,
								   root->header.v2.configured, op->input_kind);
}

static bool
reserve_clean_owner_current(const ClusterStartupExitCut *cut)
{
	return cut->key.coordinator == (uint32)cluster_node_id
		   && startup_owner_current(cut->key.system_identifier, cut->key.epoch,
									cut->key.coordinator_incarnation, cut->required);
}

/* CF is held only for selection/reselection, never while decoding WAL. Full
 * formation equality includes the event identity, not just its MEMBER set. */
static ClusterControlRootResult
reserve_clean_reobserve(ReserveCleanWork *work, const ClusterStartupExitCut *expected, bool first)
{
	ClusterFormationSnapshotV1 formation;
	ClusterStartupExitCut cut;
	ClusterControlRootFileToken token;
	ControlFileData common;
	uint8 digest[32];
	ClusterControlRootResult result;

	if (!reserve_clean_owner_current(expected)
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result
		= read_control_version(expected->key.storage_uuid, expected->key.system_identifier,
							   &work->scan.base, &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!startup_complete_formation(&work->scan.base, &formation, true, CLUSTER_WAL_STARTUP_CLEAN))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = cluster_control_root_v3_clean_exit_cut(
		work->scan.base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES, expected->key.storage_uuid,
		expected->key.system_identifier, &formation, &cut);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&cut, expected, sizeof(cut)) != 0
		|| (!first
			&& (memcmp(&formation, &work->formation, sizeof(formation)) != 0
				|| memcmp(work->scan.base.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES)
					   != 0)))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (cluster_startup_exit_request(&cut, digest) != CLUSTER_STARTUP_EXIT_READY)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (bytes_are_zero(digest, sizeof(digest)))
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	if (!first && memcmp(digest, work->evidence, sizeof(digest)) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (first) {
		work->base = work->scan.base;
		work->formation = formation;
		work->cut = cut;
		memcpy(work->evidence, digest, sizeof(digest));
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
reserve_clean_input_locked(ReserveCleanWork *work, unsigned node)
{
	CheckpointV2Work *scan = &work->scan;
	const ClusterControlRootSnapshot *record = &work->base.records[node];
	ClusterControlRootResult result
		= read_thread_input(&record->identity, &scan->base, &scan->old_view, &scan->before,
							CONTROL_ROOT_HEADER_VERSION_V3, true);

	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(scan->base.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (scan->old_view.state != DB_SHUTDOWNED || record->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| record->checkpoint_lower_lsn > scan->old_view.checkPoint
		|| scan->old_view.checkPointCopy.redo != scan->old_view.checkPoint
		|| record->tail_last_record_lsn != scan->old_view.checkPoint
		|| record->tail_last_record_crc32c != record->checkpoint_record_crc32c
		|| record->validated_tail_lsn_exclusive <= record->tail_last_record_lsn
		|| (record->root_flags
			& (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
			   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID))
			   != (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	memset(&scan->source_ref, 0, sizeof(scan->source_ref));
	scan->source_ref.claim.identity = record->identity;
	scan->source_ref.claim.database_incarnation = work->base.header.v2.database_incarnation;
	scan->source_ref.claim.max_config_generation = work->base.header.v2.config_generation;
	memcpy(scan->source_ref.claim.claim_sha256, work->base.refs[node].claim_sha256, 32);
	scan->source_ref.timeline = record->checkpoint_tli;
	scan->retained_lower = record->checkpoint_lower_lsn;
	result
		= checkpoint_v2_input_observe(scan, &scan->old_view, record->validated_tail_lsn_exclusive,
									  record->checkpoint_record_crc32c);
	return result;
}

static ClusterControlRootResult
reserve_clean_operation(ReserveCleanWork *work, unsigned node)
{
	ClusterWalStartupImage *op = &work->operations[node];
	const ClusterControlRootSnapshot *record = &work->base.records[node];
	uint8 claim[CLUSTER_WAL_CLAIM_V2_BYTES];
	uint64 remainder;
	ClusterControlRootResult result;

	if (record->identity.root_lineage_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	op->phase = CLUSTER_WAL_STARTUP_RESERVED;
	op->input_kind = work->recovered
						 && record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
					 ? CLUSTER_WAL_STARTUP_RECOVERED : CLUSTER_WAL_STARTUP_CLEAN;
	if (!pg_strong_random(op->operation_uuid, sizeof(op->operation_uuid))
		|| bytes_are_zero(op->operation_uuid, sizeof(op->operation_uuid)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	op->database_incarnation = work->base.header.v2.database_incarnation;
	op->config_generation = work->base.header.v2.config_generation;
	op->formation_epoch = work->cut.key.epoch;
	op->predecessor_file_sequence = work->base.header.file_txn_seq;
	memcpy(op->predecessor_file_sha256, work->cut.key.root_sha256, 32);
	op->generation = work->base.header.file_txn_seq + 1;
	op->timeline = op->input_timeline = record->checkpoint_tli;
	op->segment_size = wal_segment_size;
	memcpy(op->predecessor_evidence_sha256, work->evidence, 32);
	op->input_record_start = record->tail_last_record_lsn;
	op->sealed_input_end = op->input_record_end = record->validated_tail_lsn_exclusive;
	op->input_record_crc = record->tail_last_record_crc32c;
	if (work->recovered) {
		op->input_record_start = work->recovered_control[node].checkPoint;
		op->input_record_end = work->recovered_checkpoint_end[node];
		op->input_record_crc = record->checkpoint_record_crc32c;
	}
	op->first_segment_lsn = op->sealed_input_end;
	remainder = op->first_segment_lsn % op->segment_size;
	if (remainder != 0) {
		if (op->first_segment_lsn > UINT64_MAX - (op->segment_size - remainder))
			return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
		op->first_segment_lsn += op->segment_size - remainder;
	}
	op->predecessor.snapshot = *record;
	op->predecessor.refs = work->base.refs[node];
	op->predecessor.publisher_incarnation = work->base.publisher_incarnation[node];
	op->predecessor.publisher_node = work->base.publisher_node[node];
	op->predecessor.record_crc32c = work->base.record_crc32c[node];
	op->claim.identity = record->identity;
	op->claim.identity.origin_owner_incarnation = work->cut.observer[node];
	op->claim.identity.root_lineage_seq++;
	op->claim.identity.thread_claim_created_at = GetCurrentTimestamp();
	op->claim.identity.thread_claim_crc32c = 0;
	op->claim.database_incarnation = op->database_incarnation;
	op->claim.config_generation = op->config_generation;
	op->claim.claim_generation = op->generation;
	result = cluster_wal_claim_v2_encode(&op->claim, claim);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		op->claim.identity.thread_claim_crc32c = read_u32_le(claim + 104);
	return result;
}

static ClusterControlRootResult
reserve_clean_cleanup(ReserveCleanWork *work, ClusterControlRootResult result)
{
	result = checkpoint_v2_cleanup(&work->scan, result);
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if (work->stages[node].owner_pid != 0) {
			ClusterControlRootResult discarded = cluster_wal_startup_discard(&work->stages[node]);
			if (discarded != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				result = discarded;
		}
	}
	if (work->cf_mode != NoLock) {
		LOCKMODE mode = work->cf_mode;
		work->cf_mode = NoLock;
		result = release_cf(mode, result);
	}
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node)
		cluster_wal_prefix_identity_free(&work->recovered_prefix[node]);
	if (work->recovered_walr != NULL) {
		ClusterWalRootPublishGuard *guard = work->recovered_walr;
		work->recovered_walr = NULL;
		if (cluster_wal_retention_root_publish_end(&guard) != CLUSTER_WALR_RELEASE_CONFIRMED)
			result = checkpoint_cleanup_result_merge(
				result, CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN, "release_recovered_walr");
	}
	return result;
}

static ClusterControlRootResult
reserve_clean_publish(ReserveCleanWork *work, const ClusterStartupExitCut *expected,
					  ClusterControlRootFileToken *out)
{
	ClusterControlRootResult result;
	ClusterFormationSnapshotV1 formation;
	ControlFileData common;
	ClusterControlRootFileToken selected;
	uint8 evidence[32];
	CheckpointV2Work *scan = &work->scan;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = reserve_clean_reobserve(work, expected, true);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, result);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		make_read_token(&work->base, node + 1, CONTROL_ROOT_SOURCE_PRIMARY, &scan->thread_token);
		if (cluster_wal_retention_root_publish_begin_exact(&scan->thread_token, false, &scan->walr)
			!= CLUSTER_WAL_PIN_OK)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (!acquire_clusterwide_cf(ShareLock))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		scan->cf_mode = ShareLock;
		result = reserve_clean_input_locked(work, node);
		scan->cf_mode = NoLock;
		result = release_cf(ShareLock, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = checkpoint_v2_wal_verify(scan, &work->base.records[node].identity, &scan->old_view,
										  work->base.records[node].validated_tail_lsn_exclusive);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (scan->checkpoint_crc != work->base.records[node].checkpoint_record_crc32c
			|| !checkpoint_v2_wal_paths_current(scan, &work->base.records[node].identity))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		result = checkpoint_v2_input_observe(scan, &scan->old_view,
											 work->base.records[node].validated_tail_lsn_exclusive,
											 scan->checkpoint_crc);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = checkpoint_v2_cleanup(scan, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = reserve_clean_operation(work, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ExclusiveLock;
	result = reserve_clean_reobserve(work, expected, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->next = work->base;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	work->next.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED;
	work->next.header.v2.formation_seq = work->formation.startup_formation_generation;
	memset(work->next.header.v2.serving, 0, sizeof(work->next.header.v2.serving));
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage readback;
		ClusterWalStartupStage *stage = &work->stages[node];
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		result = reserve_clean_input_locked(work, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_prepare(&work->next, node, &work->operations[node], stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_install(stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next.startup[node].generation = stage->generation;
		memcpy(work->next.startup[node].sha256, stage->sha256, 32);
		result = cluster_wal_startup_read_locked(&work->next, node, &readback);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = cluster_control_root_v3_encode(&work->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = reserve_clean_reobserve(work, expected, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_control_version(expected->key.storage_uuid, expected->key.system_identifier,
								  &scan->base, &common, &selected, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(scan->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage readback;
		if (work->next.startup[node].generation == 0)
			continue;
		result = cluster_wal_startup_read_locked(&scan->base, node, &readback);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!reserve_clean_owner_current(expected)
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| memcmp(&formation, &work->formation, sizeof(formation)) != 0
		|| cluster_startup_exit_request(&work->cut, evidence) != CLUSTER_STARTUP_EXIT_READY
		|| memcmp(evidence, work->evidence, sizeof(evidence)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = selected;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_reserve_clean(const ClusterStartupExitCut *expected,
									  ClusterControlRootFileToken *out)
{
	ReserveCleanWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out));

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || expected == NULL || out == NULL || !IsValidWalSegSize(wal_segment_size))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held_is_clusterwide(ShareLock) || cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!reserve_clean_owner_current(expected))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(expected->key.storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->scan.purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	work->scan.format_version = CONTROL_ROOT_HEADER_VERSION_V3;
	for (unsigned i = 0; i < lengthof(work->scan.wal_dirs); ++i)
		work->scan.wal_dirs[i] = -1;
	for (unsigned i = 0; i < lengthof(work->scan.wal_segments); ++i)
		work->scan.wal_segments[i] = -1;
	PG_TRY();
	{
		result = reserve_clean_publish(work, expected, out);
	}
	PG_CATCH();
	{
		(void)reserve_clean_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		memset(out, 0, sizeof(*out));
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = reserve_clean_cleanup(work, result);
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

/* PGRAC: completion is the cache-recovery owner's durable ROOT fact, not a
 * CLEAN exit ACK. Select the entire configured cohort before reserving any
 * successor; a mixed CLOSED member depends on this same recovered cut.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
reserve_recovered_reobserve(ReserveCleanWork *work, const ClusterControlRootIdentity *self,
							const ClusterControlRootFileToken *expected, bool first)
{
	ClusterFormationSnapshotV1 formation;
	ClusterControlRootFileToken token;
	ClusterControlRootIdentity owner;
	ControlFileData common;
	ClusterControlRootResult result;
	bool complete = false;

	if (!startup_recovery_claim_current(work->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!cluster_reconfig_capture_formation_snapshot_v1(self->origin_thread_id, &formation))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = read_control_version(self->storage_uuid, self->system_identifier, &work->scan.base,
								  &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&token, expected, sizeof(token)) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (!startup_complete_formation(&work->scan.base, &formation, true,
									CLUSTER_WAL_STARTUP_RECOVERED)
		|| work->scan.base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (work->scan.base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			&& work->scan.base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)
		|| !bytes_are_zero(work->scan.base.header.v2.serving,
						   sizeof(work->scan.base.header.v2.serving)))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if ((work->scan.base.header.v2.configured[self->origin_node_id / 64]
		 & (UINT64_C(1) << (self->origin_node_id % 64))) == 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		const ClusterControlRootSnapshot *record = &work->scan.base.records[node];
		if (work->scan.base.startup[node].generation != 0
			|| !bytes_are_zero(work->scan.base.startup[node].sha256, 32))
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		if ((work->scan.base.header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		if (record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
			continue;
		if (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
			|| (record->root_flags
				& (CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID))
				   != (CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
					   | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID)
			|| record->recovered_through_lsn_exclusive != record->validated_tail_lsn_exclusive
			|| record->recovered_tli != record->tail_tli
			|| record->recovered_last_record_lsn != record->tail_last_record_lsn
			|| record->recovered_last_record_crc32c != record->tail_last_record_crc32c)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		complete = true;
	}
	if (!complete)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	owner = work->scan.base.records[self->origin_node_id].identity;
	owner.origin_owner_incarnation
		= formation.membership.last_admitted_incarnation[self->origin_node_id];
	if (!cluster_control_root_identity_equal(self, &owner))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (!first) {
		if (memcmp(&formation, &work->formation, sizeof(formation)) != 0
			|| memcmp(work->scan.base.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES)
				   != 0)
			return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	} else {
		struct {
			uint8 root_sha256[32];
			ClusterFormationSnapshotV1 formation;
		} evidence = {0};
		work->base = work->scan.base;
		work->formation = formation;
		work->cut.key.epoch = formation.local_epoch;
		memcpy(work->cut.key.root_sha256, token.image_sha256, 32);
		memcpy(work->cut.required, work->base.header.v2.configured, sizeof(work->cut.required));
		for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node)
			work->cut.observer[node] = formation.membership.last_admitted_incarnation[node];
		memcpy(evidence.root_sha256, token.image_sha256, 32);
		evidence.formation = formation;
		if (!control_root_sha256((const uint8 *)&evidence, sizeof(evidence), work->evidence))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
reserve_recovered_namespace_current(ReserveCleanWork *work, unsigned node)
{
	/* CLOSED remains a read-only dependency of this same full cut. It must
	 * never outlive a stale COMPLETE member or a poisoned original owner. */
	if (!startup_recovery_claim_current(work->recovered_claim_owner)
		|| !cluster_wal_retention_root_publish_set_current_v1(work->recovered_walr)
		|| (work->base.records[node].lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
			&& !cluster_wal_retention_root_publish_sealed_current(work->recovered_walr,
															  &work->recovered_token[node])))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return cluster_wal_prefix_identity_recheck(
		cluster_wal_threads_dir, &work->recovered_source[node], work->recovered_prefix[node]);
}

/* CF protects ROOT/claim/anchor selection, never the full WAL scan. Every
 * later cut rereads these exact inputs and rechecks the retained namespace. */
static ClusterControlRootResult
reserve_recovered_input_locked(ReserveCleanWork *work, unsigned node, bool first)
{
	CheckpointV2Work *scan = &work->scan;
	const ClusterControlRootSnapshot *record = &work->base.records[node];
	ClusterControlRootResult result
		= read_thread_input(&record->identity, &scan->base, &scan->old_view, &scan->before,
							CONTROL_ROOT_HEADER_VERSION_V3, true);
	const uint32 flags = CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
						 | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
						 | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;

	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(scan->base.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if ((record->root_flags & flags) != flags || record->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| scan->old_view.checkPoint < record->checkpoint_lower_lsn
		|| scan->old_view.checkPoint >= record->validated_tail_lsn_exclusive
		|| scan->old_view.checkPointCopy.redo < record->checkpoint_lower_lsn
		|| scan->old_view.checkPointCopy.redo > scan->old_view.checkPoint
		|| scan->old_view.checkPointCopy.ThisTimeLineID != record->checkpoint_tli)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
		&& (scan->old_view.state != DB_SHUTDOWNED
			|| scan->old_view.checkPointCopy.redo != scan->old_view.checkPoint
			|| record->tail_last_record_lsn != scan->old_view.checkPoint
			|| record->tail_last_record_crc32c != record->checkpoint_record_crc32c))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (!first) {
		if (memcmp(&scan->old_view, &work->recovered_control[node], sizeof(scan->old_view)) != 0)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		return reserve_recovered_namespace_current(work, node);
	}
	work->recovered_control[node] = scan->old_view;
	memset(&work->recovered_source[node], 0, sizeof(work->recovered_source[node]));
	work->recovered_source[node].claim.identity = record->identity;
	work->recovered_source[node].claim.database_incarnation
		= work->base.header.v2.database_incarnation;
	work->recovered_source[node].claim.max_config_generation
		= work->base.header.v2.config_generation;
	memcpy(work->recovered_source[node].claim.claim_sha256, work->base.refs[node].claim_sha256, 32);
	work->recovered_source[node].timeline = record->checkpoint_tli;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
reserve_recovered_publish(ReserveCleanWork *work, const ClusterControlRootIdentity *self,
						  const ClusterControlRootFileToken *expected,
						  ClusterControlRootFileToken *out)
{
	CheckpointV2Work *scan = &work->scan;
	ClusterControlRootResult result;
	ClusterFormationSnapshotV1 formation;
	ClusterControlRootFileToken selected;
	ControlFileData common;
	uint16 nroots = 0;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = reserve_recovered_reobserve(work, self, expected, true);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, result);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		make_read_token(&work->base, node + 1, CONTROL_ROOT_SOURCE_PRIMARY,
						&work->recovered_token[node]);
		work->recovered_roots[nroots++] = work->recovered_token[node];
	}
	/* The real WALR owner permits one guard. Convert the complete cut once,
	 * retaining CLOSED S dependencies and all COMPLETE X locks until the
	 * original file-wide CAS/readback has finished and CF is released. */
	if (cluster_wal_retention_root_publish_begin_set_v1(
			work->recovered_roots, nroots, &work->recovered_walr) != CLUSTER_WAL_PIN_OK)
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		const ClusterControlRootSnapshot *record = &work->base.records[node];
		ClusterWalTailObservation tail;
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		if (!acquire_clusterwide_cf(ShareLock))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		work->cf_mode = ShareLock;
		result = reserve_recovered_input_locked(work, node, true);
		work->cf_mode = NoLock;
		result = release_cf(ShareLock, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_tail_observe_checkpoint_identity(
			cluster_wal_threads_dir, &work->recovered_source[node], wal_segment_size,
			record->checkpoint_lower_lsn, record->validated_tail_lsn_exclusive,
			work->recovered_control[node].checkPoint, record->checkpoint_record_crc32c, &tail,
			&work->recovered_prefix[node]);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (tail.complete_end != record->validated_tail_lsn_exclusive
			|| tail.last_record_start != record->tail_last_record_lsn
			|| tail.last_record_crc != record->tail_last_record_crc32c)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		scan->purpose = record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
							? CHECKPOINT_V2_SHUTDOWN_EVIDENCE
							: CHECKPOINT_V3_RECOVERED_EVIDENCE;
		result = checkpoint_v2_wal_verify(scan, &record->identity, &work->recovered_control[node],
										  record->validated_tail_lsn_exclusive);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (scan->checkpoint_crc != record->checkpoint_record_crc32c
			|| !checkpoint_v2_wal_paths_current(scan, &record->identity))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		work->recovered_checkpoint_end[node] = scan->wal_reader->EndRecPtr;
		result = reserve_recovered_namespace_current(work, node);
		result = checkpoint_v2_cleanup(scan, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = reserve_clean_operation(work, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ExclusiveLock;
	result = reserve_recovered_reobserve(work, self, expected, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->next = work->base;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	work->next.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED;
	work->next.header.v2.formation_seq = work->formation.startup_formation_generation;
	memset(work->next.header.v2.serving, 0, sizeof(work->next.header.v2.serving));
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage readback;
		ClusterWalStartupStage *stage = &work->stages[node];
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		result = reserve_recovered_input_locked(work, node, false);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_prepare(&work->next, node, &work->operations[node], stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_install(stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next.startup[node].generation = stage->generation;
		memcpy(work->next.startup[node].sha256, stage->sha256, 32);
		result = cluster_wal_startup_read_locked(&work->next, node, &readback);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = cluster_control_root_v3_encode(&work->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = reserve_recovered_reobserve(work, self, expected, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		result = reserve_recovered_input_locked(work, node, false);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_control_version(self->storage_uuid, self->system_identifier, &scan->base, &common,
								  &selected, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(scan->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage readback;
		if ((work->cut.required[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		result = cluster_wal_startup_read_locked(&scan->base, node, &readback);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = reserve_recovered_namespace_current(work, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!startup_recovery_claim_current(work->recovered_claim_owner)
		|| !cluster_wal_retention_root_publish_set_current_v1(work->recovered_walr)
		|| !startup_owner_for_input(self->system_identifier, work->formation.local_epoch,
								 self->origin_owner_incarnation, work->cut.required,
								 CLUSTER_WAL_STARTUP_RECOVERED)
		|| !cluster_reconfig_capture_formation_snapshot_v1(self->origin_thread_id, &formation)
		|| memcmp(&formation, &work->formation, sizeof(formation)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = selected;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_reserve_recovered(const ClusterControlRootIdentity *self,
										  const ClusterControlRootFileToken *expected,
										  ClusterControlRootFileToken *out)
{
	ReserveCleanWork *work;
	ClusterControlRootResult result;
	uint64 owner;
	bool alias = history_ranges_overlap(self, sizeof(*self), out, sizeof(*out))
				 || history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out));

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || self == NULL || expected == NULL || out == NULL
		|| self->origin_node_id != cluster_node_id || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || self->origin_thread_id != cluster_node_id + 1
		|| self->reserved42 != 0 || self->reserved60 != 0 || !IsValidWalSegSize(wal_segment_size))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held_is_clusterwide(ShareLock) || cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (MyBackendType != B_STARTUP || CurrentResourceOwner == NULL)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	owner = cluster_recovery_merge_claim_owner_v1();
	if (owner == 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(self->storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->recovered = true;
	work->recovered_claim_owner = owner;
	work->scan.format_version = CONTROL_ROOT_HEADER_VERSION_V3;
	for (unsigned i = 0; i < lengthof(work->scan.wal_dirs); ++i)
		work->scan.wal_dirs[i] = -1;
	for (unsigned i = 0; i < lengthof(work->scan.wal_segments); ++i)
		work->scan.wal_segments[i] = -1;
	PG_TRY();
	{
		result = reserve_recovered_publish(work, self, expected, out);
	}
	PG_CATCH();
	{
		(void)reserve_clean_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		memset(out, 0, sizeof(*out));
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = reserve_clean_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& !startup_recovery_claim_current(work->recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

typedef struct StartupTargetWork {
	ControlRootImage base, observed;
	ClusterWalStartupImage op;
	ClusterFormationSnapshotV1 formation;
	uint64 recovered_claim_owner;
	bool cf_held;
} StartupTargetWork;

/* PGRAC: one native startup observation, never a transport loop under CF.
 * The existing coordinator reserves/begins the cohort; targets prepare only
 * their own namespace. Initializing output is intent for the native adapter,
 * not a general writer or serving capability. Author: SqlRush <sqlrush@gmail.com> */
typedef struct StartupAdvanceWork {
	ControlRootImage root;
	ClusterFormationSnapshotV1 formation;
	ClusterStartupExitCut cut;
	ClusterWalStartupImage op;
	ClusterControlRootFileToken token;
	bool cf_held;
	bool recovered_pending;
	bool recovered_dependency;
} StartupAdvanceWork;

/* Read the original selected inputs again; never synthesize creation/exit
 * evidence. All target bindings keep each origin's own immutable digest. */
static ClusterControlRootResult
startup_initialized_reobserve(ReserveCleanWork *work, bool published)
{
	ControlFileData common;
	ClusterControlRootFileToken token;
	ClusterFormationSnapshotV1 formation;
	ClusterControlRootResult result
		= read_control_version(work->base.header.storage_uuid, work->base.header.system_identifier,
							   &work->scan.base, &common, &token, 3);

	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->scan.base.bytes, published ? work->next.bytes : work->base.bytes,
			   CLUSTER_CONTROL_ROOT_FILE_BYTES)
		!= 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (!cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, &formation)
		|| memcmp(&formation, &work->formation, sizeof(formation)) != 0
		|| !startup_complete_formation(&work->base, &formation, true,
									   CLUSTER_WAL_STARTUP_INITIALIZED)
		|| !startup_initialized_root(&work->base))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		ClusterWalStartupImage original, selected;
		if (!work->base.present[node])
			continue;
		if (node < (unsigned)cluster_node_id)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_startup_read_locked(&work->base, node, &original);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (original.input_kind != CLUSTER_WAL_STARTUP_INITIALIZED || original.formation_epoch != 0
			|| original.segment_size != wal_segment_size)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		if (published) {
			result = cluster_wal_startup_read_locked(&work->scan.base, node, &selected);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
			if (memcmp(&selected, &work->operations[node], sizeof(selected)) != 0)
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
startup_initialized_publish(ReserveCleanWork *work)
{
	CheckpointV2Work *scan = &work->scan;
	ClusterControlRootResult result;
	uint8 root_hash[32];

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = startup_initialized_reobserve(work, false);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, result);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!control_root_sha256(work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES, root_hash))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		ClusterWalStartupImage *op = &work->operations[node];
		ClusterWalPinResult pin_result;
		uint8 claim[CLUSTER_WAL_CLAIM_V2_BYTES];
		uint64 mask = wal_segment_size - 1;
		if (!work->base.present[node])
			continue;
		make_read_token(&work->base, node + 1, CONTROL_ROOT_SOURCE_PRIMARY, &scan->thread_token);
		pin_result = cluster_wal_retention_root_publish_begin_exact(&scan->thread_token, false,
																	&scan->walr);
		if (pin_result != CLUSTER_WAL_PIN_OK) {
			ereport(LOG, (errmsg("native initialization could not protect its original WAL input"),
						  errdetail("PGRAC_FAMILY=STARTUP_CONTROL operation=initialized_input_walr "
									"thread=%u pin_result=%d",
									node + 1, (int)pin_result)));
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		}
		if (!acquire_clusterwide_cf(ShareLock))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		scan->cf_mode = ShareLock;
		result = reserve_clean_input_locked(work, node);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_startup_read_locked(&work->base, node, op);
		scan->cf_mode = NoLock;
		result = release_cf(ShareLock, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = checkpoint_v2_wal_verify(scan, &work->base.records[node].identity, &scan->old_view,
										  work->base.records[node].validated_tail_lsn_exclusive);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (scan->checkpoint_crc != op->input_record_crc
			|| !checkpoint_v2_wal_paths_current(scan, &work->base.records[node].identity))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		result = checkpoint_v2_cleanup(scan, result);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (op->sealed_input_end > UINT64_MAX - mask)
			return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
		op->formation_epoch = work->formation.local_epoch;
		op->predecessor_file_sequence = 1;
		memcpy(op->predecessor_file_sha256, root_hash, 32);
		op->generation = 2;
		op->first_segment_lsn = (op->sealed_input_end + mask) & ~mask;
		op->claim.identity = op->predecessor.snapshot.identity;
		op->claim.identity.origin_owner_incarnation
			= work->formation.membership.last_admitted_incarnation[node];
		op->claim.identity.root_lineage_seq = 2;
		op->claim.identity.thread_claim_created_at = GetCurrentTimestamp();
		op->claim.identity.thread_claim_crc32c = 0;
		op->claim.database_incarnation = op->database_incarnation;
		op->claim.config_generation = op->config_generation;
		op->claim.claim_generation = op->generation;
		result = cluster_wal_claim_v2_encode(&op->claim, claim);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		op->claim.identity.thread_claim_crc32c = read_u32_le(claim + 104);
	}
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ExclusiveLock;
	result = startup_initialized_reobserve(work, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->next = work->base;
	work->next.header.file_txn_seq = 2;
	work->next.header.v2.formation_seq = work->formation.startup_formation_generation;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; node++) {
		ClusterWalStartupStage *stage = &work->stages[node];
		ClusterWalStartupImage readback;
		if (!work->base.present[node])
			continue;
		result = reserve_clean_input_locked(work, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_prepare(&work->next, node, &work->operations[node], stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_install(stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next.startup[node].generation = stage->generation;
		memcpy(work->next.startup[node].sha256, stage->sha256, 32);
		result = cluster_wal_startup_read_locked(&work->next, node, &readback);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (memcmp(&readback, &work->operations[node], sizeof(readback)) != 0)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	result = cluster_control_root_v3_encode(&work->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = startup_initialized_reobserve(work, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	return startup_initialized_reobserve(work, true);
}

static ClusterControlRootResult
startup_bind_initialized(const StartupAdvanceWork *selected)
{
	ReserveCleanWork *work = palloc0(sizeof(*work));
	ClusterControlRootResult result;

	work->base = selected->root;
	work->formation = selected->formation;
	work->scan.purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	work->scan.format_version = CONTROL_ROOT_HEADER_VERSION_V3;
	for (unsigned i = 0; i < lengthof(work->scan.wal_dirs); i++)
		work->scan.wal_dirs[i] = -1;
	for (unsigned i = 0; i < lengthof(work->scan.wal_segments); i++)
		work->scan.wal_segments[i] = -1;
	PG_TRY();
	{
		result = startup_initialized_publish(work);
	}
	PG_CATCH();
	{
		(void)reserve_clean_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = reserve_clean_cleanup(work, result);
	pfree(work);
	return result;
}

static ClusterControlRootResult
startup_advance_observe(StartupAdvanceWork *work, const ClusterWalSourceRef *restart)
{
	ControlFileData common;
	ClusterControlRootResult result;
	unsigned node = cluster_node_id;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_held = true;
	result = read_control_version(restart->claim.identity.storage_uuid,
								  restart->claim.identity.system_identifier, &work->root, &common,
								  &work->token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!work->root.present[node]
		|| work->root.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (work->root.header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) == 0
		|| !cluster_control_root_identity_equal(&restart->claim.identity,
												&work->root.records[node].identity)
		|| restart->claim.database_incarnation != work->root.header.v2.database_incarnation
		|| restart->claim.max_config_generation != work->root.header.v2.config_generation
		|| restart->timeline != work->root.records[node].checkpoint_tli
		|| memcmp(restart->claim.claim_sha256, work->root.refs[node].claim_sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (work->root.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED) {
		if (!startup_owner_current(
				restart->claim.identity.system_identifier, cluster_epoch_get_current(),
				cluster_qvotec_get_self_incarnation(), work->root.header.v2.configured)
			|| !cluster_reconfig_capture_formation_snapshot_v1(node + 1, &work->formation)
			|| !startup_complete_formation(&work->root, &work->formation, true,
										   CLUSTER_WAL_STARTUP_CLEAN))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		return cluster_control_root_v3_clean_exit_cut(
			work->root.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES, restart->claim.identity.storage_uuid,
			restart->claim.identity.system_identifier, &work->formation, &work->cut);
	}
	if ((work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		 && work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)
		|| work->root.header.v2.serving[0] != 0 || work->root.header.v2.serving[1] != 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->root.startup[node].generation == 0) {
		/* Only select the original reserve owner here. It must reobserve the
		 * full COMPLETE/CLOSED cohort, exact ROOT and retained WAL before CAS. */
		work->recovered_pending = true;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	if (work->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	result = cluster_wal_startup_read_locked(&work->root, node, &work->op);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->op.input_kind == CLUSTER_WAL_STARTUP_INITIALIZED && work->op.formation_epoch == 0) {
		if (!startup_initialized_root(&work->root)
			|| !cluster_reconfig_capture_formation_snapshot_v1(node + 1, &work->formation)
			|| !startup_complete_formation(&work->root, &work->formation, true,
										   CLUSTER_WAL_STARTUP_INITIALIZED))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	if (!startup_operation_owner(&work->root, &work->op)
		|| work->op.claim.identity.origin_owner_incarnation != cluster_qvotec_get_self_incarnation()
		|| work->op.formation_epoch != cluster_epoch_get_current())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return startup_recovery_dependency_locked(&work->root, &work->op,
											  &work->recovered_dependency);
}

static ClusterControlRootResult
startup_advance_step(StartupAdvanceWork *work, const ClusterWalSourceRef *restart,
					 ClusterWalStartupImage *out)
{
	ClusterControlRootResult result = startup_advance_observe(work, restart);
	ClusterControlRootFileToken published;
	ClusterWalStartupImage prepared;
	unsigned coordinator = 0;

	if (work->cf_held) {
		work->cf_held = false;
		result = release_cf(ShareLock, result);
	}
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	while (
		coordinator < CLUSTER_MAX_NODES
		&& (work->root.header.v2.configured[coordinator / 64] & (UINT64_C(1) << (coordinator % 64)))
			   == 0)
		++coordinator;
	if (work->recovered_pending) {
		ClusterControlRootIdentity self = restart->claim.identity;

		if (cluster_recovery_merge_claim_owner_v1() == 0)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		self.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
		result = cluster_control_root_v3_reserve_recovered(&self, &work->token, &published);
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
														 : result;
	}
	if (work->root.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED) {
		if (coordinator != (unsigned)cluster_node_id)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		result = cluster_control_root_v3_reserve_clean(&work->cut, &published);
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
														 : result;
	}
	if (work->op.input_kind == CLUSTER_WAL_STARTUP_INITIALIZED && work->op.formation_epoch == 0) {
		if (coordinator != (unsigned)cluster_node_id)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		result = startup_bind_initialized(work);
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
														 : result;
	}
	if (work->op.phase == CLUSTER_WAL_STARTUP_RESERVED) {
		/* A recovered follower observes this cut without creating its writer
		 * while the original founder is still completing native INSTALL. */
		if (work->recovered_dependency
			&& cluster_recovery_merge_claim_owner_v1() == 0)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		result = cluster_control_root_v3_startup_prepare_target(&work->op.claim.identity,
																work->op.operation_uuid, &prepared);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (work->recovered_dependency
			? cluster_recovery_merge_claim_owner_v1() == 0
			: coordinator != (unsigned)cluster_node_id)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		result = cluster_control_root_v3_startup_begin_clean(
			&work->op.claim.identity, work->op.operation_uuid, &work->token, &published);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
		return result;
	}
	if (work->op.phase != CLUSTER_WAL_STARTUP_INITIALIZING)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	return cluster_control_root_v3_startup_read_writer(&work->op.claim.identity,
													   work->op.operation_uuid, out);
}

ClusterControlRootResult
cluster_control_root_v3_startup_advance_clean(const ClusterWalSourceRef *restart,
											  ClusterWalStartupImage *out)
{
	StartupAdvanceWork *work;
	ClusterControlRootResult result;
	ClusterWalSourceRef selected;
	bool alias = history_ranges_overlap(restart, sizeof(*restart), out, sizeof(*out));

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || out == NULL || restart == NULL || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || CritSectionCount != 0
		|| MyBackendType != B_STARTUP || ShutdownRequestPending || !cluster_shared_config
		|| !cluster_enabled || !cluster_controlfile_shared_authority
		|| !cluster_wal_thread_restart_v2_ref(&selected)
		|| memcmp(&selected, restart, sizeof(selected)) != 0
		|| restart->claim.identity.origin_node_id != cluster_node_id
		|| restart->claim.identity.origin_thread_id != cluster_node_id + 1
		|| cluster_cf_held_is_clusterwide(ShareLock)
		|| cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		result = startup_advance_step(work, restart, out);
	}
	PG_CATCH();
	{
		if (work->cf_held) {
			work->cf_held = false;
			(void)release_cf(ShareLock, CLUSTER_CONTROL_ROOT_IO_ERROR);
		}
		memset(out, 0, sizeof(*out));
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

typedef enum StartupTargetAction {
	STARTUP_TARGET_PREPARE,
	STARTUP_TARGET_READ,
	STARTUP_TARGET_ROUTE
} StartupTargetAction;

/* One reservation binds every pending to the same predecessor ROOT. A
 * recovered cohort may contain both original COMPLETE and CLOSED inputs;
 * their common evidence digest retains that recovery dependency. Kind4 has
 * per-origin creator evidence and must remain a distinct initialized cohort. */
static bool
startup_same_input_cohort(const ClusterWalStartupImage *selected,
						 const ClusterWalStartupImage *peer)
{
	if (selected->predecessor_file_sequence != peer->predecessor_file_sequence
		|| memcmp(selected->predecessor_file_sha256, peer->predecessor_file_sha256, 32) != 0)
		return false;
	if (selected->input_kind == CLUSTER_WAL_STARTUP_INITIALIZED)
		return peer->input_kind == CLUSTER_WAL_STARTUP_INITIALIZED;
	return (selected->input_kind == CLUSTER_WAL_STARTUP_CLEAN
			|| selected->input_kind == CLUSTER_WAL_STARTUP_RECOVERED)
		&& (peer->input_kind == CLUSTER_WAL_STARTUP_CLEAN
			|| peer->input_kind == CLUSTER_WAL_STARTUP_RECOVERED)
		&& memcmp(selected->predecessor_evidence_sha256, peer->predecessor_evidence_sha256, 32)
			   == 0;
}

/* The original founder alone may advance ahead of RESERVED peers. Keep
 * one native claim incarnation across every I/O/CAS/confirmed cleanup cut.
 * A locally CLOSED input remains dependent on a COMPLETE peer in this cut. */
static bool
startup_capture_recovery_owner(const ControlRootImage *root, const ClusterWalStartupImage *selected,
							   uint64 *owner)
{
	bool recovered;

	*owner = 0;
	if (startup_recovery_dependency_locked(root, selected, &recovered)
		!= CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	if (!recovered)
		return true;
	*owner = cluster_recovery_merge_claim_owner_v1();
	return startup_recovery_claim_current(*owner);
}

/* Every declared target must still have exactly its selected incarnation.
 * A missing member is never an excuse to shrink a startup operation. */
static ClusterControlRootResult
startup_operation_formation(const ControlRootImage *root, uint32 phase, bool allow_progress,
							const ClusterWalStartupImage *selected,
							ClusterFormationSnapshotV1 *formation, uint64 recovered_claim_owner)
{
	if (recovered_claim_owner != 0
		&& (selected->claim.identity.origin_node_id != cluster_node_id
			|| !startup_recovery_claim_current(recovered_claim_owner)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (root->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| root->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| root->header.v2.serving[0] != 0 || root->header.v2.serving[1] != 0
		|| !cluster_reconfig_capture_formation_snapshot_v1(cluster_node_id + 1, formation))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (formation->local_epoch == 0 || formation->prebump_sync_active != 0
		|| formation->self_join_failed != 0
		|| !bytes_are_zero(formation->reserved, sizeof(formation->reserved))
		|| !bytes_are_zero(formation->pending_join_bitmap, sizeof(formation->pending_join_bitmap)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		bool required = (root->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) != 0;
		bool member = formation->membership.membership_state[node] == CLUSTER_MEMBER_MEMBER;
		ClusterWalStartupImage op;
		ClusterControlRootResult result;
		if (required != member)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (!required)
			continue;
		if (((formation->excluded_bitmap[node / 8] | formation->clean_departed_bitmap[node / 8]
			  | formation->removed_bitmap[node / 8])
			 & (1u << (node % 8)))
			!= 0)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		/* An earlier peer may already have finished its native checkpoint.
		 * Do not require all executors to advance at exactly the same speed;
		 * its installed current must still be this formation's exact owner. */
		if (allow_progress && root->startup[node].generation == 0) {
			if (root->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
				|| root->records[node].identity.origin_owner_incarnation
					   != formation->membership.last_admitted_incarnation[node])
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			continue;
		}
		result = cluster_wal_startup_read_locked(root, node, &op);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		/* Peers have no native writer until the founder's real INSTALL. Their
		 * full selected operation is still read/decoded and cohort-checked. */
		if ((op.phase != phase && !(allow_progress && op.phase == CLUSTER_WAL_STARTUP_DURABLE)
			 && !(recovered_claim_owner != 0 && node != (unsigned)cluster_node_id
				  && op.phase == CLUSTER_WAL_STARTUP_RESERVED))
			|| !startup_same_input_cohort(selected, &op)
			|| op.config_generation != root->header.v2.config_generation
			|| op.formation_epoch != formation->local_epoch
			|| op.claim.identity.origin_owner_incarnation
				   != formation->membership.last_admitted_incarnation[node])
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (!startup_complete_formation(root, formation, false, selected->input_kind)
		|| (recovered_claim_owner != 0 && !startup_recovery_claim_current(recovered_claim_owner)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
startup_prepare_target_locked(StartupTargetWork *work, const ClusterControlRootIdentity *self,
							  const uint8 operation_uuid[16], StartupTargetAction action)
{
	ControlFileData common;
	ClusterControlRootFileToken token;
	ClusterFormationSnapshotV1 formation;
	ClusterControlRootResult result;
	unsigned node = self->origin_node_id;
	bool writer = action != STARTUP_TARGET_PREPARE;
	uint32 phase = writer ? CLUSTER_WAL_STARTUP_INITIALIZING : CLUSTER_WAL_STARTUP_RESERVED;

	result = read_control_version(self->storage_uuid, self->system_identifier, &work->base, &common,
								  &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	result = cluster_wal_startup_read_locked(&work->base, node, &work->op);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!cluster_control_root_identity_equal(self, &work->op.claim.identity)
		|| memcmp(operation_uuid, work->op.operation_uuid, 16) != 0
		|| !startup_operation_owner(&work->base, &work->op))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if ((writer || work->op.phase != CLUSTER_WAL_STARTUP_RESERVED)
		&& !startup_capture_recovery_owner(&work->base, &work->op,
										  &work->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (work->op.phase != phase) {
		/* The coordinator may BEGIN after this peer observed RESERVED and
		 * dropped CF-S. Only the exact same operation and complete formation
		 * can classify that forward step as a retry; no target is created or
		 * writer returned from the obsolete PREPARE observation. */
		if (action != STARTUP_TARGET_PREPARE || work->op.phase != CLUSTER_WAL_STARTUP_INITIALIZING)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = startup_operation_formation(&work->base, CLUSTER_WAL_STARTUP_INITIALIZING, true,
											 &work->op, &work->formation,
											 work->recovered_claim_owner);
		return result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ? CLUSTER_CONTROL_ROOT_CAS_CONFLICT
														 : result;
	}
	result = startup_operation_formation(&work->base, phase, writer, &work->op,
										 &work->formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_startup_empty_locked(&work->base, node, !writer, !writer);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (action == STARTUP_TARGET_ROUTE) {
		ClusterWalSourceRef restart;
		if (!cluster_wal_thread_restart_v2_ref(&restart))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_startup_route_locked(&work->base, node, DataDir, &restart);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = read_control_version(self->storage_uuid, self->system_identifier, &work->observed,
								  &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(work->observed.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = startup_operation_formation(&work->observed, phase, writer, &work->op,
										 &formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&formation, &work->formation, sizeof(formation)) != 0
		|| !startup_operation_owner(&work->base, &work->op))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return cluster_wal_startup_empty_locked(&work->observed, node, false, false);
}

static ClusterControlRootResult
startup_target_read(const ClusterControlRootIdentity *self, const uint8 operation_uuid[16],
					ClusterWalStartupImage *out, StartupTargetAction action)
{
	StartupTargetWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(self, sizeof(*self), out, sizeof(*out))
				 || history_ranges_overlap(operation_uuid, 16, out, sizeof(*out));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || self == NULL || operation_uuid == NULL || out == NULL
		|| self->origin_node_id >= CLUSTER_MAX_NODES || self->origin_node_id != cluster_node_id
		|| self->origin_thread_id != self->origin_node_id + 1 || bytes_are_zero(operation_uuid, 16))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held_is_clusterwide(ShareLock) || cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (CritSectionCount != 0 || MyBackendType != B_STARTUP || !cluster_enabled
		|| !cluster_shared_config || !cluster_controlfile_shared_authority || ShutdownRequestPending
		|| !enableFsync || self->system_identifier != GetSystemIdentifier()
		|| self->origin_owner_incarnation != cluster_qvotec_get_self_incarnation())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(self->storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		if (!acquire_clusterwide_cf(ExclusiveLock))
			result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		else {
			work->cf_held = true;
			result = startup_prepare_target_locked(work, self, operation_uuid, action);
		}
	}
	PG_CATCH();
	{
		if (work->cf_held)
			(void)release_cf(ExclusiveLock, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (work->cf_held)
		result = release_cf(ExclusiveLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && work->recovered_claim_owner != 0
		&& !startup_recovery_claim_current(work->recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = work->op;
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_startup_prepare_target(const ClusterControlRootIdentity *self,
											   const uint8 operation_uuid[16],
											   ClusterWalStartupImage *out)
{
	return startup_target_read(self, operation_uuid, out, STARTUP_TARGET_PREPARE);
}

ClusterControlRootResult
cluster_control_root_v3_startup_read_writer(const ClusterControlRootIdentity *self,
											const uint8 operation_uuid[16],
											ClusterWalStartupImage *out)
{
	return startup_target_read(self, operation_uuid, out, STARTUP_TARGET_READ);
}

ClusterControlRootResult
cluster_control_root_v3_startup_route_writer(const ClusterControlRootIdentity *self,
											 const uint8 operation_uuid[16],
											 ClusterWalStartupImage *out)
{
	return startup_target_read(self, operation_uuid, out, STARTUP_TARGET_ROUTE);
}

typedef struct StartupBeginWork {
	StartupTargetWork target;
	ControlRootImage next;
	uint64 recovered_claim_owner;
	ClusterWalStartupImage operations[CLUSTER_MAX_NODES];
	ClusterWalStartupStage stages[CLUSTER_MAX_NODES];
} StartupBeginWork;

static ClusterControlRootResult
startup_begin_cleanup(StartupBeginWork *work, ClusterControlRootResult result)
{
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if (work->stages[node].owner_pid != 0) {
			ClusterControlRootResult discarded = cluster_wal_startup_discard(&work->stages[node]);
			if (discarded != CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				result = discarded;
		}
	}
	if (work->target.cf_held) {
		work->target.cf_held = false;
		result = release_cf(ExclusiveLock, result);
	}
	return result;
}

static ClusterControlRootResult
startup_begin_locked(StartupBeginWork *work, const ClusterControlRootIdentity *self,
					 const uint8 operation_uuid[16], const ClusterControlRootFileToken *expected,
					 ClusterControlRootFileToken *out)
{
	StartupTargetWork *target = &work->target;
	ControlFileData common;
	ClusterControlRootFileToken token;
	ClusterFormationSnapshotV1 formation;
	ClusterControlRootResult result;
	unsigned own = self->origin_node_id;
	bool recovered;

	result = read_control_version(self->storage_uuid, self->system_identifier, &target->base,
								  &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!file_token_equal(expected, &token))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = cluster_wal_startup_read_locked(&target->base, own, &target->op);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!cluster_control_root_identity_equal(self, &target->op.claim.identity)
		|| memcmp(operation_uuid, target->op.operation_uuid, 16) != 0
		|| !startup_operation_owner(&target->base, &target->op))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!startup_capture_recovery_owner(&target->base, &target->op,
									   &work->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	recovered = work->recovered_claim_owner != 0;
	result = startup_operation_formation(&target->base, CLUSTER_WAL_STARTUP_RESERVED, false,
										 &target->op, &target->formation,
										 work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (target->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	work->next = target->base;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage *op = &work->operations[node];
		if ((target->base.header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) == 0)
			continue;
		/* Ordinary clean/initialized startup keeps its existing coordinator. */
		if (!recovered && node < own)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_startup_read_locked(&target->base, node, op);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (!startup_same_input_cohort(&target->op, op))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		/* The recovered founder cannot wait for a peer writer that is still
		 * blocked on this original claim. Its old input and RESERVED operation
		 * stay selected; only the founder's actual target advances here. */
		if (recovered && node != own)
			continue;
		/* Ordinary clean startup retains its original all-target fsync. */
		result = cluster_wal_startup_empty_locked(&target->base, node, false, true);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (recovered && !startup_recovery_claim_current(work->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		ClusterWalStartupImage *op = &work->operations[node];
		ClusterWalStartupStage *stage = &work->stages[node];
		ClusterWalStartupImage observed;
		if (op->phase == 0 || (recovered && node != own))
			continue;
		op->phase = CLUSTER_WAL_STARTUP_INITIALIZING;
		op->generation = work->next.header.file_txn_seq;
		result = cluster_wal_startup_prepare(&work->next, node, op, stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		result = cluster_wal_startup_install(stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next.startup[node].generation = stage->generation;
		memcpy(work->next.startup[node].sha256, stage->sha256, 32);
		result = cluster_wal_startup_read_locked(&work->next, node, &observed);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = cluster_control_root_v3_encode(&work->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = read_control_version(self->storage_uuid, self->system_identifier, &target->observed,
								  &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!file_token_equal(expected, &token))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = startup_operation_formation(&target->observed, CLUSTER_WAL_STARTUP_RESERVED, false,
										 &target->op, &formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&formation, &target->formation, sizeof(formation)) != 0
		|| !startup_operation_owner(&target->base, &target->op)
		|| (recovered && !startup_recovery_claim_current(work->recovered_claim_owner)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (unsigned node = 0; node < CLUSTER_MAX_NODES; ++node) {
		if (work->operations[node].phase == 0 || (recovered && node != own))
			continue;
		result = cluster_wal_startup_empty_locked(&target->base, node, false, false);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!publish_updated_image(&target->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_control_version(self->storage_uuid, self->system_identifier, &target->observed,
								  &common, &token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(target->observed.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = startup_operation_formation(&target->observed, CLUSTER_WAL_STARTUP_INITIALIZING, false,
										 &target->op, &formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&formation, &target->formation, sizeof(formation)) != 0
		|| !startup_operation_owner(&target->base, &target->op)
		|| (recovered && !startup_recovery_claim_current(work->recovered_claim_owner)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	*out = token;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_startup_begin_clean(const ClusterControlRootIdentity *self,
											const uint8 operation_uuid[16],
											const ClusterControlRootFileToken *expected,
											ClusterControlRootFileToken *out)
{
	StartupBeginWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(self, sizeof(*self), out, sizeof(*out))
				 || history_ranges_overlap(operation_uuid, 16, out, sizeof(*out))
				 || history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || self == NULL || operation_uuid == NULL || expected == NULL || out == NULL
		|| self->origin_node_id >= CLUSTER_MAX_NODES || self->origin_node_id != cluster_node_id
		|| self->origin_thread_id != self->origin_node_id + 1 || bytes_are_zero(operation_uuid, 16))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held_is_clusterwide(ShareLock) || cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (MyBackendType != B_STARTUP || !cluster_enabled || !cluster_shared_config
		|| !cluster_controlfile_shared_authority || ShutdownRequestPending || !enableFsync
		|| self->system_identifier != GetSystemIdentifier()
		|| self->origin_owner_incarnation != cluster_qvotec_get_self_incarnation())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(self->storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		if (!acquire_clusterwide_cf(ExclusiveLock))
			result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		else {
			work->target.cf_held = true;
			result = startup_begin_locked(work, self, operation_uuid, expected, out);
		}
	}
	PG_CATCH();
	{
		(void)startup_begin_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		memset(out, 0, sizeof(*out));
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = startup_begin_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && work->recovered_claim_owner != 0
		&& !startup_recovery_claim_current(work->recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	pfree(work);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		memset(out, 0, sizeof(*out));
	return result;
}

/* PGRAC: first native EOR checkpoint is a non-serving startup transition.
 * Reuse the physical checkpoint verifier, never ordinary serving
 * permission. The old current and history remain root-selected until INSTALL.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct StartupCheckpointWork {
	CheckpointV2Work scan;
	ControlRootImage observed;
	ClusterWalStartupImage op, durable;
	ClusterWalStartupStage operation_stage;
	ClusterFormationSnapshotV1 formation;
	uint64 recovered_claim_owner;
} StartupCheckpointWork;

static bool
startup_checkpoint_owner(const StartupCheckpointWork *work, const ClusterControlRootIdentity *self,
						 XLogRecPtr end)
{
	/* The dedicated EOR accessor observes native fsync before recovery DONE. */
	return (work->recovered_claim_owner == 0
			|| startup_recovery_claim_current(work->recovered_claim_owner))
		   && GetXLogInsertEndRecPtr() == end && ClusterXLogStartupFlushCovers(end, work->op.timeline)
		   && startup_operation_owner(&work->scan.base, &work->op)
		   && cluster_wal_writer_startup_matches(self, work->op.operation_uuid,
												 work->op.first_segment_lsn);
}

static ClusterControlRootResult
startup_checkpoint_reobserve(StartupCheckpointWork *work, const ClusterControlRootIdentity *self,
							 bool published, const ControlFileData *cf, XLogRecPtr end)
{
	CheckpointV2Work *scan = &work->scan;
	ControlFileData common;
	ClusterControlRootFileToken token;
	ClusterFormationSnapshotV1 formation;
	ClusterWalThreadClaimV2 claim;
	ClusterControlRootResult result = read_control_version(
		self->storage_uuid, self->system_identifier, &work->observed, &common, &token, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(work->observed.bytes, published ? scan->next.bytes : scan->base.bytes,
			   CLUSTER_CONTROL_ROOT_FILE_BYTES)
		!= 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = startup_operation_formation(&work->observed, CLUSTER_WAL_STARTUP_INITIALIZING, true,
										 &work->op, &formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&formation, &work->formation, sizeof(formation)) != 0
		|| !startup_checkpoint_owner(work, self, end)
		|| !checkpoint_v2_wal_paths_current(scan, self))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &scan->source_ref.claim, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return checkpoint_v2_input_observe(scan, cf, end, scan->checkpoint_crc);
}

static ClusterControlRootResult
startup_checkpoint_publish(StartupCheckpointWork *work, const ClusterControlRootIdentity *self,
						   const uint8 operation_uuid[16], const ControlFileData *cf,
						   XLogRecPtr end)
{
	CheckpointV2Work *scan = &work->scan;
	ClusterControlRootResult result;
	ClusterRecoveryAnchorV2 anchor = { 0 };
	ClusterRecoveryAnchorRefV2 anchor_ref = { 0 };
	ClusterWalThreadClaimV2 claim;
	ClusterWalPinResult pin;
	ClusterControlRootSnapshot *successor;
	uint8 encoded_claim[CLUSTER_WAL_CLAIM_V2_BYTES], uuid[16];
	unsigned node = self->origin_node_id;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	scan->cf_mode = ShareLock;
	result = read_control_version(self->storage_uuid, self->system_identifier, &scan->base,
								  &scan->old_view, &scan->before, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	result = cluster_wal_startup_read_locked(&scan->base, node, &work->op);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!startup_capture_recovery_owner(&scan->base, &work->op,
									   &work->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if ((work->op.phase != CLUSTER_WAL_STARTUP_INITIALIZING
		 && work->op.phase != CLUSTER_WAL_STARTUP_DURABLE)
		|| memcmp(operation_uuid, work->op.operation_uuid, 16) != 0
		|| !cluster_control_root_identity_equal(self, &work->op.claim.identity)
		|| work->op.segment_size != wal_segment_size || !startup_checkpoint_owner(work, self, end))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = startup_operation_formation(&scan->base, CLUSTER_WAL_STARTUP_INITIALIZING, true,
										 &work->op, &work->formation, work->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* Re-read the actual predecessor claim/anchor, not a copy supplied by the
	 * startup caller. The thread-scoped WALR guard also pins the pending writer. */
	result = read_thread_version(&work->op.predecessor.snapshot.identity, &work->observed,
								 &scan->old_view, &scan->after, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!file_token_equal(&scan->before, &scan->after))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (cf->checkPointCopy.ThisTimeLineID != work->op.timeline
		|| cf->checkPointCopy.PrevTimeLineID != scan->old_view.checkPointCopy.PrevTimeLineID
		|| cf->checkPoint < work->op.first_segment_lsn + SizeOfXLogLongPHD
		|| cf->unloggedLSN < scan->old_view.unloggedLSN || cf->wal_level != scan->old_view.wal_level
		|| cf->wal_log_hints != scan->old_view.wal_log_hints
		|| cf->track_commit_timestamp != scan->old_view.track_commit_timestamp
		|| cf->checkPointCopy.fullPageWrites != scan->old_view.checkPointCopy.fullPageWrites)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (scan->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	make_read_token(&scan->base, self->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&scan->thread_token);
	scan->source_ref.claim.identity = *self;
	scan->source_ref.claim.database_incarnation = work->op.database_incarnation;
	scan->source_ref.claim.max_config_generation = work->op.config_generation;
	scan->source_ref.timeline = work->op.timeline;
	result = cluster_wal_claim_v2_encode(&work->op.claim, encoded_claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!control_root_sha256(encoded_claim, sizeof(encoded_claim),
							 scan->source_ref.claim.claim_sha256))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	scan->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	pin = cluster_wal_retention_root_publish_begin_exact(&scan->thread_token, false, &scan->walr);
	if (pin != CLUSTER_WAL_PIN_OK)
		return pin == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
											: CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &scan->source_ref.claim, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = checkpoint_v2_wal_verify(scan, self, cf, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = checkpoint_v2_input_observe(scan, cf, end, scan->checkpoint_crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* An uncertain root write may already have selected DURABLE. Only the same
	 * initialized process may reobserve it; a replacement must use recovery. */
	if (work->op.phase == CLUSTER_WAL_STARTUP_DURABLE) {
		if (work->op.successor.snapshot.checkpoint_lower_lsn != cf->checkPoint
			|| work->op.successor.snapshot.checkpoint_record_crc32c != scan->checkpoint_crc
			|| work->op.successor.snapshot.validated_tail_lsn_exclusive != end)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		anchor_ref.identity = *self;
		anchor_ref.database_incarnation = work->op.database_incarnation;
		anchor_ref.max_config_generation = work->op.config_generation;
		anchor_ref.anchor_generation = work->op.successor.refs.anchor_generation;
		memcpy(anchor_ref.anchor_sha256, work->op.successor.refs.anchor_sha256, 32);
		memcpy(anchor_ref.claim_sha256, scan->source_ref.claim.claim_sha256, 32);
		work->durable = work->op;
	} else {
		anchor.identity = *self;
		anchor.database_incarnation = work->op.database_incarnation;
		anchor.config_generation = work->op.config_generation;
		anchor.anchor_generation = scan->base.header.file_txn_seq + 1;
		memcpy(anchor.claim_sha256, scan->source_ref.claim.claim_sha256, 32);
		anchor.state = DB_SHUTDOWNED; /* native EOR record, not root clean-close */
		anchor.write_time = cf->time;
		anchor.checkpoint = cf->checkPoint;
		anchor.checkpoint_copy = cf->checkPointCopy;
		anchor.unlogged_lsn = cf->unloggedLSN;
		anchor.wal_log_hints = cf->wal_log_hints;
		anchor.track_commit_timestamp = cf->track_commit_timestamp;
		anchor.wal_level = cf->wal_level;
		anchor.max_connections = Max(cf->MaxConnections, scan->old_view.MaxConnections);
		anchor.max_worker_processes
			= Max(cf->max_worker_processes, scan->old_view.max_worker_processes);
		anchor.max_wal_senders = Max(cf->max_wal_senders, scan->old_view.max_wal_senders);
		anchor.max_prepared_xacts = Max(cf->max_prepared_xacts, scan->old_view.max_prepared_xacts);
		anchor.max_locks_per_xact = Max(cf->max_locks_per_xact, scan->old_view.max_locks_per_xact);
		if (!pg_strong_random(uuid, sizeof(uuid)))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		result = cluster_recovery_anchor_v2_prepare(&anchor, uuid, &scan->stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		anchor_ref = scan->stage.ref;
	}
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	scan->cf_mode = ExclusiveLock;
	result = startup_checkpoint_reobserve(work, self, false, cf, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (scan->stage.owner_pid != 0) {
		result = cluster_recovery_anchor_v2_install(&scan->stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	/* Compare the selected origin's physical checkpoint, not the common
	 * allocator projection. INSTALL and its reobservation use the same view. */
	result = cluster_recovery_anchor_v2_read_native_locked(&anchor_ref, &scan->old_view,
														   &scan->new_view);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (scan->new_view.state != DB_SHUTDOWNED || scan->new_view.checkPoint != cf->checkPoint
		|| !checkpoint_wal_matches(&scan->new_view.checkPointCopy, &cf->checkPointCopy)
		|| scan->new_view.minRecoveryPoint != 0 || scan->new_view.backupStartPoint != 0
		|| scan->new_view.backupEndPoint != 0 || scan->new_view.backupEndRequired)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (work->op.phase == CLUSTER_WAL_STARTUP_DURABLE) {
		char primary[MAXPGPATH];
		/* A failed durable_rename may leave the selected primary readable
		 * without a durable directory entry. Under the exact CF-X observation,
		 * repersist identical bytes and its parent, without advancing the root
		 * or replacing the predecessor backup. Readability alone is not ACK. */
		if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
			|| !write_durable_image(primary, scan->base.bytes))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		return startup_checkpoint_reobserve(work, self, false, cf, end);
	}
	scan->next = scan->base;
	scan->next.header.file_txn_seq++;
	scan->next.header.published_at_usec = GetCurrentTimestamp();
	work->durable = work->op;
	work->durable.phase = CLUSTER_WAL_STARTUP_DURABLE;
	work->durable.generation = scan->next.header.file_txn_seq;
	successor = &work->durable.successor.snapshot;
	successor->identity = *self;
	successor->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN;
	successor->root_publish_seq = scan->next.header.file_txn_seq;
	successor->published_at_usec = scan->next.header.published_at_usec;
	successor->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN;
	successor->checkpoint_tli = successor->tail_tli = work->op.timeline;
	successor->checkpoint_source_kind = CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1;
	successor->checkpoint_lower_lsn = cf->checkPoint;
	successor->checkpoint_record_crc32c = scan->checkpoint_crc;
	successor->root_flags
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;
	successor->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
	successor->validated_tail_lsn_exclusive = end;
	successor->tail_last_record_lsn = cf->checkPoint;
	successor->tail_last_record_crc32c = scan->checkpoint_crc;
	work->durable.successor.publisher_node = node;
	work->durable.successor.publisher_incarnation = self->origin_owner_incarnation;
	work->durable.successor.refs.anchor_generation = anchor_ref.anchor_generation;
	memcpy(work->durable.successor.refs.anchor_sha256, anchor_ref.anchor_sha256, 32);
	memcpy(work->durable.successor.refs.claim_sha256, anchor_ref.claim_sha256, 32);
	result = cluster_wal_startup_prepare(&scan->next, node, &work->durable, &work->operation_stage);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_startup_install(&work->operation_stage);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	scan->next.startup[node].generation = work->operation_stage.generation;
	memcpy(scan->next.startup[node].sha256, work->operation_stage.sha256, 32);
	result = cluster_control_root_v3_encode(&scan->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_startup_read_locked(&scan->next, node, &work->durable);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = startup_checkpoint_reobserve(work, self, false, cf, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&scan->base, &scan->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	return startup_checkpoint_reobserve(work, self, true, cf, end);
}

static ClusterControlRootResult
startup_checkpoint_cleanup(StartupCheckpointWork *work, ClusterControlRootResult result)
{
	if (work->operation_stage.owner_pid != 0) {
		ClusterWalStartupStage stage = work->operation_stage;
		memset(&work->operation_stage, 0, sizeof(work->operation_stage));
		result = checkpoint_cleanup_result_merge(result, cluster_wal_startup_discard(&stage),
												 "discard_startup_operation");
	}
	return checkpoint_v2_cleanup(&work->scan, result);
}

ClusterControlRootResult
cluster_control_root_v3_startup_checkpoint(const ClusterControlRootIdentity *self,
										   const uint8 operation_uuid[16],
										   const ControlFileData *control, XLogRecPtr end,
										   ClusterWalStartupImage *out)
{
	StartupCheckpointWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(self, sizeof(*self), out, sizeof(*out))
				 || history_ranges_overlap(operation_uuid, 16, out, sizeof(*out))
				 || history_ranges_overlap(control, sizeof(*control), out, sizeof(*out));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || self == NULL || operation_uuid == NULL || control == NULL || out == NULL
		|| bytes_are_zero(operation_uuid, 16) || self->origin_node_id >= CLUSTER_MAX_NODES
		|| self->origin_node_id != cluster_node_id || self->origin_thread_id != cluster_node_id + 1
		|| control->state != DB_SHUTDOWNED || control->checkPoint == 0
		|| control->checkPointCopy.redo != control->checkPoint || end <= control->checkPoint
		|| control->backupStartPoint != 0 || control->backupEndPoint != 0
		|| control->backupEndRequired || control->minRecoveryPoint != 0
		|| control->minRecoveryPointTLI != 0 || control->wal_level < WAL_LEVEL_MINIMAL
		|| control->wal_level > WAL_LEVEL_LOGICAL || control->MaxConnections <= 0
		|| control->max_worker_processes < 0 || control->max_wal_senders < 0
		|| control->max_prepared_xacts < 0 || control->max_locks_per_xact <= 0
		|| cluster_cf_classify_buffer((const char *)control, sizeof(*control),
									  self->system_identifier)
			   != CLUSTER_CF_VALID)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (MyBackendType != B_STARTUP || CritSectionCount != 0 || !cluster_enabled
		|| !cluster_shared_config || !cluster_controlfile_shared_authority || !enableFsync
		|| ShutdownRequestPending || self->system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(self->storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->scan.purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	for (unsigned i = 0; i < lengthof(work->scan.wal_dirs); ++i)
		work->scan.wal_dirs[i] = -1;
	for (unsigned i = 0; i < lengthof(work->scan.wal_segments); ++i)
		work->scan.wal_segments[i] = -1;
	PG_TRY();
	{
		result = startup_checkpoint_publish(work, self, operation_uuid, control, end);
	}
	PG_CATCH();
	{
		(void)startup_checkpoint_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = startup_checkpoint_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && work->recovered_claim_owner != 0
		&& !startup_recovery_claim_current(work->recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = work->durable;
	pfree(work);
	return result;
}

/* PGRAC: INSTALL changes selection, not the certified successor bytes. Keep
 * the complete flat predecessor union and zero serving in the same root CAS.
 * A caller's saved DURABLE image is retry intent, never publication authority.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct StartupInstallWork {
	StartupCheckpointWork checkpoint;
	ControlRootImage input_root;
	ClusterWalHistoryImage history, observed_history;
	ClusterWalHistoryStage history_stage;
	bool already_installed;
} StartupInstallWork;

/* Archive the real cache-complete predecessor without turning it into a
 * clean close. The founder keeps the original claim and native WALR guard;
 * the immutable record still needs its exact claim, anchor and WAL tail. */
static ClusterControlRootResult
startup_install_record_locked(const StartupInstallWork *work, const ClusterWalHistoryRecord *record)
{
	const CheckpointV2Work *scan = &work->checkpoint.scan;
	const ClusterControlRootSnapshot *snapshot = &record->snapshot;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ClusterWalThreadClaimRefV2 claim_ref = { 0 };
	ClusterWalThreadClaimV2 claim;
	ClusterWalSourceRef source = { 0 };
	ClusterWalTailObservation tail;
	ControlFileData raw;
	ClusterControlRootResult result;
	const uint32 flags = CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
						 | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID;

	if (snapshot->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED)
		return closed_v2_record_locked(&scan->base, snapshot, &record->refs, &scan->old_view);
	if (snapshot->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
		|| !startup_recovery_claim_current(work->checkpoint.recovered_claim_owner)
		|| (snapshot->root_flags & flags) != flags
		|| snapshot->recovered_through_lsn_exclusive != snapshot->validated_tail_lsn_exclusive
		|| snapshot->recovered_tli != snapshot->tail_tli
		|| snapshot->recovered_last_record_lsn != snapshot->tail_last_record_lsn
		|| snapshot->recovered_last_record_crc32c != snapshot->tail_last_record_crc32c)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	claim_ref.identity = snapshot->identity;
	claim_ref.database_incarnation = scan->base.header.v2.database_incarnation;
	claim_ref.max_config_generation = scan->base.header.v2.config_generation;
	memcpy(claim_ref.claim_sha256, record->refs.claim_sha256, 32);
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &claim_ref, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	anchor.identity = snapshot->identity;
	anchor.database_incarnation = claim_ref.database_incarnation;
	anchor.max_config_generation = claim_ref.max_config_generation;
	anchor.anchor_generation = record->refs.anchor_generation;
	memcpy(anchor.anchor_sha256, record->refs.anchor_sha256, 32);
	memcpy(anchor.claim_sha256, record->refs.claim_sha256, 32);
	result = cluster_recovery_anchor_v2_read_locked(&anchor, &scan->old_view, &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_recovery_anchor_v2_thread_state(&anchor, snapshot, &raw);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* A recovered tail may contain many records after its native checkpoint.
	 * Retain that exact range; shutdown-only checkpoint/tail equality would
	 * invent a clean-close proof and discard the actual recovery input. */
	if (raw.checkPoint < snapshot->checkpoint_lower_lsn
		|| raw.checkPoint >= snapshot->validated_tail_lsn_exclusive
		|| raw.checkPointCopy.redo < snapshot->checkpoint_lower_lsn
		|| raw.checkPointCopy.redo > raw.checkPoint
		|| raw.checkPointCopy.ThisTimeLineID != snapshot->checkpoint_tli)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	source.claim = claim_ref;
	source.timeline = snapshot->checkpoint_tli;
	result = cluster_wal_tail_observe_checkpoint(
		cluster_wal_threads_dir, &source, wal_segment_size, snapshot->checkpoint_lower_lsn,
		snapshot->validated_tail_lsn_exclusive, raw.checkPoint, snapshot->checkpoint_record_crc32c,
		&tail);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& (tail.complete_end != snapshot->validated_tail_lsn_exclusive
			|| tail.last_record_start != snapshot->tail_last_record_lsn
			|| tail.last_record_crc != snapshot->tail_last_record_crc32c))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& !startup_recovery_claim_current(work->checkpoint.recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return result;
}

static ClusterControlRootResult
startup_install_history(StartupInstallWork *work, unsigned node)
{
	StartupCheckpointWork *check = &work->checkpoint;
	ClusterWalHistoryRecord predecessor = check->op.predecessor;
	ClusterControlRootResult result;
	uint32 position = 0;
	uint64 incarnation = predecessor.snapshot.identity.origin_owner_incarnation;

	if (!work->already_installed) {
		ClusterWalOriginInputs *inputs = palloc(sizeof(*inputs));
		result = cluster_wal_origin_inputs_read_locked(&work->input_root, node, inputs);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (!inputs->has_pending
				|| memcmp(&inputs->pending, &check->op, sizeof(check->op)) != 0)
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			else {
				work->history = inputs->history;
				predecessor = inputs->current;
			}
		}
		pfree(inputs);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	} else if (work->input_root.refs[node].history_generation != 0) {
		/* A completed retry proves the installed current/history below, not a
		 * no-longer-selected PGWG file that may be eligible for later GC. */
		result = cluster_wal_history_read_locked(&work->input_root, node, &work->history);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (work->history.count >= CLUSTER_WAL_HISTORY_MAX_RECORDS)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	while (position < work->history.count
		   && work->history.records[position].snapshot.identity.origin_owner_incarnation
				  < incarnation)
		++position;
	if (position < work->history.count
		&& work->history.records[position].snapshot.identity.origin_owner_incarnation
			   == incarnation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	/* Flatten only after retaining the entire selected old history. */
	predecessor.refs.history_generation = 0;
	memset(predecessor.refs.history_sha256, 0, 32);
	memmove(&work->history.records[position + 1], &work->history.records[position],
			(work->history.count - position) * sizeof(predecessor));
	work->history.records[position] = predecessor;
	++work->history.count;
	for (uint32 i = 0; i < work->history.count; ++i) {
		const ClusterWalHistoryRecord *record = &work->history.records[i];
		result = startup_install_record_locked(work, record);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
startup_install_history_matches(StartupInstallWork *work, const ControlRootImage *selected,
								unsigned node)
{
	uint8 *encoded = palloc(CLUSTER_WAL_HISTORY_MAX_BYTES);
	uint8 hash[32];
	size_t length;
	ClusterControlRootResult result
		= cluster_wal_history_read_locked(selected, node, &work->observed_history);
	/* A completed INSTALL retry must still consume the selected terminal
	 * files. Matching the manifest digest alone does not retain those inputs. */
	for (uint32 i = 0;
		 result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && i < work->observed_history.terminal_count;
		 i++) {
		ClusterWalTerminalImage terminal;
		result = cluster_wal_terminal_read_locked(selected, node, i, &terminal);
	}
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = cluster_control_root_v3_history_encode(selected, node, &work->history, encoded,
														&length);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (!control_root_sha256(encoded, length, hash))
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		else if (memcmp(hash, selected->refs[node].history_sha256, 32) != 0)
			result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	}
	pfree(encoded);
	return result;
}

static ClusterControlRootResult
startup_install_reobserve(StartupInstallWork *work, bool published)
{
	StartupCheckpointWork *check = &work->checkpoint;
	CheckpointV2Work *scan = &check->scan;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ControlFileData actual;
	ClusterControlRootResult result
		= startup_checkpoint_reobserve(check, &check->op.claim.identity, published, &scan->new_view,
									   check->op.successor.snapshot.validated_tail_lsn_exclusive);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	anchor.identity = check->op.claim.identity;
	anchor.database_incarnation = check->op.database_incarnation;
	anchor.max_config_generation = check->op.config_generation;
	anchor.anchor_generation = check->op.successor.refs.anchor_generation;
	memcpy(anchor.anchor_sha256, check->op.successor.refs.anchor_sha256, 32);
	memcpy(anchor.claim_sha256, check->op.successor.refs.claim_sha256, 32);
	result = cluster_recovery_anchor_v2_read_native_locked(&anchor, &scan->old_view, &actual);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return memcmp(&actual, &scan->new_view, sizeof(actual)) == 0
			   ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
			   : CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
}

static ClusterControlRootResult
startup_install_publish(StartupInstallWork *work, const ClusterWalStartupImage *expected)
{
	StartupCheckpointWork *check = &work->checkpoint;
	CheckpointV2Work *scan = &check->scan;
	const ClusterControlRootIdentity *self = &expected->claim.identity;
	unsigned node = self->origin_node_id;
	ClusterControlRootResult result;
	ControlRootStartupRefV3 reference;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ClusterWalThreadClaimV2 claim;
	uint8 encoded[CLUSTER_WAL_STARTUP_BYTES], uuid[16];
	XLogRecPtr end = expected->successor.snapshot.validated_tail_lsn_exclusive;
	ClusterWalPinResult pin;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	scan->cf_mode = ShareLock;
	result = read_control_version(self->storage_uuid, self->system_identifier, &scan->base,
								  &scan->old_view, &scan->before, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	work->already_installed = scan->base.startup[node].generation == 0;
	/* This copy is used only to validate the caller's old operation encoding
	 * and read its immutable history. It is not a root or an authority grant. */
	work->input_root = scan->base;
	if (work->already_installed) {
		ControlRootRecordRefsV2 refs = scan->base.refs[node];
		refs.history_generation = 0;
		memset(refs.history_sha256, 0, 32);
		if (!scan->base.present[node]
			|| memcmp(&scan->base.records[node], &expected->successor.snapshot,
					  sizeof(expected->successor.snapshot))
				   != 0
			|| memcmp(&refs, &expected->successor.refs, sizeof(refs)) != 0
			|| scan->base.publisher_node[node] != expected->successor.publisher_node
			|| scan->base.publisher_incarnation[node] != expected->successor.publisher_incarnation)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		work->input_root.records[node] = expected->predecessor.snapshot;
		work->input_root.refs[node] = expected->predecessor.refs;
		work->input_root.publisher_node[node] = expected->predecessor.publisher_node;
		work->input_root.publisher_incarnation[node] = expected->predecessor.publisher_incarnation;
	}
	result = cluster_control_root_v3_startup_encode(&work->input_root, node, expected, encoded,
													&reference);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!work->already_installed) {
		if (memcmp(&reference, &scan->base.startup[node], sizeof(reference)) != 0)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		result = cluster_wal_startup_read_locked(&scan->base, node, &check->op);
	} else {
		work->input_root.startup[node] = reference;
		result = cluster_control_root_v3_startup_decode(encoded, sizeof(encoded), &work->input_root,
														node, &check->op);
	}
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!startup_capture_recovery_owner(&scan->base, &check->op,
									   &check->recovered_claim_owner))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (check->op.config_generation != scan->base.header.v2.config_generation
		|| check->op.segment_size != wal_segment_size
		|| !startup_checkpoint_owner(check, self, end))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = startup_operation_formation(&scan->base, CLUSTER_WAL_STARTUP_INITIALIZING, true,
										 &check->op, &check->formation, check->recovered_claim_owner);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = startup_install_history(work, node);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->already_installed) {
		result = startup_install_history_matches(work, &scan->base, node);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	} else if (scan->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;

	scan->source_ref.claim.identity = *self;
	scan->source_ref.claim.database_incarnation = check->op.database_incarnation;
	scan->source_ref.claim.max_config_generation = check->op.config_generation;
	memcpy(scan->source_ref.claim.claim_sha256, check->op.successor.refs.claim_sha256, 32);
	scan->source_ref.timeline = check->op.timeline;
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &scan->source_ref.claim, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	anchor.identity = *self;
	anchor.database_incarnation = check->op.database_incarnation;
	anchor.max_config_generation = check->op.config_generation;
	anchor.anchor_generation = check->op.successor.refs.anchor_generation;
	memcpy(anchor.anchor_sha256, check->op.successor.refs.anchor_sha256, 32);
	memcpy(anchor.claim_sha256, check->op.successor.refs.claim_sha256, 32);
	result
		= cluster_recovery_anchor_v2_read_native_locked(&anchor, &scan->old_view, &scan->new_view);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (scan->new_view.state != DB_SHUTDOWNED
		|| scan->new_view.checkPoint != check->op.successor.snapshot.checkpoint_lower_lsn
		|| scan->new_view.checkPointCopy.redo != scan->new_view.checkPoint
		|| scan->new_view.minRecoveryPoint != 0 || scan->new_view.backupStartPoint != 0
		|| scan->new_view.backupEndPoint != 0 || scan->new_view.backupEndRequired)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	make_read_token(&scan->base, self->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&scan->thread_token);
	scan->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	pin = cluster_wal_retention_root_publish_begin_exact(&scan->thread_token, false, &scan->walr);
	if (pin != CLUSTER_WAL_PIN_OK)
		return pin == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
											: CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = checkpoint_v2_wal_verify(scan, self, &scan->new_view, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (scan->checkpoint_crc != check->op.successor.snapshot.checkpoint_record_crc32c)
		return CLUSTER_CONTROL_ROOT_BAD_RECORD_CRC;
	result = checkpoint_v2_input_observe(scan, &scan->new_view, end, scan->checkpoint_crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	scan->next = scan->base;
	if (!work->already_installed) {
		scan->next.header.file_txn_seq++;
		scan->next.header.published_at_usec = GetCurrentTimestamp();
		scan->next.records[node] = check->op.successor.snapshot;
		scan->next.refs[node] = check->op.successor.refs;
		scan->next.publisher_node[node] = check->op.successor.publisher_node;
		scan->next.publisher_incarnation[node] = check->op.successor.publisher_incarnation;
		memset(&scan->next.startup[node], 0, sizeof(scan->next.startup[node]));
		if (!pg_strong_random(uuid, sizeof(uuid)))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		result = cluster_wal_history_prepare(&scan->next, node, &work->history,
											 scan->next.header.file_txn_seq, uuid,
											 &work->history_stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		scan->next.refs[node].history_generation = work->history_stage.generation;
		memcpy(scan->next.refs[node].history_sha256, work->history_stage.sha256, 32);
		result = cluster_control_root_v3_encode(&scan->next);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	scan->cf_mode = ExclusiveLock;
	result = startup_install_reobserve(work, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!work->already_installed) {
		result = cluster_wal_history_install(&work->history_stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	result = startup_install_history_matches(work, &scan->next, node);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = startup_install_reobserve(work, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->already_installed) {
		char primary[MAXPGPATH];
		if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
			|| !write_durable_image(primary, scan->base.bytes))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
	} else if (!publish_updated_image(&scan->base, &scan->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = startup_install_reobserve(work, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	return startup_install_history_matches(work, &scan->next, node);
}

static ClusterControlRootResult
startup_install_cleanup(StartupInstallWork *work, ClusterControlRootResult result)
{
	if (work->history_stage.owner_pid != 0) {
		ClusterWalHistoryStage stage = work->history_stage;
		memset(&work->history_stage, 0, sizeof(work->history_stage));
		result = checkpoint_cleanup_result_merge(result, cluster_wal_history_discard(&stage),
												 "discard_installed_history");
	}
	return startup_checkpoint_cleanup(&work->checkpoint, result);
}

ClusterControlRootResult
cluster_control_root_v3_startup_install_writer(const ClusterWalStartupImage *expected,
											   ClusterWalSourceRef *out)
{
	StartupInstallWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || expected == NULL || out == NULL || expected->phase != CLUSTER_WAL_STARTUP_DURABLE
		|| (expected->input_kind != CLUSTER_WAL_STARTUP_CLEAN
			&& expected->input_kind != CLUSTER_WAL_STARTUP_INITIALIZED
			&& expected->input_kind != CLUSTER_WAL_STARTUP_RECOVERED)
		|| expected->claim.identity.origin_node_id != cluster_node_id
		|| expected->claim.identity.origin_node_id >= CLUSTER_MAX_NODES
		|| expected->claim.identity.origin_node_id < 0
		|| expected->claim.identity.origin_thread_id != cluster_node_id + 1)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (MyBackendType != B_STARTUP || CritSectionCount != 0 || !cluster_enabled
		|| !cluster_shared_config || !cluster_controlfile_shared_authority || !enableFsync
		|| ShutdownRequestPending
		|| expected->claim.identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(expected->claim.identity.storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->checkpoint.scan.purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	for (unsigned i = 0; i < lengthof(work->checkpoint.scan.wal_dirs); ++i)
		work->checkpoint.scan.wal_dirs[i] = -1;
	for (unsigned i = 0; i < lengthof(work->checkpoint.scan.wal_segments); ++i)
		work->checkpoint.scan.wal_segments[i] = -1;
	PG_TRY();
	{
		result = startup_install_publish(work, expected);
	}
	PG_CATCH();
	{
		(void)startup_install_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = startup_install_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& work->checkpoint.recovered_claim_owner != 0
		&& !startup_recovery_claim_current(work->checkpoint.recovered_claim_owner))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = work->checkpoint.scan.source_ref;
	pfree(work);
	return result;
}

/* PGRAC: a serving successor's later checkpoint discharges only typed
 * checkpoint-less inputs. No normal history is pruned and no WAL is deleted.
 * Transfer parameter floors/FPW evidence before deselecting their certificate,
 * with the new anchor and history selected by the same exact root CAS.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
checkpoint_terminal_collect(CheckpointV2Work *work, unsigned node)
{
	ClusterWalHistoryImage *history;
	ClusterWalStartupObservation *limits = &work->terminal_obligations;
	const ClusterControlRootIdentity *self = &work->base.records[node].identity;
	ClusterControlRootResult result;
	uint32 kept = 0;

	if (work->format_version != 3 || work->base.refs[node].history_generation == 0)
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	if (work->base.startup[node].generation != 0)
		return CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
	work->checkpoint_history = history = palloc0(sizeof(*history));
	result = cluster_wal_history_read_locked(&work->base, node, history);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	for (uint32 i = 0; i < history->terminal_count; i++) {
		ClusterWalTerminalImage terminal;
		const ClusterControlRootIdentity *failed;
		result = cluster_wal_terminal_read_locked(&work->base, node, i, &terminal);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		failed = &terminal.initialization.claim.identity;
		if (!rejoin_terminal_namespace_equal(self, failed)
			|| self->origin_owner_incarnation <= failed->origin_owner_incarnation
			|| self->root_lineage_seq < failed->root_lineage_seq) {
			history->terminals[kept++] = history->terminals[i];
			continue;
		}
		/* The selected decoder checked the preserved real predecessor and
		 * terminal-only whitelist. Its producer already closed native effects;
		 * a later serving writer proves rejoin, not elapsed time or W2 intent. */
#define TERMINAL_MAX(field) limits->field = Max(limits->field, terminal.observation.field)
		TERMINAL_MAX(max_connections);
		TERMINAL_MAX(max_worker_processes);
		TERMINAL_MAX(max_wal_senders);
		TERMINAL_MAX(max_prepared_xacts);
		TERMINAL_MAX(max_locks_per_xact);
#undef TERMINAL_MAX
		limits->fpw_disabled |= terminal.observation.fpw_disabled;
		work->checkpoint_history_changed = true;
	}
	memset(&history->terminals[kept], 0,
		   (history->terminal_count - kept) * sizeof(history->terminals[0]));
	history->terminal_count = kept;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
checkpoint_v2_publish_work(CheckpointV2Work *work, const ClusterControlRootIdentity *self,
						   const ControlFileData *cf, XLogRecPtr end, uint64 epoch)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken actual;
	ClusterControlRootSnapshot *record;
	ClusterRecoveryAnchorV2 anchor;
	ClusterWalPinResult walr_result;
	uint8 uuid[16];
	uint32 crc;
	int index = self->origin_thread_id - 1;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = read_thread_version(self, &work->base, &work->old_view, &work->before,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| work->old_view.state != DB_IN_PRODUCTION)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->purpose == CHECKPOINT_V3_RECOVERY_ONLINE) {
		if ((work->base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			 && work->base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)
			|| (work->base.header.v2.serving[cluster_node_id / 64]
				& (UINT64_C(1) << (cluster_node_id % 64))) != 0)
			return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
		if (work->recovery_writer.ref.claim.database_incarnation
				!= work->base.header.v2.database_incarnation
			|| work->recovery_writer.ref.claim.max_config_generation
				   != work->base.header.v2.config_generation
			|| memcmp(work->recovery_writer.ref.claim.claim_sha256,
					  work->base.refs[index].claim_sha256, 32) != 0)
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	} else if (work->base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			   || (work->base.header.v2.serving[cluster_node_id / 64]
				   & (UINT64_C(1) << (cluster_node_id % 64))) == 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX || record->root_publish_seq == UINT64_MAX
		|| work->base.refs[index].anchor_generation == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	if (cf->checkPointCopy.ThisTimeLineID != record->checkpoint_tli
		|| cf->checkPointCopy.PrevTimeLineID != work->old_view.checkPointCopy.PrevTimeLineID
		|| cf->checkPointCopy.redo <= work->old_view.checkPointCopy.redo
		|| cf->checkPoint <= work->old_view.checkPoint || end < record->validated_tail_lsn_exclusive
		|| cf->minRecoveryPoint != work->old_view.minRecoveryPoint
		|| cf->minRecoveryPointTLI != work->old_view.minRecoveryPointTLI
		|| cf->unloggedLSN < work->old_view.unloggedLSN || cf->wal_level != work->old_view.wal_level
		|| cf->wal_log_hints != work->old_view.wal_log_hints
		|| cf->track_commit_timestamp != work->old_view.track_commit_timestamp)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	/* A native checkpoint closes this writer's DATA/SIDE duty, not the
	 * other sources' ancestry. Until their exact dependency owner supplies
	 * a qualified advance, retain the old physical lower in v3. No scalar
	 * supplied by the checkpoint caller authorizes GC. */
	if (work->format_version >= 3)
		work->retained_lower = record->checkpoint_lower_lsn;
	result = checkpoint_terminal_collect(work, index);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->source_ref.claim.identity = record->identity;
	work->source_ref.claim.database_incarnation = work->base.header.v2.database_incarnation;
	work->source_ref.claim.max_config_generation = work->base.header.v2.config_generation;
	memcpy(work->source_ref.claim.claim_sha256, work->base.refs[index].claim_sha256, 32);
	work->source_ref.timeline = record->checkpoint_tli;
	make_read_token(&work->base, self->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->thread_token);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;

	memset(&anchor, 0, sizeof(anchor));
	anchor.identity = *self;
	anchor.database_incarnation = work->base.header.v2.database_incarnation;
	anchor.config_generation = work->base.header.v2.config_generation;
	anchor.anchor_generation = work->base.refs[index].anchor_generation + 1;
	memcpy(anchor.claim_sha256, work->base.refs[index].claim_sha256, 32);
	anchor.state = cf->state;
	anchor.write_time = cf->time;
	anchor.checkpoint = cf->checkPoint;
	anchor.checkpoint_copy = cf->checkPointCopy;
	if (work->format_version == 3) {
		ClusterRelmapCheckpointWindow window;

		/* Existing D window and A recovered-owner scope are independent
		 * inputs to the same verified anchor/CAS operation. */
		if (!bytes_are_zero(work->native_window, 160)
			&& (!cluster_relmap_checkpoint_window_decode_v1(
					work->native_window, &cf->checkPointCopy, cf->checkPoint, end, self,
					anchor.database_incarnation, &window)
				|| window.epoch != epoch
				|| window.boot_incarnation != cluster_qvotec_get_self_incarnation()))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		memcpy(anchor.native_window, work->native_window, 160);
	}
	anchor.unlogged_lsn = cf->unloggedLSN;
	anchor.min_recovery_point = cf->minRecoveryPoint;
	anchor.min_recovery_tli = cf->minRecoveryPointTLI;
	/* A normal checkpoint alone cannot prove every old parameter requirement
	 * retired. Keep the prior thread obligation; the explicit WAL/recovery
	 * coverage producer owns any later retirement, not current shared GUCs.
	 */
	/* These three are modes, not capacity bounds; a change needs the separate
	 * PARAMETER_CHANGE producer and was refused above. Never OR in capability.
	 */
	anchor.wal_log_hints = cf->wal_log_hints;
	anchor.track_commit_timestamp = cf->track_commit_timestamp;
	anchor.wal_level = cf->wal_level;
	anchor.max_connections = Max(cf->MaxConnections, work->old_view.MaxConnections);
	anchor.max_worker_processes
		= Max(cf->max_worker_processes, work->old_view.max_worker_processes);
	anchor.max_wal_senders = Max(cf->max_wal_senders, work->old_view.max_wal_senders);
	anchor.max_prepared_xacts = Max(cf->max_prepared_xacts, work->old_view.max_prepared_xacts);
	anchor.max_locks_per_xact = Max(cf->max_locks_per_xact, work->old_view.max_locks_per_xact);
#define TERMINAL_BOUND(field)                                                                      \
	anchor.field = Max(anchor.field, (int32)work->terminal_obligations.field)
	TERMINAL_BOUND(max_connections);
	TERMINAL_BOUND(max_worker_processes);
	TERMINAL_BOUND(max_wal_senders);
	TERMINAL_BOUND(max_prepared_xacts);
	TERMINAL_BOUND(max_locks_per_xact);
#undef TERMINAL_BOUND
	if (!pg_strong_random(uuid, sizeof(uuid)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	uuid[6] = (uuid[6] & 0x0f) | 0x40;
	uuid[8] = (uuid[8] & 0x3f) | 0x80;
	result = cluster_recovery_anchor_v2_prepare(&anchor, uuid, &work->stage);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	walr_result
		= cluster_wal_retention_root_publish_begin_exact(&work->thread_token, false, &work->walr);
	if (walr_result != CLUSTER_WAL_PIN_OK)
		return walr_result == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
													: CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = checkpoint_v2_wal_verify(work, self, cf, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	crc = work->checkpoint_crc;
	result = checkpoint_v2_input_observe(work, cf, end, crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ExclusiveLock;
	result = read_thread_version(self, &work->next, &work->new_view, &actual, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!checkpoint_v2_wal_paths_current(work, self)
		|| !checkpoint_owner_current(self, epoch, cf->checkPointCopy.ThisTimeLineID, end,
									 work->serving_admitted, NULL, work->recovery_scope,
									 &work->recovery_writer))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!file_token_equal(&work->before, &actual))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = checkpoint_v2_input_observe(work, cf, end, crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_recovery_anchor_v2_install(&work->stage);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_recovery_anchor_v2_read_locked(&work->stage.ref, &work->old_view,
													&work->new_view);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	record = &work->next.records[index];
	record->checkpoint_tli = cf->checkPointCopy.ThisTimeLineID;
	record->checkpoint_source_kind = CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1;
	record->checkpoint_lower_lsn = work->retained_lower != InvalidXLogRecPtr
									   ? work->retained_lower
									   : cf->checkPointCopy.redo;
	record->checkpoint_record_crc32c = crc;
	record->root_flags
		|= CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;
	if (work->terminal_obligations.fpw_disabled)
		record->root_flags |= CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF;
	record->tail_tli = record->checkpoint_tli;
	record->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
	record->validated_tail_lsn_exclusive = end;
	record->tail_last_record_lsn = cf->checkPoint;
	record->tail_last_record_crc32c = crc;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE;
	work->next.publisher_incarnation[index] = self->origin_owner_incarnation;
	work->next.publisher_node[index] = self->origin_node_id;
	work->next.refs[index].anchor_generation = work->stage.ref.anchor_generation;
	memcpy(work->next.refs[index].anchor_sha256, work->stage.ref.anchor_sha256, 32);
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	if (work->checkpoint_history_changed) {
		result = cluster_wal_history_prepare(&work->next, index, work->checkpoint_history,
											 work->next.header.file_txn_seq, uuid,
											 &work->checkpoint_history_stage);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_history_install(&work->checkpoint_history_stage);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next.refs[index].history_generation = work->checkpoint_history_stage.generation;
		memcpy(work->next.refs[index].history_sha256, work->checkpoint_history_stage.sha256, 32);
	}
	result = encode_extended_image(&work->next, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!checkpoint_v2_wal_paths_current(work, self)
		|| !checkpoint_owner_current(self, epoch, cf->checkPointCopy.ThisTimeLineID, end,
									 work->serving_admitted, NULL, work->recovery_scope,
									 &work->recovery_writer))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = checkpoint_v2_input_observe(work, cf, end, crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(self, &work->base, &work->new_view, &work->after,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (work->checkpoint_history_changed) {
		work->checkpoint_history_check = palloc0(sizeof(*work->checkpoint_history_check));
		result
			= cluster_wal_history_read_locked(&work->base, index, work->checkpoint_history_check);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		if (memcmp(work->checkpoint_history_check, work->checkpoint_history,
				   sizeof(*work->checkpoint_history))
			!= 0)
			return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	}
	if (!checkpoint_v2_wal_paths_current(work, self)
		|| !checkpoint_owner_current(self, epoch, cf->checkPointCopy.ThisTimeLineID, end,
									 work->serving_admitted, NULL, work->recovery_scope,
									 &work->recovery_writer))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = checkpoint_v2_input_observe(work, cf, end, crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* PGRAC: root is already durable and exactly reread. This compatibility
	 * output cannot roll it back, nor does it authorize native startup. Keep
	 * CF-X until the selected view and its directory entry are durable. */
	return cluster_cf_control_projection_write_locked(&work->new_view);
}

static ClusterControlRootResult
checkpoint_v2_publish(CheckpointV2Purpose purpose, const ClusterControlRootIdentity *self,
					  const ControlFileData *thread_control, XLogRecPtr checkpoint_end,
					  ClusterControlRootSnapshot *out, ClusterControlRootFileToken *out_token,
					  ControlFileData *out_control, uint16 version,
					  const struct ClusterRecoveryCheckpointScopeV1 *recovery_scope,
					  const uint8 native_window[160])
{
	CheckpointV2Work *work;
	ClusterControlRootResult result;
	uint64 epoch;
	bool pending = false;
	ClusterWalWriterToken recovery_writer;

	if (out_control != NULL && out_control == thread_control)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out_control != NULL)
		memset(out_control, 0, sizeof(*out_control));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (self == NULL || thread_control == NULL || out == NULL || out_token == NULL
		|| out_control == NULL || !cluster_shared_config || !AmCheckpointerProcess() || !enableFsync
		|| self->origin_thread_id == 0 || self->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| ((purpose == CHECKPOINT_V3_RECOVERY_ONLINE) != (recovery_scope != NULL))
		|| (purpose == CHECKPOINT_V3_RECOVERY_ONLINE && version != 3)
		|| thread_control->state
			   != (purpose == CHECKPOINT_V2_SHUTDOWN_EVIDENCE ? DB_SHUTDOWNED : DB_IN_PRODUCTION)
		|| (purpose == CHECKPOINT_V2_SHUTDOWN_EVIDENCE
			&& thread_control->checkPointCopy.redo != thread_control->checkPoint)
		|| thread_control->backupStartPoint != 0 || thread_control->backupEndPoint != 0
		|| thread_control->backupEndRequired || thread_control->checkPoint == 0
		|| thread_control->wal_level < WAL_LEVEL_MINIMAL
		|| thread_control->wal_level > WAL_LEVEL_LOGICAL || thread_control->MaxConnections <= 0
		|| thread_control->max_worker_processes < 0 || thread_control->max_wal_senders < 0
		|| thread_control->max_prepared_xacts < 0 || thread_control->max_locks_per_xact <= 0
		|| thread_control->checkPointCopy.redo == 0
		|| thread_control->checkPointCopy.redo > thread_control->checkPoint
		|| checkpoint_end <= thread_control->checkPoint
		|| self->system_identifier != GetSystemIdentifier()
		|| thread_control->system_identifier != self->system_identifier
		|| cluster_cf_classify_buffer((const char *)thread_control, sizeof(*thread_control),
									  self->system_identifier)
			   != CLUSTER_CF_VALID)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* Never invert an outer CF hold into WALR acquisition. */
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	epoch = cluster_epoch_get_current();
	memset(&recovery_writer, 0, sizeof(recovery_writer));
	if (recovery_scope != NULL
		&& !cluster_recovery_checkpoint_current_v1(recovery_scope, &recovery_writer))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!checkpoint_owner_current(self, epoch, thread_control->checkPointCopy.ThisTimeLineID,
								  checkpoint_end, false, &pending, recovery_scope, &recovery_writer))
		return pending ? CLUSTER_CONTROL_ROOT_ADMISSION_PENDING
					   : CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	work = palloc0(sizeof(*work));
	work->serving_admitted = true;
	work->purpose = purpose;
	work->format_version = version;
	if (native_window != NULL)
		memcpy(work->native_window, native_window, sizeof(work->native_window));
	work->recovery_scope = recovery_scope;
	work->recovery_writer = recovery_writer;
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i)
		work->wal_dirs[i] = -1;
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i)
		work->wal_segments[i] = -1;
	PG_TRY();
	{
		result = checkpoint_v2_publish_work(work, self, thread_control, checkpoint_end, epoch);
	}
	PG_CATCH();
	{
		(void)checkpoint_v2_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = checkpoint_v2_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out = work->base.records[self->origin_thread_id - 1];
		*out_token = work->after;
		*out_control = work->new_view;
		if (version >= 3)
			cluster_wal_thread_checkpoint_observed_v1(out, out_control->checkPointCopy.redo);
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_checkpoint_publish(const ClusterControlRootIdentity *self,
										   const ControlFileData *thread_control,
										   XLogRecPtr checkpoint_end,
										   ClusterControlRootSnapshot *out,
										   ClusterControlRootFileToken *out_token,
										   ControlFileData *out_control)
{
	return checkpoint_v2_publish(CHECKPOINT_V2_ONLINE, self, thread_control, checkpoint_end, out,
								 out_token, out_control, 2, NULL, NULL);
}

/* PGRAC: shutdown WAL and anchor evidence precede, but never substitute for,
 * the exact protocol/member clean-close publication. Root lifecycle and all
 * generic native projections stay OPEN until that separate owner completes.
 * Author: SqlRush <sqlrush@gmail.com> */
ClusterControlRootResult
cluster_control_root_v2_shutdown_checkpoint_publish(const ClusterControlRootIdentity *self,
													const ControlFileData *thread_control,
													XLogRecPtr checkpoint_end,
													ClusterControlRootSnapshot *out,
													ClusterControlRootFileToken *out_token,
													ControlFileData *out_control)
{
	return checkpoint_v2_publish(CHECKPOINT_V2_SHUTDOWN_EVIDENCE, self, thread_control,
								 checkpoint_end, out, out_token, out_control, 2, NULL, NULL);
}

/* PGRAC: failure input is a purpose-bound root transition, not a v1 patch
 * or permission inferred from a dead bitmap. All borrowed evidence remains
 * owned by the caller until our confirmed lock cleanup.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct FailureInputCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	ClusterRecoverySerialRequest request;
	ClusterRecoverySerialGuard serial;
	ClusterWalSourceRef restart;
	ClusterWalRootPublishGuard *walr;
	int pid, node, publisher_node;
	uint64 epoch, generation, boot, system_identifier;
	uint64 publisher_incarnation, min_dead_us;
	uint16 format_version;
	bool recovery, self, tail, captured, waited;
} FailureInputCfWait;

typedef struct FailureSelfCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	ClusterRecoverySerialRequest request;
	ClusterWalSourceRef restart;
	ClusterWalRootPublishGuard *walr;
	int pid, node, publisher_node;
	uint64 epoch, generation, boot, system_identifier;
	uint64 publisher_incarnation, min_dead_us;
	uint16 format_version;
	bool recovery, captured, waited;
} FailureSelfCfWait;

typedef struct FailureInputV2Work {
	uint16 format_version;
	ControlRootImage base;
	ControlRootImage next;
	ControlFileData control;
	ClusterControlRootReadToken token;
	ClusterWalRootPublishGuard *walr;
	ClusterRecoverySerialGuard serial;
	ClusterWalSourceRef source_ref;
	ClusterWalTailObservation tail;
	LOCKMODE cf_mode;
	int32 publisher_node;
	uint64 publisher_incarnation;
	/* PGRAC (S9P2-05): founder self-seal of this node's own crashed
	 * generation -- no external fence and no IR (self_predecessor_authorized). */
	bool self;
	uint64 self_min_dead_us;
	ClusterWalSourceRef self_restart;
	FailureSelfCfWait self_cf_wait;
	FailureInputCfWait input_cf_wait;
	/* Process-local cold caller parameters; never a request/ROOT identity. */
	bool caller_owns_cf_retry;
	uint64 deadline_ns;
} FailureInputV2Work;

static bool
failure_input_deadline_current(const FailureInputV2Work *work)
{
	struct timespec now;
	uint64 ns;

	if (!work->caller_owns_cf_retry || work->deadline_ns == 0)
		return true;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0 || now.tv_sec < 0 || now.tv_nsec < 0
		|| now.tv_nsec >= NS_PER_S || (uint64)now.tv_sec > (UINT64_MAX - NS_PER_S) / NS_PER_S)
		return false;
	ns = (uint64)now.tv_sec * NS_PER_S + (uint64)now.tv_nsec;
	return ns < work->deadline_ns;
}

/*
 * PGRAC (S9P2-05, PU-D-5): after every instance failed, the founder seals
 * its own previous generation without isolating that old incarnation
 * externally.  The evidence: this is the startup process of a postmaster
 * holding PostgreSQL's data-directory interlock; the quorum admitted this
 * boot's strictly newer incarnation of the node as a MEMBER; this boot's
 * pre-heartbeat voting snapshot shows the old incarnation on every disk with
 * a last heartbeat older than both the death threshold and the write lease;
 * and the bootstrap-validated restart input names exactly this root's claim.
 * Residual risk (same node id restarted elsewhere while the old instance,
 * partitioned, still writes) is a deployment limit.  Author: SqlRush
 * <sqlrush@gmail.com>
 */
static bool
self_predecessor_authorized(const ClusterRecoverySerialRequest *request,
							const FailureInputV2Work *work)
{
	ClusterQvotecPriorExitObservation death;
	ClusterWalSourceRef restart;
	uint64 self = cluster_qvotec_get_self_incarnation();
	int index = (int)request->duty.origin_thread_id - 1;

	if (MyBackendType != B_STARTUP || ShutdownRequestPending
		|| cluster_node_id != work->publisher_node || self == 0
		|| self != work->publisher_incarnation || request->duty.origin_node_id != cluster_node_id
		|| request->duty.origin_thread_id != (uint16)(cluster_node_id + 1)
		|| self <= request->duty.origin_owner_incarnation || !cluster_qvotec_in_quorum()
		|| cluster_membership_get_state(cluster_node_id) != CLUSTER_MEMBER_MEMBER
		|| cluster_membership_get_last_admitted_incarnation(cluster_node_id) != self
		|| !cluster_wal_thread_restart_v2_ref(&restart)
		|| memcmp(&restart, &work->self_restart, sizeof(restart)) != 0
		|| !cluster_control_root_identity_equal(&restart.claim.identity, &request->duty))
		return false;
	/* Once the root is read, the restart input is exactly its claim. */
	if (work->base.header.file_txn_seq != 0
		&& (memcmp(restart.claim.claim_sha256, work->base.refs[index].claim_sha256, 32) != 0
			|| restart.claim.database_incarnation != work->base.header.v2.database_incarnation
			|| restart.claim.max_config_generation != work->base.header.v2.config_generation
			|| restart.timeline != work->base.records[index].checkpoint_tli))
		return false;
	return cluster_qvotec_prior_death_observe(
		(uint32)cluster_node_id, request->duty.origin_owner_incarnation, self,
		(uint64)GetCurrentTimestamp(), work->self_min_dead_us, &death);
}

static bool
failure_v2_authorized(const ClusterRecoverySerialRequest *request, const FailureInputV2Work *work)
{
	ClusterRecoveryDutyDigest digest;
	PgracExternalFenceDenyReason reason;
	uint32 count;
	bool original_owner = false;

	if (!failure_input_deadline_current(work))
		return false;
	if (work->self)
		return self_predecessor_authorized(request, work);
	if (cluster_node_id != work->publisher_node
		|| cluster_qvotec_get_self_incarnation() != work->publisher_incarnation
		|| work->publisher_incarnation == 0
		|| (work->publisher_node == request->duty.origin_node_id
			&& work->publisher_incarnation == request->duty.origin_owner_incarnation)
		|| !cluster_recovery_duty_digest_for_claim(&request->duty, true, &digest)
		|| cluster_formation_witness_revalidate_nowait(request->formation)
			   != CLUSTER_FORMATION_WITNESS_READY
		|| !cluster_external_fence_need_set_revalidate_nowait(request->fence_need_set,
															  request->formation, &reason)
		|| !cluster_external_fence_revalidate_set_nowait(
			request->fence_admission_set, request->fence_need_set, request->formation, &reason))
		return false;
	count = cluster_external_fence_need_set_count(request->fence_need_set);
	if (count == 0 || count > CLUSTER_MAX_NODES)
		return false;
	for (uint32 i = 0; i < count; i++) {
		const PgracExternalFenceNeedV1 *need
			= cluster_external_fence_need_set_at(request->fence_need_set, i);

		if (need == NULL || need->system_identifier != request->duty.system_identifier
			|| memcmp(&need->canonical_duty_digest, &digest, sizeof(digest)) != 0)
			return false;
		if (need->victim_node_id == request->duty.origin_node_id
			&& need->victim_incarnation == request->duty.origin_owner_incarnation)
			original_owner = true;
	}
	return original_owner;
}

static ClusterControlRootResult
failure_v2_cleanup(FailureInputV2Work *work, ClusterControlRootResult result)
{
	if (work->cf_mode != NoLock) {
		LOCKMODE mode = work->cf_mode;

		work->cf_mode = NoLock;
		result = release_cf(mode, result);
	}
	if ((work->serial.held || work->serial.release_uncertain)
		&& cluster_recovery_serial_release(&work->serial)
			   != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED)
		result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (work->walr != NULL
		&& cluster_wal_retention_root_publish_end(&work->walr) != CLUSTER_WALR_RELEASE_CONFIRMED)
		result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (result == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
		ereport(
			FATAL,
			(errcode(work->caller_owns_cf_retry ? ERRCODE_CLUSTER_RECOVERY_OWNER_CONFLICT
												: ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
			 errmsg("failed-thread input publisher could not confirm lock release"),
			 errhint("Keep the failed thread closed until recovery ownership is re-established.")));
	return result;
}

/* PGRAC: the initializer inspection owns no new authority. WALR and the
 * purpose-bound IR remain borrowed from the existing recovery worker. Never
 * scan WAL while holding CF, nor return a stale observation after releasing it.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct InitializerObserveWork {
	ControlRootImage root;
	ControlRootImage native_root;
	ClusterControlRecoverySubject subject;
	ClusterWalInitializerInput input;
	bool cf_held;
} InitializerObserveWork;

static bool
initializer_owner_current(ClusterRecoverySerialGuard *serial, ClusterWalRetentionPin *pin)
{
	ClusterRecoveryDutyDigest digest;
	uint32 count;
	bool original_owner = false;

	if (cluster_recovery_serial_initializer_revalidate(serial) != CLUSTER_RECOVERY_SERIAL_CURRENT
		|| cluster_wal_retention_pin_revalidate(pin) != CLUSTER_WAL_PIN_OK || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_MAX_NODES || cluster_qvotec_get_self_incarnation() == 0
		|| (cluster_node_id == serial->duty.origin_node_id
			&& cluster_qvotec_get_self_incarnation() == serial->duty.origin_owner_incarnation)
		|| !cluster_recovery_duty_digest_for_claim(&serial->duty, true, &digest))
		return false;
	count = cluster_external_fence_need_set_count(serial->fence_need_set);
	if (count == 0 || count > CLUSTER_MAX_NODES)
		return false;
	for (uint32 i = 0; i < count; i++) {
		const PgracExternalFenceNeedV1 *need
			= cluster_external_fence_need_set_at(serial->fence_need_set, i);
		if (need == NULL || need->system_identifier != serial->duty.system_identifier
			|| memcmp(&need->canonical_duty_digest, &digest, sizeof(digest)) != 0)
			return false;
		if (need->victim_node_id == serial->duty.origin_node_id
			&& need->victim_incarnation == serial->duty.origin_owner_incarnation)
			original_owner = true;
	}
	return original_owner;
}

static ClusterControlRootResult
initializer_observe_locked(ClusterRecoverySerialGuard *serial, ClusterWalRetentionPin *pin,
						   InitializerObserveWork *work)
{
	ClusterControlRootResult result;
	uint8 uuid[16];

	if (!initializer_owner_current(serial, pin))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!current_storage_uuid(uuid) || memcmp(uuid, serial->duty.storage_uuid, sizeof(uuid)) != 0)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	result = storage_contract_check(uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!cluster_cf_lock(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_held = true;
	if (!cluster_cf_held_is_clusterwide(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = read_recovery_subject_locked(serial->duty.origin_thread_id, uuid,
										  serial->duty.system_identifier, &serial->duty,
										  &work->root, &work->subject);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->subject.kind != CLUSTER_CONTROL_RECOVERY_PENDING_INITIALIZER
		|| memcmp(&serial->pending, &work->subject.pending, sizeof(serial->pending)) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	return initializer_owner_current(serial, pin) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
												  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

static ClusterControlRootResult
initializer_inspect(ClusterRecoverySerialGuard *serial, ClusterWalRetentionPin *pin,
					ClusterWalInitializerInput *out, bool native_census)
{
	InitializerObserveWork *work;
	ClusterWalSourceRef ref = { 0 };
	ClusterControlRootResult result;
	uint8 claim[CLUSTER_WAL_CLAIM_V2_BYTES];
	bool alias = history_ranges_overlap(serial, sizeof(*serial), out, sizeof(*out));

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (alias)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	if (!cluster_shared_config || !cluster_enabled || !cluster_controlfile_shared_authority
		|| serial == NULL || pin == NULL || serial->mode != CLUSTER_RECOVERY_SERIAL_INITIALIZER
		|| !cluster_control_pending_token_matches(&serial->pending, &serial->duty)
		|| !cluster_recovery_duty_key_valid_for_claim(&serial->duty, true)
		|| serial->duty.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		result = initializer_observe_locked(serial, pin, work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = cluster_wal_startup_read_locked(&work->root, serial->duty.origin_node_id,
													 &work->input.startup);
		if (work->cf_held) {
			work->cf_held = false;
			result = release_cf(ShareLock, result);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			const ClusterWalStartupImage *op = &work->input.startup;
			ref.claim.identity = op->claim.identity;
			ref.claim.database_incarnation = op->database_incarnation;
			ref.claim.max_config_generation = op->config_generation;
			ref.timeline = op->timeline;
			result = cluster_wal_claim_v2_encode(&op->claim, claim);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& !control_root_sha256(claim, sizeof(claim), ref.claim.claim_sha256))
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& !initializer_owner_current(serial, pin))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				result
					= cluster_wal_startup_observe(cluster_wal_threads_dir, &ref, op->segment_size,
												  op->first_segment_lsn, &work->input.observation);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && native_census
			&& work->input.observation.checkpoint_records == 0
			&& work->input.observation.unsupported_records == 0) {
			ClusterControlRootFileToken file;
			ControlFileData *native = &work->input.native_input;
			result = initializer_observe_locked(serial, pin, work);
			if (result == 0)
				result = read_thread_input(&work->input.startup.predecessor.snapshot.identity,
										   &work->native_root, native, &file, 3, true);
			if (result == 0
				&& (memcmp(work->native_root.bytes, work->root.bytes,
						   CLUSTER_CONTROL_ROOT_FILE_BYTES)
						!= 0
					|| native->state != DB_SHUTDOWNED || native->minRecoveryPoint != 0
					|| native->backupStartPoint != 0 || native->backupEndPoint != 0
					|| native->backupEndRequired))
				result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			if (work->cf_held) {
				work->cf_held = false;
				result = release_cf(ShareLock, result);
			}
			if (result == 0 && !initializer_owner_current(serial, pin))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			if (result == 0)
				result = cluster_control_native_side_observe(cluster_shared_data_dir,
															 serial->duty.origin_node_id, native,
															 &work->input.native);
			if (result == 0)
				work->input.native_observed = true;
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = initializer_observe_locked(serial, pin, work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			ClusterWalStartupObservation current;
			const ClusterWalStartupImage *op = &work->input.startup;
			result = cluster_wal_startup_observe(cluster_wal_threads_dir, &ref, op->segment_size,
												 op->first_segment_lsn, &current);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
				&& memcmp(&current, &work->input.observation, sizeof(current)) != 0)
				result = CLUSTER_CONTROL_ROOT_COPY_DIVERGENT;
		}
	}
	PG_CATCH();
	{
		ClusterControlRootResult cleanup = CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (work->cf_held)
			cleanup = release_cf(ShareLock, cleanup);
		pfree(work);
		if (cleanup == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm initializer observation lock cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (work->cf_held)
		result = release_cf(ShareLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !initializer_owner_current(serial, pin))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = work->input;
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_initializer_observe(ClusterRecoverySerialGuard *serial,
											ClusterWalRetentionPin *pin,
											ClusterWalInitializerInput *out)
{
	return initializer_inspect(serial, pin, out, false);
}

ClusterControlRootResult
cluster_control_root_v3_initializer_inspect(ClusterRecoverySerialGuard *serial,
											ClusterWalRetentionPin *pin,
											ClusterWalInitializerInput *out)
{
	return initializer_inspect(serial, pin, out, true);
}

/* PGRAC: sole-root checkpoint-less termination. This is the existing recovery
 * worker's executor, not an alternate authority. Old W0 stays current; actual
 * W1 inputs and the complete retained union survive. No native clean-bit or
 * elapsed time substitutes for isolation, durability or confirmed IR release.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct InitializerTerminalWork {
	ClusterRecoverySerialGuard *serial;
	ClusterWalRetentionPin *pin;
	ClusterWalRootPublishGuard *walr;
	ClusterWalInitializerInput input, checked;
	ControlRootImage base, next, observed;
	ClusterWalOriginInputs retained;
	ClusterWalTerminalImage terminal, readback;
	ClusterWalStartupStage terminal_stage;
	ClusterWalHistoryStage history_stage;
	ClusterRecoveryAnchorStageV2 anchor_stage;
	int32 publisher_node;
	uint64 publisher_incarnation;
	bool cf_held;
} InitializerTerminalWork;

static bool
initializer_terminal_current(const InitializerTerminalWork *work)
{
	return cluster_node_id == work->publisher_node
		   && cluster_qvotec_get_self_incarnation() == work->publisher_incarnation
		   && work->publisher_incarnation != 0
		   && (work->walr == NULL ? initializer_owner_current(work->serial, work->pin)
								  : cluster_wal_retention_pending_publish_current(
										work->walr, &work->serial->duty, &work->serial->pending));
}

static ClusterControlRootResult
initializer_terminal_read(InitializerTerminalWork *work, ControlRootImage *root)
{
	ClusterControlRecoverySubject subject;
	ClusterControlRootResult result;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_held = true;
	result = read_recovery_subject_locked(
		work->serial->duty.origin_thread_id, work->serial->duty.storage_uuid,
		work->serial->duty.system_identifier, &work->serial->duty, root, &subject);
	if (result != 0)
		return result;
	if (subject.kind != CLUSTER_CONTROL_RECOVERY_PENDING_INITIALIZER
		|| memcmp(&subject.pending, &work->serial->pending, sizeof(subject.pending)) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	return initializer_terminal_current(work) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
											  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

static ClusterControlRootResult
initializer_terminal_digest(InitializerTerminalWork *work, const ClusterWalSourceRef *ref)
{
	ClusterWalTerminalImage *terminal = &work->terminal;
	const ClusterWalStartupObservation *o = &work->input.observation;
	const ClusterFenceAuthorityProof *formation
		= cluster_formation_witness_authority(work->serial->formation);
	/* Two 32-byte digests, three u64 authority values and two u32 disk
	 * counts follow the victim entries: the trailer is 96, not 64 bytes. */
	uint8 needs[4 + CLUSTER_MAX_NODES * 96 + 96] = { 0 };
	uint8 closure[384] = { 0 };
	uint32 count = cluster_external_fence_need_set_count(work->serial->fence_need_set);
	if (formation == NULL || formation->marker.fence_epoch == 0 || count == 0
		|| count > CLUSTER_MAX_NODES || work->serial->lock_request.request_id == 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	terminal->formation_epoch = formation->marker.fence_epoch;
	terminal->ir_request_id = work->serial->lock_request.request_id;
	write_u32_le(needs, count);
	for (uint32 i = 0; i < count; i++) {
		const PgracExternalFenceNeedV1 *need
			= cluster_external_fence_need_set_at(work->serial->fence_need_set, i);
		uint8 *p = needs + 4 + i * 96;
		if (need == NULL)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		write_u64_le(p, need->system_identifier);
		memcpy(p + 8, need->canonical_duty_digest.bytes, 32);
		write_u32_le(p + 40, need->victim_node_id);
		write_u64_le(p + 48, need->victim_incarnation);
		memcpy(p + 56, need->protected_set_digest, 32);
		write_u32_le(p + 88, need->predicate_id);
		write_u32_le(p + 92, need->predicate_version);
	}
	{
		const ClusterFenceAuthorityProof *authority = formation;
		const PgracExternalFenceWriterSetDigest *need_digest
			= cluster_external_fence_need_set_digest(work->serial->fence_need_set);
		const PgracExternalFenceWriterSetDigest *admission_digest
			= cluster_external_fence_admission_set_digest(work->serial->fence_admission_set);
		uint32 offset = 4 + count * 96;
		if (need_digest == NULL || admission_digest == NULL)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		memcpy(needs + offset, need_digest->bytes, sizeof(need_digest->bytes));
		offset += sizeof(need_digest->bytes);
		memcpy(needs + offset, admission_digest->bytes, sizeof(admission_digest->bytes));
		offset += sizeof(admission_digest->bytes);
		write_u64_le(needs + offset, authority->marker.fence_epoch);
		offset += 8;
		write_u64_le(needs + offset, authority->marker.fence_event_id);
		offset += 8;
		write_u64_le(needs + offset, authority->marker.fence_generation);
		offset += 8;
		write_u32_le(needs + offset, authority->agree_disk_count);
		offset += 4;
		write_u32_le(needs + offset, authority->total_disk_count);
		Assert(offset + 4 <= sizeof(needs));
		if (!control_root_sha256(needs, offset + 4, terminal->isolation_sha256))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	memcpy(closure, "PGNC", 4);
	write_u32_le(closure + 4, 1);
	memcpy(closure + 8, terminal->sealing_sha256, 32);
	memcpy(closure + 40, terminal->original_ref.sha256, 32);
	memcpy(closure + 72, work->input.native.sha256, 32);
	memcpy(closure + 104, terminal->isolation_sha256, 32);
	memcpy(closure + 136, ref->claim.claim_sha256, 32);
	write_u64_le(closure + 168, o->tail.complete_end);
	write_u64_le(closure + 176, o->tail.last_record_start);
	write_u32_le(closure + 184, o->tail.last_record_crc);
	write_u64_le(closure + 192, o->tail.records);
	write_u64_le(closure + 200, o->fpw_records);
	write_u64_le(closure + 208, o->parameter_records);
	write_u64_le(closure + 216, work->input.native.effective_next_xid);
	write_u32_le(closure + 224, work->input.native.page_reads);
	write_u32_le(closure + 228, o->max_connections);
	write_u32_le(closure + 232, o->max_worker_processes);
	write_u32_le(closure + 236, o->max_wal_senders);
	write_u32_le(closure + 240, o->max_prepared_xacts);
	write_u32_le(closure + 244, o->max_locks_per_xact);
	write_u32_le(closure + 248, o->fpw_disabled);
	write_u64_le(closure + 256, terminal->formation_epoch);
	write_u64_le(closure + 264, terminal->ir_request_id);
	write_u32_le(closure + 272, terminal->recoverer_node);
	write_u64_le(closure + 280, terminal->recoverer_incarnation);
	return control_root_sha256(closure, sizeof(closure), terminal->closure_sha256)
			   ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
			   : CLUSTER_CONTROL_ROOT_IO_ERROR;
}

static ClusterControlRootResult
initializer_checkpoint_anchor(InitializerTerminalWork *work, const ClusterWalSourceRef *ref)
{
	const ClusterWalStartupImage *op = &work->input.startup;
	const ClusterWalStartupObservation *o = &work->input.observation;
	ClusterRecoveryAnchorV2 anchor = { 0 };
	ClusterControlRootFileToken file;
	ControlFileData input;
	ClusterControlRootResult result;
	uint8 uuid[16];

	/* Read only W0's non-checkpoint fields. W1's checkpoint is always taken
	 * from the physically decoded stream, including before DURABLE selection. */
	result = read_thread_input(&op->predecessor.snapshot.identity, &work->observed, &input, &file,
							   3, true);
	if (result != 0)
		return result;
	if (memcmp(work->base.bytes, work->observed.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (input.minRecoveryPoint != 0 || input.backupStartPoint != 0 || input.backupEndPoint != 0
		|| input.backupEndRequired || o->checkpoint.redo < op->first_segment_lsn + SizeOfXLogLongPHD
		|| o->checkpoint_end > o->tail.complete_end)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	anchor.identity = op->claim.identity;
	anchor.database_incarnation = op->database_incarnation;
	anchor.config_generation = op->config_generation;
	anchor.anchor_generation = work->base.header.file_txn_seq + 1;
	memcpy(anchor.claim_sha256, ref->claim.claim_sha256, 32);
	anchor.state = DB_IN_CRASH_RECOVERY;
	anchor.checkpoint = o->checkpoint_start;
	anchor.checkpoint_copy = o->checkpoint;
	anchor.write_time = o->checkpoint.time;
	anchor.unlogged_lsn = input.unloggedLSN;
	anchor.wal_log_hints = input.wal_log_hints;
	anchor.track_commit_timestamp = input.track_commit_timestamp;
	anchor.wal_level = input.wal_level;
	anchor.max_connections = Max(input.MaxConnections, o->max_connections);
	anchor.max_worker_processes = Max(input.max_worker_processes, o->max_worker_processes);
	anchor.max_wal_senders = Max(input.max_wal_senders, o->max_wal_senders);
	anchor.max_prepared_xacts = Max(input.max_prepared_xacts, o->max_prepared_xacts);
	anchor.max_locks_per_xact = Max(input.max_locks_per_xact, o->max_locks_per_xact);
	if (!pg_strong_random(uuid, sizeof(uuid)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = cluster_recovery_anchor_v2_prepare(&anchor, uuid, &work->anchor_stage);
	if (result == 0)
		result = cluster_recovery_anchor_v2_install(&work->anchor_stage);
	return result;
}

static ClusterControlRootResult
initializer_checkpoint_history(InitializerTerminalWork *work)
{
	ClusterWalHistoryImage *history = &work->retained.history;
	ClusterWalHistoryRecord predecessor = work->retained.current;
	uint64 incarnation = predecessor.snapshot.identity.origin_owner_incarnation;
	uint32 position = 0;

	if (history->count + history->terminal_count >= CLUSTER_WAL_HISTORY_MAX_RECORDS)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	while (position < history->count
		   && history->records[position].snapshot.identity.origin_owner_incarnation < incarnation)
		position++;
	if (position < history->count
		&& history->records[position].snapshot.identity.origin_owner_incarnation == incarnation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	predecessor.refs.history_generation = 0;
	memset(predecessor.refs.history_sha256, 0, 32);
	memmove(&history->records[position + 1], &history->records[position],
			(history->count - position) * sizeof(predecessor));
	history->records[position] = predecessor;
	history->count++;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
initializer_checkpoint_stage(InitializerTerminalWork *work, const ClusterWalSourceRef *ref)
{
	const ClusterWalStartupObservation *o = &work->input.observation;
	uint32 node = work->serial->duty.origin_node_id;
	ClusterControlRootSnapshot *record;
	ClusterControlRootResult result;

	result = initializer_terminal_read(work, &work->base);
	if (result != 0)
		return result;
	if (work->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	result = cluster_wal_origin_inputs_read_locked(&work->base, node, &work->retained);
	if (result == 0)
		result = initializer_checkpoint_history(work);
	if (result == 0)
		result = initializer_checkpoint_anchor(work, ref);
	if (result != 0)
		return result;
	work->next = work->base;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	record = &work->next.records[node];
	memset(record, 0, sizeof(*record));
	record->identity = work->serial->duty;
	record->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	record->root_publish_seq = work->next.header.file_txn_seq;
	record->published_at_usec = work->next.header.published_at_usec;
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_TAIL_VALIDATED;
	record->checkpoint_source_kind = CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1;
	record->checkpoint_tli = record->tail_tli = record->recovered_tli = ref->timeline;
	record->checkpoint_lower_lsn = o->checkpoint.redo;
	record->checkpoint_record_crc32c = o->checkpoint_crc;
	record->root_flags
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	if (o->fpw_disabled || !o->checkpoint.fullPageWrites)
		record->root_flags |= CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF;
	record->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
	record->validated_tail_lsn_exclusive = o->tail.complete_end;
	record->tail_last_record_lsn = o->tail.last_record_start;
	record->tail_last_record_crc32c = o->tail.last_record_crc;
	/* The empty replay frontier is not RECOVERY_COMPLETE. */
	record->recovered_through_lsn_exclusive = o->checkpoint.redo;
	memset(&work->next.refs[node], 0, sizeof(work->next.refs[node]));
	work->next.refs[node].anchor_generation = work->anchor_stage.ref.anchor_generation;
	memcpy(work->next.refs[node].anchor_sha256, work->anchor_stage.ref.anchor_sha256, 32);
	memcpy(work->next.refs[node].claim_sha256, ref->claim.claim_sha256, 32);
	work->next.publisher_node[node] = work->publisher_node;
	work->next.publisher_incarnation[node] = work->publisher_incarnation;
	memset(&work->next.startup[node], 0, sizeof(work->next.startup[node]));
	work->next.header.v2.serving[node / 64] &= ~(UINT64_C(1) << (node % 64));
	result = cluster_wal_history_prepare(&work->next, node, &work->retained.history,
										 work->next.header.file_txn_seq,
										 work->input.startup.operation_uuid, &work->history_stage);
	if (result == 0)
		result = cluster_wal_history_install(&work->history_stage);
	if (result != 0)
		return result;
	work->next.refs[node].history_generation = work->history_stage.generation;
	memcpy(work->next.refs[node].history_sha256, work->history_stage.sha256, 32);
	return cluster_control_root_v3_encode(&work->next);
}

/* Promote only a physically sealed W1. The existing coordinator rediscovers
 * its ordinary recovery duty after our pending guard is retired; the worker
 * must not mark a promoted but unreplayed stream DONE. */
static ClusterControlRootResult
initializer_checkpoint_execute(InitializerTerminalWork *work)
{
	ClusterControlRootResult result;
	ClusterWalSourceRef ref = { 0 };
	ClusterWalStartupObservation synced;
	ClusterControlRootFileToken file;
	ControlFileData control;
	uint8 claim[CLUSTER_WAL_CLAIM_V2_BYTES];

	ref.claim.identity = work->input.startup.claim.identity;
	ref.claim.database_incarnation = work->input.startup.database_incarnation;
	ref.claim.max_config_generation = work->input.startup.config_generation;
	ref.timeline = work->input.startup.timeline;
	result = cluster_wal_claim_v2_encode(&work->input.startup.claim, claim);
	if (result != 0)
		return result;
	if (!control_root_sha256(claim, sizeof(claim), ref.claim.claim_sha256))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result
		= cluster_wal_startup_sync(cluster_wal_threads_dir, &ref, work->input.startup.segment_size,
								   work->input.startup.first_segment_lsn, &synced);
	if (result != 0)
		return result;
	if (memcmp(&synced, &work->input.observation, sizeof(synced)) != 0
		|| !initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = initializer_checkpoint_stage(work, &ref);
	if (result != 0)
		return result;
	work->cf_held = false;
	result = release_cf(ExclusiveLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != 0)
		return result;
	result = cluster_control_root_v3_initializer_inspect(work->serial, work->pin, &work->checked);
	if (result != 0)
		return result;
	if (memcmp(&work->input, &work->checked, sizeof(work->input)) != 0
		|| !initializer_terminal_current(work)
		|| cluster_wal_retention_pin_seal_for_root_publish(work->pin) != CLUSTER_WAL_PIN_OK)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_recovery_serial_release(work->serial) != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (cluster_wal_retention_pending_publish_begin(&work->serial->duty, &work->serial->pending,
													&work->walr)
		!= CLUSTER_WAL_PIN_OK)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = initializer_terminal_read(work, &work->observed);
	if (result != 0)
		return result;
	if (memcmp(work->base.bytes, work->observed.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_input(&work->serial->duty, &work->observed, &control, &file, 3, true);
	if (result != 0)
		return result;
	if (memcmp(work->observed.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	result = cluster_wal_origin_inputs_read_locked(
		&work->observed, work->serial->duty.origin_node_id, &work->retained);
	if (result != 0)
		return result;
	return initializer_terminal_current(work) ? CLUSTER_CONTROL_ROOT_RECONFIG_WAIT
											  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

static ClusterControlRootResult
initializer_terminal_execute(InitializerTerminalWork *work)
{
	ClusterControlRootResult result;
	ClusterWalSourceRef ref = { 0 };
	ClusterWalStartupObservation synced;
	ClusterNativeSideObservation native;
	ClusterControlRootFileToken file;
	ControlFileData control;
	ClusterWalTerminalImage *terminal = &work->terminal;
	ClusterWalHistoryImage *history = &work->retained.history;
	uint8 claim[CLUSTER_WAL_CLAIM_V2_BYTES];
	uint32 node = work->serial->duty.origin_node_id, position = 0;
	result = cluster_control_root_v3_initializer_inspect(work->serial, work->pin, &work->input);
	if (result != 0)
		return result;
	if (work->input.observation.checkpoint_records != 0)
		return initializer_checkpoint_execute(work);
	if (!work->input.native_observed || work->input.observation.unsupported_records != 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	ref.claim.identity = work->input.startup.claim.identity;
	ref.claim.database_incarnation = work->input.startup.database_incarnation;
	ref.claim.max_config_generation = work->input.startup.config_generation;
	ref.timeline = work->input.startup.timeline;
	result = cluster_wal_claim_v2_encode(&work->input.startup.claim, claim);
	if (result != 0)
		return result;
	if (!control_root_sha256(claim, sizeof(claim), ref.claim.claim_sha256))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result
		= cluster_wal_startup_sync(cluster_wal_threads_dir, &ref, work->input.startup.segment_size,
								   work->input.startup.first_segment_lsn, &synced);
	if (result != 0)
		return result;
	if (memcmp(&synced, &work->input.observation, sizeof(synced)) != 0
		|| !initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = cluster_control_native_side_sync(cluster_shared_data_dir, node,
											  &work->input.native_input, &native);
	if (result != 0)
		return result;
	if (memcmp(&native, &work->input.native, sizeof(native)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = cluster_control_root_v3_initializer_inspect(work->serial, work->pin, &work->checked);
	if (result != 0)
		return result;
	if (memcmp(&work->input, &work->checked, sizeof(work->input)) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = initializer_terminal_read(work, &work->base);
	if (result != 0)
		return result;
	result = cluster_wal_origin_inputs_read_locked(&work->base, node, &work->retained);
	if (result != 0)
		return result;
	if (history->count + history->terminal_count >= CLUSTER_WAL_HISTORY_MAX_RECORDS)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	terminal->closure_version = 1;
	terminal->generation = work->base.header.file_txn_seq + 1;
	terminal->database_incarnation = work->base.header.v2.database_incarnation;
	terminal->sealing_sequence = work->base.header.file_txn_seq;
	memcpy(terminal->sealing_sha256, work->serial->pending.file.image_sha256, 32);
	memcpy(terminal->operation_uuid, work->input.startup.operation_uuid, 16);
	terminal->recoverer_node = work->publisher_node;
	terminal->recoverer_incarnation = work->publisher_incarnation;
	terminal->observation = work->input.observation;
	result = cluster_control_root_v3_startup_encode(&work->base, node, &work->input.startup,
													terminal->original, &terminal->original_ref);
	if (result != 0)
		return result;
	if (memcmp(&terminal->original_ref, &work->base.startup[node], sizeof(terminal->original_ref))
		!= 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = initializer_terminal_digest(work, &ref);
	if (result != 0)
		return result;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result
		= cluster_wal_terminal_prepare(&work->base, node, history, terminal, &work->terminal_stage);
	if (result == 0)
		result = cluster_wal_terminal_install(&work->terminal_stage);
	if (result != 0)
		return result;
	while (position < history->terminal_count
		   && history->terminals[position].incarnation
				  < work->serial->duty.origin_owner_incarnation)
		position++;
	if (position < history->terminal_count
		&& history->terminals[position].incarnation == work->serial->duty.origin_owner_incarnation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	memmove(&history->terminals[position + 1], &history->terminals[position],
			(history->terminal_count - position) * sizeof(history->terminals[0]));
	history->terminals[position].incarnation = work->serial->duty.origin_owner_incarnation;
	history->terminals[position].generation = work->terminal_stage.generation;
	memcpy(history->terminals[position].sha256, work->terminal_stage.sha256, 32);
	history->terminal_count++;
	result = cluster_wal_history_prepare(&work->base, node, history, terminal->generation,
										 terminal->operation_uuid, &work->history_stage);
	if (result == 0)
		result = cluster_wal_history_install(&work->history_stage);
	if (result != 0)
		return result;
	work->cf_held = false;
	result = release_cf(ExclusiveLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != 0)
		return result;
	if (!initializer_terminal_current(work)
		|| cluster_wal_retention_pin_seal_for_root_publish(work->pin) != CLUSTER_WAL_PIN_OK)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_recovery_serial_release(work->serial) != CLUSTER_RECOVERY_SERIAL_RELEASE_CONFIRMED)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (cluster_wal_retention_pending_publish_begin(&work->serial->duty, &work->serial->pending,
													&work->walr)
		!= CLUSTER_WAL_PIN_OK)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = initializer_terminal_read(work, &work->observed);
	if (result != 0)
		return result;
	if (memcmp(work->base.bytes, work->observed.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	work->next = work->base;
	work->next.refs[node].history_generation = work->history_stage.generation;
	memcpy(work->next.refs[node].history_sha256, work->history_stage.sha256, 32);
	memset(&work->next.startup[node], 0, sizeof(work->next.startup[node]));
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = GetCurrentTimestamp();
	result = cluster_control_root_v3_encode(&work->next);
	if (result != 0)
		return result;
	if (!initializer_terminal_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_control_version(work->serial->duty.storage_uuid,
								  work->serial->duty.system_identifier, &work->observed, &control,
								  &file, 3);
	if (result != 0)
		return result;
	if (memcmp(work->observed.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	result = cluster_wal_terminal_read_locked(&work->observed, node, position, &work->readback);
	if (result != 0)
		return result;
	return initializer_terminal_current(work) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
											  : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

static ClusterControlRootResult
initializer_terminal_cleanup(InitializerTerminalWork *work, ClusterControlRootResult result)
{
	/* Never remove a formal object, including an unselected/uncertain one. */
	if (work->anchor_stage.state != 0
		&& cluster_recovery_anchor_v2_discard(&work->anchor_stage) != 0)
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (work->terminal_stage.state != 0 && cluster_wal_terminal_discard(&work->terminal_stage) != 0)
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (work->history_stage.state != 0 && cluster_wal_history_discard(&work->history_stage) != 0)
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (work->cf_held) {
		work->cf_held = false;
		result = release_cf(ExclusiveLock, result);
	}
	if (work->walr != NULL
		&& cluster_wal_retention_root_publish_end(&work->walr) != CLUSTER_WALR_RELEASE_CONFIRMED)
		result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_initializer_finish(ClusterRecoverySerialGuard *serial,
										   ClusterWalRetentionPin *pin)
{
	InitializerTerminalWork *work;
	ClusterControlRootResult result;
	if (!cluster_shared_config || !cluster_enabled || !cluster_controlfile_shared_authority
		|| !enableFsync || serial == NULL || pin == NULL || CritSectionCount != 0
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES || cluster_cf_held(ShareLock)
		|| cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	work = palloc0(sizeof(*work));
	work->serial = serial;
	work->pin = pin;
	work->publisher_node = cluster_node_id;
	work->publisher_incarnation = cluster_qvotec_get_self_incarnation();
	PG_TRY();
	{
		result = initializer_terminal_execute(work);
	}
	PG_CATCH();
	{
		result = initializer_terminal_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		if (result == CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN)
			elog(FATAL, "could not confirm initializer terminal publisher cleanup");
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = initializer_terminal_cleanup(work, result);
	pfree(work);
	return result;
}

static bool
failure_v2_current(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	return failure_v2_authorized(request, work)
		   && (work->self
			   || cluster_recovery_serial_input_revalidate(&work->serial)
					  == CLUSTER_RECOVERY_SERIAL_CURRENT);
}

/* PGRAC: keep each failure-input publisher's original caller and purpose.
 * A fenced tail retains its original INPUT_SEAL IR; open publication and
 * self-tail publication do not acquire one here. Ordinary WALR custody stays
 * on the same ResourceOwner until the original cleanup.
 * Author: SqlRush <sqlrush@gmail.com> */
static void
failure_input_cf_capture(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work,
						 bool tail)
{
	FailureInputCfWait *original = &work->input_cf_wait;

	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	memcpy(&original->request, request, sizeof(*request));
	memcpy(&original->serial, &work->serial, sizeof(work->serial));
	memcpy(&original->restart, &work->self_restart, sizeof(work->self_restart));
	original->walr = work->walr;
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->publisher_node = work->publisher_node;
	original->publisher_incarnation = work->publisher_incarnation;
	original->min_dead_us = work->self_min_dead_us;
	original->format_version = work->format_version;
	original->recovery = RecoveryInProgress();
	original->self = work->self;
	original->tail = tail;
	original->captured = true;
}

static bool
failure_input_cf_current(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work,
						 bool tail)
{
	const FailureInputCfWait *original = &work->input_cf_wait;

	return original->captured && original->proc != NULL && original->latch != NULL
		   && original->owner != NULL && original->walr != NULL && work->self == original->self
		   && tail == original->tail && MyProc == original->proc && MyLatch == original->latch
		   && MyProcPid == original->pid && CurrentResourceOwner == original->owner
		   && MyBackendType == B_STARTUP && AmStartupProcess() && CritSectionCount == 0
		   && !LWLockHeldByMe(ControlFileLock) && !ShutdownRequestPending && cluster_enabled
		   && cluster_shared_config && cluster_controlfile_shared_authority && enableFsync
		   && cluster_node_id == original->node && original->node >= 0
		   && original->node < CLUSTER_MAX_NODES && original->epoch != 0
		   && original->generation != 0 && original->boot != 0
		   && GetSystemIdentifier() == original->system_identifier
		   && cluster_epoch_get_current() == original->epoch
		   && cluster_grd_redeclare_generation() == original->generation
		   && cluster_qvotec_get_self_incarnation() == original->boot
		   && RecoveryInProgress() == original->recovery
		   && cluster_recovery_transport_components_current()
		   && memcmp(request, &original->request, sizeof(*request)) == 0
		   && memcmp(&work->serial, &original->serial, sizeof(work->serial)) == 0
		   && memcmp(&work->self_restart, &original->restart, sizeof(work->self_restart)) == 0
		   && work->walr == original->walr && work->publisher_node == original->publisher_node
		   && work->publisher_incarnation == original->publisher_incarnation
		   && work->self_min_dead_us == original->min_dead_us
		   && work->format_version == original->format_version
		   && (tail ? failure_v2_current(request, work) : failure_v2_authorized(request, work));
}

static void
failure_input_cf_wait(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work,
					  bool tail, const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	LOCKMODE mode = attempt->mode;
	LOCKMODE other = mode == ShareLock ? ExclusiveLock : ShareLock;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!failure_input_cf_current(request, work, tail) || cluster_cf_held(other))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(mode, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!failure_input_cf_current(request, work, tail))
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(mode);
		if (!held && !cluster_cf_held(other)) {
			if (!empty && cluster_cf_release_completed(mode, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(other)
			|| !cluster_cf_retirement_snapshot(mode, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(mode))
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("startup failure input cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=%s reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  tail ? "failure_tail" : "failure_open", reason,
							  attempt->control_owner_id, attempt->request_id)));
}

/* PGRAC: observe under owned CF, but never keep CF over the WAL scan.
 * The full root token also detects changes to unrelated thread/common state.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
failure_v2_tail_read(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work,
					 LOCKMODE mode)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken file_token;
	const ClusterControlRootSnapshot *record;
	int index = request->duty.origin_thread_id - 1;
	bool startup = MyBackendType == B_STARTUP;

	if (startup && !work->input_cf_wait.captured)
		failure_input_cf_capture(request, work, true);
	if (work->input_cf_wait.waited && !failure_input_cf_current(request, work, true))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		if (work->caller_owns_cf_retry ? cluster_cf_lock_deadline_v1(mode, work->deadline_ns)
									   : cluster_cf_lock(mode))
			break;
		if (work->caller_owns_cf_retry || !startup
			|| !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != mode)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		failure_input_cf_wait(request, work, true, &attempt);
		work->input_cf_wait.waited = true;
	}
	work->cf_mode = mode;
	if (!cluster_cf_held_is_clusterwide(mode))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!failure_input_deadline_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (work->input_cf_wait.waited && !failure_input_cf_current(request, work, true))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	if (!read_token_equal(&work->token, &request->expected_root_token))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->base.header.v2.database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| work->base.header.v2.database_state > CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (record->root_flags & ~CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF)
			   != (CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID)
		|| (work->base.header.v2.serving[request->duty.origin_node_id / 64]
			& (UINT64_C(1) << (request->duty.origin_node_id % 64)))
			   != 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX || record->root_publish_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	return failure_v2_current(request, work) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
											 : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

static ClusterControlRootResult
failure_v2_tail_commit(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken file_token;
	ClusterWalTailObservation fresh;
	ClusterControlRootSnapshot *record;
	int index = request->duty.origin_thread_id - 1;

	result = failure_v2_tail_read(request, work, ExclusiveLock);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	record = &work->base.records[index];
	result = cluster_wal_tail_observe_checkpoint(cluster_wal_threads_dir, &work->source_ref,
												 wal_segment_size, record->checkpoint_lower_lsn,
												 work->tail.complete_end, work->control.checkPoint,
												 record->checkpoint_record_crc32c, &fresh);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&fresh, &work->tail, sizeof(fresh)) != 0)
		return CLUSTER_CONTROL_ROOT_COPY_DIVERGENT;
	work->next = work->base;
	record = &work->next.records[index];
	record->root_flags |= CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
						  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID
						  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	record->tail_tli = record->checkpoint_tli;
	record->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
	record->validated_tail_lsn_exclusive = work->tail.complete_end;
	record->tail_last_record_lsn = work->tail.last_record_start;
	record->tail_last_record_crc32c = work->tail.last_record_crc;
	record->recovered_tli = record->checkpoint_tli;
	record->recovered_through_lsn_exclusive = record->checkpoint_lower_lsn;
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_TAIL_VALIDATED;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	work->next.publisher_node[index] = work->publisher_node;
	work->next.publisher_incarnation[index] = work->publisher_incarnation;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	result = encode_extended_image(&work->next, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!failure_v2_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!failure_v2_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
failure_v2_tail_work(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	ClusterControlRootResult result;
	ClusterWalPinResult retained;
	ClusterRecoverySerialAcquireResult acquired;
	const ClusterControlRootSnapshot *record;
	int index = request->duty.origin_thread_id - 1;

	retained = work->caller_owns_cf_retry
				   ? cluster_wal_retention_root_publish_begin_deadline_v1(
						 &request->expected_root_token, &work->walr, work->deadline_ns)
				   : cluster_wal_retention_root_publish_begin_exact(&request->expected_root_token,
																	false, &work->walr);
	if (retained != CLUSTER_WAL_PIN_OK)
		return retained == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
												 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	/* PGRAC: a self-seal holds no IR; the root CAS and WALR still apply. */
	if (!work->self) {
		acquired = work->caller_owns_cf_retry
					   ? cluster_recovery_serial_input_acquire_deadline_v1(request, &work->serial,
																		   work->deadline_ns)
					   : cluster_recovery_serial_acquire(request, &work->serial);
		if (acquired != CLUSTER_RECOVERY_SERIAL_GRANTED)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	}
	result = failure_v2_tail_read(request, work, ShareLock);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	record = &work->base.records[index];
	if (work->control.checkPoint < record->checkpoint_lower_lsn
		|| work->control.checkPoint == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	work->source_ref.claim.identity = record->identity;
	work->source_ref.claim.database_incarnation = work->base.header.v2.database_incarnation;
	work->source_ref.claim.max_config_generation = work->base.header.v2.config_generation;
	memcpy(work->source_ref.claim.claim_sha256, work->base.refs[index].claim_sha256, 32);
	work->source_ref.timeline = record->checkpoint_tli;
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_tail_observe_checkpoint(
		cluster_wal_threads_dir, &work->source_ref, wal_segment_size, record->checkpoint_lower_lsn,
		work->control.checkPoint + 1, work->control.checkPoint, record->checkpoint_record_crc32c,
		&work->tail);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!failure_v2_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return failure_v2_tail_commit(request, work);
}

static ClusterControlRootResult
failure_v2_open_work(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	ClusterControlRootResult result;
	ClusterWalPinResult retained;
	ClusterControlRootFileToken file_token;
	ClusterControlRootSnapshot *record;
	int index = request->duty.origin_thread_id - 1;
	bool startup = MyBackendType == B_STARTUP;

	retained = work->caller_owns_cf_retry
				   ? cluster_wal_retention_root_publish_begin_deadline_v1(
						 &request->expected_root_token, &work->walr, work->deadline_ns)
				   : cluster_wal_retention_root_publish_begin_exact(&request->expected_root_token,
																	false, &work->walr);
	if (retained != CLUSTER_WAL_PIN_OK)
		return retained == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
												 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (startup && !work->input_cf_wait.captured)
		failure_input_cf_capture(request, work, false);
	if (work->input_cf_wait.waited && !failure_input_cf_current(request, work, false))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		if (work->caller_owns_cf_retry
				? cluster_cf_lock_deadline_v1(ExclusiveLock, work->deadline_ns)
				: cluster_cf_lock(ExclusiveLock))
			break;
		if (work->caller_owns_cf_retry || !startup
			|| !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ExclusiveLock)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		failure_input_cf_wait(request, work, false, &attempt);
		work->input_cf_wait.waited = true;
	}
	work->cf_mode = ExclusiveLock;
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!failure_input_deadline_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (work->input_cf_wait.waited && !failure_input_cf_current(request, work, false))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	if (!read_token_equal(&work->token, &request->expected_root_token))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->base.header.v2.database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| work->base.header.v2.database_state > CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX || record->root_publish_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	if (!failure_v2_authorized(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	work->next = work->base;
	record = &work->next.records[index];
	record->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	/* PGRAC: failure cannot erase the failed writer's unsafe-FPW history.
	 * Sealing input does not discharge this later recovery safety check. */
	record->root_flags = (record->root_flags & CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF)
						 | CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID
						 | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID;
	record->tail_tli = 0;
	record->tail_validation_kind = 0;
	record->validated_tail_lsn_exclusive = 0;
	record->tail_last_record_lsn = 0;
	record->tail_last_record_crc32c = 0;
	record->recovered_tli = 0;
	record->recovered_through_lsn_exclusive = 0;
	record->recovered_last_record_lsn = 0;
	record->recovered_last_record_crc32c = 0;
	record->conservative_bound_kind = CLUSTER_CONTROL_ROOT_BOUND_NONE;
	record->conservative_commit_scn = 0;
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_DUTY_OPEN;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	work->next.publisher_node[index] = work->publisher_node;
	work->next.publisher_incarnation[index] = work->publisher_incarnation;
	work->next.header.v2.serving[request->duty.origin_node_id / 64]
		&= ~(UINT64_C(1) << (request->duty.origin_node_id % 64));
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	result = encode_extended_image(&work->next, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!failure_v2_authorized(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!failure_v2_authorized(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: retain this self-seal's original owner and purpose across both
 * ROOT intervals. The ordinary WALR guard stays borrowed until the original
 * cleanup; it is not a sealed-pin conversion or new recovery authority.
 * Author: SqlRush <sqlrush@gmail.com> */
static void
failure_self_cf_capture(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	FailureSelfCfWait *original = &work->self_cf_wait;

	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	original->request = *request;
	original->restart = work->self_restart;
	original->walr = work->walr;
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->publisher_node = work->publisher_node;
	original->publisher_incarnation = work->publisher_incarnation;
	original->min_dead_us = work->self_min_dead_us;
	original->format_version = work->format_version;
	original->recovery = RecoveryInProgress();
	original->captured = true;
}

static bool
failure_self_cf_current(const ClusterRecoverySerialRequest *request, const FailureInputV2Work *work)
{
	const FailureSelfCfWait *original = &work->self_cf_wait;

	return original->captured && original->proc != NULL && original->latch != NULL
		   && original->owner != NULL && original->walr != NULL && work->self
		   && MyProc == original->proc && MyLatch == original->latch && MyProcPid == original->pid
		   && CurrentResourceOwner == original->owner && MyBackendType == B_STARTUP
		   && AmStartupProcess() && CritSectionCount == 0 && !LWLockHeldByMe(ControlFileLock)
		   && !ShutdownRequestPending && cluster_enabled && cluster_shared_config
		   && cluster_controlfile_shared_authority && enableFsync
		   && cluster_node_id == original->node && original->node >= 0
		   && original->node < CLUSTER_MAX_NODES && original->epoch != 0
		   && original->generation != 0 && original->boot != 0
		   && GetSystemIdentifier() == original->system_identifier
		   && cluster_epoch_get_current() == original->epoch
		   && cluster_grd_redeclare_generation() == original->generation
		   && cluster_qvotec_get_self_incarnation() == original->boot
		   && RecoveryInProgress() == original->recovery
		   && cluster_recovery_transport_components_current()
		   && memcmp(request, &original->request, sizeof(*request)) == 0
		   && memcmp(&work->self_restart, &original->restart, sizeof(work->self_restart)) == 0
		   && work->walr == original->walr && work->publisher_node == original->publisher_node
		   && work->publisher_incarnation == original->publisher_incarnation
		   && work->self_min_dead_us == original->min_dead_us
		   && work->format_version == original->format_version
		   && self_predecessor_authorized(request, work);
}

static void
failure_self_cf_wait(const ClusterRecoverySerialRequest *request, const FailureInputV2Work *work,
					 const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	LOCKMODE mode = attempt->mode;
	LOCKMODE other = mode == ShareLock ? ExclusiveLock : ShareLock;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!failure_self_cf_current(request, work) || cluster_cf_held(other))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(mode, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!failure_self_cf_current(request, work))
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(mode);
		if (!held && !cluster_cf_held(other)) {
			if (!empty && cluster_cf_release_completed(mode, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(other)
			|| !cluster_cf_retirement_snapshot(mode, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(mode))
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("startup self-seal cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=self_seal reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  reason, attempt->control_owner_id, attempt->request_id)));
}

/*
 * PGRAC (S9P2-05): an OPEN generation the founder seals itself is read under
 * the open preconditions only.  Its serving bit may still be set; the seal
 * clears it.  Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
failure_v2_self_open_read(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work,
						  LOCKMODE mode)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken file_token;
	const ClusterControlRootSnapshot *record;
	int index = request->duty.origin_thread_id - 1;

	bool startup = MyBackendType == B_STARTUP && work->self;

	if (startup && !work->self_cf_wait.captured)
		failure_self_cf_capture(request, work);
	if (work->self_cf_wait.waited && !failure_self_cf_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		if (cluster_cf_lock(mode))
			break;
		if (!startup || !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != mode)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		failure_self_cf_wait(request, work, &attempt);
		work->self_cf_wait.waited = true;
	}
	work->cf_mode = mode;
	if (!cluster_cf_held_is_clusterwide(mode))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (work->self_cf_wait.waited && !failure_self_cf_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	if (!read_token_equal(&work->token, &request->expected_root_token))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->base.header.v2.database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| work->base.header.v2.database_state > CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX || record->root_publish_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	return failure_v2_current(request, work) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
											 : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
}

/*
 * PGRAC (S9P2-05): the founder seals its own OPEN generation -- OPEN to
 * RECOVERY_REQUIRED together with the validated tail -- in one
 * compare-and-swap.  An OPEN record whose retained lower is behind its
 * native redo is readable only with its tail; publishing the open step alone
 * (failure_v2_open_work clears the tail) would leave a root that its own
 * reader and every retry reject.  The record keeps its original range and
 * tail until the sealed tail replaces them; the lower never moves.  The tail
 * is observed outside CF and observed again under CF X before publication,
 * as for the fenced tail step.  Author: SqlRush <sqlrush@gmail.com>
 */
static ClusterControlRootResult
failure_v2_self_seal_work(const ClusterRecoverySerialRequest *request, FailureInputV2Work *work)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken file_token;
	ClusterWalTailObservation fresh;
	ClusterWalPinResult retained;
	ClusterControlRootSnapshot *record;
	XLogRecPtr lower;
	int index = request->duty.origin_thread_id - 1;

	retained = cluster_wal_retention_root_publish_begin_exact(&request->expected_root_token, false,
															  &work->walr);
	if (retained != CLUSTER_WAL_PIN_OK)
		return retained == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
												 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = failure_v2_self_open_read(request, work, ShareLock);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	record = &work->base.records[index];
	if (work->control.checkPoint < record->checkpoint_lower_lsn
		|| work->control.checkPoint == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	work->source_ref.claim.identity = record->identity;
	work->source_ref.claim.database_incarnation = work->base.header.v2.database_incarnation;
	work->source_ref.claim.max_config_generation = work->base.header.v2.config_generation;
	memcpy(work->source_ref.claim.claim_sha256, work->base.refs[index].claim_sha256, 32);
	work->source_ref.timeline = record->checkpoint_tli;
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	result = cluster_wal_tail_observe_checkpoint(
		cluster_wal_threads_dir, &work->source_ref, wal_segment_size, record->checkpoint_lower_lsn,
		work->control.checkPoint + 1, work->control.checkPoint, record->checkpoint_record_crc32c,
		&work->tail);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* The evidence is checked again with the root under CF X. */
	result = failure_v2_self_open_read(request, work, ExclusiveLock);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	record = &work->base.records[index];
	lower = record->checkpoint_lower_lsn;
	result = cluster_wal_tail_observe_checkpoint(cluster_wal_threads_dir, &work->source_ref,
												 wal_segment_size, lower, work->tail.complete_end,
												 work->control.checkPoint,
												 record->checkpoint_record_crc32c, &fresh);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(&fresh, &work->tail, sizeof(fresh)) != 0)
		return CLUSTER_CONTROL_ROOT_COPY_DIVERGENT;
	work->next = work->base;
	record = &work->next.records[index];
	record->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED;
	/* As the open step: the failed writer's unsafe-FPW history survives. */
	record->root_flags
		= (record->root_flags & CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF)
		  | CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	record->tail_tli = record->checkpoint_tli;
	record->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
	record->validated_tail_lsn_exclusive = work->tail.complete_end;
	record->tail_last_record_lsn = work->tail.last_record_start;
	record->tail_last_record_crc32c = work->tail.last_record_crc;
	record->recovered_tli = record->checkpoint_tli;
	record->recovered_through_lsn_exclusive = lower;
	record->recovered_last_record_lsn = 0;
	record->recovered_last_record_crc32c = 0;
	record->conservative_bound_kind = CLUSTER_CONTROL_ROOT_BOUND_NONE;
	record->conservative_commit_scn = 0;
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_TAIL_VALIDATED;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	work->next.publisher_node[index] = work->publisher_node;
	work->next.publisher_incarnation[index] = work->publisher_incarnation;
	work->next.header.v2.serving[request->duty.origin_node_id / 64]
		&= ~(UINT64_C(1) << (request->duty.origin_node_id % 64));
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	result = encode_extended_image(&work->next, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!failure_v2_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(&request->duty, &work->base, &work->control, &file_token,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!failure_v2_current(request, work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	make_read_token(&work->base, request->duty.origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
failure_v2_publish(const ClusterRecoverySerialRequest *request, ClusterControlRootSnapshot *out,
				   ClusterControlRootReadToken *out_token, bool seal_tail, uint16 version,
				   const ClusterWalSourceRef *self_restart, uint64 self_min_dead_us,
				   const uint64 *deadline_ns)
{
	FailureInputV2Work *work;
	ClusterControlRootResult result;
	ClusterRecoverySerialRequest saved_request;

	/* PGRAC: permit replacing the caller's expected token in place. */
	if (request != NULL) {
		saved_request = *request;
		request = &saved_request;
	}
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (request == NULL || out == NULL || out_token == NULL || !cluster_shared_config
		|| !cluster_enabled || !cluster_controlfile_shared_authority || !enableFsync
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_MAX_NODES
		|| request->mode != CLUSTER_RECOVERY_SERIAL_INPUT_SEAL
		|| !cluster_recovery_duty_key_valid_for_claim(&request->duty, true)
		|| request->duty.system_identifier != GetSystemIdentifier()
		|| (deadline_ns != NULL
			&& (MyBackendType != B_STARTUP || !AmStartupProcess() || self_restart != NULL
				|| version != CONTROL_ROOT_HEADER_VERSION_V3))
		|| (self_restart == NULL
			&& (request->formation == NULL || request->fence_need_set == NULL
				|| request->fence_admission_set == NULL)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work = palloc0(sizeof(*work));
	work->format_version = version;
	work->publisher_node = cluster_node_id;
	work->publisher_incarnation = cluster_qvotec_get_self_incarnation();
	work->caller_owns_cf_retry = deadline_ns != NULL;
	work->deadline_ns = deadline_ns != NULL ? *deadline_ns : 0;
	if (self_restart != NULL) {
		work->self = true;
		work->self_min_dead_us = self_min_dead_us;
		work->self_restart = *self_restart;
	}
	PG_TRY();
	{
		if (!failure_v2_authorized(request, work))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else
			result = seal_tail	  ? failure_v2_tail_work(request, work)
					 : work->self ? failure_v2_self_seal_work(request, work)
								  : failure_v2_open_work(request, work);
	}
	PG_CATCH();
	{
		(void)failure_v2_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = failure_v2_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out = work->base.records[request->duty.origin_thread_id - 1];
		*out_token = work->token;
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_failure_open_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	return failure_v2_publish(request, out, out_token, false, 2, NULL, 0, NULL);
}

ClusterControlRootResult
cluster_control_root_v2_failure_tail_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	return failure_v2_publish(request, out, out_token, true, 2, NULL, 0, NULL);
}

ClusterControlRootResult
cluster_control_root_v3_failure_open_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	return failure_v2_publish(request, out, out_token, false, 3, NULL, 0, NULL);
}

ClusterControlRootResult
cluster_control_root_v3_failure_tail_publish(const ClusterRecoverySerialRequest *request,
											 ClusterControlRootSnapshot *out,
											 ClusterControlRootReadToken *out_token)
{
	return failure_v2_publish(request, out, out_token, true, 3, NULL, 0, NULL);
}

ClusterControlRootResult
cluster_control_root_v3_failure_open_deadline_v1(const ClusterRecoverySerialRequest *request,
												 ClusterControlRootSnapshot *out,
												 ClusterControlRootReadToken *out_token,
												 uint64 deadline_ns)
{
	return failure_v2_publish(request, out, out_token, false, 3, NULL, 0, &deadline_ns);
}

ClusterControlRootResult
cluster_control_root_v3_failure_tail_deadline_v1(const ClusterRecoverySerialRequest *request,
												 ClusterControlRootSnapshot *out,
												 ClusterControlRootReadToken *out_token,
												 uint64 deadline_ns)
{
	return failure_v2_publish(request, out, out_token, true, 3, NULL, 0, &deadline_ns);
}

/*
 * PGRAC (S9P2-05, PU-D-5): seal this node's own crashed generation -- OPEN
 * to RECOVERY_REQUIRED with the validated tail -- with the self-seal
 * evidence instead of an external fence (self_predecessor_authorized).  An
 * OPEN generation is sealed in one compare-and-swap so that every published
 * root stays readable (failure_v2_self_seal_work); a RECOVERY_REQUIRED one
 * without its tail (left by an earlier sealer) gets the tail step; one
 * already sealed with its tail is reported as it is.  Author: SqlRush
 * <sqlrush@gmail.com>
 */
ClusterControlRootResult
cluster_control_root_v3_self_seal_v1(const ClusterWalSourceRef *restart, uint64 min_dead_us,
									 ClusterControlRootSnapshot *out,
									 ClusterControlRootReadToken *out_token)
{
	const uint32 required
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
	ClusterRecoverySerialRequest request;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ClusterControlRootResult result;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (restart == NULL || out == NULL || out_token == NULL || cluster_node_id < 0
		|| restart->claim.identity.origin_node_id != cluster_node_id
		|| restart->claim.identity.origin_thread_id != (uint16)(cluster_node_id + 1))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = cluster_control_root_read_canonical(
		restart->claim.identity.origin_thread_id, &restart->claim.identity,
		CLUSTER_CONTROL_ROOT_READ_STRONG, &snapshot, &token);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	memset(&request, 0, sizeof(request));
	request.mode = CLUSTER_RECOVERY_SERIAL_INPUT_SEAL;
	request.duty = restart->claim.identity;
	request.expected_root_token = token;
	if (snapshot.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN) {
		result
			= failure_v2_publish(&request, &snapshot, &token, false, 3, restart, min_dead_us, NULL);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		request.expected_root_token = token;
	}
	if (snapshot.lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		&& (snapshot.root_flags & CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID) == 0) {
		result
			= failure_v2_publish(&request, &snapshot, &token, true, 3, restart, min_dead_us, NULL);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (snapshot.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (snapshot.root_flags & required) != required)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	*out = snapshot;
	*out_token = token;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* PGRAC: the raw shutdown anchor and native insertion cut are independent
 * facts. Generic root views deliberately still report IN_PRODUCTION here.
 * Author: SqlRush <sqlrush@gmail.com> */
static bool
shutdown_v2_owner_current(const ClusterWalSourceRef *expected, uint64 epoch, XLogRecPtr end,
						  bool admitted)
{
	return ShutdownRequestPending
		   && checkpoint_v2_owner_current(&expected->claim.identity, epoch, expected->timeline, end,
										  admitted, NULL)
		   /* The next record START skips a page header at an exact boundary;
			* only the reserved END is comparable with this record's end. */
		   && GetXLogInsertEndRecPtr() == end;
}

static ClusterControlRootResult
shutdown_v2_observe_work(CheckpointV2Work *work, const ClusterWalSourceRef *expected, uint64 epoch,
						 const ClusterPhase1FullStopPlan *close_plan)
{
	const ClusterControlRootIdentity *self = &expected->claim.identity;
	ClusterRecoveryAnchorRefV2 anchor;
	ClusterControlRootSnapshot *record;
	ClusterControlRootResult result;
	ClusterWalPinResult walr_result;
	XLogRecPtr end;
	int index = self->origin_thread_id - 1;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = read_thread_version(self, &work->base, &work->new_view, &work->before,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (work->base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			&& !(close_plan != NULL
				 && work->base.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED))
		|| (work->format_version >= 3
			&& record->lifecycle_reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN)
		|| (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			&& !(close_plan != NULL && record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED))
		|| (work->base.header.v2.serving[cluster_node_id / 64]
			& (UINT64_C(1) << (cluster_node_id % 64)))
			   == 0)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (expected->claim.database_incarnation != work->base.header.v2.database_incarnation
		|| expected->claim.max_config_generation == 0
		|| expected->claim.max_config_generation > work->base.header.v2.config_generation
		|| expected->timeline != record->checkpoint_tli
		|| memcmp(expected->claim.claim_sha256, work->base.refs[index].claim_sha256, 32) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	memset(&anchor, 0, sizeof(anchor));
	anchor.identity = *self;
	anchor.database_incarnation = work->base.header.v2.database_incarnation;
	anchor.max_config_generation = work->base.header.v2.config_generation;
	anchor.anchor_generation = work->base.refs[index].anchor_generation;
	memcpy(anchor.anchor_sha256, work->base.refs[index].anchor_sha256, 32);
	memcpy(anchor.claim_sha256, work->base.refs[index].claim_sha256, 32);
	/* Verify this origin's WAL against its native checkpoint, not the common
	 * allocator/horizon projection retained by read_thread_version above.
	 * Author: SqlRush <sqlrush@gmail.com> */
	result
		= cluster_recovery_anchor_v2_read_native_locked(&anchor, &work->new_view, &work->old_view);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	end = record->validated_tail_lsn_exclusive;
	if (work->old_view.state != DB_SHUTDOWNED
		|| work->old_view.checkPointCopy.redo != work->old_view.checkPoint
		|| record->checkpoint_lower_lsn == InvalidXLogRecPtr
		|| record->checkpoint_lower_lsn > work->old_view.checkPoint
		|| (work->format_version < 3 && record->checkpoint_lower_lsn != work->old_view.checkPoint)
		|| (record->root_flags
			& (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
			   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID))
			   != (CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
				   | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID)
		|| record->tail_tli != record->checkpoint_tli
		|| record->tail_last_record_lsn != work->old_view.checkPoint
		|| record->tail_last_record_crc32c != record->checkpoint_record_crc32c
		|| end <= record->tail_last_record_lsn)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (work->format_version >= 3)
		work->retained_lower = record->checkpoint_lower_lsn;
	if (!shutdown_v2_owner_current(expected, epoch, end, work->serving_admitted))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (close_plan != NULL && record->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED) {
		ClusterControlRootStopPhase phase;
		/* Already-published closure is immutable evidence, not an active
		 * generation retention grant. Do not reopen or reacquire writer WALR. */
		result = stop_phase_v2_locked(&work->base, index, &work->new_view,
									  self->origin_owner_incarnation, &phase);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
		work->next = work->base;
		work->after = work->before;
		return phase == CLUSTER_CONTROL_ROOT_STOP_CLOSED ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
														 : CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	}
	work->source_ref = *expected;
	make_read_token(&work->base, self->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->thread_token);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	/* WALR before CF: an exact current generation cannot be recycled while
	 * its native record and root-selected end are being consumed. */
	walr_result
		= cluster_wal_retention_root_publish_begin_exact(&work->thread_token, false, &work->walr);
	if (walr_result != CLUSTER_WAL_PIN_OK)
		return walr_result == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
													: CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = checkpoint_v2_wal_verify(work, self, &work->old_view, end);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (work->checkpoint_crc != record->checkpoint_record_crc32c)
		return CLUSTER_CONTROL_ROOT_BAD_RECORD_CRC;
	result = checkpoint_v2_input_observe(work, &work->old_view, end, work->checkpoint_crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!acquire_clusterwide_cf(close_plan != NULL ? ExclusiveLock : ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = close_plan != NULL ? ExclusiveLock : ShareLock;
	result = read_thread_version(self, &work->next, &work->new_view, &work->after,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!file_token_equal(&work->before, &work->after))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	result = checkpoint_v2_input_observe(work, &work->old_view, end, work->checkpoint_crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!checkpoint_v2_wal_paths_current(work, self)
		|| !shutdown_v2_owner_current(expected, epoch, end, work->serving_admitted))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
shutdown_observe_version(const ClusterWalSourceRef *expected, ClusterControlRootSnapshot *out,
						 ClusterControlRootFileToken *out_token, uint16 version)
{
	CheckpointV2Work *work;
	ClusterWalSourceRef ref;
	ClusterControlRootResult result;
	uint64 epoch;
	bool pending = false;
	if (expected != NULL)
		ref = *expected;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (expected == NULL || out == NULL || out_token == NULL || !cluster_shared_config
		|| !AmCheckpointerProcess() || !ShutdownRequestPending || !enableFsync
		|| ref.claim.identity.origin_thread_id == 0
		|| ref.claim.identity.origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| ref.claim.identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	epoch = cluster_epoch_get_current();
	if (!checkpoint_v2_owner_current(&ref.claim.identity, epoch, ref.timeline, 0, false, &pending))
		return pending ? CLUSTER_CONTROL_ROOT_ADMISSION_PENDING : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	work = palloc0(sizeof(*work));
	work->serving_admitted = true;
	work->purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	work->format_version = version;
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i)
		work->wal_dirs[i] = -1;
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i)
		work->wal_segments[i] = -1;
	PG_TRY();
	{
		result = shutdown_v2_observe_work(work, &ref, epoch, NULL);
	}
	PG_CATCH();
	{
		(void)checkpoint_v2_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = checkpoint_v2_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out = work->base.records[ref.claim.identity.origin_thread_id - 1];
		*out_token = work->after;
	}
	pfree(work);
	return result;
}

/* Full stop retains its declared control participants until the final
 * receipt exchange. It never drops an inconvenient or already-closed peer. */
static ClusterControlRootResult
normal_stop_v2_publish_work(CheckpointV2Work *work, const ClusterWalSourceRef *ref,
							const ClusterPhase1FullStopPlan *plan, uint64 members, bool *complete)
{
	const ClusterControlRootIdentity *self = &ref->claim.identity;
	ClusterControlRootSnapshot *own = &work->next.records[self->origin_thread_id - 1];
	ClusterControlRootResult result;
	ControlFileData closed_view = work->old_view;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	bool already_closed = own->lifecycle == CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED;
	int index = self->origin_thread_id - 1;

	if (work->next.header.v2.serving[0] != members || work->next.header.v2.serving[1] != 0
		|| !cluster_normal_stop_durable_close_owned(plan))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (int node = 0; node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT; node++)
		if (plan->member_incarnations[node] != 0
			&& (!work->next.present[node]
				|| work->next.records[node].identity.origin_owner_incarnation
					   != plan->member_incarnations[node]))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (!already_closed && (work->cf_mode != ExclusiveLock || work->walr == NULL))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	anchor.identity = *self;
	anchor.database_incarnation = work->next.header.v2.database_incarnation;
	anchor.max_config_generation = work->next.header.v2.config_generation;
	anchor.anchor_generation = work->next.refs[index].anchor_generation;
	memcpy(anchor.anchor_sha256, work->next.refs[index].anchor_sha256, 32);
	memcpy(anchor.claim_sha256, work->next.refs[index].claim_sha256, 32);
	own->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED;
	result = cluster_recovery_anchor_v2_thread_state(&anchor, own, &closed_view);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	*complete = true;
	work->close_history = palloc(sizeof(*work->close_history));
	for (uint32 node = 0; node < CLUSTER_CONTROL_ROOT_RECORD_COUNT; node++) {
		const ClusterControlRootSnapshot *record = &work->next.records[node];
		bool configured
			= (work->next.header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64))) != 0;
		if (!work->next.present[node]) {
			if (configured)
				return CLUSTER_CONTROL_ROOT_ABSENT;
			continue;
		}
		/* A closed predecessor does not close its selected successor's
		 * initialization. Preserve this reference and leave global close to
		 * the operation owner; a checkpointer cannot cancel/adopt that work. */
		if (work->next.startup[node].generation != 0)
			*complete = false;
		if (work->next.refs[node].history_generation != 0) {
			result = cluster_wal_history_read_locked(&work->next, node, work->close_history);
			if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				return result;
			for (uint32 i = 0; i < work->close_history->count; i++) {
				const ClusterWalHistoryRecord *old = &work->close_history->records[i];
				result = closed_v2_record_locked(&work->next, &old->snapshot, &old->refs,
												 &work->new_view);
				if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
					return result;
			}
		}
		if (record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED) {
			*complete = false;
			continue;
		}
		if (node == (uint32)index)
			continue; /* Exact shutdown WAL verified above. */
		result
			= closed_v2_record_locked(&work->next, record, &work->next.refs[node], &work->new_view);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			return result;
	}
	if (work->next.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED && !*complete)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (already_closed) {
		/* A peer still owns the last publication. Do not reacquire active
		 * writer permission or rewrite a previous immutable close. */
		*complete = *complete
					&& work->next.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED;
		return cluster_normal_stop_durable_close_owned(plan) ? CLUSTER_CONTROL_ROOT_OK_PRIMARY
															 : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	if (own->root_publish_seq == UINT64_MAX || work->next.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	own->root_publish_seq++;
	own->published_at_usec = GetCurrentTimestamp();
	own->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE;
	work->next.publisher_incarnation[index] = self->origin_owner_incarnation;
	work->next.publisher_node[index] = self->origin_node_id;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = own->published_at_usec;
	if (*complete)
		work->next.header.v2.database_state = CLUSTER_CONTROL_ROOT_DATABASE_CLOSED;
	result = encode_extended_image(&work->next, work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!cluster_normal_stop_durable_close_owned(plan)
		|| !checkpoint_v2_wal_paths_current(work, self)
		|| !shutdown_v2_owner_current(ref, plan->epoch, own->validated_tail_lsn_exclusive,
									  work->serving_admitted))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = checkpoint_v2_input_observe(work, &work->old_view, own->validated_tail_lsn_exclusive,
										 work->checkpoint_crc);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(self, &work->base, &work->new_view, &work->after,
								 work->format_version);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!cluster_normal_stop_durable_close_owned(plan)
		|| !shutdown_v2_owner_current(ref, plan->epoch, own->validated_tail_lsn_exclusive,
									  work->serving_admitted))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return cluster_cf_control_projection_write_locked(&work->new_view);
}

static ClusterControlRootResult
normal_stop_close_version(const ClusterPhase1FullStopPlan *plan, bool *all_closed, uint16 version)
{
	CheckpointV2Work *work;
	ClusterWalSourceRef ref;
	ClusterControlRootResult result;
	uint64 members = 0;
	bool complete = false;
	bool pending = false;
	int index;

	if (all_closed != NULL)
		*all_closed = false;
	if (all_closed == NULL || plan == NULL || !plan->valid || !plan->pre2_root_observed
		|| !cluster_shared_config || !AmCheckpointerProcess() || !ShutdownRequestPending
		|| !enableFsync || !cluster_normal_stop_durable_close_owned(plan)
		|| !cluster_wal_thread_current_v2_ref(&ref) || ref.claim.identity.origin_thread_id == 0
		|| ref.claim.identity.origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| ref.claim.identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	index = ref.claim.identity.origin_thread_id - 1;
	if (index >= CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT || ref.claim.identity.origin_node_id != index
		|| plan->member_incarnations[index] != ref.claim.identity.origin_owner_incarnation
		|| plan->own_wal_started_at != ref.claim.identity.thread_claim_created_at
		|| !checkpoint_v2_owner_current(&ref.claim.identity, plan->epoch, ref.timeline, 0, false,
										&pending))
		return pending ? CLUSTER_CONTROL_ROOT_ADMISSION_PENDING : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (int node = 0; node < CLUSTER_PHASE1_FULL_STOP_MEMBER_COUNT; node++)
		if (plan->member_incarnations[node] != 0)
			members |= UINT64_C(1) << node;
	work = palloc0(sizeof(*work));
	work->serving_admitted = true;
	work->purpose = CHECKPOINT_V2_SHUTDOWN_EVIDENCE;
	work->format_version = version;
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i)
		work->wal_dirs[i] = -1;
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i)
		work->wal_segments[i] = -1;
	PG_TRY();
	{
		result = shutdown_v2_observe_work(work, &ref, plan->epoch, plan);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = normal_stop_v2_publish_work(work, &ref, plan, members, &complete);
	}
	PG_CATCH();
	{
		(void)checkpoint_v2_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = checkpoint_v2_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& (!cluster_normal_stop_durable_close_owned(plan)
			|| !shutdown_v2_owner_current(&ref, plan->epoch,
										  work->base.records[index].validated_tail_lsn_exclusive,
										  work->serving_admitted)))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*all_closed = complete;
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v2_shutdown_observe(const ClusterWalSourceRef *ref,
										 ClusterControlRootSnapshot *out,
										 ClusterControlRootFileToken *token)
{
	return shutdown_observe_version(ref, out, token, 2);
}

ClusterControlRootResult
cluster_control_root_v2_normal_stop_close(const ClusterPhase1FullStopPlan *plan, bool *all_closed)
{
	return normal_stop_close_version(plan, all_closed, 2);
}

/* Explicit new-format publishers share physical WAL/claim/anchor checks,
 * never old-format fallback or loss of another origin's pending reference. */
ClusterControlRootResult
cluster_control_root_v3_checkpoint_publish(const ClusterControlRootIdentity *self,
										   const ControlFileData *control, XLogRecPtr end,
										   ClusterControlRootSnapshot *out,
										   ClusterControlRootFileToken *token,
										   ControlFileData *view)
{
	return checkpoint_v2_publish(CHECKPOINT_V2_ONLINE, self, control, end, out, token, view, 3, NULL, NULL);
}

ClusterControlRootResult
cluster_control_root_v3_recovery_checkpoint_publish(
	const struct ClusterRecoveryCheckpointScopeV1 *scope, const ClusterControlRootIdentity *self,
	const ControlFileData *control, XLogRecPtr end, ClusterControlRootSnapshot *out,
	ClusterControlRootFileToken *token, ControlFileData *view)
{
	return cluster_control_root_v3_recovery_checkpoint_window_publish(scope, self, control,
		end, NULL, out, token, view);
}

static bool
checkpoint_window_alias(const uint8 *window, const void *ptr, size_t len)
{
	uintptr_t x = (uintptr_t)window, y = (uintptr_t)ptr;
	return window && ptr && (x <= y ? y - x < 160 : x - y < len);
}

ClusterControlRootResult
cluster_control_root_v3_checkpoint_window_publish(const ClusterControlRootIdentity *self,
	const ControlFileData *control, XLogRecPtr end, const uint8 native_window[160],
	ClusterControlRootSnapshot *out, ClusterControlRootFileToken *token, ControlFileData *view)
{
	if (checkpoint_window_alias(native_window, out, sizeof(*out))
		|| checkpoint_window_alias(native_window, token, sizeof(*token))
		|| checkpoint_window_alias(native_window, view, sizeof(*view)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return checkpoint_v2_publish(control != NULL && control->state == DB_SHUTDOWNED
		? CHECKPOINT_V2_SHUTDOWN_EVIDENCE : CHECKPOINT_V2_ONLINE,
		self, control, end, out, token, view, 3, NULL, native_window);
}

ClusterControlRootResult
cluster_control_root_v3_recovery_checkpoint_window_publish(
	const struct ClusterRecoveryCheckpointScopeV1 *scope, const ClusterControlRootIdentity *self,
	const ControlFileData *control, XLogRecPtr end, const uint8 native_window[160],
	ClusterControlRootSnapshot *out, ClusterControlRootFileToken *token, ControlFileData *view)
{
	if (checkpoint_window_alias(native_window, out, sizeof(*out))
		|| checkpoint_window_alias(native_window, token, sizeof(*token))
		|| checkpoint_window_alias(native_window, view, sizeof(*view)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return checkpoint_v2_publish(CHECKPOINT_V3_RECOVERY_ONLINE, self, control, end,
		out, token, view, 3, scope, native_window);
}

ClusterControlRootResult
cluster_control_root_v3_shutdown_checkpoint_publish(const ClusterControlRootIdentity *self,
													const ControlFileData *control, XLogRecPtr end,
													ClusterControlRootSnapshot *out,
													ClusterControlRootFileToken *token,
													ControlFileData *view)
{
	return checkpoint_v2_publish(CHECKPOINT_V2_SHUTDOWN_EVIDENCE, self, control, end, out, token,
								 view, 3, NULL, NULL);
}

/* PGRAC (S07): move this thread's physical retention lower forward to a
 * bound computed by the retained-cut census (cluster_wal_retained_cut.c)
 * under census_token.  The whole ROOT must still be the one the census read
 * and the anchor's native redo the one it used; the lower only moves
 * forward and never past that redo.  Only the lower and the publication
 * fields change: the anchor, tail and history are untouched.  WALR is held
 * from before CF; the new lower is durable and reread before return, so
 * WAL cleanup can only ever see the published value.
 * Author: SqlRush <sqlrush@gmail.com> */
static ClusterControlRootResult
retained_lower_publish_work(CheckpointV2Work *work, const ClusterControlRootIdentity *self,
							const ClusterControlRootFileToken *census, XLogRecPtr native_redo,
							XLogRecPtr lower, uint64 epoch, ClusterControlRootSnapshot *out)
{
	ClusterControlRootResult result;
	ClusterControlRootFileToken actual;
	ClusterControlRootSnapshot *record;
	ClusterWalPinResult walr_result;
	int index = self->origin_thread_id - 1;

	if (!acquire_clusterwide_cf(ShareLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ShareLock;
	result = read_thread_version(self, &work->base, &work->old_view, &work->before, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	record = &work->base.records[index];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->base.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| (work->base.header.v2.serving[cluster_node_id / 64]
			& (UINT64_C(1) << (cluster_node_id % 64)))
			   == 0
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| work->old_view.state != DB_IN_PRODUCTION)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (lower == record->checkpoint_lower_lsn) {
		*out = *record; /* already published */
		return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
	}
	if (!file_token_equal(census, &work->before)
		|| work->old_view.checkPointCopy.redo != native_redo)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (lower < record->checkpoint_lower_lsn || lower > native_redo
		|| native_redo > record->validated_tail_lsn_exclusive)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	if (work->base.header.file_txn_seq == UINT64_MAX || record->root_publish_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	if (!checkpoint_v2_owner_current(self, epoch, record->checkpoint_tli,
									 record->validated_tail_lsn_exclusive, work->serving_admitted,
									 NULL))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	make_read_token(&work->base, self->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->thread_token);
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, CLUSTER_CONTROL_ROOT_OK_PRIMARY);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	walr_result
		= cluster_wal_retention_root_publish_begin_exact(&work->thread_token, false, &work->walr);
	if (walr_result != CLUSTER_WAL_PIN_OK)
		return walr_result == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
													: CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	work->cf_mode = ExclusiveLock;
	result = read_thread_version(self, &work->next, &work->new_view, &actual, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!file_token_equal(&work->before, &actual))
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	record = &work->next.records[index];
	if (!checkpoint_v2_owner_current(self, epoch, record->checkpoint_tli,
									 record->validated_tail_lsn_exclusive, work->serving_admitted,
									 NULL))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	record->checkpoint_lower_lsn = lower;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE;
	work->next.publisher_incarnation[index] = self->origin_owner_incarnation;
	work->next.publisher_node[index] = self->origin_node_id;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	result = encode_extended_image(&work->next, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(self, &work->base, &work->new_view, &work->after, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (memcmp(work->base.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	*out = work->base.records[index];
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

ClusterControlRootResult
cluster_control_root_v3_retained_lower_publish(const ClusterControlRootIdentity *self,
											   const ClusterControlRootFileToken *census_token,
											   XLogRecPtr native_redo, XLogRecPtr lower,
											   ClusterControlRootSnapshot *out)
{
	CheckpointV2Work *work;
	ClusterControlRootSnapshot published;
	ClusterControlRootResult result;
	uint64 epoch;
	bool pending = false;

	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (self == NULL || census_token == NULL || out == NULL || !cluster_shared_config
		|| !AmCheckpointerProcess() || !enableFsync || self->origin_thread_id == 0
		|| self->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| native_redo == InvalidXLogRecPtr)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (lower == InvalidXLogRecPtr || lower > native_redo)
		return CLUSTER_CONTROL_ROOT_RANGE_INVALID;
	/* Never invert an outer CF hold into WALR acquisition. */
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	epoch = cluster_epoch_get_current();
	if (!cluster_serving_ready_check(&pending, NULL))
		return pending ? CLUSTER_CONTROL_ROOT_ADMISSION_PENDING : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	work = palloc0(sizeof(*work));
	work->serving_admitted = true;
	work->purpose = CHECKPOINT_V2_ONLINE;
	work->format_version = 3;
	for (size_t i = 0; i < lengthof(work->wal_dirs); ++i)
		work->wal_dirs[i] = -1;
	for (size_t i = 0; i < lengthof(work->wal_segments); ++i)
		work->wal_segments[i] = -1;
	memset(&published, 0, sizeof(published));
	PG_TRY();
	{
		result = retained_lower_publish_work(work, self, census_token, native_redo, lower, epoch,
											 &published);
	}
	PG_CATCH();
	{
		(void)checkpoint_v2_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = checkpoint_v2_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = published;
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_v3_shutdown_observe(const ClusterWalSourceRef *ref,
										 ClusterControlRootSnapshot *out,
										 ClusterControlRootFileToken *token)
{
	return shutdown_observe_version(ref, out, token, 3);
}

ClusterControlRootResult
cluster_control_root_v3_normal_stop_close(const ClusterPhase1FullStopPlan *plan, bool *all_closed)
{
	return normal_stop_close_version(plan, all_closed, 3);
}

/*
 * read_thread_claim_fields -- RF-ROOT P7 (contract, step ④d): read the
 * thread claim file (40-byte v1 layout) and extract the identity fields
 * (created_at / crc) for a migration-image record.  The claim is
 * write-once (spec-4.1), so this is the durable origin evidence.
 */
static bool
read_thread_claim_fields(uint16 thread_id, int32 node_id, ClusterControlRootIdentity *identity)
{
	ClusterWalThreadClaim claim;
	char dirname[MAXPGPATH];
	char dirpath[MAXPGPATH];
	char path[MAXPGPATH];
	struct stat st;
	size_t done = 0;
	int fd;

	if (identity == NULL)
		return false;
	cluster_wal_thread_dir_name(thread_id, dirname, sizeof(dirname));
	if (dirname[0] == '\0'
		|| snprintf(dirpath, sizeof(dirpath), "%s/%s", cluster_wal_threads_dir, dirname) <= 0
		|| (size_t)snprintf(dirpath, sizeof(dirpath), "%s/%s", cluster_wal_threads_dir, dirname)
			   >= sizeof(dirpath)
		|| lstat(dirpath, &st) != 0 || !S_ISDIR(st.st_mode))
		return false;
	if (snprintf(path, sizeof(path), "%s/%s", dirpath, CLUSTER_WAL_THREAD_CLAIM_FILENAME) <= 0
		|| (size_t)snprintf(path, sizeof(path), "%s/%s", dirpath, CLUSTER_WAL_THREAD_CLAIM_FILENAME)
			   >= sizeof(path))
		return false;
	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0 || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size != sizeof(claim)) {
		if (fd >= 0)
			CloseTransientFile(fd);
		return false;
	}
	while (done < sizeof(claim)) {
		ssize_t n = read(fd, (uint8 *)&claim + done, sizeof(claim) - done);

		if (n <= 0) {
			CloseTransientFile(fd);
			return false;
		}
		done += (size_t)n;
	}
	if (CloseTransientFile(fd) != 0
		|| !cluster_wal_thread_claim_validate(&claim, thread_id, node_id, NULL))
		return false;
	identity->thread_claim_created_at = claim.created_at;
	identity->thread_claim_crc32c = claim.crc;
	return true;
}

/*
 * RF-ROOT P9 verification step-2 (contract): the thread-WAL-stream reader for
 * the migration image.  The canonical root record needs the checkpoint
 * record's CRC and the validated tail-last record; both live in the
 * per-thread WAL stream (cluster_wal_threads_dir/thread_N), read through
 * XLogReader with thread-local segment callbacks (the stream is NOT the
 * local pg_wal).
 */
typedef struct MigrationWalReaderPrivate {
	char thread_dir[MAXPGPATH];
	uint32 tli; /* stream TLI (from the wal-state slot) */
} MigrationWalReaderPrivate;

static void
migration_wal_segment_open(XLogReaderState *state, XLogSegNo nextSegNo, TimeLineID *tli_p)
{
	MigrationWalReaderPrivate *priv = (MigrationWalReaderPrivate *)state->private_data;
	char fname[MAXFNAMELEN];
	char path[MAXPGPATH];
	int written;

	if (priv == NULL) {
		state->seg.ws_file = -1;
		return;
	}
	XLogFileName(fname, *tli_p, nextSegNo, state->segcxt.ws_segsize);
	written = snprintf(path, sizeof(path), "%s/%s", priv->thread_dir, fname);
	if (written <= 0 || (size_t)written >= sizeof(path)) {
		state->seg.ws_file = -1;
		return;
	}
	state->seg.ws_file = BasicOpenFile(path, O_RDONLY | PG_BINARY);
}

static void
migration_wal_segment_close(XLogReaderState *state)
{
	/* RF-ROOT P9 verification / implementation review: the segment was opened
	 * with BasicOpenFile (a raw fd, NOT the OpenTransientFile virtual-fd
	 * table), so CloseTransientFile here is an API pairing violation
	 * ("fd passed to CloseTransientFile was not obtained from
	 * OpenTransientFile") — close() directly, matching PostgreSQL's own
	 * wal_segment_close(). */
	if (state->seg.ws_file >= 0)
		close(state->seg.ws_file);
	state->seg.ws_file = -1;
}

static int
migration_wal_read_page(XLogReaderState *state, XLogRecPtr targetPagePtr, int reqLen,
						XLogRecPtr targetRecPtr, char *cur_page)
{
	MigrationWalReaderPrivate *priv = (MigrationWalReaderPrivate *)state->private_data;
	WALReadError errinfo;

	/* WALRead drives segment_open/close and pg_pread; a short read or a
	 * missing segment is a clean end of the stream (WOULDBLOCK), which the
	 * reader treats as EOF. */
	if (priv == NULL)
		return XLREAD_FAIL;
	if (!WALRead(state, cur_page, targetPagePtr, XLOG_BLCKSZ, priv->tli, &errinfo))
		return XLREAD_WOULDBLOCK;
	return XLOG_BLCKSZ;
}

/*
 * migration_wal_scan -- read the thread stream from the checkpoint redo
 * record up to the write position; extract the checkpoint record CRC and
 * the last complete record below the write position (tail-last).  A
 * missing checkpoint record or any read failure fails closed (the image
 * then cannot pass migration_image_validate — the round stays un-begun).
 */
static bool
migration_wal_scan(uint16 thread_id, uint32 tli, XLogRecPtr checkpoint_redo, XLogRecPtr write_pos,
				   uint32 *out_ckpt_crc, XLogRecPtr *out_tail_last_lsn, uint32 *out_tail_last_crc)
{
	MigrationWalReaderPrivate priv;
	XLogReaderState *reader;
	XLogRecPtr first_valid;
	const XLogRecord *record;
	char *errormsg;
	bool saw_checkpoint = false;

	if (out_ckpt_crc == NULL || out_tail_last_lsn == NULL || out_tail_last_crc == NULL || tli == 0
		|| XLogRecPtrIsInvalid(checkpoint_redo) || XLogRecPtrIsInvalid(write_pos)
		|| write_pos < checkpoint_redo)
		return false;
	*out_ckpt_crc = 0;
	*out_tail_last_lsn = 0;
	*out_tail_last_crc = 0;
	{
		char dirname[MAXPGPATH];

		memset(&priv, 0, sizeof(priv));
		priv.tli = tli;
		cluster_wal_thread_dir_name(thread_id, dirname, sizeof(dirname));
		if (dirname[0] == '\0'
			|| snprintf(priv.thread_dir, sizeof(priv.thread_dir), "%s/%s", cluster_wal_threads_dir,
						dirname)
				   <= 0
			|| (size_t)snprintf(priv.thread_dir, sizeof(priv.thread_dir), "%s/%s",
								cluster_wal_threads_dir, dirname)
				   >= sizeof(priv.thread_dir))
			return false;
	}
	reader = XLogReaderAllocate(wal_segment_size, NULL,
								XL_ROUTINE(.page_read = &migration_wal_read_page,
										   .segment_open = &migration_wal_segment_open,
										   .segment_close = &migration_wal_segment_close),
								&priv);
	if (reader == NULL)
		return false;
	first_valid = XLogFindNextRecord(reader, checkpoint_redo);
	if (XLogRecPtrIsInvalid(first_valid)) {
		XLogReaderFree(reader);
		return false;
	}
	for (;;) {
		record = XLogReadRecord(reader, &errormsg);
		if (record == NULL)
			break; /* clean end of stream */
		if (!saw_checkpoint) {
			/* The first record at the redo pointer is the checkpoint record. */
			*out_ckpt_crc = record->xl_crc;
			saw_checkpoint = true;
		}
		if (reader->ReadRecPtr >= write_pos)
			break;
		if (reader->EndRecPtr <= write_pos) {
			*out_tail_last_lsn = reader->ReadRecPtr;
			*out_tail_last_crc = record->xl_crc;
		}
	}
	XLogReaderFree(reader);
	return saw_checkpoint && *out_ckpt_crc != 0;
}

/*
 * cluster_control_root_build_migration_image -- RF-ROOT P7 (contract, step
 * ④d) + P9 verification (verified implementation): construct the create_prepared
 * migration image from the live shared state: wal-state registry slots
 * (checkpoint/tail bounds), thread claim files (origin evidence),
 * membership incarnations (owner binding) and the local storage identity.
 * Fail-closed: every non-empty slot must be STOPPED with a valid
 * checkpoint and zero merge-recovered bytes — OR ACTIVE and frozen by the
 * same round's all-member source-close BARRIER
 * (cluster_r4_bit22_source_close_current(round)): the online first-open
 * round freezes every member's writers first, so an ACTIVE slot is
 * provably quiesced (no offline STOPPED requirement).  Anything else
 * refuses the round before any file is touched.
 */
ClusterControlRootResult
cluster_control_root_build_migration_image(const ClusterControlRootMigrationRoundV1 *round,
										   ClusterControlRootMigrationImage *out)
{
	ClusterControlRootMigrationImage image;
	uint8 current_uuid[16];
	uint8 *first;
	uint8 *second;
	char path[MAXPGPATH];
	struct stat st;
	uint32 assigned = 0;
	uint16 i;
	int fd;

	if (out == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	memset(out, 0, sizeof(*out));
	/* RF-ROOT P9 verification / implementation review: the LOCAL image is
	 * filled field-by-field; without zeroing it first the reserved fields
	 * carry stack garbage (observed live: reserved42=1 -> snapshot_
	 * validate BAD_RESERVED -> create_prepared INVALID_ARGUMENT on the
	 * very first bit22 round).  Zero it with out so every reserved byte is
	 * deterministic. */
	memset(&image, 0, sizeof(image));
	if (cluster_wal_threads_dir == NULL || cluster_wal_threads_dir[0] == '\0'
		|| lstat(cluster_wal_threads_dir, &st) != 0 || !S_ISDIR(st.st_mode)
		|| snprintf(path, sizeof(path), "%s/%s", cluster_wal_threads_dir,
					CLUSTER_WAL_STATE_FILENAME)
			   <= 0
		|| !regular_or_absent_nosymlink(path, false))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	first = palloc(CLUSTER_WAL_STATE_FILE_SIZE);
	second = palloc(CLUSTER_WAL_STATE_FILE_SIZE);
	/* Read the registry once and validate the image (its embedded checksum
	 * rejects a torn read — the same guarantee the double-read in
	 * read_source_wal_state provides, without re-reading per slot). */
	fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0 || fstat(fd, &st) != 0 || st.st_size != CLUSTER_WAL_STATE_FILE_SIZE) {
		if (fd >= 0)
			CloseTransientFile(fd);
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	}
	if (pg_pread(fd, first, CLUSTER_WAL_STATE_FILE_SIZE, 0) != CLUSTER_WAL_STATE_FILE_SIZE
		|| CloseTransientFile(fd) != 0
		|| !cluster_wal_state_image_validate(first, CLUSTER_WAL_STATE_FILE_SIZE, NULL, NULL)) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_HASH_MISMATCH;
	}
	memcpy(second, first, CLUSTER_WAL_STATE_FILE_SIZE);
	image.system_identifier = GetSystemIdentifier();
	if (!current_storage_uuid(current_uuid)) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	}
	memcpy(image.storage_uuid, current_uuid, 16);
	if (!pg_strong_random(image.authority_uuid, 16)) {
		pfree(second);
		pfree(first);
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	/* RFC-4122 version-4 stamp: migration_image_validate requires
	 * uuid_v4_valid (version 4 + RFC variant bits) on the image authority
	 * UUID; pg_strong_random alone yields arbitrary bytes (1/64 chance of
	 * accidentally satisfying the nibble checks), which failed the live
	 * first-open create_prepared (INVALID_ARGUMENT) at the very first
	 * bit22 round — the fixture cast path never hit this because it
	 * carries an externally-minted v4 UUID. */
	image.authority_uuid[6] = (uint8)((image.authority_uuid[6] & UINT8_C(0x0f)) | UINT8_C(0x40));
	image.authority_uuid[8] = (uint8)((image.authority_uuid[8] & UINT8_C(0x3f)) | UINT8_C(0x80));
	image.created_at_usec = GetCurrentTimestamp();
	for (i = 0; i < CLUSTER_WAL_STATE_SLOT_COUNT; i++) {
		ClusterWalStateSlot slot;
		ClusterWalSlotVerdict verdict;
		ClusterControlRootSnapshot *record;

		memcpy(&slot, first + CLUSTER_WAL_STATE_SLOT_OFFSET(i + 1), sizeof(slot));
		verdict = cluster_wal_state_slot_classify(&slot, (uint16)(i + 1), -1, NULL);
		if (verdict == CLUSTER_WAL_SLOT_EMPTY)
			continue;
		if (verdict != CLUSTER_WAL_SLOT_OK || slot.checkpoint_redo_lsn == 0
			|| slot.merge_recovered_lsn != 0
			|| (slot.state != CLUSTER_WAL_SLOT_STATE_STOPPED
				&& !(slot.state == CLUSTER_WAL_SLOT_STATE_ACTIVE && round != NULL
					 && cluster_r4_bit22_source_close_current(round->transition_epoch,
															  round->prepare_generation)))) {
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		}
		record = &image.records[i];
		record->identity.system_identifier = image.system_identifier;
		memcpy(record->identity.storage_uuid, image.storage_uuid, 16);
		memcpy(record->identity.authority_uuid, image.authority_uuid, 16);
		record->identity.origin_thread_id = (uint16)(i + 1);
		record->identity.origin_node_id = slot.node_id;
		record->identity.origin_owner_incarnation
			= cluster_membership_get_last_admitted_incarnation(slot.node_id);
		if (record->identity.origin_owner_incarnation == 0
			|| !read_thread_claim_fields((uint16)(i + 1), slot.node_id, &record->identity)) {
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
		record->lifecycle = CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED;
		record->root_flags
			= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
			  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID;
		/* RF-ROOT P9 verification (contract): every snapshot_validate field
		 * must be backed — lineage/publish/kind/tli/CRC.  The record
		 * CRCs (checkpoint + tail-last) come from the WAL stream via
		 * migration_wal_scan (step b-2); the fold-recovery bounds are
		 * new-mint values (no recovery progress yet). */
		record->identity.root_lineage_seq = 1;
		record->root_publish_seq = 1;
		record->checkpoint_lower_lsn = slot.checkpoint_redo_lsn;
		record->checkpoint_tli = slot.tli;
		record->checkpoint_source_kind = CLUSTER_CONTROL_ROOT_CHECKPOINT_NATIVE_V1;
		record->validated_tail_lsn_exclusive = slot.highest_lsn;
		record->tail_tli = slot.tli;
		record->tail_validation_kind = CLUSTER_CONTROL_ROOT_TAIL_WAL_RECORD_SCAN_V1;
		record->recovered_through_lsn_exclusive = slot.checkpoint_redo_lsn;
		record->recovered_tli = slot.tli;
		if (!migration_wal_scan((uint16)(i + 1), slot.tli, slot.checkpoint_redo_lsn,
								slot.highest_lsn, &record->checkpoint_record_crc32c,
								&record->tail_last_record_lsn, &record->tail_last_record_crc32c)) {
			pfree(second);
			pfree(first);
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
		/* RF-ROOT P9 verification redo part 3: the scan fills the tail-last
		 * record fields; snapshot_validate requires the matching
		 * TAIL_LAST_RECORD_VALID flag whenever a tail-last record exists
		 * (and forbids the flag when the fields are empty — the
		 * checkpoint-at-write-pos degenerate case, where the scan leaves
		 * both zero).  Without the flag the live first-open image failed
		 * migration_image_validate (RANGE_INVALID) and create_prepared
		 * refused the round. */
		if (record->tail_last_record_lsn != 0 && record->tail_last_record_crc32c != 0)
			record->root_flags |= CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;
		record->published_at_usec = image.created_at_usec;
		record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT;
		assigned++;
	}
	image.assigned_record_count = assigned;
	pfree(second);
	pfree(first);
	*out = image;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static bool
prepared_work_ready(const ClusterControlRootPreparedWorkV1 *work,
					const ClusterControlRootMigrationRoundV1 *round)
{
	ClusterControlRootPreparedWorkV1 empty;

	if (work == NULL || round == NULL || work->release.job_generation == 0)
		return false;
	memset(&empty, 0, sizeof(empty));
	empty.release.job_generation = work->release.job_generation;
	return memcmp(work, &empty, sizeof(empty)) == 0 && MyProc != NULL && MyProcPid > 0
		   && CurrentResourceOwner != NULL && cluster_node_id >= 0
		   && round->coordinator_node_id == (uint32)cluster_node_id
		   && round->coordinator_incarnation != 0
		   && round->coordinator_incarnation == cluster_qvotec_get_self_incarnation()
		   && round->transition_epoch != 0 && round->transition_epoch == cluster_epoch_get_current()
		   && cluster_grd_redeclare_generation() != 0;
}

static void
prepared_work_bind(ClusterControlRootPreparedWorkV1 *work,
				   const ClusterControlRootMigrationRoundV1 *round)
{
	work->address = work;
	work->proc = MyProc;
	work->resource_owner = CurrentResourceOwner;
	work->pid = MyProcPid;
	work->procno = MyProc->pgprocno;
	work->generation = work->release.job_generation;
	work->owner_generation = cluster_grd_redeclare_generation();
	work->cf_cookie = cluster_cf_owner_cookie(ExclusiveLock);
	work->round = *round;
	work->result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	work->phase = CONTROL_ROOT_PREPARED_WORK_WRITING;
}

static bool
prepared_work_current(const ClusterControlRootPreparedWorkV1 *work)
{
	return CurrentResourceOwner == work->resource_owner && cluster_node_id >= 0
		   && (uint32)cluster_node_id == work->round.coordinator_node_id
		   && cluster_qvotec_get_self_incarnation() == work->round.coordinator_incarnation
		   && cluster_epoch_get_current() == work->round.transition_epoch
		   && cluster_grd_redeclare_generation() == work->owner_generation;
}

bool
cluster_control_root_prepared_job_identity_current_v1(const ClusterControlRootPreparedWorkV1 *work)
{
	return work != NULL && work->address == work && work->proc != NULL && MyProc == work->proc
		   && MyProcPid == work->pid && MyProc->pgprocno == work->procno && work->generation != 0
		   && work->release.job_generation == work->generation && !work->rejected
		   && (work->phase == CONTROL_ROOT_PREPARED_WORK_RETIRING
			   || work->phase == CONTROL_ROOT_PREPARED_WORK_CONSUMED)
		   && prepared_work_current(work);
}

static ClusterControlRootResult
prepared_work_consume(ClusterControlRootPreparedWorkV1 *work, ClusterCfJobResultV1 release,
					  ClusterControlRootFileToken *out_token)
{
	ClusterControlRootResult result;

	if (!prepared_work_current(work))
		work->rejected = true;
	if (release == CF_JOB_PENDING)
		return CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	if (release != CF_JOB_CONFIRMED)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = work->rejected ? CLUSTER_CONTROL_ROOT_STALE_TOKEN : work->result;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && out_token != NULL)
		*out_token = work->token;
	memset(&work->token, 0, sizeof(work->token));
	work->phase = CONTROL_ROOT_PREPARED_WORK_CONSUMED;
	return result;
}

static ClusterControlRootResult
prepared_work_release(ClusterControlRootPreparedWorkV1 *work, ClusterControlRootResult result,
					  const ClusterControlRootFileToken *token,
					  ClusterControlRootFileToken *out_token)
{
	work->result = result;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		work->token = *token;
	work->phase = CONTROL_ROOT_PREPARED_WORK_RETIRING;
	return cluster_control_root_prepared_job_poll_v1(work, out_token);
}

static ClusterControlRootResult
control_root_create_prepared(const ClusterControlRootMigrationImage *image,
							 const ClusterControlRootMigrationRoundV1 *round,
							 ClusterControlRootPreparedWorkV1 *work,
							 ClusterControlRootFileToken *out_token)
{
	ControlRootImage *root;
	ControlRootImage *primary;
	ControlRootImage *bak;
	ClusterControlRootFileToken token;
	ClusterControlRootResult result;
	uint8 round_bytes[80];
	uint8 current_uuid[16];
	uint16 i;

	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (!encode_round(round, round_bytes) || !migration_image_validate(image, round))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* A valid migration image describes bytes, not authority to create the
	 * cluster root.  Until the R4 cutover owner binds its exact proof, reject
	 * before storage-contract probing, CF acquisition, or file publication. */
	if (!cluster_control_root_create_authority_current_v1(image, round))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = storage_contract_check(image->storage_uuid, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!current_storage_uuid(current_uuid) || memcmp(current_uuid, image->storage_uuid, 16) != 0)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (work != NULL)
		prepared_work_bind(work, round);

	root = palloc(sizeof(*root));
	memset(root, 0, sizeof(*root));
	root->header.file_txn_seq = 1;
	root->header.system_identifier = image->system_identifier;
	memcpy(root->header.storage_uuid, image->storage_uuid, 16);
	memcpy(root->header.authority_uuid, image->authority_uuid, 16);
	root->header.activation_state = CLUSTER_CONTROL_ROOT_ACTIVATION_PREPARED;
	root->header.created_at_usec = image->created_at_usec;
	root->header.published_at_usec = GetCurrentTimestamp();
	root->header.migration_prepare_generation = round->prepare_generation;
	root->header.migration_transition_epoch = round->transition_epoch;
	root->header.source_feature_bitmap = round->source_feature_bitmap;
	root->header.target_feature_bitmap = round->target_feature_bitmap;
	if (!control_root_sha256(round_bytes, sizeof(round_bytes), root->header.migration_round_sha256))
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	else
		result = read_source_wal_state(image->records, NULL, root->header.source_wal_state_sha256,
									   round);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		for (i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; i++) {
			if (image->records[i].identity.system_identifier == 0)
				continue;
			root->records[i] = image->records[i];
			root->records[i].published_at_usec = GetCurrentTimestamp();
			root->records[i].lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT;
			encode_record(root->bytes + CLUSTER_CONTROL_ROOT_HEADER_BYTES
							  + (size_t)i * CLUSTER_CONTROL_ROOT_RECORD_BYTES,
						  &root->records[i], round->coordinator_incarnation,
						  round->coordinator_node_id,
						  CLUSTER_CONTROL_ROOT_PUBLISH_MIGRATION_IMPORT);
			root->present[i] = true;
		}
		encode_header(root);
		if (!publish_initial_image(root))
			result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	}
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		primary = palloc(sizeof(*primary));
		bak = palloc(sizeof(*bak));
		result = read_canonical_pair(primary, bak);
		if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
			|| memcmp(primary->bytes, root->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0
			|| memcmp(bak->bytes, root->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
			result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
		else {
			make_file_token(primary, &token);
			if (token.file_txn_seq == 0)
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
		pfree(bak);
		pfree(primary);
	}
	pfree(root);
	if (work != NULL)
		return prepared_work_release(work, result, &token, out_token);
	result = release_cf(ExclusiveLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && out_token != NULL)
		*out_token = token;
	return result;
}

static ClusterControlRootResult
control_root_activate_prepared(const ClusterControlRootFileToken *expected_token,
							   const uint8 expected_round_sha256[32],
							   const ClusterControlRootMigrationRoundV1 *round,
							   ClusterControlRootPreparedWorkV1 *work,
							   ClusterControlRootFileToken *out_token)
{
	ControlRootImage *primary;
	ControlRootImage *bak;
	ControlRootImage *updated;
	ClusterControlRootFileToken actual;
	ClusterControlRootFileToken token;
	ClusterControlRootResult result;
	uint8 source_hash[PG_SHA256_DIGEST_LENGTH];

	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (expected_token == NULL || expected_round_sha256 == NULL || round == NULL
		|| expected_token->file_txn_seq == 0
		|| expected_token->activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_PREPARED
		|| expected_token->format_version != CONTROL_ROOT_FORMAT_VERSION
		|| expected_token->record_count != CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| bytes_are_zero(expected_round_sha256, PG_SHA256_DIGEST_LENGTH))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* The PREPARED token and round hash establish freshness only.  Activation
	 * also requires the cutover owner's separately bound authority (the round
	 * carries the coordinator identity + ACK-binding fields for the proof). */
	if (!cluster_control_root_activate_authority_current_v1(expected_token, expected_round_sha256,
															round))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result = storage_contract_check(NULL, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!acquire_clusterwide_cf(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (work != NULL)
		prepared_work_bind(work, round);
	primary = palloc(sizeof(*primary));
	bak = palloc(sizeof(*bak));
	updated = palloc(sizeof(*updated));
	result = read_canonical_pair(primary, bak);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		make_file_token(primary, &actual);
		if (!file_token_equal(expected_token, &actual))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else if (memcmp(primary->header.migration_round_sha256, expected_round_sha256,
						PG_SHA256_DIGEST_LENGTH)
				 != 0)
			result = CLUSTER_CONTROL_ROOT_MIGRATION_ROUND_MISMATCH;
		else
			result = read_source_wal_state(
				primary->records, primary->header.source_wal_state_sha256, source_hash, round);
	}
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		memcpy(updated, primary, sizeof(*updated));
		if (updated->header.file_txn_seq == UINT64_MAX)
			result = CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
		else {
			updated->header.file_txn_seq++;
			updated->header.activation_state = CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE;
			updated->header.published_at_usec = GetCurrentTimestamp();
			encode_header(updated);
			if (!publish_updated_image(primary, updated))
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			else {
				ControlRootImage *readback = palloc(sizeof(*readback));
				uint8 current_uuid[16];
				char path[MAXPGPATH];

				if (!current_storage_uuid(current_uuid)
					|| !build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH))
					result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
				else
					result = read_one_image(path, current_uuid, GetSystemIdentifier(), readback);
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
					&& memcmp(readback->bytes, updated->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES)
						   != 0)
					result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
					make_file_token(readback, &token);
				pfree(readback);
			}
		}
	}
	pfree(updated);
	pfree(bak);
	pfree(primary);
	if (work != NULL)
		return prepared_work_release(work, result, &token, out_token);
	result = release_cf(ExclusiveLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && out_token != NULL)
		*out_token = token;
	return result;
}

ClusterControlRootResult
cluster_control_root_create_prepared(const ClusterControlRootMigrationImage *image,
									 const ClusterControlRootMigrationRoundV1 *round,
									 ClusterControlRootFileToken *out_token)
{
	return control_root_create_prepared(image, round, NULL, out_token);
}

ClusterControlRootResult
cluster_control_root_activate_prepared(const ClusterControlRootFileToken *expected_token,
									   const uint8 expected_round_sha256[32],
									   const ClusterControlRootMigrationRoundV1 *round,
									   ClusterControlRootFileToken *out_token)
{
	return control_root_activate_prepared(expected_token, expected_round_sha256, round, NULL,
										  out_token);
}

ClusterControlRootResult
cluster_control_root_create_prepared_job_v1(const ClusterControlRootMigrationImage *image,
											const ClusterControlRootMigrationRoundV1 *round,
											ClusterControlRootPreparedWorkV1 *work,
											ClusterControlRootFileToken *out_token)
{
	ClusterControlRootResult result;

	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (!prepared_work_ready(work, round))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	PG_TRY();
	{
		result = control_root_create_prepared(image, round, work, out_token);
	}
	PG_CATCH();
	{
		if (work->phase == CONTROL_ROOT_PREPARED_WORK_WRITING)
			work->phase = CONTROL_ROOT_PREPARED_WORK_RETIRING;
		PG_RE_THROW();
	}
	PG_END_TRY();
	return result;
}

ClusterControlRootResult
cluster_control_root_activate_prepared_job_v1(const ClusterControlRootFileToken *expected_token,
											  const uint8 expected_round_sha256[32],
											  const ClusterControlRootMigrationRoundV1 *round,
											  ClusterControlRootPreparedWorkV1 *work,
											  ClusterControlRootFileToken *out_token)
{
	ClusterControlRootResult result;

	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (!prepared_work_ready(work, round))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	PG_TRY();
	{
		result = control_root_activate_prepared(expected_token, expected_round_sha256, round, work,
												out_token);
	}
	PG_CATCH();
	{
		if (work->phase == CONTROL_ROOT_PREPARED_WORK_WRITING)
			work->phase = CONTROL_ROOT_PREPARED_WORK_RETIRING;
		PG_RE_THROW();
	}
	PG_END_TRY();
	return result;
}

ClusterControlRootResult
cluster_control_root_prepared_job_poll_v1(ClusterControlRootPreparedWorkV1 *work,
										  ClusterControlRootFileToken *out_token)
{
	ClusterCfJobResultV1 release;

	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if (work == NULL || work->address != work || work->proc == NULL || MyProc != work->proc
		|| MyProcPid != work->pid || MyProc->pgprocno != work->procno || work->generation == 0
		|| work->release.job_generation != work->generation
		|| work->phase != CONTROL_ROOT_PREPARED_WORK_RETIRING)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!prepared_work_current(work))
		work->rejected = true;
	/* ERROR before the first release leaves the original hold to start here.
	 * A cookie mismatch only refuses binding; it never proves completion.
	 * The original receipt, once bound, is always polled at its first address. */
	if (work->cf_cookie == 0
		|| (work->release.state == CF_JOB_RECEIPT_UNBOUND
				? cluster_cf_owner_cookie(ExclusiveLock) != work->cf_cookie
				: work->release.original.cookie != work->cf_cookie))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	release = work->release.state == CF_JOB_RECEIPT_UNBOUND
				  ? cluster_cf_unlock_job_v1(ExclusiveLock, NULL, &work->release)
				  : cluster_cf_job_retirement_poll_v1(&work->release);
	return prepared_work_consume(work, release, out_token);
}

static uint64
reason_mask(ClusterControlRootPublishReason reason)
{
	switch (reason) {
	case CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN:
	case CLUSTER_CONTROL_ROOT_PUBLISH_OWNER_REJOIN:
		return UINT64_C(0x3b);
	case CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE:
		return UINT64_C(0x39);
	case CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_DUTY_OPEN:
		return UINT64_C(0xb1);
	case CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_TAIL_VALIDATED:
		return CLUSTER_CONTROL_ROOT_PATCH_TAIL;
	case CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_PROGRESS:
		return CLUSTER_CONTROL_ROOT_PATCH_RECOVERY_PROGRESS;
	case CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_COMPLETE:
		return UINT64_C(0x21);
	case CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_RETIRE:
		return CLUSTER_CONTROL_ROOT_PATCH_LIFECYCLE;
	case CLUSTER_CONTROL_ROOT_PUBLISH_CONSERVATIVE_BOUND:
		return CLUSTER_CONTROL_ROOT_PATCH_CONSERVATIVE_BOUND;
	case CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE:
		return UINT64_C(0x38);
	case CLUSTER_CONTROL_ROOT_PUBLISH_FPW_STICKY:
		return CLUSTER_CONTROL_ROOT_PATCH_FPW_STICKY;
	default:
		return 0;
	}
}

static bool
patch_shape_valid(const ClusterControlRootPatch *patch, ClusterControlRootPublishReason reason)
{
	ClusterControlRootSnapshot allowed;
	uint64 mask = reason_mask(reason);

	if (patch == NULL || mask == 0 || patch->mask != mask || patch->reserved20 != 0
		|| patch->reserved24 != 0 || patch->expected_lifecycle < CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
		|| patch->expected_lifecycle > CLUSTER_CONTROL_ROOT_LIFECYCLE_RETIRED
		|| (patch->expected_flags_mask & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0
		|| (patch->expected_flags_value & ~patch->expected_flags_mask) != 0
		|| !snapshot_reserved_zero(&patch->desired)
		|| (patch->desired.root_flags & ~CLUSTER_CONTROL_ROOT_FLAGS_V1) != 0)
		return false;
	if (reason == CLUSTER_CONTROL_ROOT_PUBLISH_OWNER_REJOIN
		&& (patch->expected_lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
			|| patch->desired.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| patch->desired.identity.origin_owner_incarnation == 0
			|| patch->desired.identity.root_lineage_seq == 0))
		return false;
	/*
	 * RF-ROOT P6 (STOP-01 frozen THREAD_OPEN / THREAD_CLEAN_CLOSE
	 * transitions — Oracle clean-close/open mainline):  a clean shutdown
	 * closes the redo thread (OPEN -> CLOSED, owner lineage unchanged) and
	 * a normal restart reopens it (CLOSED -> OPEN with the fresh boot
	 * incarnation and lineage+1).  Crash / immediate-stop paths never write
	 * CLOSED and therefore never reach THREAD_OPEN (expected-lifecycle
	 * mismatch fails the CAS);  they stay on the survivor-driven
	 * failure-recovery FSM instead.
	 */
	if (reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE
		&& (patch->expected_lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| patch->desired.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED))
		return false;
	if (reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN
		&& (patch->expected_lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_CLOSED
			|| patch->desired.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN
			|| patch->desired.identity.origin_owner_incarnation == 0
			|| patch->desired.identity.root_lineage_seq == 0))
		return false;
	memset(&allowed, 0, sizeof(allowed));
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_LIFECYCLE) != 0)
		allowed.lifecycle = patch->desired.lifecycle;
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_OWNER_LINEAGE) != 0) {
		allowed.identity.origin_owner_incarnation
			= patch->desired.identity.origin_owner_incarnation;
		allowed.identity.root_lineage_seq = patch->desired.identity.root_lineage_seq;
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_CHECKPOINT) != 0) {
		allowed.checkpoint_tli = patch->desired.checkpoint_tli;
		allowed.checkpoint_source_kind = patch->desired.checkpoint_source_kind;
		allowed.checkpoint_lower_lsn = patch->desired.checkpoint_lower_lsn;
		allowed.checkpoint_record_crc32c = patch->desired.checkpoint_record_crc32c;
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_TAIL) != 0) {
		allowed.tail_tli = patch->desired.tail_tli;
		allowed.tail_validation_kind = patch->desired.tail_validation_kind;
		allowed.validated_tail_lsn_exclusive = patch->desired.validated_tail_lsn_exclusive;
		allowed.tail_last_record_lsn = patch->desired.tail_last_record_lsn;
		allowed.tail_last_record_crc32c = patch->desired.tail_last_record_crc32c;
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_RECOVERY_PROGRESS) != 0) {
		allowed.recovered_tli = patch->desired.recovered_tli;
		allowed.recovered_through_lsn_exclusive = patch->desired.recovered_through_lsn_exclusive;
		allowed.recovered_last_record_lsn = patch->desired.recovered_last_record_lsn;
		allowed.recovered_last_record_crc32c = patch->desired.recovered_last_record_crc32c;
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_CONSERVATIVE_BOUND) != 0) {
		allowed.conservative_bound_kind = patch->desired.conservative_bound_kind;
		allowed.conservative_commit_scn = patch->desired.conservative_commit_scn;
	}
	if ((mask
		 & (CLUSTER_CONTROL_ROOT_PATCH_CHECKPOINT | CLUSTER_CONTROL_ROOT_PATCH_TAIL
			| CLUSTER_CONTROL_ROOT_PATCH_RECOVERY_PROGRESS | CLUSTER_CONTROL_ROOT_PATCH_FPW_STICKY
			| CLUSTER_CONTROL_ROOT_PATCH_CONSERVATIVE_BOUND))
		!= 0)
		allowed.root_flags = patch->desired.root_flags;
	return memcmp(&allowed, &patch->desired, sizeof(allowed)) == 0;
}

static void
merge_flag_group(uint32 *flags, uint32 desired, uint32 group)
{
	*flags = (*flags & ~group) | (desired & group);
}

static bool
apply_patch(ClusterControlRootSnapshot *snapshot, const ClusterControlRootPatch *patch)
{
	uint64 mask = patch->mask;
	uint32 old_flags = snapshot->root_flags;

	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_LIFECYCLE) != 0)
		snapshot->lifecycle = patch->desired.lifecycle;
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_OWNER_LINEAGE) != 0) {
		snapshot->identity.origin_owner_incarnation
			= patch->desired.identity.origin_owner_incarnation;
		snapshot->identity.root_lineage_seq = patch->desired.identity.root_lineage_seq;
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_CHECKPOINT) != 0) {
		snapshot->checkpoint_tli = patch->desired.checkpoint_tli;
		snapshot->checkpoint_source_kind = patch->desired.checkpoint_source_kind;
		snapshot->checkpoint_lower_lsn = patch->desired.checkpoint_lower_lsn;
		snapshot->checkpoint_record_crc32c = patch->desired.checkpoint_record_crc32c;
		merge_flag_group(&snapshot->root_flags, patch->desired.root_flags,
						 CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID);
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_TAIL) != 0) {
		snapshot->tail_tli = patch->desired.tail_tli;
		snapshot->tail_validation_kind = patch->desired.tail_validation_kind;
		snapshot->validated_tail_lsn_exclusive = patch->desired.validated_tail_lsn_exclusive;
		snapshot->tail_last_record_lsn = patch->desired.tail_last_record_lsn;
		snapshot->tail_last_record_crc32c = patch->desired.tail_last_record_crc32c;
		merge_flag_group(&snapshot->root_flags, patch->desired.root_flags,
						 CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID
							 | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID);
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_RECOVERY_PROGRESS) != 0) {
		snapshot->recovered_tli = patch->desired.recovered_tli;
		snapshot->recovered_through_lsn_exclusive = patch->desired.recovered_through_lsn_exclusive;
		snapshot->recovered_last_record_lsn = patch->desired.recovered_last_record_lsn;
		snapshot->recovered_last_record_crc32c = patch->desired.recovered_last_record_crc32c;
		merge_flag_group(&snapshot->root_flags, patch->desired.root_flags,
						 CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
							 | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID);
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_FPW_STICKY) != 0) {
		if ((old_flags & CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF) != 0
			&& (patch->desired.root_flags & CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF) == 0)
			return false;
		merge_flag_group(&snapshot->root_flags, patch->desired.root_flags,
						 CLUSTER_CONTROL_ROOT_FLAG_FPW_WAS_OFF);
	}
	if ((mask & CLUSTER_CONTROL_ROOT_PATCH_CONSERVATIVE_BOUND) != 0) {
		snapshot->conservative_bound_kind = patch->desired.conservative_bound_kind;
		snapshot->conservative_commit_scn = patch->desired.conservative_commit_scn;
		merge_flag_group(&snapshot->root_flags, patch->desired.root_flags,
						 CLUSTER_CONTROL_ROOT_FLAG_CONSERVATIVE_SCN_VALID);
	}
	return true;
}

static bool
root_publish_requires_walr(ClusterControlRootPublishReason reason, bool *require_sealed_pin)
{
	*require_sealed_pin = false;
	switch (reason) {
	case CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN:
	case CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE:
	case CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_DUTY_OPEN:
	case CLUSTER_CONTROL_ROOT_PUBLISH_FAILURE_TAIL_VALIDATED:
	case CLUSTER_CONTROL_ROOT_PUBLISH_OWNER_REJOIN:
	case CLUSTER_CONTROL_ROOT_PUBLISH_CHECKPOINT_ADVANCE:
		return true;
	case CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_COMPLETE:
		*require_sealed_pin = true;
		return true;
	default:
		return false;
	}
}

/* PGRAC: only the existing post-IR terminal owner uses this v3 adapter.
 * It preserves immutable input references and never installs a pending writer
 * or grants serving. Author: SqlRush <sqlrush@gmail.com> */
typedef struct RecoveryCompleteCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	ClusterControlRootReadToken expected;
	ClusterControlRootPatch patch;
	ClusterWalRootPublishGuard *walr;
	int pid, node, publisher_node;
	uint64 epoch, generation, boot, system_identifier, publisher_incarnation;
	bool recovery, captured, waited;
} RecoveryCompleteCfWait;

typedef struct RecoveryCompleteV3Work {
	ControlRootImage base, next, observed;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootReadToken token;
	ClusterWalRootPublishGuard *walr;
	bool cf_held;
	int32 publisher_node;
	uint64 publisher_incarnation;
	RecoveryCompleteCfWait cf_wait;
} RecoveryCompleteV3Work;

static ClusterControlRootResult
recovery_complete_v3_cleanup(RecoveryCompleteV3Work *work, ClusterControlRootResult result)
{
	if (work->cf_held) {
		work->cf_held = false;
		result = release_cf(ExclusiveLock, result);
	}
	if (work->walr != NULL
		&& cluster_wal_retention_root_publish_end(&work->walr) != CLUSTER_WALR_RELEASE_CONFIRMED)
		result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	return result;
}

static bool
recovery_complete_v3_owner_current(const RecoveryCompleteV3Work *work,
								   const ClusterControlRootReadToken *expected)
{
	return cluster_node_id == work->publisher_node
		   && cluster_qvotec_get_self_incarnation() == work->publisher_incarnation
		   && work->publisher_incarnation != 0
		   && cluster_wal_retention_root_publish_sealed_current(work->walr, expected);
}

/* PGRAC: continue the original post-IR publication, never re-enter its
 * consumed one-shot authority. Its converted sealed WALR owner revalidates
 * released IR and borrowed formation/fence evidence without CF/ROOT I/O.
 * Author: SqlRush <sqlrush@gmail.com> */
static void
recovery_complete_cf_capture(RecoveryCompleteV3Work *work,
							 const ClusterControlRootReadToken *expected,
							 const ClusterControlRootPatch *patch)
{
	RecoveryCompleteCfWait *original = &work->cf_wait;

	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	memcpy(&original->expected, expected, sizeof(*expected));
	memcpy(&original->patch, patch, sizeof(*patch));
	original->walr = work->walr;
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->publisher_node = work->publisher_node;
	original->publisher_incarnation = work->publisher_incarnation;
	original->recovery = RecoveryInProgress();
	original->captured = true;
}

static bool
recovery_complete_cf_current(const RecoveryCompleteV3Work *work,
							 const ClusterControlRootReadToken *expected,
							 const ClusterControlRootPatch *patch)
{
	const RecoveryCompleteCfWait *original = &work->cf_wait;

	return original->captured && original->proc != NULL && original->latch != NULL
		   && original->owner != NULL && original->walr != NULL && MyProc == original->proc
		   && MyLatch == original->latch && MyProcPid == original->pid
		   && CurrentResourceOwner == original->owner && MyBackendType == B_STARTUP
		   && AmStartupProcess() && CritSectionCount == 0 && !LWLockHeldByMe(ControlFileLock)
		   && !ShutdownRequestPending && cluster_enabled && cluster_shared_config
		   && cluster_controlfile_shared_authority && enableFsync
		   && cluster_node_id == original->node && original->node >= 0
		   && original->node < CLUSTER_MAX_NODES && original->epoch != 0
		   && original->generation != 0 && original->boot != 0
		   && GetSystemIdentifier() == original->system_identifier
		   && cluster_epoch_get_current() == original->epoch
		   && cluster_grd_redeclare_generation() == original->generation
		   && cluster_qvotec_get_self_incarnation() == original->boot
		   && RecoveryInProgress() == original->recovery
		   && cluster_recovery_transport_components_current()
		   && memcmp(expected, &original->expected, sizeof(*expected)) == 0
		   && memcmp(patch, &original->patch, sizeof(*patch)) == 0 && work->walr == original->walr
		   && work->publisher_node == original->publisher_node
		   && work->publisher_incarnation == original->publisher_incarnation
		   && recovery_complete_v3_owner_current(work, expected);
}

static void
recovery_complete_cf_wait(RecoveryCompleteV3Work *work, const ClusterControlRootReadToken *expected,
						  const ClusterControlRootPatch *patch,
						  const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!recovery_complete_cf_current(work, expected, patch) || cluster_cf_held(ShareLock))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(ExclusiveLock, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!recovery_complete_cf_current(work, expected, patch))
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(ExclusiveLock);
		if (!held && !cluster_cf_held(ShareLock)) {
			if (!empty && cluster_cf_release_completed(ExclusiveLock, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(ShareLock)
			|| !cluster_cf_retirement_snapshot(ExclusiveLock, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(ExclusiveLock))
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 20,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("startup recovery completion cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=recovery_complete reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  reason, attempt->control_owner_id, attempt->request_id)));
}

static ClusterControlRootResult
recovery_complete_v3_work(RecoveryCompleteV3Work *work, const ClusterControlRootReadToken *expected,
						  const ClusterControlRootPatch *patch)
{
	const uint32 required
		= CLUSTER_CONTROL_ROOT_FLAG_CLAIM_VALID | CLUSTER_CONTROL_ROOT_FLAG_CHECKPOINT_VALID
		  | CLUSTER_CONTROL_ROOT_FLAG_TAIL_VALID | CLUSTER_CONTROL_ROOT_FLAG_TAIL_LAST_RECORD_VALID;
	const uint32 recovered = CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_VALID
							 | CLUSTER_CONTROL_ROOT_FLAG_RECOVERED_LAST_RECORD_VALID;
	ClusterControlRootResult result;
	ClusterWalPinResult pinned;
	ClusterControlRootFileToken file_token;
	ClusterControlRootReadToken actual;
	ClusterControlRootIdentity identity;
	ClusterWalSourceRef source_ref = { 0 };
	ClusterWalTailObservation tail;
	ControlFileData control;
	ClusterControlRootSnapshot *record;
	uint8 storage_uuid[16];
	uint32 node = expected->origin_thread_id - 1;
	bool startup = MyBackendType == B_STARTUP;

	/* Keep this recovery's sealed S through short reader conflicts. Each
	 * attempt rechecks the original owner and confirmed IR release; no CF
	 * lock, DATA work or converted guard may span the backoff. Exhaustion
	 * leaves the original worker responsible for deferral and cleanup. */
	for (int attempt = 0; attempt < 8; attempt++) {
		pinned = cluster_wal_retention_root_publish_begin_exact(expected, true, &work->walr);
		if (pinned != CLUSTER_WAL_PIN_UNAVAILABLE || work->walr != NULL || attempt == 7)
			break;
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();
		(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						1L << Min(attempt, 5), WAIT_EVENT_CLUSTER_THREAD_RECOVERY);
		CHECK_FOR_INTERRUPTS();
	}
	if (pinned != CLUSTER_WAL_PIN_OK)
		return pinned == CLUSTER_WAL_PIN_INVALID ? CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT
			   : pinned == CLUSTER_WAL_PIN_STALE ? CLUSTER_CONTROL_ROOT_STALE_TOKEN
												 : CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!recovery_complete_v3_owner_current(work, expected))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = storage_contract_check(NULL, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (startup)
		recovery_complete_cf_capture(work, expected, patch);
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;

		if (acquire_clusterwide_cf(ExclusiveLock))
			break;
		if (!startup || !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ExclusiveLock)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		recovery_complete_cf_wait(work, expected, patch, &attempt);
		work->cf_wait.waited = true;
	}
	work->cf_held = true;
	if (work->cf_wait.waited && !recovery_complete_cf_current(work, expected, patch))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!current_storage_uuid(storage_uuid))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	result = read_control_version(storage_uuid, GetSystemIdentifier(), &work->base, &control,
								  &file_token, CONTROL_ROOT_HEADER_VERSION_V3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!work->base.present[node])
		return CLUSTER_CONTROL_ROOT_ABSENT;
	make_read_token(&work->base, expected->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &actual);
	if (!read_token_equal(expected, &actual))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	record = &work->base.records[node];
	if (work->base.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| work->base.header.v2.database_state < CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
		|| work->base.header.v2.database_state > CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| work->base.startup[node].generation != 0
		|| (work->base.header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64))) != 0
		|| record->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| (record->root_flags & required) != required
		|| (record->root_flags & patch->expected_flags_mask) != patch->expected_flags_value
		|| patch->desired.root_flags != (record->root_flags | recovered)
		|| patch->desired.recovered_tli != record->tail_tli
		|| patch->desired.recovered_through_lsn_exclusive != record->validated_tail_lsn_exclusive
		|| patch->desired.recovered_last_record_lsn != record->tail_last_record_lsn
		|| patch->desired.recovered_last_record_crc32c != record->tail_last_record_crc32c)
		return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	if (record->root_publish_seq == UINT64_MAX || work->base.header.file_txn_seq == UINT64_MAX)
		return CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
	identity = record->identity;
	if (identity.origin_node_id == work->publisher_node
		&& identity.origin_owner_incarnation == work->publisher_incarnation)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	/* Authenticate physical inputs without changing the selected checkpoint. */
	result = read_thread_version(&identity, &work->observed, &control, &file_token, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->observed.bytes, work->base.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	source_ref.claim.identity = identity;
	source_ref.claim.database_incarnation = work->base.header.v2.database_incarnation;
	source_ref.claim.max_config_generation = work->base.header.v2.config_generation;
	memcpy(source_ref.claim.claim_sha256, work->base.refs[node].claim_sha256, 32);
	source_ref.timeline = record->tail_tli;
	result = cluster_wal_tail_visit_sealed(cluster_wal_threads_dir, &source_ref, wal_segment_size,
										   record, control.checkPoint, NULL, NULL, &tail);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work->next = work->base;
	record = &work->next.records[node];
	if (!apply_patch(record, patch))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	record->root_publish_seq++;
	record->published_at_usec = GetCurrentTimestamp();
	record->lifecycle_reason = CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_COMPLETE;
	work->next.publisher_node[node] = work->publisher_node;
	work->next.publisher_incarnation[node] = work->publisher_incarnation;
	work->next.header.file_txn_seq++;
	work->next.header.published_at_usec = record->published_at_usec;
	result = cluster_control_root_v3_encode(&work->next);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!recovery_complete_v3_owner_current(work, expected))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!publish_updated_image(&work->base, &work->next))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = read_thread_version(&identity, &work->observed, &control, &file_token, 3);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (memcmp(work->observed.bytes, work->next.bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES) != 0)
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!recovery_complete_v3_owner_current(work, expected))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	work->snapshot = work->observed.records[node];
	make_read_token(&work->observed, expected->origin_thread_id, CONTROL_ROOT_SOURCE_PRIMARY,
					&work->token);
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

static ClusterControlRootResult
recovery_complete_v3_publish(const ClusterControlRootReadToken *expected,
							 const ClusterControlRootPatch *patch, ClusterControlRootSnapshot *out,
							 ClusterControlRootReadToken *out_token)
{
	RecoveryCompleteV3Work *work;
	ClusterControlRootResult result;
	if (cluster_node_id < 0 || cluster_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| CritSectionCount != 0 || !cluster_enabled || !cluster_controlfile_shared_authority
		|| patch->expected_lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED
		|| patch->desired.lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_COMPLETE
		|| cluster_cf_held_is_clusterwide(ShareLock)
		|| cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	work = palloc0(sizeof(*work));
	work->publisher_node = cluster_node_id;
	work->publisher_incarnation = cluster_qvotec_get_self_incarnation();
	PG_TRY();
	{
		result = recovery_complete_v3_work(work, expected, patch);
	}
	PG_CATCH();
	{
		(void)recovery_complete_v3_cleanup(work, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	result = recovery_complete_v3_cleanup(work, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (out != NULL)
			*out = work->snapshot;
		if (out_token != NULL)
			*out_token = work->token;
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_rejoin_compare_and_publish_checked(
	const ClusterControlRootReadToken *expected_token, const ClusterControlRootPatch *patch,
	ClusterControlRootPublishReason reason, ClusterControlRootSnapshot *out_snapshot,
	ClusterControlRootReadToken *out_token, bool (*revalidate)(bool publishing))
{
	ControlRootImage *primary;
	ControlRootImage *bak;
	ControlRootImage *updated;
	ClusterControlRootReadToken actual;
	ClusterControlRootReadToken token;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootResult result;
	ClusterWalRootPublishGuard *walr_guard = NULL;
	ClusterWalPinResult walr_result;
	ClusterWalrReleaseResult walr_release_result;
	uint16 thread_id;
	bool require_sealed_pin;
	bool close_visible = false;
	bool alias
		= cluster_shared_config && reason == CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_COMPLETE
		  && (history_ranges_overlap(expected_token, sizeof(*expected_token), out_snapshot,
									 sizeof(*out_snapshot))
			  || history_ranges_overlap(expected_token, sizeof(*expected_token), out_token,
										sizeof(*out_token))
			  || history_ranges_overlap(patch, sizeof(*patch), out_snapshot, sizeof(*out_snapshot))
			  || history_ranges_overlap(patch, sizeof(*patch), out_token, sizeof(*out_token))
			  || history_ranges_overlap(out_snapshot, sizeof(*out_snapshot), out_token,
										sizeof(*out_token)));

	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (out_token != NULL)
		memset(out_token, 0, sizeof(*out_token));
	if ((revalidate != NULL
		 && (reason != CLUSTER_CONTROL_ROOT_PUBLISH_OWNER_REJOIN
			 && reason != CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN))
		|| alias || expected_token == NULL || expected_token->source != CONTROL_ROOT_SOURCE_PRIMARY
		|| expected_token->origin_thread_id == 0
		|| expected_token->origin_thread_id > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| expected_token->reserved20 != 0 || expected_token->reserved32 != 0
		|| !patch_shape_valid(patch, reason))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	/* RF-ROOT P5: the byte-exact CAS token proves root freshness, not caller
	 * authority.  Consume the backend-private authority bound by the owning
	 * publisher before CF acquisition or any file I/O. */
	if (!cluster_control_root_publish_authority_current_v1(expected_token, patch, reason))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE && !enableFsync)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	if (cluster_shared_config && reason == CLUSTER_CONTROL_ROOT_PUBLISH_RECOVERY_COMPLETE)
		return recovery_complete_v3_publish(expected_token, patch, out_snapshot, out_token);
	thread_id = expected_token->origin_thread_id;
	if (root_publish_requires_walr(reason, &require_sealed_pin)) {
		walr_result = cluster_wal_retention_root_publish_begin_exact(
			expected_token, require_sealed_pin, &walr_guard);
		if (walr_result == CLUSTER_WAL_PIN_INVALID)
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		if (walr_result == CLUSTER_WAL_PIN_STALE)
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (walr_result != CLUSTER_WAL_PIN_OK)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	}
	result = storage_contract_check(NULL, true);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		goto release_walr;
	if (!acquire_clusterwide_cf(ExclusiveLock)) {
		result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		goto release_walr;
	}
	primary = palloc(sizeof(*primary));
	bak = palloc(sizeof(*bak));
	updated = palloc(sizeof(*updated));
	result = read_canonical_pair(primary, bak);
	if ((result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		 || result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		&& !primary->present[thread_id - 1])
		result = CLUSTER_CONTROL_ROOT_ABSENT;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		make_read_token(primary, thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &actual);
		if (!read_token_equal(expected_token, &actual))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else if (primary->records[thread_id - 1].lifecycle != patch->expected_lifecycle
				 || (primary->records[thread_id - 1].root_flags & patch->expected_flags_mask)
						!= patch->expected_flags_value)
			result = CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
		else if ((reason == CLUSTER_CONTROL_ROOT_PUBLISH_OWNER_REJOIN
				  || reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_OPEN)
				 && (primary->records[thread_id - 1].identity.root_lineage_seq == UINT64_MAX
					 || patch->desired.identity.root_lineage_seq
							!= primary->records[thread_id - 1].identity.root_lineage_seq + 1
					 || patch->desired.identity.origin_owner_incarnation
							<= primary->records[thread_id - 1].identity.origin_owner_incarnation))
			result = CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	}
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
		memcpy(updated, primary, sizeof(*updated));
		snapshot = updated->records[thread_id - 1];
		if (updated->header.file_txn_seq == UINT64_MAX || snapshot.root_publish_seq == UINT64_MAX)
			result = CLUSTER_CONTROL_ROOT_SEQUENCE_EXHAUSTED;
		else if (!apply_patch(&snapshot, patch))
			result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
		else {
			snapshot.root_publish_seq++;
			snapshot.published_at_usec = GetCurrentTimestamp();
			snapshot.lifecycle_reason = reason;
			result = snapshot_validate(&snapshot, thread_id, updated->header.system_identifier,
									   updated->header.storage_uuid, updated->header.authority_uuid,
									   false);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			updated->records[thread_id - 1] = snapshot;
			encode_record(updated->bytes + CLUSTER_CONTROL_ROOT_HEADER_BYTES
							  + (size_t)(thread_id - 1) * CLUSTER_CONTROL_ROOT_RECORD_BYTES,
						  &snapshot, snapshot.identity.origin_owner_incarnation,
						  (uint32)cluster_node_id, reason);
			updated->header.file_txn_seq++;
			updated->header.published_at_usec = snapshot.published_at_usec;
			encode_header(updated);
			/* A CF wait and canonical read must not outlive the owning stage. */
			if (revalidate != NULL && !revalidate(true))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			else if (reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE)
				result = publish_thread_close(primary, updated, bak->bytes);
			else if (!publish_updated_image(primary, updated))
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
				ControlRootImage *readback = bak;
				uint8 current_uuid[16];
				char path[MAXPGPATH];

				close_visible = reason == CLUSTER_CONTROL_ROOT_PUBLISH_THREAD_CLEAN_CLOSE;
				if (!current_storage_uuid(current_uuid)
					|| !build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH))
					result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
				else
					result = read_one_image(path, current_uuid, GetSystemIdentifier(), readback);
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY
					&& memcmp(readback->bytes, updated->bytes, CLUSTER_CONTROL_ROOT_FILE_BYTES)
						   != 0)
					result = CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
					snapshot = readback->records[thread_id - 1];
					make_read_token(readback, thread_id, CONTROL_ROOT_SOURCE_PRIMARY, &token);
				}
			}
		}
	}
	/* Confirm the original grant after the validated readback, while
	 * the hold still belongs to this publisher. Release can retire a stale
	 * request successfully and is not evidence that the readback was held. */
	if (close_visible && !cluster_cf_held_is_clusterwide(ExclusiveLock))
		result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	pfree(updated);
	pfree(bak);
	pfree(primary);
	result = release_cf(ExclusiveLock, result);

release_walr:
	if (walr_guard != NULL) {
		walr_release_result = cluster_wal_retention_root_publish_end(&walr_guard);
		if (walr_release_result != CLUSTER_WALR_RELEASE_CONFIRMED)
			result = CLUSTER_CONTROL_ROOT_RELEASE_UNCERTAIN;
	}
	if (close_visible && result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		ereport(PANIC, (errmsg("could not confirm the published thread close (result %d)",
							   (int)result)));
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if (out_snapshot != NULL)
			*out_snapshot = snapshot;
		if (out_token != NULL)
			*out_token = token;
	}
	return result;
}

ClusterControlRootResult
cluster_control_root_compare_and_publish(const ClusterControlRootReadToken *expected_token,
										 const ClusterControlRootPatch *patch,
										 ClusterControlRootPublishReason reason,
										 ClusterControlRootSnapshot *out_snapshot,
										 ClusterControlRootReadToken *out_token)
{
	return cluster_control_root_rejoin_compare_and_publish_checked(expected_token, patch, reason,
																   out_snapshot, out_token, NULL);
}

/* PGRAC: keep the exact shared recovery source inside one owned read scope.
 * No raw reader/FD escapes to a caller and no provisional record is authority.
 * Author: SqlRush <sqlrush@gmail.com> */
typedef struct RecoveryWalCfWait {
	PGPROC *proc;
	Latch *latch;
	ResourceOwner owner;
	ClusterControlRootSnapshot expected;
	ClusterControlRootReadToken token;
	int pid, node;
	uint64 epoch, generation, boot, system_identifier;
	bool recovery, native_checkpoint, captured, waited;
} RecoveryWalCfWait;

typedef struct RecoveryWalVisitWork {
	ControlRootImage image;
	ClusterControlRootSnapshot expected;
	ClusterControlRootReadToken token;
	ClusterWalSourceRef ref;
	ControlFileData control;
	ClusterWalTailObservation tail;
	LOCKMODE cf_mode;
	bool native_checkpoint;
	uint8 native_window[160];
	RecoveryWalCfWait cf_wait;
	bool caller_owns_cf_retry;
	uint64 cf_deadline_ns;
	const uint64 *prepare_deadline;
} RecoveryWalVisitWork;

/* Keep this input-only operation's original owner across both ROOT intervals.
 * The snapshot/token still have to pass the original physical revalidation;
 * the wait grants neither serving nor recovery authority. */
static void
recovery_wal_cf_capture(RecoveryWalVisitWork *work)
{
	RecoveryWalCfWait *original = &work->cf_wait;

	original->proc = MyProc;
	original->latch = MyLatch;
	original->owner = CurrentResourceOwner;
	original->expected = work->expected;
	original->token = work->token;
	original->pid = MyProcPid;
	original->node = cluster_node_id;
	original->epoch = cluster_epoch_get_current();
	original->generation = cluster_grd_redeclare_generation();
	original->boot = cluster_qvotec_get_self_incarnation();
	original->system_identifier = GetSystemIdentifier();
	original->recovery = RecoveryInProgress();
	original->native_checkpoint = work->native_checkpoint;
	original->captured = true;
}

static bool
recovery_wal_cf_current(const RecoveryWalVisitWork *work)
{
	const RecoveryWalCfWait *original = &work->cf_wait;

	return original->captured && original->proc != NULL && original->latch != NULL
		   && original->owner != NULL && MyProc == original->proc && MyLatch == original->latch
		   && MyProcPid == original->pid && CurrentResourceOwner == original->owner
		   && MyBackendType == B_STARTUP && AmStartupProcess() && CritSectionCount == 0
		   && !LWLockHeldByMe(ControlFileLock) && !ShutdownRequestPending && cluster_enabled
		   && cluster_shared_config && cluster_controlfile_shared_authority
		   && cluster_node_id == original->node && original->node >= 0
		   && original->node < CLUSTER_MAX_NODES && original->epoch != 0
		   && original->generation != 0 && original->boot != 0
		   && GetSystemIdentifier() == original->system_identifier
		   && cluster_epoch_get_current() == original->epoch
		   && cluster_grd_redeclare_generation() == original->generation
		   && cluster_qvotec_get_self_incarnation() == original->boot
		   && RecoveryInProgress() == original->recovery
		   && cluster_recovery_transport_components_current()
		   && memcmp(&work->expected, &original->expected, sizeof(work->expected)) == 0
		   && memcmp(&work->token, &original->token, sizeof(work->token)) == 0
		   && work->native_checkpoint == original->native_checkpoint;
}

/* Same pre-write plan deadline, never a new duration or cleanup budget. */
static int
recovery_wal_prepare_budget(const RecoveryWalVisitWork *work, int ceiling)
{
	struct timespec now;
	uint64 ns;
	if (work->prepare_deadline == NULL)
		return ceiling;
	if (*work->prepare_deadline == 0)
		return 0;
	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0 || now.tv_sec < 0 || now.tv_nsec < 0
		|| now.tv_nsec >= NS_PER_S || (uint64)now.tv_sec > (UINT64_MAX - NS_PER_S) / NS_PER_S)
		return 0;
	ns = (uint64)now.tv_sec * NS_PER_S + (uint64)now.tv_nsec;
	return ns < *work->prepare_deadline
			   ? (int)Min((uint64)ceiling, (*work->prepare_deadline - ns) / NS_PER_MS)
			   : 0;
}
static bool
recovery_wal_prepare_current(const RecoveryWalVisitWork *work)
{
	return work->prepare_deadline == NULL || *work->prepare_deadline == 0
		   || recovery_wal_prepare_budget(work, 1) > 0;
}

static void
recovery_wal_cf_wait(const RecoveryWalVisitWork *work, const ClusterCfAttemptObservation *attempt)
{
	ClusterCfRetirementSnapshot retiring;
	bool empty = attempt->owner_state_at_return == CLUSTER_LOCK_OWNER_EMPTY;
	bool empty_waited = false;
	const char *reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";

	if (!recovery_wal_cf_current(work) || cluster_cf_held(ExclusiveLock))
		goto refuse;
	reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
	if (!empty
		&& (!cluster_cf_retirement_snapshot(ShareLock, NULL, &retiring)
			|| retiring.cookie != attempt->control_owner_id
			|| retiring.registry.message.key.holder.request_id != attempt->request_id
			|| retiring.registry.message.key.holder.cluster_epoch != attempt->request_epoch))
		goto refuse;
	for (;;) {
		ClusterCfRetirementSnapshot current;
		bool held;
		int wait_ms = recovery_wal_prepare_budget(work, 20);

		HandleStartupProcInterrupts();
		CHECK_FOR_INTERRUPTS();
		reason = "CONTEXT_CHANGED_AFTER_WAIT_SLICE";
		if (!recovery_wal_cf_current(work))
			goto refuse;
		reason = "ORIGINAL_PLAN_DEADLINE";
		if (wait_ms <= 0)
			goto refuse;
		ResetLatch(MyLatch);
		held = cluster_cf_held(ShareLock);
		if (!held && !cluster_cf_held(ExclusiveLock)) {
			if (!empty && cluster_cf_release_completed(ShareLock, retiring.cookie))
				return;
			if (empty) {
				if (empty_waited)
					return;
				empty_waited = true;
				(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, wait_ms,
								WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
				continue;
			}
		}
		reason = "CF_WAIT_IDENTITY_OR_COMPLETION";
		if (empty || !held || cluster_cf_held(ExclusiveLock)
			|| !cluster_cf_retirement_snapshot(ShareLock, NULL, &current)
			|| current.cookie != retiring.cookie
			|| current.registry.handle.slot != retiring.registry.handle.slot
			|| current.registry.handle.generation != retiring.registry.handle.generation
			|| memcmp(&current.registry.owner, &retiring.registry.owner,
					  sizeof(current.registry.owner))
				   != 0
			|| memcmp(&current.registry.message.key, &retiring.registry.message.key,
					  sizeof(current.registry.message.key))
				   != 0)
			goto refuse;
		cluster_lock_owners_service_poll();
		cluster_cf_retirement_poll();
		if (cluster_cf_held(ShareLock)) {
			wait_ms = recovery_wal_prepare_budget(work, 20);
			reason = "ORIGINAL_PLAN_DEADLINE";
			if (wait_ms <= 0)
				goto refuse;
			(void)WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, wait_ms,
							WAIT_EVENT_CLUSTER_STARTUP_PHASE_3);
		}
	}
refuse:
	ereport(FATAL, (errcode(ERRCODE_CLUSTER_MERGED_RECOVERY_BLOCKED),
					errmsg("startup recovery input cannot continue its control-file wait"),
					errdetail("PGRAC_FAMILY=STARTUP_CONTROL consumer=recovery_wal reason=%s "
							  "cookie=" UINT64_FORMAT " request=" UINT64_FORMAT,
							  reason, attempt->control_owner_id, attempt->request_id)));
}

static ClusterControlRootResult
recovery_wal_visit_root(RecoveryWalVisitWork *work)
{
	ClusterControlRootFileToken file_token;
	ClusterControlRootReadToken actual;
	ClusterControlRootResult result;
	unsigned node = work->expected.identity.origin_node_id;
	bool startup = MyBackendType == B_STARTUP;

	if (startup && !work->cf_wait.captured)
		recovery_wal_cf_capture(work);
	if (work->cf_wait.waited && !recovery_wal_cf_current(work))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	for (;;) {
		ClusterCfAttemptObservation attempt;
		uint64 before = startup ? cluster_cf_attempt_sequence() : 0;
		bool acquired;

		if (!recovery_wal_prepare_current(work))
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		if (work->caller_owns_cf_retry || work->prepare_deadline != NULL) {
			acquired = cluster_cf_lock_deadline_v1(ShareLock, work->prepare_deadline != NULL
																  ? *work->prepare_deadline
																  : work->cf_deadline_ns);
			if (acquired && !cluster_cf_held_is_clusterwide(ShareLock)) {
				(void)cluster_cf_unlock_confirmed(ShareLock);
				return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
			}
		} else
			acquired = acquire_clusterwide_cf(ShareLock);
		if (acquired)
			break;
		/* The set owner must release every IR before waiting. Even zero
		 * mode returns the original typed failure without a nested retry. */
		if (work->caller_owns_cf_retry || !startup
			|| !cluster_cf_last_attempt_since(before, &attempt)
			|| !cluster_cf_attempt_wait_slice(&attempt) || attempt.mode != ShareLock)
			return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
		recovery_wal_cf_wait(work, &attempt);
		work->cf_wait.waited = true;
	}
	work->cf_mode = ShareLock;
	if (work->cf_wait.waited && !recovery_wal_cf_current(work))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	else
		result = read_thread_input_window(&work->expected.identity, &work->image, &work->control,
										  &file_token, CONTROL_ROOT_HEADER_VERSION_V3,
										  work->native_checkpoint,
										  work->native_checkpoint ? work->native_window : NULL);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		make_read_token(&work->image, node + 1, CONTROL_ROOT_SOURCE_PRIMARY, &actual);
		if (!read_token_equal(&work->token, &actual)
			|| memcmp(&work->expected, &work->image.records[node], sizeof(work->expected)) != 0
			|| work->image.startup[node].generation != 0)
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else {
			work->ref.claim.identity = work->expected.identity;
			work->ref.claim.database_incarnation = work->image.header.v2.database_incarnation;
			work->ref.claim.max_config_generation = work->image.header.v2.config_generation;
			memcpy(work->ref.claim.claim_sha256, work->image.refs[node].claim_sha256, 32);
			work->ref.timeline = work->expected.checkpoint_tli;
			if (!cluster_wal_claim_v2_ref_valid(&work->ref.claim) || work->ref.timeline == 0)
				result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		}
	}
	work->cf_mode = NoLock;
	result = release_cf(ShareLock, result);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY && !recovery_wal_prepare_current(work))
		result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	return result;
}

static ClusterControlRootResult
recovery_wal_source(const ClusterControlRootSnapshot *expected,
					const ClusterControlRootReadToken *token, ClusterWalSourceRef *out,
					XLogRecPtr *native_redo, bool caller_owns_cf_retry, uint64 deadline_ns)
{
	RecoveryWalVisitWork *work;
	ClusterControlRootResult result;

	if (history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| history_ranges_overlap(token, sizeof(*token), out, sizeof(*out))
		|| history_ranges_overlap(expected, sizeof(*expected), native_redo, sizeof(*native_redo))
		|| history_ranges_overlap(token, sizeof(*token), native_redo, sizeof(*native_redo))
		|| history_ranges_overlap(out, sizeof(*out), native_redo, sizeof(*native_redo)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (native_redo != NULL)
		*native_redo = InvalidXLogRecPtr;
	if (expected == NULL || token == NULL || out == NULL || native_redo == NULL
		|| expected->identity.origin_node_id < 0
		|| expected->identity.origin_node_id >= CLUSTER_MAX_NODES
		|| expected->identity.origin_thread_id != expected->identity.origin_node_id + 1
		|| expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_enabled || !cluster_shared_config || !cluster_controlfile_shared_authority
		|| CritSectionCount != 0 || expected->identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(expected->identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->expected = *expected;
	work->token = *token;
	work->caller_owns_cf_retry = caller_owns_cf_retry;
	work->cf_deadline_ns = deadline_ns;
	PG_TRY();
	{
		result = recovery_wal_visit_root(work);
	}
	PG_CATCH();
	{
		if (work->cf_mode != NoLock)
			(void)release_cf(work->cf_mode, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		*out = work->ref;
		*native_redo = work->control.checkPointCopy.redo;
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_recovery_source_v1(const ClusterControlRootSnapshot *expected,
										const ClusterControlRootReadToken *token,
										ClusterWalSourceRef *out, XLogRecPtr *native_redo)
{
	return recovery_wal_source(expected, token, out, native_redo, false, 0);
}

ClusterControlRootResult
cluster_control_root_recovery_source_deadline_v1(const ClusterControlRootSnapshot *expected,
												 const ClusterControlRootReadToken *token,
												 ClusterWalSourceRef *out, XLogRecPtr *native_redo,
												 uint64 deadline_ns)
{
	return recovery_wal_source(expected, token, out, native_redo, true, deadline_ns);
}

static ClusterControlRootResult
recovery_wal_checkpoint(const ClusterControlRootSnapshot *expected,
						const ClusterControlRootReadToken *token,
						ClusterWalRecoveryCheckpointV1 *out, const uint64 *deadline)
{
	RecoveryWalVisitWork *work;
	ClusterControlRootResult result;

	if (history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| history_ranges_overlap(token, sizeof(*token), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (expected == NULL || token == NULL || out == NULL || expected->identity.origin_node_id < 0
		|| expected->identity.origin_node_id >= CLUSTER_MAX_NODES
		|| expected->identity.origin_thread_id != expected->identity.origin_node_id + 1
		|| expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_enabled || !cluster_shared_config || !cluster_controlfile_shared_authority
		|| CritSectionCount != 0 || expected->identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(expected->identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->expected = *expected;
	work->token = *token;
	work->native_checkpoint = true;
	work->prepare_deadline = deadline;
	PG_TRY();
	{
		result = recovery_wal_visit_root(work);
	}
	PG_CATCH();
	{
		if (work->cf_mode != NoLock)
			(void)release_cf(work->cf_mode, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	/* Publish only after the original CF release is confirmed. In particular
	 * never export the common nextXid projection as this source's base era. */
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		out->source = work->ref;
		out->checkpoint_start = work->control.checkPoint;
		memcpy(&out->checkpoint, &work->control.checkPointCopy, sizeof(out->checkpoint));
		memcpy(out->native_window, work->native_window, sizeof(out->native_window));
	}
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_recovery_checkpoint_v1(const ClusterControlRootSnapshot *expected,
											const ClusterControlRootReadToken *token,
											ClusterWalRecoveryCheckpointV1 *out)
{
	return recovery_wal_checkpoint(expected, token, out, NULL);
}
ClusterControlRootResult
cluster_control_root_recovery_checkpoint_deadline_v1(const ClusterControlRootSnapshot *expected,
													 const ClusterControlRootReadToken *token,
													 ClusterWalRecoveryCheckpointV1 *out,
													 uint64 deadline_ns)
{
	if (MyBackendType != B_STARTUP)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return recovery_wal_checkpoint(expected, token, out, &deadline_ns);
}

static ClusterControlRootResult
recovery_wal_visit(const ClusterControlRootSnapshot *expected,
				   const ClusterControlRootReadToken *token, ClusterWalRecordVisitor visitor,
				   void *arg, ClusterWalTailObservation *out, bool sync_inputs,
				   const uint64 *deadline)
{
	RecoveryWalVisitWork *work;
	ClusterControlRootResult result;
	bool alias = history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
				 || history_ranges_overlap(token, sizeof(*token), out, sizeof(*out));
	if (out != NULL)
		memset(out, 0, sizeof(*out));
	if (alias || expected == NULL || token == NULL || out == NULL
		|| expected->identity.origin_node_id < 0
		|| expected->identity.origin_node_id >= CLUSTER_MAX_NODES
		|| expected->identity.origin_thread_id != expected->identity.origin_node_id + 1
		|| expected->lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_RECOVERY_REQUIRED)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_enabled || !cluster_shared_config || !cluster_controlfile_shared_authority
		|| CritSectionCount != 0 || expected->identity.system_identifier != GetSystemIdentifier())
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(expected->identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	work = palloc0(sizeof(*work));
	work->expected = *expected;
	work->token = *token;
	work->prepare_deadline = deadline;
	PG_TRY();
	{
		result = recovery_wal_visit_root(work);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (sync_inputs)
				result = cluster_wal_tail_sync_sealed_v1(cluster_wal_threads_dir, &work->ref,
														 wal_segment_size, &work->expected,
														 work->control.checkPoint, &work->tail);
			else
				result = cluster_wal_tail_visit_sealed(
					cluster_wal_threads_dir, &work->ref, wal_segment_size, &work->expected,
					work->control.checkPoint, visitor, arg, &work->tail);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
			result = recovery_wal_visit_root(work);
	}
	PG_CATCH();
	{
		if (work->cf_mode != NoLock)
			(void)release_cf(work->cf_mode, CLUSTER_CONTROL_ROOT_IO_ERROR);
		pfree(work);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = work->tail;
	pfree(work);
	return result;
}

ClusterControlRootResult
cluster_control_root_recovery_visit(const ClusterControlRootSnapshot *expected,
									const ClusterControlRootReadToken *token,
									ClusterWalRecordVisitor visitor, void *arg,
									ClusterWalTailObservation *out)
{
	return recovery_wal_visit(expected, token, visitor, arg, out, false, NULL);
}

ClusterControlRootResult
cluster_control_root_recovery_sync_v1(const ClusterControlRootSnapshot *expected,
									  const ClusterControlRootReadToken *token,
									  ClusterWalTailObservation *out)
{
	return recovery_wal_visit(expected, token, NULL, NULL, out, true, NULL);
}

ClusterControlRootResult
cluster_control_root_recovery_visit_deadline_v1(const ClusterControlRootSnapshot *expected,
												const ClusterControlRootReadToken *token,
												ClusterWalRecordVisitor visitor, void *arg,
												ClusterWalTailObservation *out, uint64 deadline_ns)
{
	if (MyBackendType != B_STARTUP)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	return recovery_wal_visit(expected, token, visitor, arg, out, false, &deadline_ns);
}

ClusterControlRootResult
cluster_control_root_revalidate(const ClusterControlRootReadToken *token,
								const ClusterControlRootIdentity *expected_identity,
								ClusterControlRootSnapshot *out_snapshot)
{
	ClusterControlRootReadToken fresh;
	ClusterControlRootSnapshot snapshot;
	ClusterControlRootResult result;

	if (out_snapshot != NULL)
		memset(out_snapshot, 0, sizeof(*out_snapshot));
	if (token == NULL || expected_identity == NULL)
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	result
		= cluster_control_root_read_canonical(token->origin_thread_id, expected_identity,
											  CLUSTER_CONTROL_ROOT_READ_STRONG, &snapshot, &fresh);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& result != CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED)
		return result;
	if (!read_token_equal(token, &fresh))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (out_snapshot != NULL)
		*out_snapshot = snapshot;
	return result;
}

/*
 * cluster_control_root_round_sha256 -- RF-ROOT P7 (contract): the round
 * wire-encoded sha256 (same bytes create_prepared stores in the root header
 * migration_round_sha256).  The cutover driver needs it to stage the seam.
 */
bool
cluster_control_root_round_sha256(const ClusterControlRootMigrationRoundV1 *round,
								  uint8 out_sha[PG_SHA256_DIGEST_LENGTH])
{
	uint8 round_bytes[80];

	if (round == NULL || out_sha == NULL || !encode_round(round, round_bytes))
		return false;
	return control_root_sha256(round_bytes, sizeof(round_bytes), out_sha);
}

ClusterControlRootResult
cluster_control_root_discard_inactive(const ClusterControlRootFileToken *expected_token,
									  const uint8 expected_round_sha256[32])
{
	/* P1 deliberately exposes no cutover path.  The R4 abort callback and its
	 * both-admissions-closed proof arrive at P2-P5; until then this API is
	 * fail-closed before CF or storage I/O. */
	(void)expected_token;
	(void)expected_round_sha256;
	return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
}

/* Control-selected inputs only. The original CF owner retains the lock across
 * the consumer's I/O; this API neither admits a writer nor publishes a ROOT. */
typedef struct ControlFileSelectionWorkV4 {
	int directory;
	bool committed_debt;
	ControlRootImage root;
	ControlFileData common;
	ClusterRecoveryRegistryDecodedV2 *decoded;
	ClusterRecoveryRegistryDecodedV3 *reservations;
	uint8 pair[133120], recheck[133120];
	ClusterRecoveryFileIdentityV2 selected;
	ClusterSharedConfigRef expected;
	ClusterControlFileKeyV2 key;
} ControlFileSelectionWorkV4;
/* Implemented beside the private debt codec. Only the recovery checkpointer
 * selects this projection; ordinary AVAILABLE reads never traverse DRF1. */
static bool control_recovered_committed_inventory_v4(const ControlFileSelectionWorkV4 *w,
	Size budget, ClusterRecoveryRegistryDecodedV3 **inventory);

static bool recovered_open_debt_registry(ClusterControlRelmapSelectionV2 *selection,
	const uint8 predecessor[128], const uint8 expected[128], uint8 staged[128]);

static const ClusterRecoveryRegistryV2 *
control_file_registry_v4(const ControlFileSelectionWorkV4 *w)
{
	const ClusterRecoveryRegistryV3 *r = cluster_recovery_registry_view_v3(w->reservations);
	return r ? &r->available : cluster_recovery_registry_view_v2(w->decoded);
}
static void
control_file_registry_destroy_v4(ControlFileSelectionWorkV4 *w)
{
	cluster_recovery_registry_destroy_v3(&w->reservations);
	cluster_recovery_registry_destroy_v2(&w->decoded);
}
static bool
control_file_registry_load_v4(ControlFileSelectionWorkV4 *w, Size budget)
{
	if (w->committed_debt)
		return control_recovered_committed_inventory_v4(w, budget, &w->reservations);
	if (cluster_recovery_registry_reference_valid_v2(w->pair + 512))
		return cluster_recovery_registry_load_selected_v2(w->directory, w->pair + 512, budget,
														  &w->decoded);
	return cluster_recovery_registry_load_selected_v3(
		w->directory, w->pair + 512, w->common.catalog_version_no, budget, &w->reservations);
}
static bool
control_file_registry_read_v4(ControlFileSelectionWorkV4 *w, Size budget)
{
	ClusterRecoveryRegistryDecodedV3 *fresh = NULL;
	bool ok;
	if (w->committed_debt) {
		ok = control_recovered_committed_inventory_v4(w, budget, &fresh);
		cluster_recovery_registry_destroy_v3(&fresh);
		return ok;
	}
	if (!w->reservations)
		return cluster_recovery_registry_read_v2(w->directory, control_file_registry_v4(w),
												 w->pair + 512, budget);
	ok = cluster_recovery_registry_load_selected_v3(w->directory, w->pair + 512,
													w->common.catalog_version_no, budget, &fresh);
	cluster_recovery_registry_destroy_v3(&fresh);
	return ok;
}
static ClusterControlRootResult
control_file_dependencies_v4(const ClusterSharedConfigRef *expected, ControlFileSelectionWorkV4 *w)
{
	ClusterSharedConfigRef actual;
	ClusterSharedConfigImage image;
	ClusterControlRootResult result;
	config_root_reference(&w->root, &actual);
	if (memcmp(&actual, expected, sizeof(actual)))
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	result = cluster_cf_control_image_read_locked(w->root.header.v2.control_image_generation,
												  w->root.header.v2.control_image_sha256,
												  expected->identity.system_identifier, &w->common);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	memset(&image, 0, sizeof(image));
	result = cluster_shared_config_read_locked(cluster_shared_data_dir, &actual, &image);
	cluster_shared_config_free(&image);
	return result;
}
static bool
control_file_key_matches_v4(const ClusterControlFileKeyV2 *k,
							const ClusterRecoveryFileIdentityV2 *f)
{
	return k->kind == f->kind && k->origin == f->origin && k->database_oid == f->database_oid
		   && k->tablespace_oid == f->tablespace_oid && k->object_id == f->object_id;
}
static ClusterControlRootResult
control_file_select_v4(const ClusterSharedConfigRef *expected, const ClusterControlFileKeyV2 *key,
					   Size budget, ControlFileSelectionWorkV4 *w)
{
	const ClusterRecoveryRegistryV2 *r;
	bool found = false;
	uint8 selected[128];
	ClusterControlRootResult result;
	if (!cluster_control_root_registry_capture_v4(w->directory, expected->identity.storage_uuid,
												  expected->identity.system_identifier, w->pair,
												  &w->root))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (w->root.header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| (w->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
			&& w->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_CLOSED
			&& w->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED
			&& w->root.header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING))
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	result = control_file_dependencies_v4(expected, w);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!control_file_registry_load_v4(w, budget))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	r = control_file_registry_v4(w);
	if (r->system_identifier != expected->identity.system_identifier
		|| r->database_incarnation != expected->identity.database_incarnation
		|| memcmp(r->storage_uuid, expected->identity.storage_uuid, 16)
		|| r->coverage.control_generation != w->root.header.file_txn_seq)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	for (uint64 i = 0; i < r->coverage.source_count; i++)
		if (memcmp(r->coverage.sources[i].source.claim.identity.authority_uuid,
				   w->root.header.authority_uuid, 16))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	for (uint64 i = 0; i < r->coverage.file_count; i++) {
		const ClusterRecoveryFileIdentityV2 *f = &r->coverage.files[i].identity;
		uint8 bytes[128];
		if (!control_file_key_matches_v4(key, f))
			continue;
		if (!cluster_recovery_file_identity_encode_v2(f, bytes, 128)
			|| (found && memcmp(bytes, selected, 128)))
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		w->selected = *f;
		memcpy(selected, bytes, 128);
		found = true;
	}
	if (!found)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	result = storage_contract_check(expected->identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	result = control_file_dependencies_v4(expected, w);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!cluster_control_root_registry_capture_v4(w->directory, expected->identity.storage_uuid,
												  expected->identity.system_identifier, w->recheck,
												  &w->root)
		|| memcmp(w->pair, w->recheck, sizeof(w->pair)))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}
ClusterControlRootResult
cluster_control_root_file_identity_read_locked_v4(const ClusterSharedConfigRef *expected,
												  const ClusterControlFileKeyV2 *key, Size budget,
												  ClusterRecoveryFileIdentityV2 *out)
{
	ControlFileSelectionWorkV4 *w;
	volatile ClusterControlRootResult result;
	ClusterSharedConfigRef captured;
	ClusterControlFileKeyV2 captured_key;
	char path[MAXPGPATH];
	int n;
	if (!expected || !key || !out || !expected->identity.system_identifier
		|| !expected->identity.database_incarnation || !expected->identity.generation
		|| key->kind <= CLUSTER_RECOVERY_FILE_UNKNOWN_V2
		|| key->kind > CLUSTER_RECOVERY_FILE_DEBT_V2 || key->origin >= 128 || budget < 256
		|| history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| history_ranges_overlap(key, sizeof(*key), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	captured = *expected;
	captured_key = *key;
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = storage_contract_check(captured.identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir);
	if (n <= 0 || n >= sizeof(path))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	w = palloc0(sizeof(*w));
	w->directory = -1;
	w->expected = captured;
	w->key = captured_key;
	PG_TRY();
	{
		w->directory = OpenTransientFile(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
		result = w->directory < 0 ? CLUSTER_CONTROL_ROOT_IO_ERROR
								  : control_file_select_v4(&w->expected, &w->key, budget, w);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			struct stat held, named;
			char current_path[MAXPGPATH];
			int length = snprintf(current_path, sizeof(current_path), "%s/global",
								  cluster_shared_data_dir);
			if (length <= 0 || length >= sizeof(current_path) || strcmp(current_path, path)
				|| fstat(w->directory, &held) || lstat(path, &named) || !S_ISDIR(named.st_mode)
				|| held.st_dev != named.st_dev || held.st_ino != named.st_ino
				|| memcmp(expected, &w->expected, sizeof(*expected))
				|| memcmp(key, &w->key, sizeof(*key)))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
	}
	PG_CATCH();
	{
		control_file_registry_destroy_v4(w);
		if (w->directory >= 0)
			CloseTransientFile(w->directory);
		pfree(w);
		PG_RE_THROW();
	}
	PG_END_TRY();
	control_file_registry_destroy_v4(w);
	if (w->directory >= 0 && CloseTransientFile(w->directory))
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (!cluster_cf_held_is_clusterwide(ShareLock)
		&& !cluster_cf_held_is_clusterwide(ExclusiveLock))
		result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = w->selected;
	pfree(w);
	return result;
}

/* The complete local selection remains under the caller's original CF. The
 * directory descriptor is ours; file identities still come ONLY from ROOT. */
/* Local to this selected ROOT and CF grant. Only populated after the second
 * complete read. The receipt cannot survive destruction of the selection. */
typedef struct RecoveredOpenInputs {
	ClusterSemanticRecoveryOpenV1 semantic;
	ConfigAuxCut control;
	ClusterControlRootFileToken before;
	uint64 table_generation;
	uint64 service_generation;
} RecoveredOpenInputs;

struct ClusterControlRelmapSelectionV2 {
	ControlFileSelectionWorkV4 work;
	RecoveredOpenInputs open_inputs;
	uint8 staged_open_reference[128];
	Size budget;
	uint64 count;
	uint64 cf_sequence;
	char path[MAXPGPATH];
	bool failed;
	bool mutation_attempted;
};

static bool control_relmap_live_v4(ClusterControlRelmapSelectionV2 *s)
{
	if (!s || s->failed)
		return false;
	if ((!cluster_cf_held_is_clusterwide(ShareLock) &&
		 !cluster_cf_held_is_clusterwide(ExclusiveLock)) ||
		s->cf_sequence != cluster_cf_attempt_sequence()) {
		s->failed = true;
		return false;
	}
	return true;
}

static bool control_relmap_address_v4(const ClusterRecoveryFileIdentityV2 *a,
									  const ClusterRecoveryFileIdentityV2 *b)
{
	return a->kind == b->kind && a->database_oid == b->database_oid &&
		   a->tablespace_oid == b->tablespace_oid && a->object_id == b->object_id;
}

static bool control_relmap_first_v4(const ClusterRecoveryCheckpointCoverageV2 *c, uint64 at)
{
	if (c->files[at].identity.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2)
		return false;
	for (uint64 i = 0; i < at; i++)
		if (control_relmap_address_v4(&c->files[i].identity, &c->files[at].identity))
			return false;
	return true;
}

static bool
control_relmap_inventory_records_v4(const ClusterRecoveryRegistryV2 *r, ControlRootImage *root,
									 const ClusterSharedConfigRef *expected, uint64 *count)
{
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	uint64 selected[2] = { 0, 0 };
	bool shared = false;
	if (r->system_identifier != expected->identity.system_identifier
		|| r->database_incarnation != expected->identity.database_incarnation
		|| memcmp(r->storage_uuid, expected->identity.storage_uuid, 16))
		return false;
	for (uint64 i = 0; i < c->source_count; i++) {
		const ClusterWalSourceRef *source = &c->sources[i].source;
		unsigned node = source->claim.identity.origin_node_id;
		if (node >= 128 || !root->present[node]
			|| !(root->header.v2.configured[node / 64] & (UINT64_C(1) << (node % 64)))
			|| memcmp(source->claim.identity.authority_uuid, root->header.authority_uuid, 16))
			return false;
		if (cluster_control_root_identity_equal(&source->claim.identity,
												&root->records[node].identity)
			&& !memcmp(source->claim.claim_sha256, root->refs[node].claim_sha256, 32))
			selected[node / 64] |= UINT64_C(1) << (node % 64);
	}
	if (memcmp(selected, root->header.v2.configured, sizeof(selected)))
		return false;
	for (uint64 i = 0; i < c->file_count; i++) {
		const ClusterRecoveryCheckpointFileV2 *f = &c->files[i];
		uint8 bytes[128];
		if (f->identity.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2)
			continue;
		if (f->copy_count != 2 || f->first_page || f->page_count != 1 || f->synced_bytes != 2304
			|| !OidIsValid(f->identity.tablespace_oid) || !root->present[f->identity.origin]
			|| !(root->header.v2.configured[f->identity.origin / 64]
				 & (UINT64_C(1) << (f->identity.origin % 64)))
			|| !cluster_recovery_file_identity_encode_v2(&f->identity, bytes, sizeof(bytes)))
			return false;
		if (!OidIsValid(f->identity.database_oid)) {
			if (f->identity.tablespace_oid != GLOBALTABLESPACE_OID || f->identity.object_id)
				return false;
			shared = true;
		} else if (f->identity.tablespace_oid == GLOBALTABLESPACE_OID)
			return false;
		for (uint64 j = 0; j < i; j++)
			if (control_relmap_address_v4(&f->identity, &c->files[j].identity)
				&& !cluster_recovery_file_identity_matches_v2(bytes, sizeof(bytes),
															  &c->files[j].identity))
				return false;
		if (control_relmap_first_v4(c, i))
			(*count)++;
	}
	return shared && *count != 0;
}

static bool
control_relmap_inventory_contents_v4(const ClusterRecoveryRegistryV2 *r, ControlRootImage *root,
									 const ClusterSharedConfigRef *expected, uint64 *count)
{
	return r->coverage.control_generation == root->header.file_txn_seq
		&& control_relmap_inventory_records_v4(r, root, expected, count);
}

static bool
control_relmap_inventory_v4(ClusterControlRelmapSelectionV2 *s)
{
	/* The selected debt container already matched the exact ROOT sequence.
	 * Its embedded coverage keeps its historical control generation. */
	if (s->work.committed_debt)
		return control_relmap_inventory_records_v4(control_file_registry_v4(&s->work), &s->work.root,
			&s->work.expected, &s->count);
	return control_relmap_inventory_contents_v4(control_file_registry_v4(&s->work), &s->work.root,
												&s->work.expected, &s->count);
}

static bool
control_relmap_distinct_v4(const ClusterControlRelmapSelectionV2 *s, const void *out, Size n)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	const ClusterRecoveryRegistryV3 *v3 = cluster_recovery_registry_view_v3(s->work.reservations);
	if (v3
		&& (history_ranges_overlap(v3, sizeof(*v3), out, n)
			|| history_ranges_overlap(v3->reservations,
									  v3->reservation_count * sizeof(*v3->reservations), out, n)))
		return false;
	if (!out || history_ranges_overlap(s, sizeof(*s), out, n)
		|| history_ranges_overlap(r, sizeof(*r), out, n)
		|| history_ranges_overlap(c->sources, c->source_count * sizeof(*c->sources), out, n)
		|| history_ranges_overlap(c->files, c->file_count * sizeof(*c->files), out, n))
		return false;
	for (uint64 i = 0; i < c->file_count; i++)
		if (history_ranges_overlap(c->files[i].sources,
								   c->files[i].source_count * sizeof(*c->files[i].sources), out, n))
			return false;
	return true;
}

/* Borrowers must reject output aliases before clearing or dereferencing them.
 * Reuse the original complete selection/vector bounds; no CF or I/O call. */
bool
cluster_control_root_relmap_selection_output_distinct_v4(const ClusterControlRelmapSelectionV2 *s,
	const void *out, Size length)
{
	return s != NULL && length != 0 && control_relmap_distinct_v4(s, out, length);
}

void
cluster_control_root_relmap_selection_destroy_v4(ClusterControlRelmapSelectionV2 **out)
{
	ClusterControlRelmapSelectionV2 *s;
	if (!out || !(s = *out))
		return;
	if (!control_relmap_distinct_v4(s, out, sizeof(*out)))
		return;
	*out = NULL;
	s->failed = true;
	control_file_registry_destroy_v4(&s->work);
	if (s->work.directory >= 0)
		CloseTransientFile(s->work.directory);
	pfree(s);
}

ClusterControlRootResult
cluster_control_root_relmap_selection_recheck_locked_v4(ClusterControlRelmapSelectionV2 *s)
{
	volatile ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!control_relmap_live_v4(s))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	PG_TRY();
	{
		struct stat held, named;
		char path[MAXPGPATH];
		int n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir);
		if (n > 0 && n < sizeof(path) && !strcmp(path, s->path) &&
			!fstat(s->work.directory, &held) && !lstat(path, &named) && S_ISDIR(named.st_mode) &&
			held.st_dev == named.st_dev && held.st_ino == named.st_ino) {
			result = storage_contract_check(s->work.expected.identity.storage_uuid, false);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY &&
				cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
				result = CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				result = control_file_dependencies_v4(&s->work.expected, &s->work);
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY &&
				!control_file_registry_read_v4(&s->work, s->budget))
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY &&
				(!cluster_control_root_registry_capture_v4(
					 s->work.directory, s->work.expected.identity.storage_uuid,
					 s->work.expected.identity.system_identifier, s->work.recheck, &s->work.root) ||
				 memcmp(s->work.pair, s->work.recheck, sizeof(s->work.pair))))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				result = control_file_dependencies_v4(&s->work.expected, &s->work);
			/* The final dependency read may itself observe a change. */
			if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY &&
				(!cluster_control_root_registry_capture_v4(
					 s->work.directory, s->work.expected.identity.storage_uuid,
					 s->work.expected.identity.system_identifier, s->work.recheck, &s->work.root) ||
				 memcmp(s->work.pair, s->work.recheck, sizeof(s->work.pair)) ||
				 fstat(s->work.directory, &held) || lstat(path, &named) ||
				 !S_ISDIR(named.st_mode) || held.st_dev != named.st_dev ||
				 held.st_ino != named.st_ino ||
				 (n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir)) <= 0 ||
				 n >= sizeof(path) || strcmp(path, s->path))) {
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			}
		}
	}
	PG_CATCH();
	{
		s->failed = true;
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (!control_relmap_live_v4(s))
		result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		s->failed = true;
	return result;
}

static ClusterControlRootResult
control_relmap_selection_read_locked_v4(
	const ClusterSharedConfigRef *expected, Size budget, bool recovered_open, ClusterControlRelmapSelectionV2 **out)
{
	ClusterControlRelmapSelectionV2 *s;
	volatile ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	ClusterSharedConfigRef captured;
	int n;
	if (!expected || !out || *out || !expected->identity.system_identifier ||
		!expected->identity.database_incarnation || !expected->identity.generation ||
		budget < 256 || history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ShareLock) &&
		!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	captured = *expected;
	result = storage_contract_check(captured.identity.storage_uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;
	s = palloc0(sizeof(*s));
	s->work.directory = -1;
	s->work.expected = captured;
	s->budget = budget;
	s->cf_sequence = cluster_cf_attempt_sequence();
	PG_TRY();
	{
		n = snprintf(s->path, sizeof(s->path), "%s/global", cluster_shared_data_dir);
		if (n > 0 && n < sizeof(s->path))
			s->work.directory =
				OpenTransientFile(s->path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (s->work.directory >= 0 &&
			cluster_control_root_registry_capture_v4(
				s->work.directory, captured.identity.storage_uuid,
				captured.identity.system_identifier, s->work.pair, &s->work.root)) {
			ControlRootImage *r = &s->work.root;
			result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			if (r->header.activation_state == CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE &&
				r->header.lineage_kind == PGRAC_CONTROL_LINEAGE_CREATION_V1 &&
				(r->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN ||
				 r->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_CLOSED ||
				 r->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED ||
				 r->header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)) {
				result = control_file_dependencies_v4(&captured, &s->work);
				if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
					s->work.committed_debt = recovered_open
						&& cluster_recovery_registry_debt_reference_valid_v1(
							s->work.pair + CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET,
							s->work.common.catalog_version_no);
					if (!control_file_registry_load_v4(&s->work, budget))
						result = CLUSTER_CONTROL_ROOT_IO_ERROR;
					else if (!control_relmap_inventory_v4(s))
						result = CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
					else
						result = cluster_control_root_relmap_selection_recheck_locked_v4(s);
				}
			}
		}
		if (memcmp(expected, &captured, sizeof(captured)))
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	PG_CATCH();
	{
		control_file_registry_destroy_v4(&s->work);
		if (s->work.directory >= 0)
			CloseTransientFile(s->work.directory);
		pfree(s);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		*out = s;
	else {
		control_file_registry_destroy_v4(&s->work);
		if (s->work.directory >= 0)
			CloseTransientFile(s->work.directory);
		pfree(s);
	}
	return result;
}

ClusterControlRootResult
cluster_control_root_relmap_selection_read_locked_v4(
	const ClusterSharedConfigRef *expected, Size budget, ClusterControlRelmapSelectionV2 **out)
{
	return control_relmap_selection_read_locked_v4(expected, budget, false, out);
}

uint64
cluster_control_root_relmap_selection_count_v4(ClusterControlRelmapSelectionV2 *s)
{
	return control_relmap_live_v4(s) ? s->count : 0;
}

bool
cluster_control_root_relmap_selection_at_v4(ClusterControlRelmapSelectionV2 *s, uint64 at,
												 ClusterRecoveryFileIdentityV2 *out)
{
	const ClusterRecoveryCheckpointCoverageV2 *c;
	uint64 index = 0;
	if (!control_relmap_live_v4(s) || at >= s->count ||
		!control_relmap_distinct_v4(s, out, sizeof(*out)))
		return false;
	c = &control_file_registry_v4(&s->work)->coverage;
	for (uint64 i = 0; i < c->file_count; i++)
		if (control_relmap_first_v4(c, i) && index++ == at) {
			*out = c->files[i].identity;
			return true;
		}
	return false;
}

bool
cluster_control_root_relmap_selection_lookup_v4(ClusterControlRelmapSelectionV2 *s, Oid db,
													 Oid ts, uint64 object,
													 ClusterRecoveryFileIdentityV2 *out)
{
	ClusterRecoveryFileIdentityV2 value;
	if (!control_relmap_live_v4(s) || !control_relmap_distinct_v4(s, out, sizeof(*out)))
		return false;
	for (uint64 i = 0; i < s->count; i++)
		if (cluster_control_root_relmap_selection_at_v4(s, i, &value) && value.database_oid == db &&
			value.tablespace_oid == ts && value.object_id == object) {
			*out = value;
			return true;
		}
	return false;
}

uint64
cluster_control_root_relmap_selection_source_count_v4(ClusterControlRelmapSelectionV2 *s)
{
	return control_relmap_live_v4(s)
			   ? control_file_registry_v4(&s->work)->coverage.source_count
			   : 0;
}

bool
cluster_control_root_relmap_selection_source_at_v4(ClusterControlRelmapSelectionV2 *s,
														uint64 at,
														ClusterRecoveryCheckpointSourceV2 *out)
{
	if (!control_relmap_live_v4(s) ||
		at >= cluster_control_root_relmap_selection_source_count_v4(s) ||
		!control_relmap_distinct_v4(s, out, sizeof(*out)))
		return false;
	*out = control_file_registry_v4(&s->work)->coverage.sources[at];
	return true;
}

ClusterControlRootResult
cluster_control_root_relmap_selection_complete_locked_v4(
	ClusterControlRelmapSelectionV2 *s, const ClusterRecoveryFileIdentityV2 *completed,
	uint64 count)
{
	ClusterRecoveryFileIdentityV2 expected;
	if (!control_relmap_live_v4(s))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	if (!completed || count != s->count || count > SIZE_MAX / sizeof(*completed) ||
		!control_relmap_distinct_v4(s, completed, count * sizeof(*completed))) {
		s->failed = true;
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	}
	for (uint64 i = 0; i < count; i++) {
		uint8 bytes[128];
		if (!cluster_control_root_relmap_selection_at_v4(s, i, &expected) ||
			!cluster_recovery_file_identity_encode_v2(&expected, bytes, sizeof(bytes)) ||
			!cluster_recovery_file_identity_matches_v2(bytes, sizeof(bytes), &completed[i])) {
			s->failed = true;
			return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
		}
	}
	return cluster_control_root_relmap_selection_recheck_locked_v4(s);
}

bool
cluster_control_root_native_primary_v4(ClusterControlRelmapSelectionV2 *s, uint8 sha[32])
{
	return control_relmap_live_v4(s) && control_relmap_distinct_v4(s, sha, 32)
		&& control_root_sha256(s->work.pair, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES, sha);
}

bool
cluster_control_root_relmap_selection_reference_v4(ClusterControlRelmapSelectionV2 *s,
	ClusterControlRelmapReferenceV2 *out)
{
	ClusterControlRelmapReferenceV2 value;
	if (!control_relmap_live_v4(s) || !control_relmap_distinct_v4(s, out, sizeof(*out)))
		return false;
	memset(&value, 0, sizeof(value));
	value.config = s->work.expected;
	value.logical_count = s->count;
	value.source_count = control_file_registry_v4(&s->work)->coverage.source_count;
	memcpy(value.registry_reference, s->work.pair + 512, sizeof(value.registry_reference));
	if (!control_root_sha256(s->work.pair, sizeof(s->work.pair), value.root_pair_sha256)) {
		s->failed = true;
		return false;
	}
	*out = value;
	return true;
}

/* A committed debt selection authenticates its own inventory and common
 * image. Recheck that same pair and its dependencies after all member I/O. */
static bool
recovered_open_members_current(ClusterControlRelmapSelectionV2 *s, const ServingPublication *pending,
							   ControlRootImage *scratch, const ClusterControlRootFileToken *token)
{
	const ControlFileSelectionWorkV4 *w = &s->work;

	if (serving_member_checkpoints(pending, &w->root, scratch, token,
								   w->committed_debt ? &w->common : NULL) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return false;
	return !w->committed_debt
		|| cluster_control_root_relmap_selection_recheck_locked_v4(s) == CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

/* Read all subjects from their original owners under the selection's grant.
 * The Startup service reader reopens/rechecks the selected ROOT and registry.
 * A peer checkpoint is read by identity from storage and tied to that token. */
static bool
recovered_open_before(const struct ClusterRecoveryCheckpointScopeV1 *scope,
					  ClusterControlRelmapSelectionV2 *s, ControlRootImage *scratch,
					  RecoveredOpenInputs *stage)
{
	ServingPublication pending = {0};
	ClusterControlRelmapReferenceV2 ref;
	ClusterSemanticRecoveryOpenV1 after;
	const ControlFileSelectionWorkV4 *w = &s->work;

	if (cluster_node_id != 0 || MyBackendType != B_CHECKPOINTER || CritSectionCount
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock) || !control_relmap_live_v4(s)
		|| !cluster_recovery_checkpoint_current_v1(scope, &pending.cut.recovery_owner.owner.writer)
		|| !cluster_control_root_relmap_selection_reference_v4(s, &ref))
		return false;
	stage->table_generation = cluster_control_native_files_serving_generation_v2(
		cluster_qvotec_get_self_incarnation(), &ref);
	if (!stage->table_generation || stage->table_generation == UINT64_MAX)
		return false;
	stage->service_generation = cluster_recovery_checkpoint_open_service_v4(scope, s,
		s->cf_sequence, stage->table_generation);
	if (!stage->service_generation || !cluster_semantic_recovery_open_input_v1(&stage->semantic)
		|| stage->semantic.system_identifier != w->root.header.system_identifier
		|| !stage->semantic.members[0] || !(stage->semantic.open.admitted_members_lo & 1)
		|| stage->semantic.open.admitted_members_lo >> lengthof(stage->semantic.members)
		|| stage->semantic.open.admitted_members_hi
		|| !serving_writer_claim_matches(&w->root, 0, &pending.cut.recovery_owner.owner.writer)
		|| w->root.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| !cluster_control_root_registry_file_token_v4(w->pair, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES,
			w->expected.identity.storage_uuid, stage->semantic.system_identifier, &stage->before))
		return false;
	pending.open = stage->semantic.open;
	pending.cut.recovery_owner_valid = true;
	memcpy(pending.cut.members, stage->semantic.members, sizeof(pending.cut.members));
	if (serving_formation_read(&pending.open, stage->semantic.epoch, &pending.cut)
			!= CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| pending.cut.formation != stage->semantic.formation
		|| !recovered_open_members_current(s, &pending, scratch, &stage->before)
		|| !cluster_semantic_recovery_open_input_v1(&after)
		|| memcmp(&after, &stage->semantic, sizeof(after))
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock) || !control_relmap_live_v4(s))
		return false;
	stage->control = pending.cut.control;
	return true;
}

static bool
recovered_open_stage_registry(ClusterControlRelmapSelectionV2 *s, uint64 sequence, uint8 staged[128])
{
	const uint8 *ref = s->work.pair + CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET;

	if (s->work.committed_debt)
		return recovered_open_debt_registry(s, ref, NULL, staged);
	return cluster_recovery_registry_stage_open_v4(s->work.directory, ref, sequence,
												   s->work.common.catalog_version_no, s->budget, staged);
}

bool
cluster_control_root_stage_recovered_open_locked_v4(const struct ClusterRecoveryCheckpointScopeV1 *scope,
													ClusterControlRelmapSelectionV2 *s)
{
	RecoveredOpenInputs before = {0}, after = {0};
	ControlRootImage *scratch;
	volatile bool valid = false;

	if (!scope || !s || s->failed || s->mutation_attempted)
		return false;
	scratch = palloc(sizeof(*scratch));
	PG_TRY();
	{
		uint8 staged[sizeof(s->staged_open_reference)];

		if (recovered_open_before(scope, s, scratch, &before)
			&& (!s->open_inputs.service_generation
				|| !memcmp(&s->open_inputs, &before, sizeof(before)))
			&& recovered_open_stage_registry(s, before.before.file_txn_seq, staged)
			&& recovered_open_before(scope, s, scratch, &after)
			&& !memcmp(&before, &after, sizeof(before))
			&& (!s->open_inputs.service_generation
				|| !memcmp(staged, s->staged_open_reference, sizeof(staged)))
			&& cluster_recovery_checkpoint_open_service_v4(scope, s,
				s->cf_sequence, after.table_generation) == after.service_generation
			&& cluster_semantic_recovery_open_input_v1(&after.semantic)
			&& !memcmp(&before.semantic, &after.semantic, sizeof(before.semantic))
			&& cluster_cf_held_is_clusterwide(ExclusiveLock) && control_relmap_live_v4(s)) {
			s->open_inputs = after;
			memcpy(s->staged_open_reference, staged, sizeof(staged));
			valid = true;
		}
	}
	PG_FINALLY();
	{
		if (!valid)
			s->failed = true;
		pfree(scratch);
	}
	PG_END_TRY();
	return valid;
}

/* PREPARED still contains the original inventory as an immutable basis.
 * Check that basis and its named directory under the original selection.
 * The transition owner independently reads the outer registry and ROOT pair. */
static bool control_debt_named_directory_v2(const char *path, int original_fd, int directory);

static bool
control_debt_directory_matches_v2(const char *original_path, int original_fd, int directory)
{
	char path[MAXPGPATH];
	int n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir);

	return n > 0 && n < sizeof(path) && strcmp(path, original_path) == 0
		&& control_debt_named_directory_v2(original_path, original_fd, directory);
}

static bool
control_debt_selection_directory_v2(const ClusterControlRelmapSelectionV2 *s, int directory)
{
	return control_debt_directory_matches_v2(s->path, s->work.directory, directory);
}

bool
cluster_control_debt_basis_current_v2(ClusterControlRelmapSelectionV2 *s, int directory)
{
	return control_relmap_live_v4(s) && cluster_cf_held_is_clusterwide(ExclusiveLock)
		&& control_debt_selection_directory_v2(s, directory)
		&& storage_contract_check(s->work.expected.identity.storage_uuid, false) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& cluster_cf_contract_load(DataDir) == CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED
		&& control_file_dependencies_v4(&s->work.expected, &s->work) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& control_file_registry_read_v4(&s->work, s->budget)
		&& control_debt_selection_directory_v2(s, directory)
		&& control_relmap_live_v4(s) && cluster_cf_held_is_clusterwide(ExclusiveLock);
}

static bool
serving_open_registry_predecessor(ClusterControlRelmapSelectionV2 *selection,
								 const uint8 expected[128])
{
	const ControlFileSelectionWorkV4 *work = &selection->work;
	const ClusterRecoveryRegistryV3 *reserved = cluster_recovery_registry_view_v3(work->reservations);
	ClusterRecoveryRegistryV3 prior = {0};
	ClusterRecoveryCheckpointCoverageV2 *coverage = &prior.available.coverage;
	uint8 reference[128];
	uint8 *bytes;
	Size size;
	bool ok;

	if (work->committed_debt)
		return recovered_open_debt_registry(selection, expected,
			work->pair + CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET, NULL);
	if (reserved)
		prior = *reserved;
	else
		prior.available = *control_file_registry_v4(work);
	if (coverage->control_generation <= 1 || coverage->commit_generation <= 1)
		return false;
	coverage->control_generation--;
	coverage->commit_generation--;
	if (reserved)
		ok = cluster_recovery_registry_size_v3(&prior, selection->budget, &size);
	else
		ok = cluster_recovery_registry_size_v2(&prior.available, selection->budget, &size);
	if (!ok)
		return false;
	bytes = palloc(size);
	if (reserved)
		ok = cluster_recovery_registry_encode_v3(&prior, bytes, size, reference);
	else
		ok = cluster_recovery_registry_encode_v2(&prior.available, bytes, size, reference);
	pfree(bytes);
	return ok && memcmp(expected, reference, sizeof(reference)) == 0;
}

/* Both physical images and their CRCs have been checked under the same CF.
 * When backup witnesses the first OPEN, compare the entire control commit.
 * Later OPEN checkpoints follow the ordinary serving and native table checks. */
static bool
serving_managed_open_pair_current(ClusterControlRelmapSelectionV2 *selection)
{
	const ControlFileSelectionWorkV4 *work = &selection->work;
	const uint8 *after = work->pair;
	const uint8 *before = after + CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
	const ControlRootHeader *header = &work->root.header;
	uint32 state = read_u32_le(before + 196);
	uint8 expected[CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_BYTES];
	const Size registry = CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET;
	const Size records = CLUSTER_RECOVERY_CONTROL_ROOT_RECORD_OFFSET;

	if (header->v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN)
		return true;
	if ((state != CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED &&
		 state != CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING)
		|| read_u64_le(before + 16) != header->file_txn_seq - 1
		|| read_u64_le(before + 208) > header->v2.formation_seq
		|| read_u64_le(before + 232) || read_u64_le(before + 240)
		|| memcmp(before + records, after + records, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES - records))
		return false;
	memcpy(expected, before, sizeof(expected));
	write_u64_le(expected + 16, header->file_txn_seq);
	write_u64_le(expected + 88, header->published_at_usec);
	write_u32_le(expected + 196, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
	write_u64_le(expected + 208, header->v2.formation_seq);
	write_u64_le(expected + 232, header->v2.serving[0]);
	memcpy(expected + registry, after + registry, 128);
	return memcmp(expected, after, sizeof(expected) - sizeof(uint32)) == 0
		&& serving_open_registry_predecessor(selection, before + registry);
}

/* A checkpointer can lose the grant or fail after either rename. Freeze the
 * only three admissible pairs before touching backup. A new grant can resume
 * these bytes only with the original live recovery slot, table and OPEN cut. */
typedef struct RecoveredOpenCommit {
	ClusterRecoveredOpenDeltaV4 delta;
	RecoveredOpenInputs inputs;
	ClusterControlRelmapReferenceV2 middle;
	TimestampTz published;
	dev_t device;
	ino_t inode;
	bool complete;
} RecoveredOpenCommit;

static RecoveredOpenCommit recovered_open_commit;
static const ClusterRecoveredOpenDeltaV4 *open_lent;

bool
cluster_control_root_open_lending_v4(const ClusterRecoveredOpenDeltaV4 *delta)
{
	return delta && delta == open_lent && delta == &recovered_open_commit.delta;
}

/* The before ROOT was decoded by the selected registry reader. Only the
 * serving commit's header fields and its header CRC change. */
static void
recovered_open_image(const RecoveredOpenCommit *c, const uint8 *before, uint8 *primary)
{
	const Size crc_offset = CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_BYTES - sizeof(uint32);

	memcpy(primary, before, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES);
	write_u64_le(primary + 16, c->inputs.before.file_txn_seq + 1);
	write_u64_le(primary + 88, c->published);
	write_u32_le(primary + 196, CLUSTER_CONTROL_ROOT_DATABASE_OPEN);
	write_u64_le(primary + 208, c->inputs.semantic.formation);
	write_u64_le(primary + 232, c->inputs.semantic.open.admitted_members_lo);
	memcpy(primary + CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET, c->delta.after.registry_reference, 128);
	write_u32_le(primary + crc_offset, control_root_crc(primary, crc_offset));
}

static bool
recovered_open_freeze(const struct ClusterRecoveryCheckpointScopeV1 *scope,
					  ClusterControlRelmapSelectionV2 *s, uint8 *pair)
{
	const Size n = CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
	RecoveredOpenCommit next = {0};
	ClusterControlRootFileToken token;
	ClusterRecoveredOpenDeltaV4 *delta = &next.delta;
	struct stat dir;

	if (recovered_open_commit.delta.slot && !recovered_open_commit.complete
		&& cluster_recovery_checkpoint_open_slot_v4(scope, s->cf_sequence,
			recovered_open_commit.delta.service, recovered_open_commit.delta.table) ==
			recovered_open_commit.delta.slot)
		return false;
	if (fstat(s->work.directory, &dir) || !S_ISDIR(dir.st_mode)
		|| !cluster_control_root_stage_recovered_open_locked_v4(scope, s)
		|| !cluster_control_root_relmap_selection_reference_v4(s, &delta->before))
		return false;
	next.inputs = s->open_inputs;
	next.device = dir.st_dev;
	next.inode = dir.st_ino;
	delta->boot = next.inputs.semantic.members[0];
	delta->table = next.inputs.table_generation;
	delta->service = next.inputs.service_generation;
	delta->slot = cluster_recovery_checkpoint_open_slot_v4(scope, s->cf_sequence,
		delta->service, delta->table);
	if (!delta->slot || delta->table >= UINT64_MAX - 1
		|| (recovered_open_commit.delta.slot && !recovered_open_commit.complete
			&& recovered_open_commit.delta.slot == delta->slot))
		return false;
	next.middle = delta->before;
	memcpy(pair, s->work.pair, n);
	memcpy(pair + n, s->work.pair, n);
	if (!control_root_sha256(pair, 2 * n, next.middle.root_pair_sha256))
		return false;
	next.published = GetCurrentTimestamp();
	delta->after = delta->before;
	memcpy(delta->after.registry_reference, s->staged_open_reference, 128);
	recovered_open_image(&next, pair + n, pair);
	if (!cluster_control_root_registry_file_token_v4(pair, n, s->work.expected.identity.storage_uuid,
			next.inputs.semantic.system_identifier, &token)
		|| !control_root_sha256(pair, 2 * n, delta->after.root_pair_sha256))
		return false;
	memcpy(delta->primary_sha256, token.image_sha256, sizeof(delta->primary_sha256));
	recovered_open_commit = next;
	return true;
}

/* At each edge reread the full selected pair/registry, its physical member
 * checkpoints and the control/semantic cuts. During publication the service
 * is still bound to BEFORE, even when the on-disk pair is already AFTER. */
static bool
recovered_open_current(const struct ClusterRecoveryCheckpointScopeV1 *scope,
					   ClusterControlRelmapSelectionV2 *s, const ClusterControlRelmapReferenceV2 *expected,
					   ControlRootImage *scratch, uint64 *renewed_sequence)
{
	const RecoveredOpenCommit *c = &recovered_open_commit;
	const ClusterRecoveredOpenDeltaV4 *d = &c->delta;
	uint64 generation = d->table + (c->complete ? 1 : 0);
	const ClusterControlRelmapReferenceV2 *installed = c->complete ? &d->after : &d->before;
	ClusterControlRelmapReferenceV2 current;
	ClusterControlRootFileToken token;
	ServingPublication p = {0};
	ClusterSemanticRecoveryOpenV1 semantic, required = c->inputs.semantic;
	struct stat dir;
	bool ok;

	if (!cluster_semantic_recovery_open_input_v1(&semantic))
		return false;
	if (renewed_sequence && semantic.publication_seq > required.publication_seq)
		required.publication_seq = semantic.publication_seq;
	if (fstat(s->work.directory, &dir) || dir.st_dev != c->device || dir.st_ino != c->inode
		|| cluster_recovery_checkpoint_open_slot_v4(scope, s->cf_sequence, d->service, generation) != d->slot
		|| memcmp(&semantic, &required, sizeof(semantic))
		|| cluster_control_native_files_serving_generation_v2(d->boot, installed) != generation
		|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| !cluster_control_root_relmap_selection_reference_v4(s, &current)
		|| memcmp(&current, expected, sizeof(current))
		|| !cluster_recovery_checkpoint_current_v1(scope, &p.cut.recovery_owner.owner.writer)
		|| !serving_writer_claim_matches(&s->work.root, 0, &p.cut.recovery_owner.owner.writer)
		|| !cluster_control_root_registry_file_token_v4(s->work.pair, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES,
			s->work.expected.identity.storage_uuid, semantic.system_identifier, &token))
		return false;
	p.open = semantic.open;
	p.cut.recovery_owner_valid = true;
	memcpy(p.cut.members, semantic.members, sizeof(p.cut.members));
	ok = serving_formation_read(&p.open, semantic.epoch, &p.cut) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
		&& p.cut.formation == semantic.formation
		&& !memcmp(&p.cut.control, &c->inputs.control, sizeof(p.cut.control))
		&& recovered_open_members_current(s, &p, scratch, &token)
		&& cluster_semantic_recovery_open_input_v1(&semantic)
		&& !memcmp(&semantic, &required, sizeof(semantic))
		&& cluster_control_native_files_serving_generation_v2(d->boot, installed) == generation
		&& cluster_recovery_checkpoint_open_slot_v4(scope, s->cf_sequence, d->service, generation) == d->slot
		&& control_relmap_live_v4(s) && cluster_cf_held_is_clusterwide(ExclusiveLock);
	if (ok && renewed_sequence)
		*renewed_sequence = required.publication_seq;
	return ok;
}

typedef struct RecoveredOpenWork {
	const struct ClusterRecoveryCheckpointScopeV1 *scope;
	ClusterControlRelmapSelectionV2 *predecessor;
	ControlRootImage member;
	uint8 pair[2 * CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES];
	ClusterControlRelmapSelectionV2 *fresh;
} RecoveredOpenWork;

static ClusterControlRelmapSelectionV2 *
recovered_open_reread(ClusterControlRelmapSelectionV2 *original, RecoveredOpenWork *w)
{
	cluster_control_root_relmap_selection_destroy_v4(&w->fresh);
	if (!control_relmap_live_v4(original) || control_relmap_selection_read_locked_v4(
			&original->work.expected, original->budget, true, &w->fresh) != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return NULL;
	return w->fresh;
}

static int
recovered_open_rename(const char *from, const char *to, void *context)
{
	RecoveredOpenWork *w = context;
	const RecoveredOpenCommit *c = &recovered_open_commit;
	int result, save_errno;

	if ((w->predecessor->work.committed_debt &&
		 !recovered_open_debt_registry(w->predecessor, c->delta.before.registry_reference,
									   c->delta.after.registry_reference, NULL))
		|| !recovered_open_current(w->scope, w->predecessor, &c->middle, &w->member, NULL)
		|| !cluster_semantic_recovery_open_lock_v1(&c->inputs.semantic)) {
		errno = EAGAIN;
		return -1;
	}
	result = rename(from, to);
	save_errno = errno;
	cluster_semantic_recovery_open_unlock_v1();
	errno = save_errno;
	return result;
}

static int
recovered_open_durable_rename(const char *staged, const char *primary, void *context)
{
	return durable_rename_guarded(staged, primary, LOG, recovered_open_rename, context);
}

static ClusterControlRootResult
recovered_open_publish(const struct ClusterRecoveryCheckpointScopeV1 *scope, ClusterControlRelmapSelectionV2 *s,
					   RecoveredOpenWork *w)
{
	const Size n = CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
	RecoveredOpenCommit *c = &recovered_open_commit;
	ClusterControlRelmapSelectionV2 *live = s;
	ClusterControlRelmapReferenceV2 ref;
	char primary[MAXPGPATH], backup[MAXPGPATH];
	bool landed, middle;

	if (!cluster_control_root_relmap_selection_reference_v4(s, &ref)
		|| !build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(backup, sizeof(backup), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	landed = c->delta.slot && !memcmp(&ref, &c->delta.after, sizeof(ref));
	middle = c->delta.slot && !memcmp(&ref, &c->middle, sizeof(ref));
	if (!landed && !middle && (!c->delta.slot || memcmp(&ref, &c->delta.before, sizeof(ref)))) {
		if (!recovered_open_freeze(scope, s, w->pair))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		middle = !memcmp(&ref, &c->middle, sizeof(ref));
	}
	if (!landed) {
		if (c->complete || !recovered_open_current(scope, live,
				middle ? &c->middle : &c->delta.before, &w->member, &c->inputs.semantic.publication_seq))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		if (!middle) {
			if (!write_durable_image_size(backup, live->work.pair, n))
				return CLUSTER_CONTROL_ROOT_IO_ERROR;
			live = recovered_open_reread(s, w);
			if (!live)
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
		/* A previous backup rename can be visible despite a failed directory
		 * sync. Make its name durable before replacing the primary. */
		if (!fsync_parent_global())
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (!recovered_open_current(scope, live, &c->middle, &w->member, NULL))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		recovered_open_image(c, live->work.pair, w->pair);
		w->scope = scope;
		w->predecessor = live;
		if (!write_durable_image_guarded(primary, w->pair, n, w->pair + n, recovered_open_durable_rename, w, NULL))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		live = recovered_open_reread(s, w);
	}
	if (!live || !fsync_parent_global() || !serving_managed_open_pair_current(live)
		|| !recovered_open_current(scope, live, &c->delta.after, &w->member,
			landed && !c->complete ? &c->inputs.semantic.publication_seq : NULL))
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	if (!c->complete) {
		/* Serialize the final memory handoff with withdrawal, just as for
		 * the primary rename. All filesystem checks precede this lock. */
		if (!cluster_semantic_recovery_open_lock_v1(&c->inputs.semantic))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		PG_TRY();
		{
			open_lent = &c->delta;
			c->complete = cluster_control_native_files_accept_open_v4(scope, open_lent);
		}
		PG_FINALLY();
		{
			open_lent = NULL;
			cluster_semantic_recovery_open_unlock_v1();
		}
		PG_END_TRY();
	}
	return c->complete ? CLUSTER_CONTROL_ROOT_OK_PRIMARY : CLUSTER_CONTROL_ROOT_RECONFIG_WAIT;
}

ClusterControlRootResult
cluster_control_root_publish_recovered_open_locked_v4(const struct ClusterRecoveryCheckpointScopeV1 *scope,
													  ClusterControlRelmapSelectionV2 *s)
{
	RecoveredOpenWork *w;
	volatile ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;

	if (!s || !scope || MyBackendType != B_CHECKPOINTER || cluster_node_id != 0 || CritSectionCount
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock) || !control_relmap_live_v4(s))
		return result;
	w = palloc0(sizeof(*w));
	PG_TRY();
	{
		result = recovered_open_publish(scope, s, w);
	}
	PG_FINALLY();
	{
		open_lent = NULL;
		cluster_control_root_relmap_selection_destroy_v4(&w->fresh);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}

/* Checkpointer's ordinary CF acquisition, as for its checkpoint preflight.
 * Never retain an auxiliary acquire request across another checkpointer duty. */
void
cluster_control_root_recovered_open_poll_v4(void)
{
	struct OpenPollWork {
		struct ClusterRecoveryCheckpointScopeV1 *scope;
		ClusterControlRelmapSelectionV2 *selection;
	} *work;
	ClusterSemanticRecoveryOpenV1 semantic;
	ClusterControlNativeTableInfoV2 table;
	MemoryContext outer, attempt;
	volatile bool requested = false;

	if (MyBackendType != B_CHECKPOINTER || cluster_node_id != 0 || !cluster_enabled
		|| !cluster_shared_config || ShutdownRequestPending || CritSectionCount
		|| cluster_cf_held(ShareLock) || cluster_cf_held(ExclusiveLock)
		|| !cluster_semantic_recovery_open_input_v1(&semantic)
		|| !cluster_control_native_files_info_v2(&table) || table.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
		|| table.startup_generation != semantic.members[0] || !table.table_generation)
		return;
	outer = CurrentMemoryContext;
	attempt = AllocSetContextCreate(outer, "Recovered OPEN", ALLOCSET_DEFAULT_SIZES);
	MemoryContextSwitchTo(attempt);
	work = palloc0(sizeof(*work));
	PG_TRY();
	{
		if (cluster_recovery_checkpoint_begin_v1(&work->scope)) {
			requested = true;
			if (cluster_cf_lock(ExclusiveLock) && cluster_cf_held_is_clusterwide(ExclusiveLock)
				&& control_relmap_selection_read_locked_v4(&table.control.config,
					table.registry_byte_budget, true, &work->selection) == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
				(void)cluster_control_root_publish_recovered_open_locked_v4(work->scope, work->selection);
		}
	}
	PG_FINALLY();
	{
		cluster_control_root_relmap_selection_destroy_v4(&work->selection);
		cluster_recovery_checkpoint_end_v1(&work->scope);
		MemoryContextSwitchTo(outer);
		MemoryContextDelete(attempt);
		if (requested && cluster_cf_held(ExclusiveLock))
			(void)cluster_cf_unlock_confirmed(ExclusiveLock);
	}
	PG_END_TRY();
}

/* Both native format dispatch and WAL input observation select the original
 * registry under CF. Publish outputs only after both captures match and the
 * directory descriptors close under the same grant. */
static ClusterControlRootResult
control_read_managed_root_locked(const uint8 uuid[16], uint64 system, Size budget,
								 ClusterControlRelmapFormatV2 *format, ControlRootImage *root,
								 ControlFileData *common, ClusterControlRootFileToken *token,
								 ClusterControlRelmapReferenceV2 *reference, ClusterPeerOpenPredecessorV4 *previous)
{
	ClusterControlRelmapReferenceV2 selected_reference;
	ClusterPeerOpenPredecessorV4 predecessor = {0};
	ClusterControlRelmapSelectionV2 *selection = NULL;
	ControlFileSelectionWorkV4 *w;
	ClusterSharedConfigRef config;
	ClusterControlRelmapFormatV2 value = {0};
	ClusterControlRootFileToken selected_token;
	ClusterControlRootResult result;
	uint64 sequence = cluster_cf_attempt_sequence();
	char path[MAXPGPATH];
	int n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir);

	if (n <= 0 || n >= sizeof(path))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = storage_contract_check(uuid, false);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STORAGE_CONTRACT_UNVERIFIED;

	w = palloc0(sizeof(*w));
	w->directory = -1;
	PG_TRY();
	{
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		w->directory = OpenTransientFile(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
		if (w->directory >= 0 && cluster_control_root_registry_capture_v4(
				w->directory, uuid, system, w->pair, &w->root)) {
			config_root_reference(&w->root, &config);
			result = control_relmap_selection_read_locked_v4(&config, budget,
				reference && serving_debt_observer_current(&w->root), &selection);
		}
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
			if (!control_relmap_live_v4(selection) || selection->cf_sequence != sequence ||
				memcmp(w->pair, selection->work.pair, sizeof(w->pair)))
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			else if (format) {
				value.config = config;
				value.root_version = CLUSTER_RECOVERY_CONTROL_ROOT_HEADER_VERSION;
				if (!control_root_sha256(w->pair, sizeof(w->pair), value.root_sha256))
					result = CLUSTER_CONTROL_ROOT_IO_ERROR;
			} else if (cluster_control_root_registry_file_token_v4(w->pair,
						   CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES, uuid, system, &selected_token)) {
				w->root.header.header_crc32c = selected_token.header_crc32c;
				w->common = selection->work.common;
				if (reference && (!serving_managed_open_pair_current(selection)
					|| !cluster_control_root_relmap_selection_reference_v4(selection, &selected_reference)))
					result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
				else if (previous) {
					const uint8 *backup = w->pair + CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES;
					uint32 state = read_u32_le(backup + 196);
					/* Between the two renames the backup is an exact copy
					 * of the still-selected primary. Only the coordinator
					 * may use that pair to renew its original owner wait. */
					bool middle = cluster_node_id == 0 && serving_publication.cut.recovery_owner_valid
						&& !memcmp(w->pair, backup, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES);

					if ((w->root.header.v2.database_state == CLUSTER_CONTROL_ROOT_DATABASE_OPEN || middle)
						&& (state == CLUSTER_CONTROL_ROOT_DATABASE_RECOVERING ||
							state == CLUSTER_CONTROL_ROOT_DATABASE_MOUNTED)) {
						memcpy(predecessor.registry_reference, backup + CLUSTER_RECOVERY_CONTROL_ROOT_REGISTRY_OFFSET,
							   sizeof(predecessor.registry_reference));
						if (!control_root_sha256(backup, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES,
												 predecessor.primary_sha256))
							result = CLUSTER_CONTROL_ROOT_IO_ERROR;
					}
				}
			} else
				result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		}
		if (selection) {
			int fd = selection->work.directory;
			selection->work.directory = -1;
			if (CloseTransientFile(fd))
				result = CLUSTER_CONTROL_ROOT_IO_ERROR;
		}
	}
	PG_CATCH();
	{
		cluster_control_root_relmap_selection_destroy_v4(&selection);
		if (w->directory >= 0) CloseTransientFile(w->directory);
		pfree(w);
		PG_RE_THROW();
	}
	PG_END_TRY();
	cluster_control_root_relmap_selection_destroy_v4(&selection);
	if (w->directory >= 0 && CloseTransientFile(w->directory))
		result = CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) {
		if ((!cluster_cf_held_is_clusterwide(ShareLock) && !cluster_cf_held_is_clusterwide(ExclusiveLock))
			|| sequence != cluster_cf_attempt_sequence())
			result = CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		else if (format)
			*format = value;
		else {
			*root = w->root;
			*common = w->common;
			*token = selected_token;
			if (reference)
				*reference = selected_reference;
			if (previous)
				*previous = predecessor;
		}
	}
	pfree(w);
	return result;
}

static ClusterControlRootResult
read_selected_control_locked(const uint8 uuid[16], uint64 system, ControlRootImage *root,
							 ControlFileData *common, ClusterControlRootFileToken *token,
							 ClusterControlRelmapReferenceV2 *reference, ClusterPeerOpenPredecessorV4 *previous)
{
	struct stat st;
	char path[MAXPGPATH];

	if (root) memset(root, 0, sizeof(*root));
	if (common) memset(common, 0, sizeof(*common));
	if (token) memset(token, 0, sizeof(*token));
	if (!root || !common || !token || !uuid || !system || bytes_are_zero(uuid, 16))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ShareLock) && !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (lstat(path, &st) || st.st_size != CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES) {
		/* A surviving managed backup must never be treated as damage to
		 * a legacy pair. Preserve the v3 reader's other recovery statuses. */
		if (!build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
			return CLUSTER_CONTROL_ROOT_IO_ERROR;
		if (lstat(path, &st) == 0 && st.st_size == CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES)
			return CLUSTER_CONTROL_ROOT_MIXED_VERSION;
		return cluster_control_root_v3_read_control_locked(uuid, system, root, common, token);
	}
	if (!S_ISREG(st.st_mode) || CritSectionCount || LWLockHeldByMe(ControlFileLock)
		|| LWLockHeldByMe(RelationMappingLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;

	return control_read_managed_root_locked(uuid, system, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2,
										   NULL, root, common, token, reference, previous);
}

ClusterControlRootResult
cluster_control_root_read_wal_inputs_locked(const uint8 uuid[16], uint64 system,
										   ControlRootImage *root, ControlFileData *common,
										   ClusterControlRootFileToken *token)
{
	return read_selected_control_locked(uuid, system, root, common, token, NULL, NULL);
}

/* The complete original control composition selects the format. File size is
 * only a decoder discriminator; it never makes an unknown file legacy. */
ClusterControlRootResult
cluster_control_root_relmap_format_locked_v2(Size budget, ClusterControlRelmapFormatV2 *out)
{
	ControlRootImage *legacy;
	ControlFileData common;
	ClusterControlRelmapFormatV2 value = {0};
	ClusterControlRootFileToken token;
	volatile ClusterControlRootResult result;
	struct stat st;
	uint8 uuid[16];
	uint64 system = GetSystemIdentifier();
	char path[MAXPGPATH];
	if (!out || budget < 256 || CritSectionCount || LWLockHeldByMe(ControlFileLock) ||
		LWLockHeldByMe(RelationMappingLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ShareLock) &&
		!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (!system || !current_storage_uuid(uuid) ||
		!build_control_path(path, sizeof(path), CLUSTER_CONTROL_ROOT_REL_PATH) ||
		lstat(path, &st) || !S_ISREG(st.st_mode))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (st.st_size == CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES)
		return control_read_managed_root_locked(uuid, system, budget, out, NULL, NULL, NULL, NULL, NULL);
	if (st.st_size != CLUSTER_CONTROL_ROOT_FILE_BYTES)
		return CLUSTER_CONTROL_ROOT_BAD_SIZE;
	legacy = palloc(sizeof(*legacy));
	PG_TRY();
	{
		result = read_control_version(uuid, system, legacy, &common, &token, 3);
		if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY ||
			result == CLUSTER_CONTROL_ROOT_OK_PRIMARY_DEGRADED) {
			if (legacy->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE ||
				!control_root_sha256(legacy->bytes, sizeof(legacy->bytes), value.root_sha256))
				result = CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
			else {
				config_root_reference(legacy, &value.config);
				value.root_version = 3;
				result = CLUSTER_CONTROL_ROOT_OK_PRIMARY;
			}
		}
	}
	PG_CATCH();
	{
		pfree(legacy);
		PG_RE_THROW();
	}
	PG_END_TRY();
	pfree(legacy);
	if (!cluster_cf_held_is_clusterwide(ShareLock) &&
		!cluster_cf_held_is_clusterwide(ExclusiveLock))
		result = CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY) *out = value;
	return result;
}

/* Export the complete already-selected registry without creating a second
 * selection owner. Native publication deduplicates equal copy identities. */
bool
cluster_control_root_native_files_copy_v4(ClusterControlRelmapSelectionV2 *s,
	ClusterRecoveryFileIdentityV2 *out, uint64 capacity, uint64 *count)
{
	const ClusterRecoveryCheckpointCoverageV2 *c;
	if (!control_relmap_live_v4(s) || !capacity ||
		capacity > SIZE_MAX / sizeof(*out) ||
		!control_relmap_distinct_v4(s, out, capacity * sizeof(*out)) ||
		!control_relmap_distinct_v4(s, count, sizeof(*count)) ||
		history_ranges_overlap(out, capacity * sizeof(*out), count, sizeof(*count)))
		return false;
	c = &control_file_registry_v4(&s->work)->coverage;
	if (!c->file_count || c->file_count > capacity)
		return false;
	for (uint64 i = 0; i < c->file_count; i++)
		out[i] = c->files[i].identity;
	*count = c->file_count;
	return true;
}

/* Complete independent creation projection. Never recover a batch from WAL or
 * a current file. Both AVAILABLE copies retain the original persistent batch;
 * RESERVED stays separate from coverage and never becomes ordinary admission. */
static bool
control_relmap_creation_v4(ClusterControlRelmapSelectionV2 *s, uint64 at,
	ClusterRecoveryFileIdentityV2 *identity, uint8 batch[16], uint64 *total)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	const ClusterRecoveryCheckpointCoverageV2 *c = &r->coverage;
	const ClusterRecoveryRegistryV3 *v = cluster_recovery_registry_view_v3(s->work.reservations);
	uint64 n = 0;
	static const uint8 zero[16] = {0};
	for (uint64 i = 0; i < c->file_count; ++i) {
		const ClusterRecoveryCheckpointFileV2 *f = &c->files[i];
		unsigned copies = 0;
		if (!control_relmap_first_v4(c, i) || !OidIsValid(f->identity.database_oid)) continue;
		for (uint64 j = i; j < c->file_count; ++j) {
			const ClusterRecoveryCheckpointFileV2 *p = &c->files[j];
			if (!control_relmap_address_v4(&f->identity, &p->identity)) continue;
			if (memcmp(f->creation_batch_uuid, p->creation_batch_uuid, 16)
				|| p->copy_index >= 2 || (copies & (1U << p->copy_index))) return false;
			copies |= 1U << p->copy_index;
		}
		if (copies != 3) return false;
		if (!memcmp(f->creation_batch_uuid, zero, 16)) continue;
		if (n++ == at && identity) {
			*identity = f->identity;
			memcpy(batch, f->creation_batch_uuid, 16);
		}
	}
	if (v) for (uint64 i = 0; i < v->reservation_count; ++i) {
		const ClusterRecoveryFileReservationV1 *f = &v->reservations[i];
		if (f->expected.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2) continue;
		if (!OidIsValid(f->expected.database_oid) || !OidIsValid(f->expected.tablespace_oid)
			|| f->expected.tablespace_oid == GLOBALTABLESPACE_OID || f->expected.object_id
			|| !memcmp(f->batch_uuid, zero, 16)) return false;
		if (n++ == at && identity) {
			*identity = f->expected;
			memcpy(batch, f->batch_uuid, 16);
		}
	}
	*total = n;
	return true;
}
bool
cluster_control_root_relmap_creation_count_v4(ClusterControlRelmapSelectionV2 *s, uint64 *out)
{
	uint64 count;
	if (!control_relmap_live_v4(s) || !control_relmap_distinct_v4(s, out, sizeof(*out))
		|| !control_relmap_creation_v4(s, UINT64_MAX, NULL, NULL, &count)) return false;
	*out = count;
	return true;
}
bool
cluster_control_root_relmap_creation_at_v4(ClusterControlRelmapSelectionV2 *s, uint64 at,
	ClusterRecoveryFileIdentityV2 *out, uint8 batch[16])
{
	ClusterRecoveryFileIdentityV2 value;
	uint8 uuid[16];
	uint64 count;
	if (!control_relmap_live_v4(s) || !control_relmap_distinct_v4(s, out, sizeof(*out))
		|| !control_relmap_distinct_v4(s, batch, 16)
		|| history_ranges_overlap(out, sizeof(*out), batch, 16)
		|| !control_relmap_creation_v4(s, at, &value, uuid, &count) || at >= count) return false;
	*out = value;
	memcpy(batch, uuid, 16);
	return true;
}

/* Runtime batch updates retain the original CF-X owner and physical writer. */
static ClusterControlRootResult
control_registry_owner_v4(ClusterControlRelmapSelectionV2 *s, uint64 epoch, uint64 incarnation,
						  bool admitted)
{
	ControlRootImage *r = &s->work.root;
	ClusterRecoveryAnchorRefV2 anchor = { 0 };
	ClusterWalThreadClaimRefV2 claim_ref = { 0 };
	ClusterWalThreadClaimV2 claim;
	ControlFileData thread;
	ClusterControlRootResult result;
	int node = cluster_node_id;
	if (!control_relmap_live_v4(s) || !cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	result = runtime_v2_owner_check(epoch, incarnation, admitted);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (!r->present[node] || r->header.activation_state != CLUSTER_CONTROL_ROOT_ACTIVATION_ACTIVE
		|| r->header.v2.database_state != CLUSTER_CONTROL_ROOT_DATABASE_OPEN
		|| !(r->header.v2.serving[node / 64] & (UINT64_C(1) << (node % 64)))
		|| r->records[node].lifecycle != CLUSTER_CONTROL_ROOT_LIFECYCLE_OPEN)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	if (r->records[node].identity.origin_node_id != node
		|| r->records[node].identity.origin_thread_id != node + 1
		|| r->records[node].identity.origin_owner_incarnation != incarnation)
		return CLUSTER_CONTROL_ROOT_IDENTITY_MISMATCH;
	for (int i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; i++)
		if (r->startup[i].generation)
			return CLUSTER_CONTROL_ROOT_CAS_CONFLICT;
	/* Same physical claim/anchor and original native state as the original
  * config publisher. Metadata is ROOTv4 throughout; no v3 token is minted. */
	claim_ref.identity = r->records[node].identity;
	claim_ref.database_incarnation = r->header.v2.database_incarnation;
	claim_ref.max_config_generation = r->header.v2.config_generation;
	memcpy(claim_ref.claim_sha256, r->refs[node].claim_sha256, 32);
	result = cluster_wal_claim_v2_read(cluster_wal_threads_dir, &claim_ref, &claim);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	anchor.identity = claim_ref.identity;
	anchor.database_incarnation = claim_ref.database_incarnation;
	anchor.max_config_generation = claim_ref.max_config_generation;
	anchor.anchor_generation = r->refs[node].anchor_generation;
	memcpy(anchor.anchor_sha256, r->refs[node].anchor_sha256, 32);
	memcpy(anchor.claim_sha256, claim_ref.claim_sha256, 32);
	result = cluster_recovery_anchor_v2_read_locked(&anchor, &s->work.common, &thread);
	if (result == CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		result = cluster_recovery_anchor_v2_thread_state(&anchor, &r->records[node], &thread);
	if (result != CLUSTER_CONTROL_ROOT_OK_PRIMARY)
		return result;
	if (thread.state != DB_IN_PRODUCTION)
		return CLUSTER_CONTROL_ROOT_LIFECYCLE_INVALID;
	return runtime_v2_owner_check(epoch, incarnation, admitted);
}
static bool
control_registry_identity_v4(const ClusterRecoveryFileIdentityV2 *a,
							 const ClusterRecoveryFileIdentityV2 *b)
{
	uint8 bytes[128];
	return cluster_recovery_file_identity_encode_v2(a, bytes, sizeof(bytes))
		   && cluster_recovery_file_identity_matches_v2(bytes, sizeof(bytes), b);
}
uint64
cluster_control_root_registry_reservation_count_v4(ClusterControlRelmapSelectionV2 *s)
{
	const ClusterRecoveryRegistryV3 *r;
	if (!control_relmap_live_v4(s))
		return 0;
	r = cluster_recovery_registry_view_v3(s->work.reservations);
	return r ? r->reservation_count : 0;
}
bool
cluster_control_root_registry_reservation_at_v4(ClusterControlRelmapSelectionV2 *s, uint64 at,
												ClusterRecoveryFileReservationV1 *out)
{
	const ClusterRecoveryRegistryV3 *r;
	if (!control_relmap_live_v4(s) || !control_relmap_distinct_v4(s, out, sizeof(*out)))
		return false;
	r = cluster_recovery_registry_view_v3(s->work.reservations);
	if (!r || at >= r->reservation_count)
		return false;
	*out = r->reservations[at];
	return true;
}
bool
cluster_control_root_reserved_file_locked_v4(ClusterControlRelmapSelectionV2 *s,
											 const uint8 batch[16],
											 const ClusterRecoveryFileIdentityV2 *expected,
											 ClusterRecoveryFileIdentityV2 *out)
{
	const ClusterRecoveryRegistryV3 *r;
	ClusterRecoveryFileIdentityV2 value;
	uint64 epoch = cluster_epoch_get_current(), incarnation = cluster_qvotec_get_self_incarnation();
	bool found = false;
	if (!batch || !expected || !control_relmap_live_v4(s)
		|| !control_relmap_distinct_v4(s, out, sizeof(*out))
		|| history_ranges_overlap(batch, 16, out, sizeof(*out))
		|| history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| control_registry_owner_v4(s, epoch, incarnation, false) != 0)
		return false;
	r = cluster_recovery_registry_view_v3(s->work.reservations);
	if (!r)
		return false;
	for (uint64 i = 0; i < r->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *v = &r->reservations[i];
		if (!memcmp(v->batch_uuid, batch, 16) && v->owner_generation == epoch
			&& cluster_control_root_identity_equal(&v->creation_owner,
												   &s->work.root.records[cluster_node_id].identity)
			&& control_registry_identity_v4(&v->expected, expected)) {
			value = v->expected;
			found = true;
		}
	}
	if (!found || cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
		|| control_registry_owner_v4(s, epoch, incarnation, false) != 0)
		return false;
	*out = value;
	return true;
}
typedef struct ControlRecoveryCreateDeltaV2 {
	ClusterControlRelmapReferenceV2 before, after;
	ClusterControlNativeTableInfoV2 table_before, table_after;
	ClusterControlRootReadToken root_before[CLUSTER_CONTROL_ROOT_RECORD_COUNT];
	ClusterControlRootReadToken root_after[CLUSTER_CONTROL_ROOT_RECORD_COUNT];
	bool present[CLUSTER_CONTROL_ROOT_RECORD_COUNT];
	bool active, candidate_ready, primary_read_back, complete;
	ClusterRecoveryCheckpointFileV2 files[2];
	Size bytes;
	ClusterRecoveryCheckpointFileSourceV2 sources[FLEXIBLE_ARRAY_MEMBER];
} ControlRecoveryCreateDeltaV2;
typedef bool (*ControlRecoveryCreateCheckV2)(ClusterControlRelmapRecoveryCreateV2 *);
struct ClusterControlRelmapRecoveryCreateV2 {
	ClusterColdTypedV1 *typed;
	ClusterRecoveryFencePlan *fence;
	ClusterControlRelmapReferenceV2 control;
	ClusterControlRelmapSelectionV2 *selection;
	ControlRecoveryCreateDeltaV2 *delta;
	ClusterWalSourceRef source;
	ClusterRecoveryFileIdentityV2 expected;
	uint8 batch_uuid[16];
	XLogRecPtr read, end;
	uint64 cf_sequence, epoch, startup_generation;
	uint64 barrier_episode_id;
	/* Only these fixed original-owner functions are installed below. No
	 * caller-supplied callback can create a recovery authorization. */
	ControlRecoveryCreateCheckV2 held_check, current_check;
	uintptr_t self;
	int pid;
	uint32 participant;
	bool attempted, confirmed, failed, available;
};

static bool
control_recovery_create_serial_held_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	return cluster_cold_typed_relmap_create_record_held_v2(c->typed, c->fence,
		c->participant, &c->source, c->read, c->end);
}
static bool
control_recovery_create_serial_current_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	return cluster_cold_typed_relmap_create_record_current_v2(c->typed, c->fence,
		c->participant, &c->source, c->read, c->end);
}
static bool
control_recovery_create_barrier_held_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	return c->barrier_episode_id && cluster_cold_typed_relmap_create_barrier_record_held_v2(
		c->typed, c->fence, c->barrier_episode_id, c->participant, &c->source, c->read, c->end);
}
static bool
control_recovery_create_barrier_current_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	if (!c->barrier_episode_id) return false;
	if (c->delta && (c->delta->active || c->delta->complete))
		return cluster_cold_typed_relmap_create_barrier_confirmation_current_v2(
			c->typed, c->fence, c->barrier_episode_id, c,
			c->participant, &c->source, c->read, c->end);
	return cluster_cold_typed_relmap_create_barrier_record_current_v2(
		c->typed, c->fence, c->barrier_episode_id, c->participant, &c->source, c->read, c->end);
}
static bool
control_recovery_create_actor_v2(ClusterControlRelmapRecoveryCreateV2 *c, bool first_cf)
{
	return c != NULL && c->self == (uintptr_t)c && c->pid == MyProcPid && !c->failed
		   && MyBackendType == B_STARTUP && RecoveryInProgress()
		   && cluster_cf_held_is_clusterwide(ExclusiveLock)
		   && (!first_cf || c->cf_sequence == cluster_cf_attempt_sequence())
		   && c->epoch == cluster_epoch_get_current()
		   && c->startup_generation == cluster_qvotec_get_self_incarnation()
		   && c->held_check != NULL && c->current_check != NULL && c->held_check(c);
}
static bool
control_recovery_create_local_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	/* First authorization/confirmation remains tied to its one CF acquisition. */
	return control_recovery_create_actor_v2(c, true);
}
static ClusterControlRootResult
control_registry_batch_owner_v4(ClusterControlRelmapSelectionV2 *s, uint64 epoch,
								uint64 incarnation, bool admitted,
								ClusterControlRelmapRecoveryCreateV2 *recovery)
{
	if (recovery == NULL)
		return control_registry_owner_v4(s, epoch, incarnation, admitted);
	if (!control_relmap_live_v4(s) || !control_recovery_create_local_v2(recovery)
		|| s->work.root.header.system_identifier != recovery->expected.system_identifier
		|| s->work.root.header.v2.database_incarnation != recovery->expected.database_incarnation
		|| memcmp(s->work.expected.identity.storage_uuid, recovery->expected.storage_uuid, 16)
		|| memcmp(&s->work.expected, &recovery->control.config, sizeof(s->work.expected))
		|| !recovery->current_check(recovery))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	return CLUSTER_CONTROL_ROOT_OK_PRIMARY;
}

typedef struct ControlRegistryBatchWorkV4 {
	/* Private CLOG-only selector; generic batch callers always leave NULL. */
	const ClusterRecoveryFileIdentityV2 *clog_expected;
	ClusterRecoveryFileReservationV1 *reservations;
	ClusterRecoveryCheckpointFileV2 *files;
	ClusterRecoveryRegistryDecodedV3 *frozen;
	ClusterRecoveryRegistryDecodedV3 *verified;
	ControlRootImage candidate;
	uint8 root[66560], reference[128];
	uint8 *encoded;
} ControlRegistryBatchWorkV4;

static bool
control_registry_batch_build_v4(ClusterControlRelmapSelectionV2 *s,
								const ClusterControlRegistryBatchV4 *change,
								ControlRegistryBatchWorkV4 *w, uint64 epoch,
	ClusterControlRelmapRecoveryCreateV2 *recovery)
{
	const ClusterRecoveryRegistryV3 *old = cluster_recovery_registry_view_v3(s->work.reservations);
	const ClusterRecoveryRegistryV2 *available = control_file_registry_v4(&s->work);
	const ClusterRecoveryCheckpointCoverageV2 *c = &available->coverage;
	const ClusterControlRootIdentity *owner = &s->work.root.records[cluster_node_id].identity;
	ClusterRecoveryRegistryV3 next = { 0 };
	uint64 count = old ? old->reservation_count : 0, matched = 0, retained = 0;
	uint64 total, files;
	Size length;
	bool reserve = change->operation == CLUSTER_CONTROL_REGISTRY_RESERVE_V4;
	bool complete = change->operation == CLUSTER_CONTROL_REGISTRY_COMPLETE_V4;
	if (bytes_are_zero(change->batch_uuid, 16) || c->control_generation >= UINT64_MAX - 1
		|| c->registration_generation >= UINT64_MAX - 1
		|| s->work.common.catalog_version_no != CATALOG_VERSION_NO
		|| (reserve && (!change->identity_count || !change->identities || change->receipt_count))
		|| (!reserve && (change->identity_count || change->identities))
		|| (complete && (!change->receipt_count || !change->receipts))
		|| (!complete && (change->receipt_count || change->receipts))
		|| (!reserve && !complete && change->operation != CLUSTER_CONTROL_REGISTRY_CANCEL_V4))
		return false;
	for (uint64 i = 0; i < count; i++)
		if (!memcmp(old->reservations[i].batch_uuid, change->batch_uuid, 16)) {
			const ClusterRecoveryFileReservationV1 *v = &old->reservations[i];
			if (reserve || (recovery == NULL
				? (v->owner_generation != epoch
					|| !cluster_control_root_identity_equal(&v->creation_owner, owner))
				: (change->operation != CLUSTER_CONTROL_REGISTRY_COMPLETE_V4
					|| !control_registry_identity_v4(&v->expected, &recovery->expected)
					|| !cluster_control_root_identity_equal(&v->creation_owner,
						&recovery->source.claim.identity))))
				return false;
			matched++;
		}
	if (!reserve && !matched)
		return false;
	if (change->identity_count > UINT64_MAX - count
		|| change->receipt_count > UINT64_MAX - c->file_count)
		return false;
	total = count - matched + change->identity_count;
	files = c->file_count + change->receipt_count;
	/* Complete byte budget precedes vector allocation; nested intervals retain
  * the original canonical validator. These are not active-pin slot counts. */
	if (total > s->budget / sizeof(*w->reservations) || files > s->budget / sizeof(*w->files))
		return false;
	w->reservations = palloc0(Max((Size)1, total * sizeof(*w->reservations)));
	w->files = palloc0(Max((Size)1, files * sizeof(*w->files)));
	for (uint64 i = 0; i < count; i++)
		if (memcmp(old->reservations[i].batch_uuid, change->batch_uuid, 16))
			w->reservations[retained++] = old->reservations[i];
	for (uint64 i = 0; i < change->identity_count; i++) {
		ClusterRecoveryFileReservationV1 *v = &w->reservations[retained++];
		v->expected = change->identities[i];
		if (v->expected.registration_generation != c->registration_generation + 1)
			return false;
		memcpy(v->batch_uuid, change->batch_uuid, 16);
		v->creation_owner = *owner;
		v->owner_generation = epoch;
		v->state = CLUSTER_RECOVERY_FILE_RESERVED_V1;
	}
	memcpy(w->files, c->files, c->file_count * sizeof(*w->files));
	for (uint64 i = 0; i < change->receipt_count; i++) {
		const ClusterRecoveryCheckpointFileV2 *f = &change->receipts[i];
		bool found = false;
		for (uint64 j = 0; j < count; j++)
			if (!memcmp(old->reservations[j].batch_uuid, change->batch_uuid, 16)
				&& control_registry_identity_v4(&old->reservations[j].expected, &f->identity))
				found = true;
		if (!found || f->copy_count != (f->identity.kind == CLUSTER_RECOVERY_FILE_RELMAP_V2 ? 2 : 1)
			|| f->source_count != c->source_count)
			return false;
		for (uint64 j = 0; j < f->source_count; j++)
			if (f->sources[j].source_index >= c->source_count
				|| f->sources[j].redo_start != c->sources[f->sources[j].source_index].redo_start
				|| f->sources[j].replay_end != c->sources[f->sources[j].source_index].replay_end)
				return false;
		w->files[c->file_count + i] = *f;
		memcpy(w->files[c->file_count + i].creation_batch_uuid, change->batch_uuid, 16);
	}
	/* No missing logical file can be hidden by extra copies of another file. */
	if (complete)
		for (uint64 j = 0; j < count; j++)
			if (!memcmp(old->reservations[j].batch_uuid, change->batch_uuid, 16)) {
				uint64 copies = 0;
				for (uint64 i = 0; i < change->receipt_count; i++)
					if (control_registry_identity_v4(&old->reservations[j].expected,
													 &change->receipts[i].identity))
						copies++;
				if (copies
					!= (old->reservations[j].expected.kind == CLUSTER_RECOVERY_FILE_RELMAP_V2 ? 2
																							  : 1))
					return false;
			}
	next.available = *available;
	if (complete)
		next.available.coverage_format_version = CLUSTER_RECOVERY_COVERAGE_FORMAT_VERSION_V4;
	next.available.coverage.control_generation++;
	next.available.coverage.registration_generation++;
	next.available.coverage.files = w->files;
	next.available.coverage.file_count = files;
	next.catalog_version = s->work.common.catalog_version_no;
	next.reservations = w->reservations;
	next.reservation_count = total;
	if (!cluster_recovery_registry_size_v3(&next, s->budget, &length))
		return false;
	w->encoded = palloc(length);
	if (!cluster_recovery_registry_encode_v3(&next, w->encoded, length, w->reference)
		|| !cluster_recovery_registry_decode_v3(w->encoded, length, w->reference,
												s->work.common.catalog_version_no, s->budget,
												&w->frozen))
		return false;
	w->candidate = s->work.root;
	w->candidate.header.file_txn_seq++;
	w->candidate.header.published_at_usec = GetCurrentTimestamp();
	/* Original v3 validator runs only in private scratch; physical candidate is v4. */
	w->candidate.header.format_version = 3;
	w->candidate.header.source_feature_bitmap &= ~CLUSTER_RECOVERY_CONTROL_ROOT_FEATURE;
	w->candidate.header.target_feature_bitmap &= ~CLUSTER_RECOVERY_CONTROL_ROOT_FEATURE;
	{
		uint64 logical_count = 0;
		const ClusterRecoveryRegistryV3 *frozen = cluster_recovery_registry_view_v3(w->frozen);
		if (!control_relmap_inventory_contents_v4(&frozen->available, &w->candidate,
												  &s->work.expected, &logical_count))
			return false;
		return cluster_control_root_reservations_encode_v4(&w->candidate, frozen, w->reference,
														   w->root, sizeof(w->root));
	}
}
/* CLOG creation completes one actual born file. The original generic batch
 * builder above intentionally remains whole-batch and unchanged. */
static bool
control_registry_clog_complete_build_v4(ClusterControlRelmapSelectionV2 *s,
	const ClusterControlRegistryBatchV4 *change, ControlRegistryBatchWorkV4 *w, uint64 epoch)
{
	const ClusterRecoveryRegistryV3 *old = cluster_recovery_registry_view_v3(s->work.reservations);
	const ClusterRecoveryRegistryV2 *available = control_file_registry_v4(&s->work);
	const ClusterRecoveryCheckpointCoverageV2 *c = &available->coverage;
	const ClusterRecoveryFileIdentityV2 *expected = w->clog_expected;
	const ClusterRecoveryCheckpointFileV2 *f = change->receipts;
	ClusterRecoveryRegistryV3 next = { 0 };
	uint64 matched = 0, retained = 0, files;
	Size length;
	if (!old || !expected || expected->kind != CLUSTER_RECOVERY_FILE_CLOG_V2
		|| expected->origin != cluster_node_id || OidIsValid(expected->database_oid)
		|| OidIsValid(expected->tablespace_oid) || bytes_are_zero(change->batch_uuid, 16)
		|| change->operation != CLUSTER_CONTROL_REGISTRY_COMPLETE_V4
		|| change->identity_count || change->identities || change->receipt_count != 1 || !f
		|| !control_registry_identity_v4(&f->identity, expected)
		|| f->copy_index || f->copy_count != 1 || f->source_count != c->source_count
		|| c->control_generation >= UINT64_MAX - 1
		|| c->registration_generation >= UINT64_MAX - 1 || c->file_count == UINT64_MAX
		|| s->work.common.catalog_version_no != CATALOG_VERSION_NO)
		return false;
	for (uint64 i = 0; i < old->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *v = &old->reservations[i];
		if (!control_registry_identity_v4(&v->expected, expected))
			continue;
		if (memcmp(v->batch_uuid, change->batch_uuid, 16)
			|| v->state != CLUSTER_RECOVERY_FILE_RESERVED_V1 || v->owner_generation != epoch
			|| !cluster_control_root_identity_equal(&v->creation_owner,
				&s->work.root.records[cluster_node_id].identity))
			return false;
		matched++;
	}
	if (matched != 1)
		return false;
	for (uint64 i = 0; i < f->source_count; i++)
		if (f->sources[i].source_index >= c->source_count
			|| f->sources[i].redo_start != c->sources[f->sources[i].source_index].redo_start
			|| f->sources[i].replay_end != c->sources[f->sources[i].source_index].replay_end)
			return false;
	files = c->file_count + 1;
	if (old->reservation_count - 1 > s->budget / sizeof(*w->reservations)
		|| files > s->budget / sizeof(*w->files))
		return false;
	w->reservations = palloc0(Max((Size)1,
		(old->reservation_count - 1) * sizeof(*w->reservations)));
	w->files = palloc0(files * sizeof(*w->files));
	for (uint64 i = 0; i < old->reservation_count; i++)
		if (!control_registry_identity_v4(&old->reservations[i].expected, expected))
			w->reservations[retained++] = old->reservations[i];
	memcpy(w->files, c->files, c->file_count * sizeof(*w->files));
	w->files[c->file_count] = *f;
	memcpy(w->files[c->file_count].creation_batch_uuid, change->batch_uuid, 16);
	next.available = *available;
	next.available.coverage_format_version = CLUSTER_RECOVERY_COVERAGE_FORMAT_VERSION_V4;
	next.available.coverage.control_generation++;
	next.available.coverage.registration_generation++;
	next.available.coverage.files = w->files;
	next.available.coverage.file_count = files;
	next.catalog_version = s->work.common.catalog_version_no;
	next.reservations = w->reservations;
	next.reservation_count = retained;
	/* Original canonical validator still requires real bytes, nonzero pages,
	 * digest, complete copies and exact source intervals. No empty-file grant. */
	if (!cluster_recovery_registry_size_v3(&next, s->budget, &length))
		return false;
	w->encoded = palloc(length);
	if (!cluster_recovery_registry_encode_v3(&next, w->encoded, length, w->reference)
		|| !cluster_recovery_registry_decode_v3(w->encoded, length, w->reference,
			s->work.common.catalog_version_no, s->budget, &w->frozen))
		return false;
	w->candidate = s->work.root;
	w->candidate.header.file_txn_seq++;
	w->candidate.header.published_at_usec = GetCurrentTimestamp();
	w->candidate.header.format_version = 3;
	w->candidate.header.source_feature_bitmap &= ~CLUSTER_RECOVERY_CONTROL_ROOT_FEATURE;
	w->candidate.header.target_feature_bitmap &= ~CLUSTER_RECOVERY_CONTROL_ROOT_FEATURE;
	{
		uint64 logical_count = 0;
		const ClusterRecoveryRegistryV3 *frozen = cluster_recovery_registry_view_v3(w->frozen);
		if (!control_relmap_inventory_contents_v4(&frozen->available, &w->candidate,
			&s->work.expected, &logical_count))
			return false;
		return cluster_control_root_reservations_encode_v4(&w->candidate, frozen, w->reference,
			w->root, sizeof(w->root));
	}
}
static ClusterControlRootResult
control_registry_batch_publish_v4(ClusterControlRelmapSelectionV2 *s,
								  const ClusterControlRegistryBatchV4 *change,
								  ControlRegistryBatchWorkV4 *w, uint64 epoch, uint64 incarnation,
	ClusterControlRelmapRecoveryCreateV2 *recovery)
{
	const ClusterRecoveryRegistryV3 *next;
	ClusterControlRootResult result;
	char primary[MAXPGPATH], backup[MAXPGPATH];
	uint8 reference[128];
	result = cluster_control_root_relmap_selection_recheck_locked_v4(s);
	if (result != 0)
		return result;
	result = control_registry_batch_owner_v4(s, epoch, incarnation, false, recovery);
	if (result != 0)
		return result;
	if (!(w->clog_expected
		? control_registry_clog_complete_build_v4(s, change, w, epoch)
		: control_registry_batch_build_v4(s, change, w, epoch, recovery)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (recovery && recovery->delta) {
		ControlRecoveryCreateDeltaV2 *d = recovery->delta;
		if (!d->active || d->candidate_ready
			|| !cluster_control_root_registry_decode_v4(w->root, sizeof(w->root),
				s->work.expected.identity.storage_uuid,
				s->work.expected.identity.system_identifier, &w->candidate))
			return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
		for (unsigned i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++i) {
			if (d->present[i] != w->candidate.present[i])
				return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
			if (d->present[i])
				make_read_token(&w->candidate, i + 1, CONTROL_ROOT_SOURCE_PRIMARY, &d->root_after[i]);
		}
		d->candidate_ready = true;
	}
	next = cluster_recovery_registry_view_v3(w->frozen);
	if (!cluster_recovery_registry_create_v3(s->work.directory, next, s->budget, reference)
		|| memcmp(reference, w->reference, sizeof(reference)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	result = cluster_control_root_relmap_selection_recheck_locked_v4(s);
	if (result != 0)
		return result;
	result = control_registry_batch_owner_v4(s, epoch, incarnation, true, recovery);
	if (result != 0)
		return result;
	if (!build_control_path(primary, sizeof(primary), CLUSTER_CONTROL_ROOT_REL_PATH)
		|| !build_control_path(backup, sizeof(backup), CLUSTER_CONTROL_ROOT_BAK_REL_PATH))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	/* Same original backup-old -> primary-new writer. There is no rollback.
  * Recheck the exact physical cut between the two durable replacements. */
	if (!write_durable_image_size(backup, s->work.pair, 66560))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (!cluster_control_root_registry_capture_v4(
			s->work.directory, s->work.expected.identity.storage_uuid,
			s->work.expected.identity.system_identifier, s->work.recheck, &s->work.root)
		|| memcmp(s->work.recheck, s->work.pair, 66560)
		|| memcmp(s->work.recheck + 66560, s->work.pair, 66560))
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	result = control_registry_batch_owner_v4(s, epoch, incarnation, true, recovery);
	if (result != 0)
		return result;
	if (!write_durable_image_size(primary, w->root, sizeof(w->root)))
		return CLUSTER_CONTROL_ROOT_IO_ERROR;
	if (!cluster_control_root_registry_capture_v4(
			s->work.directory, s->work.expected.identity.storage_uuid,
			s->work.expected.identity.system_identifier, s->work.recheck, &s->work.root)
		|| memcmp(s->work.recheck, w->root, 66560)
		|| memcmp(s->work.recheck + 66560, s->work.pair, 66560))
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	/* This phase is produced only after BOTH actual files match the exact
	 * original backup and this builder's primary candidate, above. */
	if (recovery && recovery->delta) {
		recovery->delta->primary_read_back = true;
	}
	result = control_file_dependencies_v4(&s->work.expected, &s->work);
	if (result != 0)
		return result;
	result = control_registry_batch_owner_v4(s, epoch, incarnation, true, recovery);
	if (result != 0)
		return result;
	if (!cluster_recovery_registry_load_selected_v3(s->work.directory, w->reference,
													s->work.common.catalog_version_no, s->budget,
													&w->verified))
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	/* Revisit both roots after the final native/common and immutable registry reads. */
	if (!cluster_control_root_registry_capture_v4(
			s->work.directory, s->work.expected.identity.storage_uuid,
			s->work.expected.identity.system_identifier, s->work.recheck, &s->work.root)
		|| memcmp(s->work.recheck, w->root, 66560)
		|| memcmp(s->work.recheck + 66560, s->work.pair, 66560) || !control_relmap_live_v4(s))
		return CLUSTER_CONTROL_ROOT_POSTREAD_FAILED;
	return recovery ? control_registry_batch_owner_v4(s, epoch, incarnation, true, recovery)
		: runtime_v2_owner_check(epoch, incarnation, true);
}
static ClusterControlRootResult
control_registry_batch_locked_v4(ClusterControlRelmapSelectionV2 *s,
											  const ClusterControlRegistryBatchV4 *change,
											  uint8 out[128],
	ClusterControlRelmapRecoveryCreateV2 *recovery)
{
	ControlRegistryBatchWorkV4 *w;
	ClusterControlRegistryBatchV4 captured;
	volatile ClusterControlRootResult result = CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	uint64 epoch, incarnation;
	if (!control_relmap_live_v4(s) || !change
		|| !control_relmap_distinct_v4(s, change, sizeof(*change))
		|| !control_relmap_distinct_v4(s, out, 128)
		|| history_ranges_overlap(change, sizeof(*change), out, 128))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (!cluster_cf_held_is_clusterwide(ExclusiveLock))
		return CLUSTER_CONTROL_ROOT_LOCK_UNAVAILABLE;
	captured = *change;
	if (captured.identity_count > s->budget / sizeof(*captured.identities)
		|| captured.receipt_count > s->budget / sizeof(*captured.receipts)
		|| captured.identity_count > SIZE_MAX / sizeof(*captured.identities)
		|| captured.receipt_count > SIZE_MAX / sizeof(*captured.receipts)
		|| history_ranges_overlap(captured.identities,
								  captured.identity_count * sizeof(*captured.identities), out, 128)
		|| history_ranges_overlap(captured.receipts,
								  captured.receipt_count * sizeof(*captured.receipts), out, 128)
		|| (captured.receipt_count && !captured.receipts))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	for (uint64 i = 0; i < captured.receipt_count; i++)
		if (captured.receipts[i].source_count > SIZE_MAX / sizeof(*captured.receipts[i].sources)
			|| (captured.receipts[i].source_count && !captured.receipts[i].sources)
			|| history_ranges_overlap(captured.receipts[i].sources,
									  captured.receipts[i].source_count
										  * sizeof(*captured.receipts[i].sources),
									  out, 128))
			return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (CritSectionCount || LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(RelationMappingLock))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	if (s->mutation_attempted) {
		s->failed = true;
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	}
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	w = palloc0(sizeof(*w));
	s->mutation_attempted = true;
	PG_TRY();
	{
		result = control_registry_batch_publish_v4(s, &captured, w, epoch, incarnation, recovery);
		if (result == 0)
			memcpy(out, w->reference, 128);
	}
	PG_FINALLY();
	{
		s->failed = true;
		cluster_recovery_registry_destroy_v3(&w->verified);
		cluster_recovery_registry_destroy_v3(&w->frozen);
		if (w->encoded)
			pfree(w->encoded);
		if (w->files)
			pfree(w->files);
		if (w->reservations)
			pfree(w->reservations);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}

ClusterControlRootResult
cluster_control_root_registry_batch_locked_v4(ClusterControlRelmapSelectionV2 *s,
	const ClusterControlRegistryBatchV4 *change, uint8 out[128])
{
	return control_registry_batch_locked_v4(s, change, out, NULL);
}

/* Complete CLOG preparation under the original OPEN control owner. */
static bool
control_clog_key_v4(const ClusterRecoveryFileIdentityV2 *id, uint16 origin, uint64 segment)
{
	return id->kind == CLUSTER_RECOVERY_FILE_CLOG_V2 && id->origin == origin
		   && !OidIsValid(id->database_oid) && !OidIsValid(id->tablespace_oid)
		   && id->object_id == segment;
}
static bool
control_clog_entry_v4(ClusterControlRelmapSelectionV2 *s, uint16 origin, uint64 segment,
					  uint64 epoch, ClusterControlNativeClogEntryV2 *out, bool *found)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	const ClusterRecoveryRegistryV3 *v3 = cluster_recovery_registry_view_v3(s->work.reservations);
	*found = false;
	memset(out, 0, sizeof(*out));
	for (uint64 i = 0; i < r->coverage.file_count; i++) {
		const ClusterRecoveryFileIdentityV2 *id = &r->coverage.files[i].identity;
		if (!control_clog_key_v4(id, origin, segment))
			continue;
		if (*found && !control_registry_identity_v4(&out->expected, id))
			return false;
		out->expected = *id;
		*found = true;
	}
	for (uint64 i = 0; v3 && i < v3->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *v = &v3->reservations[i];
		if (!control_clog_key_v4(&v->expected, origin, segment))
			continue;
		if (*found || v->state != CLUSTER_RECOVERY_FILE_RESERVED_V1 || v->owner_generation != epoch
			|| !cluster_control_root_identity_equal(&v->creation_owner,
													&s->work.root.records[origin].identity))
			return false;
		out->expected = v->expected;
		memcpy(out->batch_uuid, v->batch_uuid, 16);
		out->reserved = true;
		*found = true;
	}
	return true;
}
/* No I/O: one exact current-source timeline, never the first history row. */
static bool
control_native_identity_v4(ClusterControlRelmapSelectionV2 *s, uint16 origin, uint64 incarnation,
						   ClusterRecoveryFileKindV2 kind, ClusterRecoveryFileIdentityV2 *out)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	TimeLineID timeline = 0;
	uint8 bytes[128];
	for (uint64 i = 0; i < r->coverage.source_count; i++) {
		const ClusterWalSourceRef *source = &r->coverage.sources[i].source;
		if (!cluster_control_root_identity_equal(&source->claim.identity,
												 &s->work.root.records[origin].identity)
			|| memcmp(source->claim.claim_sha256, s->work.root.refs[origin].claim_sha256, 32))
			continue;
		if (timeline && timeline != source->timeline)
			return false;
		timeline = source->timeline;
	}
	if (!timeline || timeline == UINT32_MAX
		|| r->coverage.registration_generation >= UINT64_MAX - 1)
		return false;
	memset(out, 0, sizeof(*out));
	out->kind = kind;
	out->format_id = CLUSTER_RECOVERY_FORMAT_ID_V2;
	out->format_version = CLUSTER_RECOVERY_FORMAT_VERSION_V2;
	out->system_identifier = r->system_identifier;
	out->database_incarnation = r->database_incarnation;
	memcpy(out->storage_uuid, r->storage_uuid, 16);
	memcpy(out->redo_branch_uuid, r->redo_branch_uuid, 16);
	out->redo_branch_generation = r->redo_branch_generation;
	out->redo_timeline = timeline;
	out->origin = origin;
	out->creation_generation = incarnation;
	out->registration_generation = r->coverage.registration_generation + 1;
	return cluster_recovery_file_identity_encode_v2(out, bytes, sizeof(bytes));
}
static bool
control_clog_identity_v4(ClusterControlRelmapSelectionV2 *s, uint16 origin, uint64 incarnation,
						 ClusterRecoveryFileIdentityV2 *out)
{
	return control_native_identity_v4(s, origin, incarnation, CLUSTER_RECOVERY_FILE_CLOG_V2, out);
}
static void
control_clog_preview_free_v4(ControlRegistryBatchWorkV4 *w)
{
	cluster_recovery_registry_destroy_v3(&w->verified);
	cluster_recovery_registry_destroy_v3(&w->frozen);
	if (w->encoded)
		pfree(w->encoded);
	if (w->files)
		pfree(w->files);
	if (w->reservations)
		pfree(w->reservations);
	pfree(w);
}
ClusterControlNativeResultV2
cluster_control_native_files_reserve_clog_range_locked_v2(uint16 origin, uint64 first, uint64 last,
														  ClusterControlNativeClogRangeV2 **out)
{
	struct {
		ClusterControlRelmapSelectionV2 *selection;
		ClusterControlNativeClogRangeV2 *range;
		ClusterRecoveryFileIdentityV2 *missing;
		ControlRegistryBatchWorkV4 *preview;
		ClusterControlNativeTableInfoV2 info;
		bool entered;
	} *w;
	ClusterControlRelmapFormatV2 format;
	ClusterControlRegistryBatchV4 change = { 0 };
	ClusterRecoveryFileIdentityV2 seed;
	ClusterControlNativeClogEntryV2 checked;
	ClusterControlRelmapReferenceV2 reference;
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint64 count, missing = 0, epoch, incarnation, sequence;
	bool found, rows_valid = true;
	uint8 ref[128];
	if (!cluster_control_native_files_output_distinct_v2(out, sizeof(*out)) || *out
		|| origin >= CLUSTER_CONTROL_ROOT_RECORD_COUNT || cluster_node_id < 0
		|| origin != cluster_node_id || first > last || last - first == UINT64_MAX
		|| !cluster_cf_held_is_clusterwide(ExclusiveLock) || CritSectionCount
		|| LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(RelationMappingLock)
		|| LWLockHeldByMe(XidGenLock) || LWLockHeldByMe(XactSLRULock)
		|| LWLockHeldByMe(XactTruncationLock))
		return result;
	count = last - first + 1;
	if (count > CLUSTER_NATIVE_FILES_CAPACITY_V2)
		return CLUSTER_NATIVE_FILES_CAPACITY_EXCEEDED_V2;
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	sequence = cluster_cf_attempt_sequence();
	w = palloc0(sizeof(*w));
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			const ClusterRecoveryRegistryV3 *v3;
			const ClusterRecoveryRegistryV2 *r;
			if (!cluster_control_native_files_info_v2(&w->info)
				|| (w->info.mode != CLUSTER_NATIVE_FILES_UNKNOWN_V2
					&& (w->info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
						|| w->info.startup_generation != incarnation)))
				break;
			if (cluster_control_root_relmap_format_locked_v2(
					CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &format)
					!= 0
				|| format.root_version != 4
				|| cluster_control_root_relmap_selection_read_locked_v4(
					   &format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
					   != 0)
				break;
			s = w->selection;
			if (!control_relmap_distinct_v4(s, out, sizeof(*out))
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0)
				break;
			r = control_file_registry_v4(&s->work);
			v3 = cluster_recovery_registry_view_v3(s->work.reservations);
			w->range = palloc0(offsetof(ClusterControlNativeClogRangeV2, entries)
							   + count * sizeof(w->range->entries[0]));
			w->missing = palloc0(count * sizeof(*w->missing));
			w->range->config = format.config;
			w->range->startup_generation = incarnation;
			w->range->first_segment = first;
			w->range->last_segment = last;
			w->range->count = count;
			for (uint64 i = 0; i < count; i++) {
				ClusterControlNativeClogEntryV2 *entry = &w->range->entries[i];
				if (!control_clog_entry_v4(s, origin, first + i, epoch, entry, &found)) {
					rows_valid = false;
					break;
				}
				if (!found) {
					if (!missing && !control_clog_identity_v4(s, origin, incarnation, &seed)) {
						rows_valid = false;
						break;
					}
					entry->expected = seed;
					entry->expected.object_id = first + i;
					entry->reserved = true;
					w->missing[missing++] = entry->expected;
				}
			}
			if (!rows_valid)
				break;
			if (missing) {
				uint64 reserved_count = v3 ? v3->reservation_count : 0;
				if (reserved_count > CLUSTER_NATIVE_RESERVATIONS_CAPACITY_V2
					|| missing > CLUSTER_NATIVE_RESERVATIONS_CAPACITY_V2 - reserved_count
					|| r->coverage.file_count + reserved_count + missing
						   > CLUSTER_NATIVE_FILES_CAPACITY_V2) {
					result = CLUSTER_NATIVE_FILES_CAPACITY_EXCEEDED_V2;
					break;
				}
				if (w->info.borrowed) {
					result = CLUSTER_NATIVE_FILES_BUSY_V2;
					break;
				}
				change.operation = CLUSTER_CONTROL_REGISTRY_RESERVE_V4;
				if (!pg_strong_random(change.batch_uuid, 16)
					|| bytes_are_zero(change.batch_uuid, 16))
					break;
				change.identities = w->missing;
				change.identity_count = missing;
				/* Original canonical whole-registry budget check BEFORE one-shot mutation. */
				w->preview = palloc0(sizeof(*w->preview));
				if (!control_registry_batch_build_v4(s, &change, w->preview, epoch, NULL)) {
					result = CLUSTER_NATIVE_FILES_CAPACITY_EXCEEDED_V2;
					break;
				}
				control_clog_preview_free_v4(w->preview);
				w->preview = NULL;
				for (uint64 i = 0; i < count; i++)
					if (w->range->entries[i].expected.registration_generation
						== seed.registration_generation)
						memcpy(w->range->entries[i].batch_uuid, change.batch_uuid, 16);
				w->entered = true;
				result = CLUSTER_NATIVE_FILES_REGISTRATION_DEBT_V2;
				if (cluster_control_root_registry_batch_locked_v4(s, &change, ref) != 0)
					break;
				cluster_control_root_relmap_selection_destroy_v4(&w->selection);
				if (cluster_control_root_relmap_selection_read_locked_v4(
						&format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
					!= 0)
					break;
				s = w->selection;
			}
			for (uint64 i = 0; i < count; i++) {
				if (!control_clog_entry_v4(s, origin, first + i, epoch, &checked, &found) || !found
					|| !control_registry_identity_v4(&checked.expected,
													 &w->range->entries[i].expected)
					|| checked.reserved != w->range->entries[i].reserved
					|| memcmp(checked.batch_uuid, w->range->entries[i].batch_uuid, 16))
					goto finished;
			}
			if (cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0
				|| !cluster_control_root_relmap_selection_reference_v4(s, &reference))
				break;
			{
				ClusterControlNativeResultV2 published
					= cluster_control_native_files_publish_locked_v2(
						&format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, incarnation);
				if (published != 0) {
					if (!w->entered)
						result = published;
					break;
				}
			}
			if (!cluster_control_native_files_info_v2(&w->info)
				|| memcmp(&w->info.control, &reference, sizeof(reference))
				|| w->info.startup_generation != incarnation
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0)
				break;
			w->range->table_generation = w->info.table_generation;
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			if (*out || !cluster_cf_held_is_clusterwide(ExclusiveLock)
				|| sequence != cluster_cf_attempt_sequence()
				|| runtime_v2_owner_check(epoch, incarnation, false) != 0)
				break;
			*out = w->range;
			w->range = NULL;
			result = CLUSTER_NATIVE_FILES_OK_V2;
		} while (0);
	finished:;
	}
	PG_FINALLY();
	{
		cluster_control_root_relmap_selection_destroy_v4(&w->selection);
		if (w->preview)
			control_clog_preview_free_v4(w->preview);
		if (w->missing)
			pfree(w->missing);
		if (w->range)
			pfree(w->range);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}

/* Original creator retains CF-X and its relmap/file custody throughout. */
static bool
control_relmap_create_locks_v4(void)
{
	return cluster_cf_held_is_clusterwide(ExclusiveLock) && !CritSectionCount
		   && !LWLockHeldByMe(ControlFileLock) && !LWLockHeldByMe(RelationMappingLock)
		   && !LWLockHeldByMe(XidGenLock) && !LWLockHeldByMe(XactSLRULock)
		   && !LWLockHeldByMe(XactTruncationLock);
}
ClusterControlNativeResultV2
cluster_control_native_files_complete_clog_file_locked_v2(ClusterControlRelmapSelectionV2 *s,
	uint64 startup, uint64 table, const uint8 batch[16],
	const ClusterRecoveryFileIdentityV2 *expected, const ClusterRecoveryCheckpointFileV2 *receipt)
{
	struct {
		ControlRegistryBatchWorkV4 *batch;
		ClusterControlRelmapSelectionV2 *fresh;
		ClusterControlRelmapReferenceV2 reference;
		ClusterControlNativeTableInfoV2 info;
		ClusterRecoveryFileIdentityV2 expected;
		ClusterControlRegistryBatchV4 change;
	} *w;
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint64 epoch;
	if (!control_relmap_live_v4(s) || s->mutation_attempted)
		return result;
	/* Latch before providers/allocation; even malformed input cannot retry this
	 * original selection. Never mutate storage aliased with the selection. */
	s->mutation_attempted = true;
	if (!control_relmap_create_locks_v4() || !batch || !expected || !receipt
		|| !control_relmap_distinct_v4(s, batch, 16)
		|| !control_relmap_distinct_v4(s, expected, sizeof(*expected))
		|| !control_relmap_distinct_v4(s, receipt, sizeof(*receipt))
		|| !cluster_control_native_files_output_distinct_v2(batch, 16)
		|| !cluster_control_native_files_output_distinct_v2(expected, sizeof(*expected))
		|| !cluster_control_native_files_output_distinct_v2(receipt, sizeof(*receipt))
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| expected->kind != CLUSTER_RECOVERY_FILE_CLOG_V2 || expected->origin != cluster_node_id
		|| receipt->source_count > s->budget / sizeof(*receipt->sources)
		|| (receipt->source_count && (!receipt->sources
			|| !control_relmap_distinct_v4(s, receipt->sources,
				receipt->source_count * sizeof(*receipt->sources))
			|| !cluster_control_native_files_output_distinct_v2(receipt->sources,
				receipt->source_count * sizeof(*receipt->sources))))) {
		s->failed = true;
		return result;
	}
	epoch = cluster_epoch_get_current();
	w = palloc0(sizeof(*w));
	PG_TRY();
	{
		do {
			w->expected = *expected;
			w->change.operation = CLUSTER_CONTROL_REGISTRY_COMPLETE_V4;
			memcpy(w->change.batch_uuid, batch, 16);
			w->change.receipts = receipt;
			w->change.receipt_count = 1;
			if (startup != cluster_qvotec_get_self_incarnation()
				|| !cluster_control_native_files_info_v2(&w->info)
				|| w->info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
				|| w->info.startup_generation != startup || w->info.table_generation != table
				|| !cluster_control_root_relmap_selection_reference_v4(s, &w->reference)
				|| memcmp(&w->info.control, &w->reference, sizeof(w->reference))
				|| control_registry_owner_v4(s, epoch, startup, false) != 0)
				break;
			if (w->info.borrowed) {
				result = CLUSTER_NATIVE_FILES_BUSY_V2;
				break;
			}
			/* Preview validates the whole canonical result before persistent I/O. */
			w->batch = palloc0(sizeof(*w->batch));
			w->batch->clog_expected = &w->expected;
			if (!control_registry_clog_complete_build_v4(s, &w->change, w->batch, epoch))
				break;
			control_clog_preview_free_v4(w->batch);
			w->batch = NULL;
			w->batch = palloc0(sizeof(*w->batch));
			w->batch->clog_expected = &w->expected;
			result = CLUSTER_NATIVE_FILES_REGISTRATION_DEBT_V2;
			if (control_registry_batch_publish_v4(s, &w->change, w->batch, epoch, startup, NULL) != 0)
				break;
			if (cluster_control_root_relmap_selection_read_locked_v4(
					&s->work.expected, s->budget, &w->fresh) != 0
				|| !cluster_control_root_relmap_selection_reference_v4(w->fresh, &w->reference)
				|| control_registry_owner_v4(w->fresh, epoch, startup, false) != 0
				|| cluster_control_native_files_publish_locked_v2(&s->work.expected, s->budget, startup) != 0
				|| !cluster_control_native_files_info_v2(&w->info)
				|| memcmp(&w->info.control, &w->reference, sizeof(w->reference))
				|| w->info.startup_generation != startup
				|| cluster_control_root_relmap_selection_recheck_locked_v4(w->fresh) != 0
				|| control_registry_owner_v4(w->fresh, epoch, startup, false) != 0
				|| !control_relmap_create_locks_v4() || !control_relmap_live_v4(s))
				break;
			result = CLUSTER_NATIVE_FILES_OK_V2;
		} while (0);
	}
	PG_FINALLY();
	{
		s->failed = true;
		cluster_control_root_relmap_selection_destroy_v4(&w->fresh);
		if (w->batch)
			control_clog_preview_free_v4(w->batch);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}
static bool
control_relmap_create_unused_v4(ClusterControlRelmapSelectionV2 *s, Oid db)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	const ClusterRecoveryRegistryV3 *v = cluster_recovery_registry_view_v3(s->work.reservations);
	for (uint64 i = 0; i < r->coverage.file_count; i++)
		if (r->coverage.files[i].identity.kind == CLUSTER_RECOVERY_FILE_RELMAP_V2
			&& r->coverage.files[i].identity.database_oid == db)
			return false;
	for (uint64 i = 0; v && i < v->reservation_count; i++)
		if (v->reservations[i].expected.kind == CLUSTER_RECOVERY_FILE_RELMAP_V2
			&& v->reservations[i].expected.database_oid == db)
			return false;
	return true;
}
static bool
control_relmap_create_reserved_v4(ClusterControlRelmapSelectionV2 *s,
								  const ClusterControlNativeRelmapCreateV2 *c)
{
	const ClusterRecoveryRegistryV3 *v = cluster_recovery_registry_view_v3(s->work.reservations);
	uint64 found = 0;
	if (!v)
		return false;
	for (uint64 i = 0; i < v->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *r = &v->reservations[i];
		if (memcmp(r->batch_uuid, c->batch_uuid, 16))
			continue;
		if (r->state != CLUSTER_RECOVERY_FILE_RESERVED_V1 || r->owner_generation != c->private_epoch
			|| !cluster_control_root_identity_equal(&r->creation_owner,
													&s->work.root.records[cluster_node_id].identity)
			|| !control_registry_identity_v4(&r->expected, &c->expected))
			return false;
		found++;
	}
	return found == 1;
}
ClusterControlNativeResultV2
cluster_control_native_files_reserve_relmap_create_locked_v2(
	Oid database, Oid tablespace, ClusterControlNativeRelmapCreateV2 **out)
{
	struct {
		ClusterControlRelmapSelectionV2 *selection;
		ClusterControlNativeRelmapCreateV2 *create;
		ControlRegistryBatchWorkV4 *preview;
		ClusterControlNativeTableInfoV2 info;
	} *w;
	ClusterControlRelmapFormatV2 format;
	ClusterControlRegistryBatchV4 change = { 0 };
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint64 epoch, incarnation, sequence;
	uint8 ref[128];
	if (!cluster_control_native_files_output_distinct_v2(out, sizeof(*out)) || *out
		|| !OidIsValid(database) || !OidIsValid(tablespace) || tablespace == GLOBALTABLESPACE_OID
		|| cluster_node_id < 0 || cluster_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| !control_relmap_create_locks_v4())
		return result;
	epoch = cluster_epoch_get_current();
	incarnation = cluster_qvotec_get_self_incarnation();
	sequence = cluster_cf_attempt_sequence();
	w = palloc0(sizeof(*w));
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			ClusterControlNativeRelmapCreateV2 *c;
			if (!cluster_control_native_files_info_v2(&w->info)
				|| (w->info.mode != CLUSTER_NATIVE_FILES_UNKNOWN_V2
					&& (w->info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
						|| w->info.startup_generation != incarnation)))
				break;
			if (w->info.borrowed) {
				result = CLUSTER_NATIVE_FILES_BUSY_V2;
				break;
			}
			if (cluster_control_root_relmap_format_locked_v2(
					CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &format)
					!= 0
				|| format.root_version != 4
				|| cluster_control_root_relmap_selection_read_locked_v4(
					   &format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
					   != 0)
				break;
			s = w->selection;
			if (!control_relmap_distinct_v4(s, out, sizeof(*out))
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0
				|| !control_relmap_create_unused_v4(s, database))
				break;
			c = w->create = palloc0(sizeof(*c));
			if (!control_native_identity_v4(s, cluster_node_id, incarnation,
											CLUSTER_RECOVERY_FILE_RELMAP_V2, &c->expected)
				|| !pg_strong_random(c->batch_uuid, 16) || bytes_are_zero(c->batch_uuid, 16))
				break;
			c->expected.database_oid = database;
			c->expected.tablespace_oid = tablespace;
			c->startup_generation = incarnation;
			c->private_epoch = epoch;
			c->private_cf_sequence = sequence;
			c->private_self = (uintptr_t)c;
			c->private_pid = MyProcPid;
			change.operation = CLUSTER_CONTROL_REGISTRY_RESERVE_V4;
			memcpy(change.batch_uuid, c->batch_uuid, 16);
			change.identity_count = 1;
			change.identities = &c->expected;
			w->preview = palloc0(sizeof(*w->preview));
			if (!control_registry_batch_build_v4(s, &change, w->preview, epoch, NULL)) {
				result = CLUSTER_NATIVE_FILES_CAPACITY_EXCEEDED_V2;
				break;
			}
			control_clog_preview_free_v4(w->preview);
			w->preview = NULL;
			/* From here the original registration may be durable: never roll back. */
			result = CLUSTER_NATIVE_FILES_REGISTRATION_DEBT_V2;
			if (cluster_control_root_registry_batch_locked_v4(s, &change, ref) != 0)
				break;
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			if (cluster_control_root_relmap_selection_read_locked_v4(
					&format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
				!= 0)
				break;
			s = w->selection;
			if (!control_relmap_create_reserved_v4(s, c)
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0
				|| !cluster_control_root_relmap_selection_reference_v4(s, &c->control)
				|| cluster_control_native_files_publish_locked_v2(
					   &format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, incarnation)
					   != 0
				|| !cluster_control_native_files_info_v2(&w->info)
				|| memcmp(&w->info.control, &c->control, sizeof(c->control))
				|| w->info.startup_generation != incarnation
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_owner_v4(s, epoch, incarnation, false) != 0)
				break;
			c->table_generation = w->info.table_generation;
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			if (*out || !control_relmap_create_locks_v4()
				|| sequence != cluster_cf_attempt_sequence()
				|| runtime_v2_owner_check(epoch, incarnation, false) != 0)
				break;
			*out = c;
			w->create = NULL;
			result = CLUSTER_NATIVE_FILES_OK_V2;
		} while (0);
	}
	PG_FINALLY();
	{
		cluster_control_root_relmap_selection_destroy_v4(&w->selection);
		if (w->preview)
			control_clog_preview_free_v4(w->preview);
		if (w->create)
			pfree(w->create);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}
ClusterControlNativeResultV2
cluster_control_native_files_complete_relmap_create_locked_v2(
	ClusterControlNativeRelmapCreateV2 *c, const ClusterRecoveryCheckpointFileV2 *receipts,
	uint64 count)
{
	struct {
		ClusterControlRelmapSelectionV2 *selection;
		ControlRegistryBatchWorkV4 *preview;
		ClusterControlNativeTableInfoV2 info;
		ClusterControlRelmapReferenceV2 reference;
	} *w;
	ClusterControlRegistryBatchV4 change = { 0 };
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint8 ref[128];
	if (!cluster_control_native_files_output_distinct_v2(c, sizeof(*c))
		|| c->private_self != (uintptr_t)c || c->private_pid != MyProcPid || c->private_attempted)
		return result;
	c->private_attempted = true;
	if (!control_relmap_create_locks_v4() || c->private_cf_sequence != cluster_cf_attempt_sequence()
		|| c->private_epoch != cluster_epoch_get_current()
		|| c->startup_generation != cluster_qvotec_get_self_incarnation() || cluster_node_id < 0
		|| cluster_node_id >= CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| c->expected.origin != cluster_node_id
		|| c->expected.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2
		|| !OidIsValid(c->expected.database_oid) || !OidIsValid(c->expected.tablespace_oid)
		|| c->expected.tablespace_oid == GLOBALTABLESPACE_OID || c->expected.object_id || count != 2
		|| !cluster_control_native_files_output_distinct_v2(receipts, 2 * sizeof(*receipts))
		|| history_ranges_overlap(c, sizeof(*c), receipts, 2 * sizeof(*receipts)))
		return result;
	for (unsigned i = 0; i < 2; i++)
		if (!control_registry_identity_v4(&receipts[i].identity, &c->expected)
			|| receipts[i].synced_bytes != 2304 || receipts[i].first_page
			|| receipts[i].page_count != 1 || receipts[i].copy_count != 2
			|| receipts[i].source_count
				   > CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2 / sizeof(*receipts[i].sources)
			|| !cluster_control_native_files_output_distinct_v2(
				receipts[i].sources, receipts[i].source_count * sizeof(*receipts[i].sources))
			|| history_ranges_overlap(c, sizeof(*c), receipts[i].sources,
									  receipts[i].source_count * sizeof(*receipts[i].sources)))
			return result;
	w = palloc0(sizeof(*w));
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			if (!cluster_control_native_files_info_v2(&w->info)
				|| w->info.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
				|| w->info.startup_generation != c->startup_generation
				|| w->info.table_generation != c->table_generation
				|| memcmp(&w->info.control, &c->control, sizeof(c->control)))
				break;
			if (w->info.borrowed) {
				result = CLUSTER_NATIVE_FILES_BUSY_V2;
				break;
			}
			if (cluster_control_root_relmap_selection_read_locked_v4(
					&c->control.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
				!= 0)
				break;
			s = w->selection;
			if (!control_relmap_distinct_v4(s, c, sizeof(*c))
				|| !cluster_control_root_relmap_selection_reference_v4(s, &w->reference)
				|| memcmp(&w->reference, &c->control, sizeof(c->control))
				|| !control_relmap_create_reserved_v4(s, c)
				|| control_registry_owner_v4(s, c->private_epoch, c->startup_generation, false)
					   != 0)
				break;
			change.operation = CLUSTER_CONTROL_REGISTRY_COMPLETE_V4;
			memcpy(change.batch_uuid, c->batch_uuid, 16);
			change.receipts = receipts;
			change.receipt_count = count;
			w->preview = palloc0(sizeof(*w->preview));
			if (!control_registry_batch_build_v4(s, &change, w->preview, c->private_epoch, NULL))
				break;
			control_clog_preview_free_v4(w->preview);
			w->preview = NULL;
			result = CLUSTER_NATIVE_FILES_REGISTRATION_DEBT_V2;
			if (cluster_control_root_registry_batch_locked_v4(s, &change, ref) != 0)
				break;
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			if (cluster_control_root_relmap_selection_read_locked_v4(
					&c->control.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection)
				!= 0)
				break;
			s = w->selection;
			if (!cluster_control_root_relmap_selection_reference_v4(s, &w->reference)
				|| control_registry_owner_v4(s, c->private_epoch, c->startup_generation, false) != 0
				|| cluster_control_native_files_publish_locked_v2(
					   &c->control.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2,
					   c->startup_generation)
					   != 0
				|| !cluster_control_native_files_info_v2(&w->info)
				|| memcmp(&w->info.control, &w->reference, sizeof(w->reference))
				|| w->info.startup_generation != c->startup_generation
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_owner_v4(s, c->private_epoch, c->startup_generation, false)
					   != 0)
				break;
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			if (!control_relmap_create_locks_v4()
				|| c->private_cf_sequence != cluster_cf_attempt_sequence()
				|| runtime_v2_owner_check(c->private_epoch, c->startup_generation, false) != 0)
				break;
			result = CLUSTER_NATIVE_FILES_OK_V2;
		} while (0);
	}
	PG_FINALLY();
	{
		cluster_control_root_relmap_selection_destroy_v4(&w->selection);
		if (w->preview)
			control_clog_preview_free_v4(w->preview);
		pfree(w);
	}
	PG_END_TRY();
	return result;
}

/* Original recovery owner; this path cannot mint a normal creator carrier. */
static bool
control_recovery_receipt_equal_v2(const ClusterRecoveryCheckpointFileV2 *a,
								  const ClusterRecoveryCheckpointFileV2 *b)
{
	if (!control_registry_identity_v4(&a->identity, &b->identity)
		|| a->synced_bytes != b->synced_bytes || a->first_page != b->first_page
		|| a->page_count != b->page_count || a->copy_index != b->copy_index
		|| a->copy_count != b->copy_count || memcmp(a->image_digest, b->image_digest, 32)
		|| a->source_count != b->source_count)
		return false;
	for (uint64 i = 0; i < a->source_count; i++)
		if (a->sources[i].source_index != b->sources[i].source_index
			|| a->sources[i].redo_start != b->sources[i].redo_start
			|| a->sources[i].replay_end != b->sources[i].replay_end)
			return false;
	return true;
}
static bool
control_recovery_create_binding_v2(ClusterControlRelmapSelectionV2 *s,
								   ClusterControlRelmapRecoveryCreateV2 *c,
								   const ClusterRecoveryCheckpointFileV2 *receipts)
{
	const ClusterRecoveryRegistryV2 *r = control_file_registry_v4(&s->work);
	const ClusterRecoveryRegistryV3 *v = cluster_recovery_registry_view_v3(s->work.reservations);
	uint64 reserved = 0, available = 0;
	unsigned copies = 0;
	if (!r || !v)
		return false;
	for (uint64 i = 0; i < v->reservation_count; i++) {
		const ClusterRecoveryFileReservationV1 *f = &v->reservations[i];
		if (memcmp(f->batch_uuid, c->batch_uuid, 16) == 0) {
			if (!control_registry_identity_v4(&f->expected, &c->expected)
				|| !cluster_control_root_identity_equal(&f->creation_owner,
														&c->source.claim.identity))
				return false;
			reserved++;
		} else if (f->expected.kind == CLUSTER_RECOVERY_FILE_RELMAP_V2
				   && f->expected.database_oid == c->expected.database_oid
				   && f->expected.tablespace_oid == c->expected.tablespace_oid
				   && f->expected.object_id == c->expected.object_id)
			return false;
	}
	for (uint64 i = 0; i < r->coverage.file_count; i++) {
		const ClusterRecoveryCheckpointFileV2 *f = &r->coverage.files[i];
		if (f->identity.kind != CLUSTER_RECOVERY_FILE_RELMAP_V2
			|| f->identity.database_oid != c->expected.database_oid
			|| f->identity.tablespace_oid != c->expected.tablespace_oid
			|| f->identity.object_id != c->expected.object_id)
			continue;
		if (!control_registry_identity_v4(&f->identity, &c->expected)
			|| memcmp(f->creation_batch_uuid, c->batch_uuid, 16) || f->copy_count != 2
			|| f->copy_index >= 2 || f->synced_bytes != 2304 || f->first_page || f->page_count != 1
			|| (copies & (1U << f->copy_index)))
			return false;
		if (receipts != NULL && !control_recovery_receipt_equal_v2(f, &receipts[f->copy_index]))
			return false;
		copies |= 1U << f->copy_index;
		available++;
	}
	if (c->available)
		return !reserved && available == 2 && copies == 3;
	return reserved == 1 && !available;
}
void
cluster_control_relmap_recovery_create_fail_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	if (c != NULL && c->self == (uintptr_t)c && c->pid == MyProcPid && !c->failed) {
		c->failed = true;
		cluster_cold_typed_relmap_create_failed_v2(c->typed);
	}
}
bool
cluster_control_relmap_recovery_create_current_v2(ClusterControlRelmapRecoveryCreateV2 *c)
{
	bool current = c != NULL && !c->attempted && control_recovery_create_local_v2(c);
	if (!current)
		cluster_control_relmap_recovery_create_fail_v2(c);
	return current;
}
/* Re-observe the same successful publication. The caller has already checked
 * its original physical pair; this entry neither touches those files nor
 * re-enters the one-shot creator/registry publication path. */
bool
cluster_control_relmap_recovery_create_confirmed_current_v2(
	ClusterControlRelmapRecoveryCreateV2 *c, const ClusterRecoveryCheckpointFileV2 *receipts,
	uint64 count)
{
	struct {
		ClusterControlNativeFileBorrowV2 borrow;
		ClusterControlNativeTableInfoV2 before, after;
		ClusterControlRelmapReferenceV2 reference;
	} *volatile w = NULL;
	volatile bool valid = false;
	if (c == NULL)
		return false;
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			const ClusterRecoveryRegistryV2 *registry;
			ClusterControlFileKeyV2 key = {0};
			if (!control_relmap_create_locks_v4() || !c->attempted || !c->confirmed
				|| !c->available || !control_recovery_create_local_v2(c)
				|| !control_relmap_live_v4(c->selection) || bytes_are_zero(c->batch_uuid, 16))
				break;
			s = c->selection;
			registry = control_file_registry_v4(&s->work);
			if (!registry || count != 2 || !receipts
				|| !control_relmap_distinct_v4(s, receipts, 2 * sizeof(*receipts))
				|| history_ranges_overlap(c, sizeof(*c), receipts, 2 * sizeof(*receipts))
				|| !cold_relmap_output_distinct(c->typed, receipts, 2 * sizeof(*receipts))
				|| !cluster_control_native_files_output_distinct_v2(receipts, 2 * sizeof(*receipts)))
				break;
			for (unsigned i = 0; i < 2; i++) {
				const ClusterRecoveryCheckpointFileV2 *r = &receipts[i];
				Size bytes;
				if (!r->source_count || r->source_count != registry->coverage.source_count
					|| r->source_count > s->budget / sizeof(*r->sources))
					goto done;
				bytes = r->source_count * sizeof(*r->sources);
				if (!control_relmap_distinct_v4(s, r->sources, bytes)
					|| history_ranges_overlap(c, sizeof(*c), r->sources, bytes)
					|| history_ranges_overlap(receipts, 2 * sizeof(*receipts), r->sources, bytes)
					|| !cold_relmap_output_distinct(c->typed, r->sources, bytes)
					|| !cluster_control_native_files_output_distinct_v2(r->sources, bytes))
					goto done;
			}
			if (!control_recovery_create_binding_v2(s, c, receipts))
				break;
			w = palloc0(sizeof(*w));
			if (!cluster_control_root_relmap_selection_reference_v4(s, &w->reference)
				|| !cluster_control_native_files_info_v2(&w->before)
				|| w->before.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
				|| !w->before.table_generation
				|| w->before.startup_generation != c->startup_generation
				|| memcmp(&w->before.control, &w->reference, sizeof(w->reference)))
				break;
			key.kind = c->expected.kind;
			key.origin = c->expected.origin;
			key.database_oid = c->expected.database_oid;
			key.tablespace_oid = c->expected.tablespace_oid;
			key.object_id = c->expected.object_id;
			if (!cluster_control_native_file_acquire_v2(&key, &w->borrow)
				|| !control_registry_identity_v4(&w->borrow.expected, &c->expected)
				|| w->borrow.table_generation != w->before.table_generation
				|| w->borrow.startup_generation != w->before.startup_generation
				|| !cluster_control_native_file_current_v2(&w->borrow)
				|| control_registry_batch_owner_v4(s, c->epoch, c->startup_generation, false, c) != 0
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_batch_owner_v4(s, c->epoch, c->startup_generation, false, c) != 0
				|| !control_recovery_create_binding_v2(s, c, receipts)
				|| !cluster_control_native_files_info_v2(&w->after)
				|| w->after.mode != w->before.mode
				|| w->after.table_generation != w->before.table_generation
				|| w->after.startup_generation != w->before.startup_generation
				|| memcmp(&w->after.control, &w->before.control, sizeof(w->after.control))
				|| !cluster_control_native_file_current_v2(&w->borrow)
				|| !control_recovery_create_local_v2(c))
				break;
			valid = true;
		} while (0);
	done:;
	}
	PG_FINALLY();
	{
		if (w != NULL) {
			if (w->borrow.private_self && !cluster_control_native_file_release_v2(&w->borrow)) {
				cluster_control_relmap_recovery_create_fail_v2(c);
				ereport(PANIC, (errmsg("could not return original confirmed relmap file borrow")));
			}
			pfree(w);
		}
		if (!valid)
			cluster_control_relmap_recovery_create_fail_v2(c);
	}
	PG_END_TRY();
	return valid;
}
bool
cluster_control_relmap_recovery_create_confirmed_barrier_current_v2(
	ClusterControlRelmapRecoveryCreateV2 *c, uint64 episode_id, const ClusterRecoveryCheckpointFileV2 *receipts,
	uint64 count)
{
	struct {
		ClusterControlNativeFileBorrowV2 borrow;
		ClusterControlNativeTableInfoV2 before, after;
		ClusterControlRelmapReferenceV2 reference;
		ClusterControlRelmapSelectionV2 *selection;
	} *volatile w = NULL;
	volatile bool valid = false;
	if (c == NULL)
		return false;
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			const ClusterRecoveryRegistryV2 *registry;
			ClusterControlFileKeyV2 key = {0};
			if (!control_relmap_create_locks_v4() || !c->attempted || !c->confirmed
				|| !episode_id || c->barrier_episode_id != episode_id
				|| !c->available || !control_recovery_create_actor_v2(c, false)
				|| !c->current_check(c) || bytes_are_zero(c->batch_uuid, 16))
				break;
			w = palloc0(sizeof(*w));
			if (cluster_control_root_relmap_selection_read_locked_v4(&c->control.config,
					CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &w->selection) != 0) break;
			s = w->selection;
			registry = control_file_registry_v4(&s->work);
			if (!registry || count != 2 || !receipts
				|| !control_relmap_distinct_v4(s, receipts, 2 * sizeof(*receipts))
				|| history_ranges_overlap(c, sizeof(*c), receipts, 2 * sizeof(*receipts))
				|| !cold_relmap_output_distinct(c->typed, receipts, 2 * sizeof(*receipts))
				|| !cluster_control_native_files_output_distinct_v2(receipts, 2 * sizeof(*receipts)))
				break;
			for (unsigned i = 0; i < 2; i++) {
				const ClusterRecoveryCheckpointFileV2 *r = &receipts[i];
				Size bytes;
				if (!r->source_count || r->source_count != registry->coverage.source_count
					|| r->source_count > s->budget / sizeof(*r->sources))
					goto done;
				bytes = r->source_count * sizeof(*r->sources);
				if (!control_relmap_distinct_v4(s, r->sources, bytes)
					|| history_ranges_overlap(c, sizeof(*c), r->sources, bytes)
					|| history_ranges_overlap(receipts, 2 * sizeof(*receipts), r->sources, bytes)
					|| !cold_relmap_output_distinct(c->typed, r->sources, bytes)
					|| !cluster_control_native_files_output_distinct_v2(r->sources, bytes))
					goto done;
			}
			if (!control_recovery_create_binding_v2(s, c, receipts))
				break;
			if (!cluster_control_root_relmap_selection_reference_v4(s, &w->reference)
				|| !cluster_control_native_files_info_v2(&w->before)
				|| w->before.mode != CLUSTER_NATIVE_FILES_MANAGED_V2
				|| !w->before.table_generation
				|| w->before.startup_generation != c->startup_generation
				|| memcmp(&w->before.control, &w->reference, sizeof(w->reference)))
				break;
			key.kind = c->expected.kind;
			key.origin = c->expected.origin;
			key.database_oid = c->expected.database_oid;
			key.tablespace_oid = c->expected.tablespace_oid;
			key.object_id = c->expected.object_id;
			if (!cluster_control_native_file_acquire_v2(&key, &w->borrow)
				|| !control_registry_identity_v4(&w->borrow.expected, &c->expected)
				|| w->borrow.table_generation != w->before.table_generation
				|| w->borrow.startup_generation != w->before.startup_generation
				|| !cluster_control_native_file_current_v2(&w->borrow)
				|| !c->current_check(c)
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| !c->current_check(c)
				|| !control_recovery_create_binding_v2(s, c, receipts)
				|| !cluster_control_native_files_info_v2(&w->after)
				|| w->after.mode != w->before.mode
				|| w->after.table_generation != w->before.table_generation
				|| w->after.startup_generation != w->before.startup_generation
				|| memcmp(&w->after.control, &w->before.control, sizeof(w->after.control))
				|| !cluster_control_native_file_current_v2(&w->borrow)
				|| !control_recovery_create_actor_v2(c, false))
				break;
			valid = true;
		} while (0);
	done:;
	}
	PG_FINALLY();
	{
		if (w != NULL) {
			if (w->borrow.private_self && !cluster_control_native_file_release_v2(&w->borrow)) {
				cluster_control_relmap_recovery_create_fail_v2(c);
				ereport(PANIC, (errmsg("could not return original confirmed relmap file borrow")));
			}
			cluster_control_root_relmap_selection_destroy_v4(&w->selection);
			pfree(w);
		}
		if (!valid)
			cluster_control_relmap_recovery_create_fail_v2(c);
	}
	PG_END_TRY();
	return valid;
}
bool
cluster_control_relmap_recovery_create_output_distinct_v2(
	const ClusterControlRelmapRecoveryCreateV2 *c, const void *out, Size length)
{
	return c != NULL && out != NULL && length != 0
		&& !history_ranges_overlap(c, sizeof(*c), out, length)
		&& (c->delta == NULL || !history_ranges_overlap(c->delta, c->delta->bytes, out, length))
		&& (c->selection == NULL
			|| cluster_control_root_relmap_selection_output_distinct_v4(c->selection, out, length));
}
bool
cluster_control_relmap_recovery_create_root_delta_v2(
	const ClusterControlRelmapRecoveryCreateV2 *c, const ClusterColdTypedV1 *typed,
	const ClusterRecoveryFencePlan *fence, uint64 episode_id,
	const ClusterControlRootReadToken *before, ClusterControlRootReadToken *out)
{
	const ControlRecoveryCreateDeltaV2 *d;
	uint16 thread;
	if (!c || c->self != (uintptr_t)c || c->pid != MyProcPid || c->failed
		|| !episode_id || c->barrier_episode_id != episode_id || c->typed != typed
		|| c->fence != fence || !(d = c->delta) || (!d->active && !d->complete)
		|| !before || !out || !cluster_control_relmap_recovery_create_output_distinct_v2(
			c, out, sizeof(*out))
		|| history_ranges_overlap(before, sizeof(*before), out, sizeof(*out))
		|| !(thread = before->origin_thread_id) || thread > CLUSTER_CONTROL_ROOT_RECORD_COUNT
		|| !d->present[thread - 1]
		|| memcmp(before, &d->root_before[thread - 1], sizeof(*before))
		|| (d->active && (MyBackendType != B_STARTUP
			|| !cluster_cf_held_is_clusterwide(ExclusiveLock)
			|| c->epoch != cluster_epoch_get_current()
			|| c->startup_generation != cluster_qvotec_get_self_incarnation()
			|| c->cf_sequence != cluster_cf_attempt_sequence())))
		return false;
	*out = d->primary_read_back ? d->root_after[thread - 1] : d->root_before[thread - 1];
	return true;
}
bool
cluster_control_relmap_recovery_create_root_delta_confirmed_v2(
	const ClusterControlRelmapRecoveryCreateV2 *c, const ClusterColdTypedV1 *typed,
	const ClusterRecoveryFencePlan *fence, uint64 episode_id)
{
	/* Observation only. In particular do not call the carrier's current or
	 * held callbacks: H invokes this from its original current proof. */
	return c && c->self == (uintptr_t)c && c->pid == MyProcPid && !c->failed
		&& episode_id && c->barrier_episode_id == episode_id && c->typed == typed
		&& c->fence == fence && c->attempted && c->confirmed && c->available
		&& c->delta && c->delta->complete && !c->delta->active;
}
bool
cluster_control_relmap_recovery_create_confirmed_root_delta_v2(
	const ClusterControlRelmapRecoveryCreateV2 *c, const ClusterColdTypedV1 *typed,
	const ClusterRecoveryFencePlan *fence, uint64 episode_id,
	const ClusterControlRootReadToken *before, ClusterControlRootReadToken *out)
{
	return cluster_control_relmap_recovery_create_root_delta_confirmed_v2(
			c, typed, fence, episode_id)
		&& cluster_control_relmap_recovery_create_root_delta_v2(
			c, typed, fence, episode_id, before, out);
}
bool
cluster_control_relmap_recovery_create_control_delta_v2(
	const ClusterControlRelmapRecoveryCreateV2 *c, const ClusterColdTypedV1 *typed,
	const ClusterRecoveryFencePlan *fence, uint64 episode_id,
	const ClusterRecoveryFileIdentityV2 *expected_identity, const uint8 batch[16],
	const ClusterControlRelmapReferenceV2 *before,
	const ClusterControlNativeTableInfoV2 *table_before,
	ClusterControlRelmapReferenceV2 *after, ClusterControlNativeTableInfoV2 *table_after)
{
	const ControlRecoveryCreateDeltaV2 *d;
	ClusterControlNativeTableInfoV2 expected, actual;
	if (!c || c->self != (uintptr_t)c || c->pid != MyProcPid || c->failed
		|| !episode_id || c->barrier_episode_id != episode_id || c->typed != typed
		|| c->fence != fence || !c->confirmed || !(d = c->delta) || !d->complete
		|| !expected_identity || !batch
		|| !control_registry_identity_v4(expected_identity, &c->expected)
		|| memcmp(batch, c->batch_uuid, 16)
		|| !before || !table_before || !after || !table_after
		|| !cluster_control_relmap_recovery_create_output_distinct_v2(c, after, sizeof(*after))
		|| !cluster_control_relmap_recovery_create_output_distinct_v2(
			c, table_after, sizeof(*table_after))
		|| history_ranges_overlap(after, sizeof(*after), table_after, sizeof(*table_after))
		|| history_ranges_overlap(before, sizeof(*before), after, sizeof(*after))
		|| history_ranges_overlap(before, sizeof(*before), table_after, sizeof(*table_after))
		|| history_ranges_overlap(table_before, sizeof(*table_before), after, sizeof(*after))
		|| history_ranges_overlap(table_before, sizeof(*table_before), table_after, sizeof(*table_after))
		|| memcmp(before, &d->before, sizeof(*before)))
		return false;
	expected = d->table_before;
	actual = *table_before;
	expected.borrowed = actual.borrowed = 0;
	if (memcmp(&expected, &actual, sizeof(actual))) return false;
	*after = d->after;
	*table_after = d->table_after;
	return true;
}
void
cluster_control_relmap_recovery_create_destroy_v2(ClusterControlRelmapRecoveryCreateV2 **p)
{
	ClusterControlRelmapRecoveryCreateV2 *c;
	if (p == NULL || (c = *p) == NULL || c->self != (uintptr_t)c || c->pid != MyProcPid)
		return;
	if (!c->confirmed)
		cluster_control_relmap_recovery_create_fail_v2(c);
	*p = NULL;
	cluster_control_root_relmap_selection_destroy_v4(&c->selection);
	if (c->delta) pfree(c->delta);
	c->self = 0;
	pfree(c);
}
static ClusterControlNativeResultV2
control_recovery_create_begin_v2(
	uint64 episode_id, ControlRecoveryCreateCheckV2 held_check,
	ControlRecoveryCreateCheckV2 current_check,
	ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence, uint32 participant,
	const ClusterWalSourceRef *source, XLogRecPtr read, XLogRecPtr end,
	const ClusterRecoveryFileIdentityV2 *expected, const uint8 batch[16],
	ClusterControlRelmapRecoveryCreateV2 **out)
{
	ClusterControlRelmapRecoveryCreateV2 *c;
	ClusterControlRelmapFormatV2 format;
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint8 encoded[128];
	if (!typed || !source || !expected || !batch || !out
		|| !cluster_control_native_files_output_distinct_v2(out, sizeof(*out))
		|| !cold_relmap_output_distinct(typed, out, sizeof(*out))
		|| history_ranges_overlap(source, sizeof(*source), out, sizeof(*out))
		|| history_ranges_overlap(expected, sizeof(*expected), out, sizeof(*out))
		|| history_ranges_overlap(batch, 16, out, sizeof(*out)) || *out
		|| MyBackendType != B_STARTUP || !RecoveryInProgress() || !control_relmap_create_locks_v4()
		|| bytes_are_zero(batch, 16)
		|| !cluster_recovery_file_identity_encode_v2(expected, encoded, sizeof(encoded))
		|| expected->kind != CLUSTER_RECOVERY_FILE_RELMAP_V2 || !OidIsValid(expected->database_oid)
		|| !OidIsValid(expected->tablespace_oid) || expected->tablespace_oid == GLOBALTABLESPACE_OID
		|| expected->object_id || expected->origin != source->claim.identity.origin_node_id
		|| expected->system_identifier != source->claim.identity.system_identifier
		|| expected->database_incarnation != source->claim.database_incarnation
		|| expected->creation_generation != source->claim.identity.origin_owner_incarnation
		|| memcmp(expected->storage_uuid, source->claim.identity.storage_uuid, 16))
		return result;
	c = palloc0(sizeof(*c));
	c->typed = typed;
	c->barrier_episode_id = episode_id;
	c->held_check = held_check;
	c->current_check = current_check;
	c->fence = fence;
	c->participant = participant;
	c->source = *source;
	c->expected = *expected;
	memcpy(c->batch_uuid, batch, 16);
	c->read = read;
	c->end = end;
	c->cf_sequence = cluster_cf_attempt_sequence();
	c->epoch = cluster_epoch_get_current();
	c->startup_generation = cluster_qvotec_get_self_incarnation();
	c->pid = MyProcPid;
	c->self = (uintptr_t)c;
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s;
			if (!c->epoch || !c->startup_generation || !control_recovery_create_local_v2(c)
				|| !c->current_check(c)
				|| cluster_control_root_relmap_format_locked_v2(
					   CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &format)
					   != 0
				|| format.root_version != 4
				|| cluster_control_root_relmap_selection_read_locked_v4(
					   &format.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &c->selection)
					   != 0)
				break;
			s = c->selection;
			if (!control_relmap_distinct_v4(s, out, sizeof(*out))
				|| !cluster_control_root_relmap_selection_reference_v4(s, &c->control))
				break;
			c->available = false;
			if (!control_recovery_create_binding_v2(s, c, NULL)) {
				c->available = true;
				if (!control_recovery_create_binding_v2(s, c, NULL))
					break;
			}
			if (control_registry_batch_owner_v4(s, c->epoch, c->startup_generation, false, c) != 0
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| !control_recovery_create_local_v2(c) || *out)
				break;
			result = CLUSTER_NATIVE_FILES_OK_V2;
			*out = c;
		} while (0);
	}
	PG_FINALLY();
	{
		if (result != CLUSTER_NATIVE_FILES_OK_V2)
			cluster_control_relmap_recovery_create_destroy_v2(&c);
	}
	PG_END_TRY();
	return result;
}
ClusterControlNativeResultV2
cluster_control_relmap_recovery_create_begin_locked_v2(
	ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence, uint32 participant,
	const ClusterWalSourceRef *source, XLogRecPtr read, XLogRecPtr end,
	const ClusterRecoveryFileIdentityV2 *expected, const uint8 batch[16],
	ClusterControlRelmapRecoveryCreateV2 **out)
{
	return control_recovery_create_begin_v2(0, control_recovery_create_serial_held_v2,
		control_recovery_create_serial_current_v2, typed, fence, participant,
		source, read, end, expected, batch, out);
}
ClusterControlNativeResultV2
cluster_control_relmap_recovery_create_begin_barrier_locked_v2(
	ClusterColdTypedV1 *typed, ClusterRecoveryFencePlan *fence, uint64 episode_id,
	uint32 participant, const ClusterWalSourceRef *source, XLogRecPtr read, XLogRecPtr end,
	const ClusterRecoveryFileIdentityV2 *expected, const uint8 batch[16],
	ClusterControlRelmapRecoveryCreateV2 **out)
{
	if (!episode_id) return CLUSTER_NATIVE_FILES_REFUSED_V2;
	return control_recovery_create_begin_v2(episode_id, control_recovery_create_barrier_held_v2,
		control_recovery_create_barrier_current_v2, typed, fence, participant,
		source, read, end, expected, batch, out);
}
ClusterControlNativeResultV2
cluster_control_relmap_recovery_create_confirm_locked_v2(
	ClusterControlRelmapRecoveryCreateV2 *c, const ClusterRecoveryCheckpointFileV2 *receipts,
	uint64 count)
{
	ControlRegistryBatchWorkV4 *volatile preview = NULL;
	ClusterControlRegistryBatchV4 change = { 0 };
	ClusterControlNativeTableInfoV2 info;
	volatile ClusterControlNativeResultV2 result = CLUSTER_NATIVE_FILES_REFUSED_V2;
	uint8 ref[128];
	if (c == NULL || c->self != (uintptr_t)c || c->pid != MyProcPid || c->attempted)
		return result;
	c->attempted = true;
	PG_TRY();
	{
		do {
			ClusterControlRelmapSelectionV2 *s = c->selection;
			if (!control_relmap_create_locks_v4() || !control_recovery_create_local_v2(c)
				|| count != 2 || !receipts
				|| !control_relmap_distinct_v4(s, receipts, 2 * sizeof(*receipts))
				|| history_ranges_overlap(c, sizeof(*c), receipts, 2 * sizeof(*receipts))
				|| !cold_relmap_output_distinct(c->typed, receipts, 2 * sizeof(*receipts)))
				break;
			for (unsigned i = 0; i < 2; i++) {
				const ClusterRecoveryCheckpointFileV2 *r = &receipts[i];
				if (!control_registry_identity_v4(&r->identity, &c->expected) || r->copy_index != i
					|| r->copy_count != 2 || r->synced_bytes != 2304 || r->first_page
					|| r->page_count != 1
					|| r->source_count != control_file_registry_v4(&s->work)->coverage.source_count
					|| r->source_count > s->budget / sizeof(*r->sources)
					|| !control_relmap_distinct_v4(s, r->sources,
												   r->source_count * sizeof(*r->sources))
					|| !cold_relmap_output_distinct(c->typed, r->sources,
													r->source_count * sizeof(*r->sources))
					|| history_ranges_overlap(c, sizeof(*c), r->sources,
											  r->source_count * sizeof(*r->sources)))
					goto done;
			}
			if (memcmp(receipts[0].image_digest, receipts[1].image_digest, 32)
				|| !control_recovery_create_binding_v2(s, c, c->available ? receipts : NULL)
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_batch_owner_v4(s, c->epoch, c->startup_generation, false, c)
					   != 0)
				break;
			if (c->barrier_episode_id) {
				ControlRecoveryCreateDeltaV2 *d;
				Size intervals = receipts[0].source_count + receipts[1].source_count;
				Size bytes;
				if (c->delta || intervals >
						(s->budget - Min(s->budget, sizeof(*d))) / sizeof(*d->sources))
					break;
				bytes = sizeof(*d) + intervals * sizeof(*d->sources);
				if (bytes > s->budget) break;
				d = palloc0(bytes);
				d->bytes = bytes;
				c->delta = d;
				d->before = d->after = c->control;
				if (!cluster_control_native_files_info_v2(&d->table_before)
					|| memcmp(&d->table_before.control, &c->control, sizeof(c->control))) break;
				d->table_after = d->table_before;
				for (unsigned i = 0; i < CLUSTER_CONTROL_ROOT_RECORD_COUNT; ++i) {
					d->present[i] = s->work.root.present[i];
					if (d->present[i]) {
						make_read_token(&s->work.root, i + 1, CONTROL_ROOT_SOURCE_PRIMARY,
							&d->root_before[i]);
						d->root_after[i] = d->root_before[i];
					}
				}
				intervals = 0;
				for (unsigned i = 0; i < 2; ++i) {
					d->files[i] = receipts[i];
					d->files[i].sources = d->sources + intervals;
					memcpy(d->sources + intervals, receipts[i].sources,
						receipts[i].source_count * sizeof(*d->sources));
					intervals += receipts[i].source_count;
				}
				d->active = true;
			}
			if (c->available) {
				result = CLUSTER_NATIVE_FILES_OK_V2;
				break;
			}
			if (!cluster_control_native_files_info_v2(&info) || info.borrowed)
				break;
			change.operation = CLUSTER_CONTROL_REGISTRY_COMPLETE_V4;
			memcpy(change.batch_uuid, c->batch_uuid, 16);
			change.receipts = receipts;
			change.receipt_count = count;
			preview = palloc0(sizeof(*preview));
			if (!control_registry_batch_build_v4(s, &change, preview, c->epoch, c))
				break;
			control_clog_preview_free_v4(preview);
			preview = NULL;
			result = CLUSTER_NATIVE_FILES_REGISTRATION_DEBT_V2;
			if (control_registry_batch_locked_v4(s, &change, ref, c) != 0)
				break;
			cluster_control_root_relmap_selection_destroy_v4(&c->selection);
			if (cluster_control_root_relmap_selection_read_locked_v4(
					&c->control.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2, &c->selection)
				!= 0)
				break;
			s = c->selection;
			c->available = true;
			if (!control_recovery_create_binding_v2(s, c, receipts)
				|| cluster_control_root_relmap_selection_recheck_locked_v4(s) != 0
				|| control_registry_batch_owner_v4(s, c->epoch, c->startup_generation, false, c)
					   != 0
				|| cluster_control_native_files_publish_locked_v2(
					   &c->control.config, CLUSTER_NATIVE_FILES_REGISTRY_BUDGET_V2,
					   c->startup_generation)
					   != 0
				|| !control_recovery_create_local_v2(c))
				break;
			if (c->delta && (!cluster_control_root_relmap_selection_reference_v4(
					c->selection, &c->delta->after)
				|| !cluster_control_native_files_info_v2(&c->delta->table_after)
				|| memcmp(&c->delta->after, &c->delta->table_after.control,
					sizeof(c->delta->after))))
				break;
			result = CLUSTER_NATIVE_FILES_OK_V2;
		} while (0);
	done:;
	}
	PG_FINALLY();
	{
		if (preview)
			control_clog_preview_free_v4(preview);
		if (result != CLUSTER_NATIVE_FILES_OK_V2)
			cluster_control_relmap_recovery_create_fail_v2(c);
		else {
			c->confirmed = true;
			if (c->delta) c->delta->complete = true;
		}
		if (c->delta) c->delta->active = false;
	}
	PG_END_TRY();
	return result;
}

#include "cluster_control_debt_v2.inc"

static bool
recovered_debt_checkpointer_current(void)
{
	return MyBackendType == B_CHECKPOINTER && cluster_node_id == 0 && !CritSectionCount
		&& cluster_cf_held_is_clusterwide(ExclusiveLock);
}

static bool
control_recovered_committed_inventory_v4(const ControlFileSelectionWorkV4 *w,
	Size budget, ClusterRecoveryRegistryDecodedV3 **inventory)
{
#ifndef WIN32
	if (recovered_debt_checkpointer_current() || serving_debt_observer_current(&w->root))
		return control_debt_store_read_selected_mode_v4(w->directory, w->pair, sizeof(w->pair),
			w->expected.identity.storage_uuid, w->expected.identity.system_identifier,
			budget, NULL, inventory, cluster_node_id == 0 ? ExclusiveLock : ShareLock);
#endif
	return false;
}

#ifndef WIN32
/* An orphan successor from an interrupted stage may already have its final
 * name. Sync it only after verifying every byte, without rewriting it. */
static bool
recovered_open_stage_debt_file(int global, int dir, const char *name, uint8 *bytes,
							   Size n, uint8 *scratch)
{
	const int flags = O_RDWR | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY;
	int fd;
	bool ok;

	fd = openat(dir, name, flags | O_CREAT | O_EXCL, 0600);
	if (fd >= 0)
		ok = debt_store_file_current(dir, name, fd, 0) && debt_store_io(fd, bytes, n, true);
	else {
		if (errno != EEXIST)
			return false;
		fd = openat(dir, name, flags);
		if (fd < 0)
			return false;
		ok = debt_store_file_current(dir, name, fd, n) && debt_store_io(fd, scratch, n, false)
			&& !memcmp(bytes, scratch, n);
	}
	ok = ok && debt_store_file_current(dir, name, fd, n)
		&& CONTROL_DEBT_STORE_SYNC(fd) == 0 && debt_store_directory_current(global, dir)
		&& CONTROL_DEBT_STORE_SYNC(dir) == 0 && CONTROL_DEBT_STORE_SYNC(global) == 0;
	if (close(fd))
		ok = false;
	return ok;
}
#endif

/* Reconstruct the exact successor from the independently selected, fully read
 * COMMITTED predecessor. Only the outer sequence and header CRC change.
 * A readback compares every registry byte, including the historical batches,
 * embedded inventory and page references. */
static bool
recovered_open_debt_registry(ClusterControlRelmapSelectionV2 *s, const uint8 predecessor[128],
							 const uint8 expected[128], uint8 staged[128])
{
#ifndef WIN32
	const Size gen = CLUSTER_RECOVERY_DEBT_REGISTRY_CONTROL_GENERATION_OFFSET_V1;
	const Size crc = CLUSTER_RECOVERY_DEBT_REGISTRY_HEADER_CRC32C_OFFSET_V1;
	const int global = s->work.directory;
	ControlDebtWireImageV1 *old = NULL;
	uint64 sequence = debt_get(predecessor, 16, 8);
	uint64 length = debt_get(predecessor, 24, 8);
	uint8 reference[128], *successor = NULL;
	char name[96];
	int dir = -1;
	bool ok = false;

	if (!s->work.committed_debt || !control_relmap_live_v4(s)
		|| !(recovered_debt_checkpointer_current() || (!staged && serving_debt_observer_current(&s->work.root)))
		|| !enableFsync
		|| sequence >= UINT64_MAX - 1 || length >= s->budget
		|| !control_debt_store_load_state_v1(global, predecessor, s->budget - length, &old, DEBT_READ_COMMITTED_V1))
		return false;
	successor = malloc(old->registry_bytes);
	if (!successor)
		goto done;
	memcpy(successor, old->registry, old->registry_bytes);
	debt_put(successor, gen, sequence + 1, 8);
	debt_put(successor, crc, debt_header_crc(successor, CLUSTER_RECOVERY_DEBT_REGISTRY_BYTES_V1, crc), 4);
	if (memcmp(successor, old->registry, gen)
		|| memcmp(successor + gen + 8, old->registry + gen + 8, crc - gen - 8)
		|| memcmp(successor + crc + 4, old->registry + crc + 4, old->registry_bytes - crc - 4))
		goto done;
	debt_root_reference(successor, old->registry_bytes, reference);
	if (expected && memcmp(reference, expected, sizeof(reference)))
		goto done;
	dir = openat(global, "pgrac_recovery_registry", O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
	debt_store_name(reference + CLUSTER_RECOVERY_DEBT_ROOT_REF_REGISTRY_SHA256_OFFSET_V1, true, name);
	if (dir < 0 || !debt_store_directory_current(global, dir)
		|| !control_relmap_live_v4(s)
		|| !(recovered_debt_checkpointer_current() || (!staged && serving_debt_observer_current(&s->work.root))))
		goto done;
	ok = (!staged || recovered_open_stage_debt_file(global, dir, name, successor,
													old->registry_bytes, old->registry))
		&& debt_store_object(dir, name, successor, old->registry_bytes, old->registry, false, true)
		&& debt_store_directory_current(global, dir);
done:
	if (dir >= 0 && close(dir))
		ok = false;
	free(successor);
	control_debt_wire_destroy_v1(&old);
	ok = ok && control_relmap_live_v4(s)
		&& (recovered_debt_checkpointer_current() || (!staged && serving_debt_observer_current(&s->work.root)));
	if (ok && staged)
		memcpy(staged, reference, sizeof(reference));
	return ok;
#else
	return false;
#endif
}

#include "cluster_control_debt_transition_v2.inc"
#include "cluster_control_debt_publish_v2.inc"

bool
cluster_control_debt_publish_selected_v2(ClusterControlDebtTransitionV2 *transition,
	int directory, Size budget)
{
	ClusterControlDebtTransitionViewV2 view;

	return cluster_control_root_debt_transition_get_v2(transition, &view)
		&& control_debt_selection_directory_v2(view.selection, directory)
		&& control_debt_publish_bound_v2(transition, directory, view.selection->path, budget);
}


bool
cluster_control_debt_read_selected_v2(const ClusterRecoveryDebtProjectionV2 *accepted,
	int directory, const uint8 uuid[16], uint64 system, uint8 pair[133120],
	ControlRootImage *image, ClusterControlRootFileToken *token)
{
#ifndef WIN32
	ControlDebtWireImageV1 *debt = NULL;
	const ClusterControlRelmapReferenceV2 *ref = &accepted->table_after.control;
	bool valid = cluster_control_root_registry_capture_v4(directory, uuid, system, pair, image)
		&& debt_sha_matches(pair, 133120, ref->root_pair_sha256)
		&& !memcmp(pair + 512, ref->registry_reference, sizeof(ref->registry_reference))
		&& cluster_control_root_registry_file_token_v4(pair, CLUSTER_RECOVERY_CONTROL_ROOT_FILE_BYTES,
			uuid, system, token)
		&& !memcmp(token, &accepted->after, sizeof(*token))
		&& control_debt_store_load_selected_v4(directory, pair, 133120, uuid, system,
			accepted->read_budget, &debt);
	control_debt_wire_destroy_v1(&debt);
	return valid;
#else
	return false;
#endif
}

/* Revalidate the already accepted scope against the complete protective
 * registry. Cold/online startup selection and its admission rules stay with
 * their original reader. A second physical cut can never be substituted. */
ClusterControlRootResult
cluster_control_debt_read_inputs_locked_v2(const ClusterRecoveryDebtProjectionV2 *accepted,
	const uint8 uuid[16], uint64 system, ControlRootImage *root, ControlFileData *common,
	ClusterControlRootFileToken *token)
{
#ifndef WIN32
	ControlFileSelectionWorkV4 *w;
	ClusterControlRootFileToken actual;
	const ClusterControlRelmapReferenceV2 *ref;
	uint64 sequence = cluster_cf_attempt_sequence();
	char path[MAXPGPATH];
	volatile bool valid = false;
	int n;

	if (!accepted || !root || !common || !token || !uuid || !system || !sequence
		|| CritSectionCount || LWLockHeldByMe(ControlFileLock) || LWLockHeldByMe(RelationMappingLock)
		|| (!cluster_cf_held_is_clusterwide(ShareLock) && !cluster_cf_held_is_clusterwide(ExclusiveLock)))
		return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
	ref = &accepted->table_after.control;
	n = snprintf(path, sizeof(path), "%s/global", cluster_shared_data_dir);
	if (n <= 0 || n >= sizeof(path) || system != ref->config.identity.system_identifier
		|| memcmp(uuid, ref->config.identity.storage_uuid, 16)
		|| storage_contract_check(uuid, false) != CLUSTER_CONTROL_ROOT_OK_PRIMARY
		|| cluster_cf_contract_load(DataDir) != CLUSTER_CF_CONTRACT_CROSSNODE_VERIFIED)
		return CLUSTER_CONTROL_ROOT_STALE_TOKEN;
	w = palloc0(sizeof(*w));
	w->directory = -1;
	PG_TRY();
	{
		w->directory = OpenTransientFile(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
		valid = w->directory >= 0
			&& cluster_control_debt_read_selected_v2(accepted, w->directory, uuid, system,
				w->pair, &w->root, &actual)
			&& control_file_dependencies_v4(&ref->config, w) == CLUSTER_CONTROL_ROOT_OK_PRIMARY
			&& cluster_control_root_registry_capture_v4(w->directory, uuid, system, w->recheck, &w->root)
			&& !memcmp(w->recheck, w->pair, sizeof(w->pair))
			&& control_debt_directory_matches_v2(path, w->directory, w->directory);
	}
	PG_CATCH();
	{
		if (w->directory >= 0) CloseTransientFile(w->directory);
		pfree(w);
		PG_RE_THROW();
	}
	PG_END_TRY();
	if (w->directory >= 0 && CloseTransientFile(w->directory)) valid = false;
	valid = valid && cluster_cf_attempt_sequence() == sequence
		&& (cluster_cf_held_is_clusterwide(ShareLock) || cluster_cf_held_is_clusterwide(ExclusiveLock));
	if (valid) {
		w->root.header.header_crc32c = actual.header_crc32c;
		*root = w->root;
		*common = w->common;
		*token = actual;
	}
	pfree(w);
	return valid ? CLUSTER_CONTROL_ROOT_OK_PRIMARY : CLUSTER_CONTROL_ROOT_STALE_TOKEN;
#else
	return CLUSTER_CONTROL_ROOT_INVALID_ARGUMENT;
#endif
}


#endif /* USE_PGRAC_CLUSTER */

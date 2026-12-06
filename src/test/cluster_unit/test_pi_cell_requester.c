/*-------------------------------------------------------------------------
 *
 * test_pi_cell_requester.c
 *	  Test past-image acquisition by the requester.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_requester.c
 *
 * NOTES
 *	  Use the ordinary buffer manager entry for every resident cut. S with
 *	  a holder image and S with a disk grant use distinct authenticated
 *	  inputs.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "catalog/storage_xlog.h"

#include "cluster/cluster_pcm_lock.h"

static ResourceXApplyResult preserve_result;
static unsigned preserve_calls;
static uint32 pi_after_seal;
static void sample_seal(const struct ClusterPcmOwnSnapshot *base);
static ResourceXApplyResult
observe_preserve(const struct ClusterPcmOwnSnapshot *base, const char *bytes, bool standard,
				 const ClusterPageWalBindingV1 *binding, struct ClusterWriterFailure *cause,
				 struct ResourceXAcquireRoundWait *wait)
{
	preserve_calls++;
	preserve_result = cluster_pcm_lock_resource_x_resident_image_preserved_evidence(
		base, bytes, standard, binding, cause, wait);
	if (preserve_result == RESOURCE_X_APPLY_APPLIED)
		sample_seal(base);
	return preserve_result;
}
#define cluster_pcm_lock_resource_x_resident_image_preserved_evidence observe_preserve
#include "test_cluster_native_resident_x_fixture.inc"
#define NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#include "test_cluster_native_resident_lock_fixture.inc"
#undef NATIVE_RESIDENT_LOCK_REUSE_FIXTURE
#undef cluster_pcm_lock_resource_x_resident_image_preserved_evidence
#include "test_pi_cell_states.h"

static enum PiCell cell;
enum RequesterKind { READ_DISK, WRITE_REMOTE, READ_REMOTE };
static enum RequesterKind requester;

static ClusterPcmOwnSnapshot
sample_base(void)
{
	ClusterPcmOwnSnapshot base;
	uint32 hdr = stage_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &base);
	UnlockBufHdr(&request_buf, hdr);
	return base;
}

static const ClusterPcmResourceXMasterState *
find_seal(const ClusterPcmOwnSnapshot *base)
{
	const unsigned char *mem = (const unsigned char *)fake_pcm_header.data;
	const ClusterPcmResourceXMasterState *found = NULL;
	for (Size off = 0; off + sizeof(*found) <= fake_pcm_header_requested_size;
		 off += MAXIMUM_ALIGNOF) {
		const ClusterPcmResourceXMasterState *s = (const void *)(mem + off);
		if (memcmp(&s->pi_carrier.completed, base, sizeof(*base)) != 0)
			continue;
		if (s->holder_image.valid != RESOURCE_X_HOLDER_LOCAL_PI || s->pi_carrier.pi_refs != 1)
			continue;
		UT_ASSERT(found == NULL);
		found = s;
	}
	return found;
}

static void
sample_seal(const ClusterPcmOwnSnapshot *base)
{
	const ClusterPcmResourceXMasterState *s = find_seal(base);
	if (s != NULL)
		pi_after_seal = s->pi_carrier.pi_refs;
}

static bool
install_binding(const ClusterPageWalBindingV1 *wal)
{
	ClusterPageWalInstallV1 install = { 0 };
	LWLock *content = BufferDescriptorGetContentLock(&request_buf);
	bool ok;
	LWLockAcquire(content, LW_EXCLUSIVE);
	ok = cluster_page_wal_prepare_install_v1(1, wal, disk_shared.data, &install);
	if (ok) {
		ok = cluster_page_wal_publish_install_v1(1, &install);
		cluster_page_wal_release_install_v1(&install);
	}
	LWLockRelease(content);
	return ok;
}

static void
request_cell(void)
{
	ClusterPageWalBindingV1 wal = local_pi_setup(make_tag(850));
	ClusterPageWalBindingV1 original_wal;
	ClusterPcmOwnSnapshot old;
	ClusterPcmLocalPiSnapshotV1 local, after;
	PcmAuthoritySnapshot dir = { 0 }, final_dir = { 0 };
	const ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXPiCarrier saved = { 0 };
	ClusterPcmResourceXHolderImage image = { 0 };
	PGAlignedBlock input;
	ClusterPcmXWriterLedgerEntry *writer = NULL;
	bool used;

	if (requester == WRITE_REMOTE)
		rx_writer_start(2, 4);
	else
		rl_start(2, requester == READ_REMOTE ? 2 : 0);
	if (cell == PI_SPACE_NO_WAL) {
		request_buf.tag.forkNum = SPACE_FORKNUM;
		request_buf.tag.blockNum = 0;
		request_prepared.common.logical_assertion.resource = request_base.tag = request_buf.tag;
	}
	pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	old = sample_base();
	wal.identity.locator = BufTagGetRelFileLocator(&old.tag);
	wal.identity.forknum = old.tag.forkNum;
	wal.identity.blockno = old.tag.blockNum;
	wal.source.claim.identity.origin_node_id = cluster_node_id;
	wal.source.claim.identity.origin_thread_id = cluster_node_id + 1;
	wal.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	memcpy(wal.version.segment_incarnation, inc_786, sizeof(inc_786));
	wal.version.mutation_token = old_786;
	local_pi_writer = wal.source;
	local_pi_writer_ready = true;
	memset(disk_shared.data, 0, BLCKSZ);
	PageHeader h = (PageHeader)disk_shared.data;
	h->pd_lower = SizeOfPageHeaderData;
	h->pd_upper = h->pd_special = BLCKSZ;
	h->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	h->pd_block_scn = old_786;
	PageSetLSNPreserveOrigin(disk_shared.data, wal.record_end);
	UT_ASSERT(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	ClusterSpaceIdentity id = { 0 };
	id.key.system_identifier = wal.identity.system_identifier;
	id.key.database_incarnation = wal.source.claim.database_incarnation;
	memcpy(id.key.storage_uuid, wal.identity.storage_uuid, 16);
	id.key.locator = wal.identity.locator;
	memcpy(id.incarnation, inc_786, 16);
	id.sequence = id.operation = 1;
	id.state = CLUSTER_SPACE_IDENTITY_LIVE;
	if (cell == PI_SPACE_NO_WAL) {
		wal.rmid = RM_SMGR_ID;
		wal.info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
		UT_ASSERT(cluster_space_identity_page_encode(&id, old_786, disk_shared.data, BLCKSZ));
		PageSetLSNPreserveOrigin(disk_shared.data, wal.record_end);
		UT_ASSERT(PageSetLSNOrigin(disk_shared.data, cluster_node_id));
	}
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(old.tag, &wal, &wal));
	if (cell != PI_EMPTY) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
						 &old, disk_shared.data, false, &wal),
					 RESOURCE_X_APPLY_APPLIED);
		state = find_seal(&old);
		UT_ASSERT(state != NULL);
		if (!state)
			return;
		saved = state->pi_carrier;
		image = state->holder_image;
		if (cell != PI_REPLAY) {
			/* Another ownership cycle completed, the original seal stayed. */
			uint64 token, gen = cluster_pcm_own_gen_get(0);
			uint32 hdr = stage_header_lock(&request_buf);
			UT_ASSERT_EQ(
				cluster_pcm_own_reservation_begin_exact(0, gen, PCM_OWN_FLAG_GRANT_PENDING, &token),
				CLUSTER_PCM_OWN_OK);
			UT_ASSERT_EQ(
				cluster_pcm_own_reservation_abort_exact(0, gen, token, PCM_OWN_FLAG_GRANT_PENDING),
				CLUSTER_PCM_OWN_OK);
			UT_ASSERT(cluster_pcm_own_gen_bump_checked(0, &gen));
			UnlockBufHdr(&request_buf, hdr);
		}
	}
	original_wal = wal;
	pi_cell_change(cell, &wal, disk_shared.data);
	if (cell == PI_LSN_ORIGIN) {
		/* This fixture changes the authenticated record source as well as the header. */
		UT_ASSERT_EQ(original_wal.version.mutation_token, wal.version.mutation_token);
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&original_wal, &wal));
	}
	if (cell != PI_SPACE_NO_WAL)
		UT_ASSERT(install_binding(&wal));
	if (ut_current_failed)
		return;
	UT_ASSERT(cluster_space_identity_page_encode(&id, 1, disk_identity.data, BLCKSZ));
	((PageHeader)disk_identity.data)->pd_checksum = pg_checksum_page(disk_identity.data, 0);
	disk_has_identity = true;
	/* The authorized incoming page strictly follows either resident version. */
	((PageHeader)disk_bytes.data)->pd_block_scn = new_786 + 1;
	((PageHeader)disk_bytes.data)->pd_checksum
		= pg_checksum_page(disk_bytes.data, old.tag.blockNum);
	if (cell == PI_SPACE_NO_WAL) {
		UT_ASSERT(cluster_space_identity_page_encode(&id, new_786 + 1, disk_bytes.data, BLCKSZ));
		PageSetLSNPreserveOrigin(disk_bytes.data, wal.record_end);
		UT_ASSERT(PageSetLSNOrigin(disk_bytes.data, cluster_node_id));
		((PageHeader)disk_bytes.data)->pd_checksum = pg_checksum_page(disk_bytes.data, 0);
		memcpy(disk_identity.data, disk_bytes.data, BLCKSZ);
	}
	disk_store();
	memcpy(input.data, disk_shared.data, BLCKSZ);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(old.tag, &local));
	uint32 bits = pi_cell_directory_bits(&old.tag);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(old.tag, &dir));
	preserve_calls = 0;
	cluster_trace_tx_identity = true;
	if (requester == WRITE_REMOTE) {
		writer = rx_prepare(NULL);
		used = writer != NULL;
		if (used) {
			LWLockAcquire(writer->content_lock, LW_EXCLUSIVE);
			used = cluster_bufmgr_pcm_x_writer_activate(writer, true);
			UT_ASSERT(used);
			UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
			UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
			cluster_bufmgr_pcm_x_writer_mark_releasing(writer);
			LWLockRelease(writer->content_lock);
			cluster_bufmgr_pcm_x_writer_release(writer);
		}
	} else {
		used = rl_run(NULL);
		if (used) {
			UT_ASSERT(
				LWLockHeldByMeInMode(BufferDescriptorGetContentLock(&request_buf), LW_SHARED));
			UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
			UT_ASSERT(memcmp(disk_shared.data, disk_bytes.data, BLCKSZ) == 0);
			LWLockRelease(BufferDescriptorGetContentLock(&request_buf));
		}
	}
	printf("# mode=%d used=%d result=%d preserve_calls=%u requests=%u commits=%u\n", requester,
		   (int)used, preserve_result, preserve_calls, ordinary_sends, complete_commits);
	UT_ASSERT(preserve_calls > 0);
	if (pi_refusal(cell) || cell == PI_LSN_ORIGIN) {
		UT_ASSERT(!used);
		UT_ASSERT_EQ(bits, pi_cell_directory_bits(&old.tag));
		UT_ASSERT_EQ(preserve_result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(ordinary_sends, 0);
		UT_ASSERT_EQ(complete_commits, 0);
		UT_ASSERT(memcmp(input.data, disk_shared.data, BLCKSZ) == 0);
		UT_ASSERT(state && memcmp(&image, &state->holder_image, sizeof(image)) == 0);
		UT_ASSERT(state && memcmp(&saved, &state->pi_carrier, sizeof(saved)) == 0);
		UT_ASSERT(cluster_pcm_lock_authority_snapshot(old.tag, &final_dir));
		UT_ASSERT(memcmp(&dir, &final_dir, sizeof(dir)) == 0);
	} else {
		UT_ASSERT(used);
		UT_ASSERT_EQ(preserve_result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ordinary_sends, 1);
		UT_ASSERT_EQ(pi_after_seal, 1);
		if (requester == WRITE_REMOTE)
			UT_ASSERT(cluster_bufmgr_pcm_x_writer_find(&request_buf) == NULL && wc_failures == 0);
		else
			UT_ASSERT_EQ(complete_commits, 1);
		if (state) {
			UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
			UT_ASSERT_EQ(state->pi_carrier.pi_revision, saved.pi_revision + (cell == PI_NEWER));
			UT_ASSERT(memcmp(&saved.first, &state->pi_carrier.first, sizeof(saved.first)) == 0);
		}
	}
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(old.tag, &after));
	UT_ASSERT(memcmp(&local, &after, sizeof(local)) == 0);
	complete_idle();
}

int
main(int argc, char **argv)
{
	int index = argc == 3 ? pi_cell_index(argv[2]) : -1;
	if (index < 0 || index == PI_TRANSPORT)
		return 2;
	if (strcmp(argv[1], "read") == 0)
		requester = READ_DISK;
	else if (strcmp(argv[1], "x") == 0)
		requester = WRITE_REMOTE;
	else if (strcmp(argv[1], "remote-s") == 0)
		requester = READ_REMOTE;
	else
		return 2;
	cell = index;
	UT_PLAN(1);
	UT_RUN(request_cell);
	UT_DONE();
	return ut_failed_count != 0;
}

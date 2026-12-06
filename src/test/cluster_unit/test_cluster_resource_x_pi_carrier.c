/*-------------------------------------------------------------------------
 * test_cluster_resource_x_pi_carrier.c
 *    Actual source transport and independent local-PI responsibility owners.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_resource_x_pi_carrier.c
 * NOTES
 *    Native page completion and typed DATA proof are explicit provider seams.
 *    These component tests do not qualify ordinary native callers.
 *-------------------------------------------------------------------------
 */
#include "test_cluster_resource_x_clean_fixture.inc"
#include "catalog/storage_xlog.h"
#include "cluster/cluster_wait_probe.h"

typedef struct PiFixture {
	CleanFixture source;
	ClusterPageWalBindingV1 first, last;
	ClusterPcmLocalPiSnapshotV1 local;
} PiFixture;

static void (*pi_seed_page)(Page page, ClusterPageWalBindingV1 *binding);
static bool pi_capacity_claim(ResourceXSourceDrainWork *work);
static void (*pi_before_remote_forward)(const ResourceXDecodedFrame *forward);

static bool
pi_start_target_service_connection(PiFixture *f, bool publish, int32 master, PcmState mode,
								   PcmState target, uint64 service_r4, uint32 forward_connection)
{
	CleanFixture *s = &f->source;
	ResourceXDecodedFrame grant;
	ClusterPageWalBindingV1 seed = local_pi_setup(make_tag(850));

	memset(f, 0, sizeof(*f));
	if (!publish_start(mode == PCM_STATE_X ? 1 : 2, target, &s->m))
		return false;
	/* The directory's original PI bit is retained before A is sealed. */
	publish_apply(&s->m);
	grant = publish_decode(s->m.state->grant_intent.payload, false);
	s->block = publish_decode(s->m.state->block_intents[0].payload, true);
	if (master != 0) {
		uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
		uint16 length;
		ResourceXWireReject reject;
		/* Authenticated remote-master frames are the explicit fixture input.
		 * This holder has no local master head to manufacture a successor. */
		s->block.body.acquire_decision.master_node = master;
		s->block.common.master_session_incarnation = 777;
		s->block.common.sender_connection_generation = forward_connection;
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &s->block, bytes,
												 sizeof(bytes), &length, &reject));
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length,
												 &s->block, &reject));
		grant = s->block;
		grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
		grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
		grant.common.action_node = 1;
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
												 sizeof(bytes), &length, &reject));
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length,
												 &grant, &reject));
		acquire_reset();
		fake_gcs_master_node = master;
		if (pi_before_remote_forward != NULL)
			pi_before_remote_forward(&s->block);
	}
	f->last = seed;
	f->last.source.claim.identity.origin_owner_incarnation = cluster_qvotec_get_self_incarnation();
	f->last.record_end = 144;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_heap_successor) {
		memcpy(f->last.version.segment_incarnation, heap_segment, sizeof(heap_segment));
		f->last.version.mutation_token = 701685;
	}
#endif
	f->first = f->last;
	f->first.record_start = 80;
	f->first.record_end = 90;
	f->first.version.mutation_token = 70;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_space) {
		f->first.rmid = f->last.rmid = RM_SMGR_ID;
		f->first.info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
		f->last.info
			= (coverage_space_block == 1 ? XLOG_SMGR_SPACE_RESERVATION : XLOG_SMGR_SPACE_IDENTITY)
			  | XLR_SPECIAL_REL_UPDATE;
	}
#endif
	cluster_enabled = cluster_shared_config = true;
	cluster_page_wal_shmem_init();
	local_pi_writer = f->last.source;
	local_pi_writer_ready = true;
	s->prepared.tag = s->block.common.logical_assertion.resource;
	s->prepared.generation = 901;
	s->prepared.reservation_token = 77;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_heap_successor) {
		s->prepared.generation = 3;
		s->prepared.reservation_token = 7;
	}
#endif
	s->prepared.flags = PCM_OWN_FLAG_REVOKING;
	s->prepared.pcm_state = mode;
	s->prepared.buffer_type = mode == PCM_STATE_X ? BUF_TYPE_XCUR : BUF_TYPE_SCUR;
	s->prepared.semantic_buf_state = BM_VALID | BM_TAG_VALID;
	s->finished = s->prepared;
	s->finished.flags = 0;
	if (target == PCM_STATE_X) {
		s->finished.generation++;
		s->finished.pcm_state = PCM_STATE_N;
		s->finished.buffer_type = BUF_TYPE_PI;
		s->finished.flags = PCM_OWN_FLAG_REVOKING;
	} else if (mode == PCM_STATE_X) {
		s->finished.generation++;
		s->finished.pcm_state = PCM_STATE_S;
		s->finished.buffer_type = BUF_TYPE_SCUR;
	}
	((PageHeader)s->page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)s->page.data)->pd_upper = BLCKSZ;
	((PageHeader)s->page.data)->pd_special = BLCKSZ;
	((PageHeader)s->page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageXLogRecPtrSet(((PageHeader)s->page.data)->pd_lsn, UINT64_C(144));
	UT_ASSERT(PageSetLSNOrigin(s->page.data, 0));
	((PageHeader)s->page.data)->pd_block_scn = 80;
#ifdef PGRAC_TEST_REAL_SOURCE_COVERAGE
	if (coverage_space)
		coverage_space_page(&f->last, 17, s->page.data);
#endif
	if (pi_seed_page)
		pi_seed_page(s->page.data, &f->last);
	if (!cluster_pcm_local_pi_record_first_v1(s->block.common.logical_assertion.resource, &f->first,
											  &f->last)
		|| !cluster_pcm_local_pi_snapshot_v1(s->block.common.logical_assertion.resource,
											 &f->local)) {
		UT_ASSERT(false);
		return false;
	}
	/* A nonzero service identity uses the real original LMS work producer;
	 * native publication and later settlement remain the same fixture. */
	if (service_r4 != 0)
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
				&s->block, master, 7, &s->prepared, s->page.data, &f->last, 83, 61, service_r4, 61),
			RESOURCE_X_APPLY_APPLIED);
	else
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
						 &s->block, master, 7, &s->prepared, s->page.data, &f->last, 83, 61),
					 RESOURCE_X_APPLY_APPLIED);
	if (publish)
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &s->block, master, 7, &s->prepared, &s->finished),
					 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&s->block.common.logical_assertion,
																 &s->ack),
				 RESOURCE_X_APPLY_APPLIED);
	if (master != 0) {
		uint8 bytes[RESOURCE_X_SOURCE_WITNESS_V4_BYTES];
		uint16 length;
		ResourceXWireReject reject;
		unsigned matches = 0;
		unsigned char *memory = (unsigned char *)fake_pcm_header.data;
		Size offset = offsetof(ClusterPcmResourceXMasterState, holder_status)
					  + offsetof(ClusterPcmResourceXHolderStatus, payload);
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCKED_TO_N, &s->ack, bytes,
												 sizeof(bytes), &length, &reject));
		for (Size n = offset; n - offset + sizeof(*s->m.state) <= fake_pcm_header_requested_size;
			 n += 8) {
			ClusterPcmResourceXMasterState *candidate
				= (ClusterPcmResourceXMasterState *)(memory + n - offset);
			if (memcmp(memory + n, bytes, length) == 0
				&& candidate->holder_status.valid == RESOURCE_X_HOLDER_PAIR_PUBLISHED
				&& candidate->holder_status.payload_bytes == length
				&& candidate->binding_generation
					   == ((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])
							  ->binding_generation) {
				matches++;
				s->m.state = candidate;
			}
		}
		UT_ASSERT_EQ(matches, 1);
		if (matches != 1)
			return false;
	}
	/* target-X requester completion has a different producer, outside this fixture. */
	if (target == PCM_STATE_X)
		return true;
	s->done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	s->done.has_acquire_decision = true;
	s->done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	s->done.common = grant.common;
	s->done.common.action_node = 1;
	s->done.common.outcome = RESOURCE_X_OUTCOME_OK;
	s->done.common.sender_connection_generation = 71;
	s->done.body.acquire_completion.decision = grant.body.acquire_decision;
	s->done.body.acquire_completion.native_generation
		= grant.body.acquire_decision.episode.base_generation + 1;
	s->done.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	s->done.body.acquire_completion.page_lsn = 144;
	s->done.body.acquire_completion.page_scn
		= s->ack.body.acquire_witness.original_proof.page_scn_lsn;
	s->done.body.acquire_completion.page_crc32c
		= s->ack.body.acquire_witness.original_proof.page_checksum;
	UT_ASSERT(source_done_encode(&s->done));
	if (publish) {
		clean_send(&s->m.state->holder_status_intent.slot);
		clean_send(&s->m.state->holder_image_intent);
		if (master == 0) {
			if (!source_done_keep(&s->m, &s->done))
				return false;
			UT_ASSERT_EQ(source_apply(&s->ack, 0), RESOURCE_X_APPLY_APPLIED);
			source_done_callback(&s->m, true);
		}
	}
	return true;
}

static bool
pi_start_target_service(PiFixture *f, bool publish, int32 master, PcmState mode, PcmState target,
						uint64 service_r4)
{
	return pi_start_target_service_connection(f, publish, master, mode, target, service_r4,
											  PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION);
}

static bool
pi_start_target(PiFixture *f, bool publish, int32 master, PcmState mode, PcmState target)
{
	return pi_start_target_service(f, publish, master, mode, target, 0);
}

static bool
pi_start_mode(PiFixture *f, bool publish, int32 master, PcmState mode)
{
	return pi_start_target(f, publish, master, mode, PCM_STATE_S);
}

static bool
pi_start_master(PiFixture *f, bool publish, int32 master)
{
	return pi_start_mode(f, publish, master, PCM_STATE_S);
}

static bool
pi_start(PiFixture *f, bool publish)
{
	return pi_start_master(f, publish, 0);
}

static ResourceXDecodedFrame
pi_request(PiFixture *f)
{
	ResourceXDecodedFrame request = f->source.done;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.common.action_node = 0;
	UT_ASSERT(clean_encode(&request));
	return request;
}

static bool
pi_retire(PiFixture *f, bool structural)
{
	pi_receipt_valid = true;
	pi_storage_receipt_valid = false;
	memset(&pi_receipt_cut, 0, sizeof(pi_receipt_cut));
	pi_ack_cut = pi_receipt_cut;
	pi_ack_available = 1;
	pi_ack_imported = 0;
	structural_ack_valid = true;
	return structural ? cluster_pcm_local_pi_retire_structural_v2(
							&f->local, (const void *)&structural_receipt_fixture,
							(const void *)&structural_ack_fixture)
					  : cluster_pcm_local_pi_retire_v1(&f->local, (const void *)&pi_receipt_fixture,
													   NULL, NULL, 0, pi_acks[0]);
}

static void
pi_end(void)
{
	cluster_shared_config = false;
	local_pi_writer_ready = false;
	local_pi_covered = false;
	local_pi_coverage_filter = NULL;
	structural_ack_valid = false;
}

/* The seal is immutable. Only native begin/abort may advance this test
 * descriptor's token between the observed base and the next preflight. */
static void
pi_abort_unissued(ClusterPcmOwnSnapshot *base, int attempts)
{
	ClusterPcmOwnEntry slot = { 0 };
	ClusterPcmOwnEntry *saved = ClusterPcmOwnArray;
	uint64 token;

	pg_atomic_init_u64(&slot.generation, base->generation);
	pg_atomic_init_u64(&slot.reservation_token, base->reservation_token);
	pg_atomic_init_u64(&slot.writer_activation_token, 0);
	pg_atomic_init_u64(&slot.delivery_attempt, 0);
	pg_atomic_init_u32(&slot.flags, 0);
	ClusterPcmOwnArray = &slot;
	for (int i = 0; i < attempts; i++) {
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, base->generation,
															 PCM_OWN_FLAG_GRANT_PENDING, &token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, base->generation, token,
															 PCM_OWN_FLAG_GRANT_PENDING),
					 CLUSTER_PCM_OWN_OK);
	}
	base->reservation_token = pg_atomic_read_u64(&slot.reservation_token);
	UT_ASSERT_EQ(pg_atomic_read_u32(&slot.flags), 0);
	ClusterPcmOwnArray = saved;
}

UT_TEST(test_pi_master_arms_settlement_without_retiring_pi)
{
	PiFixture f;
	ResourceXDecodedFrame request = { 0 };
	if (!pi_start(&f, true))
		return;
	UT_ASSERT(clean_arm(&f.source, &request));
	UT_ASSERT_EQ(request.body.acquire_completion.decision.pi_holders_bitmap, 1);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	pi_end();
}

UT_TEST(test_pi_transport_settlement_keeps_original_body_and_wal_scope)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmLocalPiSnapshotV1 after;
	if (!pi_start(&f, true))
		return;
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request.common.logical_assertion.resource, &after));
	UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
	UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.kind,
				 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	pi_end();
}

UT_TEST(test_pi_retirement_after_transport_releases_body_with_ack_still_owned)
{
	for (int structural = 0; structural < 2; structural++) {
		PiFixture f;
		ResourceXDecodedFrame request;
		if (!pi_start(&f, true))
			return;
		request = pi_request(&f);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		local_pi_covered = false;
		UT_ASSERT(!pi_retire(&f, structural));
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, structural));
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
		UT_ASSERT_EQ(f.source.m.state->holder_status.valid, 0);
		UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.kind,
					 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		clean_send(&f.source.m.state->holder_status_intent.slot);
		pi_end();
	}
}

UT_TEST(test_pi_retirement_before_transport_keeps_original_sends_and_body)
{
	for (int structural = 0; structural < 2; structural++) {
		PiFixture f;
		ResourceXDecodedFrame request;
		if (!pi_start(&f, true))
			return;
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, structural));
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		request = pi_request(&f);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
		pi_end();
	}
}

UT_TEST(test_pi_wrong_latest_binding_cannot_publish_a_carrier)
{
	PiFixture f;
	ClusterPageWalBindingV1 newer;
	if (!pi_start(&f, false))
		return;
	newer = f.last;
	newer.version.mutation_token++;
	newer.record_start = 160;
	newer.record_end = 200;
	UT_ASSERT(
		cluster_pcm_local_pi_record_v1(f.source.block.common.logical_assertion.resource, &newer));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT_EQ(f.source.m.state->holder_image_intent.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	pi_end();
}

UT_TEST(test_pi_complete_chain_keeps_original_pi_bitmap_and_consumes_requester)
{
	PiFixture f;
	ResourceXDecodedFrame request, ack, consumed;
	ResourceXMasterSnapshot out;
	if (!pi_start(&f, true))
		return;
	if (!clean_arm(&f.source, &request))
		return;
	clean_send(&f.source.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(pg_atomic_read_u32(
					 &((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->pi_holders_bitmap),
				 1);
	UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 3);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	consumed
		= clean_decode(f.source.m.state->grant_intent.payload, RESOURCE_X_WIRE_INSTALL_SETTLEMENT);
	UT_ASSERT_EQ(consumed.common.outcome, RESOURCE_X_OUTCOME_DUPLICATE);
	clean_send(&f.source.m.state->grant_intent.slot);
	UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 0);
	/* The holder has acted on DATA; the master has not consumed its
	 * physical ACK. A historical bitmap alone cannot block checkpoint. */
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(
					 &((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->pi_holders_bitmap),
				 1);
	UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	pi_end();
}

static uint64 pi_old_revision;
static unsigned pi_coverage_calls;
static bool
pi_only_new_scope(const ClusterPcmLocalPiSnapshotV1 *scope)
{
	pi_coverage_calls++;
	return scope->revision != pi_old_revision;
}

UT_TEST(test_pi_data_and_structural_proof_must_cover_both_scopes)
{
	for (int structural = 0; structural < 2; structural++) {
		PiFixture f;
		ClusterPcmResourceXMasterState before;
		ClusterPcmLocalPiSnapshotV1 after;
		ClusterPageWalBindingV1 newer;
		if (!pi_start(&f, true))
			return;
		pi_old_revision = f.local.revision;
		newer = f.last;
		newer.version.mutation_token++;
		newer.record_start = 160;
		newer.record_end = 200;
		UT_ASSERT(cluster_pcm_local_pi_record_v1(f.source.block.common.logical_assertion.resource,
												 &newer));
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &f.local));
		before = *f.source.m.state;
		pi_coverage_calls = 0;
		local_pi_coverage_filter = pi_only_new_scope;
		local_pi_covered = true;
		UT_ASSERT(!pi_retire(&f, structural));
		UT_ASSERT_EQ(pi_coverage_calls, 2);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
		UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
		local_pi_coverage_filter = NULL;
		UT_ASSERT(pi_retire(&f, structural));
		pi_end();
	}
}

UT_TEST(test_pi_transport_replay_cannot_release_a_carrier_or_republish_old_a)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXPiCarrier carrier;
	if (!pi_start(&f, true))
		return;
	request = pi_request(&f);
	carrier = f.source.m.state->pi_carrier;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	carrier.transport_refs = 0;
	UT_ASSERT(memcmp(&carrier, &f.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT(memcmp(&carrier, &f.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&carrier, &f.source.m.state->pi_carrier, sizeof(carrier)) == 0);
	pi_end();
}

UT_TEST(test_pi_membership_freeze_keeps_independent_carrier)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ResourceXReconfigToken token;
	ResourceXReconfigBatch batch;
	ResourceXReconfigResult result = RESOURCE_X_RECONFIG_MORE;
	ClusterPcmResourceXPiCarrier before;
	if (!pi_start(&f, true))
		return;
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	before = f.source.m.state->pi_carrier;
	UT_ASSERT(cluster_resource_x_reconfig_freeze(17, 18, &token));
	for (int scan = 0;
		 scan < 8 && (result == RESOURCE_X_RECONFIG_MORE || result == RESOURCE_X_RECONFIG_RETRY);
		 scan++)
		result = cluster_resource_x_reconfig_sweep(&token, 4, &batch);
	UT_ASSERT_EQ(result, RESOURCE_X_RECONFIG_ORPHAN);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	pi_end();
}

UT_TEST(test_pi_malformed_carrier_is_invalid_in_original_stop_census)
{
	PiFixture f;
	PcmGrdProtocolDebtStats debt;
	if (!pi_start(&f, true))
		return;
	f.source.m.state->pi_carrier.reserved[0] = 1;
	cluster_pcm_grd_protocol_debt_snapshot(&debt);
	UT_ASSERT(debt.invalid_entry_count != 0);
	pi_end();
}

UT_TEST(test_pi_successor_requires_service_identity_for_quiet_pi)
{
	PiFixture f;
	ResourceXDecodedFrame request, block, retained;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ClusterPcmResourceXMasterState before, after;
	ClusterPcmOwnSnapshot next, finished;
	ResourceXSourceDrainWork work;
	if (!pi_start_master(&f, true, 2))
		return;
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	block = f.source.block;
	block.common.logical_assertion.requester_node = 3;
	block.common.assertion_sequence = 1;
	block.common.base_authority_generation = block.common.authority_generation++;
	block.body.acquire_decision.enqueue_order++;
	block.body.acquire_decision.source_service_generation++;
	block.body.acquire_decision.episode.requester_incarnation
		= block.body.acquire_decision.holders[3].boot_incarnation;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &block, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &block, &reject));
	before = *f.source.m.state;
	UT_ASSERT_EQ(before.pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(before.pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(before.holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &block, 2, 7, &f.source.prepared, f.source.page.data, &f.last, 83, 61),
				 RESOURCE_X_APPLY_INVALID);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	/* An authenticated FORWARD may park beside the quiet PI. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&block, 2, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	after = *f.source.m.state;
	UT_ASSERT_EQ(after.holder_coverage_forward.valid, RESOURCE_X_HOLDER_SOURCE_FORWARD);
	UT_ASSERT(cluster_resource_x_wire_decode(
		RESOURCE_X_MSG_BLOCK_TO_N, after.holder_coverage_forward.payload,
		after.holder_coverage_forward.payload_bytes, &retained, &reject));
	UT_ASSERT(memcmp(&retained, &block, sizeof(block)) == 0);
	memset(&after.holder_coverage_forward, 0, sizeof(after.holder_coverage_forward));
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
	if (!pi_capacity_claim(&work) && !pi_capacity_claim(&work)) {
		UT_ASSERT(false);
		pi_end();
		return;
	}
	next = f.source.prepared;
	next.generation += 2;
	next.reservation_token += 2;
	finished = next;
	finished.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &next, f.source.page.data, &f.last, 83, 61, false),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&block, 2, 7, &next, &finished),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.source.m.state->holder_status.authority_generation,
				 block.common.authority_generation);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT(memcmp(&f.source.m.state->pi_carrier.first, &before.pi_carrier.first,
					 sizeof(before.pi_carrier.first))
			  == 0);
	UT_ASSERT(memcmp(&f.source.m.state->pi_carrier.last, &before.pi_carrier.last,
					 sizeof(before.pi_carrier.last))
			  == 0);
	pi_end();
}

UT_TEST(test_pi_original_wal_floor_counts_both_owners_and_releases_exact_refs)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmLocalPiFloorV1 floor;
	static const ClusterPcmResourceXPiCarrier empty;
	ClusterPcmLocalPiSnapshotV1 after;
	if (!pi_start(&f, true))
		return;
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.first.source, &floor));
	UT_ASSERT_EQ(floor.floor, 80);
	UT_ASSERT_EQ(floor.bounded, 2);
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.first.source, &floor));
	UT_ASSERT_EQ(floor.floor, 80);
	UT_ASSERT_EQ(floor.bounded, 2);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT(cluster_pcm_local_pi_floor_v1(&f.first.source, &floor));
	UT_ASSERT_EQ(floor.floor, 0);
	UT_ASSERT_EQ(floor.bounded, 0);
	UT_ASSERT(memcmp(&empty, &f.source.m.state->pi_carrier, sizeof(empty)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
	UT_ASSERT_EQ(after.first.record_start, 0);
	UT_ASSERT_EQ(after.last.record_start, 0);
	pi_end();
}

UT_TEST(test_pi_quiet_and_no_image_cleanup_preserve_independent_wal_duty)
{
	for (int no_image = 0; no_image < 2; no_image++) {
		PiFixture f;
		ResourceXDecodedFrame request;
		ClusterPcmLocalPiSnapshotV1 after;
		if (!pi_start_master(&f, true, 2))
			return;
		request = pi_request(&f);
		request.common.outcome
			= no_image ? RESOURCE_X_OUTCOME_QUIET_NO_IMAGE : RESOURCE_X_OUTCOME_QUIET;
		request.body.acquire_completion.native_generation
			= request.body.acquire_completion.decision.episode.base_generation;
		if (no_image) {
			request.body.acquire_completion.page_lsn = request.body.acquire_completion.page_scn = 0;
			request.body.acquire_completion.page_crc32c = 0;
		}
		UT_ASSERT(clean_encode(&request));
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
		UT_ASSERT(memcmp(&after, &f.local, sizeof(after)) == 0);
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, false));
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
		clean_send(&f.source.m.state->holder_status_intent.slot);
		pi_end();
	}
}

static PiFixture *pi_racing_fixture;
static bool
pi_advance_during_proof(const ClusterPcmLocalPiSnapshotV1 *scope)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (++pi_coverage_calls == 2) {
		ClusterPageWalBindingV1 newer = pi_racing_fixture->last;
		newer.version.mutation_token++;
		newer.record_start = 160;
		newer.record_end = 200;
		UT_ASSERT(cluster_pcm_local_pi_record_v1(scope->resource, &newer));
	}
	return true;
}

UT_TEST(test_pi_proof_window_change_keeps_both_owned_responsibilities)
{
	for (int structural = 0; structural < 2; structural++) {
		PiFixture f;
		ClusterPcmResourceXMasterState before;
		ClusterPcmLocalPiSnapshotV1 after;
		if (!pi_start(&f, true))
			return;
		before = *f.source.m.state;
		pi_racing_fixture = &f;
		pi_coverage_calls = 0;
		local_pi_coverage_filter = pi_advance_during_proof;
		local_pi_covered = true;
		UT_ASSERT(!pi_retire(&f, structural));
		UT_ASSERT_EQ(pi_coverage_calls, 2);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
		UT_ASSERT(after.revision > f.local.revision);
		UT_ASSERT_EQ(after.last.version.mutation_token, f.last.version.mutation_token + 1);
		f.local = after;
		local_pi_coverage_filter = NULL;
		UT_ASSERT(pi_retire(&f, structural));
		pi_racing_fixture = NULL;
		pi_end();
	}
}

static bool
pi_resident_start(PiFixture *f, PcmState mode, ClusterPcmOwnSnapshot *base)
{
	ClusterPcmOwnSnapshot pending;
	int32 id = -1;

	if (!pi_start_target(f, true, 0, mode, PCM_STATE_X))
		return false;
	if (cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(&f->source.block, 0,
																			&id, &pending)
		!= RESOURCE_X_APPLY_APPLIED)
		return false;
	*base = pending;
	base->flags = 0;
	return cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f->source.block, 0, id,
																	  &pending, base)
		   == RESOURCE_X_APPLY_APPLIED;
}

UT_TEST(test_resident_PI_requires_independent_exact_body_without_retiring_owners)
{
	for (int x = 0; x < 2; x++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		ClusterPcmResourceXMasterState before;
		ClusterPcmLocalPiSnapshotV1 after;
		UT_ASSERT(pi_resident_start(&f, x ? PCM_STATE_X : PCM_STATE_S, &base));
		before = *f.source.m.state;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &after));
		UT_ASSERT(memcmp(&after, &f.local, sizeof(after)) == 0);
		pi_end();
	}
}

UT_TEST(test_resident_PI_rejects_uncovered_bytes_identity_and_malformed_carrier)
{
	for (int fault = 0; fault < 7; fault++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		ClusterPcmResourceXMasterState before;
		PGIOAlignedBlock page;
		UT_ASSERT(pi_resident_start(&f, PCM_STATE_X, &base));
		memcpy(page.data, f.source.page.data, BLCKSZ);
		if (fault == 0)
			page.data[BLCKSZ - 1] ^= 1;
		if (fault == 1)
			base.generation++;
		if (fault == 2)
			base.reservation_token--;
		if (fault == 3)
			base.tag.blockNum++;
		if (fault == 4)
			base.writer_activation_token = 1;
		if (fault == 5)
			f.source.m.state->pi_carrier.reserved[0] = 1;
		if (fault == 6) {
			ClusterPageWalBindingV1 newer = f.last;
			newer.record_start = newer.record_end;
			newer.record_end += 10;
			newer.version.mutation_token++;
			UT_ASSERT(cluster_pcm_local_pi_record_v1(base.tag, &newer));
		}
		before = *f.source.m.state;
		UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page.data)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		pi_end();
	}
}

UT_TEST(test_resident_PI_DATA_retirement_keeps_original_transport_and_allows_refill)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base, initial;
	ClusterPcmResourceXMasterState before;
	UT_ASSERT(pi_resident_start(&f, PCM_STATE_X, &base));
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	before = *f.source.m.state;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(before.pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(before.pi_carrier.pi_refs, 0);
	initial = (ClusterPcmOwnSnapshot){ .tag = base.tag,
									   .pcm_state = PCM_STATE_N,
									   .buffer_type = BUF_TYPE_CURRENT,
									   .semantic_buf_state = BM_TAG_VALID | BM_VALID };
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&initial, f.source.page.data),
		RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	base.semantic_buf_state = BM_VALID;
	UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data)
			  != RESOURCE_X_APPLY_APPLIED);
	pi_end();

	UT_ASSERT(pi_start_target(&f, true, 0, PCM_STATE_X, PCM_STATE_X));
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	base = f.source.m.state->pi_carrier.completed;
	UT_ASSERT_EQ(base.flags, PCM_OWN_FLAG_REVOKING);
	base.flags = 0;
	UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data)
			  != RESOURCE_X_APPLY_APPLIED);
	pi_end();
}


/* The old body and its completion ACK have separate bounded owners. */
static ResourceXDecodedFrame
pi_capacity_successor(PiFixture *f)
{
	ResourceXDecodedFrame block = f->source.block;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length = 0;
	ResourceXWireReject reject;
	block.common.assertion_sequence++;
	block.common.base_authority_generation = block.common.authority_generation++;
	block.body.acquire_decision.enqueue_order++;
	block.body.acquire_decision.source_service_generation++;
	block.body.acquire_decision.episode.reservation_token++;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &block, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &block, &reject));
	return block;
}
static void
pi_capacity_observe(PiFixture *f, const ResourceXDecodedFrame *block, ResourceXApplyResult direct,
					ResourceXApplyResult service, ResourceXApplyResult control)
{
	ClusterPcmResourceXMasterState before = *f->source.m.state;
	ClusterPcmLocalPiSnapshotV1 local, after;
	PGAlignedBlock page = f->source.page;
	int sleeps = fake_cv_sleep_count;
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f->local.resource, &local));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 block, 2, 7, &f->source.prepared, f->source.page.data, &f->last, 83, 61),
				 direct);
	UT_ASSERT(memcmp(&before, f->source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
			block, 2, 7, &f->source.prepared, f->source.page.data, &f->last, 83, 61, 83, 61),
		service);
	UT_ASSERT(memcmp(&before, f->source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(block, 2, 83, 61),
				 control);
	if (control == RESOURCE_X_APPLY_APPLIED) {
		ClusterPcmResourceXMasterState retained = *f->source.m.state;
		ResourceXDecodedFrame forward;
		ResourceXWireReject reject;
		UT_ASSERT_EQ(before.holder_coverage_forward.valid, 0);
		UT_ASSERT_EQ(retained.holder_coverage_forward.valid, RESOURCE_X_HOLDER_SOURCE_FORWARD);
		UT_ASSERT(cluster_resource_x_wire_decode(
			RESOURCE_X_MSG_BLOCK_TO_N, retained.holder_coverage_forward.payload,
			retained.holder_coverage_forward.payload_bytes, &forward, &reject));
		UT_ASSERT(memcmp(&forward, block, sizeof(forward)) == 0);
		retained.holder_coverage_forward = before.holder_coverage_forward;
		UT_ASSERT(memcmp(&before, &retained, sizeof(before)) == 0);
	} else {
		UT_ASSERT(memcmp(&before, f->source.m.state, sizeof(before)) == 0);
	}
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f->local.resource, &after));
	UT_ASSERT(memcmp(&local, &after, sizeof(local)) == 0);
	UT_ASSERT(memcmp(page.data, f->source.page.data, BLCKSZ) == 0);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps);
}
static bool
pi_capacity_claim(ResourceXSourceDrainWork *work)
{
	BackendType saved = MyBackendType;
	ResourceXIntentSlot slot;
	ResourceXAcquisitionRef delivery;
	uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint32 examined;
	bool found = false;
	MyBackendType = B_LMS;
	for (int n = 0; n < 256; n++) {
		ResourceXIntentProbeResult result = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &slot, payload, sizeof(payload), &examined, &delivery);
		UT_ASSERT(result != RESOURCE_X_INTENT_PROBE_CORRUPT);
		if (result == RESOURCE_X_INTENT_PROBE_SOURCE_DRAIN) {
			memcpy(work, payload, sizeof(*work));
			found = true;
			break;
		}
		if (result == RESOURCE_X_INTENT_PROBE_IDLE || result == RESOURCE_X_INTENT_PROBE_COMPLETE)
			break;
	}
	MyBackendType = saved;
	return found;
}
static void
pi_capacity_lifetimes(PcmState mode, bool data_first)
{
	PiFixture f;
	ResourceXDecodedFrame block, request;
	ResourceXIntentSlot staged;
	ClusterPcmOwnSnapshot next, finished;
	ResourceXSourceDrainWork work;
	int wakes;
	if (!pi_start_mode(&f, true, 2, mode)) {
		UT_ASSERT(false);
		return;
	}
	block = pi_capacity_successor(&f);
	request = pi_request(&f);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
	pi_capacity_observe(&f, &block, RESOURCE_X_APPLY_INVALID, RESOURCE_X_APPLY_LOCAL_WAIT,
						RESOURCE_X_APPLY_APPLIED);
	if (data_first) {
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, false));
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
		pi_capacity_observe(&f, &block, RESOURCE_X_APPLY_LOCAL_WAIT, RESOURCE_X_APPLY_LOCAL_WAIT,
							RESOURCE_X_APPLY_DUPLICATE);
	}
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	if (!data_first) {
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, false));
	}
	UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
	pi_capacity_observe(&f, &block, RESOURCE_X_APPLY_LOCAL_WAIT, RESOURCE_X_APPLY_LOCAL_WAIT,
						RESOURCE_X_APPLY_DUPLICATE);
	staged = clean_stage(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
	pi_capacity_observe(&f, &block, RESOURCE_X_APPLY_LOCAL_WAIT, RESOURCE_X_APPLY_LOCAL_WAIT,
						RESOURCE_X_APPLY_DUPLICATE);
	wakes = fake_cv_broadcast_count;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT(fake_cv_broadcast_count > wakes);
	UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	next = f.source.prepared;
	next.generation += 2;
	next.reservation_token += 2;
	if (!pi_capacity_claim(&work) && !pi_capacity_claim(&work)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_coverage_claim_exact(&work, &block, true, false),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &next, f.source.page.data, &f.last, 83, 61, false),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	finished = f.source.finished;
	finished.generation += 2;
	finished.reservation_token += 2;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&block, 2, 7, &next, &finished),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.source.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.source.m.state->holder_status.authority_generation,
				 block.common.authority_generation);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	printf(
		"# capacity mode=%d DATA-first=%d old-PI=0 old-transport=0 old-ACK=0 successor=published\n",
		mode, data_first);
	pi_end();
}
UT_TEST(test_pi_capacity_S_transport_and_ACK_wait_for_original_owners)
{
	pi_capacity_lifetimes(PCM_STATE_S, true);
	pi_capacity_lifetimes(PCM_STATE_S, false);
}
UT_TEST(test_pi_capacity_X_transport_and_ACK_wait_for_original_owners)
{
	pi_capacity_lifetimes(PCM_STATE_X, true);
	pi_capacity_lifetimes(PCM_STATE_X, false);
}


UT_TEST(test_pi_capacity_does_not_turn_invalid_ACK_or_old_A_into_wait)
{
	PiFixture f;
	ResourceXDecodedFrame block, request;
	ResourceXIntentSlot staged;
	ClusterPcmResourceXMasterState before;
	int wakes;
	if (!pi_start_mode(&f, true, 2, PCM_STATE_S)) {
		UT_ASSERT(false);
		return;
	}
	block = pi_capacity_successor(&f);
	request = pi_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	staged = clean_stage(&f.source.m.state->holder_status_intent.slot);
	before = *f.source.m.state;
	for (int cut = 0; cut < 5; cut++) {
		ResourceXApplyResult result;
		ClusterPcmResourceXMasterState changed;
		switch (cut) {
		case 0:
			f.source.m.state->holder_status_intent.payload[0] ^= 1;
			break;
		case 1:
			f.source.m.state->holder_status_intent.slot.state = RESOURCE_X_INTENT_SLOT_STAGED + 1;
			break;
		case 2:
			f.source.m.state->holder_status_intent.slot.authority_generation++;
			break;
		case 3:
			f.source.m.state->holder_status_intent.slot.body.owner_generation++;
			break;
		case 4:
			f.source.m.state->settlement_retry.pending = 1;
			break;
		}
		changed = *f.source.m.state;
		result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&block, 2, 83, 61);
		UT_ASSERT(result != RESOURCE_X_APPLY_LOCAL_WAIT && result != RESOURCE_X_APPLY_APPLIED
				  && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&changed, f.source.m.state, sizeof(changed)) == 0);
		result = cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
			&block, 2, 7, &f.source.prepared, f.source.page.data, &f.last, 83, 61, 83, 61);
		UT_ASSERT(result != RESOURCE_X_APPLY_LOCAL_WAIT && result != RESOURCE_X_APPLY_APPLIED
				  && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&changed, f.source.m.state, sizeof(changed)) == 0);
		*f.source.m.state = before;
	}
	pi_capacity_observe(&f, &f.source.block, RESOURCE_X_APPLY_STALE, RESOURCE_X_APPLY_STALE,
						RESOURCE_X_APPLY_STALE);
	wakes = fake_cv_broadcast_count;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT(fake_cv_broadcast_count > wakes);
	wakes = fake_cv_broadcast_count;
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			 ++fake_pcm_clock_us));
	UT_ASSERT_EQ(fake_cv_broadcast_count, wakes);
	pi_end();
}

/* This adapter enters the actual ordinary round owner. Native completion
 * and peer receipt remain explicit provider inputs, not a network run. */
static ResourceXBootstrapRoundAction
pi_resident_observe_domain(const ClusterPcmOwnSnapshot *base, int32 master, uint64 session,
						   ResourceXAcquireRoundWait *wait)
{
	ResourceXAssertion assertion;
	ResourceXDecodedAcquireIntent episode = { 0 };
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;
	UT_ASSERT(resource_x_assertion_init(&base->tag, cluster_node_id, &assertion));
	episode.requester_incarnation = cluster_qvotec_get_self_incarnation();
	episode.backend_generation = 44;
	episode.backend_id = 1;
	episode.buffer_id = 7;
	episode.base_generation = base->generation;
	episode.reservation_token = base->reservation_token + 1;
	episode.cluster_epoch = 17;
	episode.r4_generation = 83;
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	return cluster_pcm_lock_resource_x_acquire_round_step_observe_exact(
		&assertion, master, 17, session, 83, 51, 61, 1000, 900, 115, 50, base, &episode, &dispatch,
		&terminal, wait);
}
static ResourceXBootstrapRoundAction
pi_resident_round_domain(const ClusterPcmOwnSnapshot *base, int32 master, uint64 session)
{
	return pi_resident_observe_domain(base, master, session, NULL);
}
static ResourceXBootstrapRoundAction
pi_resident_round(const ClusterPcmOwnSnapshot *base)
{
	return pi_resident_round_domain(base, 2, 777);
}
static bool
pi_resident_remote(PiFixture *f, ClusterPcmOwnSnapshot *base)
{
	if (!pi_start_target_service_connection(f, true, 2, PCM_STATE_X, PCM_STATE_X, 0, 2))
		return false;
	*base = f->source.finished;
	base->flags = 0;
	return cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f->source.block, 2, 7,
																	  &f->source.finished, base)
		   == RESOURCE_X_APPLY_APPLIED;
}
static ResourceXDecodedFrame
pi_resident_settlement(PiFixture *f)
{
	ResourceXDecodedFrame grant = f->source.block, request = { 0 };
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = grant.common.logical_assertion.requester_node;
	grant.common.sender_connection_generation = 1; /* Original retained canonical grant. */
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
											 &reject));
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.has_acquire_decision = true;
	request.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	request.common = grant.common;
	request.common.action_node = cluster_node_id;
	request.common.outcome = RESOURCE_X_OUTCOME_OK;
	request.common.sender_connection_generation = 61;
	request.body.acquire_completion.decision = grant.body.acquire_decision;
	request.body.acquire_completion.native_generation
		= grant.body.acquire_decision.episode.base_generation + 1;
	request.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	request.body.acquire_completion.page_lsn = 144;
	request.body.acquire_completion.page_scn
		= f->source.ack.body.acquire_witness.original_proof.page_scn_lsn;
	request.body.acquire_completion.page_crc32c
		= f->source.ack.body.acquire_witness.original_proof.page_checksum;
	UT_ASSERT(clean_encode(&request));
	return request;
}
static bool
pi_resident_quiet(PiFixture *f, ClusterPcmOwnSnapshot *base, ResourceXIntentSlot *staged)
{
	ResourceXDecodedFrame request;
	if (!pi_resident_remote(f, base))
		return false;
	clean_send(&f->source.m.state->holder_status_intent.slot);
	clean_send(&f->source.m.state->holder_image_intent);
	request = pi_resident_settlement(f);
	if (clean_receive(&request) != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		return false;
	}
	*staged = clean_stage(&f->source.m.state->holder_status_intent.slot);
	return true;
}
static ResourceXIntentSlot pi_prior_staged;

static void
pi_prior_ack_at_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	struct StopPcmEntryLayout *entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	ResourceXIntentSlot wrong = pi_prior_staged;

	UT_ASSERT(cv == &entry->wait_cv);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT_EQ(timeout, -1);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	wrong.send_episode++;
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&wrong, true,
																			 ++fake_pcm_clock_us));
	UT_ASSERT_EQ(fake_cv_watch_broadcasts, 0);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&pi_prior_staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
}

UT_TEST(test_resident_PI_waits_before_request_until_real_transport_and_ACK_quiet)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedFrame request;
	ResourceXIntentSlot staged;
	ClusterPcmResourceXMasterState before;
	struct StopPcmEntryLayout *entry;
	ResourceXAcquireRoundWait prior;
	int sleeps;
	if (!pi_resident_remote(&f, &base)) {
		UT_ASSERT(false);
		return;
	}
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	before = *f.source.m.state;
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 0);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	request = pi_resident_settlement(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	staged = clean_stage(&f.source.m.state->holder_status_intent.slot);
	before = *f.source.m.state;
	UT_ASSERT_EQ(pi_resident_observe_domain(&base, 2, 777, &prior),
				 RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 0);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(prior.reason.id, 2320);
	UT_ASSERT_EQ(prior.sequence, 0);
	UT_ASSERT_EQ(prior.reason.owner_generation, staged.logical_generation);
	sleeps = fake_cv_sleep_count;
	pi_prior_staged = staged;
	fake_cv_sleep_hook = pi_prior_ack_at_sleep;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &prior, 0, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	before = *f.source.m.state;
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 1);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	pi_end();
}
UT_TEST(test_resident_PI_pre_request_scope_native_and_receipt_guards)
{
	for (int fault = 0; fault < 9; fault++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		ResourceXIntentSlot staged;
		ClusterPcmResourceXMasterState before;
		if (!pi_resident_quiet(&f, &base, &staged)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&staged, true, ++fake_pcm_clock_us));
		switch (fault) {
		case 0:
			base.generation++;
			break;
		case 1:
			base.reservation_token--;
			break;
		case 2: {
			ClusterPageWalBindingV1 later = f.last;
			later.record_start = later.record_end;
			later.record_end += 10;
			later.version.mutation_token++;
			UT_ASSERT(cluster_pcm_local_pi_record_v1(base.tag, &later));
			break;
		}
		case 3:
			f.source.m.state->pi_carrier.reserved[0] = 1;
			break;
		case 4:
			f.source.m.state->settlement_retry.retired_authority++;
			break;
		case 5:
			f.source.m.state->settlement_retry.retired_resource_binding++;
			break;
		case 6:
			f.source.m.state->settlement_retry.retired_master_session++;
			break;
		case 7:
			f.source.m.state->settlement_retry.payload[0] ^= 1;
			break;
		case 8:
			fake_gcs_master_node = 3;
			break;
		}
		before = *f.source.m.state;
		/* The independently retained latest WAL needs a new page sample.
		 * An impossible native tuple and corrupt receipts are terminal. */
		UT_ASSERT_EQ(pi_resident_round(&base), fault == 2 ? RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE
														  : RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
		if (fault == 2)
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
							 &base, f.source.page.data, true, &f.last),
						 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		UT_ASSERT_EQ(((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])
						 ->resource_x_bootstrap_round.highest_attempt_floor,
					 0);
		pi_end();
	}
}

UT_TEST(test_resident_PI_ACK_wait_keeps_exact_master_session)
{
	{
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		ResourceXIntentSlot staged;
		struct StopPcmEntryLayout *entry;
		ClusterPcmResourceXMasterState before;
		if (!pi_resident_quiet(&f, &base, &staged)) {
			UT_ASSERT(false);
			return;
		}
		entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
		{
			ResourceXAssertion assertion;
			ResourceXDecodedAcquireIntent episode = { 0 };
			ResourceXDecodedFrame dispatch;
			ResourceXAcquisitionRef terminal;
			UT_ASSERT(resource_x_assertion_init(&base.tag, cluster_node_id, &assertion));
			episode.requester_incarnation = cluster_qvotec_get_self_incarnation();
			episode.backend_generation = 44;
			episode.backend_id = 1;
			episode.buffer_id = 7;
			episode.base_generation = base.generation;
			episode.reservation_token = base.reservation_token + 1;
			episode.cluster_epoch = 17;
			episode.r4_generation = 83;
			episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
			before = *f.source.m.state;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_round_step_exact(
							 &assertion, 2, 17, 778, 83, 51, 61, 1000, 900, 115, 50, &base,
							 &episode, &dispatch, &terminal),
						 RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
			UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
			UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 0);
		}
		pi_end();
	}
}

UT_TEST(test_resident_PI_local_master_uses_retired_full_receipt_after_DONE)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedFrame done, request, ack;
	ResourceXMasterSnapshot out;
	ClusterPcmResourceXMasterState before;
	if (!pi_start_target(&f, true, 0, PCM_STATE_X, PCM_STATE_X)) {
		UT_ASSERT(false);
		return;
	}
	base = f.source.finished;
	base.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
					 &f.source.block, 0, 7, &f.source.finished, &base),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	done = pi_resident_settlement(&f);
	done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	done.common.action_node = done.common.logical_assertion.requester_node;
	done.common.sender_connection_generation = 71;
	UT_ASSERT(source_done_encode(&done));
	if (!source_done_keep(&f.source.m, &done)) {
		pi_end();
		return;
	}
	UT_ASSERT_EQ(source_apply(&f.source.ack, 0), RESOURCE_X_APPLY_APPLIED);
	source_done_callback(&f.source.m, true);
	if (!clean_arm(&f.source, &request)) {
		pi_end();
		return;
	}
	clean_send(&f.source.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->grant_intent.slot);
	{
		uint8 empty[sizeof(f.source.m.state->requests[1])] = { 0 };
		UT_ASSERT(memcmp(&f.source.m.state->requests[1], empty, sizeof(empty)) == 0);
	}
	UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	before = *f.source.m.state;
	UT_ASSERT_EQ(
		pi_resident_round_domain(&base, 0, f.source.block.common.master_session_incarnation),
		RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	pi_end();
}

/* Same-version capture must never open a PAGE plan in this fixture. */
void *
palloc(Size size)
{
	void *p = malloc(size);
	if (!p)
		abort();
	return p;
}
void
pfree(void *p)
{
	free(p);
}
bool
DataChecksumsEnabled(void)
{
	return false;
}
bool
rf_page_online_plan_holder_image_covers_v1(const RfPageOnlinePlanV1 *plan,
										   const ClusterPageWalBindingV1 *wal,
										   const char page[BLCKSZ],
										   const ClusterPageWalBindingV1 *first,
										   const ClusterPageWalBindingV1 *last, bool checksums,
										   const char **reason)
{
	UT_ASSERT(false);
	return false;
}

static bool
pi_next_request(PiFixture *f, int node, PcmState observed, PcmState target, uint64 generation,
				uint64 token)
{
	PublishFixture *m = &f->source.m;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 length;
	m->request = acquire_frame(node, RESOURCE_X_ACQUIRE_RESIDENT, observed, target);
	m->request.common.assertion_sequence = f->source.block.common.assertion_sequence + 1;
	m->request.body.acquire_intent.base_generation = generation;
	m->request.body.acquire_intent.reservation_token = token;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &m->request, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, bytes, length, &m->request,
										   &reject)
		|| !acquire_canonical_start(&m->request, &m->work))
		return false;
	m->plan = decision_plan_read(&m->work);
	publish_apply(m);
	return true;
}

static ResourceXDecodedFrame
pi_installed(const CleanFixture *s)
{
	ResourceXDecodedFrame grant = publish_decode(s->m.state->grant_intent.payload, false);
	ResourceXDecodedFrame done = { 0 };
	ResourceXDecodedAcquireCompletion *c = &done.body.acquire_completion;
	done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	done.has_acquire_decision = true;
	done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	done.common = grant.common;
	done.common.outcome = RESOURCE_X_OUTCOME_OK;
	done.common.sender_connection_generation = 71;
	c->decision = grant.body.acquire_decision;
	c->native_generation = c->decision.episode.base_generation + 1;
	c->decision_crc32c = grant.common.semantic_crc32c;
	c->page_lsn = 144;
	if (s->ack.body.acquire_witness.has_source_proof) {
		c->page_scn = s->ack.body.acquire_witness.original_proof.page_scn_lsn;
		c->page_crc32c = s->ack.body.acquire_witness.original_proof.page_checksum;
	} else {
		c->page_scn = ((const PageHeaderData *)s->page.data)->pd_block_scn;
		c->page_crc32c = cluster_gcs_block_compute_checksum(s->page.data);
	}
	UT_ASSERT(source_done_encode(&done));
	return done;
}

static void
pi_reacquired_holder(PiFixture *f, const ClusterPcmOwnSnapshot *quiet, PcmState reacquired)
{
	CleanFixture *s = &f->source;
	ClusterPcmOwnSnapshot prepared, finished;
	ClusterPcmResourceXPiCarrier prior = s->m.state->pi_carrier;
	ClusterPcmResourceXMasterState before_capture;
	ResourceXDecodedFrame ack, request, done, image;
	ResourceXSourceDrainWork work;
	ResourceXApplyResult result;
	ResourceXMasterSnapshot out;
	bool source = reacquired == PCM_STATE_X;
	bool needs_plan;
	PGAlignedBlock wrong = s->page;

	/* The master grants node 0 current again; node 1 supplies the peer proof. */
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(quiet, s->page.data),
				 RESOURCE_X_APPLY_APPLIED);
	if (!pi_next_request(f, 0, PCM_STATE_N, reacquired, quiet->generation,
						 quiet->reservation_token + 1)) {
		UT_ASSERT(false);
		return;
	}
	s->block = publish_decode(s->m.state->block_intents[1].payload, true);
	UT_ASSERT_EQ(s->block.body.acquire_decision.source_node, 1);
	s->ack = source_ack(&s->m, 1);
	s->ack.body.acquire_witness.original_proof.page_scn_lsn
		= ((PageHeader)s->page.data)->pd_block_scn;
	s->ack.body.acquire_witness.original_proof.page_checksum
		= cluster_gcs_block_compute_checksum(s->page.data);
	UT_ASSERT(source_round_trip(&s->ack));
	UT_ASSERT_EQ(source_apply(&s->ack, 1), RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->block_intents[1].slot);
	done = pi_installed(s);
	UT_ASSERT_EQ(source_done_receive(&done), RESOURCE_X_APPLY_APPLIED);
	if (!clean_arm(s, &request))
		return;
	clean_send(&s->m.state->source_settlement.intent.slot);
	ack = request;
	ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	UT_ASSERT(clean_encode(&ack));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 1, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->grant_intent.slot);
	if (source)
		UT_ASSERT_EQ(((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->x_holder_node, 0);
	else
		UT_ASSERT_EQ(
			pg_atomic_read_u32(
				&((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->s_holders_bitmap),
			3);
	UT_ASSERT_EQ(s->m.state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	UT_ASSERT(memcmp(&prior, &s->m.state->pi_carrier, sizeof(prior)) == 0);

	if (!pi_next_request(f, 1, source ? PCM_STATE_N : PCM_STATE_S,
						 source ? PCM_STATE_S : PCM_STATE_X, 904, 81)) {
		UT_ASSERT(false);
		return;
	}
	s->block = publish_decode(s->m.state->block_intents[0].payload, true);
	UT_ASSERT_EQ(s->block.body.acquire_decision.source_node, source ? 0 : 1);
	if (!source)
		UT_ASSERT_EQ(s->block.body.acquire_decision.required_holders_bitmap, 1);
	/* A different retired receipt cannot lend authority to this body. */
	s->m.state->settlement_retry.generation++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(
					 &s->block, 0, s->m.work.r4_record_generation, 61),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(s->m.state->holder_coverage_forward.valid, 0);
	UT_ASSERT(memcmp(&prior, &s->m.state->pi_carrier, sizeof(prior)) == 0);
	s->m.state->settlement_retry.generation--;
	result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(
		&s->block, 0, s->m.work.r4_record_generation, 61);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	clean_send(&s->m.state->block_intents[0].slot);
	if (!source)
		clean_send(&s->m.state->grant_intent.slot);
	if (!pi_capacity_claim(&work) && !pi_capacity_claim(&work)) {
		UT_ASSERT(false);
		return;
	}
	prepared = *quiet;
	prepared.flags = PCM_OWN_FLAG_REVOKING;
	prepared.reservation_token += 2;
	prepared.generation++;
	prepared.pcm_state = reacquired;
	prepared.buffer_type = source ? BUF_TYPE_XCUR : BUF_TYPE_SCUR;
	before_capture = *s->m.state;
	if (!source) {
		ResourceXSourceDrainWork wrong_connection = work;
		ClusterPcmOwnSnapshot wrong_mapping = prepared;
		ClusterPageWalBindingV1 resident_wal = f->last;

		wrong_connection.authenticated_connection_generation++;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &wrong_connection, 7, &prepared, s->page.data, &f->last, 83, 61, false),
					 RESOURCE_X_APPLY_STALE);
		wrong_mapping.tag.blockNum++;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &wrong_mapping, s->page.data, &f->last, 83, 61, false),
					 RESOURCE_X_APPLY_INVALID);
		UT_ASSERT(memcmp(&before_capture, s->m.state, sizeof(before_capture)) == 0);
		/* Equal-version witnesses must agree on the image and the original
		 * WAL record, even though only BLOCKED_TO_N will go on the wire. */
		wrong.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &prepared, wrong.data, &f->last, 83, 61, false),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		wrong = s->page;
		resident_wal.record_end++;
		PageXLogRecPtrSet(((PageHeader)wrong.data)->pd_lsn, resident_wal.record_end);
		UT_ASSERT(cluster_page_wal_binding_matches_v1(
			&resident_wal, BufTagGetRelFileLocator(&prepared.tag), prepared.tag.forkNum,
			prepared.tag.blockNum, wrong.data));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &prepared, wrong.data, &resident_wal, 83, 61, false),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		wrong.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &prepared, wrong.data, &resident_wal, 83, 61, false),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before_capture, s->m.state, sizeof(before_capture)) == 0);
		result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &prepared, s->page.data, &f->last, 83, 61, false);
	} else {
		wrong.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(
				&work, 7, &prepared, wrong.data, &f->last, 83, 61, NULL, &needs_plan, NULL),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(!needs_plan);
		UT_ASSERT(memcmp(&before_capture, s->m.state, sizeof(before_capture)) == 0);
		result = cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(
			&work, 7, &prepared, s->page.data, &f->last, 83, 61, NULL, &needs_plan, NULL);
		UT_ASSERT(!needs_plan);
	}
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(s->m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(s->m.state->pi_carrier.pi_refs, 1);
	finished = prepared;
	finished.generation++;
	finished.pcm_state = source ? PCM_STATE_S : PCM_STATE_N;
	finished.buffer_type = source ? BUF_TYPE_SCUR : BUF_TYPE_PI;
	if (source)
		finished.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&s->block, 0, 7,
																			&prepared, &finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	if (source) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_image_exact(
						 &s->block.common.logical_assertion, &image),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(memcmp(image.body.acquire_image.original_image.page_bytes, s->page.data, BLCKSZ)
				  == 0);
		UT_ASSERT_EQ(image.common.authority_generation, s->block.common.authority_generation);
	} else {
		ClusterPcmOwnSnapshot released = finished;
		released.flags = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
						 &s->block, 0, 7, &finished, &released),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(s->m.state->holder_image.kind, RESOURCE_X_WIRE_BLOCKED_TO_N);
		UT_ASSERT_EQ(s->m.state->holder_image.payload_bytes, RESOURCE_X_WITNESS_V4_BYTES);
		UT_ASSERT_EQ(s->m.state->holder_acquire_s_forward_connection,
					 s->block.common.sender_connection_generation);
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&s->block.common.logical_assertion,
																 &s->ack),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(s->ack.body.acquire_witness.has_source_proof, source);
	UT_ASSERT_EQ(s->ack.common.authority_generation, s->block.common.authority_generation);
	UT_ASSERT_EQ(source_apply(&s->ack, 0), RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->holder_status_intent.slot);
	clean_send(&s->m.state->holder_image_intent);
	done = pi_installed(s);
	UT_ASSERT_EQ(source_done_receive(&done), RESOURCE_X_APPLY_APPLIED);
	if (!clean_arm(s, &request))
		return;
	clean_send(&s->m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(s->m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->grant_intent.slot);
	if (!source) {
		ClusterPcmResourceXLocalPiBody body;
		UT_ASSERT_EQ(s->m.state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
		memcpy(&body, s->m.state->holder_image.payload, sizeof(body));
		UT_ASSERT(memcmp(body.page, s->page.data, BLCKSZ) == 0);
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.first, &f->first));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.last, &f->last));
		UT_ASSERT_EQ(body.settlement_generation, s->m.state->settlement_retry.generation);
		UT_ASSERT_EQ(body.native.generation, finished.generation);
	}
	UT_ASSERT_EQ(s->m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(s->m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT(memcmp(&s->m.state->pi_carrier.first, &prior.first, sizeof(prior.first)) == 0);
	UT_ASSERT(memcmp(&s->m.state->pi_carrier.last, &prior.last, sizeof(prior.last)) == 0);
}

/* One real master decides both requests. The old writer first serves the
 * new reader, then that same reader requests X from its resident S. */
static void
pi_non_source_revocation(PcmState reacquired)
{
	for (int data_first = 0; data_first < (reacquired == PCM_STATE_N ? 2 : 1); data_first++) {
		PiFixture f;
		CleanFixture *s = &f.source;
		ResourceXDecodedFrame request, ack, done;
		ResourceXMasterSnapshot out;
		ResourceXSourceDrainWork work;
		ResourceXWireReject reject;
		ClusterPcmOwnSnapshot prepared, finished, quiet;
		ClusterPcmResourceXPiCarrier old;
		ClusterPcmResourceXLocalPiBody body;
		PGAlignedBlock resident;
		uint8 bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
		uint16 length;
		ResourceXApplyResult result;

		if (!pi_start_mode(&f, true, 0, PCM_STATE_X) || !clean_arm(s, &request))
			return;
		clean_send(&s->m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		ack = clean_decode(s->m.state->holder_status_intent.payload,
						   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&s->m.state->holder_status_intent.slot);
		clean_send(&s->m.state->grant_intent.slot);
		old = s->m.state->pi_carrier;
		UT_ASSERT_EQ(old.pi_refs, 1);
		UT_ASSERT_EQ(old.transport_refs, 0);

		s->m.request = acquire_frame(1, RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_S, PCM_STATE_X);
		s->m.request.common.assertion_sequence = s->block.common.assertion_sequence + 1;
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &s->m.request, bytes,
												 sizeof(bytes), &length, &reject));
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, bytes, length,
												 &s->m.request, &reject));
		if (!acquire_canonical_start(&s->m.request, &s->m.work))
			return;
		s->m.plan = decision_plan_read(&s->m.work);
		publish_apply(&s->m);
		s->block = publish_decode(s->m.state->block_intents[0].payload, true);
		UT_ASSERT_EQ(s->block.body.acquire_decision.source_node, 1);
		UT_ASSERT_EQ(s->block.body.acquire_decision.required_holders_bitmap, 1);
		prepared = s->finished;
		prepared.flags = PCM_OWN_FLAG_REVOKING;
		prepared.reservation_token++;
		prepared.semantic_buf_state = BM_TAG_VALID | BM_VALID;

		result = cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(
			&s->block, 0, s->m.work.r4_record_generation, 61);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		if (result != RESOURCE_X_APPLY_APPLIED)
			return;
		clean_send(&s->m.state->block_intents[0].slot);
		clean_send(&s->m.state->grant_intent.slot);
		if (!pi_capacity_claim(&work) && !pi_capacity_claim(&work)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT_EQ(s->m.state->holder_coverage_claimed, 0);
		/* An unlogged free-space byte in the resident page may differ. */
		resident = s->page;
		resident.data[BLCKSZ - 1] ^= 1;
		result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &prepared, resident.data, &f.last, 83, 61, false);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		if (result != RESOURCE_X_APPLY_APPLIED)
			return;
		finished = prepared;
		finished.generation++;
		finished.pcm_state = PCM_STATE_N;
		finished.buffer_type = BUF_TYPE_PI;
		/* A corrupted retained PI must never publish its unrelated witness. */
		s->m.state->holder_image
			.payload[RESOURCE_X_WITNESS_V4_BYTES + offsetof(ClusterPcmResourceXLocalPiBody, page)
					 + BLCKSZ - 1]
			^= 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &s->block, 0, 7, &prepared, &finished),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(s->m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
		s->m.state->holder_image
			.payload[RESOURCE_X_WITNESS_V4_BYTES + offsetof(ClusterPcmResourceXLocalPiBody, page)
					 + BLCKSZ - 1]
			^= 1;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &s->block, 0, 7, &prepared, &finished),
					 RESOURCE_X_APPLY_APPLIED);
		quiet = finished;
		quiet.flags = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&s->block, 0, 7,
																				&finished, &quiet),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(s->m.state->holder_image.payload_bytes, RESOURCE_X_WITNESS_V4_BYTES);
		UT_ASSERT_EQ(s->m.state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(s->m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(
						 &s->block.common.logical_assertion, &ack),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!ack.body.acquire_witness.has_source_proof);
		UT_ASSERT_EQ(source_apply(&ack, 0), RESOURCE_X_APPLY_APPLIED);

		if (data_first) {
			local_pi_covered = true;
			UT_ASSERT(pi_retire(&f, false));
			UT_ASSERT_EQ(s->m.state->pi_carrier.transport_refs, 1);
		}
		clean_send(&s->m.state->holder_status_intent.slot);
		clean_send(&s->m.state->holder_image_intent);
		done = pi_resident_settlement(&f);
		done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
		done.common.action_node = 1;
		done.common.sender_connection_generation = 71;
		UT_ASSERT(source_done_encode(&done));
		UT_ASSERT_EQ(source_done_receive(&done), RESOURCE_X_APPLY_APPLIED);
		if (!clean_arm(s, &request))
			return;
		clean_send(&s->m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(s->m.state->pi_carrier.transport_refs, 0);
		if (!data_first) {
			UT_ASSERT_EQ(s->m.state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
			memcpy(&body, s->m.state->holder_image.payload, sizeof(body));
			UT_ASSERT(memcmp(body.page, s->page.data, BLCKSZ) == 0);
			UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.first, &f.first));
			UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.last, &f.last));
			UT_ASSERT(memcmp(&old.first, &s->m.state->pi_carrier.first, sizeof(old.first)) == 0);
			UT_ASSERT(memcmp(&old.last, &s->m.state->pi_carrier.last, sizeof(old.last)) == 0);
		}
		clean_send(&s->m.state->holder_status_intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
		ack = clean_decode(s->m.state->holder_status_intent.payload,
						   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&s->m.state->holder_status_intent.slot);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&s->m.state->grant_intent.slot);
		if (reacquired != PCM_STATE_N)
			pi_reacquired_holder(&f, &quiet, reacquired);
		if (!data_first) {
			UT_ASSERT(!pi_retire(&f, false));
			local_pi_covered = true;
			UT_ASSERT(pi_retire(&f, false));
		}
		UT_ASSERT_EQ(s->m.state->holder_image.valid, 0);
		UT_ASSERT_EQ(s->m.state->pi_carrier.pi_refs, 0);
		pi_end();
	}
}

/* The master is the old dirty X holder, then the requester of a local
 * upgrade. Its old settlement cannot acknowledge the other reader's S->N. */
UT_TEST(test_master_upgrades_its_own_shared_copy_before_old_PI_DATA)
{
	PiFixture f;
	CleanFixture *s = &f.source;
	ClusterPcmResourceXPiCarrier old;
	ClusterPcmLocalPiSnapshotV1 local;
	ResourceXDecodedFrame request, ack, done, grant;
	ResourceXMasterSnapshot out;
	ResourceXIntentSlot staged;
	ResourceXWireReject reject;
	struct StopPcmEntryLayout *entry;
	uint8 bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 len;

	if (!pi_start_mode(&f, true, 0, PCM_STATE_X) || !clean_arm(s, &request))
		return;
	clean_send(&s->m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(s->m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->holder_status_intent.slot);
	clean_send(&s->m.state->grant_intent.slot);
	old = s->m.state->pi_carrier;
	UT_ASSERT_EQ(old.pi_refs, 1);
	UT_ASSERT_EQ(old.transport_refs, 0);

	s->m.request = acquire_frame(0, RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_S, PCM_STATE_X);
	s->m.request.common.assertion_sequence = s->block.common.assertion_sequence + 1;
	s->m.request.body.acquire_intent.base_generation = s->finished.generation;
	s->m.request.body.acquire_intent.reservation_token = s->finished.reservation_token + 1;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &s->m.request, bytes,
											 sizeof(bytes), &len, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, bytes, len, &s->m.request,
											 &reject));
	if (!acquire_canonical_start(&s->m.request, &s->m.work))
		return;
	s->m.plan = decision_plan_read(&s->m.work);
	publish_apply(&s->m);
	s->block = publish_decode(s->m.state->block_intents[1].payload, true);
	UT_ASSERT_EQ(s->block.body.acquire_decision.source_kind,
				 RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT);
	UT_ASSERT_EQ(s->block.body.acquire_decision.source_node, 0);
	UT_ASSERT_EQ(s->block.body.acquire_decision.required_holders_bitmap, 2);
	grant = publish_decode(s->m.state->grant_intent.payload, false);
	ack = source_ack(&s->m, 1);
	clean_send(&s->m.state->grant_intent.slot);
	clean_send(&s->m.state->block_intents[1].slot);
	done = s->done;
	done.common = grant.common;
	done.common.outcome = RESOURCE_X_OUTCOME_OK;
	done.common.sender_connection_generation = 71;
	done.body.acquire_completion.decision = grant.body.acquire_decision;
	done.body.acquire_completion.native_generation = s->finished.generation + 1;
	done.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	UT_ASSERT(source_done_encode(&done));
	UT_ASSERT_EQ(source_done_receive(&done), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(s->m.state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	UT_ASSERT_EQ(source_apply(&ack, 1), RESOURCE_X_APPLY_APPLIED);

	/* Neither a corrupted retained page nor an outstanding old transport
	 * reference is a settled carrier. Neither may arm the new request. */
	s->m.state->holder_image.payload[s->m.state->holder_image.payload_bytes - 1] ^= 1;
	UT_ASSERT(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work)
			  != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(s->m.state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	s->m.state->holder_image.payload[s->m.state->holder_image.payload_bytes - 1] ^= 1;
	s->m.state->pi_carrier.transport_refs = 1;
	UT_ASSERT(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work)
			  != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(s->m.state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	s->m.state->pi_carrier.transport_refs = 0;

	if (!clean_arm(s, &request)) {
		pi_end();
		return;
	}
	UT_ASSERT_EQ(request.common.action_node, 1);
	staged = clean_stage(&s->m.state->source_settlement.intent.slot);
	ack = request;
	ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	UT_ASSERT(clean_encode(&ack));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 1, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->grant_intent.slot);
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0);
	UT_ASSERT_EQ(s->m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT(memcmp(&old, &s->m.state->pi_carrier, sizeof(old)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(s->finished.tag, &local));
	UT_ASSERT(memcmp(&local, &f.local, sizeof(local)) == 0);
	UT_ASSERT(!pi_retire(&f, false));
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(s->m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(s->m.state->holder_image.valid, 0);
	UT_ASSERT_EQ(entry->x_holder_node, 0);
	pi_end();
}

UT_TEST(test_non_source_revocation_preserves_prior_PI_through_local_master_settlement)
{
	pi_non_source_revocation(PCM_STATE_N);
}
UT_TEST(test_reacquired_current_serves_new_reader_with_prior_non_source_PI)
{
	pi_non_source_revocation(PCM_STATE_X);
}
UT_TEST(test_reacquired_shared_holder_preserves_PI_through_second_non_source_revocation)
{
	pi_non_source_revocation(PCM_STATE_S);
}

/* No source pair or A exists for this original local PI. Native bytes and
 * the existing typed DATA receipt remain explicit fixture inputs. */
static bool
pi_bodyless_start_tag(PiFixture *f, ClusterPcmOwnSnapshot *base, BufferTag tag)
{
	memset(f, 0, sizeof(*f));
	memset(base, 0, sizeof(*base));
	f->last = local_pi_setup(tag);
	if (tag.forkNum == SPACE_FORKNUM) {
		f->last.rmid = RM_SMGR_ID;
		f->last.info = XLOG_SMGR_SPACE_IDENTITY | XLR_SPECIAL_REL_UPDATE;
	}
	f->first = f->last;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	f->first.record_start = 80;
	f->first.record_end = 90;
	f->first.version.mutation_token = 70;
	if (!cluster_pcm_local_pi_record_first_v1(tag, &f->first, &f->last)
		|| !cluster_pcm_local_pi_snapshot_v1(tag, &f->local))
		return false;
	base->tag = tag;
	base->generation = 901;
	base->reservation_token = 77;
	base->pcm_state = PCM_STATE_N;
	base->buffer_type = BUF_TYPE_PI;
	base->semantic_buf_state = BM_TAG_VALID | BM_VALID;
	((PageHeader)f->source.page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)f->source.page.data)->pd_upper = BLCKSZ;
	((PageHeader)f->source.page.data)->pd_special = BLCKSZ;
	((PageHeader)f->source.page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageXLogRecPtrSet(((PageHeader)f->source.page.data)->pd_lsn, f->last.record_end);
	if (!PageSetLSNOrigin(f->source.page.data, 0))
		return false;
	((PageHeader)f->source.page.data)->pd_block_scn = f->last.version.mutation_token;
	return true;
}
static bool
pi_bodyless_start(PiFixture *f, ClusterPcmOwnSnapshot *base)
{
	return pi_bodyless_start_tag(f, base, make_tag(850));
}

UT_TEST(test_initial_residency_cannot_discharge_existing_local_PI)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base, initial;
	ClusterPcmLocalPiSnapshotV1 after;

	UT_ASSERT(pi_bodyless_start(&f, &base));
	initial = base;
	initial.generation = 0;
	initial.reservation_token = 0;
	initial.buffer_type = BUF_TYPE_CURRENT;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&initial, f.source.page.data),
		RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &after));
	UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	pi_end();
}

UT_TEST(test_sealed_current_mapping_survives_only_unissued_reservation_turnover)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base, observed;
	ClusterPcmLocalPiSnapshotV1 original;
	char *page = f.source.page.data;

	UT_ASSERT(pi_bodyless_start(&f, &base));
	base.buffer_type = BUF_TYPE_CURRENT;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page),
				 RESOURCE_X_APPLY_APPLIED);
	observed = base;
	pi_abort_unissued(&observed, 2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&observed, page),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &observed, &f.last, page));
	observed.buffer_type = BUF_TYPE_PI;
	UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&observed, page)
			  != RESOURCE_X_APPLY_APPLIED);
	observed.buffer_type = BUF_TYPE_CURRENT;
	page[BLCKSZ - 1] ^= 1;
	UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&observed, page)
			  != RESOURCE_X_APPLY_APPLIED);
	page[BLCKSZ - 1] ^= 1;
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &original));
	UT_ASSERT(memcmp(&original, &f.local, sizeof(original)) == 0);
	pi_end();
}

UT_TEST(test_unissued_token_turnover_keeps_original_PI_until_typed_retirement)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ClusterPcmLocalPiSnapshotV1 after;
	ClusterPageWalBindingV1 wrong;
	struct StopPcmEntryLayout *entry;
	char *page = f.source.page.data;

	UT_ASSERT(pi_bodyless_start(&f, &base));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	pi_abort_unissued(&base, 3);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	wrong = f.last;
	wrong.record_crc++;
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &wrong, page));
	page[BLCKSZ - 1] ^= 1;
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	page[BLCKSZ - 1] ^= 1;
	base.generation++;
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	base.generation--;
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	UT_ASSERT(BufferTagsEqual(&entry->tag, &base.tag));
	entry->resource_x_bootstrap_round.install_claim_source = 1;
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	entry->resource_x_bootstrap_round.install_claim_source = 0;
	entry->x_holder_node = cluster_node_id;
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	entry->x_holder_node = -1;
	pg_atomic_write_u32(&entry->s_holders_bitmap, (UINT32_C(1) << cluster_node_id));
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	pg_atomic_write_u32(&entry->s_holders_bitmap, 0);
	entry->resource_x_local_owner.state = 2; /* REVOKING */
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	entry->resource_x_local_owner.state = 0;
	UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &after));
	UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page),
				 RESOURCE_X_APPLY_APPLIED);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, page));
	pi_end();
}

UT_TEST(test_original_X_to_N_source_retires_after_unissued_token_turnover)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXIntentSlot staged;

	bool ready;

	ready = pi_resident_quiet(&f, &base, &staged);
	if (!ready) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(base.pcm_state, PCM_STATE_N);
	UT_ASSERT_EQ(base.buffer_type, BUF_TYPE_PI);
	pi_abort_unissued(&base, 1);
	UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, f.source.page.data));
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, f.source.page.data));
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	pi_end();
}

UT_TEST(test_local_PI_without_A_seals_before_resident_overwrite)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ClusterPcmLocalPiSnapshotV1 after;
	BufferTag tag = make_tag(850);
	tag.forkNum = SPACE_FORKNUM;
	tag.blockNum = 0;
	UT_ASSERT(pi_bodyless_start_tag(&f, &base, tag));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	pi_abort_unissued(&base, 1);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &after));
	UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
	pi_end();
}
UT_TEST(test_local_PI_cannot_be_sent_as_an_authorized_holder_image)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXAssertion assertion;
	ResourceXDecodedFrame out = { 0 }, before = out;
	UT_ASSERT(pi_bodyless_start(&f, &base));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(resource_x_assertion_init(&base.tag, 1, &assertion));
	UT_ASSERT(cluster_pcm_lock_resource_x_holder_image_exact(&assertion, &out)
			  != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, &out, sizeof(out)) == 0);
	pi_end();
}
UT_TEST(test_local_PI_late_native_or_bytes_cannot_replace_original_body)
{
	for (unsigned cut = 0; cut < 5; cut++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base, wrong;
		PGIOAlignedBlock page;
		UT_ASSERT(pi_bodyless_start(&f, &base));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		wrong = base;
		memcpy(page.data, f.source.page.data, BLCKSZ);
		if (cut == 0)
			wrong.generation++;
		else if (cut == 1)
			wrong.reservation_token--;
		else if (cut == 2)
			page.data[BLCKSZ - 1] ^= 1;
		else if (cut == 3)
			wrong.tag.blockNum++;
		else
			wrong.writer_activation_token = 1;
		UT_ASSERT(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&wrong, page.data)
				  != RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		pi_end();
	}
}
UT_TEST(test_local_PI_requires_original_page_WAL_before_sealing)
{
	for (unsigned cut = 0; cut < 3; cut++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		PGIOAlignedBlock page;
		UT_ASSERT(pi_bodyless_start(&f, &base));
		memcpy(page.data, f.source.page.data, BLCKSZ);
		if (cut == 0)
			((PageHeader)page.data)->pd_block_scn++;
		else if (cut == 1)
			PageXLogRecPtrSet(((PageHeader)page.data)->pd_lsn, f.last.record_end + 1);
		else
			UT_ASSERT(PageSetLSNOrigin(page.data, 1));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page.data),
					 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		pi_end();
	}
}
UT_TEST(test_local_PI_only_typed_DATA_can_retire_the_sealed_body)
{
	for (unsigned structural = 0; structural < 2; structural++) {
		PiFixture f;
		ClusterPcmOwnSnapshot base;
		UT_ASSERT(pi_bodyless_start(&f, &base));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!pi_retire(&f, structural != 0));
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		local_pi_covered = true;
		UT_ASSERT(pi_retire(&f, structural != 0));
		base.generation++;
		base.reservation_token++;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
			RESOURCE_X_APPLY_APPLIED);
		pi_end();
	}
}
UT_TEST(test_local_PI_membership_freeze_preserves_the_original_debt)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXGateSnapshot gate;
	UT_ASSERT(pi_bodyless_start(&f, &base));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_fail_closed_exact(&gate),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	pi_end();
}
UT_TEST(test_local_PI_stop_census_keeps_valid_recovery_debt)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	PcmGrdProtocolDebtStats debt;
	UT_ASSERT(pi_bodyless_start(&f, &base));
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, f.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	cluster_pcm_grd_protocol_debt_snapshot(&debt);
	UT_ASSERT_EQ(debt.invalid_entry_count, 0);
	UT_ASSERT(debt.retained_entry_count != 0);
	UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_PENDING);
	MyAuxProcType = CheckpointerProcess;
	stop_pi_cut_allowed = false;
	UT_ASSERT_EQ(stop_pcm_retire(), CLUSTER_NORMAL_STOP_INVALID);
	stop_pi_cut_allowed = true;
	UT_ASSERT_EQ(stop_pcm_retire(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	pi_end();
}

/* The claim is obtained from the real work probe after the original service
 * producer/publication; no test writes an owner into a live entry. */
static ResourceXSourceDrainWork *
pi_service_live(const ResourceXSourceDrainWork *work)
{
	ResourceXSourceDrainWork *found = NULL;
	unsigned matches = 0;
	for (long entry = 0; entry < fake_pcm_entry_count; entry++)
		for (Size n = 0; n + sizeof(*work) <= fake_pcm_entrysize; n += 8)
			if (memcmp(fake_pcm_entries.data[entry] + n, work, sizeof(*work)) == 0) {
				found = (ResourceXSourceDrainWork *)(fake_pcm_entries.data[entry] + n);
				matches++;
			}
	UT_ASSERT_EQ(matches, 1);
	return matches == 1 ? found : NULL;
}
static bool
pi_service_pending(PiFixture *f, ResourceXSourceDrainWork *work, PcmState mode)
{
	ResourceXDecodedFrame request;
	if (!pi_start_target_service(f, true, 2, mode, PCM_STATE_S, 77))
		return false;
	if (!pi_capacity_claim(work)) {
		UT_ASSERT(false);
		return false;
	}
	UT_ASSERT_EQ(work->attempt_generation & 1, 1);
	request = pi_request(f);
	if (clean_receive(&request) != RESOURCE_X_APPLY_LOCAL_WAIT) {
		UT_ASSERT(false);
		return false;
	}
	UT_ASSERT_EQ(f->source.m.state->settlement_retry.pending, 1);
	UT_ASSERT_EQ(f->source.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	return true;
}
/* Resume the frame retained by the actual local settlement owner, without
 * another inbound frame, requester retry, direct cursor reset or wake. */
static ResourceXApplyResult
pi_service_resume(PiFixture *f)
{
	ResourceXIntentSlot slot;
	ResourceXAcquisitionRef delivery;
	uint8 payload[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint32 examined;
	BackendType saved = MyBackendType;
	bool found = false;
	ResourceXDecodedFrame request;
	int32 master = -1;
	uint32 peer = 0;
	ResourceXApplyResult result = RESOURCE_X_APPLY_NOT_FOUND;
	MyBackendType = B_LMS;
	for (int n = 0; n < 256; n++) {
		ResourceXIntentProbeResult probe = cluster_pcm_lock_resource_x_outbound_work_probe_exact(
			4, &slot, payload, sizeof(payload), &examined, &delivery);
		UT_ASSERT(probe != RESOURCE_X_INTENT_PROBE_CORRUPT);
		if (probe == RESOURCE_X_INTENT_PROBE_SOURCE_SETTLEMENT) {
			found = true;
			break;
		}
		if (probe == RESOURCE_X_INTENT_PROBE_IDLE)
			break;
	}
	UT_ASSERT(found);
	if (found) {
		result = cluster_pcm_lock_resource_x_source_settlement_receive_snapshot_exact(
			&delivery, &request, &master, &peer);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(master, f->source.block.body.acquire_decision.master_node);
		UT_ASSERT_EQ(peer, 61);
		UT_ASSERT_EQ(request.common.authority_generation,
					 f->source.block.common.authority_generation);
		if (result == RESOURCE_X_APPLY_APPLIED)
			result = cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&request,
																					  master, peer);
	}
	MyBackendType = saved;
	return result;
}
UT_TEST(test_live_source_claim_orders_retained_settlement_without_new_frame)
{
	for (int mode = 0; mode < 2; mode++)
		for (int data_first = 0; data_first < 2; data_first++) {
			PiFixture f;
			ResourceXSourceDrainWork work, *live;
			ClusterPcmResourceXMasterState before;
			ClusterPcmLocalPiSnapshotV1 local, after;
			if (!pi_service_pending(&f, &work, mode ? PCM_STATE_X : PCM_STATE_S)) {
				UT_ASSERT(false);
				return;
			}
			live = pi_service_live(&work);
			if (!live)
				return;
			if (data_first) {
				local_pi_covered = true;
				UT_ASSERT(pi_retire(&f, false));
			}
			UT_ASSERT_EQ(pi_service_resume(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
			UT_ASSERT(memcmp(live, &work, sizeof(work)) == 0);
			UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
			UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state,
						 RESOURCE_X_INTENT_SLOT_EMPTY);
			UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &local));
			before = *f.source.m.state;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &work, RESOURCE_X_APPLY_APPLIED),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(live->r4_record_generation, 0);
			UT_ASSERT_EQ(live->attempt_generation, work.attempt_generation + 1);
			UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
			UT_ASSERT_EQ(pi_service_resume(&f), RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(f.source.m.state->settlement_retry.pending, 0);
			UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.kind,
						 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
			UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.state,
						 RESOURCE_X_INTENT_SLOT_ARMED);
			UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, data_first ? 0 : 1);
			UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
			UT_ASSERT_EQ(f.source.m.state->holder_image.valid,
						 data_first ? 0 : RESOURCE_X_HOLDER_PAIR_PUBLISHED);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &after));
			UT_ASSERT(memcmp(&local, &after, sizeof(after)) == 0);
			pi_end();
		}
}
UT_TEST(test_live_source_completion_rejects_every_changed_claim_byte)
{
	PiFixture f;
	ResourceXSourceDrainWork work, bad, *live;
	ClusterPcmResourceXMasterState before;
	if (!pi_service_pending(&f, &work, PCM_STATE_X)) {
		UT_ASSERT(false);
		return;
	}
	live = pi_service_live(&work);
	if (!live)
		return;
	before = *f.source.m.state;
	for (Size n = 0; n < sizeof(work); n++) {
		ResourceXApplyResult result;
		bad = work;
		((uint8 *)&bad)[n] ^= 1;
		result = cluster_pcm_lock_resource_x_source_drain_complete_exact(&bad,
																		 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(live, &work, sizeof(work)) == 0);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	}
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	printf("# completion full-claim changed-byte refusals=%zu\n", sizeof(work));
	pi_end();
}
UT_TEST(test_old_claim_return_cannot_take_real_successor_service)
{
	for (int mode = 0; mode < 2; mode++) {
		PiFixture f;
		ResourceXSourceDrainWork work, next, *live;
		ResourceXDecodedFrame block;
		ClusterPcmResourceXMasterState before;
		if (!pi_service_pending(&f, &work, mode ? PCM_STATE_X : PCM_STATE_S)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(pi_service_resume(&f), RESOURCE_X_APPLY_APPLIED);
		clean_send(&f.source.m.state->holder_status_intent.slot);
		block = pi_capacity_successor(&f);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&block, 2, 77, 61),
					 RESOURCE_X_APPLY_APPLIED);
		/* Finish the old bounded scan before the next ordinary scan sees
		 * the newly armed service; no synthetic release event is issued. */
		if (!pi_capacity_claim(&next) && !pi_capacity_claim(&next)) {
			UT_ASSERT(false);
			pi_end();
			return;
		}
		live = pi_service_live(&next);
		if (!live)
			return;
		before = *f.source.m.state;
		UT_ASSERT(next.attempt_generation > work.attempt_generation);
		UT_ASSERT_EQ(next.request.authority_generation, block.common.authority_generation);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_STALE);
		UT_ASSERT(memcmp(live, &next, sizeof(next)) == 0);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		pi_end();
	}
}

UT_TEST(test_master_head_waits_for_live_claim_and_original_settlement_ACK)
{
	for (int mode = 0; mode < 2; mode++) {
		PiFixture f;
		ResourceXSourceDrainWork work;
		ResourceXDecodedFrame request, ack;
		ResourceXIntentSlot sent;
		ResourceXMasterSnapshot out;
		int requester;
		if (!pi_start_target_service(&f, true, 0, mode ? PCM_STATE_X : PCM_STATE_S, PCM_STATE_S,
									 77)) {
			UT_ASSERT(false);
			return;
		}
		if (!pi_capacity_claim(&work) && !pi_capacity_claim(&work)) {
			UT_ASSERT(false);
			pi_end();
			return;
		}
		if (!clean_arm(&f.source, &request)) {
			UT_ASSERT(false);
			pi_end();
			return;
		}
		sent = clean_stage(&f.source.m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
		requester = request.common.logical_assertion.requester_node;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(f.source.m.state->requests[requester].phase != RESOURCE_X_MASTER_NONE);
		UT_ASSERT_EQ(f.source.m.state->acquire_settled_holders_bitmap, 0);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_APPLIED),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(pi_service_resume(&f), RESOURCE_X_APPLY_APPLIED);
		ack = clean_decode(f.source.m.state->holder_status_intent.payload,
						   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&sent, true, ++fake_pcm_clock_us));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.source.m.state->requests[requester].phase, RESOURCE_X_MASTER_NONE);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
		pi_end();
	}
}

UT_TEST(test_disk_covers_older_or_equal_pi)
{
	for (int i = 0; i < 4; i++) {
		PiFixture f;
		ClusterPcmResourceXMasterState before;
		ClusterPcmLocalPiSnapshotV1 observed;
		bool released;
		ClusterPiVersionEvents events = cluster_pcm_pi_version_events();

		if (!pi_start(&f, true)) {
			UT_ASSERT(false);
			return;
		}
		before = *f.source.m.state;
		local_pi_covered = true;
		pi_disk_token = i == 3 ? f.last.version.mutation_token : scn_encode(1, 79 + i);
		released = pi_retire(&f, false);
		UT_ASSERT_EQ(released, i >= 2);
		UT_ASSERT_EQ(cluster_pcm_pi_version_events().retired_holder,
					 events.retired_holder + (i >= 2));
		UT_ASSERT_EQ(cluster_pcm_pi_version_events().retire_not_newer,
					 events.retire_not_newer + (i == 1));
		if (i < 2) {
			UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.local.resource, &observed));
			UT_ASSERT(memcmp(&observed, &f.local, sizeof(observed)) == 0);
		}
		pi_disk_token = 0;
		pi_end();
	}
}

#include "access/nbtree.h"
#include "access/nbtxlog.h"

static int pi_probe_site;
static ClusterWaitProbeReason pi_probe_reason;

void
cluster_wait_probe_report(const ClusterWaitProbeState *sample, const ClusterWaitProbeReason *reason)
{
	pi_probe_site = sample->site;
	pi_probe_reason = *reason;
}

/* Handoff design, lines 73, 83-85: a quiet sealed PI still covers an
 * equal-version resident page after a later ownership cycle. Keep both WAL refs. */
UT_TEST(test_quiet_local_pi_after_resident_ownership_cycle)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base = { 0 };
	BufferTag tag = make_tag(354);
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPageWalBindingV1 next;
	PGAlignedBlock sealed = { 0 }, resident;
	PageHeader header = (PageHeader)sealed.data;
	ResourceXApplyResult result;

	tag.dbOid = 5;
	tag.relNumber = 16392;
	f.last = local_pi_setup(tag);
	f.last.rmid = RM_BTREE_ID;
	f.last.info = XLOG_BTREE_INSERT_LEAF;
	f.first = f.last;
	f.first.record_start = 80;
	f.first.record_end = 90;
	f.first.version.mutation_token = 70;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &f.first, &f.last));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &f.local));
	base.tag = tag;
	base.generation = 901;
	base.reservation_token = 77;
	base.pcm_state = PCM_STATE_N;
	base.buffer_type = BUF_TYPE_PI;
	base.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	header->pd_lower = SizeOfPageHeaderData;
	header->pd_upper = header->pd_special = BLCKSZ - MAXALIGN(sizeof(BTPageOpaqueData));
	header->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	BTPageGetOpaque(sealed.data)->btpo_flags = BTP_LEAF;
	header->pd_block_scn = f.last.version.mutation_token;
	PageXLogRecPtrSet(header->pd_lsn, f.last.record_end);
	UT_ASSERT(PageSetLSNOrigin(sealed.data, 0));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, sealed.data),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(7, &base, &f.last, sealed.data));
	resident = sealed;
	UT_ASSERT_EQ(((PageHeader)resident.data)->pd_block_scn, 80);
	UT_ASSERT_EQ(header->pd_block_scn, ((PageHeader)resident.data)->pd_block_scn);
	if (ut_current_failed) {
		pi_end();
		return;
	}
	/* A released reservation can advance its token without moving the
	 * ownership generation. An existing seal still owns these old bytes. */
	base.reservation_token++;
	resident.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, resident.data),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	resident.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, resident.data),
				 RESOURCE_X_APPLY_APPLIED);
	base.generation += 2; /* N -> S -> N without a write */
	base.reservation_token += 2;
	resident.data[BLCKSZ - 1] ^= 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, resident.data),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	resident.data[BLCKSZ - 1] ^= 1;
	cluster_trace_tx_identity = true;
	result = cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, resident.data);
	UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &local));
	UT_ASSERT(memcmp(&local, &f.local, sizeof(local)) == 0);

	next = f.last;
	next.record_start = next.record_end + 8;
	next.record_end = next.record_start + 16;
	next.version.mutation_token++;
	((PageHeader)resident.data)->pd_block_scn = next.version.mutation_token;
	PageSetLSNPreserveOrigin(resident.data, next.record_end);
	base.generation += 2;
	base.reservation_token += 2;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(&base, resident.data,
																			 false, &next),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, resident.data),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &local));
	UT_ASSERT(memcmp(&local, &f.local, sizeof(local)) == 0);
	cluster_trace_tx_identity = false;
	pi_end();
}

/* An own record supersedes a foreign first WAL reference in the local
 * responsibility. The independent sealed carrier keeps its original first. */
static void
rebind_local_interval(Oid relation, BlockNumber block, SCN current, SCN earlier, SCN local_start,
					  SCN local_end, XLogRecPtr end_record, const uint8 incarnation[16],
					  XLogRecPtr local_record_start, ResourceXApplyResult expected)
{
	BufferTag tag = make_tag(block);
	ClusterPcmOwnSnapshot base = { 0 };
	ClusterPageWalBindingV1 first, last, local_first, local_last;
	ClusterPcmLocalPiSnapshotV1 local, after;
	PGAlignedBlock page = { 0 };
	PageHeader header = (PageHeader)page.data;
	ClusterWriterFailure cause = { 0 };
	ResourceXApplyResult result;

	tag.dbOid = 5;
	tag.relNumber = relation;
	last = local_pi_setup(tag);
	memcpy(last.version.segment_incarnation, incarnation, 16);
	last.version.mutation_token = current;
	first = last;
	first.version.mutation_token = earlier;
	first.source.claim.identity.origin_node_id = 3;
	first.source.claim.identity.origin_thread_id = 4;
	first.record_start = 80;
	first.record_end = 90;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &first, &last));
	base.tag = tag;
	base.generation = 901;
	base.reservation_token = 77;
	base.pcm_state = PCM_STATE_N;
	base.buffer_type = BUF_TYPE_PI;
	base.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	header->pd_lower = SizeOfPageHeaderData;
	header->pd_upper = header->pd_special = BLCKSZ;
	header->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	header->pd_block_scn = current;
	PageXLogRecPtrSet(header->pd_lsn, last.record_end);
	UT_ASSERT(PageSetLSNOrigin(page.data, 0));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, page.data),
				 RESOURCE_X_APPLY_APPLIED);
	local_first = last;
	if (local_start != current) {
		local_first.version.mutation_token = local_start;
		local_first.record_start = local_record_start;
		if (local_record_start != last.record_start)
			local_first.record_end = local_record_start + 24;
	}
	local_last = last;
	if (local_end != current) {
		local_last.version.mutation_token = local_end;
		local_last.record_start = end_record;
		if (end_record != last.record_start)
			local_last.record_end = end_record + 24;
	}
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &local_first, &local_last));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &local));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.first, &local_first));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.last, &local_last));
	if (ut_current_failed) {
		pi_end();
		return;
	}
	/* An advanced native generation requires the real rebind consumer. */
	base.generation++;
	base.reservation_token++;
	header->pd_prune_xid++;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_layout(&base, page.data, true, &last),
		RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	header->pd_prune_xid--;
	result = cluster_pcm_lock_resource_x_resident_image_preserved_evidence(&base, page.data, true,
																		   &last, &cause, NULL);
	if (cause.predicate)
		printf("# %s actual=" UINT64_FORMAT " expected=" UINT64_FORMAT " result=%d\n",
			   cause.predicate, cause.actual, cause.expected, (int)result);
	UT_ASSERT_EQ(result, expected);
	/* A sealed interval either certifies these bindings or returns the
	 * original hard contradiction; neither case requests a cleanout retry. */
	UT_ASSERT_EQ(cause.decision, CLUSTER_PCM_DECISION_NONE);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &after));
	UT_ASSERT(memcmp(&local, &after, sizeof(local)) == 0);
	pi_end();
}

static void
rebind_local_suffix(BlockNumber block, SCN current, SCN earlier, SCN local_start,
					const uint8 incarnation[16], XLogRecPtr local_record_start,
					ResourceXApplyResult expected)
{
	rebind_local_interval(16389, block, current, earlier, local_start, current, 100, incarnation,
						  local_record_start, expected);
}

/* The page SCNs and incarnation in the two positive cases were recorded by
 * the same-tag resident and writer probes. WAL offsets and the sealed lower
 * endpoint are fixture inputs. Local and sealed WAL pins remain independent. */
static const uint8 rebind_index_incarnation[16]
	= { 0xab, 0x46, 0x8e, 0x33, 0xbe, 0x84, 0xe8, 0x03,
		0xa3, 0xdb, 0x91, 0xc0, 0x93, 0x36, 0x3d, 0x8a };

UT_TEST(test_rebind_last_inside_sealed_interval_block161)
{
	rebind_local_interval(16392, 161, UINT64CONST(144115188076424629), 1000, 199380, 199383, 72,
						  rebind_index_incarnation, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_last_inside_sealed_interval_block210)
{
	rebind_local_interval(16392, 210, UINT64CONST(216172782114352446), 1000, 272390, 272390, 40,
						  rebind_index_incarnation, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_last_version_conflicts)
{
	const SCN held = UINT64CONST(144115188076424629);

	/* Later than resident, equal clock from another node, immutable WAL
	 * reused for another version, and reversed local page chronology. */
	rebind_local_interval(16392, 161, held, 1000, 1004, held + 1, 220, rebind_index_incarnation, 40,
						  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	rebind_local_interval(16392, 161, held, 1000, 1004, scn_local(held), 220,
						  rebind_index_incarnation, 40, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	rebind_local_interval(16392, 161, held, 1000, 1004, 199383, 100, rebind_index_incarnation, 40,
						  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	rebind_local_interval(16392, 161, held, 1000, 199384, 199383, 72, rebind_index_incarnation, 40,
						  RESOURCE_X_APPLY_RECOVERY_BLOCKED);
}

UT_TEST(test_rebind_equal_resident_with_new_local_first_node2)
{
	const uint8 inc[16] = { 0xd5, 0x18, 0x2a, 0xb1, 0xe7, 0xfc, 0xf4, 0x7c,
							0x4b, 0xe8, 0xb2, 0x5e, 0xc6, 0x4d, 0xd6, 0x71 };

	rebind_local_suffix(744, UINT64CONST(144115188076420738), UINT64CONST(216172782114348577),
						UINT64CONST(144115188076420738), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_equal_resident_with_new_local_first_node1)
{
	const uint8 inc[16] = { 0xe7, 0x42, 0x30, 0xd4, 0x57, 0x76, 0x3b, 0x35,
							0x6f, 0x60, 0x85, 0x68, 0xaa, 0x57, 0x25, 0x47 };

	rebind_local_suffix(744, UINT64CONST(72057594038493513), UINT64CONST(216172782114349239),
						UINT64CONST(72057594038493513), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_first_node3_block744)
{
	const uint8 inc[16] = { 0xcb, 0x15, 0xce, 0xc8, 0xd4, 0x04, 0xbf, 0xe6,
							0x82, 0x43, 0x15, 0x5b, 0xb3, 0xb5, 0xb4, 0xa4 };

	rebind_local_suffix(744, UINT64CONST(72057594038491730), UINT64CONST(72057594038491548),
						UINT64CONST(216172782114347543), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_first_node3_block758)
{
	const uint8 inc[16] = { 0xd8, 0x1f, 0x78, 0x8f, 0xb2, 0x3f, 0x5f, 0xa4,
							0x6d, 0x38, 0x99, 0x94, 0xc7, 0xd2, 0x8d, 0x24 };

	rebind_local_suffix(758, UINT64CONST(565413), UINT64CONST(144115188076420847),
						UINT64CONST(216172782114349139), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_first_node1_block765)
{
	const uint8 inc[16] = { 0x99, 0xb9, 0x4a, 0xbc, 0x66, 0xc4, 0x2f, 0x4d,
							0x6a, 0x5e, 0x82, 0xc7, 0x2c, 0x43, 0x07, 0x8d };

	rebind_local_suffix(765, UINT64CONST(72057594038502916), UINT64CONST(574608),
						UINT64CONST(72057594038502714), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_first_before_sealed_first)
{
	const uint8 inc[16] = { 0x99, 0xb9, 0x4a, 0xbc, 0x66, 0xc4, 0x2f, 0x4d,
							0x6a, 0x5e, 0x82, 0xc7, 0x2c, 0x43, 0x07, 0x8d };

	rebind_local_suffix(765, UINT64CONST(72057594038502916), UINT64CONST(574608),
						UINT64CONST(574607), inc, 40, RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_rebind_local_first_equal_time_other_origin)
{
	const uint8 inc[16] = { 0x99, 0xb9, 0x4a, 0xbc, 0x66, 0xc4, 0x2f, 0x4d,
							0x6a, 0x5e, 0x82, 0xc7, 0x2c, 0x43, 0x07, 0x8d };

	rebind_local_suffix(765, UINT64CONST(72057594038502916), UINT64CONST(574608),
						UINT64CONST(72057594038502544), inc, 40, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
}

UT_TEST(test_rebind_one_WAL_record_cannot_identify_two_page_versions)
{
	const uint8 inc[16] = { 1 };

	rebind_local_suffix(765, UINT64CONST(72057594038502916), UINT64CONST(574608),
						UINT64CONST(72057594038502714), inc, 100,
						RESOURCE_X_APPLY_RECOVERY_BLOCKED);
}

/* Release the physical ACK through its owner before reusing the same
 * resource in a later native ownership generation. */
static void
settled_source_resident(bool conflicting_page)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXIntentSlot ack;
	ClusterPcmResourceXMasterState before;
	ClusterPcmLocalPiSnapshotV1 after;
	PGIOAlignedBlock captured;

	if (!pi_resident_quiet(&f, &base, &ack)) {
		UT_ASSERT(false);
		return;
	}
	base.generation += 2;
	base.reservation_token += 2;
	memcpy(captured.data, f.source.page.data, BLCKSZ);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, captured.data),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			++fake_pcm_clock_us));
	before = *f.source.m.state;
	if (conflicting_page) {
		captured.data[BLCKSZ - 1] ^= 1;
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, captured.data),
			RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	} else {
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_resident_image_preserved_exact(&base, captured.data),
			RESOURCE_X_APPLY_APPLIED);
		{
			ResourceXDecodedFrame replay = pi_resident_settlement(&f);

			UT_ASSERT_EQ(clean_receive(&replay), RESOURCE_X_APPLY_DUPLICATE);
			clean_send(&f.source.m.state->holder_status_intent.slot);
		}
		UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
		UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	}
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(base.tag, &after));
	UT_ASSERT(memcmp(&f.local, &after, sizeof(after)) == 0);
	pi_end();
}
UT_TEST(test_settled_source_resamples_native_then_dispatches)
{
	settled_source_resident(false);
}
UT_TEST(test_settled_source_rejects_conflicting_resident)
{
	settled_source_resident(true);
}
#include "test_cluster_resident_preserved.h"
#include "test_cluster_pi_rebind_endpoints.h"

int
main(void)
{
	UT_PLAN(89 + rebind_endpoint_matrix(false));
	rebind_endpoint_matrix(true);
	UT_RUN(test_settled_source_resamples_native_then_dispatches);
	UT_RUN(test_settled_source_rejects_conflicting_resident);
	UT_RUN(test_disk_covers_older_or_equal_pi);
	UT_RUN(test_sealed_current_mapping_survives_only_unissued_reservation_turnover);
	UT_RUN(test_original_X_to_N_source_retires_after_unissued_token_turnover);
	UT_RUN(test_unissued_token_turnover_keeps_original_PI_until_typed_retirement);
	UT_RUN(test_pi_master_arms_settlement_without_retiring_pi);
	UT_RUN(test_pi_transport_settlement_keeps_original_body_and_wal_scope);
	UT_RUN(test_pi_retirement_after_transport_releases_body_with_ack_still_owned);
	UT_RUN(test_pi_retirement_before_transport_keeps_original_sends_and_body);
	UT_RUN(test_pi_wrong_latest_binding_cannot_publish_a_carrier);
	UT_RUN(test_pi_complete_chain_keeps_original_pi_bitmap_and_consumes_requester);
	UT_RUN(test_pi_data_and_structural_proof_must_cover_both_scopes);
	UT_RUN(test_pi_transport_replay_cannot_release_a_carrier_or_republish_old_a);
	UT_RUN(test_pi_membership_freeze_keeps_independent_carrier);
	UT_RUN(test_pi_malformed_carrier_is_invalid_in_original_stop_census);
	UT_RUN(test_pi_successor_requires_service_identity_for_quiet_pi);
	UT_RUN(test_pi_original_wal_floor_counts_both_owners_and_releases_exact_refs);
	UT_RUN(test_pi_quiet_and_no_image_cleanup_preserve_independent_wal_duty);
	UT_RUN(test_pi_proof_window_change_keeps_both_owned_responsibilities);
	UT_RUN(test_resident_PI_requires_independent_exact_body_without_retiring_owners);
	UT_RUN(test_resident_PI_rejects_uncovered_bytes_identity_and_malformed_carrier);
	UT_RUN(test_resident_PI_DATA_retirement_keeps_original_transport_and_allows_refill);
	UT_RUN(test_pi_capacity_S_transport_and_ACK_wait_for_original_owners);
	UT_RUN(test_pi_capacity_X_transport_and_ACK_wait_for_original_owners);
	UT_RUN(test_pi_capacity_does_not_turn_invalid_ACK_or_old_A_into_wait);
	UT_RUN(test_resident_PI_waits_before_request_until_real_transport_and_ACK_quiet);
	UT_RUN(resident_successor_waits_for_original_settlement_and_ack_events);
	UT_RUN(resident_page_ACK_uses_original_deadline_and_rechecks_unrelated_broadcast);
	UT_RUN(test_resident_PI_pre_request_scope_native_and_receipt_guards);
	UT_RUN(test_resident_PI_ACK_wait_keeps_exact_master_session);
	UT_RUN(test_resident_PI_local_master_uses_retired_full_receipt_after_DONE);
	UT_RUN(test_initial_residency_cannot_discharge_existing_local_PI);
	UT_RUN(test_non_source_revocation_preserves_prior_PI_through_local_master_settlement);
	UT_RUN(test_master_upgrades_its_own_shared_copy_before_old_PI_DATA);
	UT_RUN(test_reacquired_current_serves_new_reader_with_prior_non_source_PI);
	UT_RUN(test_reacquired_shared_holder_preserves_PI_through_second_non_source_revocation);
	UT_RUN(test_local_PI_without_A_seals_before_resident_overwrite);
	UT_RUN(test_local_PI_cannot_be_sent_as_an_authorized_holder_image);
	UT_RUN(test_local_PI_late_native_or_bytes_cannot_replace_original_body);
	UT_RUN(test_local_PI_requires_original_page_WAL_before_sealing);
	UT_RUN(test_local_PI_only_typed_DATA_can_retire_the_sealed_body);
	UT_RUN(test_local_PI_membership_freeze_preserves_the_original_debt);
	UT_RUN(test_local_PI_stop_census_keeps_valid_recovery_debt);
	UT_RUN(test_live_source_claim_orders_retained_settlement_without_new_frame);
	UT_RUN(test_live_source_completion_rejects_every_changed_claim_byte);
	UT_RUN(test_old_claim_return_cannot_take_real_successor_service);
	UT_RUN(test_master_head_waits_for_live_claim_and_original_settlement_ACK);
	UT_RUN(test_quiet_local_pi_after_resident_ownership_cycle);
	UT_RUN(test_rebind_equal_resident_with_new_local_first_node2);
	UT_RUN(test_rebind_equal_resident_with_new_local_first_node1);
	UT_RUN(test_rebind_local_first_node3_block744);
	UT_RUN(test_rebind_local_first_node3_block758);
	UT_RUN(test_rebind_local_first_node1_block765);
	UT_RUN(test_rebind_one_WAL_record_cannot_identify_two_page_versions);
	UT_RUN(test_rebind_last_inside_sealed_interval_block161);
	UT_RUN(test_rebind_last_inside_sealed_interval_block210);
	UT_RUN(test_rebind_local_last_version_conflicts);
	UT_RUN(test_rebind_local_first_before_sealed_first);
	UT_RUN(test_rebind_local_first_equal_time_other_origin);
	UT_RUN(local_fence_successor);
	UT_RUN(local_fence_backstep);
	UT_RUN(local_first_earlier);
	UT_RUN(local_first_corrupt);
	UT_RUN(local_last_earlier);
	UT_RUN(local_last_corrupt);
	UT_RUN(foreign_seal_equal);
	UT_RUN(foreign_seal_crc);
	UT_RUN(local_page_conflict);
	UT_RUN(local_page_free_space);
	UT_RUN(pair_duplicate_pi_ref);
	UT_RUN(pair_single_pi_ref);
	UT_RUN(pair_corrupt_image);
	UT_RUN(pair_valid_image);
	UT_RUN(pair_page_conflict);
	UT_RUN(pair_page_free_space);
	UT_RUN(pair_fence_successor);
	UT_RUN(pair_fence_backstep);
	UT_RUN(pair_first_earlier);
	UT_RUN(pair_first_corrupt);
	UT_RUN(pair_last_earlier);
	UT_RUN(pair_last_corrupt);
	UT_RUN(metadata_fence_successor);
	UT_RUN(metadata_fence_current);
	UT_RUN(local_live_wal_conflict);
	UT_RUN(local_live_wal_match);
	UT_RUN(pair_live_wal_conflict);
	UT_RUN(pair_live_wal_match);
	UT_RUN(metadata_dispatch_requires_page_recheck);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

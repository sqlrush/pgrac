/*-------------------------------------------------------------------------
 *
 * test_pi_cell_holder.c
 *	  Test revocation at a shared past-image holder.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_holder.c
 *
 * NOTES
 *	  Non-source SHARE holder ordered to revoke by a remote X requester.
 *	  The peer's authenticated frame and the native snapshot are fixture
 *	  inputs.
 *
 *-------------------------------------------------------------------------
 */
#define cluster_gcs_block_compute_checksum g2_original_checksum
#include "test_pi_cell_holder_fixture.inc"
#undef cluster_gcs_block_compute_checksum
#include "test_pi_cell_states.h"
#include "cluster/cluster_page_image_compare.h"

static PiFixture *old_owner;
static enum PiCell cell;
static BufferTag page_tag;
static bool space_bound_control;
static bool space_conflict, space_block0_advance;
static bool space_retire_before_publish;
static bool space_successor, space_trace_off, space_invalid_ancestor;
static bool wait_for_wal_source;
static bool shifted_wal_start;
static PiFixture *retiring_pi;
static unsigned retired_at_checksum;

/* The PCM producer seals an outgoing envelope outside entry_lock, between
 * the source snapshot and installation. Retire through the real DATA path. */
uint32
cluster_gcs_block_compute_checksum(const char *page)
{
	if (retiring_pi != NULL && fake_lwlock_depth == 0) {
		PiFixture *owner = retiring_pi;

		retiring_pi = NULL;
		local_pi_covered = true;
		UT_ASSERT(pi_retire(owner, true));
		UT_ASSERT_EQ(owner->source.m.state->pi_carrier.pi_refs, 0);
		retired_at_checksum++;
	}
	return g2_original_checksum(page);
}

static void
bind_old_frame(const ResourceXDecodedFrame *frame)
{
	ResourceXDecodedFrame *block = &old_owner->source.block;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	ResourceXWireReject reject;
	uint16 len;

	UT_ASSERT(frame == block);
	block->common.logical_assertion.resource = page_tag;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, block, bytes, sizeof(bytes),
											 &len, &reject));
	UT_ASSERT(
		cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, len, block, &reject));
}

static void
seed_old_body(Page page, ClusterPageWalBindingV1 *wal)
{
	ClusterPageWalBindingV1 *first = &old_owner->first;
	wal->identity.locator = BufTagGetRelFileLocator(&page_tag);
	wal->identity.forknum = page_tag.forkNum;
	wal->identity.blockno = page_tag.blockNum;
	memcpy(wal->version.segment_incarnation, inc_786, sizeof(inc_786));
	first->identity = wal->identity;
	memcpy(first->version.segment_incarnation, inc_786, sizeof(inc_786));
	wal->version.mutation_token = old_786;
	if (page_tag.forkNum == SPACE_FORKNUM)
		seed_identity_page(page, wal);
	else {
		resident_test_page = TEST_HEAP;
		seed_managed_page(page, wal);
		((PageHeader)page)->pd_block_scn = old_786;
	}
}

static bool
original_release(ReplaceFixture *f, ResourceXDecodedFrame *next)
{
	ClusterPcmOwnSnapshot quiet;
	ResourceXDecodedFrame receipt;
	/* The second frame uses a different remote requester and a fresh E. */
	if (coverage_space)
		pi_seed_page = seed_identity_page;
	if (!pi_start_target_service_connection(&f->old, true, 2, PCM_STATE_S, PCM_STATE_S, 0, 2))
		return false;
	*next = f->old.source.block;
	pi_end();
	old_owner = &f->old;
	pi_seed_page = seed_old_body;
	pi_before_remote_forward = bind_old_frame;
	if (!pi_start_target_service_connection(&f->old, true, 2, PCM_STATE_X, PCM_STATE_X, 0, 2))
		return false;
	pi_before_remote_forward = NULL;
	pi_seed_page = NULL;
	quiet = f->old.source.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
					 &f->old.source.block, 2, 7, &f->old.source.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	f->block = f->old.source.block;
	f->old.source.done.has_acquire_decision = true;
	f->old.source.done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	clean_send(&f->old.source.m.state->holder_status_intent.slot);
	clean_send(&f->old.source.m.state->holder_image_intent);
	if (cell != PI_TRANSPORT) {
		receipt = replace_receipt(f);
		UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
		clean_send(&f->old.source.m.state->holder_status_intent.slot);
	}
	f->prepared = quiet;
	f->prepared.pcm_state = PCM_STATE_S;
	f->prepared.buffer_type = BUF_TYPE_SCUR;
	f->prepared.flags = PCM_OWN_FLAG_REVOKING;
	f->prepared.generation++;
	f->prepared.reservation_token += 2;
	next->common.logical_assertion.resource = page_tag;
	next->common.logical_assertion.requester_node = 3;
	next->common.assertion_sequence++;
	next->common.base_authority_generation = f->block.common.authority_generation;
	next->common.authority_generation = next->common.base_authority_generation + 1;
	next->common.target_mode = PCM_STATE_X;
	next->body.acquire_decision.enqueue_order++;
	next->body.acquire_decision.source_service_generation++;
	next->body.acquire_decision.episode.requester_incarnation
		= next->body.acquire_decision.holders[3].boot_incarnation;
	next->body.acquire_decision.source_node = 2;
	next->body.acquire_decision.required_holders_bitmap
		= next->body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	return !ut_current_failed;
}

/* A non-source holder witnesses the revoke but does not supply the page.
 * The master receipt therefore carries the selected source's page proof. */
static bool
finish_non_source(ReplaceFixture *f, const ClusterPageWalBindingV1 *wal, Page page,
				  bool recheck_next)
{
	ResourceXDecodedFrame grant = f->block, receipt = { 0 };
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	ResourceXWireReject reject;
	uint16 len;
	ClusterPcmOwnSnapshot released = f->finished;
	ClusterPcmResourceXMasterState *s = f->old.source.m.state;

	released.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
					 &f->block, 2, 7, &f->finished, &released),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->holder_status_intent.slot);
	if (s->holder_image_intent.state != RESOURCE_X_INTENT_SLOT_EMPTY)
		clean_send(&s->holder_image_intent);
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = grant.common.logical_assertion.requester_node;
	grant.common.sender_connection_generation = PGRAC_RESOURCE_X_RETAINED_SENDER_GENERATION;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes, sizeof(bytes),
										&len, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, len, &grant,
										   &reject))
		return false;
	receipt.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	receipt.has_acquire_decision = true;
	receipt.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	receipt.common = f->block.common;
	receipt.common.action_node = cluster_node_id;
	receipt.common.outcome = RESOURCE_X_OUTCOME_OK;
	/* Retain the authenticated FORWARD connection in the receipt. */
	receipt.body.acquire_completion.decision = grant.body.acquire_decision;
	receipt.body.acquire_completion.native_generation
		= grant.body.acquire_decision.episode.base_generation + 1;
	receipt.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	receipt.body.acquire_completion.page_scn = ((PageHeader)page)->pd_block_scn;
	receipt.body.acquire_completion.page_lsn = wal->record_end;
	receipt.body.acquire_completion.page_crc32c = cluster_gcs_block_compute_checksum(page);
	UT_ASSERT(clean_encode(&receipt));
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	clean_send(&s->holder_status_intent.slot);
	UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(s->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	if (!recheck_next)
		return !ut_current_failed;
	/* The original X holder now needs ordinary access again, after a local
	 * reservation turnover. Keep the independent first/last and stored seal. */
	released.generation += 2;
	released.reservation_token += 2;
	/* An equal-version rebind that supplies a different WAL record is a
	 * contradiction even when both page images are canonically equal. */
	bool different_record = wal->version.mutation_token == f->old.last.version.mutation_token
							&& !cluster_page_wal_same_mutation_v1(wal, &f->old.last);
	ClusterPcmResourceXPiCarrier before = s->pi_carrier;
	ClusterPcmResourceXHolderImage old_image = s->holder_image;
	ClusterWriterFailure cause = { 0 };
	ResourceXApplyResult r = cluster_pcm_lock_resource_x_resident_image_preserved_evidence(
		&released, page, false, wal, &cause, NULL);
	printf("# same-entry successor preserve=%d ref=%u transport=%u predicate=%s\n", r,
		   s->pi_carrier.pi_refs, s->pi_carrier.transport_refs,
		   cause.predicate ? cause.predicate : "-");
	if (different_record) {
		UT_ASSERT_EQ(r, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(cause.predicate && strcmp(cause.predicate, "resident_image_record") == 0);
		UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
		UT_ASSERT(memcmp(&old_image, &s->holder_image, sizeof(old_image)) == 0);
		if (ut_current_failed)
			return false;
		/* The retained bytes and original record still authenticate this rebind. */
		r = cluster_pcm_lock_resource_x_resident_image_preserved_layout(
			&released, f->old.source.page.data, false, &f->old.last);
	}
	UT_ASSERT_EQ(r, RESOURCE_X_APPLY_APPLIED);
	return !ut_current_failed;
}

/* Fill the real detached source pool with distinct owners. Only the final
 * source release makes a new owner eligible. Drive the same LMS claim from
 * there through the ordinary capture, publish and receipt checks below. */
static bool
resume_after_wal_slot(ReplaceFixture *f, ClusterPageWalBindingV1 *wal, Page resident,
					  ResourceXSourceDrainWork *work)
{
	ClusterPageWalRefV1 held[256] = { 0 };
	ClusterPageWalBindingV1 filler = *wal;
	ClusterPcmResourceXPiCarrier before = f->old.source.m.state->pi_carrier;
	ResourceXSourceDrainWork next = { 0 };
	int count = 0;

	while (count < lengthof(held)) {
		filler.source.claim.identity.origin_owner_incarnation = 1000 + count;
		if (!cluster_page_wal_ref_retain_v1(&filler, &held[count]))
			break;
		count++;
	}
	UT_ASSERT(count > 0 && count < lengthof(held));
	if (count == 0 || count == lengthof(held))
		goto done;
	wal->source.claim.identity.origin_owner_incarnation = 2000;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 work, 7, &f->prepared, resident, wal, 83, 61, false),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, &f->old.source.m.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(work, RESOURCE_X_APPLY_LOCAL_WAIT),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(!replace_claim(&next));
	UT_ASSERT(cluster_page_wal_ref_release_v1(&held[--count]));
	UT_ASSERT(replace_claim(&next));
	UT_ASSERT_EQ(next.attempt_generation, work->attempt_generation + 2);
	UT_ASSERT(memcmp(&next.request, &work->request, sizeof(next.request)) == 0);
	if (!ut_current_failed)
		*work = next;
done:
	while (count)
		UT_ASSERT(cluster_page_wal_ref_release_v1(&held[--count]));
	return !ut_current_failed;
}

static void
holder_cell(void)
{
	ReplaceFixture f = { 0 };
	ResourceXDecodedFrame next, old_block, receipt;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState *state;
	ClusterPcmResourceXPiCarrier carrier;
	ClusterPcmResourceXHolderImage image;
	ClusterPcmResourceXLocalPiBody sealed;
	ClusterPcmLocalPiSnapshotV1 local, after;
	PcmAuthoritySnapshot dir = { 0 }, final_dir = { 0 };
	ClusterPageWalBindingV1 wal, absent = { 0 };
	PGAlignedBlock resident;
	ResourceXApplyResult r;
	int references;

	page_tag = make_tag(786);
	page_tag.dbOid = 5;
	page_tag.relNumber = 16389;
	if (cell == PI_SPACE_NO_WAL) {
		coverage_space = true;
		coverage_space_block = 0;
		page_tag.forkNum = SPACE_FORKNUM;
		page_tag.blockNum = 0;
	}
	UT_ASSERT(original_release(&f, &next));
	if (ut_current_failed)
		return;
	state = f.old.source.m.state;
	if (cell == PI_EMPTY) {
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
		UT_ASSERT_EQ(state->pi_carrier.completed.pcm_state, PCM_STATE_N);
	}
	old_block = f.block;
	f.block = next;
	UT_ASSERT(replace_block_encode(&f));
	if (cell == PI_TRANSPORT) {
		carrier = state->pi_carrier;
		UT_ASSERT(carrier.transport_refs > 0);
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
			RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(memcmp(&carrier, &state->pi_carrier, sizeof(carrier)) == 0);
		f.block = old_block;
		receipt = replace_receipt(&f);
		UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
		clean_send(&state->holder_status_intent.slot);
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
		f.block = next;
		UT_ASSERT(replace_block_encode(&f));
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work));
	if (ut_current_failed)
		return;
	resident = f.old.source.page;
	wal = f.old.last;
	pi_cell_change(cell, &wal, resident.data);
	if (shifted_wal_start)
		wal.record_start--;
	if (shifted_wal_start || cell == PI_LSN_ORIGIN) {
		UT_ASSERT(cluster_page_wal_binding_matches_v1(&wal, BufTagGetRelFileLocator(&page_tag),
													  page_tag.forkNum, page_tag.blockNum,
													  resident.data));
		UT_ASSERT(cluster_page_wal_binding_matches_v1(
			&f.old.last, BufTagGetRelFileLocator(&page_tag), page_tag.forkNum, page_tag.blockNum,
			f.old.source.page.data));
		UT_ASSERT(cluster_page_resident_images_equal_v1(page_tag.forkNum, true, resident.data,
														f.old.source.page.data));
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&wal, &f.old.last));
	}
	if (wait_for_wal_source && !resume_after_wal_slot(&f, &wal, resident.data, &work))
		return;
	carrier = state->pi_carrier;
	image = state->holder_image;
	references = replace_references;
	UT_ASSERT_EQ(carrier.pi_refs, 1);
	uint32 bits = pi_cell_directory_bits(&page_tag);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &dir));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &local));
	cluster_trace_tx_identity = true;
	r = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		&work, 7, &f.prepared, resident.data, cell == PI_SPACE_NO_WAL ? &absent : &wal, 83, 61,
		false);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &final_dir));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &after));
	UT_ASSERT(memcmp(&dir, &final_dir, sizeof(dir)) == 0);
	UT_ASSERT(memcmp(&local, &after, sizeof(local)) == 0);
	printf("# holder result=%d pi=%u transport=%u revision=" UINT64_FORMAT "\n", r,
		   state->pi_carrier.pi_refs, state->pi_carrier.transport_refs,
		   state->pi_carrier.pi_revision);
	if (pi_refusal(cell) || shifted_wal_start || cell == PI_LSN_ORIGIN) {
		UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
		UT_ASSERT_EQ(r, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&image, &state->holder_image, sizeof(image)) == 0);
		UT_ASSERT(memcmp(&carrier, &state->pi_carrier, sizeof(carrier)) == 0);
		UT_ASSERT_EQ(references, replace_references);
		return;
	}
	UT_ASSERT_EQ(r, RESOURCE_X_APPLY_APPLIED);
	if (r != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.pi_revision, carrier.pi_revision + (cell == PI_NEWER));
	UT_ASSERT(memcmp(&carrier.first, &state->pi_carrier.first, sizeof(carrier.first)) == 0);
	memcpy(&sealed, state->holder_image.payload + RESOURCE_X_WITNESS_V4_BYTES, sizeof(sealed));
	if (cell == PI_EQUAL) {
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&sealed.last, &wal));
		UT_ASSERT(memcmp(&carrier.last, &state->pi_carrier.last, sizeof(carrier.last)) == 0);
		UT_ASSERT_EQ(references, replace_references);
	}
	UT_ASSERT(memcmp(sealed.page, cell == PI_NEWER ? resident.data : f.old.source.page.data, BLCKSZ)
			  == 0);
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);

	if (cell == PI_REPLAY) {
		carrier = state->pi_carrier;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.block, 2, 7, &f.prepared, &f.finished),
					 RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&carrier, &state->pi_carrier, sizeof(carrier)) == 0);
	}
	UT_ASSERT(finish_non_source(&f, &wal, resident.data, true));
}

/* CREATE alone owns block zero. Its first and last record are the same. */
static void
seed_created_identity(Page page, ClusterPageWalBindingV1 *binding)
{
	seed_identity_page(page, binding);
	old_owner->first = *binding;
}

static void
selected_source_cell(void)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState *s;
	ClusterPcmLocalPiSnapshotV1 before_scope, after_scope;
	ClusterPcmResourceXPiCarrier before;
	ClusterPcmResourceXHolderImage old_image;
	PcmAuthoritySnapshot dir = { 0 }, after_dir = { 0 };
	ResourceXDecodedFrame sent, receipt;
	ResourceXWireReject reject;
	ClusterPageWalBindingV1 wal, absent = { 0 };
	PGAlignedBlock page;
	ResourceXApplyResult r;
	int references;

	coverage_holder = PCM_STATE_S;
	resident_test_page = TEST_HEAP;
	pi_seed_page = seed_managed_page;
	if (cell == PI_SPACE_NO_WAL) {
		coverage_space = true;
		coverage_space_block = 0;
		old_owner = &f.old;
		pi_seed_page = space_invalid_ancestor ? seed_created_identity : seed_identity_page;
		UT_ASSERT(
			pi_start_target_service_connection(&f.old, true, 2, PCM_STATE_S, PCM_STATE_S, 0, 2));
		if (ut_current_failed)
			return;
		f.request = pi_request(&f.old);
		UT_ASSERT_EQ(clean_receive(&f.request), RESOURCE_X_APPLY_APPLIED);
		clean_send(&f.old.source.m.state->holder_status_intent.slot);
		f.block = f.old.source.block;
		f.block.common.logical_assertion.requester_node = 3;
		f.block.common.assertion_sequence++;
		f.block.common.base_authority_generation = f.block.common.authority_generation++;
		f.block.body.acquire_decision.enqueue_order++;
		f.block.body.acquire_decision.source_service_generation++;
		f.block.body.acquire_decision.episode.requester_incarnation
			= f.block.body.acquire_decision.holders[3].boot_incarnation;
		UT_ASSERT(replace_block_encode(&f));
		f.prepared = f.old.source.prepared;
		f.finished = f.old.source.finished;
	} else
		UT_ASSERT(replace_start_phase(&f, cell == PI_TRANSPORT ? 1 : 2));
	if (ut_current_failed)
		return;
	s = f.old.source.m.state;
	page_tag = f.old.local.resource;
	if (cell == PI_EMPTY) {
		/* The first authenticated acquisition created the original body. */
		UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 77, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work));
	if (ut_current_failed)
		return;
	if (cell == PI_TRANSPORT) {
		before = s->pi_carrier;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
						 &work, 7, &f.prepared, f.old.source.page.data, &f.old.last, 83, 61, true),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
						 &work, RESOURCE_X_APPLY_LOCAL_WAIT),
					 RESOURCE_X_APPLY_APPLIED);
		clean_send(&s->holder_status_intent.slot);
		UT_ASSERT(replace_claim(&work) || replace_claim(&work));
		if (ut_current_failed)
			return;
	}
	page = f.old.source.page;
	wal = f.old.last;
	pi_cell_change(cell, &wal, page.data);
	before = s->pi_carrier;
	old_image = s->holder_image;
	references = replace_references;
	uint32 bits = pi_cell_directory_bits(&page_tag);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &dir));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &before_scope));
	if (cell == PI_SPACE_NO_WAL) {
		ResourceXApplyResult lms;

		/* Exercise the LMS dispatch before anything else can publish this claim. */
		f.page = page;
		f.last = space_bound_control ? wal : absent;
		if (space_conflict && !space_block0_advance) {
			if (space_bound_control)
				f.last.record_crc ^= 1;
			else
				f.page.data[BLCKSZ - 1] ^= 1;
		}
		if (space_successor || space_block0_advance) {
			pi_cell_change(PI_NEWER, &f.last, f.page.data);
			seed_identity_page(f.page.data, &f.last);
			if (space_block0_advance)
				f.last.info = XLOG_SMGR_SPACE_RESERVATION | XLR_SPECIAL_REL_UPDATE;
		}
		coverage_fixture = &f;
		coverage_holder = PCM_STATE_N; /* snapshot/copy are controlled native leaves */
		NBuffers = 8;
		wb_shared = calloc(1, sizeof(*wb_shared));
		UT_ASSERT(wb_shared != NULL);
		if (!wb_shared)
			return;
		SpinLockInit(&wb_shared->lock);
		pg_atomic_init_u64(&wb_shared->local_revision, 1);
		wb_shared->bgwriter_procno = -1;
		cluster_trace_tx_identity = cluster_trace_block_io = !space_trace_off;
		MyBackendType = B_LMS;
		coverage_expected_fail_closed = space_conflict;
		coverage_refusals = 0;
		if (space_invalid_ancestor) {
			/* The original queued proof owns a sealed CREATE. Its later
			 * ADVANCE changes block one only, leaving block zero at CREATE. */
			UT_ASSERT_EQ(cluster_pi_writeback_source_begin_v1(&work, &f.block),
						 CLUSTER_CONTROL_ROOT_OK_PRIMARY);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_QUEUED);
			UT_ASSERT_EQ(s->holder_coverage_claimed, 1);
			UT_ASSERT(memcmp(&wb_shared->source_request.work, &work, sizeof(work)) == 0);
			UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
			UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
			UT_ASSERT_EQ(references, replace_references);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &work, RESOURCE_X_APPLY_BAD_STATE),
						 RESOURCE_X_APPLY_APPLIED);
			MyBackendType = B_BG_WRITER;
			coverage_clock_fixed = true;
			coverage_input_current = true;
			coverage_expected_fail_closed = true;
			coverage_close_gate = true;
			coverage_refusals = 0;
			UT_ASSERT(wb_source_tick());
			UT_ASSERT_EQ(coverage_refusals, 1);
			UT_ASSERT(
				!cluster_pcm_lock_resource_x_gate_open_exact(f.block.common.resource_formation));
			if (space_trace_off)
				UT_ASSERT(coverage_last_end[0] == 0);
			else
				UT_ASSERT(strstr(coverage_last_end, "coverage=space_live_identity_token_conflict")
						  != NULL);
			UT_ASSERT_EQ(coverage_plans, 1);
			UT_ASSERT_EQ(coverage_releases, 1);
			UT_ASSERT(!coverage_input_pinned && wb_notice == NULL);
			UT_ASSERT_EQ(wb_shared->inbound_pid, 0);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
			UT_ASSERT_EQ(s->holder_coverage_claimed, 0);
			UT_ASSERT_EQ(s->holder_coverage_forward.valid, 0);
			UT_ASSERT(!wb_source_tick());
			UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
			UT_ASSERT(memcmp(&old_image, &s->holder_image, sizeof(old_image)) == 0);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &after_scope));
			UT_ASSERT(memcmp(&before_scope, &after_scope, sizeof(before_scope)) == 0);
			UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
			UT_ASSERT_EQ(references, replace_references);
			printf("# SPACE/0 refused %u, released %u, queue %d, PI revision " UINT64_FORMAT "\n",
				   coverage_refusals, coverage_releases, wb_shared->inbound_state,
				   s->pi_carrier.pi_revision);
			return;
		}
		if (space_retire_before_publish)
			retiring_pi = &f.old;
		lms = coverage_lms_capture(&f, &work);
		coverage_expected_fail_closed = false;
		printf("# SPACE selected: LMS=%d wb_queued=%d original_claim=%u plans=%u\n", lms,
			   wb_shared->inbound_state == WB_QUEUED, s->holder_coverage_claimed, coverage_plans);
		if (space_successor) {
			UT_ASSERT_EQ(lms, RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
			UT_ASSERT_EQ(coverage_plans, 0);
			UT_ASSERT_EQ(s->pi_carrier.pi_revision, before.pi_revision + 1);
			UT_ASSERT_EQ(s->pi_carrier.transport_refs, 1);
			UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
			UT_ASSERT(memcmp(&before.first, &s->pi_carrier.first, sizeof(before.first)) == 0);
			UT_ASSERT(cluster_resource_x_wire_decode(
				RESOURCE_X_MSG_IMAGE_OR_GRANT, s->holder_image.payload,
				s->holder_image.payload_bytes, &sent, &reject));
			UT_ASSERT(memcmp(sent.body.acquire_image.original_image.page_bytes, f.page.data, BLCKSZ)
					  == 0);
			UT_ASSERT(cluster_page_wal_same_mutation_v1(
				&sent.body.acquire_image.original_image.page_wal, &f.last));
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
							 &f.block, 2, 7, &f.prepared, &f.finished),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, lms),
						 RESOURCE_X_APPLY_APPLIED);
			clean_send(&s->holder_status_intent.slot);
			clean_send(&s->holder_image_intent);
			receipt = replace_receipt(&f);
			UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
			clean_send(&s->holder_status_intent.slot);
			UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
			UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
			return;
		}
		if (space_retire_before_publish) {
			UT_ASSERT_EQ(retired_at_checksum, 1);
			UT_ASSERT_EQ(coverage_refusals, 0);
			UT_ASSERT_EQ(s->pi_carrier.pi_refs, 0);
			if (lms == RESOURCE_X_APPLY_APPLIED) {
				UT_ASSERT(cluster_resource_x_wire_decode(
					RESOURCE_X_MSG_IMAGE_OR_GRANT, s->holder_image.payload,
					s->holder_image.payload_bytes, &sent, &reject));
				UT_ASSERT_EQ(sent.body.acquire_image.original_image.image_flags
								 & RESOURCE_X_IMAGE_HAS_WAL,
							 0);
				UT_ASSERT(
					memcmp(sent.body.acquire_image.original_image.page_bytes, f.page.data, BLCKSZ)
					== 0);
				UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
								 &f.block, 2, 7, &f.prepared, &f.finished),
							 RESOURCE_X_APPLY_APPLIED);
				UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, lms),
							 RESOURCE_X_APPLY_APPLIED);
				clean_send(&s->holder_status_intent.slot);
				clean_send(&s->holder_image_intent);
				receipt = replace_receipt(&f);
				UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
				clean_send(&s->holder_status_intent.slot);
				UT_ASSERT_EQ(s->pi_carrier.pi_refs, 0);
				UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
			} else {
				UT_ASSERT_EQ(lms, RESOURCE_X_APPLY_REOBSERVE);
				UT_ASSERT_EQ(s->holder_image.valid, 0);
				UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
				UT_ASSERT(s->holder_coverage_forward.valid != 0);
			}
			return;
		}
		if (space_conflict) {
			UT_ASSERT_EQ(lms, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
			UT_ASSERT_EQ(coverage_refusals, 1);
			UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
			UT_ASSERT_EQ(s->holder_coverage_claimed, 0);
			UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &after_scope));
			UT_ASSERT(memcmp(&before_scope, &after_scope, sizeof(before_scope)) == 0);
			UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
			UT_ASSERT(memcmp(&old_image, &s->holder_image, sizeof(old_image)) == 0);
			UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
			UT_ASSERT_EQ(references, replace_references);
			return;
		}
		if (lms == RESOURCE_X_APPLY_LOCAL_WAIT) {
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, lms),
						 RESOURCE_X_APPLY_APPLIED);
			ResourceXSourceDrainWork next;
			bool ready = replace_claim(&next) || replace_claim(&next);
			printf("# SPACE after returning wait: reclaim=%d bgwriter=%d pi=%u transport=%u\n",
				   ready, wb_shared->inbound_state, s->pi_carrier.pi_refs,
				   s->pi_carrier.transport_refs);
			if (ready) {
				UT_ASSERT(memcmp(&next.request, &work.request, sizeof(work.request)) == 0);
				printf("# SPACE subsequent LMS=%d\n", coverage_lms_capture(&f, &next));
			}
			UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
			UT_ASSERT(memcmp(&old_image, &s->holder_image, sizeof(old_image)) == 0);
			UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
		}
		UT_ASSERT_EQ(lms, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(wb_shared->inbound_state, WB_EMPTY);
		if (lms != RESOURCE_X_APPLY_APPLIED)
			return;
		r = lms;
	} else
		r = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &f.prepared, page.data, &wal, 83, 61, true);
	printf("# selected source capture=%d revision=" UINT64_FORMAT " pi=%u transport=%u\n", r,
		   s->pi_carrier.pi_revision, s->pi_carrier.pi_refs, s->pi_carrier.transport_refs);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &after_dir));
	UT_ASSERT(memcmp(&dir, &after_dir, sizeof(dir)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &after_scope));
	UT_ASSERT(memcmp(&before_scope, &after_scope, sizeof(before_scope)) == 0);
	if (pi_refusal(cell)) {
		UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
		UT_ASSERT_EQ(r, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
		UT_ASSERT(memcmp(&old_image, &s->holder_image, sizeof(old_image)) == 0);
		UT_ASSERT_EQ(references, replace_references);
		return;
	}
	UT_ASSERT_EQ(r, RESOURCE_X_APPLY_APPLIED);
	if (r != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(s->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(s->pi_carrier.pi_revision, before.pi_revision + (cell == PI_NEWER));
	if (cell == PI_SPACE_NO_WAL) {
		UT_ASSERT(memcmp(&before.first, &s->pi_carrier.first, sizeof(before.first)) == 0);
		UT_ASSERT(memcmp(&before.last, &s->pi_carrier.last, sizeof(before.last)) == 0);
		UT_ASSERT_EQ(replace_references, references);
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, s->holder_image.payload,
											 s->holder_image.payload_bytes, &sent, &reject));
	UT_ASSERT(memcmp(sent.body.acquire_image.original_image.page_bytes,
					 cell == PI_LSN_ORIGIN ? f.old.source.page.data : page.data, BLCKSZ)
			  == 0);
	if (cell == PI_SPACE_NO_WAL)
		UT_ASSERT(cluster_page_wal_same_mutation_v1(
			&sent.body.acquire_image.original_image.page_wal, &f.old.last));
	if (cell == PI_REPLAY) {
		before = s->pi_carrier;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f.block, 2, 7, &f.prepared, &f.finished),
					 RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, &s->pi_carrier, sizeof(before)) == 0);
	}
	clean_send(&s->holder_status_intent.slot);
	clean_send(&s->holder_image_intent);
	receipt = replace_receipt(&f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->holder_status_intent.slot);
	UT_ASSERT_EQ(s->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
	printf("# selected source settled: pi=%u transport=%u revision=" UINT64_FORMAT "\n",
		   s->pi_carrier.pi_refs, s->pi_carrier.transport_refs, s->pi_carrier.pi_revision);
}

#include "test_pi_cell_g2.h"

int
main(int argc, char **argv)
{
	bool selected = argc == 3 && strcmp(argv[1], "source") == 0;
	int index = argc == 2 || selected ? pi_cell_index(argv[argc - 1]) : -1;
	if (argc == 2 && strcmp(argv[1], "wal-slot-release") == 0) {
		cluster_page_wal_shmem_register(cluster_pcm_lock_resource_x_source_drain_content_released);
		wait_for_wal_source = true;
		index = PI_NEWER;
	}
	if (argc == 2 && strcmp(argv[1], "wal-start") == 0) {
		shifted_wal_start = true;
		index = PI_EQUAL;
	}
	if (selected && strcmp(argv[2], "space-retire") == 0) {
		space_retire_before_publish = true;
		index = PI_SPACE_NO_WAL;
	}
	if (selected
		&& (strcmp(argv[2], "space-newer") == 0 || strcmp(argv[2], "space-newer-no-trace") == 0)) {
		space_trace_off = strcmp(argv[2], "space-newer-no-trace") == 0;
		space_bound_control = true;
		space_successor = true;
		index = PI_SPACE_NO_WAL;
	}
	if (selected
		&& (strcmp(argv[2], "space-invalid-ancestor") == 0
			|| strcmp(argv[2], "space-invalid-ancestor-no-trace") == 0)) {
		space_invalid_ancestor = space_successor = space_bound_control = true;
		space_trace_off = strcmp(argv[2], "space-invalid-ancestor-no-trace") == 0;
		index = PI_SPACE_NO_WAL;
	}
	if (selected && strcmp(argv[2], "space-block0-advance") == 0) {
		space_block0_advance = space_bound_control = space_conflict = true;
		index = PI_SPACE_NO_WAL;
	}
	if (selected && strcmp(argv[2], "space-bound") == 0) {
		space_bound_control = true;
		index = PI_SPACE_NO_WAL;
	}
	if (argc == 4 && strcmp(argv[1], "gate") == 0) {
		g2_site = atoi(argv[2]);
		shifted_wal_start = g2_site == 2149 && strcmp(argv[3], "wal-start") == 0;
		g2_unchanged = strcmp(argv[3], "unchanged") == 0;
		g2_control = g2_unchanged || strcmp(argv[3], "control") == 0;
		if (g2_site == 2149)
			g2_version_cell = pi_cell_index(argv[3]);
		if (g2_site == 2149 && strcmp(argv[3], "space-partial") == 0)
			g2_version_cell = PI_SPACE_NO_WAL;
		if (!g2_control && g2_version_cell != PI_SPACE_NO_WAL && g2_version_cell != PI_NEWER
			&& g2_version_cell != PI_OLDER && g2_version_cell != PI_BYTES
			&& g2_version_cell != PI_LSN_ORIGIN && !shifted_wal_start
			&& strcmp(argv[3], "reject") != 0)
			return 2;
		UT_PLAN(1);
		UT_RUN(g2_holder_gate);
		UT_DONE();
		return ut_failed_count != 0;
	}
	if (selected
		&& (strcmp(argv[2], "space-missing-body-conflict") == 0
			|| strcmp(argv[2], "space-bound-wal-conflict") == 0)) {
		space_conflict = true;
		space_bound_control = strcmp(argv[2], "space-bound-wal-conflict") == 0;
		index = PI_SPACE_NO_WAL;
	}
	if (index < 0)
		return 2;
	cell = index;
	UT_PLAN(1);
	if (selected) {
		UT_RUN(selected_source_cell);
	} else {
		UT_RUN(holder_cell);
	}
	UT_DONE();
	return ut_failed_count != 0;
}

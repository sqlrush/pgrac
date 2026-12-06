/*-------------------------------------------------------------------------
 *
 * test_cluster_resource_x_source_prepare.c
 *	  Test directed holder preparation.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_resource_x_source_prepare.c
 *
 * NOTES
 *	  Directed holder prepare outcomes with the real PCM, wire and WAL
 *	  owners.
 *
 *-------------------------------------------------------------------------
 */
#include "test_cluster_source_coverage_replace.inc"

typedef struct PrepareGuard {
	ClusterPcmResourceXMasterState state;
	PcmAuthoritySnapshot authority;
	int references;
} PrepareGuard;

static struct StopPcmEntryLayout *
prepare_entry(void)
{
	return (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
}

static void
save_guard(ReplaceFixture *f, PrepareGuard *guard)
{
	guard->state = *f->old.source.m.state;
	guard->references = replace_references;
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(f->prepared.tag, &guard->authority));
}

static void
check_guard(ReplaceFixture *f, PrepareGuard *guard)
{
	PcmAuthoritySnapshot authority = { 0 };

	UT_ASSERT(cluster_pcm_lock_authority_snapshot(f->prepared.tag, &authority));
	UT_ASSERT(memcmp(&authority, &guard->authority, sizeof(authority)) == 0);
	UT_ASSERT(memcmp(&guard->state, f->old.source.m.state, sizeof(guard->state)) == 0);
	UT_ASSERT_EQ(replace_references, guard->references);
}

static void
check_result(ResourceXApplyResult result, ResourceXApplyResult expected)
{
	printf("# apply=%d expected=%d wait_exit=%d\n", result, expected,
		   result == RESOURCE_X_APPLY_LOCAL_WAIT ? capture_exit : 0);
	UT_ASSERT_EQ(result, expected);
}

static bool
non_source(ReplaceFixture *f)
{
	f->block.common.target_mode = PCM_STATE_X;
	f->block.body.acquire_decision.source_node = 2;
	f->block.body.acquire_decision.required_holders_bitmap
		= f->block.body.acquire_decision.holders_bitmap & ~(UINT32_C(1) << 3);
	f->prepared.semantic_buf_state = BM_TAG_VALID | BM_VALID;
	return replace_block_encode(f);
}

/* A non-source S-to-N settlement leaves a local-only PI body. The next
 * FORWARD carries a later grant to the original holder. */
static bool
settled_local(ReplaceFixture *f)
{
	ResourceXDecodedFrame receipt, next;
	ResourceXSourceDrainWork work = { 0 };
	ClusterPcmOwnSnapshot quiet;
	ClusterPcmResourceXMasterState *state;

	if (!replace_start(f, true))
		return false;
	next = f->block;
	state = f->old.source.m.state;
	f->page = f->old.source.page;
	f->last = f->old.last;
	if (!non_source(f))
		return false;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
					 &f->block, 2, 7, &f->prepared, f->page.data, &f->last, 83, 61, 86, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work));
	if (ut_current_failed)
		return false;
	f->finished = f->prepared;
	f->finished.generation++;
	f->finished.pcm_state = PCM_STATE_N;
	f->finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	quiet = f->finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f->block, 2, 7,
																			&f->finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	if (ut_current_failed)
		return false;
	next.common.assertion_sequence++;
	next.common.base_authority_generation = f->block.common.authority_generation + 1;
	next.common.authority_generation = next.common.base_authority_generation + 1;
	next.body.acquire_decision.holders[cluster_node_id].grant_generation
		= next.common.base_authority_generation;
	next.body.acquire_decision.enqueue_order++;
	next.body.acquire_decision.source_service_generation++;
	f->block = next;
	f->prepared.generation = quiet.generation + 1;
	f->prepared.reservation_token += 2;
	return replace_block_encode(f);
}

static ResourceXApplyResult
service_prepare(ReplaceFixture *f)
{
	return cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
		&f->block, 2, 7, &f->prepared, f->page.data, &f->last, 83, 61, 87, 61);
}

static void
check_image(ReplaceFixture *f, ResourceXApplyResult result)
{
	ClusterPcmResourceXMasterState *state = f->old.source.m.state;
	ResourceXDecodedFrame frame, receipt;
	ResourceXSourceDrainWork work;
	ResourceXWireReject reject;

	check_result(result, RESOURCE_X_APPLY_APPLIED);
	if (result != RESOURCE_X_APPLY_APPLIED)
		return;
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	if (f->block.body.acquire_decision.source_node == cluster_node_id) {
		UT_ASSERT_EQ(state->holder_image.kind, RESOURCE_X_WIRE_IMAGE_ENVELOPE);
		if (!cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT,
											state->holder_image.payload,
											state->holder_image.payload_bytes, &frame, &reject)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT(memcmp(frame.body.acquire_image.original_image.page_bytes, f->page.data, BLCKSZ)
				  == 0);
	} else {
		const uint8 *body = state->holder_image.payload + RESOURCE_X_WITNESS_V4_BYTES;

		UT_ASSERT_EQ(state->holder_image.kind, RESOURCE_X_WIRE_BLOCKED_TO_N);
		if (!cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCKED_TO_N,
											state->holder_image.payload,
											state->holder_image.payload_bytes, &frame, &reject)) {
			UT_ASSERT(false);
			return;
		}
		UT_ASSERT(!frame.body.acquire_witness.has_source_proof);
		UT_ASSERT(memcmp(body + offsetof(ClusterPcmResourceXLocalPiBody, page),
						 f->old.source.page.data, BLCKSZ)
				  == 0);
	}
	UT_ASSERT(resource_x_assertion_equal(&frame.common.logical_assertion,
										 &f->block.common.logical_assertion));

	/* Run the original native completion, both outbound owners and the
	 * master receipt. A pending descriptor alone cannot establish delivery. */
	work = prepare_entry()->resource_x_source_drain;

	if ((work.attempt_generation & 1) == 0) {
		cluster_pcm_lock_resource_x_source_drain_content_released();
		if (!replace_claim(&work) && !replace_claim(&work)) {
			UT_ASSERT(false);
			return;
		}
	}
	UT_ASSERT(resource_x_assertion_equal(&work.request.logical_assertion,
										 &frame.common.logical_assertion));
	f->finished = f->prepared;
	if (f->block.common.target_mode == PCM_STATE_X) {
		f->finished.generation++;
		f->finished.pcm_state = PCM_STATE_N;
		f->finished.buffer_type = BUF_TYPE_PI;
	} else
		f->finished.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	if (f->finished.pcm_state == PCM_STATE_N) {
		ClusterPcmOwnSnapshot quiet = f->finished;
		quiet.flags = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
						 &f->block, 2, 7, &f->finished, &quiet),
					 RESOURCE_X_APPLY_APPLIED);
	}
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(&work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	clean_send(&state->holder_image_intent);
	receipt = replace_receipt(f);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	clean_send(&state->holder_status_intent.slot);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
}

typedef enum PrepareCase {
	DIRECT_NEWER_IMAGE,
	DIRECT_EQUAL_IMAGE,
	DIRECT_WAL_CONFLICT,
	PROVED_IMAGE,
	ZERO_GENERATION,
	AUTHENTICATED_GENERATION,
	REVISION_LIMIT,
	REVISION_HEADROOM,
	RETAINED_FIRST,
	ORPHAN_FIRST,
	INVALID_FIRST,
	HALF_PAIR,
	COMPLETE_PAIR,
	BAD_RECEIPT,
	RETIRED_RECEIPT,
	CORRUPT_BODY,
	SEALED_BODY,
	WRONG_SEAL,
	WRONG_GRANT,
	INVALID_FORWARD_KIND,
	SOURCE_KIND,
	WITNESS_KIND,
	CHECKSUM_ONLY,
	DIFFERENT_CONTENT,
	SAME_BYTES_BAD_WAL,
	SAME_BYTES_OTHER_RECORD
} PrepareCase;

static void
prepare_case(PrepareCase which)
{
	ReplaceFixture f;
	PrepareGuard guard = { 0 };
	ClusterPcmResourceXMasterState *state;
	ResourceXApplyResult result;
	bool local = which >= CORRUPT_BODY;
	bool bare = which == ZERO_GENERATION || which == AUTHENTICATED_GENERATION
				|| which == CORRUPT_BODY || which == WRONG_GRANT || which == WRONG_SEAL
				|| which == WITNESS_KIND || which == CHECKSUM_ONLY || which == DIFFERENT_CONTENT
				|| which == SEALED_BODY || which == SAME_BYTES_BAD_WAL
				|| which == SAME_BYTES_OTHER_RECORD;
	ClusterPageWalRefV1 first = { 0 };

	UT_ASSERT(local ? settled_local(&f) : replace_start(&f, true));
	if (ut_current_failed)
		return;
	state = f.old.source.m.state;
	if (bare) {
		f.page = f.old.source.page;
		f.last = f.old.last;
		UT_ASSERT(non_source(&f));
	}
	if (which == DIRECT_EQUAL_IMAGE || which == DIRECT_WAL_CONFLICT) {
		f.page = f.old.source.page;
		f.last = f.old.last;
		if (which == DIRECT_WAL_CONFLICT)
			f.last.record_crc ^= 1;
	}
	if (which == REVISION_LIMIT || which == REVISION_HEADROOM)
		state->pi_carrier.pi_revision = which == REVISION_LIMIT ? UINT64_MAX - 1 : UINT64_MAX - 2;
	/* The first slot belongs to a pending original publisher. A real WAL
	 * reference by itself cannot re-create that publisher after settlement. */
	if (which == ORPHAN_FIRST || which == INVALID_FIRST) {
		UT_ASSERT(replace_ref_retain(&f.old.first, &first));
		state->holder_pi_first = first;
		if (which == INVALID_FIRST)
			state->holder_pi_first.source_flags = UINT16_MAX;
	}
	if (which == WRONG_GRANT) {
		f.block.body.acquire_decision.holders[cluster_node_id].grant_generation--;
		UT_ASSERT(replace_block_encode(&f));
	}
	if (which == INVALID_FORWARD_KIND)
		f.block.kind = RESOURCE_X_WIRE_IMAGE_ENVELOPE;
	if (which == WRONG_SEAL)
		state->settlement_retry.generation++;
	if (which == HALF_PAIR)
		state->holder_status.valid = 0;
	if (which == BAD_RECEIPT)
		state->settlement_retry.payload[0] ^= 1;
	if (which == CORRUPT_BODY)
		state->holder_image.payload[offsetof(ClusterPcmResourceXLocalPiBody, page) + BLCKSZ - 1]
			^= 1;
	if (which == SAME_BYTES_BAD_WAL)
		f.last.record_crc ^= 1;
	if (which == SAME_BYTES_OTHER_RECORD) {
		f.last.record_start--;
		UT_ASSERT(cluster_page_wal_binding_matches_v1(&f.last, f.last.identity.locator,
													  f.last.identity.forknum,
													  f.last.identity.blockno, f.page.data));
		UT_ASSERT(cluster_page_wal_binding_matches_v1(
			&f.old.last, f.old.last.identity.locator, f.old.last.identity.forknum,
			f.old.last.identity.blockno, f.old.source.page.data));
		UT_ASSERT(memcmp(f.page.data, f.old.source.page.data, BLCKSZ) == 0);
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&f.last, &f.old.last));
	}
	if (which == CHECKSUM_ONLY)
		((PageHeader)f.page.data)->pd_checksum ^= 1;
	if (which == DIFFERENT_CONTENT)
		f.page.data[BLCKSZ - 1] ^= 1;
	if (which == COMPLETE_PAIR) {
		UT_ASSERT_EQ(state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		UT_ASSERT_EQ(state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	}
	if (which == RETIRED_RECEIPT) {
		UT_ASSERT_EQ(state->settlement_retry.retired_authority,
					 f.old.source.block.common.authority_generation);
		UT_ASSERT_EQ(state->settlement_retry.pending, 0);
		UT_ASSERT_EQ(state->settlement_retry.running, 0);
	}
	save_guard(&f, &guard);
	cluster_trace_tx_identity = true;
	capture_exit = 0;
	if (which == ZERO_GENERATION)
		result = cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
			&f.block, 2, 7, &f.prepared, f.page.data, &f.last, 83, 61);
	else if (which <= DIRECT_WAL_CONFLICT || which == INVALID_FORWARD_KIND || bare)
		result = service_prepare(&f);
	else if (which == SOURCE_KIND) {
		ResourceXSourceDrainWork work = { 0 };
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
			RESOURCE_X_APPLY_APPLIED);
		cluster_pcm_lock_resource_x_source_drain_content_released();
		UT_ASSERT(replace_claim(&work) || replace_claim(&work));
		if (ut_current_failed)
			goto done;
		result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &f.prepared, f.page.data, &f.last, 83, 61, false);
	} else
		result = replace_prepare(&f);
	switch (which) {
	case DIRECT_NEWER_IMAGE:
	case DIRECT_EQUAL_IMAGE: {
		ClusterPageWalBindingV1 last;
		check_image(&f, result);
		UT_ASSERT_EQ(state->pi_carrier.pi_revision,
					 guard.state.pi_carrier.pi_revision + (which == DIRECT_NEWER_IMAGE));
		UT_ASSERT(memcmp(&state->pi_carrier.first, &guard.state.pi_carrier.first, sizeof(first))
				  == 0);
		UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.last, f.last.identity.locator,
											   f.last.identity.forknum, f.last.identity.blockno,
											   &last));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&last, &f.last));
		UT_ASSERT_EQ(replace_references, guard.references);
		break;
	}
	case INVALID_FORWARD_KIND:
	case ZERO_GENERATION:
		check_result(result, RESOURCE_X_APPLY_INVALID);
		check_guard(&f, &guard);
		break;
	case DIRECT_WAL_CONFLICT:
	case WRONG_GRANT:
	case WRONG_SEAL:
	case REVISION_LIMIT:
	case ORPHAN_FIRST:
	case INVALID_FIRST:
	case HALF_PAIR:
	case BAD_RECEIPT:
	case CORRUPT_BODY:
	case SAME_BYTES_BAD_WAL:
	case SAME_BYTES_OTHER_RECORD:
	case DIFFERENT_CONTENT:
		check_result(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		check_guard(&f, &guard);
		break;
	default:
		check_image(&f, result);
		if (which == RETAINED_FIRST) {
			ClusterPageWalBindingV1 retained;
			UT_ASSERT(cluster_page_wal_ref_read_v1(&state->pi_carrier.first,
												   f.last.identity.locator, MAIN_FORKNUM,
												   f.last.identity.blockno, &retained));
			UT_ASSERT(cluster_page_wal_same_mutation_v1(&retained, &f.old.first));
			UT_ASSERT(memcmp(&state->pi_carrier.first, &guard.state.pi_carrier.first, sizeof(first))
					  == 0);
		}
		break;
	}
done:
	cluster_trace_tx_identity = false;
	if (first.source_flags) {
		UT_ASSERT(replace_ref_release(&first));
		memset(&state->holder_pi_first, 0, sizeof(state->holder_pi_first));
	}
	replace_end(&f);
}

typedef enum CaptureCase {
	COVERAGE_OWNER,
	COVERAGE_TURNOVER,
	COVERAGE_CANCEL,
	COVERAGE_CORRUPT,
	LOCAL_TURNOVER,
	LOCAL_CORRUPT
} CaptureCase;

static ReplaceFixture *race_fixture;
static ResourceXSourceDrainWork race_work;
static CaptureCase race_case;
static int references_at_capture;
static bool raced;

/* The retained replacement reference marks the gap between unlocked sampling
 * and the exclusive-lock commit. Leave all decoding and decisions in PCM. */
static void
change_after_sample(void)
{
	ReplaceFixture *f = race_fixture;

	if (replace_references == references_at_capture) {
		object_entry_lock_hook = change_after_sample;
		return;
	}
	raced = true;
	if (race_case == LOCAL_CORRUPT)
		prepare_entry()->local_pi_revision = UINT64_MAX;
	else if (race_case == LOCAL_TURNOVER)
		UT_ASSERT(cluster_pcm_local_pi_record_v1(f->prepared.tag, &f->last));
	else if (race_case == COVERAGE_CORRUPT)
		f->old.source.m.state->holder_coverage_forward.payload[0] ^= 1;
	else {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_claim_exact(&race_work, &f->block,
																			 false, true),
					 RESOURCE_X_APPLY_APPLIED);
		if (race_case == COVERAGE_TURNOVER) {
			ResourceXSourceDrainWork successor = { 0 };

			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f->block, 2, 88, 61),
				RESOURCE_X_APPLY_APPLIED);
			cluster_pcm_lock_resource_x_source_drain_content_released();
			UT_ASSERT(replace_claim(&successor) || replace_claim(&successor));
			if (successor.r4_record_generation == 0)
				return;
			UT_ASSERT_EQ(successor.r4_record_generation, 88);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_claim_exact(
							 &successor, &f->block, true, false),
						 RESOURCE_X_APPLY_APPLIED);
		}
	}
}

static ResourceXApplyResult
capture(ReplaceFixture *f, const ResourceXSourceDrainWork *work)
{
	return cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
		work, 7, &f->prepared, f->page.data, &f->last, 83, 61, false);
}

static void
capture_case(CaptureCase which)
{
	PcmAuthoritySnapshot authority = { 0 };
	ReplaceFixture f;
	PrepareGuard before = { 0 };
	ClusterPcmResourceXMasterState *state;
	ResourceXApplyResult result;

	UT_ASSERT(replace_start(&f, true));
	if (ut_current_failed)
		return;
	state = f.old.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&race_work));
	if (ut_current_failed)
		goto done;
	cluster_trace_tx_identity = true;
	capture_exit = 0;
	if (which == COVERAGE_OWNER) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_claim_exact(&race_work, &f.block,
																			 true, false),
					 RESOURCE_X_APPLY_APPLIED);
		save_guard(&f, &before);
		check_result(capture(&f, &race_work), RESOURCE_X_APPLY_LOCAL_WAIT);
		check_guard(&f, &before);
		UT_ASSERT_EQ(state->holder_coverage_claimed, 1);
		result = cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(
			&race_work, 7, &f.prepared, f.page.data, &f.last, 83, 61,
			&(ClusterPcmSourceCoverage){ .page = f.plan }, NULL, NULL);
		check_image(&f, result);
		UT_ASSERT_EQ(state->holder_coverage_claimed, 0);
		goto done;
	}
	save_guard(&f, &before);
	raced = false;
	race_fixture = &f;
	race_case = which;
	references_at_capture = replace_references;
	object_entry_lock_hook = change_after_sample;
	result = capture(&f, &race_work);
	object_entry_lock_hook = NULL;
	UT_ASSERT(raced);
	UT_ASSERT_EQ(replace_references, before.references);
	UT_ASSERT(memcmp(&state->pi_carrier, &before.state.pi_carrier, sizeof(state->pi_carrier)) == 0);
	UT_ASSERT(memcmp(&state->holder_image, &before.state.holder_image, sizeof(state->holder_image))
			  == 0);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(f.prepared.tag, &authority));
	UT_ASSERT(memcmp(&before.authority, &authority, sizeof(authority)) == 0);
	if (which == COVERAGE_CORRUPT || which == LOCAL_CORRUPT)
		check_result(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	else {
		ResourceXSourceDrainWork fresh = { 0 };

		if (which == LOCAL_TURNOVER) {
			/* A coherent revision change takes the adjacent snapshot comparison.
			 * Run its original release and reclaim before consuming the page. */
			check_result(result, RESOURCE_X_APPLY_REOBSERVE);
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_source_drain_complete_exact(&race_work, result),
				RESOURCE_X_APPLY_APPLIED);
			cluster_pcm_lock_resource_x_source_drain_content_released();
			UT_ASSERT(replace_claim(&fresh) || replace_claim(&fresh));
			UT_ASSERT_EQ(fresh.r4_record_generation, race_work.r4_record_generation);
			UT_ASSERT_EQ(fresh.attempt_generation, race_work.attempt_generation + 2);
		} else {
			check_result(result, RESOURCE_X_APPLY_REOBSERVE);
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_source_drain_complete_exact(&race_work, result),
				RESOURCE_X_APPLY_STALE);
		}
		if (which == COVERAGE_TURNOVER) {
			fresh = prepare_entry()->resource_x_source_drain;
			UT_ASSERT_EQ(fresh.r4_record_generation, 88);
			result = cluster_pcm_lock_resource_x_acquire_s_source_covered_capture_exact(
				&fresh, 7, &f.prepared, f.page.data, &f.last, 83, 61,
				&(ClusterPcmSourceCoverage){ .page = f.plan }, NULL, NULL);
		} else if (which == COVERAGE_CANCEL) {
			UT_ASSERT_EQ(prepare_entry()->resource_x_source_drain.r4_record_generation, 0);
			UT_ASSERT_EQ(
				cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 88, 61),
				RESOURCE_X_APPLY_APPLIED);
			cluster_pcm_lock_resource_x_source_drain_content_released();
			UT_ASSERT(replace_claim(&fresh) || replace_claim(&fresh));
			if (fresh.r4_record_generation != 88) {
				UT_ASSERT(false);
				goto done;
			}
			result = capture(&f, &fresh);
		} else
			result = capture(&f, &fresh);
		check_image(&f, result);
	}
done:
	object_entry_lock_hook = NULL;
	race_fixture = NULL;
	cluster_trace_tx_identity = false;
	replace_end(&f);
}

static PrepareGuard retired_cut;

static void
retire_after_sample(void)
{
	if (replace_references == references_at_capture) {
		object_entry_lock_hook = retire_after_sample;
		return;
	}
	raced = true;
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&race_fixture->old, false));
	local_pi_covered = false;
	save_guard(race_fixture, &retired_cut);
	/* The sampler still holds the temporary WAL reference until it returns. */
	retired_cut.references--;
}

UT_TEST(data_retires_sampled_carrier)
{
	ReplaceFixture f;
	ResourceXSourceDrainWork work = { 0 };
	ResourceXApplyResult result;

	UT_ASSERT(replace_start(&f, true));
	if (ut_current_failed)
		return;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work));
	raced = false;
	references_at_capture = replace_references;
	race_fixture = &f;
	object_entry_lock_hook = retire_after_sample;
	result = capture(&f, &work);
	object_entry_lock_hook = NULL;
	race_fixture = NULL;
	UT_ASSERT(raced);
	check_result(result, RESOURCE_X_APPLY_REOBSERVE);
	check_guard(&f, &retired_cut);
	UT_ASSERT_EQ(f.old.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT(memcmp(&work, &prepare_entry()->resource_x_source_drain, sizeof(work)) == 0);
	replace_end(&f);
}

/* Discharge the predecessor with its original event before accepting another
 * request. These controls also show which earlier wait gates take priority. */
static void
prior_owner(bool waiting_for_receipt)
{
	ReplaceFixture f;
	PrepareGuard before = { 0 };
	ClusterPcmResourceXMasterState *state;

	UT_ASSERT(replace_start_phase(&f, waiting_for_receipt ? 0 : 1));
	if (ut_current_failed)
		return;
	state = f.old.source.m.state;
	cluster_trace_tx_identity = true;
	capture_exit = 0;
	save_guard(&f, &before);
	check_result(replace_prepare(&f), RESOURCE_X_APPLY_LOCAL_WAIT);
	check_guard(&f, &before);
	if (waiting_for_receipt) {
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 1);
		UT_ASSERT_EQ(clean_receive(&f.request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	}
	UT_ASSERT_EQ(state->holder_status_intent.slot.kind, RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	clean_send(&state->holder_status_intent.slot);
	check_image(&f, replace_prepare(&f));
	cluster_trace_tx_identity = false;
	replace_end(&f);
}

UT_TEST(direct_cancel_after_wal_retain)
{
	ReplaceFixture f;
	PrepareGuard before = { 0 };
	volatile bool caught = false;

	if (!replace_start(&f, true)) {
		UT_ASSERT(false);
		return;
	}
	save_guard(&f, &before);
	replace_cancel_after_retain = true;
	PG_TRY();
	{
		(void)service_prepare(&f);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	UT_ASSERT(caught);
	UT_ASSERT(!replace_cancel_after_retain);
	replace_cancel_after_retain = false;
	check_guard(&f, &before);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	replace_end(&f);
}

UT_TEST(pair_ack_callback)
{
	prior_owner(false);
}
UT_TEST(transport_receipt)
{
	prior_owner(true);
}

#define PREPARE_TEST(name, which)                                                                  \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		prepare_case(which);                                                                       \
	}
#define CAPTURE_TEST(name, which)                                                                  \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		capture_case(which);                                                                       \
	}

PREPARE_TEST(direct_newer_image, DIRECT_NEWER_IMAGE)
PREPARE_TEST(direct_equal_image, DIRECT_EQUAL_IMAGE)
PREPARE_TEST(direct_wal_conflict, DIRECT_WAL_CONFLICT)
PREPARE_TEST(proved_image, PROVED_IMAGE)
PREPARE_TEST(zero_generation, ZERO_GENERATION)
PREPARE_TEST(authenticated_generation, AUTHENTICATED_GENERATION)
CAPTURE_TEST(coverage_owner, COVERAGE_OWNER)
CAPTURE_TEST(coverage_turnover, COVERAGE_TURNOVER)
CAPTURE_TEST(coverage_cancel, COVERAGE_CANCEL)
CAPTURE_TEST(coverage_corrupt, COVERAGE_CORRUPT)
PREPARE_TEST(revision_limit, REVISION_LIMIT)
PREPARE_TEST(revision_headroom, REVISION_HEADROOM)
PREPARE_TEST(retained_first, RETAINED_FIRST)
PREPARE_TEST(orphan_first, ORPHAN_FIRST)
PREPARE_TEST(invalid_first, INVALID_FIRST)
CAPTURE_TEST(local_turnover, LOCAL_TURNOVER)
CAPTURE_TEST(local_corrupt, LOCAL_CORRUPT)
PREPARE_TEST(half_pair, HALF_PAIR)
PREPARE_TEST(complete_pair, COMPLETE_PAIR)
PREPARE_TEST(bad_receipt, BAD_RECEIPT)
PREPARE_TEST(retired_receipt, RETIRED_RECEIPT)
PREPARE_TEST(wrong_grant, WRONG_GRANT)
PREPARE_TEST(wrong_seal, WRONG_SEAL)
PREPARE_TEST(corrupt_body, CORRUPT_BODY)
PREPARE_TEST(sealed_body, SEALED_BODY)
PREPARE_TEST(invalid_forward_kind, INVALID_FORWARD_KIND)
PREPARE_TEST(source_kind, SOURCE_KIND)
PREPARE_TEST(witness_kind, WITNESS_KIND)
PREPARE_TEST(checksum_only, CHECKSUM_ONLY)
PREPARE_TEST(different_content, DIFFERENT_CONTENT)
PREPARE_TEST(same_bytes_bad_wal, SAME_BYTES_BAD_WAL)
PREPARE_TEST(same_bytes_other_record, SAME_BYTES_OTHER_RECORD)

int
main(void)
{
	UT_PLAN(36);
	UT_RUN(direct_newer_image);
	UT_RUN(direct_equal_image);
	UT_RUN(direct_wal_conflict);
	UT_RUN(direct_cancel_after_wal_retain);
	UT_RUN(proved_image);
	UT_RUN(zero_generation);
	UT_RUN(authenticated_generation);
	UT_RUN(coverage_owner);
	UT_RUN(coverage_turnover);
	UT_RUN(coverage_cancel);
	UT_RUN(coverage_corrupt);
	UT_RUN(revision_limit);
	UT_RUN(revision_headroom);
	UT_RUN(retained_first);
	UT_RUN(orphan_first);
	UT_RUN(invalid_first);
	UT_RUN(local_turnover);
	UT_RUN(local_corrupt);
	UT_RUN(data_retires_sampled_carrier);
	UT_RUN(half_pair);
	UT_RUN(complete_pair);
	UT_RUN(pair_ack_callback);
	UT_RUN(transport_receipt);
	UT_RUN(bad_receipt);
	UT_RUN(retired_receipt);
	UT_RUN(wrong_grant);
	UT_RUN(wrong_seal);
	UT_RUN(corrupt_body);
	UT_RUN(sealed_body);
	UT_RUN(invalid_forward_kind);
	UT_RUN(source_kind);
	UT_RUN(witness_kind);
	UT_RUN(checksum_only);
	UT_RUN(different_content);
	UT_RUN(same_bytes_bad_wal);
	UT_RUN(same_bytes_other_record);
	UT_DONE();
	return ut_failed_count != 0;
}

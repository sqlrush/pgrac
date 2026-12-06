/*-------------------------------------------------------------------------
 * test_cluster_resource_x_clean_settlement.c
 *    Actual compatible-source settlement and master receipt owners.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_resource_x_clean_settlement.c
 * NOTES
 *    Native completion and authenticated peer state are explicit input seams.
 *    This pgrac-original component does not qualify an ordinary native caller.
 *-------------------------------------------------------------------------
 */
#include "test_cluster_resource_x_source_done_fixture.inc"
#include "cluster/cluster_wait_probe.h"

typedef struct CleanFixture {
	PublishFixture m;
	ResourceXDecodedFrame done, ack, block;
	ClusterPcmOwnSnapshot prepared, finished;
	PGAlignedBlock page;
} CleanFixture;

static uint8
clean_type(ResourceXWireKind k)
{
	return k == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2	   ? RESOURCE_X_MSG_BLOCK_TO_N
		   : k == RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2 ? RESOURCE_X_MSG_BLOCKED_TO_N
														   : RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
}

static bool
clean_encode(ResourceXDecodedFrame *f)
{
	uint8 b[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint16 n = 0;
	ResourceXWireReject r;
	return cluster_resource_x_wire_encode(clean_type(f->kind), f, b, sizeof(b), &n, &r)
		   && n == sizeof(b) && cluster_resource_x_wire_decode(clean_type(f->kind), b, n, f, &r);
}

static ResourceXApplyResult
clean_receive(ResourceXDecodedFrame *f)
{
#ifdef CLEAN_SOURCE_RED
	ResourceXSourceSettlementPlan plan;
	return cluster_pcm_lock_resource_x_source_settlement_prepare_exact(
		f, f->body.acquire_completion.decision.master_node, &plan);
#else
	ClusterICEnvelope env = { 0 };
	env.msg_type = RESOURCE_X_MSG_BLOCK_TO_N;
	env.source_node_id = f->body.acquire_completion.decision.master_node;
	env.dest_node_id = cluster_node_id;
	env.epoch = 17;
	env.payload_length = f->payload_bytes;
	return gcs_block_resource_x_source_settlement_ingress(&env, f, 61);
#endif
}

static ResourceXDecodedFrame
clean_decode(const uint8 *b, ResourceXWireKind k)
{
	ResourceXDecodedFrame f = { 0 };
	ResourceXWireReject r;
	UT_ASSERT(cluster_resource_x_wire_decode(clean_type(k), b, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES,
											 &f, &r));
	UT_ASSERT_EQ(f.kind, k);
	return f;
}

static ResourceXIntentSlot
clean_stage(ResourceXIntentSlot *s)
{
	ResourceXIntentSlot out = { 0 };
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_stage_capture_exact(
					 s, ++fake_pcm_clock_us, &out),
				 RESOURCE_X_INTENT_STAGED);
	return out;
}

static void
clean_send(ResourceXIntentSlot *s)
{
	ResourceXIntentSlot out = clean_stage(s);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&out, true,
																			++fake_pcm_clock_us));
}

static bool
clean_start_mode(CleanFixture *f, int outcome, bool publish, bool sent, PcmState mode)
{
	memset(f, 0, sizeof(*f));
	/* Seed a clean directory before A exists. This is a fixture input,
	 * not a product PI/writeback completion or native qualification. */
	if (!publish_start(mode == PCM_STATE_X ? 1 : 2, PCM_STATE_S, &f->m))
		return false;
	pg_atomic_write_u32(&((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->pi_holders_bitmap,
						0);
	f->m.plan = decision_plan_read(&f->m.work);
	publish_apply(&f->m);
	ResourceXDecodedFrame grant = publish_decode(f->m.state->grant_intent.payload, false);
	f->done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	f->done.has_acquire_decision = true;
	f->done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	f->done.common = grant.common;
	f->done.common.action_node = 1;
	f->done.common.outcome = outcome;
	f->done.common.sender_connection_generation = 71;
	f->done.body.acquire_completion.decision = grant.body.acquire_decision;
	f->done.body.acquire_completion.native_generation
		= grant.body.acquire_decision.episode.base_generation
		  + (outcome == RESOURCE_X_OUTCOME_OK ? 1 : 0);
	f->done.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	if (outcome != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE)
		f->done.body.acquire_completion.page_lsn = 144;
	f->block = publish_decode(f->m.state->block_intents[0].payload, true);
	f->prepared.tag = f->block.common.logical_assertion.resource;
	f->prepared.generation = 901;
	f->prepared.reservation_token = 77;
	f->prepared.flags = PCM_OWN_FLAG_REVOKING;
	f->prepared.pcm_state = mode;
	f->prepared.buffer_type = mode == PCM_STATE_X ? BUF_TYPE_XCUR : BUF_TYPE_SCUR;
	f->prepared.semantic_buf_state = BM_VALID;
	f->finished = f->prepared;
	f->finished.flags = 0;
	if (mode == PCM_STATE_X) {
		f->finished.generation++;
		f->finished.pcm_state = PCM_STATE_S;
		f->finished.buffer_type = BUF_TYPE_SCUR;
	}
	((PageHeader)f->page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)f->page.data)->pd_upper = BLCKSZ;
	((PageHeader)f->page.data)->pd_special = BLCKSZ;
	((PageHeader)f->page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	PageXLogRecPtrSet(((PageHeader)f->page.data)->pd_lsn, UINT64_C(144));
	((PageHeader)f->page.data)->pd_block_scn = 236;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f->block, cluster_node_id, 7, &f->prepared, f->page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	if (publish)
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
						 &f->block, cluster_node_id, 7, &f->prepared, &f->finished),
					 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_exact(&f->block.common.logical_assertion,
																 &f->ack),
				 RESOURCE_X_APPLY_APPLIED);
	if (outcome != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE) {
		f->done.body.acquire_completion.page_scn
			= f->ack.body.acquire_witness.original_proof.page_scn_lsn;
		f->done.body.acquire_completion.page_crc32c
			= f->ack.body.acquire_witness.original_proof.page_checksum;
	}
	UT_ASSERT(source_done_encode(&f->done));
	if (!source_done_keep(&f->m, &f->done))
		return false;
	UT_ASSERT_EQ(source_apply(&f->ack, 0), RESOURCE_X_APPLY_APPLIED);
	source_done_callback(&f->m, true);
	if (publish && sent) {
		clean_send(&f->m.state->holder_status_intent.slot);
		clean_send(&f->m.state->holder_image_intent);
	}
	return true;
}

static bool
clean_start(CleanFixture *f, int outcome, bool publish, bool sent)
{
	return clean_start_mode(f, outcome, publish, sent, PCM_STATE_S);
}

static bool
clean_arm(CleanFixture *f, ResourceXDecodedFrame *out)
{
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f->m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f->m.state->source_settlement.intent.slot.payload_bytes,
				 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
	if (f->m.state->source_settlement.intent.slot.payload_bytes
		!= RESOURCE_X_SOURCE_COMPLETE_V11_BYTES)
		return false;
	*out = clean_decode(f->m.state->source_settlement.intent.payload,
						RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2);
	return true;
}

UT_TEST(test_clean_existing_families_retain_complete_a_and_all_outcomes)
{
	for (int n = 0; n < 3; n++) {
		CleanFixture f;
		ResourceXDecodedFrame request, ack;
		int outcome = n == 0   ? RESOURCE_X_OUTCOME_OK
					  : n == 1 ? RESOURCE_X_OUTCOME_QUIET
							   : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE;
		if (!clean_start(&f, outcome, true, true))
			return;
		request = f.done;
		request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
		request.common.action_node = 0;
		UT_ASSERT(clean_encode(&request));
		if (!clean_encode(&request))
			return;
		ack = request;
		ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
		UT_ASSERT(clean_encode(&ack));
		UT_ASSERT(memcmp(&ack.body.acquire_completion, &f.done.body.acquire_completion,
						 sizeof(ack.body.acquire_completion))
				  == 0);
	}
}
UT_TEST(test_clean_all_outcomes_finish_source_master_and_notification)
{
	for (int n = 0; n < 3; n++) {
		CleanFixture f;
		ResourceXDecodedFrame request, ack, consumed;
		ResourceXIntentSlot m, h, r;
		ResourceXMasterSnapshot out;
		int outcome = n == 0   ? RESOURCE_X_OUTCOME_OK
					  : n == 1 ? RESOURCE_X_OUTCOME_QUIET
							   : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE;
		if (!clean_start(&f, outcome, true, true) || !clean_arm(&f, &request))
			return;
		m = clean_stage(&f.m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		ack = clean_decode(f.m.state->holder_status_intent.payload,
						   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		h = clean_stage(&f.m.state->holder_status_intent.slot);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.m.state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&m, true, ++fake_pcm_clock_us));
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&h, true, ++fake_pcm_clock_us));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
					 RESOURCE_X_APPLY_APPLIED);
		consumed
			= clean_decode(f.m.state->grant_intent.payload, RESOURCE_X_WIRE_INSTALL_SETTLEMENT);
		UT_ASSERT_EQ(consumed.common.outcome, n == 0   ? RESOURCE_X_OUTCOME_DUPLICATE
											  : n == 1 ? RESOURCE_X_OUTCOME_QUIET_RETIRED
													   : RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED);
		UT_ASSERT_EQ(
			pg_atomic_read_u32(
				&((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->s_holders_bitmap),
			n == 0 ? 15 : 13);
		UT_ASSERT_EQ(
			pg_atomic_read_u32(
				&((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->pi_holders_bitmap),
			0);
		UT_ASSERT_EQ(f.m.state->holder_status.valid, 0);
		UT_ASSERT_EQ(f.m.state->holder_image.valid, 0);
		UT_ASSERT_EQ(f.m.state->settlement_retry.pending, 0);
		UT_ASSERT_EQ(f.m.state->deferred_settlement.present, 3);
		r = clean_stage(&f.m.state->grant_intent.slot);
		UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&r));
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&r, true, ++fake_pcm_clock_us));
		UT_ASSERT_EQ(f.m.state->deferred_settlement.present, 0);
		UT_ASSERT_EQ(source_done_receive(&f.done), RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(f.m.state->acquire_ack_connections[0], 0);
		ResourceXDecodedFrame next
			= acquire_frame(1, RESOURCE_X_ACQUIRE_FIRST_FILL, PCM_STATE_N, PCM_STATE_S),
			next_ack;
		ResourceXBootstrapWork next_work;
		ResourceXApplyResult next_result;
		uint8 next_bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
		uint16 next_len;
		ResourceXWireReject reject;
		next.common.assertion_sequence++;
		next.body.acquire_intent.base_generation++;
		next.body.acquire_intent.reservation_token++;
		UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &next, next_bytes,
												 sizeof(next_bytes), &next_len, &reject));
		UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, next_bytes, next_len,
												 &next, &reject));
		next_result = acquire_deliver(&next);
		UT_ASSERT_EQ(next_result, RESOURCE_X_APPLY_APPLIED);
		if (next_result != RESOURCE_X_APPLY_APPLIED)
			return;
		next_work = bootstrap_next_work();
		next_result = cluster_pcm_lock_resource_x_bootstrap_resume_exact(&next_work, &next_ack);
		UT_ASSERT_EQ(next_result, RESOURCE_X_APPLY_APPLIED);
		if (next_result != RESOURCE_X_APPLY_APPLIED)
			return;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_decision_publish_exact(&next_work, NULL),
					 RESOURCE_X_APPLY_APPLIED);
	}
}
UT_TEST(test_clean_master_does_not_advance_without_source_ack)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	ClusterPcmResourceXMasterState before = *f.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
}
UT_TEST(test_clean_source_waits_for_both_original_send_owners)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, false) || !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.m.state->settlement_retry.pending, 1);
	clean_send(&f.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	clean_send(&f.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
}
UT_TEST(test_clean_unpublished_native_owner_is_not_retired)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, false, false) || !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.m.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PENDING);
	UT_ASSERT_EQ(f.m.state->holder_acquire_s_native.flags, PCM_OWN_FLAG_REVOKING);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f.block, 0, 7, &f.prepared, f.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 0, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	clean_send(&f.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
}
UT_TEST(test_clean_not_admitted_and_failed_ack_keep_the_exact_owner)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	ResourceXIntentSlot a;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ClusterPcmResourceXSettlementRetry receipt = f.m.state->settlement_retry;
	a = f.m.state->holder_status_intent.slot;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(&a, ++fake_pcm_clock_us),
		RESOURCE_X_INTENT_NOT_ADMITTED);
	fake_pcm_clock_us += 500000; /* Original bounded transport retry cadence. */
	a = clean_stage(&f.m.state->holder_status_intent.slot);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&a, false,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(f.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
	UT_ASSERT(memcmp(&receipt, &f.m.state->settlement_retry, sizeof(receipt)) == 0);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
}
UT_TEST(test_clean_wrong_image_episode_crc_or_domain_preserves_pair)
{
	for (int n = 0; n < 5; n++) {
		CleanFixture f;
		ResourceXDecodedFrame request;
		if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
			return;
		if (n == 0)
			request.body.acquire_completion.page_crc32c++;
		if (n == 1)
			request.body.acquire_completion.decision.episode.reservation_token++;
		if (n == 2)
			request.common.semantic_crc32c++;
		if (n == 3)
			request.common.master_session_incarnation++;
		if (n == 4)
			request.body.acquire_completion.decision_crc32c++;
		if (n != 2)
			UT_ASSERT(clean_encode(&request));
		ClusterPcmResourceXMasterState before = *f.m.state;
		ResourceXApplyResult got = clean_receive(&request);
		UT_ASSERT(got != RESOURCE_X_APPLY_APPLIED && got != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
	}
}
UT_TEST(test_clean_forged_source_ack_does_not_close_pending)
{
	CleanFixture f;
	ResourceXDecodedFrame request, ack;
	ResourceXMasterSnapshot out;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	ack = request;
	ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	ack.body.acquire_completion.page_scn++;
	UT_ASSERT(clean_encode(&ack));
	ClusterPcmResourceXMasterState before = *f.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
}
UT_TEST(test_clean_semantic_ack_keeps_staged_master_send_until_callback)
{
	CleanFixture f;
	ResourceXDecodedFrame request, ack;
	ResourceXMasterSnapshot out;
	ResourceXIntentSlot m;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	m = clean_stage(&f.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&m));
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&m, false,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(f.m.state->source_settlement.intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
}
UT_TEST(test_clean_source_pi_duty_cannot_use_transport_retirement)
{
	CleanFixture f;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true))
		return;
	pg_atomic_write_u32(&((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->pi_holders_bitmap,
						1);
	ClusterPcmResourceXMasterState before = *f.m.state;
	UT_ASSERT(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work)
			  != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(f.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
}
UT_TEST(test_clean_retired_source_rejects_late_forward_and_prepare)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXMasterState before;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	before = *f.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 0, 83, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f.block, 0, 7, &f.prepared, f.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
}
UT_TEST(test_clean_source_producer_and_pi_reference_keep_responsibility)
{
	for (int n = 0; n < 2; n++) {
		CleanFixture f;
		ResourceXDecodedFrame request;
		if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
			return;
		if (n == 0)
			((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])
				->resource_x_source_drain.r4_record_generation
				= 83;
		else
			f.m.state->holder_pi_first.source_flags = 1;
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT_EQ(f.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		UT_ASSERT_EQ(f.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_EMPTY);
	}
}
UT_TEST(test_clean_existing_lms_probe_and_snapshot_offer_each_owner)
{
	CleanFixture f;
	ResourceXDecodedFrame request, ack;
	uint32 cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT + 4;
	ResourceXIntentSlot slot = { 0 };
	ResourceXMasterSnapshot out;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_ready_intent_probe_exact(
					 &request.common.logical_assertion.resource, &cursor, &slot),
				 RESOURCE_X_INTENT_PROBE_FOUND);
	UT_ASSERT_EQ(slot.kind, RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_intent_snapshot_exact(
					 &request.common.logical_assertion, &slot, bytes, sizeof(bytes)),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_ready_intent_probe_exact(
					 &request.common.logical_assertion.resource, &cursor, &slot),
				 RESOURCE_X_INTENT_PROBE_FOUND);
	UT_ASSERT_EQ(slot.kind, RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_holder_status_intent_snapshot_exact(
					 &request.common.logical_assertion, &slot, bytes, sizeof(bytes)),
				 RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(bytes, RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT + 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_ready_intent_probe_exact(
					 &request.common.logical_assertion.resource, &cursor, &slot),
				 RESOURCE_X_INTENT_PROBE_FOUND);
	UT_ASSERT_EQ(slot.kind, RESOURCE_X_WIRE_INSTALL_SETTLEMENT);
	UT_ASSERT_EQ(slot.payload_bytes, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES);
}
/* Deliver the master's settlement and the final physical ACK while the
 * writer is enrolled on this entry's CV. Only clean_send advances the clock. */
static ResourceXDecodedFrame *waiting_settlement;
static ResourceXIntentSlot *waiting_ack;

static void
clean_finish_while_waiting(ConditionVariable *cv, long timeout, uint32 event)
{
	BackendType waiter = MyBackendType;

	MyBackendType = B_LMS;
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT(timeout > 0);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	UT_ASSERT_EQ(clean_receive(waiting_settlement), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch_broadcasts = 0;
	clean_send(waiting_ack);
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
	MyBackendType = waiter;
}

static ResourceXBootstrapRoundAction
clean_writer_observe(CleanFixture *f, ResourceXAcquireRoundWait *wait)
{
	ResourceXAssertion assertion;
	ResourceXDecodedAcquireIntent episode = f->block.body.acquire_decision.episode;
	ResourceXDecodedFrame dispatch;
	ResourceXAcquisitionRef terminal;

	UT_ASSERT(resource_x_assertion_init(&f->finished.tag, cluster_node_id, &assertion));
	episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	episode.requester_incarnation = cluster_qvotec_get_self_incarnation();
	episode.base_generation = f->finished.generation;
	episode.reservation_token = f->finished.reservation_token + 1;
	return cluster_pcm_lock_resource_x_acquire_round_step_observe_exact(
		&assertion, f->block.body.acquire_decision.master_node, f->block.common.resource_formation,
		f->block.common.master_session_incarnation, episode.r4_generation, 51, 61,
		fake_pcm_clock_us + 5000000, 5000000, fake_pcm_clock_us, 1000, &f->finished, &episode,
		&dispatch, &terminal, wait);
}

/* Install a wire-valid but contradictory retained completion at this cut.
 * Recompute the grant CRC so the test reaches the original leaf. */
static void
clean_test_retained_completion(CleanFixture *f, ResourceXDecodedFrame receipt, uint64 authority)
{
	ClusterPcmResourceXSettlementRetry *retry = &f->m.state->settlement_retry;
	ResourceXDecodedFrame grant = f->block;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	ResourceXWireReject reject;
	uint16 length;

	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = grant.common.logical_assertion.requester_node;
	grant.common.sender_connection_generation = 1;
	grant.common.base_authority_generation = authority - 1;
	grant.common.authority_generation = authority;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
											 &reject));
	receipt.common.sender_connection_generation = 1;
	receipt.common.base_authority_generation = authority - 1;
	receipt.common.authority_generation = authority;
	receipt.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &receipt, retry->payload,
											 sizeof(retry->payload), &length, &reject));
	retry->retired_authority = authority;
}

static void
clean_writer_between_settlements(CleanFixture *f, ResourceXDecodedFrame *request)
{
	ClusterPcmResourceXSettlementRetry *retry = &f->m.state->settlement_retry;
	ResourceXAcquireRoundWait wait;
	ClusterPcmResourceXSettlementRetry original = *retry;
	ResourceXDecodedFrame bad_page = *request;
	uint64 now;
	int sleeps = fake_cv_sleep_count;

	UT_ASSERT_EQ(retry->retired_authority, 5);
	UT_ASSERT_EQ(f->m.state->holder_status.authority_generation, 6);
	UT_ASSERT_EQ(retry->pending, 0);
	UT_ASSERT_EQ(retry->running, 0);
	UT_ASSERT_EQ(f->m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f->m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(retry->retired_resource_binding, 272);

	/* A damaged retired tuple cannot establish same-domain authority order. */
	retry->retired_resource_binding++;
	UT_ASSERT_EQ(clean_writer_observe(f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(wait.reason.field && strcmp(wait.reason.field, "18.retired_binding") == 0);
	UT_ASSERT_EQ(wait.reason.actual, 273);
	UT_ASSERT_EQ(wait.reason.expected, 272);
	retry->retired_resource_binding--;
	clean_test_retained_completion(f, *request, 5);
	UT_ASSERT_EQ(clean_writer_observe(f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(wait.reason.field && strcmp(wait.reason.field, "17.same_episode_authority") == 0);
	bad_page.body.acquire_completion.page_crc32c ^= 1;
	clean_test_retained_completion(f, bad_page, 6);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_predecessor_wait_exact(
					 &f->finished.tag, f->block.body.acquire_decision.master_node,
					 f->block.common.master_session_incarnation, f->block.common.resource_formation,
					 0, fake_pcm_clock_us + 5000000, 1000),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	*retry = original;
	UT_ASSERT_EQ(clean_writer_observe(f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(wait.sequence, 0);
	UT_ASSERT_EQ(wait.reason.owner_generation, 1003);
	if (wait.reason.decision != CLUSTER_PCM_DECISION_WAIT)
		return;
	waiting_settlement = request;
	waiting_ack = &f->m.state->holder_status_intent.slot;
	fake_cv_sleep_hook = clean_finish_while_waiting;
	now = fake_pcm_clock_us;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&f->finished.tag, &wait,
																now + 5000000, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT(fake_cv_sleep_hook == NULL && !fake_cv_prepared);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(fake_pcm_clock_us, now + 2);
	UT_ASSERT_EQ(retry->retired_authority, 6);
}
static void
clean_two_remote_settlements(bool observe_writer)
{
	CleanFixture f;
	ResourceXDecodedFrame grant, request;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXWireReject reject;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true))
		return;
	/* A is an authenticated remote peer input; native bytes remain the same
	 * explicit source seam. No remote master is simulated by a local grant. */
	f.block.body.acquire_decision.master_node = 2;
	f.block.common.master_session_incarnation = 777;
	if (observe_writer) {
		f.block.common.assertion_sequence = 1050;
		f.block.common.base_authority_generation = 4;
		f.block.common.authority_generation = 5;
		f.block.body.acquire_decision.resource_binding = 272;
		for (int i = 0; i < RESOURCE_X_PROTOCOL_NODE_LIMIT; i++)
			if (f.block.body.acquire_decision.holders[i].grant_generation > 4)
				f.block.body.acquire_decision.holders[i].grant_generation = 4;
	}
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f.block, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f.block,
											 &reject));
	grant = f.block;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = 1;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
											 &reject));
	request = f.done;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.common = f.block.common;
	request.common.outcome = RESOURCE_X_OUTCOME_OK;
	request.body.acquire_completion.decision = f.block.body.acquire_decision;
	request.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	UT_ASSERT(clean_encode(&request));
	acquire_reset();
	fake_gcs_master_node = 2;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f.block, 2, 7, &f.prepared, f.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	clean_send(&f.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.m.state->holder_status_intent.slot.destination_node, 2);
	UT_ASSERT_EQ(f.m.state->holder_status.valid, 0);
	clean_send(&f.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(f.m.state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_ARMED);
	clean_send(&f.m.state->holder_status_intent.slot);
	ResourceXDecodedFrame old_block = f.block;
	/* A later A from another requester replaces the bounded completion
	 * history. Its lower requester-local attempt must not revive old A. */
	f.block.common.logical_assertion.requester_node = 3;
	f.block.common.assertion_sequence = observe_writer ? 1003 : 1;
	f.block.common.base_authority_generation = f.block.common.authority_generation++;
	f.block.body.acquire_decision.enqueue_order++;
	f.block.body.acquire_decision.source_service_generation++;
	f.block.body.acquire_decision.episode.requester_incarnation
		= f.block.body.acquire_decision.holders[3].boot_incarnation;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f.block, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f.block,
											 &reject));
	grant = f.block;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = 3;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											 sizeof(bytes), &length, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
											 &reject));
	request.common = f.block.common;
	request.common.outcome = RESOURCE_X_OUTCOME_OK;
	request.body.acquire_completion.decision = f.block.body.acquire_decision;
	request.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	UT_ASSERT(clean_encode(&request));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &f.block, 2, 7, &f.prepared, f.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.block, 2, 7, &f.prepared, &f.finished),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	clean_send(&f.m.state->holder_image_intent);
	if (observe_writer)
		clean_writer_between_settlements(&f, &request);
	else {
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		clean_send(&f.m.state->holder_status_intent.slot);
	}
	ClusterPcmResourceXMasterState before = *f.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&old_block, 2, 83, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &old_block, 2, 7, &f.prepared, f.page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.m.state, sizeof(before)) == 0);
}

UT_TEST(test_clean_remote_master_uses_original_source_and_ack_owners)
{
	clean_two_remote_settlements(false);
}

UT_TEST(test_clean_writer_waits_for_published_authority_six_after_receipt_five)
{
	clean_two_remote_settlements(true);
}
/* A7, N1 first acknowledged N3's upgrade as a non-source holder.
 * Later N1 supplied a page to N0 under the same N3 master binding. */
static bool
clean_publish_survey7_pair(CleanFixture *f, bool reader, ResourceXDecodedFrame *receipt)
{
	ResourceXDecodedFrame grant;
	ResourceXDecodedAcquireDecision *a = &f->block.body.acquire_decision;
	ResourceXDecodedCommon *c = &f->block.common;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;

	c->logical_assertion.requester_node = reader ? 0 : 3;
	c->resource_formation = 2;
	c->master_session_incarnation = UINT64CONST(849723375278736);
	c->assertion_sequence = reader ? 5551 : 2556;
	c->authority_generation = reader ? 10 : 6;
	c->base_authority_generation = c->authority_generation - 1;
	c->action_node = 1;
	c->target_mode = reader ? PCM_STATE_S : PCM_STATE_X;
	c->observed_mode = reader ? PCM_STATE_N : PCM_STATE_S;
	a->resource_binding = 368;
	a->enqueue_order = reader ? 9 : 5;
	a->source_service_generation = reader ? 4 : 1;
	a->master_node = 3;
	a->source_node = reader ? 1 : 3;
	a->source_kind = reader ? RESOURCE_X_ACQUIRE_SOURCE_REMOTE_CURRENT
							: RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT;
	a->required_holders_bitmap = reader ? 0 : 2;
	a->holders_bitmap = reader ? 2 : 10;
	memset(a->holders, 0, sizeof(a->holders));
	a->holders[1].boot_incarnation = cluster_qvotec_get_self_incarnation();
	a->holders[1].grant_generation = reader ? 9 : 5;
	if (!reader) {
		a->holders[3].boot_incarnation = c->master_session_incarnation;
		a->holders[3].grant_generation = 4;
	}
	a->episode.requester_incarnation = reader ? 101 : c->master_session_incarnation;
	a->episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	a->episode.cluster_epoch = 2;
	a->episode.r4_generation = 6;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &f->block, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &f->block,
										   &reject))
		return false;
	grant = f->block;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common.action_node = c->logical_assertion.requester_node;
	grant.common.sender_connection_generation = 1;
	if (!cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes, sizeof(bytes),
										&length, &reject)
		|| !cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT, bytes, length, &grant,
										   &reject))
		return false;
	*receipt = f->done;
	receipt->kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	receipt->common = *c;
	receipt->common.outcome = RESOURCE_X_OUTCOME_OK;
	receipt->body.acquire_completion.decision = *a;
	receipt->body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	if (!clean_encode(receipt))
		return false;
	return cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(&f->block, 3, 7, &f->prepared,
																	  f->page.data, NULL, 83, 61)
			   == RESOURCE_X_APPLY_APPLIED
		   && cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&f->block, 3, 7,
																		 &f->prepared, &f->finished)
				  == RESOURCE_X_APPLY_APPLIED;
}

UT_TEST(test_clean_writer_waits_across_non_source_retirement_and_later_source_pair)
{
	CleanFixture f;
	ResourceXDecodedFrame receipt;
	ResourceXAcquireRoundWait wait;
	ClusterPcmOwnSnapshot quiet;
	struct StopPcmEntryLayout *entry;
	uint32 original_slot;
	int sleeps;
	uint64 now;
	bool published;

	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true))
		return;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.prepared.tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (!entry)
		return;
	original_slot = entry->registry_slot;
	acquire_reset_formation(2);
	cluster_node_id = 1;
	fake_gcs_master_node = 3;
	ut_master_session = UINT64CONST(849723375244852);
	f.block.common.logical_assertion.resource = (BufferTag){ .spcOid = 1663,
															 .dbOid = 5,
															 .relNumber = 16392,
															 .forkNum = 0,
															 .blockNum = 264 };
	f.prepared.tag = f.block.common.logical_assertion.resource;
	f.prepared.generation = 1;
	f.prepared.reservation_token = 2;
	f.finished = f.prepared;
	f.finished.generation++;
	f.finished.pcm_state = PCM_STATE_N;
	f.finished.buffer_type = BUF_TYPE_PI;
	published = clean_publish_survey7_pair(&f, false, &receipt);
	UT_ASSERT(published);
	if (!published)
		return;
	/* Both tags use the same fixture master-state array across resets. */
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &f.prepared.tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (!entry)
		return;
	f.m.state += (int)entry->registry_slot - (int)original_slot;
	quiet = f.finished;
	quiet.flags = 0;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(&f.block, 3, 7,
																			&f.finished, &quiet),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	clean_send(&f.m.state->holder_image_intent);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&receipt, 3, 61),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(f.m.state->settlement_retry.generation, 1);
	UT_ASSERT_EQ(f.m.state->settlement_retry.retired_authority, 6);
	UT_ASSERT_EQ(f.m.state->settlement_retry.retired_resource_binding, 368);

	/* Reacquired native S is the provider input. The real holder produces
	 * both frames and both send completions for the new reader. */
	f.prepared.generation = 3;
	f.prepared.reservation_token = 4;
	f.finished = f.prepared;
	f.finished.flags = 0;
	published = clean_publish_survey7_pair(&f, true, &receipt);
	UT_ASSERT(published);
	if (!published)
		return;
	clean_send(&f.m.state->holder_status_intent.slot);
	clean_send(&f.m.state->holder_image_intent);
	UT_ASSERT_EQ(f.m.state->holder_status.payload_bytes, 1048);
	UT_ASSERT_EQ(f.m.state->holder_image.payload_bytes, 9800);
	UT_ASSERT_EQ(f.m.state->holder_status.authority_generation, 10);
	UT_ASSERT_EQ(f.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.m.state->pi_carrier.pi_refs, 0);
	entry->resource_x_bootstrap_round.highest_attempt_floor = 3865;
	MyBackendType = B_BACKEND;
	/* Without the authenticated original session this writer cannot wait
	 * on N3 or change either the old receipt or the published pair. */
	f.block.common.master_session_incarnation++;
	UT_ASSERT_EQ(clean_writer_observe(&f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_FAIL_CLOSED);
	UT_ASSERT(wait.reason.field && strcmp(wait.reason.field, "12.domain") == 0);
	UT_ASSERT_EQ(f.m.state->holder_status.logical_generation, 5551);
	UT_ASSERT_EQ(f.m.state->settlement_retry.retired_authority, 6);
	f.block.common.master_session_incarnation--;
	UT_ASSERT_EQ(clean_writer_observe(&f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_PREDECESSOR_WAIT);
	UT_ASSERT_EQ(wait.reason.owner_generation, 5551);
	UT_ASSERT_EQ(wait.sequence, 0);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 3865);
	if (wait.reason.decision != CLUSTER_PCM_DECISION_WAIT)
		return;
	sleeps = fake_cv_sleep_count;
	now = fake_pcm_clock_us;
	waiting_settlement = &receipt;
	waiting_ack = &f.m.state->holder_status_intent.slot;
	fake_cv_sleep_hook = clean_finish_while_waiting;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&f.finished.tag, &wait,
																now + 5000000, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(fake_pcm_clock_us, now + 2);
	UT_ASSERT_EQ(f.m.state->settlement_retry.retired_authority, 10);
	UT_ASSERT(!fake_cv_prepared && fake_cv_sleep_hook == NULL);
	UT_ASSERT_EQ(clean_writer_observe(&f, &wait), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.request.assertion_sequence, 3866);
}

UT_TEST(test_reader_of_remote_x_keeps_both_current_holders_after_master_settlement)
{
	CleanFixture f;
	ResourceXDecodedFrame receipt, ack;
	ResourceXMasterSnapshot out;
	PcmAuthoritySnapshot directory;
	BufferTag *tag = &f.prepared.tag;

	if (!clean_start_mode(&f, RESOURCE_X_OUTCOME_OK, true, true, PCM_STATE_X)
		|| !clean_arm(&f, &receipt))
		return;
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(*tag, &directory));
	UT_ASSERT_EQ(directory.state, PCM_STATE_X);
	UT_ASSERT_EQ(directory.x_holder_node, 0);
	clean_send(&f.m.state->source_settlement.intent.slot);
	UT_ASSERT_EQ(clean_receive(&receipt), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(*tag, &directory));
	UT_ASSERT_EQ(directory.state, PCM_STATE_S);
	UT_ASSERT_EQ(directory.x_holder_node, -1);
	UT_ASSERT_EQ(directory.s_holders_bitmap, 3);
	UT_ASSERT(f.m.state->holder_grants[0].boot_incarnation != 0);
	UT_ASSERT(f.m.state->holder_grants[1].boot_incarnation != 0);
}

UT_TEST(test_clean_master_send_cannot_borrow_another_owner_node)
{
	CleanFixture f;
	ResourceXDecodedFrame request;
	ResourceXIntentSlot slot = { 0 };
	uint32 cursor = RESOURCE_X_PROTOCOL_NODE_LIMIT + 4;
	if (!clean_start(&f, RESOURCE_X_OUTCOME_OK, true, true) || !clean_arm(&f, &request))
		return;
	f.m.state->source_settlement.intent.slot.body.owner_node = 3;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_ready_intent_probe_exact(
					 &request.common.logical_assertion.resource, &cursor, &slot),
				 RESOURCE_X_INTENT_PROBE_CORRUPT);
}
UT_TEST(test_clean_top_level_classifies_only_complete_source_frames)
{
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_BLOCK_TO_N,
													 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES));
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_BLOCKED_TO_N,
													 RESOURCE_X_SOURCE_COMPLETE_V11_BYTES));
	for (int n = -1; n <= 1; n += 2) {
		UT_ASSERT(!gcs_block_resource_x_payload_candidate(
			RESOURCE_X_MSG_BLOCK_TO_N, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES + n));
		UT_ASSERT(!gcs_block_resource_x_payload_candidate(
			RESOURCE_X_MSG_BLOCKED_TO_N, RESOURCE_X_SOURCE_COMPLETE_V11_BYTES + n));
	}
}
int
main(void)
{
	UT_PLAN(19);
	UT_RUN(test_clean_existing_families_retain_complete_a_and_all_outcomes);
	UT_RUN(test_clean_all_outcomes_finish_source_master_and_notification);
	UT_RUN(test_clean_master_does_not_advance_without_source_ack);
	UT_RUN(test_clean_source_waits_for_both_original_send_owners);
	UT_RUN(test_clean_unpublished_native_owner_is_not_retired);
	UT_RUN(test_clean_not_admitted_and_failed_ack_keep_the_exact_owner);
	UT_RUN(test_clean_wrong_image_episode_crc_or_domain_preserves_pair);
	UT_RUN(test_clean_forged_source_ack_does_not_close_pending);
	UT_RUN(test_clean_semantic_ack_keeps_staged_master_send_until_callback);
	UT_RUN(test_clean_source_pi_duty_cannot_use_transport_retirement);
	UT_RUN(test_clean_retired_source_rejects_late_forward_and_prepare);
	UT_RUN(test_clean_source_producer_and_pi_reference_keep_responsibility);
	UT_RUN(test_clean_existing_lms_probe_and_snapshot_offer_each_owner);
	UT_RUN(test_clean_remote_master_uses_original_source_and_ack_owners);
	UT_RUN(test_clean_writer_waits_for_published_authority_six_after_receipt_five);
	UT_RUN(test_clean_writer_waits_across_non_source_retirement_and_later_source_pair);
	UT_RUN(test_reader_of_remote_x_keeps_both_current_holders_after_master_settlement);
	UT_RUN(test_clean_master_send_cannot_borrow_another_owner_node);
	UT_RUN(test_clean_top_level_classifies_only_complete_source_frames);
	UT_DONE();
	return ut_failed_count > 0 ? 1 : 0;
}

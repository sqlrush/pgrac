/*-------------------------------------------------------------------------
 * test_cluster_resource_x_write_settlement.c
 *    Full-A write-source settlement and independent master completion.
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *    src/test/cluster_unit/test_cluster_resource_x_write_settlement.c
 * NOTES
 *    Native completion, authenticated peers and typed DATA are explicit
 *    provider inputs. No ordinary requester-X native qualification here.
 *-------------------------------------------------------------------------
 */
#include "postgres.h"
#include "cluster/cluster_ic_router.h"
#include "test_cluster_resource_x_pi_fixture.inc"
#include "test_cluster_resource_x_consumed_ring.inc"
ClusterLmsEnqueueResult write_actual_lms_enqueue(int worker, const ResourceXIntentSlot *intent,
												 uint32 connection, uint64 deadline);
#define cluster_lms_outbound_enqueue_resource_x_intent write_actual_lms_enqueue
#include "test_cluster_resource_x_consumed_lms.inc"
#undef cluster_lms_outbound_enqueue_resource_x_intent
static ClusterLmsOutboundSharedState write_ring;
static LWLock write_ring_locks[CLUSTER_LMS_MAX_WORKERS];

static ResourceXIntentSlot
write_settlement_send(ResourceXIntentSlot *intent)
{
	ResourceXIntentSlot staged;
	ClusterPcmResourceXSourceSettlement *debt = (void *)intent;
	UT_ASSERT(lms_outbound_resource_x_intent_payload_valid(intent, debt->intent.payload));
	/* Each independent M transport is admitted by the real LMS body. */
	memset(&write_ring, 0, sizeof(write_ring));
	cluster_lms_outbound_shared = &write_ring;
	cluster_lms_outbound_rings = write_ring.rings;
	pg_atomic_init_u64(&write_ring.resource_x_transport_mutation_sequence, 1);
	for (int n = 0; n < CLUSTER_LMS_MAX_WORKERS; n++)
		cluster_lms_outbound_locks[n] = &write_ring_locks[n];
	fake_pcm_clock_us += 1000000;
	UT_ASSERT_EQ(write_actual_lms_enqueue(0, intent, 61, UINT64_C(900000000)),
				 CLUSTER_LMS_ENQUEUE_ADMITTED);
	memcpy(&staged, write_ring.rings[0].ring[0].payload, sizeof(staged));
	return staged;
}

static bool
write_start(PiFixture *f, PcmState mode, bool quiet)
{
	CleanFixture *s = &f->source;
	ClusterPcmOwnSnapshot finished;
	if (!pi_start_target(f, false, 0, mode, PCM_STATE_X))
		return false;
	if (cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&s->block, 0, 7, &s->prepared,
																   &s->finished)
		!= RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(false);
		return false;
	}
	if (quiet) {
		finished = s->finished;
		finished.flags = 0;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_exact(
						 &s->block, 0, 7, &s->finished, &finished),
					 RESOURCE_X_APPLY_APPLIED);
	}
	return true;
}

static bool
write_done(PiFixture *f, int outcome)
{
	CleanFixture *s = &f->source;
	ResourceXDecodedFrame grant = publish_decode(s->m.state->grant_intent.payload, false);
	ResourceXDecodedAcquireCompletion *c;
	bool valid;
	s->done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	s->done.has_acquire_decision = true;
	s->done.payload_bytes = RESOURCE_X_SOURCE_COMPLETE_V11_BYTES;
	s->done.common = grant.common;
	s->done.common.action_node = grant.common.logical_assertion.requester_node;
	s->done.common.outcome = outcome;
	s->done.common.sender_connection_generation = 71;
	c = &s->done.body.acquire_completion;
	c->decision = grant.body.acquire_decision;
	c->native_generation
		= c->decision.episode.base_generation
		  + (outcome == RESOURCE_X_OUTCOME_OK || outcome == RESOURCE_X_OUTCOME_DUPLICATE ? 1 : 0);
	c->decision_crc32c = grant.common.semantic_crc32c;
	if (outcome != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE
		&& outcome != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED) {
		c->page_lsn = 144;
		c->page_scn = s->ack.body.acquire_witness.original_proof.page_scn_lsn;
		c->page_crc32c = s->ack.body.acquire_witness.original_proof.page_checksum;
	}
	if (outcome == RESOURCE_X_OUTCOME_DUPLICATE || outcome == RESOURCE_X_OUTCOME_QUIET_RETIRED
		|| outcome == RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED)
		s->done.common.action_node = 0;
	valid = source_done_encode(&s->done);
	UT_ASSERT(valid);
	return valid;
}

static ResourceXDecodedFrame
write_request(PiFixture *f)
{
	ResourceXDecodedFrame request = f->source.done;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.common.action_node = 0;
	UT_ASSERT(clean_encode(&request));
	return request;
}

UT_TEST(test_write_source_all_six_complete_receipts_retain_full_authority)
{
	const int outcomes[] = { RESOURCE_X_OUTCOME_OK,
							 RESOURCE_X_OUTCOME_DUPLICATE,
							 RESOURCE_X_OUTCOME_QUIET,
							 RESOURCE_X_OUTCOME_QUIET_RETIRED,
							 RESOURCE_X_OUTCOME_QUIET_NO_IMAGE,
							 RESOURCE_X_OUTCOME_QUIET_NO_IMAGE_RETIRED };
	for (int x = 0; x < 2; x++)
		for (int n = 0; n < 6; n++) {
			PiFixture f;
			if (!write_start(&f, x ? PCM_STATE_X : PCM_STATE_S, true))
				return;
			UT_ASSERT(write_done(&f, outcomes[n]));
			UT_ASSERT_EQ(f.source.done.common.target_mode, PCM_STATE_X);
			UT_ASSERT_EQ(f.source.done.body.acquire_completion.decision.holders_bitmap, x ? 1 : 13);
			UT_ASSERT_EQ(f.source.done.body.acquire_completion.decision.holders[0].boot_incarnation,
						 f.source.block.body.acquire_decision.holders[0].boot_incarnation);
			pi_end();
		}
}

UT_TEST(test_write_source_settlement_waits_exact_native_quiet_receipt)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXPiCarrier before;
	if (!write_start(&f, PCM_STATE_X, false))
		return;
	if (!write_done(&f, RESOURCE_X_OUTCOME_OK)) {
		UT_ASSERT(false);
		return;
	}
	request = write_request(&f);
	before = f.source.m.state->pi_carrier;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	UT_ASSERT_EQ(f.source.m.state->settlement_retry.pending, 0);
	pi_end();
}

UT_TEST(test_write_source_settlement_keeps_pi_and_independent_quiet_receipt)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmOwnSnapshot quiet = { 0 };
	int32 id = -1;
	if (!write_start(&f, PCM_STATE_S, true))
		return;
	if (!write_done(&f, RESOURCE_X_OUTCOME_OK)) {
		UT_ASSERT(false);
		return;
	}
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	request = write_request(&f);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_handoff_snapshot_exact(
					 &f.source.block, 0, &id, &quiet),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(quiet.flags, 0);
	UT_ASSERT_EQ(id, 7);
	pi_end();
}

static bool
write_master_receipts(PiFixture *f, int outcome, bool callbacks)
{
	CleanFixture *s = &f->source;
	uint32 required = s->block.body.acquire_decision.required_holders_bitmap;
	if (!write_done(f, outcome)) {
		UT_ASSERT(false);
		return false;
	}
	if (!source_done_keep(&s->m, &s->done))
		return false;
	for (int h = 0; h < RESOURCE_X_PROTOCOL_NODE_LIMIT; h++) {
		ResourceXDecodedFrame ack;
		if ((required & (UINT32_C(1) << h)) == 0)
			continue;
		ack = h == 0 ? s->ack : source_ack(&s->m, h);
		UT_ASSERT_EQ(source_apply(&ack, h), RESOURCE_X_APPLY_APPLIED);
		if (callbacks)
			clean_send(&s->m.state->block_intents[h].slot);
	}
	return true;
}

static bool
write_arm(PiFixture *f, int outcome, ResourceXDecodedFrame *request)
{
	if (!write_master_receipts(f, outcome, true))
		return false;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f->source.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	if (f->source.m.state->source_settlement.state != RESOURCE_X_SOURCE_SETTLEMENT_PENDING) {
		UT_ASSERT(false);
		return false;
	}
	*request = clean_decode(f->source.m.state->source_settlement.intent.payload,
							RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2);
	return true;
}

static bool
write_settle_source(PiFixture *f, ResourceXDecodedFrame *request)
{
	ResourceXDecodedFrame ack;
	ResourceXMasterSnapshot out;
	clean_send(&f->source.m.state->source_settlement.intent.slot);
	clean_send(&f->source.m.state->holder_status_intent.slot);
	clean_send(&f->source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f->source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f->source.m.state->holder_status_intent.slot);
	return true;
}

/* Other holders' native C is an explicit authenticated input in this master
 * component. Their real native/receipt/transport path runs in native_holder. */
static void
write_settle_others(PiFixture *f, ResourceXDecodedFrame *request)
{
	for (int h = 0; h < RESOURCE_X_PROTOCOL_NODE_LIMIT; h++) {
		ResourceXDecodedFrame next, ack;
		ResourceXMasterSnapshot out;
		if (h == request->body.acquire_completion.decision.source_node
			|| (request->body.acquire_completion.decision.required_holders_bitmap
				& (UINT32_C(1) << h))
				   == 0)
			continue;
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f->source.m.work),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		next = clean_decode(f->source.m.state->source_settlement.intent.payload,
							RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2);
		UT_ASSERT_EQ(next.common.action_node, h);
		ResourceXIntentSlot staged
			= write_settlement_send(&f->source.m.state->source_settlement.intent.slot);
		ack = next;
		ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
		UT_ASSERT(clean_encode(&ack));
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, h, &out),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&staged, true, ++fake_pcm_clock_us));
	}
}
static bool
write_settle(PiFixture *f, ResourceXDecodedFrame *request)
{
	if (!write_settle_source(f, request))
		return false;
	write_settle_others(f, request);
	return true;
}

UT_TEST(test_write_master_requires_every_holder_receipt_and_callback)
{
	PiFixture f;
	ClusterPcmResourceXMasterState before;
	ResourceXDecodedFrame out;
	if (!write_start(&f, PCM_STATE_S, true)
		|| !write_master_receipts(&f, RESOURCE_X_OUTCOME_OK, false))
		return;
	before = *f.source.m.state;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_source_done_snapshot_exact(&f.source.m.work, &out),
		RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	for (int h = 0; h < 4; h++)
		if (h == 0 || h == 2 || h == 3)
			clean_send(&f.source.m.state->block_intents[h].slot);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.source.m.state->source_settlement.state, RESOURCE_X_SOURCE_SETTLEMENT_PENDING);
	pi_end();
}

UT_TEST(test_write_master_completion_records_all_revocations_and_only_successful_x)
{
	const int outcomes[]
		= { RESOURCE_X_OUTCOME_OK, RESOURCE_X_OUTCOME_QUIET, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE };
	for (int x = 0; x < 2; x++)
		for (int n = 0; n < 3; n++) {
			PiFixture f;
			ResourceXDecodedFrame request;
			struct StopPcmEntryLayout *entry;
			uint64 before;
			if (!write_start(&f, x ? PCM_STATE_X : PCM_STATE_S, true)
				|| !write_arm(&f, outcomes[n], &request) || !write_settle(&f, &request))
				return;
			entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
			before = pg_atomic_read_u64(&entry->transition_count_local);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(entry->x_holder_node, n ? -1 : 1);
			UT_ASSERT_EQ(pg_atomic_read_u32(&entry->master_state), n ? PCM_STATE_N : PCM_STATE_X);
			UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0);
			UT_ASSERT_EQ(pg_atomic_read_u32(&entry->pi_holders_bitmap), 1);
			UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local),
						 before + (x ? 1 : 3) + (n ? 0 : 1));
			for (int h = 0; h < 4; h++)
				UT_ASSERT_EQ(f.source.m.state->acquire_ack_connections[h], 0);
			UT_ASSERT_EQ(f.source.m.state->holder_grants[1].grant_generation,
						 n ? 0 : request.common.authority_generation);
			UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
			/* The canonical work has retired; only its exact DONE may replay. */
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
						 RESOURCE_X_APPLY_STALE);
			UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local),
						 before + (x ? 1 : 3) + (n ? 0 : 1));
			clean_send(&f.source.m.state->grant_intent.slot);
			UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 0);
			UT_ASSERT_EQ(source_done_receive(&f.source.done), RESOURCE_X_APPLY_DUPLICATE);
			pi_end();
		}
}

/* R2 requests S from R1's X, then R1 upgrades its own S and revokes R2.
 * Each peer supplies one authenticated holder witness and settlement ACK. */
static bool
write_remote_successor(PiFixture *f, bool upgrade)
{
	CleanFixture *s = &f->source;
	int requester = upgrade ? 1 : 2;
	int holder = upgrade ? 2 : 1;
	ResourceXDecodedFrame request, ack;
	ResourceXMasterSnapshot out;
	ResourceXIntentSlot staged;
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 len;

	s->m.request = acquire_frame(
		requester, upgrade ? RESOURCE_X_ACQUIRE_RESIDENT : RESOURCE_X_ACQUIRE_FIRST_FILL,
		upgrade ? PCM_STATE_S : PCM_STATE_N, upgrade ? PCM_STATE_X : PCM_STATE_S);
	s->m.request.common.assertion_sequence = s->done.common.assertion_sequence + 1;
	if (upgrade)
		s->m.request.body.acquire_intent.base_generation
			= s->ack.body.acquire_witness.original_proof.source_carrier_generation;
	UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_ASSERT_X, &s->m.request, bytes,
											 sizeof(bytes), &len, &reject));
	UT_ASSERT(cluster_resource_x_wire_decode(RESOURCE_X_MSG_ASSERT_X, bytes, len, &s->m.request,
											 &reject));
	if (!acquire_canonical_start(&s->m.request, &s->m.work))
		return false;
	s->m.plan = decision_plan_read(&s->m.work);
	publish_apply(&s->m);
	UT_ASSERT_EQ(s->m.plan.decision.source_node, 1);
	UT_ASSERT_EQ(s->m.plan.decision.source_kind, upgrade
													 ? RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT
													 : RESOURCE_X_ACQUIRE_SOURCE_REMOTE_CURRENT);
	UT_ASSERT_EQ(s->m.plan.decision.holders_bitmap, upgrade ? 6 : 2);
	UT_ASSERT_EQ(s->m.plan.decision.required_holders_bitmap, upgrade ? 4 : 2);
	ack = source_ack(&s->m, holder);
	if (!upgrade)
		s->ack = ack;
	if (!write_done(f, RESOURCE_X_OUTCOME_OK) || !source_done_keep(&s->m, &s->done))
		return false;
	UT_ASSERT_EQ(source_apply(&ack, holder), RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->block_intents[holder].slot);
	if (upgrade)
		clean_send(&s->m.state->grant_intent.slot);
	if (!clean_arm(s, &request))
		return false;
	UT_ASSERT_EQ(request.common.action_node, holder);
	staged = write_settlement_send(&s->m.state->source_settlement.intent.slot);
	ack = request;
	ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	UT_ASSERT(clean_encode(&ack));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, holder, &out),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&s->m.state->grant_intent.slot);
	UT_ASSERT_EQ(source_done_receive(&s->done), RESOURCE_X_APPLY_DUPLICATE);
	return true;
}

UT_TEST(test_remote_reader_upgrades_while_master_retains_only_old_PI)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXPiCarrier old;
	ClusterPcmLocalPiSnapshotV1 local;
	struct StopPcmEntryLayout *entry;

	if (!write_start(&f, PCM_STATE_X, true) || !write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
		|| !write_settle(&f, &request))
		return;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	clean_send(&f.source.m.state->grant_intent.slot);
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	old = f.source.m.state->pi_carrier;
	UT_ASSERT_EQ(old.pi_refs, 1);
	UT_ASSERT_EQ(old.transport_refs, 0);

	if (!write_remote_successor(&f, false)) {
		pi_end();
		return;
	}
	UT_ASSERT_EQ(entry->x_holder_node, -1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 6);
	if (!write_remote_successor(&f, true)) {
		pi_end();
		return;
	}
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 0);
	UT_ASSERT(memcmp(&old, &f.source.m.state->pi_carrier, sizeof(old)) == 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(f.source.finished.tag, &local));
	UT_ASSERT(memcmp(&f.local, &local, sizeof(local)) == 0);
	UT_ASSERT(!pi_retire(&f, false));
	local_pi_covered = true;
	UT_ASSERT(pi_retire(&f, false));
	UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(entry->x_holder_node, 1);
	pi_end();
}

UT_TEST(test_DONE_retires_exact_prior_X_request_and_preserves_S_until_release)
{
	static const ResourceXHolderGrantProvenance empty_grant;
	for (int direct = 0; direct < 2; direct++) {
		for (int read = 0; read < 2; read++) {
			PiFixture f;
			CleanFixture *s = &f.source;
			ResourceXDecodedFrame request, ack;
			ResourceXMasterSnapshot out;
			ClusterPcmResourceXMasterRequest *prior, released;
			ResourceXHolderGrantProvenance grant;
			bool started;

			started = read ? pi_start_mode(&f, true, 0, PCM_STATE_X)
						   : write_start(&f, PCM_STATE_X, true);
			if (!started) {
				UT_ASSERT(false);
				return;
			}
			prior = &s->m.state->terminal_tombstone.request;
			UT_ASSERT_EQ(prior->phase, RESOURCE_X_MASTER_SETTLED);
			grant = s->m.state->holder_grants[0];
			UT_ASSERT_EQ(prior->final_authority_generation, grant.grant_generation);
			released = *prior;
			released.phase = RESOURCE_X_MASTER_RELEASED;
			if (read) {
				if (!clean_arm(s, &request))
					return;
				clean_send(&s->m.state->source_settlement.intent.slot);
				UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
				ack = clean_decode(s->m.state->holder_status_intent.payload,
								   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
				UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
							 RESOURCE_X_APPLY_APPLIED);
				clean_send(&s->m.state->holder_status_intent.slot);
			} else if (!write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
					   || !write_settle(&f, &request))
				return;
			/* Present the original settled grant in each of its two legal
			 * storage locations at the exact master transition boundary. */
			if (direct) {
				s->m.state->requests[0] = *prior;
				memset(&s->m.state->terminal_tombstone, 0, sizeof(s->m.state->terminal_tombstone));
				prior = &s->m.state->requests[0];
			}
			UT_ASSERT_EQ(prior->phase, RESOURCE_X_MASTER_SETTLED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
						 RESOURCE_X_APPLY_APPLIED);
			clean_send(&s->m.state->grant_intent.slot);
			UT_ASSERT(memcmp(prior, &released, sizeof(released)) == 0);
			UT_ASSERT(
				memcmp(&s->m.state->holder_grants[0], read ? &grant : &empty_grant, sizeof(grant))
				== 0);
			UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
			if (read) {
				ResourceXHolderGrantProvenance other = s->m.state->holder_grants[1];
				UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(
								 s->finished.tag,
								 direct ? PCM_TRANS_S_TO_N_INVALIDATE : PCM_TRANS_S_TO_N_RELEASE,
								 0),
							 PCM_GCS_TRANSITION_APPLIED);
				UT_ASSERT(memcmp(&s->m.state->holder_grants[0], &empty_grant, sizeof(grant)) == 0);
				UT_ASSERT(memcmp(&s->m.state->holder_grants[1], &other, sizeof(other)) == 0);
				UT_ASSERT(memcmp(prior, &released, sizeof(released)) == 0);
				UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
			}
			pi_end();
		}
	}
}

/* A prior legacy downgrade can still have a SETTLED replay record on S.
 * Its final physical release/invalidation must use the original grant. */
UT_TEST(test_final_S_transition_retires_only_exact_incumbent_X_history)
{
	for (int invalidate = 0; invalidate < 2; invalidate++)
		for (int mismatch = 0; mismatch < 2; mismatch++) {
			ResourceXHolderGrantProvenance *grant;
			ClusterPcmResourceXMasterState *state;
			ClusterPcmResourceXMasterRequest expected;
			provenance_grant(0);
			grant = provenance_original_record();
			if (grant == NULL)
				return;
			state = (void *)((char *)grant
							 - offsetof(ClusterPcmResourceXMasterState, holder_grants[0]));
			service_directory_transition(PCM_TRANS_X_TO_S_DOWNGRADE, 0);
			if (mismatch)
				state->terminal_tombstone.request.master_session_incarnation++;
			expected = state->terminal_tombstone.request;
			UT_ASSERT_EQ(expected.phase, RESOURCE_X_MASTER_SETTLED);
			if (!mismatch)
				expected.phase = RESOURCE_X_MASTER_RELEASED;
			UT_ASSERT_EQ(cluster_pcm_lock_apply_gcs_transition_result(
							 make_tag(850),
							 invalidate ? PCM_TRANS_S_TO_N_INVALIDATE : PCM_TRANS_S_TO_N_RELEASE,
							 0),
						 PCM_GCS_TRANSITION_APPLIED);
			UT_ASSERT_EQ(grant->grant_generation, 0);
			UT_ASSERT(memcmp(&expected, &state->terminal_tombstone.request, sizeof(expected)) == 0);
		}
}

/* Reenter the actual successor once, between the receiver's two entry locks.
 * Compare the whole master record across the delayed retirement. */
static PiFixture *settlement_successor;
static ResourceXApplyResult settlement_retire_result, settlement_apply_result;
static ResourceXMasterSnapshot settlement_ingress_snapshot;
static unsigned settlement_retire_calls;
static ClusterPcmResourceXMasterRequest *settlement_change_boot;

static ResourceXApplyResult
interleave_settlement_retire(const ResourceXAssertion *assertion, uint64 sequence,
							 const ResourceXMasterSnapshot *settled)
{
	CleanFixture *s = &settlement_successor->source;
	ClusterPcmResourceXMasterState before;
	settlement_retire_calls++;
	settlement_ingress_snapshot = *settled;
	UT_ASSERT_EQ(settled->phase, RESOURCE_X_MASTER_SETTLED);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&s->m.work),
				 RESOURCE_X_APPLY_APPLIED);
	if (settlement_change_boot != NULL)
		settlement_change_boot->requester_boot_incarnation++;
	before = *s->m.state;
	settlement_retire_result
		= cluster_pcm_lock_resource_x_settled_retire_exact(assertion, sequence, settled);
	UT_ASSERT(memcmp(s->m.state, &before, sizeof(before)) == 0);
	return settlement_retire_result;
}

static void
settlement_observe_trace(uint16 kind, const ResourceXDecodedFrame *frame, int32 peer, int32 result)
{
	cluster_pcm_lock_resource_x_trace_frame(kind, frame, peer, result);
	if (kind == RESOURCE_X_TRACE_APPLY)
		settlement_apply_result = result;
}

/* The actual receiver, decoder, install and retire consumers and gate fuser
 * run here. Unrelated message kinds and log sampling stay outside the test. */
#define gcs_block_resource_x_frame_diagnostic(kind) 0
#define GCS_BLOCK_RESOURCE_X_DIAGNOSTIC_COUNT 0
#define gcs_block_resource_x_diagnostic_should_log(...) false
#define cluster_ic_dispatch_data_observation(env) NULL
#define gcs_block_resource_x_type17_ingress(...) RESOURCE_X_APPLY_INVALID
#define gcs_block_resource_x_kind9_ingress(...) ((void)0)
#define gcs_block_resource_x_requester_join_ingress(...) RESOURCE_X_APPLY_INVALID
#define gcs_block_resource_x_requester_terminal_try(...) RESOURCE_X_APPLY_INVALID
#define cluster_ic_tier1_my_data_channel() 0
#define cluster_pcm_lock_resource_x_settled_retire_exact interleave_settlement_retire
#define cluster_pcm_lock_resource_x_trace_frame settlement_observe_trace
#include "test_cluster_resource_x_settlement_dispatch.inc"
#undef cluster_pcm_lock_resource_x_trace_frame
#undef cluster_pcm_lock_resource_x_settled_retire_exact
#undef cluster_ic_tier1_my_data_channel
#undef gcs_block_resource_x_requester_terminal_try
#undef gcs_block_resource_x_requester_join_ingress
#undef gcs_block_resource_x_type17_ingress
#undef cluster_ic_dispatch_data_observation
#undef gcs_block_resource_x_kind9_ingress
#undef gcs_block_resource_x_diagnostic_should_log
#undef GCS_BLOCK_RESOURCE_X_DIAGNOSTIC_COUNT
#undef gcs_block_resource_x_frame_diagnostic

static void
deliver_prior_settlement(const ResourceXDecodedFrame *frame)
{
	ClusterICEnvelope env = { 0 };
	ResourceXWireReject reject;
	uint8 payload[RESOURCE_X_SHORT_V1_BYTES];
	uint16 length;

	env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
	env.source_node_id = frame->common.action_node;
	env.dest_node_id = cluster_node_id;
	env.epoch = cluster_epoch_get_current();
	UT_ASSERT(cluster_resource_x_wire_encode(env.msg_type, frame, payload, sizeof(payload), &length,
											 &reject));
	env.payload_length = length;
	settlement_apply_result = RESOURCE_X_APPLY_INVALID;
	UT_ASSERT(gcs_block_try_resource_x_frame(&env, payload));
}

UT_TEST(test_duplicate_install_ingress_during_successor_DONE_preserves_OPEN)
{
	for (int direct = 0; direct < 2; direct++) {
		PiFixture f;
		ResourceXDecodedFrame request, replay;
		ClusterPcmResourceXMasterState *state;
		ClusterPcmResourceXMasterRequest *prior;
		ResourceXGateSnapshot gate, after;
		ResourceXAssertion assertion;
		ResourceXMasterSnapshot wrong;

		if (!write_start(&f, PCM_STATE_X, true) || !write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
			|| !write_settle(&f, &request))
			return;
		state = f.source.m.state;
		prior = &state->terminal_tombstone.request;
		replay = provenance_settlement(f.source.finished.tag, 0, prior->ordered_lane);
		/* Present the authentic grant in both storage forms at the boundary. */
		if (direct) {
			state->requests[0] = *prior;
			memset(&state->terminal_tombstone, 0, sizeof(state->terminal_tombstone));
			prior = &state->requests[0];
		}
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
		UT_ASSERT_EQ(gate.phase, RESOURCE_X_GATE_OPEN);
		settlement_successor = &f;
		settlement_retire_calls = 0;
		deliver_prior_settlement(&replay);
		UT_ASSERT_EQ(settlement_retire_calls, 1);
		UT_ASSERT_EQ(settlement_retire_result, RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(settlement_apply_result, RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&after));
		UT_ASSERT_EQ(after.phase, RESOURCE_X_GATE_OPEN);
		UT_ASSERT(memcmp(&gate, &after, sizeof(gate)) == 0);
		UT_ASSERT_EQ(prior->phase, RESOURCE_X_MASTER_RELEASED);
		UT_ASSERT_EQ(state->holder_grants[1].grant_generation, request.common.authority_generation);

		/* Subsequent delivery also observes RELEASED in the first lock scope.
		 * A wrong page proof must never replay that historical grant. */
		deliver_prior_settlement(&replay);
		UT_ASSERT_EQ(settlement_apply_result, RESOURCE_X_APPLY_DUPLICATE);
		replay.body.install_settlement.page_checksum++;
		deliver_prior_settlement(&replay);
		UT_ASSERT_EQ(settlement_apply_result, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(settlement_retire_calls, 1);

		/* Every immutable snapshot field still has to identify that grant. */
		assertion = settlement_ingress_snapshot.assertion;
#define CHECK_STALE(field)                                                                         \
	do {                                                                                           \
		wrong = settlement_ingress_snapshot;                                                       \
		wrong.field++;                                                                             \
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_settled_retire_exact(                             \
						 &assertion, settlement_ingress_snapshot.assertion_sequence, &wrong),      \
					 RESOURCE_X_APPLY_STALE);                                                      \
	} while (0)
		CHECK_STALE(assertion.resource.blockNum);
		CHECK_STALE(assertion.requester_node);
		CHECK_STALE(base_authority_generation);
		CHECK_STALE(resource_formation);
		CHECK_STALE(master_session_incarnation);
		CHECK_STALE(assertion_sequence);
		CHECK_STALE(final_authority_generation);
		CHECK_STALE(source_carrier_generation);
		CHECK_STALE(requester_target_generation);
		CHECK_STALE(incompatible_holders_bitmap);
		CHECK_STALE(blocked_holders_bitmap);
		CHECK_STALE(source_node);
		CHECK_STALE(proof_kind);
		CHECK_STALE(source_disposition);
		CHECK_STALE(phase);
#undef CHECK_STALE
		pi_end();
	}
}

/* Change only the second lock's requester incarnation after successor DONE. */
static void
check_install_retired_boot(bool direct)
{
	PiFixture f;
	ResourceXDecodedFrame request, replay;
	ClusterPcmResourceXMasterState *state;
	ResourceXGateSnapshot gate;

	if (!write_start(&f, PCM_STATE_X, true) || !write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
		|| !write_settle(&f, &request))
		return;
	state = f.source.m.state;
	settlement_change_boot = &state->terminal_tombstone.request;
	replay = provenance_settlement(f.source.finished.tag, 0, settlement_change_boot->ordered_lane);
	if (direct) {
		state->requests[0] = *settlement_change_boot;
		memset(&state->terminal_tombstone, 0, sizeof(state->terminal_tombstone));
		settlement_change_boot = &state->requests[0];
	}
	settlement_successor = &f;
	settlement_retire_calls = 0;
	deliver_prior_settlement(&replay);
	settlement_change_boot = NULL;
	UT_ASSERT_EQ(settlement_retire_calls, 1);
	UT_ASSERT_EQ(settlement_retire_result, RESOURCE_X_APPLY_STALE);
	UT_ASSERT(cluster_pcm_lock_resource_x_gate_snapshot(&gate));
	UT_ASSERT(gate.phase != RESOURCE_X_GATE_OPEN);
	UT_ASSERT_EQ(state->holder_grants[1].grant_generation, request.common.authority_generation);
	pi_end();
}
UT_TEST(test_install_retired_direct_changed_boot_fences)
{
	check_install_retired_boot(true);
}
UT_TEST(test_install_retired_tombstone_changed_boot_fences)
{
	check_install_retired_boot(false);
}

UT_TEST(test_write_master_checks_whole_transition_budget_before_any_revocation)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	struct StopPcmEntryLayout *entry;
	ClusterPcmResourceXMasterState before;
	if (!write_start(&f, PCM_STATE_S, true) || !write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
		|| !write_settle(&f, &request))
		return;
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	pg_atomic_write_u64(&entry->transition_count_local, UINT64_MAX - 4);
	f.source.m.state->requests[1].head_transition_generation = UINT64_MAX - 4;
	before = *f.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->s_holders_bitmap), 13);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local), UINT64_MAX - 4);
	pg_atomic_write_u64(&entry->transition_count_local, UINT64_MAX - 5);
	f.source.m.state->requests[1].head_transition_generation = UINT64_MAX - 5;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(pg_atomic_read_u64(&entry->transition_count_local), UINT64_MAX - 1);
	pi_end();
}

UT_TEST(test_write_source_inflight_and_failed_callbacks_keep_original_carrier)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ResourceXIntentSlot pending;
	if (!write_start(&f, PCM_STATE_X, true) || !write_done(&f, RESOURCE_X_OUTCOME_QUIET))
		return;
	request = write_request(&f);
	pending = clean_stage(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(f.source.m.state->settlement_retry.pending, 1);
	/* Extended receive retains a pending retry; it never claims a running
	 * legacy receive. The same valid wire and carrier must fail closed. */
	f.source.m.state->settlement_retry.running = 1;
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	f.source.m.state->settlement_retry.running = 0;
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&pending, false,
																			++fake_pcm_clock_us));
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 1);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_LOCAL_WAIT);
	fake_pcm_clock_us += 500000; /* Existing bounded transport retry cadence. */
	clean_send(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	pi_end();
}

UT_TEST(test_write_source_data_retirement_is_independent_in_both_orders)
{
	for (int data_first = 0; data_first < 2; data_first++) {
		PiFixture f;
		ResourceXDecodedFrame request;
		if (!write_start(&f, PCM_STATE_X, true) || !write_done(&f, RESOURCE_X_OUTCOME_OK))
			return;
		request = write_request(&f);
		local_pi_covered = true;
		if (data_first)
			UT_ASSERT(pi_retire(&f, false));
		clean_send(&f.source.m.state->holder_status_intent.slot);
		clean_send(&f.source.m.state->holder_image_intent);
		UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid,
					 data_first ? 0 : RESOURCE_X_HOLDER_PAIR_PUBLISHED);
		if (!data_first)
			UT_ASSERT(pi_retire(&f, true));
		UT_ASSERT_EQ(f.source.m.state->holder_image.valid, 0);
		UT_ASSERT_EQ(f.source.m.state->holder_status_intent.slot.kind,
					 RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
		pi_end();
	}
}

UT_TEST(test_write_source_late_replay_never_reopens_transport_or_native_fence)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ClusterPcmResourceXPiCarrier before;
	if (!write_start(&f, PCM_STATE_S, true) || !write_done(&f, RESOURCE_X_OUTCOME_OK))
		return;
	request = write_request(&f);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	before = f.source.m.state->pi_carrier;
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f.source.block, 0, 7, &f.source.prepared, &f.source.finished),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, &f.source.m.state->pi_carrier, sizeof(before)) == 0);
	pi_end();
}

UT_TEST(test_write_source_mismatched_full_receipt_cannot_retire_original_pair)
{
	for (int fault = 0; fault < 6; fault++) {
		PiFixture f;
		ResourceXDecodedFrame request;
		ClusterPcmResourceXMasterState before;
		ResourceXApplyResult result;
		if (!write_start(&f, PCM_STATE_X, true) || !write_done(&f, RESOURCE_X_OUTCOME_OK))
			return;
		request = write_request(&f);
		switch (fault) {
		case 0:
			request.body.acquire_completion.page_crc32c++;
			break;
		case 1:
			request.body.acquire_completion.decision.episode.reservation_token++;
			break;
		case 2:
			request.common.semantic_crc32c++;
			break;
		case 3:
			request.common.master_session_incarnation++;
			break;
		case 4:
			request.body.acquire_completion.decision_crc32c++;
			break;
		case 5:
			request.body.acquire_completion.decision.holders[0].boot_incarnation++;
			break;
		}
		if (fault != 2)
			UT_ASSERT(clean_encode(&request));
		before = *f.source.m.state;
		result = clean_receive(&request);
		UT_ASSERT(result != RESOURCE_X_APPLY_APPLIED && result != RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
		pi_end();
	}
}

UT_TEST(test_write_master_source_ack_and_physical_callback_are_independent)
{
	PiFixture f;
	ResourceXDecodedFrame request, ack;
	ResourceXMasterSnapshot out;
	ResourceXIntentSlot pending;
	ClusterPcmResourceXMasterState before;
	if (!write_start(&f, PCM_STATE_S, true) || !write_arm(&f, RESOURCE_X_OUTCOME_QUIET, &request))
		return;
	pending = clean_stage(&f.source.m.state->source_settlement.intent.slot);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	ack.body.acquire_completion.page_scn++;
	UT_ASSERT(clean_encode(&ack));
	before = *f.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_STALE);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	ack = clean_decode(f.source.m.state->holder_status_intent.payload,
					   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, 0, &out),
				 RESOURCE_X_APPLY_APPLIED);
	before = *f.source.m.state;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&before, f.source.m.state, sizeof(before)) == 0);
	UT_ASSERT(!cluster_pcm_lock_resource_x_outbound_intent_complete_exact(&pending));
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&pending, false,
																			++fake_pcm_clock_us));
	write_settle_others(&f, &request);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(((struct StopPcmEntryLayout *)fake_pcm_entries.data[0])->x_holder_node, -1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->grant_intent.slot);
	UT_ASSERT_EQ(f.source.m.state->deferred_settlement.present, 0);
	pi_end();
}

UT_TEST(test_write_source_ack_send_refusal_keeps_its_exact_receipt)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	ResourceXIntentSlot pending;
	ClusterPcmResourceXSettlementRetry before;
	if (!write_start(&f, PCM_STATE_X, true) || !write_done(&f, RESOURCE_X_OUTCOME_OK))
		return;
	request = write_request(&f);
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_APPLIED);
	before = f.source.m.state->settlement_retry;
	pending = f.source.m.state->holder_status_intent.slot;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_outbound_intent_not_admitted_exact(
					 &pending, ++fake_pcm_clock_us),
				 RESOURCE_X_INTENT_NOT_ADMITTED);
	fake_pcm_clock_us += 500000;
	pending = clean_stage(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&pending, false,
																			++fake_pcm_clock_us));
	UT_ASSERT(memcmp(&before, &f.source.m.state->settlement_retry, sizeof(before)) == 0);
	UT_ASSERT_EQ(clean_receive(&request), RESOURCE_X_APPLY_DUPLICATE);
	fake_pcm_clock_us += 500000;
	clean_send(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	pi_end();
}

UT_TEST(test_write_master_settles_every_other_S_holder_before_retiring_head)
{
	PiFixture f;
	ResourceXDecodedFrame request, ack, prior;
	ResourceXMasterSnapshot out;
	if (!write_start(&f, PCM_STATE_S, true) || !write_arm(&f, RESOURCE_X_OUTCOME_OK, &request)
		|| !write_settle_source(&f, &request))
		return;
	prior = request;
	prior.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	UT_ASSERT(clean_encode(&prior));
	for (int h = 2; h < 4; h++) {
		ResourceXApplyResult result
			= cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work);
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_LOCAL_WAIT);
		if (result != RESOURCE_X_APPLY_LOCAL_WAIT) {
			pi_end();
			return;
		}
		request = clean_decode(f.source.m.state->source_settlement.intent.payload,
							   RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2);
		UT_ASSERT_EQ(request.common.action_node, h);
		UT_ASSERT(f.source.m.state->requests[1].phase != RESOURCE_X_MASTER_NONE);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(
						 &prior, prior.common.action_node, &out),
					 RESOURCE_X_APPLY_STALE);
		ack = request;
		ack.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
		UT_ASSERT(clean_encode(&ack));
		ResourceXIntentSlot staged
			= write_settlement_send(&f.source.m.state->source_settlement.intent.slot);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, h, &out),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&ack, h, &out),
					 RESOURCE_X_APPLY_DUPLICATE);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
					 RESOURCE_X_APPLY_LOCAL_WAIT);
		UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(
			&staged, true, ++fake_pcm_clock_us));
		prior = ack;
	}
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_done_resume_exact(&f.source.m.work),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.source.m.state->acquire_settled_holders_bitmap, 0);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_settlement_ack_exact(&prior, 3, &out),
				 RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(f.source.m.state->acquire_settled_holders_bitmap, 0);
	pi_end();
}
UT_TEST(test_write_holder_settlement_codec_rejects_nonholder_and_wrong_mode)
{
	PiFixture f;
	ResourceXDecodedFrame request;
	if (!write_start(&f, PCM_STATE_S, true) || !write_done(&f, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE))
		return;
	request = f.source.done;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2;
	request.common.action_node = 2;
	UT_ASSERT(clean_encode(&request));
	request.common.action_node = 1;
	UT_ASSERT(!clean_encode(&request));
	request = f.source.done;
	request.kind = RESOURCE_X_WIRE_SOURCE_SETTLEMENT_ACK_V2;
	request.common.action_node = 3;
	UT_ASSERT(clean_encode(&request));
	request.common.target_mode = PCM_STATE_S;
	UT_ASSERT(!clean_encode(&request));
	pi_end();
}
int
main(void)
{
	UT_PLAN(20);
	UT_RUN(test_write_source_all_six_complete_receipts_retain_full_authority);
	UT_RUN(test_write_source_settlement_waits_exact_native_quiet_receipt);
	UT_RUN(test_write_source_settlement_keeps_pi_and_independent_quiet_receipt);
	UT_RUN(test_write_master_requires_every_holder_receipt_and_callback);
	UT_RUN(test_write_master_completion_records_all_revocations_and_only_successful_x);
	UT_RUN(test_remote_reader_upgrades_while_master_retains_only_old_PI);
	UT_RUN(test_DONE_retires_exact_prior_X_request_and_preserves_S_until_release);
	UT_RUN(test_final_S_transition_retires_only_exact_incumbent_X_history);
	UT_RUN(test_duplicate_install_ingress_during_successor_DONE_preserves_OPEN);
	UT_RUN(test_install_retired_direct_changed_boot_fences);
	UT_RUN(test_install_retired_tombstone_changed_boot_fences);
	UT_RUN(test_write_master_checks_whole_transition_budget_before_any_revocation);
	UT_RUN(test_write_source_inflight_and_failed_callbacks_keep_original_carrier);
	UT_RUN(test_write_source_data_retirement_is_independent_in_both_orders);
	UT_RUN(test_write_source_late_replay_never_reopens_transport_or_native_fence);
	UT_RUN(test_write_source_mismatched_full_receipt_cannot_retire_original_pair);
	UT_RUN(test_write_master_source_ack_and_physical_callback_are_independent);
	UT_RUN(test_write_source_ack_send_refusal_keeps_its_exact_receipt);
	UT_RUN(test_write_master_settles_every_other_S_holder_before_retiring_head);
	UT_RUN(test_write_holder_settlement_codec_rejects_nonholder_and_wrong_mode);
	UT_DONE();
	return ut_failed_count ? 1 : 0;
}

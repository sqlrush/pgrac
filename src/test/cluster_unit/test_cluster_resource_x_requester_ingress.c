/* Actual GCS receiver/admission and original PCM evidence/ACK consumers.
 * Session/capability observations are explicit environment providers; native
 * completion and unrelated service leaves must never run in these cases.
 * This suite does not qualify a complete ordinary native acquisition. */
#include "postgres.h"
#include "cluster/cluster_ic_router.h"
#define gcs_block_resource_x_gate_session_snapshot_result ingress_prior_session
#define gcs_block_resource_x_gate_session_recheck_result ingress_prior_recheck
#include "test_cluster_resource_x_master_ack_fixture.inc"
#undef gcs_block_resource_x_gate_session_snapshot_result
#undef gcs_block_resource_x_gate_session_recheck_result
#include "test_cluster_resource_x_transport_frames.inc"
#include "test_cluster_resource_x_requester_evidence_fixture.inc"

static uint64 ingress_master_session = 31;
static unsigned ingress_cleanup_calls, ingress_terminal_calls, ingress_master_calls;
static unsigned ingress_requester_calls, ingress_unrelated_calls;
static ResourceXApplyResult ingress_last_master, ingress_last_requester;
static bool ingress_session_drift;
static PcmXSessionAuthResult ingress_session_gap = PCM_X_SESSION_AUTH_OK;
static ClusterICDataObservation *ingress_data_carrier;
static unsigned ingress_outer_hello_samples;
static unsigned ingress_deferrals;
static ClusterSemanticResourceXPeerOpenResult ingress_peer_open_override
	= CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_NOT_CHECKED;
static unsigned ingress_peer_open_override_count;
static unsigned ingress_gate_snapshot_calls;
static uint64 ingress_gate_freeze_generation;
static unsigned ingress_gate_freeze_bump_on_sample;
static unsigned ingress_gate_freeze_phase_on_sample;
static unsigned ingress_gate_formation_bump_on_sample;

static bool
ingress_sample_hello(int32 node, uint32 required, uint32 *capability, uint32 *generation)
{
	ingress_outer_hello_samples++;
	return cluster_sf_peer_capability_word_sample(node, required, capability, generation);
}

static PcmXSessionAuthResult
gcs_block_resource_x_gate_session_snapshot_result(const BufferTag *tag, ResourceXGateSnapshot *gate,
												  int32 *master, uint64 *session)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	memset(gate, 0, sizeof(*gate));
	*master = -1;
	*session = 0;
	ingress_gate_snapshot_calls++;
	if (ingress_gate_freeze_phase_on_sample != 0
		&& ingress_gate_snapshot_calls == ingress_gate_freeze_phase_on_sample)
		return PCM_X_SESSION_AUTH_INVALID;
	if (!cluster_pcm_lock_resource_x_gate_snapshot(gate) || gate->phase != RESOURCE_X_GATE_OPEN) {
		memset(gate, 0, sizeof(*gate));
		return PCM_X_SESSION_AUTH_INVALID;
	}
	if (ingress_gate_freeze_bump_on_sample != 0
		&& ingress_gate_snapshot_calls == ingress_gate_freeze_bump_on_sample)
		ingress_gate_freeze_generation++;
	gate->freeze_generation += ingress_gate_freeze_generation;
	if (ingress_gate_formation_bump_on_sample != 0
		&& ingress_gate_snapshot_calls == ingress_gate_formation_bump_on_sample)
		gate->formation++;
	*master = cluster_gcs_lookup_master(*tag);
	*session = ingress_master_session + ingress_session_drift;
	if (ingress_session_gap != PCM_X_SESSION_AUTH_OK)
		return ingress_session_gap;
	return PCM_X_SESSION_AUTH_OK;
}

static ResourceXApplyResult
ingress_target_peer_capture(const ClusterSemanticAdmissionToken *admission, int32 peer_node,
							uint32 authenticated_connection_generation, uint64 *authenticated_boot,
							ClusterSemanticResourceXPeerOpenResult *observed)
{
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	if (ingress_peer_open_override_count > 0) {
		ClusterSemanticResourceXPeerOpenResult raw = ingress_peer_open_override;

		ingress_peer_open_override_count--;
		if (observed != NULL)
			*observed = raw;
		if (authenticated_boot != NULL)
			*authenticated_boot = 0;
		if (!cluster_semantic_activation_recheck(admission))
			return RESOURCE_X_APPLY_STALE;
		switch (raw) {
		case CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE:
		case CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_CAPABILITY_NOT_READY:
		case CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN:
		case CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_IMAGE_OBSERVATION_PENDING:
			return RESOURCE_X_APPLY_BAD_STATE;
		case CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_MATCH:
			break;
		default:
			return RESOURCE_X_APPLY_STALE;
		}
	}
	return gcs_block_resource_x_target_peer_capture_exact(
		admission, peer_node, authenticated_connection_generation, authenticated_boot, observed);
}

static ResourceXApplyResult
ingress_target_peer_result(const ClusterSemanticAdmissionToken *admission, int32 peer_node,
						   uint32 authenticated_connection_generation)
{
	return ingress_target_peer_capture(admission, peer_node, authenticated_connection_generation,
									   NULL, NULL);
}

static ResourceXApplyResult
ingress_collect(const ResourceXDecodedFrame *frame, int32 source, uint32 ingress, int32 master,
				uint32 master_ingress, uint64 r4, ResourceXRequesterJoinSnapshot *out)
{
	ingress_requester_calls++;
	ingress_last_requester = cluster_pcm_lock_resource_x_requester_join_current_exact(
		frame, source, ingress, master, master_ingress, r4, out);
	return ingress_last_requester;
}

static ResourceXApplyResult
ingress_master_ack(const ResourceXDecodedFrame *frame, int32 source, ResourceXMasterSnapshot *out)
{
	ingress_master_calls++;
	ingress_last_master = cluster_pcm_lock_resource_x_blocked_to_n_exact(frame, source, out);
	return ingress_last_master;
}

static ResourceXApplyResult
ingress_unrelated(void)
{
	ingress_unrelated_calls++;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}

static ResourceXApplyResult
ingress_cleanup(void)
{
	ingress_cleanup_calls++;
	return RESOURCE_X_APPLY_STALE;
}

static ResourceXApplyResult
ingress_terminal(void)
{
	ingress_terminal_calls++;
	UT_ASSERT(false);
	return RESOURCE_X_APPLY_INVALID;
}

#include "test_cluster_resource_x_master_done_ingress.inc"

/* Logging and unrelated handlers are leaves, not replacements for the tested
 * receiver, TARGET admission, session recheck, join or master ACK policy. */
#define gcs_block_resource_x_diagnostic_should_log(kind, result) false
#define gcs_block_resource_x_cleanup_frame_exact(...) ingress_cleanup()
#define gcs_block_resource_x_requester_terminal_try(...) ingress_terminal()
#define gcs_block_resource_x_kind9_ingress(...) ((void)ingress_unrelated())
#define cluster_ic_dispatch_data_observation(env) ingress_data_carrier
#define cluster_sf_peer_capability_word_sample ingress_sample_hello
#define cluster_ic_dispatch_defer(env)                                                             \
	do {                                                                                           \
		if (ingress_data_carrier != NULL)                                                          \
			ingress_deferrals++;                                                                   \
		else                                                                                       \
			(void)ingress_unrelated();                                                             \
	} while (0)
#define cluster_authority_wait_for_admission_publication() true
#define gcs_block_resource_x_type17_ingress(...) ingress_unrelated()
#define gcs_block_resource_x_source_settlement_ingress(...) ingress_unrelated()
#define gcs_block_pcm_x_resource_x_master_durable_try(...) ingress_unrelated()
#define gcs_block_resource_x_fail_closed_current() ((void)ingress_unrelated())
#define cluster_ic_tier1_my_data_channel() 0
#define cluster_pcm_lock_resource_x_requester_join_current_exact ingress_collect
#define cluster_pcm_lock_resource_x_blocked_to_n_exact ingress_master_ack
#define gcs_block_resource_x_target_peer_capture_exact ingress_target_peer_capture
#define gcs_block_resource_x_target_peer_result_exact ingress_target_peer_result
#include "test_cluster_resource_x_requester_ingress.inc"
#undef gcs_block_resource_x_target_peer_result_exact
#undef gcs_block_resource_x_target_peer_capture_exact
#undef cluster_pcm_lock_resource_x_blocked_to_n_exact
#undef cluster_pcm_lock_resource_x_requester_join_current_exact
#undef cluster_ic_tier1_my_data_channel
#undef gcs_block_resource_x_fail_closed_current
#undef gcs_block_pcm_x_resource_x_master_durable_try
#undef gcs_block_resource_x_source_settlement_ingress
#undef gcs_block_resource_x_type17_ingress
#undef cluster_authority_wait_for_admission_publication
#undef cluster_ic_dispatch_defer
#undef cluster_sf_peer_capability_word_sample
#undef cluster_ic_dispatch_data_observation
#undef gcs_block_resource_x_kind9_ingress
#undef gcs_block_resource_x_requester_terminal_try
#undef gcs_block_resource_x_cleanup_frame_exact
#undef gcs_block_resource_x_diagnostic_should_log

static void
ingress_boot_observation(int32 node, unsigned read pg_attribute_unused())
{
	auth_peer_boot = node == 0 ? 31 : node == 1 ? 101 : (uint64)200 + node;
}

static bool
ingress_begin(EvidenceFixture *f, int profile)
{
	if (!evidence_begin(f, profile))
		return false;
	ingress_cleanup_calls = ingress_terminal_calls = ingress_master_calls = 0;
	ingress_requester_calls = ingress_unrelated_calls = 0;
	ingress_master_session = 31;
	ingress_session_drift = false;
	ingress_session_gap = PCM_X_SESSION_AUTH_OK;
	ingress_deferrals = 0;
	ingress_peer_open_override = CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_NOT_CHECKED;
	ingress_peer_open_override_count = 0;
	ingress_gate_snapshot_calls = 0;
	ingress_gate_freeze_generation = 0;
	ingress_gate_freeze_bump_on_sample = 0;
	ingress_gate_freeze_phase_on_sample = 0;
	ingress_gate_formation_bump_on_sample = 0;
	ingress_last_master = ingress_last_requester = RESOURCE_X_APPLY_INVALID;
	master_durable_admission = true;
	master_durable_admission_depth = 0;
	ready_peer_ok = true;
	ready_connection_generation = fake_rx_capability_generation = 61;
	bootstrap_ingress_generation = 61;
	auth_observation_hook = ingress_boot_observation;
	return true;
}

static ClusterICEnvelope
ingress_envelope(const ResourceXDecodedFrame *frame)
{
	ClusterICEnvelope env = { 0 };
	env.msg_type = frame->kind == RESOURCE_X_WIRE_BLOCKED_TO_N ? RESOURCE_X_MSG_BLOCKED_TO_N
															   : RESOURCE_X_MSG_IMAGE_OR_GRANT;
	env.source_node_id = frame->kind == RESOURCE_X_WIRE_AUTHORITY_GRANT
							 ? frame->body.acquire_decision.master_node
							 : frame->common.action_node;
	env.dest_node_id = cluster_node_id;
	env.epoch = 17;
	env.payload_length = frame->payload_bytes;
	return env;
}

static bool
ingress_deliver_as(const ResourceXDecodedFrame *frame, ClusterICEnvelope env)
{
	uint8 bytes[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
	uint16 len;
	ResourceXWireReject reject;
	bool consumed;
	UT_ASSERT(
		cluster_resource_x_wire_encode(env.msg_type, frame, bytes, sizeof(bytes), &len, &reject));
	consumed = gcs_block_try_resource_x_frame(&env, bytes);
	UT_ASSERT_EQ(fake_lwlock_depth, 0);
	UT_ASSERT_EQ(master_durable_admission_depth, 0);
	UT_ASSERT_EQ(ingress_cleanup_calls + ingress_terminal_calls + ingress_unrelated_calls, 0);
	return consumed;
}

static void
ingress_deliver(const ResourceXDecodedFrame *frame)
{
	UT_ASSERT(ingress_deliver_as(frame, ingress_envelope(frame)));
}

static ResourceXApplyResult
ingress_snapshot(const EvidenceFixture *f, ResourceXRequesterJoinSnapshot *out)
{
	ResourceXDecodedFrame grant, image;
	return cluster_pcm_lock_resource_x_requester_join_frames_exact(
		&f->request.common.logical_assertion, &grant, &image, out);
}

static void
ingress_connection_changes_during_observation(int32 node, unsigned read)
{
	ingress_boot_observation(node, read);
	if (read == 2)
		fake_rx_capability_generation++;
}

static void
ingress_torn_boot_observation(int32 node, unsigned read)
{
	ingress_boot_observation(node, read);
	if (read == 2)
		auth_slot_generation++;
}

UT_TEST(test_ingress_classifier_recognizes_all_complete_carriers)
{
	UT_ASSERT(gcs_block_resource_x_frame_diagnostic(RESOURCE_X_WIRE_SOURCE_SETTLEMENT_V2)
			  != GCS_BLOCK_RESOURCE_X_DIAGNOSTIC_COUNT);
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_IMAGE_OR_GRANT,
													 RESOURCE_X_DECISION_V4_BYTES));
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_IMAGE_OR_GRANT,
													 RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES));
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_BLOCK_TO_N,
													 RESOURCE_X_DECISION_V4_BYTES));
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_BLOCKED_TO_N,
													 RESOURCE_X_WITNESS_V4_BYTES));
	UT_ASSERT(gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_BLOCKED_TO_N,
													 RESOURCE_X_SOURCE_WITNESS_V4_BYTES));
	UT_ASSERT(!gcs_block_resource_x_payload_candidate(RESOURCE_X_MSG_ASSERT_X,
													  RESOURCE_X_DECISION_V4_BYTES));
}

UT_TEST(test_routed_master_ACK_keeps_original_receiver_hello)
{
	EvidenceFixture f;
	ClusterICDataObservation carrier = { .connection_generation = 61, .record_generation = 77 };
	ClusterICEnvelope env = { .msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE,
							  .source_node_id = 0,
							  .dest_node_id = 1,
							  .epoch = 17,
							  .payload_length = RESOURCE_X_COMPLETE_V5_BYTES };
	ResourceXDecodedFrame ack;
	ResourceXDecodedAcquireCompletion *completion;

	if (!ingress_begin(&f, 0)) {
		UT_ASSERT(false);
		return;
	}
	ack = f.decision;
	ack.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
	ack.common.action_node = 0;
	ack.common.outcome = RESOURCE_X_OUTCOME_DUPLICATE;
	ack.payload_bytes = env.payload_length;
	completion = &ack.body.acquire_completion;
	completion->native_generation = completion->decision.episode.base_generation + 1;
	completion->page_scn = completion->decision.disk_watermark_scn;
	completion->decision_crc32c = f.decision.common.semantic_crc32c;
	ingress_outer_hello_samples = 0;
	ingress_data_carrier = &carrier;
	UT_ASSERT(ingress_deliver_as(&ack, env));
	UT_ASSERT_EQ(ingress_outer_hello_samples, 0);
	/* A first delivery still binds the actual receiver's current HELLO. */
	ingress_data_carrier = NULL;
	UT_ASSERT(ingress_deliver_as(&ack, env));
	UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
}

UT_TEST(test_type14_replay_uses_original_DATA_hello)
{
	ResourceXDecodedFrame frame;
	ClusterICEnvelope env;
	ResourceXWireReject reject;
	ResourceXBootstrapWork work;
	uint8 wire[RESOURCE_X_ACQUIRE_V3_BYTES];
	uint16 size = 0;

	acquire_reset();
	env = acquire_envelope(2);
	frame = acquire_frame(2, RESOURCE_X_ACQUIRE_RESIDENT, PCM_STATE_N, PCM_STATE_S);
	UT_ASSERT(
		cluster_resource_x_wire_encode(env.msg_type, &frame, wire, sizeof(wire), &size, &reject));
	acquire_data_env = &env;
	ingress_data_carrier = &acquire_carrier;
	memset(&acquire_carrier, 0, sizeof(acquire_carrier));
	ingress_outer_hello_samples = acquire_deferrals = 0;
	auth_slot_valid = false;
	UT_ASSERT(gcs_block_try_resource_x_frame(&env, wire));
	UT_ASSERT_EQ(acquire_deferrals, 1);
	UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
	if (acquire_deferrals == 1) {
		auth_slot_valid = true;
		UT_ASSERT(gcs_block_try_resource_x_frame(&env, wire));
		UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
		UT_ASSERT_EQ(acquire_deferrals, 1);
		work = bootstrap_next_work();
		UT_ASSERT_EQ(work.authenticated_ingress_connection_generation, 61);
		UT_ASSERT_EQ(work.request.assertion_sequence, frame.common.assertion_sequence);
	}
	ingress_data_carrier = NULL;
	acquire_data_env = NULL;
	auth_slot_valid = true;
}

UT_TEST(test_master_done_replay_uses_original_DATA_hello)
{
	static const uint8 outcomes[3]
		= { RESOURCE_X_OUTCOME_OK, RESOURCE_X_OUTCOME_QUIET, RESOURCE_X_OUTCOME_QUIET_NO_IMAGE };

	for (int i = 0; i < 3; i++) {
		PublishFixture f;
		ResourceXDecodedFrame grant, done;
		ClusterICEnvelope env = { 0 };
		ResourceXWireReject reject;
		uint8 wire[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
		uint16 size = 0;
		bool v11 = i > 0;

		ingress_master_session = 31;
		ingress_session_drift = false;
		ingress_session_gap = PCM_X_SESSION_AUTH_OK;
		auth_observation_hook = NULL;
		if (!publish_start(v11 ? 2 : 0, PCM_STATE_S, &f))
			return;
		publish_apply(&f);
		grant = publish_decode(f.state->grant_intent.payload, false);
		memset(&done, 0, sizeof(done));
		done.kind = RESOURCE_X_WIRE_INSTALL_SETTLEMENT;
		done.payload_bytes
			= v11 ? RESOURCE_X_SOURCE_COMPLETE_V11_BYTES : RESOURCE_X_COMPLETE_V5_BYTES;
		done.has_acquire_decision = true;
		done.common = grant.common;
		done.common.action_node = done.common.logical_assertion.requester_node;
		done.common.outcome = outcomes[i];
		done.common.sender_connection_generation = 71;
		done.body.acquire_completion.decision = grant.body.acquire_decision;
		done.body.acquire_completion.native_generation
			= grant.body.acquire_decision.episode.base_generation
			  + (outcomes[i] == RESOURCE_X_OUTCOME_OK ? 1 : 0);
		if (outcomes[i] != RESOURCE_X_OUTCOME_QUIET_NO_IMAGE) {
			done.body.acquire_completion.page_lsn = 201;
			done.body.acquire_completion.page_scn
				= scn_local(grant.body.acquire_decision.disk_watermark_scn) + 3;
			done.body.acquire_completion.page_crc32c = 99;
		}
		done.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
		env.msg_type = RESOURCE_X_MSG_SETTLEMENT_OR_RELEASE;
		env.source_node_id = done.common.logical_assertion.requester_node;
		env.dest_node_id = cluster_node_id;
		env.epoch = 17;
		env.payload_length = done.payload_bytes;
		UT_ASSERT(cluster_resource_x_wire_encode(env.msg_type, &done, wire, sizeof(wire), &size,
												 &reject));
		UT_ASSERT_EQ(size, env.payload_length);
		acquire_data_env = &env;
		ingress_data_carrier = &acquire_carrier;
		memset(&acquire_carrier, 0, sizeof(acquire_carrier));
		ingress_outer_hello_samples = acquire_deferrals = 0;
		auth_slot_valid = false;
		UT_ASSERT(gcs_block_try_resource_x_frame(&env, wire));
		UT_ASSERT_EQ(acquire_deferrals, 1);
		UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
		UT_ASSERT_EQ(f.state->deferred_settlement.present, 0);
		if (acquire_deferrals == 1) {
			auth_slot_valid = true;
			UT_ASSERT(gcs_block_try_resource_x_frame(&env, wire));
			UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
			UT_ASSERT_EQ(acquire_deferrals, 1);
			UT_ASSERT_EQ(f.state->deferred_settlement.present, v11 ? 4 : 2);
		}
		ingress_data_carrier = NULL;
		acquire_data_env = NULL;
		auth_slot_valid = true;
	}
}

/* One-shot IMAGE_ENVELOPE (kind=5) across both source!=master and
 * source==master topologies: transient GCS gap or PCM slot publication must
 * retain the original DATA carrier, replay with the original HELLO, complete
 * the join and wake waiters, remain idempotent on duplicate replay, and drop
 * on hard contradictions. */
UT_TEST(test_image_envelope_replay_uses_original_DATA_hello_both_topologies)
{
	/* leg 0: source!=master GCS slot torn -> replay APPLIED + wake + DUPLICATE
	 * leg 1: source!=master GCS master_hello not ready -> replay APPLIED + DUPLICATE
	 * leg 2: source!=master PCM heartbeat slot publication (REOBSERVE) -> replay APPLIED
	 * leg 3: source==master GCS slot torn -> replay APPLIED + DUPLICATE
	 * leg 4: source==master PCM heartbeat slot publication (REOBSERVE) -> replay APPLIED
	 * leg 5: contradiction: master session drift after retain -> STALE, no join
	 * leg 6: contradiction: freeze_generation drift after retain -> STALE, no join
	 * leg 7: contradiction: record_generation drift after retain -> STALE, no join
	 * leg 8: contradiction: connection_generation drift after retain -> STALE, no join
	 * leg 9: contradiction: source boot changed on PCM retry -> STALE, no join */
	for (int leg = 0; leg < 10; leg++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		ClusterICDataObservation carrier = { 0 };
		ClusterICEnvelope env;
		unsigned wakes, broadcasts;
		bool same_source_master = (leg == 3 || leg == 4);

		if (!ingress_begin(&f, 2)) {
			UT_ASSERT(false);
			return;
		}
		if (same_source_master) {
			ResourceXDecodedAcquireDecision *a = &f.decision.body.acquire_decision;
			ResourceXDecodedAcquireWitness *w = &f.image.body.acquire_image.source;
			memset(a->holders, 0, sizeof(a->holders));
			a->source_node = 0;
			a->holders_bitmap = UINT32_C(1) << 0;
			a->holders[0].boot_incarnation = 31;
			a->holders[0].grant_generation = 50;
			f.decision.common.semantic_crc32c = 0;
			UT_ASSERT(evidence_wire(&f.decision));
			f.image.common.action_node = 0;
			f.image.common.semantic_crc32c = 0;
			w->decision = *a;
			w->original_ack.action_node = 0;
			test_put_u32_be(w->original_proof.source_fence, 0);
			test_put_u64_be(w->original_proof.source_fence + 4, 31);
			memcpy(f.image.body.acquire_image.original_image.source_fence,
				   w->original_proof.source_fence, sizeof(w->original_proof.source_fence));
			{
				ResourceXDecodedFrame original = { 0 };
				uint8 bytes[RESOURCE_X_ACQUIRE_IMAGE_V4_BYTES];
				uint16 len = 0;
				ResourceXWireReject reject;
				original.kind = RESOURCE_X_WIRE_IMAGE_ENVELOPE;
				original.common = f.image.body.acquire_image.original_common;
				original.common.target_mode = PCM_STATE_X;
				original.body.image_envelope = f.image.body.acquire_image.original_image;
				UT_ASSERT(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &original,
														 bytes, sizeof(bytes), &len, &reject));
				bytes[73] = PCM_STATE_S;
				test_reseal(bytes, len);
				w->original_proof.source_proof_crc32c = ship_get_u32(bytes + 4);
			}
			UT_ASSERT(evidence_wire(&f.image));
		}
		env = ingress_envelope(&f.image);
		ingress_data_carrier = &carrier;
		ingress_outer_hello_samples = ingress_deferrals = 0;
		ingress_requester_calls = 0;
		memset(&gcs_resource_x_data_retain_stats, 0, sizeof(gcs_resource_x_data_retain_stats));
		wakes = source_drain_latch_wakes;
		auth_slot_reads = 0;
		if (leg == 1)
			ready_peer_ok = false;
		else if (leg == 2 || leg == 4 || leg == 9)
			auth_observation_hook = ingress_torn_boot_observation;
		else
			ingress_session_gap = PCM_X_SESSION_AUTH_SLOT_TORN;
		UT_ASSERT(ingress_deliver_as(&f.image, env));
		ingress_session_gap = PCM_X_SESSION_AUTH_OK;
		ready_peer_ok = true;
		auth_observation_hook = ingress_boot_observation;
		UT_ASSERT_EQ(ingress_deferrals, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.retained, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 0);
		UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
		UT_ASSERT_EQ(carrier.connection_generation, 61);
		UT_ASSERT_EQ(carrier.record_generation, 77);
		if (leg != 1)
			UT_ASSERT(source_drain_latch_wakes > wakes);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
		if (ingress_deferrals == 1) {
			if (leg == 5)
				ingress_session_drift = true;
			if (leg == 6)
				carrier.freeze_generation++;
			if (leg == 7)
				carrier.record_generation--;
			if (leg == 8)
				fake_rx_capability_generation = bootstrap_ingress_generation = 62;
			if (leg == 9) {
				auth_observation_hook = NULL;
				auth_peer_boot = 999;
			}
			broadcasts = fake_cv_broadcast_count;
			UT_ASSERT(ingress_deliver_as(&f.image, env));
			UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
			UT_ASSERT_EQ(ingress_deferrals, 1);
			if (leg < 5) {
				UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
				UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.replayed_applied, 1);
				UT_ASSERT(fake_cv_broadcast_count > broadcasts);
				UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
				UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_ACQUIRE);
				UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_HAS_IMAGE);
				UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
				UT_ASSERT_EQ(out.image_source_node, same_source_master ? 0 : 2);
				/* Duplicate replay is idempotent and does not defer again. */
				UT_ASSERT(ingress_deliver_as(&f.image, env));
				UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_DUPLICATE);
				UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.replayed_duplicate, 1);
				UT_ASSERT_EQ(ingress_deferrals, 1);
			} else {
				UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
				UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 1);
			}
		}
		ingress_data_carrier = NULL;
	}
}

UT_TEST(test_authority_grant_and_blocked_to_n_replay_use_original_DATA_hello)
{
	/* mode 0: AUTHORITY_GRANT (kind=6) GCS gap -> replay -> DUPLICATE
	 * mode 1: AUTHORITY_GRANT (kind=6) PCM slot torn -> replay -> DUPLICATE
	 * mode 2: BLOCKED_TO_N (kind=3, requester_role) GCS gap -> replay -> DUPLICATE
	 * mode 3: BLOCKED_TO_N (kind=3, requester_role) PCM slot torn -> replay -> DUPLICATE
	 * mode 4: AUTHORITY_GRANT contradiction (epoch drift) -> dropped without join */
	for (int mode = 0; mode < 5; mode++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		ClusterICDataObservation carrier = { 0 };
		ClusterICEnvelope env;
		const ResourceXDecodedFrame *target;
		unsigned broadcasts;
		bool is_witness = (mode == 2 || mode == 3);

		if (!ingress_begin(&f, is_witness ? 4 : 0)) {
			UT_ASSERT(false);
			return;
		}
		target = is_witness ? &f.witness : &f.decision;
		env = ingress_envelope(target);
		ingress_data_carrier = &carrier;
		ingress_outer_hello_samples = ingress_deferrals = 0;
		memset(&gcs_resource_x_data_retain_stats, 0, sizeof(gcs_resource_x_data_retain_stats));
		auth_slot_reads = 0;
		if (mode == 4) {
			env.epoch = 18;
			UT_ASSERT(ingress_deliver_as(target, env));
			UT_ASSERT_EQ(ingress_deferrals, 0);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 1);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
			ingress_data_carrier = NULL;
			continue;
		}
		if (mode == 1 || mode == 3)
			auth_observation_hook = ingress_torn_boot_observation;
		else
			ingress_session_gap = PCM_X_SESSION_AUTH_SLOT_TORN;
		UT_ASSERT(ingress_deliver_as(target, env));
		ingress_session_gap = PCM_X_SESSION_AUTH_OK;
		auth_observation_hook = ingress_boot_observation;
		UT_ASSERT_EQ(ingress_deferrals, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.retained, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 0);
		UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
		UT_ASSERT_EQ(carrier.connection_generation, 61);
		UT_ASSERT_EQ(carrier.record_generation, 77);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
		if (ingress_deferrals == 1) {
			broadcasts = fake_cv_broadcast_count;
			UT_ASSERT(ingress_deliver_as(target, env));
			UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
			UT_ASSERT_EQ(ingress_deferrals, 1);
			UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT(fake_cv_broadcast_count > broadcasts);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_ACQUIRE);
			if (!is_witness)
				UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
			UT_ASSERT(ingress_deliver_as(target, env));
			UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_DUPLICATE);
			UT_ASSERT_EQ(ingress_deferrals, 1);
		}
		ingress_data_carrier = NULL;
	}
}

UT_TEST(test_ingress_disk_grant_retains_decision_without_native_c)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 0))
		return;
	ingress_deliver(&f.decision);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
	UT_ASSERT(
		!(out.flags & (RESOURCE_X_REQUESTER_JOIN_READY | RESOURCE_X_REQUESTER_JOIN_TERMINAL)));
	UT_ASSERT_EQ(out.t_install_us, 0);
}

UT_TEST(test_ingress_remote_image_is_collected_without_a_second_master_frame)
{
	for (int profile = 2; profile <= 5; profile++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		if (!ingress_begin(&f, profile))
			continue;
		ingress_deliver(&f.image);
		UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_HAS_IMAGE);
		UT_ASSERT_EQ((out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE) != 0, profile != 4);
	}
}

UT_TEST(test_ingress_non_source_witness_is_a_requester_receipt_not_a_master_ack)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_master_calls, 0);
	UT_ASSERT_EQ(ingress_requester_calls, 1);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(!(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE));
}

UT_TEST(test_ingress_each_arrival_order_keeps_all_original_obligations)
{
	const int orders[6][3]
		= { { 0, 1, 2 }, { 0, 2, 1 }, { 1, 0, 2 }, { 1, 2, 0 }, { 2, 0, 1 }, { 2, 1, 0 } };
	for (int n = 0; n < 6; n++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		const ResourceXDecodedFrame *frames[3];
		if (!ingress_begin(&f, 4))
			continue;
		frames[0] = &f.decision;
		frames[1] = &f.image;
		frames[2] = &f.witness;
		for (int k = 0; k < 3; k++)
			ingress_deliver(frames[orders[n][k]]);
		UT_ASSERT_EQ(ingress_last_requester,
					 orders[n][2] == 0 ? RESOURCE_X_APPLY_DUPLICATE : RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
		UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
		UT_ASSERT_EQ(ingress_master_calls, 0);
		UT_ASSERT_EQ(out.t_install_us, 0);
	}
}

UT_TEST(test_ingress_receiver_local_connection_is_not_a_sender_number)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	f.image.body.acquire_image.source.decision.master_ingress_generation = 151;
	f.image.body.acquire_image.source.decision.requester_ingress_generation = 161;
	f.witness.body.acquire_witness.decision = f.image.body.acquire_image.source.decision;
	UT_ASSERT(evidence_wire(&f.image));
	UT_ASSERT(evidence_wire(&f.witness));
	ingress_deliver(&f.image);
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
}

UT_TEST(test_ingress_duplicate_does_not_publish_native_completion)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot before, after;
	if (!ingress_begin(&f, 4))
		return;
	ingress_deliver(&f.image);
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_snapshot(&f, &before), RESOURCE_X_APPLY_BAD_STATE);
	fake_pcm_clock_us++;
	ingress_deliver(&f.image);
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_DUPLICATE);
	UT_ASSERT_EQ(ingress_snapshot(&f, &after), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
}

UT_TEST(test_ingress_changed_canonical_a_cannot_replace_receipt)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot before, after;
	if (!ingress_begin(&f, 4))
		return;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_snapshot(&f, &before), RESOURCE_X_APPLY_BAD_STATE);
	f.witness.body.acquire_witness.decision.master_ingress_generation++;
	UT_ASSERT(evidence_wire(&f.witness));
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(ingress_snapshot(&f, &after), RESOURCE_X_APPLY_BAD_STATE);
	UT_ASSERT(memcmp(&before, &after, sizeof(before)) == 0);
}

UT_TEST(test_ingress_bad_target_epoch_or_peer_cannot_anchor_a)
{
	for (int n = 0; n < 4; n++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		ClusterICEnvelope env;
		if (!ingress_begin(&f, 4))
			continue;
		env = ingress_envelope(&f.witness);
		if (n == 0)
			env.dest_node_id = 2;
		if (n == 1)
			env.epoch++;
		if (n == 2)
			env.source_node_id = 2;
		if (n == 3)
			fake_rx_capability_generation = 0;
		UT_ASSERT(ingress_deliver_as(&f.witness, env));
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	}
}

UT_TEST(test_ingress_closed_target_admission_preserves_original_request)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	master_durable_admission = false;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	master_durable_admission = true;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
}

UT_TEST(test_ingress_master_session_drift_does_not_use_legacy_cleanup)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	ingress_session_drift = true;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(ingress_cleanup_calls, 0);
}

UT_TEST(test_ingress_local_master_connection_drift_cannot_borrow_a)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	ready_connection_generation = 62;
	bootstrap_ingress_generation = 0;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(ingress_cleanup_calls, 0);
}

UT_TEST(test_ingress_source_connection_change_during_boot_sample_preserves_e)
{
	EvidenceFixture f;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 4))
		return;
	auth_slot_reads = 0;
	auth_observation_hook = ingress_connection_changes_during_observation;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_STALE);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	/* Only a fresh authenticated copy may contribute; no new REQUEST. */
	auth_observation_hook = ingress_boot_observation;
	fake_rx_capability_generation = 61;
	ingress_deliver(&f.witness);
	UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
}

UT_TEST(test_ingress_original_native_identity_and_r4_do_not_drift_with_the_carrier)
{
	for (int n = 0; n < 2; n++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		if (!ingress_begin(&f, 4))
			continue;
		if (n == 0)
			f.witness.body.acquire_witness.decision.episode.r4_generation++;
		else
			f.witness.body.acquire_witness.decision.episode.reservation_token++;
		UT_ASSERT(evidence_wire(&f.witness));
		ingress_deliver(&f.witness);
		UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_STALE);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	}
}

UT_TEST(test_ingress_source_ack_without_image_is_not_requester_i)
{
	EvidenceFixture f;
	ResourceXDecodedFrame ack;
	ResourceXRequesterJoinSnapshot out;
	if (!ingress_begin(&f, 5))
		return;
	ack.kind = RESOURCE_X_WIRE_BLOCKED_TO_N;
	ack.has_acquire_decision = true;
	ack.common = f.image.common;
	ack.body.acquire_witness = f.image.body.acquire_image.source;
	UT_ASSERT(evidence_wire(&ack));
	ingress_deliver(&ack);
	UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
	UT_ASSERT_EQ(ingress_master_calls, 0);
	UT_ASSERT_EQ(ingress_requester_calls, 0);
}

UT_TEST(test_ingress_master_ack_keeps_its_original_independent_owner)
{
	PublishFixture f;
	ResourceXDecodedFrame ack;
	if (!publish_start(2, PCM_STATE_X, &f))
		return;
	publish_apply(&f);
	ack = publish_decode(f.state->grant_intent.payload, false);
	ack.kind = RESOURCE_X_WIRE_BLOCKED_TO_N;
	ack.common.action_node = 2;
	ack.common.outcome = RESOURCE_X_OUTCOME_OK;
	ack.body.acquire_witness.decision = f.plan.decision;
	ack.body.acquire_witness.original_ack = ack.common;
	ack.body.acquire_witness.original_ack.authority_generation
		= ack.common.base_authority_generation;
	ack.body.acquire_witness.original_ack.observed_mode = PCM_STATE_S;
	ack.body.acquire_witness.original_ack.target_mode = PCM_STATE_N;
	UT_ASSERT(evidence_wire(&ack));
	ingress_master_calls = ingress_requester_calls = 0;
	ingress_deliver(&ack);
	UT_ASSERT_EQ(ingress_master_calls, 1);
	UT_ASSERT_EQ(ingress_requester_calls, 0);
	UT_ASSERT_EQ(ingress_last_master, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(f.state->requests[1].blocked_holders_bitmap, UINT32_C(1) << 2);
	UT_ASSERT_EQ(f.state->requests[1].final_authority_generation, 0);
}

UT_TEST(test_ingress_coincident_roles_do_not_silently_discard_either_consumer)
{
	EvidenceFixture f;
	ResourceXDecodedFrame ack;
	if (!ingress_begin(&f, 4))
		return;
	ack = f.witness;
	ack.common.logical_assertion.requester_node = 0;
	ack.body.acquire_witness.original_ack.logical_assertion.requester_node = 0;
	ack.body.acquire_witness.decision.episode.requester_incarnation = 31;
	UT_ASSERT(evidence_wire(&ack));
	cluster_node_id = fake_gcs_master_node = 0;
	ut_master_session = 31;
	ingress_deliver(&ack);
	UT_ASSERT_EQ(ingress_master_calls, 1);
	UT_ASSERT_EQ(ingress_requester_calls, 1);
	/* Neither original owner has this E: routing may not manufacture it. */
	UT_ASSERT(ingress_last_master != RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(ingress_last_requester != RESOURCE_X_APPLY_APPLIED);
}

UT_TEST(test_ingress_malformed_complete_candidate_never_falls_back)
{
	EvidenceFixture f;
	ClusterICEnvelope env;
	uint8 bytes[RESOURCE_X_WITNESS_V4_BYTES];
	uint16 len;
	ResourceXWireReject reject;
	if (!ingress_begin(&f, 4))
		return;
	env = ingress_envelope(&f.witness);
	UT_ASSERT(cluster_resource_x_wire_encode(env.msg_type, &f.witness, bytes, sizeof(bytes), &len,
											 &reject));
	bytes[4] ^= 1;
	UT_ASSERT(gcs_block_try_resource_x_frame(&env, bytes));
	UT_ASSERT(gcs_block_try_resource_x_frame(&env, NULL));
	UT_ASSERT_EQ(ingress_master_calls + ingress_requester_calls, 0);
}

UT_TEST(test_ingress_actual_compatible_source_ack_preserves_s_without_claiming_pi)
{
	PublishFixture f;
	ResourceXDecodedFrame block, ack, bad;
	ClusterPcmOwnSnapshot prepared = { 0 }, finished;
	PGAlignedBlock page = { 0 };
	ClusterPcmResourceXMasterState *before;
	if (!publish_start(2, PCM_STATE_S, &f))
		return;
	publish_apply(&f);
	block = publish_decode(f.state->block_intents[0].payload, true);
	prepared.tag = block.common.logical_assertion.resource;
	prepared.generation = 901;
	prepared.reservation_token = 77;
	prepared.flags = PCM_OWN_FLAG_REVOKING;
	prepared.pcm_state = PCM_STATE_S;
	prepared.buffer_type = BUF_TYPE_SCUR;
	prepared.semantic_buf_state = BM_VALID;
	finished = prepared;
	finished.flags = 0;
	((PageHeader)page.data)->pd_lower = SizeOfPageHeaderData;
	((PageHeader)page.data)->pd_upper = BLCKSZ;
	((PageHeader)page.data)->pd_special = BLCKSZ;
	((PageHeader)page.data)->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_prepare_exact(
					 &block, 0, 7, &prepared, page.data, NULL, 83, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(&block, 0, 7, &prepared,
																			&finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_holder_status_exact(&block.common.logical_assertion, &ack),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ack.body.acquire_witness.original_ack.flags, 0);
	UT_ASSERT_EQ(ack.body.acquire_witness.original_proof.source_carrier_generation, 901);
	before = malloc(sizeof(*before));
	UT_ASSERT(before != NULL);
	if (!before)
		return;
	memcpy(before, f.state, sizeof(*before));
	bad = ack;
	bad.body.acquire_witness.original_ack.flags = RESOURCE_X_COMMON_FLAG_PI_ESTABLISHED;
	UT_ASSERT(evidence_wire(&bad));
	ingress_master_calls = ingress_requester_calls = 0;
	ready_ring_full = true; /* Keep the existing transport responsibility. */
	ingress_deliver(&bad);
	UT_ASSERT_EQ(ingress_last_master, RESOURCE_X_APPLY_INVALID);
	UT_ASSERT(memcmp(before, f.state, sizeof(*before)) == 0);
	ingress_deliver(&ack);
	UT_ASSERT_EQ(ingress_last_master, RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(ingress_requester_calls, 0);
	UT_ASSERT_EQ(f.state->acquire_ack_connections[0], 61);
	UT_ASSERT_EQ(f.state->requests[1].source_carrier_generation, 901);
	UT_ASSERT_EQ(f.state->requests[1].final_authority_generation, 0);
	UT_ASSERT_EQ(f.state->holder_status.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	UT_ASSERT_EQ(f.state->holder_image.valid, RESOURCE_X_HOLDER_PAIR_PUBLISHED);
	free(before);
	ready_ring_full = false;
}

/* Pre-gate peer observation gap (source_peer == BAD_STATE) skips the first
 * gate snapshot in requester_join_ingress. Under post-cutover steady state
 * (freeze_generation >= 1), defer_requester_join must not mistake the
 * unsampled zero-initialized gate (phase 0 == RESOURCE_X_GATE_OPEN) for a
 * freeze_generation drift and drop the one-shot frame as STALE. */
UT_TEST(test_image_envelope_pre_gate_peer_gap_retains_with_nonzero_freeze_generation)
{
	/* leg 0: source!=master IMAGE_ENVELOPE, single AUTHORITY_UNAVAILABLE before
	 *        first gate sample; defer recheck sees MATCH -> retain + immediate
	 *        wake + replay APPLIED + CV broadcast + DUPLICATE
	 * leg 1: source!=master IMAGE_ENVELOPE, AUTHORITY_UNAVAILABLE spans both
	 *        requester_join_ingress and defer recheck -> retain with carrier
	 *        freeze_generation == 3, then replay APPLIED once cleared
	 * leg 2: source!=master IMAGE_ENVELOPE, TABLE_TORN spans both samples ->
	 *        retain + immediate wake, then replay APPLIED once cleared
	 * leg 3: source==master AUTHORITY_GRANT, single AUTHORITY_UNAVAILABLE before
	 *        first gate sample -> retain + immediate wake + replay APPLIED */
	for (int leg = 0; leg < 4; leg++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		ClusterICDataObservation carrier = { 0 };
		ClusterICEnvelope env;
		const ResourceXDecodedFrame *target;
		unsigned wakes, broadcasts;

		if (!ingress_begin(&f, leg == 3 ? 0 : 2)) {
			UT_ASSERT(false);
			return;
		}
		ingress_gate_freeze_generation = 3;
		target = leg == 3 ? &f.decision : &f.image;
		env = ingress_envelope(target);
		ingress_data_carrier = &carrier;
		ingress_outer_hello_samples = ingress_deferrals = 0;
		ingress_requester_calls = 0;
		ingress_gate_snapshot_calls = 0;
		memset(&gcs_resource_x_data_retain_stats, 0, sizeof(gcs_resource_x_data_retain_stats));
		wakes = source_drain_latch_wakes;
		ingress_peer_open_override
			= leg == 2 ? CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_TABLE_TORN
					   : CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE;
		ingress_peer_open_override_count = (leg == 1 || leg == 2) ? 2 : 1;

		UT_ASSERT(ingress_deliver_as(target, env));
		/* First gate sample was skipped; only defer_requester_join sampled gate. */
		UT_ASSERT_EQ(ingress_gate_snapshot_calls, 1);
		UT_ASSERT_EQ(ingress_deferrals, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.retained, 1);
		UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 0);
		UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
		UT_ASSERT_EQ(carrier.connection_generation, 61);
		UT_ASSERT_EQ(carrier.record_generation, 77);
		UT_ASSERT_EQ(carrier.freeze_generation, 3);
		if (leg != 1)
			UT_ASSERT(source_drain_latch_wakes > wakes);
		UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);

		if (ingress_deferrals == 1) {
			broadcasts = fake_cv_broadcast_count;
			UT_ASSERT(ingress_deliver_as(target, env));
			UT_ASSERT_EQ(ingress_outer_hello_samples, 1);
			UT_ASSERT_EQ(ingress_deferrals, 1);
			UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.replayed_applied, 1);
			UT_ASSERT(fake_cv_broadcast_count > broadcasts);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_BAD_STATE);
			UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_ACQUIRE);
			UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_EVIDENCE_COMPLETE);
			if (leg != 3) {
				UT_ASSERT(out.flags & RESOURCE_X_REQUESTER_JOIN_HAS_IMAGE);
				UT_ASSERT_EQ(out.image_source_node, 2);
			}
			UT_ASSERT(ingress_deliver_as(target, env));
			UT_ASSERT_EQ(ingress_last_requester, RESOURCE_X_APPLY_DUPLICATE);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.replayed_duplicate, 1);
			UT_ASSERT_EQ(ingress_deferrals, 1);
		}
		ingress_data_carrier = NULL;
	}
}

/* Genuine freeze_generation, gate phase, formation, session, or peer
 * contradictions must still be rejected as STALE without deferring or joining. */
UT_TEST(test_defer_requester_join_keeps_real_freeze_and_identity_contradictions_stale)
{
	/* neg 0: first gate WAS sampled (freeze=3), then freeze advances to 4
	 *        before defer_requester_join re-samples -> STALE drop
	 * neg 1: already retained carrier (freeze=3) replays through a pre-gate
	 *        peer BAD_STATE after freeze advances to 4 -> carrier fence STALE drop
	 * neg 2: pre-gate peer BAD_STATE enters defer while gate is FROZEN -> STALE
	 * neg 3: pre-gate peer BAD_STATE enters defer after formation drift -> STALE
	 * neg 4: pre-gate peer BAD_STATE enters defer after master session drift -> STALE
	 * neg 5: pre-gate peer BAD_STATE enters defer and recheck sees CAPABILITY_DRIFT -> STALE */
	for (int neg = 0; neg < 6; neg++) {
		EvidenceFixture f;
		ResourceXRequesterJoinSnapshot out;
		ClusterICDataObservation carrier = { 0 };
		ClusterICEnvelope env;

		if (!ingress_begin(&f, 2)) {
			UT_ASSERT(false);
			return;
		}
		ingress_gate_freeze_generation = 3;
		env = ingress_envelope(&f.image);
		ingress_data_carrier = &carrier;
		ingress_outer_hello_samples = ingress_deferrals = 0;
		ingress_gate_snapshot_calls = 0;
		memset(&gcs_resource_x_data_retain_stats, 0, sizeof(gcs_resource_x_data_retain_stats));

		if (neg == 0) {
			/* First gate sample sees freeze=3; session gap triggers defer;
			 * second sample inside defer sees freeze=4 -> must reject STALE. */
			ingress_session_gap = PCM_X_SESSION_AUTH_SLOT_TORN;
			ingress_gate_freeze_bump_on_sample = 2;
			UT_ASSERT(ingress_deliver_as(&f.image, env));
			UT_ASSERT_EQ(ingress_gate_snapshot_calls, 2);
			UT_ASSERT_EQ(ingress_deferrals, 0);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.retained, 0);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 1);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
		} else if (neg == 1) {
			/* Retain cleanly at freeze=3, then bump freeze to 4 and replay
			 * with a pre-gate peer gap: carrier->freeze_generation must reject. */
			ingress_peer_open_override
				= CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE;
			ingress_peer_open_override_count = 1;
			UT_ASSERT(ingress_deliver_as(&f.image, env));
			UT_ASSERT_EQ(ingress_deferrals, 1);
			UT_ASSERT_EQ(carrier.freeze_generation, 3);
			ingress_gate_freeze_generation = 4;
			ingress_peer_open_override
				= CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE;
			ingress_peer_open_override_count = 1;
			UT_ASSERT(ingress_deliver_as(&f.image, env));
			UT_ASSERT_EQ(ingress_deferrals, 1);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 1);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
		} else {
			ingress_peer_open_override
				= CLUSTER_SEMANTIC_RESOURCE_X_PEER_OPEN_AUTHORITY_UNAVAILABLE;
			ingress_peer_open_override_count = 1;
			if (neg == 2)
				ingress_gate_freeze_phase_on_sample = 1;
			else if (neg == 3)
				ingress_gate_formation_bump_on_sample = 1;
			else if (neg == 4)
				ingress_session_drift = true;
			else if (neg == 5)
				bootstrap_ingress_generation = 62;
			UT_ASSERT(ingress_deliver_as(&f.image, env));
			UT_ASSERT_EQ(ingress_deferrals, 0);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.retained, 0);
			UT_ASSERT_EQ(gcs_resource_x_data_retain_stats.dropped_contradiction, 1);
			UT_ASSERT_EQ(ingress_snapshot(&f, &out), RESOURCE_X_APPLY_NOT_FOUND);
		}
		ingress_data_carrier = NULL;
	}
}

int
main(void)
{
	UT_PLAN(26);
	UT_RUN(test_ingress_classifier_recognizes_all_complete_carriers);
	UT_RUN(test_routed_master_ACK_keeps_original_receiver_hello);
	UT_RUN(test_type14_replay_uses_original_DATA_hello);
	UT_RUN(test_master_done_replay_uses_original_DATA_hello);
	UT_RUN(test_image_envelope_replay_uses_original_DATA_hello_both_topologies);
	UT_RUN(test_authority_grant_and_blocked_to_n_replay_use_original_DATA_hello);
	UT_RUN(test_ingress_disk_grant_retains_decision_without_native_c);
	UT_RUN(test_ingress_remote_image_is_collected_without_a_second_master_frame);
	UT_RUN(test_ingress_non_source_witness_is_a_requester_receipt_not_a_master_ack);
	UT_RUN(test_ingress_each_arrival_order_keeps_all_original_obligations);
	UT_RUN(test_ingress_receiver_local_connection_is_not_a_sender_number);
	UT_RUN(test_ingress_duplicate_does_not_publish_native_completion);
	UT_RUN(test_ingress_changed_canonical_a_cannot_replace_receipt);
	UT_RUN(test_ingress_bad_target_epoch_or_peer_cannot_anchor_a);
	UT_RUN(test_ingress_closed_target_admission_preserves_original_request);
	UT_RUN(test_ingress_master_session_drift_does_not_use_legacy_cleanup);
	UT_RUN(test_ingress_local_master_connection_drift_cannot_borrow_a);
	UT_RUN(test_ingress_source_connection_change_during_boot_sample_preserves_e);
	UT_RUN(test_ingress_original_native_identity_and_r4_do_not_drift_with_the_carrier);
	UT_RUN(test_ingress_source_ack_without_image_is_not_requester_i);
	UT_RUN(test_ingress_master_ack_keeps_its_original_independent_owner);
	UT_RUN(test_ingress_coincident_roles_do_not_silently_discard_either_consumer);
	UT_RUN(test_ingress_malformed_complete_candidate_never_falls_back);
	UT_RUN(test_ingress_actual_compatible_source_ack_preserves_s_without_claiming_pi);
	UT_RUN(test_image_envelope_pre_gate_peer_gap_retains_with_nonzero_freeze_generation);
	UT_RUN(test_defer_requester_join_keeps_real_freeze_and_identity_contradictions_stale);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

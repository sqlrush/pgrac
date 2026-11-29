/* Exercise the original GCS exact-operation continuation and reply codec.
 * The route fixture controls TT/current/transport leaves; this is not a
 * retained-origin storage or native receipt-admission test. */
int route_fixture_main(int, char **);
#define main route_fixture_main
#define MX_ORIGIN_ENVELOPE_EXTERNAL_BINDER 1
#define cluster_multixact_current_member_proof_bind_ctrc route_fixture_bind_ctrc
#define cluster_multixact_current_operation_member_proof_bind_ctrc route_fixture_operation_bind_ctrc
#define cluster_ctrc_origin_touch_exact route_fixture_origin_touch_exact
#define cluster_multixact_current_resolve_origin_member_proof route_fixture_resolve_origin
#include "test_cluster_r4_route_policy.c"
#undef main
#undef cluster_multixact_current_member_proof_bind_ctrc
#undef cluster_multixact_current_operation_member_proof_bind_ctrc
#undef cluster_ctrc_origin_touch_exact
#undef cluster_multixact_current_resolve_origin_member_proof
bool cluster_multixact_current_resolve_origin_member_proof(TransactionId, uint8, uint16,
	uint16, uint32, bool, const ClusterTTStatusKey *, const ClusterTTStatusResult *,
	ClusterCurrentMxExactLookupFn, void *, ClusterCurrentMemberProof *);
bool cluster_multixact_current_member_proof_bind_ctrc(ClusterCurrentMemberProof *,
	const ClusterCtrcTxnKeyV1 *);
bool cluster_multixact_current_operation_member_proof_bind_ctrc(
	ClusterCurrentMemberOperationProof *, const ClusterCtrcTxnKeyV1 *);
ClusterCtrcTouchResult cluster_ctrc_origin_touch_exact(const ClusterCtrcTxnKeyV1 *,
	const ClusterCtrcParticipantIdentity *, ClusterCtrcProofClass, uint32 *);
#include "test_cluster_mx_origin_binding.inc"


/* Retained-origin storage is a controlled leaf, independent of the request's
 * top FullXid. Binding and full-envelope validation above are product bodies. */
static ClusterCtrcTxnKeyV1 retained_key;
static ClusterCtrcParticipantIdentity retained_receiver;
static FullTransactionId retained_full;
static unsigned capture_calls;
static int capture_fault;

/* The old route leaf supplies status only. The real binder also consumes the
 * sampled canonical key, as the original resolver does in production. */
bool
cluster_multixact_current_resolve_origin_member_proof(TransactionId xid, uint8 status,
	uint16 ordinal, uint16 origin, uint32 epoch, bool self, const ClusterTTStatusKey *key,
	const ClusterTTStatusResult *result, ClusterCurrentMxExactLookupFn lookup, void *arg,
	ClusterCurrentMemberProof *proof)
{
	if (!route_fixture_resolve_origin(xid, status, ordinal, origin, epoch, self,
			key, result, lookup, arg, proof))
		return false;
	proof->key = (ClusterCurrentMemberProofKey){ .origin_node_id = key->origin_node_id,
		.undo_segment_id = key->undo_segment_id, .tt_slot_id = key->tt_slot_id,
		.cluster_epoch = key->cluster_epoch, .local_xid = key->local_xid };
	return true;
}


ClusterCtrcTouchResult
cluster_ctrc_origin_touch_exact(const ClusterCtrcTxnKeyV1 *key,
	const ClusterCtrcParticipantIdentity *receiver, ClusterCtrcProofClass proof_class,
	uint32 *grant)
{
	ClusterCtrcTouchResult result = route_fixture_origin_touch_exact(key, receiver,
		proof_class, grant);
	if (result == CLUSTER_CTRC_TOUCH_RECORDED) {
		retained_key = *key;
		retained_receiver = *receiver;
	}
	return result;
}

bool
cluster_ctrc_origin_fullxid_capture_v2(const ClusterCtrcTxnKeyV1 *key,
	const ClusterCtrcParticipantIdentity *receiver, uint32 grant,
	uint8 bytes[CLUSTER_CTRC_ORIGIN_FULLXID_V2_BYTES])
{
	capture_calls++;
	/* Independent B retains its original sampling path. A must be released. */
	if (mx_exact_b_freezes == 0)
		UT_ASSERT_EQ(mx_origin_guard_held, 0);
	memset(bytes, 0, CLUSTER_CTRC_ORIGIN_FULLXID_V2_BYTES);
	if (capture_fault == 1 || grant != 71
		|| memcmp(key, &retained_key, sizeof(*key)) != 0
		|| memcmp(receiver, &retained_receiver, sizeof(*receiver)) != 0)
		return false;
	ctrc_put_u16_le(bytes, CLUSTER_CTRC_ORIGIN_FULLXID_V2_VERSION);
	ctrc_put_u16_le(bytes + 2, CLUSTER_CTRC_ORIGIN_FULLXID_V2_BYTES);
	ctrc_put_u32_le(bytes + 4, grant);
	ctrc_put_u64_le(bytes + 8, U64FromFullTransactionId(retained_full));
	UT_ASSERT(ctrc_txn_key_encode(key, bytes + 16));
	ctrc_put_u16_le(bytes + 112, receiver->node_id);
	ctrc_put_u32_le(bytes + 116, receiver->capability_record_generation);
	ctrc_put_u64_le(bytes + 120, receiver->boot_incarnation);
	ctrc_put_u64_le(bytes + 128, receiver->formation_epoch);
	ctrc_put_u64_le(bytes + 136, receiver->admission_record_generation);
	if (capture_fault == 2)
		bytes[16 + 56] ^= 1; /* A different retained ROOT. */
	if (capture_fault == 3)
		bytes[116] ^= 1; /* Different receiver incarnation. */
	if (capture_fault == 4)
		bytes[4] ^= 1; /* Different grant. */
	return true;
}

static void
exact_origin_envelope_case(bool updater, ClusterTTStatus status, uint8 effect,
	int fault, bool release_failed, bool revoke_grant)
{
	ClusterCurrentMxOperationForwardV6 request;
	ClusterCurrentMxOperationAsk ask;
	ClusterCurrentMemberOperationProof proofs[7] = {0};
	ClusterCurrentUpdaterProof updater_proof;
	ClusterMxResolveResult result;
	ClusterICEnvelope env;
	uint16 count = 0;
	uint32 capability = 0;
	int saved = cluster_node_id;
	bool decoded;

	cluster_node_id = UT_MASTER_NODE;
	mx_exact_request(&request, &env, updater);
	retained_full = FullTransactionIdFromEpochAndXid(fault == 5 ? 3 : 2, 500);
	capture_calls = 0;
	capture_fault = fault;
	mx_origin_release_failed = release_failed;
	if (revoke_grant)
		mx_exact_fault = 8;
	mx_origin_sample_status = status;
	mx_origin_physical_active = status == CLUSTER_TT_STATUS_IN_PROGRESS;
	mx_exact_final_effect = effect;
	UT_ASSERT(cluster_multixact_operation_wire_get_ask(&request, 0, &ask));
	UT_ASSERT(cluster_gcs_block_test_current_mx_forward128(&env, &request));
	mx_exact_drain();
	decoded = cluster_multixact_operation_wire_validate_reply(route_seam.raw_send_page,
		BLCKSZ, UT_MASTER_NODE, UT_FORMATION_EPOCH, &request, &result,
		proofs, lengthof(proofs), &count, &updater_proof, &capability);
	UT_ASSERT(decoded);
	if (decoded) {
		bool refused = fault != 0 || release_failed || revoke_grant;
		UT_ASSERT_EQ(result == CMX_RESOLVE_OK, !refused);
		UT_ASSERT_EQ(count, refused ? 0 : 1);
		if (refused) {
			static const uint8 empty[CLUSTER_CTRC_ORIGIN_FULLXID_V2_BYTES];
			for (unsigned n = 0; n < lengthof(proofs); n++) {
				UT_ASSERT_EQ(ClusterCurrentMemberProofGetCtrcGrant(&proofs[n].base), 0);
				UT_ASSERT_EQ(memcmp(proofs[n].base.origin_fullxid_v2,
					empty, sizeof(empty)), 0);
			}
		}
		if (count == 1) {
			const uint8 *bytes = proofs[0].base.origin_fullxid_v2;
			static const uint8 empty[CLUSTER_CTRC_ORIGIN_FULLXID_V2_BYTES];

			UT_ASSERT_EQ(proofs[0].flags, CLUSTER_CURRENT_OPERATION_PROOF_EXACT);
			UT_ASSERT_EQ(proofs[0].effect_state, effect);
			UT_ASSERT_EQ(U64FromFullTransactionId(proofs[0].top_fxid),
				U64FromFullTransactionId(ask.operation.top_fxid));
			if (status == CLUSTER_TT_STATUS_IN_PROGRESS
				&& effect == CLUSTER_SAVEPOINT_EFFECT_LIVE) {
				/* A grant without the original envelope is not a usable result. */
				UT_ASSERT_EQ(proofs[0].base.state, CCM_ACTIVE);
				UT_ASSERT_EQ(ClusterCurrentMemberProofGetCtrcGrant(&proofs[0].base), 71);
				UT_ASSERT(memcmp(bytes, empty, sizeof(empty)) != 0);
				UT_ASSERT_EQ(ClusterR4WireReadU16(bytes),
					CLUSTER_CTRC_ORIGIN_FULLXID_V2_VERSION);
				UT_ASSERT_EQ(ClusterR4WireReadU16(bytes + 2), sizeof(empty));
				UT_ASSERT_EQ(ClusterR4WireReadU32(bytes + 4), 71);
				UT_ASSERT_EQ(ClusterR4WireReadU64(bytes + 8),
					U64FromFullTransactionId(ask.operation.top_fxid));
				UT_ASSERT_EQ(ClusterR4WireReadU16(bytes + 112), UT_REQUESTER_NODE);
				UT_ASSERT_EQ(ClusterR4WireReadU16(bytes + 114), 0);
				UT_ASSERT_EQ(ClusterR4WireReadU32(bytes + 116),
					UT_CURRENT_MX_CAPABILITY_GENERATION);
				UT_ASSERT_EQ(ClusterR4WireReadU64(bytes + 128), UT_FORMATION_EPOCH);
			} else {
				UT_ASSERT_EQ(ClusterCurrentMemberProofGetCtrcGrant(&proofs[0].base), 0);
				UT_ASSERT_EQ(memcmp(bytes, empty, sizeof(empty)), 0);
			}
		}
	}
	UT_ASSERT_EQ(mx_origin_guard_held, 0);
	UT_ASSERT_EQ(route_seam.candidate_acquire_begin_calls, release_failed ? 1 : updater ? 6 : 3);
	UT_ASSERT_EQ(route_seam.candidate_release_begin_calls, release_failed ? 1 : updater ? 6 : 3);
	mx_origin_sample_enabled = mx_exact_enabled = false;
	origin_generation_sample_enabled = false;
	cluster_node_id = saved;
}

static void
exact_origin_envelope(bool updater, ClusterTTStatus status, uint8 effect)
{
	exact_origin_envelope_case(updater, status, effect, 0, false, false);
}

UT_TEST(exact_active_live_carries_origin_envelope)
{
	exact_origin_envelope(false, CLUSTER_TT_STATUS_IN_PROGRESS, CLUSTER_SAVEPOINT_EFFECT_LIVE);
}

UT_TEST(exact_active_live_with_independent_B_carries_origin_envelope)
{
	exact_origin_envelope(true, CLUSTER_TT_STATUS_IN_PROGRESS, CLUSTER_SAVEPOINT_EFFECT_LIVE);
}

UT_TEST(exact_discarded_has_no_origin_envelope)
{
	exact_origin_envelope(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_DISCARDED);
}

UT_TEST(exact_committed_has_no_origin_envelope)
{
	exact_origin_envelope(false, CLUSTER_TT_STATUS_COMMITTED, CLUSTER_SAVEPOINT_EFFECT_LIVE);
}

UT_TEST(exact_missing_retained_origin_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 1, false, false);
}
UT_TEST(exact_changed_root_binding_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 2, false, false);
}
UT_TEST(exact_changed_receiver_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 3, false, false);
}
UT_TEST(exact_changed_grant_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 4, false, false);
}
UT_TEST(exact_same_raw_xid_other_full_xid_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 5, false, false);
}
UT_TEST(exact_unconfirmed_release_refuses)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 0, true, false);
	UT_ASSERT_EQ(capture_calls, 0);
}
UT_TEST(exact_revoked_grant_still_refuses_at_send)
{
	exact_origin_envelope_case(false, CLUSTER_TT_STATUS_IN_PROGRESS,
		CLUSTER_SAVEPOINT_EFFECT_LIVE, 0, false, true);
	UT_ASSERT_EQ(capture_calls, 1);
}

int
main(int argc pg_attribute_unused(), char **argv pg_attribute_unused())
{
	UT_PLAN(11);
	UT_RUN(exact_active_live_carries_origin_envelope);
	UT_RUN(exact_active_live_with_independent_B_carries_origin_envelope);
	UT_RUN(exact_discarded_has_no_origin_envelope);
	UT_RUN(exact_committed_has_no_origin_envelope);
	UT_RUN(exact_missing_retained_origin_refuses);
	UT_RUN(exact_changed_root_binding_refuses);
	UT_RUN(exact_changed_receiver_refuses);
	UT_RUN(exact_changed_grant_refuses);
	UT_RUN(exact_same_raw_xid_other_full_xid_refuses);
	UT_RUN(exact_unconfirmed_release_refuses);
	UT_RUN(exact_revoked_grant_still_refuses_at_send);
	UT_DONE();
	return ut_failed_count != 0;
}

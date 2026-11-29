/* Codec-only migration regressions. Literal old frames must not depend on
 * the new encoder, and no frame in this test confers origin authority. */
int history_wire_fixture_main(void);
#define main history_wire_fixture_main
#include "test_cluster_mx_history_wire.c"
#undef main
#include "test_cluster_mx_history_publish_fixture.h"

enum {
	OLD_PEER_BYTES = 136,
	OLD_REPLY_BYTES = 8816,
	OLD_BODY_BYTES = 8768,
	ENVELOPE_PEER_BYTES = 280,
	ENVELOPE_REPLY_BYTES = 8960,
	ENVELOPE_BODY_BYTES = 8912
};

/* Serialize the old prefix literally, not by calling a current encoder. */
static void
old_peer_bytes(uint8 *bytes, const ClusterMxHistoryPeer *p, bool creator)
{
	memset(bytes, 0, OLD_PEER_BYTES);
	ClusterR4WireWriteU32(bytes, UINT32_C(0x3158484d));
	ClusterR4WireWriteU16(bytes + 4, creator ? 2 : 1);
	ClusterR4WireWriteU16(bytes + 6, OLD_PEER_BYTES);
	ClusterR4WireWriteU32(bytes + 8, p->flags);
	bytes[12] = p->record_class;
	bytes[13] = p->outcome;
	bytes[14] = p->effect;
	bytes[15] = p->proof_kind;
	ClusterR4WireWriteU32(bytes + 16, p->canonical.segment_id);
	ClusterR4WireWriteU32(bytes + 20, p->canonical.xid);
	ClusterR4WireWriteU16(bytes + 24, p->canonical.slot_offset);
	ClusterR4WireWriteU16(bytes + 26, p->canonical.wrap);
	ClusterR4WireWriteU32(bytes + 28, p->canonical_generation);
	ClusterR4WireWriteU64(bytes + 32, U64FromFullTransactionId(p->top_fxid));
	ClusterR4WireWriteU64(bytes + 40, U64FromFullTransactionId(p->operation_fxid));
	ClusterR4WireWriteU64(bytes + 48, p->operation_sequence);
	ClusterR4WireWriteU64(bytes + 56, p->record.raw[0]);
	ClusterR4WireWriteU64(bytes + 64, p->record.raw[1]);
	ClusterR4WireWriteU64(bytes + 72, p->previous.raw[0]);
	ClusterR4WireWriteU64(bytes + 80, p->previous.raw[1]);
	ClusterR4WireWriteU32(bytes + 88, p->data_generation);
	ClusterR4WireWriteU32(bytes + 92, p->data_crc);
	ClusterR4WireWriteU64(bytes + 96, p->data_lsn);
	ClusterR4WireWriteU64(bytes + 104, p->commit_scn);
	ClusterR4WireWriteU64(bytes + 112, p->formation_epoch);
	ClusterR4WireWriteU64(bytes + 120, p->admission_generation);
	ClusterR4WireWriteU32(bytes + 128, p->ctrc_grant);
}

static void
reject_old_peer(bool creator)
{
	/* Full backing storage also makes this safe for the future fixed-size
	 * decoder; the declared old length/version are what must be rejected. */
	uint8 bytes[ENVELOPE_PEER_BYTES] = { 0 };
	ClusterMxHistoryPeer p = creator ? creator_peer() : peer(), decoded;
	bool accepted;

	old_peer_bytes(bytes, &p, creator);
	memset(&decoded, 0xaa, sizeof(decoded));
	accepted = cluster_mx_history_peer_decode((const ClusterMxHistoryPeerWire *)bytes, &decoded);
	UT_ASSERT(!accepted);
	UT_ASSERT(zero(&decoded, sizeof(decoded)));
}

static void
reject_old_reply(bool creator)
{
	ClusterMxHistoryRequest r = creator ? creator_request() : request();
	ClusterMxHistoryRequestWire expected;
	ClusterMxHistoryPeer p = creator ? creator_peer() : peer();
	ClusterMxHistoryPeerResult result;
	uint8 bytes[OLD_REPLY_BYTES] = { 0 };
	uint8 status = 0xaa;
	bool encoded, accepted;

	encoded = cluster_mx_history_request_encode(&r, &expected);
	UT_ASSERT(encoded);
	if (!encoded)
		return;
	ClusterR4WireWriteU64(bytes, r.forward.request_id);
	ClusterR4WireWriteU64(bytes + 8, 130);
	ClusterR4WireWriteU64(bytes + 16, r.forward.epoch);
	ClusterR4WireWriteU32(bytes + 28, r.forward.master_node);
	ClusterR4WireWriteU32(bytes + 32, r.forward.requester_backend_id);
	bytes[36] = PCM_TRANS_N_TO_S;
	bytes[37] = CLUSTER_MX_HISTORY_REPLY_STATUS;
	ClusterR4WireWriteU32(bytes + 38, GCS_BLOCK_REPLY_NO_FORWARDING_MASTER);
	memcpy(bytes + 48, &expected, sizeof(expected));
	ClusterR4WireWriteU64(bytes + 8664, p.canonical_generation);
	ClusterR4WireWriteU64(bytes + 8672, 1001);
	p.data_crc = crc(bytes + 472, 8192);
	old_peer_bytes(bytes + 8680, &p, creator);
	ClusterR4WireWriteU32(bytes + 24, crc(bytes + 48, OLD_BODY_BYTES));
	memset(&result, 0xaa, sizeof(result));
	accepted = cluster_mx_history_reply_decode(bytes, sizeof(bytes),
		r.forward.master_node, &expected, &status, &result);
	UT_ASSERT(!accepted);
	UT_ASSERT_EQ(status, 0);
	UT_ASSERT(zero(&result, sizeof(result)));
}

UT_TEST(history_envelope_carriers_have_complete_size_and_distinct_versions)
{
	UT_ASSERT_EQ(CLUSTER_MX_HISTORY_VERSION, 3);
	UT_ASSERT_EQ(CLUSTER_FOREIGN_CREATOR_HISTORY_VERSION, 4);
	UT_ASSERT_EQ(sizeof(ClusterMxHistoryRequestWire), 424);
	UT_ASSERT_EQ(sizeof(ClusterMxHistoryPeerWire), ENVELOPE_PEER_BYTES);
	UT_ASSERT_EQ(CLUSTER_MX_HISTORY_PEER_BYTES, ENVELOPE_PEER_BYTES);
	UT_ASSERT_EQ(sizeof(ClusterMxHistoryReplyWire), ENVELOPE_REPLY_BYTES);
	UT_ASSERT_EQ(CLUSTER_MX_HISTORY_REPLY_BYTES, ENVELOPE_REPLY_BYTES);
	UT_ASSERT_EQ(CLUSTER_MX_HISTORY_REPLY_BODY_BYTES, ENVELOPE_BODY_BYTES);
	UT_ASSERT_EQ(sizeof(ClusterMxHistoryPeerResult), 8920);
	UT_ASSERT_EQ(sizeof(ClusterForeignCreatorResult), 8920);
	UT_ASSERT_EQ(offsetof(ClusterForeignCreatorResult, peer), 8632);
}

UT_TEST(active_live_grant_without_origin_envelope_cannot_encode)
{
	ClusterMxHistoryPeer p = peer();
	ClusterMxHistoryPeerWire wire;

	memset(p.origin_fullxid_v2, 0, sizeof(p.origin_fullxid_v2));
	memset(&wire, 0xaa, sizeof(wire));
	UT_ASSERT(!cluster_mx_history_peer_encode(&p, &wire));
	UT_ASSERT(zero(&wire, sizeof(wire)));
}

UT_TEST(legacy_history_136B_peer_is_rejected) { reject_old_peer(false); }
UT_TEST(legacy_creator_136B_peer_is_rejected) { reject_old_peer(true); }
UT_TEST(legacy_history_8816B_reply_is_rejected) { reject_old_reply(false); }
UT_TEST(legacy_creator_8816B_reply_is_rejected) { reject_old_reply(true); }

UT_TEST(origin_publishes_only_the_released_exact_retained_identity)
{
	ClusterMxHistoryRequest r = request();
	ClusterMxHistoryRequestWire wire;
	ClusterMxHistoryPeer p = peer();
	ClusterMxHistoryPeerResult result;
	uint8 data[BLCKSZ] = { 0 }, status;
	ClusterCtrcOriginEntry original = history_retained_row;

	p.data_crc = crc(data, sizeof(data));
	UT_ASSERT(cluster_mx_history_request_encode(&r, &wire));
	for (unsigned fault = 0; fault <= 15; fault++) {
		GcsBlockR4TxOriginContext ctx;
		uint32 length;

		history_retained_row = original;
		history_publish_context(&ctx, &r, &wire, &p, data);
		switch (fault) {
		case 0: break;
		case 1: ctx.guard_active = true; break;
		case 2: ctx.final_released = false; break;
		case 3: ctx.canonical_sampled = false; break;
		case 4: ctx.request_conflict = true; break;
		case 5: history_retained_row.original_full_xid = InvalidFullTransactionId; break;
		case 6: history_retained_row.original_full_xid = FullTransactionIdFromEpochAndXid(3, 100); break;
		case 7: history_retained_row.key.root_id++; break;
		case 8: history_retained_row.touched[1].boot_incarnation++; break;
		case 9: history_retained_row.grant_generation++; break;
		case 10: history_retained_row.state = CTRC_ORIGIN_SEALING; break;
		case 11: ctx.history_stopping = true; break;
		case 12: ctx.undo_data_ready = false; break;
		case 13: ctx.history_peer.canonical_generation++; break;
		case 14: ctx.requester_capability_generation++; break;
		case 15: ctx.history_peer.canonical.wrap++; break;
		}
		length = gcs_block_mx_history_origin_prepare_reply(&ctx);
		UT_ASSERT_EQ(length, fault ? 48 : sizeof(ClusterMxHistoryReplyWire));
		UT_ASSERT(cluster_mx_history_reply_decode(ctx.reply_frame, length, 0, &wire, &status, &result));
		if (fault) {
			UT_ASSERT_EQ(status, GCS_BLOCK_REPLY_R4_RETRYABLE_HOLDER_MOVED);
			UT_ASSERT(zero(&result, sizeof(result)));
			UT_ASSERT(zero(ctx.reply_frame + 48, sizeof(ctx.reply_frame) - 48));
		} else {
			UT_ASSERT_EQ(status, CLUSTER_MX_HISTORY_REPLY_STATUS);
			UT_ASSERT_EQ(memcmp(result.peer.bytes + OLD_PEER_BYTES, p.origin_fullxid_v2,
								sizeof(p.origin_fullxid_v2)), 0);
		}
	}
}

UT_TEST(non_live_and_creator_require_zero_bytes_even_with_valid_crc)
{
	ClusterMxHistoryRequest r = request();
	for (unsigned kind = 0; kind < 5; kind++) {
		ClusterMxHistoryPeer active = peer(), p = active, decoded;
		ClusterMxHistoryPeerWire pw;
		ClusterMxHistoryRequestWire w;
		ClusterMxHistoryReplyWire reply;
		ClusterMxHistoryPeerResult result;
		uint8 data[BLCKSZ] = { 0 }, auth[16] = { 0 }, status = 0xff;

		p.flags = CLUSTER_MX_HISTORY_ORDERED;
		p.ctrc_grant = 0;
		switch (kind) {
		case 0: p.outcome = CLUSTER_TX_COMMITTED; p.commit_scn = 1001; break;
		case 1: p.outcome = CLUSTER_TX_ABORTED; break;
		case 2: p.effect = CLUSTER_SAVEPOINT_EFFECT_DISCARDED; break;
		case 3: p.record_class = CMXH_ROLLBACK_CONTROL; p.effect = 0; break;
		case 4: p = creator_peer(); r = creator_request(); break;
		}
		memset(p.origin_fullxid_v2, 0, sizeof(p.origin_fullxid_v2));
		p.data_crc = crc(data, sizeof(data));
		ClusterR4WireWriteU64(auth, p.canonical_generation);
		ClusterR4WireWriteU64(auth + 8, r.read_scn + 1);
		UT_ASSERT(cluster_mx_history_peer_encode(&p, &pw));
		UT_ASSERT(cluster_mx_history_request_encode(&r, &w));
		UT_ASSERT(cluster_mx_history_reply_encode(&w, 0, 130, data, auth, &pw, &reply));
		UT_ASSERT(cluster_mx_history_reply_decode(&reply, sizeof(reply), 0, &w, &status, &result));
		reply.bytes[sizeof(reply) - 1] = 1;
		ClusterR4WireWriteU32(reply.bytes + 24, crc(reply.bytes + 48, ENVELOPE_BODY_BYTES));
		UT_ASSERT(!cluster_mx_history_reply_decode(&reply, sizeof(reply), 0, &w, &status, &result));
		UT_ASSERT_EQ(status, 0);
		UT_ASSERT(zero(&result, sizeof(result)));
		pw.bytes[sizeof(pw) - 1] = 1;
		UT_ASSERT(!cluster_mx_history_peer_decode(&pw, &decoded));
		UT_ASSERT(zero(&decoded, sizeof(decoded)));
		p.origin_fullxid_v2[0] = 1;
		UT_ASSERT(!cluster_mx_history_peer_encode(&p, &pw));
		UT_ASSERT(zero(&pw, sizeof(pw)));
		/* A real grant from an ACTIVE sample cannot authorize another disposition. */
		p.flags |= CLUSTER_MX_HISTORY_HAS_GRANT;
		p.ctrc_grant = active.ctrc_grant;
		memcpy(p.origin_fullxid_v2, active.origin_fullxid_v2, sizeof(p.origin_fullxid_v2));
		UT_ASSERT(!cluster_mx_history_peer_encode(&p, &pw));
		UT_ASSERT(zero(&pw, sizeof(pw)));
	}
}

UT_TEST(legacy_request_versions_refused_with_fresh_checksum)
{
	for (unsigned creator = 0; creator < 2; creator++) {
		ClusterMxHistoryRequest r = creator ? creator_request() : request(), decoded;
		ClusterMxHistoryRequestWire w;
		UT_ASSERT(cluster_mx_history_request_encode(&r, &w));
		for (unsigned old = 1; old <= 2; old++) {
			ClusterR4WireWriteU16(w.bytes + 96, old);
			ClusterR4WireWriteU32(w.bytes + 416, crc(w.bytes, 416));
			UT_ASSERT(!cluster_mx_history_request_decode(&w, sizeof(w), 1, 0, 9, &decoded));
			UT_ASSERT(zero(&decoded, sizeof(decoded)));
		}
	}
}

int
main(void)
{
	UT_PLAN(10);
	UT_RUN(legacy_request_versions_refused_with_fresh_checksum);
	UT_RUN(origin_publishes_only_the_released_exact_retained_identity);
	UT_RUN(non_live_and_creator_require_zero_bytes_even_with_valid_crc);
	UT_RUN(history_envelope_carriers_have_complete_size_and_distinct_versions);
	UT_RUN(active_live_grant_without_origin_envelope_cannot_encode);
	UT_RUN(legacy_history_136B_peer_is_rejected);
	UT_RUN(legacy_creator_136B_peer_is_rejected);
	UT_RUN(legacy_history_8816B_reply_is_rejected);
	UT_RUN(legacy_creator_8816B_reply_is_rejected);
	UT_RUN(negative_reply_has_no_page_or_proof);
	UT_DONE();
	return ut_failed_count != 0;
}

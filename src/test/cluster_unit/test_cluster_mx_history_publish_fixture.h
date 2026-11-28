/* Run the original post-release publisher on a completed private sample.
 * Only its shmem row and current guards are supplied by the fixture. */
#include "cluster/cluster_runtime_visibility.h"
#include "cluster/cluster_multixact_operation_wire.h"
#include "cluster/cluster_tt_durable.h"
#include "cluster/storage/cluster_undo_block0_current.h"

struct GcsBlockR4TxOriginContext;
static bool gcs_block_r4_tx_origin_resolution_valid(const struct GcsBlockR4TxOriginContext *);
#define cluster_node_id history_fixture_origin
#define cluster_ctrc_origin_grant_publishable(k, r, g) \
	history_fixture_publishable_entry(&history_retained_row, (k), (r), (g))
#include "test_cluster_mx_history_publish.inc"
#undef cluster_ctrc_origin_grant_publishable
#undef cluster_node_id

static void
history_publish_context(GcsBlockR4TxOriginContext *ctx, const ClusterMxHistoryRequest *r,
						const ClusterMxHistoryRequestWire *wire, const ClusterMxHistoryPeer *peer,
						const uint8 *data)
{
	memset(ctx, 0, sizeof(*ctx));
	ctx->history_peer = *peer;
	memset(ctx->history_peer.origin_fullxid_v2, 0, sizeof(peer->origin_fullxid_v2));
	ctx->history_request = *wire;
	ctx->forward.base = r->forward;
	ctx->requester_capability_generation = r->requester_capability_generation;
	ctx->admission.formation_epoch = r->read_epoch;
	ctx->locator = ctx->resolution.locator_echo = r->locator;
	ctx->resolution.locator_echo.tt_wrap = peer->canonical.wrap;
	ctx->resolution.top_xid = peer->canonical.xid;
	ctx->resolution.proof_kind = peer->proof_kind;
	ctx->resolution.outcome = ctx->outcome = peer->outcome;
	ctx->resolution.commit_scn = peer->commit_scn;
	ctx->resolution.authority.origin_epoch = r->read_epoch;
	ctx->resolution.authority.authority_scn = r->read_scn + 1;
	ctx->resolution.authority.live_hwm_lsn = 130;
	ctx->final_released = ctx->canonical_sampled = ctx->undo_data_ready = true;
	ctx->reason = CLUSTER_TX_RESOLVE_NONE;
	ctx->history_ctrc_key = history_retained_row.key;
	ctx->current_mx_requester_identity = history_retained_row.touched[r->forward.original_requester_node];
	memcpy(ctx->reply_frame + 472, data, BLCKSZ);
}

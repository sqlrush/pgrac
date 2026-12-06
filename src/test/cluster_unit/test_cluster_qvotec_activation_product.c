/*-------------------------------------------------------------------------
 *
 * test_cluster_qvotec_activation_product.c
 *	  Test quorum vote activation.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_qvotec_activation_product.c
 *
 * NOTES
 *	  Exercise the same terminal identity check used when peers have left.
 *
 *-------------------------------------------------------------------------
 */
#include "../../backend/cluster/cluster_semantic_activation.c"

extern bool test_qvotec_terminal_identity(const uint64 boots[4], uint64 transition_epoch);

bool
test_qvotec_terminal_identity(const uint64 boots[4], uint64 transition_epoch)
{
	ClusterSemanticActivationAckTableV1 image = { 0 };

	image.expected_members_lo = 0xf;
	image.transition_epoch = transition_epoch;
	for (int node = 0; node < 4; node++) {
		image.expected[node].node_id = node;
		image.expected[node].admitted_incarnation = boots[node];
		image.expected[node].boot_id = boots[node];
	}
	return semantic_activation_ack_terminal_identity_not_contradicted(
		&image, cluster_normal_stop_requested());
}


/* Use the exact completed OPEN rows and admission snapshot throughout the
 * stop-controller case, including its final RELEASE reread. */
static ClusterSemanticActivationAckTableV1 stop_image;
static SemanticActivationAdmissionSnapshot stop_snapshot;

extern void test_stop_seed_completed_open(const ClusterSemanticActivationRecord *open,
										  const uint64 boots[4]);
extern bool test_stop_keeps_completed_open(void);

void
test_stop_seed_completed_open(const ClusterSemanticActivationRecord *open, const uint64 boots[4])
{
	const uint32 caps = CLUSTER_SEMANTIC_ACTIVATION_ACK_REQUIRED_CAPS
						| PGRAC_IC_HELLO_CAP_GCS_RESOURCE_X_CONVERT_V1;

	memset(&stop_image, 0, sizeof(stop_image));
	memset(&stop_snapshot, 0, sizeof(stop_snapshot));
	stop_image.stage = CLUSTER_SEMANTIC_ACTIVATION_ACK_STAGE_OPEN_APPLIED;
	stop_image.flags = CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_EXPECTED_VALID
					   | CLUSTER_SEMANTIC_ACTIVATION_ACK_FLAG_COMPLETE;
	stop_image.round_nonce = 3;
	stop_image.source_feature_bitmap = open->source_feature_bitmap;
	stop_image.target_feature_bitmap = stop_snapshot.active_bits = open->target_feature_bitmap;
	stop_image.capability_sample_digest = open->capability_sample_digest;
	stop_image.record_generation = stop_snapshot.record_generation = open->record_generation;
	stop_image.transition_epoch = stop_snapshot.formation_epoch = open->transition_epoch;
	stop_image.expected_members_lo = stop_image.observed_members_lo = open->admitted_members_lo;
	for (int node = 0; node < 4; node++) {
		SemanticActivationAckTuple *row = &stop_image.expected[node];

		row->node_id = node;
		row->boot_id = row->admitted_incarnation = boots[node];
		row->transition_epoch = open->transition_epoch;
		row->record_generation = open->record_generation;
		row->control_connection_generation = row->capability_generation = 19;
		row->capability_word = caps;
		stop_image.observed[node] = *row;
	}
}

bool
test_stop_keeps_completed_open(void)
{
	return semantic_activation_ack_keep_completed_open(&stop_image, &stop_snapshot,
													   cluster_normal_stop_requested());
}

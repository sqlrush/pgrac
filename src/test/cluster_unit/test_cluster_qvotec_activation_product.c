/* Exercise the same terminal identity check used when peers have left. */
#include "../../backend/cluster/cluster_semantic_activation.c"

extern bool test_qvotec_terminal_identity(const uint64 boots[4], uint64 transition_epoch);

bool
test_qvotec_terminal_identity(const uint64 boots[4], uint64 transition_epoch)
{
	ClusterSemanticActivationAckTableV1 image = {0};

	image.expected_members_lo = 0xf;
	image.transition_epoch = transition_epoch;
	for (int node = 0; node < 4; node++) {
		image.expected[node].node_id = node;
		image.expected[node].admitted_incarnation = boots[node];
		image.expected[node].boot_id = boots[node];
	}
	return semantic_activation_ack_terminal_identity_not_contradicted(&image,
																	cluster_normal_stop_requested());
}

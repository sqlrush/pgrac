/* Checkpointer-private handoff for the first managed controlfile OPEN. */
#ifndef CLUSTER_CONTROL_RECOVERED_OPEN_H
#define CLUSTER_CONTROL_RECOVERED_OPEN_H
#include "cluster/cluster_control_file_identity.h"

struct ClusterRecoveryCheckpointScopeV1;
typedef struct ClusterRecoveredOpenDeltaV4 {
	ClusterControlRelmapReferenceV2 before, after;
	uint64 boot, slot, service, table;
} ClusterRecoveredOpenDeltaV4;

/* The ROOT owner lends this exact address synchronously, only after both
 * physical images, directory sync, immutable registry and members match. */
extern bool cluster_control_root_open_lending_v4(const ClusterRecoveredOpenDeltaV4 *);
extern uint64 cluster_recovery_checkpoint_open_slot_v4(
	const struct ClusterRecoveryCheckpointScopeV1 *, uint64 sequence, uint64 service, uint64 table);
extern bool cluster_control_native_files_accept_open_v4(
	const struct ClusterRecoveryCheckpointScopeV1 *, const ClusterRecoveredOpenDeltaV4 *);
extern bool cluster_recovery_checkpoint_accept_open_locked_v4(
	const struct ClusterRecoveryCheckpointScopeV1 *, const ClusterRecoveredOpenDeltaV4 *);
extern ClusterControlRootResult cluster_control_root_publish_recovered_open_locked_v4(
	const struct ClusterRecoveryCheckpointScopeV1 *, ClusterControlRelmapSelectionV2 *);
extern void cluster_control_root_recovered_open_poll_v4(void);
#endif

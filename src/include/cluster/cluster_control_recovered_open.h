/* Checkpointer-private handoff for the first managed controlfile OPEN. */
#ifndef CLUSTER_CONTROL_RECOVERED_OPEN_H
#define CLUSTER_CONTROL_RECOVERED_OPEN_H
#include "cluster/cluster_control_file_identity.h"

struct ClusterRecoveryCheckpointScopeV1;
typedef struct ClusterRecoveredOpenDeltaV4 {
	ClusterControlRelmapReferenceV2 before, after;
	uint64 boot, slot, service, table;
	uint8 primary_sha256[32];
} ClusterRecoveredOpenDeltaV4;

/* A peer's independently installed bank remembers the primary it selected.
 * The disk backup must be that primary, including the original registry. */
typedef struct ClusterPeerOpenPredecessorV4 {
	uint8 primary_sha256[32];
	uint8 registry_reference[128];
} ClusterPeerOpenPredecessorV4;
struct ClusterRecoveryCheckpointObservationV1;
typedef struct ClusterPeerRecoveredOpenV4 {
	ClusterControlRelmapReferenceV2 before, after;
	ClusterPeerOpenPredecessorV4 previous;
	uint8 primary_sha256[32];
	uint64 boot, table;
	const struct ClusterRecoveryCheckpointObservationV1 *owner;
} ClusterPeerRecoveredOpenV4;
extern bool cluster_control_native_files_open_before_current_v4(
	const ClusterControlRelmapReferenceV2 *before, const uint8 primary_sha256[32], uint64 table,
	const struct ClusterRecoveryCheckpointObservationV1 *owner);
extern bool cluster_recovery_checkpoint_open_before_current_locked_v4(
	const struct ClusterRecoveryCheckpointObservationV1 *owner, uint64 table);
extern bool cluster_control_root_native_primary_v4(ClusterControlRelmapSelectionV2 *, uint8 sha[32]);
extern bool cluster_control_root_peer_open_lending_v4(const ClusterPeerRecoveredOpenV4 *);
extern bool cluster_control_native_files_accept_peer_open_v4(const ClusterPeerRecoveredOpenV4 *);
extern bool cluster_recovery_checkpoint_accept_peer_open_locked_v4(const ClusterPeerRecoveredOpenV4 *);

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

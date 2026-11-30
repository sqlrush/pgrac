/* Backend-private staging for the original Start's protective ROOT transfer.
 * None of the participants changes live custody while collecting targets. */
#ifndef CLUSTER_RECOVERY_DEBT_INTERNAL_H
#define CLUSTER_RECOVERY_DEBT_INTERNAL_H
#include "cluster/cluster_control_native_files.h"
#include "cluster/cluster_control_debt_transition.h"
#include "cluster/cluster_wal_retention.h"
#include "cluster/cluster_wal_source.h"

struct ClusterColdTypedV1;
struct ClusterRecoveryFencePlan;
struct ClusterRecoveryCensus;
struct ClusterWalInputsV1;
struct ClusterRecoveryDebtStartV2;

typedef struct ClusterRecoveryDebtRecordRootsV2 {
	uint64 ir_request_id;
	ClusterControlRootReadToken request, retained;
} ClusterRecoveryDebtRecordRootsV2;

/* The Start owns these immutable values until its input scope and census
 * have been destroyed. Sealed observations continue to name the old cut. */
typedef struct ClusterRecoveryDebtProjectionV2 {
	ClusterControlRootFileToken before, after;
	ClusterControlNativeTableInfoV2 table_before, table_after;
	const ClusterRecoveryDebtRecordRootsV2 *records;
	uint32 count;
	Size read_budget;
} ClusterRecoveryDebtProjectionV2;

typedef struct ClusterRecoveryDebtLocationsV2 {
	ClusterControlRootReadToken *merge, *request, *guard, *retained;
} ClusterRecoveryDebtLocationsV2;
typedef struct ClusterRecoveryDebtTransferV2 {
	const struct ClusterRecoveryStartV1 *start;
	const struct ClusterColdTypedV1 *typed;
	ClusterWalReadPinOwnerV1 pin;
	ClusterRecoveryDebtProjectionV2 projection;
	ClusterRecoveryDebtLocationsV2 *locations;
	ClusterControlRootFileToken *file;
	const ClusterRecoveryDebtProjectionV2 **scope_projection, **census_projection;
} ClusterRecoveryDebtTransferV2;

/* Only the Start's in-flight attempt can collect live process-local storage.
 * These pointers never cross the final CF interval or leave the call. */
extern bool ClusterColdRecoveryDebtCollectingV2(const ClusterRecoveryDebtTransferV2 *);
extern bool cluster_recovery_merge_debt_targets_v2(struct ClusterRecoveryFencePlan *,
	ClusterRecoveryDebtTransferV2 *);
extern bool cluster_wal_retention_debt_targets_v2(ClusterRecoveryDebtTransferV2 *);
extern bool cluster_wal_inputs_debt_targets_v2(struct ClusterWalInputsV1 *,
	ClusterRecoveryDebtTransferV2 *);
extern bool cluster_recovery_census_debt_target_v2(struct ClusterRecoveryCensus *,
	struct ClusterWalInputsV1 *, ClusterRecoveryDebtTransferV2 *);
extern bool ClusterColdRecoveryDebtPublishingV2(const struct ClusterRecoveryStartV1 *,
	const ClusterControlDebtTransitionV2 *, bool check_holders);
extern bool cluster_control_debt_publish_selected_v2(ClusterControlDebtTransitionV2 *, int, Size);
extern bool cluster_control_debt_basis_current_v2(ClusterControlRelmapSelectionV2 *, int);
extern bool cluster_control_native_files_accept_debt_v2(ClusterRecoveryDebtTransferV2 *);
extern bool ClusterColdRecoveryDebtFinishLockedV2(ClusterRecoveryDebtTransferV2 *,
	ClusterControlNativeTableInfoV2 *);
#endif

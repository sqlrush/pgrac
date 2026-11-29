/* Original terminal reader custody, private to the cold participant.
 * Author: SqlRush <sqlrush@gmail.com>
 * Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md */
#ifndef CLUSTER_RELMAP_TERMINAL_INTERNAL_H
#define CLUSTER_RELMAP_TERMINAL_INTERNAL_H
#include "cluster/cluster_relmap_recovery.h"
#include "cluster/cluster_relmap_recovery_internal.h"
#include "cluster/cluster_cold_relmap.h"
#include "cluster/cluster_wal_inputs.h"
#include "cluster/cluster_undo_recovery.h"
#ifdef USE_PGRAC_CLUSTER
/* Stack-only adapter of the original pre-publication episode. These reads
 * neither acquire nor prolong a native scope. permitted is identity-only
 * (called under native locks); current brackets I/O with the full owner. */
typedef struct ClusterRelmapTerminalEpisodeV1 {
	void *arg;
	bool (*current)(void *, const ClusterWalInputV1 *);
	bool (*permitted)(void *, int);
	bool (*visit)(void *, ClusterUndoRecoveryCheckpointVisitorV1, void *);
	const struct RfSideOnlinePlanV1 *side;
	uint64 serial; /* request ID from the original grant set for this observation */
	const struct ClusterColdRelmapInputV1 *managed_update; /* borrowed from the captured replay receipt */
} ClusterRelmapTerminalEpisodeV1;
struct ClusterColdTypedV1;
struct ClusterRecoveryFencePlan;
struct ClusterThreadRecoveryAuthorityV1;
extern bool cluster_cold_typed_terminal_authority_v1(struct ClusterColdTypedV1 *,
	struct ClusterRecoveryFencePlan *, uint32, struct ClusterThreadRecoveryAuthorityV1 *);
/* Local read-only evidence from the native restart stream. Its correlation
 * value identifies the original serial grant set and conveys no foreign authority. */
extern uint64 cluster_cold_founder_terminal_current_v1(struct ClusterColdTypedV1 *,
	struct ClusterRecoveryFencePlan *);
extern bool cluster_cold_founder_terminal_visit_v1(struct ClusterColdTypedV1 *,
	struct ClusterRecoveryFencePlan *, ClusterUndoRecoveryCheckpointVisitorV1, void *);
extern bool cluster_cold_typed_terminal_visit_v1(struct ClusterColdTypedV1 *,
	struct ClusterRecoveryFencePlan *, uint32, ClusterUndoRecoveryCheckpointVisitorV1, void *);
extern bool cluster_relmap_recovery_prepare_episode_v1(const ClusterRelmapV2Namespace *,
	const ClusterRelmapV2View *, const ClusterRelmapTerminalEpisodeV1 *, ClusterRelmapRecoveryHandle **);
extern bool cluster_clog_native_episode_read_v1(int, TransactionId, ClusterClogNativeBaseV1 *,
	ClusterClogNativeBaseHandleV1 **, const ClusterRelmapTerminalEpisodeV1 *);
extern bool cluster_clog_native_episode_seal_v1(ClusterClogNativeBaseHandleV1 *,
	const ClusterRelmapTerminalEpisodeV1 *);
typedef struct ClusterRelmapTerminalCustodyV1 {
	ClusterWalInputV1 selected;
	uint64 scope_serial;
	ClusterRelmapRecoveryTerminalV1 terminal;
	ClusterClogNativeFileV1 file;
	ClusterClogNativeBaseHandleV1 *held;
} ClusterRelmapTerminalCustodyV1;
/* In-process inputs for the control owner's protective debt. Both cuts
 * describe actual physical observations. A clean outcome does not imply
 * that the recovery pin ever staged a file. No borrowed pointers or
 * ordinary-directory generation/TT binding are exported. */
typedef struct ClusterColdRelmapDebtInputV2 {
	ClusterRecoveryFileIdentityV2 file;
	ClusterWalSourceRef source;
	ClusterColdParticipantV1 cut;
	ClusterColdRecordFrameV1 frame;
	ClusterRelmapV2Namespace identity;
	uint64 pending_generation;
	ClusterRelmapV2Owner pending_owner;
	ClusterRelmapDiskCut before, after;
	ClusterRelmapRecoveryTerminalV1 terminal;
} ClusterColdRelmapDebtInputV2;

typedef struct ClusterColdRelmapDebtPageV2 {
	uint32 total_count, offset, count;
	uint8 digest[32];
	ClusterColdRelmapDebtInputV2 entries[CLUSTER_COLD_RELMAP_MAX_INPUTS];
} ClusterColdRelmapDebtPageV2;

/* Original Start only. All entries must have managed WAL, a classified pair,
 * and current recovery custody, including every entry outside this page. */
extern bool cluster_cold_relmap_pending_debt_page_v2(const struct ClusterRecoveryStartV1 *,
	uint32 offset, ClusterColdRelmapDebtPageV2 *out);
/* One-way move only after the original reader succeeded. No scope survives. */
extern bool cluster_relmap_recovery_terminal_detach_v1(ClusterRelmapRecoveryHandle *handle,
	ClusterRelmapTerminalCustodyV1 *out);
extern bool cluster_clog_native_terminal_seal_v1(ClusterClogNativeBaseHandleV1 *held);
/* Identity only: no cold permission, contents read, sync or file open. */
extern bool cluster_clog_native_terminal_current_v1(ClusterClogNativeBaseHandleV1 *held);
#endif
#endif

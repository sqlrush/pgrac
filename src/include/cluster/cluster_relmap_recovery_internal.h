/*-------------------------------------------------------------------------
 * cluster_relmap_recovery_internal.h
 *     Unpublished debt for the original cold recovery coordinator only.
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/include/cluster/cluster_relmap_recovery_internal.h
 * NOTES
 *     Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_RELMAP_RECOVERY_INTERNAL_H
#define CLUSTER_RELMAP_RECOVERY_INTERNAL_H
#include "access/clog.h"
#include "cluster/cluster_relmap_retention.h"
#include "cluster/cluster_recovery_file_identity.h"

/* One bounded allocation per segment; the coordinator reserves the complete
 * chain against its original plan budget before any file I/O. */
#define CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS 64
typedef struct ClusterRelmapRecoverySegment {
	struct ClusterRelmapRecoverySegment *next;
	bool attempted[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
	bool staged[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
	ClusterRelmapV2Image images[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
} ClusterRelmapRecoverySegment;

/* Private plan-owned storage, never registered as an ordinary directory.
 * Count is conservative debt even after refusal/ERROR. It remains BUILDING
 * forever; restored only means this entire declared batch has been copied.
 * The original pass-1/SIDE seal must still prove no undeclared record exists. */
typedef struct ClusterRelmapRecoveryPins {
	ClusterRelmapRetentionState state;
	uint32 expected, count;
	bool restored, transferred;
	bool attempted[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
	bool staged[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
	ClusterRelmapV2Image images[CLUSTER_RELMAP_RECOVERY_SEGMENT_ITEMS];
	ClusterRelmapRecoverySegment *segments;
} ClusterRelmapRecoveryPins;

extern ClusterRelmapV2Image *cluster_relmap_recovery_image_at(
	ClusterRelmapRecoveryPins *pins, uint32 index);
extern bool cluster_relmap_recovery_output_distinct(const ClusterRelmapRecoveryPins *pins,
	const void *out, Size bytes);

extern bool cluster_relmap_recovery_check(const ClusterRelmapRecoveryPins *pins,
	const ClusterRelmapV2Image *image);
extern bool cluster_relmap_recovery_check_unattempted(const ClusterRelmapRecoveryPins *pins,
	const ClusterRelmapV2Image *image);
/* For consumers of the finished pair, including the final pin transfer. */
extern bool cluster_relmap_recovery_check_staged(const ClusterRelmapRecoveryPins *pins,
	const ClusterRelmapV2Image *image);
extern bool cluster_relmap_recovery_stage_start(ClusterRelmapRecoveryPins *pins,
	const ClusterRelmapV2Image *image);
extern bool cluster_relmap_recovery_stage_finish(ClusterRelmapRecoveryPins *pins,
	const ClusterRelmapV2Image *image);
/* Original joint publisher ONLY, after all participants have qualified and
 * all fallible work, under its one publication lock/critical section. Targets
 * are qualified but still unpublished COMPLETE directories. Whole preflight
 * then nofail copies precede retirement; this does NOT publish or change
 * directory state. No I/O/allocation/provider calls. An unsuccessful joint
 * owner must never invoke this hook; failed targets leave ALL custody intact.
 * Stored source images remain until the original context is destroyed. */
extern bool cluster_relmap_recovery_transfer(ClusterRelmapRecoveryPins *pins,
	ClusterRelmapRetentionDirectory *const *targets, uint32 count);
extern bool cluster_relmap_authority_v2_write_recovery_pending(
	const ClusterRelmapV2Image *image, ClusterRelmapRecoveryPins *pins);

/* Each value names two canonical, full-file encodings of the saved WAL image.
 * Index zero is the primary. A cut never establishes transaction status. */
typedef enum ClusterRelmapDiskCut {
	RELMAP_CUT_INVALID, RELMAP_CUT_OLD_OLD, RELMAP_CUT_STAGE_OLD,
	RELMAP_CUT_STAGE_STAGE, RELMAP_CUT_OLD_STAGE, RELMAP_CUT_NEW_STAGE,
	RELMAP_CUT_NEW_NEW, RELMAP_CUT_NEW_OLD
} ClusterRelmapDiskCut;

extern ClusterRelmapDiskCut cluster_relmap_recovery_disk_cut(
	const ClusterRecoveryFileIdentityV2 *, const ClusterRelmapV2Image *);
extern bool cluster_relmap_recovery_cut_permits(ClusterRelmapDiskCut, XidStatus);
/* Called under namespace X and MappingLock-X after the original terminal
 * batch preflight. current() is the no-throw FD/mutation and debt check;
 * it cannot take CF or MappingLock while the directory is open. */
struct ClusterRelmapRecoveryTerminalV1;
extern bool cluster_relmap_recovery_finish_cut(const ClusterRecoveryFileIdentityV2 *,
	const ClusterRelmapV2Image *, ClusterRelmapDiskCut, const struct ClusterRelmapRecoveryTerminalV1 *,
	bool (*current)(void *), void *arg);

struct ClusterWalSourceRef;
struct XLogReaderState;
/* Original declared replay position only. The episode retains its exact
 * source/cut/fence, continuous IR/WALR and independent control selection,
 * checking them before/after this call. Hold namespace X and MappingLock-X;
 * neither is acquired here. Rebuild WAL_INTENT with the actual EndRecPtr and
 * require the entire original declared image/custody. Old WAL lacks a durable
 * file binding and refuses in this managed path, without consulting files to
 * invent one. File creation origin is independent of the WAL writer origin.
 * One attempt per original carrier entry, including false/ERROR; both copies
 * must sync/read back and close before staged is recorded. Keep all debt and
 * original failure polarity; no retry, terminal/COMPLETE/OPEN or pin release.
 * This does not activate the native RM handler or the original merged driver. */
extern bool cluster_relmap_authority_managed_replay_v2(
	const ClusterRecoveryFileIdentityV2 *identity, const ClusterRelmapV2Image *image,
	const struct ClusterWalSourceRef *source, struct XLogReaderState *reader,
	ClusterRelmapRecoveryPins *pins);
#endif

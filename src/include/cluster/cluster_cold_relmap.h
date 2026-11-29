/*-------------------------------------------------------------------------
 * cluster_cold_relmap.h
 *     Exact relmap participant of the original typed cold replay plan.
 *
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/include/cluster/cluster_cold_relmap.h
 * NOTES
 *     Spec: 2026-10-14-pre2-m5-e1-format-closure-v1.md
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_COLD_RELMAP_H
#define CLUSTER_COLD_RELMAP_H

#include "cluster/cluster_cold_recovery.h"
#include "common/cluster_relmap_v2.h"
#include "access/clog.h"

/* Bounded output page, not a whole-plan input limit. */
#define CLUSTER_COLD_RELMAP_MAX_INPUTS 64
/* Checked values only; neither polarity is a publication/release grant. */
typedef struct ClusterColdRelmapTerminalEntryV1 {
	uint32 participant;
	ClusterRelmapV2Namespace identity;
	uint64 generation, top_full_xid;
	XidStatus status;
	ClusterRelmapV2Image staged;
} ClusterColdRelmapTerminalEntryV1;
typedef struct ClusterColdRelmapTerminalCheckV1 {
	uint32 count, total_count, offset;
	uint8 digest[32]; /* Complete ordered batch; local observation only. */
	ClusterColdRelmapTerminalEntryV1 entries[CLUSTER_COLD_RELMAP_MAX_INPUTS];
} ClusterColdRelmapTerminalCheckV1;
struct ClusterRecoveryStartV1;
/* After complete replay and before publication, under the original
 * typed/fence full-source IR/WALR episode. Per-record native scopes may
 * have left. One attempt; failure retains original protection/debt. */
extern bool cluster_cold_relmap_terminal_capture_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence);
extern bool cluster_cold_relmap_terminal_recheck_v1(const struct ClusterRecoveryStartV1 *start,
	ClusterColdRelmapTerminalCheckV1 *out);
/* Pending-only counterpart for a mixed original plan. Requires at least one
 * completed pending input; zero is NOT a terminal receipt. Creation count and
 * receipts stay intact and require the owner's independent creation_ready gate.
 * Capture uses the same one-shot latch, source/ROOT/SIDE checks and native held
 * FDs. Recheck uses the original Start/installed-writer/mutation checks, output
 * alias guard and sticky failure semantics. No new scope, pin, setter or grant.
 * Old capture/recheck continue to reject every plan containing creation. */
extern bool cluster_cold_relmap_pending_terminal_capture_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence);
extern bool cluster_cold_relmap_pending_terminal_recheck_v1(const struct ClusterRecoveryStartV1 *start,
	ClusterColdRelmapTerminalCheckV1 *out);
/* Every page rechecks the ENTIRE original batch and carries its total/digest.
 * Offset must name an entry (zero for an empty legacy batch). Legacy recheck
 * refuses batches larger than one page; neither API grants prefix completion.
 * The pending-only variant preserves independent creation obligations and
 * refuses zero pending; the other variant still refuses all creation. */
extern bool cluster_cold_relmap_terminal_recheck_segment_v1(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalCheckV1 *out);
extern bool cluster_cold_relmap_pending_terminal_recheck_segment_v1(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalCheckV1 *out);
/* The same nonempty pending batch and digest, with the original registration
 * by value for each managed entry. Raw WAL and unused slots have zero identity. */
typedef struct ClusterColdRelmapTerminalPageV2 {
	ClusterColdRelmapTerminalCheckV1 terminal;
	ClusterRecoveryFileIdentityV2 files[CLUSTER_COLD_RELMAP_MAX_INPUTS];
} ClusterColdRelmapTerminalPageV2;
extern bool cluster_cold_relmap_pending_terminal_recheck_segment_v2(const struct ClusterRecoveryStartV1 *start,
	uint32 offset, ClusterColdRelmapTerminalPageV2 *out);
/* Original Startup-only recovery path. No ordinary directory/lock may be
 * supplied. Full original source set must be passed, not a replay prefix.
 * A failed attempt retains its private carrier until joint transfer or exit. */
struct ClusterColdRelmapWalV1;
extern bool cluster_cold_plan_relmap_recovery_held_v1(const ClusterColdPlanV1 *plan);
extern ClusterColdDetailV1 cluster_cold_plan_relmap_from_recovery_wal_v1(
	ClusterColdPlanV1 *plan, const ClusterWalSourceRef *sources, uint32 source_count,
	uint32 replay_count, const struct ClusterColdRelmapWalV1 *wal, uint32 count);
extern ClusterColdTypedV1 *cluster_cold_typed_prepare_relmap_recovery_wal_v1(
	struct ClusterRecoveryFencePlan *fence, uint16 own_thread, XLogRecPtr own_redo,
	const struct ClusterColdRelmapWalV1 *inputs, uint32 count);
struct ClusterRelmapRetentionDirectory;
struct LWLock;
struct ClusterRecoveryStartV1;
/* A original joint publisher, at its nofail publication point under the
 * EXCLUSIVE joint publication lock and critical section. Every qualification
 * and physical/current recheck must already have succeeded. Does not publish
 * COMPLETE; success only copies all pins then allows original-context cleanup. */
extern bool cluster_cold_typed_relmap_recovery_transfer_v1(ClusterColdTypedV1 *typed,
	struct ClusterRelmapRetentionDirectory *const *targets, uint32 count,
	struct LWLock *publication_lock);

/* Original pending custody, not a way to infer FullXid/era from raw WAL.
 * The original owner supplies its exact retained pin and image. Declaration
 * copies all value fields within the plan budget, before any record feed.
 * The directory/lock remain borrowed and must outlive the entire episode.
 * This declaration supplies no lock, retention, terminal or lifetime grant. */
typedef struct ClusterColdRelmapInputV1 {
	uint32 participant;
	ClusterColdParticipantV1 cut;
	ClusterWalSourceRef source;
	ClusterColdRecordFrameV1 frame;
	ClusterRelmapV2Image staged;
	/* Original control-selected identity; zero only for explicit raw mode. */
	ClusterRecoveryFileIdentityV2 file_identity;
	struct ClusterRelmapRetentionDirectory *retention;
	struct LWLock *retention_lock;
} ClusterColdRelmapInputV1;

/* Independent registration only: the original Start supplies the complete
 * expected identity and creation batch, never values discovered from WAL.
 * Predeclare the nonempty WHOLE batch before the first feed (create() already
 * enters FEEDING). The original scanner then binds each matching RMC1 once,
 * before feeding that exact decoded record. Missing/extra/duplicate records
 * refuse the plan; neither stage grants execution or completion authority. */
typedef struct ClusterColdRelmapCreateExpectedV1 {
	ClusterRecoveryFileIdentityV2 expected;
	uint8 batch_uuid[16];
} ClusterColdRelmapCreateExpectedV1;
extern ClusterColdDetailV1 cluster_cold_plan_relmap_create_predeclare_v1(
	ClusterColdPlanV1 *, const ClusterColdRelmapCreateExpectedV1 *, uint32 count);
extern ClusterColdDetailV1 cluster_cold_plan_relmap_create_bind_v1(
	ClusterColdPlanV1 *, uint32 participant, const ClusterWalSourceRef *, const ClusterColdRecordV1 *);

typedef struct ClusterColdRelmapCreateInputV1 {
	uint32 participant;
	ClusterColdParticipantV1 cut;
	ClusterWalSourceRef source;
	ClusterColdRecordFrameV1 frame;
	ClusterRelmapCreateWalV1 creation;
} ClusterColdRelmapCreateInputV1;
/* Borrowed immutable plan values. Capture is visible only during pass-1;
 * step lookup only after seal and for the exact original merged step. Neither
 * getter performs execution or makes a saved observation current. */
extern const ClusterColdRelmapCreateInputV1 *cluster_cold_plan_relmap_create_captured_v1(
	const ClusterColdPlanV1 *, uint32 participant, const ClusterColdRecordV1 *);
extern const ClusterColdRelmapCreateInputV1 *cluster_cold_plan_relmap_create_step_v1(
	const ClusterColdPlanV1 *, const ClusterColdStepV1 *);

/* Original owner pin plus a complete decoded WAL record. The owner supplies
 * its actual FullXid/era and pin generation, never an epoch inferred from WAL.
 * Managed UPDATE_V2 additionally requires file_identity independently chosen
 * by the original control owner, rechecked with the whole source/episode
 * before/after use. Only the recovery carrier accepts that mode; the complete
 * intent provides both images and cannot borrow history from current files.
 * Old UPDATE plus a managed file_identity is refused, without fallback.
 * owner.wal_end must be zero: the producer takes the actual record end.
 * All pointers are borrowed through prepare; the resulting declaration owns
 * copied values and retains only the original directory/lock pointers. */
typedef struct ClusterColdRelmapWalV1 {
	uint32 participant;
	ClusterRelmapV2Namespace identity;
	uint64 generation;
	ClusterRelmapV2Owner owner;
	ClusterRecoveryFileIdentityV2 file_identity;
	struct ClusterRelmapRetentionDirectory *retention;
	struct LWLock *retention_lock;
	struct XLogReaderState *reader;
} ClusterColdRelmapWalV1;

/* Saved pass-2 input, not a current physical/pin/terminal certificate. Values
 * are copied; directory/lock stay borrowed from this exact original plan.
 * They must not outlive the original Start and its reverse cleanup. */
typedef struct ClusterColdRelmapReplayReceiptV1 {
	uint32 count, index;
	ClusterColdRelmapInputV1 input;
} ClusterColdRelmapReplayReceiptV1;

/* Local immutable receipt checks only, including the complete batch and
 * original selected source/cut. UINT32_MAX means invalid/incomplete; zero
 * means no declared participant. No replay-window check, I/O, acquire,
 * cancellation, source revalidation or new lifetime/retention grant. */
/* Pending-only component for the original owner's conjunction with independent
 * creation readiness, ACTIVE census and original effects/source/fence gates.
 * Zero counts pending obligations only; it never waives creation. Count is
 * immutable receipt/metadata inspection, not a current physical certificate.
 * Readiness uses original sources, sealed SIDE, pins and complete staged pairs;
 * entered failure/ERROR is sticky and retains all original protection/debt.
 * Neither API publishes, transfers pins or grants terminal/lifetime authority.
 * The older ready/count/input APIs continue to reject every creation plan. */
extern uint32 cluster_cold_typed_relmap_pending_count_v1(const ClusterColdTypedV1 *typed);
extern bool cluster_cold_typed_relmap_pending_ready_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence);
/* Same by-value replay receipt, restricted to pending inputs. Invalid,
 * incomplete, empty and out-of-range inputs return the original zero value;
 * no empty value is a terminal or creation qualification. */
extern ClusterColdRelmapReplayReceiptV1 cluster_cold_typed_relmap_pending_input_v1(
	const ClusterColdTypedV1 *typed, uint32 index);
extern uint32 cluster_cold_typed_relmap_replay_count_v1(const ClusterColdTypedV1 *typed);
extern ClusterColdRelmapReplayReceiptV1 cluster_cold_typed_relmap_replay_input_v1(
	const ClusterColdTypedV1 *typed, uint32 index);

/* Recheck the complete saved staging batch under the same declared Start,
 * after pass-2's window has ended. Requires Startup, no critical section or
 * caller-held LWLocks and the original namespace X. Whole-batch saved values,
 * SIDE and original pins precede file I/O; both complete physical copies and
 * the same inputs/pins/Start are checked before returning. Scratch uses the
 * original plan budget. Entered refusal/ERROR revokes the original episode
 * and keeps its plan, FD, pins and debt; no retry, rewrite or cleanup follows.
 * Success is a current staging observation only, not terminal/era/lifetime
 * qualification, a reusable certificate, COMPLETE or a release permission. */
extern bool cluster_cold_relmap_replay_recheck_v1(const struct ClusterRecoveryStartV1 *start);

/* Same staging recheck, for a nonempty pending component in a mixed plan.
 * Zero pending still refuses; the original owner must separately handle that
 * absence and creation_ready, never replace it with an empty terminal receipt. */
extern bool cluster_cold_relmap_pending_replay_recheck_v1(const struct ClusterRecoveryStartV1 *start);

/* Explicit original-source adapter before pass-1. Whole-batch validation of
 * exact unstaged pins precedes any mutation. Recheck and arm every original
 * pin with the actual WAL end before the first clean-pair I/O, outside the
 * retention lock. This conservatively prevents cancellation even when no
 * physical pending was written. Partial arm, later failure and plan destruction
 * retain those original pins/debt; no rollback or automatic retry follows.
 * Sources must be the original selected replay generations; the Startup
 * entry below brackets this call with original ROOT/fence revalidation.
 * Entered failure/ERROR poisons the plan, keeps all original pins/debt and
 * permits no retry. No retention qualification, COMPLETE or activation. */
extern ClusterColdDetailV1 cluster_cold_plan_relmap_from_wal_v1(ClusterColdPlanV1 *plan,
	const ClusterWalSourceRef *sources, uint32 replay_count,
	const ClusterColdRelmapWalV1 *inputs, uint32 count);

extern ClusterColdTypedV1 *cluster_cold_typed_prepare_relmap_wal_v1(
	struct ClusterRecoveryFencePlan *fence, uint16 own_thread, XLogRecPtr own_redo,
	const ClusterColdRelmapWalV1 *inputs, uint32 count);

extern ClusterColdDetailV1 cluster_cold_plan_relmap_declare_v1(ClusterColdPlanV1 *plan,
	const ClusterColdRelmapInputV1 *inputs, uint32 count);

/* Original source obligation, including declarations not reached yet.
 * Failure invalidation is sticky and cannot grant capture or execution. */
extern bool cluster_cold_plan_relmap_required_v1(const ClusterColdPlanV1 *plan,
	uint32 participant);
extern void cluster_cold_plan_relmap_invalidate_v1(ClusterColdPlanV1 *plan);

/* Borrowed read-only declaration only after this exact pass-1 record was
 * captured. Valid until plan destruction; no pin, execution or lifetime grant. */
extern const ClusterColdRelmapInputV1 *cluster_cold_plan_relmap_captured_v1(
	const ClusterColdPlanV1 *plan, uint32 participant, const ClusterColdRecordV1 *record);

/* Explicit original-owner input before pass-1. The ordinary prepare entry
 * supplies no declaration and retains the original structural refusal. */
extern ClusterColdTypedV1 *cluster_cold_typed_prepare_relmap_v1(
	struct ClusterRecoveryFencePlan *fence, uint16 own_thread, XLogRecPtr own_redo,
	const ClusterColdRelmapInputV1 *inputs, uint32 count);

/* Original scheduled position only. Requires the original executable source
 * bracket, complete sealed SIDE carrier and namespace X; uses the original
 * retained FullXid pin for stage.
 * Attempt is latched before the first current check or I/O. False/ERROR is
 * sticky, leaves both physical copies and every original pin/debt in place,
 * and permits no retry. A successful duplicate only checks the saved receipt
 * and complete staged pair; it never writes again. */
extern bool cluster_cold_typed_relmap_record_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence, const ClusterColdStepV1 *step,
	struct XLogReaderState *reader);

/* One conjunct at the original completion cut, not a completion setter.
 * Every declared input must have been captured and consumed; current source,
 * complete sealed SIDE declarations, exact original pins and staged pairs
 * are revalidated. No declaration
 * does not waive pass-1's original structural refusal. No cleanup/release. */
extern bool cluster_cold_typed_relmap_ready_v1(ClusterColdTypedV1 *typed,
	struct ClusterRecoveryFencePlan *fence);

#endif

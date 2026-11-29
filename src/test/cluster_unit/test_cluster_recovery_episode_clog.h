/*-------------------------------------------------------------------------
 * test_cluster_recovery_episode_clog.h
 *     Native CLOG fixture boundary for original recovery episode tests.
 *
 * Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 * IDENTIFICATION
 *     src/test/cluster_unit/test_cluster_recovery_episode_clog.h
 * NOTES
 *     The native fixture owns its private handle type. No native authority.
 *-------------------------------------------------------------------------
 */
#ifndef TEST_CLUSTER_RECOVERY_EPISODE_CLOG_H
#define TEST_CLUSTER_RECOVERY_EPISODE_CLOG_H
#include "access/clog.h"
#include "cluster/cluster_wal_inputs.h"
extern size_t test_episode_native_clog_bytes(void);
extern bool test_episode_native_clog_read(const ClusterRecoveryRelmapSourceV1 *source,
	uint64 full, ClusterRelmapClogBaseV1 *out, void **held);
extern void test_episode_native_clog_release(void **held);
extern void test_episode_native_clog_start(const char *root);
extern void test_episode_native_clog_stop(void);
/* NULL keeps the original fixture leaf; an opt-in guard is the caller's real
 * Startup owner, and disables the unrelated cold-scope fixture permission. */
extern void test_episode_native_clog_record_guard(
	bool (*current)(int, const XLogReaderState *));
extern void test_episode_native_clog_error(bool on);
extern int test_episode_native_clog_fd(void *held);
extern void test_episode_native_clog_redo(XLogReaderState *reader);
/* Fixture outcome through original CLOG storage, not XACT/TT authority. */
extern void test_episode_native_clog_set_committed(TransactionId xid);
extern void test_episode_native_clog_write_all(void);
extern void test_episode_native_clog_local_bounds(bool on, uint64 next, TransactionId oldest);
extern void test_episode_native_clog_advance_next(TransactionId xid);
extern void test_episode_native_clog_advance_oldest(TransactionId xid);
extern void test_episode_native_clog_discard_resident(void);
extern void test_episode_native_clog_discard_foreign(unsigned origin);
/* Actual cold native initialization; original episode authority is a fixture. */
extern bool test_episode_native_clog_full_apply(const ClusterRecoveryRelmapSourceV1 *source,
	const xl_clog_zeropage_full *birth);
/* Pre-EOR foreign native leaf, bracketed by the original Startup source owner.
 * The external cold authority is still controlled, never a relmap grant. */
extern bool test_episode_native_clog_cold_full_apply(const ClusterWalSourceRef *source,
	const xl_clog_zeropage_full *birth, bool (*current)(void *), void *arg);
/* Original replay callback, with faults after redo and before physical finish. */
/* Execute the complete original native callback. Faults occur only after
 * original redo, before its synchronous completion/readback. */
typedef struct TestEpisodeClogReplayStats {
	unsigned redos, touches, file_syncs, directory_syncs, file_writes;
	bool returned;
} TestEpisodeClogReplayStats;
extern void test_episode_native_clog_replay_timeline(XLogReaderState *reader,
	TimeLineID timeline, unsigned sync_fault, TestEpisodeClogReplayStats *stats);
extern void test_episode_native_clog_replay(XLogReaderState *reader,
	const ClusterRecoveryRelmapSourceV1 *source, unsigned sync_fault,
	TestEpisodeClogReplayStats *stats);
extern void test_episode_native_clog_replay_record(XLogReaderState *reader,
	TimeLineID timeline, unsigned sync_fault, TestEpisodeClogReplayStats *stats);
#endif

/* Native CLOG test bridge; no production interface.
 * Author: SqlRush <sqlrush@gmail.com> */
#ifndef TEST_CLUSTER_RELMAP_NATIVE_CLOG_H
#define TEST_CLUSTER_RELMAP_NATIVE_CLOG_H
#include "access/clog.h"
#include "cluster/cluster_relmap_terminal_internal.h"

typedef struct TestRelmapNativeClogStats {
	unsigned calls, file_syncs, directory_syncs;
	int open_fds, assertion_failed;
} TestRelmapNativeClogStats;

extern void test_relmap_native_clog_peer(bool create, int origin, XidStatus status);
void test_relmap_native_clog_founder(bool enter);
extern void test_relmap_native_clog_setup(const char *root, int origin, TransactionId xid,
										  XidStatus status, uint8 last_byte);
extern bool test_relmap_native_clog_read(int origin, TransactionId xid,
	ClusterClogNativeBaseV1 *out, sigjmp_buf *outer_stack, ClusterClogNativeBaseHandleV1 **held);
extern void test_relmap_native_clog_release(ClusterClogNativeBaseHandleV1 **held);
/* Faults: 1 missing,2 short,3 file sync,4 directory sync,5 directory ERROR,
 * 6 different last page byte,7 identical bytes in a distinct inode. Trigger at call0 before the physical census,
 * or immediately before the selected original native read. */
extern void test_relmap_native_clog_authorize(bool (*check)(int));
extern void test_relmap_native_clog_fault(unsigned fault, unsigned on_call);
extern TestRelmapNativeClogStats test_relmap_native_clog_stats(void);
extern TestRelmapNativeClogStats test_relmap_native_clog_done(void);

extern bool test_relmap_native_clog_seal(ClusterClogNativeBaseHandleV1 *held);
extern bool test_relmap_native_clog_current(ClusterClogNativeBaseHandleV1 *held);
extern void test_relmap_native_clog_mutate(bool begin);

extern void test_relmap_native_clog_reopen_same_fd(ClusterClogNativeBaseHandleV1 *held, bool cleanup);
extern void test_relmap_native_clog_reopen_fault(ClusterClogNativeBaseHandleV1 *held, unsigned fault);
extern bool test_relmap_native_clog_episode_read(int, TransactionId, ClusterClogNativeBaseV1 *,
	sigjmp_buf *, ClusterClogNativeBaseHandleV1 **, const ClusterRelmapTerminalEpisodeV1 *);
extern bool test_relmap_native_clog_episode_seal(ClusterClogNativeBaseHandleV1 *, const ClusterRelmapTerminalEpisodeV1 *);
#endif

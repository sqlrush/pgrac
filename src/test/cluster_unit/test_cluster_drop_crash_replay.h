/* Observation points for the selected cold-DROP callback. */
#ifndef TEST_CLUSTER_DROP_CRASH_REPLAY_H
#define TEST_CLUSTER_DROP_CRASH_REPLAY_H
#include "cluster/cluster_space_identity.h"

extern void drop_crash_replay_begin(const ClusterSpaceIdentityKey *key,
									const RelFileLocator *targets, unsigned count);
extern unsigned drop_crash_native_calls, drop_crash_sync_calls;
extern void drop_crash_before_delete(void);
#endif

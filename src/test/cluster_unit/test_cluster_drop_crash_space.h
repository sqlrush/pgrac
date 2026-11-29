#ifndef TEST_CLUSTER_DROP_CRASH_SPACE_H
#define TEST_CLUSTER_DROP_CRASH_SPACE_H

#include "cluster/cluster_space_recovery.h"

/* The child receives values only, then reopens the original SPACE file. */
typedef struct DropCrashSpaceRequest {
	ClusterSpaceIdentityKey key;
	XLogRecPtr retained_tail;
	ClusterSpaceColdSourceV1 source;
	uint8 payload[CLUSTER_SPACE_STRUCTURE_WAL_BYTES];
} DropCrashSpaceRequest;

extern bool drop_crash_space_program(const char *argv0);
extern void drop_crash_space_set_tail(XLogRecPtr tail);
extern bool drop_crash_space_seed(const ClusterSpaceStructureChange *drop, XLogRecPtr tail);
extern bool drop_crash_space_install(const RfSideOnlinePlanV1 *side, uint32 index);
extern bool drop_crash_space_already(const ClusterSpaceIdentityKey *key,
									 const ClusterSpaceRecoveryInput *input,
									 const ClusterSpaceColdSourceV1 *source);

#endif

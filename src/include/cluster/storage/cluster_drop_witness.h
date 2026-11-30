/* Durable evidence for an exclusive cold COMMIT retiring multiple SPACE forks. */
#ifndef CLUSTER_DROP_WITNESS_H
#define CLUSTER_DROP_WITNESS_H

#include "access/xlogdefs.h"

#ifdef USE_PGRAC_CLUSTER

typedef struct ClusterDropWitnessV1 {
	uint64 system_identifier;
	uint64 database_incarnation;
	uint8 storage_uuid[16];
	uint16 origin_thread;
	XLogRecPtr read_rec_ptr;
	XLogRecPtr end_rec_ptr;
	TransactionId xid;
	uint32 record_crc;
	uint32 count;
	const uint8 *payload; /* count sorted, distinct native SPACE tombstones */
} ClusterDropWitnessV1;

/* Return 1 only after checking the complete group against the durable file,
 * 0 for an absent name, -1 for conflicts and I/O errors. retired, if supplied,
 * has count entries and is updated only on a successful positive result. */
extern int cluster_drop_witness_probe(const ClusterDropWitnessV1 *group, bool *retired);
extern bool cluster_drop_witness_publish(const ClusterDropWitnessV1 *group);
extern bool cluster_drop_witness_retire(const ClusterDropWitnessV1 *group);

#endif
#endif

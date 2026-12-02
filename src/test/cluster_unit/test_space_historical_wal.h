#ifndef TEST_SPACE_HISTORICAL_WAL_H
#define TEST_SPACE_HISTORICAL_WAL_H

#include "cluster/cluster_space_reservation.h"

/* Construct a historical record with its original opaque tokens. Current
 * production accepts only forward edges. The two wire fields are LE64. */
static inline bool
historical_reservation_wal(const ClusterSpaceReservationChange *old, void *bytes, size_t length)
{
	ClusterSpaceReservationChange forward = *old;
	uint8 *wal = bytes;

	if (old->result_token == 0 || old->before_token == old->result_token)
		return false;
	forward.before_token = old->before_token == 0 ? 0 : 1;
	forward.result_token = 2;
	if (!cluster_space_reservation_wal_encode(&forward, wal, length))
		return false;
	for (int i = 0; i < 8; ++i) {
		wal[24 + i] = old->before_token >> (8 * i);
		wal[32 + i] = old->result_token >> (8 * i);
	}
	return true;
}

#endif

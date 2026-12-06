/*-------------------------------------------------------------------------
 *
 * cluster_pcm_wakeup.h
 *	  Notify local waiters of cluster state changes.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/include/cluster/cluster_pcm_wakeup.h
 *
 * NOTES
 *	  Wake process-local observers of a published cluster gate or epoch
 *	  change.
 *
 *-------------------------------------------------------------------------
 */
#ifndef CLUSTER_PCM_WAKEUP_H
#define CLUSTER_PCM_WAKEUP_H

#include "storage/proc.h"
#include "utils/wait_event.h"

static inline void
cluster_pcm_wake_registered_waiters(bool only_peer_observers)
{
	if (ProcGlobal == NULL || ProcGlobal->allProcs == NULL)
		return;
	/* Pair with registration before the waiter's final gate/epoch read. */
	pg_memory_barrier();
	for (uint32 i = 0; i < ProcGlobal->allProcCount; i++) {
		PGPROC *proc = &ProcGlobal->allProcs[i];
		uint32 event = *(volatile uint32 *)&proc->wait_event_info;

		if (only_peer_observers && event != WAIT_EVENT_PCM_PEER_OBSERVATION
			&& event != WAIT_EVENT_PCM_ACQUIRE_MATERIAL)
			continue;
		if (event == WAIT_EVENT_PCM_NATIVE_SLOT || event == WAIT_EVENT_PCM_S_BARRIER
			|| event == WAIT_EVENT_PCM_PRIOR_ROUND || event == WAIT_EVENT_PCM_NATIVE_CHANGE
			|| event == WAIT_EVENT_PCM_PEER_OBSERVATION || event == WAIT_EVENT_PCM_ACQUIRE_MATERIAL
			|| event == WAIT_EVENT_PCM_GRD_CAPACITY || event == WAIT_EVENT_PCM_COMPATIBLE_STATE_WAIT
			|| event == WAIT_EVENT_GCS_BLOCK_SHIP_WAIT
			|| event == WAIT_EVENT_GCS_BLOCK_INVALIDATE_ACK_WAIT
			|| event == WAIT_EVENT_GCS_BLOCK_RETRANSMIT_WAIT
			|| (event >= WAIT_EVENT_PCM_PEER_HELLO && event <= WAIT_EVENT_PCM_PEER_HELLO_LAST))
			SetLatch(&proc->procLatch);
	}
}
static inline void
cluster_pcm_wake_gate_waiters(void)
{
	cluster_pcm_wake_registered_waiters(false);
}

static inline void
cluster_pcm_wake_peer_observers(void)
{
	cluster_pcm_wake_registered_waiters(true);
}
#endif

/* Emit one record using the actual backend trace ABI in this build profile. */
#include "postgres.h"
#include "cluster/cluster_pcm_lock.h"

int
main(void)
{
	ResourceXTraceEvent e = {0};
	RelFileLocator locator = {1663, 5, 12345};

	InitBufferTag(&e.assertion.resource, &locator, MAIN_FORKNUM, 0);
	e.kind = RESOURCE_X_TRACE_RETIRE;
	e.detail = RESOURCE_X_PROOF_REMOTE_CARRIER;
	e.flags = 1 | RESOURCE_X_COMMON_FLAG_AUTHORITY_WITH_IMAGE | (PCM_STATE_X << 8);
	e.time_us = 31;
	e.formation = 71;
	e.master_session = 5;
	e.attempt = 9;
	e.base_generation = 21;
	e.final_generation = 22;
	e.value[0] = e.value[1] = 24;
	e.value[2] = 28;
	e.value[3] = 10;
	e.pid = 20;
	e.peer = 3;
	return fwrite(&e, sizeof(e), 1, stdout) != 1;
}

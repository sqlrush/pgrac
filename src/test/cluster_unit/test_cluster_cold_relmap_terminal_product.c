/* Original whole participant with isolated declared-plan/Start providers.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "test_cluster_cold_relmap_terminal_namespace.h"
#include "../../backend/cluster/cluster_cold_recovery_relmap.c"

/* Observe the exact receipt handoff for late-error injection. */
bool test_terminal_saved_native(const ClusterColdPlanV1 *plan);
bool test_terminal_saved_native(const ClusterColdPlanV1 *plan)
{
	const ColdRelmapTerminal *receipt = plan->relmap_terminal;
	return receipt != NULL && receipt->count != 0 && receipt->entries[0].native.held != NULL;
}

/* Hold the WAL frame (including its CRC) and every other digest input fixed. */
bool test_terminal_digest_binds_registration(const ClusterColdPlanV1 *plan, uint32 slot);
bool
test_terminal_digest_binds_registration(const ClusterColdPlanV1 *plan, uint32 slot)
{
	const ColdRelmapTerminal *original = plan->relmap_terminal;
	ColdRelmapTerminal *copy;
	Size bytes;
	bool changed;

	if (original == NULL || slot >= original->count)
		return false;
	bytes = relmap_terminal_bytes(original->count);
	copy = malloc(bytes);
	if (copy == NULL)
		return false;
	memcpy(copy, original, bytes);
	copy->entries[slot].input.input.file_identity.registration_generation++;
	changed = relmap_terminal_digest(copy)
		&& memcmp(original->digest, copy->digest, sizeof(copy->digest)) != 0;
	free(copy);
	return changed;
}

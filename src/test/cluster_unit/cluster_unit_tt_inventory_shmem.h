/* Single-process shared memory for the real local TT inventory. */
#ifndef CLUSTER_UNIT_TT_INVENTORY_SHMEM_H
#define CLUSTER_UNIT_TT_INVENTORY_SHMEM_H

#include "access/transam.h"
#include "cluster/cluster_tt_slot.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"

bool cluster_enabled = true;
TimestampTz PgStartTime = 100;
static void *inventory_memory;
static void (*on_inventory_acquire)(void);

void *
ShmemInitStruct(const char *name, Size size, bool *found)
{
	UT_ASSERT_EQ(strcmp(name, "ClusterTTSlotShmem"), 0);
	*found = inventory_memory != NULL;
	if (!*found)
		inventory_memory = calloc(1, size);
	return inventory_memory;
}

void
LWLockInitialize(LWLock *lock pg_attribute_unused(), int tranche pg_attribute_unused())
{}

bool
LWLockAcquire(LWLock *lock pg_attribute_unused(), LWLockMode mode pg_attribute_unused())
{
	if (on_inventory_acquire != NULL)
		on_inventory_acquire();
	return true;
}

void
LWLockRelease(LWLock *lock pg_attribute_unused())
{}

FullTransactionId
ReadNextFullTransactionId(void)
{
	return FullTransactionIdFromU64(500);
}

static void
reset_inventory_bank(void)
{
	free(inventory_memory);
	inventory_memory = NULL;
	cluster_tt_slot_shmem_init();
	cluster_tt_slot_confirm_clean_start(false, 0);
}

#endif

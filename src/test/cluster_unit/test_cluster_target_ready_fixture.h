/* Ordinary open-backend unit fixtures have no recovery or Phase 1 authority.
 * Author: SqlRush <sqlrush@gmail.com>
 * Copyright (c) 2026, pgrac contributors.
 */
#ifndef TEST_CLUSTER_TARGET_READY_FIXTURE_H
#define TEST_CLUSTER_TARGET_READY_FIXTURE_H

#include "cluster/cluster_semantic_activation.h"
#include "miscadmin.h"

ClusterNormalStartState
cluster_semantic_normal_start_state(void)
{
	return CLUSTER_NORMAL_START_TARGET_READY;
}

bool
cluster_semantic_activation_phase1_pristine(void)
{
	return false;
}

bool
cluster_semantic_activation_recovered_open_current(void)
{
	return false;
}

#endif

/*-------------------------------------------------------------------------
 *
 * test_page_producer_allocate.h
 *	  Supply a page allocation clock for producer tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_page_producer_allocate.h
 *
 * NOTES
 *	  Single-threaded clock adapter for page producer fixtures. The shared
 *	  counter and its CAS are exercised by test_cluster_space_token_clock.
 *
 *-------------------------------------------------------------------------
 */
#include "cluster/cluster_scn.h"

SCN
cluster_scn_allocate_page_token(SCN before)
{
	uint64 current = scn_local(cluster_scn_current());
	uint64 floor = scn_local(before);

	if (current >= SCN_WRAP_PANIC_THRESHOLD - 1
		|| (current < floor && floor >= SCN_WRAP_PANIC_THRESHOLD - 2))
		return InvalidScn;
	if (current < floor)
		cluster_scn_observe(before);
	return cluster_scn_advance();
}

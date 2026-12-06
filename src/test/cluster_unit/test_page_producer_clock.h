/*-------------------------------------------------------------------------
 *
 * test_page_producer_clock.h
 *	  Supply the node-zero page clock for producer tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_page_producer_clock.h
 *
 * NOTES
 *	  Node-zero clock for isolated producer consumers. The fixture owns
 *	  the current logical counter and retains its existing advance
 *	  assertions.
 *
 *-------------------------------------------------------------------------
 */
#include "cluster/cluster_scn.h"

SCN
cluster_scn_current(void)
{
	return TEST_PAGE_CLOCK;
}

void
cluster_scn_observe(SCN predecessor)
{
	if (scn_local(predecessor) >= TEST_PAGE_CLOCK)
		TEST_PAGE_CLOCK = scn_local(predecessor) + 1;
}
#include "test_page_producer_allocate.h"

#undef TEST_PAGE_CLOCK

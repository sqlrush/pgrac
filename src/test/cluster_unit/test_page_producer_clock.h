/* Node-zero clock for isolated producer consumers. The fixture owns the
 * current logical counter and retains its existing advance assertions. */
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

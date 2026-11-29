/* Configure the published stripe and reset the process-local latch between cases. */
#include "../../backend/cluster/cluster_xid_stripe_boot.c"

extern LWLock *clog_probe_reset_stripe(uint64 floor, bool published);

LWLock *
clog_probe_reset_stripe(uint64 floor, bool published)
{
	static ClusterXidStripeBootShmem boot;

	StripeBootShmem = &boot;
	boot.disk_state = published ? CLUSTER_XID_STRIPE_DISK_PUBLISHED : CLUSTER_XID_STRIPE_DISK_UNKNOWN;
	boot.floor_full = floor;
	stripe_latch_done = false;
	cluster_xid_stripe_latch_runtime(false, -1, InvalidFullTransactionId);
	return &boot.lock;
}

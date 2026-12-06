/*-------------------------------------------------------------------------
 * test_cluster_control_walr.c -- actual WALR wrappers and stable owners.
 * Portions Copyright (c) 2026, pgrac contributors
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * WALR bodies are extracted verbatim at build time. Stable owner/registry
 * objects are production C. Native lock, S1-S5 and transport remain explicit
 * fixture boundaries; this is not a network integration test.
 *-------------------------------------------------------------------------
 */
#define PGRAC_CONTROL_CF_EMBEDDED
#include "test_cluster_cf_enqueue.c"

static unsigned native_refs[MAX_LOCKMODES];
static LockAcquireResult native_result = LOCKACQUIRE_OK;
static bool native_two_actors;
static unsigned native_actor;
static unsigned actor_refs[2][MAX_LOCKMODES];

bool
errstart_cold(int elevel pg_attribute_unused(), const char *domain pg_attribute_unused())
{
	abort(); /* No FATAL/ERROR path is silently accepted. */
	return false;
}
int
errmsg_internal(const char *fmt pg_attribute_unused(), ...)
{
	return 0;
}
LockAcquireResult
LockAcquire(const LOCKTAG *tag, LOCKMODE mode, bool session pg_attribute_unused(), bool dontwait)
{
	UT_ASSERT_EQ(tag->locktag_type, LOCKTAG_USERLOCK);
	if (native_two_actors) {
		unsigned other = 1 - native_actor;
		UT_ASSERT(dontwait);
		if (actor_refs[other][ExclusiveLock] != 0
			|| (mode == ExclusiveLock && actor_refs[other][ShareLock] != 0))
			return LOCKACQUIRE_NOT_AVAIL;
	}
	if (native_result != LOCKACQUIRE_NOT_AVAIL) {
		native_refs[mode]++;
		if (native_two_actors)
			actor_refs[native_actor][mode]++;
	}
	return native_result;
}
bool
LockRelease(const LOCKTAG *tag, LOCKMODE mode, bool session pg_attribute_unused())
{
	UT_ASSERT_EQ(tag->locktag_type, LOCKTAG_USERLOCK);
	UT_ASSERT(native_refs[mode] > 0);
	if (native_refs[mode] == 0)
		return false;
	native_refs[mode]--;
	if (native_two_actors) {
		UT_ASSERT(actor_refs[native_actor][mode] > 0);
		actor_refs[native_actor][mode]--;
	}
	return true;
}
ClusterLockAcquireResult
cluster_lock_acquire_s7_cleanup(const ClusterLockAcquireRequest *request pg_attribute_unused())
{
	return CLUSTER_LOCK_ACQUIRE_OK_GRANTED;
}

#include "test_cluster_control_walr.inc"

static ClusterLockAcquireRequest
walr_fixture_request(void)
{
	ClusterLockAcquireRequest request = { 0 };

	request.resid.type = CLUSTER_WAL_RETENTION_RESID_TYPE;
	request.resid.lockmethodid = DEFAULT_LOCKMETHOD;
	request.resid.field1 = 2;
	request.lockmode = ShareLock;
	request.op = CLUSTER_LOCK_OP_REQUEST;
	request.dontwait = true;
	request.timeout_ms = 1;
	g_next_request_id++;
	g_seven_result = CLUSTER_LOCK_ACQUIRE_NEED_PG_NATIVE_LOCK;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_GRANTED;
	return request;
}

UT_TEST(native_s_is_kept_until_exact_retirement)
{
	ClusterLockAcquireRequest request = walr_fixture_request();

	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT(cluster_lock_owner_request_usable(&request));
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT(!cluster_lock_owner_request_usable(&request));
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
}

UT_TEST(failed_native_publication_keeps_only_owned_cleanup)
{
	ClusterLockAcquireRequest request = walr_fixture_request();
	ClusterControlRequestView view;
	uint32 cursor = 0;
	uint64 enumerated;
	unsigned abandoned = 0;

	g_s5_result = CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL;
	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	memset(&request, 0, sizeof(request));
	while (cluster_control_request_next(&cursor, &view)) {
		UT_ASSERT_EQ(view.state, CLUSTER_CONTROL_REQUEST_ABANDONED);
		abandoned++;
	}
	UT_ASSERT_EQ(abandoned, 1);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT_EQ(enumerated, 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&MyProc->cluster_grd_registered_count), 0);
}

UT_TEST(upgrade_uses_new_attempt_and_downgrade_keeps_confirmed_identity)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive, down;
	bool cleanup = false;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.lockmode = ExclusiveLock;
	exclusive.current_mode = ShareLock;
	exclusive.convert_old_request_id = share.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&exclusive, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT(!cleanup);
	UT_ASSERT(exclusive.request_id != share.request_id);
	UT_ASSERT_EQ(exclusive.control_owner_id, share.control_owner_id);
	UT_ASSERT(cluster_lock_owner_request_usable(&exclusive));
	UT_ASSERT(!cluster_lock_owner_request_usable(&share));
	UT_ASSERT(acknowledge_retirements());
	down = exclusive;
	down.lockmode = ShareLock;
	down.current_mode = ExclusiveLock;
	down.convert_old_request_id = 0;
	UT_ASSERT_EQ(walr_request_convert_actual(&down, exclusive.request_id, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT_EQ(down.request_id, exclusive.request_id);
	UT_ASSERT(!cluster_lock_owner_request_usable(&exclusive));
	UT_ASSERT(cluster_lock_owner_request_usable(&down));
	/* Mirror the actual pin consumer: remove temporary native X and S. */
	walr_native_lock_release_or_fatal(&exclusive);
	walr_native_lock_release_or_fatal(&down);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
	UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
}

UT_TEST(failed_upgrade_waits_for_restore_proof_before_old_pin_is_usable)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive;
	uint64 enumerated;
	bool cleanup;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.current_mode = ShareLock;
	exclusive.lockmode = ExclusiveLock;
	exclusive.convert_old_request_id = share.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_NOT_AVAIL;
	UT_ASSERT_EQ(walr_request_convert_actual(&exclusive, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT(!cleanup);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
	UT_ASSERT(!cluster_lock_owner_request_usable(&share));
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(cluster_lock_owner_request_usable(&share));
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
}

UT_TEST(failed_downgrade_never_reconstructs_x_and_keeps_native_refs_exact)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive, down;
	bool cleanup;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.current_mode = ShareLock;
	exclusive.lockmode = ExclusiveLock;
	exclusive.convert_old_request_id = share.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&exclusive, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	down = exclusive;
	down.lockmode = ShareLock;
	down.current_mode = ExclusiveLock;
	down.convert_old_request_id = 0;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_FAIL_TIMEOUT;
	UT_ASSERT_EQ(walr_request_convert_actual(&down, exclusive.request_id, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT(!cluster_lock_owner_request_usable(&exclusive));
	UT_ASSERT(!cluster_lock_owner_request_usable(&down));
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 1);
	UT_ASSERT_EQ(walr_request_release_actual(&exclusive), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&exclusive), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	/* Error cleanup drops the original pin's native S separately. */
	walr_native_lock_release_or_fatal(&share);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
}

UT_TEST(failed_upgrade_cross_cut_retires_x_before_redeclaring_known_s)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive;
	ClusterControlRequestView view;
	uint64 enumerated;
	uint32 cursor;
	bool cleanup;
	unsigned polls = owner_poll_count;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.current_mode = ShareLock;
	exclusive.lockmode = ExclusiveLock;
	exclusive.convert_old_request_id = share.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_NOT_AVAIL;
	UT_ASSERT_EQ(walr_request_convert_actual(&exclusive, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	owner_epoch++;
	owner_generation++;
	owner_rebuild_frozen = false;
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated));
	cursor = 0;
	while (cluster_control_request_next(&cursor, &view))
		if (view.mode == ExclusiveLock)
			UT_ASSERT_EQ(view.message.previous_request, share.request_id);
	/* LMON can run first: the new empty master cannot restore old S. */
	cursor = 0;
	while (cluster_control_request_next(&cursor, &view)) {
		ClusterControlRequestCut cut;
		ClusterControlRetireMessage reply;

		if (view.mode != ExclusiveLock)
			continue;
		control_cut(&cut);
		UT_ASSERT(cluster_control_request_claim(&view.handle, retire_driver, &cut, &reply));
		reply.verb = CLUSTER_CONTROL_RETIRE_INVALID;
		UT_ASSERT(cluster_control_request_ack(&reply, cut.master, retire_driver, &cut));
	}
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated)); /* No freeze, no reset. */
	owner_rebuild_frozen = true;
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated));
	cursor = 0;
	while (cluster_control_request_next(&cursor, &view))
		if (view.mode == ExclusiveLock)
			UT_ASSERT_EQ(view.message.previous_request, 0);
	UT_ASSERT_EQ(owner_poll_count, polls); /* No pretend S before X retirement. */
	UT_ASSERT(!cluster_lock_owner_request_usable(&share));
	UT_ASSERT(acknowledge_retirements());
	(void)cluster_lock_owners_redeclare(&enumerated);
	UT_ASSERT(!cluster_lock_owner_request_usable(&share));
	owner_reply = CLUSTER_GES_REDECLARE_CONFIRMED;
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated)); /* New S + old S debt. */
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(cluster_lock_owner_request_usable(&share));
	UT_ASSERT(cluster_lock_owner_request_refresh(&share));
	UT_ASSERT_EQ(share.holder.cluster_epoch, owner_epoch);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	owner_rebuild_frozen = false;
}

UT_TEST(rebound_x_downgrade_refreshes_the_stable_owners_identity)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive, down;
	ClusterLockAcquireResult result;
	uint64 enumerated, old_request;
	bool cleanup;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.current_mode = ShareLock;
	exclusive.lockmode = ExclusiveLock;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&exclusive, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated)); /* Consume old S at its cut. */
	owner_epoch++;
	owner_generation++;
	owner_reply = CLUSTER_GES_REDECLARE_CONFIRMED;
	UT_ASSERT(!cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(cluster_lock_owner_request_usable(&exclusive));
	old_request = exclusive.request_id;
	down = exclusive; /* Consumer still carries its pre-rebuild guard. */
	down.current_mode = ExclusiveLock;
	down.lockmode = ShareLock;
	down.convert_old_request_id = 0;
	UT_ASSERT_EQ(walr_request_convert_actual(&down, old_request + 1, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT(cluster_lock_owner_request_usable(&exclusive));
	result = walr_request_convert_actual(&down, old_request, &cleanup);
	UT_ASSERT_EQ(result, CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	if (result == CLUSTER_LOCK_ACQUIRE_OK_CONVERTED) {
		UT_ASSERT(down.request_id != old_request);
		UT_ASSERT_EQ(down.holder.cluster_epoch, owner_epoch);
		walr_native_lock_release_or_fatal(&exclusive);
		walr_native_lock_release_or_fatal(&down);
		UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_PENDING);
		UT_ASSERT(acknowledge_retirements());
		UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	} else {
		(void)walr_request_release_actual(&exclusive);
		UT_ASSERT(acknowledge_retirements());
		(void)walr_request_release_actual(&exclusive);
		walr_native_lock_release_or_fatal(&share);
	}
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
}

UT_TEST(error_in_upgrade_surrenders_both_remote_holds_without_native_leak)
{
	ClusterLockAcquireRequest share = walr_fixture_request(), exclusive;
	ClusterControlRequestView view;
	uint32 cursor = 0;
	bool cleanup;
	volatile bool caught = false;

	UT_ASSERT_EQ(walr_request_acquire_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	exclusive = share;
	exclusive.op = CLUSTER_LOCK_OP_CONVERT;
	exclusive.current_mode = ShareLock;
	exclusive.lockmode = ExclusiveLock;
	exclusive.convert_old_request_id = share.request_id;
	throw_during_install = true;
	PG_TRY();
	{
		(void)walr_request_convert_actual(&exclusive, 0, &cleanup);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	throw_during_install = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
	while (cluster_control_request_next(&cursor, &view)) {
		UT_ASSERT_EQ(view.state, CLUSTER_CONTROL_REQUEST_ABANDONED);
		UT_ASSERT_EQ(view.message.previous_request, 0);
	}
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&share), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
}

UT_TEST(two_recoverers_cannot_write_across_exclusive_completion)
{
	ClusterLockAcquireRequest a = walr_fixture_request(), b, x, down, newcomer;
	bool cleanup;
	unsigned published = 0, b_writes = 0;
	uint64 enumerated;
	/* Actual stable owners and WALR acquisition/conversion bodies, with an
	 * explicit two-process native-lock fixture. IR/DATA/ROOT are scheduling
	 * markers here; their consumer gates are tested by wal_retention/ROOT. */
	native_two_actors = true;
	native_actor = 0;
	memset(actor_refs, 0, sizeof(actor_refs));
	UT_ASSERT_EQ(walr_request_acquire_actual(&a), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	native_actor = 1;
	b = walr_fixture_request();
	UT_ASSERT_EQ(walr_request_acquire_actual(&b), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	/* A has confirmed IR release; B acquired IR using its earlier root read. */
	native_actor = 0;
	x = a;
	x.op = CLUSTER_LOCK_OP_CONVERT;
	x.current_mode = ShareLock;
	x.lockmode = ExclusiveLock;
	x.convert_old_request_id = a.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT(walr_request_convert_actual(&x, 0, &cleanup) != CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
	UT_ASSERT_EQ(published, 0);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT(cluster_lock_owner_request_usable(&a));
	native_actor = 1;
	UT_ASSERT(cluster_lock_owner_request_usable(&b));
	b_writes++; /* B can finish DATA while A's completion remains blocked. */
	UT_ASSERT_EQ(walr_request_release_actual(&b), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&b), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(!cluster_lock_owner_request_usable(&b));
	native_actor = 0;
	x = a;
	x.op = CLUSTER_LOCK_OP_CONVERT;
	x.current_mode = ShareLock;
	x.lockmode = ExclusiveLock;
	x.convert_old_request_id = a.request_id;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&x, 0, &cleanup), CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT(cluster_lock_owner_request_usable(&x));
	UT_ASSERT(acknowledge_retirements());
	native_actor = 1;
	newcomer = walr_fixture_request();
	UT_ASSERT(walr_request_acquire_actual(&newcomer) != CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(!cluster_lock_owner_request_usable(&newcomer));
	UT_ASSERT_EQ(actor_refs[1][ShareLock], 0);
	UT_ASSERT(acknowledge_retirements());
	native_actor = 0;
	UT_ASSERT(cluster_lock_owner_request_usable(&x));
	published++; /* CF/CAS/durable readback all occur inside this X interval. */
	UT_ASSERT_EQ(b_writes, 1);
	down = x;
	down.lockmode = ShareLock;
	down.current_mode = ExclusiveLock;
	down.convert_old_request_id = 0;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&down, x.request_id, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	walr_native_lock_release_or_fatal(&x);
	walr_native_lock_release_or_fatal(&down);
	UT_ASSERT_EQ(published, 1);
	UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&down), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock] + native_refs[ExclusiveLock], 0);
	native_two_actors = false;
}

UT_TEST(error_in_acquire_cannot_leave_an_unpublished_native_ref)
{
	ClusterLockAcquireRequest request = walr_fixture_request();
	volatile bool caught = false;
	uint64 enumerated;

	throw_during_install = true;
	PG_TRY();
	{
		(void)walr_request_acquire_actual(&request);
	}
	PG_CATCH();
	{
		caught = true;
	}
	PG_END_TRY();
	throw_during_install = false;
	UT_ASSERT(caught);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT(cluster_lock_owners_redeclare(&enumerated));
	UT_ASSERT_EQ(enumerated, 0);
}

UT_TEST(foreground_release_waits_but_lmon_never_waits_on_itself)
{
	ClusterLockAcquireRequest request = walr_fixture_request();
	unsigned before = owner_wait_calls;

	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	owner_clock_step = 1;
	owner_ack_on_wait = true;
	MyBackendType = B_BACKEND;
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(owner_wait_calls, before + 1);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	owner_ack_on_wait = false;
	owner_clock_step = 60000000;
	/* A missing ACK on LMON must return to its ordinary CONTROL loop. */
	MyBackendType = B_LMON;
	request = walr_fixture_request();
	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	before = owner_wait_calls;
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT_EQ(owner_wait_calls, before);
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	MyBackendType = B_INVALID;
}

UT_TEST(shared_nowait_keeps_transport_and_retirement_budget)
{
	ClusterLockAcquireRequest request = walr_fixture_request(), convert;
	ClusterLockAcquireResult released;
	unsigned before = owner_wait_calls;
	int saved_timeout = cluster_ges_request_timeout_ms;
	bool cleanup = false;

	cluster_ges_request_timeout_ms = 1000;
	MyBackendType = B_STARTUP;
	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT(request.dontwait);
	UT_ASSERT_EQ(request.timeout_ms, 0);
	/* A real registry ACK after the first scheduling turn; two milliseconds
	 * already elapse before WaitLatch. NOWAIT only rejects lock conflicts. */
	owner_clock_step = 2000;
	owner_ack_on_wait = true;
	released = walr_request_release_actual(&request);
	UT_ASSERT_EQ(released, CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(owner_wait_calls, before + 1);
	if (released != CLUSTER_LOCK_ACQUIRE_OK_GRANTED) {
		UT_ASSERT(acknowledge_retirements());
		UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	}
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	owner_ack_on_wait = false;

	request = walr_fixture_request();
	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	convert = request;
	convert.op = CLUSTER_LOCK_OP_CONVERT;
	convert.current_mode = ShareLock;
	convert.lockmode = ExclusiveLock;
	convert.convert_old_request_id = request.request_id;
	convert.timeout_ms = 1; /* Existing manual conversion producers. */
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_CONVERTED;
	UT_ASSERT_EQ(walr_request_convert_actual(&convert, 0, &cleanup),
				 CLUSTER_LOCK_ACQUIRE_OK_CONVERTED);
	UT_ASSERT(!cleanup && convert.dontwait);
	UT_ASSERT_EQ(convert.timeout_ms, 0);
	UT_ASSERT(acknowledge_retirements());
	/* Exhausting the configured exchange budget is still not retirement. */
	cluster_ges_request_timeout_ms = 1;
	before = owner_wait_calls;
	UT_ASSERT_EQ(walr_request_release_actual(&convert), CLUSTER_LOCK_ACQUIRE_PENDING);
	UT_ASSERT_EQ(owner_wait_calls, before);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 1);
	UT_ASSERT(!cluster_lock_owner_request_usable(&convert));
	UT_ASSERT(acknowledge_retirements());
	UT_ASSERT_EQ(walr_request_release_actual(&convert), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	walr_native_lock_release_or_fatal(&request);
	UT_ASSERT_EQ(native_refs[ExclusiveLock], 0);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	cluster_ges_request_timeout_ms = saved_timeout;
	owner_clock_step = 60000000;
	MyBackendType = B_INVALID;
}

UT_TEST(startup_shutdown_interrupts_retirement_without_forgetting_owner)
{
	int saved_timeout = cluster_ges_request_timeout_ms;

	for (int perpetual = 0; perpetual < 2; perpetual++) {
		ClusterLockAcquireRequest request = walr_fixture_request();
		volatile bool exited = false;
		unsigned before = owner_wait_calls;

		cluster_ges_request_timeout_ms = perpetual ? -1 : 60000;
		MyBackendType = B_STARTUP;
		MyAuxProcType = StartupProcess;
		UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
		owner_clock_step = 1;
		owner_shutdown_on_wait = 2;
		startup_fixture_armed = true;
		if (sigsetjmp(startup_fixture_exit, 1) == 0)
			(void)walr_request_release_actual(&request);
		else
			exited = true;
		UT_ASSERT(exited);
		UT_ASSERT_EQ(startup_fixture_exit_code, 1);
		UT_ASSERT_EQ(owner_wait_calls, before + 1);
		UT_ASSERT_EQ(native_refs[ShareLock], 1);
		UT_ASSERT(!cluster_lock_owner_request_usable(&request));
		if (exited) {
			/* proc_exit cleanup must poll, never recursively consume Startup's
			 * still-set shutdown flag or wait for a peer that may have exited. */
			before = owner_wait_calls;
			UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_PENDING);
			UT_ASSERT_EQ(owner_wait_calls, before);
			UT_ASSERT_EQ(native_refs[ShareLock], 1);
			UT_ASSERT(acknowledge_retirements());
			proc_exit_inprogress = false;
			shutdown_requested = false;
			UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
		}
		startup_fixture_armed = false;
		owner_shutdown_on_wait = 0;
		proc_exit_inprogress = false;
		shutdown_requested = false;
	}
	owner_clock_step = 60000000;
	cluster_ges_request_timeout_ms = saved_timeout;
	MyBackendType = B_INVALID;
	MyAuxProcType = NotAnAuxProcess;
}

/* Original background-writer safe point between its last IO and WaitLatch. */
static void
bgwriter_before_sleep(void)
{
#define cluster_wal_cut_consume_completion_v1() false
#define cluster_pi_writeback_bgwriter_needs_wakeup_v1() false
#define cluster_normal_stop_protocol_closed() false
#define SetLatch(latch) ((latch)->is_set = true)
#include "test_cluster_bgwriter_before_sleep.inc"
#undef SetLatch
#undef cluster_normal_stop_protocol_closed
#undef cluster_pi_writeback_bgwriter_needs_wakeup_v1
#undef cluster_wal_cut_consume_completion_v1
}

/* The producer executes the original master/cut/creator checks. Only the
 * kernel latch delivery and the local PGPROC array are supplied by the test. */
static PGPROC bg_procs[128];
static PROC_HDR bg_header;
static unsigned bg_ack_wakes;
#define ProcGlobal (&bg_header)
#define control_driver retire_driver
#define SetLatch(latch)                                                                            \
	do {                                                                                           \
		UT_ASSERT((latch) == MyLatch);                                                             \
		(latch)->is_set = true;                                                                    \
		bg_ack_wakes++;                                                                            \
	} while (0)
#include "test_cluster_bgwriter_retire_ack.inc"
#undef SetLatch
#undef control_driver
#undef ProcGlobal

static void
bgwriter_fixture_bind(const ClusterControlRequestCut *cut)
{
	MyBackendType = B_BG_WRITER;
	bg_header.allProcs = bg_procs;
	bg_header.allProcCount = lengthof(bg_procs);
	MyProc = &bg_procs[127];
	MyProc->pgprocno = 127;
	MyProc->pid = MyProcPid;
	MyLatch = &MyProc->procLatch;
	MyLatch->is_set = false;
	pg_atomic_init_u32(&MyProc->cluster_grd_registered_count, 0);
	pg_atomic_init_u64(&MyProc->cluster_grd_redeclare_acked, 0);
	pg_atomic_init_u64(&MyProc->cluster_grd_redeclare_acked_epoch, 0);
	cluster_node_id = 3;
	owner_epoch = cut->epoch;
	owner_routing_generation = cut->generation;
	owner_routing_master = cut->master;
	bg_ack_wakes = 0;
}

UT_TEST(bgwriter_consumes_only_its_confirmed_wal_retirement_before_sleep)
{
	ClusterLockAcquireRequest request = walr_fixture_request();
	ClusterControlRequestView view;
	ClusterControlRequestCut cut
		= { .epoch = 1, .generation = UINT64CONST(4294967297), .master = 1 };
	ClusterControlRetireMessage ack, wrong;
	ClusterControlRequestHandle ack_handle;
	uint32 cursor = 0;
	unsigned waits = owner_wait_calls;
	unsigned lmon_wakes_before;

	bgwriter_fixture_bind(&cut);
	g_next_request_id = 309476;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL;
	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	UT_ASSERT(cluster_control_request_next(&cursor, &view));
	UT_ASSERT_EQ(view.state, CLUSTER_CONTROL_REQUEST_ABANDONED);
	UT_ASSERT_EQ(view.message.key.resid.field1, 2);
	UT_ASSERT_EQ(view.message.key.holder.node_id, 3);
	UT_ASSERT_EQ(view.message.key.holder.procno, 127);
	UT_ASSERT_EQ(view.message.key.holder.request_id, 309476);
	UT_ASSERT_EQ(view.owner.pid, 12037);
	ack_handle = view.handle;
	UT_ASSERT(cluster_control_request_claim(&view.handle, retire_driver, &cut, &ack));
	ack.verb = CLUSTER_CONTROL_RETIRED;
	wrong = ack;
	wrong.exchange_id++;
	control_receive_ack(&wrong, cut.master);
	UT_ASSERT_EQ(bg_ack_wakes, 0);
	bgwriter_before_sleep();
	UT_ASSERT(!cluster_control_request_empty());
	control_receive_ack(&ack, cut.master);
	UT_ASSERT_EQ(bg_ack_wakes, 1);
	UT_ASSERT(MyLatch->is_set);
	UT_ASSERT(cluster_control_request_snapshot(&ack_handle, &view));
	UT_ASSERT_EQ(view.state, CLUSTER_CONTROL_REQUEST_TERMINAL);

	/* A stale routing cut cannot discharge even a matching terminal ACK. */
	owner_routing_generation++;
	lmon_wakes_before = owner_lmon_empty_wakes;
	bgwriter_before_sleep();
	UT_ASSERT(!cluster_control_request_empty());
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before);
	owner_routing_generation--;
	bgwriter_before_sleep();
	UT_ASSERT(cluster_control_request_empty());
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before + 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&MyProc->cluster_grd_registered_count), 0);
	UT_ASSERT_EQ(owner_wait_calls, waits);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
	/* Keep subsequent tests isolated when running against an unpatched tree. */
	if (!cluster_control_request_empty())
		cluster_lock_owners_service_poll();
}

UT_TEST(bgwriter_preserves_returned_wal_guard_and_its_native_ref)
{
	ClusterLockAcquireRequest request = walr_fixture_request();

	UT_ASSERT_EQ(walr_request_acquire_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	bgwriter_before_sleep();
	UT_ASSERT(cluster_lock_owner_request_usable(&request));
	UT_ASSERT(!cluster_control_request_empty());
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_PENDING);
	bgwriter_before_sleep();
	UT_ASSERT(!cluster_control_request_empty());
	UT_ASSERT(acknowledge_retirements());
	bgwriter_before_sleep();
	/* The retiring guard still owns its native USERLOCK until the actual
	 * WALR caller releases it. Only its confirmed remote receipt is gone. */
	UT_ASSERT(cluster_control_request_empty());
	UT_ASSERT_EQ(native_refs[ShareLock], 1);
	UT_ASSERT_EQ(walr_request_release_actual(&request), CLUSTER_LOCK_ACQUIRE_OK_GRANTED);
	UT_ASSERT_EQ(native_refs[ShareLock], 0);
}

UT_TEST(bgwriter_consumes_only_confirmed_retiring_cf_before_sleep)
{
	ClusterControlRequestCut cut
		= { .epoch = 1, .generation = UINT64CONST(4294967297), .master = 1 };
	ClusterControlRequestView view;
	ClusterControlRetireMessage ack;
	uint32 cursor = 0;
	unsigned lmon_wakes_before;

	bgwriter_fixture_bind(&cut);
	g_next_request_id = 309500;
	g_seven_result = CLUSTER_LOCK_ACQUIRE_OK_GRANTED;
	g_s5_result = CLUSTER_LOCK_ACQUIRE_OK_GRANTED;
	UT_ASSERT(cluster_cf_lock(ShareLock));
	UT_ASSERT(cluster_cf_held(ShareLock));
	UT_ASSERT(cluster_cf_held_is_usable(ShareLock));
	/* Usable CF hold must survive the pre-sleep retirement poll. */
	bgwriter_before_sleep();
	UT_ASSERT(cluster_cf_held(ShareLock));
	UT_ASSERT(cluster_cf_held_is_usable(ShareLock));
	UT_ASSERT(!cluster_control_request_empty());

	/* Unconfirmed release leaves cf_hold_s retiring and non-usable. */
	UT_ASSERT_EQ(cluster_cf_unlock_confirmed(ShareLock), CLUSTER_CF_RELEASE_UNCONFIRMED);
	UT_ASSERT(cluster_cf_held(ShareLock));
	UT_ASSERT(!cluster_cf_held_is_usable(ShareLock));
	UT_ASSERT(cluster_control_request_next(&cursor, &view));
	UT_ASSERT_EQ(view.state, CLUSTER_CONTROL_REQUEST_ABANDONED);
	UT_ASSERT_EQ(view.message.key.holder.request_id, 309500);

	/* Still ABANDONED: pre-sleep poll must keep cf_hold_s and registry slot. */
	lmon_wakes_before = owner_lmon_empty_wakes;
	bgwriter_before_sleep();
	UT_ASSERT(cluster_cf_held(ShareLock));
	UT_ASSERT(!cluster_control_request_empty());
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before);

	/* Once confirmed TERMINAL at the current cut, pre-sleep poll retires CF,
	 * clears registered_count and wakes LMON because the registry emptied. */
	UT_ASSERT(cluster_control_request_claim(&view.handle, retire_driver, &cut, &ack));
	ack.verb = CLUSTER_CONTROL_RETIRED;
	control_receive_ack(&ack, cut.master);
	UT_ASSERT_EQ(bg_ack_wakes, 1);
	bgwriter_before_sleep();
	UT_ASSERT(!cluster_cf_held(ShareLock));
	UT_ASSERT(cluster_control_request_empty());
	UT_ASSERT_EQ(pg_atomic_read_u32(&MyProc->cluster_grd_registered_count), 0);
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before + 1);
	if (cluster_cf_held(ShareLock))
		cluster_cf_retirement_poll();
}

UT_TEST(forget_retiring_request_wakes_lmon_only_when_registry_empties)
{
	ClusterControlRequestCut cut
		= { .epoch = 1, .generation = UINT64CONST(4294967297), .master = 1 };
	ClusterLockAcquireRequest first = walr_fixture_request();
	ClusterLockAcquireRequest second = walr_fixture_request();
	ClusterControlRequestView views[2];
	ClusterControlRetireMessage ack;
	uint32 cursor = 0;
	unsigned found = 0;
	unsigned lmon_wakes_before;

	bgwriter_fixture_bind(&cut);
	g_s5_result = CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL;
	g_next_request_id = 309601;
	UT_ASSERT_EQ(walr_request_acquire_actual(&first), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	second.resid.field1 = 3;
	g_next_request_id = 309602;
	UT_ASSERT_EQ(walr_request_acquire_actual(&second), CLUSTER_LOCK_ACQUIRE_FAIL_INTERNAL);
	while (found < 2 && cluster_control_request_next(&cursor, &views[found]))
		found++;
	UT_ASSERT_EQ(found, 2);

	/* Acknowledge and consume only the first slot: registry is still non-empty,
	 * so forgetting it must not trigger the empty-registry LMON wakeup. */
	UT_ASSERT(cluster_control_request_claim(&views[0].handle, retire_driver, &cut, &ack));
	ack.verb = CLUSTER_CONTROL_RETIRED;
	control_receive_ack(&ack, cut.master);
	lmon_wakes_before = owner_lmon_empty_wakes;
	cluster_lock_owners_service_poll();
	UT_ASSERT(!cluster_control_request_empty());
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before);

	/* Acknowledge and consume the last remaining slot: registry becomes empty
	 * and LMON must be woken after the forget completes. */
	UT_ASSERT(cluster_control_request_claim(&views[1].handle, retire_driver, &cut, &ack));
	ack.verb = CLUSTER_CONTROL_RETIRED;
	control_receive_ack(&ack, cut.master);
	cluster_lock_owners_service_poll();
	UT_ASSERT(cluster_control_request_empty());
	UT_ASSERT_EQ(owner_lmon_empty_wakes, lmon_wakes_before + 1);
	UT_ASSERT_EQ(pg_atomic_read_u32(&MyProc->cluster_grd_registered_count), 0);
}

int
main(void)
{
	MyProcPid = 12037;
	owner_proc.pgprocno = 127;
	pg_atomic_init_u32(&owner_proc.cluster_grd_registered_count, 0);
	pg_atomic_init_u64(&owner_proc.cluster_grd_redeclare_acked, 0);
	pg_atomic_init_u64(&owner_proc.cluster_grd_redeclare_acked_epoch, 0);
	cluster_control_request_shmem_init();
	retire_driver = cluster_control_request_driver_start();
	cluster_shared_config = true;
	cluster_lock_owner_register_exit_hook();
	UT_PLAN(17);
	UT_RUN(native_s_is_kept_until_exact_retirement);
	UT_RUN(failed_native_publication_keeps_only_owned_cleanup);
	UT_RUN(upgrade_uses_new_attempt_and_downgrade_keeps_confirmed_identity);
	UT_RUN(failed_upgrade_waits_for_restore_proof_before_old_pin_is_usable);
	UT_RUN(failed_downgrade_never_reconstructs_x_and_keeps_native_refs_exact);
	UT_RUN(failed_upgrade_cross_cut_retires_x_before_redeclaring_known_s);
	UT_RUN(rebound_x_downgrade_refreshes_the_stable_owners_identity);
	UT_RUN(error_in_upgrade_surrenders_both_remote_holds_without_native_leak);
	UT_RUN(two_recoverers_cannot_write_across_exclusive_completion);
	UT_RUN(error_in_acquire_cannot_leave_an_unpublished_native_ref);
	UT_RUN(foreground_release_waits_but_lmon_never_waits_on_itself);
	UT_RUN(shared_nowait_keeps_transport_and_retirement_budget);
	UT_RUN(startup_shutdown_interrupts_retirement_without_forgetting_owner);
	MyBackendType = B_BG_WRITER;
	UT_RUN(bgwriter_preserves_returned_wal_guard_and_its_native_ref);
	UT_RUN(bgwriter_consumes_only_its_confirmed_wal_retirement_before_sleep);
	UT_RUN(bgwriter_consumes_only_confirmed_retiring_cf_before_sleep);
	UT_RUN(forget_retiring_request_wakes_lmon_only_when_registry_empties);
	UT_DONE();
	return ut_failed_count != 0;
}

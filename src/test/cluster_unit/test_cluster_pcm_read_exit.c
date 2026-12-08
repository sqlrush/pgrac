/* Native exit-hook registration around the first-read cleanup bracket.
 * Author: SqlRush <sqlrush@gmail.com>
 */
#include "postgres.h"
#include "cluster/cluster_gcs_block.h"
#include "cluster/cluster_gcs_block_dedup.h"
#include "cluster/cluster_ko.h"
#include "cluster/cluster_lock_owner.h"
#include "cluster/cluster_pi_writeback.h"
#include "cluster/cluster_clean_leave.h"
#include "utils/resowner.h"
#include "cluster/cluster_lmon.h"
#include "miscadmin.h"
#include "storage/buf_internals.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "utils/hsearch.h"

#undef printf
#undef fprintf
#include "unit_test.h"

UT_DEFINE_GLOBALS();

static sigjmp_buf fixture_error_stack;
static bool fixture_catching;
static void fixture_error(void) pg_attribute_noreturn();
static void
fixture_error(void)
{
	if (fixture_catching)
		siglongjmp(fixture_error_stack, 1);
	abort();
}
#undef ereport
#undef elog
#define ereport(level, rest) fixture_error()
#define elog(...) fixture_error()

/* The included ipc.c defines MAX_ON_EXITS, struct ONEXIT and the native stack. */
static bool atexit_callback_setup = true;
static bool dedup_backend_exit_hook_registered;
static void
atexit_callback(void)
{}

bool IsUnderPostmaster = true;
BackendId MyBackendId;
int cluster_node_id = 2;
PGPROC *MyProc;
int MyProcPid;
bool cluster_shared_config;
static int owner_inits, owner_exits, owner_wakes;
static ClusterControlRequestOwner exited_owner;
bool
cluster_control_request_owner_init(uint32 procno, int32 pid, ClusterControlRequestOwner *out)
{
	owner_inits++;
	out->incarnation = 719;
	out->procno = procno;
	out->pid = pid;
	return true;
}
void
cluster_control_request_owner_exit(const ClusterControlRequestOwner *owner)
{
	exited_owner = *owner;
	owner_exits++;
}
void
cluster_lmon_wakeup(void)
{
	owner_wakes++;
}
static PGPROC fixture_proc;
static BufferDescPadded fixture_buffers[1];
BufferDescPadded *BufferDescriptors = fixture_buffers;
static bool fixture_quiet;
static unsigned fixture_nacks, fixture_dedup_retirements;
static ClusterPcmReadGrantKey fixture_retired_key;

/* Hash allocation and transport are boundaries; callback selection, ledger
 * lifetime, native LIFO cancellation and startup wiring execute real bodies. */
typedef struct PrivateRefCountEntry {
	Buffer buffer;
	int32 refcount;
	ClusterKoCurrentAdmissionV3 ko_current;
} PrivateRefCountEntry;
static PrivateRefCountEntry PrivateRefCountArray[8];
static HTAB *PrivateRefCountHash;
static int fixture_hash;
HTAB *
hash_create(const char *name pg_attribute_unused(), long count pg_attribute_unused(),
			const HASHCTL *ctl pg_attribute_unused(), int flags pg_attribute_unused())
{
	return (HTAB *)&fixture_hash;
}
static void
cluster_bufmgr_pcm_x_writer_reset(void)
{}
static void
AtProcExit_Buffers(int code pg_attribute_unused(), Datum arg pg_attribute_unused())
{}
void
on_shmem_exit(pg_on_exit_callback callback, Datum arg)
{
	UT_ASSERT(callback == AtProcExit_Buffers);
	UT_ASSERT_EQ(arg, 0);
}
void
cluster_gcs_block_dedup_cleanup_on_backend_exit(uint32 node, int32 backend)
{
	UT_ASSERT_EQ(node, 2);
	UT_ASSERT_EQ(backend, 7);
	UT_ASSERT(MyProc != NULL);
	UT_ASSERT_EQ(fixture_nacks, 1);
	fixture_dedup_retirements++;
}
bool
cluster_gcs_block_read_source_quiesce(BufferDesc *buf, const ClusterPcmReadSource *source)
{
	UT_ASSERT(buf == &fixture_buffers[0].bufferdesc);
	UT_ASSERT_EQ(source->request_id, 41);
	UT_ASSERT(MyProc != NULL);
	return fixture_quiet;
}
static void
gcs_block_pending_s_notify(const ClusterPcmReadGrantKey *key, int master, bool installed)
{
	UT_ASSERT_EQ(master, 1);
	UT_ASSERT(!installed);
	fixture_retired_key = *key;
	fixture_nacks++;
}
void
ExceptionalCondition(const char *condition pg_attribute_unused(),
					 const char *file pg_attribute_unused(), int line pg_attribute_unused())
{
	abort();
}

static bool
gcs_first_fill_arm_slot(BufferDesc *buf pg_attribute_unused(),
						const ClusterPcmReadSource *source pg_attribute_unused())
{
	return true;
}
#define cluster_pcm_lock_check_shutdown_wait() fixture_error()
#define WaitLatch(...) (fixture_error(), 0)
#define ResetLatch(latch) ((void)0)
/* The identity-loading and notice/job bodies are boundaries here. The
 * actual service entry, both registration bodies and ipc.c stay native. */
static bool pi_data_callbacks, wb_callbacks, pi_pending, pi_stop;
static unsigned pi_releases;
static char pi_fixture;
static void *wb_shared = &pi_fixture, *wb_notice;
static bool wb_service_identity_wait(const BufferTag *tag, bool sleep);
bool (*cluster_pcm_identity_wait_service)(const BufferTag *, bool);
sigjmp_buf *PG_exception_stack;
ErrorContextCallback *error_context_stack;
void
pg_re_throw(void)
{
	abort();
}
static void
wb_exit(int code, Datum arg)
{}
static void
pi_data_exit(int code, Datum arg)
{}
static void
pi_data_resource_release(ResourceReleasePhase phase, bool commit, bool top, void *arg)
{}
static void
wb_resource_release(ResourceReleasePhase phase, bool commit, bool top, void *arg)
{}
void
RegisterResourceReleaseCallback(ResourceReleaseCallback callback, void *arg)
{
	UT_ASSERT(arg == NULL);
	UT_ASSERT(callback == wb_resource_release || callback == pi_data_resource_release);
	pi_releases++;
}
bool
cluster_normal_stop_requested(void)
{
	return pi_stop;
}
bool
cluster_bufmgr_pi_identity_read_pending_v1(void)
{
	return pi_pending;
}
#define SetLatch(latch) ((void)0)
#include "test_cluster_pcm_read_exit.inc"

static void
reset_fixture(void)
{
	before_shmem_exit_index = 0;
	lock_owner_exit_registered = false;
	cluster_shared_config = false;
	memset(&control_creator, 0, sizeof(control_creator));
	owner_inits = owner_exits = owner_wakes = 0;
	dedup_backend_exit_hook_registered = false;
	gcs_read_source_exit_registered = false;
	memset(gcs_read_source_attempts, 0, sizeof(gcs_read_source_attempts));
	memset(fixture_buffers, 0, sizeof(fixture_buffers));
	MyProc = &fixture_proc;
	MyBackendId = InvalidBackendId;
	fixture_catching = false;
	fixture_quiet = true;
	fixture_nacks = fixture_dedup_retirements = 0;
}
static ClusterPcmReadSource
make_source(void)
{
	ClusterPcmReadSource source = { 0 };
	source.tag.relNumber = 16392;
	source.tag.blockNum = 94;
	source.base_generation = 48;
	source.reservation_token = 49;
	source.request_id = 41;
	source.request_epoch = 3;
	source.master_node = 1;
	source.pending_s = true;
	return source;
}
static void
temporary_cleanup(int code pg_attribute_unused(), Datum arg pg_attribute_unused())
{}

UT_TEST(test_startup_installs_persistent_owners_before_backend_id)
{
	reset_fixture();
	InitBufferPoolAccess();
	UT_ASSERT_EQ(before_shmem_exit_index, 2);
	MyBackendId = 7;
	InitBufferPoolAccess();
	UT_ASSERT_EQ(before_shmem_exit_index, 2);
}

UT_TEST(test_first_source_does_not_displace_nested_native_cleanup)
{
	ClusterPcmReadSource source = make_source();
	volatile bool mismatch = false;
	reset_fixture();
	InitBufferPoolAccess();
	MyBackendId = 7;
	before_shmem_exit(temporary_cleanup, (Datum)1);
	before_shmem_exit(temporary_cleanup, (Datum)2);
	cluster_gcs_block_dedup_register_backend_exit_hook();
	UT_ASSERT(gcs_read_source_arm(&fixture_buffers[0].bufferdesc, &source));
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0) {
		cancel_before_shmem_exit(temporary_cleanup, (Datum)2);
		cancel_before_shmem_exit(temporary_cleanup, (Datum)1);
	} else
		mismatch = true;
	fixture_catching = false;
	UT_ASSERT(!mismatch);
	UT_ASSERT_EQ(before_shmem_exit_index, 2);
}

UT_TEST(test_exit_retires_exact_source_before_low_level_resources)
{
	ClusterPcmReadSource source = make_source();
	reset_fixture();
	InitBufferPoolAccess();
	MyBackendId = 7;
	UT_ASSERT(gcs_read_source_arm(&fixture_buffers[0].bufferdesc, &source));
	while (before_shmem_exit_index > 0) {
		struct ONEXIT hook = before_shmem_exit_list[--before_shmem_exit_index];
		hook.function(0, hook.arg);
	}
	UT_ASSERT_EQ(fixture_nacks, 1);
	UT_ASSERT_EQ(fixture_retired_key.request_id, 41);
	UT_ASSERT_EQ(fixture_retired_key.epoch, 3);
	UT_ASSERT_EQ(fixture_retired_key.requester_node, 2);
	UT_ASSERT_EQ(fixture_retired_key.backend_id, 7);
	UT_ASSERT(BufferTagsEqual(&fixture_retired_key.tag, &source.tag));
	UT_ASSERT(!gcs_read_source_attempts[0].used);
	UT_ASSERT_EQ(fixture_dedup_retirements, 1);
}

UT_TEST(test_unproven_delivery_retains_source_debt)
{
	ClusterPcmReadSource source = make_source();
	reset_fixture();
	InitBufferPoolAccess();
	MyBackendId = 7;
	fixture_quiet = false;
	UT_ASSERT(gcs_read_source_arm(&fixture_buffers[0].bufferdesc, &source));
	gcs_read_source_backend_exit(0, (Datum)0);
	UT_ASSERT_EQ(fixture_nacks, 0);
	UT_ASSERT(gcs_read_source_attempts[0].used);
}

UT_TEST(test_uninitialized_source_cannot_add_a_late_exit_owner)
{
	ClusterPcmReadSource source = make_source();
	volatile bool refused = false;
	reset_fixture();
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		(void)gcs_read_source_arm(&fixture_buffers[0].bufferdesc, &source);
	else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(refused);
	UT_ASSERT_EQ(before_shmem_exit_index, 0);
	UT_ASSERT(!gcs_read_source_attempts[0].used);
}

UT_TEST(test_auxiliary_exit_without_backend_id_has_no_dedup_identity)
{
	reset_fixture();
	InitBufferPoolAccess();
	while (before_shmem_exit_index > 0) {
		struct ONEXIT hook = before_shmem_exit_list[--before_shmem_exit_index];
		hook.function(0, hook.arg);
	}
	UT_ASSERT_EQ(fixture_nacks, 0);
	UT_ASSERT_EQ(fixture_dedup_retirements, 0);
}

/* A18 N3 background writer, seq 1: the first control-lock creator was
 * used between installation and normal cancellation of the resident guard. */
UT_TEST(test_first_control_owner_inside_resident_cleanup)
{
	const Datum read = (Datum)UINT64CONST(0xfffffb269cd8);
	volatile bool mismatch = false;
	int slots;
	reset_fixture();
	cluster_shared_config = true;
	MyProcPid = 17245;
	MyProc->pgprocno = 17;
	InitBufferPoolAccess();
	slots = before_shmem_exit_index;
	InitBufferPoolAccess();
	UT_ASSERT_EQ(before_shmem_exit_index, slots);
	UT_ASSERT_EQ(owner_inits, 0);
	/* Preserve older callbacks up to the recorded stack depth of twelve. */
	while (before_shmem_exit_index < 10)
		before_shmem_exit(temporary_cleanup, (Datum)0);
	before_shmem_exit(temporary_cleanup, read);
	UT_ASSERT(lock_owner_creator());
	UT_ASSERT(lock_owner_creator());
	UT_ASSERT_EQ(owner_inits, 1);
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		cancel_before_shmem_exit(temporary_cleanup, read);
	else
		mismatch = true;
	fixture_catching = false;
	UT_ASSERT(!mismatch);
	if (mismatch)
		return;
	while (before_shmem_exit_index > slots)
		cancel_before_shmem_exit(temporary_cleanup, (Datum)0);
	while (before_shmem_exit_index > 0) {
		struct ONEXIT entry = before_shmem_exit_list[--before_shmem_exit_index];
		entry.function(0, entry.arg);
	}
	UT_ASSERT_EQ(owner_exits, 1);
	UT_ASSERT_EQ(owner_wakes, 1);
	UT_ASSERT_EQ(exited_owner.pid, 17245);
	UT_ASSERT_EQ(exited_owner.procno, 17);
	UT_ASSERT_EQ(exited_owner.incarnation, 719);
}

UT_TEST(test_owner_without_startup_or_with_wrong_identity_is_refused)
{
	reset_fixture();
	MyProcPid = 17245;
	MyProc->pgprocno = 17;
	cluster_shared_config = true;
	UT_ASSERT(!lock_owner_creator());
	UT_ASSERT_EQ(owner_inits, 0);
	UT_ASSERT_EQ(before_shmem_exit_index, 0);
	InitBufferPoolAccess();
	UT_ASSERT(lock_owner_creator());
	MyProc->pgprocno++;
	UT_ASSERT(!lock_owner_creator());
	MyProc->pgprocno--;
	MyProcPid++;
	UT_ASSERT(!lock_owner_creator());
	UT_ASSERT_EQ(owner_inits, 1);
}

UT_TEST(test_idle_owner_and_wrong_lifo_cancellation)
{
	volatile bool refused = false;
	reset_fixture();
	cluster_shared_config = true;
	InitBufferPoolAccess();
	before_shmem_exit(temporary_cleanup, (Datum)1);
	before_shmem_exit(temporary_cleanup, (Datum)2);
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		cancel_before_shmem_exit(temporary_cleanup, (Datum)1);
	else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(refused);
	cancel_before_shmem_exit(temporary_cleanup, (Datum)2);
	cancel_before_shmem_exit(temporary_cleanup, (Datum)1);
	while (before_shmem_exit_index > 0) {
		struct ONEXIT entry = before_shmem_exit_list[--before_shmem_exit_index];
		entry.function(0, entry.arg);
	}
	UT_ASSERT_EQ(owner_inits, 0);
	UT_ASSERT_EQ(owner_exits, 0);
	UT_ASSERT_EQ(owner_wakes, 0);
}

static bool
wb_service_identity_wait(const BufferTag *tag, bool sleep)
{
	wb_cleanup_register();
	cluster_pi_data_register_cleanup_v1();
	return true;
}

static bool fixture_pi_mismatch;

bool
cluster_bufmgr_pi_load_deferred_identity_v1(void)
{
	const Datum guard = (Datum)UINT64CONST(0xffffdee75558);

	before_shmem_exit(temporary_cleanup, guard);
	UT_ASSERT(cluster_pcm_identity_wait_service == wb_service_identity_wait);
	cluster_pcm_identity_wait_service(NULL, false);
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		cancel_before_shmem_exit(temporary_cleanup, guard);
	else
		fixture_pi_mismatch = true;
	fixture_catching = false;
	return false;
}

UT_TEST(test_deferred_space_read_arms_pi_owners_outside_resident_guard)
{
	reset_fixture();
	pi_data_callbacks = wb_callbacks = false;
	pi_releases = 0;
	fixture_pi_mismatch = false;
	MyProcPid = 3506;
	/* Nine older owners plus the resident guard and two lazy hooks
	 * reproduced the observed twelve-entry stack. */
	for (int i = 0; i < 9; i++)
		before_shmem_exit(temporary_cleanup, (Datum)i);
	pi_pending = false;
	pi_stop = false;
	cluster_pi_writeback_service_identity_v1();
	UT_ASSERT_EQ(before_shmem_exit_index, 9);
	pi_pending = true;
	pi_stop = true;
	cluster_pi_writeback_service_identity_v1();
	UT_ASSERT_EQ(before_shmem_exit_index, 9);
	pi_stop = false;
	cluster_pi_writeback_service_identity_v1();
	UT_ASSERT(!fixture_pi_mismatch);
	UT_ASSERT(cluster_pcm_identity_wait_service == NULL);
	if (fixture_pi_mismatch) {
		UT_ASSERT_EQ(before_shmem_exit_index, 12);
		UT_ASSERT(before_shmem_exit_list[11].function == pi_data_exit);
		UT_ASSERT_EQ(before_shmem_exit_list[11].arg, 0);
		return;
	}
	cluster_pi_writeback_service_identity_v1();
	UT_ASSERT(!fixture_pi_mismatch);
	UT_ASSERT_EQ(pi_releases, 2);
	UT_ASSERT_EQ(before_shmem_exit_index, 11);
	UT_ASSERT(before_shmem_exit_list[9].function == wb_exit);
	UT_ASSERT(before_shmem_exit_list[10].function == pi_data_exit);
}

UT_TEST(test_nested_before_shmem_exit_capacity_and_lifo_bounds)
{
	volatile bool refused;
	int base_slots;

	UT_ASSERT_EQ(MAX_ON_EXITS, 40);

	/* 30 nested registrations from empty stack, then full LIFO cancellation. */
	reset_fixture();
	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0) {
		for (int i = 0; i < 30; i++)
			before_shmem_exit(temporary_cleanup, (Datum)(i + 1));
	} else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(!refused);
	UT_ASSERT_EQ(before_shmem_exit_index, 30);

	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0) {
		for (int i = 29; i >= 0; i--)
			cancel_before_shmem_exit(temporary_cleanup, (Datum)(i + 1));
	} else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(!refused);
	UT_ASSERT_EQ(before_shmem_exit_index, 0);

	/* 30 nested guards on top of shared-config startup hooks (33 total). */
	reset_fixture();
	cluster_shared_config = true;
	InitBufferPoolAccess();
	base_slots = before_shmem_exit_index;
	UT_ASSERT_EQ(base_slots, 3);
	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0) {
		for (int i = 0; i < 30; i++)
			before_shmem_exit(temporary_cleanup, (Datum)(100 + i));
		for (int i = 29; i >= 0; i--)
			cancel_before_shmem_exit(temporary_cleanup, (Datum)(100 + i));
	} else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(!refused);
	UT_ASSERT_EQ(before_shmem_exit_index, base_slots);

	/* Out-of-order cancellation at depth 30 still fails closed, then LIFO drains. */
	reset_fixture();
	for (int i = 0; i < 30; i++)
		before_shmem_exit(temporary_cleanup, (Datum)(200 + i));
	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		cancel_before_shmem_exit(temporary_cleanup, (Datum)228);
	else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(refused);
	UT_ASSERT_EQ(before_shmem_exit_index, 30);
	for (int i = 29; i >= 0; i--)
		cancel_before_shmem_exit(temporary_cleanup, (Datum)(200 + i));
	UT_ASSERT_EQ(before_shmem_exit_index, 0);

	/* Full capacity (MAX_ON_EXITS) succeeds; one slot past capacity still fails closed. */
	reset_fixture();
	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0) {
		for (int i = 0; i < MAX_ON_EXITS; i++)
			before_shmem_exit(temporary_cleanup, (Datum)(300 + i));
	} else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(!refused);
	UT_ASSERT_EQ(before_shmem_exit_index, MAX_ON_EXITS);

	refused = false;
	fixture_catching = true;
	if (sigsetjmp(fixture_error_stack, 0) == 0)
		before_shmem_exit(temporary_cleanup, (Datum)(300 + MAX_ON_EXITS));
	else
		refused = true;
	fixture_catching = false;
	UT_ASSERT(refused);
	UT_ASSERT_EQ(before_shmem_exit_index, MAX_ON_EXITS);
	for (int i = MAX_ON_EXITS - 1; i >= 0; i--)
		cancel_before_shmem_exit(temporary_cleanup, (Datum)(300 + i));
	UT_ASSERT_EQ(before_shmem_exit_index, 0);
}

int
main(void)
{
	UT_PLAN(11);
	UT_RUN(test_startup_installs_persistent_owners_before_backend_id);
	UT_RUN(test_first_source_does_not_displace_nested_native_cleanup);
	UT_RUN(test_exit_retires_exact_source_before_low_level_resources);
	UT_RUN(test_unproven_delivery_retains_source_debt);
	UT_RUN(test_uninitialized_source_cannot_add_a_late_exit_owner);
	UT_RUN(test_auxiliary_exit_without_backend_id_has_no_dedup_identity);
	UT_RUN(test_first_control_owner_inside_resident_cleanup);
	UT_RUN(test_owner_without_startup_or_with_wrong_identity_is_refused);
	UT_RUN(test_idle_owner_and_wrong_lifo_cancellation);
	UT_RUN(test_deferred_space_read_arms_pi_owners_outside_resident_guard);
	UT_RUN(test_nested_before_shmem_exit_capacity_and_lifo_bounds);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

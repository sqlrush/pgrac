/*-------------------------------------------------------------------------
 *
 * test_cluster_resident_preserved.h
 *	  Exercise preservation of resident buffer images.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_resident_preserved.h
 *
 * NOTES
 *	  Exercise retained resident images through the original preservation
 *	  and pre-request entries. Fixtures publish the PI or settle the
 *	  original pair.
 *
 *-------------------------------------------------------------------------
 */
#include "port/pg_crc32c.h"

typedef struct ResidentCell {
	PiFixture pi;
	ClusterPcmOwnSnapshot base;
	ClusterPcmResourceXMasterState *state;
	struct StopPcmEntryLayout *entry;
	PGAlignedBlock resident;
} ResidentCell;

static bool
find_resident_seal(ResidentCell *c)
{
	unsigned char *memory = (unsigned char *)fake_pcm_header.data;
	Size off = offsetof(ClusterPcmResourceXMasterState, pi_carrier)
			   + offsetof(ClusterPcmResourceXPiCarrier, completed);
	/* Locate the real sealed state in the fixture's shared allocation. */
	for (Size i = 0; i + sizeof(*c->state) <= fake_pcm_header_requested_size;
		 i += MAXIMUM_ALIGNOF) {
		ClusterPcmResourceXMasterState *candidate = (ClusterPcmResourceXMasterState *)(memory + i);
		if (memcmp(memory + i + off, &c->base, sizeof(c->base)) == 0
			&& candidate->holder_image.valid == RESOURCE_X_HOLDER_LOCAL_PI
			&& candidate->binding_generation == c->pi.local.binding_generation) {
			c->state = candidate;
			break;
		}
	}
	return c->state != NULL;
}

static bool
setup_cell(ResidentCell *c, bool pair)
{
	if (pair) {
		ResourceXIntentSlot ack;
		if (!pi_resident_quiet(&c->pi, &c->base, &ack)
			|| !cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&ack, true,
																			  ++fake_pcm_clock_us))
			return false;
		c->state = c->pi.source.m.state;
	} else {
		if (!pi_bodyless_start(&c->pi, &c->base)
			|| cluster_pcm_lock_resource_x_resident_image_preserved_exact(&c->base,
																		  c->pi.source.page.data)
				   != RESOURCE_X_APPLY_APPLIED)
			return false;
		if (!find_resident_seal(c))
			return false;
	}
	c->resident = c->pi.source.page;
	c->entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	return c->state->pi_carrier.pi_refs == 1 && c->state->pi_carrier.transport_refs == 0;
}

/* Install a retained, independently owned endpoint. The carrier continues to
 * own its original source references. Contradictions use the same record key. */
static void
set_endpoint(ResidentCell *c, bool first, bool conflict)
{
	ClusterPageWalBindingV1 value = first ? c->pi.first : c->pi.last;
	ClusterPageWalRefV1 *slot = first ? &c->entry->local_pi_first : &c->entry->local_pi_last;
	ClusterPageWalRefV1 new_ref = { 0 };
	if (conflict)
		value.record_crc ^= 1;
	else {
		value.record_start = first ? 60 : 92;
		value.record_end = first ? 68 : 98;
		value.version.mutation_token = first ? 60 : 75;
	}
	UT_ASSERT(cluster_page_wal_ref_retain_v1(&value, &new_ref));
	UT_ASSERT(cluster_page_wal_ref_release_v1(slot));
	*slot = new_ref;
	c->entry->local_pi_revision++;
}

static void
foreign_seal(ResidentCell *c, bool corrupt)
{
	ClusterPcmResourceXLocalPiBody body;
	ClusterPcmResourceXPiCarrier *carrier = &c->state->pi_carrier;
	pg_crc32c crc;
	ClusterPageDataTargetV1 disk = { 0 };
	uint64 carrier_revision;
	bool needs_space_image = true;
	memcpy(&body, c->state->holder_image.payload, sizeof(body));
	body.version = 2;
	body.covered_local_revision = 0;
	body.last.source.claim.identity.origin_node_id = 1;
	body.last.source.claim.identity.origin_thread_id = 2;
	body.last.source.claim.identity.origin_owner_incarnation = 71;
	UT_ASSERT(PageSetLSNOrigin(body.page, 1));
	memcpy(c->resident.data, body.page, BLCKSZ);
	body.crc = 0;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &body, sizeof(body));
	FIN_CRC32C(crc);
	body.crc = crc;
	carrier->foreign_image_revision = body.pi_revision;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &body.crc, sizeof(body.crc));
	COMP_CRC32C(crc, &carrier->foreign_image_revision, sizeof(carrier->foreign_image_revision));
	COMP_CRC32C(crc, &carrier->first, sizeof(carrier->first));
	COMP_CRC32C(crc, &carrier->last, sizeof(carrier->last));
	FIN_CRC32C(crc);
	carrier->image_crc = crc;
	if (corrupt)
		body.crc ^= 1;
	memcpy(c->state->holder_image.payload, &body, sizeof(body));
	/* Check the authenticated body independently of the preservation decision. */
	disk.identity = body.last.identity;
	disk.database_incarnation = body.last.source.claim.database_incarnation;
	disk.version = body.last.version;
	UT_ASSERT_EQ(disk.identity.forknum, MAIN_FORKNUM);
	UT_ASSERT_EQ(cluster_pcm_local_pi_data_admissible_v1(
					 &c->pi.local, &disk, false, &carrier_revision, NULL, &needs_space_image),
				 !corrupt);
	UT_ASSERT(!needs_space_image);
	UT_ASSERT_EQ(carrier_revision, corrupt ? 0 : carrier->pi_revision);
}

static void
resident_cell(int site, bool control)
{
	ResidentCell c = { 0 };
	ClusterPcmResourceXMasterState before;
	ClusterPcmLocalPiSnapshotV1 wal_before, wal_after;
	ResourceXApplyResult actual, expected = RESOURCE_X_APPLY_APPLIED;
	uint32 holders;
	bool pair = site >= 2210;
	bool may_rebind = false;

	if (!setup_cell(&c, pair)) {
		UT_ASSERT(false);
		return;
	}
	switch (site) {
	case 2205:
	case 2214:
		if (control) {
			c.base.reservation_token--;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		} else {
			c.base.generation += 2;
			c.base.reservation_token += 2;
			/* A valid ownership cycle can finish on the same page. */
			may_rebind = true;
		}
		break;
	case 2206:
	case 2207:
	case 2215:
	case 2216:
		set_endpoint(&c, site == 2206 || site == 2215, control);
		if (control)
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		break;
	case 2208:
		foreign_seal(&c, control);
		if (control)
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		break;
	case 2209:
	case 2213:
		if (control) {
			/* For a standard MAIN page this is free space. */
			c.resident.data[SizeOfPageHeaderData + 8] ^= 1;
		} else {
			c.resident.data[offsetof(PageHeaderData, pd_prune_xid)] ^= 1;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		}
		break;
	case 2210:
		if (!control) {
			c.state->pi_carrier.pi_refs = 2;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		}
		break;
	case 2212:
		if (!control) {
			c.state->holder_image.payload[c.state->holder_image.payload_bytes - 1] ^= 1;
			expected = RESOURCE_X_APPLY_RECOVERY_BLOCKED;
		}
		break;
	}
	before = *c.state;
	holders = pg_atomic_read_u32(&c.entry->pi_holders_bitmap);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(c.base.tag, &wal_before));
	actual = cluster_pcm_lock_resource_x_resident_image_preserved_layout(&c.base, c.resident.data,
																		 true, NULL);
	printf("# site=%d path=page result=%d expected=%d\n", site, actual, expected);
	UT_ASSERT_EQ(actual, expected);
	if (!may_rebind || actual != RESOURCE_X_APPLY_APPLIED)
		UT_ASSERT(memcmp(&before, c.state, sizeof(before)) == 0);
	else {
		UT_ASSERT_EQ(c.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision);
		UT_ASSERT_EQ(c.state->pi_carrier.pi_refs, before.pi_carrier.pi_refs);
		UT_ASSERT_EQ(c.state->pi_carrier.transport_refs, 0);
		UT_ASSERT(memcmp(&before.pi_carrier.first, &c.state->pi_carrier.first,
						 sizeof(before.pi_carrier.first))
				  == 0);
		UT_ASSERT(memcmp(&before.pi_carrier.last, &c.state->pi_carrier.last,
						 sizeof(before.pi_carrier.last))
				  == 0);
	}
	UT_ASSERT_EQ(pg_atomic_read_u32(&c.entry->pi_holders_bitmap), holders);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(c.base.tag, &wal_after));
	UT_ASSERT(memcmp(&wal_before, &wal_after, sizeof(wal_before)) == 0);
	pi_end();
}

/* The actual descriptor binding and the independently retained WAL history
 * are separate inputs. Identical page bytes cannot mask a contradictory
 * checksum for the same source record. */
static void
resident_wal_cell(bool pair, bool conflict)
{
	ResidentCell c = { 0 };
	ClusterPageWalBindingV1 resident_wal;
	ClusterPcmResourceXMasterState before;
	ClusterPcmLocalPiSnapshotV1 wal_before, wal_after;
	uint32 holders;

	if (!setup_cell(&c, pair)) {
		UT_ASSERT(false);
		return;
	}
	resident_wal = c.pi.last;
	if (conflict)
		resident_wal.record_crc ^= 1;
	UT_ASSERT(cluster_page_wal_binding_matches_v1(
		&resident_wal, BufTagGetRelFileLocator(&c.base.tag), c.base.tag.forkNum,
		c.base.tag.blockNum, c.resident.data));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(c.base.tag, &wal_before));
	before = *c.state;
	holders = pg_atomic_read_u32(&c.entry->pi_holders_bitmap);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
					 &c.base, c.resident.data, true, &resident_wal),
				 conflict ? RESOURCE_X_APPLY_RECOVERY_BLOCKED : RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(memcmp(&before, c.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&c.entry->pi_holders_bitmap), holders);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(c.base.tag, &wal_after));
	UT_ASSERT(memcmp(&wal_before, &wal_after, sizeof(wal_before)) == 0);
	pi_end();
}

UT_TEST(local_live_wal_conflict)
{
	resident_wal_cell(false, true);
}
UT_TEST(local_live_wal_match)
{
	resident_wal_cell(false, false);
}
UT_TEST(pair_live_wal_conflict)
{
	resident_wal_cell(true, true);
}
UT_TEST(pair_live_wal_match)
{
	resident_wal_cell(true, false);
}

/* Metadata-only checks enter the ordinary resident request path. */
static void
metadata_cell(bool changed)
{
	ResidentCell c = { 0 };
	ResourceXBootstrapRoundAction action;
	if (!setup_cell(&c, true)) {
		UT_ASSERT(false);
		return;
	}
	if (changed) {
		c.base.generation += 2;
		c.base.reservation_token += 2;
	}
	action = pi_resident_round(&c.base);
	UT_ASSERT_EQ(action, changed ? RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE
								 : RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(c.entry->resource_x_bootstrap_round.highest_attempt_floor, changed ? 0 : 1);
	if (changed) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
						 &c.base, c.resident.data, true, &c.pi.last),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT_EQ(pi_resident_round(&c.base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
		UT_ASSERT_EQ(pi_resident_round(&c.base), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
		UT_ASSERT_EQ(c.entry->resource_x_bootstrap_round.highest_attempt_floor, 1);
	}
	UT_ASSERT_EQ(c.state->pi_carrier.pi_refs, 1);
	pi_end();
}

#define CELL(name, site, control)                                                                  \
	UT_TEST(name)                                                                                  \
	{                                                                                              \
		resident_cell(site, control);                                                              \
	}
CELL(local_fence_successor, 2205, false)
CELL(local_fence_backstep, 2205, true)
CELL(local_first_earlier, 2206, false)
CELL(local_first_corrupt, 2206, true)
CELL(local_last_earlier, 2207, false)
CELL(local_last_corrupt, 2207, true)
CELL(foreign_seal_equal, 2208, false)
CELL(foreign_seal_crc, 2208, true)
CELL(local_page_conflict, 2209, false)
CELL(local_page_free_space, 2209, true)
CELL(pair_duplicate_pi_ref, 2210, false)
CELL(pair_single_pi_ref, 2210, true)
CELL(pair_corrupt_image, 2212, false)
CELL(pair_valid_image, 2212, true)
CELL(pair_page_conflict, 2213, false)
CELL(pair_page_free_space, 2213, true)
CELL(pair_fence_successor, 2214, false)
CELL(pair_fence_backstep, 2214, true)
CELL(pair_first_earlier, 2215, false)
CELL(pair_first_corrupt, 2215, true)
CELL(pair_last_earlier, 2216, false)
CELL(pair_last_corrupt, 2216, true)
UT_TEST(metadata_fence_successor)
{
	metadata_cell(true);
}
UT_TEST(metadata_fence_current)
{
	metadata_cell(false);
}

UT_TEST(metadata_dispatch_requires_page_recheck)
{
	ResidentCell c = { 0 };
	ClusterPcmResourceXMasterState before;
	uint32 holders;

	if (!setup_cell(&c, true)) {
		UT_ASSERT(false);
		return;
	}
	UT_ASSERT_EQ(pi_resident_round(&c.base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	before = *c.state;
	holders = pg_atomic_read_u32(&c.entry->pi_holders_bitmap);
	c.resident.data[offsetof(PageHeaderData, pd_prune_xid)] ^= 1;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_layout(
					 &c.base, c.resident.data, true, NULL),
				 RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	UT_ASSERT(memcmp(&before, c.state, sizeof(before)) == 0);
	UT_ASSERT_EQ(pg_atomic_read_u32(&c.entry->pi_holders_bitmap), holders);
	UT_ASSERT_EQ(c.entry->resource_x_bootstrap_round.highest_attempt_floor, 1);
	pi_end();
}

static ResourceXDecodedFrame resident_settlement_event;
static uint64 resident_finished_at, resident_wait_deadline;

static void
resident_settle_at_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	struct StopPcmEntryLayout *entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];

	UT_ASSERT(cv == &entry->wait_cv && fake_cv_prepared_on == cv);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 1);
	UT_ASSERT_EQ(timeout, -1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	UT_ASSERT_EQ(clean_receive(&resident_settlement_event), RESOURCE_X_APPLY_APPLIED);
	resident_finished_at = fake_pcm_clock_us;
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
}

UT_TEST(resident_successor_waits_for_original_settlement_and_ack_events)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXAcquireRoundWait settlement, ack;
	struct StopPcmEntryLayout *entry;
	int sleeps;

	if (!pi_resident_remote(&f, &base)) {
		UT_ASSERT(false);
		return;
	}
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	base.generation++;
	base.reservation_token++;
	clean_send(&f.source.m.state->holder_status_intent.slot);
	clean_send(&f.source.m.state->holder_image_intent);
	resident_settlement_event = pi_resident_settlement(&f);
	UT_ASSERT_EQ(pi_resident_observe_domain(&base, 2, 777, &settlement),
				 RESOURCE_X_BOOTSTRAP_ROUND_BACKPRESSURE);
	UT_ASSERT_EQ(settlement.reason.id, 2214);
	sleeps = fake_cv_sleep_count;
	fake_cv_sleep_hook = resident_settle_at_sleep;
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &settlement, 0, NULL, NULL),
		RESOURCE_X_APPLY_REOBSERVE);
	fake_cv_sleep_hook = NULL;
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	UT_ASSERT_EQ(fake_pcm_clock_us, resident_finished_at);
	if (f.source.m.state->pi_carrier.transport_refs) {
		pi_end();
		return;
	}
	pi_prior_staged = clean_stage(&f.source.m.state->holder_status_intent.slot);
	UT_ASSERT_EQ(pi_resident_observe_domain(&base, 2, 777, &ack),
				 RESOURCE_X_BOOTSTRAP_ROUND_BACKPRESSURE);
	UT_ASSERT_EQ(ack.reason.id, 2214);
	/* The settlement completed before a second observer enrolled. The new ACK
	 * on the same entry must never be mistaken for the old transport owner. */
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &settlement, 0, NULL, NULL),
		RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 1);
	fake_cv_sleep_hook = pi_prior_ack_at_sleep;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &ack, 0, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	fake_cv_sleep_hook = NULL;
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 2);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &ack, 0, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 2);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 0);
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_REOBSERVE);
	pi_end();
}

static void
resident_page_ack_at_sleep(ConditionVariable *cv, long timeout, uint32 event)
{
	struct StopPcmEntryLayout *entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];

	UT_ASSERT(cv == &entry->wait_cv && fake_cv_prepared_on == cv);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 1);
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT_EQ(timeout, (resident_wait_deadline - fake_pcm_clock_us + 999) / 1000);
	fake_cv_watch = cv;
	fake_cv_watch_broadcasts = 0;
	UT_ASSERT(cluster_pcm_lock_resource_x_outbound_transport_complete_exact(&pi_prior_staged, true,
																			++fake_pcm_clock_us));
	UT_ASSERT(fake_cv_watch_broadcasts > 0);
	fake_cv_watch = NULL;
	resident_finished_at = fake_pcm_clock_us;
}

static void
resident_page_unrelated_broadcast(ConditionVariable *cv, long timeout, uint32 event)
{
	UT_ASSERT_EQ(event, WAIT_EVENT_PCM_PRIOR_ROUND);
	UT_ASSERT_EQ(timeout, (resident_wait_deadline - fake_pcm_clock_us + 999) / 1000);
	fake_pcm_clock_us += 1200;
	ConditionVariableBroadcast(cv);
	fake_cv_sleep_hook = resident_page_ack_at_sleep;
}

UT_TEST(resident_page_ACK_uses_original_deadline_and_rechecks_unrelated_broadcast)
{
	PiFixture f;
	ClusterPcmOwnSnapshot base;
	ResourceXAcquireRoundWait prior = { .formation = 17 };
	struct StopPcmEntryLayout *entry;
	int sleeps;

	if (!pi_resident_quiet(&f, &base, &pi_prior_staged)) {
		UT_ASSERT(false);
		return;
	}
	entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	base.generation++;
	base.reservation_token++;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_evidence(
					 &base, f.source.page.data, true, &f.last, NULL, &prior),
				 RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT_EQ(prior.reason.resident_event, RESOURCE_X_RESIDENT_PI_ACK);
	UT_ASSERT_EQ(prior.binding, entry->binding_generation);
	sleeps = fake_cv_sleep_count;
	resident_wait_deadline = fake_pcm_clock_us + UINT64_C(3111222);
	fake_cv_sleep_hook = resident_page_unrelated_broadcast;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_prior_wait(&base.tag, &prior,
																resident_wait_deadline, NULL, NULL),
				 RESOURCE_X_APPLY_REOBSERVE);
	fake_cv_sleep_hook = NULL;
	UT_ASSERT_EQ(fake_cv_sleep_count, sleeps + 2);
	UT_ASSERT_EQ(fake_pcm_clock_us, resident_finished_at);
	UT_ASSERT(!fake_cv_prepared);
	UT_ASSERT_EQ(pg_atomic_read_u32(&entry->wait_refcount), 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(f.source.m.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_resident_image_preserved_evidence(
					 &base, f.source.page.data, true, &f.last, NULL, &prior),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	UT_ASSERT_EQ(pi_resident_round(&base), RESOURCE_X_BOOTSTRAP_ROUND_WAIT);
	UT_ASSERT_EQ(entry->resource_x_bootstrap_round.highest_attempt_floor, 1);
	pi_end();
}

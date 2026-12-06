/*-------------------------------------------------------------------------
 *
 * test_cluster_pi_rebind_endpoints.h
 *	  Provide endpoints for past-image rebinding tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_pi_rebind_endpoints.h
 *
 * NOTES
 *	  A concrete history on one page. Each WAL mutation sets its own
 *	  persistent byte; replaying a prefix gives an independent oracle for
 *	  local coverage. The row with split endpoints is deliberate fault
 *	  injection. All normal intervals are installed through the product's
 *	  local WAL owner.
 *
 *-------------------------------------------------------------------------
 */
enum RebindPoint { PRIOR, FIRST, INSIDE, LAST, SUFFIX, INCOMING, FUTURE, POINT_COUNT };
enum RebindFault {
	CLEAN,
	NO_LOCAL,
	NO_FIRST,
	NO_LAST,
	NO_INPUT,
	EMPTY_INPUT,
	INPUT_CRC,
	LOCAL_FIRST_CRC,
	LOCAL_LAST_CRC,
	LOCAL_FIRST_ORIGIN,
	LOCAL_LAST_ORIGIN,
	INPUT_ORIGIN,
	INPUT_BYTES,
	INPUT_INCARNATION,
	EQUAL_DISTINCT_RECORD,
	INPUT_REUSES_RECORD
};
static const char *const point_name[]
	= { "prior", "first", "inside", "last", "suffix", "incoming", "future" };
static const char *const fault_name[] = { "ordered",
										  "no-local",
										  "no-first",
										  "no-last",
										  "no-input",
										  "empty-input",
										  "input-crc",
										  "local-first-crc",
										  "local-last-crc",
										  "local-first-origin",
										  "local-last-origin",
										  "input-origin",
										  "input-bytes",
										  "input-incarnation",
										  "equal-distinct-record",
										  "input-reuses-record" };

static void
rebind_history_page(PGAlignedBlock *page, const ClusterPageWalBindingV1 *binding, int through)
{
	PageHeader h = (PageHeader)page->data;

	memset(page, 0, sizeof(*page));
	h->pd_lower = SizeOfPageHeaderData;
	h->pd_upper = BLCKSZ - MAXALIGN(POINT_COUNT);
	h->pd_special = BLCKSZ;
	h->pd_pagesize_version = BLCKSZ | PG_PAGE_LAYOUT_VERSION;
	for (int i = 0; i <= through; ++i)
		page->data[h->pd_upper + i] = (char)(i + 1);
	h->pd_block_scn = binding->version.mutation_token;
	PageXLogRecPtrSet(h->pd_lsn, binding->record_end);
	UT_ASSERT(PageSetLSNOrigin(page->data, binding->source.claim.identity.origin_node_id));
}

static void
rebind_endpoint_cell(int a, int z, bool newer, enum RebindFault fault, BlockNumber block)
{
	ResidentCell c = { 0 };
	ClusterPcmOwnSnapshot *base = &c.base;
	BufferTag tag = make_tag(block);
	ClusterPageWalBindingV1 wal[POINT_COUNT], seed, local_first, local_last, live, empty = { 0 };
	ClusterPcmResourceXMasterState before;
	ClusterPcmResourceXLocalPiBody oldbody, body;
	ClusterPcmLocalPiSnapshotV1 local, after;
	ClusterPageWalRefV1 first_ref, last_ref;
	ClusterPageWalBindingV1 retained, old_retained;
	ClusterWriterFailure cause = { 0 };
	const ClusterPageWalBindingV1 *input = &live;
	SCN ticks[] = { 60, 70, 75, 80, 85, 90, 95 };
	int tip = newer ? INCOMING : LAST;
	static const struct {
		BlockNumber block;
		SCN local, sealed;
	} observations[] = { { 161, 199383, UINT64CONST(144115188076424629) },
						 { 210, 272390, UINT64CONST(216172782114352446) },
						 { 360, UINT64CONST(144115188076510044), UINT64CONST(216172782114438483) },
						 { 160, 601273, UINT64CONST(216172782114441317) },
						 { 146, UINT64CONST(144115188076549387), 750436 } };
	int local_node = 0, seal_node = 0;
	bool complete = fault != NO_FIRST && fault != NO_LAST;
	bool accept;
	ResourceXApplyResult expected, actual;
	uint32 pi_bits;

	tag.dbOid = 5;
	tag.relNumber = 16392;
	seed = local_pi_setup(tag);
	for (int i = 0; i < lengthof(observations); ++i) {
		if (block != observations[i].block)
			continue;
		local_node = observations[i].local >> 56;
		seal_node = observations[i].sealed >> 56;
		ticks[INSIDE] = observations[i].local & ((UINT64CONST(1) << 56) - 1);
		ticks[LAST] = observations[i].sealed & ((UINT64CONST(1) << 56) - 1);
		ticks[SUFFIX] = ticks[LAST] + 1;
		ticks[INCOMING] = ticks[LAST] + 2;
		ticks[FUTURE] = ticks[LAST] + 3;
	}
	for (int i = 0; i < POINT_COUNT; ++i) {
		int node = i == FIRST ? 1 : 0;

		if (i == LAST)
			node = seal_node;
		if (i == INSIDE)
			node = local_node;
		wal[i] = seed;
		wal[i].source.claim.identity.origin_node_id = node;
		wal[i].source.claim.identity.origin_thread_id = node + 1;
		wal[i].version.mutation_token = ticks[i] | ((uint64)node << 56);
		wal[i].record_start = 64 + 32 * i;
		wal[i].record_end = wal[i].record_start + 16;
		wal[i].record_crc = 40 + i;
	}
	base->tag = tag;
	base->generation = 901;
	base->reservation_token = 77;
	base->pcm_state = PCM_STATE_N;
	base->buffer_type = BUF_TYPE_PI;
	base->semantic_buf_state = BM_TAG_VALID | BM_VALID;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_gate_bind_formation_exact(17),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &wal[FIRST], &wal[LAST]));
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(tag, &c.pi.local));
	rebind_history_page(&c.pi.source.page, &wal[LAST], LAST);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_resident_image_preserved_exact(base, c.pi.source.page.data),
		RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(find_resident_seal(&c));
	if (ut_current_failed)
		goto done;
	c.entry = (struct StopPcmEntryLayout *)fake_pcm_entries.data[0];
	if (block == 851) {
		/* The v2 image has a foreign page-WAL binding, with independent
		 * local retention endpoints, unlike a v1 body. */
		c.resident = c.pi.source.page;
		foreign_seal(&c, false);
		memcpy(&oldbody, c.state->holder_image.payload, sizeof(oldbody));
		wal[LAST] = oldbody.last;
	}
	UT_ASSERT(cluster_page_wal_ref_read_v1(&c.state->pi_carrier.last, BufTagGetRelFileLocator(&tag),
										   tag.forkNum, tag.blockNum, &old_retained));
	local_first = wal[a];
	local_last = wal[z];
	if (fault == LOCAL_FIRST_CRC)
		local_first.record_crc ^= 1;
	if (fault == LOCAL_LAST_CRC)
		local_last.record_crc ^= 1;
	if (fault == LOCAL_FIRST_ORIGIN)
		local_first.version.mutation_token ^= UINT64CONST(1) << 56;
	if (fault == LOCAL_LAST_ORIGIN)
		local_last.version.mutation_token ^= UINT64CONST(1) << 56;
	/* Normal histories, including all A5 pairs, use the original writer.
	 * Only negative shapes, no local owner, or a new foreign first need
	 * independently seeded scopes. Never remove the sealed owner's refs. */
	if (fault == NO_LOCAL || fault == NO_FIRST || fault == NO_LAST || fault == LOCAL_FIRST_CRC
		|| fault == LOCAL_FIRST_ORIGIN
		|| (a != FIRST && !cluster_page_wal_same_source_v1(&wal[a].source, &seed.source))) {
		UT_ASSERT(cluster_page_wal_ref_release_v1(&c.entry->local_pi_first));
		UT_ASSERT(cluster_page_wal_ref_release_v1(&c.entry->local_pi_last));
		c.entry->local_pi_revision++;
	}
	if (fault != NO_LOCAL)
		UT_ASSERT(cluster_pcm_local_pi_record_first_v1(tag, &local_first, &local_last));
	if (fault == NO_FIRST)
		UT_ASSERT(cluster_page_wal_ref_release_v1(&c.entry->local_pi_first));
	if (fault == NO_LAST)
		UT_ASSERT(cluster_page_wal_ref_release_v1(&c.entry->local_pi_last));
	first_ref = c.entry->local_pi_first;
	last_ref = c.entry->local_pi_last;
	UT_ASSERT_EQ(cluster_pcm_local_pi_snapshot_v1(tag, &local), complete);
	if (complete && fault != NO_LOCAL) {
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.first, &local_first));
		UT_ASSERT(cluster_page_wal_same_mutation_v1(&local.last, &local_last));
	}
	live = wal[tip];
	if (fault == NO_INPUT)
		input = NULL;
	if (fault == EMPTY_INPUT)
		input = &empty;
	if (fault == INPUT_CRC)
		live.record_crc ^= 1;
	if (fault == INPUT_ORIGIN)
		live.version.mutation_token ^= UINT64CONST(1) << 56;
	if (fault == INPUT_INCARNATION)
		live.version.segment_incarnation[0] ^= 1;
	if (fault == EQUAL_DISTINCT_RECORD) {
		live.record_start += 4;
		live.record_end += 4;
	}
	if (fault == INPUT_REUSES_RECORD) {
		live.record_start = wal[LAST].record_start;
		live.record_end = wal[LAST].record_end;
		live.record_crc ^= 1;
	}
	rebind_history_page(&c.resident, (newer && fault == INPUT_ORIGIN) ? &wal[tip] : &live, tip);
	if (fault == INPUT_BYTES)
		c.resident.data[BLCKSZ - MAXALIGN(POINT_COUNT) + LAST] ^= 1;
	accept = fault == NO_LOCAL || (complete && z <= tip);
	if (fault == NO_INPUT)
		accept = z == tip
				 || (!newer && z < tip
					 && cluster_page_wal_binding_matches_v1(
						 &wal[LAST], BufTagGetRelFileLocator(&tag), tag.forkNum, tag.blockNum,
						 c.resident.data));
	if (fault == EMPTY_INPUT || fault == INPUT_INCARNATION || fault == INPUT_REUSES_RECORD
		|| fault == INPUT_CRC || fault == LOCAL_FIRST_CRC || fault == LOCAL_LAST_CRC
		|| fault == INPUT_ORIGIN || fault == INPUT_BYTES || fault == EQUAL_DISTINCT_RECORD
		|| fault == LOCAL_LAST_ORIGIN || fault == LOCAL_FIRST_ORIGIN)
		accept = false;
	expected = accept ? RESOURCE_X_APPLY_APPLIED : RESOURCE_X_APPLY_RECOVERY_BLOCKED;
	before = *c.state;
	memcpy(&oldbody, before.holder_image.payload, sizeof(oldbody));
	pi_bits = pg_atomic_read_u32(&c.entry->pi_holders_bitmap);
	if (ut_current_failed)
		goto done;
	/* A completed N -> S -> N cycle changes both fences and forces the
	 * actual rebind, even when the bytes and tag are unchanged. */
	base->generation += 2;
	base->reservation_token += 2;
	actual = cluster_pcm_lock_resource_x_resident_image_preserved_evidence(
		base, c.resident.data, true, input, &cause, NULL);
	printf("# REBIND block=%u page=%s first=%s last=%s case=%s actual=%d expected=%d predicate=%s "
		   "values=" UINT64_FORMAT "/" UINT64_FORMAT "\n",
		   block, newer ? "newer" : "equal", point_name[a], point_name[z], fault_name[fault],
		   actual, expected, cause.predicate ? cause.predicate : "-", cause.actual, cause.expected);
	UT_ASSERT_EQ(actual, expected);
	UT_ASSERT_EQ(pg_atomic_read_u32(&c.entry->pi_holders_bitmap), pi_bits);
	UT_ASSERT(memcmp(&first_ref, &c.entry->local_pi_first, sizeof(first_ref)) == 0);
	UT_ASSERT(memcmp(&last_ref, &c.entry->local_pi_last, sizeof(last_ref)) == 0);
	UT_ASSERT_EQ(cluster_pcm_local_pi_snapshot_v1(tag, &after), complete);
	if (complete)
		UT_ASSERT(memcmp(&local, &after, sizeof(local)) == 0);
	if (actual != RESOURCE_X_APPLY_APPLIED) {
		UT_ASSERT(memcmp(&before, c.state, sizeof(before)) == 0);
		goto done;
	}
	memcpy(&body, c.state->holder_image.payload, sizeof(body));
	UT_ASSERT(memcmp(&c.state->pi_carrier.completed, base, sizeof(*base)) == 0);
	UT_ASSERT_EQ(c.state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(c.state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(c.state->pi_carrier.pi_revision, before.pi_carrier.pi_revision + newer);
	UT_ASSERT(memcmp(&before.pi_carrier.first, &c.state->pi_carrier.first, sizeof(first_ref)) == 0);
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.first, &oldbody.first));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.last, newer ? &live : &oldbody.last));
	UT_ASSERT(memcmp(body.page, newer ? c.resident.data : oldbody.page, BLCKSZ) == 0);
	UT_ASSERT(cluster_page_wal_ref_read_v1(&c.state->pi_carrier.last, BufTagGetRelFileLocator(&tag),
										   tag.forkNum, tag.blockNum, &retained));
	UT_ASSERT(cluster_page_wal_same_mutation_v1(&retained, newer ? &body.last : &old_retained));
	if (!newer)
		UT_ASSERT(memcmp(&before.pi_carrier.last, &c.state->pi_carrier.last, sizeof(last_ref))
				  == 0);
done:
	pi_end();
}

/* For each fixed interval run both real resident-page columns. Invalid
 * first > last histories are not emitted by the single-stream writer. */
static int
run_rebind_cell(bool run, int a, int z, bool newer, enum RebindFault fault, BlockNumber block)
{
	if (run) {
		ut_current_failed = 0;
		rebind_endpoint_cell(a, z, newer, fault, block);
		ut_test_count++;
		if (ut_current_failed)
			ut_failed_count++;
		printf("%s %d - rebind_%u_%s_%s_%s_%s\n", ut_current_failed ? "not ok" : "ok",
			   ut_test_count, block, newer ? "newer" : "equal", point_name[a], point_name[z],
			   fault_name[fault]);
		fflush(stdout);
	}
	return 1;
}

static int
rebind_endpoint_matrix(bool run)
{
	int count = 0;
	for (int col = 0; col < 2; ++col) {
		int tip = col ? INCOMING : LAST;
		for (int a = PRIOR; a < POINT_COUNT; ++a)
			for (int z = a; z < POINT_COUNT; ++z) {
				count += run_rebind_cell(run, a, z, col, CLEAN, 850);
				count += run_rebind_cell(run, a, z, col, CLEAN, 851);
			}
		for (int f = NO_LOCAL; f <= INPUT_REUSES_RECORD; ++f) {
			int z = f == NO_INPUT || f == INPUT_CRC || f == LOCAL_LAST_CRC || f == LOCAL_LAST_ORIGIN
						? tip
						: LAST;

			if (col && (f == INPUT_BYTES || f == EQUAL_DISTINCT_RECORD))
				continue; /* new payload is expected to differ */
			count += run_rebind_cell(run, FIRST, z, col, f, 850);
			count += run_rebind_cell(run, FIRST, z, col, f, 851);
		}
		count += run_rebind_cell(run, FIRST, INSIDE, col, NO_INPUT, 850);
		count += run_rebind_cell(run, FIRST, INSIDE, col, CLEAN, 161);
		count += run_rebind_cell(run, FIRST, INSIDE, col, CLEAN, 210);
		count += run_rebind_cell(run, FIRST, INSIDE, col, CLEAN, 360);
		count += run_rebind_cell(run, FIRST, INSIDE, col, CLEAN, 160);
		count += run_rebind_cell(run, FIRST, INSIDE, col, CLEAN, 146);
	}
	return count;
}

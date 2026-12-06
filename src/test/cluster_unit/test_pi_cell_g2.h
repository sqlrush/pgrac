/*-------------------------------------------------------------------------
 *
 * test_pi_cell_g2.h
 *	  Set up backend state for past-image handoff tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_g2.h
 *
 * NOTES
 *	  Each invocation starts a fresh backend fixture. The original node
 *	  handoff, settlement, native publication, and WAL reference
 *	  implementation are linked.
 *
 *-------------------------------------------------------------------------
 */
static int g2_site;
static bool g2_control;
static bool g2_unchanged;
static int g2_version_cell = -1;

static bool
g2_finish(ReplaceFixture *f, const ResourceXSourceDrainWork *work,
		  const ClusterPageWalBindingV1 *wal, Page page)
{
	ResourceXSourceDrainWork queued;
	if (work == NULL) {
		UT_ASSERT(replace_claim(&queued) || replace_claim(&queued));
		if (ut_current_failed)
			return false;
		work = &queued;
	}
	f->finished = f->prepared;
	f->finished.generation++;
	f->finished.pcm_state = PCM_STATE_N;
	f->finished.buffer_type = BUF_TYPE_PI;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_publish_exact(
					 &f->block, 2, 7, &f->prepared, &f->finished),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT_EQ(
		cluster_pcm_lock_resource_x_source_drain_complete_exact(work, RESOURCE_X_APPLY_APPLIED),
		RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed)
		return false;
	return finish_non_source(f, wal, page, g2_site != 2141 && g2_site != 2142);
}

static bool
g2_seed_local_body(ReplaceFixture *f, ClusterPageWalBindingV1 *wal, Page page)
{
	ResourceXSourceDrainWork work;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f->block, 2, 87, 61),
				 RESOURCE_X_APPLY_APPLIED);
	UT_ASSERT(replace_claim(&work) || replace_claim(&work));
	if (ut_current_failed)
		return false;
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
					 &work, 7, &f->prepared, page, wal, 83, 61, false),
				 RESOURCE_X_APPLY_APPLIED);
	if (ut_current_failed || !g2_finish(f, &work, wal, page))
		return false;
	f->prepared.generation += 6;
	f->prepared.reservation_token += 6;
	f->block.common.assertion_sequence++;
	/* This S grant follows the previous non-source revocation. */
	f->block.common.base_authority_generation = ++f->block.common.authority_generation;
	f->block.body.acquire_decision.holders[cluster_node_id].grant_generation
		= f->block.common.authority_generation;
	f->block.common.authority_generation++;
	f->block.body.acquire_decision.enqueue_order++;
	f->block.body.acquire_decision.source_service_generation++;
	return replace_block_encode(f);
}

static bool
g2_set_local_anchor(struct StopPcmEntryLayout *entry, bool first, ClusterPageWalBindingV1 *value)
{
	ClusterPageWalRefV1 incoming = { 0 };
	ClusterPageWalRefV1 *slot = first ? &entry->local_pi_first : &entry->local_pi_last;
	if (!replace_ref_retain(value, &incoming))
		return false;
	LWLockAcquire(&entry->entry_lock.lock, LW_EXCLUSIVE);
	UT_ASSERT(replace_ref_release(slot));
	*slot = incoming;
	entry->local_pi_revision++;
	LWLockRelease(&entry->entry_lock.lock);
	return !ut_current_failed;
}

static void
g2_holder_gate(void)
{
	ReplaceFixture f = { 0 };
	ResourceXDecodedFrame next;
	ResourceXSourceDrainWork work;
	ClusterPcmResourceXMasterState *s;
	struct StopPcmEntryLayout *entry;
	ClusterPageWalBindingV1 wal, local_anchor;
	ClusterPcmLocalPiSnapshotV1 local;
	ClusterPcmResourceXPiCarrier carrier;
	ClusterPcmResourceXHolderImage image;
	PcmAuthoritySnapshot authority = { 0 }, after = { 0 };
	PGAlignedBlock page;
	bool direct = g2_version_cell < 0 && (g2_site == 2144 || (g2_site >= 2147 && g2_site <= 2149));
	bool applied = g2_control || g2_version_cell == PI_NEWER;
	ResourceXApplyResult result;
	uint32 bits;
	int references;

	page_tag = make_tag(786);
	page_tag.dbOid = 5;
	page_tag.relNumber = 16389;
	if (g2_version_cell == PI_SPACE_NO_WAL) {
		coverage_space = true;
		coverage_space_block = 0;
		page_tag.forkNum = SPACE_FORKNUM;
		page_tag.blockNum = 0;
	}
	UT_ASSERT(original_release(&f, &next));
	if (ut_current_failed)
		return;
	f.block = next;
	UT_ASSERT(replace_block_encode(&f));
	s = f.old.source.m.state;
	entry = hash_search((HTAB *)&fake_pcm_htab_token, &page_tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	if (!entry || ut_current_failed)
		return;
	wal = f.old.last;
	page = f.old.source.page;
	if (g2_site == 2149) {
		UT_ASSERT(g2_seed_local_body(&f, &wal, page.data));
		if (ut_current_failed)
			return;
		UT_ASSERT_EQ(s->holder_image.valid, RESOURCE_X_HOLDER_LOCAL_PI);
	}
	if (!direct) {
		UT_ASSERT_EQ(
			cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&f.block, 2, 87, 61),
			RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(replace_claim(&work) || replace_claim(&work));
	}
	if (ut_current_failed)
		return;
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &local));
	if (!g2_unchanged)
		switch (g2_site) {
		case 2140:
			if (!g2_control)
				f.prepared.semantic_buf_state &= ~BM_TAG_VALID;
			break;
		case 2141:
			f.prepared.generation = g2_control ? UINT64_MAX - 3 : UINT64_MAX - 2;
			break;
		case 2142:
			f.prepared.reservation_token = g2_control ? UINT64_MAX - 2 : UINT64_MAX - 1;
			break;
		case 2144:
			if (!g2_control)
				entry->local_pi_revision = UINT64_MAX;
			break;
		case 2145:
		case 2146:
		case 2147:
		case 2148: {
			bool first = g2_site == 2145 || g2_site == 2147;
			local_anchor = first ? local.first : local.last;
			if (g2_site <= 2146) {
				if (g2_control) {
					/* Distinct WAL coordinate in the same segment instance. */
					local_anchor.record_start += 32;
					local_anchor.record_end += 32;
				} else
					local_anchor.version.segment_incarnation[0] ^= 1;
			} else if (g2_control) {
				local_anchor.record_start += 32;
				local_anchor.record_end += 32;
			} else
				local_anchor.record_crc ^= 1;
			UT_ASSERT(g2_set_local_anchor(entry, first, &local_anchor));
			break;
		}
		case 2149:
			if (g2_version_cell == PI_SPACE_NO_WAL)
				wal.record_start = 0;
			else if (g2_version_cell >= 0)
				pi_cell_change(g2_version_cell, &wal, page.data);
			else if (shifted_wal_start)
				wal.record_start--;
			else if (!g2_control)
				wal.record_crc ^= 1;
			break;
		case 2152:
			if (!g2_control) {
				/* Damage the actual retained envelope; keep current input intact. */
				s->holder_image.payload[s->holder_image.payload_bytes - 1] ^= 1;
			}
			break;
		default:
			UT_ASSERT(false);
			return;
		}
	if (ut_current_failed)
		return;
	if (g2_site == 2149 && (shifted_wal_start || g2_version_cell == PI_LSN_ORIGIN)) {
		ClusterPcmResourceXLocalPiBody held;
		memcpy(&held, s->holder_image.payload, sizeof(held));
		UT_ASSERT(
			cluster_page_wal_binding_matches_v1(&held.last, BufTagGetRelFileLocator(&page_tag),
												page_tag.forkNum, page_tag.blockNum, held.page));
		UT_ASSERT(cluster_page_wal_binding_matches_v1(&wal, BufTagGetRelFileLocator(&page_tag),
													  page_tag.forkNum, page_tag.blockNum,
													  page.data));
		UT_ASSERT(
			cluster_page_resident_images_equal_v1(page_tag.forkNum, true, held.page, page.data));
		UT_ASSERT(!cluster_page_wal_same_mutation_v1(&held.last, &wal));
	}
	image = s->holder_image;
	carrier = s->pi_carrier;
	references = replace_references;
	capture_exit = 0;
	bits = pi_cell_directory_bits(&page_tag);
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &authority));
	cluster_trace_tx_identity = true;
	if (direct)
		result = cluster_pcm_lock_resource_x_acquire_s_source_service_prepare_exact(
			&f.block, 2, 7, &f.prepared, page.data, &wal, 83, 61, 87, 61);
	else
		result = cluster_pcm_lock_resource_x_acquire_s_source_capture_exact(
			&work, 7, &f.prepared, page.data, &wal, 83, 61, false);
	printf("# site=%d control=%d final_prepare=%d wait_site=%d pi=%u transport=%u\n", g2_site,
		   g2_control, result, capture_exit, s->pi_carrier.pi_refs, s->pi_carrier.transport_refs);
	if (g2_site == 2149 && g2_version_cell != PI_NEWER) {
		ClusterPcmLocalPiSnapshotV1 after_local;
		UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(page_tag, &after_local));
		UT_ASSERT(memcmp(&local, &after_local, sizeof(local)) == 0);
	}
	UT_ASSERT_EQ(bits, pi_cell_directory_bits(&page_tag));
	UT_ASSERT(cluster_pcm_lock_authority_snapshot(page_tag, &after));
	UT_ASSERT(memcmp(&authority, &after, sizeof(authority)) == 0);
	if (applied) {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_APPLIED);
		if (result != RESOURCE_X_APPLY_APPLIED)
			return;
		ClusterPcmResourceXLocalPiBody body;
		memcpy(&body, s->holder_image.payload + RESOURCE_X_WITNESS_V4_BYTES, sizeof(body));
		UT_ASSERT_EQ(s->pi_carrier.pi_revision,
					 carrier.pi_revision + (g2_version_cell == PI_NEWER));
		UT_ASSERT(memcmp(&carrier.first, &s->pi_carrier.first, sizeof(carrier.first)) == 0);
		UT_ASSERT(memcmp(body.page, page.data, BLCKSZ) == 0);
		if (g2_site == 2149 && (g2_control || g2_version_cell == PI_NEWER))
			UT_ASSERT(cluster_page_wal_same_mutation_v1(&body.last, &wal));
		if (g2_site == 2149 && g2_control) {
			UT_ASSERT(memcmp(&carrier.last, &s->pi_carrier.last, sizeof(carrier.last)) == 0);
			UT_ASSERT_EQ(references, replace_references);
			UT_ASSERT_EQ(s->pi_carrier.transport_refs, 1);
		}
		UT_ASSERT_EQ(s->pi_carrier.pi_refs, 1);
		UT_ASSERT(g2_finish(&f, direct ? NULL : &work, &wal, page.data));
	} else {
		UT_ASSERT_EQ(result, RESOURCE_X_APPLY_RECOVERY_BLOCKED);
		UT_ASSERT(memcmp(&carrier, &s->pi_carrier, sizeof(carrier)) == 0);
		UT_ASSERT(memcmp(&image, &s->holder_image, sizeof(image)) == 0);
		UT_ASSERT_EQ(replace_references, references);
	}
}

/*-------------------------------------------------------------------------
 *
 * test_cluster_source_chain_holder.h
 *	  Supply a previous reader for source handoff tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_cluster_source_chain_holder.h
 *
 * NOTES
 *	  The previous S reader has an independent local receipt. Its physical
 *	  send and the next writer's real M->H FORWARD are scheduled
 *	  separately.
 *
 *-------------------------------------------------------------------------
 */
static HolderFixture g1_previous;
static ResourceXIntentSlot g1_previous_ack;
static ClusterPageWalBindingV1 g1_wal;
static PROC_HDR g1_proc_header;

static bool
g1_lms_was_posted(unsigned before)
{
	return source_drain_latch_wakes > before && source_drain_woken_latch == &MyProc->procLatch;
}

static bool
g1_holder_admit(ResourceXDecodedFrame *block, enum G1Cut cut)
{
	HolderFixture *old = &g1_previous;
	ResourceXDecodedFrame image, receipt;
	ResourceXWireReject reject;
	ResourceXIntentSlot sent;
	uint8 bytes[RESOURCE_X_DECISION_V4_BYTES];
	uint16 length;
	ResourceXSourceDrainWork parked;
	unsigned wakes;

	/* Register the actual recipient through the ordinary LMS work probe. */
	MyProc = &request_proc;
	MyProc->pgprocno = 0;
	g1_proc_header.allProcs = MyProc;
	g1_proc_header.allProcCount = 1;
	ProcGlobal = &g1_proc_header;
	MyBackendType = B_LMS;
	holder_peer_current = true;
	holder_requester_connection = 61;
	holder_requester_node = nt_requester_node;
	if (cut == G1_VALID)
		return cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(block, 0, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED;

	memset(old, 0, sizeof(*old));
	old->block = *block;
	old->block.common.target_mode = PCM_STATE_S;
	old->block.common.logical_assertion.requester_node = 3;
	old->block.common.authority_generation = block->common.base_authority_generation;
	NM_REQUIRE(old->block.common.authority_generation > 1);
	old->block.common.base_authority_generation = old->block.common.authority_generation - 1;
	old->block.body.acquire_decision.required_holders_bitmap = 0;
	old->block.body.acquire_decision.holders[cluster_node_id].grant_generation
		= old->block.common.base_authority_generation;
	old->block.body.acquire_decision.episode.requester_incarnation = 103;
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &old->block, bytes,
											  sizeof(bytes), &length, &reject));
	NM_REQUIRE(cluster_resource_x_wire_decode(RESOURCE_X_MSG_BLOCK_TO_N, bytes, length, &old->block,
											  &reject));
	g1_wal = writeback_install_wal();
	NM_REQUIRE(cluster_pcm_local_pi_record_v1(request_buf.tag, &g1_wal));
	holder_requester_node = 3;
	NM_REQUIRE(cluster_pcm_lock_resource_x_gate_snapshot(&old->gate));
	NM_REQUIRE(holder_forward(old));
	NM_REQUIRE(holder_capture(old) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_finish(old) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(&old->work,
																	   RESOURCE_X_APPLY_APPLIED)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(
		cluster_pcm_lock_resource_x_holder_image_exact(&old->block.common.logical_assertion, &image)
		== RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nt_holder_state(&image, &old->master.state));
	NM_REQUIRE(old->master.state->pi_carrier.pi_refs == 1);
	NM_REQUIRE(old->master.state->pi_carrier.transport_refs == 1);
	NM_REQUIRE(nc_stage(&old->master.state->holder_image_intent, &sent) && nc_callback(&sent));
	NM_REQUIRE(nc_stage(&old->master.state->holder_status_intent.slot, &sent)
			   && nc_callback(&sent));
	holder_requester_node = nt_requester_node;
	if (cut == G1_TRANSPORT) {
		NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(block, 0, 77, 61)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(holder_probe(&parked));
		NM_REQUIRE(cluster_pcm_lock_resource_x_source_capture_probe_exact(&parked, block)
				   == RESOURCE_X_APPLY_LOCAL_WAIT);
		NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(
					   &parked, RESOURCE_X_APPLY_LOCAL_WAIT)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(!holder_probe(&parked));
		NM_REQUIRE(g1_writer_observe(cut, RESOURCE_X_APPLY_LOCAL_WAIT));
	}
	NM_REQUIRE(holder_control_settlement(old, &receipt, RESOURCE_X_OUTCOME_OK));
	wakes = source_drain_latch_wakes;
	if (cut == G1_TRANSPORT)
		source_drain_latch_hook = g1_post_latch;
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_read_source_settlement_exact(&receipt, 0, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(old->master.state->pi_carrier.transport_refs == 0);
	NM_REQUIRE(nc_stage(&old->master.state->holder_status_intent.slot, &g1_previous_ack));
	if (cut == G1_TRANSPORT) {
		NM_REQUIRE(g1_lms_was_posted(wakes));
		NM_REQUIRE(holder_probe(&parked));
		NM_REQUIRE(cluster_pcm_lock_resource_x_source_capture_probe_exact(&parked, block)
				   == RESOURCE_X_APPLY_LOCAL_WAIT);
		NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(
					   &parked, RESOURCE_X_APPLY_LOCAL_WAIT)
				   == RESOURCE_X_APPLY_APPLIED);
		NM_REQUIRE(!holder_probe(&parked));
		wakes = source_drain_latch_wakes;
		source_drain_latch_hook = g1_post_latch;
		NM_REQUIRE(nc_callback(&g1_previous_ack));
		NM_REQUIRE(g1_lms_was_posted(wakes));
		return true;
	}
	if (cut != G1_OLD_ACK)
		NM_REQUIRE(nc_callback(&g1_previous_ack));
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(block, 0, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	return true;
}

static bool g1_changed_local;

static void
g1_advance_local(void)
{
	ClusterPageWalBindingV1 later = g1_wal;

	if (cluster_pcm_own_flags_get(0) != PCM_OWN_FLAG_REVOKING) {
		object_entry_lock_hook = g1_advance_local;
		return;
	}
	later.record_start = later.record_end;
	later.record_end += 24;
	later.version.mutation_token++;
	g1_changed_local = cluster_pcm_local_pi_record_v1(request_buf.tag, &later);
}

static ResourceXApplyResult
g1_holder_capture(HolderFixture *f, enum G1Cut cut)
{
	ResourceXApplyResult result;
	ResourceXSourceDrainWork next;
	ClusterPcmResourceXPiCarrier before;
	ClusterPcmResourceXHolderImage original;
	ClusterPcmResourceXMasterState *state = g1_previous.master.state;

	if (cut == G1_VALID || cut == G1_TRANSPORT)
		return holder_capture(f);
	before = state->pi_carrier;
	original = state->holder_image;
	if (cut == G1_COVERAGE) {
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_claim_exact(&f->work, &f->block,
																			 true, false),
					 RESOURCE_X_APPLY_APPLIED);
	} else if (cut == G1_REOBSERVE) {
		object_entry_hook_exclusive_only = true;
		object_entry_lock_hook = g1_advance_local;
	} else if (cut == G1_HARD) {
		/* Same full SCN and WAL record, different meaningful page content. */
		disk_shared.data[BLCKSZ - 1] ^= 1;
		((PageHeader)disk_shared.data)->pd_checksum
			= pg_checksum_page(disk_shared.data, request_buf.tag.blockNum);
	}
	result = holder_capture(f);
	object_entry_lock_hook = NULL;
	object_entry_hook_exclusive_only = false;
	UT_ASSERT_EQ(result, cut == G1_REOBSERVE ? RESOURCE_X_APPLY_REOBSERVE
						 : cut == G1_HARD	 ? RESOURCE_X_APPLY_RECOVERY_BLOCKED
											 : RESOURCE_X_APPLY_LOCAL_WAIT);
	UT_ASSERT(memcmp(&state->pi_carrier, &before, sizeof(before)) == 0);
	UT_ASSERT(memcmp(&state->holder_image, &original, sizeof(original)) == 0);
	if (ut_current_failed || !g1_writer_observe(cut, result))
		return RESOURCE_X_APPLY_INVALID;
	if (cut == G1_HARD) {
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
		UT_ASSERT_EQ(holder_fuses, 1);
		return result;
	}
	if (cut == G1_OLD_ACK || cut == G1_COVERAGE) {
		unsigned wakes;

		UT_ASSERT_EQ(cluster_pcm_own_flags_get(0), 0);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f->work, result),
					 RESOURCE_X_APPLY_APPLIED);
		UT_ASSERT(!holder_probe(&next));
		wakes = source_drain_latch_wakes;
		source_drain_latch_hook = g1_post_latch;
		if (cut == G1_OLD_ACK)
			UT_ASSERT(nc_callback(&g1_previous_ack));
		else {
			MyBackendType = B_BG_WRITER;
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_coverage_claim_exact(
							 &f->work, &f->block, false, false),
						 RESOURCE_X_APPLY_APPLIED);
			UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(
							 &f->work, RESOURCE_X_APPLY_LOCAL_WAIT),
						 RESOURCE_X_APPLY_APPLIED);
			MyBackendType = B_LMS;
		}
		UT_ASSERT(g1_lms_was_posted(wakes));
	} else {
		UT_ASSERT(g1_changed_local);
		UT_ASSERT_EQ(cluster_pcm_lock_resource_x_source_drain_complete_exact(&f->work, result),
					 RESOURCE_X_APPLY_APPLIED);
	}
	if (!holder_probe(&next) && !holder_probe(&next)) {
		UT_ASSERT(false);
		return RESOURCE_X_APPLY_INVALID;
	}
	UT_ASSERT(memcmp(&next.request, &f->work.request, sizeof(next.request)) == 0);
	UT_ASSERT_EQ(next.r4_record_generation, f->work.r4_record_generation);
	UT_ASSERT_EQ(next.attempt_generation, f->work.attempt_generation + 2);
	f->work = next;
	return holder_capture(f);
}

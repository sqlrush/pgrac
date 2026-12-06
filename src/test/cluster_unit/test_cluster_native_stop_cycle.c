/* Observe original stop gates inside a real two-transfer ownership cycle.
 * Settled terminal acceptance requires the original completion proof.
 * Author: SqlRush <sqlrush@gmail.com> */
#include "postgres.h"
#include "storage/buf_internals.h"
static void ns_cut(unsigned kind, const BufferTag *resource);
#define NATIVE_STOP_IPC_DIAGNOSTICS
#include "test_cluster_native_stop_cycle.inc"
#include "test_cluster_native_stop_census.h"
#if defined(NATIVE_STOP_EXPECT_ASSERT_OFF) && defined(USE_ASSERT_CHECKING)
#error "stop-census assertion-OFF requires an assertion-disabled configuration"
#endif

enum { NS_LIVE, NS_PARK, NS_ACK, NS_ACK_SENT, NS_CUT_COUNT };
static unsigned ns_seen[NS_CUT_COUNT];
static bool ns_successor_x;
static BufferTag ns_master_resource;
static const char *ns_names[]
	= { "master-live", "holder-parked", "holder-ACK-unoffered", "holder-ACK-callback" };

/* Find the actual retained join by its decoded original assertion. No
 * replacement authority, state import or terminal cleanup is manufactured. */
static bool
ns_settled_state(ClusterPcmResourceXMasterState **out)
{
	unsigned char *memory = (void *)fake_pcm_header.data;
	const ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	unsigned matches = 0;
	for (Size n = 0; n + sizeof(**out) <= fake_pcm_header_requested_size; n += sizeof(uint64)) {
		ClusterPcmResourceXMasterState *state = (void *)(memory + n);
		ResourceXDecodedFrame grant;
		ResourceXWireReject reject;
		if (state->binding_generation != request_entry()->binding_generation
			|| state->requester_join.acquire_format != 1 || state->requester_join.grant_valid != 1
			|| state->requester_join.grant_payload_bytes != RESOURCE_X_DECISION_V4_BYTES)
			continue;
		if (cluster_resource_x_wire_decode(RESOURCE_X_MSG_IMAGE_OR_GRANT,
										   state->requester_join.grant_payload,
										   RESOURCE_X_DECISION_V4_BYTES, &grant, &reject)
			&& resource_x_assertion_equal(&grant.common.logical_assertion,
										  &round->request.logical_assertion)
			&& grant.common.assertion_sequence == round->request.assertion_sequence) {
			*out = state;
			matches++;
		}
	}
	NM_REQUIRE(matches == 1);
	return true;
}

static bool
ns_settled_boundaries(void)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	ClusterPcmResourceXMasterState saved;
	ClusterPcmResourceXBootstrapRound original;
	bool source;

	NM_REQUIRE(ns_settled_state(&state));
	saved = *state;
	original = *round;
	source = round->request.target_mode == PCM_STATE_X;
	printf("# settled-proof node=%d directory=%u source-history=" UINT64_FORMAT " checks=%u\n",
		   cluster_node_id, pg_atomic_read_u32(&request_entry()->master_state),
		   state->settlement_retry.generation, source ? 25 : 21);
	for (unsigned n = 0; n < (source ? 25 : 21); n++) {
		ClusterNormalStopPollResult result;
		ClusterPcmResourceXMasterState mutated;
		ClusterPcmResourceXBootstrapRound changed;
		*round = original;
		*state = saved;
		switch (n) {
		case 0:
			round->acquire_read_handoff = 0;
			break;
		case 1:
			round->delivery_executor_purpose = RESOURCE_X_DELIVERY_ACQUIRE_READ_CONSUMED;
			break;
		case 2:
			round->send.pending = 1;
			break;
		case 3:
			round->send.sent = 0;
			break;
		case 4:
			round->acquire_read_receipt.decision_crc32c ^= 1;
			break;
		case 5:
			round->acquire_read_receipt.page_crc32c ^= 1;
			break;
		case 6:
			round->delivery_target.generation++;
			break;
		case 7:
			round->delivery_executor_sequence = 0;
			break;
		case 8:
			state->requester_settlement_intent.slot.first_armed_us = 1;
			break;
		case 9:
			state->grant_intent.slot.first_armed_us = 1;
			break;
		case 10:
			state->holder_status_intent.slot.last_attempt_us = 1;
			break;
		case 11:
			state->holder_image_intent.last_attempt_us = 1;
			break;
		case 12:
			state->block_intents[0].slot.first_armed_us = 1;
			break;
		case 13:
			state->source_settlement.intent.slot.first_armed_us = 1;
			break;
		case 14:
			state->requester_join.grant_payload[0] ^= 1;
			break;
		case 15:
			state->requester_join.image_payload[0] ^= 1;
			break;
		case 16:
			state->requester_settlement_intent.payload[0] ^= 1;
			break;
		case 17:
			round->send.reserved[0] = 1;
			break;
		case 18:
			round->send.authority_generation++;
			break;
		case 19:
			state->holder_status_intent.slot.first_armed_us = UINT64_MAX - 1;
			break;
		case 20:
			state->holder_image_intent.first_armed_us = UINT64_MAX - 1;
			break;
		case 21:
			state->settlement_retry.retired_authority++;
			break;
		case 22:
			state->settlement_retry.retired_resource_binding++;
			break;
		case 23:
			state->settlement_retry.retired_master_session++;
			break;
		case 24:
			round->terminal_ref.acquisition_generation++;
			break;
		}
		mutated = *state;
		changed = *round;
		result = stop_pcm_poll(false, NULL, NULL, NULL);
		if (result == CLUSTER_NORMAL_STOP_READY)
			printf("# settled-proof unexpectedly READY node=%d mutation=%u\n", cluster_node_id, n);
		UT_ASSERT_NE(result, CLUSTER_NORMAL_STOP_READY);
		UT_ASSERT(memcmp(state, &mutated, sizeof(mutated)) == 0);
		UT_ASSERT(memcmp(round, &changed, sizeof(changed)) == 0);
		UT_ASSERT_EQ(fake_lwlock_depth, 0);
	}
	*round = original;
	*state = saved;
	UT_ASSERT_EQ(ns_pcm("settled-proof-restored"), CLUSTER_NORMAL_STOP_READY);
	return true;
}

static void
ns_cut(unsigned kind, const BufferTag *resource)
{
	UT_ASSERT(kind < NS_CUT_COUNT);
	if (kind >= NS_CUT_COUNT)
		return;
	ns_seen[kind]++;
	if (kind == NS_LIVE)
		ns_master_resource = *resource;
	UT_ASSERT_EQ(ns_pcm_tag(ns_names[kind], resource), CLUSTER_NORMAL_STOP_PENDING);
	if (kind == NS_PARK || kind == NS_ACK || kind == NS_ACK_SENT)
		ns_buffer_pending(ns_names[kind]);
}

static void
ns_roles(bool second)
{
	ss_roles(second);
	if (second && ns_successor_x)
		nt_target_mode = PCM_STATE_X;
}

/* Keep the first source's real S->N retirement in the same process, then
 * acquire X through its original native writer rather than resetting PCM. */
/* Probe a private copy after the original native source and both transport
 * callbacks retire. Keep the real delivery target, join, receipt and WAL. */
static void
ns_quiet_pi_probe(bool bound)
{
	ClusterPcmResourceXBootstrapRound *round = &request_entry()->resource_x_bootstrap_round;
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmOwnSnapshot quiet;
	ClusterPageWalBindingV1 wal;
	uint64 token;
	uint32 header;
	pid_t child;

	fflush(NULL);
	child = fork();
	UT_ASSERT(child >= 0);
	if (child == 0) {
		UT_ASSERT(ns_settled_state(&state));
		UT_ASSERT_EQ(round->resident_s_authorized, round->request.target_mode == PCM_STATE_S);
		UT_ASSERT_EQ(round->send.pending, 0);
		UT_ASSERT_EQ(round->delivery_executor_purpose, RESOURCE_X_DELIVERY_ACQUIRE_READ_SETTLED);
		if (!bound) {
			cluster_page_wal_shmem_init();
			pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
		}
		header = request_header_lock(&request_buf);
		cluster_pcm_own_snapshot_locked(&request_buf, &quiet);
		UT_ASSERT_EQ(quiet.pcm_state, PCM_STATE_N);
		UT_ASSERT_EQ(quiet.buffer_type, BUF_TYPE_PI);
		UT_ASSERT_EQ(cluster_page_wal_resident_pi_snapshot_locked_v1(&request_buf, &wal),
					 bound ? CLUSTER_PAGE_WAL_CAPTURED : CLUSTER_PAGE_WAL_UNATTRIBUTED);
		UnlockBufHdr(&request_buf, header);
		printf("# pre-retry settled target=%u native=" UINT64_FORMAT " delivery=" UINT64_FORMAT
			   " completed=" UINT64_FORMAT " bound=%d\n",
			   round->request.target_mode, quiet.reservation_token,
			   round->delivery_target.reservation_token,
			   state->pi_carrier.completed.reservation_token, bound);
		if (bound)
			UT_ASSERT_EQ(quiet.reservation_token, state->pi_carrier.completed.reservation_token);
		UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id, &quiet, bound ? &wal : NULL, disk_shared.data));
		if (!bound) {
			/* Isolate the delivery-token comparison from the carrier floor.
			 * This fixture's actual source revoke had its own reservation. */
			ClusterPcmOwnSnapshot at_delivery = quiet;
			at_delivery.reservation_token = round->delivery_target.reservation_token;
			UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(request_buf.buf_id, &at_delivery,
																 NULL, disk_shared.data));
			at_delivery.reservation_token--;
			UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(request_buf.buf_id, &at_delivery,
																  NULL, disk_shared.data));
		}
		header = request_header_lock(&request_buf);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, quiet.generation,
															 PCM_OWN_FLAG_GRANT_PENDING, &token),
					 CLUSTER_PCM_OWN_OK);
		UT_ASSERT_EQ(cluster_pcm_own_reservation_abort_exact(0, quiet.generation, token,
															 PCM_OWN_FLAG_GRANT_PENDING),
					 CLUSTER_PCM_OWN_OK);
		cluster_pcm_own_snapshot_locked(&request_buf, &quiet);
		UT_ASSERT_EQ(cluster_page_wal_resident_pi_snapshot_locked_v1(&request_buf, &wal),
					 bound ? CLUSTER_PAGE_WAL_CAPTURED : CLUSTER_PAGE_WAL_UNATTRIBUTED);
		UnlockBufHdr(&request_buf, header);
		printf("# quiet historical target=%u phase=%u native-generation=%llu token=%llu bound=%d "
			   "carrier=%u\n",
			   round->request.target_mode, round->phase, (unsigned long long)quiet.generation,
			   (unsigned long long)quiet.reservation_token, bound, state->pi_carrier.pi_refs);
		UT_ASSERT(cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id, &quiet, bound ? &wal : NULL, disk_shared.data));
		UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id + 1, &quiet, bound ? &wal : NULL, disk_shared.data));
		if (bound)
			UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(request_buf.buf_id, &quiet, NULL,
																  disk_shared.data));
		round->send.pending = 1;
		UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id, &quiet, bound ? &wal : NULL, disk_shared.data));
		round->send.pending = 0;
		state->requester_join.grant_payload[1] ^= 1;
		UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id, &quiet, bound ? &wal : NULL, disk_shared.data));
		state->requester_join.grant_payload[1] ^= 1;
		state->settlement_retry.running = 1;
		UT_ASSERT(!cluster_pcm_lock_resource_x_quiet_pi_exact(
			request_buf.buf_id, &quiet, bound ? &wal : NULL, disk_shared.data));
		fflush(NULL);
		_exit(ut_current_failed ? 1 : 0);
	}
	if (child > 0)
		nm_wait_child(child);
}
static bool
ns_reader_to_x(int master, int writer, int mode)
{
	ClusterPcmXWriterLedgerEntry *entry;
	ClusterPcmResourceXMasterState *state = NULL;
	ns_roles(false);
	nm_settled_observer = ss_capture;
	NM_REQUIRE(nt_holder(master, writer, mode));
	nm_settled_observer = NULL;
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_N);
	ns_quiet_pi_probe(false);
	ns_roles(true);
	memset(&request_shared, 0, sizeof(request_shared));
	pg_atomic_init_u64(&request_shared.resource_x_transport_mutation_sequence, 1);
	ordinary_sends = ordinary_pauses = ordinary_leaves = 0;
	ordinary_current_calls = ordinary_peer_samples = 0;
	disk_reads = complete_commits = complete_io_calls = complete_broadcasts = 0;
	ordinary_active = NULL;
	nc_fd = master;
	nc_image_fd = writer;
	nc_mode = mode;
	nc_source_node = 1;
	nc_source_boot = 101;
	auth_observation_hook = nc_auth_peer;
	ordinary_delivery_transport = xt_deliver;
	MyBackendType = B_BACKEND;
	cluster_enabled = cluster_shared_config = cluster_gcs_block_local_cache = true;
	wc_r4 = 77;
	wc_path = RESOURCE_X_WRITER_TARGET;
	wc_session_id = 31;
	wc_master = 0;
	wc_legacy = wc_failures = wc_waits = 0;
	rx_barrier = rx_cancel_wait = false;
	rx_native_boundary = NULL;
	entry = rx_prepare(NULL);
	NM_REQUIRE(entry != NULL);
	NM_REQUIRE(xt_use_writer(entry, false));
	NM_REQUIRE(ns_settled_state(&state));
	NM_REQUIRE(xt_notice(master, state, true));
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_X);
	UT_ASSERT_EQ(ordinary_sends, 1);
	UT_ASSERT_EQ(disk_reads, 0);
	UT_ASSERT(state->settlement_retry.generation != 0);
	UT_ASSERT(state->settlement_retry.retired_authority
			  < request_entry()->resource_x_bootstrap_round.terminal_authority_generation);
	UT_ASSERT_EQ(ns_pcm("S-N-X-prior-source-settled"), CLUSTER_NORMAL_STOP_READY);
	NM_REQUIRE(ns_settled_boundaries());
	complete_idle();
	return true;
}

static bool
ns_master(int reader, int writer, int mode)
{
	if (ns_successor_x) {
		ns_roles(false);
		NM_REQUIRE(nt_master(writer, reader, mode));
		ns_roles(true);
		NM_REQUIRE(nt_master(reader, writer, mode));
	} else
		NM_REQUIRE(hc_master(reader, writer, mode));
	UT_ASSERT_EQ(ns_seen[NS_LIVE], 2);
	UT_ASSERT_EQ(ns_pcm_tag("master-settled", &ns_master_resource), CLUSTER_NORMAL_STOP_READY);
	return true;
}
static bool
ns_reader(int master, int writer, int mode, int source, uint64 boot)
{
	if (ns_successor_x)
		return ns_reader_to_x(master, writer, mode);
	NM_REQUIRE(hc_reader(master, writer, mode, source, boot));
	UT_ASSERT_EQ(ns_seen[NS_PARK], 1);
	UT_ASSERT_EQ(ns_seen[NS_ACK], 1);
	UT_ASSERT_EQ(ns_seen[NS_ACK_SENT], 1);
	UT_ASSERT_EQ(ns_pcm("reader-settled"), CLUSTER_NORMAL_STOP_READY);
	NM_REQUIRE(ns_settled_boundaries());
	return true;
}
static void
ns_x_resident_successor(uint8 mode)
{
	ClusterPcmResourceXBootstrapRound old = request_entry()->resource_x_bootstrap_round;
	ClusterPcmOwnSnapshot base;
	ResourceXDecodedAcquireIntent episode;
	ResourceXDecodedFrame prepared;
	ResourceXAcquisitionRef terminal;
	uint64 token = 0;
	uint32 header = request_header_lock(&request_buf);

	cluster_pcm_own_snapshot_locked(&request_buf, &base);
	UT_ASSERT_EQ(cluster_pcm_own_reservation_begin_exact(0, base.generation,
														 PCM_OWN_FLAG_GRANT_PENDING, &token),
				 CLUSTER_PCM_OWN_OK);
	UnlockBufHdr(&request_buf, header);
	UT_ASSERT_EQ(cluster_bufmgr_pcm_own_acquire_intent_exact(&request_buf, &base, token,
															 RESOURCE_X_ACQUIRE_RESIDENT,
															 &request_admission, NULL, &episode),
				 CLUSTER_PCM_OWN_OK);
	UT_ASSERT_EQ(cluster_pcm_lock_resource_x_acquire_round_step_exact(
					 &old.request.logical_assertion, old.current_master_node,
					 old.resource_formation, old.master_session_incarnation,
					 old.r4_record_generation, old.requester_sender_connection_generation,
					 old.master_ingress_connection_generation, 9000000, 8900000,
					 ++fake_pcm_clock_us, 10000, &base, &episode, &prepared, &terminal),
				 RESOURCE_X_BOOTSTRAP_ROUND_DISPATCH_REQUEST);
	if (!ut_current_failed) {
		UT_ASSERT_EQ(cluster_lms_outbound_enqueue_resource_x_acquire(
						 old.current_master_node, &prepared, &request_buf, &base, token,
						 RESOURCE_X_ACQUIRE_RESIDENT, mode, &request_admission),
					 CLUSTER_LMS_ENQUEUE_ADMITTED);
		UT_ASSERT_EQ(request_entry()->resource_x_bootstrap_round.request.target_mode, mode);
		UT_ASSERT(request_entry()->resource_x_bootstrap_round.request.assertion_sequence
				  > old.request.assertion_sequence);
	}
}

static void
ns_x_successor_probes(void)
{
	unsigned count = request_buf.pcm_state == PCM_STATE_N ? 2 : 1;
	for (unsigned i = 0; i < count; i++) {
		fflush(NULL);
		pid_t child = fork();
		UT_ASSERT(child >= 0);
		if (child == 0) {
			ns_x_resident_successor(i == 0 ? PCM_STATE_X : PCM_STATE_S);
			fflush(NULL);
			_exit(ut_current_failed ? 1 : 0);
		}
		if (child > 0)
			nm_wait_child(child);
	}
	ss_check_lifecycle = true;
	ss_lifecycle_probes();
	ss_check_lifecycle = false;
}

/* Schedule the next master decision after the real remote reader has S.
 * Its S->X needs this former X holder's invalidation witness. Transport the
 * typed peer frames through the real codec and the original holder FSM. */
static bool
ns_downgraded_source_stop(bool compatible)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ResourceXDecodedFrame release, grant = { 0 };
	HolderFixture holder = { 0 };
	ResourceXDecodedAcquireDecision *a;
	ResourceXIntentSlot send;
	ClusterICEnvelope env = { 0 };
	ResourceXWireReject reject;
	uint8 bytes[RESOURCE_X_SOURCE_COMPLETE_V11_BYTES];
	uint16 len;
	int reader;
	uint32 header;

	NM_REQUIRE(ns_settled_state(&state));
	NM_REQUIRE(nc_decode(state->settlement_retry.payload, RESOURCE_X_MSG_BLOCK_TO_N, sizeof(bytes),
						 &release));
	reader = release.common.logical_assertion.requester_node;
	UT_ASSERT_EQ(request_buf.pcm_state, PCM_STATE_S);
	grant.has_acquire_decision = true;
	grant.kind = RESOURCE_X_WIRE_AUTHORITY_GRANT;
	grant.common = release.common;
	grant.common.action_node = reader;
	grant.common.outcome = RESOURCE_X_OUTCOME_NONE;
	grant.common.observed_mode = PCM_STATE_S;
	grant.common.target_mode = PCM_STATE_X;
	grant.common.assertion_sequence++;
	grant.common.base_authority_generation = release.common.authority_generation;
	grant.common.authority_generation++;
	grant.body.acquire_decision = release.body.acquire_completion.decision;
	a = &grant.body.acquire_decision;
	a->episode.path = RESOURCE_X_ACQUIRE_RESIDENT;
	a->episode.base_generation = release.body.acquire_completion.native_generation;
	a->episode.reservation_token++;
	a->directory_mode = PCM_STATE_S;
	/* The directory still records this former X holder's past image. */
	a->pi_holders_bitmap |= UINT32_C(1) << cluster_node_id;
	a->holders_bitmap |= UINT32_C(1) << reader;
	a->holders[reader].grant_generation = release.common.authority_generation;
	a->holders[reader].boot_incarnation = a->episode.requester_incarnation;
	a->source_node = reader;
	a->source_kind = RESOURCE_X_ACQUIRE_SOURCE_LOCAL_CURRENT;
	a->source_service_generation = grant.common.authority_generation;
	a->required_holders_bitmap = UINT32_C(1) << cluster_node_id;
	a->enqueue_order++;
	if (compatible) {
		/* A third node reads from this same downgraded holder. */
		grant.common.logical_assertion.requester_node = 3;
		grant.common.action_node = 3;
		grant.common.observed_mode = PCM_STATE_N;
		grant.common.target_mode = PCM_STATE_S;
		a->episode.path = RESOURCE_X_ACQUIRE_FIRST_FILL;
		a->source_kind = RESOURCE_X_ACQUIRE_SOURCE_REMOTE_CURRENT;
		a->source_node = cluster_node_id;
		a->required_holders_bitmap = 0;
		holder_requester_node = 3;
	}
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_IMAGE_OR_GRANT, &grant, bytes,
											  sizeof(bytes), &len, &reject));
	NM_REQUIRE(nc_decode(bytes, RESOURCE_X_MSG_IMAGE_OR_GRANT, len, &grant));
	release.common = grant.common;
	release.common.action_node = cluster_node_id;
	release.common.outcome = RESOURCE_X_OUTCOME_OK;
	release.body.acquire_completion.decision = grant.body.acquire_decision;
	release.body.acquire_completion.decision_crc32c = grant.common.semantic_crc32c;
	release.body.acquire_completion.native_generation = a->episode.base_generation + 1;
	holder.block = grant;
	holder.block.kind = RESOURCE_X_WIRE_BLOCK_TO_N;
	holder.block.common.action_node = cluster_node_id;
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &holder.block, bytes,
											  sizeof(bytes), &len, &reject));
	NM_REQUIRE(nc_decode(bytes, RESOURCE_X_MSG_BLOCK_TO_N, len, &holder.block));
	NM_REQUIRE(cluster_pcm_lock_resource_x_gate_snapshot(&holder.gate));
	NM_REQUIRE(cluster_pcm_lock_resource_x_acquire_s_source_forward_exact(&holder.block,
																		  a->master_node, 77, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_probe(&holder.work));
	header = request_header_lock(&request_buf);
	cluster_pcm_own_snapshot_locked(&request_buf, &request_base);
	UnlockBufHdr(&request_buf, header);
	NM_REQUIRE(holder_capture(&holder) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(holder_finish(&holder) == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(cluster_pcm_lock_resource_x_source_drain_complete_exact(&holder.work,
																	   RESOURCE_X_APPLY_APPLIED)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_stage(&state->holder_image_intent, &send));
	NM_REQUIRE(nc_callback(&send));
	NM_REQUIRE(nc_stage(&state->holder_status_intent.slot, &send));
	NM_REQUIRE(nc_callback(&send));
	NM_REQUIRE(cluster_resource_x_wire_encode(RESOURCE_X_MSG_BLOCK_TO_N, &release, bytes,
											  sizeof(bytes), &len, &reject));
	NM_REQUIRE(nc_decode(bytes, RESOURCE_X_MSG_BLOCK_TO_N, len, &release));
	env.msg_type = RESOURCE_X_MSG_BLOCK_TO_N;
	env.source_node_id = a->master_node;
	env.dest_node_id = cluster_node_id;
	env.epoch = 17;
	env.payload_length = len;
	NM_REQUIRE(gcs_block_resource_x_source_settlement_ingress(&env, &release, 61)
			   == RESOURCE_X_APPLY_APPLIED);
	NM_REQUIRE(nc_stage(&state->holder_status_intent.slot, &send));
	NM_REQUIRE(nc_callback(&send));
	UT_ASSERT_EQ(request_buf.pcm_state, compatible ? PCM_STATE_S : PCM_STATE_N);
	UT_ASSERT_EQ(ns_pcm(compatible ? "X-S-S-after-source-ACK" : "X-S-N-after-source-ACK"),
				 CLUSTER_NORMAL_STOP_READY);
	return ns_settled_boundaries();
}

static void
ns_install_source_wal(void)
{
	if (nt_source_mode == PCM_STATE_X)
		(void)writeback_install_wal();
	else {
		/* The other process has its own writer identity in the same database. */
		local_pi_writer.claim.identity.system_identifier = 123;
		local_pi_writer.claim.identity.storage_uuid[0] = 10;
		local_pi_writer.claim.database_incarnation = 12;
		local_pi_writer_ready = true;
		pg_atomic_fetch_or_u32(&request_buf.state, BM_PERMANENT);
	}
}

static void
ns_staged_source_ack(const ClusterPcmResourceXMasterState *state)
{
	if (nt_source_mode == PCM_STATE_X) {
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(state->holder_status_intent.slot.state, RESOURCE_X_INTENT_SLOT_STAGED);
		UT_ASSERT_EQ(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_PENDING);
	}
}

/* Run a second service while the original local PI is still outstanding. */
static int ns_next_share_service;
static bool
ns_pi_checkpoint(void)
{
	ClusterPcmResourceXMasterState *state = NULL;
	ClusterPcmLocalPiSnapshotV1 pi;
	NM_REQUIRE(ns_settled_state(&state));
	NM_REQUIRE(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_PENDING);
	state->pi_carrier.transport_refs = 1;
	UT_ASSERT_NE(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	state->pi_carrier.transport_refs = 0;
	state->settlement_retry.pending = 1;
	UT_ASSERT_NE(stop_pcm_poll(false, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	state->settlement_retry.pending = 0;
	{
		bool under = IsUnderPostmaster;
		IsUnderPostmaster = true;
		UT_ASSERT_EQ(cluster_pcm_normal_stop_local_checkpoint_poll(NULL, NULL, NULL),
					 CLUSTER_NORMAL_STOP_READY);
		IsUnderPostmaster = under;
	}
	UT_ASSERT_EQ(ns_pcm("PI-only-before-checkpoint"), CLUSTER_NORMAL_STOP_READY);
	if (ns_next_share_service != 0) {
		NM_REQUIRE(ns_downgraded_source_stop(ns_next_share_service == 1));
		UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
		UT_ASSERT_EQ(state->pi_carrier.transport_refs, 0);
	} else
		ns_x_successor_probes();
	MyAuxProcType = CheckpointerProcess;
	stop_pi_cut_allowed = false;
	UT_ASSERT_EQ(stop_pcm_retire(), CLUSTER_NORMAL_STOP_INVALID);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 1);
	stop_pi_cut_allowed = true;
	UT_ASSERT_EQ(stop_pcm_retire(), CLUSTER_NORMAL_STOP_READY);
	UT_ASSERT_EQ(state->pi_carrier.pi_refs, 0);
	UT_ASSERT_EQ(state->holder_image.valid, 0);
	UT_ASSERT(cluster_pcm_local_pi_snapshot_v1(request_buf.tag, &pi));
	UT_ASSERT_EQ(pi.first.record_start, 0);
	UT_ASSERT_EQ(pi.last.record_start, 0);
	UT_ASSERT_EQ(stop_pcm_poll(true, NULL, NULL, NULL), CLUSTER_NORMAL_STOP_READY);
	return true;
}
static bool
ns_writer(int master, int reader, int mode)
{
	if (ns_successor_x) {
		ClusterPcmXWriterLedgerEntry *entry;
		ns_roles(false);
		NM_REQUIRE(xt_requester(master, reader, mode, 2, 101));
		entry = rx_prepare(NULL);
		NM_REQUIRE(entry != NULL);
		NM_REQUIRE(xt_use_writer(entry, true));
		holder_writes = holder_write_notes = holder_output_wakes = holder_wal_flushes = 0;
		holder_written_wal_flushes = 0;
		holder_redirty = false;
		local_pi_writer_ready = local_pi_covered = false;
		BufferDescriptorGetContentLock(&request_buf)->tranche = LWTRANCHE_BUFFER_CONTENT;
		ns_roles(true);
		NM_REQUIRE(nt_holder(master, reader, mode));
		ns_quiet_pi_probe(nt_install_source_wal != NULL);
		if (nt_install_source_wal)
			return ns_pi_checkpoint();
		NM_REQUIRE(ns_settled_boundaries());
		ns_x_successor_probes();
		return true;
	}
	NM_REQUIRE(hc_writer(master, reader, mode));
	if (nt_install_source_wal)
		return ns_pi_checkpoint();
	UT_ASSERT_EQ(ns_seen[NS_PARK], 1);
	UT_ASSERT_EQ(ns_seen[NS_ACK], 1);
	UT_ASSERT_EQ(ns_seen[NS_ACK_SENT], 1);
	if (hc_order == 0 && !hc_inject_error)
		ns_x_successor_probes();
	UT_ASSERT_EQ(ns_pcm("writer-settled"), CLUSTER_NORMAL_STOP_READY);
	NM_REQUIRE(ns_settled_boundaries());
	if (!hc_inject_error)
		NM_REQUIRE(ns_downgraded_source_stop(hc_order != 0));
	return true;
}
static void
ns_run(int order, bool error)
{
	hc_order = order;
	hc_inject_error = error;
	hc_releases = hc_errors = hc_drains = hc_seed_calls = 0;
	memset(hc_locks, 0, sizeof(hc_locks));
	memset(hc_owners, 0, sizeof(hc_owners));
	memset(ns_seen, 0, sizeof(ns_seen));
	nt_master_role = ns_master;
	nt_holder_role = ns_writer;
	nt_requester = ns_reader;
	nt_run(5);
}
UT_TEST(test_stop_observes_forward_reader_drain_and_unoffered_ACK)
{
	ns_run(0, false);
}
UT_TEST(test_stop_observes_reverse_reader_drain_and_unoffered_ACK)
{
	ns_run(1, false);
}
UT_TEST(test_stop_observes_forward_reader_ERROR_without_clearing_debt)
{
	ns_run(0, true);
}
UT_TEST(test_stop_observes_reverse_reader_ERROR_without_clearing_debt)
{
	ns_run(1, true);
}
UT_TEST(test_stop_accepts_new_X_after_original_S_source_retirement)
{
	ns_successor_x = true;
	ns_run(0, false);
	ns_successor_x = false;
}
UT_TEST(test_downgraded_X_checkpoint_retires_WAL_PI)
{
	nt_source_ack_staged = ns_staged_source_ack;
	nt_install_source_wal = ns_install_source_wal;
	ns_run(0, false);
	nt_install_source_wal = NULL;
	nt_source_ack_staged = NULL;
}
UT_TEST(test_unchanged_shared_source_serves_next_reader_before_PI_checkpoint)
{
	ns_next_share_service = 1;
	nt_install_source_wal = ns_install_source_wal;
	ns_run(0, false);
	nt_install_source_wal = NULL;
	ns_next_share_service = 0;
}
UT_TEST(test_invalidated_non_source_keeps_local_PI_until_checkpoint)
{
	ns_next_share_service = 2;
	nt_install_source_wal = ns_install_source_wal;
	ns_run(0, false);
	nt_install_source_wal = NULL;
	ns_next_share_service = 0;
}
UT_TEST(test_revoked_X_checkpoint_retires_WAL_PI)
{
	nt_source_ack_staged = ns_staged_source_ack;
	nt_install_source_wal = ns_install_source_wal;
	ns_successor_x = true;
	ns_run(0, false);
	ns_successor_x = false;
	nt_install_source_wal = NULL;
	nt_source_ack_staged = NULL;
}
int
main(void)
{
	setvbuf(stdout, NULL, _IONBF, 0);
	UT_PLAN(9);
	UT_RUN(test_stop_observes_forward_reader_drain_and_unoffered_ACK);
	UT_RUN(test_stop_observes_reverse_reader_drain_and_unoffered_ACK);
	UT_RUN(test_stop_observes_forward_reader_ERROR_without_clearing_debt);
	UT_RUN(test_stop_observes_reverse_reader_ERROR_without_clearing_debt);
	UT_RUN(test_stop_accepts_new_X_after_original_S_source_retirement);
	UT_RUN(test_downgraded_X_checkpoint_retires_WAL_PI);
	UT_RUN(test_revoked_X_checkpoint_retires_WAL_PI);
	UT_RUN(test_unchanged_shared_source_serves_next_reader_before_PI_checkpoint);
	UT_RUN(test_invalidated_non_source_keeps_local_PI_until_checkpoint);
	UT_DONE();
	return ut_failed_count == 0 ? 0 : 1;
}

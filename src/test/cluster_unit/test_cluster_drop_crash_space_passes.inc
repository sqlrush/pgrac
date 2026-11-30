/* Fresh E1 plans reread the original complete group on the partially retired
 * filesystem. Only the formation/fence and ordinary SPACE-owner call boundary
 * below are controlled. The plan, its pass-1 check, pass-2 installation gate,
 * sealed SIDE input and group-witness checks are the production functions. */
#include "cluster/cluster_cold_recovery.h"
#include "cluster/cluster_space_storage.h"

static ClusterWalSourceRef
drop_pass_claim(void)
{
	ClusterWalSourceRef source = { 0 };

	source.claim.identity.system_identifier = UINT64_C(0x11223344);
	memset(source.claim.identity.storage_uuid, 0x44, 16);
	memset(source.claim.identity.authority_uuid, 0x55, 16);
	source.claim.identity.origin_node_id = 2;
	source.claim.identity.origin_thread_id = 3;
	source.claim.identity.origin_owner_incarnation = 19;
	source.claim.identity.thread_claim_created_at = 1;
	source.claim.identity.root_lineage_seq = 1;
	source.claim.database_incarnation = 42;
	source.claim.max_config_generation = 4;
	memset(source.claim.claim_sha256, 0x66, 32);
	source.timeline = 7;
	return source;
}

static ClusterColdTypedV1 *drop_pass_typed;
static unsigned drop_pass_fresh_calls, drop_pass_refuse_call;
static unsigned drop_pass_ordinary_checks, drop_pass_ordinary_installs;

bool
cluster_cold_typed_sources_current_v1(ClusterColdTypedV1 *typed,
									 struct ClusterRecoveryFencePlan *fence)
{
	return typed == drop_pass_typed && fence == (struct ClusterRecoveryFencePlan *)typed
		   && ++drop_pass_fresh_calls != drop_pass_refuse_call;
}

bool
cluster_cold_space_check_v1(void *arg, const RelFileLocator *locator,
	const ClusterColdSpaceInputV1 *inputs, uint32 count, uint32 *order)
{
	const ClusterColdObserverV1 *observer = arg;
	ClusterSpaceIdentityKey key = { 0 };
	ClusterSpaceRecoveryInput input;
	ClusterSpaceColdSourceV1 source;

	if (count != 1 || inputs[0].kind != CLUSTER_COLD_SPACE_DROP)
		return false;
	drop_pass_ordinary_checks++;
	key.locator = *locator;
	key.system_identifier = observer->system_identifier;
	key.database_incarnation = observer->database_incarnation;
	memcpy(key.storage_uuid, observer->storage_uuid, sizeof(key.storage_uuid));
	input = (ClusterSpaceRecoveryInput){ inputs[0].payload, inputs[0].payload_length };
	source = (ClusterSpaceColdSourceV1){ .origin_thread = 3, .end_rec_ptr = inputs[0].end_rec_ptr };
	order[0] = 0;
	return drop_crash_space_already(&key, &input, &source);
}

bool
cluster_space_cold_install_v1(const ClusterSpaceIdentityKey *key,
	const ClusterSpaceRecoveryInput *inputs, const ClusterSpaceColdSourceV1 *sources,
	uint32 count, uint32 through, uint8 shrink_forks)
{
	drop_pass_ordinary_installs++;
	return through < count && shrink_forks == 0
		   && drop_crash_space_already(key, &inputs[through], &sources[through]);
}

static bool
drop_pass_data(void *arg, const RfPageIdentityV1 *page, ClusterColdDataV1 *out)
{
	return false; /* The two typed tombstones have no PAGE inputs. */
}

static void
check_drop_passes(const RfSideOnlinePlanV1 *side, uint32 index, uint32 retired_ordinal)
{
	ClusterColdTypedV1 *typed = calloc(1, sizeof(*typed));
	ClusterColdRecordV1 record = { 0 };
	ClusterColdSpaceOpV1 effects[2] = { 0 };
	ClusterColdSpaceInputV1 at[2];
	ClusterSpaceStructureChange change;
	ClusterSpaceReservationChange advance = space_advance_fixture();
	uint8 advance_bytes[CLUSTER_SPACE_RESERVATION_WAL_BYTES];
	RfSideOnlineOperationV1 operation;
	ClusterColdDetailV1 detail;
	RelFileLocator loc;
	uint32 count, relation, input_pos, order[2] = { 0 };

	if (typed == NULL)
		abort();
	UT_ASSERT(rf_side_online_plan_operation_v1(side, index, &operation));
	UT_ASSERT_EQ(operation.xact.space_drop_count, lengthof(effects));
	if (operation.xact.space_drop_count != lengthof(effects) || retired_ordinal >= lengthof(effects))
		goto done;
	typed->sources[0] = drop_pass_claim();
	typed->participant_count = typed->replay_count = 1;
	typed->participants[0] = (ClusterColdParticipantV1){ .thread_id = 3, .timeline = 7,
		.owner_incarnation = 19, .physical_lower = 100, .native_redo = 100,
		.tail_end = operation.identity.record.end_rec_ptr };
	typed->observer.system_identifier = typed->sources[0].claim.identity.system_identifier;
	typed->observer.database_incarnation = typed->sources[0].claim.database_incarnation;
	memcpy(typed->observer.storage_uuid, typed->sources[0].claim.identity.storage_uuid, 16);
	drop_pass_typed = typed;
	drop_pass_fresh_calls = drop_pass_refuse_call = 0;
	drop_pass_ordinary_checks = drop_pass_ordinary_installs = 0;
	UT_ASSERT_EQ(cluster_cold_plan_create_v1(typed->participants, 1, 8 * 1024 * 1024,
											 &typed->plan), CLUSTER_COLD_OK);
	UT_ASSERT_EQ(cluster_cold_plan_set_space_check_v1(typed->plan,
							cluster_cold_typed_space_check_v1, typed), CLUSTER_COLD_OK);
	record.read_rec_ptr = 100;
	record.end_rec_ptr = operation.identity.record.read_rec_ptr;
	record.rmid = RM_XLOG_ID;
	record.scn = 1;
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(typed->plan, 0, &record), CLUSTER_COLD_OK);
	record.prev_rec_ptr = record.read_rec_ptr;
	record.read_rec_ptr = operation.identity.record.read_rec_ptr;
	record.end_rec_ptr = operation.identity.record.end_rec_ptr;
	record.rmid = operation.identity.record.rmid;
	record.info = operation.identity.record.info;
	record.record_crc = operation.identity.record.record_crc;
	record.source_xid = operation.xact.xid;
	record.scn = 999;
	record.space_count = lengthof(effects);
	record.space_ops = effects;
	for (uint32 i = 0; i < lengthof(effects); i++) {
		effects[i].kind = CLUSTER_COLD_SPACE_DROP;
		effects[i].payload = operation.owned_payload + operation.xact.space_drop_offset
							  + (Size)i * CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		effects[i].payload_length = CLUSTER_SPACE_STRUCTURE_WAL_BYTES;
		UT_ASSERT(cluster_space_structure_wal_decode(effects[i].payload, effects[i].payload_length,
													 &change));
		effects[i].locator = change.identity.result.key.locator;
		memcpy(effects[i].before_incarnation, change.identity.expected.incarnation, 16);
	}
	UT_ASSERT_EQ(cluster_cold_plan_feed_v1(typed->plan, 0, &record), CLUSTER_COLD_OK);
	detail = cluster_cold_plan_seal_v1(typed->plan, drop_pass_data, NULL, NULL);
	UT_ASSERT_EQ(detail, CLUSTER_COLD_OK);
	if (detail != CLUSTER_COLD_OK)
		goto done;
	UT_ASSERT_EQ(drop_pass_ordinary_checks, 1); /* Only the retained member has both pages. */
	UT_ASSERT(cluster_cold_plan_step_space_v1(typed->plan, 0, retired_ordinal, &relation, &input_pos));
	UT_ASSERT(cluster_cold_plan_space_relation_v1(typed->plan, relation, &loc, &count));
	UT_ASSERT_EQ(count, 1);
	UT_ASSERT(cluster_cold_plan_space_input_v1(typed->plan, relation, input_pos, &at[0]));
	UT_ASSERT_EQ(at[0].record_drop_count, 2);
	UT_ASSERT_EQ(at[0].record_crc, record.record_crc);
	UT_ASSERT_EQ(at[0].xid, record.source_xid);
	UT_ASSERT(cluster_cold_typed_space_install_v1(typed, (struct ClusterRecoveryFencePlan *)typed,
												 relation, input_pos, true));
	UT_ASSERT_EQ(drop_pass_fresh_calls, 2);
	UT_ASSERT_EQ(drop_pass_ordinary_installs, 0);
	drop_pass_refuse_call = drop_pass_fresh_calls + 2;
	UT_ASSERT(!cluster_cold_typed_space_install_v1(typed, (struct ClusterRecoveryFencePlan *)typed,
												  relation, input_pos, true));
	UT_ASSERT_EQ(drop_pass_ordinary_installs, 0);
	typed->participants[0].owner_incarnation++;
	UT_ASSERT(!cluster_cold_typed_space_check_v1(typed, &loc, at, 1, order));
	typed->participants[0].owner_incarnation--;
	at[0].record_crc ^= 1;
	UT_ASSERT(!cluster_cold_typed_space_check_v1(typed, &loc, at, 1, order));
	at[0].record_crc ^= 1;
	at[1] = at[0];
	at[1].kind = CLUSTER_COLD_SPACE_CREATE;
	UT_ASSERT(!cluster_cold_typed_space_check_v1(typed, &loc, at, 2, order));
	advance.before.identity.key.locator = advance.result.identity.key.locator = loc;
	UT_ASSERT(cluster_space_reservation_wal_encode(&advance, advance_bytes, sizeof(advance_bytes)));
	at[1].kind = CLUSTER_COLD_SPACE_ADVANCE;
	at[1].payload = advance_bytes;
	at[1].payload_length = sizeof(advance_bytes);
	UT_ASSERT(cluster_cold_typed_space_check_v1(typed, &loc, at, 2, order));
	UT_ASSERT_EQ(order[0], 1);
	UT_ASSERT_EQ(order[1], 0);
done:
	cluster_cold_plan_destroy_v1(&typed->plan);
	drop_pass_typed = NULL;
	free(typed);
}

/* Read the original holder's first and last retained WAL references. */
#include "postgres.h"

#include "cluster/cluster_pi_write.h"
#include "cluster/cluster_wal_thread.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(test_pi_recovery_holder);

static void
append_hex(StringInfo out, const uint8 *value, Size nbytes)
{
	for (Size i = 0; i < nbytes; i++)
		appendStringInfo(out, "%02x", value[i]);
}

static void
append_binding(StringInfo out, const ClusterPageWalBindingV1 *binding, const BufferTag *tag,
			   uint64 system_identifier)
{
	const ClusterWalThreadClaimRefV2 *claim = &binding->source.claim;
	const ClusterControlRootIdentity *writer = &claim->identity;
	const RfPageIdentityV1 *page = &binding->identity;
	static const uint8 zero_incarnation[16] = {0};

	if (!cluster_wal_claim_v2_ref_valid(claim) || binding->source.timeline == 0
		|| writer->system_identifier != system_identifier || page->system_identifier != system_identifier
		|| memcmp(page->storage_uuid, writer->storage_uuid, sizeof(page->storage_uuid)) != 0
		|| !RelFileLocatorEquals(page->locator, BufTagGetRelFileLocator(tag))
		|| page->forknum != tag->forkNum || page->blockno != tag->blockNum
		|| binding->record_start == 0 || binding->record_end <= binding->record_start
		|| binding->version.mutation_token == 0
		|| memcmp(binding->version.segment_incarnation, zero_incarnation, 16) == 0)
		elog(ERROR, "target PI has no exact retained WAL binding");

	appendStringInfo(out, "{\"node\":%d,\"thread\":%u,\"boot\":\"%016" INT64_MODIFIER
					 "x\",\"generation\":\"" UINT64_FORMAT "\",\"timeline\":%u,\"claim\":\"",
					 writer->origin_node_id, writer->origin_thread_id, writer->origin_owner_incarnation,
					 writer->root_lineage_seq, binding->source.timeline);
	append_hex(out, claim->claim_sha256, sizeof(claim->claim_sha256));
	appendStringInfoString(out, "\",\"incarnation\":\"");
	append_hex(out, binding->version.segment_incarnation, 16);
	appendStringInfo(out, "\",\"scn\":\"%016" INT64_MODIFIER "x\",\"start\":\"%016" INT64_MODIFIER
					 "x\",\"end\":\"%016" INT64_MODIFIER "x\",\"crc\":%u}",
					 (uint64) binding->version.mutation_token, binding->record_start, binding->record_end,
					 binding->record_crc);
}

Datum
test_pi_recovery_holder(PG_FUNCTION_ARGS)
{
	RelFileLocator locator = {PG_GETARG_OID(0), PG_GETARG_OID(1), PG_GETARG_OID(2)};
	ClusterWalSourceRef writer, after;
	ClusterPcmLocalPiSnapshotV1 held;
	BufferTag tag;
	StringInfoData out;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
						errmsg("local PI observation requires superuser")));
	InitBufferTag(&tag, &locator, MAIN_FORKNUM, 0);
	if (!cluster_wal_thread_current_v2_ref(&writer)
		|| !cluster_pcm_local_pi_snapshot_v1(tag, &held)
		|| !BufferTagsEqual(&tag, &held.resource)
		|| held.revision == 0 || !held.first.record_start || !held.last.record_start
		|| memcmp(held.first.version.segment_incarnation, held.last.version.segment_incarnation, 16) != 0
		|| !cluster_wal_thread_current_v2_ref(&after)
		|| memcmp(&writer, &after, sizeof(writer)) != 0)
		PG_RETURN_NULL();

	initStringInfo(&out);
	appendStringInfo(&out, "{\"tag\":\"%u/%u/%u/0/0\",\"system_identifier\":\"" UINT64_FORMAT
					 "\",\"node\":%d,\"boot\":\"%016" INT64_MODIFIER "x\",\"revision\":\"" UINT64_FORMAT
					 "\",\"binding\":\"" UINT64_FORMAT "\",\"first\":",
					 tag.spcOid, tag.dbOid, tag.relNumber, writer.claim.identity.system_identifier,
					 writer.claim.identity.origin_node_id, writer.claim.identity.origin_owner_incarnation,
					 held.revision, held.binding_generation);
	append_binding(&out, &held.first, &tag, writer.claim.identity.system_identifier);
	appendStringInfoString(&out, ",\"last\":");
	append_binding(&out, &held.last, &tag, writer.claim.identity.system_identifier);
	appendStringInfoChar(&out, '}');
	PG_RETURN_TEXT_P(cstring_to_text(out.data));
}

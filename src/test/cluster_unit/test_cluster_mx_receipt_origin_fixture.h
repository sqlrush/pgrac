#ifndef TEST_CLUSTER_MX_RECEIPT_ORIGIN_FIXTURE_H
#define TEST_CLUSTER_MX_RECEIPT_ORIGIN_FIXTURE_H

/* Keep the receiver's production envelope check in front of the fixture's
 * receipt-table write. The remote FullXid is an input to that write. */
#include "cluster/cluster_ko.h"
#include "test_cluster_mx_origin_codec.inc"

static ClusterCtrcPrepareResult
ctrc_receipt_prepare_shared_internal(
	const ClusterCtrcTxnKeyV1 *key, const ClusterCtrcParticipantIdentity *receiver,
	uint32 grant, const ClusterCtrcPublicationIdV1 *publication,
	const ClusterCtrcTargetV1 *target, ClusterCtrcReceiptHandle *handle,
	const ClusterKoPeerAdmissionV3 *continuation, ClusterCtrcPreparePath *path,
	const FullTransactionId *full)
{
	UT_ASSERT(continuation == NULL && path == NULL);
	UT_ASSERT(full != NULL && FullTransactionIdIsNormal(*full));
	UT_ASSERT_EQ(XidFromFullTransactionId(*full), key->xid);
#if defined(HISTORY_WRITER_PUBLICATION_FIXTURE) || defined(MX_OPERATION_RECEIPT_FIXTURE)
	return cluster_ctrc_receipt_prepare_shared(key, receiver, grant, publication,
											  target, handle);
#else
	abort();
#endif
}

#include "test_cluster_mx_history_prepare_origin.inc"

#endif

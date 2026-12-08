/* Process-local classification of an unmet Resource-X precondition. */
#ifndef CLUSTER_PCM_DECISION_H
#define CLUSTER_PCM_DECISION_H

#include "cluster/cluster_pcm_lock.h"

typedef enum ClusterPcmDecisionKind {
	CLUSTER_PCM_DECISION_NONE = 0,
	CLUSTER_PCM_DECISION_WAIT,
	CLUSTER_PCM_DECISION_RESAMPLE,
	CLUSTER_PCM_DECISION_REFUSE
} ClusterPcmDecisionKind;

typedef struct ClusterPcmDecision {
	ClusterPcmDecisionKind kind;
	ResourceXApplyResult result;
	int site;
	const char *predicate;
	uint64 actual;
	uint64 expected;
	const char *owner;
	const char *event;
	uint64 owner_generation;
} ClusterPcmDecision;

/* Names must have static storage duration. The observing caller retains its
 * own deadline, pins and any obligations acquired before classification. */
static inline ClusterPcmDecision
cluster_pcm_decide_wait(int site, const char *predicate, uint64 actual, uint64 expected,
						const char *owner, uint64 owner_generation, const char *event)
{
	Assert(owner && event);
	return (ClusterPcmDecision){ CLUSTER_PCM_DECISION_WAIT,
								 RESOURCE_X_APPLY_LOCAL_WAIT,
								 site,
								 predicate,
								 actual,
								 expected,
								 owner,
								 event,
								 owner_generation };
}

static inline ClusterPcmDecision
cluster_pcm_decide_resample(int site, const char *predicate, uint64 actual, uint64 expected)
{
	return (ClusterPcmDecision){ CLUSTER_PCM_DECISION_RESAMPLE,
								 RESOURCE_X_APPLY_REOBSERVE,
								 site,
								 predicate,
								 actual,
								 expected,
								 NULL,
								 NULL,
								 0 };
}

static inline ClusterPcmDecision
cluster_pcm_decide_refuse(int site, const char *predicate, uint64 actual, uint64 expected,
						  ResourceXApplyResult result)
{
	Assert(result == RESOURCE_X_APPLY_STALE || result == RESOURCE_X_APPLY_BAD_STATE
		   || result == RESOURCE_X_APPLY_INVALID || result == RESOURCE_X_APPLY_RECOVERY_BLOCKED);
	return (ClusterPcmDecision){
		CLUSTER_PCM_DECISION_REFUSE, result, site, predicate, actual, expected, NULL, NULL, 0
	};
}

#endif

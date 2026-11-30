/* Reopen SPACE with a fresh set of buffers and source owners for each
 * attempt. The only shared state with the native unlink fixture is DATA. */
#include "postgres.h"

#include <sys/wait.h>
#include <unistd.h>

#include "cluster/storage/cluster_drop_witness.h"
#include "test_cluster_drop_crash_files.h"
#include "test_cluster_drop_crash_space.h"
#include "unit_test.h"

static char owner_program[MAXPGPATH];
static XLogRecPtr retained_tail;

void
drop_crash_space_set_tail(XLogRecPtr tail)
{
	retained_tail = tail;
}

bool
drop_crash_space_program(const char *argv0)
{
	char self[MAXPGPATH];

	if (find_my_exec(argv0, self) != 0)
		return false;
	get_parent_directory(self);
	join_path_components(owner_program, self, "test_cluster_space_recovery");
	return access(owner_program, X_OK) == 0;
}

static bool
drop_space_run(const char *action, const DropCrashSpaceRequest *request)
{
	char path[MAXPGPATH];
	FILE *stream;
	pid_t pid, waited;
	int status;

	if (!drop_files_path(request->key.locator, SPACE_FORKNUM, path))
		return false;
	stream = tmpfile();
	if (stream == NULL || fwrite(request, sizeof(*request), 1, stream) != 1
		|| fflush(stream) != 0 || fseek(stream, 0, SEEK_SET) != 0) {
		UT_ASSERT(false);
		if (stream != NULL)
			fclose(stream);
		return false;
	}
	pid = fork();
	if (pid == 0) {
		if (dup2(fileno(stream), STDIN_FILENO) >= 0)
			execl(owner_program, owner_program, "--drop-window", action, path, (char *)NULL);
		_exit(2);
	}
	fclose(stream);
	if (pid < 0) {
		UT_ASSERT(false);
		return false;
	}
	do {
		waited = waitpid(pid, &status, 0);
	} while (waited < 0 && errno == EINTR);
	/* Refusal is an ordinary test outcome. A broken helper must fail even
	 * a case that expects a refusal. */
	if (waited != pid || !WIFEXITED(status) || WEXITSTATUS(status) > 1) {
		UT_ASSERT(false);
		return false;
	}
	return WEXITSTATUS(status) == 0;
}

bool
drop_crash_space_seed(const ClusterSpaceStructureChange *drop, XLogRecPtr tail)
{
	DropCrashSpaceRequest request = { .key = drop->identity.expected.key };

	drop_crash_space_set_tail(tail);
	request.retained_tail = retained_tail;
	return cluster_space_structure_wal_encode(drop, request.payload, sizeof(request.payload))
		   && drop_space_run("seed", &request);
}

bool
drop_crash_space_install(const RfSideOnlinePlanV1 *side, uint32 index)
{
	RfSideOnlineOperationV1 op;
	RfSideSpaceContributionV1 contribution;
	DropCrashSpaceRequest request = { 0 };
	bool retired[2] = { false };

	if (!rf_side_online_plan_operation_v1(side, index, &op) || op.history_only
		|| op.kind != RF_SIDE_ONLINE_OPERATION_XACT || op.xact.space_drop_count == 0
		|| op.xact.space_drop_count > lengthof(retired)
		|| op.xact.space_drop_offset > op.owned_payload_length
		|| op.owned_payload_length - op.xact.space_drop_offset
			!= (uint64)op.xact.space_drop_count * sizeof(request.payload))
		return false;
	request.retained_tail = retained_tail;
	request.source.origin_thread = op.identity.record.origin_thread;
	request.source.end_rec_ptr = op.identity.record.end_rec_ptr;
	for (uint32 i = 0; i < op.xact.space_drop_count; i++) {
		if (!rf_side_online_plan_space_contribution_v1(side, index, i, &contribution))
			return false;
		request.key = contribution.result.key;
		memcpy(request.payload, op.owned_payload + op.xact.space_drop_offset
			   + (Size)i * sizeof(request.payload), sizeof(request.payload));
		if (i == 0 && op.xact.space_drop_count > 1) {
			ClusterDropWitnessV1 group = {
				.system_identifier = request.key.system_identifier,
				.database_incarnation = request.key.database_incarnation,
				.origin_thread = op.identity.record.origin_thread,
				.read_rec_ptr = op.identity.record.read_rec_ptr,
				.end_rec_ptr = op.identity.record.end_rec_ptr,
				.xid = op.xact.xid,
				.record_crc = op.identity.record.record_crc,
				.count = op.xact.space_drop_count,
				.payload = op.owned_payload + op.xact.space_drop_offset
			};

			memcpy(group.storage_uuid, request.key.storage_uuid, sizeof(group.storage_uuid));
			if (cluster_drop_witness_probe(&group, retired) < 0)
				return false;
		}
		if (retired[i])
			continue;
		if (!drop_space_run("install", &request))
			return false;
	}
	return true;
}

bool
drop_crash_space_already(const ClusterSpaceIdentityKey *key, const ClusterSpaceRecoveryInput *input,
						 const ClusterSpaceColdSourceV1 *source)
{
	DropCrashSpaceRequest request;

	if (key == NULL || input == NULL || input->data == NULL
		|| input->length != sizeof(request.payload) || source == NULL)
		return false;
	memset(&request, 0, sizeof(request));
	request.key = *key;
	request.retained_tail = retained_tail;
	request.source = *source;
	memcpy(request.payload, input->data, sizeof(request.payload));
	return drop_space_run("already", &request);
}

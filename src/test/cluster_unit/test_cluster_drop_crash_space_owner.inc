/* Only the bytes of the original file and the selected WAL input survive
 * exec. ROOT, pin and serial guard model the already formed cold owner. */
#include <sys/stat.h>
#include "test_cluster_drop_crash_space.h"

static int
drop_window_owner(const char *action, const char *path)
{
	DropCrashSpaceRequest request;
	ClusterSpaceStructureChange drop;
	ClusterSpaceRecoveryInput input;
	struct stat st;
	bool seed = strcmp(action, "seed") == 0;
	bool install = strcmp(action, "install") == 0;
	bool already = strcmp(action, "already") == 0;
	bool ok = false;

	if ((!seed && !install && !already) || fread(&request, sizeof(request), 1, stdin) != 1
		|| fgetc(stdin) != EOF || ferror(stdin))
		return 2;
	if (!cluster_space_structure_wal_decode(request.payload, sizeof(request.payload), &drop)
		|| drop.identity.action != CLUSTER_SPACE_WAL_TOMBSTONE)
		return 1;

	MyAuxProcType = StartupProcess;
	CurrentResourceOwner = source_owner;
	cold_origins = expected_origins = 1;
	expected_upper = request.retained_tail;
	duties[0].system_identifier = UINT64_C(0x11223344);
	memset(duties[0].storage_uuid, 0x44, sizeof(duties[0].storage_uuid));
	duties[0].origin_thread_id = 3;
	duties[0].origin_owner_incarnation = 19;
	roots[0].identity = duties[0];
	roots[0].checkpoint_tli = roots[0].tail_tli = 7;
	roots[0].checkpoint_lower_lsn = source_redo[0] = 100;
	roots[0].validated_tail_lsn_exclusive = request.retained_tail;
	source_database[0] = 42;
	serials[0].held = true;
	serials[0].mode = CLUSTER_RECOVERY_SERIAL_COLD_FORMED;
	serials[0].duty = duties[0];
	sources[0].root_snapshot = &roots[0];
	sources[0].root_token = &root_tokens[0];
	sources[0].duty = &duties[0];
	sources[0].retention_pin = (void *)3;
	sources[0].serial_guard = &serials[0];
	key = request.key;
	exists = structural = permitted = checksums = true;
	existing_blocks = 2;
	fail_write_block = corrupt_after_sync_block = -1;
	BufferBlocks = pages[0].data;
	for (BlockNumber i = 0; i < 2; i++) {
		descriptors[i].bufferdesc.buf_id = i;
		pg_atomic_init_u32(&descriptors[i].bufferdesc.state,
						   BM_VALID | BM_TAG_VALID | BM_PERMANENT);
		InitBufferTag(&descriptors[i].bufferdesc.tag, &key.locator, SPACE_FORKNUM, i);
	}

	/* The fixture already created the fork. Never create a missing file
	 * while observing a retry or an already-applied tombstone. */
	file = fopen(path, "r+b");
	if (file == NULL)
		return errno == ENOENT ? 1 : 2;
	if (seed) {
		ok = cluster_space_identity_page_encode(&drop.identity.expected, drop.identity.before_token,
												pages[0].data, BLCKSZ)
			 && cluster_space_reservation_page_encode(&drop.reservation.before,
													  drop.reservation.before_token, pages[1].data,
													  BLCKSZ);
		for (BlockNumber i = 0; ok && i < 2; i++)
			ok = pwrite(fileno(file), PageSetChecksumCopy(pages[i].data, i), BLCKSZ,
						(off_t)i * BLCKSZ) == BLCKSZ;
		ok = ok && ftruncate(fileno(file), 2 * BLCKSZ) == 0 && fsync(fileno(file)) == 0;
	} else if (fstat(fileno(file), &st) == 0 && st.st_size == 2 * BLCKSZ) {
		for (BlockNumber i = 0; i < 2; i++)
			if (pread(fileno(file), pages[i].data, BLCKSZ, (off_t)i * BLCKSZ) != BLCKSZ
				|| !PageIsVerifiedForFork(pages[i].data, SPACE_FORKNUM, i, 0))
				goto done;
		input = (ClusterSpaceRecoveryInput){ request.payload, sizeof(request.payload) };
		if (install) {
			required_source_sync_mask = 1;
			ok = cluster_space_recovery_cold_relation_install_v1(&key, &input, &request.source,
																 1, 0, 0);
			UT_ASSERT(!ok || (source_sync_mask == 1 && writes == 2 && syncs != 0));
		} else {
			ok = cluster_space_recovery_cold_drop_already_v1(&key, &input, &request.source);
			UT_ASSERT(writes == 0);
		}
		UT_ASSERT(!pins && !locks && !hw_held && CurrentResourceOwner == source_owner);
	}
done:
	if (fclose(file) != 0 || ut_current_failed != 0)
		return 2;
	return ok ? 0 : 1;
}

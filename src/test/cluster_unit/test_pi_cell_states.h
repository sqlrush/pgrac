/*-------------------------------------------------------------------------
 *
 * test_pi_cell_states.h
 *	  Define the past-image states used by handoff tests.
 *
 * Portions Copyright (c) 1996-2024, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 * Portions Copyright (c) 2026, pgrac contributors
 *
 * Author: SqlRush <sqlrush@gmail.com>
 *
 * IDENTIFICATION
 *	  src/test/cluster_unit/test_pi_cell_states.h
 *
 * NOTES
 *	  Shared input cuts; each executable exercises its own production
 *	  owner.
 *
 *-------------------------------------------------------------------------
 */
#ifndef TEST_PI_CELL_STATES_H
#define TEST_PI_CELL_STATES_H
enum PiCell {
	PI_EMPTY,
	PI_TRANSPORT,
	PI_NEWER,
	PI_EQUAL,
	PI_BYTES,
	PI_SCN_ORIGIN,
	PI_OLDER,
	PI_INCARNATION,
	PI_WAL,
	PI_REPLAY,
	PI_LSN_ORIGIN,
	PI_SPACE_NO_WAL
};
static const char *const pi_cell_names[]
	= { "empty", "transport",	"newer", "equal",  "bytes",		 "scn-origin",
		"older", "incarnation", "wal",	 "replay", "lsn-origin", "space-no-wal" };
static const SCN old_786 = UINT64_C(701685);
static const SCN new_786 = UINT64_C(72057594038638764);
static const uint8 inc_786[16] = { 0x07, 0x42, 0xc7, 0xb8, 0x76, 0xad, 0x27, 0x83,
								   0x9c, 0x5a, 0x6d, 0x29, 0xbb, 0x52, 0xce, 0x69 };
static int
pi_cell_index(const char *name)
{
	for (int i = 0; i < lengthof(pi_cell_names); i++)
		if (strcmp(name, pi_cell_names[i]) == 0)
			return i;
	return -1;
}
static uint32
pi_cell_directory_bits(const BufferTag *tag)
{
	struct StopPcmEntryLayout *entry
		= hash_search((HTAB *)&fake_pcm_htab_token, tag, HASH_FIND, NULL);
	UT_ASSERT(entry != NULL);
	return entry ? pg_atomic_read_u32(&entry->pi_holders_bitmap) : UINT32_MAX;
}

static bool
pi_refusal(enum PiCell cell)
{
	return cell == PI_BYTES || cell == PI_SCN_ORIGIN || cell == PI_OLDER || cell == PI_INCARNATION
		   || cell == PI_WAL;
}
static void
pi_cell_change(enum PiCell cell, ClusterPageWalBindingV1 *wal, Page page)
{
	PageHeader h = (PageHeader)page;
	switch (cell) {
	case PI_NEWER:
		wal->version.mutation_token = new_786;
		wal->record_start = wal->record_end + 8;
		wal->record_end = wal->record_start + 16;
		break;
	case PI_SCN_ORIGIN:
		wal->version.mutation_token ^= UINT64_C(1) << 56;
		break;
	case PI_OLDER:
		wal->version.mutation_token--;
		break;
	case PI_INCARNATION:
		wal->version.segment_incarnation[0] ^= 1;
		break;
	case PI_WAL:
		wal->record_crc ^= 1;
		break;
	case PI_BYTES:
		page[BLCKSZ - 1] ^= 1;
		break;
	case PI_LSN_ORIGIN:
		wal->source.claim.identity.origin_node_id ^= 1;
		wal->source.claim.identity.origin_thread_id = wal->source.claim.identity.origin_node_id + 1;
		UT_ASSERT(PageSetLSNOrigin(page, wal->source.claim.identity.origin_node_id));
		break;
	default:
		break;
	}
	h->pd_block_scn = wal->version.mutation_token;
	PageSetLSNPreserveOrigin(page, wal->record_end);
}
#endif

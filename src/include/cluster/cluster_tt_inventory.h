/* Local canonical TT images. A candidate miss does not establish xid absence.
 * Count the full namespace only through the directory-qualified census.
 */
#ifndef CLUSTER_TT_INVENTORY_H
#define CLUSTER_TT_INVENTORY_H

#include "cluster/cluster_undo_smgr.h"
#include "cluster/storage/cluster_undo_block0.h"
#include "lib/ilist.h"

typedef struct ClusterTTInventoryScope {
	int64 startup_time;
	uint64 cycle;
	/* Resolved file in this local namespace. Image keys require the exact segment. */
	ClusterUndoBlock0ResolvedRoot root;
	uint8 owner_instance;
} ClusterTTInventoryScope;

typedef struct ClusterTTInventoryImageKey {
	ClusterTTInventoryScope scope;
	uint32 segment_id;
	ClusterUndoBlock0Generation generation;
	ClusterUndoSmgrRecoveryFileV1 file;
} ClusterTTInventoryImageKey;

/* Private snapshot for one cold TT40 read. No shared pin, writer or lock
 * survives capture. Zero-initialize before use; discard on ERROR. */
typedef struct ClusterTTInventoryColdRead {
	ClusterTTInventoryImageKey expected;
	uint64 sequence;
	uint64 change_sequence; /* excludes increments that only order file presence */
	uint64 fd_generation; /* process-local cache installation used by this read */
} ClusterTTInventoryColdRead;

/* Zero-initialized, backend-local, noncopyable handle. Pair each successful begin with finish
 * on all exits, passing NULL on failure. Neither call holds a lock over I/O.
 * Begin under the original owner before the canonical change. Finish with
 * the requalified identity and immutable full page after successful publication.
 * An unqualified input for a local segment dirties the image but cannot install it.
 */
typedef struct ClusterTTInventoryWrite {
	ClusterTTInventoryImageKey expected;
	int64 startup_time;
	uint64 cycle;
	uint64 sequence;
	struct ClusterTTInventoryWrite *owner;
	/* Set by the exclusive recycle owner at final publication only. */
	SCN recycle_horizon;
	uint64 recycle_epoch;
} ClusterTTInventoryWrite;

/* A live CURRENT owner carries the physical writer through its resident
 * installation. Retire each original handle before dropping X, in any order. */
typedef struct ClusterTTInventoryFlush {
	ClusterTTInventoryWrite write;
	dlist_node registration;
	const struct ClusterTTInventorySlotFlush *slot_patch;
	bool written;
} ClusterTTInventoryFlush;

/* Zero-initialized and noncopyable. Keep the handle and selected fd alive
 * until finish. Storage retains the exact sealed RMW image here. The original
 * owner separately installs its resident image and rechecks its admission,
 * root, pin and generation before calling finish; on ERROR pass NULL. */
typedef struct ClusterTTInventorySlotFlush {
	ClusterTTInventoryFlush flush;
	const ClusterUndoBlock0Pin *pin;
	int fd;
	PGAlignedBlock image;
} ClusterTTInventorySlotFlush;

extern const PGAlignedBlock *
cluster_undo_block0_inventory_pin_image(const ClusterUndoBlock0Pin *pin,
										const ClusterTTInventoryImageKey *key);

/* fd == -1 selects the ordinary cached descriptor. A NULL handle, or a
 * range other than one complete TT slot, uses ordinary invalidation only.
 * A shared whole-slot request with a handle binds the physical write to the
 * original pin's generation even when its inventory cannot be staged. */
extern bool cluster_undo_smgr_patch_header(int fd, ClusterUndoPathIntent intent, uint32 segment_id,
										   uint8 owner_instance, uint32 offset, const char *buf,
										   uint32 len, ClusterTTInventorySlotFlush *patch);

extern void cluster_undo_block0_flush_sync_inventory(ClusterUndoBlock0Pin *pin,
													 const char *successor_page,
													 XLogRecPtr required_wal_lsn, bool fsync_parent,
													 ClusterTTInventoryFlush *flush);
extern bool cluster_undo_smgr_write_inventory_header(ClusterTTInventoryFlush *flush,
													 const PGAlignedBlock *image);
/* True only when the requalified full image was installed in the bank. */
extern bool cluster_undo_smgr_finish_inventory_header(ClusterTTInventoryFlush *flush,
													  const ClusterUndoBlock0ResolvedRoot *root,
													  const ClusterUndoBlock0Generation *generation,
													  const PGAlignedBlock *resident);

/* Keep one zero-initialized handle through redo file changes and directory
 * sync. Existing files acquire a writer only at an admitted mutation. Finish
 * with cluster_undo_smgr_finish_inventory_header and no resident image. */
extern int cluster_undo_smgr_redo_open_lifecycle(ClusterUndoPathIntent intent, uint32 segment_id,
												 uint8 owner_instance, const char *path,
												 ClusterTTInventoryFlush *writer);
extern void cluster_undo_smgr_begin_redo_header(ClusterUndoPathIntent intent, uint32 segment_id,
												uint8 owner_instance,
												ClusterTTInventoryFlush *writer);

/* A zero-initialized owner holds the writer across the return to install
 * the resident page. Finish with a NULL image on every exit: a competing
 * publisher can own the final name. With NULL, storage retires the writer. */
extern ClusterUndoSmgrPublishResult cluster_undo_smgr_provision_inventory_publish(
	ClusterUndoPathIntent intent, uint32 segment_id, uint8 owner_instance, const char *temp_path,
	const char block0[BLCKSZ], ClusterTTInventoryFlush *owner);

/* Bracket the original managed cold-header read. The caller keeps its native
 * file borrow through publication. Recheck that borrow, root and generation
 * after reading. Pass its returned page on success and NULL on refusal.
 * A miss does not establish absence. */
extern bool cluster_undo_smgr_begin_cold_inventory(const ClusterUndoBlock0ResolvedRoot *root,
												   uint32 segment_id,
												   const ClusterUndoBlock0Generation *generation,
												   ClusterTTInventoryColdRead *read);
extern bool cluster_undo_smgr_finish_cold_inventory(ClusterTTInventoryColdRead *read,
													const ClusterUndoBlock0ResolvedRoot *root,
													const ClusterUndoBlock0Generation *generation,
													const PGAlignedBlock *image);

/* The caller retains its admitted root and authenticated instance directory
 * through the probe. Only ENOENT for the exact leaf can stage a missing
 * segment. This does not establish an xid result or complete the census. */
extern bool cluster_undo_smgr_stage_missing_inventory(const ClusterUndoBlock0ResolvedRoot *root,
													  uint32 segment_id, int instance_dirfd);

/* Cold worker: visit one leaf in that same directory. A present file needs
 * an already staged, sealed TT40 page of the same file identity. */
extern bool cluster_undo_smgr_stage_inventory_entry(const ClusterUndoBlock0ResolvedRoot *root,
													uint32 segment_id, int instance_dirfd);

typedef struct ClusterTTInventoryDirectory {
	uint64 device;
	uint64 inode;
} ClusterTTInventoryDirectory;

/* Under the original CURRENT owner, match its fully validated disk predecessor
 * to the exact image published with a note in this startup and member epoch. */
extern SCN cluster_tt_inventory_recycle_horizon(const ClusterTTInventoryImageKey *key, uint64 epoch,
												const char image[BLCKSZ]);

/* Sample the sequence before lookup; pass NULL if absence was not verified. */
extern uint64 cluster_tt_inventory_address_sequence(const ClusterTTInventoryScope *scope,
													uint32 segment_id);
extern bool cluster_tt_inventory_finish_missing(const ClusterTTInventoryScope *scope,
												uint32 segment_id, uint64 sequence,
												const ClusterTTInventoryDirectory *directory);

extern bool cluster_tt_inventory_finish_entry(const ClusterTTInventoryScope *scope,
											  uint32 segment_id, uint64 sequence,
											  const ClusterTTInventoryDirectory *directory,
											  const ClusterUndoSmgrRecoveryFileV1 *file);

/* Caller holds the admitted namespace and supplies its authenticated directory
 * identity by value. Pass zero for an initial cut, then the returned sequence
 * with the same scope, directory and xid after the external observations.
 * True returns the raw-xid count, including zero. Runtime verdicts additionally
 * require all canonical writers to participate and the original outcome gates. */
extern bool cluster_tt_inventory_count_complete(const ClusterTTInventoryScope *scope,
												const ClusterTTInventoryDirectory *directory,
												TransactionId xid, uint64 expected_sequence,
												uint16 *count, uint64 *sequence);

/* The storage owner samples before the pathname lookup. The sample orders
 * that observation independently of the handle that supplied the page. */
extern uint64 cluster_tt_inventory_file_sequence(uint32 segment_id);
extern void cluster_tt_inventory_note_named_file(uint32 segment_id, uint64 before_lookup,
												 const ClusterUndoSmgrRecoveryFileV1 *named);
extern uint64 cluster_tt_inventory_cold_sequence(const ClusterTTInventoryImageKey *key);
extern bool cluster_tt_inventory_cold_begin(const ClusterTTInventoryImageKey *key,
											uint64 before_lookup, ClusterTTInventoryColdRead *read,
											bool *retry_lookup);
extern bool cluster_tt_inventory_cold_publish(ClusterTTInventoryColdRead *read, uint64 before_lookup,
											  const ClusterTTInventoryImageKey *observed,
											  const PGAlignedBlock *image);

/* The runtime owner resolves the root. Startup supplies the immutable cutoff. */
extern bool cluster_tt_inventory_local_scope(const ClusterUndoBlock0ResolvedRoot *root,
											 ClusterTTInventoryScope *scope);
extern bool cluster_tt_inventory_begin(const ClusterTTInventoryImageKey *expected,
									   ClusterTTInventoryWrite *write);
extern bool cluster_tt_inventory_finish(ClusterTTInventoryWrite *write,
										const ClusterTTInventoryImageKey *key,
										const PGAlignedBlock *image);
/* Read the same raw-xid candidate and sequence. When requested, return the
 * original FullXid from its TT40 bytes, or zero on a miss or a legacy page. */
extern bool cluster_tt_inventory_read_candidate(const ClusterTTInventoryImageKey *key,
												uint16 offset, TransactionId xid, TTSlot *slot,
												uint64 *original_full_xid, uint64 *sequence);
extern bool cluster_tt_inventory_candidate(const ClusterTTInventoryImageKey *key, uint16 offset,
										   TransactionId xid, TTSlot *slot, uint64 *sequence);

/* Positive multiplicity among staged images in this namespace. A single
 * occurrence is not proof of uniqueness until the full census is qualified. */
extern bool cluster_tt_inventory_count_staged(const ClusterTTInventoryScope *scope,
											  TransactionId xid, uint16 *count, uint64 *sequence);

#endif

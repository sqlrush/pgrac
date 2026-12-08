# Shared-Storage Backends

## Shared filesystem data I/O

The `cluster_fs` backend supports PostgreSQL's `debug_io_direct='data'` startup
setting. Include it in the cluster's common startup configuration and restart
all instances with the same setting. Instance overrides and online changes are
rejected. On Linux, relation files open with `O_DIRECT`; macOS uses PostgreSQL's
`F_NOCACHE` path. `debug_io_direct='wal'` alone does not change relation data I/O.

The setting applies to every relation fork, including FSM, VM and SPACE.
Unaligned caller buffers are handled internally. Unsupported opens, short I/O
and synchronization errors remain errors; there is no buffered fallback.
Direct I/O does not replace `fsync`, WAL ordering, or storage qualification.
Small shared-root control files retain their existing I/O behavior.

NFS is not supported for PRE2 shared-mode data files. Use the qualified cluster
filesystem. On Linux and macOS, retained DROP cleanup detects NFS before its
first file modification and leaves the DROP obligation pending. Other platforms
without this filesystem check also refuse this cleanup operation.

Extension still writes an aligned zero block under the existing extension
rules. The backend does not preallocate pages or advance logical EOF ahead of
those writes. Direct I/O bypasses buffered prefetch/writeback requests, so
measure both read-heavy workloads and extension as well as steady overwrites
on the intended filesystem before choosing a deployment setting.

## Cross-Node Storage Rename Contract Verification

In multi-node deployments with shared control-file authority, each node verifies
during startup that the configured shared storage directory is visible across
nodes and supports atomic rename visibility. The handshake waits up to
`max(30000 ms, 3 * cluster.cssd_heartbeat_interval_ms)` and is independent of
`cluster.cf_enqueue_timeout_ms`.

If verification does not complete before the handshake timeout (for example,
because a peer node has not started yet, the shared directory is misconfigured
or isolated on one host, or shared-storage I/O stalls):

- The node logs a `WARNING` identifying the target peer node, the effective
  handshake timeout, and `cluster.cssd_heartbeat_interval_ms`.
- Startup fails closed before entering the shared-configuration mount wait with
  `FATAL` SQLSTATE `58R18` (`cluster_storage_contract_unverified`) and an
  actionable `HINT`.
- Peer nodes that already completed verification report missing peer states
  every 5 seconds via `WARNING` while waiting for cluster mount completion, and
  exit with `FATAL` SQLSTATE `53R08` when `cluster.phase3_timeout` expires.

To resolve a `58R18` startup refusal, verify that all nodes mount the same
shared storage directory with working atomic rename semantics, confirm that
peer nodes start within the handshake window, check shared-storage health, and
restart the cluster nodes.

## spec-6.0a Implementation Notes

spec-6.0a lands the `block_device` production shared-storage backend on top of the `ClusterSharedFsOps` provider framework. The CI-portable path uses a regular-file raw image with `cluster.block_device_use_odirect=off`; production deployments should use a persistent block-device path with direct I/O enabled.

The implementation intentionally records these frozen-spec deltas:

- The raw backend opens the device with `BasicOpenFile(..., PG_O_DIRECT)` instead of adding a PostgreSQL `fd.c` VFD substrate. This keeps the PG buffered file path untouched and matches the voting-disk raw-fd precedent. The direct-I/O contract remains fail-closed at backend startup: unsupported `PG_O_DIRECT` or incompatible `BLCKSZ`/`PG_IO_ALIGN_SIZE` raises `cluster_storage_io_alignment`.
- `cluster.block_device_path` accepts either a block device or a regular-file raw image. Regular files are accepted for CI and development conformance tests only and emit a startup warning.
- The frozen spec reserved SQLSTATEs `58R02` and `58R03`, but current main already uses them. This implementation uses `58R14` for `cluster_storage_io_alignment` and `58R15` for `cluster_storage_fence_unavailable`.
- SCSI-3 PR coverage in CI is limited to fail-closed forced-driver behavior on a non-PR raw image and unit coverage for node-key derivation. Hardware PR probe/register legs require a real SG_IO-capable device and remain external/manual release evidence.
- The raw layout implementation currently lives in `cluster_shared_fs_block_device.c`. A future cleanup should split the on-device layout/allocator/cache code into raw-layout-specific files without changing the storage contract.

# Four-node single-block ping-pong

Run this tool against four already-open Linux nodes in a dedicated shared test
database. It uses one persistent control connection and one persistent
worker connection per node. Configure four libpq services for the same
database and superuser, in node ID order 0 through 3. Use direct sessions.
The server reads its own executable through Linux procfs. The controller
requires a POSIX host, Python 3.11 or newer and psycopg 3.

## Prepare the fixture

Build and install the test module from the same cluster-enabled build as
`postgres` on each database server. From the configured build directory run

```sh
make -C src/test/cluster_tap/aux_probe all install
```

Create the fixture once in the shared database from the source checkout.

```sh
psql -X -v ON_ERROR_STOP=1 'service=bench0' -f scripts/perf/single_block_pingpong.sql
```

The heap fixture has 16 fixed tuple slots on block 0. Each call takes a real
exclusive tuple lock in a fresh transaction and verifies the changed tuple
header. The VM and FSM calls use distinct frozen heap pages and modify and
restore visibility bits or free-space entries. All workers address VM block 0
and FSM leaf block 2 respectively. These probes use 8 KiB pages.

## Check the four identities

Keep the build manifest produced by the trusted build job with its executable.
It is a JSON object with the full Git `source_commit` and the `binary_sha256`
of the resulting installed `postgres`, plus the `module_sha256` of the installed
`test_pgrac_aux_consumer.so`. Use one frozen installation throughout the run.
The driver checks both files on all control and worker connections. It records the manifest digest, database
and postmaster identities, per-node hashes of effective `pg_settings`, and an
ordered four-node configuration hash. Raw setting values stay on the servers.

Run the identity preflight before spending a group. It opens one control session
per service, checks node order, both file digests and the common database, then
closes the sessions. It prints a JSON receipt with the build and configuration
hashes and negotiated client encodings. The preflight can be repeated, including
after the campaign is full. It never opens workers, arms a trace or accesses the
campaign directory. Exit zero here means the identity checks succeeded.

```sh
python3 scripts/perf/run_single_block_pingpong.py --preflight \
  --service bench0 --service bench1 --service bench2 --service bench3 \
  --build-manifest /bench/build.json
```

Both modes request UTF8 on every connection, including against SQL_ASCII
databases. An identity error writes a JSON diagnostic to stderr with the client
encoding, returned row and value types, mismatched fields, and the expected and
actual node, executable and module digests. A failed query records a null row.
A measured group also preserves this diagnostic in its ledger.

## Run one group

```sh
python3 scripts/perf/run_single_block_pingpong.py \
  --service bench0 --service bench1 --service bench2 --service bench3 \
  --clients-per-node 1 --lms-cpu --build-manifest /bench/build.json --campaign /bench/campaign
```

Use a single durable campaign directory for all candidates. A reservation is
written before the first connection. Each attempt consumes one of three groups,
including failures and interruptions. The directory lock serializes drivers.
Client count, duration, CPU sampling mode and configuration are frozen across the campaign. Each
group has a 600-second limit including capture and accounting.

Each turn waits for autocommit completion before advancing to the next node.
Before starting `pi_snapshot` and arming the first trace segment of each
scenario, the driver polls `cluster_dump_state()` (`category = 'ctrc'`) on all
four control connections until every active CTRC counter (`origin_open`,
`origin_sealing`, `participant_open`, `participant_draining`,
`participant_ack_ready`, `receipt_prepared`, `receipt_applied`) reads zero
across two consecutive checks with zero `*_blocked` counters, recording the
settlement receipt under `ctrc_settle` in `result.json`.
After 1,024 calls the driver seals,
exports and releases the four finite traces before resuming the same schedule
and tag. Each scenario accumulates at least 60 seconds of timed calls.
`elapsed_ns` spans the first through last timed call and includes intermediate
exports. `active_ns` gives the timed call intervals alone.

## Read the result

The process prints the path to `group-N/ledger.json` and exits zero only when
heap, VM and FSM each qualify on the same binary. Each scenario requires

- At least 1,000 verified remote current-X handoffs per elapsed second and a
  handoff on each of the four nodes.
- Every verified handoff has at most three critical messages and a synchronous
  round-trip upper bound of at most two. Either exceeded limit fails the
  scenario and the group, even when both averages are within budget.
- Zero wait-to-error conversions. The first failed call ends the workload and
  its SQLSTATE and server detail are retained. A typed expiry counts once.
  An error with unknown cause leaves the count null and fails qualification.
- Every observed queue head within its own recorded no-progress budget and
  complete, isolated measurement evidence. A head still pending at seal is
  measured through that node's seal time and disqualifies the scenario.
- Complete PI counter windows on all four nodes for the selected block.

Use a version 3 ledger for workload admission. The group records the limits in
`handoff_budget`. Each scenario must pass both `critical_messages_within_budget`
and `round_trips_within_budget`. An over-budget handoff stays in
`handoffs.jsonl`, and its raw trace remains available for diagnosis. Earlier ledger versions predate the PI collection check.

The ledger reports counts by node, nearest-rank acquisition latency p50/p99 in
microseconds, the distribution and mean of critical messages per handoff, and
maximum head no-progress time in microseconds. Latency runs from the original
request to the first matched ordinary consumer pre-use on the requester clock.
A counted acquisition has a remote X carrier, accepted image and authority,
successful installation, and matching use and release inside a committed
fixture operation.

Under each scenario, `handoffs.jsonl` records the source, requester, acquisition
identity, latency and critical message count for every credited handoff. The
count covers distinct delivered cross-node acquisition dependencies.
`delivered_critical_frames` includes duplicate deliveries of those dependencies.
A split grant includes the source proof and grant. With delegated image
authority the image carries permission, and asynchronous notifications are
outside the count. A local cache hit contributes zero handoffs.

`serial_remote_hops` counts cross-node links on the longest required chain.
After BLOCK, the payload and the proof followed by the grant can travel in
parallel. For example, a split grant with distinct requester, master and
source has seven critical messages and six serial hops. Its
`round_trip_upper_bound` is three, computed by rounding half the serial hops
up to the next integer. This measures the logical protocol depth. Elapsed
acquisition latency and the number of actual deliveries are separate fields.

`handoff_round_trip_bound_histogram` groups verified handoffs by this bound.
`committed_turn_round_trip_bound_histogram` groups successful fixture
transactions by the sum of their credited bounds. A cached-only turn enters
the zero bucket, and a failed transaction is excluded from the denominator.
`handoff_round_trip_bound_per_committed_turn` is the mean over those committed
turns. Its scope is current-X acquisition on the selected block. Other
transaction services and the client's SQL exchange are outside this measure.

Each segment retains the successful client turns, native trace bytes, their
SHA256 digests, and the owner, epoch, tag and loss counters for each export.
Overflow, suppressed records, conflicting proofs or incomplete captures fail
qualification. After an interruption, inspect the last durable ledger and the
segment files for the extent of the capture.

## PI counters

Install the TAP probe module on all four nodes. Include
`test_pgrac_aux_consumer` in `shared_preload_libraries` and set
`cluster.trace_tx_identity = on` before starting each postmaster. Forked
processes then append events to the same per-instance, postmaster-lifetime
file. The 128 MiB limit, a partial write or an unavailable archive makes the
snapshot unavailable. Events from a producer that disables tracing increment
the lost count for its block.

The driver calls `pingpong.pi_snapshot(regclass, integer, integer)` for the
relation, fork and block on all four control connections before arming the
first segment and after exporting the last. The interval includes export gaps
and background retirement. Each instance supplies its own monotonic clock.

The adapter returns a JSONB object with these fields.

| Field | Value |
| --- | --- |
| `node`, `tag` | Integer node ID and the five integers of the physical BufferTag in trace order. |
| `boot`, `incarnation`, `generation` | Nonempty string identifiers for the local server boot, shared block incarnation and local collection generation. The provider changes generation whenever a reset or interruption could hide activity. |
| `sample_us`, `enabled`, `lost` | Time through which counts are complete on the local Resource-X monotonic clock (microseconds), boolean collection state and cumulative lost observations. |
| `PI_SUPERSEDE` | Object with nonnegative cumulative integer counts for `create`, `supersede`, `replay`, `wait`, `reverse` and other `refused` outcomes. |
| `PI_RETIRE` | Object with cumulative integer counts for actual online `holder` releases, online `master` bitmap clears, `refused` attempts and `shutdown` scans. |

Use authoritative totals across local producers for the exact block. Preserve
the actual outcomes when log lines are sampled or repeated. A new block can
start at zero only when the provider can establish full coverage.
`pi-before.json` and `pi-after.json` retain both snapshots. The scenario
records per-node differences and four-node totals under `pi_activity`.
`pi_counts_complete` requires matching identities, advancing sample times,
coverage from the first trace start through the last seal on each node,
unchanged loss and monotonic counters. Missing evidence
leaves aggregate counts null and fails the gate. A complete window can report
zero. PI events add no handoffs to the throughput numerator.

## Per-node LMS CPU

The required `--lms-cpu` flag captures all configured LMS workers on each server. If the
fixture predates this option, install the rebuilt test module on all four
servers and execute the `CREATE FUNCTION pingpong.clock_ticks()` statement
from the fixture SQL once in the existing schema.

After arming the four traces, the driver reads each node's `pg_stat_activity`
and Linux `/proc/<pid>/stat` over its control session. It repeats the read
after the last timed call and before sealing. Each segment records the cohort,
backend and kernel start identities, raw user/system ticks, the server's clock
tick rate and controller monotonic bounds for each read. A missing worker,
identity change, counter regression or incomplete read fails a CPU-enabled run.

`lms_cpu_by_node` sums user and system tick deltas across workers and timed
segments, omitting the gaps between segment samples. It reports CPU seconds
at the node's own tick rate. The start and end reads each take time, so
`window_min_ns` and `window_max_ns` give the shortest and longest possible
observation intervals, summed across segments. The two CPU percentages divide
the measured CPU by those respective intervals, with 100% equal to one core.
Values have kernel tick resolution and include background work by the same
LMS workers. There is no CPU percentage cutoff.

## Host checks

The following commands parse the driver and exercise argument validation on a
host with Python 3.11 or newer. The duplicate-service command must exit 2 before
opening a connection or reserving a group.

```sh
python3 -B scripts/perf/run_single_block_pingpong.py --help
python3 -B scripts/perf/run_single_block_pingpong.py \
  --service bench0 --service bench1 --service bench2 --service bench2 \
  --clients-per-node 1 --lms-cpu --build-manifest unused --campaign unused
```

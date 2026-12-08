#!/usr/bin/env python3
"""Drive an existing four-node cluster. See single_block_pingpong.md for setup."""
import argparse
import asyncio
from contextlib import AsyncExitStack, contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone

import pingpong_lms_cpu as cpu
from pingpong_metrics import (EvidenceError, MAX_CRITICAL_MESSAGES, MAX_ROUND_TRIPS, MIN_RATE,
                             MIN_SECONDS, Measurements, NODES, SECOND, account, decode, gates, pi_summary, wait_error)


MAX_GROUPS = 3
GROUP_SECONDS = 600
TURNS_PER_EXPORT = 1024  # rotate between complete four-node rounds
CTRC_SETTLE_SECONDS = 30.0
CTRC_POLL_SECONDS = 0.1
CTRC_STABLE_SECONDS = 0.2
CTRC_ACTIVE_KEYS = (
    'origin_open', 'origin_sealing',
    'participant_open', 'participant_draining', 'participant_ack_ready',
    'receipt_prepared', 'receipt_applied',
)
CTRC_BLOCKED_KEYS = ('origin_blocked', 'participant_blocked', 'receipt_blocked')
CTRC_REQUIRED_KEYS = CTRC_ACTIVE_KEYS + CTRC_BLOCKED_KEYS
SCENARIOS = [('heap', 'pingpong.micro_heap', 0, 0), ('vm', 'pingpong.aux_mutate', 2, 0),
             ('fsm', 'pingpong.aux_mutate', 1, 2)]
HEAP_SQL = "SELECT pingpong.heap_step('pingpong.micro_heap', %s::integer)"
AUX_SQL = "SELECT pingpong.aux_step('pingpong.aux_mutate', %s::integer, %s::integer)"
CTRC_SQL = """
SELECT key, value::bigint
FROM cluster_dump_state()
WHERE category = 'ctrc'
  AND key IN (
    'origin_open', 'origin_sealing',
    'participant_open', 'participant_draining', 'participant_ack_ready',
    'receipt_prepared', 'receipt_applied',
    'origin_blocked', 'participant_blocked', 'receipt_blocked'
  )
"""
# Hash on the server so that pg_settings values (including secrets) never leave it.
IDENTITY = """
SELECT current_setting('cluster.node_id')::int AS node,
       pg_backend_pid() AS pid, pg_postmaster_start_time()::text AS started,
       (SELECT system_identifier::text FROM pg_control_system()) AS system_id,
       (SELECT oid::int8 FROM pg_database WHERE datname = current_database()) AS db,
       encode(sha256(pg_read_binary_file('/proc/self/exe')), 'hex') AS binary_sha256,
       encode(sha256(pg_read_binary_file((SELECT setting FROM pg_catalog.pg_config
           WHERE name = 'PKGLIBDIR') || '/test_pgrac_aux_consumer.so')), 'hex') AS module_sha256,
       encode(sha256(convert_to((SELECT jsonb_agg(jsonb_build_array(name,setting,unit)
           ORDER BY name)::text FROM pg_settings), 'UTF8')), 'hex') AS settings_sha256
"""
TAG_SQL = """
SELECT COALESCE(NULLIF(c.reltablespace,0), d.dattablespace), d.oid,
       pg_relation_filenode(c.oid) FROM pg_class c, pg_database d
WHERE c.oid = %s::regclass AND d.datname = current_database()
"""


def digest(blob):
    return hashlib.sha256(blob).hexdigest()


def save_json(path, value):
    # Durable checkpoints. A killed run retains the reservation and last verdict.
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', encoding='utf8') as f:
        json.dump(value, f, indent=2, sort_keys=True, allow_nan=False)
        f.write('\n')
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    sync_directory(path.parent)


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def reserve(campaign, shape, build):
    campaign.mkdir(parents=True, exist_ok=True)
    with (campaign / 'campaign.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        groups = sorted(campaign.glob('group-*'))
        if len(groups) >= MAX_GROUPS:
            raise EvidenceError('the three campaign groups are spent')
        for i, path in enumerate(groups, 1):
            if path.name != 'group-%d' % i or json.loads((path/'ledger.json').read_text())['shape'] != shape:
                raise EvidenceError('campaign history or frozen run shape differs')
        number = len(groups) + 1
        path = campaign / ('group-%d' % number)
        path.mkdir()
        sync_directory(campaign)
        save_json(path/'ledger.json', dict(group=number, shape=shape, build=build, status='INCOMPLETE'))
        yield path


def worker_for(ordinal, clients_per_node):
    return ordinal % 4, ordinal // 4 % clients_per_node


def build_manifest(path):
    blob = path.read_bytes()
    build = json.loads(blob)
    if not isinstance(build, dict) or any(
        not isinstance(build.get(key), str) or not re.fullmatch('[0-9a-f]{%d}' % size, build[key])
        for key, size in [('binary_sha256', 64), ('module_sha256', 64), ('source_commit', 40)]
    ):
        raise EvidenceError('build manifest needs binary_sha256, module_sha256 and full source_commit')
    return dict(binary_sha256=build['binary_sha256'], module_sha256=build['module_sha256'],
                source_commit=build['source_commit'],
                manifest_sha256=digest(blob))


async def one(conn, query, params=()):
    async with conn.cursor(binary=True) as cur:
        await cur.execute(query, params)
        row = await cur.fetchone()
        if row is None or len(row) != 1:
            raise EvidenceError('missing scalar query result')
        return row[0]


class IdentityError(EvidenceError):
    def __init__(self, detail):
        self.detail = detail
        super().__init__('identity check failed on node %d: %s' %
                         (detail['expected']['node'], detail['reason']))


async def identify(conn, node, build):
    expected = dict(node=node, binary_sha256=build['binary_sha256'],
                    module_sha256=build['module_sha256'])
    try:
        encoding = conn.info.parameter_status('client_encoding')
    except Exception:
        # A closed connection may no longer expose libpq's parameter status.
        encoding = None
    raw = None
    mismatches = []
    sqlstate = None
    try:
        cur = await conn.execute(IDENTITY)
        values = await cur.fetchone()
        if values is None:
            raise EvidenceError('identity query returned no row')
        raw = dict(zip((col.name for col in cur.description), values, strict=True))
        # psycopg returns text as bytes under SQL_ASCII. All projected text is
        # an identifier, a timestamp, or a hex digest. Keep numeric types intact.
        row = {k: v.decode('ascii') if isinstance(v, bytes) else v for k, v in raw.items()}
        mismatches = [k for k, v in expected.items() if row[k] != v]
        if not mismatches:
            return row
        reason = 'mismatched ' + ', '.join(mismatches)
    except Exception as exc:
        # A libpq error message can contain connection information.
        reason = str(exc) if isinstance(exc, EvidenceError) else type(exc).__name__
        sqlstate = getattr(exc, 'sqlstate', None)

    # Retain the returned values and their wire-loader types even on a decode
    # failure. Only IDENTITY's projected columns are included.
    returned = None if raw is None else {
        k: v.decode('ascii', 'backslashreplace') if isinstance(v, bytes) else v
        for k, v in raw.items()}
    detail = dict(reason=reason, client_encoding=encoding,
                  row=returned, types={k: type(v).__name__ for k, v in (raw or {}).items()},
                  expected=expected, actual={k: (returned or {}).get(k) for k in expected},
                  mismatches=mismatches, sqlstate=sqlstate)
    print(json.dumps(detail), file=sys.stderr, flush=True)
    raise IdentityError(detail)


def settings_id(nodes):
    return digest(json.dumps([n['settings_sha256'] for n in nodes]).encode())


async def tag_for(conn, rel, fork, block):
    row = await (await conn.execute(TAG_SQL, (rel,))).fetchone()
    if not row or not all(row):
        raise EvidenceError('missing permanent fixture')
    return (*row, fork, block)


async def ctrc_snapshot(control, node):
    cur = await control.execute(CTRC_SQL)
    rows = await cur.fetchall()
    state = {}
    for raw_key, raw_value in rows:
        try:
            key = raw_key.decode('ascii') if isinstance(raw_key, bytes) else raw_key
        except UnicodeDecodeError as exc:
            raise EvidenceError('invalid CTRC key encoding on node %d' % node) from exc
        if not isinstance(key, str) or key in state:
            raise EvidenceError('invalid or duplicate CTRC key on node %d' % node)
        if isinstance(raw_value, bytes):
            try:
                raw_value = int(raw_value.decode('ascii'))
            except (UnicodeDecodeError, ValueError) as exc:
                raise EvidenceError('invalid CTRC counter %s on node %d' % (key, node)) from exc
        elif not isinstance(raw_value, int) or isinstance(raw_value, bool):
            raise EvidenceError('invalid CTRC counter %s on node %d' % (key, node))
        if raw_value < 0:
            raise EvidenceError('negative CTRC counter %s on node %d' % (key, node))
        state[key] = raw_value
    missing = [k for k in CTRC_REQUIRED_KEYS if k not in state]
    if missing:
        raise EvidenceError('incomplete CTRC state on node %d: missing %s'
                            % (node, ', '.join(missing)))
    blocked = {k: state[k] for k in CTRC_BLOCKED_KEYS if state[k] != 0}
    if blocked:
        raise EvidenceError('CTRC cleaner blocked on node %d: %s'
                            % (node, json.dumps(blocked, sort_keys=True)))
    return state


async def settle_ctrc(controls, timeout_seconds=CTRC_SETTLE_SECONDS,
                      poll_seconds=CTRC_POLL_SECONDS, stable_seconds=CTRC_STABLE_SECONDS):
    """Wait until all four nodes drain pre-existing CTRC cleaner work."""
    if len(controls) != len(NODES):
        raise EvidenceError('four control connections required for CTRC settle')
    started = time.monotonic()
    deadline = started + timeout_seconds
    attempts = 0
    quiet_reads = 0
    while True:
        attempts += 1
        snapshots = list(await asyncio.gather(*(ctrc_snapshot(c, n) for n, c in enumerate(controls))))
        pending = {
            n: {k: snap[k] for k in CTRC_ACTIVE_KEYS if snap[k] != 0}
            for n, snap in enumerate(snapshots)
        }
        pending = {n: counts for n, counts in pending.items() if counts}
        if not pending:
            quiet_reads += 1
            if quiet_reads >= 2:
                return dict(attempts=attempts,
                            elapsed_ms=round((time.monotonic() - started) * 1000, 3),
                            nodes=snapshots)
            if time.monotonic() + stable_seconds > deadline:
                raise EvidenceError('CTRC cleaner did not stabilize before capture')
            await asyncio.sleep(stable_seconds)
            continue
        quiet_reads = 0
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise EvidenceError('CTRC cleaner did not settle before capture: %s'
                                % json.dumps(pending, sort_keys=True))
        # Issue a lightweight read-only query on every node so horizon reporting
        # advances if a terminal receipt is waiting on HISTORY_FLOOR.
        await asyncio.gather(*(c.execute('SELECT 1') for c in controls))
        await asyncio.sleep(min(poll_seconds, remaining))


async def pi_samples(controls, rel, fork, block):
    async def read(control):
        try:
            return await one(control, 'SELECT pingpong.pi_snapshot(%s::regclass,%s::int,%s::int)',
                             (rel, fork, block))
        except Exception as exc:
            # A missing provider must preserve the separate handoff evidence.
            return dict(error=error_text(exc))
    return await asyncio.gather(*(read(c) for c in controls))


async def capture(conn, epoch, node, folder):
    if not await one(conn, 'SELECT pingpong.trace_seal(%s)', (epoch,)):
        raise EvidenceError('trace seal refused')
    raw = bytes(await one(conn, 'SELECT pingpong.trace_export(%s)', (epoch,)))
    stats = json.loads(await one(conn, 'SELECT pingpong.trace_stats()'))
    with (folder / ('node-%d.bin' % node)).open('xb') as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())
    stats['sha256'] = digest(raw)
    save_json(folder / ('node-%d.json' % node), stats)
    if not await one(conn, 'SELECT pingpong.trace_release(%s)', (epoch,)):
        raise EvidenceError('trace release refused')
    # Decode from the persisted capture later, one node at a time.
    return stats


async def collect_segment(scenario, folder, controls, workers, sequences, clients_per_node,
                          sql_error, ordinal, remaining_ns, epoch, lms_cpu=False):
    _, rel, fork, block = scenario
    armed, clients = [], {}
    log = dict(epoch=epoch, wait_to_error=None)
    folder.mkdir()
    try:
        for node, control in enumerate(controls):
            if not await one(control, 'SELECT pingpong.trace_begin(%s::regclass,%s::int,%s::int,%s)',
                             (rel, fork, block, epoch)):
                raise EvidenceError('trace selector busy or unavailable on node %d' % node)
            armed.append(node)
        if lms_cpu:
            try:
                log['lms_cpu_before'] = await cpu.sample(controls)
            except EvidenceError as exc:
                log['lms_cpu_error'] = str(exc)
                return log
        log['start_ns'] = time.monotonic_ns()
        deadline = log['start_ns'] + remaining_ns
        wait_errors = 0
        # Commit acknowledgement precedes the next turn, including at an export boundary.
        while len(clients) < TURNS_PER_EXPORT and time.monotonic_ns() < deadline:
            node, slot = worker_for(ordinal + len(clients), clients_per_node)
            conn = workers[node, slot]
            worker = slot * 4 + node
            operand = worker + 1 if fork == 0 else worker
            seq = sequences[node, slot] + 1
            try:
                if fork == 0:
                    await conn.execute(HEAP_SQL, (operand,))
                else:
                    await conn.execute(AUX_SQL, (operand, fork))
            except sql_error as exc:
                detail = exc.diag.message_detail or ''
                log['failed_turn'] = dict(node=node, pid=conn.info.backend_pid, sequence=seq,
                                          sqlstate=exc.sqlstate, detail=detail)
                wait_errors = 1 if wait_error(detail) else None
                break
            clients[node, conn.info.backend_pid, seq] = operand
            sequences[node, slot] = seq
        log.update(end_ns=time.monotonic_ns(), successful_calls=len(clients), wait_to_error=wait_errors)
        if lms_cpu:
            try:
                log['lms_cpu_after'] = await cpu.sample(controls)
            except EvidenceError as exc:
                log['lms_cpu_error'] = str(exc)
    finally:
        # Persist the client outcomes even when the deadline interrupts an in-flight turn.
        save_json(folder / 'turns.json', [[*key, operand] for key, operand in clients.items()])
        exports = await asyncio.gather(*(asyncio.wait_for(
            capture(controls[n], epoch, n, folder), timeout=45) for n in armed),
            return_exceptions=True)
        for node, exported in zip(armed, exports):
            if isinstance(exported, BaseException):
                log.setdefault('capture_errors', {})[node] = error_text(exported)
            elif any(exported[k] for k in ('overflow', 'suppressed', 'late_events')):
                log.setdefault('capture_errors', {})[node] = 'trace loss'
        save_json(folder / 'segment.json', log)
    return log


def score_segment(folder, log, tag, nodes, totals, emit):
    rows = json.loads((folder / 'turns.json').read_text())
    clients = {(n, pid, seq): operand for n, pid, seq, operand in rows}
    if len(clients) != len(rows) or len(rows) != log['successful_calls']:
        raise EvidenceError('duplicate or missing client outcome')
    metadata = [json.loads((folder / ('node-%d.json' % n)).read_text()) for n in NODES]

    def events():
        for n in NODES:
            stats = metadata[n]
            raw = (folder / ('node-%d.bin' % n)).read_bytes()
            if digest(raw) != stats['sha256']:
                raise EvidenceError('persisted trace digest mismatch')
            yield from decode(raw, stats, tag, n, log['epoch'], nodes[n]['pid'])

    sealed = {n: stats['sealed_us'] for n, stats in enumerate(metadata)}
    account(events(), clients, sealed, totals, failed_turn=log.get('failed_turn'), on_handoff=emit)
    return [(stats['started_us'], stats['sealed_us']) for stats in metadata]


async def phase(scenario, folder, controls, workers, nodes, sequences, clients_per_node, sql_error,
                lms_cpu=False):
    name, rel, fork, block = scenario
    folder.mkdir()
    report = dict(scenario=name, status='INCOMPLETE', wait_to_error=None)
    save_json(folder / 'result.json', report)
    tags = [await tag_for(c, rel, fork, block) for c in controls]
    if len(set(tags)) != 1:
        raise EvidenceError('the four fixture BufferTags differ')
    tag = tags[0]
    report['tag'] = tag
    try:
        report['ctrc_settle'] = await settle_ctrc(controls)
    except EvidenceError as exc:
        report.update(status='FAIL', evidence_error=str(exc))
        save_json(folder / 'result.json', report)
        return report
    save_json(folder / 'result.json', report)
    before = await pi_samples(controls, rel, fork, block)
    save_json(folder / 'pi-before.json', before)
    active_ns = calls = 0
    segments = []
    epoch = time.time_ns()
    while active_ns < MIN_SECONDS * SECOND:
        batch = folder / ('segment-%04d' % (len(segments) + 1))
        log = await collect_segment(scenario, batch, controls, workers, sequences, clients_per_node,
                                    sql_error, calls, MIN_SECONDS * SECOND - active_ns, epoch, lms_cpu)
        segments.append((batch, log))
        if 'lms_cpu_error' in log and 'start_ns' not in log:
            report.update(status='FAIL', segments=len(segments), evidence_error=log['lms_cpu_error'])
            save_json(folder / 'result.json', report)
            return report
        epoch += 1
        active_ns += log['end_ns'] - log['start_ns']
        calls += log['successful_calls']
        elapsed = log['end_ns'] - segments[0][1]['start_ns']
        report.update(segments=len(segments), active_ns=active_ns, elapsed_ns=elapsed,
                      successful_calls=calls, wait_to_error=log['wait_to_error'])
        for field in ('failed_turn', 'capture_errors'):
            if field in log:
                report[field] = log[field]
        save_json(folder / 'result.json', report)
        if 'capture_errors' in log:
            raise EvidenceError('incomplete capture in ' + batch.name)
        if 'failed_turn' in log or 'lms_cpu_error' in log:
            break

    after = await pi_samples(controls, rel, fork, block)
    save_json(folder / 'pi-after.json', after)
    report['pi_activity'] = dict(complete=False, counts=None, reason='unverified trace window')
    totals = Measurements()
    try:
        with (folder / 'handoffs.jsonl').open('x') as f:
            def write_handoff(row):
                f.write(json.dumps(row, separators=(',', ':')) + '\n')

            spans = [score_segment(batch, log, tag, nodes, totals, write_handoff)
                     for batch, log in segments]
        windows = [(min(start for start, _ in node_spans), max(end for _, end in node_spans))
                   for node_spans in zip(*spans, strict=True)]
        report['pi_activity'] = pi_summary(before, after, tag, windows)
        report.update(totals.summary(), handoffs_per_second=sum(totals.counts)*SECOND/elapsed)
        if lms_cpu:
            if 'lms_cpu_error' in log:
                raise EvidenceError(log['lms_cpu_error'])
            report['lms_cpu_by_node'] = cpu.summarize([segment for _, segment in segments])
        checks = gates(totals.counts, elapsed, report['wait_to_error'], totals.head_ok,
                       'failed_turn' not in report)
        checks.update(totals.cost_gates())
        checks.update(pi_counts_complete=report['pi_activity']['complete'],
                      active_duration=active_ns >= MIN_SECONDS * SECOND,
                      isolated=totals.other_backend_installs == 0)
        report.update(gates=checks, status='PASS' if all(checks.values()) else 'FAIL')
    except EvidenceError as exc:
        report.update(status='FAIL', evidence_error=str(exc))
    save_json(folder / 'result.json', report)
    return report


def error_text(exc):
    # libpq connection errors can contain supplied connection information.
    if isinstance(exc, (EvidenceError, OSError, TimeoutError)):
        return str(exc) or type(exc).__name__
    return type(exc).__name__


async def connect_member(stack, service):
    import psycopg
    conn = await psycopg.AsyncConnection.connect(service=service, autocommit=True,
                                                  application_name='single_block_pingpong',
                                                  client_encoding='UTF8', connect_timeout=5)
    stack.push_async_callback(conn.close)
    return conn


async def open_controls(stack, services, build):
    controls, nodes = [], []
    for n in NODES:
        control = await connect_member(stack, services[n])
        controls.append(control)
        nodes.append(await identify(control, n, build))
    if len({(n['system_id'], n['db']) for n in nodes}) != 1:
        raise EvidenceError('nodes belong to different databases')
    return controls, nodes


async def preflight(services, build):
    async with AsyncExitStack() as stack:
        controls, nodes = await open_controls(stack, services, build)
        return dict(mode='preflight', status='OK', build=build, nodes=nodes,
                    client_encodings=[c.info.parameter_status('client_encoding') for c in controls],
                    config_sha256=settings_id(nodes))


async def run(args, folder, build, ledger):
    import psycopg
    workers, sequences = {}, {}
    # Leave time inside the group cap for the final sealed export on an interrupted call.
    work_deadline = asyncio.get_running_loop().time() + GROUP_SECONDS - 50
    async with AsyncExitStack() as stack:
        controls, nodes = await open_controls(stack, args.service, build)
        ledger.update(nodes=nodes, config_sha256=settings_id(nodes))
        save_json(folder/'ledger.json', ledger)
        for previous in sorted(folder.parent.glob('group-*/ledger.json')):
            old = json.loads(previous.read_text())
            if old.get('config_sha256', ledger['config_sha256']) != ledger['config_sha256']:
                raise EvidenceError('configuration changed within the campaign')
        for slot in range(args.clients_per_node):
            for n in NODES:
                worker = await connect_member(stack, args.service[n])
                ident = await identify(worker, n, build)
                if {**ident, 'pid':nodes[n]['pid']} != nodes[n]:
                    raise EvidenceError('worker and control identities differ')
                workers[n, slot], sequences[n, slot] = worker, 0
        for scenario in SCENARIOS:
            result_file = folder / scenario[0] / 'result.json'
            try:
                async with asyncio.timeout_at(work_deadline):
                    result = await phase(scenario, result_file.parent, controls, workers, nodes,
                                         sequences, args.clients_per_node, psycopg.Error, args.lms_cpu)
            finally:
                if result_file.exists():
                    ledger['scenarios'].append(json.loads(result_file.read_text()))
                    save_json(folder/'ledger.json', ledger)
            if ('failed_turn' in result or 'evidence_error' in result
                    or not result['heads_within_budget']):
                break
        after = [await identify(c,n,build) for n,c in enumerate(controls)]
        if after != nodes:
            raise EvidenceError('server or effective configuration changed during measurement')


def finish_group(folder, ledger, elapsed_ns):
    scenarios = ledger['scenarios']
    passed = ('error' not in ledger and elapsed_ns <= GROUP_SECONDS * SECOND
              and [r['scenario'] for r in scenarios] == [s[0] for s in SCENARIOS]
              and all(r['status'] == 'PASS'
                      and r.get('gates', {}).get('critical_messages_within_budget') is True
                      and r.get('gates', {}).get('round_trips_within_budget') is True
                      and r.get('gates', {}).get('pi_counts_complete') is True
                      for r in scenarios))
    ledger.update(elapsed_ns=elapsed_ns, status='PASS' if passed else 'FAIL')
    save_json(folder/'ledger.json', ledger)
    return 0 if passed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--service', action='append', required=True, help='libpq service, node order 0..3')
    parser.add_argument('--clients-per-node', type=int, choices=(1,), default=1)
    parser.add_argument('--lms-cpu', action='store_true',
                        help='measure all LMS workers on each Linux node around each timed segment')
    parser.add_argument('--build-manifest', type=Path, required=True)
    parser.add_argument('--campaign', type=Path, help='durable campaign directory for a measured run')
    parser.add_argument('--preflight', action='store_true',
                        help='check the four control connections and build identities without reserving a group')
    args = parser.parse_args()
    if len(args.service) != 4 or len(set(args.service)) != 4:
        parser.error('four distinct services in node order required')
    if sys.version_info < (3, 11):
        parser.error('driver requires Python 3.11 or newer')
    if not args.preflight and (args.campaign is None or not args.lms_cpu):
        parser.error('a measured run requires --campaign and --lms-cpu')
    if args.preflight:
        try:
            build = build_manifest(args.build_manifest)
            report = asyncio.run(preflight(args.service, build))
        except (Exception, KeyboardInterrupt) as exc:
            print(json.dumps(dict(mode='preflight', status='FAIL', error=error_text(exc))), file=sys.stderr)
            return 1
        print(json.dumps(report))
        return 0

    build = build_manifest(args.build_manifest)
    import psycopg  # fail before spending a group if runtime dependency is missing
    shape = dict(clients_per_node=args.clients_per_node, seconds_per_scenario=MIN_SECONDS,
                 group_limit_seconds=GROUP_SECONDS, turns_per_export=TURNS_PER_EXPORT,
                 minimum_handoffs_per_second=MIN_RATE,
                 maximum_wait_to_error=0, forks=[s[0] for s in SCENARIOS])
    if args.lms_cpu:
        shape['lms_cpu'] = True
    with reserve(args.campaign, shape, build) as folder:
        ledger = json.loads((folder/'ledger.json').read_text())
        group_start = time.monotonic_ns()
        ledger.update(schema_version=3, scenarios=[], started_utc=datetime.now(timezone.utc).isoformat(),
                      handoff_budget=dict(max_critical_messages=MAX_CRITICAL_MESSAGES,
                                          max_round_trip_upper_bound=MAX_ROUND_TRIPS))
        save_json(folder/'ledger.json', ledger)
        async def bounded():
            async with asyncio.timeout(GROUP_SECONDS):
                await run(args, folder, build, ledger)
        try:
            asyncio.run(bounded())
        except (Exception, KeyboardInterrupt) as exc:
            ledger['error'] = error_text(exc)
            if isinstance(exc, IdentityError):
                ledger['identity_error'] = exc.detail
        exit_code = finish_group(folder, ledger, time.monotonic_ns() - group_start)
        print(ledger['status'], folder/'ledger.json')
        return exit_code


if __name__ == '__main__':
    sys.exit(main())

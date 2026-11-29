"""Measure Linux LMS process CPU around each segment on the connected servers."""
import asyncio
from time import monotonic_ns

from pingpong_metrics import EvidenceError, NODES, SECOND


SAMPLE_SQL = """
SELECT current_setting('cluster.node_id')::int, current_setting('cluster.lms_workers')::int,
       pingpong.clock_ticks(), pid, backend_type, backend_start::text,
       pg_read_file('/proc/' || pid || '/stat', 0, 4096, true)
FROM pg_catalog.pg_stat_activity
WHERE backend_type IN ('lms', 'lms worker')
ORDER BY pid
"""


def parse_snapshot(node, rows, begin, end):
    if not rows or end < begin:
        raise EvidenceError('missing LMS sample or invalid read interval on node %d' % node)
    hz = rows[0][2]
    workers = {}
    for reported_node, expected, tick_rate, pid, role, started, stat in rows:
        if (reported_node != node or expected != len(rows) or hz <= 0 or tick_rate != hz
                or pid <= 0 or pid in workers or role not in ('lms', 'lms worker') or not started):
            raise EvidenceError('inconsistent LMS pool or clock on node %d' % node)
        # /proc/pid/stat field 2 (comm) can contain spaces and parentheses.
        prefix, sep, rest = (stat or '').rpartition(') ')
        if not sep or not prefix.startswith('%d (' % pid):
            raise EvidenceError('missing or misidentified LMS process on node %d' % node)
        fields = rest.split()  # field 3 (state) first
        try:
            user, system, start = (int(fields[i]) for i in (11, 12, 19))
        except (ValueError, IndexError) as exc:
            raise EvidenceError('incomplete LMS process counters on node %d' % node) from exc
        if min(user, system) < 0 or start <= 0:
            raise EvidenceError('invalid LMS process counters on node %d' % node)
        workers[pid] = dict(pid=pid, role=role, backend_start=started, start_ticks=start,
                            user_ticks=user, system_ticks=system)
    if sum(w['role'] == 'lms' for w in workers.values()) != 1:
        raise EvidenceError('missing or duplicate LMS primary on node %d' % node)
    return dict(node=node, clock_ticks_per_second=hz, read_begin_ns=begin, read_end_ns=end,
                workers=[workers[pid] for pid in sorted(workers)])


async def sample(controls):
    async def read(node, conn):
        begin = monotonic_ns()
        try:
            rows = await (await conn.execute(SAMPLE_SQL)).fetchall()
        except Exception as exc:
            # Keep libpq diagnostic strings (which can contain credentials) out of the ledger.
            raise EvidenceError('LMS CPU read failed on node %d (%s)' %
                                (node, type(exc).__name__)) from exc
        return parse_snapshot(node, rows, begin, monotonic_ns())

    if len(controls) != len(NODES):
        raise EvidenceError('four LMS control sessions required')
    # Drain all reads before the caller uses those sessions to seal its traces.
    results = await asyncio.gather(*(read(n, controls[n]) for n in NODES), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return results


def delta(before, after):
    node = before['node']
    if (before['clock_ticks_per_second'] != after['clock_ticks_per_second']
            or len(before['workers']) != len(after['workers'])
            or before['read_end_ns'] > after['read_begin_ns']):
        raise EvidenceError('LMS clock, cohort or sampling order changed on node %d' % node)
    user = system = 0
    for old, new in zip(before['workers'], after['workers']):
        if any(old[key] != new[key] for key in ('pid', 'role', 'backend_start', 'start_ticks')):
            raise EvidenceError('LMS process identity changed on node %d' % node)
        du = new['user_ticks'] - old['user_ticks']
        ds = new['system_ticks'] - old['system_ticks']
        if min(du, ds) < 0:
            raise EvidenceError('LMS counter regressed on node %d' % node)
        user += du
        system += ds
    return user, system


def summarize(segments):
    """Sum only bracketed segments. Across export gaps check continuity without charging CPU."""
    previous = {}
    totals = {}
    for log in segments:
        before, after = log['lms_cpu_before'], log['lms_cpu_after']
        if [s['node'] for s in before] != list(NODES) or [s['node'] for s in after] != list(NODES):
            raise EvidenceError('incomplete four-node LMS samples')
        for node, (first, last) in enumerate(zip(before, after)):
            if not first['read_end_ns'] <= log['start_ns'] < log['end_ns'] <= last['read_begin_ns']:
                raise EvidenceError('LMS samples do not bracket timed calls on node %d' % node)
            if node in previous:
                delta(previous[node], first)
            user, system = delta(first, last)
            row = totals.setdefault(node, dict(node=node, workers=len(first['workers']),
                clock_ticks_per_second=first['clock_ticks_per_second'], user_ticks=0,
                system_ticks=0, window_min_ns=0, window_max_ns=0))
            row['user_ticks'] += user
            row['system_ticks'] += system
            row['window_min_ns'] += last['read_begin_ns'] - first['read_end_ns']
            row['window_max_ns'] += last['read_end_ns'] - first['read_begin_ns']
            previous[node] = last
    for row in totals.values():
        row['cpu_seconds'] = (row['user_ticks'] + row['system_ticks']) / row['clock_ticks_per_second']
        row['cpu_pct_at_max_window'] = 100 * row['cpu_seconds'] * SECOND / row['window_max_ns']
        row['cpu_pct_at_min_window'] = 100 * row['cpu_seconds'] * SECOND / row['window_min_ns']
    return list(totals.values())

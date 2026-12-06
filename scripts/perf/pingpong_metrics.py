"""Account for a sealed single-BufferTag capture from the Resource-X trace probe."""
from collections import Counter, defaultdict
import re
import struct
from typing import NamedTuple


class EvidenceError(ValueError):
    pass


SEND, RECEIVE, APPLY, HEAD, RETIRE, PREUSE, UNLOCK, BEGIN, DONE, JOIN = range(1, 11)
ASSERT, BLOCK, PROOF, RELEASE, IMAGE, GRANT, SETTLE, LOCAL, BOOT, SOURCE, ACK = range(1, 12)
RECORD = struct.Struct('<5Ii10QiiiHHII')
NODES = range(4)
SECOND = 1_000_000_000
MIN_SECONDS = 60
MIN_RATE = 1000
MAX_CRITICAL_MESSAGES = 3
MAX_ROUND_TRIPS = 2


# Cumulative counters for one local node and physical block incarnation.
PI_OUTCOMES = {
    'PI_SUPERSEDE': ('create', 'supersede', 'replay', 'wait', 'reverse', 'refused'),
    'PI_RETIRE': ('holder', 'master', 'refused', 'shutdown'),
}


def pi_delta(before, after, node, tag):
    for sample in (before, after):
        if sample is None:
            raise EvidenceError('PI counters unavailable')
        if not isinstance(sample, dict) or sample.get('enabled') is not True:
            raise EvidenceError('PI collection disabled or unavailable')
        if (type(sample.get('node')) is not int or sample['node'] != node
                or sample.get('tag') != list(tag)
                or not all(type(part) is int for part in sample['tag'])):
            raise EvidenceError('PI counter node or BufferTag mismatch')
        for field in ('boot', 'incarnation', 'generation'):
            if not isinstance(sample.get(field), str) or not sample[field]:
                raise EvidenceError('missing PI counter identity: ' + field)
        for field in ('sample_us', 'lost'):
            if type(sample.get(field)) is not int or sample[field] < 0:
                raise EvidenceError('invalid PI snapshot ' + field)
        for event, outcomes in PI_OUTCOMES.items():
            counts = sample.get(event)
            if (not isinstance(counts, dict) or set(counts) != set(outcomes)
                    or any(type(count) is not int or count < 0 for count in counts.values())):
                raise EvidenceError('incomplete or invalid ' + event + ' counters')
    if any(before[k] != after[k] for k in ('boot', 'incarnation', 'generation', 'lost')):
        raise EvidenceError('PI identity, collection generation or loss changed')
    if before['sample_us'] >= after['sample_us']:
        raise EvidenceError('empty or reversed PI sampling window')
    counts = {}
    for event, outcomes in PI_OUTCOMES.items():
        counts[event] = {k: after[event][k] - before[event][k] for k in outcomes}
        if min(counts[event].values()) < 0:
            raise EvidenceError('PI counter regressed: ' + event)
    return counts


def pi_summary(before, after, tag, trace_windows):
    if any(len(rows) != len(NODES) for rows in (before, after, trace_windows)):
        raise EvidenceError('four PI snapshot pairs required')
    by_node = []
    for node in NODES:
        try:
            counts = pi_delta(before[node], after[node], node, tag)
            start, end = trace_windows[node]
            if not before[node]['sample_us'] <= start <= end <= after[node]['sample_us']:
                raise EvidenceError('PI snapshots do not cover the sealed trace window')
            by_node.append(dict(node=node, counts=counts, trace_window_us=[start, end]))
        except EvidenceError as exc:
            by_node.append(dict(node=node, counts=None, reason=str(exc)))
    complete = all(row['counts'] is not None for row in by_node)
    if complete and len({row['incarnation'] for row in before}) != 1:
        return dict(complete=False, counts=None, by_node=by_node,
                    reason='nodes observed different block incarnations')
    totals = None
    if complete:
        totals = {event: {k: sum(row['counts'][event][k] for row in by_node) for k in outcomes}
                  for event, outcomes in PI_OUTCOMES.items()}
    return dict(complete=complete, counts=totals, by_node=by_node)


class Event(NamedTuple):
    tag: tuple
    requester: int
    time: int
    formation: int
    session: int
    attempt: int
    base: int
    final: int
    values: tuple
    pid: int
    node: int
    peer: int
    kind: int
    detail: int
    flags: int

    @property
    def ref(self):
        return self.requester, self.formation, self.attempt


def decode(raw, stats, tag, node, epoch, owner):
    count = stats['count']
    if (tuple(stats['tag']) != tag or stats['epoch'] != epoch or stats['owner_pid'] != owner
            or stats['state'] != 2 or stats['record_bytes'] != RECORD.size
            or not 0 <= count == stats['exported'] <= stats['capacity'] <= 1048576
            or len(raw) != count * RECORD.size or stats['started_us'] <= 0
            or stats['sealed_us'] < stats['started_us']
            or any(stats[k] != 0 for k in ('late_events', 'overflow', 'suppressed'))):
        raise EvidenceError('incomplete or mismatched sealed trace on node %d' % node)
    for r in RECORD.iter_unpack(raw):
        if (r[:5] != tag or r[17] != node or r[5] not in NODES or r[16] <= 0
                or not stats['started_us'] <= r[6] <= stats['sealed_us']
                or r[19] not in range(SEND, JOIN + 1) or r[22] != 0):
            raise EvidenceError('invalid trace event on node %d' % node)
        yield Event(tag, *r[5:12], r[12:16], *r[16:22])


def percentiles(samples):
    values = sorted(samples)
    return {key: values[(len(values) * p + 99) // 100 - 1] if values else None
            for key, p in [('p50', 50), ('p99', 99)]}


def gates(counts, elapsed_ns, wait_errors, head_ok, complete):
    return dict(complete=complete, heads_within_budget=head_ok, zero_wait_errors=wait_errors == 0,
                all_nodes=len(counts) == 4 and min(counts) > 0,
                duration=elapsed_ns >= MIN_SECONDS * SECOND,
                handoff_rate=elapsed_ns > 0 and sum(counts) * SECOND >= MIN_RATE * elapsed_ns)


def wait_error(detail):
    # Consume the backend's terminal ERROR reason. Polls, retries and a timer
    # expiring internally need not have caused a SQL error.
    return bool(re.search(r'\bPGRAC_FAMILY=(?:RESOURCE_X PGRAC_REASON='
                          r'(?:FOLLOWER_DEADLINE_EXPIRED|HEAD_NO_PROGRESS_EXPIRED)|'
                          r'TT_AUTHORITY PGRAC_REASON=TX_WAIT_CALLER_DEADLINE_EXPIRED)\b', detail))


def head_intervals(history, end_us):
    first = history[0]
    if first.detail in (2, 3) or (first.detail == 1 and first.values[3] != 1):
        raise EvidenceError('missing head creation')
    maximum, ok = 0, True
    for index, e in enumerate(history):
        if e.detail not in range(6) or e.flags not in (0, 1, 2):
            raise EvidenceError('unknown head transition')
        if e.detail == 5:
            ok = False
        if not 1 <= e.detail <= 3 or e.flags == 2:
            continue
        progress, budget = e.values[:2]
        following = history[index + 1] if index + 1 < len(history) else None
        stop = end_us if following is None else following.time
        if not 0 < progress <= e.time <= stop or budget == 0:
            raise EvidenceError('invalid head progress interval')
        maximum = max(maximum, stop - progress)
        ok = ok and following is not None and stop - progress <= budget
    return maximum, ok


class CriticalPath(NamedTuple):
    messages: int
    delivered_frames: int
    serial_hops: int

    @property
    def round_trip_bound(self):
        return (self.serial_hops + 1) // 2


def critical_path(retired, frames):
    """Reconcile typed transport edges, counting logical dependencies once.
    The master's loopback costs zero. A split grant depends on the source
    proof. Delegated image authority removes that proof from the critical path.
    """
    r, s, base, final = retired.node, retired.peer, retired.base, retired.final
    delegated = bool(retired.flags & 4)
    sent, received = Counter(), Counter()
    for e in frames:
        if e.detail not in range(1, 12) or e.peer not in NODES or e.session != retired.session:
            raise EvidenceError('wire kind, peer or master incarnation mismatch')
        if e.detail in (RELEASE, SETTLE, SOURCE, ACK) or (delegated and e.detail == PROOF):
            continue
        src, dst = (e.node, e.peer) if e.kind == SEND else (e.peer, e.node)
        edge = (e.detail, src, dst, e.base, e.final, e.flags, *e.values[1:])
        if e.kind == RECEIVE:
            received[edge] += 1
        elif e.values[0] in (0, 1):
            sent[edge] += 1
    if {k:v for k,v in sent.items() if k[1] != k[2]} != {
            k:v for k,v in received.items() if k[1] != k[2]}:
        raise EvidenceError('critical send/receive mismatch')
    blocks = [e for e in received if e[0] == BLOCK and e[2] == s and e[3] == base]
    if len(blocks) != 1:
        raise EvidenceError('source or master of BLOCK unproven')
    master = blocks[0][1]
    block_final, authority = (final, 4) if delegated else (base, 0)
    # The trace records ordered_lane as well. Keep it in transport matching,
    # then project to the logical dependency, independent of retry count.
    edges = {e[:6] for e in received}
    boot = [e for e in edges if e[:5] == (BOOT, r, master, 0, 0)]
    if (len(boot) != 1 or boot[0][5] not in (0, 8)
            or blocks[0][6:8] != (2, 0)
            or not any(e[:6] == (IMAGE, s, r, base, final, authority)
                       and e[6:8] == (2, 2) for e in received)):
        raise EvidenceError('exact bootstrap, source X or current image unproven')
    expected = {boot[0], (BLOCK, master, s, base, block_final, authority),
                (IMAGE, s, r, base, final, authority)}
    if not delegated or any(e[0] == ASSERT or (e[0] == BOOT and e[3]) for e in edges):
        expected.update({(BOOT, master, r, base, 0, 0), (ASSERT, r, master, base, base, 0)})
    elif boot[0][5] != 8:
        raise EvidenceError('remote admission missing')
    if not delegated:
        expected.update({(PROOF, s, master, base, base, 1), (GRANT, master, r, base, final, 2)})
    if edges != expected:
        raise EvidenceError('incomplete or unknown critical message path')
    unique = sum(src != dst for _, src, dst, *_ in expected)
    delivered = sum(copies for edge, copies in received.items() if edge[1] != edge[2])
    # After BLOCK, IMAGE and (in split mode) PROOF -> GRANT are parallel.
    # Only the longer return chain extends the serial dependency depth.
    prefix = sum(src != dst for kind, src, dst, *_ in edges if kind in (BOOT, ASSERT, BLOCK))
    proof_and_grant = 0 if delegated else int(s != master) + int(master != r)
    return CriticalPath(unique, delivered, prefix + max(int(s != r), proof_and_grant))


class Measurements:
    def __init__(self):
        self.seen = set()
        self.counts = [0] * 4
        self.latencies = []
        self.messages = Counter()
        self.handoff_rounds = Counter()
        self.turn_rounds = Counter()
        self.head_max = 0
        self.head_ok = True
        self.other_backend_installs = 0

    def record(self, ref, node, latency, critical):
        if ref in self.seen:
            raise EvidenceError('acquisition repeated across trace exports')
        self.seen.add(ref)
        self.counts[node] += 1
        self.latencies.append(latency)
        self.messages[critical.messages] += 1
        self.handoff_rounds[critical.round_trip_bound] += 1

    def cost_gates(self):
        handoffs = sum(self.counts)

        def within_budget(histogram, limit):
            return (handoffs > 0 and sum(histogram.values()) == handoffs
                    and max(histogram, default=0) <= limit)

        return dict(critical_messages_within_budget=within_budget(self.messages, MAX_CRITICAL_MESSAGES),
                    round_trips_within_budget=within_budget(self.handoff_rounds, MAX_ROUND_TRIPS))

    def summary(self):
        n = len(self.latencies)
        committed = sum(self.turn_rounds.values())
        bounds_sum = sum(bound * turns for bound, turns in self.turn_rounds.items())
        return dict(handoffs=n, handoffs_by_node=self.counts, latency_us=percentiles(self.latencies),
                    critical_messages_histogram=dict(self.messages),
                    critical_messages_per_handoff=sum(k*v for k,v in self.messages.items())/n if n else None,
                    handoff_round_trip_bound_histogram=dict(self.handoff_rounds),
                    committed_turn_round_trip_bound_histogram=dict(self.turn_rounds),
                    handoff_round_trip_bound_per_committed_turn=bounds_sum / committed if committed else None,
                    head_max_no_progress_us=self.head_max, heads_within_budget=self.head_ok,
                    other_backend_installs=self.other_backend_installs)


def account(events, clients, sealed_us, totals, failed_turn=None, on_handoff=None):
    """clients maps successful (node, backend pid, operation sequence) to operand.
    Events are in capture order on each instance. Only requester timestamps
    participate in latency. Multiple local uses of a grant share one ref.
    """
    # A failed SQL operation can leave a BEGIN (and even a valid installation)
    # without a commit. Keep its head history, but never credit that caller.
    failed = None
    failed_start = None
    if failed_turn is not None:
        failed = tuple(failed_turn[k] for k in ('node', 'pid', 'sequence'))
    for ordinal, op in enumerate(clients):
        if op[0] != ordinal % 4:
            raise EvidenceError('successful turns out of node order')
    active, finished, retirements = {}, set(), {}
    outside_use = set()
    uses, heads, frames = defaultdict(list), defaultdict(list), defaultdict(list)
    for e in events:
        backend = e.node, e.pid
        if e.kind in (BEGIN, DONE):
            op = (*backend, e.values[0])
            if op == failed:
                if e.kind == BEGIN:
                    failed_start = e.time
                continue
            if e.node != e.requester or op not in clients or op in finished:
                raise EvidenceError('operation outside successful client turns')
            if e.kind == BEGIN:
                if backend in active or e.values[1] != clients[op]:
                    raise EvidenceError('overlapping or misdirected operation')
                active[backend] = (op, e.time, {})
            else:
                begin = active.pop(backend, None)
                if (not begin or begin[0] != op or begin[1] > e.time or begin[2]
                        or e.values[1] != (1 if e.tag[3] == 0 else 2)):
                    raise EvidenceError('missing modification or release')
                finished.add(op)
        elif e.kind in (PREUSE, UNLOCK) and backend in active:
            op, start, held = active[backend]
            if e.kind == PREUSE:
                if e.ref in held:
                    raise EvidenceError('duplicate pre-use without release')
                held[e.ref] = e
            else:
                use = held.pop(e.ref, None)
                if (not use or not use.values[0] or use.values[0] != e.values[0]
                        or not start <= use.time <= e.time or use.node != e.requester):
                    raise EvidenceError('release does not match use')
                uses[e.ref].append((start, use.time, op))
        elif e.kind == PREUSE:
            outside_use.add(e.ref)
        elif e.kind == HEAD:
            heads[e.ref, e.node, e.session].append(e)
        elif e.kind in (SEND, RECEIVE):
            frames[e.ref].append(e)
        elif e.kind == RETIRE:
            if e.ref in retirements:
                previous = retirements[e.ref]
                if previous._replace(time=e.time, pid=e.pid) != e:
                    raise EvidenceError('conflicting retirement for one acquisition')
            retirements[e.ref] = e
    if set(sealed_us) != set(NODES):
        raise EvidenceError('four sealed nodes required')
    if active or finished != clients.keys():
        raise EvidenceError('missing consumer or client completion')

    for (_, node, _), history in heads.items():
        maximum, within = head_intervals(history, sealed_us[node])
        totals.head_max = max(totals.head_max, maximum)
        totals.head_ok = totals.head_ok and within
    rounds_by_turn = dict.fromkeys(clients, 0)
    for ref, e in retirements.items():
        if failed_start is not None and e.node == failed[0] and e.values[3] >= failed_start:
            continue
        if not e.flags & 1 or e.flags & 2:
            raise EvidenceError('unsuccessful retirement')
        if e.detail != 1 or e.flags >> 8 != 2 or e.peer == e.node:
            continue
        image, authority, install, request = e.values
        if (e.flags not in (513, 517) or e.requester != e.node or e.peer not in NODES
                or min(e.formation, e.session, e.attempt, e.base) <= 0 or e.final <= e.base
                or not 0 < request <= min(image, authority) <= max(image, authority) <= install <= e.time
                or (e.flags & 4 and authority != image)):
            raise EvidenceError('invalid remote X installation')
        history = heads.get((ref, e.node, e.session))
        if not history or history[0].detail != 1 or history[0].time != request:
            raise EvidenceError('retirement without its head')
        matches = [(use, op) for start, use, op in uses.get(ref, ()) if start <= request <= install <= use]
        if not matches:
            if ref in outside_use and ref not in uses:
                totals.other_backend_installs += 1
                continue
            raise EvidenceError('remote X did not reach its initiating operation')
        use, op = min(matches)
        critical = critical_path(e, frames[ref])
        rounds_by_turn[op] += critical.round_trip_bound
        totals.record(ref, e.node, use - request, critical)
        if on_handoff is not None:
            on_handoff(dict(requester=e.node, source=e.peer, pid=op[1], operation=op[2],
                            formation=e.formation, master_session=e.session, attempt=e.attempt,
                            base_generation=e.base, final_generation=e.final,
                            latency_us=use - request, critical_messages=critical.messages,
                            delivered_critical_frames=critical.delivered_frames,
                            serial_remote_hops=critical.serial_hops,
                            round_trip_upper_bound=critical.round_trip_bound))
    totals.turn_rounds.update(rounds_by_turn.values())

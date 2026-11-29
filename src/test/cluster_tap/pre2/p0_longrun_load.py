"""Shared-table UPDATE workload that keeps running after errors.

Every connection repeats BEGIN / UPDATE one random row / COMMIT on the same
table through its own member, without retrying a failed transaction. Each
failure is kept with its SQLSTATE and server fields, each acknowledged
commit enters a ledger, and nothing here grants a positive result.
Author: SqlRush <sqlrush@gmail.com>
"""
from __future__ import annotations

from collections import Counter
import random
import threading
import time
from typing import Callable, Dict, List, Mapping, NamedTuple, Optional, Sequence, Tuple

SignalNotice = Callable[[int, int, bool, Optional[int]], None]

TABLE = 'lab.stop_load'
COMMITTED, ABORTED, COMMIT_FAILED, IN_DOUBT, ANOMALY = 'C', 'E', 'F', 'U', 'Z'


class Endpoint(NamedTuple):
    node: int
    conninfo: str


class Transaction(NamedTuple):
    outcome: str
    stage: str                      # statement that decided the outcome
    failures: Tuple[Tuple[str, object], ...]   # (stage, pq Result) in order
    link_lost: bool


def run_transaction(conn: object, row: int, note: Callable[[str], None],
                    on_failure: Optional[Callable[[str, object], None]] = None) -> Transaction:
    """One no-retry transaction. A COMMIT answered by an error is not a commit;
    a COMMIT whose answer never arrived is in doubt."""
    failures: List[Tuple[str, object]] = []

    def failed(stage: str, result: object) -> None:
        if on_failure is not None:
            on_failure(stage, result)
        failures.append((stage, result))

    note('BEGIN')
    result = conn.execute('BEGIN')
    if not result.ok:
        failed('BEGIN', result)
        return Transaction(ABORTED, 'BEGIN', tuple(failures), result.connection_lost)
    note('UPDATE')
    result = conn.execute('UPDATE %s SET v=v+1 WHERE id=%d' % (TABLE, row))
    outcome = None
    if not result.ok:
        failed('UPDATE', result)
        outcome = ABORTED
    elif result.command != 'UPDATE 1':
        # The row exists for every snapshot; any other count is a wrong answer.
        failed('UPDATE', result._replace(
            ok=False, severity='ANOMALY',
            message='UPDATE of one existing row reported "%s"' % result.command))
        outcome = ANOMALY
    if outcome is not None:
        if result.connection_lost:
            return Transaction(outcome, 'UPDATE', tuple(failures), True)
        note('ROLLBACK')
        undo = conn.execute('ROLLBACK')
        if not undo.ok:
            failed('ROLLBACK', undo)
        return Transaction(outcome, 'UPDATE', tuple(failures), undo.connection_lost)
    note('COMMIT')
    result = conn.execute('COMMIT')
    if result.ok and result.command == 'COMMIT':
        return Transaction(COMMITTED, 'COMMIT', (), False)
    if result.ok:
        result = result._replace(ok=False, severity='ANOMALY',
                                 message='COMMIT reported "%s"' % result.command)
        failed('COMMIT', result)
        return Transaction(ANOMALY, 'COMMIT', tuple(failures), False)
    outcome = IN_DOUBT if result.connection_lost else COMMIT_FAILED
    failed('COMMIT', result)
    return Transaction(outcome, 'COMMIT', tuple(failures), result.connection_lost)


def client_event(node: int, connection: int, phase: str, stage: str, result: object,
                 backend_pid: Optional[int], row: Optional[int] = None) -> Dict[str, object]:
    return dict(source='client', node=node, connection=connection, phase=phase, stage=stage,
                severity=result.severity or 'CONNECTION', sqlstate=result.sqlstate,
                message=result.message, detail=result.detail, hint=result.hint,
                location=result.location, connection_lost=result.connection_lost,
                backend_pid=backend_pid, row=row, unix=time.time())


# Anonymous libpq transport EOFs. A lost connection can also carry a server
# error or a local libpq failure; those still need ordinary classification.
EOF_MESSAGES = (
    'server closed the connection unexpectedly',
    'server closed the connection unexpectedly\n'
    '\tThis probably means the server terminated abnormally\n'
    '\tbefore or while processing the request.',
    'SSL SYSCALL error: EOF detected',
)


def signalled_disconnect(event: Mapping[str, object],
                         backend_signals: Mapping[Tuple[int, int], Mapping[str, object]]) -> bool:
    """Only a transport loss on an existing session of the signalled backend qualifies."""
    if (event.get('phase') != 'load' or event.get('stage') not in ('BEGIN', 'UPDATE', 'COMMIT', 'ROLLBACK')
            or event.get('connection_lost') is not True or event.get('severity') != 'CONNECTION'
            or event.get('message') not in EOF_MESSAGES
            or any(event.get(k) is not None for k in ('sqlstate', 'detail', 'hint', 'location'))):
        return False
    node, pid = event.get('node'), event.get('backend_pid')
    connected, observed = event.get('connected_ns'), event.get('observed_ns')
    if any(type(v) is not int for v in (node, pid, connected, observed)):
        return False
    receipt = backend_signals.get((node, pid))
    birth = event.get('backend_start')
    if (receipt is None or type(birth) is not int or birth <= 0
            or type(receipt.get('backend_start')) is not int or receipt['backend_start'] != birth):
        return False
    return 0 < connected < receipt['sent_ns'] < observed


class Worker(threading.Thread):
    """One persistent client connection of one member."""

    def __init__(self, endpoint: Endpoint, index: int, rows: int, seed: int,
                 connect: Callable[[Endpoint], object], phase: str,
                 emit: Callable[[Dict[str, object]], None], stop: threading.Event,
                 postmaster_signalled: threading.Event) -> None:
        super().__init__(daemon=True, name='load-n%d-c%d' % (endpoint.node, index))
        self.endpoint, self.index, self.rows, self.phase = endpoint, index, rows, phase
        self.random = random.Random(seed)
        self.connect_factory, self.emit = connect, emit
        self.stop_requested, self.postmaster_signalled = stop, postmaster_signalled
        self.connected_ns = 0
        self.conn: Optional[object] = None
        self.acked: Counter = Counter()
        self.doubt: Counter = Counter()
        self.ledger: List[Tuple[float, int, str]] = []
        self.counts: Counter = Counter()
        self.activity: Tuple[str, Optional[int], float] = ('IDLE', None, time.monotonic())

    def note(self, stage: str, row: Optional[int] = None) -> None:
        self.activity = (stage, row if row is not None else self.activity[1], time.monotonic())

    def completed(self) -> int:
        return sum(self.counts[key] for key in (COMMITTED, ABORTED, COMMIT_FAILED,
                                                IN_DOUBT, ANOMALY))

    def open_connection(self) -> bool:
        """Connect, retrying once a second until the load is told to stop."""
        if self.conn is not None:
            # Keep the published object until its replacement is ready: the
            # controller may still cancel it, even after its handles are closed.
            self.conn.close()
        while not self.stop_requested.is_set() and not self.postmaster_signalled.is_set():
            self.note('CONNECT')
            conn = self.connect_factory(self.endpoint)
            error = conn.connect()
            if error is None:
                self.connected_ns = time.monotonic_ns()
                self.conn = conn
                return True
            self.counts['connect_failures'] += 1
            self.emit(dict(source='client', node=self.endpoint.node, connection=self.index,
                           phase=self.phase, stage='CONNECT', severity='CONNECTION',
                           sqlstate=None, message=error, detail=None, hint=None,
                           location=None, connection_lost=True, backend_pid=None,
                           row=None, unix=time.time()))
            self.stop_requested.wait(1.0)
        return False

    def record_failure(self, stage: str, result: object) -> None:
        observed = result.observed_ns or time.monotonic_ns()
        event = client_event(self.endpoint.node, self.index, self.phase, stage, result,
                             self.conn.backend_pid, self.activity[1])
        self.emit(dict(event, observed_ns=observed, connected_ns=self.connected_ns,
                       backend_start=getattr(self.conn, 'backend_start', None)))

    def run(self) -> None:
        try:
            if not self.open_connection():
                return
            while not self.stop_requested.is_set():
                row = self.random.randint(1, self.rows)
                self.note('BEGIN', row)
                done = run_transaction(self.conn, row, self.note, self.record_failure)
                self.counts[done.outcome] += 1
                self.ledger.append((time.time(), row, done.outcome))
                if done.outcome == COMMITTED:
                    self.acked[row] += 1
                elif done.outcome == IN_DOUBT:
                    self.doubt[row] += 1
                if done.link_lost:
                    if self.postmaster_signalled.is_set():
                        return
                    self.counts['reconnects'] += 1
                    if not self.open_connection():
                        return
        except Exception as failure:    # the driver itself broke: never silent
            self.counts[ANOMALY] += 1
            self.emit(dict(
                source='client', node=self.endpoint.node, connection=self.index,
                phase=self.phase, stage=self.activity[0], severity='ANOMALY', sqlstate=None,
                message='workload client stopped: %s: %s' % (type(failure).__name__, failure),
                detail=None, hint=None, location=None, connection_lost=False,
                backend_pid=getattr(self.conn, 'backend_pid', None), row=self.activity[1],
                unix=time.time()))
        finally:
            self.note('EXITED')
            if self.conn is not None:
                self.conn.close()


class LoadResult(NamedTuple):
    summary: Dict[str, object]
    acked: Counter
    doubt: Counter
    ledgers: Dict[int, List[Tuple[int, float, int, str]]]


def run_load(endpoints: Sequence[Endpoint], clients_per_node: int, seconds: float, rows: int,
             connect: Callable[[Endpoint], object], phase: str,
             on_events: Callable[[List[Dict[str, object]]], None],
             on_progress: Callable[[Dict[str, object]], None],
             grace_seconds: float = 60.0, stall_abort_seconds: float = 300.0,
             progress_seconds: float = 10.0, base_seed: int = 4180,
             crash: Optional[Callable[[SignalNotice], dict]] = None) -> LoadResult:
    """Run the workload for the requested time. crash, when given, is called
    at the end of that time while every client is still running."""
    stop = threading.Event()
    postmaster_signalled = {ep.node: threading.Event() for ep in endpoints}
    targets = []
    backend_signals = {}
    injected = Counter()
    signal_lock = threading.Lock()
    event_lock = threading.Lock()
    accepting_events = True
    evidence_error: Optional[Exception] = None

    def sent(node: int, pid: int, postmaster: bool, backend_start: Optional[int]) -> None:
        # Called only after the OS accepted SIGKILL for this exact process.
        with signal_lock:
            receipt = dict(node=node, pid=pid, sent_ns=time.monotonic_ns(), backend_start=backend_start)
            targets.append(receipt)
            if postmaster:
                postmaster_signalled[node].set()
            else:
                backend_signals[node, pid] = receipt

    def emit(event: Dict[str, object]) -> None:
        nonlocal evidence_error
        # Serialize at the producer. A slow disk applies backpressure to clients.
        with event_lock:
            if not accepting_events:
                # A worker that outlived cancellation already failed the load.
                return
            try:
                on_events([event])
                with signal_lock:
                    if signalled_disconnect(event, backend_signals):
                        injected[event['node']] += 1
            except Exception as error:
                if evidence_error is None:
                    evidence_error = error
                stop.set()

    workers = [Worker(endpoint, index, rows, (base_seed + endpoint.node) * 1000 + index,
                      connect, phase, emit, stop, postmaster_signalled[endpoint.node])
               for endpoint in endpoints for index in range(clients_per_node)]

    def sample(started: float) -> Dict[str, object]:
        per_node: Dict[int, Counter] = {e.node: Counter() for e in endpoints}
        for worker in workers:
            per_node[worker.endpoint.node].update(worker.counts)
        return dict(elapsed_seconds=round(time.monotonic() - started, 3), unix=time.time(),
                    nodes=[dict(node=node, commits=c[COMMITTED],
                                failed=c[ABORTED] + c[COMMIT_FAILED] + c[ANOMALY],
                                in_doubt=c[IN_DOUBT]) for node, c in sorted(per_node.items())])

    started = time.monotonic()
    started_workers = []
    try:
        for worker in workers:
            worker.start()
            started_workers.append(worker)
        last_progress, last_total, last_change, stall = started, 0, started, None
        while time.monotonic() - started < seconds:
            remaining = seconds - (time.monotonic() - started)
            if stop.wait(min(0.5, progress_seconds, max(0.0, remaining))):
                break
            now = time.monotonic()
            total = sum(worker.completed() for worker in workers)
            if total != last_total:
                last_total, last_change = total, now
            elif stall_abort_seconds > 0 and now - last_change >= stall_abort_seconds:
                stall = dict(seconds_without_any_completed_transaction=round(now - last_change, 3),
                             at_elapsed_seconds=round(now - started, 3))
                break
            if now - last_progress >= progress_seconds:
                last_progress = now
                on_progress(sample(started))
        crash_report = None
        if crash is not None and stall is None and not stop.is_set():
            crash_report = dict(crash(sent), targets=targets)
    finally:
        stop.set()
        try:
            limit = time.monotonic() + grace_seconds
            for worker in started_workers:
                worker.join(max(0.0, limit - time.monotonic()))
            hangs = []
            for worker in started_workers:
                if worker.is_alive():
                    stage, row, since = worker.activity
                    hangs.append(dict(node=worker.endpoint.node, connection=worker.index, stage=stage,
                                      row=row, blocked_seconds=round(time.monotonic() - since, 3),
                                      backend_pid=getattr(worker.conn, 'backend_pid', None),
                                      cancel_sent=bool(worker.conn and worker.conn.cancel())))
            for worker in started_workers:
                if worker.is_alive():
                    worker.join(5.0)
        finally:
            # Finish any in-flight write before another phase can use the sink.
            with event_lock:
                accepting_events = False
    for hang in hangs:
        owner = next(w for w in workers if (w.endpoint.node, w.index)
                     == (hang['node'], hang['connection']))
        hang['returned_after_cancel'] = not owner.is_alive()
    if evidence_error is not None:
        raise evidence_error
    elapsed = time.monotonic() - started
    acked: Counter = Counter()
    doubt: Counter = Counter()
    nodes = []
    ledgers: Dict[int, List[Tuple[int, float, int, str]]] = {}
    for endpoint in endpoints:
        mine = [w for w in workers if w.endpoint.node == endpoint.node]
        counts: Counter = Counter()
        for worker in mine:
            counts.update(worker.counts)
            acked.update(worker.acked)
            doubt.update(worker.doubt)
            ledgers.setdefault(endpoint.node, []).extend(
                (worker.index, when, row, outcome) for when, row, outcome in worker.ledger)
        nodes.append(dict(node=endpoint.node, connections=len(mine), commits=counts[COMMITTED],
                          statement_errors=counts[ABORTED], commit_errors=counts[COMMIT_FAILED],
                          in_doubt=counts[IN_DOUBT], anomalies=counts[ANOMALY],
                          reconnects=counts['reconnects'],
                          connect_failures=counts['connect_failures'],
                          injected_disconnects=injected[endpoint.node]))
    on_progress(sample(started))
    summary = dict(clients_per_node=clients_per_node, requested_seconds=seconds,
                   elapsed_seconds=round(elapsed, 3), rows=rows, base_seed=base_seed,
                   nodes=nodes, commits=sum(n['commits'] for n in nodes), hangs=hangs,
                   stall=stall, crash=crash_report,
                   ran_requested_time=stall is None and elapsed >= seconds)
    return LoadResult(summary, acked, doubt, ledgers)


def reconcile(rows: int, acked: Mapping[int, int], doubt: Mapping[int, int],
              observed_rows: int, observed: Mapping[int, int],
              keep: int = 20) -> Dict[str, object]:
    """Compare one member's table with the commit ledger, row by row.

    Every acknowledged commit must be present; nothing beyond acknowledged
    plus in-doubt commits may be present."""
    violations = []
    for row in sorted(set(acked) | set(doubt) | set(observed)):
        low = acked.get(row, 0)
        high = low + doubt.get(row, 0)
        value = observed.get(row, 0)
        if not 1 <= row <= rows:
            violations.append(dict(kind='UNKNOWN_ROW', row=row, value=value))
        elif value < low:
            violations.append(dict(kind='COMMITTED_MISSING', row=row, value=value,
                                   acknowledged=low, in_doubt=high - low))
        elif value > high:
            violations.append(dict(kind='UNCOMMITTED_PRESENT', row=row, value=value,
                                   acknowledged=low, in_doubt=high - low))
    if observed_rows != rows:
        violations.append(dict(kind='ROW_COUNT', expected=rows, value=observed_rows))
    return dict(status='PASS' if not violations else 'FAIL', rows=observed_rows,
                value_sum=sum(observed.values()), acknowledged=sum(acked.values()),
                in_doubt=sum(doubt.values()), violation_count=len(violations),
                violations=violations[:keep])

"""Judge a retained long-run directory; reads files only.

The rule is fixed: every server ERROR/FATAL/PANIC, every crash indicator and
every client error fails the run unless it is classified and an explicit
allow-list entry names it. With no allow-list nothing is allowed.
Unclassified records, PANIC, crash indicators and wrong answers can never
be allowed. Labels from p0_longrun_rules.py sort failures for the reader.
Author: SqlRush <sqlrush@gmail.com>
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
from typing import Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

import p0_longrun_rules as rules
from p0_longrun_cycle import OVERFLOW, planned_steps
from p0_longrun_load import signalled_disconnect
from p0_longrun_logs import read_events, signature

NEVER_ALLOWED = ('PANIC', 'CRASH', 'ANOMALY')
NATIVE, SELFTEST = 'native-four-member', 'selftest-plain-single'
KEEP_RAW = 20


def load_allow_list(path: Optional[Path]) -> Dict[str, object]:
    """Entries need an id, a reason and a message pattern that cannot match
    everything; they apply to ERROR records unless severities says FATAL."""
    if path is None:
        return dict(file=None, sha256=None, entries=[])
    data = Path(path).read_bytes()
    document = json.loads(data)
    if not isinstance(document, dict) or document.get('version') != 1:
        raise ValueError('unsupported allow-list version')
    entries, seen = [], set()
    for entry in document.get('entries', []):
        unknown = set(entry) - {'id', 'reason', 'message', 'sqlstate', 'phases', 'sources',
                                'severities'}
        if unknown or not all(isinstance(entry.get(k), str) and entry[k].strip()
                              for k in ('id', 'reason', 'message')):
            raise ValueError('allow-list entry needs id, reason and message only')
        if entry['id'] in seen:
            raise ValueError('duplicate allow-list entry: ' + entry['id'])
        seen.add(entry['id'])
        pattern = re.compile(entry['message'])
        if pattern.search('') or (pattern.search('qqq') and pattern.search('777')):
            raise ValueError('allow-list pattern matches arbitrary messages: ' + entry['id'])
        severities = tuple(entry.get('severities', ('ERROR',)))
        if not severities or set(severities) - {'ERROR', 'FATAL', 'CONNECTION'}:
            raise ValueError('allow-list may only name ERROR, FATAL or CONNECTION records')
        entries.append(dict(id=entry['id'], reason=entry['reason'], pattern=pattern,
                            message=entry['message'], sqlstate=entry.get('sqlstate'),
                            phases=tuple(entry.get('phases', ())),
                            sources=tuple(entry.get('sources', ())), severities=severities))
    return dict(file=str(path), sha256=hashlib.sha256(data).hexdigest(), entries=entries)


def allowed_by(event: Mapping[str, object], allow: Mapping[str, object]) -> Optional[str]:
    if event.get('severity') in NEVER_ALLOWED:
        return None
    for entry in allow['entries']:
        if (event.get('severity') in entry['severities']
                and (not entry['sqlstate'] or event.get('sqlstate') == entry['sqlstate'])
                and (not entry['phases'] or event.get('phase') in entry['phases'])
                and (not entry['sources'] or event.get('source') in entry['sources'])
                and entry['pattern'].search(str(event.get('message') or ''))):
            return entry['id']
    return None


class Tally:
    """Counts of every failure record, sorted by label."""

    def __init__(self, allow: Mapping[str, object]) -> None:
        self.allow = allow
        self.buckets: Dict[str, Dict[str, object]] = {
            bucket: dict(server=0, client=0, allowed=0, rules=Counter(), steps=Counter(),
                         sample=None) for bucket in rules.BUCKETS}
        self.unclassified_count = 0
        self.unclassified_signatures: Counter = Counter()
        self.unclassified_raw: List[str] = []       # first record of each distinct form
        self.unclassified_more: List[str] = []      # later records, to fill the list
        self.allowed: Counter = Counter()
        self.severities: Counter = Counter()
        self.failing = Counter()        # by source

    def add(self, event: Mapping[str, object], cycle: int) -> None:
        self.severities['%s/%s' % (event['source'], event['severity'])] += 1
        rule = rules.classify(event)
        permit = allowed_by(event, self.allow) if rule is not None else None
        if permit is not None:
            self.allowed[permit] += 1
            if rule is not None:
                self.buckets[rule.bucket]['allowed'] += 1
            return
        self.failing[str(event['source'])] += 1
        where = 'cycle %d node %s step %s' % (cycle, event.get('node'), event.get('phase'))
        raw = str(event.get('raw') or json.dumps(
            {k: event.get(k) for k in ('severity', 'sqlstate', 'message', 'detail', 'stage',
                                       'location', 'backend_pid')}, sort_keys=True))
        if rule is None:
            self.unclassified_count += 1
            form = signature(event)
            keep = self.unclassified_raw if form not in self.unclassified_signatures \
                else self.unclassified_more
            self.unclassified_signatures[form] += 1
            if len(keep) < KEEP_RAW:
                keep.append('[%s %s] %s' % (event['source'], where, raw))
            return
        bucket = self.buckets[rule.bucket]
        bucket[str(event['source'])] += 1
        bucket['rules'][rule.rule_id] += 1
        bucket['steps'][str(event.get('phase'))] += 1
        if bucket['sample'] is None:
            bucket['sample'] = '[%s %s] %s' % (event['source'], where, raw)


def boundaries(journal: Mapping[str, object], node: str,
               forced: Optional[Mapping[str, object]]) -> List[Tuple[int, str]]:
    marks = [(int(step['log_start'][node]), str(step['name']))
             for step in journal['steps'] if node in step.get('log_start', {})]
    if forced and node in forced.get('log_start', {}):
        marks.append((int(forced['log_start'][node]), 'forced_cleanup'))
    return marks


def document(path: Path, failures: List[Dict[str, object]],
             fields: Sequence[str]) -> Optional[Dict[str, object]]:
    """Read one required evidence object; damaged evidence is a failed run."""
    if not path.exists():
        failures.append(dict(code='EVIDENCE_MISSING', what=path.name))
        return None
    try:
        value = json.loads(path.read_text())
        if not isinstance(value, dict) or any(key not in value for key in fields):
            raise ValueError('missing evidence object fields')
        return value
    except (OSError, ValueError) as error:
        failures.append(dict(code='EVIDENCE_INVALID', what=path.name, detail=str(error)))
        return None


def member_coverage(records: object, key: str, members: int, what: str,
                    failures: List[Dict[str, object]],
                    fields: Optional[Mapping[str, type]] = None) -> bool:
    """Require every member once and the fields its evidence consumer needs."""
    identifiers = [record.get(key) for record in records if isinstance(record, dict)] \
        if isinstance(records, list) else []
    valid = (isinstance(records, list) and len(records) == members
             and len(identifiers) == members
             and all(type(value) is int for value in identifiers)
             and set(identifiers) == set(range(members))
             and all(type(record.get(field)) is kind for record in records
                     for field, kind in (fields or {}).items()))
    if not valid:
        failures.append(dict(code='EVIDENCE_INVALID', what=what,
                             detail='expected each member 0..%d once with required fields'
                                    % (members - 1)))
    return valid


def client_events(path: Path, expected: object,
                  failures: List[Dict[str, object]]) -> Iterator[Dict[str, object]]:
    if not path.is_file():
        failures.append(dict(code='EVIDENCE_MISSING', what=path.name))
        return
    records = 0
    sealed = False

    def invalid(reason: str) -> None:
        failures.append(dict(code='EVIDENCE_INVALID', what=path.name, detail=reason))

    try:
        with path.open('rb') as stream:
            for number, line in enumerate(stream, 1):
                try:
                    if sealed:
                        invalid('data after EOF at line %d' % number)
                    if not line.endswith(b'\n'):
                        raise ValueError('truncated line')
                    event = json.loads(line.decode('utf-8'))
                    if not isinstance(event, dict):
                        raise ValueError('expected a JSON object')
                    if event.get('record') == 'EOF':
                        sealed = True
                        if (set(event) != {'record', 'client_errors'}
                                or type(event['client_errors']) is not int
                                or event['client_errors'] != records):
                            raise ValueError('EOF count disagrees with raw records')
                        continue
                    if (event.get('source') != 'client' or 'count' in event
                            or not isinstance(event.get('severity'), str)
                            or not isinstance(event.get('phase'), str)):
                        raise ValueError('expected a single client error record')
                    records += 1
                    yield event
                except ValueError as error:
                    invalid('line %d: %s' % (number, error))
    except OSError as error:
        invalid(str(error))
    if not sealed:
        invalid('missing EOF')
    if type(expected) is not int or records != expected:
        invalid('raw records %d disagree with producer total %r' % (records, expected))


def crash_backend_signals(crash: object, members: int) -> Dict[Tuple[int, int], dict]:
    """Validate successful SIGKILL receipts, returning only backend candidates."""
    if not isinstance(crash, dict) or crash.get('signal') != 'SIGKILL':
        raise ValueError('missing SIGKILL report')
    masters, targets = crash.get('postmasters'), crash.get('targets')
    if (not isinstance(masters, list) or len(masters) != members
            or not all(type(pid) is int and pid > 0 for pid in masters)
            or len(set(masters)) != members or not isinstance(targets, list)):
        raise ValueError('missing crash target identities')
    signalled = {}
    seen = set()
    for target in targets:
        if not isinstance(target, dict):
            raise ValueError('invalid signal receipt')
        node, pid, when = (target.get(k) for k in ('node', 'pid', 'sent_ns'))
        if (any(type(v) is not int for v in (node, pid, when))
                or not 0 <= node < members or pid <= 0 or when <= 0 or pid in seen):
            raise ValueError('invalid or duplicate signal receipt')
        seen.add(pid)
        signalled[node, pid] = target
    for node, pid in enumerate(masters):
        if signalled.pop((node, pid), None) is None:
            raise ValueError('postmaster lacks a matching signal receipt')
    return signalled


def judge_cycle(directory: Path, spec: Mapping[str, object], members: int,
                tally: Tally) -> Dict[str, object]:
    cycle = int(spec['cycle'])
    report: Dict[str, object] = dict(cycle=cycle, clients_per_node=spec['clients_per_node'],
                                    seconds=spec['seconds'], failures=[], steps=[], nodes=[],
                                    server_records=0, client_records=0)
    failures: List[Dict[str, object]] = report['failures']
    journal_path = directory / 'evidence' / 'steps.json'
    journal = document(journal_path, failures, ('members', 'steps', 'log_end'))
    if journal is None:
        return report
    if not member_coverage(journal['members'], 'id', members, 'steps.json members', failures,
                           fields={'logfile': str}):
        journal['members'] = []
    done = {step['name']: step for step in journal['steps']}
    plan = planned_steps(spec)
    for name in plan:
        step = done.get(name, dict(status='NOT_RUN', reason='no record'))
        report['steps'].append(dict(name=name, status=step['status'],
                                    error=step.get('error') or step.get('reason'),
                                    seconds=round(step['finished_unix'] - step['started_unix'], 3)
                                    if 'finished_unix' in step else None))
        if step['status'] != 'PASS':
            failures.append(dict(code='STEP_NOT_PASSED', step=name, status=step['status'],
                                 error=step.get('error') or step.get('reason')))
    forced_path = directory / 'forced-cleanup.json'
    forced = json.loads(forced_path.read_text()) if forced_path.exists() else None
    if forced:
        failures.append(dict(code='FORCED_CLEANUP', detail=forced.get('detail')))
    elif journal.get('left_running'):
        failures.append(dict(code='LEFT_RUNNING'))
    before = sum(tally.failing.values())
    for member in journal['members']:
        log = directory / member['logfile']
        if not log.is_file():
            if any(s['name'] == 'start' for s in journal['steps']):
                failures.append(dict(code='EVIDENCE_MISSING', what=member['logfile']))
            continue
        end = journal['log_end'].get(str(member['id']))
        if type(end) is not int or end < 0 or log.stat().st_size < end:
            failures.append(dict(code='EVIDENCE_INVALID', what=member['logfile'],
                                 detail='log is shorter than its recorded end or has no end'))
        for event in read_events(log, int(member['id']),
                                 boundaries(journal, str(member['id']), forced)):
            report['server_records'] += 1
            tally.add(event, cycle)
    through_load = set(plan[:plan.index('load') + 1])
    covered_client_records = 0
    evidence = directory / 'evidence'
    if (evidence / OVERFLOW).exists():
        failures.append(dict(code=OVERFLOW))
    load_path = directory / 'evidence' / 'load.json'
    load = document(load_path, failures, ('nodes', 'commits', 'elapsed_seconds', 'hangs',
                    'stall', 'crash', 'ran_requested_time', 'requested_seconds',
                    'clients_per_node', 'rows')) \
        if load_path.exists() or done.get('load', {}).get('status') == 'PASS' else None
    if load is not None and not member_coverage(load['nodes'], 'node', members,
                                               'load.json members', failures,
                                               fields={'connections': int, 'commits': int,
                                                       'anomalies': int, 'injected_disconnects': int}):
        load = None
    signals = {}
    if load is not None and spec.get('crash'):
        try:
            signals = crash_backend_signals(load['crash'], members)
        except ValueError as error:
            failures.append(dict(code='EVIDENCE_INVALID', what='load.json crash', detail=str(error)))
    injected = Counter()
    for event in client_events(evidence / 'client-errors.jsonl',
                               journal.get('client_errors_total'), failures):
        report['client_records'] += 1
        if event['phase'] in through_load:
            covered_client_records += 1
        if signalled_disconnect(event, signals):
            injected[event['node']] += 1
        else:
            tally.add(event, cycle)
    report['injected_disconnects'] = sum(injected.values())
    load_step = done.get('load', {})
    if load_step.get('status') == 'PASS':
        detail = load_step.get('detail')
        expected = detail.get('client_errors') if isinstance(detail, dict) else None
        if type(expected) is not int or expected < 0:
            failures.append(dict(code='EVIDENCE_INVALID',
                                 what='steps.json load.detail.client_errors',
                                 detail='missing or invalid cumulative client error count'))
        elif covered_client_records != expected:
            failures.append(dict(code='EVIDENCE_INVALID', what='client-errors.jsonl',
                                 detail='records through load total %d; producer recorded %d'
                                        % (covered_client_records, expected)))
    report['failing_records'] = sum(tally.failing.values()) - before
    if report['failing_records']:
        failures.append(dict(code='ERRORS_NOT_ALLOWED', count=report['failing_records']))
    if not (directory / 'evidence/progress.jsonl').is_file():
        failures.append(dict(code='EVIDENCE_MISSING', what='progress.jsonl'))
    if load is not None:
        report.update(nodes=load['nodes'], commits=load['commits'],
                      elapsed_seconds=load['elapsed_seconds'], hangs=load['hangs'],
                      stall=load['stall'], crash=load['crash'])
        elapsed = load['elapsed_seconds']
        elapsed_valid = (type(elapsed) in (int, float) and math.isfinite(elapsed)
                         # run_load records elapsed time rounded to three decimals.
                         and elapsed >= spec['seconds'] - 0.0005)
        if (load['ran_requested_time'] is not True
                or not elapsed_valid
                or load['requested_seconds'] != spec['seconds']
                or load['clients_per_node'] != spec['clients_per_node']
                or load['rows'] != spec['rows']
                or (spec.get('crash') and not load['crash'])):
            failures.append(dict(code='EVIDENCE_INVALID', what='load.json',
                                 detail='requested workload duration, shape or crash unproven'))
        if load['commits'] != sum(node['commits'] for node in load['nodes']):
            failures.append(dict(code='EVIDENCE_INVALID', what='load.json',
                                 detail='commit total disagrees with per-member counts'))
        for node in load['nodes']:
            if node['injected_disconnects'] != injected[node['node']]:
                failures.append(dict(code='EVIDENCE_INVALID', what='client-errors.jsonl',
                                     detail='injected disconnect count disagrees for node %d' % node['node']))
            if node.get('connections') != spec['clients_per_node']:
                failures.append(dict(code='EVIDENCE_INVALID', what='load.json',
                                     detail='member connection count disagrees with plan'))
            if node['commits'] <= 0:
                failures.append(dict(code='NODE_WITHOUT_COMMITS', node=node['node']))
            if node['anomalies']:
                failures.append(dict(code='WRONG_CLIENT_ANSWERS', node=node['node'],
                                     count=node['anomalies']))
        if load['hangs']:
            failures.append(dict(code='HUNG_CONNECTIONS', count=len(load['hangs'])))
        if load['stall']:
            failures.append(dict(code='WORKLOAD_STALLED', detail=load['stall']))
    if done.get('load', {}).get('status') == 'PASS':
        for node in range(members):
            name = 'ledger-node%d.txt' % node
            if not (directory / 'evidence' / name).is_file():
                failures.append(dict(code='EVIDENCE_MISSING', what=name))
    report['reconciliations'] = []
    for name in ('verify', 'reverify', 'reverify_again'):
        path = directory / 'evidence' / (name + '.json')
        if path.exists() or done.get(name, {}).get('status') == 'PASS':
            answer = document(path, failures, ('step', 'members'))
            if answer is None:
                continue
            if not member_coverage(answer['members'], 'node', members,
                                   name + '.json members', failures, fields={'status': str}):
                # Preserve observed mismatches without forwarding malformed
                # member structures to either the judge or the report renderer.
                bad = [m.get('node') for m in answer['members'] if isinstance(m, dict)
                       and m.get('status') != 'PASS'] \
                    if isinstance(answer['members'], list) else []
                if bad:
                    failures.append(dict(code='LEDGER_MISMATCH', step=name, members=bad))
                continue
            report['reconciliations'].append(answer)
            if (answer['step'] != name
                    or any(m['status'] == 'PASS' and (m.get('rows') != spec['rows']
                               or m.get('violation_count') != 0) for m in answer['members'])):
                failures.append(dict(code='EVIDENCE_INVALID', what=name + '.json',
                                     detail='reconciliation disagrees with plan or measurements'))
            bad = [m for m in answer['members'] if m['status'] != 'PASS']
            if bad:
                failures.append(dict(code='LEDGER_MISMATCH', step=name,
                                     members=[m['node'] for m in bad]))
    return report


def judge(run: Path, allow_file: Optional[Path] = None) -> Dict[str, object]:
    """Compute the verdict of a retained run directory."""
    run = Path(run)
    plan = json.loads((run / 'plan.json').read_text())
    allow = load_allow_list(allow_file)
    tally = Tally(allow)
    native = plan['mode'] == NATIVE
    members = 4 if native else int(plan['members'])
    cycles = [judge_cycle(run / ('cycle%d' % spec['cycle']), spec, members, tally)
              for spec in plan['cycles']]
    failures = [dict(failure, cycle=c['cycle']) for c in cycles for failure in c['failures']]
    controller = run / 'controller.json'
    if controller.exists():
        state = json.loads(controller.read_text())
        for problem in state.get('problems', []):
            failures.append(dict(code='CONTROLLER', detail=problem))
    crash_cycles = [c for c, spec in zip(cycles, plan['cycles']) if spec.get('crash')]

    def stop_passed(cycle: Mapping[str, object]) -> bool:
        return any(s['name'] == 'stop' and s['status'] == 'PASS' for s in cycle['steps'])

    passed = not failures
    result = dict(
        verdict=('PASS' if passed else 'FAIL') if native
        else ('SELFTEST_OK' if passed else 'SELFTEST_FAILED'),
        acceptance_result=native, mode=plan['mode'],
        zero_errors=not sum(tally.failing.values()) and not any(
            f['code'] in ('EVIDENCE_MISSING', 'EVIDENCE_INVALID', OVERFLOW) for f in failures),
        failures=failures, cycles=cycles,
        totals=dict(failing_server_records=tally.failing['server'],
                    failing_client_records=tally.failing['client'],
                    allowed_records=sum(tally.allowed.values()),
                    unclassified=tally.unclassified_count, by_severity=dict(tally.severities)),
        buckets={name: dict(server=b['server'], client=b['client'], allowed=b['allowed'],
                            rules=dict(b['rules']), steps=dict(b['steps']), sample=b['sample'])
                 for name, b in tally.buckets.items()},
        buckets_without_text_rule=list(rules.BUCKETS_WITHOUT_TEXT_RULE),
        unclassified=dict(count=tally.unclassified_count,
                          first_raw=(tally.unclassified_raw + tally.unclassified_more)[:KEEP_RAW],
                          signatures=[dict(count=n, signature=s) for s, n in
                                      tally.unclassified_signatures.most_common(50)]),
        allow_list=dict(file=allow['file'], sha256=allow['sha256'],
                        entries=[dict(id=e['id'], reason=e['reason'], message=e['message'],
                                      matched=tally.allowed[e['id']]) for e in allow['entries']]),
        sections=dict(
            workload='RUN' if any('commits' in c for c in cycles) else 'NOT_RUN',
            normal_stop=dict(requested=len(cycles), passed=sum(stop_passed(c) for c in cycles)),
            crash_restart_reconcile=('NOT_RUN' if not crash_cycles else 'PASS'
                                     if not any(c['failures'] for c in crash_cycles) else 'FAIL'),
            service_after_member_isolation='NOT_IMPLEMENTED',
            directed_capacity_cases='NOT_RUN'),
        rule_table=dict(rules=len(rules.RULES), sha256=hashlib.sha256(
            Path(rules.__file__).read_bytes()).hexdigest()),
        identity=json.loads((run / 'identity.json').read_text())
        if (run / 'identity.json').exists() else None)
    return result

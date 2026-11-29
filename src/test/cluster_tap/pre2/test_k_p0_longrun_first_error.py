"""Failure ordering before rollback, and attribution against actual signal targets.
Author: SqlRush <sqlrush@gmail.com>
"""
import json
import os
import signal
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from p0_longrun_cluster import CohortProvider
from p0_longrun_cycle import Evidence
from p0_longrun_judge import judge
from p0_longrun_load import Endpoint, Worker, run_load, signalled_disconnect
from p0_longrun_pq import Connection
from p0_longrun_process import process_start
from test_k_p0_longrun_reconnect import DisconnectingLibpq
from p0_longrun_testing import FakeServer, error
from test_p0_longrun_judge import SPEC, build_run, clean_pieces


class FirstError(unittest.TestCase):
    def test_update_flushed_before_rollback_returns_or_raises(self):
        for raises in (False, True):
            with self.subTest(raises=raises), tempfile.TemporaryDirectory() as tmp:
                directory = Path(tmp) / 'evidence'
                evidence = Evidence(directory, SPEC, [], Path(tmp))
                server = FakeServer()
                server.failing_rows[1] = error('XX049', 'first row 49', detail='original detail')
                stop = threading.Event()
                seen_at_rollback = []

                def connect(ep):
                    conn = server.connect(ep)
                    execute = conn.execute

                    def query(sql):
                        if sql == 'ROLLBACK':
                            seen_at_rollback.extend(json.loads(line) for line in
                                (directory / 'client-errors.jsonl').read_text().splitlines())
                            stop.set()
                            if raises:
                                raise OSError('rollback cleanup failed')
                            return error('XX002', 'rollback cleanup failed')
                        return execute(sql)

                    conn.execute = query
                    return conn

                worker = Worker(Endpoint(0, ''), 0, 1, 7, connect, 'load',
                                lambda event: evidence.client_events([event]),
                                stop, threading.Event())
                try:
                    worker.run()
                finally:
                    evidence.close()
                self.assertEqual([(e['stage'], e['sqlstate'], e['detail'])
                                  for e in seen_at_rollback], [('UPDATE', 'XX049', 'original detail')])
                rows = [json.loads(line) for line in
                        (directory / 'client-errors.jsonl').read_text().splitlines()]
                self.assertEqual([e['stage'] for e in rows[:-1]], ['UPDATE', 'ROLLBACK'])
                self.assertIn('rollback cleanup failed', rows[1]['message'])
                self.assertEqual(rows[-1], dict(record='EOF', client_errors=2))

    def test_connect_and_transaction_loss_before_first_signal_are_retained(self):
        for stage in ('CONNECT', 'BEGIN'):
            with self.subTest(stage=stage):
                entered, release, retained = (threading.Event() for _ in range(3))
                events = []

                def sink(batch):
                    events.extend(batch)
                    retained.set()

                def connect(ep):
                    conn = FakeServer().connect(ep)
                    original = conn.connect

                    def reply():
                        entered.set()
                        release.wait(2)
                        return 'natural disconnect before signal'

                    conn.connect = reply if stage == 'CONNECT' else original
                    conn.execute = lambda sql: error(None, reply(), lost=True)
                    return conn

                def crash(sent=None):
                    try:
                        self.assertTrue(entered.wait(2))
                    finally:
                        release.set()
                    retained.wait(0.5)
                    return dict(signal='SIGKILL', postmasters=[], processes=0)

                result = run_load([Endpoint(0, '')], 1, 0, 1, connect, 'load', sink,
                                  lambda s: None, crash=crash)
                self.assertTrue(events)
                self.assertEqual(events[0]['stage'], stage)
                self.assertEqual(events[0]['message'], 'natural disconnect before signal')
                self.assertEqual(result.summary['nodes'][0]['injected_disconnects'], 0)


class SignalEvidence(unittest.TestCase):
    def test_libpq_loss_before_signal_stays_unattributed_during_diagnostic_read(self):
        stop, events, signals = threading.Event(), [], {}

        class DelayedStatus(DisconnectingLibpq):
            def PQstatus(self, handle):
                if handle in self.bad:
                    signals[0, self.PQbackendPID(handle)] = dict(sent_ns=time.monotonic_ns(), backend_start=42)
                    stop.set()
                return super().PQstatus(handle)

        lib = DelayedStatus(stop, 1)
        worker = Worker(Endpoint(0, ''), 0, 1, 7, lambda ep: Connection(lib, ep.conninfo, True),
                        'load', events.append, stop, threading.Event())
        with patch('p0_longrun_pq.process_start', return_value=42):
            worker.run()
        self.assertEqual(events[0]['backend_start'], 42)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]['stage'], 'COMMIT')
        self.assertLessEqual(events[0]['observed_ns'], signals[0, events[0]['backend_pid']]['sent_ns'])
        self.assertFalse(signalled_disconnect(events[0], signals))

    def test_live_counter_matches_generation_when_eof_arrives_after_signal(self):
        for victim, count in [(300, 1), (301, 0), (None, 0)]:
            with self.subTest(victim=victim):
                waiting, deliver = threading.Event(), threading.Event()
                events = []
                server = FakeServer()
                server.table[1] = 0

                def connect(endpoint):
                    conn = server.connect(endpoint)
                    conn.backend_start = 300
                    execute = conn.execute

                    def query(sql):
                        if sql == 'COMMIT':
                            waiting.set()
                            if not deliver.wait(2):
                                raise RuntimeError('missing fixture signal')
                            return error(None, 'server closed the connection unexpectedly', lost=True)
                        return execute(sql)

                    conn.execute = query
                    return conn

                def crash(sent):
                    try:
                        self.assertTrue(waiting.wait(2))
                        sent(0, 5000, True, 1)
                        sent(0, 4000, False, victim)
                    finally:
                        deliver.set()
                    return dict(signal='SIGKILL', postmasters=[5000])

                result = run_load([Endpoint(0, '')], 1, 0, 1, connect, 'load', events.extend,
                                  lambda sample: None, crash=crash)
                self.assertEqual([(event['stage'], event['backend_pid'], event['backend_start'])
                                  for event in events], [('COMMIT', 4000, 300)])
                self.assertEqual(result.summary['nodes'][0]['injected_disconnects'], count)

    def test_linux_birth_comes_from_proc_stat_field_22(self):
        fields = [b'S', b'500'] + [b'0'] * 17 + [b'12345', b'6789']
        stat = b'601 (post) gres) ' + b' '.join(fields)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'stat'
            with patch('p0_longrun_process.sys.platform', 'linux'), \
                    patch('p0_longrun_process.Path', return_value=path) as lookup:
                self.assertIsNone(process_start(601))
                path.write_bytes(stat)
                self.assertEqual(process_start(601), 12345)
                lookup.assert_called_with('/proc/601/stat')
                path.write_bytes(stat.split(b'12345')[0])
                self.assertIsNone(process_start(601))

    def test_same_pid_reconnect_needs_a_fresh_reply_to_confirm_its_generation(self):
        native = DisconnectingLibpq(threading.Event(), 0)
        native.PQbackendPID = lambda handle: 601
        conn = Connection(native, '', track_generation=True)
        with patch('p0_longrun_pq.process_start', side_effect=[300, 301, 302, None]):
            for expected in (300, 301):
                self.assertIsNone(conn.connect())
                self.assertIsNone(conn.backend_start)
                self.assertTrue(conn.execute('BEGIN').ok)
                self.assertEqual(conn.backend_start, expected)
            # If PID 601 was replaced before the sample, the old socket can
            # yield EOF but cannot answer a command sent after the sample.
            self.assertIsNone(conn.connect())
            with patch.object(native, 'PQexec', return_value=None):
                self.assertFalse(conn.execute('BEGIN').ok)
            self.assertIsNone(conn.backend_start)
            self.assertIsNone(conn.connect())
            self.assertTrue(conn.execute('BEGIN').ok)
            self.assertIsNone(conn.backend_start)
            conn.close()
        self.assertEqual(native.connections, set())

    def test_native_provider_reports_only_successful_signals_on_their_member(self):
        # Isolate /proc and pidfd syscalls; the provider itself chooses and
        # validates its targets and dispatch order. No host process is signalled.
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            provider = object.__new__(CohortProvider)
            provider.bindir = root / 'bin'
            provider.bindir.mkdir()
            (provider.bindir / 'postgres').touch()
            provider.members = []
            trees, actions, closed = {}, [], []
            proc = root / 'proc'
            (proc / 'self').mkdir(parents=True)
            (proc / 'self/stat').touch()
            for node in range(4):
                master, child = 500 + node, 600 + node
                data = root / ('node%d' % node)
                data.mkdir()
                provider.members.append(dict(id=node, data_dir=str(data)))
                (data / 'postmaster.pid').write_text(str(master))
                trees[master] = {master: (1, 9000 + master), child: (master, 9000 + child)}
                for pid, (parent, birth) in trees[master].items():
                    entry = proc / str(pid)
                    entry.mkdir()
                    fields = ['S', str(parent)] + ['0'] * 17 + [str(birth)]
                    (entry / 'stat').write_text('%d (postgres) %s' % (pid, ' '.join(fields)))
                (proc / str(master) / 'exe').symlink_to(provider.bindir / 'postgres')
                (proc / str(master) / 'cmdline').write_bytes(b'postgres\0-D\0' + os.fsencode(data) + b'\0')

            def local_path(value):
                path = Path(value)
                return root / path.relative_to('/') if path.parts[:2] == ('/', 'proc') else path

            def kill(fd, sig):
                pid = fd - 1000
                actions.append(('send', pid, sig))
                (proc / str(pid)).rename(proc / ('gone-%d' % pid))
                if pid == 602:
                    raise ProcessLookupError()

            def sent(node, pid, master, birth):
                actions.append(('receipt', pid, node, master, birth))

            with patch('p0_longrun_cluster.Path', local_path), \
                    patch('cohort_probe.process_tree', trees.__getitem__), \
                    patch('p0_longrun_cluster.os.pidfd_open', lambda pid: 1000 + pid, create=True), \
                    patch('p0_longrun_cluster.signal.pidfd_send_signal', kill, create=True), \
                    patch('p0_longrun_cluster.os.close', closed.append):
                report = provider.crash(sent)
            expected = []
            for pid in [500, 501, 502, 503, 600, 601, 602, 603]:
                expected.append(('send', pid, signal.SIGKILL))
                if pid != 602:
                    expected.append(('receipt', pid, pid % 100, pid < 600, 9000 + pid))
            self.assertEqual(actions, expected)
            self.assertEqual(report['postmasters'], [500, 501, 502, 503])
            self.assertEqual(len(closed), 8)

    def test_incomplete_or_conflicting_signal_roster_fails_without_client_errors(self):
        for damage in ('missing', 'duplicate', 'wrong_member', 'invalid_time', 'failed_send'):
            with self.subTest(damage=damage), tempfile.TemporaryDirectory() as tmp:
                run = build_run(Path(tmp), clean_pieces(), [], spec=dict(SPEC, crash=True))
                path = run / 'cycle1/evidence/load.json'
                summary = json.loads(path.read_text())
                crash = summary['crash']
                if damage == 'missing':
                    del crash['targets']
                elif damage == 'duplicate':
                    crash['targets'].append(crash['targets'][0])
                elif damage == 'wrong_member':
                    crash['targets'][0]['node'] = 1
                elif damage == 'invalid_time':
                    crash['targets'][0]['sent_ns'] = False
                else:
                    crash['targets'].pop()
                path.write_text(json.dumps(summary))
                verdict = judge(run)
                self.assertEqual(verdict['verdict'], 'FAIL')
                self.assertFalse(verdict['zero_errors'])

    def test_offline_pid_reuse_and_missing_generation_count_as_ordinary_errors(self):
        for connected, victim, expected in [(301, 301, 'PASS'), (300, 301, 'FAIL'),
                                           (None, 301, 'FAIL'), (301, None, 'FAIL'),
                                           (None, None, 'FAIL'), (True, 1, 'FAIL'),
                                           (1, True, 'FAIL'), (0, 0, 'FAIL')]:
            with self.subTest(connected=connected, victim=victim), tempfile.TemporaryDirectory() as tmp:
                event = dict(source='client', phase='load', stage='COMMIT', node=1, connection=0,
                             connection_lost=True, backend_pid=601, connected_ns=10, observed_ns=30,
                             severity='CONNECTION', sqlstate=None, message='server closed the connection unexpectedly')
                target = dict(node=1, pid=601, sent_ns=20)
                if connected is not None:
                    event['backend_start'] = connected
                if victim is not None:
                    target['backend_start'] = victim
                run = build_run(Path(tmp), clean_pieces(), [event], spec=dict(SPEC, crash=True))
                path = run / 'cycle1/evidence/load.json'
                summary = json.loads(path.read_text())
                summary['crash']['targets'].append(target)
                summary['nodes'][1]['injected_disconnects'] = int(expected == 'PASS')
                path.write_text(json.dumps(summary))
                verdict = judge(run)
                self.assertEqual(verdict['cycles'][0]['client_records'], 1)
                self.assertEqual(verdict['totals']['failing_client_records'], int(expected == 'FAIL'))
                self.assertEqual(verdict['verdict'], expected)
                self.assertEqual(verdict['zero_errors'], expected == 'PASS')

    def test_offline_attribution_requires_exact_target_and_time(self):
        original = dict(source='client', phase='load', stage='COMMIT', node=1, connection=0,
                        connection_lost=True, backend_pid=601, backend_start=301, connected_ns=10, observed_ns=21,
                        severity='CONNECTION', sqlstate=None, message='server closed the connection unexpectedly',
                        detail=None, hint=None, location=None)
        for change, expected in [({}, 'PASS'), ({'observed_ns': 19}, 'FAIL'),
                                 ({'observed_ns': 20}, 'FAIL'), ({'connected_ns': 22}, 'FAIL'),
                                 ({'node': 2}, 'FAIL'), ({'backend_pid': 501}, 'FAIL'),
                                 ({'stage': 'CONNECT', 'backend_pid': None}, 'FAIL'),
                                 ({'severity': 'ERROR', 'sqlstate': 'XX049'}, 'FAIL'),
                                 ({'message': 'out of memory'}, 'FAIL'),
                                 ({'message': original['message'] + '\nunknown error'}, 'FAIL')]:
            with self.subTest(change=change), tempfile.TemporaryDirectory() as tmp:
                event = dict(original, **change)
                run = build_run(Path(tmp), clean_pieces(), [event], spec=dict(SPEC, crash=True))
                path = run / 'cycle1/evidence/load.json'
                summary = json.loads(path.read_text())
                summary['crash'] = dict(signal='SIGKILL', postmasters=list(range(500, 504)),
                    targets=[dict(node=n, pid=500+n, sent_ns=15) for n in range(4)]
                    + [dict(node=1, pid=601, backend_start=301, sent_ns=20)])
                summary['nodes'][1]['injected_disconnects'] = int(expected == 'PASS')
                path.write_text(json.dumps(summary))
                verdict = judge(run)
                self.assertEqual(verdict['totals']['failing_client_records'], int(expected == 'FAIL'))
                self.assertEqual(verdict['verdict'], expected)
                self.assertEqual(verdict['cycles'][0]['client_records'], 1)
                self.assertEqual(verdict['zero_errors'], expected == 'PASS')

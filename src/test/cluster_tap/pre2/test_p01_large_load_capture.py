"""Run the workload controller with real owned children; no database workload.

Only external SQL/pgbench responses and the workload clock are controlled.
The failure caller, pipe framing, collector, graph and cleanup are unchanged.
"""
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import shlex
import shutil
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import p01_large_load_capture as load


CHILD = r'''
import json
import os
from pathlib import Path
import signal
import sys
import time

root = Path(__file__).parent
plan = json.loads((root / 'plan.json').read_text())
is_reader = Path(sys.argv[0]).name == 'psql'
is_invariant = is_reader and '-c' in sys.argv
node = int(sys.argv[sys.argv.index('-d') + 1].split('=')[1]) if is_reader else int(sys.argv[-1].split('=')[1])
kind = 'invariant' if is_invariant else ('reader' if is_reader else 'worker')
(root / ('%s-%d.pid' % (kind, node))).write_text(str(os.getpid()))
def stopped(signum, frame):
    (root / ('%s-%d.stopped' % (kind, node))).write_text(str(signum))
    sys.exit(0)
signal.signal(signal.SIGTERM, stopped)
if is_invariant:
    (root / ('invariant-pgoptions-%d.txt' % node)).write_text(os.environ.get('PGOPTIONS', ''))
    sql = sys.argv[sys.argv.index('-c') + 1]
    if 'lab.stop_load' not in sql or 'state_digest' not in sql:
        print('ERROR: unexpected invariant SQL', file=sys.stderr, flush=True)
        sys.exit(2)
    scenario = plan['scenario']
    if scenario == 'invariant_query_error' and node == 2:
        print('ERROR: relation scan refused', file=sys.stderr, flush=True)
        sys.exit(1)
    metrics = dict(
        row_count=131072,
        distinct_id_count=131072,
        min_id=1,
        max_id=131072,
        id_sum=8590000128,
        v_sum=28,
        min_v=0,
        negative_v_count=0,
        state_digest='digest-ok',
    )
    if scenario == 'invariant_row_count' and node == 1:
        metrics['row_count'] = 131071
    elif scenario == 'invariant_dup_cancel' and node == 0:
        metrics['distinct_id_count'] = 131071
        metrics['id_sum'] = 8590000129
    elif scenario == 'invariant_v_sum' and node == 0:
        metrics['v_sum'] = 27
    elif scenario == 'invariant_negative_v' and node == 2:
        metrics['min_v'] = -1
        metrics['negative_v_count'] = 1
    elif scenario == 'invariant_digest_mismatch' and node == 3:
        metrics['state_digest'] = 'digest-stale-n3'
    print(json.dumps(metrics), flush=True)
    sys.exit(0)
elif is_reader:
    local_reads = 0
    with (root / ('queries-%d.jsonl' % node)).open('w') as log:
        for line in sys.stdin:
            sql = line.strip()
            if sql.startswith('\\echo '):
                print(sql[6:], flush=True)
                continue
            log.write(json.dumps(sql) + '\n')
            log.flush()
            if sql == 'SELECT test_pgrac_wait_graph_prepare();':
                if plan['scenario'] == 'prepare_error' and node == 0:
                    deadline = time.monotonic() + 5
                    while len(list(root.glob('queries-*.jsonl'))) != 4:
                        if time.monotonic() >= deadline:
                            sys.exit(2)
                        time.sleep(.005)
                print('f' if plan['scenario'] == 'prepare_error' else 't', flush=True)
            elif sql == 'EXECUTE pgrac_wg_local;':
                local_reads += 1
                if local_reads == 2:
                    # The first failure cut must precede owned-worker cleanup.
                    observed = dict(workers_alive=[], workers_stopped=[])
                    for n in range(4):
                        try:
                            os.kill(int((root / ('worker-%d.pid' % n)).read_text()), 0)
                            observed['workers_alive'].append(n)
                        except (OSError, ValueError):
                            pass
                        if (root / ('worker-%d.stopped' % n)).exists():
                            observed['workers_stopped'].append(n)
                    (root / ('at-capture-%d.json' % node)).write_text(json.dumps(observed))
                    if plan['scenario'] == 'query_error' and node == 1:
                        print('ERROR: diagnostic query refused', file=sys.stderr, flush=True)
                        sys.exit(1)
                snapshot = dict(version=2, node=node, epoch_begin=7, epoch_end=7,
                    atomic_graph=False, observed_at=100, owners=[], procs=[], rejected_slots=[],
                    stats=dict(available=True, scanned=16, busy=0, changed=0, dead=0,
                               owners=0, omitted_locks=int(plan['scenario'] == 'capped' and node == 0)),
                    ko=dict(status=0, omitted=0, rows=[]))
                print(json.dumps(snapshot), flush=True)
            elif sql.startswith('EXECUTE pgrac_wg_enqueue('):
                print(json.dumps(dict(kind='enqueue', node=node, status=1)), flush=True)
            elif sql.startswith('EXECUTE pgrac_wg_block('):
                print(json.dumps(dict(kind='pcm', node=node, status=2, omitted_blocks=0, blocks=[])), flush=True)
            elif not sql.startswith('PREPARE '):
                sys.exit(2)
else:
    script_path = Path(sys.argv[sys.argv.index('-f') + 1])
    if 'RETURNING v AS updated_v \\gset' not in script_path.read_text():
        print('pgbench: error: missing single-row RETURNING gset guard', file=sys.stderr, flush=True)
        sys.exit(99)
    emitted = set()
    while not (root / 'finish').exists() or (plan['scenario'] in ('client_error', 'early') and node != 0):
        if plan['scenario'] == 'live_update_zero' and node == 2 and 'z' not in emitted and (root / 'trigger_stderr').exists():
            print('pgbench: error: client 1 script 0 command 2 query 0: expected one row, got 0',
                  file=sys.stderr, flush=True)
            (root / 'stderr_emitted').touch()
            emitted.add('z')
        elif plan['scenario'] == 'live_update_two' and node == 1 and 't' not in emitted and (root / 'trigger_stderr').exists():
            print('pgbench: error: client 0 script 0 command 2 query 0: expected one row, got 2',
                  file=sys.stderr, flush=True)
            (root / 'stderr_emitted').touch()
            emitted.add('t')
        elif plan['scenario'] == 'split_rowcount_stderr' and node == 2:
            if 's1' not in emitted and (root / 'trigger_split_1').exists():
                sys.stderr.write('pgb')
                sys.stderr.flush()
                (root / 'split_1_emitted').touch()
                emitted.add('s1')
            if 's2' not in emitted and (root / 'trigger_split_2').exists():
                sys.stderr.write('ench: error: client 0 script 0 command 2 query 0: expected one row, got 0\n')
                sys.stderr.flush()
                (root / 'split_2_emitted').touch()
                emitted.add('s2')
        time.sleep(.005)
    rc = 3 if plan['scenario'] == 'all_client_error' or (plan['scenario'] == 'client_error' and node == 0) else 0
    print('number of clients: 4\nnumber of threads: 4\nmaximum number of tries: 1\n'
          'duration: 180\nnumber of failed transactions: 0\n'
          'number of transactions actually processed: ' + ('0' if plan['scenario'] == 'empty' else '7'), flush=True)
    if plan['scenario'] == 'late_log_error':
        print('pgbench: error: original client refusal', file=sys.stderr, flush=True)
    sys.exit(rc)
'''


class WorkloadClock:
    """Advance only the controller; diagnostic pipes retain real time limits."""
    def __init__(self, root, scenario):
        self.root, self.scenario = root, scenario
        self.now, self.sleeps = 100.0, 0
        self.workers = []

    def time(self):
        return time.time()

    def monotonic(self):
        return self.now

    def sleep(self, duration):
        if duration != .25:
            raise AssertionError('workload polling interval changed')
        deadline = time.monotonic() + 5
        while len(list(self.root.glob('worker-*.pid'))) != 4:
            if time.monotonic() >= deadline:
                raise AssertionError('owned workers did not start')
            time.sleep(.005)
        self.sleeps += 1
        if self.scenario == 'split_fatal' and self.sleeps <= 2:
            with (self.root / 'server-2.log').open('a') as log:
                log.write('FA' if self.sleeps == 1 else 'TAL: catalog read refused\n')
            self.now += .25
            return
        if self.scenario in ('live_update_zero', 'live_update_two'):
            (self.root / 'trigger_stderr').touch()
            while not (self.root / 'stderr_emitted').exists():
                if time.monotonic() >= deadline:
                    raise AssertionError('worker did not emit stderr rowcount failure')
                time.sleep(.005)
            self.now += .25
            return
        if self.scenario == 'split_rowcount_stderr':
            step = 1 if self.sleeps == 1 else 2
            (self.root / ('trigger_split_%d' % step)).touch()
            while not (self.root / ('split_%d_emitted' % step)).exists():
                if time.monotonic() >= deadline:
                    raise AssertionError('worker did not emit split stderr chunk %d' % step)
                time.sleep(.005)
            self.now += .25
            return
        full_duration = (self.scenario in ('success', 'empty', 'late_log_error', 'split_fatal')
                         or self.scenario.startswith('invariant_'))
        if full_duration or self.scenario in ('client_error', 'early', 'all_client_error', 'all_early'):
            (self.root / 'finish').touch()
            self.now += 180 if full_duration else .25
            targets = self.workers[:1] if self.scenario in ('client_error', 'early') else self.workers
            while any(process.poll() is None for process in targets):
                if time.monotonic() >= deadline:
                    raise AssertionError('owned worker did not reach its exit event')
                time.sleep(.005)
        elif self.scenario == 'watchdog':
            self.now += 241
        elif self.scenario == 'cancel':
            raise KeyboardInterrupt('caller cancelled')
        elif self.scenario == 'split_panic':
            with (self.root / 'server-2.log').open('a') as log:
                log.write('PAN' if self.sleeps == 1 else 'IC: original block refusal\n')
            self.now += .25
        else:
            if self.scenario == 'write_error':
                (self.root / 'output/wait-graph/capture.json').mkdir()
            with (self.root / 'server-2.log').open('a') as log:
                log.write('ERROR: original block refusal\n')
            self.now += .25


class FirstErrorTests(unittest.TestCase):
    def exercise(self, scenario, initial_log=''):
        with tempfile.TemporaryDirectory(prefix='p130-first-error-') as directory:
            root = Path(directory)
            (root / 'plan.json').write_text(json.dumps(dict(scenario=scenario)))
            for name in ('psql', 'pgbench'):
                path = root / name
                path.write_text('#!' + sys.executable + '\n' + CHILD)
                path.chmod(0o700)
            config = []
            for n in range(4):
                log = root / ('server-%d.log' % n)
                log.write_text(initial_log if n == 0 else '')
                config.append(dict(node=n, connstr='node=%d' % n, logfile=str(log)))
            (root / 'config.json').write_text(json.dumps(config))
            # Resolve only the two external commands. Both Popen implementations
            # and all eight child process lifetimes remain real.
            clock = WorkloadClock(root, scenario)
            popen = load.subprocess.Popen
            sub_run = load.subprocess.run
            invariant_calls = []
            def spawn(command, **kwargs):
                process = popen(command, **kwargs)
                if command[0] == str(root / 'pgbench'):
                    clock.workers.append(process)
                return process
            def run_child(command, **kwargs):
                if command and command[0] == str(root / 'psql') and '-c' in command:
                    env = kwargs.get('env') or {}
                    invariant_calls.append(dict(
                        command=list(command),
                        timeout=kwargs.get('timeout'),
                        pgoptions=env.get('PGOPTIONS', ''),
                    ))
                return sub_run(command, **kwargs)
            with patch.object(load.shutil, 'which', side_effect=lambda name: str(root / name)), \
                    patch.object(load.subprocess, 'Popen', side_effect=spawn), \
                    patch.object(load.subprocess, 'run', side_effect=run_child), \
                    patch.object(load, 'time', clock), redirect_stdout(io.StringIO()):
                rc = load.run(root / 'config.json', root / 'output')
            self.last_invariant_calls = invariant_calls
            self.last_invariant_child_pgoptions = [
                path.read_text() for path in sorted(root.glob('invariant-pgoptions-*.txt'))
            ]
            result = json.loads((root / 'output/result.json').read_text())
            for pidfile in root.glob('*.pid'):
                with self.assertRaises(ProcessLookupError, msg=pidfile.name):
                    os.kill(int(pidfile.read_text()), 0)
            queries = [[json.loads(line) for line in path.read_text().splitlines()]
                       for path in sorted(root.glob('queries-*.jsonl'))]
            at_capture = [json.loads(path.read_text()) for path in sorted(root.glob('at-capture-*.json'))]
            evidence = root / 'output/wait-graph/wait-for-graph.json'
            graph = json.loads(evidence.read_text()) if evidence.is_file() else None
            retained = os.environ.get('E_P130_FIRST_ERROR_OUTPUT')
            if retained:
                shutil.copytree(root / 'output', Path(retained) / self._testMethodName)
            self.assertEqual(rc, 0 if result['status'] == 'PASS' else 1)
            return result, queries, at_capture, graph

    def failed_capture(self, scenario, error):
        result, queries, cuts, graph = self.exercise(scenario)
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn(error, result['error'])
        self.assertIn('wait_graph', result, 'first failure must retain its diagnostic attempt')
        self.assertEqual(result['wait_graph']['status'], 'FAIL')
        self.assertEqual(result['wait_graph']['reason'], 'original_workload_failed')
        self.assertEqual(len(cuts), 4)
        for cut in cuts:
            self.assertEqual(cut['workers_stopped'], [])
        for sql in queries:
            self.assertEqual(sql.count('EXECUTE pgrac_wg_local;'), 3)
        return result, cuts, graph

    def test_server_error_captures_before_cleaning_four_live_workers(self):
        result, cuts, graph = self.failed_capture('server_error', 'ERROR: original block refusal')
        self.assertTrue(graph['complete'])
        self.assertIsNone(result['wait_graph']['capture_error'])
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])
        self.assertTrue(all(w['forced_client_cleanup'] and w['elapsed_seconds'] < 240
                            for w in result['workers']))

    def test_split_panic_is_captured_before_watchdog(self):
        result, _, _ = self.failed_capture('split_panic', 'PANIC: original block refusal')
        self.assertTrue(all(w['elapsed_seconds'] < 240 for w in result['workers']))

    def test_split_server_fatal_captures_live_workers_even_if_clients_can_succeed(self):
        result, cuts, _ = self.failed_capture('split_fatal', 'FATAL: catalog read refused')
        self.assertIn('node 2', result['error'])
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])

    def test_nonzero_client_keeps_failure_and_collects_once(self):
        self.failed_capture('client_error', 'workload client exited nonzero')

    def test_early_client_keeps_failure_and_collects_once(self):
        self.failed_capture('early', 'workload client exited early')

    def test_all_nonzero_clients_still_collect_before_diagnostic_cleanup(self):
        self.failed_capture('all_client_error', 'workload client exited nonzero')

    def test_all_early_clients_still_collect_before_diagnostic_cleanup(self):
        self.failed_capture('all_early', 'workload client exited early')

    def test_completed_client_error_still_collects_before_diagnostic_cleanup(self):
        self.failed_capture('late_log_error', 'client error or abort')

    def test_caller_cancel_keeps_failure_and_collects_before_cleanup(self):
        result, cuts, _ = self.failed_capture('cancel', 'caller cancelled')
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])
        self.assertIn('KeyboardInterrupt', result['error'])

    def test_observation_cap_is_incomplete_and_never_changes_failure(self):
        _, _, graph = self.failed_capture('capped', 'ERROR: original block refusal')
        self.assertFalse(graph['complete'])
        self.assertIn('omitted_locks', [row['reason'] for row in graph['unknown']])

    def test_partial_diagnostic_error_cannot_replace_original_error(self):
        result, queries, cuts, graph = self.exercise('query_error')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('ERROR: original block refusal', result['error'])
        self.assertIsNotNone(graph, 'partial diagnostic cuts must remain on disk')
        self.assertFalse(graph['complete'])
        self.assertEqual(len(cuts), 4)
        self.assertEqual(queries[1].count('EXECUTE pgrac_wg_local;'), 2)
        self.assertEqual(result['wait_graph']['status'], 'FAIL')

    def test_capture_write_error_cannot_replace_original_error(self):
        result, _, _, graph = self.exercise('write_error')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('ERROR: original block refusal', result['error'])
        self.assertIn('wait_graph', result)
        self.assertIn('IsADirectoryError', result['wait_graph']['capture_error'])
        self.assertIsNone(graph)

    def test_preexisting_error_does_not_open_diagnostic_or_workload(self):
        result, queries, cuts, graph = self.exercise('success', 'ERROR: existing failure\n')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('existing failure', result['error'])
        self.assertEqual(result['workers'], [])
        self.assertEqual(queries, [])
        self.assertEqual(cuts, [])
        self.assertIsNone(graph)
        self.assertIn('wait_graph', result)
        self.assertEqual(result['wait_graph']['capture_error'], 'diagnostic_session_not_ready')

    def test_preexisting_server_fatal_prevents_worker_and_observer_start(self):
        result, queries, cuts, graph = self.exercise('success', 'FATAL: startup refusal\n')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('FATAL: startup refusal', result['error'])
        self.assertIn('node 0', result['error'])
        self.assertEqual(result['workers'], [])
        self.assertEqual(queries, [])
        self.assertEqual(cuts, [])
        self.assertIsNone(graph)
        self.assertEqual(result['wait_graph']['capture_error'], 'diagnostic_session_not_ready')

    def test_prepare_refusal_is_explicitly_unavailable_and_reaps_readers(self):
        result, queries, cuts, graph = self.exercise('prepare_error')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('prepare unavailable', result['error'])
        self.assertEqual(len(queries), 4)
        self.assertEqual(result['workers'], [])
        self.assertEqual(cuts, [])
        self.assertIsNone(graph)
        self.assertIn('wait_graph', result)
        self.assertEqual(result['wait_graph']['capture_error'], 'diagnostic_session_not_ready')

    def test_watchdog_keeps_its_reason_without_second_capture(self):
        result, queries, cuts, graph = self.exercise('watchdog')
        self.assertEqual(result['status'], 'FAIL')
        self.assertIn('watchdog expired', result['error'])
        self.assertEqual(result['wait_graph']['reason'], 'original_watchdog_expired')
        self.assertEqual(len(cuts), 4)
        self.assertTrue(graph['complete'])
        for sql in queries:
            self.assertEqual(sql.count('EXECUTE pgrac_wg_local;'), 3)

    @staticmethod
    def _parse_pgoptions(raw):
        tokens = shlex.split(raw)
        if len(tokens) % 2 != 0:
            raise AssertionError('malformed PGOPTIONS tokens: %r' % (tokens,))
        options = {}
        for index in range(0, len(tokens), 2):
            if tokens[index] != '-c' or '=' not in tokens[index + 1]:
                raise AssertionError('unexpected PGOPTIONS pair: %r' % (tokens[index:index + 2],))
            key, value = tokens[index + 1].split('=', 1)
            if key in options:
                raise AssertionError('duplicate PGOPTIONS key: %r' % (key,))
            options[key] = value
        return options

    def test_original_workload_and_success_judge_are_preserved(self):
        result, queries, cuts, graph = self.exercise('success')
        self.assertEqual(result['status'], 'PASS')
        self.assertEqual(result['commits'], 28)
        self.assertEqual(result['clients_total'], 16)
        self.assertEqual(result['rowcount_check'], 'pgbench_returning_gset_exact_one')
        self.assertEqual(result['post_load_invariants']['status'], 'PASS')
        self.assertEqual(result['post_load_invariants']['expected_rows'], 131072)
        self.assertEqual(result['post_load_invariants']['expected_commits'], 28)
        self.assertEqual(result['post_load_invariants']['state_digest'], 'digest-ok')
        self.assertEqual(result['post_load_invariants']['violations'], [])
        expected_pgoptions = {
            'statement_timeout': '300000',
            'lock_timeout': '10000',
            'enable_indexscan': 'off',
            'enable_indexonlyscan': 'off',
            'enable_bitmapscan': 'off',
        }
        self.assertEqual(len(self.last_invariant_calls), 4)
        self.assertEqual(len(self.last_invariant_child_pgoptions), 4)
        for call, child_pgoptions in zip(self.last_invariant_calls, self.last_invariant_child_pgoptions):
            self.assertEqual(child_pgoptions, call['pgoptions'])
            parsed = self._parse_pgoptions(child_pgoptions)
            self.assertEqual(parsed, expected_pgoptions)
            self.assertEqual(call['timeout'], 330)
            self.assertGreater(call['timeout'], int(parsed['statement_timeout']) / 1000.0)
        self.assertNotIn('wait_graph', result)
        self.assertEqual(cuts, [])
        self.assertIsNone(graph)
        for worker in result['workers']:
            self.assertNotIn('forced_client_cleanup', worker)
            command = worker['command']
            for option, value in (('-c', '4'), ('-j', '4'), ('-T', '180'), ('-M', 'simple')):
                self.assertEqual(command[command.index(option) + 1], value)
            self.assertIn('--max-tries=1', command)
        for sql in queries:
            self.assertEqual(sql.count('EXECUTE pgrac_wg_local;'), 1)

    def test_zero_commits_still_fails_original_judge(self):
        self.failed_capture('empty', 'no successful transaction')

    def test_update_script_enforces_exact_single_row_gset(self):
        lines = load.UPDATE_SCRIPT.splitlines()
        self.assertIn(
            'UPDATE lab.stop_load SET v=v+1 WHERE id=:id RETURNING v AS updated_v \\gset',
            lines)
        self.assertFalse(any('; \\gset' in line or ';\\gset' in line for line in lines))
        base = (
            'number of clients: 4\nnumber of threads: 4\nmaximum number of tries: 1\n'
            'duration: 180\nnumber of failed transactions: 0\n'
            'number of transactions actually processed: 7\n'
        )
        self.assertEqual(load.validate_worker(base, 0, 180, node=0), 7)
        with self.assertRaisesRegex(ValueError, 'affected 0 rows \\(expected 1\\) on node 2'):
            load.validate_worker(
                base + 'pgbench: error: client 0 script 0 command 2 query 0: expected one row, got 0\n',
                0, 180, node=2)
        with self.assertRaisesRegex(ValueError, 'affected 2 rows \\(expected 1\\) on node 1'):
            load.validate_worker(
                base + 'pgbench: error: client 0 script 0 command 2 query 0: expected one row, got 2\n',
                0, 180, node=1)
        failed_tx = base.replace('number of failed transactions: 0', 'number of failed transactions: 1')
        with self.assertRaisesRegex(ValueError, 'wrong number of failed transactions'):
            load.validate_worker(failed_tx, 0, 180, node=3)

    def test_live_update_zero_captures_before_cleaning_live_workers(self):
        result, cuts, graph = self.failed_capture(
            'live_update_zero', 'single-row UPDATE affected 0 rows (expected 1) on node 2')
        self.assertTrue(graph['complete'])
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])
        self.assertTrue(all(w['forced_client_cleanup'] for w in result['workers']))

    def test_live_update_two_captures_before_cleaning_live_workers(self):
        result, cuts, graph = self.failed_capture(
            'live_update_two', 'single-row UPDATE affected 2 rows (expected 1) on node 1')
        self.assertTrue(graph['complete'])
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])
        self.assertTrue(all(w['forced_client_cleanup'] for w in result['workers']))

    def test_split_rowcount_error_in_worker_stderr_is_caught_live(self):
        result, cuts, graph = self.failed_capture(
            'split_rowcount_stderr', 'single-row UPDATE affected 0 rows (expected 1) on node 2')
        self.assertTrue(graph['complete'])
        for cut in cuts:
            self.assertEqual(cut['workers_alive'], [0, 1, 2, 3])
        self.assertTrue(all(w['forced_client_cleanup'] for w in result['workers']))

    def test_post_load_invariant_rejects_row_count_mismatch(self):
        result, _, _ = self.failed_capture(
            'invariant_row_count', 'node 1: row_count=131071 != 131072')
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')
        self.assertEqual(len(result['post_load_invariants']['nodes']), 4)

    def test_post_load_invariant_rejects_duplicate_and_missing_id_cancellation(self):
        result, _, _ = self.failed_capture(
            'invariant_dup_cancel', 'node 0: distinct_id_count=131071 != 131072')
        self.assertIn('node 0: id_sum=8590000129 != 8590000128', result['error'])
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')

    def test_post_load_invariant_rejects_v_sum_mismatch(self):
        result, _, _ = self.failed_capture(
            'invariant_v_sum', 'node 0: v_sum=27 != 28')
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')

    def test_post_load_invariant_rejects_negative_v(self):
        result, _, _ = self.failed_capture(
            'invariant_negative_v', 'node 2: negative_v_count=1 != 0')
        self.assertIn('node 2: min_v=-1 < 0', result['error'])
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')

    def test_post_load_invariant_rejects_cross_node_digest_divergence(self):
        result, _, _ = self.failed_capture(
            'invariant_digest_mismatch', 'cross-node state_digest mismatch')
        self.assertIn('n3=digest-stale-n3', result['error'])
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')

    def test_post_load_invariant_query_failure_is_fail_closed(self):
        result, _, _ = self.failed_capture(
            'invariant_query_error', 'psql rc=1')
        self.assertEqual(result['post_load_invariants']['status'], 'FAIL')
        self.assertEqual(len(result['post_load_invariants']['nodes']), 4)


METHODS = (
    'test_server_error_captures_before_cleaning_four_live_workers',
    'test_split_panic_is_captured_before_watchdog',
    'test_split_server_fatal_captures_live_workers_even_if_clients_can_succeed',
    'test_nonzero_client_keeps_failure_and_collects_once',
    'test_early_client_keeps_failure_and_collects_once',
    'test_all_nonzero_clients_still_collect_before_diagnostic_cleanup',
    'test_all_early_clients_still_collect_before_diagnostic_cleanup',
    'test_completed_client_error_still_collects_before_diagnostic_cleanup',
    'test_caller_cancel_keeps_failure_and_collects_before_cleanup',
    'test_observation_cap_is_incomplete_and_never_changes_failure',
    'test_partial_diagnostic_error_cannot_replace_original_error',
    'test_capture_write_error_cannot_replace_original_error',
    'test_preexisting_error_does_not_open_diagnostic_or_workload',
    'test_preexisting_server_fatal_prevents_worker_and_observer_start',
    'test_prepare_refusal_is_explicitly_unavailable_and_reaps_readers',
    'test_watchdog_keeps_its_reason_without_second_capture',
    'test_original_workload_and_success_judge_are_preserved',
    'test_zero_commits_still_fails_original_judge',
    'test_update_script_enforces_exact_single_row_gset',
    'test_live_update_zero_captures_before_cleaning_live_workers',
    'test_live_update_two_captures_before_cleaning_live_workers',
    'test_split_rowcount_error_in_worker_stderr_is_caught_live',
    'test_post_load_invariant_rejects_row_count_mismatch',
    'test_post_load_invariant_rejects_duplicate_and_missing_id_cancellation',
    'test_post_load_invariant_rejects_v_sum_mismatch',
    'test_post_load_invariant_rejects_negative_v',
    'test_post_load_invariant_rejects_cross_node_digest_divergence',
    'test_post_load_invariant_query_failure_is_fail_closed',
)


def main():
    discovered = unittest.defaultTestLoader.getTestCaseNames(FirstErrorTests)
    if len(METHODS) != 28 or len(set(METHODS)) != 28 or set(discovered) != set(METHODS):
        print('Bail out! first-error method plan differs from discovery')
        return 1
    print('1..28', flush=True)
    failed = False
    for number, name in enumerate(METHODS, 1):
        result = unittest.TestResult()
        FirstErrorTests(name).run(result)
        ok = (result.testsRun == 1 and result.wasSuccessful() and not result.skipped
              and not result.expectedFailures and not result.unexpectedSuccesses)
        print('%s %d - %s' % ('ok' if ok else 'not ok', number, name), flush=True)
        for _, detail in result.failures + result.errors:
            for line in detail.splitlines():
                print('# ' + line)
        failed |= not ok
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())

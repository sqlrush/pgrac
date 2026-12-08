"""Capture four installed pgbench workers; no product or stop authority."""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from wait_graph_capture import CaptureSession, capture_failed_watchdog, capture_failed_workload


KEYSPACE = (1, 131072)
UPDATE_SCRIPT = (
    '\\set id random(1,131072)\n'
    'BEGIN;\n'
    'UPDATE lab.stop_load SET v=v+1 WHERE id=:id RETURNING v AS updated_v \\gset\n'
    'COMMIT;\n'
)
ROWCOUNT_ERROR_RE = re.compile(
    r'^.*expected one row,\s*got\s+(\d+).*$', re.M | re.I)
CLIENT_ERROR_RE = re.compile(
    r'^.*(?:pgbench:\s*(?:error|fatal):|\b(?:ERROR|FATAL|PANIC):).*$', re.M | re.I)
POST_LOAD_INVARIANT_QUERY = (
    "SELECT json_build_object("
    "'row_count', count(*), "
    "'distinct_id_count', count(DISTINCT id), "
    "'min_id', min(id), "
    "'max_id', max(id), "
    "'id_sum', coalesce(sum(id)::bigint, 0), "
    "'v_sum', coalesce(sum(v)::bigint, 0), "
    "'min_v', coalesce(min(v), -1), "
    "'negative_v_count', count(*) FILTER (WHERE v < 0), "
    "'state_digest', coalesce(sum(hashtextextended(id::text || ':' || v::text, 0)::numeric)::text, '0')"
    ")::text FROM lab.stop_load;"
)


def reject_server_errors(text, node):
    match = re.search(r'^.*\b(?:ERROR|FATAL|PANIC):.*$', text, re.M)
    if match:
        raise RuntimeError(f'server error: node {node}: {match.group(0)[:512]}')


def reject_client_errors(text, node=None):
    where = '' if node is None else f' on node {node}'
    rowcount_match = ROWCOUNT_ERROR_RE.search(text)
    if rowcount_match:
        got = int(rowcount_match.group(1))
        raise ValueError(
            f'client error or abort: single-row UPDATE affected {got} rows '
            f'(expected 1){where}: {rowcount_match.group(0)[:512]}')
    match = CLIENT_ERROR_RE.search(text)
    if match:
        raise ValueError(
            f'client error or abort{where}: {match.group(0)[:512]}')


def validate_worker(text, rc, elapsed, node=None):
    if rc != 0 or elapsed < 180:
        raise ValueError('failed or short workload')
    reject_client_errors(text, node=node)

    def field(label):
        values = re.findall(r'^' + re.escape(label) + r':\s*(\d+)(?:\s|$)', text, re.M)
        if len(values) != 1:
            raise ValueError('missing or duplicate ' + label)
        return int(values[0])

    for label, wanted in [('number of clients', 4), ('number of threads', 4),
                          ('maximum number of tries', 1), ('duration', 180),
                          ('number of failed transactions', 0)]:
        if field(label) != wanted:
            raise ValueError('wrong ' + label)
    count = field('number of transactions actually processed')
    if count <= 0:
        raise ValueError('no successful transaction')
    for label in ['number of transactions retried', 'total number of retries',
                  'number of transactions skipped']:
        if re.search(r'^' + re.escape(label) + ':', text, re.M) and field(label) != 0:
            raise ValueError('retried or skipped transactions')
    return count


def _is_exact_int(value):
    return type(value) is int


def validate_post_load_invariants(observations, expected_commits, keyspace=KEYSPACE):
    min_key, max_key = int(keyspace[0]), int(keyspace[1])
    expected_rows = max_key - min_key + 1
    expected_id_sum = expected_rows * (min_key + max_key) // 2
    violations = []
    if len(observations) != 4 or {obs.get('node') for obs in observations} != set(range(4)):
        violations.append('expected four distinct node invariant observations')
    digests = {}
    for obs in observations:
        node = obs.get('node')
        if obs.get('status') != 'OK':
            violations.append(f"node {node}: query status={obs.get('status')} error={obs.get('error')}")
            continue
        metrics = obs.get('metrics')
        if not isinstance(metrics, dict):
            violations.append(f'node {node}: missing invariant metrics object')
            continue
        checks = [
            ('row_count', expected_rows),
            ('distinct_id_count', expected_rows),
            ('min_id', min_key),
            ('max_id', max_key),
            ('id_sum', expected_id_sum),
            ('v_sum', expected_commits),
            ('negative_v_count', 0),
        ]
        for key, wanted in checks:
            actual = metrics.get(key)
            if not _is_exact_int(actual) or actual != wanted:
                violations.append(f'node {node}: {key}={actual!r} != {wanted}')
        min_v = metrics.get('min_v')
        if not _is_exact_int(min_v) or min_v < 0:
            violations.append(f'node {node}: min_v={min_v!r} < 0')
        digest = metrics.get('state_digest')
        if not isinstance(digest, str) or not digest:
            violations.append(f'node {node}: invalid state_digest={digest!r}')
        else:
            digests[node] = digest
    common_digest = None
    if len(digests) == 4:
        unique = set(digests.values())
        if len(unique) != 1:
            detail = ', '.join(f'n{n}={digests[n]}' for n in sorted(digests))
            violations.append(f'cross-node state_digest mismatch: {detail}')
        else:
            common_digest = next(iter(unique))
    return dict(
        status='PASS' if not violations else 'FAIL',
        expected_rows=expected_rows,
        expected_commits=expected_commits,
        expected_id_sum=expected_id_sum,
        state_digest=common_digest,
        nodes=observations,
        violations=violations,
    )


def verify_post_load_invariants(config, expected_commits, keyspace=KEYSPACE):
    psql_binary = shutil.which('psql')
    if psql_binary is None:
        raise ValueError('installed psql missing for post-load invariant check')
    env = dict(
        os.environ,
        PGAPPNAME='pgrac-invariant-check',
        PGCONNECT_TIMEOUT='5',
        LC_ALL='C',
        PGOPTIONS=(
            '-c statement_timeout=300000 '
            '-c lock_timeout=10000 '
            '-c enable_indexscan=off '
            '-c enable_indexonlyscan=off '
            '-c enable_bitmapscan=off'
        ),
    )
    observations = []
    for node in sorted(config, key=lambda n: n['node']):
        n = node['node']
        record = dict(node=n, started_unix=time.time())
        try:
            proc = subprocess.run(
                [psql_binary, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                 '-d', node['connstr'], '-c', POST_LOAD_INVARIANT_QUERY],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                timeout=330,
                env=env,
            )
            record['rc'] = proc.returncode
            if proc.returncode != 0:
                detail = (proc.stderr or proc.stdout).strip()[:512]
                record.update(status='ERROR', error=f'psql rc={proc.returncode}: {detail}')
            else:
                raw = proc.stdout.strip()
                record['raw'] = raw
                metrics = json.loads(raw)
                if not isinstance(metrics, dict):
                    record.update(status='INVALID_JSON', error='invariant response must be a JSON object')
                else:
                    record.update(status='OK', metrics=metrics)
        except Exception as exc:
            record.update(status='ERROR', error=repr(exc))
        record['finished_unix'] = time.time()
        observations.append(record)
    return validate_post_load_invariants(observations, expected_commits, keyspace=keyspace)


def run(config_path, output):
    config = json.loads(Path(config_path).read_text())
    if len(config) != 4 or {x['node'] for x in config} != set(range(4)):
        raise ValueError('exact four-node map required')
    if len({x['connstr'] for x in config}) != 4:
        raise ValueError('duplicate node connection')
    output = Path(output)
    output.mkdir(exist_ok=False)
    script = output / 'update.sql'
    script.write_text(UPDATE_SCRIPT)
    binary = shutil.which('pgbench')
    if binary is None:
        raise ValueError('installed pgbench missing')
    result = dict(started_unix=time.time(), status='RUNNING', workers=[],
                  keyspace=list(KEYSPACE), clients_total=16,
                  rowcount_check='pgbench_returning_gset_exact_one')
    processes, streams, starts = [], [], []
    server_logs = []
    worker_stderr_logs = []
    error = None
    diagnostic = None

    def save():
        path = output / 'result.json'
        tmp = output / 'result.json.tmp'
        tmp.write_text(json.dumps(result, indent=2) + '\n')
        tmp.replace(path)

    save()

    def check_server_logs():
        for entry in server_logs:
            text = entry['tail'] + entry['stream'].read()
            reject_server_errors(text, entry['node'])
            entry['tail'] = text[-16:]

    def check_worker_stderr():
        for entry in worker_stderr_logs:
            chunk = entry['stream'].read()
            if not chunk:
                continue
            text = entry['tail'] + chunk
            reject_client_errors(text, node=entry['node'])
            entry['tail'] = '' if text.endswith('\n') else text.rsplit('\n', 1)[-1][-512:]

    try:
        for node in config:
            server_logs.append(dict(node=node['node'],
                                    stream=Path(node['logfile']).open(errors='replace'), tail=''))
        check_server_logs()
        diagnostic = CaptureSession(config, output / 'wait-graph')
        for node in sorted(config, key=lambda n: n['node']):
            n = node['node']
            command = [binary, '-n', '-c', '4', '-j', '4', '-T', '180', '-M', 'simple',
                       '--max-tries=1', '--random-seed=' + str(4180 + n),
                       '-f', str(script), node['connstr']]
            out = (output / ('node%d.stdout' % n)).open('x')
            err_path = output / ('node%d.stderr' % n)
            err = err_path.open('x')
            streams.extend([out, err])
            worker_stderr_logs.append(dict(
                node=n, stream=err_path.open(errors='replace'), tail=''))
            started = time.monotonic()
            process = subprocess.Popen(command, stdout=out, stderr=err,
                                       env=dict(os.environ, LC_ALL='C'))
            starts.append(started)
            processes.append(process)
            result['workers'].append(dict(node=n, command=command, pid=process.pid,
                                          started_unix=time.time()))
            save()
        deadline = starts[0] + 240
        while True:
            check_server_logs()
            check_worker_stderr()
            if any(p.poll() not in (None, 0) for p in processes):
                raise RuntimeError('workload client exited nonzero')
            running = any(p.poll() is None for p in processes)
            if running and time.monotonic() >= deadline:
                result.update(status='FAIL', error='original watchdog expired')
                save()
                result['wait_graph'] = capture_failed_watchdog(diagnostic.capture)
                save()
                raise RuntimeError('workload watchdog expired; never a positive result')
            for index, process in enumerate(processes):
                if process.poll() is not None and 'elapsed_seconds' not in result['workers'][index]:
                    elapsed = time.monotonic() - starts[index]
                    result['workers'][index]['elapsed_seconds'] = elapsed
                    if elapsed < 180:
                        raise RuntimeError('workload client exited early')
            if not running:
                break
            time.sleep(.25)
        check_server_logs()
        check_worker_stderr()
        # Validate completed output while the prepared observers still exist.
        # A simultaneous exit or an ERROR in a completed client's output must
        # reach the same first-failure cut as an error observed during polling.
        if len(result['workers']) != 4:
            raise ValueError('missing worker')
        for index, worker in enumerate(result['workers']):
            worker['rc'] = processes[index].returncode
            worker.setdefault('elapsed_seconds', time.monotonic() - starts[index])
            n = worker['node']
            text = (output / ('node%d.stdout' % n)).read_text()
            text += '\n' + (output / ('node%d.stderr' % n)).read_text()
            worker['commits'] = validate_worker(text, worker['rc'], worker['elapsed_seconds'], node=n)
            if worker.get('forced_client_cleanup'):
                raise ValueError('client was forcibly cleaned up')
        total_commits = sum(x['commits'] for x in result['workers'])
        result['commits'] = total_commits
        save()
        invariants = verify_post_load_invariants(config, total_commits, keyspace=result['keyspace'])
        result['post_load_invariants'] = invariants
        save()
        if invariants['status'] != 'PASS':
            raise ValueError('post-load invariant violation: ' + '; '.join(invariants['violations']))
        check_server_logs()
    except BaseException as exc:
        error = repr(exc)
        # Freeze the original verdict before collecting and before terminating
        # any owned clients. The watchdog already took its one failure cut.
        result.update(status='FAIL', error=error)
        save()
        if 'wait_graph' not in result:
            if diagnostic is None:
                result['wait_graph'] = dict(status='FAIL', reason='original_workload_failed',
                                           capture_error='diagnostic_session_not_ready')
            else:
                result['wait_graph'] = capture_failed_workload(diagnostic.capture)
            save()
    finally:
        for index, process in enumerate(processes):
            worker = result['workers'][index]
            if process.poll() is None:
                worker['forced_client_cleanup'] = True
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            worker['rc'] = process.returncode
            worker.setdefault('elapsed_seconds', time.monotonic() - starts[index])
        if diagnostic is not None:
            try:
                diagnostic.close()
            except BaseException as exc:
                result['diagnostic_cleanup_error'] = repr(exc)
                if error is None:
                    error = repr(exc)
        for stream in streams:
            stream.close()
        for entry in worker_stderr_logs:
            entry['stream'].close()
        for entry in server_logs:
            entry['stream'].close()
        result.update(finished_unix=time.time(), error=error,
                      status='PASS' if error is None else 'FAIL')
        if error is None:
            result['commits'] = sum(x['commits'] for x in result['workers'])
        save()
    print(json.dumps(dict(status=result['status'], commits=result.get('commits'), error=error)), flush=True)
    return 0 if error is None else 1


if __name__ == '__main__':
    sys.exit(run(*sys.argv[1:]))

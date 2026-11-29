"""Host tests. The records are synthetic observations, never benchmark results."""
import asyncio
from collections import Counter
import json
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "scripts/perf"))
import pingpong_metrics as m
import run_single_block_pingpong as driver


TAG = (1663, 5, 12345, 0, 0)
SECOND = 1_000_000_000


def event(kind, t, *, node=0, peer=3, pid=20, detail=0, flags=0,
          values=(0, 0, 0, 0), base=21, final=22):
    return m.Event(TAG, 0, t, 71, 5, 9, base, final, values, pid, node, peer,
                   kind, detail, flags)


def episode(master=1, split=False):
    # Source and master clocks deliberately bear no relation to the requester.
    rows = [event(m.BEGIN, 5, values=(1, 1, 0, 0)),
            event(m.HEAD, 10, detail=1, flags=1, values=(10, 25, 35, 1)),
            event(m.HEAD, 15, detail=1, values=(10, 25, 35, 2)),
            event(m.HEAD, 30, detail=4, flags=1, values=(30, 25, 55, 3)),
            event(m.RETIRE, 31, detail=1, flags=513 if split else 517,
                  values=(24, 26 if split else 24, 28, 10)),
            event(m.PREUSE, 32, values=(17, 0, 0, 0)),
            event(m.UNLOCK, 34, values=(17, 0, 0, 0)),
            event(m.DONE, 40, values=(1, 1, 0, 0))]
    def frame(kind, src, dst, flags, base, final, observed, target):
        for k in (m.SEND, m.RECEIVE):
            node, peer = (src, dst) if k == m.SEND else (dst, src)
            rows.append(event(k, node * 100_000 + 18, node=node, peer=peer,
                              detail=kind, flags=flags, base=base, final=final,
                              values=(0, observed, target, 0)))
    frame(9, 0, master, 0 if split else 8, 0, 0, 0, 2)
    if split:
        frame(9, master, 0, 0, 21, 0, 0, 2)
        frame(1, 0, master, 0, 21, 21, 0, 2)
    frame(2, master, 3, 0 if split else 4, 21, 21 if split else 22, 2, 0)
    frame(5, 3, 0, 0 if split else 4, 21, 22, 2, 2)
    frame(3, 3, master, 1, 21, 21, 2, 0)
    if split:
        frame(6, master, 0, 2, 21, 22, 0, 2)
    frame(7, 0, master, 0, 21, 22, 0, 0)  # post-install settlement
    return rows


def account(events, clients, sealed, **kwargs):
    totals = m.Measurements()
    m.account(events, clients, sealed, totals, **kwargs)
    return totals.summary()


def measure(rows):
    return account(rows, {(0, 20, 1): 1}, {n: 200_000 * (n + 1) for n in range(4)})


class Accounting(unittest.TestCase):
    def test_remote_modes_and_clock_domains(self):
        for master, split, count in [(1, False, 3), (3, False, 2), (0, False, 2),
                                     (1, True, 7)]:
            with self.subTest(master=master, split=split):
                stats = measure(episode(master, split))
                self.assertEqual(stats['handoffs_by_node'], [1, 0, 0, 0])
                self.assertEqual(stats['latency_us'], {'p50': 22, 'p99': 22})
                self.assertEqual(stats['critical_messages_histogram'], {count: 1})
                self.assertEqual(stats['head_max_no_progress_us'], 20)
                self.assertTrue(stats['heads_within_budget'])

    def test_cached_x_and_join_never_count(self):
        rows = [e for e in episode() if e.kind in (m.BEGIN, m.PREUSE, m.UNLOCK, m.DONE)]
        stats = measure(rows + [event(m.JOIN, 12)])
        self.assertEqual(stats['handoffs_by_node'], [0] * 4)
        self.assertIsNone(stats['latency_us']['p99'])
        self.assertEqual(stats['critical_messages_histogram'], {})

    def test_remote_requires_full_join(self):
        for mutate in [
            lambda r: [e for e in r if e.kind != m.UNLOCK],
            lambda r: [e for e in r if e.kind != m.PREUSE],
            lambda r: [e for e in r if e.kind != m.DONE],
            lambda r: [e for e in r if not (e.kind == m.RECEIVE and e.detail == 5)],
            lambda r: [e for e in r if not (e.kind == m.SEND and e.detail == 2)],
            lambda r: [e._replace(pid=99) if e.kind == m.PREUSE else e for e in r],
            lambda r: [e._replace(values=(0, 24, 28, 10)) if e.kind == m.RETIRE else e for e in r],
            lambda r: [e._replace(final=99) if e.detail == 5 and e.kind == m.RECEIVE else e for e in r],
            lambda r: [e._replace(values=(18,0,0,0)) if e.kind == m.UNLOCK else e for e in r],
            lambda r: [e._replace(session=77) if e.kind == m.HEAD else e for e in r],
        ]:
            with self.assertRaises(m.EvidenceError):
                measure(mutate(episode()))

    def test_duplicate_retire_and_wire_do_not_multiply(self):
        rows = episode()
        retire = next(e for e in rows if e.kind == m.RETIRE)
        extra = [e for e in rows if e.detail == 5 and e.kind in (m.SEND, m.RECEIVE)]
        completed = []
        stats = account(rows + [retire] + extra, {(0,20,1):1}, dict.fromkeys(range(4), 200000),
                          on_handoff=completed.append)
        self.assertEqual(completed[0]['delivered_critical_frames'], 4)
        self.assertEqual(stats['critical_messages_histogram'], {3: 1})
        with self.assertRaises(m.EvidenceError):
            measure(rows + [retire._replace(final=23)])

    def test_cached_hit_cannot_reuse_a_retirement(self):
        rows = episode()
        extra = [e._replace(time=e.time + 80,
                            values=(2, 1, 0, 0) if e.kind in (m.BEGIN, m.DONE) else e.values)
                 for e in rows if e.kind in (m.BEGIN, m.DONE, m.PREUSE, m.UNLOCK)]
        clients = {(0,20,1):1}
        for n in range(1,4):
            clients[n,20+n,1] = n+1
            for e in episode():
                if e.kind in (m.BEGIN, m.DONE):
                    operand = n+1 if e.kind == m.BEGIN else 1
                    rows.append(e._replace(node=n, requester=n, pid=20+n, values=(1,operand,0,0)))
        clients[0,20,2] = 1
        stats = account(rows + extra, clients, dict.fromkeys(range(4), 150))
        self.assertEqual(sum(stats['handoffs_by_node']), 1)

    def test_stalled_head_includes_unfinished_tail(self):
        rows = [e for e in episode() if e.kind == m.HEAD and e.detail == 1]
        stats = account(rows, {}, dict.fromkeys(range(4), 65))
        self.assertEqual(stats['head_max_no_progress_us'], 55)
        self.assertFalse(stats['heads_within_budget'])

    def test_terminal_heads_at_and_over_budget(self):
        for terminal, ok in [(35,True), (36,False)]:
            rows = [e._replace(time=terminal) if e.kind == m.HEAD and e.detail == 4 else e
                    for e in episode()]
            stats = measure(rows)
            self.assertEqual(stats['head_max_no_progress_us'], terminal-10)
            self.assertEqual(stats['heads_within_budget'], ok)

    def test_non_x_source_and_local_install(self):
        for update in [dict(flags=261), dict(detail=3), dict(peer=0)]:
            rows = [e._replace(**update) if e.kind == m.RETIRE else e for e in episode()]
            self.assertEqual(sum(measure(rows)['handoffs_by_node']), 0)

    def test_ack_image_path(self):
        rows = episode()
        fallback = [e for e in episode(split=True) if e.kind in (m.SEND, m.RECEIVE)
                    and (e.detail == 1 or (e.detail == 9 and e.base != 0))]
        stats = measure(rows + fallback)
        self.assertEqual(stats['critical_messages_histogram'], {5: 1})

    def test_nearest_rank_and_exact_rate_boundaries(self):
        self.assertEqual(m.percentiles(list(range(1, 101))), {'p50':50, 'p99':99})
        counts = [15000] * 4
        self.assertTrue(all(m.gates(counts, 60 * SECOND, 0, True, True).values()))
        for args in [([14999,15000,15000,15000],60*SECOND,0,True,True),
                     (counts,60*SECOND+1,0,True,True), (counts,60*SECOND-1,0,True,True),
                     (counts,60*SECOND,1,True,True), (counts,60*SECOND,0,False,True),
                     (counts,60*SECOND,0,True,False), ([60000,0,0,0],60*SECOND,0,True,True)]:
            self.assertFalse(all(m.gates(*args).values()))

    def test_native_trace_record_and_seal(self):
        raw = subprocess.check_output([os.environ['PINGPONG_ABI_FIXTURE']])
        meta = dict(tag=list(TAG), state=2, epoch=81, capacity=64, owner_pid=20, count=1,
                    exported=1, started_us=1, sealed_us=70, overflow=0, suppressed=0,
                    late_events=0, record_bytes=128)
        e, = m.decode(raw, meta, TAG, 0, 81, 20)
        self.assertEqual((e.kind,e.time,e.values,e.formation,e.attempt,e.session,e.flags),
                         (m.RETIRE,31,(24,24,28,10),71,9,5,517))
        for field, bad in [('tag',[1663,5,1,0,0]),('owner_pid',21),('exported',0),
                           ('overflow',1),('suppressed',1),('late_events',1),('epoch',3),
                           ('state',1),('count',2),('record_bytes',127),('sealed_us',7)]:
            with self.subTest(field=field), self.assertRaises(m.EvidenceError):
                list(m.decode(raw, dict(meta, **{field:bad}), TAG, 0, 81, 20))
        for bad in [raw[:-1], raw*2, raw[:8]+bytes(4)+raw[12:]]:
            with self.assertRaises(m.EvidenceError):
                list(m.decode(bad, meta, TAG, 0, 81, 20))

    def test_wait_errors_and_round_robin(self):
        for reason in ['FOLLOWER_DEADLINE_EXPIRED','HEAD_NO_PROGRESS_EXPIRED']:
            self.assertTrue(m.wait_error('PGRAC_FAMILY=RESOURCE_X PGRAC_REASON='+reason+' PGRAC_NODE=0'))
        self.assertFalse(m.wait_error('PGRAC_REASON=ACQUIRE_IDENTITY_STALE'))
        self.assertFalse(m.wait_error('other failure'))
        self.assertTrue(m.wait_error('PGRAC_FAMILY=TT_AUTHORITY PGRAC_REASON=TX_WAIT_CALLER_DEADLINE_EXPIRED'))
        self.assertFalse(m.wait_error('PGRAC_FAMILY=OTHER PGRAC_REASON=FOLLOWER_DEADLINE_EXPIRED'))
        for n in range(1,5):
            turns = [driver.worker_for(i,n) for i in range(8*n)]
            self.assertEqual([v[0] for v in turns], list(range(4))*(2*n))
            self.assertEqual(set(Counter(turns).values()), {2})

    def test_failed_group_spent_across_candidate_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            for i in range(1,4):
                with driver.reserve(Path(tmp), {'clients_per_node':1}, {'source_commit':str(i)}) as folder:
                    self.assertEqual(folder.name, 'group-'+str(i))
                    self.assertTrue((folder/'ledger.json').exists())
            with self.assertRaises(m.EvidenceError):
                with driver.reserve(Path(tmp), {'clients_per_node':1}, {}):
                    self.fail('fourth group admitted')


class Driver(unittest.TestCase):
    def test_sql_failure_retains_prior_handoffs_and_unfinished_head(self):
        rows = episode()
        failed = dict(node=1, pid=44, sequence=1)
        rows += [event(m.BEGIN, 100, values=(1, 2, 0, 0))._replace(node=1, requester=1, pid=44),
                 event(m.HEAD, 101, detail=1, flags=1, values=(101, 20, 121, 1))
                 ._replace(node=1, requester=1, pid=44)]
        stats = account(rows, {(0,20,1):1}, dict.fromkeys(range(4), 155), failed_turn=failed)
        self.assertEqual(stats['handoffs_by_node'], [1,0,0,0])
        self.assertEqual(stats['head_max_no_progress_us'], 54)
        self.assertFalse(stats['heads_within_budget'])

    def test_error_stops_rotation_and_retains_wait_count(self):
        class DeadlineError(Exception):
            sqlstate = '55006'
            diag = SimpleNamespace(message_detail='PGRAC_FAMILY=RESOURCE_X PGRAC_REASON=FOLLOWER_DEADLINE_EXPIRED')

        class Connection:
            def __init__(self, n):
                self.info = SimpleNamespace(backend_pid=20+n)

            async def execute(self, sql, params):
                if self.info.backend_pid == 22:
                    raise DeadlineError()

        async def accepted(*args):
            return True

        async def capture(*args):
            return dict(late_events=0, suppressed=0, overflow=0)

        nodes = [Connection(n) for n in range(4)]
        workers = {(n,0):conn for n,conn in enumerate(nodes)}
        with tempfile.TemporaryDirectory() as tmp, patch.object(driver,'one',accepted), \
                patch.object(driver,'capture',capture):
            folder = Path(tmp)/'failed'
            log = asyncio.run(driver.collect_segment(driver.SCENARIOS[0], folder, nodes, workers,
                              dict.fromkeys(workers,0), 1, DeadlineError, 0, 60*SECOND, 5))
            self.assertEqual(log['wait_to_error'], 1)
            self.assertEqual(log['failed_turn']['node'], 2)
            self.assertEqual(log['successful_calls'], 2)
            self.assertEqual(log, json.loads((folder/'segment.json').read_text()))

    def test_campaign_freezes_shape_and_excludes_competing_driver(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with driver.reserve(root, {'clients_per_node':1}, {}):
                with self.assertRaises(BlockingIOError):
                    with driver.reserve(root, {'clients_per_node':1}, {}):
                        self.fail('concurrent group admitted')
            with self.assertRaises(m.EvidenceError):
                with driver.reserve(root, {'clients_per_node':2}, {}):
                    self.fail('changed shape admitted')
            self.assertEqual(len(list(root.glob('group-*'))), 1)

    def test_bound_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'manifest'
            for binary, commit, valid in [('a'*64,'0'*40,True), ('1'*63,'0'*40,False),
                                          ('a'*64,'main',False)]:
                path.write_text(json.dumps(dict(binary_sha256=binary, source_commit=commit)))
                if valid:
                    self.assertEqual(driver.build_manifest(path)['manifest_sha256'],
                                     driver.digest(path.read_bytes()))
                else:
                    with self.assertRaises(m.EvidenceError):
                        driver.build_manifest(path)

    def test_live_node_and_binary_must_match_manifest(self):
        class Control:
            async def execute(self, sql):
                async def fetchone():
                    return 2, 'a'*64
                return SimpleNamespace(description=[SimpleNamespace(name='node'),
                                                    SimpleNamespace(name='binary_sha256')],
                                       fetchone=fetchone)
        for node, sha in [(1,'a'*64), (2,'b'*64)]:
            with self.assertRaises(m.EvidenceError):
                asyncio.run(driver.identify(Control(), node, {'binary_sha256':sha}))
        row = asyncio.run(driver.identify(Control(), 2, {'binary_sha256':'a'*64}))
        self.assertEqual(row['node'], 2)
        original = [{'settings_sha256':str(n)*64} for n in range(4)]
        self.assertNotEqual(driver.settings_id(original), driver.settings_id(original[::-1]))

    def test_capture_driver_all_forks(self):
        # Transport boundary only is replaced. Exercise scheduling, raw
        # export, sealing, decoding, scoring and persisted JSON together.
        for scenario in driver.SCENARIOS:
            name, rel, fork, block = scenario
            tag = (*TAG[:3], fork, block)
            records = {n:bytearray() for n in range(4)}
            calls = []
            owners = [dict(pid=50+n) for n in range(4)]

            class Conn:
                def __init__(self, node):
                    self.node = node
                    self.info = SimpleNamespace(backend_pid=20+node)

                async def execute(self, sql, params):
                    n = self.node
                    if sql == driver.TAG_SQL:
                        async def fetchone():
                            return tag[:3]
                        return SimpleNamespace(fetchone=fetchone)
                    seq = len(calls)//4 + 1
                    calls.append((n,sql,params))
                    for e in episode():
                        pid = 20+n
                        rotate = lambda v: (v+n)%4
                        values = e.values
                        if e.kind == m.BEGIN:
                            values = (seq, params[0], 0, 0)
                        if e.kind == m.DONE:
                            values = (seq, 2 if fork else 1, 0, 0)
                        records[rotate(e.node)].extend(m.RECORD.pack(
                            *tag, n, e.time, e.formation, e.session, e.attempt+seq, e.base,
                            e.final, *values, pid, rotate(e.node), rotate(e.peer),
                            e.kind, e.detail, e.flags, 0))

            async def one(conn, sql, params=()):
                if 'trace_begin' in sql:
                    conn.epoch = params[-1]
                    records[conn.node].clear()
                if 'trace_stats' in sql:
                    count = len(records[conn.node]) // 128
                    return json.dumps(dict(state=2, epoch=conn.epoch, tag=tag, count=count,
                                           exported=count, capacity=1024, owner_pid=50+conn.node,
                                           record_bytes=128, overflow=0, late_events=0,
                                           suppressed=0, started_us=1, sealed_us=400000))
                if 'trace_export' in sql:
                    return bytes(records[conn.node])
                return True

            controls = [Conn(n) for n in range(4)]
            workers = {(n,0):Conn(n) for n in range(4)}
            # 30s of actual calls, 10s capture pause, then 30s of actual calls.
            clock = [1, 2, 3, 4, 5, 30*SECOND+1,
                     40*SECOND+1, 40*SECOND+2, 40*SECOND+3, 40*SECOND+4, 40*SECOND+5, 70*SECOND+1]
            with self.subTest(fork=name), tempfile.TemporaryDirectory() as tmp, \
                    patch.object(driver, 'one', one), patch.object(driver, 'TURNS_PER_EXPORT', 4), \
                    patch.object(driver.time, 'monotonic_ns', side_effect=clock):
                folder = Path(tmp)/name
                result = asyncio.run(driver.phase(scenario, folder, controls, workers, owners,
                                                  dict.fromkeys(workers,0),1,RuntimeError))
                self.assertEqual(result['status'], 'FAIL')
                self.assertEqual(result['active_ns'], 60*SECOND)
                self.assertEqual(result['elapsed_ns'], 70*SECOND)
                self.assertEqual(result['segments'], 2)
                self.assertAlmostEqual(result['handoffs_per_second'], 8/70)
                self.assertEqual(result['handoffs_by_node'], [2]*4)
                self.assertEqual(result['critical_messages_histogram'], {3:8})
                self.assertEqual(result['latency_us'], {'p50':22, 'p99':22})
                self.assertEqual(result['wait_to_error'], 0)
                transfers = [json.loads(line) for line in (folder/'handoffs.jsonl').read_text().splitlines()]
                self.assertEqual(len(transfers), 8)
                self.assertTrue(all(t['critical_messages'] == 3 and t['latency_us'] == 22
                                    and t['source'] != t['requester'] for t in transfers))
                self.assertEqual(json.loads((folder/'result.json').read_text())['tag'], list(tag))
                self.assertEqual([c[0] for c in calls], list(range(4))*2)
                self.assertEqual([c[2] for c in calls],
                                 [(n,fork) if fork else (n+1,) for n in range(4)]*2)

if __name__ == '__main__':
    unittest.main()

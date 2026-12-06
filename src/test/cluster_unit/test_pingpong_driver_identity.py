"""Host-only driver checks; no database connection or workload is used."""
import asyncio
from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / 'scripts' / 'perf'))
import run_single_block_pingpong as driver

BUILD = dict(binary_sha256='a'*64, module_sha256='b'*64, source_commit='f'*40)


def connection(member, encoding='UTF8', **override):
    row = dict(node=member, pid=12+member, started='2026-01-01', system_id='1234', db=5,
               binary_sha256=BUILD['binary_sha256'], module_sha256=BUILD['module_sha256'],
               settings_sha256='c'*64)
    row.update(override)
    values = tuple(v.encode('ascii') if isinstance(v, str) and encoding == 'SQL_ASCII' else v
                   for v in row.values())
    cursor = SimpleNamespace(description=[SimpleNamespace(name=k) for k in row],
                             fetchone=AsyncMock(return_value=values))
    return SimpleNamespace(info=SimpleNamespace(parameter_status=lambda k: encoding),
                           execute=AsyncMock(return_value=cursor), close=AsyncMock())


class Identity(unittest.TestCase):
    def test_sql_ascii_digest_and_all_returned_text_are_json_safe(self):
        ascii_row = asyncio.run(driver.identify(connection(0, 'SQL_ASCII'), 0, BUILD))
        utf8_row = asyncio.run(driver.identify(connection(0), 0, BUILD))
        self.assertEqual(json.loads(json.dumps(ascii_row)), utf8_row)

    def test_node_binary_and_module_failures_preserve_each_comparison(self):
        for field, bad in [('node', 3), ('binary_sha256', 'd'*64), ('module_sha256', 'e'*64)]:
            with self.subTest(field=field), redirect_stderr(io.StringIO()) as log:
                conn = connection(0, 'SQL_ASCII', **{field:bad})
                with self.assertRaises(driver.EvidenceError):
                    asyncio.run(driver.identify(conn, 0, BUILD))
                evidence = json.loads(log.getvalue())
                self.assertEqual(evidence['mismatches'], [field])
                self.assertEqual(evidence['client_encoding'], 'SQL_ASCII')
                self.assertEqual(evidence['actual'][field], bad)
                self.assertEqual(evidence['expected']['node'], 0)
                self.assertEqual(evidence['expected']['binary_sha256'], BUILD['binary_sha256'])
                self.assertEqual(evidence['row']['pid'], 12)
                self.assertEqual(evidence['types']['binary_sha256'], 'bytes')

    def test_query_failure_reports_no_row(self):
        conn = connection(0)
        conn.execute.side_effect = RuntimeError('private DSN')
        with self.assertRaises(driver.EvidenceError), redirect_stderr(io.StringIO()) as log:
            asyncio.run(driver.identify(conn, 0, BUILD))
        evidence = json.loads(log.getvalue())
        self.assertIsNone(evidence['row'])
        self.assertIsNone(evidence['actual']['binary_sha256'])
        self.assertNotIn('private DSN', log.getvalue())

    def test_lost_connection_keeps_query_failure_if_encoding_is_unavailable(self):
        conn = connection(0)
        conn.execute.side_effect = ConnectionError('private DSN')
        def unavailable(name):
            raise RuntimeError('closed connection')
        conn.info.parameter_status = unavailable
        with self.assertRaises(driver.IdentityError), redirect_stderr(io.StringIO()) as log:
            asyncio.run(driver.identify(conn, 0, BUILD))
        evidence = json.loads(log.getvalue())
        self.assertEqual(evidence['reason'], 'ConnectionError')
        self.assertIsNone(evidence['client_encoding'])
        self.assertEqual(evidence['expected']['node'], 0)
        self.assertIsNone(evidence['row'])

    def test_measured_identity_failure_keeps_charge_and_records_operands(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            campaign = root/'campaign'
            manifest = root/'manifest.json'
            manifest.write_text(json.dumps(BUILD))
            argv = ['driver', '--build-manifest', str(manifest), '--campaign', str(campaign), '--lms-cpu']
            for n in range(4):
                argv += ['--service', f'bench{n}']
            conn = connection(1, binary_sha256='d'*64)
            connect = AsyncMock(return_value=conn)
            psycopg = SimpleNamespace(AsyncConnection=SimpleNamespace(connect=connect))
            with patch.dict(sys.modules, psycopg=psycopg), patch.object(sys,'argv',argv), \
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()) as log:
                rc = driver.main()
            self.assertEqual(rc, 1)
            evidence = json.loads(log.getvalue())
            self.assertEqual(evidence['mismatches'], ['node','binary_sha256'])
            ledger = json.loads((campaign/'group-1'/'ledger.json').read_text())
            self.assertEqual(ledger['identity_error'], evidence)
            self.assertEqual((ledger['group'], ledger['status'], ledger['scenarios']), (1,'FAIL',[]))
            conn.execute.assert_awaited_once_with(driver.IDENTITY)
            conn.close.assert_awaited_once_with()

    def test_preflight_is_repeatable_and_has_no_campaign_or_worker_activity(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest = root/'manifest.json'
            manifest.write_text(json.dumps(BUILD))
            campaign = root/'campaign'
            argv = ['driver', '--preflight', '--build-manifest', str(manifest)]
            for n in range(4):
                argv += ['--service', 'bench%d' % n]
            for mode in ('no-directory', 'already-spent', 'bad-node', 'different-db'):
                with self.subTest(mode=mode):
                    if mode == 'already-spent':
                        campaign.mkdir()
                        for i in (1,2,3):
                            (campaign/f'group-{i}').mkdir()
                            (campaign/f'group-{i}'/'ledger.json').write_text('original')
                    def files():
                        return {f.relative_to(root): f.read_bytes() if f.is_file() else None
                                for f in root.rglob('*')}
                    before = files()
                    conns = [connection(n) for n in range(4)]
                    if mode == 'bad-node':
                        conns[2] = connection(0)
                    if mode == 'different-db':
                        conns[3] = connection(3, db=42)
                    connect = AsyncMock(side_effect=conns)
                    psycopg = SimpleNamespace(AsyncConnection=SimpleNamespace(connect=connect))
                    args = argv if mode == 'no-directory' else argv+['--campaign',str(campaign),'--lms-cpu']
                    with patch.dict(sys.modules, psycopg=psycopg), patch.object(sys,'argv',args), \
                            patch.object(driver,'reserve', side_effect=AssertionError('reservation')), \
                            patch.object(driver,'phase', side_effect=AssertionError('workload')), \
                            redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()):
                        rc = driver.main()
                    self.assertEqual(rc, int(mode in ('bad-node','different-db')))
                    if rc == 0:
                        report = json.loads(out.getvalue())
                        self.assertEqual(report['mode'],'preflight')
                        self.assertEqual([n['node'] for n in report['nodes']], list(range(4)))
                        self.assertEqual(report['build']['source_commit'], BUILD['source_commit'])
                    used = 3 if mode == 'bad-node' else 4
                    self.assertEqual(connect.await_count, used)
                    for n, call in enumerate(connect.await_args_list):
                        self.assertEqual(call.kwargs['service'], 'bench%d' % n)
                        self.assertEqual(call.kwargs['client_encoding'], 'UTF8')
                        conns[n].execute.assert_awaited_once_with(driver.IDENTITY)
                        conns[n].close.assert_awaited_once_with()
                    self.assertEqual(files(), before)

if __name__ == '__main__':
    unittest.main()

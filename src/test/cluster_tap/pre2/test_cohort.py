"""Configuration and prerequisite negatives, never counted as live acceptance."""
from pathlib import Path
import errno
import json
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from cohort import request, quote
from local_quorum import LocalQuorum, qualified_status


class CohortTest(unittest.TestCase):
    def check_link_cleanup(self, fault):
        with tempfile.TemporaryDirectory() as tmp, patch('os.geteuid', return_value=0):
            q = LocalQuorum(Path(tmp)/'run', tmp, 1, 1000, 1000)
            link, peer = q.tag+'0', q.tag+'p0'
            links = {'unrelated'}
            if fault == 'existing':
                links.add(link)
            original = links.copy()
            log_full = False

            def command(argv, **kwargs):
                nonlocal log_full
                if argv == ['ip', '-j', 'link', 'show', 'type', 'veth']:
                    return SimpleNamespace(returncode=0, stderr='', stdout=json.dumps(
                        [dict(ifname=n) for n in links]))
                if argv[:3] == ['ip', 'link', 'add']:
                    if argv[3] in links:
                        return SimpleNamespace(returncode=2, stderr='already exists', stdout='')
                    links.add(argv[3])
                    if 'peer' in argv:
                        links.add(peer)
                        log_full = fault == 'veth-log'
                    elif fault == 'bridge-log':
                        log_full = True
                if ('netns' in argv and fault == 'migration') or ('master' in argv and fault == 'master'):
                    return SimpleNamespace(returncode=1, stderr=fault, stdout='')
                if argv[:3] == ['ip', 'link', 'del']:
                    links.remove(argv[-1])
                    if argv[-1] == link:
                        links.remove(peer)
                return SimpleNamespace(returncode=0, stderr='', stdout='')

            # Only files in the temporary directory and the real command logger are used.
            path_open = Path.open
            def open_log(path, *args, **kwargs):
                if path.name == 'commands.jsonl' and log_full:
                    raise OSError(errno.ENOSPC, 'command log full')
                return path_open(path, *args, **kwargs)
            mkdir = Path.mkdir
            def local_mkdir(path, *args, **kwargs):
                if path.is_relative_to(q.root):
                    mkdir(path, *args, **kwargs)
            stat = Path.stat
            def local_stat(path, *args, **kwargs):
                if str(path).startswith('/proc/'):
                    return SimpleNamespace(st_ino=123)
                return stat(path, *args, **kwargs)
            with patch('local_quorum.subprocess.run', side_effect=command), patch('os.chown'), \
                 patch('local_quorum.open', create=True, side_effect=lambda *a: open(Path(tmp)/'lock','a')), \
                 patch.object(Path, 'open', open_log), patch.object(Path, 'mkdir', local_mkdir), \
                 patch.object(Path, 'stat', local_stat), \
                 patch.object(q, 'spawn', side_effect=lambda *a:(q.root/'ns0/pid').write_text('123')):
                if fault.endswith('-log'):
                    with self.assertRaises(OSError) as raised:
                        q.start()
                    self.assertEqual(raised.exception.errno, errno.ENOSPC)
                else:
                    reason = 'already exists' if fault == 'existing' else fault
                    with self.assertRaisesRegex(RuntimeError, reason):
                        q.start()
                if fault in ('veth-log', 'master', 'migration'):
                    self.assertTrue({link, peer} <= links)
                lock = q.lock
                q.stop()  # commands.jsonl may still be full throughout cleanup.
                self.assertEqual(links, original)
                self.assertTrue(lock.closed)
                log_full = False
                q.stop()
                self.assertEqual(links, original)
                self.assertEqual(json.loads((q.root/'handles.json').read_text())['pending_host_links'], [])

    def test_failed_veth_delete_rechecks_host_before_releasing_handle(self):
        query = ['ip', '-j', 'link', 'show', 'type', 'veth']
        for outcome in ('gone', 'still present', 'query failed', 'invalid inventory'):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as tmp, \
                 patch('os.geteuid', return_value=0):
                q = LocalQuorum(tmp, tmp, 1, 1000, 1000)
                link = q.tag+'0'
                q.owned_root = True
                q.host_links.append(link)
                present = SimpleNamespace(returncode=0, stdout=json.dumps([{'ifname': link}]), stderr='')
                deleted = SimpleNamespace(returncode=1, stdout='', stderr=f'Cannot find device "{link}"')
                inventory = {
                    'gone': SimpleNamespace(returncode=0, stdout='[{"ifname":"unrelated"}]', stderr=''),
                    'still present': present,
                    'query failed': SimpleNamespace(returncode=1, stdout='', stderr='query failed'),
                    'invalid inventory': SimpleNamespace(returncode=0, stdout='{}', stderr=''),
                }[outcome]
                with patch('local_quorum.subprocess.run', side_effect=[present, deleted, inventory]) as run:
                    if outcome == 'gone':
                        q.stop()
                    else:
                        with self.assertRaisesRegex(RuntimeError, link):
                            q.stop()
                    self.assertEqual([call.args[0] for call in run.call_args_list],
                                     [query, ['ip', 'link', 'del', link], query])
                expected = [] if outcome == 'gone' else [link]
                self.assertEqual(q.host_links, expected)
                self.assertEqual(json.loads((q.root/'handles.json').read_text())['pending_host_links'],
                                 expected)

    def test_veth_migration_failure_removes_owned_host_pair(self):
        for fault in ('migration', 'master', 'existing'):
            with self.subTest(fault=fault):
                self.check_link_cleanup(fault)

    def test_log_full_after_link_creation(self):
        for fault in ('veth-log', 'bridge-log'):
            with self.subTest(fault=fault):
                self.check_link_cleanup(fault)

    def test_loop_allocation_survives_full_log_and_handle_save(self):
        with tempfile.TemporaryDirectory() as tmp, patch('os.geteuid', return_value=0):
            q = LocalQuorum(tmp, tmp, 1, 1000, 1000)
            q.owned_root = True
            lock = q.lock = open(Path(tmp)/'lock', 'a')
            full = OSError(errno.ENOSPC, 'full')
            result = SimpleNamespace(returncode=0, stdout='/dev/loop42\n', stderr='')
            with patch('local_quorum.subprocess.run', return_value=result) as proc, \
                 patch.object(Path, 'open', side_effect=full):
                with self.assertRaises(OSError):
                    q.attach_vote(Path(tmp)/'vote')
                self.assertEqual(q.loops, ['/dev/loop42'])
                with self.assertRaisesRegex(RuntimeError, 'full'):
                    q.stop()
                self.assertEqual(proc.call_args.args[0], ['losetup', '-d', '/dev/loop42'])
                self.assertTrue(lock.closed)
            with patch('local_quorum.subprocess.run') as proc:
                q.stop()
                proc.assert_not_called()

    def layout(self, count=4):
        return dict(root='/new/test', shared_data_dir='/new/test/shared', wal_root='/new/test/wal',
                    nodes=[dict(id=n, port=19000+n, host='/new/test/sockets') for n in range(count)])

    def render(self, layout):
        return request(layout, 'p3b_test', [f'10.0.0.{n+1}' for n in range(len(layout['nodes']))],
                       '7584383251700000001', 'a'*12+'4'+'a'*3+'8'+'a'*15, 'b'*32)

    def test_root_authority_requires_native_uuid_v4(self):
        with self.assertRaisesRegex(ValueError, 'authority UUID'):
            request(self.layout(2), 'p3b_test', ['10.0.0.1', '10.0.0.2'],
                    '7584383251700000001', '1'*32, '2'*32)

    def test_creation_identity_and_shared_quorum_mapping(self):
        for count in (2, 4):
            text = self.render(self.layout(count))
            self.assertIn(f'@configured_0={(1<<count)-1:016x}\n', text)
            self.assertIn("common.cluster.storage_quorum_cluster='p3b_test'\n", text)
            self.assertIn("common.cluster.storage_quorum_nodes='"+
                          ','.join(f'{n}:{n+1}' for n in range(count))+"'\n", text)
            self.assertNotIn('node000.cluster.storage_quorum', text)
            self.assertIn("common.cluster.xid_striping='on'", text)
            self.assertNotIn('timeout=120', text)

    def test_missing_or_duplicate_member_refused(self):
        for ids in ((0,), (0, 0), (0, 2), (0, 1, 2, 4)):
            layout = self.layout(len(ids))
            for node, n in zip(layout['nodes'], ids):
                node['id'] = n
            with self.subTest(ids=ids), self.assertRaises(ValueError):
                self.render(layout)

    def test_shared_business_input_enables_remote_visibility_and_coherence(self):
        text = self.render(self.layout(4))
        self.assertIn("common.cluster.crossnode_runtime_visibility='on'\n", text)
        self.assertIn("common.cluster.undo_gcs_coherence='on'\n", text)

    def test_shared_business_input_reuses_terminal_proofs_unless_explicitly_disabled(self):
        for count in (2, 4):
            with self.subTest(count=count):
                self.assertIn("common.cluster.page_scn_shortcut='on'\n",
                              self.render(self.layout(count)))
            for value in ('off', 'on'):
                layout = self.layout(count)
                layout['extra_conf'] = [f'cluster.page_scn_shortcut={value}']
                with self.subTest(count=count, value=value):
                    self.assertIn(f"common.cluster.page_scn_shortcut='{value}'\n",
                                  self.render(layout))

    def test_explicit_visibility_negatives_keep_their_original_inputs(self):
        for visibility, coherence in (('off', 'off'), ('off', 'on'), ('on', 'off')):
            layout = self.layout(4)
            layout['extra_conf'] = [f'cluster.crossnode_runtime_visibility={visibility}',
                                    f'cluster.undo_gcs_coherence={coherence}']
            with self.subTest(visibility=visibility, coherence=coherence):
                text = self.render(layout)
                self.assertIn(f"common.cluster.crossnode_runtime_visibility='{visibility}'\n", text)
                self.assertIn(f"common.cluster.undo_gcs_coherence='{coherence}'\n", text)

    def test_canonical_values_cannot_inject_another_assignment(self):
        for value in ("hello\ncommon.cluster.xid_striping='off'", 'x\r', 'x\0'):
            with self.assertRaises(ValueError):
                quote(value)
        self.assertEqual(quote("a'b"), "'a''b'")

    def test_test_settings_are_in_original_common_or_instance_input(self):
        layout = self.layout(2)
        layout['extra_conf'] = ['autovacuum = off', 'cluster.read_scache = on',
                                "shared_buffers = '32MB'", 'cluster.xnode_profile = on']
        text = self.render(layout)
        self.assertIn("common.autovacuum='off'\n", text)
        self.assertIn("common.cluster.read_scache='on'\n", text)
        self.assertIn("common.cluster.xnode_profile='on'\n", text)
        self.assertIn("node001.shared_buffers='32MB'\n", text)
        for bad in ("cluster.storage_quorum_nodes='0:10,1:11'", 'port=22222',
                    'autovacuum=off\ncluster.enabled=off'):
            layout['extra_conf'] = [bad]
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.render(layout)

    def test_cf_enqueue_timeout_scales_with_cssd_heartbeat_and_honors_explicit_override(self):
        for count in (2, 4):
            with self.subTest(case='default', count=count):
                self.assertIn("common.cluster.cf_enqueue_timeout_ms='3000'\n",
                              self.render(self.layout(count)))
        for heartbeat, expected in (
            ('500', '3000'),
            ('1000', '3000'),
            ('2000', '6000'),
            ('5000', '15000'),
            ('10000', '30000'),
            ('2s', '6000'),
            ("'2s'", '6000'),
            ("'2 s'", '6000'),
            ("'2.5s'", '7500'),
            ("'2500ms'", '7500'),
            ("'2000000us'", '6000'),
            ("'2000600us'", '6003'),
            ("'500ms'", '3000'),
            ("'1min'", '180000'),
            ("'2S'", '3000'),
            ('0', '3000'),
            ('-2000', '3000'),
            ('bogus', '3000'),
            ('300000', '600000'),
        ):
            layout = self.layout(4)
            layout['extra_conf'] = [f'cluster.cssd_heartbeat_interval_ms = {heartbeat}']
            with self.subTest(heartbeat=heartbeat):
                text = self.render(layout)
                self.assertIn(f"common.cluster.cf_enqueue_timeout_ms='{expected}'\n", text)
        for extra_conf, expected in (
            (['cluster.cf_enqueue_timeout_ms = 1000'], '1000'),
            (['cluster.cssd_heartbeat_interval_ms = 2000',
              'cluster.cf_enqueue_timeout_ms = 1000'], '1000'),
            (["cluster.cssd_heartbeat_interval_ms = '2s'",
              'cluster.cf_enqueue_timeout_ms = 1000'], '1000'),
            (['cluster.cf_enqueue_timeout_ms = 30000'], '30000'),
            (['cluster.quorum_poll_interval_ms = 500',
              'cluster.cssd_heartbeat_interval_ms = 2000',
              'cluster.cssd_dead_deadband_factor = 10'], '6000'),
        ):
            layout = self.layout(4)
            layout['extra_conf'] = extra_conf
            with self.subTest(extra_conf=extra_conf):
                text = self.render(layout)
                self.assertIn(f"common.cluster.cf_enqueue_timeout_ms='{expected}'\n", text)

    def test_connected_tls_profile_requires_actual_qdevice_votes(self):
        device = 'Algorithm:\t\tLMS\nState:\t\t\tConnected\n'
        good = 'Quorate:          Yes\n  1  1 A,V,NMW (local)\n  2  1 A,V,NMW \n'
        self.assertTrue(qualified_status(good, device, 2))
        self.assertFalse(qualified_status(good.replace('A,V,NMW', 'NA,NV,NMW'), device, 2))
        self.assertFalse(qualified_status(good, device.replace('Connected', 'Waiting'), 2))
        self.assertFalse(qualified_status(good, device.replace('LMS', 'FFSplit'), 2))
        self.assertFalse(qualified_status(good, device, 4))


if __name__ == '__main__':
    unittest.main()

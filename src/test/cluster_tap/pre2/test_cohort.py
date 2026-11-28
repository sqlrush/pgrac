"""Configuration and prerequisite negatives, never counted as live acceptance."""
from pathlib import Path
import json
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from cohort import request, quote
from local_quorum import LocalQuorum, qualified_status


class CohortTest(unittest.TestCase):
    def test_veth_migration_failure_removes_owned_host_pair(self):
        with tempfile.TemporaryDirectory() as tmp, patch('os.geteuid', return_value=0):
            q = LocalQuorum(Path(tmp)/'run', tmp, 1, 1000, 1000)
            links = {'unrelated'}

            def command(argv, **kwargs):
                if argv == ['ip', '-j', 'link', 'show', 'type', 'veth']:
                    return SimpleNamespace(stdout=json.dumps([dict(ifname=n) for n in links]))
                if argv[:3] == ['ip', 'link', 'add']:
                    links.add(argv[3])
                    if 'peer' in argv:
                        links.add(argv[-1])
                if 'netns' in argv:
                    raise RuntimeError('migration failed')
                if argv[:3] == ['ip', 'link', 'del']:
                    links.remove(argv[-1])
                    if argv[-1] == q.tag+'0':
                        links.remove(q.tag+'p0')
                return SimpleNamespace(returncode=0, stdout='')

            # Only the run directory is real; no host network or mount changes.
            mkdir = Path.mkdir
            def local_mkdir(path, *args, **kwargs):
                if path.is_relative_to(q.root):
                    mkdir(path, *args, **kwargs)
            stat = Path.stat
            def local_stat(path, *args, **kwargs):
                if str(path).startswith('/proc/'):
                    return SimpleNamespace(st_ino=123)
                return stat(path, *args, **kwargs)
            with patch.object(q, 'run', side_effect=command), patch('os.chown'), \
                 patch('local_quorum.open', create=True), patch('fcntl.flock'), \
                 patch.object(Path, 'mkdir', local_mkdir), patch.object(Path, 'stat', local_stat), \
                 patch.object(q, 'spawn', side_effect=lambda *a:(q.root/'ns0/pid').write_text('123')):
                with self.assertRaisesRegex(RuntimeError, 'migration failed'):
                    q.start()
                self.assertIn(q.tag+'0', links)
                q.stop()
                self.assertEqual(links, {'unrelated'})
                q.stop()
                self.assertEqual(links, {'unrelated'})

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

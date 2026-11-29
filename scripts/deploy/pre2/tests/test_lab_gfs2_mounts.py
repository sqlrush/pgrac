"""Read-only post-mount observations for the four Linux lab members."""

import copy
import json
import os
from contextlib import nullcontext
from itertools import permutations
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from uuid import UUID

import check_lab_gfs2_mounts as mounts


NODES = ["lima-pgrac-lab4-node" + str(i) for i in range(4)]
MEMBERS = [f"{node}={UUID(int=i + 1)}" for i, node in enumerate(NODES)]
DATA = "0x60014051111111111111111111111111"
TABLE = "pre2lab4:pre2data"
FS = "f09645aa-c38d-4611-ac74-6ceb5301108a"


def sample(slot):
    device = f"8:{slot * 16}"
    return {"node": NODES[slot], "boot": str(UUID(int=slot + 1)),
            "mount": {"id": str(90 + slot), "maj:min": device, "target": "/srv/pgrac-shared",
                      "fsroot": "/", "fstype": "gfs2", "options": "rw,noatime,rgrplvb", "uuid": FS},
            "visible": {"id": str(90 + slot), "maj:min": device},
            "disk": {"maj:min": device, "type": "disk", "wwn": DATA},
            "gfs2": {"table": TABLE, "id": device, "uuid": FS.upper(), "proto_name": "lock_dlm",
                     "jid": str(slot), "withdraw": "0"}}


class MountedDataTests(unittest.TestCase):
    def setUp(self):
        self.views = [sample(i) for i in range(4)]

    def compare(self, views):
        return mounts.compare(views, MEMBERS, DATA, TABLE, FS)

    def test_four_members_have_one_filesystem_and_distinct_journals(self):
        self.assertEqual(self.compare(self.views[::-1]), FS)
        # Local Linux device numbers may also be identical on distinct guests.
        for view in self.views:
            view["visible"]["maj:min"] = view["disk"]["maj:min"] = view["mount"]["maj:min"] = view["gfs2"]["id"] = "8:0"
        self.assertEqual(self.compare(self.views), FS)

    def test_refuses_disagreement_with_mount_disk_or_kernel_object(self):
        for section, field, bad in (
            ("mount", "fstype", "ext4"), ("mount", "target", "/"), ("mount", "fsroot", "/subdir"),
            ("visible", "id", "101"), ("visible", "maj:min", "8:16"), ("mount", "id", "0"), ("mount", "options", "ro,noatime"), ("mount", "options", "rw,meta"),
            ("mount", "options", "rw,localflocks"), ("mount", "options", "rw,lockproto=lock_nolock"),
            ("mount", "options", "rw,locktable=other:fs"), ("mount", "options", "rw,spectator"),
            ("disk", "type", "part"), ("disk", "maj:min", "8:32"), ("disk", "wwn", DATA[:-1] + "2"),
            ("gfs2", "table", "other:fs"), ("gfs2", "proto_name", "lock_nolock"),
            ("gfs2", "id", "8:32"), ("gfs2", "withdraw", "1"), ("gfs2", "jid", "-1"),
            ("gfs2", "uuid", ""), ("gfs2", "uuid", str(UUID(int=1))),
        ):
            with self.subTest(section=section, field=field, bad=bad):
                views = copy.deepcopy(self.views)
                views[0][section][field] = bad
                with self.assertRaises(ValueError):
                    self.compare(views)

    def test_missing_or_reused_observations(self):
        with self.assertRaises(ValueError):
            self.compare(self.views[:3])
        for outer, field in ((None, "node"), (None, "boot"), ("gfs2", "jid")):
            with self.subTest(field=field):
                views = copy.deepcopy(self.views)
                rows = [v[outer] if outer else v for v in views]
                rows[2][field] = rows[0][field]
                with self.assertRaises(ValueError):
                    self.compare(views)
        self.views[1]["mount"]["uuid"] = self.views[1]["gfs2"]["uuid"] = str(UUID(int=2))
        with self.assertRaises(ValueError):
            self.compare(self.views)

    def test_journals_cover_the_formatted_set_in_any_assignment(self):
        for assignment in permutations(("0", "1", "2", "3")):
            with self.subTest(assignment=assignment):
                for view, jid in zip(self.views, assignment):
                    view["gfs2"]["jid"] = jid
                self.assertEqual(self.compare(self.views), FS)
        for view, jid in zip(self.views, ("0", "1", "2", "4")):
            view["gfs2"]["jid"] = jid
        with self.assertRaises(ValueError):
            self.compare(self.views)

    def test_four_consistent_reports_still_need_the_inventory_boots_and_formatted_uuid(self):
        for change in ("different_boot", "swapped_boots", "different_filesystem", "unrepresentable_jid"):
            with self.subTest(change=change):
                views = copy.deepcopy(self.views)
                if change == "different_boot":
                    views[2]["boot"] = str(UUID(int=100))
                elif change == "swapped_boots":
                    views[0]["boot"], views[2]["boot"] = views[2]["boot"], views[0]["boot"]
                elif change == "different_filesystem":
                    for row in views:
                        row["mount"]["uuid"] = row["gfs2"]["uuid"] = str(UUID(int=2))
                else:
                    views[0]["gfs2"]["jid"] = str(2 ** 31)
                with self.assertRaises(ValueError):
                    self.compare(views)

    def test_capture_selects_the_local_disk_and_checks_mount_id_again(self):
        view = self.views[0]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            boot = root / "boot_id"
            boot.write_text(view["boot"] + "\n")
            table = root / TABLE
            (table / "lock_module").mkdir(parents=True)
            for key in ("id", "uuid", "withdraw", "jid", "proto_name"):
                where = table / "lock_module" if key in ("jid", "proto_name") else table
                (where / key).write_text(view["gfs2"][key] + "\n")
            mountrows = {"filesystems": [view["mount"]]}
            diskrows = {"blockdevices": [self.views[1]["disk"], view["disk"]]}
            with patch.object(mounts, "SYS_GFS2", root), patch.object(mounts, "BOOT_ID", boot), \
                 patch.object(mounts.socket, "gethostname", return_value=NODES[0]), \
                 patch.object(mounts, "visible_mount", create=True, return_value=nullcontext(view["visible"])) as visible, \
                 patch.object(mounts, "read_json") as read:
                read.side_effect = [mountrows, diskrows, mountrows]
                self.assertEqual(mounts.capture(TABLE), view)
                commands = [c.args for c in read.call_args_list]
                self.assertEqual(commands[0], commands[2])
                self.assertIn("--mountpoint", commands[0])
                self.assertIn("MAJ:MIN,TYPE,WWN", commands[1])
                read.side_effect = [mountrows, diskrows, mountrows]
                visible.side_effect = [nullcontext(view["visible"]),
                                       nullcontext(dict(view["visible"], id="301"))]
                with self.assertRaises(ValueError):
                    mounts.capture(TABLE)
                visible.side_effect = None
                for mounts_before, disks, mounts_after in (
                    (mountrows, diskrows, {"filesystems": [dict(view["mount"], id="101")]}),
                    (mountrows, {"blockdevices": []}, mountrows),
                    (mountrows, {"blockdevices": [view["disk"]] * 2}, mountrows),
                    ({"filesystems": []}, diskrows, mountrows),
                ):
                    read.side_effect = [mounts_before, disks, mounts_after]
                    with self.assertRaises(ValueError):
                        mounts.capture(TABLE)

    def test_visible_directory_descriptor_closes_on_success_and_missing_kernel_id(self):
        descriptor = []
        with tempfile.TemporaryDirectory() as tmp, patch.object(mounts, "MOUNT", tmp), \
             patch.object(os, "O_PATH", getattr(os, "O_PATH", 0), create=True):
            for info in ("pos:\t0\nmnt_id:\t215\nino:\t42\n", "ino:\t42\n"):
                def read_fdinfo(path):
                    self.assertEqual(path.parent, Path("/proc/self/fdinfo"))
                    descriptor.append(int(path.name))
                    os.fstat(descriptor[-1])
                    return info

                with patch.object(Path, "read_text", read_fdinfo):
                    if "mnt_id:" in info:
                        with mounts.visible_mount() as opened:
                            dev = os.stat(tmp).st_dev
                            self.assertEqual(opened, {"id": "215", "maj:min": f"{os.major(dev)}:{os.minor(dev)}"})
                    else:
                        with self.assertRaises(ValueError), mounts.visible_mount():
                            self.fail("missing mount ID accepted")
                with self.assertRaises(OSError):
                    os.fstat(descriptor[-1])

    def test_cli_explicitly_refuses_missing_kernel_evidence_under_optimization(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp) / f"{i}.json" for i in range(4)]
            for path, view in zip(paths, self.views):
                path.write_text(json.dumps(view))
            cmd = [sys.executable, "-B", "-O", mounts.__file__, "compare", "--members", *MEMBERS, "--fs-uuid", FS,
                   "--data-wwn", DATA, "--locktable", TABLE, *map(str, paths)]
            good = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(good.returncode, 0, good.stderr)
            self.assertIn(FS, good.stdout)
            valid = paths[0].read_text()
            paths[0].write_text(valid.replace('"withdraw": "0"', '"withdraw": "1", "withdraw": "0"'))
            ambiguous = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(ambiguous.returncode, 1)
            self.assertEqual(ambiguous.stdout, "")
            self.views[0]["gfs2"].pop("proto_name")
            paths[0].write_text(json.dumps(self.views[0]))
            bad = subprocess.run(cmd, capture_output=True, text=True)
            self.assertEqual(bad.returncode, 1)
            self.assertEqual(bad.stdout, "")
            self.assertNotIn("Traceback", bad.stderr)

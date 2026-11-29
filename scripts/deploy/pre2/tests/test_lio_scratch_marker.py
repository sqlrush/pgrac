"""Exercise read-only scratch marker readback through the guest probe's CLI."""

from contextlib import ExitStack
import errno
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch

import lio_writer_probe as probe


GENERATION = "g20261125-" + "a" * 32
TARGET = "iqn.2026-11.org.pgrac.lab4:" + GENERATION
ROUTE = "/dev/disk/by-path/ip-192.168.117.1:3260-iscsi-" + TARGET + "-lun-4"
SERIAL = "05fb1263-2743-45fc-af36-87f078ad0c38"
OFFSET = 262144
PAGE = (f"PGRAC EMPTY LAB SCRATCH {GENERATION} NODE0 DIRECT IO\n".encode()).ljust(4096, b"\0")


class ScratchMarkerTests(unittest.TestCase):
    def read_page(self, contents, read_error=False):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as cleanup:
            path = Path(tmp, "scratch")
            with path.open("wb") as output:
                output.seek(OFFSET)
                output.write(contents)
            fd = os.open(path, os.O_RDONLY)
            cleanup.callback(lambda: os.close(fd) if self.is_open(fd) else None)
            identity = dict(hostname="lima-pgrac-lab4-node2", boot_id=SERIAL,
                            route=ROUTE, serial=SERIAL)
            output = io.StringIO()
            with patch.object(probe.sys, "argv", ["probe", "--read-marker", ROUTE, SERIAL]), \
                 patch.object(probe, "open_scratch", return_value=(fd, identity)) as opener, \
                 patch.object(probe.sys, "stdout", output), \
                 patch.object(os, "preadv", wraps=os.preadv) as reads, \
                 patch.object(os, "pwrite") as writes, patch.object(os, "fsync") as flushes:
                if read_error:
                    reads.side_effect = OSError(errno.EIO, "unreadable")
                rc = probe.main()
                opener.assert_called_once_with(ROUTE, SERIAL, read_only=True)
                self.assertEqual(reads.call_count, 1)
                self.assertEqual(reads.call_args.args[::2], (fd, OFFSET))
                writes.assert_not_called()
                flushes.assert_not_called()
            self.assertFalse(self.is_open(fd))
            return rc, json.loads(output.getvalue())

    @staticmethod
    def is_open(fd):
        try:
            os.fstat(fd)
        except OSError as error:
            if error.errno == errno.EBADF:
                return False
            raise
        return True

    def test_reads_the_full_generation_page(self):
        rc, record = self.read_page(PAGE)
        self.assertEqual(rc, 0)
        self.assertEqual(record, dict(node=2, operation="read", direct=True, dsync=False, fsync=False,
                                      target=TARGET, serial=SERIAL, offset=OFFSET, bytes=4096,
                                      readback_matches=True, boot_id=SERIAL))

    def test_refuses_stale_short_corrupt_or_unreadable_pages(self):
        for content, error in ((PAGE.replace(b"aaaa", b"bbbb", 1), False), (PAGE[:-1], False),
                               (PAGE[:-1] + b"!", False), (PAGE, True)):
            with self.subTest(length=len(content), error=error):
                rc, record = self.read_page(content, error)
                self.assertNotEqual(rc, 0)
                self.assertEqual(record["event"], "REFUSED")
                self.assertNotIn("readback_matches", record)

    def test_native_open_selects_read_only_direct_access_for_marker(self):
        block = os.stat_result((stat.S_IFBLK, 0, 0, 0, 0, 0, 0, 0, 0, 0))
        inventory = dict(blockdevices=[dict(path="/dev/sdb", type="disk", size=1 << 30,
                                             serial=SERIAL, mountpoints=[None])])
        with patch.object(probe.sys, "platform", "linux"), patch.object(os, "geteuid", return_value=0), \
             patch.object(probe.socket, "gethostname", return_value="lima-pgrac-lab4-node2"), \
             patch.object(Path, "resolve", return_value=Path("/dev/sdb")), \
             patch.object(Path, "stat", return_value=block), patch.object(os, "major", return_value=8), \
             patch.object(os, "minor", return_value=16), patch.object(Path, "iterdir", return_value=()), \
             patch.object(Path, "read_text", return_value=""), \
             patch.object(probe.subprocess, "check_output", return_value=json.dumps(inventory)), \
             patch.object(os, "O_DIRECT", 0x4000, create=True), \
             patch.object(os, "open", side_effect=OSError(errno.EIO, "stop at native open")) as opened:
            for read_only in (True, False):
                with self.assertRaises(OSError):
                    probe.open_scratch(ROUTE, SERIAL, read_only=read_only)
                access = os.O_RDONLY if read_only else os.O_RDWR | os.O_DSYNC
                self.assertEqual(opened.call_args.args,
                                 (Path("/dev/sdb"), access | os.O_DIRECT | os.O_CLOEXEC | os.O_NOFOLLOW))

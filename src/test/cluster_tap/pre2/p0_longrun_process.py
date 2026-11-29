"""Local process birth identifiers for crash-cycle evidence.
Author: SqlRush <sqlrush@gmail.com>
"""
from __future__ import annotations

import ctypes
from functools import lru_cache
from pathlib import Path
import sys
from typing import Optional


class _RusageInfoV0(ctypes.Structure):
    # Darwin <sys/resource.h>, struct rusage_info_v0.
    _fields_ = [('uuid', ctypes.c_uint8 * 16),
                ('usage_counters', ctypes.c_uint64 * 8),
                ('start_abstime', ctypes.c_uint64),
                ('exit_abstime', ctypes.c_uint64)]


@lru_cache(maxsize=1)
def _darwin_rusage():
    query = ctypes.CDLL('/usr/lib/libproc.dylib').proc_pid_rusage
    query.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.POINTER(_RusageInfoV0)]
    query.restype = ctypes.c_int
    return query


def process_start(pid: int) -> Optional[int]:
    """Read the kernel start value in this local run's PID/boot namespace."""
    if type(pid) is not int or pid <= 0:
        return None
    try:
        if sys.platform.startswith('linux'):
            stat = Path('/proc/%d/stat' % pid).read_bytes()
            start = int(stat.rsplit(b')', 1)[1].split()[19])
        elif sys.platform == 'darwin':
            info = _RusageInfoV0()
            if _darwin_rusage()(pid, 0, ctypes.byref(info)) != 0:
                return None
            start = info.start_abstime
        else:
            return None
    except (OSError, AttributeError, ValueError, IndexError):
        return None
    return start if start > 0 else None

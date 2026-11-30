"""Bracket a journal receipt on the collector's monotonic clock.

Run sample HOST BOOT -- TRANSPORT... before and after the event. The trusted
transport must run this file's stamp command in the guest journal's native
clock namespace. HOST and BOOT come from the run inventory. Save both JSON
responses. Feed one journalctl -o json entry on stdin to bound BEFORE AFTER.
Disjoint bounds from the same collector boot can establish receipt order.
Use stamp --linux-pressure to include guest scheduler, pressure, network and
disk counters inside the same interval. Interface and disk names are local to
the guest. Save each sample on the collector as it arrives.
"""
import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import uuid


def decode(data):
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError("duplicate JSON field")
        return obj
    return json.loads(data, object_pairs_hook=unique)


def boot_id(value):
    if not isinstance(value, str):
        raise ValueError("missing or ambiguous boot ID")
    parsed = uuid.UUID(value)
    if parsed.int == 0 or value.lower() not in (parsed.hex, str(parsed)):
        raise ValueError("invalid boot ID")
    return parsed.hex


def node(obj, host_key="hostname", boot_key="boot"):
    if not isinstance(obj, dict):
        raise ValueError("missing identity")
    host = obj.get(host_key)
    if not isinstance(host, str) or not host.strip():
        raise ValueError("missing or ambiguous hostname")
    return {"hostname": host, "boot": boot_id(obj.get(boot_key))}


def linux_monotonic_offset(proc_self):
    # Linux exposes offsets for the children's time namespace.
    if os.readlink(proc_self / "ns/time") != os.readlink(proc_self / "ns/time_for_children"):
        raise ValueError("time namespace offsets do not describe the running process")
    rows = [line.split() for line in (proc_self / "timens_offsets").read_text().splitlines()]
    if [row for row in rows if row[:1] == ["monotonic"]] != [["monotonic", "0", "0"]]:
        raise ValueError("missing or nonzero Linux monotonic clock offset")
    return 0


def identity():
    if sys.platform == "darwin":
        boot = subprocess.check_output(("/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"),
                                       text=True)
        offset = 0
    elif sys.platform.startswith("linux"):
        boot = Path("/proc/sys/kernel/random/boot_id").read_text()
        offset = linux_monotonic_offset(Path("/proc/self"))
    else:
        raise ValueError("unsupported native clock")
    return {"hostname": socket.gethostname(), "boot": boot_id(boot.strip()),
            "monotonic_offset_ns": offset}


def monotonic_ns():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


def challenge(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{32}", value):
        raise ValueError("missing or invalid challenge")
    return value


def scheduler_rows(raw):
    rows = {}
    lines = raw.splitlines()
    for key in ("cpu", "procs_running", "procs_blocked"):
        matches = [line for line in lines if line.split(maxsplit=1)[:1] == [key]]
        fields = matches[0].split()[1:] if len(matches) == 1 else []
        # The eighth aggregate CPU counter is steal, measured in USER_HZ ticks.
        count_ok = len(fields) >= 8 if key == "cpu" else len(fields) == 1
        if count_ok and all(re.fullmatch(r"[0-9]+", field) for field in fields):
            rows[key] = matches[0]
        else:
            rows[key] = {"status": "UNKNOWN", "reason": f"missing, ambiguous or invalid {key} row"}
    return rows


def read_linux_pressure(proc):
    readings = {}
    try:
        ticks = os.sysconf("SC_CLK_TCK")
        if ticks <= 0:
            raise ValueError("unknown clock tick rate")
        readings["clk_tck"] = ticks
    except (OSError, ValueError) as exc:
        readings["clk_tck"] = {"status": "UNKNOWN", "reason": str(exc)}
    for source in ("stat", "pressure/cpu", "pressure/io", "net/dev", "diskstats"):
        try:
            raw = (proc / source).read_text(encoding="ascii")
            if not raw.strip():
                raise ValueError(f"empty /proc/{source}")
            readings[source] = scheduler_rows(raw) if source == "stat" else raw
        except (OSError, ValueError) as exc:
            readings[source] = {"status": "UNKNOWN", "reason": str(exc)}
    # /proc/net/dev describes the sampler's network namespace.
    try:
        readings["self/ns/net"] = os.readlink(proc / "self/ns/net")
    except OSError as exc:
        readings["self/ns/net"] = {"status": "UNKNOWN", "reason": str(exc)}
    return readings


def guest_pressure():
    if sys.platform.startswith("linux"):
        return read_linux_pressure(Path("/proc"))
    return {"status": "UNKNOWN", "reason": "requires Linux procfs"}


def stamp(nonce, linux_pressure=False):
    result = identity()
    lo = monotonic_ns()
    wall = time.time_ns()
    if linux_pressure:
        result["linux_pressure"] = guest_pressure()
    hi = monotonic_ns()
    result.update(challenge=challenge(nonce), lo_ns=lo, hi_ns=hi, wall_ns=wall)
    return result


def nanos(obj, key):
    value = obj.get(key)
    if type(value) is not int or value < 0:
        raise ValueError(f"invalid {key}")
    return value


def canonical_clock(obj):
    result = node(obj)
    if nanos(obj, "monotonic_offset_ns") != 0:
        raise ValueError("monotonic clock has a nonzero offset")
    result["monotonic_offset_ns"] = 0
    return result


def check_anchor(row):
    if not isinstance(row, dict):
        raise ValueError("missing clock sample")
    if row.get("status") == "UNKNOWN":
        raise ValueError("clock sample is marked UNKNOWN")
    canonical_clock(row.get("collector"))
    reply = row.get("stamp")
    canonical_clock(reply)
    if node(reply) != node(row.get("expected")):
        raise ValueError("stamp identity differs from the pinned guest")
    if challenge(row.get("challenge")) != reply.get("challenge"):
        raise ValueError("reply does not match this challenge")
    nanos(row, "wall_ns")
    nanos(reply, "wall_ns")
    if (nanos(row, "send_ns") > nanos(row, "receive_ns")
            or nanos(reply, "lo_ns") > nanos(reply, "hi_ns")):
        raise ValueError("inverted clock interval")


class MissingSample(ValueError):
    def __init__(self, attempt, reason):
        super().__init__(reason)
        self.row = dict(attempt, status="UNKNOWN", reason=reason)


def sample(expected, argv, timeout):
    if not argv:
        raise ValueError("a stamp transport command is required")
    attempt = {"collector": identity(), "expected": node(expected),
               "challenge": uuid.uuid4().hex}
    attempt["send_ns"] = monotonic_ns()
    attempt["wall_ns"] = time.time_ns()
    try:
        proc = subprocess.run(argv, input=attempt["challenge"] + "\n", stdout=subprocess.PIPE,
                              text=True, timeout=timeout)
        attempt["receive_ns"] = monotonic_ns()
        if proc.returncode:
            raise ValueError(f"stamp command exited with status {proc.returncode}")
        row = dict(attempt, stamp=decode(proc.stdout))
        check_anchor(row)
        return row
    except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
        if "receive_ns" not in attempt:
            attempt["receive_ns"] = monotonic_ns()
        reason = "stamp transport timed out" if isinstance(exc, subprocess.TimeoutExpired) else str(exc)
        raise MissingSample(attempt, reason) from exc


def receipt_bounds(entry, before, after):
    guest = node(entry, "_HOSTNAME", "_BOOT_ID")
    us = entry.get("__MONOTONIC_TIMESTAMP")
    if not isinstance(us, str) or not re.fullmatch(r"[0-9]+", us):
        raise ValueError("missing or invalid journal monotonic microseconds")
    event_lo = int(us) * 1000
    for row in (before, after):
        check_anchor(row)
        if node(row["stamp"]) != guest:
            raise ValueError("journal and stamp identities differ")
    collector = canonical_clock(before["collector"])
    if collector != canonical_clock(after["collector"]):
        raise ValueError("collector changed")
    if (before["challenge"] == after["challenge"]
            or before["receive_ns"] > after["send_ns"]):
        raise ValueError("samples are replayed or unordered")
    if (before["stamp"]["hi_ns"] >= event_lo
            or after["stamp"]["lo_ns"] <= event_lo + 999):
        raise ValueError("samples do not bracket the entire journal microsecond")
    # Only the two outer host times follow from causality under asymmetric delays.
    return {"collector": collector, "lower_ns": before["send_ns"],
            "upper_ns": after["receive_ns"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    guest = modes.add_parser("stamp")
    guest.add_argument("--linux-pressure", action="store_true",
                       help="also read guest scheduler, pressure, interface and disk counters")
    capture = modes.add_parser("sample")
    capture.add_argument("--timeout", type=int, default=10, help="transport timeout in seconds")
    capture.add_argument("hostname")
    capture.add_argument("boot")
    capture.add_argument("command", nargs=argparse.REMAINDER)
    bound = modes.add_parser("bound")
    bound.add_argument("before", type=Path)
    bound.add_argument("after", type=Path)
    args = parser.parse_args()
    if args.mode == "stamp":
        return stamp(sys.stdin.read().strip(), args.linux_pressure)
    if args.mode == "sample":
        cmd = args.command[1:] if args.command[:1] == ["--"] else args.command
        return sample(vars(args), cmd, args.timeout)
    return receipt_bounds(decode(sys.stdin.read()), decode(args.before.read_text()),
                          decode(args.after.read_text()))


if __name__ == "__main__":
    try:
        print(json.dumps(main()))
    except MissingSample as exc:
        print(json.dumps(exc.row))
        sys.exit(1)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        print(json.dumps({"status": "UNKNOWN", "reason": str(exc)}))
        sys.exit(1)

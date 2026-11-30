"""Capture a Linux lab mount or compare four saved observations of the same DATA filesystem."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import socket
import subprocess
from uuid import UUID


MOUNT = "/srv/pgrac-shared"
SYS_GFS2 = Path("/sys/fs/gfs2")
BOOT_ID = Path("/proc/sys/kernel/random/boot_id")


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("repeated field in mount evidence")
    return fields


def read_json(*argv):
    result = subprocess.run(argv, check=True, stdout=subprocess.PIPE, text=True,
                            env={"LC_ALL": "C", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin"}, timeout=10)
    return json.loads(result.stdout, object_pairs_hook=unique_fields)


def one(rows, source):
    if not isinstance(rows, list) or len(rows) != 1:
        raise ValueError(f"expected one {source}")
    return rows[0]


def mount_row():
    report = read_json("/usr/bin/findmnt", "--kernel", "--json", "--mountpoint", MOUNT,
                       "--output", "ID,TARGET,FSROOT,MAJ:MIN,FSTYPE,OPTIONS,UUID")
    return one(report["filesystems"], "mount record")


def check_table_name(table):
    if not re.fullmatch(r"[^/:\x00]+:[^/:\x00]+", table):
        raise ValueError("expected a cluster:filesystem locktable")


@contextmanager
def visible_mount():
    # O_PATH pins the mount visible at this pathname without opening DATA for I/O.
    fd = os.open(MOUNT, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        info = Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
        mount_id = one([line.split(":", 1)[1].strip() for line in info if line.startswith("mnt_id:")],
                       "mount ID for the open directory")
        dev = os.fstat(fd).st_dev
        yield {"id": mount_id, "maj:min": f"{os.major(dev)}:{os.minor(dev)}"}
    finally:
        os.close(fd)


def capture(table):
    check_table_name(table)
    with visible_mount() as opened:
        mount = mount_row()
        if str(mount["id"]) != opened["id"] or mount["maj:min"] != opened["maj:min"]:
            raise ValueError("findmnt row differs from the visible mount")
        disks = read_json("/usr/bin/lsblk", "--json", "--list", "--output", "MAJ:MIN,TYPE,WWN")
        disk = one([d for d in disks["blockdevices"] if d["maj:min"] == mount["maj:min"]],
                   "matching local block device")
        directory = SYS_GFS2 / table
        gfs2 = {name: (directory / name).read_text().strip() for name in ("id", "uuid", "withdraw")}
        for name in ("proto_name", "jid"):
            gfs2[name] = (directory / "lock_module" / name).read_text().strip()
        gfs2["table"] = table
        if mount != mount_row():
            raise ValueError("mount changed during capture")
        with visible_mount() as current:
            if current != opened:
                raise ValueError("visible mount changed during capture")
    return {"node": socket.gethostname(), "boot": BOOT_ID.read_text().strip(),
            "visible": opened, "mount": mount, "disk": disk, "gfs2": gfs2}


def canonical_uuid(value):
    if not isinstance(value, str):
        raise ValueError("missing UUID")
    parsed = UUID(value)
    if not parsed.int or str(parsed) != value.lower():
        raise ValueError("invalid or empty UUID")
    return str(parsed)


def check_mount(view, data_wwn, table):
    mount, disk, kernel = view["mount"], view["disk"], view["gfs2"]
    if (mount["target"] != MOUNT or mount["fsroot"] != "/" or mount["fstype"] != "gfs2"
            or not re.fullmatch(r"[1-9][0-9]*", str(mount["id"]))):
        raise ValueError("expected the exact GFS2 root mount and its kernel mount ID")
    if view["visible"] != {"id": str(mount["id"]), "maj:min": mount["maj:min"]}:
        raise ValueError("saved mount row differs from the open directory")
    options = set(mount["options"].split(","))
    if "rw" not in options or options & {"ro", "localflocks", "lock_nolock", "spectator", "meta"}:
        raise ValueError("expected a writable GFS2 data mount with distributed locks")
    for key, expected in (("lockproto", "lock_dlm"), ("locktable", table)):
        if any(opt.startswith(key + "=") and opt != f"{key}={expected}" for opt in options):
            raise ValueError(f"mount option {key} disagrees with the expected lock configuration")
    device = mount["maj:min"]
    if (not re.fullmatch(r"[1-9][0-9]*:[0-9]+", device) or disk["maj:min"] != device
            or kernel["id"] != device or disk["type"] != "disk" or disk["wwn"] != data_wwn):
        raise ValueError("GFS2 mount and locktable must identify the inventoried whole DATA disk")
    fs_uuid = canonical_uuid(mount["uuid"])
    if (canonical_uuid(kernel["uuid"]) != fs_uuid or kernel["table"] != table
            or kernel["proto_name"] != "lock_dlm" or kernel["withdraw"] != "0"):
        raise ValueError("GFS2 kernel object disagrees or is withdrawing")
    if not re.fullmatch(r"[0-9]+", kernel["jid"]) or int(kernel["jid"]) > 2**31 - 1:
        raise ValueError("expected an assigned GFS2 journal")
    return fs_uuid, int(kernel["jid"])


def compare(views, members, data_wwn, table, fs_uuid):
    check_table_name(table)
    if not re.fullmatch(r"0x6[0-9a-f]{31}", data_wwn):
        raise ValueError("expected the independently inventoried DATA NAA-6 WWN")
    roster = {}
    for member in members:
        name, _, boot = member.partition("=")
        if not name or name in roster:
            raise ValueError("expected distinct hostnames from the inventory")
        roster[name] = canonical_uuid(boot)
    if len(views) != 4 or len(set(roster.values())) != 4 or len(roster) != 4:
        raise ValueError("expected four members and four distinct inventory boots")
    if {v["node"]: canonical_uuid(v["boot"]) for v in views} != roster:
        raise ValueError("captured hosts or boots differ from the inventory")
    expected_uuid = canonical_uuid(fs_uuid)
    journals = set()
    for view in views:
        observed_uuid, journal = check_mount(view, data_wwn, table)
        if observed_uuid != expected_uuid:
            raise ValueError("observed filesystem UUID differs from the formatted DATA filesystem")
        journals.add(journal)
    if journals != {0, 1, 2, 3}:
        raise ValueError("expected the four formatted DATA journals 0 through 3")
    return expected_uuid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    sample = modes.add_parser("capture", help="emit a read-only observation on one Linux lab guest")
    sample.add_argument("--locktable", required=True)
    check = modes.add_parser("compare", help="compare four separately captured observations")
    check.add_argument("--locktable", required=True)
    check.add_argument("--data-wwn", required=True)
    check.add_argument("--fs-uuid", required=True, help="UUID recorded for the formatted DATA filesystem")
    check.add_argument("--members", nargs=4, required=True, metavar="HOST=BOOT_UUID",
                       help="Linux hostnames and boot IDs from the current lab inventory")
    check.add_argument("observations", nargs=4, type=Path)
    args = parser.parse_args()
    try:
        if args.mode == "capture":
            print(json.dumps(capture(args.locktable)))
        else:
            views = [json.loads(path.read_text(), object_pairs_hook=unique_fields) for path in args.observations]
            fs_uuid = compare(views, args.members, args.data_wwn, args.locktable, args.fs_uuid)
            print(f"Four mount observations agree on DATA {args.data_wwn}, UUID {fs_uuid}, "
                  f"lock_dlm {args.locktable} and four distinct journals")
    except (AttributeError, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"GFS2 mount observation refused: {error}\n")


if __name__ == "__main__":
    main()

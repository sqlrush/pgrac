"""Read the node3 denied writer and node0 surviving writer from the four-node lab test.

Supply the scratch route and serial independently from the storage layout. This
reports the writers' syscalls only. Run provenance, the drain, power observations
and provider receipts are verified separately by their respective owners.
"""

import argparse
import errno
import json
from pathlib import Path
import uuid

from lio_writer_probe import OFFSET, PAGE, check_request


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate writer field")
    return fields


def writer_identity(identity, node, route, serial):
    if not isinstance(identity, dict):
        raise ValueError("missing writer identity")
    if (identity.get("hostname") != f"lima-pgrac-lab4-node{node}"
            or identity.get("route") != route or identity.get("serial") != serial
            or identity.get("open_flags") != "O_RDWR|O_DIRECT|O_DSYNC|O_NOFOLLOW|O_CLOEXEC"):
        raise ValueError("writer guest, scratch route, serial or open flags differ")
    device = identity.get("device")
    boot = identity.get("boot_id")
    if (not isinstance(device, str) or not device.startswith("/dev/") or device == "/dev/"
            or not isinstance(boot, str) or str(uuid.UUID(boot)) != boot or not uuid.UUID(boot).int):
        raise ValueError("missing writer device or boot identity")
    for key, minimum in (("pid", 1), ("start_ticks", 1), ("major", 1), ("minor", 0), ("inode", 1)):
        value = identity.get(key)
        if type(value) is not int or value < minimum:
            raise ValueError(f"invalid writer {key}")
    return identity


def read_writer(directory, node, route, serial, denied):
    full_write = {"bytes": PAGE, "offset": OFFSET}
    expected = [{"event": "READY", "sequence": 0, **full_write}]
    if denied:
        expected.append({"event": "IO_ERROR", "sequence": 1, "operation": "pwrite",
                         "errno": errno.EIO})
    else:
        expected.extend([{"event": "WROTE", "sequence": 1, **full_write}, {"event": "CLOSED"}])

    original = None
    last_time = 0
    with (directory / f"node{node}-writer.jsonl").open(encoding="utf-8") as stream:
        for required in expected:
            row = json.loads(stream.readline(), object_pairs_hook=unique_fields)
            if not isinstance(row, dict) or row.keys() != required.keys() | {
                    "identity", "monotonic_ns", "realtime_ns"}:
                raise ValueError(f"unexpected fields for node{node} {required['event']}")
            for key, value in required.items():
                if type(row[key]) is not type(value) or row[key] != value:
                    raise ValueError(f"node{node} {required['event']} has unexpected {key}")
            identity = writer_identity(row["identity"], node, route, serial)
            if original is None:
                original = identity
            elif identity != original:
                raise ValueError(f"node{node} writer or device changed")
            timestamp = row["monotonic_ns"]
            if type(timestamp) is not int or timestamp <= 0 or timestamp < last_time:
                raise ValueError(f"node{node} writer sequence has inconsistent local times")
            last_time = timestamp
        if stream.read(1):
            raise ValueError(f"node{node} has an extra writer event")
    return original["boot_id"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--route", required=True)
    parser.add_argument("--serial", required=True)
    args = parser.parse_args()
    try:
        check_request(args.route, args.serial)
        victim_boot = read_writer(args.directory, 3, args.route, args.serial, denied=True)
        survivor_boot = read_writer(args.directory, 0, args.route, args.serial, denied=False)
        if victim_boot == survivor_boot:
            raise ValueError("two distinct guest boots required")
    except (OSError, ValueError) as error:
        parser.exit(1, f"scratch-writer readback refused: {error}\n")

    print("node3 pwrite EIO")
    print(f"node0 pwrite {PAGE} bytes and fsync succeeded")


if __name__ == "__main__":
    main()

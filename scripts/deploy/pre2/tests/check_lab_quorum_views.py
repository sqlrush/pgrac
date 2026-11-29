"""Compare four captured Corosync views with an independently supplied IPv4 roster.

Capture LC_ALL=C corosync-quorumtool -s, corosync-qdevice-tool -s, and
corosync-cmapctl as quorumN.txt, qdeviceN.txt, and cmapN.txt on each guest.
N is the database node number. This offline check reports the observed node ID
mapping. Live command success, collection provenance, and fencing are separate.
For database-account IPC also capture db-quorumN.json on each guest using
sudo -u pgrac python3 -I capture_lab_db_quorum.py and supply --db-ids UID GID.
For the witness check, collect LC_ALL=C corosync-qnetd-tool -s and -l -v on
the storage guest as qnetd-status.txt and qnetd-clients.txt and use --witness-tls.
For DLM placement capture LC_ALL=C crm_mon --one-shot --inactive
--output-as=xml on each database guest as pacemakerN.xml and use --dlm-nodes.
"""

import argparse
from ipaddress import IPv4Address, IPv6Address, ip_address
import json
from pathlib import Path
import re


def field(report, label):
    matches = re.findall(r"^" + re.escape(label) + r":[ \t]*([^\n]*)$", report, re.MULTILINE)
    if len(matches) != 1 or not matches[0].strip():
        raise ValueError(f"missing or repeated {label}")
    return matches[0].strip()


def node_id(value):
    if not re.fullmatch(r"[1-9][0-9]{0,9}", value) or int(value) >= 1 << 32:
        raise ValueError("invalid Corosync node ID")
    return int(value)


def cmap_members(report, cluster, witness):
    values = {}
    for line in report.splitlines():
        key, _, rest = line.partition(" ")
        # Tracking is chosen at startup. Its runtime key survives a configuration reload.
        if key == "runtime.votequorum.ev_tracking_barrier":
            raise ValueError(f"unexpected CMAP key {key}")
        if (key.startswith(("nodelist.node.", "quorum.")) or
                key in ("totem.cluster_name", "runtime.votequorum.this_node_id",
                        "runtime.votequorum.two_node", "runtime.votequorum.qdevice_can_operate")):
            if key in values:
                raise ValueError(f"repeated CMAP key {key}")
            values[key] = rest
    for key, expected in (("totem.cluster_name", cluster), ("quorum.provider", "corosync_votequorum"),
                          ("quorum.device.model", "net"), ("quorum.device.net.algorithm", "lms"),
                          ("quorum.device.net.tls", "required"), ("quorum.device.net.host", witness)):
        if values.get(key) != f"(str) = {expected}":
            raise ValueError(f"CMAP mismatch for {key}")
    if "quorum.device.votes" in values or "quorum.expected_votes" in values:
        raise ValueError("explicit quorum vote totals")
    for key in ("quorum.two_node", "quorum.auto_tie_breaker", "quorum.last_man_standing"):
        if key in values and values[key] not in ("(u8) = 0", "(u32) = 0"):
            raise ValueError(f"unexpected CMAP setting for {key}")
    for key in ("quorum.allow_downscale", "quorum.expected_votes_tracking"):
        if key in values and values[key] != "(u8) = 0":
            raise ValueError(f"unexpected CMAP setting for {key}")
    for key, bit in (("runtime.votequorum.two_node", 0), ("runtime.votequorum.qdevice_can_operate", 1)):
        if values.get(key) != f"(u8) = {bit}":
            raise ValueError(f"CMAP mismatch for {key}")

    def value(key, kind):
        prefix = f"({kind}) = "
        raw = values.get(key, "")
        if not raw.startswith(prefix):
            raise ValueError(f"missing or mistyped CMAP key {key}")
        return raw[len(prefix):]

    slots = {key.split(".")[2] for key in values if key.startswith("nodelist.node.")}
    if slots != {"0", "1", "2", "3"}:
        raise ValueError("CMAP must describe four members")
    members = {}
    for slot in sorted(slots):
        key = f"nodelist.node.{slot}."
        votes = values.get(key + "quorum_votes")
        if votes is not None and votes not in ("(u8) = 1", "(u32) = 1"):
            raise ValueError(f"unexpected votes for slot {slot}")
        address = value(key + "ring0_addr", "str")
        member = node_id(value(key + "nodeid", "u32"))
        if address in members or member in members.values():
            raise ValueError("duplicate CMAP address or node ID")
        members[address] = member
    return members, node_id(value("runtime.votequorum.this_node_id", "u32"))


def check_vote_rows(report, members, local):
    # Node names may be empty. The local marker belongs to one member row.
    tables = re.split(r"^[ \t]*Nodeid[ \t]+Votes[ \t]+Qdevice[ \t]+Name[ \t]*$",
                      report, flags=re.MULTILINE)
    if len(tables) != 2:
        raise ValueError("missing or repeated votequorum membership table")
    seen, marked = [], []
    witness_rows = 0
    for line in tables[1].strip().splitlines():
        columns = line.split()
        if columns == ["0", "3", "Qdevice"]:
            witness_rows += 1
        elif len(columns) >= 3 and columns[1:3] == ["1", "A,V,NMW"]:
            member = node_id(columns[0])
            seen.append(member)
            if columns[-1] == "(local)":
                marked.append(member)
        else:
            raise ValueError("unexpected votequorum membership row")
    if sorted(seen) != sorted(members) or marked != [local] or witness_rows != 1:
        raise ValueError("votequorum members or local marker disagree with CMAP")


def check_device_members(report, members):
    sections = re.split(r"^Configured node list:[ \t]*$", report, flags=re.MULTILINE)
    if len(sections) != 2:
        raise ValueError("missing or repeated qdevice configured node list")
    block = sections[1].partition("Membership node list:")[0]
    configured = {}
    for line in block.strip().splitlines():
        row = re.fullmatch(r"[ \t]*([0-3])[ \t]+Node ID = ([0-9]+)[ \t]*", line)
        if not row or row[1] in configured:
            raise ValueError("invalid qdevice configuration row")
        configured[row[1]] = node_id(row[2])
    active = [node_id(x.strip()) for x in field(report, "Membership node list").split(",")]
    if sorted(configured.values()) != sorted(members) or sorted(active) != sorted(members):
        raise ValueError("qdevice configured or active membership disagrees with CMAP")


def quorum_ring(report, members, local):
    ring = field(report, "Ring ID")
    # Corosync prints both Ring ID components in hex, even in decimal node display mode.
    parts = re.fullmatch(r"([0-9a-f]{1,8})\.([0-9a-f]{1,16})", ring)
    if not parts or int(parts[1], 16) not in members:
        raise ValueError("invalid votequorum ring")
    for key, expected in (("Quorum provider", "corosync_votequorum"), ("Nodes", "4"),
                          ("Quorate", "Yes"), ("Node ID", str(local)), ("Expected votes", "7"),
                          ("Total votes", "7"), ("Quorum", "4")):
        if field(report, key) != expected:
            raise ValueError(f"votequorum {key} mismatch for member {local}")
    check_vote_rows(report, members, local)
    return ring


def check_views(views, addresses, cluster, witness):
    if (len(views) != 4 or len(addresses) != 4 or not cluster or
            len({IPv4Address(address) for address in (*addresses, witness)}) != 5):
        raise ValueError("supply four guest addresses and a separate qnetd address")
    first_members = first_ring = None
    result = []
    for slot, (quorum, device, cmap) in enumerate(views):
        members, local = cmap_members(cmap, cluster, witness)
        if (set(members) != set(addresses) or members[addresses[slot]] != local or
                (first_members is not None and first_members != members)):
            raise ValueError(f"CMAP roster or local address mismatch for guest {slot}")
        ring = quorum_ring(quorum, members.values(), local)
        if first_ring is not None and first_ring != ring:
            raise ValueError("four guest reports must cover the same ring")
        for key, expected in (("Node ID", str(local)), ("Cluster name", cluster),
                              ("Model", "Net"), ("Algorithm", "LMS"), ("State", "Connected"),
                              ("QNetd host", f"{witness}:5403")):
            if field(device, key) != expected:
                raise ValueError(f"qdevice {key} mismatch for guest {slot}")
        check_device_members(device, members.values())
        first_members, first_ring = members, ring
        result.append(local)
    return tuple(result)


def check_db_read(report, uid, gid, members, local, cluster, ring):
    if (not isinstance(report, dict) or report.keys() != {"uid", "gid", "cluster", "local", "quorum"}
            or type(report["uid"]) is not int or type(report["gid"]) is not int
            or (report["uid"], report["gid"]) != (uid, gid) or min(uid, gid) <= 0):
        raise ValueError(f"database account mismatch for member {local}")
    if (report["cluster"] != f"totem.cluster_name (str) = {cluster}\n"
            or report["local"] != f"runtime.votequorum.this_node_id (u32) = {local}\n"):
        raise ValueError(f"database CMAP read mismatch for member {local}")
    if not isinstance(report["quorum"], str) or quorum_ring(report["quorum"], members, local) != ring:
        raise ValueError(f"database votequorum read mismatch for member {local}")


def check_witness_tls(status, listing, witness, cluster, ring, members):
    for label, expected in (("QNetd address", f"{witness}:5403"),
                            ("TLS", "Required (client certificate required)"),
                            ("Connected clients", "4"), ("Connected clusters", "1")):
        if field(status, label) != expected:
            raise ValueError(f"qnetd status mismatch for {label}")

    # qnetd-tool -l -v prints a cluster header, then one indented block per client.
    lines = iter(listing.splitlines())
    if next(lines, None) != f'Cluster "{cluster}":':
        raise ValueError("wrong or missing qnetd cluster")
    options = {}
    clients = {}
    section = options
    for line in lines:
        if not line.strip():
            continue
        node = re.fullmatch(r"    Node ID ([0-9]+):", line)
        if node:
            member = node_id(node[1])
            if member not in members or member in clients:
                raise ValueError("unexpected or repeated qnetd client")
            section = clients[member] = {}
            continue
        indent = "    " if section is options else "        "
        # Only accept a field at the current native indentation level.
        row = re.fullmatch(indent + r"([A-Za-z][A-Za-z -]*):[ \t]*(.+)", line)
        if not row or row[1] in section:
            raise ValueError("malformed or repeated qnetd listing field")
        section[row[1]] = row[2].strip()
    if options.get("Algorithm") != "LMS" or clients.keys() != members.keys():
        raise ValueError("qnetd algorithm or client roster mismatch")

    for member, data in clients.items():
        if (data.get("TLS active") != "Yes (client certificate verified)" or
                data.get("Ring ID") != ring):
            raise ValueError(f"qnetd certificate or ring mismatch for member {member}")
        for label in ("Configured node list", "Membership node list"):
            ids = [node_id(x.strip()) for x in data.get(label, "").split(",")]
            if sorted(ids) != sorted(members):
                raise ValueError(f"qnetd {label} mismatch for member {member}")
        host, _, port = data.get("Client address", "").rpartition(":")
        address = ip_address(host)
        if isinstance(address, IPv6Address):
            address = address.ipv4_mapped
        if (str(address) != members[member] or not re.fullmatch(r"[1-9][0-9]{0,4}", port)
                or int(port) > 65535):
            raise ValueError(f"qnetd client endpoint mismatch for member {member}")


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("repeated field in database-account capture")
    return fields


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--addresses", required=True, nargs=4, metavar="IP")
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--qnetd", required=True, metavar="IP")
    parser.add_argument("--db-ids", nargs=2, type=int, metavar=("UID", "GID"),
                        help="also require four IPC captures from this database UID and primary GID")
    parser.add_argument("--witness-tls", action="store_true",
                        help="require qnetd to report a verified client certificate for each member")
    parser.add_argument("--dlm-nodes", nargs=4, metavar="NAME",
                        help="verify the Started DLM clone on these Pacemaker names in address order")
    args = parser.parse_args()
    try:
        views = [tuple((args.directory / f"{name}{i}.txt").read_text(encoding="utf-8")
                       for name in ("quorum", "qdevice", "cmap")) for i in range(4)]
        ids = check_views(views, args.addresses, args.cluster, args.qnetd)
        if args.dlm_nodes:
            from check_lab_dlm_status import check_dlm_views
            check_dlm_views(args.directory, args.dlm_nodes, ids)
        ring = field(views[0][0], "Ring ID")
        if args.witness_tls:
            status = (args.directory / "qnetd-status.txt").read_text(encoding="utf-8")
            listing = (args.directory / "qnetd-clients.txt").read_text(encoding="utf-8")
            check_witness_tls(status, listing, args.qnetd, args.cluster, ring,
                              dict(zip(ids, args.addresses)))
        if args.db_ids:
            for slot, member in enumerate(ids):
                path = args.directory / f"db-quorum{slot}.json"
                report = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)
                check_db_read(report, *args.db_ids, ids, member, args.cluster, ring)
    except (OSError, ValueError) as error:
        parser.exit(1, f"quorum views refused: {error}\n")
    db = f" db_uid={args.db_ids[0]} db_gid={args.db_ids[1]}" if args.db_ids else ""
    tls = " qnetd_cert=verified" if args.witness_tls else ""
    for i, (address, member) in enumerate(zip(args.addresses, ids)):
        dlm = f" dlm_started={args.dlm_nodes[i]}" if args.dlm_nodes else ""
        print(f"node{i} {address} corosync_id={member}{db}{tls}{dlm}")


if __name__ == "__main__":
    main()

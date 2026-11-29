"""Check the four-node lab profile in a pcs-generated corosync.conf before startup.

Run with the pcs 0.11 Python library. Supply the intended guest names and ring0
addresses independently, in database order. Output describes configuration only.
"""

import argparse
from ipaddress import IPv4Address
from pathlib import Path

from pcs.lib.corosync.config_parser import Parser, verify_section
from pcs.lib.interface.config import ParserErrorException

from check_lab_quorum_views import node_id


def section(parent, name):
    matches = parent.get_sections(name)
    if len(matches) != 1:
        raise ValueError(f"expected one {name} section")
    return matches[0]


def setting(parent, name, optional=False):
    attrs = parent.get_attributes(name)
    if optional and not attrs:
        return None
    if len(attrs) != 1 or not attrs[0][1]:
        raise ValueError(f"missing or repeated {parent.name}.{name}")
    return attrs[0][1]


def expect(parent, name, value, optional=False):
    actual = setting(parent, name, optional)
    if actual is not None and actual != value:
        raise ValueError(f"unexpected {parent.name}.{name}")


def check_config(raw, members, cluster, qnetd):
    roster = {}
    for member in members:
        name, sep, address = member.partition("=")
        if not sep or not name or name in roster:
            raise ValueError("invalid or repeated member name")
        roster[name] = str(IPv4Address(address))
    if len(roster) != 4 or len({str(IPv4Address(qnetd)), *roster.values()}) != 5:
        raise ValueError("supply four distinct member addresses and a separate qnetd address")
    try:
        root = Parser.parse(raw)
    except ParserErrorException as error:
        raise ValueError(f"invalid corosync.conf syntax ({type(error).__name__})") from error

    if any(verify_section(root)):
        raise ValueError("invalid pcs section or attribute syntax")

    totem = section(root, "totem")
    expect(totem, "cluster_name", cluster)
    expect(totem, "transport", "knet")
    quorum = section(root, "quorum")
    expect(quorum, "provider", "corosync_votequorum")
    device = section(quorum, "device")
    for parent, key in ((quorum, "expected_votes"), (device, "votes")):
        if parent.get_attributes(key):
            raise ValueError(f"explicit {parent.name}.{key}")
    # With tracking enabled the expected votes may depend on a previous run.
    for key in ("two_node", "auto_tie_breaker", "last_man_standing",
                "allow_downscale", "expected_votes_tracking"):
        expect(quorum, key, "0", optional=True)
    expect(device, "model", "net")
    net = section(device, "net")
    expect(net, "host", qnetd)
    expect(net, "algorithm", "lms")
    expect(net, "tls", "required")
    expect(net, "port", "5403", optional=True)

    nodes = section(root, "nodelist").get_sections("node")
    if len(nodes) != 4:
        raise ValueError("expected four configured nodes")
    ids = {}
    for node in nodes:
        name = setting(node, "name")
        if name not in roster or name in ids:
            raise ValueError("unknown or repeated member name")
        expect(node, "ring0_addr", roster[name])
        expect(node, "quorum_votes", "1", optional=True)
        member_id = node_id(setting(node, "nodeid"))
        if member_id >= 65536:
            raise ValueError("Corosync node ID exceeds the knet limit")
        if member_id in ids.values():
            raise ValueError("repeated Corosync node ID")
        ids[name] = member_id
    return [(name, addr, ids[name]) for name, addr in roster.items()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--qnetd", required=True, metavar="IP")
    parser.add_argument("--members", required=True, nargs=4, metavar="NAME=IP")
    args = parser.parse_args()
    try:
        rows = check_config(args.file.read_bytes(), args.members, args.cluster, args.qnetd)
    except (OSError, ValueError) as error:
        parser.exit(1, f"quorum configuration refused: {error}\n")
    for name, addr, member_id in rows:
        print(f"configured {name}={addr} corosync_id={member_id}")


if __name__ == "__main__":
    main()

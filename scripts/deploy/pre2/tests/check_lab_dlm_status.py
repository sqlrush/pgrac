"""Read the installed Pacemaker's report of the lab DLM clone on the four members."""

from xml.etree import ElementTree as ET


def one(parent, path):
    found = parent.findall(path)
    if len(found) != 1:
        raise ValueError(f"expected one {path} in Pacemaker {parent.tag}")
    return found[0]


def require_attributes(element, expected):
    for key, value in expected.items():
        if element.get(key) != value:
            raise ValueError(f"unexpected Pacemaker {element.tag} {key} for {element.get('id', element.tag)}")


def identity(node):
    return node.get("name"), node.get("id")


def check_status(path, roster, local):
    try:
        report = ET.parse(path).getroot()
    except ET.ParseError as error:
        raise ValueError(f"invalid Pacemaker XML: {error}") from error
    if report.tag != "pacemaker-result":
        raise ValueError("expected a Pacemaker result")
    require_attributes(one(report, "status"), {"code": "0"})
    summary = one(report, "summary")
    require_attributes(one(summary, "last_update"), {"origin": local})
    require_attributes(one(summary, "stack"), {"type": "corosync"})
    require_attributes(one(summary, "nodes_configured"), {"number": "4"})
    dc = one(summary, "current_dc")
    require_attributes(dc, {"present": "true", "with_quorum": "true"})
    require_attributes(one(summary, "cluster_options"),
                       {"stonith-enabled": "true", "no-quorum-policy": "freeze",
                        "maintenance-mode": "false", "stop-all-resources": "false"})

    nodes = one(report, "nodes").findall("node")
    if len(nodes) != 4 or {identity(node) for node in nodes} != roster or identity(dc) not in roster:
        raise ValueError("Pacemaker members or coordinator disagree with the four-node roster")
    for node in nodes:
        require_attributes(node, {"type": "member", "online": "true", "standby": "false",
                                  "standby_onfail": "false", "pending": "false", "unclean": "false",
                                  "maintenance": "false", "shutdown": "false",
                                  "is_dc": "true" if identity(node) == identity(dc) else "false"})

    clone = one(one(report, "resources"), "clone[@id='pre2-locking-clone']")
    healthy = {"managed": "true", "maintenance": "false", "failed": "false", "failure_ignored": "false"}
    require_attributes(clone, {**healthy, "multi_state": "false", "unique": "false", "disabled": "false"})
    if clone.get("target_role", "Started").lower() != "started":
        raise ValueError("DLM clone is scheduled out of the Started role")
    placed = set()
    for instance in clone:
        if instance.tag != "resource":
            raise ValueError("unexpected child of the DLM clone")
        require_attributes(instance, {**healthy, "id": "pre2-dlm",
                                      "role": "Started", "active": "true", "orphaned": "false",
                                      "blocked": "false", "nodes_running_on": "1"})
        # Pacemaker 2.1 can be built with the 2.0 provider separator.
        if instance.get("resource_agent") not in ("ocf:pacemaker:controld", "ocf::pacemaker:controld"):
            raise ValueError("DLM instance has the wrong resource agent")
        if instance.get("target_role", "Started").lower() != "started":
            raise ValueError("DLM instance is scheduled out of the Started role")
        placed.add(identity(one(instance, "node")))
    if len(clone) != 4 or placed != roster:
        raise ValueError("DLM must be Started once on each of the four members")
    return identity(dc)


def check_dlm_views(directory, names, ids):
    if len(set(names)) != 4 or not all(name.strip() for name in names):
        raise ValueError("supply four distinct Pacemaker node names in Corosync roster order")
    roster = set(zip(names, map(str, ids)))
    coordinators = set()
    for slot, local in enumerate(names):
        path = directory / f"pacemaker{slot}.xml"
        try:
            coordinators.add(check_status(path, roster, local))
        except ValueError as error:
            raise ValueError(f"{path.name}: {error}") from error
    if len(coordinators) != 1:
        raise ValueError("four Pacemaker reports disagree about the coordinator")

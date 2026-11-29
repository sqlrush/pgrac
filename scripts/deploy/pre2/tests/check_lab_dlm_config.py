"""Check the lab DLM and optional GFS2 declarations in a saved CIB resources section.

Use check_lab_quorum_views.py --dlm-nodes for live placement. This file check
does not connect to Pacemaker or exercise a fence device.
"""

import argparse
import re
from xml.etree import ElementTree as ET

from check_lab_dlm_status import one, require_attributes


FILESYSTEM_PARAMETERS = {"device", "directory", "fstype", "options"}


def interval_ms(value):
    """Normalize the integer intervals used by pcs and Pacemaker's PT…S form."""
    seconds = re.fullmatch(r"PT([0-9]+)S", value)
    if seconds:
        return int(seconds[1]) * 1000
    # crm_get_msec() skips only these ASCII whitespace characters.
    match = re.fullmatch(r"([0-9]+)[ \t\n\r\f]*([a-z]*)", value.strip(" \t\n\r\f").lower())
    if match:
        number, unit = int(match[1]), match[2]
        if unit in ("us", "usec"):
            return number // 1000
        if unit in ("ms", "msec"):
            return number
        if unit in ("", "s", "sec", "second", "seconds"):
            return number * 1000
        if unit in ("m", "min", "minute", "minutes"):
            return number * 60000
        if unit in ("h", "hr", "hour", "hours"):
            return number * 3600000
    raise ValueError(f"unsupported monitor interval {value!r}")


def check_clone(resources, clone_id, primitive_attributes, interval):
    if resources.tag != "resources":
        raise ValueError("expected the CIB resources section")
    clone = one(resources, f"clone[@id='{clone_id}']")
    primitive = one(clone, "primitive")
    require_attributes(primitive, primitive_attributes)
    if "template" in primitive.attrib:
        raise ValueError(f"expected an explicit primitive in {clone_id}")

    values = []
    for meta in clone.findall("meta_attributes"):
        if "id-ref" in meta.attrib or meta.find("nvpair[@id-ref]") is not None:
            raise ValueError("cannot resolve referenced clone settings")
        for pair in meta.findall("nvpair[@name='interleave']"):
            if meta.find("rule") is not None:
                raise ValueError("conditional interleave setting")
            values.append(pair.get("value", "").lower())
    if len(values) != 1 or values[0] not in ("true", "1", "yes", "y", "on"):
        raise ValueError("expected one explicit interleave=true setting")

    operations = one(primitive, "operations")
    if "id-ref" in operations.attrib:
        raise ValueError("cannot resolve referenced resource operations")
    # Pacemaker keys operations by name and interval in milliseconds.
    matches = [op for op in operations.findall("op")
               if op.get("name", "").lower() == "monitor"
               and interval_ms(op.get("interval", "")) == interval * 1000]
    if len(matches) != 1:
        raise ValueError(f"expected one {interval}s monitor for {primitive.get('id')}")
    monitor = matches[0]
    if (monitor.get("name") != "monitor" or not monitor.get("id", "").strip()
            or monitor.get("on-fail") != "fence"
            or monitor.get("enabled", "true").lower() not in ("true", "1")
            or monitor.get("role", "Started") != "Started"):
        raise ValueError(f"expected an enabled {interval}s Started monitor with explicit on-fail=fence")
    return clone, primitive


def check_resources(resources):
    check_clone(resources, "pre2-locking-clone",
                {"id": "pre2-dlm", "class": "ocf", "provider": "pacemaker", "type": "controld"}, 30)


def filesystem_parameters(element):
    params = {}
    for group in element.findall("instance_attributes"):
        if "id-ref" in group.attrib or group.find("nvpair[@id-ref]") is not None:
            raise ValueError("cannot resolve referenced Filesystem parameters")
        for pair in group.findall("nvpair"):
            name = pair.get("name")
            if name in FILESYSTEM_PARAMETERS:
                if name in params or group.find("rule") is not None:
                    raise ValueError(f"ambiguous or conditional Filesystem {name}")
                params[name] = pair.get("value", "")
    return params


def check_mount_parameters(params, data_wwn):
    if params.keys() != FILESYSTEM_PARAMETERS:
        raise ValueError("expected direct Filesystem device, directory, fstype and options")
    device_links = {"/dev/disk/by-id/wwn-" + data_wwn, "/dev/disk/by-id/scsi-3" + data_wwn[2:]}
    if params["device"] not in device_links:
        raise ValueError("Filesystem device differs from the expected whole DATA LUN")
    if params["directory"] != "/srv/pgrac-shared" or params["fstype"] != "gfs2":
        raise ValueError("expected GFS2 mounted at /srv/pgrac-shared")
    options = set(params["options"].split(","))
    if options - {"rw"} != {"noatime", "rgrplvb"}:
        raise ValueError("mount options differ from the lab noatime,rgrplvb recipe")


def check_filesystem(resources, data_wwn):
    # Match the complete NAA of the independently inventoried lab DATA LUN.
    if not re.fullmatch(r"0x6[0-9a-f]{31}", data_wwn):
        raise ValueError("expected the full DATA LUN NAA-6 WWN from lsblk")
    clone, fs = check_clone(resources, "pre2-data-fs-clone",
                            {"id": "pre2-data-fs", "class": "ocf", "provider": "heartbeat",
                             "type": "Filesystem"}, 10)
    # The parent normally supplies only missing values, but #default removes a child value.
    if any(value.lower() == "#default" for value in filesystem_parameters(clone).values()):
        raise ValueError("clone resets a declared Filesystem parameter")
    params = filesystem_parameters(fs)
    check_mount_parameters(params, data_wwn)
    # Pacemaker supplies per-operation instance parameters before resource defaults.
    for op in fs.findall("operations/op"):
        overrides = filesystem_parameters(op)
        if overrides:
            check_mount_parameters({**params, **overrides}, data_wwn)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("resources", help="XML exported by cibadmin --query --scope resources")
    parser.add_argument("--data-wwn", help="also check the lab Filesystem against the independently "
                        "verified DATA NAA-6 WWN (lsblk format) and the documented mount recipe")
    args = parser.parse_args()
    try:
        resources = ET.parse(args.resources).getroot()
        check_resources(resources)
        if args.data_wwn is not None:
            check_filesystem(resources, args.data_wwn)
    except (ET.ParseError, OSError, ValueError) as error:
        label = "DLM configuration" if args.data_wwn is None else "DLM/GFS2 configuration"
        parser.exit(1, f"{label} refused: {error}\n")
    print("pre2-locking-clone: pre2-dlm monitor=30s on-fail=fence interleave=true")
    if args.data_wwn is not None:
        print(f"pre2-data-fs: DATA {args.data_wwn} gfs2 /srv/pgrac-shared monitor=10s on-fail=fence")


if __name__ == "__main__":
    main()

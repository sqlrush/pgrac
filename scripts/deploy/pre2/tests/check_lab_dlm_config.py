"""Check explicit DLM declarations in a saved cibadmin --query --scope resources.

Use check_lab_quorum_views.py --dlm-nodes for live placement. This file check
does not connect to Pacemaker or exercise a fence device.
"""

import argparse
import re
from xml.etree import ElementTree as ET

from check_lab_dlm_status import one, require_attributes


def interval_ms(value):
    """Normalize the integer intervals used by pcs and Pacemaker's PT…S form."""
    seconds = re.fullmatch(r"PT([0-9]+)S", value)
    if seconds:
        return int(seconds[1]) * 1000
    match = re.fullmatch(r"([0-9]+)\s*([a-z]*)", value.strip().lower())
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
    raise ValueError(f"unsupported DLM monitor interval {value!r}")


def check_resources(resources):
    if resources.tag != "resources":
        raise ValueError("expected the CIB resources section")
    clone = one(resources, "clone[@id='pre2-locking-clone']")
    dlm = one(clone, "primitive")
    require_attributes(dlm, {"id": "pre2-dlm", "class": "ocf",
                             "provider": "pacemaker", "type": "controld"})
    if dlm.get("template") is not None:
        raise ValueError("expected an explicit DLM primitive")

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

    operations = one(dlm, "operations")
    if "id-ref" in operations.attrib:
        raise ValueError("cannot resolve referenced DLM operations")
    # Pacemaker keys operations by name and interval in milliseconds.
    matches = [op for op in operations.findall("op[@name='monitor']")
               if interval_ms(op.get("interval", "")) == 30000]
    if len(matches) != 1:
        raise ValueError("expected one 30s DLM monitor")
    monitor = matches[0]
    if (not monitor.get("id", "").strip()
            or monitor.get("on-fail") != "fence"
            or monitor.get("enabled", "true").lower() not in ("true", "1")
            or monitor.get("role", "Started") != "Started"):
        raise ValueError("expected an enabled 30s Started monitor with explicit on-fail=fence")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("resources", help="XML exported by cibadmin --query --scope resources")
    args = parser.parse_args()
    try:
        check_resources(ET.parse(args.resources).getroot())
    except (ET.ParseError, OSError, ValueError) as error:
        parser.exit(1, f"DLM configuration refused: {error}\n")
    print("pre2-locking-clone: pre2-dlm monitor=30s on-fail=fence interleave=true")


if __name__ == "__main__":
    main()

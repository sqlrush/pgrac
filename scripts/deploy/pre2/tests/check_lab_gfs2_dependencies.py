"""Check for the lab's direct DLM and GFS2 declarations in a saved CIB constraints section.

The result describes these two declarations. Live placement, resource configuration
and the scheduler's handling of other constraints require separate evidence.
"""

import argparse
import re
from xml.etree import ElementTree as ET


DLM = "pre2-locking-clone"
FILESYSTEM = "pre2-data-fs-clone"
INFINITY = 1_000_000  # Pacemaker 2.1 CRM_SCORE_INFINITY


def score(value):
    if value in ("INFINITY", "+INFINITY"):
        return INFINITY
    if value == "-INFINITY":
        return -INFINITY
    # char2score() uses zero when the signed long long conversion overflows.
    match = re.fullmatch(r"([+-]?)0*([0-9]{1,19})", value.strip(" \t\r\n"))
    if match:
        number = int(match[1] + match[2])
        if -(2 ** 63) <= number < 2 ** 63:
            return number
    return 0


def direct(element, instance_attributes):
    return (bool(element.get("id", "").strip()) and len(element) == 0
            and not any(attr in element.attrib for attr in instance_attributes))


def orders_dlm_first(order):
    if not direct(order, ("first-instance", "then-instance")):
        return False
    if "kind" in order.attrib:
        mandatory = order.get("kind") == "Mandatory" and "score" not in order.attrib
    else:
        # In 2.1, a legacy zero ordering score means Optional.
        mandatory = "score" not in order.attrib or score(order.get("score")) != 0
    return (mandatory and order.get("first") == DLM and order.get("then") == FILESYSTEM
            and order.get("first-action", "start") == "start"
            and order.get("then-action", "start") == "start"
            and order.get("symmetrical", "true") in ("true", "1")
            and order.get("require-all", "true") in ("true", "1"))


def colocates_filesystem(colocation):
    return (direct(colocation, ("rsc-instance", "with-rsc-instance"))
            and colocation.get("rsc") == FILESYSTEM and colocation.get("with-rsc") == DLM
            and score(colocation.get("score", "")) >= INFINITY
            and colocation.get("node-attribute", "#id") in ("#id", "#uname")
            and colocation.get("rsc-role", "Started") == "Started"
            and colocation.get("with-rsc-role", "Started") == "Started")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("constraints", help="XML from cibadmin --query --scope constraints")
    args = parser.parse_args()
    try:
        constraints = ET.parse(args.constraints).getroot()
        if constraints.tag != "constraints":
            raise ValueError("expected the CIB constraints section")
        if not any(orders_dlm_first(order) for order in constraints.findall("rsc_order")):
            raise ValueError("missing mandatory symmetric DLM-before-filesystem start order")
        if not any(colocates_filesystem(edge) for edge in constraints.findall("rsc_colocation")):
            raise ValueError("missing mandatory same-node filesystem-with-DLM colocation")
    except (ET.ParseError, OSError, ValueError) as error:
        parser.exit(1, f"GFS2 dependencies refused: {error}\n")
    print(f"Declared mandatory symmetric start order: {DLM} before {FILESYSTEM}")
    print(f"Declared mandatory same-node colocation: {FILESYSTEM} with {DLM}")


if __name__ == "__main__":
    main()

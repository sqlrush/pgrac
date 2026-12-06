#!/usr/bin/env python3
"""Check the proposed Git history or a complete Git tree before publication."""

import argparse
import os
import re
import subprocess
import sys


# Match private directories as path components. Ordinary C pointer accesses,
# queue names and public installation directories can use similar words.
RULES = {
    "private directory": r"(?:^|[^\w.-])(?:docs[/\\](?:plans|superpowers)|[.]artifacts)(?=[/\\\s)`'\"\]]|$)",
    "private repository": r"(?<![\w-])pgrac[-]design\b|(?:/Users/[^/\s]+|/home/[^/\s]+|~)/pgrac(?=/|$)",
    "coordination record": r"(?<![\w-])(?:[A-Z]{1,3}[-]ruling[-]|QUEUE[-][A-Z][A-Z0-9-]*\b|cc[-]monitors\b|handoff[-]20\d{6}\b)",
    "coordination filename": r"(?i:\b(?:ruling|handoff)[-_][\w.-]+\.md\b)",
    "decision note": r"\bCC\s*(?:\u7b54\u590d|\u88c1)",
    "internal plan filename": r"\b20\d\d-\d\d-\d\d-(?:pre2[-][\w.-]+|[\w.-]+-(?:design|triage|ruling)[\w.-]*)\.md\b",
}
PATTERNS = [(name, re.compile(pattern)) for name, pattern in RULES.items()]


def git(*args):
    return subprocess.check_output(["git", *args])


def resolve(name, kind):
    return git("rev-parse", "--verify", "--end-of-options", f"{name}^{{{kind}}}").decode().strip()


def check(data, location):
    failures = 0
    for number, raw in enumerate(data.split(b"\n"), 1):
        line = raw.decode("utf-8", "surrogateescape")
        for name, pattern in PATTERNS:
            if pattern.search(line):
                print(f"{location}:{number}: {name}", file=sys.stderr)
                failures += 1
    return failures


def scan_tree(name):
    tree = resolve(name, "tree")
    failures = 0
    entries = git("ls-tree", "-rz", tree).split(b"\0")
    # One persistent reader avoids spawning Git once for each tracked file.
    with subprocess.Popen(["git", "cat-file", "--batch"], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        for entry in filter(None, entries):
            meta, path = entry.split(b"\t", 1)
            _, kind, oid = meta.split()
            location = os.fsdecode(path)
            failures += check(path, repr(location))
            if kind != b"blob":
                raise ValueError(f"cannot inspect {location!r} ({kind.decode()})")
            proc.stdin.write(oid + b"\n")
            proc.stdin.flush()
            header = proc.stdout.readline().split()
            if len(header) != 3 or header[:2] != [oid, b"blob"]:
                raise ValueError(f"cannot read blob for {location!r}")
            size = int(header[2])
            data = proc.stdout.read(size)
            if len(data) != size or proc.stdout.read(1) != b"\n":
                raise ValueError(f"incomplete blob for {location!r}")
            failures += check(data, repr(location))
        proc.stdin.close()
        if proc.wait():
            raise ValueError("Git object reader failed")
    return failures


def scan_range(base, tip):
    head = resolve(tip, "commit")
    exclude = ["^" + resolve(base, "commit")] if base else []
    commits = git("rev-list", head, *exclude).decode().splitlines()
    failures = 0
    for commit in commits:
        message = git("show", "-s", "--format=%B", commit)
        failures += check(message, f"{commit[:12]} message")
        # Every incoming ancestor is visited, including intermediate changes
        # removed later. The first-parent diff includes merge resolutions.
        parents = git("rev-list", "--parents", "-n1", commit).decode().split()
        revisions = [parents[1], commit] if len(parents) > 1 else ["--root", commit]
        args = ["diff-tree", "--no-commit-id", "-r", "--no-renames", *revisions]
        for path in filter(None, git(*args, "--name-only", "-z", "--diff-filter=AMT").split(b"\0")):
            failures += check(path, f"{commit[:12]} path {os.fsdecode(path)!r}")
        patch = git(*args, "-p", "--no-ext-diff", "--no-textconv", "--text", "-U0")
        path = b""
        number = None
        for line in patch.split(b"\n"):
            if line.startswith(b"diff --git "):
                number = None
            elif number is None and line.startswith(b"+++ "):
                path = line[4:]
            elif line.startswith(b"@@ "):
                number = int(line.split(b" ")[2][1:].split(b",")[0])
            elif number is not None and line.startswith(b"+"):
                failures += check(line[1:], f"{commit[:12]} {os.fsdecode(path)!r} line {number}")
                number += 1
    return failures


def scan_push(remote):
    failures = 0
    for update in sys.stdin:
        local_ref, local_id, remote_ref, remote_id = update.split()
        if not local_id.strip("0"):
            continue  # Deleting a remote ref sends no content.
        failures += check(os.fsencode(remote_ref), "destination ref")
        if git("cat-file", "-t", local_id).strip() == b"tag":
            failures += check(git("cat-file", "-p", local_id), f"{local_ref} annotation")
        if remote_id.strip("0"):
            base = remote_id
        else:
            # A new branch has no previous tip. Only trust the published
            # mainline as a baseline. For an empty remote inspect all ancestors.
            tracking = f"refs/remotes/{remote}/main"
            base = tracking if subprocess.run(
                ["git", "show-ref", "--verify", "--quiet", tracking]
            ).returncode == 0 else None
        failures += scan_range(base, local_id)
    return failures


def main():
    if os.path.basename(sys.argv[0]) == "pre-push":
        if len(sys.argv) != 3:
            raise ValueError("pre-push expects the remote name and URL")
        return int(bool(scan_push(sys.argv[1])))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tree", metavar="TREE", help="check every tracked path and blob")
    parser.add_argument("revisions", nargs="*", metavar="REV", help="base and proposed tip")
    args = parser.parse_args()
    if args.tree and not args.revisions:
        failures = scan_tree(args.tree)
    elif not args.tree and len(args.revisions) == 2:
        failures = scan_range(*args.revisions)
    else:
        parser.error("use --tree TREE or supply BASE TIP")
    print(f"Push privacy check: {failures} finding(s).")
    return int(bool(failures))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Push privacy check could not finish: {exc}")

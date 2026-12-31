#!/usr/bin/env python3
"""Print the JSON list of connectors to test for a change between two commits.

Usage: affected.py BASE HEAD

Rules:
- A file under connectors/<name>/ selects that connector, if it still exists at HEAD.
- Anything under core/protocol, core/sdk, core/avro, core/cloud, core/files, core/lake,
  core/testkit or core/testkit-cloud, the workflow Connectors, the scripts it runs, or a change to
  connectors/index.toml (which says what servers the tests get), selects every connector.
- Anything else selects nothing.
- A connector is a directory directly in connectors/ that has a Cargo.toml at HEAD, and whose name
  does not start with "_".
- If BASE is empty, all zeros, or not a commit in this repository, every connector is selected,
  because nothing can be trusted to be unchanged.
"""

import json
import subprocess
import sys

ALL_TRIGGERS = ("core/protocol/", "core/sdk/", "core/avro/", "core/cloud/", "core/files/",
                "core/lake/", "core/testkit/", "core/testkit-cloud/", "connectors/index.toml",
                ".github/workflows/connectors.yml", "tools/affected.py", "tools/ci_plan.py",
                "tools/cloud_service.py", "tools/coverage.py", "tools/service.py")
ZEROS = "0" * 40, "0" * 64


class GitError(Exception):
    pass


def git(repo, *args, check=True):
    proc = subprocess.run(
        ["git", "-C", repo, *args], capture_output=True, check=False
    )
    if check and proc.returncode != 0:
        raise GitError(proc.stderr.decode(errors="replace").strip())
    return proc.stdout


def commit_exists(repo, rev):
    proc = subprocess.run(
        ["git", "-C", repo, "cat-file", "-e", f"{rev}^{{commit}}"],
        capture_output=True,
        check=False,
    )
    return proc.returncode == 0


def connectors_at(repo, head):
    """Names of connectors at HEAD, read from the commit rather than the working tree."""
    paths = git(repo, "ls-tree", "-r", "-z", "--name-only", head, "--", "connectors").split(b"\0")
    names = set()
    for path in paths:
        parts = path.decode().split("/")
        if len(parts) == 3 and parts[0] == "connectors" and parts[2] == "Cargo.toml":
            if not parts[1].startswith("_"):
                names.add(parts[1])
    return names


def changed_paths(repo, base, head):
    out = git(repo, "diff", "--no-renames", "--name-only", "-z", base, head)
    return [p.decode() for p in out.split(b"\0") if p]


def affected(repo, base, head):
    """Return the sorted connector names to test."""
    if not commit_exists(repo, head):
        raise GitError(f"head is not a commit: {head}")
    all_connectors = connectors_at(repo, head)
    if not base or base in ZEROS or not commit_exists(repo, base):
        return sorted(all_connectors)

    selected = set()
    for path in changed_paths(repo, base, head):
        if path.startswith(ALL_TRIGGERS):
            return sorted(all_connectors)
        if path.startswith("connectors/"):
            parts = path.split("/")
            if len(parts) > 2 and parts[1] in all_connectors:
                selected.add(parts[1])
    return sorted(selected)


def main(argv):
    if len(argv) != 3:
        print("usage: affected.py BASE HEAD", file=sys.stderr)
        return 2
    try:
        names = affected(".", argv[1], argv[2])
    except GitError as err:
        print(f"affected.py: {err}", file=sys.stderr)
        return 1
    print(json.dumps(names, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

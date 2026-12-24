#!/usr/bin/env python3
"""Check that connectors/index.toml lists exactly the connectors in connectors/.

Usage: check_index.py [ROOT]    (ROOT defaults to the repository this file is in)

Each connector is a directory directly in connectors/ with a Cargo.toml, whose name does not start
with "_". Each one needs exactly one [[connector]] entry with name and path, and every entry must
point at such a directory.
"""

import os
import re
import sys
import tomllib

NAME = re.compile(r"^[a-z][a-z0-9]*(-[a-z0-9]+)*$")


def connector_dirs(root):
    base = os.path.join(root, "connectors")
    found = set()
    if not os.path.isdir(base):
        return found
    for name in os.listdir(base):
        if name.startswith("_"):
            continue
        if os.path.isfile(os.path.join(base, name, "Cargo.toml")):
            found.add(name)
    return found


def problems(root):
    index_path = os.path.join(root, "connectors", "index.toml")
    try:
        with open(index_path, "rb") as f:
            index = tomllib.load(f)
    except (OSError, tomllib.TOMLDecodeError) as err:
        return [f"connectors/index.toml: cannot read: {err}"]

    unknown_keys = set(index) - {"connector"}
    errors = [f"index.toml: unknown top-level key {k!r}" for k in sorted(unknown_keys)]

    entries = index.get("connector", [])
    seen = {}
    for i, entry in enumerate(entries, start=1):
        where = f"index.toml entry {i}"
        name = entry.get("name")
        path = entry.get("path")
        extra = set(entry) - {"name", "path"}
        if extra:
            errors.append(f"{where}: unknown keys {sorted(extra)}")
        if not isinstance(name, str) or not NAME.match(name):
            errors.append(f"{where}: name {name!r} must be lowercase letters, digits and dashes")
            continue
        where = f"{where} ({name})"
        if name in seen:
            errors.append(f"{where}: listed twice")
            continue
        seen[name] = path
        if path != f"connectors/{name}":
            errors.append(f"{where}: path must be connectors/{name}, got {path!r}")
        if name not in connector_dirs(root):
            errors.append(f"{where}: no connector directory with a Cargo.toml")

    for name in sorted(connector_dirs(root)):
        if not NAME.match(name):
            errors.append(f"connectors/{name}: directory name must be lowercase letters, digits and dashes")
        elif name not in seen:
            errors.append(f"connectors/{name}: missing from connectors/index.toml")
    return errors


def main(argv):
    root = argv[1] if len(argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    errors = problems(root)
    for line in errors:
        print(line, file=sys.stderr)
    if errors:
        return 1
    print("connectors/index.toml matches connectors/")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

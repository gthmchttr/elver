#!/usr/bin/env python3
"""Check that programs run on old Linux systems: the newest symbol versions they ask for.

Usage: check_glibc.py PROGRAM...

The limits are what RHEL 8 has: glibc 2.28 and the libstdc++ of GCC 8.
"""

import re
import subprocess
import sys

LIMITS = {"GLIBC": (2, 28), "GLIBCXX": (3, 4, 25), "CXXABI": (1, 3, 11)}
VERSION = re.compile(r"Name: (GLIBCXX|GLIBC|CXXABI)_([0-9]+(?:\.[0-9]+)*)\b")


def needed(readelf_output):
    """The newest version of each library's symbols, from `readelf --version-info`."""
    newest = {}
    # Only what the program needs from others, not what it defines itself.
    needs = False
    for line in readelf_output.splitlines():
        if line.startswith("Version "):
            needs = line.startswith("Version needs")
        match = needs and VERSION.search(line)
        if match:
            library, version = match[1], tuple(int(n) for n in match[2].split("."))
            newest[library] = max(version, newest.get(library, version))
    return newest


def problems(path, readelf_output):
    newest = needed(readelf_output)
    if "GLIBC" not in newest:
        return [f"{path}: no glibc symbol versions found, so nothing was checked"]
    return [
        f"{path}: needs {library}_{'.'.join(map(str, version))}, the limit is "
        f"{'.'.join(map(str, LIMITS[library]))}"
        for library, version in newest.items()
        if version > LIMITS[library]
    ]


def main(argv):
    if len(argv) < 2:
        print("usage: check_glibc.py PROGRAM...", file=sys.stderr)
        return 2
    failed = False
    for path in argv[1:]:
        output = subprocess.run(
            ["readelf", "--wide", "--version-info", path], capture_output=True, check=True, text=True
        ).stdout
        errors = problems(path, output)
        for line in errors:
            print(line, file=sys.stderr)
        failed |= bool(errors)
        if not errors:
            found = needed(output)
            print(f"{path}: " + ", ".join(f"{k}_{'.'.join(map(str, v))}" for k, v in sorted(found.items())))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

#!/usr/bin/env python3
"""Check that programs run on other Macs: the macOS they ask for, and the libraries they load.

Usage: check_macos.py PROGRAM...
"""

import re
import subprocess
import sys

NEWEST = (11, 0)
# Every Mac has these.
SYSTEM = ("/usr/lib/", "/System/Library/")


def needed(otool_output):
    """The macOS a program asks for and the libraries it loads, from `otool -l`."""
    macos, libraries, command = None, [], ""
    for words in map(str.split, otool_output.splitlines()):
        if words[:1] == ["cmd"]:
            command = words[1]
        elif (command, words[:1]) in [("LC_BUILD_VERSION", ["minos"]), ("LC_VERSION_MIN_MACOSX", ["version"])]:
            macos = tuple(int(n) for n in words[1].split("."))[:2]
        elif re.fullmatch(r"LC_(LOAD|LOAD_WEAK|REEXPORT)_DYLIB", command) and words[:1] == ["name"]:
            libraries.append(words[1])
    return macos, libraries


def problems(path, otool_output):
    macos, libraries = needed(otool_output)
    if macos is None or not libraries:
        return [f"{path}: cannot tell what it needs, so nothing was checked"]
    errors = [f"{path}: loads {name}, which other Macs do not have" for name in libraries
              if not name.startswith(SYSTEM)]
    if macos > NEWEST:
        limit = ".".join(map(str, NEWEST))
        errors.append(f"{path}: needs macOS {'.'.join(map(str, macos))}, the limit is {limit}")
    return errors


def main(argv):
    if len(argv) < 2:
        print("usage: check_macos.py PROGRAM...", file=sys.stderr)
        return 2
    failed = False
    for path in argv[1:]:
        output = subprocess.run(["otool", "-l", path], capture_output=True, check=True, text=True).stdout
        errors = problems(path, output)
        for line in errors:
            print(line, file=sys.stderr)
        failed |= bool(errors)
        if not errors:
            macos, libraries = needed(output)
            print(f"{path}: macOS {'.'.join(map(str, macos))}, {', '.join(libraries)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

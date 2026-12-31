#!/usr/bin/env python3
"""How much of the code the tests run, in lines. Below 90% for core or any connector is a failure.

    coverage.py                      measure everything, then report
    coverage.py measure NAME...      run the tests of `core` or of a connector, and keep the result
    coverage.py report [DIR NAME...] what the results in DIR (default: target/coverage) add up to, for
                                     all projects or for these
    coverage.py missing FILE...      the lines of these files that no test ran
    coverage.py jobs [BASE HEAD]     JSON list of what CI measures, with the newest server version:
                                     everything, or what a change between two commits asks for

Needs cargo-llvm-cov (tools/get-cargo-llvm-cov.sh) and `rustup component add llvm-tools`.

- Every test program and every program it starts counts, also one that is killed: each writes its
  counters to a mapped file while it runs.
- A line of core counts as run if the tests of core or of any connector ran it, since much of
  core/files and core/sdk is there for connectors only. A connector counts only its own src/.
- A change of a connector asks for that connector. A change of core asks for core, and for the
  connectors that between them use most of what is there for connectors. The nightly run measures
  everything, so it is what notices a core that only the tests of some other connector covered.
- Tests never count, neither as run nor as missing: core/testkit*, tests/ and what follows
  `#[cfg(test)]`. Build scripts are not measured.
"""

import json
import os
import re
import subprocess
import sys

import affected
import service

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join("target", "coverage")
FLOOR = 90
# The crates of core that connectors are built from.
SHARED = "elver-avro,elver-cloud,elver-files,elver-lake,elver-protocol,elver-sdk,elver-web"
# Those that run most of core, without a server. Each uses a part of the shared code
# for files, tables of a data lake and web APIs.
WITH_CORE = ("avro", "csv", "delta", "json", "rest")
# A change of how it is measured asks for everything.
MEASURING = ("tools/coverage.py", "tools/service.py", "tools/get-cargo-llvm-cov.sh", ".github/workflows/connectors.yml")
SOURCE = re.compile(r"(core/(?!testkit)[^/]+|connectors/[^/]+)/src/.+\.rs")


class Failed(Exception):
    pass


def projects(root=ROOT):
    return ["core", *sorted(service.services(root))]


def changed(base, head, root=ROOT):
    """The projects to measure for a change."""
    known = projects(root)
    if not base or base in affected.ZEROS or not affected.commit_exists(root, base):
        return known
    wanted = set()
    for path in affected.changed_paths(root, base, head):
        first, _, rest = path.partition("/")
        if path in MEASURING:
            return known
        if first == "core":
            wanted |= {"core", *WITH_CORE}
        elif first == "connectors" and "/" in rest:
            wanted.add(rest.split("/")[0])
    return [name for name in known if name in wanted]


def jobs(names, root=ROOT):
    known = service.services(root)
    versions = {name: found[0]["versions"][-1] for name, found in known.items() if found}
    return [{"project": name, "version": versions.get(name, ""), **service.store(name, root)} for name in names]


def measure(name, root=ROOT):
    if name not in projects(root):
        raise Failed(f"there is no project {name}")
    variables = [s["variable"] for s in service.services(root).get(name, [])]
    if variables and not any(map(os.environ.get, variables)):
        raise Failed(f"the tests of {name} need a server: set {' or '.join(variables)}")
    out = os.path.join(root, RESULTS)
    os.makedirs(out, exist_ok=True)
    # One directory for all would show the tests of core connectors that they do not expect.
    env = {k: v for k, v in os.environ.items() if k != "CARGO_TARGET_DIR"}
    cwd = os.path.join(root, "core" if name == "core" else f"connectors/{name}")
    test = ["cargo", "llvm-cov", "--locked", "--continuous-mode", "--no-report"]
    if name != "core":
        # Dependencies are not measured unless named, and the report would then have nothing else.
        test += ["--dep-coverage", SHARED]
    subprocess.run(test, cwd=cwd, env=env, check=True)
    report = ["cargo", "llvm-cov", "report", "--lcov", "--output-path"]
    subprocess.run([*report, os.path.join(out, f"{name}.lcov")], cwd=cwd, env=env, check=True)


def test_lines(text):
    """The numbers of the lines that belong to a `#[cfg(test)]` item, as rustfmt lays it out."""
    found, indent, body = set(), None, False
    for number, line in enumerate(text.splitlines(), 1):
        if indent is None:
            if line.strip() != "#[cfg(test)]":
                continue
            indent, body = line[: -len(line.lstrip())], False
        found.add(number)
        body = body or line.endswith("{")
        if line == indent + "}" or (not body and line.endswith(";")):
            indent = None
    return found


def only_tests(name, root=ROOT):
    """Whether `#[cfg(test)]` stands before the `mod` that adds this file."""
    folder, file = os.path.split(name)
    item = re.compile(rf"^#\[cfg\(test\)\]\n(pub(\(crate\))? )?mod {file.removesuffix('.rs')};$", re.M)
    for parent in [f"{folder}/lib.rs", f"{folder}/main.rs", f"{folder}/mod.rs", f"{folder}.rs"]:
        path = os.path.join(root, parent)
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                if item.search(f.read()):
                    return True
    return False


def read(path, root=ROOT):
    """{file: {line: times run}} of one lcov file, for the code that counts."""
    files, lines = {}, None
    with open(path, encoding="utf-8") as f:
        for record in f:
            kind, _, value = record.rstrip("\n").partition(":")
            if kind == "SF":
                name = os.path.relpath(value, root)
                lines = files.setdefault(name, {}) if SOURCE.fullmatch(name) else None
            elif kind == "DA" and lines is not None:
                number, count = value.split(",")[:2]
                lines[int(number)] = max(lines.get(int(number), 0), int(count))
    return files


def merge(directory, root=ROOT, names=None):
    """The results of these projects together. Every one of them must be there."""
    total = {}
    for name in names or projects(root):
        path = os.path.join(directory, f"{name}.lcov")
        if not os.path.exists(path):
            raise Failed(f"{name} was not measured: {path} is missing")
        found = read(path, root)
        # Cargo does not build a crate again only because it is to be measured now.
        for part in ["core/sdk/"] if name == "core" else ["core/sdk/", f"connectors/{name}/"]:
            if not any(file.startswith(part) for file in found):
                raise Failed(f"{path} says nothing about {part}: "
                             "remove target/llvm-cov-target of that project and measure again")
        for file, lines in found.items():
            into = total.setdefault(file, {})
            for number, count in lines.items():
                into[number] = max(into.get(number, 0), count)
    total = {file: lines for file, lines in total.items() if not only_tests(file, root)}
    for file, lines in total.items():
        with open(os.path.join(root, file), encoding="utf-8") as f:
            for number in test_lines(f.read()):
                lines.pop(number, None)
    return total


def summary(total, prefix):
    """(lines run, lines) of all files below `prefix`."""
    counts = [n for file, lines in total.items() if file.startswith(prefix) for n in lines.values()]
    return sum(n > 0 for n in counts), len(counts)


def percent(run, lines):
    return 100 * run / lines if lines else 100.0


def report(total, root=ROOT, names=None):
    """The text to show, and the projects below the floor."""
    names = names or projects(root)
    out, low = [f"{'':24}{'run':>7}{'lines':>7}"], []
    # A connector alone says little about core.
    total = {f: n for f, n in total.items() if "core" in names or not f.startswith("core/")}
    for name in names:
        run, lines = summary(total, "core/" if name == "core" else f"connectors/{name}/")
        # Compared without rounding, so 89.99% is not 90%.
        if run * 100 < FLOOR * lines:
            low.append(name)
        out.append(f"{name:24}{run:7}{lines:7}{percent(run, lines):8.2f}%")
    below = [(percent(*summary(total, file)), file) for file in total]
    below = sorted(found for found in below if found[0] < FLOOR)
    if below:
        out += ["", f"Files below {FLOOR}%:", *(f"{share:7.2f}%  {file}" for share, file in below)]
    return "\n".join(out), low


def missing(lines):
    """Ranges like `3-5, 9`. Lines without code do not interrupt one."""
    ranges, open_range = [], False
    for number, count in sorted(lines.items()):
        if count:
            open_range = False
        elif open_range:
            ranges[-1][1] = number
        else:
            ranges.append([number, number])
            open_range = True
    return ", ".join(str(a) if a == b else f"{a}-{b}" for a, b in ranges)


def main(argv):
    command, rest = (argv[1], argv[2:]) if len(argv) > 1 else ("all", [])
    results = os.path.join(ROOT, RESULTS)
    try:
        if command == "jobs" and len(rest) in (0, 2):
            print(json.dumps(jobs(changed(*rest) if rest else projects()), separators=(",", ":")))
        elif command == "measure" and rest:
            for name in rest:
                measure(name)
        elif command == "missing" and rest:
            total = merge(results)
            for file in rest:
                name = os.path.relpath(file, ROOT)
                if name not in total:
                    raise Failed(f"{file} is not measured")
                print(f"{name}: {missing(total[name]) or 'nothing'}")
        elif command in ("all", "report"):
            if command == "all":
                for name in projects():
                    measure(name)
            names = rest[1:]
            if unknown := set(names) - set(projects()):
                raise Failed(f"there is no project {', '.join(sorted(unknown))}")
            text, low = report(merge(rest[0] if rest else results, names=names), names=names)
            print(text)
            if low:
                raise Failed(f"below {FLOOR}%: {', '.join(low)}")
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except (Failed, affected.GitError, OSError, subprocess.CalledProcessError) as err:
        print(f"coverage.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

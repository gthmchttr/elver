#!/usr/bin/env python3
"""Check that connectors/index.toml lists exactly the connectors in connectors/.

Usage: check_index.py [ROOT]    (ROOT defaults to the repository this file is in)

Each connector is a directory directly in connectors/ with a Cargo.toml, whose name does not start
with "_". Each one needs exactly one [[connector]] entry with name and path, and every entry must
point at such a directory.

The choices of .github/workflows/release.yml must be `elver`, these connectors by
name, and `all`.

An entry with `stores = true` has tests for object stores (tests/cloud.rs). CI runs them with a server
from tools/cloud_service.py.

An entry with `beta = true` was not tried with what it is for yet, such as a real service. GitHub shows
its releases as pre-releases.

An entry may have [[connector.service]] tables, for servers its tests need (tools/service.py starts
one of them in each job, and there is a job for each version, so all versions must differ):

    image = "postgres"                     Docker image, without a tag
    versions = ["15", "16"]                its tags
    port = 5432
    variable = "ELVER_TEST_POSTGRES"       the tests get `url` in this environment variable
    url = "postgres://postgres:secret@127.0.0.1:5432"
    ready = ["pg_isready", "-h", "127.0.0.1"]   run inside the container until it succeeds
    environment = { POSTGRES_PASSWORD = "secret" }    optional, for the server
    args = ["-c", "wal_level=logical"]                optional, for the server
    macos = "tools/postgres-macos.sh"                 optional, a script that starts it on a Mac: it
                                                      gets the port and `args`. Without it, there
                                                      are no tests on macOS
"""

import os
import re
import sys
import tomllib

NAME = re.compile(r"^[a-z][a-z0-9]*(-[a-z0-9]+)*$")
# These end up on a docker command line and in $GITHUB_ENV.
IMAGE = re.compile(r"^[a-z0-9][a-z0-9._/-]*$")
TAG = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
# A prefix of our own, so that an entry cannot replace PATH or the like.
VARIABLE = re.compile(r"^ELVER_TEST_[A-Z0-9_]+$")
REQUIRED = {"image", "versions", "port", "variable", "url", "ready"}
SCRIPT = re.compile(r"^tools/[a-z0-9-]+\.sh$")
OPTIONAL = {"environment", "args", "macos"}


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


def one_line(value):
    return isinstance(value, str) and value != "" and "\n" not in value and "\r" not in value


def strings(value):
    return isinstance(value, list) and all(one_line(v) for v in value)


def service_problems(service):
    if not isinstance(service, dict):
        return ["service must be a table"]
    errors = []
    if missing := REQUIRED - set(service):
        errors.append(f"service lacks {sorted(missing)}")
    if unknown := set(service) - REQUIRED - OPTIONAL:
        errors.append(f"service has unknown keys {sorted(unknown)}")

    def matches(pattern):
        return lambda v: isinstance(v, str) and pattern.fullmatch(v) is not None

    checks = {
        "image": (matches(IMAGE), "a Docker image name without a tag"),
        "versions": (
            lambda v: strings(v) and v and len(set(v)) == len(v) and all(map(TAG.fullmatch, v)),
            "a list of different image tags",
        ),
        "port": (lambda v: type(v) is int and 0 < v < 65536, "a port number"),
        "variable": (matches(VARIABLE), "a name starting with ELVER_TEST_"),
        "url": (one_line, "one line of text"),
        "ready": (lambda v: strings(v) and v, "a command as a list of words"),
        "environment": (
            lambda v: isinstance(v, dict) and all(map(one_line, v.values())),
            "a table of one-line texts",
        ),
        "args": (strings, "a list of words"),
        "macos": (matches(SCRIPT), "a script in tools/"),
    }
    for key, (good, wanted) in checks.items():
        if key in service and not good(service[key]):
            errors.append(f"service {key} must be {wanted}, got {service[key]!r}")
    return errors


def all_service_problems(services):
    if not isinstance(services, list):
        return ["services must be written as [[connector.service]]"]
    errors = [problem for service in services for problem in service_problems(service)]
    if errors:
        return errors
    for key, all_of_them in [
        ("versions", [v for s in services for v in s["versions"]]),
        ("variable", [s["variable"] for s in services]),
    ]:
        if len(set(all_of_them)) < len(all_of_them):
            errors.append(f"two services have the same {key}")
    return errors


def choice_problems(root, names):
    """The button that starts a release offers what its workflow file lists."""
    path = os.path.join(root, ".github", "workflows", "release.yml")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        found = re.search(r"^ +options:\n((?: +- .*\n)+)", f.read(), re.M)
    offered = re.findall(r"- (.*)", found[1]) if found else []
    wanted = ["elver", *sorted(names), "all"]
    if offered == wanted:
        return []
    return [f"release.yml: options must be, in this order: {', '.join(wanted)}"]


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
        extra = set(entry) - {"name", "path", "service", "stores", "beta"}
        if extra:
            errors.append(f"{where}: unknown keys {sorted(extra)}")
        if not isinstance(name, str) or not NAME.match(name):
            errors.append(f"{where}: name {name!r} must be lowercase letters, digits and dashes")
            continue
        if name in ("elver", "all"):
            errors.append(f"{where}: a connector cannot be named {name}")
            continue
        where = f"{where} ({name})"
        if name in seen:
            errors.append(f"{where}: listed twice")
            continue
        seen[name] = path
        for key in ("stores", "beta"):
            if entry.get(key, True) is not True:
                errors.append(f"{where}: {key} must be true or left out")
        if "service" in entry:
            errors += [f"{where}: {p}" for p in all_service_problems(entry["service"])]
        if path != f"connectors/{name}":
            errors.append(f"{where}: path must be connectors/{name}, got {path!r}")
        if name not in connector_dirs(root):
            errors.append(f"{where}: no connector directory with a Cargo.toml")

    for name in sorted(connector_dirs(root)):
        if not NAME.match(name):
            errors.append(f"connectors/{name}: directory name must be lowercase letters, digits and dashes")
        elif name not in seen:
            errors.append(f"connectors/{name}: missing from connectors/index.toml")
    return errors + choice_problems(root, seen)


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

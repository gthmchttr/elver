#!/usr/bin/env python3
"""Servers that a connector's tests need, as described in connectors/index.toml.

    service.py matrix NAMES         JSON list of jobs for the JSON list of connector names: one per
                                    connector, or one per server version
    service.py stores NAMES         JSON list of jobs for the tests with object stores: one per connector
                                    that has them, and server of cloud_service.py, with the
                                    newest version of a server that its tests need too
    service.py start NAME VERSION   start that server, wait until it answers, and put its address
                                    into $GITHUB_ENV (VERSION may be empty: nothing to start)
    service.py matrix-macos NAMES   JSON list of jobs on macOS, which has no Docker: one per connector
                                    whose tests can run there
    service.py start-macos NAME     the same as start, there
"""

import json
import os
import subprocess
import sys
import time
import tomllib

import cloud_service

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTAINER = "elver-test-service"


class Failed(Exception):
    pass


def entries(root=ROOT):
    with open(os.path.join(root, "connectors", "index.toml"), "rb") as f:
        return tomllib.load(f).get("connector", [])


def services(root=ROOT):
    return {c["name"]: c.get("service", []) for c in entries(root)}


def store(name, root=ROOT):
    """What a job says about the object store that this connector's tests get."""
    return {"store": "rustfs"} if any(c["name"] == name and "stores" in c for c in entries(root)) else {}


def stores(names, root=ROOT):
    known = services(root)
    newest = {n: known[n][-1]["versions"][-1] if known.get(n) else "" for n in names}
    servers = cloud_service.SERVERS
    return [{"connector": n, "version": newest[n], "store": s} for n in names if store(n, root) for s in servers]


def matrix(names, root=ROOT):
    known = services(root)
    jobs = []
    for name in names:
        versions = [v for s in known.get(name, []) for v in s["versions"]] or [""]
        jobs += [{"connector": name, "version": v, **store(name, root)} for v in versions]
    return jobs


def on_macos(found):
    return next((s for s in found if "macos" in s), None)


def matrix_macos(names, root=ROOT):
    known = services(root)
    return [{"connector": n} for n in names if not known.get(n) or on_macos(known[n])]


def tell(service):
    with open(os.environ["GITHUB_ENV"], "a", encoding="utf-8") as f:
        f.write(f"{service['variable']}={service['url']}\n")


def start_macos(name, root=ROOT):
    service = on_macos(services(root)[name])
    if service:
        script = os.path.join(root, service["macos"])
        subprocess.run([script, str(service["port"]), *service.get("args", [])], check=True)
        tell(service)


def docker_run(service, version):
    port = service["port"]
    command = ["docker", "run", "--detach", "--name", CONTAINER, "--publish", f"127.0.0.1:{port}:{port}"]
    for key, value in service.get("environment", {}).items():
        command += ["--env", f"{key}={value}"]
    return command + [f"{service['image']}:{version}", *service.get("args", [])]


def start(name, version, root=ROOT, attempts=90, pause=1.0):
    if not version:
        return
    service = next((s for s in services(root)[name] if version in s["versions"]), None)
    if not service:
        raise Failed(f"{name} lists no version {version}")
    subprocess.run(docker_run(service, version), check=True)
    ready = ["docker", "exec", CONTAINER, *service["ready"]]
    for _ in range(attempts):
        if subprocess.run(ready, capture_output=True, check=False).returncode == 0:
            break
        time.sleep(pause)
    else:
        subprocess.run(["docker", "logs", CONTAINER], check=False)
        raise Failed(f"{service['image']}:{version} did not become ready")
    tell(service)


def main(argv):
    try:
        if len(argv) == 3 and argv[1] == "matrix":
            print(json.dumps(matrix(json.loads(argv[2])), separators=(",", ":")))
        elif len(argv) == 3 and argv[1] == "stores":
            print(json.dumps(stores(json.loads(argv[2])), separators=(",", ":")))
        elif len(argv) == 3 and argv[1] == "matrix-macos":
            print(json.dumps(matrix_macos(json.loads(argv[2])), separators=(",", ":")))
        elif len(argv) == 3 and argv[1] == "start-macos":
            start_macos(argv[2])
        elif len(argv) == 4 and argv[1] == "start":
            start(argv[2], argv[3])
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except (Failed, subprocess.CalledProcessError) as err:
        print(f"service.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

#!/usr/bin/env python3
"""The steps of a release that are worth testing. .github/workflows/release.yml calls them.

NAME is `elver`, or a connector in connectors/index.toml. Each has a version and releases of its own.

    release.py project NAME              "<program> <project directory>"
    release.py version NAME              the version of the code
    release.py beta NAME                 `true` if its releases are pre-releases, or `false`
    release.py tag NAME                  its tag: v0.2.0 for elver, postgres-v0.1.1 for a connector
    release.py choose NAME URL           JSON list of what to release: NAME, or for `all` whatever has no
                                         tag for its version in the repository at URL yet
    release.py macs NAMES                JSON list of the Macs that build NAMES, a JSON list: few of them,
                                         each with several programs, as every job waits for one
    release.py parse TAG                 "<name> <version>" of a tag
    release.py check-ci REPO SHA         CI and Connectors must have passed for this commit on main
    release.py notes NAME                what changed since its last release, for a draft
    release.py licences NAME OUT         third-party licences of its program (needs cargo-about)
    release.py package NAME TARGET BINS LICENCES OUT    its archive
    release.py finish NAME DIR SYSTEMS   check the archives, then write SHA256SUMS and release.json;
                                         SYSTEMS is `all`, or `linux` for a trial without Macs
"""

import hashlib
import io
import json
import os
import re
import subprocess
import sys
import tarfile
import tomllib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu", "x86_64-apple-darwin",
           "aarch64-apple-darwin")
# The workflows that must have passed, by file name.
REQUIRED = ("ci.yml", "connectors.yml")
RULE = "-" * 80
ELVER = "elver"
ALL = "all"
TAG = re.compile(r"(?:([a-z][a-z0-9-]*)-)?v([0-9]+\.[0-9]+\.[0-9]+)")
# What every connector is built from.
SHARED = ["core/files", "core/protocol", "core/sdk"]


class Refused(Exception):
    pass


def load(path):
    with open(path, "rb") as f:
        return tomllib.load(f)


def program(name):
    return name if name == ELVER else f"elver-connector-{name}"


def entry(name, root=ROOT):
    """What connectors/index.toml says about a connector."""
    index = load(os.path.join(root, "connectors", "index.toml"))
    for connector in index.get("connector", []):
        if connector["name"] == name:
            return connector
    raise Refused(f"there is no connector {name}")


def project(name, root=ROOT):
    """The directory of its project."""
    return "core/cli" if name == ELVER else entry(name, root)["path"]


def beta(name, root=ROOT):
    return name != ELVER and entry(name, root).get("beta", False)


def version(name, root=ROOT):
    found = load(os.path.join(root, project(name, root), "Cargo.toml"))["package"]["version"]
    # Shared with the crates of core, it would change the lock file of every connector.
    if not isinstance(found, str) or not TAG.fullmatch(f"v{found}"):
        raise Refused(f"{project(name, root)}/Cargo.toml needs a version of its own, as in 0.1.0")
    return found


def tag(name, root=ROOT):
    prefix = "" if name == ELVER else f"{name}-"
    return f"{prefix}v{version(name, root)}"


def choose(name, url, root=ROOT):
    out = subprocess.run(["git", "ls-remote", "--tags", url], capture_output=True, check=True, text=True)
    released = {line.split("refs/tags/")[1] for line in out.stdout.splitlines()}
    if name != ALL:
        if tag(name, root) in released:
            raise Refused(f"{tag(name, root)} is released already. Raise the version first.")
        return [name]
    index = load(os.path.join(root, "connectors", "index.toml"))
    names = [ELVER, *sorted(c["name"] for c in index.get("connector", []))]
    if new := [n for n in names if tag(n, root) not in released]:
        return new
    raise Refused("every version is released already. Raise one first.")


def macs(names):
    """GitHub ends a job after six hours. Its Macs with Intel processors take 11 minutes for a program."""
    jobs = []
    for runner, target, most in (("macos-15-intel", "x86_64-apple-darwin", 8),
                                 ("macos-15", "aarch64-apple-darwin", 30)):
        count = -(-len(names) // most)
        jobs += [{"runner": runner, "target": target, "part": i + 1, "names": names[i::count]}
                 for i in range(count)]
    return jobs


def parse(text):
    match = TAG.fullmatch(text)
    if not match:
        raise Refused(f"{text} is not the tag of a release")
    return match[1] or ELVER, match[2]


def protocol(root=ROOT):
    """The protocol this code speaks."""
    with open(os.path.join(root, "core/protocol/src/lib.rs"), encoding="utf-8") as f:
        found = re.findall(r"PROTOCOL: Version = Version \{ major: (\d+), minor: (\d+) \}", f.read())
    if len(found) != 1:
        raise Refused("cannot tell which protocol core/protocol/src/lib.rs has")
    return {"major": int(found[0][0]), "minor": int(found[0][1])}


def gh_runs(repo, workflow, sha):
    path = (
        f"repos/{repo}/actions/workflows/{workflow}/runs"
        f"?head_sha={sha}&event=push&branch=main&per_page=100"
    )
    out = subprocess.run(["gh", "api", path], capture_output=True, check=False, text=True)
    if out.returncode != 0:
        raise Refused(f"cannot ask GitHub about {workflow}: {out.stderr.strip()}")
    return json.loads(out.stdout)["workflow_runs"]


def check_ci(repo, sha, runs=gh_runs):
    for workflow in REQUIRED:
        found = [r for r in runs(repo, workflow, sha) if r["head_sha"] == sha]
        if not found:
            raise Refused(
                f"{workflow} has not run for {sha} on main. Release a commit that is on main, after "
                "its checks have passed."
            )
        newest = max(found, key=lambda r: r["run_number"])
        if newest["status"] != "completed":
            raise Refused(f"{workflow} is still running for {sha}. Run this job again when it is done.")
        if newest["conclusion"] != "success":
            raise Refused(f"{workflow} did not pass for {sha}: {newest['conclusion']}")


def notices(manifest):
    """NOTICE files of the crates in a program. Apache 2.0 asks for them, cargo-about skips them."""
    base = ["--locked", "--manifest-path", manifest]
    tree = subprocess.run(
        ["cargo", "tree", *base, "--edges", "normal", "--prefix", "none", "--format", "{p}",
         "--target", "all"],
        capture_output=True, check=True, text=True,
    ).stdout
    used = {tuple(line.split()[:2]) for line in tree.splitlines() if line.strip()}
    metadata = json.loads(subprocess.run(
        ["cargo", "metadata", *base, "--format-version", "1"],
        capture_output=True, check=True, text=True,
    ).stdout)
    texts = {}
    for package in metadata["packages"]:
        if (package["name"], f"v{package['version']}") not in used:
            continue
        folder = os.path.dirname(package["manifest_path"])
        for name in sorted(os.listdir(folder)):
            if name.upper().startswith("NOTICE") and os.path.isfile(os.path.join(folder, name)):
                with open(os.path.join(folder, name), encoding="utf-8", errors="replace") as f:
                    texts.setdefault(f.read().strip(), []).append(package["name"])
    return [f"{RULE}\nNOTICE of {', '.join(sorted(names))}\n\n{text}\n" for text, names in texts.items()]


def extra_licences(name, root=ROOT):
    """Licences of code that is not a crate, such as a library linked in by a build script."""
    folder = os.path.join(root, "tools", "licences", name)
    texts = []
    for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            texts.append(f"{RULE}\n{f.read()}")
    return texts


def git(root, *args):
    out = subprocess.run(["git", "-C", root, *args], capture_output=True, check=False, text=True)
    return out.stdout.strip() if out.returncode == 0 else ""


def notes(name, root=ROOT):
    """A start for whoever publishes it: the commits that can have changed the program."""
    path = project(name, root)
    pattern = "v[0-9]*" if name == ELVER else f"{name}-v[0-9]*"
    tags = git(root, "tag", "--list", pattern, "--sort=-version:refname").split()
    if name == ELVER:
        latest = "https://github.com/gthmchttr/elver/releases/latest/download/install.sh"
        install = f"curl -fsSLO {latest}\nsh install.sh postgres duckdb    # with the connectors you need"
        install += "\n\nelver upgrade                    # if you have it already"
        paths = ["core"]
    else:
        install = f"elver install {name}"
        paths = [path, *SHARED]
    text = f"```sh\n{install}\n```\n"
    if beta(name, root):
        text = "**Beta:** its README says what may change or is not tested yet.\n\n" + text
    if not tags:
        return text + "\nThe first release.\n"
    log = git(root, "log", "--no-merges", "--format=- %s", f"{tags[0]}..HEAD", "--", *paths)
    return text + f"\n## Changes since {tags[0]}\n{log or '- None'}\n"


def licences(name, out, root=ROOT):
    manifest = os.path.join(root, project(name, root), "Cargo.toml")
    subprocess.run(
        ["cargo-about", "generate", "--locked", "--fail",
         "--config", os.path.join(root, "tools", "about.toml"),
         "--manifest-path", manifest, "--output-file", out,
         os.path.join(root, "tools", "about.hbs")],
        check=True,
    )
    with open(out, "a", encoding="utf-8") as f:
        for text in notices(manifest) + extra_licences(name, root):
            f.write("\n" + text)


def archive_name(name, target, root=ROOT):
    return f"{program(name)}-{version(name, root)}-{target}.tar.gz"


def package(name, target, bins, licence_dir, out, root=ROOT):
    if target not in TARGETS:
        raise Refused(f"unknown target {target}")
    os.makedirs(out, exist_ok=True)
    readme = "README.md" if name == ELVER else f"{project(name, root)}/README.md"
    files = [
        (program(name), os.path.join(bins, program(name)), 0o755),
        ("README.md", os.path.join(root, readme), 0o644),
        ("LICENSE-MIT", os.path.join(root, "LICENSE-MIT"), 0o644),
        ("LICENSE-APACHE", os.path.join(root, "LICENSE-APACHE"), 0o644),
        ("THIRD-PARTY-LICENSES.txt", os.path.join(licence_dir, f"{name}.txt"), 0o644),
    ]
    archive = archive_name(name, target, root)
    with tarfile.open(os.path.join(out, archive), "w:gz") as tar:
        for inside, source, mode in files:
            with open(source, "rb") as f:
                data = f.read()
            if not data:
                raise Refused(f"{source} is empty")
            info = tarfile.TarInfo(f"{archive.removesuffix('.tar.gz')}/{inside}")
            info.size, info.mode = len(data), mode
            tar.addfile(info, io.BytesIO(data))


def finish(name, folder, systems="all", root=ROOT):
    """`systems` is `all`, or `linux` for a trial in a pull request. A release always has all."""
    if systems not in ("all", "linux"):
        raise Refused(f"unknown systems {systems}")
    targets = [t for t in TARGETS if systems == "all" or "linux" in t]
    made = ("SHA256SUMS", "release.json")
    expected = {archive_name(name, target, root): target for target in targets}
    found = {n for n in os.listdir(folder) if n not in made}
    if found != set(expected):
        raise Refused(
            f"missing archives: {sorted(set(expected) - found)}, "
            f"unexpected files: {sorted(found - set(expected))}"
        )
    files, sums = {}, ""
    for archive, target in sorted(expected.items()):
        with open(os.path.join(folder, archive), "rb") as f:
            digest = hashlib.file_digest(f, "sha256").hexdigest()
        files[target] = {"name": archive, "sha256": digest}
        sums += f"{digest}  {archive}\n"
    # What tools/connector_list.py puts in the list that `elver install` reads.
    made_of = {"version": version(name, root), "tag": tag(name, root), "protocol": protocol(root),
               "files": files}
    texts = [sums, json.dumps({"name": name, "release": made_of}, indent=1) + "\n"]
    for file, text in zip(made, texts):
        with open(os.path.join(folder, file), "w", encoding="ascii") as f:
            f.write(text)


def main(argv):
    commands = {
        "project": (1, lambda name: print(program(name), project(name))),
        "version": (1, lambda name: print(version(name))),
        "beta": (1, lambda name: print(str(beta(name)).lower())),
        "tag": (1, lambda name: print(tag(name))),
        "choose": (2, lambda name, url: print(json.dumps(choose(name, url)))),
        "macs": (1, lambda names: print(json.dumps(macs(json.loads(names))))),
        "parse": (1, lambda text: print(*parse(text))),
        "check-ci": (2, check_ci),
        "notes": (1, lambda name: print(notes(name), end="")),
        "licences": (2, licences),
        "package": (5, package),
        "finish": (3, finish),
    }
    if len(argv) < 2 or argv[1] not in commands or len(argv) - 2 != commands[argv[1]][0]:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        commands[argv[1]][1](*argv[2:])
    except (Refused, subprocess.CalledProcessError) as err:
        print(f"release.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

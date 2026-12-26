#!/usr/bin/env python3
"""The steps of a release that are worth testing. .github/workflows/release.yml calls them.

    release.py projects                  one "<program> <project directory>" per line
    release.py version                   the version of the code
    release.py check-version TAG         TAG must be "v" plus the version in every Cargo.toml
    release.py check-ci REPO SHA         CI and Connectors must have passed for this commit on main
    release.py licences PROGRAM OUT      third-party licences of a program (needs cargo-about)
    release.py package TARGET BINS LICENCES OUT    one archive per program
    release.py checksums DIR             check that every archive is there, then write SHA256SUMS
"""

import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tomllib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")
# The workflows that must have passed, by file name.
REQUIRED = ("ci.yml", "connectors.yml")
RULE = "-" * 80


class Refused(Exception):
    pass


def load(path):
    with open(path, "rb") as f:
        return tomllib.load(f)


def projects(root=ROOT):
    """Every program of a release and the directory of its project."""
    index = load(os.path.join(root, "connectors", "index.toml"))
    found = [("elver", "core/cli")]
    found += [(f"elver-connector-{c['name']}", c["path"]) for c in index.get("connector", [])]
    return found


def versions(root=ROOT):
    """The version of every crate that goes into a release, by manifest."""
    core = load(os.path.join(root, "core", "Cargo.toml"))["workspace"]
    shared = core["package"]["version"]
    found = {"core/Cargo.toml": shared}
    manifests = [f"core/{member}/Cargo.toml" for member in core["members"]]
    manifests += [f"{path}/Cargo.toml" for program, path in projects(root) if program != "elver"]
    for manifest in manifests:
        version = load(os.path.join(root, manifest))["package"]["version"]
        # `version.workspace = true` reads as a table.
        found[manifest] = shared if version == {"workspace": True} else version
    return found


def check_version(tag, root=ROOT):
    found = versions(root)
    wrong = [f"{m} has {v}" for m, v in found.items() if tag != f"v{v}"]
    if wrong:
        raise Refused(f"tag {tag} is not the version of every crate: " + ", ".join(wrong))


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


def extra_licences(program, root=ROOT):
    """Licences of code that is not a crate, such as a library linked in by a build script."""
    folder = os.path.join(root, "tools", "licences", program.removeprefix("elver-connector-"))
    texts = []
    for name in sorted(os.listdir(folder)) if os.path.isdir(folder) else []:
        with open(os.path.join(folder, name), encoding="utf-8") as f:
            texts.append(f"{RULE}\n{f.read()}")
    return texts


def licences(program, out, root=ROOT):
    path = dict(projects(root))[program]
    manifest = os.path.join(root, path, "Cargo.toml")
    subprocess.run(
        ["cargo-about", "generate", "--locked", "--fail",
         "--config", os.path.join(root, "tools", "about.toml"),
         "--manifest-path", manifest, "--output-file", out,
         os.path.join(root, "tools", "about.hbs")],
        check=True,
    )
    with open(out, "a", encoding="utf-8") as f:
        for text in notices(manifest) + extra_licences(program, root):
            f.write("\n" + text)


def archive_name(program, version, target):
    return f"{program}-{version}-{target}.tar.gz"


def package(target, bins, licence_dir, out, root=ROOT):
    if target not in TARGETS:
        raise Refused(f"unknown target {target}")
    version = versions(root)["core/Cargo.toml"]
    os.makedirs(out, exist_ok=True)
    for program, path in projects(root):
        readme = "README.md" if program == "elver" else f"{path}/README.md"
        files = [
            (program, os.path.join(bins, program), 0o755),
            ("README.md", os.path.join(root, readme), 0o644),
            ("LICENSE-MIT", os.path.join(root, "LICENSE-MIT"), 0o644),
            ("LICENSE-APACHE", os.path.join(root, "LICENSE-APACHE"), 0o644),
            ("THIRD-PARTY-LICENSES.txt", os.path.join(licence_dir, f"{program}.txt"), 0o644),
        ]
        name = archive_name(program, version, target)
        with tarfile.open(os.path.join(out, name), "w:gz") as tar:
            for inside, source, mode in files:
                with open(source, "rb") as f:
                    data = f.read()
                if not data:
                    raise Refused(f"{source} is empty")
                info = tarfile.TarInfo(f"{name.removesuffix('.tar.gz')}/{inside}")
                info.size, info.mode = len(data), mode
                tar.addfile(info, io.BytesIO(data))


def checksums(folder, root=ROOT):
    version = versions(root)["core/Cargo.toml"]
    expected = sorted(archive_name(p, version, t) for p, _ in projects(root) for t in TARGETS)
    found = sorted(n for n in os.listdir(folder) if n != "SHA256SUMS")
    if found != expected:
        raise Refused(
            f"missing archives: {sorted(set(expected) - set(found))}, "
            f"unexpected files: {sorted(set(found) - set(expected))}"
        )
    with open(os.path.join(folder, "SHA256SUMS"), "w", encoding="ascii") as sums:
        for name in expected:
            with open(os.path.join(folder, name), "rb") as f:
                sums.write(f"{hashlib.file_digest(f, 'sha256').hexdigest()}  {name}\n")


def main(argv):
    commands = {
        "projects": (0, lambda: print("\n".join(f"{p} {d}" for p, d in projects()))),
        "version": (0, lambda: print(versions()["core/Cargo.toml"])),
        "check-version": (1, check_version),
        "check-ci": (2, check_ci),
        "licences": (2, licences),
        "package": (4, package),
        "checksums": (1, checksums),
    }
    if len(argv) < 2 or argv[1] not in commands or len(argv) - 2 != commands[argv[1]][0]:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        commands[argv[1]][1](*argv[2:])
    except Refused as err:
        print(f"release.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

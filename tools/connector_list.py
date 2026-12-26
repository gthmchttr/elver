#!/usr/bin/env python3
"""The list of releases that `elver install` and `elver upgrade` read.

    connector_list.py update FILE REPO [TAG] bring FILE in line with the published releases of REPO; what
                                             it has of TAG is read again, as a release can be redone
    connector_list.py site LIST DIST SITE    lay out SITE like the releases page, for tests: what LIST
                                             has, and the new releases in the directories below DIST
    connector_list.py newest REPO NAME       the tag of the newest release of NAME
    connector_list.py latest REPO            make the newest release of elver the "latest" one

The list is connectors.json on the branch `connector-list`; .github/workflows/connector-list.yml
updates it whenever a release is published or taken back:

    {"format": 1, "programs": {"csv": [{"version": "0.1.0", "tag": "csv-v0.1.0",
      "protocol": {"major": 0, "minor": 0},
      "files": {"x86_64-unknown-linux-gnu": {"name": "elver-connector-csv-...", "sha256": "..."}}}]}}

Each entry is the release.json of a release, which tools/release.py writes. A release without one is
not added.
"""

import json
import os
import subprocess
import sys

import release

FORMAT = 1


def gh(*args):
    return subprocess.run(["gh", *args], capture_output=True, check=True, text=True).stdout


def published(repo, run=gh):
    """{tag: the address of its release.json, or None}, without drafts."""
    lines = run("api", "--paginate", f"repos/{repo}/releases?per_page=100", "--jq", ".[] | tojson")
    found = {}
    for one in map(json.loads, lines.splitlines()):
        if not one["draft"]:
            assets = {a["name"]: a["url"] for a in one["assets"]}
            found[one["tag_name"]] = assets.get("release.json")
    return found


def order(entry):
    return tuple(int(n) for n in entry["version"].split("."))


def speaks(a, b):
    """The rule of `Version::negotiate` in core/protocol."""
    return a["major"] == b["major"] and (a["major"] > 0 or a["minor"] == b["minor"])


def add(programs, tag, one):
    """One release.json, once it is certain that it is what the tag says."""
    name, version = release.parse(tag)
    entry = one["release"]
    if (one["name"], entry["version"], entry["tag"]) != (name, version, tag):
        raise release.Refused(f"the release.json of {tag} is for {entry['tag']}")
    entries = [e for e in programs.get(name, []) if e["version"] != version]
    programs[name] = sorted([*entries, entry], key=order, reverse=True)


def update(programs, repo, redone="", run=gh):
    tags = published(repo, run)
    kept = {}
    for name, entries in programs.items():
        if entries := [e for e in entries if e["tag"] in tags and e["tag"] != redone]:
            kept[name] = entries
    known = {e["tag"] for entries in kept.values() for e in entries}
    for tag, url in tags.items():
        if url and tag not in known:
            header = "Accept: application/octet-stream"
            add(kept, tag, json.loads(run("api", "-H", header, url)))
    return kept


def read(path):
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        found = json.load(f)
    if found["format"] != FORMAT:
        raise release.Refused(f"{path} has another format")
    return found["programs"]


def write(path, programs):
    text = json.dumps({"format": FORMAT, "programs": dict(sorted(programs.items()))}, indent=1)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text + "\n")


def site(listed, dist, out):
    """SITE/usable names what works with the newest elver there: a program, its tag and archive on
    each line. Archives of published releases are not fetched, as a test wants only a few."""
    programs = read(listed)
    downloads = os.path.join(out, "download")
    os.makedirs(downloads)
    new = set()
    for folder, _, files in os.walk(dist):
        if "release.json" in files:
            with open(os.path.join(folder, "release.json"), encoding="utf-8") as f:
                one = json.load(f)
            add(programs, one["release"]["tag"], one)
            new.add(one["release"]["tag"])
            os.symlink(os.path.abspath(folder), os.path.join(downloads, one["release"]["tag"]))
    if not new:
        raise release.Refused(f"there is no release.json below {dist}")
    write(os.path.join(out, "connectors.json"), programs)
    if release.ELVER not in programs:
        raise release.Refused("there is no elver yet: release that first")
    elver = programs[release.ELVER][0]
    with open(os.path.join(out, "usable"), "w", encoding="utf-8") as f:
        for name, entries in programs.items():
            for entry in [e for e in entries if speaks(e["protocol"], elver["protocol"])][:1]:
                for file in entry["files"].values():
                    f.write(f"{name} {entry['tag']} {file['name']}\n")
    os.makedirs(os.path.join(out, "latest"))
    os.symlink(f"../download/{elver['tag']}", os.path.join(out, "latest", "download"))


def newest(repo, name, run=gh):
    """The tag of its newest release, if it has one."""
    tags = [t for t in published(repo, run) if release.TAG.fullmatch(t) and release.parse(t)[0] == name]
    return max(tags, key=lambda t: order({"version": release.parse(t)[1]}), default="")


def latest(repo, run=gh):
    """Publishing a connector on the website can make that release the latest, and install.sh and
    its address depend on elver's being it."""
    tag = newest(repo, release.ELVER, run)
    if not tag:
        return
    try:
        now = run("api", f"repos/{repo}/releases/latest", "--jq", ".tag_name").strip()
    except subprocess.CalledProcessError:
        now = ""  # GitHub knows none
    if now != tag:
        run("release", "edit", tag, "--repo", repo, "--latest")
        print(f"{tag} is the latest release again")


def main(argv):
    try:
        if argv[1:2] == ["update"] and len(argv) in (4, 5):
            write(argv[2], update(read(argv[2]), *argv[3:]))
        elif argv[1:2] == ["site"] and len(argv) == 5:
            site(*argv[2:])
        elif argv[1:2] == ["newest"] and len(argv) == 4:
            print(newest(argv[2], argv[3]))
        elif argv[1:2] == ["latest"] and len(argv) == 3:
            latest(argv[2])
        else:
            print(__doc__, file=sys.stderr)
            return 2
    except (release.Refused, OSError, subprocess.CalledProcessError) as err:
        print(f"connector_list.py: {err} {getattr(err, 'stderr', '') or ''}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

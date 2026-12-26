import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import connector_list  # noqa: E402
import release  # noqa: E402


def entry(tag, minor=0):
    name, version = release.parse(tag)
    files = {t: {"name": f"{release.program(name)}-{version}-{t}.tar.gz", "sha256": "0"} for t in release.TARGETS}
    return {"version": version, "tag": tag, "protocol": {"major": 0, "minor": minor}, "files": files}


def one(tag, minor=0):
    return {"name": release.parse(tag)[0], "release": entry(tag, minor)}


class GitHub:
    """What the script asks of `gh`."""

    def __init__(self, *tags, drafts=(), without=(), latest=None):
        self.tags, self.drafts, self.without, self.latest = [*tags], drafts, without, latest
        self.fetched, self.edited = [], []

    def __call__(self, *args):
        if args[:2] == ("api", "--paginate"):
            return "".join(json.dumps({
                "tag_name": tag, "draft": tag in self.drafts,
                "assets": [] if tag in self.without else [{"name": "release.json", "url": tag}],
            }) + "\n" for tag in self.tags)
        if args[1].endswith("/releases/latest"):
            if self.latest is None:
                raise subprocess.CalledProcessError(1, "gh")
            return self.latest + "\n"
        if args[0] == "release":
            self.edited.append(args[2])
            return ""
        self.fetched.append(args[-1])
        return json.dumps(one(args[-1]))


class ListTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="list-test-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def versions(self, programs):
        return {name: [e["version"] for e in entries] for name, entries in programs.items()}

    def test_new_releases_are_added_and_withdrawn_ones_removed(self):
        by_hand = {"csv": [entry("csv-v0.1.0"), entry("csv-v0.0.9")], "gone": [entry("gone-v0.1.0")]}
        hub = GitHub("csv-v0.1.0", "csv-v0.9.0", "csv-v0.10.0", "v0.2.0", "json-v0.1.0", "v0.1.0",
                     drafts=["json-v0.1.0"], without=["v0.1.0", "csv-v0.1.0"])
        found = connector_list.update(by_hand, "o/r", run=hub)
        self.assertEqual(self.versions(found), {"csv": ["0.10.0", "0.9.0", "0.1.0"], "elver": ["0.2.0"]})
        # The next time there is nothing to fetch.
        hub.fetched.clear()
        self.assertEqual(connector_list.update(found, "o/r", run=hub), found)
        self.assertEqual(hub.fetched, [])

    def test_a_release_that_was_redone_is_read_again(self):
        old = {**entry("v0.1.0"), "files": {}}
        before = {"elver": [old], "csv": [{**entry("csv-v0.1.0"), "tag": "v0.1.0"}]}
        hub = GitHub("v0.1.0")
        self.assertEqual(connector_list.update(before, "o/r", run=hub), before)
        self.assertEqual(connector_list.update(before, "o/r", "v0.1.0", run=hub), {"elver": [entry("v0.1.0")]})

    def test_an_entry_must_be_of_its_release(self):
        with self.assertRaisesRegex(release.Refused, "is for csv-v0.1.0"):
            connector_list.add({}, "csv-v0.2.0", one("csv-v0.1.0"))

    def test_the_file_keeps_everything(self):
        path = os.path.join(self.root, "list.json")
        self.assertEqual(connector_list.read(path), {})
        connector_list.write(path, {"csv": [entry("csv-v0.1.0")]})
        self.assertEqual(connector_list.read(path), {"csv": [entry("csv-v0.1.0")]})
        pathlib.Path(path).write_text('{"format": 2}')
        with self.assertRaisesRegex(release.Refused, "another format"):
            connector_list.read(path)

    def test_only_elver_is_the_latest_release(self):
        hub = GitHub("v0.9.0", "v0.10.0", "csv-v7.0.0", latest="csv-v7.0.0")
        connector_list.latest("o/r", hub)
        self.assertEqual(hub.edited, ["v0.10.0"])
        hub = GitHub("v0.9.0", "v0.10.0", "csv-v7.0.0", latest="v0.10.0")
        connector_list.latest("o/r", hub)
        self.assertEqual(hub.edited, [])
        self.assertEqual(connector_list.newest("o/r", "csv", hub), "csv-v7.0.0")

    def test_there_may_be_no_release_or_no_latest_one(self):
        connector_list.latest("o/r", GitHub("csv-v0.1.0"))
        hub = GitHub("v0.1.0")
        connector_list.latest("o/r", hub)
        self.assertEqual(hub.edited, ["v0.1.0"])

    def test_a_site_offers_what_works_with_the_newest_elver(self):
        listed = os.path.join(self.root, "list.json")
        connector_list.write(listed, {
            "elver": [entry("v0.1.0")],
            "csv": [entry("csv-v0.3.0", 2), entry("csv-v0.2.0", 1), entry("csv-v0.1.0")],
            "json": [entry("json-v0.1.0")],
        })
        folder = pathlib.Path(self.root, "dist", "elver")
        folder.mkdir(parents=True)
        (folder / "release.json").write_text(json.dumps(one("v0.2.0", 1)))
        out = pathlib.Path(self.root, "site")
        connector_list.site(listed, os.path.join(self.root, "dist"), str(out))
        usable = {tuple(line.split()[:2]) for line in (out / "usable").read_text().splitlines()}
        self.assertEqual(usable, {("elver", "v0.2.0"), ("csv", "csv-v0.2.0")})
        self.assertTrue((out / "latest/download/release.json").exists())
        self.assertTrue((out / "download/v0.2.0/release.json").exists())
        connector_list.write(listed, {})
        shutil.move(str(folder), os.path.join(self.root, "dist", "csv"))
        (pathlib.Path(self.root, "dist", "csv") / "release.json").write_text(json.dumps(one("csv-v0.1.0")))
        with self.assertRaisesRegex(release.Refused, "release that first"):
            connector_list.site(listed, os.path.join(self.root, "dist"), os.path.join(self.root, "c"))
        with self.assertRaisesRegex(release.Refused, "no release.json"):
            connector_list.site(listed, os.path.join(self.root, "nothing"), os.path.join(self.root, "b"))


if __name__ == "__main__":
    unittest.main()

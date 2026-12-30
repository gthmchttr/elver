import json
import os
import pathlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_glibc  # noqa: E402
import check_macos  # noqa: E402
import release  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def write(root, rel, text):
    path = pathlib.Path(root, rel)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def tree(root, elver="0.2.0", connector="0.1.1"):
    write(root, "core/cli/Cargo.toml", f'[package]\nname = "elver-cli"\nversion = "{elver}"\n')
    write(root, "core/protocol/src/lib.rs",
          "pub const PROTOCOL: Version = Version { major: 0, minor: 3 };\n")
    write(root, "connectors/index.toml", '[[connector]]\nname = "csv"\npath = "connectors/csv"\n')
    write(root, "connectors/csv/Cargo.toml", f'[package]\nversion = "{connector}"\n')
    for rel in ["README.md", "connectors/csv/README.md", "LICENSE-MIT", "LICENSE-APACHE",
                "bins/elver", "bins/elver-connector-csv", "lic/elver.txt", "lic/csv.txt"]:
        write(root, rel, f"{rel}\n")


class Temporary(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="release-test-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)


class VersionTests(Temporary):
    def test_each_program_has_its_own_version_and_tag(self):
        tree(self.root)
        self.assertEqual(release.tag("elver", self.root), "v0.2.0")
        self.assertEqual(release.tag("csv", self.root), "csv-v0.1.1")
        with self.assertRaisesRegex(release.Refused, "no connector oracle"):
            release.tag("oracle", self.root)

    def test_macs_share_the_programs(self):
        names = [f"c{i}" for i in range(21)]
        for these in (names[:1], names[:8], names, names * 3):
            jobs = release.macs(these)
            for target in ("x86_64-apple-darwin", "aarch64-apple-darwin"):
                parts = [job["names"] for job in jobs if job["target"] == target]
                self.assertEqual(sorted(sum(parts, [])), sorted(these))
                self.assertTrue(all(0 < len(part) <= (8 if "x86" in target else 30) for part in parts))
        self.assertEqual(len(release.macs(names)), 4)

    def test_one_failure_does_not_stop_the_others(self):
        each = [os.path.join(REPO, "tools/each.sh"), '["a","bad","c"]', "sh", "-c"]
        done = subprocess.run([*each, 'echo "did $1"; [ "$1" != bad ]', "sh"], capture_output=True, text=True)
        self.assertEqual(done.returncode, 1)
        self.assertIn("did c", done.stdout)
        self.assertEqual(done.stdout.count("::error::"), 1)
        self.assertEqual(done.stderr.strip(), "Failed: bad")
        self.assertEqual(subprocess.run([*each, "true", "sh"], capture_output=True).returncode, 0)
        each[1] = "[]"
        self.assertEqual(subprocess.run([*each, "true", "sh"], capture_output=True).returncode, 1)

    def test_a_tag_says_what_it_is_of(self):
        self.assertEqual(release.parse("v0.2.0"), ("elver", "0.2.0"))
        self.assertEqual(release.parse("s3-csv-v1.20.3"), ("s3-csv", "1.20.3"))
        for wrong in ["0.0.1", "v0.0.1-rc1", "vv0.0.1", "v1", "csv-0.1.0", "-v0.1.0", "CSV-v0.1.0", "v0.1.0\n"]:
            with self.subTest(wrong=wrong), self.assertRaises(release.Refused):
                release.parse(wrong)

    def test_a_shared_or_unusual_version_is_refused(self):
        for wrong in ["0.2", "0.2.0-beta"]:
            tree(self.root, elver=wrong)
            with self.subTest(wrong=wrong), self.assertRaisesRegex(release.Refused, "version of its own"):
                release.tag("elver", self.root)
        write(self.root, "core/cli/Cargo.toml", "[package]\nversion.workspace = true\n")
        with self.assertRaisesRegex(release.Refused, "version of its own"):
            release.tag("elver", self.root)

    def test_everything_in_the_real_repository_can_be_tagged(self):
        index = release.load(f"{REPO}/connectors/index.toml")
        for name in ["elver", *(c["name"] for c in index["connector"])]:
            self.assertEqual(release.parse(release.tag(name))[0], name)
        self.assertEqual(set(release.protocol()), {"major", "minor"})


class ChoiceTests(Temporary):
    def test_only_what_has_no_release_can_be_chosen(self):
        tree(self.root)
        hub = os.path.join(self.root, "hub")

        def git(*args):
            subprocess.run(["git", "-C", hub, "-c", "user.name=t", "-c", "user.email=t@example.com",
                            "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
                           check=True, capture_output=True)

        os.mkdir(hub)
        git("init")
        git("commit", "--allow-empty", "-m", "x")
        git("tag", "v0.1.0")
        self.assertEqual(release.choose("all", hub, self.root), ["elver", "csv"])
        git("tag", "v0.2.0")
        self.assertEqual(release.choose("all", hub, self.root), ["csv"])
        self.assertEqual(release.choose("csv", hub, self.root), ["csv"])
        with self.assertRaisesRegex(release.Refused, "v0.2.0 is released already"):
            release.choose("elver", hub, self.root)
        git("tag", "csv-v0.1.1")
        with self.assertRaisesRegex(release.Refused, "every version is released"):
            release.choose("all", hub, self.root)
        # Not knowing is not the same as there being none.
        with self.assertRaises(subprocess.CalledProcessError):
            release.choose("all", os.path.join(self.root, "nowhere"), self.root)


class NoteTests(Temporary):
    def git(self, *args):
        subprocess.run(["git", "-C", self.root, "-c", "user.name=t", "-c", "user.email=t@example.com",
                        "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
                       check=True, capture_output=True)

    def commit(self, rel, message):
        write(self.root, rel, message)
        self.git("add", ".")
        self.git("commit", "-m", message)

    def test_they_say_that_a_connector_is_in_beta(self):
        tree(self.root)
        self.assertEqual([release.beta(n, self.root) for n in ("elver", "csv")], [False] * 2)
        path = os.path.join(self.root, "connectors", "index.toml")
        with open(path, encoding="utf-8") as f:
            index = f.read()
        write(self.root, "connectors/index.toml",
              index.replace('path = "connectors/csv"', 'path = "connectors/csv"\nbeta = true'))
        self.assertTrue(release.beta("csv", self.root))
        self.assertTrue(release.notes("csv", self.root).startswith("**Beta:**"))
        self.assertNotIn("Beta", release.notes("elver", self.root))

    def test_they_name_what_can_have_changed_the_program(self):
        tree(self.root)
        self.git("init")
        self.commit("connectors/csv/src/a.rs", "Before")
        self.assertIn("The first release.", release.notes("csv", self.root))
        self.git("tag", "v0.1.0")
        self.git("tag", "csv-v0.1.0")
        self.commit("connectors/csv/src/a.rs", "Read tabs")
        self.commit("core/sdk/src/a.rs", "Shared fix")
        self.commit("core/cli/src/a.rs", "New command")
        self.commit("connectors/json/src/a.rs", "Other")
        text = release.notes("csv", self.root)
        self.assertIn("elver install csv", text)
        self.assertIn("## Changes since csv-v0.1.0\n- Shared fix\n- Read tabs\n", text)
        self.assertIn("since v0.1.0\n- New command\n- Shared fix\n", release.notes("elver", self.root))
        self.git("tag", "csv-v0.9.0")
        self.git("tag", "csv-v0.10.0")
        self.commit("connectors/csv/src/a.rs", "Read pipes")
        self.assertIn("since csv-v0.10.0\n- Read pipes\n", release.notes("csv", self.root))


def run(number, conclusion, status="completed", sha="abc"):
    return {"run_number": number, "conclusion": conclusion, "status": status, "head_sha": sha}


class CiTests(unittest.TestCase):
    def check(self, **workflows):
        found = {"ci.yml": [run(1, "success")], "connectors.yml": [run(1, "success")]}
        found.update({f"{k}.yml": v for k, v in workflows.items()})
        release.check_ci("o/r", "abc", lambda _repo, workflow, _sha: found[workflow])

    def test_passed_runs_are_accepted(self):
        self.check()

    def test_anything_but_success_is_refused(self):
        for name, runs in [
            ("none", []),
            ("another commit", [run(1, "success", sha="def")]),
            ("failed", [run(1, "failure")]),
            ("cancelled", [run(1, "cancelled")]),
            ("skipped", [run(1, "skipped")]),
            ("running", [run(1, None, status="in_progress")]),
            ("failed after passing", [run(1, "success"), run(2, "failure")]),
        ]:
            for workflow in ["ci", "connectors"]:
                with self.subTest(name, workflow=workflow), self.assertRaises(release.Refused):
                    self.check(**{workflow: runs})


class PackageTests(Temporary):
    def package(self, name="csv"):
        tree(self.root)
        dist = os.path.join(self.root, "dist")
        for target in release.TARGETS:
            release.package(name, target, f"{self.root}/bins", f"{self.root}/lic", dist, self.root)
        return dist

    def test_archives_hold_the_program_readme_and_licences(self):
        for name, folder, readme in [
            ("csv", "elver-connector-csv-0.1.1", "connectors/csv/README.md"),
            ("elver", "elver-0.2.0", "README.md"),
        ]:
            dist = self.package(name)
            folder += "-x86_64-unknown-linux-gnu"
            with tarfile.open(f"{dist}/{folder}.tar.gz") as tar:
                modes = {m.name: m.mode for m in tar.getmembers()}
                self.assertEqual(tar.extractfile(f"{folder}/README.md").read().decode(), f"{readme}\n")
            self.assertEqual(modes[f"{folder}/{release.program(name)}"], 0o755)
            self.assertEqual(sorted(modes), [f"{folder}/{f}" for f in sorted(
                [release.program(name), "README.md", "LICENSE-MIT", "LICENSE-APACHE", "THIRD-PARTY-LICENSES.txt"])])

    def test_an_empty_licence_file_is_refused(self):
        tree(self.root)
        write(self.root, "lic/elver.txt", "")
        with self.assertRaisesRegex(release.Refused, "empty"):
            release.package("elver", release.TARGETS[0], f"{self.root}/bins", f"{self.root}/lic",
                            f"{self.root}/dist", self.root)

    def test_checksums_and_the_entry_for_the_list(self):
        dist = self.package()
        release.finish("csv", dist, root=self.root)
        subprocess.run(["sha256sum", "--check", "--strict", "--quiet", "SHA256SUMS"], cwd=dist, check=True)
        sums = dict(reversed(line.split()) for line in pathlib.Path(dist, "SHA256SUMS").read_text().splitlines())
        one = json.loads(pathlib.Path(dist, "release.json").read_text())
        self.assertEqual(one["name"], "csv")
        entry = one["release"]
        self.assertEqual((entry["version"], entry["tag"], entry["protocol"]),
                         ("0.1.1", "csv-v0.1.1", {"major": 0, "minor": 3}))
        self.assertEqual(sorted(entry["files"]), sorted(release.TARGETS))
        self.assertEqual({f["name"]: f["sha256"] for f in entry["files"].values()}, sums)
        # Again, over what is there now.
        release.finish("csv", dist, root=self.root)

    def test_a_missing_or_extra_archive_stops_the_release(self):
        dist = self.package()
        extra = pathlib.Path(dist, "stray.tar.gz")
        extra.write_text("x")
        with self.assertRaisesRegex(release.Refused, "stray"):
            release.finish("csv", dist, root=self.root)
        extra.unlink()
        os.remove(f"{dist}/elver-connector-csv-0.1.1-aarch64-unknown-linux-gnu.tar.gz")
        with self.assertRaisesRegex(release.Refused, "aarch64"):
            release.finish("csv", dist, root=self.root)

    def test_a_trial_has_no_archives_for_macs(self):
        dist = self.package()
        for target in release.TARGETS:
            if "darwin" in target:
                os.remove(f"{dist}/elver-connector-csv-0.1.1-{target}.tar.gz")
        with self.assertRaisesRegex(release.Refused, "darwin"):
            release.finish("csv", dist, root=self.root)
        release.finish("csv", dist, "linux", self.root)
        files = json.loads(pathlib.Path(dist, "release.json").read_text())["release"]["files"]
        self.assertEqual(sorted(files), sorted(t for t in release.TARGETS if "linux" in t))
        with self.assertRaisesRegex(release.Refused, "unknown systems"):
            release.finish("csv", dist, "", self.root)


class LicenceTests(unittest.TestCase):
    def test_accepted_licences_are_those_of_deny_toml(self):
        about = release.load(f"{REPO}/tools/about.toml")
        deny = release.load(f"{REPO}/core/deny.toml")
        self.assertEqual(about["accepted"], deny["licenses"]["allow"])

    def test_the_duckdb_licences_are_of_the_linked_version(self):
        build = pathlib.Path(REPO, "connectors/duckdb/build.rs").read_text()
        version = build.split('const VERSION: &str = "v', 1)[1].split('"', 1)[0]
        self.assertEqual(os.listdir(f"{REPO}/tools/licences/duckdb"), [f"duckdb-{version}.txt"])
        self.assertIn("third_party/re2/LICENSE",
                      release.extra_licences("duckdb")[0])

    def test_the_kafka_licences_are_of_the_linked_versions(self):
        packages = release.load(f"{REPO}/connectors/kafka/Cargo.lock")["package"]
        linked = {p["name"]: p["version"].split("+")[-1] for p in packages}
        name = f"librdkafka-{linked['rdkafka-sys']}.txt"
        self.assertEqual(os.listdir(f"{REPO}/tools/licences/kafka"), [name])
        self.assertIn(f"OpenSSL {linked['openssl-src']} ", release.extra_licences("kafka")[0])


READELF = """
Version symbols section '.gnu.version' contains 3 entries:
  000:   0 (*local*)       2 (GLIBC_2.99)
Version needs section '.gnu.version_r' contains 2 entries:
  0x0010:   Name: GLIBC_2.2.5  Flags: none  Version: 3
  0x0020:   Name: GLIBC_2.28  Flags: none  Version: 2
  0x0030:   Name: GLIBCXX_3.4.21  Flags: none  Version: 4
"""


class GlibcTests(unittest.TestCase):
    def test_the_newest_needed_version_counts(self):
        self.assertEqual(check_glibc.needed(READELF), {"GLIBC": (2, 28), "GLIBCXX": (3, 4, 21)})
        self.assertEqual(check_glibc.problems("p", READELF), [])

    def test_a_newer_glibc_or_libstdcxx_fails(self):
        for old, new in [("GLIBC_2.28", "GLIBC_2.29"), ("GLIBC_2.28", "GLIBC_2.34"),
                         ("GLIBCXX_3.4.21", "GLIBCXX_3.4.26")]:
            with self.subTest(new=new):
                found = check_glibc.problems("p", READELF.replace(old, new))
                self.assertIn(new, found[0])

    def test_finding_nothing_is_a_failure(self):
        self.assertIn("nothing was checked", check_glibc.problems("p", "")[0])


OTOOL = """
Load command 9
      cmd LC_BUILD_VERSION
  cmdsize 32
 platform 1
    minos 11.0
      sdk 26.2
Load command 10
      cmd LC_ID_DYLIB
     name @rpath/itself (offset 24)
Load command 12
          cmd LC_LOAD_DYLIB
      cmdsize 56
         name /usr/lib/libSystem.B.dylib (offset 24)
Load command 13
          cmd LC_LOAD_WEAK_DYLIB
         name /System/Library/Frameworks/Security.framework/Versions/A/Security (offset 24)
Load command 14
          cmd LC_RPATH
         path /opt/homebrew/lib (offset 12)
"""


class MacTests(unittest.TestCase):
    def test_what_every_mac_has_is_fine(self):
        self.assertEqual(check_macos.needed(OTOOL)[0], (11, 0))
        self.assertEqual(len(check_macos.needed(OTOOL)[1]), 2)
        self.assertEqual(check_macos.problems("p", OTOOL), [])
        old = OTOOL.replace("LC_BUILD_VERSION", "LC_VERSION_MIN_MACOSX").replace("minos 11.0", "version 10.12")
        self.assertEqual(check_macos.needed(old)[0], (10, 12))

    def test_a_newer_system_or_a_library_of_this_machine_fails(self):
        for old, new, why in [("minos 11.0", "minos 26.1", "needs macOS 26.1, the limit is 11.0"),
                              ("/usr/lib/", "/opt/homebrew/lib/", "loads /opt/homebrew/lib/libSystem"),
                              ("/usr/lib/", "@rpath/", "loads @rpath/libSystem")]:
            with self.subTest(new=new):
                [found] = check_macos.problems("p", OTOOL.replace(old, new))
                self.assertIn(why, found)

    def test_finding_nothing_is_a_failure(self):
        self.assertIn("nothing was checked", check_macos.problems("p", "")[0])

    def test_everything_names_the_same_macos(self):
        oldest = ".".join(map(str, check_macos.NEWEST))
        script = pathlib.Path(REPO, "tools/build-release-macos.sh").read_text()
        self.assertIn(f"MACOSX_DEPLOYMENT_TARGET={oldest}\n", script)
        self.assertIn(f"min_macos={check_macos.NEWEST[0]}\n", pathlib.Path(REPO, "install.sh").read_text())


if __name__ == "__main__":
    unittest.main()

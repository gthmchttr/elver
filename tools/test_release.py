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
import release  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def write(root, rel, text):
    path = pathlib.Path(root, rel)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def tree(root, core="0.0.1", member="version.workspace = true", connector="0.0.1"):
    write(root, "core/Cargo.toml",
          f'[workspace]\nmembers = ["cli"]\n[workspace.package]\nversion = "{core}"\n')
    write(root, "core/cli/Cargo.toml", f'[package]\nname = "elver-cli"\n{member}\n')
    write(root, "connectors/index.toml", '[[connector]]\nname = "csv"\npath = "connectors/csv"\n')
    write(root, "connectors/csv/Cargo.toml", f'[package]\nversion = "{connector}"\n')
    for rel in ["README.md", "connectors/csv/README.md", "LICENSE-MIT", "LICENSE-APACHE",
                "bins/elver", "bins/elver-connector-csv",
                "lic/elver.txt", "lic/elver-connector-csv.txt"]:
        write(root, rel, f"{rel}\n")


class Temporary(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="release-test-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)


class VersionTests(Temporary):
    def test_the_tag_of_the_version_passes(self):
        tree(self.root)
        release.check_version("v0.0.1", self.root)

    def test_every_crate_must_have_it(self):
        for wrong in [dict(core="0.0.2"), dict(member='version = "0.0.2"'), dict(connector="0.0.2")]:
            with self.subTest(wrong=wrong):
                tree(self.root, **wrong)
                with self.assertRaisesRegex(release.Refused, "0.0.2"):
                    release.check_version("v0.0.1", self.root)

    def test_tags_that_only_resemble_the_version_are_refused(self):
        tree(self.root)
        for tag in ["0.0.1", "v0.0.1-rc1", "v0.0.10", "v0.0.2", "vv0.0.1"]:
            with self.subTest(tag=tag), self.assertRaises(release.Refused):
                release.check_version(tag, self.root)

    def test_the_real_repository_is_consistent(self):
        version = release.versions(REPO)["core/Cargo.toml"]
        release.check_version(f"v{version}", REPO)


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
    def package(self):
        tree(self.root)
        dist = os.path.join(self.root, "dist")
        for target in release.TARGETS:
            release.package(target, f"{self.root}/bins", f"{self.root}/lic", dist, self.root)
        return dist

    def test_archives_hold_the_program_readme_and_licences(self):
        dist = self.package()
        name = "elver-connector-csv-0.0.1-x86_64-unknown-linux-gnu"
        with tarfile.open(f"{dist}/{name}.tar.gz") as tar:
            modes = {m.name: m.mode for m in tar.getmembers()}
            readme = tar.extractfile(f"{name}/README.md").read()
        self.assertEqual(readme, b"connectors/csv/README.md\n")
        self.assertEqual(modes[f"{name}/elver-connector-csv"], 0o755)
        self.assertEqual(
            sorted(modes),
            [f"{name}/{f}" for f in sorted(["elver-connector-csv", "README.md", "LICENSE-MIT",
                                            "LICENSE-APACHE", "THIRD-PARTY-LICENSES.txt"])],
        )

    def test_an_empty_licence_file_is_refused(self):
        tree(self.root)
        write(self.root, "lic/elver.txt", "")
        with self.assertRaisesRegex(release.Refused, "empty"):
            release.package(release.TARGETS[0], f"{self.root}/bins", f"{self.root}/lic",
                            f"{self.root}/dist", self.root)

    def test_checksums_match_what_sha256sum_says(self):
        dist = self.package()
        release.checksums(dist, self.root)
        subprocess.run(["sha256sum", "--check", "--strict", "--quiet", "SHA256SUMS"], cwd=dist, check=True)
        self.assertEqual(len(pathlib.Path(dist, "SHA256SUMS").read_text().splitlines()), 4)

    def test_a_missing_or_extra_archive_stops_the_release(self):
        dist = self.package()
        extra = pathlib.Path(dist, "stray.tar.gz")
        extra.write_text("x")
        with self.assertRaisesRegex(release.Refused, "stray"):
            release.checksums(dist, self.root)
        extra.unlink()
        os.remove(f"{dist}/elver-0.0.1-aarch64-unknown-linux-gnu.tar.gz")
        with self.assertRaisesRegex(release.Refused, "aarch64"):
            release.checksums(dist, self.root)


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
                      release.extra_licences("elver-connector-duckdb")[0])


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


if __name__ == "__main__":
    unittest.main()

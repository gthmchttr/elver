import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_plan  # noqa: E402

INDEX = """
[[connector]]
name = "csv"
path = "connectors/csv"

[[connector]]
name = "json"
path = "connectors/json"

[[connector]]
name = "mysql"
path = "connectors/mysql"
[[connector.service]]
image = "mysql"
versions = ["8", "9"]
variable = "A"
[[connector.service]]
image = "mariadb"
versions = ["10", "11"]
variable = "B"
"""


class PlanTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = folder.name
        self.git("init")
        self.base = self.commit({"connectors/index.toml": INDEX, **{
            f"connectors/{n}/Cargo.toml": "" for n in ("csv", "json", "mysql")}})

    def git(self, *args):
        return subprocess.run(
            ["git", "-C", self.root, "-c", "user.name=t", "-c", "user.email=t@example.com",
             "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
            check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, files):
        for name, text in files.items():
            path = pathlib.Path(self.root, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        self.git("add", ".")
        self.git("commit", "-m", "x")
        return self.git("rev-parse", "HEAD")

    def plan(self, *args):
        """Versions of each connector; the one that is measured has a star, the first a dash before it."""
        jobs, measured = ci_plan.plan(*args, root=self.root)
        shown = {}
        for j in jobs:
            text = "-" * j["first"] + j["version"] + "*" * j["measure"]
            shown.setdefault(j["connector"], []).append(text)
        return shown, measured

    def change(self, *files):
        self.git("checkout", "--detach", self.base)
        return self.plan(self.base, self.commit({f: "changed" for f in files}), "")

    def test_a_connector_that_changed_gets_every_version_and_is_measured_with_the_newest(self):
        self.assertEqual(self.change("connectors/mysql/src/a.rs"), ({"mysql": ["-8", "9*", "10", "11"]}, ["mysql"]))

    def test_shared_code_gets_the_newest_version_of_each_server(self):
        self.assertEqual(self.change("core/sdk/src/a.rs"),
                         ({"csv": ["-*"], "json": ["-*"], "mysql": ["-9", "11"]}, ["core", "csv", "json"]))

    def test_the_rest_of_core_needs_only_what_is_measured(self):
        self.assertEqual(self.change("core/cli/src/a.rs"), ({"csv": ["-*"], "json": ["-*"]}, ["core", "csv", "json"]))

    def test_nothing_to_do(self):
        self.assertEqual(self.change("docs/a.md", "tools/release.py"), ({}, []))

    def test_how_servers_start_concerns_every_version(self):
        everything = {"csv": ["-*"], "json": ["-*"], "mysql": ["-8", "9*", "10", "11"]}
        self.assertEqual(self.change("tools/service.py")[0], everything)
        for base in ["", "0" * 40, "1" * 40]:
            self.assertEqual(self.plan(base, self.base, "")[0], everything)

    def test_a_release_tests_every_version_and_measures_nothing(self):
        versions = ["-8", "9", "10", "11"]
        self.assertEqual(self.plan("", self.base, "mysql"), ({"mysql": versions}, []))
        for name in ["elver", "all"]:
            self.assertEqual(self.plan("", self.base, name), ({"csv": ["-"], "json": ["-"], "mysql": versions}, []))


class PassedTests(unittest.TestCase):
    def passed(self, *runs):
        return ci_plan.passed("o/r", "ci.yml", "abc", lambda *_: [
            {"run_number": n, "conclusion": c, "head_sha": s} for n, c, s in runs])

    def test_only_a_newest_run_that_passed_on_this_commit_counts(self):
        self.assertTrue(self.passed((1, "failure", "abc"), (2, "success", "abc")))
        for runs in [(), ((1, "success", "def"),), ((1, "success", "abc"), (2, "failure", "abc")), ((1, None, "abc"),)]:
            self.assertFalse(self.passed(*runs))

    def test_no_answer_is_a_no(self):
        def fails(*_):
            raise subprocess.CalledProcessError(1, "gh")
        self.assertFalse(ci_plan.passed("o/r", "ci.yml", "abc", fails))


if __name__ == "__main__":
    unittest.main()

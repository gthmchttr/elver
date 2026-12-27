import contextlib
import io
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import coverage  # noqa: E402

INDEX = """
[[connector]]
name = "csv"
path = "connectors/csv"

[[connector]]
name = "postgres"
path = "connectors/postgres"

[[connector.service]]
versions = ["15", "19"]
variable = "ELVER_TEST_POSTGRES"
"""

SDK = {"core/sdk/src/lib.rs": {1: 0}}
CODE = """\
fn used() {}
#[cfg(test)]
mod tests {
    fn helper() {
    }
}
fn after() {}
"""


class Coverage(unittest.TestCase):
    def setUp(self):
        self.root = os.path.realpath(tempfile.mkdtemp(prefix="coverage-test-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.write("connectors/index.toml", INDEX)
        self.write("core/sdk/src/lib.rs", CODE)
        self.write("connectors/csv/src/main.rs", "\n" * 20)
        self.write("connectors/postgres/src/main.rs", "\n" * 20)
        self.results = os.path.join(self.root, "results")
        self.lcov("core", {"core/sdk/src/lib.rs": {1: 1, 7: 0}})
        self.lcov("csv", {"connectors/csv/src/main.rs": {1: 1}, **SDK})
        self.lcov("postgres", {"connectors/postgres/src/main.rs": {1: 1}, **SDK})

    def write(self, name, text):
        path = pathlib.Path(self.root, name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def lcov(self, project, files):
        text = ""
        for name, lines in files.items():
            text += f"SF:{self.root}/{name}\nFN:1,main\n"
            text += "".join(f"DA:{number},{count}\n" for number, count in lines.items())
            text += "end_of_record\n"
        self.write(f"results/{project}.lcov", text)

    def merge(self):
        return coverage.merge(self.results, self.root)

    def test_ci_measures_every_project_with_the_newest_server(self):
        self.assertEqual(coverage.jobs(coverage.projects(self.root), self.root), [
            {"project": "core", "version": ""},
            {"project": "csv", "version": ""},
            {"project": "postgres", "version": "19"},
        ])

    def test_a_change_asks_for_what_it_can_have_changed(self):
        def git(*args):
            done = subprocess.run(["git", "-C", self.root, "-c", "user.name=t", "-c", "user.email=t@example.com",
                                   "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", *args],
                                  check=True, capture_output=True, text=True)
            return done.stdout.strip()

        self.write("connectors/index.toml",
                   INDEX + '\n[[connector]]\nname = "json"\npath = "connectors/json"\n')
        git("init")
        git("add", ".")
        git("commit", "-m", "base")
        base, everything = git("rev-parse", "HEAD"), ["core", "csv", "json", "postgres"]
        for files, wanted in [
            (["docs/a.md", "connectors/index.toml"], []),
            (["connectors/postgres/src/a.rs", "README.md"], ["postgres"]),
            (["connectors/gone/src/a.rs"], []),
            (["core/files/src/a.rs"], ["core", "csv", "json"]),
            (["core/cli/src/a.rs", "connectors/postgres/a"], everything),
            (["tools/coverage.py"], everything),
        ]:
            git("checkout", "--detach", base)
            for file in files:
                with open(os.path.join(self.root, *self.made(file)), "a", encoding="utf-8") as f:
                    f.write("# x\n")
            git("add", ".")
            git("commit", "-m", "change")
            with self.subTest(files=files):
                self.assertEqual(coverage.changed(base, "HEAD", self.root), wanted)
        for unknown in ["", "0" * 40, "1" * 40]:
            self.assertEqual(coverage.changed(unknown, "HEAD", self.root), everything)

    def made(self, file):
        pathlib.Path(self.root, file).parent.mkdir(parents=True, exist_ok=True)
        return [file]

    def test_a_connector_measured_alone_is_judged_alone(self):
        os.remove(os.path.join(self.results, "core.lcov"))
        os.remove(os.path.join(self.results, "postgres.lcov"))
        total = coverage.merge(self.results, self.root, ["csv"])
        text, low = coverage.report(total, self.root, ["csv"])
        self.assertEqual(low, [])
        self.assertNotIn("core", text)
        with self.assertRaisesRegex(coverage.Failed, "postgres was not measured"):
            coverage.merge(self.results, self.root, ["csv", "postgres"])

    def test_a_connector_that_runs_a_line_of_core_counts_for_core(self):
        self.assertEqual(coverage.summary(self.merge(), "core/"), (1, 2))
        self.lcov("csv", {"connectors/csv/src/main.rs": {1: 1}, "core/sdk/src/lib.rs": {7: 3}})
        self.assertEqual(coverage.summary(self.merge(), "core/"), (2, 2))

    def test_a_connector_answers_for_its_own_files_only(self):
        self.lcov("csv", {"connectors/csv/src/main.rs": {1: 1}, "core/sdk/src/lib.rs": {1: 0}})
        self.assertEqual(coverage.summary(self.merge(), "connectors/csv/"), (1, 1))

    def test_tests_count_neither_way(self):
        self.lcov("core", {
            "core/sdk/src/lib.rs": {1: 1, 3: 1, 4: 0, 5: 1, 6: 0, 7: 0},
            "core/testkit/src/lib.rs": {1: 0},
            "core/runner/tests/runs.rs": {1: 1},
            "connectors/csv/tests/files.rs": {1: 1},
        })
        total = self.merge()
        self.assertEqual(total["core/sdk/src/lib.rs"], {1: 1, 7: 0})
        self.assertEqual(coverage.summary(total, ""), (3, 4))

    def test_a_file_with_nothing_but_tests_counts_neither_way(self):
        self.write("core/cloud/src/lib.rs", "#[cfg(test)]\nmod live;\nmod store;\n")
        self.write("core/cloud/src/store.rs", "#[cfg(test)]\npub(crate) mod fakes;\n")
        files = ["lib.rs", "live.rs", "store.rs", "store/fakes.rs"]
        for name in files[1::2]:
            self.write(f"core/cloud/src/{name}", "fn f() {}\n")
        # The compiler says nothing about a file that has only modules.
        cloud = {f"core/cloud/src/{name}": {4: 0} for name in files[1:]}
        self.lcov("core", {"core/sdk/src/lib.rs": {1: 1}, **cloud})
        measured = [name for name in self.merge() if name.startswith("core/cloud/")]
        self.assertEqual(measured, ["core/cloud/src/store.rs"])

    def test_a_line_that_appears_twice_was_run_if_one_of_them_was(self):
        path = os.path.join(self.results, "core.lcov")
        self.write("results/core.lcov",
                   f"SF:{self.root}/core/sdk/src/lib.rs\nDA:1,0\nDA:1,2\nDA:1,0\nend_of_record\n")
        self.assertEqual(coverage.read(path, self.root), {"core/sdk/src/lib.rs": {1: 2}})

    def test_a_missing_or_empty_result_is_no_success(self):
        self.write("results/csv.lcov", "")
        with self.assertRaisesRegex(coverage.Failed, "says nothing about core/sdk/"):
            self.merge()
        self.lcov("csv", SDK)
        with self.assertRaisesRegex(coverage.Failed, "says nothing about connectors/csv/"):
            self.merge()
        os.remove(os.path.join(self.results, "csv.lcov"))
        with self.assertRaisesRegex(coverage.Failed, "csv was not measured"):
            self.merge()

    def test_the_floor_is_not_rounded(self):
        def low(run, lines):
            counts = {n: int(n <= run) for n in range(1, lines + 1)}
            self.lcov("csv", {"connectors/csv/src/main.rs": counts, **SDK})
            return coverage.report(self.merge(), self.root)[1]

        self.lcov("core", {"core/sdk/src/lib.rs": {1: 1}})
        self.assertEqual(low(9, 10), [])
        self.assertEqual(low(89_999, 100_000), ["csv"])

    def test_the_report_names_low_projects_and_files(self):
        text, low = coverage.report(self.merge(), self.root)
        self.assertEqual(low, ["core"])
        self.assertRegex(text, r"core +1 +2 +50\.00%")
        self.assertRegex(text, r"csv +1 +1 +100\.00%")
        self.assertIn("50.00%  core/sdk/src/lib.rs", text)
        self.assertNotIn("connectors/csv/src/main.rs", text)

    def test_missing_lines_are_ranges_over_lines_without_code(self):
        self.assertEqual(coverage.missing({1: 1, 2: 0, 3: 0, 5: 0, 6: 2, 9: 0}), "2-5, 9")
        self.assertEqual(coverage.missing({1: 1}), "")

    def test_what_belongs_to_a_test_item(self):
        text = "a\n#[cfg(test)]\nmod t;\nb\nmod x {\n    #[cfg(test)]\n    fn f() {\n        {}\n    }\n    c\n}\n"
        self.assertEqual(coverage.test_lines(text), {2, 3, 6, 7, 8, 9})
        text = "#[cfg(test)]\nuse a;\nfn f() {\n}\n#[cfg(test)]\nmod t {\n    use b;\n}\nfn g() {}\n"
        self.assertEqual(coverage.test_lines(text), {1, 2, 5, 6, 7, 8})

    def test_tests_that_would_skip_their_server_are_not_measured(self):
        with mock.patch.dict(os.environ, clear=True):
            with self.assertRaisesRegex(coverage.Failed, "set ELVER_TEST_POSTGRES"):
                coverage.measure("postgres", self.root)
        with self.assertRaisesRegex(coverage.Failed, "no project nope"):
            coverage.measure("nope", self.root)

    def test_the_exit_code_says_whether_it_is_enough(self):
        def run(*args):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), \
                    mock.patch.object(coverage, "ROOT", self.root), \
                    mock.patch.object(coverage.merge, "__defaults__", (self.root, None)), \
                    mock.patch.object(coverage.projects, "__defaults__", (self.root,)), \
                    mock.patch.object(coverage.report, "__defaults__", (self.root, None)):
                return coverage.main(["coverage.py", *args]), out.getvalue(), err.getvalue()

        code, out, err = run("report", self.results)
        self.assertEqual((code, err), (1, "coverage.py: below 90%: core\n"))
        self.assertIn("50.00%", out)
        self.lcov("core", {"core/sdk/src/lib.rs": {1: 1, 7: 1}})
        self.assertEqual(run("report", self.results)[0], 0)
        self.assertEqual(run("report", self.results, "csv")[0], 0)
        self.assertEqual(run("report", self.results, "oracle")[0], 1)
        self.assertEqual(run("nonsense")[0], 2)


if __name__ == "__main__":
    unittest.main()

import json
import os
import pathlib
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_index  # noqa: E402
import nightly_report  # noqa: E402
import service  # noqa: E402

POSTGRES = """
[[connector]]
name = "csv"
path = "connectors/csv"

[[connector]]
name = "postgres"
path = "connectors/postgres"

[[connector.service]]
image = "postgres"
versions = ["15", "19"]
port = 5432
variable = "ELVER_TEST_POSTGRES"
url = "postgres://postgres:secret@127.0.0.1:5432"
ready = ["pg_isready", "-h", "127.0.0.1"]
environment = { POSTGRES_PASSWORD = "secret" }
args = ["-c", "wal_level=logical"]
"""


# Another server for the same connector.
OTHER = """
[[connector.service]]
image = "other"
versions = ["8"]
port = 3306
variable = "ELVER_TEST_OTHER"
url = "other://127.0.0.1"
ready = ["true"]
"""


class Index(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="service-test-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        for name in ["csv", "postgres"]:
            path = pathlib.Path(self.root, "connectors", name, "Cargo.toml")
            path.parent.mkdir(parents=True)
            path.write_text("")
        self.index(POSTGRES)

    def index(self, text):
        pathlib.Path(self.root, "connectors/index.toml").write_text(text)

    def test_a_full_service_is_valid(self):
        self.assertEqual(check_index.problems(self.root), [])

    def test_bad_service_fields_are_reported(self):
        for old, new, message in [
            ('image = "postgres"', 'image = "postgres:15"', "image"),
            ('image = "postgres"', 'image = "--privileged"', "image"),
            ('versions = ["15", "19"]', "versions = []", "versions"),
            ('versions = ["15", "19"]', 'versions = ["15", "15"]', "versions"),
            ('versions = ["15", "19"]', "versions = [15]", "versions"),
            ("port = 5432", "port = true", "port"),
            ('"ELVER_TEST_POSTGRES"', '"PATH"', "variable"),
            ('url = "postgres:', 'url = "a\\nPATH=b postgres:', "url"),
            ('ready = ["pg_isready", "-h", "127.0.0.1"]', 'ready = "pg_isready"', "ready"),
            ('POSTGRES_PASSWORD = "secret"', "POSTGRES_PASSWORD = 1", "environment"),
            ('args = ["-c", "wal_level=logical"]', "args = [1]", "args"),
            ('image = "postgres"\n', "", "lacks ['image']"),
            ("port = 5432", 'port = 5432\nmacos = "/bin/sh"', "macos must be a script"),
            ("port = 5432", "port = 5432\ncolour = 1", "unknown keys ['colour']"),
        ]:
            with self.subTest(new=new):
                self.assertIn(old, POSTGRES)
                self.index(POSTGRES.replace(old, new))
                problems = check_index.problems(self.root)
                self.assertEqual(len(problems), 1, problems)
                self.assertIn(message, problems[0])

    def test_one_job_for_each_version(self):
        self.assertEqual(
            service.matrix(["csv", "postgres"], self.root),
            [{"connector": "csv", "version": ""}, {"connector": "postgres", "version": "15"},
             {"connector": "postgres", "version": "19"}],
        )
        self.assertEqual(service.matrix([], self.root), [])
        self.index(POSTGRES + OTHER)
        jobs = service.matrix(["postgres"], self.root)
        self.assertEqual([j["version"] for j in jobs], ["15", "19", "8"])
        self.assertEqual(check_index.problems(self.root), [])

    def test_services_of_a_connector_can_be_told_apart(self):
        for text, message in [
            (POSTGRES + OTHER.replace('"8"', '"19"'), "same versions"),
            (POSTGRES + OTHER.replace("_OTHER", "_POSTGRES"), "same variable"),
            (POSTGRES + OTHER.replace("port = 3306\n", ""), "lacks ['port']"),
            (POSTGRES.replace("[[connector.service]]", "[connector.service]"), "must be written as"),
        ]:
            with self.subTest(message=message):
                self.index(text)
                [problem] = check_index.problems(self.root)
                self.assertIn(message, problem)

    def test_connectors_that_know_object_stores_get_one(self):
        names = ["csv", "postgres"]
        self.assertEqual(service.stores(names, self.root), [])
        self.index(POSTGRES.replace('"connectors/csv"', '"connectors/csv"\nstores = true'))
        self.assertEqual(check_index.problems(self.root), [])
        self.assertEqual(service.matrix(names, self.root)[0], {"connector": "csv", "version": "", "store": "rustfs"})
        self.assertEqual(service.stores(names, self.root),
                         [{"connector": "csv", "version": "", "store": s} for s in ("rustfs", "minio", "azurite")])
        self.index(POSTGRES.replace('"connectors/csv"', '"connectors/csv"\nstores = 1'))
        self.assertIn("stores must be true", check_index.problems(self.root)[0])

    def start(self, docker, version="19", attempts=3):
        """Runs `start` with a docker that is a shell script. Returns its calls and $GITHUB_ENV."""
        root = pathlib.Path(self.root)
        calls, environment = root / "calls", root / "env"
        environment.write_text("")
        (root / "docker").write_text(f'#!/bin/sh\necho "$@" >> "{calls}"\n{docker}\n')
        (root / "docker").chmod(0o755)
        path = f"{root}:{os.environ['PATH']}"
        with mock.patch.dict(os.environ, {"PATH": path, "GITHUB_ENV": str(environment)}):
            try:
                service.start("postgres", version, self.root, attempts=attempts, pause=0)
            finally:
                self.calls = calls.read_text().splitlines() if calls.exists() else []
                self.environment = environment.read_text()

    def test_starts_waits_and_hands_over_the_address(self):
        # Ready on the second try.
        self.start(f'[ "$1" != exec ] || [ -e "{self.root}/second" ] || {{ touch "{self.root}/second"; exit 1; }}')
        self.assertEqual(
            self.calls[0],
            "run --detach --name elver-test-service --publish 127.0.0.1:5432:5432 "
            "--env POSTGRES_PASSWORD=secret postgres:19 -c wal_level=logical",
        )
        self.assertEqual(self.calls[1:], ["exec elver-test-service pg_isready -h 127.0.0.1"] * 2)
        self.assertEqual(self.environment,
                         "ELVER_TEST_POSTGRES=postgres://postgres:secret@127.0.0.1:5432\n")

    def test_the_version_says_which_server_to_start(self):
        self.index(POSTGRES + OTHER)
        self.start("exit 0", version="8")
        self.assertTrue(self.calls[0].endswith("--publish 127.0.0.1:3306:3306 other:8"), self.calls)
        self.assertEqual(self.environment, "ELVER_TEST_OTHER=other://127.0.0.1\n")
        with self.assertRaisesRegex(service.Failed, "lists no version 9"):
            self.start("exit 0", version="9")

    def test_a_server_that_never_answers_fails(self):
        with self.assertRaisesRegex(service.Failed, "did not become ready"):
            self.start('[ "$1" != exec ] || exit 1')
        self.assertEqual(self.calls[-1], "logs elver-test-service")
        self.assertEqual(self.environment, "")

    def test_on_a_mac_a_script_starts_it(self):
        self.assertEqual(service.matrix_macos(["csv", "postgres"], self.root), [{"connector": "csv"}])
        self.index(POSTGRES + 'macos = "tools/pg.sh"\n' + OTHER)
        self.assertEqual(check_index.problems(self.root), [])
        self.assertEqual(service.matrix_macos(["postgres"], self.root), [{"connector": "postgres"}])
        root = pathlib.Path(self.root)
        (root / "tools").mkdir()
        (root / "tools/pg.sh").write_text(f'#!/bin/sh\necho "$@" >"{root}/calls"\n')
        (root / "tools/pg.sh").chmod(0o755)
        with mock.patch.dict(os.environ, {"GITHUB_ENV": str(root / "env")}):
            service.start_macos("csv", self.root)
            self.assertFalse((root / "env").exists())
            service.start_macos("postgres", self.root)
        self.assertEqual((root / "calls").read_text(), "5432 -c wal_level=logical\n")
        self.assertEqual((root / "env").read_text(),
                         "ELVER_TEST_POSTGRES=postgres://postgres:secret@127.0.0.1:5432\n")

    def test_the_real_servers_have_their_scripts(self):
        for name, found in service.services().items():
            for script in [s["macos"] for s in found if "macos" in s]:
                self.assertTrue(os.access(os.path.join(service.ROOT, script), os.X_OK), name)

    def test_no_version_starts_nothing(self):
        self.start("exit 1", version="")
        self.assertEqual(self.calls, [])


class Report(unittest.TestCase):
    def results(self, **failed):
        jobs = ["plan", "conformance", "newest-core", "newest", "advisories"]
        return {j: {"result": failed.get(j.replace("-", "_"), "success")} for j in jobs}

    def test_success_says_nothing(self):
        self.assertIsNone(nightly_report.body(self.results(), "7", "url"))

    def test_failures_are_listed_with_the_seed(self):
        text = nightly_report.body(self.results(conformance="failure", newest="failure"), "7", "url")
        self.assertIn("- `conformance`: failure\n", text)
        self.assertIn("- `newest`: failure (newest dependency versions", text)
        self.assertIn("`7`", text)
        self.assertNotIn("advisories", text)

    def test_skipped_jobs_count_as_failures(self):
        self.assertIsNotNone(nightly_report.body(self.results(advisories="skipped"), "", "url"))

    def post(self, issues):
        calls = []

        def gh(*args, stdin=None):
            calls.append((args, stdin))
            return json.dumps(issues)

        nightly_report.report("o/r", "text", gh)
        return calls[1:]

    def test_opens_an_issue_when_there_is_none(self):
        others = [{"number": 1, "title": "Something else"},
                  {"number": 2, "title": nightly_report.TITLE, "pull_request": {}}]
        [(args, stdin)] = self.post(others)
        self.assertEqual(args[:2], ("issue", "create"))
        self.assertEqual(stdin, "text")

    def test_adds_to_the_open_issue(self):
        [(args, _)] = self.post([{"number": 9, "title": nightly_report.TITLE},
                                 {"number": 4, "title": nightly_report.TITLE}])
        self.assertEqual(args[:3], ("issue", "comment", "4"))


if __name__ == "__main__":
    unittest.main()

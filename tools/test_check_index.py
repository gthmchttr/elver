import os
import pathlib
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import check_index  # noqa: E402


class CheckIndexTests(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="index-test-")
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)

    def write(self, rel, text=""):
        path = pathlib.Path(self.root, rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def connector(self, name):
        self.write(f"connectors/{name}/Cargo.toml", f'[package]\nname = "elver-connector-{name}"\n')

    def index(self, *entries):
        blocks = "".join(
            f'[[connector]]\nname = "{n}"\npath = "{p}"\n\n' for n, p in entries
        )
        self.write("connectors/index.toml", "# comment only\n" + blocks)

    def problems(self):
        return check_index.problems(self.root)

    def test_empty_index_and_no_connectors_passes(self):
        self.index()
        self.assertEqual(self.problems(), [])

    def test_matching_index_passes(self):
        self.connector("alpha")
        self.connector("beta-2")
        self.index(("alpha", "connectors/alpha"), ("beta-2", "connectors/beta-2"))
        self.assertEqual(self.problems(), [])

    def test_connector_missing_from_index_fails(self):
        self.connector("alpha")
        self.connector("beta")
        self.index(("alpha", "connectors/alpha"))
        self.assertEqual(self.problems(), ["connectors/beta: missing from connectors/index.toml"])

    def test_entry_without_directory_fails(self):
        self.index(("ghost", "connectors/ghost"))
        self.assertEqual(len(self.problems()), 1)
        self.assertIn("no connector directory", self.problems()[0])

    def test_entry_for_directory_without_cargo_toml_fails(self):
        self.write("connectors/alpha/README.md", "not a connector\n")
        self.index(("alpha", "connectors/alpha"))
        self.assertIn("no connector directory", self.problems()[0])

    def test_wrong_path_fails(self):
        self.connector("alpha")
        self.index(("alpha", "alpha"))
        self.assertIn("path must be connectors/alpha", self.problems()[0])

    def test_duplicate_entry_fails(self):
        self.connector("alpha")
        self.index(("alpha", "connectors/alpha"), ("alpha", "connectors/alpha"))
        self.assertIn("listed twice", self.problems()[0])

    def test_underscore_directories_need_no_entry(self):
        self.connector("_template")
        self.index()
        self.assertEqual(self.problems(), [])

    def test_bad_names_fail(self):
        self.connector("Alpha")
        self.index(("Alpha", "connectors/Alpha"))
        messages = self.problems()
        self.assertTrue(any("directory name must be" in m for m in messages), messages)
        self.assertTrue(any("name 'Alpha' must be" in m for m in messages), messages)

    def test_protocol_version_field_is_rejected(self):
        self.connector("alpha")
        self.write(
            "connectors/index.toml",
            '[[connector]]\nname = "alpha"\npath = "connectors/alpha"\nprotocol = "0.2"\n',
        )
        self.assertIn("unknown keys ['protocol']", self.problems()[0])

    def test_names_with_a_meaning_are_refused(self):
        for name in ["elver", "all"]:
            self.connector(name)
            self.index((name, f"connectors/{name}"))
            self.assertIn(f"cannot be named {name}", self.problems()[0])

    def test_the_release_button_offers_every_connector(self):
        self.connector("beta")
        self.connector("alpha")
        self.index(("beta", "connectors/beta"), ("alpha", "connectors/alpha"))
        for names, good in [("elver alpha beta all", True), ("elver alpha beta", False),
                            ("elver alpha all", False), ("elver beta alpha all", False)]:
            lines = "".join(f"          - {n}\n" for n in names.split())
            self.write(".github/workflows/release.yml", f"on:\n        options:\n{lines}  pull_request:\n")
            with self.subTest(names=names):
                self.assertEqual(self.problems() == [], good, self.problems())
        self.write(".github/workflows/release.yml", "on: push\n")
        self.assertIn("options must be", self.problems()[0])

    def test_missing_index_fails(self):
        self.connector("alpha")
        self.assertIn("cannot read", self.problems()[0])

    def test_real_repository_index_passes(self):
        repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.assertEqual(check_index.problems(repo), [])


if __name__ == "__main__":
    unittest.main()

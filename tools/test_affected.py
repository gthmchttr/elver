import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import affected  # noqa: E402

GIT_ENV = {
    "GIT_AUTHOR_NAME": "test",
    "GIT_AUTHOR_EMAIL": "test@example.invalid",
    "GIT_COMMITTER_NAME": "test",
    "GIT_COMMITTER_EMAIL": "test@example.invalid",
    "GIT_CONFIG_NOSYSTEM": "1",
    "HOME": "/nonexistent",
}


def run_git(repo, *args):
    env = dict(os.environ, **GIT_ENV)
    proc = subprocess.run(
        ["git", "-C", repo, "-c", "commit.gpgsign=false", *args],
        capture_output=True,
        env=env,
        check=True,
    )
    return proc.stdout.decode().strip()


class Repo:
    """A throwaway repository. Each commit() writes the given files and deletes the given paths."""

    def __init__(self):
        self.dir = tempfile.mkdtemp(prefix="affected-test-")
        run_git(self.dir, "init", "-q", "-b", "main")
        self.head = None

    def close(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def commit(self, files=(), delete=(), message="change"):
        self.counter = getattr(self, "counter", 0) + 1
        for rel in files:
            path = pathlib.Path(self.dir, rel)
            path.parent.mkdir(parents=True, exist_ok=True)
            # Unique content, so that a rewrite is a real change to git.
            path.write_text(f"{rel} {self.counter}\n")
        for rel in delete:
            pathlib.Path(self.dir, rel).unlink()
        run_git(self.dir, "add", "-A")
        run_git(self.dir, "commit", "-q", "--allow-empty", "-m", message)
        self.head = run_git(self.dir, "rev-parse", "HEAD")
        return self.head

    def connector(self, name, files=("src/main.rs",)):
        return self.commit(
            [f"connectors/{name}/Cargo.toml", *[f"connectors/{name}/{f}" for f in files]]
        )


def connector_files(name):
    return [f"connectors/{name}/Cargo.toml", f"connectors/{name}/src/main.rs"]


class AffectedTests(unittest.TestCase):
    def setUp(self):
        self.repo = Repo()
        self.addCleanup(self.repo.close)

    def run_affected(self, base, head=None):
        return affected.affected(self.repo.dir, base, head or self.repo.head)

    def base_with(self, *connectors, extra=()):
        files = [f for name in connectors for f in connector_files(name)]
        return self.repo.commit([*files, *extra], message="base")

    def test_change_in_one_connector_selects_only_it(self):
        base = self.base_with("alpha", "beta")
        head = self.repo.commit(["connectors/beta/src/main.rs"])
        self.assertEqual(self.run_affected(base, head), ["beta"])

    def test_several_connectors_are_selected_sorted(self):
        base = self.base_with("alpha", "beta", "gamma")
        head = self.repo.commit(["connectors/gamma/src/main.rs", "connectors/alpha/src/x.rs"])
        self.assertEqual(self.run_affected(base, head), ["alpha", "gamma"])

    def test_paths_with_spaces_are_handled(self):
        base = self.base_with("alpha")
        head = self.repo.commit(["connectors/alpha/src/with space.rs"])
        self.assertEqual(self.run_affected(base, head), ["alpha"])

    def test_shared_trigger_paths_select_every_connector(self):
        for trigger in ["core/protocol/src/lib.rs", "core/sdk/src/lib.rs", "core/avro/src/lib.rs",
                        "core/files/src/lib.rs", "core/lake/src/lib.rs",
                        "core/testkit/src/lib.rs", "tools/affected.py",
                        "tools/ci_plan.py", ".github/workflows/connectors.yml", "connectors/index.toml"]:
            with self.subTest(trigger=trigger):
                base = self.base_with("alpha", "beta", "gamma")
                head = self.repo.commit([trigger])
                self.assertEqual(self.run_affected(base, head), ["alpha", "beta", "gamma"])

    def test_docs_and_other_core_crates_select_nothing(self):
        for changed in ["docs/design.md", "README.md", "core/runner/src/lib.rs",
                        "core/config/src/lib.rs", "core/Cargo.lock", "tools/release.py",
                        ".github/workflows/release.yml", ".github/workflows/ci.yml"]:
            with self.subTest(changed=changed):
                base = self.base_with("alpha")
                head = self.repo.commit([changed])
                self.assertEqual(self.run_affected(base, head), [])

    def test_deleted_connector_is_not_selected(self):
        base = self.base_with("alpha", "old")
        head = self.repo.commit(delete=connector_files("old"))
        self.assertEqual(self.run_affected(base, head), [])

    def test_deleted_connector_with_trigger_selects_only_live_ones(self):
        base = self.base_with("alpha", "old")
        head = self.repo.commit(["core/sdk/src/lib.rs"], delete=connector_files("old"))
        self.assertEqual(self.run_affected(base, head), ["alpha"])

    def test_connector_whose_cargo_toml_was_removed_is_not_selected(self):
        base = self.base_with("alpha")
        head = self.repo.commit(delete=["connectors/alpha/Cargo.toml"])
        self.assertEqual(self.run_affected(base, head), [])

    def test_new_connector_is_selected(self):
        base = self.base_with("alpha")
        head = self.repo.connector("fresh")
        self.assertEqual(self.run_affected(base, head), ["fresh"])

    def test_directory_without_cargo_toml_is_not_a_connector(self):
        base = self.base_with("alpha")
        head = self.repo.commit(["connectors/notes/README.md"])
        self.assertEqual(self.run_affected(base, head), [])

    def test_directory_without_cargo_toml_is_not_selected_by_trigger(self):
        base = self.base_with("alpha")
        head = self.repo.commit(["core/sdk/src/lib.rs", "connectors/notes/README.md"])
        self.assertEqual(self.run_affected(base, head), ["alpha"])

    def test_underscore_directories_are_ignored(self):
        base = self.base_with("alpha", "_template")
        head = self.repo.commit(["connectors/_template/src/main.rs"])
        self.assertEqual(self.run_affected(base, head), [])
        head = self.repo.commit(["core/sdk/src/lib.rs"])
        self.assertEqual(self.run_affected(base, head), ["alpha"])

    def test_no_connectors_and_no_changes_gives_empty_list(self):
        base = self.repo.commit(["docs/design.md"])
        head = self.repo.commit(["docs/connectors.md"])
        self.assertEqual(self.run_affected(base, head), [])

    def test_trigger_with_no_connectors_gives_empty_list(self):
        base = self.repo.commit(["docs/design.md"])
        head = self.repo.commit(["core/sdk/src/lib.rs"])
        self.assertEqual(self.run_affected(base, head), [])

    def test_all_zero_base_selects_all(self):
        self.base_with("alpha", "beta")
        self.repo.commit(["docs/design.md"])
        for zeros in ["0" * 40, "0" * 64]:
            with self.subTest(zeros=len(zeros)):
                self.assertEqual(self.run_affected(zeros), ["alpha", "beta"])

    def test_empty_base_selects_all(self):
        self.base_with("alpha", "beta")
        self.assertEqual(self.run_affected(""), ["alpha", "beta"])

    def test_missing_base_commit_selects_all(self):
        self.base_with("alpha", "beta")
        self.assertEqual(self.run_affected("1234567890abcdef1234567890abcdef12345678"),
                         ["alpha", "beta"])

    def test_missing_base_with_no_connectors_gives_empty_list(self):
        self.repo.commit(["docs/design.md"])
        self.assertEqual(self.run_affected("1234567890abcdef1234567890abcdef12345678"), [])

    def test_missing_head_is_an_error(self):
        self.base_with("alpha")
        with self.assertRaises(affected.GitError):
            self.run_affected(self.repo.head, "1234567890abcdef1234567890abcdef12345678")

    def test_uncommitted_changes_are_ignored(self):
        base = self.base_with("alpha")
        pathlib.Path(self.repo.dir, "connectors/alpha/src/dirty.rs").write_text("x\n")
        self.assertEqual(self.run_affected(base, self.repo.head), [])


class CliTests(unittest.TestCase):
    def test_wrong_arguments_exit_2(self):
        proc = subprocess.run([sys.executable, affected.__file__, "only-one"],
                              capture_output=True, check=False)
        self.assertEqual(proc.returncode, 2)


if __name__ == "__main__":
    unittest.main()

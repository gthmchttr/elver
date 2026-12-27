import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
import urllib.error
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cloud_service  # noqa: E402


class CloudService(unittest.TestCase):
    def start(self, name, *answers):
        """Runs `start` with these answers to the attempts to make a bucket."""
        opener = mock.Mock()
        opener.open.side_effect = answers
        with (mock.patch.object(cloud_service.subprocess, "run") as run,
              mock.patch.object(cloud_service.urllib.request, "build_opener", return_value=opener),
              contextlib.redirect_stdout(io.StringIO()) as out):
            cloud_service.start(name, attempts=2, pause=0)
        return run.call_args.args[0], opener.open.call_args.args[0], out.getvalue()

    def test_starts_makes_a_bucket_and_hands_over_the_settings(self):
        for name, scheme in [("rustfs", "s3"), ("minio", "s3"), ("azurite", "az")]:
            with tempfile.NamedTemporaryFile("r", suffix=".env") as env:
                with mock.patch.dict(os.environ, {"GITHUB_ENV": env.name}):
                    command, request, out = self.start(name, OSError("not yet"), mock.Mock())
                self.assertEqual(env.read(), out)
            self.assertEqual(command[:2], ["docker", "run"])
            self.assertIn(f"elver-cloud-{name}", command)
            self.assertIn("127.0.0.1:", command[command.index("--publish") + 1])
            self.assertEqual(request.get_method(), "PUT")
            self.assertIn("/elver-test", request.full_url)
            variable, _, value = out.strip().partition("=")
            self.assertEqual(variable, "ELVER_TEST_CLOUD")
            self.assertEqual(list(json.loads(value)), [f"{scheme}://elver-test"])

    def test_a_bucket_that_is_there_is_enough(self):
        self.start("minio", urllib.error.HTTPError("http://x", 409, "Conflict", {}, io.BytesIO()))

    def test_a_server_that_never_answers_fails(self):
        with self.assertRaisesRegex(SystemExit, "rustfs did not become ready: no"):
            self.start("rustfs", OSError("no"), OSError("no"))

    def test_anything_else_shows_how_to_use_it(self):
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(cloud_service.main(["x", "start", "gcs"]), 2)
        self.assertIn("rustfs, minio or azurite", err.getvalue())


if __name__ == "__main__":
    unittest.main()

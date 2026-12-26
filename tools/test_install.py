"""install.sh against a local web server laid out like the releases page."""

import functools
import hashlib
import http.server
import io
import os
import pathlib
import shutil
import subprocess
import tarfile
import tempfile
import threading
import unittest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO, "install.sh")
MAC = os.uname().sysname == "Darwin"
ARCH = {"arm64": "aarch64"}.get(os.uname().machine, os.uname().machine)
TARGET = f"{ARCH}-{'apple-darwin' if MAC else 'unknown-linux-gnu'}"
# dash where there is one: it is the strictest `sh` people run.
SH = shutil.which("dash") or "sh"


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *args):
        pass


class InstallTests(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="install-test-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.site = self.root / "site"
        self.bin = self.root / "bin"
        self.publish("0.0.1", latest=True)
        handler = functools.partial(Quiet, directory=str(self.site))
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.url = f"http://127.0.0.1:{server.server_port}"

    def publish(self, version, latest=False, programs=("elver",), target=TARGET):
        folder = self.site / "download" / f"v{version}"
        folder.mkdir(parents=True)
        sums = ""
        for program in programs:
            name = f"{program}-{version}-{target}"
            # It says what it was asked for, and knows only one connector.
            data = (f'#!/bin/sh\necho {program} {version} "$@"\n'
                    'case " $* " in *" oracle "*) echo "there is no connector oracle" >&2; exit 2 ;; esac\n').encode()
            with tarfile.open(folder / f"{name}.tar.gz", "w:gz") as tar:
                info = tarfile.TarInfo(f"{name}/{program}")
                info.size, info.mode = len(data), 0o755
                tar.addfile(info, io.BytesIO(data))
            digest = hashlib.sha256((folder / f"{name}.tar.gz").read_bytes()).hexdigest()
            sums += f"{digest}  {name}.tar.gz\n"
        (folder / "SHA256SUMS").write_text(sums)
        if latest:
            (self.site / "latest").mkdir()
            (self.site / "latest" / "download").symlink_to(folder)
        return folder

    def install(self, *args, env=None, path=None):
        env = {"PATH": path or os.environ["PATH"], "HOME": str(self.root / "home"),
               "ELVER_BASE_URL": self.url, "TMPDIR": str(self.root), **(env or {})}
        # Proxies of the machine running the test have no business with 127.0.0.1.
        return subprocess.run([SH, SCRIPT, *args], env=env, capture_output=True, text=True,
                              check=False, timeout=60)

    def installed(self):
        return sorted(os.listdir(self.bin)) if self.bin.exists() else []

    def assert_nothing(self, result, *messages):
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for message in messages:
            self.assertIn(message, result.stderr)
        self.assertEqual(self.installed(), [])
        self.assertEqual(list(self.root.glob("tmp*")), [], "temporary files left behind")

    def output(self, program):
        return subprocess.run([self.bin / program], capture_output=True, text=True, check=True).stdout

    def test_elver_installs_the_named_connectors(self):
        result = self.install("--dir", str(self.bin), "csv", "sqlite@0.1.0")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.installed(), ["elver"])
        self.assertIn(f"elver 0.0.1 install --dir {self.bin} csv sqlite@0.1.0\n", result.stdout)
        self.assertIn(f"Add {self.bin} to your PATH", result.stdout)

    def test_connectors_that_fail_are_not_called_installed(self):
        result = self.install("--dir", str(self.bin), "csv", "oracle")
        self.assertEqual(result.returncode, 1)
        self.assertIn("there is no connector oracle", result.stderr)
        self.assertIn(f"elver is installed, but no connectors are. Try again with: {self.bin}/elver install csv oracle",
                      result.stderr)
        self.assertEqual(self.installed(), ["elver"])

    def test_the_default_directory_is_in_home(self):
        result = self.install()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue((self.root / "home/.local/bin/elver").exists())
        self.assertIn("elver install postgres duckdb", result.stdout)

    def test_a_chosen_version_and_the_latest(self):
        self.publish("0.0.2")
        self.assertEqual(self.install("--dir", str(self.bin)).returncode, 0)
        self.assertEqual(self.output("elver"), "elver 0.0.1\n")
        self.assertEqual(self.install("--dir", str(self.bin), "--version", "v0.0.2").returncode, 0)
        self.assertEqual(self.output("elver"), "elver 0.0.2\n")

    def test_a_release_of_something_else_is_refused(self):
        folder = self.publish("0.0.3", programs=("elver-connector-csv",))
        (self.site / "latest" / "download").unlink()
        (self.site / "latest" / "download").symlink_to(folder)
        self.assert_nothing(self.install("--dir", str(self.bin)), "this release has no elver")

    def test_a_missing_release_is_explained(self):
        result = self.install("--dir", str(self.bin), "--version", "9.9.9")
        self.assert_nothing(result, "is there such a release")

    def test_a_corrupted_archive_installs_nothing(self):
        archive = self.site / "download/v0.0.1" / f"elver-0.0.1-{TARGET}.tar.gz"
        data = bytearray(archive.read_bytes())
        data[len(data) // 2] ^= 1
        archive.write_bytes(data)
        result = self.install("--dir", str(self.bin), "csv", "sqlite")
        self.assert_nothing(result, "is damaged", "Nothing was installed")

    def test_a_failure_keeps_what_was_there(self):
        self.assertEqual(self.install("--dir", str(self.bin)).returncode, 0)
        folder = self.publish("0.0.2")
        (folder / f"elver-0.0.2-{TARGET}.tar.gz").write_bytes(b"half")
        self.assertEqual(self.install("--dir", str(self.bin), "--version", "0.0.2").returncode, 1)
        self.assertEqual(self.output("elver"), "elver 0.0.1\n")
        self.assertEqual(self.installed(), ["elver"])

    def test_a_directory_in_the_way_installs_nothing(self):
        (self.bin / "elver").mkdir(parents=True)
        result = self.install("--dir", str(self.bin), "csv")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(self.installed(), ["elver"])
        self.assertEqual(list((self.bin / "elver").iterdir()), [])

    def test_bad_arguments_are_refused(self):
        for args in [["../x"], ["a b"], [""], ["--version", "1;rm"], ["--dir"], ["--nope"]]:
            with self.subTest(args=args):
                self.assert_nothing(self.install(*args))

    def fake(self, name, script):
        fakes = self.root / "fakes"
        fakes.mkdir(exist_ok=True)
        (fakes / name).write_text(f"#!/bin/sh\n{script}\n")
        (fakes / name).chmod(0o755)
        return f"{fakes}:{os.environ['PATH']}"

    def test_systems_that_cannot_run_the_programs_are_told_why(self):
        for name, script, message in [
            ("uname", 'if [ "$1" = -s ]; then echo FreeBSD; else echo x86_64; fi', "Linux and macOS only"),
            ("uname", 'if [ "$1" = -s ]; then echo Linux; else echo riscv64; fi', "no release for riscv64"),
            ("sw_vers", "echo 10.15.7", "need macOS 11 or newer; this system has 10.15.7"),
            ("getconf", "echo glibc 2.17", "this system has 2.17"),
            ("getconf", "exit 1", "no glibc"),
        ]:
            with self.subTest(message=message):
                system = {"sw_vers": "Darwin", "getconf": "Linux"}.get(name)
                if system:
                    self.fake("uname", f'if [ "$1" = -s ]; then echo {system}; else echo x86_64; fi')
                path = self.fake(name, script)
                self.assert_nothing(self.install("--dir", str(self.bin), path=path), message)
                shutil.rmtree(self.root / "fakes")

    def test_a_mac_gets_the_archive_for_its_processor(self):
        for version, target in [("0.1.1", "aarch64-apple-darwin"), ("0.1.2", "x86_64-apple-darwin")]:
            self.publish(version, target=target)
        self.fake("sw_vers", "echo 11.0")
        for version, machine, translated in [("0.1.1", "arm64", 0), ("0.1.2", "x86_64", 0), ("0.1.1", "x86_64", 1)]:
            with self.subTest(machine=machine, translated=translated):
                self.fake("sysctl", f"echo {translated}")
                path = self.fake("uname", f'if [ "$1" = -s ]; then echo Darwin; else echo {machine}; fi')
                result = self.install("--dir", str(self.bin), "--version", version, path=path)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(self.output("elver"), f"elver {version}\n")

    def test_a_script_cut_off_anywhere_does_nothing(self):
        script = pathlib.Path(SCRIPT).read_bytes().rstrip()
        # Would show up as a download or a new directory if any of it ran.
        path = self.fake("uname", f'echo ran >> "{self.root}/ran"; exit 1')
        env = {"PATH": path, "HOME": str(self.root / "home"), "ELVER_BASE_URL": self.url}
        for end in range(len(script)):
            # The way people pipe it: the shell reads as the download arrives.
            subprocess.run([SH, "-s", "--", "--dir", str(self.bin)], input=script[:end], env=env,
                           capture_output=True, check=False, timeout=60, cwd=self.root)
            self.assertFalse((self.root / "ran").exists(), f"ran when cut at byte {end}")
        # The whole script does get that far, so the check above can fail.
        subprocess.run([SH, "-s"], input=script, env=env, capture_output=True, check=False, cwd=self.root)
        self.assertTrue((self.root / "ran").exists())


if __name__ == "__main__":
    unittest.main()

"""The formula and the wheels, made from a small release."""

import base64
import csv
import hashlib
import io
import os
import pathlib
import shutil
import subprocess
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import homebrew  # noqa: E402
import release  # noqa: E402
import test_release  # noqa: E402
import wheel  # noqa: E402


class Released(test_release.Temporary):
    def release(self, name):
        test_release.tree(self.root)
        test_release.write(self.root, "bins/elver", "#!/bin/sh\necho elver 0.2.0\n")
        dist = pathlib.Path(self.root, f"dist-{name}")
        for target in release.TARGETS:
            release.package(name, target, f"{self.root}/bins", f"{self.root}/lic", str(dist), self.root)
        release.finish(name, str(dist), root=self.root)
        return dist


class FormulaTests(Released):
    def test_it_has_the_address_and_checksum_of_every_archive(self):
        for name, file, tag, title in [("elver", "elver.rb", "v0.2.0", "Elver"),
                                       ("csv", "elver-csv.rb", "csv-v0.1.1", "ElverCsv")]:
            sums = self.release(name) / "SHA256SUMS"
            self.assertEqual(homebrew.main(["homebrew.py", str(sums), self.root]), 0)
            text = pathlib.Path(self.root, "Formula", file).read_text()
            self.assertIn(f"class {title} < Formula\n", text)
            self.assertIn(f'bin.install "{release.program(name)}"\n', text)
            self.assertEqual(name != "elver", 'depends_on "gthmchttr/elver/elver"' in text)
            for line in sums.read_text().splitlines():
                digest, archive = line.split()
                self.assertIn(f'download/{tag}/{archive}"\n      sha256 "{digest}"\n', text)
            blocks = text.index("on_macos"), text.index("aarch64-apple-darwin"), text.index("on_linux")
            self.assertEqual(sorted(blocks), list(blocks))
            if ruby := shutil.which("ruby"):
                subprocess.run([ruby, "-c", "-"], input=text, text=True, check=True, capture_output=True)

    def test_anything_but_one_whole_release_is_refused(self):
        whole = (self.release("elver") / "SHA256SUMS").read_text()
        other = (self.release("csv") / "SHA256SUMS").read_text()
        linux = "".join(line for line in whole.splitlines(True) if "linux" in line)
        for sums, why in [("", "not the SHA256SUMS"), (whole + other, "of one release"),
                          (whole + "x  y\n", "not the SHA256SUMS"), (linux, "no archive for aarch64-apple")]:
            with self.assertRaisesRegex(release.Refused, why):
                homebrew.formula(sums)


class WheelTests(Released):
    def test_each_system_gets_its_program(self):
        dist = self.release("elver")
        made = wheel.make("elver-cli", str(dist), f"{self.root}/wheels")
        self.assertEqual(made, [f"elver_cli-0.2.0-py3-none-{p}.whl" for p in wheel.PLATFORMS.values()])
        self.assertEqual(set(wheel.PLATFORMS), set(release.TARGETS))
        for file in made:
            with zipfile.ZipFile(f"{self.root}/wheels/{file}") as whl:
                program = whl.getinfo("elver_cli-0.2.0.data/scripts/elver")
                self.assertEqual(program.external_attr >> 16, 0o100755)
                listed = {row[0]: row[1:] for row in csv.reader(
                    io.StringIO(whl.read("elver_cli-0.2.0.dist-info/RECORD").decode()))}
                self.assertEqual(sorted(listed), sorted(whl.namelist()))
                for name, (digest, size) in listed.items():
                    if name.endswith("/RECORD"):
                        continue
                    data = whl.read(name)
                    right = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
                    self.assertEqual((digest, size), (f"sha256={right}", str(len(data))))
                self.assertIn(b"\nVersion: 0.2.0\n", whl.read("elver_cli-0.2.0.dist-info/METADATA"))
        before = pathlib.Path(self.root, "wheels", made[0]).read_bytes()
        wheel.make("elver-cli", str(dist), f"{self.root}/wheels")
        self.assertEqual(pathlib.Path(self.root, "wheels", made[0]).read_bytes(), before)

    def test_what_does_not_belong_in_one_is_refused(self):
        with self.assertRaisesRegex(release.Refused, "only elver"):
            wheel.make("elver", str(self.release("csv")), self.root)
        dist = self.release("elver")
        with self.assertRaisesRegex(release.Refused, "not a name"):
            wheel.make("../elver", str(dist), self.root)
        (dist / "elver-0.2.0-aarch64-apple-darwin.tar.gz").write_bytes(b"x")
        with self.assertRaisesRegex(release.Refused, "not the file in SHA256SUMS"):
            wheel.make("elver", str(dist), self.root)

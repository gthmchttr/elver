#!/usr/bin/env python3
"""Make Python wheels that carry the program elver, one for each system, from the archives of a release.

    wheel.py PROJECT DIST_DIR OUT_DIR    PROJECT is the name on PyPI; DIST_DIR has the archives of
                                         elver and their SHA256SUMS

`pip install` puts the program into the `bin` directory of the environment. The wheels have no Python
code. `elver install` adds connectors next to the program.
"""

import base64
import hashlib
import os
import re
import sys
import tarfile
import zipfile

import homebrew
import release

# What pip compares with the system: the glibc and the macOS that release programs need.
PLATFORMS = {
    "x86_64-unknown-linux-gnu": "manylinux_2_28_x86_64",
    "aarch64-unknown-linux-gnu": "manylinux_2_28_aarch64",
    "x86_64-apple-darwin": "macosx_11_0_x86_64",
    "aarch64-apple-darwin": "macosx_11_0_arm64",
}
PROJECT = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)*")
LICENCES = ["LICENSE-MIT", "LICENSE-APACHE", "THIRD-PARTY-LICENSES.txt"]


def unpack(path, digest):
    """{name: content} of an archive, if it is what the release says."""
    with open(path, "rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != digest:
            raise release.Refused(f"{path} is not the file in SHA256SUMS")
    with tarfile.open(path) as tar:
        return {os.path.basename(m.name): tar.extractfile(m).read() for m in tar if m.isfile()}


def metadata(project, version, readme):
    lines = [
        "Metadata-Version: 2.4",
        f"Name: {project}",
        f"Version: {version}",
        "Summary: Loads data from one system into another",
        "License-Expression: MIT OR Apache-2.0",
        *(f"License-File: {name}" for name in LICENCES),
        f"Project-URL: Source, {homebrew.REPOSITORY}",
        "Requires-Python: >=3.8",
        "Description-Content-Type: text/markdown",
    ]
    return "\n".join(lines).encode() + b"\n\n" + readme


def wheel(project, version, platform, files):
    """The name and content of each file in it. The last one lists the others."""
    base = f"{project.replace('-', '_')}-{version}"
    info = f"{base}.dist-info"
    tag = f"py3-none-{platform}"
    kind = f"Wheel-Version: 1.0\nGenerator: tools/wheel.py\nRoot-Is-Purelib: false\nTag: {tag}\n"
    inside = {
        f"{base}.data/scripts/elver": files["elver"],
        **{f"{info}/licenses/{name}": files[name] for name in LICENCES},
        f"{info}/METADATA": metadata(project, version, files["README.md"]),
        f"{info}/WHEEL": kind.encode(),
    }
    record = ""
    for name, data in inside.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        record += f"{name},sha256={digest},{len(data)}\n"
    inside[f"{info}/RECORD"] = f"{record}{info}/RECORD,,\n".encode()
    return f"{base}-{tag}.whl", inside


def make(project, dist, out):
    if not PROJECT.fullmatch(project):
        raise release.Refused(f"{project} is not a name for a project")
    with open(os.path.join(dist, "SHA256SUMS"), encoding="ascii") as f:
        name, version, sums = homebrew.read(f.read())
    if name != release.ELVER:
        raise release.Refused("only elver gets wheels: it installs its connectors itself")
    os.makedirs(out, exist_ok=True)
    made = []
    for target, platform in PLATFORMS.items():
        archive = os.path.join(dist, f"elver-{version}-{target}.tar.gz")
        file, inside = wheel(project, version, platform, unpack(archive, sums[target]))
        with zipfile.ZipFile(os.path.join(out, file), "w", zipfile.ZIP_DEFLATED) as whl:
            for path, data in inside.items():
                # Without the time, the same release always gives the same wheel.
                entry = zipfile.ZipInfo(path)
                entry.external_attr = (0o100755 if path.endswith("/scripts/elver") else 0o100644) << 16
                entry.compress_type = zipfile.ZIP_DEFLATED
                whl.writestr(entry, data)
        made.append(file)
    return made


def main(argv):
    if len(argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        print("\n".join(make(*argv[1:])))
    except (release.Refused, OSError, KeyError, tarfile.TarError) as err:
        print(f"wheel.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

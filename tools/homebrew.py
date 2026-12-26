#!/usr/bin/env python3
"""Write the Homebrew formula of a release, for the tap in docs/releasing.md.

    homebrew.py SHA256SUMS TAP_DIR    TAP_DIR/Formula/elver.rb, or elver-csv.rb for the csv connector

The names of the archives in SHA256SUMS say what was released and which version it has.
"""

import os
import re
import sys

import release

REPOSITORY = "https://github.com/gthmchttr/elver"
# As people type it: brew install gthmchttr/elver/elver-csv
TAP = "gthmchttr/elver"
LINE = re.compile(r"([0-9a-f]{64})  (elver(?:-connector-([a-z][a-z0-9-]*?))?)-([0-9]+\.[0-9]+\.[0-9]+)-(.+)\.tar\.gz")
SYSTEMS = [("macos", "apple-darwin"), ("linux", "unknown-linux-gnu")]
PROCESSORS = [("arm", "aarch64"), ("intel", "x86_64")]


def read(sums):
    """The name and version of what was released, and {target: SHA-256 of its archive}."""
    found = [LINE.fullmatch(line) for line in sums.splitlines()]
    if not found or None in found or len({m.group(2, 4) for m in found}) != 1:
        raise release.Refused("this is not the SHA256SUMS of one release")
    files = {m[5]: m[1] for m in found}
    if missing := set(release.TARGETS) - set(files):
        raise release.Refused(f"the release has no archive for {', '.join(sorted(missing))}")
    return found[0][3] or release.ELVER, found[0][4], files


def formula_name(name):
    return name if name == release.ELVER else f"elver-{name}"


def formula(sums):
    name, version, files = read(sums)
    program, own = release.program(name), formula_name(name)
    tag = f"v{version}" if name == release.ELVER else f"{name}-v{version}"
    downloads = []
    for system, ending in SYSTEMS:
        downloads.append(f"  on_{system} do\n")
        for processor, start in PROCESSORS:
            target = f"{start}-{ending}"
            url = f"{REPOSITORY}/releases/download/{tag}/{program}-{version}-{target}.tar.gz"
            downloads.append(f'    on_{processor} do\n      url "{url}"\n      sha256 "{files[target]}"\n    end\n')
        downloads.append("  end\n\n")
    if name == release.ELVER:
        what, needs = "Loads data from one system into another", ""
        test = '    assert_equal "elver #{version}\\n", shell_output("#{bin}/elver --version")\n'
    else:
        what, needs = f"Connector of elver for {name}", f'  depends_on "{TAP}/elver"\n\n'
        test = (f'    elver = Formula["{TAP}/elver"].opt_bin/"elver"\n'
                f'    assert_match version.to_s, shell_output("ELVER_CONNECTORS=#{{bin}} #{{elver}} connectors {name}")\n')
    title = "".join(word.capitalize() for word in own.split("-"))
    return (
        f"# Written by tools/homebrew.py in {REPOSITORY}\n"
        f"class {title} < Formula\n"
        f'  desc "{what}"\n'
        f'  homepage "{REPOSITORY}"\n'
        f'  version "{version}"\n'
        f'  license any_of: ["MIT", "Apache-2.0"]\n\n'
        f"{''.join(downloads)}{needs}"
        f"  def install\n"
        f'    bin.install "{program}"\n'
        f'    prefix.install "THIRD-PARTY-LICENSES.txt"\n'
        f"  end\n\n"
        f"  test do\n{test}  end\n"
        f"end\n"
    )


def main(argv):
    if len(argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    try:
        with open(argv[1], encoding="ascii") as f:
            sums = f.read()
        name, _, _ = read(sums)
        folder = os.path.join(argv[2], "Formula")
        os.makedirs(folder, exist_ok=True)
        path = os.path.join(folder, f"{formula_name(name)}.rb")
        with open(path, "w", encoding="ascii") as f:
            f.write(formula(sums))
        print(path)
    except (release.Refused, OSError) as err:
        print(f"homebrew.py: {err}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))

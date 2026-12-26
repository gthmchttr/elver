#!/usr/bin/env bash
# Create connectors/<name>/ from connectors/_template/, check that it builds, and add it to
# connectors/index.toml and to the choices of the release workflow.
#
# Usage: tools/new-connector.sh <name>
#   <name>: lowercase letters, digits and dashes, starting with a letter, e.g. postgres or s3-csv
set -euo pipefail

usage() { echo "usage: tools/new-connector.sh <name>" >&2; exit 2; }
[ "$#" -eq 1 ] || usage
name="$1"

# A dash may separate letters or digits, never lead, trail or repeat.
name_pattern='^[a-z][a-z0-9]*(-[a-z0-9]+)*$'
if [[ ! "$name" =~ $name_pattern ]]; then
  echo "error: name '$name' must be lowercase letters, digits and dashes, starting with a letter" >&2
  exit 2
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
template="$root/connectors/_template"
dest="$root/connectors/$name"

if [ -e "$dest" ]; then
  echo "error: $dest already exists" >&2
  exit 1
fi

index="$root/connectors/index.toml"
release="$root/.github/workflows/release.yml"
backup="$(mktemp -d)"
cp "$index" "$release" "$backup"

cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then
    rm -rf "$dest"
    cp "$backup/index.toml" "$index"
    cp "$backup/release.yml" "$release"
    echo "error: connector not created; removed $dest and restored the index" >&2
  fi
  rm -rf "$backup"
}
trap cleanup EXIT

cp -R "$template" "$dest"
rm -rf "$dest/target"

# Rename the package, binary and name() in every file.
for file in "$dest/Cargo.toml" "$dest/README.md" "$dest/src/main.rs"; do
  sed -i.bak -e "s/elver-connector-example/elver-connector-$name/g" -e "s/\"example\"/\"$name\"/g" "$file"
  rm -f "$file.bak"
done

# Writes the lock file. The template has none, as it would go stale whenever core changes.
cargo build --manifest-path "$dest/Cargo.toml"

# The index is a list of [[connector]] blocks; appending keeps the comment at the top.
printf '\n[[connector]]\nname = "%s"\npath = "connectors/%s"\n' "$name" "$name" >> "$index"
# Between `elver` and `all`, the choices are in order of the alphabet.
python3 - "$release" "$name" <<'END'
import re, sys
path, name = sys.argv[1:]
text = open(path).read()
found = re.search(r"^( +)options:\n((?: +- .*\n)+)", text, re.M)
elver, *others, everything = found[2].splitlines()
others = sorted([*others, elver.replace("elver", name)], key=lambda line: line.split("- ")[1])
lines = "\n".join([elver, *others, everything]) + "\n"
open(path, "w").write(text[:found.start(2)] + lines + text[found.end(2):])
END
python3 "$root/tools/check_index.py" "$root" >/dev/null

echo "created connectors/$name"

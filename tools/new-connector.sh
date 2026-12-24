#!/usr/bin/env bash
# Create connectors/<name>/ from connectors/_template/, check that it builds, and add it to
# connectors/index.toml.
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
index_backup="$(mktemp)"
cp "$index" "$index_backup"

cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then
    rm -rf "$dest"
    cp "$index_backup" "$index"
    echo "error: connector not created; removed $dest and restored the index" >&2
  fi
  rm -f "$index_backup"
}
trap cleanup EXIT

cp -R "$template" "$dest"
rm -rf "$dest/target"

# Rename the package, binary and name() in every file. The lock file carries the package name too,
# so the renamed project still builds with --locked.
for file in "$dest/Cargo.toml" "$dest/Cargo.lock" "$dest/README.md" "$dest/src/main.rs"; do
  sed -i.bak -e "s/elver-connector-example/elver-connector-$name/g" -e "s/\"example\"/\"$name\"/g" "$file"
  rm -f "$file.bak"
done

cargo build --locked --manifest-path "$dest/Cargo.toml"

# The index is a list of [[connector]] blocks; appending keeps the comment at the top.
printf '\n[[connector]]\nname = "%s"\npath = "connectors/%s"\n' "$name" "$name" >> "$index"
python3 "$root/tools/check_index.py" "$root" >/dev/null

echo "created connectors/$name"

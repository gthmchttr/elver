#!/bin/sh
# Installs everything from the archives of a release, served as the releases page would, and runs it.
#
# Usage: tools/smoke-install.sh DIST_DIR
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
dist="$(cd "$1" && pwd)"
work="$(mktemp -d)"
server=""
trap '[ -z "$server" ] || kill "$server"; rm -rf "$work"' EXIT

version="$(sed -n 's/.*  elver-\([0-9][^ ]*\)-x86_64-unknown-linux-gnu\.tar\.gz$/\1/p' "$dist/SHA256SUMS")"
mkdir -p "$work/site/latest" "$work/site/download"
ln -s "$dist" "$work/site/latest/download"
ln -s "$dist" "$work/site/download/v$version"

# Port 0 lets the system choose; the server says which it got.
python3 -u -m http.server 0 --bind 127.0.0.1 --directory "$work/site" >"$work/server.log" 2>&1 &
server=$!
port=""
for _ in $(seq 100); do
    port="$(sed -n 's/^Serving HTTP on .* port \([0-9]*\).*/\1/p' "$work/server.log")"
    [ -z "$port" ] || break
    sleep 0.1
done
[ -n "$port" ] || { cat "$work/server.log" >&2; exit 1; }

connectors="$(python3 "$root/tools/release.py" projects | sed -n 's/^elver-connector-\([^ ]*\) .*/\1/p')"
# shellcheck disable=SC2086 # one argument for each connector
ELVER_BASE_URL="http://127.0.0.1:$port" sh "$root/install.sh" --dir "$work/bin" $connectors
"$work/bin/elver" --version
for name in $connectors; do
    test -x "$work/bin/elver-connector-$name"
done

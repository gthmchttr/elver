#!/bin/sh
# Installs a new release as people will, from a copy of the releases page with it added, and loads
# with it. A connector is tried with the newest elver, and elver with the newest connectors.
#
# Usage: tools/smoke-install.sh NAME DIST_DIR BIN_DIR
#   NAME:      elver or a connector
#   DIST_DIR:  directories that tools/release.py finish has completed
#   BIN_DIR:   where to install; docker/smoke.sh uses the programs again
# ELVER_LIST names a file to use in place of the published list of releases.
set -eu

name="$1"
root="$(cd "$(dirname "$0")/.." && pwd)"
dist="$(cd "$2" && pwd)"
mkdir -p "$3"
bin="$(cd "$3" && pwd)"
work="$(mktemp -d)"
server=""
trap '[ -z "$server" ] || kill "$server"; rm -rf "$work"' EXIT
page="https://github.com/gthmchttr/elver/releases/download"

if [ -n "${ELVER_LIST:-}" ]; then
    cp "$ELVER_LIST" "$work/list"
else
    curl -fsSL --retry 3 -o "$work/list" \
        https://raw.githubusercontent.com/gthmchttr/elver/connector-list/connectors.json
fi
python3 "$root/tools/connector_list.py" site "$work/list" "$dist" "$work/site"

# After a change of the protocol, elver comes first and has no connectors yet.
wanted=""
case "$(uname -sm)" in
    "Darwin arm64") target=aarch64-apple-darwin ;;
    "Darwin x86_64") target=x86_64-apple-darwin ;;
    *) target="$(uname -m)-unknown-linux-gnu" ;;
esac
for one in elver $(printf '%s\n' "$name" csv json sqlite duckdb parquet stdio | sort -u | grep -v '^elver$'); do
    found="$(awk -v name="$one" -v target="$target" '$1 == name && index($3, target)' "$work/site/usable")"
    if [ -z "$found" ]; then
        [ "$one" != elver ] || { echo "the newest elver has no archive for $target: release elver first" >&2; exit 1; }
        [ "$one" != "$name" ] || { echo "$name does not work with the newest elver: release that first" >&2; exit 1; }
        echo "no $one works with this elver yet"
        continue
    fi
    file="$work/site/download/${found#* }"
    file="$(echo "$file" | tr ' ' /)"
    if [ ! -e "$file" ]; then
        mkdir -p "$(dirname "$file")"
        curl -fsSL --retry 3 -o "$file" "$page/${file#"$work/site/download/"}"
        # install.sh reads this one for elver.
        [ "$one" != elver ] || curl -fsSL --retry 3 -o "$(dirname "$file")/SHA256SUMS" \
            "$page/$(basename "$(dirname "$file")")/SHA256SUMS"
    fi
    [ "$one" = elver ] || wanted="$wanted $one"
done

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

export ELVER_BASE_URL="http://127.0.0.1:$port" NO_PROXY=127.0.0.1 no_proxy=127.0.0.1
# shellcheck disable=SC2086 # one argument for each connector
sh "$root/install.sh" --dir "$bin" $wanted
"$bin/elver" --version
"$bin/elver" upgrade
[ "$name" = elver ] || "$bin/elver" connectors "$name"
if [ "$(uname -s)" = Darwin ]; then
    codesign --verify --strict "$bin"/elver*
    # With this attribute, macOS would refuse to start them.
    if xattr "$bin"/elver* | grep com.apple.quarantine; then exit 1; fi
fi
"$root/tools/smoke-load.sh" "$bin" "$bin/elver"

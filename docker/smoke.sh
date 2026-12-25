#!/bin/sh
# Runs an image the way people do: a load in a directory of the host, as its owner.
#
# Usage: docker/smoke.sh IMAGE VERSION
set -eu

image="$1"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
elver() { docker run --rm --network none --user "$(id -u):$(id -g)" --volume "$work:/work" "$image" "$@"; }

[ "$(elver --version)" = "elver $2" ] || { echo "smoke.sh: not version $2: $(elver --version)" >&2; exit 1; }
root="$(cd "$(dirname "$0")/.." && pwd)"
for name in $(python3 "$root/tools/release.py" projects | sed -n 's/^elver-connector-\([^ ]*\) .*/\1/p'); do
    elver connectors "$name" >/dev/null
done

printf 'id,total\n1,9.50\n2,20.00\n' >"$work/orders.csv"
from="csv: { path: orders.csv }"
for to in "duckdb: { path: orders.duckdb }" "sqlite: { path: orders.sqlite }" "json: { path: orders.json }" "parquet: { path: orders.parquet }"; do
    printf 'from: { %s }\nto: { %s }\nstreams: [orders]\n' "$from" "$to" >"$work/${to%%:*}.yaml"
    elver run "${to%%:*}.yaml"
done
[ "$(wc -l <"$work/orders.json")" = 2 ] || { echo "smoke.sh: expected 2 rows" >&2; exit 1; }
[ -O "$work/orders.duckdb" ] || { echo "smoke.sh: the file belongs to somebody else" >&2; exit 1; }
# Without a directory of the host, and as the user of the image.
docker run --rm --network none "$image" init first.yaml >/dev/null

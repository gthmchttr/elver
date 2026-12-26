#!/bin/sh
# Loads a small table from CSV into every kind of file and database that needs no server.
#
# Usage: tools/smoke-load.sh BIN_DIR COMMAND...
#   BIN_DIR:  which connectors there are
#   COMMAND:  how to run elver; the directory with the files is in $WORK, and the current one
set -eu

bin="$1"
shift
# Without CSV there is nothing to load from.
[ -x "$bin/elver-connector-csv" ] || exit 0
WORK="${WORK:-$(mktemp -d)}"
export WORK
cd "$WORK"
printf 'id,total\n1,9.50\n2,20.00\n' >orders.csv
for to in csv json sqlite duckdb parquet; do
    [ -x "$bin/elver-connector-$to" ] || continue
    printf 'from: { csv: { path: orders.csv } }\nto: { %s: { path: out.%s } }\nstreams: [orders]\n' "$to" "$to" >"$to.yaml"
    "$@" run "$to.yaml" >"$to.said"
    grep -q '^Loaded 1 stream\. 2 rows' "$to.said" || { cat "$to.said" >&2; exit 1; }
    # `stat` has other options on macOS.
    # shellcheck disable=SC2012 # the name is known
    [ "$(ls -ln "out.$to" | awk '{ print $3 }')" = "$(id -u)" ] || { echo "smoke-load.sh: out.$to belongs to somebody else" >&2; exit 1; }
    echo "csv to $to: 2 rows"
done

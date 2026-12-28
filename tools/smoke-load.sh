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

# A program as the destination, and then as the source: rows cross its pipes as CSV.
if [ -x "$bin/elver-connector-command" ]; then
    printf 'from: { csv: { path: orders.csv } }\nto: { command: { run: ["sh", "-c", "cat > out.command"], format: csv } }\nstreams: [orders]\n' >command.yaml
    "$@" run command.yaml >command.said
    grep -q '^Loaded 1 stream\. 2 rows' command.said || { cat command.said >&2; exit 1; }
    printf 'from: { command: { run: ["cat", "out.command"], format: csv } }\nto: { csv: { path: command-back.csv } }\nstreams: [orders]\n' >command-back.yaml
    "$@" run command-back.yaml >command.said
    grep -q '^Loaded 1 stream\. 2 rows' command.said || { cat command.said >&2; exit 1; }
    echo "csv to command to csv: 2 rows"
fi

# A condition of a database says which rows leave it, and another one is noticed.
for from in sqlite duckdb; do
    [ -x "$bin/elver-connector-$from" ] || continue
    filtered() {
        printf 'from: { %s: { path: out.%s } }\nto: { csv: { path: %s-few.csv } }\nstreams: [orders: { from: { where: "%s" } }]\n' \
            "$from" "$from" "$from" "$1" >"$from-few.yaml"
    }
    filtered 'id = 9 OR id < 2 -- few'
    "$@" run "$from-few.yaml" >"$from.said"
    grep -q '^Loaded 1 stream\. 1 row' "$from.said" || { cat "$from.said" >&2; exit 1; }
    filtered 'id > 0'
    "$@" plan "$from-few.yaml" >"$from.said"
    grep -q 'The last load had' "$from.said" || { cat "$from.said" >&2; exit 1; }
    "$@" run "$from-few.yaml" >"$from.said"
    grep -q '^Loaded 1 stream\. 2 rows' "$from.said" || { cat "$from.said" >&2; exit 1; }
    filtered 'id > 1) OR (id < 5'
    if "$@" check "$from-few.yaml" >"$from.said" 2>&1; then
        echo "smoke-load.sh: $from accepts a wrong condition" >&2
        exit 1
    fi
    echo "$from to csv: the rows of a condition"
done

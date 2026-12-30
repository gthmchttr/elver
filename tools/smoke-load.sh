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
for to in csv json lines sqlite duckdb parquet arrow avro excel; do
    [ -x "$bin/elver-connector-$to" ] || continue
    ext="$to"
    [ "$to" = excel ] && ext=xlsx
    [ "$to" = lines ] && ext=logfmt
    printf 'from: { csv: { path: orders.csv } }\nto: { %s: { path: out.%s } }\nstreams: [orders]\n' "$to" "$ext" >"$to.yaml"
    "$@" run "$to.yaml" >"$to.said"
    grep -q '^Loaded 1 stream\. 2 rows' "$to.said" || { cat "$to.said" >&2; exit 1; }
    # `stat` has other options on macOS.
    # shellcheck disable=SC2012 # the name is known
    [ "$(ls -ln "out.$ext" | awk '{ print $3 }')" = "$(id -u)" ] || { echo "smoke-load.sh: out.$ext belongs to somebody else" >&2; exit 1; }
    echo "csv to $to: 2 rows"
done

# What was released before pipes were read has none: both elver and the connector must know "-".
piped() {
    c="$1"
    shift
    "$@" connectors "$c" | grep 'and - for standard input' >/dev/null
}
if ! "$@" run --help | grep 'path: "-"' >/dev/null || ! piped csv "$@"; then
    echo "no pipes: this elver or CSV connector is older"
    PIPES=""
else
    PIPES="json lines parquet arrow avro excel"
fi

# Through a pipe and back, in every format for files.
printf 'from: { csv: { path: orders.csv } }\nto: { csv: { path: "-" } }\nstreams: [orders]\n' >pipe-csv.yaml
[ -z "$PIPES" ] || "$@" run pipe-csv.yaml 2>pipe.said >piped.csv || { cat pipe.said >&2; exit 1; }
# Not the same bytes as orders.csv: 9.50 becomes 9.5.
[ -z "$PIPES" ] || [ "$(wc -l <piped.csv)" -eq 3 ] || { cat pipe.said piped.csv >&2; exit 1; }
for to in $PIPES; do
    [ -x "$bin/elver-connector-$to" ] || continue
    piped "$to" "$@" || continue
    # Lines do not say their format without a file name.
    format=""
    [ "$to" = lines ] && format=", format: logfmt"
    printf 'from: { csv: { path: "-" } }\nto: { %s: { path: "-"%s } }\nstreams: [stdin]\n' "$to" "$format" >"pipe-$to.yaml"
    printf 'from: { %s: { path: "-"%s } }\nto: { csv: { path: "-" } }\nstreams: [stdin]\n' "$to" "$format" >"$to-pipe.yaml"
    # shellcheck disable=SC2002 # what is tested is a pipe
    cat orders.csv | "$@" run "pipe-$to.yaml" 2>pipe.said | "$@" run "$to-pipe.yaml" 2>>pipe.said | cmp - piped.csv ||
        { cat pipe.said >&2; exit 1; }
    echo "csv to $to and back through pipes"
done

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

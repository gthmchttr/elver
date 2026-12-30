#!/bin/sh
# Runs a command once for each name, on one machine: GitHub has few Macs, and each job waits for one.
# The others still run if one fails, and all that failed are named at the end.
#
# Usage: tools/each.sh NAMES COMMAND [ARGUMENT...]
#   NAMES:    JSON list. The command gets a name as its last argument.
set -u

names="$(printf '%s' "$1" | jq -r '.[]')" || exit 1
[ -n "$names" ] || { echo "each.sh: no names" >&2; exit 1; }
shift
failed=""
for name in $names; do
    echo "::group::$name"
    # Without input, or a command that reads it could wait for ever.
    "$@" "$name" </dev/null || failed="$failed $name"
    echo "::endgroup::"
    case " $failed " in *" $name "*) echo "::error::$name failed" ;; esac
done
[ -z "$failed" ] || { echo "Failed:$failed" >&2; exit 1; }

#!/bin/sh
# Puts the archives of the build jobs into one directory for each program, and completes it.
#
# Usage: tools/gather.sh ARTIFACTS_DIR OUT_DIR NAMES
#   ARTIFACTS_DIR:  one directory for each build job, dist--NAME--TARGET
#   NAMES:          JSON list
set -eu

for name in $(printf '%s' "$3" | jq -r '.[]'); do
    mkdir -p "$2/$name"
    cp "$1/dist--$name--"*/*.tar.gz "$2/$name/"
    python3 "$(dirname "$0")/release.py" finish "$name" "$2/$name"
done

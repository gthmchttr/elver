#!/bin/sh
# Builds a program for a release on a Mac, checks it and packs its archive.
#
# Usage: tools/release-macos.sh TARGET LICENCES_DIR OUT_DIR NAME
#   LICENCES_DIR:  has NAME.txt
#   OUT_DIR:       gets NAME/<archive>
set -eu

target="$1" licences="$2" out="$3" name="$4"
cd "$(dirname "$0")/.."
programs="target/release-bin/$name"
# What other programs were built from stays, as many use the same. A Mac of GitHub has little space.
built="${RUNNER_TEMP:-/tmp}/release-target"
free="$(df -m . | awk 'NR == 2 { print $4 }')"
[ "$free" -ge 8000 ] || rm -rf "$built"
project="$(python3 tools/release.py project "$name")"
# The program and its directory
# shellcheck disable=SC2086
tools/build-release-macos.sh "$programs" $project
python3 tools/check_macos.py "$programs"/*
python3 tools/release.py package "$name" "$target" "$programs" "$licences" "$out/$name"

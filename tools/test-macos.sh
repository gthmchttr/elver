#!/bin/sh
# Tests a connector on a Mac, with the server that its tests need.
#
# Usage: tools/test-macos.sh NAME
set -eu

cd "$(dirname "$0")/.."
# Where service.py writes the address of the server, as a workflow would read it.
GITHUB_ENV="$(mktemp)"
export GITHUB_ENV
trap 'rm -f "$GITHUB_ENV"' EXIT
python3 tools/service.py start-macos "$1"
while IFS= read -r line; do
    # shellcheck disable=SC2163 # a name and its value
    export "$line"
done <"$GITHUB_ENV"
# As elver allows its connectors. The tests start them without it.
ulimit -n 4096
cd "connectors/$1"
cargo test --locked
# A Mac of GitHub has little space.
cargo clean --quiet

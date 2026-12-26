#!/bin/sh
# Builds a release program on a Mac, for its own processor and for older versions of macOS too.
#
# Usage: tools/build-release-macos.sh OUT_DIR PROGRAM PROJECT_DIR
set -eu

out="$1" program="$2" project="$3"
# What DuckDB's library is built for. install.sh and tools/check_macos.py have the same number.
export MACOSX_DEPLOYMENT_TARGET=11.0

target_dir="${RUNNER_TEMP:-/tmp}/release-target"
mkdir -p "$out"
cargo build --release --locked --manifest-path "$project/Cargo.toml" \
    --target-dir "$target_dir" --bin "$program"
cp "$target_dir/release/$program" "$out/$program"
# Apple's processors run nothing without a signature. This one names nobody.
codesign --force --sign - "$out/$program"
codesign --verify --strict "$out/$program"

#!/bin/sh
# Builds release programs on an old system, so that they run on newer ones. Runs as root inside the
# almalinux:8 container of release.yml, with the repository as working directory and a Rust
# toolchain mounted at /rust.
#
# Usage: tools/build-release.sh OUT_DIR < <(python3 tools/release.py projects)
set -eu

out="$1"
# The newer compiler links what old systems' libstdc++ lacks into the program, as DuckDB's own
# builds do.
dnf -y -q install gcc-toolset-14-gcc gcc-toolset-14-gcc-c++ gcc-toolset-14-binutils cmake make
# The script it enables reads variables that may be unset.
set +u
# shellcheck source=/dev/null
. /opt/rh/gcc-toolset-14/enable
set -u
export PATH="/rust/bin:$PATH"

mkdir -p "$out"
while read -r program project; do
    cargo build --release --locked --manifest-path "$project/Cargo.toml" \
        --target-dir /tmp/release-target --bin "$program" </dev/null
    cp "/tmp/release-target/release/$program" "$out/$program"
    # It must load here: every library and symbol version it asks for has to exist.
    if ldd "$out/$program" 2>&1 | grep 'not found'; then
        echo "build-release.sh: $program does not load on the build system" >&2
        exit 1
    fi
done
"$out/elver" --version

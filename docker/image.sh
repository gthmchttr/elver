#!/bin/sh
# Lays out what docker/Dockerfile copies, from the archives of a release.
#
# Usage: docker/image.sh DIST_DIR OUT_DIR
set -eu

root="$(cd "$(dirname "$0")/.." && pwd)"
dist="$(cd "$1" && pwd)"
mkdir -p "$2"
out="$(cd "$2" && pwd)"
(cd "$dist" && sha256sum --check --strict --quiet SHA256SUMS)

mkdir -p "$out/work"
cp "$root/docker/Dockerfile" "$out/Dockerfile"
for arch in amd64:x86_64 arm64:aarch64; do
    target="${arch#*:}-unknown-linux-gnu"
    to="$out/${arch%%:*}"
    mkdir -p "$to/bin" "$to/doc"
    python3 "$root/tools/release.py" projects | while read -r program _; do
        set -- "$dist/$program"-[0-9]*-"$target.tar.gz"
        [ $# = 1 ] && [ -f "$1" ] || { echo "image.sh: expected one $program for $target" >&2; exit 1; }
        mkdir "$to/doc/$program"
        tar -xzf "$1" -C "$to/doc/$program" --strip-components=1 --no-same-owner
        mv "$to/doc/$program/$program" "$to/bin/$program"
    done
done

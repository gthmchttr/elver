#!/bin/sh
# Lays out what docker/Dockerfile or docker/connector.Dockerfile copies, from the files of a release.
#
# Usage: docker/image.sh NAME DIST_DIR OUT_DIR
set -eu

name="$1"
root="$(cd "$(dirname "$0")/.." && pwd)"
dist="$(cd "$2" && pwd)"
mkdir -p "$3"
out="$(cd "$3" && pwd)"
(cd "$dist" && sha256sum --check --strict --quiet SHA256SUMS)

if [ "$name" = elver ]; then
    program=elver
    mkdir -p "$out/work"
    cp "$root/docker/Dockerfile" "$out/Dockerfile"
else
    program="elver-connector-$name"
    cp "$root/docker/connector.Dockerfile" "$out/Dockerfile"
fi
for arch in amd64:x86_64 arm64:aarch64; do
    target="${arch#*:}-unknown-linux-gnu"
    to="$out/${arch%%:*}/usr"
    set -- "$dist/$program"-[0-9]*-"$target.tar.gz"
    [ $# = 1 ] && [ -f "$1" ] || { echo "image.sh: expected one $program for $target" >&2; exit 1; }
    mkdir -p "$to/local/bin" "$to/share/doc/$program"
    tar -xzf "$1" -C "$to/share/doc/$program" --strip-components=1 --no-same-owner
    mv "$to/share/doc/$program/$program" "$to/local/bin/$program"
done

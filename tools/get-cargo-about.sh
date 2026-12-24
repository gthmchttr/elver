#!/bin/sh
# Downloads the pinned release of cargo-about, checks it and puts it in DIR.
#
# Usage: tools/get-cargo-about.sh DIR
set -eu

version=0.9.3
case "$(uname -m)" in
    x86_64) arch=x86_64; sum=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4 ;;
    aarch64) arch=aarch64; sum=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e ;;
    *) echo "no cargo-about for $(uname -m)" >&2; exit 1 ;;
esac
name="cargo-about-$version-$arch-unknown-linux-musl"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 3 -o "$work/about.tar.gz" \
    "https://github.com/EmbarkStudios/cargo-about/releases/download/$version/$name.tar.gz"
echo "$sum  $work/about.tar.gz" | sha256sum -c - >/dev/null
tar -xzf "$work/about.tar.gz" -C "$work" "$name/cargo-about"
mkdir -p "$1"
mv "$work/$name/cargo-about" "$1/cargo-about"

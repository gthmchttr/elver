#!/bin/sh
# Downloads the pinned release of cargo-llvm-cov, checks it and puts it in DIR.
#
# Usage: tools/get-cargo-llvm-cov.sh DIR
set -eu

version=0.9.4
case "$(uname -m)" in
    x86_64) arch=x86_64; sum=bbb821cd0a04d712d80a667724b86139373fdf534e51cdbf158ece6d90613267 ;;
    aarch64) arch=aarch64; sum=b167ba9b715c7d250583b39e7f5c69ede91e68eafe0d40d2b447b13bb4278505 ;;
    *) echo "no cargo-llvm-cov for $(uname -m)" >&2; exit 1 ;;
esac

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 3 -o "$work/llvm-cov.tar.gz" \
    "https://github.com/taiki-e/cargo-llvm-cov/releases/download/v$version/cargo-llvm-cov-$arch-unknown-linux-musl.tar.gz"
echo "$sum  $work/llvm-cov.tar.gz" | sha256sum -c - >/dev/null
tar -xzf "$work/llvm-cov.tar.gz" -C "$work" cargo-llvm-cov
mkdir -p "$1"
mv "$work/cargo-llvm-cov" "$1/cargo-llvm-cov"

#!/bin/sh
# Installs elver and the connectors you name from a release. Never needs root.
#
#   sh install.sh [--dir DIR] [--version X.Y.Z] [connector...]
#
# Everything sits inside one block, so that a download cut off half way is a syntax error and runs
# nothing.
{
set -eu

releases="https://github.com/gthmchttr/elver/releases"
# For mirrors and tests: a place laid out like the releases page.
base="${ELVER_BASE_URL:-$releases}"
min_glibc_minor=28

say() { printf '%s\n' "$*"; }
die() { printf 'install.sh: %s\n' "$*" >&2; exit 1; }

usage() {
    say "usage: sh install.sh [--dir DIR] [--version X.Y.Z] [connector...]"
    say ""
    say "Installs elver, and the connectors you name (such as csv or sqlite), into DIR."
    say "  --dir DIR        where to install (default: \$HOME/.local/bin)"
    say "  --version X.Y.Z  which release (default: the latest)"
}

# fetch URL FILE
fetch() {
    if command -v curl >/dev/null 2>&1; then
        curl -fsSL --retry 3 -o "$2" "$1"
    elif command -v wget >/dev/null 2>&1; then
        wget -q -O "$2" "$1"
    else
        die "needs curl or wget to download"
    fi
}

sha256() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1"
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1"
    else
        die "needs sha256sum or shasum to verify downloads"
    fi | cut -d ' ' -f 1
}

platform() {
    [ "$(uname -s)" = Linux ] || die "releases are for Linux only; on $(uname -s), build from source"
    case "$(uname -m)" in
        x86_64 | amd64) arch=x86_64 ;;
        aarch64 | arm64) arch=aarch64 ;;
        *) die "no release for $(uname -m) processors; build from source" ;;
    esac
    libc="$(getconf GNU_LIBC_VERSION 2>/dev/null)" ||
        die "releases need glibc 2.$min_glibc_minor or newer; this system has no glibc (Alpine and \
other musl systems are not supported)"
    version_number="${libc##* }"
    major="${version_number%%.*}"
    minor="${version_number#*.}"
    minor="${minor%%.*}"
    if [ "$major" -lt 2 ] || { [ "$major" -eq 2 ] && [ "$minor" -lt "$min_glibc_minor" ]; }; then
        die "releases need glibc 2.$min_glibc_minor or newer; this system has $version_number"
    fi
    target="$arch-unknown-linux-gnu"
}

# The archive that SHA256SUMS lists for a program: "<hash>  <program>-<version>-<target>.tar.gz".
# A version starts with a digit, so "elver" never matches a connector.
listed() {
    awk -v start="$1-" -v end="-$target.tar.gz" '
        index($2, start) == 1 && substr($2, length(start) + 1, 1) ~ /[0-9]/ &&
        length($2) > length(end) && substr($2, length($2) - length(end) + 1) == end {
            print $2; exit
        }' "$work/SHA256SUMS"
}

available() {
    awk -v end="-$target.tar.gz" '
        index($2, "elver-connector-") == 1 && index($2, end) {
            name = substr($2, 17); sub(/-[0-9].*/, "", name); printf " %s", name
        }' "$work/SHA256SUMS"
}

cleanup() {
    [ -z "$work" ] || rm -rf "$work"
    for program in $programs; do
        rm -f "$dir/.$program.new.$$"
    done
}

main() {
    dir=""
    version=""
    programs="elver"
    work=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --dir) [ $# -ge 2 ] && [ -n "$2" ] || die "--dir needs a directory"; dir="$2"; shift ;;
            --version) [ $# -ge 2 ] && [ -n "$2" ] || die "--version needs a version"; version="${2#v}"; shift ;;
            -h | --help) usage; return 0 ;;
            -*) die "unknown option $1 (see --help)" ;;
            *)
                case "$1" in
                    *[!a-z0-9-]* | "") die "'$1' is not a connector name" ;;
                esac
                case " $programs " in
                    *" elver-connector-$1 "*) ;;
                    *) programs="$programs elver-connector-$1" ;;
                esac ;;
        esac
        shift
    done
    case "$version" in
        *[!0-9A-Za-z.-]*) die "'$version' is not a version" ;;
    esac
    if [ -z "$dir" ]; then
        [ -n "${HOME:-}" ] || die "HOME is not set; say where to install with --dir"
        dir="$HOME/.local/bin"
    fi

    platform
    work="$(mktemp -d)" || die "cannot make a temporary directory"
    trap cleanup EXIT
    trap 'exit 130' INT TERM HUP

    if [ -n "$version" ]; then
        from="$base/download/v$version"
    else
        from="$base/latest/download"
    fi
    fetch "$from/SHA256SUMS" "$work/SHA256SUMS" ||
        die "cannot download $from/SHA256SUMS (is there such a release?)"

    # Find everything before downloading anything.
    archives=""
    for program in $programs; do
        archive="$(listed "$program")"
        if [ -z "$archive" ]; then
            [ "$program" = elver ] && die "this release has no elver for $target"
            die "this release has no connector '${program#elver-connector-}' for $target. \
It has:$(available). Nothing was installed."
        fi
        archives="$archives $archive"
    done

    # So that a release published meanwhile cannot mix two versions.
    if [ -z "$version" ]; then
        first="$(listed elver)"
        version="${first#elver-}"
        version="${version%-"$target".tar.gz}"
        from="$base/download/v$version"
    fi

    for archive in $archives; do
        say "Downloading $archive"
        fetch "$from/$archive" "$work/$archive" ||
            die "cannot download $from/$archive. Nothing was installed."
        want="$(awk -v name="$archive" '$2 == name { print $1; exit }' "$work/SHA256SUMS")"
        got="$(sha256 "$work/$archive")"
        [ "$got" = "$want" ] || die "$archive is damaged: its SHA-256 is $got, but the release \
lists $want. Nothing was installed; try again."
    done

    # Unpack everything next to its destination, then rename: a program is never half written.
    mkdir -p "$dir" || die "cannot create $dir"
    for program in $programs; do
        archive="$(listed "$program")"
        member="${archive%.tar.gz}/$program"
        tar -xzf "$work/$archive" -C "$work" "$member" || die "cannot unpack $archive"
        [ -f "$work/$member" ] && [ ! -L "$work/$member" ] || die "$archive has no program $program"
        [ ! -d "$dir/$program" ] || die "$dir/$program is a directory. Nothing was installed."
        { cp "$work/$member" "$dir/.$program.new.$$" && chmod 755 "$dir/.$program.new.$$"; } ||
            die "cannot write to $dir. Choose another directory with --dir."
    done
    for program in $programs; do
        mv -f "$dir/.$program.new.$$" "$dir/$program" || die "cannot replace $dir/$program"
        say "Installed $dir/$program"
    done

    [ "$programs" != elver ] || say "No connectors named. This release has:$(available)"
    case ":${PATH:-}:" in
        *":$dir:"*) ;;
        *) say "Add $dir to your PATH to run elver from anywhere." ;;
    esac
}

main "$@"
}

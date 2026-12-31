#!/bin/sh
# Runs an image the way people do: with connectors added to elver, on a directory of the host, as
# its owner.
#
# Usage: docker/smoke.sh NAME IMAGE BIN_DIR
#   BIN_DIR: programs to go with it, from tools/smoke-install.sh
set -eu

name="$1" image="$2"
root="$(cd "$(dirname "$0")/.." && pwd)"
bin="$(cd "$3" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"; docker rmi --force elver:smoke >/dev/null 2>&1 || true' EXIT

# What is tried must come from the image, so its program is left out of the others.
program=elver
[ "$name" = elver ] || program="elver-connector-$name"
mkdir "$work/context" "$work/files"
cp -R "$bin" "$work/context/bin"
rm "$work/context/bin/$program"
if [ "$name" = elver ]; then
    printf 'FROM %s\nCOPY bin/ /usr/local/bin/\n' "$image"
else
    sed -n '/^FROM/p' "$root/docker/Dockerfile"
    printf 'COPY --from=%s / /\nCOPY bin/ /usr/local/bin/\n' "$image"
    printf 'ENTRYPOINT ["/usr/local/bin/elver"]\nWORKDIR /work\n'
fi >"$work/context/Dockerfile"
docker build --quiet --tag elver:smoke "$work/context" >/dev/null

run="docker run --rm --network none"
for program in "$bin"/elver-connector-*; do
    [ -e "$program" ] || continue
    $run elver:smoke connectors "${program##*/elver-connector-}" >/dev/null
done
[ "$($run elver:smoke --version)" = "$("$bin/elver" --version)" ] || { echo "smoke.sh: another version" >&2; exit 1; }
# Without a directory of the host, and as the user of the image.
[ "$name" != elver ] || $run "$image" init first.yaml --from postgres --to duckdb >/dev/null
# shellcheck disable=SC2086 # words of a command
WORK="$work/files" "$root/tools/smoke-load.sh" "$bin" \
    $run --interactive --user "$(id -u):$(id -g)" --volume "$work/files:/work" elver:smoke

#!/usr/bin/env bash
# Build one candidate native library and its matching Java jar from pinned upstream sources.
set -euo pipefail

if [[ "$#" != 2 ]]; then
    printf 'Usage: %s <linux-x86_64|linux-arm64|windows-x86_64> <output-directory>\n' "$0" >&2
    exit 2
fi

target="$1"
fqdb_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p -- "$2"
output="$(cd -- "$2" && pwd)"
commit=ba956cbe5ce99b9c0e395554db03decf8dcfeca3
version=2.1.3.3.1
work="$(mktemp -d "${TMPDIR:-/tmp}/fqdb-jlibtorrent-build-XXXXXX")"
trap 'rm -r -- "$work"' EXIT
source_dir="$work/upstream"
jobs="${FQDB_JLIBTORRENT_BUILD_JOBS:-4}"
bash "$fqdb_root/scripts/prepare_jlibtorrent_sources.sh" "$target" "$source_dir"

# Public toolchain image for the exact upstream Dockerfile. Set
# FQDB_JLIBTORRENT_BUILD_IMAGE=source to rebuild it from the pinned checkout.
toolchain=ghcr.io/frostwire/jlibtorrent-build@sha256:6e615f4b74680f62c872b4aba8752bb89ed3eb979b91cd58c293d67c30ad2abd
image="${FQDB_JLIBTORRENT_BUILD_IMAGE:-$toolchain}"
if [[ "$image" == source ]]; then
    image="fqdb-jlibtorrent-build:$commit"
    docker image inspect "$image" >/dev/null 2>&1 || docker build --tag "$image" --build-arg "CORES=$jobs" "$source_dir/swig"
fi
if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker pull "$image"
fi

docker run --rm \
    --env "CONTINUE_BUILD=1" --env "RELEASE_VERSION=$version" \
    --env LANG=C.UTF-8 --env LC_ALL=C.UTF-8 \
    --env "FQDB_NATIVE_TARGET=$target" \
    --env "FQDB_BUILD_UID=$(id -u)" --env "FQDB_BUILD_GID=$(id -g)" \
    --volume "$source_dir:/frostwire-jlibtorrent" \
    --volume "$output:/fqdb-native-output" \
    --volume "$fqdb_root/scripts/compile_jlibtorrent_in_toolchain.sh:/fqdb-native-build.sh:ro" \
    "$image" /bin/bash /fqdb-native-build.sh "$target" /fqdb-native-output

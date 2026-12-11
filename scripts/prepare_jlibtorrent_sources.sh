#!/usr/bin/env bash
# Prepare one target from the pinned jlibtorrent sources.
set -euo pipefail

if [[ "$#" != 2 ]]; then
    printf 'Usage: %s <native-target> <checkout-directory>\n' "$0" >&2
    exit 2
fi

target="$1"
source_dir="$2"
fqdb_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
upstream=https://github.com/frostwire/frostwire-jlibtorrent.git
commit=ba956cbe5ce99b9c0e395554db03decf8dcfeca3
version=2.1.3.3.1
jobs="${FQDB_JLIBTORRENT_BUILD_JOBS:-4}"
[[ "$jobs" =~ ^[1-9][0-9]*$ ]]
case "$target" in
    linux-x86_64|linux-arm64|windows-x86_64) ;;
    *) printf 'Unsupported native target: %s\n' "$target" >&2; exit 2 ;;
esac

if [[ -n "${FQDB_JLIBTORRENT_SOURCE:-}" ]]; then
    git clone --quiet --shared "$FQDB_JLIBTORRENT_SOURCE" "$source_dir"
    git -C "$source_dir" checkout --quiet --detach "$commit"
else
    git init --quiet "$source_dir"
    git -C "$source_dir" fetch --quiet --depth 1 "$upstream" "$commit"
    git -C "$source_dir" checkout --quiet --detach FETCH_HEAD
fi
[[ "$(git -C "$source_dir" rev-parse HEAD)" == "$commit" ]]
git -C "$source_dir" apply "$fqdb_root/libtorrent/jlibtorrent-peer-classes.patch"
# The Gradle fallback is also the version embedded by the SWIG generator.
sed -i "s/'2\.1\.3\.3'/'$version'/" "$source_dir/build.gradle"
# The upstream desktop build scripts override the CPU cap with the host CPU count.
sed -Ei "s/^export CORES=.*/export CORES=$jobs/" "$source_dir/swig/build-$target.sh"

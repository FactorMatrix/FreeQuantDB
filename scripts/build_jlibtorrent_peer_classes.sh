#!/usr/bin/env bash
# Build one candidate native library and its matching Java jar from pinned upstream sources.
set -euo pipefail

if [[ "$#" != 2 ]]; then
    printf 'Usage: %s <linux-x86_64|linux-arm64|windows-x86_64> <output-directory>\n' "$0" >&2
    exit 2
fi

case "$1" in
    linux-x86_64) native_jar=jlibtorrent-linux-x86_64 ;;
    linux-arm64) native_jar=jlibtorrent-linux-arm64 ;;
    windows-x86_64) native_jar=jlibtorrent-windows ;;
    *) printf 'Unsupported native target: %s\n' "$1" >&2; exit 2 ;;
esac

target="$1"
fqdb_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
mkdir -p -- "$2"
output="$(cd -- "$2" && pwd)"
upstream=https://github.com/frostwire/frostwire-jlibtorrent.git
commit=ba956cbe5ce99b9c0e395554db03decf8dcfeca3
version=2.1.3.3.1
work="$(mktemp -d "${TMPDIR:-/tmp}/fqdb-jlibtorrent-build-XXXXXX")"
trap 'rm -r -- "$work"' EXIT
source_dir="$work/upstream"
jobs="${FQDB_JLIBTORRENT_BUILD_JOBS:-4}"
[[ "$jobs" =~ ^[1-9][0-9]*$ ]]

if [[ -n "${FQDB_JLIBTORRENT_SOURCE:-}" ]]; then
    git clone --quiet --shared "$FQDB_JLIBTORRENT_SOURCE" "$source_dir"
    git -C "$source_dir" checkout --quiet --detach "$commit"
else
    git clone --quiet --depth 1 --branch release/2.1.3.3 "$upstream" "$source_dir"
fi
[[ "$(git -C "$source_dir" rev-parse HEAD)" == "$commit" ]]
git -C "$source_dir" apply "$fqdb_root/libtorrent/jlibtorrent-peer-classes.patch"
# The Gradle fallback is also the version embedded by the SWIG generator.
sed -i "s/'2\.1\.3\.3'/'$version'/" "$source_dir/build.gradle"
# The upstream desktop build scripts override the CPU cap with the host CPU count.
sed -Ei "s/^export CORES=.*/export CORES=$jobs/" "$source_dir/swig/build-$target.sh"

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
    --env "FQDB_NATIVE_TARGET=$target" --env "FQDB_NATIVE_JAR=$native_jar" \
    --env "FQDB_BUILD_UID=$(id -u)" --env "FQDB_BUILD_GID=$(id -g)" \
    --volume "$source_dir:/frostwire-jlibtorrent" \
    "$image" /bin/bash -euc '
        trap '\''chown -R "${FQDB_BUILD_UID}:${FQDB_BUILD_GID}" /frostwire-jlibtorrent'\'' EXIT
        cd /frostwire-jlibtorrent/swig
        # Do not silently reuse a prebuilt or source-incompatible JNI library.
        test "$(git -C /src/libtorrent rev-parse HEAD)" = 5a3b1433d5201c06b03593309858d35d9356a847
        "./build-${FQDB_NATIVE_TARGET}.sh"
        cd ..
        ./gradlew --no-daemon jar -x javadocJar -x javadoc -x sourcesJar
        test -s "build/libs/${FQDB_NATIVE_JAR}-${RELEASE_VERSION}.jar"
        test -s "build/libs/jlibtorrent-${RELEASE_VERSION}.jar"
    '

java_jar="$source_dir/build/libs/jlibtorrent-$version.jar"
javap -classpath "$java_jar" com.frostwire.jlibtorrent.swig.session_handle > "$work/native-methods.txt"
for method in fqdb_create_peer_class fqdb_delete_peer_class fqdb_global_peer_class fqdb_upload_priority fqdb_set_upload_priority; do
    grep -q "$method(" "$work/native-methods.txt"
done
cp -- "$java_jar" "$source_dir/build/libs/$native_jar-$version.jar" "$output/"

#!/usr/bin/env bash
# Run inside the upstream's pinned native toolchain image.
set -euo pipefail

target="$1"
output="$2"
if [[ -n "${FQDB_BUILD_UID:-}" && -n "${FQDB_BUILD_GID:-}" ]]; then
    trap 'chown -R "${FQDB_BUILD_UID}:${FQDB_BUILD_GID}" /frostwire-jlibtorrent "$output"' EXIT
fi
version=2.1.3.3.1
case "$target" in
    linux-x86_64|linux-arm64) native_jar="jlibtorrent-$target" ;;
    windows-x86_64) native_jar=jlibtorrent-windows ;;
    *) printf 'Unsupported native target: %s\n' "$target" >&2; exit 2 ;;
esac
export CONTINUE_BUILD=1 RELEASE_VERSION="$version" LANG=C.UTF-8 LC_ALL=C.UTF-8
test "$(git -C /src/libtorrent rev-parse HEAD)" = 5a3b1433d5201c06b03593309858d35d9356a847
cd /frostwire-jlibtorrent/swig
"./build-$target.sh"
cd ..
./gradlew --no-daemon jar -x javadocJar -x javadoc -x sourcesJar
java_jar="build/libs/jlibtorrent-$version.jar"
methods="$(javap -classpath "$java_jar" com.frostwire.jlibtorrent.swig.session_handle)"
for method in fqdb_create_peer_class fqdb_delete_peer_class fqdb_global_peer_class fqdb_upload_priority fqdb_set_upload_priority; do
    grep -Fq "$method(" <<< "$methods"
done
mkdir -p "$output"
cp -- "$java_jar" "build/libs/$native_jar-$version.jar" "$output/"

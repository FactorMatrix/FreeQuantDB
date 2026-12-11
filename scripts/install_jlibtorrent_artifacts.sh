#!/usr/bin/env bash
# Install the four pinned, verified native artifacts in the local Maven cache.
set -euo pipefail
if [[ "$#" != 1 ]]; then
    printf 'Usage: %s <directory containing the four pinned JNI jars>\n' "$0" >&2
    exit 2
fi
root="$1"
version=2.1.3.3.1
artifacts=(jlibtorrent jlibtorrent-linux-x86_64 jlibtorrent-linux-arm64 jlibtorrent-windows)
for artifact in "${artifacts[@]}"; do
    if [[ ! -s "$root/$artifact-$version.jar" ]]; then
        printf 'Missing %s-%s.jar. Download verified native candidates or build the pinned recipe with scripts/build_jlibtorrent_peer_classes.sh.\n' "$artifact" "$version" >&2
        exit 2
    fi
done
for artifact in "${artifacts[@]}"; do
    mvn --batch-mode --no-transfer-progress org.apache.maven.plugins:maven-install-plugin:3.1.4:install-file \
        "-Dfile=$root/$artifact-$version.jar" -DgroupId=org.freequantdb.native \
        "-DartifactId=$artifact" "-Dversion=$version" -Dpackaging=jar -DgeneratePom=true
done

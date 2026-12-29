ARG CORE_SOURCE=compiled-core
ARG RUNTIME_SOURCE=core-runtime
FROM maven:3.9-eclipse-temurin-17@sha256:1a352420f7aba21f5ad08df31bab55f74c013fb491f1ae8ab1dd7ff9ed698584 AS jdk
WORKDIR /core

# Upstream's pinned x86-64 toolchain cross-compiles the three JNI binaries.
# A named native-jars context can provide the same four inputs without recompiling.
FROM --platform=linux/amd64 ghcr.io/frostwire/jlibtorrent-build@sha256:6e615f4b74680f62c872b4aba8752bb89ed3eb979b91cd58c293d67c30ad2abd AS native-toolchain-amd64
COPY scripts/prepare_jlibtorrent_sources.sh scripts/compile_jlibtorrent_in_toolchain.sh /fqdb/scripts/
COPY libtorrent/jlibtorrent-peer-classes.patch /fqdb/libtorrent/

FROM native-toolchain-amd64 AS native-linux-x86-64
RUN bash /fqdb/scripts/prepare_jlibtorrent_sources.sh linux-x86_64 /frostwire-jlibtorrent && \
    bash /fqdb/scripts/compile_jlibtorrent_in_toolchain.sh linux-x86_64 /native

FROM native-toolchain-amd64 AS native-linux-arm64
RUN bash /fqdb/scripts/prepare_jlibtorrent_sources.sh linux-arm64 /frostwire-jlibtorrent && \
    bash /fqdb/scripts/compile_jlibtorrent_in_toolchain.sh linux-arm64 /native

FROM native-toolchain-amd64 AS native-windows
RUN bash /fqdb/scripts/prepare_jlibtorrent_sources.sh windows-x86_64 /frostwire-jlibtorrent && \
    bash /fqdb/scripts/compile_jlibtorrent_in_toolchain.sh windows-x86_64 /native

FROM scratch AS native-jars
COPY --from=native-linux-x86-64 /native/*.jar /
COPY --from=native-linux-arm64 /native/jlibtorrent-linux-arm64-*.jar /
COPY --from=native-windows /native/jlibtorrent-windows-*.jar /

FROM jdk AS compiled-core
COPY backend/ ./
COPY frontend/ /frontend/
COPY skills/fqdb/SKILL.md /skills/fqdb/SKILL.md
COPY scripts/retry_transient_maven.sh scripts/verify_java.sh scripts/install_jlibtorrent_artifacts.sh /tmp/
RUN --mount=type=cache,target=/root/.m2/repository \
    --mount=type=bind,from=native-jars,target=/native-jars \
    bash /tmp/retry_transient_maven.sh bash /tmp/install_jlibtorrent_artifacts.sh /native-jars && \
    bash /tmp/verify_java.sh -Dfqdb.requirePatchedPeerClasses=true && cp target/fqdb-core.jar /fqdb-core.jar

# CI supplies its tested architecture-independent JAR as a named build context.
FROM ${CORE_SOURCE} AS selected-core

# The wheel and container use the same native library selection. The build tool stays here.
FROM --platform=$BUILDPLATFORM python:3.11-slim-trixie@sha256:d53230baf257e695b3d3096b8bfe47bb24ebde171eb74b9d3c5164cf017849cf AS platform-core
ARG TARGETARCH
COPY scripts/platform_core.py /platform_core.py
RUN --mount=type=bind,from=selected-core,source=/fqdb-core.jar,target=/input.jar \
    python /platform_core.py /input.jar /fqdb-core.jar "$TARGETARCH"

FROM jdk AS core-runtime
COPY backend/runtime-modules.txt ./
RUN jlink --add-modules "$(cat runtime-modules.txt)" --strip-debug --no-header-files \
    --no-man-pages --compress=1 --output /core/runtime

# An optional named context supplies reviewed dependencies for offline builds.
FROM scratch AS python-wheels

FROM python:3.11-slim-trixie@sha256:d53230baf257e695b3d3096b8bfe47bb24ebde171eb74b9d3c5164cf017849cf AS python-sdk

ENV PYTHONUNBUFFERED=1 \
    FQDB_DATA_DIR=/data

RUN apt-get update && \
    apt-get install -y --no-install-recommends openssh-client && \
    rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,target=/build,rw --mount=type=cache,target=/root/.cache/pip \
    --mount=type=bind,from=python-wheels,target=/tmp/wheels \
    --mount=type=bind,from=selected-core,source=/fqdb-core.jar,target=/tmp/fqdb-core.jar \
    --mount=type=bind,from=core-runtime,source=/core/runtime,target=/tmp/fqdb-runtime \
    install -Dm644 /tmp/fqdb-core.jar /build/python/src/fqdb/_jvm/fqdb-core.jar && \
    if [ -n "$(find /tmp/wheels -maxdepth 1 -name '*.whl' -print -quit)" ]; then \
        export PIP_NO_INDEX=1 PIP_FIND_LINKS=/tmp/wheels; \
    fi && \
    FQDB_BUILD_JAVA_RUNTIME=/tmp/fqdb-runtime python -m pip install --disable-pip-version-check --only-binary=:all: /build && \
    python -m pip check && \
    FQDB_AUTOSTART=0 python -c "from fqdb.backend.spring import _command; import subprocess; subprocess.run([_command()[0], '-version'], check=True)"

RUN groupadd --gid 10001 fqdb && \
    useradd --uid 10001 --gid fqdb --create-home fqdb && \
    install -d -o fqdb -g fqdb /data /home/fqdb/.config/fqdb

USER fqdb:fqdb
WORKDIR /home/fqdb
VOLUME ["/data"]
EXPOSE 8787/tcp 46881/tcp 46881/udp
CMD ["python", "-m", "fqdb"]

# Default runtime: standalone Java resident service.
FROM ${RUNTIME_SOURCE} AS selected-runtime
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS java-runtime
RUN apt-get update && \
    apt-get install -y --no-install-recommends openssh-client && \
    rm -rf /var/lib/apt/lists/*
COPY --from=selected-runtime /core/runtime /opt/fqdb/runtime
COPY --from=platform-core /fqdb-core.jar /opt/fqdb/fqdb-core.jar
RUN groupadd --gid 10001 fqdb && \
    useradd --uid 10001 --gid fqdb --create-home fqdb && \
    install -d -o fqdb -g fqdb /data /home/fqdb/.config/fqdb && \
    /opt/fqdb/runtime/bin/java -version
RUN printf '%s\n' '#!/bin/sh' 'exec /opt/fqdb/runtime/bin/java -XX:+ExitOnOutOfMemoryError -jar /opt/fqdb/fqdb-core.jar "$@"' > /usr/local/bin/fqdb && chmod 755 /usr/local/bin/fqdb
ENV FQDB_DATA_DIR=/data FQDB_CONTAINER=1
USER fqdb:fqdb
WORKDIR /home/fqdb
VOLUME ["/data"]
ENTRYPOINT ["/opt/fqdb/runtime/bin/java", "-XX:+ExitOnOutOfMemoryError", "-jar", "/opt/fqdb/fqdb-core.jar"]
EXPOSE 8787/tcp 46881/tcp 46881/udp
CMD ["service", "run"]

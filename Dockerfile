FROM maven:3.9-eclipse-temurin-17 AS core-build
WORKDIR /core
COPY backend/ ./
RUN --mount=type=cache,target=/root/.m2/repository mvn --batch-mode --no-transfer-progress verify && \
    jlink --add-modules "$(cat runtime-modules.txt)" --strip-debug --no-header-files \
    --no-man-pages --compress=2 --output /core/runtime

FROM python:3.11-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    FQDB_DATA_DIR=/data

RUN --mount=type=bind,target=/build,rw --mount=type=cache,target=/root/.cache/pip \
    --mount=type=bind,from=core-build,source=/core/target/fqdb-core.jar,target=/tmp/fqdb-core.jar \
    --mount=type=bind,from=core-build,source=/core/runtime,target=/tmp/fqdb-runtime \
    install -Dm644 /tmp/fqdb-core.jar /build/python/src/fqdb/_jvm/fqdb-core.jar && \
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
CMD ["python", "-m", "fqdb.service.daemon", "--container"]

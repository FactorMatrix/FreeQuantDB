FROM python:3.11-slim-trixie

ENV PYTHONUNBUFFERED=1 \
    FQDB_DATA_DIR=/data

RUN --mount=type=bind,target=/build,rw --mount=type=cache,target=/root/.cache/pip \
    python -m pip install --disable-pip-version-check --only-binary=:all: /build && \
    python -m pip check

RUN groupadd --gid 10001 fqdb && \
    useradd --uid 10001 --gid fqdb --create-home fqdb && \
    install -d -o fqdb -g fqdb /data /home/fqdb/.config/fqdb

USER fqdb:fqdb
WORKDIR /home/fqdb
VOLUME ["/data"]
EXPOSE 8787/tcp 46881/tcp 46881/udp
CMD ["python", "-m", "fqdb.service.daemon", "--container"]

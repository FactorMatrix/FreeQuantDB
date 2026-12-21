#!/usr/bin/env bash
# Smoke-test the actual resident entry point without publishing host ports.
set -euo pipefail
instance=$(docker run --detach --network none "$1")
trap 'docker stop --time 25 "$instance" >/dev/null && docker rm -v "$instance" >/dev/null' EXIT
for attempt in {1..60}; do
    if [[ $(docker inspect -f '{{.State.Running}}' "$instance") != true ]]; then break; fi
    if docker exec "$instance" test -s /data/.state/state/service.json; then
        docker exec "$instance" sh -ec '! command -v python && ! command -v python3'
        docker exec "$instance" fqdb gateway --url-only | grep -E '^http://127[.]0[.]0[.]1:[0-9]+/[?]session=[a-zA-Z0-9_-]+$' >/dev/null
        docker exec "$instance" fqdb status | grep -E '"service_running" *: *true' >/dev/null
        exit 0
    fi
    sleep 1
done
docker logs "$instance"
exit 1

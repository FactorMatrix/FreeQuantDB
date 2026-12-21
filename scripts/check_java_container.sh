#!/usr/bin/env bash
# Smoke-test the actual resident entry point without publishing host ports.
set -euo pipefail
instance=$(docker run --detach --network none -e FQDB_GATEWAY_ORIGIN=https://workbench.example:8443 "$1")
trap 'docker stop --time 25 "$instance" >/dev/null && docker rm -v "$instance" >/dev/null' EXIT
for attempt in {1..60}; do
    if [[ $(docker inspect -f '{{.State.Running}}' "$instance") != true ]]; then break; fi
    if docker exec "$instance" test -s /data/.state/state/service.json; then
        docker exec "$instance" sh -ec '! command -v python && ! command -v python3'
        # Exercise the headers forwarded by a TLS-terminating proxy, entirely inside the container.
        # Neither the ticket nor the session credential should reach build logs or process arguments.
        docker exec -i "$instance" bash -euo pipefail <<'CHECK'
link=$(fqdb gateway --url-only)
[[ "$link" =~ ^http://127[.]0[.]0[.]1:([0-9]+)/[?]session=[a-zA-Z0-9_-]+$ ]]
port=${BASH_REMATCH[1]}
request() {
    exec 3<>"/dev/tcp/127.0.0.1/$port"
    printf 'GET %s HTTP/1.0\r\nHost: workbench.example:8443\r\nOrigin: %s\r\nVia: test\r\nCookie: %s\r\n\r\n' \
        "$1" "${3:-https://workbench.example:8443}" "${2:-}" >&3
    cat <&3
    exec 3>&-
}
[[ $(request /) == HTTP/*" 401 "* ]]
[[ $(request /api/console/features) == HTTP/*" 401 "* ]]
path="/?${link#*\?}"
reply=$(request "$path")
[[ "$reply" == HTTP/*" 303 "* && "$reply" == *"; Secure"* ]]
[[ "$reply" =~ Set-Cookie:[[:space:]](fqdb_[0-9]+=[a-zA-Z0-9_-]+) ]]
cookie=${BASH_REMATCH[1]}
[[ $(request "$path") == HTTP/*" 401 "* ]]
[[ $(request /api/console/features "$cookie") == HTTP/*" 200 "* ]]
[[ $(request /api/console/features "$cookie" https://other.example) == HTTP/*" 403 "* ]]
CHECK
        docker exec "$instance" fqdb status | grep -E '"service_running" *: *true' >/dev/null
        exit 0
    fi
    sleep 1
done
docker logs "$instance"
exit 1

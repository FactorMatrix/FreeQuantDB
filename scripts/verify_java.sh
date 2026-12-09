#!/usr/bin/env bash
# Retry only transient repository failures, including cached Maven Central rate limits.
set -u
log=$(mktemp)
trap 'rm -f "$log"' EXIT
for attempt in 1 2 3; do
    mvn --batch-mode --no-transfer-progress -U "$@" verify 2>&1 | tee "$log"
    status=${PIPESTATUS[0]}
    if (( status == 0 )); then exit 0; fi
    if (( attempt == 3 )) || ! grep -Eiq 'status code: (429|5[0-9]{2})|too many requests|connection (reset|timed out)|read timed out|temporary failure in name resolution' "$log"; then
        exit "$status"
    fi
    sleep "$((attempt * 10))"
done

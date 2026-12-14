#!/usr/bin/env bash
# Retry only transient repository failures, including cached Maven Central rate limits.
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec bash "$script_dir/retry_transient_maven.sh" mvn --batch-mode --no-transfer-progress -U "$@" verify

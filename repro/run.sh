#!/bin/sh
# One command for the reproductions: sh repro/run.sh [script ...]
# Needs only docker (with compose). Starts Redis 8.12.0 and Node.js 24.11.0 (images pinned by digest in
# compose.yml), runs the scripts, removes the containers, and exits with the scripts' exit code.
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
compose() {
  docker compose -f "${DIR}/compose.yml" "$@"
}
REPRO_SCRIPTS="$*"
export REPRO_SCRIPTS
rc=0
compose up --attach repro --abort-on-container-exit --exit-code-from repro || rc=$?
compose down --volumes --remove-orphans >/dev/null 2>&1 || true
exit "${rc}"

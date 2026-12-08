#!/bin/sh
# One command for the reproductions: sh repro/run.sh [script ...]
# Needs only docker (with compose). Starts Redis 8.12.0 and Node.js 24.11.0 (images pinned by digest in
# compose.yml), runs the scripts, removes the containers, and exits with the scripts' exit code.
set -eu
DIR="$(cd "$(dirname "$0")" && pwd)"
# A project name of its own per run: two runs on one machine do not share containers or networks.
PROJECT="bullmq-kit-repro-$$"
compose() {
  docker compose -p "${PROJECT}" -f "${DIR}/compose.yml" "$@"
}
REPRO_SCRIPTS="$*"
export REPRO_SCRIPTS
# REPRO_REDIS_IMAGE (optional) replaces the pinned Redis image; the container prints what it got.
echo "server image: ${REPRO_REDIS_IMAGE:-pinned in compose.yml (redis:8.12.0-alpine)}"
rc=0
compose up --attach repro --abort-on-container-exit --exit-code-from repro || rc=$?
compose down --volumes --remove-orphans >/dev/null 2>&1 || true
exit "${rc}"

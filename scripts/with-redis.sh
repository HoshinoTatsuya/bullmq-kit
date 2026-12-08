#!/usr/bin/env bash
# Starts a throwaway Redis in docker on a free port, passes the address in
# REDIS_TEST_URL and runs the given command. If the address is already set (a CI service),
# docker is not needed. The container is removed together with its volumes on any outcome.
# Before the command it prints the server it got (scripts/print-redis-server.cjs: name and version
# from INFO server) and, with REDIS_TEST_EXPECT_SERVER set, refuses a server of another kind.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
if [[ -n "${REDIS_TEST_URL:-}" ]]; then
  REDIS_TEST_IMAGE_USED="none (REDIS_TEST_URL was already set)" node "${HERE}/print-redis-server.cjs"
  exec "$@"
fi
IMAGE="${REDIS_TEST_IMAGE:-redis:7.4-alpine}"
NAME="bullmq-kit-test-redis-$$"
docker run -d --rm --name "${NAME}" -p 127.0.0.1:0:6379 "${IMAGE}" >/dev/null
trap 'docker rm -f -v "${NAME}" >/dev/null 2>&1 || true' EXIT
PORT="$(docker port "${NAME}" 6379/tcp | head -1 | sed 's/.*://')"
for _ in $(seq 1 50); do
  if docker exec "${NAME}" redis-cli ping 2>/dev/null | grep -q PONG; then
    break
  fi
  sleep 0.2
done
docker exec "${NAME}" redis-cli ping | grep -q PONG || { echo "redis did not start" >&2; exit 1; }
REDIS_TEST_URL="redis://127.0.0.1:${PORT}" REDIS_TEST_IMAGE_USED="${IMAGE}" node "${HERE}/print-redis-server.cjs"
REDIS_TEST_URL="redis://127.0.0.1:${PORT}" "$@"

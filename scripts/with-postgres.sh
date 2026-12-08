#!/usr/bin/env bash
# Starts a throwaway PostgreSQL in docker on a free port, passes the address in PG_TEST_URL and runs
# the given command (the BullMQ 6 PostgreSQL backend specs). If the address is already set, docker is
# not needed. The container is removed together with its volumes on any outcome. The password is a
# throwaway value of this container, which listens on 127.0.0.1 only.
set -euo pipefail
if [[ -n "${PG_TEST_URL:-}" ]]; then
  exec "$@"
fi
IMAGE="${PG_TEST_IMAGE:-postgres:17-alpine}"
NAME="bullmq-kit-test-pg-$$"
docker run -d --rm --name "${NAME}" -e POSTGRES_USER=kit -e POSTGRES_PASSWORD=kit -e POSTGRES_DB=kit \
  -p 127.0.0.1:0:5432 "${IMAGE}" >/dev/null
trap 'docker rm -f -v "${NAME}" >/dev/null 2>&1 || true' EXIT
PORT="$(docker port "${NAME}" 5432/tcp | head -1 | sed 's/.*://')"
ready=""
for _ in $(seq 1 100); do
  # pg_isready answers before the init scripts finish; a real query on TCP is the readiness signal.
  if docker exec "${NAME}" psql -h 127.0.0.1 -U kit -d kit -c 'select 1' >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.2
done
[[ -n "${ready}" ]] || { echo "postgres did not start" >&2; exit 1; }
echo "postgres: ${IMAGE} ($(docker exec "${NAME}" psql -h 127.0.0.1 -U kit -d kit -tAc 'show server_version'))"
PG_TEST_URL="postgres://kit:kit@127.0.0.1:${PORT}/kit" "$@"

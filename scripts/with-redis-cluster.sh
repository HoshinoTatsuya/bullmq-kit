#!/usr/bin/env bash
# Starts a Redis Cluster of three masters, passes the addresses in
# REDIS_CLUSTER_TEST_NODES (`host:port,…`) and runs the given command.
# If the addresses are already set, it starts nothing. If redis-server is available (CI: `apk add
# redis`) — nodes as processes; otherwise — in ONE docker container: the nodes see each
# other via 127.0.0.1, and a client on the host via the same ports (announce-ip
# 127.0.0.1, ports mapped one to one). Everything is torn down on any outcome.
# An image named in REDIS_TEST_IMAGE always runs in docker, even where redis-server is installed:
# a run asked for that image must not get the local binary instead.
# Before the command it prints the server it got (scripts/print-redis-server.cjs, first node) and,
# with REDIS_TEST_EXPECT_SERVER set, refuses a server of another kind.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
if [[ -n "${REDIS_CLUSTER_TEST_NODES:-}" ]]; then
  REDIS_TEST_IMAGE_USED="none (REDIS_CLUSTER_TEST_NODES was already set)" node "${HERE}/print-redis-server.cjs"
  exec "$@"
fi
IMAGE="${REDIS_TEST_IMAGE:-redis:7.4-alpine}"
NODE_ARGS="--cluster-enabled yes --cluster-announce-ip 127.0.0.1 --save '' --appendonly no --daemonize yes"
WORKDIR="$(mktemp -d)"
NAME=""
cleanup() {
  if [[ -n "${NAME}" ]]; then
    docker rm -f -v "${NAME}" >/dev/null 2>&1 || true
  fi
  if [[ -f "${WORKDIR}/pids" ]]; then
    while read -r pid; do kill "${pid}" 2>/dev/null || true; done < "${WORKDIR}/pids"
  fi
  rm -rf -- "${WORKDIR}"
}
trap cleanup EXIT

started=""
for _ in 1 2 3 4 5; do
  BASE=$(( 20000 + RANDOM % 20000 ))
  PORTS="${BASE} $((BASE + 1)) $((BASE + 2))"
  if [[ -z "${REDIS_TEST_IMAGE:-}" ]] && command -v redis-server >/dev/null 2>&1; then
    ok=1
    for port in ${PORTS}; do
      if ! redis-server --port "${port}" --dir "${WORKDIR}" --cluster-config-file "nodes-${port}.conf" \
        --cluster-enabled yes --cluster-announce-ip 127.0.0.1 --save '' --appendonly no \
        --daemonize yes --pidfile "${WORKDIR}/${port}.pid" >/dev/null; then
        ok=0
      fi
    done
    sleep 0.3
    for port in ${PORTS}; do
      if [[ -f "${WORKDIR}/${port}.pid" ]]; then cat "${WORKDIR}/${port}.pid" >> "${WORKDIR}/pids"; fi
    done
    if [[ "${ok}" == 1 ]]; then
      started="local"
      break
    fi
  else
    NAME="bullmq-kit-test-cluster-$$-${BASE}"
    if docker run -d --rm --name "${NAME}" \
      -p "127.0.0.1:${BASE}:${BASE}" -p "127.0.0.1:$((BASE + 1)):$((BASE + 1))" -p "127.0.0.1:$((BASE + 2)):$((BASE + 2))" \
      "${IMAGE}" sh -c "for p in ${PORTS}; do redis-server --port \$p --cluster-config-file /tmp/nodes-\$p.conf ${NODE_ARGS}; done; sleep 86400" >/dev/null; then
      started="docker"
      break
    fi
    NAME=""
  fi
done
if [[ -z "${started}" ]]; then
  echo "Redis Cluster did not start: ports are taken or there is no docker/redis-server" >&2
  exit 1
fi

cli() {
  if [[ "${started}" == "docker" ]]; then
    docker exec "${NAME}" redis-cli "$@"
  else
    redis-cli "$@"
  fi
}
for port in ${PORTS}; do
  for _ in $(seq 1 50); do
    if cli -p "${port}" ping 2>/dev/null | grep -q PONG; then break; fi
    sleep 0.2
  done
done
NODES=""
for port in ${PORTS}; do NODES="${NODES} 127.0.0.1:${port}"; done
# shellcheck disable=SC2086
cli --cluster create ${NODES} --cluster-replicas 0 --cluster-yes >/dev/null
for _ in $(seq 1 100); do
  if cli -p "${BASE}" cluster info | grep -q "cluster_state:ok"; then break; fi
  sleep 0.2
done
cli -p "${BASE}" cluster info | grep -q "cluster_state:ok" || { echo "the cluster did not form" >&2; exit 1; }
if [[ "${started}" == "docker" ]]; then USED="${IMAGE}"; else USED="local $(command -v redis-server)"; fi
REDIS_CLUSTER_TEST_NODES="$(echo ${NODES} | tr ' ' ',')" REDIS_TEST_IMAGE_USED="${USED}" node "${HERE}/print-redis-server.cjs"
REDIS_CLUSTER_TEST_NODES="$(echo ${NODES} | tr ' ' ',')" "$@"

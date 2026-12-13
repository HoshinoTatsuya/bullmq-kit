#!/usr/bin/env bash
# Consumer matrix: the built package (npm pack) is installed into throwaway
# projects with different client majors (ioredis 5/6, BullMQ 5/6, without BullMQ) and
# TypeScript (5.9, 6.0, 7). Installation is npm WITHOUT --legacy-peer-deps: npm is strict
# about peerDependencies, and a narrow peer of the package gives ERESOLVE to every consumer of a
# new client version (that is how 0.6.0 broke on ioredis 6). In each project:
# tsc over code that passes REAL clients into the package API (the structural
# ports must accept their types), a check that "no export became any", and the
# runtime of every package entry point under the exports condition the
# consumer picks (require for CJS, import for ESM).
#
# Run: scripts/consumer-matrix.sh (through run-serial, like the tests).
# Directories come from mkdtemp and are removed at the end.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/bullmq-kit-consumers-XXXXXX")"
cleanup() {
  case "${WORK}" in
    "${TMPDIR:-/tmp}"/bullmq-kit-consumers-*) rm -rf "${WORK}" ;;
  esac
}
trap cleanup EXIT

(cd "${ROOT}" && pnpm build >/dev/null && npm pack --silent --pack-destination "${WORK}" >/dev/null)
TARBALL="$(ls "${WORK}"/hoshinotatsuya-bullmq-kit-*.tgz)"

# Consumer code: real ioredis Redis/Cluster and BullMQ Worker/Queue/Job passed into the package API.
CONSUMER_REDIS_TS="import { Cluster, Redis } from 'ioredis';
import { FairShare, GroupConcurrency, GroupRateLimit, isAdmitted, LineSweeper, WAKE_OUTCOME, type AdmittedOutcome, type ClaimOutcome, type GroupConcurrencyRedis, type GroupEvent, type GroupPause, type SlotSubscriber } from '@hoshinotatsuya/bullmq-kit';
import { BULLMQ_SUPPORTED_VERSIONS, OrphanedJobsCleanup, unsupportedBullmqVersion, type CleanupRedis } from '@hoshinotatsuya/bullmq-kit/orphan-cleanup';
import { lineToPrometheus, QueueInspector, toPrometheus, type QueueHealth, type QueueInspection } from '@hoshinotatsuya/bullmq-kit/inspect';

// skipLibCheck hides errors in the package declarations, and an unresolvable import in them
// silently becomes any. The assertion below does not compile if any export became any.
type IsAny<T> = 0 extends 1 & T ? true : false;
type NotAny<T> = IsAny<T> extends true ? never : true;
export const typed: [
  NotAny<typeof OrphanedJobsCleanup>, NotAny<typeof QueueInspector>, NotAny<typeof GroupConcurrency>,
  NotAny<QueueHealth>, NotAny<typeof BULLMQ_SUPPORTED_VERSIONS>, NotAny<QueueInspection>,
] = [true, true, true, true, true, true];

declare const redis: Redis;
declare const cluster: Cluster;
export const ports: [CleanupRedis, CleanupRedis, GroupConcurrencyRedis, SlotSubscriber] = [redis, cluster, cluster, redis.duplicate()];
export const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: ['bull:q'] });
export const clusterCleanup = new OrphanedJobsCleanup(cluster, { queuePrefixes: ['{bull}:q'], scanClients: () => cluster.nodes('master') });
export const inspector = new QueueInspector(redis, { queuePrefixes: ['bull:q'] });
export const slots = new GroupConcurrency(redis, { prefix: 'slots', subscriber: redis.duplicate() });
export const fair = new FairShare(cluster, { prefix: '{fair}' });
export const rate = new GroupRateLimit(redis, { prefix: 'rate' });
export const paused = (health: QueueHealth): boolean => health.paused;
export const text: string = toPrometheus([]);
export const settledText = async (): Promise<string> =>
  toPrometheus((await inspector.inspectSettled()).flatMap((each: QueueInspection) => (each.status === 'fulfilled' ? [each.health] : [])));
export const latestSupported: string | null = unsupportedBullmqVersion('bullmq:6.7.7');
export const lined = new GroupConcurrency(cluster, { prefix: '{lined}', line: { wake: async () => WAKE_OUTCOME.woken } });
export const sweeper = new LineSweeper(lined);
export const lineText = async (): Promise<string> => lineToPrometheus(await lined.lineSummary());
// 0.13: pausing a group, a capped line with priorities, two refusals tested with isAdmitted.
export const events = new GroupConcurrency(redis, { prefix: 'events', onGroupEvent: (_group: string, event: GroupEvent) => event.kind });
export const pausedGroup = async (): Promise<GroupPause> => lined.pause('t', { forMs: 1_000 });
export const resumed = async (): Promise<boolean> => lined.resume('t');
export const pauses = async (): Promise<readonly GroupPause[]> => [...(await lined.pausedGroups()), ...((await lined.paused('t')) === null ? [] : [])];
export const claimed = async (): Promise<ClaimOutcome> =>
  (await lined.claim('t', 'h', { limit: 1, ttlMs: 1_000, maxLineLength: 10 }, { ticket: 'k', safetyDelayMs: 1_000, priority: 3 })).outcome;
export const ran = async (): Promise<string | null> => {
  const result = await slots.withSlot('t', 'h', { limit: 1, ttlMs: 1_000 }, async () => 'v');
  return isAdmitted(result) ? result.value : null;
};
export const admitted = async (): Promise<AdmittedOutcome | null> => {
  const outcome = await slots.acquire('t', 'h', { limit: 1, ttlMs: 1_000 });
  return isAdmitted(outcome) ? outcome : null;
};
"

CONSUMER_BULLMQ_TS="import { Job, Queue, Worker } from 'bullmq';
import { GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay, acquireOrPark, attachDeadLetter, bullmqWaker, retryDeadLetter, WorkerShutdown, type DeadLetterEntry } from '@hoshinotatsuya/bullmq-kit/bullmq';
import { Redis } from 'ioredis';
import { slots } from './redis-consumer';

declare const worker: Worker;
declare const queue: Queue;
declare const deadLetters: Queue<DeadLetterEntry>;
declare const job: Job;
export const shutdown = new WorkerShutdown().attach(worker);
export const detach = attachDeadLetter(worker, deadLetters);
export const delayed = (token: string) =>
  acquireOrDelay(job, token, () => slots.acquireDetailed('g', String(job.id), { limit: 1, ttlMs: 1_000 }));
export const retried = (entry: Job<DeadLetterEntry>) => retryDeadLetter(entry, queue);
declare const redis: Redis;
export const lined = new GroupConcurrency(redis, { prefix: 'lined', line: { wake: bullmqWaker([queue]) } });
export const parked = (token: string) =>
  acquireOrPark(job, token, { slots: lined, group: 'g', holder: String(job.id), slot: { limit: 1, ttlMs: 1_000 } });
export const capped = (token: string) =>
  acquireOrPark(
    job,
    token,
    { slots: lined, group: 'g', holder: String(job.id), slot: { limit: 1, ttlMs: 1_000, maxLineLength: 100 } },
    { priority: job.opts.priority ?? 0, failWhenFull: true },
  );
"

# Runtime: every entry point loads, the cleanup is built over a lazy client (without Redis),
# and the version gate accepts the latest BullMQ of its major.
RUNTIME_BODY='
  const { Redis } = ioredis;
  const redis = new Redis({ lazyConnect: true });
  const cleanup = new orphan.OrphanedJobsCleanup(redis, { queuePrefixes: ["bull:q"] });
  const inspector = new inspect.QueueInspector(redis, { queuePrefixes: ["bull:q"] });
  const slots = new root.GroupConcurrency(redis, { prefix: "slots" });
  if (!cleanup || !inspector || !slots || (kit !== null && typeof kit.WorkerShutdown !== "function")) process.exit(1);
  if (kit !== null && (typeof kit.acquireOrPark !== "function" || typeof kit.bullmqWaker !== "function")) process.exit(3);
  if (typeof root.LineSweeper !== "function" || typeof inspect.lineToPrometheus !== "function") process.exit(4);
  if (orphan.unsupportedBullmqVersion("bullmq:6.7.7") !== null || orphan.unsupportedBullmqVersion("bullmq:5.81.5") !== null) process.exit(2);
  redis.disconnect();
'

failures=0
run_case() {
  local label="$1" type="$2" module="$3" resolution="$4" ioredis="$5" bullmq="$6" typescript="$7" types_node="$8"
  local dir="${WORK}/${label}"
  mkdir -p "${dir}/src"
  local bullmq_dep=""
  if [[ -n "${bullmq}" ]]; then
    bullmq_dep="\"bullmq\": \"${bullmq}\","
  fi
  cat >"${dir}/package.json" <<JSON
{
  "name": "consumer-${label}",
  "private": true,
  "type": "${type}",
  "dependencies": {
    "@hoshinotatsuya/bullmq-kit": "file:${TARBALL}",
    ${bullmq_dep}
    "ioredis": "${ioredis}"
  },
  "devDependencies": {
    "@types/node": "${types_node}",
    "typescript": "${typescript}"
  }
}
JSON
  cat >"${dir}/tsconfig.json" <<JSON
{
  "compilerOptions": {
    "module": "${module}",
    "moduleResolution": "${resolution}",
    "target": "ES2023",
    "strict": true,
    "exactOptionalPropertyTypes": true,
    "noUncheckedIndexedAccess": true,
    "esModuleInterop": true,
    "skipLibCheck": true,
    "types": ["node"],
    "noEmit": true
  },
  "include": ["src"]
}
JSON
  printf '%s' "${CONSUMER_REDIS_TS}" >"${dir}/src/redis-consumer.ts"
  if [[ -n "${bullmq}" ]]; then
    # ESM with nodenext requires an extension in a relative import.
    if [[ "${type}" == "module" ]]; then
      printf '%s' "${CONSUMER_BULLMQ_TS}" | sed "s#'./redis-consumer'#'./redis-consumer.js'#" >"${dir}/src/bullmq-consumer.ts"
    else
      printf '%s' "${CONSUMER_BULLMQ_TS}" >"${dir}/src/bullmq-consumer.ts"
    fi
  fi
  if ! (cd "${dir}" && npm install --no-audit --no-fund --loglevel=error >"${dir}/install.log" 2>&1); then
    echo "${label}: npm install (without --legacy-peer-deps) — RED"; grep -E 'ERESOLVE|peer|error' "${dir}/install.log" | head -6
    failures=$((failures + 1)); return
  fi
  local installed
  installed="$(cd "${dir}" && node -p 'const v = (n) => { try { return require(n + "/package.json").version } catch { return "—" } }; ["ioredis " + v("ioredis"), "bullmq " + v("bullmq"), "typescript " + v("typescript")].join(", ")')"
  echo "${label}: installed ${installed}"
  if (cd "${dir}" && node_modules/.bin/tsc -p tsconfig.json >"${dir}/tsc.log" 2>&1); then
    echo "${label}: tsc — green"
  else
    echo "${label}: tsc — RED"; head -8 "${dir}/tsc.log"; failures=$((failures + 1))
  fi
  # Without BullMQ the /bullmq entry point does not load (bullmq is an optional peer); the others must.
  local runtime kit_esm="null" kit_cjs="null"
  if [[ -n "${bullmq}" ]]; then
    kit_esm="await import('@hoshinotatsuya/bullmq-kit/bullmq')"
    kit_cjs="require('@hoshinotatsuya/bullmq-kit/bullmq')"
  fi
  if [[ "${type}" == "module" ]]; then
    runtime="const ioredis = await import('ioredis'); const root = await import('@hoshinotatsuya/bullmq-kit'); const kit = ${kit_esm}; const orphan = await import('@hoshinotatsuya/bullmq-kit/orphan-cleanup'); const inspect = await import('@hoshinotatsuya/bullmq-kit/inspect'); ${RUNTIME_BODY}"
  else
    runtime="const ioredis = require('ioredis'); const root = require('@hoshinotatsuya/bullmq-kit'); const kit = ${kit_cjs}; const orphan = require('@hoshinotatsuya/bullmq-kit/orphan-cleanup'); const inspect = require('@hoshinotatsuya/bullmq-kit/inspect'); ${RUNTIME_BODY}"
  fi
  if (cd "${dir}" && node --input-type="${type}" -e "${runtime}" >"${dir}/runtime.log" 2>&1); then
    echo "${label}: entry point runtime — green"
  else
    echo "${label}: entry point runtime — RED"; head -5 "${dir}/runtime.log"; failures=$((failures + 1))
  fi
}

# label | type | module | resolution | ioredis | bullmq | typescript | @types/node
run_case latest-esm-ts7 module nodenext nodenext 6.0.0 6.7.7 7.0.2 26.6.6
run_case latest-cjs-ts6 commonjs node16 node16 6.0.0 6.7.7 6.0.3 24.0.15
run_case bullmq5-ioredis6 commonjs nodenext nodenext 6.0.0 5.81.5 5.9.3 24.0.15
run_case bullmq6-ioredis5 commonjs nodenext nodenext 5.11.1 6.0.0 6.0.3 24.0.15
run_case oldest commonjs node16 node16 5.11.1 5.72.0 5.9.3 24.0.15
run_case without-bullmq module nodenext nodenext 6.0.0 "" 7.0.2 26.6.6

if [[ "${failures}" -gt 0 ]]; then
  echo "consumer matrix: ${failures} red"
  exit 1
fi
echo "consumer matrix: all green"

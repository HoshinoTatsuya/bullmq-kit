// Defect 1, the full form: a per-tenant limit of 3 in real BullMQ 6 workers, with attempts that fail
// and are retried and a worker process killed mid-job, so stalled-job recovery kicks in. REPRO_VICTIM
// picks the job whose start triggers the kill (job-2 by default: the first fetch burst).
//   BEFORE: the plain way: INCR on start, DECR in `finally` and in the `stalled` handler; a second
//           variant adds a DECR in the `failed` handler and before a retry (REPRO_RELEASES overrides).
//   AFTER:  GroupConcurrency + acquireOrDelay, a `finally` release and nothing else.
//   PARK:   GroupConcurrency + acquireOrPark (a FIFO line per tenant), a `finally` release and a LineSweeper.
// The number of attempts of one tenant running at the same moment is measured separately from all
// limiters (tenant-limit/worker.ts). Exit code 1 if AFTER or PARK ever runs more than 3, never reaches 3, or the
// round did not contain the failures it is meant to contain (REPRO_FAILING=0: no failing attempts).
// Run: sh repro/run.sh bullmq-tenant-limit
import { type ChildProcess, fork } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';

import { Queue } from 'bullmq';
import { Redis } from 'ioredis';

import {
  CONCURRENCY,
  DEFAULT_BEFORE_VARIANTS,
  FAIL_EVERY,
  FAIL_REMAINDER,
  JOBS,
  type JobData,
  keysOf,
  LIMIT,
  MODE,
  type Mode,
  parseReleases,
  parseVictim,
  type ReleaseSource,
  TENANT,
  type ToChild,
  type ToParent,
  WORKERS,
} from './tenant-limit/shared.ts';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const ROUNDS = Number(process.env.REPRO_ROUNDS ?? '5');
const FAILING = process.env.REPRO_FAILING !== '0';
const VICTIM_JOB = parseVictim(process.env.REPRO_VICTIM);
const BEFORE_VARIANTS: readonly (readonly ReleaseSource[])[] =
  (process.env.REPRO_RELEASES ?? '') === ''
    ? DEFAULT_BEFORE_VARIANTS
    : (process.env.REPRO_RELEASES as string).split(';').map(parseReleases);

/** One side of a round: a BEFORE variant (where the counter releases) or AFTER. */
type Side = { readonly mode: Mode; readonly releases: readonly ReleaseSource[]; readonly label: string };
const SIDES: readonly Side[] = [
  ...BEFORE_VARIANTS.map((releases) => ({
    mode: MODE.before,
    releases,
    label: `BEFORE  INCR/DECR, DECR in ${releases.join('+')}`,
  })),
  { mode: MODE.after, releases: [], label: 'AFTER   GroupConcurrency' },
  { mode: MODE.park, releases: [], label: 'PARK    GroupConcurrency + acquireOrPark' },
];
const ROUND_TIMEOUT_MS = 90_000;
/**
 * A BEFORE round with no job finishing for this long is stuck: a counter that never got the DECRs of
 * the killed process has no free slot left. That is a result (the counter lost slots), not an error.
 */
const BEFORE_STALL_MS = 20_000;
const WORKER_FILE = fileURLToPath(new URL('./tenant-limit/worker.ts', import.meta.url));

type RoundResult = {
  readonly peak: number;
  readonly completed: number;
  readonly failedForGood: number;
  readonly events: Record<string, string>;
  readonly counterAtEnd: string | null;
  /** BEFORE only: the round stopped making progress (the killed process's slots never came back). */
  readonly stuck: boolean;
  /** Fetches per job (BullMQ `attemptsStarted`, averaged): every delay or park is one more fetch. */
  readonly startsPerJob: number;
  /** Jobs whose first admitted attempt started after that of a job created later than them. */
  readonly outOfOrder: number;
};

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function startWorker(side: Side, run: string, queueName: string): Promise<ChildProcess> {
  const child = fork(WORKER_FILE, [], {
    env: {
      ...process.env,
      REDIS_URL: url,
      REPRO_MODE: side.mode,
      REPRO_RELEASES: side.releases.join(','),
      REPRO_RUN: run,
      REPRO_QUEUE: queueName,
    },
  });
  const [message] = (await once(child, 'message')) as [ToParent];
  if (message.type !== 'ready') {
    throw new Error(`worker ${child.pid} sent ${JSON.stringify(message)} instead of ready`);
  }
  return child;
}

async function stopWorker(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return;
  }
  const exited = once(child, 'exit');
  child.send({ type: 'stop' } satisfies ToChild);
  const timer = setTimeout(() => child.kill('SIGKILL'), 15_000);
  await exited;
  clearTimeout(timer);
}

async function runRound(redis: Redis, side: Side, round: number): Promise<RoundResult> {
  const mode = side.mode;
  const run = `${mode}-${round}-${process.pid}-${Date.now()}`;
  const keys = keysOf(run);
  const queueName = `tenant-limit-${run}`;
  const queue = new Queue<JobData>(queueName, {
    connection: redis.duplicate({ maxRetriesPerRequest: null }),
  });
  const children = await Promise.all(
    Array.from({ length: WORKERS }, () => startWorker(side, run, queueName)),
  );

  // Kill the process that runs the victim job, while the job works: no finally, no failed event.
  let killed = false;
  const firstStarts: number[] = [];
  for (const child of children) {
    child.on('message', (message: ToParent) => {
      const index = Number(message.type === 'started' ? message.jobId.slice('job-'.length) : Number.NaN);
      if (Number.isInteger(index) && !firstStarts.includes(index)) {
        firstStarts.push(index);
      }
      if (message.type !== 'started' || message.jobId !== VICTIM_JOB || killed) {
        return;
      }
      killed = true;
      // Marked dead first: from now on its attempts are not counted as running.
      void redis.sadd(keys.dead, String(child.pid)).then(() => child.kill('SIGKILL'));
    });
  }

  await queue.addBulk(
    Array.from({ length: JOBS }, (_, index) => ({
      name: 'report',
      data: { tenant: TENANT, failAttempts: FAILING && index % FAIL_EVERY === FAIL_REMAINDER ? 1 : 0 },
      opts: { jobId: `job-${index}`, attempts: 3, backoff: { type: 'fixed', delay: 100 } },
    })),
  );

  const deadline = Date.now() + ROUND_TIMEOUT_MS;
  let counts = await queue.getJobCounts('completed', 'failed');
  let finished = (counts.completed ?? 0) + (counts.failed ?? 0);
  let progressAt = Date.now();
  let stuck = false;
  while (finished < JOBS) {
    if (mode === MODE.before && Date.now() - progressAt > BEFORE_STALL_MS) {
      stuck = true;
      break;
    }
    if (Date.now() > deadline) {
      throw new Error(
        `${mode} round ${round}: not finished in ${ROUND_TIMEOUT_MS} ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(100);
    counts = await queue.getJobCounts('completed', 'failed');
    const now = (counts.completed ?? 0) + (counts.failed ?? 0);
    if (now !== finished) {
      finished = now;
      progressAt = Date.now();
    }
  }
  await Promise.all(children.map(stopWorker));

  const jobs = await queue.getJobs(['completed', 'failed'], 0, -1);
  let latest = -1;
  let outOfOrder = 0;
  for (const index of firstStarts) {
    outOfOrder += index < latest ? 1 : 0;
    latest = Math.max(latest, index);
  }
  const result: RoundResult = {
    startsPerJob: jobs.reduce((sum, job) => sum + job.attemptsStarted, 0) / Math.max(1, jobs.length),
    outOfOrder,
    peak: Number((await redis.get(keys.peak)) ?? '0'),
    completed: counts.completed ?? 0,
    failedForGood: counts.failed ?? 0,
    events: await redis.hgetall(keys.events),
    counterAtEnd: await redis.get(keys.counter(TENANT)),
    stuck,
  };
  await queue.obliterate({ force: true });
  await queue.close();
  await queue.disconnect();
  const leftovers = await redis.keys(`repro:${run}:*`);
  if (leftovers.length > 0) {
    await redis.del(...leftovers);
  }
  if (!killed) {
    throw new Error(`${mode} round ${round}: the victim job never started, no worker was killed`);
  }
  return result;
}

function describe(side: Side, round: number, result: RoundResult): string {
  const event = (name: string) => Number(result.events[name] ?? '0');
  // BEFORE only: how many of the stalled jobs had no INCR without a DECR when their process was killed
  // (fetched, but not admitted: at the limit, on their way to `delayed`); their DECR frees nothing.
  const nonHolders =
    side.mode !== MODE.before ? '' : ` (${event('stalled:no-slot')} of them had no slot to give back)`;
  const stuck = result.stuck ? ` (stuck: no job finished for ${BEFORE_STALL_MS / 1000} s)` : '';
  const common = `peak ${result.peak} running (limit ${LIMIT}); failed attempts ${event('failed')}, stalled ${event('stalled')}${nonHolders}; ${result.completed}/${JOBS} completed${stuck}`;
  if (side.mode !== MODE.before) {
    return (
      `round ${round}  ${side.label}: ${common}; ${result.startsPerJob.toFixed(2)} starts per job, ` +
      `${result.outOfOrder} of ${JOBS} started after a job created later`
    );
  }
  const decr = side.releases.map((source) => `${source} ${event(`decr:${source}`)}`);
  // Every call is counted in the script that makes it, so these add up to the counter's final value.
  return (
    `round ${round}  ${side.label}: ${common}; ` +
    `INCR ${event('incr:admitted')} admitted + ${event('incr:over-limit')} over the limit, ` +
    `DECR ${event('decr:undo')} undo, ${decr.join(', ')}; counter at the end ${result.counterAtEnd ?? 0}`
  );
}

/** BEFORE: the counter's final value minus what the counted calls add up to; 0 when nothing was missed. */
function unaccounted(side: Side, result: RoundResult): number {
  const event = (name: string) => Number(result.events[name] ?? '0');
  const decr = side.releases.reduce((sum, source) => sum + event(`decr:${source}`), 0);
  const expected = event('incr:admitted') + event('incr:over-limit') - event('decr:undo') - decr;
  return Number(result.counterAtEnd ?? '0') - expected;
}

async function main(): Promise<number> {
  const redis = new Redis(url);
  const problems: string[] = [];
  const peaks = new Map<Side, number[]>(SIDES.map((side) => [side, []]));
  const stuckRounds = new Map<Side, number>(SIDES.map((side) => [side, 0]));
  try {
    console.log(
      `BullMQ workers: ${WORKERS} processes x concurrency ${CONCURRENCY} (${WORKERS * CONCURRENCY} BullMQ slots ` +
        `before the kill, ${(WORKERS - 1) * CONCURRENCY} after), ${JOBS} jobs of one tenant, limit ${LIMIT}; ` +
        (FAILING
          ? `every ${FAIL_EVERY}th job fails once and is retried`
          : 'no attempt fails (REPRO_FAILING=0)') +
        `; the process running ${VICTIM_JOB} is killed when that job starts its work`,
    );
    for (let round = 1; round <= ROUNDS; round++) {
      for (const side of SIDES) {
        const result = await runRound(redis, side, round);
        peaks.get(side)?.push(result.peak);
        if (result.stuck) stuckRounds.set(side, (stuckRounds.get(side) ?? 0) + 1);
        console.log(describe(side, round, result));
        if (side.mode === MODE.before) {
          const mismatch = unaccounted(side, result);
          if (mismatch !== 0) problems.push(`round ${round}: BEFORE counts miss ${mismatch} counter calls`);
          continue;
        }
        const name = side.mode === MODE.park ? 'PARK' : 'AFTER';
        if (result.peak > LIMIT) problems.push(`round ${round}: ${name} ran ${result.peak} at once`);
        if (result.peak < LIMIT) problems.push(`round ${round}: ${name} never reached ${LIMIT}`);
        if (result.completed !== JOBS) problems.push(`round ${round}: ${name} completed ${result.completed}`);
        const failed = Number(result.events.failed ?? '0');
        if (FAILING && failed === 0) problems.push(`round ${round}: no attempt failed`);
        if (!FAILING && failed > 0)
          problems.push(`round ${round}: ${failed} attempts failed with REPRO_FAILING=0`);
        if (Number(result.events.stalled ?? '0') === 0) problems.push(`round ${round}: no job stalled`);
      }
    }
  } finally {
    redis.disconnect();
  }

  for (const side of SIDES) {
    const sidePeaks = peaks.get(side) ?? [];
    const exceeded = sidePeaks.filter((peak) => peak > LIMIT).length;
    const verdict =
      side.mode !== MODE.before
        ? ''
        : exceeded > 0
          ? `; exceeded the limit in ${exceeded} of ${ROUNDS} rounds`
          : `; did not exceed the limit in any of ${ROUNDS} rounds`;
    const stuck = stuckRounds.get(side) ?? 0;
    const stuckVerdict =
      stuck > 0
        ? `; got stuck in ${stuck} of ${ROUNDS} rounds (the killed process's slots never came back)`
        : '';
    console.log(
      `${side.label}: peak per round ${sidePeaks.join(', ')} (limit ${LIMIT})${verdict}${stuckVerdict}`,
    );
  }
  if (problems.length > 0) {
    console.log(`FAIL: ${problems.join('; ')}`);
    return 1;
  }
  console.log(`OK: AFTER and PARK never ran more than ${LIMIT}`);
  return 0;
}

process.exitCode = await main();

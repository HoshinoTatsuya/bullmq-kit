// Defect 1, the full form: a per-tenant limit of 3 in real BullMQ 6 workers, with attempts that fail
// and are retried and a worker process killed mid-job, so stalled-job recovery kicks in.
//   BEFORE: the plain way: INCR on start, DECR in `finally`, on `failed`, on `stalled` and on a retry.
//   AFTER:  GroupConcurrency + acquireOrDelay, a `finally` release and nothing else.
// The number of attempts of one tenant running at the same moment is measured separately from both
// limiters (tenant-limit/worker.ts). Exit code 1 if AFTER ever runs more than 3, never reaches 3, or the
// round did not contain the failures it is meant to contain.
// Run: sh repro/run.sh bullmq-tenant-limit
import { type ChildProcess, fork } from 'node:child_process';
import { once } from 'node:events';
import { fileURLToPath } from 'node:url';

import { Queue } from 'bullmq';
import { Redis } from 'ioredis';

import {
  CONCURRENCY,
  FAIL_EVERY,
  FAIL_REMAINDER,
  JOBS,
  type JobData,
  keysOf,
  LIMIT,
  MODE,
  type Mode,
  TENANT,
  type ToChild,
  type ToParent,
  VICTIM_JOB,
  WORKERS,
} from './tenant-limit/shared.ts';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const ROUNDS = Number(process.env.REPRO_ROUNDS ?? '3');
const ROUND_TIMEOUT_MS = 90_000;
const WORKER_FILE = fileURLToPath(new URL('./tenant-limit/worker.ts', import.meta.url));

type RoundResult = {
  readonly peak: number;
  readonly completed: number;
  readonly failedForGood: number;
  readonly events: Record<string, string>;
  readonly counterAtEnd: string | null;
};

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function startWorker(mode: Mode, run: string, queueName: string): Promise<ChildProcess> {
  const child = fork(WORKER_FILE, [], {
    env: { ...process.env, REDIS_URL: url, REPRO_MODE: mode, REPRO_RUN: run, REPRO_QUEUE: queueName },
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

async function runRound(redis: Redis, mode: Mode, round: number): Promise<RoundResult> {
  const run = `${mode}-${round}-${process.pid}-${Date.now()}`;
  const keys = keysOf(run);
  const queueName = `tenant-limit-${run}`;
  const queue = new Queue<JobData>(queueName, {
    connection: redis.duplicate({ maxRetriesPerRequest: null }),
  });
  const children = await Promise.all(
    Array.from({ length: WORKERS }, () => startWorker(mode, run, queueName)),
  );

  // Kill the process that runs the victim job, while the job works: no finally, no failed event.
  let killed = false;
  for (const child of children) {
    child.on('message', (message: ToParent) => {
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
      data: { tenant: TENANT, failAttempts: index % FAIL_EVERY === FAIL_REMAINDER ? 1 : 0 },
      opts: { jobId: `job-${index}`, attempts: 3, backoff: { type: 'fixed', delay: 100 } },
    })),
  );

  const deadline = Date.now() + ROUND_TIMEOUT_MS;
  let counts = await queue.getJobCounts('completed', 'failed');
  while ((counts.completed ?? 0) + (counts.failed ?? 0) < JOBS) {
    if (Date.now() > deadline) {
      throw new Error(
        `${mode} round ${round}: not finished in ${ROUND_TIMEOUT_MS} ms: ${JSON.stringify(counts)}`,
      );
    }
    await sleep(100);
    counts = await queue.getJobCounts('completed', 'failed');
  }
  await Promise.all(children.map(stopWorker));

  const result: RoundResult = {
    peak: Number((await redis.get(keys.peak)) ?? '0'),
    completed: counts.completed ?? 0,
    failedForGood: counts.failed ?? 0,
    events: await redis.hgetall(keys.events),
    counterAtEnd: await redis.get(keys.counter(TENANT)),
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

function describe(mode: Mode, round: number, result: RoundResult): string {
  const event = (name: string) => Number(result.events[name] ?? '0');
  const common = `peak ${result.peak} running (limit ${LIMIT}); failed attempts ${event('failed')}, stalled ${event('stalled')}; ${result.completed}/${JOBS} completed`;
  if (mode === MODE.after) {
    return `round ${round}  AFTER   GroupConcurrency   ${common}`;
  }
  const decr = ['finally', 'failed', 'stalled', 'retry'].map(
    (source) => `${source} ${event(`decr:${source}`)}`,
  );
  return `round ${round}  BEFORE  INCR/DECR counter  ${common}; INCR ${event('incr:admitted')}, DECR ${decr.join(', ')}; counter at the end ${result.counterAtEnd ?? 0}`;
}

async function main(): Promise<number> {
  const redis = new Redis(url);
  const problems: string[] = [];
  const peaks: Record<Mode, number[]> = { before: [], after: [] };
  try {
    console.log(
      `BullMQ workers: ${WORKERS} processes x concurrency ${CONCURRENCY}, ${JOBS} jobs of one tenant, limit ${LIMIT}; ` +
        `every ${FAIL_EVERY}th job fails once and is retried; the process running ${VICTIM_JOB} is killed mid-job`,
    );
    for (let round = 1; round <= ROUNDS; round++) {
      for (const mode of [MODE.before, MODE.after]) {
        const result = await runRound(redis, mode, round);
        peaks[mode].push(result.peak);
        console.log(describe(mode, round, result));
        if (mode !== MODE.after) {
          continue;
        }
        if (result.peak > LIMIT) problems.push(`round ${round}: AFTER ran ${result.peak} at once`);
        if (result.peak < LIMIT) problems.push(`round ${round}: AFTER never reached ${LIMIT}`);
        if (result.completed !== JOBS) problems.push(`round ${round}: AFTER completed ${result.completed}`);
        if (Number(result.events.failed ?? '0') === 0) problems.push(`round ${round}: no attempt failed`);
        if (Number(result.events.stalled ?? '0') === 0) problems.push(`round ${round}: no job stalled`);
      }
    }
  } finally {
    redis.disconnect();
  }

  const exceeded = peaks.before.filter((peak) => peak > LIMIT).length;
  console.log(`BEFORE peak per round: ${peaks.before.join(', ')} (limit ${LIMIT})`);
  console.log(`AFTER  peak per round: ${peaks.after.join(', ')} (limit ${LIMIT})`);
  console.log(
    exceeded > 0
      ? `BEFORE exceeded the limit in ${exceeded} of ${ROUNDS} rounds`
      : `BEFORE did not exceed the limit in any of ${ROUNDS} rounds: the defect did not reproduce in this run`,
  );
  if (problems.length > 0) {
    console.log(`FAIL: ${problems.join('; ')}`);
    return 1;
  }
  console.log(`OK: AFTER never ran more than ${LIMIT}`);
  return 0;
}

process.exitCode = await main();

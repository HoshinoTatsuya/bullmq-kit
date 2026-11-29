'use strict';
/**
 * Throughput of a group under a cap through `acquireOrDelay` on
 * real BullMQ. Run:
 * `pnpm build && scripts/with-redis.sh node bench/acquire-or-delay-load.cjs [dist] [jobs] [cap] [work ms] [ttl ms]`.
 * `dist` is the package build directory (`../dist` by default): this way the same
 * load is run against two versions.
 *
 * What is measured is what the queue owner sees: how long it took to complete all jobs,
 * how long each one waited (finishedOn − timestamp), how many postponements and Redis scripts
 * it took. The work is short, the slot TTL is long — exactly the case where the
 * `retryAfterMs` hint (the worst case) is almost equal to the slot TTL.
 */
const { randomUUID } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const path = require('node:path');
const Redis = require('ioredis');
const { Queue, Worker } = require('bullmq');

const [distArg, jobsArg, limitArg, workArg, ttlArg] = process.argv.slice(2);
const dist = path.resolve(__dirname, distArg ?? '../dist');
const { GroupConcurrency } = require(path.join(dist, 'index.js'));
const { acquireOrDelay } = require(path.join(dist, 'bullmq', 'index.js'));
const jobs = Number(jobsArg ?? 200);
const limit = Number(limitArg ?? 10);
const workMs = Number(workArg ?? 20);
const ttlMs = Number(ttlArg ?? 30_000);
const DEADLINE_MS = 240_000;

const pct = (values, p) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
};

(async () => {
  const url = new URL(process.env.REDIS_TEST_URL ?? 'redis://127.0.0.1:6379');
  const connection = { host: url.hostname, port: Number(url.port), maxRetriesPerRequest: null };
  const redis = new Redis(connection);
  await redis.flushall();
  await redis.config('RESETSTAT');
  const name = `bench-${randomUUID()}`;
  const queue = new Queue(name, { connection });
  const slots = new GroupConcurrency(redis, { prefix: 'bench-aod' });
  let active = 0;
  let maxActive = 0;
  let limited = 0;
  const worker = new Worker(
    name,
    async (job, token) => {
      await acquireOrDelay(job, token, async () => {
        const result = await slots.acquireDetailed('hot', `${name}:${job.id}`, { limit, ttlMs });
        if (result.outcome === 'limit') {
          limited += 1;
        }
        return result;
      });
      try {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await new Promise((resolve) => setTimeout(resolve, workMs));
      } finally {
        active -= 1;
        await slots.release('hot', `${name}:${job.id}`);
      }
    },
    { connection, concurrency: 50 },
  );
  const started = performance.now();
  await queue.addBulk(Array.from({ length: jobs }, (_, i) => ({ name: 'w', data: { i } })));
  let done = 0;
  while (done < jobs && performance.now() - started < DEADLINE_MS) {
    done = await queue.getCompletedCount();
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  const totalMs = Math.round(performance.now() - started);
  const completed = await queue.getJobs(['completed'], 0, -1);
  const waits = completed.map((job) => job.finishedOn - job.timestamp - workMs);
  const delays = completed.reduce((sum, job) => sum + Math.max(0, (job.attemptsStarted ?? 1) - 1), 0);
  const stats = await redis.info('commandstats');
  // EVAL — the group cap scripts, EVALSHA — BullMQ's own scripts (postponements, transitions).
  const evals = Number(/cmdstat_eval:calls=(\d+)/.exec(stats)?.[1] ?? 0);
  const evalshas = Number(/cmdstat_evalsha:calls=(\d+)/.exec(stats)?.[1] ?? 0);
  console.log(
    JSON.stringify({
      dist: path.relative(process.cwd(), dist) || dist,
      jobs,
      limit,
      workMs,
      ttlMs,
      completed: completed.length,
      totalMs,
      idealMs: Math.ceil(jobs / limit) * workMs,
      maxActive,
      limitReplies: limited,
      delays,
      waitP50Ms: pct(waits, 50),
      waitP99Ms: pct(waits, 99),
      waitMaxMs: pct(waits, 100),
      groupScripts: evals,
      bullmqScripts: evalshas,
    }),
  );
  await worker.close();
  await queue.obliterate({ force: true });
  await queue.close();
  redis.disconnect();
})();

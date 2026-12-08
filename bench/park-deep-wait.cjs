'use strict';
/**
 * A woken job that waits in a deep SHARED wait list: does its tenant keep progressing? Run:
 * `pnpm build && scripts/with-redis.sh node bench/park-deep-wait.cjs [dist] <park|delay> [claimWindowMs] [feed ms] [depth]`.
 *
 * Tenant A: 40 jobs, limit 2, 100 ms of work. Tenant B (no limit, 100 ms of work) is kept at `depth`
 * waiting jobs for `feed ms`, so every job of A that comes back to `wait` (woken by its line, or back from
 * a delay) stands behind about `depth` jobs: with one Worker of concurrency 8 that is about
 * `depth / 8 × 100 ms` in the wait list. `promoteRetryMs` 250, a `LineSweeper` every 250 ms. Reported: the
 * jobs of A completed during the feed and in all, parks or delays, the starts per job of A
 * (`attemptsStarted`), the line's wakes by outcome, and the package's scripts (counted on its client).
 */
const path = require('node:path');
const Redis = require('ioredis');
const { Queue, Worker } = require('bullmq');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');
const { countedScripts } = require('./counted-scripts.cjs');

const [distArg, modeArg = 'park', windowArg = '1000', feedArg = '15000', depthArg = '200'] = process.argv.slice(2);
const dist = path.resolve(__dirname, distArg ?? '../dist');
const { GroupConcurrency, LineSweeper } = require(path.join(dist, 'index.js'));
const { acquireOrDelay, acquireOrPark, bullmqWaker } = require(path.join(dist, 'bullmq', 'index.js'));
if (!['park', 'delay'].includes(modeArg)) {
  throw new Error(`mode must be park or delay, got ${modeArg}`);
}
const windowMs = Number(windowArg);
const feedMs = Number(feedArg);
const depth = Number(depthArg);
const JOBS_A = 40;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

(async () => {
  const url = new URL(benchRedisUrl());
  const connection = { host: url.hostname, port: Number(url.port), maxRetriesPerRequest: null };
  const redis = new Redis(connection);
  await assertThrowawayRedis(redis);
  const server = /^(?:server_name|redis_version|valkey_version):(.+)$/gm;
  const info = await redis.info('server');
  const versions = Object.fromEntries([...info.matchAll(server)].map((m) => [m[0].split(':')[0], m[1].trim()]));
  const queue = new Queue('deep-wait', { connection });
  const counted = countedScripts(new Redis(connection));
  const wakes = {};
  const waker = bullmqWaker([queue]);
  const slots = new GroupConcurrency(counted.client, {
    prefix: '{bench}:deep',
    line: {
      wake: async (ticket, context) => {
        const outcome = await waker(ticket, context);
        const key = context?.confirmed === true ? `check:${outcome}` : outcome;
        wakes[key] = (wakes[key] ?? 0) + 1;
        return outcome;
      },
      promoteRetryMs: 250,
      claimWindowMs: windowMs,
    },
  });
  const sweeper = new LineSweeper(slots, { everyMs: 250 });
  sweeper.start();
  const t0 = Date.now();
  const doneA = [];
  const startsA = [];
  let deferrals = 0;
  const slot = { limit: 2, ttlMs: 30_000 };
  const worker = new Worker(
    queue.name,
    async (job, token) => {
      if (job.data.t === 'B') {
        await sleep(100);
        return;
      }
      const holder = `${job.queueQualifiedName}:${job.id}`;
      let taken;
      try {
        taken =
          modeArg === 'park'
            ? await acquireOrPark(job, token, { slots, group: 'A', holder, slot })
            : await acquireOrDelay(job, token, () => slots.acquireDetailed('A', holder, slot));
      } catch (error) {
        deferrals += error?.name === 'DelayedError' ? 1 : 0;
        throw error;
      }
      await slots.withAcquiredSlot('A', holder, taken, slot.ttlMs, async () => sleep(100));
      doneA.push(Date.now() - t0);
      startsA.push(job.attemptsStarted);
    },
    { connection, concurrency: 8 },
  );
  await queue.addBulk(Array.from({ length: JOBS_A }, (_, i) => ({ name: 'a', data: { t: 'A', i } })));
  let feeding = true;
  let fedB = 0;
  const feeder = (async () => {
    while (feeding) {
      const waiting = await queue.getWaitingCount();
      if (waiting < depth) {
        fedB += depth - waiting;
        await queue.addBulk(
          Array.from({ length: depth - waiting }, () => ({
            name: 'b',
            data: { t: 'B' },
            opts: { removeOnComplete: true },
          })),
        );
      }
      await sleep(25);
    }
  })();
  await sleep(feedMs);
  feeding = false;
  await feeder;
  const duringFeed = doneA.length;
  const deadline = Date.now() + 120_000;
  while (doneA.length < JOBS_A && Date.now() < deadline) {
    await sleep(100);
  }
  const scripts = counted.calls();
  console.log(
    JSON.stringify({
      mode: modeArg,
      server: versions.valkey_version ? `valkey ${versions.valkey_version}` : `redis ${versions.redis_version}`,
      bullmq: require('bullmq/package.json').version,
      windowMs,
      depth,
      feedMs,
      fedB,
      aDoneDuringFeed: duringFeed,
      aDoneTotal: doneA.length,
      aLastMs: doneA.at(-1) ?? null,
      deferrals,
      startsPerJobA: startsA.length === 0 ? null : startsA.reduce((sum, n) => sum + n, 0) / startsA.length,
      maxStartsA: startsA.length === 0 ? null : Math.max(...startsA),
      wakes,
      packageScripts: scripts,
    }),
  );
  await sweeper.stop();
  await worker.close();
  await slots.wakesSettled();
  await queue.obliterate({ force: true });
  await queue.close();
  redis.disconnect();
  process.exit(0);
})().catch((error) => {
  console.error(error);
  process.exit(1);
});

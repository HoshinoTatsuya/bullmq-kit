'use strict';
/**
 * Measurement of the group cap limits. Run:
 * `pnpm build && scripts/with-redis.sh node bench/capacity.cjs [dist]`.
 * `dist` is the package build directory (`../dist` by default), so the same load runs against two
 * versions; `BENCH_RUNS` (default 5) is how many times each row is measured.
 *
 * What is measured is what matters in operation:
 *  0. baselines over the same connections: one PING, and an INCR + DECR pair (two round trips, like
 *     acquire + release), so the cost of a slot can be told apart from the cost of a round trip;
 *  1. "acquire → release" throughput by the number of concurrent callers: a new group for every pair
 *     (the key is created by the acquire and deleted by the release, so at most `callers` group keys
 *     exist at any moment) and one hot group with a limit of 10;
 *  2. the cost of an acquire by the number of group holders (ZSET: prune + ZSCORE + ZCARD + ZADD), with
 *     a finite limit above the holders, and of a refusal at a full group (the retry hint: ZRANGE);
 *  3. Redis memory per group — the key space comes from external input.
 * Every row prints the median of the runs and the range (min–max) across them.
 */
const { performance } = require('node:perf_hooks');
const path = require('node:path');
const Redis = require('ioredis');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');

const dist = path.resolve(__dirname, process.argv[2] ?? '../dist');
const { GroupConcurrency } = require(path.join(dist, 'index.js'));
const RUNS = Number(process.env.BENCH_RUNS ?? '5');
const OPERATIONS = 8_000;
const CALLERS = [1, 8, 32, 128];

const pct = (values, p) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
};
const median = (values) => pct(values, 50);
const ms = (value) => value.toFixed(2);
/** `median (min–max)` of one measure across the runs. */
const spread = (values, format) =>
  `${format(median(values))} (${format(Math.min(...values))}–${format(Math.max(...values))})`;

/**
 * `callers` concurrent loops of `step(client, caller, i)` over at most 8 connections, OPERATIONS in
 * total; the latency of one step (one pair) is measured around it. `step` returns true for a refusal.
 */
async function load(url, callers, step) {
  const clients = Array.from({ length: Math.min(callers, 8) }, () => new Redis(url));
  const perCaller = Math.ceil(OPERATIONS / callers);
  const latencies = [];
  let refused = 0;
  const started = performance.now();
  await Promise.all(
    Array.from({ length: callers }, async (_, caller) => {
      const client = clients[caller % clients.length];
      for (let i = 0; i < perCaller; i++) {
        const t0 = performance.now();
        if (await step(client, caller, i, perCaller)) {
          refused++;
        }
        latencies.push(performance.now() - t0);
      }
    }),
  );
  const seconds = (performance.now() - started) / 1000;
  await Promise.all(clients.map((client) => client.quit()));
  return {
    operations: callers * perCaller,
    perSecond: Math.round((callers * perCaller) / seconds),
    p50: pct(latencies, 50),
    p99: pct(latencies, 99),
    refused,
  };
}

const ping = async (client) => {
  await client.ping();
  return false;
};
const counterPair = async (client, caller) => {
  await client.incr(`bench:counter:${caller}`);
  await client.decr(`bench:counter:${caller}`);
  return false;
};
/** acquire + release; a refusal at the limit is one script and counts as a pair. */
const slotPair = (groups) => async (client, caller, i, perCaller) => {
  const slots = new GroupConcurrency(client, { prefix: 'bench' });
  const group = groups === 1 ? 'hot' : `g${caller * perCaller + i}`;
  const holder = `h${caller}-${i}`;
  if ((await slots.acquire(group, holder, { limit: 10, ttlMs: 30_000 })) === 'limit') {
    return true;
  }
  await slots.release(group, holder);
  return false;
};

async function rows(url, admin, label, step) {
  for (const callers of CALLERS) {
    const runs = [];
    for (let run = 0; run < RUNS; run++) {
      runs.push(await load(url, callers, step));
      await admin.flushall();
    }
    const refused = runs.map((r) => r.refused);
    console.log(
      `${label}; callers ${callers}: ${spread(
        runs.map((r) => r.perSecond),
        String,
      )}/s, p50 ${spread(
        runs.map((r) => r.p50),
        ms,
      )} ms, p99 ${spread(
        runs.map((r) => r.p99),
        ms,
      )} ms, limit refusals ${Math.max(...refused) > 0 ? spread(refused, String) : 0} of ${runs[0].operations}`,
    );
  }
}

async function main() {
  const url = benchRedisUrl();
  const admin = new Redis(url);
  await assertThrowawayRedis(admin);
  await admin.flushall();
  await admin.config('RESETSTAT');
  const server = /redis_version:(\S+)/.exec(await admin.info('server'))?.[1];
  console.log(
    `# redis ${server}, node ${process.version}, ioredis ${require('ioredis/package.json').version}, ` +
      `bullmq-kit ${require(path.join(dist, '..', 'package.json')).version} from ${path.relative(process.cwd(), dist) || dist}; ${RUNS} runs per row, ` +
      `${OPERATIONS} operations per run (rounded up to a multiple of the callers), at most 8 connections; values are median (min–max) across the runs`,
  );

  console.log('## 0. baselines over the same connections');
  await rows(url, admin, 'PING', ping);
  await rows(url, admin, 'INCR + DECR pair', counterPair);

  console.log('## 1. acquire → release, pairs per second (ttl 30 s, limit 10)');
  await rows(url, admin, 'a new group per pair', slotPair(Number.POSITIVE_INFINITY));
  await rows(url, admin, 'one group', slotPair(1));
  const stats = await admin.info('commandstats');
  const calls = (command) => Number(new RegExp(`cmdstat_${command}:calls=(\\d+)`).exec(stats)?.[1] ?? 0);
  console.log(`scripts sent in sections 0-1: EVAL ${calls('eval')}, EVALSHA ${calls('evalsha')}`);

  console.log('## 2. one call against a group of N holders');
  const slots = new GroupConcurrency(admin, { prefix: 'bench' });
  for (const holders of [0, 1_000, 100_000]) {
    const measured = { admitted: [], refused: [] };
    for (let run = 0; run < RUNS; run++) {
      await admin.flushall();
      if (holders > 0) {
        const deadline = Date.now() + 600_000;
        for (let start = 0; start < holders; start += 10_000) {
          const args = [];
          for (let i = start; i < Math.min(holders, start + 10_000); i++) {
            args.push(deadline, `pre-${i}`);
          }
          await admin.zadd('bench:g-big', ...args);
        }
      }
      await admin.slowlog('reset');
      // A limit above every holder: the ZCARD check runs and admits; then a refusal at a full group
      // (limit = holders already there), which also computes the retry hint.
      for (const [kind, limit] of [
        ['admitted', holders + 10_000],
        ['refused', holders],
      ]) {
        const latencies = [];
        for (let i = 0; i < 2_000; i++) {
          const t0 = performance.now();
          const outcome = await slots.acquire('g-big', `x-${kind}-${i}`, { limit, ttlMs: 600_000 });
          latencies.push(performance.now() - t0);
          if ((outcome === 'limit') !== (kind === 'refused')) {
            throw new Error(`holders ${holders}, limit ${limit}: unexpected outcome ${outcome}`);
          }
          if (kind === 'admitted') {
            await slots.release('g-big', `x-${kind}-${i}`);
          }
        }
        measured[kind].push({ p50: pct(latencies, 50), p99: pct(latencies, 99) });
      }
      measured.slowlog = (measured.slowlog ?? 0) + (await admin.slowlog('get', 128)).length;
    }
    console.log(
      `holders ${holders}: admitted p50 ${spread(
        measured.admitted.map((r) => r.p50),
        ms,
      )} ms, p99 ${spread(
        measured.admitted.map((r) => r.p99),
        ms,
      )} ms; refused p50 ${spread(
        measured.refused.map((r) => r.p50),
        ms,
      )} ms, p99 ${spread(
        measured.refused.map((r) => r.p99),
        ms,
      )} ms; slowlog entries ${measured.slowlog}`,
    );
  }

  console.log('## 3. memory per group (1 holder)');
  await admin.flushall();
  const before = Number(/used_memory:(\d+)/.exec(await admin.info('memory'))[1]);
  const pipeline = admin.pipeline();
  for (let i = 0; i < 100_000; i++) {
    pipeline.zadd(`bench:project-${i}`, Date.now() + 60_000, `holder-${i}`);
    pipeline.pexpire(`bench:project-${i}`, 60_000);
  }
  await pipeline.exec();
  const after = Number(/used_memory:(\d+)/.exec(await admin.info('memory'))[1]);
  console.log(`100 k groups: ${Math.round((after - before) / 1024 / 1024)} MB, ${Math.round((after - before) / 100_000)} bytes per group`);
  await admin.quit();
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});

'use strict';
/**
 * Parking (`acquireOrPark`) against the take-and-delay loop (`acquireOrDelay`) and waiting inside the
 * processor (`withSlot(..., { timeoutMs })`), on real BullMQ. Run:
 * `pnpm build && scripts/with-redis.sh node bench/park-load.cjs [dist] <delay|park|wait> [jobsA] [jobsB] [limit] [work ms] [ttl ms] [priority every]`
 * or `... node bench/park-load.cjs [dist] memory [entries]`.
 *
 * `priority every` N (park mode, 0.13 and later; default 0 — none): every N-th job of tenant A parks with a
 * priority (1, 2 or 3 in turn, `acquireOrPark`'s `priority` option), the rest with 0; 1 — every job of A.
 *
 * Tenant A's jobs are added first, tenant B's after them (B shows how a backlog of A delays another
 * tenant). One Worker, concurrency 50. What is measured is what the queue owner sees: the total time,
 * each job's wait (finishedOn − timestamp − work), how many times jobs were fetched (`attemptsStarted`),
 * the package's scripts (counted on its client) and the rest of the server's scripts and commands
 * (`INFO commandstats`, so BullMQ's), the order within A (how many jobs started after a job of A that was
 * refused later than they were, and by how many places at most), and for parking the hand-off latency
 * (the wake issued → the claim admitted, same process).
 *
 * `memory` parks `entries` line entries directly (claim + park with a ticket of 60 bytes, no BullMQ) and
 * reports `used_memory` per entry: the cost of the line itself, on top of BullMQ's delayed job.
 */
const { randomUUID } = require('node:crypto');
const { performance } = require('node:perf_hooks');
const path = require('node:path');
const Redis = require('ioredis');
const { Queue, Worker } = require('bullmq');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');
const { countedScripts } = require('./counted-scripts.cjs');

const [distArg, modeArg, ...rest] = process.argv.slice(2);
const dist = path.resolve(__dirname, distArg ?? '../dist');
const { GroupConcurrency } = require(path.join(dist, 'index.js'));
const { acquireOrDelay, acquireOrPark, bullmqWaker } = require(path.join(dist, 'bullmq', 'index.js'));
const mode = modeArg ?? 'park';
if (!['delay', 'park', 'wait', 'memory'].includes(mode)) {
  throw new Error(`mode must be delay, park, wait or memory, got ${mode}`);
}
const DEADLINE_MS = 300_000;

const pct = (values, p) => {
  if (values.length === 0) {
    return null;
  }
  const sorted = [...values].sort((a, b) => a - b);
  return Math.round(sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))]);
};

/** Redis main-thread CPU, ms (`INFO cpu`; the main thread runs every command and script). */
function mainThreadCpuMs(info) {
  const field = (name) => Number(new RegExp(`^${name}:([0-9.]+)`, 'm').exec(String(info))?.[1] ?? Number.NaN);
  const main = field('used_cpu_user_main_thread') + field('used_cpu_sys_main_thread');
  return Math.round(1000 * (Number.isNaN(main) ? field('used_cpu_user') + field('used_cpu_sys') : main));
}

function commandTotals(info) {
  let all = 0;
  let scripts = 0;
  for (const match of String(info).matchAll(/^cmdstat_([a-z_|]+):calls=(\d+)/gm)) {
    all += Number(match[2]);
    if (/^(eval|evalsha|eval_ro|evalsha_ro)$/.test(match[1])) {
      scripts += Number(match[2]);
    }
  }
  return { all, scripts };
}

/** Jobs that started after a job refused later than them, and the largest number of places overtaken. */
function order(refusalRanks) {
  let late = 0;
  let maxSeen = -1;
  let maxPlaces = 0;
  for (const rank of refusalRanks) {
    if (rank < maxSeen) {
      late += 1;
      maxPlaces = Math.max(maxPlaces, maxSeen - rank);
    }
    maxSeen = Math.max(maxSeen, rank);
  }
  return { refused: refusalRanks.length, startedAfterALaterRefusal: late, maxPlacesOvertaken: maxPlaces };
}

async function memory(redis, entries) {
  const slots = new GroupConcurrency(redis, {
    prefix: '{bench}:slots',
    line: { wake: async () => 'woken', promoteRetryMs: 60_000, claimWindowMs: 300_000 },
  });
  const slot = { limit: 1, ttlMs: 3_600_000 };
  await slots.claim('tenant-0001', 'blocker', slot);
  const before = Number(/used_memory:(\d+)/.exec(await redis.info('memory'))[1]);
  const ticket = (index) => `bull:emails-queue-of-some-length\n${String(index).padStart(28, '0')}`;
  for (let start = 0; start < entries; start += 500) {
    await Promise.all(
      Array.from({ length: Math.min(500, entries - start) }, async (_, offset) => {
        const holder = `bull:emails-queue-of-some-length:${start + offset}`;
        const refused = await slots.claim('tenant-0001', holder, slot, {
          ticket: ticket(start + offset),
          safetyDelayMs: 600_000,
        });
        await slots.park('tenant-0001', holder, { seq: refused.seq, limit: 1, safetyDelayMs: 600_000 });
      }),
    );
  }
  const after = Number(/used_memory:(\d+)/.exec(await redis.info('memory'))[1]);
  const line = await slots.line('tenant-0001');
  console.log(
    JSON.stringify({
      mode,
      entries,
      length: line.length,
      bytesPerEntry: Math.round((after - before) / entries),
      holderBytes: 'bull:emails-queue-of-some-length:NNNNN'.length,
      ticketBytes: ticket(0).length,
    }),
  );
}

(async () => {
  const url = new URL(benchRedisUrl());
  const connection = { host: url.hostname, port: Number(url.port), maxRetriesPerRequest: null };
  const redis = new Redis(connection);
  await assertThrowawayRedis(redis);
  await redis.flushall();
  if (mode === 'memory') {
    await memory(redis, Number(rest[0] ?? 100_000));
    redis.disconnect();
    return;
  }
  const [jobsAArg, jobsBArg, limitArg, workArg, ttlArg, priorityArg] = rest;
  const jobsA = Number(jobsAArg ?? 200);
  const jobsB = Number(jobsBArg ?? 0);
  const limit = Number(limitArg ?? 10);
  const workMs = Number(workArg ?? 20);
  const ttlMs = Number(ttlArg ?? 30_000);
  const priorityEvery = Number(priorityArg ?? 0);
  const priorityOf = (job) =>
    priorityEvery > 0 && job.data.t === 'A' && job.data.i % priorityEvery === 0
      ? 1 + (Math.floor(job.data.i / priorityEvery) % 3)
      : 0;
  const name = `bench-${randomUUID()}`;
  const queue = new Queue(name, { connection });
  const subscriber = new Redis(connection);
  const counted = countedScripts(redis);
  const issued = new Map();
  const handOff = [];
  const waker = bullmqWaker([queue]);
  // Only the park mode configures a line: the other modes run exactly as a 0.11 user runs them (a release
  // without a line is the plain release script).
  const slots = new GroupConcurrency(counted.client, {
    prefix: '{bench}:slots',
    subscriber,
    ...(mode === 'park'
      ? {
          line: {
            wake: async (ticket, context) => {
              // A check of a job already moved (`confirmed`) is not a hand-off: only the first wake is timed.
              if (context?.confirmed !== true) {
                issued.set(ticket.slice(ticket.indexOf('\n') + 1), performance.now());
              }
              return await waker(ticket, context);
            },
          },
        }
      : {}),
  });
  const firstRefusal = new Map();
  let refusals = 0;
  const startRanksA = [];
  const firstStart = new Map();
  const finishAt = new Map();
  let active = 0;
  let maxActive = 0;
  let benchStart = 0;
  const worker = new Worker(
    name,
    async (job, token) => {
      const tenant = job.data.t;
      const holder = `${job.queueQualifiedName}:${job.id}`;
      const slot = { limit, ttlMs };
      const noteRefusal = () => {
        if (tenant === 'A' && !firstRefusal.has(job.id)) {
          firstRefusal.set(job.id, refusals++);
        }
      };
      const work = async () => {
        if (tenant === 'A' && firstRefusal.has(job.id)) {
          startRanksA.push(firstRefusal.get(job.id));
        }
        if (!firstStart.has(tenant)) {
          firstStart.set(tenant, performance.now() - benchStart);
        }
        active += 1;
        maxActive = Math.max(maxActive, active);
        try {
          await new Promise((resolve) => setTimeout(resolve, workMs));
        } finally {
          active -= 1;
          finishAt.set(tenant, performance.now() - benchStart);
        }
      };
      if (mode === 'wait') {
        const result = await slots.withSlot(tenant, holder, slot, work, { timeoutMs: 120_000 });
        if (result.outcome === 'limit') {
          throw new Error('no slot within 120 s');
        }
        return;
      }
      if (mode === 'delay') {
        await acquireOrDelay(job, token, async () => {
          const result = await slots.acquireDetailed(tenant, holder, slot);
          if (result.outcome === 'limit') {
            noteRefusal();
          }
          return result;
        });
        try {
          await work();
        } finally {
          await slots.release(tenant, holder);
        }
        return;
      }
      const counting = {
        ...slots,
        hasLine: true,
        claim: async (...args) => {
          const result = await slots.claim(...args);
          if (result.outcome === 'limit') {
            noteRefusal();
          } else if (issued.has(job.id)) {
            handOff.push(performance.now() - issued.get(job.id));
            issued.delete(job.id);
          }
          return result;
        },
        park: (...args) => slots.park(...args),
        unpark: (...args) => slots.unpark(...args),
      };
      const priority = priorityOf(job);
      const taken = await acquireOrPark(
        job,
        token,
        { slots: counting, group: tenant, holder, slot },
        priority > 0 ? { priority } : {},
      );
      try {
        await work();
      } finally {
        if (taken === 'acquired') {
          await slots.release(tenant, holder);
        }
      }
    },
    { connection, concurrency: 50 },
  );
  await worker.waitUntilReady();
  await redis.config('RESETSTAT');
  const cpuBefore = mainThreadCpuMs(await redis.info('cpu'));
  benchStart = performance.now();
  await queue.addBulk(Array.from({ length: jobsA }, (_, i) => ({ name: 'w', data: { t: 'A', i } })));
  if (jobsB > 0) {
    await queue.addBulk(Array.from({ length: jobsB }, (_, i) => ({ name: 'w', data: { t: 'B', i } })));
  }
  const jobs = jobsA + jobsB;
  let done = 0;
  while (done < jobs && performance.now() - benchStart < DEADLINE_MS) {
    done = await queue.getCompletedCount();
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  const totalMs = Math.round(performance.now() - benchStart);
  const groupScripts = counted.calls();
  const redisCpuMs = mainThreadCpuMs(await redis.info('cpu')) - cpuBefore;
  const stats = commandTotals(await redis.info('commandstats'));
  const server = /redis_version:([^\r\n]+)/.exec(await redis.info('server'))[1];
  const serverName = /server_name:([^\r\n]+)/.exec(await redis.info('server'))?.[1] ?? 'redis';
  const completed = await queue.getJobs(['completed'], 0, -1);
  const waitsOf = (tenant) =>
    completed.filter((job) => job.data.t === tenant).map((job) => job.finishedOn - job.timestamp - workMs);
  const starts = completed.reduce((sum, job) => sum + (job.attemptsStarted ?? 1), 0);
  console.log(
    JSON.stringify({
      mode,
      server: `${serverName} ${server}`,
      bullmq: require('bullmq/package.json').version,
      jobsA,
      jobsB,
      limit,
      workMs,
      ttlMs,
      priorityEvery,
      completed: completed.length,
      totalMs,
      idealMs: Math.ceil(jobsA / limit) * workMs,
      maxActive,
      startsPerJob: +(starts / completed.length).toFixed(2),
      groupScripts,
      bullmqScripts: stats.scripts - groupScripts,
      serverCommands: stats.all,
      redisCpuMs,
      waitA: { p50: pct(waitsOf('A'), 50), max: pct(waitsOf('A'), 100) },
      waitB: jobsB > 0 ? { p50: pct(waitsOf('B'), 50), max: pct(waitsOf('B'), 100) } : null,
      firstStartB: jobsB > 0 ? Math.round(firstStart.get('B')) : null,
      finishB: jobsB > 0 ? Math.round(finishAt.get('B')) : null,
      orderA: order(startRanksA),
      handOffMs: mode === 'park' ? { n: handOff.length, p50: pct(handOff, 50), p99: pct(handOff, 99) } : null,
    }),
  );
  await worker.close();
  await slots.wakesSettled();
  await queue.obliterate({ force: true });
  await queue.close();
  subscriber.disconnect();
  redis.disconnect();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});

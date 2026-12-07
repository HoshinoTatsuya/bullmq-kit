// Defect 1, the smallest form: the release of ONE failed attempt arrives three times (the attempt's
// `finally`, the Worker's `failed` handler, a guard that frees the slot before the retry). With a limit
// of 3 an INCR/DECR counter then lets 5 jobs run; GroupConcurrency keeps 3, because a group is a set of
// holders and a repeated release frees nothing. No BullMQ here: the same calls in the same order, so the
// result is arithmetic and the same on every run; bullmq-tenant-limit.ts measures the full scenario.
// Run: sh repro/run.sh counter-vs-holders (or REDIS_URL=redis://... node counter-vs-holders.ts).
import { ACQUIRE_OUTCOME, GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { Redis } from 'ioredis';

const LIMIT = 3;

/** The usual hand-written limiter: take a slot with INCR, give it back with DECR when over the limit. */
async function counterAcquire(redis: Redis, key: string): Promise<boolean> {
  if ((await redis.incr(key)) <= LIMIT) {
    return true;
  }
  await redis.decr(key);
  return false;
}

export async function reproduce(redis: Redis): Promise<{ counter: number; groupConcurrency: number }> {
  const run = `${Date.now()}`;

  const counterKey = `repro:counter:${run}`;
  const counterRunning = new Set<string>();
  for (const job of ['a', 'b', 'c']) {
    if (await counterAcquire(redis, counterKey)) counterRunning.add(job);
  }
  counterRunning.delete('a'); // job a failed; its release is delivered three times:
  for (let delivery = 0; delivery < 3; delivery++) {
    await redis.decr(counterKey);
  }
  for (const job of ['d', 'e', 'f']) {
    if (await counterAcquire(redis, counterKey)) counterRunning.add(job);
  }

  const slots = new GroupConcurrency(redis, { prefix: `repro:holders:${run}` });
  const slot = { limit: LIMIT, ttlMs: 60_000 };
  const slotsRunning = new Set<string>();
  for (const job of ['a', 'b', 'c']) {
    if ((await slots.acquire('tenant', job, slot)) === ACQUIRE_OUTCOME.acquired) slotsRunning.add(job);
  }
  slotsRunning.delete('a'); // the same three deliveries of one release
  for (let delivery = 0; delivery < 3; delivery++) {
    await slots.release('tenant', 'a');
  }
  for (const job of ['d', 'e', 'f']) {
    if ((await slots.acquire('tenant', job, slot)) === ACQUIRE_OUTCOME.acquired) slotsRunning.add(job);
  }

  await redis.del(counterKey, `repro:holders:${run}:tenant`);
  return { counter: counterRunning.size, groupConcurrency: slotsRunning.size };
}

async function main(): Promise<number> {
  const redis = new Redis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379');
  try {
    const running = await reproduce(redis);
    console.log(`limit ${LIMIT}; the release of one job delivered 3 times`);
    console.log(`BEFORE  INCR/DECR counter:  ${running.counter} jobs running`);
    console.log(`AFTER   GroupConcurrency:   ${running.groupConcurrency} jobs running`);
    if (running.groupConcurrency !== LIMIT) {
      console.log(`FAIL: GroupConcurrency must run exactly ${LIMIT}`);
      return 1;
    }
    if (running.counter <= LIMIT) {
      console.log('note: the counter did not exceed the limit in this run');
    }
    console.log('OK');
    return 0;
  } finally {
    redis.disconnect();
  }
}

if (process.argv[1]?.endsWith('counter-vs-holders.ts') === true) {
  process.exitCode = await main();
}

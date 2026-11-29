// Reproduction: with a limit of 3, an INCR/DECR counter lets 5 jobs run when the release of ONE job
// arrives three times (its failed attempt, stalled-job recovery, a retry). GroupConcurrency keeps 3.
// Run against a throwaway Redis: copy it as counter-vs-holders.mts next to node_modules with the package
// and ioredis, then REDIS_URL=redis://127.0.0.1:6379 node counter-vs-holders.mts (Node 24 strips the types).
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

if (process.env.REDIS_URL !== undefined && process.argv[1]?.includes('counter-vs-holders') === true) {
  const redis = new Redis(process.env.REDIS_URL);
  void reproduce(redis).then((running) => {
    // Prints { counter: 5, groupConcurrency: 3 }: jobs running at once with a limit of 3.
    console.log(running);
    redis.disconnect();
  });
}

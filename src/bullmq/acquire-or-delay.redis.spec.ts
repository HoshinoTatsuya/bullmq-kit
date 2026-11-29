import { randomUUID } from 'node:crypto';

import { Queue, Worker } from 'bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import { acquireOrDelay } from './acquire-or-delay';

/**
 * On REAL BullMQ and Redis: that the job really goes to delayed (not
 * to failed), wakes up by the slot TTL and does not spend an attempt is known only to the
 * Worker itself. The address is REDIS_TEST_URL; without it the suite is skipped, and
 * jest-assert-no-skipped fails the run.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

describeRedis('acquireOrDelay on BullMQ [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };

  /**
   * The hint is the worst case (a slot TTL of 60 s), while the slot frees up earlier:
   * the holder released it after ~0.5 s. The job wakes up exponentially from
   * `minDelayMs`, not by the hint, and runs soon after the release.
   * Previously the first postponement equalled the hint — the job would have waited 60 s.
   */
  it('the slot freed up before the hint: the job wakes up exponentially from minDelayMs and runs without spending an attempt', async () => {
    const name = `q-${randomUUID()}`;
    const queue = new Queue(name, { connection: connection() });
    const slots = new GroupConcurrency(redis, { prefix: `gc-${randomUUID()}` });
    expect(await slots.acquire('g', 'other', { limit: 1, ttlMs: 60_000 })).toBe('acquired');

    const outcomes: string[] = [];
    const delays: number[] = [];
    const hints: Array<number | null> = [];
    let usedNow = 0;
    const worker = new Worker(
      name,
      async (job, token) => {
        // A job recording the delay of each postponement: the wake-up time minus the helper's "now".
        const recorded = {
          timestamp: job.timestamp,
          attemptsStarted: job.attemptsStarted,
          attemptsMade: job.attemptsMade,
          moveToDelayed: async (at: number, lockToken?: string) => {
            delays.push(at - usedNow);
            await job.moveToDelayed(at, lockToken);
          },
        };
        const outcome = await acquireOrDelay(
          recorded,
          token,
          async () => {
            const result = await slots.acquireDetailed('g', job.id as string, { limit: 1, ttlMs: 60_000 });
            outcomes.push(result.outcome);
            if (result.outcome === 'limit') {
              hints.push(result.retryAfterMs);
            }
            return result;
          },
          {
            jitterMs: 0,
            jitterFraction: 0,
            minDelayMs: 100,
            now: () => {
              usedNow = Date.now();
              return usedNow;
            },
          },
        );
        await slots.release('g', job.id as string);
        return outcome;
      },
      { connection: connection() },
    );
    try {
      const job = await queue.add('work', {});
      const id = job.id as string;
      for (let i = 0; i < 200 && delays.length < 2; i++) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      // The delays are 100 and 200 ms (exponential by the number of postponements), while the hint is the whole slot TTL.
      expect(delays.slice(0, 2)).toEqual([100, 200]);
      expect(hints[0]).toBeGreaterThan(50_000);

      await slots.release('g', 'other');
      for (let i = 0; i < 400 && (await queue.getJobState(id)) !== 'completed'; i++) {
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
      const done = await queue.getJob(id);
      expect(await done?.getState()).toBe('completed');
      expect(done?.returnvalue).toBe('acquired');
      expect(done?.attemptsMade).toBe(1);
      expect(outcomes.at(-1)).toBe('acquired');
      expect(outcomes.slice(0, -1).every((outcome) => outcome === 'limit')).toBe(true);
    } finally {
      await worker.close();
      await queue.obliterate({ force: true });
      await queue.close();
    }
  }, 20_000);
});

import { randomUUID } from 'node:crypto';

import { Queue, Worker } from 'bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import type { LineEvent } from '../group-concurrency/line-event.type';
import { acquireOrDelay } from './acquire-or-delay';
import { acquireOrPark } from './acquire-or-park';
import { bullmqWaker } from './bullmq-waker';
import type { ParkOnLimitOptions } from './park-on-limit-options.type';

/**
 * Pausing a group, the size cap of its line and priorities inside it, on REAL BullMQ (every version run):
 * a paused group's jobs park in order and start only after `resume`, which wakes the heads itself; a job
 * refused by a full line goes to `delayed` with backoff, or fails when the caller asks; the line takes the
 * job's own BullMQ priority. No sweeper runs and `promoteRetryMs` is a minute, so a hand-off within
 * seconds came from the call under test. Fixtures hold the slot outside BullMQ, so no case depends on how
 * long a job takes.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;
const QUICK_BACKOFF = { minDelayMs: 50, maxDelayMs: 100, jitterMs: 0, jitterFraction: 0 } as const;

describeRedis('acquireOrPark and acquireOrDelay: pause, size cap, priorities [needs REDIS_TEST_URL]', () => {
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
  const until = async (check: () => Promise<boolean> | boolean, polls = 400, everyMs = 25) => {
    for (let poll = 0; poll < polls; poll += 1) {
      if (await check()) {
        return;
      }
      await sleep(everyMs);
    }
    throw new Error('the condition did not hold in time');
  };

  type Slot = { limit: number; ttlMs: number; maxLineLength?: number };
  const setUp = (withLine = true) => {
    const name = `q-${randomUUID()}`;
    const queue = new Queue(name, { connection: connection() });
    const prefix = `gpf-${randomUUID()}`;
    const events: Array<[string, LineEvent]> = [];
    const slots = new GroupConcurrency(redis, {
      prefix,
      ...(withLine
        ? {
            line: {
              wake: bullmqWaker([queue]),
              promoteRetryMs: MINUTE,
              claimWindowMs: 5 * MINUTE,
              onLineEvent: (group: string, event: LineEvent) => {
                events.push([group, event]);
              },
            },
          }
        : {}),
    });
    const started: string[] = [];
    let active = 0;
    let peak = 0;
    const workers: Worker[] = [];
    const work = async (holder: string) => {
      active += 1;
      peak = Math.max(peak, active);
      started.push(holder);
      await sleep(20);
      active -= 1;
    };
    const startParking = (
      slot: Slot,
      options: (data: Record<string, unknown>) => ParkOnLimitOptions = () => ({}),
      concurrency = 5,
    ) => {
      workers.push(
        new Worker(
          name,
          async (job, token) => {
            const holder = `${job.queueQualifiedName}:${job.id}`;
            const taken = await acquireOrPark(
              job,
              token,
              { slots, group: 'g', holder, slot },
              options(job.data),
            );
            await slots.withAcquiredSlot('g', holder, taken, slot.ttlMs, async () => {
              await work(job.name);
            });
          },
          { connection: connection(), concurrency },
        ),
      );
    };
    const startDelaying = (slot: Slot) => {
      workers.push(
        new Worker(
          name,
          async (job, token) => {
            const holder = `${job.queueQualifiedName}:${job.id}`;
            await acquireOrDelay(job, token, () => slots.acquireDetailed('g', holder, slot), QUICK_BACKOFF);
            try {
              await work(job.name);
            } finally {
              await slots.release('g', holder);
            }
          },
          { connection: connection(), concurrency: 5 },
        ),
      );
    };
    const lineOrder = () => redis.zrange(`${prefix}~l:g`, 0, -1);
    const close = async () => {
      await Promise.all(workers.map((worker) => worker.close()));
      await slots.wakesSettled();
      await queue.obliterate({ force: true });
      await queue.close();
    };
    return { queue, slots, events, started, peak: () => peak, startParking, startDelaying, lineOrder, close };
  };

  it('a paused group: its jobs park in order and none starts; resume wakes the heads at once; no attempt is spent', async () => {
    const run = setUp();
    try {
      await run.slots.pause('g');
      run.startParking({ limit: 2, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 6 }, (_, index) => ({ name: `j${index}`, data: {} })));
      await until(
        async () => (await run.lineOrder()).length === 6 && (await run.queue.getDelayedCount()) === 6,
      );
      const parkedOrder = await Promise.all(
        (await run.lineOrder()).map(
          async (holder) => (await run.queue.getJob(holder.split(':').pop() as string))?.name,
        ),
      );
      await sleep(100);
      expect(run.started).toEqual([]);
      expect(run.events.filter(([, event]) => event.kind === 'wake')).toEqual([]);

      await run.slots.resume('g');
      // No sweeper and promoteRetryMs of a minute: only resume can have woken the first two.
      await until(() => run.started.length >= 2, 200);
      await until(async () => (await run.queue.getCompletedCount()) === 6);
      expect(run.peak()).toBeLessThanOrEqual(2);
      // FIFO survives the pause, up to a swap inside a set of jobs entitled at the same moment (the limit).
      for (const [index, name] of parkedOrder.entries()) {
        expect(Math.abs(run.started.indexOf(name as string) - index)).toBeLessThan(2);
      }
      const jobs = await run.queue.getJobs(['completed'], 0, -1);
      expect(jobs.map((job) => [job.attemptsMade, job.attemptsStarted])).toEqual(jobs.map(() => [1, 2]));
    } finally {
      await run.close();
    }
  }, 30_000);

  it('acquireOrDelay: a paused group moves the job to delayed without spending an attempt', async () => {
    const run = setUp(false);
    try {
      await run.slots.pause('g');
      run.startDelaying({ limit: 1, ttlMs: MINUTE });
      const job = await run.queue.add('only', {});
      await until(async () => ((await run.queue.getJob(job.id as string))?.attemptsStarted ?? 0) >= 3);
      const waiting = await run.queue.getJob(job.id as string);
      expect(waiting?.attemptsMade).toBe(0);
      expect(run.started).toEqual([]);
      await run.slots.resume('g');
      await until(async () => (await run.queue.getCompletedCount()) === 1);
      const done = await run.queue.getJob(job.id as string);
      expect(done?.attemptsMade).toBe(1);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a full line: the job goes to delayed with backoff (no attempt spent, no entry), then completes', async () => {
    const run = setUp();
    try {
      // The slot is held outside BullMQ: nothing depends on how long a job takes.
      expect((await run.slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE })).outcome).toBe('acquired');
      run.startParking({ limit: 1, ttlMs: MINUTE, maxLineLength: 1 }, () => ({ backoff: QUICK_BACKOFF }));
      await run.queue.add('first', {});
      await until(
        async () => (await run.lineOrder()).length === 1 && (await run.queue.getDelayedCount()) === 1,
      );
      const second = await run.queue.add('second', {});
      await until(async () => ((await run.queue.getJob(second.id as string))?.attemptsStarted ?? 0) >= 2);
      expect(await run.lineOrder()).toHaveLength(1);
      expect((await run.queue.getJob(second.id as string))?.attemptsMade).toBe(0);
      expect(run.events).toContainEqual(['g', { kind: 'full', length: 1, maxLineLength: 1 }]);
      expect(run.started).toEqual([]);
      await run.slots.release('g', 'X');
      await until(async () => (await run.queue.getCompletedCount()) === 2);
      const jobs = await run.queue.getJobs(['completed'], 0, -1);
      expect(jobs.every((job) => job.attemptsMade === 1)).toBe(true);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a full line with failWhenFull: the job fails for good with the reason', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
      run.startParking({ limit: 1, ttlMs: MINUTE, maxLineLength: 1 }, () => ({ failWhenFull: true }));
      await run.queue.add('first', {});
      await until(async () => (await run.lineOrder()).length === 1);
      const second = await run.queue.add('second', {}, { attempts: 5 });
      await until(async () => (await run.queue.getJob(second.id as string))?.finishedOn !== undefined);
      const failed = await run.queue.getJob(second.id as string);
      expect(await failed?.getState()).toBe('failed');
      expect(failed?.attemptsMade).toBe(1);
      expect(failed?.failedReason).toMatch(/maxLineLength/);
      expect(await run.lineOrder()).toHaveLength(1);
    } finally {
      await run.close();
    }
  }, 30_000);

  it("the line takes the job's own BullMQ priority: a job parked later with a higher priority runs first", async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
      run.startParking({ limit: 1, ttlMs: MINUTE });
      for (const [index, priority] of [5, 1, 3].entries()) {
        await run.queue.add(`p${priority}`, {}, { priority });
        await until(async () => (await run.lineOrder()).length === index + 1);
      }
      await run.slots.release('g', 'X');
      await until(async () => (await run.queue.getCompletedCount()) === 3);
      expect(run.started).toEqual(['p1', 'p3', 'p5']);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('the priority option overrides the job’s own', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
      run.startParking({ limit: 1, ttlMs: MINUTE }, (data) => ({ priority: data.rank as number }));
      for (const [index, rank] of [4, 2, 0, 3].entries()) {
        await run.queue.add(`r${rank}`, { rank });
        await until(async () => (await run.lineOrder()).length === index + 1);
      }
      await run.slots.release('g', 'X');
      await until(async () => (await run.queue.getCompletedCount()) === 4);
      expect(run.started).toEqual(['r0', 'r2', 'r3', 'r4']);
    } finally {
      await run.close();
    }
  }, 30_000);
});

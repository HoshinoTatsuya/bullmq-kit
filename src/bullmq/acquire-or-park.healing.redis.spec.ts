import { randomUUID } from 'node:crypto';

import { type Job as BullJob, Queue, Worker } from 'bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import type { LineEvent } from '../group-concurrency/line-event.type';
import { LineSweeper } from '../group-concurrency/line-sweeper';
import { WAKE_OUTCOME } from '../group-concurrency/wake-outcome.constant';
import { acquireOrPark } from './acquire-or-park';
import { bullmqWaker } from './bullmq-waker';
import type { ParkableJob } from './parkable-job.type';

/**
 * Parking on REAL BullMQ and Redis under the conditions an attack on the first version found: a woken
 * job that waits in a deep shared wait list longer than the claim window, jobs that come back under
 * another holder, jobs that take two groups in opposite order, a move to delayed that fails, and a woken
 * job whose run fails before it claims (its retry backoff must hold). Runs in every version run.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('acquireOrPark on BullMQ: healing [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  const closers: Array<() => Promise<unknown>> = [];

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterEach(async () => {
    for (const close of closers.splice(0).reverse()) {
      await close();
    }
  });
  afterAll(async () => {
    await redis.quit();
  });

  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };
  /** Polls every 25 ms, `ms / 25` times (a poll count, not the wall clock). */
  const until = async (check: () => Promise<boolean> | boolean, ms: number) => {
    for (let poll = 0; poll < ms / 25; poll += 1) {
      if (await check()) {
        return true;
      }
      await sleep(25);
    }
    return false;
  };
  const queueOf = () => {
    const queue = new Queue(`qh-${randomUUID()}`, { connection: connection() });
    closers.push(async () => {
      await queue.obliterate({ force: true });
      await queue.close();
    });
    return queue;
  };
  const slotsOf = (queue: Queue, line: { promoteRetryMs?: number; claimWindowMs?: number } = {}) => {
    const events: Array<[string, LineEvent]> = [];
    const slots = new GroupConcurrency(redis, {
      prefix: `gph-${randomUUID()}`,
      line: {
        wake: bullmqWaker([queue]),
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
        onLineEvent: (group, event) => {
          events.push([group, event]);
        },
        ...line,
      },
    });
    closers.push(() => slots.wakesSettled());
    return { slots, events };
  };
  const workerOf = (
    queue: Queue,
    processor: (job: BullJob, token?: string) => Promise<unknown>,
    concurrency: number,
  ) => {
    const worker = new Worker(queue.name, processor, { connection: connection(), concurrency });
    closers.push(() => worker.close());
    return worker;
  };
  const sweeperOf = (slots: GroupConcurrency, everyMs: number) => {
    const sweeper = new LineSweeper(slots, { everyMs });
    sweeper.start();
    closers.push(() => sweeper.stop());
    return sweeper;
  };

  it('F1: a woken job that waits in a deep shared wait list longer than claimWindowMs still takes its slot; the tenant keeps progressing', async () => {
    const queue = queueOf();
    const { slots } = slotsOf(queue, { promoteRetryMs: 100, claimWindowMs: 300 });
    sweeperOf(slots, 50);
    const slot = { limit: 1, ttlMs: MINUTE };
    const doneA: string[] = [];
    let parks = 0;
    workerOf(
      queue,
      async (job, token) => {
        if (job.data.t === 'B') {
          await sleep(150);
          return;
        }
        const holder = `${job.queueQualifiedName}:${job.id}`;
        let taken: Awaited<ReturnType<typeof acquireOrPark>>;
        try {
          taken = await acquireOrPark(job, token, { slots, group: 'A', holder, slot });
        } catch (error) {
          parks += (error as Error).name === 'DelayedError' ? 1 : 0;
          throw error;
        }
        await slots.withAcquiredSlot('A', holder, taken, slot.ttlMs, async () => sleep(20));
        doneA.push(String(job.id));
      },
      2,
    );
    await queue.addBulk(Array.from({ length: 8 }, (_, index) => ({ name: 'a', data: { t: 'A', index } })));
    // Tenant B keeps about 8 jobs ahead of every woken job of A: a woken job waits ~600 ms, twice the window.
    let feeding = true;
    const feeder = (async () => {
      while (feeding) {
        const waiting = await queue.getWaitingCount();
        if (waiting < 8) {
          await queue.addBulk(
            Array.from({ length: 8 - waiting }, () => ({
              name: 'b',
              data: { t: 'B' },
              opts: { removeOnComplete: true },
            })),
          );
        }
        await sleep(20);
      }
    })();
    await sleep(5_000);
    feeding = false;
    await feeder;
    // Without the renewal the woken entry expired in the wait list, the job came back as a newcomer and
    // parked again at the tail, while the next woken entry kept the slot from everyone: about 1 of 8.
    expect(doneA.length).toBeGreaterThanOrEqual(4);
    // Seven jobs park once when they are first fetched; the loop re-parked each about twice more.
    expect(parks).toBeLessThanOrEqual(10);
  }, 30_000);

  it('F2: parked jobs that come back under another holder format take their slots in turn, not after claimWindowMs', async () => {
    const queue = queueOf();
    const { slots } = slotsOf(queue, { promoteRetryMs: 300, claimWindowMs: 20_000 });
    sweeperOf(slots, 200);
    const slot = { limit: 2, ttlMs: 30_000 };
    await slots.claim('g', 'blk1', slot);
    await slots.claim('g', 'blk2', slot);
    const done: string[] = [];
    const make = (format: (job: BullJob) => string) =>
      workerOf(
        queue,
        async (job, token) => {
          const holder = format(job);
          const taken = await acquireOrPark(job, token, { slots, group: 'g', holder, slot });
          await slots.withAcquiredSlot('g', holder, taken, slot.ttlMs, async () => sleep(50));
          done.push(String(job.id));
        },
        8,
      );
    const before = make((job) => `${job.queueName}:${job.id}`);
    await queue.addBulk(Array.from({ length: 6 }, (_, index) => ({ name: 'j', data: { index } })));
    expect(await until(async () => (await slots.line('g')).length === 6, 10_000)).toBe(true);
    await before.close();
    // A deploy changed the holder format.
    make((job) => `${job.queueQualifiedName}:${job.id}`);
    await slots.release('g', 'blk1');
    await slots.release('g', 'blk2');
    // Old entries kept to the window would take ceil(6 / 2) × 20 s; in turn it is a fraction of a second.
    expect(await until(() => done.length === 6, 5_000)).toBe(true);
  }, 30_000);

  it('W5: two jobs taking two groups in opposite order do not block each other: a refused second group gives the first back and backs off', async () => {
    const queue = queueOf();
    const { slots } = slotsOf(queue);
    const slot = { limit: 1, ttlMs: 20_000 };
    const done: string[] = [];
    workerOf(
      queue,
      async (job, token) => {
        const [first, second] = job.data.order as [string, string];
        const holder = `${job.queueQualifiedName}:${job.id}`;
        const one = await acquireOrPark(job, token, { slots, group: first, holder, slot });
        // Both jobs hold their first group before either asks for its second.
        await sleep(300);
        const two = await acquireOrPark(job, token, { slots, group: second, holder, slot });
        await slots.withAcquiredSlot(first, holder, one, slot.ttlMs, async () =>
          slots.withAcquiredSlot(second, holder, two, slot.ttlMs, async () => sleep(50)),
        );
        done.push(job.data.name as string);
      },
      2,
    );
    await queue.addBulk([
      { name: 'w', data: { name: 'J1', order: ['A', 'B'] } },
      { name: 'w', data: { name: 'J2', order: ['B', 'A'] } },
    ]);
    // Holding A while parked in B (and B while parked in A) would block both until the 20 s TTL; giving
    // the first group back and parking in the second made both retake their first group at every hand-off.
    expect(await until(() => done.length === 2, 10_000)).toBe(true);
    expect(await slots.count('A')).toBe(0);
    expect(await slots.count('B')).toBe(0);
  }, 30_000);

  it('W7: a move to delayed that fails takes the entry out of the line; a lost lock leaves it to the run that owns the job', async () => {
    const queue = queueOf();
    const { slots } = slotsOf(queue);
    await slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
    const job = (id: string, error: Error): ParkableJob => ({
      id,
      queueQualifiedName: queue.qualifiedName,
      timestamp: Date.now(),
      moveToDelayed: async () => {
        throw error;
      },
      changeDelay: async () => undefined,
    });
    const request = { slots, group: 'g', slot: { limit: 1, ttlMs: MINUTE } };
    await expect(
      acquireOrPark(job('1', new Error('Connection is closed.')), 'token', { ...request, holder: 'h1' }),
    ).rejects.toThrow('Connection is closed.');
    expect((await slots.line('g')).length).toBe(0);
    const lost = Object.assign(new Error('Missing lock for job 2. moveToDelayed'), { code: -2 });
    await expect(acquireOrPark(job('2', lost), 'token', { ...request, holder: 'h2' })).rejects.toThrow(
      'Missing lock',
    );
    expect((await slots.line('g')).length).toBe(1);
  });

  it('W7: a woken job whose run fails before it claims keeps its retry backoff: the line does not promote the retry early', async () => {
    const queue = queueOf();
    const { slots, events } = slotsOf(queue, { promoteRetryMs: 50, claimWindowMs: 5_000 });
    sweeperOf(slots, 30);
    await slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
    const starts: number[] = [];
    workerOf(
      queue,
      async (job, token) => {
        starts.push(job.attemptsMade);
        if (job.attemptsStarted === 2 && job.attemptsMade === 0) {
          // Woken by the line, the run fails before it reaches acquireOrPark.
          throw new Error('failed before the claim');
        }
        const holder = `${job.queueQualifiedName}:${job.id}`;
        const taken = await acquireOrPark(job, token, {
          slots,
          group: 'g',
          holder,
          slot: { limit: 1, ttlMs: MINUTE },
        });
        await slots.withAcquiredSlot('g', holder, taken, MINUTE, async () => undefined);
      },
      1,
    );
    const job = await queue.add('w', {}, { attempts: 2, backoff: { type: 'fixed', delay: 1_500 } });
    expect(await until(async () => (await slots.line('g')).length === 1, 5_000)).toBe(true);
    await slots.release('g', 'X');
    // The woken run fails: the job goes to its 1.5 s backoff.
    expect(await until(() => starts.length === 2, 5_000)).toBe(true);
    expect(await until(async () => (await queue.getJobState(job.id as string)) === 'delayed', 2_000)).toBe(
      true,
    );
    // The sweeper checks the entry every 30 ms meanwhile; for a second the job must stay delayed.
    const states: string[] = [];
    for (let poll = 0; poll < 20; poll += 1) {
      states.push(await queue.getJobState(job.id as string));
      await sleep(50);
    }
    expect(states.every((state) => state === 'delayed')).toBe(true);
    expect(events).toContainEqual(['g', { kind: 'wake', outcome: WAKE_OUTCOME.away }]);
    // The retry comes back by its backoff, keeps its place and takes the slot.
    expect(await until(async () => (await queue.getCompletedCount()) === 1, 8_000)).toBe(true);
    expect(starts).toEqual([0, 0, 1]);
  }, 30_000);
});

import { randomUUID } from 'node:crypto';

import { type Job as BullJob, DelayedError, Job, Queue, Worker } from 'bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import type { GroupConcurrencyRedis } from '../group-concurrency/group-concurrency-redis.type';
import type { LineEvent } from '../group-concurrency/line-event.type';
import type { LineOptions } from '../group-concurrency/line-options.type';
import { LINE_SCRIPTS } from '../group-concurrency/line-scripts.constant';
import { LineSweeper } from '../group-concurrency/line-sweeper';
import { WAKE_OUTCOME } from '../group-concurrency/wake-outcome.constant';
import { LuaScript } from '../lua-script';
import { acquireOrPark } from './acquire-or-park';
import { bullmqWaker } from './bullmq-waker';
import type { ParkOnLimitOptions } from './park-on-limit-options.type';

/**
 * Parking on REAL BullMQ and Redis: that a parked job really leaves the worker, is woken by a release in
 * the order of the line, never runs past the limit, and that a removed, drained, promoted-by-someone-else
 * or paused job does not stall the line — only the Worker itself knows. Runs in every version run
 * (BullMQ 5.72, 5.81, 6.0, 6.7). Without REDIS_TEST_URL the suite is skipped, and jest-assert-no-skipped
 * fails the run. Assertions use the order of events and Redis state, not the test's clock: a hand-off
 * that happens with `promoteRetryMs` of a minute and no sweeper was made by the release.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('acquireOrPark on BullMQ [needs REDIS_TEST_URL]', () => {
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

  /** One queue, a GroupConcurrency with a line woken through it, and workers that record what ran. */
  const setUp = (line: Partial<LineOptions> = {}, client: GroupConcurrencyRedis = redis) => {
    const name = `q-${randomUUID()}`;
    const queue = new Queue(name, { connection: connection() });
    const prefix = `gp-${randomUUID()}`;
    const events: Array<[string, LineEvent]> = [];
    const slots = new GroupConcurrency(client, {
      prefix,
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
    const started: string[] = [];
    let active = 0;
    let peak = 0;
    const workers: Worker[] = [];
    const startWorkers = (
      count: number,
      concurrency: number,
      slot: { limit: number; ttlMs: number },
      options: ParkOnLimitOptions = {},
      workMs = 20,
    ) => {
      for (let index = 0; index < count; index += 1) {
        workers.push(
          new Worker(
            name,
            async (job, token) => {
              const holder = `${job.queueQualifiedName}:${job.id}`;
              const taken = await acquireOrPark(job, token, { slots, group: 'g', holder, slot }, options);
              await slots.withAcquiredSlot('g', holder, taken, slot.ttlMs, async () => {
                active += 1;
                peak = Math.max(peak, active);
                started.push(holder);
                await sleep(workMs);
                active -= 1;
              });
            },
            { connection: connection(), concurrency },
          ),
        );
      }
    };
    const holderOf = (id: string | undefined) => `${queue.qualifiedName}:${id}`;
    const lineOrder = () => redis.zrange(`${prefix}~l:g`, 0, -1);
    const close = async () => {
      await Promise.all(workers.map((worker) => worker.close()));
      await queue.obliterate({ force: true });
      await queue.close();
    };
    return {
      prefix,
      queue,
      slots,
      events,
      started,
      peak: () => peak,
      startWorkers,
      holderOf,
      lineOrder,
      close,
    };
  };

  it('25 jobs, limit 3, three Workers: never more than 3 at once, all complete, each fetched at most twice', async () => {
    const run = setUp();
    try {
      run.startWorkers(3, 5, { limit: 3, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 25 }, (_, index) => ({ name: 'w', data: { index } })));
      await until(async () => (await run.queue.getCompletedCount()) === 25);
      expect(run.peak()).toBe(3);
      const jobs = await run.queue.getJobs(['completed'], 0, -1);
      expect(Math.max(...jobs.map((job) => job.attemptsStarted))).toBeLessThanOrEqual(2);
      expect(jobs.every((job) => job.attemptsMade === 1)).toBe(true);
      expect(jobs.some((job) => job.attemptsStarted === 2)).toBe(true);
      expect(await run.lineOrder()).toEqual([]);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('FIFO: parked jobs start in exactly the order of the line', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 10, { limit: 1, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 30 }, (_, index) => ({ name: 'w', data: { index } })));
      await until(async () => (await run.lineOrder()).length === 30);
      const order = await run.lineOrder();
      await run.slots.release('g', 'blocker');
      await until(async () => (await run.queue.getCompletedCount()) === 30);
      expect(run.started).toEqual(order);
      expect(run.peak()).toBe(1);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a removed head is found gone by the release that wakes it, and the slot goes to the next job', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 5, { limit: 1, ttlMs: MINUTE });
      const jobs = await run.queue.addBulk(
        Array.from({ length: 3 }, (_, index) => ({ name: 'w', data: { index } })),
      );
      await until(async () => (await run.lineOrder()).length === 3);
      const [head] = await run.lineOrder();
      const removed = jobs.find((job) => run.holderOf(job.id) === head) as BullJob;
      await removed.remove();
      // promoteRetryMs is a minute and nothing sweeps: only the release's own hand-off can move the line.
      await run.slots.release('g', 'blocker');
      await until(async () => (await run.queue.getCompletedCount()) === 2);
      expect(run.started).not.toContain(head);
      expect(run.events).toContainEqual(['g', { kind: 'wake', outcome: 'gone' }]);
      expect(await run.lineOrder()).toEqual([]);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a drained queue: every entry is found gone and the line empties', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 5, { limit: 1, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 4 }, (_, index) => ({ name: 'w', data: { index } })));
      await until(async () => (await run.lineOrder()).length === 4);
      await run.queue.drain(true);
      await run.slots.release('g', 'blocker');
      await run.slots.wakesSettled();
      expect(await run.lineOrder()).toEqual([]);
      expect(run.started).toEqual([]);
      // The head's wake finds its job gone; the entries behind it are found gone by the look-ahead checks
      // of the same hand-off (no promote, no `wake` event), so fewer than four wakes are needed.
      const wakes = run.events.filter(([, event]) => event.kind === 'wake');
      expect(wakes.length).toBeGreaterThanOrEqual(1);
      expect(wakes.length).toBeLessThanOrEqual(4);
      expect(wakes.every(([, event]) => event.kind === 'wake' && event.outcome === 'gone')).toBe(true);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('jobs promoted by someone else come back, re-park with their places, and start in line order', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 10, { limit: 1, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 10 }, (_, index) => ({ name: 'w', data: { index } })));
      await until(async () => (await run.lineOrder()).length === 10);
      const order = await run.lineOrder();
      // Only the three oldest are promoted (a dashboard, a script): if a re-entry lost its place, they would
      // come back behind the other seven.
      const promoted = order.slice(0, 3).map((holder) => holder.slice(run.queue.qualifiedName.length + 1));
      for (const id of promoted) {
        await (await run.queue.getJob(id))?.promote();
      }
      await until(async () => {
        const jobs = await Promise.all(promoted.map((id) => run.queue.getJob(id)));
        return jobs.every((job) => job?.attemptsStarted === 2);
      });
      await until(async () => (await run.queue.getDelayedCount()) === 10);
      expect(await run.lineOrder()).toEqual(order);
      await run.queue.promoteJobs();
      await until(async () => {
        const delayed = await run.queue.getJobs(['delayed'], 0, -1);
        return delayed.length === 10 && delayed.every((job) => job.attemptsStarted >= 2);
      });
      expect(await run.lineOrder()).toEqual(order);
      await run.slots.release('g', 'blocker');
      await until(async () => (await run.queue.getCompletedCount()) === 10);
      expect(run.started).toEqual(order);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a paused queue: the woken head loses its place after claimWindowMs, the next entry is woken, all complete after resume', async () => {
    const run = setUp({ promoteRetryMs: 100, claimWindowMs: 400 });
    const sweeper = new LineSweeper(run.slots, { everyMs: 50 });
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 5, { limit: 1, ttlMs: MINUTE });
      await run.queue.addBulk(Array.from({ length: 3 }, (_, index) => ({ name: 'w', data: { index } })));
      await until(async () => (await run.lineOrder()).length === 3);
      const [head, second] = await run.lineOrder();
      await run.queue.pause();
      await run.slots.release('g', 'blocker');
      sweeper.start();
      // The head was woken into the paused queue; nobody fetches it, and a check that finds it waiting in a
      // paused queue does not renew it, so after the claim window it loses its place and the sweeper wakes
      // the next entry.
      await until(async () => !(await run.lineOrder()).includes(head as string));
      await until(async () => (await redis.hexists(`${run.prefix}~lm:g`, `w:${second}`)) === 1);
      expect(run.events).toContainEqual(['g', { kind: 'expired', count: 1 }]);
      expect((await run.lineOrder())[0]).toBe(second);
      await run.queue.resume();
      await until(async () => (await run.queue.getCompletedCount()) === 3);
      expect(run.peak()).toBe(1);
    } finally {
      await sweeper.stop();
      await run.close();
    }
  }, 30_000);

  it('a lost entry (a failover, an entry deleted by hand) is healed by the safety delay: the job wakes by itself', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      run.startWorkers(1, 5, { limit: 1, ttlMs: MINUTE }, { safetyDelayMs: 700 });
      const job = await run.queue.add('w', {});
      await until(async () => (await run.lineOrder()).length === 1);
      await until(async () => (await run.queue.getJobState(job.id as string)) === 'delayed');
      // The line forgets the job; the release then has nobody to wake.
      await redis.del(`${run.prefix}~l:g`, `${run.prefix}~ld:g`, `${run.prefix}~lm:g`);
      await run.slots.release('g', 'blocker');
      expect(await run.queue.getJobState(job.id as string)).toBe('delayed');
      await until(async () => (await run.queue.getJobState(job.id as string)) === 'completed');
      expect((await run.queue.getJob(job.id as string))?.attemptsStarted).toBe(2);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('maxTotalWaitMs caps the safety delay, and the job fails with a reason when it comes back past the cap', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      const delays: number[] = [];
      const worker = new Worker(
        run.queue.name,
        async (job, token) => {
          let usedNow = 0;
          const recorded = Object.assign(Object.create(job) as BullJob, {
            moveToDelayed: async (at: number, lockToken?: string) => {
              delays.push(at - usedNow);
              await job.moveToDelayed(at, lockToken);
            },
          });
          await acquireOrPark(
            recorded,
            token,
            {
              slots: run.slots,
              group: 'g',
              holder: `${job.queueQualifiedName}:${job.id}`,
              slot: { limit: 1, ttlMs: MINUTE },
            },
            {
              maxTotalWaitMs: 800,
              now: () => {
                usedNow = Date.now();
                return usedNow;
              },
            },
          );
        },
        { connection: connection() },
      );
      try {
        const job = await run.queue.add('w', {});
        await until(async () => (await run.queue.getJobState(job.id as string)) === 'failed');
        // The first park: the safety delay (10 minutes) was capped to what is left of the 800 ms.
        expect(delays[0]).toBeGreaterThan(0);
        expect(delays[0]).toBeLessThanOrEqual(800);
        const failed = await run.queue.getJob(job.id as string);
        expect(failed?.failedReason).toContain('maxTotalWaitMs');
        expect(failed?.attemptsStarted).toBeGreaterThanOrEqual(2);
        expect(await run.lineOrder()).toEqual([]);
      } finally {
        await worker.close();
      }
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a job past maxTotalWaitMs makes one last claim without entering the line: no entry, no `parked`, no move', async () => {
    const run = setUp();
    try {
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      const lineAfterClaims: string[][] = [];
      const claim = run.slots.claim.bind(run.slots);
      // Record the line right after every claim acquireOrPark makes (before it could unpark anything).
      const watched = Object.assign(Object.create(run.slots) as GroupConcurrency, {
        claim: async (...args: Parameters<GroupConcurrency['claim']>) => {
          const result = await claim(...args);
          lineAfterClaims.push(await run.lineOrder());
          return result;
        },
      });
      let moved = 0;
      const job = {
        id: '1',
        queueQualifiedName: run.queue.qualifiedName,
        timestamp: Date.now() - 10_000,
        moveToDelayed: async () => {
          moved += 1;
        },
        changeDelay: async () => undefined,
      };
      const request = { slots: watched, group: 'g', holder: 'h-1', slot: { limit: 1, ttlMs: MINUTE } };
      await expect(acquireOrPark(job, 't', request, { maxTotalWaitMs: 1_000 })).rejects.toThrow(
        'maxTotalWaitMs',
      );
      expect(lineAfterClaims).toEqual([[]]);
      expect(run.events.filter(([, event]) => event.kind === 'parked')).toEqual([]);
      expect(moved).toBe(0);
      // Admitted on that last attempt, the job runs instead of failing.
      await run.slots.release('g', 'blocker');
      await expect(acquireOrPark(job, 't', request, { maxTotalWaitMs: 1_000 })).resolves.toBe('acquired');
      expect(await run.lineOrder()).toEqual([]);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('refused in a second group of the run: the claim does not enter that line, the first slot is given back, the job backs off', async () => {
    const run = setUp();
    try {
      await run.slots.claim('B', 'blocker', { limit: 1, ttlMs: MINUTE });
      const delays: number[] = [];
      const job = {
        id: '2',
        queueQualifiedName: run.queue.qualifiedName,
        moveToDelayed: async (at: number) => {
          delays.push(at);
        },
        changeDelay: async () => undefined,
      };
      const slot = { limit: 1, ttlMs: MINUTE };
      await expect(
        acquireOrPark(job, 't', { slots: run.slots, group: 'A', holder: 'h-2', slot }),
      ).resolves.toBe('acquired');
      await expect(
        acquireOrPark(job, 't', { slots: run.slots, group: 'B', holder: 'h-2', slot }),
      ).rejects.toThrow(DelayedError);
      expect(await redis.zrange(`${run.prefix}~l:B`, 0, -1)).toEqual([]);
      expect(run.events.filter(([group, event]) => group === 'B' && event.kind === 'parked')).toEqual([]);
      expect(await run.slots.count('A')).toBe(0);
      expect(delays).toHaveLength(1);
    } finally {
      await run.close();
    }
  }, 30_000);

  it('a park script that fails after moveToDelayed: reported, the job comes back by the backoff delay and completes', async () => {
    let failParks = 1;
    const parkSha = LuaScript.sha(LINE_SCRIPTS.park);
    const flaky = {
      eval: (script: string, numKeys: number, ...args: (string | number)[]) =>
        redis.eval(script, numKeys, ...args),
      evalsha: async (sha: string, numKeys: number, ...args: (string | number)[]) => {
        if (sha === parkSha && failParks > 0) {
          failParks -= 1;
          throw new Error('the group shard is unavailable');
        }
        return await redis.evalsha(sha, numKeys, ...args);
      },
    };
    const run = setUp({}, flaky);
    try {
      run.startWorkers(
        1,
        5,
        { limit: 1, ttlMs: MINUTE },
        { backoff: { minDelayMs: 50, jitterMs: 0, jitterFraction: 0 } },
      );
      await run.slots.claim('g', 'blocker', { limit: 1, ttlMs: MINUTE });
      const job = await run.queue.add('w', {});
      await until(() => run.events.some(([, event]) => event.kind === 'park-failed'));
      // Back after ~50 ms instead of the 10-minute safety delay: refused again, it keeps the entry the
      // first refusal entered.
      await until(async () => (await run.queue.getJob(job.id as string))?.attemptsStarted === 2);
      expect(await run.lineOrder()).toEqual([run.holderOf(job.id)]);
      await run.slots.release('g', 'blocker');
      await until(async () => (await run.queue.getJobState(job.id as string)) === 'completed');
    } finally {
      await run.close();
    }
  }, 30_000);

  it('an empty token or a GroupConcurrency without a line is refused before any Redis call', async () => {
    let calls = 0;
    const counting = {
      eval: async () => {
        calls += 1;
        return [1, -1, -1, 0, []];
      },
    };
    const lined = new GroupConcurrency(counting, {
      prefix: 'p',
      line: { wake: async () => WAKE_OUTCOME.woken },
    });
    const plain = new GroupConcurrency(counting, { prefix: 'p' });
    const job = {
      id: '1',
      queueQualifiedName: 'bull:q',
      moveToDelayed: async () => undefined,
      changeDelay: async () => undefined,
    };
    const request = { slots: lined, group: 'g', holder: 'h', slot: { limit: 1, ttlMs: 1_000 } };
    await expect(acquireOrPark(job, '', request)).rejects.toThrow('token is empty');
    await expect(acquireOrPark(job, undefined, request)).rejects.toThrow('token is empty');
    await expect(acquireOrPark(job, 't', { ...request, slots: plain })).rejects.toThrow('no `line` option');
    await expect(acquireOrPark({ ...job, id: undefined }, 't', request)).rejects.toThrow('no id');
    await expect(acquireOrPark(job, 't', request, { safetyDelayMs: 0 })).rejects.toThrow('safetyDelayMs');
    await expect(acquireOrPark(job, 't', request, { maxTotalWaitMs: -1 })).rejects.toThrow('maxTotalWaitMs');
    await expect(acquireOrPark(job, 't', request, { backoff: { minDelayMs: -1 } })).rejects.toThrow(
      'minDelayMs',
    );
    expect(calls).toBe(0);
  });

  it('withSlot after acquireOrPark answers held and does not release: work in the slot with withAcquiredSlot', async () => {
    const run = setUp();
    try {
      const outcomes: string[] = [];
      const counts: number[] = [];
      const worker = new Worker(
        run.queue.name,
        async (job, token) => {
          const holder = `${job.queueQualifiedName}:${job.id}`;
          const slot = { limit: 1, ttlMs: MINUTE };
          outcomes.push(await acquireOrPark(job, token, { slots: run.slots, group: 'g', holder, slot }));
          const result = await run.slots.withSlot('g', holder, slot, async () => 'work');
          outcomes.push(result.outcome);
          counts.push(await run.slots.count('g'));
          await run.slots.release('g', holder);
          counts.push(await run.slots.count('g'));
        },
        { connection: connection() },
      );
      try {
        const job = await run.queue.add('w', {});
        await until(async () => (await run.queue.getJobState(job.id as string)) === 'completed');
        expect(outcomes).toEqual(['acquired', 'held']);
        expect(counts).toEqual([1, 0]);
      } finally {
        await worker.close();
      }
    } finally {
      await run.close();
    }
  }, 30_000);

  it('bullmqWaker: woken, in transit, gone, unwoken, away — read from BullMQ state, not from error messages', async () => {
    const run = setUp();
    try {
      const wake = bullmqWaker([run.queue]);
      const ticket = (id: string) => `${run.queue.qualifiedName}\n${id}`;
      const delayed = await run.queue.add('w', {}, { delay: MINUTE });
      expect(await wake(ticket(delayed.id as string))).toBe(WAKE_OUTCOME.woken);
      expect(await run.queue.getJobState(delayed.id as string)).toBe('waiting');
      // A second wake of the same job (a duplicate promote): in transit, the entry stays.
      expect(await wake(ticket(delayed.id as string))).toBe(WAKE_OUTCOME.inTransit);
      expect(await wake(ticket('no-such-job'))).toBe(WAKE_OUTCOME.gone);
      expect(await wake(`bull:another-queue\n${delayed.id}`)).toBe(WAKE_OUTCOME.unwoken);
      expect(await wake('not a ticket')).toBe(WAKE_OUTCOME.gone);
      expect(() => bullmqWaker([run.queue, run.queue])).toThrow('listed twice');
      // A CHECK (an earlier wake already moved the job) never promotes: a job delayed again by something
      // other than its line (a retry backoff) is `away` and stays delayed.
      const backoff = await run.queue.add('w', {}, { delay: MINUTE });
      expect(await wake(ticket(backoff.id as string), { confirmed: true })).toBe(WAKE_OUTCOME.away);
      expect(await run.queue.getJobState(backoff.id as string)).toBe('delayed');
      expect(await wake(ticket(delayed.id as string), { confirmed: true })).toBe(WAKE_OUTCOME.inTransit);
      expect(await wake(ticket('no-such-job'), { confirmed: true })).toBe(WAKE_OUTCOME.gone);
      // A job waiting in a PAUSED queue is not on its way: `away`, its entry is not renewed.
      await run.queue.pause();
      expect(await wake(ticket(delayed.id as string), { confirmed: true })).toBe(WAKE_OUTCOME.away);
      await run.queue.resume();
      expect(await wake(ticket(delayed.id as string), { confirmed: true })).toBe(WAKE_OUTCOME.inTransit);
    } finally {
      await run.close();
    }
  });

  /**
   * The waker builds a Job handle instead of loading the job: that the constructor sends nothing and the
   * promote is ONE script is a property of the BullMQ version, so it is pinned on every version run.
   */
  it('a Job handle sends no command when constructed, and its promote is exactly one script', async () => {
    const client = new Redis(url as string, { maxRetriesPerRequest: null });
    const sent: string[] = [];
    const original = client.sendCommand.bind(client);
    client.sendCommand = ((command: { name: string }, ...rest: unknown[]) => {
      sent.push(command.name);
      return (original as (...args: unknown[]) => unknown)(command, ...rest);
    }) as typeof client.sendCommand;
    const queue = new Queue(`q-${randomUUID()}`, { connection: client as never });
    try {
      await queue.waitUntilReady();
      const warm = await queue.add('w', {}, { delay: MINUTE });
      await new Job(queue, '', null, {}, warm.id).promote();
      const job = await queue.add('w', {}, { delay: MINUTE });
      sent.length = 0;
      const handle = new Job(queue, '', null, {}, job.id);
      expect(sent).toEqual([]);
      await handle.promote();
      expect(sent).toEqual(['evalsha']);
      expect(await queue.getJobState(job.id as string)).toBe('waiting');
    } finally {
      await queue.obliterate({ force: true });
      await queue.close();
      await client.quit();
    }
  });
});

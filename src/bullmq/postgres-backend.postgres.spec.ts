import { randomUUID } from 'node:crypto';

import { createPostgresBackend, Queue, UnrecoverableError, Worker } from 'bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import { QueueInspector } from '../inspect/queue-inspector';
import { OrphanedJobsCleanup } from '../orphan-cleanup/orphaned-jobs-cleanup';
import { acquireOrDelay } from './acquire-or-delay';
import { acquireOrPark } from './acquire-or-park';
import { attachDeadLetter } from './attach-dead-letter';
import { bullmqWaker } from './bullmq-waker';
import type { DeadLetterEntry } from './dead-letter-entry.type';
import { retryDeadLetter } from './retry-dead-letter';
import { WorkerShutdown } from './worker-shutdown';

/**
 * BullMQ 6 can keep a queue in PostgreSQL (`createPostgresBackend`). The `/bullmq` helpers go through
 * the Job and Queue API only, so they are run here on such a queue, with the limits in Redis as
 * always. `/inspect` and `/orphan-cleanup` read Redis keys: on a PostgreSQL queue there are none, and
 * they must say so rather than report an empty, healthy queue.
 * Needs PG_TEST_URL and REDIS_TEST_URL (`pnpm run test:postgres`).
 */
const pgUrl = process.env.PG_TEST_URL;
const redisUrl = process.env.REDIS_TEST_URL;
const describePg = pgUrl && redisUrl ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
/** The connection of every Queue and Worker: the schema is created on the first connect. */
const pg = () => ({ connectionString: pgUrl as string, migrate: true });

describePg('the /bullmq helpers on a PostgreSQL-backed BullMQ 6 queue [needs PG_TEST_URL]', () => {
  let redis: Redis;
  let name: string;
  const closing: Array<() => Promise<unknown>> = [];

  beforeAll(() => {
    redis = new Redis(redisUrl as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    name = `q-${randomUUID()}`;
  });
  afterEach(async () => {
    for (const close of closing.splice(0).reverse()) {
      await close();
    }
  });

  const queueOf = (queueName = name) => {
    // The factory as the constructor's third argument: BullMQ 6.0 has no `withBackend` yet.
    const queue = new Queue(queueName, { connection: pg() }, createPostgresBackend);
    closing.push(async () => {
      await queue.obliterate({ force: true });
      await queue.close();
    });
    return queue;
  };
  const until = async (check: () => Promise<boolean> | boolean) => {
    for (let poll = 0; poll < 400; poll += 1) {
      if (await check()) {
        return;
      }
      await sleep(25);
    }
    throw new Error('the condition did not hold in time');
  };

  it('acquireOrDelay: at the limit the job is delayed on PostgreSQL and runs after the release, no attempt spent', async () => {
    const queue = queueOf();
    const slots = new GroupConcurrency(redis, { prefix: `pg-gc-${randomUUID()}` });
    expect(await slots.acquire('g', 'blocker', { limit: 1, ttlMs: 60_000 })).toBe('acquired');
    const outcomes: string[] = [];
    const worker = new Worker(
      name,
      async (job, token) => {
        const holder = `${job.id}`;
        const outcome = await acquireOrDelay(
          job,
          token,
          () => slots.acquireDetailed('g', holder, { limit: 1, ttlMs: 60_000 }),
          {
            minDelayMs: 20,
            maxDelayMs: 50,
          },
        );
        outcomes.push(outcome);
        await slots.release('g', holder);
        return job.attemptsMade;
      },
      { connection: pg() },
      createPostgresBackend,
    );
    closing.push(() => worker.close());
    const job = await queue.add('j', {}, { attempts: 1 });
    await until(async () => (await queue.getJobState(job.id as string)) === 'delayed');
    await slots.release('g', 'blocker');
    await until(async () => (await queue.getJobState(job.id as string)) === 'completed');
    expect(outcomes).toEqual(['acquired']);
    expect((await queue.getJob(job.id as string))?.returnvalue).toBe(0);
  });

  it('acquireOrPark and bullmqWaker: the parked job is woken on PostgreSQL by the release', async () => {
    const queue = queueOf();
    const slots = new GroupConcurrency(redis, {
      prefix: `pg-gp-${randomUUID()}`,
      line: { wake: bullmqWaker([queue]), promoteRetryMs: 60_000, claimWindowMs: 300_000 },
    });
    closing.push(() => slots.wakesSettled());
    const slot = { limit: 1, ttlMs: 60_000 };
    const ran: string[] = [];
    const worker = new Worker(
      name,
      async (job, token) => {
        const holder = `${job.queueQualifiedName}:${job.id}`;
        const taken = await acquireOrPark(job, token, { slots, group: 'g', holder, slot });
        await slots.withAcquiredSlot('g', holder, taken, slot.ttlMs, async () => {
          ran.push(job.id as string);
          await sleep(50);
        });
      },
      { connection: pg(), concurrency: 2 },
      createPostgresBackend,
    );
    closing.push(() => worker.close());
    const jobs = await queue.addBulk([1, 2, 3].map((n) => ({ name: 'j', data: { n } })));
    await until(() => ran.length === 3);
    expect([...ran].sort()).toEqual(jobs.map((job) => job.id as string).sort());
  });

  it('WorkerShutdown drains a PostgreSQL-backed Worker and closes it', async () => {
    const queue = queueOf();
    const shutdown = new WorkerShutdown();
    let finished = 0;
    const worker = new Worker(
      name,
      shutdown.track(async () => {
        await sleep(200);
        finished += 1;
      }),
      { connection: pg() },
      createPostgresBackend,
    );
    shutdown.attach(worker);
    await queue.add('j', {});
    await until(() => shutdown.inFlight().length === 1);
    const report = await shutdown.close({ deadlineMs: 5_000 });
    expect(report).toMatchObject({ drained: true, interrupted: [], handBackFailed: [] });
    expect(finished).toBe(1);
  });

  it('the dead-letter queue: a final failure is copied, a removeOnFail one too, and the replay runs the job', async () => {
    const queue = queueOf();
    const dead = queueOf(`${name}-dead`);
    let healthy = false;
    const worker = new Worker(
      name,
      async (job) => {
        if (!healthy) {
          throw job.name === 'fatal'
            ? new UnrecoverableError('corrupt')
            : new Error(`attempt ${job.attemptsMade + 1}`);
        }
        return 'ok';
      },
      { connection: pg() },
      createPostgresBackend,
    );
    closing.push(() => worker.close());
    const detach = attachDeadLetter(worker, dead);
    closing.push(async () => detach());
    await queue.add('retried', {}, { jobId: 'retried', attempts: 2, backoff: { type: 'fixed', delay: 10 } });
    await queue.add('fatal', {}, { jobId: 'fatal', removeOnFail: true });
    await until(async () => (await dead.count()) === 2);
    await sleep(100);
    const entries = (await dead.getJobs(['wait'])).map((job) => job.data as DeadLetterEntry);
    expect(entries.map(({ jobId }) => jobId).sort()).toEqual(['fatal', 'retried']);
    healthy = true;
    for (const entry of await dead.getJobs(['wait'])) {
      expect(['retried', 'readded']).toContain(await retryDeadLetter(entry, queue));
    }
    await until(async () =>
      (await Promise.all(['retried', 'fatal'].map((id) => queue.getJobState(id)))).every(
        (state) => state === 'completed',
      ),
    );
    expect(await dead.count()).toBe(0);
  });

  it('/inspect and /orphan-cleanup find no Redis keys for the queue and say so instead of reporting it empty', async () => {
    const queue = queueOf();
    await queue.add('j', {});
    const prefix = `bull:${name}`;
    const [health] = await new QueueInspector(redis, { queuePrefixes: [prefix] }).inspect();
    expect(health?.known).toBe(false);
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix],
      logger: { log: () => undefined, warn: () => undefined },
    }).run();
    expect(report.unsupportedQueues).toEqual([
      expect.objectContaining({
        prefix,
        version: null,
        reason: expect.stringContaining('PostgreSQL backend'),
      }),
    ]);
  });
});

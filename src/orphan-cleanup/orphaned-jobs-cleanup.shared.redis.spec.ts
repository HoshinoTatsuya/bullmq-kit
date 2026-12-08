import { randomUUID } from 'node:crypto';

import { FlowProducer, Queue, UnrecoverableError, Worker } from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { BULLMQ_KEYS } from './constants/bullmq-keys.constant';
import { BULLMQ_SUPPORTED_VERSIONS } from './constants/bullmq-supported-versions.constant';
import { CLEANUP_DEFAULTS } from './constants/cleanup-defaults.constant';
import { CLEANUP_SCRIPTS } from './constants/cleanup-scripts.constant';
import { OrphanedJobsCleanup } from './orphaned-jobs-cleanup';
import type { CleanupScanner } from './types/cleanup-redis.type';

/**
 * The cleanup across runs and processes, and the shape of what it deletes: the walk state shared
 * through Redis with `runLockKey`, durations on a monotonic clock, a positive shape for hashes
 * without `timestamp`, live jobs of a huge sorted set kept without a round trip each, the deferred
 * deduplication job in the report, a loud unsupported version. On REAL Redis and BullMQ.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const JOB_SHAPE = { name: 'lost', data: '{}', opts: '{}', delay: '0', priority: '0' };
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describeRedis('OrphanedJobsCleanup: shared state, clock, shape [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let name: string;
  let queue: Queue;
  const prefix = () => `bull:${name}`;
  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(async () => {
    name = `q-${randomUUID()}`;
    queue = new Queue(name, { connection: connection() });
    await queue.waitUntilReady();
    await awaitQueueMeta(redis, prefix());
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });

  const old = () => String(Date.now() - 600_000);

  describe('hashes without timestamp: only what a late write leaves', () => {
    it('a foreign hash is notJob and survives deleteUntimestamped; a late write of job fields is deleted', async () => {
      await redis.hset(`${prefix()}:ext-state`, { owner: 'some-extension', counter: '7' });
      await redis.hset(`${prefix()}:late`, { progress: '50', failedReason: 'x', finishedOn: '1', atm: '1' });
      const clock = { now: 0 };
      const cleanup = new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        deleteUntimestamped: true,
        graceMs: 60_000,
        now: () => clock.now,
      });
      const first = await cleanup.run();
      expect(first.kept).toMatchObject({ notJob: 1, untimestamped: 1 });
      expect(first.keptKeys.notJob).toEqual([`${prefix()}:ext-state`]);
      clock.now += 120_000;
      const second = await cleanup.run();
      expect(second.orphanKeys).toEqual([`${prefix()}:late`]);
      await expect(redis.exists(`${prefix()}:ext-state`)).resolves.toBe(1);
      await expect(redis.exists(`${prefix()}:late`)).resolves.toBe(0);
    });

    it('a job field next to a foreign one is still notJob; so is a hash with more fields than BullMQ writes', async () => {
      await redis.hset(`${prefix()}:mixed`, { progress: '50', owner: 'x' });
      const wide = Object.fromEntries(BULLMQ_KEYS.JOB_HASH_FIELDS.map((field) => [field, '1']));
      delete (wide as Record<string, string>).timestamp;
      await redis.hset(`${prefix()}:wide`, { ...wide, extra: '1' });
      const report = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        deleteUntimestamped: true,
      }).run();
      expect([...report.keptKeys.notJob].sort()).toEqual([`${prefix()}:mixed`, `${prefix()}:wide`]);
    });

    /**
     * The vocabulary pinned against the BullMQ under test: a job life cycle (deduplication, progress,
     * a retried failure, a final failure, completion, a delayed job, a flow parent and child) and
     * every field found in a job hash must be in `JOB_HASH_FIELDS`.
     */
    it('every field BullMQ writes into a job hash is in JOB_HASH_FIELDS', async () => {
      const worker = new Worker(
        name,
        async (job) => {
          await job.updateProgress(50);
          if (job.name === 'fatal') {
            throw new UnrecoverableError('fatal');
          }
          if (job.name === 'retried' && job.attemptsMade === 0) {
            throw new Error('first attempt');
          }
          return { ok: true };
        },
        { connection: connection() },
      );
      const flows = new FlowProducer({ connection: connection() });
      try {
        await queue.add(
          'retried',
          { n: 1 },
          { jobId: 'retried', attempts: 2, backoff: 1, deduplication: { id: 'd' } },
        );
        await queue.add('fatal', { n: 2 }, { jobId: 'fatal', priority: 3 });
        await queue.add('later', { n: 3 }, { jobId: 'later', delay: 60_000 });
        await flows.add({
          name: 'parent',
          queueName: name,
          data: {},
          opts: { jobId: 'parent' },
          children: [{ name: 'child', queueName: name, data: {}, opts: { jobId: 'child' } }],
        });
        for (let i = 0; i < 500; i += 1) {
          const states = await Promise.all(['retried', 'fatal', 'parent'].map((id) => queue.getJobState(id)));
          if (states.every((state) => state === 'completed' || state === 'failed')) {
            break;
          }
          await sleep(10);
        }
      } finally {
        await worker.close();
        await flows.close();
      }
      const fields = new Set<string>();
      for (const id of ['retried', 'fatal', 'later', 'parent', 'child']) {
        for (const field of await redis.hkeys(`${prefix()}:${id}`)) {
          fields.add(field);
        }
      }
      // The fixture reached the writes it is about.
      expect([...fields]).toEqual(
        expect.arrayContaining([
          'progress',
          'returnvalue',
          'failedReason',
          'stacktrace',
          'finishedOn',
          'deid',
          'parentKey',
        ]),
      );
      expect(
        [...fields].filter((field) => !(BULLMQ_KEYS.JOB_HASH_FIELDS as readonly string[]).includes(field)),
      ).toEqual([]);
    });
  });

  describe('runLockKey: the walk state is shared through Redis', () => {
    const fill = async (alive: number, orphans: number) => {
      const pipe = redis.pipeline();
      for (let i = 0; i < alive; i += 1) {
        pipe.hset(`${prefix()}:a${i}`, { ...JOB_SHAPE, timestamp: old() });
        pipe.zadd(`${prefix()}:completed`, i, `a${i}`);
      }
      for (let i = 0; i < orphans; i += 1) {
        pipe.hset(`${prefix()}:o${i}`, { ...JOB_SHAPE, timestamp: old() });
      }
      await pipe.exec();
    };
    const left = async (orphans: number) => {
      let count = 0;
      for (let i = 0; i < orphans; i += 1) {
        count += await redis.exists(`${prefix()}:o${i}`);
      }
      return count;
    };

    it('a fresh instance per run (a restart, another replica winning the lock) covers the key space like one instance', async () => {
      await fill(3_000, 30);
      const options = { queuePrefixes: [prefix()], maxJobsPerRun: 500, runLockKey: `${prefix()}-lock` };
      const deleted: number[] = [];
      for (let run = 0; run < 8; run += 1) {
        deleted.push((await new OrphanedJobsCleanup(redis, options).run()).deleted);
      }
      expect(await left(30)).toBe(0);
      expect(deleted.reduce((sum, value) => sum + value, 0)).toBe(30);
      // The state lives next to the lock (its slot) and expires.
      const stateKey = `{${prefix()}-lock}:state`;
      expect(await redis.pttl(stateKey)).toBeGreaterThan(0);
      await redis.del(stateKey);
    });

    it('two replicas taking turns finish the walk in as many runs as one would', async () => {
      await fill(3_000, 30);
      const options = { queuePrefixes: [prefix()], maxJobsPerRun: 500, runLockKey: `{${name}}-lock` };
      const replicas = [new OrphanedJobsCleanup(redis, options), new OrphanedJobsCleanup(redis, options)];
      let runs = 0;
      while ((await left(30)) > 0 && runs < 20) {
        await (replicas[runs % 2] as OrphanedJobsCleanup).run();
        runs += 1;
      }
      // 3 030 hashes, 500 per run: 7 runs cover them all.
      expect(runs).toBeLessThanOrEqual(7);
      expect(await left(30)).toBe(0);
      await redis.del(`{${name}}-lock:state`);
    });

    it('the state is written only while the run still holds its own lock', async () => {
      await fill(1_000, 0);
      const lockKey = `${prefix()}-lock`;
      const stateKey = `{${lockKey}}:state`;
      // The lock is stolen during the walk (it expired and another run took it).
      const stealing = new Proxy(redis, {
        get(target, property, receiver) {
          if (property === 'scan') {
            return async (...args: Parameters<CleanupScanner['scan']>) => {
              await redis.set(lockKey, 'another-run', 'PX', 60_000);
              return await redis.scan(...args);
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      await new OrphanedJobsCleanup(stealing, {
        queuePrefixes: [prefix()],
        maxJobsPerRun: 100,
        runLockKey: lockKey,
      }).run();
      await expect(redis.exists(stateKey)).resolves.toBe(0);
      await expect(redis.get(lockKey)).resolves.toBe('another-run');
      await redis.del(lockKey);
      expect(
        await redis.eval(
          CLEANUP_SCRIPTS.saveRunState,
          2,
          lockKey,
          stateKey,
          'not-the-holder',
          60_000,
          'f',
          'v',
        ),
      ).toBe(0);
    });

    it('a sighting of a hash without timestamp in one replica counts in another (server time)', async () => {
      await redis.hset(`${prefix()}:late`, { progress: '50' });
      const options = {
        queuePrefixes: [prefix()],
        deleteUntimestamped: true,
        graceMs: 200,
        runLockKey: `${prefix()}-lock`,
      };
      const first = await new OrphanedJobsCleanup(redis, options).run();
      expect(first.kept.untimestamped).toBe(1);
      await sleep(300);
      const second = await new OrphanedJobsCleanup(redis, options).run();
      expect(second.orphanKeys).toEqual([`${prefix()}:late`]);
      await redis.del(`{${prefix()}-lock}:state`);
    });
  });

  describe('runLockKey shared by cleanups of different queues', () => {
    it("a full walk of one queue does not forget another queue's sighting of a hash without timestamp", async () => {
      const other = new Queue(`${name}-other`, { connection: connection() });
      await other.waitUntilReady();
      const otherPrefix = `bull:${name}-other`;
      await awaitQueueMeta(redis, otherPrefix);
      try {
        await redis.hset(`${prefix()}:late`, { progress: '50' });
        const lock = `${prefix()}-shared-lock`;
        const common = { deleteUntimestamped: true, graceMs: 200, runLockKey: lock };
        const mine = { ...common, queuePrefixes: [prefix()] };
        const theirs = { ...common, queuePrefixes: [otherPrefix] };
        const first = await new OrphanedJobsCleanup(redis, mine).run();
        expect(first.kept.untimestamped).toBe(1);
        // The other queue's cleanup takes the same lock in between and finishes a whole walk of ITS queue.
        const between = await new OrphanedJobsCleanup(redis, theirs).run();
        expect(between.truncatedBy).toBeNull();
        await sleep(300);
        const second = await new OrphanedJobsCleanup(redis, mine).run();
        expect(second.orphanKeys).toEqual([`${prefix()}:late`]);
        await redis.del(`{${lock}}:state`);
      } finally {
        await other.obliterate({ force: true });
        await other.close();
      }
    });
  });

  it("carried-over candidates of another queue in the shared state do not take this cleanup's whole cap", async () => {
    const lock = `${prefix()}-pending-lock`;
    const stateKey = `{${lock}}:state`;
    // The cap is filled by candidates of a queue no cleanup walks any more.
    const foreign = Array.from({ length: CLEANUP_DEFAULTS.MAX_SHARED_PENDING }, (_, index) => `f${index}`);
    await redis.hset(stateKey, JSON.stringify(['p', 'bull:gone-queue']), JSON.stringify(foreign));
    const pipe = redis.pipeline();
    for (let index = 0; index < 50; index += 1) {
      pipe.hset(`${prefix()}:o${index}`, { ...JOB_SHAPE, timestamp: old() });
    }
    await pipe.exec();
    // The run time is up after the first check batch: the rest of the candidates is carried over.
    const clock = { now: 0 };
    const timed = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'pipeline') {
          return () => {
            clock.now = 10_000_000;
            return target.pipeline();
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const report = await new OrphanedJobsCleanup(timed, {
      queuePrefixes: [prefix()],
      runLockKey: lock,
      batchSize: 10,
      maxRunMs: 60_000,
      now: () => clock.now,
    }).run();
    // Fixture control: the run stopped on time with candidates left.
    expect(report.truncatedBy).toBe('time');
    const own = await redis.hget(stateKey, JSON.stringify(['p', prefix()]));
    expect((JSON.parse(own ?? '[]') as string[]).length).toBeGreaterThan(0);
    await redis.del(stateKey, lock);
  });

  describe('the clock: monotonic, not the wall clock', () => {
    /** The wall clock with a step set by the test; installed before the cleanup is built, which may capture it. */
    const steppedWall = () => {
      const real = Date.now.bind(Date);
      const wall = { offset: 0 };
      jest.spyOn(Date, 'now').mockImplementation(() => real() + wall.offset);
      return wall;
    };

    it('a wall clock stepped forward an hour does not shorten the grace of a hash without timestamp', async () => {
      await redis.hset(`${prefix()}:late`, { progress: '50' });
      const wall = steppedWall();
      const cleanup = new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        deleteUntimestamped: true,
        graceMs: 60_000,
      });
      await cleanup.run();
      wall.offset += 3_600_000;
      const second = await cleanup.run();
      expect(second.deleted).toBe(0);
      expect(second.kept.untimestamped).toBe(1);
    });

    it('a wall clock stepped back an hour does not hold a deletion once the real grace passed', async () => {
      await redis.hset(`${prefix()}:late`, { progress: '50' });
      const wall = steppedWall();
      const cleanup = new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        deleteUntimestamped: true,
        graceMs: 200,
      });
      await cleanup.run();
      wall.offset -= 3_600_000;
      await sleep(300);
      expect((await cleanup.run()).deleted).toBe(1);
    });

    it('a wall clock running backwards does not stretch a run past maxRunMs', async () => {
      await (async () => {
        const pipe = redis.pipeline();
        for (let i = 0; i < 300; i += 1) {
          pipe.hset(`${prefix()}:a${i}`, { ...JOB_SHAPE, timestamp: old() });
          pipe.zadd(`${prefix()}:completed`, i, `a${i}`);
        }
        await pipe.exec();
      })();
      let wall = Date.now();
      jest.spyOn(Date, 'now').mockImplementation(() => {
        wall -= 1_000;
        return wall;
      });
      const slow = new Proxy(redis, {
        get(target, property, receiver) {
          if (property === 'scan') {
            return async (...args: Parameters<CleanupScanner['scan']>) => {
              await sleep(20);
              return await redis.scan(...args);
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      const report = await new OrphanedJobsCleanup(slow, {
        queuePrefixes: [prefix()],
        scanCount: 10,
        maxRunMs: 100,
      }).run();
      expect(report.truncatedBy).toBe('time');
    });
  });

  it('live jobs of a sorted set outside the snapshot are kept without a pipeline each', async () => {
    let pipe = redis.pipeline();
    for (let i = 0; i < 20_000; i += 1) {
      pipe.lpush(`${prefix()}:wait`, `w${i}`);
    }
    await pipe.exec();
    pipe = redis.pipeline();
    for (let i = 0; i < 1_500; i += 1) {
      pipe.hset(`${prefix()}:c${i}`, { ...JOB_SHAPE, timestamp: old() });
      pipe.zadd(`${prefix()}:completed`, i, `c${i}`);
    }
    pipe.hset(`${prefix()}:lost`, { ...JOB_SHAPE, timestamp: old() });
    await pipe.exec();
    let pipelines = 0;
    const counting = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'pipeline') {
          return () => {
            pipelines += 1;
            return redis.pipeline();
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const report = await new OrphanedJobsCleanup(counting, {
      queuePrefixes: [prefix()],
      maxSnapshotZsetSize: 1_000,
      maxListWorkPerBatch: 20_000,
    }).run();
    expect(report.unsnapshottedIndexes).toEqual([`${prefix()}:completed`]);
    expect(report.kept.alive).toBe(1_500);
    expect(report.orphanKeys).toEqual([`${prefix()}:lost`]);
    // One candidate is left for the list walk: one pipeline, not 1 501.
    expect(pipelines).toBeLessThanOrEqual(2);
  });

  it.each([false, true])(
    'dryRun %s: a deferred deduplication job dropped with its orphan is in the report',
    async (dryRun) => {
      await redis.hset(`${prefix()}:lost`, { ...JOB_SHAPE, timestamp: old(), deid: 'd1' });
      await redis.set(`${prefix()}:de:d1`, 'lost');
      await redis.hset(`${prefix()}:dn:d1`, { name: 'next', data: '{}', opts: '{}', jid: 'next-1' });
      await redis.hset(`${prefix()}:plain`, { ...JOB_SHAPE, timestamp: old(), deid: 'd2' });
      await redis.set(`${prefix()}:de:d2`, 'plain');
      const warnings: string[] = [];
      const report = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        dryRun,
        logger: { log: () => undefined, warn: (message) => warnings.push(message) },
      }).run();
      expect(report.orphans).toBe(2);
      expect(report.droppedDeduplicationNext).toBe(1);
      expect(report.droppedDeduplicationNextKeys).toEqual([`${prefix()}:dn:d1`]);
      expect(warnings.join('\n')).toContain(`${prefix()}:dn:d1`);
      await expect(redis.exists(`${prefix()}:dn:d1`)).resolves.toBe(dryRun ? 1 : 0);
    },
  );

  it('an unsupported BullMQ version without a logger is a process warning, once per queue and version', async () => {
    const newer = BULLMQ_SUPPORTED_VERSIONS.RANGES.map(({ MAX_MINOR }) => MAX_MINOR).at(
      -1,
    ) as readonly number[];
    await redis.hset(`${prefix()}:meta`, 'version', `bullmq:${newer[0]}.${Number(newer[1]) + 1}.0`);
    const warn = jest.spyOn(process, 'emitWarning').mockImplementation(() => undefined);
    const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] });
    await cleanup.run();
    await cleanup.run();
    await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    const ours = warn.mock.calls.filter(
      ([, options]) => (options as { code?: string } | undefined)?.code === 'BULLMQ_KIT_UNSUPPORTED_VERSION',
    );
    expect(ours).toHaveLength(1);
    expect(String(ours[0]?.[0])).toContain(prefix());
  });
});

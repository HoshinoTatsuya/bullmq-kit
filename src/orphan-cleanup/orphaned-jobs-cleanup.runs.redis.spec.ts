import { randomUUID } from 'node:crypto';

import { Queue } from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { CLEANUP_DEFAULTS } from './constants/cleanup-defaults.constant';
import { CLEANUP_SCRIPTS } from './constants/cleanup-scripts.constant';
import { OrphanedJobsCleanup } from './orphaned-jobs-cleanup';
import type { CleanupPipeline, CleanupRedis, CleanupScanner } from './types/cleanup-redis.type';

/**
 * A cleanup run as a process: the lock and its TTL, the cursor between runs, walk
 * nodes as a function, concurrent `run()` calls, scripts by SHA, the batch by list
 * length, errors in replies, snapshot pagination, a sample of "not deleted" reasons.
 * On REAL Redis and BullMQ; without REDIS_TEST_URL the suite is skipped, and
 * jest-assert-no-skipped fails the run.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

/** Fields storeJob.lua of BullMQ writes into a job hash (besides `timestamp`). */
const JOB_SHAPE = { name: 'lost', data: '{}', opts: '{}', delay: '0', priority: '0' };

/** A client whose methods are replaced by name, the rest is real. */
const patched = <T extends object>(target: T, overrides: Record<string, unknown>): T =>
  new Proxy(target, {
    get(inner, property, receiver) {
      if (typeof property === 'string' && property in overrides) {
        return overrides[property];
      }
      const value = Reflect.get(inner, property, receiver);
      return typeof value === 'function' ? value.bind(inner) : value;
    },
  });

describeRedis('OrphanedJobsCleanup: run [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let name: string;
  let queue: Queue;
  const prefix = () => `bull:${name}`;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(async () => {
    name = `q-${randomUUID()}`;
    const { hostname, port } = new URL(url as string);
    queue = new Queue(name, {
      connection: { host: hostname, port: Number(port), maxRetriesPerRequest: null },
    });
    await queue.waitUntilReady();
    // The meta write is asynchronous — see awaitQueueMeta.
    await awaitQueueMeta(redis, prefix());
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });

  const orphan = async (jobId: string, fields: Record<string, string> = {}) => {
    await redis.hset(`${prefix()}:${jobId}`, {
      ...JOB_SHAPE,
      timestamp: String(Date.now() - 600_000),
      ...fields,
    });
  };
  /** A live job: a hash older than the grace and its id in `completed`. */
  const live = async (jobId: string) => {
    await orphan(jobId);
    await redis.zadd(`${prefix()}:completed`, 1, jobId);
  };

  it('a hash outside the indexes with a live :lock is "locked" and not deleted; without the lock it is deleted', async () => {
    await orphan('held');
    await redis.set(`${prefix()}:held:lock`, 'worker-token', 'PX', 60_000);
    await orphan('lost');
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();
    expect(report).toMatchObject({ deleted: 1, kept: { locked: 1, alive: 0 } });
    expect(report.keptKeys.locked).toEqual([`${prefix()}:held`]);
    await expect(redis.type(`${prefix()}:held`)).resolves.toBe('hash');
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
  });

  /**
   * One SCAN page with more hashes than `maxJobsPerRun`, with the live ones
   * first — previously every run started the page from the beginning and hit the same
   * live ones: orphans further along the page were never cleaned up.
   */
  it('a SCAN page larger than the hash cap: the next run continues from the position inside the page', async () => {
    // A logical database of its own: the page is the whole database, and the other specs fill database 0
    // of the same server — SCAN with COUNT 10,000 covers it in one page only while it holds fewer keys
    // than that (on CI it held more, and the fixture control below failed). Only this test uses it.
    const own = new Redis(url as string, { db: 9, maxRetriesPerRequest: null });
    try {
      await own.flushdb();
      await own.hset(`${prefix()}:meta`, await redis.hgetall(`${prefix()}:meta`));
      const hash = (jobId: string) =>
        own.hset(`${prefix()}:${jobId}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
      for (let i = 0; i < 100; i += 1) {
        await hash(`live-${i}`);
        await own.zadd(`${prefix()}:completed`, 1, `live-${i}`);
      }
      for (const id of ['lost-a', 'lost-b', 'lost-c']) {
        await hash(id);
      }
      // Fixture control: all keys of the queue come in one page.
      const [cursor, keys] = await own.scan('0', 'MATCH', `${prefix()}:*`, 'COUNT', 10_000);
      expect(cursor).toBe('0');
      expect(keys).toHaveLength(105);
      const cleanup = new OrphanedJobsCleanup(own, {
        queuePrefixes: [prefix()],
        maxJobsPerRun: 10,
        scanCount: 10_000,
      });
      let deleted = 0;
      let runs = 0;
      for (; runs < 15 && deleted < 3; runs += 1) {
        deleted += (await cleanup.run()).deleted;
      }
      expect(deleted).toBe(3);
      // No more runs than needed to walk the page by 10: 103 hashes → 11.
      expect(runs).toBeLessThanOrEqual(11);
      expect(await own.zcard(`${prefix()}:completed`)).toBe(100);
    } finally {
      await own.flushdb();
      await own.quit();
    }
  });

  it('scanClients as a function is called on every run (after a failover the walk goes over the new nodes)', async () => {
    await orphan('lost-1');
    let calls = 0;
    const nodes = (): CleanupScanner[] => {
      calls += 1;
      return [redis];
    };
    const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], scanClients: nodes });
    expect((await cleanup.run()).deleted).toBe(1);
    await orphan('lost-2');
    expect((await cleanup.run()).deleted).toBe(1);
    expect(calls).toBe(2);
    const none = new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], scanClients: () => [] });
    await expect(none.run()).rejects.toThrow('scanClients');
  });

  it('concurrent run() calls on one instance are one run with one report', async () => {
    await orphan('lost');
    let scans = 0;
    const counted = patched(redis, {
      scan: (...args: Parameters<CleanupScanner['scan']>) => {
        scans += 1;
        return redis.scan(...args);
      },
    });
    // One SCAN page whatever other specs keep in the same Redis meanwhile: the count is of runs, not pages.
    const cleanup = new OrphanedJobsCleanup(counted, { queuePrefixes: [prefix()], scanCount: 1_000_000 });
    const [first, second] = await Promise.all([cleanup.run(), cleanup.run()]);
    expect(second).toBe(first);
    expect(first.deleted).toBe(1);
    expect(scans).toBe(1);
    // After completion — a new run, not the previous report.
    const third = await cleanup.run();
    expect(third).not.toBe(first);
  });

  /**
   * The run lock TTL is `maxRunMs` plus a margin: a run that reached the duration
   * cap still finishes its last batch, and the lock must not expire
   * earlier — otherwise a second run would start in parallel.
   */
  it('the run lock lasts longer than maxRunMs: the TTL is maxRunMs plus a margin', async () => {
    await orphan('lost');
    const lockKey = `${prefix()}-cleanup-lock`;
    let pttl = 0;
    const observed = patched(redis, {
      scan: async (...args: Parameters<CleanupScanner['scan']>) => {
        pttl = await redis.pttl(lockKey);
        return await redis.scan(...args);
      },
    });
    await new OrphanedJobsCleanup(observed, {
      queuePrefixes: [prefix()],
      runLockKey: lockKey,
      maxRunMs: 5_000,
    }).run();
    expect(pttl).toBeGreaterThan(5_000 + CLEANUP_DEFAULTS.RUN_LOCK_MARGIN_MS - 1_000);
    expect(pttl).toBeLessThanOrEqual(5_000 + CLEANUP_DEFAULTS.RUN_LOCK_MARGIN_MS);
  });

  /**
   * A Redis refusal without a prototype (or with a throwing `toString`): the reason text
   * is built without a bare `String()`, otherwise handling the refusal itself would throw TypeError
   * and fail the whole run — exactly what the refusal branch protects against. `evalsha`
   * is removed so that scripts go through EVAL and the refusal is injected by script text.
   */
  const REASONS = [
    ['without a prototype', (): unknown => Object.create(null)],
    [
      'with a throwing toString',
      (): unknown => ({
        toString: () => {
          throw new Error('toString');
        },
      }),
    ],
  ] as const;
  const failingOn = (script: string, reason: () => unknown) =>
    patched(redis, {
      evalsha: undefined,
      eval: (body: string, ...args: unknown[]) => {
        if (body === script) {
          return Promise.reject(reason());
        }
        return (redis.eval as (...all: unknown[]) => Promise<unknown>).call(redis, body, ...args);
      },
    });

  it.each(REASONS)(
    'meta is unreadable, refusal %s: the queue is in unsupportedQueues, the run does not fail',
    async (_l, reason) => {
      await orphan('lost');
      const report = await new OrphanedJobsCleanup(failingOn(CLEANUP_SCRIPTS.readQueueVersion, reason), {
        queuePrefixes: [prefix()],
        graceMs: 0,
      }).run();
      expect(report.deleted).toBe(0);
      expect(report.unsupportedQueues).toHaveLength(1);
      expect(report.unsupportedQueues[0]?.reason).toMatch(/^queue meta is unreadable: \S/);
    },
  );

  it.each(REASONS)(
    'indexes are unreadable, refusal %s: the queue is in unsupportedQueues, the run does not fail',
    async (_l, reason) => {
      await orphan('lost');
      const report = await new OrphanedJobsCleanup(
        patched(redis, { lrange: () => Promise.reject(reason()) }),
        {
          queuePrefixes: [prefix()],
          graceMs: 0,
        },
      ).run();
      expect(report.deleted).toBe(0);
      expect(report.unsupportedQueues).toHaveLength(1);
      expect(report.unsupportedQueues[0]?.reason).toMatch(/^queue indexes are unreadable: \S/);
    },
  );

  it.each(REASONS)(
    'run lock not released, refusal %s: a warning in the log, the report is returned',
    async (_l, reason) => {
      await orphan('lost');
      const warnings: string[] = [];
      const report = await new OrphanedJobsCleanup(failingOn(CLEANUP_SCRIPTS.releaseRunLock, reason), {
        queuePrefixes: [prefix()],
        runLockKey: `${prefix()}-cleanup-lock`,
        graceMs: 0,
        logger: { log: () => undefined, warn: (message: string) => warnings.push(message) },
      }).run();
      expect(report.deleted).toBe(1);
      expect(warnings).toEqual([
        expect.stringMatching(/^\[OrphanCleanup\] the run lock was not released \(it will expire\): \S/),
      ]);
    },
  );

  it('an error in a pipeline reply means "could not check" (errors), not deleted', async () => {
    await orphan('lost-1');
    await orphan('lost-2');
    const broken = patched(redis, {
      pipeline: (): CleanupPipeline => {
        const real = redis.pipeline();
        const wrapper: CleanupPipeline = {
          eval: (...args) => {
            real.eval(...args);
            return wrapper;
          },
          evalsha: (...args) => {
            real.evalsha(...args);
            return wrapper;
          },
          // The first reply is a command error (the script ran for the second, not for the first).
          exec: async () => {
            const replies = (await real.exec()) ?? [];
            return replies.map((reply, index) =>
              index === 0 ? [new Error('BUSY Redis is busy running a script'), null] : reply,
            ) as Array<[Error | null, unknown]>;
          },
        };
        return wrapper;
      },
    });
    const report = await new OrphanedJobsCleanup(broken, {
      queuePrefixes: [prefix()],
      graceMs: 0,
      dryRun: true,
    }).run();
    expect(report).toMatchObject({ orphans: 1, deleted: 0, kept: { errors: 1 } });
    expect(report.keptKeys.errors).toHaveLength(1);
  });

  it('a snapshot longer than a page is read whole: jobs from the second page do not become candidates', async () => {
    for (let i = 0; i < 5; i += 1) {
      await orphan(`w-${i}`);
      await redis.rpush(`${prefix()}:wait`, `w-${i}`);
    }
    for (let i = 0; i < 5; i += 1) {
      await live(`c-${i}`);
    }
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      graceMs: 0,
      snapshotPage: 2,
    }).run();
    // Nobody became a candidate: alive is the script's count, and only those missed by the snapshot would reach the script.
    expect(report).toMatchObject({ scanned: 10, deleted: 0, kept: { alive: 0 } });
  });

  /**
   * The check script is ~2.5 KB of text per candidate with EVAL. By SHA it
   * goes as EVALSHA; after SCRIPT FLUSH (Redis restart, failover) — NOSCRIPT, and
   * the calls are retried via EVAL, which also puts the script into the cache.
   *
   * The script cache is global to the Redis server, and specs in the other jest worker run the
   * same script: between a real SCRIPT FLUSH and `run()` they could put it back, and EVALSHA
   * would succeed (a flaky red). So "the cache lost the script" is a SHA nobody can load: the
   * server answers it with the same NOSCRIPT, every time.
   */
  it('candidates go via EVALSHA; after SCRIPT FLUSH — a retry via EVAL, the next run is by SHA again', async () => {
    const NEVER_LOADED_SHA = '0'.repeat(40);
    const calls = { eval: 0, evalsha: 0 };
    let flushed = false;
    const counted = patched(redis, {
      pipeline: (): CleanupPipeline => {
        const real = redis.pipeline();
        const wrapper: CleanupPipeline = {
          eval: (...args) => {
            calls.eval += 1;
            real.eval(...args);
            return wrapper;
          },
          evalsha: (sha, ...args) => {
            calls.evalsha += 1;
            real.evalsha(flushed ? NEVER_LOADED_SHA : sha, ...args);
            return wrapper;
          },
          exec: () => real.exec() as Promise<Array<[Error | null, unknown]>>,
        };
        return wrapper;
      },
    });
    const cleanup = new OrphanedJobsCleanup(counted, { queuePrefixes: [prefix()] });
    for (const id of ['a', 'b', 'c']) {
      await orphan(id);
    }
    flushed = true;
    expect((await cleanup.run()).deleted).toBe(3);
    expect(calls).toEqual({ eval: 3, evalsha: 3 });
    flushed = false;

    for (const id of ['d', 'e']) {
      await orphan(id);
    }
    expect((await cleanup.run()).deleted).toBe(2);
    expect(calls).toEqual({ eval: 3, evalsha: 5 });
  });

  it('the delete batch is by list length: "candidates × wait length" no more than maxListWorkPerBatch', async () => {
    await redis.rpush(`${prefix()}:wait`, ...Array.from({ length: 30 }, (_, i) => `foreign-${i}`));
    for (let i = 0; i < 5; i += 1) {
      await orphan(`lost-${i}`);
    }
    let pipelines = 0;
    const counted = patched(redis, {
      pipeline: () => {
        pipelines += 1;
        return redis.pipeline();
      },
    });
    const report = await new OrphanedJobsCleanup(counted, {
      queuePrefixes: [prefix()],
      maxListWorkPerBatch: 60,
    }).run();
    expect(report.deleted).toBe(5);
    // 60 / 30 = 2 candidates per pipeline: 5 candidates — 3 pipelines (without the cap there would be one).
    expect(pipelines).toBe(3);
  });

  it('the default list snapshot cap is finite: a longer list is not read into memory', () => {
    expect(CLEANUP_DEFAULTS.MAX_SNAPSHOT_LIST_SIZE).toBe(1_000_000);
    const withoutLlen = patched(redis as unknown as CleanupRedis, { llen: undefined });
    expect(() => new OrphanedJobsCleanup(withoutLlen, { queuePrefixes: [prefix()] })).toThrow('llen');
    expect(
      () =>
        new OrphanedJobsCleanup(withoutLlen, {
          queuePrefixes: [prefix()],
          maxSnapshotListSize: Number.POSITIVE_INFINITY,
        }),
    ).not.toThrow();
  });

  /**
   * A run stopped by a cap in the SECOND queue starts the next one from that same
   * queue: otherwise the first queue would eat up the budget every time, and the cleanup would never
   * reach the second one.
   */
  it('a run truncated in the second queue continues from it, not from the first', async () => {
    const second = `${prefix()}-second`;
    const version = await redis.hget(`${prefix()}:meta`, 'version');
    await redis.hset(`${second}:meta`, 'version', version as string);
    try {
      // The first queue has no jobs, the second has two orphans: cap 1 cuts the run off in the second.
      for (const id of ['lost-a', 'lost-b']) {
        await redis.hset(`${second}:${id}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
      }
      const patterns: string[] = [];
      const recorded = patched(redis, {
        scan: (...args: Parameters<CleanupScanner['scan']>) => {
          patterns.push(String(args[2]));
          return redis.scan(...args);
        },
      });
      const cleanup = new OrphanedJobsCleanup(recorded, {
        queuePrefixes: [prefix(), second],
        maxJobsPerRun: 1,
      });
      const first = await cleanup.run();
      expect(first).toMatchObject({ truncatedBy: 'jobs', deleted: 1 });
      patterns.length = 0;

      const next = await cleanup.run();

      expect(patterns[0]).toBe(`${second}:*`);
      expect(next.deleted).toBe(1);
    } finally {
      await redis.del(`${second}:meta`, `${second}:lost-a`, `${second}:lost-b`);
    }
  });

  it('a client with keyPrefix is refused in the constructor: keys built in the script do not get it', () => {
    const prefixed = patched(redis, { options: { ...redis.options, keyPrefix: 'app:' } });
    expect(() => new OrphanedJobsCleanup(prefixed, { queuePrefixes: [prefix()] })).toThrow('keyPrefix');
  });

  it('report mode: dryRun with a key sample for each "not deleted" reason', async () => {
    await orphan('lost');
    await orphan('young', { timestamp: String(Date.now()) });
    await redis.hset(`${prefix()}:late-write`, 'progress', '50');
    await redis.hset(`${prefix()}:foreign`, { name: 'x', timestamp: String(Date.now() - 600_000) });
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], dryRun: true }).run();
    expect(report.orphanKeys).toEqual([`${prefix()}:lost`]);
    expect(report.keptKeys).toMatchObject({
      young: [`${prefix()}:young`],
      untimestamped: [`${prefix()}:late-write`],
      notJob: [`${prefix()}:foreign`],
      alive: [],
    });
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
  });
});

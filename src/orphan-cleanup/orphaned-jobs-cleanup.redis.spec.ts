import { randomUUID } from 'node:crypto';

import { FlowProducer, Queue, QueueKeys, Worker } from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { BULLMQ_KEYS } from './constants/bullmq-keys.constant';
import { CLEANUP_DEFAULTS } from './constants/cleanup-defaults.constant';
import { CLEANUP_SCRIPTS, LIST_SCAN_ARG } from './constants/cleanup-scripts.constant';
import { OrphanedJobsCleanup } from './orphaned-jobs-cleanup';
import { unsupportedBullmqVersion } from './unsupported-bullmq-version';

/**
 * On REAL BullMQ and Redis: the key layout is written by the BullMQ library itself,
 * and the check "this job is alive" makes sense only against it. The address is
 * REDIS_TEST_URL (`pnpm test` starts redis in docker); without an address the suite
 * is skipped, and jest-assert-no-skipped fails the run.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

/** Status indexes — from the package vocabulary, with the key type BullMQ writes them with. */
const INDEXES: ReadonlyArray<readonly [string, 'zset' | 'list' | 'set']> = [
  ...BULLMQ_KEYS.ZSET_STATUSES.map((status) => [status, 'zset'] as const),
  ...BULLMQ_KEYS.LIST_STATUSES.map((status) => [status, 'list'] as const),
  ...BULLMQ_KEYS.SET_STATUSES.map((status) => [status, 'set'] as const),
];

/**
 * `meta.version` written by the BullMQ of THIS run: `BULLMQ_UNDER_TEST`
 * replaces `bullmq` with an alias (5.72, 5.81, 6.0, the latest 6).
 */
const BULLMQ_META_VERSION = `bullmq:${(require(`${process.env.BULLMQ_UNDER_TEST ?? 'bullmq'}/package.json`) as { version: string }).version}`;

/** Fields storeJob.lua of BullMQ writes into a job hash (besides `timestamp`). */
const JOB_SHAPE = { name: 'lost', data: '{}', opts: '{}', delay: '0', priority: '0' };

describeRedis('OrphanedJobsCleanup on BullMQ [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let name: string;
  let queue: Queue;
  let flows: FlowProducer;
  const prefix = () => `bull:${name}`;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(async () => {
    name = `q-${randomUUID()}`;
    // Parameters, not a client instance: bullmq has its own copy of ioredis, and the types
    // of instances of different copies are incompatible.
    const { hostname, port } = new URL(url as string);
    const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
    queue = new Queue(name, { connection });
    flows = new FlowProducer({ connection });
    // The queue writes `meta.version` — as in production, where the application creates the
    // queue: without it the cleanup does not touch the queue (the BullMQ version gate).
    // The meta write is asynchronous — see awaitQueueMeta.
    await queue.waitUntilReady();
    await awaitQueueMeta(redis, prefix());
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
    await flows.close();
  });

  /**
   * An orphan is an OLD hash (older than the default grace): a real orphan
   * remains long after a disconnect. A fresh hash would be held by the grace, and race tests
   * would be green for the wrong reason.
   */
  /** One more "queue" of the same BullMQ version: meta.version is copied from the test's real queue. */
  const sameVersionAs = async (other: string): Promise<void> => {
    const version = await redis.hget(`${prefix()}:meta`, 'version');
    expect(version).toBe(BULLMQ_META_VERSION);
    await redis.hset(`${other}:meta`, 'version', version as string);
  };

  const orphan = async (jobId: string, fields: Record<string, string> = {}) => {
    await redis.hset(`${prefix()}:${jobId}`, {
      ...JOB_SHAPE,
      timestamp: String(Date.now() - 10 * 60_000),
      ...fields,
    });
  };

  it('deletes a hash without an index and does not touch fresh jobs (default grace; without grace — below, per index)', async () => {
    await queue.add('waiting', {}, { jobId: 'w1' });
    await queue.add('delayed', {}, { jobId: 'd1', delay: 60_000 });
    await queue.add('prioritized', {}, { jobId: 'p1', priority: 5 });
    await flows.add({
      name: 'parent',
      queueName: name,
      opts: { jobId: 'parent1' },
      children: [{ name: 'child', queueName: name, opts: { jobId: 'c1' } }],
    });
    await queue.pause();
    await queue.add('paused', {}, { jobId: 'ps1' });
    await orphan('lost1');
    await orphan('lost2');

    // The sample did not degenerate: the flow parent really is in waiting-children,
    // and the orphans really are hashes.
    await expect(redis.zscore(`${prefix()}:waiting-children`, 'parent1')).resolves.not.toBeNull();
    await expect(redis.type(`${prefix()}:lost1`)).resolves.toBe('hash');

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();

    expect(report.deleted).toBe(2);
    await expect(redis.exists(`${prefix()}:lost1`, `${prefix()}:lost2`)).resolves.toBe(0);
    for (const id of ['w1', 'd1', 'p1', 'parent1', 'c1', 'ps1']) {
      await expect(redis.type(`${prefix()}:${id}`)).resolves.toBe('hash');
    }
  });

  it('a jobId with colons is a job too: the live one stays, the orphan is deleted', async () => {
    await queue.add('live', {}, { jobId: `${randomUUID()}::project-7` });
    const lost = `${randomUUID()}::project-8`;
    await orphan(lost);
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    expect(report.scanned).toBe(2);
    expect(report.deleted).toBe(1);
    await expect(redis.exists(`${prefix()}:${lost}`)).resolves.toBe(0);
  });

  it('per-job keys (:lock, :logs) are not touched: a deleted :lock would hand the job to a second worker', async () => {
    await queue.add('live', {}, { jobId: 'a1' });
    await redis.set(`${prefix()}:a1:lock`, 'token');
    await redis.rpush(`${prefix()}:a1:logs`, 'line');
    await redis.set(`${prefix()}:gone:lock`, 'token');
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    expect(report.deleted).toBe(0);
    await expect(
      redis.exists(`${prefix()}:a1:lock`, `${prefix()}:a1:logs`, `${prefix()}:gone:lock`),
    ).resolves.toBe(3);
  });

  it('NO TTL is set on live hashes: a job that sat for a day does not lose its body', async () => {
    await queue.add('waiting', {}, { jobId: 'w1' });
    await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    await expect(redis.pttl(`${prefix()}:w1`)).resolves.toBe(-1);
  });

  it('a job that got into an index AFTER a fresh snapshot survives the per-job check', async () => {
    // The job appears in the index after the snapshot — at the moment the delete pipeline
    // is built — and only the check inside the delete script holds it.
    await orphan('mover');
    let injected = false;
    const racing = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'pipeline' && !injected) {
          return () => {
            injected = true;
            void target.rpush(`${prefix()}:wait`, 'mover');
            return target.pipeline();
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const report = await new OrphanedJobsCleanup(racing, { queuePrefixes: [prefix()] }).run();
    expect(injected).toBe(true);
    expect(report.deleted).toBe(0);
    await expect(redis.type(`${prefix()}:mover`)).resolves.toBe('hash');
  });

  /**
   * The cost of a run. The old version sent 7 commands for
   * EVERY hash: 1000 jobs — ~7000 commands in one exec, the ioredis instrumentation
   * made a span per command, and the OTel exporter dropped its queue ("Dropped 4303
   * spans" in production), knocking out the traces of the whole service. Live jobs must
   * not cost commands: the index snapshot reads each index in pages, and the
   * per-job check is only for orphan candidates. The assertion is about the
   * order of magnitude, not the exact number.
   */
  it('the number of commands does not grow with the number of live jobs', async () => {
    await queue.addBulk(
      Array.from({ length: 1000 }, (_, i) => ({
        name: 'n',
        data: {},
        opts: { jobId: `job-${i}::1`, delay: 600_000 },
      })),
    );
    let calls = 0;
    let pipelines = 0;
    const counted = new Proxy(redis, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver) as unknown;
        if (typeof value !== 'function') {
          return value;
        }
        return (...args: unknown[]) => {
          calls += 1;
          if (property === 'pipeline') {
            pipelines += 1;
          }
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    });

    const report = await new OrphanedJobsCleanup(counted, { queuePrefixes: [prefix()] }).run();

    // Control: the jobs really were looked at, not skipped.
    expect(report.scanned).toBeGreaterThanOrEqual(1000);
    expect(report.deleted).toBe(0);
    expect(pipelines).toBe(0);
    expect(calls).toBeLessThan(50);
  });

  /**
   * Deduplication with `keepLastIfActive`: while the first job is active, the second one with the
   * same id waits in the HASH `dn:<id>`, which is in none of the status indexes.
   * Without `dn` among the nested internal key spaces the cleanup deleted it as an
   * orphan, and the last job silently never ran.
   */
  it('a deferred deduplication job (dn:<id>) is not deleted', async () => {
    const { hostname, port } = new URL(url as string);
    const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const worker = new Worker(name, async () => await gate, { connection });
    try {
      const first = await queue.add('d', {}, { deduplication: { id: 'dedup-1', keepLastIfActive: true } });
      for (let i = 0; i < 100 && !(await first.isActive()); i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(await first.isActive()).toBe(true);
      await queue.add('d', {}, { deduplication: { id: 'dedup-1', keepLastIfActive: true } });
      const next = `${prefix()}:dn:dedup-1`;
      // Fixture control: the deferred job is a hash outside the indexes.
      expect(await redis.type(next)).toBe('hash');

      await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();

      expect(await redis.type(next)).toBe('hash');
    } finally {
      release();
      await worker.close();
    }
  });

  /**
   * Why the cleanup DROPS a deferred deduplication job with its orphan instead of re-adding it: BullMQ's own
   * removal of the job it waited for drops it too (`removeJob` deletes `dn:<id>`), and creating a job from
   * `dn:` is BullMQ-internal code (`moveToFinished`: a new id, the `de:` key, a flow parent, the queue it
   * enters) that differs between 5.72 and 5.81. Pinned on every BullMQ under test.
   */
  it('BullMQ drops a deferred deduplication job when the job it waits for is removed', async () => {
    const { hostname, port } = new URL(url as string);
    const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // The lock is not renewed, so the active job can be removed once it lapses.
    const worker = new Worker(name, async () => await gate, {
      connection,
      skipLockRenewal: true,
      skipStalledCheck: true,
      lockDuration: 200,
    });
    try {
      const first = await queue.add('d', {}, { deduplication: { id: 'dedup-r', keepLastIfActive: true } });
      for (let i = 0; i < 100 && !(await first.isActive()); i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      await queue.add('d', { last: true }, { deduplication: { id: 'dedup-r', keepLastIfActive: true } });
      const next = `${prefix()}:dn:dedup-r`;
      // Fixture control: the deferred job exists, and the first one is active without a lock.
      expect(await redis.type(next)).toBe('hash');
      for (let i = 0; i < 100 && (await redis.exists(`${prefix()}:${first.id}:lock`)) === 1; i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      expect(await first.isActive()).toBe(true);
      await first.remove();
      expect(await redis.exists(next, `${prefix()}:de:dedup-r`)).toBe(0);
      expect(await queue.getJobCounts('wait', 'active', 'delayed', 'prioritized')).toEqual({
        wait: 0,
        active: 0,
        delayed: 0,
        prioritized: 0,
      });
    } finally {
      release();
      await worker.close();
    }
  });

  /**
   * A job in EACH status index with an old `timestamp` and no grace: only the
   * index holds it. Two paths: the index is visible to the snapshot (the job does not become a
   * candidate) and the index appeared after the snapshot (the check in the script holds it).
   * The old "all states" test was green because of the grace: the jobs were fresh.
   */
  describe('a job in each status index is alive even without grace', () => {
    const place = async (key: string, kind: 'zset' | 'list' | 'set', id: string) => {
      if (kind === 'zset') {
        await redis.zadd(key, 1, id);
      } else if (kind === 'list') {
        await redis.rpush(key, id);
      } else {
        await redis.sadd(key, id);
      }
    };

    it('the sample did not degenerate: as many indexes as BullMQ 5 has', () => {
      expect(INDEXES).toHaveLength(9);
    });

    it.each(INDEXES)('%s (%s) — in the snapshot', async (status, kind) => {
      await orphan('held');
      await orphan('lost');
      await place(`${prefix()}:${status}`, kind, 'held');
      const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();
      // The snapshot ruled the job out before the script: it did not become a candidate (alive is the script's count).
      // The stalled set is not part of the snapshot — only the script holds it.
      expect(report).toMatchObject({ deleted: 1, kept: { alive: status === 'stalled' ? 1 : 0 } });
      await expect(redis.type(`${prefix()}:held`)).resolves.toBe('hash');
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
    });

    it.each(INDEXES)('%s (%s) — after the snapshot, the script holds it', async (status, kind) => {
      await orphan('held');
      await orphan('lost');
      const racing = new Proxy(redis, {
        get(target, property, receiver) {
          if (property === 'pipeline') {
            return () => {
              void place(`${prefix()}:${status}`, kind, 'held');
              return target.pipeline();
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      const report = await new OrphanedJobsCleanup(racing, { queuePrefixes: [prefix()], graceMs: 0 }).run();
      expect(report).toMatchObject({ deleted: 1, kept: { alive: 1 } });
      await expect(redis.type(`${prefix()}:held`)).resolves.toBe('hash');
    });

    /**
     * Real jobs in all the states BullMQ produces — and a cross-check of the
     * vocabulary against what BullMQ really writes: every queue key
     * (from `QueueKeys`) that holds a job id must be a status index
     * of the vocabulary. A new index in BullMQ or a status removed from the vocabulary is
     * red here, not deleted live jobs in production.
     */
    it('real jobs in all states are alive without grace, and the index vocabulary covers all keys holding their ids', async () => {
      const { hostname, port } = new URL(url as string);
      const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
      let open: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        open = resolve;
      });
      const worker = new Worker(
        name,
        async (job) => {
          if (job.name === 'fail') {
            throw new Error('failed');
          }
          if (job.name === 'hold') {
            await gate;
          }
          return 'ok';
        },
        { connection, autorun: false },
      );
      try {
        await queue.add('done', {}, { jobId: 'j-done' });
        await queue.add('fail', {}, { jobId: 'j-failed' });
        await queue.add('hold', {}, { jobId: 'j-active' });
        void worker.run();
        const settled = async (id: string, state: string) => {
          for (let i = 0; i < 250 && (await queue.getJobState(id)) !== state; i += 1) {
            await new Promise((resolve) => setTimeout(resolve, 20));
          }
          expect({ id, state: await queue.getJobState(id) }).toEqual({ id, state });
        };
        await settled('j-done', 'completed');
        await settled('j-failed', 'failed');
        await settled('j-active', 'active');
        await worker.pause(true);
        await queue.add('n', {}, { jobId: 'j-waiting' });
        await queue.add('n', {}, { jobId: 'j-delayed', delay: 600_000 });
        await queue.add('n', {}, { jobId: 'j-prioritized', priority: 3 });
        await flows.add({
          name: 'parent',
          queueName: name,
          opts: { jobId: 'j-parent' },
          children: [{ name: 'child', queueName: name, opts: { jobId: 'j-child', delay: 600_000 } }],
        });
        await queue.pause();
        await queue.add('n', {}, { jobId: 'j-paused' });
        // ids do not match index names: the hash `<prefix>:failed` is the failed index.
        const ids = [
          'done',
          'failed',
          'active',
          'waiting',
          'delayed',
          'prioritized',
          'parent',
          'child',
          'paused',
        ].map((state) => `j-${state}`);

        // Queue keys that hold a job id — by type, as BullMQ writes them.
        const holding: string[] = [];
        for (const suffix of Object.keys(new QueueKeys('bull').getKeys(name))) {
          const key = `${prefix()}:${suffix}`;
          const kind = await redis.type(key);
          const members =
            kind === 'list'
              ? await redis.lrange(key, 0, -1)
              : kind === 'zset'
                ? await redis.zrange(key, 0, '-1')
                : kind === 'set'
                  ? await redis.smembers(key)
                  : [];
          if (members.some((member) => ids.includes(member))) {
            holding.push(suffix);
          }
        }
        // Fixture control: the states really differ — no fewer than seven keys with the id.
        expect(holding.length).toBeGreaterThanOrEqual(7);
        expect(holding.filter((suffix) => !INDEXES.some(([status]) => status === suffix))).toEqual([]);

        const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();

        expect(report.deleted).toBe(0);
        expect(report.scanned).toBe(ids.length);
        for (const id of ids) {
          await expect(redis.type(`${prefix()}:${id}`)).resolves.toBe('hash');
        }
        // The active job finished after the cleanup — its hash was intact.
        open();
        await settled('j-active', 'completed');
      } finally {
        open();
        await worker.close();
      }
    });
  });

  describe('BullMQ version gate', () => {
    it('a queue of an unfamiliar version and without a version is not cleaned and is named; a familiar one in the same run is cleaned', async () => {
      const newer = `${prefix()}-v7`;
      const bare = `${prefix()}-bare`;
      await redis.hset(`${newer}:meta`, 'version', 'bullmq:7.0.0');
      for (const target of [prefix(), newer, bare]) {
        await redis.hset(`${target}:lost`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
      }
      try {
        const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix(), newer, bare] }).run();
        expect(report.unsupportedQueues).toEqual([
          { prefix: newer, version: 'bullmq:7.0.0', reason: expect.stringContaining('major 7') },
          {
            prefix: bare,
            version: null,
            reason: expect.stringContaining('the queue meta has no BullMQ version'),
          },
        ]);
        await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
        await expect(redis.exists(`${newer}:lost`, `${bare}:lost`)).resolves.toBe(2);
        expect(report.deleted).toBe(1);
      } finally {
        await redis.del(`${newer}:meta`, `${newer}:lost`, `${bare}:lost`);
      }
    });

    it('meta is not a hash (WRONGTYPE) — this queue is refused, the next one in the same run is cleaned', async () => {
      const broken = `${prefix()}-broken`;
      await redis.set(`${broken}:meta`, 'not-a-hash');
      await orphan('lost');
      try {
        const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [broken, prefix()] }).run();
        expect(report.unsupportedQueues).toEqual([
          { prefix: broken, version: null, reason: expect.stringContaining('WRONGTYPE') },
        ]);
        expect(report.deleted).toBe(1);
      } finally {
        await redis.del(`${broken}:meta`);
      }
    });

    it("the version of this suite's real queue is supported (otherwise the suite would test the refusal, not the cleanup)", async () => {
      const version = await redis.hget(`${prefix()}:meta`, 'version');
      expect(unsupportedBullmqVersion(version)).toBeNull();
      // A run against another BullMQ really is against it, not against the same latest one.
      expect(version).toBe(BULLMQ_META_VERSION);
    });
  });

  it('a shared budget across several queues: the cap is per run, not per queue', async () => {
    const second = `${prefix()}-second`;
    await sameVersionAs(second);
    for (let i = 0; i < 2; i++) {
      await orphan(`lost${i}`);
      await redis.hset(`${second}:lost${i}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
    }
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix(), second],
      maxJobsPerRun: 3,
    }).run();
    // A per-queue budget would give 2 + 2 = 4; a shared one gives exactly 3.
    expect(report.scanned).toBe(3);
    expect(report.deleted).toBe(3);
    expect(report.truncatedBy).toBe('jobs');
    await redis.del(`${second}:lost0`, `${second}:lost1`, `${second}:meta`);
  });

  it('dryRun: a report of orphans, nothing deleted; the orphan share is by those found', async () => {
    await queue.add('live', {}, { jobId: 'a1' });
    await orphan('lost1');
    await redis.rpush(`${prefix()}:lost1:logs`, 'line');

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], dryRun: true }).run();

    expect(report).toMatchObject({ dryRun: true, scanned: 2, orphans: 1, deleted: 0, highOrphanShare: true });
    expect(report.orphanKeys).toEqual([`${prefix()}:lost1`]);
    await expect(redis.exists(`${prefix()}:lost1`, `${prefix()}:lost1:logs`)).resolves.toBe(2);

    const real = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    expect(real).toMatchObject({ dryRun: false, orphans: 1, deleted: 1 });
    await expect(redis.exists(`${prefix()}:lost1`)).resolves.toBe(0);
  });

  it('orphan tails are deleted together with the hash; an orphan under :lock is not deleted; tails of a live job are not touched', async () => {
    const key = `${prefix()}:lost1`;
    await orphan('lost1');
    await redis.rpush(`${key}:logs`, 'line');
    await redis.sadd(`${key}:dependencies`, `${prefix()}:child`);
    await redis.hset(`${key}:processed`, 'child', '1');
    await redis.hset(`${key}:failed`, 'child', 'boom');
    await redis.zadd(`${key}:unsuccessful`, 1, 'child');
    // A second "orphan" with a live lock: a worker holds it — neither the hash nor the lock is deleted.
    await orphan('locked1');
    await redis.set(`${prefix()}:locked1:lock`, 'token');
    await queue.add('live', {}, { jobId: 'a1' });
    await redis.rpush(`${prefix()}:a1:logs`, 'line');
    // Fixture control: all tails are in place before the run.
    await expect(
      redis.exists(
        `${key}:logs`,
        `${key}:dependencies`,
        `${key}:processed`,
        `${key}:failed`,
        `${key}:unsuccessful`,
      ),
    ).resolves.toBe(5);

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();

    expect(report).toMatchObject({ deleted: 1, kept: { locked: 1 } });
    await expect(
      redis.exists(
        key,
        `${key}:logs`,
        `${key}:dependencies`,
        `${key}:processed`,
        `${key}:failed`,
        `${key}:unsuccessful`,
      ),
    ).resolves.toBe(0);
    await expect(redis.get(`${prefix()}:locked1:lock`)).resolves.toBe('token');
    await expect(redis.type(`${prefix()}:locked1`)).resolves.toBe('hash');
    await expect(redis.exists(`${prefix()}:a1`, `${prefix()}:a1:logs`)).resolves.toBe(2);
  });

  it('log and key sample: a line per orphan, the summary in one line, no more than the cap in the report', async () => {
    for (const id of ['lost1', 'lost2', 'lost3']) {
      await orphan(id);
    }
    const lines: Record<'log' | 'warn' | 'debug', string[]> = { log: [], warn: [], debug: [] };
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      reportKeysLimit: 2,
      logger: {
        log: (message) => lines.log.push(message),
        warn: (message) => lines.warn.push(message),
        debug: (message) => lines.debug.push(message),
      },
    }).run();

    expect(report.deleted).toBe(3);
    expect(report.orphanKeys).toHaveLength(2);
    for (const key of report.orphanKeys) {
      expect([`${prefix()}:lost1`, `${prefix()}:lost2`, `${prefix()}:lost3`]).toContain(key);
    }
    expect(lines.debug).toHaveLength(3);
    expect(lines.log).toHaveLength(1);
    expect(lines.log[0]).toContain('deleted=3');
    expect(lines.warn).toEqual([]);
  });

  /**
   * The membership check and the deletion are one script. The job appears in the index
   * AFTER the snapshot and after the cleanup decided it is a candidate — at the moment
   * the delete pipeline is built. For an index of each type: list, sorted set,
   * set (`stalled` — only the per-job check, it is not in the snapshot).
   */
  it.each([
    ['wait', (key: string, id: string) => redis.rpush(key, id)],
    ['paused', (key: string, id: string) => redis.rpush(key, id)],
    ['delayed', (key: string, id: string) => redis.zadd(key, 1, id)],
    ['waiting-children', (key: string, id: string) => redis.zadd(key, 1, id)],
    ['stalled', (key: string, id: string) => redis.sadd(key, id)],
  ])(
    'a job that got into %s between the decision and the deletion is not deleted',
    async (status, inject) => {
      await orphan('mover');
      await orphan('lost');
      const racing = new Proxy(redis, {
        get(target, property, receiver) {
          if (property === 'pipeline') {
            return () => {
              void inject(`${prefix()}:${status}`, 'mover');
              return target.pipeline();
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      const report = await new OrphanedJobsCleanup(racing, { queuePrefixes: [prefix()] }).run();
      // The sample did not degenerate: a real orphan next to it was deleted.
      expect(report.deleted).toBe(1);
      expect(report.kept.alive).toBe(1);
      await expect(redis.type(`${prefix()}:mover`)).resolves.toBe('hash');
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
    },
  );

  it('a real BullMQ job added after the snapshot is not deleted even without grace', async () => {
    // Grace is off: otherwise it would hold the fresh job, and the index check would not be tested.
    await orphan('lost');
    let added = false;
    const racing = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'scan' && !added) {
          return async (...args: Parameters<Redis['scan']>) => {
            added = true;
            await queue.add('fresh', {}, { jobId: 'fresh' });
            return await target.scan(...args);
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const report = await new OrphanedJobsCleanup(racing, { queuePrefixes: [prefix()], graceMs: 0 }).run();
    expect(added).toBe(true);
    expect(report.deleted).toBe(1);
    expect(report.kept.alive).toBe(1);
    await expect(redis.type(`${prefix()}:fresh`)).resolves.toBe('hash');
  });

  it('an index of an unexpected type means "could not check", the hash is not deleted', async () => {
    await orphan('lost');
    await redis.set(`${prefix()}:stalled`, 'not-a-set');
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    expect(report.deleted).toBe(0);
    expect(report.kept.unverifiable).toBe(1);
    await expect(redis.type(`${prefix()}:lost`)).resolves.toBe('hash');
  });

  it('grace by timestamp: younger and from the future stay, older is deleted, not a number stays', async () => {
    const now = Date.now();
    await orphan('young', { timestamp: String(now - 50_000) });
    await orphan('future', { timestamp: String(now + 60_000) });
    await orphan('old', { timestamp: String(now - 70_000) });
    await orphan('garbled', { timestamp: 'abc' });

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 60_000 }).run();

    expect(report.deleted).toBe(1);
    expect(report.kept).toMatchObject({ young: 2, unknownAge: 1 });
    await expect(redis.exists(`${prefix()}:old`)).resolves.toBe(0);
    await expect(
      redis.exists(`${prefix()}:young`, `${prefix()}:future`, `${prefix()}:garbled`),
    ).resolves.toBe(3);
  });

  /**
   * Positive shape: a hash with `timestamp` is deleted only if it also has the
   * fields BullMQ writes in the same HMSET. The fixture contains both shapes:
   * without any of the fields it stays, with the fields it is deleted.
   */
  it.each(['name', 'opts'] as const)(
    'a hash with timestamp but without the %s field is not a job, not deleted',
    async (field) => {
      const { [field]: _dropped, ...rest } = JOB_SHAPE;
      await redis.hset(`${prefix()}:foreign`, { ...rest, timestamp: String(Date.now() - 600_000) });
      await orphan('lost');
      const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();
      expect(report.kept.notJob).toBe(1);
      expect(report.deleted).toBe(1);
      await expect(redis.type(`${prefix()}:foreign`)).resolves.toBe('hash');
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
    },
  );

  /**
   * A hash without `timestamp` is usually a late write into a deleted job, but an
   * internal hash of a future BullMQ version with an unfamiliar name looks the same. Deleting
   * right away would mean "could not determine = deleted"; it is deleted on the second observation.
   */
  describe('a hash without timestamp — only with the deleteUntimestamped option and on a repeated observation', () => {
    const clocked = (
      clock: { now: number },
      extra: { deleteUntimestamped?: boolean } = { deleteUntimestamped: true },
    ) =>
      new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        graceMs: 60_000,
        ...extra,
        now: () => clock.now,
      });

    it('by default it is never deleted: neither after the grace nor on the tenth observation', async () => {
      await redis.hset(`${prefix()}:late-write`, 'progress', '50');
      const clock = { now: Date.now() };
      // The option is not set — the default behaviour.
      const cleanup = clocked(clock, {});
      for (let run = 0; run < 10; run += 1) {
        const report = await cleanup.run();
        expect(report).toMatchObject({ deleted: 0, kept: { untimestamped: 1 } });
        clock.now += 120_000;
      }
      await expect(redis.exists(`${prefix()}:late-write`)).resolves.toBe(1);
    });

    it('the first run keeps it, the second one no earlier than the grace deletes it', async () => {
      await redis.hset(`${prefix()}:late-write`, 'progress', '50');
      const clock = { now: Date.now() };
      const cleanup = clocked(clock);

      const first = await cleanup.run();
      expect(first).toMatchObject({ deleted: 0, kept: { untimestamped: 1 } });
      await expect(redis.exists(`${prefix()}:late-write`)).resolves.toBe(1);

      clock.now += 30_000;
      const early = await cleanup.run();
      expect(early).toMatchObject({ deleted: 0, kept: { untimestamped: 1 } });

      clock.now += 30_000;
      const confirmed = await cleanup.run();
      expect(confirmed.deleted).toBe(1);
      await expect(redis.exists(`${prefix()}:late-write`)).resolves.toBe(0);
    });

    it('another cleanup instance (a process restart) starts the observation anew', async () => {
      await redis.hset(`${prefix()}:late-write`, 'progress', '50');
      const clock = { now: Date.now() };
      await clocked(clock).run();
      clock.now += 120_000;

      const restarted = await clocked(clock).run();
      expect(restarted).toMatchObject({ deleted: 0, kept: { untimestamped: 1 } });
    });

    it('between observations the hash got into an index — "alive", the observation is forgotten', async () => {
      await redis.hset(`${prefix()}:late-write`, 'progress', '50');
      const clock = { now: Date.now() };
      const cleanup = clocked(clock);
      await cleanup.run();
      await redis.zadd(`${prefix()}:completed`, 1, 'late-write');
      clock.now += 120_000;

      const second = await cleanup.run();
      expect(second.deleted).toBe(0);
      await redis.zrem(`${prefix()}:completed`, 'late-write');
      clock.now += 120_000;
      // An orphan again: the observation starts anew instead of continuing the previous one.
      const third = await cleanup.run();
      expect(third).toMatchObject({ deleted: 0, kept: { untimestamped: 1 } });
    });
  });

  it('the default grace is a minute: a thirty-second-old hash is not deleted', async () => {
    await orphan('recent', { timestamp: String(Date.now() - 30_000) });
    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();
    expect(report.kept.young).toBe(1);
    await expect(redis.exists(`${prefix()}:recent`)).resolves.toBe(1);
  });

  it('a hash whose id a deferred deduplication job (dn:<id>.jid) is waiting for is not deleted', async () => {
    await orphan('awaited', { deid: 'd1' });
    await redis.hset(`${prefix()}:dn:d1`, { name: 'n', data: '{}', opts: '{}', jid: 'awaited' });
    await orphan('lost', { deid: 'd2' });
    await redis.hset(`${prefix()}:dn:d2`, { name: 'n', data: '{}', opts: '{}', jid: 'someone-else' });

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();

    expect(report.deleted).toBe(1);
    expect(report.kept.alive).toBe(1);
    await expect(redis.type(`${prefix()}:awaited`)).resolves.toBe('hash');
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
  });

  it('a deduplication key pointing at a deleted orphan is removed — the deduplication id is free again', async () => {
    await queue.add('live', {}, { jobId: 'z1' });
    await orphan('x1', { deid: 'd1' });
    await redis.set(`${prefix()}:de:d1`, 'x1');
    await redis.hset(`${prefix()}:dn:d1`, { name: 'n', data: '{}', opts: '{}', jid: 'next' });
    await orphan('y1', { deid: 'd2' });
    await redis.set(`${prefix()}:de:d2`, 'z1');
    // Fixture control: while the key points at the orphan, BullMQ deduplicates into it.
    const blocked = await queue.add('n', {}, { deduplication: { id: 'd1' } });
    expect(blocked.id).toBe('x1');

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()] }).run();

    expect(report.deleted).toBe(2);
    await expect(redis.exists(`${prefix()}:de:d1`, `${prefix()}:dn:d1`)).resolves.toBe(0);
    // A foreign deduplication key (pointing at a live job) is untouched.
    await expect(redis.get(`${prefix()}:de:d2`)).resolves.toBe('z1');
    const fresh = await queue.add('n', {}, { deduplication: { id: 'd1' } });
    expect(fresh.id).not.toBe('x1');
    await expect(redis.type(`${prefix()}:${fresh.id}`)).resolves.toBe('hash');
  });

  it('a huge sorted set is not read into the snapshot: its jobs are checked one by one, the orphan is deleted', async () => {
    await queue.addBulk(
      Array.from({ length: 10 }, (_, i) => ({
        name: 'n',
        data: {},
        opts: { jobId: `d${i}`, delay: 600_000 },
      })),
    );
    await orphan('lost');
    const ranged: string[] = [];
    const counted = new Proxy(redis, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver) as unknown;
        if (property === 'zrange') {
          return (key: string, start: number, stop: string) => {
            ranged.push(key);
            return target.zrange(key, start, stop);
          };
        }
        return typeof value === 'function' ? (value as (...a: unknown[]) => unknown).bind(target) : value;
      },
    });

    const report = await new OrphanedJobsCleanup(counted, {
      queuePrefixes: [prefix()],
      maxSnapshotZsetSize: 5,
    }).run();

    expect(ranged).not.toContain(`${prefix()}:delayed`);
    // Control: the snapshot read the other (small) indexes.
    expect(ranged).toContain(`${prefix()}:completed`);
    expect(report.unsnapshottedIndexes).toEqual([`${prefix()}:delayed`]);
    expect(report.deleted).toBe(1);
    expect(report.kept.alive).toBe(10);
    for (let i = 0; i < 10; i++) {
      await expect(redis.type(`${prefix()}:d${i}`)).resolves.toBe('hash');
    }
  });

  it('candidates are checked by a pipeline of scripts: not a single per-job TYPE, one pipeline per batch', async () => {
    for (let i = 0; i < 250; i++) {
      await orphan(`lost${i}`);
    }
    let types = 0;
    let pipelines = 0;
    const counted = new Proxy(redis, {
      get(target, property, receiver) {
        const value = Reflect.get(target, property, receiver) as unknown;
        if (typeof value !== 'function') {
          return value;
        }
        return (...args: unknown[]) => {
          if (property === 'type') {
            types += 1;
          }
          if (property === 'pipeline') {
            pipelines += 1;
          }
          return (value as (...a: unknown[]) => unknown).apply(target, args);
        };
      },
    });
    const report = await new OrphanedJobsCleanup(counted, {
      queuePrefixes: [prefix()],
      batchSize: 100,
    }).run();
    expect(report.deleted).toBe(250);
    expect(types).toBe(0);
    expect(pipelines).toBe(3);
  });

  it('SCAN key cap: the walk stops, truncatedBy = keys', async () => {
    for (let i = 0; i < 10; i++) {
      await orphan(`lost${i}`);
      await redis.rpush(`${prefix()}:lost${i}:logs`, 'line');
    }
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      maxScannedKeysPerRun: 6,
      scanCount: 2,
    }).run();
    expect(report.truncatedBy).toBe('keys');
    expect(report.scannedKeys).toBe(6);
    expect(report.scanned).toBeLessThanOrEqual(6);
    // How many of the six keys are hashes depends on the SCAN order; every hash looked at is an orphan.
    expect(report.deleted).toBe(report.scanned);
    expect(report.deleted).toBeLessThan(10);
  });

  it('duration cap: the walk stops, truncatedBy = time', async () => {
    for (let i = 0; i < 20; i++) {
      await orphan(`lost${i}`);
    }
    let clock = 0;
    const report = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      maxRunMs: 2_500,
      scanCount: 1,
      now: () => {
        clock += 1_000;
        return clock;
      },
    }).run();
    expect(report.truncatedBy).toBe('time');
    expect(report.scanned).toBeLessThan(20);
    expect(await redis.keys(`${prefix()}:lost*`)).not.toHaveLength(0);
  });

  it('run lock: with the lock held there is no cleanup, our own lock is released after the run', async () => {
    await orphan('lost');
    const lockKey = `${prefix()}-cleanup-lock`;
    await redis.set(lockKey, 'other-replica', 'PX', 60_000);

    const locked = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      runLockKey: lockKey,
    }).run();
    expect(locked).toMatchObject({ lockedOut: true, scanned: 0, deleted: 0 });
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
    await expect(redis.get(lockKey)).resolves.toBe('other-replica');

    await redis.del(lockKey);
    const free = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      runLockKey: lockKey,
    }).run();
    expect(free).toMatchObject({ lockedOut: false, deleted: 1 });
    await expect(redis.exists(lockKey)).resolves.toBe(0);
  });

  it('scanClients: the walk goes over them, not over the main client (a cluster — over the masters)', async () => {
    await orphan('lost');
    const noScan = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'scan') {
          return () => Promise.reject(new Error('SCAN through a cluster client would walk a random node'));
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const report = await new OrphanedJobsCleanup(noScan, {
      queuePrefixes: [prefix()],
      scanClients: [redis],
    }).run();
    expect(report.deleted).toBe(1);
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], scanClients: [] })).toThrow(
      'scanClients',
    );
  });

  it('a zero batch or page step is refused in the constructor instead of an endless loop', () => {
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], batchSize: 0 })).toThrow(
      'batchSize',
    );
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], snapshotPage: 0 })).toThrow(
      'snapshotPage',
    );
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: -1 })).toThrow(
      'graceMs',
    );
    expect(
      () =>
        new OrphanedJobsCleanup(redis, {
          queuePrefixes: [prefix()],
          runLockKey: 'k',
          maxRunMs: Number.POSITIVE_INFINITY,
        }),
    ).toThrow('maxRunMs');
  });

  /**
   * LPOS of a missing id walks the whole list: on a million elements that is
   * 15 ms during which Redis answers nobody. The `maxListScan` cap bounds the
   * walk; an id not found in the head of a list longer than the cap means "could not
   * check", not "not in the list". The fixture contains both cases: the same
   * list with a cap above its length — the orphan is deleted.
   */
  it('maxListScan: an orphan with a list longer than the cap stays (unverifiable), with a list within the cap it is deleted', async () => {
    await redis.lpush(`${prefix()}:wait`, ...Array.from({ length: 20 }, (_, i) => `foreign-${i}`));
    await orphan('lost');

    const bounded = await new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      maxListScan: 10,
    }).run();

    expect(bounded.deleted).toBe(0);
    expect(bounded.kept.unverifiable).toBe(1);
    await expect(redis.type(`${prefix()}:lost`)).resolves.toBe('hash');

    const roomy = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], maxListScan: 20 }).run();

    expect(roomy.deleted).toBe(1);
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
  });

  it('maxListScan: a job found in the head of a long list is "alive", not "could not check"', async () => {
    await redis.rpush(`${prefix()}:wait`, ...Array.from({ length: 20 }, (_, i) => `foreign-${i}`));
    await orphan('mover');
    // The job gets into the head of the list after the snapshot — like a new BullMQ job (LPUSH).
    let injected = false;
    const racing = new Proxy(redis, {
      get(target, property, receiver) {
        if (property === 'pipeline' && !injected) {
          return () => {
            injected = true;
            void target.lpush(`${prefix()}:wait`, 'mover');
            return target.pipeline();
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });

    const report = await new OrphanedJobsCleanup(racing, { queuePrefixes: [prefix()], maxListScan: 5 }).run();

    expect(injected).toBe(true);
    expect(report.kept).toMatchObject({ alive: 1, unverifiable: 0 });
    await expect(redis.type(`${prefix()}:mover`)).resolves.toBe('hash');
  });

  /**
   * Check order in the script: sorted sets and sets before lists.
   * A job of a huge `completed` outside the snapshot is a candidate; with the reverse order
   * each would pay an LPOS over the whole `wait`. Measured with MONITOR (it shows the commands a
   * script runs), counting only LPOS on this queue's keys: the server-wide counter of
   * `INFO commandstats` also counts the LPOS of BullMQ in a spec running in parallel. The orphan
   * next to it is the control that the count sees LPOS from the script: it walks the lists, the
   * job from `completed` does not.
   */
  it('a job from a sorted set outside the snapshot is found by ZSCORE without walking the lists', async () => {
    await redis.lpush(`${prefix()}:wait`, ...Array.from({ length: 20 }, (_, i) => `foreign-${i}`));
    await orphan('done1');
    await redis.zadd(`${prefix()}:completed`, Date.now(), 'done1');
    await orphan('lost');
    // A MONITOR connection with an error listener from the start (as ioredis's own \`monitor()\` makes it
    // otherwise): ioredis enters monitor mode a microtask after the server's OK, and lines in the same read
    // before that, or still in flight when the connection closes, are parsed as replies and emitted as
    // connection errors — unhandled, they fail whichever test runs next. Neither can be this test's own
    // commands (sent after the connection monitors, counted up to the marker), so errors count only while
    // measuring and are asserted to be none.
    const monitor = redis.duplicate({ monitor: true, lazyConnect: false });
    const monitorErrors: Error[] = [];
    let measuring = false;
    monitor.on('error', (error: Error) => {
      if (measuring) {
        monitorErrors.push(error);
      }
    });
    await new Promise<void>((resolve) => {
      monitor.once('monitoring', () => resolve());
    });
    measuring = true;
    const lpos: string[] = [];
    const marker = `monitor-end-${prefix()}`;
    let seenMarker: () => void = () => undefined;
    const ended = new Promise<void>((resolve) => {
      seenMarker = resolve;
    });
    monitor.on('monitor', (_time: string, args: string[]) => {
      const [command, key] = args.map(String);
      if (command?.toLowerCase() === 'lpos' && key?.startsWith(`${prefix()}:`)) {
        lpos.push(key);
      } else if (command?.toLowerCase() === 'echo' && key === marker) {
        seenMarker();
      }
    });

    let report: Awaited<ReturnType<OrphanedJobsCleanup['run']>>;
    try {
      report = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        maxSnapshotZsetSize: 0,
      }).run();
      // Everything the run sent reaches MONITOR before the marker sent after it.
      await redis.echo(marker);
      await ended;
    } finally {
      measuring = false;
      monitor.disconnect();
    }

    expect(monitorErrors).toEqual([]);
    // Fixture control: completed really did not get into the snapshot.
    expect(report.unsnapshottedIndexes).toContain(`${prefix()}:completed`);
    expect(report.kept.alive).toBe(1);
    expect(report.deleted).toBe(1);
    // One LPOS — the orphan's over `wait` (active and paused do not exist); none for done1.
    expect(lpos).toEqual([`${prefix()}:wait`]);
    await expect(redis.type(`${prefix()}:done1`)).resolves.toBe('hash');
  });

  /**
   * 0.9.0: the default LPOS cap is finite. The absence of the option does not mean
   * "no cap": on a list longer than the default snapshot (`maxSnapshotListSize`
   * lifted) one script without a cap held Redis for tens of ms (measured in the README).
   * The assertion is about what goes into the script: the MAXLEN argument, not "0" (for Redis
   * that is "the whole list"). An explicit Infinity is the only path to "no cap".
   */
  it('0.9.0: maxListScan defaults to CLEANUP_DEFAULTS.MAX_LIST_SCAN (a million), Infinity only explicitly', async () => {
    expect(CLEANUP_DEFAULTS.MAX_LIST_SCAN).toBe(1_000_000);
    const sent = async (options: { maxListScan?: number }): Promise<string[]> => {
      await orphan(`lost-${randomUUID()}`);
      const listScanArgs: string[] = [];
      const capture = (args: readonly unknown[]) => {
        // [command, sha or script, numKeys, ...KEYS, ...ARGV]; ARGV[6] of checkAndDelete is the LPOS cap.
        const numKeys = Number(args[2]);
        listScanArgs.push(String(args[3 + numKeys + 5]));
      };
      const spying = new Proxy(redis, {
        get(target, property, receiver) {
          if (property === 'pipeline') {
            return () => {
              const pipeline = target.pipeline();
              return new Proxy(pipeline, {
                get(inner, name, innerReceiver) {
                  const value = Reflect.get(inner, name, innerReceiver);
                  if ((name === 'evalsha' || name === 'eval') && typeof value === 'function') {
                    return (...args: unknown[]) => {
                      capture([name, ...args]);
                      return value.apply(inner, args);
                    };
                  }
                  return typeof value === 'function' ? value.bind(inner) : value;
                },
              });
            };
          }
          const value = Reflect.get(target, property, receiver);
          return typeof value === 'function' ? value.bind(target) : value;
        },
      });
      await new OrphanedJobsCleanup(spying, { queuePrefixes: [prefix()], ...options }).run();
      return [...new Set(listScanArgs)];
    };
    expect(await sent({})).toEqual(['1000000']);
    expect(await sent({ maxListScan: Number.POSITIVE_INFINITY })).toEqual([LIST_SCAN_ARG.unbounded]);
    expect(await sent({ maxListScan: 7 })).toEqual(['7']);
  });

  it('maxListScan 0 is refused in the constructor: MAXLEN 0 in Redis means "the whole list"', () => {
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], maxListScan: 0 })).toThrow(
      'maxListScan',
    );
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], maxListScan: 1.5 })).toThrow(
      'maxListScan',
    );
    expect(
      () =>
        new OrphanedJobsCleanup(redis, {
          queuePrefixes: [prefix()],
          maxListScan: Number.POSITIVE_INFINITY,
        }),
    ).not.toThrow();
  });

  /**
   * A flow tree on real BullMQ: the grandchild is completed, a child is completed (the
   * parent has `:processed`), the second child is delayed (the parent has
   * `:dependencies`), the parent waits in waiting-children. BullMQ 5.81 does not create
   * `:children` and `:parent` keys (the link is the `parentKey`/`parent` fields in the
   * child's hash and the parent's `:dependencies`/`:processed`/`:failed`/`:unsuccessful`
   * tails), and every hash of the tree is in a status index. The assertion is about
   * ALL queue keys: the filter makes exactly four hashes of the tree job hash candidates,
   * not a single tail.
   */
  it('flow tree: the queue keys are exactly job hashes and known tails, nothing is deleted even without grace', async () => {
    const { hostname, port } = new URL(url as string);
    const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
    await flows.add({
      name: 'parent',
      queueName: name,
      opts: { jobId: 'parent' },
      children: [
        {
          name: 'child',
          queueName: name,
          opts: { jobId: 'c1' },
          children: [{ name: 'grandchild', queueName: name, opts: { jobId: 'g1' } }],
        },
        { name: 'child', queueName: name, opts: { jobId: 'c2', delay: 600_000 } },
      ],
    });
    const worker = new Worker(name, async () => 'done', { connection });
    try {
      for (let i = 0; i < 250 && (await queue.getJobState('c1')) !== 'completed'; i++) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    } finally {
      await worker.close();
    }
    // Fixture control: the tree is in the required states, the parent tails exist.
    expect(await queue.getJobState('g1')).toBe('completed');
    expect(await queue.getJobState('c1')).toBe('completed');
    expect(await queue.getJobState('c2')).toBe('delayed');
    expect(await queue.getJobState('parent')).toBe('waiting-children');
    await expect(redis.hlen(`${prefix()}:parent:processed`)).resolves.toBe(1);
    await expect(redis.scard(`${prefix()}:parent:dependencies`)).resolves.toBe(1);
    await expect(redis.hlen(`${prefix()}:c1:processed`)).resolves.toBe(1);

    const keys = await redis.keys(`${prefix()}:*`);
    const suffixes = keys.map((key) => key.slice(prefix().length + 1));
    expect(suffixes.filter((suffix) => /:(children|parent)$/.test(suffix))).toEqual([]);
    expect(suffixes.filter((suffix) => OrphanedJobsCleanup.isJobKeySuffix(suffix)).sort()).toEqual([
      'c1',
      'c2',
      'g1',
      'parent',
    ]);

    const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();

    expect(report.deleted).toBe(0);
    expect(report.scanned).toBe(4);
    await expect(redis.exists(...keys)).resolves.toBe(keys.length);
  });

  describe('0.4.0: cursor between runs, Cluster, glob, list cap, snapshot time', () => {
    const live = async (count: number) => {
      for (let i = 0; i < count; i += 1) {
        await redis.hset(`${prefix()}:live-${i}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
        await redis.zadd(`${prefix()}:completed`, i, `live-${i}`);
      }
    };

    it('key cap smaller than the key space: runs continue the cursor and clean all orphans within K runs', async () => {
      await live(200);
      for (const id of ['lost-a', 'lost-b', 'lost-c']) {
        await orphan(id);
      }
      const cleanup = new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        maxScannedKeysPerRun: 20,
        scanCount: 10,
      });
      let deleted = 0;
      for (let run = 0; run < 15 && deleted < 3; run += 1) {
        deleted += (await cleanup.run()).deleted;
      }
      expect(deleted).toBe(3);
      await expect(
        redis.exists(`${prefix()}:lost-a`, `${prefix()}:lost-b`, `${prefix()}:lost-c`),
      ).resolves.toBe(0);
      // Control: live jobs are untouched.
      expect(await redis.zcard(`${prefix()}:completed`)).toBe(200);
      await expect(redis.exists(`${prefix()}:live-0`, `${prefix()}:live-199`)).resolves.toBe(2);
    });

    it('a Redis Cluster client without scanClients is refused in the constructor', () => {
      const clusterLike = Object.assign(Object.create(redis) as Redis, { isCluster: true });
      const tagged = `{t}:${prefix()}`;
      expect(() => new OrphanedJobsCleanup(clusterLike, { queuePrefixes: [tagged] })).toThrow('scanClients');
      expect(
        () => new OrphanedJobsCleanup(clusterLike, { queuePrefixes: [tagged], scanClients: [redis] }),
      ).not.toThrow();
    });

    /** Without a tag the queue's keys are in different slots: every run would report the queue unsupported. */
    it('in a cluster a queue prefix without a hash tag is refused in the constructor', () => {
      const clusterLike = Object.assign(Object.create(redis) as Redis, { isCluster: true });
      expect(
        () =>
          new OrphanedJobsCleanup(clusterLike, {
            queuePrefixes: [`{t}:${prefix()}`, prefix()],
            scanClients: [redis],
          }),
      ).toThrow(`hash tag {…} (BullMQ's own scripts need it too): ${prefix()}`);
      expect(
        () =>
          new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], cluster: true, scanClients: [redis] }),
      ).toThrow('hash tag');
      expect(
        () =>
          new OrphanedJobsCleanup(clusterLike, {
            queuePrefixes: [prefix()],
            cluster: false,
            scanClients: [redis],
          }),
      ).not.toThrow();
      expect(
        () => new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], runLockKey: 'lock}x' }),
      ).toThrow('runLockKey');
    });

    it('glob metacharacters in the prefix are literal: an orphan of queue "q[1]" is found', async () => {
      const odd = `${prefix()}[1]`;
      await sameVersionAs(odd);
      await redis.hset(`${odd}:lost`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
      const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [odd] }).run();
      expect(report.deleted).toBe(1);
      await expect(redis.exists(`${odd}:lost`)).resolves.toBe(0);
      await redis.del(`${odd}:meta`);
    });

    it('maxSnapshotListSize: with a longer list the queue is not cleaned and is named; within the cap it is cleaned', async () => {
      for (let i = 0; i < 5; i += 1) {
        await redis.rpush(`${prefix()}:wait`, `w-${i}`);
      }
      await orphan('lost');
      const capped = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        maxSnapshotListSize: 3,
      }).run();
      expect(capped.deleted).toBe(0);
      expect(capped.unsnapshottedIndexes).toContain(`${prefix()}:wait`);
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
      const roomy = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        maxSnapshotListSize: 10,
      }).run();
      expect(roomy.deleted).toBe(1);
    });

    it('time ran out during the snapshot — the queue is not cleaned, truncatedBy = time', async () => {
      for (let i = 0; i < 6; i += 1) {
        await redis.rpush(`${prefix()}:wait`, `w-${i}`);
      }
      await orphan('lost');
      let clock = 0;
      const report = await new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        snapshotPage: 1,
        maxRunMs: 3_000,
        now: () => {
          clock += 1_000;
          return clock;
        },
      }).run();
      expect(report.truncatedBy).toBe('time');
      expect(report.deleted).toBe(0);
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
    });
  });

  /**
   * BullMQ forbids `:` in a queue name but not in a prefix: a queue `x` with
   * prefix `bull:<name>` lives in keys `bull:<name>:x:*` — inside the key space of
   * the cleaned queue. Its jobs are not in the cleaned queue's indexes, and the cleanup saw
   * orphans in them: a live job was deleted within one run, `x:meta` on the second
   * observation. Grace is off: the jobs are fresh, and it would hold them instead of the check.
   */
  describe('nested queue prefix', () => {
    const connection = () => {
      const { hostname, port } = new URL(url as string);
      return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
    };

    it('a queue with a prefix inside the cleaned one: its keys are untouched, the cleaned queue is refused with a reason', async () => {
      const nested = new Queue('x', { connection: connection(), prefix: prefix() });
      try {
        await nested.waitUntilReady();
        await nested.add('n', {}, { jobId: 'live-1' });
        await nested.add('n', {}, { jobId: 'live-2', delay: 600_000 });
        await orphan('lost');
        const before = (await redis.keys(`${prefix()}:x:*`)).sort();
        // Fixture control: the nested queue really lies inside.
        expect(before).toEqual(expect.arrayContaining([`${prefix()}:x:live-1`, `${prefix()}:x:meta`]));

        const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 });
        const first = await cleanup.run();
        const second = await cleanup.run();

        expect((await redis.keys(`${prefix()}:x:*`)).sort()).toEqual(before);
        expect(first.deleted + second.deleted).toBe(0);
        expect(first.unsupportedQueues).toEqual([
          {
            prefix: prefix(),
            version: BULLMQ_META_VERSION,
            reason: expect.stringContaining(`${prefix()}:x`),
          },
        ]);
        // The refusal is for the whole queue: even its own orphan waits until the nested one is moved out of the key space.
        await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
      } finally {
        await nested.obliterate({ force: true });
        await nested.close();
      }
    });

    it('a nested queue job whose meta the walk did not see (the walk was truncated) is not deleted by the check in the script', async () => {
      const shallow = new Queue('x', { connection: connection(), prefix: prefix() });
      // One segment deeper: the suffix `a:b:live-3` has the same shape as a jobId like `<uuid>::<p>`.
      const deep = new Queue('b', { connection: connection(), prefix: `${prefix()}:a` });
      try {
        await shallow.add('n', {}, { jobId: 'live-1' });
        await deep.add('n', {}, { jobId: 'live-3' });
        // The shallow queue has no meta — the `id` counter remains, written by every add.
        await redis.del(`${prefix()}:x:meta`);
        await orphan('lost');
        const keys = [`${prefix()}:x:live-1`, `${prefix()}:a:b:live-3`, `${prefix()}:lost`];
        // The walk yields only hashes — it "did not reach" the meta of the nested queues.
        const partial = { scan: async () => ['0', keys] as [string, string[]] };

        const report = await new OrphanedJobsCleanup(redis, {
          queuePrefixes: [prefix()],
          graceMs: 0,
          scanClients: [partial],
        }).run();

        expect(report.kept).toMatchObject({ nested: 2 });
        // The sample did not degenerate: a real orphan of the cleaned queue was deleted.
        expect(report.deleted).toBe(1);
        await expect(redis.exists(`${prefix()}:x:live-1`, `${prefix()}:a:b:live-3`)).resolves.toBe(2);
        await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
      } finally {
        for (const queue of [shallow, deep]) {
          await queue.obliterate({ force: true });
          await queue.close();
        }
      }
    });
  });

  it('an empty queue list is a refusal, not a cleanup of all of Redis', () => {
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [] })).toThrow('empty');
    expect(() => new OrphanedJobsCleanup(redis, { queuePrefixes: [' '] })).toThrow('empty');
  });
});

/**
 * Without Redis: yielding to the event loop. The fake answers with already resolved
 * promises — that is how replies sitting in the socket buffer behave — and without
 * `setImmediate` the walk would never give up the loop. Measured by the number of macrotasks
 * that managed to run (a recursive setImmediate counter), not by clocks: the number
 * of ticks does not depend on the machine's speed.
 */
describe('OrphanedJobsCleanup: yielding to the event loop', () => {
  it('the SCAN walk gives up the event loop between batches', async () => {
    const pages = 50;
    const fake = {
      scan: async (cursor: string) => {
        const next = Number(cursor) + 1;
        return [next >= pages ? '0' : String(next), [`bull:q:${cursor}:lock`]] as [string, string[]];
      },
      lrange: async () => [],
      zrange: async () => [],
      zcard: async () => 0,
      llen: async () => 0,
      eval: async (script: string) => (script === CLEANUP_SCRIPTS.readQueueVersion ? 'bullmq:5.81.3' : 0),
      pipeline: () => {
        throw new Error('no candidates — the pipeline is not needed');
      },
    };
    let ticks = 0;
    let running = true;
    const tick = () => {
      if (running) {
        ticks += 1;
        setImmediate(tick);
      }
    };
    setImmediate(tick);
    const report = await new OrphanedJobsCleanup(fake, { queuePrefixes: ['bull:q'] }).run();
    running = false;
    // The sample did not degenerate: the walk really went through all pages.
    expect(report.truncatedBy).toBeNull();
    expect(ticks).toBeGreaterThanOrEqual(pages - 1);
  });
});

describe('OrphanedJobsCleanup.isJobKeySuffix', () => {
  it.each([
    ['123', true],
    ['uuid::project', true],
    ['wait', false],
    ['waiting-children', false],
    ['meta', false],
    ['1:lock', false],
    ['uuid::p:logs', false],
    ['repeat:abc', false],
    ['metrics:completed', false],
    ['dn:dedup-1', false],
    ['1:unsuccessful', false],
    // A key space with an empty segment — BullMQ 6 relay with the queue prefix.
    [':relay:{ns}:layout', false],
    [':relay:{ns}:node-1:node', false],
    [':a:b', false],
    ['', false],
  ])('%s → %s', (suffix, expected) => {
    expect(OrphanedJobsCleanup.isJobKeySuffix(suffix)).toBe(expected);
  });
});

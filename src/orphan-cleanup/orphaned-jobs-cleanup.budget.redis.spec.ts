import { randomUUID } from 'node:crypto';

import { Queue } from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { OrphanedJobsCleanup } from './orphaned-jobs-cleanup';
import type { CleanupScanner } from './types/cleanup-redis.type';

/**
 * A run cut off by a cap and the one after it: collected candidates are not
 * lost, and walk nodes do not starve. On REAL Redis and BullMQ; the nodes and
 * SCAN pages are deterministic doubles on top of the real SCAN, so that a
 * page boundary does not depend on the layout of the Redis hash table.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

/** Fields storeJob.lua of BullMQ writes into a job hash (besides `timestamp`). */
const JOB_SHAPE = { name: 'lost', data: '{}', opts: '{}', delay: '0', priority: '0' };

/**
 * A walk node: the queue keys selected by `owns`, in pages of `size` in
 * alphabetical order; the cursor is the number of the next page. `onScan` — after
 * each page (to move the clock).
 */
const node = (
  redis: Redis,
  owns: (key: string) => boolean,
  size: number,
  onScan: () => void = () => undefined,
): CleanupScanner => ({
  scan: async (cursor, _match, pattern) => {
    const all: string[] = [];
    let real = '0';
    do {
      const [next, keys] = await redis.scan(real, 'MATCH', pattern, 'COUNT', 1_000);
      real = next;
      all.push(...keys);
    } while (real !== '0');
    const mine = all.filter(owns).sort();
    const start = Number(cursor) * size;
    const next = start + size >= mine.length ? '0' : String(Number(cursor) + 1);
    onScan();
    return [next, mine.slice(start, start + size)];
  },
});

describeRedis('OrphanedJobsCleanup: run budget [needs REDIS_TEST_URL]', () => {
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
    await awaitQueueMeta(redis, prefix());
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });

  const orphan = async (jobId: string) => {
    await redis.hset(`${prefix()}:${jobId}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
  };
  /** A double of a live job: a hash older than the grace and its id in `completed`. */
  const live = async (jobId: string) => {
    await orphan(jobId);
    await redis.zadd(`${prefix()}:completed`, 1, jobId);
  };
  const isJob = (key: string) => !key.slice(prefix().length + 1).includes(':') && !key.endsWith(':meta');
  const exists = async (ids: readonly string[]) =>
    Promise.all(ids.map(async (id) => [id, await redis.exists(`${prefix()}:${id}`)] as const));

  /**
   * Time ran out on a SCAN page boundary: the cursor is already saved past the page, and its
   * candidates are not checked. Previously they were skipped until the next full
   * walk (the cursor stepped past them); now they carry over to the next run.
   */
  it('candidates not checked before the time cap are checked by the next run', async () => {
    // Page 1: a-live, a-lost-1, a-lost-2; page 2: b-live, b-lost-1, b-lost-2.
    for (const id of ['a-live', 'b-live']) {
      await live(id);
    }
    const lost = ['a-lost-1', 'a-lost-2', 'b-lost-1', 'b-lost-2'];
    for (const id of lost) {
      await orphan(id);
    }
    let clock = 0;
    let advance = true;
    const scanner = node(redis, isJob, 3, () => {
      if (advance) {
        clock += 60_000;
      }
    });
    const cleanup = new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      maxRunMs: 30_000,
      scanClients: [scanner],
      now: () => clock,
    });

    const first = await cleanup.run();
    expect(first).toMatchObject({ truncatedBy: 'time', deleted: 0, scanned: 3 });

    // Between runs one candidate came alive — it must not be deleted.
    await redis.zadd(`${prefix()}:completed`, 2, 'a-lost-2');
    advance = false;
    const second = await cleanup.run();

    expect(second).toMatchObject({ truncatedBy: null, deleted: 3 });
    expect(await exists(['a-live', 'b-live', ...lost])).toEqual([
      ['a-live', 1],
      ['b-live', 1],
      ['a-lost-1', 0],
      ['a-lost-2', 1],
      ['b-lost-1', 0],
      ['b-lost-2', 0],
    ]);
  });

  /**
   * The cap cut the run off on the SECOND node: previously the next run started from
   * the first node at zero (its cursor was removed as finished), hit
   * the same cap again, and the second node was never walked to the end.
   */
  it('a run cut off on the second node is continued by the next run instead of the first node from zero', async () => {
    for (const id of ['n1-live-1', 'n1-live-2', 'n1-live-3']) {
      await live(id);
    }
    const lost = ['n2-lost-1', 'n2-lost-2', 'n2-lost-3'];
    for (const id of lost) {
      await orphan(id);
    }
    const n1 = node(redis, (key) => isJob(key) && key.includes(':n1-'), 100);
    const n2 = node(redis, (key) => isJob(key) && key.includes(':n2-'), 100);
    const cleanup = new OrphanedJobsCleanup(redis, {
      queuePrefixes: [prefix()],
      maxJobsPerRun: 3,
      scanClients: [n1, n2],
    });
    let deleted = 0;
    for (let run = 0; run < 4; run += 1) {
      deleted += (await cleanup.run()).deleted;
    }
    expect(deleted).toBe(3);
    expect(await exists(lost)).toEqual(lost.map((id) => [id, 0]));
    expect(await redis.zcard(`${prefix()}:completed`)).toBe(3);
    expect(await exists(['n1-live-1', 'n1-live-2', 'n1-live-3'])).toEqual([
      ['n1-live-1', 1],
      ['n1-live-2', 1],
      ['n1-live-3', 1],
    ]);
  });

  it('after all nodes are walked, the walk cycle starts anew: an orphan on the first node is found again', async () => {
    const n1 = node(redis, (key) => isJob(key) && key.includes(':n1-'), 100);
    const n2 = node(redis, (key) => isJob(key) && key.includes(':n2-'), 100);
    const cleanup = new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], scanClients: [n1, n2] });
    await orphan('n1-lost-1');
    expect((await cleanup.run()).deleted).toBe(1);
    await orphan('n1-lost-2');
    expect((await cleanup.run()).deleted).toBe(1);
  });

  /**
   * The class of the finding "an index of the wrong type failed the whole inspector snapshot": in
   * the cleanup the same WRONGTYPE on the index snapshot failed the whole run, and queues
   * after the broken one were never cleaned.
   */
  it('an index of the wrong type — the queue is not cleaned and is named in the report, the following ones are cleaned', async () => {
    const broken = `${prefix()}-broken`;
    const version = await redis.hget(`${prefix()}:meta`, 'version');
    try {
      await redis.hset(`${broken}:meta`, 'version', version as string);
      await redis.set(`${broken}:wait`, 'x');
      await redis.hset(`${broken}:lost`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
      await orphan('lost');
      const report = await new OrphanedJobsCleanup(redis, { queuePrefixes: [broken, prefix()] }).run();
      expect(report.deleted).toBe(1);
      expect(report.unsupportedQueues.map((queue) => queue.prefix)).toEqual([broken]);
      expect(report.unsupportedQueues[0]?.reason).toContain('WRONGTYPE');
      await expect(redis.exists(`${broken}:lost`)).resolves.toBe(1);
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
    } finally {
      await redis.del(`${broken}:meta`, `${broken}:wait`, `${broken}:lost`);
    }
  });
});

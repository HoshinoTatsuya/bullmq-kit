import { randomUUID } from 'node:crypto';

import { Queue } from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { QueueInspector } from './queue-inspector';
import { toPrometheus } from './to-prometheus';

/**
 * The inspector on REAL BullMQ. States that are hard to get honestly
 * (an expired lock of an active job, an overslept delayed one) are laid out in the BullMQ layout
 * by hand — next to the queue's real jobs.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

describeRedis('QueueInspector [needs REDIS_TEST_URL]', () => {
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

  it('index counts, age of the oldest waiting job, delayed overdue, active without a lock, failed increase, orphans', async () => {
    const hour = 3_600_000;
    await queue.add('old', {}, { jobId: 'old', timestamp: Date.now() - hour });
    await queue.add('new', {}, { jobId: 'new' });
    await queue.add('later', {}, { jobId: 'later', delay: 600_000 });
    // A delayed job that should have woken up a minute ago (BullMQ 5 score: wakeAt * 0x1000).
    await redis.hset(`${prefix()}:overdue`, {
      name: 'n',
      data: '{}',
      opts: '{}',
      timestamp: String(Date.now()),
    });
    await redis.zadd(`${prefix()}:delayed`, (Date.now() - 60_000) * 0x1000, 'overdue');
    // An active job without a lock (the lock expired) and an active job with a live lock.
    for (const id of ['stuck', 'held']) {
      await redis.hset(`${prefix()}:${id}`, {
        name: 'n',
        data: '{}',
        opts: '{}',
        timestamp: String(Date.now()),
      });
      await redis.rpush(`${prefix()}:active`, id);
    }
    await redis.set(`${prefix()}:held:lock`, 'token', 'PX', 60_000);
    await redis.hset(`${prefix()}:lost`, {
      name: 'n',
      data: '{}',
      opts: '{}',
      timestamp: String(Date.now() - hour),
    });
    const inspector = new QueueInspector(redis, { queuePrefixes: [prefix()], orphans: true });

    const [first] = await inspector.inspect();

    expect(first).toMatchObject({
      prefix: prefix(),
      counts: { wait: 2, active: 2, delayed: 2, failed: 0, completed: 0 },
      stuckActive: { count: 1, scanned: 2, sample: ['stuck'] },
      failedIncrease: null,
      orphans: 1,
    });
    expect(first?.oldestWaitAgeMs).toBeGreaterThan(hour - 60_000);
    expect(first?.delayedOverdueMs).toBeGreaterThan(50_000);
    expect(first?.delayedOverdueMs).toBeLessThan(120_000);

    await redis.zadd(`${prefix()}:failed`, 1, 'f1', 2, 'f2');
    const [second] = await inspector.inspect();
    expect(second?.failedIncrease).toBe(2);

    const text = toPrometheus([second as NonNullable<typeof second>]);
    expect(text).toContain(`bullmq_queue_jobs{queue="${prefix()}",state="failed"} 2`);
    expect(text).toContain(`bullmq_queue_stuck_active{queue="${prefix()}"} 1`);
    expect(text).toContain(`bullmq_queue_orphans{queue="${prefix()}"} 1`);
    // The orphan is not deleted: the inspector only reads.
    await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(1);
  });

  /**
   * Queue pause: BullMQ 5 moved `wait` to the `paused` list, BullMQ 6
   * leaves jobs in `wait`. By the index counts alone a paused queue
   * on 6 is indistinguishable from a queue without workers (`oldestWaitAgeMs` grows), so
   * the pause flag is a separate field, from `meta` (both versions write it).
   */
  it('pause: the flag from meta on any BullMQ; waiting jobs are in wait (6) or paused (5)', async () => {
    const major = Number(
      (
        require(`${process.env.BULLMQ_UNDER_TEST ?? 'bullmq'}/package.json`) as { version: string }
      ).version.split('.')[0],
    );
    await queue.add('a', {}, { jobId: 'a' });
    const inspector = new QueueInspector(redis, { queuePrefixes: [prefix()] });
    const [running] = await inspector.inspect();
    await queue.pause();
    await queue.add('b', {}, { jobId: 'b' });
    const [paused] = await inspector.inspect();
    await queue.resume();
    const [resumed] = await inspector.inspect();

    expect([running?.paused, paused?.paused, resumed?.paused]).toEqual([false, true, false]);
    expect(paused?.counts).toMatchObject(major >= 6 ? { wait: 2, paused: 0 } : { wait: 0, paused: 2 });
    expect(resumed?.counts).toMatchObject({ wait: 2, paused: 0 });
    const text = toPrometheus([paused as NonNullable<typeof paused>, resumed as NonNullable<typeof resumed>]);
    expect(text).toContain(`bullmq_queue_paused{queue="${prefix()}"} 1`);
    expect(text).toContain(`bullmq_queue_paused{queue="${prefix()}"} 0`);
  });

  /**
   * BullMQ 5 on pause moves waiting jobs to the `paused` list (RENAME wait paused)
   * and puts new ones there too: the age, read only from `wait`, disappeared
   * (`null`) on pause exactly when waiting jobs accumulate.
   */
  it('the age of the oldest waiting job is visible on pause too (BullMQ 5 keeps waiting jobs in paused)', async () => {
    const hour = 3_600_000;
    await queue.add('old', {}, { jobId: 'old', timestamp: Date.now() - hour });
    await queue.pause();
    await queue.add('new', {}, { jobId: 'new' });
    const [health] = await new QueueInspector(redis, { queuePrefixes: [prefix()] }).inspect();
    expect(health?.paused).toBe(true);
    expect((health?.counts.wait ?? 0) + (health?.counts.paused ?? 0)).toBe(2);
    expect(health?.oldestWaitAgeMs).toBeGreaterThan(hour - 60_000);
    expect(health?.oldestWaitAgeMs).toBeLessThan(hour + 60_000);
  });

  /**
   * A worker takes a job with `RPOPLPUSH wait active` — a new one goes to the HEAD of active,
   * the oldest is at the tail. Scanning from the head with active longer than
   * `maxActiveScan` looked only at fresh jobs, not at the stuck old ones.
   */
  it('stuck active jobs are searched from the tail: the oldest get into the scan first', async () => {
    for (const id of ['old-stuck', 'new-1', 'new-2']) {
      await redis.hset(`${prefix()}:${id}`, {
        name: 'n',
        data: '{}',
        opts: '{}',
        timestamp: String(Date.now()),
      });
      await redis.lpush(`${prefix()}:active`, id);
    }
    for (const id of ['new-1', 'new-2']) {
      await redis.set(`${prefix()}:${id}:lock`, 'token', 'PX', 60_000);
    }
    const [health] = await new QueueInspector(redis, {
      queuePrefixes: [prefix()],
      maxActiveScan: 2,
    }).inspect();
    expect(health?.stuckActive).toEqual({ count: 1, scanned: 2, sample: ['old-stuck'] });
  });

  /**
   * An index of a foreign type (a foreign write in the queue key space, a manual edit)
   * failed the whole snapshot with WRONGTYPE — and the metrics of ALL the inspector's queues, not
   * one. Now such a key is named in the report, and the snapshot is collected from the rest.
   */
  it('an index of the wrong type goes to unexpectedTypes, the snapshot and neighbouring queues do not fail', async () => {
    const broken = `${prefix()}-broken`;
    try {
      await redis.set(`${broken}:wait`, 'x');
      await redis.hset(`${broken}:delayed`, 'f', 'v');
      await redis.set(`${broken}:active`, 'x');
      await queue.add('a', {}, { jobId: 'a' });
      const report = await new QueueInspector(redis, { queuePrefixes: [broken, prefix()] }).inspect();
      expect(report.map((item) => item.prefix)).toEqual([broken, prefix()]);
      expect(report[0]).toMatchObject({
        counts: { wait: 0, active: 0, delayed: 0 },
        oldestWaitAgeMs: null,
        delayedOverdueMs: null,
        stuckActive: { count: 0, scanned: 0, sample: [] },
      });
      expect(report[0]?.unexpectedTypes).toEqual([`${broken}:wait`, `${broken}:active`, `${broken}:delayed`]);
      expect(report[1]).toMatchObject({ counts: { wait: 1 }, unexpectedTypes: [] });
      expect(toPrometheus(report)).toContain(`bullmq_queue_unexpected_type_keys{queue="${broken}"} 3`);
    } finally {
      await redis.del(`${broken}:wait`, `${broken}:delayed`, `${broken}:active`);
    }
  });

  it('an empty queue: unknown values are null and not emitted in metrics, counts are zeros', async () => {
    const [health] = await new QueueInspector(redis, { queuePrefixes: [prefix()] }).inspect();
    expect(health).toMatchObject({ oldestWaitAgeMs: null, delayedOverdueMs: null, orphans: null });
    const text = toPrometheus([health as NonNullable<typeof health>]);
    expect(text).not.toContain('oldest_wait_age_seconds');
    expect(text).toContain(`bullmq_queue_jobs{queue="${prefix()}",state="wait"} 0`);
  });

  it('the queue label is escaped per the exposition format', () => {
    const text = toPrometheus([
      {
        prefix: 'a"b\\c',
        counts: {
          wait: 0,
          active: 0,
          paused: 0,
          delayed: 0,
          prioritized: 0,
          'waiting-children': 0,
          completed: 0,
          failed: 0,
        },
        paused: false,
        unexpectedTypes: [],
        stuckActive: { count: 0, scanned: 0, sample: [] },
        oldestWaitAgeMs: null,
        delayedOverdueMs: null,
        failedIncrease: null,
        orphans: null,
      },
    ]);
    expect(text).toContain('queue="a\\"b\\\\c"');
  });

  it('an empty queue list and an invalid cap are refused', () => {
    expect(() => new QueueInspector(redis, { queuePrefixes: [] })).toThrow('empty');
    expect(() => new QueueInspector(redis, { queuePrefixes: ['x'], maxActiveScan: 0 })).toThrow(
      'maxActiveScan',
    );
  });
});

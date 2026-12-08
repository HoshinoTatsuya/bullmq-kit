import { randomUUID } from 'node:crypto';

import { Queue, Worker } from 'bullmq';
import Redis from 'ioredis';
import { LuaScript } from '../lua-script';
import { BULLMQ_SUPPORTED_VERSIONS } from '../orphan-cleanup/constants/bullmq-supported-versions.constant';
import { OrphanedJobsCleanup } from '../orphan-cleanup/orphaned-jobs-cleanup';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { INSPECT_SCRIPTS } from './inspect-scripts.constant';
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
        known: true,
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
        failedNetChange: null,
        failedTotal: null,
        orphans: null,
        orphansNote: null,
      },
    ]);
    expect(text).toContain('queue="a\\"b\\\\c"');
  });

  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };
  const hourAgo = () => String(Date.now() - 3_600_000);

  it('a fresh lifo job does not hide an hour-old backlog: the tail end is read, not only the last job', async () => {
    await queue.add('old', {}, { jobId: 'old-1' });
    await queue.add('old', {}, { jobId: 'old-2' });
    await redis.hset(`${prefix()}:old-1`, 'timestamp', hourAgo());
    await redis.hset(`${prefix()}:old-2`, 'timestamp', hourAgo());
    for (let i = 0; i < 3; i += 1) {
      await queue.add('urgent', {}, { jobId: `lifo-${i}`, lifo: true });
    }
    // BullMQ pushes lifo jobs at the tail, where Workers take from.
    expect(await redis.lindex(`${prefix()}:wait`, -1)).toBe('lifo-2');
    const [health] = await new QueueInspector(redis, { queuePrefixes: [prefix()] }).inspect();
    expect(health?.oldestWaitAgeMs).toBeGreaterThan(3_500_000);
    // Only lifo jobs: the oldest is at the head.
    await queue.drain();
    await queue.add('first', {}, { jobId: 'lifo-old', lifo: true });
    await redis.hset(`${prefix()}:lifo-old`, 'timestamp', hourAgo());
    for (let i = 0; i < 3; i += 1) {
      await queue.add('urgent', {}, { jobId: `lifo-new-${i}`, lifo: true });
    }
    const [lifoOnly] = await new QueueInspector(redis, {
      queuePrefixes: [prefix()],
      maxWaitScan: 1,
    }).inspect();
    expect(lifoOnly?.oldestWaitAgeMs).toBeGreaterThan(3_500_000);
  });

  it('prioritized jobs count: the oldest of every priority level, not only of the top one', async () => {
    await queue.add('top', {}, { jobId: 'top', priority: 1 });
    await queue.add('low', {}, { jobId: 'low-old', priority: 9 });
    await queue.add('low', {}, { jobId: 'low-new', priority: 9 });
    await redis.hset(`${prefix()}:low-old`, 'timestamp', hourAgo());
    const [health] = await new QueueInspector(redis, { queuePrefixes: [prefix()] }).inspect();
    expect(health?.counts.prioritized).toBe(3);
    expect(health?.oldestWaitAgeMs).toBeGreaterThan(3_500_000);
    const [capped] = await new QueueInspector(redis, { queuePrefixes: [prefix()], maxWaitScan: 1 }).inspect();
    expect(capped?.oldestWaitAgeMs).toBeLessThan(60_000);
  });

  const failing = (extra: Record<string, unknown> = {}): Worker =>
    new Worker(
      name,
      async (): Promise<unknown> => {
        throw new Error('boom');
      },
      { connection: connection(), ...extra },
    );
  const failures = async (worker: Worker, count: number) => {
    let seen = 0;
    await new Promise<void>((resolve) => {
      worker.on('failed', () => {
        seen += 1;
        if (seen === count) {
          resolve();
        }
      });
    });
  };

  it('failedIncrease is never negative: removed and retried failed jobs show in failedNetChange only', async () => {
    const worker = failing();
    const failed = failures(worker, 3);
    await queue.addBulk([1, 2, 3].map((i) => ({ name: 'j', data: {}, opts: { jobId: `f${i}` } })));
    await failed;
    await worker.close();
    const inspector = new QueueInspector(redis, { queuePrefixes: [prefix()] });
    const [first] = await inspector.inspect();
    expect(first).toMatchObject({ failedIncrease: null, failedNetChange: null, failedTotal: null });
    await (await queue.getJob('f1'))?.remove();
    await (await queue.getJob('f2'))?.retry('failed');
    const [second] = await inspector.inspect();
    expect(second).toMatchObject({ failedIncrease: 0, failedNetChange: -2 });
  });

  it('with Worker metrics failedIncrease counts failures that retention removed, and failed_total is a counter', async () => {
    const worker = failing({ metrics: { maxDataPoints: 60 } });
    const add = (from: number) =>
      queue.addBulk(
        [0, 1, 2].map((i) => ({
          name: 'j',
          data: {},
          opts: { jobId: `r${from + i}`, removeOnFail: { count: 2 } },
        })),
      );
    const inspector = new QueueInspector(redis, { queuePrefixes: [prefix()] });
    let failed = failures(worker, 3);
    await add(0);
    await failed;
    const [first] = await inspector.inspect();
    failed = failures(worker, 3);
    await add(10);
    await failed;
    await worker.close();
    const [second] = await inspector.inspect();
    expect(second?.counts.failed).toBe(2);
    expect(second).toMatchObject({ failedNetChange: 0, failedIncrease: 3 });
    expect((second?.failedTotal ?? 0) - (first?.failedTotal ?? 0)).toBe(3);
    expect(toPrometheus([second as NonNullable<typeof second>])).toContain(
      `# TYPE bullmq_queue_failed_total counter\nbullmq_queue_failed_total{queue="${prefix()}"} ${second?.failedTotal}`,
    );
  });

  it('a prefix with no keys at all (a typo, a queue kept elsewhere) is not known and emits no job counts', async () => {
    const typo = `${prefix()}-typo`;
    const [health, real] = await new QueueInspector(redis, { queuePrefixes: [typo, prefix()] }).inspect();
    expect(health).toMatchObject({ prefix: typo, known: false });
    expect(real).toMatchObject({ known: true });
    const text = toPrometheus([health as NonNullable<typeof health>, real as NonNullable<typeof real>]);
    expect(text).toContain(`bullmq_queue_known{queue="${typo}"} 0`);
    expect(text).not.toContain(`bullmq_jobs{queue="${typo}"`);
    expect(text).not.toContain(`bullmq_queue_jobs{queue="${typo}"`);
    expect(text).toContain(`bullmq_queue_jobs{queue="${prefix()}",state="wait"} 0`);
  });

  it('orphans of a queue on an unsupported BullMQ version are not "0": null, a note and orphans_measured 0', async () => {
    const newer = BULLMQ_SUPPORTED_VERSIONS.RANGES.map(({ MAX_MINOR }) => MAX_MINOR).at(
      -1,
    ) as readonly number[];
    await redis.hset(`${prefix()}:meta`, 'version', `bullmq:${newer[0]}.${Number(newer[1]) + 1}.0`);
    await redis.hset(`${prefix()}:lost`, { name: 'n', data: '{}', opts: '{}', timestamp: hourAgo() });
    const [health] = await new QueueInspector(redis, {
      queuePrefixes: [prefix()],
      orphans: { logger: { log: () => undefined, warn: () => undefined } },
    }).inspect();
    expect(health?.orphans).toBeNull();
    expect(health?.orphansNote).toMatch(/^not counted: BullMQ .* is newer than the last tested minor/);
    const text = toPrometheus([health as NonNullable<typeof health>]);
    expect(text).toContain(`bullmq_queue_orphans_measured{queue="${prefix()}"} 0`);
    expect(text).not.toContain('bullmq_queue_orphans{');
  });

  it('queues are inspected `concurrency` at a time and orphans counted one at a time, in queue order', async () => {
    const names = Array.from({ length: 6 }, (_, i) => `${prefix()}-${i}`);
    for (const each of names) {
      await redis.hset(
        `${each}:meta`,
        'version',
        (await redis.hget(`${prefix()}:meta`, 'version')) as string,
      );
    }
    let inFlight = 0;
    let peak = 0;
    const run = LuaScript.run.bind(LuaScript);
    jest.spyOn(LuaScript, 'run').mockImplementation(async (client, script, ...args) => {
      const counted = script === INSPECT_SCRIPTS.queueHealth;
      if (counted) {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      try {
        return await run(client, script, ...args);
      } finally {
        if (counted) {
          inFlight -= 1;
        }
      }
    });
    let runs = 0;
    let runPeak = 0;
    const cleanupRun = OrphanedJobsCleanup.prototype.run;
    jest.spyOn(OrphanedJobsCleanup.prototype, 'run').mockImplementation(async function (
      this: OrphanedJobsCleanup,
    ) {
      runs += 1;
      runPeak = Math.max(runPeak, runs);
      await new Promise((resolve) => setTimeout(resolve, 20));
      try {
        return await cleanupRun.call(this);
      } finally {
        runs -= 1;
      }
    });
    const report = await new QueueInspector(redis, {
      queuePrefixes: names,
      concurrency: 3,
      orphans: true,
    }).inspect();
    expect(report.map(({ prefix: each }) => each)).toEqual(names);
    expect(report.map(({ orphans }) => orphans)).toEqual(names.map(() => 0));
    expect(peak).toBe(3);
    expect(runPeak).toBe(1);
    await redis.del(...names.map((each) => `${each}:meta`));
  });

  it('inspectSettled: a failing queue gives its own error, the others their health; inspect() still rejects', async () => {
    const names = [`${prefix()}-a`, `${prefix()}-broken`, `${prefix()}-c`];
    for (const each of names) {
      await redis.hset(
        `${each}:meta`,
        'version',
        (await redis.hget(`${prefix()}:meta`, 'version')) as string,
      );
    }
    const run = LuaScript.run.bind(LuaScript);
    jest.spyOn(LuaScript, 'run').mockImplementation(async (client, script, ...args) => {
      if (script === INSPECT_SCRIPTS.queueHealth && String(args[1]).startsWith(`${prefix()}-broken:`)) {
        throw new Error('Command timed out');
      }
      return await run(client, script, ...args);
    });
    // The orphan count fails for queue c only: its health stays, with the reason in orphansNote.
    const cleanupRun = OrphanedJobsCleanup.prototype.run;
    jest.spyOn(OrphanedJobsCleanup.prototype, 'run').mockImplementation(async function (
      this: OrphanedJobsCleanup,
    ) {
      const own = (this as unknown as { _options: { queuePrefixes: readonly string[] } })._options;
      if (own.queuePrefixes[0] === `${prefix()}-c`) {
        throw new Error('SCAN refused');
      }
      return await cleanupRun.call(this);
    });
    const inspector = new QueueInspector(redis, { queuePrefixes: names, orphans: true });
    // Typed loosely on purpose: the same spec runs against a version without the method, and fails there.
    const settled = await (
      inspector as unknown as {
        inspectSettled: () => Promise<
          Array<{
            prefix: string;
            status: string;
            health?: { orphans: unknown; orphansNote: unknown };
            error?: unknown;
          }>
        >;
      }
    ).inspectSettled();
    expect(settled.map(({ prefix: each, status }) => [each, status])).toEqual([
      [names[0], 'fulfilled'],
      [names[1], 'rejected'],
      [names[2], 'fulfilled'],
    ]);
    expect(String(settled[1]?.error)).toContain('Command timed out');
    expect(settled[0]?.health).toMatchObject({ orphans: 0, orphansNote: null });
    expect(settled[2]?.health).toMatchObject({
      orphans: null,
      orphansNote: expect.stringContaining('SCAN refused'),
    });
    await expect(inspector.inspect()).rejects.toThrow('Command timed out');
    await redis.del(...names.map((each) => `${each}:meta`));
  });

  it('an empty queue list and an invalid cap are refused', () => {
    expect(() => new QueueInspector(redis, { queuePrefixes: [] })).toThrow('empty');
    expect(() => new QueueInspector(redis, { queuePrefixes: ['x'], maxActiveScan: 0 })).toThrow(
      'maxActiveScan',
    );
    for (const field of ['maxWaitScan', 'concurrency', 'orphansConcurrency'] as const) {
      expect(() => new QueueInspector(redis, { queuePrefixes: ['x'], [field]: 0 })).toThrow(field);
    }
    // In a cluster every queue's keys must share a slot.
    expect(() => new QueueInspector(redis, { queuePrefixes: ['{t}:x', 'x'], cluster: true })).toThrow(
      "hash tag {…} (BullMQ's own scripts need it too): x",
    );
    expect(() => new QueueInspector(redis, { queuePrefixes: ['{t}:x'], cluster: true })).not.toThrow();
  });
});

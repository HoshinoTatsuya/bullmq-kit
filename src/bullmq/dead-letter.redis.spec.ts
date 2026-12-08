import { randomUUID } from 'node:crypto';

import { Queue, UnrecoverableError, Worker } from 'bullmq';

import { attachDeadLetter } from './attach-dead-letter';
import type { DeadLetterEntry } from './dead-letter-entry.type';
import type { DeadLetterReplayEntry } from './dead-letter-replay-entry.type';
import { retryDeadLetter } from './retry-dead-letter';

/** Dead-letter queue on REAL BullMQ: only a final failure, a retry from it. */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describeRedis('dead-letter queue [needs REDIS_TEST_URL]', () => {
  let name: string;
  let queue: Queue;
  let dead: Queue<DeadLetterEntry>;
  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };
  beforeEach(() => {
    name = `q-${randomUUID()}`;
    queue = new Queue(name, { connection: connection() });
    dead = new Queue<DeadLetterEntry>(`${name}-dead`, { connection: connection() });
  });
  afterEach(async () => {
    for (const target of [queue, dead]) {
      await target.obliterate({ force: true });
      await target.close();
    }
  });

  const until = async (check: () => Promise<boolean>) => {
    for (let i = 0; i < 300 && !(await check()); i += 1) {
      await sleep(10);
    }
    expect(await check()).toBe(true);
  };

  it('a copy only after a FINAL failure, with the reason and data; a retry from it runs the job', async () => {
    let healthy = false;
    const worker = new Worker(
      name,
      async (job) => {
        if (!healthy) {
          throw job.name === 'fatal'
            ? new UnrecoverableError('corrupt data')
            : new Error(`attempt ${job.attemptsMade + 1}`);
        }
        return 'ok';
      },
      { connection: connection() },
    );
    const detach = attachDeadLetter(worker, dead);
    try {
      await queue.add(
        'retried',
        { n: 1 },
        { jobId: 'retried', attempts: 3, backoff: { type: 'fixed', delay: 10 } },
      );
      await queue.add('fatal', { n: 2 }, { jobId: 'fatal', attempts: 5 });
      await until(async () => (await dead.count()) === 2);
      // Failures of attempts before the last one produced no copies: exactly one per job.
      await sleep(100);
      const entries = (await dead.getJobs(['wait'])).map((job) => job.data);
      expect(entries.map(({ jobId }) => jobId).sort()).toEqual(['fatal', 'retried']);
      const retried = entries.find(({ jobId }) => jobId === 'retried') as DeadLetterEntry;
      expect(retried).toMatchObject({
        queue: name,
        name: 'retried',
        data: { n: 1 },
        failedReason: 'attempt 3',
        attemptsMade: 3,
        opts: { attempts: 3, backoff: { type: 'fixed', delay: 10 } },
      });
      expect(retried.stacktrace.length).toBeGreaterThan(0);
      expect(entries.find(({ jobId }) => jobId === 'fatal')).toMatchObject({ failedReason: 'corrupt data' });

      healthy = true;
      const [first] = await dead.getJobs(['wait']);
      if (first === undefined) {
        throw new Error('the dead-letter queue is empty');
      }
      const outcome = await retryDeadLetter(first, queue);
      expect(outcome).toBe('retried');
      const id = first.data.jobId;
      await until(async () => (await queue.getJobState(id)) === 'completed');
      expect(await dead.count()).toBe(1);
    } finally {
      detach();
      await worker.close();
    }
  });

  it.each([
    ['removeOnFail: true', true],
    ['removeOnFail: { count: 0 }', { count: 0 }],
  ])(
    '%s: the final failure is copied even though BullMQ deleted the job before the event; the retried attempt is not',
    async (_label, removeOnFail) => {
      const worker = new Worker(
        name,
        async (job) => {
          throw new Error(`attempt ${job.attemptsMade + 1}`);
        },
        { connection: connection() },
      );
      let failures = 0;
      worker.on('failed', () => {
        failures += 1;
      });
      const detach = attachDeadLetter(worker, dead);
      try {
        await queue.add('j', { n: 1 }, { jobId: 'j1', attempts: 2, removeOnFail: removeOnFail as never });
        await until(async () => failures === 2 && (await dead.count()) >= 1);
        // The copy of the first (retried) attempt would have its own id (no finishedOn): give it time.
        await sleep(100);
        expect(await queue.getJobState('j1')).toBe('unknown');
        const entries = (await dead.getJobs(['wait'])).map((job) => job.data);
        expect(entries).toHaveLength(1);
        expect(entries[0]).toMatchObject({ jobId: 'j1', failedReason: 'attempt 2', attemptsMade: 2 });
        expect(typeof entries[0]?.failedAt).toBe('number');
      } finally {
        detach();
        await worker.close();
      }
    },
  );

  /** Fails `j1` for good once and waits for its dead-letter entry. */
  const deadLetterOnce = async (): Promise<void> => {
    const worker = new Worker(
      name,
      async () => {
        throw new Error('final');
      },
      { connection: connection() },
    );
    const detach = attachDeadLetter(worker, dead);
    try {
      await queue.add('j', { n: 1 }, { jobId: 'j1' });
      await until(async () => (await dead.count()) === 1);
    } finally {
      detach();
      await worker.close();
    }
  };
  const theEntry = async () => {
    const [entry] = await dead.getJobs(['wait']);
    if (entry === undefined) {
      throw new Error('the dead-letter queue is empty');
    }
    return entry;
  };

  it('a job that exceeded maxStalledCount is copied: BullMQ fails it on the next fetch, with a Worker failed event', async () => {
    let release: () => void = () => undefined;
    const hang = new Promise<void>((resolve) => {
      release = resolve;
    });
    const taken: string[] = [];
    // A takes the job and never renews its lock: the job stalls while A still "runs" it.
    const stuck = new Worker(
      name,
      async (job) => {
        taken.push(String(job.id));
        await hang;
      },
      { connection: connection(), skipLockRenewal: true, skipStalledCheck: true, lockDuration: 300 },
    );
    let checker: Worker | undefined;
    let detach: () => void = () => undefined;
    let ranOnChecker = 0;
    const failedEvents: string[] = [];
    try {
      await queue.add('j', { n: 1 }, { jobId: 'j1', attempts: 3 });
      await until(async () => taken.length === 1);
      // Started only now, so that the stuck Worker is the one that took the job.
      checker = new Worker(
        name,
        async () => {
          ranOnChecker += 1;
        },
        { connection: connection(), stalledInterval: 200, maxStalledCount: 0 },
      );
      checker.on('failed', (_job, error) => failedEvents.push(`${error.name}: ${error.message}`));
      detach = attachDeadLetter(checker, dead);
      // Two stalled checks after the lock expired: the first marks the job, the second moves it.
      for (let i = 0; i < 500 && (await dead.count()) === 0; i += 1) {
        await sleep(20);
      }
      expect(await dead.count()).toBe(1);
    } finally {
      detach();
      release();
      await stuck.close(true);
      await checker?.close();
    }
    // BullMQ 5.72 to 6.7: the stalled checker moves the job back to wait with a deferred failure, and
    // the Worker that fetches it fails it without running it.
    expect({ ranOnChecker, failedEvents, state: await queue.getJobState('j1') }).toEqual({
      ranOnChecker: 0,
      failedEvents: ['UnrecoverableError: job stalled more than allowable limit'],
      state: 'failed',
    });
    expect((await theEntry()).data).toMatchObject({
      jobId: 'j1',
      failedReason: 'job stalled more than allowable limit',
    });
  });

  it('the removal fails once: the next replay of the same entry removes it and requeues nothing', async () => {
    await deadLetterOnce();
    const entry = await theEntry();
    const flaky: DeadLetterReplayEntry = {
      data: entry.data,
      remove: async () => {
        throw new Error('Command timed out');
      },
      updateData: (data) => entry.updateData(data),
    };
    await expect(retryDeadLetter(flaky, queue)).rejects.toThrow('Command timed out');
    expect(await queue.getJobState('j1')).toBe('waiting');
    const again = await dead.getJob(entry.id as string);
    expect(again?.data.replay).toMatchObject({ requeued: 'retried' });
    expect(await retryDeadLetter(again as NonNullable<typeof again>, queue)).toBe('already-retried');
    expect(await dead.count()).toBe(0);
    expect(await queue.getJobState('j1')).toBe('waiting');
    expect(await queue.getWaitingCount()).toBe(1);
  });

  it('cut between the requeue and its record: the next call sees the started replay and does not requeue again', async () => {
    await deadLetterOnce();
    const entry = await theEntry();
    let writes = 0;
    const cut: DeadLetterReplayEntry = {
      data: entry.data,
      remove: () => entry.remove(),
      updateData: async (data) => {
        writes += 1;
        if (writes === 2) {
          throw new Error('Connection is closed.');
        }
        await entry.updateData(data);
      },
    };
    await expect(retryDeadLetter(cut, queue)).rejects.toThrow('Connection is closed.');
    const again = await dead.getJob(entry.id as string);
    expect(again?.data.replay?.startedAt).toEqual(expect.any(Number));
    expect(again?.data.replay?.requeued).toBeUndefined();
    expect(await retryDeadLetter(again as NonNullable<typeof again>, queue)).toBe('already-retried');
    expect(await queue.getWaitingCount()).toBe(1);
    expect(await dead.count()).toBe(0);
  });

  it('the requeued mark is lost and the job then completed and was removed: the next call refuses instead of running it twice', async () => {
    await deadLetterOnce();
    const entry = await theEntry();
    let writes = 0;
    const cut: DeadLetterReplayEntry = {
      data: entry.data,
      remove: () => entry.remove(),
      updateData: async (data) => {
        writes += 1;
        if (writes === 2) {
          throw new Error('Command timed out');
        }
        await entry.updateData(data);
      },
    };
    await expect(retryDeadLetter(cut, queue)).rejects.toThrow('Command timed out');
    // The requeue landed: the job runs, completes and is removed by its retention.
    let runs = 0;
    const worker = new Worker(
      name,
      async () => {
        runs += 1;
      },
      { connection: connection(), removeOnComplete: { count: 0 } },
    );
    try {
      await until(async () => runs === 1 && (await queue.getJobState('j1')) === 'unknown');
    } finally {
      await worker.close();
    }
    const again = await dead.getJob(entry.id as string);
    // Fixture control: only the start of the replay is recorded.
    expect(again?.data.replay?.startedAt).toEqual(expect.any(Number));
    expect(again?.data.replay?.requeued).toBeUndefined();
    await expect(retryDeadLetter(again as NonNullable<typeof again>, queue)).rejects.toThrow(
      'cannot tell whether',
    );
    expect(await queue.getJobState('j1')).toBe('unknown');
    expect(await dead.count()).toBe(1);
    // The operator checked that the job did not run: an explicit choice re-adds it.
    expect(
      await retryDeadLetter(again as NonNullable<typeof again>, queue, { assumeNotRequeued: true }),
    ).toBe('readded');
    expect(await queue.getJobState('j1')).toBe('waiting');
    expect(await dead.count()).toBe(0);
  });

  it('a started replay whose job failed again since is not replayed again: the new failure is another entry', async () => {
    await deadLetterOnce();
    const entry = await theEntry();
    // The first replay started (its record) but its own entry stayed; the job ran and failed again.
    await entry.updateData({ ...entry.data, replay: { startedAt: 1 } });
    const original = await queue.getJob('j1');
    await original?.retry('failed');
    const worker = new Worker(
      name,
      async () => {
        throw new Error('again');
      },
      { connection: connection() },
    );
    try {
      await until(async () => (await queue.getJobState('j1')) === 'failed');
    } finally {
      await worker.close();
    }
    const stale = await dead.getJob(entry.id as string);
    expect(await retryDeadLetter(stale as NonNullable<typeof stale>, queue)).toBe('already-retried');
    expect(await queue.getJobState('j1')).toBe('failed');
  });

  it('an entry recorded as requeued whose job already ran and was removed by retention is not added again', async () => {
    const entry: DeadLetterEntry = {
      queue: name,
      jobId: 'done-and-gone',
      name: 'n',
      data: {},
      opts: {},
      failedReason: 'r',
      stacktrace: [],
      attemptsMade: 1,
      failedAt: 1,
      replay: { startedAt: 1, requeued: 'readded' },
    };
    const job = await dead.add('n', entry, { jobId: 'dl-done' });
    expect(await retryDeadLetter(job, queue)).toBe('already-retried');
    expect(await queue.getJobState('done-and-gone')).toBe('unknown');
    expect(await dead.count()).toBe(0);
  });

  it('inside a Worker processor on the dead-letter queue: the entry is completed by the processor, not removed', async () => {
    await deadLetterOnce();
    const results: string[] = [];
    const deadWorker = new Worker<DeadLetterEntry>(
      dead.name,
      async (entry) => {
        results.push(await retryDeadLetter(entry, queue));
        return 'replayed';
      },
      { connection: connection() },
    );
    try {
      await until(async () => (await dead.getJobCounts('completed')).completed === 1);
    } finally {
      await deadWorker.close();
    }
    expect(results).toEqual(['retried']);
    expect(await queue.getJobState('j1')).toBe('waiting');
    expect(await dead.getJobCounts('wait', 'active', 'failed')).toEqual({ wait: 0, active: 0, failed: 0 });
  });

  it('the original was removed by the retention policy — a retry adds the job anew with the same id', async () => {
    const entry: DeadLetterEntry = {
      queue: name,
      jobId: 'gone',
      name: 'n',
      data: { x: 1 },
      opts: { attempts: 2 },
      failedReason: 'r',
      stacktrace: [],
      attemptsMade: 2,
      failedAt: 1,
    };
    const job = await dead.add('n', entry, { jobId: 'dl-1' });
    expect(await retryDeadLetter(job, queue)).toBe('readded');
    expect(await queue.getJobState('gone')).toBe('waiting');
    expect((await queue.getJob('gone'))?.opts.attempts).toBe(2);
    await expect(
      retryDeadLetter({ data: { ...entry, queue: 'other' }, remove: async () => undefined }, queue),
    ).rejects.toThrow('other');
  });
});

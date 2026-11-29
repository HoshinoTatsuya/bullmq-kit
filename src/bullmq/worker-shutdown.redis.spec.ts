import { randomUUID } from 'node:crypto';

import { Queue, Worker } from 'bullmq';

import { ShutdownDeadlineError } from './shutdown-deadline.error';
import { WorkerShutdown } from './worker-shutdown';

/** Worker shutdown on REAL BullMQ: the order of steps and the deadline. */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describeRedis('WorkerShutdown [needs REDIS_TEST_URL]', () => {
  let name: string;
  let queue: Queue;
  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };
  beforeEach(() => {
    name = `q-${randomUUID()}`;
    queue = new Queue(name, { connection: connection() });
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });

  /**
   * Wait until the PROCESSOR started the job, not until BullMQ moved it to active:
   * BullMQ sets active before calling the processor, and a shutdown started between
   * them honestly hands such a job back — the fixture would be testing a race.
   */
  const untilStarted = async (started: readonly string[], id: string) => {
    for (let i = 0; i < 200 && !started.includes(id); i += 1) {
      await sleep(10);
    }
    expect(started).toContain(id);
  };

  it('a started job makes it before the deadline — drained, new jobs are not taken after the shutdown began', async () => {
    const shutdown = new WorkerShutdown();
    const started: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    // Two slots: without the pause the Worker would take the late job second while the first holds the first slot.
    const worker = new Worker(
      name,
      shutdown.track(async (job) => {
        started.push(String(job.id));
        await gate;
      }),
      { connection: connection(), concurrency: 2 },
    );
    shutdown.attach(worker);
    await queue.add('first', {}, { jobId: 'first' });
    await untilStarted(started, 'first');

    const closing = shutdown.close({ deadlineMs: 10_000 });
    await sleep(100);
    await queue.add('late', {}, { jobId: 'late' });
    await sleep(200);
    release();
    const report = await closing;

    expect(report).toMatchObject({ drained: true, interrupted: [] });
    expect(await queue.getJobState('first')).toBe('completed');
    // The one added after the shutdown began did not run. Whether the Worker,
    // waiting for a job with a blocking call (BullMQ's pause does not cancel it), took it is
    // a race; if it did, it handed it back no more than once (the pause stopped
    // further fetching), without spending an attempt.
    expect(started).toEqual(['first']);
    expect(['', 'late']).toContain(report.handedBack.join(','));
    expect(['delayed', 'waiting']).toContain(await queue.getJobState('late'));
    expect((await queue.getJob('late'))?.attemptsMade).toBe(0);
  });

  /**
   * A job arrives when the shutdown has already begun but the Worker is still fetching
   * (exactly the race of BullMQ's blocking wait): a substituted pause puts it
   * into the queue before the real pause. It must not be run — it is handed back.
   */
  it('a job taken after the shutdown began is not run and is handed back without spending an attempt', async () => {
    const shutdown = new WorkerShutdown();
    const started: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const worker = new Worker(
      name,
      shutdown.track(async (job) => {
        started.push(String(job.id));
        await gate;
      }),
      { connection: connection(), concurrency: 2 },
    );
    shutdown.attach({
      pause: async (doNotWaitActive) => {
        await queue.add('racing', {}, { jobId: 'racing' });
        for (let i = 0; i < 100 && (await queue.getJobState('racing')) === 'waiting'; i += 1) {
          await sleep(10);
        }
        await worker.pause(doNotWaitActive);
      },
      close: (force) => worker.close(force),
    });
    await queue.add('first', {}, { jobId: 'first' });
    await untilStarted(started, 'first');

    const closing = shutdown.close({ deadlineMs: 10_000 });
    await sleep(200);
    release();
    const report = await closing;

    expect(started).toEqual(['first']);
    expect(report.handedBack).toEqual(['racing']);
    expect(['delayed', 'waiting']).toContain(await queue.getJobState('racing'));
    expect((await queue.getJob('racing'))?.attemptsMade).toBe(0);
  });

  it('deadline passed — the job signal is aborted with ShutdownDeadlineError, it is named in the report, close does not wait for it', async () => {
    const shutdown = new WorkerShutdown();
    const started: string[] = [];
    let reason: unknown;
    const worker = new Worker(
      name,
      shutdown.track(
        (job, _token, signal) =>
          new Promise<void>(() => {
            started.push(String(job.id));
            signal.addEventListener('abort', () => {
              reason = signal.reason;
            });
          }),
      ),
      { connection: connection() },
    );
    shutdown.attach(worker);
    await queue.add('stuck', {}, { jobId: 'stuck' });
    await untilStarted(started, 'stuck');

    const report = await shutdown.close({ deadlineMs: 300, abortGraceMs: 50 });

    expect(report).toMatchObject({ drained: false, interrupted: ['stuck'] });
    expect(reason).toBeInstanceOf(ShutdownDeadlineError);
    // A repeated call — the same report, not a second shutdown.
    await expect(shutdown.close({ deadlineMs: 0 })).resolves.toBe(report);
  });

  it('without attach — a refusal with a reason', async () => {
    await expect(new WorkerShutdown().close({ deadlineMs: 0 })).rejects.toThrow('attach');
  });
});

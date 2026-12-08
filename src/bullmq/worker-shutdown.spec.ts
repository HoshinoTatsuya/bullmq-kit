import { DelayedError } from 'bullmq';

import { ShutdownDeadlineError } from './shutdown-deadline.error';
import type { ShutdownableWorker } from './shutdownable-worker.type';
import { WorkerShutdown } from './worker-shutdown';

/**
 * WorkerShutdown without Redis: a failed first step is not cached, and a job the Worker took after
 * the shutdown began that cannot be handed back runs under tracking instead of failing.
 */
const fakeWorker = (failPauses = 0) => {
  const calls: string[] = [];
  let failures = failPauses;
  const worker: ShutdownableWorker = {
    pause: async () => {
      calls.push('pause');
      if (failures > 0) {
        failures -= 1;
        throw new Error('Command timed out');
      }
    },
    close: async (force) => {
      calls.push(`close:${force === true}`);
    },
  };
  return { worker, calls };
};

describe('WorkerShutdown: a failed close is not cached', () => {
  it('the pause rejects once: a second close() pauses again and closes the Worker', async () => {
    const { worker, calls } = fakeWorker(1);
    const shutdown = new WorkerShutdown().attach(worker);
    const processor = shutdown.track(async () => 'ran');
    await expect(shutdown.close({ deadlineMs: 50 })).rejects.toThrow('Command timed out');
    // Between the two calls the Worker still runs: its jobs are not handed back.
    await expect(processor({ id: 'between', moveToDelayed: async () => undefined }, 'token')).resolves.toBe(
      'ran',
    );
    const report = await shutdown.close({ deadlineMs: 50 });
    expect(calls).toEqual(['pause', 'pause', 'close:false']);
    expect(report).toMatchObject({ drained: true, handedBack: [], handBackFailed: [] });
    await expect(shutdown.close({ deadlineMs: 50 })).resolves.toBe(report);
  });

  it('close() before attach(): refused, and after attach a second close() shuts down', async () => {
    const { worker, calls } = fakeWorker();
    const shutdown = new WorkerShutdown();
    await expect(shutdown.close({ deadlineMs: 50 })).rejects.toThrow('no Worker attached');
    shutdown.attach(worker);
    await expect(shutdown.close({ deadlineMs: 50 })).resolves.toMatchObject({ drained: true });
    expect(calls).toEqual(['pause', 'close:false']);
  });

  it('a failure of worker.close itself stays cached: the Worker is already closing', async () => {
    let closes = 0;
    const shutdown = new WorkerShutdown().attach({
      pause: async () => undefined,
      close: async () => {
        closes += 1;
        throw new Error('close failed');
      },
    });
    await expect(shutdown.close({ deadlineMs: 50 })).rejects.toThrow('close failed');
    await expect(shutdown.close({ deadlineMs: 50 })).rejects.toThrow('close failed');
    expect(closes).toBe(1);
  });
});

describe('WorkerShutdown: a job that cannot be handed back', () => {
  it.each([
    [
      'moveToDelayed rejects',
      {
        id: 'b',
        moveToDelayed: async () => {
          throw new Error('Connection is closed.');
        },
      },
      'token',
      'Connection is closed.',
    ],
    ['no token', { id: 'c', moveToDelayed: async () => undefined }, undefined, 'no token'],
    ['no moveToDelayed', { id: 'd' }, 'token', 'no moveToDelayed'],
  ] as const)(
    '%s: it runs under tracking, the drain waits for it, the report names it',
    async (_label, job, token, reason) => {
      const shutdown = new WorkerShutdown().attach(fakeWorker().worker);
      let finish: (value: string) => void = () => undefined;
      const processor = shutdown.track(
        (_job, _token, _signal) =>
          new Promise<string>((resolve) => {
            finish = resolve;
          }),
      );
      // A job in flight keeps the drain open while the late one arrives.
      const closing = shutdown.close({ deadlineMs: 2_000 });
      const late = processor(job, token);
      await new Promise((resolve) => setImmediate(resolve));
      expect(shutdown.inFlight()).toEqual([job.id]);
      finish('ran');
      await expect(late).resolves.toBe('ran');
      const report = await closing;
      expect(report.drained).toBe(true);
      expect(report.handedBack).toEqual([]);
      expect(report.handBackFailed).toEqual([{ id: job.id, reason: expect.stringContaining(reason) }]);
    },
  );

  it('a hand-back that works still throws DelayedError and is listed in handedBack', async () => {
    const shutdown = new WorkerShutdown().attach(fakeWorker().worker);
    const processor = shutdown.track(async () => 'ran');
    const closing = shutdown.close({ deadlineMs: 50 });
    const moved: number[] = [];
    await expect(
      processor({ id: 'e', moveToDelayed: async (timestamp) => void moved.push(timestamp) }, 'token'),
    ).rejects.toBeInstanceOf(DelayedError);
    expect(moved).toHaveLength(1);
    expect((await closing).handedBack).toEqual(['e']);
  });

  it('a job that starts after the deadline passed gets an aborted signal at once', async () => {
    const shutdown = new WorkerShutdown().attach(fakeWorker().worker);
    let release: () => void = () => undefined;
    const processor = shutdown.track(
      async (_job, _token, signal) =>
        new Promise<unknown>((resolve) => {
          if (signal.aborted) {
            resolve(signal.reason);
            return;
          }
          release = () => resolve('not aborted');
          signal.addEventListener('abort', () => resolve(signal.reason), { once: true });
        }),
    );
    const stuck = processor({ id: 'stuck' }, 'token');
    const closing = shutdown.close({ deadlineMs: 10, abortGraceMs: 10 });
    await expect(stuck).resolves.toBeInstanceOf(ShutdownDeadlineError);
    await closing;
    const late = processor({ id: 'late' }, undefined);
    await expect(late).resolves.toBeInstanceOf(ShutdownDeadlineError);
    release();
  });
});

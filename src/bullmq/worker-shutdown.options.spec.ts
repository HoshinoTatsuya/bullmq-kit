import type { ShutdownableWorker } from './shutdownable-worker.type';
import { WorkerShutdown } from './worker-shutdown';

/**
 * Shutdown options are checked BEFORE the first step: Node silently replaces more than 2^31 − 1 ms
 * with 1 ms (TimeoutOverflowWarning), NaN with 1 ms too, and
 * "a deadline in a month" would abort jobs right away. A refusal does not poison `close`:
 * a retry with valid options shuts down.
 */
const TIMER_LIMIT = 2_147_483_647;

const fakeWorker = () => {
  const calls: string[] = [];
  const worker: ShutdownableWorker = {
    pause: async () => {
      calls.push('pause');
    },
    close: async (force) => {
      calls.push(`close:${force === true}`);
    },
  };
  return { worker, calls };
};

describe('WorkerShutdown.close: options', () => {
  it.each([
    ['deadlineMs', { deadlineMs: TIMER_LIMIT + 1 }],
    ['deadlineMs', { deadlineMs: Number.NaN }],
    ['deadlineMs', { deadlineMs: -1 }],
    ['abortGraceMs', { deadlineMs: 1_000, abortGraceMs: TIMER_LIMIT + 1 }],
    ['abortGraceMs', { deadlineMs: 1_000, abortGraceMs: Number.NaN }],
    ['abortGraceMs', { deadlineMs: 1_000, abortGraceMs: -1 }],
    ['handBackDelayMs', { deadlineMs: 1_000, handBackDelayMs: TIMER_LIMIT + 1 }],
    ['handBackDelayMs', { deadlineMs: 1_000, handBackDelayMs: Number.NaN }],
    ['handBackDelayMs', { deadlineMs: 1_000, handBackDelayMs: -1 }],
  ])('%s outside [0, 2^31 − 1] (%o) — refused before pausing the Worker', async (field, options) => {
    const { worker, calls } = fakeWorker();
    const shutdown = new WorkerShutdown().attach(worker);
    await expect(shutdown.close(options)).rejects.toThrow(field);
    expect(calls).toEqual([]);
  });

  it('the boundary 2^31 − 1 is accepted', async () => {
    const { worker, calls } = fakeWorker();
    const shutdown = new WorkerShutdown().attach(worker);
    await expect(
      shutdown.close({ deadlineMs: TIMER_LIMIT, abortGraceMs: TIMER_LIMIT, handBackDelayMs: TIMER_LIMIT }),
    ).resolves.toMatchObject({ drained: true, interrupted: [] });
    expect(calls).toEqual(['pause', 'close:false']);
  });

  it('a refusal over options does not poison close: a retry with valid ones shuts down', async () => {
    const { worker, calls } = fakeWorker();
    const shutdown = new WorkerShutdown().attach(worker);
    await expect(shutdown.close({ deadlineMs: TIMER_LIMIT + 1 })).rejects.toThrow('deadlineMs');
    await expect(shutdown.close({ deadlineMs: 1_000 })).resolves.toMatchObject({ drained: true });
    expect(calls).toEqual(['pause', 'close:false']);
  });

  it('a deadline above the timer limit does not abort a running job after 1 ms', async () => {
    const { worker } = fakeWorker();
    const shutdown = new WorkerShutdown().attach(worker);
    let finish: () => void = () => undefined;
    const job = { id: 'j1' };
    const running = shutdown.track(
      (_job: typeof job, _token, signal) =>
        new Promise<string>((resolve, reject) => {
          finish = () => resolve('done');
          signal.addEventListener('abort', () => reject(signal.reason));
        }),
    )(job);
    const closing = shutdown.close({ deadlineMs: TIMER_LIMIT + 1 }).catch((error: Error) => error.message);
    await new Promise((resolve) => setImmediate(resolve));
    finish();
    await expect(running).resolves.toBe('done');
    await expect(closing).resolves.toContain('deadlineMs');
  });
});

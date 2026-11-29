import { createServer } from 'node:net';

import { HandleTracker } from './handle-tracker';

/**
 * The "a test leaves no resources" gate (no-lingering-handles.setup.ts) is green
 * even when the tracking sees NOTHING. Here we check that it sees what is forbidden (a timer
 * and a server holding the process) and does not see what is allowed (cleared, fired,
 * `unref()`, closed).
 */
describe('HandleTracker', () => {
  it('a live timer with ref is visible with the creation site; cleared, fired and unref ones are not', async () => {
    const tracker = new HandleTracker();
    tracker.start();
    const held = setTimeout(() => undefined, 60_000);
    const unrefed = setTimeout(() => undefined, 60_000).unref();
    clearTimeout(setTimeout(() => undefined, 60_000));
    await new Promise((resolve) => setTimeout(resolve, 1));
    tracker.stop();
    try {
      const alive = tracker.alive();
      expect(alive.map(({ type }) => type)).toEqual(['Timeout']);
      expect(alive[0]?.stack).toContain('handle-tracker.spec.ts');
    } finally {
      clearTimeout(held);
      clearTimeout(unrefed);
    }
    expect(tracker.alive()).toEqual([]);
  });

  it('a listening server is visible, a closed one is not; what was created after stop is not tracked', async () => {
    const tracker = new HandleTracker();
    tracker.start();
    const server = createServer();
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    tracker.stop();
    const late = setTimeout(() => undefined, 60_000);
    try {
      expect(tracker.alive().map(({ type }) => type)).toEqual(['TCPSERVERWRAP']);
    } finally {
      clearTimeout(late);
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    // The close callback comes before libuv has closed the handle (it is still "closing"
    // and holds a ref) — the closing is visible from the next loop turn. That is why the gate waits.
    await new Promise((resolve) => setTimeout(resolve, 1));
    expect(tracker.alive()).toEqual([]);
  });
});

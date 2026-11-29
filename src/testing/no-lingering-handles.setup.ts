import { HandleTracker } from './handle-tracker';

/**
 * A gate for EVERY test: after its `afterEach` no live resources holding the
 * event loop (a timer, a socket, a server) that the test created remain in the
 * process. Otherwise jest notices them only at the end of the run and without a file name:
 * the worker does not exit within 500 ms and is killed with "A worker process has failed to
 * exit gracefully", while the tests are green. Here it is a red test with the creation site.
 *
 * What counts is what was created from the start of the test's `beforeEach` to its `afterEach`.
 * What was created in `beforeAll` lives until `afterAll` and does not count; a resource the
 * test left alive longer than itself counts. That is why the file's shared client
 * connects fully in `beforeAll`: a cluster client, for example, opens a node
 * socket lazily, on the first command to its slot. Closing a socket after
 * `quit()` takes milliseconds, so the check waits up to a second.
 */
const tracker = new HandleTracker();

// First one turn of the loop: the Redis client from `beforeAll` opens its socket in
// process.nextTick, and the chain of jest hooks on promises gets here earlier, so the
// file's shared client would be counted against the test.
beforeEach(async () => {
  await new Promise((resolve) => setImmediate(resolve));
  tracker.start();
});

// Tracking is stopped by a SEPARATE synchronous hook before the check: the timeout timer
// jest sets for every hook would otherwise get into the tracking and be alive during
// the check — a false finding in every test.
afterEach(() => {
  tracker.stop();
});

afterEach(async () => {
  for (let poll = 0; poll < 100 && tracker.alive().length > 0; poll += 1) {
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  const left = tracker.alive();
  if (left.length > 0) {
    throw new Error(
      `the test left resources holding the process (${left.map(({ type }) => type).join(', ')}):\n` +
        left.map(({ type, stack }) => `${type} created at:${stack.replace(/^Error/, '')}`).join('\n\n'),
    );
  }
});

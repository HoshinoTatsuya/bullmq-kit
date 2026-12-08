import type { GroupConcurrency } from './group-concurrency';
import { LineSweeper } from './line-sweeper';

/**
 * The sweeper's own loop, without Redis: a stub `sweepLines` that takes a while, so passes can overlap if
 * the loop lets them. What is asserted is how many passes run at once and whether any runs after `stop()`,
 * not how long anything takes.
 */
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
/** Typed loosely on purpose: the same spec runs against a version without these options, and fails there. */
const opts = (options: Record<string, unknown>) => options as ConstructorParameters<typeof LineSweeper>[1];

const stub = (passMs: number) => {
  const state = { inFlight: 0, peak: 0, calls: 0, afterStop: 0, stopped: false, leases: [] as unknown[] };
  const slots = {
    hasLine: true,
    sweepLines: async (options: { lease?: unknown } = {}) => {
      state.calls += 1;
      state.leases.push(options.lease);
      if (state.stopped) {
        state.afterStop += 1;
      }
      state.inFlight += 1;
      state.peak = Math.max(state.peak, state.inFlight);
      await sleep(passMs);
      state.inFlight -= 1;
      return { groups: 0, woke: 0, expired: 0, cycleDone: true, skipped: false };
    },
  } as unknown as GroupConcurrency;
  return { slots, state };
};

describe('LineSweeper', () => {
  it('stop() then start() during a pass (not awaited): one loop, never two passes at once, nothing after the last stop()', async () => {
    const { slots, state } = stub(40);
    const sweeper = new LineSweeper(slots, { everyMs: 10 });
    sweeper.start();
    while (state.inFlight === 0) {
      await sleep(1);
    }
    // A restart without awaiting stop (a config reload, a leadership flap).
    void sweeper.stop();
    sweeper.start();
    // A second restart in a row changes nothing either.
    void sweeper.stop();
    sweeper.start();
    await sleep(600);
    await sweeper.stop();
    state.stopped = true;
    // Fixture control: the passes did run and overlapping was possible (a pass is 4 times the period).
    expect(state.calls).toBeGreaterThan(3);
    await sleep(200);
    expect({ peak: state.peak, afterStop: state.afterStop }).toEqual({ peak: 1, afterStop: 0 });
  });

  it('stop() resolves only after the pass in flight ended', async () => {
    const { slots, state } = stub(60);
    const sweeper = new LineSweeper(slots, opts({ everyMs: 5, jitter: 0 }));
    sweeper.start();
    while (state.inFlight === 0) {
      await sleep(1);
    }
    await sweeper.stop();
    expect(state.inFlight).toBe(0);
  });

  it('exclusive passes a lease with a token of this sweeper and two periods of TTL; without it, none', async () => {
    const shared = stub(1);
    const exclusive = new LineSweeper(shared.slots, opts({ everyMs: 20, exclusive: true }));
    exclusive.start();
    while (shared.state.calls === 0) {
      await sleep(2);
    }
    await exclusive.stop();
    const [lease] = shared.state.leases as Array<{ token: string; ttlMs: number }>;
    expect(lease?.ttlMs).toBe(40);
    expect(lease?.token).toMatch(/^[0-9a-f-]{36}$/);
    const plain = stub(1);
    const sweeper = new LineSweeper(plain.slots, { everyMs: 20 });
    sweeper.start();
    while (plain.state.calls === 0) {
      await sleep(2);
    }
    await sweeper.stop();
    expect(plain.state.leases[0]).toBeUndefined();
  });

  it('everyMs at the Node timer limit with the default jitter: no delay above the limit, so no pass every millisecond', async () => {
    const { slots, state } = stub(0);
    const delays: number[] = [];
    const realSetTimeout = global.setTimeout;
    jest.spyOn(global, 'setTimeout').mockImplementation(((handler: () => void, ms?: number) => {
      delays.push(ms ?? 0);
      return realSetTimeout(handler, ms);
    }) as typeof setTimeout);
    const random = jest.spyOn(Math, 'random');
    // The first pass at once; every later delay at the top of the spread: everyMs × (1 + 0.196).
    random.mockReturnValueOnce(0);
    random.mockReturnValue(0.99);
    const sweeper = new LineSweeper(slots, { everyMs: 2_147_483_647 });
    sweeper.start();
    await sleep(300);
    await sweeper.stop();
    // Fixture control: the follow-up delay after the first pass was computed.
    expect(delays.filter((ms) => ms > 1_000_000).length).toBeGreaterThan(0);
    expect({ calls: state.calls, longest: Math.max(...delays) }).toEqual({
      calls: 1,
      longest: 2_147_483_647,
    });
  });

  it('a jitter outside [0, 1) is refused', () => {
    const { slots } = stub(1);
    expect(() => new LineSweeper(slots, opts({ jitter: -0.1 }))).toThrow('jitter');
    expect(() => new LineSweeper(slots, opts({ jitter: 1 }))).toThrow('jitter');
    expect(() => new LineSweeper(slots, opts({ jitter: Number.NaN }))).toThrow('jitter');
    expect(() => new LineSweeper(slots, opts({ jitter: 0 }))).not.toThrow();
  });
});

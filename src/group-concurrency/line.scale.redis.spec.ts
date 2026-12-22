import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { LuaScript } from '../lua-script';
import { GroupConcurrency } from './group-concurrency';
import { LINE_SCRIPTS } from './line-scripts.constant';
import { LineSweeper } from './line-sweeper';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * Parking at scale, on a REAL Redis, without BullMQ: long runs of gone entries, wake bursts, sampling and
 * sweeping of many lines. Each waker answers by the contract of `LineOptions.wake` and makes one real
 * round trip, as a promote or a `getJobState` does. Counts of scripts and of wakes in flight are asserted,
 * not durations.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

/** The client with EVALSHA calls counted per script name (LINE_SCRIPTS keys). */
const counting = (redis: Redis) => {
  const names = new Map<string, string>(
    Object.entries(LINE_SCRIPTS).map(([name, script]) => [LuaScript.sha(script), name]),
  );
  const calls = new Map<string, number>();
  const client = new Proxy(redis, {
    get(target, property, receiver) {
      if (property === 'evalsha') {
        return (sha: string, numKeys: number, ...args: (string | number)[]) => {
          const name = names.get(sha) ?? 'other';
          calls.set(name, (calls.get(name) ?? 0) + 1);
          return target.evalsha(sha, numKeys, ...args);
        };
      }
      const value: unknown = Reflect.get(target, property, receiver);
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return { client, calls: (name: string) => calls.get(name) ?? 0 };
};

describeRedis('GroupConcurrency parking at scale [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let probe: Redis;

  beforeAll(async () => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
    probe = new Redis(url as string, { maxRetriesPerRequest: null });
    await probe.ping();
  });
  afterAll(async () => {
    await probe.quit();
    await redis.quit();
  });

  it('2 000 gone entries before a live one: removed in batches with concurrent checks, not one round trip each', async () => {
    const N = 2_000;
    const removed = new Set<string>();
    const answers: string[] = [];
    let inFlight = 0;
    let peak = 0;
    const { client, calls } = counting(redis);
    const slots = new GroupConcurrency(client, {
      prefix: `gs-${randomUUID()}`,
      line: {
        wake: async (ticket, { confirmed }) => {
          inFlight += 1;
          peak = Math.max(peak, inFlight);
          try {
            await probe.exists(ticket);
            if (removed.has(ticket)) {
              return WAKE_OUTCOME.gone;
            }
            // A check of a parked (delayed) job: it is delayed by its line, not moved.
            const outcome = confirmed ? WAKE_OUTCOME.away : WAKE_OUTCOME.woken;
            answers.push(`${ticket}:${outcome}`);
            return outcome;
          } finally {
            inFlight -= 1;
          }
        },
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
      },
    });
    const slot = { limit: 1, ttlMs: MINUTE };
    await slots.claim('g', 'blocker', slot);
    for (let index = 0; index < N; index += 1) {
      await slots.claim('g', `h${index}`, slot, { ticket: `t${index}`, safetyDelayMs: 10 * MINUTE });
      removed.add(`t${index}`);
    }
    await slots.claim('g', 'live', slot, { ticket: 't-live', safetyDelayMs: 10 * MINUTE });
    expect((await slots.line('g')).length).toBe(N + 1);
    const before = calls('unpark') + calls('unparkMany');
    await slots.release('g', 'blocker');
    await slots.wakesSettled();
    const removals = calls('unpark') + calls('unparkMany') - before;
    // The live job behind them was woken (promoted), and every gone entry left the line.
    expect(answers).toContain('t-live:woken');
    expect((await slots.line('g')).length).toBe(1);
    // About N / PRUNE_BATCH scripts plus log2(PRUNE_BATCH) rounds while the look-ahead grows; 0.12.0 made N.
    expect(removals).toBeLessThanOrEqual(Math.ceil(N / 500) + 12);
    expect(peak).toBeGreaterThan(1);
  }, 120_000);

  it('25 lines of 1 000 entitled entries, promoteRetryMs 50: never more than wakeConcurrency calls outstanding, one wake per entry per sweep', async () => {
    const GROUPS = 25;
    const PER_GROUP = 1_000;
    const RETRY_MS = 50;
    let inFlight = 0;
    let peak = 0;
    let wakes = 0;
    let timeouts = 0;
    const slots = new GroupConcurrency(redis, {
      prefix: `gs-${randomUUID()}`,
      line: {
        // Counted from the call to its own settlement: an abandoned call is still outstanding.
        wake: async (ticket) => {
          inFlight += 1;
          wakes += 1;
          peak = Math.max(peak, inFlight);
          // Every 50th call outlives its deadline on any machine: abandoned calls do not depend on speed.
          const slow = wakes % 50 === 0;
          try {
            if (slow) await sleep(3 * RETRY_MS);
            await probe.exists(ticket);
            return WAKE_OUTCOME.woken;
          } finally {
            inFlight -= 1;
          }
        },
        // Short on purpose: the slow calls above outlive it and are abandoned (until 0.12.0 an abandoned
        // call freed its place while it still ran, and this run saw 160 to 190 at once).
        promoteRetryMs: RETRY_MS,
        claimWindowMs: MINUTE,
        onLineEvent: (_group, event) => {
          timeouts += event.kind === 'wake-failed' ? 1 : 0;
        },
      },
    });
    const slot = { limit: 1, ttlMs: MINUTE };
    for (let group = 0; group < GROUPS; group += 1) {
      await slots.claim(`g${group}`, 'blocker', slot);
      await Promise.all(
        Array.from({ length: PER_GROUP }, (_, index) =>
          slots.claim(`g${group}`, `h${index}`, slot, {
            ticket: `t${group}-${index}`,
            safetyDelayMs: MINUTE,
          }),
        ),
      );
    }
    // The limit is raised to Infinity: one admitted claim per group remembers it and wakes its 1 000.
    for (let group = 0; group < GROUPS; group += 1) {
      await slots.claim(`g${group}`, 'raiser', { limit: Number.POSITIVE_INFINITY, ttlMs: MINUTE });
    }
    const claimPeak = peak;
    // The sweep comes while the claims' wakes still wait for their places: every stamp is already due.
    await sleep(2 * RETRY_MS);
    peak = 0;
    wakes = 0;
    const result = await slots.sweepLines({ maxGroups: GROUPS });
    await slots.wakesSettled();
    expect(result.groups).toBe(GROUPS);
    // Fixture control: calls were abandoned, so the old place-freeing had something to free.
    expect(timeouts).toBeGreaterThan(0);
    expect(claimPeak).toBeLessThanOrEqual(64);
    expect(peak).toBeLessThanOrEqual(64);
    // Fixture control: the sweep found most entries due (one confirmed just before it is not due yet).
    expect(wakes).toBeGreaterThan(GROUPS * PER_GROUP * 0.9);
    // A wake still waiting for its place is replaced by the newer one, not queued a second time. The claims'
    // wakes that START before the sweep's script answers are woken again by design (their stamp is older), and
    // how many do depends on the machine; queuing every waiting wake twice gives close to 2 per entry.
    expect(wakes).toBeLessThanOrEqual(GROUPS * PER_GROUP * 1.1);
  }, 300_000);

  it('lineSummary: the oldest head is exact in every call, also outside the sample and past an expired head', async () => {
    const GROUPS = 1_500;
    const prefix = `gs-${randomUUID()}`;
    const slots = new GroupConcurrency(redis, {
      prefix,
      line: { wake: async () => WAKE_OUTCOME.inTransit, promoteRetryMs: 5_000, claimWindowMs: 5 * MINUTE },
    });
    const slot = { limit: 1, ttlMs: 10 * MINUTE };
    for (let start = 0; start < GROUPS; start += 500) {
      await Promise.all(
        Array.from({ length: 500 }, async (_, index) => {
          const group = `t${start + index}`;
          await slots.claim(group, 'running', slot);
          await slots.claim(group, 'parked', slot, { ticket: `x${group}`, safetyDelayMs: 10 * MINUTE });
        }),
      );
    }
    const maxGroups = 100;
    // Groups the first sample (whole ZSCAN pages from the start, up to maxGroups names) does not reach.
    const first = new Set<string>();
    let cursor = '0';
    do {
      const [next, items] = await redis.zscan(`${prefix}~lidx`, cursor, 'COUNT', maxGroups - first.size);
      for (let index = 0; index < items.length; index += 2) {
        first.add(items[index] as string);
      }
      cursor = next;
    } while (cursor !== '0' && first.size < maxGroups);
    const [stuck, expired] = Array.from({ length: GROUPS }, (_, index) => `t${index}`).filter(
      (group) => !first.has(group),
    );
    // Fixture control: such groups exist, so the test can tell an exact source from a sample.
    expect(stuck).toBeDefined();
    expect(expired).toBeDefined();
    const [seconds, micros] = await redis.time();
    const now = Number(seconds) * 1_000 + Math.floor(Number(micros) / 1_000);
    // A head that has waited an hour (a stuck tenant). The entry's sequence is written directly in place of a
    // claim an hour ago; a snapshot of that line runs the scripts' bookkeeping, as any line script does.
    await redis.zadd(`${prefix}~l:${stuck}`, (now - HOUR) * 1_000, 'parked');
    await slots.line(stuck as string);
    // A head two hours old whose entry then expired without being pruned: no longer waiting at all.
    await redis.zadd(`${prefix}~l:${expired}`, (now - 2 * HOUR) * 1_000, 'parked');
    await slots.line(expired as string);
    await redis.zadd(`${prefix}~ld:${expired}`, now - 1, 'parked');
    // Fixture control: the stored heads say two hours and one hour.
    const stored = await redis.zrange(`${prefix}~lh`, 0, 1);
    expect(stored).toEqual([expired, stuck]);
    for (let call = 0; call < 3; call += 1) {
      const summary = await slots.lineSummary({ maxGroups });
      expect(summary.sampled).toBeLessThanOrEqual(2 * maxGroups);
      expect(summary.oldestAgeMs).toBeGreaterThanOrEqual(HOUR);
      expect(summary.oldestAgeMs).toBeLessThan(HOUR + MINUTE);
    }
  }, 120_000);

  it('exclusive sweepers whose pass outlives the lease (slow wakes): both may sweep, an entry is still woken once per promoteRetryMs', async () => {
    const prefix = `gs-${randomUUID()}`;
    const RETRY_MS = 1_000;
    const wakes = new Map<string, number[]>();
    let sweeping = 0;
    let overlap = 0;
    const make = () => {
      const slots = new GroupConcurrency(redis, {
        prefix,
        line: {
          // Each wake takes 300 ms: one sweep call waits for them, so a pass is three times the lease.
          wake: async (ticket) => {
            const [seconds, micros] = await probe.time();
            wakes.set(ticket, [
              ...(wakes.get(ticket) ?? []),
              Number(seconds) * 1_000 + Number(micros) / 1_000,
            ]);
            await sleep(300);
            return WAKE_OUTCOME.inTransit;
          },
          promoteRetryMs: RETRY_MS,
          claimWindowMs: 5 * MINUTE,
        },
      });
      const sweepLines = slots.sweepLines.bind(slots);
      slots.sweepLines = async (options) => {
        sweeping += 1;
        overlap = Math.max(overlap, sweeping);
        try {
          return await sweepLines(options);
        } finally {
          sweeping -= 1;
        }
      };
      return slots;
    };
    const a = make();
    const b = make();
    for (let group = 0; group < 5; group += 1) {
      await a.claim(`g${group}`, 'running', { limit: 1, ttlMs: MINUTE });
      await a.claim(
        `g${group}`,
        'parked',
        { limit: 1, ttlMs: MINUTE },
        { ticket: `t${group}`, safetyDelayMs: MINUTE },
      );
      // The slot frees by expiry: only sweeps hand it off.
      await redis.zadd(`${prefix}:g${group}`, 1, 'running');
    }
    const options = { everyMs: 50, exclusive: true, jitter: 0 } as ConstructorParameters<
      typeof LineSweeper
    >[1];
    const sweepers = [new LineSweeper(a, options), new LineSweeper(b, options)];
    for (const sweeper of sweepers) {
      sweeper.start();
    }
    try {
      await sleep(3_000);
    } finally {
      await Promise.all(sweepers.map((sweeper) => sweeper.stop()));
      await Promise.all([a.wakesSettled(), b.wakesSettled()]);
    }
    // Fixture control: every entry was woken, and the lease did lapse during a pass (two sweeps at once).
    expect(wakes.size).toBe(5);
    expect(overlap).toBe(2);
    for (const times of wakes.values()) {
      for (let index = 1; index < times.length; index += 1) {
        expect((times[index] as number) - (times[index - 1] as number)).toBeGreaterThanOrEqual(RETRY_MS - 5);
      }
    }
  }, 30_000);

  it('exclusive sweepers share one lease per prefix: one sweeps, the other skips, and takes over when it stops', async () => {
    const prefix = `gs-${randomUUID()}`;
    const make = () => {
      const counted = counting(redis);
      const slots = new GroupConcurrency(counted.client, {
        prefix,
        line: { wake: async () => WAKE_OUTCOME.inTransit, promoteRetryMs: 5_000, claimWindowMs: 5 * MINUTE },
      });
      return { slots, pages: () => counted.calls('indexPage') };
    };
    const a = make();
    const b = make();
    await a.slots.claim('g', 'running', { limit: 1, ttlMs: MINUTE });
    await a.slots.claim('g', 'parked', { limit: 1, ttlMs: MINUTE }, { ticket: 't', safetyDelayMs: MINUTE });
    // Typed loosely on purpose: the same spec runs against a version without the option, and fails there.
    const options = { everyMs: 50, exclusive: true } as ConstructorParameters<typeof LineSweeper>[1];
    const sweepers = [new LineSweeper(a.slots, options), new LineSweeper(b.slots, options)];
    for (const sweeper of sweepers) {
      sweeper.start();
    }
    try {
      await sleep(600);
    } finally {
      await Promise.all(sweepers.map((sweeper) => sweeper.stop()));
    }
    const [pagesA, pagesB] = [a.pages(), b.pages()];
    // Fixture control: sweeping happened at all.
    expect(pagesA + pagesB).toBeGreaterThan(3);
    expect(Math.min(pagesA, pagesB)).toBe(0);
    // The lease outlives its holder by at most two periods: the other sweeper then takes over.
    const survivor = new LineSweeper(pagesA === 0 ? a.slots : b.slots, options);
    const survivorPages = pagesA === 0 ? a.pages : b.pages;
    survivor.start();
    try {
      for (let poll = 0; poll < 100 && survivorPages() === 0; poll += 1) {
        await sleep(20);
      }
    } finally {
      await survivor.stop();
    }
    expect(survivorPages()).toBeGreaterThan(0);
  }, 30_000);
});

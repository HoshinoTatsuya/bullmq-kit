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

  it('25 lines of 1 000 entitled entries: a sweep wakes them all, never more than wakeConcurrency at once', async () => {
    const GROUPS = 25;
    const PER_GROUP = 1_000;
    let inFlight = 0;
    let peak = 0;
    let wakes = 0;
    const slots = new GroupConcurrency(redis, {
      prefix: `gs-${randomUUID()}`,
      line: {
        wake: async (ticket) => {
          inFlight += 1;
          wakes += 1;
          peak = Math.max(peak, inFlight);
          try {
            await probe.exists(ticket);
            return WAKE_OUTCOME.woken;
          } finally {
            inFlight -= 1;
          }
        },
        // Long enough that no wake is abandoned under load: an abandoned call frees its place while it
        // still runs (the documented residual), and with 50 ms a busy run saw 67 at once.
        promoteRetryMs: 1_000,
        claimWindowMs: MINUTE,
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
    await slots.wakesSettled();
    const claimPeak = peak;
    // Nobody took a slot: every stamp is older than promoteRetryMs, and a sweep wakes all of them again.
    await sleep(1_100);
    peak = 0;
    wakes = 0;
    const result = await slots.sweepLines({ maxGroups: GROUPS });
    await slots.wakesSettled();
    expect(result.groups).toBe(GROUPS);
    expect(wakes).toBe(GROUPS * PER_GROUP);
    expect(claimPeak).toBeLessThanOrEqual(64);
    expect(peak).toBeLessThanOrEqual(64);
  }, 120_000);

  it('lineSummary rotates through an index larger than maxGroups: a stuck head outside the first sample shows up', async () => {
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
    // A group the first sample (whole ZSCAN pages from the start, up to maxGroups names) does not reach.
    const first = new Set<string>();
    let cursor = '0';
    do {
      const [next, items] = await redis.zscan(`${prefix}~lidx`, cursor, 'COUNT', maxGroups - first.size);
      for (let index = 0; index < items.length; index += 2) {
        first.add(items[index] as string);
      }
      cursor = next;
    } while (cursor !== '0' && first.size < maxGroups);
    const outside = Array.from({ length: GROUPS }, (_, index) => `t${index}`).find(
      (group) => !first.has(group),
    );
    // Fixture control: such a group exists, so the test can tell a rotating sample from a fixed one.
    expect(outside).toBeDefined();
    const [seconds, micros] = await redis.time();
    const now = Number(seconds) * 1_000 + Math.floor(Number(micros) / 1_000);
    // Its head has waited an hour (a stuck tenant).
    await redis.zadd(`${prefix}~l:${outside}`, (now - HOUR) * 1_000, 'parked');
    const ages: number[] = [];
    // A whole picture takes groups / maxGroups calls (15 here); two more for the page sizes ZSCAN picks.
    for (let call = 0; call < GROUPS / maxGroups + 2; call += 1) {
      ages.push((await slots.lineSummary({ maxGroups })).oldestAgeMs ?? 0);
    }
    expect(Math.max(...ages)).toBeGreaterThanOrEqual(HOUR);
  }, 120_000);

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

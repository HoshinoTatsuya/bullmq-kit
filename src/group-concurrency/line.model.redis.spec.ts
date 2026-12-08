import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * The line against a reference model, on a REAL Redis: seeded random sequences of claim, park,
 * release, unpark and limit changes (raised, lowered below the holders, 0, Infinity). After every step
 * the holders, the line order and the entries woken by that step must equal the model's:
 * - I1: the holders are exactly the model's, and the model admits only below the limit;
 * - I2: the entries woken are a prefix of the line, by the number of free slots;
 * - I4: the head keeps its place until it takes a slot or is unparked.
 * No deadline expires during a sequence (long TTLs), so the model needs no clock. The seed of a failing
 * sequence is in the message.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const SEQUENCES = 200;
const STEPS = 50;
const HOLDERS = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
const LIMITS = [0, 1, 2, 3, Number.POSITIVE_INFINITY];
const HOUR = 3_600_000;

/** mulberry32: a small seeded generator, so a failing sequence can be replayed by its seed. */
const generator = (seed: number) => {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4_294_967_296;
  };
};

describeRedis('GroupConcurrency parking against a model [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  it(`${SEQUENCES} random sequences of ${STEPS} steps: holders, line order and wakes equal the model's`, async () => {
    const prefix = `gm-${randomUUID()}`;
    let woken: string[] = [];
    const slots = new GroupConcurrency(redis, {
      prefix,
      line: {
        wake: async (ticket) => {
          woken.push(ticket);
          return WAKE_OUTCOME.woken;
        },
        promoteRetryMs: HOUR,
        claimWindowMs: HOUR,
      },
    });
    let checkedSteps = 0;
    let admissions = 0;
    let refusals = 0;
    let wakes = 0;
    for (let seed = 1; seed <= SEQUENCES; seed += 1) {
      const random = generator(seed);
      const pick = <T>(items: readonly T[]): T => items[Math.floor(random() * items.length)] as T;
      const group = `m${seed}`;
      const holders = new Set<string>();
      let line: string[] = [];
      const stamped = new Set<string>();
      let lastLimit: number | undefined;
      /** The model's hand-off: the first `free` entries not woken yet are woken now, in line order. */
      const handOff = (limit: number | undefined): string[] => {
        if (limit === undefined || line.length === 0) {
          return [];
        }
        const free = Math.min(
          line.length,
          limit === Number.POSITIVE_INFINITY ? line.length : limit - holders.size,
        );
        const now = line.slice(0, Math.max(0, free)).filter((holder) => !stamped.has(holder));
        for (const holder of now) {
          stamped.add(holder);
        }
        return now;
      };
      const leave = (holder: string) => {
        line = line.filter((entry) => entry !== holder);
        stamped.delete(holder);
      };
      const settle = () => {
        if (line.length === 0) {
          lastLimit = undefined;
          stamped.clear();
        }
      };
      for (let step = 0; step < STEPS; step += 1) {
        const holder = pick(HOLDERS);
        const limit = pick(LIMITS);
        const roll = random();
        let expected: string[];
        let action: string;
        woken = [];
        if (roll < 0.35) {
          action = `claim ${holder} limit ${limit}`;
          const lined = line.length > 0;
          if (lined) {
            lastLimit = limit;
          }
          let outcome: string;
          if (holders.has(holder)) {
            outcome = 'held';
          } else {
            const index = line.indexOf(holder);
            const rank = index < 0 ? line.length : index;
            const free = limit === Number.POSITIVE_INFINITY ? rank + 1 : limit - holders.size;
            outcome = rank < free ? 'acquired' : 'limit';
          }
          if (outcome !== 'limit') {
            holders.add(holder);
            leave(holder);
          }
          expected = lined ? handOff(limit) : [];
          settle();
          const result = await slots.claim(group, holder, { limit, ttlMs: HOUR });
          expect(`${action}: ${result.outcome}`).toBe(`${action}: ${outcome}`);
          if (outcome === 'acquired') {
            admissions += 1;
          } else if (outcome === 'limit') {
            refusals += 1;
          }
        } else if (roll < 0.65) {
          // acquireOrPark's steps: a claim that enters the line on a refusal, then the park confirming it.
          action = `claim and park ${holder} limit ${limit}`;
          const lined = line.length > 0;
          if (lined) {
            lastLimit = limit;
          }
          let outcome: string;
          if (holders.has(holder)) {
            outcome = 'held';
          } else {
            const index = line.indexOf(holder);
            const rank = index < 0 ? line.length : index;
            const free = limit === Number.POSITIVE_INFINITY ? rank + 1 : limit - holders.size;
            outcome = rank < free ? 'acquired' : 'limit';
          }
          if (outcome === 'limit') {
            if (!line.includes(holder)) {
              line.push(holder);
            }
            lastLimit = limit;
            expected = handOff(limit);
            stamped.delete(holder);
            expected = expected.concat(handOff(limit));
          } else {
            holders.add(holder);
            leave(holder);
            expected = lined ? handOff(limit) : [];
            settle();
          }
          const result = await slots.claim(
            group,
            holder,
            { limit, ttlMs: HOUR },
            // A ticket names one job: unique per group here, since a ticket waits in one line at a time.
            { ticket: `${group}/${holder}`, safetyDelayMs: HOUR },
          );
          expect(`${action}: ${result.outcome}`).toBe(`${action}: ${outcome}`);
          if (result.seq !== null) {
            const parked = await slots.park(group, holder, { seq: result.seq, limit, safetyDelayMs: HOUR });
            expect(`${action}: position ${parked.position}`).toBe(
              `${action}: position ${line.indexOf(holder)}`,
            );
          }
        } else if (roll < 0.9) {
          action = `release ${holder}`;
          holders.delete(holder);
          expected = handOff(lastLimit);
          settle();
          await slots.release(group, holder);
        } else {
          action = `unpark ${holder}`;
          leave(holder);
          expected = line.length === 0 ? [] : handOff(lastLimit);
          settle();
          await slots.unpark(group, holder);
        }
        const context = `seed ${seed}, step ${step}, ${action}`;
        expect(`${context}: line ${(await redis.zrange(`${prefix}~l:${group}`, 0, -1)).join(',')}`).toBe(
          `${context}: line ${line.join(',')}`,
        );
        expect(
          `${context}: holders ${(await redis.zrange(`${prefix}:${group}`, 0, -1)).sort().join(',')}`,
        ).toBe(`${context}: holders ${[...holders].sort().join(',')}`);
        const wokenHere = woken.map((ticket) => ticket.slice(group.length + 1));
        expect(`${context}: woke ${wokenHere.join(',')}`).toBe(`${context}: woke ${expected.join(',')}`);
        wakes += expected.length;
        checkedSteps += 1;
      }
    }
    // The sample did not degenerate: every kind of outcome occurred many times.
    expect(checkedSteps).toBe(SEQUENCES * STEPS);
    expect(admissions).toBeGreaterThan(500);
    expect(refusals).toBeGreaterThan(500);
    expect(wakes).toBeGreaterThan(500);
  }, 120_000);
});

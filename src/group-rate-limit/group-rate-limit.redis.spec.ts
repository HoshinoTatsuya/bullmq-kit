import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupRateLimit } from './group-rate-limit';
import { RATE_LIMIT_SCRIPTS } from './rate-limit-scripts.constant';

/**
 * A group rate on REAL Redis: the token bucket, server time. The assertions are
 * about the values Redis returns (the hint, the key TTL), not about the test's
 * clocks.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describeRedis('GroupRateLimit [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let limiter: GroupRateLimit;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `rl-${randomUUID()}`;
    limiter = new GroupRateLimit(redis, { prefix });
  });

  it('a burst up to capacity, then a refusal with an EXACT hint (interval / capacity)', async () => {
    const rate = { limit: 5, intervalMs: 1_000 };
    const outcomes = [];
    for (let i = 0; i < 6; i += 1) {
      outcomes.push(await limiter.take('tenant', rate));
    }
    expect(outcomes.slice(0, 5).map(({ outcome }) => outcome)).toEqual(Array(5).fill('acquired'));
    const refused = outcomes[5];
    expect(refused).toMatchObject({ outcome: 'limit', exact: true });
    // One token is poured in per 200 ms; little time passed since the burst started — the hint is close to 200.
    expect(refused?.retryAfterMs).toBeGreaterThan(100);
    expect(refused?.retryAfterMs).toBeLessThanOrEqual(200);
  });

  it('per the hint a token is there: after waiting retryAfterMs the next take succeeds', async () => {
    const rate = { limit: 2, intervalMs: 400 };
    await limiter.take('g', rate);
    await limiter.take('g', rate);
    const refused = await limiter.take('g', rate);
    expect(refused.outcome).toBe('limit');
    await sleep((refused.retryAfterMs ?? 0) + 20);
    expect((await limiter.take('g', rate)).outcome).toBe('acquired');
  });

  it('groups are independent; the key lives no longer than a full refill of the bucket', async () => {
    const rate = { limit: 3, intervalMs: 3_000 };
    await limiter.take('a', rate);
    expect((await limiter.take('b', rate)).outcome).toBe('acquired');
    const pttl = await redis.pttl(`${prefix}:a`);
    // One of three tokens was taken: a third of the interval until a full bucket.
    expect(pttl).toBeGreaterThan(500);
    expect(pttl).toBeLessThanOrEqual(1_000);
  });

  it('a cost of more than one token and invalid arguments are refused before Redis', async () => {
    const rate = { limit: 4, intervalMs: 1_000 };
    expect((await limiter.take('g', rate, 3)).outcome).toBe('acquired');
    expect((await limiter.take('g', rate, 3)).outcome).toBe('limit');
    await expect(limiter.take('g', rate, 5)).rejects.toThrow('cost');
    await expect(limiter.take('g', { limit: 0, intervalMs: 1_000 })).rejects.toThrow('limit');
    await expect(limiter.take('g', { limit: 1, intervalMs: 0 })).rejects.toThrow('intervalMs');
    await expect(limiter.take(' ', rate)).rejects.toThrow('group');
    expect(() => new GroupRateLimit(redis, { prefix: ' ' })).toThrow('prefix');
  });

  it('a refusal writes nothing: the stored state and its deadline stay as the last grant left them', async () => {
    const rate = { limit: 1, intervalMs: 3_600_000 };
    expect((await limiter.take('g', rate)).outcome).toBe('acquired');
    const stored = await redis.hgetall(`${prefix}:g`);
    const ttl = await redis.pttl(`${prefix}:g`);
    await sleep(5);
    for (let i = 0; i < 20; i += 1) {
      expect((await limiter.take('g', rate)).outcome).toBe('limit');
    }
    expect(await redis.hgetall(`${prefix}:g`)).toEqual(stored);
    // PEXPIRE on a refusal would set the deadline anew; untouched, it only runs down.
    expect(await redis.pttl(`${prefix}:g`)).toBeLessThan(ttl);
  });

  it('a state written by an older version (only `ts` in ms) is read: no refill beyond the elapsed time', async () => {
    const rate = { limit: 10, intervalMs: 10_000 };
    const [seconds, micros] = await redis.time();
    const nowMs = Number(seconds) * 1000 + Number(micros) / 1000;
    await redis.hset(`${prefix}:old`, 'tokens', '0', 'ts', String(nowMs));
    const refused = await limiter.take('old', rate);
    expect(refused.outcome).toBe('limit');
    expect(refused.retryAfterMs).toBeGreaterThan(900);
  });

  /**
   * The script with the server clock replaced by ARGV, on real Redis Lua: a take exactly
   * `retryAfterMs` after a refusal must be granted. With milliseconds plus a fraction stored by
   * `tostring` about 2 % of such takes were refused once more with `wait = 1`. The key's expiry goes
   * too: it is set in the server's REAL milliseconds (about 3 ms for 997 per 3 ms), while this clock is
   * virtual, so under a loaded machine the key expired between two takes, the next take found a full
   * bucket, and the bucket "never drained". The test deletes its keys itself.
   */
  it('a take exactly retryAfterMs after the refusal is granted (server clock replaced by ARGV)', async () => {
    const expiry =
      "  redis.call('PEXPIRE', KEYS[1], math.max(1, math.ceil((capacity - tokens) / (perUs * 1000))))\n";
    expect(RATE_LIMIT_SCRIPTS.take).toContain(expiry);
    const clocked = RATE_LIMIT_SCRIPTS.take
      .replace("local t = redis.call('TIME')", 'local t = { ARGV[4], ARGV[5] }')
      .replace(expiry, '');
    expect(clocked).not.toContain('TIME');
    expect(clocked).not.toContain('PEXPIRE');
    const take = async (key: string, limit: number, intervalMs: number, atUs: bigint) =>
      (await redis.eval(
        clocked,
        1,
        key,
        limit,
        intervalMs,
        1,
        String(atUs / 1_000_000n),
        String(atUs % 1_000_000n),
      )) as [number, number, string];
    let seed = 12_345;
    const random = () => {
      seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
      return seed;
    };
    const refusedAgain: string[] = [];
    let trials = 0;
    for (const [limit, intervalMs] of [
      [3, 1_000],
      [7, 60_000],
      [60, 60_000],
      [9, 7_000],
      [2, 3_600_000],
      [997, 3],
      [1_000, 7],
      [13, 3],
    ] as const) {
      // Smaller steps than one token's refill, so that the bucket drains to a refusal.
      const step = Math.max(1, Math.min(5_000, Math.floor((intervalMs * 1_000) / limit / 2)));
      for (let trial = 0; trial < 120; trial += 1) {
        const key = `${prefix}:exact-${limit}-${intervalMs}-${trial}`;
        let at = 1_765_000_000_000_000n + BigInt(random()) * 1_000n + BigInt(random() % 1_000_000);
        // A nearly empty bucket with a fractional balance (in both the current and the older layout).
        await redis.hset(
          key,
          'tokens',
          String((random() % 1_000_000) / 500_000),
          'tus',
          String(at),
          'ts',
          String(Number(at) / 1_000),
        );
        let reply = await take(key, limit, intervalMs, at);
        for (let takes = 0; Number(reply[0]) === 1; takes += 1) {
          if (takes > 2_000) {
            throw new Error(
              `${limit}/${intervalMs}ms: the bucket never drained (refill keeps up with the takes)`,
            );
          }
          at += BigInt(random() % step);
          reply = await take(key, limit, intervalMs, at);
        }
        const wait = Number(reply[1]);
        const again = await take(key, limit, intervalMs, at + BigInt(wait) * 1_000n);
        trials += 1;
        if (Number(again[0]) === 0) {
          refusedAgain.push(`${limit}/${intervalMs}ms wait=${wait} -> tokens=${again[2]} wait=${again[1]}`);
        }
        await redis.del(key);
      }
    }
    // A full bucket drained in whole-millisecond steps: the needed wait comes out as an exact
    // integer, and the refill computed at that moment can round to a hair below one token
    // (0.9999999999999999), which only the grant tolerance answers.
    for (const [limit, intervalMs] of [
      [2, 1_000],
      [3, 70],
      [5, 70],
      [3, 3_000],
    ] as const) {
      for (let trial = 0; trial < 100; trial += 1) {
        const key = `${prefix}:whole-${limit}-${intervalMs}-${trial}`;
        let at = 1_765_000_000_000_000n + BigInt(random()) * 1_000n;
        let reply = await take(key, limit, intervalMs, at);
        for (let takes = 0; Number(reply[0]) === 1; takes += 1) {
          if (takes > 2_000) {
            throw new Error(
              `${limit}/${intervalMs}ms: the bucket never drained (refill keeps up with the takes)`,
            );
          }
          at += BigInt(random() % Math.max(1, Math.floor(intervalMs / limit))) * 1_000n;
          reply = await take(key, limit, intervalMs, at);
        }
        const wait = Number(reply[1]);
        const again = await take(key, limit, intervalMs, at + BigInt(wait) * 1_000n);
        trials += 1;
        if (Number(again[0]) === 0) {
          refusedAgain.push(`${limit}/${intervalMs}ms wait=${wait} -> tokens=${again[2]} wait=${again[1]}`);
        }
        await redis.del(key);
      }
    }
    // One token per millisecond from an empty bucket: the wait is exactly 1 ms, and the clock must
    // count it exactly. Seconds × 1000 + µs / 1000 in a double is off by up to 0.12 µs here,
    // which is 0.00012 of a token short about half of the time; integer microseconds are exact.
    for (let trial = 0; trial < 50; trial += 1) {
      const key = `${prefix}:per-ms-${trial}`;
      const at = 1_765_000_000_000_000n + BigInt(random()) * 1_000n + BigInt(random() % 1_000_000);
      await redis.hset(key, 'tokens', '0', 'tus', String(at), 'ts', String(Number(at) / 1_000));
      const reply = await take(key, 1_000, 1_000, at);
      expect(reply.slice(0, 2)).toEqual([0, 1]);
      const again = await take(key, 1_000, 1_000, at + 1_000n);
      trials += 1;
      if (Number(again[0]) === 0) {
        refusedAgain.push(`1000/1000ms at=${at} -> tokens=${again[2]} wait=${again[1]}`);
      }
      await redis.del(key);
    }
    expect(trials).toBe(960 + 400 + 50);
    expect(refusedAgain).toEqual([]);
  }, 60_000);

  /**
   * The bucket counts elapsed time in whole microseconds, as `TIME` gives it. A rate whose token takes a whole
   * number of microseconds that is not a multiple of 125 (1 000 per 7 ms: one per 7 µs) refills exactly one
   * token after exactly that long. A clock kept as milliseconds in a double (seconds × 1000 + µs / 1000) lies
   * on a grid of 2^-12 ms (0.24 µs) at today's timestamps, so the same 7 µs comes out up to 0.24 µs short or
   * long: a token short by up to 0.035 about half of the time, refused with a hint of a whole millisecond.
   */
  it('a whole token of elapsed microseconds refills exactly one token (server clock replaced by ARGV)', async () => {
    const clocked = RATE_LIMIT_SCRIPTS.take.replace(
      "local t = redis.call('TIME')",
      'local t = { ARGV[4], ARGV[5] }',
    );
    expect(clocked).not.toBe(RATE_LIMIT_SCRIPTS.take);
    const take = async (key: string, limit: number, intervalMs: number, atUs: bigint) =>
      (await redis.eval(
        clocked,
        1,
        key,
        limit,
        intervalMs,
        1,
        String(atUs / 1_000_000n),
        String(atUs % 1_000_000n),
      )) as [number, number, string];
    let seed = 54_321;
    const random = () => {
      seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
      return seed;
    };
    const refused: string[] = [];
    let trials = 0;
    for (const [limit, intervalMs, tokenUs] of [
      [1_000, 7, 7n],
      [1_000, 3, 3n],
      [100, 1, 10n],
      [1_000, 1, 1n],
    ] as const) {
      for (let trial = 0; trial < 50; trial += 1) {
        const key = `${prefix}:token-us-${limit}-${intervalMs}-${trial}`;
        const at = 1_765_000_000_000_000n + BigInt(random()) * 1_000n + BigInt(random() % 1_000_000);
        // An empty bucket at `at`, written directly: takes would set a TTL of a few real milliseconds, and the
        // key would expire while the simulated clock stands still.
        await redis.hset(key, 'tokens', '0', 'tus', String(at), 'ts', String(Number(at) / 1_000));
        // Fixture control: it is empty at `at`.
        expect((await take(key, limit, intervalMs, at))[0]).toBe(0);
        const again = await take(key, limit, intervalMs, at + tokenUs);
        trials += 1;
        if (Number(again[0]) !== 1) {
          refused.push(`${limit}/${intervalMs}ms at=${at} -> tokens=${again[2]} wait=${again[1]}`);
        }
        await redis.del(key);
      }
    }
    expect(trials).toBe(200);
    expect(refused).toEqual([]);
  }, 120_000);

  it('concurrent takes are atomic: 30 concurrent with a capacity of 10 — exactly 10', async () => {
    const results = await Promise.all(
      Array.from({ length: 30 }, () => limiter.take('hot', { limit: 10, intervalMs: 60_000 })),
    );
    expect(results.filter(({ outcome }) => outcome === 'acquired')).toHaveLength(10);
  });
});

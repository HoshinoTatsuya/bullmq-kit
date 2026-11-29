import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupRateLimit } from './group-rate-limit';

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

  it('concurrent takes are atomic: 30 concurrent with a capacity of 10 — exactly 10', async () => {
    const results = await Promise.all(
      Array.from({ length: 30 }, () => limiter.take('hot', { limit: 10, intervalMs: 60_000 })),
    );
    expect(results.filter(({ outcome }) => outcome === 'acquired')).toHaveLength(10);
  });
});

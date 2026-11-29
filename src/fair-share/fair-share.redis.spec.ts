import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { FairShare } from './fair-share';

/** A shared pool with a fair share — on REAL Redis. */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

describeRedis('FairShare [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let pool: FairShare;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    pool = new FairShare(redis, { prefix: `fs-${randomUUID()}` });
  });

  const slot = (weight = 1) => ({ poolLimit: 4, ttlMs: 60_000, weight });
  const fill = async (group: string, count: number, weight = 1) => {
    const outcomes = [];
    for (let i = 0; i < count; i += 1) {
      outcomes.push((await pool.acquire('p', group, `${group}-${i}`, slot(weight))).outcome);
    }
    return outcomes;
  };

  it('one group without competitors takes the whole pool: free capacity does not sit idle', async () => {
    expect(await fill('A', 5)).toEqual(['acquired', 'acquired', 'acquired', 'acquired', 'limit']);
  });

  it('while another group waits, the large one takes no new slots above its share: a freed one goes to the waiting group', async () => {
    await fill('A', 4);
    // The pool is full — B hits the cap and becomes waiting.
    expect((await pool.acquire('p', 'B', 'B-0', slot())).outcome).toBe('limit');
    await pool.release('p', 'A', 'A-0');

    const greedy = await pool.acquire('p', 'A', 'A-9', slot());
    const fair = await pool.acquire('p', 'B', 'B-0', slot());

    expect(greedy).toMatchObject({ outcome: 'limit', share: 2, held: 3 });
    expect(fair).toMatchObject({ outcome: 'acquired', share: 2, held: 1 });
  });

  /** A repeated acquire of one's own slot (held) answered with share 0 — "the group gets nothing". */
  it('a repeated acquire of a held slot — the group share is computed as for a new one', async () => {
    await fill('A', 2);
    expect((await pool.acquire('p', 'B', 'B-0', slot())).outcome).toBe('acquired');
    const again = await pool.acquire('p', 'A', 'A-0', slot());
    expect(again).toMatchObject({ outcome: 'held', share: 2, held: 2 });
    const weighted = await pool.acquire('p', 'B', 'B-0', slot(3));
    expect(weighted).toMatchObject({ outcome: 'held', share: 3, held: 1 });
  });

  it('the weight sets the share: 3 to 1 with a pool of 4 — shares 3 and 1', async () => {
    await fill('B', 4, 1);
    expect((await pool.acquire('p', 'A', 'A-0', slot(3))).outcome).toBe('limit');
    for (let i = 0; i < 3; i += 1) {
      await pool.release('p', 'B', `B-${i}`);
    }
    const outcomes = [];
    for (let i = 0; i < 4; i += 1) {
      outcomes.push(await pool.acquire('p', 'A', `A-${i}`, slot(3)));
    }
    expect(outcomes.map(({ outcome }) => outcome)).toEqual(['acquired', 'acquired', 'acquired', 'limit']);
    expect(outcomes[0]?.share).toBe(3);
    // The pool is full: B (holding its share) gets no new slot.
    expect((await pool.acquire('p', 'B', 'B-9', slot(1))).outcome).toBe('limit');
  });

  it('a repeated holder — held and an extension; release is idempotent; holders come with their group', async () => {
    await pool.acquire('p', 'A:x', 'h1', slot());
    expect((await pool.acquire('p', 'A:x', 'h1', slot())).outcome).toBe('held');
    expect(await pool.holders('p')).toEqual([
      { group: 'A:x', holder: 'h1', expiresInMs: expect.any(Number) },
    ]);
    expect(await pool.release('p', 'A:x', 'h1')).toBe(true);
    expect(await pool.release('p', 'A:x', 'h1')).toBe(false);
    expect(await pool.holders('p')).toEqual([]);
  });

  it('a waiting group stops counting as waiting after its TTL: the large one takes above its share again', async () => {
    await fill('A', 4);
    expect((await pool.acquire('p', 'B', 'B-0', { ...slot(), waitTtlMs: 100 })).outcome).toBe('limit');
    await pool.release('p', 'A', 'A-0');
    await new Promise((resolve) => setTimeout(resolve, 200));
    expect((await pool.acquire('p', 'A', 'A-9', slot())).outcome).toBe('acquired');
  });

  it('invalid arguments and a cluster without a hash tag are refused before Redis', async () => {
    await expect(pool.acquire('p', 'A', 'h', { poolLimit: 0, ttlMs: 1_000 })).rejects.toThrow('poolLimit');
    await expect(pool.acquire('p', 'A', 'h', { poolLimit: 1, ttlMs: 1_000, weight: 0 })).rejects.toThrow(
      'weight',
    );
    await expect(pool.acquire('p', ' ', 'h', slot())).rejects.toThrow('group');
    expect(() => new FairShare(redis, { prefix: 'fs', cluster: true })).toThrow('hash tag');
    expect(() => new FairShare(redis, { prefix: '{fs}', cluster: true })).not.toThrow();
  });
});

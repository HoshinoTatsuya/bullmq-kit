import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { SlotLostError } from '../group-concurrency/slot-lost.error';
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

  const byGroup = async () => {
    const counts: Record<string, number> = {};
    for (const { group } of await pool.holders('p')) {
      counts[group] = (counts[group] ?? 0) + 1;
    }
    return counts;
  };

  it('a waiting group stays waiting after its first grant until it holds its share: the larger one does not fill the pool behind it', async () => {
    const ten = (weight: number) => ({ poolLimit: 10, ttlMs: 60_000, weight });
    for (let i = 0; i < 10; i += 1) {
      await pool.acquire('p', 'A', `A-${i}`, ten(1));
    }
    // The pool is full: B (weight 4, share 8) is refused and waits.
    expect((await pool.acquire('p', 'B', 'B-0', ten(4))).outcome).toBe('limit');
    for (let i = 0; i < 4; i += 1) {
      await pool.release('p', 'A', `A-${i}`);
    }
    expect(await pool.acquire('p', 'B', 'B-0', ten(4))).toMatchObject({
      outcome: 'acquired',
      share: 8,
      held: 1,
    });
    // A asks for the three free slots: B is still below its share and still waiting.
    const greedy = [];
    for (let i = 10; i < 13; i += 1) {
      greedy.push((await pool.acquire('p', 'A', `A-${i}`, ten(1))).outcome);
    }
    expect(greedy).toEqual(['limit', 'limit', 'limit']);
    for (let i = 1; i < 4; i += 1) {
      expect((await pool.acquire('p', 'B', `B-${i}`, ten(4))).outcome).toBe('acquired');
    }
    expect(await byGroup()).toEqual({ A: 6, B: 4 });
  });

  it("pending: 1 — the group's last job leaves the waiting at once, and free capacity is not held for it", async () => {
    const ten = (weight: number, pending?: number) => ({
      poolLimit: 10,
      ttlMs: 60_000,
      weight,
      ...(pending === undefined ? {} : { pending }),
    });
    for (let i = 0; i < 10; i += 1) {
      await pool.acquire('p', 'A', `A-${i}`, ten(1));
    }
    expect((await pool.acquire('p', 'B', 'B-0', ten(4))).outcome).toBe('limit');
    for (let i = 0; i < 4; i += 1) {
      await pool.release('p', 'A', `A-${i}`);
    }
    expect((await pool.acquire('p', 'B', 'B-0', ten(4, 1))).outcome).toBe('acquired');
    expect((await pool.acquire('p', 'A', 'A-10', ten(1))).outcome).toBe('acquired');
    await expect(pool.acquire('p', 'B', 'B-1', ten(4, 0))).rejects.toThrow('pending');
  });

  it('pending above 1: a group granted below its share without ever being refused still holds back a larger one', async () => {
    const ten = (weight: number, pending?: number) => ({
      poolLimit: 10,
      ttlMs: 60_000,
      weight,
      ...(pending === undefined ? {} : { pending }),
    });
    for (let i = 0; i < 6; i += 1) {
      await pool.acquire('p', 'A', `A-${i}`, ten(1));
    }
    // B (weight 4, share 8, 20 jobs queued) gets its first slot from a pool with room.
    expect(await pool.acquire('p', 'B', 'B-0', ten(4, 20))).toMatchObject({ outcome: 'acquired', share: 8 });
    expect((await pool.acquire('p', 'A', 'A-6', ten(1))).outcome).toBe('limit');
    // Without pending nothing says B wants more: A may take the free slots, as before.
    await pool.release('p', 'B', 'B-0');
    const other = new FairShare(redis, { prefix: `fs-${randomUUID()}` });
    for (let i = 0; i < 6; i += 1) {
      await other.acquire('p', 'A', `A-${i}`, ten(1));
    }
    await other.acquire('p', 'B', 'B-0', ten(4));
    expect((await other.acquire('p', 'A', 'A-6', ten(1))).outcome).toBe('acquired');
  });

  it('refused with room in the pool: the hint is when the blocking group stops waiting, not an unrelated holder expiry', async () => {
    const a = { poolLimit: 10, ttlMs: 60_000, weight: 1 };
    const b = { poolLimit: 10, ttlMs: 300, weight: 4, waitTtlMs: 1_500 };
    for (let i = 0; i < 9; i += 1) {
      await pool.acquire('p', 'A', `A-${i}`, a);
    }
    await pool.acquire('p', 'B', 'B-0', b);
    // The pool is full: B waits, below its share 8 (its first slot lives 300 ms).
    expect((await pool.acquire('p', 'B', 'B-1', b)).outcome).toBe('limit');
    await pool.release('p', 'A', 'A-0');
    const refused = await pool.acquire('p', 'A', 'A-9', a);
    expect(refused.outcome).toBe('limit');
    // B's wait (1.5 s) ends first; A's own holders live a minute.
    expect(refused.retryAfterMs).toBeGreaterThan(1_000);
    expect(refused.retryAfterMs).toBeLessThanOrEqual(1_500);
    await new Promise((resolve) => setTimeout(resolve, (refused.retryAfterMs ?? 0) + 20));
    expect((await pool.acquire('p', 'A', 'A-9', a)).outcome).toBe('acquired');
  });

  it("refused with room in the pool: the group's own holder expiring first is the hint", async () => {
    const a = { poolLimit: 10, ttlMs: 60_000, weight: 1 };
    const b = { poolLimit: 10, ttlMs: 60_000, weight: 4 };
    // A holds 2 = its share, one of them for 400 ms; B waits below its share.
    await pool.acquire('p', 'A', 'A-short', { ...a, ttlMs: 400 });
    await pool.acquire('p', 'A', 'A-1', a);
    for (let i = 0; i < 8; i += 1) {
      await pool.acquire('p', 'B', `B-${i}`, b);
    }
    expect((await pool.acquire('p', 'B', 'B-8', b)).outcome).toBe('limit');
    await pool.release('p', 'B', 'B-0');
    const refused = await pool.acquire('p', 'A', 'A-2', a);
    expect(refused).toMatchObject({ outcome: 'limit', share: 2, held: 2 });
    expect(refused.retryAfterMs).toBeGreaterThan(200);
    expect(refused.retryAfterMs).toBeLessThanOrEqual(400);
  });

  it('heartbeat extends a live slot and answers false once it expired; a repeated acquire would have re-taken it', async () => {
    await pool.acquire('p', 'A', 'h', { poolLimit: 4, ttlMs: 200 });
    expect(await pool.heartbeat('p', 'A', 'h', 60_000)).toBe(true);
    expect((await pool.holders('p'))[0]?.expiresInMs).toBeGreaterThan(50_000);
    await pool.release('p', 'A', 'h');
    expect(await pool.heartbeat('p', 'A', 'h', 60_000)).toBe(false);
    await pool.acquire('p', 'A', 'h2', { poolLimit: 4, ttlMs: 50 });
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(await pool.heartbeat('p', 'A', 'h2', 60_000)).toBe(false);
    expect(await pool.holders('p')).toEqual([]);
    await expect(pool.heartbeat('p', 'A', 'h', 0)).rejects.toThrow('ttlMs');
  });

  it('withSlot renews the slot while the work runs and releases it after; on refusal the work does not start', async () => {
    const short = { poolLimit: 1, ttlMs: 300 };
    let seen = 0;
    const result = await pool.withSlot('p', 'A', 'w', short, async () => {
      await new Promise((resolve) => setTimeout(resolve, 700));
      seen = (await pool.holders('p')).length;
      expect((await pool.acquire('p', 'B', 'other', short)).outcome).toBe('limit');
      return 'done';
    });
    expect(result).toEqual({ outcome: 'acquired', value: 'done' });
    expect(seen).toBe(1);
    expect(await pool.holders('p')).toEqual([]);
    await pool.acquire('p', 'B', 'busy', { poolLimit: 1, ttlMs: 60_000 });
    let started = false;
    const refused = await pool.withSlot('p', 'A', 'w', short, async () => {
      started = true;
    });
    expect(refused).toMatchObject({ outcome: 'limit' });
    expect(started).toBe(false);
  });

  it('withSlot: a held slot is renewed but not released; a lost slot aborts the work signal', async () => {
    const slot = { poolLimit: 2, ttlMs: 300 };
    await pool.acquire('p', 'A', 'mine', { ...slot, ttlMs: 60_000 });
    const held = await pool.withSlot('p', 'A', 'mine', slot, async () => 'x');
    expect(held).toEqual({ outcome: 'held', value: 'x' });
    expect((await pool.holders('p')).map(({ holder }) => holder)).toEqual(['mine']);
    const lost = pool.withSlot('p', 'B', 'lost', slot, async (signal) => {
      await pool.release('p', 'B', 'lost');
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      throw signal.reason;
    });
    await expect(lost).rejects.toBeInstanceOf(SlotLostError);
  });

  it('onOutcome sees every pool acquire with its group and pool; a throwing hook does not hurt the caller', async () => {
    const seen: string[] = [];
    const hooked = new FairShare(redis, {
      prefix: `fs-${randomUUID()}`,
      onOutcome: (group, outcome, name) => {
        seen.push(`${name}/${group}:${outcome}`);
        throw new Error('metrics down');
      },
    });
    const one = { poolLimit: 1, ttlMs: 60_000 };
    expect((await hooked.acquire('p', 'A', 'h', one)).outcome).toBe('acquired');
    expect((await hooked.acquire('p', 'A', 'h', one)).outcome).toBe('held');
    expect((await hooked.withSlot('p', 'B', 'x', one, async () => 1)).outcome).toBe('limit');
    expect(seen).toEqual(['p/A:acquired', 'p/A:held', 'p/B:limit']);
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

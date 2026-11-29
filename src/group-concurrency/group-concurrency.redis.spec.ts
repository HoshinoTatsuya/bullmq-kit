import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { SlotLostError } from './slot-lost.error';
import { SlotLostDuringWorkError } from './slot-lost-during-work.error';

/**
 * On REAL Redis: atomicity, the slot TTL and server time can be checked
 * only against it. The address is REDIS_TEST_URL (`pnpm test` starts redis in
 * docker); without an address the suite is skipped, and jest-assert-no-skipped fails the run.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

describeRedis('GroupConcurrency on Redis [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let slots: GroupConcurrency;
  const slot = { limit: 3, ttlMs: 60_000 };

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gc-${randomUUID()}`;
    slots = new GroupConcurrency(redis, { prefix });
  });

  it('cap: three holders took slots, the fourth is refused', async () => {
    expect([
      await slots.acquire('p1', 'a', slot),
      await slots.acquire('p1', 'b', slot),
      await slots.acquire('p1', 'c', slot),
      await slots.acquire('p1', 'd', slot),
    ]).toEqual(['acquired', 'acquired', 'acquired', 'limit']);
    expect(await slots.count('p1')).toBe(3);
  });

  it('a repeated acquire by the same holder does not spend a slot', async () => {
    await slots.acquire('p1', 'a', slot);
    await slots.acquire('p1', 'b', slot);
    expect(await slots.acquire('p1', 'a', slot)).toBe('held');
    expect(await slots.count('p1')).toBe(2);
    expect(await slots.acquire('p1', 'c', slot)).toBe('acquired');
    expect(await slots.acquire('p1', 'd', slot)).toBe('limit');
  });

  it('release is idempotent: releasing one job three times does not give away other slots', async () => {
    // The measured counter defect: three DECRs of one job with a cap of 3 left
    // two other jobs working without slots, and three more got in — 5 instead of 3.
    for (const holder of ['a', 'b', 'c']) {
      await slots.acquire('p1', holder, slot);
    }
    expect(await slots.release('p1', 'a')).toBe(true);
    expect(await slots.release('p1', 'a')).toBe(false);
    expect(await slots.release('p1', 'a')).toBe(false);
    expect(await slots.count('p1')).toBe(2);
    expect([
      await slots.acquire('p1', 'd', slot),
      await slots.acquire('p1', 'e', slot),
      await slots.acquire('p1', 'f', slot),
    ]).toEqual(['acquired', 'limit', 'limit']);
  });

  /**
   * A reservation holds a slot for preparation and is shorter than the working TTL: if it extended an already
   * held slot, the work in progress would be left with the reservation TTL and would lose the
   * slot in the middle of the run (for example, a scheduler reserves on every pass
   * the active project too).
   */
  it('a reservation does not touch a held slot, and takes a free one within the cap', async () => {
    await slots.acquire('p1', 'a', { limit: 2, ttlMs: 60_000 });

    expect(await slots.reserve('p1', 'a', { limit: 2, ttlMs: 1_000 })).toBe('held');
    expect(await redis.pttl(`${prefix}:p1`)).toBeGreaterThan(30_000);
    expect(Number(await redis.zscore(`${prefix}:p1`, 'a'))).toBeGreaterThan(Date.now() + 30_000);

    expect(await slots.reserve('p1', 'b', { limit: 2, ttlMs: 1_000 })).toBe('acquired');
    expect(await slots.reserve('p1', 'c', { limit: 2, ttlMs: 1_000 })).toBe('limit');
    expect(await slots.count('p1')).toBe(2);
  });

  it('an extension after a release does NOT take the slot: otherwise it would bypass the cap', async () => {
    await slots.acquire('p1', 'a', slot);
    await slots.release('p1', 'a');
    expect(await slots.heartbeat('p1', 'a', slot.ttlMs)).toBe(false);
    expect(await slots.count('p1')).toBe(0);
  });

  it('extending a live slot moves its TTL', async () => {
    await slots.acquire('p1', 'a', { limit: 3, ttlMs: 1_000 });
    const before = Number(await redis.zscore(`${prefix}:p1`, 'a'));
    expect(await slots.heartbeat('p1', 'a', 600_000)).toBe(true);
    const after = Number(await redis.zscore(`${prefix}:p1`, 'a'));
    expect(after - before).toBeGreaterThanOrEqual(599_000);
  });

  it('a crashed holder frees its slot by TTL, a live one stays', async () => {
    // A long holder keeps the key alive: otherwise the key would expire entirely by
    // its TTL and hide that an expired holder is not removed.
    await slots.acquire('p1', 'long', { limit: 2, ttlMs: 60_000 });
    await slots.acquire('p1', 'crashed', { limit: 2, ttlMs: 1 });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(await slots.count('p1')).toBe(1);
    expect(await slots.acquire('p1', 'b', { limit: 2, ttlMs: 60_000 })).toBe('acquired');
    expect(await slots.acquire('p1', 'c', { limit: 2, ttlMs: 60_000 })).toBe('limit');
  });

  it('acquire is atomic: 25 concurrent with a cap of 3 give exactly 3 slots', async () => {
    const outcomes = await Promise.all(
      Array.from({ length: 25 }, (_, index) => slots.acquire('p1', `h${index}`, slot)),
    );
    expect(outcomes.filter((outcome) => outcome === 'acquired')).toHaveLength(3);
    expect(await slots.count('p1')).toBe(3);
  });

  it('groups are independent; the group key has a TTL and disappears when there are no holders', async () => {
    await slots.acquire('p1', 'a', { limit: 1, ttlMs: 60_000 });
    expect(await slots.acquire('p2', 'a', { limit: 1, ttlMs: 60_000 })).toBe('acquired');
    const pttl = await redis.pttl(`${prefix}:p1`);
    expect(pttl).toBeGreaterThan(0);
    expect(pttl).toBeLessThanOrEqual(60_000);
    await slots.release('p1', 'a');
    expect(await redis.exists(`${prefix}:p1`)).toBe(0);
  });

  it('cap 0 closes the group, Infinity means no cap', async () => {
    expect(await slots.acquire('closed', 'a', { limit: 0, ttlMs: 60_000 })).toBe('limit');
    const open = await Promise.all(
      Array.from({ length: 10 }, (_, index) =>
        slots.acquire('open', `h${index}`, { limit: Number.POSITIVE_INFINITY, ttlMs: 60_000 }),
      ),
    );
    expect(open.every((outcome) => outcome === 'acquired')).toBe(true);
    expect(await slots.count('open')).toBe(10);
  });

  /**
   * The hint is the TTL of the holder whose expiry really opens a
   * slot: with a cap below the number of holders you have to wait for the N-th one, not the first.
   * Three holders at 10/20/30 s: cap 3 waits for the first, 2 for the second, 1 for the
   * third. The fixture distinguishes all three answers (different TTLs).
   */
  it('limit returns the time to free up: the N-th holder with a cap below the number of holders', async () => {
    await slots.acquire('p1', 'a', { limit: 3, ttlMs: 10_000 });
    await slots.acquire('p1', 'b', { limit: 3, ttlMs: 20_000 });
    await slots.acquire('p1', 'c', { limit: 3, ttlMs: 30_000 });

    const byLimit = async (limit: number) =>
      (await slots.acquireDetailed('p1', 'd', { limit, ttlMs: 60_000 })).retryAfterMs;
    const [three, two, one] = [await byLimit(3), await byLimit(2), await byLimit(1)];

    expect(three).toBeGreaterThan(9_000);
    expect(three).toBeLessThanOrEqual(10_000);
    expect(two).toBeGreaterThan(19_000);
    expect(two).toBeLessThanOrEqual(20_000);
    expect(one).toBeGreaterThan(29_000);
    expect(one).toBeLessThanOrEqual(30_000);
    expect((await slots.reserveDetailed('p1', 'd', { limit: 2, ttlMs: 1_000 })).retryAfterMs).toBeGreaterThan(
      19_000,
    );
    // The refusal did not take a slot.
    expect(await slots.count('p1')).toBe(3);
  });

  /**
   * The holder index in the hint over ALL combinations: 0..4 holders with
   * TTLs of 10/20/30/40 s and caps 1..5. A refusal happens exactly when there are no fewer holders
   * than the cap, and the hint is the TTL of holder `ZCARD − limit` (counting from
   * zero). An off-by-one index error would give either someone else's TTL or going past the
   * set (a script failure) — both are visible here, unlike in point cases.
   */
  it('the hint over all combinations of holder count and cap is the TTL of holder ZCARD − limit', async () => {
    for (let held = 0; held <= 4; held++) {
      const group = `sweep-${held}`;
      for (let index = 0; index < held; index++) {
        await slots.acquire(group, `h${index}`, { limit: 10, ttlMs: (index + 1) * 10_000 });
      }
      for (let limit = 1; limit <= 5; limit++) {
        const result = await slots.acquireDetailed(group, 'probe', { limit, ttlMs: 60_000 });
        if (held < limit) {
          expect({ held, limit, result }).toEqual({
            held,
            limit,
            result: { outcome: 'acquired', retryAfterMs: null },
          });
          await slots.release(group, 'probe');
          continue;
        }
        const expected = (held - limit + 1) * 10_000;
        expect({ held, limit, outcome: result.outcome }).toEqual({ held, limit, outcome: 'limit' });
        expect(result.retryAfterMs).toBeGreaterThan(expected - 2_000);
        expect(result.retryAfterMs).toBeLessThanOrEqual(expected);
      }
    }
  });

  it('no hint on acquired/held and for a closed group', async () => {
    expect(await slots.acquireDetailed('p1', 'a', slot)).toEqual({ outcome: 'acquired', retryAfterMs: null });
    expect(await slots.acquireDetailed('p1', 'a', slot)).toEqual({ outcome: 'held', retryAfterMs: null });
    expect(await slots.reserveDetailed('p1', 'a', slot)).toEqual({ outcome: 'held', retryAfterMs: null });
    // A closed group with a holder: the slot will not open by TTL — the hint is null, not the holder's TTL.
    expect(await slots.acquireDetailed('p1', 'b', { limit: 0, ttlMs: 1_000 })).toEqual({
      outcome: 'limit',
      retryAfterMs: null,
    });
  });

  it('holders: live holders by ascending TTL, expired ones removed', async () => {
    await slots.acquire('p1', 'late', { limit: 5, ttlMs: 60_000 });
    await slots.acquire('p1', 'early', { limit: 5, ttlMs: 30_000 });
    await slots.acquire('p1', 'gone', { limit: 5, ttlMs: 1 });
    await new Promise((resolve) => setTimeout(resolve, 20));

    const holders = await slots.holders('p1');

    expect(holders.map(({ holder }) => holder)).toEqual(['early', 'late']);
    expect(holders[0]?.expiresInMs).toBeGreaterThan(29_000);
    expect(holders[0]?.expiresInMs).toBeLessThanOrEqual(30_000);
    expect(holders[1]?.expiresInMs).toBeGreaterThan(59_000);
    expect(await slots.holders('empty')).toEqual([]);
  });

  it('clear removes all holders of the group and does not touch the neighbouring one', async () => {
    await slots.acquire('p1', 'a', { limit: 2, ttlMs: 60_000 });
    await slots.acquire('p1', 'b', { limit: 2, ttlMs: 60_000 });
    await slots.acquire('p2', 'a', { limit: 2, ttlMs: 60_000 });

    expect(await slots.clear('p1')).toBe(2);

    expect(await redis.exists(`${prefix}:p1`)).toBe(0);
    expect(await slots.heartbeat('p1', 'a', 60_000)).toBe(false);
    expect(await slots.count('p2')).toBe(1);
    expect(await slots.clear('p1')).toBe(0);
  });

  it('acquireMany: takes slots in all groups; a refusal of one changes NOTHING', async () => {
    await slots.acquire('tenant', 'x', { limit: 1, ttlMs: 60_000 });
    await slots.acquire('ip', 'a', { limit: 2, ttlMs: 5_000 });
    const ipDeadline = Number(await redis.zscore(`${prefix}:ip`, 'a'));

    const blocked = await slots.acquireMany(
      'a',
      [
        { group: 'project', limit: 3 },
        { group: 'ip', limit: 2 },
        { group: 'tenant', limit: 1 },
      ],
      600_000,
    );

    expect(blocked.outcome).toBe('limit');
    expect(blocked.blockedBy).toEqual(['tenant']);
    expect(blocked.retryAfterMs).toBeGreaterThan(59_000);
    // The free group did not get a holder, the already held slot was not extended.
    expect(await redis.exists(`${prefix}:project`)).toBe(0);
    expect(Number(await redis.zscore(`${prefix}:ip`, 'a'))).toBe(ipDeadline);

    await slots.release('tenant', 'x');
    const taken = await slots.acquireMany(
      'a',
      [
        { group: 'project', limit: 3 },
        { group: 'ip', limit: 2 },
        { group: 'tenant', limit: 1 },
      ],
      600_000,
    );
    expect(taken).toEqual({ outcome: 'acquired', retryAfterMs: null, blockedBy: [] });
    expect(Number(await redis.zscore(`${prefix}:ip`, 'a'))).toBeGreaterThan(ipDeadline + 500_000);
    for (const group of ['project', 'ip', 'tenant']) {
      expect((await slots.holders(group)).map(({ holder }) => holder)).toContain('a');
    }
    expect(
      (
        await slots.acquireMany(
          'a',
          [
            { group: 'project', limit: 3 },
            { group: 'tenant', limit: 1 },
          ],
          600_000,
        )
      ).outcome,
    ).toBe('held');
  });

  it('acquireMany: the hint is the maximum over the groups that hit the cap, a closed one gives null', async () => {
    await slots.acquire('g1', 'x', { limit: 1, ttlMs: 10_000 });
    await slots.acquire('g2', 'y', { limit: 1, ttlMs: 40_000 });

    const both = await slots.acquireMany(
      'a',
      [
        { group: 'g1', limit: 1 },
        { group: 'g2', limit: 1 },
      ],
      60_000,
    );
    expect(both.blockedBy).toEqual(['g1', 'g2']);
    expect(both.retryAfterMs).toBeGreaterThan(39_000);
    expect(both.retryAfterMs).toBeLessThanOrEqual(40_000);

    const closed = await slots.acquireMany(
      'a',
      [
        { group: 'g1', limit: 1 },
        { group: 'g3', limit: 0 },
      ],
      60_000,
    );
    expect(closed).toEqual({ outcome: 'limit', retryAfterMs: null, blockedBy: ['g1', 'g3'] });
  });

  it('acquireMany is atomic: 20 concurrent with caps 3 and 5 — 3 holders in both', async () => {
    const groups = [
      { group: 'narrow', limit: 3 },
      { group: 'wide', limit: 5 },
    ];
    const results = await Promise.all(
      Array.from({ length: 20 }, (_, index) => slots.acquireMany(`h${index}`, groups, 60_000)),
    );
    expect(results.filter(({ outcome }) => outcome === 'acquired')).toHaveLength(3);
    expect(await slots.count('narrow')).toBe(3);
    // The refused ones left no slots in the wide group: a partial acquire would give 5.
    expect(await slots.count('wide')).toBe(3);
  });

  it('acquireMany: an empty list and a repeated group are refused before Redis', async () => {
    await expect(slots.acquireMany('a', [], 1_000)).rejects.toThrow('empty');
    await expect(
      slots.acquireMany(
        'a',
        [
          { group: 'g', limit: 1 },
          { group: 'g', limit: 2 },
        ],
        1_000,
      ),
    ).rejects.toThrow('repeated');
    await expect(slots.acquireMany('a', [{ group: 'g', limit: -1 }], 1_000)).rejects.toThrow('limit');
    expect(await redis.keys(`${prefix}:*`)).toEqual([]);
  });

  it('onOutcome receives the group and the outcome of every acquire', async () => {
    const seen: string[] = [];
    const observed = new GroupConcurrency(redis, {
      prefix,
      onOutcome: (group, outcome) => {
        seen.push(`${group}=${outcome}`);
      },
    });
    await observed.acquire('p1', 'a', { limit: 1, ttlMs: 60_000 });
    await observed.reserve('p1', 'a', { limit: 1, ttlMs: 60_000 });
    await observed.acquireDetailed('p1', 'b', { limit: 1, ttlMs: 60_000 });
    await observed.acquireMany(
      'c',
      [
        { group: 'p2', limit: 1 },
        { group: 'p1', limit: 1 },
      ],
      60_000,
    );
    await observed.acquireMany('c', [{ group: 'p2', limit: 1 }], 60_000);
    expect(seen).toEqual(['p1=acquired', 'p1=held', 'p1=limit', 'p1=limit', 'p2=acquired']);
  });

  it('a failing hook does not turn an acquired slot into an exception', async () => {
    const throwing = new GroupConcurrency(redis, {
      prefix,
      onOutcome: () => {
        throw new Error('metrics unavailable');
      },
    });
    const rejecting = new GroupConcurrency(redis, {
      prefix,
      onOutcome: async () => {
        throw new Error('metrics unavailable');
      },
    });
    expect(await throwing.acquire('p1', 'a', slot)).toBe('acquired');
    expect(await rejecting.acquire('p1', 'b', slot)).toBe('acquired');
    expect((await slots.holders('p1')).map(({ holder }) => holder).sort()).toEqual(['a', 'b']);
  });

  describe('0.4.0: withSlot, hash tag, acquireMany key TTL', () => {
    const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

    it('work longer than the slot TTL: the slot is extended and held for the whole work, released afterwards', async () => {
      const short = { limit: 1, ttlMs: 300 };
      const during: number[] = [];
      const result = await slots.withSlot('p1', 'a', short, async () => {
        for (let i = 0; i < 3; i += 1) {
          await sleep(300);
          during.push(await slots.count('p1'));
        }
        return 'done';
      });
      expect(result).toEqual({ outcome: 'acquired', value: 'done' });
      // Without extension the slot would expire at 300 ms, and a second holder would get in.
      expect(during).toEqual([1, 1, 1]);
      expect(await slots.acquire('p1', 'b', short)).toBe('acquired');
      expect(await slots.holders('p1')).toEqual([expect.objectContaining({ holder: 'b' })]);
    });

    it('slot removed during the work — the work signal is aborted with SlotLostError', async () => {
      const short = { limit: 1, ttlMs: 300 };
      let reason: unknown;
      // 0.9.0: the work noticed the loss and returned — the call still rejects.
      await expect(
        slots.withSlot('p1', 'a', short, async (signal) => {
          await slots.clear('p1');
          for (let i = 0; i < 20 && !signal.aborted; i += 1) {
            await sleep(50);
          }
          reason = signal.reason;
        }),
      ).rejects.toBeInstanceOf(SlotLostError);
      expect(reason).toBeInstanceOf(SlotLostError);
    });

    it('0.9.0: work deaf to the signal finished after losing the slot — rejected with SlotLostDuringWorkError carrying the value, not acquired', async () => {
      const short = { limit: 1, ttlMs: 300 };
      let abortedInside: unknown;
      const settled = await slots
        .withSlot('p1', 'a', short, async (signal) => {
          await slots.clear('p1');
          // The work cannot abort a call in progress: it does not listen to the signal.
          await sleep(400);
          abortedInside = signal.reason;
          return 'done';
        })
        .then(
          (result) => ({ resolved: result }),
          (rejected: unknown) => ({ rejected }),
        );
      // Fixture control: the loss really happened during the work.
      expect(abortedInside).toBeInstanceOf(SlotLostError);
      expect(settled).not.toHaveProperty('resolved');
      const { rejected } = settled as { rejected: unknown };
      expect(rejected).toBeInstanceOf(SlotLostDuringWorkError);
      expect(rejected).toBeInstanceOf(SlotLostError);
      expect(rejected).toMatchObject({ group: 'p1', holder: 'a', value: 'done' });
      expect((rejected as Error).cause).toBe(abortedInside);
    });

    it('0.9.0: the slot is alive during the whole work — outcome acquired, not a rejection (control for the loss test)', async () => {
      const short = { limit: 1, ttlMs: 300 };
      await expect(
        slots.withSlot('p1', 'a', short, async () => {
          await sleep(400);
          return 'done';
        }),
      ).resolves.toEqual({ outcome: 'acquired', value: 'done' });
    });

    it('cap reached — the work does not start, the answer is limit with a hint', async () => {
      await slots.acquire('p1', 'x', { limit: 1, ttlMs: 60_000 });
      const work = jest.fn(async () => 'no');
      const result = await slots.withSlot('p1', 'a', { limit: 1, ttlMs: 60_000 }, work);
      expect(result).toMatchObject({ outcome: 'limit' });
      expect(work).not.toHaveBeenCalled();
    });

    it('the work threw — the slot is still released, the exception propagates', async () => {
      await expect(
        slots.withSlot('p1', 'a', { limit: 1, ttlMs: 60_000 }, async () => {
          throw new Error('failed');
        }),
      ).rejects.toThrow('failed');
      expect(await slots.count('p1')).toBe(0);
    });

    it('outcome held: withSlot extends an earlier acquire by the same holder but does not release it', async () => {
      await slots.acquire('p1', 'a', { limit: 1, ttlMs: 60_000 });
      const result = await slots.withSlot('p1', 'a', { limit: 1, ttlMs: 60_000 }, async () => 'inside');
      expect(result).toEqual({ outcome: 'held', value: 'inside' });
      // The slot stayed with the earlier acquire: releasing it is up to whoever took it.
      expect((await slots.holders('p1')).map(({ holder }) => holder)).toEqual(['a']);
      expect(await slots.acquire('p1', 'b', { limit: 1, ttlMs: 60_000 })).toBe('limit');
    });

    it('ttlMs above the Node timer limit is refused before Redis (otherwise extensions would run every 1 ms)', async () => {
      await expect(slots.acquire('p1', 'a', { limit: 1, ttlMs: 2 ** 31 })).rejects.toThrow('ttlMs');
      await expect(slots.acquire('p1', 'a', { limit: 1, ttlMs: 2 ** 31 - 1 })).resolves.toBe('acquired');
    });

    it('Redis Cluster: a prefix without a hash tag is refused in the constructor (explicitly and by the client)', () => {
      expect(() => new GroupConcurrency(redis, { prefix: 'app:slots', cluster: true })).toThrow('hash tag');
      expect(() => new GroupConcurrency(redis, { prefix: '{app}:slots', cluster: true })).not.toThrow();
      const clusterLike = Object.assign(Object.create(redis) as Redis, { isCluster: true });
      expect(() => new GroupConcurrency(clusterLike, { prefix: 'app:slots' })).toThrow('hash tag');
      // Control: a plain client without the option — no tag requirement.
      expect(() => new GroupConcurrency(redis, { prefix: 'app:slots' })).not.toThrow();
    });

    it('acquireMany: group keys have a TTL — the key space from external input does not accumulate', async () => {
      await slots.acquireMany(
        'a',
        [
          { group: 'g1', limit: 2 },
          { group: 'g2', limit: 2 },
        ],
        60_000,
      );
      for (const group of ['g1', 'g2']) {
        const pttl = await redis.pttl(`${prefix}:${group}`);
        expect(pttl).toBeGreaterThan(0);
        expect(pttl).toBeLessThanOrEqual(60_000);
      }
    });
  });

  it('empty and invalid arguments are refused before calling Redis', async () => {
    await expect(slots.acquire('', 'a', slot)).rejects.toThrow('the group is empty');
    await expect(slots.acquire('  ', 'a', slot)).rejects.toThrow('the group is empty');
    await expect(slots.acquire('p1', ' ', slot)).rejects.toThrow('the holder is empty');
    await expect(slots.acquire('p1', 'a', { limit: 3, ttlMs: 0 })).rejects.toThrow('ttlMs');
    await expect(slots.acquire('p1', 'a', { limit: -1, ttlMs: 1_000 })).rejects.toThrow('limit');
    await expect(slots.acquire('p1', 'a', { limit: 1.5, ttlMs: 1_000 })).rejects.toThrow('limit');
    await expect(slots.acquire('p1', 'a', { limit: Number.NaN, ttlMs: 1_000 })).rejects.toThrow('limit');
    expect(() => new GroupConcurrency(redis, { prefix: ' ' })).toThrow('prefix');
    expect(await redis.keys(`${prefix}:*`)).toEqual([]);
  });
});

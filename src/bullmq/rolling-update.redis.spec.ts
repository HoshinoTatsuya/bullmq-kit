import { randomUUID } from 'node:crypto';

import { Queue, Worker } from 'bullmq';
import { GroupConcurrency as GroupConcurrency012 } from 'bullmq-kit-0-12';
import { acquireOrPark as acquireOrPark012, bullmqWaker as bullmqWaker012 } from 'bullmq-kit-0-12/bullmq';
import Redis from 'ioredis';

import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import { LINE_DEFAULTS } from '../group-concurrency/line-defaults.constant';
import { WAKE_OUTCOME } from '../group-concurrency/wake-outcome.constant';
import { acquireOrPark } from './acquire-or-park';
import { bullmqWaker } from './bullmq-waker';

/**
 * A rolling update: the PUBLISHED 0.12.0 (`bullmq-kit-0-12`, an npm alias in devDependencies) and this
 * version on the same Redis and the same prefix at the same time. The new structures (the priority order
 * of a line `~lp:`, the pauses `~pu`/`~ps`) have new key names, so no command of either version meets a
 * key of another type (no WRONGTYPE right after a deploy), and a line that one version changed is read by
 * the other: 0.13's priority order holds only the prioritized entries, named by sequence, so an entry 0.12
 * enters stands at priority 0, an entry it moves to another holder keeps its priority, and the members of
 * an entry it removes are dropped by 0.13 when met. 0.12 knows nothing of pauses, caps and priorities: it
 * hands off in FIFO order and ignores a pause.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('a rolling update: 0.12.0 and 0.13 on one Redis [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  const connection = () => {
    const { hostname, port } = new URL(url as string);
    return { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  };
  const until = async (check: () => Promise<boolean> | boolean, polls = 600, everyMs = 25) => {
    for (let poll = 0; poll < polls; poll += 1) {
      if (await check()) {
        return;
      }
      await sleep(everyMs);
    }
    throw new Error('the condition did not hold in time');
  };

  it('scripts of both versions on one line: entries of either are woken by either, the limit holds, no WRONGTYPE', async () => {
    const prefix = `gru-${randomUUID()}`;
    const woken: Array<[string, string]> = [];
    const line = (version: string) => ({
      wake: async (ticket: string) => {
        woken.push([version, ticket]);
        return WAKE_OUTCOME.woken;
      },
      promoteRetryMs: MINUTE,
      claimWindowMs: 5 * MINUTE,
    });
    const old = new GroupConcurrency012(redis, { prefix, line: line('0.12') });
    const now = new GroupConcurrency(redis, { prefix, line: line('0.13') });
    const slot = { limit: 2, ttlMs: MINUTE };
    const entry = (holder: string) => ({ ticket: `t-${holder}`, safetyDelayMs: MINUTE });
    try {
      expect((await now.claim('g', 'X', slot)).outcome).toBe('acquired');
      expect((await old.claim('g', 'Y', slot)).outcome).toBe('acquired');
      const parkOld = async (holder: string) => {
        const { seq } = await old.claim('g', holder, slot, entry(holder));
        await old.park('g', holder, { seq: seq as number, limit: 2, safetyDelayMs: MINUTE });
      };
      const parkNew = async (holder: string, priority: number) => {
        const { seq } = await now.claim('g', holder, slot, { ...entry(holder), priority });
        await now.park('g', holder, { seq: seq as number, limit: 2, safetyDelayMs: MINUTE });
      };
      await parkOld('A');
      await parkNew('B', 0);
      await parkNew('C', 3);
      await parkOld('D');
      expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B', 'C', 'D']);
      expect(await redis.type(`${prefix}~lp:g`)).toBe('zset');
      // Both read the same line; 0.12 counts no woken entry that is not there (no field of its metadata added).
      expect(await old.line('g')).toMatchObject({ length: 4, inTransit: 0, entitled: 0 });
      expect(await now.line('g')).toMatchObject({ length: 4, inTransit: 0, entitled: 0, paused: false });

      // 0.12 hands off in FIFO order, 0.13 by priority after it adopted D (entered by 0.12).
      await old.release('g', 'Y');
      await old.wakesSettled();
      expect(woken).toEqual([['0.12', 't-A']]);
      await now.release('g', 'X');
      await now.wakesSettled();
      expect(woken).toEqual([
        ['0.12', 't-A'],
        ['0.13', 't-B'],
      ]);
      // The woken jobs arrive at the other version: both are admitted, and the limit holds.
      expect((await now.claim('g', 'A', slot, entry('A'))).outcome).toBe('acquired');
      expect((await old.claim('g', 'B', slot, entry('B'))).outcome).toBe('acquired');
      expect(await old.count('g')).toBe(2);
      expect((await now.claim('g', 'N', slot, entry('N'))).outcome).toBe('limit');
      expect((await old.claim('g', 'M', slot, entry('M'))).outcome).toBe('limit');
      // 0.12 removed B's entry and entered M (priority 0 for 0.13); 0.13 still knows C's priority.
      woken.length = 0;
      await old.release('g', 'B');
      await old.wakesSettled();
      expect(woken).toEqual([['0.12', 't-C']]);
      await now.release('g', 'A');
      await now.wakesSettled();
      // 0.13's order is D, N, M (priority 0, FIFO), then C (priority 3): it wakes D and N for the two free
      // slots, while 0.12 had woken C for one of them by FIFO. That is the mixed window: two orders.
      expect(woken).toEqual([
        ['0.12', 't-C'],
        ['0.13', 't-D'],
        ['0.13', 't-N'],
      ]);
      // Whoever arrives first is admitted, the third is refused: the limit holds across the versions.
      expect((await old.claim('g', 'C', slot, entry('C'))).outcome).toBe('acquired');
      expect((await now.claim('g', 'D', slot, entry('D'))).outcome).toBe('acquired');
      expect((await now.claim('g', 'N', slot, entry('N'))).outcome).toBe('limit');
      expect(await now.count('g')).toBe(2);
      await old.release('g', 'C');
      await now.release('g', 'D');
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
      expect((await old.claim('g', 'N', slot, entry('N'))).outcome).toBe('acquired');
      expect((await now.claim('g', 'M', slot, entry('M'))).outcome).toBe('acquired');
      expect(await now.count('g')).toBe(2);
      // The last entry left through 0.13, which deletes its order with the line.
      expect(await redis.exists(`${prefix}~l:g`, `${prefix}~ld:g`, `${prefix}~lp:g`)).toBe(0);
      await old.release('g', 'N');
      await now.release('g', 'M');
      expect(await old.lineSummary()).toMatchObject({ groups: 0, parked: 0 });
      expect(await now.lineSummary()).toMatchObject({ groups: 0, parked: 0, pausedGroups: 0 });
    } finally {
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
    }
  }, 60_000);

  it('0.12 does not see a pause, a cap or a priority; its takes still count the line 0.13 parks into', async () => {
    const prefix = `gru-${randomUUID()}`;
    const line = { wake: async () => WAKE_OUTCOME.woken, promoteRetryMs: MINUTE, claimWindowMs: 5 * MINUTE };
    const old = new GroupConcurrency012(redis, { prefix, line });
    const now = new GroupConcurrency(redis, { prefix, line });
    try {
      await now.pause('g');
      expect(await now.acquire('g', 'A', { limit: 1, ttlMs: MINUTE })).toBe('paused');
      // The documented limit of a rolling update: an instance still on 0.12 takes the slot.
      expect(await old.acquire('g', 'A', { limit: 1, ttlMs: MINUTE })).toBe('acquired');
      expect(await now.resume('g')).toBe(true);
      const parked = await now.claim(
        'g',
        'B',
        { limit: 1, ttlMs: MINUTE, maxLineLength: 1 },
        { ticket: 't-B', safetyDelayMs: MINUTE, priority: 4 },
      );
      expect(parked.outcome).toBe('limit');
      await old.release('g', 'A');
      // 0.12's acquire stands behind the entry 0.13 entered (it counts the shared entry deadlines).
      expect(await old.acquire('g', 'Z', { limit: 1, ttlMs: MINUTE })).toBe('limit');
    } finally {
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
    }
  }, 60_000);

  it('a line only 0.12 keeps alive for a while keeps its priority order: the order outlives the line', async () => {
    const prefix = `gru-${randomUUID()}`;
    const woken: string[] = [];
    const line = {
      wake: async (ticket: string) => {
        woken.push(ticket);
        return WAKE_OUTCOME.woken;
      },
      promoteRetryMs: 1_000,
      claimWindowMs: 1_000,
    };
    const now = new GroupConcurrency(redis, { prefix, line });
    const old = new GroupConcurrency012(redis, {
      prefix,
      line: { ...line, promoteRetryMs: MINUTE, claimWindowMs: 5 * MINUTE },
    });
    const slot = { limit: 1, ttlMs: MINUTE };
    const redisNow = async () => {
      const [seconds, micros] = await redis.time();
      return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
    };
    try {
      expect((await now.claim('g', 'X', slot)).outcome).toBe('acquired');
      // 0.13 parks A (priority 5) and B (priority 1) with an entry TTL of 3 s (safety delay + claim window).
      for (const [holder, priority] of [
        ['A', 5],
        ['B', 1],
      ] as const) {
        const { seq } = await now.claim('g', holder, slot, {
          ticket: `t-${holder}`,
          safetyDelayMs: 2_000,
          priority,
        });
        await now.park('g', holder, { seq: seq as number, limit: 1, safetyDelayMs: 2_000 });
      }
      const parkedAt = await redisNow();
      // Both jobs come back on 0.12 workers, are refused and keep their places: 0.12 extends the line's keys
      // (to its own entry TTL, minutes), and knows nothing of the order key.
      for (const holder of ['A', 'B']) {
        expect(
          (await old.claim('g', holder, slot, { ticket: `t-${holder}`, safetyDelayMs: MINUTE })).outcome,
        ).toBe('limit');
      }
      const orderOutlivesLine = (await redis.pttl(`${prefix}~lp:g`)) >= (await redis.pttl(`${prefix}~l:g`));
      // No 0.13 script touches the line until the order's TTL as 0.13 last set it would have passed.
      for (let poll = 0; poll < 500 && (await redisNow()) <= parkedAt + 3_500; poll += 1) {
        await sleep(10);
      }
      await now.release('g', 'X');
      await now.wakesSettled();
      // The 0.13 script moved the order's expiry the margin past the line's again (0.12 had extended the line
      // to minutes, past the order's first expiry by much less than the margin).
      const margin = (await redis.pttl(`${prefix}~lp:g`)) - (await redis.pttl(`${prefix}~l:g`));
      // B (priority 1) before A (priority 5): the order outlived the line's old expiry with its priorities.
      expect({ orderOutlivesLine, woken }).toEqual({ orderOutlivesLine: true, woken: ['t-B'] });
      // (Two reads a few milliseconds apart, so ± 1 s.)
      expect(Math.abs(margin - LINE_DEFAULTS.ORDER_TTL_MARGIN_MS)).toBeLessThan(1_000);
    } finally {
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
    }
  }, 60_000);

  /** Both versions on one prefix, wakes recorded as `[version, ticket]`. */
  const pair = () => {
    const prefix = `gru-${randomUUID()}`;
    const woken: Array<[string, string]> = [];
    const line = (version: string) => ({
      wake: async (ticket: string) => {
        woken.push([version, ticket]);
        return WAKE_OUTCOME.woken;
      },
      promoteRetryMs: MINUTE,
      claimWindowMs: 5 * MINUTE,
    });
    const old = new GroupConcurrency012(redis, { prefix, line: line('0.12') });
    const now = new GroupConcurrency(redis, { prefix, line: line('0.13') });
    const slot = { limit: 1, ttlMs: MINUTE };
    const entry = (holder: string, priority = 0) => ({
      ticket: `t-${holder}`,
      safetyDelayMs: MINUTE,
      priority,
    });
    const park = async (version: '0.12' | '0.13', holder: string, priority = 0) => {
      if (version === '0.12') {
        const { seq } = await old.claim('g', holder, slot, entry(holder));
        await old.park('g', holder, { seq: seq as number, limit: 1, safetyDelayMs: MINUTE });
      } else {
        const { seq } = await now.claim('g', holder, slot, entry(holder, priority));
        await now.park('g', holder, { seq: seq as number, limit: 1, safetyDelayMs: MINUTE });
      }
    };
    /** `by` releases `holder`; the woken job is admitted by `admit` (the other version by default). */
    const handOff = async (
      by: '0.12' | '0.13',
      holder: string,
      admit: '0.12' | '0.13' = by === '0.12' ? '0.13' : '0.12',
    ): Promise<string> => {
      woken.length = 0;
      await (by === '0.12' ? old : now).release('g', holder);
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
      const next = (woken[0]?.[1] ?? '').slice(2);
      const taken = await (admit === '0.12' ? old : now).claim('g', next, slot, entry(next));
      expect(taken.outcome).toBe('acquired');
      return next;
    };
    const orderKey = `${prefix}~lp:g`;
    const settled = () => Promise.all([old.wakesSettled(), now.wakesSettled()]);
    return { prefix, old, now, slot, park, handOff, orderKey, settled };
  };

  it('a line without priorities, shared by both versions, never has an order key and hands off in the order of entry', async () => {
    const { old, now, slot, park, handOff, orderKey, settled } = pair();
    try {
      expect((await now.claim('g', 'X', slot)).outcome).toBe('acquired');
      const keys: number[] = [];
      for (const [version, holder] of [
        ['0.12', 'A'],
        ['0.13', 'B'],
        ['0.12', 'C'],
        ['0.13', 'D'],
      ] as const) {
        await park(version, holder);
        keys.push(await redis.exists(orderKey));
      }
      const ran: string[] = [];
      let holder = 'X';
      for (const by of ['0.12', '0.13', '0.12', '0.13'] as const) {
        holder = await handOff(by, holder);
        ran.push(holder);
        keys.push(await redis.exists(orderKey));
      }
      expect(ran).toEqual(['A', 'B', 'C', 'D']);
      expect(keys).toEqual(keys.map(() => 0));
      await old.release('g', holder);
    } finally {
      await settled();
    }
  }, 60_000);

  it.each([
    ['0.12 parks first', true],
    ['0.13 parks first', false],
  ] as const)(
    'a line with an order (%s): 0.12 entries stand at priority 0, and 0.13 deletes the order once 0.12 removed the last prioritized entry',
    async (_name, oldFirst) => {
      const { old, now, slot, park, handOff, orderKey, settled } = pair();
      try {
        expect((await now.claim('g', 'X', slot)).outcome).toBe('acquired');
        if (oldFirst) {
          await park('0.12', 'O1');
          expect(await redis.exists(orderKey)).toBe(0);
          // The first prioritized entry builds the order over the entry 0.12 made.
          await park('0.13', 'P', 5);
        } else {
          await park('0.13', 'P', 5);
          await park('0.12', 'O1');
        }
        await park('0.12', 'O2');
        expect(await redis.exists(orderKey)).toBe(1);
        // 0.13 hands off by priority: both entries of 0.12 (priority 0) go before P. (0.12 would refuse O1
        // when P is older: it admits by the line's FIFO order, the documented window of two orders.)
        expect(await handOff('0.13', 'X', '0.13')).toBe('O1');
        // The last prioritized entry leaves through 0.12, which does not know the order.
        expect(await old.unpark('g', 'P')).toBe(true);
        expect(await redis.exists(orderKey)).toBe(1);
        // The next 0.13 script finds P's members at the head of the order without an entry and removes them:
        // the order key is gone.
        await now.sweepLines();
        expect(await redis.exists(orderKey)).toBe(0);
        expect(await handOff('0.13', 'O1', '0.13')).toBe('O2');
        await old.release('g', 'O2');
      } finally {
        await settled();
      }
    },
    60_000,
  );

  it('an entry 0.12 moved to another holder in a line with an order is found by the hand-off and woken in its place', async () => {
    const { old, orderKey, settled, prefix } = pair();
    const two = { limit: 2, ttlMs: MINUTE };
    const woken: string[] = [];
    const watch = new GroupConcurrency(redis, {
      prefix,
      line: {
        wake: async (ticket: string) => {
          woken.push(ticket);
          return WAKE_OUTCOME.woken;
        },
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
      },
    });
    try {
      for (const holder of ['X1', 'X2']) {
        expect((await watch.claim('g', holder, two)).outcome).toBe('acquired');
      }
      const enter = async (holder: string, priority: number) => {
        const { seq } = await watch.claim('g', holder, two, {
          ticket: `t-${holder}`,
          safetyDelayMs: MINUTE,
          priority,
        });
        await watch.park('g', holder, { seq: seq as number, limit: 2, safetyDelayMs: MINUTE });
      };
      await enter('A', 0);
      await enter('B', 0);
      await enter('P', 5);
      expect(await redis.exists(orderKey)).toBe(1);
      // A's job comes back to a 0.12 worker under another holder: 0.12 moves the entry, keeping its place.
      expect((await old.claim('g', 'A2', two, { ticket: 't-A', safetyDelayMs: MINUTE })).outcome).toBe(
        'limit',
      );
      expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A2', 'B', 'P']);
      // The moved entry is still the oldest of priority 0: the first free slot goes to it (under its new
      // holder), the next to B, neither to P (priority 5).
      await watch.release('g', 'X1');
      await watch.wakesSettled();
      expect(woken).toEqual(['t-A']);
      await watch.release('g', 'X2');
      await watch.wakesSettled();
      expect(woken).toEqual(['t-A', 't-B']);
    } finally {
      await watch.wakesSettled();
      await settled();
    }
  }, 60_000);

  it.each([
    ['of priority 0', 0, 5],
    ['of a priority above 0', 5, 7],
  ] as const)(
    'an entry %s that 0.12 moved to another holder and woke counts as woken for 0.13: no more jobs in transit than free slots',
    async (_name, moved, last) => {
      const prefix = `gru-${randomUUID()}`;
      const two = { limit: 2, ttlMs: MINUTE };
      const woken: Array<[string, string]> = [];
      const line = (version: string) => ({
        wake: async (ticket: string) => {
          woken.push([version, ticket]);
          return WAKE_OUTCOME.woken;
        },
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
      });
      const old = new GroupConcurrency012(redis, { prefix, line: line('0.12') });
      const now = new GroupConcurrency(redis, { prefix, line: line('0.13') });
      const settled = () => Promise.all([old.wakesSettled(), now.wakesSettled()]);
      try {
        for (const holder of ['X1', 'X2']) {
          expect((await now.claim('g', holder, two)).outcome).toBe('acquired');
        }
        // A (the entry 0.12 will move) and B at one priority, C at a later one: the line has an order, and
        // 0.12's FIFO and 0.13's order agree (A, B, C), so only the move can make them differ.
        for (const [holder, priority] of [
          ['A', moved],
          ['B', moved],
          ['C', last],
        ] as const) {
          const { seq } = await now.claim('g', holder, two, {
            ticket: `t-${holder}`,
            safetyDelayMs: MINUTE,
            priority,
          });
          await now.park('g', holder, { seq: seq as number, limit: 2, safetyDelayMs: MINUTE });
        }
        expect(await redis.exists(`${prefix}~lp:g`)).toBe(1);
        // A's job comes back to a 0.12 worker under another holder: refused, the entry moves (keeping its
        // sequence); then 0.12 frees a slot and wakes the oldest entry, A2.
        expect((await old.claim('g', 'A2', two, { ticket: 't-A', safetyDelayMs: MINUTE })).outcome).toBe(
          'limit',
        );
        expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A2', 'B', 'C']);
        await old.release('g', 'X1');
        await settled();
        expect(woken).toEqual([['0.12', 't-A']]);
        // One slot is free and A2's job travels to it. 0.13's hand-offs (a sweep, a release of nothing) find
        // A2 woken in A's place and wake nobody else.
        await now.sweepLines();
        await now.release('g', 'nobody');
        await settled();
        const snapshot = await now.line('g');
        expect({ woken, free: snapshot.free, inTransit: snapshot.inTransit }).toEqual({
          woken: [['0.12', 't-A']],
          free: 1,
          inTransit: 1,
        });
        // A2's job arrives at 0.13 and takes the slot; the next free slot goes to B.
        expect(
          (await now.claim('g', 'A2', two, { ticket: 't-A', safetyDelayMs: MINUTE, priority: moved }))
            .outcome,
        ).toBe('acquired');
        await now.release('g', 'X2');
        await settled();
        expect(woken.slice(1)).toEqual([['0.13', 't-B']]);
      } finally {
        await settled();
      }
    },
    60_000,
  );

  it('0.12 removes a prioritized entry behind the head of the order: the hand-off drops its members and wakes the next entry', async () => {
    const prefix = `gru-${randomUUID()}`;
    const woken: string[] = [];
    const line = {
      wake: async (ticket: string) => {
        woken.push(ticket);
        return WAKE_OUTCOME.woken;
      },
      promoteRetryMs: MINUTE,
      claimWindowMs: 5 * MINUTE,
    };
    const old = new GroupConcurrency012(redis, { prefix, line });
    const now = new GroupConcurrency(redis, { prefix, line });
    const three = { limit: 3, ttlMs: MINUTE };
    try {
      for (const holder of ['X1', 'X2', 'X3']) {
        expect((await now.claim('g', holder, three)).outcome).toBe('acquired');
      }
      for (const [holder, priority] of [
        ['P1', 1],
        ['P2', 2],
        ['P3', 3],
      ] as const) {
        const { seq } = await now.claim('g', holder, three, {
          ticket: `t-${holder}`,
          safetyDelayMs: MINUTE,
          priority,
        });
        await now.park('g', holder, { seq: seq as number, limit: 3, safetyDelayMs: MINUTE });
      }
      // The job of P2 is gone and a 0.12 instance removes its entry: its members stay in the order, behind P1.
      expect(await old.unpark('g', 'P2')).toBe(true);
      await now.release('g', 'X1');
      await now.wakesSettled();
      expect(woken).toEqual(['t-P1']);
      expect(await redis.zcard(`${prefix}~lp:g`)).toBe(6);
      // Two slots free: P1 (woken) and the next live entry, P3; P2's members are dropped on the way.
      await now.release('g', 'X2');
      await now.wakesSettled();
      expect(woken).toEqual(['t-P1', 't-P3']);
      expect(await now.line('g')).toMatchObject({ length: 2, inTransit: 2, free: 2 });
      expect(await redis.zcard(`${prefix}~lp:g`)).toBe(4);
    } finally {
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
    }
  }, 60_000);

  const leftoverLine = (woken: string[]) => ({
    wake: async (ticket: string) => {
      woken.push(ticket);
      return WAKE_OUTCOME.woken;
    },
    promoteRetryMs: 10 * MINUTE,
    claimWindowMs: 10 * MINUTE,
  });

  it.each([
    [6, 1, false],
    [6, 2, false],
    [8, 1, true],
  ])(
    'members of %i prioritized entries 0.12 removed hide %i entries of priority 0 (a live priority-7 entry too: %s): a release wakes the oldest one at once',
    async (removed, zeros, withLive) => {
      const prefix = `gru-${randomUUID()}`;
      const woken: string[] = [];
      const old = new GroupConcurrency012(redis, { prefix, line: leftoverLine(woken) });
      const now = new GroupConcurrency(redis, { prefix, line: leftoverLine(woken) });
      const one = { limit: 1, ttlMs: 30 * MINUTE };
      const enter = async (holder: string, priority: number) => {
        const { seq } = await now.claim('g', holder, one, {
          ticket: `t-${holder}`,
          safetyDelayMs: 30 * MINUTE,
          priority,
        });
        await now.park('g', holder, { seq: seq as number, limit: 1, safetyDelayMs: 30 * MINUTE });
      };
      try {
        expect((await now.claim('g', 'X', one)).outcome).toBe('acquired');
        for (let i = 0; i < removed; i += 1) {
          await enter(`P${i}`, 5);
        }
        if (withLive) {
          await enter('Q', 7);
        }
        for (let i = 0; i < zeros; i += 1) {
          await enter(`Z${i}`, 0);
        }
        // The jobs of P0.. are gone and a 0.12 instance removes their entries: their members stay behind.
        for (let i = 0; i < removed; i += 1) {
          expect(await old.unpark('g', `P${i}`)).toBe(true);
        }
        expect(await redis.zcount(`${prefix}~lp:g`, 1, LINE_DEFAULTS.MAX_PRIORITY)).toBe(
          removed + (withLive ? 1 : 0),
        );
        await now.release('g', 'X');
        await Promise.all([old.wakesSettled(), now.wakesSettled()]);
        // Without a sweep: the slot goes to the oldest entry of priority 0 in the same script.
        expect(woken).toEqual(['t-Z0']);
        expect(await now.line('g')).toMatchObject({ free: 1, inTransit: 1 });
      } finally {
        await Promise.all([old.wakesSettled(), now.wakesSettled()]);
      }
    },
    60_000,
  );

  it('members 0.12 left behind a live head of the order (out of reach of the head trim) still let an entry of priority 0 have a free slot', async () => {
    const prefix = `gru-${randomUUID()}`;
    const woken: string[] = [];
    const old = new GroupConcurrency012(redis, { prefix, line: leftoverLine(woken) });
    const now = new GroupConcurrency(redis, { prefix, line: leftoverLine(woken) });
    const two = { limit: 2, ttlMs: 30 * MINUTE };
    const enter = async (holder: string, priority: number) => {
      const { seq } = await now.claim('g', holder, two, {
        ticket: `t-${holder}`,
        safetyDelayMs: 30 * MINUTE,
        priority,
      });
      await now.park('g', holder, { seq: seq as number, limit: 2, safetyDelayMs: 30 * MINUTE });
    };
    try {
      for (const holder of ['X1', 'X2']) {
        expect((await now.claim('g', holder, two)).outcome).toBe('acquired');
      }
      await enter('L', 1);
      for (let i = 0; i < 10; i += 1) {
        await enter(`P${i}`, 2);
      }
      await enter('Z', 0);
      for (let i = 0; i < 10; i += 1) {
        expect(await old.unpark('g', `P${i}`)).toBe(true);
      }
      await now.release('g', 'X1');
      await now.wakesSettled();
      expect(woken).toHaveLength(1);
      // The second slot: the walk of the order passes L (woken) and drops the ten leftovers (more than the walk's budget of
      // 4 per free slot, which they do not spend), which hid Z
      // from the count of entries of priority 0, and the walk of those entries runs again and finds it.
      await now.release('g', 'X2');
      await now.wakesSettled();
      expect(woken).toHaveLength(2);
      expect([...woken].sort()).toEqual(['t-L', 't-Z']);
      expect(await now.line('g')).toMatchObject({ length: 2, free: 2, inTransit: 2 });
      expect(await redis.zcard(`${prefix}~lp:g`)).toBe(2);
    } finally {
      await Promise.all([old.wakesSettled(), now.wakesSettled()]);
    }
  }, 60_000);

  it.each([
    ['six leftovers at the head of the order', 7, false],
    ['three leftovers behind a live woken head', 5, true],
  ])(
    'a woken prioritized entry is admitted: %s never count it past its place',
    async (_label, limit, withLive) => {
      const prefix = `gru-${randomUUID()}`;
      const woken: string[] = [];
      const old = new GroupConcurrency012(redis, { prefix, line: leftoverLine(woken) });
      const now = new GroupConcurrency(redis, { prefix, line: leftoverLine(woken) });
      const slot = { limit, ttlMs: 30 * MINUTE };
      const removed = withLive ? 3 : 6;
      const enter = async (holder: string, priority: number) => {
        const { seq } = await now.claim('g', holder, slot, {
          ticket: `t-${holder}`,
          safetyDelayMs: 30 * MINUTE,
          priority,
        });
        await now.park('g', holder, { seq: seq as number, limit, safetyDelayMs: 30 * MINUTE });
      };
      try {
        for (let i = 0; i < limit; i += 1) {
          expect((await now.claim('g', `X${i}`, slot)).outcome).toBe('acquired');
        }
        if (withLive) {
          await enter('L', 1);
        }
        for (let i = 0; i < removed; i += 1) {
          await enter(`S${i}`, 2);
        }
        await enter('E', 3);
        for (let i = 0; i < limit; i += 1) {
          await now.release('g', `X${i}`);
        }
        await now.wakesSettled();
        expect(woken).toHaveLength(removed + 1 + (withLive ? 1 : 0));
        // 0.12 admits the woken S0.. in FIFO order: their entries leave the line, their members stay.
        for (let i = 0; i < removed; i += 1) {
          const taken = await old.claim('g', `S${i}`, slot, {
            ticket: `t-S${i}`,
            safetyDelayMs: 30 * MINUTE,
          });
          expect(taken.outcome).toBe('acquired');
        }
        expect(await redis.zcount(`${prefix}~lp:g`, 1, LINE_DEFAULTS.MAX_PRIORITY)).toBe(
          removed + 1 + (withLive ? 1 : 0),
        );
        const e = await now.claim('g', 'E', slot, { ticket: 't-E', safetyDelayMs: 30 * MINUTE, priority: 3 });
        expect(e.outcome).toBe('acquired');
      } finally {
        await Promise.all([old.wakesSettled(), now.wakesSettled()]);
      }
    },
    60_000,
  );

  it('0.12 empties a line that has an order: the next 0.13 script deletes the order left behind', async () => {
    const { prefix, old, now, slot, park, orderKey, settled } = pair();
    try {
      expect((await now.claim('g', 'X', slot)).outcome).toBe('acquired');
      await park('0.13', 'P', 5);
      expect(await old.unpark('g', 'P')).toBe(true);
      expect(await redis.exists(`${prefix}~l:g`)).toBe(0);
      expect(await redis.exists(orderKey)).toBe(1);
      // Any line script of 0.13 on the group: here a take of the holder that already holds.
      expect((await now.claim('g', 'X', slot)).outcome).toBe('held');
      expect(await redis.exists(orderKey)).toBe(0);
      await park('0.13', 'A');
      await park('0.12', 'B');
      expect(await redis.exists(orderKey)).toBe(0);
      expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B']);
    } finally {
      await settled();
    }
  }, 60_000);

  it.each([
    ['0.12', '0.13'],
    ['0.13', '0.12'],
  ] as const)(
    'BullMQ workers of both versions park into one line of one group (jobs of %s first): every job completes, the limit holds',
    async (first, _second) => {
      const prefix = `gru-${randomUUID()}`;
      const oldQueue = new Queue(`q-${randomUUID()}`, { connection: connection() });
      const newQueue = new Queue(`q-${randomUUID()}`, { connection: connection() });
      const wakes: Array<[string, string]> = [];
      const recorded =
        (version: string, inner: (ticket: string, context: { confirmed: boolean }) => Promise<string>) =>
        async (ticket: string, context: { confirmed: boolean }) => {
          if (!context.confirmed) {
            wakes.push([version, ticket.startsWith(oldQueue.qualifiedName) ? 'old-job' : 'new-job']);
          }
          return await inner(ticket, context);
        };
      const old = new GroupConcurrency012(redis, {
        prefix,
        line: {
          wake: recorded('0.12', bullmqWaker012([oldQueue, newQueue])) as never,
          promoteRetryMs: MINUTE,
          claimWindowMs: 5 * MINUTE,
        },
      });
      const now = new GroupConcurrency(redis, {
        prefix,
        line: {
          wake: recorded('0.13', bullmqWaker([oldQueue, newQueue])) as never,
          promoteRetryMs: MINUTE,
          claimWindowMs: 5 * MINUTE,
        },
      });
      const slot = { limit: 3, ttlMs: MINUTE };
      let active = 0;
      let peak = 0;
      const work = async () => {
        active += 1;
        peak = Math.max(peak, active);
        await sleep(15);
        active -= 1;
      };
      const workers = [
        new Worker(
          oldQueue.name,
          async (job, token) => {
            const holder = `${job.queueQualifiedName}:${job.id}`;
            const taken = await acquireOrPark012(job, token, { slots: old, group: 'g', holder, slot });
            await old.withAcquiredSlot('g', holder, taken, MINUTE, work);
          },
          { connection: connection(), concurrency: 4 },
        ),
        new Worker(
          newQueue.name,
          async (job, token) => {
            const holder = `${job.queueQualifiedName}:${job.id}`;
            const taken = await acquireOrPark(job, token, { slots: now, group: 'g', holder, slot });
            await now.withAcquiredSlot('g', holder, taken, MINUTE, work);
          },
          { connection: connection(), concurrency: 4 },
        ),
      ];
      const failures: string[] = [];
      for (const worker of workers) {
        worker.on('failed', (_job, error) => {
          failures.push(error.message);
        });
      }
      try {
        // The slots are held outside BullMQ while the line fills, in blocks larger than the limit, so the
        // hand-offs cross from one version to the other in both directions whatever the timing.
        for (const holder of ['X1', 'X2', 'X3']) {
          expect((await now.claim('g', holder, slot)).outcome).toBe('acquired');
        }
        // The line fills with blocks of the first version's jobs and the other's in turn, and the first
        // release is the first version's: both orders of a rolling update (which side parked first).
        const [a, b] = first === '0.12' ? [oldQueue, newQueue] : [newQueue, oldQueue];
        const [releaseA, releaseB] =
          first === '0.12'
            ? [(holder: string) => old.release('g', holder), (holder: string) => now.release('g', holder)]
            : [(holder: string) => now.release('g', holder), (holder: string) => old.release('g', holder)];
        let parked = 0;
        for (const queue of [a, b, a, b]) {
          await queue.addBulk(Array.from({ length: 5 }, () => ({ name: 'w', data: {} })));
          parked += 5;
          await until(async () => (await redis.zcard(`${prefix}~l:g`)) === parked);
        }
        await releaseA('X1');
        await releaseB('X2');
        await releaseA('X3');
        await until(
          async () =>
            (await oldQueue.getCompletedCount()) === 10 && (await newQueue.getCompletedCount()) === 10,
        );
        expect(failures).toEqual([]);
        expect(peak).toBeLessThanOrEqual(3);
        expect(wakes).toContainEqual(['0.12', 'new-job']);
        expect(wakes).toContainEqual(['0.13', 'old-job']);
        for (const queue of [oldQueue, newQueue]) {
          const jobs = await queue.getJobs(['completed'], 0, -1);
          expect(jobs.map((job) => job.attemptsMade)).toEqual(jobs.map(() => 1));
        }
        expect(await redis.zcard(`${prefix}~l:g`)).toBe(0);
      } finally {
        await Promise.all(workers.map((worker) => worker.close()));
        await Promise.all([old.wakesSettled(), now.wakesSettled()]);
        for (const queue of [oldQueue, newQueue]) {
          await queue.obliterate({ force: true });
          await queue.close();
        }
      }
    },
    60_000,
  );
});

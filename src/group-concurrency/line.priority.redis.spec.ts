import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { LINE_DEFAULTS } from './line-defaults.constant';
import type { LineOptions } from './line-options.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Priorities inside a group's line on a REAL Redis, BullMQ's convention: 0 (no priority) first, then 1,
 * 2, … (a lower number first), FIFO within one priority. The hand-off, the admission of a claim, the gone
 * entries and their look-ahead and the sweep follow that order; the oldest age stays the age of the
 * oldest entry, whatever its priority.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('GroupConcurrency parking: priorities inside a line [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let woken: string[];
  let gone: Set<string>;
  let made: GroupConcurrency[];

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gpri-${randomUUID()}`;
    woken = [];
    gone = new Set();
    made = [];
  });
  afterEach(async () => {
    await Promise.all(made.map((slots) => slots.wakesSettled()));
  });

  const make = (line: Partial<LineOptions> = {}) => {
    const slots = new GroupConcurrency(redis, {
      prefix,
      line: {
        wake: async (ticket): Promise<WakeOutcome> => {
          woken.push(ticket);
          return gone.has(ticket) ? WAKE_OUTCOME.gone : WAKE_OUTCOME.woken;
        },
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
        ...line,
      },
    });
    made.push(slots);
    return slots;
  };
  const slot = { limit: 1, ttlMs: MINUTE };
  const park = async (slots: GroupConcurrency, holder: string, priority: number, limit = 1) => {
    const refused = await slots.claim(
      'g',
      holder,
      { limit, ttlMs: MINUTE },
      { ticket: `t-${holder}`, safetyDelayMs: MINUTE, priority },
    );
    if (refused.seq === null) {
      throw new Error(`${holder} was admitted, not parked`);
    }
    await slots.park('g', holder, { seq: refused.seq, limit, safetyDelayMs: MINUTE });
    return refused;
  };
  const redisNow = async () => {
    const [seconds, micros] = await redis.time();
    return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
  };

  it('the line hands off by priority, FIFO within a priority, 0 before every other priority', async () => {
    const slots = make();
    expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
    const parked: Array<[string, number]> = [
      ['A', 5],
      ['B', 0],
      ['C', 1],
      ['D', 5],
      ['E', 0],
      ['F', 1],
    ];
    for (const [holder, priority] of parked) {
      await park(slots, holder, priority);
    }
    // The line itself stays in the order of entry: its head is the oldest entry.
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B', 'C', 'D', 'E', 'F']);
    const ran: string[] = [];
    let holder = 'X';
    for (let turn = 0; turn < parked.length; turn += 1) {
      woken = [];
      await slots.release('g', holder);
      await slots.wakesSettled();
      expect(woken).toHaveLength(1);
      holder = (woken[0] as string).slice(2);
      const priority = (parked.find(([name]) => name === holder) as [string, number])[1];
      const taken = await slots.claim('g', holder, slot, {
        ticket: `t-${holder}`,
        safetyDelayMs: MINUTE,
        priority,
      });
      expect(taken.outcome).toBe('acquired');
      ran.push(holder);
    }
    expect(ran).toEqual(['B', 'E', 'C', 'F', 'A', 'D']);
  });

  it('a claim stands behind entries of its own or a higher priority: positions and admissions follow the order', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    await park(slots, 'A', 5);
    await park(slots, 'B', 5);
    expect(
      await slots.claim('g', 'C', slot, { ticket: 't-C', safetyDelayMs: MINUTE, priority: 1 }),
    ).toMatchObject({
      outcome: 'limit',
      position: 0,
    });
    expect(
      await slots.claim('g', 'D', slot, { ticket: 't-D', safetyDelayMs: MINUTE, priority: 5 }),
    ).toMatchObject({
      outcome: 'limit',
      position: 3,
    });
    // Without an entry (no priority known) a caller stands at the end.
    expect(await slots.claim('g', 'N', slot)).toMatchObject({ outcome: 'limit', position: 4 });
    expect((await slots.line('g')).length).toBe(4);
    // One slot frees: C is entitled (the highest priority), A is not, a newcomer of priority 1 stands behind C.
    await slots.release('g', 'X');
    expect(await slots.claim('g', 'A', slot)).toMatchObject({ outcome: 'limit', position: 1 });
    expect(
      await slots.claim('g', 'M', slot, { ticket: 't-M', safetyDelayMs: MINUTE, priority: 1 }),
    ).toMatchObject({
      outcome: 'limit',
      position: 1,
    });
    expect(
      (await slots.claim('g', 'C', slot, { ticket: 't-C', safetyDelayMs: MINUTE, priority: 1 })).outcome,
    ).toBe('acquired');
  });

  it('a higher-priority caller takes a slot a woken lower-priority job travels to; that job keeps its place', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const a = await park(slots, 'A', 5);
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A']);
    // Same priority: it stands behind the woken entry.
    expect(
      (await slots.claim('g', 'S', slot, { ticket: 't-S', safetyDelayMs: MINUTE, priority: 5 })).outcome,
    ).toBe('limit');
    expect(
      (await slots.claim('g', 'H', slot, { ticket: 't-H', safetyDelayMs: MINUTE, priority: 1 })).outcome,
    ).toBe('acquired');
    expect(
      await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE, priority: 5 }),
    ).toMatchObject({
      outcome: 'limit',
      position: 0,
      seq: a.seq,
    });
  });

  it('a claim with a new priority moves its entry and keeps its sequence', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const a = await park(slots, 'A', 1);
    await park(slots, 'B', 3);
    // A was first by priority and by entry; with priority 5 it stands behind B, keeping its sequence.
    const moved = await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE, priority: 5 });
    expect(moved).toMatchObject({ outcome: 'limit', position: 1, seq: a.seq });
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-B']);
  });

  it('gone entries in front are cleared by priority order and the live entry behind them is woken', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    // The live entry is the OLDEST, but its priority is lower: in FIFO order it would be woken first.
    await park(slots, 'L', 7);
    for (let index = 0; index < 40; index += 1) {
      await park(slots, `G${index}`, 0);
      gone.add(`t-G${index}`);
    }
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(woken[0]).toBe('t-G0');
    expect(woken.filter((ticket) => ticket === 't-L').length).toBeGreaterThanOrEqual(1);
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['L']);
    expect(await slots.line('g')).toMatchObject({ length: 1, inTransit: 1 });
    expect(
      (await slots.claim('g', 'L', slot, { ticket: 't-L', safetyDelayMs: MINUTE, priority: 7 })).outcome,
    ).toBe('acquired');
  });

  it('the look-ahead behind gone entries follows the priority order, not the order of entry', async () => {
    const seen = new Set<string>();
    // For every check of a live entry: how many gone entries had not been woken or checked yet. A gone entry
    // leaves the line only after it was seen, so an unseen one is still in the line.
    const unseenAtLiveCheck: number[] = [];
    const slots = make({
      wake: async (ticket, { confirmed }): Promise<WakeOutcome> => {
        if (confirmed && ticket.startsWith('t-L')) {
          unseenAtLiveCheck.push([...gone].filter((each) => !seen.has(each)).length);
        }
        seen.add(ticket);
        if (!confirmed) {
          woken.push(ticket);
        }
        return gone.has(ticket) ? WAKE_OUTCOME.gone : WAKE_OUTCOME.woken;
      },
    });
    await slots.claim('g', 'X', slot);
    // In the order of entry live and gone entries alternate; by priority every gone one (0) is ahead of
    // every live one (9).
    for (let index = 0; index < 40; index += 1) {
      await park(slots, `L${index}`, 9);
      await park(slots, `G${index}`, 0);
      gone.add(`t-G${index}`);
    }
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(await redis.zcard(`${prefix}~l:g`)).toBe(40);
    expect(woken.filter((ticket) => ticket.startsWith('t-L'))).toEqual(['t-L0']);
    // Fixture control: the look-ahead did reach live entries (past the last gone one).
    expect(unseenAtLiveCheck.length).toBeGreaterThan(0);
    // By priority a live entry is checked only once every gone entry ahead of it has been seen; in the order
    // of entry it would be checked between gone entries that nobody has looked at yet.
    expect(Math.max(...unseenAtLiveCheck)).toBe(0);
  });

  it('the look-ahead behind the entitled entries counts the entries of priority 0 behind prioritized runs exactly', async () => {
    const checked: string[] = [];
    const slots = make({
      wake: async (ticket, { confirmed }): Promise<WakeOutcome> => {
        if (confirmed) {
          checked.push(ticket);
        } else {
          woken.push(ticket);
        }
        return gone.has(ticket) ? WAKE_OUTCOME.gone : WAKE_OUTCOME.woken;
      },
    });
    await slots.claim('g', 'X', slot);
    // By entry: G (0, gone), a run of 30 at priority 5, A (0), a run of 30 at 5, B (0), C (0), D (0).
    await park(slots, 'G', 0);
    gone.add('t-G');
    for (let index = 0; index < 30; index += 1) {
      await park(slots, `R${index}`, 5);
    }
    await park(slots, 'A', 0);
    for (let index = 30; index < 60; index += 1) {
      await park(slots, `R${index}`, 5);
    }
    for (const holder of ['B', 'C', 'D']) {
      await park(slots, holder, 0);
    }
    await slots.release('g', 'X');
    await slots.wakesSettled();
    // G is woken and gone; its removal entitles A (the next of priority 0), and the look-ahead (two entries
    // per gone one) checks the two behind A in the hand-off order: B and C, not A itself, not D.
    expect(woken).toEqual(['t-G', 't-A']);
    expect(checked).toEqual(['t-B', 't-C']);
  });

  it('a job with two entries in a line with an order keeps the earlier place; the later entry leaves the order too', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const first = await slots.claim('g', 'H1', slot, { ticket: 't-1', safetyDelayMs: MINUTE, priority: 0 });
    await slots.claim('g', 'H2', slot, { ticket: 't-2', safetyDelayMs: MINUTE, priority: 4 });
    expect(await redis.exists(orderKey())).toBe(1);
    // The job of t-1 comes back under H2, which holds an entry of its own (t-2's): H2 keeps the earlier
    // place, at the job's priority now (0), and no member of its later entry stays in the order.
    expect(
      await slots.claim('g', 'H2', slot, { ticket: 't-1', safetyDelayMs: MINUTE, priority: 0 }),
    ).toMatchObject({ outcome: 'limit', position: 0, seq: first.seq });
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['H2']);
    expect(await redis.exists(orderKey())).toBe(0);
  });

  it.each([
    ['of priority 0, behind a prioritized one', 0],
    ['of a priority above 0', 9],
  ] as const)(
    'more expired entries than one prune batch ahead of live ones %s: the hand-off removes the rest and wakes the first live one',
    async (_name, priority) => {
      const slots = make();
      await slots.claim('g', 'X', slot);
      if (priority === 0) {
        await park(slots, 'Q', 9);
        // A sequence is the entry time in µs (at least): 10 ms leave room for the expired entries between Q and L.
        await sleep(10);
      }
      const l = await park(slots, 'L', priority);
      await park(slots, 'M', priority);
      // PRUNE_BATCH + 3 entries of the same priority that expired unattended, ahead of L: the script's prune
      // removes one batch, the hand-off meets the rest.
      const past = Date.now() - MINUTE;
      const pipeline = redis.pipeline();
      for (let index = 0; index < LINE_DEFAULTS.PRUNE_BATCH + 3; index += 1) {
        const member = `dead${index}`;
        const seq = (l.seq as number) - 2_000 + index;
        pipeline.zadd(`${prefix}~l:g`, seq, member);
        pipeline.zadd(`${prefix}~ld:g`, past, member);
        pipeline.hset(`${prefix}~lm:g`, `t:${member}`, `t-${member}`, `k:t-${member}`, member);
        if (priority > 0) {
          const key = String(seq).padStart(17, '0');
          pipeline.zadd(orderKey(), priority, key, seq, `#${key}`);
        }
      }
      await pipeline.exec();
      if (priority === 0) {
        // Fixture control: the expired entries stand between Q and L in the line.
        expect((await redis.zrange(`${prefix}~l:g`, 0, 1))[0]).toBe('Q');
      }
      await slots.release('g', 'X');
      await slots.wakesSettled();
      expect(woken).toEqual(['t-L']);
      expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(
        priority === 0 ? ['Q', 'L', 'M'] : ['L', 'M'],
      );
      expect(await redis.zcard(orderKey())).toBe(priority === 0 ? 2 : 4);
    },
  );

  it('behind a run of prioritized entries of any length from 1 to 40, the hand-off wakes the first entry of priority 0 after it', async () => {
    const slots = make();
    const lengths = Array.from({ length: 40 }, (_, index) => index + 1);
    for (const length of lengths) {
      const group = `run${length}`;
      const enter = (holder: string, priority: number) =>
        slots.claim(group, holder, slot, { ticket: `t-${group}-${holder}`, safetyDelayMs: MINUTE, priority });
      await slots.claim(group, 'X', slot);
      for (let index = 0; index < length; index += 1) {
        await enter(`R${index}`, 1 + (index % 3));
      }
      await enter('Z1', 0);
      await enter('Z2', 0);
      await enter('R-last', 2);
    }
    for (const length of lengths) {
      await slots.release(`run${length}`, 'X');
    }
    await slots.wakesSettled();
    expect([...woken].sort()).toEqual(lengths.map((length) => `t-run${length}-Z1`).sort());
  });

  it('a sweep hands a slot freed without a release (clear) to the highest priority', async () => {
    const slots = make();
    expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
    await park(slots, 'A', 3);
    await park(slots, 'B', 1);
    await park(slots, 'C', 2);
    expect(await slots.clear('g')).toBe(1);
    expect(woken).toEqual([]);
    expect((await slots.sweepLines()).woke).toBe(1);
    expect(woken).toEqual(['t-B']);
  });

  it('the oldest age is the age of the oldest entry, not of the head by priority', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const old = await park(slots, 'OLD', 9);
    await sleep(60);
    await park(slots, 'NEW', 0);
    const before = await redisNow();
    const [snapshot, summary] = [await slots.line('g'), await slots.lineSummary()];
    const after = await redisNow();
    const born = Math.floor((old.seq as number) / 1000);
    expect(snapshot.oldestAgeMs as number).toBeGreaterThanOrEqual(before - born);
    expect(snapshot.oldestAgeMs as number).toBeLessThanOrEqual(after - born);
    expect(summary.oldestAgeMs as number).toBeGreaterThanOrEqual(before - born);
    expect(summary.oldestAgeMs as number).toBeLessThanOrEqual(after - born);
  });

  it('the wake ceiling holds with priorities: a limit raised under a long prioritized line', async () => {
    let inFlight = 0;
    let peak = 0;
    const slots = make({
      wakeConcurrency: 4,
      wake: async (ticket) => {
        inFlight += 1;
        peak = Math.max(peak, inFlight);
        woken.push(ticket);
        await sleep(5);
        inFlight -= 1;
        return WAKE_OUTCOME.woken;
      },
    });
    await slots.claim('g', 'X', slot);
    for (let index = 0; index < 30; index += 1) {
      await park(slots, `P${index}`, 30 - index);
    }
    await slots.claim('g', 'X', { limit: Number.POSITIVE_INFINITY, ttlMs: MINUTE });
    await slots.wakesSettled();
    expect(peak).toBeLessThanOrEqual(4);
    expect(woken).toHaveLength(30);
    // The first four started in priority order: the highest priority went first.
    expect(woken.slice(0, 4)).toEqual(['t-P29', 't-P28', 't-P27', 't-P26']);
  });

  const orderKey = () => `${prefix}~lp:g`;
  const handOffOrder = async (slots: GroupConcurrency, count: number, first = 'X') => {
    const ran: string[] = [];
    let holder = first;
    for (let turn = 0; turn < count; turn += 1) {
      woken = [];
      await slots.release('g', holder);
      await slots.wakesSettled();
      holder = (woken[0] as string).slice(2);
      const taken = await slots.claim('g', holder, slot, { ticket: `t-${holder}`, safetyDelayMs: MINUTE });
      expect(taken.outcome).toBe('acquired');
      ran.push(holder);
    }
    return ran;
  };

  it('a line without a priority has no order key; the first prioritized entry creates it with its own members only, and the order holds', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    await park(slots, 'A', 0);
    await park(slots, 'B', 0);
    expect(await redis.exists(orderKey())).toBe(0);
    const c = await park(slots, 'C', 5);
    // The order holds C alone: its sequence scored by its priority, and by the sequence itself.
    const key = String(c.seq).padStart(17, '0');
    expect(await redis.zrange(orderKey(), 0, -1, 'WITHSCORES')).toEqual([key, '5', `#${key}`, String(c.seq)]);
    expect(await redis.pttl(orderKey())).toBeGreaterThanOrEqual(await redis.pttl(`${prefix}~l:g`));
    // A newcomer of priority 0 stands ahead of C.
    expect(await park(slots, 'D', 0)).toMatchObject({ outcome: 'limit', position: 2 });
    expect(await handOffOrder(slots, 2)).toEqual(['A', 'B']);
    expect(await redis.exists(orderKey())).toBe(1);
    // D's admission left only C, of priority 5: the order stays while a priority above 0 is in the line.
    expect(await handOffOrder(slots, 1, 'B')).toEqual(['D']);
    expect(await redis.exists(orderKey())).toBe(1);
    expect(await handOffOrder(slots, 1, 'D')).toEqual(['C']);
    expect(await redis.exists(orderKey(), `${prefix}~l:g`)).toBe(0);
  });

  it('a claim that gives a parked entry a priority builds the order: the entry moves behind the priority-0 entries', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const a = await park(slots, 'A', 0);
    await park(slots, 'B', 0);
    await park(slots, 'E', 0);
    expect(await redis.exists(orderKey())).toBe(0);
    const moved = await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE, priority: 3 });
    expect(moved).toMatchObject({ outcome: 'limit', position: 2, seq: a.seq });
    expect(await redis.exists(orderKey())).toBe(1);
    expect(await handOffOrder(slots, 3)).toEqual(['B', 'E', 'A']);
  });

  it.each([
    ['unparked', 'unpark'],
    ['claimed again at priority 0', 'claim'],
    ['moved to the line of another group', 'leave'],
    ['expired', 'expiry'],
  ] as const)(
    'the order key is deleted when the last prioritized entry leaves the line (%s); the line hands off FIFO again',
    async (_name, how) => {
      const slots = make({ claimWindowMs: 1_000, promoteRetryMs: 1_000 });
      await slots.claim('g', 'X', slot);
      await park(slots, 'A', 0);
      const c = await slots.claim(
        'g',
        'C',
        slot,
        // Only C may expire: a short safety delay; A and B keep theirs.
        { ticket: 't-C', safetyDelayMs: how === 'expiry' ? 200 : MINUTE, priority: 5 },
      );
      await slots.park('g', 'C', {
        seq: c.seq as number,
        limit: 1,
        safetyDelayMs: how === 'expiry' ? 200 : MINUTE,
      });
      // C's deadline is at most its safety delay and the claim window past this moment.
      const parked = await redisNow();
      await park(slots, 'B', 0);
      expect(await redis.exists(orderKey())).toBe(1);
      if (how === 'unpark') {
        expect(await slots.unpark('g', 'C')).toBe(true);
      } else if (how === 'claim') {
        expect(
          await slots.claim('g', 'C', slot, { ticket: 't-C', safetyDelayMs: MINUTE, priority: 0 }),
        ).toMatchObject({ outcome: 'limit', position: 1 });
      } else if (how === 'leave') {
        expect(
          (await slots.claim('h', 'C', { limit: 0, ttlMs: MINUTE }, { ticket: 't-C', safetyDelayMs: MINUTE }))
            .outcome,
        ).toBe('limit');
      } else {
        // C's deadline (entry + safety delay + claim window) passes by Redis time; the next script prunes it.
        while ((await redisNow()) <= parked + 1_200) {
          await sleep(20);
        }
        expect((await slots.line('g')).length).toBe(2);
        await slots.sweepLines();
      }
      expect(await redis.exists(orderKey())).toBe(0);
      expect(await handOffOrder(slots, how === 'claim' ? 3 : 2)).toEqual(
        how === 'claim' ? ['A', 'C', 'B'] : ['A', 'B'],
      );
    },
  );

  it('with two prioritized entries the order stays when one of them leaves', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    await park(slots, 'C', 5);
    await park(slots, 'D', 2);
    await park(slots, 'A', 0);
    expect(await slots.unpark('g', 'C')).toBe(true);
    expect(await redis.exists(orderKey())).toBe(1);
    expect(await handOffOrder(slots, 2)).toEqual(['A', 'D']);
    expect(await redis.exists(orderKey())).toBe(0);
  });

  it.each([1, 2, 3])(
    'a deep line of mixed priorities (seed %i): every place counted at entry and the whole hand-off order equal a sort',
    async (seed) => {
      const slots = make({ promoteRetryMs: 10 * MINUTE, claimWindowMs: 10 * MINUTE });
      let state = seed;
      const random = () => {
        state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
        return state / 2_147_483_648;
      };
      // Runs of one priority and single entries in turn, so entries of priority 0 stand behind long runs
      // of prioritized ones and the other way round.
      const entries: Array<{ holder: string; priority: number }> = [];
      while (entries.length < 600) {
        const priority = [0, 0, 1, 2, 3][Math.floor(random() * 5)] as number;
        const run = random() < 0.2 ? 1 + Math.floor(random() * 80) : 1;
        for (let index = 0; index < run && entries.length < 600; index += 1) {
          entries.push({ holder: `E${entries.length}`, priority });
        }
      }
      await slots.claim('g', 'X', slot);
      const sorted = () =>
        [...entries.keys()]
          .filter((index) => entered.has(index))
          .sort(
            (a, b) =>
              (entries[a] as { priority: number }).priority - (entries[b] as { priority: number }).priority ||
              a - b,
          );
      const entered = new Set<number>();
      const places: string[] = [];
      const expectedPlaces: string[] = [];
      for (const [index, { holder, priority }] of entries.entries()) {
        const refused = await slots.claim('g', holder, slot, {
          ticket: `t-${holder}`,
          safetyDelayMs: MINUTE,
          priority,
        });
        // A newcomer stands behind every entry of its priority or a higher one.
        expectedPlaces.push(
          `${holder} ${[...entered].filter((other) => (entries[other] as { priority: number }).priority <= priority).length}`,
        );
        places.push(`${holder} ${refused.position}`);
        entered.add(index);
      }
      expect(places).toEqual(expectedPlaces);
      // Every entry's own place, as \`park\` reports it.
      const order = sorted().map((index) => (entries[index] as { holder: string }).holder);
      const parked: string[] = [];
      for (const holder of ['E0', 'E299', 'E599', order[0], order[300], order[599]] as string[]) {
        const seq = Number(await redis.zscore(`${prefix}~l:g`, holder));
        const { position } = await slots.park('g', holder, { seq, limit: 1, safetyDelayMs: MINUTE });
        parked.push(`${holder} ${position}`);
      }
      expect(parked).toEqual(
        ['E0', 'E299', 'E599', order[0], order[300], order[599]].map(
          (holder) => `${holder} ${order.indexOf(holder as string)}`,
        ),
      );
      // A limit raised under the line: one hand-off wakes all 600 in the hand-off order.
      woken = [];
      await slots.claim('g', 'X', { limit: Number.POSITIVE_INFINITY, ttlMs: MINUTE });
      await slots.wakesSettled();
      expect(woken).toEqual(order.map((holder) => `t-${holder}`));
    },
    120_000,
  );

  it('a priority is checked before Redis: an integer from 0 to 2^21', async () => {
    const slots = make();
    for (const priority of [-1, 1.5, 2 ** 21 + 1, Number.NaN]) {
      await expect(
        slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE, priority }),
      ).rejects.toThrow(/priority/);
    }
    expect(
      (await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE, priority: 2 ** 21 }))
        .outcome,
    ).toBe('acquired');
  });
});

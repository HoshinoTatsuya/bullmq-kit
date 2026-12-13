import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { LuaScript } from '../lua-script';
import { GroupConcurrency } from './group-concurrency';
import type { LineEvent } from './line-event.type';
import type { LineOptions } from './line-options.type';
import { LINE_SCRIPTS } from './line-scripts.constant';
import { LineSweeper } from './line-sweeper';
import { SlotLostError } from './slot-lost.error';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Parking at the script level, on a REAL Redis, without BullMQ: the waker is a recorder that answers
 * what the test tells it. What is checked is the line itself — who may take a slot (R1, R2), who is
 * woken and how often (R3), who leaves (R4), deadlines (R5), the remembered limit (R6), the index and
 * the expiry of idle lines. Times are Redis `TIME` and the order of events, not the test's clock.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('GroupConcurrency parking: the line scripts [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let woken: string[];
  let events: Array<[string, LineEvent]>;
  let answer: (ticket: string, confirmed: boolean) => WakeOutcome | Promise<WakeOutcome>;
  let made: GroupConcurrency[];

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gl-${randomUUID()}`;
    woken = [];
    events = [];
    answer = () => WAKE_OUTCOME.woken;
    made = [];
  });
  afterEach(async () => {
    // Wakes run in the background: none may outlive its test and write into the next one.
    await Promise.all(made.map((slots) => slots.wakesSettled()));
  });

  const make = (line: Partial<LineOptions> = {}) => {
    const slots = new GroupConcurrency(redis, {
      prefix,
      line: {
        wake: async (ticket, { confirmed }) => {
          woken.push(ticket);
          return await answer(ticket, confirmed);
        },
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
        onLineEvent: (group, event) => {
          events.push([group, event]);
        },
        ...line,
      },
    });
    made.push(slots);
    return slots;
  };
  const slot = { limit: 1, ttlMs: MINUTE };
  /** A refused claim enters the line; the park confirms the entry (as acquireOrPark does). */
  const park = async (
    slots: GroupConcurrency,
    holder: string,
    limit = 1,
    safetyDelayMs = MINUTE,
    group = 'g',
  ) => {
    const refused = await slots.claim(
      group,
      holder,
      { limit, ttlMs: MINUTE },
      { ticket: `t-${holder}`, safetyDelayMs },
    );
    if (refused.seq === null) {
      throw new Error(`${holder} was admitted, not parked`);
    }
    return {
      ...(await slots.park(group, holder, { seq: refused.seq, limit, safetyDelayMs })),
      seq: refused.seq,
    };
  };
  const lineOrder = () => redis.zrange(`${prefix}~l:g`, 0, -1);
  const redisNow = async () => {
    const [seconds, micros] = await redis.time();
    return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
  };

  it('R1: a newcomer is refused while the line is as long as the free slots, the head is admitted, the next is not', async () => {
    const slots = make();
    expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
    expect(await slots.claim('g', 'A', slot)).toEqual({
      outcome: 'limit',
      retryAfterMs: expect.any(Number),
      position: 0,
      seq: null,
    });
    await park(slots, 'A');
    await park(slots, 'B');
    expect(await lineOrder()).toEqual(['A', 'B']);
    await slots.release('g', 'X');
    // One slot is free and the line holds two: a newcomer stands behind them, B is not entitled.
    expect(await slots.claim('g', 'N', slot)).toMatchObject({ outcome: 'limit', position: 2 });
    expect(await slots.claim('g', 'B', slot)).toMatchObject({ outcome: 'limit', position: 1 });
    expect((await slots.claim('g', 'A', slot)).outcome).toBe('acquired');
    expect(await lineOrder()).toEqual(['B']);
    // The holder itself: held, no second slot.
    expect((await slots.claim('g', 'A', slot)).outcome).toBe('held');
    expect(await slots.count('g')).toBe(1);
    // With the line shorter than the free slots a newcomer is admitted (limit 3: 1 holder, 1 in line).
    expect((await slots.claim('g', 'N', { limit: 3, ttlMs: MINUTE })).outcome).toBe('acquired');
  });

  it('without a line the claim is a plain take: admitted below the limit, refused at it', async () => {
    const slots = make();
    expect((await slots.claim('g', 'A', { limit: 2, ttlMs: MINUTE })).outcome).toBe('acquired');
    expect((await slots.claim('g', 'B', { limit: 2, ttlMs: MINUTE })).outcome).toBe('acquired');
    expect(await slots.claim('g', 'C', { limit: 2, ttlMs: MINUTE })).toMatchObject({
      outcome: 'limit',
      position: 0,
    });
    // A refusal alone creates no line keys: only a park does.
    expect(await redis.exists(`${prefix}~l:g`, `${prefix}~ld:g`, `${prefix}~lm:g`, `${prefix}~lidx`)).toBe(0);
  });

  it('R2/R3: a release wakes exactly the head, once per promoteRetryMs, and again after it', async () => {
    const slots = make({ promoteRetryMs: 300, claimWindowMs: MINUTE });
    await slots.claim('g', 'X', { limit: 2, ttlMs: MINUTE });
    await slots.claim('g', 'Y', { limit: 2, ttlMs: MINUTE });
    for (const holder of ['A', 'B', 'C']) {
      await park(slots, holder, 2);
    }
    expect(woken).toEqual([]);
    await slots.release('g', 'X');
    expect(woken).toEqual(['t-A']);
    // A second free slot entitles B; A is stamped and is not woken twice within promoteRetryMs.
    await slots.release('g', 'Y');
    expect(woken).toEqual(['t-A', 't-B']);
    await slots.release('g', 'nobody');
    expect(woken).toEqual(['t-A', 't-B']);
    await sleep(400);
    await slots.release('g', 'nobody');
    expect(woken.slice(2).sort()).toEqual(['t-A', 't-B']);
    expect(events).toContainEqual(['g', { kind: 'wake', outcome: 'woken' }]);
  });

  it('the line is ordered by a sequence: 50 parks in one millisecond come out in the order they were issued', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    // Names whose string order is the reverse of the issue order: a millisecond score with ties would
    // order them by name.
    const holders = Array.from({ length: 50 }, (_, index) => `h${String(99 - index)}`);
    await Promise.all(holders.map((holder) => park(slots, holder)));
    expect(await lineOrder()).toEqual(holders);
  });

  it('a re-park keeps its place; an unpark by an old sequence does not remove a newer entry of the same holder', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const first = await park(slots, 'A');
    await park(slots, 'B');
    const again = await park(slots, 'A');
    expect(again.seq).toBe(first.seq);
    expect(again.position).toBe(0);
    expect(await lineOrder()).toEqual(['A', 'B']);

    expect(await slots.unpark('g', 'A', first.seq)).toBe(true);
    const newer = await park(slots, 'A');
    expect(newer.seq).toBeGreaterThan(first.seq);
    expect(await lineOrder()).toEqual(['B', 'A']);
    expect(await slots.unpark('g', 'A', first.seq)).toBe(false);
    expect(await lineOrder()).toEqual(['B', 'A']);
    expect(await slots.unpark('g', 'A')).toBe(true);
    expect(await slots.unpark('g', 'A')).toBe(false);
  });

  it('R5: a woken entry has claimWindowMs to take its slot; a check that finds it on its way renews the window, one that cannot confirm it does not', async () => {
    const slots = make({ promoteRetryMs: 200, claimWindowMs: 10_000 });
    answer = () => WAKE_OUTCOME.inTransit;
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    const parkedDeadline = Number(await redis.zscore(`${prefix}~ld:g`, 'A'));
    // Parked: the safety delay plus the window.
    expect(parkedDeadline - (await redisNow())).toBeGreaterThan(MINUTE);
    await slots.release('g', 'X');
    await slots.wakesSettled();
    const wokenDeadline = Number(await redis.zscore(`${prefix}~ld:g`, 'A'));
    expect(wokenDeadline - (await redisNow())).toBeLessThanOrEqual(10_000);
    await sleep(300);
    await slots.release('g', 'nobody');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A', 't-A']);
    expect(Number(await redis.zscore(`${prefix}~ld:g`, 'A'))).toBeGreaterThan(wokenDeadline);
    // A waker that fails confirms nothing: the window is not renewed.
    answer = () => {
      throw new Error('queue unavailable');
    };
    const confirmedDeadline = Number(await redis.zscore(`${prefix}~ld:g`, 'A'));
    await sleep(450);
    await slots.release('g', 'nobody');
    await slots.wakesSettled();
    expect(woken).toHaveLength(3);
    expect(Number(await redis.zscore(`${prefix}~ld:g`, 'A'))).toBe(confirmedDeadline);
  });

  it('an expired entry stops blocking: removed by the next call, and the entry behind it is admitted', async () => {
    const slots = make({ promoteRetryMs: 50, claimWindowMs: 50 });
    const pair = { limit: 2, ttlMs: MINUTE };
    await slots.claim('g', 'X', pair);
    await slots.claim('g', 'Y', pair);
    await park(slots, 'A', 2, 1);
    await park(slots, 'B', 2);
    await slots.release('g', 'Y');
    expect(woken).toEqual(['t-A']);
    expect((await slots.claim('g', 'B', pair)).outcome).toBe('limit');
    await sleep(200);
    expect((await slots.claim('g', 'B', pair)).outcome).toBe('acquired');
    expect(events).toContainEqual(['g', { kind: 'expired', count: 1 }]);
  });

  it('idle cleanup: the line keys and the index entry expire by the latest deadline, without any call', async () => {
    const slots = make({ promoteRetryMs: 50, claimWindowMs: 50 });
    await slots.claim('g', 'X', slot);
    await park(slots, 'A', 1, 1);
    const keys = [`${prefix}~l:g`, `${prefix}~ld:g`, `${prefix}~lm:g`, `${prefix}~lidx`, `${prefix}~lh`];
    expect(await redis.exists(...keys)).toBe(5);
    expect(await redis.zscore(`${prefix}~lidx`, 'g')).not.toBeNull();
    await sleep(250);
    expect(await redis.exists(...keys)).toBe(0);
  });

  it('an emptied line deletes its keys and leaves the index at once', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await slots.release('g', 'X');
    expect((await slots.claim('g', 'A', slot)).outcome).toBe('acquired');
    expect(await redis.exists(`${prefix}~l:g`, `${prefix}~ld:g`)).toBe(0);
    expect(await redis.zscore(`${prefix}~lidx`, 'g')).toBeNull();
    expect(await redis.zscore(`${prefix}~lh`, 'g')).toBeNull();
    // Only the sequence floor is left, for about a second (LINE_DEFAULTS.SEQ_FLOOR_MS), then nothing.
    expect(await redis.hkeys(`${prefix}~lm:g`)).toEqual(['__seq']);
    const ttl = await redis.pttl(`${prefix}~lm:g`);
    expect(ttl).toBeGreaterThan(0);
    expect(ttl).toBeLessThanOrEqual(2_000);
  });

  it('a line that empties and refills in the same server millisecond never reuses a sequence', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    // Load the scripts: EVALSHA in a pipeline needs them cached.
    await slots.unpark('g', 'nobody');
    const keys = [
      `${prefix}~lidx`,
      `${prefix}~lt`,
      `${prefix}~ltd`,
      `${prefix}~lh`,
      `${prefix}~pu`,
      `${prefix}:g`,
      `${prefix}~l:g`,
      `${prefix}~ld:g`,
      `${prefix}~lm:g`,
      `${prefix}~lp:g`,
    ];
    const claimArgs = ['H', MINUTE, 1, MINUTE, 5 * MINUTE, 'g', 't-H', 6 * MINUTE, 0, -1];
    const unparkAny = ['H', '', MINUTE, 5 * MINUTE, 'g'];
    // Enter, leave (the line empties), enter again: three scripts in one pipeline run within microseconds,
    // so the two entries are made in the same server millisecond (a MULTI would make it certain too).
    const replies = (await redis
      .pipeline()
      .evalsha(LuaScript.sha(LINE_SCRIPTS.claim), keys.length, ...keys, ...claimArgs)
      .evalsha(LuaScript.sha(LINE_SCRIPTS.unpark), keys.length, ...keys, ...unparkAny)
      .evalsha(LuaScript.sha(LINE_SCRIPTS.claim), keys.length, ...keys, ...claimArgs)
      .exec()) as Array<[Error | null, unknown[]]>;
    const first = Number(replies[0]?.[1]?.[3]);
    const second = Number(replies[2]?.[1]?.[3]);
    // Fixture control: both claims were refused and entered the line.
    expect(first).toBeGreaterThan(0);
    expect(second).toBeGreaterThan(0);
    expect(second).toBeGreaterThan(first);
    // A late unpark guarded by the first entry's sequence (a wake that found the old run gone).
    expect(await slots.unpark('g', 'H', first)).toBe(false);
    expect(await lineOrder()).toEqual(['H']);
  });

  it('R6: a claim with a higher limit wakes the newly entitled entries, and a later release hands off by that limit', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    for (const holder of ['A', 'B', 'C', 'D']) {
      await park(slots, holder);
    }
    // The limit is raised to 3 by a claim of a newcomer: refused (it stands behind four), but the two
    // entries now entitled are woken by the same script.
    expect(await slots.claim('g', 'N', { limit: 3, ttlMs: MINUTE })).toMatchObject({
      outcome: 'limit',
      position: 4,
    });
    expect(woken).toEqual(['t-A', 't-B']);
    // The release takes no limit: it uses the last one seen (3), so a third entry is entitled now.
    await slots.release('g', 'X');
    expect(woken).toEqual(['t-A', 't-B', 't-C']);
    expect(await slots.sweepLines()).toEqual({
      groups: 1,
      woke: 0,
      expired: 0,
      cycleDone: true,
      skipped: false,
    });
  });

  it('limit 0 parks and never wakes; Infinity never refuses', async () => {
    const slots = make();
    expect(await slots.claim('g', 'A', { limit: 0, ttlMs: MINUTE })).toMatchObject({
      outcome: 'limit',
      retryAfterMs: null,
    });
    await park(slots, 'A', 0);
    await slots.release('g', 'nobody');
    await slots.sweepLines();
    expect(woken).toEqual([]);
    for (const holder of ['B', 'C', 'D']) {
      expect(
        (await slots.claim('h', holder, { limit: Number.POSITIVE_INFINITY, ttlMs: MINUTE })).outcome,
      ).toBe('acquired');
    }
  });

  it('gone: the entry leaves the line and the next one is woken by the same release', async () => {
    const slots = make();
    answer = (ticket) => (ticket === 't-A' ? WAKE_OUTCOME.gone : WAKE_OUTCOME.woken);
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await park(slots, 'B');
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A', 't-B']);
    expect(await lineOrder()).toEqual(['B']);
  });

  it('unwoken: the stamp is cleared, so the next call wakes it again instead of waiting promoteRetryMs', async () => {
    const slots = make();
    answer = () => WAKE_OUTCOME.unwoken;
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await slots.release('g', 'X');
    await slots.wakesSettled();
    await slots.release('g', 'nobody');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A', 't-A']);
    expect(await redis.hexists(`${prefix}~lm:g`, 'w:A')).toBe(0);
    expect(await lineOrder()).toEqual(['A']);
  });

  it('a failing waker is reported, the entry stays stamped and is woken again after promoteRetryMs', async () => {
    const slots = make({ promoteRetryMs: 200, claimWindowMs: MINUTE });
    let failing = true;
    answer = () => {
      if (failing) {
        throw new Error('queue unavailable');
      }
      return WAKE_OUTCOME.woken;
    };
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(events).toContainEqual(['g', { kind: 'wake-failed', error: expect.any(Error) }]);
    failing = false;
    await slots.release('g', 'nobody');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A']);
    await sleep(300);
    await slots.release('g', 'nobody');
    await slots.wakesSettled();
    expect(woken).toEqual(['t-A', 't-A']);
    expect(events.filter(([, event]) => event.kind === 'wake')).toEqual([
      ['g', { kind: 'wake', outcome: 'woken' }],
    ]);
  });

  it('a waker answering something else is reported as a failure, not taken as an outcome', async () => {
    const slots = make();
    answer = () => 'promoted' as WakeOutcome;
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(events).toContainEqual(['g', { kind: 'wake-failed', error: expect.any(Error) }]);
    expect(await lineOrder()).toEqual(['A']);
  });

  it('a release between the refusal and the park wakes the entry early; the park wakes it again, so the hand-off is not lost', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const refused = await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE });
    expect(refused).toMatchObject({ outcome: 'limit', position: 0, seq: expect.any(Number) });
    // The job is not wakeable yet (BullMQ: still active): this wake finds it in transit.
    await slots.release('g', 'X');
    expect(woken).toEqual(['t-A']);
    // The park clears the stamp and re-checks capacity: the job is woken again, now that it can be.
    expect(
      await slots.park('g', 'A', { seq: refused.seq as number, limit: 1, safetyDelayMs: MINUTE }),
    ).toEqual({
      position: 0,
      woke: 1,
    });
    expect(woken).toEqual(['t-A', 't-A']);
  });

  it('a park after the entry was admitted elsewhere enters nothing: no entry is left for a running job', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    const refused = await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE });
    await slots.release('g', 'X');
    // The woken job was fetched by another worker and took its slot before this park ran.
    expect((await slots.claim('g', 'A', slot)).outcome).toBe('acquired');
    expect(
      await slots.park('g', 'A', { seq: refused.seq as number, limit: 1, safetyDelayMs: MINUTE }),
    ).toEqual({
      position: null,
      woke: 0,
    });
    expect(await lineOrder()).toEqual([]);
  });

  it('line and lineSummary: length, entitled, woken, free by the last limit, the age of the head', async () => {
    const slots = make();
    expect(await slots.line('g')).toEqual({
      length: 0,
      entitled: 0,
      inTransit: 0,
      free: null,
      oldestAgeMs: null,
      paused: false,
    });
    await slots.claim('g', 'X', { limit: 2, ttlMs: MINUTE });
    await slots.claim('g', 'Y', { limit: 2, ttlMs: MINUTE });
    for (const holder of ['A', 'B', 'C']) {
      await park(slots, holder, 2);
    }
    await slots.release('g', 'X');
    expect(await slots.line('g')).toEqual({
      length: 3,
      entitled: 1,
      inTransit: 1,
      free: 1,
      oldestAgeMs: expect.any(Number),
      paused: false,
    });
    await slots.claim('g2', 'X', slot);
    // Another job (another ticket): one ticket waits in one line at a time.
    await park(slots, 'Z', 1, MINUTE, 'g2');
    expect(await slots.lineSummary()).toEqual({
      groups: 2,
      sampled: 2,
      parked: 4,
      inTransit: 1,
      oldestAgeMs: expect.any(Number),
      longest: 3,
      pausedGroups: 0,
      oldestPauseAgeMs: null,
    });
    // Whole ZSCAN pages are sampled (a small index is one page), so a sample never skips part of a page.
    expect(await slots.lineSummary({ maxGroups: 1 })).toMatchObject({ groups: 2, sampled: 2 });
  });

  it('withAcquiredSlot releases on success and on failure; without a slot the work does not start', async () => {
    const slots = make();
    await slots.claim('g', 'A', slot);
    await expect(
      slots.withAcquiredSlot('g', 'A', 'acquired', MINUTE, async () => slots.count('g')),
    ).resolves.toBe(1);
    expect(await slots.count('g')).toBe(0);
    await slots.claim('g', 'B', slot);
    await expect(
      slots.withAcquiredSlot('g', 'B', 'acquired', MINUTE, async () => {
        throw new Error('work failed');
      }),
    ).rejects.toThrow('work failed');
    expect(await slots.count('g')).toBe(0);
    let ran = false;
    await expect(
      slots.withAcquiredSlot('g', 'C', 'acquired', MINUTE, async () => {
        ran = true;
      }),
    ).rejects.toBeInstanceOf(SlotLostError);
    expect(ran).toBe(false);
  });

  it('a release by withAcquiredSlot hands the slot to the head of the line', async () => {
    const slots = make();
    await slots.claim('g', 'X', slot);
    await park(slots, 'A');
    await slots.withAcquiredSlot('g', 'X', 'acquired', MINUTE, async () => undefined);
    expect(woken).toEqual(['t-A']);
  });

  it('LineSweeper hands a slot freed by expiry (nobody released) to the head', async () => {
    const slots = make();
    await slots.claim('g', 'X', { limit: 1, ttlMs: 150 });
    await park(slots, 'A');
    const sweeper = new LineSweeper(slots, { everyMs: 50 });
    sweeper.start();
    try {
      for (let poll = 0; poll < 100 && woken.length === 0; poll += 1) {
        await sleep(20);
      }
    } finally {
      await sweeper.stop();
    }
    expect(woken).toEqual(['t-A']);
  });

  it('fails closed before Redis: no line option, an empty ticket, invalid line options and sweeper options', async () => {
    const calls: string[] = [];
    const counting = { eval: async (script: string) => calls.push(script) };
    const plain = new GroupConcurrency(counting, { prefix });
    await expect(plain.claim('g', 'A', slot)).rejects.toThrow('parking is not configured');
    await expect(plain.park('g', 'A', { seq: 1, limit: 1, safetyDelayMs: 1 })).rejects.toThrow(
      'parking is not configured',
    );
    await expect(plain.sweepLines()).rejects.toThrow('parking is not configured');
    expect(() => new LineSweeper(plain)).toThrow('no `line` option');
    const lined = new GroupConcurrency(counting, { prefix, line: { wake: async () => WAKE_OUTCOME.woken } });
    await expect(lined.claim('g', 'A', slot, { ticket: '', safetyDelayMs: 1 })).rejects.toThrow(
      'ticket is empty',
    );
    await expect(lined.claim('g', 'A', slot, { ticket: 't', safetyDelayMs: 0 })).rejects.toThrow('ttlMs');
    await expect(lined.park('g', '', { seq: 1, limit: 1, safetyDelayMs: 1 })).rejects.toThrow(
      'holder is empty',
    );
    await expect(lined.park('g', 'A', { seq: 1, limit: 1, safetyDelayMs: 0 })).rejects.toThrow('ttlMs');
    await expect(lined.park('g', 'A', { seq: 0, limit: 1, safetyDelayMs: 1 })).rejects.toThrow('seq');
    await expect(lined.claim('', 'A', slot)).rejects.toThrow('group is empty');
    await expect(lined.sweepLines({ maxGroups: 0 })).rejects.toThrow('maxGroups');
    expect(calls).toEqual([]);
    const wake = async () => WAKE_OUTCOME.woken;
    expect(() => new GroupConcurrency(counting, { prefix, line: { wake, promoteRetryMs: 0 } })).toThrow(
      'promoteRetryMs',
    );
    expect(
      () =>
        new GroupConcurrency(counting, { prefix, line: { wake, promoteRetryMs: 1_000, claimWindowMs: 999 } }),
    ).toThrow('less than');
    expect(() => new GroupConcurrency(counting, { prefix, line: { wake: undefined as never } })).toThrow(
      'wake',
    );
    expect(() => new LineSweeper(lined, { everyMs: 0 })).toThrow('everyMs');
  });
});

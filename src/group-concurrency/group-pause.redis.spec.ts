import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { lineToPrometheus } from '../inspect/line-to-prometheus';
import { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import { GroupConcurrency } from './group-concurrency';
import type { GroupEvent } from './group-event.type';
import type { LineEvent } from './line-event.type';
import type { LineOptions } from './line-options.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * Pausing a group on a REAL Redis: no new slot by any path while paused, running holders keep their slots,
 * a parked line keeps its order and is woken by `resume` at once, a waiter waits through the pause, and a
 * pause is visible (state, list, summary, gauge, events). The waker is a recorder; `promoteRetryMs` and
 * `pollMs` are a minute, so a wake or a slot within seconds came from the call under test, not a timer.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('GroupConcurrency: pausing a group [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let subscriber: Redis;
  let prefix: string;
  let woken: string[];
  let lineEvents: Array<[string, LineEvent]>;
  let groupEvents: Array<[string, GroupEvent]>;
  let made: GroupConcurrency[];

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
    subscriber = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await subscriber.quit();
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gpz-${randomUUID()}`;
    woken = [];
    lineEvents = [];
    groupEvents = [];
    made = [];
  });
  afterEach(async () => {
    await Promise.all(made.map((slots) => slots.wakesSettled()));
  });

  const make = (line: Partial<LineOptions> | null = {}) => {
    const slots = new GroupConcurrency(redis, {
      prefix,
      subscriber,
      onGroupEvent: (group, event) => {
        groupEvents.push([group, event]);
      },
      ...(line === null
        ? {}
        : {
            line: {
              wake: async (ticket: string) => {
                woken.push(ticket);
                return WAKE_OUTCOME.woken;
              },
              promoteRetryMs: MINUTE,
              claimWindowMs: 5 * MINUTE,
              onLineEvent: (group: string, event: LineEvent) => {
                lineEvents.push([group, event]);
              },
              ...line,
            },
          }),
    });
    made.push(slots);
    return slots;
  };
  const slot = { limit: 1, ttlMs: MINUTE };
  const park = async (slots: GroupConcurrency, holder: string, limit = 1, group = 'g') => {
    const refused = await slots.claim(
      group,
      holder,
      { limit, ttlMs: MINUTE },
      { ticket: `t-${holder}`, safetyDelayMs: MINUTE },
    );
    if (refused.seq === null) {
      throw new Error(`${holder} was admitted, not parked`);
    }
    return {
      ...(await slots.park(group, holder, { seq: refused.seq, limit, safetyDelayMs: MINUTE })),
      refused,
    };
  };
  const settled = async (slots: GroupConcurrency) => {
    await slots.wakesSettled();
    return [...woken];
  };
  const redisNow = async () => {
    const [seconds, micros] = await redis.time();
    return Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
  };

  it('every acquisition path refuses a paused group with `paused`; a running holder keeps its slot', async () => {
    const slots = make();
    expect(await slots.acquire('g', 'H', { limit: 3, ttlMs: MINUTE })).toBe('acquired');
    const paused = await slots.pause('g');
    expect(paused).toEqual({ group: 'g', since: expect.any(Number), until: null });

    const three = { limit: 3, ttlMs: MINUTE };
    expect(await slots.acquire('g', 'A', three)).toBe(ACQUIRE_OUTCOME.paused);
    expect(await slots.acquireDetailed('g', 'A', three)).toEqual({ outcome: 'paused', retryAfterMs: null });
    expect(await slots.reserve('g', 'A', three)).toBe('paused');
    expect(await slots.reserveDetailed('g', 'A', three)).toEqual({ outcome: 'paused', retryAfterMs: null });
    expect(await slots.claim('g', 'A', three)).toMatchObject({ outcome: 'paused', seq: null });
    let ran = false;
    expect(
      await slots.withSlot('g', 'A', three, async () => {
        ran = true;
      }),
    ).toEqual({ outcome: 'paused', retryAfterMs: null });
    expect(
      await slots.withSlot(
        'g',
        'A',
        three,
        async () => {
          ran = true;
        },
        { timeoutMs: 100 },
      ),
    ).toEqual({ outcome: 'paused', retryAfterMs: null });
    expect(ran).toBe(false);
    expect(await slots.acquireWaiting('g', 'A', three, { timeoutMs: 100 })).toEqual({
      outcome: 'paused',
      retryAfterMs: null,
    });
    expect(
      await slots.acquireMany(
        'A',
        [
          { group: 'free', limit: 3 },
          { group: 'g', limit: 3 },
        ],
        MINUTE,
      ),
    ).toEqual({ outcome: 'paused', retryAfterMs: null, blockedBy: ['g'] });
    // All or nothing: the free group took nothing either.
    expect(await slots.count('free')).toBe(0);
    expect(await slots.holders('g')).toEqual([{ holder: 'H', expiresInMs: expect.any(Number) }]);

    // The running holder is untouched: it renews, and a repeated take answers `held`, not `paused`.
    expect(await slots.heartbeat('g', 'H', MINUTE)).toBe(true);
    expect(await slots.acquire('g', 'H', three)).toBe('held');
    expect(await slots.claim('g', 'H', three)).toMatchObject({ outcome: 'held' });

    expect(await slots.resume('g')).toBe(true);
    expect(await slots.acquire('g', 'A', three)).toBe('acquired');
  });

  it('a paused line: claims park in order, no release, park, unpark or sweep wakes; resume wakes the entitled heads at once', async () => {
    const slots = make();
    expect(await slots.acquire('g', 'X1', { limit: 2, ttlMs: MINUTE })).toBe('acquired');
    expect(await slots.acquire('g', 'X2', { limit: 2, ttlMs: MINUTE })).toBe('acquired');
    await slots.pause('g');
    for (const holder of ['A', 'B', 'C', 'D']) {
      const { refused, woke } = await park(slots, holder, 2);
      expect(refused.outcome).toBe('paused');
      expect(woke).toBe(0);
    }
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B', 'C', 'D']);

    expect(await slots.release('g', 'X1')).toBe(true);
    expect(await slots.release('g', 'X2')).toBe(true);
    expect(await slots.unpark('g', 'D')).toBe(true);
    expect((await slots.sweepLines()).woke).toBe(0);
    expect(await settled(slots)).toEqual([]);
    expect(await slots.line('g')).toMatchObject({ length: 3, inTransit: 0, paused: true });
    // Two slots are free and nobody may take them: not a newcomer, not the head itself.
    expect((await slots.claim('g', 'A', { limit: 2, ttlMs: MINUTE })).outcome).toBe('paused');
    expect(await slots.acquire('g', 'N', { limit: 2, ttlMs: MINUTE })).toBe('paused');

    expect(await slots.resume('g')).toBe(true);
    // The heads are woken by resume itself: no sweep ran, and promoteRetryMs is a minute.
    expect(await settled(slots)).toEqual(['t-A', 't-B']);
    expect((await slots.claim('g', 'B', { limit: 2, ttlMs: MINUTE })).outcome).toBe('acquired');
    expect((await slots.claim('g', 'A', { limit: 2, ttlMs: MINUTE })).outcome).toBe('acquired');
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['C']);
  });

  it('a job woken before the pause is refused when it arrives and keeps its place; resume wakes it again', async () => {
    const slots = make();
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    await park(slots, 'A');
    await park(slots, 'B');
    await slots.release('g', 'X');
    expect(await settled(slots)).toEqual(['t-A']);
    await slots.pause('g');
    const arrived = await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE });
    expect(arrived).toMatchObject({ outcome: 'paused', position: 0 });
    expect(arrived.seq).not.toBeNull();
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B']);
    await slots.resume('g');
    expect(await settled(slots)).toEqual(['t-A', 't-A']);
  });

  it('acquireWaiting waits through a pause and is woken by resume, not by its re-check', async () => {
    const slots = make(null);
    let outcome: string | undefined;
    await slots.pause('g');
    const waiting = slots
      .acquireWaiting('g', 'W', { limit: 1, ttlMs: MINUTE }, { timeoutMs: 30_000, pollMs: MINUTE })
      .then((result) => {
        outcome = result.outcome;
      });
    for (let poll = 0; poll < 200 && (await redis.zcard(`${prefix}~q:g`)) === 0; poll += 1) {
      await sleep(5);
    }
    // The waiter was refused while paused and stays registered in the queue.
    expect(await redis.zcard(`${prefix}~q:g`)).toBe(1);
    expect(await slots.count('g')).toBe(0);
    await sleep(50);
    expect(outcome).toBeUndefined();
    await slots.resume('g');
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      waiting,
      new Promise((resolve) => {
        timer = setTimeout(resolve, 5_000);
      }),
    ]);
    clearTimeout(timer);
    expect(outcome).toBe('acquired');
    expect(await slots.count('g')).toBe(1);
  });

  it('a pause with an expiry ends by itself and is visible while it lasts; the end is reported once', async () => {
    const slots = make();
    const before = await redisNow();
    const pause = await slots.pause('g', { forMs: 400 });
    const after = await redisNow();
    expect(pause.until).not.toBeNull();
    expect(pause.until as number).toBeGreaterThanOrEqual(before + 400);
    expect(pause.until as number).toBeLessThanOrEqual(after + 400);
    expect(await slots.paused('g')).toEqual(pause);
    const refused = await slots.acquireDetailed('g', 'A', slot);
    expect(refused.outcome).toBe('paused');
    expect(refused.retryAfterMs).toBeGreaterThan(0);
    expect(refused.retryAfterMs as number).toBeLessThanOrEqual(400);
    expect(await slots.pausedGroups()).toEqual([pause]);
    expect(await slots.lineSummary()).toMatchObject({
      pausedGroups: 1,
      oldestPauseAgeMs: expect.any(Number),
    });

    for (let poll = 0; poll < 200 && (await redisNow()) <= (pause.until as number); poll += 1) {
      await sleep(10);
    }
    // Over by Redis time: no take is refused, before anyone cleaned it up.
    expect(await slots.acquire('g', 'A', slot)).toBe('acquired');
    expect(await slots.paused('g')).toBeNull();
    expect(groupEvents.filter(([, event]) => event.kind === 'resumed')).toEqual([]);
    // A sweep (a LineSweeper pass) finds it over and reports it; later readers find nothing more to report.
    await slots.sweepLines();
    expect(await slots.pausedGroups()).toEqual([]);
    expect(await slots.lineSummary()).toMatchObject({ pausedGroups: 0, oldestPauseAgeMs: null });
    expect(groupEvents.filter(([, event]) => event.kind === 'resumed')).toEqual([
      ['g', { kind: 'resumed', expired: true }],
    ]);
    expect(await redis.exists(`${prefix}~pu`, `${prefix}~ps`)).toBe(0);
  });

  it('a pause is visible: state, list, events, gauges without group names', async () => {
    const slots = make();
    expect(await slots.paused('g')).toBeNull();
    const first = await slots.pause('tenant-secret-1');
    await sleep(20);
    const second = await slots.pause('tenant-secret-2', { forMs: MINUTE });
    // Pausing again keeps the start and replaces the end.
    const again = await slots.pause('tenant-secret-1', { forMs: 10 * MINUTE });
    expect(again.since).toBe(first.since);
    expect(again.until).not.toBeNull();
    expect((await slots.pausedGroups()).map(({ group }) => group).sort()).toEqual([
      'tenant-secret-1',
      'tenant-secret-2',
    ]);
    const summary = await slots.lineSummary();
    expect(summary.pausedGroups).toBe(2);
    expect(summary.oldestPauseAgeMs as number).toBeGreaterThanOrEqual(second.since - first.since);
    const text = lineToPrometheus(summary);
    expect(text).toContain('bullmq_kit_line_paused_groups 2\n');
    expect(text).toMatch(/^bullmq_kit_line_oldest_pause_age_seconds \d/m);
    expect(text).not.toContain('tenant-secret');

    expect(await slots.resume('tenant-secret-2')).toBe(true);
    expect(await slots.resume('tenant-secret-2')).toBe(false);
    expect(groupEvents).toEqual([
      ['tenant-secret-1', { kind: 'paused', until: null }],
      ['tenant-secret-2', { kind: 'paused', until: second.until }],
      ['tenant-secret-1', { kind: 'paused', until: again.until }],
      ['tenant-secret-2', { kind: 'resumed', expired: false }],
    ]);
  });

  it('pause options are checked before Redis', async () => {
    const slots = make();
    await expect(slots.pause('g', { forMs: 0 })).rejects.toThrow(/forMs/);
    await expect(slots.pause('g', { forMs: 1.5 })).rejects.toThrow(/forMs/);
    await expect(slots.pause(' ')).rejects.toThrow(/group is empty/);
    expect(await slots.paused('g')).toBeNull();
  });
});

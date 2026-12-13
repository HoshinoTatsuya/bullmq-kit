import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { lineToPrometheus } from '../inspect/line-to-prometheus';
import { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import { GroupConcurrency } from './group-concurrency';
import type { GroupEvent } from './group-event.type';
import { LINE_DEFAULTS } from './line-defaults.constant';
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

  it('a claim refused by a pause says when the pause ends: null for a pause without an end', async () => {
    const slots = make();
    await slots.pause('g');
    expect(await slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE })).toMatchObject({
      outcome: 'paused',
      retryAfterMs: null,
    });
    const pause = await slots.pause('h', { forMs: MINUTE });
    const before = await redisNow();
    const timed = await slots.claim('h', 'B', slot, { ticket: 't-B', safetyDelayMs: MINUTE });
    expect(timed.outcome).toBe('paused');
    expect(timed.retryAfterMs).toBeGreaterThan(0);
    expect(timed.retryAfterMs as number).toBeLessThanOrEqual((pause.until as number) - before);
  });

  it('resume wakes the line at once while another group of the prefix stays paused', async () => {
    const slots = make();
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    await slots.pause('h');
    await slots.pause('g');
    expect((await park(slots, 'A')).refused.outcome).toBe('paused');
    expect(await slots.release('g', 'X')).toBe(true);
    expect(await settled(slots)).toEqual([]);
    expect(await slots.resume('g')).toBe(true);
    // The resume itself hands the line off, though the prefix still has a paused group (h).
    expect(await settled(slots)).toEqual(['t-A']);
    expect(await slots.paused('h')).not.toBeNull();
  });

  it('a release in a group with a line does not wake a waiter of a paused group', async () => {
    const slots = make();
    const listener = new Redis(url as string, { maxRetriesPerRequest: null });
    try {
      const messages: string[] = [];
      listener.on('message', (_channel: string, message: string) => {
        messages.push(message);
      });
      await listener.subscribe(`${prefix}~c:g`);
      expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
      // A registered waiter (as `acquireWaiting` leaves one).
      await redis.zadd(`${prefix}~q:g`, 1, 'W');
      await redis.zadd(`${prefix}~qd:g`, (await redisNow()) + MINUTE, 'W');
      await slots.pause('g');
      expect(await slots.release('g', 'X')).toBe(true);
      // Messages of one channel arrive in order: once the marker is in, a wake of the release would be too.
      await redis.publish(`${prefix}~c:g`, 'marker');
      for (let poll = 0; poll < 400 && !messages.includes('marker'); poll += 1) {
        await sleep(5);
      }
      expect(messages).toEqual(['marker']);
      // Control: the resume wakes the same waiter.
      await slots.resume('g');
      for (let poll = 0; poll < 400 && messages.length < 2; poll += 1) {
        await sleep(5);
      }
      expect(messages).toEqual(['marker', 'W']);
    } finally {
      await listener.quit();
    }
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

  it('a pause goes on checking the jobs woken before it (their entries are renewed) and wakes no other entry', async () => {
    // A woken job that waits in its queue longer than the claim window keeps its place only through its
    // checks; a pause must not stop them. The check is made due by Redis time, not by a race with a timer.
    const checks: string[] = [];
    const slots = make({
      promoteRetryMs: 100,
      wake: async (ticket, context) => {
        (context.confirmed ? checks : woken).push(ticket);
        return context.confirmed ? WAKE_OUTCOME.inTransit : WAKE_OUTCOME.woken;
      },
    });
    const two = { limit: 2, ttlMs: MINUTE };
    expect(await slots.acquire('g', 'X1', two)).toBe('acquired');
    expect(await slots.acquire('g', 'X2', two)).toBe('acquired');
    for (const holder of ['A', 'B', 'C']) {
      await park(slots, holder, 2);
    }
    await slots.release('g', 'X1');
    expect(await settled(slots)).toEqual(['t-A']);
    await slots.pause('g');
    // A second slot frees during the pause: B is entitled to it by place, and must not be woken.
    await slots.release('g', 'X2');
    const stamp = await redis.hget(`${prefix}~lm:g`, 'w:A');
    const due = Number(String(stamp).split(':')[0]);
    const deadline = Number(await redis.zscore(`${prefix}~ld:g`, 'A'));
    for (let poll = 0; poll < 500 && (await redisNow()) <= due; poll += 1) {
      await sleep(5);
    }
    await slots.sweepLines();
    await slots.wakesSettled();
    // A was checked (on a loaded machine possibly twice: by the release too); nobody was woken.
    expect(woken).toEqual(['t-A']);
    expect(checks.length).toBeGreaterThan(0);
    expect(new Set(checks)).toEqual(new Set(['t-A']));
    expect(Number(await redis.zscore(`${prefix}~ld:g`, 'A'))).toBeGreaterThan(deadline);
    expect(await redis.zrange(`${prefix}~l:g`, 0, -1)).toEqual(['A', 'B', 'C']);
    // The job arrives during the pause: refused, it keeps its place.
    expect(await slots.claim('g', 'A', two, { ticket: 't-A', safetyDelayMs: MINUTE })).toMatchObject({
      outcome: 'paused',
      position: 0,
    });
    expect(await slots.resume('g')).toBe(true);
    expect(await settled(slots)).toEqual(['t-A', 't-A', 't-B']);
  });

  it('resume after a timed pause ended by itself (not yet cleaned up) hands the line off at once and reports the end once', async () => {
    const slots = make();
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    await park(slots, 'A');
    // The slot frees during the pause (an open one, so on any machine), then the pause gets an end.
    const open = await slots.pause('g');
    await slots.release('g', 'X');
    expect(await settled(slots)).toEqual([]);
    const pause = await slots.pause('g', { forMs: 200 });
    expect(pause.since).toBe(open.since);
    for (let poll = 0; poll < 500 && (await redisNow()) <= (pause.until as number); poll += 1) {
      await sleep(10);
    }
    // The pause was over before this call: `false`, and its end is reported, not lost.
    expect(await slots.resume('g')).toBe(false);
    expect(await settled(slots)).toEqual(['t-A']);
    await slots.pausedGroups();
    await slots.lineSummary();
    await slots.sweepLines();
    expect(groupEvents).toEqual([
      ['g', { kind: 'paused', until: null }],
      ['g', { kind: 'paused', until: pause.until }],
      ['g', { kind: 'resumed', expired: true }],
    ]);
    expect(await redis.exists(`${prefix}~pu`, `${prefix}~ps`)).toBe(0);
  });

  it('without line, resume after a timed pause ended by itself reports the end and wakes the first waiter', async () => {
    const slots = make(null);
    const listener = new Redis(url as string, { maxRetriesPerRequest: null });
    try {
      const messages: string[] = [];
      listener.on('message', (_channel: string, message: string) => {
        messages.push(message);
      });
      await listener.subscribe(`${prefix}~c:g`);
      // A registered waiter (as `acquireWaiting` leaves one): a resume wakes the first one by publishing.
      await redis.zadd(`${prefix}~q:g`, 1, 'W');
      await redis.zadd(`${prefix}~qd:g`, (await redisNow()) + MINUTE, 'W');
      const pause = await slots.pause('g', { forMs: 150 });
      for (let poll = 0; poll < 500 && (await redisNow()) <= (pause.until as number); poll += 1) {
        await sleep(10);
      }
      expect(await slots.resume('g')).toBe(false);
      for (let poll = 0; poll < 200 && messages.length === 0; poll += 1) {
        await sleep(5);
      }
      expect(messages).toEqual(['W']);
      await slots.pausedGroups();
      expect(groupEvents).toEqual([
        ['g', { kind: 'paused', until: pause.until }],
        ['g', { kind: 'resumed', expired: true }],
      ]);
    } finally {
      await listener.quit();
    }
  });

  it('pausing again after a timed pause ended by itself reports that end first and starts a new pause', async () => {
    const slots = make();
    const first = await slots.pause('g', { forMs: 150 });
    for (let poll = 0; poll < 500 && (await redisNow()) <= (first.until as number); poll += 1) {
      await sleep(10);
    }
    const second = await slots.pause('g');
    expect(second.since).toBeGreaterThan(first.until as number);
    await slots.pausedGroups();
    await slots.lineSummary();
    expect(groupEvents).toEqual([
      ['g', { kind: 'paused', until: first.until }],
      ['g', { kind: 'resumed', expired: true }],
      ['g', { kind: 'paused', until: null }],
    ]);
    expect(await slots.paused('g')).toEqual(second);
  });

  it('more ended pauses than one cleanup batch: none is counted or listed as live, each end is reported once', async () => {
    const slots = make();
    const count = LINE_DEFAULTS.PAUSE_PRUNE_BATCH + 5;
    const pauses = await Promise.all(
      Array.from({ length: count }, (_, index) => slots.pause(`g${index}`, { forMs: 100 })),
    );
    const live = await slots.pause('live');
    const last = Math.max(...pauses.map(({ until }) => until as number));
    for (let poll = 0; poll < 500 && (await redisNow()) <= last; poll += 1) {
      await sleep(10);
    }
    expect(await slots.pausedGroups()).toEqual([live]);
    expect(await slots.lineSummary()).toMatchObject({ pausedGroups: 1 });
    const ends = groupEvents.filter(([, event]) => event.kind === 'resumed');
    expect(ends).toHaveLength(count);
    expect(new Set(ends.map(([group]) => group)).size).toBe(count);
  });

  it('pause options are checked before Redis', async () => {
    const slots = make();
    await expect(slots.pause('g', { forMs: 0 })).rejects.toThrow(/forMs/);
    await expect(slots.pause('g', { forMs: 1.5 })).rejects.toThrow(/forMs/);
    await expect(slots.pause(' ')).rejects.toThrow(/group is empty/);
    expect(await slots.paused('g')).toBeNull();
  });
});

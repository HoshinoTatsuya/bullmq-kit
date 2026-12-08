import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import type { LineEvent } from './line-event.type';
import type { LineOptions } from './line-options.type';
import { LineSweeper } from './line-sweeper';
import { SlotLostDuringWorkError } from './slot-lost-during-work.error';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Parking under the conditions an attack on the first version found, at the script level on a REAL
 * Redis (the waker is a recorder): a woken job that waits in its queue longer than the claim window, a
 * job that comes back under another holder or in another group, a waker that hangs, a second run of a
 * job that answers `held`, mixed takes in one group, stale index members, a sweeper over many groups,
 * and more expired entries than one prune batch. Each case states the defect it pins.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('GroupConcurrency parking: healing [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let woken: Array<{ ticket: string; confirmed: boolean }>;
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
    prefix = `gh-${randomUUID()}`;
    woken = [];
    events = [];
    answer = () => WAKE_OUTCOME.woken;
    made = [];
  });
  afterEach(async () => {
    await Promise.all(made.map((slots) => slots.wakesSettled()));
  });

  const make = (line: Partial<LineOptions> = {}, options: { line?: false } = {}) => {
    const slots = new GroupConcurrency(redis, {
      prefix,
      ...(options.line === false
        ? {}
        : {
            line: {
              wake: async (ticket: string, { confirmed }: { confirmed: boolean }) => {
                woken.push({ ticket, confirmed });
                return await answer(ticket, confirmed);
              },
              promoteRetryMs: MINUTE,
              claimWindowMs: 5 * MINUTE,
              onLineEvent: (group: string, event: LineEvent) => {
                events.push([group, event]);
              },
              ...line,
            },
          }),
    });
    made.push(slots);
    return slots;
  };
  const one = { limit: 1, ttlMs: MINUTE };
  /** A refused claim enters the line; the park confirms it (as acquireOrPark does). */
  const park = async (
    slots: GroupConcurrency,
    holder: string,
    { group = 'g', limit = 1, ticket = `t-${holder}`, safetyDelayMs = MINUTE } = {},
  ) => {
    const refused = await slots.claim(group, holder, { limit, ttlMs: MINUTE }, { ticket, safetyDelayMs });
    if (refused.seq === null) {
      throw new Error(`${holder} was admitted, not parked`);
    }
    await slots.park(group, holder, { seq: refused.seq, limit, safetyDelayMs });
    return refused.seq;
  };
  const lineOf = (group = 'g') => redis.zrange(`${prefix}~l:${group}`, 0, -1);
  const tickets = () => woken.map(({ ticket }) => ticket);

  it('F1: a woken job that waits longer than claimWindowMs keeps its place while checks find it on its way, at a doubling interval', async () => {
    const slots = make({ promoteRetryMs: 100, claimWindowMs: 2_000 });
    answer = (_ticket, confirmed) => (confirmed ? WAKE_OUTCOME.inTransit : WAKE_OUTCOME.woken);
    await slots.claim('g', 'X', one);
    await park(slots, 'A');
    await park(slots, 'B');
    await slots.release('g', 'X');
    // A sits in a deep shared wait list for 1.75 windows; the group is swept every 50 ms meanwhile.
    for (let sweep = 0; sweep < 70; sweep += 1) {
      await slots.sweepLines();
      await sleep(50);
    }
    await slots.wakesSettled();
    // B is behind A: refused. A arrives and is admitted by its place, not as a newcomer at the tail.
    expect(await slots.claim('g', 'B', one, { ticket: 't-B', safetyDelayMs: MINUTE })).toMatchObject({
      outcome: 'limit',
      position: 1,
    });
    expect((await slots.claim('g', 'A', one, { ticket: 't-A', safetyDelayMs: MINUTE })).outcome).toBe(
      'acquired',
    );
    expect(tickets().every((ticket) => ticket === 't-A')).toBe(true);
    // One wake, then checks at 100, 200, 400, 800, 1000, 1000… ms: about 6 in 3.5 s, not 35.
    expect(woken[0]).toEqual({ ticket: 't-A', confirmed: false });
    expect(woken.slice(1).every(({ confirmed }) => confirmed)).toBe(true);
    expect(woken.length).toBeGreaterThanOrEqual(4);
    expect(woken.length).toBeLessThanOrEqual(9);
  });

  it('F1: a check that cannot confirm the job (it is delayed by something else) does not renew it: the entry expires and the next one is woken', async () => {
    const slots = make({ promoteRetryMs: 50, claimWindowMs: 300 });
    answer = (_ticket, confirmed) => (confirmed ? WAKE_OUTCOME.away : WAKE_OUTCOME.woken);
    await slots.claim('g', 'X', one);
    await park(slots, 'A');
    await park(slots, 'B');
    await slots.release('g', 'X');
    for (let sweep = 0; sweep < 20 && !tickets().includes('t-B'); sweep += 1) {
      await slots.sweepLines();
      await sleep(50);
    }
    expect(tickets()).toContain('t-B');
    expect(await lineOf()).toEqual(['B']);
  });

  it('F2: a job that comes back under another holder keeps its place (woken or not) and is admitted by it', async () => {
    const slots = make();
    await slots.claim('g', 'X', { limit: 1, ttlMs: MINUTE });
    for (const id of ['1', '2', '3']) {
      await park(slots, `q:${id}`, { ticket: `T${id}` });
    }
    // A deploy changed the holder format: the same jobs (tickets) claim as `bull:q:<id>`.
    expect(await slots.claim('g', 'bull:q:2', one, { ticket: 'T2', safetyDelayMs: MINUTE })).toMatchObject({
      outcome: 'limit',
      position: 1,
    });
    expect(await lineOf()).toEqual(['q:1', 'bull:q:2', 'q:3']);
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(tickets()).toEqual(['T1']);
    expect((await slots.claim('g', 'bull:q:1', one, { ticket: 'T1', safetyDelayMs: MINUTE })).outcome).toBe(
      'acquired',
    );
    expect(await lineOf()).toEqual(['bull:q:2', 'q:3']);
    // The metadata stays exact: one ticket and one reverse entry per member.
    expect(await redis.hgetall(`${prefix}~lm:g`)).toMatchObject({
      't:bull:q:2': 'T2',
      'k:T2': 'bull:q:2',
      't:q:3': 'T3',
      'k:T3': 'q:3',
    });
    expect(await redis.hexists(`${prefix}~lm:g`, 'k:T1')).toBe(0);
    expect(await slots.line('g')).toMatchObject({ length: 2, inTransit: 0 });
  });

  it('F2: a job that comes back in another group leaves its old line (one line at a time); the old group wakes its next entry', async () => {
    const slots = make();
    await slots.claim('g1', 'X', one);
    await slots.claim('g2', 'Y', one);
    await park(slots, 'J', { group: 'g1' });
    await park(slots, 'K', { group: 'g1' });
    // J's group came from data that changed: it now claims in g2, which is full.
    await park(slots, 'J', { group: 'g2' });
    expect(await lineOf('g1')).toEqual(['K']);
    expect(await lineOf('g2')).toEqual(['J']);
    expect(events).toContainEqual(['g2', { kind: 'moved', from: 'g1' }]);
    expect(await redis.hget(`${prefix}~lt`, 't-J')).toBe('g2');
    // g1's slot goes to K, not to the entry of a job that waits in g2.
    await slots.release('g1', 'X');
    await slots.wakesSettled();
    expect(tickets()).toEqual(['t-K']);
  });

  it('F2: a job admitted in another group while its entry here is woken: the entry is kept for promoteRetryMs and never renewed', async () => {
    const slots = make({ promoteRetryMs: 100, claimWindowMs: MINUTE });
    answer = (_ticket, confirmed) => (confirmed ? WAKE_OUTCOME.inTransit : WAKE_OUTCOME.woken);
    await slots.claim('g1', 'X', one);
    await park(slots, 'J', { group: 'g1' });
    await park(slots, 'K', { group: 'g1' });
    await slots.release('g1', 'X');
    await slots.wakesSettled();
    expect(tickets()).toEqual(['t-J']);
    // J now takes a slot in g3 (its group changed, or it takes several groups in a row).
    expect((await slots.claim('g3', 'J', one, { ticket: 't-J', safetyDelayMs: MINUTE })).outcome).toBe(
      'acquired',
    );
    for (let sweep = 0; sweep < 30 && !tickets().includes('t-K'); sweep += 1) {
      await slots.sweepLines();
      await sleep(50);
    }
    // Checks still find J on its way (running in g3), yet the entry was not renewed: K got the slot.
    expect(tickets()).toContain('t-K');
    expect(await lineOf('g1')).toEqual(['K']);
  });

  it('F2: taking several groups in a row keeps the place in the next group when it is claimed at once', async () => {
    const slots = make();
    await slots.claim('g1', 'X', one);
    await park(slots, 'J', { group: 'g1' });
    await park(slots, 'K', { group: 'g1' });
    await slots.release('g1', 'X');
    await slots.wakesSettled();
    // Woken from g1, J first takes g0 (free), then claims g1: its entry is still entitled there.
    expect((await slots.claim('g0', 'J', one, { ticket: 't-J', safetyDelayMs: MINUTE })).outcome).toBe(
      'acquired',
    );
    expect((await slots.claim('g1', 'J', one, { ticket: 't-J', safetyDelayMs: MINUTE })).outcome).toBe(
      'acquired',
    );
    expect(await lineOf('g1')).toEqual(['K']);
  });

  it('F3: withAcquiredSlot after `held` (a second run of the same job) renews but does not release the first run’s slot', async () => {
    const slots = make();
    const slot = { limit: 1, ttlMs: 3_000 };
    const first = await slots.claim('g', 'q:J', slot);
    const firstRun = slots.withAcquiredSlot('g', 'q:J', first.outcome, 3_000, async () => {
      await sleep(800);
      return 'first done';
    });
    await sleep(50);
    // BullMQ handed the stalled job to a second worker while the first still works.
    const second = await slots.claim('g', 'q:J', slot);
    expect(second.outcome).toBe('held');
    await slots.withAcquiredSlot('g', 'q:J', second.outcome, 3_000, async () => sleep(100));
    // The first run's slot is still held: another job is refused, and the first run ends under its slot.
    expect((await slots.claim('g', 'q:K', slot)).outcome).toBe('limit');
    await expect(firstRun).resolves.toBe('first done');
    expect(await slots.count('g')).toBe(0);
    await expect(slots.withAcquiredSlot('g', 'q:K', 'limit', 3_000, async () => undefined)).rejects.toThrow(
      'no slot to work in',
    );
  });

  it('F3: the first run is not cut short: no SlotLostDuringWorkError after the second run ends', async () => {
    const slots = make();
    const slot = { limit: 1, ttlMs: 600 };
    const first = await slots.claim('g', 'q:J', slot);
    const firstRun = slots.withAcquiredSlot('g', 'q:J', first.outcome, 600, async () => {
      await sleep(1_000);
    });
    await sleep(50);
    const second = await slots.claim('g', 'q:J', slot);
    await slots.withAcquiredSlot('g', 'q:J', second.outcome, 600, async () => sleep(50));
    // A release by the second run would make the first run's next renewal fail: SlotLostDuringWorkError.
    await expect(firstRun.catch((error: unknown) => error)).resolves.not.toBeInstanceOf(
      SlotLostDuringWorkError,
    );
  });

  it('F4: a waker that never answers holds no claim, park or release; each wake fails after promoteRetryMs', async () => {
    let calls = 0;
    const slots = make({ promoteRetryMs: 200, claimWindowMs: MINUTE });
    answer = () => {
      calls += 1;
      return new Promise<WakeOutcome>(() => undefined);
    };
    const within = async <T>(work: Promise<T>, ms: number) =>
      await Promise.race([
        work.then((value) => ({ settled: true as const, value })),
        sleep(ms).then(() => ({ settled: false as const })),
      ]);
    await slots.claim('g', 'H', one);
    const refused = await slots.claim('g', 'P', one, { ticket: 't-P', safetyDelayMs: MINUTE });
    expect(
      (
        await within(
          slots.park('g', 'P', { seq: refused.seq as number, limit: 1, safetyDelayMs: MINUTE }),
          150,
        )
      ).settled,
    ).toBe(true);
    // The release is answered by Redis at once; its wake of P hangs in the background.
    expect(await within(slots.release('g', 'H'), 150)).toEqual({ settled: true, value: true });
    expect(await redis.zcard(`${prefix}:g`)).toBe(0);
    expect(calls).toBe(1);
    // A claim that Redis admits (the limit raised) returns although it wakes nothing new.
    expect(await within(slots.claim('g', 'N', { limit: 5, ttlMs: MINUTE }), 150)).toMatchObject({
      settled: true,
      value: { outcome: 'acquired' },
    });
    // The hung wake is abandoned at its deadline: everything in flight settles within ~promoteRetryMs.
    expect(await within(slots.wakesSettled(), 400)).toEqual({ settled: true, value: undefined });
    expect(events).toContainEqual([
      'g',
      { kind: 'wake-failed', error: expect.objectContaining({ name: 'WakeTimeoutError' }) },
    ]);
  });

  it('F4b: wakeConcurrency is a hard ceiling: abandoned calls keep their places until they settle, and a full house is reported once', async () => {
    const hung: Array<(outcome: WakeOutcome) => void> = [];
    answer = () => new Promise<WakeOutcome>((resolve) => hung.push(resolve));
    const slots = make({ promoteRetryMs: 100, claimWindowMs: MINUTE, wakeConcurrency: 2 });
    for (const group of ['a', 'b', 'c']) {
      await slots.claim(group, 'H', one);
      await park(slots, `P${group}`, { group });
    }
    for (const group of ['a', 'b', 'c']) {
      await slots.release(group, 'H');
    }
    // Three times the deadline: both calls were abandoned long ago, and still the third has not started.
    await sleep(300);
    expect(woken.map(({ ticket }) => ticket)).toEqual(['t-Pa', 't-Pb']);
    const full = events.filter(
      ([, event]) =>
        event.kind === 'wake-failed' && String((event as { error: unknown }).error).includes('wake places'),
    );
    expect(full).toHaveLength(1);
    // One abandoned call settles: its place goes to the waiting wake.
    hung[0]?.(WAKE_OUTCOME.woken);
    for (let poll = 0; poll < 100 && woken.length < 3; poll += 1) {
      await sleep(5);
    }
    expect(woken.map(({ ticket }) => ticket)).toEqual(['t-Pa', 't-Pb', 't-Pc']);
    for (const resolve of hung) {
      resolve(WAKE_OUTCOME.woken);
    }
  });

  it('W6: with parked entries, acquire, reserve, acquireMany, withSlot and acquireWaiting of an instance with `line` stand behind the line', async () => {
    const subscriber = new Redis(url as string, { maxRetriesPerRequest: null });
    try {
      const slots = new GroupConcurrency(redis, {
        prefix,
        subscriber,
        line: { wake: async () => WAKE_OUTCOME.woken, promoteRetryMs: MINUTE, claimWindowMs: 5 * MINUTE },
      });
      made.push(slots);
      const two = { limit: 2, ttlMs: MINUTE };
      await slots.claim('g', 'X', two);
      await slots.claim('g', 'Y', two);
      await park(slots, 'A', { limit: 2 });
      await slots.release('g', 'X');
      // One slot is free, and it is A's (woken, on its way). Every take outside the line is refused.
      expect(await slots.acquire('g', 'N', two)).toBe('limit');
      expect((await slots.acquireDetailed('g', 'N', two)).outcome).toBe('limit');
      expect(await slots.reserve('g', 'N', two)).toBe('limit');
      expect((await slots.acquireMany('N', [{ group: 'g', limit: 2 }], MINUTE)).outcome).toBe('limit');
      expect((await slots.withSlot('g', 'N', two, async () => 'ran')).outcome).toBe('limit');
      expect((await slots.acquireWaiting('g', 'N', two, { timeoutMs: 0 })).outcome).toBe('limit');
      expect(await slots.count('g')).toBe(1);
      // The holder of the line's slot is admitted; the next free slot is anyone's again.
      expect((await slots.claim('g', 'A', two, { ticket: 't-A', safetyDelayMs: MINUTE })).outcome).toBe(
        'acquired',
      );
      await slots.release('g', 'Y');
      expect(await slots.acquire('g', 'N', two)).toBe('acquired');
      // An instance WITHOUT `line` on the same prefix does not see the line (documented).
      await park(slots, 'B', { limit: 2 });
      await slots.release('g', 'N');
      const blind = make({}, { line: false });
      expect(await slots.acquire('g', 'M', two)).toBe('limit');
      expect(await blind.acquire('g', 'M', two)).toBe('acquired');
    } finally {
      subscriber.disconnect();
    }
  });

  it('W3: index members and ticket records of lines that expired unattended are removed by any line script, without a sweeper', async () => {
    const slots = make({ promoteRetryMs: 20, claimWindowMs: 1_500 });
    for (let index = 0; index < 150; index += 1) {
      await slots.claim(`dead${index}`, 'X', one);
      await park(slots, `J${index}`, { group: `dead${index}`, safetyDelayMs: 1 });
    }
    // A busy group keeps the prefix keys alive.
    await slots.claim('busy', 'X', one);
    await park(slots, 'B0', { group: 'busy' });
    expect(await redis.zcard(`${prefix}~lidx`)).toBe(151);
    await sleep(1_700);
    for (let index = 1; index <= 2; index += 1) {
      await park(slots, `B${index}`, { group: 'busy' });
    }
    expect(await redis.zrange(`${prefix}~lidx`, 0, -1)).toEqual(['busy']);
    expect(await redis.hlen(`${prefix}~lt`)).toBe(3);
    expect(await redis.zcard(`${prefix}~ltd`)).toBe(3);
  });

  it('W4: one sweeper pass visits every group, however many more than maxGroups', async () => {
    const slots = make();
    const groups = Array.from({ length: 240 }, (_, index) => `s${index}`);
    for (const group of groups) {
      await slots.claim(group, 'X', { limit: 1, ttlMs: 300 });
      await park(slots, `J-${group}`, { group });
    }
    // The holders expire; nobody releases: only the sweeper hands the slots off.
    await sleep(400);
    const sweeper = new LineSweeper(slots, { everyMs: 1_000, maxGroups: 40 });
    sweeper.start();
    try {
      for (let poll = 0; poll < 34 && woken.length < groups.length; poll += 1) {
        await sleep(50);
      }
    } finally {
      await sweeper.stop();
    }
    // The first pass starts after 1 s: all 240 heads within it, not 40 per pass.
    expect(new Set(tickets()).size).toBe(groups.length);
  }, 30_000);

  it('W9: more expired entries than one prune batch ahead of a live one: none is woken, the live one is woken once they are gone', async () => {
    const slots = make();
    await slots.claim('g', 'X', one);
    const live = await park(slots, 'L');
    // 1 200 entries that expired unattended, ahead of L (their sequences are lower).
    const past = Date.now() - MINUTE;
    const pipeline = redis.pipeline();
    for (let index = 0; index < 1_200; index += 1) {
      const member = `dead${index}`;
      pipeline.zadd(`${prefix}~l:g`, live - 2_000 + index, member);
      pipeline.zadd(`${prefix}~ld:g`, past, member);
      pipeline.hset(`${prefix}~lm:g`, `t:${member}`, `t-${member}`, `k:t-${member}`, member);
    }
    await pipeline.exec();
    expect(await redis.zcard(`${prefix}~l:g`)).toBe(1_201);
    await slots.release('g', 'X');
    await slots.wakesSettled();
    expect(tickets()).toEqual(['t-L']);
    expect(await lineOf()).toEqual(['L']);
    expect(events.filter(([, event]) => event.kind === 'expired').length).toBeGreaterThanOrEqual(3);
  });
});

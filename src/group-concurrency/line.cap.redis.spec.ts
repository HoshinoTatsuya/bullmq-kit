import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import type { LineEvent } from './line-event.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * The size cap of a group's line (`maxLineLength`, passed with the limit) on a REAL Redis: a claim that
 * would make the line longer does not enter it and answers `full`; an entry already in the line keeps its
 * place; the cap holds under concurrent claims from separate connections, because the script that adds
 * the entry checks it.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const MINUTE = 60_000;

describeRedis('GroupConcurrency parking: the size cap of a line [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let events: Array<[string, LineEvent]>;
  let made: GroupConcurrency[];

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gcap-${randomUUID()}`;
    events = [];
    made = [];
  });
  afterEach(async () => {
    await Promise.all(made.map((slots) => slots.wakesSettled()));
  });

  const make = (client: Redis = redis) => {
    const slots = new GroupConcurrency(client, {
      prefix,
      line: {
        wake: async () => WAKE_OUTCOME.woken,
        promoteRetryMs: MINUTE,
        claimWindowMs: 5 * MINUTE,
        onLineEvent: (group, event) => {
          events.push([group, event]);
        },
      },
    });
    made.push(slots);
    return slots;
  };
  const entry = (holder: string) => ({ ticket: `t-${holder}`, safetyDelayMs: MINUTE });
  const capped = (maxLineLength: number) => ({ limit: 1, ttlMs: MINUTE, maxLineLength });
  const lineOrder = () => redis.zrange(`${prefix}~l:g`, 0, -1);

  it('a claim that would make the line longer than maxLineLength answers full, enters nothing, and is reported', async () => {
    const slots = make();
    expect((await slots.claim('g', 'X', capped(2))).outcome).toBe('acquired');
    expect(await slots.claim('g', 'A', capped(2), entry('A'))).toMatchObject({
      outcome: 'limit',
      position: 0,
    });
    expect(await slots.claim('g', 'B', capped(2), entry('B'))).toMatchObject({
      outcome: 'limit',
      position: 1,
    });
    expect(await slots.claim('g', 'C', capped(2), entry('C'))).toEqual({
      outcome: 'full',
      retryAfterMs: expect.any(Number),
      position: 2,
      seq: null,
    });
    expect(await lineOrder()).toEqual(['A', 'B']);
    expect(await redis.hexists(`${prefix}~lt`, 't-C')).toBe(0);
    expect(await redis.hexists(`${prefix}~lm:g`, 'k:t-C')).toBe(0);
    expect(events).toContainEqual(['g', { kind: 'full', length: 2, maxLineLength: 2 }]);
    expect(events.filter(([, event]) => event.kind === 'parked')).toHaveLength(2);
    // Without a cap the same claim enters.
    expect(await slots.claim('g', 'C', { limit: 1, ttlMs: MINUTE }, entry('C'))).toMatchObject({
      outcome: 'limit',
      position: 2,
    });
  });

  it('an entry already in the line keeps its place when the cap is below the line; a claim without an entry is never full', async () => {
    const slots = make();
    await slots.claim('g', 'X', capped(5));
    const a = await slots.claim('g', 'A', capped(5), entry('A'));
    await slots.claim('g', 'B', capped(5), entry('B'));
    const again = await slots.claim('g', 'A', capped(1), entry('A'));
    expect(again).toMatchObject({ outcome: 'limit', position: 0, seq: a.seq });
    // A job that comes back under another holder takes its entry over: not a new entry either.
    expect(await slots.claim('g', 'B2', capped(1), entry('B'))).toMatchObject({
      outcome: 'limit',
      position: 1,
    });
    expect(await lineOrder()).toEqual(['A', 'B2']);
    expect(await slots.claim('g', 'N', capped(1))).toMatchObject({
      outcome: 'limit',
      position: 2,
      seq: null,
    });
    expect(await slots.claim('g', 'N', capped(0), entry('N'))).toMatchObject({ outcome: 'full', seq: null });
  });

  it('a paused group still caps its line', async () => {
    const slots = make();
    await slots.pause('g');
    expect(await slots.claim('g', 'A', capped(1), entry('A'))).toMatchObject({
      outcome: 'paused',
      position: 0,
    });
    expect(await slots.claim('g', 'B', capped(1), entry('B'))).toMatchObject({ outcome: 'full', seq: null });
    expect(await lineOrder()).toEqual(['A']);
  });

  it('the cap holds under concurrent claims from separate connections', async () => {
    const clients = Array.from({ length: 8 }, () => new Redis(url as string, { maxRetriesPerRequest: null }));
    try {
      const instances = clients.map((client) => make(client));
      await (instances[0] as GroupConcurrency).claim('g', 'X', capped(10));
      const outcomes = await Promise.all(
        Array.from({ length: 80 }, (_, index) =>
          (instances[index % instances.length] as GroupConcurrency)
            .claim('g', `J${index}`, capped(10), entry(`J${index}`))
            .then(({ outcome }) => outcome),
        ),
      );
      expect(outcomes.filter((outcome) => outcome === 'limit')).toHaveLength(10);
      expect(outcomes.filter((outcome) => outcome === 'full')).toHaveLength(70);
      expect(await redis.zcard(`${prefix}~l:g`)).toBe(10);
      expect(await redis.hlen(`${prefix}~lt`)).toBe(10);
    } finally {
      await Promise.all(made.map((slots) => slots.wakesSettled()));
      await Promise.all(clients.map((client) => client.quit()));
    }
  });

  it('maxLineLength is checked before Redis', async () => {
    const slots = make();
    await expect(slots.claim('g', 'A', capped(-1), entry('A'))).rejects.toThrow(/maxLineLength/);
    await expect(slots.claim('g', 'A', capped(1.5), entry('A'))).rejects.toThrow(/maxLineLength/);
    expect(await redis.exists(`${prefix}:g`, `${prefix}~l:g`)).toBe(0);
  });
});

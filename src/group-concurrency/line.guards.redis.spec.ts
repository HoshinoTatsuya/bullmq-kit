import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { LINE_SCRIPTS } from './line-scripts.constant';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * The guards of the follow-up scripts against a STALE answer, on a REAL Redis: a wake's or a look-ahead
 * check's answer can arrive after the entry was removed and entered again (a new sequence), or after a newer
 * wake stamped it (a new stamp). Each case calls the script with the old values directly — the race is the
 * input, not something to wait for — and states what the guard keeps.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const MINUTE = 60_000;

describeRedis('GroupConcurrency parking: stale follow-ups change nothing [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let prefix: string;
  let slots: GroupConcurrency;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gg-${randomUUID()}`;
    // `away`: a wake changes nothing by itself, so only the scripts the test calls touch the entry.
    slots = new GroupConcurrency(redis, {
      prefix,
      line: { wake: async () => WAKE_OUTCOME.away, promoteRetryMs: MINUTE, claimWindowMs: 5 * MINUTE },
    });
  });
  afterEach(async () => {
    await slots.wakesSettled();
  });

  const one = { limit: 1, ttlMs: MINUTE };
  const keys = () => [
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
  const run = async (script: string, ...args: (string | number)[]) =>
    await redis.eval(script, keys().length, ...keys(), ...args);
  /** A: refused behind X and entered the line; its sequence. */
  const enter = async (holder = 'A'): Promise<number> => {
    const refused = await slots.claim('g', holder, one, { ticket: `t-${holder}`, safetyDelayMs: MINUTE });
    if (refused.seq === null) {
      throw new Error(`${holder} was admitted, not parked`);
    }
    return refused.seq;
  };
  /** X holds the only slot; A is in the line and woken once X releases: its sequence and wake stamp. */
  const woken = async (): Promise<{ seq: number; stamp: string }> => {
    await slots.claim('g', 'X', one);
    const seq = await enter();
    await slots.release('g', 'X');
    await slots.wakesSettled();
    const stamp = await redis.hget(`${prefix}~lm:g`, 'w:A');
    if (stamp === null) {
      throw new Error('A was not woken');
    }
    return { seq, stamp };
  };

  it('unparkMany: an entry that left and entered again is not removed by the old sequence', async () => {
    await slots.claim('g', 'X', one);
    const first = await enter();
    await slots.unpark('g', 'A');
    const second = await enter();
    // Fixture control: a new incarnation.
    expect(second).toBeGreaterThan(first);
    const reply = (await run(LINE_SCRIPTS.unparkMany, MINUTE, 5 * MINUTE, 'g', 0, 'A', first)) as unknown[];
    expect(reply[0]).toBe(0);
    expect(await redis.zscore(`${prefix}~l:g`, 'A')).toBe(String(second));
    // The guard is the sequence, not "nothing to remove": the current one is removed.
    const current = (await run(
      LINE_SCRIPTS.unparkMany,
      MINUTE,
      5 * MINUTE,
      'g',
      0,
      'A',
      second,
    )) as unknown[];
    expect(current[0]).toBe(1);
  });

  it('transit: an answer to an older wake (the stamp changed since) does not renew the entry', async () => {
    const { seq, stamp } = await woken();
    const newer = `${stamp}-newer`;
    await redis.hset(`${prefix}~lm:g`, 'w:A', newer);
    const deadline = await redis.zscore(`${prefix}~ld:g`, 'A');
    expect(await run(LINE_SCRIPTS.transit, 'A', seq, stamp, MINUTE, 5 * MINUTE, 'g')).toBe(0);
    expect(await redis.zscore(`${prefix}~ld:g`, 'A')).toBe(deadline);
    expect(await redis.hget(`${prefix}~lm:g`, 'w:A')).toBe(newer);
    // Control: the answer to the current wake does renew it.
    expect(await run(LINE_SCRIPTS.transit, 'A', seq, newer, MINUTE, 5 * MINUTE, 'g')).toBe(1);
  });

  it('transit: an answer for an earlier incarnation does not renew the new one, even with the same stamp text', async () => {
    const { seq, stamp } = await woken();
    await slots.unpark('g', 'A');
    await slots.claim('g', 'X', one);
    const again = await enter();
    // The same stamp text again: `__gen` restarts when a line empties, so within one millisecond it can repeat.
    await redis.hset(`${prefix}~lm:g`, 'w:A', stamp);
    expect(again).not.toBe(seq);
    expect(await run(LINE_SCRIPTS.transit, 'A', seq, stamp, MINUTE, 5 * MINUTE, 'g')).toBe(0);
    expect(await run(LINE_SCRIPTS.transit, 'A', again, stamp, MINUTE, 5 * MINUTE, 'g')).toBe(1);
  });

  it('transit: an entry whose job took a slot elsewhere (mode 2) is not renewed by a check', async () => {
    const { seq, stamp } = await woken();
    // The stamp `away` writes: notBefore:gen:2:interval.
    const [notBefore, gen, , interval] = stamp.split(':');
    const away = `${notBefore}:${gen}:2:${interval}`;
    await redis.hset(`${prefix}~lm:g`, 'w:A', away);
    const deadline = await redis.zscore(`${prefix}~ld:g`, 'A');
    expect(await run(LINE_SCRIPTS.transit, 'A', seq, away, MINUTE, 5 * MINUTE, 'g')).toBe(0);
    expect(await redis.zscore(`${prefix}~ld:g`, 'A')).toBe(deadline);
  });

  it('unstamp: a stamp written by a newer wake is kept', async () => {
    const { stamp } = await woken();
    const newer = `${stamp}-newer`;
    await redis.hset(`${prefix}~lm:g`, 'w:A', newer);
    expect(await redis.eval(LINE_SCRIPTS.unstamp, 1, `${prefix}~lm:g`, 'A', stamp)).toBe(0);
    expect(await redis.hget(`${prefix}~lm:g`, 'w:A')).toBe(newer);
    expect(await redis.eval(LINE_SCRIPTS.unstamp, 1, `${prefix}~lm:g`, 'A', newer)).toBe(1);
  });
});

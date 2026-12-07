import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';

import Redis from 'ioredis';

/**
 * The BEFORE side of repro/bullmq-tenant-limit.ts: the INCR/DECR counter's calls and the bookkeeping
 * that classifies a stalled job. The published numbers say how many `stalled` releases freed a slot
 * nobody held; that is only true if a job counts as "had a slot to give back" exactly when its INCR has
 * no DECR yet, including a job killed between an INCR over the limit and the DECR that undoes it, and if
 * every counter call is counted together with the call, so the counts add up to the counter.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;
const COUNTER = resolve(__dirname, '..', 'repro', 'tenant-limit', 'counter');
const lua = (name: string) => readFileSync(join(COUNTER, `${name}.lua`), 'utf8');
const LIMIT = 3;

describeRedis('repro counter scripts against a real Redis [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let keys: { counter: string; holding: string; over: string; events: string; dead: string };

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  beforeEach(() => {
    const run = `repro-spec:${randomUUID()}`;
    keys = {
      counter: `${run}:counter`,
      holding: `${run}:holding`,
      over: `${run}:over`,
      events: `${run}:events`,
      dead: `${run}:dead`,
    };
  });
  afterEach(async () => {
    await redis.del(...Object.values(keys));
  });
  afterAll(async () => {
    await redis.quit();
  });

  const take = (member: string) =>
    redis.eval(
      lua('take'),
      4,
      keys.counter,
      keys.holding,
      keys.over,
      keys.events,
      member,
      LIMIT,
    ) as Promise<number>;
  const undo = (member: string) => redis.eval(lua('undo'), 3, keys.counter, keys.over, keys.events, member);
  const release = (source: string, releases: boolean, member = '') =>
    redis.eval(
      lua('release'),
      3,
      keys.counter,
      keys.holding,
      keys.events,
      member,
      source,
      releases ? '1' : '0',
    );
  const stalled = (jobId: string, releases: boolean) =>
    redis.eval(
      lua('stalled'),
      5,
      keys.dead,
      keys.holding,
      keys.over,
      keys.counter,
      keys.events,
      jobId,
      releases ? '1' : '0',
    );
  const events = async () => {
    const all = await redis.hgetall(keys.events);
    return (name: string) => Number(all[name] ?? '0');
  };

  it('a stalled job has a slot to give back exactly when its INCR has no DECR yet', async () => {
    // Killed process 10 had: job-a admitted (holding), job-b over the limit before its undo, job-c over
    // the limit after its undo, job-d fetched with no INCR. Living process 20 holds job-e.
    for (const job of ['a', 'b', 'c']) {
      await take(`10:job-0-${job}`);
    }
    expect(await take('10:job-b')).toBe(4);
    expect(await take('10:job-c')).toBe(5);
    await undo('10:job-c');
    await take('20:job-e');
    await redis.sadd(keys.dead, '10');

    expect(await stalled('job-0-a', false)).toBe(1);
    expect(await stalled('job-b', false)).toBe(1);
    expect(await stalled('job-c', false)).toBe(0);
    expect(await stalled('job-d', false)).toBe(0);
    expect(await stalled('job-e', false)).toBe(0);
    const count = await events();
    expect([count('stalled:had-slot'), count('stalled:no-slot')]).toEqual([2, 3]);
  });

  it('every counter call is counted with the call: the counts add up to the counter', async () => {
    await redis.sadd(keys.dead, '10');
    for (const job of ['a', 'b', 'c', 'd', 'e']) {
      if ((await take(`10:${job}`)) > LIMIT) {
        await undo(`10:${job}`);
      }
    }
    await release('finally', true, '10:a');
    await release('failed', true);
    await release('retry', true);
    await stalled('b', true);
    await stalled('b', true); // a second report of the same job has nothing left to give back
    await stalled('d', true);
    const count = await events();
    expect([count('incr:admitted'), count('incr:over-limit'), count('decr:undo')]).toEqual([3, 2, 2]);
    expect([count('decr:finally'), count('decr:failed'), count('decr:retry'), count('decr:stalled')]).toEqual(
      [1, 1, 1, 3],
    );
    expect([count('stalled:had-slot'), count('stalled:no-slot')]).toEqual([1, 2]);
    const expected =
      count('incr:admitted') +
      count('incr:over-limit') -
      count('decr:undo') -
      count('decr:finally') -
      count('decr:failed') -
      count('decr:retry') -
      count('decr:stalled');
    expect(Number(await redis.get(keys.counter))).toBe(expected);
    expect(expected).toBe(-3);
  });

  it('a place the variant does not use ends the holding of `finally` but sends no DECR', async () => {
    await take('10:a');
    expect(await release('finally', false, '10:a')).toBeNull();
    expect(await redis.sismember(keys.holding, '10:a')).toBe(0);
    expect(await redis.get(keys.counter)).toBe('1');
    await redis.sadd(keys.dead, '10');
    expect(await stalled('a', false)).toBe(0);
    expect(await redis.get(keys.counter)).toBe('1');
    expect((await events())('decr:stalled')).toBe(0);
  });
});

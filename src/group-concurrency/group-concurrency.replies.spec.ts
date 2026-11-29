import { GroupConcurrency } from './group-concurrency';
import type { GroupConcurrencyRedis } from './group-concurrency-redis.type';
import { redisHashTag } from './redis-hash-tag';

/**
 * Without Redis: checking the SHAPE of script replies and the hash tag rule. A substituted
 * reply is what a script would return after a bad edit or a foreign proxy:
 * it must be a refusal with a reason, not a silently read outcome.
 */
describe('GroupConcurrency: script reply shape', () => {
  const answering = (reply: unknown): GroupConcurrencyRedis => ({
    eval: async () => reply,
  });
  const slot = { limit: 1, ttlMs: 1_000 };

  it.each([
    ['not an array', 'x'],
    ['an array not of two', [1]],
    ['an unfamiliar outcome code', [9, -1]],
  ])('acquire: %s — refused with "unexpected reply"', async (_case, reply) => {
    await expect(
      new GroupConcurrency(answering(reply), { prefix: 'p' }).acquireDetailed('g', 'h', slot),
    ).rejects.toThrow('unexpected reply from the acquire script');
  });

  it('the hint only on limit: on acquired it is null even if the script returned it', async () => {
    expect(
      await new GroupConcurrency(answering([1, 5_000]), { prefix: 'p' }).acquireDetailed('g', 'h', slot),
    ).toEqual({
      outcome: 'acquired',
      retryAfterMs: null,
    });
    expect(
      await new GroupConcurrency(answering([0, 5_000]), { prefix: 'p' }).acquireDetailed('g', 'h', slot),
    ).toEqual({
      outcome: 'limit',
      retryAfterMs: 5_000,
    });
    expect(
      await new GroupConcurrency(answering([0, -1]), { prefix: 'p' }).acquireDetailed('g', 'h', slot),
    ).toEqual({
      outcome: 'limit',
      retryAfterMs: null,
    });
  });

  it.each([
    ['not an array', 'x', 'unexpected reply from the group acquire script'],
    ['not of three', [1, -1], 'unexpected reply from the group acquire script'],
    ['codes not an array', [1, -1, 'x'], 'unexpected reply from the group acquire script'],
    ['fewer codes than groups', [1, -1, [1]], '1 codes for 2 groups'],
  ])('acquireMany: %s — refused', async (_case, reply, message) => {
    const groups = [
      { group: 'a', limit: 1 },
      { group: 'b', limit: 1 },
    ];
    await expect(
      new GroupConcurrency(answering(reply), { prefix: 'p' }).acquireMany('h', groups, 1_000),
    ).rejects.toThrow(message);
  });

  it.each([
    ['not an array', 'x'],
    ['odd length', ['a', 1, 'b']],
  ])('holders: %s — refused', async (_case, reply) => {
    await expect(new GroupConcurrency(answering(reply), { prefix: 'p' }).holders('g')).rejects.toThrow(
      'unexpected reply from the holders script',
    );
  });
});

describe('prefix hash tag by the Redis Cluster rule', () => {
  const stub: GroupConcurrencyRedis = { eval: async () => [1, -1] };

  it.each([
    ['{app}:slots', 'app'],
    ['{a}:slots', 'a'],
    ['x{app}y', 'app'],
    ['{app}{other}', 'app'],
    ['app:slots', null],
    ['{}:slots', null],
    ['app{}{t}', null],
    ['{}x{t}', null],
    ['app{x', null],
    ['app}x{', null],
  ] as const)('%s → tag %p', (prefix, tag) => {
    expect(redisHashTag(prefix)).toBe(tag);
    const make = () => new GroupConcurrency(stub, { prefix, cluster: true });
    if (tag === null) {
      expect(make).toThrow('hash tag');
    } else {
      expect(make).not.toThrow();
    }
  });
});

describe('hash tag with the ioredis client keyPrefix', () => {
  it('a tag in the client keyPrefix counts: ioredis puts it before the prefix', () => {
    const tagged = { eval: async () => [1, -1], options: { keyPrefix: '{kp}:' } };
    const untagged = { eval: async () => [1, -1], options: { keyPrefix: 'kp:' } };
    expect(() => new GroupConcurrency(tagged, { prefix: 'slots', cluster: true })).not.toThrow();
    expect(() => new GroupConcurrency(untagged, { prefix: 'slots', cluster: true })).toThrow('hash tag');
  });
});

import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { promisify } from 'node:util';

import Redis from 'ioredis';

/**
 * The benchmarks in bench/ start with FLUSHALL. `scripts/with-redis.sh` keeps a REDIS_TEST_URL that
 * is already set, so a variable left in the shell would point a benchmark at a Redis with real data:
 * every benchmark must refuse a Redis that holds any key, before its first FLUSHALL.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;
const BENCH = resolve(__dirname, '..', 'bench');

type Guard = {
  assertThrowawayRedis(redis: { info(section: string): Promise<string> }): Promise<void>;
  benchRedisUrl(): string;
  keysInKeyspace(info: string): number;
};
const guard = require(join(BENCH, 'throwaway-redis.cjs')) as Guard;

const info = (text: string) => ({ info: async () => text });

describe('bench guard: a benchmark runs only against an empty Redis', () => {
  it('counts the keys of every database', () => {
    expect(guard.keysInKeyspace('# Keyspace\r\n')).toBe(0);
    expect(
      guard.keysInKeyspace(
        '# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0,subexpiry=0\r\ndb7:keys=1,expires=1,avg_ttl=5\r\n',
      ),
    ).toBe(4);
  });

  it('an empty server passes; one key in another database is a refusal', async () => {
    await expect(guard.assertThrowawayRedis(info('# Keyspace\r\n'))).resolves.toBeUndefined();
    await expect(
      guard.assertThrowawayRedis(info('# Keyspace\r\ndb3:keys=1,expires=0,avg_ttl=0\r\n')),
    ).rejects.toThrow('this Redis holds 1 keys, and the benchmark starts with FLUSHALL');
  });

  it('every benchmark that flushes calls the guard and has no default address', () => {
    const flushing = readdirSync(BENCH)
      .filter((file) => file.endsWith('.cjs') && file !== 'throwaway-redis.cjs')
      .map((file) => ({ file, text: readFileSync(join(BENCH, file), 'utf8') }))
      .filter(({ text }) => text.includes('flushall('));
    // Not a degenerate sample: bench/ has eight benchmarks that flush.
    expect(flushing.map(({ file }) => file).sort()).toEqual([
      'acquire-or-delay-load.cjs',
      'capacity.cjs',
      'line-cost.cjs',
      'meta-probe.cjs',
      'order-flip.cjs',
      'orphan-cleanup.cjs',
      'park-load.cjs',
      'slot-wait-load.cjs',
    ]);
    for (const { file, text } of flushing) {
      expect({ file, guarded: text.includes('await assertThrowawayRedis(') }).toEqual({
        file,
        guarded: true,
      });
      expect({ file, address: /redis:\/\/127\.0\.0\.1/.test(text) }).toEqual({ file, address: false });
    }
  });
});

describeRedis('bench guard against a real Redis [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  it('a benchmark pointed at a Redis with data exits non-zero and the data is still there', async () => {
    const key = `bench-guard-${randomUUID()}`;
    await redis.set(key, 'real data', 'EX', 60);
    const run = promisify(execFile)(process.execPath, [join(BENCH, 'meta-probe.cjs')], {
      env: { ...process.env, REDIS_TEST_URL: url as string },
      timeout: 30_000,
    });
    await expect(run).rejects.toMatchObject({
      code: 1,
      stderr: expect.stringContaining('and the benchmark starts with FLUSHALL'),
    });
    expect(await redis.get(key)).toBe('real data');
    await redis.del(key);
  });
});

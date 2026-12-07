import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { FairShare } from './fair-share/fair-share';
import { GroupConcurrency } from './group-concurrency/group-concurrency';
import { GroupRateLimit } from './group-rate-limit/group-rate-limit';
import { QueueInspector } from './inspect/queue-inspector';
import { LuaScript } from './lua-script';

/**
 * Scripts go by SHA on REAL Redis. The script cache is global to the server and specs in the other
 * jest worker load the same scripts, so "the server lost the script" is not a real SCRIPT FLUSH (they
 * could put it back between the flush and the call): it is a SHA nobody can load, which the server
 * answers with NOSCRIPT every time.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;
const NEVER_LOADED_SHA = '0'.repeat(40);

describeRedis('LuaScript [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let calls: string[];
  /** When set, EVALSHA asks for a SHA the server never has: every call answers NOSCRIPT. */
  let forgetScripts: boolean;
  /** The real client with `eval` and `evalsha` recorded; every other method is the client's own. */
  let recorded: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
    recorded = new Proxy(redis, {
      get(target, property) {
        if (property === 'eval') {
          return (script: string, numKeys: number, ...args: (string | number)[]) => {
            calls.push('eval');
            return target.eval(script, numKeys, ...args);
          };
        }
        if (property === 'evalsha') {
          return (sha: string, numKeys: number, ...args: (string | number)[]) => {
            calls.push('evalsha');
            return target.evalsha(forgetScripts ? NEVER_LOADED_SHA : sha, numKeys, ...args);
          };
        }
        const value: unknown = Reflect.get(target, property, target);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(() => {
    calls = [];
    forgetScripts = false;
  });

  it('sends the SHA, not the text: once the server has the script, a call is one EVALSHA', async () => {
    const script = `return ARGV[1] -- ${randomUUID()}`;
    expect(await LuaScript.run(recorded, script, 0, 'first')).toBe('first');
    // The script is new to the server: NOSCRIPT, then EVAL, which also caches it.
    expect(calls).toEqual(['evalsha', 'eval']);
    calls = [];
    expect(await LuaScript.run(recorded, script, 0, 'second')).toBe('second');
    expect(calls).toEqual(['evalsha']);
    expect(LuaScript.sha(script)).toBe(await redis.script('LOAD', script));
  });

  it('NOSCRIPT (restart, SCRIPT FLUSH, failover) is retried via EVAL, and the call succeeds', async () => {
    const script = `return ARGV[1] -- ${randomUUID()}`;
    await LuaScript.run(recorded, script, 0, 'warm');
    forgetScripts = true;
    calls = [];
    expect(await LuaScript.run(recorded, script, 0, 'after a flush')).toBe('after a flush');
    expect(calls).toEqual(['evalsha', 'eval']);
  });

  it('any other error is the answer: it is not retried via EVAL', async () => {
    const script = `return redis.error_reply('BOOM ${randomUUID()}')`;
    await expect(LuaScript.run(recorded, script, 0)).rejects.toThrow('BOOM');
    calls = [];
    await expect(LuaScript.run(recorded, script, 0)).rejects.toThrow('BOOM');
    expect(calls).toEqual(['evalsha']);
  });

  it('a client without evalsha sends EVAL', async () => {
    const evalOnly = { eval: recorded.eval.bind(recorded) };
    expect(await LuaScript.run(evalOnly, 'return ARGV[1]', 0, 'x')).toBe('x');
    expect(calls).toEqual(['eval']);
  });

  /** Every class that runs scripts goes through LuaScript: the second round of calls is EVALSHA only. */
  it.each([
    [
      'GroupConcurrency acquire, heartbeat, count, holders, release, clear',
      async () => {
        const slots = new GroupConcurrency(recorded, { prefix: `lua-gc-${randomUUID()}` });
        const slot = { limit: 2, ttlMs: 10_000 };
        await slots.acquire('g', 'h', slot);
        await slots.acquireDetailed('g', 'h2', slot);
        await slots.acquireMany('h', [{ group: 'g2', limit: 1 }], 10_000);
        await slots.heartbeat('g', 'h', 10_000);
        await slots.count('g');
        await slots.holders('g');
        await slots.release('g', 'h');
        await slots.clear('g');
      },
      8,
    ],
    [
      'FairShare acquire, holders, release',
      async () => {
        const pool = new FairShare(recorded, { prefix: `lua-fs-${randomUUID()}` });
        await pool.acquire('p', 'A', 'a', { poolLimit: 2, ttlMs: 10_000 });
        await pool.holders('p');
        await pool.release('p', 'A', 'a');
      },
      3,
    ],
    [
      'GroupRateLimit take',
      async () => {
        await new GroupRateLimit(recorded, { prefix: `lua-rl-${randomUUID()}` }).take('g', {
          limit: 5,
          intervalMs: 1_000,
        });
      },
      1,
    ],
    [
      'QueueInspector inspect',
      async () => {
        await new QueueInspector(recorded, { queuePrefixes: [`bull:lua-qi-${randomUUID()}`] }).inspect();
      },
      1,
    ],
  ])('%s go by SHA', async (_name, use, scripts) => {
    await use();
    calls = [];
    await use();
    expect(calls).toEqual(Array(scripts).fill('evalsha'));
  });
});

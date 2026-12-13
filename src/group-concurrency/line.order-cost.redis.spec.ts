import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { WAKE_OUTCOME } from './wake-outcome.constant';

/**
 * What priorities cost a deep line: no script does work in proportion to the line's length when its
 * first entry of a priority above 0 arrives or its last one leaves, and the hand-off finds an entry of
 * priority 0 behind a long run of prioritized ones without walking the run.
 *
 * Measured as work, not time: MONITOR shows every command a script runs, with its arguments. Only commands
 * that name this test's prefix are counted (other specs on the same server name other prefixes), and after
 * every step a marker sent by the same client proves that MONITOR has delivered everything the step caused.
 * Left out, as in `line.fifo-cost.redis.spec.ts`: `PEXPIRE` and the `ZADD` of the line index that comes
 * with it (issued only when a key's TTL is shorter than the new one, which depends on how many
 * milliseconds passed between two calls).
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const MINUTE = 60_000;

describeRedis('the cost of a line priority order does not grow with the line [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  /** One recorded command: its name and arguments, the prefix replaced by `P`. */
  type Command = readonly string[];

  /**
   * Runs `work` and returns the commands it caused that name `prefix`. A MONITOR connection made as
   * ioredis's own `monitor()` makes it, but with an error listener from the start (see
   * `line.fifo-cost.redis.spec.ts`): errors count only while measuring and are asserted empty.
   */
  const commandsOf = async (prefix: string, work: () => Promise<unknown>): Promise<Command[]> => {
    const monitor = redis.duplicate({ monitor: true, lazyConnect: false });
    const errors: Error[] = [];
    let measuring = false;
    monitor.on('error', (error: Error) => {
      if (measuring) {
        errors.push(error);
      }
    });
    await new Promise<void>((resolve) => {
      monitor.once('monitoring', () => resolve());
    });
    const seen: Command[] = [];
    const marker = `order-cost-${randomUUID()}`;
    let reached: () => void = () => undefined;
    const delivered = new Promise<void>((resolve) => {
      reached = resolve;
    });
    let done = false;
    monitor.on('monitor', (_time: string, raw: unknown[]) => {
      const args = raw.map(String);
      const command = (args[0] ?? '').toLowerCase();
      if (command === 'echo' && args[1] === marker) {
        // Everything after the marker (the test's own reads, until the connection closes) is not the step's.
        done = true;
        reached();
        return;
      }
      if (done || !args.some((arg) => arg.includes(prefix)) || command === 'evalsha' || command === 'eval') {
        return;
      }
      const keyed = args.slice(1).map((arg) => arg.split(prefix).join('P'));
      if (command === 'pexpire' || (command === 'zadd' && keyed[0] === 'P~lidx')) {
        return;
      }
      seen.push([command, ...keyed]);
    });
    try {
      measuring = true;
      await work();
      await redis.echo(marker);
      await delivered;
    } finally {
      measuring = false;
      monitor.disconnect();
    }
    expect(errors).toEqual([]);
    return seen;
  };

  const make = (prefix: string) =>
    new GroupConcurrency(redis, {
      prefix,
      line: { wake: async () => WAKE_OUTCOME.woken, promoteRetryMs: 10 * MINUTE, claimWindowMs: 10 * MINUTE },
    });
  const slot = { limit: 1, ttlMs: 10 * MINUTE };
  const entry = (holder: string, priority = 0) => ({
    ticket: `t-${holder}`,
    safetyDelayMs: 10 * MINUTE,
    priority,
  });
  /** `count` refused claims that enter the line, 100 at a time. */
  const fill = async (slots: GroupConcurrency, count: number, priority: number, name = 'F') => {
    for (let start = 0; start < count; start += 100) {
      await Promise.all(
        Array.from({ length: Math.min(100, count - start) }, (_, offset) =>
          slots.claim('g', `${name}${start + offset}`, slot, entry(`${name}${start + offset}`, priority)),
        ),
      );
    }
  };
  /** The shape of a command list: name and first key of each command, in order. */
  const shape = (commands: Command[]) => commands.map(([name, key]) => `${name} ${key ?? ''}`);
  /** Members written to the order key: the score/member pairs of every ZADD on it. */
  const orderWrites = (commands: Command[]) =>
    commands
      .filter(([name, key]) => name === 'zadd' && key === 'P~lp:g')
      .reduce((sum, command) => sum + (command.length - 2) / 2, 0);

  it('the first prioritized entry of a line and its removal issue the same commands in a line of 50 entries and of 5,000', async () => {
    const measured = [];
    for (const length of [50, 5_000]) {
      const prefix = `order-cost-${randomUUID()}`;
      const slots = make(prefix);
      expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
      await fill(slots, length, 0);
      // Load the scripts, so each step below is one EVALSHA and nothing else.
      await slots.claim('w', 'X', slot);
      await slots.claim('w', 'W', slot, entry('W', 1));
      await slots.unpark('w', 'W');
      expect(await redis.exists(`${prefix}~lp:g`)).toBe(0);
      let entered: unknown;
      const on = await commandsOf(prefix, async () => {
        entered = await slots.claim('g', 'P', slot, entry('P', 1));
      });
      // The entry stands behind every entry of priority 0.
      expect(entered).toMatchObject({ outcome: 'limit', position: length });
      const orderSize = await redis.zcard(`${prefix}~lp:g`);
      const off = await commandsOf(prefix, async () => {
        expect(await slots.unpark('g', 'P')).toBe(true);
      });
      const orderLeft = await redis.exists(`${prefix}~lp:g`);
      expect(await redis.zcard(`${prefix}~l:g`)).toBe(length);
      measured.push({ on, off, orderSize, orderLeft });
      await slots.wakesSettled();
    }
    const [short, long] = measured as [(typeof measured)[0], (typeof measured)[0]];
    // Fixture control: the steps did run scripts on the line and the order.
    expect(short.on.length).toBeGreaterThan(10);
    expect(short.off.length).toBeGreaterThan(10);
    expect(shape(long.on)).toEqual(shape(short.on));
    expect(shape(long.off)).toEqual(shape(short.off));
    // Nothing reads or writes the line in bulk: the arguments are as many in both lines, and the order is
    // written with the new entry's two members.
    const argumentsOf = (commands: Command[]) => commands.reduce((sum, command) => sum + command.length, 0);
    expect(argumentsOf(long.on)).toBe(argumentsOf(short.on));
    expect(argumentsOf(long.off)).toBe(argumentsOf(short.off));
    expect(orderWrites(long.on)).toBe(2);
    expect(long.on.length).toBeLessThan(60);
    // The order held the new entry's two members only, and its removal left no order key.
    expect([long.orderSize, long.orderLeft]).toEqual([2, 0]);
  }, 120_000);

  it('the hand-off finds an entry of priority 0 behind 5,000 prioritized entries by a search (doubling, then halving), not a walk', async () => {
    const measured: Array<{ commands: Command[]; woken: string[] }> = [];
    for (const length of [50, 5_000]) {
      const prefix = `order-cost-${randomUUID()}`;
      const woken: string[] = [];
      const slots = new GroupConcurrency(redis, {
        prefix,
        line: {
          wake: async (ticket) => {
            woken.push(ticket);
            return WAKE_OUTCOME.woken;
          },
          promoteRetryMs: 10 * MINUTE,
          claimWindowMs: 10 * MINUTE,
        },
      });
      expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
      await fill(slots, length, 3);
      // A newcomer of priority 0 stands ahead of every prioritized entry, at the end of the line.
      expect(await slots.claim('g', 'Z', slot, entry('Z'))).toMatchObject({ outcome: 'limit', position: 0 });
      await slots.claim('w', 'X', slot);
      await slots.release('w', 'X');
      const commands = await commandsOf(prefix, async () => {
        await slots.release('g', 'X');
        await slots.wakesSettled();
      });
      measured.push({ commands, woken });
      expect((await slots.claim('g', 'Z', slot, entry('Z'))).outcome).toBe('acquired');
      await slots.wakesSettled();
    }
    const [short, long] = measured as [(typeof measured)[0], (typeof measured)[0]];
    expect(short.woken).toEqual(['t-Z']);
    expect(long.woken).toEqual(['t-Z']);
    // Each step of the search reads one entry of the line and counts the order once, and the steps grow with
    // log2 of the distance (doubling to it, then halving back): a hundred times the line adds about
    // 2 · log2 100 ≈ 14 steps, not 4,950 entries.
    const reads = (commands: Command[]) =>
      commands.filter(([name, key]) => (name === 'zrange' && key === 'P~l:g') || name === 'zcount').length;
    expect(reads(short.commands)).toBeGreaterThan(4);
    expect(reads(long.commands) - reads(short.commands)).toBeLessThanOrEqual(2 * 2 * 8);
    expect(long.commands.length).toBeLessThan(short.commands.length + 2 * 2 * 8);
  }, 120_000);
});

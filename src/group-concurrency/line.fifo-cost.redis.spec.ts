import { randomUUID } from 'node:crypto';

import { GroupConcurrency as GroupConcurrency012 } from 'bullmq-kit-0-12';
import Redis from 'ioredis';

import { LuaScript } from '../lua-script';
import { GroupConcurrency } from './group-concurrency';
import { LINE_SCRIPTS } from './line-scripts.constant';
import { GROUP_CONCURRENCY_SCRIPTS } from './scripts.constant';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * What priorities cost a line that has none: nothing. A line whose entries all have priority 0 keeps no
 * order key and runs the very commands of the published 0.12.0 (`bullmq-kit-0-12`), script by script.
 *
 * Measured with MONITOR, which shows every command a script runs: only commands that name this test's
 * prefix are counted (specs running in parallel on the same server name other prefixes; `INFO
 * commandstats` would count theirs too), and after every step a marker sent by the same client proves
 * that MONITOR has delivered everything the step caused. Each command is compared as its name and its
 * first key (the prefix replaced), so a script that reads another key, or the same key more often, is
 * a difference. Left out: `TIME` (names no key, one per script in both versions), `PEXPIRE` and the
 * `ZADD` of the line index that comes with it (issued only when a key's TTL is shorter than the new one,
 * which depends on how many milliseconds passed between two calls, not on the code), and the prefix's pause bookkeeping (`~pu`/`~ps` and its `pauses` script,
 * once per sweep cycle and per `lineSummary`: 0.13's pause feature, not the line). That no line script
 * reads a pause while no group of the prefix is paused is asserted separately.
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const MINUTE = 60_000;

type Slots = GroupConcurrency | GroupConcurrency012;
interface Step {
  readonly name: string;
  readonly run: (slots: Slots) => Promise<unknown>;
}

describeRedis('a line without priorities costs what it cost in 0.12.0 [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  const pausesSha = LuaScript.sha(GROUP_CONCURRENCY_SCRIPTS.pauses);

  /**
   * A MONITOR connection, made as ioredis's own `monitor()` makes it but with an error listener from the
   * start: ioredis enters monitor mode a microtask after the server's OK, so lines that arrive in the same
   * read before that are parsed as replies and reported as errors of the connection (and lines still in
   * flight when it closes, the same way). Neither can be this test's commands — they are sent after the
   * connection monitors, and counted only up to the last step's marker — so errors count only between
   * `start` and `close`, and `errors` is asserted empty.
   */
  const monitorOf = async () => {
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
    return {
      monitor,
      errors,
      start: () => {
        measuring = true;
      },
      close: () => {
        measuring = false;
        monitor.disconnect();
      },
    };
  };

  /** One version on its own prefix: the instance and the outcomes its waker answers per ticket. */
  const make = (version: '0.12' | '0.13', prefix: string) => {
    const outcomes = new Map<string, WakeOutcome>();
    const line = {
      wake: async (ticket: string): Promise<WakeOutcome> => outcomes.get(ticket) ?? WAKE_OUTCOME.woken,
      promoteRetryMs: 10 * MINUTE,
      claimWindowMs: 10 * MINUTE,
    };
    const slots: Slots =
      version === '0.12'
        ? new GroupConcurrency012(redis, { prefix, line: line as never })
        : new GroupConcurrency(redis, { prefix, line });
    return { slots, outcomes };
  };

  /**
   * Every line script of 0.12 on a line of priority-0 entries: takes without a line, refusals that enter,
   * parks, a refusal without a ticket, hand-offs by release, an admission from the line, a re-claim, a job
   * back under another holder, unpark, gone entries with a look-ahead, an unwakeable entry, a job that
   * moved to another group's line (leave) and one admitted in another group (away), a snapshot, a sweep,
   * the summary and the line emptied.
   */
  const scenario = (outcomes: Map<string, WakeOutcome>): Step[] => {
    const slot = { limit: 2, ttlMs: 10 * MINUTE };
    const entry = (holder: string) => ({ ticket: `t-${holder}`, safetyDelayMs: 10 * MINUTE });
    const seqs = new Map<string, number>();
    const settled = async (slots: Slots, work: Promise<unknown>) => {
      const value = await work;
      await slots.wakesSettled();
      return value;
    };
    const steps: Step[] = [
      { name: 'claim X, no line', run: (s) => s.claim('g', 'X', slot) },
      { name: 'claim Y, no line', run: (s) => s.claim('g', 'Y', slot) },
    ];
    for (const holder of ['A', 'B', 'C', 'D', 'E', 'F']) {
      steps.push(
        {
          name: `claim ${holder}: refused, enters`,
          run: async (s) => {
            const refused = await s.claim('g', holder, slot, entry(holder));
            seqs.set(holder, refused.seq as number);
            return refused.outcome;
          },
        },
        {
          name: `park ${holder}`,
          run: (s) =>
            s.park('g', holder, { seq: seqs.get(holder) as number, limit: 2, safetyDelayMs: 10 * MINUTE }),
        },
      );
    }
    steps.push(
      { name: 'claim N without a ticket: refused', run: (s) => s.claim('g', 'N', slot) },
      { name: 'release X: A woken, in transit', run: (s) => settled(s, s.release('g', 'X')) },
      { name: 'claim A: admitted from the line', run: (s) => s.claim('g', 'A', slot, entry('A')) },
      { name: 'claim B again: keeps its place', run: (s) => s.claim('g', 'B', slot, entry('B')) },
      {
        name: 'claim B2 with the ticket of B: the entry moves',
        run: (s) => s.claim('g', 'B2', slot, entry('B')),
      },
      { name: 'unpark C', run: (s) => s.unpark('g', 'C', seqs.get('C')) },
      {
        name: 'release Y: B2 gone, D woken, look-ahead',
        run: async (s) => {
          outcomes.set('t-B', WAKE_OUTCOME.gone);
          return await settled(s, s.release('g', 'Y'));
        },
      },
      { name: 'claim D: admitted', run: (s) => s.claim('g', 'D', slot, entry('D')) },
      {
        name: 'release A: E unwakeable here, unstamped',
        run: async (s) => {
          outcomes.set('t-E', WAKE_OUTCOME.unwoken);
          return await settled(s, s.release('g', 'A'));
        },
      },
      {
        name: 'E enters the line of h: leaves g, F woken',
        run: (s) => settled(s, s.claim('h', 'E', { limit: 0, ttlMs: MINUTE }, entry('E'))),
      },
      { name: 'claim G: refused, enters', run: (s) => s.claim('g', 'G', slot, entry('G')) },
      {
        name: 'G admitted in k: away in g',
        run: (s) => settled(s, s.claim('k', 'G', { limit: 5, ttlMs: MINUTE }, entry('G'))),
      },
      { name: 'snapshot', run: (s) => s.line('g') },
      { name: 'sweep', run: (s) => settled(s, s.sweepLines()) },
      { name: 'summary', run: (s) => s.lineSummary() },
      { name: 'unpark F', run: (s) => settled(s, s.unpark('g', 'F')) },
      { name: 'unpark G: the line empties', run: (s) => settled(s, s.unpark('g', 'G')) },
      { name: 'release D', run: (s) => settled(s, s.release('g', 'D')) },
    );
    return steps;
  };

  interface Seen {
    /** Per step: `command firstKey` of every counted command, sorted. */
    readonly steps: string[][];
    /** Per step: the results, to show both versions took the same path. */
    readonly results: string[];
    /** SHAs of the scripts this version ran (EVALSHA by this test's client). */
    readonly shas: Set<string>;
    /** Every command on the order key, whatever its position. */
    readonly orderCommands: string[];
    /** ZSCORE on the pauses: a line script reading the pause. */
    readonly pauseReads: number;
  }

  const record = async (version: '0.12' | '0.13'): Promise<Seen> => {
    // Warm-up on another prefix: every script is cached, so no step pays a NOSCRIPT round.
    const warm = make(version, `lcost-warm-${randomUUID()}`);
    for (const step of scenario(warm.outcomes)) {
      await step.run(warm.slots);
    }
    await warm.slots.wakesSettled();

    const prefix = `lcost-${randomUUID()}`;
    const { slots, outcomes } = make(version, prefix);
    const { monitor, errors, start, close } = await monitorOf();
    const steps: string[][] = [];
    const results: string[] = [];
    const shas = new Set<string>();
    const orderCommands: string[] = [];
    let pauseReads = 0;
    let bucket: string[] = [];
    let marker = '';
    let reached: () => void = () => undefined;
    monitor.on('monitor', (_time: string, raw: unknown[]) => {
      const args = raw.map(String);
      const command = (args[0] ?? '').toLowerCase();
      if (command === 'echo' && args[1] === marker) {
        reached();
        return;
      }
      if (!args.some((arg) => arg.includes(prefix))) {
        return;
      }
      const keyed = args.slice(1).map((arg) => arg.split(prefix).join('P'));
      if (command === 'evalsha' || command === 'eval') {
        // The script's declared keys name the order key; what the script does with it follows below.
        shas.add(args[1] as string);
        if (args[1] !== pausesSha) {
          bucket.push(command);
        }
        return;
      }
      if (keyed.some((arg) => arg.startsWith('P~lp:'))) {
        orderCommands.push(`${command} ${keyed.join(' ')}`);
      }
      const key = keyed[0] ?? '';
      if (command === 'zscore' && key === 'P~pu') {
        pauseReads += 1;
      }
      // The expiry branch of `settle` (`PTTL < ttl`: the PEXPIREs and the ZADD of the line index) runs or
      // not by how many milliseconds passed between two calls, in both versions alike.
      if (
        command === 'pexpire' ||
        (command === 'zadd' && key === 'P~lidx') ||
        key === 'P~pu' ||
        key === 'P~ps'
      ) {
        return;
      }
      bucket.push(`${command} ${key}`);
    });
    try {
      start();
      for (const [index, step] of scenario(outcomes).entries()) {
        const result = await step.run(slots);
        results.push(`${step.name}: ${JSON.stringify(summary(result))}`);
        marker = `lcost-step-${index}-${prefix}`;
        const seen = new Promise<void>((resolve) => {
          reached = resolve;
        });
        await redis.echo(marker);
        await seen;
        steps.push(bucket.sort());
        bucket = [];
      }
    } finally {
      close();
      await slots.wakesSettled();
    }
    expect(errors).toEqual([]);
    return { steps, results, shas, orderCommands, pauseReads };
  };

  /** What both versions return alike: outcomes, positions, counts (sequences and ages differ by time). */
  const summary = (result: unknown): unknown => {
    if (result === undefined || result === null || typeof result !== 'object') {
      return result;
    }
    const value = result as Record<string, unknown>;
    if ('outcome' in value) {
      return { outcome: value.outcome, position: value.position };
    }
    if ('position' in value) {
      return { position: value.position, woke: value.woke };
    }
    if ('length' in value) {
      return { length: value.length, inTransit: value.inTransit, entitled: value.entitled };
    }
    if ('woke' in value) {
      return { woke: value.woke, expired: value.expired };
    }
    return 'parked' in value ? { parked: value.parked } : null;
  };

  it('every line script issues the commands of 0.12.0, step by step; no order key, no pause read', async () => {
    const old = await record('0.12');
    const now = await record('0.13');
    // Fixture control: both versions took the same path, and the scenario ran every line script of this
    // version that 0.12 has (resume, pause and the sweep lease are not 0.12's).
    expect(now.results).toEqual(old.results);
    const lineScripts = Object.entries(LINE_SCRIPTS)
      .filter(([name]) => !['resume', 'sweepLease'].includes(name))
      .map(([name, script]) => [name, now.shas.has(LuaScript.sha(script))]);
    expect(lineScripts).toEqual(lineScripts.map(([name]) => [name, true]));
    expect(old.steps.flat().length).toBeGreaterThan(500);

    const differing = old.steps.flatMap((commands, index) => {
      const mine = now.steps[index] ?? [];
      return JSON.stringify(commands) === JSON.stringify(mine)
        ? []
        : [{ step: old.results[index], old: commands, now: mine }];
    });
    expect(differing).toEqual([]);
    // The order key is never created or read: it is named only by the EXISTS every script issues anyway
    // (and by the DEL of an emptied line), and no key of it is left.
    expect(now.orderCommands.filter((command) => !/^(exists|del) /.test(command))).toEqual([]);
    expect(now.orderCommands.length).toBeGreaterThan(20);
    expect(now.pauseReads).toBe(0);
  }, 120_000);

  it('with a group of the prefix paused, a line script reads the pause at most once', async () => {
    const prefix = `lcost-p-${randomUUID()}`;
    const slots = new GroupConcurrency(redis, {
      prefix,
      line: { wake: async () => WAKE_OUTCOME.woken, promoteRetryMs: MINUTE, claimWindowMs: MINUTE },
    });
    const slot = { limit: 1, ttlMs: MINUTE };
    await slots.pause('other');
    await slots.claim('g', 'X', slot);
    // Load the scripts, so each step below is one EVALSHA.
    await slots.claim('w', 'X', slot);
    await slots.claim('w', 'A', slot, { ticket: 't-wA', safetyDelayMs: MINUTE });
    await slots.release('w', 'X');
    await slots.wakesSettled();
    const { monitor, errors, start, close } = await monitorOf();
    const reads: number[] = [];
    let count = 0;
    let marker = '';
    let reached: () => void = () => undefined;
    monitor.on('monitor', (_time: string, raw: unknown[]) => {
      const args = raw.map(String);
      if ((args[0] ?? '').toLowerCase() === 'echo' && args[1] === marker) {
        reached();
      } else if ((args[0] ?? '').toLowerCase() === 'zscore' && args[1] === `${prefix}~pu`) {
        count += 1;
      }
    });
    const step = async (index: number, work: () => Promise<unknown>) => {
      count = 0;
      await work();
      marker = `lcost-p-${index}-${prefix}`;
      const seen = new Promise<void>((resolve) => {
        reached = resolve;
      });
      await redis.echo(marker);
      await seen;
      reads.push(count);
    };
    try {
      start();
      await step(0, () => slots.claim('g', 'A', slot, { ticket: 't-A', safetyDelayMs: MINUTE }));
      await step(1, () => slots.claim('g', 'B', slot, { ticket: 't-B', safetyDelayMs: MINUTE }));
      // The release hands off (the pause is read once, for the first wake of A); A's transit reads none.
      await step(2, async () => {
        await slots.release('g', 'X');
        await slots.wakesSettled();
      });
      await step(3, () => slots.line('g'));
      // A admitted under a raised limit: the claim reads the pause, and its hand-off wakes B for the slot left
      // free without reading it again.
      await step(4, async () => {
        const taken = await slots.claim(
          'g',
          'A',
          { limit: 3, ttlMs: MINUTE },
          { ticket: 't-A', safetyDelayMs: MINUTE },
        );
        expect(taken.outcome).toBe('acquired');
        await slots.wakesSettled();
      });
    } finally {
      close();
      await slots.wakesSettled();
    }
    expect(errors).toEqual([]);
    // The claims decide by the pause (refused: limit or paused?), the hand-off before a first wake, the
    // snapshot reports it: one read each, never two.
    expect(reads).toEqual([1, 1, 1, 1, 1]);
    // Fixture control: the last claim's hand-off did wake an entry for the first time (B).
    expect((await slots.line('g')).inTransit).toBe(1);
    expect(await redis.exists(`${prefix}~lp:g`)).toBe(0);
  }, 60_000);
});

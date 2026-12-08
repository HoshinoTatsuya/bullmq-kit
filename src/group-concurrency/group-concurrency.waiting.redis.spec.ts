import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { GroupConcurrency } from './group-concurrency';
import { GROUP_CONCURRENCY_SCRIPTS } from './scripts.constant';

/**
 * Waiting for a slot instead of polling — on REAL Redis: the waiter queue,
 * waking the FIRST one by a publish on `release`, the safety re-check.
 * The re-check in wake-up tests is a minute: if a waiter got the slot
 * within seconds, a publish woke it, not the timer (without measuring clocks).
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const MINUTE = 60_000;

describeRedis('GroupConcurrency.acquireWaiting [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let subscriber: Redis;
  let prefix: string;
  let attempts: number;
  let slots: GroupConcurrency;
  const slot = { limit: 1, ttlMs: MINUTE };

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
    subscriber = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await subscriber.quit();
    await redis.quit();
  });
  beforeEach(() => {
    prefix = `gc-${randomUUID()}`;
    attempts = 0;
    // Count of queued acquire attempts: each one is an EVAL of the acquireQueued script.
    const counted = {
      eval: (script: string, numKeys: number, ...args: (string | number)[]) => {
        if (script === GROUP_CONCURRENCY_SCRIPTS.acquireQueued) {
          attempts += 1;
        }
        return redis.eval(script, numKeys, ...args);
      },
    };
    slots = new GroupConcurrency(counted, { prefix, subscriber });
  });

  const queued = () => redis.zcard(`${prefix}~q:g`);
  const untilQueued = async (count: number) => {
    for (let i = 0; i < 200 && (await queued()) < count; i += 1) {
      await sleep(5);
    }
    expect(await queued()).toBe(count);
  };

  it('waiters get the slot in order of arrival, and each wakes up once — from release, not from the timer', async () => {
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    const order: string[] = [];
    const waiting: Array<Promise<void>> = [];
    for (const holder of ['W1', 'W2', 'W3']) {
      waiting.push(
        slots
          .acquireWaiting('g', holder, slot, { timeoutMs: MINUTE, pollMs: MINUTE })
          .then(async (result) => {
            order.push(`${holder}:${result.outcome}`);
            await sleep(20);
            await slots.release('g', holder);
          }),
      );
      await untilQueued(waiting.length);
    }

    await slots.release('g', 'X');
    await Promise.all(waiting);

    expect(order).toEqual(['W1:acquired', 'W2:acquired', 'W3:acquired']);
    // Registration and one attempt after the wake-up — per waiter, not a single extra one.
    expect(attempts).toBe(6);
    expect(await redis.exists(`${prefix}~q:g`, `${prefix}~qd:g`)).toBe(0);
  }, 20_000);

  /**
   * Several slots free up at once: each release wakes the FIRST waiter, and it
   * has not yet taken a slot — without the chain (the one that took a slot wakes the next ones by the number of
   * remaining free slots) the others would wait for the safety re-check.
   */
  it('several slots freed up at once — as many waiters wake up as there are free slots, without the re-check', async () => {
    const wide = { limit: 3, ttlMs: MINUTE };
    for (const holder of ['X1', 'X2', 'X3']) {
      expect(await slots.acquire('g', holder, wide)).toBe('acquired');
    }
    const waiting: Array<Promise<string>> = [];
    for (const holder of ['W1', 'W2', 'W3']) {
      waiting.push(
        slots
          .acquireWaiting('g', holder, wide, { timeoutMs: MINUTE, pollMs: MINUTE })
          .then((result) => `${holder}:${result.outcome}`),
      );
      await untilQueued(waiting.length);
    }

    await Promise.all(['X1', 'X2', 'X3'].map((holder) => slots.release('g', holder)));

    expect((await Promise.all(waiting)).sort()).toEqual(['W1:acquired', 'W2:acquired', 'W3:acquired']);
    expect(attempts).toBe(6);
    // The test deadline is 10 s with a re-check once a minute: if it made it, publishes woke everyone.
  }, 10_000);

  it('the slot is free, but a waiter is ahead — a later arrival does not grab the slot', async () => {
    // Slot X is removed bypassing release — no publish, and W1 (re-check once a minute) does not learn about it.
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    const controller = new AbortController();
    const first = slots.acquireWaiting('g', 'W1', slot, {
      timeoutMs: MINUTE,
      pollMs: MINUTE,
      signal: controller.signal,
    });
    await untilQueued(1);
    await redis.zrem(`${prefix}:g`, 'X');
    // Fixture control: the slot really is free.
    expect(await slots.count('g')).toBe(0);

    const late = await slots.acquireWaiting('g', 'N', slot, { timeoutMs: 200, pollMs: 50 });

    expect(late.outcome).toBe('limit');
    controller.abort();
    await expect(first).resolves.toMatchObject({ outcome: 'limit' });
    expect(await queued()).toBe(0);
  }, 20_000);

  it('not obtained within timeoutMs — limit with a hint, left the queue', async () => {
    await slots.acquire('g', 'X', slot);
    const result = await slots.acquireWaiting('g', 'W', slot, { timeoutMs: 200, pollMs: 50 });
    expect(result.outcome).toBe('limit');
    expect(result.retryAfterMs).toBeGreaterThan(MINUTE - 5_000);
    expect(await queued()).toBe(0);
  });

  it('cancellation by signal — limit right away, left the queue', async () => {
    await slots.acquire('g', 'X', slot);
    const controller = new AbortController();
    const waiting = slots.acquireWaiting('g', 'W', slot, {
      timeoutMs: MINUTE,
      pollMs: MINUTE,
      signal: controller.signal,
    });
    await untilQueued(1);
    controller.abort();
    await expect(waiting).resolves.toMatchObject({ outcome: 'limit' });
    expect(await queued()).toBe(0);
  });

  it('a dead waiter (registration expired) does not hold the queue', async () => {
    await redis.zadd(`${prefix}~q:g`, 1, 'ghost');
    await redis.zadd(`${prefix}~qd:g`, 1, 'ghost');
    const result = await slots.acquireWaiting('g', 'W', slot, { timeoutMs: 0 });
    expect(result.outcome).toBe('acquired');
    expect(attempts).toBe(1);
  });

  it('the slot freed up by TTL (no publish) — the waiter takes it through the re-check', async () => {
    await slots.acquire('g', 'X', { limit: 1, ttlMs: 300 });
    const result = await slots.acquireWaiting('g', 'W', slot, { timeoutMs: 10_000, pollMs: 100 });
    expect(result.outcome).toBe('acquired');
  });

  it('withSlot with waiting: the work starts when the holder releases the slot', async () => {
    await slots.acquire('g', 'X', slot);
    void sleep(100).then(() => slots.release('g', 'X'));
    const result = await slots.withSlot('g', 'W', slot, async () => 'done', {
      timeoutMs: MINUTE,
      pollMs: MINUTE,
    });
    expect(result).toEqual({ outcome: 'acquired', value: 'done' });
    expect(await slots.count('g')).toBe(0);
  }, 20_000);

  /**
   * The head of the queue died without removing itself (registration expired): release woke
   * it, and the live next one waited for the safety re-check. The re-check here is
   * a minute, the wait is 3 s: if it made it, a publish woke it.
   */
  it('release wakes the first LIVE waiter: a dead head of the queue is removed', async () => {
    expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
    const controller = new AbortController();
    const waiting = slots.acquireWaiting('g', 'W1', slot, {
      timeoutMs: MINUTE,
      pollMs: MINUTE,
      signal: controller.signal,
    });
    await untilQueued(1);
    // The dead one came before W1 (smaller arrival score), its registration expired.
    await redis.zadd(`${prefix}~q:g`, 1, 'ghost');
    await redis.zadd(`${prefix}~qd:g`, 1, 'ghost');
    expect(await redis.zrange(`${prefix}~q:g`, '0', '0')).toEqual(['ghost']);

    await slots.release('g', 'X');

    // The re-check is a minute: within 3 s the slot could only come through a publish.
    let timer: NodeJS.Timeout | undefined;
    const outcome = await Promise.race([
      waiting.then((result) => result.outcome),
      new Promise<string>((resolve) => {
        timer = setTimeout(() => resolve('still waiting'), 3_000);
      }),
    ]);
    clearTimeout(timer);
    controller.abort();
    await waiting;
    expect(outcome).toBe('acquired');
    expect(await redis.zscore(`${prefix}~q:g`, 'ghost')).toBeNull();
    await slots.release('g', 'W1');
  }, 10_000);

  /**
   * A subscription failure (a broken subscriber connection) stayed in the subscription cache
   * forever: every subsequent wait in this group got the same failure
   * without a new attempt to subscribe.
   */
  it('a subscription failure is not cached: the next wait subscribes anew', async () => {
    let failures = 1;
    const flaky = {
      subscribe: (...channels: string[]) =>
        failures-- > 0
          ? Promise.reject(new Error('subscriber disconnected'))
          : subscriber.subscribe(...channels),
      unsubscribe: (...channels: string[]) => subscriber.unsubscribe(...channels),
      on: (event: 'message', listener: (channel: string, message: string) => void) =>
        subscriber.on(event, listener),
    };
    const waiter = new GroupConcurrency(redis, { prefix, subscriber: flaky });
    await expect(waiter.acquireWaiting('g', 'W1', slot, { timeoutMs: 0 })).rejects.toThrow(
      'subscriber disconnected',
    );
    await expect(waiter.acquireWaiting('g', 'W2', slot, { timeoutMs: 0 })).resolves.toMatchObject({
      outcome: 'acquired',
    });
    await waiter.release('g', 'W2');
  });

  it('an already aborted signal — limit without acquiring: no slot is taken, Redis is not touched', async () => {
    const controller = new AbortController();
    controller.abort();
    const result = await slots.acquireWaiting('g', 'W', slot, {
      timeoutMs: MINUTE,
      signal: controller.signal,
    });
    expect(result).toEqual({ outcome: 'limit', retryAfterMs: null });
    expect(attempts).toBe(0);
    expect(await slots.count('g')).toBe(0);
    let ran = false;
    const viaSlot = await slots.withSlot(
      'g',
      'W',
      slot,
      async () => {
        ran = true;
      },
      { timeoutMs: MINUTE, signal: controller.signal },
    );
    expect(viaSlot.outcome).toBe('limit');
    expect(ran).toBe(false);
  });

  it.each(['acquireWaiting', 'withSlot'] as const)(
    '%s: a cancellation that arrives while the winning attempt is in flight gives the slot back and runs nothing',
    async (api) => {
      const controller = new AbortController();
      let queuedCalls = 0;
      // The signal aborts exactly while the SECOND queued attempt (the one that wins the freed slot) runs.
      const aborting = {
        eval: async (script: string, numKeys: number, ...args: (string | number)[]) => {
          const reply = redis.eval(script, numKeys, ...args);
          if (script === GROUP_CONCURRENCY_SCRIPTS.acquireQueued) {
            queuedCalls += 1;
            if (queuedCalls === 2) {
              controller.abort();
            }
          }
          return await reply;
        },
      };
      const waiting = new GroupConcurrency(aborting, { prefix, subscriber });
      const direct = new GroupConcurrency(redis, { prefix });
      await direct.acquire('g', 'X', slot);
      let workRan = false;
      const pending =
        api === 'acquireWaiting'
          ? waiting.acquireWaiting('g', 'W', slot, { timeoutMs: MINUTE, signal: controller.signal })
          : waiting.withSlot(
              'g',
              'W',
              slot,
              async () => {
                workRan = true;
                return 'ran';
              },
              { timeoutMs: MINUTE, signal: controller.signal },
            );
      await untilQueued(1);
      await direct.release('g', 'X');
      const result = await pending;
      // Fixture control: the abort came during the second attempt, and that attempt won the slot.
      expect(queuedCalls).toBe(2);
      expect(controller.signal.aborted).toBe(true);
      expect(result.outcome).toBe('limit');
      expect(workRan).toBe(false);
      expect(await direct.holders('g')).toEqual([]);
    },
  );

  it(
    'the head waiter leaving right at a release passes the wake-up on: the next one is woken by a publish, not its poll',
    async () => {
      expect(await slots.acquire('g', 'X', slot)).toBe('acquired');
      const controller = new AbortController();
      // A re-check of a minute: a waiter that gets the slot within seconds was woken by a publish.
      const first = slots.acquireWaiting('g', 'W1', slot, {
        timeoutMs: MINUTE,
        pollMs: MINUTE,
        signal: controller.signal,
      });
      await untilQueued(1);
      const second = slots.acquireWaiting('g', 'W2', slot, { timeoutMs: MINUTE, pollMs: MINUTE });
      await untilQueued(2);
      // The release publishes to W1, which leaves (cancelled) before it can take the slot.
      controller.abort();
      await slots.release('g', 'X');
      expect((await first).outcome).toBe('limit');
      let timer: NodeJS.Timeout | undefined;
      const outcome = await Promise.race([
        second.then((result) => result.outcome),
        new Promise<string>((resolve) => {
          timer = setTimeout(() => resolve('still waiting for its poll'), 3_000);
        }),
      ]);
      clearTimeout(timer);
      if (outcome !== 'acquired') {
        // Do not leave the waiter running into the next test.
        await second;
      }
      await slots.release('g', 'W2');
      expect(outcome).toBe('acquired');
    },
    2 * MINUTE,
  );

  /** Node silently replaces more than 2^31 − 1 ms with 1 ms: "polling once a month" would become polling once a millisecond. */
  it('pollMs above the Node timer limit is refused instead of polling every millisecond', async () => {
    await slots.acquire('g', 'X', slot);
    await expect(
      slots.acquireWaiting('g', 'W', slot, { timeoutMs: 200, pollMs: 2_147_483_648 }),
    ).rejects.toThrow('pollMs');
    expect(attempts).toBe(0);
  });

  it('without a subscriber — a refusal with a reason, not silent polling', async () => {
    const plain = new GroupConcurrency(redis, { prefix });
    await expect(plain.acquireWaiting('g', 'W', slot, { timeoutMs: 100 })).rejects.toThrow('subscriber');
  });
});

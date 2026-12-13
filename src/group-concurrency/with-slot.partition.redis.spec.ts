import { randomUUID } from 'node:crypto';

import Redis from 'ioredis';

import { FreezingTcpProxy } from '../testing/freezing-tcp-proxy';
import { GroupConcurrency } from './group-concurrency';
import { GROUP_CONCURRENCY_SCRIPTS } from './scripts.constant';
import { SlotLostError } from './slot-lost.error';

/**
 * `withSlot` with an unavailable Redis — on REAL Redis through a freezing
 * TCP proxy: the socket is open, bytes do not flow. A request into a frozen network
 * fails neither with `maxRetriesPerRequest: null` (BullMQ requires it) nor with the
 * ioredis defaults — the extension promise simply never settles. Previously
 * slot loss was checked only in the extension REFUSAL branch, and holder A
 * kept working when B had already taken the slot: two holders with a cap of 1.
 *
 * The assertions are about the ORDER of events ("A noticed the loss" before "B took the
 * slot"), not about durations: B takes the slot exactly when A's TTL
 * expired in Redis, so the order is "the loss was noticed before the TTL expired".
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * The promise outcome, but no later than `ms`: a hung withSlot is a red test, not a hung run.
 * The deadline timer is cleared as soon as there is an outcome: otherwise it held the process until `ms` after
 * the test, and the jest worker was killed forcibly at the end of the run.
 */
const within = async <T>(promise: Promise<T>, ms: number): Promise<T | string> => {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<string>((resolve) => {
        timer = setTimeout(() => resolve(`did not settle within ${ms} ms`), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
};

describeRedis('withSlot with a frozen network [needs REDIS_TEST_URL]', () => {
  let direct: Redis;
  let proxy: FreezingTcpProxy;
  let prefix: string;
  const slot = { limit: 1, ttlMs: 3_000 };

  beforeAll(() => {
    direct = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await direct.quit();
  });
  beforeEach(async () => {
    const { hostname, port } = new URL(url as string);
    proxy = await FreezingTcpProxy.start(hostname, Number(port));
    prefix = `gc-${randomUUID()}`;
  });
  afterEach(async () => {
    proxy.thaw();
    await proxy.close();
  });

  /** A client through the proxy counting extensions sent after `mark()`. */
  // Our own options type, not RedisOptions: under exactOptionalPropertyTypes
  // ioredis 6 RedisOptions is not accepted by its own constructor (`replyMapping`).
  const throughProxy = (options: { readonly maxRetriesPerRequest?: null }) => {
    const client = new Redis(proxy.port, '127.0.0.1', options);
    const counter = { marked: false, heartbeats: 0 };
    const counted = new Proxy(client, {
      get(target, property, receiver) {
        // The fixture recognises scripts by their text, so the client has no evalsha: scripts go as EVAL.
        if (property === 'evalsha') {
          return undefined;
        }
        if (property === 'eval') {
          return (script: string, ...args: (string | number)[]) => {
            if (counter.marked && script === GROUP_CONCURRENCY_SCRIPTS.heartbeat) {
              counter.heartbeats += 1;
            }
            return target.eval(script, args.length > 0 ? (args[0] as number) : 0, ...args.slice(1));
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    return { client, counted, counter };
  };

  /** Work that only the signal finishes: the loss event goes to the shared log. */
  const untilAborted = (events: string[], who: string) => (signal: AbortSignal) =>
    new Promise<string>((resolve) => {
      signal.addEventListener('abort', () => {
        events.push(
          signal.reason instanceof SlotLostError
            ? `${who} lost the slot`
            : `${who} aborted by the wrong reason`,
        );
        resolve('aborted');
      });
    });

  const takeWhenFree = async (slots: GroupConcurrency, holder: string, events: string[]) => {
    for (let i = 0; i < 200; i += 1) {
      if ((await slots.acquire('g', holder, slot)) !== 'limit') {
        events.push(`${holder} took the slot`);
        return;
      }
      await sleep(25);
    }
  };

  it.each([
    ['maxRetriesPerRequest: null (as BullMQ requires)', { maxRetriesPerRequest: null }],
    ['ioredis defaults', {}],
  ] as const)(
    '%s: the loss is noticed before another holder takes the slot; extensions do not accumulate',
    async (_name, options) => {
      const { client, counted, counter } = throughProxy(options);
      try {
        const a = new GroupConcurrency(counted, { prefix });
        const b = new GroupConcurrency(direct, { prefix });
        const events: string[] = [];
        // The freeze comes once A's work runs, that is once the take's reply passed the proxy: Redis
        // counting A as a holder is not enough, the reply may still be in the proxy, and a freeze then hangs
        // the take itself.
        let begin: () => void = () => undefined;
        const begun = new Promise<void>((resolve) => {
          begin = resolve;
        });
        const finished = a.withSlot('g', 'A', slot, (signal) => {
          begin();
          return untilAborted(events, 'A')(signal);
        });
        // The rejection (0.9.0) arrives before the check below subscribes to it: marked as handled right away.
        finished.catch(() => undefined);
        expect(await within(begun, slot.ttlMs)).toBeUndefined();
        // Fixture control: A really holds the slot before the freeze.
        expect(await b.count('g')).toBe(1);
        proxy.freeze();
        counter.marked = true;

        await takeWhenFree(b, 'B', events);

        expect(events).toEqual(['A lost the slot', 'B took the slot']);
        // An extension is not sent while the previous one is pending: the command queue does not grow.
        expect(counter.heartbeats).toBeLessThanOrEqual(1);
        // Releasing the slot into a frozen network does not hold withSlot forever: it is bounded by how long
        // the slot can still exist (the loss margin, ttlMs / 10), and B took it after it expired.
        // 0.9.0: the work returned after the loss — the call rejects, the value is in `value`.
        await expect(within(finished, slot.ttlMs / 2)).rejects.toMatchObject({
          name: 'SlotLostDuringWorkError',
          value: 'aborted',
        });
      } finally {
        client.disconnect();
      }
    },
    30_000,
  );

  it.each(['withSlot', 'withAcquiredSlot'] as const)(
    '%s: after the loss the release into a frozen network waits at most the loss margin, not another ttlMs',
    async (api) => {
      const client = new Redis(proxy.port, '127.0.0.1', { maxRetriesPerRequest: null });
      try {
        const a = new GroupConcurrency(client, { prefix });
        // The order of events, not durations: a marker timer at half a TTL after the loss. The slot can
        // outlive the loss by at most the loss margin (ttlMs / 10 = 300 ms), so the call must reject before
        // the marker; 0.12.0 waited another whole ttlMs (3 000 ms) for the release.
        const events: string[] = [];
        let marker: NodeJS.Timeout | undefined;
        // The freeze comes once the work runs, that is once the take's reply reached the client: a freeze
        // with the take still in flight would hang the take itself (on a loaded CI runner 200 ms did not
        // suffice), and the lease this test is about would never start.
        let begin: () => void = () => undefined;
        const begun = new Promise<void>((resolve) => {
          begin = resolve;
        });
        const work = (signal: AbortSignal) =>
          new Promise<string>((resolve) => {
            begin();
            signal.addEventListener('abort', () => {
              events.push('lost');
              marker = setTimeout(() => events.push('half a ttl after the loss'), slot.ttlMs / 2);
              resolve('aborted');
            });
          });
        if (api === 'withAcquiredSlot') {
          expect(await a.acquire('g', 'A', slot)).toBe('acquired');
        }
        const finished: Promise<unknown> =
          api === 'withSlot'
            ? a.withSlot('g', 'A', slot, work)
            : a.withAcquiredSlot('g', 'A', 'acquired', slot.ttlMs, work);
        finished.catch(() => undefined);
        // Fixture control: the work started before the freeze.
        expect(await within(begun, slot.ttlMs)).toBeUndefined();
        proxy.freeze();
        const error = await within(finished, 3 * slot.ttlMs).then(
          (value) => value,
          (rejection: unknown) => rejection as Error,
        );
        events.push('rejected');
        clearTimeout(marker);
        expect(error).toMatchObject({ name: 'SlotLostDuringWorkError', value: 'aborted' });
        expect(events).toEqual(['lost', 'rejected']);
      } finally {
        client.disconnect();
      }
    },
    30_000,
  );

  it('the extension fails (a Redis error) — the slot is lost before another holder takes it', async () => {
    let failing = false;
    const flaky = new Proxy(direct, {
      get(target, property, receiver) {
        // The fixture recognises scripts by their text, so the client has no evalsha: scripts go as EVAL.
        if (property === 'evalsha') {
          return undefined;
        }
        if (property === 'eval') {
          return (script: string, ...args: (string | number)[]) =>
            failing && script === GROUP_CONCURRENCY_SCRIPTS.heartbeat
              ? Promise.reject(new Error('READONLY You can not write against a read only replica'))
              : target.eval(script, args[0] as number, ...args.slice(1));
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const a = new GroupConcurrency(flaky, { prefix });
    const b = new GroupConcurrency(direct, { prefix });
    const events: string[] = [];
    const finished = a.withSlot('g', 'A', slot, untilAborted(events, 'A'));
    // The rejection (0.9.0) arrives before the check below subscribes to it: marked as handled right away.
    finished.catch(() => undefined);
    for (let i = 0; i < 100 && (await b.count('g')) === 0; i += 1) {
      await sleep(10);
    }
    failing = true;

    await takeWhenFree(b, 'B', events);

    expect(events).toEqual(['A lost the slot', 'B took the slot']);
    await expect(within(finished, 2 * slot.ttlMs)).rejects.toMatchObject({
      name: 'SlotLostDuringWorkError',
      value: 'aborted',
    });
  }, 30_000);

  it('a single extension failure does not lose the slot: the next confirmation extends the countdown', async () => {
    let failures = 1;
    const flaky = new Proxy(direct, {
      get(target, property, receiver) {
        // The fixture recognises scripts by their text, so the client has no evalsha: scripts go as EVAL.
        if (property === 'evalsha') {
          return undefined;
        }
        if (property === 'eval') {
          return (script: string, ...args: (string | number)[]) => {
            if (failures > 0 && script === GROUP_CONCURRENCY_SCRIPTS.heartbeat) {
              failures -= 1;
              return Promise.reject(new Error('connection reset'));
            }
            return target.eval(script, args[0] as number, ...args.slice(1));
          };
        }
        const value = Reflect.get(target, property, receiver);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const a = new GroupConcurrency(flaky, { prefix });
    const short = { limit: 1, ttlMs: 600 };
    const result = await a.withSlot('g', 'A', short, async (signal) => {
      // Four slot TTLs: without extending the countdown the slot would be considered lost.
      for (let i = 0; i < 12 && !signal.aborted; i += 1) {
        await sleep(200);
      }
      return signal.aborted ? 'aborted' : 'finished';
    });
    // Fixture control: the failure really happened.
    expect(failures).toBe(0);
    expect(result).toEqual({ outcome: 'acquired', value: 'finished' });
  }, 30_000);
});

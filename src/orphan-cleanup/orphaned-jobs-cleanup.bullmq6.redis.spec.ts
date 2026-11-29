import { randomUUID } from 'node:crypto';

import * as bullmq from 'bullmq';
import Redis from 'ioredis';
import { awaitQueueMeta } from '../testing/await-queue-meta';
import { OrphanedJobsCleanup } from './orphaned-jobs-cleanup';

/**
 * Look-alikes that BullMQ 6 brings — on the REAL BullMQ of this run
 * (`BULLMQ_UNDER_TEST`) and Redis. The cleanup deletes keys, so each new
 * family of keys is checked not "by the documentation" but by live keys
 * being in place after the runs while a real orphan next to them is deleted (otherwise a green
 * test would mean "the cleanup did not work at all").
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const JOB_SHAPE = { name: 'lost', data: '{}', opts: '{}', delay: '0', priority: '0' };

/** Relay — since BullMQ 6.x (not in 5 and 6.0); the type is our own: in 5 it is not in the declarations either. */
type RelayLike = {
  subscribe(pattern: string, listener: () => void): Promise<unknown>;
  publish(topic: string, data: unknown, opts?: { retain?: number }): Promise<unknown>;
  close(): Promise<void>;
};
type RelayCtor = new (options: { connection: object; prefix?: string; namespace?: string }) => RelayLike;
const Relay = (bullmq as unknown as { Relay?: RelayCtor }).Relay;
const installedMajor = Number(
  (require(`${process.env.BULLMQ_UNDER_TEST ?? 'bullmq'}/package.json`) as { version: string }).version.split(
    '.',
  )[0],
);

describeRedis('OrphanedJobsCleanup: BullMQ 6 look-alikes [needs REDIS_TEST_URL]', () => {
  let redis: Redis;
  let name: string;
  let queue: bullmq.Queue;
  let connection: { host: string; port: number; maxRetriesPerRequest: null };
  const prefix = () => `bull:${name}`;

  const orphan = async (jobId: string) => {
    await redis.hset(`${prefix()}:${jobId}`, { ...JOB_SHAPE, timestamp: String(Date.now() - 10 * 60_000) });
  };

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
    const { hostname, port } = new URL(url as string);
    connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  });
  afterAll(async () => {
    await redis.quit();
  });
  beforeEach(async () => {
    name = `q-${randomUUID()}`;
    queue = new bullmq.Queue(name, { connection });
    await queue.waitUntilReady();
    await awaitQueueMeta(redis, prefix());
  });
  afterEach(async () => {
    await queue.obliterate({ force: true });
    await queue.close();
  });

  /**
   * Relay (BullMQ 6.x) keeps keys in `<prefix>::relay:{<ns>}:…`: hashes of nodes and
   * held messages WITHOUT `timestamp`, that is, by shape a "hash without
   * timestamp", which `deleteUntimestamped` deletes on the second observation.
   * By default the empty segment keeps them outside the queue key space; a relay
   * prefix that matches the queue prefix puts them INSIDE — and that is no
   * reason to delete them either.
   */
  it('Relay keys next to the queue and inside its key space are not deleted even with deleteUntimestamped', async () => {
    if (Relay === undefined) {
      // No Relay — no keys of it; the run of this BullMQ checks the rest.
      expect([5, 6]).toContain(installedMajor);
      return;
    }
    const relays = [
      new Relay({ connection, namespace: name }),
      new Relay({ connection, prefix: prefix(), namespace: name }),
    ];
    try {
      for (const relay of relays) {
        await relay.subscribe('jobs.*', () => undefined);
        await relay.publish('jobs.done', { ok: true }, { retain: 600_000 });
      }
      const relayKeys = async () =>
        [...(await redis.keys(`bull::relay:*`)), ...(await redis.keys(`${prefix()}::relay:*`))].sort();
      const before = await relayKeys();
      // Fixture control: the keys of both relays exist, inside the queue too, and there are hashes among them.
      expect(before.filter((key) => key.startsWith(`${prefix()}::relay:`)).length).toBeGreaterThanOrEqual(4);
      expect(before.filter((key) => key.startsWith('bull::relay:')).length).toBeGreaterThanOrEqual(4);
      const hashes: string[] = [];
      for (const key of before) {
        if ((await redis.type(key)) === 'hash') {
          hashes.push(key);
        }
      }
      expect(hashes.filter((key) => key.startsWith(`${prefix()}::relay:`)).length).toBeGreaterThanOrEqual(2);
      await orphan('lost');

      const cleanup = new OrphanedJobsCleanup(redis, {
        queuePrefixes: [prefix()],
        graceMs: 0,
        deleteUntimestamped: true,
      });
      const first = await cleanup.run();
      const second = await cleanup.run();

      expect(await relayKeys()).toEqual(before);
      expect(first.deleted + second.deleted).toBe(1);
      await expect(redis.exists(`${prefix()}:lost`)).resolves.toBe(0);
    } finally {
      for (const relay of relays) {
        await relay.close();
      }
      const leftovers = await redis.keys(`${prefix()}::relay:*`);
      if (leftovers.length > 0) {
        await redis.del(...leftovers);
      }
    }
  }, 30_000);

  /**
   * Pause: BullMQ 5 moved `wait` to the `paused` list, BullMQ 6 leaves
   * jobs in `wait` and reads `paused` only as a legacy of queues
   * paused by the fifth version (`resume` moves it back to `wait`).
   * Jobs in both places are alive — both before resuming and after.
   */
  it('pause: jobs of a paused queue and the legacy paused list are alive before and after resume', async () => {
    await queue.add('n', {}, { jobId: 'before-pause' });
    await queue.pause();
    await queue.add('n', {}, { jobId: 'after-pause' });
    // BullMQ 5 legacy: a job hash and its id in the paused list.
    await redis.hset(`${prefix()}:legacy`, { ...JOB_SHAPE, timestamp: String(Date.now() - 600_000) });
    await redis.rpush(`${prefix()}:paused`, 'legacy');
    await orphan('lost');
    const where = async (id: string) =>
      (await redis.lpos(`${prefix()}:wait`, id)) !== null
        ? 'wait'
        : (await redis.lpos(`${prefix()}:paused`, id)) !== null
          ? 'paused'
          : 'nowhere';
    // Fixture control: the pause layout is the one of this run's major.
    const paused = installedMajor >= 6 ? 'wait' : 'paused';
    expect([await where('before-pause'), await where('after-pause')]).toEqual([paused, paused]);

    const whilePaused = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();
    await queue.resume();
    await orphan('lost-after-resume');
    const afterResume = await new OrphanedJobsCleanup(redis, { queuePrefixes: [prefix()], graceMs: 0 }).run();

    expect([whilePaused.deleted, afterResume.deleted]).toEqual([1, 1]);
    for (const id of ['before-pause', 'after-pause', 'legacy']) {
      await expect(redis.type(`${prefix()}:${id}`)).resolves.toBe('hash');
    }
    await expect(redis.exists(`${prefix()}:lost`, `${prefix()}:lost-after-resume`)).resolves.toBe(0);
    // After resume the legacy moved to wait (both versions) — and is still alive.
    await expect(where('legacy')).resolves.toBe('wait');
  });
});

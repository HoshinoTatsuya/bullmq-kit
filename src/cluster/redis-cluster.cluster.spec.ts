import { randomUUID } from 'node:crypto';

import { Queue } from 'bullmq';
import { Cluster } from 'ioredis';

import { bullmqWaker } from '../bullmq/bullmq-waker';
import { FairShare } from '../fair-share/fair-share';
import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import { WAKE_OUTCOME } from '../group-concurrency/wake-outcome.constant';
import { GroupRateLimit } from '../group-rate-limit/group-rate-limit';
import { QueueInspector } from '../inspect/queue-inspector';
import { OrphanedJobsCleanup } from '../orphan-cleanup/orphaned-jobs-cleanup';

/**
 * The promise of cluster operation is backed by a run on a REAL Redis Cluster of three
 * masters (`scripts/with-redis-cluster.sh`): the keys of one script are in one slot
 * (the prefix hash tag), the keys built inside scripts are in the same slot,
 * SCAN walks each master, a publish from a script reaches a subscriber on
 * another node. Without REDIS_CLUSTER_TEST_NODES the suite is skipped, and
 * jest-assert-no-skipped fails the run.
 */
const nodes = process.env.REDIS_CLUSTER_TEST_NODES;
const describeCluster = nodes ? describe : describe.skip;

describeCluster('Redis Cluster [needs REDIS_CLUSTER_TEST_NODES]', () => {
  let cluster: Cluster;
  const startupNodes = () =>
    (nodes as string).split(',').map((node) => {
      const [host, port] = node.split(':');
      return { host: host as string, port: Number(port) };
    });

  beforeAll(async () => {
    cluster = new Cluster(startupNodes(), { redisOptions: { maxRetriesPerRequest: null } });
    await cluster.ping();
    // A cluster client opens the connection to a node lazily — on the first command to its slot.
    // Open them all here: otherwise the file's shared client would open sockets inside tests, and they
    // (closed in afterAll) would be counted against the tests as left behind.
    await Promise.all(cluster.nodes('all').map((node) => node.ping()));
  });
  afterAll(async () => {
    await cluster.quit();
  });

  it('the fixture really is a cluster of three masters', async () => {
    expect(cluster.nodes('master')).toHaveLength(3);
    const info = String(await cluster.cluster('INFO'));
    expect(info).toContain('cluster_state:ok');
    // Control: the cluster really rejects keys of different slots in one script —
    // the tests below are not green because everything landed on one node.
    await expect(cluster.eval('return 1', 2, 'slot-a', 'slot-b')).rejects.toThrow('CROSSSLOT');
  });

  it('GroupConcurrency with a hash tag: acquireMany over three groups, withSlot, holders — without CROSSSLOT', async () => {
    const slots = new GroupConcurrency(cluster, { prefix: `{gc-${randomUUID()}}:slots` });
    const groups = ['project', 'tenant', 'ip'].map((group) => ({ group, limit: 1 }));
    expect((await slots.acquireMany('a', groups, 60_000)).outcome).toBe('acquired');
    expect((await slots.acquireMany('b', groups, 60_000)).outcome).toBe('limit');
    for (const { group } of groups) {
      expect(await slots.release(group, 'a')).toBe(true);
    }
    const result = await slots.withSlot('project', 'c', { limit: 1, ttlMs: 1_000 }, async () =>
      slots.count('project'),
    );
    expect(result).toEqual({ outcome: 'acquired', value: 1 });
  });

  it('without a hash tag on a cluster client — refused in the constructor; a tag in the client keyPrefix counts', async () => {
    expect(() => new GroupConcurrency(cluster, { prefix: 'plain:slots' })).toThrow('hash tag');
    const prefixed = new Cluster(startupNodes(), {
      keyPrefix: `{kp-${randomUUID()}}:`,
      redisOptions: { maxRetriesPerRequest: null },
    });
    try {
      const slots = new GroupConcurrency(prefixed, { prefix: 'slots' });
      const groups = ['g1', 'g2'].map((group) => ({ group, limit: 1 }));
      expect((await slots.acquireMany('a', groups, 60_000)).outcome).toBe('acquired');
      expect((await slots.acquireMany('b', groups, 60_000)).outcome).toBe('limit');
    } finally {
      await prefixed.quit();
    }
  });

  it('acquireWaiting: a publish from the release script reaches the subscriber on the cluster', async () => {
    const subscriber = cluster.duplicate();
    try {
      const slots = new GroupConcurrency(cluster, { prefix: `{gw-${randomUUID()}}:slots`, subscriber });
      const slot = { limit: 1, ttlMs: 60_000 };
      await slots.acquire('g', 'X', slot);
      const waiting = slots.acquireWaiting('g', 'W', slot, { timeoutMs: 20_000, pollMs: 60_000 });
      await new Promise((resolve) => setTimeout(resolve, 200));
      await slots.release('g', 'X');
      await expect(waiting).resolves.toMatchObject({ outcome: 'acquired' });
    } finally {
      await subscriber.quit();
    }
  }, 30_000);

  it('FairShare and GroupRateLimit on the cluster', async () => {
    const pool = new FairShare(cluster, { prefix: `{fs-${randomUUID()}}` });
    expect((await pool.acquire('p', 'A', 'h', { poolLimit: 1, ttlMs: 60_000 })).outcome).toBe('acquired');
    expect((await pool.acquire('p', 'B', 'h', { poolLimit: 1, ttlMs: 60_000 })).outcome).toBe('limit');
    expect(() => new FairShare(cluster, { prefix: 'fs' })).toThrow('hash tag');
    expect(await pool.heartbeat('p', 'A', 'h', 60_000)).toBe(true);
    const leased = await pool.withSlot('p', 'B', 'w', { poolLimit: 2, ttlMs: 60_000 }, async () => 'ran');
    expect(leased).toEqual({ outcome: 'acquired', value: 'ran' });
    const rate = new GroupRateLimit(cluster, { prefix: `rl-${randomUUID()}` });
    expect((await rate.take('t', { limit: 1, intervalMs: 60_000 })).outcome).toBe('acquired');
    expect((await rate.take('t', { limit: 1, intervalMs: 60_000 })).outcome).toBe('limit');
  });

  /**
   * Parking across shards: the group keys (one slot by the prefix tag) and the BullMQ queue keys (their
   * own tag) are asserted to live on DIFFERENT masters, otherwise the test would prove nothing. The claim,
   * park, release and sweep scripts touch only the group's slot; the wake (`promote`, `getJobState`) only
   * the queue's. No script may see both, so no CROSSSLOT, and the hand-off still follows the line.
   */
  it('parking: group keys and queue keys on different masters — claim, park, hand-off, sweep without CROSSSLOT', async () => {
    const masterOf = async (key: string): Promise<string> => {
      const slot = Number(await cluster.cluster('KEYSLOT', key));
      const ranges = (await cluster.cluster('SLOTS')) as unknown as Array<[number, number, [string, number]]>;
      const range = ranges.find(([from, to]) => slot >= from && slot <= to);
      return `${range?.[2][0]}:${range?.[2][1]}`;
    };
    const groupTag = `{gp-${randomUUID()}}`;
    let bullTag = `{bq-${randomUUID()}}`;
    for (
      let attempt = 0;
      attempt < 50 && (await masterOf(bullTag)) === (await masterOf(groupTag));
      attempt += 1
    ) {
      bullTag = `{bq-${randomUUID()}}`;
    }
    expect(await masterOf(bullTag)).not.toBe(await masterOf(groupTag));

    const queue = new Queue(`q-${randomUUID()}`, { connection: cluster as never, prefix: bullTag });
    try {
      await queue.waitUntilReady();
      const slots = new GroupConcurrency(cluster, {
        prefix: `${groupTag}:slots`,
        line: { wake: bullmqWaker([queue]), promoteRetryMs: 60_000, claimWindowMs: 300_000 },
      });
      const slot = { limit: 1, ttlMs: 60_000 };
      expect((await slots.claim('tenant', 'blocker', slot)).outcome).toBe('acquired');
      const jobs = await Promise.all(['a', 'b', 'c'].map((name) => queue.add(name, {}, { delay: 600_000 })));
      for (const job of jobs) {
        const refused = await slots.claim('tenant', `h-${job.id}`, slot, {
          ticket: `${queue.qualifiedName}\n${job.id}`,
          safetyDelayMs: 600_000,
        });
        expect(refused.outcome).toBe('limit');
        await slots.park('tenant', `h-${job.id}`, {
          seq: refused.seq as number,
          limit: 1,
          safetyDelayMs: 600_000,
        });
      }
      expect(await slots.line('tenant')).toMatchObject({ length: 3, entitled: 0 });

      // The release (group shard) wakes the head; the promote runs on the queue's shard.
      await slots.release('tenant', 'blocker');
      const states = async () => Promise.all(jobs.map((job) => queue.getJobState(job.id as string)));
      expect(await states()).toEqual(['waiting', 'delayed', 'delayed']);
      expect((await slots.claim('tenant', `h-${jobs[0]?.id}`, slot)).outcome).toBe('acquired');
      await slots.release('tenant', `h-${jobs[0]?.id}`);
      expect(await states()).toEqual(['waiting', 'waiting', 'delayed']);

      // A slot freed by expiry is handed off by a sweep: the index page and the batch are group-side scripts.
      expect((await slots.claim('tenant', `h-${jobs[1]?.id}`, { limit: 1, ttlMs: 100 })).outcome).toBe(
        'acquired',
      );
      await new Promise((resolve) => setTimeout(resolve, 300));
      expect(await slots.sweepLines()).toMatchObject({ groups: 1, woke: 1 });
      expect(await states()).toEqual(['waiting', 'waiting', 'waiting']);
      expect(await slots.lineSummary()).toMatchObject({ groups: 1, parked: 1, inTransit: 1 });
    } finally {
      await queue.obliterate({ force: true });
      await queue.close();
    }
  }, 30_000);

  it('gone entries removed in a batch, a waiter that leaves, the sweep lease: no CROSSSLOT', async () => {
    const subscriber = cluster.duplicate();
    try {
      const gone = new Set(['t1', 't2', 't3']);
      const slots = new GroupConcurrency(cluster, {
        prefix: `{gg-${randomUUID()}}:slots`,
        subscriber,
        line: {
          wake: async (ticket, { confirmed }) =>
            gone.has(ticket) ? WAKE_OUTCOME.gone : confirmed ? WAKE_OUTCOME.away : WAKE_OUTCOME.woken,
          promoteRetryMs: 60_000,
          claimWindowMs: 300_000,
        },
      });
      const slot = { limit: 1, ttlMs: 60_000 };
      await slots.claim('g', 'blocker', slot);
      for (const ticket of ['t1', 't2', 't3', 'live']) {
        await slots.claim('g', `h-${ticket}`, slot, { ticket, safetyDelayMs: 600_000 });
      }
      // The head is gone, the look-ahead finds the two behind it gone too (one unparkMany script).
      await slots.release('g', 'blocker');
      await slots.wakesSettled();
      expect(await slots.line('g')).toMatchObject({ length: 1 });
      // A waiter that times out leaves through the leave script (group, queue and line keys in one slot).
      expect((await slots.acquireWaiting('g', 'W', slot, { timeoutMs: 50, pollMs: 20 })).outcome).toBe(
        'limit',
      );
      const lease = { token: randomUUID(), ttlMs: 10_000 };
      expect(await slots.sweepLines({ lease })).toMatchObject({ skipped: false });
      expect(await slots.sweepLines({ lease: { token: randomUUID(), ttlMs: 10_000 } })).toMatchObject({
        skipped: true,
      });
    } finally {
      await subscriber.quit();
    }
  }, 30_000);

  /**
   * The keys of 0.13 — the pauses of a prefix (`~pu`, `~ps`) and the priority order of a line (`~lp:`) —
   * are declared by every script that touches them and live in the prefix's slot: every path that reads a
   * pause, adds to a capped line or walks the order runs here without CROSSSLOT.
   */
  it('pause, resume, a capped line with priorities, a sweep and the summary: no CROSSSLOT', async () => {
    const subscriber = cluster.duplicate();
    try {
      const prefix = `{gz-${randomUUID()}}:slots`;
      const woken: string[] = [];
      const slots = new GroupConcurrency(cluster, {
        prefix,
        subscriber,
        line: {
          wake: async (ticket) => {
            woken.push(ticket);
            return WAKE_OUTCOME.woken;
          },
          promoteRetryMs: 60_000,
          claimWindowMs: 300_000,
        },
      });
      const keys = [`${prefix}~pu`, `${prefix}~ps`, `${prefix}~lp:g`, `${prefix}:g`, `${prefix}~l:g`];
      const slotsOfKeys = await Promise.all(keys.map((key) => cluster.cluster('KEYSLOT', key)));
      expect(new Set(slotsOfKeys).size).toBe(1);

      const slot = { limit: 1, ttlMs: 60_000, maxLineLength: 2 };
      expect((await slots.claim('g', 'X', slot)).outcome).toBe('acquired');
      await slots.pause('g', { forMs: 60_000 });
      expect(await slots.acquire('g', 'A', slot)).toBe('paused');
      expect(
        (
          await slots.acquireMany(
            'A',
            [
              { group: 'g', limit: 1 },
              { group: 'h', limit: 1 },
            ],
            60_000,
          )
        ).outcome,
      ).toBe('paused');
      expect((await slots.acquireWaiting('g', 'W', slot, { timeoutMs: 50, pollMs: 20 })).outcome).toBe(
        'paused',
      );
      for (const [holder, priority] of [
        ['A', 5],
        ['B', 1],
      ] as const) {
        const refused = await slots.claim('g', holder, slot, {
          ticket: `t-${holder}`,
          safetyDelayMs: 600_000,
          priority,
        });
        expect(refused.outcome).toBe('paused');
        await slots.park('g', holder, { seq: refused.seq as number, limit: 1, safetyDelayMs: 600_000 });
      }
      expect((await slots.claim('g', 'C', slot, { ticket: 't-C', safetyDelayMs: 600_000 })).outcome).toBe(
        'full',
      );
      await slots.release('g', 'X');
      expect((await slots.sweepLines()).woke).toBe(0);
      expect(await slots.pausedGroups()).toHaveLength(1);
      expect(await slots.lineSummary()).toMatchObject({ groups: 1, parked: 2, pausedGroups: 1 });
      expect(await slots.resume('g')).toBe(true);
      await slots.wakesSettled();
      expect(woken).toEqual(['t-B']);
      expect(await slots.paused('g')).toBeNull();
    } finally {
      await subscriber.quit();
    }
  }, 30_000);

  /**
   * A BullMQ queue on the cluster (a prefix with a hash tag is BullMQ's own requirement):
   * the cleanup walks each master, and checking and deletion go in one script with
   * the keys `de:`/`dn:`/`<P>:meta` built inside — in the tag's slot.
   */
  it('cleanup and inspector: a BullMQ queue with a hash tag, walking the masters by a function', async () => {
    const name = `q-${randomUUID()}`;
    const bullPrefix = `{bull-${randomUUID()}}`;
    // An instance, not parameters: bullmq has its own copy of ioredis, and its types do not match ours;
    // BullMQ recognises the client by its methods (connect/disconnect/duplicate), so in practice it fits.
    const queue = new Queue(name, { connection: cluster as never, prefix: bullPrefix });
    const prefix = `${bullPrefix}:${name}`;
    try {
      await queue.waitUntilReady();
      await queue.add('live', {}, { jobId: 'live' });
      await cluster.hset(`${prefix}:lost`, {
        name: 'n',
        data: '{}',
        opts: '{}',
        timestamp: String(Date.now() - 600_000),
        deid: 'd1',
      });
      await cluster.set(`${prefix}:de:d1`, 'lost');

      // With a lock: the lock and its shared run state share a slot (a key without a tag gets `{lock}:state`).
      const lockKey = `cleanup-lock-${randomUUID()}`;
      const report = await new OrphanedJobsCleanup(cluster, {
        queuePrefixes: [prefix],
        scanClients: () => cluster.nodes('master'),
        runLockKey: lockKey,
      }).run();

      expect(report).toMatchObject({ scanned: 2, deleted: 1, unsupportedQueues: [], lockedOut: false });
      expect(await cluster.pttl(`{${lockKey}}:state`)).toBeGreaterThan(0);
      await cluster.del(`{${lockKey}}:state`);
      expect(
        () =>
          new OrphanedJobsCleanup(cluster, {
            queuePrefixes: [`bull:${name}`],
            scanClients: () => cluster.nodes('master'),
          }),
      ).toThrow('hash tag');
      expect(() => new QueueInspector(cluster, { queuePrefixes: [`bull:${name}`] })).toThrow('hash tag');
      expect(await cluster.exists(`${prefix}:lost`)).toBe(0);
      expect(await cluster.exists(`${prefix}:de:d1`)).toBe(0);
      expect(await cluster.type(`${prefix}:live`)).toBe('hash');
      expect(() => new OrphanedJobsCleanup(cluster, { queuePrefixes: [prefix] })).toThrow('scanClients');

      const [health, missing] = await new QueueInspector(cluster, {
        queuePrefixes: [prefix, `${bullPrefix}:typo-${name}`],
      }).inspect();
      expect(health).toMatchObject({ known: true, counts: { wait: 1 } });
      expect(missing?.known).toBe(false);
    } finally {
      await queue.obliterate({ force: true });
      await queue.close();
    }
  });
});

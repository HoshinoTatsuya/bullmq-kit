// One worker process of the scenario. Started by bullmq-tenant-limit.ts with REPRO_MODE, REPRO_RUN,
// REPRO_QUEUE, REDIS_URL and, for BEFORE, REPRO_RELEASES (where the counter releases); it reports every
// admitted attempt to the parent, which kills one process.

import { readFileSync } from 'node:fs';
import { GroupConcurrency, LineSweeper } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay, acquireOrPark, bullmqWaker } from '@hoshinotatsuya/bullmq-kit/bullmq';

import { DelayedError, Job, Queue, Worker } from 'bullmq';
import { Redis } from 'ioredis';

import {
  CONCURRENCY,
  type JobData,
  keysOf,
  LIMIT,
  LOCK_DURATION_MS,
  MODE,
  type Mode,
  parseReleases,
  type ReleaseSource,
  SLOT_TTL_MS,
  STALLED_INTERVAL_MS,
  type ToChild,
  type ToParent,
  WORK_MS,
} from './shared.ts';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const mode = process.env.REPRO_MODE as Mode;
const queueName = process.env.REPRO_QUEUE ?? '';
const keys = keysOf(process.env.REPRO_RUN ?? '');
const releases = new Set<ReleaseSource>(
  mode === MODE.before ? parseReleases(process.env.REPRO_RELEASES ?? '') : [],
);

const connection = new Redis(url, { maxRetriesPerRequest: null });
const redis = new Redis(url);
const queue = new Queue<JobData>(queueName, { connection });

const send = (message: ToParent) => process.send?.(message);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// The measurement, independent of either limiter: a set of running attempts, minus those of killed
// processes, and the largest size it ever had.
const MEASURE_START = `
redis.call('SADD', KEYS[1], ARGV[1])
local n = 0
for _, member in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  if redis.call('SISMEMBER', KEYS[3], string.match(member, '^(%d+):')) == 0 then n = n + 1 end
end
if n > tonumber(redis.call('GET', KEYS[2]) or '0') then redis.call('SET', KEYS[2], n) end
return n`;

/** The work of one admitted attempt: measured from the moment the limiter let it in. */
async function work(job: Job<JobData>): Promise<void> {
  const member = `${process.pid}:${job.id}:${job.attemptsStarted}`;
  await redis.eval(MEASURE_START, 3, keys.running, keys.peak, keys.dead, member);
  send({ type: 'started', jobId: String(job.id), attemptsMade: job.attemptsMade });
  try {
    await sleep(WORK_MS);
    if (job.attemptsMade < job.data.failAttempts) {
      throw new Error('simulated failure of this attempt');
    }
  } finally {
    await redis.srem(keys.running, member);
  }
}

const count = (event: string) => redis.hincrby(keys.events, event, 1);

/**
 * BEFORE: every counter call runs in a script together with its bookkeeping (tenant-limit/counter/*.lua),
 * so a kill cannot fall between a call and its record. Each script's only effect on the counter is the
 * one INCR or DECR it names; the rest is read by the report, never by the limiter.
 */
const lua = (name: string) => readFileSync(new URL(`./counter/${name}.lua`, import.meta.url), 'utf8');
const TAKE = lua('take');
const UNDO = lua('undo');
const RELEASE = lua('release');
const STALLED = lua('stalled');

/** Event handlers run detached; the process finishes them before it exits, so the counts are complete. */
const pending = new Set<Promise<unknown>>();
function detached(task: Promise<unknown>): void {
  const tracked = task.catch((error: unknown) => console.error(`worker ${process.pid}: ${String(error)}`));
  pending.add(tracked);
  void tracked.finally(() => pending.delete(tracked));
}

// BEFORE: the plain way. INCR on start; DECR in the places named by REPRO_RELEASES.
// Each DECR covers a real case on its own; together they can deliver the release of one attempt more
// than once, and a counter cannot tell a duplicate from a real release.
/** INCR (take.lua); the member records that this attempt's INCR has no DECR yet. */
const incr = (tenant: string, member: string) =>
  redis.eval(
    TAKE,
    4,
    keys.counter(tenant),
    keys.holding,
    keys.over,
    keys.events,
    member,
    LIMIT,
  ) as Promise<number>;
/** DECR that undoes an INCR over the limit (undo.lua). */
const undo = (tenant: string, member: string) =>
  redis.eval(UNDO, 3, keys.counter(tenant), keys.over, keys.events, member);
/** DECR if the variant releases at `source` (release.lua); `finally` also ends the member's holding. */
const release = (tenant: string, source: ReleaseSource, member = '') =>
  redis.eval(
    RELEASE,
    3,
    keys.counter(tenant),
    keys.holding,
    keys.events,
    member,
    source,
    releases.has(source) ? '1' : '0',
  );

async function plainProcessor(job: Job<JobData>, token?: string): Promise<void> {
  const member = `${process.pid}:${job.id}`;
  if (job.attemptsMade > 0) {
    // "a previous attempt may have died while holding the slot": give it back before taking a new one.
    // attemptsMade > 0 is also true when a retried job was postponed at the limit and comes back.
    await release(job.data.tenant, 'retry');
  }
  if ((await incr(job.data.tenant, member)) > LIMIT) {
    await undo(job.data.tenant, member); // over the limit: undo and come back later, like acquireOrDelay does
    await job.moveToDelayed(Date.now() + 100 + Math.floor(Math.random() * 100), token);
    throw new DelayedError();
  }
  try {
    await work(job);
  } finally {
    await release(job.data.tenant, 'finally', member);
  }
}

// AFTER: GroupConcurrency with acquireOrDelay, as in the README; nothing else releases the slot.
// A killed holder's slot expires after SLOT_TTL_MS; a recovered job is the same holder and takes no new slot.
const slots = new GroupConcurrency(redis, { prefix: keys.slots });

async function slotProcessor(job: Job<JobData>, token?: string): Promise<void> {
  const holder = `${job.queueName}:${job.id}`;
  await acquireOrDelay(
    job,
    token,
    () => slots.acquireDetailed(job.data.tenant, holder, { limit: LIMIT, ttlMs: SLOT_TTL_MS }),
    { minDelayMs: 50, maxDelayMs: 400 },
  );
  try {
    await work(job);
  } finally {
    await slots.release(job.data.tenant, holder);
  }
}

// PARK: GroupConcurrency with acquireOrPark: a job at the limit waits in the tenant's FIFO line and a release
// hands the slot to the oldest one. The sweeper hands off what no release does (a killed holder's slot
// after SLOT_TTL_MS). Nothing else releases the slot here either.
const parking = new GroupConcurrency(redis, {
  prefix: keys.slots,
  line: { wake: bullmqWaker([queue]), promoteRetryMs: 1_000 },
});
const sweeper = mode === MODE.park ? new LineSweeper(parking, { everyMs: 500 }) : undefined;
sweeper?.start();

async function parkProcessor(job: Job<JobData>, token?: string): Promise<void> {
  const holder = `${job.queueQualifiedName}:${job.id}`;
  const taken = await acquireOrPark(job, token, {
    slots: parking,
    group: job.data.tenant,
    holder,
    slot: { limit: LIMIT, ttlMs: SLOT_TTL_MS },
  });
  try {
    await work(job);
  } finally {
    // `held`: the slot is another run's of the same job (a stalled job handed over); that run releases it.
    if (taken === 'acquired') {
      await parking.release(job.data.tenant, holder);
    }
  }
}

const processors = { [MODE.before]: plainProcessor, [MODE.after]: slotProcessor, [MODE.park]: parkProcessor };
const worker = new Worker<JobData>(queueName, processors[mode], {
  connection,
  concurrency: CONCURRENCY,
  lockDuration: LOCK_DURATION_MS,
  stalledInterval: STALLED_INTERVAL_MS,
  maxStalledCount: 1,
});

worker.on('failed', (job) => {
  detached(count('failed'));
  if (mode === MODE.before && job !== undefined) {
    detached(release(job.data.tenant, 'failed')); // "the attempt failed: free its slot"
  }
});
worker.on('stalled', (jobId) => {
  detached(count('stalled'));
  if (mode === MODE.before) {
    // "the worker died holding the slot: free it" (it never reached its finally). BullMQ reports every
    // job that was active on the dead process, including jobs it had fetched and not admitted (at the
    // limit, about to be delayed): stalled.lua records whether the job had an INCR without a DECR.
    detached(
      Job.fromId<JobData>(queue, jobId).then(
        (job) =>
          job &&
          redis.eval(
            STALLED,
            5,
            keys.dead,
            keys.holding,
            keys.over,
            keys.counter(job.data.tenant),
            keys.events,
            jobId,
            releases.has('stalled') ? '1' : '0',
          ),
      ),
    );
  }
});
worker.on('error', (error) => console.error(`worker ${process.pid}: ${String(error)}`));

process.on('message', (message: ToChild) => {
  if (message.type === 'stop') {
    void (async () => {
      await worker.close();
      await sweeper?.stop();
      await Promise.all(pending);
      await queue.close();
      connection.disconnect();
      redis.disconnect();
      process.exit(0);
    })();
  }
});

await worker.waitUntilReady();
send({ type: 'ready' });

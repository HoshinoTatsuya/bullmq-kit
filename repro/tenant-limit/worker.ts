// One worker process of the scenario. Started by bullmq-tenant-limit.ts with REPRO_MODE, REPRO_RUN,
// REPRO_QUEUE, REDIS_URL and, for BEFORE, REPRO_RELEASES (where the counter releases); it reports every
// admitted attempt to the parent, which kills one process.
import { GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay } from '@hoshinotatsuya/bullmq-kit/bullmq';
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

/** 1 if a killed process (KEYS[1]) admitted job ARGV[1] and it is still in KEYS[2], the holding set. */
const STALLED_HELD = `
for _, pid in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  if redis.call('SISMEMBER', KEYS[2], pid .. ':' .. ARGV[1]) == 1 then return 1 end
end
return 0`;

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
async function release(tenant: string, source: ReleaseSource): Promise<void> {
  if (!releases.has(source)) {
    return;
  }
  await redis.decr(keys.counter(tenant));
  await count(`decr:${source}`);
}

async function plainProcessor(job: Job<JobData>, token?: string): Promise<void> {
  const key = keys.counter(job.data.tenant);
  if (job.attemptsMade > 0) {
    // "a previous attempt may have died while holding the slot": give it back before taking a new one.
    // attemptsMade > 0 is also true when a retried job was postponed at the limit and comes back.
    await release(job.data.tenant, 'retry');
  }
  if ((await redis.incr(key)) > LIMIT) {
    await redis.decr(key); // over the limit: undo and come back later, like acquireOrDelay does
    await job.moveToDelayed(Date.now() + 100 + Math.floor(Math.random() * 100), token);
    throw new DelayedError();
  }
  // The measurement, not the limiter: which jobs hold a slot right now (read by the stalled handler).
  const holding = `${process.pid}:${job.id}`;
  await redis.multi().hincrby(keys.events, 'incr:admitted', 1).sadd(keys.holding, holding).exec();
  try {
    await work(job);
  } finally {
    await redis.srem(keys.holding, holding);
    await release(job.data.tenant, 'finally');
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

const worker = new Worker<JobData>(queueName, mode === MODE.before ? plainProcessor : slotProcessor, {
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
    // The measurement: BullMQ reports every job that was active on the dead process, including jobs
    // that were fetched and never took a slot (they were at the limit, about to be delayed).
    // A job held a slot if the killed process admitted it and it never reached its finally.
    detached(
      redis
        .eval(STALLED_HELD, 2, keys.dead, keys.holding, jobId)
        .then((held) => count(held === 1 ? 'stalled:holder' : 'stalled:non-holder')),
    );
    // "the worker died holding the slot: free it" (it never reached its finally)
    detached(Job.fromId<JobData>(queue, jobId).then((job) => job && release(job.data.tenant, 'stalled')));
  }
});
worker.on('error', (error) => console.error(`worker ${process.pid}: ${String(error)}`));

process.on('message', (message: ToChild) => {
  if (message.type === 'stop') {
    void (async () => {
      await worker.close();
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

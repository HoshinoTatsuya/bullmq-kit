// Parking: a job at its tenant's limit waits in its tenant's line (by priority, FIFO within one) and is
// woken when a slot frees; an operator can pause a tenant and cap its line.
import { GroupConcurrency, LineSweeper } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrPark, bullmqWaker } from '@hoshinotatsuya/bullmq-kit/bullmq';
import { lineToPrometheus } from '@hoshinotatsuya/bullmq-kit/inspect';
import { Queue, Worker } from 'bullmq';
import { Redis } from 'ioredis';

type ReportJob = { readonly tenantId: string };

const connection = new Redis({ maxRetriesPerRequest: null });
const reports = new Queue<ReportJob>('reports', { connection });

// The line wakes a parked job by promoting it in its queue: list every queue whose jobs park here.
const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), {
  prefix: '{myapp}:tenant-slots',
  line: { wake: bullmqWaker([reports]) },
});
// Heals what no release wakes: a slot freed by expiry (a dead holder), a raised limit, a lost wake.
const sweeper = new LineSweeper(slots);
sweeper.start();

export const worker = new Worker<ReportJob>(
  'reports',
  async (job, token) => {
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At the limit the job parks (delayed, no attempt spent) and is woken in its turn.
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000 },
    });
    // Work in the slot that acquireOrPark took: renewed every 20 s, released in `finally` if `taken` is
    // `acquired` (on `held` the slot is another run's of the same job, and that run releases it).
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
      // ... the work, listening to `signal`
    });
  },
  { connection },
);

export const capped = new Worker<ReportJob>(
  'reports',
  async (job, token) => {
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At most 1 000 parked jobs per tenant: past that a job waits with acquireOrDelay's backoff instead
    // (or fails with `failWhenFull: true`). The line takes the job's own BullMQ priority (job.opts.priority).
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000, maxLineLength: 1_000 },
    });
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
    });
  },
  { connection, autorun: false },
);

export async function maintenance(tenantId: string): Promise<void> {
  // No new slot for the tenant by any path; running jobs finish, parked jobs keep their places.
  await slots.pause(tenantId, { forMs: 30 * 60_000 });
  // ... the maintenance
  // The entitled heads of the tenant's line are woken at once.
  await slots.resume(tenantId);
}

export async function lineMetrics(): Promise<string> {
  // Totals over all lines of the prefix, paused groups included; no per-tenant labels.
  return lineToPrometheus(await slots.lineSummary(), 'bullmq_kit_line', { prefix: '{myapp}:tenant-slots' });
}

process.once('SIGTERM', () => {
  void (async () => {
    await worker.close();
    await sweeper.stop();
    // Wakes run in the background (bounded by promoteRetryMs): let them finish before the connections close.
    await slots.wakesSettled();
  })();
});

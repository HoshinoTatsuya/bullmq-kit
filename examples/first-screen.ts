// First-screen example: at most 3 concurrent jobs per tenant across every replica of a BullMQ Worker.
import { GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay } from '@hoshinotatsuya/bullmq-kit/bullmq';
import { Worker } from 'bullmq';
import { Redis } from 'ioredis';

const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), { prefix: 'myapp:tenant-slots' });
const slot = { limit: 3, ttlMs: 60_000 }; // a crashed holder frees its slot after ttlMs

export const worker = new Worker<{ tenantId: string }>(
  'reports',
  async (job, token) => {
    const holder = `${job.queueName}:${job.id}`;
    // At the limit the job moves to `delayed` with backoff: not failed, no attempt spent.
    await acquireOrDelay(job, token, () => slots.acquireDetailed(job.data.tenantId, holder, slot));
    try {
      // ... the work; for work longer than ttlMs call slots.heartbeat(...) or use slots.withSlot
    } finally {
      await slots.release(job.data.tenantId, holder); // idempotent: a repeated release frees nothing
    }
  },
  { connection: new Redis({ maxRetriesPerRequest: null }) },
);

import { createHash } from 'node:crypto';

import { DEAD_LETTER } from './dead-letter.constant';
import type { DeadLetterEntry } from './dead-letter-entry.type';
import type { DeadLetterQueue } from './dead-letter-queue.type';
import type { FailedJob } from './failed-job.type';

/**
 * Copy a job to the dead-letter queue if the failure is final.
 *
 * Final means: the job is in `failed`, or it is gone (`unknown`) and the Worker's own job object
 * carries `finishedOn`. The second case is `removeOnFail: true` or `{ count: 0 }`: BullMQ deletes
 * the job inside the same script that fails it, before the Worker emits `failed`, so the state
 * check alone copied nothing exactly where a dead-letter queue matters most. `Job.moveToFailed`
 * sets `finishedOn` in memory only on its final branch (BullMQ 5.72 to 6.7); a retried attempt
 * leaves it unset and is in `waiting`, `delayed` or `prioritized`, so it is still skipped.
 */
export async function copyToDeadLetter(
  job: FailedJob,
  error: Error,
  deadLetters: DeadLetterQueue,
): Promise<void> {
  const state = await job.getState();
  const final = state === 'failed' || (state === 'unknown' && typeof job.finishedOn === 'number');
  if (!final) {
    return;
  }
  const failedAt = job.finishedOn ?? null;
  const entry: DeadLetterEntry = {
    queue: job.queueName,
    jobId: job.id as string,
    name: job.name,
    data: job.data,
    opts: Object.fromEntries(
      Object.entries(job.opts).filter(([key]) => (DEAD_LETTER.RETRY_OPTS as readonly string[]).includes(key)),
    ),
    failedReason: job.failedReason ?? error.message,
    stacktrace: job.stacktrace ?? [],
    attemptsMade: job.attemptsMade,
    failedAt,
  };
  // A deterministic id without `:` (BullMQ forbids it in custom ids): a repeated event gives the same copy.
  const jobId = createHash('sha1')
    .update(`${entry.queue}\0${entry.jobId}\0${failedAt ?? ''}`)
    .digest('hex');
  await deadLetters.add(job.name, entry, { jobId });
}

import type { DeadLetterEntry } from './dead-letter-entry.type';
import type { RetryTargetQueue } from './retry-target-queue.type';

/**
 * Retry a job from the dead-letter queue in its original queue. If the original job
 * is still in failed — its `retry()` (the same id, the attempt history); if it was removed
 * by the retention policy — it is added anew with the same id and safe opts.
 * Adding it anew while the original is in failed is not possible: BullMQ would return
 * the existing job and enqueue nothing. The copy in the dead-letter queue is removed.
 */
export async function retryDeadLetter(
  entry: { readonly data: DeadLetterEntry; remove(): Promise<void> },
  target: RetryTargetQueue,
): Promise<'retried' | 'readded'> {
  if (entry.data.queue !== target.name) {
    throw new Error(
      `retryDeadLetter: the job is from queue "${entry.data.queue}", but the retry targets "${target.name}"`,
    );
  }
  const original = await target.getJob(entry.data.jobId);
  let outcome: 'retried' | 'readded';
  if (original !== undefined && (await original.getState()) === 'failed') {
    await original.retry('failed');
    outcome = 'retried';
  } else if (original !== undefined) {
    throw new Error(
      `retryDeadLetter: job ${entry.data.jobId} exists in "${target.name}" and is not in failed — a retry would duplicate it`,
    );
  } else {
    await target.add(entry.data.name, entry.data.data, { ...entry.data.opts, jobId: entry.data.jobId });
    outcome = 'readded';
  }
  await entry.remove();
  return outcome;
}

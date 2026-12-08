import type { DeadLetterEntry } from './dead-letter-entry.type';
import type { DeadLetterReplay } from './dead-letter-replay.type';
import type { DeadLetterReplayEntry } from './dead-letter-replay-entry.type';
import type { RetryDeadLetterOptions } from './retry-dead-letter-options.type';
import type { RetryTargetQueue } from './retry-target-queue.type';

/**
 * Retry a job from the dead-letter queue in its original queue. If the original job
 * is still in failed — its `retry()` (the same id, the attempt history); if it was removed
 * by the retention policy — it is added anew with the same id and safe opts.
 * Adding it anew while the original is in failed is not possible: BullMQ would return
 * the existing job and enqueue nothing. Then the copy in the dead-letter queue is removed.
 *
 * A replay can be repeated: before the requeue it writes `replay.startedAt` into the entry and
 * after it `replay.requeued` (through `updateData`). A call on an entry that was already requeued
 * (the removal failed, or the processor that ran it crashed) only removes it and answers
 * `'already-retried'`; so does a started replay whose original is no longer in that failure
 * (it is queued, running, done, or failed again later with its own entry).
 *
 * One case cannot be told apart: a started replay without `requeued` whose original is GONE. Either
 * the requeue never happened (the process died before it, and retention had removed the original), or
 * it did and the mark was lost (a timeout), and the job then ran and was removed by its own retention.
 * Re-adding it would run the job a second time in the second case, so the call refuses (an error that
 * names the job and `startedAt`) and leaves the entry. After checking that the job did not run (its
 * logs, its side effects), pass `assumeNotRequeued: true` to re-add it.
 */
export async function retryDeadLetter(
  entry: DeadLetterReplayEntry,
  target: RetryTargetQueue,
  options: RetryDeadLetterOptions = {},
): Promise<'retried' | 'readded' | 'already-retried'> {
  const data = entry.data;
  if (data.queue !== target.name) {
    throw new Error(
      `retryDeadLetter: the job is from queue "${data.queue}", but the retry targets "${target.name}"`,
    );
  }
  const removeEntry = options.removeEntry ?? entry.token === undefined;
  const finish = async <T extends 'retried' | 'readded' | 'already-retried'>(outcome: T): Promise<T> => {
    if (removeEntry) {
      await entry.remove();
    }
    return outcome;
  };
  const started = data.replay;
  if (started?.requeued !== undefined) {
    return finish('already-retried');
  }
  const original = await target.getJob(data.jobId);
  if (original === undefined && started !== undefined && options.assumeNotRequeued !== true) {
    throw new Error(
      `retryDeadLetter: a replay of job ${data.jobId} started at ${started.startedAt} and was not recorded as ` +
        `requeued, and the job is no longer in "${target.name}": cannot tell whether that replay requeued it ` +
        '(and the job then ran and was removed) or not. Check that the job did not run, then call again with ' +
        '`assumeNotRequeued: true` to add it anew',
    );
  }
  const inFailed = original !== undefined && (await original.getState()) === 'failed';
  if (original !== undefined && !inFailed) {
    if (started !== undefined) {
      return finish('already-retried');
    }
    throw new Error(
      `retryDeadLetter: job ${data.jobId} exists in "${target.name}" and is not in failed — a retry would duplicate it`,
    );
  }
  if (
    original !== undefined &&
    started !== undefined &&
    data.failedAt !== null &&
    Number(original.finishedOn) !== data.failedAt
  ) {
    // The earlier replay landed and the job failed again since: that failure is another entry.
    return finish('already-retried');
  }
  const mark = async (replay: DeadLetterReplay): Promise<void> => {
    const next: DeadLetterEntry = { ...data, replay };
    await entry.updateData?.(next);
  };
  const startedAt = started?.startedAt ?? Date.now();
  if (started === undefined) {
    await mark({ startedAt });
  }
  let outcome: 'retried' | 'readded';
  if (original !== undefined) {
    await original.retry('failed');
    outcome = 'retried';
  } else {
    // `replay` is the kit's own bookkeeping, not part of the original job's data or opts.
    await target.add(data.name, data.data, { ...data.opts, jobId: data.jobId });
    outcome = 'readded';
  }
  await mark({ startedAt, requeued: outcome });
  return finish(outcome);
}

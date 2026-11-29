import { copyToDeadLetter } from './copy-to-dead-letter';
import type { DeadLetterQueue } from './dead-letter-queue.type';
import type { FailedJob } from './failed-job.type';
import type { FailedJobEmitter } from './failed-job-emitter.type';

/**
 * Dead-letter queue: a job that failed FINALLY (attempts ran out or
 * `UnrecoverableError`) is copied to a separate queue with the reason, the stack and
 * the original data. Otherwise failed accumulates and is removed by the retention policy
 * (`removeOnFail`) together with the reason — nothing left to investigate.
 *
 * Finality is judged by the job state (`failed`), not by the event: the Worker emits the
 * `failed` event on EVERY failed attempt, and a job that is being retried
 * would end up in the dead-letter queue while alive. The copy id is deterministic (queue, id,
 * failure time): a repeated delivery of the event does not multiply copies.
 *
 * The copy is made on a process event: a process that crashed between the failure and the copy
 * does not make the copy. This is an investigation helper, not a delivery guarantee.
 *
 * Returns an unsubscribe function. A write failure goes to `onError` (otherwise it is silent: a Worker
 * event is no place for an exception, it would crash the process).
 */
export function attachDeadLetter(
  worker: FailedJobEmitter,
  deadLetters: DeadLetterQueue,
  options: { readonly onError?: (error: unknown, job: FailedJob) => void } = {},
): () => void {
  const listener = (job: FailedJob | undefined, error: Error): void => {
    if (job === undefined || job.id === undefined) {
      return;
    }
    void copyToDeadLetter(job, error, deadLetters).catch((failure: unknown) =>
      options.onError?.(failure, job),
    );
  };
  worker.on('failed', listener);
  return () => {
    worker.off('failed', listener);
  };
}

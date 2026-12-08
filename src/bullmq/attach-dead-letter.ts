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
 * Finality is judged by the job state, not by the event: the Worker emits the
 * `failed` event on EVERY failed attempt, and a job that is being retried
 * would end up in the dead-letter queue while alive. A job in `failed` is final; so is a job
 * already gone (`unknown`) whose Worker-side object carries `finishedOn`, which is what
 * `removeOnFail: true` or `{ count: 0 }` leaves: BullMQ deletes the job before the event, and the
 * copy is made from the Worker's job object. The copy id is deterministic (queue, id,
 * failure time): a repeated delivery of the event does not multiply copies.
 *
 * The copy is made on a process event: a process that crashed between the failure and the copy
 * does not make the copy. This is an investigation helper, not a delivery guarantee. A job that
 * exceeded `maxStalledCount` is copied too: the stalled checker does not fail it itself, it moves it
 * back to wait with a deferred failure, and the Worker that fetches it next fails it without running it
 * (`UnrecoverableError: job stalled more than allowable limit`, a normal `failed` event; measured on
 * BullMQ 5.72, 5.81, 6.0 and 6.7). The copy is made only if THAT Worker has the dead-letter queue
 * attached: attach it to every Worker of the queue.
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

import { ErrorCode, Job } from 'bullmq';

import { WAKE_OUTCOME } from '../group-concurrency/wake-outcome.constant';
import type { WakeOutcome } from '../group-concurrency/wake-outcome.type';
import { decodeParkTicket } from './decode-park-ticket';
import type { WakeableQueue } from './wakeable-queue.type';

/**
 * A waker for `GroupConcurrencyOptions.line.wake`: promotes a parked (delayed) BullMQ job by the queue
 * and id in its ticket. Pass the `Queue` instances whose jobs may park in the lines of this
 * `GroupConcurrency`; a ticket of another queue answers `unwoken`, and a process that knows that queue
 * wakes it.
 *
 * The promote goes through a `Job` handle built on the queue (`new Job(queue, '', null, {}, id)`): the
 * constructor sends nothing to Redis in BullMQ 5.72–6.7 (a spec pins that on every tested version), so a
 * wake is one `promote` script, without loading the job's payload as `queue.getJob` would.
 *
 * When the promote is refused (BullMQ error code `JobNotInState`, read from the error's `code`, not from
 * its message), the job's state decides: `delayed` (it was parked again in between) — promoted once more;
 * `completed`, `failed` or `unknown` (removed) — `gone`, and the entry leaves the line; anything else
 * (`waiting`, `prioritized`, `active`, `waiting-children`, a state of a future BullMQ) — `in-transit`,
 * and the entry stays until it is claimed or its claim window ends. Any other error is thrown, which the
 * line reports as `wake-failed` and retries after `promoteRetryMs`.
 */
export function bullmqWaker(queues: readonly WakeableQueue[]): (ticket: string) => Promise<WakeOutcome> {
  // States in which a job that could not be promoted no longer needs its line entry.
  const goneStates: ReadonlySet<string> = new Set(['completed', 'failed', 'unknown']);
  const byName = new Map<string, WakeableQueue>();
  for (const queue of queues) {
    if (byName.has(queue.qualifiedName)) {
      throw new Error(`bullmqWaker: the queue ${queue.qualifiedName} is listed twice`);
    }
    byName.set(queue.qualifiedName, queue);
  }
  const promote = async (queue: WakeableQueue, jobId: string): Promise<boolean> => {
    try {
      // The queue is a real BullMQ Queue (see WakeableQueue); the type is structural because a project may
      // have its own copy of bullmq.
      await new Job(queue as never, '', null, {}, jobId).promote();
      return true;
    } catch (error) {
      if ((error as { code?: unknown } | null)?.code === ErrorCode.JobNotInState) {
        return false;
      }
      throw error;
    }
  };
  return async (ticket: string): Promise<WakeOutcome> => {
    const decoded = decodeParkTicket(ticket);
    if (decoded === null) {
      // No process can ever wake it: let it leave the line rather than block it until its deadline.
      return WAKE_OUTCOME.gone;
    }
    const queue = byName.get(decoded.queue);
    if (queue === undefined) {
      return WAKE_OUTCOME.unwoken;
    }
    if (await promote(queue, decoded.jobId)) {
      return WAKE_OUTCOME.woken;
    }
    const state = await queue.getJobState(decoded.jobId);
    if (state === 'delayed') {
      return (await promote(queue, decoded.jobId)) ? WAKE_OUTCOME.woken : WAKE_OUTCOME.inTransit;
    }
    return goneStates.has(state) ? WAKE_OUTCOME.gone : WAKE_OUTCOME.inTransit;
  };
}

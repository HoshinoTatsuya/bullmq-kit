import type { LineEvent } from './line-event.type';
import type { WakeContext } from './wake-context.type';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Parking (`claim`, `park`, the hand-off in `release`). Without it `GroupConcurrency` works as before and
 * its `release` hands nothing off; a group's line is then healed by processes that do have it.
 */
export interface LineOptions {
  /**
   * Wakes a parked entry by its ticket (an opaque string given to `claim`), or, with
   * `context.confirmed`, only checks where its job is. For BullMQ jobs: `bullmqWaker(queues)` from
   * `/bullmq`. Wakes run in the background: `claim`, `park`, `unpark` and `release` return without
   * waiting for them (`wakesSettled()` waits). A thrown error, or no answer within `promoteRetryMs`, is
   * reported as `wake-failed`; the entry is woken again after `promoteRetryMs`.
   */
  readonly wake: (ticket: string, context: WakeContext) => Promise<WakeOutcome>;
  /**
   * A woken entry whose wake nothing confirmed is woken again after this long; a confirmed one is checked
   * after this long, then at doubling intervals up to `claimWindowMs / 2`. Also the deadline of one wake
   * call. Default 5 000.
   */
  readonly promoteRetryMs?: number;
  /**
   * The time a woken entry has to take its slot while nothing confirms that its job is on its way; every
   * check that finds the job waiting, prioritized or active renews it, so a job that sits in a deep
   * shared wait list keeps its place. An entry whose job is gone, or delayed by something else (a retry
   * backoff), or that this process cannot wake, loses its place after this. The woken entries reserve the
   * free slots meanwhile. At least `promoteRetryMs`. Default 300 000.
   */
  readonly claimWindowMs?: number;
  /**
   * Wakes (and look-ahead checks of entries behind gone ones) this instance runs at once; the others wait
   * their turn, and each one's `promoteRetryMs` starts when it starts. A positive integer. Default 64. A
   * call that did not answer within `promoteRetryMs` is abandoned and frees its place, so a waker slower
   * than `promoteRetryMs` can have more calls outstanding than this (at most one per entry per
   * `promoteRetryMs`): a hung queue must not stop the wakes of the other queues.
   */
  readonly wakeConcurrency?: number;
  /** Metrics hook. Exceptions and rejected promises are swallowed, like `onOutcome`. */
  readonly onLineEvent?: (group: string, event: LineEvent) => unknown;
}

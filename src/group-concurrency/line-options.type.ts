import type { LineEvent } from './line-event.type';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Parking (`claim`, `park`, the hand-off in `release`). Without it `GroupConcurrency` works as before and
 * its `release` hands nothing off; a group's line is then healed by processes that do have it.
 */
export interface LineOptions {
  /**
   * Wakes a parked entry by its ticket (an opaque string given to `park`). For BullMQ jobs:
   * `bullmqWaker(queues)` from `/bullmq`. A thrown error is reported as `wake-failed`; the entry is
   * woken again after `promoteRetryMs`.
   */
  readonly wake: (ticket: string) => Promise<WakeOutcome>;
  /** A woken entry that has not taken its slot is woken again after this long. Default 5 000. */
  readonly promoteRetryMs?: number;
  /**
   * The time a woken entry has to take its slot before it loses its place and the next entry becomes
   * entitled. Must exceed the time a woken job spends in BullMQ's `wait` (a woken job goes to its tail).
   * At least `promoteRetryMs`. Default 300 000.
   */
  readonly claimWindowMs?: number;
  /** Metrics hook. Exceptions and rejected promises are swallowed, like `onOutcome`. */
  readonly onLineEvent?: (group: string, event: LineEvent) => unknown;
}

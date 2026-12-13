import type { ClaimOutcome } from './claim-outcome.type';
import type { GroupEvent } from './group-event.type';
import type { LineOptions } from './line-options.type';
import type { SlotSubscriber } from './slot-subscriber.type';

/** Group cap options. */
export interface GroupConcurrencyOptions {
  /**
   * Key prefix: `<prefix>:<group>`. Each system has its own, even on different
   * Redis instances: a single instance is a matter of time, and colliding keys mean
   * "foreign holders take the system's slots". For `acquireMany` in Redis Cluster
   * the prefix must carry a hash tag (`{app}:slots`): the keys of one script
   * must live in one slot, otherwise Redis answers `CROSSSLOT`.
   */
  readonly prefix: string;
  /**
   * A hook for the outcome of every acquire (`acquire`, `reserve`, their `Detailed` versions,
   * `acquireMany`, `claim`, `acquireWaiting`) — for metrics; `paused` and `full` (from `claim`) are
   * refusals of their own. Called AFTER the Redis reply; an exception and a
   * rejected promise of the hook are swallowed: otherwise a slot already taken in Redis would stay
   * with a caller that got an exception and does not know it holds it.
   * For `acquireMany` on success — once per group with its outcome, on refusal —
   * once per group that hit the cap, with `limit`.
   */
  readonly onOutcome?: (group: string, outcome: ClaimOutcome) => unknown;
  /**
   * Redis Cluster: the prefix must carry a hash tag `{…}`, otherwise the constructor
   * refuses. By default it is taken from the client (`isCluster` on an ioredis Cluster).
   */
  readonly cluster?: boolean;
  /**
   * A subscriber connection for waiting for a slot (`acquireWaiting`, `withSlot(...,
   * { timeoutMs })`): a separate connection (`redis.duplicate()`). Without it
   * waiting is refused with a reason; everything else works anyway.
   */
  readonly subscriber?: SlotSubscriber;
  /**
   * Parking: a per-group FIFO line of jobs that hit the limit, woken one by one as slots free
   * (`claim`, `park`, and `release` handing the slot to the head). Opt-in; for BullMQ use `acquireOrPark`
   * and `bullmqWaker` from `/bullmq`. In Redis Cluster the prefix must carry a hash tag (the line keys
   * and the index live next to the group key).
   */
  readonly line?: LineOptions;
  /**
   * Pauses: `paused`/`resumed` by this instance, and pauses it found over by time (`resumed` with
   * `expired: true`). Exceptions and rejected promises are swallowed, like `onOutcome`.
   */
  readonly onGroupEvent?: (group: string, event: GroupEvent) => unknown;
}

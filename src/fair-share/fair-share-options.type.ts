import type { AcquireOutcome } from '../group-concurrency/acquire-outcome.type';

/** Options of the shared pool with a fair share. */
export interface FairShareOptions {
  /** Key prefix: `<prefix>:<pool>` and the internal `<prefix>~w:<pool>`, `<prefix>~x:<pool>`. */
  readonly prefix: string;
  /** Redis Cluster: the prefix must carry a hash tag (three keys of one script). By default taken from the client. */
  readonly cluster?: boolean;
  /**
   * A hook for the outcome of every pool acquire (`acquire`, `withSlot`) — for metrics. Called AFTER
   * the Redis reply; an exception and a rejected promise of the hook are swallowed (as in
   * `GroupConcurrency`): a slot already taken must not turn into an exception for its caller.
   */
  readonly onOutcome?: (group: string, outcome: AcquireOutcome, pool: string) => unknown;
}

import type { INSPECT_STATUSES } from './inspect-statuses.constant';

/** Health of one queue at the time of the snapshot (Redis server time). */
export interface QueueHealth {
  readonly prefix: string;
  readonly counts: { readonly [S in (typeof INSPECT_STATUSES)[number]]: number };
  /**
   * The queue is paused (`meta.paused`, written by BullMQ 5 and 6). On BullMQ 6 the waiting jobs
   * of a paused queue stay in `wait` (5 moved them to `paused`), and
   * without this flag a pause is indistinguishable from a queue without workers: growing
   * `oldestWaitAgeMs`.
   */
  readonly paused: boolean;
  /**
   * Status indexes whose type in Redis is wrong (not a list/not a sorted set):
   * a foreign write in the queue key space or a manual edit. They are not read, and
   * their count in `counts` is 0, which means "not read", not "empty".
   */
  readonly unexpectedTypes: readonly string[];
  /**
   * Active jobs without `:lock`: the lock expired, the worker died or hung. Live
   * workers return them with the stalled check; a growing number means there are no workers or they
   * do not manage to extend the lock. The scan covers the `maxActiveScan` OLDEST active jobs
   * (the tail of the list); `sample` is their ids without a lock, from oldest to newest.
   */
  readonly stuckActive: {
    readonly count: number;
    readonly scanned: number;
    readonly sample: readonly string[];
  };
  /**
   * Age of the oldest waiting job (by `timestamp`), ms, over `wait` and
   * `paused` (BullMQ 5 keeps waiting jobs there while paused); `null` — both are empty.
   */
  readonly oldestWaitAgeMs: number | null;
  /**
   * How many ms late the earliest delayed job is in waking up; `0` —
   * not late; `null` — no delayed jobs. If it grows, nobody is moving delayed
   * to wait (no workers).
   */
  readonly delayedOverdueMs: number | null;
  /** Increase of failed since this inspector's previous snapshot; `null` — the first snapshot. */
  readonly failedIncrease: number | null;
  /** Orphans (cleanup in dryRun) — only with `orphans: true`, otherwise `null`. */
  readonly orphans: number | null;
}

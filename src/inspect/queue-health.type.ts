import type { INSPECT_STATUSES } from './inspect-statuses.constant';

/** Health of one queue at the time of the snapshot (Redis server time). */
export interface QueueHealth {
  readonly prefix: string;
  /**
   * The queue has any key in this Redis (`meta`, `id` or a status index). `false` — a mistyped
   * prefix, a queue on BullMQ 6's PostgreSQL backend, or one never used: its zero counts mean
   * "nothing here", not "an empty queue", and `toPrometheus` emits no job counts for it.
   */
  readonly known: boolean;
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
   * Age of the oldest waiting job (by `timestamp`), ms, over `wait`, `paused` (BullMQ 5 keeps
   * waiting jobs there while paused) and `prioritized`; `null` — all are empty. Read: the head and
   * the last `maxWaitScan` jobs of each list (a `lifo` job is pushed at the tail, where Workers take
   * from, so the oldest plain job sits right before the lifo ones), and the first job of up to
   * `maxWaitScan` priority levels. Exact unless more than `maxWaitScan` lifo jobs wait behind the
   * oldest plain one or more priority levels are in use.
   */
  readonly oldestWaitAgeMs: number | null;
  /**
   * How many ms late the earliest delayed job is in waking up; `0` —
   * not late; `null` — no delayed jobs. If it grows, nobody is moving delayed
   * to wait (no workers).
   */
  readonly delayedOverdueMs: number | null;
  /**
   * Failures since this inspector's previous snapshot, never negative; `null` — the first snapshot.
   * With `failedTotal` on both snapshots it is that counter's growth: exact, whatever retention
   * removed. Otherwise it is the growth of `failed`, floored at zero: blind to failures that
   * `removeOnFail` removed in between, and a removal or retry of failed jobs does not count back.
   */
  readonly failedIncrease: number | null;
  /** `counts.failed` minus the previous snapshot's (signed): removals and retries make it negative. */
  readonly failedNetChange: number | null;
  /**
   * BullMQ's own count of failures (`<prefix>:metrics:failed`, field `count`): it only grows, and
   * exists when the queue's Workers collect metrics (the Worker option `metrics`); `null` otherwise.
   * `toPrometheus` emits it as a counter: alert on its rate, not on the `failed` gauge.
   */
  readonly failedTotal: number | null;
  /**
   * Orphans (cleanup in dryRun) — only with `orphans: true`, otherwise `null`. Also `null` when the
   * count could not be taken (`orphansNote` says why): an unsupported BullMQ version, unreadable
   * meta, a nested queue, a held run lock.
   */
  readonly orphans: number | null;
  /**
   * Why `orphans` is `null` although orphans are counted, or that the count is partial (the dry run
   * stopped at a cap and continues from there on the next inspection); `null` — a full count or not counted.
   */
  readonly orphansNote: string | null;
}

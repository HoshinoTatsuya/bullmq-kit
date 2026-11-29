/** Options of `acquireOrDelay`; the defaults are `DELAY_ON_LIMIT_DEFAULTS`. */
export interface DelayOnLimitOptions {
  readonly minDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly closedGroupDelayMs?: number;
  readonly jitterMs?: number;
  /**
   * The share of the delay in the jitter spread: the jitter is `[0, max(jitterMs, delay · share))`,
   * a number from 0 to 1. By default `DELAY_ON_LIMIT_DEFAULTS.JITTER_FRACTION`;
   * `jitterMs: 0` and `jitterFraction: 0` — no jitter.
   */
  readonly jitterFraction?: number;
  /** Clock for the wake-up time (`moveToDelayed` expects an absolute time). */
  readonly now?: () => number;
  /** Source of randomness for the jitter, `[0, 1)`. */
  readonly random?: () => number;
  /**
   * Cap on the total wait since the job was created (`job.timestamp`), ms. Beyond it
   * — `UnrecoverableError`: the job fails with a reason instead of cycling through
   * delayed forever (a closed group `limit: 0` never frees up).
   * Counted from CREATION, that is, it includes the job's intentional `delay`:
   * a job with `delay: 10 min` and a cap of 5 min fails on the very first postponement.
   * Not set by default.
   */
  readonly maxTotalWaitMs?: number;
}

/**
 * The part of a BullMQ job the helper needs: structural rather than `Job` from
 * bullmq — a project may have its own copy of bullmq, and class types of different
 * copies are incompatible.
 */
export interface DelayableJob {
  moveToDelayed(timestamp: number, token?: string): Promise<void>;
  /** The job creation time (BullMQ `job.timestamp`), ms — for `maxTotalWaitMs`. */
  readonly timestamp?: number;
  /**
   * How many times the job started and how many attempts it failed (BullMQ
   * `attemptsStarted`, `attemptsMade`): their difference minus one is the number of
   * postponements already made, the exponent of the exponential delay. No fields —
   * the delay of the first postponement.
   */
  readonly attemptsStarted?: number;
  readonly attemptsMade?: number;
}

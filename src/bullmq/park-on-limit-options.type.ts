import type { DelayOnLimitOptions } from './delay-on-limit-options.type';

/** Options of `acquireOrPark`; defaults in `LINE_DEFAULTS`. */
export interface ParkOnLimitOptions {
  /**
   * BullMQ delay of a parked job: it wakes by itself after this if nothing woke it (a crash between
   * `moveToDelayed` and the park script, a lost entry). An integer from 1 to 2³¹ − 1. Default 600 000.
   */
  readonly safetyDelayMs?: number;
  /**
   * As in `acquireOrDelay`: past this since the job's creation it fails with `UnrecoverableError`
   * instead of parking again. It also caps the safety delay, so the job comes back in time to fail.
   */
  readonly maxTotalWaitMs?: number;
  /** The backoff used when the park script fails after the job was delayed (`acquireOrDelay`'s options). */
  readonly backoff?: DelayOnLimitOptions;
  /** Clock for the delayed timestamp (`moveToDelayed` expects an absolute time). */
  readonly now?: () => number;
}

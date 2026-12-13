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
  /**
   * The backoff (`acquireOrDelay`'s options) used when the park script fails after the job was delayed,
   * for a refused second group of a run, and for a job a full line did not take.
   */
  readonly backoff?: DelayOnLimitOptions;
  /** Clock for the delayed timestamp (`moveToDelayed` expects an absolute time). */
  readonly now?: () => number;
  /**
   * The priority of the job's line entry, BullMQ's convention (an integer from 0 to 2²¹; 0 — none, first;
   * then a lower number first). Default: the job's own `opts.priority`, 0 if it has none.
   */
  readonly priority?: number;
  /**
   * When the group's line already holds `slot.maxLineLength` entries: `false` (the default) — the job is
   * delayed with the `backoff` of `acquireOrDelay` (no attempt spent, no entry) and tries again; `true` —
   * it fails with `UnrecoverableError`.
   */
  readonly failWhenFull?: boolean;
}

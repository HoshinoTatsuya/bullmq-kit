import { deepFreeze } from '../deep-freeze';

/**
 * `acquireOrDelay` defaults. The `retryAfterMs` hint is the WORST
 * case: when the slot frees up if no holder releases or
 * extends it. A holder that finished its work releases the slot earlier, and with extension
 * (`withSlot`) the hint is almost always the full TTL. That is why the delay
 * grows exponentially from `MIN_DELAY_MS`, and the hint is only a cap.
 */
export const DELAY_ON_LIMIT_DEFAULTS = {
  /** Lower bound: a 1 ms hint would turn a refusal into an active→delayed→wait loop. */
  MIN_DELAY_MS: 100,
  /** Upper bound: a waiting job re-checks the slot at least this often. */
  MAX_DELAY_MS: 60_000,
  /** Delay when there is no hint: the group is closed (`limit: 0`) and will not free up by TTL. */
  CLOSED_GROUP_DELAY_MS: 60_000,
  /**
   * Random jitter: jobs postponed until the same expiry would otherwise
   * wake up in the same millisecond, the slot would go to one of them, and the rest
   * would go back to delayed — as a crowd on every release.
   */
  JITTER_MS: 250,
  /** The share of the delay in the jitter spread: `[0, max(JITTER_MS, delay · share))`. */
  JITTER_FRACTION: 0.25,
  /** Cap on the exponent `2ⁿ`: beyond it the delay is held by `maxDelayMs`, and the power does not go to Infinity. */
  MAX_BACKOFF_EXPONENT: 30,
} as const;

deepFreeze(DELAY_ON_LIMIT_DEFAULTS);

import { deepFreeze } from '../deep-freeze';

/** Rhythm and margin of slot holding in `withSlot`. */
export const WITH_SLOT = {
  /** The fraction of the slot TTL between extensions: three attempts to extend while the slot is alive. */
  HEARTBEAT_FRACTION: 3,
  /**
   * The margin before the TTL expires at which the work is aborted: `ttlMs / 10`.
   * The TTL in Redis is counted from the EXECUTION of the extension, which is no earlier than its
   * sending, so "sending of the last confirmed one + ttl" is the
   * earliest moment the slot can go to someone else. The margin covers
   * timer lateness when the event loop is busy.
   */
  LOSS_MARGIN_FRACTION: 10,
  /**
   * Cap on `ttlMs`: the Node timer limit (2^31 − 1 ms, ~24.8 days). Node silently replaces
   * a larger value with 1 ms (TimeoutOverflowWarning) — extensions would run
   * continuously, and the loss deadline would fire right away.
   */
  MAX_TTL_MS: 2_147_483_647,
  /** Safety re-check of a slot waiter, ms (`acquireWaiting`, `pollMs`). */
  WAIT_POLL_MS: 1_000,
  /**
   * A waiter registration lives this many re-checks: a dead waiter
   * is removed from the queue after three missed ones instead of holding it forever.
   */
  WAITER_TTL_POLLS: 3,
} as const;

deepFreeze(WITH_SLOT);

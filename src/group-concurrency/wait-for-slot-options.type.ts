/** Waiting for a slot (`acquireWaiting`, `withSlot(..., { waitMs })`). */
export interface WaitForSlotOptions {
  /** How long to wait for a slot, ms (0 — one attempt). If not obtained, the outcome is `limit`. */
  readonly timeoutMs: number;
  /** Cancels the wait: outcome `limit`, leaves the waiter queue immediately. */
  readonly signal?: AbortSignal;
  /**
   * Safety re-check, ms (1 000 by default): a slot freed by
   * TTL (the holder died) or removed by `clear` publishes nothing, and the waiter
   * learns about it through the re-check. The registration in the queue lives 3 such intervals.
   */
  readonly pollMs?: number;
}

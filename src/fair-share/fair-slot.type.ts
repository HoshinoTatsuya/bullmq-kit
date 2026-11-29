/** Acquiring a pool slot by a group. */
export interface FairSlot {
  /** Pool cap (an integer > 0): shared by all groups. */
  readonly poolLimit: number;
  /** Slot TTL, ms — the time for the slot to come back after the holder dies, as in `GroupConcurrency`. */
  readonly ttlMs: number;
  /** Group weight (a number > 0, 1 by default): the share is `cap · weight / Σ weights of active`. */
  readonly weight?: number;
  /**
   * How long the group counts as waiting after a refusal, ms (60 000 by default).
   * No less than the retry interval of its jobs (`maxDelayMs` of `acquireOrDelay`):
   * otherwise it "disappears" between retries, and a large group takes the whole pool.
   */
  readonly waitTtlMs?: number;
}

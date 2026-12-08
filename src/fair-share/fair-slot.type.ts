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
  /**
   * How many of the group's jobs wait for a slot, this one included (an integer ≥ 1; not known by
   * default). A waiting group stays waiting after a grant while it is below its share, so that a
   * larger group does not fill the pool behind its first slot; `pending: 1` says this was its last
   * job, so it stops blocking others at once instead of after `waitTtlMs`. `pending` above 1 on a
   * grant below the share makes the group waiting (for `waitTtlMs`) even if it was never refused:
   * otherwise a group that got its first slots from a pool with room does not count as wanting more.
   */
  readonly pending?: number;
}

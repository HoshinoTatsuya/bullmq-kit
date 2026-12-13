/** One group's line, from `GroupConcurrency.line`. */
export interface LineSnapshot {
  /** Parked and woken entries. */
  readonly length: number;
  /** Entries a free slot may go to now: `min(length, max(0, free))`. */
  readonly entitled: number;
  /** Entries woken and not yet back (their job is on its way to a worker). */
  readonly inTransit: number;
  /** `limit − live holders` by the last limit a claim or park saw; `null` if none was seen. */
  readonly free: number | null;
  /**
   * How long the OLDEST entry has been in the line, ms, whatever its priority (with priorities it is not
   * always the next one handed a slot); `null` for an empty line.
   */
  readonly oldestAgeMs: number | null;
  /** Whether the group is paused (no slot is handed to the line until it is resumed). */
  readonly paused: boolean;
}

/**
 * Totals over the lines of one prefix, from `GroupConcurrency.lineSummary`. No per-group values: group
 * names are external input, and a label per group would grow a metrics registry without bound.
 */
export interface LineSummary {
  /** Groups that have a line (the index size). */
  readonly groups: number;
  /** Groups read for the totals below; less than `groups` when `maxGroups` capped the read. */
  readonly sampled: number;
  /** Entries in the lines read. */
  readonly parked: number;
  /** Woken entries not yet back. */
  readonly inTransit: number;
  /**
   * Age of the oldest ENTRY of all lines of the prefix, ms (exact in every call, not only over the sample),
   * whatever its priority; `null` if no line has an entry.
   */
  readonly oldestAgeMs: number | null;
  /** The longest line read. */
  readonly longest: number;
  /** Groups of the prefix paused now (all of them, not a sample; with or without a line). */
  readonly pausedGroups: number;
  /**
   * How long the oldest live pause of the prefix has lasted, ms; `null` if no group is paused. A pause
   * nobody ended keeps growing here: alert on it, a forgotten pause stops a tenant without an error.
   */
  readonly oldestPauseAgeMs: number | null;
}

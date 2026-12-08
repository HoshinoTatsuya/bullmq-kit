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
   * Age of the oldest head of ALL lines of the prefix, ms (exact in every call, not only over the sample);
   * `null` if no line has an entry.
   */
  readonly oldestAgeMs: number | null;
  /** The longest line read. */
  readonly longest: number;
}

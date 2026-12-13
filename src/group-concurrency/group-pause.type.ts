/**
 * A paused group, from `GroupConcurrency.pause`, `paused` and `pausedGroups`. Times are Redis server time
 * (epoch ms), the clock every deadline of the package uses.
 */
export interface GroupPause {
  readonly group: string;
  /** When the pause began; pausing a paused group again keeps it. */
  readonly since: number;
  /** When the pause ends by itself; `null` — it does not: only `resume` ends it. */
  readonly until: number | null;
}

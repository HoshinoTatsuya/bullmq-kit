/**
 * What `GroupConcurrencyOptions.onGroupEvent` reports, per group:
 * - `paused`: this instance paused the group (`until` — when the pause ends by itself, `null` — never);
 * - `resumed`: this instance resumed it (`expired: false`), or found its pause over by time and removed it
 *   (`expired: true`: `pausedGroups`, `lineSummary` and `sweepLines` do that, so with a `LineSweeper` or a
 *   metrics scrape running, the end of a pause is reported within one period, once, by one instance).
 */
export type GroupEvent =
  | { readonly kind: 'paused'; readonly until: number | null }
  | { readonly kind: 'resumed'; readonly expired: boolean };

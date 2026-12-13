import type { ClaimOutcome } from './claim-outcome.type';

/** The result of `GroupConcurrency.claim`: as `acquireDetailed`, plus the caller's place on a refusal. */
export interface ClaimResult {
  /** As for `acquire`, plus `full`: refused, and the capped line had no room for the caller's entry. */
  readonly outcome: ClaimOutcome;
  /** As for `acquireDetailed`: on a refusal, when a slot frees up by TTL or the pause ends; else `null`. */
  readonly retryAfterMs: number | null;
  /**
   * On a refusal: the caller's place in the hand-off order, 0-based; a caller that is not in the line
   * gets the place it stands at now if it entered, or would stand at (behind every entry of its priority
   * or a higher one; without an entry, the end of the line). Otherwise `null`.
   */
  readonly position: number | null;
  /**
   * On `limit` or `paused` with a `LineEntry`: the order key of the caller's entry, for `park` and
   * `unpark`; kept while the entry stays in the line. Otherwise (and on `full`) `null`.
   */
  readonly seq: number | null;
}

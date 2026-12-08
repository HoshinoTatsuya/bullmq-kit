import type { AcquireResult } from './acquire-result.type';

/** The result of `GroupConcurrency.claim`: as `acquireDetailed`, plus the caller's place on a refusal. */
export interface ClaimResult extends AcquireResult {
  /**
   * On `limit`: the caller's place in the line, 0-based; a caller that is not in the line gets the line's
   * length (where it stands now if it entered, or would stand). Otherwise `null`.
   */
  readonly position: number | null;
  /**
   * On `limit` with a `LineEntry`: the order key of the caller's entry, for `park` and `unpark`; kept
   * while the entry stays in the line. Otherwise `null`.
   */
  readonly seq: number | null;
}

import type { AcquireOutcome } from './acquire-outcome.type';

/**
 * An acquire outcome with a hint on when to retry. `retryAfterMs` only with
 * `limit`: in how many ms a slot frees up BY the holders' TTL if nobody
 * releases theirs earlier (Redis server time). This is an upper bound on the wait, not
 * the exact moment: a holder that finished its work releases the slot before the TTL.
 * `null` — no hint: the outcome is not `limit`, or the group is closed (`limit: 0`) and
 * will never free up by TTL.
 */
export interface AcquireResult {
  readonly outcome: AcquireOutcome;
  readonly retryAfterMs: number | null;
  /**
   * The hint is EXACT (the `GroupRateLimit` rate: a token will be there exactly after that long), not
   * the worst case: `acquireOrDelay` postpones by it, not exponentially.
   */
  readonly exact?: boolean;
}

/** A group and its cap for acquiring several groups at once. */
export interface GroupLimit {
  readonly group: string;
  /** An integer ≥ 0 or `Infinity`, as for `acquire`. */
  readonly limit: number;
}

/**
 * The outcome of acquiring several groups (all or nothing). `outcome`: `limit` — at least one
 * group hit its cap, NOTHING was taken; `acquired` — at least one new slot was taken;
 * `held` — the holder already held slots in all groups (extended).
 * `retryAfterMs` on `limit` is the maximum over the groups that hit the cap (all of them must
 * free up), `null` — one of them is closed. `blockedBy` — the groups that hit the cap.
 */
export interface AcquireManyResult extends AcquireResult {
  readonly blockedBy: readonly string[];
}

/** A live holder of a group and its remaining TTL by Redis server time. */
export interface GroupHolder {
  readonly holder: string;
  readonly expiresInMs: number;
}

import type { AcquireOutcome } from './acquire-outcome.type';

/**
 * An acquire outcome with a hint on when to retry. `retryAfterMs` only with a refusal:
 * on `limit` — in how many ms a slot frees up BY the holders' TTL if nobody
 * releases theirs earlier (Redis server time). This is an upper bound on the wait, not
 * the exact moment: a holder that finished its work releases the slot before the TTL.
 * On `paused` — when the pause ends by itself.
 * `null` — no hint: the outcome admits, the group is closed (`limit: 0`) and
 * will never free up by TTL, or the pause has no end.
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
 * The outcome of acquiring several groups (all or nothing). `outcome`: `paused` — at least one group
 * is paused, `limit` — none is paused and at least one hit its cap; either way NOTHING was taken;
 * `acquired` — at least one new slot was taken; `held` — the holder already held slots in all groups
 * (extended). `retryAfterMs` on a refusal is the maximum over the refusing groups (all of them must
 * free up), `null` — one of them is closed or paused without an end. `blockedBy` — the refusing groups
 * (paused or at the cap).
 */
export interface AcquireManyResult extends AcquireResult {
  readonly blockedBy: readonly string[];
}

/** A live holder of a group and its remaining TTL by Redis server time. */
export interface GroupHolder {
  readonly holder: string;
  readonly expiresInMs: number;
}

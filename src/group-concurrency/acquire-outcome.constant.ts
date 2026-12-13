import { deepFreeze } from '../deep-freeze';

/**
 * Group slot acquire outcomes as values rather than strings at the caller (`acquired` and `held` admit,
 * every other value refuses: check with `isAdmitted`, not with `=== ACQUIRE_OUTCOME.limit`):
 * projects' hardcode gates forbid comparing with a literal (`outcome ===
 * 'limit'`), and a copy of these strings in every project is a second vocabulary of the same
 * quantity. The outcome type is derived from here too.
 */
export const ACQUIRE_OUTCOME = {
  /** A new slot was taken. */
  acquired: 'acquired',
  /** The holder already holds the slot (`acquire` extended it, `reserve` left it untouched). */
  held: 'held',
  /** The cap is reached. */
  limit: 'limit',
  /**
   * The group is paused (`pause`): no new slot by any path until `resume` or the end of the pause. A
   * refusal like `limit`, but not a full group: nothing frees up by itself unless the pause has an end.
   */
  paused: 'paused',
  /**
   * Only from `claim` with an entry: the group's line already holds `maxLineLength` entries, so the caller
   * was refused AND did not enter the line (`acquireOrPark` then delays the job with backoff, or fails it).
   */
  full: 'full',
} as const;

deepFreeze(ACQUIRE_OUTCOME);

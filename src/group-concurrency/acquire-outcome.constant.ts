import { deepFreeze } from '../deep-freeze';

/**
 * Group slot acquire outcomes as values rather than strings at the caller:
 * projects' hardcode gates forbid comparing with a literal (`outcome ===
 * 'limit'`), and a copy of these strings in every project is a second vocabulary of the same
 * quantity. The outcome type is derived from here too.
 */
export const ACQUIRE_OUTCOME = {
  /** A new slot was taken. */
  acquired: 'acquired',
  /** The holder already holds the slot (`acquire` extended it, `reserve` left it untouched). */
  held: 'held',
  /** The cap is reached — the only refusal. */
  limit: 'limit',
} as const;

deepFreeze(ACQUIRE_OUTCOME);

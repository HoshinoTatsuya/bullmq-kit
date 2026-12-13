import type { ACQUIRE_OUTCOME } from './acquire-outcome.constant';

/**
 * A group slot acquire outcome: `acquired`, `held`, `limit` or `paused`. Not a `boolean`: "already holds"
 * and "took a new one" differ in metrics, and the refusals differ in what to do next — `limit` frees up
 * when a holder leaves, `paused` only with `resume` or the end of the pause. A Redis error is an
 * exception, not a refusal: "could not ask" and "not allowed" are different answers, and the caller
 * chooses the refusal policy. There are two refusals since 0.13: test admission with `isAdmitted`, not
 * with `outcome === ACQUIRE_OUTCOME.limit` (that check treats `paused` as a slot).
 */
export type AcquireOutcome = Exclude<
  (typeof ACQUIRE_OUTCOME)[keyof typeof ACQUIRE_OUTCOME],
  typeof ACQUIRE_OUTCOME.full
>;

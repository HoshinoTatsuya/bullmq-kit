import type { ACQUIRE_OUTCOME } from './acquire-outcome.constant';

/**
 * A group slot acquire outcome. Three answers, not a `boolean`: "already holds" and "took
 * a new one" differ in metrics, and "cap" is the only refusal (a Redis
 * error is an exception, not `false`: "could not ask" and "not allowed" are
 * different answers, and the caller chooses the refusal policy).
 */
export type AcquireOutcome = (typeof ACQUIRE_OUTCOME)[keyof typeof ACQUIRE_OUTCOME];

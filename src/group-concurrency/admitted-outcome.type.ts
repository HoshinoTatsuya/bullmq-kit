import type { ACQUIRE_OUTCOME } from './acquire-outcome.constant';

/** The outcomes that give the caller a slot: a new one (`acquired`) or the one it already held (`held`). */
export type AdmittedOutcome = typeof ACQUIRE_OUTCOME.acquired | typeof ACQUIRE_OUTCOME.held;

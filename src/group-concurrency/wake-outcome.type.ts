import type { WAKE_OUTCOME } from './wake-outcome.constant';

/** The outcome of one wake attempt: a value of `WAKE_OUTCOME`. */
export type WakeOutcome = (typeof WAKE_OUTCOME)[keyof typeof WAKE_OUTCOME];

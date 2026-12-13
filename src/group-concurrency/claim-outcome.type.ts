import type { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import type { AcquireOutcome } from './acquire-outcome.type';

/** The outcome of `claim`: an acquire outcome, or `full` — refused and not entered into a capped line. */
export type ClaimOutcome = AcquireOutcome | typeof ACQUIRE_OUTCOME.full;

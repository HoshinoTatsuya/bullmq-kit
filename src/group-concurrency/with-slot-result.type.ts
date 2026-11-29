import type { ACQUIRE_OUTCOME } from './acquire-outcome.constant';

/** The result of `withSlot`: the work ran in the slot, or the cap is reached (the work did not start). */
export type WithSlotResult<T> =
  | {
      readonly outcome: typeof ACQUIRE_OUTCOME.acquired | typeof ACQUIRE_OUTCOME.held;
      readonly value: T;
    }
  | { readonly outcome: typeof ACQUIRE_OUTCOME.limit; readonly retryAfterMs: number | null };

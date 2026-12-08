import type { WakeOutcome } from './wake-outcome.type';

/**
 * What `LineOptions.onLineEvent` reports, per group:
 * - `parked`: a refused `claim` entered the line (or kept its entry) at `position` (0-based);
 * - `wake`: a wake attempt finished with `outcome`;
 * - `wake-failed`: the waker (or the follow-up `unpark`) threw; the entry is woken again after
 *   `promoteRetryMs`;
 * - `park-failed`: the park script failed after the job had already been delayed (`acquireOrPark` then
 *   sets a backoff delay instead);
 * - `expired`: entries whose deadline passed were removed (a woken job that did not take its slot within
 *   `claimWindowMs`, or a parked job that never came back).
 */
export type LineEvent =
  | { readonly kind: 'parked'; readonly position: number }
  | { readonly kind: 'wake'; readonly outcome: WakeOutcome }
  | { readonly kind: 'wake-failed'; readonly error: unknown }
  | { readonly kind: 'park-failed'; readonly error: unknown }
  | { readonly kind: 'expired'; readonly count: number };

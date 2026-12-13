import type { WakeOutcome } from './wake-outcome.type';

/**
 * What `LineOptions.onLineEvent` reports, per group:
 * - `parked`: a refused `claim` entered the line (or kept its entry) at `position` (0-based);
 * - `wake`: a wake attempt finished with `outcome`;
 * - `wake-failed`: the waker threw or did not answer within `promoteRetryMs`, or a follow-up script
 *   failed; the entry is woken again after `promoteRetryMs`;
 * - `moved`: a job entered this group's line while its ticket had an entry in group `from`; that entry
 *   was removed (a job waits in one line at a time);
 * - `park-failed`: the park script failed after the job had already been delayed (`acquireOrPark` then
 *   sets a backoff delay instead);
 * - `expired`: entries whose deadline passed were removed (a woken job that did not take its slot within
 *   `claimWindowMs`, or a parked job that never came back);
 * - `full`: a refused `claim` did not enter the line, which already holds `maxLineLength` entries
 *   (`length` — the line's length then).
 */
export type LineEvent =
  | { readonly kind: 'parked'; readonly position: number }
  | { readonly kind: 'wake'; readonly outcome: WakeOutcome }
  | { readonly kind: 'wake-failed'; readonly error: unknown }
  | { readonly kind: 'moved'; readonly from: string }
  | { readonly kind: 'park-failed'; readonly error: unknown }
  | { readonly kind: 'expired'; readonly count: number }
  | { readonly kind: 'full'; readonly length: number; readonly maxLineLength: number };

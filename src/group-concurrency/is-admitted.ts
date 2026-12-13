import { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import type { AdmittedOutcome } from './admitted-outcome.type';

/**
 * Whether an outcome — or a result carrying one (`withSlot`, `acquireDetailed`, `claim`, …) — gives the
 * caller a slot (`acquired` or `held`). Every other outcome is a refusal — `limit`, `paused`, and `full`
 * from `claim` — and the work must not start. Use it instead of `outcome === ACQUIRE_OUTCOME.limit`: that
 * check reads `paused` as a slot. Passing the result narrows it (`result.value` after `isAdmitted(result)`).
 */
export function isAdmitted<R extends { readonly outcome: string }>(
  result: R,
): result is Extract<R, { readonly outcome: AdmittedOutcome }>;
export function isAdmitted(outcome: string): outcome is AdmittedOutcome;
export function isAdmitted(value: string | { readonly outcome: string }): boolean {
  const outcome = typeof value === 'string' ? value : value.outcome;
  return outcome === ACQUIRE_OUTCOME.acquired || outcome === ACQUIRE_OUTCOME.held;
}

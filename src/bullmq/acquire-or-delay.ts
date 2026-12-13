import { DelayedError, UnrecoverableError } from 'bullmq';

import { ACQUIRE_OUTCOME } from '../group-concurrency/acquire-outcome.constant';
import type { AcquireResult } from '../group-concurrency/acquire-result.type';
import type { AdmittedOutcome } from '../group-concurrency/admitted-outcome.type';
import { isAdmitted } from '../group-concurrency/is-admitted';
import { DELAY_ON_LIMIT_DEFAULTS } from './delay-on-limit.constant';
import type { DelayableJob, DelayOnLimitOptions } from './delay-on-limit-options.type';

/**
 * Slot acquisition in a BullMQ Worker processor: on a refusal (`limit`, or `paused`: the group is paused)
 * the job goes to delayed — not to failed and without spending an attempt (`moveToDelayed` + `DelayedError`: the Worker
 * treats this error as expected and does not count attempts).
 *
 * The delay is exponential from `minDelayMs` by the number of postponements this job
 * has already had (`attemptsStarted − attemptsMade − 1`), capped by `maxDelayMs` and
 * by the `retryAfterMs` hint. The hint is the WORST case ("frees up if
 * all holders stop extending"): with extension (`withSlot`) it is almost
 * always the full slot TTL, while slots free up earlier. Previously
 * the delay equalled the hint, and every job that hit the cap waited ~the slot TTL
 * (measured: hint p50 30 s with an actual wait p50 of 0.56 s).
 *
 * Every postponement is a new job start: `attemptsStarted` grows, and the
 * Worker's `maxStartedAttempts` counts postponements on a par with starts. Set it
 * with headroom for them or do not set it.
 *
 * ```ts
 * new Worker(name, async (job, token) => {
 *   await acquireOrDelay(job, token, () => slots.acquireDetailed(group, job.id as string, slot));
 *   try { ... } finally { await slots.release(group, job.id as string); }
 * });
 * ```
 *
 * `token` is the processor's second argument: BullMQ uses it to check that the job
 * is still held by this worker. A `moveToDelayed` refusal (lock lost) is rethrown
 * as is — it is not a cap refusal.
 *
 * Accepts any acquire with a hint: `acquireDetailed`, `reserveDetailed`,
 * `acquireMany`. Returns the success outcome (`acquired` or `held`).
 */
export async function acquireOrDelay(
  job: DelayableJob,
  token: string | undefined,
  acquire: () => Promise<AcquireResult>,
  options: DelayOnLimitOptions = {},
): Promise<AdmittedOutcome> {
  if (typeof token !== 'string' || token === '') {
    // Without a token BullMQ substitutes '0' and moveToDelayed passes without a lock check:
    // a job already taken by another worker would be postponed again by this one.
    throw new Error('acquireOrDelay: token is empty — pass the second argument of the Worker processor');
  }
  const delay = delayResolver(options);
  // The same clamp and jitter, but with an exponent at which the exponential is no less than the hint.
  const exactDelay = (hint: number) => delay(hint, DELAY_ON_LIMIT_DEFAULTS.MAX_BACKOFF_EXPONENT);
  const maxWait = options.maxTotalWaitMs;
  if (maxWait !== undefined && (!Number.isInteger(maxWait) || maxWait <= 0)) {
    throw new Error(`maxTotalWaitMs must be an integer greater than zero, got ${maxWait}`);
  }
  const result = await acquire();
  if (isAdmitted(result.outcome)) {
    return result.outcome;
  }
  const now = (options.now ?? Date.now)();
  if (maxWait !== undefined) {
    if (job.timestamp === undefined) {
      // "We do not know how long it has waited" is no reason to wait forever and no reason to fail silently.
      throw new Error(
        'maxTotalWaitMs is set, but the job has no timestamp — the total wait cannot be computed',
      );
    }
    if (now - job.timestamp >= maxWait) {
      throw new UnrecoverableError(
        `${result.outcome === ACQUIRE_OUTCOME.paused ? 'the group is paused' : 'the slot did not free up'} within ${maxWait} ms of the job's creation — the wait cap (maxTotalWaitMs)`,
      );
    }
  }
  const delaysSoFar = Math.max(0, (job.attemptsStarted ?? 1) - (job.attemptsMade ?? 0) - 1);
  // An exact hint (rate) — wait exactly that long: the exponential would wake up before the token appears.
  const wait =
    result.exact === true && result.retryAfterMs !== null
      ? exactDelay(result.retryAfterMs)
      : delay(result.retryAfterMs, delaysSoFar);
  await job.moveToDelayed(now + wait, token);
  throw new DelayedError();
}

/**
 * Delay of the `n`-th postponement: `minDelayMs · 2ⁿ`, no more than the cap — the lesser of
 * `maxDelayMs` and the hint (or the closed-group delay), no less than
 * `minDelayMs`; plus jitter `[0, max(jitterMs, delay · jitterFraction))` — the spread grows
 * with the delay, otherwise the jobs of one wave would wake up in a crowd. The options
 * are checked BEFORE the acquire: an invalid option discovered afterwards would leave the
 * job in active with an exception instead of in delayed.
 */
export function delayResolver(
  options: DelayOnLimitOptions = {},
): (retryAfterMs: number | null, delaysSoFar?: number) => number {
  const min = nonNegativeInteger('minDelayMs', options.minDelayMs ?? DELAY_ON_LIMIT_DEFAULTS.MIN_DELAY_MS);
  const max = nonNegativeInteger('maxDelayMs', options.maxDelayMs ?? DELAY_ON_LIMIT_DEFAULTS.MAX_DELAY_MS);
  const closed = nonNegativeInteger(
    'closedGroupDelayMs',
    options.closedGroupDelayMs ?? DELAY_ON_LIMIT_DEFAULTS.CLOSED_GROUP_DELAY_MS,
  );
  const jitter = nonNegativeInteger('jitterMs', options.jitterMs ?? DELAY_ON_LIMIT_DEFAULTS.JITTER_MS);
  const fraction = options.jitterFraction ?? DELAY_ON_LIMIT_DEFAULTS.JITTER_FRACTION;
  if (!(fraction >= 0 && fraction <= 1)) {
    throw new Error(`jitterFraction must be a number from 0 to 1, got ${fraction}`);
  }
  if (min > max) {
    throw new Error(`minDelayMs (${min}) is greater than maxDelayMs (${max})`);
  }
  const random = options.random ?? Math.random;
  return (retryAfterMs, delaysSoFar = 0) => {
    const ceiling = Math.min(max, retryAfterMs ?? closed);
    const backoff =
      min * 2 ** Math.min(Math.max(0, delaysSoFar), DELAY_ON_LIMIT_DEFAULTS.MAX_BACKOFF_EXPONENT);
    const base = Math.max(min, Math.min(ceiling, backoff));
    const spread = Math.max(jitter, Math.floor(base * fraction));
    return base + Math.floor(random() * spread);
  };
}

function nonNegativeInteger(name: string, value: number): number {
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be an integer ≥ 0, got ${value}`);
  }
  return value;
}

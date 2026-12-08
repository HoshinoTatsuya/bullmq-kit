import { DelayedError, UnrecoverableError } from 'bullmq';

import { ACQUIRE_OUTCOME } from '../group-concurrency/acquire-outcome.constant';
import type { AcquireOutcome } from '../group-concurrency/acquire-outcome.type';
import { LINE_DEFAULTS } from '../group-concurrency/line-defaults.constant';
import { delayResolver } from './acquire-or-delay';
import { assertTimerMs } from './assert-timer-ms';
import { encodeParkTicket } from './encode-park-ticket';
import type { ParkOnLimitOptions } from './park-on-limit-options.type';
import type { ParkRequest } from './park-request.type';
import type { ParkableJob } from './parkable-job.type';

/**
 * Slot acquisition in a BullMQ Worker processor with PARKING: on `limit` the job leaves the worker and
 * waits in its group's FIFO line, and a release hands the slot to the oldest parked job by promoting it.
 * The alternative to `acquireOrDelay`'s "take, then delay" loop: a job at the limit is fetched once (plus
 * once per safety wake) instead of once per backoff round, and jobs of one group take slots in the order
 * they were refused.
 *
 * Steps:
 * 1. `slots.claim(..., { ticket, safetyDelayMs })`: admitted — return `acquired`/`held`; refused — the job
 *    enters the line in the same script (keeping its place if it is already there);
 * 2. `job.moveToDelayed(now + safetyDelayMs, token)`: the job releases its lock and its Worker slot and
 *    becomes promotable;
 * 3. `slots.park(...)`: confirms the entry and re-checks capacity, so a slot that freed meanwhile wakes
 *    the job at once (a wake between steps 1 and 2 found the job still active and left the entry);
 * 4. BullMQ's `DelayedError` is thrown: the Worker treats it as expected and spends no attempt.
 *
 * A worker that dies between any two steps leaves either an active job (BullMQ's stalled check returns
 * it, and its entry keeps its place) or a delayed job with an entry (the line wakes it). The safety delay
 * heals only a lost entry (a failover, an entry whose claim window ended). If step 3 fails (Redis error on
 * the group side), the job's delay is changed to the `acquireOrDelay` backoff (best effort).
 *
 * Returns `acquired` or `held`; work in the slot with `slots.withAcquiredSlot(group, holder, ttlMs, …)`,
 * which releases in `finally` (a plain `withSlot` would answer `held` and not release). Every park is a
 * new start of the job (`attemptsStarted`), as every delay of `acquireOrDelay` is.
 */
export async function acquireOrPark(
  job: ParkableJob,
  token: string | undefined,
  request: ParkRequest,
  options: ParkOnLimitOptions = {},
): Promise<AcquireOutcome> {
  if (typeof token !== 'string' || token === '') {
    // Without a token BullMQ substitutes '0' and moveToDelayed passes without a lock check:
    // a job already taken by another worker would be delayed and parked again by this one.
    throw new Error('acquireOrPark: token is empty — pass the second argument of the Worker processor');
  }
  const { slots, group, holder, slot } = request;
  if (!slots.hasLine) {
    throw new Error(
      'acquireOrPark: the GroupConcurrency has no `line` option (use bullmqWaker for the queue)',
    );
  }
  const safetyDelayMs = options.safetyDelayMs ?? LINE_DEFAULTS.SAFETY_DELAY_MS;
  if (!Number.isInteger(safetyDelayMs) || safetyDelayMs <= 0) {
    throw new Error(`safetyDelayMs must be an integer greater than zero, got ${safetyDelayMs}`);
  }
  assertTimerMs('safetyDelayMs', safetyDelayMs);
  const maxWait = options.maxTotalWaitMs;
  if (maxWait !== undefined) {
    if (!Number.isInteger(maxWait) || maxWait <= 0) {
      throw new Error(`maxTotalWaitMs must be an integer greater than zero, got ${maxWait}`);
    }
    if (job.timestamp === undefined) {
      // "We do not know how long it has waited" is no reason to wait forever and no reason to fail silently.
      throw new Error(
        'maxTotalWaitMs is set, but the job has no timestamp — the total wait cannot be computed',
      );
    }
  }
  // Validated before the claim: an invalid option found afterwards would leave the job active with an exception.
  const backoff = delayResolver(options.backoff);
  const ticket = encodeParkTicket(job.queueQualifiedName, job.id ?? '');
  const now = (options.now ?? Date.now)();
  // Come back no later than the wait cap, to fail with a reason instead of waiting out the safety delay.
  const left = maxWait === undefined ? safetyDelayMs : (job.timestamp as number) + maxWait - now;
  const wakeInMs = Math.max(1, Math.min(safetyDelayMs, left));
  const result = await slots.claim(group, holder, slot, { ticket, safetyDelayMs: wakeInMs });
  if (result.outcome !== ACQUIRE_OUTCOME.limit) {
    return result.outcome;
  }
  const seq = result.seq;
  if (seq === null) {
    throw new Error('acquireOrPark: the refused claim returned no line entry');
  }
  if (left <= 0) {
    // The job will not come back: its entry must not hold the line until its deadline.
    await slots.unpark(group, holder, seq).catch(() => undefined);
    throw new UnrecoverableError(
      `the slot did not free up within ${maxWait} ms of the job's creation — the wait cap (maxTotalWaitMs)`,
    );
  }
  await job.moveToDelayed(now + wakeInMs, token);
  try {
    await slots.park(group, holder, { seq, limit: slot.limit, safetyDelayMs: wakeInMs });
  } catch {
    // Reported by `park` as `park-failed`. The job is delayed by the safety delay and its entry was entered
    // by the claim; bring it back with the backoff of acquireOrDelay as well (`changeDelay` needs no lock
    // for a delayed job), whichever comes first.
    const delaysSoFar = Math.max(0, (job.attemptsStarted ?? 1) - (job.attemptsMade ?? 0) - 1);
    await job.changeDelay(backoff(result.retryAfterMs, delaysSoFar)).catch(() => undefined);
  }
  throw new DelayedError();
}

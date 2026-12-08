import { deepFreeze } from '../deep-freeze';

/**
 * What a wake attempt of a parked entry found (`LineOptions.wake`), as values rather than strings at
 * the call site: hardcode gates forbid comparing with a literal, and the type is derived from here.
 */
export const WAKE_OUTCOME = {
  /** The job was moved to `wait` (or `prioritized`/`paused`): it will be fetched and take its slot. */
  woken: 'woken',
  /** The job is already on its way (waiting, active, a parallel wake): the entry stays. */
  inTransit: 'in-transit',
  /** The job no longer exists or has finished: the entry leaves the line and the next one is woken. */
  gone: 'gone',
  /** This process cannot wake the ticket (its waker does not know the queue): another process will. */
  unwoken: 'unwoken',
} as const;

deepFreeze(WAKE_OUTCOME);

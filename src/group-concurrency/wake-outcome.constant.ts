import { deepFreeze } from '../deep-freeze';

/**
 * What a wake attempt of a parked entry found (`LineOptions.wake`), as values rather than strings at
 * the call site: hardcode gates forbid comparing with a literal, and the type is derived from here.
 */
export const WAKE_OUTCOME = {
  /** The job was moved to `wait` (or `prioritized`/`paused`): it will be fetched and take its slot. */
  woken: 'woken',
  /**
   * The job is already on its way (waiting, prioritized, active, a parallel wake): the entry stays, and
   * its claim window is renewed — a job deep in a shared wait list keeps its place however long it waits.
   */
  inTransit: 'in-transit',
  /**
   * A confirmed entry's job is delayed by something other than its line (a retry backoff, a delay by its
   * own code): it is left there, and the entry is not renewed (it keeps its place until its claim window
   * ends, so a retry that comes back in time still takes its slot).
   */
  away: 'away',
  /** The job no longer exists or has finished: the entry leaves the line and the next one is woken. */
  gone: 'gone',
  /** This process cannot wake the ticket (its waker does not know the queue): another process will. */
  unwoken: 'unwoken',
} as const;

deepFreeze(WAKE_OUTCOME);

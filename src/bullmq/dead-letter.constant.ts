import { deepFreeze } from '../deep-freeze';

/** Dead-letter queue settings. */
export const DEAD_LETTER = {
  /**
   * Opts of the original job that are carried over to the retry. The others are not:
   * `repeat` would set up the schedule anew, `delay` would postpone the retry by the original
   * delay, `jobId`/`parent`/`deduplication` are set by the retry explicitly or
   * make no sense outside the original tree.
   */
  RETRY_OPTS: ['attempts', 'backoff', 'priority', 'removeOnComplete', 'removeOnFail', 'lifo'],
} as const;

deepFreeze(DEAD_LETTER);

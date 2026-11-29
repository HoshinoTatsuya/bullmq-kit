import { deepFreeze } from '../deep-freeze';

/**
 * The indexes the inspector counts, in the order of the script's KEYS: the script reads the first four
 * in place (`wait` — the tail, `active` — locks, `delayed` — the first
 * score), so the order is part of the script contract.
 */
export const INSPECT_STATUSES = [
  'wait',
  'active',
  'paused',
  'delayed',
  'prioritized',
  'waiting-children',
  'completed',
  'failed',
] as const;

deepFreeze(INSPECT_STATUSES);

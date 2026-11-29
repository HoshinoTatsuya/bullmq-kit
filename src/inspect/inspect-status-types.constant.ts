import { deepFreeze } from '../deep-freeze';
import type { INSPECT_STATUSES } from './inspect-statuses.constant';

/** The Redis type of each `INSPECT_STATUSES` index (in the same order): a key of another type is not read. */
export const INSPECT_STATUS_TYPES: Readonly<Record<(typeof INSPECT_STATUSES)[number], 'list' | 'zset'>> = {
  wait: 'list',
  active: 'list',
  paused: 'list',
  delayed: 'zset',
  prioritized: 'zset',
  'waiting-children': 'zset',
  completed: 'zset',
  failed: 'zset',
};

deepFreeze(INSPECT_STATUS_TYPES);

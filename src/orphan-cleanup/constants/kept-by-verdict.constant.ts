import { deepFreeze } from '../../deep-freeze';
import type { CleanupKept } from '../types/cleanup-report.type';
import { ORPHAN_VERDICT as V } from './orphan-verdict.constant';

/**
 * The "not deleted" reason by the check script reply — one vocabulary both for the count
 * (`kept`) and for the key sample (`keptKeys`). A reply outside the vocabulary is `errors`:
 * "could not determine" means neither "deleted" nor "alive".
 */
export const KEPT_BY_VERDICT: Readonly<Record<number, keyof CleanupKept>> = {
  [V.alive]: 'alive',
  [V.locked]: 'locked',
  [V.young]: 'young',
  [V.unknownAge]: 'unknownAge',
  [V.notHash]: 'notHash',
  [V.unverifiable]: 'unverifiable',
  [V.untimestamped]: 'untimestamped',
  [V.notJob]: 'notJob',
  [V.nested]: 'nested',
};

deepFreeze(KEPT_BY_VERDICT);

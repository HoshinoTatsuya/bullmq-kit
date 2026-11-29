/**
 * The SCAN position at which a run stopped on a cap: the page cursor and the KEYS
 * of this page already looked at. A cursor alone is not enough: a page with more hashes than
 * `maxJobsPerRun` would start from the beginning every run, and the tail of the page would never
 * be looked at. A count of looked-at keys instead of the keys is not enough either:
 * deleted orphans shift the page, and skipping "the first N" would jump over
 * keys not yet looked at. No more than `scanCount` keys per node and queue.
 */
export interface CursorState {
  readonly cursor: string;
  readonly done: readonly string[];
}

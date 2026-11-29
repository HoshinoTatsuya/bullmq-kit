import { deepFreeze } from '../../deep-freeze';

/**
 * Replies of the "check and delete" script for one hash. All "not deleted" reasons
 * are distinguishable: "alive", "young" and "could not check" are treated differently.
 */
export const ORPHAN_VERDICT = {
  /** The job is in one of the indexes (or its id is awaited by a deferred `dn:` deduplication job). */
  alive: 0,
  /** The hash and its tails were deleted. */
  deleted: 1,
  /** dryRun: would delete. */
  wouldDelete: 2,
  /** No key or it is not a hash: nothing to delete. */
  notHash: 3,
  /** Younger than the grace by the `timestamp` field. */
  young: 4,
  /** `timestamp` exists but is not a number — the age is unknown, deleting is not allowed. */
  unknownAge: 5,
  /** An index of an unexpected type — membership cannot be checked, deleting is not allowed. */
  unverifiable: 6,
  /**
   * A hash without `timestamp` seen as an orphan for the first time: it is deleted only on a
   * repeated observation no earlier than the grace (see `checkAndDelete`).
   */
  untimestamped: 7,
  /**
   * A hash with `timestamp` but without the fields BullMQ writes together with it
   * (`BULLMQ_KEYS.JOB_SHAPE_FIELDS`): not a job hash, deleting is not allowed.
   */
  notJob: 8,
  /**
   * The key lies in the key space of another BullMQ queue nested by prefix
   * (`<prefix>:x:<id>` of queue `x` with prefix `<prefix>`): deleting is not allowed.
   */
  nested: 9,
  /**
   * A hash outside the indexes, but the job has a live `:lock`: a worker holds it (the transition
   * between indexes is not written yet, or a desync). Deleting is not allowed — the worker
   * would finish and not find the job body.
   */
  locked: 10,
} as const;

/** Why the run stopped before the end of the walk. */
export const CLEANUP_STOP_REASON = {
  /** Cap on checked hashes (`maxJobsPerRun`). */
  jobs: 'jobs',
  /** Cap on SCAN keys (`maxScannedKeysPerRun`). */
  keys: 'keys',
  /** Cap on duration (`maxRunMs`). */
  time: 'time',
} as const;

deepFreeze(CLEANUP_STOP_REASON);

deepFreeze(ORPHAN_VERDICT);

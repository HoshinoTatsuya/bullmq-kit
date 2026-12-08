import type { CLEANUP_STOP_REASON } from '../constants/orphan-verdict.constant';

/** A queue not cleaned because of the BullMQ version, a nested queue or an unreadable meta. */
export interface UnsupportedQueue {
  readonly prefix: string;
  /** The `meta.version` value; `null` — no field or meta is unreadable. */
  readonly version: string | null;
  readonly reason: string;
}

/** Why a hash found as an orphan candidate was not deleted. */
export interface CleanupKept {
  /** The job turned out to be in an index by the time of deletion (moved during the run). */
  readonly alive: number;
  /** Outside the indexes, but with a live `:lock`: a worker holds the job. */
  readonly locked: number;
  /** Younger than the grace. */
  readonly young: number;
  /** `timestamp` is not a number. */
  readonly unknownAge: number;
  /** The key disappeared or is not a hash. */
  readonly notHash: number;
  /** An index of an unexpected type or a list longer than `maxListScan`. */
  readonly unverifiable: number;
  /**
   * A hash without `timestamp`: by default never deleted (an internal hash of an
   * unfamiliar BullMQ version looks the same); with `deleteUntimestamped` it is
   * deleted on a repeated observation no earlier than the grace.
   */
  readonly untimestamped: number;
  /** A hash with `timestamp` but without job fields (`BULLMQ_KEYS.JOB_SHAPE_FIELDS`): not a job hash. */
  readonly notJob: number;
  /** A key of another BullMQ queue whose prefix is nested in the prefix of the cleaned one. */
  readonly nested: number;
  /** A check command error or an unfamiliar reply: "could not check" — not deleted. */
  readonly errors: number;
}

export interface CleanupReport {
  /** Job hashes checked. */
  readonly scanned: number;
  /** Keys returned by SCAN (job hashes and their tails) — counted against `maxScannedKeysPerRun`. */
  readonly scannedKeys: number;
  /** Hashes deleted (together with tails). 0 in dryRun. */
  readonly deleted: number;
  readonly durationMs: number;
  /** The share of orphans (`orphans / scanned`) is above the threshold — a reason to look for the cause of the desync. */
  readonly highOrphanShare: boolean;
  /** Orphans found: deleted, or in dryRun — would be deleted. */
  readonly orphans: number;
  /** Orphan keys — a sample up to `reportKeysLimit`, not the whole list. */
  readonly orphanKeys: readonly string[];
  /**
   * Keys by "not deleted" reason — a sample up to `reportKeysLimit` per reason.
   * Together with `dryRun` this is a report mode for the first enable on an unfamiliar
   * installation: what would be deleted (`orphanKeys`) and what stayed and why.
   */
  readonly keptKeys: { readonly [K in keyof CleanupKept]: readonly string[] };
  readonly dryRun: boolean;
  readonly kept: CleanupKept;
  /** The walk was stopped by a cap and not everything was looked at; `null` — it reached the end. */
  readonly truncatedBy: (typeof CLEANUP_STOP_REASON)[keyof typeof CLEANUP_STOP_REASON] | null;
  /**
   * `<prefix>:<status>` indexes above the snapshot cap: sorted set — its jobs
   * were checked one by one; list — the queue was not cleaned in this run.
   */
  readonly unsnapshottedIndexes: readonly string[];
  /**
   * Queues not cleaned entirely: `meta.version` outside the tested range,
   * missing or unparsable, meta unreadable, another BullMQ queue inside the
   * key space. An empty list means all queues were cleaned.
   */
  readonly unsupportedQueues: readonly UnsupportedQueue[];
  /** The run lock is held by another run — no cleanup was done. */
  readonly lockedOut: boolean;
  /**
   * Deferred deduplication jobs (`<prefix>:dn:<id>`, `keepLastIfActive`) dropped together with the
   * orphan they waited for (in dryRun: would be dropped). BullMQ does the same when it removes a job:
   * the deferred job is promoted only when the active one finishes, which an orphan never does, so
   * its payload was already stranded. Counted so that the loss is visible.
   */
  readonly droppedDeduplicationNext: number;
  /** Their keys — a sample up to `reportKeysLimit`. */
  readonly droppedDeduplicationNextKeys: readonly string[];
}

import type { OrphanedJobsCleanupOptions } from '../orphan-cleanup/types/cleanup-options.type';

/** Queue inspector options. */
export interface QueueInspectorOptions {
  /** Queue prefixes `bull:<name>`, as for the cleanup. */
  readonly queuePrefixes: readonly string[];
  /** How many first `active` ids to check for a lock, 1 000 by default. */
  readonly maxActiveScan?: number;
  /**
   * How many waiting jobs at the tail of `wait`/`paused` and how many priority levels of
   * `prioritized` are read for `oldestWaitAgeMs` (an integer > 0, 100 by default).
   */
  readonly maxWaitScan?: number;
  /** How many queue snapshots run at once (an integer > 0, 4 by default): one script each. */
  readonly concurrency?: number;
  /**
   * How many orphan counts (cleanup dry runs, a SCAN of the queue key space each) run at once
   * (an integer > 0, 1 by default): they are the heavy part of an inspection for Redis.
   */
  readonly orphansConcurrency?: number;
  /**
   * Count orphans: the cleanup in dryRun for each queue (a SCAN of the whole key space is
   * expensive; enable it less often than the rest of the snapshot). Cleanup options except
   * `queuePrefixes` and `dryRun`.
   */
  readonly orphans?: boolean | Omit<OrphanedJobsCleanupOptions, 'queuePrefixes' | 'dryRun'>;
  /**
   * Redis Cluster: every queue prefix must carry a hash tag `{…}` (refused in the constructor
   * otherwise: the snapshot script reads several keys of the queue). By default taken from the client.
   */
  readonly cluster?: boolean;
}

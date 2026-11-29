import type { OrphanedJobsCleanupOptions } from '../orphan-cleanup/types/cleanup-options.type';

/** Queue inspector options. */
export interface QueueInspectorOptions {
  /** Queue prefixes `bull:<name>`, as for the cleanup. */
  readonly queuePrefixes: readonly string[];
  /** How many first `active` ids to check for a lock, 1 000 by default. */
  readonly maxActiveScan?: number;
  /**
   * Count orphans: the cleanup in dryRun for each queue (a SCAN of the whole key space is
   * expensive; enable it less often than the rest of the snapshot). Cleanup options except
   * `queuePrefixes` and `dryRun`.
   */
  readonly orphans?: boolean | Omit<OrphanedJobsCleanupOptions, 'queuePrefixes' | 'dryRun'>;
}

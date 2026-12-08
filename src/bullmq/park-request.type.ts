import type { GroupConcurrency } from '../group-concurrency/group-concurrency';

/** What `acquireOrPark` takes and parks in. */
export interface ParkRequest {
  /** A `GroupConcurrency` with `line` configured (`bullmqWaker` for the job's queue). */
  readonly slots: GroupConcurrency;
  /** The group whose line the job waits in (typically the tenant). */
  readonly group: string;
  /** Unique per job across the system, e.g. `${job.queueQualifiedName}:${job.id}`. */
  readonly holder: string;
  readonly slot: { readonly limit: number; readonly ttlMs: number };
}

import type { ClaimSlot } from '../group-concurrency/claim-slot.type';
import type { GroupConcurrency } from '../group-concurrency/group-concurrency';

/** What `acquireOrPark` takes and parks in. */
export interface ParkRequest {
  /** A `GroupConcurrency` with `line` configured (`bullmqWaker` for the job's queue). */
  readonly slots: GroupConcurrency;
  /** The group whose line the job waits in (typically the tenant). */
  readonly group: string;
  /** Unique per job across the system, e.g. `${job.queueQualifiedName}:${job.id}`. */
  readonly holder: string;
  /** The limit, the slot TTL and, optionally, the size cap of the group's line (`maxLineLength`). */
  readonly slot: ClaimSlot;
}

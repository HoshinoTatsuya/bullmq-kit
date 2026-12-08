import type { GroupConcurrency } from '../group-concurrency/group-concurrency';

/**
 * Slots this RUN of a job took through `acquireOrPark` (keyed by the job object: BullMQ builds one per
 * fetch). A job that is refused in another group gives them back first: it leaves the worker and will not
 * work in them, and a job that held group A while it waited for group B would block A for its whole wait
 * — and two jobs taking A and B in opposite order would block each other until a TTL ran out.
 */
export const TAKEN_IN_RUN = new WeakMap<
  object,
  Array<{ readonly slots: GroupConcurrency; readonly group: string; readonly holder: string }>
>();

/**
 * The part of a BullMQ `Queue` that `bullmqWaker` reads by name. Pass real `Queue` instances: the waker
 * builds a `Job` handle on the queue to promote the job (BullMQ's `Job` constructor reads the queue's
 * keys and connection). Structural rather than BullMQ's class, because a project may have its own copy
 * of bullmq.
 */
export interface WakeableQueue {
  /** `<prefix>:<name>`, the same string a job carries as `queueQualifiedName`. */
  readonly qualifiedName: string;
  getJobState(jobId: string): Promise<string>;
}

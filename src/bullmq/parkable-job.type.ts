import type { DelayableJob } from './delay-on-limit-options.type';

/** The part of a BullMQ job `acquireOrPark` needs (structural: a project may have its own copy of bullmq). */
export interface ParkableJob extends DelayableJob {
  /** The job id: the wake ticket names it. */
  readonly id?: string | undefined;
  /** BullMQ `job.queueQualifiedName` (`<prefix>:<name>`): the waker finds the queue by it. */
  readonly queueQualifiedName: string;
  /** BullMQ `job.changeDelay`: the fallback when the park script fails after the job was delayed. */
  changeDelay(delay: number): Promise<void>;
  /** BullMQ `job.opts`: its `priority` is the default priority of the job's line entry. */
  readonly opts?: { readonly priority?: number | undefined };
}

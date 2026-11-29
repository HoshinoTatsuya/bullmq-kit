import type { FailedJob } from './failed-job.type';

/** The Worker whose `failed` event the dead-letter queue attaches to. */
export interface FailedJobEmitter {
  on(event: 'failed', listener: (job: FailedJob | undefined, error: Error) => void): unknown;
  off(event: 'failed', listener: (job: FailedJob | undefined, error: Error) => void): unknown;
}

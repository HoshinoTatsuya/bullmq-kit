import { ErrorCode } from 'bullmq';

/** BullMQ's answers when the job's lock is no longer this worker's (another run owns the job now). */
export const LOST_LOCK_CODES: ReadonlySet<unknown> = new Set([
  ErrorCode.JobLockNotExist,
  ErrorCode.JobLockMismatch,
]);

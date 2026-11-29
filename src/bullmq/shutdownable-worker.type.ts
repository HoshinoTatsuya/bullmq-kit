/**
 * The part of a BullMQ Worker that shutdown needs: structural rather than `Worker` from
 * bullmq — a project may have its own copy of bullmq.
 */
export interface ShutdownableWorker {
  /** `pause(true)` — stop taking new jobs without waiting for running ones. */
  pause(doNotWaitActive?: boolean): Promise<void>;
  /** `close(true)` — close without waiting for running jobs: their locks expire, and another worker picks the jobs up. */
  close(force?: boolean): Promise<void>;
}

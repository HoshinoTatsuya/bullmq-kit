import type { DeadLetterEntry } from './dead-letter-entry.type';

/** Dead-letter queue: add only. */
export interface DeadLetterQueue {
  add(name: string, data: DeadLetterEntry, opts: { jobId: string }): Promise<unknown>;
}

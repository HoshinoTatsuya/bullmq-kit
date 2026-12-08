import type { DeadLetterEntry } from './dead-letter-entry.type';

/** A dead-letter queue job as `retryDeadLetter` needs it (structurally: a BullMQ `Job<DeadLetterEntry>`). */
export interface DeadLetterReplayEntry {
  readonly data: DeadLetterEntry;
  /** Set by the Worker on the job it is processing: the entry is active and locked. */
  readonly token?: string | undefined;
  remove(): Promise<void>;
  /** Records the replay progress in the entry. Without it a replay cannot be repeated safely. */
  updateData?(data: DeadLetterEntry): Promise<void>;
}

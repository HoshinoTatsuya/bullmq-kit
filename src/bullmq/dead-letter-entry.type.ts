import type { DeadLetterReplay } from './dead-letter-replay.type';

/** Data of a dead-letter queue job: the original job and why it died. */
export interface DeadLetterEntry {
  /** Name of the original queue. */
  readonly queue: string;
  readonly jobId: string;
  readonly name: string;
  readonly data: unknown;
  /** A safe subset of the original opts for a retry (`DEAD_LETTER.RETRY_OPTS`). */
  readonly opts: Readonly<Record<string, unknown>>;
  readonly failedReason: string;
  readonly stacktrace: readonly string[];
  readonly attemptsMade: number;
  /** Time of the final failure (BullMQ `finishedOn`), ms; `null` — not recorded. */
  readonly failedAt: number | null;
  /** Written by `retryDeadLetter`: absent until the entry is replayed. */
  readonly replay?: DeadLetterReplay;
}

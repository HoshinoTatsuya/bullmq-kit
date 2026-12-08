/**
 * Progress of a replay, written into the dead-letter entry by `retryDeadLetter` (through
 * `updateData`) so that a repeated call on the same entry does not requeue the job again.
 */
export interface DeadLetterReplay {
  /** When the first replay of this entry started, ms (the caller's clock). */
  readonly startedAt: number;
  /** Set once the original was requeued: how. A later call only removes the entry. */
  readonly requeued?: 'retried' | 'readded';
}

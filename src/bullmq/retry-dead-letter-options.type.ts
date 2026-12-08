/** Options of `retryDeadLetter`. */
export interface RetryDeadLetterOptions {
  /**
   * Remove the dead-letter entry after the requeue. Default: `true`, except for an entry with a
   * `token` (the active job of a Worker processor): BullMQ refuses to remove a locked job, so there
   * the processor's return completes the entry instead (and the dead-letter queue's
   * `removeOnComplete` decides what is kept).
   */
  readonly removeEntry?: boolean;
  /**
   * A replay of this entry started earlier (`replay.startedAt`) but was not recorded as requeued, and
   * the original job is gone: the call cannot tell whether that replay requeued it (and the job then ran
   * and was removed), so it refuses by default. `true` — the caller checked that the job did not run:
   * add it anew. Default `false`.
   */
  readonly assumeNotRequeued?: boolean;
}

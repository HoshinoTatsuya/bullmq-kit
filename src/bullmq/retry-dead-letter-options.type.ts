/** Options of `retryDeadLetter`. */
export interface RetryDeadLetterOptions {
  /**
   * Remove the dead-letter entry after the requeue. Default: `true`, except for an entry with a
   * `token` (the active job of a Worker processor): BullMQ refuses to remove a locked job, so there
   * the processor's return completes the entry instead (and the dead-letter queue's
   * `removeOnComplete` decides what is kept).
   */
  readonly removeEntry?: boolean;
}

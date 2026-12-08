/** Worker shutdown result. */
export interface ShutdownReport {
  /** All started jobs finished before the deadline. */
  readonly drained: boolean;
  /**
   * ids of jobs aborted by the deadline: their signal was aborted, the Worker was closed without
   * waiting. The lock of such a job expires, and another worker picks it up (stalled) —
   * the work will be done again, which is why the list is returned.
   */
  readonly interrupted: readonly string[];
  /**
   * ids of jobs the Worker took after the shutdown began (BullMQ does not
   * cancel a blocking wait already in progress): they were not run, they were handed back to the
   * queue untouched, no attempt was spent.
   */
  readonly handedBack: readonly string[];
  /**
   * Jobs taken after the shutdown began that could NOT be handed back (`moveToDelayed` rejected,
   * or no token / no `moveToDelayed`): they ran like the others, under the deadline. If the
   * rejected hand-back did reach Redis (a lost reply), the job is delayed there and runs again later.
   */
  readonly handBackFailed: readonly { readonly id: string; readonly reason: string }[];
  readonly durationMs: number;
}

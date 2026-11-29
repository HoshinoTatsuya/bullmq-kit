/** Worker shutdown options. */
export interface WorkerShutdownOptions {
  /**
   * How long to wait for started jobs to finish, ms. Set it below the pod grace
   * period (`terminationGracePeriodSeconds`) with a margin for `close`: after it
   * SIGKILL arrives, and there will be neither a report nor closed connections.
   */
  readonly deadlineMs: number;
  /** How long to give aborted jobs to react to the signal before `close(true)`, ms. 1 000 by default. */
  readonly abortGraceMs?: number;
  /**
   * How long to postpone a job taken after the shutdown began, ms (1 000 by
   * default): postponed "until now", it would return to wait immediately, and
   * this same Worker, not yet paused, would take it again in a loop.
   */
  readonly handBackDelayMs?: number;
}

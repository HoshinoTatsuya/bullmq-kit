/** The result of one `sweepLines` pass. */
export interface LineSweepResult {
  /** Groups visited (read from the index). */
  readonly groups: number;
  /** Entries woken by this pass. */
  readonly woke: number;
  /** Expired entries removed by this pass. */
  readonly expired: number;
  /** The index cursor wrapped: every group present since the cycle began has been visited. */
  readonly cycleDone: boolean;
  /** Another sweeper holds the prefix's sweep lease (`lease`): nothing was swept. */
  readonly skipped: boolean;
}

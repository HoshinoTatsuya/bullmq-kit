/** Options of `GroupConcurrency.park`: confirming the entry a refused `claim` entered. */
export interface ParkOptions {
  /** The entry's sequence from the refused `claim` (`ClaimResult.seq`): only that entry is confirmed. */
  readonly seq: number;
  /** The group's limit, as given to `claim`: remembered for releases and sweeps, which take none. */
  readonly limit: number;
  /** As given to `claim`: the entry's deadline is set anew to `safetyDelayMs + claimWindowMs` from now. */
  readonly safetyDelayMs: number;
}

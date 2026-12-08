/** What the line knows about an entry it asks to wake (`LineOptions.wake`). */
export interface WakeContext {
  /**
   * An earlier wake of this entry already moved its job (or found it on its way): check where the job
   * is, do not move it again. A job that is back in a delayed state now was delayed by something other
   * than this line (a retry backoff, its own code): answer `away` and leave it there.
   */
  readonly confirmed: boolean;
}

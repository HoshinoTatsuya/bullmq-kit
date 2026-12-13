/** Options of `GroupConcurrency.pause`. */
export interface PauseOptions {
  /**
   * The pause ends by itself after this long (Redis server time), a positive integer of ms. Not set — it
   * ends only with `resume`. A pause that ends by itself is reported (`onGroupEvent`, `resumed` with
   * `expired: true`) and, with a line, its heads are woken by the next sweep, not at the very moment.
   */
  readonly forMs?: number;
}

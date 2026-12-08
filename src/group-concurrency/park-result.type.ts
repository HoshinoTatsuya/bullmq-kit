/** The result of `GroupConcurrency.park`. */
export interface ParkResult {
  /**
   * The entry's place in the line, 0-based; `null` if there was no entry of that sequence to confirm: its
   * job was woken and admitted elsewhere in the meantime, or the entry was removed.
   */
  readonly position: number | null;
  /** Entries this call woke (the caller's own entry included, if a slot was free for it). */
  readonly woke: number;
}

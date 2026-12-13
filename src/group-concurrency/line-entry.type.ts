/**
 * What `claim` needs to enter the line on a refusal: the ticket that wakes the caller (opaque; for BullMQ
 * `<queue qualified name>\n<job id>`) and how long the caller waits before it wakes by itself (BullMQ: the
 * delay given to `moveToDelayed`). The entry lives `safetyDelayMs + claimWindowMs`.
 */
export interface LineEntry {
  readonly ticket: string;
  readonly safetyDelayMs: number;
  /**
   * The entry's priority, BullMQ's convention: an integer from 0 to 2²¹ (`LINE_DEFAULTS.MAX_PRIORITY`),
   * `0` (the default) — no priority, handed off before every prioritized entry; among prioritized entries
   * a lower number goes first; FIFO within one priority. A claim of an entry that is already in the line
   * moves it to this priority, keeping its sequence. Strict: a stream of higher priorities can keep a lower
   * one waiting for as long as it lasts.
   */
  readonly priority?: number;
}

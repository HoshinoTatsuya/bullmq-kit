/**
 * What `claim` needs to enter the line on a refusal: the ticket that wakes the caller (opaque; for BullMQ
 * `<queue qualified name>\n<job id>`) and how long the caller waits before it wakes by itself (BullMQ: the
 * delay given to `moveToDelayed`). The entry lives `safetyDelayMs + claimWindowMs`.
 */
export interface LineEntry {
  readonly ticket: string;
  readonly safetyDelayMs: number;
}

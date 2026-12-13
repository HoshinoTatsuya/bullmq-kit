/** The slot spec of `claim` (and of `acquireOrPark`): the limit, the slot TTL and the size cap of the line. */
export interface ClaimSlot {
  /** An integer ≥ 0 or `Infinity`, as for `acquire`. */
  readonly limit: number;
  readonly ttlMs: number;
  /**
   * The most entries the group's line may hold, checked when a refused claim would ENTER it (an entry
   * already there keeps its place): an integer ≥ 0 or `Infinity` (the default: no cap). Passed with the
   * limit, per call, because like the limit it is a property of the group (a tenant's plan). A claim that
   * would exceed it answers `full` and enters nothing.
   */
  readonly maxLineLength?: number;
}

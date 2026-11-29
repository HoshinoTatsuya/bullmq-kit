/**
 * A group rate: no more than `limit` takes per `intervalMs`, with a burst allowance of up to
 * `limit` (a token bucket of capacity `limit`, refilled evenly). "60 per
 * minute" is `{ limit: 60, intervalMs: 60_000 }`: after idling 60 at once are possible,
 * then one per second.
 */
export interface Rate {
  readonly limit: number;
  readonly intervalMs: number;
}

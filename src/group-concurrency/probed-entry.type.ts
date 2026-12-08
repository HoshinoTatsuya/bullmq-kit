/** An entry behind the entitled ones, returned for a look-ahead check (not stamped, not woken). */
export interface ProbedEntry {
  readonly holder: string;
  readonly ticket: string;
  readonly seq: string;
}

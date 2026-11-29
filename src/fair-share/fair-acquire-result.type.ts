import type { AcquireResult } from '../group-concurrency/acquire-result.type';

/** A pool acquire outcome: as for `acquire`, plus the group's share and how many it holds after the reply. */
export interface FairAcquireResult extends AcquireResult {
  readonly share: number;
  readonly held: number;
}

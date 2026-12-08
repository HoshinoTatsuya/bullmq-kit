import type { GoneEntry } from './gone-entry.type';

/** The scripts a wake answer leads to, bound to one `GroupConcurrency`. */
export interface LineFollowUps {
  /**
   * These jobs are gone: remove the entries of those sequences in one script, hand off once, and return
   * the reply's `woke` list and up to `probe` entries behind the entitled ones for a look-ahead check.
   */
  readonly unparkMany: (
    group: string,
    gone: readonly GoneEntry[],
    probe: number,
  ) => Promise<{ readonly woke: unknown; readonly probe: unknown }>;
  /** This process cannot wake it: clear the stamp of that wake. */
  readonly unstamp: (group: string, holder: string, stamp: string) => Promise<unknown>;
  /** The job is on its way: confirm the entry and renew its claim window. */
  readonly transit: (group: string, holder: string, seq: string, stamp: string) => Promise<unknown>;
}

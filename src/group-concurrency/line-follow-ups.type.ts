/** The scripts a wake answer leads to, bound to one `GroupConcurrency`. */
export interface LineFollowUps {
  /** The job is gone: remove the entry of that sequence; resolves to the reply's `woke` list. */
  readonly unpark: (group: string, holder: string, seq: string) => Promise<unknown>;
  /** This process cannot wake it: clear the stamp of that wake. */
  readonly unstamp: (group: string, holder: string, stamp: string) => Promise<unknown>;
  /** The job is on its way: confirm the entry and renew its claim window. */
  readonly transit: (group: string, holder: string, seq: string, stamp: string) => Promise<unknown>;
}

/**
 * The holder's slot was lost during the work: the extension answered "no slot"
 * (removed by `clear`, expired) or did not get through for longer than the slot TTL. Others
 * may already have entered the group — the work is aborted by a signal so that the cap is not
 * exceeded for longer than it takes the work to notice.
 */
export class SlotLostError extends Error {
  public constructor(
    public readonly group: string,
    public readonly holder: string,
    /** Why the slot is considered lost (the extension reply or the deadline). */
    public readonly reason: string,
    options?: ErrorOptions,
  ) {
    super(`slot of group ${group} for holder ${holder} is lost: ${reason}`, options);
    this.name = SlotLostError.name;
  }
}

import { SlotLostError } from './slot-lost.error';

/**
 * The `withSlot` work returned a value, but the slot was lost during it: others
 * may already have entered the group, that is, the cap may have been exceeded while the
 * work was finishing. Previously the call answered `acquired` — a silent success,
 * indistinguishable from work under the slot.
 *
 * A subclass of `SlotLostError`: a loss handler catches both cases with one
 * check. The work's value is not lost — `value`; the original loss that the
 * work's signal saw is `cause`.
 */
export class SlotLostDuringWorkError extends SlotLostError {
  public readonly value: unknown;

  public constructor(lost: SlotLostError, value: unknown) {
    super(
      lost.group,
      lost.holder,
      `${lost.reason}; the work finished after the loss and returned a value (value)`,
      {
        cause: lost,
      },
    );
    this.name = SlotLostDuringWorkError.name;
    this.value = value;
  }
}

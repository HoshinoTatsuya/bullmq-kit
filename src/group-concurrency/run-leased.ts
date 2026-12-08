import { settleWithin } from './settle-within';
import { SlotLease } from './slot-lease';
import { SlotLostError } from './slot-lost.error';
import { SlotLostDuringWorkError } from './slot-lost-during-work.error';

/**
 * The lease of `withSlot` (of `GroupConcurrency` and of `FairShare`) and `withAcquiredSlot`: renewal
 * every `ttlMs / 3` from `sentAt` (when the take was sent), the work's signal aborted on loss, and the
 * release in `finally` if `release` is given (the take answered `acquired`, not `held`).
 */
export async function runLeased<T>(
  lease: {
    readonly group: string;
    readonly holder: string;
    readonly ttlMs: number;
    readonly sentAt: number;
    readonly heartbeat: () => Promise<boolean>;
    readonly release: (() => Promise<unknown>) | undefined;
  },
  work: (signal: AbortSignal) => Promise<T>,
): Promise<T> {
  const controller = new AbortController();
  const renewal = new SlotLease(lease.ttlMs, lease.sentAt, lease.heartbeat, (reason) =>
    controller.abort(new SlotLostError(lease.group, lease.holder, reason)),
  );
  renewal.start();
  try {
    const value = await work(controller.signal);
    // The work returned, but the slot was lost during it (the work did not listen to the signal
    // or could not abort a call already in progress): others may already have entered the group.
    // Answering `acquired` would be a silent success, indistinguishable from work under the slot.
    if (controller.signal.aborted) {
      throw new SlotLostDuringWorkError(controller.signal.reason as SlotLostError, value);
    }
    return value;
  } finally {
    renewal.stop();
    if (lease.release !== undefined) {
      // Bounded by how long the slot can still exist: after a loss that is at most the loss margin
      // (`ttlMs / 10`), not another whole `ttlMs` — a release after the slot expired frees nothing. The
      // release is still sent (its errors swallowed), so it lands if the network comes back in time.
      const releasing = lease.release();
      releasing.catch(() => undefined);
      const left = Math.ceil(renewal.remainingMs());
      if (left > 0) {
        await settleWithin(releasing, left);
      }
    }
  }
}

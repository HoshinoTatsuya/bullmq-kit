import { performance } from 'node:perf_hooks';

import { WITH_SLOT } from './with-slot.constant';

/**
 * Holding a slot during `withSlot` work: an extension every `ttlMs / 3` and a
 * loss deadline counted from the time the last confirmed extension was SENT.
 *
 * - The deadline is its own timer, not a check in the extension reply: a request into
 *   a frozen network answers with neither success nor refusal, and the "refusal" branch would
 *   never run. The check is also repeated on every tick.
 * - Counted from sending: the TTL in Redis is set at the moment of execution, which is
 *   no earlier than sending; the reply time lags by an RTT in the unsafe direction.
 * - Single-flight: a new extension is not sent while the previous one is pending, otherwise
 *   the client's offline queue would accumulate them and release them in a burst after recovery.
 * - The clock is monotonic (`performance.now()`): changing the system clock neither
 *   extends nor cuts the slot.
 */
export class SlotLease {
  private _confirmedSentAt: number;
  private _inFlight = false;
  private _stopped = false;
  private _timer: NodeJS.Timeout | undefined;
  private _deadline: NodeJS.Timeout | undefined;
  private readonly _margin: number;

  public constructor(
    private readonly _ttlMs: number,
    acquireSentAt: number,
    private readonly _heartbeat: () => Promise<boolean>,
    private readonly _onLost: (reason: string) => void,
  ) {
    this._confirmedSentAt = acquireSentAt;
    this._margin = Math.max(1, Math.floor(_ttlMs / WITH_SLOT.LOSS_MARGIN_FRACTION));
  }

  /** The moment used to mark the acquire as sent — before calling Redis. */
  public static now(): number {
    return performance.now();
  }

  public start(): void {
    this._timer = setInterval(
      () => this._tick(),
      Math.max(1, Math.floor(this._ttlMs / WITH_SLOT.HEARTBEAT_FRACTION)),
    );
    this._timer.unref();
    this._armDeadline();
  }

  /**
   * How much longer the slot can still exist in Redis, by the last confirmed renewal: its deadline was set
   * no earlier than that renewal was sent, so it is gone `ttlMs` after the send at the latest. 0 — the
   * slot has certainly expired (a release can no longer free anything).
   */
  public remainingMs(): number {
    return Math.max(0, this._confirmedSentAt + this._ttlMs - performance.now());
  }

  public stop(): void {
    this._stopped = true;
    clearInterval(this._timer);
    clearTimeout(this._deadline);
  }

  private _tick(): void {
    if (this._expired() || this._inFlight) {
      return;
    }
    this._inFlight = true;
    const sentAt = performance.now();
    this._heartbeat().then(
      (alive) => {
        this._inFlight = false;
        if (this._stopped) {
          return;
        }
        if (!alive) {
          this._lose('the extension answered "no slot" (released or expired)');
          return;
        }
        if (sentAt > this._confirmedSentAt) {
          this._confirmedSentAt = sentAt;
          this._armDeadline();
        }
      },
      () => {
        // An extension failure is not a loss: the slot is alive until the deadline from the last
        // confirmed one. The next tick tries again.
        this._inFlight = false;
        this._expired();
      },
    );
  }

  /** Whether the TTL margin has run out; if it has, the slot is lost (and this is announced). */
  private _expired(): boolean {
    if (this._stopped) {
      return true;
    }
    const left = this._confirmedSentAt + this._ttlMs - this._margin - performance.now();
    if (left > 0) {
      return false;
    }
    this._lose(
      `the extension was not confirmed within ${this._ttlMs - this._margin} ms of sending the last confirmed one ` +
        `(slot TTL ${this._ttlMs} ms): Redis is unavailable or not answering`,
    );
    return true;
  }

  private _armDeadline(): void {
    clearTimeout(this._deadline);
    const left = this._confirmedSentAt + this._ttlMs - this._margin - performance.now();
    // A timer sometimes fires a fraction of a millisecond before the monotonic clock: not expired — arm it again.
    this._deadline = setTimeout(
      () => {
        if (!this._expired()) {
          this._armDeadline();
        }
      },
      Math.max(0, left),
    );
    this._deadline.unref();
  }

  private _lose(reason: string): void {
    if (this._stopped) {
      return;
    }
    this.stop();
    this._onLost(reason);
  }
}

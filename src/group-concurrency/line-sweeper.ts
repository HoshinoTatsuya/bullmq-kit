import type { GroupConcurrency } from './group-concurrency';
import { LINE_DEFAULTS } from './line-defaults.constant';
import { WITH_SLOT } from './with-slot.constant';

/**
 * Runs `sweepLines` on a timer: the healing of parking that does not depend on any release. A slot freed
 * by expiry (its holder died), by `clear` or by a raised limit is handed to the head of the line within
 * one period; so is an entry whose waker died between its script and its wake (after `promoteRetryMs`).
 * One pass at a time (the next starts `everyMs` after the previous one ended); the timer does not hold
 * the process; `stop()` waits for the pass in flight. One sweeper per process is enough; several
 * processes sweeping the same prefix cost more scripts, the wake stamps keep them from waking an entry
 * twice within `promoteRetryMs`.
 */
export class LineSweeper {
  private _timer: NodeJS.Timeout | undefined;
  private _running: Promise<void> | undefined;
  private _stopped = true;
  private readonly _everyMs: number;
  private readonly _maxGroups: number;
  private readonly _onError: ((error: unknown) => unknown) | undefined;

  public constructor(
    private readonly _slots: GroupConcurrency,
    options: {
      readonly everyMs?: number;
      readonly maxGroups?: number;
      /** A failed pass (Redis unavailable): reported here and retried on the next tick. */
      readonly onError?: (error: unknown) => unknown;
    } = {},
  ) {
    if (!_slots.hasLine) {
      throw new Error('LineSweeper: the GroupConcurrency has no `line` option — there is nothing to sweep');
    }
    this._everyMs = options.everyMs ?? LINE_DEFAULTS.SWEEP_EVERY_MS;
    this._maxGroups = options.maxGroups ?? LINE_DEFAULTS.SWEEP_MAX_GROUPS;
    if (!Number.isInteger(this._everyMs) || this._everyMs <= 0 || this._everyMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(`everyMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS}, got ${this._everyMs}`);
    }
    if (!Number.isInteger(this._maxGroups) || this._maxGroups <= 0) {
      throw new Error(`maxGroups must be an integer greater than zero, got ${this._maxGroups}`);
    }
    this._onError = options.onError;
  }

  public start(): void {
    if (!this._stopped) {
      return;
    }
    this._stopped = false;
    this._schedule();
  }

  public async stop(): Promise<void> {
    this._stopped = true;
    clearTimeout(this._timer);
    await this._running;
  }

  private _schedule(): void {
    if (this._stopped) {
      return;
    }
    this._timer = setTimeout(() => {
      this._running = this._pass().finally(() => {
        this._running = undefined;
        this._schedule();
      });
    }, this._everyMs);
    this._timer.unref();
  }

  private async _pass(): Promise<void> {
    try {
      await this._slots.sweepLines({ maxGroups: this._maxGroups });
    } catch (error) {
      try {
        await this._onError?.(error);
      } catch {
        // The error hook must not stop the sweeper.
      }
    }
  }
}

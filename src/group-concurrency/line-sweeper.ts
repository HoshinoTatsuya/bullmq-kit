import { randomUUID } from 'node:crypto';

import type { GroupConcurrency } from './group-concurrency';
import { LINE_DEFAULTS } from './line-defaults.constant';
import { WITH_SLOT } from './with-slot.constant';

/**
 * Runs `sweepLines` on a timer: the healing of parking that does not depend on any release, and the
 * checks that keep a woken job's place while it waits in its queue. A pass is a whole cycle over the line
 * index (`sweepLines` calls of `maxGroups` groups until the cursor wraps), so every group is visited once
 * per pass however many groups have lines: a slot freed by expiry (its holder died), by `clear` or by a
 * raised limit is handed to the head of the line within one period plus the length of a pass; so is an
 * entry whose waker died between its script and its wake (after `promoteRetryMs`). Cost: one index read
 * per `maxGroups` groups and one script per 25 groups per pass (10 000 groups, measured on Redis 8.12: 550
 * scripts and 70 ms of Redis CPU per pass, about 1.4% of a core every 5 s); raise `everyMs` for very many
 * groups. One pass at a time (the next starts about
 * `everyMs` after the previous one ended, ± `jitter` and never above the Node timer limit, so replicas
 * started together do not sweep in lockstep); the timer does not hold the process; `stop()` waits for the pass in flight.
 *
 * Several processes sweeping the same prefix each make every pass (the wake stamps keep them from waking
 * an entry twice within `promoteRetryMs`, so the cost is scripts, not double wakes: 50 replicas over 10 000
 * groups would take about 70% of a Redis core). With `exclusive`,
 * the sweepers of a prefix share a lease in Redis (`<prefix>~lsweep`): one of them sweeps per period, and
 * another takes over within two periods after it dies. Turn it on only when every sweeping process's
 * waker knows every queue whose jobs park under the prefix: the lease holder is the only one that wakes by
 * sweeping. An entry whose queue no process with a sweeper knows is not woken by sweeps; it loses its
 * place after `claimWindowMs`.
 */
export class LineSweeper {
  private _timer: NodeJS.Timeout | undefined;
  private _running: Promise<void> | undefined;
  private _stopped = true;
  /** Every `start()` begins a new generation: a timer or a pass of an older one never schedules again. */
  private _generation = 0;
  private readonly _everyMs: number;
  private readonly _maxGroups: number;
  private readonly _jitter: number;
  private readonly _lease: { readonly token: string; readonly ttlMs: number } | undefined;
  private readonly _onError: ((error: unknown) => unknown) | undefined;

  public constructor(
    private readonly _slots: GroupConcurrency,
    options: {
      readonly everyMs?: number;
      readonly maxGroups?: number;
      /**
       * Each delay is `everyMs × (1 ± jitter)` (uniform), and the first pass comes after a random part of
       * `everyMs`: replicas started together spread their passes. From 0 to below 1. Default 0.2.
       */
      readonly jitter?: number;
      /** One sweeper per prefix at a time, through a lease in Redis (see the class). Default `false`. */
      readonly exclusive?: boolean;
      /** A failed pass (Redis unavailable): reported here and retried on the next tick. */
      readonly onError?: (error: unknown) => unknown;
    } = {},
  ) {
    if (!_slots.hasLine) {
      throw new Error('LineSweeper: the GroupConcurrency has no `line` option — there is nothing to sweep');
    }
    this._everyMs = options.everyMs ?? LINE_DEFAULTS.SWEEP_EVERY_MS;
    this._maxGroups = options.maxGroups ?? LINE_DEFAULTS.SWEEP_MAX_GROUPS;
    this._jitter = options.jitter ?? LINE_DEFAULTS.SWEEP_JITTER;
    if (!Number.isInteger(this._everyMs) || this._everyMs <= 0 || this._everyMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(`everyMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS}, got ${this._everyMs}`);
    }
    if (!Number.isInteger(this._maxGroups) || this._maxGroups <= 0) {
      throw new Error(`maxGroups must be an integer greater than zero, got ${this._maxGroups}`);
    }
    if (!Number.isFinite(this._jitter) || this._jitter < 0 || this._jitter >= 1) {
      throw new Error(`jitter must be a number from 0 to below 1, got ${this._jitter}`);
    }
    // The lease outlives one period, so the holder keeps it from pass to pass; it is renewed before every
    // call of a pass, so a long pass keeps it too. Capped by the Node timer limit like every other timer.
    this._lease =
      options.exclusive === true
        ? { token: randomUUID(), ttlMs: Math.min(WITH_SLOT.MAX_TTL_MS, 2 * this._everyMs) }
        : undefined;
    this._onError = options.onError;
  }

  public start(): void {
    if (!this._stopped) {
      return;
    }
    this._stopped = false;
    this._generation += 1;
    const generation = this._generation;
    if (this._running !== undefined) {
      // A pass of an earlier start is still running (`stop()` was not awaited): this loop begins after it,
      // so two passes never overlap.
      void this._running.then(() => this._schedule(generation, this._delay()));
      return;
    }
    this._schedule(generation, Math.floor(Math.random() * this._everyMs));
  }

  public async stop(): Promise<void> {
    this._stopped = true;
    clearTimeout(this._timer);
    this._timer = undefined;
    await this._running;
  }

  private _delay(): number {
    const spread = this._everyMs * this._jitter * (2 * Math.random() - 1);
    // Capped by the Node timer limit: `everyMs` may be up to it, and Node turns a larger delay into 1 ms.
    return Math.min(WITH_SLOT.MAX_TTL_MS, Math.max(1, Math.round(this._everyMs + spread)));
  }

  private _schedule(generation: number, delayMs: number): void {
    if (this._stopped || generation !== this._generation || this._running !== undefined) {
      return;
    }
    clearTimeout(this._timer);
    this._timer = setTimeout(() => {
      this._timer = undefined;
      if (this._stopped || generation !== this._generation || this._running !== undefined) {
        return;
      }
      const pass = this._pass().finally(() => {
        if (this._running === pass) {
          this._running = undefined;
        }
        this._schedule(this._generation, this._delay());
      });
      this._running = pass;
    }, delayMs);
    this._timer.unref();
  }

  private async _pass(): Promise<void> {
    try {
      for (let call = 0; call < LINE_DEFAULTS.SWEEP_MAX_CALLS_PER_PASS && !this._stopped; call += 1) {
        const { cycleDone, skipped } = await this._slots.sweepLines({
          maxGroups: this._maxGroups,
          ...(this._lease === undefined ? {} : { lease: this._lease }),
        });
        if (cycleDone || skipped) {
          break;
        }
      }
    } catch (error) {
      try {
        await this._onError?.(error);
      } catch {
        // The error hook must not stop the sweeper.
      }
    }
  }
}

import { invokeHook } from './invoke-hook';
import type { LineEvent } from './line-event.type';
import type { LineFollowUps } from './line-follow-ups.type';
import type { LineOptions } from './line-options.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';
import { WakeTimeoutError } from './wake-timeout.error';
import type { WokenEntry } from './woken-entry.type';

/**
 * Wakes the entries a line script returned and acts on what each wake found: a gone job leaves the line
 * by `unpark` guarded by the sequence the script saw (and the entries entitled by that are woken in
 * turn), a job on its way confirms its entry (`transit`), an entry this process cannot wake gets its stamp
 * cleared so that another process wakes it at once.
 *
 * Wakes are DETACHED from the caller's path (`dispatch`): a waker that hangs (a queue's Redis that does
 * not answer) must not hold a claim, a park or a release that the group's Redis has already answered.
 * Each wake has `promoteRetryMs` to answer — after that its entry is due to be woken again anyway — so a
 * hung waker leaves at most one abandoned call per entry per `promoteRetryMs`. Every stamp the scripts
 * write gets its own wake: a newer stamp (a park that re-checked capacity while an older wake was still
 * running) is never skipped, the older wake's answer is stale and its follow-up changes nothing. Nothing
 * here throws: a failed wake is
 * reported and the entry is woken again after `promoteRetryMs` by whoever touches the group next, or by
 * the sweeper. `settled()` waits for everything in flight (shutdown, tests).
 */
export class LineHandOff {
  private static readonly _outcomes: ReadonlySet<string> = new Set(Object.values(WAKE_OUTCOME));
  private static readonly _timedOut: unique symbol = Symbol('timed out');
  private readonly _tasks = new Set<Promise<unknown>>();

  public constructor(
    private readonly _options: LineOptions,
    private readonly _retryMs: number,
    private readonly _followUps: LineFollowUps,
  ) {}

  /** Start the wakes of a script's `woke` list in the background; the answer is how many were started. */
  public dispatch(group: string, woke: unknown): number {
    const entries = LineHandOff.entries(woke);
    for (const entry of entries) {
      this.track(this._wake(group, entry));
    }
    return entries.length;
  }

  /** Wake every entry and wait for the answers (each bounded by `promoteRetryMs`): how many were moved. */
  public async wakeAll(group: string, woke: unknown): Promise<number> {
    const counts = await Promise.all(LineHandOff.entries(woke).map((entry) => this._wake(group, entry)));
    return counts.reduce((sum, count) => sum + count, 0);
  }

  /** Keep a background task until it settles, so `settled()` can wait for it; it never rejects. */
  public track(task: Promise<unknown>): void {
    const guarded = task.then(
      () => undefined,
      (error: unknown) => this.emit('', { kind: 'wake-failed', error }),
    );
    this._tasks.add(guarded);
    void guarded.finally(() => this._tasks.delete(guarded));
  }

  /** Resolves when the wakes and follow-ups in flight (and those they started) have settled. */
  public async settled(): Promise<void> {
    while (this._tasks.size > 0) {
      await Promise.all([...this._tasks]);
    }
  }

  public emit(group: string, event: LineEvent): void {
    const hook = this._options.onLineEvent;
    if (hook !== undefined) {
      invokeHook(() => hook(group, event));
    }
  }

  /** The `woke` list of a script reply: a flat array of four items per entry. Anything else is a broken reply. */
  public static entries(value: unknown): WokenEntry[] {
    if (!Array.isArray(value) || value.length % 4 !== 0) {
      throw new Error(`unexpected list of woken entries from a line script: ${String(value)}`);
    }
    const entries: WokenEntry[] = [];
    for (let index = 0; index < value.length; index += 4) {
      entries.push({
        holder: String(value[index]),
        ticket: String(value[index + 1]),
        seq: String(value[index + 2]),
        stamp: String(value[index + 3]),
      });
    }
    return entries;
  }

  private async _wake(group: string, { holder, ticket, seq, stamp }: WokenEntry): Promise<number> {
    // The stamp's mode (`notBefore:gen:mode:interval`): 0 — no wake of this entry was confirmed yet.
    const confirmed = stamp.split(':')[2] !== '0';
    let outcome: WakeOutcome;
    try {
      // An entry without a ticket cannot be woken by anyone: it is treated as gone, not kept forever.
      const answer = ticket === '' ? WAKE_OUTCOME.gone : await this._answer(ticket, confirmed);
      if (!LineHandOff._outcomes.has(answer)) {
        throw new Error(`the waker returned ${String(answer)}, not a value of WAKE_OUTCOME`);
      }
      outcome = answer;
    } catch (error) {
      this.emit(group, { kind: 'wake-failed', error });
      return 0;
    }
    this.emit(group, { kind: 'wake', outcome });
    try {
      switch (outcome) {
        case WAKE_OUTCOME.gone:
          await this.wakeAll(group, await this._followUps.unpark(group, holder, seq));
          break;
        case WAKE_OUTCOME.unwoken:
          await this._followUps.unstamp(group, holder, stamp);
          break;
        case WAKE_OUTCOME.woken:
        case WAKE_OUTCOME.inTransit:
          await this._followUps.transit(group, holder, seq, stamp);
          break;
        default:
          // `away`: the job is delayed by something else; the entry is neither renewed nor removed.
          break;
      }
    } catch (error) {
      this.emit(group, { kind: 'wake-failed', error });
    }
    return outcome === WAKE_OUTCOME.woken ? 1 : 0;
  }

  /** The waker's answer within `promoteRetryMs`; a synchronous throw counts as a rejection. */
  private async _answer(ticket: string, confirmed: boolean): Promise<WakeOutcome> {
    let call: Promise<WakeOutcome>;
    try {
      call = Promise.resolve(this._options.wake(ticket, { confirmed }));
    } catch (error) {
      call = Promise.reject(error);
    }
    let timer: NodeJS.Timeout | undefined;
    const deadline = new Promise<typeof LineHandOff._timedOut>((resolve) => {
      timer = setTimeout(() => resolve(LineHandOff._timedOut), this._retryMs);
      timer.unref();
    });
    // A late rejection of an abandoned call must not surface as an unhandled rejection.
    call.catch(() => undefined);
    try {
      const answer = await Promise.race([call, deadline]);
      if (answer === LineHandOff._timedOut) {
        throw new WakeTimeoutError(this._retryMs);
      }
      return answer;
    } finally {
      clearTimeout(timer);
    }
  }
}

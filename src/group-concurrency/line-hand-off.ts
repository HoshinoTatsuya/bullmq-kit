import { invokeHook } from './invoke-hook';
import type { LineEvent } from './line-event.type';
import type { LineOptions } from './line-options.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';

/**
 * Wakes the entries a line script returned (`holder, ticket, sequence` triples) and acts on what each
 * wake found: a gone job leaves the line by `unpark` guarded by the sequence the script saw (and the
 * entries entitled by that are woken in turn), an entry this process cannot wake gets its stamp cleared
 * so that another process wakes it at once. Nothing here throws: a failed wake is reported and the
 * entry is woken again after `promoteRetryMs` by whoever touches the group next, or by the sweeper.
 */
export class LineHandOff {
  private static readonly _outcomes: ReadonlySet<string> = new Set(Object.values(WAKE_OUTCOME));

  public constructor(
    private readonly _options: LineOptions,
    private readonly _unpark: (group: string, holder: string, seq: string) => Promise<unknown>,
    private readonly _unstamp: (group: string, holder: string) => Promise<unknown>,
  ) {}

  /** Wake every entry of a script's `woke` list; the answer is how many were moved to the queue. */
  public async wakeAll(group: string, woke: unknown): Promise<number> {
    const entries = LineHandOff.entries(woke);
    const counts = await Promise.all(entries.map((entry) => this._wakeOne(group, entry)));
    return counts.reduce((sum, count) => sum + count, 0);
  }

  public emit(group: string, event: LineEvent): void {
    const hook = this._options.onLineEvent;
    if (hook !== undefined) {
      invokeHook(() => hook(group, event));
    }
  }

  /** The `woke` list of a script reply: a flat array of triples. Anything else is a broken reply. */
  public static entries(value: unknown): Array<{ holder: string; ticket: string; seq: string }> {
    if (!Array.isArray(value) || value.length % 3 !== 0) {
      throw new Error(`unexpected list of woken entries from a line script: ${String(value)}`);
    }
    const entries: Array<{ holder: string; ticket: string; seq: string }> = [];
    for (let index = 0; index < value.length; index += 3) {
      entries.push({
        holder: String(value[index]),
        ticket: String(value[index + 1]),
        seq: String(value[index + 2]),
      });
    }
    return entries;
  }

  private async _wakeOne(
    group: string,
    { holder, ticket, seq }: { holder: string; ticket: string; seq: string },
  ): Promise<number> {
    let outcome: WakeOutcome;
    try {
      // An entry without a ticket cannot be woken by anyone: it is treated as gone, not kept forever.
      outcome = ticket === '' ? WAKE_OUTCOME.gone : await this._options.wake(ticket);
      if (!LineHandOff._outcomes.has(outcome)) {
        throw new Error(`the waker returned ${String(outcome)}, not a value of WAKE_OUTCOME`);
      }
    } catch (error) {
      this.emit(group, { kind: 'wake-failed', error });
      return 0;
    }
    this.emit(group, { kind: 'wake', outcome });
    try {
      if (outcome === WAKE_OUTCOME.gone) {
        return await this.wakeAll(group, await this._unpark(group, holder, seq));
      }
      if (outcome === WAKE_OUTCOME.unwoken) {
        await this._unstamp(group, holder);
      }
    } catch (error) {
      this.emit(group, { kind: 'wake-failed', error });
    }
    return outcome === WAKE_OUTCOME.woken ? 1 : 0;
  }
}

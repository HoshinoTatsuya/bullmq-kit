import { ConcurrencyLimit } from './concurrency-limit';
import type { GoneEntry } from './gone-entry.type';
import { invokeHook } from './invoke-hook';
import { LINE_DEFAULTS } from './line-defaults.constant';
import type { LineEvent } from './line-event.type';
import type { LineFollowUps } from './line-follow-ups.type';
import type { LineOptions } from './line-options.type';
import type { ProbedEntry } from './probed-entry.type';
import { WAKE_OUTCOME } from './wake-outcome.constant';
import type { WakeOutcome } from './wake-outcome.type';
import type { WakeResult } from './wake-result.type';
import { WakeTimeoutError } from './wake-timeout.error';
import type { WokenEntry } from './woken-entry.type';

/**
 * Wakes the entries a line script returned and acts on what each wake found: a job on its way confirms
 * its entry (`transit`), an entry this process cannot wake gets its stamp cleared so that another process
 * wakes it at once, and gone jobs leave the line together.
 *
 * Gone entries are handled in ROUNDS, not one by one: the wakes of a round run concurrently, every entry
 * found gone is removed by one `unparkMany` script per `PRUNE_BATCH` entries (guarded by the sequence the
 * script saw), which hands off once and returns the next entitled entries — the next round. When a round
 * finds garbage, the same script also returns entries BEHIND the entitled ones for a look-ahead check
 * (`wake(ticket, { confirmed: true })`, which only reads where the job is), twice as many as were found
 * gone, up to `PRUNE_BATCH`: a line with thousands of removed jobs in front of a live one is cleared in
 * about log2(PRUNE_BATCH) + n / PRUNE_BATCH rounds instead of n sequential round trips. A call that waits
 * (`wakeAll`, a sweep) waits for at most `GONE_ROUNDS` rounds; the rest continues in the background.
 *
 * Wakes are DETACHED from the caller's path (`dispatch`): a waker that hangs (a queue's Redis that does
 * not answer) must not hold a claim, a park or a release that the group's Redis has already answered.
 * Each wake has `promoteRetryMs` to answer — after that its entry is due to be woken again anyway — and at
 * most `wakeConcurrency` waker calls of this instance (wakes and checks) are outstanding at once: the others
 * wait their turn, their deadline starts when they start, and a call abandoned at its deadline keeps its
 * place until it actually settles. When every place is held by such calls, one `wake-failed` says so, and
 * no wake of this instance starts until one of them settles (a waker whose calls never settle — a client
 * without a command timeout on a connection that froze — stops the wakes; the parked jobs then come back
 * by their safety delay). A wake still waiting for its place is not queued a second time: a newer stamp of
 * the same entry replaces the one it carries. Every stamp a STARTED wake did not see gets its own wake: a
 * newer stamp (a park that re-checked capacity while an older wake was still running) is never skipped,
 * the older wake's answer is stale and its follow-up changes nothing. Nothing here throws: a failed wake is reported and
 * the entry is woken again after `promoteRetryMs` by whoever touches the group next, or by the sweeper. A
 * failed look-ahead check changes nothing (the entry is woken when its turn comes). `settled()` waits for
 * everything in flight (shutdown, tests).
 */
export class LineHandOff {
  private static readonly _outcomes: ReadonlySet<string> = new Set(Object.values(WAKE_OUTCOME));
  private static readonly _timedOut: unique symbol = Symbol('timed out');
  private readonly _tasks = new Set<Promise<unknown>>();
  private readonly _limit: ConcurrencyLimit;
  /** Wakes waiting for their place, by group and holder: a newer stamp replaces the one a waiting wake carries. */
  private readonly _waiting = new Map<string, { entry: WokenEntry; result?: Promise<WakeResult> }>();
  /** Calls abandoned at their deadline that have not settled yet: each still holds its place. */
  private _abandoned = 0;

  public constructor(
    private readonly _options: LineOptions,
    private readonly _retryMs: number,
    private readonly _followUps: LineFollowUps,
    private readonly _wakeConcurrency: number,
  ) {
    this._limit = new ConcurrencyLimit(_wakeConcurrency);
  }

  /** Start the wakes of a script's `woke` list in the background; the answer is how many were started. */
  public dispatch(group: string, woke: unknown): number {
    const entries = LineHandOff.entries(woke);
    if (entries.length > 0) {
      this.track(this._rounds(group, entries, []));
    }
    return entries.length;
  }

  /**
   * Wake every entry and wait for the answers (each bounded by `promoteRetryMs`), including the rounds the
   * gone ones lead to, up to `GONE_ROUNDS`: how many were moved.
   */
  public async wakeAll(group: string, woke: unknown): Promise<number> {
    return await this._rounds(group, LineHandOff.entries(woke), []);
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

  /** The `probe` list of an `unparkMany` reply: a flat array of three items per entry. */
  public static probes(value: unknown): ProbedEntry[] {
    if (!Array.isArray(value) || value.length % 3 !== 0) {
      throw new Error(`unexpected list of entries to check from a line script: ${String(value)}`);
    }
    const entries: ProbedEntry[] = [];
    for (let index = 0; index < value.length; index += 3) {
      entries.push({
        holder: String(value[index]),
        ticket: String(value[index + 1]),
        seq: String(value[index + 2]),
      });
    }
    return entries;
  }

  /** Wake `wakes` and check `probes`, remove what is gone, repeat with what that entitles. */
  private async _rounds(group: string, first: WokenEntry[], firstProbes: ProbedEntry[]): Promise<number> {
    let wakes = first;
    let probes = firstProbes;
    let moved = 0;
    for (let round = 0; wakes.length > 0 || probes.length > 0; round += 1) {
      if (round >= LINE_DEFAULTS.GONE_ROUNDS) {
        // The waiting caller has waited enough; the line is still cleared, in the background.
        const [restWakes, restProbes] = [wakes, probes];
        this.track(this._rounds(group, restWakes, restProbes));
        break;
      }
      const [woken, checked] = await Promise.all([
        Promise.all(wakes.map((entry) => this._wakeOnce(group, entry))),
        Promise.all(probes.map((entry) => this._placed((hold) => this._probe(group, entry, hold)))),
      ]);
      const gone: GoneEntry[] = [];
      for (const result of woken) {
        moved += result.moved ? 1 : 0;
        if (result.gone !== null) {
          gone.push(result.gone);
        }
      }
      for (const result of checked) {
        if (result !== null) {
          gone.push(result);
        }
      }
      if (gone.length === 0) {
        break;
      }
      const next = await this._unparkGone(group, gone);
      wakes = next.wakes;
      probes = next.probes;
    }
    return moved;
  }

  /** Remove gone entries, `PRUNE_BATCH` per script; the next round's wakes and look-ahead checks. */
  private async _unparkGone(
    group: string,
    gone: readonly GoneEntry[],
  ): Promise<{ wakes: WokenEntry[]; probes: ProbedEntry[] }> {
    const wakes = new Map<string, WokenEntry>();
    const probes = new Map<string, ProbedEntry>();
    const probe = Math.min(LINE_DEFAULTS.PRUNE_BATCH, 2 * gone.length);
    for (let start = 0; start < gone.length; start += LINE_DEFAULTS.PRUNE_BATCH) {
      const batch = gone.slice(start, start + LINE_DEFAULTS.PRUNE_BATCH);
      try {
        const reply = await this._followUps.unparkMany(group, batch, probe);
        for (const entry of LineHandOff.entries(reply.woke)) {
          // A later script's stamp is the one that counts: its wake replaces the earlier one.
          wakes.set(entry.holder, entry);
          probes.delete(entry.holder);
        }
        for (const entry of LineHandOff.probes(reply.probe)) {
          if (!wakes.has(entry.holder)) {
            probes.set(entry.holder, entry);
          }
        }
      } catch (error) {
        // The entries stay; they are found gone again by the next wake or check.
        this.emit(group, { kind: 'wake-failed', error });
      }
    }
    // An earlier batch's look-ahead can return entries a later batch of the same round removed.
    const removed = new Set(gone.map(({ holder, seq }) => `${seq}:${holder}`));
    return {
      wakes: [...wakes.values()],
      probes: [...probes.values()].filter(({ holder, seq }) => !removed.has(`${seq}:${holder}`)),
    };
  }

  /**
   * Wake an entry, unless a wake of it is still waiting for its place: that one takes this newer stamp, and
   * this call shares its result (`gone` is handled by the round that owns the wake).
   */
  private async _wakeOnce(group: string, entry: WokenEntry): Promise<WakeResult> {
    const key = `${group}\n${entry.holder}`;
    const waiting = this._waiting.get(key);
    if (waiting?.result !== undefined) {
      waiting.entry = entry;
      return { moved: (await waiting.result).moved, gone: null };
    }
    const record: { entry: WokenEntry; result?: Promise<WakeResult> } = { entry };
    this._waiting.set(key, record);
    record.result = this._placed((hold) => {
      this._waiting.delete(key);
      return this._wake(group, record.entry, hold);
    });
    return await record.result;
  }

  /**
   * Run `work` in one of the `wakeConcurrency` places. A waker call it passes to `hold` keeps the place until
   * the call settles, even after `work` gave up on it at its deadline.
   */
  private async _placed<T>(work: (hold: (call: Promise<unknown>) => void) => Promise<T>): Promise<T> {
    const release = await this._limit.acquire();
    let outstanding: Promise<unknown> | undefined;
    try {
      return await work((call) => {
        outstanding = call;
      });
    } finally {
      if (outstanding === undefined) {
        release();
      } else {
        void outstanding.then(release, release);
      }
    }
  }

  private async _wake(
    group: string,
    { holder, ticket, seq, stamp }: WokenEntry,
    hold: (call: Promise<unknown>) => void,
  ): Promise<WakeResult> {
    // The stamp's mode (`notBefore:gen:mode:interval`): 0 — no wake of this entry was confirmed yet.
    const confirmed = stamp.split(':')[2] !== '0';
    let outcome: WakeOutcome;
    try {
      // An entry without a ticket cannot be woken by anyone: it is treated as gone, not kept forever.
      const answer = ticket === '' ? WAKE_OUTCOME.gone : await this._answer(group, ticket, confirmed, hold);
      if (!LineHandOff._outcomes.has(answer)) {
        throw new Error(`the waker returned ${String(answer)}, not a value of WAKE_OUTCOME`);
      }
      outcome = answer;
    } catch (error) {
      this.emit(group, { kind: 'wake-failed', error });
      return { moved: false, gone: null };
    }
    this.emit(group, { kind: 'wake', outcome });
    try {
      switch (outcome) {
        case WAKE_OUTCOME.gone:
          return { moved: false, gone: { holder, seq } };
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
    return { moved: outcome === WAKE_OUTCOME.woken, gone: null };
  }

  /** A look-ahead check of an entry that is not entitled yet: only `gone` leads anywhere. */
  private async _probe(
    group: string,
    { holder, ticket, seq }: ProbedEntry,
    hold: (call: Promise<unknown>) => void,
  ): Promise<GoneEntry | null> {
    if (ticket === '') {
      return { holder, seq };
    }
    try {
      return (await this._answer(group, ticket, true, hold)) === WAKE_OUTCOME.gone ? { holder, seq } : null;
    } catch {
      // A failed check changes nothing: the entry is woken when its turn comes.
      return null;
    }
  }

  /** Count an abandoned call until it settles; say once when such calls hold every place. */
  private _abandon(group: string, call: Promise<unknown>): void {
    this._abandoned += 1;
    const settled = () => {
      this._abandoned -= 1;
    };
    void call.then(settled, settled);
    if (this._abandoned === this._wakeConcurrency) {
      this.emit(group, {
        kind: 'wake-failed',
        error: new Error(
          `all ${this._wakeConcurrency} wake places (wakeConcurrency) are held by waker calls that did not answer ` +
            `within promoteRetryMs (${this._retryMs} ms): no wake of this instance starts until one of them ` +
            "settles. Give the waker's connections a command timeout",
        ),
      });
    }
  }

  /**
   * The waker's answer within `promoteRetryMs`; a synchronous throw counts as a rejection. The call is handed
   * to `hold`: abandoned at the deadline, it keeps its place until it settles.
   */
  private async _answer(
    group: string,
    ticket: string,
    confirmed: boolean,
    hold: (call: Promise<unknown>) => void,
  ): Promise<WakeOutcome> {
    let call: Promise<WakeOutcome>;
    try {
      call = Promise.resolve(this._options.wake(ticket, { confirmed }));
    } catch (error) {
      call = Promise.reject(error);
    }
    hold(call);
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
        this._abandon(group, call);
        throw new WakeTimeoutError(this._retryMs);
      }
      return answer;
    } finally {
      clearTimeout(timer);
    }
  }
}

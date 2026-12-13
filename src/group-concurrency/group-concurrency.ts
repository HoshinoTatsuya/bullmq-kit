import { LuaScript } from '../lua-script';
import { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import type { AcquireOutcome } from './acquire-outcome.type';
import type { AcquireManyResult, AcquireResult, GroupHolder, GroupLimit } from './acquire-result.type';
import type { ClaimOutcome } from './claim-outcome.type';
import type { ClaimResult } from './claim-result.type';
import type { ClaimSlot } from './claim-slot.type';
import { clientKeyPrefix } from './client-key-prefix';
import type { GroupConcurrencyOptions } from './group-concurrency-options.type';
import type { GroupConcurrencyRedis } from './group-concurrency-redis.type';
import type { GroupEvent } from './group-event.type';
import type { GroupPause } from './group-pause.type';
import { invokeHook } from './invoke-hook';
import { isAdmitted } from './is-admitted';
import { LINE_DEFAULTS } from './line-defaults.constant';
import type { LineEntry } from './line-entry.type';
import { LineHandOff } from './line-hand-off';
import type { LineOptions } from './line-options.type';
import { LINE_SCRIPTS } from './line-scripts.constant';
import type { LineSnapshot } from './line-snapshot.type';
import type { LineSummary } from './line-summary.type';
import type { LineSweepResult } from './line-sweep-result.type';
import type { ParkOptions } from './park-options.type';
import type { ParkResult } from './park-result.type';
import type { PauseOptions } from './pause-options.type';
import { redisHashTag } from './redis-hash-tag';
import { runLeased } from './run-leased';
import { GROUP_CONCURRENCY_SCRIPTS, SCRIPT_REPLY } from './scripts.constant';
import { settleWithin } from './settle-within';
import { SlotLease } from './slot-lease';
import { SlotLostError } from './slot-lost.error';
import { SlotWaiters } from './slot-waiters';
import type { WaitForSlotOptions } from './wait-for-slot-options.type';
import { WITH_SLOT } from './with-slot.constant';
import type { WithSlotResult } from './with-slot-result.type';

const OUTCOME_BY_REPLY: Readonly<Record<number, ClaimOutcome>> = {
  [SCRIPT_REPLY.limit]: ACQUIRE_OUTCOME.limit,
  [SCRIPT_REPLY.acquired]: ACQUIRE_OUTCOME.acquired,
  [SCRIPT_REPLY.held]: ACQUIRE_OUTCOME.held,
  [SCRIPT_REPLY.paused]: ACQUIRE_OUTCOME.paused,
  [SCRIPT_REPLY.full]: ACQUIRE_OUTCOME.full,
};

type Slot = { readonly limit: number; readonly ttlMs: number };

/**
 * A cap on concurrent jobs per group (tenant, project, IP), shared by all
 * replicas: state lives in Redis, decisions are made by atomic scripts.
 *
 * A group is a SET OF HOLDERS with a TTL (ZSET, score — the slot deadline), not a
 * counter. An `INCR`/`DECR` counter cannot be made idempotent: a release
 * comes from several places (each attempt's failure, the recovery safety net,
 * a retry), and an extra `DECR` handed out someone else's slot — measured: with a cap of 3, 5
 * jobs were running. Here a release is a `ZREM` of the holder (a repeat changes nothing), a repeated
 * acquire by the same holder does not spend a slot, and a crashed holder frees its slot
 * by TTL rather than never.
 *
 * The key is NEW compared to the old string counters: set commands on a
 * string key answer `WRONGTYPE` on every call right after a rollout.
 */
export class GroupConcurrency {
  private readonly _waiters: SlotWaiters | undefined;
  private readonly _line:
    | { readonly retryMs: number; readonly windowMs: number; readonly handOff: LineHandOff }
    | undefined;
  /** `sweepLines` walks the index with ZSCAN: every group present for a whole cycle is visited. */
  private _sweepCursor = '0';
  /** `lineSummary` walks the index the same way, so consecutive samples rotate through all groups. */
  private _summaryCursor = '0';

  public constructor(
    private readonly _redis: GroupConcurrencyRedis,
    private readonly _options: GroupConcurrencyOptions,
  ) {
    this._waiters = _options.subscriber === undefined ? undefined : new SlotWaiters(_options.subscriber);
    if (_options.prefix.trim() === '') {
      throw new Error('prefix is empty: group keys would collide with others');
    }
    // A Redis Cluster client (an ioredis Cluster carries isCluster) or an explicit
    // setting: without a hash tag the group keys of one `acquireMany` land in different
    // slots, and `CROSSSLOT` would surface only on the first call in production.
    const cluster = _options.cluster ?? (_redis as { isCluster?: unknown }).isCluster === true;
    // The tag is computed over the whole key: the ioredis client `keyPrefix` comes before the prefix.
    if (cluster && redisHashTag(`${clientKeyPrefix(_redis)}${_options.prefix}`) === null) {
      throw new Error(
        `prefix "${_options.prefix}" has no hash tag {…}: in Redis Cluster the group keys of acquireMany land in different ` +
          'slots (CROSSSLOT). The price of the tag is all groups on one shard.',
      );
    }
    this._line = _options.line === undefined ? undefined : this._resolveLine(_options.line);
  }

  /** Whether parking is configured (`line` in the options): `claim`, `park` and the hand-off need it. */
  public get hasLine(): boolean {
    return this._line !== undefined;
  }

  /**
   * Work in a slot: acquire (`acquireDetailed`), run while extending the slot every
   * `ttlMs / 3`, release in `finally`. The slot TTL no longer has to be fitted to the
   * duration of the work: "an hour to be safe" turned into an hour for the slot to come back after
   * a worker died, and "just enough" into an extra holder if the work ran long.
   * Here `ttlMs` is the time for the slot to come back after the process dies; set exactly that.
   *
   * If the slot is lost during the work, the work's signal is aborted with `SlotLostError`;
   * the work must listen to it. On a loss the call REJECTS even if the work
   * returned a value: `SlotLostDuringWorkError` (a subclass of `SlotLostError`,
   * the value is in `value`). The `acquired` outcome means "all of the work ran under the slot". A loss is: an extension answered "no
   * slot", OR an extension was not confirmed within `ttlMs − ttlMs/10` of sending the last
   * confirmed one (including when Redis does not answer at all: a frozen network,
   * a client with `maxRetriesPerRequest: null`). If the cap is reached, the work does not
   * start; the answer is `limit` with a hint. In a paused group it does not start either: `paused`.
   *
   * The `held` outcome means this holder already held the slot (an earlier acquire, a still-live
   * retry of the same job): `withSlot` extends it but does NOT release it — the one
   * who acquired it will release it, or it expires by TTL. Releasing here would give away someone else's slot.
   * The release in `finally` is bounded by the slot TTL: against an unavailable Redis it does not
   * hold the caller longer than the slot would have lived without it.
   *
   * `wait` — wait for a slot (`acquireWaiting`) up to `timeoutMs` instead of answering `limit`
   * right away; requires `subscriber` in the options.
   */
  public async withSlot<T>(
    group: string,
    holder: string,
    slot: Slot,
    work: (signal: AbortSignal) => Promise<T>,
    wait?: WaitForSlotOptions,
  ): Promise<WithSlotResult<T>> {
    const attempt =
      wait === undefined
        ? { sentAt: SlotLease.now(), result: await this.acquireDetailed(group, holder, slot) }
        : await this._acquireWaiting(group, holder, slot, wait);
    const { sentAt, result: taken } = attempt;
    if (!isAdmitted(taken.outcome)) {
      return { outcome: taken.outcome, retryAfterMs: taken.retryAfterMs };
    }
    const value = await this._runLeased(
      group,
      holder,
      slot.ttlMs,
      sentAt,
      work,
      taken.outcome === ACQUIRE_OUTCOME.acquired,
    );
    return { outcome: taken.outcome, value };
  }

  /**
   * Work in a slot that was ALREADY taken (by `claim` or `acquireOrPark`), passing the outcome of that
   * take: renew it every `ttlMs / 3`, abort the work's signal on loss, and release in `finally` — on
   * success, on failure and on loss — only if the take answered `acquired`. On `held` the slot was already
   * this holder's before the take (another run of the same job: BullMQ handed a stalled job to a second
   * worker while the first still works); as in `withSlot`, it is renewed but not released, because
   * releasing would give away the other run's slot. The one who acquired it releases it, or it expires by
   * TTL.
   *
   * The lease starts with a renewal, so it counts from a confirmed moment rather than from the earlier
   * claim (one more script per job); if that renewal finds no slot (it expired, `clear`), the work does not
   * start and the call rejects with `SlotLostError`. A loss during the work rejects with
   * `SlotLostDuringWorkError`, as in `withSlot`.
   */
  public async withAcquiredSlot<T>(
    group: string,
    holder: string,
    taken: ClaimOutcome,
    ttlMs: number,
    work: (signal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    if (!isAdmitted(taken)) {
      throw new Error(
        `withAcquiredSlot: the take answered ${String(taken)} — there is no slot to work in (pass the outcome of claim/acquireOrPark)`,
      );
    }
    const sentAt = SlotLease.now();
    if (!(await this.heartbeat(group, holder, ttlMs))) {
      throw new SlotLostError(
        group,
        holder,
        'there is no slot to work in (expired or removed before the work)',
      );
    }
    return await this._runLeased(group, holder, ttlMs, sentAt, work, taken === ACQUIRE_OUTCOME.acquired);
  }

  /**
   * Resolves when the wakes this instance started (and their follow-up scripts) have settled. Wakes run in
   * the background so that a waker that hangs never holds a claim, park or release; call this before
   * closing the connections the waker uses (a shutdown) or before reading what the wakes did (a test).
   * Every wake is bounded by `promoteRetryMs`. Without `line` it resolves at once.
   */
  public async wakesSettled(): Promise<void> {
    await this._line?.handOff.settled();
  }

  /**
   * Acquire a group slot for a holder for `ttlMs`. `limit` is an integer ≥ 0 or
   * `Infinity` (no cap; holders are still recorded — `count` reads
   * them). 0 means the group is closed: any new holder is refused.
   */
  public async acquire(group: string, holder: string, slot: Slot): Promise<AcquireOutcome> {
    return (await this.acquireDetailed(group, holder, slot)).outcome;
  }

  /** Like `acquire`, plus a `retryAfterMs` hint on `limit` — when a slot frees up by TTL. */
  public async acquireDetailed(group: string, holder: string, slot: Slot): Promise<AcquireResult> {
    return await this._take(GROUP_CONCURRENCY_SCRIPTS.acquire, group, holder, slot);
  }

  /**
   * Reserve a slot for preparing the work: like `acquire`, but a slot the
   * holder already holds is NOT extended (`held`, the TTL stays). The reservation is
   * shorter than the working TTL: extending with it would shorten the slot of work in progress.
   * After preparation the slot is moved to the working TTL with a plain `acquire`.
   */
  public async reserve(group: string, holder: string, slot: Slot): Promise<AcquireOutcome> {
    return (await this.reserveDetailed(group, holder, slot)).outcome;
  }

  /** Like `reserve`, plus a `retryAfterMs` hint on `limit`. */
  public async reserveDetailed(group: string, holder: string, slot: Slot): Promise<AcquireResult> {
    return await this._take(GROUP_CONCURRENCY_SCRIPTS.reserve, group, holder, slot);
  }

  /**
   * Acquire the holder's slots in SEVERAL groups with one script: all or nothing
   * (project AND tenant AND IP). A refusal of any one group (its cap, or a pause) changes nothing — neither
   * new slots nor the TTLs of slots already held. Slots the holder already holds
   * are extended, as with `acquire`. Release with `release` for each group.
   * In Redis Cluster the prefix must carry a hash tag (see `prefix`).
   */
  public async acquireMany(
    holder: string,
    groups: readonly GroupLimit[],
    ttlMs: number,
  ): Promise<AcquireManyResult> {
    if (groups.length === 0) {
      throw new Error('acquireMany: the group list is empty');
    }
    const keys = groups.map(({ group }) => this._key(group));
    if (new Set(keys).size !== keys.length) {
      throw new Error('acquireMany: a group is repeated — its slot would be counted twice');
    }
    const limits = groups.map(({ limit }) => GroupConcurrency._limitArg(limit));
    // With `line` the groups' line deadlines follow: their parked entries go first.
    const lineKeys = this._line === undefined ? [] : groups.map(({ group }) => this._deadlinesKey(group));
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.acquireMany,
      keys.length + 1 + lineKeys.length,
      ...keys,
      this._pauseKeys()[0],
      ...lineKeys,
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(ttlMs),
      ...limits,
      ...groups.map(({ group }) => group),
    );
    if (!Array.isArray(reply) || reply.length !== 3 || !Array.isArray(reply[2])) {
      throw new Error(`unexpected reply from the group acquire script: ${String(reply)}`);
    }
    const codes = (reply[2] as unknown[]).map((code) => GroupConcurrency._acquireOutcome(code));
    if (codes.length !== groups.length) {
      throw new Error(
        `unexpected reply from the group acquire script: ${codes.length} codes for ${groups.length} groups`,
      );
    }
    if (Number(reply[0]) === SCRIPT_REPLY.manyBlocked) {
      const blocked = groups.flatMap(({ group }, index) => {
        const code = codes[index] as AcquireOutcome;
        return isAdmitted(code) ? [] : [{ group, code }];
      });
      for (const { group, code } of blocked) {
        this._notify(group, code);
      }
      return {
        outcome: blocked.some(({ code }) => code === ACQUIRE_OUTCOME.paused)
          ? ACQUIRE_OUTCOME.paused
          : ACQUIRE_OUTCOME.limit,
        retryAfterMs: GroupConcurrency._retryAfter(reply[1]),
        blockedBy: blocked.map(({ group }) => group),
      };
    }
    for (const [index, { group }] of groups.entries()) {
      this._notify(group, codes[index] as AcquireOutcome);
    }
    return {
      outcome: codes.includes(ACQUIRE_OUTCOME.acquired) ? ACQUIRE_OUTCOME.acquired : ACQUIRE_OUTCOME.held,
      retryAfterMs: null,
      blockedBy: [],
    };
  }

  /** Extend the holder's LIVE slot. `false` means there is no slot (released or expired): acquire again via `acquire`. */
  public async heartbeat(group: string, holder: string, ttlMs: number): Promise<boolean> {
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.heartbeat,
      1,
      this._key(group),
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(ttlMs),
    );
    return Number(reply) === 1;
  }

  /** Release the holder's slot. Idempotent: a repeat or a release by another path gives nothing away. `true` means the slot existed. */
  public async release(group: string, holder: string): Promise<boolean> {
    const line = this._line;
    if (line !== undefined) {
      const reply = await LuaScript.run(
        this._redis,
        LINE_SCRIPTS.releaseHandOff,
        12,
        ...this._lineKeys(group),
        this._queueKey(group),
        this._queueDeadlineKey(group),
        GroupConcurrency._holder(holder),
        this._channel(group),
        line.retryMs,
        line.windowMs,
        group,
      );
      const [removed, woke] = this._lineReply(group, reply, 3);
      line.handOff.dispatch(group, woke);
      return Number(removed) === 1;
    }
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.releaseNotify,
      4,
      this._key(group),
      this._queueKey(group),
      this._queueDeadlineKey(group),
      this._pauseKeys()[0],
      GroupConcurrency._holder(holder),
      this._channel(group),
      group,
    );
    return Number(reply) === 1;
  }

  /**
   * Pause a group: from now on no new slot is handed out in it by any path — `acquire`, `reserve`, their
   * `Detailed` versions, `withSlot`, `acquireMany` (all or nothing: one paused group refuses the whole
   * set), `acquireWaiting`, `claim`, and no release, park or sweep wakes a job of its line that was not
   * woken yet (the jobs woken before the pause go on being checked, so one that waits in its queue through
   * the pause keeps its place). Each answers `paused`.
   * Holders already running keep their slots and renew them (`heartbeat`, `withSlot`'s lease, a repeated
   * take answers `held`); a pause never cancels work. Parked jobs keep their places, new ones keep
   * parking in order, waiters keep waiting; `resume` wakes them.
   *
   * `forMs` — the pause ends by itself after that long (Redis server time); without it only `resume` ends
   * it. Pausing a paused group keeps its start and sets the new end. Pausing a group whose timed pause has
   * already ended starts a new pause; the end of the old one is reported first (`resumed` with
   * `expired: true`), if nothing reported it yet. Works without `line`. Every instance on the prefix must
   * be 0.13 or later: an older one does not see pauses.
   */
  public async pause(group: string, options: PauseOptions = {}): Promise<GroupPause> {
    this._key(group);
    const forMs = options.forMs;
    if (forMs !== undefined && (!Number.isSafeInteger(forMs) || forMs <= 0)) {
      throw new Error(`pause: forMs must be a positive integer of ms, got ${forMs}`);
    }
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.pause,
      2,
      ...this._pauseKeys(),
      group,
      forMs ?? 0,
    );
    if (!Array.isArray(reply) || reply.length !== 3) {
      throw new Error(`unexpected reply from the pause script: ${String(reply)}`);
    }
    const pause = GroupConcurrency._pause(group, reply[0], reply[1]);
    if (Number(reply[2]) === 1) {
      this._groupEvent(group, { kind: 'resumed', expired: true });
    }
    this._groupEvent(group, { kind: 'paused', until: pause.until });
    return pause;
  }

  /**
   * End a group's pause. With `line` the entitled heads of its line are woken at once (by the line's last
   * limit), and the first waiter of `acquireWaiting` is woken (the one that takes a slot wakes the next
   * ones). An instance without `line` wakes the waiters only; the line is then handed off by the next
   * release, claim or sweep in the group. `true` means this call ended a live pause. A timed pause whose
   * end has passed is no longer live: the call answers `false`, but if nothing has cleaned that pause up
   * yet it still wakes as above (nobody did since the pause ended) and reports the end once (`resumed`
   * with `expired: true`).
   */
  public async resume(group: string): Promise<boolean> {
    this._key(group);
    const line = this._line;
    // 1 — a live pause was ended, 2 — the pause had ended by itself (reported here), 0 — none.
    let was: number;
    if (line !== undefined) {
      const reply = await LuaScript.run(
        this._redis,
        LINE_SCRIPTS.resume,
        13,
        ...this._lineKeys(group),
        this._queueKey(group),
        this._queueDeadlineKey(group),
        this._pauseKeys()[1],
        group,
        this._channel(group),
        line.retryMs,
        line.windowMs,
      );
      const [paused, woke] = this._lineReply(group, reply, 3);
      line.handOff.dispatch(group, woke);
      was = Number(paused);
    } else {
      const reply = await LuaScript.run(
        this._redis,
        GROUP_CONCURRENCY_SCRIPTS.resume,
        4,
        ...this._pauseKeys(),
        this._queueKey(group),
        this._queueDeadlineKey(group),
        group,
        this._channel(group),
      );
      was = Number(reply);
    }
    if (was === 1 || was === 2) {
      this._groupEvent(group, { kind: 'resumed', expired: was === 2 });
    }
    return was === 1;
  }

  /** The group's pause, or `null` if it is not paused (never was, was resumed, or its pause is over). */
  public async paused(group: string): Promise<GroupPause | null> {
    this._key(group);
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.pauseState,
      2,
      ...this._pauseKeys(),
      group,
    );
    if (!Array.isArray(reply) || (reply.length !== 0 && reply.length !== 2)) {
      throw new Error(`unexpected reply from the pause state script: ${String(reply)}`);
    }
    return reply.length === 0 ? null : GroupConcurrency._pause(group, reply[0], reply[1]);
  }

  /**
   * Every paused group of the prefix, for operators (what is stopped, since when, until when). Pauses whose
   * end has passed are removed here and reported once (`onGroupEvent`, `resumed` with `expired: true`).
   * One call reads the whole list: pauses are set by operators, not by traffic.
   */
  public async pausedGroups(): Promise<GroupPause[]> {
    return (await this._pauses(true)).list;
  }

  /**
   * Wait for a slot instead of polling: waiters join the group's queue (in order of
   * arrival), and freeing a slot (`release`) wakes the FIRST waiter
   * by publishing to the group's channel. A free slot goes to waiters in order:
   * a holder takes it only if its place in the queue is less than the number of
   * free slots. A slot freed by TTL (the holder died) or by `clear`
   * publishes nothing — it is picked up by the safety re-check (`pollMs`).
   *
   * Not obtained within `timeoutMs` or cancelled (`signal`) — the `limit` outcome with
   * a hint, and the waiter leaves the queue. Requires `subscriber` in the options
   * (a separate connection: in subscribe mode it accepts no other commands).
   * A plain `acquire` does not respect the queue: they can be mixed in one group,
   * but then the order holds only among the waiters.
   */
  public async acquireWaiting(
    group: string,
    holder: string,
    slot: Slot,
    options: WaitForSlotOptions,
  ): Promise<AcquireResult> {
    return (await this._acquireWaiting(group, holder, slot, options)).result;
  }

  /** Number of live holders of the group (expired ones are removed by the same call). */
  public async count(group: string): Promise<number> {
    return Number(await LuaScript.run(this._redis, GROUP_CONCURRENCY_SCRIPTS.count, 1, this._key(group)));
  }

  /**
   * Live holders of the group with their remaining TTL, by ascending deadline — for
   * figuring out "who holds the slots". Expired ones are removed by the same call.
   */
  public async holders(group: string): Promise<GroupHolder[]> {
    const reply = await LuaScript.run(this._redis, GROUP_CONCURRENCY_SCRIPTS.holders, 1, this._key(group));
    if (!Array.isArray(reply) || reply.length % 2 !== 0) {
      throw new Error(`unexpected reply from the holders script: ${String(reply)}`);
    }
    const holders: GroupHolder[] = [];
    for (let index = 0; index < reply.length; index += 2) {
      holders.push({ holder: String(reply[index]), expiresInMs: Number(reply[index + 1]) });
    }
    return holders;
  }

  /**
   * Remove ALL holders of the group (admin: stuck slots after an incident).
   * Working holders lose their slots: their `heartbeat` returns `false`,
   * and new ones enter the group — the cap is exceeded while they work.
   * The answer is how many live holders were removed.
   */
  public async clear(group: string): Promise<number> {
    return Number(await LuaScript.run(this._redis, GROUP_CONCURRENCY_SCRIPTS.clear, 1, this._key(group)));
  }

  /**
   * Parking, step 1: the line-aware take. A holder takes a slot iff it already holds one (`held`) or the
   * group is not paused and its place in the group's hand-off order is below the number of free slots. The
   * order is by priority, FIFO within one (`entry.priority`, BullMQ's convention: 0 first, then 1, 2, …): a
   * caller with an entry that is not in the line stands behind every entry of its priority or a higher one,
   * a caller without an entry at the end, so neither overtakes a parked job of its own priority. Admitted, it
   * leaves the line, and the next entitled entries are woken (several slots may be free). With an empty line
   * it is `acquireDetailed`.
   *
   * With `entry`, a refused caller (`limit`, or `paused`: a paused group's jobs park in order) enters the
   * line in the same script (or keeps its place, moved to `entry.priority`, if it is already there) and
   * gets its `seq`; make it wakeable by the ticket, then confirm with `park`, or leave with `unpark`. A line
   * that already holds `slot.maxLineLength` entries takes no new one: the answer is `full` (no `seq`), and
   * a `full` line event is reported. Requires `line` in the options.
   */
  public async claim(
    group: string,
    holder: string,
    slot: ClaimSlot,
    entry?: LineEntry,
  ): Promise<ClaimResult> {
    const line = this._requireLine('claim');
    if (entry !== undefined && entry.ticket === '') {
      throw new Error('claim: the ticket is empty — nothing could wake the entry');
    }
    const priority = GroupConcurrency._priority(entry?.priority ?? 0);
    const cap = GroupConcurrency._lineCap(slot.maxLineLength ?? Number.POSITIVE_INFINITY);
    const reply = await LuaScript.run(
      this._redis,
      LINE_SCRIPTS.claim,
      10,
      ...this._lineKeys(group),
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(slot.ttlMs),
      GroupConcurrency._limitArg(slot.limit),
      line.retryMs,
      line.windowMs,
      group,
      entry?.ticket ?? '',
      entry === undefined ? 0 : GroupConcurrency._ttl(entry.safetyDelayMs) + line.windowMs,
      priority,
      cap,
    );
    const [code, after, position, seq, other, length, woke] = this._lineReply(group, reply, 8);
    const outcome = GroupConcurrency._outcome(code);
    this._notify(group, outcome);
    if (seq !== '') {
      line.handOff.emit(group, { kind: 'parked', position: Number(position) });
    }
    if (outcome === ACQUIRE_OUTCOME.full) {
      line.handOff.emit(group, { kind: 'full', length: Number(length), maxLineLength: cap });
    }
    line.handOff.dispatch(group, woke);
    if (entry !== undefined && typeof other === 'string' && other !== '') {
      await this._elsewhere(group, other, entry.ticket, !isAdmitted(outcome));
    }
    return isAdmitted(outcome)
      ? { outcome, retryAfterMs: null, position: null, seq: null }
      : {
          outcome,
          retryAfterMs: GroupConcurrency._retryAfter(after),
          position: Number(position),
          seq: seq === '' ? null : Number(seq),
        };
  }

  /**
   * Parking, step 2: confirm the entry a refused `claim` entered, once the holder can be woken by its
   * ticket (for BullMQ: after `moveToDelayed`). The same script re-checks capacity and may wake the caller
   * at once, so a slot that freed between the refusal and now is not lost. Only the entry of `seq` is
   * confirmed: if it is gone (its job was woken and admitted elsewhere meanwhile), nothing is entered
   * again and `position` is `null`.
   */
  public async park(group: string, holder: string, options: ParkOptions): Promise<ParkResult> {
    const line = this._requireLine('park');
    if (!Number.isSafeInteger(options.seq) || options.seq <= 0) {
      throw new Error(`park: seq must be the sequence from the refused claim, got ${options.seq}`);
    }
    const args = [
      GroupConcurrency._holder(holder),
      options.seq,
      GroupConcurrency._limitArg(options.limit),
      GroupConcurrency._ttl(options.safetyDelayMs) + line.windowMs,
      line.retryMs,
      line.windowMs,
      group,
    ] as const;
    const keys = this._lineKeys(group);
    let reply: unknown;
    try {
      reply = await LuaScript.run(this._redis, LINE_SCRIPTS.park, 10, ...keys, ...args);
    } catch (error) {
      line.handOff.emit(group, { kind: 'park-failed', error });
      throw error;
    }
    const [position, woke] = this._lineReply(group, reply, 3);
    return {
      position: Number(position) < 0 ? null : Number(position),
      woke: line.handOff.dispatch(group, woke),
    };
  }

  /**
   * Leave the group's line (the job is gone or will not come back). With `seq` only the entry of that
   * incarnation is removed. Entries entitled by the removal are woken. `true` means an entry was removed.
   */
  public async unpark(group: string, holder: string, seq?: number): Promise<boolean> {
    const line = this._requireLine('unpark');
    const reply = await this._unparkScript(group, holder, seq === undefined ? '' : String(seq));
    const [removed, woke] = this._lineReply(group, reply, 3);
    line.handOff.dispatch(group, woke);
    return Number(removed) === 1;
  }

  /**
   * The group's line: length, entitled and woken entries, free slots by the last limit seen, the age of
   * its oldest entry, whether the group is paused.
   */
  public async line(group: string): Promise<LineSnapshot> {
    const [snapshot] = await this._snapshots([group]);
    if (snapshot === undefined) {
      throw new Error('unexpected reply from the line snapshot script: no snapshot');
    }
    return snapshot;
  }

  /**
   * Totals over the lines of this prefix, for metrics: the index is read with ZSCAN, then one script per
   * `LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT` groups, about `maxGroups` distinct groups (whole ZSCAN pages;
   * `sampled` says how many). The cursor is kept in this instance: with more groups than `maxGroups`,
   * consecutive calls rotate through the index, so every group is in some sample — `parked`,
   * `inTransit` and `longest` describe the sampled groups only, and a whole picture takes
   * `groups / maxGroups` calls. Raise `maxGroups` above the number of groups for exact totals.
   *
   * `oldestAgeMs` is exact over ALL groups of the prefix in every call: the line scripts keep each group's
   * head in a heads index (`~lh`, one `ZADD` per script), and the summary reads its oldest members and
   * re-reads their lines (one more script per `LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT` candidates), since a
   * stored head whose entry expired unpruned is older than the line's live head. More rounds are needed
   * only while the oldest stored heads keep turning out expired (at most `LINE_DEFAULTS.HEAD_ROUNDS`).
   */
  public async lineSummary({
    maxGroups = LINE_DEFAULTS.SUMMARY_MAX_GROUPS,
  }: {
    readonly maxGroups?: number;
  } = {}): Promise<LineSummary> {
    GroupConcurrency._positive('maxGroups', maxGroups);
    const groups = new Set<string>();
    let size = 0;
    let cursor = this._summaryCursor;
    let wraps = cursor === '0' ? 1 : 0;
    for (;;) {
      const page = await this._indexPage(cursor, maxGroups - groups.size);
      for (const name of page.names) {
        groups.add(name);
      }
      size = page.size;
      cursor = page.next;
      if (cursor === '0') {
        wraps += 1;
      }
      // Stop at enough groups, at all of them, or once the walk is back where it began.
      if (groups.size >= Math.min(maxGroups, size) || (cursor === '0' && wraps >= 2)) {
        break;
      }
    }
    this._summaryCursor = cursor;
    const snapshots = await this._snapshots([...groups]);
    const heads = snapshots.flatMap(({ oldestAgeMs }) => (oldestAgeMs === null ? [] : [oldestAgeMs]));
    const oldest = await this._oldestHeadAgeMs();
    const sampledOldest = heads.length === 0 ? null : Math.max(...heads);
    const pauses = await this._pauses(false);
    return {
      groups: size,
      sampled: snapshots.length,
      parked: snapshots.reduce((sum, { length }) => sum + length, 0),
      inTransit: snapshots.reduce((sum, { inTransit }) => sum + inTransit, 0),
      oldestAgeMs:
        oldest === null ? sampledOldest : sampledOldest === null ? oldest : Math.max(oldest, sampledOldest),
      longest: snapshots.reduce((max, { length }) => Math.max(max, length), 0),
      pausedGroups: pauses.count,
      oldestPauseAgeMs: pauses.oldestAgeMs,
    };
  }

  /**
   * The pauses of the prefix: removes (and reports once) the ones whose end has passed, counts the live
   * ones and the age of the oldest; with `list`, every live pause.
   */
  private async _pauses(
    list: boolean,
  ): Promise<{ count: number; oldestAgeMs: number | null; list: GroupPause[] }> {
    let reply: unknown[];
    let ended: unknown[];
    // One script removes at most a batch of ended pauses; until a call removed fewer, the counts and the
    // list could still hold ended ones.
    do {
      const raw = await LuaScript.run(
        this._redis,
        GROUP_CONCURRENCY_SCRIPTS.pauses,
        2,
        ...this._pauseKeys(),
        list ? '1' : '0',
      );
      if (!Array.isArray(raw) || raw.length !== 4 || !Array.isArray(raw[0]) || !Array.isArray(raw[3])) {
        throw new Error(`unexpected reply from the pauses script: ${String(raw)}`);
      }
      reply = raw;
      ended = raw[0] as unknown[];
      for (const group of ended) {
        this._groupEvent(String(group), { kind: 'resumed', expired: true });
      }
    } while (ended.length >= LINE_DEFAULTS.PAUSE_PRUNE_BATCH);
    const items = reply[3] as unknown[];
    const pauses: GroupPause[] = [];
    for (let index = 0; index + 2 < items.length; index += 3) {
      pauses.push(GroupConcurrency._pause(String(items[index]), items[index + 1], items[index + 2]));
    }
    const age = Number(reply[2]);
    return { count: Number(reply[1]), oldestAgeMs: age < 0 ? null : age, list: pauses };
  }

  /**
   * The age of the oldest live head of the prefix, from the heads index. A stored head is never younger
   * than the line's live head (pruning an expired entry only moves the head later), so once the oldest
   * re-read candidate is at least as old as the youngest stored candidate, no other group can be older.
   */
  private async _oldestHeadAgeMs(): Promise<number | null> {
    const count = LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT;
    let best: number | null = null;
    for (let round = 0; round < LINE_DEFAULTS.HEAD_ROUNDS; round += 1) {
      const reply = await LuaScript.run(this._redis, LINE_SCRIPTS.heads, 5, ...this._prefixKeys(), count);
      if (
        !Array.isArray(reply) ||
        reply.length !== 2 ||
        !Array.isArray(reply[0]) ||
        reply[0].length % 2 !== 0
      ) {
        throw new Error(`unexpected reply from the line heads script: ${String(reply)}`);
      }
      const pairs = reply[0] as unknown[];
      if (pairs.length === 0) {
        return best;
      }
      const names: string[] = [];
      let youngestStored = Number.POSITIVE_INFINITY;
      for (let index = 0; index < pairs.length; index += 2) {
        names.push(String(pairs[index]));
        youngestStored = Math.min(youngestStored, Number(pairs[index + 1]));
      }
      for (const { oldestAgeMs } of await this._snapshots(names)) {
        if (oldestAgeMs !== null && (best === null || oldestAgeMs > best)) {
          best = oldestAgeMs;
        }
      }
      if (Number(reply[1]) <= names.length || (best !== null && best >= youngestStored)) {
        return best;
      }
    }
    return best;
  }

  /**
   * One sweep call: up to about `maxGroups` groups of the line index (a ZSCAN cursor kept in this
   * instance, so repeated calls cycle through all groups; `cycleDone` says the cursor wrapped), each
   * pruned and handed off by its last limit, with the due checks of woken entries. Heals what no release
   * woke: a slot freed by expiry or `clear`, a raised limit, a process that died between its script and
   * its wake. `LineSweeper` makes as many calls per pass as a whole cycle needs.
   *
   * At the start of a cycle, pauses whose end has passed are removed and reported (`onGroupEvent`), and their lines handed off like
   * any other. With `lease`, the call first takes or renews the prefix's sweep lease (`<prefix>~lsweep`, held by
   * `token` for `ttlMs`); if another token holds it, nothing is swept and `skipped` is `true`. That is
   * how `LineSweeper({ exclusive: true })` keeps one sweeper per prefix.
   */
  public async sweepLines({
    maxGroups = LINE_DEFAULTS.SWEEP_MAX_GROUPS,
    lease,
  }: {
    readonly maxGroups?: number;
    readonly lease?: { readonly token: string; readonly ttlMs: number };
  } = {}): Promise<LineSweepResult> {
    const line = this._requireLine('sweepLines');
    GroupConcurrency._positive('maxGroups', maxGroups);
    if (lease !== undefined) {
      if (lease.token === '') {
        throw new Error('sweepLines: the lease token is empty');
      }
      const held = await LuaScript.run(
        this._redis,
        LINE_SCRIPTS.sweepLease,
        1,
        `${this._options.prefix}~lsweep`,
        lease.token,
        GroupConcurrency._ttl(lease.ttlMs),
      );
      if (Number(held) !== 1) {
        return { groups: 0, woke: 0, expired: 0, cycleDone: false, skipped: true };
      }
    }
    // Pauses over by time are reported once per cycle (not per call of a pass): the sweep hands their lines off.
    if (this._sweepCursor === '0') {
      await this._pauses(false);
    }
    const page = await this._indexPage(this._sweepCursor, maxGroups);
    this._sweepCursor = page.next;
    const { woke, expired } = await this._sweep([...new Set(page.names)], line);
    return { groups: new Set(page.names).size, woke, expired, cycleDone: page.next === '0', skipped: false };
  }

  /** Sweep these groups: prune, hand off by the last limit, wait for the wakes (each bounded). */
  private async _sweep(
    groups: readonly string[],
    line: { readonly retryMs: number; readonly windowMs: number; readonly handOff: LineHandOff },
  ): Promise<{ woke: number; expired: number }> {
    let woke = 0;
    let expired = 0;
    for (let start = 0; start < groups.length; start += LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT) {
      const batch = groups.slice(start, start + LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT);
      const reply = await LuaScript.run(
        this._redis,
        LINE_SCRIPTS.sweep,
        5 + batch.length * 5,
        ...this._prefixKeys(),
        ...batch.flatMap((group) => this._lineKeys(group).slice(5)),
        line.retryMs,
        line.windowMs,
        ...batch,
      );
      if (!Array.isArray(reply) || reply.length !== batch.length) {
        throw new Error(`unexpected reply from the line sweep script: ${String(reply)}`);
      }
      const results = await Promise.all(
        batch.map(async (group, index) => {
          const [removed, list] = this._groupPart(group, reply[index]);
          return { removed, woken: await line.handOff.wakeAll(group, list) };
        }),
      );
      for (const { removed, woken } of results) {
        expired += removed;
        woke += woken;
      }
    }
    return { woke, expired };
  }

  /**
   * A job's ticket had an entry in group `other` when it claimed in `group`. Refused here (it enters this
   * line), the other entry is removed: a job waits in one line at a time, and an entry left in the old
   * group (the group came from data that changed) would keep promoting a job parked here. Admitted here,
   * the other entry is marked `away`: kept for `promoteRetryMs` (a job taking several groups in a row
   * claims that one next), never renewed, so it does not reserve a slot while the job runs here.
   */
  private async _elsewhere(group: string, other: string, ticket: string, refused: boolean): Promise<void> {
    const line = this._requireLine('claim');
    try {
      if (refused) {
        const reply = await LuaScript.run(
          this._redis,
          LINE_SCRIPTS.leave,
          10,
          ...this._lineKeys(other),
          ticket,
          line.retryMs,
          line.windowMs,
          other,
        );
        const [removed, woke] = this._lineReply(other, reply, 3);
        if (Number(removed) === 1) {
          line.handOff.emit(group, { kind: 'moved', from: other });
        }
        line.handOff.dispatch(other, woke);
      } else {
        const reply = await LuaScript.run(
          this._redis,
          LINE_SCRIPTS.away,
          10,
          ...this._lineKeys(other),
          ticket,
          line.retryMs,
          other,
        );
        if (!Array.isArray(reply) || reply.length !== 2) {
          throw new Error(`unexpected reply from the line away script: ${String(reply)}`);
        }
        const expired = Number(reply[1]);
        if (expired > 0) {
          this._reportExpired(other, expired);
        }
      }
    } catch (error) {
      // The other group's entry expires by its deadline; this claim's answer stands.
      line.handOff.emit(group, { kind: 'wake-failed', error });
    }
  }

  /**
   * Sweeps of one group in a row after a script removed a full batch of expired entries: until the rest is
   * removed, a rank in that line still counts them, and the hand-off is due once they are gone.
   */
  private async _drain(group: string): Promise<void> {
    const line = this._requireLine('sweepLines');
    for (let round = 0; round < LINE_DEFAULTS.PRUNE_FOLLOW_UPS; round += 1) {
      const { expired } = await this._sweep([group], line);
      if (expired < LINE_DEFAULTS.PRUNE_BATCH) {
        return;
      }
    }
  }

  private _resolveLine(options: LineOptions): {
    readonly retryMs: number;
    readonly windowMs: number;
    readonly handOff: LineHandOff;
  } {
    if (typeof options.wake !== 'function') {
      throw new Error('line.wake must be a function (for BullMQ jobs: bullmqWaker from /bullmq)');
    }
    const retryMs = GroupConcurrency._timer(
      'line.promoteRetryMs',
      options.promoteRetryMs ?? LINE_DEFAULTS.PROMOTE_RETRY_MS,
    );
    const windowMs = GroupConcurrency._timer(
      'line.claimWindowMs',
      options.claimWindowMs ?? LINE_DEFAULTS.CLAIM_WINDOW_MS,
    );
    if (windowMs < retryMs) {
      // A woken entry would lose its place before anyone woke it a second time.
      throw new Error(`line.claimWindowMs (${windowMs}) is less than line.promoteRetryMs (${retryMs})`);
    }
    const wakeConcurrency = options.wakeConcurrency ?? LINE_DEFAULTS.WAKE_CONCURRENCY;
    GroupConcurrency._positive('line.wakeConcurrency', wakeConcurrency);
    const handOff = new LineHandOff(
      options,
      retryMs,
      {
        unparkMany: async (group, gone, probe) => {
          const reply = await LuaScript.run(
            this._redis,
            LINE_SCRIPTS.unparkMany,
            10,
            ...this._lineKeys(group),
            retryMs,
            windowMs,
            group,
            probe,
            ...gone.flatMap(({ holder, seq }) => [holder, seq]),
          );
          if (
            !Array.isArray(reply) ||
            reply.length !== 4 ||
            !Array.isArray(reply[2]) ||
            !Array.isArray(reply[3])
          ) {
            throw new Error(`unexpected reply from the line unparkMany script: ${String(reply)}`);
          }
          const expired = Number(reply[1]);
          if (expired > 0) {
            this._reportExpired(group, expired);
          }
          return { woke: reply[2], probe: reply[3] };
        },
        unstamp: (group, holder, stamp) =>
          LuaScript.run(this._redis, LINE_SCRIPTS.unstamp, 1, this._lineMetaKey(group), holder, stamp),
        transit: (group, holder, seq, stamp) =>
          LuaScript.run(
            this._redis,
            LINE_SCRIPTS.transit,
            10,
            ...this._lineKeys(group),
            holder,
            seq,
            stamp,
            retryMs,
            windowMs,
            group,
          ),
      },
      wakeConcurrency,
    );
    return { retryMs, windowMs, handOff };
  }

  private _requireLine(method: string): {
    readonly retryMs: number;
    readonly windowMs: number;
    readonly handOff: LineHandOff;
  } {
    if (this._line === undefined) {
      throw new Error(`${method}: parking is not configured — pass \`line\` in the GroupConcurrency options`);
    }
    return this._line;
  }

  private async _unparkScript(group: string, holder: string, seq: string): Promise<unknown> {
    const line = this._requireLine('unpark');
    return await LuaScript.run(
      this._redis,
      LINE_SCRIPTS.unpark,
      10,
      ...this._lineKeys(group),
      GroupConcurrency._holder(holder),
      seq,
      line.retryMs,
      line.windowMs,
      group,
    );
  }

  /**
   * A single-group line reply: `length` items, the second to last is the number of expired entries the
   * script removed (reported to the hook), the last is the list of woken entries. Returns the items
   * without the expired count.
   */
  private _lineReply(group: string, reply: unknown, length: number): unknown[] {
    if (!Array.isArray(reply) || reply.length !== length || !Array.isArray(reply[length - 1])) {
      throw new Error(`unexpected reply from a line script: ${String(reply)}`);
    }
    const expired = Number(reply[length - 2]);
    if (expired > 0) {
      this._reportExpired(group, expired);
    }
    return [...reply.slice(0, length - 2), reply[length - 1]];
  }

  /** Report removed expired entries; a full batch means more are left, and the group is drained. */
  private _reportExpired(group: string, expired: number): void {
    const line = this._line;
    if (line === undefined) {
      return;
    }
    line.handOff.emit(group, { kind: 'expired', count: expired });
    if (expired >= LINE_DEFAULTS.PRUNE_BATCH) {
      line.handOff.track(this._drain(group));
    }
  }

  /** One group's part of a sweep reply: `{expired, woke}`. */
  private _groupPart(group: string, part: unknown): [number, unknown] {
    if (!Array.isArray(part) || part.length !== 2) {
      throw new Error(`unexpected reply from the line sweep script: ${String(part)}`);
    }
    const expired = Number(part[0]);
    if (expired > 0) {
      // A full batch is reported only: the caller (a sweep, `_drain`) comes back for the rest itself.
      this._line?.handOff.emit(group, { kind: 'expired', count: expired });
    }
    return [expired, part[1]];
  }

  private async _indexPage(
    cursor: string,
    count: number,
  ): Promise<{ readonly next: string; readonly names: string[]; readonly size: number }> {
    const reply = await LuaScript.run(
      this._redis,
      LINE_SCRIPTS.indexPage,
      5,
      ...this._prefixKeys(),
      cursor,
      count,
    );
    if (!Array.isArray(reply) || reply.length !== 3 || !Array.isArray(reply[1])) {
      throw new Error(`unexpected reply from the line index script: ${String(reply)}`);
    }
    return { next: String(reply[0]), names: (reply[1] as unknown[]).map(String), size: Number(reply[2]) };
  }

  private async _snapshots(groups: readonly string[]): Promise<LineSnapshot[]> {
    const snapshots: LineSnapshot[] = [];
    for (let start = 0; start < groups.length; start += LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT) {
      const batch = groups.slice(start, start + LINE_DEFAULTS.SWEEP_GROUPS_PER_SCRIPT);
      const reply = await LuaScript.run(
        this._redis,
        LINE_SCRIPTS.snapshot,
        5 + batch.length * 5,
        ...this._prefixKeys(),
        ...batch.flatMap((group) => this._lineKeys(group).slice(5)),
        ...batch,
      );
      if (!Array.isArray(reply) || reply.length !== batch.length) {
        throw new Error(`unexpected reply from the line snapshot script: ${String(reply)}`);
      }
      for (const [index, item] of reply.entries()) {
        if (!Array.isArray(item) || item.length !== 7) {
          throw new Error(`unexpected reply from the line snapshot script: ${String(item)}`);
        }
        const [length, limit, holders, stamps, age, expired, paused] = item.map(Number) as [
          number,
          number,
          number,
          number,
          number,
          number,
          number,
        ];
        if (expired > 0) {
          this._line?.handOff.emit(batch[index] as string, { kind: 'expired', count: expired });
        }
        const free = limit === -2 ? null : limit < 0 ? Number.POSITIVE_INFINITY : limit - holders;
        snapshots.push({
          length,
          entitled: free === null ? 0 : Math.min(length, Math.max(0, free)),
          inTransit: stamps,
          free,
          oldestAgeMs: age < 0 ? null : age,
          paused: paused === 1,
        });
      }
    }
    return snapshots;
  }

  /** The lease of `withSlot` and `withAcquiredSlot`: renewal, loss, release in `finally` if `release`. */
  private async _runLeased<T>(
    group: string,
    holder: string,
    ttlMs: number,
    sentAt: number,
    work: (signal: AbortSignal) => Promise<T>,
    release: boolean,
  ): Promise<T> {
    return await runLeased(
      {
        group,
        holder,
        ttlMs,
        sentAt,
        heartbeat: () => this.heartbeat(group, holder, ttlMs),
        release: release ? () => this.release(group, holder) : undefined,
      },
      work,
    );
  }

  /**
   * The keys of a group's line script: the prefix keys (`_prefixKeys`), the holders, the line, the entry
   * deadlines, the line metadata, the line's priority order. `~l`, `~ld`, `~lm`, `~lp`, `~lidx`, `~lt`,
   * `~ltd`, `~lh`, `~pu` after the prefix: no group collides with them, and the prefix hash tag puts them in
   * the group's slot.
   */
  private _lineKeys(group: string): string[] {
    const name = this._key(group).slice(this._options.prefix.length + 1);
    return [
      ...this._prefixKeys(),
      this._key(group),
      `${this._options.prefix}~l:${name}`,
      this._deadlinesKey(group),
      this._lineMetaKey(group),
      `${this._options.prefix}~lp:${name}`,
    ];
  }

  /** The entry deadlines of a group's line: the takes of an instance with `line` count its live entries. */
  private _deadlinesKey(group: string): string {
    return `${this._options.prefix}~ld:${this._key(group).slice(this._options.prefix.length + 1)}`;
  }

  /**
   * The pauses of the prefix (score — when a group's pause ends, 0 — never by itself) and their starts.
   * Prefix-wide, in the prefix's slot: a pause is read by one ZSCORE in the take scripts.
   */
  private _pauseKeys(): [string, string] {
    return [`${this._options.prefix}~pu`, `${this._options.prefix}~ps`];
  }

  private _lineMetaKey(group: string): string {
    return `${this._options.prefix}~lm:${this._key(group).slice(this._options.prefix.length + 1)}`;
  }

  /**
   * The line index, the ticket map (ticket → group of its entry), the ticket deadlines, the line heads,
   * the pauses.
   */
  private _prefixKeys(): [string, string, string, string, string] {
    const prefix = this._options.prefix;
    return [`${prefix}~lidx`, `${prefix}~lt`, `${prefix}~ltd`, `${prefix}~lh`, this._pauseKeys()[0]];
  }

  private async _take(script: string, group: string, holder: string, slot: Slot): Promise<AcquireResult> {
    const limitArg = GroupConcurrency._limitArg(slot.limit);
    // With `line` the group's line deadlines are passed: a caller outside the line stands behind it.
    const lineKeys = this._line === undefined ? [] : [this._deadlinesKey(group)];
    const reply = await LuaScript.run(
      this._redis,
      script,
      2 + lineKeys.length,
      this._key(group),
      this._pauseKeys()[0],
      ...lineKeys,
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(slot.ttlMs),
      limitArg,
      group,
    );
    if (!Array.isArray(reply) || reply.length !== 2) {
      throw new Error(`unexpected reply from the acquire script: ${String(reply)}`);
    }
    const outcome = GroupConcurrency._acquireOutcome(reply[0]);
    this._notify(group, outcome);
    return {
      outcome,
      retryAfterMs: isAdmitted(outcome) ? null : GroupConcurrency._retryAfter(reply[1]),
    };
  }

  /** Metrics hook: its failure must not turn an acquired slot into an exception for the caller. */
  private _notify(group: string, outcome: ClaimOutcome): void {
    const hook = this._options.onOutcome;
    if (hook !== undefined) {
      invokeHook(() => hook(group, outcome));
    }
  }

  /** Pause events: the hook's failure changes nothing (the pause or resume is already in Redis). */
  private _groupEvent(group: string, event: GroupEvent): void {
    const hook = this._options.onGroupEvent;
    if (hook !== undefined) {
      invokeHook(() => hook(group, event));
    }
  }

  /** The group key. An empty group is refused: an empty id usually means "not found", not "group ''". */
  private _key(group: string): string {
    if (group.trim() === '') {
      throw new Error('the group is empty');
    }
    return `${this._options.prefix}:${group}`;
  }

  /**
   * The waiter queue, their registration deadlines, the group channel. `~` instead of `:` after
   * the prefix so that no group collides with them by key; the prefix hash tag
   * puts them in the group's slot.
   */
  private _queueKey(group: string): string {
    return `${this._options.prefix}~q:${this._key(group).slice(this._options.prefix.length + 1)}`;
  }

  private _queueDeadlineKey(group: string): string {
    return `${this._options.prefix}~qd:${this._key(group).slice(this._options.prefix.length + 1)}`;
  }

  private _channel(group: string): string {
    return `${this._options.prefix}~c:${this._key(group).slice(this._options.prefix.length + 1)}`;
  }

  private async _acquireWaiting(
    group: string,
    holder: string,
    slot: Slot,
    { timeoutMs, signal, pollMs = WITH_SLOT.WAIT_POLL_MS }: WaitForSlotOptions,
  ): Promise<{ sentAt: number; result: AcquireResult }> {
    const waiters = this._waiters;
    if (waiters === undefined) {
      throw new Error(
        'acquireWaiting: subscriber is required in the options (a separate connection, redis.duplicate())',
      );
    }
    if (!Number.isInteger(timeoutMs) || timeoutMs < 0) {
      throw new Error(`timeoutMs must be an integer ≥ 0, got ${timeoutMs}`);
    }
    // Above the Node timer limit it becomes 1 ms (TimeoutOverflowWarning): "rare polling" would become continuous.
    if (!Number.isInteger(pollMs) || pollMs <= 0 || pollMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(
        `pollMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS} (the Node timer limit), got ${pollMs}`,
      );
    }
    if (signal?.aborted === true) {
      // Cancelled before the start: neither queue nor slot — the caller no longer needs an acquired slot.
      this._notify(group, ACQUIRE_OUTCOME.limit);
      return { sentAt: SlotLease.now(), result: { outcome: ACQUIRE_OUTCOME.limit, retryAfterMs: null } };
    }
    const keys = [
      this._key(group),
      this._queueKey(group),
      this._queueDeadlineKey(group),
      this._pauseKeys()[0],
    ] as const;
    const lineKeys = this._line === undefined ? [] : [this._deadlinesKey(group)];
    const name = GroupConcurrency._holder(holder);
    const args = [
      name,
      GroupConcurrency._ttl(slot.ttlMs),
      GroupConcurrency._limitArg(slot.limit),
      pollMs * WITH_SLOT.WAITER_TTL_POLLS,
      this._channel(group),
      group,
    ] as const;
    const started = SlotLease.now();
    let wake: () => void = () => undefined;
    const unlisten = await waiters.listen(this._channel(group), (message) => {
      if (message === name) {
        wake();
      }
    });
    try {
      for (;;) {
        // The wake-up comes BEFORE the attempt: a publish between the refusal and the wait is not lost.
        const woken = new Promise<void>((resolve) => {
          wake = resolve;
        });
        const sentAt = SlotLease.now();
        const reply = await LuaScript.run(
          this._redis,
          GROUP_CONCURRENCY_SCRIPTS.acquireQueued,
          4 + lineKeys.length,
          ...keys,
          ...lineKeys,
          ...args,
        );
        if (!Array.isArray(reply) || reply.length !== 3) {
          throw new Error(`unexpected reply from the queued acquire script: ${String(reply)}`);
        }
        const outcome = GroupConcurrency._acquireOutcome(reply[0]);
        // A paused group refuses like a full one: the waiter stays in its place and waits on.
        const retryAfterMs = isAdmitted(outcome) ? null : GroupConcurrency._retryAfter(reply[1]);
        const left = timeoutMs - (SlotLease.now() - started);
        // Read again: the cancellation may arrive during the attempt.
        const aborted = (signal?.aborted as boolean | undefined) === true;
        if (aborted && outcome === ACQUIRE_OUTCOME.acquired) {
          // The attempt in flight won a slot after the caller cancelled: nobody will work in it or release
          // it, so it is given back at once (through `release`, which wakes the next waiter and hands the
          // line off) instead of staying taken until its TTL. `held` stays: it was this holder's before.
          await settleWithin(this.release(group, holder), slot.ttlMs);
          this._notify(group, ACQUIRE_OUTCOME.limit);
          return { sentAt, result: { outcome: ACQUIRE_OUTCOME.limit, retryAfterMs: null } };
        }
        if (isAdmitted(outcome) || left <= 0 || aborted) {
          if (!isAdmitted(outcome)) {
            await this._leaveQueue(keys, lineKeys, name, slot.limit, group);
          }
          this._notify(group, outcome);
          return { sentAt, result: { outcome, retryAfterMs } };
        }
        await GroupConcurrency._nap(Math.min(left, pollMs, retryAfterMs ?? pollMs), woken, signal);
        // Read again: the cancellation arrives during the wait, not before it.
        if ((signal?.aborted as boolean | undefined) === true) {
          // Cancelled during the wait — no further attempt: a slot acquired after the cancellation is not needed by the caller.
          await this._leaveQueue(keys, lineKeys, name, slot.limit, group);
          this._notify(group, outcome);
          return { sentAt, result: { outcome, retryAfterMs } };
        }
      }
    } finally {
      await unlisten();
    }
  }

  /**
   * A waiter leaves the queue (timeout, cancellation). If it was entitled to a free slot (a release
   * published to it just before it left), the wake-up is passed on to the waiters now entitled, so the
   * next one does not learn of the slot only at its next poll.
   */
  private async _leaveQueue(
    keys: readonly [string, string, string, string],
    lineKeys: readonly string[],
    name: string,
    limit: number,
    group: string,
  ): Promise<void> {
    await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.leaveQueue,
      4 + lineKeys.length,
      ...keys,
      ...lineKeys,
      name,
      GroupConcurrency._limitArg(limit),
      this._channel(group),
      group,
    );
  }

  /** Wait for a wake-up, a timer or a cancellation — whichever comes first. */
  private static async _nap(
    ms: number,
    woken: Promise<void>,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    let timer: NodeJS.Timeout | undefined;
    let onAbort: (() => void) | undefined;
    try {
      await Promise.race([
        woken,
        new Promise<void>((resolve) => {
          timer = setTimeout(resolve, Math.max(1, ms));
          timer.unref();
        }),
        new Promise<void>((resolve) => {
          onAbort = () => resolve();
          signal?.addEventListener('abort', onAbort, { once: true });
        }),
      ]);
    } finally {
      clearTimeout(timer);
      if (onAbort !== undefined) {
        signal?.removeEventListener('abort', onAbort);
      }
    }
  }

  private static _outcome(code: unknown): ClaimOutcome {
    const outcome = OUTCOME_BY_REPLY[Number(code)];
    if (outcome === undefined) {
      throw new Error(`unexpected reply from the acquire script: ${String(code)}`);
    }
    return outcome;
  }

  /** An outcome of a script that never answers `full` (every take but `claim`). */
  private static _acquireOutcome(code: unknown): AcquireOutcome {
    const outcome = GroupConcurrency._outcome(code);
    if (outcome === ACQUIRE_OUTCOME.full) {
      throw new Error(`unexpected reply from the acquire script: ${String(code)}`);
    }
    return outcome;
  }

  private static _pause(group: string, since: unknown, until: unknown): GroupPause {
    const ends = Number(until);
    return { group, since: Number(since), until: ends === 0 ? null : ends };
  }

  /** A priority of BullMQ's convention: an integer from 0 to `LINE_DEFAULTS.MAX_PRIORITY`. */
  private static _priority(priority: number): number {
    if (!Number.isInteger(priority) || priority < 0 || priority > LINE_DEFAULTS.MAX_PRIORITY) {
      throw new Error(
        `priority must be an integer from 0 to ${LINE_DEFAULTS.MAX_PRIORITY} (BullMQ's range), got ${priority}`,
      );
    }
    return priority;
  }

  /** The size cap of a line: an integer ≥ 0 or `Infinity` (-1 in the script: no cap). */
  private static _lineCap(cap: number): number {
    if (cap === Number.POSITIVE_INFINITY) {
      return -1;
    }
    if (!Number.isInteger(cap) || cap < 0) {
      throw new Error(`maxLineLength must be an integer ≥ 0 or Infinity, got ${cap}`);
    }
    return cap;
  }

  private static _retryAfter(value: unknown): number | null {
    const ms = Number(value);
    return ms === SCRIPT_REPLY.never || !Number.isFinite(ms) ? null : ms;
  }

  private static _holder(holder: string): string {
    if (holder.trim() === '') {
      throw new Error('the holder is empty: all such acquires would count as one slot');
    }
    return holder;
  }

  private static _ttl(ttlMs: number): number {
    if (!Number.isInteger(ttlMs) || ttlMs <= 0 || ttlMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(
        `ttlMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS} (the Node timer limit), got ${ttlMs}`,
      );
    }
    return ttlMs;
  }

  private static _timer(name: string, value: number): number {
    if (!Number.isInteger(value) || value <= 0 || value > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(
        `${name} must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS} (the Node timer limit), got ${value}`,
      );
    }
    return value;
  }

  private static _positive(name: string, value: number): void {
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(`${name} must be an integer greater than zero, got ${value}`);
    }
  }

  private static _limitArg(limit: number): number {
    if (limit === Number.POSITIVE_INFINITY) {
      return -1;
    }
    if (!Number.isInteger(limit) || limit < 0) {
      throw new Error(`limit must be an integer ≥ 0 or Infinity, got ${limit}`);
    }
    return limit;
  }
}

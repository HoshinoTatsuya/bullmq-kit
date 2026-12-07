import { LuaScript } from '../lua-script';
import { ACQUIRE_OUTCOME } from './acquire-outcome.constant';
import type { AcquireOutcome } from './acquire-outcome.type';
import type { AcquireManyResult, AcquireResult, GroupHolder, GroupLimit } from './acquire-result.type';
import { clientKeyPrefix } from './client-key-prefix';
import type { GroupConcurrencyOptions } from './group-concurrency-options.type';
import type { GroupConcurrencyRedis } from './group-concurrency-redis.type';
import { redisHashTag } from './redis-hash-tag';
import { GROUP_CONCURRENCY_SCRIPTS, SCRIPT_REPLY } from './scripts.constant';
import { settleWithin } from './settle-within';
import { SlotLease } from './slot-lease';
import { SlotLostError } from './slot-lost.error';
import { SlotLostDuringWorkError } from './slot-lost-during-work.error';
import { SlotWaiters } from './slot-waiters';
import type { WaitForSlotOptions } from './wait-for-slot-options.type';
import { WITH_SLOT } from './with-slot.constant';
import type { WithSlotResult } from './with-slot-result.type';

const OUTCOME_BY_REPLY: Readonly<Record<number, AcquireOutcome>> = {
  [SCRIPT_REPLY.limit]: ACQUIRE_OUTCOME.limit,
  [SCRIPT_REPLY.acquired]: ACQUIRE_OUTCOME.acquired,
  [SCRIPT_REPLY.held]: ACQUIRE_OUTCOME.held,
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
   * start; the answer is `limit` with a hint.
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
    if (taken.outcome === ACQUIRE_OUTCOME.limit) {
      return { outcome: ACQUIRE_OUTCOME.limit, retryAfterMs: taken.retryAfterMs };
    }
    const controller = new AbortController();
    const lease = new SlotLease(
      slot.ttlMs,
      sentAt,
      () => this.heartbeat(group, holder, slot.ttlMs),
      (reason) => controller.abort(new SlotLostError(group, holder, reason)),
    );
    lease.start();
    try {
      const value = await work(controller.signal);
      // The work returned, but the slot was lost during it (the work did not listen to the signal
      // or could not abort a call already in progress): others may already have entered the group.
      // Answering `acquired` would be a silent success, indistinguishable from work under the slot.
      if (controller.signal.aborted) {
        throw new SlotLostDuringWorkError(controller.signal.reason as SlotLostError, value);
      }
      return { outcome: taken.outcome, value };
    } finally {
      lease.stop();
      if (taken.outcome === ACQUIRE_OUTCOME.acquired) {
        await settleWithin(this.release(group, holder), slot.ttlMs);
      }
    }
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
   * (project AND tenant AND IP). A refusal of any one group changes nothing — neither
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
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.acquireMany,
      keys.length,
      ...keys,
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(ttlMs),
      ...limits,
    );
    if (!Array.isArray(reply) || reply.length !== 3 || !Array.isArray(reply[2])) {
      throw new Error(`unexpected reply from the group acquire script: ${String(reply)}`);
    }
    const codes = (reply[2] as unknown[]).map((code) => GroupConcurrency._outcome(code));
    if (codes.length !== groups.length) {
      throw new Error(
        `unexpected reply from the group acquire script: ${codes.length} codes for ${groups.length} groups`,
      );
    }
    if (Number(reply[0]) === SCRIPT_REPLY.manyBlocked) {
      const blockedBy = groups
        .filter((_, index) => codes[index] === ACQUIRE_OUTCOME.limit)
        .map(({ group }) => group);
      for (const group of blockedBy) {
        this._notify(group, ACQUIRE_OUTCOME.limit);
      }
      return {
        outcome: ACQUIRE_OUTCOME.limit,
        retryAfterMs: GroupConcurrency._retryAfter(reply[1]),
        blockedBy,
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
    const reply = await LuaScript.run(
      this._redis,
      GROUP_CONCURRENCY_SCRIPTS.releaseNotify,
      3,
      this._key(group),
      this._queueKey(group),
      this._queueDeadlineKey(group),
      GroupConcurrency._holder(holder),
      this._channel(group),
    );
    return Number(reply) === 1;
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

  private async _take(script: string, group: string, holder: string, slot: Slot): Promise<AcquireResult> {
    const limitArg = GroupConcurrency._limitArg(slot.limit);
    const reply = await LuaScript.run(
      this._redis,
      script,
      1,
      this._key(group),
      GroupConcurrency._holder(holder),
      GroupConcurrency._ttl(slot.ttlMs),
      limitArg,
    );
    if (!Array.isArray(reply) || reply.length !== 2) {
      throw new Error(`unexpected reply from the acquire script: ${String(reply)}`);
    }
    const outcome = GroupConcurrency._outcome(reply[0]);
    this._notify(group, outcome);
    return {
      outcome,
      retryAfterMs: outcome === ACQUIRE_OUTCOME.limit ? GroupConcurrency._retryAfter(reply[1]) : null,
    };
  }

  /** Metrics hook: its failure must not turn an acquired slot into an exception for the caller. */
  private _notify(group: string, outcome: AcquireOutcome): void {
    const hook = this._options.onOutcome;
    if (hook === undefined) {
      return;
    }
    try {
      const result = hook(group, outcome);
      // An async hook: a rejected promise without a handler would crash the process
      // (unhandledRejection), so the failure is swallowed here too.
      if (
        typeof result === 'object' &&
        result !== null &&
        'then' in result &&
        typeof result.then === 'function'
      ) {
        (result as PromiseLike<unknown>).then(undefined, () => undefined);
      }
    } catch {
      // Swallowed on purpose: see GroupConcurrencyOptions.onOutcome.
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
    const keys = [this._key(group), this._queueKey(group), this._queueDeadlineKey(group)] as const;
    const name = GroupConcurrency._holder(holder);
    const args = [
      name,
      GroupConcurrency._ttl(slot.ttlMs),
      GroupConcurrency._limitArg(slot.limit),
      pollMs * WITH_SLOT.WAITER_TTL_POLLS,
      this._channel(group),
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
          3,
          ...keys,
          ...args,
        );
        if (!Array.isArray(reply) || reply.length !== 3) {
          throw new Error(`unexpected reply from the queued acquire script: ${String(reply)}`);
        }
        const outcome = GroupConcurrency._outcome(reply[0]);
        const retryAfterMs =
          outcome === ACQUIRE_OUTCOME.limit ? GroupConcurrency._retryAfter(reply[1]) : null;
        const left = timeoutMs - (SlotLease.now() - started);
        // Read again: the cancellation may arrive during the attempt.
        if (
          outcome !== ACQUIRE_OUTCOME.limit ||
          left <= 0 ||
          (signal?.aborted as boolean | undefined) === true
        ) {
          if (outcome === ACQUIRE_OUTCOME.limit) {
            await LuaScript.run(this._redis, GROUP_CONCURRENCY_SCRIPTS.leaveQueue, 2, keys[1], keys[2], name);
          }
          this._notify(group, outcome);
          return { sentAt, result: { outcome, retryAfterMs } };
        }
        await GroupConcurrency._nap(Math.min(left, pollMs, retryAfterMs ?? pollMs), woken, signal);
        // Read again: the cancellation arrives during the wait, not before it.
        if ((signal?.aborted as boolean | undefined) === true) {
          // Cancelled during the wait — no further attempt: a slot acquired after the cancellation is not needed by the caller.
          await LuaScript.run(this._redis, GROUP_CONCURRENCY_SCRIPTS.leaveQueue, 2, keys[1], keys[2], name);
          this._notify(group, ACQUIRE_OUTCOME.limit);
          return { sentAt, result: { outcome: ACQUIRE_OUTCOME.limit, retryAfterMs } };
        }
      }
    } finally {
      await unlisten();
    }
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

  private static _outcome(code: unknown): AcquireOutcome {
    const outcome = OUTCOME_BY_REPLY[Number(code)];
    if (outcome === undefined) {
      throw new Error(`unexpected reply from the acquire script: ${String(code)}`);
    }
    return outcome;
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

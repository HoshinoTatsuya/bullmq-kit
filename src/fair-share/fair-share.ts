import { ACQUIRE_OUTCOME } from '../group-concurrency/acquire-outcome.constant';
import type { AcquireOutcome } from '../group-concurrency/acquire-outcome.type';
import { clientKeyPrefix } from '../group-concurrency/client-key-prefix';
import type { GroupConcurrencyRedis } from '../group-concurrency/group-concurrency-redis.type';
import { invokeHook } from '../group-concurrency/invoke-hook';
import { isAdmitted } from '../group-concurrency/is-admitted';
import { redisHashTag } from '../group-concurrency/redis-hash-tag';
import { runLeased } from '../group-concurrency/run-leased';
import { SlotLease } from '../group-concurrency/slot-lease';
import { WITH_SLOT } from '../group-concurrency/with-slot.constant';
import type { WithSlotResult } from '../group-concurrency/with-slot-result.type';
import { LuaScript } from '../lua-script';
import type { FairAcquireResult } from './fair-acquire-result.type';
import type { FairShareOptions } from './fair-share-options.type';
import { FAIR_SHARE_SCRIPTS } from './fair-share-scripts.constant';
import type { FairSlot } from './fair-slot.type';

/**
 * A shared slot pool with a fair share per group: a large tenant does not eat up
 * the whole worker pool while small ones wait. A group's share is by weight among the ACTIVE ones
 * (holding slots or recently hit the cap); free capacity does not sit idle — a group
 * takes more than its share if none of the waiting ones is below theirs. There is no preemption:
 * the excess is given back as work finishes.
 *
 * The pool is a set of holders with a TTL (as in `GroupConcurrency`): a release is
 * idempotent, a crashed holder frees its slot by TTL, time is the Redis
 * server's. The `retryAfterMs` hint is when the refusal's reason can end without other activity;
 * for a deferred retry use `acquireOrDelay` (exponential from a small delay).
 *
 * Holding a slot: `heartbeat` extends a live one and answers `false` for one that is gone (a repeated
 * `acquire` would take a new slot instead and hide the loss); `withSlot` renews, aborts the work on
 * loss and releases, as in `GroupConcurrency`. There is no waiting for a slot, no line and no
 * parking here (`acquireOrPark` takes a `GroupConcurrency`).
 */
export class FairShare {
  public constructor(
    private readonly _redis: Pick<GroupConcurrencyRedis, 'eval' | 'evalsha'>,
    private readonly _options: FairShareOptions,
  ) {
    if (_options.prefix.trim() === '') {
      throw new Error('prefix is empty: pool keys would collide with others');
    }
    const cluster = _options.cluster ?? (_redis as { isCluster?: unknown }).isCluster === true;
    if (cluster && redisHashTag(`${clientKeyPrefix(_redis)}${_options.prefix}`) === null) {
      throw new Error(
        `prefix "${_options.prefix}" has no hash tag {…}: the three pool keys land in different slots (CROSSSLOT)`,
      );
    }
  }

  public async acquire(
    pool: string,
    group: string,
    holder: string,
    slot: FairSlot,
  ): Promise<FairAcquireResult> {
    const weight = slot.weight ?? 1;
    if (!(Number.isFinite(weight) && weight > 0)) {
      throw new Error(`weight must be a number greater than zero, got ${weight}`);
    }
    if (!Number.isInteger(slot.poolLimit) || slot.poolLimit <= 0) {
      throw new Error(`poolLimit must be an integer greater than zero, got ${slot.poolLimit}`);
    }
    if (!Number.isInteger(slot.ttlMs) || slot.ttlMs <= 0 || slot.ttlMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(`ttlMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS}, got ${slot.ttlMs}`);
    }
    const waitTtl = slot.waitTtlMs ?? 60_000;
    if (!Number.isInteger(waitTtl) || waitTtl <= 0) {
      throw new Error(`waitTtlMs must be an integer greater than zero, got ${waitTtl}`);
    }
    const pending = slot.pending ?? -1;
    if (slot.pending !== undefined && (!Number.isInteger(pending) || pending < 1)) {
      throw new Error(`pending must be an integer of at least 1, got ${slot.pending}`);
    }
    const reply = await LuaScript.run(
      this._redis,
      FAIR_SHARE_SCRIPTS.acquire,
      3,
      ...this._keys(pool),
      FairShare._name('group', group),
      FairShare._name('holder', holder),
      slot.ttlMs,
      slot.poolLimit,
      weight,
      waitTtl,
      pending,
    );
    if (!Array.isArray(reply) || reply.length !== 4) {
      throw new Error(`unexpected reply from the pool script: ${String(reply)}`);
    }
    const code = Number(reply[0]);
    const outcome: AcquireOutcome | undefined = (
      { 0: ACQUIRE_OUTCOME.limit, 1: ACQUIRE_OUTCOME.acquired, 2: ACQUIRE_OUTCOME.held } as Record<
        number,
        AcquireOutcome
      >
    )[code];
    if (outcome === undefined) {
      throw new Error(`unexpected reply from the pool script: code ${String(reply[0])}`);
    }
    const wait = Number(reply[1]);
    const hook = this._options.onOutcome;
    if (hook !== undefined) {
      invokeHook(() => hook(group, outcome, pool));
    }
    return {
      outcome,
      retryAfterMs: outcome === ACQUIRE_OUTCOME.limit && wait >= 0 ? wait : null,
      share: Number(reply[2]),
      held: Number(reply[3]),
    };
  }

  /**
   * Extend the holder's LIVE slot. `false` means there is no slot (released or expired): take a new one
   * with `acquire`. Unlike a repeated `acquire`, which re-takes an expired slot (`acquired`), this
   * reports the loss.
   */
  public async heartbeat(pool: string, group: string, holder: string, ttlMs: number): Promise<boolean> {
    if (!Number.isInteger(ttlMs) || ttlMs <= 0 || ttlMs > WITH_SLOT.MAX_TTL_MS) {
      throw new Error(`ttlMs must be an integer from 1 to ${WITH_SLOT.MAX_TTL_MS}, got ${ttlMs}`);
    }
    const reply = await LuaScript.run(
      this._redis,
      FAIR_SHARE_SCRIPTS.heartbeat,
      3,
      ...this._keys(pool),
      FairShare._name('group', group),
      FairShare._name('holder', holder),
      ttlMs,
    );
    return Number(reply) === 1;
  }

  /**
   * Work in a pool slot: acquire, renew every `ttlMs / 3`, abort the work's signal on loss and release in
   * `finally` — the same lease as `GroupConcurrency.withSlot` (a loss after the work returned rejects
   * with `SlotLostDuringWorkError`; a `held` slot is renewed but not released; the release waits at most
   * as long as the slot can still exist). If the pool refuses, the work does not start: `limit` with the
   * hint.
   */
  public async withSlot<T>(
    pool: string,
    group: string,
    holder: string,
    slot: FairSlot,
    work: (signal: AbortSignal) => Promise<T>,
  ): Promise<WithSlotResult<T>> {
    const sentAt = SlotLease.now();
    const taken = await this.acquire(pool, group, holder, slot);
    if (!isAdmitted(taken.outcome)) {
      return { outcome: taken.outcome, retryAfterMs: taken.retryAfterMs };
    }
    const value = await runLeased(
      {
        group,
        holder,
        ttlMs: slot.ttlMs,
        sentAt,
        heartbeat: () => this.heartbeat(pool, group, holder, slot.ttlMs),
        release:
          taken.outcome === ACQUIRE_OUTCOME.acquired ? () => this.release(pool, group, holder) : undefined,
      },
      work,
    );
    return { outcome: taken.outcome, value };
  }

  /** Release the group holder's slot. Idempotent. `true` means the slot existed. */
  public async release(pool: string, group: string, holder: string): Promise<boolean> {
    const reply = await LuaScript.run(
      this._redis,
      FAIR_SHARE_SCRIPTS.release,
      3,
      ...this._keys(pool),
      FairShare._name('group', group),
      FairShare._name('holder', holder),
    );
    return Number(reply) === 1;
  }

  /** Live holders of the pool with their group and remaining TTL, by ascending deadline. */
  public async holders(pool: string): Promise<Array<{ group: string; holder: string; expiresInMs: number }>> {
    const reply = await LuaScript.run(this._redis, FAIR_SHARE_SCRIPTS.holders, 3, ...this._keys(pool));
    if (!Array.isArray(reply) || reply.length % 3 !== 0) {
      throw new Error(`unexpected reply from the pool holders script: ${String(reply)}`);
    }
    const holders: Array<{ group: string; holder: string; expiresInMs: number }> = [];
    for (let index = 0; index < reply.length; index += 3) {
      holders.push({
        group: String(reply[index]),
        holder: String(reply[index + 1]),
        expiresInMs: Number(reply[index + 2]),
      });
    }
    return holders;
  }

  private _keys(pool: string): [string, string, string] {
    const name = FairShare._name('pool', pool);
    const { prefix } = this._options;
    return [`${prefix}:${name}`, `${prefix}~w:${name}`, `${prefix}~x:${name}`];
  }

  private static _name(what: string, value: string): string {
    if (value.trim() === '') {
      throw new Error(`${what} is empty`);
    }
    return value;
  }
}

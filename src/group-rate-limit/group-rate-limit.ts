import { ACQUIRE_OUTCOME } from '../group-concurrency/acquire-outcome.constant';
import type { AcquireResult } from '../group-concurrency/acquire-result.type';
import type { GroupConcurrencyRedis } from '../group-concurrency/group-concurrency-redis.type';
import { LuaScript } from '../lua-script';
import type { GroupRateLimitOptions } from './group-rate-limit-options.type';
import type { Rate } from './rate.type';
import { RATE_LIMIT_SCRIPTS } from './rate-limit-scripts.constant';

/**
 * A rate per group: "no more than N per interval per tenant/host", shared by all
 * replicas (a token bucket in Redis, server time). External APIs limit the
 * RATE, not the concurrency: a cap on concurrent jobs (`GroupConcurrency`)
 * would let through a hundred short requests per second with a cap of 3.
 *
 * The answer is the same `AcquireResult` as for a slot acquire, so
 * `acquireOrDelay` works as is. The hint here is EXACT (`exact: true`): after
 * that many ms a token will be there — unless someone else takes it; `acquireOrDelay`
 * postpones the job by exactly that, not exponentially.
 * A taken token is not returned: the rate is about started operations, not running ones.
 */
export class GroupRateLimit {
  public constructor(
    private readonly _redis: Pick<GroupConcurrencyRedis, 'eval' | 'evalsha'>,
    private readonly _options: GroupRateLimitOptions,
  ) {
    if (_options.prefix.trim() === '') {
      throw new Error('prefix is empty: bucket keys would collide with others');
    }
  }

  /** Take `cost` tokens of the group (one by default). */
  public async take(group: string, rate: Rate, cost = 1): Promise<AcquireResult & { readonly exact: true }> {
    if (group.trim() === '') {
      throw new Error('the group is empty');
    }
    if (!Number.isInteger(rate.limit) || rate.limit <= 0) {
      throw new Error(`limit must be an integer greater than zero, got ${rate.limit}`);
    }
    if (!Number.isInteger(rate.intervalMs) || rate.intervalMs <= 0) {
      throw new Error(`intervalMs must be an integer greater than zero, got ${rate.intervalMs}`);
    }
    if (!Number.isInteger(cost) || cost <= 0 || cost > rate.limit) {
      // The bucket never fills above its capacity: the wait would be forever.
      throw new Error(`cost must be an integer from 1 to limit (${rate.limit}), got ${cost}`);
    }
    const reply = await LuaScript.run(
      this._redis,
      RATE_LIMIT_SCRIPTS.take,
      1,
      `${this._options.prefix}:${group}`,
      rate.limit,
      rate.intervalMs,
      cost,
    );
    if (!Array.isArray(reply) || reply.length !== 3) {
      throw new Error(`unexpected reply from the rate script: ${String(reply)}`);
    }
    const taken = Number(reply[0]) === 1;
    return {
      outcome: taken ? ACQUIRE_OUTCOME.acquired : ACQUIRE_OUTCOME.limit,
      retryAfterMs: taken ? null : Number(reply[1]),
      exact: true,
    };
  }
}

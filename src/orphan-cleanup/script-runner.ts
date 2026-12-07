import { LuaScript } from '../lua-script';
import type { CleanupRedis } from './types/cleanup-redis.type';

/**
 * Running cleanup scripts by SHA (`EVALSHA`), retrying via `EVAL` on
 * `NOSCRIPT`. The check script is ~2.5 KB of text, and `EVAL` would send it for
 * EVERY candidate. `NOSCRIPT` happens after a Redis restart, `SCRIPT FLUSH`,
 * failover to a replica: the retry via `EVAL` also puts the script into the cache.
 * A client without `evalsha` takes the old `EVAL` path.
 */
export class ScriptRunner {
  public constructor(private readonly _redis: CleanupRedis) {}

  public async eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown> {
    return await LuaScript.run(this._redis, script, numKeys, ...args);
  }

  /**
   * One pipeline of calls of one script; replies are in call order, as with
   * `exec()`. Calls that got `NOSCRIPT` are retried in a second pipeline
   * via `EVAL`. If `exec()` returned `null`, the reply to every call is an error.
   */
  public async pipeline(
    script: string,
    calls: ReadonlyArray<readonly [number, ...(string | number)[]]>,
  ): Promise<Array<[Error | null, unknown]>> {
    const first = this._redis.pipeline();
    const bySha = typeof first.evalsha === 'function';
    for (const [numKeys, ...args] of calls) {
      if (bySha) {
        first.evalsha?.(LuaScript.sha(script), numKeys, ...args);
      } else {
        first.eval(script, numKeys, ...args);
      }
    }
    const replies = ScriptRunner._complete(await first.exec(), calls.length);
    const missing = replies.flatMap((reply, index) => (LuaScript.isNoScript(reply[0]) ? [index] : []));
    if (missing.length === 0) {
      return replies;
    }
    const retry = this._redis.pipeline();
    for (const index of missing) {
      const [numKeys, ...args] = calls[index] as readonly [number, ...(string | number)[]];
      retry.eval(script, numKeys, ...args);
    }
    const retried = ScriptRunner._complete(await retry.exec(), missing.length);
    for (const [position, index] of missing.entries()) {
      replies[index] = retried[position] as [Error | null, unknown];
    }
    return replies;
  }

  private static _complete(
    replies: Array<[Error | null, unknown]> | null,
    expected: number,
  ): Array<[Error | null, unknown]> {
    return Array.from(
      { length: expected },
      (_, index) => replies?.[index] ?? [new Error('the pipeline returned no reply for the call'), null],
    );
  }
}

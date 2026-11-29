import { createHash } from 'node:crypto';

import type { CleanupRedis } from './types/cleanup-redis.type';

/**
 * Running cleanup scripts by SHA (`EVALSHA`), retrying via `EVAL` on
 * `NOSCRIPT`. The check script is ~2.5 KB of text, and `EVAL` would send it for
 * EVERY candidate. `NOSCRIPT` happens after a Redis restart, `SCRIPT FLUSH`,
 * failover to a replica: the retry via `EVAL` also puts the script into the cache.
 * A client without `evalsha` takes the old `EVAL` path.
 */
export class ScriptRunner {
  private readonly _shas = new Map<string, string>();

  public constructor(private readonly _redis: CleanupRedis) {}

  public async eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown> {
    if (typeof this._redis.evalsha !== 'function') {
      return await this._redis.eval(script, numKeys, ...args);
    }
    try {
      return await this._redis.evalsha(this._sha(script), numKeys, ...args);
    } catch (error) {
      if (!ScriptRunner._isNoScript(error)) {
        throw error;
      }
      return await this._redis.eval(script, numKeys, ...args);
    }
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
        first.evalsha?.(this._sha(script), numKeys, ...args);
      } else {
        first.eval(script, numKeys, ...args);
      }
    }
    const replies = ScriptRunner._complete(await first.exec(), calls.length);
    const missing = replies.flatMap((reply, index) => (ScriptRunner._isNoScript(reply[0]) ? [index] : []));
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

  private _sha(script: string): string {
    let sha = this._shas.get(script);
    if (sha === undefined) {
      sha = createHash('sha1').update(script).digest('hex');
      this._shas.set(script, sha);
    }
    return sha;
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

  private static _isNoScript(error: unknown): boolean {
    return error instanceof Error && error.message.startsWith('NOSCRIPT');
  }
}

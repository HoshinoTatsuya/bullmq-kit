import { createHash } from 'node:crypto';

import type { LuaScriptClient } from './lua-script-client.type';

/**
 * Running a script by SHA (`EVALSHA`), with one retry via `EVAL` on `NOSCRIPT`. The acquire
 * script of `GroupConcurrency` is about 2 KB of text, and `EVAL` sends it on every call; `EVALSHA`
 * sends 40 bytes. `NOSCRIPT` comes after a Redis restart, `SCRIPT FLUSH` or a failover to a
 * replica whose script cache is empty: the `EVAL` retry runs the call and puts the script back
 * into the cache. A client without `evalsha` takes the `EVAL` path.
 *
 * The SHA cache is keyed by script text; the package passes only its own constant scripts, so it
 * holds as many entries as the package has scripts.
 */
export class LuaScript {
  private static readonly _shas = new Map<string, string>();

  public static async run(
    redis: LuaScriptClient,
    script: string,
    numKeys: number,
    ...args: (string | number)[]
  ): Promise<unknown> {
    if (typeof redis.evalsha !== 'function') {
      return await redis.eval(script, numKeys, ...args);
    }
    try {
      return await redis.evalsha(LuaScript.sha(script), numKeys, ...args);
    } catch (error) {
      if (!LuaScript.isNoScript(error)) {
        throw error;
      }
      return await redis.eval(script, numKeys, ...args);
    }
  }

  /** SHA1 of the script text, as Redis computes it for `EVALSHA`. */
  public static sha(script: string): string {
    let sha = LuaScript._shas.get(script);
    if (sha === undefined) {
      sha = createHash('sha1').update(script).digest('hex');
      LuaScript._shas.set(script, sha);
    }
    return sha;
  }

  /**
   * `NOSCRIPT`: the server does not have the script; any other error is a real one. Read from the
   * error's `message`, not by `instanceof Error`: an error built in another realm (a client created in a
   * Jest `globalSetup` or a `vm` context, then handed in) or a wrapper that rejects with a plain
   * `{ message }` object is not an `Error` of this realm, and missing it would leave every call of the
   * process failing with NOSCRIPT after a `SCRIPT FLUSH`, a restart or a failover.
   */
  public static isNoScript(error: unknown): boolean {
    const message = (error as { message?: unknown } | null | undefined)?.message;
    return typeof message === 'string' && message.startsWith('NOSCRIPT');
  }
}

/**
 * The part of a Redis client that runs the package's Lua scripts. With `evalsha` (every ioredis
 * `Redis` and `Cluster` has it) a script goes by its SHA1, and its text crosses the network only
 * after `NOSCRIPT`; without it every call is an `EVAL` with the full text.
 */
export interface LuaScriptClient {
  eval(script: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
  evalsha?(sha: string, numKeys: number, ...args: (string | number)[]): Promise<unknown>;
}

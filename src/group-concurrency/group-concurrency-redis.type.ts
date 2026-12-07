import type { LuaScriptClient } from '../lua-script-client.type';

/**
 * The subset of the ioredis client that the group cap needs: `eval`, and `evalsha` if the client
 * has it (scripts then go by SHA; their text is sent only after `NOSCRIPT`).
 */
export interface GroupConcurrencyRedis extends LuaScriptClient {}

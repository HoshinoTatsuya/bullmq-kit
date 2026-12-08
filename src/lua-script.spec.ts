import { runInNewContext } from 'node:vm';

import { LuaScript } from './lua-script';

/** A client whose EVALSHA always rejects with `error` and whose EVAL answers `ran`. */
const clientRejecting = (error: unknown) => {
  const calls: string[] = [];
  return {
    calls,
    client: {
      evalsha: async () => {
        calls.push('evalsha');
        throw error;
      },
      eval: async () => {
        calls.push('eval');
        return 'ran';
      },
    },
  };
};

describe('LuaScript.isNoScript', () => {
  it('a NOSCRIPT error built in another realm (a vm context, a Jest globalSetup client) falls back to EVAL', async () => {
    const foreign: unknown = runInNewContext('new Error("NOSCRIPT No matching script. Please use EVAL.")');
    // The fixture must really be foreign, or this test would not test the realm.
    expect(foreign instanceof Error).toBe(false);
    const { client, calls } = clientRejecting(foreign);
    await expect(LuaScript.run(client, 'return 1', 0)).resolves.toBe('ran');
    expect(calls).toEqual(['evalsha', 'eval']);
  });

  it('a wrapper that rejects with a plain { message } object is recognised too', async () => {
    const { client, calls } = clientRejecting({ message: 'NOSCRIPT No matching script.' });
    await expect(LuaScript.run(client, 'return 1', 0)).resolves.toBe('ran');
    expect(calls).toEqual(['evalsha', 'eval']);
  });

  it('any other error, from any realm, and non-errors are not NOSCRIPT', () => {
    expect(LuaScript.isNoScript(runInNewContext('new Error("ERR something else")'))).toBe(false);
    expect(LuaScript.isNoScript({ message: 'ERR NOSCRIPT later in the text' })).toBe(false);
    expect(LuaScript.isNoScript({ message: 42 })).toBe(false);
    expect(LuaScript.isNoScript('NOSCRIPT as a bare string')).toBe(false);
    expect(LuaScript.isNoScript(null)).toBe(false);
    expect(LuaScript.isNoScript(undefined)).toBe(false);
    expect(LuaScript.isNoScript(new Error('NOSCRIPT No matching script.'))).toBe(true);
  });
});

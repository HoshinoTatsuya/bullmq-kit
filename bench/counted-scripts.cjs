'use strict';
/**
 * The package sends its scripts with EVALSHA (EVAL only after NOSCRIPT), and BullMQ sends its own
 * scripts with EVALSHA too, so `INFO commandstats` no longer tells the two apart. A benchmark gives the
 * package a client wrapped here and counts the package's scripts on the client side; everything else
 * in `commandstats` is BullMQ's.
 */
function countedScripts(redis) {
  let calls = 0;
  const client = new Proxy(redis, {
    get(target, property) {
      const value = Reflect.get(target, property, target);
      if ((property === 'eval' || property === 'evalsha') && typeof value === 'function') {
        return (...args) => {
          calls += 1;
          return value.apply(target, args);
        };
      }
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
  return { client, calls: () => calls };
}

/** Script calls of the whole server (EVAL, EVALSHA and the read-only variants) from `INFO commandstats`. */
function serverScriptCalls(commandstats) {
  let calls = 0;
  for (const match of String(commandstats).matchAll(/^cmdstat_(?:eval|evalsha|eval_ro|evalsha_ro):calls=(\d+)/gm)) {
    calls += Number(match[1]);
  }
  return calls;
}

module.exports = { countedScripts, serverScriptCalls };

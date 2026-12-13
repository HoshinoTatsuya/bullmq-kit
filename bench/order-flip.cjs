'use strict';
/**
 * What the first entry of a priority above 0 costs a deep line, and what its leaving costs: the order
 * switching on and off. Run:
 * `pnpm build && scripts/with-redis.sh node bench/order-flip.cjs [dist] [entries] [rounds]`.
 *
 * One group, limit 1 (held), `entries` (10,000) jobs of priority 0 parked (claim + park). Then `rounds` (5)
 * times: a job of priority 1 is refused and enters (the line's first prioritized entry: the order switches
 * on), parks, and is unparked (the last prioritized entry leaves: the order switches off); then a job of
 * priority 0 enters and is unparked, for comparison. Per step: the time Redis spent inside the script
 * (`cmdstat_evalsha` / `cmdstat_eval`, µs: the time the server was blocked by it), the commands the
 * script ran (`INFO commandstats`, every command but the script call itself) and the members of the order
 * key after the step. Medians over the rounds; every round in `rounds`.
 */
const path = require('node:path');
const Redis = require('ioredis');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');

const [distArg, entriesArg, roundsArg] = process.argv.slice(2);
const dist = path.resolve(__dirname, distArg ?? '../dist');
const { GroupConcurrency } = require(path.join(dist, 'index.js'));
const entries = Number(entriesArg ?? 10_000);
const rounds = Number(roundsArg ?? 5);
const MINUTE = 60_000;

/** `{scriptUs, commands}` from `INFO commandstats` since the last RESETSTAT. */
function stats(info) {
  let scriptUs = 0;
  let commands = 0;
  for (const match of String(info).matchAll(/^cmdstat_([a-z_|]+):calls=(\d+),usec=(\d+)/gm)) {
    if (/^(eval|evalsha)$/.test(match[1])) {
      scriptUs += Number(match[3]);
    } else if (!/^(info|config)$/.test(match[1])) {
      commands += Number(match[2]);
    }
  }
  return { scriptUs, commands };
}

const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)];
};

(async () => {
  const redis = new Redis(benchRedisUrl());
  await assertThrowawayRedis(redis);
  await redis.flushall();
  const prefix = '{bench}:flip';
  const slots = new GroupConcurrency(redis, {
    prefix,
    line: { wake: async () => 'woken', promoteRetryMs: 10 * MINUTE, claimWindowMs: 10 * MINUTE },
  });
  const slot = { limit: 1, ttlMs: 10 * MINUTE };
  const entry = (holder, priority) => ({
    ticket: `t-${holder}`,
    safetyDelayMs: 10 * MINUTE,
    ...(priority > 0 ? { priority } : {}),
  });
  await slots.claim('g', 'X', slot);
  for (let start = 0; start < entries; start += 500) {
    await Promise.all(
      Array.from({ length: Math.min(500, entries - start) }, async (_, offset) => {
        const holder = `h${start + offset}`;
        const refused = await slots.claim('g', holder, slot, entry(holder, 0));
        await slots.park('g', holder, { seq: refused.seq, limit: 1, safetyDelayMs: 10 * MINUTE });
      }),
    );
  }
  // Load every script once, on another group.
  await slots.claim('w', 'X', slot);
  const warm = await slots.claim('w', 'W', slot, entry('W', 1));
  await slots.park('w', 'W', { seq: warm.seq, limit: 1, safetyDelayMs: 10 * MINUTE });
  await slots.unpark('w', 'W');
  const step = async (work) => {
    await redis.config('RESETSTAT');
    const value = await work();
    const measured = stats(await redis.info('commandstats'));
    return { ...measured, orderMembers: await redis.zcard(`${prefix}~lp:g`), value };
  };
  const all = [];
  for (let round = 0; round < rounds; round += 1) {
    const holder = `p${round}`;
    const on = await step(() => slots.claim('g', holder, slot, entry(holder, 1)));
    const park = await step(() =>
      slots.park('g', holder, { seq: on.value.seq, limit: 1, safetyDelayMs: 10 * MINUTE }),
    );
    const off = await step(() => slots.unpark('g', holder));
    const fifo = `f${round}`;
    const fifoEnter = await step(() => slots.claim('g', fifo, slot, entry(fifo, 0)));
    const fifoLeave = await step(() => slots.unpark('g', fifo));
    all.push({ on, park, off, fifoEnter, fifoLeave });
  }
  const server = /redis_version:([^\r\n]+)/.exec(await redis.info('server'))[1];
  const summary = {};
  for (const name of ['on', 'park', 'off', 'fifoEnter', 'fifoLeave']) {
    summary[name] = {
      scriptUs: median(all.map((round) => round[name].scriptUs)),
      commands: median(all.map((round) => round[name].commands)),
      orderMembers: median(all.map((round) => round[name].orderMembers)),
    };
  }
  console.log(
    JSON.stringify({
      mode: 'order-flip',
      server,
      dist: path.relative(path.resolve(__dirname, '..'), dist),
      entries,
      lineLength: await redis.zcard(`${prefix}~l:g`),
      ...summary,
      rounds: all.map((round) =>
        Object.fromEntries(Object.entries(round).map(([name, value]) => [name, [value.scriptUs, value.commands]])),
      ),
    }),
  );
  redis.disconnect();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});

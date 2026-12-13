'use strict';
/**
 * The line scripts alone, without BullMQ: what a parked job costs Redis, in commands and in CPU. Run:
 * `pnpm build && scripts/with-redis.sh node bench/line-cost.cjs [dist] [entries] [priority every] [groups]`.
 *
 * Nothing but the package's scripts runs on the server. In each of `groups` (20) groups, driven at once
 * over one connection (so the server reads many calls per read and the scripts, not the round trips,
 * take its CPU), one call at a time per group: `limit` (10) holders take the slots, `entries / groups`
 * jobs are refused and park (claim + park), then the line is drained — a release hands the slot off (the
 * waker answers `woken`, the woken entry is confirmed by `transit`) and the woken job's claim is admitted,
 * until the line is empty. `priority every` N (0.13 and later; default
 * 0 — none): every N-th entry parks with a priority (1, 2 or 3 in turn). A warm-up round on another group
 * loads the scripts first. Reported: the package's scripts (counted on its client), the commands the server
 * ran (`INFO commandstats`, inside the scripts included) and the main thread's CPU (`INFO cpu`).
 */
const path = require('node:path');
const { performance } = require('node:perf_hooks');
const Redis = require('ioredis');
const { assertThrowawayRedis, benchRedisUrl } = require('./throwaway-redis.cjs');
const { countedScripts } = require('./counted-scripts.cjs');

const [distArg, entriesArg, priorityArg, groupsArg] = process.argv.slice(2);
const dist = path.resolve(__dirname, distArg ?? '../dist');
const { GroupConcurrency } = require(path.join(dist, 'index.js'));
const entries = Number(entriesArg ?? 2000);
const priorityEvery = Number(priorityArg ?? 0);
const groups = Number(groupsArg ?? 20);
const LIMIT = 10;

function mainThreadCpuMs(info) {
  const field = (name) => Number(new RegExp(`^${name}:([0-9.]+)`, 'm').exec(String(info))?.[1] ?? Number.NaN);
  const main = field('used_cpu_user_main_thread') + field('used_cpu_sys_main_thread');
  return 1000 * (Number.isNaN(main) ? field('used_cpu_user') + field('used_cpu_sys') : main);
}

function commands(info) {
  let all = 0;
  for (const match of String(info).matchAll(/^cmdstat_([a-z_|]+):calls=(\d+)/gm)) {
    if (!/^(info|config)$/.test(match[1])) {
      all += Number(match[2]);
    }
  }
  return all;
}

async function drive(slots, group, count) {
  const slot = { limit: LIMIT, ttlMs: 600_000 };
  const priorityOf = (index) =>
    priorityEvery > 0 && index % priorityEvery === 0 ? 1 + (Math.floor(index / priorityEvery) % 3) : 0;
  const entry = (index) => {
    const priority = priorityOf(index);
    return { ticket: `t-${group}-${index}`, safetyDelayMs: 600_000, ...(priority > 0 ? { priority } : {}) };
  };
  for (let index = 0; index < LIMIT; index += 1) {
    await slots.claim(group, `x${index}`, slot);
  }
  for (let index = 0; index < count; index += 1) {
    const refused = await slots.claim(group, `h${index}`, slot, entry(index));
    await slots.park(group, `h${index}`, { seq: refused.seq, limit: LIMIT, safetyDelayMs: 600_000 });
  }
  const running = Array.from({ length: LIMIT }, (_, index) => `x${index}`);
  const woken = wokenOf(group);
  while (running.length > 0) {
    const holder = running.shift();
    await slots.release(group, holder);
    await slots.wakesSettled();
    for (const ticket of woken.splice(0)) {
      const index = Number(ticket.slice(ticket.lastIndexOf('-') + 1));
      const taken = await slots.claim(group, `h${index}`, slot, entry(index));
      if (taken.outcome !== 'acquired') {
        throw new Error(`h${index} was woken and refused: ${taken.outcome}`);
      }
      running.push(`h${index}`);
    }
  }
}

const wokenByGroup = new Map();
const wokenOf = (group) => {
  if (!wokenByGroup.has(group)) {
    wokenByGroup.set(group, []);
  }
  return wokenByGroup.get(group);
};

(async () => {
  const redis = new Redis(benchRedisUrl());
  await assertThrowawayRedis(redis);
  await redis.flushall();
  const counted = countedScripts(redis);
  const slots = new GroupConcurrency(counted.client, {
    prefix: '{bench}:line',
    line: {
      wake: async (ticket) => {
        wokenOf(ticket.slice(2, ticket.lastIndexOf('-'))).push(ticket);
        return 'woken';
      },
      promoteRetryMs: 600_000,
      claimWindowMs: 600_000,
    },
  });
  await drive(slots, 'warm-up', 50);
  const scriptsBefore = counted.calls();
  await redis.config('RESETSTAT');
  const cpuBefore = mainThreadCpuMs(await redis.info('cpu'));
  const started = performance.now();
  await Promise.all(
    Array.from({ length: groups }, (_, index) => drive(slots, `tenant${index}`, Math.ceil(entries / groups))),
  );
  const totalMs = Math.round(performance.now() - started);
  const redisCpuMs = Math.round(mainThreadCpuMs(await redis.info('cpu')) - cpuBefore);
  const serverCommands = commands(await redis.info('commandstats'));
  const server = /redis_version:([^\r\n]+)/.exec(await redis.info('server'))[1];
  const serverName = /server_name:([^\r\n]+)/.exec(await redis.info('server'))?.[1] ?? 'redis';
  const keys = await redis.keys('{bench}:line~lp:*');
  console.log(
    JSON.stringify({
      mode: 'line',
      server: `${serverName} ${server}`,
      entries,
      groups,
      priorityEvery,
      totalMs,
      scripts: counted.calls() - scriptsBefore,
      serverCommands,
      redisCpuMs,
      cpuPerScriptUs: +((1000 * redisCpuMs) / (counted.calls() - scriptsBefore)).toFixed(1),
      orderKeysLeft: keys.length,
    }),
  );
  redis.disconnect();
})().catch((error) => {
  console.error(error);
  process.exit(1);
});

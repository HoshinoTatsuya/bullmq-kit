/**
 * One worker process of `acquire-or-park.crash.redis.spec.ts`: a BullMQ Worker that parks with
 * `acquireOrPark`, works in `withAcquiredSlot`, and runs a `LineSweeper`. The victim process kills itself
 * with SIGKILL at the fault point named in `PARK_CRASH`, reached through what the library already takes
 * as arguments (the Redis client of `GroupConcurrency`, the job, the processor), not through hooks in
 * the library. Before dying it marks itself dead in Redis, and the peak counts only the running work of
 * live processes.
 */
import { Queue, Worker } from 'bullmq';
import Redis from 'ioredis';

import { acquireOrPark } from '../bullmq/acquire-or-park';
import { bullmqWaker } from '../bullmq/bullmq-waker';
import { GroupConcurrency } from '../group-concurrency/group-concurrency';
import { LINE_SCRIPTS } from '../group-concurrency/line-scripts.constant';
import { LineSweeper } from '../group-concurrency/line-sweeper';
import { LuaScript } from '../lua-script';

async function main(): Promise<void> {
  const config = JSON.parse(process.env.PARK_CRASH as string) as {
    readonly url: string;
    readonly queue: string;
    readonly prefix: string;
    readonly point: string;
    readonly victim: boolean;
    readonly limit: number;
    readonly ttlMs: number;
    readonly safetyDelayMs: number;
    readonly promoteRetryMs: number;
    readonly sweepMs: number;
    readonly workMs: number;
  };
  const { hostname, port } = new URL(config.url);
  const connection = { host: hostname, port: Number(port), maxRetriesPerRequest: null };
  const plain = new Redis(connection);
  const runningKey = `${config.prefix}~test:running`;
  const peakKey = `${config.prefix}~test:peak`;
  const deadKey = `${config.prefix}~test:dead`;
  let dying = false;
  // The process is marked dead in Redis BEFORE the signal, and the peak script does not count members of
  // dead processes: work this process starts between the mark and the signal is not counted, and its
  // members never linger in the set. Removing them instead would race with work started meanwhile.
  const die = async (): Promise<never> => {
    dying = true;
    await plain.sadd(deadKey, String(process.pid));
    await plain.incr(`${config.prefix}~test:killed`);
    process.kill(process.pid, 'SIGKILL');
    return await new Promise<never>(() => undefined);
  };
  const at = (point: string) => config.victim && config.point === point && !dying;
  const sha = (script: string) => LuaScript.sha(script);
  const scriptOf = new Map([
    [sha(LINE_SCRIPTS.claim), 'claim'],
    [sha(LINE_SCRIPTS.park), 'park'],
    [sha(LINE_SCRIPTS.releaseHandOff), 'release'],
  ]);
  // The fault points on the group side: right after a script's reply, before the caller acts on it.
  const afterReply = async (name: string | undefined, reply: unknown): Promise<unknown> => {
    const woke = Array.isArray(reply) ? reply[reply.length - 1] : undefined;
    const wokeSomething = Array.isArray(woke) && woke.length > 0;
    if (name === 'claim' && Array.isArray(reply) && Number(reply[0]) === 0 && at('after-refusal')) {
      await die();
    }
    if (name === 'park' && wokeSomething && at('after-park')) {
      await die();
    }
    if (name === 'release' && wokeSomething && at('after-release')) {
      await die();
    }
    return reply;
  };
  const client = {
    eval: async (script: string, numKeys: number, ...args: (string | number)[]) =>
      await afterReply(scriptOf.get(sha(script)), await plain.eval(script, numKeys, ...args)),
    evalsha: async (digest: string, numKeys: number, ...args: (string | number)[]) =>
      await afterReply(scriptOf.get(digest), await plain.evalsha(digest, numKeys, ...args)),
  };
  const queue = new Queue(config.queue, { connection });
  const slots = new GroupConcurrency(client, {
    prefix: config.prefix,
    line: {
      wake: bullmqWaker([queue]),
      promoteRetryMs: config.promoteRetryMs,
      claimWindowMs: 60_000,
    },
  });
  const sweeper = new LineSweeper(slots, { everyMs: config.sweepMs });
  const slot = { limit: config.limit, ttlMs: config.ttlMs };
  const worker = new Worker(
    config.queue,
    async (job, token) => {
      const holder = `${job.queueQualifiedName}:${job.id}`;
      if (job.attemptsStarted >= 2 && at('woken-fetched')) {
        await die();
      }
      const parkable = Object.assign(Object.create(job) as typeof job, {
        moveToDelayed: async (timestamp: number, lockToken?: string) => {
          if (at('after-park')) {
            // Let slots free up while the job is still active and already in the line: the wakes that come
            // now find it in transit, so the park script wakes it again, and the victim dies after that
            // script stamped the entry and before its wake was sent.
            await new Promise((resolve) => setTimeout(resolve, 200));
          }
          await job.moveToDelayed(timestamp, lockToken);
          if (at('after-delay')) {
            await die();
          }
        },
      });
      const taken = await acquireOrPark(
        parkable,
        token,
        { slots, group: 'g', holder, slot },
        { safetyDelayMs: config.safetyDelayMs },
      );
      await slots.withAcquiredSlot('g', holder, taken, config.ttlMs, async () => {
        if (dying) {
          await new Promise(() => undefined);
        }
        const member = `${process.pid}:${holder}`;
        await plain.eval(
          `redis.call('SADD', KEYS[1], ARGV[1])
local size = 0
for _, member in ipairs(redis.call('SMEMBERS', KEYS[1])) do
  if redis.call('SISMEMBER', KEYS[3], string.match(member, '^(%d+):')) == 0 then
    size = size + 1
  end
end
if size > tonumber(redis.call('GET', KEYS[2]) or '0') then redis.call('SET', KEYS[2], size) end
return size`,
          3,
          runningKey,
          peakKey,
          deadKey,
          member,
        );
        if (at('mid-work')) {
          await die();
        }
        await new Promise((resolve) => setTimeout(resolve, config.workMs));
        await plain.srem(runningKey, member);
      });
    },
    {
      connection,
      concurrency: 4,
      lockDuration: 2_000,
      stalledInterval: 1_000,
      maxStalledCount: 1_000,
      // The victim works alone until it has died at its point: a process that took the jobs (or swept the
      // line) first could leave the victim without the moment it dies at. The others start on `start`.
      autorun: config.victim,
    },
  );
  if (config.victim) {
    sweeper.start();
  }
  await worker.waitUntilReady();
  process.on('message', (message: { type: string }) => {
    if (message.type === 'shutdown' && at('shutdown')) {
      // A shutdown begins (no new jobs, the sweeper stops) and the process dies in the middle of it.
      void worker.close();
      void sweeper.stop();
      setTimeout(() => void die(), 50);
    }
    if (message.type === 'start' && !config.victim) {
      sweeper.start();
      void worker.run();
    }
    if (message.type === 'stop') {
      void (async () => {
        await sweeper.stop();
        await worker.close();
        await queue.close();
        plain.disconnect();
        process.exit(0);
      })();
    }
  });
  process.send?.({ type: 'ready' });
}

void main();

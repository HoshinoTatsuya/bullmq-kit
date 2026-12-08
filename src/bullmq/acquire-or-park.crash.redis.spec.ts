import { type ChildProcess, fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';

import { Queue } from 'bullmq';
import Redis from 'ioredis';

/**
 * Crash injection for parking, on REAL BullMQ and Redis: three worker processes (BullMQ concurrency 4
 * each), 30 jobs of one group, a limit of 3; one process kills itself with SIGKILL at a fault point
 * (`src/testing/park-crash-child.ts`). Every case asserts that the victim really reached its point (it
 * died by SIGKILL), that all 30 jobs completed, that the running set never held more than 3 and did
 * reach at least 2, and that the line is empty at the end.
 *
 * The bound of each healing is shown by what is NOT available: the safety delay is a minute and the test
 * ends in seconds, so every job came back by the line (a release, the sweeper, the retry of a stamped
 * entry) or by BullMQ's stalled-job check — not by the safety delay. That includes the jobs the victim had
 * between `moveToDelayed` and the park script when it died: the refused claim had already entered them
 * (the first version entered the line in the park script, and those jobs waited out the safety delay).
 */
const url = process.env.REDIS_TEST_URL;
const describeRedis = url ? describe : describe.skip;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const CHILD = join(__dirname, '..', 'testing', 'park-crash-child.ts');
const REGISTER = join(__dirname, '..', 'testing', 'ts-child-register.cjs');
const JOBS = 30;
const LIMIT = 3;

type Case = { readonly point: string; readonly safetyDelayMs: number; readonly healedBy: string };
const CASES: readonly Case[] = [
  {
    point: 'after-refusal',
    safetyDelayMs: 60_000,
    healedBy: "BullMQ's stalled check (the job was still active)",
  },
  { point: 'after-delay', safetyDelayMs: 60_000, healedBy: 'the line: the refused claim had entered it' },
  { point: 'after-park', safetyDelayMs: 60_000, healedBy: 'the sweeper re-waking the stamped entry' },
  { point: 'after-release', safetyDelayMs: 60_000, healedBy: 'the sweeper re-waking the stamped entry' },
  {
    point: 'woken-fetched',
    safetyDelayMs: 60_000,
    healedBy: "BullMQ's stalled check, then the entry it kept",
  },
  { point: 'mid-work', safetyDelayMs: 60_000, healedBy: 'the slot TTL, then the sweeper' },
  { point: 'shutdown', safetyDelayMs: 60_000, healedBy: 'the other processes' },
];

describeRedis('acquireOrPark: a worker killed at each fault point [needs REDIS_TEST_URL]', () => {
  let redis: Redis;

  beforeAll(() => {
    redis = new Redis(url as string, { maxRetriesPerRequest: null });
  });
  afterAll(async () => {
    await redis.quit();
  });

  it.each(CASES)(
    'killed at $point: all complete, never above the limit; healed by $healedBy',
    async ({ point, safetyDelayMs }) => {
      const name = `crash-${randomUUID()}`;
      const prefix = `pc-${randomUUID()}`;
      const { hostname, port } = new URL(url as string);
      const queue = new Queue(name, {
        connection: { host: hostname, port: Number(port), maxRetriesPerRequest: null },
      });
      const children: ChildProcess[] = [];
      let startTimer: NodeJS.Timeout | undefined;
      try {
        for (let index = 0; index < 3; index += 1) {
          const child = fork(CHILD, [], {
            execArgv: ['--require', REGISTER],
            env: {
              ...process.env,
              PARK_CRASH: JSON.stringify({
                url,
                queue: name,
                prefix,
                point,
                victim: index === 0,
                limit: LIMIT,
                ttlMs: 2_000,
                safetyDelayMs,
                promoteRetryMs: 300,
                sweepMs: 200,
                workMs: 50,
              }),
            },
            stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
          });
          children.push(child);
          const [message] = (await once(child, 'message')) as [{ type: string }];
          expect(message.type).toBe('ready');
        }
        const [victim, ...others] = children as [ChildProcess, ...ChildProcess[]];
        const victimExit = once(victim, 'exit');
        // The others start when the victim is dead (or after 15 s, so that a victim that never reached its
        // point still fails the assertion below instead of hanging the case).
        const startOthers = () => {
          clearTimeout(startTimer);
          for (const other of others) {
            if (other.connected) {
              other.send({ type: 'start' });
            }
          }
        };
        startTimer = setTimeout(startOthers, 15_000);
        void victimExit.then(startOthers);
        await queue.addBulk(Array.from({ length: JOBS }, (_, index) => ({ name: 'w', data: { index } })));
        if (point === 'shutdown') {
          for (let poll = 0; poll < 200 && (await redis.zcard(`${prefix}~l:g`)) < 3; poll += 1) {
            await sleep(10);
          }
          victim.send({ type: 'shutdown' });
        }
        let completed = 0;
        for (let poll = 0; poll < 500 && completed < JOBS; poll += 1) {
          completed = await queue.getCompletedCount();
          await sleep(50);
        }
        let timer: NodeJS.Timeout | undefined;
        const [, signal] = (await Promise.race([
          victimExit,
          new Promise((resolve) => {
            timer = setTimeout(() => resolve([null, 'alive']), 1_000);
          }),
        ])) as [unknown, string];
        clearTimeout(timer);
        expect({ point, victim: signal }).toEqual({ point, victim: 'SIGKILL' });
        if (completed < JOBS) {
          // What is left, for the failure message: the unfinished jobs, the line, the holders.
          const left = await queue.getJobs(['wait', 'active', 'delayed', 'prioritized', 'failed'], 0, -1);
          const state = {
            jobs: await Promise.all(
              left.map(async (job) => ({
                id: job.id,
                state: await job.getState(),
                started: job.attemptsStarted,
                stalled: job.stalledCounter,
                delayLeftMs: job.delay > 0 ? job.timestamp + job.delay - Date.now() : null,
                failed: job.failedReason,
              })),
            ),
            line: await redis.zrange(`${prefix}~l:g`, 0, -1, 'WITHSCORES'),
            deadlines: await redis.zrange(`${prefix}~ld:g`, 0, -1, 'WITHSCORES'),
            meta: await redis.hgetall(`${prefix}~lm:g`),
            holders: await redis.zrange(`${prefix}:g`, 0, -1, 'WITHSCORES'),
            time: await redis.time(),
          };
          expect({ point, completed, state }).toEqual({ point, completed: JOBS });
        }
        // Never above the limit; and the run did load the group (a dead holder's slot may stay taken until its
        // TTL for the rest of a short run, so reaching exactly 3 after the crash is not required).
        const peak = Number(await redis.get(`${prefix}~test:peak`));
        expect({ point, peakAboveLimit: peak > LIMIT, loaded: peak >= LIMIT - 1 }).toEqual({
          point,
          peakAboveLimit: false,
          loaded: true,
        });
        expect(await redis.zcard(`${prefix}~l:g`)).toBe(0);
      } finally {
        clearTimeout(startTimer);
        await Promise.all(
          children.map(async (child) => {
            if (child.exitCode !== null || child.signalCode !== null) {
              return;
            }
            const exited = once(child, 'exit');
            child.send({ type: 'stop' });
            const timer = setTimeout(() => child.kill('SIGKILL'), 10_000);
            await exited;
            clearTimeout(timer);
          }),
        );
        await queue.obliterate({ force: true });
        await queue.close();
      }
    },
    60_000,
  );
});

# @hoshinotatsuya/bullmq-kit

[![npm](https://img.shields.io/npm/v/@hoshinotatsuya/bullmq-kit.svg)](https://www.npmjs.com/package/@hoshinotatsuya/bullmq-kit)
[![CI](https://github.com/HoshinoTatsuya/bullmq-kit/actions/workflows/ci.yml/badge.svg)](https://github.com/HoshinoTatsuya/bullmq-kit/actions/workflows/ci.yml)

[Russian version](./README.ru.md) · [Changelog](./CHANGELOG.md)

A production ops kit for open-source BullMQ: per-group limits shared by every replica (concurrency, rate, fair share), parking of jobs at the limit with pause, size cap and priorities per group, a graceful Worker shutdown, a dead-letter queue, orphaned job cleanup and a queue inspector. Not a BullMQ Pro clone: it wraps the Worker's processor and Redis, it does not change how BullMQ fetches.

Why the limit is a set of holders: a per-tenant limit for BullMQ built on a Redis `INCR`/`DECR` counter drifts silently: when the release of one failed attempt arrives three times (from its `finally`, from the Worker's `failed` handler and from a guard that frees the slot before the retry), a limit of 3 lets 5 jobs run; here a group is a set of holders with deadlines, so a repeated release frees nothing and a crashed worker's slot comes back on its own.

## Install

```sh
npm install @hoshinotatsuya/bullmq-kit ioredis
# for the /bullmq entry point (acquireOrDelay, acquireOrPark, WorkerShutdown, dead-letter queue):
npm install bullmq
```

## Example

```ts
import { GroupConcurrency } from '@hoshinotatsuya/bullmq-kit';
import { acquireOrDelay } from '@hoshinotatsuya/bullmq-kit/bullmq';
import { Worker } from 'bullmq';
import { Redis } from 'ioredis';

const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), { prefix: 'myapp:tenant-slots' });
const slot = { limit: 3, ttlMs: 60_000 }; // a crashed holder frees its slot after ttlMs

export const worker = new Worker<{ tenantId: string }>(
  'reports',
  async (job, token) => {
    const holder = `${job.queueName}:${job.id}`;
    // At the limit the job moves to `delayed` with backoff: not failed, no attempt spent.
    await acquireOrDelay(job, token, () => slots.acquireDetailed(job.data.tenantId, holder, slot));
    try {
      // ... the work; for work longer than ttlMs call slots.heartbeat(...) or use slots.withSlot
    } finally {
      await slots.release(job.data.tenantId, holder); // idempotent: a repeated release frees nothing
    }
  },
  { connection: new Redis({ maxRetriesPerRequest: null }) },
);
```

The limits work without BullMQ too: `GroupConcurrency` needs only a Redis client with `eval`; it sends scripts by SHA (`EVALSHA`) when the client also has `evalsha`, as every ioredis client does ([Quick start](#quick-start)).

## Why not X?

| Approach | Per-group limit shared by all replicas | What to keep in mind |
|---|---|---|
| A hand-written `INCR`/`DECR` counter per group | yes, one string key | correct only if every release is delivered exactly once. [`repro/counter-vs-holders.ts`](./repro/counter-vs-holders.ts) delivers the release of one job three times against a real Redis and prints 5 jobs running for the counter and 3 for `GroupConcurrency`; [`group-concurrency.redis.spec.ts`](./src/group-concurrency/group-concurrency.redis.spec.ts) ("release is idempotent") holds the same case for this package. A worker that crashes never sends its `DECR`. A counter that also records the holder (`SET holder NX` and the `INCR` in one script, a `DECR` only when `DEL` removed the holder) ignores repeated releases, but it still cannot give back the slot of a crashed holder without knowing who held it, and that is a set of holders again. It is simpler: one command per call, no scripts |
| BullMQ [global concurrency](https://docs.bullmq.io/guide/queues/global-concurrency) and [rate limiter](https://docs.bullmq.io/guide/rate-limiting) | no: one value for the whole queue | built into open-source BullMQ, nothing extra to run; a rate-limited job stays in `wait`. Group keys in the rate limiter were removed in BullMQ 3.0 (same page) |
| [BullMQ Pro groups](https://docs.bullmq.io/bullmq-pro/groups) | yes: [`group.concurrency`](https://docs.bullmq.io/bullmq-pro/groups/concurrency), global across workers; [per-group rate limit](https://docs.bullmq.io/bullmq-pro/groups/rate-limiting) | a [commercial](https://docs.bullmq.io/bullmq-pro/introduction) version from BullMQ's authors, and it works inside the queue: workers take jobs from the groups in turn (round-robin), so one tenant's burst does not hold back another's; Pro also has [batches](https://docs.bullmq.io/bullmq-pro/batches) (a worker takes several jobs in one run) and [observables](https://docs.bullmq.io/bullmq-pro/observables) (a retried job continues from the last value it emitted). This package does none of these, by design: it is an ops kit around the Worker's processor, not a Pro clone. [Pausing a group](https://docs.bullmq.io/bullmq-pro/groups/pausing-groups), a [maximum group size](https://docs.bullmq.io/bullmq-pro/groups/max-group-size) and [priorities within a group](https://docs.bullmq.io/bullmq-pro/groups/prioritized) exist here since 0.13.0, but as a wrapper around fetching: a job is still fetched once before it parks, `pause` stops the slots of a group (not the fetching), the size cap (`maxLineLength`) bounds the group's line of parked jobs (a job over it waits with `acquireOrDelay`'s backoff or fails, where Pro refuses the add), and the priority orders that line. With `acquireOrDelay` a job at the limit moves to `delayed` with backoff (no order within a group); with `acquireOrPark` it parks in its group's line until a release hands it the slot (one more start per park, `attemptsStarted`; a burst of one tenant is fetched once before another tenant's jobs are reached). In exchange one capture can cover several groups (`acquireMany`) and a pool can be shared by weight (`FairShare`). This package is not tested on Pro, and its orphan cleanup must not run on Pro queues |
| [bottleneck](https://github.com/SGrondin/bottleneck) `Group` with the Redis datastore | yes: `maxConcurrent` per key is shared through Redis | its README: queued jobs stay local to each process and priorities are local to each limiter; the jobs of a crashed client are cleared only by `expiration`, and a job running longer than `expiration` is failed. Its scripts take time from the Redis server (`redis.call('time')`), a repeated call of a job's callback is ignored, and the limiters of a `Group` expire after 5 minutes idle (`timeout`, 300 000 ms by default). It does more for rate shaping (`minTime`, `reservoir`) and is not tied to BullMQ. The latest npm release is 2.19.5 (2019-08-03) |
| [redis-semaphore](https://github.com/swarthy/redis-semaphore) `Semaphore` | yes: a semaphore on a Redis sorted set, shared through Redis | a general-purpose library for Node.js (6.0.0, 2026-10-12), not tied to BullMQ: it also has a mutex, a multi-permit semaphore and Redlock variants over several independent Redis nodes, and refreshes held locks automatically. Its release is a `ZREM` by identifier, so a repeated release has no effect; its scripts go by `EVALSHA`; a custom `identifier` with `acquiredExternally` lets another process (a job's handler) refresh and release the lock. Deadlines use the client's clock (the acquire script gets `now` from the caller), which is why its README asks for `lockTimeout` above the clock difference between nodes; a waiting `acquire` retries every `retryInterval` (10 ms by default). Here the holder is the BullMQ job out of the box, a job at the limit can be moved to `delayed` (`acquireOrDelay`), a waiter is woken by `release` (with a re-check every second as a fallback), and one capture can cover several groups (`acquireMany`) |
| [`@sparq/bullmq-groups`](https://github.com/sparq-ai/bullmq-groups) 0.1.5 | yes: `group.concurrency`, as in Pro | groups for open-source BullMQ with an API shaped like Pro's: a job waits in its group's own Redis list and enters BullMQ only when the group has a free slot; round-robin between groups, FIFO within a group. Look at it first if you need that order without Pro. Per its README (read on 2026-12-22, not run here): new, "not yet run in production"; no group rate limits; about 2.5 times the Redis work per job of plain BullMQ; producers have to use its `GroupQueue` |

The cells for BullMQ and BullMQ Pro come from their documentation as of 2026-11-29 (the Pro groups, batches and observables pages read again on 2026-12-13); the bottleneck cells from its README and source (2.19.5), the redis-semaphore cells from its README and source (6.0.0), both read on 2026-12-07; the counter row comes from the reproduction and the test linked in it.

## Reproduce it yourself

[`repro/`](./repro/README.md) runs the counter defect against a real Redis with one command, `sh repro/run.sh` (docker only): the smallest form, and a full BullMQ 6 scenario with failing attempts, retries and a worker killed mid-job, where a hand-written `INCR`/`DECR` limit of 3 that releases in `finally` and in the `stalled` handler ran up to 6 jobs at once when the worker died in the first fetch burst (3 to 5 when it died later, and at most 3 in most rounds: the moment is a setting, `REPRO_VICTIM`), with two more release places 5 to 12 whenever it died, and `GroupConcurrency` ran 3. A third side parks instead of delaying (`acquireOrPark`): also 3 in every round, with 2.5 fetches per job instead of 5.6 to 6.0. CI runs it on every push to main and every pull request.

## What it does

- **`GroupConcurrency`** — at most N concurrent jobs per group (tenant, project, IP), shared by all replicas, with lease renewal, waiting instead of polling, all-or-nothing capture of several groups, and pausing a group (no new slot by any path; running jobs finish). [GroupConcurrency](#groupconcurrency)
- **`GroupRateLimit`** — a token bucket per group (N starts per interval). [GroupRateLimit](#groupratelimit)
- **`FairShare`** — one pool split fairly between groups by weight. [FairShare](#fairshare)
- **`acquireOrDelay`** — at the limit, move the BullMQ job to `delayed` with exponential backoff instead of failing it or burning an attempt. [acquireOrDelay](#acquireordelay-bullmq)
- **`acquireOrPark`** — at the limit (or in a paused group), park the BullMQ job in its group's line — by the job's priority, FIFO within one, with an optional size cap; a release hands the slot to the first parked job. [Parking](#parking-acquireorpark-bullmq)
- **`WorkerShutdown`** — drain a Worker within an orchestrator grace period, abort what does not finish, report what was interrupted. [WorkerShutdown](#workershutdown-and-shutdowndeadlineerror-bullmq)
- **`attachDeadLetter` / `retryDeadLetter`** — copy jobs that failed for good into a dead-letter queue and replay them. [Dead-letter queue](#dead-letter-queue-bullmq)
- **`OrphanedJobsCleanup`** — delete job hashes that no status index references, with a BullMQ version gate and an atomic check-and-delete. [OrphanedJobsCleanup](#orphanedjobscleanup-orphan-cleanup)
- **`QueueInspector` / `toPrometheus`** — queue health (stuck active jobs, oldest waiting job, overdue delayed jobs, failed growth) as Prometheus text. [QueueInspector](#queueinspector-and-toprometheus-inspect)

## Contents

- [Requirements](#requirements)
- [Quick start](#quick-start)
- [Entry points](#entry-points)
- [Usage and API](#usage-and-api)
- [Performance](#performance)
- [Guarantees and limits](#guarantees-and-limits)
- [Failure behavior](#failure-behavior)
- [Compatibility](#compatibility)
- [Testing and development](#testing-and-development)

## Requirements

| Peer dependency | Range | Needed by |
|---|---|---|
| `ioredis` | `^5 \|\| ^6` | every entry point (any client with `eval` works for the limits) |
| `bullmq` | `^5 \|\| ^6`, optional | only `@hoshinotatsuya/bullmq-kit/bullmq` |

Node.js ≥ 24. The package is CommonJS with type declarations; it loads from ESM too.

**Redis and Valkey only, for the package's own state.** `GroupConcurrency`, `GroupRateLimit`, `FairShare`, `/inspect` and `/orphan-cleanup` keep or read their data in Redis (or Valkey), whatever backend the queues use. BullMQ 6 can keep a queue in PostgreSQL (`createPostgresBackend`): the `/bullmq` helpers (`acquireOrDelay`, `acquireOrPark` with `bullmqWaker`, `WorkerShutdown`, `attachDeadLetter`, `retryDeadLetter`) go through the Job and Queue API only and pass on such a queue (BullMQ 6.0.0 and 6.7.7, PostgreSQL 17, `pnpm run test:postgres`), with the limits in a Redis next to it. `/inspect` and `/orphan-cleanup` read a queue's Redis keys and cannot see a PostgreSQL queue: the inspector answers `known: false` for it (no job counts in its metrics), and the cleanup lists it in `unsupportedQueues` (no version in a Redis `meta`).

## Quick start

```ts
import { GroupConcurrency, isAdmitted } from '@hoshinotatsuya/bullmq-kit';
import { Redis } from 'ioredis';

const redis = new Redis(process.env.REDIS_URL ?? 'redis://127.0.0.1:6379');
const slots = new GroupConcurrency(redis, { prefix: 'myapp:tenant-slots' });

export async function handle(tenantId: string, jobId: string): Promise<string> {
  // ttlMs is how long a slot survives a crashed holder, not how long the work takes:
  // withSlot renews the slot every ttlMs / 3 while the work runs.
  const result = await slots.withSlot(
    tenantId,
    `reports:${jobId}`,
    { limit: 3, ttlMs: 30_000 },
    async (signal) => {
      // Long work must listen to `signal`: it is aborted with SlotLostError when the slot is lost.
      signal.throwIfAborted();
      return `report for ${tenantId}`;
    },
  );
  if (!isAdmitted(result)) {
    // The tenant already runs 3 jobs. retryAfterMs is the worst case (all holders crash), not a schedule.
    throw new Error(`busy, worst-case retry in ${result.retryAfterMs ?? 'never'} ms`);
  }
  return result.value;
}
```

All snippets in this README are excerpts from [`examples/`](./examples), which is type-checked against the package source on every `pnpm run typecheck`; a test (`src/readme-examples.spec.ts`) fails if a snippet here stops matching the examples.

## Entry points

| Import from | Exports | Requires |
|---|---|---|
| `@hoshinotatsuya/bullmq-kit` | `GroupConcurrency`, `LineSweeper`, `GroupRateLimit`, `FairShare`, `ACQUIRE_OUTCOME`, `isAdmitted`, `WAKE_OUTCOME`, `LINE_DEFAULTS`, `SlotLostError`, `SlotLostDuringWorkError`, types | `ioredis` |
| `@hoshinotatsuya/bullmq-kit/bullmq` | `acquireOrDelay`, `delayResolver`, `DELAY_ON_LIMIT_DEFAULTS`, `acquireOrPark`, `bullmqWaker`, `WorkerShutdown`, `ShutdownDeadlineError`, `attachDeadLetter`, `retryDeadLetter`, `DEAD_LETTER`, types | `ioredis`, `bullmq` |
| `@hoshinotatsuya/bullmq-kit/orphan-cleanup` | `OrphanedJobsCleanup`, `BULLMQ_KEYS`, `BULLMQ_SUPPORTED_VERSIONS`, `CLEANUP_DEFAULTS`, `CLEANUP_STOP_REASON`, `ORPHAN_VERDICT`, `unsupportedBullmqVersion`, types | `ioredis` (does not load `bullmq`) |
| `@hoshinotatsuya/bullmq-kit/inspect` | `QueueInspector`, `toPrometheus`, `lineToPrometheus`, `INSPECT_STATUSES`, types `QueueHealth`, `QueueInspection` | `ioredis` (does not load `bullmq`) |

`acquireOrDelay` is deliberately **not** exported from the root: `bullmq` is an optional peer, and the root entry must load in a project without it (a test loads the root with `bullmq` blocked, and loading `/bullmq` then fails). A lazy `require('bullmq')` behind a root re-export would move the "bullmq is not installed" failure from process start to the first capture that hits the limit, that is, into production work under load. For `moduleResolution: node` the subpaths are also described in `typesVersions`. Every exported constant is deep-frozen.

## Usage and API

### `GroupConcurrency`

`new GroupConcurrency(redis, options)`

| Option | Default | Meaning |
|---|---|---|
| `prefix` | — (required) | key prefix, keys are `<prefix>:<group>`. Use a distinct prefix per system even on separate Redis instances. In Redis Cluster the prefix needs a hash tag (`{myapp}:slots`): `acquireMany`, waiting and the line declare keys of several groups or prefix-wide keys in one script, and the constructor refuses an untagged prefix for every method, so all groups of a prefix live on one shard (see [Limits](#guarantees-and-limits)) |
| `onOutcome(group, outcome)` | — | metrics hook, called after Redis answered each capture (for `acquireMany`: each group with its outcome on success, each blocking group on refusal). Exceptions and rejected promises from the hook are swallowed (otherwise a slot already taken in Redis would leak to a caller that saw an exception). `group` is external input — use it as a Prometheus label only if the number of groups is bounded |
| `cluster` | detected from the client (`isCluster`) | Redis Cluster mode: a prefix without a hash tag `{…}` is rejected in the constructor instead of surfacing as `CROSSSLOT` later |
| `subscriber` | — | a dedicated connection (`redis.duplicate()`) for `acquireWaiting` and `withSlot(…, wait)`. Without it waiting is rejected; everything else works |
| `line` | — | parking: `{ wake, promoteRetryMs = 5 000, claimWindowMs = 300 000, onLineEvent? }`, see [Parking](#parking-acquireorpark-bullmq). Without it `claim`/`park` are rejected and `release` hands nothing off. With it every take of the instance (`acquire`, `reserve`, `withSlot`, `acquireMany`, `acquireWaiting`) stands behind the group's parked entries |
| `onGroupEvent(group, event)` | — | pauses: `paused` (with `until`) and `resumed` (`expired: true` when a pause ended by itself and this instance found it over). Exceptions swallowed, like `onOutcome` |

The client only needs `eval(script, numKeys, ...args)` (`GroupConcurrencyRedis`).

| Method | Returns | Notes |
|---|---|---|
| `acquire(group, holder, { limit, ttlMs })` | `'acquired' \| 'held' \| 'limit' \| 'paused'` | the same holder again → `held`, no extra slot spent, deadline extended; `paused` — the group is [paused](#pausing-a-group). Expired holders are removed by the same call |
| `acquireDetailed(group, holder, slot)` | `{ outcome, retryAfterMs }` | `retryAfterMs` at `limit` is the **worst case**: when a slot frees up if no holder releases or renews (the holder whose expiry actually opens a slot, also when the limit was lowered). `null` — not `limit`, or the group is closed (`limit: 0`) |
| `reserve(group, holder, slot)` / `reserveDetailed` | same as above | like `acquire`, but does **not** extend a slot the holder already holds: a short preparation lease must not shorten the lease of running work |
| `withSlot(group, holder, slot, work, wait?)` | `{ outcome: 'acquired' \| 'held', value } \| { outcome: 'limit' \| 'paused', retryAfterMs }` | acquire, run `work(signal)` with renewal every `ttlMs / 3`, release in `finally`. With `wait` it waits for a slot first (see below); the wait's `signal` cancels the wait only, and a cancelled wait never starts the work |
| `acquireWaiting(group, holder, slot, { timeoutMs, signal?, pollMs? })` | `{ outcome, retryAfterMs }` | queue up (arrival order) and get woken by `release`; `limit` on timeout or abort, also when the abort arrives while an attempt that wins the slot is in flight (that slot is released at once) |
| `acquireMany(holder, [{ group, limit }, …], ttlMs)` | `{ outcome, retryAfterMs, blockedBy }` | one script, all or nothing; a refusal changes nothing, not even deadlines of slots already held. Release each group with `release` |
| `heartbeat(group, holder, ttlMs)` | `boolean` | renews only a **live** slot (`ZADD XX`); after expiry or `clear` returns `false` and takes nothing |
| `release(group, holder)` | `boolean` | idempotent; wakes the first live waiter; with `line`, also wakes the entitled heads of the group's line (in the background) |
| `claim(group, holder, { limit, ttlMs, maxLineLength? }, entry?)` | `{ outcome, retryAfterMs, position, seq }` | the line-aware take of [parking](#parking-acquireorpark-bullmq): a free slot goes to the line first (by priority, FIFO within one); with `entry` (`{ ticket, safetyDelayMs, priority? }`) a refused caller enters the line, unless it already holds `maxLineLength` entries (`full`) |
| `park(group, holder, { seq, limit, safetyDelayMs })` | `{ position, woke }` | confirms the entry once the holder can be woken; re-checks capacity; `woke` — wakes started (they run in the background) |
| `unpark(group, holder, seq?)` | `boolean` | leaves the line (guarded by `seq`) and wakes the next entry |
| `withAcquiredSlot(group, holder, taken, ttlMs, work)` | the work's value | work in a slot already taken by `claim`/`acquireOrPark`, passing the take's outcome: renewal, abort on loss; release in `finally` after `acquired`, none after `held` (another run's slot) |
| `wakesSettled()` | `Promise<void>` | waits for the wakes in flight (each bounded by `promoteRetryMs`): before a shutdown closes the connections the waker uses |
| `line(group)` / `lineSummary({ maxGroups })` / `sweepLines({ maxGroups, lease? })` | snapshot / totals / call result | the line of one group; totals over about `maxGroups` groups of the prefix (whole index pages; the cursor is kept, so consecutive calls rotate through the index and `sampled` says how many were read), and `oldestAgeMs` exact over every group of the prefix in every call (a heads index that the line scripts keep, `<prefix>~lh`); one healing call over about `maxGroups` groups of the index (`cycleDone` when the cursor wrapped; with `lease` it first takes the prefix's sweep lease and answers `skipped` if another sweeper holds it; `LineSweeper` makes a whole cycle per pass) |
| `pause(group, { forMs? })` | `{ group, since, until }` | no new slot in the group by any path until `resume` (or `forMs` of Redis time); running holders keep their slots, see [Pausing a group](#pausing-a-group) |
| `resume(group)` | `boolean` | ends the pause; with `line` the entitled heads of the group's line are woken at once; `true` if this call ended a live pause (`false` for a timed pause that had already ended — it is still reported and the line woken, see [Pausing a group](#pausing-a-group)) |
| `paused(group)` / `pausedGroups()` | `GroupPause \| null` / `GroupPause[]` | one group's pause; every paused group of the prefix (for operators). `pausedGroups` also removes and reports pauses whose end has passed |
| `count(group)` | `number` | live holders |
| `holders(group)` | `{ holder, expiresInMs }[]` | live holders by deadline |
| `clear(group)` | `number` | remove all holders (stuck slots after an incident). Running holders lose their slots and the limit is exceeded while they finish |

`limit` is an integer ≥ 0 or `Infinity`: `0` closes the group, `Infinity` removes the limit (holders are still tracked). `ttlMs` is an integer in `(0, 2³¹ − 1]` (Node's timer limit; a larger value would silently become 1 ms). Outcomes are `ACQUIRE_OUTCOME.acquired | held | limit | paused` (and `full` from `claim`); test admission with `isAdmitted(outcome)` or `isAdmitted(result)` (it narrows a `withSlot` result to the one with `value`), not with `outcome === ACQUIRE_OUTCOME.limit`: since 0.13.0 there are two refusals, and that check reads `paused` as a slot. Do not compare with string literals (a copy of the strings in the caller is a second vocabulary for the same thing). A Redis error is an exception, not `false`. An empty group or holder, `ttlMs ≤ 0` and a fractional or negative `limit` are rejected before Redis.

```ts
  // The same with explicit acquire/release.
  const outcome = await slots.acquire(tenantId, jobId, { limit: 3, ttlMs: 10 * 60_000 });
  if (!isAdmitted(outcome)) {
    return;
  }
  try {
    // ... work; renew long work with: await slots.heartbeat(tenantId, jobId, 10 * 60_000)
  } finally {
    await slots.release(tenantId, jobId);
  }
```

#### Why a set of holders, not a counter

An `INCR`/`DECR` counter cannot be made idempotent. The release of a failed attempt arrives from several places (its `finally`, the Worker's `failed` handler, a guard that frees the slot before the retry), and one extra `DECR` hands out a slot nobody freed. A `stalled` handler releases too much on its own: BullMQ reports every job that was active on a dead worker as stalled, including jobs that were fetched at the limit and never took a slot, and a job it marks stalled while it still runs (a processor that keeps the CPU busy and misses its lock renewal, per the [BullMQ docs](https://docs.bullmq.io/guide/workers/stalled-jobs)) reaches its `finally` as well. In the full BullMQ scenario of [`repro/`](./repro/README.md) a counter that releases only in `finally` and in the `stalled` handler peaked at 6, 6, 6, 5 and 5 with a limit of 3 when the worker died in the first fetch burst, holding jobs it had fetched and not admitted, and at 3 to 5 when it died later; adding the `failed` handler and the retry guard gave 5 to 12 in every round, whenever the worker died. In a measurement on a live Redis a limit of 3 let 5 jobs run, with no log line; [`repro/counter-vs-holders.ts`](./repro/counter-vs-holders.ts) reproduces it. A "do not go below zero" guard does not help: the counter stays at a valid value while the slots of two running jobs have already been handed out.

Here a group is a ZSET of holders, and the score is the slot deadline:

| Operation | Property |
|---|---|
| `acquire` | a repeated capture by the same holder returns `held` and spends no slot; expired holders are removed by the same call |
| `release` | `ZREM` is idempotent: a repeat gives nothing away |
| `heartbeat` | renews only a **live** slot (`XX`); after removal it returns `false` and does not take a slot past the limit |
| a crashed holder | frees its slot by deadline, not never |
| the group key | expires with its latest holder: groups come from external input, and without expiry the keys would accumulate |

Time is the Redis primary's `TIME`, not the worker's clock, so worker replicas whose clocks drift agree on every deadline. It is wall time, not a monotonic clock: a clock step on the Redis host, or a failover to a replica whose clock differs, moves every deadline at once. All decisions are atomic Lua scripts.

#### Retry hints: `acquireDetailed`, `reserveDetailed`

At `limit`, `retryAfterMs` is the **worst case**: in how many ms a slot frees up if no holder releases or renews (Redis server time), that is, how long a slot takes to come back after its holders die. It is computed for the holder whose expiry actually opens a slot: with a limit below the number of holders (the limit was lowered at runtime) that is not the first holder but the `ZCARD − limit + 1`-th. With renewal (`withSlot`) the holder's deadline keeps moving `ttlMs` ahead, so the hint is almost always the full lease: measured (200 jobs, limit 10, 20 ms work, `ttlMs` 30 s), hint p50 29 996 ms while the actual wait for a slot was p50 560 ms. Waiting on the hint loses throughput by orders of magnitude; retry with exponential backoff from a small delay instead (`acquireOrDelay`). `null` means the outcome is not `limit` or the group is closed (`limit: 0`): it will never open by deadline. `acquire`/`reserve` return the plain outcome string.

`reserve` holds a slot for preparation: like `acquire`, but it does **not** extend a slot the holder already holds (`held`, deadline unchanged). A reservation is shorter than the working lease, and extending with it would shorten the slot of running work (for example, a scheduler that reserves on every pass, including the group where work is already running). After preparation move the slot to the working lease with a normal `acquire`.

#### `withSlot` and slot loss

The slot counts as lost if a renewal answers "no slot" **or** no renewal has been confirmed for `ttlMs − ttlMs/10` since the *send time* of the last confirmed one (its own timer, monotonic clock `performance.now()`). A request into a frozen network answers neither success nor failure — with `maxRetriesPerRequest: null` (required by BullMQ) or with ioredis defaults — and measuring from the send time is the safe side: Redis set the deadline no earlier than the send, while the reply time is late by an RTT in the unsafe direction. An earlier check that ran only on a failed renewal never ran there: through a freezing TCP proxy it gave two holders with a limit of 1 ([`with-slot.partition.redis.spec.ts`](./src/group-concurrency/with-slot.partition.redis.spec.ts)). On loss the work's `signal` is aborted with `SlotLostError` (`group`, `holder`, `reason`). The abort is cooperative: work that does not listen to the signal keeps running without a slot, and the group can run one more than the limit until that work stops. If the work returns a value anyway, `withSlot` **rejects** with `SlotLostDuringWorkError` (a subclass; the value is in `.value`, the loss in `.cause`): `acquired` means "all of the work ran under the slot". Renewals are single-flight (an offline queue does not accumulate them and does not fire them in a burst after the network returns), and the release in `finally` waits no longer than the slot can still exist in Redis: `ttlMs` from the send of the last confirmed renewal, so after a loss at most the loss margin (`ttlMs/10`). Through a frozen network a 3 s slot rejected 3 s after its loss before 0.12.0 and within 0.5 s now; the release is still sent and lands if the network comes back. With outcome `held` (the same holder already held the slot) `withSlot` renews but does not release it.

**Holder ids must be unique system-wide.** Two queues with one prefix have overlapping job ids; use `` `${queue.name}:${job.id}` ``. A stalled job retried on a second worker while the first still runs is the same holder: the second copy takes no slot of its own, and when the first copy releases, another job can enter while the second still runs. BullMQ renews the locks of all jobs of a Worker on one timer, so a Worker whose event loop is blocked misses them together: the excess can reach the number of that group's jobs the Worker was running (up to the limit, that is up to twice the limit in total). If that is unacceptable, include the job's lock token in the holder; a recovered job then waits for the stalled attempt's slot to expire.

#### Waiting instead of polling

Waiters queue up in a ZSET per group (arrival order); `release` publishes the name of the first *live* waiter (waiters with an expired registration are removed before the choice), so one freed slot wakes one waiter. A free slot goes to waiters in order: a holder takes it only if its place in the queue is below the number of free slots, so a later arrival does not overtake a waiter. A slot freed by expiry or `clear` publishes nothing and is picked up by the fallback re-check (`pollMs`, default 1 000 ms, at most `2³¹ − 1`, and not later than the hint). A waiter registration lives three re-checks, so a dead waiter does not block the queue. On `timeoutMs` or an aborted `signal` the outcome is `limit` and the waiter leaves the queue at once; an already aborted `signal` returns `limit` without touching Redis, and an abort that arrives while the attempt that wins the slot is in flight gives that slot back (through `release`) and still answers `limit`. A waiter that leaves while slots are free passes the wake-up on to the waiters now entitled: a release publishes to the head only, and a head that left right after it used to leave the next waiter to its re-check (980 ms with `pollMs` 1 000). A failed subscription (the `subscriber` disconnected) is not remembered: the next wait subscribes again.

- `subscriber` is a separate connection (`redis.duplicate()`): a connection in subscribe mode accepts no other commands.
- A plain `acquire` does not respect the queue — mixing is allowed, but order then holds only among waiters.
- `release` is a script (remove and wake the first waiter), not a bare `ZREM`: the client needs only `eval` (`evalsha` if present).

```ts
// Waiting for a slot needs a dedicated subscriber connection.
const slots = new GroupConcurrency(redis, { prefix: '{myapp}:slots', subscriber: redis.duplicate() });
```

```ts
export async function waitForSlot(group: string, holder: string): Promise<unknown> {
  // Queue up and be woken by `release` instead of polling; `limit` after 60 s.
  const result = await slots.withSlot(group, holder, { limit: 3, ttlMs: 30_000 }, async () => 'done', {
    timeoutMs: 60_000,
  });
  return isAdmitted(result) ? result.value : null;
}
```

#### Several groups at once

```ts
  // All or nothing: a refusal in one group changes nothing in the others.
  const taken = await slots.acquireMany(
    holder,
    [
      { group: `project:${projectId}`, limit: 1 },
      { group: `tenant:${tenantId}`, limit: 5 },
    ],
    30_000,
  );
```

A refusal in any group changes **nothing** — no new slots, no deadlines of slots already held (otherwise the refused holder would keep slots in groups where it does not work). `blockedBy` lists the blocking groups; `retryAfterMs` is the maximum over them (all of them must free up), `null` if one of them is closed. A repeated group in the list is rejected before Redis. In Redis Cluster the keys of one script must be in one slot, so the prefix needs a hash tag (`{app}:project-slots`), otherwise Redis answers `CROSSSLOT`; every script of the package takes its keys only from `KEYS`. The tag is checked by Redis's own rule (from the first `{` to the next `}`, empty means no tag), so `app{}{t}` and `{}x{t}` are rejected in the constructor even though they contain `{t}`: Redis would hash the whole key.

#### Pausing a group

`pause(group, { forMs? })` stops a group: from that moment no new slot is handed out in it by any path — `acquire`, `reserve` and their `Detailed` versions, `withSlot`, `acquireMany` (one paused group refuses the whole set, nothing is taken), `acquireWaiting`, `claim`, and no release, park, `unpark` or sweep wakes a job of its line that was not woken yet. The jobs woken before the pause go on being checked as without a pause (each check that finds the job on its way renews its claim window), so a woken job that waits in its queue through a pause longer than `claimWindowMs` keeps its place; when it arrives it is refused with `paused` and parks again in that place. Each refuses with `paused`, a distinct outcome: `limit` frees up when a holder leaves, `paused` only with `resume` or the end of the pause, and `retryAfterMs` says when that is (`null` — no end). A pause never cancels work: holders already running keep their slots, renew them (`heartbeat`, the lease of `withSlot` and `withAcquiredSlot`) and release them; a repeated take by a holder answers `held`. Waiters of `acquireWaiting` keep their places and wait on; `acquireOrDelay` moves a job to `delayed` without spending an attempt, as at the limit; `acquireOrPark` parks it in order. `resume(group)` wakes the entitled heads of the line at once (with `line` on the instance) and the first waiter (the one that takes a slot wakes the next ones); it works without `line`, and then the line is handed off by the next release, claim or sweep.

```ts
export async function maintenance(tenantId: string): Promise<void> {
  // No new slot for the tenant by any path; running jobs finish, parked jobs keep their places.
  await slots.pause(tenantId, { forMs: 30 * 60_000 });
  // ... the maintenance
  // The entitled heads of the tenant's line are woken at once.
  await slots.resume(tenantId);
}
```

**An expiry is optional, and both kinds of pause are visible.** A forgotten pause stops a tenant without an error, so by default nothing ends a pause but `resume` (as in BullMQ), and instead of a default expiry the pause is measured: `lineSummary()` reports `pausedGroups` and `oldestPauseAgeMs`, and `lineToPrometheus` exports them as `_paused_groups` and `_oldest_pause_age_seconds` (no per-group labels) — alert on the age. `forMs` ends a pause by itself after that long by Redis time, and that end is not silent either: the first call after it that meets the ended pause — `pausedGroups()`, `lineSummary()`, `sweepLines()` (a `LineSweeper` pass), `resume(group)` or a new `pause(group)` — removes it and reports `resumed` with `expired: true` through `onGroupEvent`, once. The sweep and `resume` hand the group's line off; `resume` then answers `false` (the pause had already ended), and a new `pause` starts a new pause after the report. Nothing wakes the line at the very moment a timed pause ends: waiters re-check then (their `retryAfterMs`), parked jobs are woken by the next sweep, release, claim or park in the group. `paused(group)` and `pausedGroups()` answer who is paused, since when and until when (`{ group, since, until }`, Redis time). Pauses live in two prefix-wide keys (`<prefix>~pu`, `~ps`) in the prefix's hash-tag slot; a take reads its group's pause with one `ZSCORE`. An instance on 0.12 or older does not see pauses (see [the rolling update](#a-rolling-update-from-012)).

### `GroupRateLimit`

```ts
// 60 calls per minute per API key, bursts up to 60.
const rate = new GroupRateLimit(redis, { prefix: 'myapp:rate' });
export async function callApi(apiKey: string): Promise<boolean> {
  const taken = await rate.take(apiKey, { limit: 60, intervalMs: 60_000 });
  // For a rate the hint is exact: a token is available in exactly retryAfterMs (unless someone else takes it).
  return isAdmitted(taken.outcome);
}
```

`take(group, { limit, intervalMs }, cost = 1)` — a token bucket of capacity `limit`, refilled evenly over `intervalMs`, server clock. External APIs limit the *rate*, not concurrency: a concurrency limit of 3 would still let through a hundred short calls per second. The answer is an `AcquireResult` with `exact: true`, so `acquireOrDelay` delays exactly by the hint instead of backing off. A taken token is not returned. The bucket key lives until the bucket is full again, so keys from external input do not accumulate. `cost` must be an integer in `[1, limit]` (a larger cost would wait forever). A refusal writes nothing to Redis (no dirty keys, AOF or replication traffic from a hot refused group); a grant writes the state in integer microseconds, and a take exactly `retryAfterMs` later is granted (before 0.12.0 about one in 50 such takes was refused once more with a 1 ms hint). The state also keeps the older `ts` field, so replicas on an older version read it during a rolling update.

### `FairShare`

```ts
// One pool of 20 workers; a big tenant cannot starve the small ones that are waiting.
const pool = new FairShare(redis, { prefix: 'myapp:pool' });
export async function inPool(tenantId: string, jobId: string, weight: number): Promise<void> {
  const taken = await pool.acquire('scans', tenantId, jobId, { poolLimit: 20, ttlMs: 60_000, weight });
  if (!isAdmitted(taken.outcome)) {
    return;
  }
  try {
    // ... work
  } finally {
    await pool.release('scans', tenantId, jobId);
  }
}
```

`acquire(pool, group, holder, { poolLimit, ttlMs, weight = 1, waitTtlMs = 60_000, pending? })` → `{ outcome, retryAfterMs, share, held }`. A group's share is `max(1, ⌊poolLimit · weight / Σ weights of active groups⌋)`; active groups are those with holders and those that were refused recently (`waitTtlMs`). A group gets a slot if the pool is not full and it is below its share, or if no *waiting* group is below its share — free capacity is never idle, and one group may take the whole pool while nobody else needs it. There is no preemption: excess is given back as work finishes. Set `waitTtlMs` no lower than the retry interval of the group's jobs (`maxDelayMs` of `acquireOrDelay`), otherwise the group "disappears" between retries and a big group takes the whole pool. A waiting group stays waiting after a grant until it holds its share, so a larger group does not fill the pool right behind its first slot (until 0.12.0 it left at the first grant, and a group of share 8 could end with 1); it leaves earlier when its wait runs out or when the caller says this was its last job (`pending: 1`, the group's jobs waiting for a slot, this one included). A group whose first slots come from a pool with room was never refused, so nothing says it wants more: pass `pending` above 1 and a grant below its share makes it waiting for `waitTtlMs`. Without `pending` a group whose work ended below its share keeps others from taking above theirs until `waitTtlMs` runs out, so free slots can stay free that long. `retryAfterMs` is when the refusal's reason can end without other activity: on a full pool, when enough holders expire for a free slot; on a refusal by the share of a waiting group, when the last such group's wait runs out, or earlier, when enough of the group's own holders expire to put it below its share.

Also `release(pool, group, holder)`, `holders(pool)`, `heartbeat(pool, group, holder, ttlMs)` (extends a live slot; `false` when it is gone, where a repeated `acquire` would silently take a new one) and `withSlot(pool, group, holder, slot, work)` — the same lease as `GroupConcurrency.withSlot`: renewal every `ttlMs / 3`, the work's signal aborted with `SlotLostError` on loss, `SlotLostDuringWorkError` if the work returned after the loss, release in `finally` only for `acquired`, bounded by how long the slot can still exist. `onOutcome(group, outcome, pool)` in the options sees every acquire. `FairShare` has no waiting for a slot (`acquireWaiting`), no line and no parking: `acquireOrPark` takes a `GroupConcurrency`; with a pool use `acquireOrDelay`. They are not part of 0.13.0 and not planned: the package is an ops kit for open-source BullMQ, and a line per pool would be a new scheduling feature on top of the share (as are round-robin between tenants and batches, which it does not provide either). For first-come order within a group use `GroupConcurrency` with `line`. In Redis Cluster the prefix needs a hash tag (one script uses three keys).

### `acquireOrDelay` (`/bullmq`)

```ts
    const holder = `${job.queueName}:${job.id}`;
    // At the limit the job goes to `delayed` with exponential backoff (no attempt spent).
    await acquireOrDelay(job, token, () =>
      slots.acquireDetailed(job.data.tenantId, holder, { limit: 3, ttlMs: 60_000 }),
    );
```

`acquireOrDelay(job, token, acquire, options?)` accepts any capture with a hint (`acquireDetailed`, `reserveDetailed`, `acquireMany`, `GroupRateLimit.take`, `FairShare.acquire`) and returns the success outcome. On a refusal — `limit`, or `paused` (the group is paused; the hint is the end of the pause, or `closedGroupDelayMs` caps the backoff when it has none) — it calls `job.moveToDelayed(now + delay, token)` and throws BullMQ's `DelayedError`: the job is neither failed nor charged an attempt.

The delay is `minDelayMs · 2ⁿ`, where `n` is the number of previous delays of this job (`attemptsStarted − attemptsMade − 1`), capped by the smaller of `maxDelayMs` and the hint (for a closed group: `closedGroupDelayMs`), plus a random jitter in `[0, max(jitterMs, delay · jitterFraction))`: the spread grows with the delay, otherwise the jobs of one wave would wake up together. An exact hint (`GroupRateLimit`) is used as is. Earlier versions used the hint itself as the delay, and with renewal the hint is about the full lease: every job at the limit waited about 30 s while slots were free within milliseconds (see [Performance](#performance)).

| Option | Default (`DELAY_ON_LIMIT_DEFAULTS`) |
|---|---|
| `minDelayMs` | 100 |
| `maxDelayMs` | 60 000 |
| `closedGroupDelayMs` | 60 000 |
| `jitterMs` | 250 |
| `jitterFraction` | 0.25 |
| `maxTotalWaitMs` | not set; when set, a job waiting longer since **creation** (`job.timestamp`, so including its own `delay`) fails with `UnrecoverableError` |
| `now`, `random` | `Date.now`, `Math.random` (for tests) |

- Every delay is a new *start* of the job: `attemptsStarted` grows, so a Worker's `maxStartedAttempts` counts delays too — leave room for them or do not set it. `attemptsMade` is not affected.
- Every delay costs a fetch and a move back. In the measurement in [Performance](#performance) (200 jobs, limit 10, median of 5 runs) 360 delays took 762 capture scripts and 1 530 BullMQ scripts; waiting instead of delaying took 700 and 460 for the same jobs, so one delay costs about one capture and three BullMQ scripts. A group with a large backlog keeps Workers busy fetching its jobs, and jobs of other groups queued behind them in `wait` start later.
- The backoff is per job, from that job's own delays: a job that has waited longer retries less often (up to `maxDelayMs`) than a fresh one, so jobs of one group do not start in arrival order and an old job can wait behind new ones. Where order within a group matters, park instead ([`acquireOrPark`](#parking-acquireorpark-bullmq): a line per group, FIFO within a priority, the job leaves the worker), wait (`withSlot` with `timeoutMs` serves waiters in arrival order, but a job waiting inside a processor keeps its Worker concurrency slot and its lock) or use BullMQ Pro groups.
- `maxTotalWaitMs` counts from creation: a job with `delay: 10 min` and a cap of 5 min fails at its first delay.
- Invalid options and an empty `token` are rejected **before** the capture (without the token BullMQ would substitute `'0'` and `moveToDelayed` would skip the lock check). A failing `moveToDelayed` (lock lost) is rethrown as is.
- `delayResolver(options)(retryAfterMs, delaysSoFar)` exposes the delay computation.
- Redis calls have no deadline of their own: a client with `maxRetriesPerRequest: null`, required by BullMQ, holds commands forever while Redis is unreachable. Give the limiter its own client with `commandTimeout`.
- The job is a structural type (`moveToDelayed`), not BullMQ's `Job`: the project has its own copy of bullmq.

### Parking: `acquireOrPark` (`/bullmq`)

An opt-in alternative to `acquireOrDelay`'s "take, then delay" loop. A job at its group's limit **parks**: it leaves the worker (no Worker concurrency slot, no lock), waits in BullMQ's `delayed` with a long safety delay, and holds a place in its group's line, next to the group's holders: by priority (the job's own BullMQ priority, FIFO within one priority). A release hands the free slot to the first parked job by promoting it (`Job#promote`, one BullMQ script). The slot is **reserved** for the woken job while it is on its way: a caller that is not in the line is refused (`claim` admits by place in the line; `acquire` and the other takes of an instance with `line` count the line's live entries), and the woken job takes it when a worker fetches it. The one exception is priority: a claim of strictly higher priority than the woken job's stands ahead of it and takes the slot, and the woken job parks again in its place (see *Strict priority* below). No phantom holder is written: the reservation is the entry itself, and it ends when the job claims, is found gone, or loses its place.

```ts
// The line wakes a parked job by promoting it in its queue: list every queue whose jobs park here.
const slots = new GroupConcurrency(new Redis({ commandTimeout: 5_000 }), {
  prefix: '{myapp}:tenant-slots',
  line: { wake: bullmqWaker([reports]) },
});
// Heals what no release wakes: a slot freed by expiry (a dead holder), a raised limit, a lost wake.
const sweeper = new LineSweeper(slots);
sweeper.start();
```

```ts
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At the limit the job parks (delayed, no attempt spent) and is woken in its turn.
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000 },
    });
    // Work in the slot that acquireOrPark took: renewed every 20 s, released in `finally` if `taken` is
    // `acquired` (on `held` the slot is another run's of the same job, and that run releases it).
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
      // ... the work, listening to `signal`
    });
```

**How a job parks.** `acquireOrPark(job, token, { slots, group, holder, slot }, options?)`:

0. Two cases never park, so their claim enters no line (no entry, no `parked` event, nothing to wake): the wait cap `maxTotalWaitMs` is spent — one last claim, and a refusal fails the job with `UnrecoverableError`; or the run already holds slots taken through `acquireOrPark` in other groups — a refusal gives them back and delays the job with `acquireOrDelay`'s backoff (one group per run, see the limits). Either way an entry left by an earlier park of the job in this group is removed.
1. `slots.claim(group, holder, slot, { ticket, safetyDelayMs, priority })`. A free slot goes to the line first: a caller takes it only if the group is not paused and its place in the line is below the number of free slots; a caller that is not in the line stands behind every entry of its priority or a higher one. Admitted, it returns `acquired` (or `held`); refused (`limit`, or `paused`), the same script enters the job into the line, or keeps its place (moved to its current priority) if it is already there; a line that already holds `slot.maxLineLength` entries takes no new one (`full`: the job is delayed with `backoff` instead, or fails with `failWhenFull`). The entry belongs to the JOB (its ticket: queue and id), not to the holder string: a job that comes back under another holder (a deploy changed the format) keeps its place. A job waits in one line at a time: entering a line removes the job's entry from another group's line (its group came from data that changed).
2. `job.moveToDelayed(now + safetyDelayMs, token)`: the job releases its lock and becomes promotable. If that move fails for a reason other than a lost lock, the entry is removed before the error is rethrown: the job goes to its retry backoff, and the line must not promote the retry early.
3. `slots.park(group, holder, { seq, … })` confirms the entry and re-checks capacity: a slot that freed between steps 1 and 3 wakes the job at once (a wake that arrived while the job was still active found it "in transit" and left the entry).
4. BullMQ's `DelayedError`: the Worker spends no attempt.

**Pause, size cap and priorities** (0.13.0). A paused group's jobs park in order and none is woken until `resume`, which wakes the entitled heads at once; a job woken before the pause keeps its place through it ([Pausing a group](#pausing-a-group)). The size cap travels with the limit, per call, because like the limit it belongs to the group (a tenant's plan): `slot.maxLineLength`. It is checked inside the script that adds the entry, so it holds under concurrent claims; an entry already in the line keeps its place when the cap is lowered below the line, and a refused claim is reported as a `full` line event. The priority is the job's `opts.priority` (BullMQ's convention: an integer from 0 to 2²¹, 0 — no priority, handed off first; then a lower number first), or `options.priority`. Priorities cost only the entries that have one: a line whose entries all have priority 0 keeps no priority order and runs the commands of 0.12.0; the order (`<prefix>~lp:<group>`) holds only the entries of a priority above 0, so the first such entry creates it with one command and the removal of the last one deletes it, whatever the line's length, and an entry of priority 0 behind prioritized ones is found by a search over the line, logarithmic in the distance, not by walking it ([Performance](#performance)).

```ts
export const capped = new Worker<ReportJob>(
  'reports',
  async (job, token) => {
    const group = job.data.tenantId;
    const holder = `${job.queueQualifiedName}:${job.id}`;
    // At most 1 000 parked jobs per tenant: past that a job waits with acquireOrDelay's backoff instead
    // (or fails with `failWhenFull: true`). The line takes the job's own BullMQ priority (job.opts.priority).
    const taken = await acquireOrPark(job, token, {
      slots,
      group,
      holder,
      slot: { limit: 3, ttlMs: 60_000, maxLineLength: 1_000 },
    });
    await slots.withAcquiredSlot(group, holder, taken, 60_000, async (signal) => {
      signal.throwIfAborted();
    });
  },
  { connection, autorun: false },
);
```

Work in the slot with `withAcquiredSlot(group, holder, taken, ttlMs, work)`, passing the outcome: after `acquired` it releases in `finally` on success, failure and loss; after `held` it only renews. `held` means the slot was this holder's before the claim — another run of the same job (BullMQ handed a stalled job to a second worker while the first still works) — and releasing it would give that run's slot away, as in `withSlot`.

**Who wakes, and how a woken job keeps its place.** Every `release` of a `GroupConcurrency` with `line` (including the ones in `withAcquiredSlot` and `withSlot`), a claim that is admitted (the next entitled entries, when several slots are free), a park, and `LineSweeper` (every 5 s, a whole cycle over the line index per pass, `maxGroups` groups per call) hand off. Wakes run in the background: `claim`, `park`, `unpark` and `release` return as soon as the group's Redis has answered, and each wake has `promoteRetryMs` to answer (a waker that hangs — the queue's Redis unreachable — is reported as `wake-failed` and does not hold the caller; `slots.wakesSettled()` waits for wakes in flight, before a shutdown closes the connections). A woken entry is stamped. A wake that nothing confirmed (a failing waker, a process that died between its script and its wake) is repeated after `promoteRetryMs`. Once a wake moved the job, the entry is only **checked** — `getJobState`, no promote — after `promoteRetryMs`, then at doubling intervals up to `claimWindowMs / 2`, and every check that finds the job waiting, prioritized or active **renews** its claim window: a job deep in a shared wait list keeps its place however long it waits there. A check that finds the job removed, completed or failed removes the entry and wakes the next one. Gone entries are handled in rounds, not one by one: the wakes of a round run concurrently, the gone ones are removed by one script per 500, which hands off once and also returns the entries behind the entitled ones for a look-ahead check (`wake(ticket, { confirmed: true })`, a state read; twice as many as were found gone, up to 500), so 2,000 removed jobs in front of a live one cost at most 16 removal scripts instead of 2,000 sequential round trips (a sweep waits for at most 32 rounds, the rest continues in the background). At most `line.wakeConcurrency` wakes and checks of an instance run at once, so a raised limit under long lines does not start thousands of promotes at once; one that finds it delayed again by something other than its line (a retry backoff after a failed run) leaves it there and does not renew it; one that finds it waiting in a paused queue does not renew it either, so a pause does not reserve the group's slots for its whole length. An entry that nothing renews loses its place after `claimWindowMs`. A refused promote is classified by BullMQ's error code `JobNotInState` and `getJobState`, not by message parsing. `bullmqWaker(queues)` promotes through a `Job` handle built on the queue (the constructor sends nothing to Redis in BullMQ 5.72–6.7, pinned by a spec), so a wake is one script without loading the job's payload; a ticket of a queue the process does not list answers `unwoken`, and a process that lists it wakes the job — run a `LineSweeper` in the processes whose waker knows the queues.

| Option | Default | Meaning |
|---|---|---|
| `line.wake(ticket, { confirmed })` | — (required) | wakes a parked entry, or with `confirmed` only checks where its job is; for BullMQ `bullmqWaker(queues)` |
| `line.promoteRetryMs` | 5 000 | an unconfirmed wake is repeated after this; the first check of a confirmed one comes after this, then the interval doubles up to `claimWindowMs / 2`; also the deadline of one wake call |
| `line.claimWindowMs` | 300 000 | the time a woken entry keeps its place while nothing confirms its job is on its way; every check that finds it waiting, prioritized or active renews it |
| `line.wakeConcurrency` | 64 | waker calls (wakes and look-ahead checks) the instance has outstanding at once — a hard ceiling. The rest wait their turn (each one's `promoteRetryMs` starts when it starts), and a call abandoned after `promoteRetryMs` keeps its place until it settles. A wake still waiting for its place is not queued twice: a newer stamp of the same entry replaces the one it carries. When abandoned calls hold every place, one `wake-failed` says so, and no wake of the instance starts until one of them settles: a waker whose calls never settle (a client without a command timeout on a frozen connection) stops this instance's wakes, and its parked jobs come back by their safety delay. Give the `Queue` instances passed to `bullmqWaker` a connection with `commandTimeout` (they make no blocking calls; do not share it with a Worker) |
| `line.onLineEvent(group, event)` | — | `parked`, `wake` (with the outcome), `wake-failed`, `park-failed`, `moved`, `expired`; exceptions swallowed |
| `safetyDelayMs` (`acquireOrPark`) | 600 000 | the delay of a parked job: it wakes by itself only if its entry was lost (a failover, an expired entry) |
| `maxTotalWaitMs` | not set | as in `acquireOrDelay`; also caps the safety delay, so the job comes back in time to fail; once it is spent, the last claim does not enter the line |
| `LineSweeper` `{ everyMs, maxGroups, jitter, exclusive, onError }` | 5 000, 100, 0.2, `false`, — | a pass (a whole cycle over the index) about every `everyMs`, each delay `everyMs × (1 ± jitter)`, never above the Node timer limit, and the first a random part of `everyMs`; `exclusive` — one sweeper per prefix through a lease in Redis (see the limits) |
| `backoff` | `acquireOrDelay`'s defaults | the delay when the park script fails after `moveToDelayed` (the entry from the claim still wakes it), for a refused second group of a run, and for a job a full line did not take |
| `slot.maxLineLength` | `Infinity` | the most entries the group's line may hold; a claim that would exceed it does not enter (`full`, a `full` line event) |
| `priority` (`acquireOrPark`) | `job.opts.priority`, else 0 | the entry's priority, an integer from 0 to 2²¹ (`LINE_DEFAULTS.MAX_PRIORITY`) |
| `failWhenFull` | `false` | a job a full line did not take fails with `UnrecoverableError` instead of waiting with `backoff` |

**A worker that dies.** The crash spec ([`acquire-or-park.crash.redis.spec.ts`](./src/bullmq/acquire-or-park.crash.redis.spec.ts)) kills one of three worker processes with `SIGKILL` after a refused claim, after `moveToDelayed`, after a park script that stamped entries (before its wakes), after a release script that stamped entries (before its wakes), when a woken job is fetched, in the middle of the work, and during `worker.close()`. With a safety delay of a minute every case completed all 30 jobs within the 25 s the test waits and never ran more than 3 at once (limit 3): the jobs came back by the line, the sweeper or BullMQ's stalled check. The first version entered the line in the park script, after `moveToDelayed`; a worker that died with jobs between the two left them delayed without an entry, and they waited out the safety delay. The refused claim enters the line now, and `park` confirms only the entry of its sequence, so a park that runs after its job was already woken and admitted elsewhere enters nothing.

**What an attack on the first version found, and what holds it now** ([`line.healing.redis.spec.ts`](./src/group-concurrency/line.healing.redis.spec.ts), [`acquire-or-park.healing.redis.spec.ts`](./src/bullmq/acquire-or-park.healing.redis.spec.ts); each case turns red under its mutation):

- A woken job that waited in a shared wait list longer than `claimWindowMs` came back as a newcomer, parked again at the tail, and the next woken entry kept the slot from everyone: the tenant **stopped**, not slowed (2 of 40 jobs during a 15 s backlog). The checks now renew a job seen on its way; on the same load (`bench/park-deep-wait.cjs`: 40 jobs of a tenant at limit 2 behind a shared backlog of 200 jobs, about 2.5 s in `wait`, `claimWindowMs` 1 s) it completed 12 during the 15 s backlog and all 40 at 19.0 s, each job parked once (1.95 starts per job), against 13 and 41.9 s (5.95 starts per job) for `acquireOrDelay`.
- Jobs that came back under another holder string (a deploy changed the format) or in another group left their old entries blocking a slot until `claimWindowMs` ran out (6 jobs, limit 2: 4.9 s instead of 0.15 s; with the default window, hours). An entry is the job's now, and one job waits in one line; the same 6 jobs completed in 0.18 s, with a window of 1.5 s and of 300 s alike.
- `withAcquiredSlot` after `held` released another run's slot, so two jobs ran at limit 1. It takes the outcome now and only renews after `held`.
- The wake was awaited inside claim, park and release with no deadline: a hung waker held the caller (a release Redis had already answered did not return within 3 s). Wakes run in the background now, each bounded by `promoteRetryMs`.
- Smaller ones: a re-check of a job in transit cost a promote and a state read every `promoteRetryMs` (now a state read at doubling intervals); index members of lines that expired unattended stayed until a sweep (every line script now removes a batch of them); a sweeper pass covered 100 groups (now a whole cycle); a job taking two groups could hold one while parked in the other; a plain `acquire` in a parked group could take every hand-off's slot; a failed `moveToDelayed` left an entry that promoted the retry early; more expired entries than one prune batch kept counting in ranks (a full batch is now followed by sweeps of the group until the rest is gone, and an expired entry is never woken).

**Limits of parking** (see also [Guarantees and limits](#guarantees-and-limits)):

- **Strict priority, no aging.** A lower priority is handed a slot only when no entry of a higher one waits, so a steady stream of higher priorities keeps it waiting for as long as the stream lasts (BullMQ's own priorities behave the same). No aging is built in: nothing measured so far needed it, and an aged order cannot be one sorted set read in O(log N). A woken job's slot stays reserved against callers of its own or a lower priority, but a caller of a higher priority that arrives meanwhile takes it, and the woken job, refused when it arrives, parks again in its place (one more fetch). `lineSummary().oldestAgeMs` and `line(group).oldestAgeMs` are the age of the OLDEST entry, whatever its priority, so a starved low priority shows there.
- **FIFO within one priority is the order of refusal within one group**, up to a permutation inside each set of jobs entitled at the same moment (at most `limit`). Measured on the 0.13.0 build (`bench/park-load.cjs`, 2026-12-13, [`bench/results/2026-12-13/sparse-order/`](./bench/results/2026-12-13/sparse-order), medians and ranges of 3 rounds; "at most" is the largest displacement of any round): 15 (11–20) of 189 parked jobs started after a job refused later than them, by at most 9 places (200 jobs, limit 10), and 83 (66–86) of 1,989, by at most 6 (2,000 jobs) — the same spread as 0.12.0 measured with it (7 (4–21) by at most 6, and 80 (69–82) by at most 9); with `acquireOrDelay` 159 (157–170) of 169 to 179 refused, by up to 177 places, and 1,791 (1,791–1,824) of 1,814 to 1,850, by up to 1,842 (3 rounds, `fifo-lines/delay-vs-park.jsonl`). Jobs admitted on their first try never enter a line; a retried job (a failed attempt) enters at the tail; a job whose entry lost its place (its window ran out unrenewed) re-enters at the tail.
- **A woken job's slot waits for it.** The reservation lasts while the job travels through its queue's `wait` list, behind every other tenant's jobs there, so a tenant's throughput under a deep shared backlog is bounded by `limit / (time in wait + work time)` — in `bench/park-deep-wait.cjs` (limit 2, about 2.5 s in `wait`, 100 ms of work) 12 of the tenant's jobs completed during a 15 s backlog against 13 with `acquireOrDelay`, which keeps more of them in `wait` at once; after the backlog parking finished the 40 jobs at 19.0 s and the loop at 41.9 s. A queue that is not paused but has no worker running keeps its woken jobs' places until they run or are removed. Where the shared wait list is deep and the work short, `acquireOrDelay` keeps more of the tenant's jobs in `wait` at once.
- **No round-robin between tenants.** A burst of tenant A is fetched once (and parked) before tenant B's jobs behind it in `wait` are reached: in the benchmark with 2,000 jobs of tenant A added before 50 of tenant B, B's first job started at 521 ms with parking against 271 ms with `acquireOrDelay`. A woken job goes to the tail of `wait`.
- **Every take of the instance stands behind the line.** With `line` configured, `acquire`, `acquireDetailed`, `reserve`, `withSlot`, `acquireMany` and `acquireWaiting` count the group's live entries, so they never take a slot a parked job is entitled to. An instance without `line` on the same prefix does not see the line: configure `line` on every instance that takes slots in groups where jobs park.
- **One group per run.** A run that took a slot through `acquireOrPark` and is then refused in another group gives its slots back and is delayed with `acquireOrDelay`'s backoff instead of parking: parking while holding could block both groups, and parking after giving them back let two jobs that take the groups in opposite order displace each other at every hand-off (both are woken at once and both retake their first group). Such jobs keep no FIFO in the second group. For several groups at once use `acquireMany` with `acquireOrDelay`.
- **Parked jobs are BullMQ `delayed` jobs**: `QueueInspector` counts them in `counts.delayed`, a dashboard shows them as delayed, and each fetch is a start (`attemptsStarted`): a parked job starts once when it parks and once when it is woken, plus once per safety wake. Measured: 1.95 starts per job of tenant A in `bench/park-load.cjs` and behind a deep shared backlog alike (`bench/park-deep-wait.cjs`; 5.95 with `acquireOrDelay` there, up to 9 for one job). Set `maxStartedAttempts` with that in mind.
- **Cost.** A parked job costs about six scripts however long it waits (the refused claim, `moveToDelayed`, the park, the promote, the confirmation, the admitted claim), plus a state read (`getJobState`) and a script for each check while it waits in `wait` after its wake — the interval doubles, so about log₂(time in wait / `promoteRetryMs`) checks plus one per `claimWindowMs / 2` (measured: 40 checks for 38 woken jobs that waited about 2.5 s each, 64 with a window of 1 s) — plus four scripts per safety wake (only if nothing woke it), plus the sweeper (one index read and one script per 25 groups per pass per process). The scripts do more than in the first version (the ticket map, the prefix pruning; since 0.13.0 a line with priorities also keeps its priority order): on 0.13.0 at 200 jobs parking took more Redis CPU than the loop (172 against 137 ms), at 2,000 less (1,361 against 1,687 ms; 2026-12-13, medians of 3 rounds). Memory: 536 bytes per parked entry on top of BullMQ's job, as in 0.12; about 70 more for an entry of a priority above 0 (its two members in the order; an entry of priority 0 adds nothing). The heads index behind the exact oldest age in `lineSummary` costs one `ZRANGE` and one `ZADD` in every line script: about 5% more Redis time per line script (200 lines × 20 hand-offs, 20,200 scripts, 3 runs each on Redis 8.12: 28.6 µs median per script without it, 30.2 µs with it), and two more scripts per `lineSummary` call. Numbers in [Performance](#performance).
- **Sweeping many lines.** A sweeper pass is a whole cycle over the line index: one index read per `maxGroups` groups and one script per 25 groups, so a slot freed by expiry is handed off within `everyMs` plus the length of a pass. Measured on Redis 8.12 (10,000 lines, one parked entry and a live holder each): a pass is 93 calls and 550 scripts, 70 ms of Redis CPU and 0.29 s of wall time, so one sweeper every 5 s costs about 1.4% of a Redis core. Without `exclusive` every replica with a sweeper makes every pass (the stamps keep them from waking an entry twice, so the cost is scripts, not double wakes): 50 replicas would take about 70% of a core — use `exclusive` or raise `everyMs` there. The jitter keeps replicas started together from sweeping in lockstep. With `exclusive: true` the sweepers of a prefix share a lease (`<prefix>~lsweep`, two periods long, renewed before every call of a pass): one sweeps, another takes over within two periods after it stops. A single call that outlives the lease (a sweep waits for its wakes) lets another sweeper take the lease during the pass, so both sweep for a while; the stamps still keep an entry from being woken twice within `promoteRetryMs` (measured: two exclusive sweepers every 50 ms, each wake 300 ms, two sweeps at once, no entry woken twice within 1 s). Use it only when every sweeping process's waker knows every queue whose jobs park under the prefix — the lease holder is the only one that wakes by sweeping.
- **`withSlot` after `acquireOrPark` is not the way to work in a parked group's slot:** it answers `held` (the claim already took the slot) and, by design, does not release it. Use `withAcquiredSlot`. It starts with one renewal (one more script per job), and that renewal is kept: it is the only check, right before the work, that the slot still exists (it expired or was cleared between the claim and the work) — without it the work would start in a slot that is gone.
- **Redis Cluster:** the line keys (the order `~lp:` and the pauses `~pu`/`~ps` included) live next to the group key (the prefix hash tag); no script touches both the group and the queue, so a queue on another shard is fine (the cluster spec asserts the two on different masters).

#### A rolling update from 0.12

0.12.0 and 0.13.0 can run on one Redis at the same time. The new structures have new keys — the priority order of a line (`<prefix>~lp:<group>`, a sorted set next to the line, whose 0.12 layout is unchanged; it exists only while the line holds an entry of a priority above 0) and the pauses (`<prefix>~pu`, `~ps`) — and no existing key changed its type, so no command of either version meets a `WRONGTYPE` after a deploy. Both versions park into, wake from and admit by the same line. A line without priorities has no order key, and both versions run it alike: FIFO, with the same commands. With priorities 0.12 hands off in FIFO order, 0.13 by priority. 0.13's order holds only the prioritized entries and names each by its sequence, so nothing is rebuilt when a 0.12 instance changed the line: an entry 0.12 entered is not in the order, which means priority 0; an entry 0.12 moved to another holder keeps its sequence and with it its priority (and once 0.12 woke it, 0.13's hand-off counts it as woken); the members of an entry 0.12 removed are dropped by the next 0.13 hand-off that meets them, or by the next 0.13 script that finds them at the head of the order — until then a place 0.13 counts can be smaller than it should (a job admitted a few places early, as 0.12 admits in FIFO order anyway), never larger, and they never leave a free slot to the next sweep: a hand-off that drops such members walks the entries of priority 0 again. They can make a prioritized entry be woken ahead of an entry of priority 0 they hid — the order, never the limit. One script drops up to `LINE_DEFAULTS.ORDER_LEFTOVERS_PER_SCRIPT` (256) of them, without spending the hand-off's budget. The order outlives the line's keys by an hour (`LINE_DEFAULTS.ORDER_TTL_MARGIN_MS`): 0.12 extends the line, not the order, so a line that only 0.12 instances keep alive would otherwise lose its priorities when the order expired; any 0.13 script on the group (a `LineSweeper` pass on a 0.13 instance, every 5 s) moves the order's expiry an hour past the line's again. An order whose line is gone (it expired by itself, or a 0.12 instance emptied it) is deleted by the next 0.13 script on the group, or expires after that hour (about 70 bytes per prioritized entry). Until every instance runs 0.13: a pause holds only for 0.13 instances (a 0.12 take in a paused group gets a slot), the size cap is checked only by 0.13 claims, and the two orders can wake different entries for the same free slots — whichever woken job arrives first is admitted, the other parks again in its place, and the limit holds. Pause groups, cap lines and rely on priorities once the rollout is done. [`rolling-update.redis.spec.ts`](./src/bullmq/rolling-update.redis.spec.ts) runs the published 0.12.0 (an npm alias in devDependencies) next to this version: scripts of both versions on one line, a pause and a cap that 0.12 does not see, a line that only 0.12 keeps alive past the order's old expiry, a line without priorities parked into and handed off by both versions in turn (no order key, the order of entry kept), entries 0.12 enters into a line with an order (before and after its first prioritized entry) and the last prioritized entry removed by 0.12 (0.13 then deletes the order), a prioritized entry 0.12 removed behind the head of the order (0.13's hand-off drops its members and wakes the next entry), members of 6 or 8 removed entries hiding the entries of priority 0 (a release still wakes the oldest one at once) and 10 of them behind a live head of the order, more than the hand-off's budget (the entry of priority 0 still gets the second free slot), woken prioritized entries that 0.12 admitted leaving members behind (the next woken entry is still admitted, never counted past its place), an entry 0.12 moved to another holder and woke (0.13 counts it as woken: never more jobs in transit than free slots), a line with an order emptied by 0.12, and BullMQ Workers of both versions parking 20 jobs into one group's line (once with 0.12's jobs parked first, once with 0.13's) with hand-offs crossing between the versions in both directions — every job completed once, never more than the limit at once, no failure.

### `WorkerShutdown` and `ShutdownDeadlineError` (`/bullmq`)

```ts
const worker = new Worker<ReportJob>(
  'reports',
  shutdown.track(async (job: Job<ReportJob>, token, signal) => {
```

```ts
process.once('SIGTERM', () => {
  void (async () => {
    // Stay below the orchestrator's grace period (e.g. 30 s in Kubernetes).
    const report = await shutdown.close({ deadlineMs: 25_000 });
```

`track(processor)` wraps the processor (in-flight accounting and a `signal` that the shutdown deadline aborts, merged with BullMQ's own signal); `attach(worker)` binds the Worker; `inFlight()` lists running job ids; `close({ deadlineMs, abortGraceMs = 1000, handBackDelayMs = 1000 })` → `{ drained, interrupted, handedBack, handBackFailed, durationMs }`:

1. `pause(true)` — stop taking jobs without waiting for running ones (otherwise the Worker would take new jobs while draining);
2. wait for started jobs until `deadlineMs` (tracked by the wrapper, not by events: a job delayed with `DelayedError` emits neither `completed` nor `failed`);
3. on deadline abort their signals with `ShutdownDeadlineError`, give them `abortGraceMs`, then `close(true)`; otherwise a normal `close()`;
4. report. Interrupted jobs will run again on another worker (stalled recovery) — that is why their ids are returned.

BullMQ's own signal (job cancellation) is forwarded to the wrapper's signal by an event, not with `AbortSignal.any`: in BullMQ 5.72 it is not a native `AbortSignal`, and `AbortSignal.any` failed every job (found by the `test:oldest` run). A job that the Worker picked up after shutdown started (BullMQ's pause does not cancel a blocking fetch already in progress) is not run: it is handed back with `moveToDelayed(now + handBackDelayMs)` — not "now", or the same Worker would pick it up in a loop — and listed in `handedBack`. If it cannot be handed back (`moveToDelayed` rejected, or the call had no token or the job no `moveToDelayed`), it is not failed — that would spend an attempt of a job nobody ran — and is listed in `handBackFailed` with the reason and `ran`. While the drain still waits it runs like the others, under the deadline (`ran: true`). Once the drain is over (it resolved, or the deadline passed) there is no time left for it: it is not run (`ran: false`), BullMQ gets a `DelayedError` and leaves it active without spending an attempt, its lock is no longer extended, and the stalled checker returns it to the queue after `lockDuration` — the fate of an interrupted job. Until the 0.12.0 review such a job ran after the drain with no deadline at all and held a plain `close()` for its whole length (2,088 ms with `deadlineMs` 100 and `abortGraceMs` 100), past the grace period. A rejected hand-back whose command did reach Redis (a lost reply) leaves the job delayed there, so it runs again later. Keep `deadlineMs` below the pod's grace period with room for `close`: SIGKILL comes after it. All three durations must be numbers in `[0, 2³¹ − 1]` (Node silently turns larger values and `NaN` into 1 ms); otherwise `close` rejects before the first step, and the rejection is not cached, so a retry with valid options shuts down. The same holds for `close` before `attach` (a SIGTERM during startup) and for a failure before `worker.close` is called (the pause rejected): job intake resumes, and a second `close` starts over. A second `close` after that returns the same report, and so does one after `worker.close` itself failed.

### Dead-letter queue (`/bullmq`)

```ts
// Jobs that failed for good are copied with reason, stack trace and data.
const detach = attachDeadLetter(worker, dead, { onError: (error) => console.warn(String(error)) });
```

```ts
export async function replayDeadLetters(): Promise<void> {
  for (const entry of await dead.getJobs(['wait'])) {
    await retryDeadLetter(entry, queue); // 'retried' (same job), 'readded' (same id) or 'already-retried'
  }
}
```

`attachDeadLetter(worker, deadQueue, { onError? })` returns a detach function. A job is copied only when it failed **for good** (attempts exhausted or `UnrecoverableError`) — judged by the job state, not by the event, which BullMQ emits on every failed attempt. A job in `failed` is final; so is a job that is already gone (`unknown`) while the Worker's job object carries `finishedOn`: that is what `removeOnFail: true` or `{ count: 0 }` leaves, because BullMQ deletes the job before it emits `failed` (until 0.12.0 such jobs were never copied). A retried attempt is in `waiting`, `delayed` or `prioritized` without `finishedOn` and is skipped. A job that exceeded `maxStalledCount` is copied too: the stalled checker does not fail it itself, it moves it back to wait with a deferred failure, and the Worker that fetches it next fails it without running it (`UnrecoverableError: job stalled more than allowable limit`, a normal `failed` event with the job; measured on BullMQ 5.72, 5.81, 6.0 and 6.7, pinned by a spec on each). The copy is made only by a Worker that has the dead-letter queue attached, so attach it to every Worker of the queue. Without the copy a failed job is removed by the retention policy together with its reason. The copy (`DeadLetterEntry`: `queue`, `jobId`, `name`, `data`, `opts`, `failedReason`, `stacktrace`, `attemptsMade`, `failedAt`) has a deterministic id (queue, job id, failure time), so a repeated event creates no duplicate. Write failures go to `onError` (otherwise they are ignored: an exception in a Worker event handler would crash the process).

`retryDeadLetter(entry, targetQueue)`: if the original is still in `failed` — `retry()` it (`'retried'`); if retention already removed it — add it again with the same id and safe options only (`DEAD_LETTER.RETRY_OPTS`: `attempts`, `backoff`, `priority`, `removeOnComplete`, `removeOnFail`, `lifo`; no `repeat`, `delay`, `parent`) (`'readded'`); if it exists in another state — reject (a retry would duplicate it). Then the dead-letter entry is removed. A queue-name mismatch is rejected.

A replay can be repeated on the same entry. Before the requeue it writes `replay.startedAt` into the entry and after it `replay.requeued` (through the entry's `updateData`). A call on an entry already requeued (its removal failed, or the processor running it crashed) only removes it and answers `'already-retried'`; so does a started replay whose original is no longer in that failure (queued, running, done, or failed again later, which made its own entry). One case cannot be told apart: a started replay without `requeued` whose original is gone. Either the requeue never happened (the process died before it, and retention had removed the original), or it did and the `requeued` record was lost (a timeout), and the job then ran and was removed by its own retention. Re-adding it would run the job a second time in the second case (measured: `removeOnComplete`, the record write timed out once, the next call re-added it and the job ran twice), so the call rejects with an error naming the job and `startedAt`, and the entry stays. After checking that the job did not run (its logs, its side effects), call again with `{ assumeNotRequeued: true }` to add it anew. An entry object without `updateData` (not a BullMQ job) records nothing, and a second call on it rejects as before. Inside a Worker processor on the dead-letter queue the entry is active and locked, and BullMQ refuses to remove it; an entry with a `token` is therefore not removed (`removeEntry` defaults to `false` there), and the processor's return completes it. `{ removeEntry }` overrides the default.

### Migrating from hand-written implementations

- **Defects the package closes.** A `heartbeat` of an expired slot took it again past the limit (`ZADD` without `XX` revived the slot); "already holds" is checked before the limit (otherwise a repeat by a holder at a full limit was refused); a pre-check without extending a held slot is `reserve`.
- **What the package does not have.** A mode without a holder deadline (the whole group key carries the deadline and activity extends it) for jobs that normally wait longer than any threshold; a second key with an index of addresses and giving a slot back through a cooldown; penalties and cooldowns per IP and host — a different mechanism.
- **Use a new key prefix.** ZSET commands on an old string counter key answer `WRONGTYPE` on every call right after rollout, and the scores of earlier ZSETs are replica clock or capture time, not a deadline by the server's `TIME`. Old keys simply expire.
- **Test on a real Redis, not on `ioredis-mock`:** its Lua uses 32-bit integers, `TIME × 1000` overflows into a negative "now", and slot deadlines do not work there at all.

### `OrphanedJobsCleanup` (`/orphan-cleanup`)

A job hash that no status index references (a desync after a connection drop in the middle of a transition) is an orphan. BullMQ never deletes it.

```ts
const cleanup = new OrphanedJobsCleanup(redis, {
  queuePrefixes: ['bull:emails', 'bull:reports'],
  // Without a logger a refused queue (unknown BullMQ version, nested queue) is one process warning.
  logger: console,
  // Replicas running the same schedule do the work once.
  runLockKey: 'myapp:orphan-cleanup-lock',
  // First run on an unfamiliar installation: report only, delete nothing.
  dryRun: true,
});
```

**A refused queue is not silent:** a queue of an unknown BullMQ version, with unreadable meta or with a nested queue is not cleaned (`scanned=0` for it), and it is listed in `report.unsupportedQueues` and warned in the log. Without a `logger` it is a process warning instead (`process.emitWarning`, code `BULLMQ_KIT_UNSUPPORTED_VERSION`, printed to stderr by Node), once per queue and cause in a process: until 0.12.0 a routine BullMQ minor bump turned the cleanup off without a word. `QueueInspector` with `orphans` reports such a queue's orphans as `null` with `orphansNote`, not `0`. An empty list of queues is rejected in the constructor: `:*` from an empty prefix would walk all of Redis. For a first run on an unfamiliar installation use `dryRun: true`: `orphanKeys` (what would be deleted) and `keptKeys` (what stayed and why) by category, nothing deleted.

**Version gate.** The cleanup deletes keys and knows BullMQ's key layout, so before each queue it reads `<queue>:meta` field `version` (`bullmq:X.Y.Z`, written by every `new Queue`). A queue outside the tested ranges — or without the field — is **not cleaned** and is listed in `report.unsupportedQueues` with a reason and in the log: "could not determine" does not mean "familiar layout". Tested ranges (`BULLMQ_SUPPORTED_VERSIONS.RANGES`, one per tested major): **5.72.0 … 5.81.x** and **6.0.0 … 6.7.x** (`MIN` is the lower bound, `MAX_MINOR` the last tested minor; patches inside it are accepted). All four bounds are tested, not declared: `pnpm test` runs the full suite against each of them (aliases in devDependencies). Below 5.72.0 there is no `keepLastIfActive` (the `dn:` key), and the suite is red on 5.71.1. The upper bound is a minor, not a major: BullMQ introduces service keys in minors (`dn:` in 5.72, `repeat:` job schedulers in 5.16, relay in 6.x). A test keeps each bound equal to the version of the alias the suite runs against, so raising a devDependency without raising the bound is red. A major outside the list (7, 4) is refused. Pre-releases are older than their release and are refused (`5.72.0-beta.1`, `6.0.0-beta.1`). `unsupportedBullmqVersion(raw)` returns the refusal reason or `null`.

**BullMQ 6 versus 5** — compared by source (Lua and `QueueKeys` of installed 5.81, 6.0 and 6.7) and by running the suite: names and types of queue keys are the same, and the job hash, `de:`/`dn:` and tails are written with the same fields. Differences the cleanup accounts for:

- pause no longer moves `wait` into the `paused` list: jobs of a paused queue stay in `wait`. The `paused` list is a leftover of queues paused under BullMQ 5 (BullMQ 6 moves it back to `wait` on `resume`); the cleanup still checks it — the jobs in it are alive;
- BullMQ 6 relay keeps its keys in `<prefix>::relay:{<ns>}:…` — with an EMPTY segment after the prefix, outside the queue space `<prefix>:<name>:…`. But if the relay prefix equals a queue prefix (`bull:orders`), its keys lie INSIDE that queue's space, and node and held-message hashes (without `timestamp`) would be deleted on the second sighting with `deleteUntimestamped` (probed on 6.7.7). So a key with an empty segment right after the queue prefix (`<queue>::…`) never becomes a candidate.

The key vocabulary is checked against the installed BullMQ's `QueueKeys.getKeys()` in every run (BullMQ's own `Queue.removeOrphanedJobs` is built on it), and the status indexes against the keys of a real queue holding job ids in every state: a new index in BullMQ is a red test, not deleted live jobs.

| | This package | Why |
|---|---|---|
| `waiting-children` among indexes | included | without it the hash of a flow parent waiting for its children is deleted as an orphan |
| job id with `:` | allowed; service tails are recognised by a pattern | skipping any suffix with `:` would hide orphans with such ids |
| TTL on live hashes | **none** | with unbounded waiting in the queue a TTL loses the job body |
| several queues with a shared budget | yes | one run does not grow with the number of queues |
| confirmation before delete | check and delete in one Lua script per hash | a job cannot enter an index between check and delete |
| a queue whose prefix is nested in the cleaned one | **the whole queue is refused**, plus a check in the script for each candidate | a BullMQ prefix may contain `:`: queue `x` with prefix `bull:jobs` lives in keys `bull:jobs:x:*`, and its live jobs are indistinguishable from orphans by the indexes of `bull:jobs` |
| a hash without `timestamp` | **not deleted** (option `deleteUntimestamped`) | a service hash of a BullMQ version the cleanup does not know looks the same |
| a key `<queue>::…` (empty segment after the prefix) | **not a candidate** | that is how BullMQ 6 separates relay; with a relay prefix equal to the queue prefix its hashes are inside the queue space. A job whose id starts with `:` is merely not cleaned |

About TTL: if waiting in the queue is not bounded, a TTL on the hash loses the job body in production. If the project bounds waiting by design, a TTL (for example 24 h) is safe — then it stays a separate mechanism of the project. The package sets no TTL: a safe deadline is knowledge of the project, not of the cleanup.

**One script per candidate.** A candidate (absent from the index snapshot) is checked and deleted by one Lua script, and the scripts of a batch go in one pipeline, so a job cannot enter an index between check and delete. The script keeps the hash if: it is not a hash (`TYPE` inside the script); a prefix before any `:` in the job id is itself a BullMQ queue — a hash `P:meta` with `version` or `opts.maxLenEvents`, or a string `P:id` (`kept.nested`; a full scan that sees `P:meta`/`P:id` refuses the whole queue before deleting); the job has a live `:lock` (`kept.locked`); the id is in any status index — `prioritized`, `delayed`, `completed`, `failed`, `waiting-children` (`ZSCORE`), `stalled` (`SISMEMBER`), then `wait`, `active`, `paused` (`LPOS`; lists go last because `LPOS` of an absent id walks the whole list — 15 ms per million items on Redis 7.4; an index of an unexpected type → `kept.unverifiable`); it is younger than `graceMs` by its `timestamp` against the Redis clock (a timestamp from the future is young too; a non-numeric one means unknown age and the hash stays); it lacks `name` and `opts`, which `storeJob.lua` writes in the same `HMSET` (`kept.notJob`); it has no `timestamp` and a field BullMQ never writes into a job hash (`kept.notJob`: a foreign hash in the queue's key space; `BULLMQ_KEYS.JOB_HASH_FIELDS` lists every field BullMQ 5.72 to 6.7 writes, and a spec drives real BullMQ through a job's life cycle to pin it for every version under test); it has no `timestamp` (`kept.untimestamped`, unless `deleteUntimestamped`, then on the second sighting and not before `graceMs`; until 0.12.0 any untimestamped hash qualified, a foreign `{owner, counter}` included); a pending deduplicated job (`dn:`) points at it. Otherwise it deletes the hash and the same tails BullMQ deletes (`:logs`, `:dependencies`, `:processed`, `:failed`, `:unsuccessful`, as in `removeJobKeys.lua`) and a deduplication key `de:` that points at it, together with `dn:` — otherwise the deduplication id would stay taken forever and every new job would silently "deduplicate" into a job that does not exist. The deferred job in `dn:` was waiting for the orphan to finish, which it never will, so its payload was already stranded; BullMQ drops it the same way when it removes a job, and the report counts it (`droppedDeduplicationNext`, keys in `droppedDeduplicationNextKeys`, a `warn` line; in dryRun, what would be dropped). It is not re-added as a new job. Re-adding would go beyond BullMQ, whose own `removeJob` deletes `dn:` with the job it waited for (pinned by a spec on every BullMQ under test), and creating a job from `dn:` is BullMQ-internal code (`moveToFinished.lua`: a new id or the stored `jid`, the `de:` key set anew, a flow parent and its dependencies, the list the job enters) that differs between 5.72 and 5.81. So the operator decides: run with `dryRun: true` first, read each hash in `droppedDeduplicationNextKeys` (`HGETALL`: `name`, `data` as JSON, `opts` in BullMQ's stored form, `jid` when the job had a custom id, `pk`/`pd`/`pdk` when it was a child in a flow), add the jobs that are still wanted through the producer (with its own options, not the stored ones), then run without `dryRun`. `:lock` is never deleted: a lock means a worker may still hold the job; it expires on its own.

Keys known in advance go in `KEYS`; `de:`/`dn:` are built by the script from the queue prefix (the deduplication id is known only inside), as BullMQ itself does. In Redis Cluster BullMQ works only with a hash tag in the prefix, so these keys are in the same slot. A probe on Redis 7.4 in cluster mode: the script reads and deletes an undeclared key of the same slot (with and without a `#!lua` shebang); only a key of another slot or another node is refused. Dragonfly rejects undeclared keys by default, but BullMQ itself requires `--default_lua_flags=allow-undeclared-keys` there.

**Flow.** BullMQ 5.81 creates no `:children` and `:parent` keys: the link is the fields `parentKey`/`parent` in the child hash and the parent's tails `:dependencies`, `:processed`, `:failed`, `:unsuccessful`. Every hash of the tree is in a status index (the parent in `waiting-children`, the children in theirs). A test on a real tree (grandchild and child completed, second child delayed) checks that among all keys of the queue the filter makes exactly the four tree hashes candidates.

| Option | Default (`CLEANUP_DEFAULTS`) | Meaning |
|---|---|---|
| `queuePrefixes` | — (required, non-empty) | `bull:<name>` per queue. An empty list is rejected: `:*` from an empty prefix would walk all of Redis |
| `dryRun` | `false` | delete nothing; `orphanKeys` lists what would be deleted, and the orphan share is computed from it |
| `deleteUntimestamped` | `false` | delete hashes without `timestamp` on the second sighting, not earlier than `graceMs`. In plain BullMQ late writes check `EXISTS` first, so such orphans hardly occur, while the risk of deleting a service hash is high |
| `graceMs` | 60 000 | a younger hash is never deleted |
| `maxJobsPerRun` | 5 000 | job hashes checked per run |
| `maxScannedKeysPerRun` | 200 000 | keys returned by SCAN per run, tails included (there can be many times more tails than jobs) |
| `maxRunMs` | 60 000 | run duration cap (checked between batches): SCAN with MATCH over tens of millions of keys walks all of them with few matches |
| `maxSnapshotZsetSize` | 100 000 | larger sorted sets are not snapshotted (`completed` without `removeOnComplete` holds millions of ids); candidates are first checked against them `CLEANUP_DEFAULTS.ZSET_PREFILTER_BATCH` (500) ids per script, and the live ones are kept (`kept.alive`) without entering the delete batches, which `maxListWorkPerBatch` sizes for a list walk they never need (until 0.12.0 3 000 live `completed` jobs next to a long `wait` cost 3 000 pipelines, one round trip each). Lists are always snapshotted: a list check is `LPOS`, O(N) per id |
| `maxSnapshotListSize` | 1 000 000 | a longer status list skips the queue for this run (`unsnapshottedIndexes`): the snapshot holds ids in process memory, and 10 M ids in `wait` are hundreds of MB. `Infinity` disables the cap (the client then needs no `llen`) |
| `maxListScan` | 1 000 000 (since 0.9.0; previously `Infinity`) | `LPOS … MAXLEN` per candidate; a longer list without the id near its start → `kept.unverifiable`, and the orphans of such a queue wait until the list shrinks. The default comes from the measurement in [Performance](#performance). `Infinity` — no cap; `0` is rejected (Redis reads `MAXLEN 0` as "the whole list") |
| `maxListWorkPerBatch` | 1 000 000 | shrink delete batches so that candidates × list length stays below this: Redis runs a pipeline in a row, and 100 orphans with a million-item `wait` would hold it for 1.5 s |
| `scanCount`, `batchSize`, `snapshotPage` | 500, 100, 10 000 | SCAN `COUNT`, candidates per pipeline, snapshot page; `0` is rejected |
| `highOrphanShare` | 0.1 | share of orphans that sets `report.highOrphanShare` |
| `reportKeysLimit` | 100 | keys returned in `orphanKeys` and per reason in `keptKeys` |
| `logger` | — | `{ log, warn, debug? }` (works with `console` and Nest `Logger`): a line per orphan (debug), the summary (log), truncation, unverifiable and large indexes (warn) |
| `scanClients` | the main client | Redis Cluster: SCAN covers one node — pass the masters, as a list or a function (`() => cluster.nodes('master')`, called every run, so failover is followed). The cursor is kept per node (`host:port` of an ioredis client, else its place in the list); check and delete go through the main client. An empty list is rejected |
| `runLockKey` | — | `SET NX PX` run lock for `maxRunMs` + 30 s; taken → `lockedOut: true`; only its own lock is released. With the lock, the walk state (SCAN cursors per node and queue, finished nodes, candidates carried over a time cap, the queue to resume with, sightings of hashes without `timestamp` in Redis server time) is kept in Redis at `<runLockKey>:state` (`{<runLockKey>}:state` for a key without a hash tag, so both share a slot), written only while the run still holds its own lock and kept for `CLEANUP_DEFAULTS.RUN_STATE_TTL_MS` (7 days). Whichever replica wins the next run, or a restarted process, continues the walk: until 0.12.0 the state was process memory, and with a restart or another replica every run began at cursor 0 and never got past the first `maxJobsPerRun` hashes. At most `MAX_SHARED_PENDING` (10 000) carried-over candidates and `MAX_SHARED_UNTIMESTAMPED` (10 000) sightings are kept; the rest are found again by the next cycle. Cleanups of different queues may share one `runLockKey`: each keeps the others' state, its own queues come first in the carried-over cap, and a full walk forgets only sightings of its own queues (until the 0.12.0 review a cleanup forgot the other's sightings on every full walk, so with `deleteUntimestamped` the other never reached its second sighting). State of a queue no cleanup walks any more stays until the key expires. A cleanup scheduled less often than weekly starts its walk over each time. Keep the key outside the queue key spaces |
| `cluster` | from the client (`isCluster`) | Redis Cluster: every queue prefix needs a hash tag, refused in the constructor otherwise |
| `now` | `performance.now()` (monotonic) | the clock of durations (the run cap, the grace of hashes without `timestamp`), for tests. Until 0.12.0 it was `Date.now`, so a clock step forward deleted untimestamped hashes early and a step back held a run past its lock |

`run()` → `CleanupReport`: `scanned`, `scannedKeys`, `deleted`, `durationMs`, `orphans`, `orphanKeys`, `highOrphanShare`, `dryRun`, `kept` (`alive`, `locked`, `young`, `unknownAge`, `notHash`, `unverifiable`, `untimestamped`, `notJob`, `nested`, `errors` — a command error in a pipeline reply counts as `errors`, not as deleted), `keptKeys`, `truncatedBy` (`CLEANUP_STOP_REASON`: `jobs` | `keys` | `time` | `null`), `unsnapshottedIndexes`, `unsupportedQueues`, `lockedOut`, `droppedDeduplicationNext`, `droppedDeduplicationNextKeys`. Concurrent `run()` calls on one instance share one run; between replicas use `runLockKey`. Scripts run by SHA (`EVALSHA`; the check script is about 2.5 KB of text), falling back to `EVAL` on `NOSCRIPT` (Redis restart, `SCRIPT FLUSH`, failover); a client without `evalsha` uses `EVAL`. The stop position at a cap is the SCAN cursor plus the number of keys already seen in that batch, so a batch with more hashes than `maxJobsPerRun` does not restart from its beginning every run. Between SCAN batches, snapshot pages and delete batches the process yields with `setImmediate` (not `await Promise.resolve()`, which lets neither timers nor I/O run). `ORPHAN_VERDICT` names the script's per-candidate answers; `BULLMQ_KEYS` is the key vocabulary. `OrphanedJobsCleanup.isJobKeySuffix(suffix)` says whether a key suffix after the queue prefix is a job hash (not a service key, a per-job tail or a nested space).

**Not supported:** BullMQ Pro groups (by Pro's description their jobs live in group keys, not in `wait`; the cleanup does not know those indexes and would see the jobs as orphans — not tested on Pro, do not run it on Pro queues); a client with ioredis `keyPrefix` (rejected in the constructor; BullMQ does not support it either).

### `QueueInspector` and `toPrometheus` (`/inspect`)

```ts
const inspector = new QueueInspector(new Redis(), { queuePrefixes: ['bull:emails', 'bull:reports'] });

createServer((_request, response) => {
  inspector.inspect().then(
    (health) => {
      response.setHeader('content-type', 'text/plain; version=0.0.4');
      response.end(toPrometheus(health));
    },
```

`new QueueInspector(redis, { queuePrefixes, maxActiveScan = 1000, maxWaitScan = 100, concurrency = 4, orphansConcurrency = 1, orphans = false, cluster? })`; `inspect()` → `QueueHealth[]` in `queuePrefixes` order, one Lua script per queue (consistent, server clock, read-only), `concurrency` queues at a time and `orphansConcurrency` orphan counts at a time (until 0.12.0 one after another: 40 queues with orphans took 0.4 s on a local Redis and grow with the round trip); the first failing queue rejects the call. `inspectSettled()` → `QueueInspection[]`, one per queue in the same order: `{ prefix, status: 'fulfilled', health }`, or `{ prefix, status: 'rejected', error }` for a queue whose snapshot failed, while the other queues still report; a failed orphan count keeps the queue's health, with `orphans: null` and the reason in `orphansNote`. `inspect()` keeps its behaviour. In Redis Cluster every prefix needs a hash tag (refused in the constructor; until 0.12.0 the first `inspect()` failed with `CROSSSLOT`):

| Field | Meaning |
|---|---|
| `known` | the queue has any key in this Redis (`meta`, `id` or an index); `false` — a mistyped prefix or a queue kept elsewhere (BullMQ 6's PostgreSQL backend): its zero counts mean "nothing here", and `toPrometheus` emits no job counts for it |
| `counts` | size of each index in `INSPECT_STATUSES` (`wait`, `active`, `paused`, `delayed`, `prioritized`, `waiting-children`, `completed`, `failed`) |
| `paused` | `meta.paused` (BullMQ 5 and 6) |
| `unexpectedTypes` | status keys of a wrong type — not read; their count `0` means "not read", and the other queues' snapshots do not fail |
| `stuckActive` | `{ count, scanned, sample }`: the `maxActiveScan` **oldest** active jobs (from the tail of the list: a worker puts a new job at the head) without `:lock` — the lock expired, so the worker died or does not renew |
| `oldestWaitAgeMs` | age of the oldest waiting job over `wait`, `paused` and `prioritized`; `null` — none. A Worker takes from the tail of `wait`, a `lifo` job is pushed at that tail, so the head and the last `maxWaitScan` jobs of each list are read, and the first job of up to `maxWaitScan` priority levels (`priority · 2³² + counter`). Exact unless more than `maxWaitScan` lifo jobs wait behind the oldest plain one, or more priority levels are in use; until 0.12.0 one fresh lifo job hid an hour-old backlog, and prioritized jobs were not looked at |
| `delayedOverdueMs` | how late the earliest delayed job is (growing means nobody moves delayed jobs to wait); `null` — none |
| `failedIncrease` | failures since this instance's previous snapshot, never negative; `null` on the first. With `failedTotal` on both snapshots it is that counter's growth (exact, whatever retention removed); otherwise the growth of `failed` floored at zero, blind to failures `removeOnFail` removed in between (until 0.12.0 a removal or retry of failed jobs made it negative) |
| `failedNetChange` | `counts.failed` minus the previous snapshot's, signed |
| `failedTotal` | BullMQ's own failure counter (`<prefix>:metrics:failed`, field `count`), only growing; present when the Workers collect metrics (Worker option `metrics`), `null` otherwise |
| `orphans` | orphan count via a dry-run cleanup with `orphans: true` (or cleanup options); a SCAN of the whole queue space — run it rarely; `null` otherwise, and `null` when it could not be counted (unsupported BullMQ version, unreadable meta, a nested queue, a held lock, a status list above the snapshot cap) |
| `orphansNote` | why `orphans` is `null` although counted, or `partial: …` when the dry run stopped at a cap (it continues from there on the next inspection); `null` — a full count or not counted |

`lineToPrometheus(summary, metricPrefix = 'bullmq_kit_line', labels = {})` renders the totals of `slots.lineSummary()` (parking): `_groups`, `_sampled_groups`, `_parked`, `_in_transit`, `_oldest_age_seconds`, `_longest`, without per-group labels. With more groups than `maxGroups` the totals describe the sampled groups only and the sample rotates between calls; raise `maxGroups` above the number of groups for exact totals. `_oldest_age_seconds` is exact over all groups in every scrape (the heads index), so an alert on it needs no window: until the 0.12.0 review it was the oldest head of the sample, and a stuck line showed up only within `groups / maxGroups` scrapes. Parked jobs are `delayed` jobs for the inspector: a growing `counts.delayed` with parking on is the line, not a stuck scheduler.

`toPrometheus(health, metricPrefix = 'bullmq_queue')` renders gauges `_known`, `_jobs{queue,state}` (only for known queues), `_paused`, `_unexpected_type_keys`, `_stuck_active`, `_oldest_wait_age_seconds`, `_delayed_overdue_seconds`, `_orphans`, `_orphans_measured` (with orphans on: 1 counted, 0 could not be — alert on it, an alert on `_orphans` alone reads the missing series as "none") and the counter `_failed_total` (alert on its `rate()`, not on the `failed` gauge, whose every drop `rate()` would read as a counter reset). Unknown values are omitted rather than rendered as `0`: "zero" and "not measured" are different answers. Labels are escaped; the only label besides `state` is the queue prefix. On BullMQ 6 a paused queue keeps its jobs in `wait` (`counts.wait` grows, `counts.paused` is zero, and `oldestWaitAgeMs` grows as in a queue without workers), so exclude `bullmq_queue_paused == 1` from alerts on wait age; on BullMQ 5 the same rule works unchanged.

## Performance

### `GroupConcurrency`

Measured with `bench/capacity.cjs` on 2026-12-07 (`pnpm build && REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs ../dist`): Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3) (linux/arm64), Redis 8.12.0 in docker, Node.js 24.22.1 on the host, ioredis 6.1.1, bullmq-kit 0.11.0. All callers run in one Node.js process over at most 8 connections, so the numbers describe that setup, not the ceiling of Redis. Every row is measured 5 times (8 000 operations each, 8 064 at 128 callers); a cell is the median and, in brackets, the range across the 5 runs. A pair is `acquire` + `release`. The same run is in [`repro/README.md`](./repro/README.md#benchmark-the-cost-of-a-slot).

**Baselines over the same connections:** what the setup itself costs, so the cost of a slot can be told apart from the cost of a round trip. An `INCR` + `DECR` pair is two round trips, like `acquire` + `release`.

| callers | `PING` | `INCR` + `DECR` pair | `acquire` + `release`, a new group per pair |
|---|---|---|---|
| 1 | 6 309/s (6 086–6 444), p99 0.49 ms | 3 167/s (2 887–3 251), p99 0.94 ms | 2 932/s (2 754–2 972), p99 1.00 ms |
| 8 | 25 746/s (23 502–26 687), p99 0.74 ms | 12 415/s (11 564–12 679), p99 1.47 ms | 10 714/s (10 589–11 423), p99 1.71 ms |
| 32 | 73 665/s (63 725–86 883), p99 1.06 ms | 42 194/s (35 359–43 170), p99 1.80 ms | 31 011/s (26 327–32 304), p99 2.33 ms |
| 128 | 206 240/s (187 624–230 105), p99 2.52 ms | 102 268/s (99 661–105 737), p99 3.18 ms | 59 837/s (57 554–60 931), p99 4.26 ms |

- **One caller is round-trip bound:** a slot pair (2 932/s) costs about what an `INCR` + `DECR` pair costs (3 167/s) over the same connection. With 128 callers the scripts show: 59 837 slot pairs/s against 102 268 counter pairs/s, p99 4.26 ms against 3.18 ms.
- **A new group per pair:** the acquire creates the group key and the release deletes it, so at most as many group keys exist at a time as there are callers; nothing is refused. The number of groups that exist in Redis does not enter the cost of a call (a call touches one key).
- **One hot group, limit 10:** 2 926/s for 1 caller, 10 548/s for 8. With 32 and 128 callers most calls are refusals at the limit (4 756 of 8 000 and 7 193 of 8 064), and a refusal is one script, so those rows (42 605/s and 87 984/s) are mostly the cost of a refusal, not of a pair.
- **`EVALSHA` instead of `EVAL`:** since 0.11.0 the scripts go by SHA (the acquire script is about 2 KB of text, its SHA 40 bytes). The same benchmark against a 0.10.2 build, run between two 0.11.0 runs: a new group per pair, 128 callers, 37 053/s (31 493–38 289), p99 7.00 ms, against 59 837/s and 56 014/s for 0.11.0; at 1 and 8 callers the difference is within the spread. Server-side, the run sent 581 535 scripts as `EVALSHA` and 2 as `EVAL` (the first call of each script after the `FLUSHALL`). A `NOSCRIPT` answer (a restart, `SCRIPT FLUSH`, a failover) is retried once via `EVAL`; it is recognised by the error's message, not by `instanceof Error`, so a client created in another realm (a Jest `globalSetup`, a `vm` context) or a wrapper that rejects with a plain `{ message }` object falls back too.
- **Variance:** the second 0.11.0 run gave 2 745, 10 800, 27 231 and 56 014 pairs/s for 1 to 128 callers, inside or near the ranges above. The previous version of this table was a single run per row, and reruns differed from it by 10–68%.
- **The number of holders in a group barely changes the cost:** one call against a group of 0, 1 000 and 100 000 holders, with a limit above the holders (the `ZCARD` check runs and admits) — p50 0.16 ms, p99 0.63 / 0.47 / 0.50 ms; a refusal at a full group (the limit equal to the holders, which also computes the retry hint) — p50 0.15–0.16 ms, p99 0.51 / 0.57 / 0.54 ms; nothing in the slowlog (same run; ZSET: removing expired holders and `ZCARD` are logarithmic, the hint reads one element by rank). The exception is the moment all holders of a big group expire at once: the next call removes them, a one-off O(N) that this benchmark does not measure.
- **Memory:** 116 bytes per group with one holder and an expiry (100 k groups — 11 MB; same run; 111 to 116 bytes across the five runs of that evening, 0.10.2 included), for keys of about 19 bytes (`bench:project-12345`) and holder ids of about 12 (`holder-12345`); longer prefixes, group names and holder ids add their length. Groups keyed by external input live no longer than their latest holder, so memory is bounded by the rate of new groups × `ttlMs`, not by their total number.
- **The ceiling is one Redis thread:** all decisions are scripts on one node. In Redis Cluster the prefix must carry a hash tag — the constructor refuses one without it for every method, not only for `acquireMany`, waiting and the line, whose scripts declare keys of several groups or prefix-wide keys — so ALL groups of a prefix live on one shard and a cluster does not raise the ceiling of one prefix; several prefixes (several `GroupConcurrency` instances with different tags) on different shards do. There is no per-group tag mode: single-group calls would allow one, `acquireMany` and the line would not.
- Each work in `withSlot` adds a renewal every `ttlMs / 3`: 10 k concurrent works with `ttlMs` 30 s are another 1 k scripts/s.

**Retrying at the limit: the hint versus backoff and waiting.** One hot group, limit 10, 20 ms work, `ttlMs` 30 s, 200 jobs — exactly the case where the `retryAfterMs` hint (the worst case) is almost the slot lease.

| path | total | slot wait p50 / max | Redis scripts |
|---|---|---|---|
| `acquireOrDelay` 0.5.1 (delay = hint), BullMQ 6.7.7, Worker concurrency 50 | 120.8 s (90.8–120.9) | 60.4 s / 120.6 s | 613 captures + 2 809 BullMQ (413 delays) |
| `acquireOrDelay` 0.11.0 (backoff from 100 ms), BullMQ 6.7.7, Worker concurrency 50 | 2.26 s (1.24–2.27) | 0.58 s / 2.11 s | 762 captures + 1 530 BullMQ (360 delays) |
| `withSlot(..., { timeoutMs })` 0.11.0 inside the same BullMQ processor — waiting for a release | 0.62 s (0.62–0.63) | 0.25 s / 0.48 s | 700 package + 460 BullMQ |
| `withSlot`, retry by polling min(50 ms, hint), no BullMQ (hint p50 29 999 ms) | 1.04 s (1.03–1.05) | 0.54 s / 1.02 s | 2 510 (1 900 `limit` refusals) |
| `withSlot(..., { timeoutMs })` 0.11.0, 200 calls in one process, no BullMQ | 0.47 s (0.46–0.47) | 0.24 s / 0.45 s | 800 |

Measured with `bench/acquire-or-delay-load.cjs` (`delay` or `wait`) and `bench/slot-wait-load.cjs` (`poll` or `wait`): `pnpm build && scripts/with-redis.sh node bench/<script> ../dist 200 10 20 30000 <mode>`. The 0.5.1 row: 2026-12-08, a build of the 0.5.1 commit against the same BullMQ 6.7.7, the same machine and a fresh Redis 8.12.0 per run, 5 runs interleaved with 5 runs of the current build, which took 1.54 s (1.44–1.55) that day; 0.5.1 moves in whole hints of 30 s (four runs at 120.8–120.9 s, one at 90.8 s), and on 2026-11-15 it had taken 90.9 s in one run on another machine with BullMQ 5.81 and Redis 7.4. The other rows: 2026-12-07, the machine and versions of the table above, a fresh Redis 8.12.0 per run, 5 runs; every number is the median of the 5 runs, with the range of the total in brackets. The script counts are the package's own calls, counted on its client, and the rest of the server's scripts (BullMQ's). The ideal is 400 ms (200 / 10 × 20). Waiting inside a processor holds the Worker's concurrency slot and the job's lock while the job waits: here all jobs belong to one group, so nothing else was waiting for those Worker slots. The first version of waiting woke the FIRST waiter on every release, and several releases at once woke the same one: 3.3 s with a re-check every second. Now the taker wakes the next waiters by the number of free slots left.

**Parking against the loop** (`bench/park-load.cjs`, 2026-12-08, the machine above, a fresh Redis 8.12.0 per run, BullMQ 6.7.7, one Worker with concurrency 50, 20 ms work, `ttlMs` 30 s, limit 10 per tenant; 3 rounds with the modes interleaved, median and range; raw results in [`bench/results/2026-12-08/`](./bench/results/2026-12-08)). Redis CPU is the main thread's `used_cpu` over the run. "Out of order" counts jobs of tenant A that started after a job refused later than them, and the most places one was overtaken by.

| load | mode | total | starts per job | scripts (package + BullMQ) | Redis CPU, ms | out of order (of refused), max places | tenant B: first start / finish, ms |
|---|---|---|---|---|---|---|---|
| 200 jobs | `acquireOrDelay` | 1.24 s (0.92–1.24) | 2.45 | 692 + 1,405 | 85 (76–93) | 179 (189), 188 | — |
| 200 jobs | `acquireOrPark` | 0.61 s (0.57–0.63) | 1.95 | 1,014 + 1,131 | 121 (99–130) | 2 (190), 4 | — |
| 200 jobs | `withSlot` wait | 0.54 s (0.53–0.63) | 1.00 | 687 + 476 | 48 (46–85) | — | — |
| 2,000 A + 50 B | `acquireOrDelay` | 30.84 s (30.30–31.26) | 5.37 | 13,069 + 28,869 | 1,597 (1,528–1,615) | 1,885 (1,909), 1,912 | 271 / 636 |
| 2,000 A + 50 B | `acquireOrPark` | 5.54 s (5.49–5.63) | 1.99 | 10,239 + 11,245 | 1,119 (1,075–1,156) | 39 (1,989), 9 | 521 / 647 |

- Parking fetches a deferred job about twice in all (the refusal and the hand-off), however long it waits; the loop's fetches grow with the wait (2.5 per job at 200, 5.4 at 2,000).
- At 200 jobs parking costs more scripts in the package (claim, park, the confirmation of each wake and the hand-off scripts) and more Redis CPU than the loop; at 2,000 it takes about half the scripts and 70% of the loop's Redis CPU. The first version of parking took 66 ms and 737 ms: the ticket map, the pruning of the prefix keys and the confirmation script cost the difference.
- Waiting inside the processor is still the fastest at 200 jobs of one tenant, but it holds a Worker slot and the job's lock while it waits.
- Tenant B's first job starts later with parking: tenant A's burst is fetched and parked once before the workers reach B. No round-robin.
- Hand-off, from the wake to the woken job's admission (same process): p50 3 ms, p99 up to 40 ms (wakes now run in the background, next to the caller's own work). Valkey 8.1.12, one round: 200 jobs: 0.57 s parked against 1.30 s with the loop; 2,000 jobs: 5.67 s parked against 30.20 s with the loop. Memory: 536 bytes per parked entry (holder ids of 38 bytes, tickets of 61: the ticket is stored three times, in the entry, the reverse map and the prefix ticket map with its deadline; `bench/park-load.cjs ../dist memory 100000`).
- A rerun on the final 0.12.0 build (after the independent check: the hard `wakeConcurrency` ceiling and the heads index), the same machine later that day, 3 rounds: 200 jobs 0.70 s parked against 1.44 s with the loop and 0.59 s waiting; 2,000 A + 50 B 5.59 s against 30.05 s, 1.99 against 5.23 fetches per job, 1,045 against 1,514 ms of Redis CPU; 536 bytes per parked entry. At 200 jobs every mode was 10 to 25% slower, the two the changes do not touch included, so the machine, not the change; the table and the raw lines are in [`bench/results/2026-12-08/`](./bench/results/2026-12-08).

**The cost of pause, size cap and priorities (0.13.0)** (2026-12-13, the machine above, a fresh Redis 8.12.0 per run; the published 0.12.0 and 0.13.0 interleaved, 5 rounds of `bench/park-load.cjs park` and 7 of `bench/line-cost.cjs`, the line scripts alone without BullMQ; raw results in [`bench/results/2026-12-13/fifo-lines/`](./bench/results/2026-12-13/fifo-lines)). The workload is the old one — no priority, no pause, no cap — so this is what everyone who upgrades pays:

| measure | 0.12.0 | 0.13.0 |
|---|---|---|
| parking, 200 jobs: total / Redis CPU | 0.77 s (0.68–0.78) / 149 ms (130–181) | 0.76 s (0.72–0.83) / 171 ms (155–196) |
| parking, 2,000 A + 50 B: total / Redis CPU | 5.80 s (5.77–5.97) / 1,218 ms (1,134–1,275) | 5.76 s (5.68–6.10) / 1,193 ms (1,143–1,238) |
| commands run by the server, 2,000 A + 50 B (inside scripts included) | 531,147 | 531,348 |
| scripts (package + BullMQ), starts per job | 10,239 + 11,523, 1.99 | 10,235 + 11,449, 1.99 |
| the line scripts alone, 10,400 scripts: Redis CPU / commands | 473 ms (419–532) / 294,853 | 489 ms (454–502) / 294,753 |
| memory per parked entry | 536 bytes | 536 bytes (and about 70 more for an entry of a priority above 0) |
| `acquire` + `release`, a new group per pair, 1 / 128 callers | 2,908 / 58,597 pairs/s | 2,864 / 59,384 pairs/s |
| one call against 0, 1,000, 100,000 holders, p50 | 0.16 ms | 0.16 ms |

- A line whose entries all have priority 0 runs the commands of 0.12.0, script by script (asserted with MONITOR in `line.fifo-cost.redis.spec.ts`): it has no priority order, and the one `EXISTS` each line script issued in 0.12.0 now also tells whether the line has an order and whether the prefix has a pause record, so neither costs a command; the pause is read (one `ZSCORE`, at most once per script) only while that record exists — a group of the prefix is paused, or a timed pause has ended and `pausedGroups`, `lineSummary`, `sweepLines`, `resume` or `pause` has not removed it yet — and only where it decides something. What is left is fixed, about 0.5 µs per line script (the `EXISTS` names seven keys, the group's state has more fields, the shared Lua defines a few more functions): 21.5 against 20.6 µs inside the scripts per line script, on one server, 10 rounds — below the spread of every workload above.
- A take (`acquire`, `reserve`, `acquireMany`, the queued acquire) reads its group's pause with one `ZSCORE`: within the spread of the benchmark (`acquire` + `release` measured on the first build of 0.13.0, whose takes are the same).
- With priorities a line keeps a priority order next to it that holds only its prioritized entries (two members each, about 70 bytes), so no script does work in proportion to the line's length when the first prioritized entry arrives or the last one leaves: in a line of 50,000 entries the switch on is 49 commands and 0.25 ms of Redis, where a build that ordered the whole line on the first prioritized entry (`2cb3ea4`) took 156 commands and 124 ms, repeated at every switch (`bench/order-flip.cjs`; [`bench/results/2026-12-13/sparse-order/`](./bench/results/2026-12-13/sparse-order)). An entry of priority 0 behind prioritized ones is found by a search (logarithmic in the distance), not by reading the run. With a priority on every job of tenant A, 665,850 commands and 1,343 ms (1,262–1,393) of Redis CPU at 2,000 A + 50 B against 530,821 and 1,116 ms without; with one on every tenth job, 781,997 commands and 1,328 ms: each hand-off searches past the prioritized entries that collect at the head of the line behind the entries of priority 0 (19% more commands than `2cb3ea4`, whose order held every entry, Redis CPU within the spread). The first build of 0.13.0 kept an order of every entry next to EVERY line, so it cost about as much without priorities: 679,200 commands and 1,376 ms (1,353–1,489) in the same session, 28% more commands and 12–29% more Redis CPU in its two earlier measurements ([`bench/results/2026-12-13/`](./bench/results/2026-12-13)).
- Order within one priority stays a permutation inside each set of jobs entitled at once (at most `limit`): out of order 15 (11–20) of 189 by at most 9 places against 7 (4–21) by at most 6 at 200 jobs, and 83 (66–86) of 1,989 by at most 6 against 80 (69–82) by at most 9 at 2,000 (3 rounds, `sparse-order/park-load.jsonl`; the largest displacement of any round).
- A line that a 0.12 instance changed during a rolling update is not rebuilt: an entry 0.12 entered has priority 0 by not being in the order, a moved entry keeps its sequence and so its members, and the members of an entry 0.12 removed are dropped by 0.13 when met.

**A woken job behind a deep shared backlog** (`bench/park-deep-wait.cjs`, same machine and day, 3 rounds, medians and ranges): tenant A, 40 jobs at limit 2 with 100 ms of work; tenant B kept at 200 waiting jobs for 15 s, so every job of A that comes back to `wait` stands about 2.5 s behind them (one Worker, concurrency 8); `promoteRetryMs` 250, a sweeper every 250 ms.

| mode | A completed during the backlog | all 40 completed at | starts per job of A (max) | checks of woken jobs |
|---|---|---|---|---|
| `acquireOrDelay` | 13 (10–13) | 41.9 s (40.3–42.6) | 5.95 (9) | — |
| `acquireOrPark`, `claimWindowMs` 1 s | 12 (12–12) | 19.0 s (19.0–19.1) | 1.95 (2) | 64 (64–66) for 38 woken |
| `acquireOrPark`, default window (300 s) | 12 (12–12) | 19.0 s (18.9–19.1) | 1.95 (2) | 40 for 38 woken |

The first version of parking completed 2 jobs of A during the same backlog with a window of 1 s and parked them 70 times: the woken entries expired in `wait`. The slot a woken job is given waits for it through `wait`, so during the backlog parking does not beat the loop; it does not stop, and it does not refetch.

### Orphan cleanup

Measured with `bench/orphan-cleanup.cjs` (`pnpm build && scripts/with-redis.sh node bench/orphan-cleanup.cjs`): Redis 7.4 in docker on a laptop; a queue of 100 k job hashes (90 k in `completed`, 10 k orphans) next to 1 M unrelated keys; Redis latency is measured by PING from another connection during the run.

| scenario | run | hashes/s | neighbour PING p50 / p99 / max |
|---|---|---|---|
| empty status lists | 1.3 s | 78 k | 0.36 / 3.3 / 5.4 ms |
| `wait` with 100 k | 12.1 s | 8.2 k | 9.9 / 15 / 41 ms |

- Unrelated keys are almost free: SCAN with MATCH walked 1.1 M keys and the run took 1.3 s.
- **The cost is orphans × length of the status lists.** The orphan check in the script runs `LPOS` over `wait`, `active`, `paused`, and an absent id walks a list fully: about 1 ms per orphan per 100 k items (here 10 k orphans × 100 k = +10.8 s). All that time Redis is busy with scripts and neighbouring commands wait: PING p50 grew 27×.
- When it is dangerous: a queue with a long `wait` (a processing backlog) and a mass desync at the same time — that is, exactly during an incident. `maxListScan` caps it (orphans with a long list stay until it shrinks, `kept.unverifiable`), or a lower `maxJobsPerRun` (the cost is split over runs).

**The `maxListScan` cap — the measurement behind the default** (`node bench/orphan-cleanup.cjs list-scan` and `list-scan-beyond` under `scripts/with-redis.sh`, Redis 7.4 in docker on a laptop, 2026-11-21). 20 k hashes, 2 k of them orphans; no orphan is in `wait`, so every `LPOS` goes up to the cap — the worst case. PING from a neighbouring connection every 2 ms; three repetitions per point, the p99 column is the spread across repetitions.

| `wait` length | `maxListScan` | run | deleted / unverified | PING p50 | PING p99 |
|---|---|---|---|---|---|
| 10 k | `Infinity` | 0.3 s | 2000 / 0 | 0.9–1.4 ms | 8.8–12.2 ms |
| 10 k | 1 M | 0.3 s | 2000 / 0 | 0.9–1.2 ms | 8.0–8.8 ms |
| 100 k | `Infinity` | 2.4 s | 2000 / 0 | 8.5–9.3 ms | 11.3–13.3 ms |
| 100 k | 1 M | 2.3 s | 2000 / 0 | 8.7–8.9 ms | 10.4–11.4 ms |
| 100 k | 10 k | 0.3 s | 0 / 2000 | 1.8–1.9 ms | 3.6–4.6 ms |
| 1 M | `Infinity` | 22 s | 2000 / 0 | 8.2–8.3 ms | 9.8–12.1 ms |
| 1 M | 1 M | 22 s | 2000 / 0 | 8.3–8.6 ms | 12.4–14.0 ms |
| 1 M | 100 k | 2.9 s | 0 / 2000 | 1.1 ms | 5.0–5.3 ms |
| 1 M | 10 k | 0.8 s | 0 / 2000 | 1.8–2.0 ms | 5.5–8.5 ms |
| 3 M, `maxSnapshotListSize: Infinity` | `Infinity` | 11 s (300 orphans) | 300 / 0 | 27.6 ms | 31.2 ms (max 51 ms) |
| 3 M, `maxSnapshotListSize: Infinity` | 1 M | 4.9 s | 0 / 300 | 7.7 ms | 9.5 ms (max 16 ms) |

- Up to a million, the neighbour's p99 does not depend on the cap: the delete pipeline is already bounded by `maxListWorkPerBatch` (about 15 ms of work per pipeline), and Redis answers others between pipelines. The cost of a long `wait` is the run duration and p50 (Redis is busy almost the whole run), not p99.
- Only ONE script is not split by anything: `LPOS` over a list longer than a million runs fully in one command. That is visible only with the snapshot cap lifted (`maxSnapshotListSize` defaults to a million too): with 3 M and no cap the neighbour's p99 is 31 ms, max 51 ms.
- Hence the default of 1 M: within the default snapshot cap the behavior is the same as without a cap (all orphans are deleted), and a lifted snapshot cap no longer opens an unbounded script. A cap of 100 k lowered p99 with a million-item `wait` from about 12 to about 5 ms but left ALL orphans of any queue with a backlog above 100 k uncleaned; if p99 matters more to you than cleaning during a backlog, set it explicitly.
- **Why not "search only near the ends of the list".** New jobs enter `wait` at the head (`LPUSH`) or the tail (`RPUSH` with `lifo`), so a window near the ends looks sufficient. But the snapshot of a long list is read page by page, not atomically: an `LREM` in the middle of the list during the read (job removal, `promote`, `changePriority`) shifts items from the unread part into the read part. A job that has been in the middle for a long time is missed by the snapshot, its `timestamp` is old, the grace period does not protect it, and only the full `LPOS` in the delete script finds it. So the full `LPOS` is a safeguard, not an inefficiency; `maxListScan` and `maxJobsPerRun` bound its cost.

## Guarantees and limits

- **Atomicity:** every decision of `GroupConcurrency`, `GroupRateLimit`, `FairShare` and every orphan check-and-delete is one Lua script; time is the Redis primary's `TIME`, not the worker's clock (it is wall time on the Redis host: a clock step there or a failover to a replica with a different clock moves every deadline).
- **Idempotent release:** `release` is a `ZREM`; repeating it changes nothing. A crashed holder frees its slot after `ttlMs`.
- **An advisory limit on one primary:** Redis replicates asynchronously, so a failover can lose the latest acquires and releases, and the limit can be exceeded until those jobs finish. [`WAIT`](https://redis.io/docs/latest/commands/wait/) after an acquire narrows that window at the cost of latency; it does not close it. Nothing fences work that outlived its slot: a holder learns of the loss from `heartbeat` or `withSlot`'s signal, and Redis does not refuse its other writes.
- **Bounded key space:** group keys expire with their latest holder; rate buckets expire when full; waiter queues expire with their registrations. Memory is bounded by the rate of new groups × `ttlMs`, not by their total number (≈ 116 bytes per group with one holder; Redis 8.12.0, 2026-12-07).
- **Throughput ceiling:** one Redis thread. Measured on 2026-12-07 (Apple M4, Redis 8.12.0 in docker, all callers in one Node.js process, median of 5 runs): 2.9 k acquire+release pairs/s for one caller, which is round-trip bound (an `INCR` + `DECR` pair over the same connection: 3.2 k/s), and 60 k/s for 128 callers (p99 4.3 ms; `INCR` + `DECR`: 102 k/s); the number of holders in a group barely changes the cost. A hash tag puts all groups of one prefix on one cluster shard — use several prefixes to scale out.
- **`retryAfterMs` is a worst case**, not a schedule: with renewal it is almost always the full `ttlMs`. Waiting on it loses throughput by orders of magnitude (measured: 200 jobs, limit 10, 20 ms work, `ttlMs` 30 s — 121 s with the hint as delay (0.5.1) and 1.5 to 2.3 s with exponential backoff (0.11.0), both through the same BullMQ 6.7.7 Worker on one machine; 0.62 s waiting inside the same Worker's processor, 0.47 s for 200 `withSlot` calls in one process without BullMQ).
- **Orphan cleanup cost** is orphans × length of the status lists (`LPOS` walks a list fully for an absent id): about 1 ms per orphan per 100 k list items, during which Redis serves others more slowly. `maxListScan`, `maxListWorkPerBatch` and `maxJobsPerRun` bound it; numbers in [Performance](#performance) and [`bench/`](./bench).
- **The dead-letter copy is best effort:** it is made by an event in the worker process; a process that dies between the failure and the copy does not make it, and a Worker without the dead-letter queue attached makes none (a job past `maxStalledCount` is failed by the Worker that fetches it next, which may be any Worker of the queue). It is a debugging aid, not a delivery guarantee.
- **Pausing a group** stops its slots, not BullMQ's fetching: a paused group's jobs are still fetched once, then parked (`acquireOrPark`) or delayed (`acquireOrDelay`). Holders already running keep their slots. Only instances on 0.13 or later see a pause.
- **A job at the limit is fetched first:** with `acquireOrDelay` the worker moves it to `delayed`; each delay is a new start (`attemptsStarted`) and costs about one capture and three BullMQ scripts; the backoff is per job, so there is no FIFO within a group ([`acquireOrDelay`](#acquireordelay-bullmq)). With `acquireOrPark` it parks in its group's line (by priority, FIFO within one) and is fetched again only when a release hands it the slot (about six scripts per parked job, plus a state read and a script per check while the woken job waits in `wait`, at doubling intervals); the order is by priority and, within one, the order of refusal within one group, there is no round-robin between groups, and a woken job goes to the tail of `wait` while its slot waits for it, so a deep shared wait list bounds the tenant's throughput ([Parking](#parking-acquireorpark-bullmq)).
- **Not provided:** a wrapper over the whole BullMQ API, a scheduler of repeatable jobs (BullMQ has job schedulers), slot holders without a deadline, preemption in `FairShare`, and waiting for a slot, a line or parking with `FairShare` (`acquireOrPark` takes a `GroupConcurrency`). Not planned, because the package is an ops kit for open-source BullMQ, not a BullMQ Pro clone: round-robin fetching between groups, batches, and resuming a retried job from its last emitted value (BullMQ Pro's observables) — Pro does these inside the queue.
- **Messages:** error messages, log lines and Prometheus `HELP` texts are in English. Programmatic fields (`outcome`, `reason`, report fields, error classes) are stable; do not parse message texts.

## Failure behavior

The package fails closed — "could not determine" never means "allowed":

- a Redis error is an exception, not `false`: "could not ask" and "not allowed" are different answers, and the caller picks the policy;
- invalid arguments (empty group or holder, `ttlMs ≤ 0` or above `2³¹ − 1`, fractional or negative `limit`, `cost` above capacity, missing hash tag in cluster mode, empty `queuePrefixes`, zero batch sizes) are rejected **before** any Redis call or in the constructor;
- orphan cleanup does not delete when in doubt: an unknown or missing BullMQ version, a nested queue, an index of an unexpected type, a list too long to check, a non-numeric or missing timestamp, a hash without `name`/`opts` — all keep the hash and are counted in `kept` or `unsupportedQueues`. Without a `logger`, a refused queue is one process warning (`BULLMQ_KIT_UNSUPPORTED_VERSION`) besides the report;
- `withSlot` treats an unconfirmed renewal as a lost slot after `ttlMs − ttlMs/10`, aborts the work and rejects even if the work returned;
- a frozen network: test it with a client that has `commandTimeout`; the BullMQ client (`maxRetriesPerRequest: null`) waits forever by design.

## Compatibility

| | Supported and tested |
|---|---|
| Node.js | ≥ 24 |
| Redis | 7.4 and 8; Redis Cluster 7.4 (three masters) |
| Valkey | 8.1.12 (`valkey/valkey:8-alpine`, 2026-12-08): the full suite with BullMQ 6.7.7 + ioredis 6.1.1, BullMQ 5.81.5 + ioredis 6.1.1 and BullMQ 5.72.0 + ioredis 5.11.1 (343 tests each in 0.11.2; 0.12.0 passed its 481 with BullMQ 6.7.7 + ioredis 6.1.1), a three-master Valkey cluster (8 tests) and the reproductions (`repro/run.sh`: AFTER peak 3 in every round); `pnpm test` repeats the first and the cluster |
| `ioredis` | 5 (5.11.1) and 6 (6.1.1) |
| `bullmq` | 5 and 6 (peer `^5 \|\| ^6`); orphan cleanup only for 5.72.0–5.81.x and 6.0.0–6.7.x |
| BullMQ 6 on PostgreSQL | the `/bullmq` helpers, on BullMQ 6.0.0 and 6.7.7 with PostgreSQL 17 (`pnpm run test:postgres`); the limits stay in Redis; `/inspect` and `/orphan-cleanup` do not see such queues (see [Requirements](#requirements)) |
| TypeScript (consumer) | 5.9, 6.0, 7 — CJS and ESM, checked on the packed tarball |
| a rolling update from 0.12 | 0.12.0 and 0.13.0 on one Redis and one prefix: no key changed its type; pauses, caps and priorities hold for 0.13 instances only ([details](#a-rolling-update-from-012)); `rolling-update.redis.spec.ts` runs the published 0.12.0 in every version run |

Do not test against `ioredis-mock`: its Lua uses 32-bit integers, `TIME × 1000` overflows, and slot deadlines do not work there at all. Dragonfly rejects undeclared keys by default (BullMQ itself requires `--default_lua_flags=allow-undeclared-keys` there).

**Not tested:** Dragonfly, BullMQ Pro. Valkey reports `redis_version:7.2.4` for client compatibility; its own version is `valkey_version`.

## Testing and development

```sh
pnpm install
pnpm run typecheck   # src and examples/
pnpm run lint        # biome
pnpm test            # eight runs, see below; needs docker
pnpm run test:consumers  # the packed tarball in throwaway projects; needs network access to the npm registry
pnpm run build
```

`pnpm test` runs the suite eight times through `jest-groups` (groups of at most 300 tests, at most 2 workers, one group after another), each time against a throwaway Redis in docker, and fails if any test was skipped (a suite without Redis is red, not green):

| Script | BullMQ | ioredis | Redis |
|---|---|---|---|
| `test:latest` | latest 6 (devDependency) | 6 | 8 |
| `test:bullmq5` | latest 5 (`bullmq-5`) | 6 | 7.4 |
| `test:bullmq6-oldest` | 6.0.0 (`bullmq-6-oldest`) | 5 (`ioredis-5`) | 8 |
| `test:oldest` | 5.72.0 (`bullmq-oldest`) | 5 (`ioredis-5`) | 7.4 |
| `test:cluster` | latest 6 | 6 | Redis Cluster 7.4, three masters (docker, or local `redis-server` processes) |
| `test:valkey` | latest 6 | 6 | Valkey 8 (`valkey/valkey:8-alpine`) |
| `test:valkey-cluster` | latest 6 | 6 | Valkey 8 cluster, three masters (always docker) |
| `test:postgres` | latest 6, then 6.0.0, queues on PostgreSQL 17 (`postgres:17-alpine`) | 6, then 5 | 8 (the limits) |

Before the tests each run prints the server it got, read from `INFO server` (`[redis-test] server: valkey 8.1.12 (reports redis_version 7.2.4); image: valkey/valkey:8-alpine`), and the Valkey runs refuse any other server (`REDIS_TEST_EXPECT_SERVER=valkey`), so an address already set in the shell cannot turn them into a Redis run.

The substitution is jest's `moduleNameMapper` (`BULLMQ_UNDER_TEST`, `IOREDIS_UNDER_TEST`): it applies to the whole module graph, including ioredis inside BullMQ 6 (a peer there). Set `REDIS_TEST_URL` / `REDIS_CLUSTER_TEST_NODES` to use an existing Redis instead of docker.

`pnpm run test:consumers` is the consumer matrix (`scripts/consumer-matrix.sh`): the packed tarball is installed with `npm install` WITHOUT `--legacy-peer-deps` (a too narrow peer would be `ERESOLVE` for every consumer) into projects with ioredis 5/6, BullMQ 5/6 and without BullMQ, TypeScript 5.9, 6.0 and 7, CJS and ESM; each runs tsc over code that passes REAL `Redis`/`Cluster`/`Worker`/`Queue`/`Job` objects to the package API and loads every entry point. `src/consumer-types.spec.ts` compiles the same client pairs inside the suite.

- Everything that depends on Redis runs against a real Redis and a real BullMQ: atomicity, slot deadlines, server time; the key layout is written by BullMQ itself.
- Failures are injected for real: a freezing TCP proxy (`src/testing/freezing-tcp-proxy.ts`: socket open, no bytes) in both ioredis client modes, failed renewals, `SCRIPT FLUSH` (`NOSCRIPT`), malformed script replies, pipeline errors.
- Assertions about time use the order of events and values from Redis, not the test's clock (gate `specsDoNotTimeWithWallClock`): "A noticed the loss" before "B took the slot"; a waiter got a slot with a re-check once a minute, so the publication woke it.
- Every change of 0.6.0 was checked by mutation, counted by failed tests: a removed change must turn a test red. That found and closed weak tests: a nested queue without `meta` (the `id` sign), deleting hashes without `timestamp` "by default" (the test passed the option explicitly), a Worker pause with one slot, a race of BullMQ's blocking fetch after pause. 0.13.0 was checked the same way: every new behaviour red on 0.12.0 first, then 24 mutations of the change, all red (the list is in the CHANGELOG); one (the look-ahead walking the line by sequence) was green at first and its spec was rewritten.
- The key vocabulary is checked against the installed BullMQ's `QueueKeys.getKeys()` in every run and against the keys of a real queue holding job ids in every state.

Benchmarks are in [`bench/`](./bench) (`pnpm build && scripts/with-redis.sh node bench/<script>.cjs`).

## Security

Report vulnerabilities privately, as described in [SECURITY.md](./SECURITY.md); please do not open a public issue for one.

## License

[MIT](./LICENSE) © 2026 Hoshino Tatsuya

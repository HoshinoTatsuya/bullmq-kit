# Changelog

All notable changes to this package are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the package uses
[semantic versioning](https://semver.org/) with the pre-1.0 convention that a
minor version may break the API (each such version has a **Migration** section).

## [0.12.0] — 2026-12-08

### Added
- **Parking** (opt-in, next to `acquireOrDelay`): a job at its group's limit waits in a FIFO line of the group and a release hands the slot to the oldest parked job. `acquireOrPark(job, token, { slots, group, holder, slot }, options?)` in `/bullmq`: the refused claim enters the line, `moveToDelayed` (safety delay, 10 min by default), `park` confirms the entry and re-checks capacity, `DelayedError`. A release promotes the head (`Job#promote`); the woken job takes its slot through the same `ZCARD < limit` check as `acquire`, so nothing is reserved and no phantom holder counts against the limit.
- `GroupConcurrencyOptions.line` (`wake`, `promoteRetryMs` 5 s, `claimWindowMs` 5 min, `onLineEvent`); `GroupConcurrency.claim` (FIFO-aware take; with a `LineEntry` a refused caller enters the line), `park` (confirms the entry of its sequence only), `unpark` (guarded by the sequence), `withAcquiredSlot` (work in a slot already taken: renewal, abort on loss, release in `finally`), `line(group)`, `lineSummary()`, `sweepLines()`; `hasLine`. `release` of a `GroupConcurrency` with `line` also wakes the entitled heads of the group's line.
- `LineSweeper`: a timer over `sweepLines` (5 s, 100 groups per pass, cycling through the line index with ZSCAN); heals slots freed by expiry or `clear`, a raised limit, and entries whose waker died between its script and its wake.
- `bullmqWaker(queues)` in `/bullmq`: promotes by queue and id through a `Job` handle (no payload load; a spec pins that the handle sends nothing and the promote is one script on BullMQ 5.72, 5.81, 6.0 and 6.7); a refused promote is classified by `getJobState` after error code `JobNotInState`, not by message: removed/completed/failed — the entry leaves and the next is woken; waiting/active — in transit.
- `lineToPrometheus(summary)` in `/inspect`: the line totals as gauges, without per-group labels. `WAKE_OUTCOME`, `LINE_DEFAULTS` and the types `LineOptions`, `LineEntry`, `LineEvent`, `LineSnapshot`, `LineSummary`, `LineSweepResult`, `ParkOptions`, `ParkResult`, `ClaimResult`, `ParkableJob`, `ParkRequest`, `ParkOnLimitOptions`, `WakeableQueue`.
- New keys only (`<prefix>~l:`, `~ld:`, `~lm:` per group, `<prefix>~lidx` per prefix), all in the prefix's hash-tag slot and all declared in `KEYS`; they expire with the latest entry deadline, and an empty line deletes them at once.

### Changed
- `GroupConcurrency.withSlot` shares its lease code with `withAcquiredSlot`; the behaviour is unchanged. A `GroupConcurrency` without `line` runs the same scripts as 0.11.

### Tests
- `line.redis.spec.ts` (the rules of the scripts on real Redis), `line.model.redis.spec.ts` (200 seeded random sequences of 50 steps against a reference model: holders, line order and every wake), `acquire-or-park.redis.spec.ts` (real BullMQ: never above the limit, exact FIFO, a removed head, a drained queue, jobs promoted by someone else, a paused queue, `maxTotalWaitMs`, a failing park script, a lost entry healed by the safety delay, the `Job` handle pin), `acquire-or-park.crash.redis.spec.ts` (a worker process killed with SIGKILL at seven points; all jobs complete, never above the limit, healing without the safety delay), a cross-shard cluster case (group keys and queue keys asserted on different masters), consumer types for the new API. Every rule was checked by mutation (backup, mutate, run the specs that hold it, count failed tests, restore, compare): 21 mutations, each turning at least one test red, among them admitting at `rank <= free` (30 tests), a newcomer counted at the head (3), a millisecond score instead of the sequence (1: 50 entries in one millisecond came out by name), a re-entry taking a new sequence (2), a release without hand-off (17), a park that does not re-check capacity (1), the line entered only by the park (35, the crash spec among them), no wake throttle (4), a stamp kept forever (5), an `unpark` ignoring the sequence (1), a park re-entering an admitted job (1), the safety delay ignored (2), an emptied line left in the index (1), no expiry on the line keys (1), no pruning of expired entries (2), no claim window on a wake (2), in-transit taken as gone (2) and gone as in-transit (3), an empty token accepted (1), `withAcquiredSlot` releasing only on success (1), and the limit not remembered by later claims (2).
- `pnpm test`: 388 tests in each of the five single-node runs (Redis 8, Redis 7.4 with BullMQ 5.81, BullMQ 6.0 with ioredis 5, BullMQ 5.72 with ioredis 5 on Redis 7.4, Valkey 8.1.12) and 7 in each cluster run (Redis 7.4, Valkey 8); `bench-throwaway-redis` lists the new flushing benchmark.
- Crash injection found a gap in the first version, which entered the line in the park script after `moveToDelayed`: a worker that died with jobs between the two left them delayed with no entry, healed only by the safety delay. The refused claim enters the line now (the same number of scripts), and `park` confirms only the entry of its sequence.

### Benchmarks and reproductions
- `bench/park-load.cjs` (`delay`, `park`, `wait`, `memory`); results of 2026-12-08 in `bench/results/2026-12-08/` (3 alternating rounds): 200 jobs of one tenant, limit 10: 0.58 s parked against 1.22 s with `acquireOrDelay` and 0.53 s waiting in the processor; 2,000 jobs of tenant A then 50 of tenant B: 5.36 s against 30.26 s, 1.99 fetches per job against 5.36, 737 ms of Redis CPU against 1,351 ms, 111 of 1,989 jobs out of order (at most 8 places) against 1,899 of 1,919 (up to 1,918); tenant B's first job started later with parking (350 ms against 260 ms). 234 bytes per parked entry.
- `repro/bullmq-tenant-limit.ts` has a PARK side (`acquireOrPark`, a `LineSweeper` per process) next to AFTER, with the same checks; both AFTER sides print fetches per job and jobs started out of creation order. A host run of 2026-12-08 (the container installs from npm, so it ran from the repository's own BullMQ 6.7.7 and ioredis 6.1.1 and the packed tarball): PARK at peak 3 in every round, 2.46 to 2.54 fetches per job against 5.42 to 5.83 for `acquireOrDelay`.

### Documentation
- README and README.ru: a Parking section (how a job parks, who wakes, options, what a dying worker leaves, limits), the new API rows, `lineToPrometheus`, the parking rows in Performance, and the "fetched, then delayed" and "no FIFO within a group" limits rewritten with parking as the alternative and its own limits (order of refusal within one group, no round-robin between groups, one mode per group, no `acquireMany`).

## [0.11.2] — 2026-12-08

No change to the package code (`src/` outside the specs is the same as in 0.11.1).

### Tests
- Valkey 8 runs: `test:valkey` (BullMQ 6 + ioredis 6, `valkey/valkey:8-alpine`) and `test:valkey-cluster` (a three-master Valkey cluster), both part of `pnpm test` and so of CI and `prepublishOnly`.
- `scripts/with-redis.sh` and `scripts/with-redis-cluster.sh` print the server they got before the command, from `INFO server` (`scripts/print-redis-server.cjs`): Valkey keeps `redis_version` at 7.2.4, so the line reads `server_name` and `valkey_version`. With `REDIS_TEST_EXPECT_SERVER` the run refuses a server of another kind; the Valkey runs set it, so a `REDIS_TEST_URL` already set in the shell cannot turn them into a Redis run.
- `scripts/with-redis-cluster.sh` runs an image named in `REDIS_TEST_IMAGE` in docker even where `redis-server` is installed; until now a local `redis-server` took precedence and the image was ignored.
- `.gitignore` covers every `.jest-report*.json`.

### Benchmarks and reproductions
- `repro/compose.yml`: `REPRO_REDIS_IMAGE` replaces the pinned Redis image (default unchanged). The `versions:` line names the server as it reports itself (`valkey 8.1.12 (reports redis_version 7.2.4)`; Redis prints as before), and `repro/run.sh` prints the image it asked for. CI runs the reproductions against `valkey/valkey:8-alpine` as a second step.

### Documentation
- Compatibility: Valkey 8.1.12 is tested (2026-12-08): the full suite with BullMQ 6.7.7 + ioredis 6.1.1, BullMQ 5.81.5 + ioredis 6.1.1 and BullMQ 5.72.0 + ioredis 5.11.1 (343 tests each), a three-master Valkey cluster (6 tests) and the reproductions (AFTER at peak 3 in every round). Dragonfly and BullMQ Pro remain not tested.

## [0.11.1] — 2026-12-08

No change to the package code (`src/` outside the specs is the same as in 0.11.0).

### Benchmarks and reproductions
- `repro/bullmq-tenant-limit.ts`: `REPRO_VICTIM` names the job whose start triggers the kill (default `job-2`, which starts in the first fetch burst). The moment decides whether `finally` + `stalled` exceeds the limit: it does when the dead worker holds jobs it fetched and has not admitted. The header prints the BullMQ slots before and after the kill (12 and 8), not only after.
- The BEFORE counter's every `INCR` and `DECR` runs in a Lua script together with its record (`repro/tenant-limit/counter/*.lua`), so the counts add up to the counter's final value, and the run fails if they do not. A stalled job is reported as having "no slot to give back" only if its process left no `INCR` without a `DECR`: until now a job killed between an over-limit `INCR` and its undo was labeled "never took a slot", and a call killed before its separate count went uncounted. Held by `src/repro-counter-scripts.redis.spec.ts`.
- `repro/run.sh` gives every run its own Compose project name, so two runs on one machine no longer share containers.
- New numbers in `repro/README.md`: the default run, the four other kill moments, the control run and `finally` alone (2026-12-08).

### Documentation
- README "Why not X?" and "Reproduce it yourself": the counter's peaks with the kill moment named.
- README "Performance": the retry-at-the-limit row of 0.5.1 is remeasured on the same machine and BullMQ 6.7.7 as the current build (120.8 s against 1.54 s, 5 runs each, interleaved), replacing a single run on another machine with BullMQ 5.81; memory per group names the key and holder lengths it was measured with.
- Compatibility: Valkey, Dragonfly and BullMQ Pro are named as not tested.

## [0.11.0] — 2026-12-07

### Changed
- Every script of `GroupConcurrency`, `GroupRateLimit`, `FairShare` and `QueueInspector` now goes by SHA (`EVALSHA`), with one retry via `EVAL` on `NOSCRIPT` (a Redis restart, `SCRIPT FLUSH`, a failover to a replica with an empty script cache); orphan cleanup already did this, and now all of them share one runner (`LuaScript`). The acquire script is about 2 KB of text, which `EVAL` sent on every call. Measured with `bench/capacity.cjs` (a new group per pair, 128 callers in one process, median of 5 runs): 59 837 pairs/s with 0.11.0 against 37 053 with 0.10.2; with 1 and 8 callers the difference is within the spread between runs. `GroupConcurrencyRedis` gets an optional `evalsha`; a client with only `eval` keeps working and sends `EVAL` as before.

### Benchmarks and reproductions
- `bench/capacity.cjs`: baselines over the same connections (`PING`, an `INCR` + `DECR` pair), 5 runs per row with the median and the range, the 10 k-group layout renamed to what it is ("a new group per pair"), and the holders measurement with a finite limit (the `ZCARD` check) plus a refusal at a full group (the retry hint); an optional build directory to compare two versions.
- Every benchmark that runs `FLUSHALL` refuses a Redis that holds any key and has no default address (`bench/throwaway-redis.cjs`): `scripts/with-redis.sh` keeps a `REDIS_TEST_URL` already set in the shell, which could point a benchmark at a Redis with real data. Held by `src/bench-throwaway-redis.redis.spec.ts`.
- `bench/acquire-or-delay-load.cjs` has a `wait` mode (`withSlot(..., { timeoutMs })` inside a BullMQ processor), and both load benchmarks count the package's scripts on the client side, because `EVALSHA` no longer tells them apart from BullMQ's in `INFO commandstats`.
- `repro/bullmq-tenant-limit.ts`: two BEFORE variants, `finally` + the `stalled` handler (what a careful hand-written limiter does) and the four places together; `REPRO_RELEASES` picks others, `REPRO_FAILING=0` turns off the failing attempts (the control run), 5 rounds by default; the output says how many stalled jobs never took a slot. A BEFORE round in which no job finishes for 20 s is reported as stuck instead of failing the run: a counter that releases only in `finally` never gets the `DECR`s of a killed process and can run out of slots. `repro/compose.yml` pins Redis 8.12.0 and Node.js 24.11.0 by digest and mounts the repository with `:z` for SELinux hosts.

### Documentation
- README and repro/README: where the extra releases come from, corrected. BullMQ reports every job that was active on a dead worker as stalled, including jobs that were fetched at the limit and never took a slot, so a `DECR` in the `stalled` handler alone already exceeds the limit (the 0.10.2 text said that `finally` + `stalled` kept the limit; a 5-round control run did not).
- "Why not X?": a counter that records the holder; bottleneck takes time from the Redis server, its priorities are local, a repeated callback is ignored; redis-semaphore releases by `ZREM` (idempotent), sends scripts by `EVALSHA`, has Redlock variants and `acquiredExternally`, takes deadlines from the client clock.
- Guarantees and limits: the Redis clock is wall time (a clock step or a failover moves every deadline); the limit is advisory on one primary (`WAIT` narrows the failover window, nothing fences work); a false stall can exceed the limit by up to the limit (BullMQ renews all locks of a Worker on one timer); the abort of `withSlot` is cooperative; the cost of every delay of `acquireOrDelay` and the loss of arrival order within a group; the retry-hint measurement says which rows ran through a BullMQ Worker.
- Compatibility: tested with ioredis 5.11.1 and 6.1.1 (development dependency raised from 6.0.0).

## [0.10.2] — 2026-12-07

### Documentation
- README "Performance" and "Guarantees and limits": the `bench/capacity.cjs` numbers of 2026-12-07 (Apple M4, Redis 8.12.0 in docker, Node.js 24.22.1, ioredis 6.0.0; 116 bytes per group) replace the old Redis 7.4 numbers; the one-group rows at 32 and 128 callers are marked as mostly limit refusals, and the variance of a same-day rerun (10-68% higher) is stated.
- Where the extra releases come from, in README and repro/README.md: the failed-attempt path (`finally`, the Worker's `failed` handler, the guard before a retry); `finally` plus the `stalled` handler alone kept the limit at 3; the `stalled` handler double-releases only on a false stall, which the repro does not measure.
- "Why not X?": a redis-semaphore row, from its README as of 2026-12-07.
- No code changes.

## [0.10.1] — 2026-12-07

### Documentation
- repro/ folder with a real BullMQ 6 scenario (plain INCR/DECR limit of 3 peaks at 7-9 running jobs, GroupConcurrency stays at 3) and a 'Reproduce it yourself' link in both READMEs; a flaky orphan-cleanup spec (server-wide SCRIPT FLUSH racing a parallel spec) fixed.

## [0.10.0] - 2026-11-29

### Changed (breaking)
- All messages are now in English: error texts, log lines, Prometheus `HELP` texts, `reason` strings in reports (`unsupportedQueues[].reason`, `SlotLostError.reason`), code comments and test names. This is breaking for anyone who matches message text; match error classes and programmatic fields (`outcome`, report fields, codes) instead.

### Documentation
- README first screen: the problem in one sentence, install, a short BullMQ Worker example (`examples/first-screen.ts`), a "Why not X?" table comparing a hand-written `INCR`/`DECR` counter, BullMQ global concurrency and rate limiter, BullMQ Pro groups and bottleneck (each cell sourced from their documentation, a reproduction or a test in this repo), and a short list of what the package does. The reference material follows below with a contents list; the Russian-only details (benchmark tables, BullMQ 6 vs 5 notes, cleanup behavior table, migration notes) are now in the English README too, and `README.ru.md` mirrors `README.md`.
- `examples/counter-vs-holders.ts`: a type-checked reproduction of the counter defect against a real Redis — the release of one job delivered three times; with a limit of 3 it prints `{ counter: 5, groupConcurrency: 3 }`.

### Migration
- Replace assertions or filters on Russian message texts with the error class, the `outcome`/report fields, or the new English texts.

## [0.9.1] - 2026-11-21

First public release as `@hoshinotatsuya/bullmq-kit`, MIT; documentation in English and Russian; no functional changes.

### Changed
- Development tooling: `@hoshinotatsuya/arch-gates` ^0.12.2, `@hoshinotatsuya/jest-groups` ^0.7.2.
- README examples live in `examples/` and are type-checked by `pnpm run typecheck`; a test keeps the README snippets identical to them.
- CI moved to GitHub Actions; releases are published from version tags with npm provenance.

## [0.9.0] - 2026-11-21

### Changed (breaking)
- `withSlot` now **rejects** with `SlotLostDuringWorkError` (a subclass of `SlotLostError`, exported from the root) when the slot was lost during the work, even if the work returned a value. Previously such work resolved `{ outcome: 'acquired', value }` — a silent success while other holders may already have entered the group. The work's value is in `.value`, the loss in `.cause`.
- `SlotLostError` has a public `reason` field and an optional fourth constructor argument `ErrorOptions` (compatible for code that constructs it).
- `maxListScan` defaults to 1 000 000 (`CLEANUP_DEFAULTS.MAX_LIST_SCAN`), previously `Infinity`. Within the default snapshot cap the behavior is unchanged; a lifted snapshot cap no longer opens an unbounded `LPOS` script (measured on a 3 M `wait` list: neighbour PING p99 31 ms without the cap, 9.5 ms with it).

### Fixed
- Orphan cleanup no longer crashes on an unusual Redis rejection (an object without a prototype or with a throwing `toString`) while building the reason text.

### Migration
- Where the result is needed even after a loss (idempotent work): `catch (e) { if (e instanceof SlotLostDuringWorkError) use(e.value) }`. Otherwise treat the rejection as a normal reason to retry the job.
- To keep the old unbounded scan: `maxListScan: Infinity`.

## [0.8.0] - 2026-11-17

### Changed (breaking)
- `QueueHealth.unexpectedTypes` (new required field) and metric `bullmq_queue_unexpected_type_keys`: a status key of the wrong type used to fail the whole snapshot with `WRONGTYPE`.
- `stuckActive` scans the tail of `active` (the oldest jobs); `sample` is ordered oldest to newest.
- `oldestWaitAgeMs` covers both `wait` and `paused`.
- `acquireWaiting` / `withSlot(…, wait)` with an already aborted `signal` returns `limit` without taking a slot.
- `WorkerShutdown.close` rejects `deadlineMs` / `abortGraceMs` / `handBackDelayMs` outside `[0, 2³¹ − 1]` and `NaN`; the rejection is not cached.
- `acquireWaiting` rejects `pollMs` above `2³¹ − 1`.

### Fixed
- Orphan cleanup: candidates collected but not checked before `maxRunMs` are checked first on the next run; with several `scanClients` a node finished in the current cycle is not walked again until all nodes are done; a status index of the wrong type refuses only its queue.
- `release` wakes the first *live* waiter; a failed subscription is not cached forever; `FairShare` answers a repeated capture (`held`) with the group's share instead of `0`.

### Migration
- Code that builds `QueueHealth` by hand must add `unexpectedTypes`.

## [0.7.0] - 2026-11-17

### Added
- Support for **ioredis 6** and **BullMQ 6** (peers `^5 || ^6`). Orphan cleanup handles BullMQ 6.0.0–6.7.x (relay keys, pause without the `paused` list).
- Consumer matrix (`pnpm run test:consumers`) on the packed tarball.

### Changed (breaking)
- `CleanupRedis.zrange(key, start, stop)` takes `stop` as a string (ioredis 6 typing).
- `BULLMQ_SUPPORTED_VERSIONS` is `RANGES` — one `{ MIN, MAX_MINOR }` per tested major — instead of `MIN` / `MAX_MINOR` / `MAJOR`.
- A key `<queue>::…` (empty segment after the prefix) is never an orphan candidate.
- `QueueHealth.paused` (new required field) and metric `bullmq_queue_paused`.

### Migration
- Custom clients or test doubles: accept `stop: string` in `zrange`.
- Read the range of your major: `RANGES.find((r) => r.MIN[0] === major)`.
- Code that builds `QueueHealth` by hand must add `paused`.

## [0.6.0] - 2026-11-15

### Added
- `acquireWaiting` and `withSlot(…, { timeoutMs })`: wait for a release instead of polling.
- `GroupRateLimit` (token bucket per group, exact hint) and `FairShare` (fair share of one pool by weight).
- `/inspect`: `QueueInspector`, `toPrometheus`.
- `/bullmq`: `WorkerShutdown`; `attachDeadLetter`, `retryDeadLetter`.
- Orphan cleanup report mode (`dryRun` + `keptKeys`); the test suite also runs on a real Redis Cluster.

### Changed (breaking)
- Orphan cleanup no longer deletes hashes without `timestamp` by default (`deleteUntimestamped: true` restores it), requires `name` and `opts` next to `timestamp`, refuses a queue that contains another BullMQ queue under its prefix, caps `maxSnapshotListSize` at 1 000 000, accepts BullMQ 5 only up to minor 5.81, and rejects clients with ioredis `keyPrefix`. New `kept` fields `locked`, `notJob`, `nested` and report field `keptKeys`.
- `acquireOrDelay` backs off exponentially from `minDelayMs` instead of waiting for `retryAfterMs` (200 jobs, limit 10, `ttlMs` 30 s: 2.5 s instead of 91 s); an empty `token` is rejected; new option `jitterFraction`; `delayResolver(options)(retryAfterMs, delaysSoFar)`.
- `withSlot` with outcome `held` does not release the slot.
- `ttlMs` above `2³¹ − 1` is rejected; `GroupConcurrencyRedis` needs only `eval`; hash tags follow Redis's rule (`app{}{t}` is rejected in cluster mode).

### Fixed
- Orphan cleanup could delete live jobs of a queue whose prefix is nested in the cleaned one (data loss).
- `withSlot` did not notice a lost slot when the network froze (two holders at limit 1): the deadline now runs from the send time of the last confirmed renewal, renewals are single-flight, release is bounded by the slot lifetime.

### Migration
- Test fixtures that create job hashes by hand must write `name` and `opts`.
- Separate nested queue prefixes; set `maxSnapshotListSize: Infinity` for the old unbounded snapshot.
- Release `held` slots yourself only if you know the earlier capture is dead.

## [0.5.1] - 2026-11-15

### Changed
- Documentation only: why the orphan check walks a status list fully.

## [0.5.0] - 2026-11-15

### Added
- Orphan cleanup moved into this package as the `/orphan-cleanup` subpath (it used to be a separate package), with a BullMQ version gate: a queue whose `meta.version` is outside the tested range, or missing, is not cleaned and is listed in `report.unsupportedQueues`.
- The `exports` map is checked by a test; all exported constants are deep-frozen (`BULLMQ_KEYS.INTERNAL` is a frozen array, not a `Set`).

## [0.4.0] - 2026-11-15

### Added
- `withSlot(group, holder, slot, work)`: acquire, renew every `ttlMs / 3`, release in `finally`; `ttlMs` becomes the slot's return time after a crash, not the work duration. A lost slot aborts the work's signal with `SlotLostError`.
- `acquireOrDelay(…, { maxTotalWaitMs })`: a job waiting longer than the cap since creation fails with `UnrecoverableError`.
- Redis Cluster: a prefix without a hash tag is rejected in the constructor.

### Changed
- Documentation: a holder id must be unique system-wide (`` `${queue.name}:${job.id}` ``).

## Earlier versions

0.1.0–0.3.1 (2026-11-10 … 2026-11-14): `GroupConcurrency`, `reserve`, `ACQUIRE_OUTCOME`, explicit entry points.

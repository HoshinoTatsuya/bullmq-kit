# Reproduce it yourself

Scripts that show, against a real Redis, why a per-tenant limit built on an `INCR`/`DECR` counter drifts, and that `GroupConcurrency` from this package does not. Each script prints a BEFORE line (the plain approach) and an AFTER line (this package) with the numbers, and exits non-zero if the AFTER side misbehaves, so a regression of the library turns CI red. The `repro` job in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs them on every push to main and every pull request.

This folder is not part of the npm package.

## Run

From the repository root, with docker (compose v2), git to clone the repository, and nothing else:

```sh
sh repro/run.sh                         # every script
sh repro/run.sh bullmq-tenant-limit     # one script
REPRO_ROUNDS=10 sh repro/run.sh bullmq-tenant-limit
REPRO_FAILING=0 sh repro/run.sh bullmq-tenant-limit          # the control run: no attempt fails
REPRO_RELEASES='finally;finally,stalled' sh repro/run.sh bullmq-tenant-limit   # BEFORE variants to compare
REPRO_VICTIM=job-10 sh repro/run.sh bullmq-tenant-limit      # kill the worker later in the run
REPRO_REDIS_IMAGE=valkey/valkey:8-alpine sh repro/run.sh      # another server image instead of the pinned Redis
```

`REPRO_RELEASES` lists BEFORE variants separated by `;`, each a comma-separated set of the places where the counter releases: `finally`, `failed`, `stalled`, `retry`. The default is `finally,stalled;finally,failed,stalled,retry`. `REPRO_VICTIM` names the job whose start triggers the kill, `job-0` to `job-23` (default `job-2`, see below why the moment matters). `REPRO_REDIS_IMAGE` replaces the pinned Redis image (the image needs `redis-server` and `redis-cli`; the Valkey images have them as links); the `versions:` line names the server as it reports itself in `INFO server`, e.g. `valkey 8.1.12 (reports redis_version 7.2.4)`, because Valkey keeps `redis_version` at 7.2.4 for clients. With `valkey/valkey:8-alpine` (Valkey 8.1.12) on 2026-12-08 both scripts passed, AFTER at peak 3 in every round.

`run.sh` is `docker compose -p bullmq-kit-repro-<pid> -f repro/compose.yml up --attach repro --abort-on-container-exit --exit-code-from repro` followed by `docker compose down`; its exit code is the scripts' exit code. The project name carries the shell's pid, so two runs on one machine do not share containers. It starts Redis 8.12.0 and Node.js 24.11.0 (`redis:8.12.0-alpine` and `node:24.11.0-alpine`, both pinned by digest in [`compose.yml`](./compose.yml), so a rerun gets the same images as the output below). The repository is mounted read-only, with `:z` so that SELinux hosts (Fedora, RHEL) relabel it; elsewhere the flag does nothing. Inside the container [`container/run-all.sh`](./container/run-all.sh):

1. installs this folder's [`package.json`](./package.json) with `npm ci` (exact versions, its own lockfile: BullMQ 6.7.7, ioredis 6.0.0, TypeScript 5.9.3);
2. builds the library from `../src` with the same `tsconfig.build.json` as `pnpm build`, packs it with `npm pack` and unpacks the tarball into `node_modules`, so the scripts import `@hoshinotatsuya/bullmq-kit` the way a consumer does, from what this checkout would publish;
3. type-checks the scripts against that package (`tsc -p repro/tsconfig.json`);
4. runs each script with Node 24 (type stripping, no build step for the scripts).

A full run of both scripts took 69 s on the machine below (2026-12-08, the repro of 0.11.1); `bullmq-tenant-limit` alone 60 to 95 s, depending on the kill moment. Since 0.12.0 every round also runs the parking side (`acquireOrPark`), one more run per round, so a full run takes longer; it was not timed again.

## The scripts

### `counter-vs-holders.ts`: the smallest form

The release of ONE failed attempt arrives three times: from the attempt's `finally`, from the Worker's `failed` handler and from a guard that frees the slot before the retry. Three jobs take slots, one of them is released three times, three more jobs try to start. No BullMQ: the same calls in the same order, so the result is arithmetic and the same on every run; the scenario below is the measurement.

- BEFORE: a counter (`INCR` to take, `DECR` to give back) admits 5 with a limit of 3. Two extra `DECR`s handed out two slots nobody freed.
- AFTER: `GroupConcurrency` admits 3. A group is a set of holders; releasing a holder that is no longer there frees nothing.

Fails if `GroupConcurrency` does not end with exactly 3 running.

### `bullmq-tenant-limit.ts`: the full BullMQ scenario

Real BullMQ 6 workers in three separate processes (BullMQ concurrency 4 each, so 12 BullMQ slots, 8 after the kill), 24 jobs of one tenant, a limit of 3 per tenant. Every 4th job fails its first attempt and is retried (`attempts: 3`). The process running `job-2` (or `REPRO_VICTIM`) is killed with `SIGKILL` the moment that job starts its work, so its jobs stall and BullMQ's stalled-job recovery (lock 2 s, check every 1 s) hands them to the other workers. Five rounds; every round runs each side once.

**The moment of the kill matters, and the default is chosen on purpose.** `job-2` starts in the first fetch burst: the three processes fetch 12 jobs at once, 3 are admitted, and the process running `job-2` is still taking its other fetched jobs through `INCR`, `DECR` and `moveToDelayed` when it dies. That is the condition under which `finally` + `stalled` exceeds the limit (below). Killed later (`REPRO_VICTIM=job-10` and others), the process usually holds few or none of those jobs, and the same counter often keeps the limit: see [the kill-moment runs](#the-moment-of-the-kill).

- BEFORE ([`tenant-limit/worker.ts`](./tenant-limit/worker.ts), `plainProcessor`): `INCR` on start (over the limit: `DECR` and `moveToDelayed`), and a `DECR` in the places the variant names. Each `INCR` and `DECR` runs in a small Lua script ([`tenant-limit/counter/`](./tenant-limit/counter)) together with its record for the report, so a kill cannot fall between a call and its record; the limiter's only effect on the counter is that one `INCR` or `DECR`. Two variants by default:
  - `finally` + `stalled`: success and ordinary failure, plus the crash (the killed worker never reaches `finally`). This is what a careful hand-written limiter does.
  - `finally` + `failed` + `stalled` + `retry`: adds the Worker's `failed` event (it fires after every failed attempt, including the ones that will be retried) and a guard at the start of a retry ("a previous attempt may have died holding the slot"; the check is `attemptsMade > 0`, so it also fires when a retried job was postponed at the limit and comes back, which is why `retry` is sometimes more than the 6 failed attempts).
- AFTER (`slotProcessor`): `acquireOrDelay` + `GroupConcurrency.acquireDetailed` with the job as the holder, and a `release` in `finally`, as in the main README. Nothing else releases: the killed process's slots expire after `ttlMs` (3 s), and a recovered job is the same holder, so it takes no second slot.
- PARK (`parkProcessor`, since 0.12.0): `acquireOrPark` instead of `acquireOrDelay`, so a job at the limit waits in the tenant's FIFO line and a release hands the slot to the oldest one; a `release` in `finally` and a `LineSweeper` (every 500 ms) in each process. For both AFTER sides the round line also prints the fetches per job (BullMQ `attemptsStarted`, averaged) and how many jobs started their first admitted attempt after a job created later than them. The same checks apply to PARK as to AFTER.

What is measured does not come from any limiter: each admitted attempt adds itself to a Redis set when it starts working and removes itself when it stops; attempts of the killed process are excluded from the moment just before it is killed (its pid is marked dead, then the signal is sent). The peak is the largest size of that set, computed atomically in Redis. For BEFORE the scripts also record which attempts have an `INCR` without a `DECR` yet: admitted and not yet past `finally`, or over the limit and not yet undone. When a job stalls, that says whether it had a slot to give back; the output counts the stalled jobs that had none, whose `DECR` frees a slot nobody held.

A BEFORE round in which no job finishes for 20 s is reported as stuck, not as an error. The script fails if, in any round, the AFTER side ran more than 3 at once, never reached 3 (the scenario did not load the limit), did not complete all 24 jobs, had no stalled job, or had no failed attempt (with `REPRO_FAILING=0`: had any), and if the BEFORE counts do not add up to the counter's final value. BEFORE exceeding the limit is reported, not required.

**Where the extra releases come from.** BullMQ's stalled-job check marks every job in `active` and later reports each one whose lock is gone ([`moveStalledJobsToWait-9.lua`](https://github.com/taskforcesh/bullmq/blob/v6.7.7/src/commands/moveStalledJobsToWait-9.lua#L59-L118), [`worker.ts`](https://github.com/taskforcesh/bullmq/blob/v6.7.7/src/classes/worker.ts#L1629-L1647)). A process killed in the first fetch burst had fetched more jobs than it had admitted: the others were at the limit, on their way to `delayed`, and had no `INCR` left without a `DECR`. They stall too, and the `stalled` handler releases a slot for each of them. In the default run below 2 or 3 of the 3 or 4 stalled jobs per round had no slot to give back, and the peak of `finally` + `stalled` was exactly 3 plus that number in every round (6, 6, 6, 5, 5). The remaining stalled job did need its `DECR`, so the same event is a needed release for one job and a spurious one for the next. A job that BullMQ marks stalled while it still runs (a processor that keeps the CPU busy and misses its lock renewal, per the [BullMQ docs](https://docs.bullmq.io/guide/workers/stalled-jobs)) would be released twice more; this scenario does not include that case. The `failed` and `retry` releases add the path of a failed attempt, where one release arrives from three places: 6 to 8 in the default run and up to 12 when the worker dies later, out of 12 BullMQ slots before the kill and 8 after. With a set of holders the extra releases are harmless, so there is no need to decide which single place is "the" release.

Every `INCR` and `DECR` of the counter is counted in the same Lua script that makes it ([`tenant-limit/counter/`](./tenant-limit/counter)), so the counts in the output add up to the counter's final value, and the run fails if they do not. Until 0.11.1 the counts and the holder records were separate commands after the call: a process killed between the two left the call uncounted, and a job killed between an over-limit `INCR` and its undo was labeled "never took a slot" although its `stalled` release was needed. [`src/repro-counter-scripts.redis.spec.ts`](../src/repro-counter-scripts.redis.spec.ts) holds the classification and the accounting against a real Redis.

## Expected output

A real run (2026-12-08, Apple M4, 10 cores, macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3) with 10 CPUs and 8 GB; the version printed is the package code, 0.11.0, unchanged in 0.11.1):

```text
versions: node v24.11.0, bullmq 6.7.7, ioredis 6.0.0, redis 8.12.0, @hoshinotatsuya/bullmq-kit 0.11.0 (built from this checkout)

=== counter-vs-holders
limit 3; the release of one job delivered 3 times
BEFORE  INCR/DECR counter:  5 jobs running
AFTER   GroupConcurrency:   3 jobs running
OK

=== bullmq-tenant-limit
BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-2 is killed when that job starts its work
round 1  BEFORE  INCR/DECR, DECR in finally+stalled: peak 6 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 215 over the limit, DECR 215 undo, finally 30, stalled 4; counter at the end -3
round 1  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 7 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 84 over the limit, DECR 84 undo, finally 30, failed 6, stalled 4, retry 7; counter at the end -16
round 1  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
round 2  BEFORE  INCR/DECR, DECR in finally+stalled: peak 6 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 211 over the limit, DECR 211 undo, finally 30, stalled 4; counter at the end -3
round 2  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 6 running (limit 3); failed attempts 6, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 90 over the limit, DECR 90 undo, finally 30, failed 6, stalled 3, retry 6; counter at the end -14
round 2  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
round 3  BEFORE  INCR/DECR, DECR in finally+stalled: peak 6 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 210 over the limit, DECR 210 undo, finally 30, stalled 4; counter at the end -3
round 3  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 7 running (limit 3); failed attempts 6, stalled 4 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 95 over the limit, DECR 94 undo, finally 30, failed 6, stalled 4, retry 6; counter at the end -14
round 3  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
round 4  BEFORE  INCR/DECR, DECR in finally+stalled: peak 5 running (limit 3); failed attempts 6, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 223 over the limit, DECR 223 undo, finally 30, stalled 3; counter at the end -2
round 4  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 8 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 82 over the limit, DECR 82 undo, finally 30, failed 6, stalled 4, retry 7; counter at the end -16
round 4  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
round 5  BEFORE  INCR/DECR, DECR in finally+stalled: peak 5 running (limit 3); failed attempts 6, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 214 over the limit, DECR 214 undo, finally 30, stalled 3; counter at the end -2
round 5  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 8 running (limit 3); failed attempts 6, stalled 4 (0 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 114 over the limit, DECR 111 undo, finally 30, failed 6, stalled 4, retry 9; counter at the end -15
round 5  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 6, 6, 6, 5, 5 (limit 3); exceeded the limit in 5 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 7, 6, 7, 8, 8 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)
OK: AFTER never ran more than 3

repro OK: counter-vs-holders bullmq-tenant-limit
```

The counter went negative because more releases arrived than slots were ever taken. BEFORE peaks vary between runs and depend on when the worker dies (next section). The AFTER peak was 3 in every round of every run.

### The parking side

The run below is of the PARK side after the parking fixes of 0.12.0 (2026-12-08, the machine above; the PARK worker releases only after `acquired`, as `withAcquiredSlot` does). It ran on the host, not in the container: the container installs the repro's dependencies with `npm ci`, so the scripts ran from a scratch directory whose `node_modules` linked the repository's own BullMQ 6.7.7 and ioredis 6.1.1 and the `npm pack` tarball of this checkout, on Node.js 24.22.1 against `redis:8-alpine` (Redis 8.12.0) from `scripts/with-redis.sh`. The two AFTER sides of each round:

```text
round 1  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 5.75 starts per job, 18 of 24 started after a job created later
round 1  PARK    GroupConcurrency + acquireOrPark: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 2.46 starts per job, 9 of 24 started after a job created later
round 2  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 5.96 starts per job, 16 of 24 started after a job created later
round 2  PARK    GroupConcurrency + acquireOrPark: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 2.46 starts per job, 9 of 24 started after a job created later
round 3  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 5.92 starts per job, 19 of 24 started after a job created later
round 3  PARK    GroupConcurrency + acquireOrPark: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 2.54 starts per job, 9 of 24 started after a job created later
round 4  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 5.58 starts per job, 21 of 24 started after a job created later
round 4  PARK    GroupConcurrency + acquireOrPark: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 2.46 starts per job, 9 of 24 started after a job created later
round 5  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 5.96 starts per job, 19 of 24 started after a job created later
round 5  PARK    GroupConcurrency + acquireOrPark: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; 2.50 starts per job, 7 of 24 started after a job created later
BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-2 is killed when that job starts its work
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 3, 6, 6, 6, 3 (limit 3); exceeded the limit in 3 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 8, 8, 8, 8, 8 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)
PARK    GroupConcurrency + acquireOrPark: peak per round 3, 3, 3, 3, 3 (limit 3)
OK: AFTER and PARK never ran more than 3
```

A rerun on the final 0.12.0 build (the hard `wakeConcurrency` ceiling and the heads index of the independent check), the same host setup later that day: PARK at peak 3 in all 5 rounds, 2.42 to 2.54 starts per job and 7 to 11 of 24 started after a job created later; AFTER 5.33 to 5.96 starts per job and 18 to 19; the BEFORE counter peaked at 6 in every round with `finally` + `stalled` and at 7 or 8 with the four places.

Both kept the limit in every round. With parking a job was fetched 2.46 to 2.54 times on average against 5.58 to 5.96 with `acquireOrDelay`, and 7 to 9 of 24 jobs started after a job created later, against 16 to 21 (the first version of parking: 8 to 13). The order is not exact here because jobs reach the line in the order three processes fetch them, every 4th job fails once and re-enters at the tail, and the killed process's jobs come back through BullMQ's stalled check; the exact FIFO case is in `src/bullmq/acquire-or-park.redis.spec.ts`.

### The moment of the kill

The same scenario with the worker killed when a later job starts (`REPRO_VICTIM=job-6`, `job-10`, `job-14`, `job-18`; same machine, same images, same evening). The summary lines of each run:

```text
BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-6 is killed when that job starts its work
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 3, 5, 4, 4, 4 (limit 3); exceeded the limit in 4 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 8, 8, 8, 8, 8 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)

BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-10 is killed when that job starts its work
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 3, 3, 3, 4, 3 (limit 3); exceeded the limit in 1 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 8, 8, 11, 12, 7 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)

BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-14 is killed when that job starts its work
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 3, 3, 3, 4, 3 (limit 3); exceeded the limit in 1 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 5, 8, 8, 9, 9 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)

BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-18 is killed when that job starts its work
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 3, 3, 3, 3, 3 (limit 3); did not exceed the limit in any of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 11, 11, 11, 8, 11 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)
```

| killed when this job starts | `finally` + `stalled`: peak per round | stalled jobs with no slot to give back (5 rounds) | all four places: peak per round |
|---|---|---|---|
| `job-2` (default) | 6, 6, 6, 5, 5 | 13 of 18 | 7, 6, 7, 8, 8 |
| `job-6` | 3, 5, 4, 4, 4 | 5 of 15 | 8, 8, 8, 8, 8 |
| `job-10` | 3, 3, 3, 4, 3 | 1 of 9 | 8, 8, 11, 12, 7 |
| `job-14` | 3, 3, 3, 4, 3 | 1 of 8 | 5, 8, 8, 9, 9 |
| `job-18` | 3, 3, 3, 3, 3 | 0 of 7 | 11, 11, 11, 8, 11 |

In every round of these runs the peak of `finally` + `stalled` was at most 3 plus the stalled jobs that had no slot to give back, and it kept the limit when there were none. It exceeds the limit whenever a worker dies while it holds jobs it fetched and has not admitted; how often that happens depends on how much a tenant at its limit cycles jobs through fetch-and-delay (210 to 223 over-limit `INCR`s per round for 24 jobs in the default run). The four places exceeded the limit in every round at every moment: their extra releases come from failed attempts, not from the kill.

### The control run

`REPRO_FAILING=0 sh repro/run.sh bullmq-tenant-limit`, right after the default run (same machine, same images):

```text
BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; no attempt fails (REPRO_FAILING=0); the process running job-2 is killed when that job starts its work
round 1  BEFORE  INCR/DECR, DECR in finally+stalled: peak 5 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 164 over the limit, DECR 164 undo, finally 24, stalled 3; counter at the end -2
round 1  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 5 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 180 over the limit, DECR 180 undo, finally 24, failed 0, stalled 3, retry 0; counter at the end -2
round 1  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 0, stalled 4; 24/24 completed
round 2  BEFORE  INCR/DECR, DECR in finally+stalled: peak 4 running (limit 3); failed attempts 0, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 148 over the limit, DECR 148 undo, finally 24, stalled 4; counter at the end -3
round 2  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 6 running (limit 3); failed attempts 0, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 149 over the limit, DECR 149 undo, finally 24, failed 0, stalled 4, retry 0; counter at the end -3
round 2  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 0, stalled 4; 24/24 completed
round 3  BEFORE  INCR/DECR, DECR in finally+stalled: peak 4 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 162 over the limit, DECR 162 undo, finally 24, stalled 3; counter at the end -2
round 3  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 6 running (limit 3); failed attempts 0, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 147 over the limit, DECR 147 undo, finally 24, failed 0, stalled 4, retry 0; counter at the end -3
round 3  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 0, stalled 3; 24/24 completed
round 4  BEFORE  INCR/DECR, DECR in finally+stalled: peak 5 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 166 over the limit, DECR 166 undo, finally 24, stalled 3; counter at the end -2
round 4  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 4 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 165 over the limit, DECR 165 undo, finally 24, failed 0, stalled 3, retry 0; counter at the end -2
round 4  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 0, stalled 4; 24/24 completed
round 5  BEFORE  INCR/DECR, DECR in finally+stalled: peak 5 running (limit 3); failed attempts 0, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 163 over the limit, DECR 163 undo, finally 24, stalled 3; counter at the end -2
round 5  BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak 4 running (limit 3); failed attempts 0, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 25 admitted + 164 over the limit, DECR 164 undo, finally 24, failed 0, stalled 4, retry 0; counter at the end -3
round 5  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 0, stalled 4; 24/24 completed
BEFORE  INCR/DECR, DECR in finally+stalled: peak per round 5, 4, 4, 5, 5 (limit 3); exceeded the limit in 5 of 5 rounds
BEFORE  INCR/DECR, DECR in finally+failed+stalled+retry: peak per round 5, 6, 6, 4, 4 (limit 3); exceeded the limit in 5 of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)
OK: AFTER never ran more than 3
```

Without failing attempts the `failed` and `retry` places never fire, so both BEFORE variants are `finally` + `stalled`, and both exceeded the limit through the stalled jobs that had no slot to give back. Here the peak was below 3 plus those releases in some rounds: a freed slot shows in the peak only if a job is there to take it.

### Releasing only in `finally`

`REPRO_RELEASES=finally sh repro/run.sh bullmq-tenant-limit` (same machine, same images, same evening):

```text
BullMQ workers: 3 processes x concurrency 4 (12 BullMQ slots before the kill, 8 after), 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-2 is killed when that job starts its work
round 1  BEFORE  INCR/DECR, DECR in finally: peak 3 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 239 over the limit, DECR 239 undo, finally 30; counter at the end 1
round 1  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
round 2  BEFORE  INCR/DECR, DECR in finally: peak 3 running (limit 3); failed attempts 6, stalled 4 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 479 over the limit, DECR 478 undo, finally 30; counter at the end 2
round 2  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
round 3  BEFORE  INCR/DECR, DECR in finally: peak 3 running (limit 3); failed attempts 6, stalled 3 (2 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 238 over the limit, DECR 238 undo, finally 30; counter at the end 1
round 3  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
round 4  BEFORE  INCR/DECR, DECR in finally: peak 3 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 223 over the limit, DECR 223 undo, finally 30; counter at the end 1
round 4  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
round 5  BEFORE  INCR/DECR, DECR in finally: peak 3 running (limit 3); failed attempts 6, stalled 4 (3 of them had no slot to give back); 24/24 completed; INCR 31 admitted + 233 over the limit, DECR 233 undo, finally 30; counter at the end 1
round 5  AFTER   GroupConcurrency: peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
BEFORE  INCR/DECR, DECR in finally: peak per round 3, 3, 3, 3, 3 (limit 3); did not exceed the limit in any of 5 rounds
AFTER   GroupConcurrency: peak per round 3, 3, 3, 3, 3 (limit 3)
OK: AFTER never ran more than 3
```

It never exceeds the limit, and it fails the other way: the killed process's `INCR`s never get their `DECR`, so the counter ended at 1 or 2, and from then on the tenant can run 2 or 1 jobs at once. When the killed process held all three slots the tenant stopped: two runs of the 0.11.0 repro on 2026-12-07 got stuck after 1 of 24 jobs in 3 of 5 and in 2 of 5 rounds (a round with no job finished for 20 s is reported as stuck).

### Earlier runs and CI

Two runs of the 0.11.0 repro on 2026-12-07 (same machine, the bookkeeping described above as the old one) gave 4, 5, 5, 3, 6 and 6, 5, 5, 6, 3 for `finally` + `stalled`, and 7, 8, 8, 7, 8 and 8 in all five rounds for the four places. CI on GitHub's hosted runner for the 0.11.0 commit ([run 47848770537](https://github.com/HoshinoTatsuya/bullmq-kit/actions/runs/47848770537)) gave 5, 5, 5, 6, 6 and 8, 11, 8, 8, 8.

The checks were themselves checked by breaking the library (0.10.1, 2026-12-07): with the acquire script admitting at `ZCARD > limit` instead of `>= limit`, both scripts failed (`AFTER GroupConcurrency: 4 jobs running`; `AFTER ran 4 at once` in all three rounds); with it admitting one fewer, both failed too (`2 jobs running`; `AFTER never reached 3`); with no failing attempts in the scenario, `bullmq-tenant-limit` failed with `no attempt failed`. The counter scripts of the BEFORE side are held by `src/repro-counter-scripts.redis.spec.ts`, checked by mutation in 0.11.1: without the over-limit record in `take.lua`, without the over-limit check in `stalled.lua`, or without the count in `release.lua`, one of its tests fails.

## Benchmark: the cost of a slot

[`bench/capacity.cjs`](../bench/capacity.cjs), run as `pnpm build && REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs ../dist` on 2026-12-07: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3) (linux/arm64), Redis 8.12.0 in docker, Node 24.22.1 on the host. All clients run in one Node process (up to 8 connections). Every row is 5 runs; a value is the median and, in brackets, the range. Leave `REDIS_TEST_URL` unset: `with-redis.sh` keeps an address that is already set, the benchmark starts with `FLUSHALL`, and it refuses a Redis that holds any key.

```text
# redis 8.12.0, node v24.22.1, ioredis 6.1.1, bullmq-kit 0.11.0 from dist; 5 runs per row, 8000 operations per run (rounded up to a multiple of the callers), at most 8 connections; values are median (min–max) across the runs
## 0. baselines over the same connections
PING; callers 1: 6309 (6086–6444)/s, p50 0.15 (0.15–0.15) ms, p99 0.49 (0.46–0.52) ms, limit refusals 0 of 8000
PING; callers 8: 25746 (23502–26687)/s, p50 0.28 (0.28–0.29) ms, p99 0.74 (0.67–1.03) ms, limit refusals 0 of 8000
PING; callers 32: 73665 (63725–86883)/s, p50 0.37 (0.33–0.45) ms, p99 1.06 (0.88–1.65) ms, limit refusals 0 of 8000
PING; callers 128: 206240 (187624–230105)/s, p50 0.50 (0.47–0.53) ms, p99 2.52 (2.22–4.29) ms, limit refusals 0 of 8064
INCR + DECR pair; callers 1: 3167 (2887–3251)/s, p50 0.29 (0.29–0.30) ms, p99 0.94 (0.79–1.07) ms, limit refusals 0 of 8000
INCR + DECR pair; callers 8: 12415 (11564–12679)/s, p50 0.59 (0.59–0.59) ms, p99 1.47 (1.40–2.05) ms, limit refusals 0 of 8000
INCR + DECR pair; callers 32: 42194 (35359–43170)/s, p50 0.69 (0.69–0.75) ms, p99 1.80 (1.57–2.79) ms, limit refusals 0 of 8000
INCR + DECR pair; callers 128: 102268 (99661–105737)/s, p50 1.06 (1.04–1.14) ms, p99 3.18 (2.84–5.02) ms, limit refusals 0 of 8064
## 1. acquire → release, pairs per second (ttl 30 s, limit 10)
a new group per pair; callers 1: 2932 (2754–2972)/s, p50 0.31 (0.31–0.32) ms, p99 1.00 (0.93–1.16) ms, limit refusals 0 of 8000
a new group per pair; callers 8: 10714 (10589–11423)/s, p50 0.66 (0.64–0.68) ms, p99 1.71 (1.53–1.90) ms, limit refusals 0 of 8000
a new group per pair; callers 32: 31011 (26327–32304)/s, p50 0.96 (0.91–1.05) ms, p99 2.33 (2.28–3.34) ms, limit refusals 0 of 8000
a new group per pair; callers 128: 59837 (57554–60931)/s, p50 1.97 (1.90–2.04) ms, p99 4.26 (3.79–5.91) ms, limit refusals 0 of 8064
one group; callers 1: 2926 (2905–2995)/s, p50 0.31 (0.31–0.31) ms, p99 1.02 (0.90–1.05) ms, limit refusals 0 of 8000
one group; callers 8: 10548 (9394–10945)/s, p50 0.68 (0.66–0.77) ms, p99 2.01 (1.67–2.15) ms, limit refusals 0 of 8000
one group; callers 32: 42605 (39558–43005)/s, p50 0.63 (0.61–0.67) ms, p99 2.06 (2.04–2.41) ms, limit refusals 4756 (4735–4789) of 8000
one group; callers 128: 87984 (74333–97595)/s, p50 1.07 (0.98–1.38) ms, p99 3.76 (3.10–5.54) ms, limit refusals 7193 (7181–7199) of 8064
scripts sent in sections 0-1: EVAL 2, EVALSHA 581535
## 2. one call against a group of N holders
holders 0: admitted p50 0.16 (0.16–0.16) ms, p99 0.63 (0.52–0.69) ms; refused p50 0.15 (0.15–0.16) ms, p99 0.51 (0.37–1.41) ms; slowlog entries 0
holders 1000: admitted p50 0.16 (0.16–0.16) ms, p99 0.47 (0.27–0.76) ms; refused p50 0.16 (0.15–0.16) ms, p99 0.57 (0.22–0.64) ms; slowlog entries 0
holders 100000: admitted p50 0.16 (0.16–0.16) ms, p99 0.50 (0.46–0.60) ms; refused p50 0.16 (0.15–0.16) ms, p99 0.54 (0.33–0.67) ms; slowlog entries 0
## 3. memory per group (1 holder)
100 k groups: 11 MB, 116 bytes per group
```

The same benchmark against a build of the 0.10.2 commit (scripts sent with `EVAL`), run between two runs of 0.11.0; the build directories in the first lines are shortened, the rest is as printed:

```text
# redis 8.12.0, node v24.22.1, ioredis 6.1.1, bullmq-kit 0.10.2 from <a build of the v0.10.2 commit>/dist; 5 runs per row, 8000 operations per run (rounded up to a multiple of the callers), at most 8 connections; values are median (min–max) across the runs
## 1. acquire → release, pairs per second (ttl 30 s, limit 10)
a new group per pair; callers 1: 2712 (2645–2886)/s, p50 0.33 (0.32–0.33) ms, p99 1.09 (1.00–1.19) ms, limit refusals 0 of 8000
a new group per pair; callers 8: 9977 (9672–10320)/s, p50 0.73 (0.72–0.74) ms, p99 2.01 (1.84–2.06) ms, limit refusals 0 of 8000
a new group per pair; callers 32: 24372 (23277–24553)/s, p50 1.20 (1.18–1.21) ms, p99 2.98 (2.78–3.90) ms, limit refusals 0 of 8000
a new group per pair; callers 128: 37053 (31493–38289)/s, p50 3.30 (3.25–3.86) ms, p99 7.00 (5.78–10.37) ms, limit refusals 0 of 8064
one group; callers 1: 2834 (2803–2882)/s, p50 0.33 (0.32–0.33) ms, p99 1.03 (0.97–1.07) ms, limit refusals 0 of 8000
one group; callers 8: 10083 (9184–10444)/s, p50 0.72 (0.70–0.76) ms, p99 1.96 (1.89–2.56) ms, limit refusals 0 of 8000
one group; callers 32: 30667 (28809–31066)/s, p50 0.88 (0.86–0.92) ms, p99 2.91 (2.73–3.68) ms, limit refusals 4707 (4704–4722) of 8000
one group; callers 128: 55618 (42891–57327)/s, p50 1.97 (1.87–2.36) ms, p99 5.70 (5.48–9.61) ms, limit refusals 7270 (7258–7289) of 8064
scripts sent in sections 0-1: EVAL 581366, EVALSHA 0
## 2. one call against a group of N holders
holders 0: admitted p50 0.17 (0.17–0.17) ms, p99 0.56 (0.54–0.77) ms; refused p50 0.16 (0.16–0.17) ms, p99 0.58 (0.54–0.60) ms; slowlog entries 0
holders 1000: admitted p50 0.17 (0.17–0.17) ms, p99 0.55 (0.50–0.68) ms; refused p50 0.17 (0.16–0.17) ms, p99 0.52 (0.24–0.66) ms; slowlog entries 0
holders 100000: admitted p50 0.17 (0.17–0.17) ms, p99 0.56 (0.54–0.58) ms; refused p50 0.17 (0.17–0.17) ms, p99 0.57 (0.47–0.81) ms; slowlog entries 0
## 3. memory per group (1 holder)
100 k groups: 11 MB, 111 bytes per group
```

With one caller a slot pair costs about what an `INCR` + `DECR` pair costs: the round trip, not the script. At 128 callers 0.11.0 does 59 837 pairs/s against 37 053 for 0.10.2 (`EVALSHA` instead of sending the 2 KB script on every call); the second 0.11.0 run gave 56 014. With one hot group and 32 or more callers most calls are cheap `limit` refusals, so those rows are not acquire + release throughput.

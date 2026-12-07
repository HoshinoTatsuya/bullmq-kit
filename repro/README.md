# Reproduce it yourself

Scripts that show, against a real Redis, why a per-tenant limit built on an `INCR`/`DECR` counter drifts, and that `GroupConcurrency` from this package does not. Each script prints a BEFORE line (the plain approach) and an AFTER line (this package) with the numbers, and exits non-zero if the AFTER side misbehaves, so a regression of the library turns CI red. The `repro` job in [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs them on every push to main and every pull request.

This folder is not part of the npm package.

## Run

From the repository root, with docker (compose v2) and nothing else:

```sh
sh repro/run.sh                         # every script
sh repro/run.sh bullmq-tenant-limit     # one script
REPRO_ROUNDS=10 sh repro/run.sh bullmq-tenant-limit
```

`run.sh` is `docker compose -f repro/compose.yml up --attach repro --abort-on-container-exit --exit-code-from repro` followed by `docker compose down`; its exit code is the scripts' exit code. It starts `redis:8-alpine` and `node:24.11.0-alpine`. The repository is mounted read-only; inside the container [`container/run-all.sh`](./container/run-all.sh):

1. installs this folder's [`package.json`](./package.json) with `npm ci` (exact versions, its own lockfile: BullMQ 6.7.7, ioredis 6.0.0, TypeScript 5.9.3);
2. builds the library from `../src` with the same `tsconfig.build.json` as `pnpm build`, packs it with `npm pack` and unpacks the tarball into `node_modules`, so the scripts import `@hoshinotatsuya/bullmq-kit` the way a consumer does, from what this checkout would publish;
3. type-checks the scripts against that package (`tsc -p repro/tsconfig.json`);
4. runs each script with Node 24 (type stripping, no build step for the scripts).

A full run takes about a minute.

## The scripts

### `counter-vs-holders.ts`: the smallest form

The release of ONE failed attempt arrives three times: from the attempt's `finally`, from the Worker's `failed` handler and from a guard that frees the slot before the retry (the three places the full scenario below releases a failed attempt). Three jobs take slots, one of them is released three times, three more jobs try to start. No BullMQ: the same calls in the same order, so the result is exact on every run.

- BEFORE: a counter (`INCR` to take, `DECR` to give back) admits 5 with a limit of 3. Two extra `DECR`s handed out two slots nobody freed.
- AFTER: `GroupConcurrency` admits 3. A group is a set of holders; releasing a holder that is no longer there frees nothing.

Fails if `GroupConcurrency` does not end with exactly 3 running.

### `bullmq-tenant-limit.ts`: the full BullMQ scenario

Real BullMQ 6 workers in three separate processes (BullMQ concurrency 4 each), 24 jobs of one tenant, a limit of 3 per tenant. Every 4th job fails its first attempt and is retried (`attempts: 3`). The process running `job-2` is killed with `SIGKILL` while the job works, so its jobs stall and BullMQ's stalled-job recovery (lock 2 s, check every 1 s) hands them to the other workers. Three rounds of each side.

- BEFORE ([`tenant-limit/worker.ts`](./tenant-limit/worker.ts), `plainProcessor`): `INCR` on start (over the limit: `DECR` and `moveToDelayed`), and a `DECR` wherever a job can stop holding its slot: in `finally`, on the worker's `failed` event, on its `stalled` event (the crashed worker never reaches `finally`) and at the start of a retry (a previous attempt may have died holding the slot; the check is `attemptsMade > 0`, so it also fires when a retried job was postponed at the limit and comes back, which is why `retry` is sometimes more than the 6 failed attempts). Each of these covers a real case on its own; together the release of one attempt arrives more than once, and a counter cannot tell a duplicate from a real release.
- AFTER (`slotProcessor`): `acquireOrDelay` + `GroupConcurrency.acquireDetailed` with the job as the holder, and a `release` in `finally`, as in the main README. Nothing else releases: the killed process's slots expire after `ttlMs` (3 s), and a recovered job is the same holder, so it takes no second slot.

What is measured does not come from either limiter: each admitted attempt adds itself to a Redis set when it starts working and removes itself when it stops; attempts of the killed process are excluded from the moment it is killed. The peak is the largest size of that set, computed atomically in Redis.

The script fails if, in any round, the AFTER side ran more than 3 at once, never reached 3 (the scenario did not load the limit), did not complete all 24 jobs, or the round had no failed attempt or no stalled job (the scenario did not contain what it is meant to show). BEFORE exceeding the limit is reported, not required: if it does not reproduce on some machine, the script says so and still passes.

Which DECRs cause the excess: in a control run with no failing attempts (only `finally` and the `stalled` hook fire), BEFORE stayed at 3 and the counter ended at 0, so the killed process and stalled-job recovery alone did not push it over the limit. The drift in the output below comes from the path of a failed attempt: `finally`, the `failed` hook and the retry hook each release it, i.e. the release of one attempt is delivered from more than one place. The `stalled` hook double-releases only when BullMQ marks a job stalled while it is still running (a processor that keeps the CPU busy and misses its lock renewal, per the [BullMQ docs](https://docs.bullmq.io/guide/workers/stalled-jobs)): that job also reaches its `finally`. This scenario does not include that case, so it is not measured here. That is the pattern this package removes: with a set of holders the extra releases are harmless, so there is no need to decide which single place is "the" release.

## Expected output

A real run (2026-12-07, Apple M4, 10 cores, macOS 27.0.1, Docker Desktop 29.9.3 with 10 CPUs and 8 GB):

```text
versions: node v24.11.0, bullmq 6.7.7, ioredis 6.0.0, redis 8.12.0, @hoshinotatsuya/bullmq-kit 0.10.0 (built from this checkout)

=== counter-vs-holders
limit 3; the release of one job delivered 3 times
BEFORE  INCR/DECR counter:  5 jobs running
AFTER   GroupConcurrency:   3 jobs running
OK

=== bullmq-tenant-limit
BullMQ workers: 3 processes x concurrency 4, 24 jobs of one tenant, limit 3; every 4th job fails once and is retried; the process running job-2 is killed mid-job
round 1  BEFORE  INCR/DECR counter  peak 8 running (limit 3); failed attempts 6, stalled 1; 24/24 completed; INCR 31, DECR finally 30, failed 6, stalled 1, retry 6; counter at the end -12
round 1  AFTER   GroupConcurrency   peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
round 2  BEFORE  INCR/DECR counter  peak 8 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; INCR 31, DECR finally 30, failed 6, stalled 4, retry 6; counter at the end -15
round 2  AFTER   GroupConcurrency   peak 3 running (limit 3); failed attempts 6, stalled 3; 24/24 completed
round 3  BEFORE  INCR/DECR counter  peak 7 running (limit 3); failed attempts 6, stalled 4; 24/24 completed; INCR 31, DECR finally 30, failed 6, stalled 4, retry 7; counter at the end -16
round 3  AFTER   GroupConcurrency   peak 3 running (limit 3); failed attempts 6, stalled 4; 24/24 completed
BEFORE peak per round: 8, 8, 7 (limit 3)
AFTER  peak per round: 3, 3, 3 (limit 3)
BEFORE exceeded the limit in 3 of 3 rounds
OK: AFTER never ran more than 3

repro OK: counter-vs-holders bullmq-tenant-limit
```

The counter went negative because more releases arrived than slots were ever taken. BEFORE peaks vary between runs: 7, 8 and 9 in the runs made for this README (the three processes have 12 BullMQ slots in total, 8 after the kill). The AFTER peak was 3 in every round of every run.

The checks were themselves checked by breaking the library: with the acquire script admitting at `ZCARD > limit` instead of `>= limit`, both scripts failed (`AFTER GroupConcurrency: 4 jobs running`; `AFTER ran 4 at once` in all three rounds); with it admitting one fewer, both failed too (`2 jobs running`; `AFTER never reached 3`); with no failing attempts in the scenario, `bullmq-tenant-limit` failed with `no attempt failed`.

## Benchmark: the cost of a slot

[`bench/capacity.cjs`](../bench/capacity.cjs), run as `pnpm build && REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs` on 2026-12-07: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 29.9.3 (linux/arm64), Redis 8.12.0 in docker, Node 24.22.1 on the host, ioredis 6.0.0, @hoshinotatsuya/bullmq-kit 0.10.0. All clients run in one Node process (up to 8 connections). A pair is `acquire` + `release`; a `limit` refusal is one script and counts as a pair.

| callers | one group, limit 10 | 10 k groups, limit 10 |
|---|---|---|
| 1 | 1 846 pairs/s, p50 0.37 ms, p99 2.44 ms | 2 735/s, p50 0.34 ms, p99 0.97 ms |
| 8 | 8 396/s, p50 0.83 ms, p99 3.96 ms | 9 869/s, p50 0.76 ms, p99 2.54 ms |
| 32 | 29 645/s, p50 0.88 ms, p99 4.03 ms (4 733 limit refusals) | 17 729/s, p50 1.57 ms, p99 5.80 ms |
| 128 | 55 445/s, p50 2.01 ms, p99 5.81 ms (7 332 limit refusals) | 28 050/s, p50 4.09 ms, p99 12.29 ms |

- Acquire with 0, 1 000 and 100 000 holders in the group: p50 0.17 ms, p99 0.31 / 0.39 / 0.49 ms, nothing in the slowlog.
- Memory: 100 000 groups with one holder each took 11 MB, 116 bytes per group.

With one hot group and 32 or more callers, most calls are cheap `limit` refusals (4 733 of 8 000 and 7 332 of 8 064), so those rows are not acquire + release throughput; in the 10 k-group column every pair used its own group and nothing was refused. A rerun on the same machine later the same day (15:35 +07, same code) gave 10% to 68% more in the 10 k-group column (3 012 to 47 073 pairs/s, p99 0.54 to 6.05 ms), so treat the table as orders of magnitude.

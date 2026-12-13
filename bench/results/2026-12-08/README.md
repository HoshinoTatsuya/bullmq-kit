# Parking against the take-and-delay loop, 2026-12-08

`park-load.jsonl`: one line per run of [`bench/park-load.cjs`](../../park-load.cjs), `{round, image, result}`.
`park-deep-wait.jsonl`: one line per run of [`bench/park-deep-wait.cjs`](../../park-deep-wait.cjs).

Measured on the build with the parking fixes of 0.12.0 (wakes in the background, renewal of a woken job's place while it is on its way, the ticket map); the numbers of the first version of parking are kept in the CHANGELOG for comparison.

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3); Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1; bullmq-kit 0.12.0 from `dist`.
- Every run on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0; one Valkey round on `valkey/valkey:8-alpine`, Valkey 8.1.12), one run at a time on the machine.
- `park-load`: one Worker, concurrency 50, 20 ms of work, `ttlMs` 30 s, limit 10 per tenant. Modes: `delay` (`acquireOrDelay` + `acquireDetailed`, a `GroupConcurrency` without `line`), `park` (`acquireOrPark` + `bullmqWaker`, defaults), `wait` (`withSlot(..., { timeoutMs })` inside the processor). 3 rounds; within a round the modes run one after another (delay, park, wait at 200 jobs; delay, park at 2,000 + 50).
- `park-deep-wait`: tenant A, 40 jobs at limit 2 with 100 ms of work; tenant B kept at 200 waiting jobs for 15 s (about 2.5 s in `wait` for every job of A that comes back to it); one Worker, concurrency 8; `promoteRetryMs` 250, a sweeper every 250 ms. 3 rounds: delay, park with `claimWindowMs` 1 s, park with the default window.

Commands (from the repository root, after `pnpm build`):

```sh
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist delay 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist park 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist wait 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist delay 2000 50 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist park 2000 50 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist memory 100000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-deep-wait.cjs ../dist delay 1000 15000 200
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-deep-wait.cjs ../dist park 1000 15000 200
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-deep-wait.cjs ../dist park 300000 15000 200
```

## Redis 8.12.0, median and range of 3 rounds

| load | mode | total | starts per job | scripts (package + BullMQ) | Redis CPU, ms | out of order (of refused), max places | tenant B: first start / finish, ms |
|---|---|---|---|---|---|---|---|
| 200 jobs | `acquireOrDelay` | 1.24 s (0.92–1.24) | 2.45 | 692 + 1,405 | 85 (76–93) | 179 (189), 188 | — |
| 200 jobs | `acquireOrPark` | 0.61 s (0.57–0.63) | 1.95 | 1,014 + 1,131 | 121 (99–130) | 2 (190), 4 | — |
| 200 jobs | `withSlot` wait | 0.54 s (0.53–0.63) | 1.00 | 687 + 476 | 48 (46–85) | — | — |
| 2,000 A + 50 B | `acquireOrDelay` | 30.84 s (30.30–31.26) | 5.37 | 13,069 + 28,869 | 1,597 (1,528–1,615) | 1,885 (1,909), 1,912 | 271 / 636 |
| 2,000 A + 50 B | `acquireOrPark` | 5.54 s (5.49–5.63) | 1.99 | 10,239 + 11,245 | 1,119 (1,075–1,156) | 39 (1,989), 9 | 521 / 647 |

- **Scripts:** the package's are counted on its client; the rest of `INFO commandstats` scripts are BullMQ's. **Redis CPU:** `used_cpu_user_main_thread + used_cpu_sys_main_thread` over the run.
- **Out of order:** jobs of tenant A that started work after a job of A refused later than them (the first refusal of each job, in this process), and the most places one was overtaken by.
- **Hand-off** (park only): from the first wake (the waker called; checks of a job already moved are not counted) to the woken job's admitted claim, same process: p50 3 ms, p99 up to 40 ms across the runs.
- **Memory:** 536 bytes of `used_memory` per parked entry (100 000 entries in one line, holder ids of 38 bytes, tickets of 61), on top of BullMQ's delayed job.

## Deep shared wait list (`park-deep-wait`), median and range of 3 rounds

| mode | A completed during the backlog | all 40 completed at | starts per job of A (max) | checks of woken jobs |
|---|---|---|---|---|
| `acquireOrDelay` | 13 (10–13) | 41.9 s (40.3–42.6) | 5.95 (9) | — |
| `acquireOrPark`, `claimWindowMs` 1 s | 12 (12–12) | 19.0 s (19.0–19.1) | 1.95 (2) | 64 (64–66) for 38 woken |
| `acquireOrPark`, `claimWindowMs` 300 s | 12 (12–12) | 19.0 s (18.9–19.1) | 1.95 (2) | 40 for 38 woken |

## Valkey 8.1.12, one round

200 jobs: 0.57 s parked against 1.30 s with the loop; 2,000 jobs: 5.67 s parked against 30.20 s with the loop.

## Rerun on the final 0.12.0 build, median and range of 3 rounds

`park-load-final.jsonl` (one `result` object per line, the same commands and order): the build after the independent check of the third review (a hard `wakeConcurrency` ceiling, one wake per entry while it waits for its place, the heads index of the exact oldest age), the same machine later the same day.

| load | mode | total | starts per job | scripts (package + BullMQ) | Redis CPU, ms | out of order (of refused), max places | tenant B: first start / finish, ms |
|---|---|---|---|---|---|---|---|
| 200 jobs | `acquireOrDelay` | 1.44 s (1.37–1.49) | 2.48 | 699 + 1,449 | 107 (104–126) | 170 (179), 178 | — |
| 200 jobs | `acquireOrPark` | 0.70 s (0.64–0.77) | 1.95 | 1,019 + 1,202 | 148 (139–157) | 7 (189), 5 | — |
| 200 jobs | `withSlot` wait | 0.59 s (0.57–0.61) | 1.00 | 675 + 478 | 62 (54–62) | — | — |
| 2,000 A + 50 B | `acquireOrDelay` | 30.05 s (29.88–30.45) | 5.23 | 12,778 + 27,278 | 1,514 (1,491–1,710) | 1,851 (1,871), 1,870 | 388 / 920 |
| 2,000 A + 50 B | `acquireOrPark` | 5.59 s (5.57–5.60) | 1.99 | 10,239 + 11,381 | 1,045 (1,012–1,099) | 76 (1,989), 8 | 551 / 668 |

At 200 jobs every mode ran 10 to 25% slower than in the table above, `acquireOrDelay` and `withSlot` included, which the changes do not touch: the machine's state, not the change. The ratios held (parking about twice as fast as the loop at 200 jobs and 5.4 times at 2,000, with the same starts per job and the same package scripts at 2,000). Memory: 536 bytes per parked entry again (the heads index is one member per group, not per entry). `park-deep-wait` was not rerun.

## Not measured here

A burst of 20 000 or 100 000 jobs in front of another tenant, waking by handle against `getJob` with large payloads, periodic worker kills under load, a Redis Cluster run.

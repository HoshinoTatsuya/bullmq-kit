# Parking against the take-and-delay loop, 2026-12-08

`park-load.jsonl`: one line per run of [`bench/park-load.cjs`](../../park-load.cjs), `{round, image, result}`.

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 29.9.3; Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1; bullmq-kit 0.12.0 from `dist`.
- Every run on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0; one Valkey round on `valkey/valkey:8-alpine`, Valkey 8.1.12), one run at a time on the machine.
- One Worker, concurrency 50, 20 ms of work, `ttlMs` 30 s, limit 10 per tenant. Modes: `delay` (`acquireOrDelay` + `acquireDetailed`, a `GroupConcurrency` without `line`), `park` (`acquireOrPark` + `bullmqWaker`, defaults), `wait` (`withSlot(..., { timeoutMs })` inside the processor).
- 3 rounds; within a round the modes run one after another (delay, park, wait at 200 jobs; delay, park at 2,000 + 50).

Commands (from the repository root, after `pnpm build`):

```sh
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist delay 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist park 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist wait 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist delay 2000 50 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist park 2000 50 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs ../dist memory 100000
```

## Redis 8.12.0, median and range of 3 rounds

| load | mode | total | starts per job | scripts (package + BullMQ) | Redis CPU, ms | out of order (of refused), max places | tenant B: first start / finish, ms |
|---|---|---|---|---|---|---|---|
| 200 jobs | `acquireOrDelay` | 1.22 s (1.16–1.29) | 2.40 | 681 + 1,363 | 77 (72–91) | 181 (189), 187 | — |
| 200 jobs | `acquireOrPark` | 0.58 s (0.57–0.67) | 1.95 | 822 + 1,101 | 66 (63–72) | 5 (190), 6 | — |
| 200 jobs | `withSlot` wait | 0.53 s (0.53–0.56) | 1.00 | 683 + 475 | 41 (40–43) | — | — |
| 2,000 A + 50 B | `acquireOrDelay` | 30.26 s (29.59–31.06) | 5.36 | 13,038 + 28,887 | 1,351 (1,321–1,375) | 1,899 (1,919), 1,918 | 260 / 629 |
| 2,000 A + 50 B | `acquireOrPark` | 5.36 s (5.24–5.39) | 1.99 | 8,200 + 11,135 | 737 (701–749) | 111 (1,989), 8 | 350 / 475 |

- **Scripts:** the package's are counted on its client; the rest of `INFO commandstats` scripts are BullMQ's. **Redis CPU:** `used_cpu_user_main_thread + used_cpu_sys_main_thread` over the run.
- **Out of order:** jobs of tenant A that started work after a job of A refused later than them (the first refusal of each job, in this process), and the most places one was overtaken by.
- **Hand-off** (park only): from the wake (the waker called) to the woken job's admitted claim, same process: p50 3 ms, p99 up to 13 ms across the runs.
- **Memory:** 234 bytes of `used_memory` per parked entry (100 000 entries in one line, holder ids of 38 bytes, tickets of 61), on top of BullMQ's delayed job.

## Valkey 8.1.12, one round

200 jobs: 0.56 s parked against 1.23 s with the loop; 2,000 jobs: 5.49 s parked against 30.67 s with the loop.

## Not measured here

A burst of 20 000 or 100 000 jobs in front of another tenant, a deep wait list shared by many tenants (`claimWindowMs` expiries), waking by handle against `getJob` with large payloads, periodic worker kills under load, a Redis Cluster run.

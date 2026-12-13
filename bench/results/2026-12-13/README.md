# The cost of pause, size cap and priorities, 2026-12-13

0.12.0 (the published package, `node_modules/bullmq-kit-0-12/dist`) against the 0.13.0 code (`dist`, built before the version in `package.json` was raised, so `capacity-0.13.0.txt` names itself "0.12.0 from dist" in its header line), on the same machine, one run at a time, each on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0).

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 29.9.3; Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1.
- `capacity-0.12.0.txt`, `capacity-0.13.0.txt`: [`bench/capacity.cjs`](../../capacity.cjs), 5 runs per row (the take scripts of 0.13 read the group's pause, one `ZSCORE`, and take the group name).
- `park-load.jsonl`: [`bench/park-load.cjs`](../../park-load.cjs) `park` mode, 200 jobs and 2,000 + 50 jobs, limit 10, 20 ms of work, `ttlMs` 30 s; 3 rounds, the two versions interleaved within each round. One line per run, `{round, version, image, result}`. No job carries a priority and no group is paused: this is the cost of the new checks on the old workload (the order kept next to the line, the pause read by every hand-off).
- `memory.jsonl`: `park-load.cjs ../dist memory 100000`, bytes per parked entry.

Commands (from the repository root):

```sh
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs ../dist
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/capacity.cjs ../node_modules/bullmq-kit-0-12/dist
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> park 200 0 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> park 2000 50 10 20 30000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> memory 100000
```

## Medians and ranges of 3 rounds

| load | version | total | Redis CPU, ms | commands inside scripts and outside (server total) | scripts (package + BullMQ) | starts per job | out of order (of refused), max places |
|---|---|---|---|---|---|---|---|
| 200 jobs | 0.12.0 | 0.75 s (0.75–0.78) | 160 (151–183) | 47,841 | 1,019 + 1,195 | 1.95 | 0 (0–7), 0 (0–2) of 189 |
| 200 jobs | 0.13.0 | 0.79 s (0.72–0.83) | 181 (173–190) | 60,737 | 1,019 + 1,182 | 1.95 | 12 (9–14), 8 (7–8) of 189 |
| 2,000 A + 50 B | 0.12.0 | 6.00 s (5.93–6.09) | 1,249 (1,248–1,375) | 532,801 | 10,239 + 11,467 | 1.99 | 57 (57–63), 7 (6–8) of 1,989 |
| 2,000 A + 50 B | 0.13.0 | 6.02 s (5.98–6.14) | 1,531 (1,452–1,626) | 676,878 | 10,239 + 11,851 | 1.99 | 62 (59–88), 8 (8–9) of 1,989 |

Memory per parked entry: 536 bytes (0.12.0), 610 bytes (0.13.0; the order member is the 17-digit sequence and the holder).

`capacity.cjs`, a new group per pair, median pairs/s (range): 1 caller 2,908 (2,871–2,998) against 2,864 (2,838–3,023); 8 callers 10,947 against 11,091; 32 callers 31,581 against 30,572; 128 callers 58,597 (52,747–62,260) against 59,384 (52,734–62,617). One call against a group of 0, 1,000 and 100,000 holders: p50 0.16 ms for both versions, admitted and refused.

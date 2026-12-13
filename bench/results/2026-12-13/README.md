# The cost of pause, size cap and priorities, 2026-12-13

> These measurements are of the first build of 0.13.0 (commit `f8cd5a6`), which kept a priority order next to every line. In 0.13.0 as released a line without priorities has no order and runs the commands of 0.12.0: see [`fifo-lines/`](./fifo-lines). A line with priorities keeps only its prioritized entries in the order: see [`sparse-order/`](./sparse-order).

0.12.0 (the published package, `node_modules/bullmq-kit-0-12/dist`) against the 0.13.0 code (`dist`, built before the version in `package.json` was raised, so `capacity-0.13.0.txt` names itself "0.12.0 from dist" in its header line), on the same machine, one run at a time, each on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0).

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3); Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1.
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

## A rerun after the fixes of the independent check (`rerun/`)

The same machine and commands later that day, after the fixes (a paused hand-off keeps checking the jobs woken before the pause, `resume` and `pause` report a pause that had ended, the priority order outlives the line by `ORDER_TTL_MARGIN_MS`), the published 0.12.0 against the 0.13.0 build interleaved: `park` 200 jobs 5 rounds, `park` 2,000 + 50, `delay` 200 and `delay` 2,000 + 50 3 rounds each (one line per run in `rerun/park-load.jsonl`, `load` names the row), `capacity.cjs` once per version (5 runs per row), memory once.

| load | version | total | Redis CPU, ms | server commands | scripts (package + BullMQ) | starts per job | out of order (of refused), max places |
|---|---|---|---|---|---|---|---|
| park 200 | 0.12.0 | 0.84 s (0.76–0.90) | 191 (167–213) | 48,312 | 1,019 + 1,203 | 1.95 | 7 (3–22), 6 of 189 |
| park 200 | 0.13.0 | 0.78 s (0.77–1.06) | 213 (177–332) | 61,840 | 1,019 + 1,202 | 1.95 | 11 (2–16), 5 of 189 |
| park 2,000 A + 50 B | 0.12.0 | 5.95 s (5.79–5.99) | 1,232 (1,167–1,266) | 532,431 | 10,234 + 11,515 | 1.99 | 71 (63–80), 9 of 1,989 |
| park 2,000 A + 50 B | 0.13.0 | 6.16 s (6.09–6.29) | 1,595 (1,432–1,601) | 681,817 | 10,239 + 11,496 | 1.99 | 64 (52–75), 9 of 1,989 |
| delay 200 | 0.12.0 | 1.52 s (1.52–2.23) | 140 (136–147) | 23,947 | 731 + 1,511 | 2.65 | 168 (155–169), 178 |
| delay 200 | 0.13.0 | 1.50 s (1.42–2.23) | 137 (137–159) | 22,899 | 684 + 1,407 | 2.41 | 169 (167–171), 178 |
| delay 2,000 A + 50 B | 0.12.0 | 30.81 s (30.78–31.07) | 1,662 (1,651–1,669) | 428,199 | 12,783 + 26,907 | 5.23 | 1,805 (1,789–1,830), 1,855 |
| delay 2,000 A + 50 B | 0.13.0 | 31.09 s (30.96–31.11) | 1,767 (1,691–1,946) | 438,915 | 12,744 + 26,740 | 5.22 | 1,790 (1,772–1,822), 1,847 |

- The order within one priority is the same spread on both versions: at 200 jobs 0.12.0 ran from 3 to 22 jobs out of order and 0.13.0 from 2 to 16, by at most 6 and 5 places. The difference of the first measurement (0 against 12 at the median of three rounds) lies within that spread.
- Parking costs more Redis CPU than before (+12% at 200 jobs, +29% at 2,000, with 28% more commands inside the scripts), the same scripts and starts per job. Against the loop on 0.13.0: more at 200 jobs (213 against 137 ms), less at 2,000 (1,595 against 1,767 ms).
- `capacity.cjs`, a new group per pair: 1 caller 2,904 against 2,926 pairs/s, 128 callers 54,387 against 59,700; one call against 0, 1,000 and 100,000 holders p50 0.16 ms on both. Memory 610 bytes per parked entry.

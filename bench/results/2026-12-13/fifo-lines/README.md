# Priorities cost only the lines that use them, 2026-12-13

> Measured on commit `2cb3ea4`, named 0.13.0 below. In 0.13.0 as released the priority order of a line holds only its prioritized entries, so a line's first prioritized entry no longer builds the order from the whole line: what lines WITH priorities cost now, and what the order switching on and off costs on deep lines, is in [`../sparse-order/`](../sparse-order). Lines without priorities run the same commands in both (asserted by [`line.fifo-cost.redis.spec.ts`](../../../../src/group-concurrency/line.fifo-cost.redis.spec.ts)).

The first build of 0.13.0 (commit `f8cd5a6`, measured in [`../`](..) and [`../rerun/`](../rerun)) kept a priority order next to every line, so every parking script ran about 28% more commands and Redis spent 12–29% more CPU on parking even where no job had a priority. In 0.13.0 as released a line whose entries all have priority 0 has no order key and runs the commands of 0.12.0; the order exists only while the line holds an entry of a priority above 0.

The published 0.12.0 (`node_modules/bullmq-kit-0-12/dist`), a build of `f8cd5a6` and the 0.13.0 build, on the same machine, one run at a time, each on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0), the versions interleaved within each round (the order reversed every other round).

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3); Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1.
- `park-load.jsonl`: [`bench/park-load.cjs`](../../../park-load.cjs) `park`, 5 rounds: 200 jobs and 2,000 + 50 jobs without priorities (all three versions); the same loads with a priority on every job of tenant A (`priority every` 1) and on every tenth (`priority every` 10), `f8cd5a6` and 0.13.0 only (0.12.0 has no priorities); the `memory` mode once per version (100,000 entries without priorities).
- `line-cost.jsonl`: [`bench/line-cost.cjs`](../../../line-cost.cjs), the line scripts alone (20 groups at once, 100 parked jobs each, then drained through releases), 7 rounds: Redis main-thread CPU, the commands the server ran and the package's scripts.
- `delay-vs-park.jsonl`: 0.13.0 only, 3 rounds, `park-load.cjs` `delay` and `park` at 200 and 2,000 + 50 jobs: the loop against parking in the same session.

Commands (from the repository root; `<dist>` is the build under test):

```sh
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> park 200 0 10 20 30000 [priority every]
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> park 2000 50 10 20 30000 [priority every]
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> memory 100000
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/line-cost.cjs <dist> 2000 [priority every]
```

## Without priorities (what every user who upgrades pays)

Medians and ranges.

| load | version | total | Redis CPU, ms | server commands | scripts (package + BullMQ) | out of order (of refused), median of the rounds' largest displacement |
|---|---|---|---|---|---|---|
| park 200 | 0.12.0 | 0.77 s (0.68–0.78) | 149 (130–181) | 47,312 | 1,005 + 1,172 | 8 (0–22), 5 of 189 |
| park 200 | f8cd5a6 | 0.80 s (0.75–0.88) | 193 (185–198) | 60,834 | 1,019 + 1,195 | 9 (0–23), 4 of 189 |
| park 200 | 0.13.0 | 0.76 s (0.72–0.83) | 171 (155–196) | 48,799 | 1,019 + 1,194 | 7 (4–9), 3 of 189 |
| park 2,000 A + 50 B | 0.12.0 | 5.80 s (5.77–5.97) | 1,218 (1,134–1,275) | 531,147 | 10,239 + 11,523 | 58 (35–90), 7 of 1,989 |
| park 2,000 A + 50 B | f8cd5a6 | 5.88 s (5.82–5.95) | 1,376 (1,353–1,489) | 679,200 | 10,239 + 11,513 | 83 (55–127), 7 of 1,989 |
| park 2,000 A + 50 B | 0.13.0 | 5.76 s (5.68–6.10) | 1,193 (1,143–1,238) | 531,348 | 10,235 + 11,449 | 67 (56–92), 9 of 1,989 |
| line scripts alone, 10,400 scripts | 0.12.0 | 0.99 s | 473 (419–532) | 294,853 | 10,400 | — |
| line scripts alone, 10,400 scripts | f8cd5a6 | 1.07 s | 594 (515–625) | 391,717 | 10,400 | — |
| line scripts alone, 10,400 scripts | 0.13.0 | 1.00 s | 489 (454–502) | 294,753 | 10,400 | — |

The largest displacement of any round (`park-load.jsonl`): park 200 — 7 (0.12.0), 9 (`f8cd5a6`), 5 (0.13.0); park 2,000 A + 50 B — 8, 9, 9.

Memory per parked entry: 536 bytes (0.12.0), 610 (`f8cd5a6`), 536 (0.13.0).

- The commands are the same: the line scripts of 0.13.0 issue the commands of 0.12.0, one by one (asserted by [`line.fifo-cost.redis.spec.ts`](../../../../src/group-concurrency/line.fifo-cost.redis.spec.ts) with MONITOR, script by script). The pause costs no command either: the one `EXISTS` a script issued in 0.12.0 now also tells whether the prefix has a pause record (`~pu`: a group is paused, or a timed pause has ended and the pause bookkeeping has not removed it yet), and the pause is read only then.
- Redis CPU of the line scripts alone: 489 against 473 ms (+3%), within the spread of either; `f8cd5a6` took 594. On parking with BullMQ 0.13.0 took 1,193 against 1,218 ms at 2,000 jobs and 171 against 149 ms at 200 (ranges 155–196 and 130–181).
- What is left is fixed per script, about 0.5 µs: the `EXISTS` names seven keys instead of one (+0.2 µs), the group's state table has more fields (+0.2 µs), and the shared Lua defines a few more functions (+0.16 µs; Lua creates every function a script defines each time the script runs, so the functions of the priority order are built only by a script that meets an order). Measured with throwaway scripts on one server: the empty prelude 3.25 against 2.99 µs per call (paired median difference +0.16 µs; `f8cd5a6` +0.53), and the time inside the scripts of the line workload (`cmdstat_evalsha`) 21.5 against 20.6 µs per script (10 rounds; per round from 0.91 to 1.25 times 0.12.0's; `f8cd5a6` 27.3).

## With priorities (`f8cd5a6` against 0.13.0)

| load | version | total | Redis CPU, ms | server commands |
|---|---|---|---|---|
| park 200, every job of A prioritized | f8cd5a6 | 0.75 s | 183 (155–256) | 59,983 |
| park 200, every job of A prioritized | 0.13.0 | 0.80 s | 214 (189–228) | 59,462 |
| park 2,000 A + 50 B, every job of A | f8cd5a6 | 5.94 s | 1,466 (1,400–1,555) | 681,016 |
| park 2,000 A + 50 B, every job of A | 0.13.0 | 6.00 s | 1,447 (1,380–1,689) | 661,633 |
| park 2,000 A + 50 B, every tenth job of A | f8cd5a6 | 5.96 s | 1,385 (1,336–1,705) | 678,271 |
| park 2,000 A + 50 B, every tenth job of A | 0.13.0 | 6.02 s | 1,454 (1,358–1,565) | 663,639 |
| line scripts alone, every entry prioritized | f8cd5a6 | 1.02 s | 568 (543–696) | 391,547 |
| line scripts alone, every entry prioritized | 0.13.0 | 1.14 s | 603 (562–631) | 375,058 |
| line scripts alone, every tenth entry | f8cd5a6 | 1.11 s | 614 (541–693) | 391,632 |
| line scripts alone, every tenth entry | 0.13.0 | 1.04 s | 558 (547–654) | 374,865 |

On these loads (lines of at most 2,050 entries) a line with priorities cost what it cost in the first build, within the spread: a few percent fewer commands (tenant B's line has no priority and no order; the pause is not read), and Redis CPU on either side of `f8cd5a6`'s from one load to the next. That did not hold for deep lines: in this build the first prioritized entry of a line built the order from the WHOLE line inside one script (one `ZADD` per 500 entries), and the removal of the last one deleted it, so every switch on repeated the build — 2.1 ms of Redis blocked at 1,000 entries, 27.6 ms at 10,000, 123.7 ms at 50,000 ([`../sparse-order/order-flip.jsonl`](../sparse-order/order-flip.jsonl)). Fixed in 0.13.0 as released.

## The loop against parking on 0.13.0 (`delay-vs-park.jsonl`, 3 rounds)

| load | mode | total | Redis CPU, ms | starts per job |
|---|---|---|---|---|
| 200 jobs | `acquireOrDelay` | 1.45 s (1.42–2.43) | 137 (136–254) | 2.61 |
| 200 jobs | `acquireOrPark` | 0.76 s (0.74–0.97) | 172 (150–268) | 1.95 |
| 2,000 A + 50 B | `acquireOrDelay` | 31.09 s (30.32–31.96) | 1,687 (1,681–2,276) | 5.19 |
| 2,000 A + 50 B | `acquireOrPark` | 6.03 s (5.91–7.12) | 1,361 (1,200–1,841) | 1.99 |

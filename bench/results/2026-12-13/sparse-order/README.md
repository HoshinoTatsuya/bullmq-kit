# The priority order holds only the prioritized entries, 2026-12-13

In commit `2cb3ea4` (measured in [`../fifo-lines/`](../fifo-lines), named 0.13.0 there) a line got its priority order when its first entry of a priority above 0 arrived: that script built the order from the WHOLE line (every entry, one `ZADD` per 500), and the removal of the last prioritized entry deleted it again, so every switch on repeated the build. In 0.13.0 as released the order holds only the entries of a priority above 0, two members each named by the entry's sequence (`<sequence>` scored by the priority, `#<sequence>` scored by the sequence); an entry of priority 0 is only in the line. The first prioritized entry creates the order with one `ZADD`, the removal of the last one deletes it (Redis drops an empty sorted set), and an entry of priority 0 behind prioritized ones is found by a search over the line (positions 1, 2, 4, … ahead, then halving), not by reading the run.

The 0.13.0 build, a build of `2cb3ea4`, a build of `f8cd5a6` (the first build, which kept an order next to every line) and the published 0.12.0 (`node_modules/bullmq-kit-0-12/dist`), on the same machine, one run at a time, each on a fresh server from `scripts/with-redis.sh` (`redis:8-alpine`, Redis 8.12.0), the versions interleaved within each round (the order reversed every other round). Other work ran on the machine at the same time (load average 5 to 20), so the Redis CPU of single runs spreads widely; the commands do not depend on it.

- Machine: Apple M4 (10 cores, 16 GB), macOS 27.0.1, Docker Desktop 4.99.0 (Docker Engine 29.9.3); Node.js 24.22.1 on the host; BullMQ 6.7.7, ioredis 6.1.1.
- `order-flip.jsonl`: [`bench/order-flip.cjs`](../../../order-flip.cjs), lines of 1,000, 10,000 and 50,000 entries of priority 0, 5 rounds each (medians; every round's `[µs, commands]` in `rounds`).
- `park-load.jsonl`: [`bench/park-load.cjs`](../../../park-load.cjs) `park`, 3 rounds: 200 jobs and 2,000 + 50 jobs without priorities (0.12.0, `2cb3ea4`, 0.13.0); with a priority on every job of tenant A (`priority every` 1) and on every tenth (10), `2cb3ea4` and 0.13.0. `memory.jsonl`: the `memory` mode, 100,000 entries without priorities, once per version.
- `line-cost.jsonl`: [`bench/line-cost.cjs`](../../../line-cost.cjs), the line scripts alone (20 groups, 100 parked jobs each, drained through releases), 5 rounds, the same versions and priorities.
- `order-memory.jsonl`: `MEMORY USAGE` of the order key after 20,000 refused claims of priority 1 (holders of 40 bytes), once per version.

Commands (from the repository root; `<dist>` is the build under test):

```sh
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/order-flip.cjs <dist> 10000 5
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/park-load.cjs <dist> park 2000 50 10 20 30000 [priority every]
REDIS_TEST_IMAGE=redis:8-alpine scripts/with-redis.sh node bench/line-cost.cjs <dist> 2000 [priority every]
```

## The order switching on and off in a deep line

The step that switches the order on is a refused claim of priority 1 (it enters the line); off is the `unpark` of that entry. Medians of 5 rounds: the time Redis spent inside the script (`cmdstat_evalsha`, so the time the server was blocked) and the commands the script ran.

| line | version | on: blocked / commands | off: blocked / commands | order members after on |
|---|---|---|---|---|
| 1,000 | `2cb3ea4` | 2.1 ms / 58 | 0.09 ms / 30 | 1,002 |
| 1,000 | 0.13.0 | 0.17 ms / 49 | 0.13 ms / 27 | 2 |
| 10,000 | `2cb3ea4` | 27.6 ms / 76 | 0.13 ms / 30 | 10,002 |
| 10,000 | 0.13.0 | 0.10 ms / 49 | 0.09 ms / 27 | 2 |
| 50,000 | `2cb3ea4` | 123.7 ms / 156 | 0.07 ms / 30 | 50,002 |
| 50,000 | 0.13.0 | 0.25 ms / 49 | 0.21 ms / 27 | 2 |

`f8cd5a6` kept the order all the time, so nothing switched (0.03–0.25 ms a step, 58 commands to enter, 31 to leave), and paid for it on every line. In 0.13.0 the commands do not depend on the line's length; [`line.order-cost.redis.spec.ts`](../../../../src/group-concurrency/line.order-cost.redis.spec.ts) asserts it (the same commands, with the same arguments, at 50 and at 5,000 entries; red on `2cb3ea4`). A refused claim of priority 0 into the same line: 44 commands and its `unpark` 22 in 0.13.0 and `2cb3ea4` (58 and 31 in `f8cd5a6`), about 0.1 ms.

## Without priorities (against 0.12.0)

Medians and ranges of 3 rounds (5 for the line scripts).

| load | version | Redis CPU, ms | server commands |
|---|---|---|---|
| park 200 | 0.12.0 | 158 (149–227) | 48,547 (48,373–48,891) |
| park 200 | `2cb3ea4` | 158 (149–165) | 47,420 (47,210–47,932) |
| park 200 | 0.13.0 | 139 (129–153) | 48,597 (47,872–49,184) |
| park 2,000 A + 50 B | 0.12.0 | 1,090 (1,019–1,113) | 530,199 (528,637–532,651) |
| park 2,000 A + 50 B | `2cb3ea4` | 1,095 (1,087–1,105) | 531,686 (531,669–533,255) |
| park 2,000 A + 50 B | 0.13.0 | 1,116 (1,106–1,119) | 530,821 (530,819–531,044) |
| line scripts alone, 10,400 scripts | 0.12.0 | 418 (332–930) | 294,761 (293,121–295,661) |
| line scripts alone, 10,400 scripts | `2cb3ea4` | 453 (373–1,385) | 294,665 (294,361–296,249) |
| line scripts alone, 10,400 scripts | 0.13.0 | 444 (393–1,032) | 294,417 (293,917–295,441) |

The line scripts issue the commands of 0.12.0 one by one ([`line.fifo-cost.redis.spec.ts`](../../../../src/group-concurrency/line.fifo-cost.redis.spec.ts), MONITOR, script by script, unchanged by this fix); the totals differ from run to run by the expiry branch of `settle` (it runs or not by how many milliseconds passed between two calls) and, with BullMQ, by its own polling, in every version alike. 536 bytes per parked entry in all three.

## With priorities (against `2cb3ea4`)

| load | version | Redis CPU, ms | server commands |
|---|---|---|---|
| park 200, every job of A prioritized | `2cb3ea4` | 158 (155–162) | 58,664 (58,449–59,749) |
| park 200, every job of A prioritized | 0.13.0 | 161 (154–173) | 59,556 (57,048–59,948) |
| park 2,000 A + 50 B, every job of A | `2cb3ea4` | 1,358 (1,316–1,419) | 656,737 (655,896–657,183) |
| park 2,000 A + 50 B, every job of A | 0.13.0 | 1,343 (1,262–1,393) | 665,850 (657,464–666,742) |
| park 2,000 A + 50 B, every tenth job of A | `2cb3ea4` | 1,387 (1,217–1,389) | 659,400 (656,667–662,530) |
| park 2,000 A + 50 B, every tenth job of A | 0.13.0 | 1,328 (1,317–1,403) | 781,997 (735,011–783,380) |
| line scripts alone, every entry prioritized | `2cb3ea4` | 1,126 (421–1,971) | 374,929 (371,179–376,168) |
| line scripts alone, every entry prioritized | 0.13.0 | 590 (509–1,961) | 371,075 (370,546–372,553) |
| line scripts alone, every tenth entry | `2cb3ea4` | 538 (499–972) | 374,964 (374,663–375,717) |
| line scripts alone, every tenth entry | 0.13.0 | 522 (507–1,089) | 390,948 (390,790–392,029) |

- Every entry prioritized: the same commands within 1.5%, Redis CPU within the spread.
- Every tenth entry prioritized, 2,000 + 50 jobs through BullMQ: 19% more commands, Redis CPU within the spread. The entries of priority 0 go first, so the prioritized ones that entered before them collect at the head of the line, and each hand-off searches past that run: about 2·log2 of its length steps of two cheap commands (`ZRANGE` of one entry, `ZCOUNT`), where `2cb3ea4` read the head of an order that held every entry. That order was also what made its switch on cost the whole line.
- Memory of the order: 67.6 bytes per prioritized entry (two members of 17 and 18 bytes) against 72.9 per entry of the line in `2cb3ea4` (one member: the sequence and the holder), and nothing for an entry of priority 0.

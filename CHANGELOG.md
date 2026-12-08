# Changelog

All notable changes to this package are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the package uses
[semantic versioning](https://semver.org/) with the pre-1.0 convention that a
minor version may break the API (each such version has a **Migration** section).

## [0.12.0] — 2026-12-08

### Added
- **Parking** (opt-in, next to `acquireOrDelay`): a job at its group's limit waits in a FIFO line of the group and a release hands the slot to the oldest parked job. `acquireOrPark(job, token, { slots, group, holder, slot }, options?)` in `/bullmq`: the refused claim enters the line, `moveToDelayed` (safety delay, 10 min by default), `park` confirms the entry and re-checks capacity, `DelayedError`. A release promotes the head (`Job#promote`); the free slot is reserved for the woken job while it travels through its queue (a caller outside the line is refused), and the job takes it when it is fetched. No phantom holder is written: the reservation is the entry itself.
- `GroupConcurrencyOptions.line` (`wake(ticket, { confirmed })`, `promoteRetryMs` 5 s, `claimWindowMs` 5 min, `onLineEvent`); `GroupConcurrency.claim` (FIFO-aware take; with a `LineEntry` a refused caller enters the line), `park` (confirms the entry of its sequence only), `unpark` (guarded by the sequence), `withAcquiredSlot(group, holder, taken, ttlMs, work)` (work in a slot already taken, passing the take's outcome: renewal, abort on loss, release in `finally` after `acquired`, none after `held`), `wakesSettled()`, `line(group)`, `lineSummary()`, `sweepLines()`; `hasLine`. `release` of a `GroupConcurrency` with `line` also wakes the entitled heads of the group's line. Wakes run in the background, each bounded by `promoteRetryMs`. With `line`, `acquire`, `reserve`, `withSlot`, `acquireMany` and `acquireWaiting` of the instance stand behind the group's live entries.
- A woken entry is confirmed by the wake that moved its job and then only checked (`getJobState`, no promote) after `promoteRetryMs` and at doubling intervals up to `claimWindowMs / 2`; a check that finds the job waiting, prioritized or active renews its claim window, so a job deep in a shared wait list keeps its place. An entry belongs to its job's ticket: a job back under another holder keeps it, and a ticket waits in one line at a time.
- `LineSweeper`: a timer over `sweepLines` (every 5 s, a whole cycle over the line index per pass, `maxGroups` groups per call); heals slots freed by expiry or `clear`, a raised limit, entries whose waker died between its script and its wake, and runs the due checks.
- `bullmqWaker(queues)` in `/bullmq`: promotes by queue and id through a `Job` handle (no payload load; a spec pins that the handle sends nothing and the promote is one script on BullMQ 5.72, 5.81, 6.0 and 6.7); a refused promote is classified by `getJobState` after error code `JobNotInState`, not by message: removed/completed/failed — the entry leaves and the next is woken; waiting/active — in transit. A check never promotes: delayed again (a retry backoff) or waiting in a paused queue — `away`, not renewed.
- `lineToPrometheus(summary)` in `/inspect`: the line totals as gauges, without per-group labels. `WAKE_OUTCOME` (`woken`, `in-transit`, `gone`, `unwoken`, `away`), `LINE_DEFAULTS` and the types `WakeContext`, `LineOptions`, `LineEntry`, `LineEvent`, `LineSnapshot`, `LineSummary`, `LineSweepResult`, `ParkOptions`, `ParkResult`, `ClaimResult`, `ParkableJob`, `ParkRequest`, `ParkOnLimitOptions`, `WakeableQueue`.
- New keys only (`<prefix>~l:`, `~ld:`, `~lm:` per group; `<prefix>~lidx`, `~lt`, `~ltd`, `~lh` per prefix: the line index, the ticket map with its deadlines, and the heads index behind the exact oldest age), all in the prefix's hash-tag slot and all declared in `KEYS`; they expire with the latest entry deadline, an empty line deletes its keys at once, and every line script removes a batch of expired index members and ticket records.
- `FairShare.heartbeat(pool, group, holder, ttlMs)` (`false` for a slot that is gone, where a repeated `acquire` would take a new one), `FairShare.withSlot(pool, group, holder, slot, work)` (the lease of `GroupConcurrency.withSlot`), `FairShareOptions.onOutcome(group, outcome, pool)` and `FairSlot.pending`.
- `retryDeadLetter(entry, target, { removeEntry?, assumeNotRequeued? })`, the outcome `'already-retried'`, `DeadLetterEntry.replay` and the types `DeadLetterReplay`, `DeadLetterReplayEntry`, `RetryDeadLetterOptions`; `ShutdownReport.handBackFailed` (`{ id, reason, ran }`).
- `CleanupReport.droppedDeduplicationNext` and `droppedDeduplicationNextKeys`; `OrphanedJobsCleanupOptions.cluster`; `BULLMQ_KEYS.JOB_HASH_FIELDS`; `CLEANUP_DEFAULTS.RUN_STATE_TTL_MS`, `MAX_SHARED_PENDING`, `MAX_SHARED_UNTIMESTAMPED`, `ZSET_PREFILTER_BATCH`.
- `QueueInspectorOptions.maxWaitScan`, `concurrency`, `orphansConcurrency`, `cluster`; `QueueHealth.known`, `failedNetChange`, `failedTotal`, `orphansNote`; `toPrometheus` metrics `_known`, `_orphans_measured`, `_failed_total`; `QueueInspector.inspectSettled()` and the type `QueueInspection` (each queue's health or its own error).
- `LINE_DEFAULTS.HEAD_ROUNDS` (rounds of the exact oldest head in `lineSummary`).
- `pnpm run test:postgres`: the `/bullmq` helpers on a BullMQ 6 queue kept in PostgreSQL 17 (BullMQ 6.7.7 and 6.0.0), with the limits in Redis.

### Changed
- `GroupConcurrency.withSlot` shares its lease code with `withAcquiredSlot` (and, since the third review, with `FairShare.withSlot`: one `runLeased` function); the behaviour is unchanged. The `acquire`, `reserve`, `acquireMany` and queued-acquire scripts take an optional key (the group's line deadlines, passed only with `line`); a `GroupConcurrency` without `line` passes none and behaves as in 0.11.

### Fixed before release (an attack on the first version of parking)
Each item has a spec on real Redis ([`line.healing.redis.spec.ts`](./src/group-concurrency/line.healing.redis.spec.ts), [`acquire-or-park.healing.redis.spec.ts`](./src/bullmq/acquire-or-park.healing.redis.spec.ts)) that a mutation of the fix turns red.
- **A woken job that waited in its queue longer than `claimWindowMs` stopped its tenant.** Its entry expired before the job was fetched, the job came back as a newcomer and parked again at the tail, and the next woken entry kept the free slot from everyone (2 of 40 jobs completed during a 15 s backlog). Now a wake that moved the job confirms its entry, and later checks (`getJobState`, no promote, after `promoteRetryMs` and then at doubling intervals up to `claimWindowMs / 2`) renew the window while the job is waiting, prioritized or active. A check that finds the job delayed by something other than its line (a retry backoff), or waiting in a paused queue, does not renew it. `LineOptions.wake` receives `{ confirmed }`; `WAKE_OUTCOME.away`. Same load, fixed (`bench/park-deep-wait.cjs`, 3 rounds): 12 of 40 during the backlog, all at 19.0 s, 38 parks for 38 parked jobs (1.95 starts per job); `acquireOrDelay`: 13, 41.9 s, 5.95 starts per job. Valkey 8.1.12 with BullMQ 5.72 gave the same 12.
- **Jobs that came back under another holder or in another group left their old entries blocking a slot** until `claimWindowMs` ran out. An entry now belongs to the job's ticket: a claim with the same ticket under another holder takes over the entry and its place; a ticket waits in one line at a time (a prefix-wide ticket map, `<prefix>~lt` and `~ltd`): entering a line removes the ticket's entry in another group (`moved` event), and an admission in another group marks it `away` (kept for `promoteRetryMs`, never renewed). Six jobs parked under `queueName:id` and woken under `queueQualifiedName:id`, limit 2: 0.18 s with a window of 1.5 s and of 300 s (4.9 s and hours before).
- **`withAcquiredSlot` after a `held` outcome released another run's slot** (a stalled job handed to a second worker), so two jobs ran at limit 1. The signature changed before any release: `withAcquiredSlot(group, holder, taken, ttlMs, work)` takes the outcome of the claim; it releases after `acquired` only. `acquireOrPark` returns `'acquired' | 'held'`.
- **The wake was awaited inside `claim`, `park`, `unpark` and `release`, with no deadline:** a waker that hung (the queue's Redis unreachable) held the caller after the group's Redis had answered. Wakes run in the background now, each bounded by `promoteRetryMs` (`wake-failed` with a `WakeTimeoutError`); `GroupConcurrency.wakesSettled()` waits for them. `ParkResult.woke` counts the wakes started.
- **A refused take in a group with a line, by `acquire`, `reserve`, `withSlot`, `acquireMany` or `acquireWaiting` of the same instance, could take every hand-off's slot** while the woken job was on its way. With `line` configured these scripts get the group's line deadlines and count its live entries (the base scripts take an optional key; without `line` they run as before).
- **A job could hold one group while parked in another.** A run refused in a second group gives back the slots it took through `acquireOrPark` and is delayed with `acquireOrDelay`'s backoff instead of parking: parking after giving them back let two jobs that take two groups in opposite order displace each other at every hand-off (found by the spec: both are woken at once and both retake their first group).
- **A failed `moveToDelayed` left the entry**, and the line later promoted the job's retry before its backoff. The entry is removed unless the error is a lost lock (another run owns the job).
- **Two orphan-cleanup specs measured the whole server** (`INFO commandstats` LPOS calls, SCAN pages of the whole keyspace) and failed when a parking spec ran BullMQ in the parallel jest worker; they now count LPOS on their own keys through MONITOR and scan in one page. The crash spec's victim works alone until it has died at its point (the other processes start after it), so a run can no longer pass the point by.
- **Stale index members** (lines that expired unattended) stayed until a sweep while a busy group kept the index alive: every line script now removes a batch of 100 expired index members and ticket records. 5,000 lines expired unattended next to a busy group: 50 scripts of the busy group left 1 index member (the busy group's) and 2 ticket records.
- **`LineSweeper` covered 100 groups per 5 s pass;** a pass is now a whole cycle over the index (`sweepLines` returns `cycleDone`).
- **More expired entries than one prune batch (500) kept counting in ranks** and could be woken: a call that removes a full batch is followed by sweeps of the group until the rest is gone, and the hand-off skips (and removes) expired entries.
- Checks of a woken job in transit cost a promote and a state read every `promoteRetryMs`; a confirmed entry is now checked with one `getJobState` at doubling intervals.

### Fixed before release (a second review: parking, `GroupConcurrency`, leases)
Each item has a spec that is red on the code before the fix and turns red again under a mutation of it (failed tests in brackets; 12 mutations, each restored and compared byte for byte). New specs: `line.scale.redis.spec.ts` (gone runs, wake bursts, a rotating summary, exclusive sweepers), `line-sweeper.spec.ts` (the sweeper's loop without Redis), `lua-script.spec.ts` (NOSCRIPT from another realm).
- **A job past `maxTotalWaitMs` entered the line before it failed:** a place, a deadline, a ticket and a false `parked` event, and two more scripts. `acquireOrPark` now makes one last claim without an entry when the cap is spent, and fails with `UnrecoverableError` if refused (1). The same holds for a run refused in a second group: its claim does not enter that line either, before it gives the first group back and backs off (1).
- **A run of gone entries was walked one round trip at a time** (each a wake, a state read and an `unpark`): 2,000 removed jobs in front of a live one took 2,000 sequential `unpark` scripts before the live job was woken. Gone entries are now handled in rounds: the wakes of a round run concurrently, the gone ones are removed by one `unparkMany` script per 500, which hands off once and returns the entries behind the entitled ones for a look-ahead check (`wake(ticket, { confirmed: true })`, which only reads where the job is; twice as many as were found gone, up to 500). The same 2,000 took at most 16 removal scripts (2). A waiting call (a sweep) waits for at most 32 rounds; the rest continues in the background.
- **Wakes were not bounded:** a claim that raised the limit to `Infinity` under a long line started 1,000 wakes at once, and one sweep script up to 25,000. At most `line.wakeConcurrency` (default 64) wakes and checks of an instance run at once now; each one's `promoteRetryMs` starts when it starts (2). An abandoned call still freed its place; that is closed by the independent check below.
- **`LineSweeper.stop()` then `start()` during a pass ran two loops** (two passes at once, twice the rate, and a later `stop()` waited for only one of them). A generation guard keeps one loop, and a `start()` during a pass begins after it (1).
- **Sweepers on many replicas swept in lockstep, each a whole pass:** every replica started together walked the same pages at the same time, and a pass over 10,000 lines is 550 scripts and 70 ms of Redis CPU (measured on Redis 8.12), so 50 replicas every 5 s would take about 70% of a core. `LineSweeper` now spreads its passes (`jitter`, default 0.2: each delay is `everyMs × (1 ± 0.2)`, the first one a random part of `everyMs`), and `exclusive: true` shares one lease per prefix (`<prefix>~lsweep`, two periods long, renewed before every call of a pass): one replica sweeps, another takes over within two periods after it stops (1). `sweepLines({ lease })` and `LineSweepResult.skipped` carry it.
- **A line that emptied and refilled in the same server millisecond reused a sequence,** so a late `unpark` guarded by the old one removed the new entry (its job then waited out its safety delay). An emptied line keeps its sequence floor (`__seq`, nothing else) until the server clock has passed it, at least `LINE_DEFAULTS.SEQ_FLOOR_MS` (1 s) (2).
- **A cancellation that arrived while the winning attempt of `acquireWaiting` was in flight returned `acquired`,** and `withSlot(…, { signal })` ran its work after the cancellation. The slot that attempt won is now released at once (through `release`, so the next waiter and the line are handed off) and the answer is `limit` (3).
- **A waiter that left right after a release took the wake-up with it:** a release publishes to the head only, so the next waiter learned of the slot at its next re-check (980 ms with `pollMs` 1 000). Leaving the queue now publishes to the waiters entitled to the free slots (1).
- **`lineSummary` sampled the same groups on every call** (a fresh cursor each time): with more groups than `maxGroups` a stuck line outside the first page was never reported. The cursor is kept now, so consecutive calls rotate through the index; a sample is whole ZSCAN pages (about `maxGroups` groups) (1). The oldest age is exact in every call since the independent check below.
- **`LuaScript.isNoScript` relied on `instanceof Error`:** a NOSCRIPT error from another realm (a client made in a Jest `globalSetup` or a `vm` context) or a wrapper that rejects with a plain `{ message }` object was not recognised, so after a `SCRIPT FLUSH`, a restart or a failover every call of that process failed. The message is read without `instanceof` now (2).
- **After a lost slot the release in `finally` could hold `withSlot` and `withAcquiredSlot` another whole `ttlMs`** (3 s on a 3 s slot through a frozen network, about 1.9 × `ttlMs` from the last confirmed renewal). The wait is now bounded by how long the slot can still exist in Redis (`ttlMs` from the last confirmed renewal's send, so the loss margin after a loss); the release is still sent (4).

### Fixed before release (a third review: dead letters, shutdown, rate and pool, orphan cleanup, the inspector)
Each item has a spec that is red on the code before the fix (or a reproduction that is, where the spec needs the new API) and turns red again under a mutation of it; mutations were restored and compared byte for byte.
- **`attachDeadLetter` copied nothing with `removeOnFail: true` or `{ count: 0 }`** (BullMQ 5.72, 5.81, 6.0 and 6.7): BullMQ deletes the job inside the script that fails it, before the Worker emits `failed`, and the copy checked for state `failed`. A gone job (`unknown`) whose Worker-side object carries `finishedOn` is now final too; `Job.moveToFailed` sets it only on its final branch, so a retried attempt (`waiting`, `delayed`, `prioritized`, no `finishedOn`) is still skipped. A job past `maxStalledCount` is copied as well: BullMQ fails it on its next fetch with a normal Worker `failed` event (see the independent check below; the third review's README said it was never copied).
- **`retryDeadLetter` could not be repeated:** it requeued first and removed the entry last, so a failed removal left an entry whose every later replay threw "exists and is not in failed", and inside a Worker processor on the dead-letter queue the removal always failed (the entry is locked). The replay now records `replay.startedAt` and `replay.requeued` in the entry (through `updateData`); a repeated call on a requeued entry, or on a started one whose original is no longer in that failure, removes it and answers `'already-retried'`. An entry with a `token` (a processor's active job) is not removed: the processor's return completes it (`{ removeEntry }` overrides).
- **A failed first step of `WorkerShutdown.close` was cached for good:** a rejected pause, or `close` before `attach` (a SIGTERM during startup), made every later `close` reject without closing the Worker. A failure before `worker.close` is called is no longer cached, job intake resumes, and the next `close` starts over; a failure of `worker.close` itself stays.
- **A job taken during shutdown whose hand-back failed was failed by BullMQ** (an attempt spent on a job nobody ran), and one without a token or `moveToDelayed` ran untracked. Such a job now runs under tracking and the deadline while the drain still waits, and the report lists it in `handBackFailed` with the reason (after the drain it is no longer run, see the independent check below).
- **A refused `GroupRateLimit.take` wrote the bucket** (3 dirty keys per refusal: AOF and replication traffic from a hot refused group); it writes nothing now (the stored state predicts the same future). **A take exactly `retryAfterMs` later was refused about once in 50** (`wait = 1`): the refusal rewrote the state with 14 significant digits. Time is now integer microseconds stored with `%.17g`, a grant allows the refill's rounding (`capacity × 1e-12`), and the older `ts` field is still read and written for replicas on the previous version during a rolling update.
- **`FairShare`: a waiting group left the waiting set at its first grant,** so a larger group filled the pool right behind it (share 8, held 1). It stays waiting until it holds its share, its wait runs out, or the caller says that was its last job (`pending: 1`); with `pending` above 1 a group granted below its share becomes waiting even if it was never refused (it got its first slots from a pool with room). **The hint of a refusal with room in the pool was the earliest holder's expiry**, unrelated to the reason; it is now when the last blocking group's wait runs out, or earlier, when enough of the group's own holders expire.
- **`OrphanedJobsCleanup` deleted any hash without `timestamp` with `deleteUntimestamped`,** a foreign `{owner, counter}` in the queue's key space included. Only a hash whose every field is one BullMQ writes into a job hash (`BULLMQ_KEYS.JOB_HASH_FIELDS`, pinned by driving real BullMQ through a job's life cycle on every version under test) qualifies now; others are `kept.notJob`.
- **The cleanup's walk state was process memory:** with a restart, or another replica winning `runLockKey`, every run began at cursor 0, so with the default 5,000 hashes per run the rest of a large queue was never reached (60 orphans behind 6,000 live hashes, 8 runs by fresh instances: 50 left). With `runLockKey` the state is kept in Redis next to the lock and written only while the run holds it; two replicas taking turns now finish in as many runs as one.
- **An unsupported BullMQ minor was silent without a logger,** and `QueueInspector` reported such a queue's orphans as `0`. Without a logger it is now a process warning (`BULLMQ_KIT_UNSUPPORTED_VERSION`), once per queue and cause; the inspector reports `orphans: null` with `orphansNote`, and `toPrometheus` emits `_orphans_measured 0`.
- **Live jobs of a sorted set outside the snapshot shrank the delete batches to one script each** (3,000 live `completed` jobs next to a long `wait`: 3,000 pipelines, one round trip each). They are now checked against those sets 500 ids per script and kept without entering the batches.
- **A deferred deduplication job dropped with its orphan was not reported:** the report now counts it (`droppedDeduplicationNext`, `droppedDeduplicationNextKeys`) and the log warns.
- **The cleanup measured durations with `Date.now`:** a clock step forward deleted untimestamped hashes before their grace, and a step back held a run past its lock. It uses a monotonic clock now, and shared sightings are in Redis server time.
- **`QueueInspector` and `OrphanedJobsCleanup` accepted an untagged queue prefix on a Redis Cluster** (the inspector then failed every `inspect()` with `CROSSSLOT`, the cleanup reported every queue unsupported); both refuse it in the constructor now.
- **`oldestWaitAgeMs` read only the last job of `wait`:** one fresh `lifo` job (pushed at the tail Workers take from) hid an hour-old backlog, and prioritized jobs were not looked at. The head and the last `maxWaitScan` (100) jobs of each list and the first job of each priority level are read now.
- **`failedIncrease` went negative** when failed jobs were removed or retried, and showed 0 for failures that `removeOnFail` removed between snapshots. It is never negative now and, with Worker metrics on, counts from BullMQ's own failure counter (`failedTotal`, emitted as the counter `_failed_total`); the signed difference is `failedNetChange`.
- **`inspect()` ran one queue after another** (40 queues with orphans: 0.4 s on a local Redis, growing with the round trip). Snapshots run `concurrency` (4) at a time and orphan counts `orphansConcurrency` (1) at a time, in queue order.
- **A prefix with no keys at all** (a typo, a queue on BullMQ 6's PostgreSQL backend) looked like an empty, healthy queue. `QueueHealth.known` is `false` for it, and `toPrometheus` emits `_known 0` and no job counts.

### Fixed before release (an independent check of the third review)
Each item has a spec that is red on the code before the fix and turns red again under a mutation of it (failed tests in brackets; every mutation was made on a copy-backed file, restored and compared byte for byte, and counted only by the `Tests:` line).
- **A job whose hand-back failed after the drain had resolved ran with no deadline** (a regression of the third review's fix): nothing was in flight, so the report said `drained`, a plain `worker.close()` waited for the job, and close took the job's whole length (2,088 ms with `deadlineMs` 100 and `abortGraceMs` 100, real BullMQ 6.7.7; 0.11.2 failed the job at once). Once the drain is over (it resolved, or the deadline passed) such a job is no longer run: BullMQ gets a `DelayedError` and leaves it active without spending an attempt, and the stalled checker returns it after `lockDuration`. `handBackFailed` entries carry `ran` (3 real-BullMQ and fake-worker tests; the opposite mutation, never running, 3).
- **`retryDeadLetter` could run a job twice:** a started replay whose `requeued` record was lost (a timeout after the requeue) and whose job then completed and was removed by retention looked the same as a replay that never requeued, and the next call added the job again (it ran twice). A started replay whose original is gone now rejects with the job and `startedAt`; `{ assumeNotRequeued: true }` re-adds it after the caller has checked (1, and 1 for the option ignored).
- **`LineSweeper` with `everyMs` near the Node timer limit swept about every millisecond:** the jitter pushed a delay above 2³¹ − 1 ms, which Node turns into 1 ms (228 passes in 300 ms with `everyMs` 2³¹ − 1). Every delay is capped at the limit now (1).
- **`wakeConcurrency` was not a ceiling on outstanding calls, and a wake still waiting for its place could be queued again:** a call abandoned after `promoteRetryMs` freed its place while it still ran, and a sweep that came while the queue was longer than `promoteRetryMs` stamped and queued the same entries a second time. 25 lines × 1,000 entitled entries with `promoteRetryMs` 50: 148 to 189 calls at once and 47,848 wake calls for 25,000 entries during one sweep; now 64 at most and at most one wake per entry (24,632 calls; the rest were confirmed just before and not due). An abandoned call keeps its place until it settles, a waiting wake takes the newer stamp instead of a second place, and when abandoned calls hold every place one `wake-failed` says so (the strict scale case 1 under each mutation, the hung-waker case 1 under each).
- **`lineSummary().oldestAgeMs` was the oldest head of a rotating sample,** so an hour-old head outside the sample showed up only every `groups / maxGroups` calls (86 ms reported instead of an hour on the first call, 1,500 groups, `maxGroups` 100). The line scripts now keep a heads index (`<prefix>~lh`, one `ZRANGE` and one `ZADD` per script, about 5% more Redis time per line script: 28.6 → 30.2 µs median over 20,200 scripts, 3 runs each), and the summary re-reads the oldest stored heads' lines, so a head whose entry expired unpruned is not reported (1 for the index not written, 1 for the stored heads trusted without the re-read).
- **`OrphanedJobsCleanup` cleanups of different queues under one `runLockKey`:** a full walk forgot the other queues' sightings of hashes without `timestamp`, so with `deleteUntimestamped` the other cleanup never reached its second sighting; and carried-over candidates of a queue nobody walks any more could take the whole shared cap. A walk now forgets only its own queues' sightings, and its own queues come first in the cap (1 each).
- **`QueueInspector`: one failing queue made the whole inspection fail.** `inspectSettled()` returns every queue's health or its own error (a failed orphan count keeps the queue's health, with the reason in `orphansNote`); `inspect()` keeps its behaviour (1 each for the isolation and for the orphan failure).
- **The stalled-job claim of the third review was wrong** (no code change): on BullMQ 5.72, 5.81, 6.0 and 6.7 a job past `maxStalledCount` is not failed by the checker but moved back to wait with a deferred failure, and the Worker that fetches it next fails it with `UnrecoverableError: job stalled more than allowable limit`, a normal `failed` event: `attachDeadLetter` on that Worker copies it. A spec pins it on every BullMQ under test (1 for the finality check removed).
- **The deferred deduplication job (`dn:`) is still dropped with its orphan, by decision:** BullMQ's own `removeJob` deletes it too (now pinned on every BullMQ under test), and creating a job from it is BullMQ-internal code that differs between 5.72 and 5.81 (a new id or the stored `jid`, the `de:` key, a flow parent). The README says what the operator does: a dry run first, read each key, re-add through the producer.
- **The move to integer microseconds in `GroupRateLimit` had no test of its own:** a clock kept as milliseconds in a double (seconds × 1000 + µs / 1000, `%.17g` everywhere) passed the whole spec. A rate whose token is a whole number of microseconds not divisible by 125 (1,000 per 7 ms) now has one: a token's worth of microseconds after an empty bucket is exactly one token; the millisecond clock was short by up to 0.024 tokens and refused 92 of 200 such takes (1).
- **The follow-up scripts' guards against a stale answer had no test that tells them apart:** dropping the sequence check of `unparkMany` or `transit`, the stamp check of `transit` or `unstamp`, or the `away` check of `transit` left every line spec green. `line.guards.redis.spec.ts` calls each script with the old values directly (1 under each of the 5 mutations).
- `FairShare` has no waiting, line or parking, and this release does not add them (the package is an operations kit for open-source BullMQ); the README says so where `FairShare` is described.

### Migration
From 0.11.x (behaviour of existing methods; nothing to change in calling code):
- `acquireWaiting` and `withSlot(…, { signal })`: a cancellation that arrives while an attempt is in flight now answers `limit` even if that attempt won the slot, and the slot is released. Code that checked `signal.aborted` after an `acquired` answer and released by hand keeps working (`release` is idempotent).
- `withSlot`: after a lost slot the call rejects (`SlotLostDuringWorkError`) within the loss margin instead of up to another `ttlMs`; the release is still sent in the background.
- The waiter-leave script now takes the group key and publishes to entitled waiters; mixed 0.11/0.12 replicas on one prefix only differ in that the 0.11 ones do not pass the wake-up on.

From 0.11.x, the third review (read these against calling code):
- `attachDeadLetter`: with `removeOnFail: true` or `{ count: 0 }` final failures are now copied (they never were). Size the dead-letter queue's retention for them.
- `retryDeadLetter`: it writes `replay` into the entry's data (`updateData`) and may answer `'already-retried'`; inside a Worker processor on the dead-letter queue it no longer tries to remove the entry (pass `{ removeEntry: true }` for the old attempt). A custom entry object without `updateData` behaves as before. A started replay (`replay.startedAt` without `requeued`) whose original is gone now rejects instead of re-adding: check that the job did not run, then pass `{ assumeNotRequeued: true }`.
- `GroupConcurrency` with `line`: `wakeConcurrency` now also counts calls abandoned at their deadline until they settle, so a waker whose calls never settle stops the instance's wakes (reported once as `wake-failed`) instead of piling up calls; give the waker's `Queue` connections a `commandTimeout`. `lineSummary().oldestAgeMs` is exact over all groups. A prefix key `<prefix>~lh` appears.
- `WorkerShutdown`: `ShutdownReport` has `handBackFailed` (`{ id, reason, ran }`); a job whose hand-back fails is no longer failed: it runs while the drain still waits (`ran: true`), and after the drain it is left active for the stalled checker (`ran: false`, it comes back after `lockDuration` as a stall, like an interrupted job). `close()` before `attach()` rejects without being cached.
- `GroupRateLimit`: buckets now store `tus` next to `tokens` and `ts`; mixed 0.11/0.12 replicas on one prefix read each other's state (the newer time wins).
- `FairShare`: a group refused for a full pool stays waiting after its first grant until it holds its share (or `waitTtlMs`, or `pending: 1`): free slots can stay free up to `waitTtlMs` when its work ends below its share. Pass `pending` or a shorter `waitTtlMs` if that matters more than the share.
- `OrphanedJobsCleanup`: with `deleteUntimestamped`, a hash with any field BullMQ does not write is no longer deleted (`kept.notJob`); a Redis Cluster client with an untagged queue prefix, and a `runLockKey` with braces but no hash tag, are refused in the constructor; with `runLockKey` a state key `<runLockKey>:state` (or `{<runLockKey>}:state`) appears next to the lock; without a logger an unsupported queue is a process warning; the default `now` is monotonic (`performance.now()`), so a `now` passed by tests is the only wall clock.
- `QueueInspector`: an untagged prefix on a cluster is refused in the constructor; `failedIncrease` is never negative (use `failedNetChange` for the signed value); `orphans` is `null` with `orphansNote` when the count could not be taken; a queue with no keys emits `_known 0` and no `_jobs` rows; queues are inspected 4 at a time (`concurrency: 1` for the old order of commands); `inspectSettled()` is new and `inspect()` still rejects on the first failing queue.

### Tests
- `line.redis.spec.ts` (the rules of the scripts on real Redis), `line.model.redis.spec.ts` (200 seeded random sequences of 50 steps against a reference model: holders, line order and every wake), `acquire-or-park.redis.spec.ts` (real BullMQ: never above the limit, exact FIFO, a removed head, a drained queue, jobs promoted by someone else, a paused queue, `maxTotalWaitMs`, a failing park script, a lost entry healed by the safety delay, the `Job` handle pin), `acquire-or-park.crash.redis.spec.ts` (a worker process killed with SIGKILL at seven points; all jobs complete, never above the limit, healing without the safety delay), a cross-shard cluster case (group keys and queue keys asserted on different masters), consumer types for the new API. Every rule was checked by mutation (backup, mutate, run the specs that hold it, count failed tests, restore, compare): 21 mutations, each turning at least one test red, among them admitting at `rank <= free` (30 tests), a newcomer counted at the head (3), a millisecond score instead of the sequence (1: 50 entries in one millisecond came out by name), a re-entry taking a new sequence (2), a release without hand-off (17), a park that does not re-check capacity (1), the line entered only by the park (35, the crash spec among them), no wake throttle (4), a stamp kept forever (5), an `unpark` ignoring the sequence (1), a park re-entering an admitted job (1), the safety delay ignored (2), an emptied line left in the index (1), no expiry on the line keys (1), no pruning of expired entries (2), no claim window on a wake (2), in-transit taken as gone (2) and gone as in-transit (3), an empty token accepted (1), `withAcquiredSlot` releasing only on success (1), and the limit not remembered by later claims (2). Those 21 ran against the first version of the line; the attack fixes below added 23 more, each red under its mutation (failed tests in brackets): an in-transit answer that does not renew the window (3), checks at a fixed interval (1), no entry move on a holder change (2), no move out of the old group's line (1), no `away` mark on an admission elsewhere (1), `withAcquiredSlot` releasing after `held` (2), a release that waits for its wakes (1), a wake with no deadline (1), no prefix pruning (1), one sweep call per pass (1), a second group that parks after giving the first back (1) or keeps the first (1), `acquire`/`reserve` (1), `acquireMany` (1) and `acquireWaiting` (1) ignoring the line, a failed `moveToDelayed` leaving the entry (1), a lost lock removing it (1), a check that promotes (3), a paused queue renewing the place (1), no drain after a full prune batch (1), a wakeable expired entry (1), an unconfirmed stamp never due again (3) and no stamp check (3).
- `line.healing.redis.spec.ts` (13 cases at the script level) and `acquire-or-park.healing.redis.spec.ts` (5 on real BullMQ); the waker spec covers the check path (`away` for a delayed job and for a paused queue).
- `pnpm test`: 425 tests in each of the five single-node runs (Redis 8, Redis 7.4 with BullMQ 5.81, BullMQ 6.0 with ioredis 5, BullMQ 5.72 with ioredis 5 on Redis 7.4, Valkey 8.1.12) and 8 in each cluster run (Redis 7.4, Valkey 8; the second review added a case for the batch removal, the leave script and the sweep lease on a cluster); `bench-throwaway-redis` lists the new flushing benchmark.
- Crash injection found a gap in the first version, which entered the line in the park script after `moveToDelayed`: a worker that died with jobs between the two left them delayed with no entry, healed only by the safety delay. The refused claim enters the line now (the same number of scripts), and `park` confirms only the entry of its sequence.
- Third review: 481 tests in each of the five single-node runs and 8 in each cluster run (the cluster case now also covers the cleanup's shared state slot, an untagged prefix refused, `known`, and `FairShare.heartbeat`/`withSlot`); `test:postgres` (new): 5 tests on BullMQ 6.7.7 and on 6.0.0 with PostgreSQL 17.11. The sweep case of `line.scale.redis.spec.ts` uses `promoteRetryMs` 1 s: with 50 ms a busy Valkey run abandoned wakes and saw 67 at once (the documented residual of `wakeConcurrency`).
- Independent check: 498 tests in each of the five single-node runs, 8 in each cluster run, 5 + 5 in `test:postgres`. New specs: `line.guards.redis.spec.ts` (stale follow-ups), and cases in `line.scale.redis.spec.ts` (the sweep case back to `promoteRetryMs` 50 ms, now strict: at most 64 calls outstanding and one wake per entry; the exact oldest head; exclusive sweepers whose pass outlives the lease), `line.healing.redis.spec.ts` (the hard ceiling with a waker that never answers), `worker-shutdown*.spec.ts`, `dead-letter.redis.spec.ts` (the lost `requeued` record, a job past `maxStalledCount`), `group-rate-limit.redis.spec.ts` (a token's worth of microseconds), `queue-inspector.redis.spec.ts`, `orphaned-jobs-cleanup*.spec.ts` (BullMQ's own drop of `dn:`, cleanups of different queues under one lock), `line-sweeper.spec.ts`.

### Benchmarks and reproductions
- `bench/park-load.cjs` (`delay`, `park`, `wait`, `memory`); results of 2026-12-08 in `bench/results/2026-12-08/` (3 alternating rounds, measured on the fixed build): 200 jobs of one tenant, limit 10: 0.61 s parked against 1.24 s with `acquireOrDelay` and 0.54 s waiting in the processor; 2,000 jobs of tenant A then 50 of tenant B: 5.54 s against 30.84 s, 1.99 fetches per job against 5.37, 1,119 ms of Redis CPU against 1,597 ms (at 200 jobs parking takes more: 121 against 85 ms), 39 of 1,989 jobs out of order (at most 9 places) against 1,885 of 1,909 (up to 1,912); tenant B's first job started later with parking (521 ms against 271 ms). 536 bytes per parked entry.
- `bench/park-deep-wait.cjs` (new): a tenant whose woken jobs stand about 2.5 s in a shared wait list; numbers in the first item of "Fixed before release" and in the README's Performance.
- `repro/bullmq-tenant-limit.ts` has a PARK side (`acquireOrPark`, a `LineSweeper` per process) next to AFTER, with the same checks; both AFTER sides print fetches per job and jobs started out of creation order. A host run of 2026-12-08 on the first version of parking (the container installs from npm, so it ran from the repository's own BullMQ 6.7.7 and ioredis 6.1.1 and the packed tarball): PARK at peak 3 in every round, 2.46 to 2.54 fetches per job against 5.42 to 5.83 for `acquireOrDelay`. Rerun on the fixed build (the PARK worker now releases only after `acquired`), same setup: PARK at peak 3 in all 5 rounds, 2.46 to 2.54 fetches per job against 5.58 to 5.96, 7 to 9 of 24 jobs out of creation order against 16 to 21. Rerun on the final build (after the independent check), same setup: PARK at peak 3 in all 5 rounds, 2.42 to 2.54 fetches per job against 5.33 to 5.96, 7 to 11 of 24 out of creation order against 18 to 19; the BEFORE counter 6 in every round with `finally` + `stalled` and 7 to 8 with the four places.
- `bench/park-load.cjs` rerun on the final build (`bench/results/2026-12-08/park-load-final.jsonl`, 3 rounds): 200 jobs 0.70 s parked against 1.44 s with the loop; 2,000 A + 50 B 5.59 s against 30.05 s, 1,045 against 1,514 ms of Redis CPU; 536 bytes per parked entry. At 200 jobs every mode, the untouched loop and waiting included, was 10 to 25% slower than in the first table: the machine, not the change. A line-script benchmark (200 lines × 20 hand-offs) put the heads index at about 5% of Redis time per line script.

### Documentation
- README and README.ru: a Parking section (how a job parks, who wakes, options, what a dying worker leaves, limits), the new API rows, `lineToPrometheus`, the parking rows in Performance, and the "fetched, then delayed" and "no FIFO within a group" limits rewritten with parking as the alternative and its own limits (order of refusal within one group, a woken job's slot waits for it through `wait`, no round-robin between groups, every take of an instance with `line` stands behind the line, one group per run, starts per job, cost). The first text said a woken job takes its slot "with nothing reserved"; it is reserved for the job while it travels, and the docs say so now. A section on what the attack found, the deep-wait benchmark table, `withAcquiredSlot` with the take's outcome, `wakesSettled()` in the example's shutdown.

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
